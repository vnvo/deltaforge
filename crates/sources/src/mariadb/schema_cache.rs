//! The MariaDB stream's proven schemas, bounded by bytes.
//!
//! A table's schema is proven at its first rows (and after each DDL that
//! may change it) and kept for its later rows. The cache holds the proven
//! schemas of the active tables, least recently used first; past its byte
//! bound (`selection_cache_bytes`) the least recently used ones leave. A
//! schema that left is proven again at its table's next rows, at the
//! position of those rows, as a first load is: eviction costs a catalog
//! read, never a different result.
//!
//! The bytes are the estimate the MySQL selection cache uses for the same
//! values ([`crate::mysql::mysql_cache_cost`]): each entry's schema,
//! decoder, column names and fingerprint, its key and its LRU node.

use std::sync::Arc;

use crate::mysql::LoadedSchema;
use crate::mysql::mysql_cache_cost::{allocated, definition, loaded_own};

/// `deltaforge_mariadb_schema_cache_bytes{pipeline,source}`.
pub(crate) const METRIC_BYTES: &str = "deltaforge_mariadb_schema_cache_bytes";
/// `deltaforge_mariadb_schema_cache_limit_bytes{pipeline,source}`.
pub(crate) const METRIC_LIMIT: &str =
    "deltaforge_mariadb_schema_cache_limit_bytes";
/// `deltaforge_mariadb_schema_cache_evictions_total{pipeline,source}`.
pub(crate) const METRIC_EVICTIONS: &str =
    "deltaforge_mariadb_schema_cache_evictions_total";

/// The shortest interval between two warnings that the cache is evicting.
const EVICTION_WARNING_EVERY: std::time::Duration =
    std::time::Duration::from_secs(300);

/// A table: (`database`, `table`).
pub(super) type Key = (String, String);

/// One entry's node in the LRU list: its key, its value and two links.
const NODE: u64 = (std::mem::size_of::<Key>()
    + std::mem::size_of::<(Arc<LoadedSchema>, u64)>()
    + 2 * std::mem::size_of::<usize>()) as u64;

/// The estimated bytes of one entry.
fn cost(key: &Key, loaded: &LoadedSchema) -> u64 {
    allocated(NODE)
        + allocated(key.0.len() as u64)
        + allocated(key.1.len() as u64)
        + loaded_own(loaded)
        + definition(loaded)
}

pub(super) struct SchemaCache {
    entries: lru::LruCache<Key, (Arc<LoadedSchema>, u64)>,
    bytes: u64,
    max_bytes: u64,
    evictions: metrics::Counter,
    bytes_gauge: metrics::Gauge,
    /// `pipeline/source`, for the eviction warning.
    who: String,
    warned_at: Option<std::time::Instant>,
    unreported_evictions: u64,
}

impl SchemaCache {
    /// The source's cache, metered under its labels, bounded by
    /// `configured` (the source's `selection_cache_bytes`), else by the
    /// MySQL source's default for the process's memory limit.
    pub(super) fn new(
        pipeline: &str,
        source: &str,
        configured: Option<u64>,
    ) -> Self {
        let memory_limit = deltaforge_core::memory_limit::memory_limit();
        let max_bytes = configured.unwrap_or_else(|| {
            crate::mysql::mysql_selection::default_bound(memory_limit)
        });
        tracing::info!(
            pipeline,
            source,
            bytes = max_bytes,
            configured = configured.is_some(),
            memory_limit,
            "mariadb schema cache bound"
        );
        let labels = [
            ("pipeline", pipeline.to_string()),
            ("source", source.to_string()),
        ];
        metrics::gauge!(METRIC_LIMIT, &labels).set(max_bytes as f64);
        Self {
            entries: lru::LruCache::unbounded(),
            bytes: 0,
            max_bytes,
            evictions: metrics::counter!(METRIC_EVICTIONS, &labels),
            bytes_gauge: metrics::gauge!(METRIC_BYTES, &labels),
            who: format!("{pipeline}/{source}"),
            warned_at: None,
            unreported_evictions: 0,
        }
    }

    /// The schema of `key`, if held (it becomes the most recently used).
    pub(super) fn get(&mut self, key: &Key) -> Option<Arc<LoadedSchema>> {
        self.entries.get(key).map(|(l, _)| Arc::clone(l))
    }

    /// Hold `loaded` for `key`; the least recently used entries leave
    /// while the bound is passed. The entry just held never leaves here,
    /// so a bound below one entry holds exactly one.
    pub(super) fn insert(&mut self, key: Key, loaded: Arc<LoadedSchema>) {
        let charge = cost(&key, &loaded);
        if let Some((_, old)) = self.entries.put(key, (loaded, charge)) {
            self.bytes -= old;
        }
        self.bytes += charge;
        while self.bytes > self.max_bytes && self.entries.len() > 1 {
            let Some((_, (_, c))) = self.entries.pop_lru() else {
                break;
            };
            self.bytes -= c;
            self.evictions.increment(1);
            self.unreported_evictions += 1;
        }
        self.publish();
        self.warn_evicting();
    }

    /// The active tables do not fit: every miss is a catalog read on the
    /// source server. Warned at most every [`EVICTION_WARNING_EVERY`].
    fn warn_evicting(&mut self) {
        if self.unreported_evictions == 0
            || self
                .warned_at
                .is_some_and(|t| t.elapsed() < EVICTION_WARNING_EVERY)
        {
            return;
        }
        tracing::warn!(
            source = %self.who,
            evicted = self.unreported_evictions,
            held = self.entries.len(),
            bound = self.max_bytes,
            "the mariadb schema cache is evicting: each table it left is \
             proven again (a catalog read) at its next rows; raise the \
             source's selection_cache_bytes"
        );
        self.warned_at = Some(std::time::Instant::now());
        self.unreported_evictions = 0;
    }

    /// Keep only the entries `keep` accepts (a DDL's invalidation).
    pub(super) fn retain(&mut self, keep: impl Fn(&str, &str) -> bool) {
        let gone: Vec<Key> = self
            .entries
            .iter()
            .filter(|((db, table), _)| !keep(db, table))
            .map(|(k, _)| k.clone())
            .collect();
        for k in gone {
            if let Some((_, c)) = self.entries.pop(&k) {
                self.bytes -= c;
            }
        }
        self.publish();
    }

    /// Hold nothing.
    pub(super) fn clear(&mut self) {
        self.entries.clear();
        self.bytes = 0;
        self.publish();
    }

    fn publish(&self) {
        self.bytes_gauge.set(self.bytes as f64);
    }

    #[cfg(test)]
    fn with_bound(max_bytes: u64) -> Self {
        Self {
            entries: lru::LruCache::unbounded(),
            bytes: 0,
            max_bytes,
            evictions: metrics::Counter::noop(),
            bytes_gauge: metrics::Gauge::noop(),
            who: String::new(),
            warned_at: None,
            unreported_evictions: 0,
        }
    }

    #[cfg(test)]
    fn keys(&self) -> Vec<String> {
        // Most recently used first.
        self.entries
            .iter()
            .map(|((d, t), _)| format!("{d}.{t}"))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mysql::{MySqlColumn, MySqlTableSchema};

    fn loaded(columns: usize) -> Arc<LoadedSchema> {
        let cols = (0..columns)
            .map(|i| {
                MySqlColumn::new(
                    format!("c{i}"),
                    "int",
                    "int",
                    true,
                    i as u32 + 1,
                )
            })
            .collect();
        Arc::new(LoadedSchema::new(
            MySqlTableSchema::new(cols),
            1,
            Arc::from("fp"),
            1,
        ))
    }

    fn key(t: &str) -> Key {
        ("db".to_string(), t.to_string())
    }

    #[test]
    fn the_least_recently_used_schemas_leave_past_the_bound() {
        let one = cost(&key("a"), &loaded(4));
        // Room for two entries, not three.
        let mut c = SchemaCache::with_bound(2 * one + one / 2);
        c.insert(key("a"), loaded(4));
        c.insert(key("b"), loaded(4));
        // `a` is used again: `b` is now the least recently used.
        assert!(c.get(&key("a")).is_some());
        c.insert(key("c"), loaded(4));
        assert_eq!(c.keys(), ["db.c", "db.a"]);
        assert_eq!(c.bytes, 2 * one);
        assert!(c.get(&key("b")).is_none(), "b left");
    }

    #[test]
    fn a_bound_below_one_schema_holds_the_last_one() {
        let mut c = SchemaCache::with_bound(1);
        c.insert(key("a"), loaded(4));
        c.insert(key("b"), loaded(4));
        assert_eq!(c.keys(), ["db.b"]);
        assert_eq!(c.bytes, cost(&key("b"), &loaded(4)));
    }

    #[test]
    fn a_wider_schema_costs_more_and_replacing_one_recharges_it() {
        assert!(cost(&key("a"), &loaded(40)) > cost(&key("a"), &loaded(4)));
        let mut c = SchemaCache::with_bound(u64::MAX);
        c.insert(key("a"), loaded(4));
        c.insert(key("a"), loaded(40));
        assert_eq!(c.bytes, cost(&key("a"), &loaded(40)));
    }

    #[test]
    fn invalidation_releases_the_bytes_of_what_it_drops() {
        let mut c = SchemaCache::with_bound(u64::MAX);
        c.insert(key("a"), loaded(4));
        c.insert(("other".into(), "b".into()), loaded(4));
        c.retain(|db, _| db != "db");
        assert_eq!(c.keys(), ["other.b"]);
        assert_eq!(c.bytes, cost(&("other".into(), "b".into()), &loaded(4)));
        c.clear();
        assert_eq!((c.keys().len(), c.bytes), (0, 0));
    }
}
