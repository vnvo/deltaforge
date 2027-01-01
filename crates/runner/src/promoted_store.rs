//! Promoted document schemas, in the state store (schema sensing design
//! section 5.1).
//!
//! One slot per pipeline and document key (`namespace.table:column`) holds
//! the key's versions, oldest first, written with compare-and-set so two
//! writers (the API and the automatic policy, or an active and a standby
//! server) never give one sequence twice. A version is immutable once stored.

use anyhow::{Context, Result, anyhow};
use schema_sensing::DocSchema;
use serde::{Deserialize, Serialize};
use storage::ArcStorageBackend;

/// The state-store namespace of promoted schemas.
pub const PROMOTED_NS: &str = "sensing_promoted";

/// How many times a promotion retries a lost compare-and-set.
const CAS_RETRIES: usize = 16;

/// Who promoted a version.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PromotedBy {
    Operator,
    Auto,
}

/// One promoted version of a document key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PromotedVersion {
    /// 1 for the key's first version, then one more per version.
    pub sequence: u32,
    /// [`DocSchema::fingerprint`].
    pub fingerprint: String,
    pub schema: DocSchema,
    /// The first event commit version this version applies to: an event
    /// uses the last version whose `from_version` is at or below its own
    /// commit version, so a replay uses the version its first delivery
    /// used.
    pub from_version: u64,
    pub promoted_at_ms: i64,
    pub by: PromotedBy,
}

/// The versions of one key, oldest first.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Versions {
    versions: Vec<PromotedVersion>,
}

/// The promoted schemas of one pipeline.
#[derive(Clone)]
pub struct PromotedStore {
    backend: ArcStorageBackend,
    pipeline: String,
}

impl PromotedStore {
    pub fn new(
        backend: ArcStorageBackend,
        pipeline: impl Into<String>,
    ) -> Self {
        Self {
            backend,
            pipeline: pipeline.into(),
        }
    }

    /// The pipeline whose schemas these are.
    pub fn pipeline(&self) -> &str {
        &self.pipeline
    }

    fn slot_key(&self, key: &str) -> String {
        format!("{}/{key}", self.pipeline)
    }

    async fn load(&self, key: &str) -> Result<Option<(u64, Versions)>> {
        let Some((v, bytes)) = self
            .backend
            .slot_get(PROMOTED_NS, &self.slot_key(key))
            .await?
        else {
            return Ok(None);
        };
        let versions = serde_json::from_slice(&bytes)
            .with_context(|| format!("promoted schemas of {key}"))?;
        Ok(Some((v, versions)))
    }

    /// Every version of `key`, oldest first.
    pub async fn versions(&self, key: &str) -> Result<Vec<PromotedVersion>> {
        Ok(self
            .load(key)
            .await?
            .map(|(_, v)| v.versions)
            .unwrap_or_default())
    }

    /// The version an event of `key` at `commit_version` uses.
    pub async fn version_for(
        &self,
        key: &str,
        commit_version: u64,
    ) -> Result<Option<PromotedVersion>> {
        Ok(self
            .versions(key)
            .await?
            .into_iter()
            .rev()
            .find(|v| v.from_version <= commit_version))
    }

    /// Promote `schema` for `key` from `from_version` on. The same schema
    /// as the latest version is not stored again: that version is
    /// returned.
    pub async fn promote(
        &self,
        key: &str,
        schema: DocSchema,
        from_version: u64,
        by: PromotedBy,
    ) -> Result<PromotedVersion> {
        let fingerprint = schema.fingerprint();
        let slot = self.slot_key(key);
        for _ in 0..CAS_RETRIES {
            let current = self.load(key).await?;
            let mut versions =
                current.as_ref().map(|(_, v)| v.clone()).unwrap_or_default();
            if let Some(last) = versions.versions.last() {
                if last.fingerprint == fingerprint {
                    return Ok(last.clone());
                }
            }
            let sequence = versions
                .versions
                .last()
                .map_or(1, |l| l.sequence.saturating_add(1));
            let version = PromotedVersion {
                sequence,
                fingerprint: fingerprint.clone(),
                schema: schema.clone(),
                // Never before the last version's: versions apply in
                // sequence order.
                from_version: versions
                    .versions
                    .last()
                    .map_or(from_version, |l| from_version.max(l.from_version)),
                promoted_at_ms: chrono::Utc::now().timestamp_millis(),
                by,
            };
            versions.versions.push(version.clone());
            let bytes = serde_json::to_vec(&versions)?;
            let written = match current {
                Some((v, _)) => {
                    self.backend.slot_cas(PROMOTED_NS, &slot, v, &bytes).await?
                }
                None => self
                    .backend
                    .slot_create(PROMOTED_NS, &slot, &bytes)
                    .await?
                    .is_some(),
            };
            if written {
                return Ok(version);
            }
        }
        Err(anyhow!(
            "promote {key}: another writer changed its versions {CAS_RETRIES} \
             times in a row"
        ))
    }

    /// Every key of the pipeline with its latest version.
    pub async fn latest(&self) -> Result<Vec<(String, PromotedVersion)>> {
        Ok(self
            .all()
            .await?
            .into_iter()
            .filter_map(|(k, mut v)| v.pop().map(|last| (k, last)))
            .collect())
    }

    /// Every key of the pipeline with all its versions, oldest first.
    pub async fn all(&self) -> Result<Vec<(String, Vec<PromotedVersion>)>> {
        let prefix = format!("{}/", self.pipeline);
        let mut out = Vec::new();
        let mut cursor: Option<String> = None;
        loop {
            let page = self
                .backend
                .slot_list(
                    PROMOTED_NS,
                    Some(&prefix),
                    cursor.as_deref(),
                    storage::SLOT_LIST_MAX_LIMIT,
                )
                .await?;
            for r in page.records {
                let versions: Versions = serde_json::from_slice(&r.value)
                    .with_context(|| format!("promoted schemas {}", r.key))?;
                let key = r.key[prefix.len()..].to_string();
                out.push((key, versions.versions));
            }
            match page.next_cursor {
                Some(c) => cursor = Some(c),
                None => return Ok(out),
            }
        }
    }

    /// Remove every promoted schema of the pipeline (the pipeline is
    /// deleted).
    pub async fn delete_all(&self) -> Result<()> {
        for (key, _) in self.latest().await? {
            self.backend
                .slot_delete(PROMOTED_NS, &self.slot_key(&key))
                .await?;
        }
        Ok(())
    }
}

/// The promoted versions in memory, by table and column, for encoders
/// (see `deltaforge_core::doc_schema::DocumentSchemas`). Refreshed from the
/// store at a promotion and every [`REFRESH_EVERY`].
pub struct PromotedCache {
    store: PromotedStore,
    /// Table (`namespace.table`) -> column -> versions (from version,
    /// document), oldest first.
    tables: parking_lot::RwLock<Tables>,
}

type Tables = std::collections::HashMap<
    String,
    Vec<(
        String,
        Vec<(
            u64,
            std::sync::Arc<deltaforge_core::doc_schema::PromotedDoc>,
        )>,
    )>,
>;

/// How often the cache reads the store again (a promotion on another
/// server reaches this one within it).
pub const REFRESH_EVERY: std::time::Duration =
    std::time::Duration::from_secs(30);

impl PromotedCache {
    pub fn new(store: PromotedStore) -> Self {
        Self {
            store,
            tables: Default::default(),
        }
    }

    /// Read every promoted version from the store again.
    pub async fn refresh(&self) -> Result<()> {
        let all = self.store.all().await?;
        self.refresh_from(all);
        Ok(())
    }

    /// Merge `all` (every key's stored versions) into the cache, never
    /// replacing it: a version inserted while the store was read (a
    /// promotion of this process) stays. Versions are immutable and only
    /// added, so the union by sequence is the stored state.
    fn refresh_from(&self, all: Vec<(String, Vec<PromotedVersion>)>) {
        let mut tables = self.tables.write();
        for (key, versions) in all {
            // A key is `namespace.table:column`.
            let Some((table, column)) = key.split_once(':') else {
                continue;
            };
            for v in versions {
                merge_version(
                    &mut tables,
                    table,
                    column,
                    v.from_version,
                    std::sync::Arc::new(
                        deltaforge_core::doc_schema::PromotedDoc {
                            sequence: v.sequence,
                            fingerprint: v.fingerprint,
                            schema: v.schema,
                        },
                    ),
                );
            }
        }
    }

    /// Add stored version `v` of `key` (just promoted by this process).
    pub fn insert(&self, key: &str, v: &PromotedVersion) {
        let Some((table, column)) = key.split_once(':') else {
            return;
        };
        merge_version(
            &mut self.tables.write(),
            table,
            column,
            v.from_version,
            std::sync::Arc::new(deltaforge_core::doc_schema::PromotedDoc {
                sequence: v.sequence,
                fingerprint: v.fingerprint.clone(),
                schema: v.schema.clone(),
            }),
        );
    }

    /// Refresh every [`REFRESH_EVERY`] until `cancel`.
    pub fn spawn_refresh(
        self: &std::sync::Arc<Self>,
        cancel: tokio_util::sync::CancellationToken,
    ) -> tokio::task::JoinHandle<()> {
        let cache = std::sync::Arc::clone(self);
        tokio::spawn(async move {
            cancel
                .run_until_cancelled(async move {
                    let mut tick = tokio::time::interval(REFRESH_EVERY);
                    loop {
                        tick.tick().await;
                        if let Err(e) = cache.refresh().await {
                            tracing::warn!(error = %e, "promoted schemas: refresh failed");
                        }
                    }
                })
                .await;
        })
    }
}

/// Add one version of `table`'s `column` unless its sequence is there,
/// keeping columns in name order and versions in sequence order.
fn merge_version(
    tables: &mut Tables,
    table: &str,
    column: &str,
    from: u64,
    doc: std::sync::Arc<deltaforge_core::doc_schema::PromotedDoc>,
) {
    let columns = tables.entry(table.to_string()).or_default();
    let at = match columns.binary_search_by(|(c, _)| c.as_str().cmp(column)) {
        Ok(i) => i,
        Err(i) => {
            columns.insert(i, (column.to_string(), Vec::new()));
            i
        }
    };
    let versions = &mut columns[at].1;
    match versions.binary_search_by(|(_, d)| d.sequence.cmp(&doc.sequence)) {
        Ok(_) => {}
        Err(i) => versions.insert(i, (from, doc)),
    }
}

impl deltaforge_core::doc_schema::DocumentSchemas for PromotedCache {
    fn for_table(
        &self,
        table: &str,
        commit_version: u64,
    ) -> Vec<(
        String,
        std::sync::Arc<deltaforge_core::doc_schema::PromotedDoc>,
    )> {
        let tables = self.tables.read();
        let Some(columns) = tables.get(table) else {
            return Vec::new();
        };
        columns
            .iter()
            .filter_map(|(column, versions)| {
                versions
                    .iter()
                    .rev()
                    .find(|(from, _)| *from <= commit_version)
                    .map(|(_, d)| (column.clone(), std::sync::Arc::clone(d)))
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use storage::MemoryStorageBackend;

    fn schema(field: &str) -> DocSchema {
        serde_json::from_value(serde_json::json!({
            "type": "object",
            "fields": {field: {"type": "string"}}
        }))
        .unwrap()
    }

    fn store() -> PromotedStore {
        PromotedStore::new(Arc::new(MemoryStorageBackend::new()), "p")
    }

    /// Sequences count 1, 2, 3 per key; the same schema again is the
    /// latest version, not a new one.
    #[tokio::test]
    async fn sequences_count_per_key_and_a_repeat_is_not_stored() {
        let s = store();
        let a = s.promote("db.t:doc", schema("a"), 10, PromotedBy::Operator);
        assert_eq!(a.await.unwrap().sequence, 1);
        let again = s
            .promote("db.t:doc", schema("a"), 20, PromotedBy::Auto)
            .await
            .unwrap();
        assert_eq!((again.sequence, again.from_version), (1, 10));
        let b = s
            .promote("db.t:doc", schema("b"), 30, PromotedBy::Auto)
            .await
            .unwrap();
        assert_eq!(b.sequence, 2);
        let other = s
            .promote("db.u:doc", schema("a"), 5, PromotedBy::Operator)
            .await
            .unwrap();
        assert_eq!(other.sequence, 1);
        assert_eq!(s.versions("db.t:doc").await.unwrap().len(), 2);
        let latest = s.latest().await.unwrap();
        assert_eq!(latest.len(), 2);
    }

    /// An event uses the last version whose start is at or below its commit
    /// version: the same one on a replay.
    #[tokio::test]
    async fn an_event_uses_the_version_of_its_commit_version() {
        let s = store();
        s.promote("k", schema("a"), 100, PromotedBy::Operator)
            .await
            .unwrap();
        s.promote("k", schema("b"), 200, PromotedBy::Operator)
            .await
            .unwrap();
        let seq = |v: Option<PromotedVersion>| v.map(|v| v.sequence);
        assert_eq!(seq(s.version_for("k", 99).await.unwrap()), None);
        assert_eq!(seq(s.version_for("k", 100).await.unwrap()), Some(1));
        assert_eq!(seq(s.version_for("k", 199).await.unwrap()), Some(1));
        assert_eq!(seq(s.version_for("k", 500).await.unwrap()), Some(2));
    }

    /// The cache gives each column of a table the version of the commit
    /// version, in column order, and nothing before the first version.
    #[tokio::test]
    async fn the_cache_resolves_versions_by_table_and_commit_version() {
        use deltaforge_core::doc_schema::DocumentSchemas;
        let s = store();
        s.promote("db.t:b", schema("x"), 10, PromotedBy::Operator)
            .await
            .unwrap();
        s.promote("db.t:a", schema("y"), 20, PromotedBy::Operator)
            .await
            .unwrap();
        s.promote("db.t:a", schema("z"), 30, PromotedBy::Operator)
            .await
            .unwrap();
        let cache = PromotedCache::new(s);
        assert!(cache.for_table("db.t", 100).is_empty(), "not read yet");
        cache.refresh().await.unwrap();
        let cols = |v: u64| -> Vec<(String, u32)> {
            cache
                .for_table("db.t", v)
                .into_iter()
                .map(|(c, d)| (c, d.sequence))
                .collect()
        };
        assert_eq!(cols(5), vec![]);
        assert_eq!(cols(25), vec![("a".into(), 1), ("b".into(), 1)]);
        assert_eq!(cols(30), vec![("a".into(), 2), ("b".into(), 1)]);
        assert!(cache.for_table("db.u", 30).is_empty());
    }

    /// A refresh that read the store before a promotion never drops the
    /// version the promotion inserted.
    #[tokio::test]
    async fn a_stale_refresh_keeps_a_newer_version() {
        use deltaforge_core::doc_schema::DocumentSchemas;
        let s = store();
        s.promote("db.t:a", schema("x"), 10, PromotedBy::Operator)
            .await
            .unwrap();
        let cache = PromotedCache::new(s.clone());
        // A refresh reads the store (version 1) ...
        let stale = s.all().await.unwrap();
        // ... a promotion stores and inserts version 2 ...
        let v2 = s
            .promote("db.t:a", schema("y"), 20, PromotedBy::Operator)
            .await
            .unwrap();
        cache.insert("db.t:a", &v2);
        // ... and the refresh writes what it read: version 2 stays.
        cache.refresh_from(stale);
        assert_eq!(cache.for_table("db.t", 20)[0].1.sequence, 2);
        assert_eq!(cache.for_table("db.t", 15)[0].1.sequence, 1);
    }

    /// Writers racing on one key never share a sequence.
    #[tokio::test]
    async fn concurrent_promotions_never_share_a_sequence() {
        let s = store();
        let tasks: Vec<_> = (0..8)
            .map(|i| {
                let s = s.clone();
                tokio::spawn(async move {
                    s.promote(
                        "k",
                        schema(&format!("f{i}")),
                        i,
                        PromotedBy::Auto,
                    )
                    .await
                    .unwrap()
                    .sequence
                })
            })
            .collect();
        let mut seqs = Vec::new();
        for t in tasks {
            seqs.push(t.await.unwrap());
        }
        seqs.sort();
        assert_eq!(seqs, (1..=8).collect::<Vec<u32>>());
    }
}
