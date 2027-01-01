//! The default message key of the Kafka, SQS, SNS and Kinesis sinks: the
//! table and the row's primary key values.

use std::collections::HashMap;
use std::sync::Mutex;

use deltaforge_core::Event;

/// The runner's table lookup: `namespace.table` to its columns and primary
/// key (`Ok(None)`: not known yet).
pub type TableResolver = crate::elasticsearch::EsSchemaResolver;

/// Why an event has no default key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum KeyError {
    /// The lookup does not know the table yet, or cannot be read: the batch
    /// fails and replays.
    NotReady(String),
    /// A primary key column has no value in the row: this event fails.
    Missing(String),
}

/// The sink error of a key error: `NotReady` fails the batch (it
/// replays); `Missing` fails only that event, as a DLQ-eligible
/// `sink_conversion_failed` incident of class `key_missing`.
pub(crate) fn key_error(
    sink_id: &str,
    err: KeyError,
) -> deltaforge_core::SinkError {
    use deltaforge_core::incident::{
        CauseCode, Component, EvidenceKey as K, ReasonCode, Retryability,
        SafetyState,
    };
    use deltaforge_core::{IncidentDraft, SinkError};
    match err {
        KeyError::NotReady(why) => {
            SinkError::Other(anyhow::anyhow!("sink {sink_id}: {why}"))
        }
        KeyError::Missing(why) => {
            let draft = IncidentDraft::new(
                ReasonCode::SinkConversionFailed,
                Component::Sink {
                    id: sink_id.to_string(),
                },
                Retryability::OperatorAction,
                SafetyState::HaltedSafe,
                CauseCode::SinkSerialization,
            )
            .discriminate("class", "key_missing")
            .with_evidence(|ev| {
                ev.text(K::SinkId, sink_id)
                    .text(K::ReasonClass, "key_missing");
            });
            SinkError::incident(
                draft,
                SinkError::Serialization {
                    details: format!("sink {sink_id}: {why}").into(),
                },
            )
        }
    }
}

/// The default key of events: the table, then `|` and each primary key
/// value. No lookup, a table without a primary key, or an event without a
/// row (DDL, TRUNCATE, a dropped collection): the table.
pub(crate) struct DefaultKey {
    lookup: Option<TableResolver>,
    /// The primary key of each table seen since `begin_batch`.
    cache: Mutex<HashMap<String, Vec<String>>>,
}

impl DefaultKey {
    pub(crate) fn new(lookup: Option<TableResolver>) -> Self {
        Self {
            lookup,
            cache: Mutex::new(HashMap::new()),
        }
    }

    /// Forget the primary keys, so a change takes effect at this batch.
    pub(crate) fn begin_batch(&self) {
        self.cache.lock().unwrap_or_else(|p| p.into_inner()).clear();
    }

    /// Whether `e`'s key needs the lookup: a row of a source table. An
    /// event without a row (DDL, TRUNCATE, a dropped collection) or built by
    /// a processor (`synthetic`: its row is not the table's) uses the table.
    fn needs_lookup(&self, e: &Event) -> bool {
        self.lookup.is_some()
            && e.ddl.is_none()
            && e.synthetic.is_none()
            && e.op != deltaforge_core::Op::Truncate
            && (e.after.is_some() || e.before.is_some())
    }

    fn cached(&self, table: &str) -> Option<Vec<String>> {
        self.cache
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(table)
            .cloned()
    }

    /// Look up `e`'s table (once per batch), without building the key.
    pub(crate) fn ensure(&self, e: &Event) -> Result<(), KeyError> {
        let Some(lookup) =
            self.lookup.as_ref().filter(|_| self.needs_lookup(e))
        else {
            return Ok(());
        };
        let table = e.source.full_table_name();
        if self.cached(&table).is_some() {
            return Ok(());
        }
        let cols = lookup(&table)
            .map_err(|err| {
                KeyError::NotReady(format!(
                    "the schema of {table} cannot be read: {err}"
                ))
            })?
            .ok_or_else(|| {
                KeyError::NotReady(format!(
                    "no schema yet for source table {table}"
                ))
            })?;
        self.cache
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(table, cols.primary_key);
        Ok(())
    }

    /// `e`'s key from the cache only: `None` when the table must be looked
    /// up first (`ensure`). It never calls the lookup, so it is safe on
    /// threads without a runtime.
    pub(crate) fn key_if_cached(
        &self,
        e: &Event,
    ) -> Option<Result<String, KeyError>> {
        let table = e.source.full_table_name();
        if !self.needs_lookup(e) {
            return Some(Ok(table_key(&table)));
        }
        let pk = self.cached(&table)?;
        Some(row_key(e, &table, &pk).map_err(KeyError::Missing))
    }

    pub(crate) fn key(&self, e: &Event) -> Result<String, KeyError> {
        self.ensure(e)?;
        self.key_if_cached(e).expect("ensure looked the table up")
    }
}

/// `table`, then `|` and each value of `pk`: from the after image, else
/// (a column the after image does not carry, as under a MySQL MINIMAL row
/// image) from the before image. Other values are JSON text; a string is
/// itself unless it reads as JSON (`"7"`, `true`, `"x"` with its quotes),
/// then its JSON text, so the string `"7"` and the number `7` differ. In
/// the table and every value, `\` and `|` are escaped with `\`, so two
/// different keys never give the same text (`("a|b", "c")` is `a\|b|c`,
/// `("a", "b|c")` is `a|b\|c`). A column that neither image carries is an
/// error.
pub(crate) fn row_key(
    e: &Event,
    table: &str,
    pk: &[String],
) -> Result<String, String> {
    if pk.is_empty() {
        return Ok(table_key(table));
    }
    let images: Vec<_> = [e.after.as_ref(), e.before.as_ref()]
        .into_iter()
        .flatten()
        .collect();
    let mut key = String::with_capacity(table.len() + 16 * pk.len());
    push_escaped(&mut key, table);
    for col in pk {
        let value = images.iter().find_map(|image| {
            if let Some(deltaforge_core::CanonicalValue::Unchanged) =
                image.get(col)
            {
                return None;
            }
            match deltaforge_core::canonical::view::column_view(
                image,
                col,
                e.type_mapping,
            ) {
                None | Some(serde_json::Value::Null) => None,
                Some(v) => Some(v),
            }
        });
        let Some(v) = value else {
            return Err(format!(
                "the primary key column {col} has no value in the row"
            ));
        };
        key.push('|');
        let text = match v {
            serde_json::Value::String(s)
                if serde_json::from_str::<serde_json::Value>(&s).is_err() =>
            {
                s
            }
            other => other.to_string(),
        };
        push_escaped(&mut key, &text);
    }
    Ok(key)
}

/// The key of an event without key values: the table, escaped as in
/// [`row_key`] (a table `a|b` never shares a key with row `b` of table `a`).
fn table_key(table: &str) -> String {
    let mut key = String::with_capacity(table.len());
    push_escaped(&mut key, table);
    key
}

/// `text` onto `key` with `\` before every `\` and `|`.
fn push_escaped(key: &mut String, text: &str) {
    for c in text.chars() {
        if matches!(c, '\\' | '|') {
            key.push('\\');
        }
        key.push(c);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn lookup(pk: &[&str], calls: Arc<AtomicUsize>) -> TableResolver {
        let pk: Vec<String> = pk.iter().map(|s| s.to_string()).collect();
        Arc::new(move |_t: &str| {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok(Some(crate::clickhouse::TableColumns {
                columns: vec![],
                primary_key: pk.clone(),
            }))
        })
    }

    fn row() -> deltaforge_core::Event {
        crate::test_registry::row_event()
    }

    #[test]
    fn the_key_is_the_table_and_primary_key() {
        let dk = DefaultKey::new(Some(lookup(&["id"], Default::default())));
        assert_eq!(dk.key(&row()).unwrap(), "shop.orders|7");
        assert_eq!(DefaultKey::new(None).key(&row()).unwrap(), "shop.orders");
    }

    #[test]
    fn not_ready_and_missing_are_told_apart() {
        let dk = DefaultKey::new(Some(Arc::new(|_t: &str| Ok(None))));
        assert!(matches!(dk.key(&row()), Err(KeyError::NotReady(_))));
        let dk = DefaultKey::new(Some(lookup(
            &["id", "region"],
            Default::default(),
        )));
        assert!(
            matches!(dk.key(&row()), Err(KeyError::Missing(m)) if m.contains("region"))
        );
    }

    #[test]
    fn the_cache_is_cleared_per_batch() {
        let calls = Arc::new(AtomicUsize::new(0));
        let dk = DefaultKey::new(Some(lookup(&["id"], calls.clone())));
        dk.key(&row()).unwrap();
        dk.key(&row()).unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        dk.begin_batch();
        dk.key(&row()).unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn synthetic_events_use_the_table() {
        // A transaction processor's grouped event: the source of its first
        // row, a row without the primary key.
        let calls = Arc::new(AtomicUsize::new(0));
        let dk = DefaultKey::new(Some(lookup(&["id"], calls.clone())));
        let mut e = row();
        e.synthetic = Some("tx".into());
        e.after = Some(deltaforge_core::canonical::fixture::row(
            serde_json::json!({"transaction": {"id": "1"}, "tables": ["shop.orders"]}),
        ));
        assert_eq!(dk.key(&e).unwrap(), "shop.orders");
        assert_eq!(calls.load(Ordering::SeqCst), 0, "no lookup");
    }

    #[test]
    fn ensure_fills_the_cache_and_key_if_cached_reads_only_the_cache() {
        let calls = Arc::new(AtomicUsize::new(0));
        let dk = DefaultKey::new(Some(lookup(&["id"], calls.clone())));
        assert!(dk.key_if_cached(&row()).is_none(), "not looked up yet");
        dk.ensure(&row()).unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(dk.key_if_cached(&row()).unwrap().unwrap(), "shop.orders|7");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        // No lookup needed (no resolver): known at once.
        let none = DefaultKey::new(None);
        assert_eq!(none.key_if_cached(&row()).unwrap().unwrap(), "shop.orders");
        let nr = DefaultKey::new(Some(Arc::new(|_t: &str| Ok(None))));
        assert!(matches!(nr.ensure(&row()), Err(KeyError::NotReady(_))));
    }

    #[test]
    fn a_table_not_ready_is_not_cached() {
        let calls = Arc::new(AtomicUsize::new(0));
        let c = calls.clone();
        let dk = DefaultKey::new(Some(Arc::new(move |_t: &str| {
            c.fetch_add(1, Ordering::SeqCst);
            Ok(None)
        })));
        assert!(dk.key(&row()).is_err());
        assert!(dk.key(&row()).is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    /// A row of `table` with text columns `cols`.
    fn text_row(table: &str, cols: &[(&str, serde_json::Value)]) -> Event {
        use deltaforge_core::canonical::{
            CanonicalRow, CanonicalValue, DbValue,
        };
        let mut e = row();
        e.source.table = table.into();
        let values = cols
            .iter()
            .map(|(n, v)| {
                let cv = match v {
                    serde_json::Value::String(s) => {
                        CanonicalValue::Db(DbValue::Text(s.clone()))
                    }
                    serde_json::Value::Number(n) => CanonicalValue::Db(
                        DbValue::int(
                            n.as_i64().unwrap(),
                            deltaforge_core::canonical::IntWidth::W64,
                        )
                        .unwrap(),
                    ),
                    serde_json::Value::Bool(b) => {
                        CanonicalValue::Db(DbValue::Bool(*b))
                    }
                    _ => unreachable!(),
                };
                (n.to_string(), cv)
            })
            .collect();
        e.after = Some(CanonicalRow::new(values).unwrap());
        e
    }

    /// Different key values (separators, escapes, a string and a number of
    /// the same text, a table with a separator) never give the same key;
    /// the same values always give the same key; plain values keep their
    /// text.
    #[test]
    fn different_keys_never_share_a_text() {
        use serde_json::json;
        type Case<'a> =
            (&'a str, Vec<(&'a str, serde_json::Value)>, Vec<&'a str>);
        let cases: Vec<Case<'_>> = vec![
            (
                "items",
                vec![("a", json!("a|b")), ("b", json!("c"))],
                vec!["a", "b"],
            ),
            (
                "items",
                vec![("a", json!("a")), ("b", json!("b|c"))],
                vec!["a", "b"],
            ),
            (
                "items",
                vec![("a", json!("a\\")), ("b", json!("|c"))],
                vec!["a", "b"],
            ),
            (
                "items",
                vec![("a", json!("a\\|")), ("b", json!("c"))],
                vec!["a", "b"],
            ),
            (
                "items",
                vec![("a", json!("a")), ("b", json!("\\|c"))],
                vec!["a", "b"],
            ),
            ("items", vec![("a", json!("7"))], vec!["a"]),
            ("items", vec![("a", json!(7))], vec!["a"]),
            ("items", vec![("a", json!("\"7\""))], vec!["a"]),
            ("items", vec![("a", json!("true"))], vec!["a"]),
            ("items", vec![("a", json!(true))], vec!["a"]),
            ("items", vec![("a", json!(" 7"))], vec!["a"]),
            ("items|7", vec![("a", json!(1))], vec![]),
            ("items", vec![("a", json!("7|"))], vec!["a"]),
        ];
        let mut seen = std::collections::HashMap::new();
        for (table, cols, pk) in &cases {
            let e = text_row(table, cols);
            let pk: Vec<String> = pk.iter().map(|s| s.to_string()).collect();
            let full = e.source.full_table_name();
            let k = row_key(&e, &full, &pk).unwrap();
            assert_eq!(k, row_key(&e, &full, &pk).unwrap(), "stable");
            if let Some(other) = seen.insert(k.clone(), (table, cols)) {
                panic!("{k}: {other:?} and {:?}", (table, cols));
            }
        }
        let e = text_row("items", &[("a", json!("abc")), ("b", json!(12))]);
        assert_eq!(
            row_key(&e, "shop.items", &["a".into(), "b".into()]).unwrap(),
            "shop.items|abc|12"
        );
    }
}
