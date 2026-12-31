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

    pub(crate) fn key(&self, e: &Event) -> Result<String, KeyError> {
        let table = e.source.full_table_name();
        let no_row = e.ddl.is_some()
            || e.op == deltaforge_core::Op::Truncate
            || (e.after.is_none() && e.before.is_none());
        let Some(lookup) = self.lookup.as_ref().filter(|_| !no_row) else {
            return Ok(table);
        };
        let cached = self
            .cache
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&table)
            .cloned();
        let pk = match cached {
            Some(pk) => pk,
            None => {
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
                    .insert(table.clone(), cols.primary_key.clone());
                cols.primary_key
            }
        };
        row_key(e, &table, &pk).map_err(KeyError::Missing)
    }
}

/// `table`, then `|` and each value of `pk`: from the after image, else
/// (a column the after image does not carry, as under a MySQL MINIMAL row
/// image) from the before image. Strings as they are, other values as JSON
/// text. A column that neither image carries is an error.
pub(crate) fn row_key(
    e: &Event,
    table: &str,
    pk: &[String],
) -> Result<String, String> {
    if pk.is_empty() {
        return Ok(table.to_string());
    }
    let images: Vec<_> = [e.after.as_ref(), e.before.as_ref()]
        .into_iter()
        .flatten()
        .map(|r| {
            (
                r,
                deltaforge_core::canonical::view::row_view(r, e.type_mapping),
            )
        })
        .collect();
    let mut key = table.to_string();
    for col in pk {
        let value = images.iter().find_map(|(image, view)| {
            if let Some(deltaforge_core::CanonicalValue::Unchanged) =
                image.get(col)
            {
                return None;
            }
            match view.get(col) {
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
        match v {
            serde_json::Value::String(s) => key.push_str(s),
            other => key.push_str(&other.to_string()),
        }
    }
    Ok(key)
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
}
