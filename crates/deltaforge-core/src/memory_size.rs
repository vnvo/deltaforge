//! The decoded memory of an [`Event`]: what the event itself allocates.
//!
//! The byte caps (`batch.max_bytes`, `max_tx_bytes`, the source queue bound)
//! count [`Event::size_bytes`], which holds this number. It is the size of
//! the struct plus the capacity of every string, list and map the event
//! owns. Shared `Arc` data (the checkpoint, the durable watermark) is not
//! counted: the source owns it and the rows of one source event share it,
//! so counting it in each row would stop a `fail` pipeline far below the
//! memory it holds (a MySQL GTID set with many server UUIDs is kilobytes).
//! The heap allocator's own overhead is not counted. The walk never
//! allocates.

use std::mem::size_of;

use serde_json::Value;

use crate::{Event, SourceInfo, SourcePosition, Transaction};

/// Heap bytes of an optional string.
fn opt_str(s: &Option<String>) -> usize {
    s.as_ref().map_or(0, String::capacity)
}

/// Heap bytes of a JSON value (its inline part is counted by its owner).
pub(crate) fn json_heap_size(v: &Value) -> usize {
    match v {
        Value::Null | Value::Bool(_) | Value::Number(_) => 0,
        Value::String(s) => s.capacity(),
        Value::Array(a) => {
            a.capacity() * size_of::<Value>()
                + a.iter().map(json_heap_size).sum::<usize>()
        }
        Value::Object(m) => m
            .iter()
            .map(|(k, v)| {
                size_of::<(String, Value)>() + k.capacity() + json_heap_size(v)
            })
            .sum(),
    }
}

fn position_heap(p: &SourcePosition) -> usize {
    opt_str(&p.gtid)
        + opt_str(&p.file)
        + opt_str(&p.lsn)
        + opt_str(&p.tx_final_lsn)
        + opt_str(&p.sequence)
}

fn source_heap(s: &SourceInfo) -> usize {
    s.version.capacity()
        + s.connector.capacity()
        + s.name.capacity()
        + s.db.capacity()
        + opt_str(&s.schema)
        + s.table.capacity()
        + opt_str(&s.snapshot)
        + position_heap(&s.position)
}

fn transaction_heap(t: &Transaction) -> usize {
    t.id.capacity()
}

impl Event {
    /// The memory this event holds: its struct and every allocation it owns.
    pub fn memory_size(&self) -> usize {
        let rows = [&self.before, &self.after]
            .into_iter()
            .flatten()
            .map(|r| r.heap_size())
            .sum::<usize>();
        let routing = self.routing.as_ref().map_or(0, |r| {
            opt_str(&r.topic)
                + opt_str(&r.key)
                + r.headers.as_ref().map_or(0, |h| {
                    h.capacity() * size_of::<(String, String)>()
                        + h.iter()
                            .map(|(k, v)| k.capacity() + v.capacity())
                            .sum::<usize>()
                })
        });
        let tags = self.tags.as_ref().map_or(0, |t| {
            t.capacity() * size_of::<String>()
                + t.iter().map(String::capacity).sum::<usize>()
        });
        size_of::<Event>()
            + rows
            + source_heap(&self.source)
            + self.transaction.as_ref().map_or(0, transaction_heap)
            + opt_str(&self.tenant_id)
            + opt_str(&self.schema_version)
            + self.ddl.as_ref().map_or(0, json_heap_size)
            + opt_str(&self.trace_id)
            + tags
            + opt_str(&self.synthetic)
            + routing
    }

    /// Set [`Event::size_bytes`] to [`Event::memory_size`].
    pub fn stamp_memory_size(&mut self) {
        self.size_bytes = self.memory_size();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::canonical::{CanonicalRow, CanonicalValue, DbValue, Document};
    use crate::{EventId, Op, SourceBoundary, TypeMapping};
    use serde_json::json;

    fn source() -> SourceInfo {
        SourceInfo {
            version: "v".into(),
            connector: "mysql".into(),
            name: "p".into(),
            ts_ms: 0,
            db: "d".into(),
            schema: None,
            table: "t".into(),
            snapshot: None,
            position: SourcePosition::default(),
        }
    }

    fn event(
        before: Option<CanonicalRow>,
        after: Option<CanonicalRow>,
    ) -> Event {
        Event::new_row(
            EventId::mysql_row_server(1, "f", 1, 0),
            source(),
            Op::Update,
            before,
            after,
            TypeMapping::V2,
            0,
            0,
        )
    }

    fn row(columns: Vec<(String, CanonicalValue)>) -> CanonicalRow {
        CanonicalRow::new(columns).expect("row")
    }

    fn text(s: String) -> CanonicalValue {
        CanonicalValue::Db(DbValue::Text(s))
    }

    #[test]
    fn a_bare_event_counts_at_least_its_struct() {
        assert!(event(None, None).memory_size() >= size_of::<Event>());
    }

    #[test]
    fn a_text_value_counts_its_capacity() {
        let small =
            event(None, Some(row(vec![("a".into(), text(String::new()))])));
        let big = event(
            None,
            Some(row(vec![("a".into(), text(String::with_capacity(10_000)))])),
        );
        assert!(big.memory_size() >= small.memory_size() + 10_000);
    }

    #[test]
    fn a_column_counts_its_slot_and_name() {
        // `vec![]` allocates exactly its items: no spare capacity.
        let one = vec![("x".to_string(), CanonicalValue::Null)];
        let two = vec![
            ("x".to_string(), CanonicalValue::Null),
            ("abc".to_string(), CanonicalValue::Null),
        ];
        let a = event(None, Some(row(one))).memory_size();
        let b = event(None, Some(row(two))).memory_size();
        assert!(
            b >= a + size_of::<(String, CanonicalValue)>() + 3,
            "{a} {b}"
        );
    }

    #[test]
    fn a_before_image_counts() {
        let before = row(vec![("a".into(), text("y".repeat(500)))]);
        let need = before.heap_size();
        let after = row(vec![("a".into(), text("z".repeat(10)))]);
        let only = event(None, Some(after.clone())).memory_size();
        let both = event(Some(before), Some(after)).memory_size();
        assert!(both >= only + need, "{only} {both} {need}");
        assert!(need >= 500);
    }

    #[test]
    fn a_ddl_body_counts() {
        let plain = event(None, None);
        let mut ddl = event(None, None);
        ddl.ddl = Some(json!({"sql": "x".repeat(50_000)}));
        assert!(ddl.memory_size() >= plain.memory_size() + 50_000);
    }

    #[test]
    fn a_document_is_walked_not_serialized() {
        let doc = CanonicalValue::Document(Document::new(
            json!({"k": "d".repeat(20_000)}),
        ));
        assert!(doc.heap_size() >= 20_000);
    }

    #[test]
    fn a_shared_checkpoint_is_not_counted() {
        // The rows of one source event share its checkpoint (`Arc`); a
        // MySQL GTID set with many server UUIDs makes it kilobytes.
        let plain = event(None, None);
        let mut held = event(None, None);
        held.boundary = Some(SourceBoundary {
            checkpoint: crate::CheckpointMeta::from_vec(vec![b'g'; 5_000]),
            durable_watermark: Some(std::sync::Arc::from(vec![b'w'; 5_000])),
        });
        assert_eq!(held.memory_size(), plain.memory_size());
    }

    #[test]
    fn stamp_sets_size_bytes() {
        let mut ev =
            event(None, Some(row(vec![("a".into(), text("v".into()))])));
        ev.stamp_memory_size();
        assert_eq!(ev.size_bytes, ev.memory_size());
        assert!(ev.size_bytes > 0);
    }
}
