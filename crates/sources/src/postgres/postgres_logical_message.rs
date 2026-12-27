//! PostgreSQL logical decoding message → DeltaForge Event.
//!
//! Converts `ReplicationEvent::Message` fields into synthetic Events.
//! When the message prefix matches the source's outbox AllowList, the event
//! is tagged with `__outbox` sentinel for the OutboxProcessor.
//! Otherwise uses `__wal_message` for generic passthrough.
//!
//! A message's content is arbitrary bytes: the event's row is one column,
//! `content`, holding them as canonical [`CanonicalValue::Bytes`]. Only an
//! outbox message, whose contract is a JSON object, is its fields, each an
//! untyped [`CanonicalValue::Document`]; an outbox message that is not a JSON
//! object keeps its bytes (the outbox processor then finds none of its
//! fields).

use bytes::Bytes;
use common::AllowList;
use serde_json::Value;
use tracing::{debug, warn};

use deltaforge_core::canonical::{CanonicalRow, CanonicalValue, Document};
use deltaforge_core::{Event, Op, SourceInfo, SourcePosition, TypeMapping};
use pgwire_replication::Lsn;

use deltaforge_config::OUTBOX_SCHEMA_SENTINEL;

/// Schema sentinel for non-outbox WAL messages.
pub const WAL_MESSAGE_SCHEMA: &str = "__wal_message";

/// The column holding a message's bytes.
pub const CONTENT_COLUMN: &str = "content";

/// The row of a message: an outbox message's JSON object fields, or the
/// content bytes.
fn message_row(content: &[u8], outbox: bool) -> CanonicalRow {
    if outbox {
        match serde_json::from_slice::<Value>(content) {
            Ok(Value::Object(fields)) => {
                return CanonicalRow::new(
                    fields
                        .into_iter()
                        .map(|(k, v)| {
                            (k, CanonicalValue::Document(Document::new(v)))
                        })
                        .collect(),
                )
                .expect("JSON object keys are unique");
            }
            _ => warn!(
                "outbox message content is not a JSON object; kept as bytes"
            ),
        }
    }
    CanonicalRow::new(vec![(
        CONTENT_COLUMN.to_string(),
        CanonicalValue::Bytes(content.to_vec()),
    )])
    .expect("one column")
}

/// Build a DeltaForge Event from a logical decoding message.
///
/// If `outbox_prefixes` is non-empty and the prefix matches,
/// the event is tagged with `__outbox` sentinel.
#[allow(clippy::too_many_arguments)]
pub fn to_event(
    event_id: deltaforge_core::EventId,
    prefix: &str,
    content: &Bytes,
    lsn: Lsn,
    pipeline_name: &str,
    database: &str,
    tx_id: Option<u32>,
    commit_time_micros: Option<i64>,
    outbox_prefixes: &AllowList,
    type_mapping: TypeMapping,
) -> Event {
    let is_outbox =
        !outbox_prefixes.is_empty() && outbox_prefixes.matches_name(prefix);
    let after = message_row(content, is_outbox);
    let schema = if is_outbox {
        OUTBOX_SCHEMA_SENTINEL
    } else {
        WAL_MESSAGE_SCHEMA
    };

    let ts_ms = commit_time_micros
        .map(|us| {
            const PG_EPOCH_OFFSET_US: i64 = 946_684_800_000_000;
            (us + PG_EPOCH_OFFSET_US) / 1000
        })
        .unwrap_or_else(|| {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as i64
        });

    let source = SourceInfo {
        version: env!("CARGO_PKG_VERSION").into(),
        connector: "postgresql".into(),
        name: pipeline_name.into(),
        ts_ms,
        db: database.into(),
        schema: Some(schema.into()),
        table: prefix.into(),
        snapshot: None,
        position: SourcePosition::default(),
    };

    debug!(prefix = %prefix, lsn = %lsn, tx_id = ?tx_id, schema = schema, "emitted WAL message event");

    let mut event = Event::new_row(
        event_id,
        source,
        Op::Create,
        None,
        Some(after),
        type_mapping,
        ts_ms,
        0, // sized by the source queue
    );
    // A transactional message occurs inside a BEGIN/COMMIT, so stamp it with the
    // transaction id (like DML/DDL rows). Without this the coordinator treats it as
    // a standalone boundary and can flush/checkpoint mid-transaction, splitting the
    // surrounding transaction. Non-transactional messages (`tx_id == None`) are their
    // own boundary and stay unstamped.
    if let Some(xid) = tx_id {
        event.transaction = Some(deltaforge_core::Transaction {
            id: xid.to_string(),
            total_order: None,
            data_collection_order: None,
            split: false,
        });
    }
    event
}

#[cfg(test)]
mod tests {
    use super::*;

    fn msg_id() -> deltaforge_core::EventId {
        deltaforge_core::EventId::logical_message(
            &deltaforge_core::SourceLineage::Postgres {
                system_identifier: 1,
            },
            "0/1",
            0,
        )
    }

    fn allow(patterns: &[&str]) -> AllowList {
        AllowList::from_strs(patterns)
    }

    #[test]
    fn matching_prefix_tags_outbox() {
        let ev = to_event(
            msg_id(),
            "outbox",
            &Bytes::from(r#"{"id":"1"}"#),
            Lsn::from(1u64),
            "p",
            "db",
            None,
            None,
            &allow(&["outbox"]),
            TypeMapping::V2,
        );
        assert_eq!(ev.source.schema.as_deref(), Some(OUTBOX_SCHEMA_SENTINEL));
    }

    #[test]
    fn glob_prefix_match() {
        let ev = to_event(
            msg_id(),
            "outbox_orders",
            &Bytes::from(r#"{}"#),
            Lsn::from(1u64),
            "p",
            "db",
            None,
            None,
            &allow(&["outbox_%"]),
            TypeMapping::V2,
        );
        assert_eq!(ev.source.schema.as_deref(), Some(OUTBOX_SCHEMA_SENTINEL));
    }

    #[test]
    fn transactional_message_is_stamped_with_transaction_id() {
        // A transactional logical message occurs inside a BEGIN/COMMIT; it MUST
        // carry the transaction id so the coordinator folds it into the open
        // transaction instead of treating it as a standalone boundary (which would
        // split the surrounding transaction).
        let ev = to_event(
            msg_id(),
            "outbox",
            &Bytes::from(r#"{"id":"1"}"#),
            Lsn::from(1u64),
            "p",
            "db",
            Some(4242),
            None,
            &allow(&["outbox"]),
            TypeMapping::V2,
        );
        assert_eq!(
            ev.transaction.as_ref().map(|t| t.id.as_str()),
            Some("4242"),
            "transactional message must be stamped with its tx id"
        );
    }

    #[test]
    fn non_transactional_message_has_no_transaction() {
        // A non-transactional message occurs outside BEGIN/COMMIT and is its own
        // boundary - it must NOT be stamped with a transaction id.
        let ev = to_event(
            msg_id(),
            "audit",
            &Bytes::from(r#"{}"#),
            Lsn::from(1u64),
            "p",
            "db",
            None,
            None,
            &allow(&["outbox"]),
            TypeMapping::V2,
        );
        assert!(
            ev.transaction.is_none(),
            "non-transactional message must not carry a transaction id"
        );
    }

    #[test]
    fn non_matching_prefix_tags_wal_message() {
        let ev = to_event(
            msg_id(),
            "audit",
            &Bytes::from(r#"{}"#),
            Lsn::from(1u64),
            "p",
            "db",
            None,
            None,
            &allow(&["outbox"]),
            TypeMapping::V2,
        );
        assert_eq!(ev.source.schema.as_deref(), Some(WAL_MESSAGE_SCHEMA));
    }

    #[test]
    fn empty_allow_list_tags_wal_message() {
        let ev = to_event(
            msg_id(),
            "outbox",
            &Bytes::from(r#"{}"#),
            Lsn::from(1u64),
            "p",
            "db",
            None,
            None,
            &AllowList::new(&[]),
            TypeMapping::V2,
        );
        assert_eq!(ev.source.schema.as_deref(), Some(WAL_MESSAGE_SCHEMA));
    }

    fn content(prefix: &str, bytes: &[u8], outbox: &[&str]) -> CanonicalRow {
        to_event(
            msg_id(),
            prefix,
            &Bytes::copy_from_slice(bytes),
            Lsn::from(0u64),
            "p",
            "db",
            None,
            None,
            &allow(outbox),
            TypeMapping::V2,
        )
        .after
        .unwrap()
    }

    #[test]
    fn any_message_content_is_kept_as_bytes() {
        // Not JSON, or JSON: a non-outbox message is its bytes, never skipped.
        for bytes in [&b"nope"[..], &b"\xff\x00"[..], &br#"{"a":1}"#[..]] {
            let row = content("audit", bytes, &[]);
            assert_eq!(
                row.get(CONTENT_COLUMN),
                Some(&CanonicalValue::Bytes(bytes.to_vec()))
            );
            assert_eq!(row.len(), 1);
        }
    }

    #[test]
    fn an_outbox_message_is_its_json_fields_as_documents() {
        let row =
            content("outbox", br#"{"payload":{"b":1},"id":"7"}"#, &["outbox"]);
        assert_eq!(
            row.get("payload"),
            Some(&CanonicalValue::Document(Document::new(
                serde_json::json!({"b": 1})
            )))
        );
        assert_eq!(
            row.get("id"),
            Some(&CanonicalValue::Document(Document::new(serde_json::json!(
                "7"
            ))))
        );
        // Not a JSON object: its bytes, for the outbox processor to refuse.
        let row = content("outbox", b"[1,2]", &["outbox"]);
        assert_eq!(
            row.get(CONTENT_COLUMN),
            Some(&CanonicalValue::Bytes(b"[1,2]".to_vec()))
        );
    }
}
