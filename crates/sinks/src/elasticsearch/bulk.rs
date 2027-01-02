//! Build the NDJSON `_bulk` request body and parse the per-item response.
//!
//! Each action uses `version_type=external` with the source-derived version, so
//! ES keeps the highest version per `_id`. A per-item `409 version_conflict`
//! means the doc was already superseded by a newer version — success, not a
//! failure.

use deltaforge_core::SinkError;
use serde_json::{Value, json};

/// One document operation. `doc: None` is a delete; `Some` is an index/upsert.
pub struct BulkAction {
    pub index: String,
    pub id: String,
    pub version: u64,
    pub doc: Option<Value>,
}

/// Outcome of a single bulk item, aligned by position with the input actions.
#[derive(Debug, PartialEq, Eq)]
pub enum ItemOutcome {
    /// Applied.
    Ok,
    /// Rejected as a stale version (`409 version_conflict`) — already superseded.
    Superseded,
    /// Non-retryable per-document error (e.g. mapping conflict).
    Failed(String),
    /// The cluster could not take the item now (`429`, `408`, a `5xx`):
    /// the whole batch is sent again, never dead-lettered.
    Retry(String),
    /// The write alias the action targeted does not exist: the fence moved
    /// (or the index is gone). Fatal for the batch, never dead-lettered.
    Fenced,
}

/// Build the NDJSON `_bulk` body: an action line per item, plus a document line
/// for non-deletes. Ends with a trailing newline (required by ES).
pub fn build_bulk_body(actions: &[BulkAction]) -> Vec<u8> {
    let mut out = String::new();
    for a in actions {
        let meta = json!({
            "_index": a.index,
            "_id": a.id,
            "version": a.version,
            "version_type": "external_gte",
        });
        if let Some(doc) = &a.doc {
            out.push_str(&json!({ "index": meta }).to_string());
            out.push('\n');
            out.push_str(&doc.to_string());
            out.push('\n');
        } else {
            out.push_str(&json!({ "delete": meta }).to_string());
            out.push('\n');
        }
    }
    out.into_bytes()
}

/// Parse a `_bulk` response body into one `ItemOutcome` per item (in order).
pub fn parse_bulk_response(body: &[u8]) -> Result<Vec<ItemOutcome>, SinkError> {
    let v: Value =
        serde_json::from_slice(body).map_err(|e| SinkError::Serialization {
            details: format!("elasticsearch bulk response parse: {e}").into(),
        })?;
    let items = v.get("items").and_then(|i| i.as_array()).ok_or_else(|| {
        SinkError::Serialization {
            details: "elasticsearch bulk response missing 'items'".into(),
        }
    })?;

    let mut outcomes = Vec::with_capacity(items.len());
    for item in items {
        // Each item is a single-key object: {"index": {...}} or {"delete": {...}}.
        let (op, action) = item
            .as_object()
            .and_then(|o| o.iter().next())
            .ok_or_else(|| SinkError::Serialization {
                details: "elasticsearch bulk item malformed".into(),
            })?;
        let status = action.get("status").and_then(|s| s.as_u64()).unwrap_or(0);
        let error_type = action
            .get("error")
            .and_then(|e| e.get("type"))
            .and_then(|t| t.as_str());
        outcomes.push(match status {
            200..=299 => ItemOutcome::Ok,
            // Every action targets the sink's write alias: an unknown index
            // means the alias is gone (`require_alias`, or the auto-create
            // rule for a delete).
            404 if error_type == Some("index_not_found_exception") => {
                ItemOutcome::Fenced
            }
            // Delete of a missing doc is fine (already absent). Any other
            // 404 did not apply the action.
            404 if op == "delete" && action.get("error").is_none() => {
                ItemOutcome::Ok
            }
            // Only a version conflict means a newer version is stored.
            409 if error_type == Some("version_conflict_engine_exception") => {
                ItemOutcome::Superseded
            }
            _ => {
                let err = action.get("error");
                let text = |err: Option<&Value>| {
                    let kind = err
                        .and_then(|e| e.get("type"))
                        .and_then(|t| t.as_str())
                        .unwrap_or("unknown");
                    let reason = err
                        .and_then(|e| e.get("reason"))
                        .and_then(|r| r.as_str())
                        .unwrap_or("");
                    format!("{status} {kind}: {reason}")
                };
                if matches!(status, 408 | 429 | 500..=599)
                    || error_type == Some("es_rejected_execution_exception")
                {
                    outcomes.push(ItemOutcome::Retry(text(err)));
                    continue;
                }
                let kind = err
                    .and_then(|e| e.get("type"))
                    .and_then(|t| t.as_str())
                    .unwrap_or("unknown");
                let reason = err
                    .and_then(|e| e.get("reason"))
                    .and_then(|r| r.as_str())
                    .unwrap_or("");
                ItemOutcome::Failed(format!("{status} {kind}: {reason}"))
            }
        });
    }
    Ok(outcomes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_removed_write_alias_is_fenced_not_a_missing_document() {
        let body = json!({"errors": true, "items": [
            {"delete": {"_index": "i", "_id": "1", "status": 404, "result": "not_found"}},
            {"index": {"_index": "df-w-a-b", "_id": "2", "status": 404,
                "error": {"type": "index_not_found_exception",
                          "reason": "no such index [df-w-a-b] and [require_alias] request flag is [true]"}}},
            {"delete": {"_index": "df-w-a-b", "_id": "3", "status": 404,
                "error": {"type": "index_not_found_exception",
                          "reason": "[action.auto_create_index] contains [-df-w-*]"}}}
        ]});
        let out = parse_bulk_response(body.to_string().as_bytes()).unwrap();
        assert_eq!(
            out,
            [ItemOutcome::Ok, ItemOutcome::Fenced, ItemOutcome::Fenced]
        );
    }

    /// A per-item 429, 408, 5xx or rejected execution is a retry of the
    /// batch, never a document failure; a 400 is a document failure.
    #[test]
    fn overloaded_items_are_retried_not_dead_lettered() {
        let item = |status: u64, ty: &str| {
            json!({"index": {"_index": "i", "_id": "1", "status": status,
                "error": {"type": ty, "reason": "r"}}})
        };
        let body = json!({"errors": true, "items": [
            item(429, "es_rejected_execution_exception"),
            item(503, "unavailable_shards_exception"),
            item(500, "x"),
            item(408, "x"),
            item(504, "x"),
            item(400, "es_rejected_execution_exception"),
            item(400, "mapper_parsing_exception"),
        ]});
        let out = parse_bulk_response(body.to_string().as_bytes()).unwrap();
        for o in &out[..6] {
            assert!(matches!(o, ItemOutcome::Retry(_)), "{o:?}");
        }
        assert!(matches!(out[6], ItemOutcome::Failed(_)), "{:?}", out[6]);
    }

    /// A 404 on an index action and a 409 that is not a version conflict
    /// did not apply: they are failures, never successes.
    #[test]
    fn only_known_outcomes_count_as_applied() {
        let body = json!({"errors": true, "items": [
            {"index": {"_id": "1", "status": 404,
                "error": {"type": "shard_not_found_exception", "reason": "x"}}},
            {"index": {"_id": "2", "status": 409,
                "error": {"type": "circuit_breaking_exception", "reason": "y"}}},
            {"index": {"_id": "3", "status": 409,
                "error": {"type": "version_conflict_engine_exception", "reason": "z"}}},
            {"delete": {"_id": "4", "status": 404, "result": "not_found"}},
            {"delete": {"_id": "5", "status": 404,
                "error": {"type": "shard_not_found_exception", "reason": "w"}}}
        ]});
        let out = parse_bulk_response(body.to_string().as_bytes()).unwrap();
        assert!(matches!(out[0], ItemOutcome::Failed(_)));
        assert!(matches!(out[1], ItemOutcome::Failed(_)));
        assert_eq!(out[2], ItemOutcome::Superseded);
        assert_eq!(out[3], ItemOutcome::Ok);
        assert!(matches!(out[4], ItemOutcome::Failed(_)));
    }

    #[test]
    fn builds_index_and_delete_lines() {
        let acts = vec![
            BulkAction {
                index: "i".into(),
                id: "1".into(),
                version: 5,
                doc: Some(json!({"id": 1, "name": "a"})),
            },
            BulkAction {
                index: "i".into(),
                id: "2".into(),
                version: 6,
                doc: None,
            },
        ];
        let body = String::from_utf8(build_bulk_body(&acts)).unwrap();
        assert!(body.ends_with('\n'));
        let lines: Vec<&str> = body.lines().collect();
        assert_eq!(lines.len(), 3); // index-action + doc + delete-action

        let a0: Value = serde_json::from_str(lines[0]).unwrap();
        assert_eq!(a0["index"]["_index"], "i");
        assert_eq!(a0["index"]["_id"], "1");
        assert_eq!(a0["index"]["version"], 5);
        assert_eq!(a0["index"]["version_type"], "external_gte");

        let d0: Value = serde_json::from_str(lines[1]).unwrap();
        assert_eq!(d0["name"], "a");

        let a1: Value = serde_json::from_str(lines[2]).unwrap();
        assert_eq!(a1["delete"]["_id"], "2");
        assert_eq!(a1["delete"]["version_type"], "external_gte");
    }

    #[test]
    fn parses_success_conflict_and_failure() {
        let resp = json!({
            "errors": true,
            "items": [
                {"index": {"status": 200}},
                {"index": {"status": 409, "error": {"type": "version_conflict_engine_exception", "reason": "old"}}},
                {"index": {"status": 400, "error": {"type": "mapper_parsing_exception", "reason": "bad"}}},
                {"delete": {"status": 404}}
            ]
        })
        .to_string();
        let out = parse_bulk_response(resp.as_bytes()).unwrap();
        assert_eq!(out[0], ItemOutcome::Ok);
        assert_eq!(out[1], ItemOutcome::Superseded);
        match &out[2] {
            ItemOutcome::Failed(m) => {
                assert!(m.contains("mapper_parsing_exception"), "{m}");
                assert!(m.contains("bad"), "{m}");
            }
            other => panic!("expected Failed, got {other:?}"),
        }
        assert_eq!(out[3], ItemOutcome::Ok, "delete-missing is not a failure");
    }

    #[test]
    fn errors_on_missing_items() {
        assert!(parse_bulk_response(b"{}").is_err());
        assert!(parse_bulk_response(b"not json").is_err());
    }
}
