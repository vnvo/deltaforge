//! Signals: a row inserted into the signal table asks for a table job (or
//! cancels one). A signal is acted on once (its `id` is the job's request
//! id) and never delivered. Columns: `id` and `kind` (text), `data` (JSON
//! or text: `{"tables": ["database.table", ...]}`, or `{"request": "<id>"}`
//! to cancel). See `crate::snapshot_jobs::on_signal`.

use mysql_binlog_connector_rust::column::column_value::ColumnValue;
use tracing::warn;

use super::RunCtx;
use super::mysql_decode_pool::Images;
use crate::snapshot_jobs::{JobOrigin, JobStore};

/// The signal table of a running source and its job store.
pub(crate) struct Signals {
    pub db: String,
    pub table: String,
    pub jobs: JobStore,
}

/// Whether `db.table` is the signal table.
pub(super) fn is_signal_table(ctx: &RunCtx, db: &str, table: &str) -> bool {
    ctx.signals
        .as_ref()
        .is_some_and(|s| s.db == db && s.table == table)
}

/// A rows event of the signal table: inserted rows are acted on; nothing of
/// it is delivered.
pub(super) async fn on_rows(
    ctx: &RunCtx,
    db: &str,
    table: &str,
    images: &Images,
) {
    let Images::Insert { included, rows } = images else {
        return;
    };
    let Some(signals) = ctx.signals.as_ref() else {
        return;
    };
    let loaded = match ctx.schema.load_schema(db, table).await {
        Ok(l) => l,
        Err(e) => {
            warn!(source_id = %ctx.source_id, error = %e, "signal table schema not loaded; signal ignored");
            return;
        }
    };
    for (id, kind, data) in
        signal_rows(&ctx.source_id, &loaded.schema.columns, included, rows)
    {
        crate::snapshot_jobs::on_signal(
            &signals.jobs,
            &ctx.source_id,
            JobOrigin::SignalTable,
            id,
            &kind,
            data,
        )
        .await;
    }
}

/// The signals of inserted signal-table rows (`included`, `rows` of an
/// insert image; `columns` the table's): each row's text `id` and `kind`
/// and its `data` (JSON; null when absent). Rows without them are skipped
/// with a warning.
pub(crate) fn signal_rows(
    source_id: &str,
    columns: &[super::MySqlColumn],
    included: &[bool],
    rows: &[Vec<ColumnValue>],
) -> Vec<(String, String, serde_json::Value)> {
    let mut columns: Vec<&super::MySqlColumn> = columns.iter().collect();
    columns.sort_by_key(|c| c.ordinal_position);
    let mut out = Vec::new();
    for row in rows {
        // The row's values are its included columns, in column order.
        let mut values = row.iter();
        let mut named = Vec::new();
        for (i, inc) in included.iter().enumerate() {
            if !*inc {
                continue;
            }
            let Some(v) = values.next() else { break };
            if let Some(c) = columns.get(i) {
                named.push((c.name.as_str(), v));
            }
        }
        let text = |name: &str| {
            named
                .iter()
                .find(|(n, _)| n.eq_ignore_ascii_case(name))
                .and_then(|(_, v)| value_text(v))
        };
        let (Some(id), Some(kind)) = (text("id"), text("kind")) else {
            warn!(source_id = %source_id, "signal row without text id and kind; ignored");
            continue;
        };
        let data = match text("data") {
            Some(d) => match serde_json::from_str(&d) {
                Ok(v) => v,
                Err(e) => {
                    warn!(source_id = %source_id, id = %id, error = %e, "signal data is not JSON; ignored");
                    continue;
                }
            },
            None => serde_json::Value::Null,
        };
        out.push((id, kind, data));
    }
    out
}

/// A text, binary or JSON value as text.
fn value_text(v: &ColumnValue) -> Option<String> {
    match v {
        ColumnValue::String(b) | ColumnValue::Blob(b) => {
            String::from_utf8(b.clone()).ok()
        }
        ColumnValue::Json(b) => super::mysql_jsonb::jsonb_to_mysql_text(b).ok(),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signal_values_read_as_text() {
        assert_eq!(
            value_text(&ColumnValue::String(b"s1".to_vec())).as_deref(),
            Some("s1")
        );
        assert_eq!(
            value_text(&ColumnValue::Blob(b"{}".to_vec())).as_deref(),
            Some("{}")
        );
        assert_eq!(value_text(&ColumnValue::Long(1)), None);
        assert_eq!(value_text(&ColumnValue::String(vec![0xff])), None);
    }
}
