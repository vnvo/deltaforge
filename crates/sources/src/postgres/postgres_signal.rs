//! Signals: a row inserted into the signal table, or a logical decoding
//! message with the signal prefix, asks for a table job (or cancels one).
//! A signal is acted on once (its `id` is the job's request id) and never
//! delivered. Payload: `id` (text), `kind` (`snapshot` or
//! `cancel_snapshot`), `data` (JSON: `{"tables": ["schema.table", ...]}`, or
//! `{"request": "<id>"}` to cancel).

use serde::Deserialize;
use tracing::warn;

use super::RunCtx;
use super::postgres_decode::TupleValue;
use super::postgres_object::RelationColumn;
use crate::snapshot_jobs::JobOrigin;

#[derive(Debug, Deserialize)]
struct Message {
    id: String,
    kind: String,
    #[serde(default)]
    data: serde_json::Value,
}

/// Whether `schema.table` is the signal table.
pub(super) fn is_signal_table(ctx: &RunCtx, schema: &str, table: &str) -> bool {
    ctx.signal_table
        .as_ref()
        .is_some_and(|(s, t)| s == schema && t == table)
}

/// A row inserted into the signal table.
pub(super) async fn on_row(
    ctx: &RunCtx,
    columns: &[RelationColumn],
    values: &[TupleValue<'_>],
) {
    let text = |name: &str| {
        let i = columns.iter().position(|c| c.name == name)?;
        match values.get(i)? {
            TupleValue::Text(b) => String::from_utf8(b.to_vec()).ok(),
            _ => None,
        }
    };
    let (Some(id), Some(kind)) = (text("id"), text("kind")) else {
        warn!(source_id = %ctx.source_id, "signal row without text id and kind; ignored");
        return;
    };
    let data = match text("data") {
        Some(d) => match serde_json::from_str(&d) {
            Ok(v) => v,
            Err(e) => {
                warn!(source_id = %ctx.source_id, id = %id, error = %e, "signal data is not JSON; ignored");
                return;
            }
        },
        None => serde_json::Value::Null,
    };
    act(ctx, JobOrigin::SignalTable, Message { id, kind, data }).await;
}

/// A logical decoding message with the signal prefix.
pub(super) async fn on_message(ctx: &RunCtx, content: &[u8]) {
    match serde_json::from_slice::<Message>(content) {
        Ok(m) => act(ctx, JobOrigin::SignalMessage, m).await,
        Err(e) => {
            warn!(source_id = %ctx.source_id, error = %e, "malformed signal message; ignored");
        }
    }
}

async fn act(ctx: &RunCtx, origin: JobOrigin, m: Message) {
    crate::snapshot_jobs::on_signal(
        &ctx.jobs,
        &ctx.source_id,
        origin,
        m.id,
        &m.kind,
        m.data,
    )
    .await;
}
