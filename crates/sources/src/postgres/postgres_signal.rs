//! Signals: a row inserted into the signal table, or a logical decoding
//! message with the signal prefix, asks for a table job (or cancels one).
//! A signal is acted on once (its `id` is the job's request id) and never
//! delivered. Payload: `id` (text), `kind` (`snapshot` or
//! `cancel_snapshot`), `data` (JSON: `{"tables": ["schema.table", ...]}`, or
//! `{"request": "<id>"}` to cancel).

use serde::Deserialize;
use tracing::{info, warn};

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

#[derive(Debug, Deserialize)]
struct SnapshotData {
    tables: Vec<String>,
}

#[derive(Debug, Deserialize)]
struct CancelData {
    request: String,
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
    match m.kind.as_str() {
        "snapshot" => {
            let tables = match serde_json::from_value::<SnapshotData>(m.data) {
                Ok(d) => d.tables,
                Err(e) => {
                    warn!(source_id = %ctx.source_id, id = %m.id, error = %e, "snapshot signal without a table list; ignored");
                    return;
                }
            };
            match ctx.jobs.create(&m.id, origin, tables).await {
                Ok((job, true)) => {
                    info!(source_id = %ctx.source_id, id = %m.id, job = job.id, "snapshot signal queued a job");
                }
                Ok((_, false)) => {}
                Err(e) => {
                    warn!(source_id = %ctx.source_id, id = %m.id, error = %e, "snapshot signal not queued");
                }
            }
        }
        "cancel_snapshot" => {
            let request = match serde_json::from_value::<CancelData>(m.data) {
                Ok(d) => d.request,
                Err(e) => {
                    warn!(source_id = %ctx.source_id, id = %m.id, error = %e, "cancel signal without a request; ignored");
                    return;
                }
            };
            match ctx.jobs.by_request(&request).await {
                Ok(Some(job)) if !job.state.finished() => {
                    if let Err(e) = ctx.jobs.cancel(job.id).await {
                        warn!(source_id = %ctx.source_id, job = job.id, error = %e, "cancel signal not applied");
                    }
                }
                Ok(_) => {}
                Err(e) => {
                    warn!(source_id = %ctx.source_id, error = %e, "cancel signal not applied");
                }
            }
        }
        other => {
            warn!(source_id = %ctx.source_id, id = %m.id, kind = %other, "unknown signal kind; ignored");
        }
    }
}
