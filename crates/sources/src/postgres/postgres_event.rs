//! PostgreSQL replication event handling.
//!
//! Processes pgoutput protocol messages from logical replication and
//! converts them to DeltaForge events.

use std::sync::Arc;

use bytes::Bytes;
use deltaforge_core::{
    CheckpointMeta, Event, Op, SourceBoundary, SourceError, SourceInfo,
    SourceItem, SourcePosition, SourceResult, Transaction,
};
use metrics::counter;
use pgwire_replication::{Lsn, client::ReplicationEvent};
use tracing::{debug, error, info, warn};

use common::watchdog;

use super::RunCtx;
use super::postgres_decode::{
    Image, PgColumnDecoder, PgDecodeError, PgRowDecoder, TupleValue,
};
use super::postgres_errors::{LoopControl, SchemaDrift};
use super::postgres_event_schema::{PgEventSchema, RelationProjection};
use super::postgres_helpers::{
    make_checkpoint_meta, make_checkpoint_meta_str, pg_timestamp_to_unix_ms,
};
use super::postgres_logical_message;
use super::postgres_object::{RelationColumn, parse_tuple};
use super::postgres_relation_binding::{
    self as postgres_relation_binding, FirstResolution, ResolvedEventSchema,
};

/// Relation metadata from pgoutput.
#[derive(Debug, Clone)]
pub struct RelationInfo {
    pub id: u32,
    pub schema: String,
    pub table: String,
    /// Pre-formatted "schema.table" for metrics labels (avoids per-event allocation).
    pub qualified_name: Arc<str>,
    pub columns: Arc<Vec<RelationColumn>>,
    /// Replica identity: d=default, n=nothing, f=full, i=index
    pub replica_identity: char,
    /// Physical projection (OID, identity, name/type OID/typmod/key).
    pub(crate) projection: RelationProjection,
    /// The event schema version its rows are stamped with, once resolved.
    pub(crate) resolved: Option<ResolvedEventSchema>,
    /// The relation's value decoder (by column type OID and modifier).
    pub(crate) decoder: Arc<PgRowDecoder>,
}

/// The value decoder of a relation's columns; non-builtin types are named
/// by the session's Type messages.
pub(crate) fn relation_decoder(
    columns: &[RelationColumn],
    type_names: &std::collections::HashMap<u32, String>,
) -> PgRowDecoder {
    PgRowDecoder {
        columns: columns
            .iter()
            .map(|c| {
                PgColumnDecoder::new(
                    &c.name,
                    c.type_oid,
                    c.type_modifier,
                    type_names.get(&c.type_oid).map(String::as_str),
                )
                .with_key(c.flags & 1 != 0)
            })
            .collect(),
    }
}

/// A value its type cannot decode: the `source_decode_failed` incident.
fn decode_failed(
    ctx: &RunCtx,
    qualified_name: &str,
    e: PgDecodeError,
) -> SourceError {
    crate::incident_drafts::source_decode_failed(
        &ctx.source_id,
        qualified_name,
        &e.column,
        &e.type_name,
        &e.reason,
    )
}

/// Parse one tuple of a change message, failing closed on malformed data.
fn tuple<'a>(
    ctx: &RunCtx,
    qualified_name: &str,
    data: &'a [u8],
) -> SourceResult<(Vec<TupleValue<'a>>, usize)> {
    parse_tuple(data).map_err(|reason| {
        decode_failed(
            ctx,
            qualified_name,
            PgDecodeError {
                column: String::new(),
                type_name: "tuple".into(),
                reason,
            },
        )
    })
}

/// Build the commit boundary: the resume checkpoint plus, atomically, the
/// durable watermark for the SAME COMMIT (frozen `system_identifier` + end_lsn).
/// The watermark is `None` when lineage is unavailable (`system_identifier == 0`)
/// - durable mode then fails closed at the sink; we never synthesize a lineage.
fn boundary_for_pg_commit(
    system_identifier: u64,
    end_lsn: &Lsn,
    tx_id: Option<u32>,
    checkpoint: CheckpointMeta,
) -> SourceBoundary {
    use crate::durable_checkpoint::{DurableWatermark, parse_lsn};
    let durable_watermark = if system_identifier != 0 {
        parse_lsn(&end_lsn.to_string()).map(|lsn| {
            Arc::from(
                DurableWatermark::pg_commit(system_identifier, lsn, tx_id)
                    .to_bytes(),
            )
        })
    } else {
        None
    };
    SourceBoundary {
        checkpoint,
        durable_watermark,
    }
}

/// While an online snapshot generation runs, a commit or idle boundary's
/// watermark is a position of that generation (lineage unknown: none).
fn chunked_watermark(ctx: &RunCtx, boundary: &mut SourceBoundary, lsn: Lsn) {
    if let Some(d) = &ctx.chunked
        && boundary.durable_watermark.is_some()
    {
        boundary.durable_watermark = d.watermark(&lsn, false);
    }
}

/// Whether a keepalive at `wal_end` becomes an idle checkpoint: enabled, the
/// interval since the last one elapsed, the stream at a transaction boundary
/// (everything received already handed to the coordinator) and the server
/// past the position the source last handed over.
pub(super) fn idle_checkpoint_due(
    interval: Option<std::time::Duration>,
    last: Option<std::time::Instant>,
    now: std::time::Instant,
    at_boundary: bool,
    wal_end: Lsn,
    resume_lsn: Lsn,
) -> bool {
    let Some(interval) = interval else {
        return false;
    };
    at_boundary
        && wal_end > resume_lsn
        && last.is_none_or(|t| now.duration_since(t) >= interval)
}

/// Hand the coordinator a row-less boundary at `wal_end`. A logical walsender's
/// keepalive reports the position it has decoded and sent up to: every
/// transaction committed at or before it was already received, so nothing
/// captured lies between the last handed-over commit and `wal_end`. A captured
/// transaction still open on the server commits later and is sent in full
/// after a resume from here. The coordinator delivers the boundary behind
/// everything before it and persists it like a commit; the WAL feedback then
/// reports it, and the slot releases the WAL written outside the captured
/// tables.
async fn emit_idle_checkpoint(ctx: &mut RunCtx, wal_end: Lsn) {
    let checkpoint = make_checkpoint_meta(&wal_end, None, &ctx.stamp_members);
    let mut boundary = boundary_for_pg_commit(
        ctx.system_identifier,
        &wal_end,
        None,
        checkpoint,
    );
    chunked_watermark(ctx, &mut boundary, wal_end);
    if ctx.tx.send(SourceItem::Boundary { boundary }).await.is_ok() {
        ctx.resume_lsn = wal_end;
        counter!(
            "deltaforge_pg_idle_checkpoints_total",
            "pipeline" => ctx.pipeline.clone(),
            "source" => ctx.source_id.clone(),
        )
        .increment(1);
    }
}

/// Read next replication event with watchdog timeout.
pub(super) async fn read_next_event(
    ctx: &RunCtx,
) -> Result<Option<ReplicationEvent>, LoopControl> {
    let mut client = ctx.repl_client.lock().await;

    match watchdog(client.recv(), ctx.inactivity, &ctx.cancel, "repl_recv")
        .await
    {
        Ok(Some(event)) => Ok(Some(event)),
        Ok(None) => {
            info!(source_id = %ctx.source_id, "replication stream ended");
            Ok(None)
        }
        Err(outcome) => {
            if ctx.cancel.is_cancelled() {
                return Err(LoopControl::Stop);
            }

            let control = LoopControl::from_replication_read(
                outcome,
                &ctx.source_id,
                &ctx.last_lsn.to_string(),
            );
            if control.is_retryable() {
                counter!(
                    "deltaforge_source_reconnects_total",
                    "pipeline" => ctx.pipeline.clone(),
                    "source" => ctx.source_id.clone(),
                )
                .increment(1);
            } else if let LoopControl::Fail(ref e) = control {
                counter!(
                    "deltaforge_source_errors_total",
                    "pipeline" => ctx.pipeline.clone(),
                    "source" => ctx.source_id.clone(),
                    "kind" => source_error_kind(e),
                )
                .increment(1);
            }
            Err(control)
        }
    }
}

/// How long [`root_cause_of_ended_stream`] waits for an ended session's
/// client to report why it ended.
const ENDED_STREAM_OUTCOME_WAIT: std::time::Duration =
    std::time::Duration::from_secs(5);

/// A failure showing that the stream's own session no longer holds its slot
/// (a catalog proof's `slot_not_held_by_stream`) can be a consequence of why
/// that session ended: a Relation buffered before a message over the limit is
/// processed after the session closed. Read what the ended session left in
/// its client and, when it ended on a message over the limit, report that
/// instead. Buffered events are discarded (nothing is acknowledged). Only a
/// session that no longer holds the slot is consulted, from the client's
/// in-process buffer, never the network, for at most
/// [`ENDED_STREAM_OUTCOME_WAIT`].
pub(super) async fn root_cause_of_ended_stream(
    ctx: &RunCtx,
    err: SourceError,
) -> SourceError {
    if !is_ended_stream(&err) {
        return err;
    }
    let mut client = ctx.repl_client.lock().await;
    let deadline = tokio::time::Instant::now() + ENDED_STREAM_OUTCOME_WAIT;
    loop {
        match tokio::time::timeout_at(deadline, client.recv()).await {
            Ok(Ok(Some(_))) => continue,
            Ok(Err(pgwire_replication::PgWireError::MessageTooLarge {
                payload_bytes,
                limit_bytes,
            })) => {
                error!(
                    source_id = %ctx.source_id,
                    payload_bytes,
                    limit_bytes,
                    "the stream ended on a replication message over \
                     max_message_bytes"
                );
                return crate::incident_drafts::message_too_large(
                    &ctx.source_id,
                    &ctx.last_lsn.to_string(),
                    payload_bytes,
                    limit_bytes,
                );
            }
            _ => return err,
        }
    }
}

/// A fatal error of the event loop, or the reconnect it stands for. A
/// catalog proof that failed because the stream itself ended (the server
/// restarting: `catalog_unreachable`; the walsender gone:
/// `slot_not_held_by_stream`) is not a routing condition: nothing from the
/// unproven session was used and the new stream sends everything after the
/// last commit again, Relations included, so the source reconnects. It
/// stays fatal while the stream still runs (the endpoint does not reach the
/// stream's node), when another session now holds the slot (retrying could
/// never stream), and when the ended stream left its own root cause (see
/// [`root_cause_of_ended_stream`]).
pub(super) async fn fail_or_reconnect(
    ctx: &mut RunCtx,
    err: SourceError,
) -> LoopControl {
    use deltaforge_core::incident::{EvidenceKey, ReasonCode};
    let err = root_cause_of_ended_stream(ctx, err).await;
    let fact = err.draft().and_then(|d| {
        let class = d.evidence.text_of(EvidenceKey::ReasonClass)?;
        let slot = d.evidence.text_of(EvidenceKey::Slot)?;
        (d.reason_code == ReasonCode::PgCatalogVisibilityUnproven
            && super::postgres_catalog_capture::ENDED_STREAM_CLASSES
                .contains(&class))
        .then(|| (class.to_string(), slot.to_string()))
    });
    let Some((class, slot)) = fact else {
        return LoopControl::Fail(err);
    };
    if ctx.repl_client.lock().await.is_running() {
        return LoopControl::Fail(err);
    }
    if class == "slot_not_held_by_stream" {
        // The stream's own walsender is gone, so any holder is another
        // session. An unreadable catalog cannot tell: reconnect, whose
        // start fails on a held slot by itself.
        if let Ok(Some(pid)) = ctx.catalog.slot_holder(&slot).await {
            warn!(
                source_id = %ctx.source_id,
                slot = %slot,
                holder_pid = pid,
                "the stream ended and another session holds its slot"
            );
            return LoopControl::Fail(err);
        }
    }
    info!(
        source_id = %ctx.source_id,
        class = %class,
        "a catalog proof failed because the stream ended: reconnecting"
    );
    metrics::counter!(
        "deltaforge_pg_dead_stream_reconnects_total",
        "pipeline" => ctx.pipeline.clone(),
        "source" => ctx.source_id.clone(),
        "class" => class,
    )
    .increment(1);
    LoopControl::Reconnect
}

/// A catalog proof's `slot_not_held_by_stream`: the stream's own session no
/// longer holds its slot (see [`root_cause_of_ended_stream`]).
pub(super) fn is_ended_stream(err: &SourceError) -> bool {
    use deltaforge_core::incident::{EvidenceKey, ReasonCode};
    err.draft().is_some_and(|d| {
        d.reason_code == ReasonCode::PgCatalogVisibilityUnproven
            && d.evidence.text_of(EvidenceKey::ReasonClass)
                == Some("slot_not_held_by_stream")
    })
}

/// Dispatch a replication event to appropriate handler.
/// Returns LoopControl to signal schema reload or fatal errors.
pub(super) async fn dispatch_event(
    ctx: &mut RunCtx,
    event: ReplicationEvent,
) -> Result<(), LoopControl> {
    match event {
        ReplicationEvent::XLogData {
            wal_start,
            wal_end,
            data,
            ..
        } => {
            debug!(wal_start = %wal_start, wal_end = %wal_end, bytes = data.len(), "xlog data");
            counter!(
                "deltaforge_source_bytes_total",
                "pipeline" => ctx.pipeline.clone(),
                "source" => ctx.source_id.clone(),
            )
            .increment(data.len() as u64);
            ctx.last_lsn = wal_end;
            handle_pgoutput_message(ctx, &data, wal_end).await?;
            // NOTE: the LSN confirmed to PostgreSQL (which releases retained WAL) is
            // driven separately from the durable per-sink checkpoint by the WAL-feedback
            // task (see `mod.rs`), never from the read position here - otherwise WAL for
            // events no sink has acknowledged would be released, losing them on restart.
        }
        ReplicationEvent::KeepAlive {
            wal_end,
            reply_requested,
            ..
        } => {
            debug!(wal_end = %wal_end, reply_requested, "keepalive");
            // Right after START_REPLICATION the server reports the slot's
            // confirmed position, which can be before where this stream
            // starts reading: the read position never moves back.
            if wal_end > ctx.last_lsn {
                ctx.last_lsn = wal_end;
            }
            // At a boundary, every transaction committed at or before the
            // keepalive's position was received.
            if super::at_tx_boundary(ctx) && wal_end > ctx.sent_lsn {
                ctx.sent_lsn = wal_end;
            }
            super::postgres_chunked::step(ctx).await?;
            let now = std::time::Instant::now();
            if idle_checkpoint_due(
                ctx.idle_checkpoint_interval,
                ctx.last_idle_checkpoint,
                now,
                super::at_tx_boundary(ctx),
                wal_end,
                ctx.resume_lsn,
            ) {
                emit_idle_checkpoint(ctx, wal_end).await;
                ctx.last_idle_checkpoint = Some(now);
            }
        }
        ReplicationEvent::Begin {
            final_lsn,
            commit_time_micros,
            xid,
        } => {
            debug!(final_lsn = %final_lsn, xid, "transaction begin");
            ctx.current_tx_id = Some(xid);
            ctx.current_tx_commit_time = Some(commit_time_micros);
            // The transaction's final LSN is the stable identity coordinate;
            // reset the per-transaction change ordinal exactly at BEGIN.
            ctx.current_final_lsn = Some(final_lsn.to_string());
            ctx.change_ordinal = 0;
            ctx.message_ordinal = 0;
            ctx.open_tx_events = 0;
            // Open the transaction on the coordinator's stream. tx_id matches the
            // xid stamped on this transaction's events and its TxCommit marker.
            let _ = ctx
                .tx
                .send(SourceItem::TxBegin {
                    tx_id: xid.to_string(),
                })
                .await;
        }
        ReplicationEvent::Commit { lsn, end_lsn, .. } => {
            debug!(commit_lsn = %lsn, end_lsn = %end_lsn, "transaction commit");
            ctx.last_lsn = end_lsn;
            // The COMMIT record is the transaction boundary: emit an explicit
            // marker carrying the commit-record checkpoint. tx_id matches the
            // xid stamped on this transaction's row events. (pgoutput never
            // decodes aborted transactions, so a rollback emits nothing here.)
            if let Some(tx_id) = ctx.current_tx_id {
                // Checkpoint and watermark BOTH describe this COMMIT boundary:
                // the COMMIT record's end_lsn (never the last row/message LSN)
                // and the frozen startup system_identifier lineage.
                let checkpoint = make_checkpoint_meta(
                    &end_lsn,
                    ctx.current_tx_id,
                    &ctx.stamp_members,
                );
                let mut boundary = boundary_for_pg_commit(
                    ctx.system_identifier,
                    &end_lsn,
                    ctx.current_tx_id,
                    checkpoint,
                );
                chunked_watermark(ctx, &mut boundary, end_lsn);
                let _ = ctx
                    .tx
                    .send(SourceItem::TxCommit {
                        tx_id: tx_id.to_string(),
                        boundary,
                    })
                    .await;
            }
            ctx.current_tx_id = None;
            ctx.current_tx_commit_time = None;
            ctx.current_final_lsn = None;
            ctx.message_ordinal = 0;
            ctx.open_tx_events = 0;
            ctx.resume_lsn = end_lsn;
            super::postgres_chunked::step(ctx).await?;
        }
        ReplicationEvent::StoppedAt { reached } => {
            info!(reached = %reached, "replication stopped at target LSN");
        }
        ReplicationEvent::Message {
            transactional,
            prefix,
            content,
            lsn,
        } => {
            debug!(
                prefix = %prefix, lsn = %lsn,
                transactional, bytes = content.len(),
                "logical decoding message"
            );

            // A transactional message is an identity-bearing change: it consumes
            // a change-ordinal slot so subsequent rows in the transaction do not
            // collide. (Non-transactional messages occur outside BEGIN/COMMIT
            // and have their own identity - they do not consume a tx ordinal.)
            if transactional {
                ctx.change_ordinal += 1;
            }
            // Message ordinal is assigned BEFORE filtering so a filtered message
            // never renumbers a retained one.
            let message_ordinal = ctx.message_ordinal;
            ctx.message_ordinal += 1;

            if prefix == ctx.signal_prefix {
                // A signal: acted on, never delivered.
                super::postgres_signal::on_message(ctx, &content).await;
                ctx.last_lsn = lsn;
                return Ok(());
            }

            // The stable `msg` id is required - fail closed without lineage.
            if ctx.system_identifier == 0 {
                return Err(LoopControl::Fail(SourceError::Other(
                    anyhow::anyhow!(
                        "logical message identity: system_identifier unavailable"
                    ),
                )));
            }
            let msg_id = deltaforge_core::EventId::logical_message(
                &deltaforge_core::SourceLineage::Postgres {
                    system_identifier: ctx.system_identifier,
                },
                &lsn.to_string(),
                message_ordinal,
            );

            let event = postgres_logical_message::to_event(
                msg_id,
                &prefix,
                &content,
                lsn,
                &ctx.pipeline, // pipeline name
                &ctx.database,
                // Only a transactional message belongs to the open transaction; a
                // non-transactional message is its own boundary and must stay
                // unstamped so the coordinator keeps treating it as standalone.
                if transactional {
                    ctx.current_tx_id
                } else {
                    None
                },
                ctx.current_tx_commit_time,
                &ctx.outbox_prefixes,
                ctx.type_mapping,
            );
            ctx.tx
                .send(SourceItem::event(event))
                .await
                .map_err(|e| LoopControl::Fail(SourceError::Other(e.into())))?;
            if transactional {
                ctx.open_tx_events += 1;
            }

            ctx.last_lsn = lsn;
            // WAL confirmation to PostgreSQL is driven by the durable per-sink
            // checkpoint (see `mod.rs`), not the read position.
        }
    }
    Ok(())
}

/// Parse and handle pgoutput protocol messages.
async fn handle_pgoutput_message(
    ctx: &mut RunCtx,
    data: &Bytes,
    wal_lsn: Lsn,
) -> Result<(), LoopControl> {
    if data.is_empty() {
        return Ok(());
    }

    let msg_type = data[0];
    // Keep a Bytes handle for zero-copy slicing in DML handlers.
    let payload_bytes = data.slice(1..);
    let payload = payload_bytes.as_ref();

    // Identity-bearing changes consume a change ordinal *before* filtering, so
    // filtering one table cannot renumber later events. Protocol metadata
    // (Relation/Type/Origin/Begin/Commit) does not.
    match msg_type {
        b'R' => handle_relation(ctx, payload).await,
        b'I' => {
            let ordinal = ctx.change_ordinal;
            ctx.change_ordinal += 1;
            handle_insert(ctx, &payload_bytes, wal_lsn, ordinal)
                .await
                .map_err(LoopControl::Fail)
        }
        b'U' => {
            let ordinal = ctx.change_ordinal;
            ctx.change_ordinal += 1;
            handle_update(ctx, &payload_bytes, wal_lsn, ordinal)
                .await
                .map_err(LoopControl::Fail)
        }
        b'D' => {
            let ordinal = ctx.change_ordinal;
            ctx.change_ordinal += 1;
            handle_delete(ctx, &payload_bytes, wal_lsn, ordinal)
                .await
                .map_err(LoopControl::Fail)
        }
        b'T' => {
            let ordinal = ctx.change_ordinal;
            ctx.change_ordinal += 1;
            handle_truncate(ctx, payload, wal_lsn, ordinal)
                .await
                .map_err(LoopControl::Fail)
        }
        b'B' | b'C' => Ok(()), // Begin/Commit handled in ReplicationEvent
        b'O' => {
            debug!("origin message");
            Ok(())
        }
        b'Y' => {
            // Type OID, namespace, name: names the non-builtin types of the
            // Relations that follow.
            if payload.len() >= 4 {
                let oid = u32::from_be_bytes([
                    payload[0], payload[1], payload[2], payload[3],
                ]);
                let mut offset = 4;
                let _namespace = read_cstring(payload, &mut offset);
                let name = read_cstring(payload, &mut offset);
                debug!(oid, name = %name, "type message");
                ctx.type_names.insert(oid, name);
            }
            Ok(())
        }
        b'M' => {
            debug!("logical message");
            Ok(())
        }
        _ => {
            debug!(msg_type = %msg_type, "unknown pgoutput message");
            Ok(())
        }
    }
}

/// A Relation message's content.
#[derive(Debug, Clone)]
pub(crate) struct ParsedRelation {
    pub relation_id: u32,
    pub schema: String,
    pub table: String,
    pub replica_identity: char,
    /// `None` when the message ends before its column count.
    pub columns: Option<Vec<RelationColumn>>,
}

/// Parse a Relation message's payload (after its type byte); `None` when it
/// is too short to name a relation.
pub(crate) fn parse_relation(payload: &[u8]) -> Option<ParsedRelation> {
    if payload.len() < 8 {
        return None;
    }

    let relation_id =
        u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
    let mut offset = 4;

    let schema = read_cstring(payload, &mut offset);
    let table = read_cstring(payload, &mut offset);

    let replica_identity = if offset < payload.len() {
        payload[offset] as char
    } else {
        'd'
    };
    offset += 1;

    if offset + 2 > payload.len() {
        return Some(ParsedRelation {
            relation_id,
            schema,
            table,
            replica_identity,
            columns: None,
        });
    }
    let col_count =
        u16::from_be_bytes([payload[offset], payload[offset + 1]]) as usize;
    offset += 2;

    let mut columns = Vec::with_capacity(col_count);
    for _ in 0..col_count {
        if offset >= payload.len() {
            break;
        }

        let flags = payload[offset];
        offset += 1;

        let name = read_cstring(payload, &mut offset);

        if offset + 8 > payload.len() {
            break;
        }
        let type_oid = u32::from_be_bytes([
            payload[offset],
            payload[offset + 1],
            payload[offset + 2],
            payload[offset + 3],
        ]);
        offset += 4;

        let type_modifier = i32::from_be_bytes([
            payload[offset],
            payload[offset + 1],
            payload[offset + 2],
            payload[offset + 3],
        ]);
        offset += 4;

        columns.push(RelationColumn {
            name,
            type_oid,
            type_modifier,
            flags,
        });
    }

    Some(ParsedRelation {
        relation_id,
        schema,
        table,
        replica_identity,
        columns: Some(columns),
    })
}

/// Handle relation (table metadata) message.
///
/// Two drift paths, both signalling `LoopControl::SchemaDrift` before any row
/// under the changed schema is decoded:
/// - **In-stream**: the table was already mapped this run and its definition
///   changed (an ALTER while streaming) - compared against the in-memory map, no
///   catalog fetch.
/// - **First resolution (lazy restart detection)**: the first Relation for a
///   table this run is verified against the durably persisted schema, catching a
///   change made while the source was down (and re-detecting a previously
///   Halt-failed drift). A catalog fetch happens only for this active table, and
///   only when the Relation payload cannot settle the comparison on its own.
async fn handle_relation(
    ctx: &mut RunCtx,
    payload: &[u8],
) -> Result<(), LoopControl> {
    let Some(ParsedRelation {
        relation_id,
        schema,
        table,
        replica_identity,
        columns,
    }) = parse_relation(payload)
    else {
        return Ok(());
    };
    // A Relation inside a chunk's window: the table's rows may be read
    // under another schema than the stream's.
    super::postgres_chunked::note_table(ctx, &schema, &table);

    if replica_identity != 'f' {
        warn!(
            schema = %schema, table = %table, identity = %replica_identity,
            "table does not have REPLICA IDENTITY FULL - before images will be incomplete"
        );
        // Revalidated on every Relation message (stream start, DDL,
        // reconnect, failover): a pipeline that needs complete rows stops
        // before this table's next row if a TOAST-capable column could go
        // unsent.
        if ctx.complete_rows && ctx.allow.matches(&schema, &table) {
            let columns = ctx
                .catalog
                .toastable_columns(relation_id)
                .await
                .map_err(LoopControl::Fail)?;
            if !columns.is_empty() {
                return Err(LoopControl::Fail(super::postgres_toast::refusal(
                    &ctx.source_id,
                    &[super::postgres_toast::Incomplete {
                        schema: schema.to_string(),
                        table: table.to_string(),
                        identity: replica_identity.to_string(),
                        columns,
                    }],
                )));
            }
        }
    }

    let Some(columns) = columns else {
        return Ok(());
    };

    // The physical projection of this Relation; its content (everything but
    // the OID) is what drift compares.
    let projection =
        RelationProjection::of(relation_id, replica_identity, &columns);
    let existing = ctx.relation_map.get(&relation_id);
    let is_new = existing.is_none();
    // An identical re-send (relcache invalidation: ANALYZE, VACUUM, ...)
    // keeps the resolved version; any change resolves again at the next row.
    let carried = existing
        .filter(|r| r.projection == projection)
        .and_then(|r| r.resolved.clone());
    let drift_detail = existing
        .filter(|r| !r.projection.same_content(&projection))
        .map(|r| {
            format!(
                "{} -> {}",
                postgres_relation_binding::describe(&r.projection),
                postgres_relation_binding::describe(&projection)
            )
        });

    // Update relation map with new column info
    let qualified_name: Arc<str> = format!("{schema}.{table}").into();
    let decoder = Arc::new(relation_decoder(&columns, &ctx.type_names));
    ctx.relation_map.insert(
        relation_id,
        RelationInfo {
            id: relation_id,
            schema: schema.clone(),
            table: table.clone(),
            qualified_name,
            columns: Arc::new(columns),
            replica_identity,
            projection: projection.clone(),
            resolved: carried,
            decoder,
        },
    );
    ctx.stream_relations.insert(relation_id);

    if !ctx.allow.matches(&schema, &table) {
        return Ok(());
    }
    if is_new {
        info!(relation_id, schema = %schema, table = %table, "relation mapped");
    } else {
        debug!(relation_id, schema = %schema, table = %table, "relation re-mapped");
    }

    // In-stream drift: the table was already mapped this run and its content
    // changed (column, type, typmod, key flag or replica identity).
    if let Some(detail) = drift_detail {
        info!(
            relation_id, schema = %schema, table = %table, change = %detail,
            "in-stream schema drift detected"
        );
        return Err(LoopControl::SchemaDrift(SchemaDrift {
            schema,
            table,
            detail,
        }));
    }

    // First Relation this run: compare with what is durably recorded, so a
    // change made while the source was down (or a previously Halt-failed
    // drift) is caught before this table's rows are decoded. Read from
    // durable storage, never from a cache. No catalog query.
    if is_new {
        let relation = &ctx.relation_map[&relation_id];
        let event = PgEventSchema::from_relation(
            relation.replica_identity,
            &relation.columns,
        )
        .map_err(|e| {
            LoopControl::Fail(SourceError::Schema {
                details: format!("table {schema}.{table}: {e}").into(),
            })
        })?;
        let scope = ctx.schema.current_scope().map_err(LoopControl::Fail)?;
        // Decided already by this Relation's activation window.
        let prepared = ctx
            .prepared
            .get(&relation_id)
            .filter(|p| p.projection == projection)
            .map(|p| p.first.clone());
        let outcome = match prepared {
            Some(first) => first,
            None => postgres_relation_binding::first_resolution(
                ctx.schema.registry(),
                &ctx.registry_backend,
                &scope.key(&schema, &table),
                &projection,
                &event,
            )
            .await
            .map_err(LoopControl::Fail)?,
        };
        match outcome {
            FirstResolution::Drift(detail) => {
                info!(
                    relation_id, schema = %schema, table = %table, change = %detail,
                    "restart schema drift detected on first resolution"
                );
                return Err(LoopControl::SchemaDrift(SchemaDrift {
                    schema,
                    table,
                    detail,
                }));
            }
            FirstResolution::Replaced => {
                info!(
                    relation_id, schema = %schema, table = %table,
                    "relation replaced with the same content (new OID)"
                );
            }
            FirstResolution::NoDrift => {}
        }
        // First use accepted: its content matches the durable record (or it
        // is new).
        ctx.drift_resolver
            .accepted(&format!("{schema}.{table}"))
            .await;
    }

    // Capture-time catalog work, proven against this stream at this
    // transaction's position: the generated-column guard and the annotation.
    catalog_on_relation(ctx, relation_id)
        .await
        .map_err(LoopControl::Fail)?;

    Ok(())
}

/// A table seen for the first time this run is captured at once (a locked
/// capture is what its stamp would decide). Later, one proven stamp per
/// Relation, and a locked capture only when the stamp's canonical inputs
/// changed since the table's last capture this run.
async fn catalog_on_relation(
    ctx: &mut RunCtx,
    relation_id: u32,
) -> SourceResult<()> {
    use super::postgres_catalog_capture as cc;
    let relation = &ctx.relation_map[&relation_id];
    let (schema, table) = (relation.schema.clone(), relation.table.clone());
    let binding_digest = relation.projection.digest();
    let qualified = format!("{schema}.{table}");
    let token = ctx
        .stream_token
        .read()
        .expect("not poisoned")
        .clone()
        .ok_or_else(|| {
            crate::incident_drafts::catalog_visibility_unproven(
                &ctx.source_id,
                "-",
                "-",
                "no_stream_token",
            )
        })?;
    let target = ctx
        .current_final_lsn
        .as_deref()
        .and_then(|l| Lsn::parse(l).ok())
        .ok_or_else(|| {
            SourceError::Other(anyhow::anyhow!(
                "Relation of {qualified} outside a transaction"
            ))
        })?;
    let key = (schema.clone(), table.clone());
    // Captured, and its annotation committed, by this Relation's activation
    // window.
    let prepared = ctx
        .prepared
        .get(&relation_id)
        .filter(|p| p.projection == relation.projection)
        .map(|p| (p.capture.clone(), p.annotated));
    let annotated = prepared.as_ref().map(|(_, ok)| *ok);
    // Proved unchanged by this Relation's activation window.
    let restamped = ctx
        .restamped
        .remove(&relation_id)
        .is_some_and(|p| p == relation.projection);
    let read = match prepared {
        Some((read, _)) => read,
        None => {
            if restamped && ctx.catalog_digests.contains_key(&key) {
                return Ok(());
            }
            if let Some(captured) = ctx.catalog_digests.get(&key) {
                let cc::Read::Found { attributes, .. } = cc::stamp(
                    &mut ctx.catalog,
                    &ctx.source_id,
                    &token,
                    target,
                    &schema,
                    &table,
                )
                .await?
                else {
                    // Dropped since (retained WAL): nothing to capture, the
                    // rows decode from their Relation.
                    return Ok(());
                };
                if captured == &attributes.digest() {
                    return Ok(());
                }
            }
            cc::capture(
                &mut ctx.catalog,
                &ctx.source_id,
                &token,
                target,
                &schema,
                &table,
            )
            .await?
        }
    };
    // A table dropped since (retained WAL) is `Missing` here too (its lock
    // finds no table): nothing to capture.
    let cc::Read::Found {
        attributes,
        captured_lsn,
    } = read
    else {
        return Ok(());
    };
    let generated = attributes.generated_columns();
    if !generated.is_empty() {
        return Err(crate::incident_drafts::stored_generated_unsupported(
            &ctx.source_id,
            &qualified,
            &generated,
        ));
    }
    let scope = ctx.schema.current_scope()?;
    let incidents = storage::adapters::incidents::IncidentStore::new(
        Arc::clone(&ctx.registry_backend),
        &ctx.pipeline,
    );
    let recorded = if let Some(ok) = annotated {
        if ok {
            Ok(true)
        } else {
            Err(anyhow::anyhow!(
                "the activation window's annotation batch failed"
            ))
        }
    } else {
        cc::record_annotation(
            &ctx.registry_backend,
            &scope.key(&schema, &table),
            &binding_digest,
            &attributes,
            captured_lsn,
        )
        .await
    };
    match recorded {
        Ok(_) => {
            let component = deltaforge_core::incident::Component::Source {
                id: ctx.source_id.clone(),
            };
            let scope =
                deltaforge_core::incident::scope_key(&component, &qualified);
            if ctx.open_annotation_incidents.is_none() {
                // Once per run: the open ones, from any earlier run.
                crate::catalog_probe::record_incident_lookup();
                ctx.open_annotation_incidents = incidents.list().await.ok().map(|all| {
                    all.into_iter()
                        .filter(|r| {
                            !r.status.is_resolved()
                                && r.reason_code
                                    == deltaforge_core::incident::ReasonCode::PgAnnotationUnavailable
                                && r.component == component
                        })
                        .filter_map(|r| r.resolve_scope)
                        .collect()
                });
            }
            // Unknown (the list failed): look up as before.
            let open = ctx
                .open_annotation_incidents
                .as_ref()
                .is_none_or(|s| s.contains(&scope));
            if open {
                crate::catalog_probe::record_incident_lookup();
                if incidents
                    .resolve_matching(
                        deltaforge_core::incident::ReasonCode::PgAnnotationUnavailable,
                        &component,
                        Some(&scope),
                        storage::adapters::incidents::ANNOTATION_RECORDED,
                    )
                    .await
                    .is_ok()
                    && let Some(s) = ctx.open_annotation_incidents.as_mut()
                {
                    s.remove(&scope);
                }
            }
        }
        Err(e) => {
            warn!(table = %qualified, error = %e, "annotation not recorded; rows unaffected");
            let draft = crate::incident_drafts::annotation_unavailable(
                &ctx.source_id,
                &qualified,
                "write_failed",
            );
            if incidents.raise(&draft, 1).await.is_ok()
                && let Some(s) = ctx.open_annotation_incidents.as_mut()
            {
                let component = deltaforge_core::incident::Component::Source {
                    id: ctx.source_id.clone(),
                };
                s.insert(deltaforge_core::incident::scope_key(
                    &component, &qualified,
                ));
            }
        }
    }
    ctx.catalog_digests.insert(key, attributes.digest());
    Ok(())
}

/// The event schema version for `relation_id`'s rows: resolved once per
/// Relation (R, V, B), then cached on the relation (C) until the Relation
/// changes or the registry scope moves.
pub(super) async fn resolve_event_schema(
    ctx: &mut RunCtx,
    relation_id: u32,
) -> SourceResult<ResolvedEventSchema> {
    let scope = ctx.schema.current_scope()?;
    // Admitted by this Relation's activation window: version and binding are
    // durable already.
    if let Some(p) = ctx.prepared.remove(&relation_id)
        && let Some(r) = ctx.relation_map.get_mut(&relation_id)
        && r.resolved.is_none()
        && r.projection == p.projection
        && p.resolved.scope_generation == scope.generation()
    {
        r.resolved = Some(p.resolved.clone());
        return Ok(p.resolved);
    }
    let relation = ctx.relation_map.get(&relation_id).ok_or_else(|| {
        SourceError::Other(anyhow::anyhow!(
            "rows for relation {relation_id} without its Relation message"
        ))
    })?;
    if let Some(r) = &relation.resolved
        && r.scope_generation == scope.generation()
    {
        return Ok(r.clone());
    }
    let event = PgEventSchema::from_relation(
        relation.replica_identity,
        &relation.columns,
    )
    .map_err(|e| SourceError::Schema {
        details: format!("table {}.{}: {e}", relation.schema, relation.table)
            .into(),
    })?;
    let key = scope.key(&relation.schema, &relation.table);
    let projection = relation.projection.clone();
    let resolved = postgres_relation_binding::bind(
        ctx.schema.registry(),
        &ctx.registry_backend,
        &key,
        scope.generation(),
        &projection,
        &event,
    )
    .await?;
    if let Some(r) = ctx.relation_map.get_mut(&relation_id) {
        r.resolved = Some(resolved.clone());
    }
    Ok(resolved)
}

/// Static version string - allocated once, not per event.
static PG_VERSION: std::sync::LazyLock<String> =
    std::sync::LazyLock::new(|| {
        concat!("deltaforge-", env!("CARGO_PKG_VERSION")).to_string()
    });

/// The transaction's commit LSN as the event's commit version: every change
/// of a later transaction has a larger one (a row changed twice in one
/// transaction shares it, applied in delivery order).
fn commit_version(ctx: &RunCtx) -> Option<u64> {
    ctx.current_final_lsn
        .as_deref()
        .and_then(super::postgres_publication::parse_lsn)
}

/// Build SourceInfo for PostgreSQL events.
///
/// Caches the formatted LSN string to avoid re-formatting when consecutive
/// events share the same WAL position (common within a transaction).
#[allow(clippy::too_many_arguments)]
fn build_source_info(
    ctx: &mut RunCtx,
    wal_lsn: &Lsn,
    schema: &str,
    table: &str,
    timestamp_ms: i64,
    relation_oid: u32,
    change_ordinal: u32,
) -> SourceResult<(SourceInfo, deltaforge_core::EventId)> {
    // Cache the LSN string - only reformat when it changes.
    let lsn_str = match &ctx.cached_lsn {
        Some((cached, s)) if cached == wal_lsn => s.clone(),
        _ => {
            let s = wal_lsn.to_string();
            ctx.cached_lsn = Some((*wal_lsn, s.clone()));
            s
        }
    };

    let source = SourceInfo {
        version: PG_VERSION.clone(),
        connector: "postgresql".to_string(),
        name: ctx.pipeline.clone(),
        ts_ms: timestamp_ms,
        db: ctx.database.clone(),
        schema: Some(schema.to_string()),
        table: table.to_string(),
        snapshot: None,
        position: {
            let mut p = SourcePosition::postgres(
                lsn_str,
                ctx.current_tx_id.map(|id| id as i64),
                None,
            );
            // Immutable stable-identity coordinates.
            p.tx_final_lsn = ctx.current_final_lsn.clone();
            p.commit_version = commit_version(ctx);
            p.relation_oid = Some(relation_oid);
            p.change_ordinal = Some(change_ordinal);
            p
        },
    };
    // The stable id is required at the source boundary - fail closed if the
    // system_identifier is missing or the row has no active transaction.
    if ctx.system_identifier == 0 {
        return Err(SourceError::Other(anyhow::anyhow!(
            "pg row identity: system_identifier unavailable"
        )));
    }
    let id = super::pg_row_event_id(&source, ctx.system_identifier)
        .map_err(|e| SourceError::Other(anyhow::anyhow!(e)))?;
    Ok((source, id))
}

/// Handle INSERT message.
async fn handle_insert(
    ctx: &mut RunCtx,
    payload_bytes: &Bytes,
    wal_lsn: Lsn,
    change_ordinal: u32,
) -> SourceResult<()> {
    let payload = payload_bytes.as_ref();
    if payload.len() < 5 {
        return Ok(());
    }

    let relation_id =
        u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
    let tuple_marker = payload[4];

    if tuple_marker != b'N' {
        warn!(marker = %char::from(tuple_marker), "unexpected insert tuple marker");
        return Ok(());
    }

    let Some(relation) = ctx.relation_map.get(&relation_id) else {
        warn!(relation_id, "insert for unknown relation");
        return Ok(());
    };

    if super::postgres_signal::is_signal_table(
        ctx,
        &relation.schema,
        &relation.table,
    ) {
        // A signal: acted on, never delivered.
        let columns = Arc::clone(&relation.columns);
        let qualified_name = Arc::clone(&relation.qualified_name);
        let (values, _) = tuple(ctx, &qualified_name, &payload[5..])?;
        super::postgres_signal::on_row(ctx, &columns, &values).await;
        return Ok(());
    }

    if !ctx.allow.matches(&relation.schema, &relation.table) {
        return Ok(());
    }

    // Extract all needed data from relation upfront to release the borrow.
    let decoder = Arc::clone(&relation.decoder);
    let qualified_name = Arc::clone(&relation.qualified_name);
    let schema = relation.schema.clone();
    let table = relation.table.clone();

    let loaded = resolve_event_schema(ctx, relation_id).await?;

    let (values, _) = tuple(ctx, &qualified_name, &payload[5..])?;
    if ctx.chunked.is_some() {
        super::postgres_chunked::note_change(
            ctx,
            relation_id,
            &[values.as_slice()],
        );
    }
    let after = decoder
        .decode_tuple(&values, Image::Other)
        .map_err(|e| decode_failed(ctx, &qualified_name, e))?;

    let timestamp_ms = ctx
        .current_tx_commit_time
        .map(pg_timestamp_to_unix_ms)
        .unwrap_or_else(|| chrono::Utc::now().timestamp_millis());

    let (source_info, event_id) = build_source_info(
        ctx,
        &wal_lsn,
        &schema,
        &table,
        timestamp_ms,
        relation_id,
        change_ordinal,
    )?;
    let lsn_str = &ctx.cached_lsn.as_ref().unwrap().1;
    let chkpt = make_checkpoint_meta_str(
        lsn_str,
        ctx.current_tx_id,
        &ctx.stamp_members,
    );
    let mut ev = Event::new_row(
        event_id,
        source_info,
        Op::Create,
        None,
        Some(after),
        ctx.type_mapping,
        timestamp_ms,
        0, // sized by the source queue
    )
    .with_tenant(ctx.tenant.clone())
    .with_checkpoint(chkpt);

    if let Some(tx_id) = ctx.current_tx_id {
        ev.transaction = Some(Transaction {
            id: tx_id.to_string(),
            total_order: None,
            data_collection_order: None,
            split: false,
        });
    }

    ev.schema_version = Some(loaded.fingerprint.to_string());
    ev.schema_sequence = Some(loaded.sequence);

    send_event(ctx, ev, &qualified_name, "c").await;
    Ok(())
}

/// Handle UPDATE message.
async fn handle_update(
    ctx: &mut RunCtx,
    payload_bytes: &Bytes,
    wal_lsn: Lsn,
    change_ordinal: u32,
) -> SourceResult<()> {
    let payload = payload_bytes.as_ref();
    if payload.len() < 5 {
        return Ok(());
    }

    let relation_id =
        u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
    let mut offset = 4;

    let Some(relation) = ctx.relation_map.get(&relation_id) else {
        warn!(relation_id, "update for unknown relation");
        return Ok(());
    };

    if !ctx.allow.matches(&relation.schema, &relation.table) {
        return Ok(());
    }

    let decoder = Arc::clone(&relation.decoder);
    let qualified_name = Arc::clone(&relation.qualified_name);
    let schema = relation.schema.clone();
    let table = relation.table.clone();
    let full_identity = relation.replica_identity == 'f';

    let mut before_values = None;
    let mut after_values = None;

    while offset < payload.len() {
        let marker = payload[offset];
        offset += 1;

        match marker {
            b'K' | b'O' => {
                let (values, consumed) =
                    tuple(ctx, &qualified_name, &payload[offset..])?;
                let image = if marker == b'K' {
                    Image::KeyOnly
                } else {
                    Image::Other
                };
                before_values = Some((values, image));
                offset += consumed;
            }
            b'N' => {
                let (values, _) =
                    tuple(ctx, &qualified_name, &payload[offset..])?;
                after_values = Some(values);
                break;
            }
            _ => break,
        }
    }

    let Some(after_vals) = after_values else {
        warn!("update missing new tuple");
        return Ok(());
    };

    let loaded = resolve_event_schema(ctx, relation_id).await?;
    if ctx.chunked.is_some() {
        let mut changed: Vec<&[TupleValue<'_>]> = vec![after_vals.as_slice()];
        if let Some((old, _)) = &before_values {
            changed.push(old.as_slice());
        }
        super::postgres_chunked::note_change(ctx, relation_id, &changed);
    }

    // The old row is PostgreSQL's full image ('O' under REPLICA IDENTITY
    // FULL), the source of unchanged TOAST values.
    let full_before = full_identity
        && before_values
            .as_ref()
            .is_some_and(|(_, image)| *image == Image::Other);
    let before = before_values
        .map(|(v, image)| decoder.decode_tuple(&v, image))
        .transpose()
        .map_err(|e| decode_failed(ctx, &qualified_name, e))?;
    let mut after = decoder
        .decode_tuple(&after_vals, Image::UpdateAfter)
        .map_err(|e| decode_failed(ctx, &qualified_name, e))?;
    let toast = PgRowDecoder::reconstruct_unchanged(
        &mut after,
        before.as_ref().filter(|_| full_before),
    );
    for (outcome, n) in [
        ("reconstructed", toast.reconstructed),
        ("unavailable", toast.unavailable),
    ] {
        if n > 0 {
            metrics::counter!(
                "deltaforge_pg_unchanged_toast_total",
                "pipeline" => ctx.pipeline.clone(),
                "source" => ctx.source_id.clone(),
                "outcome" => outcome,
            )
            .increment(n);
        }
    }

    let timestamp_ms = ctx
        .current_tx_commit_time
        .map(pg_timestamp_to_unix_ms)
        .unwrap_or_else(|| chrono::Utc::now().timestamp_millis());

    let (source_info, event_id) = build_source_info(
        ctx,
        &wal_lsn,
        &schema,
        &table,
        timestamp_ms,
        relation_id,
        change_ordinal,
    )?;
    let lsn_str = &ctx.cached_lsn.as_ref().unwrap().1;
    let chkpt = make_checkpoint_meta_str(
        lsn_str,
        ctx.current_tx_id,
        &ctx.stamp_members,
    );
    let mut ev = Event::new_row(
        event_id,
        source_info,
        Op::Update,
        before,
        Some(after),
        ctx.type_mapping,
        timestamp_ms,
        0, // sized by the source queue
    )
    .with_tenant(ctx.tenant.clone())
    .with_checkpoint(chkpt);

    if let Some(tx_id) = ctx.current_tx_id {
        ev.transaction = Some(Transaction {
            id: tx_id.to_string(),
            total_order: None,
            data_collection_order: None,
            split: false,
        });
    }

    ev.schema_version = Some(loaded.fingerprint.to_string());
    ev.schema_sequence = Some(loaded.sequence);

    send_event(ctx, ev, &qualified_name, "u").await;
    Ok(())
}

/// Handle DELETE message.
async fn handle_delete(
    ctx: &mut RunCtx,
    payload_bytes: &Bytes,
    wal_lsn: Lsn,
    change_ordinal: u32,
) -> SourceResult<()> {
    let payload = payload_bytes.as_ref();
    if payload.len() < 5 {
        return Ok(());
    }

    let relation_id =
        u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
    let tuple_marker = payload[4];

    let Some(relation) = ctx.relation_map.get(&relation_id) else {
        warn!(relation_id, "delete for unknown relation");
        return Ok(());
    };

    if !ctx.allow.matches(&relation.schema, &relation.table) {
        return Ok(());
    }

    if tuple_marker != b'K' && tuple_marker != b'O' {
        warn!(marker = %char::from(tuple_marker), "unexpected delete tuple marker");
        return Ok(());
    }

    let decoder = Arc::clone(&relation.decoder);
    let qualified_name = Arc::clone(&relation.qualified_name);
    let schema = relation.schema.clone();
    let table = relation.table.clone();

    let loaded = resolve_event_schema(ctx, relation_id).await?;

    let (values, _) = tuple(ctx, &qualified_name, &payload[5..])?;
    if ctx.chunked.is_some() {
        super::postgres_chunked::note_change(
            ctx,
            relation_id,
            &[values.as_slice()],
        );
    }
    let image = if tuple_marker == b'K' {
        Image::KeyOnly
    } else {
        Image::Other
    };
    let before = decoder
        .decode_tuple(&values, image)
        .map_err(|e| decode_failed(ctx, &qualified_name, e))?;

    let timestamp_ms = ctx
        .current_tx_commit_time
        .map(pg_timestamp_to_unix_ms)
        .unwrap_or_else(|| chrono::Utc::now().timestamp_millis());

    let (source_info, event_id) = build_source_info(
        ctx,
        &wal_lsn,
        &schema,
        &table,
        timestamp_ms,
        relation_id,
        change_ordinal,
    )?;
    let lsn_str = &ctx.cached_lsn.as_ref().unwrap().1;
    let chkpt = make_checkpoint_meta_str(
        lsn_str,
        ctx.current_tx_id,
        &ctx.stamp_members,
    );
    let mut ev = Event::new_row(
        event_id,
        source_info,
        Op::Delete,
        Some(before),
        None,
        ctx.type_mapping,
        timestamp_ms,
        0, // sized by the source queue
    )
    .with_tenant(ctx.tenant.clone())
    .with_checkpoint(chkpt);

    if let Some(tx_id) = ctx.current_tx_id {
        ev.transaction = Some(Transaction {
            id: tx_id.to_string(),
            total_order: None,
            data_collection_order: None,
            split: false,
        });
    }

    ev.schema_version = Some(loaded.fingerprint.to_string());
    ev.schema_sequence = Some(loaded.sequence);

    send_event(ctx, ev, &qualified_name, "d").await;
    Ok(())
}

/// Handle TRUNCATE message.
async fn handle_truncate(
    ctx: &mut RunCtx,
    payload: &[u8],
    wal_lsn: Lsn,
    change_ordinal: u32,
) -> SourceResult<()> {
    if payload.len() < 9 {
        return Ok(());
    }

    let relation_count =
        u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
    let options = payload[4];
    let cascade = (options & 1) != 0;
    let restart_identity = (options & 2) != 0;

    let mut offset = 5;
    let mut tables = Vec::with_capacity(relation_count as usize);

    for _ in 0..relation_count {
        if offset + 4 > payload.len() {
            break;
        }
        let rel_id = u32::from_be_bytes([
            payload[offset],
            payload[offset + 1],
            payload[offset + 2],
            payload[offset + 3],
        ]);
        offset += 4;

        if let Some(rel) = ctx.relation_map.get(&rel_id) {
            tables.push((rel_id, rel.schema.clone(), rel.table.clone()));
        }
    }

    info!(tables = ?tables, cascade, restart_identity, lsn = %wal_lsn, "truncate received");
    for (_, schema, table) in &tables {
        super::postgres_chunked::note_table(ctx, schema, table);
    }

    let timestamp_ms = chrono::Utc::now().timestamp_millis();

    for (rel_id, schema, table) in &tables {
        let source_info = SourceInfo {
            version: concat!("deltaforge-", env!("CARGO_PKG_VERSION"))
                .to_string(),
            connector: "postgresql".to_string(),
            name: ctx.pipeline.clone(),
            ts_ms: timestamp_ms,
            db: ctx.database.clone(),
            schema: Some(schema.clone()),
            table: table.clone(),
            snapshot: None,
            position: {
                let mut p = SourcePosition::postgres(
                    wal_lsn.to_string(),
                    ctx.current_tx_id.map(|id| id as i64),
                    None,
                );
                // One ordinal for the truncate message; relation OID
                // disambiguates the truncated tables.
                p.tx_final_lsn = ctx.current_final_lsn.clone();
                p.commit_version = commit_version(ctx);
                p.commit_version = commit_version(ctx);
                p.relation_oid = Some(*rel_id);
                p.change_ordinal = Some(change_ordinal);
                p
            },
        };

        // Truncate carries row-like identity coordinates (relation OID +
        // per-tx change ordinal), so its id is a `pgrow`. Required - fail closed.
        if ctx.system_identifier == 0 {
            return Err(SourceError::Other(anyhow::anyhow!(
                "truncate identity: system_identifier unavailable"
            )));
        }
        let truncate_id =
            super::pg_row_event_id(&source_info, ctx.system_identifier)
                .map_err(|e| SourceError::Other(anyhow::anyhow!(e)))?;

        let ddl_payload = serde_json::json!({
            "sql": "TRUNCATE",
            "cascade": cascade,
            "restart_identity": restart_identity,
        });

        let mut ev = Event::new_ddl(
            truncate_id,
            source_info,
            ddl_payload,
            ctx.type_mapping,
            timestamp_ms,
            0,
        )
        .with_tenant(ctx.tenant.clone())
        .with_checkpoint(make_checkpoint_meta(
            &wal_lsn,
            ctx.current_tx_id,
            &ctx.stamp_members,
        ));

        if let Some(tx_id) = ctx.current_tx_id {
            ev.transaction = Some(Transaction {
                id: tx_id.to_string(),
                total_order: None,
                data_collection_order: None,
                split: false,
            });
        }

        if ctx.tx.send(SourceItem::event(ev)).await.is_ok()
            && ctx.current_tx_id.is_some()
        {
            ctx.open_tx_events += 1;
        }
    }

    Ok(())
}

/// Send event and update metrics.
///
/// Uses `try_send` (non-blocking) when the channel has capacity to avoid
/// the overhead of the async state machine on every single row. Falls back
/// to the async `send` only when the channel is full (backpressure).
/// Counter handles are cached (`EventCounters`) to avoid registry lookups per event.
#[inline]
async fn send_event(
    ctx: &mut RunCtx,
    ev: Event,
    table_name: &Arc<str>,
    op: &'static str,
) {
    let ok = match ctx.tx.try_send(SourceItem::event(ev)) {
        Ok(()) => true,
        Err(tokio::sync::mpsc::error::TrySendError::Full(item)) => {
            ctx.tx.send(item).await.is_ok()
        }
        Err(_) => false,
    };
    if ok {
        if ctx.current_tx_id.is_some() {
            ctx.open_tx_events += 1;
        }
        ctx.event_counters.increment(table_name, op);
    } else {
        error!(source_id = %ctx.source_id, op, "channel send failed");
    }
}

fn source_error_kind(e: &SourceError) -> &'static str {
    match e.root() {
        SourceError::Auth { .. } => "auth",
        SourceError::Connect { .. } => "connect",
        SourceError::Checkpoint { .. } => "checkpoint",
        SourceError::Schema { .. } => "schema",
        SourceError::Lineage { .. } => "lineage",
        SourceError::Incompatible { .. } => "incompatible",
        SourceError::Permission { .. } => "permission",
        SourceError::NotFound { .. } => "not_found",
        SourceError::Io(_) => "io",
        SourceError::Timeout { .. } => "timeout",
        SourceError::Backpressure => "backpressure",
        SourceError::Cancelled => "cancelled",
        SourceError::Other(_) => "other",
        SourceError::Incident { .. } => unreachable!("root unwraps incidents"),
    }
}

/// Read null-terminated C string from buffer.
fn read_cstring(data: &[u8], offset: &mut usize) -> String {
    let start = *offset;
    while *offset < data.len() && data[*offset] != 0 {
        *offset += 1;
    }
    let s = String::from_utf8_lossy(&data[start..*offset]).to_string();
    if *offset < data.len() {
        *offset += 1;
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An idle checkpoint needs the option on, the stream at a transaction
    /// boundary, the server past the last handed-over position and the
    /// interval elapsed since the previous one.
    #[test]
    fn idle_checkpoint_only_at_a_boundary_past_the_last_position_per_interval()
    {
        use std::time::{Duration, Instant};
        let every = Some(Duration::from_secs(10));
        let now = Instant::now();
        let (past, at) = (Lsn::from_u64(200), Lsn::from_u64(100));
        // Due: on, at a boundary, server ahead, none yet.
        assert!(idle_checkpoint_due(every, None, now, true, past, at));
        // Off.
        assert!(!idle_checkpoint_due(None, None, now, true, past, at));
        // An open transaction or held window events.
        assert!(!idle_checkpoint_due(every, None, now, false, past, at));
        // The server has not moved past the last handed-over position.
        assert!(!idle_checkpoint_due(every, None, now, true, at, at));
        assert!(!idle_checkpoint_due(every, None, now, true, at, past));
        // The previous one is more recent than the interval.
        let recent = now - Duration::from_secs(9);
        assert!(!idle_checkpoint_due(
            every,
            Some(recent),
            now,
            true,
            past,
            at
        ));
        let old = now - Duration::from_secs(10);
        assert!(idle_checkpoint_due(every, Some(old), now, true, past, at));
    }

    /// The TxCommit marker carries a boundary built from the COMMIT record's
    /// end_lsn and the frozen system_identifier lineage: the checkpoint passes
    /// through and a durable watermark is produced when lineage is available.
    #[test]
    fn pg_commit_boundary_uses_commit_lsn_and_lineage() {
        let end_lsn = Lsn::from(0x00AB_CDEFu64);
        let cp = CheckpointMeta::from_vec(b"cp".to_vec());
        let boundary = boundary_for_pg_commit(42, &end_lsn, Some(7), cp);
        assert_eq!(boundary.checkpoint.as_bytes(), b"cp");
        assert!(
            boundary.durable_watermark.is_some(),
            "a known lineage must produce a durable watermark"
        );
    }

    /// `system_identifier == 0` means lineage is unavailable: fail closed with no
    /// synthesized watermark (durable mode then fails at the sink, never guesses).
    #[test]
    fn pg_commit_boundary_without_lineage_has_no_watermark() {
        let end_lsn = Lsn::from(0x00AB_CDEFu64);
        let cp = CheckpointMeta::from_vec(b"cp".to_vec());
        let boundary = boundary_for_pg_commit(0, &end_lsn, Some(7), cp);
        assert!(
            boundary.durable_watermark.is_none(),
            "missing lineage must not synthesize a watermark"
        );
    }

    #[test]
    fn test_read_cstring() {
        let data = b"hello\0world\0";
        let mut offset = 0;
        assert_eq!(read_cstring(data, &mut offset), "hello");
        assert_eq!(offset, 6);
        assert_eq!(read_cstring(data, &mut offset), "world");
    }

    #[test]
    fn read_cstring_without_terminator_stops_at_end() {
        // No trailing NUL: the scan must stop exactly at data.len() and NOT
        // advance past it (pins the two `<` bounds against `<=`, which would
        // over-read/panic or push offset beyond the buffer).
        let data = b"abc";
        let mut offset = 0;
        assert_eq!(read_cstring(data, &mut offset), "abc");
        assert_eq!(offset, 3);
    }

    /// In-stream drift compares Relation content (the projection without
    /// its OID).
    fn columns_differ(a: &[RelationColumn], b: &[RelationColumn]) -> bool {
        use super::super::postgres_event_schema::RelationProjection;
        !RelationProjection::of(1, 'd', a)
            .same_content(&RelationProjection::of(1, 'd', b))
    }

    #[test]
    fn typmod_or_key_flag_changes_are_drift() {
        let base = vec![RelationColumn {
            name: "sku".into(),
            type_oid: 1043,
            type_modifier: 14,
            flags: 0,
        }];
        let mut typmod = base.clone();
        typmod[0].type_modifier = 24;
        let mut key = base.clone();
        key[0].flags = 1;
        assert!(columns_differ(&base, &typmod));
        assert!(columns_differ(&base, &key));
    }

    #[test]
    fn columns_differ_on_name_or_oid_change() {
        let base = vec![RelationColumn {
            name: "id".into(),
            type_oid: 23,
            type_modifier: -1,
            flags: 1,
        }];
        // Name differs only → differ (pins `||`: `&&` would need oid to differ too).
        let name_only = vec![RelationColumn {
            name: "ID".into(),
            type_oid: 23,
            type_modifier: -1,
            flags: 1,
        }];
        assert!(columns_differ(&base, &name_only));
        // OID differs only → differ.
        let oid_only = vec![RelationColumn {
            name: "id".into(),
            type_oid: 25,
            type_modifier: -1,
            flags: 1,
        }];
        assert!(columns_differ(&base, &oid_only));
        // Identical → no difference.
        assert!(!columns_differ(&base, &base.clone()));
        // Length mismatch → differ.
        assert!(columns_differ(&base, &[]));
    }

    #[test]
    fn test_relation_column_is_key() {
        let key_col = RelationColumn {
            name: "id".into(),
            type_oid: 23,
            type_modifier: -1,
            flags: 1,
        };
        assert!(key_col.is_key());

        let non_key_col = RelationColumn {
            name: "name".into(),
            type_oid: 25,
            type_modifier: -1,
            flags: 0,
        };
        assert!(!non_key_col.is_key());
    }

    #[test]
    fn test_columns_differ() {
        let cols1 = vec![
            RelationColumn {
                name: "id".into(),
                type_oid: 23,
                type_modifier: -1,
                flags: 1,
            },
            RelationColumn {
                name: "name".into(),
                type_oid: 25,
                type_modifier: -1,
                flags: 0,
            },
        ];

        let cols2 = vec![
            RelationColumn {
                name: "id".into(),
                type_oid: 23,
                type_modifier: -1,
                flags: 1,
            },
            RelationColumn {
                name: "name".into(),
                type_oid: 25,
                type_modifier: -1,
                flags: 0,
            },
        ];

        let cols3 = vec![
            RelationColumn {
                name: "id".into(),
                type_oid: 23,
                type_modifier: -1,
                flags: 1,
            },
            RelationColumn {
                name: "name".into(),
                type_oid: 25,
                type_modifier: -1,
                flags: 0,
            },
            RelationColumn {
                name: "status".into(),
                type_oid: 25,
                type_modifier: -1,
                flags: 0,
            },
        ];

        assert!(!columns_differ(&cols1, &cols2));
        assert!(columns_differ(&cols1, &cols3));
    }
}
