use crate::gtid_set::GtidSet;
use crate::mysql::LoopControl;
use crate::mysql::RunCtx;
use common::{ts_sec_to_ms, watchdog};
use deltaforge_core::{
    Event, Op, SourceError, SourceInfo, SourceItem, SourcePosition,
    SourceResult, Transaction,
};
use metrics::counter;
use mysql_binlog_connector_rust::{
    binlog_parser::BinlogParser,
    event::{
        event_data::EventData, event_header::EventHeader,
        table_map_event::TableMapEvent,
    },
};
use tracing::instrument;
use tracing::{debug, error, info, warn};

use crate::mysql::mysql_helpers::{
    checkpoint_lineage, make_checkpoint_meta, short_sql,
};

use deltaforge_config::OUTBOX_SCHEMA_SENTINEL;

use super::mysql_decode_pool::{DecodePool, Done, Images, Pending, RowsJob};

/// Most items the read loop holds before it sends them.
const OUTBOX_ITEMS: usize = 256;

/// Most rows a batch for the decode workers holds.
const BATCH_ROWS: usize = 256;

/// The source's items on their way to the coordinator's channel. While the
/// binlog read loop holds ([`Outbox::set_hold`]) they are kept and sent in
/// one burst - when the next binlog event is not already received, at
/// [`OUTBOX_ITEMS`], and before any wait of the loop - so a coordinator on
/// another worker is woken once per burst rather than once per item. Every
/// other caller sends at once. Either way the channel receives the items
/// in the order they were emitted.
///
/// With decode workers ([`super::mysql_decode_pool`]) the items are first
/// gathered into batches (at most [`OUTBOX_ITEMS`] items or [`BATCH_ROWS`]
/// rows), whose rows events the workers decode; finished batches are held
/// in the order they were queued, so the channel still receives every item
/// in emission order. A sending at once (outside the read loop's hold), a
/// [`flush`] and a [`barrier`] first wait for every queued batch.
pub(crate) struct Outbox {
    held: std::collections::VecDeque<SourceItem>,
    hold: bool,
    /// The decode workers; `None` decodes on the source task.
    pool: Option<DecodePool>,
    /// The batch being gathered for the workers.
    building: Vec<Pending>,
    building_rows: usize,
    /// A rows event failed to decode on a worker. Everything emitted before
    /// it is held; nothing emitted after it is ever sent. Taken once by
    /// [`Outbox::take_failure`] (the source then fails with it).
    failure: Option<SourceError>,
    failed: bool,
}

impl Outbox {
    pub(crate) fn new() -> Self {
        Self {
            held: std::collections::VecDeque::new(),
            hold: false,
            pool: None,
            building: Vec::new(),
            building_rows: 0,
            failure: None,
            failed: false,
        }
    }

    /// An outbox whose rows events are decoded by `workers` threads (none:
    /// on the source task, as [`Outbox::new`]).
    pub(crate) fn with_workers(workers: usize) -> Self {
        let mut out = Self::new();
        if workers > 0 {
            out.pool = Some(DecodePool::new(workers, 2 * workers));
        }
        out
    }

    /// Nothing held, gathered or with the workers.
    pub(crate) fn is_empty(&self) -> bool {
        self.held.is_empty()
            && self.building.is_empty()
            && self.pool.as_ref().is_none_or(DecodePool::is_idle)
    }

    /// Whether rows events go to the decode workers.
    pub(crate) fn parallel(&self) -> bool {
        self.pool.is_some() && !self.failed
    }

    /// The decode failure a worker found, once.
    pub(crate) fn take_failure(&mut self) -> Option<SourceError> {
        self.failure.take()
    }

    /// Whether emitted items are held (the read loop) or sent at once.
    pub(crate) fn set_hold(&mut self, hold: bool) {
        self.hold = hold;
    }

    /// A finished batch, in queue order: its items are held; a failure
    /// ends the workers and drops everything gathered after it.
    fn absorb(&mut self, done: Done) {
        self.held.extend(done.items);
        if let Some(e) = done.failure {
            self.failure = Some(e);
            self.failed = true;
            self.pool = None;
            self.building.clear();
            self.building_rows = 0;
        }
    }

    /// Every finished batch that is next in order, without waiting.
    fn collect(&mut self) {
        while let Some(done) = self.pool.as_mut().and_then(DecodePool::ready) {
            self.absorb(done);
        }
    }

    /// Queue the gathered batch, waiting for room. Cancel-safe: the batch
    /// leaves `building` only when it is queued.
    async fn submit(&mut self) {
        while !self.building.is_empty() {
            let Some(pool) = self.pool.as_mut() else {
                return;
            };
            if pool.has_room() {
                let batch = std::mem::take(&mut self.building);
                self.building_rows = 0;
                pool.submit(batch);
                return;
            }
            pool.room().await;
            self.collect();
        }
    }

    /// Queue the gathered batch and hold every batch queued so far.
    /// Cancel-safe (see [`Outbox::submit`]; a batch received while waiting
    /// is kept by the pool).
    async fn drain(&mut self) {
        self.submit().await;
        while let Some(done) = match self.pool.as_mut() {
            Some(pool) => pool.next().await,
            None => None,
        } {
            self.absorb(done);
        }
    }
}

/// Send one item: `try_send` while the channel has room (no async state
/// machine per row), the awaiting `send` only when it is full
/// (backpressure). False when the channel is closed (shutdown).
#[inline]
async fn send_item(tx: &deltaforge_core::SourceTx, item: SourceItem) -> bool {
    match tx.try_send(item) {
        Ok(()) => true,
        Err(tokio::sync::mpsc::error::TrySendError::Full(item)) => {
            tx.send(item).await.is_ok()
        }
        Err(_) => false,
    }
}

/// Emit `item` after everything emitted before it: held while the read
/// loop holds, else sent at once. False when the channel is closed
/// (shutdown): what was held is dropped with it.
pub(crate) async fn emit(
    tx: &deltaforge_core::SourceTx,
    out: &mut Outbox,
    item: SourceItem,
) -> bool {
    if out.failed {
        // Past a decode failure nothing is sent (the source fails with it).
        return true;
    }
    if out.pool.is_some() {
        out.building.push(Pending::Ready(item));
        return gathered(tx, out).await;
    }
    if out.hold {
        out.held.push_back(item);
        if out.held.len() >= OUTBOX_ITEMS {
            return flush(tx, out).await;
        }
        return true;
    }
    flush(tx, out).await && send_item(tx, item).await
}

/// Queue a rows event for the decode workers (only while
/// [`Outbox::parallel`]), after everything emitted before it.
pub(crate) async fn queue_rows(
    tx: &deltaforge_core::SourceTx,
    out: &mut Outbox,
    job: RowsJob,
) -> bool {
    out.building_rows += job.images.rows();
    out.building.push(Pending::Rows(job));
    gathered(tx, out).await
}

/// After an item was gathered: outside the read loop's hold everything goes
/// out now; inside it a full batch is queued, finished batches are held,
/// and a full hold is sent.
async fn gathered(tx: &deltaforge_core::SourceTx, out: &mut Outbox) -> bool {
    if !out.hold {
        return flush(tx, out).await;
    }
    if out.building.len() >= OUTBOX_ITEMS || out.building_rows >= BATCH_ROWS {
        out.submit().await;
    }
    out.collect();
    if out.held.len() >= OUTBOX_ITEMS {
        return send_held(tx, out).await;
    }
    true
}

/// Send everything emitted so far, in order: with decode workers, every
/// queued batch is waited for first. False when the channel is closed: the
/// rest is dropped (nothing reads it). Cancel-safe (a window's time bound
/// can interrupt it): an item leaves the outbox only with the channel's
/// room for it in hand, so an interrupted flush loses nothing. A decode
/// failure found here is left for [`Outbox::take_failure`].
pub(crate) async fn flush(
    tx: &deltaforge_core::SourceTx,
    out: &mut Outbox,
) -> bool {
    out.drain().await;
    send_held(tx, out).await
}

/// Before a step the source cannot take back (a durable write, a wait for
/// the stream): every item emitted so far is sent, and a decode failure
/// among them is returned - the step is never taken past it, as without
/// decode workers. A no-op without them.
pub(crate) async fn barrier(ctx: &mut RunCtx) -> SourceResult<()> {
    if ctx.outbox.parallel() {
        flush(&ctx.tx, &mut ctx.outbox).await;
    }
    match ctx.outbox.take_failure() {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

/// Send what is held, in order (see [`flush`]).
async fn send_held(tx: &deltaforge_core::SourceTx, out: &mut Outbox) -> bool {
    use tokio::sync::mpsc::error::TrySendError;
    while let Some(item) = out.held.pop_front() {
        match tx.try_send(item) {
            Ok(()) => {}
            Err(TrySendError::Full(item)) => {
                out.held.push_front(item);
                let front = out.held.front_mut().expect("the item put back");
                let Ok(room) = tx.reserve_for(front).await else {
                    out.held.clear();
                    return false;
                };
                room.send(out.held.pop_front().expect("the item put back"));
            }
            Err(TrySendError::Closed(_)) => {
                out.held.clear();
                return false;
            }
        }
    }
    true
}

/// With decode workers, when the stream has no event at hand: every batch
/// that finishes (in order) goes out, and what is gathered goes to the
/// workers once they are idle (while they are busy it keeps gathering, so
/// batches grow with the load), until the stream yields its next event or
/// nothing is left. The event, or `None` once everything is decoded and
/// sent (the caller then waits on the stream as without workers). A decode
/// failure ends it, as at any other point the batch is taken back.
/// Cancel-safe: the read keeps what it received, a finished batch is kept
/// by the pool until taken, a gathered batch leaves only when queued.
async fn idle_read(
    stream: &mut super::mysql_read_ahead::ReadAhead,
    ctx: &mut RunCtx,
) -> Result<
    Option<
        Result<
            (EventHeader, EventData),
            common::RetryOutcome<
                mysql_binlog_connector_rust::binlog_error::BinlogError,
            >,
        >,
    >,
    LoopControl,
> {
    enum Next<R> {
        Read(R),
        Done(Option<Done>),
    }
    loop {
        ctx.outbox.collect();
        send_held(&ctx.tx, &mut ctx.outbox).await;
        if let Some(e) = ctx.outbox.take_failure() {
            return Err(LoopControl::Fail(e));
        }
        let idle = ctx.outbox.pool.as_ref().is_none_or(DecodePool::is_idle);
        if idle {
            if ctx.outbox.building.is_empty() {
                return Ok(None);
            }
            ctx.outbox.submit().await;
            continue;
        }
        let Some(pool) = ctx.outbox.pool.as_mut() else {
            return Ok(None);
        };
        let next = tokio::select! {
            biased;
            r = stream.read() => Next::Read(r),
            d = pool.next() => Next::Done(d),
        };
        match next {
            Next::Read(r) => {
                return Ok(Some(r.map_err(common::RetryOutcome::Failed)));
            }
            Next::Done(Some(done)) => ctx.outbox.absorb(done),
            Next::Done(None) => {}
        }
    }
}

pub(super) async fn read_next_event(
    stream: &mut super::mysql_read_ahead::ReadAhead,
    ctx: &mut RunCtx,
) -> Result<(EventHeader, EventData), LoopControl> {
    // A rows event a decode worker could not decode ends the stream where
    // it would have without workers: before anything read after it.
    if let Some(e) = ctx.outbox.take_failure() {
        return Err(LoopControl::Fail(e));
    }
    // Test hook: the connection "dropped" right here.
    if crate::stream_probe::take_disconnect() {
        return Err(LoopControl::Reconnect);
    }
    // What a window prefetched comes first, then the error that ended
    // the prefetch, then the stream.
    if let Some((received, seq, header, data)) = ctx.prefetched.pop_front() {
        ctx.last_received = received;
        ctx.last_seq = seq;
        return Ok((header, data));
    }
    ctx.last_seq = 0;
    let read = match ctx.prefetch_error.take() {
        Some(e) => Err(common::RetryOutcome::Failed(e)),
        None => {
            // Held items go out before the loop would wait for the stream:
            // an event already received is taken without waiting (the read
            // is cancel-safe: the vendored channel keeps what it read).
            let ready = if ctx.outbox.is_empty() {
                None
            } else {
                tokio::select! {
                    biased;
                    r = stream.read() => Some(r),
                    () = std::future::ready(()) => None,
                }
            };
            match ready {
                Some(Ok(event)) => Ok(event),
                Some(Err(e)) => Err(common::RetryOutcome::Failed(e)),
                None => {
                    // With decode workers: the next event or a finished
                    // batch, whichever comes first; the stream is never held
                    // up by batches still decoding.
                    let early = if ctx.outbox.parallel() {
                        idle_read(stream, ctx).await?
                    } else {
                        None
                    };
                    match early {
                        Some(read) => read,
                        None => {
                            flush(&ctx.tx, &mut ctx.outbox).await;
                            if let Some(e) = ctx.outbox.take_failure() {
                                return Err(LoopControl::Fail(e));
                            }
                            watchdog(
                                stream.read(),
                                ctx.inactivity,
                                &ctx.cancel,
                                "binlog_read",
                            )
                            .await
                        }
                    }
                }
            }
        }
    };
    match read {
        Ok(event) => {
            ctx.last_received = std::time::Instant::now();
            note_parser_table_maps(ctx, stream.table_maps(), &event.1);
            Ok(event)
        }
        Err(outcome) => {
            // The server purged the binlog the resume position needs: the
            // position is gone (an operator incident, not a retry).
            let purged = matches!(
                &outcome,
                common::RetryOutcome::Failed(
                    mysql_binlog_connector_rust::binlog_error::BinlogError::ConnectError(m)
                )
                    | common::RetryOutcome::Exhausted {
                        last_error:
                            mysql_binlog_connector_rust::binlog_error::BinlogError::ConnectError(m),
                        ..
                    } if super::mysql_errors::is_purged_error(m)
            );
            let mut control = LoopControl::from_binlog_outcome(outcome);
            if purged && let LoopControl::Fail(cause) = control {
                control = LoopControl::Fail(super::gtid_position_unavailable(
                    &ctx.source_id,
                    ctx.expected_uuid().ok().as_deref(),
                    ctx.checkpoint_gtid.as_deref(),
                    "purged",
                    cause,
                ));
            }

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

pub(super) async fn dispatch_event(
    ctx: &mut RunCtx,
    header: &EventHeader,
    data: EventData,
) -> SourceResult<()> {
    debug!(
        timestamp = header.timestamp,
        event_type = header.event_type,
        event_length = header.event_length,
        server_id = header.server_id,
        next_event_pos = ctx.last_pos,
        "event received"
    );

    ctx.meters.bytes.increment(header.event_length as u64);

    match data {
        // A compressed transaction: its events, in order. They have no
        // binlog position of their own; they all end where the payload ends
        // (as the binlog scanner numbers them).
        EventData::TransactionPayload(tp) => {
            for (h, d) in tp.uncompressed_events {
                let inner = EventHeader {
                    next_event_position: header.next_event_position,
                    ..h
                };
                if matches!(d, EventData::TransactionPayload(_)) {
                    return Err(SourceError::Other(anyhow::anyhow!(
                        "a compressed transaction nested in another"
                    )));
                }
                dispatch_one(ctx, &inner, d).await?;
            }
            Ok(())
        }
        other => dispatch_one(ctx, header, other).await,
    }
}

async fn dispatch_one(
    ctx: &mut RunCtx,
    header: &EventHeader,
    data: EventData,
) -> SourceResult<()> {
    if matches!(
        data,
        EventData::WriteRows(_)
            | EventData::UpdateRows(_)
            | EventData::DeleteRows(_)
    ) {
        // Every rows event counts, tracked table or not.
        ctx.rows_ordinal += 1;
    }
    use crate::stream_probe::Point;
    let point = match &data {
        EventData::Gtid(_) => Some(Point::AfterGtid),
        EventData::TableMap(_) => Some(Point::AfterTableMap),
        EventData::WriteRows(_)
        | EventData::UpdateRows(_)
        | EventData::DeleteRows(_) => Some(Point::AfterRows),
        EventData::Xid(_) => Some(Point::AfterXid),
        EventData::Query(q) if q.query.trim().eq_ignore_ascii_case("BEGIN") => {
            Some(Point::AfterBegin)
        }
        _ => None,
    };
    let handled = dispatch_kind(ctx, header, data).await;
    if let (Ok(()), Some(p)) = (&handled, point) {
        crate::stream_probe::after(p).await;
    }
    handled
}

async fn dispatch_kind(
    ctx: &mut RunCtx,
    header: &EventHeader,
    data: EventData,
) -> SourceResult<()> {
    match data {
        EventData::TableMap(tm) => handle_table_map(ctx, tm).await,
        EventData::WriteRows(wr) => handle_write_rows(ctx, header, wr).await,
        EventData::UpdateRows(ur) => handle_update_rows(ctx, header, ur).await,
        EventData::DeleteRows(dr) => handle_delete_rows(ctx, header, dr).await,
        EventData::Query(q) => handle_query(ctx, header, q).await,
        EventData::Gtid(gt) => handle_gtid(ctx, gt).await,
        EventData::Rotate(rot) => {
            handle_rotate(ctx, rot);
            Ok(())
        }
        EventData::Xid(_) => {
            handle_xid(ctx).await;
            Ok(())
        }

        EventData::FormatDescription(fde) => {
            ctx.binlog_server_version =
                super::mysql_ddl_attribution::parse_server_version(
                    &fde.server_version,
                );
            Ok(())
        }
        EventData::PreviousGtids(_)
        | EventData::RowsQuery(_)
        | EventData::TransactionPayload(_)
        | EventData::XaPrepare(_)
        | EventData::HeartBeat
        | EventData::NotSupported => Ok(()),
        // The change stream's parser never skips row bodies; one it did not
        // decode would lose rows, so it fails closed.
        EventData::Skipped => Err(SourceError::Other(anyhow::anyhow!(
            "mysql binlog: a rows or table map event was not parsed"
        ))),
        // MariaDB events: a MySQL server never writes them.
        EventData::MariadbGtid(_)
        | EventData::MariadbGtidList(_)
        | EventData::AnnotateRows(_)
        | EventData::BinlogCheckpoint(_) => {
            Err(SourceError::Other(anyhow::anyhow!(
                "mysql binlog: a MariaDB event (type {})",
                header.event_type
            )))
        }
    }
}

#[instrument(skip_all, fields(source_id=%ctx.source_id))]
async fn handle_table_map(
    ctx: &mut RunCtx,
    tm: std::sync::Arc<TableMapEvent>,
) -> SourceResult<()> {
    debug!(
        table_id = tm.table_id,
        db = %tm.database_name,
        table = %tm.table_name,
        "table map"
    );
    // Every table's map is kept, captured or not: a rows event is skipped
    // by the allow-list only once its table is known. The map lives until
    // the transaction's commit boundary (`release_table_maps`).
    if ctx.table_map.insert(tm.table_id, tm).is_none() {
        ctx.meters.source_maps_installed.increment(1);
        set_table_maps(ctx, "source", ctx.table_map.len());
    }
    Ok(())
}

/// `deltaforge_mysql_table_maps{map}`: the table maps held now by the
/// stream's binlog parser (`parser`) or by the dispatching source
/// (`source`). Both are bounded by the open transaction's tables.
fn set_table_maps(ctx: &RunCtx, map: &'static str, n: usize) {
    match map {
        "source" => ctx.meters.source_maps.set(n as f64),
        "parser" => ctx.meters.parser_maps.set(n as f64),
        _ => metrics::gauge!(
            "deltaforge_mysql_table_maps",
            "pipeline" => ctx.pipeline.clone(),
            "source" => ctx.source_id.clone(),
            "map" => map,
        )
        .set(n as f64),
    }
}

/// The source's metrics whose labels never change, registered once (not
/// looked up again for every binlog event).
pub(crate) struct SourceMeters {
    bytes: metrics::Counter,
    source_maps_installed: metrics::Counter,
    parser_maps_installed: metrics::Counter,
    source_maps: metrics::Gauge,
    parser_maps: metrics::Gauge,
}

impl SourceMeters {
    pub(crate) fn new(pipeline: &str, source: &str) -> Self {
        let installed = |map: &'static str| {
            counter!(
                "deltaforge_mysql_table_maps_installed_total",
                "pipeline" => pipeline.to_string(),
                "source" => source.to_string(),
                "map" => map,
            )
        };
        let maps = |map: &'static str| {
            metrics::gauge!(
                "deltaforge_mysql_table_maps",
                "pipeline" => pipeline.to_string(),
                "source" => source.to_string(),
                "map" => map,
            )
        };
        Self {
            bytes: counter!(
                "deltaforge_source_bytes_total",
                "pipeline" => pipeline.to_string(),
                "source" => source.to_string(),
            ),
            source_maps_installed: installed("source"),
            parser_maps_installed: installed("parser"),
            source_maps: maps("source"),
            parser_maps: maps("parser"),
        }
    }
}

/// Release the dispatching source's table maps. At a transaction's commit
/// boundary no later rows event can reference them (each statement's rows
/// follow its own table maps), and when a stream is reopened the server
/// sends them again from the resume boundary. MySQL can give a table a new
/// table id each time it reopens the table, so kept maps would grow with
/// the number of transactions.
pub(super) fn release_table_maps(ctx: &mut RunCtx) {
    if !ctx.table_map.is_empty() {
        ctx.table_map.clear();
        set_table_maps(ctx, "source", 0);
    }
}

/// Export the stream parser's table maps (how many it holds, and the
/// installations since the last export) after a read that can change them.
fn note_parser_table_maps(
    ctx: &mut RunCtx,
    (installed, held): (u64, usize),
    data: &EventData,
) {
    if !matches!(
        data,
        EventData::TableMap(_)
            | EventData::Xid(_)
            | EventData::Query(_)
            | EventData::TransactionPayload(_)
    ) {
        return;
    }
    // A reopened stream's parser counts from zero.
    let new = installed
        .checked_sub(ctx.parser_table_maps_installed)
        .unwrap_or(installed);
    ctx.parser_table_maps_installed = installed;
    if new > 0 {
        ctx.meters.parser_maps_installed.increment(new);
    }
    set_table_maps(ctx, "parser", held);
}

/// Build SourceInfo for MySQL events
fn build_source_info(
    ctx: &RunCtx,
    header: &EventHeader,
    db: &str,
    table: &str,
    row_ordinal: u32,
) -> SourceResult<(SourceInfo, deltaforge_core::EventId)> {
    let source = SourceInfo {
        version: concat!("deltaforge-", env!("CARGO_PKG_VERSION")).to_string(),
        connector: "mysql".to_string(),
        name: ctx.pipeline.clone(),
        ts_ms: ts_sec_to_ms(header.timestamp),
        db: db.to_string(),
        schema: None, // MySQL doesn't have schemas
        table: table.to_string(),
        snapshot: None,
        position: SourcePosition::mysql(
            ctx.server_id as u32,
            // The current transaction's exact GTID - the immutable identity
            // coordinate - not the accumulated executed set (which stays in the
            // checkpoint for resume).
            ctx.current_gtid.clone(),
            Some(ctx.last_file.clone()),
            // `last_pos` is the current event's end_log_pos (next_event_position).
            Some(ctx.last_pos),
            Some(row_ordinal),
        )
        .with_commit_version(ctx.tx_version),
    };
    // The stable id is required at the source boundary - fail closed if it
    // cannot be derived (MySQL always has a server_id, so the server-id+file
    // fallback keeps this derivable even without GTIDs).
    let id = super::mysql_row_event_id(&source).map_err(|e| {
        SourceError::Other(anyhow::anyhow!("mysql row identity: {e}"))
    })?;
    Ok((source, id))
}

/// The rows of one rows event, as the three rows handlers share them: the
/// table's selection, then one event per row built here without its row
/// image (position, identity, checkpoint, transaction, schema version),
/// then the images decoded into them - on the decode workers when the
/// outbox has them, else here ([`emit_rows`]). Every image of the event is
/// decoded before any of its events is sent, so a value that cannot be
/// decoded emits nothing from the event (the `source_decode_failed`
/// incident).
async fn handle_rows(
    ctx: &mut RunCtx,
    header: &EventHeader,
    table_id: u64,
    op: Op,
    images: Images,
) -> SourceResult<()> {
    let Some(tm) = ctx.table_map.get(&table_id).cloned() else {
        return Err(super::mysql_errors::unmapped_table_id(table_id));
    };
    let tm: &TableMapEvent = &tm;
    // The signal table's rows ask for table jobs; they are never delivered.
    if super::mysql_signal::is_signal_table(
        ctx,
        &tm.database_name,
        &tm.table_name,
    ) {
        super::mysql_signal::on_rows(
            ctx,
            &tm.database_name,
            &tm.table_name,
            &images,
        )
        .await;
        return Ok(());
    }
    if !ctx.allow.matches(&tm.database_name, &tm.table_name) {
        return Ok(());
    }
    let loaded = super::mysql_selection::select_for_rows(ctx, tm).await?;
    if ctx.chunked.is_some() {
        super::mysql_online::note_rows(
            ctx,
            &tm.database_name,
            &tm.table_name,
            &loaded.decoder,
            &images,
        );
    }
    let (label, code) = match op {
        Op::Update => ("update", "u"),
        Op::Delete => ("delete", "d"),
        _ => ("insert", "c"),
    };
    debug!(source_id=%ctx.source_id, db=%tm.database_name, table=%tm.table_name, rows=images.rows(), op=label, "rows");

    // Shared by every row of this event.
    let ts_ms = ts_sec_to_ms(header.timestamp);
    // Inside a transaction a row's checkpoint is the last proven boundary:
    // a resume from it re-reads the transaction, never starts inside it.
    let checkpoint = ctx.row_checkpoint();
    let transaction = ctx.current_gtid.as_ref().map(|gtid| Transaction {
        id: gtid.clone(),
        total_order: None,
        data_collection_order: None,
        split: false,
    });
    // Standalone (non-GTID) rows carry their binlog watermark atomically
    // with their checkpoint; shared across every row in this binlog event.
    let standalone_wm = standalone_row_watermark(ctx, &transaction);
    let fingerprint_str = loaded.fingerprint.to_string();
    // Every row change of an outbox table is tagged: the outbox processor
    // publishes inserts and drops updates and deletes, so none reaches
    // ordinary sinks.
    let is_outbox = !ctx.outbox_tables.is_empty()
        && ctx.outbox_tables.matches(&tm.database_name, &tm.table_name);
    let table = format!("{}.{}", tm.database_name, tm.table_name);

    // Row ordinal resets per rows event and increments per row (an update's
    // before/after pair is one row); with the event's end_log_pos it
    // uniquely identifies each row change.
    let mut shells = Vec::with_capacity(images.rows());
    for row_ordinal in 0..images.rows() {
        let (source_info, event_id) = match build_source_info(
            ctx,
            header,
            &tm.database_name,
            &tm.table_name,
            row_ordinal as u32,
        ) {
            Ok(built) => built,
            // The images are decoded before any identity is derived: a
            // value that cannot be decoded is the event's failure.
            Err(e) => {
                return Err(RowsJob::decode_failure(
                    &loaded.decoder,
                    &ctx.source_id,
                    &table,
                    &images,
                )
                .unwrap_or(e));
            }
        };
        let mut ev = Event::new_row(
            event_id,
            source_info,
            op,
            None,
            None,
            ctx.type_mapping,
            ts_ms,
            0, // sized after decode (`RowsJob::fill`)
        )
        .with_tenant(ctx.tenant.clone())
        .with_checkpoint(checkpoint.clone());
        ev.transaction = transaction.clone();
        if let Some(wm) = &standalone_wm {
            ev.set_boundary(deltaforge_core::SourceBoundary {
                checkpoint: checkpoint.clone(),
                durable_watermark: Some(wm.clone()),
            });
        }
        if is_outbox {
            ev.source.schema = Some(OUTBOX_SCHEMA_SENTINEL.into());
        }
        ev.schema_version = Some(fingerprint_str.clone());
        ev.schema_sequence = Some(loaded.sequence);
        shells.push(ev);
    }
    let job = RowsJob {
        decoder: loaded.decoder.clone(),
        source_id: ctx.source_id.clone(),
        table,
        images,
        shells,
    };
    let sent = emit_rows(ctx, job, label).await?;
    // Batch metrics: one counter increment per binlog event, not per row.
    if sent > 0 {
        count_source_events(ctx, tm, code, sent);
    }
    Ok(())
}

/// Emit a rows event's events: queued for the decode workers when the
/// outbox has them (counted as they are queued: a closed channel is
/// shutdown, when the count is not read), else decoded here and sent one
/// by one. Returns how many were handed on.
async fn emit_rows(
    ctx: &mut RunCtx,
    job: RowsJob,
    label: &str,
) -> SourceResult<u64> {
    if ctx.outbox.parallel() {
        let rows = job.images.rows() as u64;
        if !queue_rows(&ctx.tx, &mut ctx.outbox, job).await {
            error!(source_id=%ctx.source_id, "channel send failed (op={label})");
            return Ok(0);
        }
        return Ok(rows);
    }
    let mut sent = 0u64;
    for ev in job.fill()? {
        if emit(&ctx.tx, &mut ctx.outbox, SourceItem::event(ev)).await {
            sent += 1;
        } else {
            error!(source_id=%ctx.source_id, "channel send failed (op={label})");
        }
    }
    Ok(sent)
}

async fn handle_write_rows(
    ctx: &mut RunCtx,
    header: &EventHeader,
    wr: mysql_binlog_connector_rust::event::write_rows_event::WriteRowsEvent,
) -> SourceResult<()> {
    let images = Images::Insert {
        included: wr.included_columns,
        rows: wr.rows.into_iter().map(|r| r.column_values).collect(),
    };
    handle_rows(ctx, header, wr.table_id, Op::Create, images).await
}

async fn handle_update_rows(
    ctx: &mut RunCtx,
    header: &EventHeader,
    ur: mysql_binlog_connector_rust::event::update_rows_event::UpdateRowsEvent,
) -> SourceResult<()> {
    let images = Images::Update {
        before: ur.included_columns_before,
        after: ur.included_columns_after,
        rows: ur
            .rows
            .into_iter()
            .map(|(b, a)| (b.column_values, a.column_values))
            .collect(),
    };
    handle_rows(ctx, header, ur.table_id, Op::Update, images).await
}

async fn handle_delete_rows(
    ctx: &mut RunCtx,
    header: &EventHeader,
    dr: mysql_binlog_connector_rust::event::delete_rows_event::DeleteRowsEvent,
) -> SourceResult<()> {
    let images = Images::Delete {
        included: dr.included_columns,
        rows: dr.rows.into_iter().map(|r| r.column_values).collect(),
    };
    handle_rows(ctx, header, dr.table_id, Op::Delete, images).await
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

async fn handle_gtid(
    ctx: &mut RunCtx,
    gt: mysql_binlog_connector_rust::event::gtid_event::GtidEvent,
) -> SourceResult<()> {
    let gtid_str = gt.gtid.clone();
    debug!(source_id=%ctx.source_id, gtid=%gtid_str, "gtid");

    // A new GTID must never arrive while the previous transaction is still open:
    // that means the prior transaction was not terminated by any event we
    // recognized (Xid / COMMIT / ROLLBACK / autocommit QueryEvent). Overwriting
    // `current_gtid` here would silently drop the prior boundary and mis-frame the
    // stream. The sequence cannot be safely classified, so fail closed.
    if let Some(open) = &ctx.current_gtid {
        return Err(SourceError::Other(anyhow::anyhow!(
            "binlog framing error: GTID {gtid_str} arrived while transaction \
             {open} is still open (no terminating Xid/COMMIT/ROLLBACK or \
             autocommit statement was observed)"
        )));
    }

    // The exact per-transaction GTID (`uuid:gno`) is the immutable identity
    // coordinate - captured before it is merged into the accumulated set below.
    // Only a well-formed GTID can join the executed set.
    if GtidSet::single(&gtid_str).is_none() {
        return Err(SourceError::Other(anyhow::anyhow!(
            "binlog framing error: malformed GTID {gtid_str:?}"
        )));
    }
    // The stream anchor: this GTID event's start is the first transaction
    // after the executed set (every earlier one was received, or skipped by
    // the server as in its start set).
    ctx.txn_anchor = ctx.last_gtid.as_ref().map(|set_before| {
        super::mysql_binlog_scan::Anchor {
            server_uuid: String::new(),
            lineage: String::new(),
            file: ctx.last_file.clone(),
            offset: ctx.last_event_start,
            set_before: set_before.clone(),
            next_gtid: Some(gtid_str.clone()),
        }
    });
    ctx.current_gtid = Some(gtid_str.clone());
    // Its commit version, from the commit time on the originating server
    // (a server that writes none: the previous version + 1).
    ctx.begin_version(gt.original_commit_us.unwrap_or(0));
    ctx.in_explicit_txn = false;
    // New transaction boundary: reset the DDL message ordinal and the
    // QueryEvent and rows-event ordinals.
    ctx.message_ordinal = 0;
    ctx.query_ordinal = 0;
    ctx.rows_ordinal = 0;

    // Seeing a GTID is not completion: `last_gtid` (every resume position)
    // holds only transactions proven complete. This one joins it at its
    // commit boundary (`emit_tx_commit`); until then it is `current_gtid`.

    // The GTID event is the unambiguous start of every transaction (row, DDL,
    // or empty) - open it on the coordinator's stream.
    emit_tx_begin(ctx).await;
    Ok(())
}

fn handle_rotate(
    ctx: &mut RunCtx,
    rot: mysql_binlog_connector_rust::event::rotate_event::RotateEvent,
) {
    info!(source_id=%ctx.source_id, file=%rot.binlog_filename, pos=%rot.binlog_position, "rotate");
    ctx.last_file = rot.binlog_filename;
    ctx.last_pos = rot.binlog_position;
}

async fn handle_xid(ctx: &mut RunCtx) {
    debug!(source_id=%ctx.source_id, "xid (commit)");
    // The XID event is the InnoDB transaction commit record - emit an explicit
    // boundary marker carrying the commit-record checkpoint.
    emit_tx_commit(ctx).await;
}

/// Open the current transaction on the coordinator's stream. `tx_id` is the
/// exact per-transaction GTID - the same identity stamped on this transaction's
/// events and its closing `TxCommit`. Only emitted in GTID mode; without a GTID
/// there is no stable per-transaction identity, so events flow as standalone
/// boundaries and no markers are sent. Best-effort (a closed channel = shutdown).
async fn emit_tx_begin(ctx: &mut RunCtx) {
    if let Some(tx_id) = ctx.current_gtid.clone() {
        let _ =
            emit(&ctx.tx, &mut ctx.outbox, SourceItem::TxBegin { tx_id }).await;
    }
}

/// Emit a `TxCommit` boundary marker closing the current transaction and clear
/// the per-transaction GTID. `tx_id` is the exact per-transaction GTID and the
/// checkpoint is the commit record's position (the accumulated GTID set for
/// resume). A no-op without a GTID, so it never emits a marker for a transaction
/// that had no `TxBegin`. Best-effort send (a closed channel means shutdown).
async fn emit_tx_commit(ctx: &mut RunCtx) {
    // Any close ends the explicit-transaction state (safe even in non-GTID mode,
    // where the early return below skips the marker).
    ctx.in_explicit_txn = false;
    // The transaction is complete: only now does it join the committed set
    // (in place: [`RunCtx::executed_through_current`] without the copy).
    if let Some(g) = &ctx.current_gtid {
        // `handle_gtid` admits only well-formed GTIDs.
        let added = ctx.last_gtid.get_or_insert_default().insert(g);
        debug_assert!(added, "current GTID {g:?} is well formed");
    }
    // Rows of the next transaction are evaluated at this boundary.
    let gtid = ctx.mark_transaction_boundary();
    release_table_maps(ctx);
    let Some(tx_id) = ctx.current_gtid.clone() else {
        return;
    };
    // Watermark and checkpoint describe the SAME commit boundary; while an
    // online snapshot copies, it is a position of that copy.
    let durable_watermark = match (
        build_cdc_watermark_at(ctx, gtid.as_deref()),
        &ctx.chunked,
        &ctx.last_gtid,
    ) {
        (Some(_), Some(d), Some(set)) => d.watermark(set, false),
        (w, _, _) => w,
    };
    let checkpoint = ctx.boundary_checkpoint(gtid.as_deref());
    let boundary = deltaforge_core::SourceBoundary {
        checkpoint,
        durable_watermark,
    };
    let _ = emit(
        &ctx.tx,
        &mut ctx.outbox,
        SourceItem::TxCommit { tx_id, boundary },
    )
    .await;
    // Transaction closed - the next transaction opens with its own GTID event.
    ctx.current_gtid = None;
}

/// A standalone CDC row (non-GTID mode: no enclosing transaction, hence no
/// `TxCommit`) carries its own durable boundary. Returns the binlog file/pos
/// watermark to pair atomically with the row's checkpoint, or `None` in GTID
/// mode (the watermark flows via the commit marker) or when lineage is
/// unavailable (durable mode fails closed at the sink; never synthesized).
fn standalone_row_watermark(
    ctx: &RunCtx,
    transaction: &Option<Transaction>,
) -> Option<std::sync::Arc<[u8]>> {
    if transaction.is_some() {
        return None;
    }
    build_cdc_watermark(ctx)
}

/// Build the source-aware CDC watermark for the current commit boundary from the
/// frozen startup lineage. GTID mode uses the accumulated executed set (the same
/// set the checkpoint records); non-GTID uses the commit-record binlog file +
/// position. `None` if lineage is unavailable - durable mode fails closed at the
/// sink; we never synthesize a lineage.
fn build_cdc_watermark(ctx: &RunCtx) -> Option<std::sync::Arc<[u8]>> {
    build_cdc_watermark_at(ctx, ctx.gtid_text().as_deref())
}

/// [`build_cdc_watermark`] with the executed set's text already written
/// (`gtid`, [`RunCtx::gtid_text`]).
fn build_cdc_watermark_at(
    ctx: &RunCtx,
    gtid: Option<&str>,
) -> Option<std::sync::Arc<[u8]>> {
    use crate::durable_checkpoint::DurableWatermark;
    use crate::snapshot_generation::PersistedLineage;
    let lineage = ctx.durable_lineage.as_ref()?;
    let wm = match lineage {
        PersistedLineage::MysqlGtid { .. } => {
            return Some(std::sync::Arc::from(
                ctx.gtid_watermarks.bytes(lineage, gtid?),
            ));
        }
        PersistedLineage::MysqlServer { .. } => {
            DurableWatermark::mysql_binlog_commit(
                lineage.clone(),
                &ctx.last_file,
                ctx.last_pos,
            )?
        }
        // Not a MySQL lineage - should never happen for this source.
        PersistedLineage::Postgres { .. }
        | PersistedLineage::Mariadb { .. }
        | PersistedLineage::Mongodb { .. } => {
            return None;
        }
    };
    Some(std::sync::Arc::from(wm.to_bytes()))
}

#[instrument(skip_all)]
/// Source lineage for DDL identity: prefer the exact GTID source UUID; fall
/// back to server-id + current binlog file when GTIDs are unavailable.
fn ddl_source_lineage(ctx: &RunCtx) -> deltaforge_core::SourceLineage<'_> {
    if let Some(gtid) = &ctx.current_gtid {
        if let Some(sid) = gtid.split(':').next() {
            if let Some(uuid) = super::mysql_event_id::parse_uuid16(sid) {
                return deltaforge_core::SourceLineage::MysqlGtid {
                    source_uuid: uuid,
                };
            }
        }
    }
    deltaforge_core::SourceLineage::MysqlServer {
        server_id: ctx.server_id as u32,
        file: &ctx.last_file,
    }
}

/// Whether `b` can be part of a bareword (keyword/identifier) token.
fn is_word_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'$'
}

/// Advance past a quoted run beginning at `start` (the opening quote `q`). Handles
/// doubled-quote escaping for all quote kinds and backslash escaping for string /
/// double-quote literals (not backticks). An unterminated quote consumes to the end,
/// so no keyword-like text inside a literal can leak out as a bareword token.
fn skip_quoted(bytes: &[u8], start: usize, q: u8) -> usize {
    let n = bytes.len();
    let mut i = start + 1;
    while i < n {
        let c = bytes[i];
        if c == b'\\' && q != b'`' {
            i += 2;
            continue;
        }
        if c == q {
            if i + 1 < n && bytes[i + 1] == q {
                i += 2; // doubled-quote escape
                continue;
            }
            return i + 1;
        }
        i += 1;
    }
    n
}

/// Tokenize `sql` into its bareword (keyword/identifier) tokens, uppercased, in
/// order. Skips whitespace and SQL comments (`/* ... */`, `-- ...`, `# ...`) and
/// never emits text inside string literals or quoted identifiers (`'..'`, `".."`,
/// `` `..` ``), so keyword-like text there is not mistaken for a keyword. `limit`
/// caps how many barewords are collected (the classifier needs only a few, but a
/// GRANT must be scanned for `IDENTIFIED`).
fn bareword_tokens(sql: &str, limit: usize) -> Vec<String> {
    let bytes = sql.as_bytes();
    let n = bytes.len();
    let mut i = 0;
    let mut words = Vec::new();
    while i < n && words.len() < limit {
        let c = bytes[i];
        match c {
            b' ' | b'\t' | b'\r' | b'\n' | 0x0b | 0x0c => i += 1,
            b'/' if i + 1 < n && bytes[i + 1] == b'*' => {
                i += 2;
                while i + 1 < n && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                    i += 1;
                }
                i = i.saturating_add(2).min(n);
            }
            b'-' if i + 1 < n && bytes[i + 1] == b'-' => {
                i += 2;
                while i < n && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'#' => {
                i += 1;
                while i < n && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'\'' | b'"' | b'`' => i = skip_quoted(bytes, i, c),
            _ if is_word_byte(c) => {
                let start = i;
                while i < n && is_word_byte(bytes[i]) {
                    i += 1;
                }
                words.push(
                    std::str::from_utf8(&bytes[start..i])
                        .unwrap_or("")
                        .to_ascii_uppercase(),
                );
            }
            _ => i += 1, // punctuation
        }
    }
    words
}

/// Classify a credential-bearing account statement whose raw SQL must never be
/// logged or emitted: it can carry a plaintext password, an authentication token,
/// or a password hash/verifier (e.g. `ALTER USER ... IDENTIFIED ... AS '$A$...'`).
/// Returns a fixed, non-sensitive operation label, or `None` for ordinary DDL.
///
/// Uses a comment- and quote-aware tokenizer, so forms with repeated whitespace,
/// newlines, or interleaved comments between keywords
/// (`ALTER /* x */ USER ...`) are classified correctly, while keyword-like text in
/// string literals or quoted identifiers is ignored. `CREATE USER` / `ALTER USER`
/// are always redacted (account statements, conservatively redacted even without a
/// visible credential); a `GRANT` is redacted when an `IDENTIFIED` keyword appears
/// outside any literal.
///
/// Credential DDL is intentionally **redacted rather than relayed faithfully**:
/// downstream sinks, journals, replay, and the DLQ would otherwise persist the
/// secret. Callers emit only the operation label plus non-sensitive context (the
/// database), never the statement text.
fn credential_ddl_operation(
    sql: &str,
    server_version: Option<u32>,
) -> Option<&'static str> {
    use super::mysql_ddl_attribution::{
        executable_words, words_including_comments,
    };
    // The statement as the server executed it (an applicable executable
    // comment is part of it) and its plain barewords; when it cannot be
    // lexed with certainty, also every word including comment contents. A
    // credential in any of them is redacted.
    let executed = executable_words(sql, server_version);
    let uncertain = executed.is_none().then(|| {
        words_including_comments(sql)
            .into_iter()
            .filter(|w| !w.chars().all(|c| c.is_ascii_digit()))
            .collect()
    });
    [executed, Some(bareword_tokens(sql, 4096)), uncertain]
        .into_iter()
        .flatten()
        .find_map(|words| credential_operation(&words))
}

/// The credential operation `words` (a statement's barewords, uppercase)
/// begin with: CREATE/ALTER USER and SET PASSWORD by their first two words;
/// a GRANT with an `IDENTIFIED` keyword anywhere.
fn credential_operation(words: &[String]) -> Option<&'static str> {
    match (
        words.first().map(String::as_str),
        words.get(1).map(String::as_str),
    ) {
        (Some("CREATE"), Some("USER")) => Some("CREATE USER"),
        (Some("ALTER"), Some("USER")) => Some("ALTER USER"),
        (Some("SET"), Some("PASSWORD")) => Some("SET PASSWORD"),
        (Some("GRANT"), _) => words
            .iter()
            .any(|w| w == "IDENTIFIED")
            .then_some("GRANT ... IDENTIFIED"),
        _ => None,
    }
}

/// Build and emit one DDL event with the given (already safe) `payload`, then close
/// its GTID transaction boundary. Shared by the ordinary-DDL and redacted
/// credential-DDL paths so they stay consistent; `payload` is the only difference.
async fn emit_ddl_event(
    ctx: &mut RunCtx,
    header: &EventHeader,
    schema: &str,
    payload: serde_json::Value,
) -> SourceResult<()> {
    let message_ordinal = ctx.message_ordinal;
    ctx.message_ordinal += 1;

    let source_info = SourceInfo {
        version: concat!("deltaforge-", env!("CARGO_PKG_VERSION")).to_string(),
        connector: "mysql".to_string(),
        name: ctx.pipeline.clone(),
        ts_ms: ts_sec_to_ms(header.timestamp),
        db: schema.to_string(),
        schema: None,
        table: "_ddl".to_string(),
        snapshot: None,
        position: SourcePosition::mysql(
            ctx.server_id as u32,
            ctx.executed_through_current().map(|s| s.to_string()),
            Some(ctx.last_file.clone()),
            Some(ctx.last_pos),
            None,
        )
        .with_commit_version(ctx.tx_version),
    };

    let lineage = ddl_source_lineage(ctx);
    let source_position = format!("{}:{}", ctx.last_file, ctx.last_pos);
    let ddl_id = deltaforge_core::EventId::ddl(
        &lineage,
        &source_position,
        message_ordinal,
    );

    let mut ev = Event::new_ddl(
        ddl_id,
        source_info,
        payload,
        ctx.type_mapping,
        ts_sec_to_ms(header.timestamp),
        header.event_length as usize,
    )
    .with_tenant(ctx.tenant.clone())
    .with_checkpoint(super::mysql_helpers::with_members(
        make_checkpoint_meta(
            &ctx.last_file,
            ctx.last_pos,
            // The DDL statement completes its (autocommit) transaction.
            &ctx.executed_through_current().map(|s| s.to_string()),
            checkpoint_lineage(&ctx.registry_scope),
            ctx.tx_version,
        ),
        ctx.checkpoint_memo.members(),
    ));
    ev.transaction = ctx.current_gtid.as_ref().map(|gtid| Transaction {
        id: gtid.clone(),
        total_order: None,
        data_collection_order: None,
        split: false,
    });

    if !emit(&ctx.tx, &mut ctx.outbox, SourceItem::event(ev)).await {
        error!(source_id=%ctx.source_id, "channel send failed (op=ddl)");
    }
    // DDL is auto-committed (its own transaction) → emit its boundary.
    emit_tx_commit(ctx).await;
    Ok(())
}

/// How a QueryEvent bears on its transaction. One rule for the dispatcher
/// ([`handle_query`]) and for the activation window's read-ahead, which
/// tracks transaction boundaries without dispatching.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum QueryBoundary {
    /// `BEGIN`: an explicit transaction opens.
    Opens,
    /// The statement ends its transaction: `COMMIT`/`ROLLBACK`, a DDL (as
    /// the server executed it, executable comments included) or an account
    /// statement (implicitly committed), or any statement outside an
    /// explicit transaction (its own autocommit transaction).
    Completes,
    /// A control statement inside an explicit transaction (`SAVEPOINT`,
    /// `SET`, ...): part of it, closed later.
    Continues,
}

/// The read position's place in its transaction, from the events read so
/// far: [`query_boundary`]'s explicit-transaction state and the server
/// version (from the format description event). It follows a binlog
/// stream's reads, ahead of dispatching (prefetched and read-ahead events
/// included), so it is kept with the stream's parser.
#[derive(Debug, Default)]
pub(super) struct ReadBoundary {
    explicit: bool,
    server_version: Option<u32>,
}

impl ReadBoundary {
    /// Whether `data` ends the transaction the events before it belong to:
    /// an XID, a query that completes it under [`query_boundary`] (the rule
    /// dispatching uses: inside `BEGIN`, only `COMMIT`, `ROLLBACK` or a DDL),
    /// or a whole compressed transaction. GTID events are not needed: the
    /// same boundaries end a transaction with GTIDs on or off.
    pub(super) fn ends_transaction(&mut self, data: &EventData) -> bool {
        match data {
            EventData::FormatDescription(fde) => {
                self.server_version =
                    super::mysql_ddl_attribution::parse_server_version(
                        &fde.server_version,
                    );
                false
            }
            EventData::Xid(_) | EventData::TransactionPayload(_) => {
                self.explicit = false;
                true
            }
            EventData::Query(q) => match query_boundary(
                &q.query,
                self.explicit,
                self.server_version,
            ) {
                QueryBoundary::Opens => {
                    self.explicit = true;
                    false
                }
                QueryBoundary::Completes => {
                    self.explicit = false;
                    true
                }
                QueryBoundary::Continues => false,
            },
            _ => false,
        }
    }
}

/// Bound a binlog parser's table maps to the open transaction: they are
/// released at every transaction end the parser reads ([`ReadBoundary`]).
/// The parser decodes a rows event only as it reads it, with the table maps
/// of the rows' own statement (MySQL writes them before the statement's
/// rows), so no later rows event needs a map from before such a boundary.
/// MySQL can give a table a new table id each time it reopens the table,
/// so without this the maps grow with the number of transactions.
pub(crate) fn release_table_maps_at_transaction_ends(
    parser: &mut BinlogParser,
) {
    let mut at = ReadBoundary::default();
    parser.transaction_end =
        Some(Box::new(move |data| at.ends_transaction(data)));
}

/// A parser for a stream that starts at a transaction boundary, with its
/// table maps bounded to the open transaction.
pub(crate) fn bounded_parser(checksum_length: u8) -> BinlogParser {
    let mut parser = BinlogParser::new(checksum_length);
    release_table_maps_at_transaction_ends(&mut parser);
    parser
}

pub(super) fn query_boundary(
    sql: &str,
    in_explicit_txn: bool,
    server_version: Option<u32>,
) -> QueryBoundary {
    let sql_upper = sql.to_uppercase();
    if sql_upper == "BEGIN" {
        return QueryBoundary::Opens;
    }
    if sql_upper == "COMMIT"
        || sql_upper == "ROLLBACK"
        || credential_ddl_operation(sql, server_version).is_some()
        || super::mysql_ddl_attribution::is_ddl_statement(sql, server_version)
        || !in_explicit_txn
    {
        return QueryBoundary::Completes;
    }
    QueryBoundary::Continues
}

async fn handle_query(
    ctx: &mut RunCtx,
    header: &EventHeader,
    q: mysql_binlog_connector_rust::event::query_event::QueryEvent,
) -> SourceResult<()> {
    // Every QueryEvent counts, as the binlog scanner numbers them.
    ctx.query_ordinal += 1;
    let sql_upper = q.query.to_uppercase();
    let boundary = query_boundary(
        &q.query,
        ctx.in_explicit_txn,
        ctx.binlog_server_version,
    );

    // BEGIN opens an explicit, multi-event transaction (row events + Xid, or an
    // explicit COMMIT/ROLLBACK). The transaction was already opened on the
    // coordinator by its GTID event; here we only record that we are inside an
    // explicit block so a later control statement is not mistaken for a
    // standalone autocommit transaction.
    if boundary == QueryBoundary::Opens {
        ctx.in_explicit_txn = true;
        return Ok(());
    }
    // COMMIT / ROLLBACK close the transaction. Both are commit boundaries here:
    // the binlog only contains durable changes (a mixed-engine rollback still
    // persisted its non-transactional writes), and emitting the marker cleanly
    // closes the transaction opened at BEGIN - including an empty one.
    if sql_upper == "COMMIT" || sql_upper == "ROLLBACK" {
        emit_tx_commit(ctx).await;
        return Ok(());
    }

    // The statement's attribution, computed once: activation records, schema
    // cache invalidation and the DDL event all use it.
    let classified = super::mysql_ddl_attribution::classify_statement(
        &q.query,
        Some(q.schema.as_str()).filter(|d| !d.is_empty()),
        ctx.binlog_server_version,
    );

    // A credential-bearing statement's text is never logged or emitted.
    let credential =
        credential_ddl_operation(&q.query, ctx.binlog_server_version);

    // The activation records this statement implies are durable before its
    // DDL event or its commit boundary is emitted, and never past a row a
    // decode worker could not decode.
    barrier(ctx).await?;
    record_query(ctx, &q, &classified, credential.is_none()).await?;
    if ctx.chunked.is_some() {
        let effect =
            effective_effect(&classified.effect, ctx.lower_case_table_names);
        super::mysql_online::note_statement(ctx, &effect);
    }

    // Credential-bearing account statements first: never log or emit their raw
    // SQL (it can carry a password, token, or verifier). Emit a fixed redacted DDL
    // payload with only the operation type and database. Credential rotation
    // naturally exercises these (ALTER USER / SET PASSWORD), so this must precede
    // the generic DDL handling below and is intentionally lossy.
    if let Some(op) = credential {
        info!(
            source_id=%ctx.source_id,
            db=%q.schema,
            operation=op,
            "credential DDL detected; SQL redacted"
        );
        let (db, mut payload) =
            ddl_identity(&classified, ctx.lower_case_table_names, &q.schema);
        payload.insert("operation".into(), op.into());
        payload.insert("redacted".into(), true.into());
        payload.insert(
            "note".into(),
            "credential-bearing account statement; raw SQL omitted".into(),
        );
        return emit_ddl_event(ctx, header, &db, payload.into()).await;
    }

    // Ordinary (non-credential) DDL.
    // DDL as the server executed it: an executable comment counts, and a
    // leading comment does not hide the statement.
    if super::mysql_ddl_attribution::is_ddl_statement(
        &q.query,
        ctx.binlog_server_version,
    ) {
        info!(
            source_id=%ctx.source_id,
            db=%q.schema,
            sql=%short_sql(&q.query, 80),
            "DDL detected"
        );

        // The affected tables' cached shapes were invalidated with the
        // activation records; nothing is reloaded from the live catalog here.
        let (db, mut payload) =
            ddl_identity(&classified, ctx.lower_case_table_names, &q.schema);
        payload.insert("sql".into(), q.query.clone().into());
        let _phase = crate::perf_phases::Phase::start("emit");
        emit_ddl_event(ctx, header, &db, payload.into()).await?;
        return Ok(());
    }

    // Any other QueryEvent.
    if boundary == QueryBoundary::Continues {
        // A control/ignored statement inside an explicit transaction (e.g.
        // SAVEPOINT, SET) - part of that transaction, which is closed later by its
        // Xid or COMMIT/ROLLBACK. Do not close here.
        return Ok(());
    }

    // A GTID-backed autocommit single statement outside any explicit transaction
    // (FLUSH, SET GLOBAL, GRANT/REVOKE, ANALYZE, ...). It is its own transaction
    // with no row/DDL event, implicitly committed after this QueryEvent. Emit its
    // commit boundary so the GTID is framed and checkpointed (a data-less
    // boundary) and `current_gtid` is cleared - otherwise the transaction would
    // stay open and the next GTID would fail closed.
    emit_tx_commit(ctx).await;
    Ok(())
}

/// Persist the activation records a QueryEvent implies (spec 7.5): a `ddl`
/// record for every table it may change, or a barrier when the statement
/// cannot be attributed with certainty (a database barrier only for an
/// explicit database operation, lineage-wide otherwise). Table names map to
/// registry keys per `lower_case_table_names`; under 2 (stored as written,
/// compared case-insensitively) a DDL's names cannot be mapped with
/// certainty, so it is a lineage barrier. Replay re-derives identical records
/// (`AlreadyPresent`); a conflicting record fails closed.
async fn record_query(
    ctx: &mut RunCtx,
    q: &mysql_binlog_connector_rust::event::query_event::QueryEvent,
    classified: &super::mysql_ddl_attribution::Classified,
    sql_loggable: bool,
) -> SourceResult<()> {
    use super::mysql_activation::{BarrierScope, EventIdentity, record_ddl};
    use super::mysql_ddl_attribution::{BarrierScopeOf, DdlEffect};

    let effect =
        effective_effect(&classified.effect, ctx.lower_case_table_names);
    let lctn = ctx.lower_case_table_names;
    let name = |n: &str| {
        if lctn == 1 {
            n.to_lowercase()
        } else {
            n.to_string()
        }
    };
    let (tables, barrier) = match effect {
        DdlEffect::None | DdlEffect::SameShape(_) => return Ok(()),
        DdlEffect::Tables(tables) => (tables, None),
        DdlEffect::Barrier(BarrierScopeOf::Lineage) => {
            (Vec::new(), Some(BarrierScope::Lineage))
        }
        DdlEffect::Barrier(BarrierScopeOf::Database(db)) => {
            (Vec::new(), Some(BarrierScope::Database { db: name(&db) }))
        }
    };
    let _phase = crate::perf_phases::Phase::start("ddl_records");

    // After a failover, a tracked table's first event may be this DDL: its
    // drift policy applies before any record is written.
    for t in &tables {
        let (db, table) = (name(&t.db), name(&t.table));
        if ctx.allow.matches(&db, &table) {
            super::mysql_failover_drift::check_in_stream(
                ctx,
                &db,
                &table,
                super::mysql_failover_drift::FirstEvent::Ddl,
            )
            .await?;
        }
    }
    let fail = |what: &str, e: anyhow::Error| {
        SourceError::Other(e.context(format!(
            "persist the activation {what} of a QueryEvent at {}:{}",
            ctx.last_file, ctx.last_pos
        )))
    };
    let executed = ctx.executed_through_current().map(|s| s.to_string());
    let position = crate::durable_checkpoint::mysql_checkpoint_position(
        &ctx.last_file,
        ctx.last_pos,
        executed.as_deref(),
    )
    .ok_or_else(|| {
        fail(
            "record",
            anyhow::anyhow!(
                "unparseable stream position {}:{} {:?}",
                ctx.last_file,
                ctx.last_pos,
                executed
            ),
        )
    })?;
    let event = match &ctx.current_gtid {
        Some(gtid) => EventIdentity::Gtid {
            gtid: gtid.clone(),
            ordinal: ctx.query_ordinal,
        },
        None => EventIdentity::FilePos {
            file: ctx.last_file.clone(),
            end_pos: ctx.last_pos,
            ordinal: 0,
        },
    };
    let scope = ctx.registry_scope.current()?;
    let backend = ctx.registry_backend.clone();
    let registry = ctx.schema.registry();
    // Tracked tables get a forward proof of their post-DDL shape (a DROP
    // gets none: a later CREATE is its own DDL).
    let prove_after = !super::mysql_ddl_attribution::is_drop_table(
        &q.query,
        ctx.binlog_server_version,
    );
    // C3 (`docs/design/mysql-ddl-proof-transactions.md`): with the store
    // gate's witness, a proven table's cached timeline may take its new
    // records instead of reloading; its snapshot is taken before its `ddl`
    // record.
    let install = storage::adapters::store_gate::server_holds(&backend);
    let mut pending = Vec::new();
    let mut invalidated = Vec::new();
    for t in &tables {
        let (db, table) = (name(&t.db), name(&t.table));
        let key = scope.key(&db, &table);
        let proves = prove_after && ctx.allow.matches(&db, &table);
        let cached = if install && proves {
            ctx.selection.timeline(&key.backend_key())
        } else {
            None
        };
        let recorded = {
            let _phase = crate::perf_phases::Phase::start("pending_record");
            record_ddl(&backend, registry, &key, &event, position.clone()).await
        };
        let (ddl_id, stored) = recorded.map_err(|e| fail("ddl record", e))?;
        invalidated.push(key.clone());
        if proves {
            let snapshot = cached
                .filter(|_| stored.status == storage::AppendStatus::Inserted)
                .map(|timeline| super::mysql_forward_proof::Snapshot {
                    timeline,
                    ddl_seq: stored.seq,
                });
            pending.push(super::mysql_forward_proof::Pending {
                db,
                table,
                ddl_id,
                snapshot,
            });
        }
    }
    let cache_barrier = barrier.clone();
    if let Some(barrier) = barrier {
        let sql = if sql_loggable {
            short_sql(&q.query, 80)
        } else {
            "<credential statement redacted>".into()
        };
        info!(
            source_id = %ctx.source_id,
            scope = ?barrier,
            sql = %sql,
            "statement not attributable to tables: activation barrier"
        );
        let key = scope.key("", "");
        super::mysql_selection::append_barrier(
            &backend,
            registry,
            &mut ctx.selection,
            &key,
            barrier,
            &event,
            position,
        )
        .await
        .map_err(|e| fail("barrier", e))?;
    }
    // Paused at the DDL: prove before its event is emitted and before any
    // later event is read.
    let fresh = super::mysql_forward_proof::prove(ctx, pending).await?;
    // Selections and validated timelines read before these records are
    // stale (a barrier's were invalidated with its append), except a proven
    // table's timeline found current, installed with its new records while
    // its cache still holds the snapshot (C3). No await between the proof's
    // check and the install: the source's own task is the only writer here.
    #[cfg(test)]
    super::mysql_forward_proof::hooks::before_install(ctx);
    let mut installed = std::collections::HashSet::new();
    for f in fresh {
        #[cfg(test)]
        let probe = (f.key.backend_key(), f.snapshot.bytes, f.timeline.clone());
        if ctx.selection.install_if_current(
            &f.key,
            &f.snapshot,
            std::sync::Arc::new(f.timeline),
        ) {
            #[cfg(test)]
            super::mysql_forward_proof::hooks::INSTALLED
                .lock()
                .unwrap()
                .push(probe);
            installed.insert(f.key.backend_key());
        }
    }
    for key in &invalidated {
        if !installed.contains(&key.backend_key()) {
            ctx.selection.invalidate(key);
        }
    }
    // The loader's cached shapes of what the statement may change are stale:
    // forgotten, never reloaded here (a new version enters the registry only
    // through a positional proof). Only tracked tables are touched; dropped
    // and renamed-away tables are simply forgotten.
    match cache_barrier {
        Some(BarrierScope::Lineage) => ctx.schema.clear_cache().await,
        Some(BarrierScope::Database { db }) => {
            ctx.schema.invalidate_db(&db).await
        }
        None => {
            for t in &tables {
                let (db, table) = (name(&t.db), name(&t.table));
                if ctx.allow.matches(&db, &table) {
                    ctx.schema.invalidate_table(&db, &table).await;
                }
            }
        }
    }
    Ok(())
}

/// `effect` as the source applies it: under `lower_case_table_names = 2`
/// (stored as written, compared case-insensitively) names cannot be mapped
/// to registry keys with certainty, so table and database attributions are
/// lineage barriers.
fn effective_effect(
    effect: &super::mysql_ddl_attribution::DdlEffect,
    lower_case_table_names: u8,
) -> super::mysql_ddl_attribution::DdlEffect {
    use super::mysql_ddl_attribution::{BarrierScopeOf, DdlEffect};
    match effect {
        DdlEffect::Tables(_)
        | DdlEffect::Barrier(BarrierScopeOf::Database(_))
            if lower_case_table_names == 2 =>
        {
            DdlEffect::Barrier(BarrierScopeOf::Lineage)
        }
        other => other.clone(),
    }
}

/// The DDL event payload format (`ddl_format`).
pub(crate) const DDL_FORMAT: u64 = 2;

/// A DDL event's identity: `source.db` and the payload fields every DDL
/// event carries (format 2).
///
/// - `scope`: `tables`, `same_shape`, `database`, `lineage` or `none`, as
///   the source applies the statement.
/// - `objects`: `{kind, database, name}` in statement order (a rename:
///   source then target), empty when unattributed.
/// - `database` / `source.db`: the one database every object belongs to;
///   `null` / `""` when the objects span databases or there are none.
/// - `session_database`: the statement's connection context (`null` when
///   none); never used for attribution.
pub(crate) fn ddl_identity(
    classified: &super::mysql_ddl_attribution::Classified,
    lower_case_table_names: u8,
    session_db: &str,
) -> (String, serde_json::Map<String, serde_json::Value>) {
    use super::mysql_ddl_attribution::{BarrierScopeOf, DdlEffect};
    let scope =
        match effective_effect(&classified.effect, lower_case_table_names) {
            DdlEffect::Tables(_) => "tables",
            DdlEffect::SameShape(_) => "same_shape",
            DdlEffect::Barrier(BarrierScopeOf::Database(_)) => "database",
            DdlEffect::Barrier(BarrierScopeOf::Lineage) => "lineage",
            DdlEffect::None => "none",
        };
    let objects: Vec<serde_json::Value> = classified
        .objects
        .iter()
        .map(|o| {
            serde_json::json!({
                "kind": o.kind.as_str(),
                "database": o.db,
                "name": o.name,
            })
        })
        .collect();
    let database = match classified.objects.split_first() {
        Some((first, rest)) if rest.iter().all(|o| o.db == first.db) => {
            Some(first.db.clone())
        }
        _ => None,
    };
    let mut payload = serde_json::Map::new();
    payload.insert("ddl_format".into(), DDL_FORMAT.into());
    payload.insert("scope".into(), scope.into());
    payload.insert("objects".into(), objects.into());
    payload.insert("database".into(), database.clone().into());
    payload.insert(
        "session_database".into(),
        Some(session_db).filter(|d| !d.is_empty()).into(),
    );
    (database.unwrap_or_default(), payload)
}

/// `deltaforge_source_events_total` labels for `tm`'s table (table labels
/// only when the pipeline enables per-table detail).
/// `deltaforge_source_events_total` += `n` for `op` rows of `tm`'s table
/// (`db.table` under the per-table label policy).
fn count_source_events(
    ctx: &mut RunCtx,
    tm: &TableMapEvent,
    op: &'static str,
    n: u64,
) {
    ctx.event_counters
        .add_qualified(&tm.database_name, &tm.table_name, op, n);
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::failover::reconciler::SchemaReconciler;
    use crate::mysql::mysql_schema_loader::MySqlSchemaLoader;
    use crate::{failover::identity::IdentityStore, mysql::MySqlCheckpoint};
    use common::AllowList;
    use mysql_binlog_connector_rust::column::column_value::ColumnValue;
    use mysql_binlog_connector_rust::event::delete_rows_event::DeleteRowsEvent;
    use mysql_binlog_connector_rust::event::gtid_event::GtidEvent;
    use mysql_binlog_connector_rust::event::query_event::QueryEvent;
    use mysql_binlog_connector_rust::event::rotate_event::RotateEvent;
    use mysql_binlog_connector_rust::event::row_event::RowEvent;
    use mysql_binlog_connector_rust::event::table_map_event::TableMapEvent;
    use mysql_binlog_connector_rust::event::update_rows_event::UpdateRowsEvent;
    use mysql_binlog_connector_rust::event::write_rows_event::WriteRowsEvent;
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;
    use std::time::Duration;
    use tokio::sync::{Notify, mpsc};

    /// A row image as its path view (integers exact numbers).
    fn view(row: &deltaforge_core::CanonicalRow) -> serde_json::Value {
        serde_json::Value::Object(deltaforge_core::canonical::view::row_view(
            row,
            deltaforge_core::TypeMapping::V2,
        ))
    }
    use tokio_util::sync::CancellationToken;

    const TABLE_ID: u64 = 42;

    /// The next event, or `None` when the channel closes or none arrives
    /// within 10 s (a missing event fails its test instead of hanging it).
    async fn recv_event(rx: &mut mpsc::Receiver<SourceItem>) -> Option<Event> {
        tokio::time::timeout(Duration::from_secs(10), async {
            while let Some(item) = rx.recv().await {
                if let SourceItem::Event(ev) = item {
                    return Some(*ev);
                }
            }
            None
        })
        .await
        .ok()
        .flatten()
    }

    pub(crate) fn make_runctx(
        tx: impl Into<deltaforge_core::SourceTx>,
    ) -> RunCtx {
        // A static test schema: `id BIGINT`, `sku VARCHAR(255)` (utf8mb4).
        let mut sku = crate::mysql::MySqlColumn::new(
            "sku",
            "varchar(255)",
            "varchar",
            true,
            2,
        );
        sku.collation_id = Some(255);
        let schema = MySqlSchemaLoader::from_static_schemas(HashMap::from([(
            ("shop".to_string(), "orders".to_string()),
            crate::mysql::MySqlTableSchema::new(vec![
                crate::mysql::MySqlColumn::new(
                    "id", "bigint", "bigint", true, 1,
                ),
                sku,
            ]),
        )]));

        let mut table_map = HashMap::new();
        table_map.insert(
            TABLE_ID,
            Arc::new(TableMapEvent {
                table_id: TABLE_ID,
                database_name: "shop".to_string(),
                table_name: "orders".to_string(),
                // Matches the static schema: a BIGINT and a VARCHAR.
                column_types: vec![
                    mysql_binlog_connector_rust::column::column_type::ColumnType::LongLong
                        as u8,
                    mysql_binlog_connector_rust::column::column_type::ColumnType::VarChar
                        as u8,
                ],
                column_metas: vec![0, 255],
                null_bits: vec![true, true],
                table_metadata: None,
            }),
        );

        RunCtx {
            signals: None,
            source_id: "unit-test".to_string(),
            pipeline: "test-pipeline".to_string(),
            event_counters: crate::event_counters::EventCounters::new(
                "test-pipeline",
                "unit-test",
                Arc::new(
                    deltaforge_core::table_metrics::TableMetrics::disabled(
                        "test-pipeline",
                    ),
                ),
            ),
            tenant: "test-tenant".to_string(),
            dsn: "mysql://fake".to_string().into(),
            capture: crate::mysql::mysql_binlog_scan::CaptureCtx::detached(
                "mysql://fake",
            ),
            host: "localhost".to_string(),
            default_db: "test".to_string(),
            server_id: 1,
            tx: tx.into(),
            chkpt: Arc::new(checkpoints::MemCheckpointStore::new().unwrap()),
            cancel: CancellationToken::new(),
            paused: Arc::new(AtomicBool::new(false)),
            pause_notify: Arc::new(Notify::new()),
            schema,
            allow: AllowList::new(&["shop.orders".to_string()]),
            retry: common::RetryPolicy::default(),
            inactivity: Duration::from_secs(60),
            type_mapping: deltaforge_core::TypeMapping::V2,
            table_map,
            parser_table_maps_installed: 0,
            meters: SourceMeters::new("test-pipeline", "unit-test"),
            outbox: Outbox::new(),
            last_file: "mysql-bin.000001".to_string(),
            last_pos: 1234,
            last_gtid: Some(
                GtidSet::parse("3e11fa47-71ca-11e1-9e33-c80aa9429562:1-4")
                    .unwrap(),
            ),
            // A row event only occurs inside a GTID transaction; the per-tx
            // GTID (a real `uuid:gno`) is the identity stamped on events, the
            // TxBegin, and the TxCommit alike.
            current_gtid: Some(
                "3e11fa47-71ca-11e1-9e33-c80aa9429562:5".to_string(),
            ),
            version_clock: Default::default(),
            version_before_tx: None,
            tx_version: None,
            in_explicit_txn: true,
            binlog_server_version: None,
            message_ordinal: 0,
            query_ordinal: 0,
            rows_ordinal: 0,
            lower_case_table_names: 0,
            txn_eval: None,
            txn_eval_cp: None,
            checkpoint_memo: Default::default(),
            gtid_watermarks: Default::default(),
            table_keys: Default::default(),
            txn_anchor: None,
            last_event_start: 0,
            lookahead: Default::default(),
            prefetched: Default::default(),
            next_held_seq: 1,
            last_seq: 0,
            pending: std::collections::VecDeque::new(),
            next_window_id: 1,
            window_seq: 0,
            release_watch: Default::default(),
            prefetch_error: None,
            last_received: std::time::Instant::now(),
            prepared: Default::default(),
            behind_capture: Default::default(),
            proofs: Default::default(),
            proof_scanner: Default::default(),
            selection: Default::default(),
            failover: None,
            drift_checked: Default::default(),
            drift_resolver: crate::incident_drafts::DriftResolver::new(
                Arc::new(storage::MemoryStorageBackend::new()),
                "test",
                "test",
            ),
            incidents: storage::adapters::incidents::IncidentStore::new(
                Arc::new(storage::MemoryStorageBackend::new()),
                "test-pipeline",
            ),
            checkpoint_gtid: Some("GTID-UNIT".to_string()),
            checkpoint_file: "mysql-bin.000001".to_string(),
            outbox_tables: AllowList::default(),
            identity_store: IdentityStore::new(Arc::new(
                storage::MemoryStorageBackend::new(),
            )),
            reconciler: SchemaReconciler::new(
                storage::DurableSchemaRegistry::for_testing(),
                Arc::new(storage::MemoryStorageBackend::new()),
            ),
            registry_scope: crate::registry_scope::SharedRegistryScope::default(
            ),
            registry_backend: Arc::new(storage::MemoryStorageBackend::new()),
            on_schema_drift: deltaforge_config::OnSchemaDrift::Adapt,
            durable_lineage: None,
            chunked: None,
        }
    }

    /// An unreachable server is retried while the resume position cannot be
    /// verified: an open auto-retry incident. When the (injected) window ends
    /// the source stops on the same incident, now operator action.
    #[tokio::test]
    async fn an_exhausted_gtid_check_turns_the_same_incident_into_operator_action()
     {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = l.local_addr().unwrap().port();
        drop(l);
        let (tx, _rx) = mpsc::channel(1);
        let mut ctx = make_runctx(tx);
        ctx.dsn =
            format!("mysql://u:p@127.0.0.1:{port}/d?ssl-mode=DISABLED").into();
        let incidents = ctx.incidents.clone();
        let task = tokio::spawn(async move {
            crate::mysql::verify_gtid_position(
                &ctx,
                "3e11fa47-71ca-11e1-9e33-c80aa9429562",
                Duration::from_secs(3),
            )
            .await
        });
        let retrying = loop {
            if let Some(rec) = incidents.list().await.unwrap().pop() {
                break rec;
            }
            assert!(!task.is_finished(), "recorded while it retries");
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        assert_eq!(retrying.retryability.as_str(), "auto_retry");

        let err = task.await.unwrap().unwrap_err();
        let draft = err.draft().expect("an incident");
        assert_eq!(draft.retryability.as_str(), "operator_action");
        let stopped = storage::adapters::incidents::bind_epoch(
            draft.clone(),
            incidents.recovery_epoch().await.unwrap(),
        );
        assert_eq!(stopped.incident_id("test-pipeline"), retrying.incident_id);
        incidents.raise(&stopped, 1).await.unwrap();
        let all = incidents.list().await.unwrap();
        assert_eq!(all.len(), 1);
        assert_eq!(all[0].retryability.as_str(), "operator_action");
    }

    /// Cancellation while the GTID check retries stops promptly and
    /// withdraws the auto-retry incident (`operation_cancelled`): an
    /// intentional stop leaves nothing blocking.
    #[tokio::test]
    async fn cancellation_during_the_gtid_retry_withdraws_its_incident() {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = l.local_addr().unwrap().port();
        drop(l);
        let (tx, _rx) = mpsc::channel(1);
        let mut ctx = make_runctx(tx);
        ctx.dsn =
            format!("mysql://u:p@127.0.0.1:{port}/d?ssl-mode=DISABLED").into();
        let (incidents, cancel) = (ctx.incidents.clone(), ctx.cancel.clone());
        let task = tokio::spawn(async move {
            crate::mysql::verify_gtid_position(
                &ctx,
                "3e11fa47-71ca-11e1-9e33-c80aa9429562",
                Duration::from_secs(120),
            )
            .await
        });
        while incidents.list().await.unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        cancel.cancel();
        let r = tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .expect("prompt")
            .unwrap();
        assert!(matches!(r, Err(SourceError::Cancelled)), "{r:?}");
        crate::incident_drafts::test_util::assert_cancelled_withdrawn(
            &incidents,
        )
        .await;
    }

    fn make_header() -> EventHeader {
        EventHeader {
            timestamp: 1_700_000_000,
            event_type: 0,
            server_id: 1,
            event_length: 100,
            next_event_position: 1234,
            event_flags: 0,
        }
    }

    #[tokio::test]
    async fn rows_with_an_incompatible_table_map_fail_closed_without_emitting()
    {
        let (tx, mut rx) = mpsc::channel::<SourceItem>(8);
        let mut ctx = make_runctx(tx);
        // The binlog recorded three columns (a row written before a column was
        // dropped); the schema used for decoding has two. The reload of the live
        // schema cannot fix it, so the rows must be refused.
        Arc::make_mut(ctx.table_map.get_mut(&TABLE_ID).unwrap()).column_types.push(
            mysql_binlog_connector_rust::column::column_type::ColumnType::VarChar
                as u8,
        );
        Arc::make_mut(ctx.table_map.get_mut(&TABLE_ID).unwrap())
            .column_metas
            .push(255);

        let ev = WriteRowsEvent {
            table_id: TABLE_ID,
            included_columns: vec![true, true, true],
            rows: vec![RowEvent {
                column_values: vec![
                    ColumnValue::LongLong(1),
                    ColumnValue::String(b"A1".to_vec()),
                    ColumnValue::String(b"B1".to_vec()),
                ],
            }],
        };

        let result = handle_write_rows(&mut ctx, &make_header(), ev).await;
        assert!(result.is_err(), "mismatched rows must fail closed");
        assert!(
            rx.try_recv().is_err(),
            "no event may be emitted for rows that cannot be decoded safely"
        );
    }

    #[tokio::test]
    async fn handle_write_rows_emits_create_event() {
        let (tx, mut rx) = mpsc::channel::<SourceItem>(8);
        let mut ctx = make_runctx(tx);

        let row = RowEvent {
            column_values: vec![
                ColumnValue::LongLong(1),
                ColumnValue::String(b"sku-1".to_vec()),
            ],
        };

        let ev = WriteRowsEvent {
            table_id: TABLE_ID,
            included_columns: vec![true, true],
            rows: vec![row],
        };

        prove_orders(&mut ctx).await;

        handle_write_rows(&mut ctx, &make_header(), ev)
            .await
            .expect("write rows should succeed");

        let produced = recv_event(&mut rx).await.expect("expected one event");
        assert_eq!(produced.op, Op::Create);
        assert!(produced.before.is_none(), "insert must not have `before`");
        let after = view(&produced.after.expect("insert must have `after`"));
        assert_eq!(after["id"], 1);
        assert_eq!(after["sku"], "sku-1");

        // Verify new structure
        assert_eq!(produced.source.connector, "mysql");
        assert_eq!(produced.source.db, "shop");
        assert_eq!(produced.source.table, "orders");
        assert_eq!(produced.tenant_id, Some("test-tenant".to_string()));
        assert!(produced.transaction.is_some());
        assert_eq!(
            produced.transaction.as_ref().unwrap().id,
            "3e11fa47-71ca-11e1-9e33-c80aa9429562:5"
        );
    }

    /// Each row arrives sized by its decoded memory: the batch and
    /// transaction byte caps count what the pipeline holds.
    #[tokio::test]
    async fn rows_arrive_with_their_memory_size() {
        let (tx, mut rx) = mpsc::channel::<SourceItem>(8);
        let mut ctx = make_runctx(tx);
        let rows = (1..=3)
            .map(|i| RowEvent {
                column_values: vec![
                    ColumnValue::LongLong(i),
                    ColumnValue::String(format!("sku-{i}").into_bytes()),
                ],
            })
            .collect();
        let ev = WriteRowsEvent {
            table_id: TABLE_ID,
            included_columns: vec![true, true],
            rows,
        };
        prove_orders(&mut ctx).await;

        handle_write_rows(&mut ctx, &make_header(), ev)
            .await
            .expect("write rows should succeed");

        for _ in 0..3 {
            let ev = recv_event(&mut rx).await.expect("row");
            assert_eq!(ev.size_bytes, ev.memory_size());
            assert!(ev.size_bytes > std::mem::size_of::<Event>());
        }
    }

    #[tokio::test]
    async fn handle_update_rows_emits_update_with_before_and_after() {
        let (tx, mut rx) = mpsc::channel::<SourceItem>(8);
        let mut ctx = make_runctx(tx);

        let before_row = RowEvent {
            column_values: vec![
                ColumnValue::LongLong(1),
                ColumnValue::String(b"sku-1".to_vec()),
            ],
        };
        let after_row = RowEvent {
            column_values: vec![
                ColumnValue::LongLong(1),
                ColumnValue::String(b"sku-1-changed".to_vec()),
            ],
        };

        let ev = UpdateRowsEvent {
            table_id: TABLE_ID,
            included_columns_before: vec![true, true],
            included_columns_after: vec![true, true],
            rows: vec![(before_row, after_row)],
        };

        prove_orders(&mut ctx).await;

        handle_update_rows(&mut ctx, &make_header(), ev)
            .await
            .expect("update rows should succeed");

        let produced = recv_event(&mut rx).await.expect("expected one event");
        assert_eq!(produced.op, Op::Update);

        let before = view(&produced.before.expect("update must have `before`"));
        let after = view(&produced.after.expect("update must have `after`"));

        assert_eq!(before["id"], 1);
        assert_eq!(before["sku"], "sku-1");
        assert_eq!(after["id"], 1);
        assert_eq!(after["sku"], "sku-1-changed");

        // Verify new structure
        assert_eq!(produced.source.table, "orders");
        assert!(produced.transaction.is_some());
    }

    #[tokio::test]
    async fn handle_delete_rows_emits_delete_with_before_only() {
        let (tx, mut rx) = mpsc::channel::<SourceItem>(8);
        let mut ctx = make_runctx(tx);

        let row = RowEvent {
            column_values: vec![
                ColumnValue::LongLong(1),
                ColumnValue::String(b"sku-1".to_vec()),
            ],
        };

        let ev = DeleteRowsEvent {
            table_id: TABLE_ID,
            included_columns: vec![true, true],
            rows: vec![row],
        };

        prove_orders(&mut ctx).await;

        handle_delete_rows(&mut ctx, &make_header(), ev)
            .await
            .expect("delete rows should succeed");

        let produced = recv_event(&mut rx).await.expect("expected one event");
        assert_eq!(produced.op, Op::Delete);
        assert!(produced.after.is_none(), "delete must not have `after`");
        let before = view(&produced.before.expect("delete must have `before`"));
        assert_eq!(before["id"], 1);
        assert_eq!(before["sku"], "sku-1");

        // Verify new structure
        assert_eq!(produced.source.table, "orders");
        assert!(produced.transaction.is_some());
    }

    #[tokio::test]
    async fn events_carry_checkpoint_metadata() {
        let (tx, mut rx) = mpsc::channel::<SourceItem>(8);
        let mut ctx = make_runctx(tx);

        // Set known position. `last_gtid` is the accumulated executed set (used
        // for the resume checkpoint); `current_gtid` is the exact per-transaction
        // GTID (used as the per-event identity coordinate).
        ctx.last_file = "mysql-bin.000005".to_string();
        ctx.last_pos = 12345;
        ctx.last_gtid = Some(GtidSet::parse("abc-123:1-10").unwrap());
        // A real per-transaction GTID is always a single valid `uuid:gno`.
        ctx.current_gtid =
            Some("3e11fa47-71ca-11e1-9e33-c80aa9429562:10".to_string());

        let row = RowEvent {
            column_values: vec![
                ColumnValue::LongLong(1),
                ColumnValue::String(b"test".to_vec()),
            ],
        };

        let ev = WriteRowsEvent {
            table_id: TABLE_ID,
            included_columns: vec![true, true],
            rows: vec![row],
        };

        prove_orders(&mut ctx).await;

        handle_write_rows(&mut ctx, &make_header(), ev)
            .await
            .expect("write rows should succeed");

        let produced = recv_event(&mut rx).await.expect("expected one event");
        assert!(
            produced.schema_sequence.is_some(),
            "event must have schema_sequence"
        );

        // Verify checkpoint is attached
        let cp_meta =
            produced.checkpoint().expect("event must have checkpoint");

        // Deserialize and verify
        let cp: MySqlCheckpoint = serde_json::from_slice(cp_meta.as_bytes())
            .expect("checkpoint must deserialize");

        // Checkpoint carries the accumulated executed set (for resume).
        assert_eq!(cp.file, "mysql-bin.000005");
        assert_eq!(cp.pos, 12345);
        assert_eq!(cp.gtid_set.as_deref(), Some("abc-123:1-10"));

        // The per-event source position carries the *exact* per-transaction GTID
        // (the identity coordinate) plus the row ordinal - distinct from the
        // checkpoint's accumulated set.
        assert_eq!(
            produced.source.position.file,
            Some("mysql-bin.000005".to_string())
        );
        assert_eq!(produced.source.position.pos, Some(12345));
        assert_eq!(
            produced.source.position.gtid,
            Some("3e11fa47-71ca-11e1-9e33-c80aa9429562:10".to_string()),
            "position.gtid must be the exact per-tx GTID, not the merged set"
        );
        assert_eq!(produced.source.position.row, Some(0));
    }

    /// Rows read inside a transaction carry the checkpoint of the boundary
    /// before it (a resume reads the whole transaction again), never the
    /// stream position past the rows already read; the next transaction's
    /// rows carry the boundary its predecessor's commit wrote, byte for byte.
    #[tokio::test]
    async fn rows_inside_a_transaction_carry_the_boundary_before_it() {
        let (tx, mut rx) = mpsc::channel::<SourceItem>(16);
        let mut ctx = make_runctx(tx);
        ctx.current_gtid = None;
        ctx.in_explicit_txn = false;
        ctx.last_gtid = Some(GtidSet::parse(&format!("{UUID}:1-5")).unwrap());
        ctx.last_file = "mysql-bin.000004".into();
        ctx.last_pos = 1000;
        prove_orders(&mut ctx).await;
        // A commit releases its table maps: each transaction maps its table.
        let map = (*ctx.table_map[&TABLE_ID]).clone();
        let rows = |id: i64| WriteRowsEvent {
            table_id: TABLE_ID,
            included_columns: vec![true, true],
            rows: vec![RowEvent {
                column_values: vec![
                    ColumnValue::LongLong(id),
                    ColumnValue::String(b"sku".to_vec()),
                ],
            }],
        };
        let checkpoint_of = |ev: &Event| -> MySqlCheckpoint {
            serde_json::from_slice(ev.checkpoint().unwrap().as_bytes()).unwrap()
        };

        handle_gtid(
            &mut ctx,
            GtidEvent {
                flags: 0,
                gtid: format!("{UUID}:6"),
                original_commit_us: None,
            },
        )
        .await
        .unwrap();
        ctx.last_pos = 1600;
        handle_write_rows(&mut ctx, &make_header(), rows(1))
            .await
            .unwrap();
        let first = recv_event(&mut rx).await.expect("a row");
        let cp = checkpoint_of(&first);
        assert_eq!(
            (cp.file.as_str(), cp.pos, cp.gtid_set.clone()),
            ("mysql-bin.000004", 1000, Some(format!("{UUID}:1-5")))
        );

        ctx.last_pos = 1650;
        emit_tx_commit(&mut ctx).await;
        let commit = loop {
            match rx.recv().await.expect("the commit") {
                SourceItem::TxCommit { boundary, .. } => {
                    break boundary.checkpoint;
                }
                _ => continue,
            }
        };
        handle_gtid(
            &mut ctx,
            GtidEvent {
                flags: 0,
                gtid: format!("{UUID}:7"),
                original_commit_us: None,
            },
        )
        .await
        .unwrap();
        handle_table_map(&mut ctx, Arc::new(map)).await.unwrap();
        ctx.last_pos = 2200;
        handle_write_rows(&mut ctx, &make_header(), rows(2))
            .await
            .unwrap();
        let second = recv_event(&mut rx).await.expect("a row");
        assert_eq!(second.checkpoint().unwrap().as_bytes(), commit.as_bytes());
        let cp = checkpoint_of(&second);
        assert_eq!(
            (cp.file.as_str(), cp.pos, cp.gtid_set.clone()),
            ("mysql-bin.000004", 1650, Some(format!("{UUID}:1-6")))
        );
    }

    /// Each transaction's commit version is the larger of its commit time
    /// and the previous version + 1 (a clock that steps back still gives a
    /// larger one); an abandoned transaction read again gets the same
    /// version again, and the rows' checkpoint carries the version before
    /// the transaction.
    #[tokio::test]
    async fn commit_versions_grow_and_repeat_after_a_resume() {
        let (tx, mut rx) = mpsc::channel::<SourceItem>(64);
        let mut ctx = make_runctx(tx);
        ctx.current_gtid = None;
        ctx.in_explicit_txn = false;
        ctx.last_gtid = Some(GtidSet::parse(&format!("{UUID}:1-5")).unwrap());
        ctx.last_file = "mysql-bin.000004".into();
        ctx.last_pos = 1000;
        prove_orders(&mut ctx).await;
        let map = (*ctx.table_map[&TABLE_ID]).clone();
        let gtid = |n: u64, us: u64| GtidEvent {
            flags: 0,
            gtid: format!("{UUID}:{n}"),
            original_commit_us: Some(us),
        };
        let rows = WriteRowsEvent {
            table_id: TABLE_ID,
            included_columns: vec![true, true],
            rows: vec![RowEvent {
                column_values: vec![
                    ColumnValue::LongLong(1),
                    ColumnValue::String(b"sku".to_vec()),
                ],
            }],
        };
        handle_gtid(&mut ctx, gtid(6, 5_000)).await.unwrap();
        assert_eq!(ctx.tx_version, Some(5_000));
        ctx.last_pos = 1650;
        emit_tx_commit(&mut ctx).await;
        // The clock stepped back: the next version is still larger.
        handle_gtid(&mut ctx, gtid(7, 4_000)).await.unwrap();
        assert_eq!(ctx.tx_version, Some(5_001));
        handle_table_map(&mut ctx, Arc::new(map.clone()))
            .await
            .unwrap();
        handle_write_rows(&mut ctx, &make_header(), rows.clone())
            .await
            .unwrap();
        let row = recv_event(&mut rx).await.expect("the row");
        assert_eq!(row.source.position.commit_version, Some(5_001));
        let cp: MySqlCheckpoint =
            serde_json::from_slice(row.checkpoint().unwrap().as_bytes())
                .unwrap();
        assert_eq!(cp.commit_version, Some(5_000));
        // The stream is lost inside transaction 7: read again, it gets the
        // same version.
        ctx.abandon_open_transaction().await.unwrap();
        handle_gtid(&mut ctx, gtid(7, 4_000)).await.unwrap();
        assert_eq!(ctx.tx_version, Some(5_001));
    }

    #[tokio::test]
    async fn non_gtid_standalone_row_carries_atomic_binlog_boundary() {
        use crate::durable_checkpoint::{DurableWatermark, WmPos};
        use crate::snapshot_generation::PersistedLineage;

        let (tx, mut rx) = mpsc::channel::<SourceItem>(8);
        let mut ctx = make_runctx(tx);
        // Non-GTID mode: no per-transaction GTID, frozen server lineage.
        ctx.current_gtid = None;
        ctx.last_gtid = None;
        ctx.last_file = "mysql-bin.000009".to_string();
        ctx.last_pos = 6789;
        ctx.durable_lineage = Some(PersistedLineage::MysqlServer {
            server_id: 1,
            file: "mysql-bin.000009".to_string(),
        });

        let ev = WriteRowsEvent {
            table_id: TABLE_ID,
            included_columns: vec![true, true],
            rows: vec![RowEvent {
                column_values: vec![
                    ColumnValue::LongLong(1),
                    ColumnValue::String(b"sku-1".to_vec()),
                ],
            }],
        };
        prove_orders(&mut ctx).await;
        handle_write_rows(&mut ctx, &make_header(), ev)
            .await
            .expect("write rows should succeed");

        let produced = recv_event(&mut rx).await.expect("expected one event");
        // Standalone: no enclosing transaction, no TxCommit will follow.
        assert!(
            produced.transaction.is_none(),
            "non-GTID row must be standalone"
        );
        // The row carries a durable watermark atomically with its checkpoint.
        let wm_bytes = produced
            .durable_watermark()
            .expect("standalone row has watermark");
        let wm = DurableWatermark::parse(wm_bytes).expect("valid watermark");
        match wm.pos {
            WmPos::MysqlBinlog {
                file_base,
                file_index,
                pos,
            } => {
                assert_eq!(file_base, "mysql-bin");
                assert_eq!(file_index, 9);
                assert_eq!(pos, 6789, "watermark pos == checkpoint pos");
            }
            other => panic!("expected binlog watermark, got {other:?}"),
        }
        // The paired checkpoint describes the same file/pos.
        let cp: MySqlCheckpoint =
            serde_json::from_slice(produced.checkpoint().unwrap().as_bytes())
                .expect("checkpoint deserializes");
        assert_eq!(cp.file, "mysql-bin.000009");
        assert_eq!(cp.pos, 6789);
    }

    #[tokio::test]
    async fn gtid_row_has_no_standalone_watermark() {
        // In GTID mode the row is transactional; its watermark flows via the
        // TxCommit marker, so the row itself carries none.
        let (tx, mut rx) = mpsc::channel::<SourceItem>(8);
        let mut ctx = make_runctx(tx); // current_gtid = Some(..) by default

        let ev = WriteRowsEvent {
            table_id: TABLE_ID,
            included_columns: vec![true, true],
            rows: vec![RowEvent {
                column_values: vec![
                    ColumnValue::LongLong(1),
                    ColumnValue::String(b"sku-1".to_vec()),
                ],
            }],
        };
        prove_orders(&mut ctx).await;
        handle_write_rows(&mut ctx, &make_header(), ev)
            .await
            .expect("write rows should succeed");

        let produced = recv_event(&mut rx).await.expect("expected one event");
        assert!(produced.transaction.is_some(), "GTID row is transactional");
        assert!(
            produced.durable_watermark().is_none(),
            "GTID row watermark flows via TxCommit, not on the row"
        );
    }

    #[tokio::test]
    async fn events_carry_schema_metadata() {
        let (tx, mut rx) = mpsc::channel::<SourceItem>(8);
        let mut ctx = make_runctx(tx);

        ctx.last_file = "mysql-bin.000005".to_string();
        ctx.last_pos = 12345;
        ctx.last_gtid = Some(GtidSet::parse("abc-123:1-10").unwrap());

        let row = RowEvent {
            column_values: vec![
                ColumnValue::LongLong(1),
                ColumnValue::String(b"test".to_vec()),
            ],
        };

        let ev = WriteRowsEvent {
            table_id: TABLE_ID,
            included_columns: vec![true, true],
            rows: vec![row],
        };

        prove_orders(&mut ctx).await;

        handle_write_rows(&mut ctx, &make_header(), ev)
            .await
            .expect("write rows should succeed");

        let produced = recv_event(&mut rx).await.expect("expected one event");

        // Verify checkpoint
        let cp_meta =
            produced.checkpoint().expect("event must have checkpoint");
        let cp: MySqlCheckpoint = serde_json::from_slice(cp_meta.as_bytes())
            .expect("checkpoint must deserialize");
        assert_eq!(cp.file, "mysql-bin.000005");
        assert_eq!(cp.pos, 12345);
        assert_eq!(cp.gtid_set.as_deref(), Some("abc-123:1-10"));

        // Verify schema metadata
        assert!(
            produced.schema_sequence.is_some(),
            "event must have schema_sequence"
        );

        let version = produced
            .schema_version
            .expect("event must have schema_version");
        assert!(
            version.starts_with("sha256:"),
            "fingerprint should have sha256 prefix, got: {}",
            version
        );
        assert_eq!(
            version.len(),
            71,
            "fingerprint should be 71 chars (sha256: prefix + 64 hex)"
        );
    }

    #[tokio::test]
    async fn schema_metadata_consistent_across_ops() {
        let (tx, mut rx) = mpsc::channel::<SourceItem>(16);
        let mut ctx = make_runctx(tx);

        // Insert
        let write_ev = WriteRowsEvent {
            table_id: TABLE_ID,
            included_columns: vec![true, true],
            rows: vec![RowEvent {
                column_values: vec![
                    ColumnValue::LongLong(1),
                    ColumnValue::String(b"sku-1".to_vec()),
                ],
            }],
        };
        prove_orders(&mut ctx).await;
        handle_write_rows(&mut ctx, &make_header(), write_ev)
            .await
            .unwrap();

        // Update
        let update_ev = UpdateRowsEvent {
            table_id: TABLE_ID,
            included_columns_before: vec![true, true],
            included_columns_after: vec![true, true],
            rows: vec![(
                RowEvent {
                    column_values: vec![
                        ColumnValue::LongLong(1),
                        ColumnValue::String(b"sku-1".to_vec()),
                    ],
                },
                RowEvent {
                    column_values: vec![
                        ColumnValue::LongLong(1),
                        ColumnValue::String(b"sku-2".to_vec()),
                    ],
                },
            )],
        };
        handle_update_rows(&mut ctx, &make_header(), update_ev)
            .await
            .unwrap();

        // Delete
        let delete_ev = DeleteRowsEvent {
            table_id: TABLE_ID,
            included_columns: vec![true, true],
            rows: vec![RowEvent {
                column_values: vec![
                    ColumnValue::LongLong(1),
                    ColumnValue::String(b"sku-2".to_vec()),
                ],
            }],
        };
        handle_delete_rows(&mut ctx, &make_header(), delete_ev)
            .await
            .unwrap();

        // Collect all events
        let insert = recv_event(&mut rx).await.unwrap();
        let update = recv_event(&mut rx).await.unwrap();
        let delete = recv_event(&mut rx).await.unwrap();

        // All should have same schema metadata (same table, same schema)
        assert_eq!(insert.schema_version, update.schema_version);
        assert_eq!(update.schema_version, delete.schema_version);
        assert_eq!(insert.schema_sequence, update.schema_sequence);
        assert_eq!(update.schema_sequence, delete.schema_sequence);

        // All should have consistent source info
        assert_eq!(insert.source.connector, "mysql");
        assert_eq!(update.source.connector, "mysql");
        assert_eq!(delete.source.connector, "mysql");
    }

    // =========================================================================
    // QueryEvent helpers
    // =========================================================================

    /// The one transaction-boundary rule for queries.
    #[test]
    fn query_boundaries_follow_dispatch() {
        use super::{QueryBoundary as B, query_boundary};
        let v = Some(80409);
        assert_eq!(query_boundary("BEGIN", false, v), B::Opens);
        assert_eq!(query_boundary("COMMIT", true, v), B::Completes);
        assert_eq!(query_boundary("ROLLBACK", true, v), B::Completes);
        for ddl in [
            "ALTER TABLE t ADD c INT",
            "/*!50700 ALTER TABLE t ADD c INT */",
            "CREATE TABLE t (a INT)",
        ] {
            assert_eq!(query_boundary(ddl, true, v), B::Completes, "{ddl}");
        }
        assert_eq!(query_boundary("SAVEPOINT s", true, v), B::Continues);
        assert_eq!(query_boundary("SET @x = 1", true, v), B::Continues);
        assert_eq!(query_boundary("FLUSH PRIVILEGES", false, v), B::Completes);
        assert_eq!(
            query_boundary("ALTER USER 'u' IDENTIFIED BY 'x'", true, v),
            B::Completes
        );
    }

    fn query_event(sql: &str) -> QueryEvent {
        QueryEvent {
            thread_id: 1,
            exec_time: 0,
            error_code: 0,
            schema: "shop".to_string(),
            query: sql.to_string(),
        }
    }

    const UUID: &str = "3e11fa47-71ca-11e1-9e33-c80aa9429562";

    /// Establish the verified lineage scope (activation records need it) and
    /// a real accumulated GTID set for the open transaction `UUID:5`.
    async fn with_scope(ctx: &mut RunCtx) {
        crate::registry_scope::establish_scope(
            &ctx.registry_backend,
            &ctx.registry_scope,
            &ctx.tenant,
            &ctx.source_id,
            storage::adapters::LineageDescriptor::mysql(UUID).unwrap(),
        )
        .await
        .unwrap();
        ctx.last_gtid = Some(GtidSet::parse(&format!("{UUID}:1-5")).unwrap());
    }

    async fn table_records(
        ctx: &RunCtx,
        db: &str,
        table: &str,
    ) -> Vec<crate::mysql::mysql_activation::Stored> {
        let key = ctx.registry_scope.current().unwrap().key(db, table);
        crate::mysql::mysql_activation::read_table(
            &ctx.registry_backend,
            ctx.schema.registry(),
            &key,
        )
        .await
        .unwrap()
    }

    async fn barriers(
        ctx: &RunCtx,
        db: &str,
    ) -> Vec<crate::mysql::mysql_activation::Stored> {
        let key = ctx.registry_scope.current().unwrap().key(db, "t");
        crate::mysql::mysql_activation::read_barriers(
            &ctx.registry_backend,
            &key,
        )
        .await
        .unwrap()
    }

    /// A stream reload request that names no table never enumerates: it
    /// forgets the cached schemas and every cached timeline and selection.
    #[tokio::test]
    async fn an_unnamed_reload_drops_every_cached_selection() {
        let (tx, _rx) = mpsc::channel::<SourceItem>(8);
        let mut ctx = make_runctx(tx);
        ctx.registry_scope.publish_for_test(
            "acme",
            storage::adapters::LineageDescriptor::mysql(UUID).unwrap(),
        );
        let scope = ctx.registry_scope.current().unwrap();
        ctx.selection.seed_for_test(&scope.key("shop", "orders"));
        ctx.selection.seed_for_test(&scope.key("shop", "items"));
        assert_eq!(ctx.selection.len(), 2);
        super::super::apply_reload_request(&mut ctx, None, None)
            .await
            .unwrap();
        assert_eq!(ctx.selection.len(), 0);
    }

    /// Give the fixture's `shop.orders` a proven schema at the rows'
    /// evaluation position: its registered shape (two nullable VARCHAR
    /// columns, as the fixture's TableMap) and a valid baseline.
    async fn prove_orders(ctx: &mut RunCtx) {
        crate::registry_scope::establish_scope(
            &ctx.registry_backend,
            &ctx.registry_scope,
            &ctx.tenant,
            &ctx.source_id,
            storage::adapters::LineageDescriptor::mysql(UUID).unwrap(),
        )
        .await
        .unwrap();
        // The rows' evaluation position: the fixture's own position, or a
        // GTID position when the fixture's GTID text is a placeholder.
        ctx.mark_transaction_boundary();
        let comparable = ctx.txn_eval.as_ref().is_some_and(|p| {
            crate::durable_checkpoint::order_positions(p.pos(), p.pos())
                == deltaforge_core::CheckpointOrder::Equal
        });
        if !comparable {
            ctx.txn_eval = Some(std::sync::Arc::new(
                crate::durable_checkpoint::ParsedPos::new(
                    crate::durable_checkpoint::WmPos::MysqlGtid {
                        gtid_set: format!("{UUID}:1-5"),
                    },
                ),
            ));
        }
        prove_table(ctx, "orders").await;
    }

    /// Register `shop.<table>` with the fixture's shape (a nullable BIGINT
    /// `id` and a nullable utf8mb4 VARCHAR `sku`) and a valid baseline at
    /// the rows' evaluation position (scope already established).
    async fn prove_table(ctx: &mut RunCtx, table: &str) {
        use crate::mysql::mysql_activation::{
            ACTIVATION_NS, Kind, Record, append, baseline_capture_id,
            table_stream,
        };
        use crate::mysql::mysql_table_schema::{MySqlColumn, MySqlTableSchema};
        let r0 = ctx.txn_eval.as_ref().unwrap().pos().clone();
        let mut sku =
            MySqlColumn::new("sku", "varchar(255)", "varchar", true, 2);
        sku.char_octet_length = Some(255);
        sku.collation_id = Some(255); // utf8mb4_0900_ai_ci
        let schema = MySqlTableSchema::new(vec![
            MySqlColumn::new("id", "bigint", "bigint", true, 1),
            sku,
        ]);
        let key = ctx.registry_scope.current().unwrap().key("shop", table);
        // Registered under the context's scope (the fixture's loader has its
        // own).
        let hash = schema_registry::SourceSchema::fingerprint(&schema);
        let version = ctx
            .schema
            .registry()
            .register_with_checkpoint(
                &key,
                &hash,
                &serde_json::to_value(&schema).unwrap(),
                None,
            )
            .await
            .unwrap();
        let record = Record::new(
            r0.clone(),
            Kind::Baseline {
                version,
                schema_hash: hash,
                to: r0,
                scan_digest: "unit".into(),
                binds: None,
                classifier_version:
                    crate::mysql::mysql_binlog_scan::CLASSIFIER_VERSION.into(),
            },
        );
        let stream = table_stream(&key);
        let id =
            baseline_capture_id(&key.lineage_hash, &stream, &record).unwrap();
        append(
            &ctx.registry_backend,
            ctx.schema.registry(),
            &key,
            ACTIVATION_NS,
            &stream,
            &id,
            &record,
        )
        .await
        .unwrap();
    }

    #[test]
    fn source_events_are_counted_under_the_per_table_policy() {
        use deltaforge_core::table_metrics::{PerTablePolicy, TableMetrics};
        use metrics_util::debugging::{DebugValue, DebuggingRecorder};
        let (tx, _rx) = mpsc::channel::<SourceItem>(8);
        let mut ctx = make_runctx(tx);
        let tm = (*ctx.table_map[&TABLE_ID]).clone();
        let rec = DebuggingRecorder::new();
        metrics::with_local_recorder(&rec, || {
            count_source_events(&mut ctx, &tm, "c", 2);
            count_source_events(&mut ctx, &tm, "c", 3);
            ctx.event_counters = crate::event_counters::EventCounters::new(
                "test-pipeline",
                "unit-test",
                Arc::new(TableMetrics::new(
                    "test-pipeline",
                    Some(PerTablePolicy {
                        max_tables: 1,
                        lag_idle: Duration::from_secs(300),
                    }),
                )),
            );
            count_source_events(&mut ctx, &tm, "c", 4);
        });
        let mut series: Vec<(Vec<(String, String)>, u64)> = rec
            .snapshotter()
            .snapshot()
            .into_vec()
            .into_iter()
            .filter(|(k, ..)| {
                k.key().name() == "deltaforge_source_events_total"
            })
            .map(|(k, _, _, v)| {
                let mut labels: Vec<_> = k
                    .key()
                    .labels()
                    .map(|l| (l.key().to_string(), l.value().to_string()))
                    .collect();
                labels.sort();
                let DebugValue::Counter(n) = v else {
                    panic!("a counter")
                };
                (labels, n)
            })
            .collect();
        series.sort();
        let base = |extra: &[(&str, &str)]| {
            let mut l: Vec<(String, String)> = [
                ("op", "c"),
                ("pipeline", "test-pipeline"),
                ("source", "unit-test"),
            ]
            .iter()
            .chain(extra)
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
            l.sort();
            l
        };
        assert_eq!(
            series,
            [
                (base(&[]), 5),
                (
                    base(&[("table", "shop.orders"), ("table_scope", "exact")]),
                    4
                ),
            ]
        );
    }

    /// An entry evicted by the shared cache budget is rebuilt from the
    /// durable registry and activation records alone, byte-equivalent to
    /// the cached one. The fixture's DSN is unreachable, so a rebuild that
    /// needed the live catalog would fail.
    #[tokio::test]
    async fn an_evicted_selection_rebuilds_byte_equivalently() {
        use crate::mysql::mysql_selection::{Caches, select_for_rows};
        let (tx, _rx) = mpsc::channel::<SourceItem>(8);
        let mut ctx = make_runctx(tx);
        prove_orders(&mut ctx).await;
        prove_table(&mut ctx, "items").await;
        let orders = (*ctx.table_map[&TABLE_ID]).clone();
        let items = TableMapEvent {
            table_id: TABLE_ID + 1,
            table_name: "items".into(),
            ..orders.clone()
        };
        ctx.selection = Caches::default();
        let first = select_for_rows(&mut ctx, &orders).await.unwrap();
        let orders_key = ctx
            .registry_scope
            .current()
            .unwrap()
            .key(&orders.database_name, &orders.table_name);
        // Room for one table's timeline and selection (not its read-ahead
        // version).
        let one = ctx.selection.bytes()
            - ctx.selection.version_bytes_for(&orders_key);
        ctx.selection.set_limit_for_test(one);
        assert!(Arc::ptr_eq(
            &first,
            &select_for_rows(&mut ctx, &orders).await.unwrap()
        ));
        select_for_rows(&mut ctx, &items).await.unwrap();
        assert_eq!(
            ctx.selection.held_for(&orders_key),
            0,
            "orders' entries were evicted"
        );

        let rebuilt = select_for_rows(&mut ctx, &orders).await.unwrap();
        assert!(!Arc::ptr_eq(&first, &rebuilt), "rebuilt, not cached");
        let bytes = |l: &crate::mysql::mysql_schema_loader::LoadedSchema| {
            (
                serde_json::to_vec(&l.schema).unwrap(),
                l.registry_version,
                l.fingerprint.to_string(),
                l.sequence,
                l.column_names.as_ref().clone(),
            )
        };
        assert_eq!(bytes(&first), bytes(&rebuilt));
    }

    /// Nothing fits the cache: a table's rows still select their schema,
    /// each time from the durable records, byte-equivalently.
    #[tokio::test]
    async fn rows_select_their_schema_when_nothing_fits_the_cache() {
        use crate::mysql::mysql_selection::{Caches, select_for_rows};
        let (tx, _rx) = mpsc::channel::<SourceItem>(8);
        let mut ctx = make_runctx(tx);
        prove_orders(&mut ctx).await;
        let orders = (*ctx.table_map[&TABLE_ID]).clone();
        ctx.selection = Caches::default();
        ctx.selection.set_limit_for_test(1);
        let first = select_for_rows(&mut ctx, &orders).await.unwrap();
        let again = select_for_rows(&mut ctx, &orders).await.unwrap();
        assert_eq!(ctx.selection.len(), 0, "nothing cached");
        assert!(!Arc::ptr_eq(&first, &again), "read again");
        assert_eq!(
            serde_json::to_vec(&first.schema).unwrap(),
            serde_json::to_vec(&again.schema).unwrap()
        );
        assert_eq!(first.registry_version, again.registry_version);
    }

    #[tokio::test]
    async fn a_ddl_records_every_table_it_changes_before_its_event() {
        use crate::mysql::mysql_activation::{Kind, Record};
        let (tx, mut rx) = mpsc::channel::<SourceItem>(8);
        let mut ctx = make_runctx(tx);
        with_scope(&mut ctx).await;
        ctx.query_ordinal = 0;
        handle_query(
            &mut ctx,
            &make_header(),
            query_event("RENAME TABLE orders TO other.archived"),
        )
        .await
        .unwrap();
        assert!(recv_event(&mut rx).await.is_some());
        let position = crate::durable_checkpoint::mysql_checkpoint_position(
            &ctx.last_file,
            ctx.last_pos,
            ctx.gtid_text().as_deref(),
        )
        .unwrap();
        for (db, table) in [("shop", "orders"), ("other", "archived")] {
            let recs = table_records(&ctx, db, table).await;
            assert_eq!(recs.len(), 1, "{db}.{table}");
            assert_eq!(
                recs[0].record,
                Record::new(position.clone(), Kind::Ddl)
            );
        }
        // The identity is the transaction's GTID and the statement's
        // QueryEvent ordinal (1: the first QueryEvent of the transaction).
        let key = ctx.registry_scope.current().unwrap().key("shop", "orders");
        let expected = crate::mysql::mysql_activation::capture_id(
            &key.lineage_hash,
            &crate::mysql::mysql_activation::EventIdentity::Gtid {
                gtid: format!("{UUID}:5"),
                ordinal: 1,
            },
            &crate::mysql::mysql_activation::table_stream(&key),
            &Record::new(position, Kind::Ddl),
        );
        assert_eq!(
            table_records(&ctx, "shop", "orders").await[0].capture_id,
            expected
        );
    }

    #[tokio::test]
    async fn replaying_a_ddl_rederives_identical_records() {
        let (tx, _rx) = mpsc::channel::<SourceItem>(8);
        let mut ctx = make_runctx(tx);
        with_scope(&mut ctx).await;
        for _ in 0..2 {
            // As the transaction's GTID event sets it on (re)delivery.
            ctx.current_gtid = Some(format!("{UUID}:5"));
            ctx.query_ordinal = 0;
            handle_query(
                &mut ctx,
                &make_header(),
                query_event("ALTER TABLE orders ADD COLUMN x INT"),
            )
            .await
            .unwrap();
        }
        assert_eq!(table_records(&ctx, "shop", "orders").await.len(), 1);
        // Another statement of the same transaction is another event.
        ctx.current_gtid = Some(format!("{UUID}:5"));
        handle_query(
            &mut ctx,
            &make_header(),
            query_event("ALTER TABLE orders ADD COLUMN y INT"),
        )
        .await
        .unwrap();
        assert_eq!(table_records(&ctx, "shop", "orders").await.len(), 2);
    }

    #[tokio::test]
    async fn a_ddl_whose_record_cannot_be_persisted_is_not_emitted() {
        let (tx, mut rx) = mpsc::channel::<SourceItem>(8);
        let mut ctx = make_runctx(tx);
        let fault = Arc::new(storage::adapters::test_util::FaultBackend::new());
        ctx.registry_backend = fault.clone();
        with_scope(&mut ctx).await;
        fault
            .fail_writes_to
            .lock()
            .unwrap()
            .push(crate::mysql::mysql_activation::ACTIVATION_NS.into());
        let res = handle_query(
            &mut ctx,
            &make_header(),
            query_event("ALTER TABLE orders ADD COLUMN x INT"),
        )
        .await;
        assert!(res.is_err());
        drop(ctx);
        assert!(recv_event(&mut rx).await.is_none(), "no DDL event");
    }

    #[tokio::test]
    async fn unattributable_statements_write_barriers_and_others_nothing() {
        use crate::mysql::mysql_activation::{BarrierScope, Kind};
        let (tx, _rx) = mpsc::channel::<SourceItem>(64);
        let mut ctx = make_runctx(tx);
        with_scope(&mut ctx).await;
        for sql in [
            "CREATE VIEW v AS SELECT 1",
            "TRUNCATE TABLE orders",
            "GRANT SELECT ON *.* TO u",
        ] {
            handle_query(&mut ctx, &make_header(), query_event(sql))
                .await
                .unwrap();
        }
        assert!(table_records(&ctx, "shop", "orders").await.is_empty());
        assert!(barriers(&ctx, "shop").await.is_empty());

        handle_query(
            &mut ctx,
            &make_header(),
            query_event("DROP DATABASE shop"),
        )
        .await
        .unwrap();
        handle_query(
            &mut ctx,
            &make_header(),
            query_event("IMPORT TABLE FROM '/tmp/a.sdi'"),
        )
        .await
        .unwrap();
        let kinds: Vec<Kind> = barriers(&ctx, "shop")
            .await
            .into_iter()
            .map(|s| s.record.kind)
            .collect();
        assert!(kinds.contains(&Kind::Barrier {
            scope: BarrierScope::Database { db: "shop".into() }
        }));
        assert!(kinds.contains(&Kind::Barrier {
            scope: BarrierScope::Lineage
        }));
    }

    #[tokio::test]
    async fn table_names_follow_lower_case_table_names() {
        use crate::mysql::mysql_activation::{BarrierScope, Kind};
        let (tx, _rx) = mpsc::channel::<SourceItem>(8);
        let mut ctx = make_runctx(tx);
        with_scope(&mut ctx).await;
        ctx.lower_case_table_names = 1;
        handle_query(
            &mut ctx,
            &make_header(),
            query_event("ALTER TABLE `Shop`.`Orders` ADD x INT"),
        )
        .await
        .unwrap();
        assert_eq!(table_records(&ctx, "shop", "orders").await.len(), 1);
        // Stored as written but compared case-insensitively: the names cannot
        // be mapped to keys with certainty.
        ctx.lower_case_table_names = 2;
        handle_query(
            &mut ctx,
            &make_header(),
            query_event("ALTER TABLE Orders ADD y INT"),
        )
        .await
        .unwrap();
        assert!(barriers(&ctx, "shop").await.iter().any(|s| s.record.kind
            == Kind::Barrier {
                scope: BarrierScope::Lineage
            }));
    }

    /// The emitted DDL event's (`source.db`, payload) for `sql` run with
    /// session database `session`.
    async fn ddl_of(sql: &str, session: &str) -> (String, serde_json::Value) {
        let (tx, mut rx) = mpsc::channel::<SourceItem>(8);
        let mut ctx = make_runctx(tx);
        with_scope(&mut ctx).await;
        // The binlog was written by 8.0.36 (its format description).
        ctx.binlog_server_version = Some(80036);
        let mut q = query_event(sql);
        q.schema = session.to_string();
        handle_query(&mut ctx, &make_header(), q).await.unwrap();
        let ev = recv_event(&mut rx).await.expect("a DDL event");
        assert_eq!(ev.source.table, "_ddl");
        (ev.source.db.clone(), ev.ddl.clone().unwrap())
    }

    fn obj(kind: &str, db: &str, name: &str) -> serde_json::Value {
        serde_json::json!({"kind": kind, "database": db, "name": name})
    }

    /// The DDL event names what the statement acts on, never the session
    /// database: qualified names without or with another active database,
    /// unqualified names in the active one, renames within and across
    /// databases, multi-table statements, views and barriers.
    #[tokio::test]
    async fn ddl_events_identify_the_affected_objects() {
        use serde_json::{Value, json};
        let cases: Vec<(&str, &str, &str, &str, Value, Value)> = vec![
            // (sql, session db, scope, source.db, objects, payload database)
            (
                "ALTER TABLE shop.orders ADD COLUMN x INT",
                "",
                "tables",
                "shop",
                json!([obj("table", "shop", "orders")]),
                json!("shop"),
            ),
            (
                "ALTER TABLE shop.orders ADD COLUMN x INT",
                "other",
                "tables",
                "shop",
                json!([obj("table", "shop", "orders")]),
                json!("shop"),
            ),
            (
                "ALTER TABLE orders ADD COLUMN x INT",
                "app",
                "tables",
                "app",
                json!([obj("table", "app", "orders")]),
                json!("app"),
            ),
            (
                "RENAME TABLE shop.a TO shop.b",
                "",
                "tables",
                "shop",
                json!([obj("table", "shop", "a"), obj("table", "shop", "b")]),
                json!("shop"),
            ),
            (
                "RENAME TABLE shop.a TO archive.a",
                "shop",
                "tables",
                "",
                json!([
                    obj("table", "shop", "a"),
                    obj("table", "archive", "a")
                ]),
                Value::Null,
            ),
            (
                "DROP TABLE shop.b, shop.a, shop.c",
                "",
                "tables",
                "shop",
                json!([
                    obj("table", "shop", "b"),
                    obj("table", "shop", "a"),
                    obj("table", "shop", "c")
                ]),
                json!("shop"),
            ),
            (
                "TRUNCATE TABLE shop.orders",
                "",
                "same_shape",
                "shop",
                json!([obj("table", "shop", "orders")]),
                json!("shop"),
            ),
            (
                "CREATE VIEW v AS SELECT 1",
                "app",
                "none",
                "app",
                json!([obj("view", "app", "v")]),
                json!("app"),
            ),
            (
                "CREATE OR REPLACE ALGORITHM=MERGE VIEW shop.v AS SELECT 1",
                "",
                "none",
                "shop",
                json!([obj("view", "shop", "v")]),
                json!("shop"),
            ),
            (
                "CREATE VIEW v AS SELECT 1",
                "",
                "none",
                "",
                json!([]),
                Value::Null,
            ),
            (
                "DROP DATABASE shop",
                "app",
                "database",
                "shop",
                json!([obj("database", "shop", "shop")]),
                json!("shop"),
            ),
            (
                "ALTER TABLE orders ADD x INT",
                "",
                "lineage",
                "",
                json!([]),
                Value::Null,
            ),
            (
                "CREATE TRIGGER t BEFORE INSERT ON orders FOR EACH ROW SET @a = 1",
                "app",
                "none",
                "",
                json!([]),
                Value::Null,
            ),
            // Executable comments: attributed as executed, emitted with the
            // original SQL.
            (
                "/*!50100 ALTER TABLE shop.orders ADD COLUMN x INT */",
                "",
                "tables",
                "shop",
                json!([obj("table", "shop", "orders")]),
                json!("shop"),
            ),
            (
                "/*! RENAME TABLE shop.a TO archive.b */",
                "",
                "tables",
                "",
                json!([
                    obj("table", "shop", "a"),
                    obj("table", "archive", "b")
                ]),
                Value::Null,
            ),
            (
                "ALTER TABLE shop.orders ADD y INT /*!80036 , RENAME TO shop.o2 */",
                "",
                "tables",
                "shop",
                json!([
                    obj("table", "shop", "orders"),
                    obj("table", "shop", "o2")
                ]),
                json!("shop"),
            ),
            (
                "ALTER TABLE shop.orders ADD z INT /*!80037 , RENAME TO shop.o2 */",
                "",
                "tables",
                "shop",
                json!([obj("table", "shop", "orders")]),
                json!("shop"),
            ),
            (
                "/* audit */ ALTER TABLE shop.orders ADD w INT",
                "",
                "tables",
                "shop",
                json!([obj("table", "shop", "orders")]),
                json!("shop"),
            ),
            (
                "/*!5010 ALTER TABLE shop.orders ADD v INT */",
                "",
                "lineage",
                "",
                json!([]),
                Value::Null,
            ),
            // Database DDL: one scope and object for CREATE, ALTER and DROP.
            (
                "CREATE DATABASE IF NOT EXISTS `new db`",
                "app",
                "database",
                "new db",
                json!([obj("database", "new db", "new db")]),
                json!("new db"),
            ),
            (
                "/*!40101 CREATE DATABASE d4 */",
                "",
                "database",
                "d4",
                json!([obj("database", "d4", "d4")]),
                json!("d4"),
            ),
            (
                "ALTER DATABASE `shop` CHARACTER SET utf8mb4",
                "",
                "database",
                "shop",
                json!([obj("database", "shop", "shop")]),
                json!("shop"),
            ),
            (
                "DROP SCHEMA IF EXISTS `shop`",
                "app",
                "database",
                "shop",
                json!([obj("database", "shop", "shop")]),
                json!("shop"),
            ),
        ];
        for (sql, session, scope, db, objects, database) in cases {
            let (source_db, p) = ddl_of(sql, session).await;
            assert_eq!(p["ddl_format"], 2, "{sql}");
            assert_eq!(p["scope"], scope, "{sql}: {p}");
            assert_eq!(p["objects"], objects, "{sql}: {p}");
            assert_eq!(p["database"], database, "{sql}: {p}");
            assert_eq!(source_db, db, "{sql}: {p}");
            let session_json = if session.is_empty() {
                Value::Null
            } else {
                json!(session)
            };
            assert_eq!(p["session_database"], session_json, "{sql}");
            assert_eq!(p["sql"], sql);
        }
    }

    /// Credential statements are unattributed and keep their SQL redacted.
    #[tokio::test]
    async fn credential_ddl_events_are_scope_none_and_redacted() {
        let (db, p) =
            ddl_of("CREATE USER 'df'@'%' IDENTIFIED BY 'secret'", "app").await;
        assert_eq!(db, "");
        assert_eq!(p["scope"], "none");
        assert_eq!(p["objects"], serde_json::json!([]));
        assert_eq!(p["database"], serde_json::Value::Null);
        assert_eq!(p["session_database"], "app");
        assert_eq!(p["redacted"], true);
        assert!(!p.to_string().contains("secret"));
        assert!(p.get("sql").is_none());
    }

    /// The format-2 identity serializes deterministically: fixed key order,
    /// objects in statement order.
    #[test]
    fn ddl_identity_serializes_deterministically() {
        let c = super::super::mysql_ddl_attribution::classify_statement(
            "RENAME TABLE `b`.`y` TO a.x, b.z TO b.w",
            None,
            None,
        );
        let (db, payload) = ddl_identity(&c, 0, "s");
        assert_eq!(db, "");
        assert_eq!(
            serde_json::Value::Object(payload).to_string(),
            r#"{"ddl_format":2,"scope":"tables","objects":[{"kind":"table","database":"b","name":"y"},{"kind":"table","database":"a","name":"x"},{"kind":"table","database":"b","name":"z"},{"kind":"table","database":"b","name":"w"}],"database":null,"session_database":"s"}"#
        );
        // Under lower_case_table_names = 2 the same statement is a lineage
        // barrier; its objects stay named.
        let (_, p) = ddl_identity(&c, 2, "s");
        assert_eq!(p["scope"], "lineage");
        assert_eq!(p["objects"].as_array().unwrap().len(), 4);
    }

    #[tokio::test]
    async fn handle_query_emits_ddl_event() {
        // Every DDL keyword must be detected independently - pins each clause
        // of the `||` chain (a `&&` mutation on any one suppresses that keyword
        // only, so a single-keyword test would miss the others).
        for sql in [
            "ALTER TABLE orders ADD COLUMN x INT",
            "CREATE TABLE orders (id INT)",
            "DROP TABLE orders",
            "TRUNCATE TABLE orders",
            "RENAME TABLE orders TO archived",
        ] {
            let (tx, mut rx) = mpsc::channel::<SourceItem>(8);
            let mut ctx = make_runctx(tx);
            with_scope(&mut ctx).await;
            handle_query(&mut ctx, &make_header(), query_event(sql))
                .await
                .expect("handle_query should succeed");

            let ev = recv_event(&mut rx)
                .await
                .unwrap_or_else(|| panic!("DDL must emit an event: {sql}"));
            assert_eq!(ev.op, Op::Read, "DDL events use Debezium op 'r'");
            assert!(ev.ddl.is_some(), "DDL event must carry a ddl payload");
            assert_eq!(ev.source.table, "_ddl");
        }
    }

    #[tokio::test]
    async fn handle_query_ignores_non_ddl() {
        // A plain DML/marker query must NOT emit a DDL event.
        let (tx, mut rx) = mpsc::channel::<SourceItem>(8);
        let mut ctx = make_runctx(tx);
        handle_query(&mut ctx, &make_header(), query_event("BEGIN"))
            .await
            .expect("ok");
        assert!(
            rx.try_recv().is_err(),
            "transaction markers must not emit events"
        );
    }

    #[test]
    fn credential_ddl_operation_classifies_account_statements() {
        let cred = |s: &str| credential_ddl_operation(s, Some(80036)).is_some();
        // Credential-bearing account statements (mixed case too).
        assert!(cred("CREATE USER 'df'@'%' IDENTIFIED BY 'pw'"));
        assert!(cred("alter user 'df'@'%' IDENTIFIED WITH x AS '$A$..'"));
        assert!(cred("SET PASSWORD FOR 'df'@'%' = 'pw'"));
        assert!(cred("GRANT ALL ON *.* TO 'df'@'%' IDENTIFIED BY 'pw'"));
        // Ordinary DDL / GRANT without a secret must NOT be classified.
        assert!(!cred("ALTER TABLE orders ADD COLUMN x INT"));
        assert!(!cred("CREATE TABLE t (id INT)"));
        assert!(!cred("GRANT SELECT ON db.* TO 'df'@'%'"));
        assert!(!cred("DROP USER 'df'@'%'"));
    }

    #[test]
    fn credential_classifier_is_whitespace_and_comment_insensitive() {
        // Forms that a naive prefix match would miss must still be classified.
        let bypass = [
            "ALTER  USER 'df'@'%' IDENTIFIED BY 'pw'",
            "ALTER /* rotation */ USER 'df'@'%' IDENTIFIED BY 'pw'",
            "CREATE\n\tUSER 'df'@'%' IDENTIFIED BY 'pw'",
            "GRANT ALL ON *.* TO 'df'@'%' IDENTIFIED /* c */ BY 'pw'",
            "SET /* c */ PASSWORD FOR 'df'@'%' = 'pw'",
            "-- lead\nALTER USER 'df'@'%' IDENTIFIED BY 'pw'",
            "# lead\nCREATE USER 'df'@'%' IDENTIFIED BY 'pw'",
        ];
        for s in bypass {
            assert!(
                credential_ddl_operation(s, Some(80036)).is_some(),
                "must classify as credential DDL: {s:?}"
            );
        }
        // Keyword-like text inside a string/identifier or a comment must NOT
        // trigger a GRANT misclassification; an ordinary GRANT is not credential.
        assert!(
            credential_ddl_operation(
                "GRANT SELECT ON `identified`.* TO 'df'@'%'",
                Some(80036),
            )
            .is_none(),
            "IDENTIFIED inside a backtick identifier is not a keyword"
        );
        assert!(
            credential_ddl_operation(
                "GRANT SELECT ON db.* TO 'x' /* not identified */",
                Some(80036),
            )
            .is_none(),
            "IDENTIFIED inside a comment is not a keyword"
        );
    }

    /// A cloneable `io::Write` over a shared buffer, for capturing tracing output.
    #[derive(Clone)]
    struct VecWriter(Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for VecWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// Sentinel: credential-bearing DDL must never leak the password, token, or
    /// verifier - nor the complete original SQL - into either the emitted Event or
    /// the formatted logs. Covers ALTER USER / CREATE USER / SET PASSWORD /
    /// GRANT ... IDENTIFIED, the statements credential rotation exercises.
    #[tokio::test]
    async fn credential_ddl_is_redacted_in_event_and_logs() {
        const VERIFIER: &str = "$A$005$SUPERSECRETVERIFIERBYTES1234567890";
        const PLAINTEXT: &str = "hunter2plaintextpassword";
        let statements = [
            format!(
                "ALTER USER 'df'@'%' IDENTIFIED WITH caching_sha2_password \
                 AS '{VERIFIER}'"
            ),
            format!("CREATE USER 'df'@'%' IDENTIFIED BY '{PLAINTEXT}'"),
            format!("SET PASSWORD FOR 'df'@'%' = '{VERIFIER}'"),
            format!("GRANT ALL ON *.* TO 'df'@'%' IDENTIFIED BY '{PLAINTEXT}'"),
            // Bypass forms: repeated whitespace, newlines, and each comment style
            // between keywords must still redact in both the event and the logs.
            format!(
                "ALTER  /* rotation */ USER 'df'@'%' IDENTIFIED WITH \
                 caching_sha2_password AS '{VERIFIER}'"
            ),
            format!("CREATE\n\tUSER 'df'@'%' IDENTIFIED BY '{PLAINTEXT}'"),
            format!("-- rotate now\nSET PASSWORD FOR 'df'@'%' = '{VERIFIER}'"),
            format!(
                "# rotate\nGRANT ALL ON *.* TO 'df'@'%' IDENTIFIED BY \
                 '{PLAINTEXT}'"
            ),
            // Executable comments: the statement as executed.
            format!(
                "/*!80000 CREATE USER 'df'@'%' IDENTIFIED BY '{PLAINTEXT}' */"
            ),
            format!(
                "/*! ALTER USER 'df'@'%' IDENTIFIED WITH caching_sha2_password \
                 AS '{VERIFIER}' */"
            ),
            format!(
                "/*!50700 GRANT ALL ON *.* TO 'df'@'%' */ /*!50700 IDENTIFIED BY \
                 '{PLAINTEXT}' */"
            ),
            // Uncertain executable comments are redacted too.
            format!("/*!5010 SET PASSWORD FOR 'df'@'%' = '{VERIFIER}' */"),
        ];

        // With the binlog writer's version unknown and known.
        let runs = [None, Some(80036)]
            .into_iter()
            .flat_map(|v| statements.iter().map(move |s| (v, s.clone())));
        for (version, sql) in runs {
            let buf = Arc::new(std::sync::Mutex::new(Vec::<u8>::new()));
            let writer = VecWriter(buf.clone());
            let subscriber = tracing_subscriber::fmt()
                .with_writer(move || writer.clone())
                .with_max_level(tracing::Level::TRACE)
                .finish();
            let guard = tracing::subscriber::set_default(subscriber);

            let (tx, mut rx) = mpsc::channel::<SourceItem>(8);
            let mut ctx = make_runctx(tx);
            // An uncertain statement is a lineage barrier: recorded in the
            // registry scope, as in production.
            with_scope(&mut ctx).await;
            ctx.binlog_server_version = version;
            // An account statement is its own autocommit GTID transaction.
            ctx.in_explicit_txn = false;
            handle_query(&mut ctx, &make_header(), query_event(&sql))
                .await
                .expect("handle_query should succeed");
            drop(guard);

            let ev = recv_event(&mut rx).await.unwrap_or_else(|| {
                panic!(
                    "credential DDL must emit a \
                     (redacted) event: {sql}"
                )
            });

            // The emitted Event, serialized as it would reach any sink, must carry
            // neither the secret, the complete original SQL, nor a raw fragment
            // (the account spec), and must mark redaction. (The non-sensitive
            // operation label may itself contain words like "PASSWORD".)
            let ev_json = format!(
                "{}\n{}",
                ev.native_value(deltaforge_core::NativeOpts::default())
                    .expect("event renders"),
                ev.to_durable()
            );
            assert!(
                !ev_json.contains(VERIFIER),
                "verifier leaked into event for: {sql}"
            );
            assert!(
                !ev_json.contains(PLAINTEXT),
                "password leaked into event for: {sql}"
            );
            assert!(
                !ev_json.contains(&sql),
                "complete original SQL leaked into event for: {sql}"
            );
            assert!(
                !ev_json.contains("'df'@'%'"),
                "raw SQL fragment leaked into event for: {sql}"
            );
            assert!(
                ev_json.contains("redacted"),
                "payload must mark redaction for: {sql}"
            );

            // The formatted logs must not contain the secret or the raw SQL.
            let logs = String::from_utf8(buf.lock().unwrap().clone()).unwrap();
            assert!(
                !logs.contains(VERIFIER),
                "verifier leaked into logs for: {sql}"
            );
            assert!(
                !logs.contains(PLAINTEXT),
                "password leaked into logs for: {sql}"
            );
            assert!(
                !logs.contains(&sql),
                "complete original SQL leaked into logs for: {sql}"
            );
            assert!(
                !logs.contains("'df'@'%'"),
                "raw SQL fragment leaked into logs for: {sql}"
            );
        }
    }

    #[tokio::test]
    async fn handle_write_rows_marks_only_configured_outbox_tables() {
        let row = || RowEvent {
            column_values: vec![
                ColumnValue::LongLong(1),
                ColumnValue::String(b"sku-1".to_vec()),
            ],
        };
        let write = || WriteRowsEvent {
            table_id: TABLE_ID,
            included_columns: vec![true, true],
            rows: vec![row()],
        };

        // (a) Table IS in the outbox allow-list → schema tagged with sentinel.
        let (tx, mut rx) = mpsc::channel::<SourceItem>(8);
        let mut ctx = make_runctx(tx);
        ctx.outbox_tables = AllowList::new(&["shop.orders".to_string()]);
        prove_orders(&mut ctx).await;
        handle_write_rows(&mut ctx, &make_header(), write())
            .await
            .expect("ok");
        let ev = recv_event(&mut rx).await.expect("event");
        assert_eq!(
            ev.source.schema.as_deref(),
            Some(OUTBOX_SCHEMA_SENTINEL),
            "table in outbox list must be tagged"
        );

        // (b) Outbox list is non-empty but does NOT contain this table → NOT
        // tagged. Pins the `&&` (a `||` mutation would tag it anyway) and the
        // `!is_empty()` guard.
        let (tx2, mut rx2) = mpsc::channel::<SourceItem>(8);
        let mut ctx2 = make_runctx(tx2);
        ctx2.outbox_tables = AllowList::new(&["other.table".to_string()]);
        prove_orders(&mut ctx2).await;
        handle_write_rows(&mut ctx2, &make_header(), write())
            .await
            .expect("ok");
        let ev2 = recv_event(&mut rx2).await.expect("event");
        assert_ne!(
            ev2.source.schema.as_deref(),
            Some(OUTBOX_SCHEMA_SENTINEL),
            "table absent from outbox list must NOT be tagged"
        );
    }

    /// Updates and deletes of an outbox table are tagged too (the outbox
    /// processor drops them): untagged, they would reach ordinary sinks.
    #[tokio::test]
    async fn outbox_updates_and_deletes_are_tagged() {
        let row = |sku: &[u8]| RowEvent {
            column_values: vec![
                ColumnValue::LongLong(1),
                ColumnValue::String(sku.to_vec()),
            ],
        };
        let (tx, mut rx) = mpsc::channel::<SourceItem>(8);
        let mut ctx = make_runctx(tx);
        ctx.outbox_tables = AllowList::new(&["shop.orders".to_string()]);
        prove_orders(&mut ctx).await;
        handle_update_rows(
            &mut ctx,
            &make_header(),
            UpdateRowsEvent {
                table_id: TABLE_ID,
                included_columns_before: vec![true, true],
                included_columns_after: vec![true, true],
                rows: vec![(row(b"a"), row(b"b"))],
            },
        )
        .await
        .expect("ok");
        handle_delete_rows(
            &mut ctx,
            &make_header(),
            DeleteRowsEvent {
                table_id: TABLE_ID,
                included_columns: vec![true, true],
                rows: vec![row(b"b")],
            },
        )
        .await
        .expect("ok");
        for op in [Op::Update, Op::Delete] {
            let ev = recv_event(&mut rx).await.expect("event");
            assert_eq!(ev.op, op);
            assert_eq!(
                ev.source.schema.as_deref(),
                Some(OUTBOX_SCHEMA_SENTINEL),
                "{op:?}"
            );
        }
    }

    #[tokio::test]
    async fn a_gtid_joins_the_resume_set_only_at_its_commit() {
        // Seeing a GTID is not completion: until its commit, the transaction
        // is outside every resume position (a reconnect or a checkpoint
        // re-reads it rather than skipping its remainder).
        let (tx, mut rx) = mpsc::channel::<SourceItem>(8);
        let mut ctx = make_runctx(tx);
        ctx.current_gtid = None;
        ctx.last_gtid = Some(GtidSet::parse("uuid-a:1-10").unwrap());
        ctx.mark_transaction_boundary();
        handle_gtid(
            &mut ctx,
            GtidEvent {
                flags: 0,
                gtid: "uuid-a:11".into(),
                original_commit_us: None,
            },
        )
        .await
        .expect("gtid at a clean boundary is accepted");
        assert_eq!(ctx.gtid_text().as_deref(), Some("uuid-a:1-10"));
        assert_eq!(ctx.current_gtid.as_deref(), Some("uuid-a:11"));
        assert_eq!(
            ctx.executed_through_current()
                .map(|s| s.to_string())
                .as_deref(),
            Some("uuid-a:1-11")
        );
        assert_eq!(ctx.resume_point().2.as_deref(), Some("uuid-a:1-10"));
        emit_tx_commit(&mut ctx).await;
        assert_eq!(ctx.gtid_text().as_deref(), Some("uuid-a:1-11"));
        assert_eq!(ctx.resume_point().2.as_deref(), Some("uuid-a:1-11"));
        let mut commit = None;
        while let Ok(item) = rx.try_recv() {
            if let SourceItem::TxCommit { boundary, .. } = item {
                commit = Some(boundary);
            }
        }
        let cp: MySqlCheckpoint = serde_json::from_slice(
            commit.expect("a commit marker").checkpoint.as_bytes(),
        )
        .unwrap();
        assert_eq!(cp.gtid_set.as_deref(), Some("uuid-a:1-11"));
    }

    /// Commit one transaction of `gtid` through the stream's path and
    /// return the checkpoint its commit marker carries.
    async fn commit_gtid(
        ctx: &mut RunCtx,
        rx: &mut mpsc::Receiver<SourceItem>,
        gtid: &str,
    ) -> MySqlCheckpoint {
        ctx.mark_transaction_boundary();
        handle_gtid(
            ctx,
            GtidEvent {
                flags: 0,
                gtid: gtid.into(),
                original_commit_us: None,
            },
        )
        .await
        .expect("gtid at a clean boundary is accepted");
        emit_tx_commit(ctx).await;
        let mut commit = None;
        while let Ok(item) = rx.try_recv() {
            if let SourceItem::TxCommit { boundary, .. } = item {
                commit = Some(boundary);
            }
        }
        serde_json::from_slice(
            commit.expect("a commit marker").checkpoint.as_bytes(),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn the_executed_set_never_claims_a_gtid_it_did_not_see() {
        // The defect: u:1-8 then u:13 was checkpointed as u:1-13, so a
        // restart skipped 9-12 when they were committed later.
        let (tx, mut rx) = mpsc::channel::<SourceItem>(16);
        let mut ctx = make_runctx(tx);
        ctx.current_gtid = None;
        ctx.last_gtid = Some(GtidSet::parse("uuid-a:1-8").unwrap());
        let cp = commit_gtid(&mut ctx, &mut rx, "uuid-a:13").await;
        assert_eq!(cp.gtid_set.as_deref(), Some("uuid-a:1-8:13"));
        assert_eq!(ctx.resume_point().2.as_deref(), Some("uuid-a:1-8:13"));
        // The gap fills in any order; each step stays exact.
        let cp = commit_gtid(&mut ctx, &mut rx, "uuid-a:10").await;
        assert_eq!(cp.gtid_set.as_deref(), Some("uuid-a:1-8:10:13"));
        for g in ["uuid-a:9", "uuid-a:12", "uuid-a:11"] {
            commit_gtid(&mut ctx, &mut rx, g).await;
        }
        assert_eq!(ctx.gtid_text().as_deref(), Some("uuid-a:1-13"));
        // A GTID below the set's end (out of order) never shrinks it.
        let cp = commit_gtid(&mut ctx, &mut rx, "uuid-a:4").await;
        assert_eq!(cp.gtid_set.as_deref(), Some("uuid-a:1-13"));
        // Another server's transactions are kept apart, with their gaps.
        ctx.last_gtid =
            Some(GtidSet::parse("uuid-a:1-13,uuid-b:1-3:7").unwrap());
        let cp = commit_gtid(&mut ctx, &mut rx, "uuid-b:5").await;
        assert_eq!(cp.gtid_set.as_deref(), Some("uuid-a:1-13,uuid-b:1-3:5:7"));
    }

    #[tokio::test]
    async fn a_malformed_gtid_is_a_framing_error() {
        let (tx, _rx) = mpsc::channel::<SourceItem>(8);
        let mut ctx = make_runctx(tx);
        ctx.current_gtid = None;
        for bad in ["uuid-a:0", "garbage", "uuid-a:tag:3"] {
            let r = handle_gtid(
                &mut ctx,
                GtidEvent {
                    flags: 0,
                    gtid: bad.into(),
                    original_commit_us: None,
                },
            )
            .await;
            assert!(r.is_err(), "{bad} is refused");
            assert!(ctx.current_gtid.is_none());
        }
    }

    #[tokio::test]
    async fn a_reopen_inside_a_transaction_resumes_before_it() {
        let (tx, mut rx) = mpsc::channel::<SourceItem>(8);
        let mut ctx = make_runctx(tx);
        ctx.current_gtid = None;
        ctx.last_gtid = Some(GtidSet::parse("uuid-a:1-10").unwrap());
        ctx.last_file = "mysql-bin.000004".into();
        ctx.last_pos = 1000;
        ctx.mark_transaction_boundary();
        handle_gtid(
            &mut ctx,
            GtidEvent {
                flags: 0,
                gtid: "uuid-a:11".into(),
                original_commit_us: None,
            },
        )
        .await
        .unwrap();
        ctx.in_explicit_txn = true;
        ctx.last_pos = 1600; // rows read
        ctx.abandon_open_transaction().await.unwrap();
        assert!(!ctx.transaction_open());
        assert_eq!(ctx.gtid_text().as_deref(), Some("uuid-a:1-10"));
        assert_eq!(
            (ctx.last_file.as_str(), ctx.last_pos),
            ("mysql-bin.000004", 1000)
        );
        let mut aborted = None;
        while let Ok(item) = rx.try_recv() {
            if let SourceItem::TxAbort { tx_id } = item {
                aborted = Some(tx_id);
            }
        }
        assert_eq!(aborted.as_deref(), Some("uuid-a:11"));
        // At a boundary nothing is abandoned.
        ctx.abandon_open_transaction().await.unwrap();
        assert!(rx.try_recv().is_err());
    }

    /// GTID mode: a transaction's GTID event is its stream anchor - its
    /// start offset, the executed set before it and its GTID - and only
    /// while it is open; file/position mode has none.
    #[tokio::test]
    async fn a_gtid_event_is_the_open_transactions_stream_anchor() {
        let (tx, _rx) = mpsc::channel::<SourceItem>(8);
        let mut ctx = make_runctx(tx);
        ctx.current_gtid = None;
        ctx.in_explicit_txn = false;
        let before =
            GtidSet::parse("3e11fa47-71ca-11e1-9e33-c80aa9429562:1-4").unwrap();
        ctx.last_gtid = Some(before.clone());
        ctx.last_file = "binlog.000003".into();
        ctx.last_event_start = 1200;
        let gtid = "3e11fa47-71ca-11e1-9e33-c80aa9429562:5";
        handle_gtid(
            &mut ctx,
            GtidEvent {
                flags: 0,
                gtid: gtid.into(),
                original_commit_us: None,
            },
        )
        .await
        .unwrap();
        let a = ctx.stream_anchor("u", "l").expect("an anchor");
        assert_eq!((a.server_uuid.as_str(), a.lineage.as_str()), ("u", "l"));
        assert_eq!((a.file.as_str(), a.offset), ("binlog.000003", 1200));
        assert_eq!(a.set_before, before);
        assert_eq!(a.next_gtid.as_deref(), Some(gtid));
        ctx.mark_transaction_boundary();
        assert!(ctx.stream_anchor("u", "l").is_none());

        ctx.current_gtid = None;
        ctx.last_gtid = None;
        handle_gtid(
            &mut ctx,
            GtidEvent {
                flags: 0,
                gtid: gtid.into(),
                original_commit_us: None,
            },
        )
        .await
        .unwrap();
        assert!(ctx.stream_anchor("u", "l").is_none());
    }

    #[tokio::test]
    async fn handle_gtid_fails_closed_when_transaction_still_open() {
        // A new GTID arriving while the previous transaction is unterminated is a
        // framing violation: fail closed rather than overwrite/mis-frame.
        let (tx, _rx) = mpsc::channel::<SourceItem>(1);
        let mut ctx = make_runctx(tx);
        ctx.current_gtid = Some("uuid-a:5".to_string());
        let err = handle_gtid(
            &mut ctx,
            GtidEvent {
                flags: 0,
                gtid: "uuid-a:6".into(),
                original_commit_us: None,
            },
        )
        .await
        .expect_err("a new GTID while one is open must fail closed");
        assert!(matches!(err, SourceError::Other(_)));
        // The open transaction's GTID is not overwritten.
        assert_eq!(ctx.current_gtid.as_deref(), Some("uuid-a:5"));
    }

    #[tokio::test]
    async fn handle_query_autocommit_closes_data_less_transaction() {
        // A GTID-backed autocommit statement (e.g. FLUSH PRIVILEGES) outside an
        // explicit BEGIN block is its own transaction: it must emit a data-less
        // commit boundary and clear current_gtid, so the next GTID does not fail
        // closed and rotation's boundary condition can open.
        let (tx, mut rx) = mpsc::channel::<SourceItem>(8);
        let mut ctx = make_runctx(tx);
        ctx.in_explicit_txn = false;
        ctx.current_gtid = Some("uuid-a:7".to_string());
        handle_query(&mut ctx, &make_header(), query_event("FLUSH PRIVILEGES"))
            .await
            .expect("ok");
        // A commit boundary was emitted for the statement's GTID...
        match rx.try_recv().expect("a commit boundary must be emitted") {
            SourceItem::TxCommit { tx_id, .. } => {
                assert_eq!(tx_id, "uuid-a:7")
            }
            other => panic!("expected TxCommit, got {other:?}"),
        }
        // ...with no data event, and current_gtid is cleared.
        assert!(ctx.current_gtid.is_none(), "current_gtid must clear");
    }

    #[tokio::test]
    async fn handle_query_control_statement_inside_txn_is_ignored() {
        // A control statement inside an explicit transaction (e.g. SAVEPOINT) is
        // part of that transaction - it must NOT close it.
        let (tx, mut rx) = mpsc::channel::<SourceItem>(8);
        let mut ctx = make_runctx(tx);
        ctx.in_explicit_txn = true;
        ctx.current_gtid = Some("uuid-a:8".to_string());
        handle_query(&mut ctx, &make_header(), query_event("SAVEPOINT sp1"))
            .await
            .expect("ok");
        assert!(
            rx.try_recv().is_err(),
            "a control statement inside a transaction must not close it"
        );
        assert_eq!(
            ctx.current_gtid.as_deref(),
            Some("uuid-a:8"),
            "the transaction stays open"
        );
    }

    #[tokio::test]
    async fn emit_tx_commit_boundary_atomic_checkpoint_and_gtid_watermark() {
        use crate::durable_checkpoint::{DurableWatermark, WmPos};
        use crate::snapshot_generation::PersistedLineage;
        let (tx, mut rx) = mpsc::channel::<SourceItem>(8);
        let mut ctx = make_runctx(tx);
        ctx.durable_lineage = Some(PersistedLineage::MysqlGtid {
            source_uuid: [7u8; 16],
        });
        ctx.current_gtid =
            Some("3e11fa47-71ca-11e1-9e33-c80aa9429562:5".to_string());
        ctx.last_gtid = Some(
            GtidSet::parse("3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5").unwrap(),
        );
        ctx.last_file = "mysql-bin.000003".to_string();
        ctx.last_pos = 900;

        // No row events buffered: also exercises the empty/fully-filtered case.
        emit_tx_commit(&mut ctx).await;

        let SourceItem::TxCommit { boundary, .. } =
            rx.recv().await.expect("marker")
        else {
            panic!("expected TxCommit");
        };
        // Checkpoint bytes are unchanged from the existing resume format.
        let expected = make_checkpoint_meta(
            "mysql-bin.000003",
            900,
            &Some("3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5".to_string()),
            checkpoint_lineage(&ctx.registry_scope),
            ctx.version_clock.last(),
        );
        assert_eq!(boundary.checkpoint.as_bytes(), expected.as_bytes());
        // Watermark is present (even for an empty tx) and represents the SAME
        // accumulated GTID set the checkpoint records.
        let wm = boundary.durable_watermark.expect("durable watermark");
        let dw = DurableWatermark::parse(&wm).expect("parse");
        match dw.pos {
            WmPos::MysqlGtid { gtid_set } => {
                assert_eq!(gtid_set, "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5")
            }
            other => panic!("expected MysqlGtid, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn emit_tx_commit_without_lineage_has_no_watermark() {
        // Missing lineage -> no watermark (durable mode fails closed at the
        // sink; we never synthesize a lineage).
        let (tx, mut rx) = mpsc::channel::<SourceItem>(8);
        let mut ctx = make_runctx(tx);
        ctx.durable_lineage = None;
        ctx.current_gtid = Some("uuid:5".to_string());
        emit_tx_commit(&mut ctx).await;
        let SourceItem::TxCommit { boundary, .. } =
            rx.recv().await.expect("marker")
        else {
            panic!("expected TxCommit");
        };
        assert!(boundary.durable_watermark.is_none());
    }

    #[test]
    fn handle_rotate_advances_binlog_file() {
        // handle_rotate must record the new binlog file for checkpointing;
        // a no-op body would pin the position to the old file.
        let (tx, _rx) = mpsc::channel::<SourceItem>(1);
        let mut ctx = make_runctx(tx);
        handle_rotate(
            &mut ctx,
            RotateEvent {
                binlog_filename: "mysql-bin.000042".into(),
                binlog_position: 999,
            },
        );
        assert_eq!(ctx.last_file, "mysql-bin.000042");
    }

    /// Retention of binlog table maps. MySQL gives a table a new
    /// `table_id` each time it reopens it after evicting it from its table
    /// definition cache, so an active set larger than that cache sees a new
    /// id on most transactions. A rows event only references the table maps
    /// of its own statement, written right before it, so the maps of the
    /// parser and of the dispatching source must stay bounded by the open
    /// transaction: never released inside it, always released at its end,
    /// with GTIDs on or off.
    mod table_map_retention {
        use super::*;
        use mysql_binlog_connector_rust::binlog_error::BinlogError;
        use mysql_binlog_connector_rust::event::xid_event::XidEvent;
        use std::io::Cursor;

        const TRANSACTIONS: u64 = 10_000;
        const UUID_BYTES: [u8; 16] = [0x3e; 16];

        /// One binlog event (v4 header, no checksum) around `body`.
        fn event(event_type: u8, body: &[u8]) -> Vec<u8> {
            let len = (19 + body.len()) as u32;
            let mut e = Vec::with_capacity(len as usize);
            e.extend_from_slice(&1_700_000_000u32.to_le_bytes());
            e.push(event_type);
            e.extend_from_slice(&1u32.to_le_bytes());
            e.extend_from_slice(&len.to_le_bytes());
            e.extend_from_slice(&0u32.to_le_bytes());
            e.extend_from_slice(&0u16.to_le_bytes());
            e.extend_from_slice(body);
            e
        }

        /// TABLE_MAP_EVENT for `db.table` under `table_id`: one nullable
        /// BIGINT column.
        fn table_map(table_id: u64, db: &str, table: &str) -> Vec<u8> {
            let mut b = table_id.to_le_bytes()[..6].to_vec();
            b.extend_from_slice(&0u16.to_le_bytes());
            for name in [db, table] {
                b.push(name.len() as u8);
                b.extend_from_slice(name.as_bytes());
                b.push(0);
            }
            b.push(1); // column count
            b.push(
                mysql_binlog_connector_rust::column::column_type::ColumnType::LongLong
                    as u8,
            );
            b.push(0); // metadata length (BIGINT has none)
            b.push(0b1); // nullable bits
            event(19, &b)
        }

        /// WRITE_ROWS_EVENT v2 of one row `id` under `table_id`;
        /// `stmt_end` sets STMT_END_F (the statement's last rows event).
        fn write_rows(table_id: u64, id: i64, stmt_end: bool) -> Vec<u8> {
            let mut b = table_id.to_le_bytes()[..6].to_vec();
            b.extend_from_slice(&u16::from(stmt_end).to_le_bytes());
            b.extend_from_slice(&2u16.to_le_bytes()); // no extra data
            b.push(1); // column count
            b.push(0b1); // included columns
            b.push(0); // null bitmap of the row
            b.extend_from_slice(&id.to_le_bytes());
            event(30, &b)
        }

        fn xid(n: u64) -> Vec<u8> {
            event(16, &n.to_le_bytes())
        }

        /// QUERY_EVENT of `sql` in `db`.
        fn query(db: &str, sql: &str) -> Vec<u8> {
            let mut b = Vec::new();
            b.extend_from_slice(&7u32.to_le_bytes()); // thread id
            b.extend_from_slice(&0u32.to_le_bytes()); // exec time
            b.push(db.len() as u8);
            b.extend_from_slice(&0u16.to_le_bytes()); // error code
            b.extend_from_slice(&0u16.to_le_bytes()); // no status vars
            b.extend_from_slice(db.as_bytes());
            b.push(0);
            b.extend_from_slice(sql.as_bytes());
            event(2, &b)
        }

        /// GTID_LOG_EVENT (`gtid` true) or ANONYMOUS_GTID_LOG_EVENT.
        fn gtid(gtid: bool, gno: u64) -> Vec<u8> {
            let mut b = vec![1u8];
            b.extend_from_slice(&UUID_BYTES);
            b.extend_from_slice(&gno.to_le_bytes());
            b.push(2); // logical timestamp type
            b.extend_from_slice(&0u64.to_le_bytes());
            b.extend_from_slice(&0u64.to_le_bytes());
            event(if gtid { 33 } else { 34 }, &b)
        }

        /// TRANSACTION_PAYLOAD_EVENT: `inner` events, zstd-compressed.
        fn payload(inner: &[u8]) -> Vec<u8> {
            let compressed = zstd::encode_all(inner, 3).unwrap();
            // Compression type zstd (field 2), then the end of the header.
            let mut b = vec![2u8, 1, 0, 0];
            b.extend_from_slice(&compressed);
            event(40, &b)
        }

        /// A parser as every DeltaForge binlog stream gets it.
        fn parser() -> BinlogParser {
            bounded_parser(0)
        }

        /// Parse every event of `stream`; after each one, the table maps
        /// the parser holds, with the event.
        fn parse_all(
            parser: &mut BinlogParser,
            stream: Vec<u8>,
        ) -> Vec<(EventData, usize)> {
            let len = stream.len() as u64;
            let mut cursor = Cursor::new(stream);
            let mut out = Vec::new();
            while cursor.position() < len {
                let (_, data) =
                    parser.next(&mut cursor).expect("a valid event");
                out.push((data, parser.table_map_event_by_table_id.len()));
            }
            out
        }

        /// The (table id, value) of a one-row rows event.
        fn decoded(data: &EventData) -> Option<(u64, i64)> {
            let EventData::WriteRows(w) = data else {
                return None;
            };
            let ColumnValue::LongLong(v) = w.rows[0].column_values[0] else {
                panic!("a BIGINT value");
            };
            Some((w.table_id, v))
        }

        #[test]
        fn the_binlog_parser_keeps_table_maps_bounded_across_transactions() {
            let mut stream = Vec::new();
            for i in 0..TRANSACTIONS {
                stream.extend(gtid(true, i + 1));
                stream.extend(query("shop", "BEGIN"));
                stream.extend(table_map(1_000 + i, "shop", "orders"));
                stream.extend(write_rows(1_000 + i, i as i64, true));
                stream.extend(xid(i));
            }
            let mut parser = parser();
            let events = parse_all(&mut parser, stream);
            let mut rows = 0u64;
            for (data, held) in &events {
                // Throughout: at most the open transaction's one table map,
                // and none once it committed.
                assert!(*held <= 1, "{held} table maps held");
                if matches!(data, EventData::Xid(_)) {
                    assert_eq!(
                        *held, 0,
                        "a table map outlived its transaction"
                    );
                }
                if let Some((id, v)) = decoded(data) {
                    assert_eq!((id, v), (1_000 + rows, rows as i64));
                    rows += 1;
                }
            }
            assert_eq!(rows, TRANSACTIONS);
            assert_eq!(parser.table_map_event_by_table_id.len(), 0);
            assert_eq!(parser.table_maps_installed, TRANSACTIONS);
            assert!(
                parser.reusable_table_maps()
                    <= mysql_binlog_connector_rust::binlog_parser::TABLE_MAP_REUSE_MAX
            );
        }

        #[test]
        fn a_repeated_table_map_is_reused_and_a_changed_one_parsed_again() {
            let mut stream = Vec::new();
            for (i, table) in
                ["orders", "orders", "items", "items"].iter().enumerate()
            {
                stream.extend(gtid(true, i as u64 + 1));
                stream.extend(query("shop", "BEGIN"));
                stream.extend(table_map(7, "shop", table));
                stream.extend(write_rows(7, i as i64, true));
                stream.extend(xid(i as u64));
            }
            let mut parser = parser();
            let events = parse_all(&mut parser, stream);
            let maps: Vec<_> = events
                .iter()
                .filter_map(|(d, _)| match d {
                    EventData::TableMap(tm) => Some(tm.clone()),
                    _ => None,
                })
                .collect();
            let names: Vec<_> =
                maps.iter().map(|m| m.table_name.as_str()).collect();
            assert_eq!(names, ["orders", "orders", "items", "items"]);
            // The same bytes give the same parsed map; other bytes under the
            // same table id are parsed afresh.
            assert!(Arc::ptr_eq(&maps[0], &maps[1]));
            assert!(!Arc::ptr_eq(&maps[1], &maps[2]));
            assert!(Arc::ptr_eq(&maps[2], &maps[3]));
            let rows: Vec<_> =
                events.iter().filter_map(|(d, _)| decoded(d)).collect();
            assert_eq!(rows, [(7, 0), (7, 1), (7, 2), (7, 3)]);
            // Reuse never keeps a table map past its transaction.
            assert_eq!(parser.table_map_event_by_table_id.len(), 0);
            assert_eq!(parser.table_maps_installed, 4);
            assert_eq!(parser.reusable_table_maps(), 1);
        }

        #[test]
        fn a_multi_statement_transaction_keeps_every_table_map_until_it_ends() {
            // One transaction: a statement on orders (id 10), a SAVEPOINT
            // (inside the transaction: not a boundary), a statement on
            // items (11) and orders under a second id (12), and a statement
            // that maps items again under its id. Then a second transaction
            // closed by COMMIT (a non-XID engine), and a ROLLBACK.
            let mut s = Vec::new();
            s.extend(gtid(true, 1));
            s.extend(query("shop", "BEGIN"));
            s.extend(table_map(10, "shop", "orders"));
            s.extend(write_rows(10, 1, true));
            s.extend(query("shop", "SAVEPOINT s1"));
            s.extend(table_map(11, "shop", "items"));
            s.extend(table_map(12, "shop", "orders"));
            s.extend(write_rows(11, 2, false));
            s.extend(write_rows(12, 3, true));
            s.extend(query("shop", "ROLLBACK TO SAVEPOINT s1"));
            s.extend(table_map(11, "shop", "items"));
            s.extend(write_rows(11, 4, true));
            s.extend(xid(1));
            s.extend(gtid(true, 2));
            s.extend(query("shop", "BEGIN"));
            s.extend(table_map(13, "shop", "log"));
            s.extend(write_rows(13, 5, true));
            s.extend(query("shop", "COMMIT"));
            s.extend(gtid(true, 3));
            s.extend(query("shop", "BEGIN"));
            s.extend(table_map(14, "shop", "log"));
            s.extend(write_rows(14, 6, true));
            s.extend(query("shop", "ROLLBACK"));
            let events = parse_all(&mut parser(), s);
            let rows: Vec<_> =
                events.iter().filter_map(|(d, _)| decoded(d)).collect();
            assert_eq!(
                rows,
                vec![(10, 1), (11, 2), (12, 3), (11, 4), (13, 5), (14, 6)]
            );
            let held: Vec<usize> = events.iter().map(|(_, h)| *h).collect();
            // GTID BEGIN TM10 R TM-SAVEPOINT TM11 TM12 R R ROLLBACK-TO TM11 R XID
            assert_eq!(&held[..13], &[0, 0, 1, 1, 1, 2, 3, 3, 3, 3, 3, 3, 0]);
            // GTID BEGIN TM13 R COMMIT, GTID BEGIN TM14 R ROLLBACK
            assert_eq!(&held[13..], &[0, 0, 1, 1, 0, 0, 0, 1, 1, 0]);
        }

        #[test]
        fn gtid_off_transactions_keep_table_maps_bounded() {
            // Anonymous GTIDs (gtid_mode OFF): the same boundaries end each
            // transaction: XID, COMMIT, and a DDL outside any transaction.
            let mut s = Vec::new();
            for i in 0..1_000u64 {
                s.extend(gtid(false, 0));
                s.extend(query("shop", "BEGIN"));
                s.extend(table_map(100 + i, "shop", "orders"));
                s.extend(write_rows(100 + i, i as i64, true));
                if i % 2 == 0 {
                    s.extend(xid(i));
                } else {
                    s.extend(query("shop", "COMMIT"));
                }
                s.extend(gtid(false, 0));
                s.extend(query(
                    "shop",
                    "CREATE TABLE IF NOT EXISTS t (id INT)",
                ));
            }
            let mut parser = parser();
            let events = parse_all(&mut parser, s);
            let mut next = 0i64;
            for (data, held) in &events {
                assert!(*held <= 1, "{held} table maps held");
                if let Some((id, v)) = decoded(data) {
                    assert_eq!((id, v), (100 + next as u64, next));
                    next += 1;
                }
            }
            assert_eq!(next, 1_000);
            assert_eq!(parser.table_map_event_by_table_id.len(), 0);
        }

        #[test]
        fn a_compressed_transaction_decodes_with_its_own_table_maps() {
            let mut inner = Vec::new();
            inner.extend(query("shop", "BEGIN"));
            inner.extend(table_map(20, "shop", "orders"));
            inner.extend(table_map(21, "shop", "items"));
            inner.extend(write_rows(20, 1, false));
            inner.extend(write_rows(21, 2, true));
            inner.extend(xid(7));
            let mut s = Vec::new();
            s.extend(gtid(true, 1));
            s.extend(payload(&inner));
            // The next transaction is not compressed and maps its own table.
            s.extend(gtid(true, 2));
            s.extend(query("shop", "BEGIN"));
            s.extend(table_map(22, "shop", "orders"));
            s.extend(write_rows(22, 3, true));
            s.extend(xid(8));
            let mut parser = parser();
            let events = parse_all(&mut parser, s);
            let EventData::TransactionPayload(tp) = &events[1].0 else {
                panic!("a compressed transaction");
            };
            let inner_rows: Vec<_> = tp
                .uncompressed_events
                .iter()
                .filter_map(|(_, d)| decoded(d))
                .collect();
            assert_eq!(inner_rows, vec![(20, 1), (21, 2)]);
            assert_eq!(
                events[1].1, 0,
                "the stream's parser holds none of its maps"
            );
            let rows: Vec<_> =
                events.iter().filter_map(|(d, _)| decoded(d)).collect();
            assert_eq!(rows, vec![(22, 3)]);
            assert_eq!(parser.table_map_event_by_table_id.len(), 0);
        }

        #[test]
        fn rows_without_a_table_map_are_an_error_not_a_panic() {
            // Never mapped.
            let mut stream = Vec::new();
            stream.extend(query("shop", "BEGIN"));
            stream.extend(write_rows(99, 1, true));
            let mut never = parser();
            let mut cursor = Cursor::new(stream);
            never.next(&mut cursor).unwrap();
            assert!(matches!(
                never.next(&mut cursor),
                Err(BinlogError::UnmappedTableId(99))
            ));
            // Mapped in an earlier, committed transaction only.
            let mut stream = Vec::new();
            stream.extend(query("shop", "BEGIN"));
            stream.extend(table_map(5, "shop", "orders"));
            stream.extend(write_rows(5, 1, true));
            stream.extend(xid(1));
            stream.extend(query("shop", "BEGIN"));
            stream.extend(write_rows(5, 2, true));
            let mut later = parser();
            let mut cursor = Cursor::new(stream);
            for _ in 0..5 {
                later.next(&mut cursor).unwrap();
            }
            assert!(matches!(
                later.next(&mut cursor),
                Err(BinlogError::UnmappedTableId(5))
            ));
            // The source fails such a stream closed (no reload, no retry).
            assert!(matches!(
                LoopControl::from_binlog_error(BinlogError::UnmappedTableId(5)),
                LoopControl::Fail(SourceError::Schema { .. })
            ));
        }

        /// A context on a verified lineage, at a transaction boundary, with
        /// no table maps; and a drain for what it emits.
        async fn source() -> (
            RunCtx,
            TableMapEvent,
            tokio::task::JoinHandle<Vec<SourceItem>>,
        ) {
            let (tx, mut rx) = mpsc::channel::<SourceItem>(1024);
            let drain = tokio::spawn(async move {
                let mut items = Vec::new();
                while let Some(item) = rx.recv().await {
                    items.push(item);
                }
                items
            });
            let mut ctx = make_runctx(tx);
            let template = (*ctx.table_map[&TABLE_ID]).clone();
            ctx.table_map.clear();
            with_scope(&mut ctx).await;
            ctx.current_gtid = None;
            ctx.in_explicit_txn = false;
            ctx.mark_transaction_boundary();
            (ctx, template, drain)
        }

        /// A table outside the allow-list (its rows are skipped, its table
        /// map is kept like any other) under `table_id`.
        fn filtered(template: &TableMapEvent, table_id: u64) -> EventData {
            EventData::TableMap(Arc::new(TableMapEvent {
                table_id,
                database_name: "other".to_string(),
                table_name: "audit".to_string(),
                ..template.clone()
            }))
        }

        fn rows(table_id: u64, id: i64) -> EventData {
            EventData::WriteRows(WriteRowsEvent {
                table_id,
                included_columns: vec![true, true],
                rows: vec![RowEvent {
                    column_values: vec![
                        ColumnValue::LongLong(id),
                        ColumnValue::String(b"sku".to_vec()),
                    ],
                }],
            })
        }

        fn gtid_event(gno: u64) -> EventData {
            EventData::Gtid(GtidEvent {
                flags: 0,
                gtid: format!("{UUID}:{gno}"),
                original_commit_us: None,
            })
        }

        fn query_event(sql: &str) -> EventData {
            EventData::Query(QueryEvent {
                thread_id: 1,
                exec_time: 0,
                error_code: 0,
                schema: "other".to_string(),
                query: sql.to_string(),
            })
        }

        #[tokio::test]
        async fn the_source_keeps_table_maps_bounded_across_transactions() {
            const N: u64 = 2_000;
            let (mut ctx, template, drain) = source().await;
            for i in 0..N {
                let table_id = 1_000 + i;
                let events = [
                    gtid_event(6 + i),
                    filtered(&template, table_id),
                    rows(table_id, i as i64),
                    EventData::Xid(XidEvent { xid: i }),
                ];
                for data in events {
                    let commit = matches!(data, EventData::Xid(_));
                    dispatch_event(&mut ctx, &make_header(), data)
                        .await
                        .expect("a committed transaction dispatches");
                    let held = ctx.table_map.len();
                    assert!(held <= 1, "{held} table maps held");
                    if commit {
                        assert_eq!(
                            held, 0,
                            "a table map outlived its transaction"
                        );
                    }
                }
            }
            drop(ctx);
            drain.await.unwrap();
        }

        #[tokio::test]
        async fn the_source_keeps_a_transactions_table_maps_until_its_commit() {
            let (mut ctx, template, drain) = source().await;
            let events = [
                gtid_event(6),
                query_event("BEGIN"),
                filtered(&template, 30),
                rows(30, 1),
                query_event("SAVEPOINT s1"),
                filtered(&template, 31),
                rows(31, 2),
                rows(30, 3),
                EventData::Xid(XidEvent { xid: 1 }),
            ];
            let mut held = Vec::new();
            for data in events {
                dispatch_event(&mut ctx, &make_header(), data)
                    .await
                    .unwrap();
                held.push(ctx.table_map.len());
            }
            assert_eq!(held, vec![0, 0, 1, 1, 1, 2, 2, 2, 0]);
            drop(ctx);
            drain.await.unwrap();
        }

        #[tokio::test]
        async fn rows_without_a_table_map_stop_the_source_and_emit_nothing() {
            let (mut ctx, template, drain) = source().await;
            for data in [gtid_event(6), filtered(&template, 40), rows(40, 1)] {
                dispatch_event(&mut ctx, &make_header(), data)
                    .await
                    .unwrap();
            }
            dispatch_event(
                &mut ctx,
                &make_header(),
                EventData::Xid(XidEvent { xid: 1 }),
            )
            .await
            .unwrap();
            // The next transaction's rows name the committed one's id, with
            // no table map of their own: refused, not skipped.
            let before = ctx.resume_point();
            dispatch_event(&mut ctx, &make_header(), gtid_event(7))
                .await
                .unwrap();
            let refused =
                dispatch_event(&mut ctx, &make_header(), rows(40, 2)).await;
            assert!(
                matches!(&refused, Err(SourceError::Schema { details }) if details.contains("without a table map")),
                "{refused:?}"
            );
            assert_eq!(
                ctx.resume_point(),
                before,
                "the checkpoint did not move"
            );
            drop(ctx);
            let items = drain.await.unwrap();
            assert!(
                !items.iter().any(|i| matches!(i, SourceItem::Event(_))),
                "no row event was emitted"
            );
        }

        #[tokio::test]
        async fn a_reopened_stream_starts_without_the_old_table_maps() {
            let (mut ctx, template, drain) = source().await;
            // Cut inside a transaction, after its table map.
            for data in [gtid_event(6), filtered(&template, 50), rows(50, 1)] {
                dispatch_event(&mut ctx, &make_header(), data)
                    .await
                    .unwrap();
            }
            ctx.parser_table_maps_installed = 9;
            assert_eq!(ctx.table_map.len(), 1);
            ctx.abandon_open_transaction().await.unwrap();
            assert!(ctx.table_map.is_empty());
            assert_eq!(ctx.parser_table_maps_installed, 0);
            // The server sends the whole transaction again, maps first.
            for data in [
                gtid_event(6),
                filtered(&template, 50),
                rows(50, 1),
                EventData::Xid(XidEvent { xid: 1 }),
            ] {
                dispatch_event(&mut ctx, &make_header(), data)
                    .await
                    .unwrap();
            }
            assert!(ctx.table_map.is_empty());
            drop(ctx);
            drain.await.unwrap();
        }

        #[test]
        fn the_table_map_metrics_separate_the_parser_and_the_source() {
            use metrics_util::debugging::{
                DebugValue, DebuggingRecorder, Snapshotter,
            };
            let rec = DebuggingRecorder::new();
            let snap = rec.snapshotter();
            // (gauge, installed) by `map` label.
            type Series = (
                std::collections::BTreeMap<String, f64>,
                std::collections::BTreeMap<String, u64>,
            );
            fn read(snap: &Snapshotter) -> Series {
                let (mut gauges, mut installed) = Series::default();
                for (key, _, _, value) in snap.snapshot().into_vec() {
                    let k = key.key();
                    let map = k
                        .labels()
                        .find(|l| l.key() == "map")
                        .map(|l| l.value().to_string())
                        .unwrap_or_default();
                    match (k.name(), value) {
                        (
                            "deltaforge_mysql_table_maps",
                            DebugValue::Gauge(v),
                        ) => {
                            gauges.insert(map, v.into_inner());
                        }
                        (
                            "deltaforge_mysql_table_maps_installed_total",
                            DebugValue::Counter(n),
                        ) => {
                            installed.insert(map, n);
                        }
                        _ => {}
                    }
                }
                (gauges, installed)
            }
            metrics::with_local_recorder(&rec, || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                rt.block_on(async {
                    let (mut ctx, template, drain) = source().await;
                    for data in [
                        gtid_event(6),
                        filtered(&template, 60),
                        filtered(&template, 61),
                    ] {
                        dispatch_event(&mut ctx, &make_header(), data)
                            .await
                            .unwrap();
                    }
                    let (gauges, installed) = read(&snap);
                    assert_eq!(gauges.get("source"), Some(&2.0));
                    assert_eq!(installed.get("source"), Some(&2));
                    dispatch_event(
                        &mut ctx,
                        &make_header(),
                        EventData::Xid(XidEvent { xid: 1 }),
                    )
                    .await
                    .unwrap();
                    assert_eq!(read(&snap).0.get("source"), Some(&0.0));
                    // Every dispatched event's bytes, in the source's series.
                    let bytes: Vec<_> = snap
                        .snapshot()
                        .into_vec()
                        .into_iter()
                        .filter(|(k, ..)| {
                            k.key().name() == "deltaforge_source_bytes_total"
                        })
                        .map(|(k, _, _, v)| {
                            let labels: Vec<(String, String)> = k
                                .key()
                                .labels()
                                .map(|l| {
                                    (l.key().to_string(), l.value().to_string())
                                })
                                .collect();
                            (labels, v)
                        })
                        .collect();
                    assert_eq!(
                        bytes,
                        vec![(
                            vec![
                                ("pipeline".into(), ctx.pipeline.clone()),
                                ("source".into(), ctx.source_id.clone()),
                            ],
                            DebugValue::Counter(400)
                        )]
                    );
                    // The parser's own series, from the parser's counts.
                    let mut parser = parser();
                    let mut s = Vec::new();
                    s.extend(query("shop", "BEGIN"));
                    s.extend(table_map(70, "shop", "orders"));
                    let events = parse_all(&mut parser, s);
                    note_parser_table_maps(
                        &mut ctx,
                        (
                            parser.table_maps_installed,
                            parser.table_map_event_by_table_id.len(),
                        ),
                        &events[1].0,
                    );
                    let (gauges, installed) = read(&snap);
                    assert_eq!(gauges.get("parser"), Some(&1.0));
                    assert_eq!(installed.get("parser"), Some(&1));
                    assert_eq!(
                        installed.get("source"),
                        Some(&2),
                        "series stay separate"
                    );
                    drop(ctx);
                    drain.await.unwrap();
                });
            });
        }
    }
}

#[cfg(test)]
mod outbox_tests {
    use super::*;
    use std::time::Duration;
    use tokio::sync::mpsc;

    fn item(n: usize) -> SourceItem {
        SourceItem::TxBegin {
            tx_id: n.to_string(),
        }
    }

    fn ids(items: &[SourceItem]) -> Vec<String> {
        items
            .iter()
            .map(|i| match i {
                SourceItem::TxBegin { tx_id } => tx_id.clone(),
                other => panic!("unexpected item {other:?}"),
            })
            .collect()
    }

    fn drain(rx: &mut mpsc::Receiver<SourceItem>) -> Vec<String> {
        let mut got = Vec::new();
        while let Ok(i) = rx.try_recv() {
            got.push(i);
        }
        ids(&got)
    }

    fn numbers(r: std::ops::Range<usize>) -> Vec<String> {
        r.map(|n| n.to_string()).collect()
    }

    /// Held items reach the channel only on a flush, all of them and in
    /// emission order; without holding each goes at once.
    #[tokio::test]
    async fn held_items_go_out_in_order_on_a_flush() {
        let (tx, mut rx) = mpsc::channel(1024);
        let tx: deltaforge_core::SourceTx = tx.into();
        let mut out = Outbox::new();
        assert!(emit(&tx, &mut out, item(0)).await);
        assert_eq!(drain(&mut rx), numbers(0..1));
        out.set_hold(true);
        for n in 1..6 {
            assert!(emit(&tx, &mut out, item(n)).await);
        }
        assert!(drain(&mut rx).is_empty());
        assert!(!out.is_empty());
        assert!(flush(&tx, &mut out).await);
        assert!(out.is_empty());
        assert_eq!(drain(&mut rx), numbers(1..6));
    }

    /// The outbox never holds more than its bound: the item that reaches
    /// it sends everything held, that item included.
    #[tokio::test]
    async fn the_bound_sends_what_is_held() {
        let (tx, mut rx) = mpsc::channel(1024);
        let tx: deltaforge_core::SourceTx = tx.into();
        let mut out = Outbox::new();
        out.set_hold(true);
        for n in 0..OUTBOX_ITEMS - 1 {
            assert!(emit(&tx, &mut out, item(n)).await);
        }
        assert!(drain(&mut rx).is_empty());
        assert!(emit(&tx, &mut out, item(OUTBOX_ITEMS - 1)).await);
        assert!(out.is_empty());
        assert_eq!(drain(&mut rx), numbers(0..OUTBOX_ITEMS));
    }

    /// An item sent at once after holding ends goes after what was held.
    #[tokio::test]
    async fn an_immediate_item_follows_what_was_held() {
        let (tx, mut rx) = mpsc::channel(1024);
        let tx: deltaforge_core::SourceTx = tx.into();
        let mut out = Outbox::new();
        out.set_hold(true);
        assert!(emit(&tx, &mut out, item(0)).await);
        assert!(emit(&tx, &mut out, item(1)).await);
        out.set_hold(false);
        assert!(emit(&tx, &mut out, item(2)).await);
        assert_eq!(drain(&mut rx), numbers(0..3));
    }

    /// A flush interrupted while the channel is full loses and repeats
    /// nothing: the next flush sends the rest, in order.
    #[tokio::test]
    async fn an_interrupted_flush_loses_nothing() {
        let (tx, mut rx) = mpsc::channel(2);
        let tx: deltaforge_core::SourceTx = tx.into();
        let mut out = Outbox::new();
        out.set_hold(true);
        for n in 0..5 {
            assert!(emit(&tx, &mut out, item(n)).await);
        }
        let cut = tokio::time::timeout(
            Duration::from_millis(50),
            flush(&tx, &mut out),
        )
        .await;
        assert!(cut.is_err(), "the full channel holds the flush");
        let mut got = drain(&mut rx);
        assert_eq!(got, numbers(0..2));
        let rest = tokio::spawn(async move {
            let ok = flush(&tx, &mut out).await;
            (ok, out.is_empty())
        });
        while got.len() < 5 {
            match rx.recv().await {
                Some(i) => got.extend(ids(&[i])),
                None => break,
            }
        }
        assert_eq!(rest.await.unwrap(), (true, true));
        assert_eq!(got, numbers(0..5));
    }

    /// A closed channel ends the flush: false, and nothing stays held.
    #[tokio::test]
    async fn a_closed_channel_drops_what_is_held() {
        let (tx, rx) = mpsc::channel(8);
        let tx: deltaforge_core::SourceTx = tx.into();
        drop(rx);
        let mut out = Outbox::new();
        out.set_hold(true);
        assert!(emit(&tx, &mut out, item(0)).await);
        assert!(!flush(&tx, &mut out).await);
        assert!(out.is_empty());
        out.set_hold(false);
        assert!(!emit(&tx, &mut out, item(1)).await);
    }
}
