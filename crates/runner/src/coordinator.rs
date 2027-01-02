//! Pipeline coordinator with batching, delivery, and schema sensing.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use checkpoints::CheckpointStore;
use futures::future::{BoxFuture, join_all};
use metrics::{counter, gauge, histogram};
use o11y::otlp::trace::Trace;
use parking_lot::Mutex;
use tokio::sync::watch;
use tokio::time::{Instant, interval};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};
use uuid::Uuid;

use deltaforge_config::{BatchConfig, CommitPolicy, SchemaSensingConfig};
use deltaforge_core::{
    ArcDynProcessor, ArcDynSink, BatchContext, CheckpointMeta, Event,
    SinkError, SourceItem,
};
use schema_sensing::{ObserveResult, SchemaSensor};

/// Persist/commit the token after the batch is successfully delivered to sinks.
pub type CommitCpFn<Tok> =
    Box<dyn Fn(Tok) -> BoxFuture<'static, Result<()>> + Send + Sync + 'static>;

/// What a sink's barrier commit records (see [`build_barrier_fn`]).
#[derive(Debug, Clone)]
pub enum BarrierCommit {
    /// The barrier's checkpoint, as any committed checkpoint.
    Checkpoint(CheckpointMeta),
    /// A generation start: the sink's stored checkpoint moves into the
    /// generation after the source's local check of it.
    Start(deltaforge_core::GenerationStart),
}

/// A per-sink barrier commit function.
pub type BarrierCpFn = Box<
    dyn Fn(BarrierCommit) -> BoxFuture<'static, Result<()>>
        + Send
        + Sync
        + 'static,
>;

pub struct ProcessedBatch<Tok> {
    pub events: Vec<Event>,
    pub last_checkpoint: Option<Tok>,
}

/// Process a *mutable* batch of events (can modify/duplicate/drop).
/// Takes ownership of the current batch Vec and returns the processed Vec.
pub type ProcessBatchFn<Tok> = Arc<
    dyn Fn(Vec<Event>) -> BoxFuture<'static, Result<ProcessedBatch<Tok>>>
        + Send
        + Sync
        + 'static,
>;

/// During accumulation, we own a mutable Vec<Event>.
///
/// `committed_len`/`committed_bytes` track the prefix of `raw` that forms whole
/// transactions (or standalone boundary events) and is therefore safe to flush.
/// Anything past that prefix is an open transaction whose commit marker has not
/// arrived yet; it must never be flushed or checkpointed on its own.
struct BuildingBatch {
    started_at: Instant,
    raw: Vec<Event>,
    bytes: usize,
    committed_len: usize,
    committed_bytes: usize,
    /// The batch's last committed source boundary: its resume checkpoint and the
    /// durable watermark for the SAME source state, carried together (never
    /// re-derived) into the delivery context. It is the single watermark
    /// authority. `None` for non-durable / no-boundary batches.
    boundary: Option<deltaforge_core::SourceBoundary>,
    /// Set when the batch is a piece of a split source transaction.
    piece: Option<deltaforge_core::Piece>,
    /// Whether the approaching-cap warning has already fired for the currently-open
    /// transaction (per dimension), so it is emitted at most once per transaction.
    /// Reset when the open region closes at a boundary.
    approaching_events_warned: bool,
    approaching_bytes_warned: bool,
}

impl BuildingBatch {
    fn with_capacity(cap: usize) -> Self {
        Self {
            started_at: Instant::now(),
            raw: Vec::with_capacity(cap),
            bytes: 0,
            committed_len: 0,
            committed_bytes: 0,
            boundary: None,
            piece: None,
            approaching_events_warned: false,
            approaching_bytes_warned: false,
        }
    }

    /// Reset the per-open-transaction approaching-cap warning flags. Called when the
    /// open region closes at a boundary, so the next transaction warns afresh.
    fn reset_approaching_warnings(&mut self) {
        self.approaching_events_warned = false;
        self.approaching_bytes_warned = false;
    }

    /// Number of events in the currently-open (uncommitted) transaction.
    fn open_events(&self) -> usize {
        self.raw.len() - self.committed_len
    }

    /// Decoded memory accumulated for the currently-open transaction.
    fn open_bytes(&self) -> usize {
        self.bytes - self.committed_bytes
    }

    /// True while events past the last committed boundary await their marker.
    fn mid_tx(&self) -> bool {
        self.raw.len() > self.committed_len
    }
}

/// Which per-transaction cap a source transaction breached.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OversizedLimit {
    Events,
    Bytes,
    Both,
}

impl std::fmt::Display for OversizedLimit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            OversizedLimit::Events => "events",
            OversizedLimit::Bytes => "bytes",
            OversizedLimit::Both => "events+bytes",
        })
    }
}

/// A single source transaction exceeded a configured accumulation cap. Internal
/// (no tx id); the run loop turns this into an [`OversizedTxError`] with full
/// context.
#[derive(Debug, Clone, Copy)]
struct OversizedTx {
    events: usize,
    bytes: usize,
    exceeded: OversizedLimit,
}

/// Fatal, typed error for `oversized_tx: Fail`: a source transaction exceeded its
/// configured per-transaction cap. Carries structured context - the transaction id,
/// observed events/bytes, the configured event/byte limits, and which limit was
/// exceeded - so callers match on fields instead of parsing the message. The
/// transaction is replayed whole on restart.
#[derive(Debug, Clone, thiserror::Error)]
#[error(
    "source transaction {tx_id} exceeds its size cap ({exceeded}): observed \
     {observed_events} events / {observed_bytes} bytes against limits \
     {max_tx_events} events / {max_tx_bytes} bytes; oversized_tx policy is Fail - \
     reduce the transaction at the source or raise max_tx_events/max_tx_bytes, then \
     restart to replay the whole transaction"
)]
pub struct OversizedTxError {
    pub tx_id: String,
    pub observed_events: usize,
    pub observed_bytes: usize,
    pub max_tx_events: usize,
    pub max_tx_bytes: usize,
    pub exceeded: OversizedLimit,
}

/// Append one transactional event to the open transaction, enforcing the hard
/// per-transaction caps (the `oversized_tx` safety valve). Never splits: the
/// event is always buffered; an `Err` signals the caps were breached and the
/// caller must fail the pipeline (`OversizedTxPolicy::Fail`).
fn push_tx_event(
    b: &mut BuildingBatch,
    ev: Event,
    max_tx_events: usize,
    max_tx_bytes: usize,
    replay_on: bool,
) -> Result<(), OversizedTx> {
    b.bytes += held_size(&ev, replay_on);
    b.raw.push(ev);
    let events = b.open_events();
    let bytes = b.open_bytes();
    let over_events = events > max_tx_events;
    let over_bytes = bytes > max_tx_bytes;
    if over_events || over_bytes {
        let exceeded = match (over_events, over_bytes) {
            (true, true) => OversizedLimit::Both,
            (true, false) => OversizedLimit::Events,
            (false, true) => OversizedLimit::Bytes,
            (false, false) => unreachable!(),
        };
        return Err(OversizedTx {
            events,
            bytes,
            exceeded,
        });
    }
    Ok(())
}

/// Mark an event as part of a transaction delivered in pieces.
fn mark_split(ev: &mut Event) {
    if let Some(t) = ev.transaction.as_mut() {
        t.split = true;
    }
}

/// The open transaction just passed its cap with `oversized_tx: split`:
/// mark its buffered rows and cut the batch before its last row, which
/// stays in the new batch (so the last piece always holds a row for the
/// commit boundary). Returns what to deliver, in order: the whole
/// transactions buffered before it (with their boundary), if any, as a
/// batch of their own, and the transaction's rows so far (none of them
/// carries a boundary, so that piece checkpoints at most at the boundary
/// before the transaction). The whole transactions are never in a piece:
/// an exactly-once sink holds a piece in an open transaction, so their
/// checkpoint must not ride with it.
fn begin_split(
    b: &mut BuildingBatch,
    max_events: usize,
) -> (Option<BuildingBatch>, BuildingBatch) {
    let start = b.committed_len;
    for ev in &mut b.raw[start..] {
        mark_split(ev);
    }
    let last = b.raw.pop().expect("the event that passed the cap");
    b.bytes -= event_size_hint(&last);
    let mut whole =
        std::mem::replace(b, BuildingBatch::with_capacity(max_events));
    b.bytes += event_size_hint(&last);
    b.raw.push(last);
    let mut piece = BuildingBatch::with_capacity(max_events);
    piece.raw = whole.raw.split_off(start);
    piece.bytes = whole.bytes - whole.committed_bytes;
    piece.started_at = whole.started_at;
    whole.bytes = whole.committed_bytes;
    let whole = (!whole.raw.is_empty()).then_some(whole);
    (whole, piece)
}

/// The transactions whose end (`tx_end`) is among `events`, before
/// processors run: see [`restore_tx_ends`].
pub(crate) fn ending_transactions(events: &[Event]) -> Vec<String> {
    events
        .iter()
        .filter(|e| e.tx_end)
        .filter_map(|e| e.transaction.as_ref().map(|t| t.id.clone()))
        .collect()
}

/// After processors: each of `ending` that lost its end (a processor
/// dropped its last row) ends at its last remaining event.
pub(crate) fn restore_tx_ends(events: &mut [Event], ending: &[String]) {
    for tx_id in ending {
        let marked = events.iter().any(|e| {
            e.tx_end && e.transaction.as_ref().is_some_and(|t| &t.id == tx_id)
        });
        if !marked {
            mark_tx_end(events, tx_id);
        }
    }
}

/// Mark the last event of transaction `tx_id` in `events` as its end
/// (`tx_end`). A transaction delivered in pieces keeps its last row in the
/// last piece, still buffered at its commit.
fn mark_tx_end(events: &mut [Event], tx_id: &str) {
    if let Some(last) = events
        .iter_mut()
        .rev()
        .find(|e| e.transaction.as_ref().is_some_and(|t| t.id == tx_id))
    {
        last.tx_end = true;
    }
}

/// `piece`'s rows as batches of at most `max_events` rows and `max_bytes`
/// (a single row larger than `max_bytes` is a batch of its own), in order.
fn cut_pieces(
    piece: &mut BuildingBatch,
    max_events: usize,
    max_bytes: usize,
) -> Vec<BuildingBatch> {
    let mut out = Vec::new();
    let mut cur = BuildingBatch::with_capacity(max_events);
    cur.started_at = piece.started_at;
    for ev in std::mem::take(&mut piece.raw) {
        let size = event_size_hint(&ev);
        if !cur.raw.is_empty()
            && (cur.raw.len() >= max_events || cur.bytes + size > max_bytes)
        {
            let started = cur.started_at;
            out.push(std::mem::replace(
                &mut cur,
                BuildingBatch::with_capacity(max_events),
            ));
            cur.started_at = started;
        }
        cur.bytes += size;
        cur.raw.push(ev);
    }
    if !cur.raw.is_empty() {
        out.push(cur);
    }
    out
}

/// Close the open transaction at a commit marker. The boundary `checkpoint`
/// (the commit record's position) is stamped onto the batch's last event so the
/// batch checkpoints at the boundary rather than at the last data row. For an
/// empty or fully source-filtered transaction (no new events since the last
/// boundary) the checkpoint is advanced onto the prior boundary event when one
/// exists; otherwise the next transaction covers it. Returns whether the
/// transaction contributed events.
fn close_tx(
    b: &mut BuildingBatch,
    boundary: deltaforge_core::SourceBoundary,
) -> bool {
    let had_events = b.mid_tx();
    // The whole boundary (checkpoint + watermark, from one source state) becomes
    // the batch boundary and is stamped on the last event for resume.
    b.boundary = Some(boundary.clone());
    if let Some(last) = b.raw.last_mut() {
        last.set_boundary(boundary);
    }
    b.committed_len = b.raw.len();
    b.committed_bytes = b.bytes;
    b.reset_approaching_warnings();
    had_events
}

/// Apply a data-less boundary (a [`SourceItem::Boundary`], e.g. snapshot
/// completion) to the batch: it becomes the batch boundary and the whole batch is
/// a committed prefix. Boundaries only arrive between transactions/standalone
/// rows, never mid-transaction.
fn close_boundary(
    b: &mut BuildingBatch,
    boundary: deltaforge_core::SourceBoundary,
) {
    b.boundary = Some(boundary);
    b.committed_len = b.raw.len();
    b.committed_bytes = b.bytes;
    b.reset_approaching_warnings();
}

/// Record that a standalone (non-transactional) event is its own boundary. Its
/// source boundary (checkpoint + watermark, set atomically at the source via
/// `Event::set_boundary`) becomes the batch boundary, so a non-GTID CDC row or
/// snapshot row carries a boundary exactly like a commit marker does. The latest
/// boundary wins; an event without one leaves the current boundary untouched.
fn commit_standalone(b: &mut BuildingBatch) {
    b.committed_len = b.raw.len();
    b.committed_bytes = b.bytes;
    b.reset_approaching_warnings();
    if let Some(bd) = b.raw.last().and_then(|e| e.boundary.clone()) {
        b.boundary = Some(bd);
    }
}

/// Without transaction-aligned batching, a commit marker. Soft limits split
/// transactions here, so rows of this one may already have flushed, each
/// checkpointed at the boundary before the transaction. The commit boundary
/// is the position after all of them: it rides on the last buffered event,
/// or - nothing buffered - waits in the batch as a commit-only batch, which
/// is delivered in order behind every earlier batch. Consecutive commit-only
/// boundaries coalesce (the latest wins).
fn legacy_commit(
    b: &mut BuildingBatch,
    boundary: deltaforge_core::SourceBoundary,
) {
    match b.raw.last_mut() {
        Some(last) => last.set_boundary(boundary),
        None => b.boundary = Some(boundary),
    }
}

/// A batch holding only a commit boundary (no rows).
fn is_commit_only(b: &BuildingBatch) -> bool {
    b.raw.is_empty() && b.boundary.is_some()
}

/// A flush is due when the whole-transaction prefix has reached the soft size
/// limits. Only ever evaluated at a boundary, so it never splits a transaction.
fn soft_limit_reached(
    b: &BuildingBatch,
    max_events: usize,
    max_bytes: usize,
) -> bool {
    b.committed_len >= max_events || b.committed_bytes >= max_bytes
}

/// Drop any open (uncommitted) transaction suffix, keeping only whole
/// transactions. Used on shutdown/cancel: a transaction with no commit marker
/// was never durable at the source and is replayed on restart. Returns the
/// batch only if whole transactions remain to flush.
/// Drop the open (uncommitted) transaction's events from the batch: the source
/// abandoned it and sends it again in full. The committed prefix is kept.
fn abandon_open_tx(b: &mut BuildingBatch) -> usize {
    let dropped = b.open_events();
    b.raw.truncate(b.committed_len);
    b.bytes = b.committed_bytes;
    b.reset_approaching_warnings();
    dropped
}

fn keep_whole_txs(mut b: BuildingBatch) -> Option<BuildingBatch> {
    b.raw.truncate(b.committed_len);
    b.bytes = b.committed_bytes;
    if b.raw.is_empty() { None } else { Some(b) }
}

/// Prepare the in-flight batch for a terminal flush (cancel / source-closed /
/// disconnect). In tx-aligned mode any uncommitted partial transaction is
/// discarded - it was never durable at the source, so its checkpoint must not
/// advance and it replays whole on restart. The discard is recorded so an
/// operator can see it happened. Returns the remainder to flush, if any.
///
/// A rolled-back transaction needs no special handling here: MySQL binlog and
/// PostgreSQL logical replication only stream committed transactions, so the
/// coordinator never sees aborted events - an in-progress suffix at shutdown is
/// simply a transaction whose commit had not yet been read.
fn finalize_batch(
    b: BuildingBatch,
    respect_source_tx: bool,
    pipeline: &str,
) -> Option<BuildingBatch> {
    if !respect_source_tx {
        // A pending commit-only batch is delivered too: its boundary is
        // the resume position after rows already delivered.
        return if b.raw.is_empty() && b.boundary.is_none() {
            None
        } else {
            Some(b)
        };
    }
    let discarded = b.raw.len() - b.committed_len;
    if discarded > 0 {
        warn!(
            pipeline = %pipeline,
            discarded_events = discarded,
            "discarding uncommitted partial transaction; it replays from the \
             prior committed boundary on restart"
        );
        counter!(
            "deltaforge_discarded_partial_tx_events_total",
            "pipeline" => pipeline.to_string(),
        )
        .increment(discarded as u64);
    }
    keep_whole_txs(b)
}

/// Item sent from the accumulation loop to the delivery task.
/// A batch whose processors have run, ready for delivery.
struct Processed<Tok> {
    processed: ProcessedBatch<Tok>,
    /// Non-aligned batching: a commit-only batch's commit boundary.
    commit_only_cp: Option<CheckpointMeta>,
    /// The batch's source boundary (its delivery context).
    boundary: Option<deltaforge_core::SourceBoundary>,
    /// The batch's piece of a split source transaction, if it is one.
    piece: Option<deltaforge_core::Piece>,
    reason: &'static str,
    /// The batch's trace (`pipeline.batch`); empty unless exported.
    trace: Trace,
}

/// The wall-clock time of `at` (span timestamps are wall-clock).
fn wall(at: Instant) -> std::time::SystemTime {
    std::time::SystemTime::now() - at.elapsed()
}

/// When a batch started: its first event's receive time, else when the
/// batch was opened.
fn batch_start(b: &BuildingBatch) -> std::time::SystemTime {
    b.raw
        .first()
        .map(|e| e.received_at_ms)
        .filter(|&ms| ms > 0)
        .map(|ms| std::time::UNIX_EPOCH + Duration::from_millis(ms as u64))
        .unwrap_or_else(|| wall(b.started_at))
}

/// A delivery item with its processors run: a barrier, or a processed
/// batch (or why processing failed).
enum Staged<Tok> {
    Barrier(deltaforge_core::Barrier),
    Batch(Result<Processed<Tok>>),
}

/// What the accumulation loop carries across source items besides the
/// building batch: transaction tracking, the replay capture of the open
/// commit unit, and the batch limits.
struct Accumulator {
    tx_tracker: TxTracker,
    replay_on: bool,
    /// Replay capture accumulator: raw pre-processing events for the
    /// currently-open commit unit. Separate from batching, so it spans
    /// soft-limit flushes; closed at a boundary, discarded (dropped) on
    /// cancel/shutdown/error before a boundary.
    capture_accum: Vec<Event>,
    /// Where the open transaction's events start in `capture_accum`.
    capture_tx_start: usize,
    /// Full boundary record of the last commit unit actually captured. Used
    /// to distinguish a genuine data-less boundary (worth capturing) from a
    /// redundant snapshot-completion marker that repeats the already-captured
    /// boundary.
    last_captured_boundary:
        Option<deltaforge_core::replay::SourceBoundaryRecord>,
    respect_source_tx: bool,
    max_events: usize,
    max_bytes: usize,
    max_tx_events: usize,
    max_tx_bytes: usize,
    /// `oversized_tx: split` (never with replay capture).
    split_oversized: bool,
    /// The open transaction is above its cap and is delivered in pieces.
    split: Option<SplitState>,
}

/// The source transaction being delivered in pieces.
struct SplitState {
    tx_id: String,
    /// The index the next piece gets.
    next_index: u32,
}

impl SplitState {
    /// Label the next piece.
    fn next(&mut self, last: bool) -> deltaforge_core::Piece {
        let piece = deltaforge_core::Piece {
            tx_id: self.tx_id.clone(),
            index: self.next_index,
            last,
        };
        self.next_index += 1;
        piece
    }
}

struct DeliveryItem {
    batch: BuildingBatch,
    reason: &'static str,
    /// When the batch was cut (the end of its `source.batch` span).
    cut_at: Instant,
    /// A checkpoint barrier, delivered instead of the (empty) batch.
    barrier: Option<deltaforge_core::Barrier>,
}

/// After processing, freeze as Arc<[Event]> for zero-copy sharing.
#[derive(Debug)]
#[allow(dead_code)]
struct FrozenBatch {
    id: Uuid,
    events: Arc<[Event]>,
    bytes: usize,
}

fn event_size_hint(ev: &Event) -> usize {
    ev.size_bytes
}

/// The memory a held event takes: twice its size with replay capture on,
/// which keeps a copy of each event until its commit, so the byte caps
/// keep meaning memory.
fn held_size(ev: &Event, replay_on: bool) -> usize {
    event_size_hint(ev) * if replay_on { 2 } else { 1 }
}

fn is_tx_boundary(ev: &Event) -> bool {
    ev.tx_end
}

/// Push one event into the building batch. If the batch would exceed limits,
/// split it first and return the full batch for delivery.
fn check_and_split(
    b: &mut BuildingBatch,
    ev: Event,
    max_events: usize,
    max_bytes: usize,
) -> Option<BuildingBatch> {
    let would_exceed_events = b.raw.len() >= max_events;
    let would_exceed_bytes = b.bytes + event_size_hint(&ev) >= max_bytes;
    let limit_hit = would_exceed_events || would_exceed_bytes;
    let boundary = is_tx_boundary(&ev);

    let flush = if (!b.raw.is_empty() || !boundary) && limit_hit {
        Some(std::mem::replace(
            b,
            BuildingBatch::with_capacity(max_events),
        ))
    } else {
        None
    };

    b.bytes += event_size_hint(&ev);
    b.raw.push(ev);
    flush
}

/// Emit an approaching-limit warning + metric once, as the open transaction
/// crosses 80% of the event cap. Fires on the exact count so it logs once per
/// oversized-approaching transaction rather than on every subsequent event.
fn maybe_warn_approaching(
    b: &mut BuildingBatch,
    max_tx_events: usize,
    max_tx_bytes: usize,
    pipeline: &str,
) {
    // Warn (once per open transaction, per dimension) when the open transaction
    // reaches 80% of a cap, so operators see it coming before the fail-closed cut.
    let events_threshold = (max_tx_events.saturating_mul(8) / 10).max(1);
    if !b.approaching_events_warned && b.open_events() >= events_threshold {
        b.approaching_events_warned = true;
        warn!(
            pipeline = %pipeline,
            open_events = b.open_events(),
            max_tx_events,
            "source transaction approaching the event cap"
        );
        counter!(
            "deltaforge_tx_approaching_limit_total",
            "pipeline" => pipeline.to_string(),
            "limit" => "events",
        )
        .increment(1);
    }

    let bytes_threshold = (max_tx_bytes.saturating_mul(8) / 10).max(1);
    if !b.approaching_bytes_warned && b.open_bytes() >= bytes_threshold {
        b.approaching_bytes_warned = true;
        warn!(
            pipeline = %pipeline,
            open_bytes = b.open_bytes(),
            max_tx_bytes,
            "source transaction approaching the byte cap"
        );
        counter!(
            "deltaforge_tx_approaching_limit_total",
            "pipeline" => pipeline.to_string(),
            "limit" => "bytes",
        )
        .increment(1);
    }
}

/// A violation of the source→coordinator transaction protocol. Any of these is
/// fatal: a wrong or stale marker must never close a transaction or advance a
/// checkpoint, so the coordinator fails closed and the source replays from the
/// last committed boundary.
#[derive(Debug, thiserror::Error)]
pub enum TxProtocolError {
    #[error(
        "transaction {new} began while transaction {active} was still open"
    )]
    NestedBegin { active: String, new: String },
    #[error(
        "event for transaction {event_tx} arrived with no open transaction"
    )]
    EventWithoutBegin { event_tx: String },
    #[error(
        "event for transaction {event_tx} arrived while transaction {active} \
         was open"
    )]
    EventTxMismatch { active: String, event_tx: String },
    #[error(
        "commit marker for transaction {marker} does not match the open \
         transaction {active}"
    )]
    CommitMismatch { active: String, marker: String },
    #[error(
        "commit marker for transaction {marker} with no open transaction \
         (duplicate or unknown commit)"
    )]
    CommitWithoutBegin { marker: String },
    #[error(
        "standalone (non-transactional) event arrived while transaction {active} \
         was still open"
    )]
    StandaloneEventInTx { active: String },
    #[error(
        "abort marker for transaction {marker} does not match the open \
         transaction {active:?}"
    )]
    AbortMismatch {
        active: Option<String>,
        marker: String,
    },
}

/// A sink's delivery error, kept with the sink's id so the failure that stops
/// the pipeline can be attributed and classified (its incident draft, if any,
/// travels inside `error`).
#[derive(Debug, thiserror::Error)]
#[error("sink {sink_id} delivery failed ({kind})", kind = error.kind())]
pub struct SinkDeliveryError {
    pub sink_id: String,
    #[source]
    pub error: SinkError,
}

/// Enforces the source transaction protocol on the marker/event stream: a single
/// transaction is open at a time, its events carry its id, and only its own
/// commit marker (exactly once) closes it. This is the locked invariant that a
/// wrong or stale marker cannot advance a checkpoint.
#[derive(Default)]
struct TxTracker {
    active: Option<String>,
}

impl TxTracker {
    /// The currently open transaction id, if any.
    fn active(&self) -> Option<&str> {
        self.active.as_deref()
    }

    /// A `TxBegin` opens a transaction. Only one may be open at a time.
    fn begin(&mut self, tx_id: &str) -> Result<(), TxProtocolError> {
        if let Some(active) = &self.active {
            return Err(TxProtocolError::NestedBegin {
                active: active.clone(),
                new: tx_id.to_string(),
            });
        }
        self.active = Some(tx_id.to_string());
        Ok(())
    }

    /// A transactional event must belong to the open transaction. Standalone
    /// (non-transactional, e.g. snapshot) events are not tracked.
    fn observe_event(&self, ev: &Event) -> Result<(), TxProtocolError> {
        match &ev.transaction {
            Some(txn) => match &self.active {
                None => Err(TxProtocolError::EventWithoutBegin {
                    event_tx: txn.id.clone(),
                }),
                Some(active) if *active != txn.id => {
                    Err(TxProtocolError::EventTxMismatch {
                        active: active.clone(),
                        event_tx: txn.id.clone(),
                    })
                }
                _ => Ok(()),
            },
            // A non-transactional event while a transaction is open would be
            // committed as a standalone boundary and could split the open
            // transaction. Fail closed instead.
            None => match &self.active {
                Some(active) => Err(TxProtocolError::StandaloneEventInTx {
                    active: active.clone(),
                }),
                None => Ok(()),
            },
        }
    }

    /// A `TxCommit` closes the open transaction and must match it. A commit with
    /// no open transaction is a duplicate or unknown commit - rejected so it
    /// cannot advance the checkpoint twice.
    /// A `TxAbort` abandons the open transaction; it must name it.
    fn abort(&mut self, tx_id: &str) -> Result<(), TxProtocolError> {
        if self.active.as_deref() != Some(tx_id) {
            return Err(TxProtocolError::AbortMismatch {
                active: self.active.clone(),
                marker: tx_id.to_string(),
            });
        }
        self.active = None;
        Ok(())
    }

    fn commit(&mut self, tx_id: &str) -> Result<(), TxProtocolError> {
        match &self.active {
            None => Err(TxProtocolError::CommitWithoutBegin {
                marker: tx_id.to_string(),
            }),
            Some(active) if active != tx_id => {
                Err(TxProtocolError::CommitMismatch {
                    active: active.clone(),
                    marker: tx_id.to_string(),
                })
            }
            _ => {
                self.active = None;
                Ok(())
            }
        }
    }
}

/// Send a completed batch to the delivery task. Returns Err if the delivery
/// task has stopped (e.g. due to a sink error).
/// Whether a building batch may be delivered now: in tx-aligned mode it
/// holds whole transactions only (none open, no open snapshot chunk);
/// otherwise anything, or a commit-only batch.
fn flushable(b: &BuildingBatch, respect_source_tx: bool) -> bool {
    if respect_source_tx {
        // Whole transactions only; a batch of no rows with a boundary (an
        // empty or fully filtered transaction, a row-less boundary) too.
        (b.committed_len > 0 || is_commit_only(b)) && !b.mid_tx()
    } else {
        !b.raw.is_empty() || is_commit_only(b)
    }
}

/// What one turn of the accumulation loop waited for. Held only for the
/// turn: boxing the item would allocate on every turn under load.
#[allow(clippy::large_enum_variant)]
enum Step {
    Cancelled,
    Tick,
    /// A pause change; `true` when the pause channel closed.
    Paused(bool),
    /// The next source item (`None`: the source ended).
    Item(Option<SourceItem>),
    /// A drained batch was flushed, a delivery finished or the flush
    /// interval ended: check again.
    Recheck,
}

/// The drained path, entered when a batch of whole units meets an empty
/// input. With nothing being delivered and the flush interval since the
/// previous drained flush elapsed, the batch goes to delivery at once.
/// Otherwise the turn also waits for the end of the delivery in flight
/// (registered before `inflight` is read, so one finishing in between still
/// wakes it) or of the interval; an item arriving wakes it through `recv`.
#[allow(clippy::too_many_arguments)]
async fn drained_step(
    building: &mut Option<BuildingBatch>,
    last_drained: &mut Option<Instant>,
    min_flush_interval: Duration,
    deliver_tx: &tokio::sync::mpsc::Sender<DeliveryItem>,
    inflight: &std::sync::atomic::AtomicUsize,
    drained: &tokio::sync::Notify,
    cancel: &CancellationToken,
    ticker: &mut tokio::time::Interval,
    pause_rx: &mut watch::Receiver<PauseState>,
    event_rx: &mut deltaforge_core::SourceRx,
) -> Result<Step> {
    let delivery_done = drained.notified();
    tokio::pin!(delivery_done);
    delivery_done.as_mut().enable();
    let mut hold_until = None;
    if inflight.load(std::sync::atomic::Ordering::SeqCst) == 0 {
        let now = Instant::now();
        match last_drained.map(|t| t + min_flush_interval) {
            Some(at) if at > now => hold_until = Some(at),
            _ => {
                let b = building.take().expect("a flushable batch");
                send_to_delivery(deliver_tx, inflight, b, "drained").await?;
                *last_drained = Some(now);
                return Ok(Step::Recheck);
            }
        }
    }
    let hold = async {
        match hold_until {
            Some(at) => tokio::time::sleep_until(at).await,
            None => std::future::pending().await,
        }
    };
    Ok(tokio::select! {
        _ = cancel.cancelled() => Step::Cancelled,
        _ = delivery_done => Step::Recheck,
        _ = hold => Step::Recheck,
        _ = ticker.tick() => Step::Tick,
        changed = pause_rx.changed() => Step::Paused(changed.is_err()),
        maybe_ev = event_rx.recv() => Step::Item(maybe_ev),
    })
}

async fn send_to_delivery(
    tx: &tokio::sync::mpsc::Sender<DeliveryItem>,
    inflight: &std::sync::atomic::AtomicUsize,
    batch: BuildingBatch,
    reason: &'static str,
) -> Result<()> {
    // Count the item as in-flight before it enters the channel; the delivery task
    // decrements once it has processed it. The quiesce barrier waits for this to reach 0.
    inflight.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    if tx
        .send(DeliveryItem {
            batch,
            reason,
            cut_at: Instant::now(),
            barrier: None,
        })
        .await
        .is_err()
    {
        inflight.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
        return Err(anyhow::anyhow!("delivery task stopped unexpectedly"));
    }
    Ok(())
}

/// Deliver a checkpoint barrier: first the pending batch (if it carries
/// anything), then the barrier itself, in order behind every earlier batch.
async fn send_barrier_to_delivery(
    tx: &tokio::sync::mpsc::Sender<DeliveryItem>,
    inflight: &std::sync::atomic::AtomicUsize,
    pending: BuildingBatch,
    barrier: deltaforge_core::Barrier,
) -> Result<()> {
    if !pending.raw.is_empty() || pending.boundary.is_some() {
        send_to_delivery(tx, inflight, pending, "barrier").await?;
    }
    inflight.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    if tx
        .send(DeliveryItem {
            batch: BuildingBatch::with_capacity(0),
            reason: "barrier",
            cut_at: Instant::now(),
            barrier: Some(barrier),
        })
        .await
        .is_err()
    {
        inflight.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
        return Err(anyhow::anyhow!("delivery task stopped unexpectedly"));
    }
    Ok(())
}

fn policy_satisfied(
    policy: &Option<CommitPolicy>,
    total_sinks: usize,
    required_total: usize,
    required_acks: usize,
    total_acks: usize,
) -> bool {
    match policy.as_ref().unwrap_or(&CommitPolicy::Required) {
        // `All` means *every* sink acked - required and optional alike. It must
        // compare against the total sink count, not the required count (else a
        // pipeline with any optional sink could never satisfy `All`, and a
        // *failed* optional sink would spuriously satisfy it).
        CommitPolicy::All => total_acks == total_sinks,
        CommitPolicy::Required => required_acks == required_total,
        CommitPolicy::Quorum { quorum } => total_acks >= *quorum,
    }
}

/// Validate a commit policy against the number of sinks in the pipeline.
/// Rejects impossible quorum configurations before the pipeline starts, so an
/// operator gets an actionable error instead of a pipeline that can never
/// commit.
pub fn validate_commit_policy(
    policy: &Option<CommitPolicy>,
    sink_count: usize,
) -> Result<(), String> {
    if let Some(CommitPolicy::Quorum { quorum }) = policy.as_ref() {
        if *quorum == 0 {
            return Err("commit_policy quorum must be >= 1".to_string());
        }
        if *quorum > sink_count {
            return Err(format!(
                "commit_policy quorum {quorum} exceeds sink count {sink_count}"
            ));
        }
    }
    Ok(())
}

fn is_sink_required(sink: &ArcDynSink) -> bool {
    sink.required()
}

/// Schema sensing state, wrapped for interior mutability.
pub struct SchemaSensorState {
    sensor: Mutex<SchemaSensor>,
    /// Events offered to sensing; the sampling decision is one per event.
    events_seen: std::sync::atomic::AtomicU64,
    config: SchemaSensingConfig,
    /// The highest commit version of the events offered: a version
    /// promoted now applies from the next one on.
    last_commit_version: std::sync::atomic::AtomicU64,
    /// Where promoted versions are kept (absent: promotion unavailable).
    promoted: Option<crate::promoted_store::PromotedStore>,
    /// The encoders' copy of them, refreshed at each promotion.
    promoted_cache: Option<Arc<crate::promoted_store::PromotedCache>>,
    /// The bound past every commit version the sinks acknowledged (their
    /// stored checkpoints): a promotion starts at or past it.
    delivered: Option<DeliveredVersion>,
    /// Closed when the pipeline is deleted: a promotion holds it shared for
    /// its whole write, and the delete waits for them before it removes
    /// the promoted schemas.
    promotions: tokio::sync::RwLock<bool>,
    /// Held shared while a batch is sensed, exclusively while a promotion
    /// takes its start and makes the stored version visible to encoders.
    sensing: tokio::sync::RwLock<()>,
    /// The automatic policy's last check, and the candidates it promoted.
    auto: Mutex<AutoPromotion>,
    /// How often the automatic policy looks for stable candidates.
    auto_every: Duration,
    /// Schema change records (design 5.5), when the pipeline keeps them.
    changes: Option<Arc<crate::sensing_changes::ChangeTracker>>,
}

/// Reads the bound past every commit version the sinks acknowledged.
pub type DeliveredVersion = Arc<
    dyn Fn() -> futures::future::BoxFuture<'static, anyhow::Result<Option<u64>>>
        + Send
        + Sync,
>;

/// The automatic promotion policy's state.
#[derive(Default)]
struct AutoPromotion {
    checked: Option<Instant>,
    /// Key and the fingerprint of the schema last promoted for it.
    promoted: HashMap<String, String>,
}

/// How often the automatic policy looks for stable candidates.
const AUTO_PROMOTION_EVERY: Duration = Duration::from_secs(10);

impl SchemaSensorState {
    pub fn new(config: SchemaSensingConfig) -> Self {
        Self::with_table_metrics(
            config,
            Arc::new(deltaforge_core::table_metrics::TableMetrics::disabled(
                "",
            )),
        )
    }

    /// Sensing whose metrics report under `tables`' pipeline and policy.
    pub fn with_table_metrics(
        config: SchemaSensingConfig,
        tables: Arc<deltaforge_core::table_metrics::TableMetrics>,
    ) -> Self {
        Self {
            sensor: Mutex::new(
                SchemaSensor::new(config.clone()).with_table_metrics(tables),
            ),
            events_seen: std::sync::atomic::AtomicU64::new(0),
            config,
            last_commit_version: std::sync::atomic::AtomicU64::new(0),
            promoted: None,
            promoted_cache: None,
            delivered: None,
            promotions: tokio::sync::RwLock::new(false),
            sensing: tokio::sync::RwLock::new(()),
            auto: Mutex::new(AutoPromotion::default()),
            auto_every: AUTO_PROMOTION_EVERY,
            changes: None,
        }
    }

    /// Promoted versions are kept in `store`.
    pub fn with_promoted_store(
        mut self,
        store: crate::promoted_store::PromotedStore,
    ) -> Self {
        self.promoted = Some(store);
        self
    }

    /// The encoders' copy of the promoted versions, refreshed at each
    /// promotion.
    pub fn with_promoted_cache(
        mut self,
        cache: Arc<crate::promoted_store::PromotedCache>,
    ) -> Self {
        self.promoted_cache = Some(cache);
        self
    }

    /// Keep schema change records in `changes`.
    pub fn with_changes(
        mut self,
        changes: Arc<crate::sensing_changes::ChangeTracker>,
    ) -> Self {
        self.changes = Some(changes);
        self
    }

    /// The schema change records, when kept.
    pub fn changes(
        &self,
    ) -> Option<&Arc<crate::sensing_changes::ChangeTracker>> {
        self.changes.as_ref()
    }

    /// Store and publish the change records made so far.
    pub async fn flush_changes(&self) {
        if let Some(c) = &self.changes {
            c.flush().await;
        }
    }

    /// Held shared around sensing a batch (see `sensing`).
    pub fn sensing_gate(&self) -> &tokio::sync::RwLock<()> {
        &self.sensing
    }

    /// Refuse every promotion from now on, once those in flight ended (the
    /// pipeline is being deleted).
    pub async fn close_promotions(&self) {
        *self.promotions.write().await = true;
    }

    /// How to read the highest commit version the sinks acknowledged.
    pub fn with_delivered_version(
        mut self,
        delivered: DeliveredVersion,
    ) -> Self {
        self.delivered = Some(delivered);
        self
    }

    /// The store of promoted versions, if any.
    pub fn promoted_store(
        &self,
    ) -> Option<&crate::promoted_store::PromotedStore> {
        self.promoted.as_ref()
    }

    /// Whether this process has sensed an event with a commit version: a
    /// version promoted before has no position to start from (after a
    /// restart or a takeover it could start before events already
    /// delivered, and change the version they use).
    pub fn has_position(&self) -> bool {
        self.last_commit_version
            .load(std::sync::atomic::Ordering::Relaxed)
            > 0
    }

    /// The first commit version a version promoted now applies to.
    pub fn next_commit_version(&self) -> u64 {
        self.last_commit_version
            .load(std::sync::atomic::Ordering::Relaxed)
            .saturating_add(1)
    }

    /// The candidate of `key` as a subset schema.
    pub fn candidate(&self, key: &str) -> Option<schema_sensing::DocSchema> {
        let sensor = self.sensor.lock();
        sensor.get_schema(key).map(|s| {
            schema_sensing::promoted::from_inferred(s, self.config.max_depth())
        })
    }

    /// Promote `schema` (else the candidate) for `key`; `None` without a
    /// store or a candidate.
    pub async fn promote(
        self: &Arc<Self>,
        key: &str,
        schema: Option<schema_sensing::DocSchema>,
        by: crate::promoted_store::PromotedBy,
    ) -> anyhow::Result<Option<crate::promoted_store::PromotedVersion>> {
        // Its own task: a cancelled request never leaves a promotion half
        // done (stored and not visible to encoders, or the reverse).
        let this = Arc::clone(self);
        let key = key.to_string();
        tokio::spawn(async move { this.promote_now(&key, schema, by).await })
            .await
            .map_err(|e| anyhow::anyhow!("promotion task: {e}"))?
    }

    async fn promote_now(
        &self,
        key: &str,
        schema: Option<schema_sensing::DocSchema>,
        by: crate::promoted_store::PromotedBy,
    ) -> anyhow::Result<Option<crate::promoted_store::PromotedVersion>> {
        let Some(store) = &self.promoted else {
            return Ok(None);
        };
        let open = self.promotions.read().await;
        if *open {
            return Err(anyhow::anyhow!("the pipeline is being deleted"));
        }
        if !self.has_position() {
            return Err(anyhow::anyhow!(
                "no event was sensed since this pipeline started: a promotion \
                 needs the current position; try again once events flow"
            ));
        }
        let Some(schema) = schema.or_else(|| self.candidate(key)) else {
            return Ok(None);
        };
        // Never at or before what the sinks acknowledged (a restart from a
        // slower sink's checkpoint sends those events again).
        let delivered = match &self.delivered {
            Some(read) => read().await?,
            None => None,
        };
        // No event is sensed from the start until the stored version is in
        // the encoders' copy: an event sensed after it has a commit version
        // at or past the start and is encoded with the version, and one
        // sensed before is not. Nothing unstored is ever visible.
        let _sensing = self.sensing.write().await;
        // Past every event sensed here and every event the sinks
        // acknowledged before (after a restart from a slower sink's
        // checkpoint, those are sent again and keep their version).
        let from = self.next_commit_version().max(delivered.unwrap_or(0));
        let previous = match &self.changes {
            Some(_) => store.versions(key).await?.pop().map(|p| p.schema),
            None => None,
        };
        let v = store.promote(key, schema, from, by).await?;
        if let Some(c) = &self.changes {
            c.promoted(key, previous.as_ref(), &v.schema, v.sequence);
        }
        if let Some(cache) = &self.promoted_cache {
            cache.insert(key, &v);
        }
        self.auto
            .lock()
            .promoted
            .insert(key.to_string(), v.fingerprint.clone());
        counter!(
            "deltaforge_sensing_promotions_total",
            "pipeline" => store_pipeline(store),
            "by" => match by {
                crate::promoted_store::PromotedBy::Operator => "operator",
                crate::promoted_store::PromotedBy::Auto => "auto",
            },
        )
        .increment(1);
        drop(_sensing);
        self.flush_changes().await;
        Ok(Some(v))
    }

    /// The automatic policy (`promotion.mode: auto`): promote every
    /// candidate that did not change for `stable_events` events and
    /// `stable_secs` seconds, at most every [`AUTO_PROMOTION_EVERY`].
    pub async fn auto_promote(self: &Arc<Self>) -> anyhow::Result<usize> {
        use deltaforge_config::PromotionMode;
        let p = &self.config.promotion;
        if p.mode != PromotionMode::Auto || self.promoted.is_none() {
            return Ok(0);
        }
        {
            let mut auto = self.auto.lock();
            if auto.checked.is_some_and(|t| t.elapsed() < self.auto_every) {
                return Ok(0);
            }
            auto.checked = Some(Instant::now());
        }
        let due: Vec<(String, schema_sensing::DocSchema)> = {
            let sensor = self.sensor.lock();
            let auto = self.auto.lock();
            sensor
                .stable_candidates(p.stable_events, p.stable_secs)
                .into_iter()
                .map(|(k, s)| {
                    (
                        k.to_string(),
                        schema_sensing::promoted::from_inferred(
                            s,
                            self.config.max_depth(),
                        ),
                    )
                })
                .filter(|(k, s)| auto.promoted.get(k) != Some(&s.fingerprint()))
                .collect()
        };
        let mut n = 0;
        for (key, schema) in due {
            match self
                .promote(
                    &key,
                    Some(schema),
                    crate::promoted_store::PromotedBy::Auto,
                )
                .await
            {
                Ok(Some(_)) => n += 1,
                Ok(None) => {}
                Err(e) => return Err(e),
            }
        }
        Ok(n)
    }

    /// Observe a batch of events.
    ///
    /// Schema sensing inspects document structures only: untyped document
    /// columns, processor-added extensions, and the content of declared
    /// JSON columns (their type is declared, their content is not). Other
    /// declared columns already have an authoritative schema and are never
    /// sensed, and an event's `schema_version` (its source schema
    /// reference) is never rewritten.
    ///
    /// The sampling decision is taken once per event, before any work: an
    /// event that is not sampled is not read and takes no lock.
    ///
    /// Returns the number of document schema evolutions detected.
    pub fn observe_and_enrich(&self, events: &mut [Event]) -> usize {
        if !self.config.enabled {
            return 0;
        }

        let mut evolutions = 0;
        let mut sensor = None;

        if let Some(v) = events
            .iter()
            .filter_map(|e| e.source.position.commit_version)
            .max()
        {
            self.last_commit_version
                .fetch_max(v, std::sync::atomic::Ordering::Relaxed);
        }

        for event in events.iter() {
            let n = self
                .events_seen
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if !self.config.should_sample(n) {
                continue;
            }
            let Some(after) = &event.after else { continue };

            // Keys are `namespace.table:column`: the sensor belongs to this
            // pipeline, whose source reads one database, so that names a
            // table uniquely here (never a key across sources; see
            // `SourceRelationIdentity`).
            // Documents: untyped document columns, processor extensions,
            // and the content of declared JSON columns (its text parsed
            // here, on sampled events only; the column's type is declared,
            // its content is not).
            use std::borrow::Cow;
            let mut documents = after
                .iter()
                .filter_map(|(n, v)| match v {
                    deltaforge_core::CanonicalValue::Document(d) => {
                        Some((n, Cow::Borrowed(d.value())))
                    }
                    deltaforge_core::CanonicalValue::Db(
                        deltaforge_core::canonical::DbValue::Json(j),
                    ) => serde_json::from_str(j.as_str())
                        .ok()
                        .map(|v| (n, Cow::Owned(v))),
                    _ => None,
                })
                .chain(
                    after
                        .extensions()
                        .iter()
                        .map(|(n, d)| (n.as_str(), Cow::Borrowed(d.value()))),
                )
                .peekable();
            if documents.peek().is_none() {
                continue;
            }
            let table = &event.source.full_table_name();
            let sensor = sensor.get_or_insert_with(|| self.sensor.lock());
            for (name, doc) in documents {
                evolutions += Self::observe_document(
                    sensor,
                    table,
                    name,
                    &doc,
                    self.changes.as_deref(),
                    self.config.max_depth(),
                );
            }
        }

        evolutions
    }

    /// Observe one document (a document column or an extension) under
    /// `table:name`.
    fn observe_document(
        sensor: &mut SchemaSensor,
        table: &str,
        name: &str,
        value: &serde_json::Value,
        changes: Option<&crate::sensing_changes::ChangeTracker>,
        max_depth: usize,
    ) -> usize {
        if value.is_null() {
            return 0;
        }
        let key = format!("{table}:{name}");
        let result = sensor.observe_value(&key, value);
        // A new or changed candidate is a change record (rate-limited).
        if let (
            Some(changes),
            Ok(ObserveResult::Evolved { .. } | ObserveResult::NewSchema { .. }),
        ) = (changes, &result)
            && let Some(inferred) = sensor.get_schema(&key)
        {
            let candidate =
                schema_sensing::promoted::from_inferred(inferred, max_depth);
            changes.candidate(&key, &candidate, std::time::Instant::now());
        }
        match result {
            Ok(ObserveResult::Evolved {
                new_fingerprint,
                new_sequence,
                ..
            }) => {
                debug!(
                    table = %table,
                    column = %name,
                    fingerprint = %new_fingerprint,
                    sequence = %new_sequence,
                    "document schema evolved"
                );
                1
            }
            Ok(ObserveResult::NewSchema {
                fingerprint,
                sequence,
            }) => {
                debug!(
                    table = %table,
                    column = %name,
                    fingerprint = %fingerprint,
                    sequence = %sequence,
                    "new document schema discovered"
                );
                0
            }
            Ok(_) => 0,
            Err(e) => {
                warn!(
                    table = %table,
                    column = %name,
                    error = %e,
                    "document schema sensing failed"
                );
                0
            }
        }
    }

    /// Get the underlying sensor for API access.
    pub fn sensor(&self) -> &Mutex<SchemaSensor> {
        &self.sensor
    }
}

fn store_pipeline(store: &crate::promoted_store::PromotedStore) -> String {
    store.pipeline().to_string()
}

/// Replay-capture wiring, present only when `journal.replay` is enabled. Capture is
/// orthogonal to batching: it accumulates raw pre-processing events across coordinator
/// soft-limit flushes and closes one envelope per source commit unit at its boundary.
#[derive(Clone)]
pub struct ReplayCapture {
    pub journal: Arc<dyn crate::replay_journal::JournalLog>,
    pub identity: deltaforge_core::replay::PipelineIdentity,
    /// A captured envelope larger than this fails closed (0 = unbounded). A commit unit
    /// is never split to fit.
    pub max_envelope_bytes: usize,
    /// Schema-registry sequence bound to the commit unit, or `None` when the registry
    /// handle is not available (recorded honestly as unavailable rather than a
    /// placeholder). Must return a DETERMINISTIC, retry-stable value for a given commit
    /// unit: it lands in the stored canonical bytes, so a differing value on an idempotent
    /// retry would fail the append with a CaptureIdentityConflict. Bind it from the unit's
    /// own schema state, never a mutable global sequence sampled during capture.
    pub registry_seq_fn: Arc<dyn Fn() -> Option<u64> + Send + Sync>,
    /// Whether live ingestion passed the units the journal held at the
    /// start (see [`ReplayRecovery`]).
    pub recovery: Arc<ReplayRecovery>,
}

/// Orders two source checkpoints (`Source::compare_checkpoints`).
pub type CheckpointOrderFn = crate::pipeline_manager::CheckpointCmpFn;

/// After a restart the source reads again the units between the lowest
/// sink checkpoint and where capture stopped. A unit the journal still
/// holds keeps its seq (the append finds it), at or below the head, so a
/// replay started meanwhile could skip one not yet delivered again. Until
/// live ingestion reaches the furthest boundary of the units retained at
/// the start (by the source's order, never the journal's: after retention
/// and a second restart a later entry can hold an earlier position), a
/// replay start is refused (it is retried).
pub struct ReplayRecovery {
    /// The furthest checkpoints of the units the journal retained at the
    /// start: one, or several the source cannot order (empty: none
    /// retained, nothing can be found again).
    targets: Vec<Vec<u8>>,
    caught_up: std::sync::atomic::AtomicBool,
    compare: CheckpointOrderFn,
}

impl ReplayRecovery {
    /// `caught_up` when every stored checkpoint is at or past every one of
    /// `targets` (the source reads nothing the journal holds again).
    pub fn new(
        targets: Vec<Vec<u8>>,
        caught_up: bool,
        compare: CheckpointOrderFn,
    ) -> Self {
        Self {
            caught_up: std::sync::atomic::AtomicBool::new(
                caught_up || targets.is_empty(),
            ),
            targets,
            compare,
        }
    }

    /// Whether `checkpoint` is at or past every target.
    pub fn passes(&self, checkpoint: &[u8]) -> bool {
        self.targets.iter().all(|t| {
            matches!(
                (self.compare)(checkpoint, t),
                deltaforge_core::CheckpointOrder::After
                    | deltaforge_core::CheckpointOrder::Equal
            )
        })
    }

    /// Nothing to catch up (tests, a fresh journal).
    pub fn caught_up_now() -> Self {
        Self::new(
            Vec::new(),
            true,
            Arc::new(|_, _| deltaforge_core::CheckpointOrder::Equal),
        )
    }

    /// Whether live ingestion passed every unit retained at the start.
    pub fn caught_up(&self) -> bool {
        self.caught_up.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Live ingestion captured a unit ending at `checkpoint`.
    fn observe(&self, checkpoint: &[u8]) {
        if self.caught_up() {
            return;
        }
        if self.passes(checkpoint) {
            self.caught_up
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }
}

/// Fail-closed replay-capture errors for invalid raw events. A commit unit that cannot
/// be captured verbatim aborts the pipeline rather than storing corrupt identity/content.
#[derive(Debug, thiserror::Error)]
pub enum ReplayCaptureError {
    #[error(
        "replay capture: event has no stable event_id and cannot be captured; \
         a replay-enabled pipeline requires stable event ids on every event"
    )]
    MissingEventId,
    #[error("replay capture: event failed to serialize: {0}")]
    SerializeFailed(String),
}

/// A single source commit unit's replay envelope exceeds the configured size cap. The
/// unit is never split; this is fail-closed (the checkpoint does not advance).
#[derive(Debug, thiserror::Error)]
#[error(
    "replay envelope is {bytes} bytes ({events} events), over the {max}-byte cap; a \
     source commit unit is never split - set journal.replay.max_envelope_bytes above \
     {bytes}, then resume the pipeline (for a snapshot chunk, a smaller chunk size also \
     works)"
)]
pub struct OversizedReplayEnvelopeError {
    pub bytes: usize,
    pub max: usize,
    pub events: usize,
}

/// Ingestion pause reasons, tracked independently so a replay handoff quiesce and an
/// operator pause never override each other. Ingestion runs only when neither is set.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PauseState {
    /// Set by the operator (pause/resume API).
    pub operator: bool,
    /// Set by a replay handoff while it quiesces ingestion.
    pub replay: bool,
}

impl PauseState {
    pub fn paused(&self) -> bool {
        self.operator || self.replay
    }
}

pub struct Coordinator<Tok> {
    pipeline_name: Arc<str>,
    sinks: Vec<ArcDynSink>,
    batch_cfg_eff: BatchConfig,
    commit_policy: Option<CommitPolicy>,
    /// Coordinator-level deadline for any single sink's `send_batch`.
    /// `None` disables the outer bound. See `Spec::sink_batch_deadline_secs`.
    sink_batch_deadline: Option<std::time::Duration>,
    /// Per-sink checkpoint commit functions, keyed by sink ID.
    /// Each sink that successfully delivers a batch gets its own checkpoint
    /// committed independently.
    commit_cp_per_sink: HashMap<String, CommitCpFn<Tok>>,
    /// Per-sink barrier commit functions, keyed by sink ID. A sink without
    /// one cannot pass a checkpoint barrier.
    barrier_cp_per_sink: HashMap<String, BarrierCpFn>,
    process_batch: ProcessBatchFn<Tok>,
    /// Optional schema sensing
    schema_sensor: Option<Arc<SchemaSensorState>>,
    /// Optional DLQ writer for routing per-event failures.
    dlq_writer: Option<Arc<crate::dlq::DlqWriter>>,
    /// Data contracts on document keys (schema sensing design 5.4).
    contracts: Option<Arc<crate::contracts::Contracts>>,
    /// Optional replay capture (enabled by `journal.replay`).
    replay_capture: Option<ReplayCapture>,
    /// Optional per-sink replay gate. When a replay job pauses a live sink (or holds a
    /// staged sink out of the live set), that sink is excluded from live delivery and from
    /// commit-policy evaluation for the job's duration.
    replay_gate: Option<Arc<crate::replay_gate::ReplaySinkGate>>,
    /// Optional replay-quiesce acknowledgement. The coordinator sets it `true` once it has
    /// reached a commit-unit boundary, drained in-flight delivery, and made capture durable
    /// in response to a replay pause, and `false` when it resumes. The handoff waits on it
    /// so `H` is read against a genuinely frozen tail.
    quiesce_ack: Option<watch::Sender<bool>>,
    /// Bumped after each persisted per-sink checkpoint commit so the source
    /// refreshes its WAL feedback change-driven instead of reading the
    /// checkpoint store per event.
    checkpoint_generation: Option<checkpoints::CheckpointGeneration>,
    /// The pipeline's incident store: a run starts by settling its sinks'
    /// open acknowledgement-uncertainty incidents, each by its own boundary.
    incidents: Option<storage::adapters::incidents::IncidentStore>,
    /// Sinks that missed a batch since they last entered a snapshot
    /// generation (its start barrier): such a sink did not durably receive
    /// every row before a terminal barrier, so it never acknowledges one
    /// (design section 5.1).
    snapshot_gaps: std::sync::Mutex<std::collections::HashSet<String>>,
    /// Sinks that failed a batch in this run. Their checkpoint never
    /// advances again before a restart - a later batch (a commit-only one
    /// included) would otherwise move it past the rows they did not
    /// deliver, and the restart replays from it.
    held_sinks: std::sync::Mutex<std::collections::HashSet<String>>,
    /// Held sinks whose position is a progress record they write with every
    /// batch (`Sink::writes_progress`): holding the stored checkpoint cannot
    /// hold them (a later batch, or a restart's reconciliation with that
    /// record, would move past the failed batch), so they get no further
    /// batch or barrier until the pipeline restarts.
    parked_sinks: std::sync::Mutex<std::collections::HashSet<String>>,
    /// The committed positions of exactly-once sinks that batches must end
    /// at (`None`: no exactly-once sink).
    exactly_once_cuts: std::sync::Mutex<Option<ExactlyOnceCuts>>,
    /// The tables and resync sinks of a table job, by id (`None`: no job
    /// lookup; batches carry no job).
    table_jobs: Option<TableJobs>,
    /// The last job looked up: its id, tables and resync sinks.
    job_cache: tokio::sync::Mutex<Option<CachedJob>>,
}

/// The last table job looked up: its id, tables and resync sinks.
type CachedJob = (u64, Arc<[String]>, Arc<[String]>);

/// Looks up a table job's tables and resync sinks by its id.
pub type TableJobs = Arc<
    dyn Fn(
            u64,
        ) -> futures::future::BoxFuture<
            'static,
            Result<Option<(Vec<String>, Vec<String>)>>,
        > + Send
        + Sync,
>;

/// Positions a batch must end at: each exactly-once sink's committed
/// progress at start. The source replays from the lowest sink's position,
/// so it may send an exactly-once sink transactions it already committed.
/// The sink skips a batch at or before its position and commits one after
/// it, which is exact only if no batch holds transactions on both sides:
/// the batch ends at the boundary equal to the position. Every such
/// position is a boundary the source emits again on replay.
pub struct ExactlyOnceCuts {
    comparator: Arc<dyn deltaforge_core::CheckpointComparator>,
    pending: Vec<Vec<u8>>,
    /// The last boundary seen (any batch).
    previous: Option<Vec<u8>>,
}

impl ExactlyOnceCuts {
    pub fn new(
        comparator: Arc<dyn deltaforge_core::CheckpointComparator>,
        positions: Vec<Vec<u8>>,
    ) -> Self {
        Self {
            comparator,
            pending: positions,
            previous: None,
        }
    }

    /// The building batch now ends at boundary watermark `wm`: whether it
    /// must be delivered here. Fails closed when a transaction crossed a
    /// pending position without a boundary equal to it.
    fn reached(&mut self, wm: &[u8]) -> Result<bool> {
        use deltaforge_core::CheckpointOrder;
        let previous = self.previous.replace(wm.to_vec());
        let mut end = false;
        let mut keep = Vec::new();
        for cut in std::mem::take(&mut self.pending) {
            match self.comparator.order(wm, &cut) {
                CheckpointOrder::Equal => end = true,
                CheckpointOrder::After => {
                    if previous.as_deref().is_some_and(|p| {
                        self.comparator.order(p, &cut)
                            == CheckpointOrder::Before
                    }) {
                        anyhow::bail!(
                            "a source transaction crossed an exactly-once \
                             sink's committed position without ending at it"
                        );
                    }
                }
                CheckpointOrder::Before | CheckpointOrder::Incomparable => {
                    keep.push(cut)
                }
            }
        }
        self.pending = keep;
        Ok(end)
    }
}

pub struct CoordinatorBuilder<Tok> {
    pipeline_name: String,
    sinks: Vec<ArcDynSink>,
    batch_config: Option<BatchConfig>,
    commit_policy: Option<CommitPolicy>,
    sink_batch_deadline: Option<std::time::Duration>,
    commit_fns: HashMap<String, CommitCpFn<Tok>>,
    barrier_fns: HashMap<String, BarrierCpFn>,
    process_fn: Option<ProcessBatchFn<Tok>>,
    schema_sensor: Option<Arc<SchemaSensorState>>,
    dlq_writer: Option<Arc<crate::dlq::DlqWriter>>,
    /// Data contracts on document keys (schema sensing design 5.4).
    contracts: Option<Arc<crate::contracts::Contracts>>,
    replay_capture: Option<ReplayCapture>,
    replay_gate: Option<Arc<crate::replay_gate::ReplaySinkGate>>,
    quiesce_ack: Option<watch::Sender<bool>>,
    checkpoint_generation: Option<checkpoints::CheckpointGeneration>,
    incidents: Option<storage::adapters::incidents::IncidentStore>,
    exactly_once_cuts: Option<ExactlyOnceCuts>,
    table_jobs: Option<TableJobs>,
}

impl<Tok: Send + Clone + From<CheckpointMeta> + 'static>
    CoordinatorBuilder<Tok>
{
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            pipeline_name: name.into(),
            sinks: Vec::new(),
            batch_config: None,
            commit_policy: None,
            sink_batch_deadline: None,
            commit_fns: HashMap::new(),
            barrier_fns: HashMap::new(),
            process_fn: None,
            schema_sensor: None,
            dlq_writer: None,
            contracts: None,
            replay_capture: None,
            replay_gate: None,
            quiesce_ack: None,
            checkpoint_generation: None,
            incidents: None,
            exactly_once_cuts: None,
            table_jobs: None,
        }
    }

    /// Wire a notify signaled after each successful per-sink checkpoint commit, so the
    /// source can refresh WAL feedback change-driven instead of polling.
    /// The pipeline's incident store (resolves a sink's acknowledgement
    /// uncertainty when it acknowledges a later batch).
    pub fn incidents(
        mut self,
        store: storage::adapters::incidents::IncidentStore,
    ) -> Self {
        self.incidents = Some(store);
        self
    }

    pub fn checkpoint_generation(
        mut self,
        generation: checkpoints::CheckpointGeneration,
    ) -> Self {
        self.checkpoint_generation = Some(generation);
        self
    }

    pub fn sinks(mut self, sinks: Vec<ArcDynSink>) -> Self {
        self.sinks = sinks;
        self
    }

    pub fn batch_config(mut self, config: Option<BatchConfig>) -> Self {
        self.batch_config = config;
        self
    }

    pub fn commit_policy(mut self, policy: Option<CommitPolicy>) -> Self {
        self.commit_policy = policy;
        self
    }

    /// Set the coordinator-level deadline for any single sink's `send_batch`.
    /// `None` disables the outer bound. Pass the `sink_batch_deadline_secs`
    /// from the pipeline spec converted to a `Duration`.
    pub fn sink_batch_deadline(
        mut self,
        d: Option<std::time::Duration>,
    ) -> Self {
        self.sink_batch_deadline = d;
        self
    }

    /// Register a per-sink checkpoint commit function.
    pub fn commit_fn(
        mut self,
        sink_id: impl Into<String>,
        f: CommitCpFn<Tok>,
    ) -> Self {
        self.commit_fns.insert(sink_id.into(), f);
        self
    }

    /// Register a per-sink barrier commit function.
    pub fn barrier_fn(
        mut self,
        sink_id: impl Into<String>,
        f: BarrierCpFn,
    ) -> Self {
        self.barrier_fns.insert(sink_id.into(), f);
        self
    }

    pub fn process_fn(mut self, f: ProcessBatchFn<Tok>) -> Self {
        self.process_fn = Some(f);
        self
    }

    pub fn schema_sensor(mut self, sensor: Arc<SchemaSensorState>) -> Self {
        self.schema_sensor = Some(sensor);
        self
    }

    pub fn contracts(
        mut self,
        contracts: Option<Arc<crate::contracts::Contracts>>,
    ) -> Self {
        self.contracts = contracts;
        self
    }

    pub fn dlq_writer(mut self, writer: Arc<crate::dlq::DlqWriter>) -> Self {
        self.dlq_writer = Some(writer);
        self
    }

    pub fn replay_capture(mut self, capture: ReplayCapture) -> Self {
        self.replay_capture = Some(capture);
        self
    }

    pub fn replay_gate(
        mut self,
        gate: Arc<crate::replay_gate::ReplaySinkGate>,
    ) -> Self {
        self.replay_gate = Some(gate);
        self
    }

    pub fn quiesce_ack(mut self, ack: watch::Sender<bool>) -> Self {
        self.quiesce_ack = Some(ack);
        self
    }

    /// End a batch at each exactly-once sink's committed position.
    pub fn exactly_once_cuts(mut self, cuts: ExactlyOnceCuts) -> Self {
        self.exactly_once_cuts = Some(cuts);
        self
    }

    /// Give each batch its table job (from its position's mark and this
    /// lookup), for sinks that resync with a job.
    pub fn table_jobs(mut self, jobs: TableJobs) -> Self {
        self.table_jobs = Some(jobs);
        self
    }

    pub fn build(self) -> Coordinator<Tok> {
        let batch_cfg_eff = Coordinator::<Tok>::effective(&self.batch_config);
        assert!(
            !self.commit_fns.is_empty(),
            "at least one per-sink commit_fn is required"
        );

        Coordinator {
            snapshot_gaps: Default::default(),
            held_sinks: Default::default(),
            parked_sinks: Default::default(),
            pipeline_name: self.pipeline_name.into(),
            sinks: self.sinks,
            batch_cfg_eff,
            commit_policy: self.commit_policy,
            sink_batch_deadline: self.sink_batch_deadline,
            commit_cp_per_sink: self.commit_fns,
            barrier_cp_per_sink: self.barrier_fns,
            process_batch: self.process_fn.expect("process_fn is required"),
            schema_sensor: self.schema_sensor,
            dlq_writer: self.dlq_writer,
            contracts: self.contracts,
            replay_capture: self.replay_capture,
            replay_gate: self.replay_gate,
            quiesce_ack: self.quiesce_ack,
            checkpoint_generation: self.checkpoint_generation,
            incidents: self.incidents,
            exactly_once_cuts: std::sync::Mutex::new(self.exactly_once_cuts),
            table_jobs: self.table_jobs,
            job_cache: tokio::sync::Mutex::new(None),
        }
    }
}

impl<Tok: Send + Clone + From<CheckpointMeta> + 'static> Coordinator<Tok> {
    pub fn builder(name: impl Into<String>) -> CoordinatorBuilder<Tok> {
        CoordinatorBuilder::new(name)
    }

    /// Whether the building batch, now ending at a boundary with durable
    /// watermark `wm`, must be delivered at it (an exactly-once position).
    fn exactly_once_cut(&self, wm: Option<&[u8]>) -> Result<bool> {
        let mut cuts = self.exactly_once_cuts.lock().expect("cuts");
        match (cuts.as_mut(), wm) {
            (Some(cuts), Some(wm)) => cuts.reached(wm),
            _ => Ok(false),
        }
    }

    /// Settle the pipeline's open `sink_ack_uncertain` incidents, each by its
    /// own sink's authoritative read of exactly its boundary
    /// ([`deltaforge_core::Sink::settle_uncertain`]): proven committed or
    /// absent, that incident (and only it) is resolved. A later batch's
    /// success settles nothing. Never fails the run: an undecided boundary,
    /// or an unreadable store, leaves the incident open.
    async fn settle_uncertain_sinks(&self) {
        use deltaforge_core::BoundaryOutcome;
        use deltaforge_core::incident::{Component, ReasonCode};
        use storage::adapters::incidents::{
            Resolution, SINK_BOUNDARY_ABSENT, SINK_BOUNDARY_COMMITTED,
        };
        let Some(store) = &self.incidents else {
            return;
        };
        let records = match store.list().await {
            Ok(records) => records,
            Err(e) => {
                warn!(
                    pipeline = %self.pipeline_name,
                    error = %format!("{e:#}"),
                    "incident store unreadable; sink uncertainty stays open"
                );
                return;
            }
        };
        for rec in records.into_iter().filter(|r| {
            !r.status.is_resolved()
                && r.reason_code == ReasonCode::SinkAckUncertain
        }) {
            let Component::Sink { id: sink_id } = &rec.component else {
                continue;
            };
            let Some(sink) = self.sinks.iter().find(|s| s.id() == sink_id)
            else {
                continue;
            };
            let check = match sink.settle_uncertain(&rec.evidence).await {
                BoundaryOutcome::Committed => SINK_BOUNDARY_COMMITTED,
                BoundaryOutcome::Absent => SINK_BOUNDARY_ABSENT,
                BoundaryOutcome::Unknown => {
                    info!(
                        pipeline = %self.pipeline_name,
                        sink = %sink_id,
                        incident = %rec.incident_id.0,
                        "acknowledgement uncertainty not settled; it stays open"
                    );
                    continue;
                }
            };
            match store
                .resolve(
                    &rec.incident_id,
                    Resolution::VerifiedRecovery {
                        check: check.to_string(),
                    },
                )
                .await
            {
                Ok(Ok(_)) => info!(
                    pipeline = %self.pipeline_name,
                    sink = %sink_id,
                    incident = %rec.incident_id.0,
                    check,
                    "acknowledgement uncertainty settled by its boundary"
                ),
                Ok(Err(_)) => {}
                Err(e) => warn!(
                    pipeline = %self.pipeline_name,
                    sink = %sink_id,
                    error = %format!("{e:#}"),
                    "could not resolve the settled incident; it stays open"
                ),
            }
        }
    }

    /// Close one captured commit unit: build a replay envelope from the accumulated
    /// raw (pre-processing) events plus `boundary`, persist it idempotently, then clear
    /// the accumulator. A data-less boundary (empty accumulator) is a genuine commit unit
    /// and is captured as an empty-events envelope, UNLESS it repeats the checkpoint of
    /// the unit just captured (a redundant snapshot-completion marker), which is skipped
    /// so it does not create a duplicate unit. Fail-closed: an invalid event, an append,
    /// or a size-cap failure returns Err so the caller aborts before the unit's checkpoint
    /// can commit; the accumulator is left intact on the error path (the source replays
    /// the unit and re-captures idempotently).
    async fn close_capture_unit(
        &self,
        accum: &mut Vec<Event>,
        boundary: &deltaforge_core::SourceBoundary,
        last_captured_boundary: &mut Option<
            deltaforge_core::replay::SourceBoundaryRecord,
        >,
    ) -> Result<()> {
        use deltaforge_core::replay::{
            REPLAY_ENVELOPE_VERSION, ReplayEnvelopePayload, ReplayEventRecord,
            SchemaBinding, SourceBoundaryRecord,
        };
        let Some(cap) = &self.replay_capture else {
            accum.clear();
            return Ok(());
        };
        let boundary_rec = SourceBoundaryRecord::from_boundary(boundary);
        // Redundant data-less boundary: no new events and the SAME complete boundary
        // (checkpoint AND durable watermark) as the unit just captured, e.g. a
        // snapshot-completion marker re-emitted after its chunk-final event. Skip so it
        // does not create a duplicate unit. Comparing the full boundary record (not just
        // the checkpoint) avoids collapsing two boundaries that share a checkpoint but
        // carry different watermarks.
        if accum.is_empty()
            && last_captured_boundary.as_ref() == Some(&boundary_rec)
        {
            return Ok(());
        }
        // Build records fail-closed: a missing event_id or a serialization failure is a
        // hard error (never store corrupt identity/content).
        let mut events: Vec<ReplayEventRecord> =
            Vec::with_capacity(accum.len());
        for (i, ev) in accum.iter().enumerate() {
            let event_id = ev
                .event_id
                .as_ref()
                .ok_or(ReplayCaptureError::MissingEventId)?
                .to_string();
            // The durable canonical form: typed values and their version.
            let event = ev.to_durable();
            events.push(ReplayEventRecord {
                offset: i as u32,
                event_id,
                tx_id: ev.transaction.as_ref().map(|t| t.id.clone()),
                event,
            });
        }
        // Honest schema provenance: distinct fully-qualified source tables, sorted for
        // deterministic bytes (so an idempotent retry produces identical content).
        let mut source_tables: Vec<String> =
            accum.iter().map(|ev| ev.source.full_table_name()).collect();
        source_tables.sort_unstable();
        source_tables.dedup();
        let payload = ReplayEnvelopePayload {
            version: REPLAY_ENVELOPE_VERSION,
            pipeline_identity: cap.identity.clone(),
            boundary: boundary_rec.clone(),
            events,
            schema_binding: SchemaBinding {
                source_tables,
                registry_seq_at_capture: (cap.registry_seq_fn)(),
            },
        };
        if cap.max_envelope_bytes > 0 {
            let bytes = payload.canonical_bytes().len();
            if bytes > cap.max_envelope_bytes {
                counter!(
                    "deltaforge_replay_capture_oversized_total",
                    "pipeline" => self.pipeline_name.to_string(),
                )
                .increment(1);
                return Err(OversizedReplayEnvelopeError {
                    bytes,
                    max: cap.max_envelope_bytes,
                    events: payload.events.len(),
                }
                .into());
            }
        }
        cap.journal.append(&payload).await.map_err(|e| {
            counter!(
                "deltaforge_replay_capture_failures_total",
                "pipeline" => self.pipeline_name.to_string(),
            )
            .increment(1);
            e.context(
                "replay journal capture failed (fail closed; checkpoint not advanced)",
            )
        })?;
        cap.recovery.observe(boundary.checkpoint.as_bytes());
        counter!(
            "deltaforge_replay_captured_total",
            "pipeline" => self.pipeline_name.to_string(),
        )
        .increment(1);
        *last_captured_boundary = Some(boundary_rec);
        accum.clear();
        Ok(())
    }

    /// Get access to schema sensor state (for API exposure).
    pub fn schema_sensor(&self) -> Option<&Arc<SchemaSensorState>> {
        self.schema_sensor.as_ref()
    }

    /// Apply the data contracts to a processed batch: an event under a
    /// `dlq` contract whose document misfits is written to the DLQ and
    /// left out; a `fail` contract (or a `dlq` one whose DLQ write is not
    /// kept, or no DLQ) stops the batch with `document_contract_violated`,
    /// before any sink saw it.
    async fn enforce_contracts(
        &self,
        contracts: &crate::contracts::Contracts,
        events: Vec<Event>,
    ) -> Result<Vec<Event>> {
        use deltaforge_config::ContractEnforce;
        let ending = ending_transactions(&events);
        let mut kept = Vec::with_capacity(events.len());
        for event in events {
            let Some(v) = contracts.check(&event) else {
                kept.push(event);
                continue;
            };
            counter!(
                crate::contracts::METRIC_VIOLATIONS,
                "pipeline" => self.pipeline_name.to_string(),
                "enforce" => v.enforce.as_str(),
            )
            .increment(1);
            if v.enforce == ContractEnforce::Dlq
                && let Some(dlq) = &self.dlq_writer
            {
                let err = SinkError::Serialization {
                    details: v.describe().into(),
                };
                if dlq.write(&event, "contract", &err).await
                    == crate::dlq::DlqWrite::Persisted
                {
                    warn!(
                        pipeline = %self.pipeline_name,
                        key = %v.key,
                        path = %v.path,
                        "a document broke its data contract: written to the DLQ"
                    );
                    continue;
                }
            }
            return Err(crate::contracts::ContractViolationError(v).into());
        }
        // A transaction whose last row went to the DLQ ends at its last
        // delivered row.
        restore_tx_ends(&mut kept, &ending);
        Ok(kept)
    }

    /// Whether `sink_id` failed a batch and writes its own progress: it
    /// stays out of delivery until the pipeline restarts.
    fn is_parked(&self, sink_id: &str) -> bool {
        self.parked_sinks
            .lock()
            .expect("not poisoned")
            .contains(sink_id)
    }

    /// The error a parked sink reports for a batch or barrier it is not
    /// given.
    fn parked_error(sink_id: &str) -> SinkError {
        SinkError::Other(anyhow::anyhow!(
            "sink {sink_id} failed an earlier batch and writes its own \
             progress: it gets no further batch until the pipeline restarts"
        ))
    }

    /// Whether a replay job currently excludes `sink_id` from live delivery.
    fn is_sink_excluded(&self, sink_id: &str) -> bool {
        self.replay_gate
            .as_ref()
            .is_some_and(|g| g.is_excluded(sink_id))
    }

    fn effective(cfg: &Option<BatchConfig>) -> BatchConfig {
        let defaults = BatchConfig::default();
        match cfg {
            Some(c) => BatchConfig {
                max_events: c.max_events.or(defaults.max_events),
                max_bytes: c.max_bytes.or(defaults.max_bytes),
                max_ms: c.max_ms.or(defaults.max_ms),
                min_flush_interval_ms: c
                    .min_flush_interval_ms
                    .or(defaults.min_flush_interval_ms),
                respect_source_tx: c
                    .respect_source_tx
                    .or(defaults.respect_source_tx),
                max_inflight: c.max_inflight.or(defaults.max_inflight),
                max_tx_events: c.max_tx_events.or(defaults.max_tx_events),
                max_tx_bytes: c.max_tx_bytes.or(defaults.max_tx_bytes),
                oversized_tx: c.oversized_tx.or(defaults.oversized_tx),
                source_queue_events: c
                    .source_queue_events
                    .or(defaults.source_queue_events),
                source_queue_bytes: c
                    .source_queue_bytes
                    .or(defaults.source_queue_bytes),
            },
            None => defaults,
        }
    }

    /// Build - process (mutable) - sense - freeze (Arc<[Event]>) - deliver - maybe commit.
    ///
    /// When `max_inflight > 1`, accumulation and delivery run concurrently:
    /// the accumulation loop sends completed batches through a bounded channel
    /// to a delivery task, so the next batch starts filling while the previous
    /// one is being delivered to sinks. The delivery task processes batches in
    /// FIFO order, preserving checkpoint ordering.
    pub async fn run(
        self,
        event_rx: impl Into<deltaforge_core::SourceRx>,
        cancel: CancellationToken,
        mut pause_rx: watch::Receiver<PauseState>,
    ) -> Result<()> {
        let mut event_rx: deltaforge_core::SourceRx = event_rx.into();
        let tick_ms = self.batch_cfg_eff.max_ms.unwrap_or(200);
        let min_flush_interval = Duration::from_millis(
            self.batch_cfg_eff.min_flush_interval_ms.unwrap_or(0),
        );
        let max_events = self.batch_cfg_eff.max_events.unwrap_or(usize::MAX);
        let max_bytes = self.batch_cfg_eff.max_bytes.unwrap_or(usize::MAX);
        let max_inflight = self.batch_cfg_eff.max_inflight.unwrap_or(1);
        // `effective` always sets this from `BatchConfig::default()` (true) when
        // the pipeline omits it; the fallback below matches that default and
        // must never weaken it.
        let respect_source_tx =
            self.batch_cfg_eff.respect_source_tx.unwrap_or(true);
        // Unset policy: `fail` here; the runner resolves `split` for the
        // pipelines that allow it before it builds the coordinator.
        let oversized_tx = self
            .batch_cfg_eff
            .oversized_tx
            .unwrap_or(deltaforge_config::OversizedTxPolicy::Fail);
        let max_tx_events = self
            .batch_cfg_eff
            .max_tx_events
            .unwrap_or_else(|| oversized_tx.default_max_tx_events());
        let max_tx_bytes = self
            .batch_cfg_eff
            .max_tx_bytes
            .unwrap_or_else(|| oversized_tx.default_max_tx_bytes());
        let split_oversized =
            oversized_tx == deltaforge_config::OversizedTxPolicy::Split;

        // Transaction-aligned batching is single-in-flight for the first cut: a
        // second concurrent delivery could flush part of a transaction before
        // its commit marker arrives, breaking the all-or-nothing boundary. Fail
        // fast at startup rather than silently splitting transactions.
        if respect_source_tx && max_inflight != 1 {
            return Err(anyhow::anyhow!(
                "respect_source_tx requires max_inflight = 1 (got {max_inflight}); \
                 transaction-aligned batching does not yet support concurrent \
                 in-flight batches"
            ));
        }

        // Replay capture derives commit-unit boundaries from transaction markers, so
        // it requires transaction-aligned batching. With respect_source_tx = false the
        // legacy path ignores tx markers and would capture nothing; fail fast at
        // startup rather than run a replay-enabled pipeline that silently journals no
        // commit units.
        // Replay capture journals whole commit units (held in memory until
        // their boundary), so a transaction is never delivered in pieces.
        if self.replay_capture.is_some() && split_oversized {
            return Err(anyhow::anyhow!(
                "replay capture requires batch.oversized_tx: fail; a \
                 replay-enabled pipeline cannot deliver a transaction in pieces"
            ));
        }

        if self.replay_capture.is_some() && !respect_source_tx {
            return Err(anyhow::anyhow!(
                "replay capture requires respect_source_tx = true; a replay-enabled \
                 pipeline cannot run with transaction-aligned batching disabled"
            ));
        }

        self.settle_uncertain_sinks().await;
        let coord = Arc::new(self);

        // Bounded channel for pipelined delivery - capacity = max_inflight.
        // When max_inflight=1 this degrades gracefully to back-pressure after
        // every batch (same throughput as the old sequential path).
        let (deliver_tx, mut deliver_rx) =
            tokio::sync::mpsc::channel::<DeliveryItem>(max_inflight.max(1));

        // Shared error slot: the delivery task writes here on failure.
        let delivery_error: Arc<Mutex<Option<anyhow::Error>>> =
            Arc::new(Mutex::new(None));

        // In-flight delivery accounting for the quiesce barrier: incremented when a batch
        // enters the delivery channel, decremented once the delivery task has processed it.
        let inflight = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let drained = Arc::new(tokio::sync::Notify::new());

        // Spawn delivery task - processes batches in FIFO order so checkpoints
        // are committed in sequence.
        let d_coord = Arc::clone(&coord);
        let d_cancel = cancel.clone();
        let d_error = Arc::clone(&delivery_error);
        let d_inflight = Arc::clone(&inflight);
        let d_drained = Arc::clone(&drained);
        let delivery_handle = tokio::spawn(async move {
            // Items are delivered (and committed) one at a time, in order.
            // While one is delivered, the processors of the next queued item
            // run: processing stays in order (the current item's processors
            // have finished), and a processing failure surfaces only once
            // the items before it are delivered.
            let stage = |item: DeliveryItem| {
                let coord = &d_coord;
                async move {
                    match item.barrier {
                        Some(barrier) => Staged::Barrier(barrier),
                        None => Staged::Batch(
                            coord
                                .process_stage(
                                    item.batch,
                                    item.reason,
                                    item.cut_at,
                                )
                                .await,
                        ),
                    }
                }
            };
            let mut next: Option<Staged<Tok>> = None;
            loop {
                let current = match next.take() {
                    Some(staged) => staged,
                    None => match deliver_rx.recv().await {
                        Some(item) => stage(item).await,
                        None => break,
                    },
                };
                let deliver = async {
                    match current {
                        Staged::Barrier(barrier) => {
                            d_coord.process_barrier(barrier).await
                        }
                        Staged::Batch(Ok(processed)) => {
                            d_coord.deliver_and_maybe_commit(processed).await
                        }
                        Staged::Batch(Err(e)) => Err(e),
                    }
                };
                let outcome = match deliver_rx.try_recv() {
                    Ok(item) => {
                        let (outcome, staged) =
                            futures::join!(deliver, stage(item));
                        next = Some(staged);
                        outcome
                    }
                    Err(_) => deliver.await,
                };
                // Decrement + notify AFTER processing (success or failure) so the quiesce
                // barrier only observes drain once the batch is truly done.
                d_inflight.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
                d_drained.notify_waiters();
                if let Err(e) = outcome {
                    *d_error.lock() = Some(e);
                    d_cancel.cancel();
                    break;
                }
            }
        });

        info!(
            pipeline = %coord.pipeline_name,
            max_inflight,
            max_events,
            tick_ms,
            "coordinator started"
        );

        // ── Accumulation loop ────────────────────────────────────────────
        let mut ticker = interval(Duration::from_millis(tick_ms));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut building: Option<BuildingBatch> = None;
        // When the last drained flush handed its batch over.
        let mut last_drained: Option<Instant> = None;
        let mut drain_buf: Vec<SourceItem> = Vec::with_capacity(256);
        let mut acc = Accumulator {
            tx_tracker: TxTracker::default(),
            replay_on: coord.replay_capture.is_some(),
            capture_accum: Vec::new(),
            capture_tx_start: 0,
            last_captured_boundary: None,
            respect_source_tx,
            max_events,
            max_bytes,
            max_tx_events,
            max_tx_bytes,
            split_oversized,
            split: None,
        };

        // Mirrors the quiesce-ack this receiver last published, so we ack/clear only on
        // edges rather than every loop turn.
        let mut quiesced_acked = false;

        let accum_result: Result<()> = async {
            loop {
                let ps = *pause_rx.borrow();
                if ps.paused() {
                    // A replay quiesce may be acknowledged only at a genuine commit-unit
                    // boundary: no open transaction AND no partially-accumulated snapshot
                    // chunk still pending capture. Otherwise excluded rows for the open unit
                    // could enter the journal AFTER the selected sink is restored, losing
                    // them for that sink.
                    let unit_open = building.as_ref().is_some_and(|b| b.mid_tx())
                        || (acc.replay_on && !acc.capture_accum.is_empty());
                    if ps.replay && !unit_open && !quiesced_acked {
                        // Flush any whole commit units that are ready, then wait for
                        // in-flight delivery to drain. Capture is already durable in-loop,
                        // so once delivery drains the tail is frozen and consistent.
                        if let Some(b) = building.take() {
                            if let Some(b) = finalize_batch(
                                b,
                                respect_source_tx,
                                &coord.pipeline_name,
                            ) {
                                send_to_delivery(
                                    &deliver_tx,
                                    &inflight,
                                    b,
                                    "quiesce",
                                )
                                .await?;
                            }
                        }
                        loop {
                            let waiter = drained.notified();
                            if inflight
                                .load(std::sync::atomic::Ordering::SeqCst)
                                == 0
                            {
                                break;
                            }
                            waiter.await;
                        }
                        if let Some(ack) = &coord.quiesce_ack {
                            let _ = ack.send(true);
                        }
                        quiesced_acked = true;
                    }
                    // A replay quiesce that has not yet reached a boundary must keep
                    // consuming to finish the open unit - even under an operator pause, which
                    // would otherwise park the loop and deadlock the handoff. The operator
                    // pause is preserved: once the unit closes and the quiesce is
                    // acknowledged, the loop parks (operator is still set) and stays parked
                    // after the handoff clears only the replay reason.
                    let replay_needs_progress =
                        ps.replay && unit_open && !quiesced_acked;
                    if !replay_needs_progress {
                        tokio::select! {
                            _ = cancel.cancelled() => break,
                            changed = pause_rx.changed() => {
                                if changed.is_err() { break; }
                                continue;
                            }
                        }
                    }
                } else if quiesced_acked {
                    // Resumed: clear the ack so the next quiesce request re-arms.
                    if let Some(ack) = &coord.quiesce_ack {
                        let _ = ack.send(false);
                    }
                    quiesced_acked = false;
                }

                // Under load the input is never drained: the turn waits on
                // the input, the deadline, a pause and cancellation only.
                // Once a batch of whole units meets an empty input, the
                // drained path (its own future, allocated per drain) flushes
                // it or waits for what lets it flush (see `drained_step`).
                let drained_input = building
                    .as_ref()
                    .is_some_and(|b| flushable(b, respect_source_tx))
                    && event_rx.is_empty();
                let step = if drained_input {
                    Box::pin(drained_step(
                        &mut building,
                        &mut last_drained,
                        min_flush_interval,
                        &deliver_tx,
                        &inflight,
                        &drained,
                        &cancel,
                        &mut ticker,
                        &mut pause_rx,
                        &mut event_rx,
                    ))
                    .await?
                } else {
                    tokio::select! {
                        _ = cancel.cancelled() => Step::Cancelled,
                        _ = ticker.tick() => Step::Tick,
                        changed = pause_rx.changed() => Step::Paused(changed.is_err()),
                        maybe_ev = event_rx.recv() => Step::Item(maybe_ev),
                    }
                };

                match step {
                    Step::Recheck => continue,

                    Step::Cancelled => {
                        if let Some(b) = building.take() {
                            if let Some(b) = finalize_batch(
                                b, respect_source_tx, &coord.pipeline_name,
                            ) {
                                send_to_delivery(&deliver_tx, &inflight, b, "cancelled").await?;
                            }
                        }
                        break;
                    }

                    Step::Tick => {
                        if let Some(b) = building.take() {
                            let elapsed = b.started_at.elapsed()
                                >= Duration::from_millis(tick_ms);
                            // In tx-aligned mode only whole transactions may
                            // flush - never mid-transaction.
                            if flushable(&b, respect_source_tx) && elapsed {
                                send_to_delivery(&deliver_tx, &inflight, b, "timer").await?;
                            } else {
                                building = Some(b);
                            }
                        }
                    }

                    Step::Paused(closed) => {
                        if closed { break; }
                        continue;
                    }

                    Step::Item(maybe_ev) => {
                        let Some(first) = maybe_ev else {
                            if let Some(b) = building.take() {
                                if let Some(b) = finalize_batch(
                                    b, respect_source_tx, &coord.pipeline_name,
                                ) {
                                    send_to_delivery(&deliver_tx, &inflight, b, "shutdown").await?;
                                }
                            }
                            break;
                        };

                        if building.is_none() {
                            building = Some(BuildingBatch::with_capacity(max_events));
                            debug!(pipeline=%coord.pipeline_name, "building new batch");
                        }
                        let mut b = building.take().unwrap();

                        // Gather the first item plus the burst already queued
                        // (never waiting for more: what arrives later is
                        // the next turn's).
                        drain_buf.clear();
                        drain_buf.push(first);
                        // `recv_many` returns at once when items are queued
                        // (this is the only receiver).
                        if !event_rx.is_empty() {
                            event_rx.recv_many(&mut drain_buf, 511).await;
                        }

                        coord
                            .accumulate(
                                &mut acc,
                                &mut b,
                                &mut drain_buf,
                                &deliver_tx,
                                &inflight,
                            )
                            .await?;
                        building = Some(b);
                    }
                }
            }
            Ok(())
        }
        .await;

        // Signal delivery task to drain remaining items and stop.
        drop(deliver_tx);
        let _ = delivery_handle.await;

        // Propagate delivery errors (take precedence over accumulation errors).
        if let Some(err) = delivery_error.lock().take() {
            return Err(err);
        }

        accum_result
    }

    /// Fold one gathered burst of source items into the building batch `b`,
    /// in order: transaction tracking, replay capture of the open commit
    /// unit, and the deliveries the limits, commits, barriers and boundaries
    /// call for. Kept out of the accumulation loop so the per-item code is
    /// compiled on its own, whatever the loop around it does.
    async fn accumulate(
        &self,
        acc: &mut Accumulator,
        b: &mut BuildingBatch,
        items: &mut Vec<SourceItem>,
        deliver_tx: &tokio::sync::mpsc::Sender<DeliveryItem>,
        inflight: &std::sync::atomic::AtomicUsize,
    ) -> Result<()> {
        let Accumulator {
            tx_tracker,
            replay_on,
            capture_accum,
            capture_tx_start,
            last_captured_boundary,
            respect_source_tx,
            max_events,
            max_bytes,
            max_tx_events,
            max_tx_bytes,
            split_oversized,
            split,
        } = acc;
        let (replay_on, respect_source_tx) = (*replay_on, *respect_source_tx);
        let (max_events, max_bytes, max_tx_events, max_tx_bytes) =
            (*max_events, *max_bytes, *max_tx_events, *max_tx_bytes);
        for item in items.drain(..) {
            if respect_source_tx {
                match item {
                    SourceItem::TxBegin { tx_id } => {
                        // Open the transaction; a second open
                        // before a commit is a protocol error.
                        tx_tracker.begin(&tx_id)?;
                        *capture_tx_start = capture_accum.len();
                    }
                    SourceItem::Event(mut ev) => {
                        // Every transactional event must belong
                        // to the open transaction.
                        tx_tracker.observe_event(&ev)?;
                        if ev.transaction.is_some() {
                            // Only the transaction's last row ends it: set
                            // at its commit (`mark_tx_end`).
                            ev.tx_end = false;
                            // Accumulate the raw event for replay before
                            // it is moved into the batch.
                            if replay_on {
                                capture_accum.push((*ev).clone());
                            }
                            if let Some(state) = split.as_mut() {
                                // A piece is cut when a row arrives and the
                                // batch is full, so the last piece always
                                // holds the last row (and the commit).
                                let mut ev = *ev;
                                mark_split(&mut ev);
                                if b.raw.len() >= max_events
                                    || b.bytes + event_size_hint(&ev)
                                        > max_bytes
                                {
                                    let mut piece = std::mem::replace(
                                        b,
                                        BuildingBatch::with_capacity(
                                            max_events,
                                        ),
                                    );
                                    piece.piece = Some(state.next(false));
                                    send_to_delivery(
                                        deliver_tx, inflight, piece, "split_tx",
                                    )
                                    .await?;
                                }
                                b.bytes += event_size_hint(&ev);
                                b.raw.push(ev);
                                continue;
                            }
                            // In-transaction event: buffer without
                            // splitting; enforce the hard caps.
                            if let Err(o) = push_tx_event(
                                b,
                                *ev,
                                max_tx_events,
                                max_tx_bytes,
                                replay_on,
                            ) {
                                if *split_oversized {
                                    let tx_id = tx_tracker
                                        .active()
                                        .unwrap_or("<unknown>")
                                        .to_string();
                                    let mut state = SplitState {
                                        tx_id: tx_id.clone(),
                                        next_index: 0,
                                    };
                                    warn!(
                                        pipeline = %self.pipeline_name,
                                        tx_id = %tx_id,
                                        events = o.events,
                                        bytes = o.bytes,
                                        max_tx_events,
                                        max_tx_bytes,
                                        "a source transaction passed its \
                                         cap: it is delivered in pieces \
                                         (oversized_tx: split); the \
                                         checkpoint stays before it until \
                                         its commit"
                                    );
                                    counter!(
                                        "deltaforge_transactions_split_total",
                                        "pipeline" => self.pipeline_name.to_string(),
                                    )
                                    .increment(1);
                                    let (whole, mut piece) =
                                        begin_split(b, max_events);
                                    if let Some(whole) = whole {
                                        send_to_delivery(
                                            deliver_tx,
                                            inflight,
                                            whole,
                                            "tx_commit",
                                        )
                                        .await?;
                                    }
                                    // The rows buffered up to the cap go
                                    // out in pieces within the batch
                                    // limits, as every later piece does.
                                    for mut p in cut_pieces(
                                        &mut piece, max_events, max_bytes,
                                    ) {
                                        p.piece = Some(state.next(false));
                                        send_to_delivery(
                                            deliver_tx, inflight, p, "split_tx",
                                        )
                                        .await?;
                                    }
                                    *split = Some(state);
                                    continue;
                                }
                                counter!(
                                    "deltaforge_oversized_tx_total",
                                    "pipeline" => self.pipeline_name.to_string(),
                                )
                                .increment(1);
                                return Err(OversizedTxError {
                                    tx_id: tx_tracker
                                        .active()
                                        .unwrap_or("<unknown>")
                                        .to_string(),
                                    observed_events: o.events,
                                    observed_bytes: o.bytes,
                                    max_tx_events,
                                    max_tx_bytes,
                                    exceeded: o.exceeded,
                                }
                                .into());
                            }
                            maybe_warn_approaching(
                                b,
                                max_tx_events,
                                max_tx_bytes,
                                &self.pipeline_name,
                            );
                        } else {
                            // Standalone/snapshot event: its own
                            // boundary; split by soft limits. Accumulate
                            // the raw event and note whether it carries a
                            // boundary (snapshot chunk-final rows do; the
                            // rest accumulate across soft-limit flushes).
                            let ev_boundary = if replay_on {
                                ev.boundary.clone()
                            } else {
                                None
                            };
                            if replay_on {
                                capture_accum.push((*ev).clone());
                            }
                            // A snapshot chunk is one unit, like a
                            // transaction: only its final row carries
                            // the chunk's boundary, and the rows before
                            // it commit with that row. Neither a limit
                            // nor the timer cuts a chunk, so every
                            // delivered batch ends at a boundary (a
                            // durable sink refuses one without its
                            // watermark).
                            let open_chunk_row = ev.source.snapshot.is_some()
                                && ev.boundary.is_none();
                            b.bytes += held_size(&ev, replay_on);
                            b.raw.push(*ev);
                            if !open_chunk_row {
                                commit_standalone(b);
                            }
                            let cut = match b.raw.last() {
                                Some(last) if !open_chunk_row => self
                                    .exactly_once_cut(
                                        last.durable_watermark().map(|w| &**w),
                                    )?,
                                _ => false,
                            };
                            // Close the replay unit at the boundary event,
                            // before any flush that could commit its
                            // checkpoint (fail-closed).
                            if let Some(bd) = ev_boundary {
                                self.close_capture_unit(
                                    capture_accum,
                                    &bd,
                                    last_captured_boundary,
                                )
                                .await?;
                            }
                            if cut
                                || soft_limit_reached(b, max_events, max_bytes)
                            {
                                let full = std::mem::replace(
                                    b,
                                    BuildingBatch::with_capacity(max_events),
                                );
                                send_to_delivery(
                                    deliver_tx,
                                    inflight,
                                    full,
                                    if cut { "exactly_once" } else { "limits" },
                                )
                                .await?;
                            }
                        }
                    }
                    SourceItem::TxCommit { tx_id, boundary } => {
                        // The marker must match the open tx and
                        // may close it exactly once - a stale or
                        // duplicate marker cannot advance twice.
                        tx_tracker.commit(&tx_id)?;
                        // Its last row ends the transaction (in the
                        // batch, and in its replay envelope).
                        mark_tx_end(&mut b.raw, &tx_id);
                        mark_tx_end(capture_accum, &tx_id);
                        // Commit boundary: close the open tx with
                        // the boundary's checkpoint + watermark
                        // (atomic), flush only if soft limits are
                        // reached (a split transaction's last piece:
                        // at once, so the checkpoint moves past it).
                        close_tx(b, boundary.clone());
                        let split_end = split.take();
                        // Persist the replay envelope for the whole tx
                        // before any flush can commit its checkpoint
                        // (fail-closed).
                        self.close_capture_unit(
                            capture_accum,
                            &boundary,
                            last_captured_boundary,
                        )
                        .await?;
                        let cut = self.exactly_once_cut(
                            boundary.durable_watermark.as_deref(),
                        )?;
                        if cut
                            || split_end.is_some()
                            || soft_limit_reached(b, max_events, max_bytes)
                        {
                            let mut full = std::mem::replace(
                                b,
                                BuildingBatch::with_capacity(max_events),
                            );
                            full.piece = split_end.map(|mut s| s.next(true));
                            send_to_delivery(
                                deliver_tx,
                                inflight,
                                full,
                                if cut { "exactly_once" } else { "tx_commit" },
                            )
                            .await?;
                        }
                    }
                    SourceItem::TxAbort { tx_id } => {
                        // The source abandoned the open
                        // transaction and sends it again from
                        // its beginning: drop what was buffered
                        // for it (never flushed: only whole
                        // transactions flush in this mode).
                        tx_tracker.abort(&tx_id)?;
                        let dropped = abandon_open_tx(b);
                        capture_accum.truncate(*capture_tx_start);
                        if split.take().is_some() {
                            // Pieces already delivered cannot be
                            // recalled: its replay may deliver them again.
                            warn!(
                                pipeline = %self.pipeline_name,
                                tx_id = %tx_id,
                                discarded_events = dropped,
                                duplicates = true,
                                "source abandoned a transaction delivered \
                                 in pieces: rows already delivered for it \
                                 may be delivered again by its replay"
                            );
                            counter!(
                                "deltaforge_abandoned_tx_total",
                                "pipeline" => self.pipeline_name.to_string(),
                                "outcome" => "may_duplicate",
                            )
                            .increment(1);
                            continue;
                        }
                        warn!(
                            pipeline = %self.pipeline_name,
                            tx_id = %tx_id,
                            discarded_events = dropped,
                            duplicates = false,
                            "source abandoned an open transaction: its \
                             buffered prefix was discarded and the \
                             transaction is replayed atomically"
                        );
                        counter!(
                            "deltaforge_abandoned_tx_total",
                            "pipeline" => self.pipeline_name.to_string(),
                            "outcome" => "discarded",
                        )
                        .increment(1);
                    }
                    SourceItem::Barrier { barrier } => {
                        // Barriers arrive between rows (snapshot
                        // starts and ends), never inside a
                        // source transaction.
                        if b.mid_tx() {
                            return Err(anyhow::anyhow!(
                                "a checkpoint barrier arrived inside a \
                                 source transaction"
                            ));
                        }
                        self.close_capture_unit(
                            capture_accum,
                            &barrier.boundary,
                            last_captured_boundary,
                        )
                        .await?;
                        let pending = std::mem::replace(
                            b,
                            BuildingBatch::with_capacity(max_events),
                        );
                        send_barrier_to_delivery(
                            deliver_tx, inflight, pending, barrier,
                        )
                        .await?;
                    }
                    SourceItem::Boundary { boundary } => {
                        // A data-less boundary (snapshot table /
                        // full completion). Apply it to the pending
                        // batch and flush now so it is delivered -
                        // and durably acked - promptly, even when
                        // the batch is empty because prior data
                        // already flushed (the sink then publishes a
                        // zero-object entry + HEAD CAS for it).
                        // Close any accumulated commit unit at this
                        // data-less boundary before the flush commits its
                        // checkpoint (fail-closed). Usually empty (a
                        // chunk-final event already closed the unit).
                        self.close_capture_unit(
                            capture_accum,
                            &boundary,
                            last_captured_boundary,
                        )
                        .await?;
                        close_boundary(b, boundary);
                        let full = std::mem::replace(
                            b,
                            BuildingBatch::with_capacity(max_events),
                        );
                        send_to_delivery(
                            deliver_tx, inflight, full, "boundary",
                        )
                        .await?;
                    }
                }
            } else {
                // Legacy path: soft-limit splitting; markers ignored.
                if let SourceItem::TxAbort { tx_id } = &item {
                    // Rows already flushed for it cannot be
                    // recalled: its replay may duplicate them.
                    warn!(
                        pipeline = %self.pipeline_name,
                        tx_id = %tx_id,
                        duplicates = true,
                        "source abandoned an open transaction: rows \
                         already delivered for it may be delivered \
                         again by its replay (respect_source_tx=false)"
                    );
                    counter!(
                        "deltaforge_abandoned_tx_total",
                        "pipeline" => self.pipeline_name.to_string(),
                        "outcome" => "may_duplicate",
                    )
                    .increment(1);
                }
                if let SourceItem::Barrier { barrier } = item {
                    let pending = std::mem::replace(
                        b,
                        BuildingBatch::with_capacity(max_events),
                    );
                    send_barrier_to_delivery(
                        deliver_tx, inflight, pending, barrier,
                    )
                    .await?;
                    continue;
                }
                // A commit, and a data-less boundary (the PostgreSQL idle
                // checkpoint, a snapshot completion): the batch's commit
                // boundary, so its checkpoint is saved.
                if let SourceItem::TxCommit { boundary, .. }
                | SourceItem::Boundary { boundary } = item
                {
                    legacy_commit(b, boundary);
                    continue;
                }
                let SourceItem::Event(ev) = item else {
                    continue;
                };
                // A commit-only batch goes ahead of later
                // rows, never merged with them.
                if is_commit_only(b) {
                    let pending = std::mem::replace(
                        b,
                        BuildingBatch::with_capacity(max_events),
                    );
                    send_to_delivery(
                        deliver_tx,
                        inflight,
                        pending,
                        "tx_commit",
                    )
                    .await?;
                }
                if let Some(full) =
                    check_and_split(b, *ev, max_events, max_bytes)
                {
                    send_to_delivery(deliver_tx, inflight, full, "limits")
                        .await?;
                }
            }
        }

        Ok(())
    }

    /// Run the processors over a batch: the first stage of its delivery.
    async fn process_stage(
        &self,
        mut b: BuildingBatch,
        reason: &'static str,
        cut_at: Instant,
    ) -> Result<Processed<Tok>> {
        // A batch with no rows (a row-less boundary: the PostgreSQL idle
        // checkpoint, a snapshot completion, an empty or fully filtered
        // transaction): its checkpoint is its boundary, in aligned and
        // non-aligned batching alike (each sink acknowledges it with no
        // events), so the position is saved and the WAL feedback moves.
        // Aligned batching: a batch's committed boundary is its checkpoint
        // also when it has rows (a row-less boundary that arrived after them
        // is later than their last event's); never for a piece of a split
        // transaction.
        let aligned = self.batch_cfg_eff.respect_source_tx.unwrap_or(true);
        let commit_only_cp = (is_commit_only(&b)
            || (aligned && b.piece.is_none()))
        .then(|| b.boundary.as_ref().map(|bd| bd.checkpoint.clone()))
        .flatten();
        // One trace per delivered batch: from its first event, through the
        // source (to this cut), processors, sinks and checkpoint commit.
        let trace = Trace::root(o11y::otlp::trace::BATCH, || batch_start(&b));
        if trace.is_on() {
            trace.attr("deltaforge.pipeline", self.pipeline_name.to_string());
            trace.attr("deltaforge.batch.trigger", reason);
            trace.attr("deltaforge.batch.source_events", b.raw.len() as i64);
            trace.attr("deltaforge.batch.source_bytes", b.bytes as i64);
            trace
                .child("source.batch", || batch_start(&b))
                .end_at(wall(cut_at));
        }
        // 1) PROCESS: processors can modify/duplicate/drop events
        let proc_start = Instant::now();
        let proc_trace = trace.child("processors", || wall(proc_start));
        // The transactions that end in this batch: a processor that drops
        // a transaction's last row must not take its end with it.
        let ending = ending_transactions(&b.raw);
        let processed =
            match (self.process_batch)(std::mem::take(&mut b.raw)).await {
                Ok(mut p) => {
                    restore_tx_ends(&mut p.events, &ending);
                    p
                }
                Err(e) => {
                    proc_trace.error(format!("{e:#}"));
                    trace.error(format!("{e:#}"));
                    warn!(
                        pipeline=%self.pipeline_name,
                        error=%e,
                        reason=%reason,
                        "processor failed, NOT saving checkpoint"
                    );
                    return Err(e).context("process batch");
                }
            };

        histogram!(
            "deltaforge_stage_latency_seconds",
            "pipeline" => self.pipeline_name.to_string(),
            "stage" => "process",
            "trigger" => reason.to_string()
        )
        .record(proc_start.elapsed().as_secs_f64());
        proc_trace.end();

        debug!(
            pipeline=%self.pipeline_name,
            processed_count=%processed.events.len(),
            "received events from processors"
        );
        Ok(Processed {
            processed,
            commit_only_cp,
            boundary: b.boundary.take(),
            piece: b.piece.take(),
            reason,
            trace,
        })
    }

    /// Deliver a processed batch to the sinks and commit its checkpoint per
    /// the commit policy: the second stage.
    async fn deliver_and_maybe_commit(
        &self,
        mut p: Processed<Tok>,
    ) -> Result<()> {
        let trace = std::mem::take(&mut p.trace);
        let result = self.deliver_traced(p, &trace).await;
        if let Err(e) = &result {
            trace.error(format!("{e:#}"));
        }
        trace.end();
        result
    }

    /// The table job of a batch whose position has checkpoint bytes
    /// `checkpoint`: its mark, and its tables and resync sinks from the
    /// lookup (cached for the last job).
    async fn batch_job(
        &self,
        checkpoint: &[u8],
    ) -> Result<Option<deltaforge_core::BatchJob>> {
        let Some(lookup) = &self.table_jobs else {
            return Ok(None);
        };
        let Some(mark) = sources::snapshot_jobs::job_mark(checkpoint)
            .context("read the table-job mark of a batch position")?
        else {
            return Ok(None);
        };
        let mut cache = self.job_cache.lock().await;
        let (tables, resync) = match &*cache {
            Some((id, t, r)) if *id == mark.id => {
                (Arc::clone(t), Arc::clone(r))
            }
            _ => {
                let Some((t, r)) = lookup(mark.id).await? else {
                    anyhow::bail!(
                        "the batch position names table job {}, which has no \
                         record",
                        mark.id
                    );
                };
                let (t, r): (Arc<[String]>, Arc<[String]>) =
                    (t.into(), r.into());
                *cache = Some((mark.id, Arc::clone(&t), Arc::clone(&r)));
                (t, r)
            }
        };
        Ok(Some(deltaforge_core::BatchJob {
            id: mark.id,
            done: mark.done,
            cancelled: mark.cancelled,
            tables,
            resync,
        }))
    }

    async fn deliver_traced(
        &self,
        p: Processed<Tok>,
        trace: &Trace,
    ) -> Result<()> {
        let Processed {
            processed,
            commit_only_cp,
            boundary,
            piece,
            reason,
            trace: _,
        } = p;
        let last_cp =
            commit_only_cp.map(Tok::from).or(processed.last_checkpoint);

        // 2) SCHEMA SENSING: observe and enrich events
        let mut events = processed.events;
        if let Some(ref sensor_state) = self.schema_sensor {
            let sense_start = Instant::now();

            let evolutions = {
                // A promotion in progress finishes first (see `sensing`).
                let _gate = sensor_state.sensing_gate().read().await;
                sensor_state.observe_and_enrich(&mut events)
            };
            // The automatic promotion policy, if on. A store failure is
            // logged: promotion never stops delivery.
            if let Err(e) = sensor_state.auto_promote().await {
                warn!(pipeline = %self.pipeline_name, error = %e, "automatic schema promotion failed");
            }
            sensor_state.flush_changes().await;

            histogram!(
                "deltaforge_stage_latency_seconds",
                "pipeline" => self.pipeline_name.to_string(),
                "stage" => "schema_sensing",
                "trigger" => reason.to_string()
            )
            .record(sense_start.elapsed().as_secs_f64());

            if evolutions > 0 {
                counter!(
                    "deltaforge_pipeline_evolutions_total",
                    "pipeline" => self.pipeline_name.to_string()
                )
                .increment(evolutions as u64);
            }
        }

        // 2b) DATA CONTRACTS: a document that does not fit the promoted
        // version its key's contract enforces goes to the DLQ (and no sink)
        // or stops the batch; decided before any sink sees the batch.
        if let Some(contracts) = &self.contracts {
            events = self.enforce_contracts(contracts, events).await?;
        }

        // Recompute size after processing
        let bytes: usize = events.iter().map(event_size_hint).sum();

        // Replication lag and e2e latency relative to wall-clock.
        if let Some(last_ts_ms) = events.last().map(|e| e.ts_ms) {
            let now_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as i64)
                .unwrap_or(0);
            let lag_secs = ((now_ms - last_ts_ms).max(0) as f64) / 1000.0;
            gauge!(
                "deltaforge_source_lag_seconds",
                "pipeline" => self.pipeline_name.to_string()
            )
            .set(lag_secs);

            // Per-table lag, only with per-table detail enabled: the lag of
            // each table's latest event in this batch; tables sharing the
            // overflow series report their largest.
            let tables = deltaforge_core::table_metrics::for_pipeline(
                &self.pipeline_name,
            );
            if let Some(policy) = tables.policy() {
                let mut table_lag: HashMap<String, f64> = HashMap::new();
                for ev in &events {
                    let table_key = ev.source.full_table_name();
                    let ev_lag = ((now_ms - ev.ts_ms).max(0) as f64) / 1000.0;
                    table_lag.insert(table_key, ev_lag);
                }
                let mut by_label = HashMap::new();
                for (table, lag) in table_lag {
                    if let Some(label) = tables.label(&table) {
                        let slot: &mut f64 =
                            by_label.entry(label).or_insert(lag);
                        *slot = slot.max(lag);
                    }
                }
                let now = std::time::Instant::now();
                for (label, lag) in by_label {
                    o11y::table_lag::global().set(
                        &self.pipeline_name,
                        policy,
                        label,
                        lag,
                        now,
                    );
                }
            }

            // E2E latency: first event's pipeline-receive time → now (before sink
            // delivery). Uses received_at_ms (wall-clock at parse time) rather than
            // ts_ms (binlog header timestamp, second-precision) so the metric reflects
            // actual pipeline processing time, not source clock granularity.
            let first_received_ms = events
                .first()
                .map(|e| e.received_at_ms)
                .filter(|&t| t > 0)
                .unwrap_or(last_ts_ms);
            histogram!(
                "deltaforge_e2e_latency_seconds",
                "pipeline" => self.pipeline_name.to_string(),
            )
            .record(((now_ms - first_received_ms).max(0) as f64) / 1000.0);
        }

        histogram!(
            "deltaforge_batch_events",
            "pipeline" => self.pipeline_name.to_string(),
        )
        .record(events.len() as f64);

        histogram!(
            "deltaforge_batch_bytes",
            "pipeline" => self.pipeline_name.to_string(),
        )
        .record(bytes as f64);

        counter!(
            "deltaforge_bytes_total",
            "pipeline" => self.pipeline_name.to_string(),
        )
        .increment(bytes as u64);

        if trace.is_on() {
            trace.attr("deltaforge.batch.events", events.len() as i64);
            trace.attr("deltaforge.batch.bytes", bytes as i64);
        }

        // 3) FREEZE for zero-copy sharing
        let frozen = FrozenBatch {
            id: Uuid::now_v7(),
            bytes,
            events: Arc::<[Event]>::from(events),
        };

        // 4) DELIVER to all sinks concurrently
        //
        // Each sink gets the same Arc<[Event]> - no cloning of event data.
        // We drive all futures simultaneously and collect per-sink outcomes,
        // then fold the results into ack counters
        // Sinks receiving this LIVE batch: all sinks minus any an active replay job
        // excludes (a paused live sink, or a staged sink not yet promoted). Excluded sinks
        // are also dropped from commit-policy evaluation for the job's duration, so a paused
        // required sink does not block the rest of the pipeline.
        let live_sinks: Vec<ArcDynSink> = self
            .sinks
            .iter()
            .filter(|s| !self.is_sink_excluded(s.id()))
            .cloned()
            .collect();
        let required_total =
            live_sinks.iter().filter(|s| is_sink_required(s)).count();

        debug!(
            pipeline=%self.pipeline_name,
            sink_count=live_sinks.len(),
            event_count=frozen.events.len(),
            "sending batch to sink(s) concurrently"
        );

        // Build one future per sink, tagged with its id and required flag.
        // Each future is optionally wrapped in `tokio::time::timeout` using
        // the coordinator-level `sink_batch_deadline` (see
        // `Spec::sink_batch_deadline_secs`). A timeout becomes
        // `SinkError::Backpressure` for that sink, routed per `required`.
        let deadline = self.sink_batch_deadline;
        let pipeline_name_str: String = self.pipeline_name.to_string();

        // The delivery context comes entirely from the batch's source boundary
        // (captured at the commit marker, before processing, so it survives
        // filtering). Checkpoint and watermark are the SAME source state - the
        // single watermark authority; nothing re-derives a watermark here.
        let job = match &boundary {
            Some(bd) => self.batch_job(bd.checkpoint.as_bytes()).await?,
            None => None,
        };
        let ctx = Arc::new(deltaforge_core::SinkBatchContext {
            checkpoint: boundary
                .as_ref()
                .map(|bd| bd.checkpoint.clone())
                .unwrap_or_else(|| CheckpointMeta::from_vec(Vec::new())),
            durable_watermark: boundary
                .as_ref()
                .and_then(|bd| bd.durable_watermark.as_ref())
                .map(|w| w.to_vec()),
            batch_id: None,
            piece,
            job,
        });

        let sink_futs = live_sinks.iter().map(|sink| {
            let start = Instant::now();
            let events = Arc::clone(&frozen.events);
            let required = is_sink_required(sink);
            let sink_id = sink.id().to_string();
            let pipeline = pipeline_name_str.clone();
            let ctx = Arc::clone(&ctx);
            let span = trace.child("sink.deliver", || wall(start));
            if span.is_on() {
                span.attr("deltaforge.sink", sink_id.clone());
                span.attr("deltaforge.sink.required", required);
            }
            let parked = self.is_parked(&sink_id);

            async move {
                let result = match deadline {
                    _ if parked => Err(Self::parked_error(&sink_id)),
                    Some(d) => {
                        match tokio::time::timeout(
                            d,
                            sink.send_batch_with_context(&events, &ctx),
                        )
                        .await
                        {
                            Ok(r) => r,
                            Err(_elapsed) => {
                                counter!(
                                    "deltaforge_coordinator_sink_timeout_total",
                                    "pipeline" => pipeline.clone(),
                                    "sink" => sink_id.clone(),
                                )
                                .increment(1);
                                tracing::warn!(
                                    pipeline = %pipeline,
                                    sink = %sink_id,
                                    deadline_secs = d.as_secs(),
                                    "sink exceeded coordinator deadline"
                                );
                                let timed_out = SinkError::Backpressure {
                                    details: format!(
                                        "sink exceeded coordinator deadline of {}s",
                                        d.as_secs()
                                    )
                                    .into(),
                                };
                                // A piece cut by the deadline fails its split
                                // transaction: the restart path handles it.
                                Err(match &ctx.piece {
                                    Some(p) => deltaforge_core::incident::split_transaction_failed(
                                        &sink_id,
                                        &p.tx_id,
                                        p.index + 1,
                                        "timeout",
                                        timed_out,
                                    ),
                                    None => timed_out,
                                })
                            }
                        }
                    }
                    None => sink.send_batch_with_context(&events, &ctx).await,
                };
                match &result {
                    Ok(r) => span.attr(
                        "deltaforge.sink.failed_rows",
                        r.dlq_failures.len() as i64,
                    ),
                    Err(e) => span.error(e),
                }
                span.end();
                (sink_id, required, start.elapsed(), result)
            }
        });

        // Measurement only (the proof trace): each batch's tables, in the
        // order their first event appears, and when its delivery started
        // and ended.
        let traced = tracing::enabled!(
            target: "deltaforge::proof_trace",
            tracing::Level::INFO
        )
        .then(|| {
            let mut seen = std::collections::HashSet::new();
            let tables: Vec<String> = frozen
                .events
                .iter()
                .map(|e| format!("{}.{}", e.source.db, e.source.table))
                .filter(|t| seen.insert(t.clone()))
                .collect();
            (tables, trace_unix_us())
        });
        let raw_outcomes = futures::future::join_all(sink_futs).await;
        if let Some((tables, start_unix_us)) = traced {
            static BATCH_SEQ: std::sync::atomic::AtomicU64 =
                std::sync::atomic::AtomicU64::new(0);
            let record = serde_json::json!({
                "record": "batch",
                "pipeline": pipeline_name_str,
                "seq": BATCH_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1,
                "events": frozen.events.len(),
                "tables": tables,
                "start_unix_us": start_unix_us,
                "end_unix_us": trace_unix_us(),
            });
            tracing::info!(target: "deltaforge::proof_trace", "{record}");
        }

        let mut required_acks = 0usize;
        let mut total_acks = 0usize;

        // Collect per-sink success/failure for checkpoint commits.
        // (sink_id, required, succeeded)
        // The first failing sink's typed error (a required sink's first), kept
        // so the failure that stops the pipeline is attributed, not folded
        // into text.
        let mut first_failure: Option<(bool, SinkDeliveryError)> = None;
        let mut sink_results: Vec<(String, bool, bool)> =
            Vec::with_capacity(raw_outcomes.len());

        for (sink_id, required, elapsed, result) in raw_outcomes {
            match result {
                Ok(mut batch_result) => {
                    // A sink returning Ok can still have isolated per-row
                    // failures. Route each to the DLQ and track whether EVERY
                    // one was durably captured. A row that has no DLQ, or whose
                    // DLQ write was dropped (overflow/reject/serialize/backend
                    // error), is not durably accounted for.
                    let mut all_captured = true;
                    // The first row not durably captured: its typed error is
                    // the failure that stops the pipeline (its incident).
                    let mut first_unrouted: Option<usize> = None;
                    if !batch_result.dlq_failures.is_empty() {
                        for (pos, &(idx, ref err)) in
                            batch_result.dlq_failures.iter().enumerate()
                        {
                            // A failure index outside the batch is corruption:
                            // the row cannot be identified, so it cannot be
                            // durably captured. Never treat it as handled.
                            if idx >= frozen.events.len() {
                                all_captured = false;
                                first_unrouted.get_or_insert(pos);
                                warn!(
                                    pipeline = %self.pipeline_name,
                                    sink = %sink_id,
                                    idx,
                                    batch_len = frozen.events.len(),
                                    "sink reported an out-of-range DLQ failure index"
                                );
                                continue;
                            }
                            match &self.dlq_writer {
                                Some(dlq) => {
                                    if dlq
                                        .write(
                                            &frozen.events[idx],
                                            &sink_id,
                                            err,
                                        )
                                        .await
                                        == crate::dlq::DlqWrite::Dropped
                                    {
                                        all_captured = false;
                                        first_unrouted.get_or_insert(pos);
                                    }
                                }
                                // No DLQ configured: the failed row has no
                                // durable home.
                                None => {
                                    all_captured = false;
                                    first_unrouted.get_or_insert(pos);
                                }
                            }
                        }
                    }

                    // Per-sink success is durability of THIS sink's rows,
                    // independent of `required`: a sink (required or optional)
                    // that could not deliver or durably capture every row must
                    // NOT advance its own checkpoint, so restart replay recovers
                    // the rows. The commit policy (below) decides separately
                    // whether the pipeline continues: an optional sink's failure
                    // does not stop it, a required sink's failure does.
                    let succeeded = all_captured;

                    if !succeeded {
                        sink_results.push((sink_id.clone(), required, false));
                        counter!(
                            "deltaforge_sink_errors_total",
                            "pipeline" => self.pipeline_name.to_string(),
                            "sink" => sink_id.clone()
                        )
                        .increment(1);
                        warn!(
                            pipeline = %self.pipeline_name,
                            sink = %sink_id,
                            required,
                            unrouted = batch_result.dlq_failures.len(),
                            "sink batch not acknowledged: rows could not be \
                             delivered or durably routed to the DLQ; its \
                             checkpoint is held (configure a DLQ to isolate \
                             poison rows and let the sink advance)"
                        );
                        if let Some(pos) = first_unrouted
                            && first_failure.as_ref().is_none_or(
                                |(was_required, _)| required && !was_required,
                            )
                        {
                            let (_, error) =
                                batch_result.dlq_failures.swap_remove(pos);
                            first_failure = Some((
                                required,
                                SinkDeliveryError {
                                    sink_id: sink_id.clone(),
                                    error,
                                },
                            ));
                        }
                        continue;
                    }

                    let delivered = frozen
                        .events
                        .len()
                        .saturating_sub(batch_result.dlq_failures.len());

                    total_acks += 1;
                    if required {
                        required_acks += 1;
                    }
                    sink_results.push((sink_id.clone(), required, true));

                    counter!(
                        "deltaforge_sink_batch_total",
                        "pipeline" => self.pipeline_name.to_string(),
                        "sink" => sink_id.clone()
                    )
                    .increment(1);

                    counter!(
                        "deltaforge_sink_events_total",
                        "pipeline" => self.pipeline_name.to_string(),
                        "sink" => sink_id.clone()
                    )
                    .increment(delivered as u64);

                    histogram!(
                        "deltaforge_sink_latency_seconds",
                        "pipeline" => self.pipeline_name.to_string(),
                        "sink" => sink_id
                    )
                    .record(elapsed.as_secs_f64());
                }
                Err(e) => {
                    sink_results.push((sink_id.clone(), required, false));

                    counter!(
                        "deltaforge_sink_errors_total",
                        "pipeline" => self.pipeline_name.to_string(),
                        "sink" => sink_id.clone()
                    )
                    .increment(1);

                    warn!(
                        pipeline=%self.pipeline_name,
                        sink=%sink_id,
                        error=%e,
                        "sink delivery failed"
                    );
                    if first_failure.as_ref().is_none_or(|(was_required, _)| {
                        required && !was_required
                    }) {
                        first_failure = Some((
                            required,
                            SinkDeliveryError {
                                sink_id: sink_id.clone(),
                                error: e,
                            },
                        ));
                    }
                }
            }
        }
        // A sink that failed a batch keeps its checkpoint for the rest of
        // the run (restart replays from it); other sinks advance on.
        {
            let mut held = self.held_sinks.lock().expect("not poisoned");
            for (sink_id, _, succeeded) in sink_results.iter_mut() {
                if !*succeeded && held.insert(sink_id.clone()) {
                    warn!(
                        pipeline = %self.pipeline_name,
                        sink = %sink_id,
                        "sink failed a batch: its checkpoint is held until \
                         the pipeline restarts"
                    );
                    if self
                        .sinks
                        .iter()
                        .any(|s| s.id() == sink_id && s.writes_progress())
                    {
                        self.parked_sinks
                            .lock()
                            .expect("not poisoned")
                            .insert(sink_id.clone());
                        // No replay job may select it either.
                        if let Some(g) = &self.replay_gate {
                            g.strand(sink_id);
                        }
                        warn!(
                            pipeline = %self.pipeline_name,
                            sink = %sink_id,
                            "the sink writes its own progress: it gets no \
                             further batch until the pipeline restarts"
                        );
                    }
                }
                // Also a sink back from a failed or cancelled replay job:
                // it missed the job's journaled live events, so its
                // checkpoint stays until the pipeline restarts.
                let replay_held = self
                    .replay_gate
                    .as_ref()
                    .is_some_and(|g| g.is_held(sink_id));
                if held.contains(sink_id.as_str()) || replay_held {
                    *succeeded = false;
                }
            }
        }
        // 5) COMMIT per-sink checkpoints.
        // Emit per-sink delivery status gauges (always, regardless of policy).
        for (sink_id, required, succeeded) in &sink_results {
            gauge!(
                "deltaforge_sink_checkpoint_status",
                "pipeline" => self.pipeline_name.to_string(),
                "sink" => sink_id.clone(),
                "required" => if *required { "true" } else { "false" },
            )
            .set(if *succeeded { 1.0 } else { 0.0 });
        }
        // A live sink that did not deliver this batch has a gap: it cannot
        // acknowledge a later terminal barrier of its generation.
        {
            let mut gaps = self.snapshot_gaps.lock().expect("not poisoned");
            for sink in &live_sinks {
                let delivered = sink_results
                    .iter()
                    .any(|(id, _, ok)| *ok && id == sink.id());
                if !delivered {
                    gaps.insert(sink.id().to_string());
                }
            }
        }

        // Policy gate - check BEFORE committing any checkpoints so that a
        // failed required sink never leaves optional sinks with advanced
        // checkpoints while the required sink is behind.
        if !policy_satisfied(
            &self.commit_policy,
            live_sinks.len(),
            required_total,
            required_acks,
            total_acks,
        ) {
            let msg = format!(
                "commit policy not satisfied: required {required_acks}/{required_total} acks, \
                 total {total_acks}"
            );
            return Err(match first_failure {
                Some((_, failure)) => anyhow::Error::new(failure).context(msg),
                None => anyhow::anyhow!(msg),
            });
        }

        //
        // Per-sink checkpoint commit - only reached when the commit policy is
        // satisfied. Each sink that successfully delivered the batch gets its
        // own checkpoint committed independently. Failed sinks do not advance.
        // Commits run concurrently to avoid serializing latency across sinks.
        if let Some(cp) = last_cp {
            let commit_start = Instant::now();
            let commit_trace =
                trace.child("checkpoint.commit", || wall(commit_start));

            // Build futures for all successful sinks that have a commit fn.
            let commit_futs: Vec<_> = sink_results
                .iter()
                .filter(|(_, _, succeeded)| *succeeded)
                .filter_map(|(sink_id, _, _)| {
                    if let Some(commit_fn) = self.commit_cp_per_sink.get(sink_id.as_str()) {
                        Some((sink_id.clone(), (commit_fn)(cp.clone())))
                    } else {
                        warn!(
                            pipeline=%self.pipeline_name,
                            sink=%sink_id,
                            "sink delivered successfully but has no checkpoint commit function"
                        );
                        None
                    }
                })
                .collect();

            let results = join_all(
                commit_futs
                    .into_iter()
                    .map(|(sink_id, fut)| async move { (sink_id, fut.await) }),
            )
            .await;
            if commit_trace.is_on() {
                commit_trace
                    .attr("deltaforge.checkpoint.sinks", results.len() as i64);
                if let Some((sink, Err(e))) =
                    results.iter().find(|(_, r)| r.is_err())
                {
                    commit_trace.error(format_args!("{sink}: {e:#}"));
                }
            }
            commit_trace.end();

            let mut committed = 0u64;
            let mut first_err: Option<anyhow::Error> = None;
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs_f64())
                .unwrap_or(0.0);

            for (sink_id, result) in results {
                match result {
                    Ok(()) => {
                        committed += 1;
                        gauge!(
                            "deltaforge_sink_last_checkpoint_ts",
                            "pipeline" => self.pipeline_name.to_string(),
                            "sink" => sink_id,
                        )
                        .set(now);
                    }
                    Err(e) => {
                        warn!(
                            pipeline=%self.pipeline_name,
                            sink=%sink_id,
                            error=%e,
                            "per-sink checkpoint commit failed"
                        );
                        if first_err.is_none() {
                            first_err = Some(e);
                        }
                    }
                }
            }

            // Any persisted commit changed the durable checkpoint set, even
            // when another sink's commit failed: publish it before failing so
            // the source's WAL feedback reads it promptly (the minimum it reads
            // is still bounded by the sink that did not advance).
            if committed > 0
                && let Some(g) = &self.checkpoint_generation
            {
                g.bump();
            }
            if let Some(e) = first_err {
                return Err(e).context("commit checkpoint");
            }

            if committed > 0 {
                histogram!(
                    "deltaforge_stage_latency_seconds",
                    "pipeline" => self.pipeline_name.to_string(),
                    "stage" => "commit",
                    "trigger" => reason.to_string()
                )
                .record(commit_start.elapsed().as_secs_f64());

                counter!(
                    "deltaforge_checkpoints_total",
                    "pipeline" => self.pipeline_name.to_string()
                )
                .increment(committed);

                gauge!(
                    "deltaforge_last_checkpoint_ts",
                    "pipeline" => self.pipeline_name.to_string()
                )
                .set(
                    std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_secs_f64())
                        .unwrap_or(0.0),
                );
            }
        }

        Ok(())
    }

    /// Deliver a checkpoint barrier (`docs/design/snapshot-durable-queue.md`,
    /// section 5) once every earlier batch was committed (FIFO): every live
    /// sink's `barrier` concurrently, then the policy - every sink for a
    /// generation start (a sink left behind could never accept the
    /// generation), the commit policy for a terminal barrier - then each
    /// acknowledging sink's barrier commit.
    async fn process_barrier(
        &self,
        barrier: deltaforge_core::Barrier,
    ) -> Result<()> {
        use deltaforge_core::BarrierKind;
        let start = matches!(barrier.kind, BarrierKind::GenerationStart(_));
        let live_sinks: Vec<ArcDynSink> = self
            .sinks
            .iter()
            .filter(|s| !self.is_sink_excluded(s.id()))
            .cloned()
            .collect();
        if start && live_sinks.len() != self.sinks.len() {
            return Err(anyhow::anyhow!(
                "a snapshot generation cannot start while a replay job holds a \
                 sink out of live delivery"
            ));
        }
        let required_total =
            live_sinks.iter().filter(|s| is_sink_required(s)).count();
        let ctx = deltaforge_core::SinkBatchContext {
            checkpoint: barrier.boundary.checkpoint.clone(),
            durable_watermark: barrier
                .boundary
                .durable_watermark
                .as_ref()
                .map(|w| w.to_vec()),
            batch_id: None,
            piece: None,
            job: None,
        };
        let deadline = self.sink_batch_deadline;
        let outcomes = join_all(live_sinks.iter().map(|sink| {
            let (ctx, kind) = (&ctx, &barrier.kind);
            let parked = self.is_parked(sink.id());
            async move {
                let result = match deadline {
                    _ if parked => Err(Self::parked_error(sink.id())),
                    Some(d) => tokio::time::timeout(d, sink.barrier(kind, ctx))
                        .await
                        .unwrap_or_else(|_| {
                            Err(SinkError::Backpressure {
                                details: format!(
                                    "sink exceeded coordinator deadline of {}s \
                                     at a checkpoint barrier",
                                    d.as_secs()
                                )
                                .into(),
                            })
                        }),
                    None => sink.barrier(kind, ctx).await,
                };
                (sink.id().to_string(), is_sink_required(sink), result)
            }
        }))
        .await;

        // A generation start clears a sink's gap (it enters the generation
        // from its start); a terminal barrier is refused to a sink with one.
        let outcomes: Vec<_> = {
            let mut gaps = self.snapshot_gaps.lock().expect("not poisoned");
            outcomes
                .into_iter()
                .map(|(sink_id, required, result)| {
                    let result = match result {
                        Ok(()) if start => {
                            gaps.remove(&sink_id);
                            Ok(())
                        }
                        Ok(()) if gaps.contains(&sink_id) => {
                            Err(SinkError::Fatal {
                                details: "the sink missed a batch of this \
                                          snapshot generation: it cannot \
                                          acknowledge its terminal barrier"
                                    .into(),
                            })
                        }
                        other => other,
                    };
                    (sink_id, required, result)
                })
                .collect()
        };
        let (mut required_acks, mut total_acks) = (0usize, 0usize);
        let mut acked: Vec<String> = Vec::new();
        let mut first_failure: Option<SinkDeliveryError> = None;
        for (sink_id, required, result) in outcomes {
            match result {
                Ok(()) => {
                    total_acks += 1;
                    if required {
                        required_acks += 1;
                    }
                    acked.push(sink_id);
                }
                Err(e) => {
                    warn!(
                        pipeline = %self.pipeline_name,
                        sink = %sink_id,
                        error = %e,
                        "sink refused or failed a checkpoint barrier"
                    );
                    if first_failure.is_none() {
                        first_failure =
                            Some(SinkDeliveryError { sink_id, error: e });
                    }
                }
            }
        }
        let satisfied = if start {
            total_acks == live_sinks.len()
        } else {
            policy_satisfied(
                &self.commit_policy,
                live_sinks.len(),
                required_total,
                required_acks,
                total_acks,
            )
        };
        if !satisfied {
            let msg = format!(
                "checkpoint barrier not acknowledged: required \
                 {required_acks}/{required_total}, total {total_acks}/{}",
                live_sinks.len()
            );
            return Err(match first_failure {
                Some(f) => anyhow::Error::new(f).context(msg),
                None => anyhow::anyhow!(msg),
            });
        }

        let commit = match &barrier.kind {
            BarrierKind::GenerationStart(g) => BarrierCommit::Start(g.clone()),
            BarrierKind::Terminal => {
                BarrierCommit::Checkpoint(barrier.boundary.checkpoint.clone())
            }
        };
        let mut commits = Vec::with_capacity(acked.len());
        for sink_id in &acked {
            let Some(f) = self.barrier_cp_per_sink.get(sink_id.as_str()) else {
                return Err(anyhow::anyhow!(
                    "sink {sink_id} acknowledged a checkpoint barrier but has no \
                     barrier commit function"
                ));
            };
            commits.push(f(commit.clone()));
        }
        let results = join_all(commits).await;
        // As for batch commits: publish any persisted barrier commit, even when
        // another sink's failed.
        if results.iter().any(Result::is_ok)
            && let Some(g) = &self.checkpoint_generation
        {
            g.bump();
        }
        for result in results {
            result.context("commit a checkpoint barrier")?;
        }
        Ok(())
    }
}

/// Build a sink's barrier commit function over its checkpoint key: a
/// terminal barrier's checkpoint is written as any checkpoint; a generation
/// start reads the stored checkpoint, asks the source's local check
/// ([`Source::checkpoint_generation_start`]) and, on `Move`, writes the start
/// checkpoint.
///
/// The per-sink keys live in the key-value store, which has no
/// compare-and-swap: this read-check-write is correct only because exactly
/// one writer touches a pipeline's per-sink keys - one process per pipeline
/// (the store gate and the pipeline's active-source claim), one delivery task
/// per pipeline, which runs barriers and batch commits strictly in order, and
/// no barrier start while a replay job holds a sink out of live delivery
/// ([`Coordinator::process_barrier`]). A failed read or write returns an
/// error, which fails the barrier: it is never acknowledged.
///
/// [`Source::checkpoint_generation_start`]: deltaforge_core::Source::checkpoint_generation_start
pub fn build_barrier_fn(
    store: Arc<dyn CheckpointStore>,
    key: String,
    source: Arc<dyn deltaforge_core::Source>,
) -> BarrierCpFn {
    use futures::FutureExt;
    Box::new(move |commit: BarrierCommit| {
        let (store, key, source) =
            (Arc::clone(&store), key.clone(), Arc::clone(&source));
        async move {
            match commit {
                BarrierCommit::Checkpoint(cp) => {
                    store.put_raw(&key, cp.as_bytes()).await?;
                }
                BarrierCommit::Start(start) => {
                    let prev = store.get_raw(&key).await?;
                    match source.checkpoint_generation_start(prev.as_deref(), &start) {
                        deltaforge_core::CheckpointStart::Move(cp) => {
                            store.put_raw(&key, cp.as_bytes()).await?;
                        }
                        deltaforge_core::CheckpointStart::Already => {}
                        deltaforge_core::CheckpointStart::Refuse => {
                            return Err(anyhow::anyhow!(
                                "checkpoint {key} cannot start snapshot generation \
                                 {} of chain {}: it is in another chain or lineage, \
                                 a later generation, or unreadable",
                                start.generation,
                                start.snapshot_chain
                            ));
                        }
                    }
                }
            }
            Ok(())
        }
        .boxed()
    })
}

/// Build the commit function for checkpoints.
pub fn build_commit_fn(
    store: Arc<dyn CheckpointStore>,
    key: String,
) -> CommitCpFn<CheckpointMeta> {
    use futures::FutureExt;

    Box::new(move |cp: CheckpointMeta| {
        let store = Arc::clone(&store);
        let key = key.clone();
        async move {
            store.put_raw(&key, cp.as_bytes()).await?;
            debug!(checkpoint_key=%key, bytes=cp.as_bytes().len(), "checkpoint saved");
            Ok(())
        }
        .boxed()
    })
}

/// Build the batch processor function (without a schema context).
pub fn build_batch_processor(
    processors: Arc<[ArcDynProcessor]>,
    pipeline: String,
) -> ProcessBatchFn<CheckpointMeta> {
    build_batch_processor_with_schemas(processors, pipeline, None)
}

/// Build the batch processor function. With a schema context, every
/// distinct schema reference of the batch is resolved and validated (a
/// missing version, a fingerprint or sequence conflict, a value its version
/// does not admit) before any processor sees, let alone mutates, the batch.
pub fn build_batch_processor_with_schemas(
    processors: Arc<[ArcDynProcessor]>,
    pipeline: String,
    schemas: Option<Arc<dyn deltaforge_core::canonical::schema::SchemaContext>>,
) -> ProcessBatchFn<CheckpointMeta> {
    use futures::FutureExt;

    let pipeline_name: Arc<str> = pipeline.into();

    Arc::new(move |events: Vec<Event>| {
        let procs = Arc::clone(&processors);
        let pipeline = Arc::clone(&pipeline_name);
        let schemas = schemas.clone();

        async move {
            let last_cp =
                events.iter().rev().find_map(|e| e.checkpoint()).cloned();

            if procs.is_empty() {
                return Ok(ProcessedBatch {
                    events,
                    last_checkpoint: last_cp,
                });
            }

            // snapshot IDs and resolve the batch's schema versions once,
            // before any processor runs
            let mut ctx = BatchContext::from_batch(&events);
            if let Some(schemas) = &schemas {
                let resolved = deltaforge_core::canonical::schema::ResolvedSchemas::resolve(
                    schemas.as_ref(),
                    &events,
                )
                .await
                .context("resolve the batch's schema versions")?;
                ctx = ctx.with_schemas(Arc::new(resolved));
            }

            let mut batch = events;
            for p in procs.iter() {
                let pid = p.id();
                let start = Instant::now();
                batch = match p.process(batch, &ctx).await {
                    Ok(b) => b,
                    Err(e) => {
                        counter!(
                            "deltaforge_processor_errors_total",
                            "pipeline" => pipeline.to_string(),
                            "processor" => pid.to_string(),
                        )
                        .increment(1);
                        // The incident names the processor and its class.
                        let failure =
                            deltaforge_core::ProcessorFailure::of(pid, &e);
                        return Err(e.context(failure));
                    }
                };

                histogram!(
                    "deltaforge_processor_latency_seconds",
                    "pipeline" => pipeline.to_string(),
                    "processor" => pid.to_string(),
                )
                .record(start.elapsed().as_secs_f64());
            }

            Ok(ProcessedBatch {
                events: batch,
                last_checkpoint: last_cp,
            })
        }
        .boxed()
    })
}

#[cfg(test)]
mod tests {
    use deltaforge_core::CheckpointOrder;

    /// Orders single-byte positions; byte 0 positions never compare.
    struct ByByte;
    impl deltaforge_core::CheckpointComparator for ByByte {
        fn order(&self, a: &[u8], b: &[u8]) -> CheckpointOrder {
            if a[0] == 0 || b[0] == 0 {
                return CheckpointOrder::Incomparable;
            }
            match a[0].cmp(&b[0]) {
                std::cmp::Ordering::Less => CheckpointOrder::Before,
                std::cmp::Ordering::Equal => CheckpointOrder::Equal,
                std::cmp::Ordering::Greater => CheckpointOrder::After,
            }
        }
    }

    /// A batch ends at the boundary equal to an exactly-once position, once.
    #[test]
    fn a_batch_ends_at_each_exactly_once_position() {
        let mut cuts = super::ExactlyOnceCuts::new(
            Arc::new(ByByte),
            vec![vec![5], vec![8]],
        );
        let ends: Vec<bool> = [3u8, 4, 5, 6, 8, 9]
            .iter()
            .map(|p| cuts.reached(&[*p]).unwrap())
            .collect();
        assert_eq!(ends, vec![false, false, true, false, true, false]);
        assert!(!cuts.reached(&[5]).unwrap(), "a position ends one batch");
    }

    /// A position already behind the first boundary is dropped; one crossed
    /// between two boundaries is a straddle and fails closed.
    #[test]
    fn crossing_an_exactly_once_position_fails_closed() {
        let mut behind =
            super::ExactlyOnceCuts::new(Arc::new(ByByte), vec![vec![2]]);
        assert!(!behind.reached(&[4]).unwrap());
        assert!(!behind.reached(&[2]).unwrap(), "dropped once passed");

        let mut crossed =
            super::ExactlyOnceCuts::new(Arc::new(ByByte), vec![vec![5]]);
        assert!(!crossed.reached(&[4]).unwrap());
        let err = crossed.reached(&[6]).unwrap_err();
        assert!(err.to_string().contains("crossed"), "{err}");

        let mut other =
            super::ExactlyOnceCuts::new(Arc::new(ByByte), vec![vec![5]]);
        assert!(!other.reached(&[0]).unwrap(), "incomparable: kept");
        assert!(other.reached(&[5]).unwrap());
    }

    use super::*;
    use deltaforge_core::{CheckpointMeta, SinkError, SinkResult};
    use std::sync::atomic::{AtomicBool, AtomicUsize};

    #[test]
    fn test_effective_batch_config_defaults() {
        let eff = Coordinator::<CheckpointMeta>::effective(&None);
        assert!(eff.max_events.is_some());
        assert!(eff.max_bytes.is_some());
        assert!(eff.max_ms.is_some());
    }

    #[test]
    fn test_effective_batch_config_override() {
        let cfg = Some(BatchConfig {
            max_events: Some(500),
            max_bytes: None,
            max_ms: Some(100),
            respect_source_tx: None,
            max_inflight: None,
            ..BatchConfig::default()
        });

        let eff = Coordinator::<CheckpointMeta>::effective(&cfg);
        assert_eq!(eff.max_events, Some(500));
        assert_eq!(eff.max_ms, Some(100));
        assert!(eff.max_bytes.is_some());
    }

    /// Transaction-aligned batching does not yet support more than one in-flight
    /// batch: a concurrent delivery task could flush half a transaction before
    /// the commit marker arrives. `run` must reject that combination at startup.
    #[tokio::test]
    async fn respect_source_tx_requires_max_inflight_one() {
        use checkpoints::MemCheckpointStore;

        let store = Arc::new(MemCheckpointStore::new().unwrap());
        let sink = MockSink::new("kafka", true);
        let sinks: Vec<ArcDynSink> = vec![Arc::clone(&sink) as ArcDynSink];
        let cp_fn =
            build_commit_fn(store.clone(), "src::sink::kafka".to_string());
        let processors: Arc<[deltaforge_core::ArcDynProcessor]> =
            Arc::from(vec![]);
        let batch_processor =
            build_batch_processor(processors, "test".to_string());

        let coord = Coordinator::builder("test-validate")
            .sinks(sinks)
            .batch_config(Some(BatchConfig {
                respect_source_tx: Some(true),
                max_inflight: Some(2),
                ..BatchConfig::default()
            }))
            .commit_fn("kafka", cp_fn)
            .process_fn(batch_processor)
            .build();

        let (tx, rx) = tokio::sync::mpsc::channel(64);
        drop(tx); // Closed channel: without validation, run() would exit Ok(()).
        let cancel = tokio_util::sync::CancellationToken::new();
        let (_pause_tx, pause_rx) =
            tokio::sync::watch::channel(PauseState::default());

        let err = coord
            .run(rx, cancel, pause_rx)
            .await
            .expect_err("must reject max_inflight > 1 with respect_source_tx");
        let msg = err.to_string();
        assert!(
            msg.contains("respect_source_tx") && msg.contains("max_inflight"),
            "error should explain the constraint, got: {msg}"
        );
    }

    // ── Transaction-aligned batching (respect_source_tx) ─────────────────

    /// Build an in-transaction row event carrying its own per-event checkpoint.
    fn tx_event(id: i64, tx_id: &str, checkpoint: &[u8]) -> Event {
        let source = deltaforge_core::SourceInfo {
            version: "test".into(),
            connector: "mysql".into(),
            name: "test".into(),
            db: "db".into(),
            schema: None,
            table: "t".into(),
            ts_ms: 0,
            snapshot: None,
            position: deltaforge_core::SourcePosition::default(),
        };
        let mut e = Event::new_row(
            deltaforge_core::EventId::mysql_row_server(1, "t", 1, id as u32),
            source,
            deltaforge_core::Op::Create,
            None,
            Some(deltaforge_core::canonical::fixture::row(
                serde_json::json!({ "id": id }),
            )),
            deltaforge_core::TypeMapping::V2,
            0,
            10,
        );
        e.transaction = Some(deltaforge_core::Transaction {
            id: tx_id.to_string(),
            total_order: None,
            data_collection_order: None,
            split: false,
        });
        e.set_checkpoint(CheckpointMeta::from_vec(checkpoint.to_vec()));
        e
    }

    /// Build a coordinator wired to one `MockSink` with the given batch config.
    fn tx_coord(
        store: Arc<checkpoints::MemCheckpointStore>,
        sink: Arc<MockSink>,
        cfg: BatchConfig,
    ) -> Coordinator<CheckpointMeta> {
        coord_with_batch(store, sink, Some(cfg))
    }

    /// A coordinator built exactly as a pipeline builds it from its `batch`
    /// section (`None` = no section).
    fn coord_with_batch(
        store: Arc<checkpoints::MemCheckpointStore>,
        sink: Arc<MockSink>,
        batch: Option<BatchConfig>,
    ) -> Coordinator<CheckpointMeta> {
        let sinks: Vec<ArcDynSink> = vec![Arc::clone(&sink) as ArcDynSink];
        let cp_fn = build_commit_fn(store, "src::sink::kafka".to_string());
        let processors: Arc<[deltaforge_core::ArcDynProcessor]> =
            Arc::from(vec![]);
        let batch_processor =
            build_batch_processor(processors, "test".to_string());
        Coordinator::builder("tx-test")
            .sinks(sinks)
            .batch_config(batch)
            .commit_fn("kafka", cp_fn)
            .process_fn(batch_processor)
            .build()
    }

    /// Like `tx_coord` but with replay capture wired to `journal`.
    fn cap_coord(
        store: Arc<checkpoints::MemCheckpointStore>,
        sink: Arc<MockSink>,
        cfg: BatchConfig,
        journal: Arc<dyn crate::replay_journal::JournalLog>,
        max_envelope_bytes: usize,
    ) -> Coordinator<CheckpointMeta> {
        let sinks: Vec<ArcDynSink> = vec![Arc::clone(&sink) as ArcDynSink];
        let cp_fn = build_commit_fn(store, "src::sink::kafka".to_string());
        let processors: Arc<[deltaforge_core::ArcDynProcessor]> =
            Arc::from(vec![]);
        let batch_processor =
            build_batch_processor(processors, "test".to_string());
        let capture = ReplayCapture {
            journal,
            identity: deltaforge_core::replay::PipelineIdentity {
                pipeline: "p".into(),
                incarnation: "inc-1".into(),
                source_lineage: None,
            },
            max_envelope_bytes,
            registry_seq_fn: Arc::new(|| None),
            recovery: Arc::new(ReplayRecovery::caught_up_now()),
        };
        Coordinator::builder("cap-test")
            .sinks(sinks)
            .batch_config(Some(cfg))
            .commit_fn("kafka", cp_fn)
            .process_fn(batch_processor)
            .replay_capture(capture)
            .build()
    }

    /// A standalone (non-transactional) event, carrying a boundary only when
    /// `boundary_cp` is `Some` (snapshot chunk-final rows do; the rest do not).
    fn snap_event(id: i64, boundary_cp: Option<&[u8]>) -> Event {
        let mut e = tx_event(id, "ignored", b"");
        e.transaction = None;
        e.boundary = boundary_cp.map(|cp| {
            deltaforge_core::SourceBoundary::checkpoint_only(
                CheckpointMeta::from_vec(cp.to_vec()),
            )
        });
        e
    }

    fn cap_cfg(max_events: usize) -> BatchConfig {
        BatchConfig {
            max_events: Some(max_events),
            max_ms: Some(60_000),
            respect_source_tx: Some(true),
            max_inflight: Some(1),
            ..BatchConfig::default()
        }
    }

    /// A tx-aligned config with a short tick so the burst-gather and timer flush promptly
    /// (used by the quiesce tests, which drive events by hand).
    fn quiesce_cfg() -> BatchConfig {
        BatchConfig {
            max_events: Some(1000),
            max_ms: Some(50),
            respect_source_tx: Some(true),
            max_inflight: Some(1),
            ..BatchConfig::default()
        }
    }

    /// Like `cap_coord` but also wired with a quiesce-ack channel.
    fn cap_coord_with_ack(
        store: Arc<checkpoints::MemCheckpointStore>,
        sink: Arc<MockSink>,
        cfg: BatchConfig,
        journal: Arc<dyn crate::replay_journal::JournalLog>,
        ack: tokio::sync::watch::Sender<bool>,
    ) -> Coordinator<CheckpointMeta> {
        let sinks: Vec<ArcDynSink> = vec![Arc::clone(&sink) as ArcDynSink];
        let cp_fn = build_commit_fn(store, "src::sink::kafka".to_string());
        let processors: Arc<[deltaforge_core::ArcDynProcessor]> =
            Arc::from(vec![]);
        let batch_processor =
            build_batch_processor(processors, "test".to_string());
        let capture = ReplayCapture {
            journal,
            identity: deltaforge_core::replay::PipelineIdentity {
                pipeline: "p".into(),
                incarnation: "inc-1".into(),
                source_lineage: None,
            },
            max_envelope_bytes: 0,
            registry_seq_fn: Arc::new(|| None),
            recovery: Arc::new(ReplayRecovery::caught_up_now()),
        };
        Coordinator::builder("cap-test")
            .sinks(sinks)
            .batch_config(Some(cfg))
            .commit_fn("kafka", cp_fn)
            .process_fn(batch_processor)
            .replay_capture(capture)
            .quiesce_ack(ack)
            .build()
    }

    async fn wait_ack(
        rx: &mut tokio::sync::watch::Receiver<bool>,
    ) -> Result<(), tokio::time::error::Elapsed> {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if *rx.borrow_and_update() {
                    break;
                }
                rx.changed().await.unwrap();
            }
        })
        .await
    }

    /// Blocker: a replay quiesce must not acknowledge while a snapshot chunk is still
    /// accumulating (spanning batches), or excluded rows could enter the journal after the
    /// sink is restored. Ack only after the chunk-final boundary closes the accumulator.
    #[tokio::test]
    async fn quiesce_waits_for_open_snapshot_chunk() {
        use checkpoints::MemCheckpointStore;
        let store = Arc::new(MemCheckpointStore::new().unwrap());
        let be: storage::ArcStorageBackend =
            Arc::new(storage::MemoryStorageBackend::new());
        let journal = Arc::new(crate::replay_journal::BackendJournalLog::new(
            be,
            deltaforge_core::replay::PipelineIdentity {
                pipeline: "p".into(),
                incarnation: "inc-1".into(),
                source_lineage: None,
            },
        ));
        let (ack_tx, mut ack_rx) = tokio::sync::watch::channel(false);
        let coord = cap_coord_with_ack(
            store,
            MockSink::new("kafka", true),
            quiesce_cfg(),
            journal,
            ack_tx,
        );
        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let cancel = tokio_util::sync::CancellationToken::new();
        let (pause_tx, pause_rx) =
            tokio::sync::watch::channel(PauseState::default());
        let run = tokio::spawn(coord.run(rx, cancel.clone(), pause_rx));

        // Snapshot chunk in progress (rows without a chunk-final boundary).
        tx.send(SourceItem::event(snap_event(1, None)))
            .await
            .unwrap();
        tx.send(SourceItem::event(snap_event(2, None)))
            .await
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;

        pause_tx.send_modify(|s| s.replay = true);
        // Must NOT acknowledge while the chunk accumulator is open.
        let early = tokio::time::timeout(
            std::time::Duration::from_millis(500),
            wait_ack(&mut ack_rx),
        )
        .await;
        assert!(early.is_err(), "quiesce acked mid snapshot chunk");

        // Chunk-final boundary closes the unit; now the quiesce can ack.
        tx.send(SourceItem::event(snap_event(3, Some(b"chunk-cp"))))
            .await
            .unwrap();
        wait_ack(&mut ack_rx)
            .await
            .expect("quiesce did not ack after the chunk boundary");

        pause_tx.send_modify(|s| s.replay = false);
        drop(tx);
        let _ =
            tokio::time::timeout(std::time::Duration::from_secs(5), run).await;
    }

    /// Blocker: an operator pause must not deadlock a replay quiesce. With a transaction
    /// open, the coordinator keeps consuming to finish it (despite operator=true), then
    /// acknowledges; the operator pause remains in effect afterward.
    #[tokio::test]
    async fn operator_pause_does_not_deadlock_replay_quiesce() {
        use checkpoints::MemCheckpointStore;
        let store = Arc::new(MemCheckpointStore::new().unwrap());
        let sink = MockSink::new("kafka", true);
        let sinks: Vec<ArcDynSink> = vec![Arc::clone(&sink) as ArcDynSink];
        let procs: Arc<[deltaforge_core::ArcDynProcessor]> = Arc::from(vec![]);
        let bp = build_batch_processor(procs, "test".to_string());
        let (ack_tx, mut ack_rx) = tokio::sync::watch::channel(false);
        let coord = Coordinator::builder("op-q")
            .sinks(sinks)
            .batch_config(Some(quiesce_cfg()))
            .commit_fn(
                "kafka",
                build_commit_fn(store.clone(), "src::sink::kafka".to_string()),
            )
            .process_fn(bp)
            .quiesce_ack(ack_tx)
            .build();
        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let cancel = tokio_util::sync::CancellationToken::new();
        let (pause_tx, pause_rx) =
            tokio::sync::watch::channel(PauseState::default());
        let run = tokio::spawn(coord.run(rx, cancel.clone(), pause_rx));

        // Open a transaction (no commit yet).
        tx.send(begin("g1")).await.unwrap();
        tx.send(SourceItem::event(tx_event(1, "g1", b"row")))
            .await
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;

        // Operator pause AND replay quiesce, with the transaction still open.
        pause_tx.send_modify(|s| {
            s.operator = true;
            s.replay = true;
        });
        let early = tokio::time::timeout(
            std::time::Duration::from_millis(400),
            wait_ack(&mut ack_rx),
        )
        .await;
        assert!(early.is_err(), "acked with an open transaction");

        // The commit lets the coordinator finish the unit despite the operator pause.
        tx.send(commit("g1", b"cp-1")).await.unwrap();
        wait_ack(&mut ack_rx)
            .await
            .expect("operator pause deadlocked the replay quiesce");
        assert!(
            pause_tx.borrow().operator,
            "operator pause must remain in effect"
        );

        cancel.cancel();
        drop(tx);
        let _ =
            tokio::time::timeout(std::time::Duration::from_secs(5), run).await;
    }

    /// A journal that always fails, to prove fail-closed capture.
    struct FailingJournal;
    #[async_trait::async_trait]
    impl crate::replay_journal::JournalLog for FailingJournal {
        async fn append(
            &self,
            _p: &deltaforge_core::replay::ReplayEnvelopePayload,
        ) -> Result<storage::LogAppendOutcome> {
            anyhow::bail!("journal unavailable")
        }
        async fn read_since(
            &self,
            _f: u64,
            _l: usize,
        ) -> Result<Vec<deltaforge_core::replay::StoredReplayEnvelope>>
        {
            Ok(vec![])
        }
        async fn stream_meta(&self) -> Result<storage::LogStreamMeta> {
            anyhow::bail!("n/a")
        }
        async fn truncate(
            &self,
            _r: storage::LogTruncateRequest,
        ) -> Result<storage::LogTruncateOutcome> {
            anyhow::bail!("n/a")
        }
    }

    async fn feed_and_run(
        coord: Coordinator<CheckpointMeta>,
        items: Vec<SourceItem>,
    ) -> Result<()> {
        let (tx, rx) = tokio::sync::mpsc::channel(256);
        let cancel = tokio_util::sync::CancellationToken::new();
        let (_pause_tx, pause_rx) =
            tokio::sync::watch::channel(PauseState::default());
        for item in items {
            tx.send(item).await.unwrap();
        }
        drop(tx);
        coord.run(rx, cancel, pause_rx).await
    }

    /// A snapshot chunk whose rows flush across several coordinator batches is
    /// captured as ONE envelope, closed by the chunk-final boundary.
    #[tokio::test]
    async fn snapshot_chunk_across_batches_is_one_envelope() {
        use checkpoints::MemCheckpointStore;
        let store = Arc::new(MemCheckpointStore::new().unwrap());
        let sink = MockSink::new("kafka", true);
        let be: storage::ArcStorageBackend =
            Arc::new(storage::MemoryStorageBackend::new());
        let journal = Arc::new(crate::replay_journal::BackendJournalLog::new(
            be,
            deltaforge_core::replay::PipelineIdentity {
                pipeline: "p".into(),
                incarnation: "inc-1".into(),
                source_lineage: None,
            },
        ));
        let coord = cap_coord(
            store,
            Arc::clone(&sink),
            cap_cfg(2), // small soft limit forces mid-chunk flushes
            journal.clone(),
            0,
        );

        let mut items = Vec::new();
        for i in 1..=4 {
            items.push(SourceItem::event(snap_event(i, None)));
        }
        items.push(SourceItem::event(snap_event(5, Some(b"chunk-cp"))));
        feed_and_run(coord, items).await.unwrap();

        let envs =
            crate::replay_journal::JournalLog::read_since(&*journal, 0, 100)
                .await
                .unwrap();
        assert_eq!(envs.len(), 1, "whole chunk is one envelope");
        assert_eq!(envs[0].payload.events.len(), 5);
        assert_eq!(
            envs[0].payload.boundary.checkpoint_hex,
            hex_of(b"chunk-cp"),
            "envelope boundary is the chunk-final checkpoint"
        );
    }

    fn hex_of(b: &[u8]) -> String {
        b.iter().map(|x| format!("{x:02x}")).collect()
    }

    /// A journal append failure at a commit boundary fails the pipeline and does not
    /// advance the checkpoint.
    #[tokio::test]
    async fn capture_failure_fails_closed_no_checkpoint() {
        use checkpoints::MemCheckpointStore;
        let store = Arc::new(MemCheckpointStore::new().unwrap());
        let sink = MockSink::new("kafka", true);
        let coord = cap_coord(
            store.clone(),
            sink,
            cap_cfg(1000),
            Arc::new(FailingJournal),
            0,
        );
        let res = feed_and_run(
            coord,
            vec![
                begin("g1"),
                SourceItem::event(tx_event(1, "g1", b"row")),
                commit("g1", b"cp-1"),
            ],
        )
        .await;
        assert!(res.is_err(), "capture failure must fail the pipeline");
        assert!(
            store.get_raw("src::sink::kafka").await.unwrap().is_none(),
            "checkpoint must not advance on capture failure"
        );
    }

    /// A partial chunk with no boundary before shutdown captures nothing (the
    /// accumulator is discarded; the source replays the chunk on restart).
    #[tokio::test]
    async fn partial_chunk_without_boundary_captures_nothing() {
        let be: storage::ArcStorageBackend =
            Arc::new(storage::MemoryStorageBackend::new());
        let journal = Arc::new(crate::replay_journal::BackendJournalLog::new(
            be,
            deltaforge_core::replay::PipelineIdentity {
                pipeline: "p".into(),
                incarnation: "inc-1".into(),
                source_lineage: None,
            },
        ));
        let coord = cap_coord(
            Arc::new(checkpoints::MemCheckpointStore::new().unwrap()),
            MockSink::new("kafka", true),
            cap_cfg(1000),
            journal.clone(),
            0,
        );
        feed_and_run(
            coord,
            vec![
                SourceItem::event(snap_event(1, None)),
                SourceItem::event(snap_event(2, None)),
            ],
        )
        .await
        .unwrap();
        let envs =
            crate::replay_journal::JournalLog::read_since(&*journal, 0, 100)
                .await
                .unwrap();
        assert!(envs.is_empty(), "no boundary -> nothing captured");
    }

    /// Replaying the same chunk (e.g. after a restart before the boundary) produces a
    /// single idempotent envelope.
    #[tokio::test]
    async fn replaying_same_chunk_is_idempotent() {
        let be: storage::ArcStorageBackend =
            Arc::new(storage::MemoryStorageBackend::new());
        let chunk = || {
            vec![
                SourceItem::event(snap_event(1, None)),
                SourceItem::event(snap_event(2, None)),
                SourceItem::event(snap_event(3, Some(b"chunk-cp"))),
            ]
        };
        for _ in 0..2 {
            let journal =
                Arc::new(crate::replay_journal::BackendJournalLog::new(
                    be.clone(),
                    deltaforge_core::replay::PipelineIdentity {
                        pipeline: "p".into(),
                        incarnation: "inc-1".into(),
                        source_lineage: None,
                    },
                ));
            let coord = cap_coord(
                Arc::new(checkpoints::MemCheckpointStore::new().unwrap()),
                MockSink::new("kafka", true),
                cap_cfg(1000),
                journal,
                0,
            );
            feed_and_run(coord, chunk()).await.unwrap();
        }
        let journal = crate::replay_journal::BackendJournalLog::new(
            be,
            deltaforge_core::replay::PipelineIdentity {
                pipeline: "p".into(),
                incarnation: "inc-1".into(),
                source_lineage: None,
            },
        );
        let envs =
            crate::replay_journal::JournalLog::read_since(&journal, 0, 100)
                .await
                .unwrap();
        assert_eq!(envs.len(), 1, "same chunk captured exactly once");
    }

    /// An envelope over the size cap fails closed (never split); the checkpoint does
    /// not advance.
    #[tokio::test]
    async fn oversized_envelope_fails_closed() {
        use checkpoints::MemCheckpointStore;
        let store = Arc::new(MemCheckpointStore::new().unwrap());
        let be: storage::ArcStorageBackend =
            Arc::new(storage::MemoryStorageBackend::new());
        let journal = Arc::new(crate::replay_journal::BackendJournalLog::new(
            be,
            deltaforge_core::replay::PipelineIdentity {
                pipeline: "p".into(),
                incarnation: "inc-1".into(),
                source_lineage: None,
            },
        ));
        let coord = cap_coord(
            store.clone(),
            MockSink::new("kafka", true),
            cap_cfg(1000),
            journal.clone(),
            10, // tiny cap: any real envelope exceeds it
        );
        let res = feed_and_run(
            coord,
            vec![
                begin("g1"),
                SourceItem::event(tx_event(1, "g1", b"row")),
                commit("g1", b"cp-1"),
            ],
        )
        .await;
        let err = res.expect_err("oversized envelope must fail closed");
        assert!(
            err.downcast_ref::<OversizedReplayEnvelopeError>().is_some(),
            "expected OversizedReplayEnvelopeError: {err}"
        );
        assert_eq!(
            crate::incidents::classify_coordinator_exit(&err, 0).cause_code,
            deltaforge_core::incident::CauseCode::OversizedReplayEnvelope
        );
        assert!(store.get_raw("src::sink::kafka").await.unwrap().is_none());
        assert!(
            crate::replay_journal::JournalLog::read_since(&*journal, 0, 100)
                .await
                .unwrap()
                .is_empty()
        );
    }

    fn mem_journal() -> Arc<crate::replay_journal::BackendJournalLog> {
        let be: storage::ArcStorageBackend =
            Arc::new(storage::MemoryStorageBackend::new());
        Arc::new(crate::replay_journal::BackendJournalLog::new(
            be,
            deltaforge_core::replay::PipelineIdentity {
                pipeline: "p".into(),
                incarnation: "inc-1".into(),
                source_lineage: None,
            },
        ))
    }

    /// A replay-enabled pipeline must run with transaction-aligned batching; with
    /// `respect_source_tx = false` the legacy path ignores tx markers and would capture
    /// nothing, so startup fails fast rather than journaling silently empty.
    #[tokio::test]
    async fn replay_requires_respect_source_tx() {
        use checkpoints::MemCheckpointStore;
        let store = Arc::new(MemCheckpointStore::new().unwrap());
        let cfg = BatchConfig {
            max_events: Some(1000),
            max_ms: Some(60_000),
            respect_source_tx: Some(false),
            max_inflight: Some(1),
            ..BatchConfig::default()
        };
        let coord = cap_coord(
            store,
            MockSink::new("kafka", true),
            cfg,
            mem_journal(),
            0,
        );
        let err = feed_and_run(coord, vec![])
            .await
            .expect_err("replay + respect_source_tx=false must be rejected");
        let msg = err.to_string();
        assert!(
            msg.contains("replay") && msg.contains("respect_source_tx"),
            "error should explain the constraint, got: {msg}"
        );
    }

    /// A genuine data-less boundary (no accumulated events, a new checkpoint) is a real
    /// commit unit and is captured as an empty envelope.
    #[tokio::test]
    async fn genuine_dataless_boundary_is_captured() {
        let journal = mem_journal();
        let coord = cap_coord(
            Arc::new(checkpoints::MemCheckpointStore::new().unwrap()),
            MockSink::new("kafka", true),
            cap_cfg(1000),
            journal.clone(),
            0,
        );
        feed_and_run(
            coord,
            vec![SourceItem::Boundary {
                boundary: deltaforge_core::SourceBoundary::checkpoint_only(
                    CheckpointMeta::from_vec(b"done-cp".to_vec()),
                ),
            }],
        )
        .await
        .unwrap();
        let envs =
            crate::replay_journal::JournalLog::read_since(&*journal, 0, 100)
                .await
                .unwrap();
        assert_eq!(envs.len(), 1, "data-less boundary is captured");
        assert!(envs[0].payload.events.is_empty());
        assert_eq!(envs[0].payload.boundary.checkpoint_hex, hex_of(b"done-cp"));
    }

    /// A redundant snapshot-completion marker (same checkpoint as the just-captured
    /// chunk-final unit, no new events) does not create a duplicate unit.
    #[tokio::test]
    async fn redundant_snapshot_completion_marker_is_skipped() {
        let journal = mem_journal();
        let coord = cap_coord(
            Arc::new(checkpoints::MemCheckpointStore::new().unwrap()),
            MockSink::new("kafka", true),
            cap_cfg(1000),
            journal.clone(),
            0,
        );
        feed_and_run(
            coord,
            vec![
                SourceItem::event(snap_event(1, Some(b"chunk-cp"))),
                // The source re-emits the completion checkpoint as a data-less boundary.
                SourceItem::Boundary {
                    boundary: deltaforge_core::SourceBoundary::checkpoint_only(
                        CheckpointMeta::from_vec(b"chunk-cp".to_vec()),
                    ),
                },
            ],
        )
        .await
        .unwrap();
        let envs =
            crate::replay_journal::JournalLog::read_since(&*journal, 0, 100)
                .await
                .unwrap();
        assert_eq!(
            envs.len(),
            1,
            "redundant completion marker is not a new unit"
        );
        assert_eq!(envs[0].payload.events.len(), 1);
    }

    /// Two data-less boundaries sharing a checkpoint but carrying DIFFERENT durable
    /// watermarks are distinct commit units and must not be collapsed by dedup.
    #[tokio::test]
    async fn dataless_boundaries_differ_by_watermark() {
        let journal = mem_journal();
        let coord = cap_coord(
            Arc::new(checkpoints::MemCheckpointStore::new().unwrap()),
            MockSink::new("kafka", true),
            cap_cfg(1000),
            journal.clone(),
            0,
        );
        let boundary = |wm: &[u8]| deltaforge_core::SourceBoundary {
            checkpoint: CheckpointMeta::from_vec(b"same-cp".to_vec()),
            durable_watermark: Some(std::sync::Arc::from(wm)),
        };
        feed_and_run(
            coord,
            vec![
                SourceItem::Boundary {
                    boundary: boundary(b"wm-1"),
                },
                SourceItem::Boundary {
                    boundary: boundary(b"wm-2"),
                },
            ],
        )
        .await
        .unwrap();
        let envs =
            crate::replay_journal::JournalLog::read_since(&*journal, 0, 100)
                .await
                .unwrap();
        assert_eq!(
            envs.len(),
            2,
            "same checkpoint + different watermark are distinct units"
        );
        assert_eq!(
            envs[0].payload.boundary.watermark_hex,
            Some(hex_of(b"wm-1"))
        );
        assert_eq!(
            envs[1].payload.boundary.watermark_hex,
            Some(hex_of(b"wm-2"))
        );
    }

    /// Capture fails closed on a raw event with no event id: never store an envelope
    /// with a corrupt identity, and never advance the checkpoint.
    #[tokio::test]
    async fn missing_event_id_fails_closed() {
        use checkpoints::MemCheckpointStore;
        let store = Arc::new(MemCheckpointStore::new().unwrap());
        let journal = mem_journal();
        let coord = cap_coord(
            store.clone(),
            MockSink::new("kafka", true),
            cap_cfg(1000),
            journal.clone(),
            0,
        );
        let mut ev = snap_event(1, Some(b"chunk-cp"));
        ev.event_id = None;
        let res = feed_and_run(coord, vec![SourceItem::event(ev)]).await;
        let err = res.expect_err("missing event_id must fail capture");
        assert!(
            err.downcast_ref::<ReplayCaptureError>().is_some(),
            "expected ReplayCaptureError, got: {err}"
        );
        assert!(
            store.get_raw("src::sink::kafka").await.unwrap().is_none(),
            "checkpoint must not advance"
        );
        assert!(
            crate::replay_journal::JournalLog::read_since(&*journal, 0, 100)
                .await
                .unwrap()
                .is_empty()
        );
    }

    /// A transaction larger than the soft `max_events` limit is delivered whole
    /// (one batch, never split), and the committed checkpoint is the commit
    /// marker's position - not any data event's.
    #[tokio::test]
    async fn tx_not_split_at_soft_limit_and_checkpoints_at_marker() {
        use checkpoints::MemCheckpointStore;
        let store = Arc::new(MemCheckpointStore::new().unwrap());
        let sink = MockSink::new("kafka", true);
        let coord = tx_coord(
            store.clone(),
            Arc::clone(&sink),
            BatchConfig {
                max_events: Some(3),  // soft limit far below the tx size
                max_ms: Some(60_000), // timer must not interfere
                respect_source_tx: Some(true),
                max_inflight: Some(1),
                ..BatchConfig::default()
            },
        );

        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let cancel = tokio_util::sync::CancellationToken::new();
        let (_pause_tx, pause_rx) =
            tokio::sync::watch::channel(PauseState::default());

        tx.send(SourceItem::TxBegin {
            tx_id: "gtid:1".into(),
        })
        .await
        .unwrap();
        for i in 0..10 {
            tx.send(SourceItem::event(tx_event(
                i,
                "gtid:1",
                format!("row-{i}").as_bytes(),
            )))
            .await
            .unwrap();
        }
        tx.send(SourceItem::TxCommit {
            tx_id: "gtid:1".into(),
            boundary: deltaforge_core::SourceBoundary::checkpoint_only(
                CheckpointMeta::from_vec(b"commit-1".to_vec()),
            ),
        })
        .await
        .unwrap();
        drop(tx);

        coord.run(rx, cancel, pause_rx).await.unwrap();

        assert_eq!(
            sink.batch_sizes(),
            vec![10],
            "the 10-event transaction must be delivered as one unsplit batch"
        );
        let cp = store.get_raw("src::sink::kafka").await.unwrap();
        assert_eq!(
            cp.as_deref(),
            Some(&b"commit-1"[..]),
            "checkpoint must be the commit marker's position, not a data row's"
        );
    }

    /// Several whole transactions accumulate into a single batch and flush
    /// together at the soft limit, checkpointing at the last marker.
    #[tokio::test]
    async fn multiple_whole_txs_share_one_batch() {
        use checkpoints::MemCheckpointStore;
        let store = Arc::new(MemCheckpointStore::new().unwrap());
        let sink = MockSink::new("kafka", true);
        let coord = tx_coord(
            store.clone(),
            Arc::clone(&sink),
            BatchConfig {
                max_events: Some(100),
                max_ms: Some(60_000),
                respect_source_tx: Some(true),
                max_inflight: Some(1),
                ..BatchConfig::default()
            },
        );

        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let cancel = tokio_util::sync::CancellationToken::new();
        let (_pause_tx, pause_rx) =
            tokio::sync::watch::channel(PauseState::default());

        for (txn, cp) in [("gtid:1", "cp-1"), ("gtid:2", "cp-2")] {
            tx.send(SourceItem::TxBegin { tx_id: txn.into() })
                .await
                .unwrap();
            for i in 0..2 {
                tx.send(SourceItem::event(tx_event(i, txn, b"row")))
                    .await
                    .unwrap();
            }
            tx.send(SourceItem::TxCommit {
                tx_id: txn.into(),
                boundary: deltaforge_core::SourceBoundary::checkpoint_only(
                    CheckpointMeta::from_vec(cp.as_bytes().to_vec()),
                ),
            })
            .await
            .unwrap();
        }
        drop(tx);

        coord.run(rx, cancel, pause_rx).await.unwrap();

        assert_eq!(
            sink.batch_sizes(),
            vec![4],
            "both whole transactions flush together as one batch on shutdown"
        );
        let cp = store.get_raw("src::sink::kafka").await.unwrap();
        assert_eq!(cp.as_deref(), Some(&b"cp-2"[..]));
    }

    /// A transaction that exceeds `max_tx_events` fails the pipeline
    /// (OversizedTxPolicy::Fail) and never advances the checkpoint.
    #[tokio::test]
    async fn oversized_transaction_fails_pipeline() {
        use checkpoints::MemCheckpointStore;
        let store = Arc::new(MemCheckpointStore::new().unwrap());
        let sink = MockSink::new("kafka", true);
        let coord = tx_coord(
            store.clone(),
            Arc::clone(&sink),
            BatchConfig {
                max_ms: Some(60_000),
                respect_source_tx: Some(true),
                max_inflight: Some(1),
                max_tx_events: Some(3),
                ..BatchConfig::default()
            },
        );

        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let cancel = tokio_util::sync::CancellationToken::new();
        let (_pause_tx, pause_rx) =
            tokio::sync::watch::channel(PauseState::default());

        tx.send(SourceItem::TxBegin {
            tx_id: "gtid:1".into(),
        })
        .await
        .unwrap();
        for i in 0..4 {
            tx.send(SourceItem::event(tx_event(i, "gtid:1", b"row")))
                .await
                .unwrap();
        }
        // No marker: the 4th in-tx event breaches the cap.
        drop(tx);

        let err = coord
            .run(rx, cancel, pause_rx)
            .await
            .expect_err("oversized transaction must fail the pipeline");
        // Assert on the concrete typed error and its structured fields, not a
        // formatted string.
        let oversized = err
            .downcast_ref::<OversizedTxError>()
            .unwrap_or_else(|| panic!("expected OversizedTxError, got: {err}"));
        assert_eq!(oversized.tx_id, "gtid:1");
        assert_eq!(oversized.observed_events, 4);
        assert_eq!(oversized.max_tx_events, 3);
        assert_eq!(oversized.exceeded, OversizedLimit::Events);
        let cp = store.get_raw("src::sink::kafka").await.unwrap();
        assert!(cp.is_none(), "oversized tx must not advance the checkpoint");
    }

    /// The event count at which one open transaction of 10-byte events
    /// breaches `max_tx_bytes = 100`, with or without replay capture.
    async fn breach_at(capture: bool) -> usize {
        use checkpoints::MemCheckpointStore;
        let store = Arc::new(MemCheckpointStore::new().unwrap());
        let sink = MockSink::new("kafka", true);
        let cfg = BatchConfig {
            max_ms: Some(60_000),
            respect_source_tx: Some(true),
            max_inflight: Some(1),
            max_tx_events: Some(1_000),
            max_tx_bytes: Some(100),
            ..BatchConfig::default()
        };
        let coord = if capture {
            let be: storage::ArcStorageBackend =
                Arc::new(storage::MemoryStorageBackend::new());
            let journal =
                Arc::new(crate::replay_journal::BackendJournalLog::new(
                    be,
                    deltaforge_core::replay::PipelineIdentity {
                        pipeline: "p".into(),
                        incarnation: "inc-1".into(),
                        source_lineage: None,
                    },
                ));
            cap_coord(store, Arc::clone(&sink), cfg, journal, 0)
        } else {
            tx_coord(store, Arc::clone(&sink), cfg)
        };
        let mut items = vec![SourceItem::TxBegin {
            tx_id: "gtid:1".into(),
        }];
        for i in 0..20 {
            items.push(SourceItem::event(tx_event(i, "gtid:1", b"row")));
        }
        let err = feed_and_run(coord, items)
            .await
            .expect_err("the transaction passes the byte cap");
        let o = err
            .downcast_ref::<OversizedTxError>()
            .unwrap_or_else(|| panic!("expected OversizedTxError, got: {err}"));
        assert_eq!(o.exceeded, OversizedLimit::Bytes);
        o.observed_events
    }

    /// With replay capture on, the coordinator holds a copy of each event,
    /// so a held event counts twice: the byte cap keeps meaning memory.
    #[tokio::test]
    async fn replay_capture_reaches_the_byte_cap_at_half_the_events() {
        assert_eq!(breach_at(false).await, 11);
        assert_eq!(breach_at(true).await, 6);
    }

    /// `oversized_tx: split` with pieces of 2 and a cap of 3 events.
    fn split_cfg() -> BatchConfig {
        BatchConfig {
            max_events: Some(2),
            max_ms: Some(60_000),
            respect_source_tx: Some(true),
            max_inflight: Some(1),
            max_tx_events: Some(3),
            oversized_tx: Some(deltaforge_config::OversizedTxPolicy::Split),
            ..BatchConfig::default()
        }
    }

    /// A transaction above its cap with `oversized_tx: split` is delivered
    /// in pieces of the batch size, its rows marked `split`, and the
    /// checkpoint moves past it only with its last piece. The next
    /// transaction is whole again.
    #[tokio::test]
    async fn a_split_transaction_is_delivered_in_pieces() {
        use checkpoints::MemCheckpointStore;
        let store = Arc::new(MemCheckpointStore::new().unwrap());
        let sink = MockSink::new("kafka", true);
        let coord = tx_coord(store.clone(), Arc::clone(&sink), split_cfg());
        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let cancel = tokio_util::sync::CancellationToken::new();
        let (_pause_tx, pause_rx) =
            tokio::sync::watch::channel(PauseState::default());
        tx.send(begin("gtid:1")).await.unwrap();
        for i in 0..7 {
            // Rows carry the boundary before their transaction (as MySQL's
            // do), never a position inside it.
            tx.send(SourceItem::event(tx_event(i, "gtid:1", b"cp-0")))
                .await
                .unwrap();
        }
        tx.send(commit("gtid:1", b"cp-1")).await.unwrap();
        tx.send(begin("gtid:2")).await.unwrap();
        for i in 10..12 {
            tx.send(SourceItem::event(tx_event(i, "gtid:2", b"cp-1")))
                .await
                .unwrap();
        }
        tx.send(commit("gtid:2", b"cp-2")).await.unwrap();
        drop(tx);
        coord.run(rx, cancel, pause_rx).await.unwrap();

        // The cap passes at the 4th row: the 3 rows buffered go out in
        // pieces of at most 2 (the batch size), then pieces of 2; the last
        // piece (rows 5, 6) carries the commit.
        assert_eq!(sink.batch_sizes(), vec![2, 1, 2, 2, 2]);
        assert_eq!(sink.ids(), vec![0, 1, 2, 3, 4, 5, 6, 10, 11]);
        // Only each transaction's last row ends it.
        let mut ends = vec![false; 6];
        ends.extend([true, false, true]);
        assert_eq!(sink.tx_ends(), ends);
        let mut splits = vec![true; 7];
        splits.extend([false, false]);
        assert_eq!(sink.splits(), splits);
        assert_eq!(
            store.get_raw("src::sink::kafka").await.unwrap().as_deref(),
            Some(&b"cp-2"[..])
        );
    }

    /// Recovery is done once live ingestion captures a unit at or past the
    /// newest unit retained at the start; not before, and never undone.
    #[test]
    fn replay_recovery_follows_live_capture() {
        let cmp: CheckpointOrderFn = Arc::new(|a, b| match a.cmp(b) {
            std::cmp::Ordering::Less => {
                deltaforge_core::CheckpointOrder::Before
            }
            std::cmp::Ordering::Equal => {
                deltaforge_core::CheckpointOrder::Equal
            }
            std::cmp::Ordering::Greater => {
                deltaforge_core::CheckpointOrder::After
            }
        });
        let r = ReplayRecovery::new(vec![vec![5]], false, Arc::clone(&cmp));
        r.observe(&[3]);
        assert!(!r.caught_up());
        r.observe(&[5]);
        assert!(r.caught_up());
        r.observe(&[1]);
        assert!(r.caught_up(), "never undone");
        // Several targets the source cannot order: every one must be passed.
        let pair: CheckpointOrderFn = Arc::new(|a, b| match (a, b) {
            ([x, _], [y, _]) if x == y => {
                deltaforge_core::CheckpointOrder::Equal
            }
            ([0, a], [0, b]) | ([1, a], [1, b]) => match a.cmp(b) {
                std::cmp::Ordering::Less => {
                    deltaforge_core::CheckpointOrder::Before
                }
                std::cmp::Ordering::Equal => {
                    deltaforge_core::CheckpointOrder::Equal
                }
                std::cmp::Ordering::Greater => {
                    deltaforge_core::CheckpointOrder::After
                }
            },
            ([2, _], _) => deltaforge_core::CheckpointOrder::After,
            _ => deltaforge_core::CheckpointOrder::Incomparable,
        });
        let r = ReplayRecovery::new(vec![vec![0, 5], vec![1, 5]], false, pair);
        r.observe(&[0, 9]);
        assert!(!r.caught_up(), "past one target only");
        r.observe(&[2, 0]);
        assert!(r.caught_up());
        let incomparable: CheckpointOrderFn =
            Arc::new(|_, _| deltaforge_core::CheckpointOrder::Incomparable);
        let r = ReplayRecovery::new(vec![vec![5]], false, incomparable);
        r.observe(&[9]);
        assert!(!r.caught_up(), "incomparable stays waiting");
        assert!(
            ReplayRecovery::new(Vec::new(), false, Arc::clone(&cmp))
                .caught_up(),
            "nothing retained"
        );
    }

    /// `db.table:doc` promoted as `{n: integer}` (required) from commit 0.
    struct DocVersion;

    impl deltaforge_core::doc_schema::DocumentSchemas for DocVersion {
        fn for_table(
            &self,
            table: &str,
            _v: u64,
        ) -> Vec<(String, Arc<deltaforge_core::doc_schema::PromotedDoc>)>
        {
            if table != "db.table" {
                return Vec::new();
            }
            let schema: deltaforge_core::doc_schema::DocSchema =
                serde_json::from_value(serde_json::json!(
                    {"type": "object", "fields": {"n": {"type": "integer", "required": true}}}
                ))
                .unwrap();
            vec![(
                "doc".into(),
                Arc::new(deltaforge_core::doc_schema::PromotedDoc {
                    sequence: 1,
                    fingerprint: schema.fingerprint(),
                    schema,
                }),
            )]
        }
    }

    /// Runs five events (the third misfits its contract) through a
    /// coordinator with a contract `enforce` and optionally a DLQ; returns
    /// the run result, the sink and the DLQ length.
    async fn run_contract(
        enforce: deltaforge_config::ContractEnforce,
        with_dlq: bool,
    ) -> (Result<()>, Arc<MockSink>, u64) {
        use checkpoints::MemCheckpointStore;
        let store = Arc::new(MemCheckpointStore::new().unwrap());
        let backend: storage::ArcStorageBackend =
            Arc::new(storage::MemoryStorageBackend::new());
        let dlq = Arc::new(crate::dlq::DlqWriter::new(
            backend,
            "c".to_string(),
            deltaforge_config::DlqStreamConfig::default(),
            256 * 1024,
        ));
        let sink = MockSink::new("kafka", true);
        let cfg = SchemaSensingConfig {
            enabled: true,
            contracts: vec![deltaforge_config::ContractConfig {
                key: "db.table:doc".into(),
                enforce,
            }],
            ..Default::default()
        };
        let contracts =
            crate::contracts::Contracts::new(&cfg, Arc::new(DocVersion))
                .map(Arc::new);
        let mut b = Coordinator::builder("c")
            .sinks(vec![Arc::clone(&sink) as ArcDynSink])
            .batch_config(Some(BatchConfig {
                max_events: Some(10),
                max_ms: Some(50),
                respect_source_tx: None,
                max_inflight: Some(1),
                ..BatchConfig::default()
            }))
            .commit_fn(
                "kafka",
                build_commit_fn(store, "src::sink::kafka".into()),
            )
            .process_fn(build_batch_processor(Arc::from(vec![]), "c".into()))
            .contracts(contracts);
        if with_dlq {
            b = b.dlq_writer(Arc::clone(&dlq));
        }
        let coord = b.build();
        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let (_p, pause_rx) = tokio::sync::watch::channel(PauseState::default());
        for i in 0..5 {
            let text = if i == 2 {
                r#"{"n": "x"}"#
            } else {
                r#"{"n": 1}"#
            };
            let row = deltaforge_core::CanonicalRow::new(vec![
                (
                    "id".into(),
                    deltaforge_core::CanonicalValue::Db(
                        deltaforge_core::canonical::DbValue::int(
                            i,
                            deltaforge_core::canonical::IntWidth::W64,
                        )
                        .unwrap(),
                    ),
                ),
                (
                    "doc".into(),
                    deltaforge_core::CanonicalValue::Db(
                        deltaforge_core::canonical::DbValue::Json(
                            deltaforge_core::canonical::JsonText::new(
                                text.into(),
                            )
                            .unwrap(),
                        ),
                    ),
                ),
            ])
            .unwrap();
            let mut ev = Event::new_row(
                deltaforge_core::EventId::mysql_row_server(1, "t", 1, i as u32),
                deltaforge_core::SourceInfo {
                    version: "t".into(),
                    connector: "mysql".into(),
                    name: "t".into(),
                    db: "db".into(),
                    schema: None,
                    table: "table".into(),
                    ts_ms: 0,
                    snapshot: None,
                    position: deltaforge_core::SourcePosition::default(),
                },
                deltaforge_core::Op::Create,
                None,
                Some(row),
                deltaforge_core::TypeMapping::V2,
                0,
                0,
            );
            ev.source.position.commit_version = Some(10 + i as u64);
            if i == 4 {
                ev.set_checkpoint(CheckpointMeta::from_vec(b"cp".to_vec()));
            }
            tx.send(SourceItem::event(ev)).await.unwrap();
        }
        drop(tx);
        let r = coord
            .run(rx, tokio_util::sync::CancellationToken::new(), pause_rx)
            .await;
        let n = dlq.len().await.unwrap();
        (r, sink, n)
    }

    /// `dlq`: the misfit goes to the DLQ and to no sink, the rest is
    /// delivered. `fail`, and `dlq` without a DLQ: the batch stops with
    /// `document_contract_violated` before any sink saw it.
    #[tokio::test]
    async fn contracts_route_misfits_before_the_sinks() {
        use deltaforge_config::ContractEnforce;
        let (r, sink, dlq) = run_contract(ContractEnforce::Dlq, true).await;
        r.unwrap();
        assert_eq!(sink.ids(), vec![0, 1, 3, 4]);
        assert_eq!(dlq, 1);
        for (enforce, with_dlq) in
            [(ContractEnforce::Fail, true), (ContractEnforce::Dlq, false)]
        {
            let (r, sink, dlq) = run_contract(enforce, with_dlq).await;
            let err = r.unwrap_err();
            let d = crate::incidents::classify_coordinator_exit(&err, 1);
            assert_eq!(
                d.reason_code,
                deltaforge_core::incident::ReasonCode::DocumentContractViolated,
                "{err:#}"
            );
            assert!(sink.ids().is_empty(), "no sink saw the batch");
            assert_eq!(dlq, 0);
            assert!(!format!("{err:#}").contains("\"x\""), "never the value");
        }
    }

    /// `tx_end` marks only a transaction's last row, whole or split, and no
    /// piece passes the batch size (the rows buffered up to the cap
    /// included): 3 rows whole, then 9 rows with a cap of 5.
    #[tokio::test]
    async fn tx_end_and_piece_sizes_follow_the_limits() {
        use checkpoints::MemCheckpointStore;
        let store = Arc::new(MemCheckpointStore::new().unwrap());
        let sink = MockSink::new("kafka", true);
        let cfg = BatchConfig {
            max_events: Some(2),
            max_ms: Some(60_000),
            respect_source_tx: Some(true),
            max_inflight: Some(1),
            max_tx_events: Some(5),
            oversized_tx: Some(deltaforge_config::OversizedTxPolicy::Split),
            ..BatchConfig::default()
        };
        let coord = tx_coord(store.clone(), Arc::clone(&sink), cfg);
        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let cancel = tokio_util::sync::CancellationToken::new();
        let (_pause_tx, pause_rx) =
            tokio::sync::watch::channel(PauseState::default());
        tx.send(begin("gtid:1")).await.unwrap();
        for i in 0..3 {
            tx.send(SourceItem::event(tx_event(i, "gtid:1", b"cp-0")))
                .await
                .unwrap();
        }
        tx.send(commit("gtid:1", b"cp-1")).await.unwrap();
        tx.send(begin("gtid:2")).await.unwrap();
        for i in 10..19 {
            tx.send(SourceItem::event(tx_event(i, "gtid:2", b"cp-1")))
                .await
                .unwrap();
        }
        tx.send(commit("gtid:2", b"cp-2")).await.unwrap();
        drop(tx);
        coord.run(rx, cancel, pause_rx).await.unwrap();
        let sizes = sink.batch_sizes();
        assert_eq!(sizes[0], 3, "a whole transaction is one batch: {sizes:?}");
        assert!(sizes[1..].iter().all(|n| *n <= 2), "{sizes:?}");
        assert_eq!(sizes[1..].iter().sum::<usize>(), 9);
        let ends = sink.tx_ends();
        let mut want = vec![false, false, true];
        want.extend([false; 8]);
        want.push(true);
        assert_eq!(ends, want);
    }

    /// A processor that drops a transaction's last row does not take its
    /// end with it: the last remaining row of the transaction ends it.
    #[tokio::test]
    async fn tx_end_survives_a_dropped_last_row() {
        let store = Arc::new(checkpoints::MemCheckpointStore::new().unwrap());
        let sink = MockSink::new("kafka", true);
        let cfg = BatchConfig {
            max_events: Some(100),
            max_ms: Some(20),
            respect_source_tx: Some(true),
            max_inflight: Some(1),
            ..BatchConfig::default()
        };
        let r = start(legacy_coord_with(
            store.clone(),
            vec![sink.clone() as ArcDynSink],
            vec![
                Arc::new(DropLastProcessor) as deltaforge_core::ArcDynProcessor
            ],
            None,
            cfg,
        ));
        r.send(vec![begin("gtid:1")]).await;
        r.send(split_rows("gtid:1", 1..4)).await;
        r.send(vec![commit("gtid:1", b"c1")]).await;
        until_stored(&store, "kafka", b"c1").await;
        r.stop().await.unwrap();
        assert_eq!(sink.ids(), vec![1, 2]);
        assert_eq!(sink.tx_ends(), vec![false, true]);
    }

    /// The pieces of a split transaction never move the checkpoint into or
    /// past it: stopped before its commit, the checkpoint is the boundary
    /// before it, so a restart reads it again from its start.
    #[tokio::test]
    async fn a_split_transaction_without_its_commit_keeps_the_checkpoint() {
        use checkpoints::MemCheckpointStore;
        let store = Arc::new(MemCheckpointStore::new().unwrap());
        let sink = MockSink::new("kafka", true);
        let coord = tx_coord(store.clone(), Arc::clone(&sink), split_cfg());
        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let cancel = tokio_util::sync::CancellationToken::new();
        let (_pause_tx, pause_rx) =
            tokio::sync::watch::channel(PauseState::default());
        tx.send(begin("gtid:0")).await.unwrap();
        tx.send(SourceItem::event(tx_event(100, "gtid:0", b"cp-x")))
            .await
            .unwrap();
        tx.send(commit("gtid:0", b"cp-0")).await.unwrap();
        tx.send(begin("gtid:1")).await.unwrap();
        for i in 0..6 {
            tx.send(SourceItem::event(tx_event(i, "gtid:1", b"cp-0")))
                .await
                .unwrap();
        }
        drop(tx);
        coord.run(rx, cancel, pause_rx).await.unwrap();

        // The whole transaction before it goes as its own batch; the split
        // rows 0..2 go as pieces of at most 2 (0, 1 and 2); then the piece
        // 3, 4; row 5 waits for the commit and is discarded at the stop.
        assert_eq!(sink.batch_sizes(), vec![1, 2, 1, 2]);
        assert_eq!(sink.ids(), vec![100, 0, 1, 2, 3, 4]);
        assert_eq!(
            store.get_raw("src::sink::kafka").await.unwrap().as_deref(),
            Some(&b"cp-0"[..])
        );
    }

    /// Runs `items` through a split coordinator; returns the sink.
    async fn run_split(items: Vec<SourceItem>) -> Arc<MockSink> {
        use checkpoints::MemCheckpointStore;
        let store = Arc::new(MemCheckpointStore::new().unwrap());
        let sink = MockSink::new("kafka", true);
        let coord = tx_coord(store, Arc::clone(&sink), split_cfg());
        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let cancel = tokio_util::sync::CancellationToken::new();
        let (_pause_tx, pause_rx) =
            tokio::sync::watch::channel(PauseState::default());
        for item in items {
            tx.send(item).await.unwrap();
        }
        drop(tx);
        coord.run(rx, cancel, pause_rx).await.unwrap();
        sink
    }

    fn tx_rows(
        ids: std::ops::Range<i64>,
        tx_id: &str,
        cp: &[u8],
    ) -> Vec<SourceItem> {
        ids.map(|i| SourceItem::event(tx_event(i, tx_id, cp)))
            .collect()
    }

    fn piece(tx: &str, index: u32, last: bool) -> Option<(String, u32, bool)> {
        Some((tx.to_string(), index, last))
    }

    /// Every piece of a split transaction is labelled: its transaction,
    /// indexes from 0, and `last` only on the piece with the commit.
    #[tokio::test]
    async fn split_pieces_are_labelled() {
        let mut items = vec![begin("gtid:1")];
        items.extend(tx_rows(0..7, "gtid:1", b"cp-0"));
        items.push(commit("gtid:1", b"cp-1"));
        let sink = run_split(items).await;
        assert_eq!(sink.batch_sizes(), vec![2, 1, 2, 2]);
        assert_eq!(
            sink.pieces(),
            vec![
                piece("gtid:1", 0, false),
                piece("gtid:1", 1, false),
                piece("gtid:1", 2, false),
                piece("gtid:1", 3, true),
            ]
        );
    }

    /// The whole transactions buffered before a split are delivered as their
    /// own batch (no piece), before piece 0, which holds only split rows.
    #[tokio::test]
    async fn the_prefix_is_delivered_before_piece_0() {
        let mut items = vec![begin("gtid:0")];
        items.extend(tx_rows(100..101, "gtid:0", b"cp-x"));
        items.push(commit("gtid:0", b"cp-0"));
        items.push(begin("gtid:1"));
        items.extend(tx_rows(0..6, "gtid:1", b"cp-0"));
        items.push(commit("gtid:1", b"cp-1"));
        let sink = run_split(items).await;
        assert_eq!(sink.batch_sizes(), vec![1, 2, 1, 2, 1]);
        assert_eq!(sink.ids(), vec![100, 0, 1, 2, 3, 4, 5]);
        assert_eq!(
            sink.pieces(),
            vec![
                None,
                piece("gtid:1", 0, false),
                piece("gtid:1", 1, false),
                piece("gtid:1", 2, false),
                piece("gtid:1", 3, true),
            ]
        );
    }

    /// A transaction after a split transaction is never inside a piece.
    #[tokio::test]
    async fn a_transaction_after_a_split_is_its_own_batch() {
        let mut items = vec![begin("gtid:1")];
        items.extend(tx_rows(0..5, "gtid:1", b"cp-0"));
        items.push(commit("gtid:1", b"cp-1"));
        items.push(begin("gtid:2"));
        items.extend(tx_rows(10..13, "gtid:2", b"cp-1"));
        items.push(commit("gtid:2", b"cp-2"));
        let sink = run_split(items).await;
        let pieces = sink.pieces();
        let sizes = sink.batch_sizes();
        let ids = sink.ids();
        // The rows of gtid:2 are in batches without a piece.
        let mut at = 0;
        for (size, p) in sizes.iter().zip(&pieces) {
            let batch = &ids[at..at + size];
            if batch.iter().any(|id| *id >= 10) {
                assert!(p.is_none(), "gtid:2 in a piece: {batch:?} {p:?}");
                assert!(batch.iter().all(|id| *id >= 10), "mixed: {batch:?}");
            }
            at += size;
        }
        assert!(
            pieces.iter().flatten().any(|p| p.2),
            "gtid:1 has a last piece"
        );
    }

    /// A source that abandons a split transaction and sends it again
    /// starts its pieces at 0 again.
    #[tokio::test]
    async fn a_tx_abort_restarts_the_piece_count() {
        let mut items = vec![begin("gtid:1")];
        items.extend(tx_rows(0..6, "gtid:1", b"cp-0"));
        items.push(SourceItem::TxAbort {
            tx_id: "gtid:1".into(),
        });
        items.push(begin("gtid:1"));
        items.extend(tx_rows(0..5, "gtid:1", b"cp-0"));
        items.push(commit("gtid:1", b"cp-1"));
        let sink = run_split(items).await;
        assert_eq!(
            sink.pieces(),
            vec![
                piece("gtid:1", 0, false),
                piece("gtid:1", 1, false),
                piece("gtid:1", 2, false),
                piece("gtid:1", 0, false),
                piece("gtid:1", 1, false),
                piece("gtid:1", 2, true),
            ]
        );
    }

    /// The approaching-cap warning fires once per dimension per open transaction:
    /// the byte-cap warning (G3) mirrors the event-cap one, and neither re-fires.
    #[test]
    fn approaching_warning_fires_once_per_dimension() {
        let mut b = BuildingBatch::with_capacity(4);
        // Simulate an open transaction at 90% of a 1000-byte cap, well under the
        // event cap. open_bytes = bytes - committed_bytes (both start committed=0).
        b.bytes = 900;
        maybe_warn_approaching(&mut b, 1_000_000, 1000, "p");
        assert!(b.approaching_bytes_warned, "byte-cap warning should fire");
        assert!(
            !b.approaching_events_warned,
            "event-cap warning should not fire below its threshold"
        );
        // Idempotent: a second call does not reset or re-fire.
        maybe_warn_approaching(&mut b, 1_000_000, 1000, "p");
        assert!(b.approaching_bytes_warned);
        // Closing the open region rearms the warnings for the next transaction.
        b.reset_approaching_warnings();
        assert!(!b.approaching_bytes_warned);
    }

    /// Shutdown mid-transaction discards the uncommitted suffix: only whole
    /// transactions (those with a commit marker) are flushed and checkpointed.
    #[tokio::test]
    async fn shutdown_discards_partial_transaction() {
        use checkpoints::MemCheckpointStore;
        let store = Arc::new(MemCheckpointStore::new().unwrap());
        let sink = MockSink::new("kafka", true);
        let coord = tx_coord(
            store.clone(),
            Arc::clone(&sink),
            BatchConfig {
                max_events: Some(1000),
                max_ms: Some(60_000),
                respect_source_tx: Some(true),
                max_inflight: Some(1),
                ..BatchConfig::default()
            },
        );

        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let cancel = tokio_util::sync::CancellationToken::new();
        let (_pause_tx, pause_rx) =
            tokio::sync::watch::channel(PauseState::default());

        // One whole tx (2 events + marker) ...
        tx.send(SourceItem::TxBegin {
            tx_id: "gtid:1".into(),
        })
        .await
        .unwrap();
        for i in 0..2 {
            tx.send(SourceItem::event(tx_event(i, "gtid:1", b"row")))
                .await
                .unwrap();
        }
        tx.send(SourceItem::TxCommit {
            tx_id: "gtid:1".into(),
            boundary: deltaforge_core::SourceBoundary::checkpoint_only(
                CheckpointMeta::from_vec(b"cp-1".to_vec()),
            ),
        })
        .await
        .unwrap();
        // ... then a partial tx (begin + one event, no marker) to discard.
        tx.send(SourceItem::TxBegin {
            tx_id: "gtid:2".into(),
        })
        .await
        .unwrap();
        tx.send(SourceItem::event(tx_event(99, "gtid:2", b"row")))
            .await
            .unwrap();
        drop(tx);

        coord.run(rx, cancel, pause_rx).await.unwrap();

        assert_eq!(
            sink.batch_sizes(),
            vec![2],
            "only the whole transaction is flushed; the partial suffix is dropped"
        );
        let cp = store.get_raw("src::sink::kafka").await.unwrap();
        assert_eq!(cp.as_deref(), Some(&b"cp-1"[..]));
    }

    /// An empty (or fully source-filtered) transaction carries no events; the
    /// next committed transaction's boundary advances the checkpoint past it.
    #[tokio::test]
    async fn empty_transaction_covered_by_next_boundary() {
        use checkpoints::MemCheckpointStore;
        let store = Arc::new(MemCheckpointStore::new().unwrap());
        let sink = MockSink::new("kafka", true);
        let coord = tx_coord(
            store.clone(),
            Arc::clone(&sink),
            BatchConfig {
                max_events: Some(1000),
                max_ms: Some(60_000),
                respect_source_tx: Some(true),
                max_inflight: Some(1),
                ..BatchConfig::default()
            },
        );

        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let cancel = tokio_util::sync::CancellationToken::new();
        let (_pause_tx, pause_rx) =
            tokio::sync::watch::channel(PauseState::default());

        // Empty transaction: begin immediately followed by commit, no events.
        tx.send(SourceItem::TxBegin {
            tx_id: "gtid:1".into(),
        })
        .await
        .unwrap();
        tx.send(SourceItem::TxCommit {
            tx_id: "gtid:1".into(),
            boundary: deltaforge_core::SourceBoundary::checkpoint_only(
                CheckpointMeta::from_vec(b"empty".to_vec()),
            ),
        })
        .await
        .unwrap();
        // A real transaction follows.
        tx.send(SourceItem::TxBegin {
            tx_id: "gtid:2".into(),
        })
        .await
        .unwrap();
        tx.send(SourceItem::event(tx_event(1, "gtid:2", b"row")))
            .await
            .unwrap();
        tx.send(SourceItem::TxCommit {
            tx_id: "gtid:2".into(),
            boundary: deltaforge_core::SourceBoundary::checkpoint_only(
                CheckpointMeta::from_vec(b"real".to_vec()),
            ),
        })
        .await
        .unwrap();
        drop(tx);

        coord.run(rx, cancel, pause_rx).await.unwrap();

        assert_eq!(sink.batch_sizes(), vec![1]);
        let cp = store.get_raw("src::sink::kafka").await.unwrap();
        assert_eq!(cp.as_deref(), Some(&b"real"[..]));
    }

    /// Run a coordinator over a fixed item stream and return its result. The
    /// channel is closed after the items, so `run` returns once they are drained.
    async fn run_items(
        items: Vec<SourceItem>,
    ) -> (Result<()>, Arc<checkpoints::MemCheckpointStore>) {
        use checkpoints::MemCheckpointStore;
        let store = Arc::new(MemCheckpointStore::new().unwrap());
        let sink = MockSink::new("kafka", true);
        let coord = tx_coord(
            store.clone(),
            sink,
            BatchConfig {
                max_events: Some(1000),
                max_ms: Some(60_000),
                respect_source_tx: Some(true),
                max_inflight: Some(1),
                ..BatchConfig::default()
            },
        );
        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let cancel = tokio_util::sync::CancellationToken::new();
        let (_pause_tx, pause_rx) =
            tokio::sync::watch::channel(PauseState::default());
        for item in items {
            tx.send(item).await.unwrap();
        }
        drop(tx);
        (coord.run(rx, cancel, pause_rx).await, store)
    }

    fn begin(tx_id: &str) -> SourceItem {
        SourceItem::TxBegin {
            tx_id: tx_id.into(),
        }
    }
    fn commit(tx_id: &str, cp: &[u8]) -> SourceItem {
        SourceItem::TxCommit {
            tx_id: tx_id.into(),
            boundary: deltaforge_core::SourceBoundary::checkpoint_only(
                CheckpointMeta::from_vec(cp.to_vec()),
            ),
        }
    }

    /// A commit marker with no matching begin (an unknown or duplicate commit)
    /// is a fatal protocol error - it must not advance any checkpoint.
    #[tokio::test]
    async fn commit_without_begin_is_rejected() {
        let (res, store) = run_items(vec![commit("gtid:1", b"cp")]).await;
        let err = res.expect_err("lone commit must be rejected");
        assert!(
            err.to_string().contains("no open transaction"),
            "unexpected error: {err}"
        );
        assert!(store.get_raw("src::sink::kafka").await.unwrap().is_none());
    }

    /// A duplicate commit marker cannot advance the checkpoint twice.
    #[tokio::test]
    async fn duplicate_commit_is_rejected() {
        let (res, _) = run_items(vec![
            begin("gtid:1"),
            SourceItem::event(tx_event(1, "gtid:1", b"row")),
            commit("gtid:1", b"cp-1"),
            commit("gtid:1", b"cp-1"), // duplicate
        ])
        .await;
        let err = res.expect_err("duplicate commit must be rejected");
        assert!(err.to_string().contains("no open transaction"));
    }

    /// A non-transactional (transaction=None) event arriving while a transaction is
    /// open must be rejected. Otherwise it is treated as a standalone boundary and
    /// can flush/checkpoint mid-transaction, splitting the open transaction - the
    /// failure mode of an unstamped PG transactional logical message. Defense in
    /// depth: even if a source forgets to stamp such an event, the coordinator fails
    /// closed rather than splitting.
    #[tokio::test]
    async fn standalone_event_inside_open_tx_is_rejected() {
        let mut standalone = tx_event(1, "gtid:1", b"row");
        standalone.transaction = None; // simulate an unstamped in-tx event
        let (res, store) =
            run_items(vec![begin("gtid:1"), SourceItem::event(standalone)])
                .await;
        let err = res
            .expect_err("standalone event inside an open tx must be rejected");
        assert!(
            err.to_string().contains("standalone"),
            "unexpected error: {err}"
        );
        assert!(store.get_raw("src::sink::kafka").await.unwrap().is_none());
    }

    /// A second transaction cannot begin before the first commits.
    #[tokio::test]
    async fn nested_begin_is_rejected() {
        let (res, _) = run_items(vec![begin("gtid:1"), begin("gtid:2")]).await;
        let err = res.expect_err("nested begin must be rejected");
        assert!(
            err.to_string().contains("still open"),
            "unexpected error: {err}"
        );
    }

    /// A commit whose id does not match the open transaction is rejected.
    #[tokio::test]
    async fn commit_id_mismatch_is_rejected() {
        let (res, _) = run_items(vec![
            begin("gtid:1"),
            SourceItem::event(tx_event(1, "gtid:1", b"row")),
            commit("gtid:2", b"cp"), // wrong id
        ])
        .await;
        let err = res.expect_err("mismatched commit must be rejected");
        assert!(err.to_string().contains("does not match"));
    }

    /// An in-transaction event whose id does not match the open transaction is
    /// rejected.
    #[tokio::test]
    async fn event_tx_mismatch_is_rejected() {
        let (res, _) = run_items(vec![
            begin("gtid:1"),
            SourceItem::event(tx_event(1, "gtid:2", b"row")),
        ])
        .await;
        let err = res.expect_err("mismatched event must be rejected");
        assert!(err.to_string().contains("was open"));
    }

    /// A transactional event with no open transaction is rejected.
    #[tokio::test]
    async fn event_without_begin_is_rejected() {
        let (res, _) =
            run_items(vec![SourceItem::event(tx_event(1, "gtid:1", b"row"))])
                .await;
        let err = res.expect_err("event without begin must be rejected");
        assert!(err.to_string().contains("no open transaction"));
    }

    /// A well-formed begin→event→commit stream is accepted and checkpoints.
    #[tokio::test]
    async fn well_formed_transaction_is_accepted() {
        let (res, store) = run_items(vec![
            begin("gtid:1"),
            SourceItem::event(tx_event(1, "gtid:1", b"row")),
            commit("gtid:1", b"cp-1"),
        ])
        .await;
        res.expect("well-formed transaction must succeed");
        assert_eq!(
            store.get_raw("src::sink::kafka").await.unwrap().as_deref(),
            Some(&b"cp-1"[..])
        );
    }

    /// A sink excluded by the replay gate receives no live batch and is dropped from
    /// commit-policy evaluation, so a paused required sink does not block the others.
    #[tokio::test]
    async fn replay_gate_excludes_sink_from_delivery_and_commit_policy() {
        use checkpoints::MemCheckpointStore;
        let store = Arc::new(MemCheckpointStore::new().unwrap());
        let kafka = MockSink::new("kafka", true);
        let s3 = MockSink::new("s3", true);
        let sinks: Vec<ArcDynSink> = vec![
            Arc::clone(&kafka) as ArcDynSink,
            Arc::clone(&s3) as ArcDynSink,
        ];
        let gate = Arc::new(crate::replay_gate::ReplaySinkGate::new());
        gate.exclude(["s3".to_string()]);
        let procs: Arc<[deltaforge_core::ArcDynProcessor]> = Arc::from(vec![]);
        let batch_processor = build_batch_processor(procs, "test".to_string());
        let coord = Coordinator::builder("gate-test")
            .sinks(sinks)
            .batch_config(Some(BatchConfig {
                max_events: Some(1000),
                max_ms: Some(60_000),
                respect_source_tx: Some(true),
                max_inflight: Some(1),
                ..BatchConfig::default()
            }))
            .commit_policy(Some(CommitPolicy::Required))
            .commit_fn(
                "kafka",
                build_commit_fn(store.clone(), "src::sink::kafka".to_string()),
            )
            .commit_fn(
                "s3",
                build_commit_fn(store.clone(), "src::sink::s3".to_string()),
            )
            .process_fn(batch_processor)
            .replay_gate(gate)
            .build();

        feed_and_run(
            coord,
            vec![
                begin("g1"),
                SourceItem::event(tx_event(1, "g1", b"row")),
                commit("g1", b"cp-1"),
            ],
        )
        .await
        .expect("live delivery succeeds while a required sink is gated out");

        assert_eq!(kafka.delivery_count(), 1, "live sink received the batch");
        assert_eq!(s3.delivery_count(), 0, "excluded sink received nothing");
        assert_eq!(
            store.get_raw("src::sink::kafka").await.unwrap().as_deref(),
            Some(&b"cp-1"[..]),
            "live sink checkpoint advanced (policy satisfied over live sinks)"
        );
        assert!(
            store.get_raw("src::sink::s3").await.unwrap().is_none(),
            "excluded sink checkpoint did not advance"
        );
    }

    /// The finished spans of `pipeline`'s batch traces: (root, children).
    fn batch_traces(
        pipeline: &str,
    ) -> Vec<(
        opentelemetry_sdk::trace::SpanData,
        Vec<opentelemetry_sdk::trace::SpanData>,
    )> {
        crate::test_traces::traces(o11y::otlp::trace::BATCH, pipeline)
    }

    fn traced_coord(
        pipeline: &str,
        store: Arc<checkpoints::MemCheckpointStore>,
        sinks: &[Arc<MockSink>],
    ) -> Coordinator<CheckpointMeta> {
        let mut b = Coordinator::builder(pipeline)
            .sinks(
                sinks
                    .iter()
                    .map(|s| Arc::clone(s) as ArcDynSink)
                    .collect::<Vec<_>>(),
            )
            .batch_config(Some(BatchConfig {
                max_events: Some(1000),
                max_ms: Some(60_000),
                respect_source_tx: Some(true),
                max_inflight: Some(1),
                ..BatchConfig::default()
            }))
            .commit_policy(Some(CommitPolicy::Required))
            .process_fn(build_batch_processor(
                Arc::from(vec![]),
                pipeline.to_string(),
            ));
        for s in sinks {
            b = b.commit_fn(
                &s.id,
                build_commit_fn(store.clone(), format!("src::sink::{}", s.id)),
            );
        }
        b.build()
    }

    /// A delivered batch is one trace: a `pipeline.batch` root whose
    /// children are its source time, processors, one delivery per sink and
    /// the checkpoint commit, all inside the root.
    #[tokio::test]
    async fn a_delivered_batch_is_one_trace() {
        use checkpoints::MemCheckpointStore;
        crate::test_traces::traced();
        let store = Arc::new(MemCheckpointStore::new().unwrap());
        let sinks = [MockSink::new("kafka", true), MockSink::new("s3", false)];
        feed_and_run(
            traced_coord("trace-ok", store, &sinks),
            vec![
                begin("t1"),
                SourceItem::event(tx_event(1, "t1", b"r1")),
                SourceItem::event(tx_event(2, "t1", b"r2")),
                commit("t1", b"cp-1"),
            ],
        )
        .await
        .expect("the batch is delivered");

        let traces = batch_traces("trace-ok");
        assert_eq!(traces.len(), 1, "one trace per delivered batch");
        let (root, children) = &traces[0];
        assert_eq!(root.status, opentelemetry::trace::Status::Unset);
        assert!(root.attributes.contains(&opentelemetry::KeyValue::new(
            "deltaforge.batch.events",
            2i64
        )));
        let mut names: Vec<_> =
            children.iter().map(|s| s.name.to_string()).collect();
        names.sort();
        assert_eq!(
            names,
            [
                "checkpoint.commit",
                "processors",
                "sink.deliver",
                "sink.deliver",
                "source.batch"
            ]
        );
        for c in children {
            assert!(
                c.start_time >= root.start_time && c.end_time <= root.end_time,
                "{} lies inside the batch span",
                c.name
            );
        }
        let sink_ids: std::collections::BTreeSet<_> = children
            .iter()
            .filter(|s| s.name == "sink.deliver")
            .flat_map(|s| s.attributes.iter())
            .filter(|kv| kv.key.as_str() == "deltaforge.sink")
            .map(|kv| kv.value.to_string())
            .collect();
        assert_eq!(sink_ids, ["kafka".to_string(), "s3".to_string()].into());
    }

    /// A failed delivery marks the sink's span and the batch trace failed.
    #[tokio::test]
    async fn a_failed_delivery_marks_the_batch_trace_failed() {
        use checkpoints::MemCheckpointStore;
        crate::test_traces::traced();
        let store = Arc::new(MemCheckpointStore::new().unwrap());
        let sink = MockSink::new("kafka", true);
        sink.set_fail(true);
        feed_and_run(
            traced_coord("trace-fail", store, std::slice::from_ref(&sink)),
            vec![
                begin("t1"),
                SourceItem::event(tx_event(1, "t1", b"r1")),
                commit("t1", b"cp-1"),
            ],
        )
        .await
        .expect_err("a required sink failure stops the coordinator");

        let traces = batch_traces("trace-fail");
        assert_eq!(traces.len(), 1);
        let (root, children) = &traces[0];
        assert!(
            matches!(root.status, opentelemetry::trace::Status::Error { .. }),
            "{:?}",
            root.status
        );
        let deliver = children
            .iter()
            .find(|s| s.name == "sink.deliver")
            .expect("the sink's delivery span");
        assert!(
            matches!(
                &deliver.status,
                opentelemetry::trace::Status::Error { description }
                    if description.contains("mock failure")
            ),
            "{:?}",
            deliver.status
        );
        assert!(
            children.iter().all(|s| s.name != "checkpoint.commit"),
            "nothing is committed"
        );
    }

    /// A replay quiesce is acknowledged only after the coordinator reaches a commit-unit
    /// boundary and drains in-flight delivery: the pending transaction is flushed and
    /// delivered before the ack, proving the barrier is real (not a fixed sleep).
    #[tokio::test]
    async fn quiesce_acknowledges_after_boundary_and_drain() {
        use checkpoints::MemCheckpointStore;
        let store = Arc::new(MemCheckpointStore::new().unwrap());
        let sink = MockSink::new("kafka", true);
        let sinks: Vec<ArcDynSink> = vec![Arc::clone(&sink) as ArcDynSink];
        let procs: Arc<[deltaforge_core::ArcDynProcessor]> = Arc::from(vec![]);
        let bp = build_batch_processor(procs, "test".to_string());
        let (ack_tx, mut ack_rx) = tokio::sync::watch::channel(false);
        let coord = Coordinator::builder("q-test")
            .sinks(sinks)
            .batch_config(Some(BatchConfig {
                max_events: Some(1000),
                max_ms: Some(60_000),
                respect_source_tx: Some(true),
                max_inflight: Some(1),
                ..BatchConfig::default()
            }))
            .commit_fn(
                "kafka",
                build_commit_fn(store.clone(), "src::sink::kafka".to_string()),
            )
            .process_fn(bp)
            .quiesce_ack(ack_tx)
            .build();

        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let cancel = tokio_util::sync::CancellationToken::new();
        let (pause_tx, pause_rx) =
            tokio::sync::watch::channel(PauseState::default());
        let run = tokio::spawn(coord.run(rx, cancel.clone(), pause_rx));

        // Feed one whole transaction; with a long timer it stays in `building`.
        tx.send(begin("g1")).await.unwrap();
        tx.send(SourceItem::event(tx_event(1, "g1", b"row")))
            .await
            .unwrap();
        tx.send(commit("g1", b"cp-1")).await.unwrap();
        // Let the coordinator consume + build the transaction before quiescing.
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;

        // Request a replay quiesce and wait for the acknowledgement.
        pause_tx.send_modify(|s| s.replay = true);
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if *ack_rx.borrow_and_update() {
                    break;
                }
                ack_rx.changed().await.unwrap();
            }
        })
        .await
        .expect("quiesce was not acknowledged in time");

        // Acknowledged means the pending unit was flushed and delivered (drained).
        assert_eq!(sink.delivery_count(), 1);

        pause_tx.send_modify(|s| s.replay = false);
        drop(tx);
        let _ =
            tokio::time::timeout(std::time::Duration::from_secs(5), run).await;
    }

    /// Drops every event - models a transaction whose rows are all filtered by a
    /// processor.
    struct DropAllProcessor;
    #[async_trait::async_trait]
    impl deltaforge_core::Processor for DropAllProcessor {
        fn id(&self) -> &str {
            "drop-all"
        }
        async fn process(
            &self,
            _events: Vec<Event>,
            _ctx: &BatchContext,
        ) -> anyhow::Result<Vec<Event>> {
            Ok(Vec::new())
        }
        fn identity_digest(&self) -> &str {
            "drop-all-v1"
        }
    }

    /// A transaction whose every event is processor-filtered still advances the
    /// commit checkpoint: the marker's position rides on the pre-processing
    /// events, so the boundary is committed even though nothing is delivered.
    #[tokio::test]
    async fn fully_filtered_transaction_still_checkpoints() {
        use checkpoints::MemCheckpointStore;
        let store = Arc::new(MemCheckpointStore::new().unwrap());
        let sink = MockSink::new("kafka", true);
        let sinks: Vec<ArcDynSink> = vec![Arc::clone(&sink) as ArcDynSink];
        let cp_fn =
            build_commit_fn(store.clone(), "src::sink::kafka".to_string());
        let procs: Arc<[deltaforge_core::ArcDynProcessor]> =
            Arc::from(vec![Arc::new(DropAllProcessor) as _]);
        let batch_processor = build_batch_processor(procs, "test".to_string());
        let coord = Coordinator::builder("tx-test")
            .sinks(sinks)
            .batch_config(Some(BatchConfig {
                max_events: Some(1000),
                max_ms: Some(60_000),
                respect_source_tx: Some(true),
                max_inflight: Some(1),
                ..BatchConfig::default()
            }))
            .commit_fn("kafka", cp_fn)
            .process_fn(batch_processor)
            .build();

        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let cancel = tokio_util::sync::CancellationToken::new();
        let (_pause_tx, pause_rx) =
            tokio::sync::watch::channel(PauseState::default());

        tx.send(SourceItem::TxBegin {
            tx_id: "gtid:1".into(),
        })
        .await
        .unwrap();
        for i in 0..3 {
            tx.send(SourceItem::event(tx_event(i, "gtid:1", b"row")))
                .await
                .unwrap();
        }
        tx.send(SourceItem::TxCommit {
            tx_id: "gtid:1".into(),
            boundary: deltaforge_core::SourceBoundary::checkpoint_only(
                CheckpointMeta::from_vec(b"cp-1".to_vec()),
            ),
        })
        .await
        .unwrap();
        drop(tx);

        coord.run(rx, cancel, pause_rx).await.unwrap();

        assert_eq!(sink.delivery_count(), 0, "all events were filtered");
        let cp = store.get_raw("src::sink::kafka").await.unwrap();
        assert_eq!(
            cp.as_deref(),
            Some(&b"cp-1"[..]),
            "a fully-filtered transaction must still advance the checkpoint"
        );
    }

    /// A completed transaction that never reaches the soft size limit is flushed
    /// by the timer once the source goes idle - while it stays open (no marker)
    /// the timer must not flush it.
    #[tokio::test]
    async fn timer_flushes_whole_tx_when_idle() {
        use checkpoints::MemCheckpointStore;
        let store = Arc::new(MemCheckpointStore::new().unwrap());
        let sink = MockSink::new("kafka", true);
        let coord = tx_coord(
            store.clone(),
            Arc::clone(&sink),
            BatchConfig {
                max_events: Some(1000), // never reached
                max_ms: Some(50),       // short timer
                respect_source_tx: Some(true),
                max_inflight: Some(1),
                ..BatchConfig::default()
            },
        );

        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let cancel = tokio_util::sync::CancellationToken::new();
        let (_pause_tx, pause_rx) =
            tokio::sync::watch::channel(PauseState::default());

        tx.send(SourceItem::TxBegin {
            tx_id: "gtid:1".into(),
        })
        .await
        .unwrap();
        for i in 0..2 {
            tx.send(SourceItem::event(tx_event(i, "gtid:1", b"row")))
                .await
                .unwrap();
        }
        tx.send(SourceItem::TxCommit {
            tx_id: "gtid:1".into(),
            boundary: deltaforge_core::SourceBoundary::checkpoint_only(
                CheckpointMeta::from_vec(b"cp-1".to_vec()),
            ),
        })
        .await
        .unwrap();
        // Keep the channel open (idle source at the WAL tail).

        let cancel_c = cancel.clone();
        let sink_c = Arc::clone(&sink);
        let waiter = tokio::spawn(async move {
            let deadline = Instant::now() + Duration::from_secs(2);
            loop {
                if sink_c.delivery_count() >= 2 {
                    cancel_c.cancel();
                    return true;
                }
                if Instant::now() > deadline {
                    cancel_c.cancel();
                    return false;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        });

        coord.run(rx, cancel, pause_rx).await.unwrap();
        assert!(
            waiter.await.unwrap(),
            "timer should flush the idle whole tx"
        );
        assert_eq!(sink.batch_sizes(), vec![2]);
        let cp = store.get_raw("src::sink::kafka").await.unwrap();
        assert_eq!(cp.as_deref(), Some(&b"cp-1"[..]));
    }

    /// The soft `max_events` limit closes a batch only at a commit boundary:
    /// transactions accumulate until a marker pushes the batch past the limit,
    /// splitting the stream into batches that each contain whole transactions.
    #[tokio::test]
    async fn soft_limit_splits_batches_at_tx_boundaries() {
        use checkpoints::MemCheckpointStore;
        let store = Arc::new(MemCheckpointStore::new().unwrap());
        let sink = MockSink::new("kafka", true);
        let coord = tx_coord(
            store.clone(),
            Arc::clone(&sink),
            BatchConfig {
                max_events: Some(3),
                max_ms: Some(60_000),
                respect_source_tx: Some(true),
                max_inflight: Some(1),
                ..BatchConfig::default()
            },
        );

        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let cancel = tokio_util::sync::CancellationToken::new();
        let (_pause_tx, pause_rx) =
            tokio::sync::watch::channel(PauseState::default());

        for (txn, cp) in
            [("gtid:1", "cp-1"), ("gtid:2", "cp-2"), ("gtid:3", "cp-3")]
        {
            tx.send(SourceItem::TxBegin { tx_id: txn.into() })
                .await
                .unwrap();
            for i in 0..2 {
                tx.send(SourceItem::event(tx_event(i, txn, b"row")))
                    .await
                    .unwrap();
            }
            tx.send(SourceItem::TxCommit {
                tx_id: txn.into(),
                boundary: deltaforge_core::SourceBoundary::checkpoint_only(
                    CheckpointMeta::from_vec(cp.as_bytes().to_vec()),
                ),
            })
            .await
            .unwrap();
        }
        drop(tx);

        coord.run(rx, cancel, pause_rx).await.unwrap();

        // tx1+tx2 (4 events) cross the limit at tx2's marker → one batch; tx3
        // (2 events) flushes on shutdown → second batch. Neither splits a tx.
        assert_eq!(sink.batch_sizes(), vec![4, 2]);
        let cp = store.get_raw("src::sink::kafka").await.unwrap();
        assert_eq!(cp.as_deref(), Some(&b"cp-3"[..]));
    }

    /// G4: the stream ends immediately BEFORE a COMMIT. The open transaction is
    /// discarded and no checkpoint advances - on restart the source replays it whole.
    #[tokio::test]
    async fn disconnect_before_commit_discards_and_no_checkpoint() {
        let (res, store) = run_items(vec![
            begin("gtid:1"),
            SourceItem::event(tx_event(1, "gtid:1", b"r1")),
            SourceItem::event(tx_event(2, "gtid:1", b"r2")),
            // stream ends here: no commit marker
        ])
        .await;
        res.expect("clean stream end");
        assert!(
            store.get_raw("src::sink::kafka").await.unwrap().is_none(),
            "a partial tx (disconnect before COMMIT) must not checkpoint"
        );
    }

    fn abort(tx_id: &str) -> SourceItem {
        SourceItem::TxAbort {
            tx_id: tx_id.into(),
        }
    }

    /// Items through a transaction-aligned (or legacy) coordinator; the
    /// delivered row ids in order and the per-sink checkpoint.
    async fn deliver(
        items: Vec<SourceItem>,
        respect_source_tx: bool,
        max_events: usize,
    ) -> (Result<()>, Vec<i64>, Option<Vec<u8>>) {
        deliver_with(
            Some(BatchConfig {
                max_events: Some(max_events),
                max_ms: Some(60_000),
                respect_source_tx: Some(respect_source_tx),
                max_inflight: Some(1),
                ..BatchConfig::default()
            }),
            items,
        )
        .await
    }

    async fn deliver_with(
        batch: Option<BatchConfig>,
        items: Vec<SourceItem>,
    ) -> (Result<()>, Vec<i64>, Option<Vec<u8>>) {
        use checkpoints::MemCheckpointStore;
        let store = Arc::new(MemCheckpointStore::new().unwrap());
        let sink = MockSink::new("kafka", true);
        let coord = coord_with_batch(store.clone(), Arc::clone(&sink), batch);
        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let cancel = tokio_util::sync::CancellationToken::new();
        let (_pause_tx, pause_rx) =
            tokio::sync::watch::channel(PauseState::default());
        for item in items {
            tx.send(item).await.unwrap();
        }
        drop(tx);
        let res = coord.run(rx, cancel, pause_rx).await;
        let cp = store.get_raw("src::sink::kafka").await.unwrap();
        (res, sink.ids(), cp)
    }

    /// The source's stream is cut inside a transaction; the source abandons it
    /// (TxAbort) and sends it again from its BEGIN. Transaction-aligned: the
    /// buffered prefix is dropped, the replay is delivered once in order, and
    /// only its commit advances the checkpoint.
    #[tokio::test]
    async fn an_abandoned_transaction_is_delivered_once_from_its_replay() {
        let (res, ids, cp) = deliver(
            vec![
                begin("t1"),
                SourceItem::event(tx_event(1, "t1", b"r1")),
                commit("t1", b"cp-1"),
                begin("t2"),
                SourceItem::event(tx_event(10, "t2", b"r10")),
                SourceItem::event(tx_event(11, "t2", b"r11")),
                abort("t2"),
                begin("t2"),
                SourceItem::event(tx_event(10, "t2", b"r10")),
                SourceItem::event(tx_event(11, "t2", b"r11")),
                SourceItem::event(tx_event(12, "t2", b"r12")),
                commit("t2", b"cp-2"),
            ],
            true,
            1000,
        )
        .await;
        res.expect("an abort followed by the replay is a valid stream");
        assert_eq!(ids, vec![1, 10, 11, 12], "once each, in order");
        assert_eq!(cp.as_deref(), Some(&b"cp-2"[..]));
    }

    /// With replay capture on, the abandoned attempt never enters the journal:
    /// the transaction's envelope holds its replay only, once.
    #[tokio::test]
    async fn an_abandoned_transaction_is_captured_once() {
        use checkpoints::MemCheckpointStore;
        let journal = mem_journal();
        let coord = cap_coord(
            Arc::new(MemCheckpointStore::new().unwrap()),
            MockSink::new("kafka", true),
            cap_cfg(1000),
            journal.clone(),
            0,
        );
        feed_and_run(
            coord,
            vec![
                begin("t2"),
                SourceItem::event(tx_event(10, "t2", b"r10")),
                abort("t2"),
                begin("t2"),
                SourceItem::event(tx_event(10, "t2", b"r10")),
                SourceItem::event(tx_event(11, "t2", b"r11")),
                commit("t2", b"cp-2"),
            ],
        )
        .await
        .unwrap();
        let envs =
            crate::replay_journal::JournalLog::read_since(&*journal, 0, 100)
                .await
                .unwrap();
        assert_eq!(envs.len(), 1);
        let ids: Vec<i64> = envs[0]
            .payload
            .events
            .iter()
            .filter_map(|e| {
                let ev = Event::from_durable(e.event.clone()).ok()?;
                deltaforge_core::canonical::view::value_view(
                    ev.after.as_ref()?.get("id")?,
                    deltaforge_core::TypeMapping::V2,
                )?
                .as_i64()
            })
            .collect();
        assert_eq!(ids, vec![10, 11], "the replay only, once");
    }

    /// A transaction abandoned and replayed, as a source sends it.
    fn abandoned_and_replayed() -> Vec<SourceItem> {
        vec![
            begin("t2"),
            SourceItem::event(tx_event(10, "t2", b"r10")),
            SourceItem::event(tx_event(11, "t2", b"r11")),
            SourceItem::event(tx_event(12, "t2", b"r12")),
            abort("t2"),
            begin("t2"),
            SourceItem::event(tx_event(10, "t2", b"r10")),
            SourceItem::event(tx_event(11, "t2", b"r11")),
            SourceItem::event(tx_event(12, "t2", b"r12")),
            commit("t2", b"cp-2"),
        ]
    }

    /// A pipeline that does not set `respect_source_tx` (no `batch` section,
    /// or a section without the key, deserialized as a pipeline spec is)
    /// respects source transactions: an abandoned prefix is discarded, never
    /// duplicated, even when the batch size would have flushed it.
    #[tokio::test]
    async fn an_omitted_respect_source_tx_respects_source_transactions() {
        let partial: BatchConfig =
            serde_yaml::from_str("max_events: 1\nmax_ms: 60000\n").unwrap();
        assert_eq!(partial.respect_source_tx, Some(true));
        for batch in [None, Some(partial)] {
            let (res, ids, cp) =
                deliver_with(batch, abandoned_and_replayed()).await;
            res.expect("valid stream");
            assert_eq!(ids, vec![10, 11, 12], "delivered once");
            assert_eq!(cp.as_deref(), Some(&b"cp-2"[..]));
        }
    }

    /// `respect_source_tx: false` is an explicit opt-out: a prefix flushed
    /// before the abort is delivered again by the replay (may_duplicate).
    #[tokio::test]
    async fn an_explicit_false_opts_into_possible_duplicates() {
        let batch: BatchConfig = serde_yaml::from_str(
            "respect_source_tx: false\nmax_events: 1\nmax_ms: 60000\n",
        )
        .unwrap();
        let (res, ids, _) =
            deliver_with(Some(batch), abandoned_and_replayed()).await;
        res.expect("valid stream");
        assert_eq!(ids, vec![10, 11, 12, 10, 11, 12]);
    }

    /// An abandoned transaction whose replay has not arrived yet advances
    /// nothing: the checkpoint stays at the last whole transaction.
    #[tokio::test]
    async fn an_abandoned_transaction_advances_no_checkpoint() {
        let (res, ids, cp) = deliver(
            vec![
                begin("t1"),
                SourceItem::event(tx_event(1, "t1", b"r1")),
                commit("t1", b"cp-1"),
                begin("t2"),
                SourceItem::event(tx_event(10, "t2", b"r10")),
                abort("t2"),
            ],
            true,
            1000,
        )
        .await;
        res.expect("clean stream end");
        assert_eq!(ids, vec![1]);
        assert_eq!(cp.as_deref(), Some(&b"cp-1"[..]));
    }

    /// An abort must name the open transaction.
    #[tokio::test]
    async fn an_abort_of_another_transaction_is_a_protocol_error() {
        for items in [vec![begin("t1"), abort("t2")], vec![abort("t1")]] {
            let (res, ids, cp) = deliver(items, true, 1000).await;
            let err = res.expect_err("protocol error");
            assert!(
                matches!(
                    err.downcast_ref::<TxProtocolError>(),
                    Some(TxProtocolError::AbortMismatch { .. })
                ),
                "{err:?}"
            );
            assert!(ids.is_empty() && cp.is_none());
        }
    }

    /// Without transaction alignment rows flush by size, so a prefix of the
    /// abandoned transaction may already be delivered; the replay delivers it
    /// again (documented at-least-once duplicates), and no row is lost.
    #[tokio::test]
    async fn without_alignment_an_abandoned_prefix_is_delivered_again() {
        let (res, ids, _) = deliver(
            vec![
                begin("t2"),
                SourceItem::event(tx_event(10, "t2", b"r10")),
                SourceItem::event(tx_event(11, "t2", b"r11")),
                SourceItem::event(tx_event(12, "t2", b"r12")),
                abort("t2"),
                begin("t2"),
                SourceItem::event(tx_event(10, "t2", b"r10")),
                SourceItem::event(tx_event(11, "t2", b"r11")),
                SourceItem::event(tx_event(12, "t2", b"r12")),
                commit("t2", b"cp-2"),
            ],
            false,
            1,
        )
        .await;
        res.expect("valid stream");
        assert_eq!(ids, vec![10, 11, 12, 10, 11, 12]);
    }

    /// G4: the stream ends immediately AFTER a COMMIT. The whole transaction is
    /// flushed and the checkpoint is the commit marker's position.
    #[tokio::test]
    async fn disconnect_after_commit_flushes_and_checkpoints() {
        let (res, store) = run_items(vec![
            begin("gtid:1"),
            SourceItem::event(tx_event(1, "gtid:1", b"r1")),
            commit("gtid:1", b"cp-1"),
            // stream ends right after the commit marker
        ])
        .await;
        res.expect("clean stream end");
        assert_eq!(
            store.get_raw("src::sink::kafka").await.unwrap().as_deref(),
            Some(&b"cp-1"[..]),
            "a committed tx (disconnect after COMMIT) checkpoints at the marker"
        );
    }

    /// G5: the flush timer must never flush an open (uncommitted) transaction, no
    /// matter how long the source sits mid-transaction.
    #[tokio::test]
    async fn timer_does_not_flush_partial_transaction() {
        use checkpoints::MemCheckpointStore;
        let store = Arc::new(MemCheckpointStore::new().unwrap());
        let sink = MockSink::new("kafka", true);
        let coord = tx_coord(
            store.clone(),
            Arc::clone(&sink),
            BatchConfig {
                max_events: Some(1000),
                max_ms: Some(50), // short timer, many chances to fire
                respect_source_tx: Some(true),
                max_inflight: Some(1),
                ..BatchConfig::default()
            },
        );

        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let cancel = tokio_util::sync::CancellationToken::new();
        let (_pause_tx, pause_rx) =
            tokio::sync::watch::channel(PauseState::default());

        tx.send(begin("gtid:1")).await.unwrap();
        for i in 0..2 {
            tx.send(SourceItem::event(tx_event(i, "gtid:1", b"row")))
                .await
                .unwrap();
        }
        // No commit marker; keep the channel open so the timer can fire repeatedly.

        let cancel_c = cancel.clone();
        let sink_c = Arc::clone(&sink);
        let waiter = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(300)).await;
            let delivered = sink_c.delivery_count();
            cancel_c.cancel();
            delivered
        });

        coord.run(rx, cancel, pause_rx).await.unwrap();
        assert_eq!(
            waiter.await.unwrap(),
            0,
            "timer must not flush an open partial transaction"
        );
        assert_eq!(
            sink.delivery_count(),
            0,
            "the partial tx is discarded on cancel, never delivered"
        );
        assert!(store.get_raw("src::sink::kafka").await.unwrap().is_none());
    }

    /// G6: an oversized transaction fails without advancing the checkpoint; on
    /// restart the ENTIRE transaction replays and, under a larger cap, commits as
    /// one whole batch.
    #[tokio::test]
    async fn oversized_tx_restart_replays_whole_transaction() {
        use checkpoints::MemCheckpointStore;
        let store = Arc::new(MemCheckpointStore::new().unwrap());

        // Phase 1: cap too small -> fail closed, no checkpoint, nothing delivered.
        {
            let sink = MockSink::new("kafka", true);
            let coord = tx_coord(
                store.clone(),
                Arc::clone(&sink),
                BatchConfig {
                    max_ms: Some(60_000),
                    respect_source_tx: Some(true),
                    max_inflight: Some(1),
                    max_tx_events: Some(3),
                    ..BatchConfig::default()
                },
            );
            let (tx, rx) = tokio::sync::mpsc::channel(64);
            let cancel = tokio_util::sync::CancellationToken::new();
            let (_pause_tx, pause_rx) =
                tokio::sync::watch::channel(PauseState::default());
            tx.send(begin("gtid:1")).await.unwrap();
            for i in 0..4 {
                tx.send(SourceItem::event(tx_event(i, "gtid:1", b"row")))
                    .await
                    .unwrap();
            }
            drop(tx);
            coord
                .run(rx, cancel, pause_rx)
                .await
                .expect_err("oversized tx must fail");
            assert_eq!(sink.delivery_count(), 0);
            assert!(store.get_raw("src::sink::kafka").await.unwrap().is_none());
        }

        // Phase 2: restart with a larger cap. The same whole transaction replays
        // (all 4 events + its commit) and now delivers as one batch and checkpoints.
        {
            let sink = MockSink::new("kafka", true);
            let coord = tx_coord(
                store.clone(),
                Arc::clone(&sink),
                BatchConfig {
                    max_ms: Some(60_000),
                    respect_source_tx: Some(true),
                    max_inflight: Some(1),
                    max_tx_events: Some(10),
                    ..BatchConfig::default()
                },
            );
            let (tx, rx) = tokio::sync::mpsc::channel(64);
            let cancel = tokio_util::sync::CancellationToken::new();
            let (_pause_tx, pause_rx) =
                tokio::sync::watch::channel(PauseState::default());
            tx.send(begin("gtid:1")).await.unwrap();
            for i in 0..4 {
                tx.send(SourceItem::event(tx_event(i, "gtid:1", b"row")))
                    .await
                    .unwrap();
            }
            tx.send(commit("gtid:1", b"cp-1")).await.unwrap();
            drop(tx);
            coord.run(rx, cancel, pause_rx).await.unwrap();
            assert_eq!(
                sink.batch_sizes(),
                vec![4],
                "the whole transaction replays as one batch"
            );
            assert_eq!(
                store.get_raw("src::sink::kafka").await.unwrap().as_deref(),
                Some(&b"cp-1"[..])
            );
        }
    }

    /// G7: with `respect_source_tx = false`, the legacy path ignores tx markers and
    /// the hard event limit splits by count (it may split a transaction - by design).
    #[tokio::test]
    async fn legacy_path_ignores_markers_and_splits_by_count() {
        use checkpoints::MemCheckpointStore;
        let store = Arc::new(MemCheckpointStore::new().unwrap());
        let sink = MockSink::new("kafka", true);
        let coord = tx_coord(
            store.clone(),
            Arc::clone(&sink),
            BatchConfig {
                max_events: Some(2),
                max_ms: Some(60_000),
                respect_source_tx: Some(false),
                max_inflight: Some(1),
                ..BatchConfig::default()
            },
        );

        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let cancel = tokio_util::sync::CancellationToken::new();
        let (_pause_tx, pause_rx) =
            tokio::sync::watch::channel(PauseState::default());

        // A 3-event transaction with markers; the legacy path drops the markers and
        // splits the events by count into [2, 1].
        tx.send(begin("gtid:1")).await.unwrap();
        for i in 0..3 {
            tx.send(SourceItem::event(tx_event(i, "gtid:1", b"row")))
                .await
                .unwrap();
        }
        tx.send(commit("gtid:1", b"cp-1")).await.unwrap();
        drop(tx);

        coord.run(rx, cancel, pause_rx).await.unwrap();
        assert_eq!(sink.batch_sizes(), vec![2, 1]);
    }

    // ── Non-aligned batching: commit-only batches ────────────────────────

    /// Non-aligned batching with a short timer, so split transactions and
    /// commit-only batches flush promptly.
    fn legacy_cfg() -> BatchConfig {
        BatchConfig {
            max_events: Some(1000),
            max_ms: Some(20),
            respect_source_tx: Some(false),
            max_inflight: Some(1),
            ..BatchConfig::default()
        }
    }

    /// A non-aligned coordinator over `sinks`, each committing to its own key.
    fn legacy_coord(
        store: Arc<checkpoints::MemCheckpointStore>,
        sinks: Vec<ArcDynSink>,
        processors: Vec<deltaforge_core::ArcDynProcessor>,
        policy: Option<CommitPolicy>,
    ) -> Coordinator<CheckpointMeta> {
        legacy_coord_with(store, sinks, processors, policy, legacy_cfg())
    }

    fn legacy_coord_with(
        store: Arc<checkpoints::MemCheckpointStore>,
        sinks: Vec<ArcDynSink>,
        processors: Vec<deltaforge_core::ArcDynProcessor>,
        policy: Option<CommitPolicy>,
        cfg: BatchConfig,
    ) -> Coordinator<CheckpointMeta> {
        let mut b = Coordinator::builder("legacy-test")
            .sinks(sinks.clone())
            .batch_config(Some(cfg))
            .commit_policy(policy)
            .process_fn(build_batch_processor(
                Arc::from(processors),
                "test".to_string(),
            ));
        for s in &sinks {
            b = b.commit_fn(
                s.id(),
                build_commit_fn(
                    store.clone(),
                    format!("src::sink::{}", s.id()),
                ),
            );
        }
        b.build()
    }

    struct Running {
        tx: tokio::sync::mpsc::Sender<SourceItem>,
        cancel: CancellationToken,
        run: tokio::task::JoinHandle<Result<()>>,
        _pause: watch::Sender<PauseState>,
    }

    fn start(coord: Coordinator<CheckpointMeta>) -> Running {
        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let cancel = CancellationToken::new();
        let (pause, pause_rx) = watch::channel(PauseState::default());
        let run = tokio::spawn(coord.run(rx, cancel.clone(), pause_rx));
        Running {
            tx,
            cancel,
            run,
            _pause: pause,
        }
    }

    impl Running {
        async fn send(&self, items: Vec<SourceItem>) {
            for i in items {
                self.tx.send(i).await.unwrap();
            }
        }

        /// A clean stop: the source closes, the coordinator drains.
        async fn stop(self) -> Result<()> {
            drop(self.tx);
            self.run.await.unwrap()
        }
    }

    async fn stored(
        store: &checkpoints::MemCheckpointStore,
        sink: &str,
    ) -> Option<Vec<u8>> {
        store
            .get_raw(&format!("src::sink::{sink}"))
            .await
            .unwrap()
            .map(|b| b.to_vec())
    }

    /// Wait (bounded) until `sink`'s stored checkpoint is `want`.
    async fn until_stored(
        store: &checkpoints::MemCheckpointStore,
        sink: &str,
        want: &[u8],
    ) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while stored(store, sink).await.as_deref() != Some(want) {
            assert!(
                Instant::now() < deadline,
                "{sink} never stored {:?} (has {:?})",
                String::from_utf8_lossy(want),
                stored(store, sink)
                    .await
                    .map(|b| String::from_utf8_lossy(&b).to_string())
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Rows of an open transaction carry the boundary before it ("before").
    fn split_rows(tx_id: &str, ids: std::ops::Range<i64>) -> Vec<SourceItem> {
        ids.map(|i| SourceItem::event(tx_event(i, tx_id, b"before")))
            .collect()
    }

    /// A transaction split by the timer: its rows flush first (checkpointed
    /// before it), its commit arrives alone and is delivered as a
    /// commit-only batch while the source is idle. A clean restart resumes
    /// after the transaction: nothing replays.
    #[tokio::test]
    async fn a_commit_only_batch_checkpoints_an_idle_split_transaction() {
        let store = Arc::new(checkpoints::MemCheckpointStore::new().unwrap());
        let sink = MockSink::new("kafka", true);
        let r = start(legacy_coord(
            store.clone(),
            vec![sink.clone() as ArcDynSink],
            vec![],
            None,
        ));
        r.send(vec![begin("gtid:1")]).await;
        r.send(split_rows("gtid:1", 1..3)).await;
        until_stored(&store, "kafka", b"before").await;
        r.send(vec![commit("gtid:1", b"after")]).await;
        // Idle source: the commit is persisted without any later event.
        until_stored(&store, "kafka", b"after").await;
        assert_eq!(sink.batch_sizes(), vec![2, 0], "no-op acknowledgement");
        r.stop().await.unwrap();
        assert_eq!(
            stored(&store, "kafka").await.as_deref(),
            Some(&b"after"[..])
        );
    }

    /// A crash after an early split batch, before the rest of the
    /// transaction: the stored position is before the transaction, so all
    /// of it replays.
    #[tokio::test]
    async fn a_crash_inside_a_split_transaction_replays_all_of_it() {
        let store = Arc::new(checkpoints::MemCheckpointStore::new().unwrap());
        let sink = MockSink::new("kafka", true);
        let r = start(legacy_coord(
            store.clone(),
            vec![sink.clone() as ArcDynSink],
            vec![],
            None,
        ));
        r.send(vec![begin("gtid:1")]).await;
        r.send(split_rows("gtid:1", 1..2)).await;
        until_stored(&store, "kafka", b"before").await;
        r.send(split_rows("gtid:1", 2..3)).await;
        r.run.abort();
        let _ = r.run.await;
        assert_eq!(
            stored(&store, "kafka").await.as_deref(),
            Some(&b"before"[..])
        );
    }

    /// An earlier required-sink failure (a quorum policy keeps the pipeline
    /// running): the later commit-only batch cannot advance that sink, even
    /// though it acknowledges it; the sink that delivered everything does.
    #[tokio::test]
    async fn a_commit_only_batch_never_advances_past_a_required_sink_failure() {
        let store = Arc::new(checkpoints::MemCheckpointStore::new().unwrap());
        let req = MockSink::new("kafka", true);
        let opt = MockSink::new("redis", false);
        let r = start(legacy_coord(
            store.clone(),
            vec![req.clone() as ArcDynSink, opt.clone() as ArcDynSink],
            vec![],
            Some(CommitPolicy::Quorum { quorum: 1 }),
        ));
        req.set_fail(true);
        r.send(vec![begin("gtid:1")]).await;
        r.send(split_rows("gtid:1", 1..3)).await;
        until_stored(&store, "redis", b"before").await;
        req.set_fail(false);
        r.send(vec![commit("gtid:1", b"after")]).await;
        until_stored(&store, "redis", b"after").await;
        r.stop().await.unwrap();
        assert_eq!(stored(&store, "kafka").await, None, "held at its failure");
    }

    /// An earlier optional-sink failure: that sink's checkpoint stays held
    /// through the commit-only batch and every later batch.
    #[tokio::test]
    async fn an_optional_sink_failure_stays_held() {
        let store = Arc::new(checkpoints::MemCheckpointStore::new().unwrap());
        let req = MockSink::new("kafka", true);
        let opt = MockSink::new("redis", false);
        let r = start(legacy_coord(
            store.clone(),
            vec![req.clone() as ArcDynSink, opt.clone() as ArcDynSink],
            vec![],
            None,
        ));
        opt.set_fail(true);
        r.send(vec![begin("gtid:1")]).await;
        r.send(split_rows("gtid:1", 1..3)).await;
        until_stored(&store, "kafka", b"before").await;
        opt.set_fail(false);
        r.send(vec![commit("gtid:1", b"after")]).await;
        until_stored(&store, "kafka", b"after").await;
        r.send(vec![begin("gtid:2")]).await;
        r.send(
            (3..5)
                .map(|i| SourceItem::event(tx_event(i, "gtid:2", b"after")))
                .collect(),
        )
        .await;
        r.send(vec![commit("gtid:2", b"after-2")]).await;
        until_stored(&store, "kafka", b"after-2").await;
        r.stop().await.unwrap();
        assert_eq!(opt.ids(), vec![3, 4], "the sink recovered");
        assert_eq!(stored(&store, "redis").await, None, "but stays held");
    }

    /// A sink that writes its own progress and fails a batch (optional, or
    /// under a quorum) gets no later batch until the restart: a later write
    /// would move its progress record past the failed batch, and the
    /// restart's reconciliation with that record would skip it. A sink that
    /// does not write progress keeps receiving (its checkpoint held).
    #[tokio::test]
    async fn a_failed_progress_sink_gets_no_later_batch() {
        for policy in [None, Some(CommitPolicy::Quorum { quorum: 1 })] {
            let store =
                Arc::new(checkpoints::MemCheckpointStore::new().unwrap());
            let req = MockSink::new("kafka", policy.is_none());
            let eos = MockSink::progress("eos", false);
            let plain = MockSink::new("redis", false);
            let r = start(legacy_coord(
                store.clone(),
                vec![
                    req.clone() as ArcDynSink,
                    eos.clone() as ArcDynSink,
                    plain.clone() as ArcDynSink,
                ],
                vec![],
                policy.clone(),
            ));
            eos.set_fail(true);
            plain.set_fail(true);
            r.send(vec![begin("gtid:1")]).await;
            r.send(
                (1..2)
                    .map(|i| SourceItem::event(tx_event(i, "gtid:1", b"b1")))
                    .collect(),
            )
            .await;
            r.send(vec![commit("gtid:1", b"c1")]).await;
            until_stored(&store, "kafka", b"c1").await;
            eos.set_fail(false);
            plain.set_fail(false);
            r.send(vec![begin("gtid:2")]).await;
            r.send(
                (3..4)
                    .map(|i| SourceItem::event(tx_event(i, "gtid:2", b"c1")))
                    .collect(),
            )
            .await;
            r.send(vec![commit("gtid:2", b"c2")]).await;
            until_stored(&store, "kafka", b"c2").await;
            r.stop().await.unwrap();
            assert_eq!(eos.ids(), Vec::<i64>::new(), "{policy:?}: parked");
            assert_eq!(stored(&store, "eos").await, None, "{policy:?}");
            assert_eq!(plain.ids(), vec![3], "{policy:?}: not parked");
            assert_eq!(stored(&store, "redis").await, None, "{policy:?}: held");
        }
    }

    /// Sinks with different routing outcomes: one receives the rows, one is
    /// routed none of them. Both acknowledge the commit-only batch and
    /// advance to the commit boundary.
    #[tokio::test]
    async fn a_commit_only_batch_advances_every_routing_outcome() {
        let store = Arc::new(checkpoints::MemCheckpointStore::new().unwrap());
        let all = MockSink::new("kafka", true);
        let none = MockSink::new("redis", true);
        let routed = sinks::filter::FilteredSink::wrap(
            none.clone() as ArcDynSink,
            deltaforge_config::SinkFilter {
                synthetic_only: true,
                ..Default::default()
            },
        );
        let r = start(legacy_coord(
            store.clone(),
            vec![all.clone() as ArcDynSink, routed],
            vec![],
            None,
        ));
        r.send(vec![begin("gtid:1")]).await;
        r.send(split_rows("gtid:1", 1..3)).await;
        until_stored(&store, "kafka", b"before").await;
        r.send(vec![commit("gtid:1", b"after")]).await;
        until_stored(&store, "kafka", b"after").await;
        until_stored(&store, "redis", b"after").await;
        r.stop().await.unwrap();
        assert_eq!(all.ids(), vec![1, 2]);
        assert!(none.ids().is_empty(), "routed none of the rows");
    }

    /// A transaction whose rows a processor filters out entirely, and an
    /// empty transaction after a flush: both advance to their commit.
    #[tokio::test]
    async fn filtered_and_empty_transactions_reach_their_commit() {
        let store = Arc::new(checkpoints::MemCheckpointStore::new().unwrap());
        let sink = MockSink::new("kafka", true);
        let r = start(legacy_coord(
            store.clone(),
            vec![sink.clone() as ArcDynSink],
            vec![Arc::new(DropAllProcessor) as _],
            None,
        ));
        r.send(vec![begin("gtid:1")]).await;
        r.send(split_rows("gtid:1", 1..3)).await;
        r.send(vec![commit("gtid:1", b"after")]).await;
        until_stored(&store, "kafka", b"after").await;
        r.send(vec![begin("gtid:2"), commit("gtid:2", b"after-2")])
            .await;
        until_stored(&store, "kafka", b"after-2").await;
        r.stop().await.unwrap();
        assert!(sink.ids().is_empty(), "every row was filtered");
    }

    /// A pending commit-only batch is delivered when the source closes,
    /// before any timer flush.
    #[tokio::test]
    async fn a_clean_stop_delivers_a_pending_commit_only_batch() {
        let store = Arc::new(checkpoints::MemCheckpointStore::new().unwrap());
        let sink = MockSink::new("kafka", true);
        let r = start(legacy_coord_with(
            store.clone(),
            vec![sink.clone() as ArcDynSink],
            vec![],
            None,
            BatchConfig {
                max_ms: Some(60_000),
                ..legacy_cfg()
            },
        ));
        r.send(vec![begin("gtid:1"), commit("gtid:1", b"after")])
            .await;
        r.stop().await.unwrap();
        assert_eq!(
            stored(&store, "kafka").await.as_deref(),
            Some(&b"after"[..])
        );
    }

    /// A commit marker arriving immediately before the timer fires (and
    /// exactly at it) is still delivered and persisted, on paused time.
    #[tokio::test(start_paused = true)]
    async fn a_commit_just_before_the_timer_is_persisted() {
        for offset_ms in [19u64, 20] {
            let store =
                Arc::new(checkpoints::MemCheckpointStore::new().unwrap());
            let sink = MockSink::new("kafka", true);
            let r = start(legacy_coord(
                store.clone(),
                vec![sink.clone() as ArcDynSink],
                vec![],
                None,
            ));
            r.send(vec![begin("gtid:1")]).await;
            r.send(split_rows("gtid:1", 1..3)).await;
            until_stored(&store, "kafka", b"before").await;
            let t0 = Instant::now();
            tokio::time::sleep_until(t0 + Duration::from_millis(offset_ms))
                .await;
            r.send(vec![commit("gtid:1", b"after")]).await;
            until_stored(&store, "kafka", b"after").await;
            r.cancel.cancel();
            r.run.await.unwrap().unwrap();
        }
    }

    // ── Per-sink checkpoint invariant (both batching modes) ─────────────
    //
    // A sink's checkpoint never advances past a batch that sink failed to
    // acknowledge; other sinks advance independently. A restart resumes
    // from the minimum per-sink checkpoint (the production fold), so the
    // failed batch is replayed - to every sink: sinks already past it
    // receive it again (at-least-once; there is no per-sink skip).

    /// A source whose checkpoints are decimal positions.
    struct SeqSource;

    #[async_trait::async_trait]
    impl deltaforge_core::Source for SeqSource {
        async fn run_queue(
            &self,
            _tx: deltaforge_core::SourceTx,
            _chkpt: Arc<dyn CheckpointStore>,
        ) -> deltaforge_core::SourceHandle {
            unreachable!("not run")
        }
        fn compare_checkpoints(
            &self,
            a: &[u8],
            b: &[u8],
        ) -> deltaforge_core::CheckpointOrder {
            let n = |x: &[u8]| std::str::from_utf8(x).ok()?.parse::<u64>().ok();
            match (n(a), n(b)) {
                (Some(a), Some(b)) => match a.cmp(&b) {
                    std::cmp::Ordering::Less => {
                        deltaforge_core::CheckpointOrder::Before
                    }
                    std::cmp::Ordering::Equal => {
                        deltaforge_core::CheckpointOrder::Equal
                    }
                    std::cmp::Ordering::Greater => {
                        deltaforge_core::CheckpointOrder::After
                    }
                },
                _ => deltaforge_core::CheckpointOrder::Incomparable,
            }
        }
    }

    /// Where a restart resumes: the production per-sink fold.
    async fn resume_position(
        store: &Arc<checkpoints::MemCheckpointStore>,
    ) -> Option<u64> {
        let source: Arc<dyn deltaforge_core::Source> = Arc::new(SeqSource);
        let proxy = crate::pipeline_manager::PerSinkCheckpointProxy::for_source(
            store.clone(),
            "src".into(),
            &source,
        );
        let raw = proxy.get_raw("src").await.unwrap()?;
        Some(String::from_utf8(raw).unwrap().parse().unwrap())
    }

    fn per_sink_cfg(aligned: bool) -> BatchConfig {
        BatchConfig {
            max_events: Some(1),
            max_ms: Some(20),
            respect_source_tx: Some(aligned),
            max_inflight: Some(1),
            ..BatchConfig::default()
        }
    }

    /// Transaction `k`: one row `k`, committed at position `k`.
    fn txn(k: u64) -> Vec<SourceItem> {
        let id = format!("gtid:{k}");
        vec![
            begin(&id),
            SourceItem::event(tx_event(
                k as i64,
                &id,
                (k - 1).to_string().as_bytes(),
            )),
            commit(&id, k.to_string().as_bytes()),
        ]
    }

    struct TwoSinks {
        store: Arc<checkpoints::MemCheckpointStore>,
        req: Arc<MockSink>,
        opt: Arc<MockSink>,
    }

    impl TwoSinks {
        fn new() -> Self {
            Self {
                store: Arc::new(
                    checkpoints::MemCheckpointStore::new().unwrap(),
                ),
                req: MockSink::new("kafka", true),
                opt: MockSink::new("redis", false),
            }
        }

        fn start(
            &self,
            aligned: bool,
            policy: Option<CommitPolicy>,
        ) -> Running {
            start(legacy_coord_with(
                self.store.clone(),
                vec![
                    self.req.clone() as ArcDynSink,
                    self.opt.clone() as ArcDynSink,
                ],
                vec![],
                policy,
                per_sink_cfg(aligned),
            ))
        }

        /// Deliver transactions `ks`, each fully processed before the next;
        /// `opt` fails the ones in `opt_fails`.
        async fn deliver(
            &self,
            r: &Running,
            ks: std::ops::RangeInclusive<u64>,
            opt_fails: &[u64],
        ) {
            for k in ks {
                self.opt.set_fail(opt_fails.contains(&k));
                r.send(txn(k)).await;
                until_stored(&self.store, "kafka", k.to_string().as_bytes())
                    .await;
            }
            self.opt.set_fail(false);
        }

        async fn at(&self, sink: &str) -> Option<u64> {
            stored(&self.store, sink)
                .await
                .map(|b| String::from_utf8(b).unwrap().parse().unwrap())
        }
    }

    /// Optional sink fails batch 2, succeeds on 3; the restart replays from
    /// 1, so batch 2 reaches it - and reaches the required sink again.
    async fn optional_failure_replays_after_restart(aligned: bool) {
        let t = TwoSinks::new();
        let r = t.start(aligned, None);
        t.deliver(&r, 1..=3, &[2]).await;
        r.stop().await.unwrap();
        assert_eq!(
            (t.at("kafka").await, t.at("redis").await),
            (Some(3), Some(1))
        );
        assert_eq!(t.opt.ids(), vec![1, 3], "batch 2 not acknowledged");

        let from = resume_position(&t.store).await.unwrap();
        assert_eq!(from, 1, "restart resumes behind the failed batch");
        let r = t.start(aligned, None);
        t.deliver(&r, from + 1..=3, &[]).await;
        r.stop().await.unwrap();
        assert_eq!(t.opt.ids(), vec![1, 3, 2, 3], "batch 2 replayed to it");
        assert_eq!(
            t.req.ids(),
            vec![1, 2, 3, 2, 3],
            "sinks already past it receive the replay again"
        );
        assert_eq!(
            (t.at("kafka").await, t.at("redis").await),
            (Some(3), Some(3))
        );
    }

    #[tokio::test]
    async fn aligned_optional_failure_replays_after_restart() {
        optional_failure_replays_after_restart(true).await;
    }

    #[tokio::test]
    async fn unaligned_optional_failure_replays_after_restart() {
        optional_failure_replays_after_restart(false).await;
    }

    /// The optional sink fails the very first batch. Its checkpoint was
    /// initialized at the start position before delivery began (as the
    /// source does at startup), so the restart resumes there and the batch
    /// is replayed to it.
    async fn first_batch_failure_replays_after_restart(aligned: bool) {
        let t = TwoSinks::new();
        let source: Arc<dyn deltaforge_core::Source> = Arc::new(SeqSource);
        crate::pipeline_manager::PerSinkCheckpointProxy::for_source(
            t.store.clone(),
            "src".into(),
            &source,
        )
        .with_sinks(vec!["kafka".into(), "redis".into()])
        .initialize_sink_checkpoints("src", b"0")
        .await
        .unwrap();
        let r = t.start(aligned, None);
        t.deliver(&r, 1..=2, &[1]).await;
        r.stop().await.unwrap();
        assert_eq!(
            (t.at("kafka").await, t.at("redis").await),
            (Some(2), Some(0))
        );

        let from = resume_position(&t.store).await.unwrap();
        assert_eq!(from, 0, "restart resumes at the start position");
        let r = t.start(aligned, None);
        t.deliver(&r, from + 1..=2, &[]).await;
        r.stop().await.unwrap();
        assert_eq!(
            t.opt.ids(),
            vec![2, 1, 2],
            "the first batch replayed to it"
        );
        assert_eq!(t.at("redis").await, Some(2));
    }

    #[tokio::test]
    async fn aligned_first_batch_failure_replays_after_restart() {
        first_batch_failure_replays_after_restart(true).await;
    }

    #[tokio::test]
    async fn unaligned_first_batch_failure_replays_after_restart() {
        first_batch_failure_replays_after_restart(false).await;
    }

    /// Consecutive failures, then successes: held at the last acknowledged
    /// batch while the other sink advances independently.
    async fn consecutive_failures_hold(aligned: bool) {
        let t = TwoSinks::new();
        let r = t.start(aligned, None);
        t.deliver(&r, 1..=5, &[2, 3]).await;
        r.stop().await.unwrap();
        assert_eq!(
            (t.at("kafka").await, t.at("redis").await),
            (Some(5), Some(1))
        );
        assert_eq!(resume_position(&t.store).await, Some(1));
    }

    #[tokio::test]
    async fn aligned_consecutive_failures_hold() {
        consecutive_failures_hold(true).await;
    }

    #[tokio::test]
    async fn unaligned_consecutive_failures_hold() {
        consecutive_failures_hold(false).await;
    }

    /// A failure on the final batch, an idle period, a restart: the batch
    /// is replayed to the sink.
    async fn final_batch_failure_replays_after_idle(aligned: bool) {
        let t = TwoSinks::new();
        let r = t.start(aligned, None);
        t.deliver(&r, 1..=3, &[3]).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        r.stop().await.unwrap();
        assert_eq!(
            (t.at("kafka").await, t.at("redis").await),
            (Some(3), Some(2))
        );
        let from = resume_position(&t.store).await.unwrap();
        let r = t.start(aligned, None);
        t.deliver(&r, from + 1..=3, &[]).await;
        r.stop().await.unwrap();
        assert_eq!(t.opt.ids(), vec![1, 2, 3]);
        assert_eq!(t.at("redis").await, Some(3));
    }

    #[tokio::test]
    async fn aligned_final_batch_failure_replays_after_idle() {
        final_batch_failure_replays_after_idle(true).await;
    }

    #[tokio::test]
    async fn unaligned_final_batch_failure_replays_after_idle() {
        final_batch_failure_replays_after_idle(false).await;
    }

    /// One sink succeeds and one fails the same batch: the checkpoints
    /// advance independently.
    #[tokio::test]
    async fn checkpoints_advance_independently() {
        for aligned in [true, false] {
            let t = TwoSinks::new();
            let r = t.start(aligned, None);
            t.deliver(&r, 1..=2, &[2]).await;
            r.stop().await.unwrap();
            assert_eq!(
                (t.at("kafka").await, t.at("redis").await),
                (Some(2), Some(1)),
                "aligned={aligned}"
            );
        }
    }

    /// A required sink's failure keeps its existing behaviour: the pipeline
    /// stops and no sink advances past the failed batch.
    #[tokio::test]
    async fn a_required_failure_still_stops_the_pipeline() {
        for aligned in [true, false] {
            let t = TwoSinks::new();
            let r = t.start(aligned, None);
            t.deliver(&r, 1..=1, &[]).await;
            t.req.set_fail(true);
            r.send(txn(2)).await;
            let err = r.run.await.unwrap().expect_err("required failure stops");
            assert!(err.to_string().contains("commit policy"), "{err}");
            assert_eq!(
                (t.at("kafka").await, t.at("redis").await),
                (Some(1), Some(1)),
                "aligned={aligned}"
            );
        }
    }

    // ── Pure batch-accumulation helpers (check_and_split / policy) ───────

    /// Build a minimal row event with a controllable size hint and tx-end
    /// flag - the only two fields `check_and_split` reads.
    fn sized_event(size_bytes: usize, tx_end: bool) -> Event {
        let source = deltaforge_core::SourceInfo {
            version: "test".into(),
            connector: "mysql".into(),
            name: "test".into(),
            db: "db".into(),
            schema: None,
            table: "t".into(),
            ts_ms: 0,
            snapshot: None,
            position: deltaforge_core::SourcePosition::default(),
        };
        let mut e = Event::new_row(
            deltaforge_core::EventId::mysql_row_server(1, "t", 1, 0),
            source,
            deltaforge_core::Op::Create,
            None,
            Some(deltaforge_core::canonical::fixture::row(
                serde_json::json!({"id": 1}),
            )),
            deltaforge_core::TypeMapping::V2,
            0,
            0,
        );
        e.size_bytes = size_bytes;
        e.tx_end = tx_end;
        e
    }

    #[test]
    fn check_and_split_flushes_at_max_events() {
        // max_events=2, byte limit effectively unbounded.
        let mut b = BuildingBatch::with_capacity(4);
        assert!(
            check_and_split(&mut b, sized_event(1, false), 2, usize::MAX)
                .is_none(),
            "1st event fits"
        );
        assert!(
            check_and_split(&mut b, sized_event(1, false), 2, usize::MAX)
                .is_none(),
            "2nd event fits (len 1 < 2)"
        );
        // 3rd event: len 2 >= max_events(2) → flush the full batch, restart.
        let flushed =
            check_and_split(&mut b, sized_event(1, false), 2, usize::MAX)
                .expect("must flush at max_events");
        assert_eq!(flushed.raw.len(), 2);
        assert_eq!(b.raw.len(), 1, "current event carried into new batch");
    }

    #[test]
    fn check_and_split_flushes_at_max_bytes_and_accumulates() {
        // max_bytes=100, event count effectively unbounded.
        let mut b = BuildingBatch::with_capacity(64);
        assert!(
            check_and_split(&mut b, sized_event(60, false), 10_000, 100)
                .is_none()
        );
        assert_eq!(b.bytes, 60, "byte hint accumulated (kills +=/size-hint)");
        // 60 + 60 = 120 >= 100 → flush. Distinguishes `+` from `-` (0 >= 100
        // would not flush) at the size check.
        let flushed =
            check_and_split(&mut b, sized_event(60, false), 10_000, 100)
                .expect("must flush at max_bytes");
        assert_eq!(flushed.bytes, 60);
        assert_eq!(b.bytes, 60, "new batch seeded with current event bytes");
    }

    #[test]
    fn check_and_split_size_check_is_addition_not_product() {
        // Accumulator already holds 60 bytes (seeded directly), a zero-sized
        // event arrives, max_bytes=50. Sum: 60 + 0 = 60 >= 50 → flush.
        // Product (mutant): 60 * 0 = 0 >= 50 → no flush. Pins `+` vs `*`.
        let mut b = BuildingBatch::with_capacity(64);
        b.bytes = 60;
        b.raw.push(sized_event(60, false)); // non-empty so the guard allows flush
        let flushed =
            check_and_split(&mut b, sized_event(0, false), 10_000, 50);
        assert!(flushed.is_some(), "60 + 0 >= 50 must flush");
    }

    #[test]
    fn check_and_split_transaction_boundary_guard() {
        // Case B: empty batch + a tx-boundary event that alone exceeds the
        // byte limit → do NOT flush (nothing to flush; can't split a lone
        // boundary). Pins both `!` operators in the guard.
        let mut b = BuildingBatch::with_capacity(64);
        assert!(
            check_and_split(&mut b, sized_event(20, true), 10_000, 10)
                .is_none(),
            "empty batch + boundary event must not flush"
        );

        // Case C: non-empty batch, incoming event IS a boundary, limit hit →
        // flush (the || must stay ||; && would suppress it).
        let mut b = BuildingBatch::with_capacity(64);
        assert!(
            check_and_split(&mut b, sized_event(1, false), 1, usize::MAX)
                .is_none()
        );
        assert!(
            check_and_split(&mut b, sized_event(1, true), 1, usize::MAX)
                .is_some(),
            "full batch must flush even when next event is a boundary"
        );

        // Case D: empty batch, NON-boundary event over the byte limit →
        // flush. Pins is_tx_boundary against a constant `true`.
        let mut b = BuildingBatch::with_capacity(64);
        assert!(
            check_and_split(&mut b, sized_event(20, false), 10_000, 10)
                .is_some(),
            "empty batch + non-boundary oversized event must flush"
        );
    }

    #[test]
    fn policy_satisfied_covers_each_variant() {
        // signature: (policy, total_sinks, required_total, required_acks, total_acks)
        // Default (Required): all required sinks must ack.
        assert!(policy_satisfied(&None, 5, 2, 2, 5));
        assert!(!policy_satisfied(&None, 5, 2, 1, 5));
        // Required
        assert!(policy_satisfied(&Some(CommitPolicy::Required), 3, 3, 3, 3));
        assert!(!policy_satisfied(&Some(CommitPolicy::Required), 9, 3, 2, 9));
        // All: every sink (required + optional) must ack.
        assert!(policy_satisfied(&Some(CommitPolicy::All), 4, 2, 2, 4));
        assert!(!policy_satisfied(&Some(CommitPolicy::All), 4, 2, 2, 3));
        // Quorum
        let q = Some(CommitPolicy::Quorum { quorum: 2 });
        assert!(policy_satisfied(&q, 5, 0, 0, 2));
        assert!(!policy_satisfied(&q, 5, 0, 0, 1));
    }

    #[test]
    fn all_policy_requires_every_sink_including_optional() {
        // 1 required + 1 optional (total_sinks=2, required_total=1).
        // Both ack → satisfied.
        assert!(policy_satisfied(&Some(CommitPolicy::All), 2, 1, 1, 2));
        // Optional sink fails (total_acks=1): must NOT be satisfied. Regression
        // guard - the old code compared total_acks to required_total (1) and
        // spuriously passed here.
        assert!(!policy_satisfied(&Some(CommitPolicy::All), 2, 1, 1, 1));
    }

    #[test]
    fn validate_commit_policy_rejects_impossible_quorum() {
        assert!(
            validate_commit_policy(
                &Some(CommitPolicy::Quorum { quorum: 0 }),
                3
            )
            .is_err()
        );
        assert!(
            validate_commit_policy(
                &Some(CommitPolicy::Quorum { quorum: 4 }),
                3
            )
            .is_err()
        );
        assert!(
            validate_commit_policy(
                &Some(CommitPolicy::Quorum { quorum: 2 }),
                3
            )
            .is_ok()
        );
        assert!(validate_commit_policy(&Some(CommitPolicy::All), 3).is_ok());
        assert!(validate_commit_policy(&None, 0).is_ok());
    }

    // ── Per-sink commit tests ────────────────────────────────────────────

    /// Mock sink that tracks delivery calls and optionally fails.
    struct MockSink {
        id: String,
        required: bool,
        fail: AtomicBool,
        delivered: AtomicUsize,
        batch_sizes: std::sync::Mutex<Vec<usize>>,
        ids: std::sync::Mutex<Vec<i64>>,
        /// `transaction.split` of every delivered event, in order.
        splits: std::sync::Mutex<Vec<bool>>,
        /// The `piece` of every delivered batch, in order.
        pieces: std::sync::Mutex<Vec<Option<deltaforge_core::Piece>>>,
        /// What an authoritative read proves, by the boundary's content
        /// identity; any other boundary is undecided.
        proves:
            std::sync::Mutex<HashMap<String, deltaforge_core::BoundaryOutcome>>,
        /// `Sink::writes_progress`.
        progress: AtomicBool,
        /// `tx_end` of every delivered event, in order.
        tx_ends: std::sync::Mutex<Vec<bool>>,
    }

    impl MockSink {
        fn new(id: &str, required: bool) -> Arc<Self> {
            Arc::new(Self {
                id: id.to_string(),
                required,
                fail: AtomicBool::new(false),
                delivered: AtomicUsize::new(0),
                batch_sizes: std::sync::Mutex::new(Vec::new()),
                ids: std::sync::Mutex::new(Vec::new()),
                splits: std::sync::Mutex::new(Vec::new()),
                pieces: std::sync::Mutex::new(Vec::new()),
                proves: Default::default(),
                progress: AtomicBool::new(false),
                tx_ends: std::sync::Mutex::new(Vec::new()),
            })
        }

        /// `tx_end` of every delivered event, in order.
        fn tx_ends(&self) -> Vec<bool> {
            self.tx_ends.lock().unwrap().clone()
        }

        /// A sink that writes its own progress (exactly-once Kafka, the
        /// database sinks).
        fn progress(id: &str, required: bool) -> Arc<Self> {
            let s = Self::new(id, required);
            s.progress.store(true, std::sync::atomic::Ordering::Relaxed);
            s
        }

        /// `(tx_id, index, last)` of each delivered batch's piece, in order.
        fn pieces(&self) -> Vec<Option<(String, u32, bool)>> {
            self.pieces
                .lock()
                .unwrap()
                .iter()
                .map(|p| p.as_ref().map(|p| (p.tx_id.clone(), p.index, p.last)))
                .collect()
        }

        fn proves(
            &self,
            content: &str,
            outcome: deltaforge_core::BoundaryOutcome,
        ) {
            self.proves
                .lock()
                .unwrap()
                .insert(content.to_string(), outcome);
        }

        fn set_fail(&self, fail: bool) {
            self.fail.store(fail, std::sync::atomic::Ordering::Relaxed);
        }

        fn delivery_count(&self) -> usize {
            self.delivered.load(std::sync::atomic::Ordering::Relaxed)
        }

        /// Event counts of each delivered batch, in order.
        fn batch_sizes(&self) -> Vec<usize> {
            self.batch_sizes.lock().unwrap().clone()
        }

        /// The `id` of every delivered row, in delivery order.
        fn ids(&self) -> Vec<i64> {
            self.ids.lock().unwrap().clone()
        }

        /// `transaction.split` of every delivered event, in order.
        fn splits(&self) -> Vec<bool> {
            self.splits.lock().unwrap().clone()
        }
    }

    #[async_trait::async_trait]
    impl deltaforge_core::Sink for MockSink {
        fn id(&self) -> &str {
            &self.id
        }

        fn writes_progress(&self) -> bool {
            self.progress.load(std::sync::atomic::Ordering::Relaxed)
        }

        async fn settle_uncertain(
            &self,
            evidence: &deltaforge_core::incident::Evidence,
        ) -> deltaforge_core::BoundaryOutcome {
            evidence
                .text_of(
                    deltaforge_core::incident::EvidenceKey::ContentIdentity,
                )
                .and_then(|c| self.proves.lock().unwrap().get(c).copied())
                .unwrap_or(deltaforge_core::BoundaryOutcome::Unknown)
        }

        fn required(&self) -> bool {
            self.required
        }

        async fn send(&self, _event: &Event) -> SinkResult<()> {
            self.send_batch(std::slice::from_ref(_event))
                .await
                .map(|_| ())
        }

        async fn send_batch_with_context(
            &self,
            events: &[Event],
            ctx: &deltaforge_core::SinkBatchContext,
        ) -> SinkResult<deltaforge_core::BatchResult> {
            let r = self.send_batch(events).await;
            if r.is_ok() {
                self.pieces.lock().unwrap().push(ctx.piece.clone());
            }
            r
        }

        async fn send_batch(
            &self,
            events: &[Event],
        ) -> SinkResult<deltaforge_core::BatchResult> {
            if self.fail.load(std::sync::atomic::Ordering::Relaxed) {
                return Err(SinkError::Backpressure {
                    details: "mock failure".into(),
                });
            }
            self.delivered
                .fetch_add(events.len(), std::sync::atomic::Ordering::Relaxed);
            self.batch_sizes.lock().unwrap().push(events.len());
            self.tx_ends
                .lock()
                .unwrap()
                .extend(events.iter().map(|e| e.tx_end));
            self.splits.lock().unwrap().extend(
                events
                    .iter()
                    .map(|e| e.transaction.as_ref().is_some_and(|t| t.split)),
            );
            self.ids
                .lock()
                .unwrap()
                .extend(events.iter().filter_map(|e| {
                    deltaforge_core::canonical::view::value_view(
                        e.after.as_ref()?.get("id")?,
                        deltaforge_core::TypeMapping::V2,
                    )?
                    .as_i64()
                }));
            Ok(deltaforge_core::BatchResult::ok())
        }
    }

    /// A required sink's failure stops the coordinator with that sink's typed
    /// error in the chain, so the pipeline's incident is attributed to it
    /// rather than to an anonymous commit-policy message.
    #[tokio::test]
    async fn a_required_sink_failure_is_attributed_to_the_sink() {
        use checkpoints::MemCheckpointStore;
        let sink = MockSink::new("kafka", true);
        sink.set_fail(true);
        let coord = tx_coord(
            Arc::new(MemCheckpointStore::new().unwrap()),
            Arc::clone(&sink),
            BatchConfig {
                max_events: Some(1),
                max_ms: Some(60_000),
                respect_source_tx: Some(true),
                max_inflight: Some(1),
                ..BatchConfig::default()
            },
        );
        let err = feed_and_run(
            coord,
            vec![
                begin("t1"),
                SourceItem::event(tx_event(1, "t1", b"r1")),
                commit("t1", b"cp-1"),
            ],
        )
        .await
        .expect_err("a required sink failure stops the coordinator");
        let failure = err
            .chain()
            .find_map(|c| c.downcast_ref::<SinkDeliveryError>())
            .expect("the sink's typed error is chained");
        assert_eq!(failure.sink_id, "kafka");
        let draft = crate::incidents::classify_coordinator_exit(&err, 0);
        assert_eq!(
            draft.component,
            deltaforge_core::incident::Component::Sink { id: "kafka".into() }
        );
        assert_eq!(
            draft.cause_code,
            deltaforge_core::incident::CauseCode::SinkBackpressure
        );
    }

    /// A sink's acknowledgement uncertainty is boundary-specific: a later
    /// successful batch settles nothing (A stays open); at the start of a run
    /// each open boundary is settled only by its own sink's authoritative
    /// read of exactly that boundary (A' proven committed, A'' proven
    /// absent), and settling those resolves no other boundary (C, which the
    /// read cannot decide, and another sink's B stay open).
    #[tokio::test]
    async fn a_sink_uncertainty_is_settled_only_by_its_own_boundary() {
        use checkpoints::MemCheckpointStore;
        use deltaforge_core::BoundaryOutcome;
        use deltaforge_core::incident::{
            CauseCode, Component, EvidenceKey, IncidentDraft, IncidentId,
            ReasonCode, Retryability, SafetyState,
        };
        use storage::adapters::incidents::{
            IncidentStatus, IncidentStore, Resolution, SINK_BOUNDARY_ABSENT,
            SINK_BOUNDARY_COMMITTED,
        };
        let backend: storage::ArcStorageBackend =
            Arc::new(storage::MemoryStorageBackend::new());
        let incidents = IncidentStore::new(Arc::clone(&backend), "tx-test");
        let uncertain = |sink: &str, content: &str| {
            IncidentDraft::new(
                ReasonCode::SinkAckUncertain,
                Component::Sink { id: sink.into() },
                Retryability::OperatorAction,
                SafetyState::HaltedUncertain,
                CauseCode::SinkFatal,
            )
            .discriminate("content", content)
            .with_evidence(|e| {
                e.text(EvidenceKey::ContentIdentity, content);
            })
        };
        let raise = |sink: &'static str, content: &'static str| {
            let incidents = incidents.clone();
            async move {
                incidents
                    .raise(&uncertain(sink, content), 1)
                    .await
                    .unwrap()
                    .record()
                    .incident_id
                    .clone()
            }
        };
        let a = raise("s3", "a").await;
        let committed = raise("s3", "committed").await;
        let absent = raise("s3", "absent").await;
        let c = raise("s3", "c").await;
        let b = raise("other", "committed").await;

        let sink = MockSink::new("s3", true);
        let run = |sink: Arc<MockSink>| {
            let incidents = incidents.clone();
            async move {
                let store = Arc::new(MemCheckpointStore::new().unwrap());
                let coord = Coordinator::builder("tx-test")
                    .sinks(vec![sink as ArcDynSink])
                    .batch_config(Some(cap_cfg(1000)))
                    .commit_fn(
                        "s3",
                        build_commit_fn(store, "src::sink::s3".to_string()),
                    )
                    .process_fn(build_batch_processor(
                        Arc::from(vec![]),
                        "test".to_string(),
                    ))
                    .incidents(incidents)
                    .build();
                feed_and_run(
                    coord,
                    vec![
                        begin("t1"),
                        SourceItem::event(tx_event(1, "t1", b"r1")),
                        commit("t1", b"cp-1"),
                    ],
                )
                .await
                .unwrap();
            }
        };
        let open = |id: IncidentId| {
            let incidents = incidents.clone();
            async move {
                !incidents
                    .get(&id)
                    .await
                    .unwrap()
                    .unwrap()
                    .status
                    .is_resolved()
            }
        };
        let check = |id: IncidentId| {
            let incidents = incidents.clone();
            async move {
                match incidents.get(&id).await.unwrap().unwrap().status {
                    IncidentStatus::Resolved {
                        by: Resolution::VerifiedRecovery { check },
                        ..
                    } => check,
                    s => panic!("{s:?}"),
                }
            }
        };

        // Nothing provable: batch B's success leaves every boundary open.
        run(Arc::clone(&sink)).await;
        assert_eq!(sink.delivery_count(), 1, "a later batch was acknowledged");
        for id in [&a, &committed, &absent, &c, &b] {
            assert!(open(id.clone()).await);
        }

        // The sink's read proves two boundaries; only they are resolved.
        sink.proves("committed", BoundaryOutcome::Committed);
        sink.proves("absent", BoundaryOutcome::Absent);
        run(Arc::clone(&sink)).await;
        assert_eq!(check(committed).await, SINK_BOUNDARY_COMMITTED);
        assert_eq!(check(absent).await, SINK_BOUNDARY_ABSENT);
        assert!(open(a).await);
        assert!(open(c).await);
        assert!(open(b).await, "another sink's boundary is not ours to read");
    }

    /// Run one committed event through two delivering sinks whose checkpoint
    /// persistence succeeds or fails as given; returns the published
    /// checkpoint generation and the store.
    async fn publish_after(
        persist: [bool; 2],
    ) -> (u64, Arc<checkpoints::MemCheckpointStore>) {
        use futures::FutureExt;
        let store = Arc::new(checkpoints::MemCheckpointStore::new().unwrap());
        let generation = checkpoints::CheckpointGeneration::new();
        let seen = generation.subscribe();
        let mut builder = Coordinator::builder("test")
            .sinks(vec![
                MockSink::new("a", true) as ArcDynSink,
                MockSink::new("b", true) as ArcDynSink,
            ])
            .batch_config(Some(BatchConfig {
                max_events: Some(10),
                max_ms: Some(100),
                max_inflight: Some(1),
                ..BatchConfig::default()
            }))
            .checkpoint_generation(generation)
            .process_fn(build_batch_processor(
                Arc::from(vec![]),
                "test".to_string(),
            ));
        for (sink, ok) in ["a", "b"].into_iter().zip(persist) {
            let f: CommitCpFn<CheckpointMeta> = if ok {
                build_commit_fn(store.clone(), format!("src::sink::{sink}"))
            } else {
                Box::new(|_| {
                    async { Err(anyhow::anyhow!("persist failed")) }.boxed()
                })
            };
            builder = builder.commit_fn(sink, f);
        }
        let coord = builder.build();
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        let (_pause_tx, pause_rx) =
            tokio::sync::watch::channel(PauseState::default());
        let source = deltaforge_core::SourceInfo {
            version: "test".into(),
            connector: "mysql".into(),
            name: "test".into(),
            db: "db".into(),
            schema: None,
            table: "t".into(),
            ts_ms: 0,
            snapshot: None,
            position: deltaforge_core::SourcePosition::default(),
        };
        let mut event = Event::new_row(
            deltaforge_core::EventId::mysql_row_server(1, "t", 1, 0),
            source,
            deltaforge_core::Op::Create,
            None,
            Some(deltaforge_core::canonical::fixture::row(
                serde_json::json!({"id": 1}),
            )),
            deltaforge_core::TypeMapping::V2,
            0,
            0,
        );
        event.set_checkpoint(CheckpointMeta::from_vec(b"{\"pos\":7}".to_vec()));
        event.tx_end = true;
        tx.send(SourceItem::event(event)).await.unwrap();
        drop(tx);
        let _ = coord
            .run(rx, tokio_util::sync::CancellationToken::new(), pause_rx)
            .await;
        let published = seen.borrow().generation;
        (published, store)
    }

    #[tokio::test]
    async fn the_checkpoint_generation_is_published_only_after_persistence() {
        // Persisted: published once for the commit.
        let (published, store) = publish_after([true, true]).await;
        assert_eq!(published, 1);
        assert!(store.get_raw("src::sink::a").await.unwrap().is_some());
        // Nothing persisted: delivery alone publishes nothing.
        let (published, store) = publish_after([false, false]).await;
        assert_eq!(published, 0);
        assert!(store.get_raw("src::sink::a").await.unwrap().is_none());
        // One sink persisted, the other failed: the persisted change is
        // published (the minimum still waits on the sink that failed).
        let (published, store) = publish_after([true, false]).await;
        assert_eq!(published, 1);
        assert!(store.get_raw("src::sink::a").await.unwrap().is_some());
        assert!(store.get_raw("src::sink::b").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn test_per_sink_checkpoint_only_advances_on_success() {
        use checkpoints::MemCheckpointStore;

        let store = Arc::new(MemCheckpointStore::new().unwrap());

        let kafka_sink = MockSink::new("kafka", true);
        let redis_sink = MockSink::new("redis", false);
        redis_sink.set_fail(true); // Redis will fail delivery.

        let sinks: Vec<ArcDynSink> = vec![
            Arc::clone(&kafka_sink) as ArcDynSink,
            Arc::clone(&redis_sink) as ArcDynSink,
        ];

        let kafka_cp =
            build_commit_fn(store.clone(), "mysql::sink::kafka".to_string());
        let redis_cp =
            build_commit_fn(store.clone(), "mysql::sink::redis".to_string());

        let processors: Arc<[deltaforge_core::ArcDynProcessor]> =
            Arc::from(vec![]);
        let batch_processor =
            build_batch_processor(processors, "test".to_string());

        let coord = Coordinator::builder("test")
            .sinks(sinks)
            .batch_config(Some(BatchConfig {
                max_events: Some(10),
                max_bytes: None,
                max_ms: Some(100),
                respect_source_tx: None,
                max_inflight: Some(1),
                ..BatchConfig::default()
            }))
            .commit_fn("kafka", kafka_cp)
            .commit_fn("redis", redis_cp)
            .process_fn(batch_processor)
            .build();

        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let cancel = tokio_util::sync::CancellationToken::new();
        let (_pause_tx, pause_rx) =
            tokio::sync::watch::channel(PauseState::default());

        // Send one event with a checkpoint, then drop the sender
        // so the coordinator sees channel-closed and exits.
        let source = deltaforge_core::SourceInfo {
            version: "test".into(),
            connector: "mysql".into(),
            name: "test".into(),
            db: "db".into(),
            schema: None,
            table: "table".into(),
            ts_ms: 0,
            snapshot: None,
            position: deltaforge_core::SourcePosition::default(),
        };
        let mut event = Event::new_row(
            deltaforge_core::EventId::mysql_row_server(1, "t", 1, 0),
            source,
            deltaforge_core::Op::Create,
            None,
            Some(deltaforge_core::canonical::fixture::row(
                serde_json::json!({"id": 1}),
            )),
            deltaforge_core::TypeMapping::V2,
            0,
            0,
        );
        event
            .set_checkpoint(CheckpointMeta::from_vec(b"{\"pos\":42}".to_vec()));
        event.tx_end = true;
        tx.send(SourceItem::event(event)).await.unwrap();
        drop(tx); // Close channel so coordinator exits after processing.

        let _ = coord.run(rx, cancel, pause_rx).await;

        // Kafka succeeded - checkpoint should be written.
        let kafka_cp = store.get_raw("mysql::sink::kafka").await.unwrap();
        assert!(
            kafka_cp.is_some(),
            "kafka checkpoint should be saved after successful delivery"
        );
        assert_eq!(kafka_cp.unwrap(), b"{\"pos\":42}");

        // Redis failed - checkpoint should NOT be written.
        let redis_cp = store.get_raw("mysql::sink::redis").await.unwrap();
        assert!(
            redis_cp.is_none(),
            "redis checkpoint should not be saved after failed delivery"
        );

        // Kafka should have received 1 event.
        assert_eq!(kafka_sink.delivery_count(), 1);
        // Redis was called but failed.
        assert_eq!(redis_sink.delivery_count(), 0);
    }

    /// A terminal required-sink failure must make `run` return `Err`, and on its way
    /// out the delivery task self-cancels the shared token. This is the exact scenario
    /// the pipeline_manager wrapper must still recognize as a failure (see
    /// `coordinator_exit_failed`): cancellation alone cannot be read as "operator stop".
    #[tokio::test]
    async fn required_sink_failure_returns_err_and_self_cancels() {
        use checkpoints::MemCheckpointStore;

        let store = Arc::new(MemCheckpointStore::new().unwrap());
        let kafka = MockSink::new("kafka", true); // required
        kafka.set_fail(true);
        let sinks: Vec<ArcDynSink> = vec![Arc::clone(&kafka) as ArcDynSink];

        let cp_fn =
            build_commit_fn(store.clone(), "mysql::sink::kafka".to_string());
        let processors: Arc<[deltaforge_core::ArcDynProcessor]> =
            Arc::from(vec![]);
        let batch_processor =
            build_batch_processor(processors, "test".to_string());

        let coord = Coordinator::builder("test-required-fail")
            .sinks(sinks)
            .batch_config(Some(BatchConfig {
                max_events: Some(10),
                max_bytes: None,
                max_ms: Some(50),
                respect_source_tx: None,
                max_inflight: Some(1),
                ..BatchConfig::default()
            }))
            .commit_fn("kafka", cp_fn)
            .process_fn(batch_processor)
            .build();

        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let cancel = tokio_util::sync::CancellationToken::new();
        let cancel_observed = cancel.clone();
        let (_pause_tx, pause_rx) =
            tokio::sync::watch::channel(PauseState::default());

        let source = deltaforge_core::SourceInfo {
            version: "test".into(),
            connector: "mysql".into(),
            name: "test".into(),
            db: "db".into(),
            schema: None,
            table: "t".into(),
            ts_ms: 0,
            snapshot: None,
            position: deltaforge_core::SourcePosition::default(),
        };
        let mut event = Event::new_row(
            deltaforge_core::EventId::mysql_row_server(1, "t", 1, 0),
            source,
            deltaforge_core::Op::Create,
            None,
            Some(deltaforge_core::canonical::fixture::row(
                serde_json::json!({"id": 1}),
            )),
            deltaforge_core::TypeMapping::V2,
            0,
            0,
        );
        event
            .set_checkpoint(CheckpointMeta::from_vec(b"{\"pos\":42}".to_vec()));
        event.tx_end = true;
        tx.send(SourceItem::event(event)).await.unwrap();
        drop(tx);

        let result = coord.run(rx, cancel, pause_rx).await;

        assert!(
            result.is_err(),
            "a terminal required-sink failure must make run() return Err"
        );
        assert!(
            cancel_observed.is_cancelled(),
            "the delivery task self-cancels the shared token on failure"
        );
        // The required sink's checkpoint must not have advanced.
        assert!(
            store.get_raw("mysql::sink::kafka").await.unwrap().is_none(),
            "a failed required sink must not advance its checkpoint"
        );
    }

    /// Regression test: a partial batch (fewer events than max_events) must be
    /// flushed by the timer when the source goes idle - not stuck waiting for
    /// more events to fill the batch.
    #[tokio::test]
    async fn test_partial_batch_flushed_by_timer() {
        use checkpoints::MemCheckpointStore;

        let store = Arc::new(MemCheckpointStore::new().unwrap());
        let sink = MockSink::new("kafka", true);
        let sinks: Vec<ArcDynSink> = vec![Arc::clone(&sink) as ArcDynSink];

        let cp_fn =
            build_commit_fn(store.clone(), "src::sink::kafka".to_string());
        let processors: Arc<[deltaforge_core::ArcDynProcessor]> =
            Arc::from(vec![]);
        let batch_processor =
            build_batch_processor(processors, "test".to_string());

        // Large max_events so the batch never fills, short timer (50ms).
        let coord = Coordinator::builder("test-timer")
            .sinks(sinks)
            .batch_config(Some(BatchConfig {
                max_events: Some(10000),
                max_bytes: None,
                max_ms: Some(50),
                respect_source_tx: None,
                max_inflight: Some(1),
                ..BatchConfig::default()
            }))
            .commit_fn("kafka", cp_fn)
            .process_fn(batch_processor)
            .build();

        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let cancel = tokio_util::sync::CancellationToken::new();
        let (_pause_tx, pause_rx) =
            tokio::sync::watch::channel(PauseState::default());

        let source = deltaforge_core::SourceInfo {
            version: "test".into(),
            connector: "mysql".into(),
            name: "test".into(),
            db: "db".into(),
            schema: None,
            table: "table".into(),
            ts_ms: 0,
            snapshot: None,
            position: deltaforge_core::SourcePosition::default(),
        };

        // Send 3 events (well below max_events=10000), then go idle.
        for i in 0..3 {
            let mut ev = Event::new_row(
                deltaforge_core::EventId::mysql_row_server(1, "t", 1, 0),
                source.clone(),
                deltaforge_core::Op::Create,
                None,
                Some(deltaforge_core::canonical::fixture::row(
                    serde_json::json!({"id": i}),
                )),
                deltaforge_core::TypeMapping::V2,
                0,
                0,
            );
            if i == 2 {
                ev.set_checkpoint(CheckpointMeta::from_vec(
                    b"{\"pos\":99}".to_vec(),
                ));
                ev.tx_end = true;
            }
            tx.send(SourceItem::event(ev)).await.unwrap();
        }

        // Don't close the channel - simulate source idle at WAL tail.
        // The timer should flush the partial batch within max_ms.
        // Wait up to 2 seconds for the sink to receive the events.
        let cancel_clone = cancel.clone();
        let sink_clone = Arc::clone(&sink);
        let wait_handle = tokio::spawn(async move {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
            loop {
                if sink_clone.delivery_count() >= 3 {
                    // Events delivered - cancel coordinator to stop the test.
                    cancel_clone.cancel();
                    return true;
                }
                if tokio::time::Instant::now() > deadline {
                    cancel_clone.cancel();
                    return false;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        });

        let _ = coord.run(rx, cancel, pause_rx).await;
        let flushed = wait_handle.await.unwrap();

        assert!(
            flushed,
            "partial batch (3 events) should be flushed by timer within max_ms, \
             but sink received {} events",
            sink.delivery_count()
        );
        assert_eq!(sink.delivery_count(), 3);

        // Checkpoint should also be committed.
        let cp = store.get_raw("src::sink::kafka").await.unwrap();
        assert_eq!(cp.unwrap(), b"{\"pos\":99}");
    }

    // ── DLQ integration tests ────────────────────────────────────────────

    /// Mock sink that returns DLQ failures for events at specific indices.
    /// Simulates a sink where some events fail serialization/routing but
    /// the rest are delivered successfully.
    struct DlqMockSink {
        id: String,
        /// Event indices (within each batch) that should fail.
        fail_indices: Vec<usize>,
        /// Explicit out-of-range indices to report (corruption simulation).
        bad_indices: Vec<usize>,
        required: bool,
        delivered: AtomicUsize,
        /// Fail with the encoder's conversion error (its incident) instead
        /// of a plain serialization error.
        conversion: bool,
        /// Fail with this encoder error, triaged as the Kafka sink does: a
        /// DLQ-eligible error is reported per row, any other fails the batch.
        encode_error: Option<fn(&str) -> SinkError>,
    }

    impl DlqMockSink {
        fn new(id: &str, fail_indices: Vec<usize>) -> Arc<Self> {
            Arc::new(Self {
                id: id.to_string(),
                fail_indices,
                bad_indices: Vec::new(),
                required: true,
                delivered: AtomicUsize::new(0),
                conversion: false,
                encode_error: None,
            })
        }

        fn new_optional(id: &str, fail_indices: Vec<usize>) -> Arc<Self> {
            Arc::new(Self {
                id: id.to_string(),
                fail_indices,
                bad_indices: Vec::new(),
                required: false,
                delivered: AtomicUsize::new(0),
                conversion: false,
                encode_error: None,
            })
        }

        /// Required sink whose failures are Avro conversion failures.
        fn new_conversion(id: &str, fail_indices: Vec<usize>) -> Arc<Self> {
            Arc::new(Self {
                id: id.to_string(),
                fail_indices,
                bad_indices: Vec::new(),
                required: true,
                delivered: AtomicUsize::new(0),
                conversion: true,
                encode_error: None,
            })
        }

        /// Required sink whose failing rows raise `error` from the encoder.
        fn new_encode_error(
            id: &str,
            fail_indices: Vec<usize>,
            error: fn(&str) -> SinkError,
        ) -> Arc<Self> {
            Arc::new(Self {
                id: id.to_string(),
                fail_indices,
                bad_indices: Vec::new(),
                required: true,
                delivered: AtomicUsize::new(0),
                conversion: false,
                encode_error: Some(error),
            })
        }

        /// Required sink that reports an out-of-range failure index.
        fn new_bad_index(id: &str, bad_indices: Vec<usize>) -> Arc<Self> {
            Arc::new(Self {
                id: id.to_string(),
                fail_indices: Vec::new(),
                bad_indices,
                required: true,
                delivered: AtomicUsize::new(0),
                conversion: false,
                encode_error: None,
            })
        }

        fn delivery_count(&self) -> usize {
            self.delivered.load(std::sync::atomic::Ordering::Relaxed)
        }
    }

    #[async_trait::async_trait]
    impl deltaforge_core::Sink for DlqMockSink {
        fn id(&self) -> &str {
            &self.id
        }

        fn required(&self) -> bool {
            self.required
        }

        async fn send(&self, _event: &Event) -> SinkResult<()> {
            Ok(())
        }

        async fn send_batch(
            &self,
            events: &[Event],
        ) -> SinkResult<deltaforge_core::BatchResult> {
            let mut dlq_failures = Vec::new();
            let mut delivered = 0usize;

            for (i, _) in events.iter().enumerate() {
                if let Some(error) = self.encode_error
                    && self.fail_indices.contains(&i)
                {
                    let e = error(&self.id);
                    if !e.is_dlq_eligible() {
                        return Err(e);
                    }
                    dlq_failures.push((i, e));
                } else if self.fail_indices.contains(&i) && self.conversion {
                    dlq_failures.push((
                        i,
                        deltaforge_core::encoding::EncodingError::Conversion(
                            deltaforge_core::encoding::ConversionFailure {
                                column: "after.b".into(),
                                source_type: "bigint unsigned".into(),
                                target_type: "Avro long".into(),
                                reason: "not an integer in the signed 64-bit range",
                            },
                        )
                        .into_sink_error_for(&self.id),
                    ));
                } else if self.fail_indices.contains(&i) {
                    dlq_failures.push((
                        i,
                        SinkError::Serialization {
                            details: format!(
                                "mock serialization failure at index {i}"
                            )
                            .into(),
                        },
                    ));
                } else {
                    delivered += 1;
                }
            }
            for &bad in &self.bad_indices {
                dlq_failures.push((
                    bad,
                    SinkError::Serialization {
                        details: format!("mock out-of-range failure {bad}")
                            .into(),
                    },
                ));
            }

            self.delivered
                .fetch_add(delivered, std::sync::atomic::Ordering::Relaxed);
            Ok(deltaforge_core::BatchResult { dlq_failures })
        }
    }

    /// Send a batch where some events fail serialization → DLQ.
    /// Verify: good events delivered, bad events in DLQ, pipeline continues,
    /// checkpoint committed.
    #[tokio::test]
    async fn test_dlq_routes_failed_events_and_pipeline_continues() {
        use checkpoints::MemCheckpointStore;
        use deltaforge_config::DlqStreamConfig;
        use storage::MemoryStorageBackend;

        let ckpt_store = Arc::new(MemCheckpointStore::new().unwrap());
        let storage_backend: storage::ArcStorageBackend =
            Arc::new(MemoryStorageBackend::new());

        // Sink fails events at index 1 and 3 (out of 5).
        let sink = DlqMockSink::new("kafka", vec![1, 3]);
        let sinks: Vec<ArcDynSink> = vec![Arc::clone(&sink) as ArcDynSink];

        let cp_fn =
            build_commit_fn(ckpt_store.clone(), "src::sink::kafka".to_string());
        let processors: Arc<[deltaforge_core::ArcDynProcessor]> =
            Arc::from(vec![]);
        let batch_processor =
            build_batch_processor(processors, "test".to_string());

        // Create DLQ writer.
        let dlq_writer = Arc::new(crate::dlq::DlqWriter::new(
            storage_backend.clone(),
            "test-dlq".to_string(),
            DlqStreamConfig::default(),
            256 * 1024,
        ));

        let coord = Coordinator::builder("test-dlq")
            .sinks(sinks)
            .batch_config(Some(BatchConfig {
                max_events: Some(10),
                max_bytes: None,
                max_ms: Some(100),
                respect_source_tx: None,
                max_inflight: Some(1),
                ..BatchConfig::default()
            }))
            .commit_fn("kafka", cp_fn)
            .process_fn(batch_processor)
            .dlq_writer(dlq_writer.clone())
            .build();

        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let cancel = tokio_util::sync::CancellationToken::new();
        let (_pause_tx, pause_rx) =
            tokio::sync::watch::channel(PauseState::default());

        let source = deltaforge_core::SourceInfo {
            version: "test".into(),
            connector: "mysql".into(),
            name: "test".into(),
            db: "db".into(),
            schema: None,
            table: "table".into(),
            ts_ms: 0,
            snapshot: None,
            position: deltaforge_core::SourcePosition::default(),
        };

        // Send 5 events. Events at index 1 and 3 will fail.
        for i in 0..5 {
            let mut ev = Event::new_row(
                deltaforge_core::EventId::mysql_row_server(1, "t", 1, 0),
                source.clone(),
                deltaforge_core::Op::Create,
                None,
                Some(deltaforge_core::canonical::fixture::row(
                    serde_json::json!({"id": i}),
                )),
                deltaforge_core::TypeMapping::V2,
                0,
                0,
            );
            if i == 4 {
                ev.set_checkpoint(CheckpointMeta::from_vec(
                    b"{\"pos\":100}".to_vec(),
                ));
                ev.tx_end = true;
            }
            tx.send(SourceItem::event(ev)).await.unwrap();
        }
        drop(tx);

        let _ = coord.run(rx, cancel, pause_rx).await;

        // 3 events delivered (indices 0, 2, 4).
        assert_eq!(
            sink.delivery_count(),
            3,
            "only 3 events should be delivered (2 routed to DLQ)"
        );

        // 2 events in DLQ.
        let dlq_len = dlq_writer.len().await.unwrap();
        assert_eq!(dlq_len, 2, "2 events should be in the DLQ");

        // Verify DLQ entries have correct metadata.
        let dlq_entries = dlq_writer.peek(10).await.unwrap();
        assert_eq!(dlq_entries.len(), 2);

        let meta0 =
            deltaforge_core::journal::DlqMeta::from_json(&dlq_entries[0].meta)
                .expect("DLQ entry should have valid DlqMeta");
        assert_eq!(meta0.sink_id, "kafka");
        assert_eq!(meta0.error_kind, "serialization error");
        assert!(meta0.error_message.contains("index 1"));

        let meta1 =
            deltaforge_core::journal::DlqMeta::from_json(&dlq_entries[1].meta)
                .expect("DLQ entry should have valid DlqMeta");
        assert!(meta1.error_message.contains("index 3"));

        // Checkpoint should still be committed (pipeline continued).
        let cp = ckpt_store.get_raw("src::sink::kafka").await.unwrap();
        assert!(
            cp.is_some(),
            "checkpoint should be committed despite DLQ events"
        );
        assert_eq!(cp.unwrap(), b"{\"pos\":100}");
    }

    /// Run one committed transaction of three rows through a required sink
    /// whose row 1 fails its Avro conversion, with `dlq` (or none). Returns
    /// the run's result, the sink's committed checkpoint and the sink.
    async fn run_conversion_failure(
        dlq: Option<Arc<crate::dlq::DlqWriter>>,
    ) -> (anyhow::Result<()>, Option<Vec<u8>>, Arc<DlqMockSink>) {
        run_failing_sink(DlqMockSink::new_conversion("kafka", vec![1]), dlq)
            .await
    }

    /// Three events (the last a transaction end with a checkpoint) through
    /// `sink`, whose second row fails.
    async fn run_failing_sink(
        sink: Arc<DlqMockSink>,
        dlq: Option<Arc<crate::dlq::DlqWriter>>,
    ) -> (anyhow::Result<()>, Option<Vec<u8>>, Arc<DlqMockSink>) {
        use checkpoints::MemCheckpointStore;
        let ckpt_store = Arc::new(MemCheckpointStore::new().unwrap());
        let sinks: Vec<ArcDynSink> = vec![Arc::clone(&sink) as ArcDynSink];
        let cp_fn =
            build_commit_fn(ckpt_store.clone(), "src::sink::kafka".to_string());
        let processors: Arc<[deltaforge_core::ArcDynProcessor]> =
            Arc::from(vec![]);
        let mut builder = Coordinator::builder("test-conversion")
            .sinks(sinks)
            .batch_config(Some(BatchConfig {
                max_events: Some(10),
                max_bytes: None,
                max_ms: Some(100),
                respect_source_tx: None,
                max_inflight: Some(1),
                ..BatchConfig::default()
            }))
            .commit_fn("kafka", cp_fn)
            .process_fn(build_batch_processor(processors, "test".to_string()));
        if let Some(d) = dlq {
            builder = builder.dlq_writer(d);
        }
        let coord = builder.build();
        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let cancel = tokio_util::sync::CancellationToken::new();
        let (_pause_tx, pause_rx) =
            tokio::sync::watch::channel(PauseState::default());
        let source = deltaforge_core::SourceInfo {
            version: "test".into(),
            connector: "mysql".into(),
            name: "test".into(),
            db: "db".into(),
            schema: None,
            table: "table".into(),
            ts_ms: 0,
            snapshot: None,
            position: deltaforge_core::SourcePosition::default(),
        };
        for i in 0..3 {
            let mut ev = Event::new_row(
                deltaforge_core::EventId::mysql_row_server(1, "t", 1, i),
                source.clone(),
                deltaforge_core::Op::Create,
                None,
                Some(deltaforge_core::canonical::fixture::row(
                    serde_json::json!({"id": i, "b": u64::MAX}),
                )),
                deltaforge_core::TypeMapping::V2,
                0,
                0,
            );
            if i == 2 {
                ev.set_checkpoint(CheckpointMeta::from_vec(
                    b"{\"pos\":30}".to_vec(),
                ));
                ev.tx_end = true;
            }
            tx.send(SourceItem::event(ev)).await.unwrap();
        }
        drop(tx);
        let result = coord.run(rx, cancel, pause_rx).await;
        let cp = ckpt_store.get_raw("src::sink::kafka").await.unwrap();
        (result, cp, sink)
    }

    /// A conversion failure without a DLQ stops the pipeline with its own
    /// `sink_conversion_failed` incident (column and types, no value) and
    /// the sink's checkpoint stays before the event.
    #[tokio::test]
    async fn conversion_failure_without_a_dlq_halts_with_its_incident() {
        let (result, cp, _) = run_conversion_failure(None).await;
        let err =
            result.expect_err("an unrouted conversion failure fails closed");
        assert!(cp.is_none(), "the checkpoint did not pass the failed event");
        let draft = crate::incidents::classify_coordinator_exit(&err, 0);
        assert_eq!(
            draft.reason_code,
            deltaforge_core::incident::ReasonCode::SinkConversionFailed
        );
        let json = serde_json::to_string(&draft).unwrap();
        for want in ["after.b", "bigint_unsigned", "avro_long"] {
            assert!(json.contains(want), "{want}: {json}");
        }
        assert!(!json.contains("18446744073709551615"), "{json}");
    }

    /// With a DLQ that durably acknowledges, the failed event and its
    /// conversion failure are captured and only then the checkpoint
    /// advances past it.
    #[tokio::test]
    async fn conversion_failure_advances_only_after_the_dlq_acknowledges() {
        use deltaforge_config::DlqStreamConfig;
        let backend: storage::ArcStorageBackend =
            Arc::new(storage::MemoryStorageBackend::new());
        let dlq = Arc::new(crate::dlq::DlqWriter::new(
            backend,
            "test-conversion-dlq".to_string(),
            DlqStreamConfig::default(),
            256 * 1024,
        ));
        let (result, cp, sink) =
            run_conversion_failure(Some(dlq.clone())).await;
        result.expect("the DLQ captured the failed event");
        assert_eq!(sink.delivery_count(), 2);
        assert_eq!(cp.as_deref(), Some(&b"{\"pos\":30}"[..]));
        let entries = dlq.peek(10).await.unwrap();
        assert_eq!(entries.len(), 1);
        let meta =
            deltaforge_core::journal::DlqMeta::from_json(&entries[0].meta)
                .expect("DLQ meta");
        assert_eq!(meta.sink_id, "kafka");
        // The incident explanation: column and types, never the value.
        for want in ["after.b", "bigint_unsigned", "avro_long"] {
            assert!(
                meta.error_message.contains(want),
                "{want}: {}",
                meta.error_message
            );
        }
        assert!(!meta.error_message.contains("18446744073709551615"));
    }

    fn accepting_dlq(name: &str) -> Arc<crate::dlq::DlqWriter> {
        Arc::new(crate::dlq::DlqWriter::new(
            Arc::new(storage::MemoryStorageBackend::new()),
            name.to_string(),
            deltaforge_config::DlqStreamConfig::default(),
            256 * 1024,
        ))
    }

    /// A Schema Registry outage is retryable infrastructure failure: even
    /// with a DLQ, the otherwise-valid event is never dead-lettered and the
    /// checkpoint does not pass it.
    #[tokio::test]
    async fn a_registry_outage_is_never_dead_lettered() {
        let dlq = accepting_dlq("test-registry-outage-dlq");
        let sink = DlqMockSink::new_encode_error("kafka", vec![1], |id| {
            deltaforge_core::encoding::EncodingError::SchemaRegistryUnavailable(
                "connection refused".into(),
            )
            .into_sink_error_for(id)
        });
        let (result, cp, _) = run_failing_sink(sink, Some(dlq.clone())).await;
        let err = result.expect_err("the batch is not acknowledged");
        assert!(cp.is_none(), "the checkpoint did not pass the event");
        assert!(
            dlq.peek(10).await.unwrap().is_empty(),
            "nothing dead-lettered"
        );
        assert_eq!(
            crate::incidents::classify_coordinator_exit(&err, 0).cause_code,
            deltaforge_core::incident::CauseCode::SinkBackpressure
        );
    }

    /// A 409 compatibility rejection is a schema/configuration failure:
    /// even with a DLQ, the pipeline stops with `sink_schema_rejected` and
    /// nothing is dead-lettered or checkpointed past the event.
    #[tokio::test]
    async fn a_schema_rejection_halts_with_its_incident_and_no_dlq() {
        let dlq = accepting_dlq("test-schema-rejected-dlq");
        let sink = DlqMockSink::new_encode_error("kafka", vec![1], |id| {
            deltaforge_core::encoding::EncodingError::SchemaRejected {
                subject: "orders-value".into(),
                details: "incompatible (code: 409)".into(),
            }
            .into_sink_error_for(id)
        });
        let (result, cp, _) = run_failing_sink(sink, Some(dlq.clone())).await;
        let err = result.expect_err("a rejected schema fails closed");
        assert!(cp.is_none(), "the checkpoint did not pass the event");
        assert!(
            dlq.peek(10).await.unwrap().is_empty(),
            "nothing dead-lettered"
        );
        let draft = crate::incidents::classify_coordinator_exit(&err, 0);
        assert_eq!(
            draft.reason_code,
            deltaforge_core::incident::ReasonCode::SinkSchemaRejected
        );
        assert!(
            serde_json::to_string(&draft)
                .unwrap()
                .contains("orders-value")
        );
    }

    /// A server-enforced fencing rejection (another writer holds the
    /// destination's fence) halts the pipeline with its
    /// `sink_destination_conflict` incident: even with a DLQ nothing is
    /// dead-lettered, nothing is retried in process, and the checkpoint
    /// never advances past the batch.
    #[tokio::test]
    async fn a_fencing_rejection_holds_the_checkpoint_and_never_dead_letters() {
        let dlq = accepting_dlq("test-fenced-dlq");
        let sink = DlqMockSink::new_encode_error("es", vec![1], |id| {
            deltaforge_core::ownership::ownership_refusal(
                id,
                &deltaforge_core::ownership::DestinationMarker::elasticsearch(
                    "c1", "orders",
                ),
                &deltaforge_core::SourceRelationIdentity {
                    connector: "postgresql".into(),
                    source: "pg".into(),
                    database: "db".into(),
                    namespace: "public".into(),
                    table: "orders".into(),
                },
                deltaforge_core::ownership::OwnershipClass::Fenced,
                None,
                None,
            )
        });
        let (result, cp, sink) =
            run_failing_sink(sink, Some(dlq.clone())).await;
        let err = result.expect_err("a fenced batch fails closed");
        assert!(cp.is_none(), "the checkpoint did not advance");
        assert!(
            dlq.peek(10).await.unwrap().is_empty(),
            "nothing dead-lettered"
        );
        assert_eq!(
            sink.delivery_count(),
            0,
            "nothing acknowledged as delivered"
        );
        let draft = crate::incidents::classify_coordinator_exit(&err, 0);
        assert_eq!(
            draft.reason_code,
            deltaforge_core::incident::ReasonCode::SinkDestinationConflict
        );
        assert_eq!(
            draft.discriminator.get("class").map(String::as_str),
            Some("fenced")
        );
    }

    /// A DLQ that cannot durably capture the event (full, rejecting) never
    /// lets the checkpoint pass it.
    #[tokio::test]
    async fn conversion_failure_dlq_rejection_holds_the_checkpoint() {
        use deltaforge_config::{DlqStreamConfig, OverflowPolicy};
        let backend: storage::ArcStorageBackend =
            Arc::new(storage::MemoryStorageBackend::new());
        let dlq = Arc::new(crate::dlq::DlqWriter::new(
            backend,
            "test-conversion-dlq-full".to_string(),
            DlqStreamConfig {
                max_entries: 0,
                max_age_secs: 0,
                overflow_policy: OverflowPolicy::Reject,
            },
            256 * 1024,
        ));
        let (result, cp, _) = run_conversion_failure(Some(dlq)).await;
        let err = result.expect_err("an unacknowledged DLQ write fails closed");
        assert!(cp.is_none(), "the checkpoint did not pass the failed event");
        assert_eq!(
            crate::incidents::classify_coordinator_exit(&err, 0).reason_code,
            deltaforge_core::incident::ReasonCode::SinkConversionFailed
        );
    }

    /// R3-C1: when the DLQ cannot durably capture a required sink's failed row
    /// (here: full queue under the `Reject` overflow policy), the sink must not
    /// acknowledge and the checkpoint must not advance - the row is not silently
    /// lost.
    #[tokio::test]
    async fn test_required_sink_dlq_full_reject_holds_checkpoint() {
        use checkpoints::MemCheckpointStore;
        use deltaforge_config::{DlqStreamConfig, OverflowPolicy};
        use storage::MemoryStorageBackend;

        let ckpt_store = Arc::new(MemCheckpointStore::new().unwrap());
        let storage_backend: storage::ArcStorageBackend =
            Arc::new(MemoryStorageBackend::new());

        let sink = DlqMockSink::new("kafka", vec![0]);
        let sinks: Vec<ArcDynSink> = vec![Arc::clone(&sink) as ArcDynSink];

        let cp_fn =
            build_commit_fn(ckpt_store.clone(), "src::sink::kafka".to_string());
        let processors: Arc<[deltaforge_core::ArcDynProcessor]> =
            Arc::from(vec![]);
        let batch_processor =
            build_batch_processor(processors, "test".to_string());

        // A DLQ that is always full and rejects: no row can be persisted.
        let dlq_writer = Arc::new(crate::dlq::DlqWriter::new(
            storage_backend.clone(),
            "test-dlq-full".to_string(),
            DlqStreamConfig {
                max_entries: 0,
                max_age_secs: 0,
                overflow_policy: OverflowPolicy::Reject,
            },
            256 * 1024,
        ));

        let coord = Coordinator::builder("test-dlq-full")
            .sinks(sinks)
            .batch_config(Some(BatchConfig {
                max_events: Some(10),
                max_bytes: None,
                max_ms: Some(100),
                respect_source_tx: None,
                max_inflight: Some(1),
                ..BatchConfig::default()
            }))
            .commit_fn("kafka", cp_fn)
            .process_fn(batch_processor)
            .dlq_writer(dlq_writer.clone())
            .build();

        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let cancel = tokio_util::sync::CancellationToken::new();
        let (_pause_tx, pause_rx) =
            tokio::sync::watch::channel(PauseState::default());

        let source = deltaforge_core::SourceInfo {
            version: "test".into(),
            connector: "mysql".into(),
            name: "test".into(),
            db: "db".into(),
            schema: None,
            table: "table".into(),
            ts_ms: 0,
            snapshot: None,
            position: deltaforge_core::SourcePosition::default(),
        };

        let mut ev = Event::new_row(
            deltaforge_core::EventId::mysql_row_server(1, "t", 1, 0),
            source,
            deltaforge_core::Op::Create,
            None,
            Some(deltaforge_core::canonical::fixture::row(
                serde_json::json!({"id": 1}),
            )),
            deltaforge_core::TypeMapping::V2,
            0,
            0,
        );
        ev.set_checkpoint(CheckpointMeta::from_vec(b"{\"pos\":10}".to_vec()));
        ev.tx_end = true;
        tx.send(SourceItem::event(ev)).await.unwrap();
        drop(tx);

        let result = coord.run(rx, cancel, pause_rx).await;
        assert!(
            result.is_err(),
            "required sink whose DLQ rejected the row must fail closed"
        );
        let cp = ckpt_store.get_raw("src::sink::kafka").await.unwrap();
        assert!(
            cp.is_none(),
            "checkpoint must NOT advance when the DLQ could not persist the row"
        );
    }

    /// R3-C2 review follow-up: an OPTIONAL sink that cannot durably capture a
    /// failed row must NOT advance its own checkpoint (so restart replay
    /// recovers it), even though its failure does not stop the pipeline. A
    /// required sink alongside it still commits.
    #[tokio::test]
    async fn test_optional_sink_dlq_failure_holds_its_checkpoint() {
        use checkpoints::MemCheckpointStore;

        let ckpt_store = Arc::new(MemCheckpointStore::new().unwrap());

        // Required sink delivers everything; optional sink drops index 0 and has
        // no DLQ.
        let req = DlqMockSink::new("kafka", vec![]);
        let opt = DlqMockSink::new_optional("redis", vec![0]);
        let sinks: Vec<ArcDynSink> = vec![
            Arc::clone(&req) as ArcDynSink,
            Arc::clone(&opt) as ArcDynSink,
        ];

        let cp_req =
            build_commit_fn(ckpt_store.clone(), "src::sink::kafka".to_string());
        let cp_opt =
            build_commit_fn(ckpt_store.clone(), "src::sink::redis".to_string());
        let processors: Arc<[deltaforge_core::ArcDynProcessor]> =
            Arc::from(vec![]);
        let batch_processor =
            build_batch_processor(processors, "test".to_string());

        let coord = Coordinator::builder("test-opt")
            .sinks(sinks)
            .batch_config(Some(BatchConfig {
                max_events: Some(10),
                max_bytes: None,
                max_ms: Some(100),
                respect_source_tx: None,
                max_inflight: Some(1),
                ..BatchConfig::default()
            }))
            .commit_fn("kafka", cp_req)
            .commit_fn("redis", cp_opt)
            .process_fn(batch_processor)
            .build();

        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let cancel = tokio_util::sync::CancellationToken::new();
        let (_pause_tx, pause_rx) =
            tokio::sync::watch::channel(PauseState::default());

        let source = deltaforge_core::SourceInfo {
            version: "test".into(),
            connector: "mysql".into(),
            name: "test".into(),
            db: "db".into(),
            schema: None,
            table: "table".into(),
            ts_ms: 0,
            snapshot: None,
            position: deltaforge_core::SourcePosition::default(),
        };
        let mut ev = Event::new_row(
            deltaforge_core::EventId::mysql_row_server(1, "t", 1, 0),
            source,
            deltaforge_core::Op::Create,
            None,
            Some(deltaforge_core::canonical::fixture::row(
                serde_json::json!({"id": 1}),
            )),
            deltaforge_core::TypeMapping::V2,
            0,
            0,
        );
        ev.set_checkpoint(CheckpointMeta::from_vec(b"{\"pos\":10}".to_vec()));
        ev.tx_end = true;
        tx.send(SourceItem::event(ev)).await.unwrap();
        drop(tx);

        // Pipeline continues (optional failure does not stop it under the
        // default `required` policy).
        let result = coord.run(rx, cancel, pause_rx).await;
        assert!(
            result.is_ok(),
            "optional sink failure must not stop pipeline"
        );

        // Required sink advanced; optional sink's checkpoint held.
        assert!(
            ckpt_store
                .get_raw("src::sink::kafka")
                .await
                .unwrap()
                .is_some(),
            "required sink checkpoint should advance"
        );
        assert!(
            ckpt_store
                .get_raw("src::sink::redis")
                .await
                .unwrap()
                .is_none(),
            "optional sink that dropped a row must NOT advance its checkpoint"
        );
    }

    /// R3-C2 review follow-up: a sink reporting an out-of-range DLQ failure
    /// index (corruption) is treated as un-captured and fails closed, rather
    /// than being silently counted as handled.
    #[tokio::test]
    async fn test_out_of_range_dlq_index_holds_checkpoint() {
        use checkpoints::MemCheckpointStore;

        let ckpt_store = Arc::new(MemCheckpointStore::new().unwrap());
        let sink = DlqMockSink::new_bad_index("kafka", vec![999]);
        let sinks: Vec<ArcDynSink> = vec![Arc::clone(&sink) as ArcDynSink];

        let cp_fn =
            build_commit_fn(ckpt_store.clone(), "src::sink::kafka".to_string());
        let processors: Arc<[deltaforge_core::ArcDynProcessor]> =
            Arc::from(vec![]);
        let batch_processor =
            build_batch_processor(processors, "test".to_string());

        let coord = Coordinator::builder("test-badidx")
            .sinks(sinks)
            .batch_config(Some(BatchConfig {
                max_events: Some(10),
                max_bytes: None,
                max_ms: Some(100),
                respect_source_tx: None,
                max_inflight: Some(1),
                ..BatchConfig::default()
            }))
            .commit_fn("kafka", cp_fn)
            .process_fn(batch_processor)
            .build();

        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let cancel = tokio_util::sync::CancellationToken::new();
        let (_pause_tx, pause_rx) =
            tokio::sync::watch::channel(PauseState::default());
        let source = deltaforge_core::SourceInfo {
            version: "test".into(),
            connector: "mysql".into(),
            name: "test".into(),
            db: "db".into(),
            schema: None,
            table: "table".into(),
            ts_ms: 0,
            snapshot: None,
            position: deltaforge_core::SourcePosition::default(),
        };
        let mut ev = Event::new_row(
            deltaforge_core::EventId::mysql_row_server(1, "t", 1, 0),
            source,
            deltaforge_core::Op::Create,
            None,
            Some(deltaforge_core::canonical::fixture::row(
                serde_json::json!({"id": 1}),
            )),
            deltaforge_core::TypeMapping::V2,
            0,
            0,
        );
        ev.set_checkpoint(CheckpointMeta::from_vec(b"{\"pos\":10}".to_vec()));
        ev.tx_end = true;
        tx.send(SourceItem::event(ev)).await.unwrap();
        drop(tx);

        let result = coord.run(rx, cancel, pause_rx).await;
        assert!(result.is_err(), "out-of-range DLQ index must fail closed");
        assert!(
            ckpt_store
                .get_raw("src::sink::kafka")
                .await
                .unwrap()
                .is_none(),
            "checkpoint must not advance on an out-of-range DLQ index"
        );
    }

    /// Verify that a batch where ALL events fail serialization does not
    /// call send on the sink and all events go to DLQ.
    #[tokio::test]
    async fn test_dlq_all_events_fail_no_send() {
        use checkpoints::MemCheckpointStore;
        use deltaforge_config::DlqStreamConfig;
        use storage::MemoryStorageBackend;

        let ckpt_store = Arc::new(MemCheckpointStore::new().unwrap());
        let storage_backend: storage::ArcStorageBackend =
            Arc::new(MemoryStorageBackend::new());

        // All 3 events fail.
        let sink = DlqMockSink::new("kafka", vec![0, 1, 2]);
        let sinks: Vec<ArcDynSink> = vec![Arc::clone(&sink) as ArcDynSink];

        let cp_fn =
            build_commit_fn(ckpt_store.clone(), "src::sink::kafka".to_string());
        let processors: Arc<[deltaforge_core::ArcDynProcessor]> =
            Arc::from(vec![]);
        let batch_processor =
            build_batch_processor(processors, "test".to_string());

        let dlq_writer = Arc::new(crate::dlq::DlqWriter::new(
            storage_backend.clone(),
            "test-all-fail".to_string(),
            DlqStreamConfig::default(),
            256 * 1024,
        ));

        let coord = Coordinator::builder("test-all-fail")
            .sinks(sinks)
            .batch_config(Some(BatchConfig {
                max_events: Some(10),
                max_bytes: None,
                max_ms: Some(100),
                respect_source_tx: None,
                max_inflight: Some(1),
                ..BatchConfig::default()
            }))
            .commit_fn("kafka", cp_fn)
            .process_fn(batch_processor)
            .dlq_writer(dlq_writer.clone())
            .build();

        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let cancel = tokio_util::sync::CancellationToken::new();
        let (_pause_tx, pause_rx) =
            tokio::sync::watch::channel(PauseState::default());

        let source = deltaforge_core::SourceInfo {
            version: "test".into(),
            connector: "mysql".into(),
            name: "test".into(),
            db: "db".into(),
            schema: None,
            table: "table".into(),
            ts_ms: 0,
            snapshot: None,
            position: deltaforge_core::SourcePosition::default(),
        };

        for i in 0..3 {
            let mut ev = Event::new_row(
                deltaforge_core::EventId::mysql_row_server(1, "t", 1, 0),
                source.clone(),
                deltaforge_core::Op::Create,
                None,
                Some(deltaforge_core::canonical::fixture::row(
                    serde_json::json!({"id": i}),
                )),
                deltaforge_core::TypeMapping::V2,
                0,
                0,
            );
            if i == 2 {
                ev.set_checkpoint(CheckpointMeta::from_vec(
                    b"{\"pos\":50}".to_vec(),
                ));
                ev.tx_end = true;
            }
            tx.send(SourceItem::event(ev)).await.unwrap();
        }
        drop(tx);

        let _ = coord.run(rx, cancel, pause_rx).await;

        // No events delivered to sink.
        assert_eq!(sink.delivery_count(), 0);

        // All 3 in DLQ.
        assert_eq!(dlq_writer.len().await.unwrap(), 3);

        // Checkpoint should still be committed (batch "succeeded" with all
        // events routed to DLQ - the sink returned Ok(BatchResult) not Err).
        let cp = ckpt_store.get_raw("src::sink::kafka").await.unwrap();
        assert!(cp.is_some(), "checkpoint should be committed");
    }

    /// R3-C1: without a DLQ writer configured, a required sink's per-row failure
    /// has no durable home. The sink must NOT acknowledge and the checkpoint must
    /// not advance (fail closed), rather than silently committing past the row.
    #[tokio::test]
    async fn test_required_sink_dlq_failure_no_writer_holds_checkpoint() {
        use checkpoints::MemCheckpointStore;

        let ckpt_store = Arc::new(MemCheckpointStore::new().unwrap());

        // Sink fails event at index 0 but no DLQ writer is configured.
        let sink = DlqMockSink::new("kafka", vec![0]);
        let sinks: Vec<ArcDynSink> = vec![Arc::clone(&sink) as ArcDynSink];

        let cp_fn =
            build_commit_fn(ckpt_store.clone(), "src::sink::kafka".to_string());
        let processors: Arc<[deltaforge_core::ArcDynProcessor]> =
            Arc::from(vec![]);
        let batch_processor =
            build_batch_processor(processors, "test".to_string());

        // No DLQ writer - default (None).
        let coord = Coordinator::builder("test-no-dlq")
            .sinks(sinks)
            .batch_config(Some(BatchConfig {
                max_events: Some(10),
                max_bytes: None,
                max_ms: Some(100),
                respect_source_tx: None,
                max_inflight: Some(1),
                ..BatchConfig::default()
            }))
            .commit_fn("kafka", cp_fn)
            .process_fn(batch_processor)
            .build();

        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let cancel = tokio_util::sync::CancellationToken::new();
        let (_pause_tx, pause_rx) =
            tokio::sync::watch::channel(PauseState::default());

        let source = deltaforge_core::SourceInfo {
            version: "test".into(),
            connector: "mysql".into(),
            name: "test".into(),
            db: "db".into(),
            schema: None,
            table: "table".into(),
            ts_ms: 0,
            snapshot: None,
            position: deltaforge_core::SourcePosition::default(),
        };

        let mut ev = Event::new_row(
            deltaforge_core::EventId::mysql_row_server(1, "t", 1, 0),
            source,
            deltaforge_core::Op::Create,
            None,
            Some(deltaforge_core::canonical::fixture::row(
                serde_json::json!({"id": 1}),
            )),
            deltaforge_core::TypeMapping::V2,
            0,
            0,
        );
        ev.set_checkpoint(CheckpointMeta::from_vec(b"{\"pos\":10}".to_vec()));
        ev.tx_end = true;
        tx.send(SourceItem::event(ev)).await.unwrap();
        drop(tx);

        // R3-C1: a required sink with a per-row failure and NO DLQ has no
        // durable home for the lost row. It must fail closed: the commit policy
        // is not satisfied, the coordinator errors, and the checkpoint does not
        // advance past the un-captured row (previously it silently committed).
        let result = coord.run(rx, cancel, pause_rx).await;
        assert!(
            result.is_err(),
            "required sink with an un-routable row and no DLQ must fail closed"
        );

        let cp = ckpt_store.get_raw("src::sink::kafka").await.unwrap();
        assert!(
            cp.is_none(),
            "checkpoint must NOT advance when a required sink dropped a row"
        );
    }

    // -----------------------------------------------------------------------
    // Coordinator-level sink_batch_deadline (Phase 2d)
    // -----------------------------------------------------------------------

    /// A sink that sleeps for `delay` inside `send_batch`. Used to drive the
    /// coordinator's outer deadline.
    struct SlowSink {
        id: String,
        required: bool,
        delay: Duration,
    }

    #[async_trait::async_trait]
    impl deltaforge_core::Sink for SlowSink {
        fn id(&self) -> &str {
            &self.id
        }
        fn required(&self) -> bool {
            self.required
        }
        async fn send(&self, e: &Event) -> SinkResult<()> {
            self.send_batch(std::slice::from_ref(e)).await.map(|_| ())
        }
        async fn send_batch(
            &self,
            _events: &[Event],
        ) -> SinkResult<deltaforge_core::BatchResult> {
            tokio::time::sleep(self.delay).await;
            Ok(deltaforge_core::BatchResult::ok())
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn slow_sink_trips_coordinator_deadline_required() {
        // required: true → the coordinator's commit policy fails, but the
        // pipeline doesn't lose data (source replays on restart). We assert
        // the timeout categorization (SinkError::Backpressure) by observing
        // that the failed sink's checkpoint never advances.
        use checkpoints::MemCheckpointStore;

        let store = Arc::new(MemCheckpointStore::new().unwrap());
        let slow: Arc<SlowSink> = Arc::new(SlowSink {
            id: "slow".into(),
            required: true,
            delay: Duration::from_millis(500),
        });
        let sinks: Vec<ArcDynSink> = vec![Arc::clone(&slow) as ArcDynSink];

        let cp_fn =
            build_commit_fn(store.clone(), "src::sink::slow".to_string());
        let processors: Arc<[deltaforge_core::ArcDynProcessor]> =
            Arc::from(vec![]);
        let batch_processor =
            build_batch_processor(processors, "test-deadline".to_string());

        let coord = Coordinator::builder("test-deadline")
            .sinks(sinks)
            // Tight deadline forces the timeout to fire well before the
            // 500ms sink delay completes.
            .sink_batch_deadline(Some(Duration::from_millis(50)))
            .batch_config(Some(BatchConfig {
                max_events: Some(1),
                max_bytes: None,
                max_ms: Some(50),
                respect_source_tx: None,
                max_inflight: Some(1),
                ..BatchConfig::default()
            }))
            .commit_fn("slow", cp_fn)
            .process_fn(batch_processor)
            .build();

        let (tx, rx) = tokio::sync::mpsc::channel(8);
        let cancel = tokio_util::sync::CancellationToken::new();
        let (_pause_tx, pause_rx) =
            tokio::sync::watch::channel(PauseState::default());

        let source = deltaforge_core::SourceInfo {
            version: "test".into(),
            connector: "mysql".into(),
            name: "test".into(),
            db: "db".into(),
            schema: None,
            table: "t".into(),
            ts_ms: 0,
            snapshot: None,
            position: deltaforge_core::SourcePosition::default(),
        };
        let mut ev = Event::new_row(
            deltaforge_core::EventId::mysql_row_server(1, "t", 1, 0),
            source,
            deltaforge_core::Op::Create,
            None,
            Some(deltaforge_core::canonical::fixture::row(
                serde_json::json!({"id": 1}),
            )),
            deltaforge_core::TypeMapping::V2,
            0,
            0,
        );
        ev.set_checkpoint(CheckpointMeta::from_vec(b"{\"pos\":1}".to_vec()));
        ev.tx_end = true;
        tx.send(SourceItem::event(ev)).await.unwrap();
        drop(tx);

        // Give the coordinator enough time to trip the deadline (50ms) and
        // attempt cleanup; the sink's sleep (500ms) is bypassed by the
        // timeout.
        let cancel_clone = cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(2)).await;
            cancel_clone.cancel();
        });

        let _ = coord.run(rx, cancel, pause_rx).await;

        // The required sink timed out → policy unsatisfied → checkpoint
        // never advanced. (If the deadline didn't fire, the 500ms sink
        // delay would have succeeded and the checkpoint would be set.)
        let cp = store.get_raw("src::sink::slow").await.unwrap();
        assert!(
            cp.is_none(),
            "checkpoint must not advance when required sink hits coordinator deadline"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn slow_sink_trips_coordinator_deadline_optional_kafka_progresses() {
        // Two sinks: one slow + optional, one fast + required.
        // With the coordinator deadline, the slow one times out, but the
        // fast sink still succeeds and its checkpoint advances.
        use checkpoints::MemCheckpointStore;

        let store = Arc::new(MemCheckpointStore::new().unwrap());
        let fast = MockSink::new("kafka", true);
        let slow: Arc<SlowSink> = Arc::new(SlowSink {
            id: "slow-s3".into(),
            required: false,
            delay: Duration::from_millis(500),
        });
        let sinks: Vec<ArcDynSink> = vec![
            Arc::clone(&fast) as ArcDynSink,
            Arc::clone(&slow) as ArcDynSink,
        ];

        let cp_fast =
            build_commit_fn(store.clone(), "src::sink::kafka".to_string());
        let cp_slow =
            build_commit_fn(store.clone(), "src::sink::slow-s3".to_string());
        let processors: Arc<[deltaforge_core::ArcDynProcessor]> =
            Arc::from(vec![]);
        let batch_processor = build_batch_processor(
            processors,
            "test-deadline-mixed".to_string(),
        );

        let coord = Coordinator::builder("test-deadline-mixed")
            .sinks(sinks)
            .sink_batch_deadline(Some(Duration::from_millis(50)))
            .batch_config(Some(BatchConfig {
                max_events: Some(1),
                max_bytes: None,
                max_ms: Some(50),
                respect_source_tx: None,
                max_inflight: Some(1),
                ..BatchConfig::default()
            }))
            .commit_fn("kafka", cp_fast)
            .commit_fn("slow-s3", cp_slow)
            .process_fn(batch_processor)
            .build();

        let (tx, rx) = tokio::sync::mpsc::channel(8);
        let cancel = tokio_util::sync::CancellationToken::new();
        let (_pause_tx, pause_rx) =
            tokio::sync::watch::channel(PauseState::default());

        let source = deltaforge_core::SourceInfo {
            version: "t".into(),
            connector: "mysql".into(),
            name: "t".into(),
            db: "db".into(),
            schema: None,
            table: "t".into(),
            ts_ms: 0,
            snapshot: None,
            position: deltaforge_core::SourcePosition::default(),
        };
        let mut ev = Event::new_row(
            deltaforge_core::EventId::mysql_row_server(1, "t", 1, 0),
            source,
            deltaforge_core::Op::Create,
            None,
            Some(deltaforge_core::canonical::fixture::row(
                serde_json::json!({"id": 1}),
            )),
            deltaforge_core::TypeMapping::V2,
            0,
            0,
        );
        ev.set_checkpoint(CheckpointMeta::from_vec(b"{\"pos\":1}".to_vec()));
        ev.tx_end = true;
        tx.send(SourceItem::event(ev)).await.unwrap();
        drop(tx);

        let cancel_clone = cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(2)).await;
            cancel_clone.cancel();
        });

        let _ = coord.run(rx, cancel, pause_rx).await;

        // Fast sink delivered the event → its checkpoint advanced.
        assert_eq!(
            fast.delivery_count(),
            1,
            "required fast sink should have received the event"
        );
        let cp_fast = store.get_raw("src::sink::kafka").await.unwrap();
        assert!(
            cp_fast.is_some(),
            "fast sink's checkpoint advances despite slow optional sink timing out"
        );
        // Slow optional sink did NOT advance.
        let cp_slow = store.get_raw("src::sink::slow-s3").await.unwrap();
        assert!(
            cp_slow.is_none(),
            "slow optional sink's checkpoint stays behind on coordinator timeout"
        );
    }

    // ── Delivery context: the authoritative checkpoint reaches sinks ─────────

    /// One recorded delivery: (event count, checkpoint bytes, watermark bytes).
    type CtxDelivery = (usize, Vec<u8>, Option<Vec<u8>>);

    /// Records the SinkBatchContext each delivery carried.
    struct CtxSink {
        id: String,
        seen: std::sync::Mutex<Vec<CtxDelivery>>,
    }
    impl CtxSink {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                id: "ctx".into(),
                seen: std::sync::Mutex::new(Vec::new()),
            })
        }
        fn deliveries(&self) -> Vec<CtxDelivery> {
            self.seen.lock().unwrap().clone()
        }
    }
    #[async_trait::async_trait]
    impl deltaforge_core::Sink for CtxSink {
        fn id(&self) -> &str {
            &self.id
        }
        async fn send(&self, _e: &Event) -> SinkResult<()> {
            Ok(())
        }
        async fn send_batch_with_context(
            &self,
            events: &[Event],
            ctx: &deltaforge_core::SinkBatchContext,
        ) -> SinkResult<deltaforge_core::BatchResult> {
            self.seen.lock().unwrap().push((
                events.len(),
                ctx.checkpoint.as_bytes().to_vec(),
                ctx.durable_watermark.clone(),
            ));
            Ok(deltaforge_core::BatchResult::ok())
        }
    }

    struct DropLastProcessor;
    #[async_trait::async_trait]
    impl deltaforge_core::Processor for DropLastProcessor {
        fn id(&self) -> &str {
            "drop-last"
        }
        async fn process(
            &self,
            mut events: Vec<Event>,
            _ctx: &BatchContext,
        ) -> anyhow::Result<Vec<Event>> {
            events.pop();
            Ok(events)
        }
        fn identity_digest(&self) -> &str {
            "drop-last-v1"
        }
    }

    struct FanOutProcessor;
    #[async_trait::async_trait]
    impl deltaforge_core::Processor for FanOutProcessor {
        fn id(&self) -> &str {
            "fan-out"
        }
        async fn process(
            &self,
            events: Vec<Event>,
            _ctx: &BatchContext,
        ) -> anyhow::Result<Vec<Event>> {
            let mut out = events.clone();
            out.extend(events);
            Ok(out)
        }
        fn identity_digest(&self) -> &str {
            "fan-out-v1"
        }
    }

    /// Run 3 standalone events (the last carrying an `authoritative` source
    /// boundary: checkpoint + watermark) through a coordinator with `proc`,
    /// returning the sink's recorded contexts. The context is built solely from
    /// the batch's source boundary - there is no independent watermark builder.
    async fn deliver_with_processor(
        proc: deltaforge_core::ArcDynProcessor,
    ) -> Vec<CtxDelivery> {
        use checkpoints::MemCheckpointStore;
        let store = Arc::new(MemCheckpointStore::new().unwrap());
        let sink = CtxSink::new();
        let sinks: Vec<ArcDynSink> = vec![Arc::clone(&sink) as ArcDynSink];
        let cp_fn = build_commit_fn(store, "src::sink::ctx".to_string());
        let procs: Arc<[deltaforge_core::ArcDynProcessor]> =
            Arc::from(vec![proc]);
        let batch_processor = build_batch_processor(procs, "test".to_string());
        let coord = Coordinator::builder("test-ctx")
            .sinks(sinks)
            .batch_config(Some(BatchConfig {
                max_events: Some(10),
                max_ms: Some(50),
                respect_source_tx: Some(true),
                max_inflight: Some(1),
                ..BatchConfig::default()
            }))
            .commit_fn("ctx", cp_fn)
            .process_fn(batch_processor)
            .build();

        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let cancel = tokio_util::sync::CancellationToken::new();
        let (_pause_tx, pause_rx) =
            tokio::sync::watch::channel(PauseState::default());

        let source = deltaforge_core::SourceInfo {
            version: "t".into(),
            connector: "mysql".into(),
            name: "t".into(),
            db: "db".into(),
            schema: None,
            table: "t".into(),
            ts_ms: 0,
            snapshot: None,
            position: deltaforge_core::SourcePosition::default(),
        };
        for i in 0..3 {
            let mut ev = Event::new_row(
                deltaforge_core::EventId::mysql_row_server(1, "t", 1, i),
                source.clone(),
                deltaforge_core::Op::Create,
                None,
                Some(deltaforge_core::canonical::fixture::row(
                    serde_json::json!({ "id": i }),
                )),
                deltaforge_core::TypeMapping::V2,
                0,
                0,
            );
            ev.transaction = None; // standalone
            // Only the LAST event carries the authoritative source boundary.
            if i == 2 {
                ev.set_boundary(deltaforge_core::SourceBoundary {
                    checkpoint: CheckpointMeta::from_vec(
                        b"authoritative".to_vec(),
                    ),
                    durable_watermark: Some(std::sync::Arc::from(
                        b"authoritative".to_vec(),
                    )),
                });
            }
            tx.send(SourceItem::event(ev)).await.unwrap();
        }
        drop(tx);
        coord.run(rx, cancel, pause_rx).await.unwrap();
        sink.deliveries()
    }

    #[tokio::test]
    async fn context_checkpoint_survives_filtered_last_event() {
        // The processor drops the last event (which carried the checkpoint); the
        // context checkpoint must still be the authoritative pre-processing one.
        let d = deliver_with_processor(Arc::new(DropLastProcessor)).await;
        assert_eq!(d.len(), 1);
        assert_eq!(d[0].0, 2, "two events survived");
        assert_eq!(d[0].1, b"authoritative");
        assert_eq!(d[0].2.as_deref(), Some(&b"authoritative"[..]));
    }

    #[tokio::test]
    async fn context_present_for_fully_filtered_batch() {
        // All events dropped: the sink still receives an empty batch with the
        // authoritative context so it can publish a zero-object entry.
        let d = deliver_with_processor(Arc::new(DropAllProcessor)).await;
        assert_eq!(d.len(), 1);
        assert_eq!(d[0].0, 0, "empty batch delivered");
        assert_eq!(d[0].1, b"authoritative");
        assert_eq!(d[0].2.as_deref(), Some(&b"authoritative"[..]));
    }

    #[tokio::test]
    async fn context_watermark_unchanged_by_fan_out() {
        // Fan-out doubles the events but must not change the source watermark.
        let d = deliver_with_processor(Arc::new(FanOutProcessor)).await;
        assert_eq!(d.len(), 1);
        assert_eq!(d[0].0, 6, "3 events fanned out to 6");
        assert_eq!(d[0].1, b"authoritative");
        assert_eq!(d[0].2.as_deref(), Some(&b"authoritative"[..]));
    }

    /// The commit marker's boundary watermark reaches the sink context even when
    /// a processor filters the whole transaction away.
    #[tokio::test]
    async fn context_boundary_watermark_survives_full_filtering() {
        use checkpoints::MemCheckpointStore;
        let store = Arc::new(MemCheckpointStore::new().unwrap());
        let sink = CtxSink::new();
        let sinks: Vec<ArcDynSink> = vec![Arc::clone(&sink) as ArcDynSink];
        let cp_fn = build_commit_fn(store, "src::sink::ctx".to_string());
        let procs: Arc<[deltaforge_core::ArcDynProcessor]> =
            Arc::from(vec![Arc::new(DropAllProcessor) as _]);
        let batch_processor = build_batch_processor(procs, "test".to_string());
        let coord = Coordinator::builder("test-ctx-wm")
            .sinks(sinks)
            .batch_config(Some(BatchConfig {
                max_events: Some(1000),
                max_ms: Some(60_000),
                respect_source_tx: Some(true),
                max_inflight: Some(1),
                ..BatchConfig::default()
            }))
            .commit_fn("ctx", cp_fn)
            .process_fn(batch_processor)
            .build();

        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let cancel = tokio_util::sync::CancellationToken::new();
        let (_pause_tx, pause_rx) =
            tokio::sync::watch::channel(PauseState::default());

        tx.send(SourceItem::TxBegin {
            tx_id: "gtid:1".into(),
        })
        .await
        .unwrap();
        tx.send(SourceItem::event(tx_event(1, "gtid:1", b"row")))
            .await
            .unwrap();
        tx.send(SourceItem::TxCommit {
            tx_id: "gtid:1".into(),
            boundary: deltaforge_core::SourceBoundary {
                checkpoint: CheckpointMeta::from_vec(b"cp-1".to_vec()),
                durable_watermark: Some(std::sync::Arc::from(
                    b"WATERMARK".to_vec(),
                )),
            },
        })
        .await
        .unwrap();
        drop(tx);
        coord.run(rx, cancel, pause_rx).await.unwrap();

        let d = sink.deliveries();
        assert_eq!(d.len(), 1);
        assert_eq!(d[0].0, 0, "fully filtered -> empty batch delivered");
        assert_eq!(
            d[0].2.as_deref(),
            Some(&b"WATERMARK"[..]),
            "boundary watermark reaches the context despite full filtering"
        );
    }

    /// A standalone (non-transactional) CDC event - e.g. a non-GTID MySQL row,
    /// which has no TxCommit - carries its durable watermark atomically via
    /// `Event::set_boundary`; that watermark reaches the sink context and
    /// survives a processor that filters the event away.
    #[tokio::test]
    async fn standalone_event_boundary_watermark_reaches_context() {
        use checkpoints::MemCheckpointStore;
        let store = Arc::new(MemCheckpointStore::new().unwrap());
        let sink = CtxSink::new();
        let sinks: Vec<ArcDynSink> = vec![Arc::clone(&sink) as ArcDynSink];
        let cp_fn = build_commit_fn(store, "src::sink::ctx".to_string());
        // Filter the event away to prove the watermark is carried on the batch,
        // not on the surviving events.
        let procs: Arc<[deltaforge_core::ArcDynProcessor]> =
            Arc::from(vec![Arc::new(DropAllProcessor) as _]);
        let batch_processor = build_batch_processor(procs, "test".to_string());
        let coord = Coordinator::builder("test-standalone-wm")
            .sinks(sinks)
            .batch_config(Some(BatchConfig {
                max_events: Some(1000),
                max_ms: Some(60_000),
                respect_source_tx: Some(true),
                max_inflight: Some(1),
                ..BatchConfig::default()
            }))
            .commit_fn("ctx", cp_fn)
            .process_fn(batch_processor)
            .build();

        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let cancel = tokio_util::sync::CancellationToken::new();
        let (_pause_tx, pause_rx) =
            tokio::sync::watch::channel(PauseState::default());

        // A standalone event (no `transaction`, no TxBegin/TxCommit) carrying an
        // atomic boundary: checkpoint + binlog file/pos watermark.
        let mut ev = tx_event(1, "unused", b"unused");
        ev.transaction = None;
        ev.set_boundary(deltaforge_core::SourceBoundary {
            checkpoint: CheckpointMeta::from_vec(b"binlog-cp".to_vec()),
            durable_watermark: Some(std::sync::Arc::from(
                b"BINLOG-WM".to_vec(),
            )),
        });
        tx.send(SourceItem::event(ev)).await.unwrap();
        drop(tx);
        coord.run(rx, cancel, pause_rx).await.unwrap();

        let d = sink.deliveries();
        assert_eq!(d.len(), 1);
        assert_eq!(d[0].0, 0, "standalone event filtered -> empty batch");
        assert_eq!(
            d[0].2.as_deref(),
            Some(&b"BINLOG-WM"[..]),
            "standalone event's carried watermark reaches the context"
        );
    }

    /// Build a coordinator + CtxSink for the boundary-item tests. `max_events`
    /// controls whether the standalone rows flush before the boundary arrives.
    fn boundary_coord(
        max_events: usize,
    ) -> (Coordinator<CheckpointMeta>, Arc<CtxSink>) {
        let (c, s, _) = boundary_coord_store(max_events);
        (c, s)
    }

    /// As [`boundary_coord`], with the checkpoint store (key `src::sink::ctx`).
    fn boundary_coord_store(
        max_events: usize,
    ) -> (
        Coordinator<CheckpointMeta>,
        Arc<CtxSink>,
        Arc<checkpoints::MemCheckpointStore>,
    ) {
        use checkpoints::MemCheckpointStore;
        let store = Arc::new(MemCheckpointStore::new().unwrap());
        let kept = Arc::clone(&store);
        let sink = CtxSink::new();
        let sinks: Vec<ArcDynSink> = vec![Arc::clone(&sink) as ArcDynSink];
        let cp_fn = build_commit_fn(store, "src::sink::ctx".to_string());
        let batch_processor =
            build_batch_processor(Arc::from(vec![]), "test".to_string());
        let coord = Coordinator::builder("test-boundary")
            .sinks(sinks)
            .batch_config(Some(BatchConfig {
                max_events: Some(max_events),
                max_ms: Some(60_000),
                respect_source_tx: Some(true),
                max_inflight: Some(1),
                ..BatchConfig::default()
            }))
            .commit_fn("ctx", cp_fn)
            .process_fn(batch_processor)
            .build();
        (coord, sink, kept)
    }

    fn snapshot_completion_boundary() -> SourceItem {
        SourceItem::Boundary {
            boundary: deltaforge_core::SourceBoundary {
                checkpoint: CheckpointMeta::from_vec(b"snap-done".to_vec()),
                durable_watermark: Some(std::sync::Arc::from(
                    b"COMPLETED".to_vec(),
                )),
            },
        }
    }

    fn standalone_row(id: i64) -> SourceItem {
        let mut ev = tx_event(id, "unused", b"unused");
        ev.transaction = None;
        SourceItem::event(ev)
    }

    /// Snapshot rows of one chunk; only the last carries the chunk's
    /// boundary (as the snapshot publisher sends them).
    fn snapshot_chunk(
        first_id: i64,
        rows: i64,
        cp: &[u8],
        wm: &[u8],
    ) -> Vec<SourceItem> {
        (0..rows)
            .map(|i| {
                let mut ev = tx_event(first_id + i, "unused", b"unused");
                ev.transaction = None;
                ev.source.snapshot = Some("true".into());
                ev.boundary = None;
                if i == rows - 1 {
                    ev.set_boundary(deltaforge_core::SourceBoundary {
                        checkpoint: CheckpointMeta::from_vec(cp.to_vec()),
                        durable_watermark: Some(std::sync::Arc::from(
                            wm.to_vec(),
                        )),
                    });
                }
                SourceItem::event(ev)
            })
            .collect()
    }

    /// A sink that records each delivery's time and size, taking `delay`.
    struct TimedSink {
        id: String,
        delay: std::time::Duration,
        seen: std::sync::Mutex<Vec<(std::time::Instant, usize)>>,
    }

    #[async_trait::async_trait]
    impl deltaforge_core::Sink for TimedSink {
        fn id(&self) -> &str {
            &self.id
        }
        async fn send(&self, _e: &Event) -> SinkResult<()> {
            Ok(())
        }
        async fn send_batch_with_context(
            &self,
            events: &[Event],
            _ctx: &deltaforge_core::SinkBatchContext,
        ) -> SinkResult<deltaforge_core::BatchResult> {
            tokio::time::sleep(self.delay).await;
            self.seen
                .lock()
                .unwrap()
                .push((std::time::Instant::now(), events.len()));
            Ok(deltaforge_core::BatchResult::ok())
        }
        async fn barrier(
            &self,
            _kind: &deltaforge_core::BarrierKind,
            _ctx: &deltaforge_core::SinkBatchContext,
        ) -> SinkResult<()> {
            Ok(())
        }
    }

    /// A tx-aligned coordinator with a 10 s batch deadline (never reached by
    /// these tests) delivering to a `TimedSink` taking `delay`.
    fn timed_coord(
        delay: std::time::Duration,
    ) -> (
        Coordinator<CheckpointMeta>,
        Arc<TimedSink>,
        Arc<checkpoints::MemCheckpointStore>,
    ) {
        let store = Arc::new(checkpoints::MemCheckpointStore::new().unwrap());
        let sink = Arc::new(TimedSink {
            id: "timed".into(),
            delay,
            seen: Default::default(),
        });
        let coord = Coordinator::builder("test-timed")
            .sinks(vec![Arc::clone(&sink) as ArcDynSink])
            .batch_config(Some(BatchConfig {
                max_events: Some(1000),
                max_ms: Some(10_000),
                respect_source_tx: Some(true),
                max_inflight: Some(1),
                ..BatchConfig::default()
            }))
            .commit_fn(
                "timed",
                build_commit_fn(store.clone(), "src::sink::timed".to_string()),
            )
            .process_fn(build_batch_processor(
                Arc::from(vec![]),
                "test".to_string(),
            ))
            .build();
        (coord, sink, store)
    }

    /// One transaction's items: begin, `rows` rows, commit at `cp`.
    fn one_tx(n: i64, rows: i64) -> Vec<SourceItem> {
        let txn = format!("gtid:{n}");
        let mut items = vec![SourceItem::TxBegin { tx_id: txn.clone() }];
        for i in 0..rows {
            items.push(SourceItem::event(tx_event(n * 100 + i, &txn, b"row")));
        }
        items.push(SourceItem::TxCommit {
            tx_id: txn,
            boundary: deltaforge_core::SourceBoundary::checkpoint_only(
                CheckpointMeta::from_vec(format!("cp-{n}").into_bytes()),
            ),
        });
        items
    }

    /// Run `coord` on a channel the test feeds; returns the sender and the
    /// run's handle.
    fn start_fed(
        coord: Coordinator<CheckpointMeta>,
    ) -> (
        tokio::sync::mpsc::Sender<SourceItem>,
        tokio::task::JoinHandle<Result<()>>,
    ) {
        let (tx, rx) = tokio::sync::mpsc::channel(4096);
        let cancel = tokio_util::sync::CancellationToken::new();
        let (pause_tx, pause_rx) =
            tokio::sync::watch::channel(PauseState::default());
        let handle = tokio::spawn(async move {
            let _keep = pause_tx;
            coord.run(rx, cancel, pause_rx).await
        });
        (tx, handle)
    }

    /// A transaction committed while the input is otherwise quiet is
    /// delivered at once, not at the batch deadline.
    #[tokio::test]
    async fn a_committed_transaction_on_a_quiet_input_is_delivered_at_once() {
        let ms = std::time::Duration::from_millis;
        let (coord, sink, store) = timed_coord(ms(0));
        let (tx, handle) = start_fed(coord);
        let t0 = std::time::Instant::now();
        for item in one_tx(1, 1) {
            tx.send(item).await.unwrap();
        }
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while sink.seen.lock().unwrap().is_empty() {
                tokio::time::sleep(ms(1)).await;
            }
        })
        .await
        .unwrap();
        let at = sink.seen.lock().unwrap()[0].0;
        assert!(at - t0 < ms(1000), "delivered after {:?}", at - t0);
        drop(tx);
        handle.await.unwrap().unwrap();
        assert_eq!(
            store.get_raw("src::sink::timed").await.unwrap().as_deref(),
            Some(&b"cp-1"[..])
        );
    }

    /// An open transaction is never delivered, however quiet the input.
    #[tokio::test]
    async fn an_open_transaction_is_never_delivered_early() {
        let ms = std::time::Duration::from_millis;
        let (coord, sink, _store) = timed_coord(ms(0));
        let (tx, handle) = start_fed(coord);
        let mut items = one_tx(1, 3);
        let commit = items.pop().unwrap();
        for item in items {
            tx.send(item).await.unwrap();
        }
        tokio::time::sleep(ms(300)).await;
        assert!(
            sink.seen.lock().unwrap().is_empty(),
            "nothing of an open transaction"
        );
        tx.send(commit).await.unwrap();
        drop(tx);
        handle.await.unwrap().unwrap();
        assert_eq!(
            sink.seen
                .lock()
                .unwrap()
                .iter()
                .map(|(_, n)| *n)
                .collect::<Vec<_>>(),
            [3]
        );
    }

    /// A transaction committed while a batch is being delivered waits for
    /// it, then goes at once (not at the deadline).
    #[tokio::test]
    async fn a_transaction_waiting_on_a_delivery_goes_when_it_ends() {
        let ms = std::time::Duration::from_millis;
        let (coord, sink, store) = timed_coord(ms(200));
        let (tx, handle) = start_fed(coord);
        let t0 = std::time::Instant::now();
        for item in one_tx(1, 1) {
            tx.send(item).await.unwrap();
        }
        tokio::time::sleep(ms(50)).await;
        for item in one_tx(2, 1) {
            tx.send(item).await.unwrap();
        }
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while sink.seen.lock().unwrap().len() < 2 {
                tokio::time::sleep(ms(1)).await;
            }
        })
        .await
        .unwrap();
        let seen = sink.seen.lock().unwrap().clone();
        // The second went right after the first's delivery, well before the
        // 10 s deadline.
        assert!(
            seen[1].0 - t0 < ms(1500),
            "second delivered after {:?}",
            seen[1].0 - t0
        );
        assert_eq!(seen.iter().map(|(_, n)| *n).collect::<Vec<_>>(), [1, 1]);
        drop(tx);
        handle.await.unwrap().unwrap();
        assert_eq!(
            store.get_raw("src::sink::timed").await.unwrap().as_deref(),
            Some(&b"cp-2"[..])
        );
    }

    /// A transaction drained soon after the previous drained flush waits
    /// for the flush interval (40 ms by default), not for the deadline.
    #[tokio::test]
    async fn a_drained_flush_waits_for_the_flush_interval() {
        let ms = std::time::Duration::from_millis;
        let (coord, sink, _store) = timed_coord(ms(0));
        let (tx, handle) = start_fed(coord);
        for item in one_tx(1, 1) {
            tx.send(item).await.unwrap();
        }
        tokio::time::sleep(ms(5)).await;
        for item in one_tx(2, 1) {
            tx.send(item).await.unwrap();
        }
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while sink.seen.lock().unwrap().len() < 2 {
                tokio::time::sleep(ms(1)).await;
            }
        })
        .await
        .unwrap();
        let seen = sink.seen.lock().unwrap().clone();
        let gap = seen[1].0 - seen[0].0;
        assert!(gap >= ms(14), "held for the interval: {gap:?}");
        assert!(gap < ms(1000), "not until the deadline: {gap:?}");
        drop(tx);
        handle.await.unwrap().unwrap();
    }

    /// A steady trickle is batched over the flush interval, not delivered
    /// a transaction at a time.
    #[tokio::test]
    async fn a_steady_trickle_is_batched_over_the_flush_interval() {
        let ms = std::time::Duration::from_millis;
        let (coord, sink, store) = timed_coord(ms(0));
        let (tx, handle) = start_fed(coord);
        // 100 single-row transactions, one every 2 ms (about 200 ms).
        for n in 1..=100 {
            for item in one_tx(n, 1) {
                tx.send(item).await.unwrap();
            }
            tokio::time::sleep(ms(2)).await;
        }
        drop(tx);
        handle.await.unwrap().unwrap();
        let sizes: Vec<usize> =
            sink.seen.lock().unwrap().iter().map(|(_, n)| *n).collect();
        assert_eq!(sizes.iter().sum::<usize>(), 100);
        assert!(sizes.len() <= 25, "{} batches: {sizes:?}", sizes.len());
        assert_eq!(
            store.get_raw("src::sink::timed").await.unwrap().as_deref(),
            Some(&b"cp-100"[..])
        );
    }

    /// Under load, transactions keep batching: those committed while a
    /// batch is in flight go together in the next.
    #[tokio::test]
    async fn transactions_arriving_during_a_delivery_are_batched_together() {
        let ms = std::time::Duration::from_millis;
        let (coord, sink, store) = timed_coord(ms(50));
        let (tx, handle) = start_fed(coord);
        // 100 single-row transactions, one every 2 ms, against 50 ms
        // deliveries.
        for n in 1..=100 {
            for item in one_tx(n, 1) {
                tx.send(item).await.unwrap();
            }
            tokio::time::sleep(ms(2)).await;
        }
        drop(tx);
        handle.await.unwrap().unwrap();
        let sizes: Vec<usize> =
            sink.seen.lock().unwrap().iter().map(|(_, n)| *n).collect();
        assert_eq!(sizes.iter().sum::<usize>(), 100);
        assert!(sizes.len() <= 20, "{} batches: {sizes:?}", sizes.len());
        assert_eq!(
            store.get_raw("src::sink::timed").await.unwrap().as_deref(),
            Some(&b"cp-100"[..])
        );
    }

    /// A sink that records when each delivery starts and ends (by its
    /// checkpoint) and takes `delay` to deliver.
    struct PacedSink {
        id: String,
        delay: std::time::Duration,
        log: Arc<std::sync::Mutex<Vec<String>>>,
    }

    #[async_trait::async_trait]
    impl deltaforge_core::Sink for PacedSink {
        fn id(&self) -> &str {
            &self.id
        }
        async fn send(&self, _e: &Event) -> SinkResult<()> {
            Ok(())
        }
        async fn send_batch_with_context(
            &self,
            _events: &[Event],
            ctx: &deltaforge_core::SinkBatchContext,
        ) -> SinkResult<deltaforge_core::BatchResult> {
            let cp =
                String::from_utf8_lossy(ctx.checkpoint.as_bytes()).to_string();
            self.log.lock().unwrap().push(format!("deliver-start {cp}"));
            tokio::time::sleep(self.delay).await;
            self.log.lock().unwrap().push(format!("deliver-end {cp}"));
            Ok(deltaforge_core::BatchResult::ok())
        }
        async fn barrier(
            &self,
            _kind: &deltaforge_core::BarrierKind,
            _ctx: &deltaforge_core::SinkBatchContext,
        ) -> SinkResult<()> {
            Ok(())
        }
    }

    /// A coordinator whose processing takes `process` per batch (logging its
    /// start and end by the batch's first row id) and fails for the batch
    /// starting at `fail_at`, delivering to a sink taking `deliver`.
    fn paced_coord(
        process: std::time::Duration,
        deliver: std::time::Duration,
        fail_at: Option<i64>,
    ) -> (
        Coordinator<CheckpointMeta>,
        Arc<std::sync::Mutex<Vec<String>>>,
        Arc<checkpoints::MemCheckpointStore>,
    ) {
        use futures::FutureExt;
        let log = Arc::new(std::sync::Mutex::new(Vec::new()));
        let store = Arc::new(checkpoints::MemCheckpointStore::new().unwrap());
        let sink = Arc::new(PacedSink {
            id: "paced".into(),
            delay: deliver,
            log: Arc::clone(&log),
        });
        let plog = Arc::clone(&log);
        let process_fn: ProcessBatchFn<CheckpointMeta> =
            Arc::new(move |events: Vec<Event>| {
                let log = Arc::clone(&plog);
                async move {
                    // The batch's first row id.
                    let first = events
                        .first()
                        .and_then(|e| e.after.as_ref())
                        .and_then(|r| match r.get("id") {
                            Some(deltaforge_core::CanonicalValue::Db(
                                deltaforge_core::canonical::DbValue::Int {
                                    value,
                                    ..
                                },
                            )) => Some(*value),
                            _ => None,
                        })
                        .unwrap_or(-1);
                    log.lock().unwrap().push(format!("process-start {first}"));
                    tokio::time::sleep(process).await;
                    log.lock().unwrap().push(format!("process-end {first}"));
                    if fail_at == Some(first) {
                        anyhow::bail!("processor failed on purpose");
                    }
                    let last_checkpoint = events
                        .iter()
                        .rev()
                        .find_map(|e| e.checkpoint())
                        .cloned();
                    Ok(ProcessedBatch {
                        events,
                        last_checkpoint,
                    })
                }
                .boxed()
            });
        let coord = Coordinator::builder("test-paced")
            .sinks(vec![sink as ArcDynSink])
            .batch_config(Some(BatchConfig {
                max_events: Some(3),
                max_ms: Some(60_000),
                respect_source_tx: Some(true),
                max_inflight: Some(1),
                ..BatchConfig::default()
            }))
            .commit_fn(
                "paced",
                build_commit_fn(store.clone(), "src::sink::paced".to_string()),
            )
            .process_fn(process_fn)
            .build();
        (coord, log, store)
    }

    fn three_chunks() -> Vec<SourceItem> {
        snapshot_chunk(1, 3, b"cp-1", b"WM-1")
            .into_iter()
            .chain(snapshot_chunk(4, 3, b"cp-2", b"WM-2"))
            .chain(snapshot_chunk(7, 3, b"cp-3", b"WM-3"))
            .collect()
    }

    /// The next batch's processors run while the current batch is
    /// delivered; processing, delivery and commits stay in order.
    #[tokio::test]
    async fn the_next_batch_is_processed_while_the_current_one_is_delivered() {
        let ms = std::time::Duration::from_millis;
        let (coord, log, store) = paced_coord(ms(30), ms(80), None);
        feed_and_run(coord, three_chunks()).await.unwrap();
        let log = log.lock().unwrap().clone();
        let at = |entry: &str| {
            log.iter()
                .position(|e| e.starts_with(entry))
                .unwrap_or_else(|| panic!("{entry} missing from {log:?}"))
        };
        let order = |kind: &str| -> Vec<String> {
            log.iter()
                .filter(|e| e.starts_with(kind))
                .cloned()
                .collect()
        };
        assert_eq!(
            order("deliver-start"),
            [
                "deliver-start cp-1",
                "deliver-start cp-2",
                "deliver-start cp-3"
            ]
        );
        // Processing is sequential and in order.
        let starts = order("process-start");
        assert_eq!(starts.len(), 3);
        assert!(at("process-end 1") < at("process-start 4"));
        assert!(at("process-end 4") < at("process-start 7"));
        // The second batch was processed during the first's delivery.
        assert!(at("process-start 4") < at("deliver-end cp-1"));
        assert_eq!(
            store.get_raw("src::sink::paced").await.unwrap().as_deref(),
            Some(&b"cp-3"[..])
        );
    }

    /// A batch whose processors fail is never delivered, but the batch
    /// before it, being delivered meanwhile, is delivered and committed.
    #[tokio::test]
    async fn a_processing_failure_stops_after_the_batches_before_it() {
        let ms = std::time::Duration::from_millis;
        let (coord, log, store) = paced_coord(ms(10), ms(60), Some(4));
        let err = feed_and_run(coord, three_chunks()).await.unwrap_err();
        assert!(format!("{err:#}").contains("process batch"), "{err:#}");
        let log = log.lock().unwrap().clone();
        let delivered: Vec<&String> = log
            .iter()
            .filter(|e| e.starts_with("deliver-end"))
            .collect();
        assert_eq!(delivered, ["deliver-end cp-1"]);
        assert_eq!(
            store.get_raw("src::sink::paced").await.unwrap().as_deref(),
            Some(&b"cp-1"[..])
        );
    }

    /// A snapshot chunk is one unit: a batch limit below the chunk size never
    /// cuts it, so every delivered batch ends at a chunk boundary and carries
    /// its durable watermark (a durable sink refuses a batch without one).
    #[tokio::test]
    async fn the_batch_limit_never_cuts_a_snapshot_chunk() {
        let (coord, sink) = boundary_coord(2);
        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let cancel = tokio_util::sync::CancellationToken::new();
        let (_p, pause_rx) = tokio::sync::watch::channel(PauseState::default());
        for item in snapshot_chunk(1, 3, b"cp-1", b"WM-1")
            .into_iter()
            .chain(snapshot_chunk(4, 3, b"cp-2", b"WM-2"))
        {
            tx.send(item).await.unwrap();
        }
        drop(tx);
        coord.run(rx, cancel, pause_rx).await.unwrap();

        let d = sink.deliveries();
        let got: Vec<(usize, Vec<u8>, Option<Vec<u8>>)> = d
            .iter()
            .map(|(n, cp, wm)| {
                (*n, cp.clone(), wm.as_ref().map(|w| w.to_vec()))
            })
            .collect();
        assert_eq!(
            got,
            vec![
                (3, b"cp-1".to_vec(), Some(b"WM-1".to_vec())),
                (3, b"cp-2".to_vec(), Some(b"WM-2".to_vec())),
            ]
        );
    }

    /// The batch timer never flushes part of a snapshot chunk either.
    #[tokio::test]
    async fn the_batch_timer_never_cuts_a_snapshot_chunk() {
        use checkpoints::MemCheckpointStore;
        let store = Arc::new(MemCheckpointStore::new().unwrap());
        let sink = CtxSink::new();
        let coord = Coordinator::builder("test-timer-chunk")
            .sinks(vec![Arc::clone(&sink) as ArcDynSink])
            .batch_config(Some(BatchConfig {
                max_events: Some(1000),
                max_ms: Some(5),
                respect_source_tx: Some(true),
                max_inflight: Some(1),
                ..BatchConfig::default()
            }))
            .commit_fn(
                "ctx",
                build_commit_fn(store, "src::sink::ctx".to_string()),
            )
            .process_fn(build_batch_processor(
                Arc::from(vec![]),
                "test".to_string(),
            ))
            .build();
        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let cancel = tokio_util::sync::CancellationToken::new();
        let (_p, pause_rx) = tokio::sync::watch::channel(PauseState::default());
        let run =
            tokio::spawn(async move { coord.run(rx, cancel, pause_rx).await });
        let mut chunk = snapshot_chunk(1, 3, b"cp-1", b"WM-1");
        let last = chunk.pop().unwrap();
        for item in chunk {
            tx.send(item).await.unwrap();
        }
        // Many timer ticks pass mid-chunk.
        tokio::time::sleep(Duration::from_millis(100)).await;
        tx.send(last).await.unwrap();
        drop(tx);
        run.await.unwrap().unwrap();

        let d = sink.deliveries();
        assert_eq!(d.len(), 1, "one batch: the whole chunk");
        assert_eq!(d[0].0, 3);
        assert_eq!(d[0].2.as_deref(), Some(&b"WM-1"[..]));
    }

    /// A boundary item applies to a pending snapshot batch: the buffered rows and
    /// the completion boundary are delivered together in one batch.
    #[tokio::test]
    async fn boundary_item_applies_to_pending_batch() {
        let (coord, sink) = boundary_coord(1000); // rows stay buffered
        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let cancel = tokio_util::sync::CancellationToken::new();
        let (_p, pause_rx) = tokio::sync::watch::channel(PauseState::default());

        tx.send(standalone_row(1)).await.unwrap();
        tx.send(standalone_row(2)).await.unwrap();
        tx.send(snapshot_completion_boundary()).await.unwrap();
        drop(tx);
        coord.run(rx, cancel, pause_rx).await.unwrap();

        let d = sink.deliveries();
        assert_eq!(d.len(), 1, "buffered rows + boundary deliver as one batch");
        assert_eq!(d[0].0, 2, "both rows present");
        assert_eq!(
            d[0].1, b"snap-done",
            "context checkpoint is the boundary's"
        );
        assert_eq!(d[0].2.as_deref(), Some(&b"COMPLETED"[..]));
    }

    /// When prior data already flushed, a boundary item still delivers - as an
    /// empty batch carrying the completion boundary (the sink can then write a
    /// zero-object entry + HEAD CAS for it).
    #[tokio::test]
    async fn boundary_item_delivers_empty_batch_when_data_already_flushed() {
        let (coord, sink) = boundary_coord(1); // each row flushes immediately
        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let cancel = tokio_util::sync::CancellationToken::new();
        let (_p, pause_rx) = tokio::sync::watch::channel(PauseState::default());

        tx.send(standalone_row(1)).await.unwrap();
        tx.send(snapshot_completion_boundary()).await.unwrap();
        drop(tx);
        coord.run(rx, cancel, pause_rx).await.unwrap();

        let d = sink.deliveries();
        assert_eq!(d.len(), 2, "row batch, then the boundary's empty batch");
        assert_eq!(d[0].0, 1, "first batch carried the row");
        assert_eq!(
            d[1].0, 0,
            "completion boundary delivered as an empty batch"
        );
        assert_eq!(d[1].1, b"snap-done");
        assert_eq!(d[1].2.as_deref(), Some(&b"COMPLETED"[..]));
    }

    /// A row-less boundary (the PostgreSQL idle checkpoint, a snapshot
    /// completion) is saved as the sink's checkpoint, so the source's WAL
    /// feedback can move past it.
    #[tokio::test]
    async fn a_row_less_boundary_is_saved_as_the_checkpoint() {
        use checkpoints::CheckpointStore as _;
        let (coord, _sink, store) = boundary_coord_store(1);
        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let cancel = tokio_util::sync::CancellationToken::new();
        let (_p, pause_rx) = tokio::sync::watch::channel(PauseState::default());
        tx.send(standalone_row(1)).await.unwrap();
        tx.send(snapshot_completion_boundary()).await.unwrap();
        drop(tx);
        coord.run(rx, cancel, pause_rx).await.unwrap();
        let saved = store.get_raw("src::sink::ctx").await.unwrap().unwrap();
        assert!(
            saved.windows(9).any(|w| w == b"snap-done"),
            "saved: {:?}",
            String::from_utf8_lossy(&saved)
        );
    }

    /// A row-less boundary after buffered rows: the saved checkpoint is the
    /// boundary's, not the last row's.
    #[tokio::test]
    async fn a_boundary_after_buffered_rows_is_the_saved_checkpoint() {
        use checkpoints::CheckpointStore as _;
        let (coord, _sink, store) = boundary_coord_store(100);
        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let cancel = tokio_util::sync::CancellationToken::new();
        let (_p, pause_rx) = tokio::sync::watch::channel(PauseState::default());
        tx.send(standalone_row(1)).await.unwrap();
        tx.send(snapshot_completion_boundary()).await.unwrap();
        drop(tx);
        coord.run(rx, cancel, pause_rx).await.unwrap();
        let saved = store.get_raw("src::sink::ctx").await.unwrap().unwrap();
        assert!(
            saved.windows(9).any(|w| w == b"snap-done"),
            "saved: {:?}",
            String::from_utf8_lossy(&saved)
        );
    }

    /// A checkpoint store whose writes always fail, to model a crash between sink
    /// acknowledgement and checkpoint persistence.
    struct FailingPutStore;
    #[async_trait::async_trait]
    impl checkpoints::CheckpointStore for FailingPutStore {
        async fn get_raw(
            &self,
            _key: &str,
        ) -> checkpoints::CheckpointResult<Option<Vec<u8>>> {
            Ok(None)
        }
        async fn put_raw(
            &self,
            _key: &str,
            _bytes: &[u8],
        ) -> checkpoints::CheckpointResult<()> {
            Err(checkpoints::CheckpointError::Data(
                "simulated persist failure".to_string(),
            ))
        }
        async fn delete(
            &self,
            _key: &str,
        ) -> checkpoints::CheckpointResult<bool> {
            Ok(false)
        }
        async fn list(&self) -> checkpoints::CheckpointResult<Vec<String>> {
            Ok(vec![])
        }
    }

    /// Mandatory (at-least-once): if the sink acknowledges a batch but persisting the
    /// checkpoint then fails (a crash before the write lands), the coordinator surfaces
    /// the error and does NOT report success - so on restart the batch is replayed
    /// (a duplicate, never a loss). The checkpoint never advances past what was persisted.
    #[tokio::test]
    async fn checkpoint_persist_failure_after_ack_does_not_advance() {
        let sink = MockSink::new("kafka", true);
        let sinks: Vec<ArcDynSink> = vec![Arc::clone(&sink) as ArcDynSink];
        // The sink acks, but the checkpoint write fails.
        let cp_fn = build_commit_fn(
            Arc::new(FailingPutStore),
            "mysql::sink::kafka".to_string(),
        );
        let processors: Arc<[deltaforge_core::ArcDynProcessor]> =
            Arc::from(vec![]);
        let batch_processor =
            build_batch_processor(processors, "test".to_string());
        let coord = Coordinator::builder("persist-fail")
            .sinks(sinks)
            .batch_config(Some(BatchConfig {
                max_events: Some(10),
                max_bytes: None,
                max_ms: Some(50),
                respect_source_tx: None,
                max_inflight: Some(1),
                ..BatchConfig::default()
            }))
            .commit_fn("kafka", cp_fn)
            .process_fn(batch_processor)
            .build();

        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let cancel = tokio_util::sync::CancellationToken::new();
        let (_pause_tx, pause_rx) =
            tokio::sync::watch::channel(PauseState::default());

        let source = deltaforge_core::SourceInfo {
            version: "test".into(),
            connector: "mysql".into(),
            name: "test".into(),
            db: "db".into(),
            schema: None,
            table: "t".into(),
            ts_ms: 0,
            snapshot: None,
            position: deltaforge_core::SourcePosition::default(),
        };
        let mut event = Event::new_row(
            deltaforge_core::EventId::mysql_row_server(1, "t", 1, 0),
            source,
            deltaforge_core::Op::Create,
            None,
            Some(deltaforge_core::canonical::fixture::row(
                serde_json::json!({"id": 1}),
            )),
            deltaforge_core::TypeMapping::V2,
            0,
            0,
        );
        event.set_checkpoint(CheckpointMeta::from_vec(b"{\"pos\":9}".to_vec()));
        event.tx_end = true;
        tx.send(SourceItem::event(event)).await.unwrap();
        drop(tx);

        let result = coord.run(rx, cancel, pause_rx).await;
        assert!(
            result.is_err(),
            "a checkpoint persist failure after ack must surface as an error so the \
             batch replays on restart (never a silent loss)"
        );
        // The sink DID acknowledge the batch (the ack happened before persistence).
        assert_eq!(
            sink.delivery_count(),
            1,
            "the sink acknowledged the batch before the persist failure"
        );
    }
}

/// Checkpoint barriers through the delivery task (design section 5).
#[cfg(test)]
mod barrier_tests {
    use super::*;
    use checkpoints::{CheckpointStore, MemCheckpointStore};
    use deltaforge_core::SinkResult;
    use deltaforge_core::{
        Barrier, BarrierKind, CheckpointStart, GenerationStart,
        SinkBatchContext, SourceBoundary,
    };

    /// Logs what reaches it; refuses barriers when told to.
    struct LogSink {
        id: String,
        required: bool,
        refuse: bool,
        log: Arc<std::sync::Mutex<Vec<String>>>,
    }

    #[async_trait::async_trait]
    impl deltaforge_core::Sink for LogSink {
        fn id(&self) -> &str {
            &self.id
        }
        fn required(&self) -> bool {
            self.required
        }
        async fn send(&self, _e: &Event) -> SinkResult<()> {
            Ok(())
        }
        async fn send_batch_with_context(
            &self,
            events: &[Event],
            _ctx: &SinkBatchContext,
        ) -> SinkResult<deltaforge_core::BatchResult> {
            self.log.lock().unwrap().push(format!(
                "{}:batch:{}",
                self.id,
                events.len()
            ));
            // A "lossy" sink fails every batch (its barriers still answer).
            if self.id.starts_with("lossy") {
                return Err(SinkError::Fatal {
                    details: "lost".into(),
                });
            }
            Ok(deltaforge_core::BatchResult::ok())
        }
        async fn barrier(
            &self,
            kind: &BarrierKind,
            _ctx: &SinkBatchContext,
        ) -> SinkResult<()> {
            let k = match kind {
                BarrierKind::Terminal => "terminal",
                BarrierKind::GenerationStart(_) => "start",
            };
            self.log
                .lock()
                .unwrap()
                .push(format!("{}:barrier:{k}", self.id));
            if self.refuse {
                Err(SinkError::Fatal {
                    details: "refused".into(),
                })
            } else {
                Ok(())
            }
        }
    }

    /// A source whose start check is: empty or anything but "bad" moves to
    /// "start"; "start" is already there; "bad" is refused.
    struct StartSource;

    #[async_trait::async_trait]
    impl deltaforge_core::Source for StartSource {
        async fn run_queue(
            &self,
            _tx: deltaforge_core::SourceTx,
            _chkpt: Arc<dyn CheckpointStore>,
        ) -> deltaforge_core::SourceHandle {
            unreachable!("not run")
        }
        fn compare_checkpoints(
            &self,
            _a: &[u8],
            _b: &[u8],
        ) -> deltaforge_core::CheckpointOrder {
            deltaforge_core::CheckpointOrder::Incomparable
        }
        fn checkpoint_generation_start(
            &self,
            prev: Option<&[u8]>,
            _start: &GenerationStart,
        ) -> CheckpointStart {
            match prev {
                Some(b"bad") => CheckpointStart::Refuse,
                Some(b"start") => CheckpointStart::Already,
                _ => CheckpointStart::Move(CheckpointMeta::from_vec(
                    b"start".to_vec(),
                )),
            }
        }
    }

    fn row(i: i64, boundary: Option<&[u8]>) -> Event {
        let source = deltaforge_core::SourceInfo {
            version: "t".into(),
            connector: "mysql".into(),
            name: "t".into(),
            db: "db".into(),
            schema: None,
            table: "t".into(),
            ts_ms: 0,
            snapshot: None,
            position: deltaforge_core::SourcePosition::default(),
        };
        let mut ev = Event::new_row(
            deltaforge_core::EventId::mysql_row_server(1, "t", 1, i as u32),
            source,
            deltaforge_core::Op::Create,
            None,
            Some(deltaforge_core::canonical::fixture::row(
                serde_json::json!({ "id": i }),
            )),
            deltaforge_core::TypeMapping::V2,
            0,
            0,
        );
        ev.transaction = None;
        if let Some(cp) = boundary {
            ev.set_boundary(SourceBoundary {
                checkpoint: CheckpointMeta::from_vec(cp.to_vec()),
                durable_watermark: Some(Arc::from(cp.to_vec())),
            });
        }
        ev
    }

    fn barrier(kind: BarrierKind, cp: &[u8]) -> SourceItem {
        SourceItem::Barrier {
            barrier: Barrier {
                kind,
                boundary: SourceBoundary {
                    checkpoint: CheckpointMeta::from_vec(cp.to_vec()),
                    durable_watermark: Some(Arc::from(cp.to_vec())),
                },
            },
        }
    }

    fn start_kind() -> BarrierKind {
        BarrierKind::GenerationStart(GenerationStart {
            snapshot_chain: "c".into(),
            generation: 4,
            legacy_through: None,
        })
    }

    struct Run {
        result: Result<()>,
        log: Vec<String>,
        store: Arc<dyn CheckpointStore>,
    }

    /// Run `items` through a coordinator over `sinks` (id, required,
    /// refuses barriers), the store pre-seeded with `seed`.
    async fn run(
        respect_source_tx: bool,
        sinks: &[(&str, bool, bool)],
        seed: &[(&str, &[u8])],
        items: Vec<SourceItem>,
    ) -> Run {
        let store: Arc<dyn CheckpointStore> =
            Arc::new(MemCheckpointStore::new().unwrap());
        run_on(store, respect_source_tx, sinks, seed, items).await
    }

    async fn run_on(
        store: Arc<dyn CheckpointStore>,
        respect_source_tx: bool,
        sinks: &[(&str, bool, bool)],
        seed: &[(&str, &[u8])],
        items: Vec<SourceItem>,
    ) -> Run {
        for (k, v) in seed {
            store.put_raw(k, v).await.unwrap();
        }
        let log = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut builder = Coordinator::builder("barrier")
            .sinks(
                sinks
                    .iter()
                    .map(|(id, required, refuse)| {
                        Arc::new(LogSink {
                            id: id.to_string(),
                            required: *required,
                            refuse: *refuse,
                            log: Arc::clone(&log),
                        }) as ArcDynSink
                    })
                    .collect(),
            )
            .batch_config(Some(BatchConfig {
                max_events: Some(100),
                max_ms: Some(60_000),
                respect_source_tx: Some(respect_source_tx),
                max_inflight: Some(1),
                ..BatchConfig::default()
            }))
            .process_fn(build_batch_processor(
                Arc::from(Vec::<deltaforge_core::ArcDynProcessor>::new()),
                "test".to_string(),
            ));
        for (id, _, _) in sinks {
            let key = format!("src::sink::{id}");
            builder = builder
                .commit_fn(*id, build_commit_fn(store.clone(), key.clone()))
                .barrier_fn(
                    *id,
                    build_barrier_fn(store.clone(), key, Arc::new(StartSource)),
                );
        }
        let coord = builder.build();
        let (tx, rx) = tokio::sync::mpsc::channel(64);
        for item in items {
            tx.send(item).await.unwrap();
        }
        drop(tx);
        let (_p, pause_rx) = tokio::sync::watch::channel(PauseState::default());
        let result = coord
            .run(rx, tokio_util::sync::CancellationToken::new(), pause_rx)
            .await;
        let log = log.lock().unwrap().clone();
        Run { result, log, store }
    }

    async fn key(
        store: &Arc<dyn CheckpointStore>,
        id: &str,
    ) -> Option<Vec<u8>> {
        store.get_raw(&format!("src::sink::{id}")).await.unwrap()
    }

    /// A terminal barrier reaches every sink after the batch before it (in
    /// both accumulation paths) and commits its checkpoint after the batch's.
    #[tokio::test]
    async fn a_terminal_barrier_follows_every_earlier_batch() {
        for aligned in [true, false] {
            let r = run(
                aligned,
                &[("a", true, false), ("b", true, false)],
                &[],
                vec![
                    SourceItem::event(row(1, None)),
                    SourceItem::event(row(2, Some(b"rows"))),
                    barrier(BarrierKind::Terminal, b"terminal"),
                ],
            )
            .await;
            r.result.unwrap();
            for id in ["a", "b"] {
                let mine: Vec<&String> =
                    r.log.iter().filter(|l| l.starts_with(id)).collect();
                assert_eq!(
                    mine,
                    [
                        &format!("{id}:batch:2"),
                        &format!("{id}:barrier:terminal")
                    ],
                    "aligned={aligned}"
                );
                assert_eq!(
                    key(&r.store, id).await.as_deref(),
                    Some(&b"terminal"[..])
                );
            }
        }
    }

    /// A terminal barrier follows the commit policy: a refusing optional sink
    /// does not hold it (its checkpoint stays); a refusing required sink fails
    /// it and nothing is committed.
    #[tokio::test]
    async fn a_terminal_barrier_follows_the_commit_policy() {
        let r = run(
            true,
            &[("req", true, false), ("opt", false, true)],
            &[("src::sink::opt", b"old")],
            vec![barrier(BarrierKind::Terminal, b"terminal")],
        )
        .await;
        r.result.unwrap();
        assert_eq!(
            key(&r.store, "req").await.as_deref(),
            Some(&b"terminal"[..])
        );
        assert_eq!(key(&r.store, "opt").await.as_deref(), Some(&b"old"[..]));

        let r = run(
            true,
            &[("req", true, true), ("opt", false, false)],
            &[],
            vec![barrier(BarrierKind::Terminal, b"terminal")],
        )
        .await;
        assert!(r.result.is_err());
        assert_eq!(key(&r.store, "req").await, None);
        assert_eq!(key(&r.store, "opt").await, None);
    }

    /// A sink that missed a batch of the generation never acknowledges its
    /// terminal barrier, whatever its own barrier answers (design section
    /// 5.1): under `Required` the required sink completes, and the optional
    /// one keeps its start position. A later generation start clears it.
    #[tokio::test]
    async fn a_sink_with_a_missed_batch_never_acknowledges_the_terminal() {
        let r = run(
            true,
            &[("req", true, false), ("lossy", false, false)],
            &[],
            vec![
                barrier(start_kind(), b"start-barrier"),
                SourceItem::event(row(1, Some(b"rows"))),
                barrier(BarrierKind::Terminal, b"terminal"),
                barrier(start_kind(), b"start-barrier"),
                barrier(BarrierKind::Terminal, b"terminal"),
            ],
        )
        .await;
        r.result.unwrap();
        assert_eq!(
            key(&r.store, "req").await.as_deref(),
            Some(&b"terminal"[..])
        );
        // The first terminal was refused to it; after the next start (no
        // batch missed since) the second terminal is its own.
        assert_eq!(
            key(&r.store, "lossy").await.as_deref(),
            Some(&b"terminal"[..])
        );
        let r = run(
            true,
            &[("req", true, false), ("lossy", false, false)],
            &[],
            vec![
                barrier(start_kind(), b"start-barrier"),
                SourceItem::event(row(1, Some(b"rows"))),
                barrier(BarrierKind::Terminal, b"terminal"),
            ],
        )
        .await;
        r.result.unwrap();
        assert_eq!(
            key(&r.store, "lossy").await.as_deref(),
            Some(&b"start"[..]),
            "the start position, never the terminal"
        );
    }

    /// A generation start needs every sink, optional ones included, and moves
    /// each stored checkpoint by the source's local check.
    #[tokio::test]
    async fn a_generation_start_needs_every_sink_and_the_source_check() {
        let r = run(
            true,
            &[("a", true, false), ("b", false, false)],
            &[("src::sink::b", b"cdc")],
            vec![barrier(start_kind(), b"")],
        )
        .await;
        r.result.unwrap();
        assert_eq!(key(&r.store, "a").await.as_deref(), Some(&b"start"[..]));
        assert_eq!(key(&r.store, "b").await.as_deref(), Some(&b"start"[..]));

        // An optional sink refusing still fails a start.
        let r = run(
            true,
            &[("a", true, false), ("b", false, true)],
            &[],
            vec![barrier(start_kind(), b"")],
        )
        .await;
        assert!(r.result.is_err());
        assert_eq!(key(&r.store, "a").await, None);

        // A checkpoint the source refuses fails the start.
        let r = run(
            true,
            &[("a", true, false)],
            &[("src::sink::a", b"bad")],
            vec![barrier(start_kind(), b"")],
        )
        .await;
        assert!(r.result.is_err());
        assert_eq!(key(&r.store, "a").await.as_deref(), Some(&b"bad"[..]));
    }

    /// A barrier whose checkpoint write fails is not acknowledged: the run
    /// fails.
    #[tokio::test]
    async fn a_failed_barrier_write_never_acknowledges() {
        use storage::adapters::test_util::FaultBackend;
        let fault = Arc::new(FaultBackend::new());
        fault
            .fail_kv_put
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let store: Arc<dyn CheckpointStore> = Arc::new(
            storage::adapters::BackendCheckpointStore::new(fault.clone()),
        );
        for kind in [BarrierKind::Terminal, start_kind()] {
            let r = run_on(
                store.clone(),
                true,
                &[("a", true, false)],
                &[],
                vec![barrier(kind, b"terminal")],
            )
            .await;
            assert!(r.result.is_err());
        }
    }

    /// A barrier inside an open source transaction is a protocol error.
    #[tokio::test]
    async fn a_barrier_inside_a_transaction_is_refused() {
        let mut ev = row(1, None);
        ev.transaction = Some(deltaforge_core::Transaction {
            id: "t1".into(),
            total_order: None,
            data_collection_order: None,
            split: false,
        });
        let r = run(
            true,
            &[("a", true, false)],
            &[],
            vec![
                SourceItem::TxBegin { tx_id: "t1".into() },
                SourceItem::event(ev),
                barrier(BarrierKind::Terminal, b"terminal"),
            ],
        )
        .await;
        assert!(r.result.is_err());
        assert_eq!(key(&r.store, "a").await, None);
    }
}

/// The generation driver end to end with the delivery task (design sections
/// 4 to 6): start barrier, terminal barrier under each commit policy,
/// completion, a CDC-only restart, and policy drift before and after
/// completion.
#[cfg(test)]
mod generation_flow_tests {
    use super::*;
    use checkpoints::{CheckpointStore, MemCheckpointStore};
    use deltaforge_config::{CommitPolicy, SnapshotMode};
    use deltaforge_core::{
        Barrier, BarrierKind, CheckpointStart, GenerationStart,
        SinkBatchContext, SinkResult, SourceBoundary,
    };
    use sources::snapshot_driver::{
        Allocation, StartInput, StartOutcome, await_adoption, decide_start,
    };
    use sources::snapshot_generation::PersistedLineage;
    use sources::snapshot_position::EngineOrder;
    use sources::snapshot_queue::{
        EngineAnchor, PlanDigest, PolicySnapshot, QueueStore, State, Stored,
    };

    /// A test engine: anchors are numbers; a stream position is
    /// `{"p": n, "mark": [chain, generation]?}`.
    struct Te;

    fn p(raw: &[u8]) -> Option<u64> {
        serde_json::from_slice::<serde_json::Value>(raw).ok()?["p"].as_u64()
    }

    impl EngineOrder for Te {
        type Anchor = u64;
        fn stream_order(
            &self,
            a: &[u8],
            b: &[u8],
        ) -> deltaforge_core::CheckpointOrder {
            use deltaforge_core::CheckpointOrder::*;
            match (p(a), p(b)) {
                (Some(a), Some(b)) => match a.cmp(&b) {
                    std::cmp::Ordering::Less => Before,
                    std::cmp::Ordering::Equal => Equal,
                    std::cmp::Ordering::Greater => After,
                },
                _ => Incomparable,
            }
        }
        fn anchor_vs_stream(
            &self,
            anchor: &u64,
            s: &[u8],
        ) -> deltaforge_core::CheckpointOrder {
            self.stream_order(
                &serde_json::to_vec(&serde_json::json!({ "p": anchor }))
                    .unwrap(),
                s,
            )
        }
        fn completion_mark(&self, s: &[u8]) -> Option<(Option<String>, u64)> {
            let v: serde_json::Value = serde_json::from_slice(s).ok()?;
            let m = v.get("mark")?;
            Some((m[0].as_str().map(str::to_string), m[1].as_u64()?))
        }
        fn anchor_stream(&self, a: &u64) -> Vec<u8> {
            serde_json::to_vec(&serde_json::json!({ "p": a })).unwrap()
        }
        fn stream_engine_anchor(&self, s: &[u8]) -> Option<EngineAnchor> {
            p(s).map(|n| EngineAnchor::Postgres {
                lsn: n.to_string(),
                timeline: None,
                chain: None,
                transition: None,
            })
        }
    }

    struct TeSource;

    #[async_trait::async_trait]
    impl deltaforge_core::Source for TeSource {
        async fn run_queue(
            &self,
            _tx: deltaforge_core::SourceTx,
            _chkpt: Arc<dyn CheckpointStore>,
        ) -> deltaforge_core::SourceHandle {
            unreachable!("not run")
        }
        fn compare_checkpoints(
            &self,
            a: &[u8],
            b: &[u8],
        ) -> deltaforge_core::CheckpointOrder {
            sources::snapshot_position::order(&Te, a, b)
        }
        fn checkpoint_generation_start(
            &self,
            prev: Option<&[u8]>,
            start: &GenerationStart,
        ) -> CheckpointStart {
            sources::snapshot_position::checkpoint_start(&Te, prev, None, start)
        }
    }

    /// Refuses terminal barriers when told to; acknowledges the rest.
    struct Sk {
        id: String,
        required: bool,
        refuse_terminal: bool,
    }

    #[async_trait::async_trait]
    impl deltaforge_core::Sink for Sk {
        fn id(&self) -> &str {
            &self.id
        }
        fn required(&self) -> bool {
            self.required
        }
        async fn send(&self, _e: &Event) -> SinkResult<()> {
            Ok(())
        }
        async fn barrier(
            &self,
            kind: &BarrierKind,
            _ctx: &SinkBatchContext,
        ) -> SinkResult<()> {
            if self.refuse_terminal && *kind == BarrierKind::Terminal {
                Err(SinkError::Fatal {
                    details: "down".into(),
                })
            } else {
                Ok(())
            }
        }
    }

    const SRC: &str = "src";

    struct World {
        store: QueueStore,
        checkpoints: Arc<dyn CheckpointStore>,
    }

    fn world() -> World {
        let backend: storage::ArcStorageBackend =
            Arc::new(storage::MemoryStorageBackend::new());
        World {
            store: QueueStore::new(backend, SRC),
            checkpoints: Arc::new(MemCheckpointStore::new().unwrap()),
        }
    }

    fn sinks(spec: &[(&str, bool, bool)]) -> Vec<ArcDynSink> {
        spec.iter()
            .map(|(id, required, refuse)| {
                Arc::new(Sk {
                    id: id.to_string(),
                    required: *required,
                    refuse_terminal: *refuse,
                }) as ArcDynSink
            })
            .collect()
    }

    /// The configured cohort, through the runner's plumbing.
    fn policy(commit: &CommitPolicy, sinks: &[ArcDynSink]) -> PolicySnapshot {
        PolicySnapshot::from(&crate::pipeline_manager::snapshot_cohort(
            Some(commit),
            sinks,
        ))
    }

    fn anchor_of(a: &EngineAnchor) -> Option<u64> {
        match a {
            EngineAnchor::Postgres { lsn, .. } => lsn.parse().ok(),
            _ => None,
        }
    }

    fn input<'a>(
        w: &'a World,
        policy: PolicySnapshot,
        mode: SnapshotMode,
    ) -> StartInput<'a, Te> {
        StartInput {
            store: &w.store,
            engine: &Te,
            checkpoints: w.checkpoints.as_ref(),
            source_id: SRC,
            lineage: PersistedLineage::Postgres {
                system_identifier: 1,
            },
            config_fingerprint: "fp",
            policy,
            mode,
            anchor_of: &anchor_of,
            legacy: None,
        }
    }

    /// Deliver `items` through a coordinator over `sinks` with `commit`.
    async fn deliver(
        w: &World,
        commit: &CommitPolicy,
        sinks: &[ArcDynSink],
        items: Vec<SourceItem>,
    ) -> Result<()> {
        let mut builder = Coordinator::builder("flow")
            .sinks(sinks.to_vec())
            .commit_policy(Some(commit.clone()))
            .batch_config(Some(BatchConfig {
                max_events: Some(100),
                max_ms: Some(60_000),
                respect_source_tx: Some(true),
                max_inflight: Some(1),
                ..BatchConfig::default()
            }))
            .process_fn(build_batch_processor(
                Arc::from(Vec::<deltaforge_core::ArcDynProcessor>::new()),
                "flow".to_string(),
            ));
        for s in sinks {
            let key = sources::snapshot_driver::sink_key(SRC, s.id());
            builder = builder
                .commit_fn(
                    s.id(),
                    build_commit_fn(w.checkpoints.clone(), key.clone()),
                )
                .barrier_fn(
                    s.id(),
                    build_barrier_fn(
                        w.checkpoints.clone(),
                        key,
                        Arc::new(TeSource),
                    ),
                );
        }
        let coord = builder.build();
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        for i in items {
            tx.send(i).await.unwrap();
        }
        drop(tx);
        let (_p, pause) = tokio::sync::watch::channel(PauseState::default());
        coord
            .run(rx, tokio_util::sync::CancellationToken::new(), pause)
            .await
    }

    fn barrier(kind: BarrierKind, cp: Vec<u8>) -> SourceItem {
        SourceItem::Barrier {
            barrier: Barrier {
                kind,
                boundary: SourceBoundary {
                    checkpoint: CheckpointMeta::from_vec(cp.clone()),
                    durable_watermark: Some(Arc::from(cp)),
                },
            },
        }
    }

    async fn current(
        w: &World,
    ) -> (u64, sources::snapshot_queue::GenerationControl) {
        match w.store.read().await.unwrap().unwrap() {
            Stored::Current { version, control } => (version, *control),
            _ => panic!("not current"),
        }
    }

    /// One generation to `rows_produced` with its terminal barrier delivered
    /// under `commit`: allocate, seal and anchor at 100, start barrier and
    /// adoption, rows produced, terminal barrier.
    async fn produce(
        w: &World,
        commit: &CommitPolicy,
        sinks: &[ArcDynSink],
    ) -> u64 {
        let cohort = policy(commit, sinks);
        let StartOutcome::Snapshot { control, .. } =
            decide_start(&input(w, cohort.clone(), SnapshotMode::Initial))
                .await
                .unwrap()
        else {
            panic!("a snapshot");
        };
        let g = control.generation;
        let (v, c) = current(w).await;
        let (v, c) = w
            .store
            .seal_and_run(
                v,
                &c,
                PlanDigest::default().seal(),
                EngineAnchor::Postgres {
                    lsn: "100".into(),
                    timeline: None,
                    chain: None,
                    transition: None,
                },
                "run",
                0,
            )
            .await
            .unwrap();
        deliver(
            w,
            commit,
            sinks,
            vec![barrier(
                BarrierKind::GenerationStart(GenerationStart {
                    snapshot_chain: c.snapshot_chain.clone(),
                    generation: g,
                    legacy_through: None,
                }),
                Vec::new(),
            )],
        )
        .await
        .unwrap();
        let _ = v;
        let (v, c) = await_adoption(
            &input(w, cohort, SnapshotMode::Initial),
            &tokio_util::sync::CancellationToken::new(),
        )
        .await
        .unwrap();
        let (_, c) = w.store.rows_produced(v, &c, "run").await.unwrap();
        let terminal = serde_json::to_vec(
            &serde_json::json!({ "p": 100, "mark": [c.snapshot_chain, g] }),
        )
        .unwrap();
        deliver(
            w,
            commit,
            sinks,
            vec![barrier(BarrierKind::Terminal, terminal)],
        )
        .await
        .unwrap();
        g
    }

    #[tokio::test]
    async fn a_generation_completes_under_each_policy_and_restarts_cdc_only() {
        for (commit, spec, lagging) in [
            (
                CommitPolicy::All,
                vec![("a", true, false), ("b", true, false)],
                vec![],
            ),
            (
                CommitPolicy::Required,
                vec![("a", true, false), ("b", false, true)],
                vec!["b"],
            ),
            (
                CommitPolicy::Quorum { quorum: 2 },
                vec![
                    ("a", false, false),
                    ("b", false, false),
                    ("c", false, true),
                ],
                vec!["c"],
            ),
        ] {
            let w = world();
            let s = sinks(&spec);
            let g = produce(&w, &commit, &s).await;
            let cohort = policy(&commit, &s);
            // The terminal was acknowledged under the policy: completed.
            let StartOutcome::Stream {
                lagging: l,
                completed_now: Some(done),
            } = decide_start(&input(&w, cohort.clone(), SnapshotMode::Initial))
                .await
                .unwrap()
            else {
                panic!("{commit:?}: not completed");
            };
            assert_eq!(done.state, State::Completed, "{commit:?}");
            assert_eq!(done.generation, g);
            assert_eq!(l, lagging, "{commit:?}");
            // A restart is CDC only, with no new generation.
            assert!(matches!(
                decide_start(&input(&w, cohort, SnapshotMode::Initial))
                    .await
                    .unwrap(),
                StartOutcome::Stream {
                    completed_now: None,
                    ..
                }
            ));
            assert_eq!(current(&w).await.1.generation, g, "{commit:?}");
        }
    }

    #[tokio::test]
    async fn policy_drift_replaces_before_completion_and_changes_nothing_after()
    {
        let commit = CommitPolicy::Required;
        let s = sinks(&[("a", true, false)]);
        let more = sinks(&[("a", true, false), ("d", true, false)]);

        // Before completion: the cohort changed, the generation is replaced.
        let w = world();
        let g = produce(&w, &commit, &s).await;
        let out = decide_start(&input(
            &w,
            policy(&commit, &more),
            SnapshotMode::Initial,
        ))
        .await
        .unwrap();
        assert!(matches!(
            out,
            StartOutcome::Snapshot {
                why: Allocation::PolicyChanged,
                ..
            }
        ));
        assert_eq!(current(&w).await.1.generation, g + 1);

        // After completion: the recorded cohort and completion stand; the
        // new sink is behind it.
        let w = world();
        let g = produce(&w, &commit, &s).await;
        decide_start(&input(&w, policy(&commit, &s), SnapshotMode::Initial))
            .await
            .unwrap();
        let before = current(&w).await.1;
        assert_eq!(before.state, State::Completed);
        let out = decide_start(&input(
            &w,
            policy(&commit, &more),
            SnapshotMode::Initial,
        ))
        .await
        .unwrap();
        let StartOutcome::Stream { lagging, .. } = out else {
            panic!("not stream");
        };
        assert_eq!(lagging, vec!["d".to_string()]);
        let after = current(&w).await.1;
        assert_eq!(after, before, "the completed record is not reinterpreted");
        assert_eq!(after.generation, g);
    }

    /// The runner hands the source its cohort; the digest is deterministic and
    /// independent of the configured order.
    #[test]
    fn the_cohort_reaches_the_source_with_a_deterministic_digest() {
        for (commit, expect) in [
            (CommitPolicy::All, deltaforge_core::CohortPolicy::All),
            (
                CommitPolicy::Required,
                deltaforge_core::CohortPolicy::Required,
            ),
            (
                CommitPolicy::Quorum { quorum: 2 },
                deltaforge_core::CohortPolicy::Quorum(2),
            ),
        ] {
            let ab = sinks(&[("a", true, false), ("b", false, false)]);
            let ba = sinks(&[("b", false, false), ("a", true, false)]);
            let c1 =
                crate::pipeline_manager::snapshot_cohort(Some(&commit), &ab);
            assert_eq!(c1.policy, expect);
            assert_eq!(
                c1.sinks
                    .iter()
                    .map(|s| (s.id.as_str(), s.required))
                    .collect::<Vec<_>>(),
                [("a", true), ("b", false)]
            );
            assert_eq!(
                policy(&commit, &ab).digest,
                policy(&commit, &ba).digest
            );
        }
        // An unset policy is Required, as the delivery task applies it.
        let s = sinks(&[("a", true, false)]);
        assert_eq!(
            crate::pipeline_manager::snapshot_cohort(None, &s).policy,
            deltaforge_core::CohortPolicy::Required
        );
        // Different policies, different digests.
        assert_ne!(
            policy(&CommitPolicy::All, &s).digest,
            policy(&CommitPolicy::Required, &s).digest
        );
    }
}

/// Unix microseconds (the proof trace's measurement records).
fn trace_unix_us() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_micros())
}

#[cfg(test)]
mod sensing_tests {
    use super::*;
    use deltaforge_core::canonical::Document;

    fn doc_event(id: u32) -> Event {
        let source = deltaforge_core::SourceInfo {
            version: "test".into(),
            connector: "mysql".into(),
            name: "test".into(),
            db: "db".into(),
            schema: None,
            table: "t".into(),
            ts_ms: 0,
            snapshot: None,
            position: deltaforge_core::SourcePosition::default(),
        };
        let mut after = deltaforge_core::canonical::fixture::row(
            serde_json::json!({ "id": id }),
        );
        after
            .set_extension(
                "meta",
                Document::new(serde_json::json!({ "n": id })),
            )
            .unwrap();
        Event::new_row(
            deltaforge_core::EventId::mysql_row_server(1, "t", 1, id),
            source,
            deltaforge_core::Op::Create,
            None,
            Some(after),
            deltaforge_core::TypeMapping::V2,
            0,
            10,
        )
    }

    fn promoting(
        mode: deltaforge_config::PromotionMode,
    ) -> Arc<SchemaSensorState> {
        promoting_with(mode, None)
    }

    fn promoting_with(
        mode: deltaforge_config::PromotionMode,
        delivered: Option<DeliveredVersion>,
    ) -> Arc<SchemaSensorState> {
        let mut config = SchemaSensingConfig {
            enabled: true,
            ..Default::default()
        };
        config.promotion.mode = mode;
        config.promotion.stable_events = 3;
        config.promotion.stable_secs = 0;
        let store = crate::promoted_store::PromotedStore::new(
            Arc::new(storage::MemoryStorageBackend::new()),
            "p",
        );
        let mut s = SchemaSensorState::new(config)
            .with_promoted_store(store.clone())
            .with_promoted_cache(Arc::new(
                crate::promoted_store::PromotedCache::new(store),
            ));
        s.auto_every = Duration::ZERO;
        if let Some(d) = delivered {
            s = s.with_delivered_version(d);
        }
        Arc::new(s)
    }

    /// After a restart from a slower sink's checkpoint, a promotion starts
    /// at the sinks' bound: the events sent again keep their version. A
    /// caught-up pipeline starts after what it sensed.
    #[tokio::test]
    async fn a_promotion_starts_past_what_the_sinks_acknowledged() {
        use crate::promoted_store::PromotedBy::Operator;
        let s = promoting_with(
            deltaforge_config::PromotionMode::Operator,
            Some(Arc::new(|| Box::pin(async { Ok(Some(500)) }))),
        );
        let key = format!("{}:meta", doc_event(0).source.full_table_name());
        s.observe_and_enrich(&mut [versioned(1, 300)]);
        let v = s.promote(&key, None, Operator).await.unwrap().unwrap();
        assert_eq!(v.from_version, 500);
        s.observe_and_enrich(&mut [versioned(2, 800)]);
        let given: schema_sensing::DocSchema =
            serde_json::from_value(serde_json::json!({"type": "json"}))
                .unwrap();
        let v = s
            .promote(&key, Some(given), Operator)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(v.from_version, 801);
    }

    /// A new candidate, a changed one and a promotion each make a change
    /// record (the promotion diffs against the previous version), stored
    /// once flushed; the same shape again makes none.
    #[tokio::test]
    async fn sensing_and_promotion_make_change_records() {
        use crate::promoted_store::PromotedBy::Operator;
        use crate::sensing_changes::ChangeKind;
        let backend: storage::ArcStorageBackend =
            Arc::new(storage::MemoryStorageBackend::new());
        let cfg = deltaforge_config::ChangesConfig {
            min_interval_secs: 0,
            ..Default::default()
        };
        let tracker = Arc::new(crate::sensing_changes::ChangeTracker::new(
            "p", &cfg, backend, None,
        ));
        let s = Arc::into_inner(promoting(
            deltaforge_config::PromotionMode::Operator,
        ))
        .unwrap()
        .with_changes(Arc::clone(&tracker));
        let s = Arc::new(s);
        let key = format!("{}:meta", doc_event(0).source.full_table_name());
        s.observe_and_enrich(&mut [versioned(1, 10)]);
        s.observe_and_enrich(&mut [versioned(2, 11)]);
        let mut e = versioned(3, 12);
        e.after
            .as_mut()
            .unwrap()
            .set_extension(
                "meta",
                Document::new(serde_json::json!({ "n": 1, "tag": "x" })),
            )
            .unwrap();
        s.observe_and_enrich(&mut [e]);
        s.flush_changes().await;
        s.promote(&key, None, Operator).await.unwrap().unwrap();
        let given: schema_sensing::DocSchema =
            serde_json::from_value(serde_json::json!({"type": "json"}))
                .unwrap();
        s.promote(&key, Some(given), Operator)
            .await
            .unwrap()
            .unwrap();
        let recs = tracker.log().since(0, 100).await.unwrap();
        let kinds: Vec<ChangeKind> = recs.iter().map(|r| r.kind).collect();
        assert_eq!(
            kinds,
            vec![
                ChangeKind::CandidateNew,
                ChangeKind::CandidateChanged,
                ChangeKind::Promoted,
                ChangeKind::Promoted
            ],
            "{recs:?}"
        );
        assert!(recs.iter().all(|r| r.key == key));
        assert_eq!(recs[1].diff.added, vec!["$.tag"]);
        assert_eq!(recs[2].old_fingerprint, None);
        assert_eq!(
            recs[3].old_fingerprint.as_deref(),
            Some(recs[2].new_fingerprint.as_str())
        );
        assert_eq!(recs[3].sequence, Some(2));
    }

    /// Once promotions are closed (the pipeline is deleted), none is
    /// stored.
    #[tokio::test]
    async fn a_closed_pipeline_stores_no_promotion() {
        use crate::promoted_store::PromotedBy::Operator;
        let s = promoting(deltaforge_config::PromotionMode::Operator);
        let key = format!("{}:meta", doc_event(0).source.full_table_name());
        s.observe_and_enrich(&mut [versioned(1, 10)]);
        s.close_promotions().await;
        assert!(s.promote(&key, None, Operator).await.is_err());
        assert!(
            s.promoted_store()
                .unwrap()
                .versions(&key)
                .await
                .unwrap()
                .is_empty()
        );
    }

    /// A promotion reaches the encoders' copy from its start on, and
    /// events sensed before it keep the plain output.
    #[tokio::test]
    async fn a_promotion_reaches_the_encoders_from_its_start() {
        use deltaforge_core::doc_schema::DocumentSchemas;
        let s = promoting(deltaforge_config::PromotionMode::Operator);
        let table = doc_event(0).source.full_table_name();
        s.observe_and_enrich(&mut [versioned(1, 41)]);
        let v = s
            .promote(
                &format!("{table}:meta"),
                None,
                crate::promoted_store::PromotedBy::Operator,
            )
            .await
            .unwrap()
            .unwrap();
        let cache = s.promoted_cache.as_ref().unwrap();
        assert!(cache.for_table(&table, 41).is_empty(), "sensed before");
        let cols = cache.for_table(&table, v.from_version);
        assert_eq!(cols.len(), 1);
        assert_eq!((cols[0].0.as_str(), cols[0].1.sequence), ("meta", 1));
    }

    fn versioned(id: u32, version: u64) -> Event {
        let mut e = doc_event(id);
        e.source.position.commit_version = Some(version);
        e
    }

    /// `auto` promotes a candidate once it did not change for
    /// `stable_events` events, once; `operator` never promotes by itself.
    #[tokio::test]
    async fn the_auto_policy_promotes_a_stable_candidate_once() {
        let s = promoting(deltaforge_config::PromotionMode::Auto);
        let key = format!("{}:meta", doc_event(0).source.full_table_name());
        s.observe_and_enrich(&mut [versioned(1, 10)]);
        assert_eq!(s.auto_promote().await.unwrap(), 0, "not stable yet");
        s.observe_and_enrich(&mut [
            versioned(2, 11),
            versioned(3, 12),
            versioned(4, 13),
        ]);
        assert_eq!(s.auto_promote().await.unwrap(), 1);
        assert_eq!(s.auto_promote().await.unwrap(), 0, "already promoted");
        let v = s.promoted_store().unwrap().versions(&key).await.unwrap();
        assert_eq!(v.len(), 1);
        assert_eq!(
            (v[0].sequence, v[0].from_version, v[0].by),
            (1, 14, crate::promoted_store::PromotedBy::Auto)
        );
        let operator = promoting(deltaforge_config::PromotionMode::Operator);
        let mut events: Vec<Event> =
            (1..6).map(|i| versioned(i, u64::from(i))).collect();
        operator.observe_and_enrich(&mut events);
        assert_eq!(operator.auto_promote().await.unwrap(), 0);
    }

    /// An operator promotes the candidate (or a given schema) from the next
    /// commit version on; without a candidate there is nothing to promote.
    #[tokio::test]
    async fn an_operator_promotes_the_candidate_or_a_given_schema() {
        use crate::promoted_store::PromotedBy::Operator;
        let s = promoting(deltaforge_config::PromotionMode::Operator);
        let key = format!("{}:meta", doc_event(0).source.full_table_name());
        let given: schema_sensing::DocSchema =
            serde_json::from_value(serde_json::json!({"type": "json"}))
                .unwrap();
        // No position yet (a restart): refused, nothing stored.
        assert!(
            s.promote(&key, Some(given.clone()), Operator)
                .await
                .is_err()
        );
        assert!(
            s.promoted_store()
                .unwrap()
                .versions(&key)
                .await
                .unwrap()
                .is_empty()
        );
        s.observe_and_enrich(&mut [versioned(1, 41)]);
        assert!(
            s.promote("db.t:other", None, Operator)
                .await
                .unwrap()
                .is_none(),
            "no candidate"
        );
        let v = s.promote(&key, None, Operator).await.unwrap().unwrap();
        assert_eq!((v.sequence, v.from_version), (1, 42));
        assert!(matches!(
            v.schema.kind,
            schema_sensing::DocKind::Object { .. }
        ));
        let v = s
            .promote(&key, Some(given), Operator)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(v.sequence, 2);
    }

    /// The content of a declared JSON column is sensed (the target of typed
    /// JSON); invalid JSON text is skipped.
    #[test]
    fn a_json_column_content_is_sensed() {
        use deltaforge_core::canonical::{CanonicalRow, DbValue, JsonText};
        let state = SchemaSensorState::new(SchemaSensingConfig {
            enabled: true,
            ..Default::default()
        });
        let mut e = doc_event(1);
        e.after = Some(
            CanonicalRow::new(vec![(
                "attrs".to_string(),
                deltaforge_core::CanonicalValue::Db(DbValue::Json(
                    JsonText::new(r#"{"size": 3, "tags": ["a"]}"#.into())
                        .unwrap(),
                )),
            )])
            .unwrap(),
        );
        state.observe_and_enrich(&mut [e]);
        let key = format!("{}:attrs", doc_event(0).source.full_table_name());
        let schema = state.candidate(&key).expect("sensed");
        assert!(matches!(
            schema.kind,
            schema_sensing::DocKind::Object { .. }
        ));
    }

    /// One sampling decision per event, before any work: past warmup, an
    /// event that is not sampled never reaches the sensor.
    #[test]
    fn an_unsampled_event_does_no_sensing_work() {
        let mut config = SchemaSensingConfig {
            enabled: true,
            ..Default::default()
        };
        config.sampling.warmup_events = 2;
        config.sampling.sample_rate = 1000;
        let state = SchemaSensorState::new(config);
        let mut events: Vec<Event> = (0..5).map(doc_event).collect();
        state.observe_and_enrich(&mut events);
        let key = format!("{}:meta", events[0].source.full_table_name());
        assert_eq!(state.sensor().lock().event_count(&key), 2);
    }
}
