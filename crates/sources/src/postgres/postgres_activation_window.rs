//! The activation window: a burst of newly seen tables is captured and
//! admitted together.
//!
//! The first Relation of a table not yet mapped this run is a first sight:
//! its first resolution, locked catalog capture, annotation, registration
//! and binding are each their own catalog or state-store round trips, and
//! each stalls the stream. Before dispatching such a Relation, the window
//! reads further events into a bounded lookahead queue, without dispatching
//! them or moving anything the WAL feedback is computed from, and collects
//! every newly seen table whose rows follow. It closes at the first of: its
//! time, event or byte bound, [`WINDOW_TABLES`] tables, a keepalive the
//! server asks to be answered, a message it does not reason about (Truncate, Type,
//! Origin, a logical message), or a second Relation of a window table or a
//! changed Relation of a known one.
//!
//! The window's tables are then decided exactly as their own dispatch would
//! decide them, from one batched read: first resolution, capture (one
//! locked transaction for all of them, [`cc::capture_batch`]), registry
//! version, binding and annotation. Their writes go in one atomic state
//! store batch. Only after it commits, each table's decision is kept as its
//! prepared outcome (`RunCtx::prepared`), and the queue is dispatched in
//! order through the per-table path, which takes a prepared outcome in
//! place of its own reads and writes: output, order and checkpoints are
//! unchanged.
//!
//! A re-sent Relation of a table this run has already captured (every
//! Relation after a reconnect, or after a relcache invalidation) joins the
//! window too, unless it changed: the window proves all of them in one
//! unlocked batched stamp ([`cc::stamp_batch`]). A table found unchanged
//! since its last capture (or gone) is kept as restamped
//! (`RunCtx::restamped`) and its dispatch takes no stamp of its own; any
//! other takes the per-table path (its stamp, then its capture). The window
//! writes nothing for them.
//!
//! With `activation_capture_concurrency` 1, the next window's catalog
//! capture overlaps this window's admission. Before admitting, the window
//! forms the next one from events already read or already available, never
//! waiting, with the same rules ([`classify_in`]), counting this window's
//! tables as known; it starts that window's locked batched capture in a task
//! on a second catalog session ([`Ahead`]). The task writes nothing. When the
//! next window opens, it is formed again from the same queued events and
//! decided exactly as without the capture ahead; the capture is used only if
//! it was proven against the stream's current walsender, at or past the
//! window's target, and read every table the window decides. Otherwise it is
//! discarded (its session dropped, so the server ends its read-only
//! transaction) and the window captures as it would without it. A capture is
//! valid for any window whose target it reached under that walsender, so one
//! taken early is as valid as one taken late.
//!
//! A table whose outcome would stop or change the stream (drift, a column
//! the source refuses, an incomplete-row refusal) is not decided by the
//! window, and neither is any table after it: their rows take the per-table
//! path, so the stop happens where it happens without a window and nothing
//! after it is written. A failed capture or batch fails the window closed:
//! nothing of it is dispatched, and the stream stops as a failed per-table
//! capture or write would stop it.

use std::collections::{HashMap, HashSet, VecDeque};

use deltaforge_core::{SourceError, SourceResult};
use pgwire_replication::{Lsn, ReplicationEvent};
use schema_registry::SourceSchema as _;
use storage::adapters::schema_registry::V1_NS;
use storage::adapters::{RegistrationPlanning, RegistrationRequest, SchemaKey};
use storage::{
    AtomicBatch, BatchOp, BatchRead, BatchReadResult, CommitResult,
    Precondition, commit_atomic_counted,
};
use tracing::debug;

use super::RunCtx;
use super::postgres_catalog_capture as cc;
use super::postgres_errors::LoopControl;
use super::postgres_event::{
    ParsedRelation, dispatch_event, parse_relation, read_next_event,
};
use super::postgres_event_schema::{
    PgEventSchema, RelationBinding, RelationProjection,
};
use super::postgres_helpers::StreamToken;
use super::postgres_relation_binding::{
    BINDING_NS, FirstResolution, ResolvedEventSchema, first_resolution_from,
    parse_binding,
};

/// How long a window reads ahead after its first Relation.
pub(crate) const WINDOW_MS: u64 = 50;
/// At most this many events queued by one window.
pub(crate) const WINDOW_EVENTS: usize = 10_000;
/// At most this many bytes of events queued by one window.
pub(crate) const WINDOW_BYTES: usize = 32 * 1024 * 1024;
/// At most this many new tables in one window (and under its capture's
/// locks at once).
pub(crate) const WINDOW_TABLES: usize = 200;
/// Conflicting or repaired attempts of a window's admission before it fails
/// closed.
const ADMIT_ATTEMPTS: usize = 4;
/// Retries of a batch whose outcome a storage error left unknown.
const COMMIT_RETRIES: usize = 3;

/// Each admitted window, by what closed it.
const WINDOWS_TOTAL: &str = "deltaforge_pg_activation_windows_total";
/// Tables each admitted window admitted.
const WINDOW_TABLES_METRIC: &str = "deltaforge_pg_activation_window_tables";
/// Each admitted window's time, from its first Relation to its admission.
const WINDOW_SECONDS: &str = "deltaforge_pg_activation_window_seconds";
/// A window's time per phase: `read` (the lookahead), `state_read` (the
/// batched state-store read and first resolutions), `capture` (the locked
/// catalog capture), `plan` (registry planning and the batch), `commit`
/// (the admission batch) and `annotate` (the annotation batch). A retried
/// attempt times its phases again.
const PHASE_SECONDS: &str = "deltaforge_pg_activation_window_phase_seconds";

/// Each capture taken ahead, by what became of it: `used`, or not used
/// because the stream's walsender changed (`stream_changed`), the window
/// decided a table it did not read or needed a later position
/// (`not_covered`), it failed (`failed`), or it was dropped unconsulted
/// (`unused`).
const CAPTURES_AHEAD: &str = "deltaforge_pg_activation_captures_ahead_total";

/// A task aborted when dropped: a capture ahead never outlives its use.
struct AbortOnDrop<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

type AheadResult = (cc::CatalogSession, SourceResult<Vec<cc::Read>>);

/// The next window's capture, started before the current window's
/// admission on the second catalog session.
pub(crate) struct Ahead {
    /// The walsender it was proven against.
    token: StreamToken,
    /// The position it was proven at or past.
    target: Lsn,
    /// The tables it reads, in its request order.
    names: Vec<(String, String)>,
    task: AbortOnDrop<AheadResult>,
}

/// Whether a capture taken ahead (`token`, `target`, `names`) serves a
/// window deciding `want` at `need` under `current`; otherwise why not.
fn ahead_fits(
    token: &StreamToken,
    target: Lsn,
    names: &[(String, String)],
    current: &StreamToken,
    need: Lsn,
    want: &[(String, String)],
) -> Result<(), &'static str> {
    if token != current {
        return Err("stream_changed");
    }
    if target < need || want.iter().any(|n| !names.contains(n)) {
        return Err("not_covered");
    }
    Ok(())
}

fn record_ahead(ctx: &RunCtx, outcome: &'static str) {
    crate::catalog_probe::record_ahead(outcome == "used");
    metrics::counter!(
        CAPTURES_AHEAD,
        "pipeline" => ctx.pipeline.clone(),
        "source" => ctx.source_id.clone(),
        "outcome" => outcome,
    )
    .increment(1);
}

/// Drop the capture ahead, if any, unconsulted (its window will not be
/// decided: a failed window, a reconnect); its session is replaced.
pub(crate) fn discard_ahead(ctx: &mut RunCtx) {
    if ctx.ahead.take().is_some() {
        record_ahead(ctx, "unused");
        ctx.catalog_ahead = Some(ctx.ahead_session());
    }
}

/// A capture taken ahead, finished: its session is back.
struct Settled {
    token: StreamToken,
    target: Lsn,
    names: Vec<(String, String)>,
    reads: SourceResult<Vec<cc::Read>>,
}

/// Wait for the capture ahead, if any, and take back its session.
async fn settle_ahead(ctx: &mut RunCtx) -> Option<Settled> {
    let Ahead {
        token,
        target,
        names,
        mut task,
    } = ctx.ahead.take()?;
    match (&mut task.0).await {
        Ok((session, reads)) => {
            ctx.catalog_ahead = Some(session);
            Some(Settled {
                token,
                target,
                names,
                reads,
            })
        }
        Err(e) => {
            debug!(source_id = %ctx.source_id, error = %e, "activation window: capture ahead failed");
            ctx.catalog_ahead = Some(ctx.ahead_session());
            record_ahead(ctx, "failed");
            None
        }
    }
}

/// The settled capture's reads of `want`, in order, when it serves this
/// window; otherwise `None` (the window captures).
fn use_settled(
    ctx: &RunCtx,
    settled: Settled,
    current: &StreamToken,
    need: Lsn,
    want: &[(String, String)],
) -> Option<Vec<cc::Read>> {
    let Settled {
        token,
        target,
        names,
        reads,
    } = settled;
    if let Err(why) = ahead_fits(&token, target, &names, current, need, want) {
        record_ahead(ctx, why);
        return None;
    }
    let reads = match reads {
        Ok(reads) if reads.len() == names.len() => reads,
        other => {
            debug!(source_id = %ctx.source_id, error = ?other.err(), "activation window: capture ahead failed; capturing again");
            record_ahead(ctx, "failed");
            return None;
        }
    };
    let by_name: HashMap<&(String, String), &cc::Read> =
        names.iter().zip(&reads).collect();
    let picked = want
        .iter()
        .map(|n| by_name.get(n).map(|r| (*r).clone()))
        .collect::<Option<Vec<_>>>();
    record_ahead(
        ctx,
        if picked.is_some() {
            "used"
        } else {
            "not_covered"
        },
    );
    picked
}

/// Times consecutive phases of a window into [`PHASE_SECONDS`], and into
/// the window's trace as its children.
struct PhaseClock {
    pipeline: String,
    source: String,
    last: std::time::Instant,
    op: deltaforge_core::op_trace::LongOp,
    /// `last` on the wall clock (traced only).
    wall: Option<std::time::SystemTime>,
}

impl PhaseClock {
    fn starting(ctx: &RunCtx, at: std::time::Instant) -> Self {
        let op = ctx.window_op.clone();
        Self {
            pipeline: ctx.pipeline.clone(),
            source: ctx.source_id.clone(),
            last: at,
            wall: op.now().map(|now| now - at.elapsed()),
            op,
        }
    }

    /// Record the time since the previous phase ended as `phase`.
    fn lap(&mut self, phase: &'static str) {
        let now = std::time::Instant::now();
        metrics::histogram!(
            PHASE_SECONDS,
            "pipeline" => self.pipeline.clone(),
            "source" => self.source.clone(),
            "phase" => phase,
        )
        .record(now.duration_since(self.last).as_secs_f64());
        self.last = now;
        self.op.child(phase, self.wall, Vec::new);
        self.wall = self.op.now();
    }
}

/// An event read ahead, waiting for its dispatch.
pub(crate) struct Queued {
    pub event: ReplicationEvent,
    /// Whether its dispatch may open a window: false for an event a window
    /// has already considered.
    pub may_open: bool,
}

/// What ended a lookahead read, returned once the queue is dispatched.
pub(crate) enum Deferred {
    /// The stream ended.
    Ended,
    Control(LoopControl),
}

/// A window table's decision, taken by its own dispatch in place of its
/// reads and writes.
#[derive(Debug, Clone)]
pub(crate) struct Prepared {
    /// The Relation it was decided for.
    pub projection: RelationProjection,
    pub first: FirstResolution,
    /// The table's capture.
    pub capture: cc::Read,
    /// Whether its annotation is recorded (committed, or current already);
    /// otherwise its dispatch reports it as an annotation failure.
    pub annotated: bool,
    /// Its version and binding, durable.
    pub resolved: ResolvedEventSchema,
}

/// Dispatch `event`; a first sight that `may_open` opens a window first, and
/// the event is then dispatched from the queue.
pub(super) async fn dispatch(
    ctx: &mut RunCtx,
    event: ReplicationEvent,
    may_open: bool,
) -> Result<(), LoopControl> {
    if may_open && let Some(head) = opener(ctx, &event) {
        return open(ctx, event, head).await;
    }
    dispatch_event(ctx, event).await
}

/// The Relation that opens a window.
enum Head {
    /// Of a table this run has not mapped.
    First(ParsedRelation),
    /// An identical re-send of a table this run has captured.
    Resend(ParsedRelation),
}

/// The Relation of a table this run has not mapped, or an identical
/// re-send of one it has captured, inside a transaction, when windows
/// apply.
fn opener(ctx: &RunCtx, event: &ReplicationEvent) -> Option<Head> {
    if !crate::catalog_probe::activation_windows_enabled()
        || ctx.current_final_lsn.is_none()
    {
        return None;
    }
    let ReplicationEvent::XLogData { data, .. } = event else {
        return None;
    };
    if data.first() != Some(&b'R') {
        return None;
    }
    let r = parse_relation(&data[1..])?;
    let columns = r.columns.as_ref()?;
    if !ctx.allow.matches(&r.schema, &r.table) {
        return None;
    }
    if let Some(known) = ctx.relation_map.get(&r.relation_id) {
        let same = known.projection
            == RelationProjection::of(
                r.relation_id,
                r.replica_identity,
                columns,
            );
        let captured = ctx
            .catalog_digests
            .contains_key(&(r.schema.clone(), r.table.clone()));
        return (same && captured).then_some(Head::Resend(r));
    }
    // One atomic batch needs the registry and the bindings in one store.
    if !std::sync::Arc::ptr_eq(
        ctx.schema.registry().backend(),
        &ctx.registry_backend,
    ) {
        return None;
    }
    Some(Head::First(r))
}

/// A newly seen table of a window.
struct Candidate {
    relation: ParsedRelation,
    projection: RelationProjection,
    /// Its transaction's final position: the catalog must be read at or past
    /// it.
    target: Lsn,
    /// Whether a row of it is in the window.
    rows: bool,
}

/// A re-sent Relation of a captured table in a window.
struct Resend {
    relation_id: u32,
    schema: String,
    table: String,
    projection: RelationProjection,
    target: Lsn,
}

#[derive(Default)]
struct Window {
    candidates: Vec<Candidate>,
    by_id: HashMap<u32, usize>,
    names: HashSet<(String, String)>,
    resends: Vec<Resend>,
    resend_ids: HashSet<u32>,
}

impl Window {
    fn tables(&self) -> usize {
        self.candidates.len() + self.resends.len()
    }

    fn add_resend(&mut self, relation: &ParsedRelation, target: Lsn) {
        let columns = relation.columns.as_deref().unwrap_or_default();
        self.resend_ids.insert(relation.relation_id);
        self.resends.push(Resend {
            relation_id: relation.relation_id,
            schema: relation.schema.clone(),
            table: relation.table.clone(),
            projection: RelationProjection::of(
                relation.relation_id,
                relation.replica_identity,
                columns,
            ),
            target,
        });
    }

    fn add(&mut self, relation: ParsedRelation, target: Lsn) {
        let columns = relation.columns.as_deref().unwrap_or_default();
        let projection = RelationProjection::of(
            relation.relation_id,
            relation.replica_identity,
            columns,
        );
        self.by_id
            .insert(relation.relation_id, self.candidates.len());
        self.names
            .insert((relation.schema.clone(), relation.table.clone()));
        self.candidates.push(Candidate {
            relation,
            projection,
            target,
            rows: false,
        });
    }
}

enum Step {
    Continue,
    Close(&'static str),
}

/// Whether `event` closes the window, updating it with what `event` adds.
fn classify(
    ctx: &RunCtx,
    w: &mut Window,
    event: &ReplicationEvent,
    final_lsn: &mut Option<Lsn>,
) -> Step {
    classify_in(
        &|id| ctx.relation_map.get(&id).map(|r| r.projection.clone()),
        &|s, t| ctx.allow.matches(s, t),
        &|s, t| {
            ctx.catalog_digests
                .contains_key(&(s.to_string(), t.to_string()))
        },
        w,
        event,
        final_lsn,
    )
}

/// [`classify`] over the run's mapped relations (`known`), its table
/// filter (`allowed`) and the tables it has captured (`captured`).
fn classify_in(
    known: &dyn Fn(u32) -> Option<RelationProjection>,
    allowed: &dyn Fn(&str, &str) -> bool,
    captured: &dyn Fn(&str, &str) -> bool,
    w: &mut Window,
    event: &ReplicationEvent,
    final_lsn: &mut Option<Lsn>,
) -> Step {
    match event {
        ReplicationEvent::Begin { final_lsn: f, .. } => {
            *final_lsn = Some(*f);
            Step::Continue
        }
        ReplicationEvent::Commit { .. } => Step::Continue,
        // One the server asks to be answered closes the window, so that it
        // is answered at once; the others only report the server's position.
        ReplicationEvent::KeepAlive {
            reply_requested: true,
            ..
        } => Step::Close("keepalive"),
        ReplicationEvent::KeepAlive { .. } => Step::Continue,
        ReplicationEvent::Message { .. } => Step::Close("message"),
        ReplicationEvent::StoppedAt { .. } => Step::Close("stopped"),
        ReplicationEvent::XLogData { data, .. } => match data.first() {
            Some(b'R') => {
                let Some(r) = parse_relation(&data[1..]) else {
                    return Step::Continue;
                };
                if w.by_id.contains_key(&r.relation_id)
                    || w.resend_ids.contains(&r.relation_id)
                {
                    return Step::Close("relation_again");
                }
                if let Some(known) = known(r.relation_id) {
                    let columns = r.columns.as_deref().unwrap_or_default();
                    let p = RelationProjection::of(
                        r.relation_id,
                        r.replica_identity,
                        columns,
                    );
                    if p != known {
                        return Step::Close("drift");
                    }
                    if r.columns.is_none()
                        || !allowed(&r.schema, &r.table)
                        || !captured(&r.schema, &r.table)
                    {
                        return Step::Continue;
                    }
                    if w.tables() >= WINDOW_TABLES {
                        return Step::Close("tables");
                    }
                    let Some(target) = *final_lsn else {
                        return Step::Close("outside_transaction");
                    };
                    w.add_resend(&r, target);
                    return Step::Continue;
                }
                if !allowed(&r.schema, &r.table) {
                    return Step::Continue;
                }
                if r.columns.is_none() {
                    return Step::Close("short_relation");
                }
                if w.names.contains(&(r.schema.clone(), r.table.clone())) {
                    return Step::Close("same_name");
                }
                if w.tables() >= WINDOW_TABLES {
                    return Step::Close("tables");
                }
                let Some(target) = *final_lsn else {
                    return Step::Close("outside_transaction");
                };
                w.add(r, target);
                Step::Continue
            }
            Some(b'I' | b'U' | b'D') => {
                if data.len() >= 5 {
                    let id = u32::from_be_bytes([
                        data[1], data[2], data[3], data[4],
                    ]);
                    if let Some(i) = w.by_id.get(&id) {
                        w.candidates[*i].rows = true;
                    }
                }
                Step::Continue
            }
            Some(b'T') => Step::Close("truncate"),
            Some(b'Y') => Step::Close("type"),
            Some(b'O') => Step::Close("origin"),
            Some(b'M') => Step::Close("message"),
            _ => Step::Continue,
        },
    }
}

fn event_bytes(event: &ReplicationEvent) -> usize {
    match event {
        ReplicationEvent::XLogData { data, .. } => data.len(),
        ReplicationEvent::Message {
            content, prefix, ..
        } => content.len() + prefix.len(),
        _ => 0,
    }
}

/// Form the window from `head`, queue it, decide and admit its tables.
async fn open(
    ctx: &mut RunCtx,
    head_event: ReplicationEvent,
    head: Head,
) -> Result<(), LoopControl> {
    let started = std::time::Instant::now();
    ctx.window_op = crate::op_traces::activation(&ctx.pipeline, "postgres");
    let deadline = tokio::time::Instant::now()
        + std::time::Duration::from_millis(WINDOW_MS);
    let mut final_lsn = ctx
        .current_final_lsn
        .as_deref()
        .and_then(|l| Lsn::parse(l).ok());
    let mut w = Window::default();
    match head {
        Head::First(r) => w.add(r, final_lsn.unwrap_or(Lsn(0))),
        Head::Resend(r) => w.add_resend(&r, final_lsn.unwrap_or(Lsn(0))),
    }
    let mut bytes = event_bytes(&head_event);
    let mut queue = VecDeque::new();
    queue.push_back(Queued {
        event: head_event,
        may_open: false,
    });
    let closed_by = loop {
        if queue.len() >= WINDOW_EVENTS {
            break "events";
        }
        if bytes >= WINDOW_BYTES {
            break "bytes";
        }
        let event = match ctx.lookahead.pop_front() {
            Some(q) => q.event,
            None => {
                if ctx.deferred.is_some() {
                    break "ended";
                }
                match tokio::time::timeout_at(deadline, read_next_event(ctx))
                    .await
                {
                    Err(_) => break "time",
                    Ok(Ok(Some(e))) => e,
                    Ok(Ok(None)) => {
                        ctx.deferred = Some(Deferred::Ended);
                        break "ended";
                    }
                    Ok(Err(c)) => {
                        ctx.deferred = Some(Deferred::Control(c));
                        break "read_error";
                    }
                }
            }
        };
        bytes += event_bytes(&event);
        match classify(ctx, &mut w, &event, &mut final_lsn) {
            Step::Continue => queue.push_back(Queued {
                event,
                may_open: false,
            }),
            Step::Close(why) => {
                queue.push_back(Queued {
                    event,
                    may_open: true,
                });
                break why;
            }
        }
    };
    let events = queue.len();
    queue.extend(std::mem::take(&mut ctx.lookahead));
    ctx.lookahead = queue;
    // This window's capture taken ahead, if any, gives its session back
    // for the next window's.
    let mut settled = settle_ahead(ctx).await;
    if ctx.catalog_ahead.is_some() {
        // The event that closed this window may open the next one.
        let from = if ctx.lookahead.get(events - 1).is_some_and(|q| q.may_open)
        {
            events - 1
        } else {
            events
        };
        collect_ahead(ctx, &w, from, final_lsn).await;
    }
    PhaseClock::starting(ctx, started).lap("read");
    // The re-sends first: they write nothing.
    let decided = match restamp(ctx, &w).await {
        Ok(()) => admit(ctx, &w, &mut settled).await,
        Err(e) => Err(e),
    };
    let admitted = match decided {
        Ok(n) => n,
        Err(e) => {
            std::mem::take(&mut ctx.window_op).end_err(&e);
            // Nothing of the window is dispatched.
            ctx.lookahead.clear();
            discard_ahead(ctx);
            // A capture refused because the stream's session ended reports
            // why it ended, which the read ahead kept.
            if super::postgres_event::is_ended_stream(&e)
                && matches!(
                    ctx.deferred,
                    Some(Deferred::Control(LoopControl::Fail(_)))
                )
                && let Some(Deferred::Control(c)) = ctx.deferred.take()
            {
                return Err(c);
            }
            return Err(LoopControl::Fail(e));
        }
    };
    if settled.is_some() {
        // Its window decided no table that needed a capture.
        record_ahead(ctx, "unused");
    }
    crate::catalog_probe::record_window(admitted);
    let labels = [
        ("pipeline", ctx.pipeline.clone()),
        ("source", ctx.source_id.clone()),
    ];
    metrics::counter!(
        WINDOWS_TOTAL,
        "pipeline" => ctx.pipeline.clone(),
        "source" => ctx.source_id.clone(),
        "closed_by" => closed_by,
    )
    .increment(1);
    metrics::histogram!(WINDOW_TABLES_METRIC, &labels).record(admitted as f64);
    metrics::histogram!(WINDOW_SECONDS, &labels)
        .record(started.elapsed().as_secs_f64());
    let op = std::mem::take(&mut ctx.window_op);
    if op.is_on() {
        op.attr("deltaforge.tables", w.candidates.len());
        op.attr("deltaforge.activation.resends", w.resends.len());
        op.attr("deltaforge.activation.admitted", admitted);
        op.attr("deltaforge.activation.events", events);
        op.attr("deltaforge.activation.bytes", bytes);
        op.attr("deltaforge.activation.closed_by", closed_by);
        op.end_ok();
    }
    debug!(
        source_id = %ctx.source_id,
        tables = w.candidates.len(),
        resends = w.resends.len(),
        admitted,
        events,
        bytes,
        closed_by,
        elapsed_ms = started.elapsed().as_millis() as u64,
        "activation window admitted"
    );
    Ok(())
}

/// Prove the window's re-sent Relations in one batched stamp; each table
/// found unchanged since its last capture (or gone) is kept as restamped.
async fn restamp(ctx: &mut RunCtx, w: &Window) -> SourceResult<()> {
    if w.resends.is_empty() {
        return Ok(());
    }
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
    let target = w.resends.iter().map(|r| r.target).max().unwrap_or(Lsn(0));
    let names: Vec<(String, String)> = w
        .resends
        .iter()
        .map(|r| (r.schema.clone(), r.table.clone()))
        .collect();
    let reads = cc::stamp_batch(
        &mut ctx.catalog,
        &ctx.source_id,
        &token,
        target,
        &names,
    )
    .await?;
    for (r, read) in w.resends.iter().zip(reads) {
        let unchanged = match read {
            cc::Read::Found { attributes, .. } => ctx
                .catalog_digests
                .get(&(r.schema.clone(), r.table.clone()))
                .is_some_and(|d| *d == attributes.digest()),
            cc::Read::Missing => true,
        };
        if unchanged {
            ctx.restamped.insert(r.relation_id, r.projection.clone());
        }
    }
    Ok(())
}

/// The window's new tables with rows, up to the first whose own dispatch
/// could refuse it before its first resolution, with their event schemas.
fn chosen(complete_rows: bool, w: &Window) -> Vec<(&Candidate, PgEventSchema)> {
    let mut chosen = Vec::new();
    for c in w.candidates.iter().filter(|c| c.rows) {
        if complete_rows && c.relation.replica_identity != 'f' {
            break;
        }
        let columns = c.relation.columns.as_deref().unwrap_or_default();
        let Ok(event) =
            PgEventSchema::from_relation(c.relation.replica_identity, columns)
        else {
            break;
        };
        chosen.push((c, event));
    }
    chosen
}

/// The next window, formed ahead from events fed in stream order.
struct Collector {
    next: Window,
    /// Whether the next window's first Relation was seen.
    started: bool,
    final_lsn: Option<Lsn>,
    events: usize,
    bytes: usize,
}

impl Collector {
    /// Feed `event`; `true` when collecting ends with it: the next window
    /// closed, a bound was reached, or it is something only the stream's
    /// own dispatch handles before any window opens.
    fn feed(
        &mut self,
        ctx: &RunCtx,
        current: &Window,
        event: &ReplicationEvent,
    ) -> bool {
        self.events += 1;
        self.bytes += event_bytes(event);
        if self.events >= WINDOW_EVENTS || self.bytes >= WINDOW_BYTES {
            return true;
        }
        // The current window's tables are mapped (and captured) by its
        // dispatch before the next window opens.
        let known = |id: u32| {
            ctx.relation_map
                .get(&id)
                .map(|r| r.projection.clone())
                .or_else(|| {
                    current
                        .by_id
                        .get(&id)
                        .map(|i| current.candidates[*i].projection.clone())
                })
                .or_else(|| {
                    current
                        .resends
                        .iter()
                        .find(|r| r.relation_id == id)
                        .map(|r| r.projection.clone())
                })
        };
        let allowed = |s: &str, t: &str| ctx.allow.matches(s, t);
        let captured = |s: &str, t: &str| {
            let name = (s.to_string(), t.to_string());
            ctx.catalog_digests.contains_key(&name)
                || current.names.contains(&name)
        };
        if self.started {
            return matches!(
                classify_in(
                    &known,
                    &allowed,
                    &captured,
                    &mut self.next,
                    event,
                    &mut self.final_lsn,
                ),
                Step::Close(_)
            );
        }
        // Before the next window's first Relation: what `opener` accepts.
        match event {
            ReplicationEvent::Begin { final_lsn: f, .. } => {
                self.final_lsn = Some(*f);
                false
            }
            ReplicationEvent::Commit { .. } => false,
            ReplicationEvent::KeepAlive {
                reply_requested: false,
                ..
            } => false,
            ReplicationEvent::XLogData { data, .. } => match data.first() {
                Some(b'R') => {
                    let Some(r) = parse_relation(&data[1..]) else {
                        return true;
                    };
                    let Some(columns) = r.columns.as_deref() else {
                        return true;
                    };
                    let Some(target) = self.final_lsn else {
                        return true;
                    };
                    if !allowed(&r.schema, &r.table) {
                        return false;
                    }
                    match known(r.relation_id) {
                        None => self.next.add(r, target),
                        Some(p) => {
                            let same = p
                                == RelationProjection::of(
                                    r.relation_id,
                                    r.replica_identity,
                                    columns,
                                );
                            if !(same && captured(&r.schema, &r.table)) {
                                return true;
                            }
                            self.next.add_resend(&r, target);
                        }
                    }
                    self.started = true;
                    false
                }
                Some(b'I' | b'U' | b'D' | b'B' | b'C') => false,
                _ => true,
            },
            _ => true,
        }
    }
}

/// Form the next window from the events after the current window's queue
/// (`ctx.lookahead` from `from`) and from events already available, never
/// waiting; start its capture on the second catalog session.
async fn collect_ahead(
    ctx: &mut RunCtx,
    current: &Window,
    from: usize,
    final_lsn: Option<Lsn>,
) {
    if ctx.catalog_ahead.is_none() || ctx.deferred.is_some() {
        return;
    }
    if !std::sync::Arc::ptr_eq(
        ctx.schema.registry().backend(),
        &ctx.registry_backend,
    ) {
        return;
    }
    let Some(token) = ctx.stream_token.read().expect("not poisoned").clone()
    else {
        return;
    };
    let mut c = Collector {
        next: Window::default(),
        started: false,
        final_lsn,
        events: 0,
        bytes: 0,
    };
    let mut done = false;
    for q in ctx.lookahead.iter().skip(from) {
        if c.feed(ctx, current, &q.event) {
            done = true;
            break;
        }
    }
    let mut read = Vec::new();
    while !done {
        match tokio::time::timeout(
            std::time::Duration::ZERO,
            read_next_event(ctx),
        )
        .await
        {
            Err(_) => break,
            Ok(Ok(Some(e))) => {
                done = c.feed(ctx, current, &e);
                read.push(e);
            }
            Ok(Ok(None)) => {
                ctx.deferred = Some(Deferred::Ended);
                break;
            }
            Ok(Err(control)) => {
                ctx.deferred = Some(Deferred::Control(control));
                break;
            }
        }
    }
    ctx.lookahead.extend(read.into_iter().map(|event| Queued {
        event,
        may_open: true,
    }));
    let picked = chosen(ctx.complete_rows, &c.next);
    if picked.is_empty() {
        return;
    }
    let target = picked.iter().map(|(c, _)| c.target).max().unwrap_or(Lsn(0));
    let names: Vec<(String, String)> = picked
        .iter()
        .map(|(c, _)| (c.relation.schema.clone(), c.relation.table.clone()))
        .collect();
    let Some(mut session) = ctx.catalog_ahead.take() else {
        return;
    };
    let (source_id, t, n) =
        (ctx.source_id.clone(), token.clone(), names.clone());
    let task = tokio::spawn(async move {
        let r =
            cc::capture_batch(&mut session, &source_id, &t, target, &n).await;
        (session, r)
    });
    ctx.ahead = Some(Ahead {
        token,
        target,
        names,
        task: AbortOnDrop(task),
    });
}

/// One window table being decided.
struct Decided<'a> {
    candidate: &'a Candidate,
    key: SchemaKey,
    event: PgEventSchema,
    fingerprint: String,
    first: FirstResolution,
    /// The binding stream's head when read.
    binding_head: u64,
    /// The annotation stream's latest entry, head and length when read.
    annotation_latest: Option<Vec<u8>>,
    annotation_head: u64,
    annotation_len: u64,
}

enum Attempt {
    Admitted(usize),
    Again(String),
}

/// Decide and admit the window's tables: how many were admitted.
async fn admit(
    ctx: &mut RunCtx,
    w: &Window,
    settled: &mut Option<Settled>,
) -> SourceResult<usize> {
    let mut why = String::new();
    for attempt in 1..=ADMIT_ATTEMPTS {
        match admit_once(ctx, w, settled).await? {
            Attempt::Admitted(n) => return Ok(n),
            Attempt::Again(w) => {
                debug!(source_id = %ctx.source_id, attempt, why = %w, "activation window: deciding again");
                why = w;
            }
        }
    }
    Err(SourceError::Other(anyhow::anyhow!(
        "activation window: the admission of {} tables conflicted \
         {ADMIT_ATTEMPTS} times (last: {why}); nothing was written",
        w.candidates.len()
    )))
}

fn latest(r: &BatchReadResult) -> SourceResult<Option<(u64, Vec<u8>)>> {
    match r {
        BatchReadResult::Latest(v) => Ok(v.clone()),
        other => Err(SourceError::Other(anyhow::anyhow!(
            "activation window: unexpected read {other:?}"
        ))),
    }
}

fn head(r: &BatchReadResult) -> SourceResult<u64> {
    match r {
        BatchReadResult::Head(h) => Ok(*h),
        other => Err(SourceError::Other(anyhow::anyhow!(
            "activation window: unexpected read {other:?}"
        ))),
    }
}

fn len(r: &BatchReadResult) -> SourceResult<u64> {
    match r {
        BatchReadResult::Len(n) => Ok(*n),
        other => Err(SourceError::Other(anyhow::anyhow!(
            "activation window: unexpected read {other:?}"
        ))),
    }
}

fn other(e: anyhow::Error) -> SourceError {
    SourceError::Other(e)
}

/// A failed admission commit; a binding stored under the same digest with
/// other bytes is corruption, reported as `bind` reports it.
fn commit_error(e: anyhow::Error) -> SourceError {
    let conflict = e.chain().any(|c| {
        matches!(
            c.downcast_ref::<storage::LogError>(),
            Some(storage::LogError::CaptureIdentityConflict { .. })
        )
    });
    if conflict {
        return SourceError::Schema {
            details: format!(
                "a relation binding of the activation window conflicts with \
                 the stored binding of the same digest: {e:#}"
            )
            .into(),
        };
    }
    SourceError::Other(e.context("commit the activation window"))
}

async fn admit_once(
    ctx: &mut RunCtx,
    w: &Window,
    settled: &mut Option<Settled>,
) -> SourceResult<Attempt> {
    let mut clock = PhaseClock::starting(ctx, std::time::Instant::now());
    let scope = ctx.schema.current_scope()?;
    let chosen: Vec<_> = chosen(ctx.complete_rows, w)
        .into_iter()
        .map(|(c, event)| {
            (c, scope.key(&c.relation.schema, &c.relation.table), event)
        })
        .collect();
    if chosen.is_empty() {
        return Ok(Attempt::Admitted(0));
    }
    // One read: each table's binding, registry stream and annotations.
    const READS: usize = 6;
    let mut reads = Vec::with_capacity(chosen.len() * READS);
    for (_, key, _) in &chosen {
        let bkey = key.backend_key();
        reads.extend([
            BatchRead::LogLatest {
                ns: BINDING_NS.into(),
                key: bkey.clone(),
            },
            BatchRead::LogHead {
                ns: BINDING_NS.into(),
                key: bkey.clone(),
            },
            BatchRead::LogHead {
                ns: V1_NS.into(),
                key: bkey.clone(),
            },
            BatchRead::LogLatest {
                ns: cc::ANNOTATION_NS.into(),
                key: bkey.clone(),
            },
            BatchRead::LogHead {
                ns: cc::ANNOTATION_NS.into(),
                key: bkey.clone(),
            },
            BatchRead::LogLen {
                ns: cc::ANNOTATION_NS.into(),
                key: bkey,
            },
        ]);
    }
    let got = ctx
        .registry_backend
        .read_batch(&reads)
        .await
        .map_err(other)?;
    if got.len() != reads.len() {
        return Err(other(anyhow::anyhow!(
            "activation window: short batch read"
        )));
    }
    // First resolutions, in order, up to the first drift.
    let registry = std::sync::Arc::clone(ctx.schema.registry());
    let mut decided: Vec<Decided<'_>> = Vec::with_capacity(chosen.len());
    for ((c, key, event), r) in chosen.into_iter().zip(got.chunks(READS)) {
        let binding = latest(&r[0])?
            .map(|(_, b)| parse_binding(&key, &b))
            .transpose()?;
        let no_history = Some(head(&r[2])? == 0);
        let first = first_resolution_from(
            &registry,
            &key,
            &c.projection,
            &event,
            binding,
            no_history,
        )
        .await?;
        if matches!(first, FirstResolution::Drift(_)) {
            break;
        }
        decided.push(Decided {
            candidate: c,
            fingerprint: event.fingerprint(),
            key,
            event,
            first,
            binding_head: head(&r[1])?,
            annotation_latest: latest(&r[3])?.map(|(_, b)| b),
            annotation_head: head(&r[4])?,
            annotation_len: len(&r[5])?,
        });
    }
    clock.lap("state_read");
    if decided.is_empty() {
        return Ok(Attempt::Admitted(0));
    }
    // One locked capture of every decided table, at the latest target.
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
    let target = decided
        .iter()
        .map(|d| d.candidate.target)
        .max()
        .unwrap_or(Lsn(0));
    let names: Vec<(String, String)> = decided
        .iter()
        .map(|d| {
            (
                d.candidate.relation.schema.clone(),
                d.candidate.relation.table.clone(),
            )
        })
        .collect();
    let ahead = settled
        .take()
        .and_then(|a| use_settled(ctx, a, &token, target, &names));
    let captures = match ahead {
        Some(reads) => reads,
        None => {
            cc::capture_batch(
                &mut ctx.catalog,
                &ctx.source_id,
                &token,
                target,
                &names,
            )
            .await?
        }
    };
    clock.lap("capture");
    // Up to the first table the source refuses (its dispatch refuses it).
    let mut admitted: Vec<(Decided<'_>, cc::Read)> = Vec::new();
    for (d, read) in decided.into_iter().zip(captures) {
        if let cc::Read::Found { attributes, .. } = &read
            && !attributes.generated_columns().is_empty()
        {
            break;
        }
        admitted.push((d, read));
    }
    if admitted.is_empty() {
        return Ok(Attempt::Admitted(0));
    }
    // Registrations, as `register_with_checkpoint` numbers them.
    let reqs = admitted
        .iter()
        .map(|(d, _)| {
            Ok(RegistrationRequest {
                key: d.key.clone(),
                hash: d.fingerprint.clone(),
                schema_json: serde_json::to_value(&d.event)
                    .map_err(|e| other(e.into()))?,
                checkpoint: None,
            })
        })
        .collect::<SourceResult<Vec<_>>>()?;
    let (preconditions, regs) = match registry
        .plan_registrations(&reqs, chrono::Utc::now())
        .await
        .map_err(other)?
    {
        RegistrationPlanning::Planned {
            preconditions,
            registrations,
        } => (preconditions, registrations),
        RegistrationPlanning::NeedsRepair(broken) => {
            for k in &broken {
                registry.repair_key(k).await.map_err(other)?;
            }
            return Ok(Attempt::Again(format!(
                "{} registry keys repaired",
                broken.len()
            )));
        }
    };
    // A version registered before: read back and verified, as `bind` does.
    let existing: Vec<(SchemaKey, i32)> = regs
        .iter()
        .filter(|r| r.entry_op.is_none())
        .map(|r| (r.key.clone(), r.version))
        .collect();
    let mut stored = registry
        .get_versions(&existing)
        .await
        .map_err(other)?
        .into_iter();
    let mut batch = AtomicBatch {
        preconditions,
        ops: Vec::new(),
    };
    // Per table: its entry op (new version) or its stored sequence.
    let mut sequences: Vec<Result<usize, u64>> = Vec::with_capacity(regs.len());
    let mut bindings = Vec::with_capacity(regs.len());
    // The annotations: their own batch after the admission, best effort as
    // per table (a failure degrades, rows are unaffected).
    let mut notes = AtomicBatch {
        preconditions: Vec::new(),
        ops: Vec::new(),
    };
    let mut retain = Vec::new();
    for (reg, (d, read)) in regs.iter().zip(&admitted) {
        let base = batch.push_group(reg.ops.clone());
        sequences.push(match reg.entry_op {
            Some(e) => Ok(base + e),
            None => {
                let v = stored.next().flatten().ok_or_else(|| {
                    SourceError::Schema {
                        details: format!(
                            "schema registry: version {} of {}.{} is missing \
                             though its hash is indexed",
                            reg.version, d.key.db, d.key.table
                        )
                        .into(),
                    }
                })?;
                if v.hash != d.fingerprint {
                    return Err(SourceError::Schema {
                        details: format!(
                            "schema registry: version {} of {}.{} has \
                             fingerprint {} instead of {}",
                            reg.version,
                            d.key.db,
                            d.key.table,
                            v.hash,
                            d.fingerprint
                        )
                        .into(),
                    });
                }
                Err(v.sequence)
            }
        });
        let bkey = d.key.backend_key();
        let binding = RelationBinding::new(
            &d.candidate.projection,
            reg.version,
            &d.fingerprint,
        );
        batch.preconditions.push(Precondition::LogHead {
            ns: BINDING_NS.into(),
            key: bkey.clone(),
            seq: d.binding_head,
        });
        batch.ops.push(BatchOp::LogAppendIdempotent {
            ns: BINDING_NS.into(),
            key: bkey.clone(),
            capture_id: binding.digest.clone(),
            value: serde_json::to_vec(&binding).map_err(|e| other(e.into()))?,
        });
        if let cc::Read::Found {
            attributes,
            captured_lsn,
        } = read
        {
            let binding_digest = d.candidate.projection.digest();
            let current = match &d.annotation_latest {
                Some(b) => cc::annotation_is_current(
                    b,
                    &binding_digest,
                    &attributes.digest(),
                )
                .map_err(other)?,
                None => false,
            };
            if !current {
                let record = cc::annotation_record(
                    &binding_digest,
                    attributes,
                    *captured_lsn,
                );
                notes.preconditions.push(Precondition::LogHead {
                    ns: cc::ANNOTATION_NS.into(),
                    key: bkey.clone(),
                    seq: d.annotation_head,
                });
                notes.ops.push(BatchOp::LogAppendIfAbsent {
                    ns: cc::ANNOTATION_NS.into(),
                    key: bkey.clone(),
                    capture_id: format!(
                        "annotation/{binding_digest}/{captured_lsn}/{}",
                        record.content_digest
                    ),
                    value: serde_json::to_vec(&record)
                        .map_err(|e| other(e.into()))?,
                });
                if d.annotation_len + 1 > cc::ANNOTATIONS_KEPT {
                    retain.push(bkey);
                }
            }
        }
        bindings.push(binding);
    }
    clock.lap("plan");
    let mut applies = 0;
    let seqs = match commit_atomic_counted(
        ctx.registry_backend.as_ref(),
        &batch,
        COMMIT_RETRIES,
        &mut applies,
    )
    .await
    .map_err(commit_error)?
    {
        CommitResult::Committed(seqs) => seqs,
        CommitResult::Conflict(why) => return Ok(Attempt::Again(why)),
    };
    clock.lap("commit");
    let annotated = notes.ops.is_empty()
        || match commit_atomic_counted(
            ctx.registry_backend.as_ref(),
            &notes,
            COMMIT_RETRIES,
            &mut applies,
        )
        .await
        {
            Ok(CommitResult::Committed(_)) => true,
            Ok(CommitResult::Conflict(why)) => {
                tracing::warn!(source_id = %ctx.source_id, why, "activation window: annotations not recorded; rows unaffected");
                false
            }
            Err(e) => {
                tracing::warn!(source_id = %ctx.source_id, error = %e, "activation window: annotations not recorded; rows unaffected");
                false
            }
        };
    if annotated {
        for stream in &retain {
            cc::retain_annotations(&ctx.registry_backend, stream).await;
        }
    }
    clock.lap("annotate");
    let n = admitted.len();
    for (((reg, (d, read)), seq), binding) in
        regs.iter().zip(admitted).zip(sequences).zip(bindings)
    {
        let sequence = match seq {
            Ok(op) => {
                let s = seqs.get(op).copied().flatten().ok_or_else(|| {
                    other(anyhow::anyhow!(
                        "activation window: no sequence for a committed entry"
                    ))
                })?;
                registry.admit_committed(reg, s);
                s
            }
            Err(s) => s,
        };
        ctx.prepared.insert(
            d.candidate.relation.relation_id,
            Prepared {
                projection: d.candidate.projection.clone(),
                first: d.first,
                capture: read,
                annotated,
                resolved: ResolvedEventSchema {
                    fingerprint: d.fingerprint.into(),
                    sequence,
                    version: reg.version,
                    digest: binding.digest,
                    scope_generation: scope.generation(),
                },
            },
        );
    }
    Ok(Attempt::Admitted(n))
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    fn relation_payload(
        id: u32,
        schema: &str,
        table: &str,
        identity: u8,
    ) -> Vec<u8> {
        let mut p = vec![b'R'];
        p.extend(id.to_be_bytes());
        p.extend(schema.as_bytes());
        p.push(0);
        p.extend(table.as_bytes());
        p.push(0);
        p.push(identity);
        p.extend(1u16.to_be_bytes());
        p.push(1);
        p.extend(b"id");
        p.push(0);
        p.extend(23u32.to_be_bytes());
        p.extend((-1i32).to_be_bytes());
        p
    }

    fn xlog(data: Vec<u8>) -> ReplicationEvent {
        ReplicationEvent::XLogData {
            wal_start: Lsn(0),
            wal_end: Lsn(0),
            server_time_micros: 0,
            data: Bytes::from(data),
        }
    }

    fn insert(id: u32) -> ReplicationEvent {
        let mut p = vec![b'I'];
        p.extend(id.to_be_bytes());
        p.push(b'N');
        xlog(p)
    }

    fn window_with(
        ctx_known: &HashMap<u32, RelationProjection>,
        events: &[ReplicationEvent],
    ) -> (Window, Vec<&'static str>) {
        let mut w = Window::default();
        let mut f = Some(Lsn(10));
        let mut closes = Vec::new();
        for e in events {
            if let Step::Close(why) =
                classify_with(ctx_known, &mut w, e, &mut f)
            {
                closes.push(why);
            }
        }
        (w, closes)
    }

    /// `classify` without a run: known relations by projection, every table
    /// allowed.
    fn classify_with(
        known: &HashMap<u32, RelationProjection>,
        w: &mut Window,
        event: &ReplicationEvent,
        final_lsn: &mut Option<Lsn>,
    ) -> Step {
        classify_in(
            &|id| known.get(&id).cloned(),
            &|_, _| true,
            &|_, t| t.starts_with("cap"),
            w,
            event,
            final_lsn,
        )
    }

    #[test]
    fn new_tables_with_rows_join_the_window_in_order() {
        let known = HashMap::new();
        let (w, closes) = window_with(
            &known,
            &[
                xlog(relation_payload(1, "s", "a", b'f')),
                insert(1),
                ReplicationEvent::Commit {
                    lsn: Lsn(10),
                    end_lsn: Lsn(11),
                    commit_time_micros: 0,
                },
                ReplicationEvent::Begin {
                    final_lsn: Lsn(20),
                    xid: 2,
                    commit_time_micros: 0,
                },
                xlog(relation_payload(2, "s", "b", b'f')),
                insert(2),
                xlog(relation_payload(3, "s", "c", b'f')),
            ],
        );
        assert!(closes.is_empty(), "{closes:?}");
        let got: Vec<(&str, Lsn, bool)> = w
            .candidates
            .iter()
            .map(|c| (c.relation.table.as_str(), c.target, c.rows))
            .collect();
        assert_eq!(
            got,
            [
                ("a", Lsn(10), true),
                ("b", Lsn(20), true),
                ("c", Lsn(20), false)
            ]
        );
    }

    #[test]
    fn the_window_closes_before_what_it_does_not_reason_about() {
        let known = HashMap::from([(9, RelationProjection::of(9, 'f', &[]))]);
        let cases: Vec<(ReplicationEvent, &str)> = vec![
            (xlog(vec![b'T', 0, 0, 0, 1]), "truncate"),
            (xlog(vec![b'Y', 0, 0, 0, 1]), "type"),
            (xlog(vec![b'O']), "origin"),
            (
                ReplicationEvent::KeepAlive {
                    wal_end: Lsn(1),
                    reply_requested: true,
                    server_time_micros: 0,
                },
                "keepalive",
            ),
            (xlog(relation_payload(1, "s", "a", b'f')), "relation_again"),
            (xlog(relation_payload(7, "s", "a", b'f')), "same_name"),
            (xlog(relation_payload(9, "s", "k", b'f')), "drift"),
        ];
        for (event, why) in cases {
            let (_, closes) = window_with(
                &known,
                &[xlog(relation_payload(1, "s", "a", b'f')), event],
            );
            assert_eq!(closes, [why]);
        }
    }

    #[test]
    fn a_keepalive_without_a_reply_request_does_not_close() {
        let known = HashMap::new();
        let (w, closes) = window_with(
            &known,
            &[
                xlog(relation_payload(1, "s", "a", b'f')),
                ReplicationEvent::KeepAlive {
                    wal_end: Lsn(1),
                    reply_requested: false,
                    server_time_micros: 0,
                },
                xlog(relation_payload(2, "s", "b", b'f')),
            ],
        );
        assert!(closes.is_empty(), "{closes:?}");
        assert_eq!(w.candidates.len(), 2);
    }

    #[test]
    fn an_identical_resend_of_a_known_relation_does_not_close() {
        let p =
            parse_relation(&relation_payload(9, "s", "k", b'f')[1..]).unwrap();
        let known = HashMap::from([(
            9,
            RelationProjection::of(9, 'f', p.columns.as_deref().unwrap()),
        )]);
        let (w, closes) = window_with(
            &known,
            &[
                xlog(relation_payload(1, "s", "a", b'f')),
                xlog(relation_payload(9, "s", "k", b'f')),
            ],
        );
        assert!(closes.is_empty(), "{closes:?}");
        assert_eq!(w.candidates.len(), 1);
        assert!(w.resends.is_empty(), "never captured: not re-proved");
    }

    fn known_of(id: u32, table: &str) -> (u32, RelationProjection) {
        let p = parse_relation(&relation_payload(id, "s", table, b'f')[1..])
            .unwrap();
        (
            id,
            RelationProjection::of(id, 'f', p.columns.as_deref().unwrap()),
        )
    }

    #[test]
    fn an_identical_resend_of_a_captured_table_joins_as_a_resend() {
        let known = HashMap::from([known_of(9, "cap9")]);
        let (w, closes) = window_with(
            &known,
            &[
                xlog(relation_payload(1, "s", "a", b'f')),
                xlog(relation_payload(9, "s", "cap9", b'f')),
            ],
        );
        assert!(closes.is_empty(), "{closes:?}");
        assert_eq!(w.candidates.len(), 1);
        let got: Vec<(u32, &str, Lsn)> = w
            .resends
            .iter()
            .map(|r| (r.relation_id, r.table.as_str(), r.target))
            .collect();
        assert_eq!(got, [(9, "cap9", Lsn(10))]);
    }

    #[test]
    fn a_second_resend_of_the_same_relation_closes() {
        let known = HashMap::from([known_of(9, "cap9")]);
        let resend = || xlog(relation_payload(9, "s", "cap9", b'f'));
        let (w, closes) = window_with(
            &known,
            &[
                xlog(relation_payload(1, "s", "a", b'f')),
                resend(),
                resend(),
            ],
        );
        assert_eq!(closes, ["relation_again"]);
        assert_eq!(w.resends.len(), 1);
    }

    #[test]
    fn resends_count_toward_the_table_bound() {
        let known: HashMap<u32, RelationProjection> = (0..WINDOW_TABLES as u32)
            .map(|i| known_of(1000 + i, &format!("cap{i}")))
            .collect();
        let mut events = vec![xlog(relation_payload(1, "s", "a", b'f'))];
        events.extend((0..WINDOW_TABLES as u32).map(|i| {
            xlog(relation_payload(1000 + i, "s", &format!("cap{i}"), b'f'))
        }));
        let (w, closes) = window_with(&known, &events);
        assert_eq!(closes, ["tables"]);
        assert_eq!(w.tables(), WINDOW_TABLES);
        assert_eq!(w.resends.len(), WINDOW_TABLES - 1);
    }

    #[test]
    fn the_window_closes_at_its_table_bound() {
        let known = HashMap::new();
        let events: Vec<ReplicationEvent> = (0..=WINDOW_TABLES as u32)
            .map(|i| xlog(relation_payload(i + 1, "s", &format!("t{i}"), b'f')))
            .collect();
        let (w, closes) = window_with(&known, &events);
        assert_eq!(closes, ["tables"]);
        assert_eq!(w.candidates.len(), WINDOW_TABLES);
    }

    fn token(pid: i32) -> StreamToken {
        StreamToken {
            slot: "s".into(),
            walsender: super::super::postgres_continuity::Walsender {
                pid,
                backend_start: "2026-12-02 10:00:00.123456+00".into(),
                application_name: "deltaforge:abc".into(),
            },
            system_identifier: 7,
            database_oid: 5,
        }
    }

    fn names(tables: &[&str]) -> Vec<(String, String)> {
        tables
            .iter()
            .map(|t| ("public".to_string(), t.to_string()))
            .collect()
    }

    /// A capture taken ahead serves a window only under the same
    /// walsender, at or past the window's target, and covering every table
    /// the window decides (it may read more).
    #[test]
    fn a_capture_ahead_serves_only_what_it_proved() {
        let ahead = names(&["a", "b", "c"]);
        let fits = |current: i32, need: u64, want: &[&str]| {
            ahead_fits(
                &token(1),
                Lsn(100),
                &ahead,
                &token(current),
                Lsn(need),
                &names(want),
            )
        };
        assert_eq!(fits(1, 100, &["a", "b", "c"]), Ok(()));
        assert_eq!(fits(1, 90, &["b"]), Ok(()), "a subset, an earlier target");
        assert_eq!(fits(2, 100, &["a"]), Err("stream_changed"));
        assert_eq!(fits(1, 101, &["a"]), Err("not_covered"), "a later target");
        assert_eq!(
            fits(1, 100, &["a", "d"]),
            Err("not_covered"),
            "a table it did not read"
        );
    }
}
