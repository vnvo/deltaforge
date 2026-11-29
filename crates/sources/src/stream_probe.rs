//! Test observability seam for replication-stream opens.
//!
//! The source must resolve and persist identity *before* it ever opens a
//! replication/binlog stream. A post-mortem count of server-side walsenders or
//! binlog-dump threads cannot prove that a stream was never opened - a buggy
//! ordering could open a stream, fail identity persistence, drop the connection,
//! and still read back zero afterwards.
//!
//! This counter is incremented in the real connect path (the same call the
//! source uses to open a stream), so a test can reset it, drive a startup fault,
//! and assert deterministically that zero streams were opened. It is always
//! compiled (the integration tests link the library without `cfg(test)`); the
//! cost is a single relaxed atomic add per real connection, negligible in
//! production.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use tokio::sync::Notify;

static STREAMS_OPENED: AtomicU64 = AtomicU64::new(0);

/// Record that a replication/binlog stream was successfully opened. Called from
/// the real connect path (Postgres `connect_replication_with_retries`, MySQL
/// `connect_binlog_with_retries`).
#[inline]
pub(crate) fn record_stream_opened() {
    STREAMS_OPENED.fetch_add(1, Ordering::SeqCst);
}

/// Total replication/binlog streams opened process-wide since start (or since
/// the last [`reset_streams_opened`]). Test seam.
pub fn streams_opened() -> u64 {
    STREAMS_OPENED.load(Ordering::SeqCst)
}

/// Reset the counter to zero. Tests call this immediately before driving a
/// source so the subsequent [`streams_opened`] reflects only that run. Because
/// the counter is process-wide, the failover suite must run single-threaded
/// (`--test-threads=1`), which it already requires.
pub fn reset_streams_opened() {
    STREAMS_OPENED.store(0, Ordering::SeqCst);
}

/// One armed hold between a PostgreSQL stream's pre-open slot proof and its
/// START_REPLICATION: `(proved, release)`.
static AFTER_SLOT_PROOF: Mutex<Option<(Arc<Notify>, Arc<Notify>)>> =
    Mutex::new(None);

/// Arm a one-shot hold in the real connect path: the next PostgreSQL stream
/// open notifies `proved` right after its pre-open slot proof passed, then
/// waits for `release` before opening the stream. Test seam: lets a test
/// change the slot exactly between the proof and START_REPLICATION.
pub fn hold_after_slot_proof() -> (Arc<Notify>, Arc<Notify>) {
    let gate = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    *AFTER_SLOT_PROOF.lock().expect("slot proof hold") = Some(gate.clone());
    gate
}

/// The hold point; a no-op unless a test armed it.
pub(crate) async fn after_slot_proof() {
    let gate = AFTER_SLOT_PROOF.lock().expect("slot proof hold").take();
    if let Some((proved, release)) = gate {
        proved.notify_one();
        release.notified().await;
    }
}

/// One armed hold at the start of a PostgreSQL catalog capture or stamp:
/// `(reached, release)`.
static IN_CATALOG_CAPTURE: Mutex<Option<(Arc<Notify>, Arc<Notify>)>> =
    Mutex::new(None);

/// Arm a one-shot hold in the real first-sight path: the next PostgreSQL
/// catalog capture (per table or batched) or stamp notifies `reached` before
/// its first statement, then waits for `release`. Test seam: lets a test
/// end the stream or the server while a capture is in flight.
pub fn hold_in_catalog_capture() -> (Arc<Notify>, Arc<Notify>) {
    let gate = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    *IN_CATALOG_CAPTURE.lock().expect("catalog capture hold") =
        Some(gate.clone());
    gate
}

/// The hold point; a no-op unless a test armed it.
pub(crate) async fn in_catalog_capture() {
    let gate = IN_CATALOG_CAPTURE
        .lock()
        .expect("catalog capture hold")
        .take();
    if let Some((reached, release)) = gate {
        reached.notify_one();
        release.notified().await;
    }
}

// ---------------------------------------------------------------------------
// Start-up capture boundary (`docs/design/startup-capture-boundary.md`): a
// hold just before a source fixes its boundary, and a failure just after the
// boundary is durable and before the stream opens. One-shot, process-wide:
// suites arming them run one pipeline at a time.
// ---------------------------------------------------------------------------

/// One armed hold before a source fixes its capture boundary:
/// `(reached, release)`.
static BEFORE_BOUNDARY: Mutex<Option<(Arc<Notify>, Arc<Notify>)>> =
    Mutex::new(None);

/// Arm a one-shot hold in the real start path: the next source start
/// notifies `reached` just before it fixes its capture boundary (MySQL: the
/// boundary read or the resume decision; PostgreSQL: the slot), then waits
/// for `release`. Returns `(reached, release)`.
pub fn hold_before_capture_boundary() -> (Arc<Notify>, Arc<Notify>) {
    let gate = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    *BEFORE_BOUNDARY.lock().expect("boundary hold") = Some(gate.clone());
    gate
}

/// The hold point; a no-op unless a test armed it.
pub(crate) async fn before_capture_boundary() {
    let gate = BEFORE_BOUNDARY.lock().expect("boundary hold").take();
    if let Some((reached, release)) = gate {
        reached.notify_one();
        release.notified().await;
    }
}

static FAIL_AFTER_BOUNDARY: AtomicBool = AtomicBool::new(false);

/// Arm a one-shot failure: the next source start fails as a lost connection
/// right after its capture boundary is durable (MySQL: the start checkpoint
/// is persisted; PostgreSQL: the slot exists), before its stream opens.
pub fn fail_after_capture_boundary() {
    FAIL_AFTER_BOUNDARY.store(true, Ordering::SeqCst);
}

/// Whether the armed failure fires here (consumed).
pub(crate) fn take_fail_after_capture_boundary() -> bool {
    FAIL_AFTER_BOUNDARY.swap(false, Ordering::SeqCst)
}

// ---------------------------------------------------------------------------
// Binlog event-boundary hooks (MySQL): after the Nth event of a kind, hold
// the source there (to kill its connection or apply backpressure for real)
// or make its next read fail as a dropped connection. Disarmed: one atomic
// load per event.
// ---------------------------------------------------------------------------

use std::sync::atomic::AtomicBool;

/// An event boundary of the binlog stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Point {
    AfterGtid,
    /// After a `BEGIN` statement (file-position mode opens transactions so).
    AfterBegin,
    AfterTableMap,
    AfterRows,
    AfterXid,
}

enum Action {
    /// The next read fails as a dropped connection.
    Disconnect,
    /// Wait for `release`.
    Hold(Arc<Notify>),
    /// Wait for `release`, then the next read fails as a dropped connection.
    HoldThenDisconnect(Arc<Notify>),
}

struct Armed {
    point: Point,
    remaining: usize,
    action: Action,
    reached: Arc<Notify>,
}

static ARMED: AtomicBool = AtomicBool::new(false);
static STATE: Mutex<Option<Armed>> = Mutex::new(None);
static DISCONNECT: AtomicBool = AtomicBool::new(false);

fn arm(point: Point, nth: usize, action: Action) -> Arc<Notify> {
    let reached = Arc::new(Notify::new());
    *STATE.lock().unwrap() = Some(Armed {
        point,
        remaining: nth.max(1),
        action,
        reached: reached.clone(),
    });
    ARMED.store(true, Ordering::SeqCst);
    reached
}

/// After the `nth` event at `point`, the source's next read fails as a
/// dropped connection. `reached` is notified when it fires.
pub fn disconnect_after(point: Point, nth: usize) -> Arc<Notify> {
    arm(point, nth, Action::Disconnect)
}

/// After the `nth` event at `point`, the source waits for `release`.
/// Returns `(reached, release)`.
pub fn hold_after(point: Point, nth: usize) -> (Arc<Notify>, Arc<Notify>) {
    let release = Arc::new(Notify::new());
    (arm(point, nth, Action::Hold(release.clone())), release)
}

/// After the `nth` event at `point`, the source waits for `release`; then
/// its next read fails as a dropped connection (a cut inside a transaction
/// even if the server already sent the rest). Returns `(reached, release)`.
pub fn hold_then_disconnect(
    point: Point,
    nth: usize,
) -> (Arc<Notify>, Arc<Notify>) {
    let release = Arc::new(Notify::new());
    (
        arm(point, nth, Action::HoldThenDisconnect(release.clone())),
        release,
    )
}

/// Disarm everything.
pub fn reset_event_hooks() {
    ARMED.store(false, Ordering::SeqCst);
    DISCONNECT.store(false, Ordering::SeqCst);
    *STATE.lock().unwrap() = None;
}

/// Called after the source handled an event at `point`.
pub(crate) async fn after(point: Point) {
    if !ARMED.load(Ordering::Relaxed) {
        return;
    }
    let fired = {
        let mut st = STATE.lock().unwrap();
        match st.as_mut() {
            Some(a) if a.point == point => {
                a.remaining -= 1;
                if a.remaining == 0 {
                    ARMED.store(false, Ordering::SeqCst);
                    st.take()
                } else {
                    None
                }
            }
            _ => None,
        }
    };
    if let Some(a) = fired {
        a.reached.notify_one();
        match a.action {
            Action::Disconnect => DISCONNECT.store(true, Ordering::SeqCst),
            Action::Hold(release) => release.notified().await,
            Action::HoldThenDisconnect(release) => {
                release.notified().await;
                DISCONNECT.store(true, Ordering::SeqCst);
            }
        }
    }
}

/// Whether the next read must fail as a dropped connection (consumed).
pub(crate) fn take_disconnect() -> bool {
    DISCONNECT.swap(false, Ordering::SeqCst)
}

/// Test-set activation-window caps: (plan bytes, plan read items, per-table
/// bytes), in place of the fixed ones.
static WINDOW_CAPS: Mutex<Option<(u64, u64, u64)>> = Mutex::new(None);

/// Set (or with `None` clear) the activation window's caps. Test seam:
/// windows of a few small tables then exercise the prefix and the
/// per-table limits.
pub fn set_window_caps(caps: Option<(u64, u64, u64)>) {
    *WINDOW_CAPS.lock().expect("window caps") = caps;
}

/// The caps a test set, if any.
pub(crate) fn window_caps() -> Option<(u64, u64, u64)> {
    *WINDOW_CAPS.lock().expect("window caps")
}

static SELECTION_CACHE_BYTES: std::sync::Mutex<Option<u64>> =
    std::sync::Mutex::new(None);

/// Set (or with `None` clear) the selection cache's byte bound for sources
/// started from here. Test seam: a small bound then exercises eviction and
/// the return of evicted tables.
pub fn set_selection_cache_bytes(bytes: Option<u64>) {
    *SELECTION_CACHE_BYTES.lock().expect("cache bytes") = bytes;
}

/// The bound a test set, if any.
pub(crate) fn selection_cache_bytes() -> Option<u64> {
    *SELECTION_CACHE_BYTES.lock().expect("cache bytes")
}

/// One batched history read of a load, as the selection cache admitted
/// it (MySQL): the tables it read, how many it cached with their versions,
/// the largest single charge it weighed (admitted or the one refused), and
/// what the load could still admit when the batch began.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HistoryBatch {
    pub read: usize,
    pub admitted: usize,
    pub largest_charge: u64,
    pub room: u64,
}

static BATCHES_ARMED: AtomicBool = AtomicBool::new(false);
static BATCHES: Mutex<Vec<HistoryBatch>> = Mutex::new(Vec::new());

/// Record (or stop recording) every batched history read, from empty.
/// Test seam: what each batch admitted, against the charges it weighed.
pub fn record_history_batches(on: bool) {
    BATCHES.lock().unwrap().clear();
    BATCHES_ARMED.store(on, Ordering::SeqCst);
}

/// The batched history reads recorded since [`record_history_batches`].
pub fn history_batches() -> Vec<HistoryBatch> {
    BATCHES.lock().unwrap().clone()
}

/// Called after a load admitted a batch. Disarmed: one atomic load.
pub(crate) fn history_batch(
    read: usize,
    admitted: usize,
    largest_charge: u64,
    room: u64,
) {
    if BATCHES_ARMED.load(Ordering::Relaxed) {
        BATCHES.lock().unwrap().push(HistoryBatch {
            read,
            admitted,
            largest_charge,
            room,
        });
    }
}

// ---------------------------------------------------------------------------
// A lagging executed set (MySQL). The two values of `SHOW BINARY LOG STATUS`
// are not read atomically: its offset can be past a transaction whose GTID
// its executed set does not contain yet. Armed, position reads keep their
// real offset and report the executed set a test fixed. Disarmed: one atomic
// load per position read.
// ---------------------------------------------------------------------------

/// Which position reads report the lagging executed set.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lag {
    /// Captures' reads lag until the first readiness read (the bounded
    /// wait before a recapture), which reads the real set and disarms the
    /// lag: the server caught up meanwhile.
    UntilWait,
    /// Captures' reads lag; readiness reads read the real set.
    Captures,
    /// Every read lags: the server never catches up.
    All,
    /// Only the FULL fallback's capture reports the lagging set (its
    /// interval proof read the real one), until the first readiness read,
    /// which disarms the lag.
    FullFallback,
}

static LAG_ARMED: AtomicBool = AtomicBool::new(false);
static LAG: Mutex<Option<(String, Lag, Arc<Notify>)>> = Mutex::new(None);

/// Arm the lag: position reads report the executed set `set`, as `lag`
/// says. The returned notify is notified at every readiness read.
pub fn lag_executed_set(set: &str, lag: Lag) -> Arc<Notify> {
    let read = Arc::new(Notify::new());
    *LAG.lock().unwrap() = Some((set.to_string(), lag, read.clone()));
    LAG_ARMED.store(true, Ordering::SeqCst);
    read
}

/// Disarm the lag.
pub fn reset_executed_set_lag() {
    LAG_ARMED.store(false, Ordering::SeqCst);
    *LAG.lock().unwrap() = None;
}

/// The executed set a capture's position read reports instead of the
/// server's, while lagging.
pub(crate) fn capture_read_lag() -> Option<String> {
    if !LAG_ARMED.load(Ordering::Relaxed) {
        return None;
    }
    LAG.lock()
        .unwrap()
        .as_ref()
        .filter(|(_, lag, _)| *lag != Lag::FullFallback)
        .map(|(set, _, _)| set.clone())
}

/// The executed set the FULL fallback's capture position reports instead
/// of the server's, while lagging ([`Lag::FullFallback`]).
pub(crate) fn full_capture_lag() -> Option<String> {
    if !LAG_ARMED.load(Ordering::Relaxed) {
        return None;
    }
    LAG.lock()
        .unwrap()
        .as_ref()
        .filter(|(_, lag, _)| *lag == Lag::FullFallback)
        .map(|(set, _, _)| set.clone())
}

/// The executed set a readiness read reports instead of the server's,
/// while lagging (notifying the test of the read).
pub(crate) fn readiness_read_lag() -> Option<String> {
    if !LAG_ARMED.load(Ordering::Relaxed) {
        return None;
    }
    let mut lag = LAG.lock().unwrap();
    let (set, mode, read) = lag.as_ref()?;
    read.notify_one();
    match mode {
        Lag::All => Some(set.clone()),
        Lag::Captures => None,
        Lag::UntilWait | Lag::FullFallback => {
            LAG_ARMED.store(false, Ordering::SeqCst);
            *lag = None;
            None
        }
    }
}
