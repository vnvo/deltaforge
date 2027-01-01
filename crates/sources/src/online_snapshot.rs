//! Online snapshot copies, engine-neutral.
//!
//! Each table of a copy (a snapshot generation's plan, or a table job's
//! tables) is read in key-ordered chunks while the change stream runs, each
//! chunk in its own short read-only transaction on a lane's reader
//! connection. Before a chunk is asked for, its window opens on the table:
//! from then on the stream records, per transaction, the keys it changed
//! there. A chunk read carries its view (what its read could see) and its
//! bound `H` (a stream position every transaction the read could see is at
//! or before). It is emitted once the stream stands at a transaction
//! boundary past `H`, without the rows whose keys a transaction its view
//! did not see changed: their own events carry the newer state. A chunk is
//! read only once everything the stream received before it was asked for
//! is visible to the read (a transaction can be sent before it is visible,
//! and its keys were recorded in no window). So a consumer never sees a key
//! go back to an older state.
//!
//! An engine ([`Engine`]) gives the transaction identity, the view and its
//! visibility rule, stream positions, its reader and its position marks;
//! the replication loop ([`Stream`]) gives the stream's position and the
//! output. Lanes, the cursor, the window bookkeeping, the emit hold and the
//! copy's end are here.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt::{Debug, Display};
use std::future::Future;
use std::hash::Hash;
use std::sync::Arc;
use std::time::SystemTime;

use anyhow::{Context, anyhow};
use deltaforge_core::op_trace::LongOp;
use deltaforge_core::{
    Barrier, BarrierKind, CheckpointMeta, Event, SourceBoundary, SourceError,
    SourceItem,
};
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

use crate::snapshot_generation::PersistedLineage;
use crate::snapshot_position::{ChunkCursor, LaneCursor};
use crate::snapshot_queue::{PlanItem, QueueStore, State, Stored};

/// A key column of a plan item's identity (only its name is read here):
/// an object with its name (PostgreSQL) or the name alone (MySQL).
#[derive(serde::Deserialize)]
#[serde(untagged)]
enum KeyColumn {
    Spec { name: String },
    Name(String),
}

impl KeyColumn {
    fn name(self) -> String {
        match self {
            KeyColumn::Spec { name } | KeyColumn::Name(name) => name,
        }
    }
}

/// One key: each key column's value as text (`None`: NULL).
pub(crate) type Key = Vec<Option<String>>;

/// How often one chunk is read again in a row before a warning.
const RETRY_WARN_EVERY: u64 = 20;

/// Consecutive reader failures before the source stops.
const MAX_READER_FAILURES: u32 = 10;

/// What an engine gives an online copy.
pub(crate) trait Engine: Sized + Send + Sync + 'static {
    /// The source kind (`deltaforge.source` of its traces).
    const SOURCE: &'static str;
    /// A decoded transaction's identity.
    type Tx: Clone + Eq + Hash + Debug + Send + Sync;
    /// What one chunk's read could see.
    type View: Clone + Debug + Send + Sync;
    /// A stream position.
    type Pos: Clone + Debug + Display + Send + Sync;
    /// A generation's anchor.
    type Anchor: Clone + Send + Sync;
    /// What a lane's reader task needs.
    type Reader: Clone + Send + 'static;
    /// What the stream received before a chunk was asked for: the chunk is
    /// read only once all of it is visible (a transaction is sent before it
    /// is visible, and its keys were not recorded in the chunk's window).
    type Seen: Clone + Send + 'static;

    /// Whether transaction `tx`, decoded by the stream, is visible in
    /// `view` (its effects are in the chunk).
    fn visible(view: &Self::View, tx: &Self::Tx) -> bool;

    /// Whether the stream at `pos` has passed `bound`.
    fn passed(pos: &Self::Pos, bound: &Self::Pos) -> bool;

    /// Start a lane's reader: it answers `requests` on `results` until the
    /// driver goes away.
    fn spawn_reader(
        reader: Self::Reader,
        requests: mpsc::Receiver<ChunkRequest<Self>>,
        results: mpsc::Sender<ChunkResult<Self>>,
    ) -> tokio::task::JoinHandle<()>;

    /// The progress members every position carries while the copy runs
    /// (`done`: a job's last position).
    fn members(
        mark: Mark<'_, Self>,
        seq: u64,
        cursor: ChunkCursor,
        done: bool,
    ) -> Arc<str>;

    /// The durable watermark of a position at `pos` of the copy (`None`:
    /// the engine has no durable watermarks yet).
    fn watermark(
        lineage: &PersistedLineage,
        mark: Mark<'_, Self>,
        pos: &Self::Pos,
        seq: u64,
        completed: bool,
    ) -> Option<Arc<[u8]>>;
}

/// Whose copy a position marks.
pub(crate) enum Mark<'a, E: Engine> {
    Generation {
        chain: &'a str,
        generation: u64,
        anchor: &'a E::Anchor,
    },
    Job {
        id: u64,
        /// The copy stopped early on a cancel.
        cancelled: bool,
    },
}

/// What the replication loop gives a copy.
pub(crate) trait Stream<E: Engine>: Send {
    fn source_id(&self) -> &str;
    fn pipeline(&self) -> &str;
    /// Whether the stream stands at a transaction boundary (everything
    /// received already handed over).
    fn at_tx_boundary(&self) -> bool;
    /// Where the stream stands: everything up to it was received.
    fn position(&self) -> E::Pos;
    /// What the stream received that a chunk asked for now must see.
    fn seen(&self) -> E::Seen;
    /// The stream resumes at `pos` (everything up to it was received).
    fn received(&mut self, pos: &E::Pos);
    /// The progress members positions carry from now on (`None`: none).
    fn set_progress(&mut self, members: Option<Arc<str>>);
    /// The checkpoint of a position at `pos` (with the current progress).
    fn checkpoint_at(&self, pos: &E::Pos) -> CheckpointMeta;
    /// The checkpoint that completes generation `generation` of `chain`
    /// at `pos`.
    fn completing(
        &self,
        pos: &E::Pos,
        generation: u64,
        chain: &str,
    ) -> CheckpointMeta;
    /// The commit version of a chunk's rows emitted at `pos` (a boundary
    /// past the chunk's bound): not below any transaction handed over
    /// before, and below every transaction committed after (see
    /// `SourcePosition::commit_version`).
    fn commit_version(&mut self, pos: &E::Pos) -> u64;
    /// Hand `item` to the coordinator (`Err`: the output closed).
    fn send(
        &mut self,
        item: SourceItem,
    ) -> impl Future<Output = Result<(), ()>> + Send;
    /// Whether a chunk may be asked for now (`false`: the copy waits, and
    /// the stream drives it again later).
    fn chunks_allowed(&self) -> bool {
        true
    }
    /// A chunk's window just opened: record in it what the stream received
    /// before that the chunk's read may not show (an engine whose views
    /// cannot be placed exactly in the stream).
    fn open_window(&mut self, _window: &mut Window<E>) {}
}

// ============================================================================
// The window
// ============================================================================

/// What the stream changed in one table while a chunk of it was open.
#[derive(Debug)]
pub(crate) struct Window<E: Engine> {
    id: u64,
    schema: String,
    table: String,
    key_cols: Vec<String>,
    /// Per transaction: the keys it changed (`None`: it changed the table
    /// without a usable key).
    touched: HashMap<E::Tx, Option<HashSet<Key>>>,
    recorded: usize,
    max_keys: usize,
    /// More keys than `max_keys`, or a change outside any transaction.
    unusable: bool,
    /// Once the chunk was read: transactions visible to it are not recorded.
    view: Option<E::View>,
}

impl<E: Engine> Window<E> {
    pub(crate) fn new(
        id: u64,
        schema: &str,
        table: &str,
        key_cols: Vec<String>,
        max_keys: usize,
    ) -> Self {
        Self {
            id,
            schema: schema.to_string(),
            table: table.to_string(),
            key_cols,
            touched: HashMap::new(),
            recorded: 0,
            max_keys,
            unusable: false,
            view: None,
        }
    }

    fn is(&self, schema: &str, table: &str) -> bool {
        self.schema == schema && self.table == table
    }

    /// The table's database (schema).
    pub(crate) fn schema(&self) -> &str {
        &self.schema
    }

    /// The table's name.
    pub(crate) fn table(&self) -> &str {
        &self.table
    }

    /// The table's key columns, in key order.
    pub(crate) fn key_cols(&self) -> &[String] {
        &self.key_cols
    }

    /// Transaction `tx` changed `key` (`None`: without a usable key).
    pub(crate) fn note(&mut self, tx: Option<E::Tx>, key: Option<Key>) {
        let Some(tx) = tx else {
            self.unusable = true;
            return;
        };
        if self.view.as_ref().is_some_and(|v| E::visible(v, &tx)) {
            return;
        }
        let entry = self
            .touched
            .entry(tx)
            .or_insert_with(|| Some(HashSet::new()));
        match (entry, key) {
            (Some(keys), Some(key)) => {
                if keys.insert(key) {
                    self.recorded += 1;
                    if self.recorded > self.max_keys {
                        self.unusable = true;
                    }
                }
            }
            (entry, None) => *entry = None,
            (None, Some(_)) => {}
        }
    }

    /// The chunk was read with `view`: forget what it already shows.
    pub(crate) fn read_with(&mut self, view: &E::View) {
        self.touched.retain(|tx, _| !E::visible(view, tx));
        self.view = Some(view.clone());
    }

    /// Which of the chunk's rows (by key, in order) may be emitted: `None`
    /// when the chunk cannot be kept and is read again.
    pub(crate) fn keep(
        &self,
        view: &E::View,
        keys: &[Key],
    ) -> Option<Vec<bool>> {
        if self.unusable {
            return None;
        }
        let mut dropped: HashSet<&Key> = HashSet::new();
        for (tx, changed) in &self.touched {
            if E::visible(view, tx) {
                continue;
            }
            dropped.extend(changed.as_ref()?.iter());
        }
        Some(keys.iter().map(|k| !dropped.contains(k)).collect())
    }
}

// ============================================================================
// Reader requests and results
// ============================================================================

/// One chunk to read.
pub(crate) struct ChunkRequest<E: Engine> {
    pub id: u64,
    pub item: PlanItem,
    pub after: Option<Key>,
    pub limit: usize,
    /// Read only once all of it is visible.
    pub seen: E::Seen,
}

/// What a reader answered.
pub(crate) struct ChunkResult<E: Engine> {
    pub id: u64,
    pub outcome: Result<ChunkRead<E>, anyhow::Error>,
}

/// One chunk, read.
pub(crate) struct ChunkRead<E: Engine> {
    pub rows: Vec<Event>,
    pub keys: Vec<Key>,
    /// What the read could see.
    pub view: E::View,
    /// Every transaction the read could see is at or before it.
    pub h: E::Pos,
    /// The key of the last row read (`None`: no row).
    pub last: Option<Key>,
    /// Fewer rows than asked: the table's end.
    pub end: bool,
}

/// What a failed read means for the copy.
pub(crate) enum ReadFailure {
    /// A classified failure (an incident, such as a value its type cannot
    /// decode): reading again meets it again, so the source stops with it.
    Stop(SourceError),
    /// Anything else (a lost connection, a statement error): read again.
    Retry(String),
}

pub(crate) fn read_failure(e: anyhow::Error) -> ReadFailure {
    match e.downcast::<SourceError>() {
        Ok(e) => ReadFailure::Stop(e),
        Err(e) => ReadFailure::Retry(format!("{e:#}")),
    }
}

// ============================================================================
// The driver
// ============================================================================

enum Phase<E: Engine> {
    /// No chunk asked for.
    Idle,
    /// A chunk asked for; its window open.
    Waiting(Window<E>),
    /// A chunk read; emitted once the stream passes its `H`.
    Ready(Window<E>, ChunkRead<E>),
}

/// Whose copy a driver runs.
pub(crate) enum Owner<E: Engine> {
    /// A snapshot generation: its durable plan (paged), its control record
    /// and its terminal.
    Generation {
        queue: QueueStore,
        chain: String,
        generation: u64,
        anchor: E::Anchor,
        /// Run once the rows are produced and the terminal is sent (the
        /// completion watch).
        on_terminal: Box<dyn FnOnce() + Send>,
    },
    /// A table job: its prepared items (in key order) and its record.
    Job {
        jobs: crate::snapshot_jobs::JobStore,
        id: u64,
        items: Vec<(String, PlanItem)>,
    },
}

/// A driver's owner, as it runs.
enum Copy<E: Engine> {
    Generation {
        queue: QueueStore,
        chain: String,
        generation: u64,
        anchor: E::Anchor,
        /// Behind a mutex only so the driver is `Sync`.
        on_terminal: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>,
        /// The plan items after `issued` (paged).
        pending: VecDeque<(String, PlanItem)>,
        page_after: Option<String>,
        pages_done: bool,
    },
    Job {
        jobs: crate::snapshot_jobs::JobStore,
        id: u64,
        items: Vec<(String, PlanItem)>,
        /// The index of the next item to take.
        next: usize,
        /// Cancel was asked: the copy stops.
        cancelled: bool,
    },
}

/// What the driver starts from.
pub(crate) struct ChunkedStart<E: Engine> {
    pub owner: Owner<E>,
    pub run: String,
    pub lineage: PersistedLineage,
    pub cursor: ChunkCursor,
    pub seq: u64,
    /// No chunk is emitted before the stream reaches it.
    pub hold: E::Pos,
    pub chunk_size: usize,
    pub max_window_keys: usize,
    pub page_size: usize,
    /// The most tables copied at once (each its own reader connection).
    pub lanes: usize,
    pub reader: E::Reader,
    /// Held while the copy reads (its connections).
    pub permits: Arc<crate::snapshot_permits::SnapshotPermits>,
}

/// The table a lane copies.
struct Work<E: Engine> {
    key: String,
    item: PlanItem,
    /// The last key emitted (`None`: none yet).
    after: Option<Key>,
    phase: Phase<E>,
    /// The table's trace (`None`: not started; started with its first
    /// chunk).
    op: Option<LongOp>,
    /// When the chunk being read was first asked for (traced only).
    chunk_started: Option<SystemTime>,
    /// Rows emitted and chunks read again (traced only).
    copied: u64,
    retries: u64,
}

/// One lane: its reader (own connection) and the table it copies.
struct Lane<E: Engine> {
    requests: mpsc::Sender<ChunkRequest<E>>,
    reader: tokio::task::JoinHandle<()>,
    /// The connection permit of a lane above the first.
    _permit: Option<crate::snapshot_permits::ExtraPermit>,
    work: Option<Work<E>>,
}

/// A running online copy (a generation or a table job), driven by the
/// replication loop.
pub(crate) struct ChunkDriver<E: Engine> {
    copy: Copy<E>,
    run: String,
    lineage: PersistedLineage,
    /// The key of the last plan item a lane took.
    issued: Option<String>,
    seq: u64,
    hold: E::Pos,
    chunk_size: usize,
    max_window_keys: usize,
    page_size: usize,
    max_lanes: usize,
    template: E::Reader,
    results: mpsc::Sender<ChunkResult<E>>,
    next_id: u64,
    lanes: Vec<Lane<E>>,
    /// Items the cursor shows in progress, taken before the plan's next.
    resumed: VecDeque<(String, Option<Key>)>,
    retries: u64,
    reader_failures: u32,
    permits: Arc<crate::snapshot_permits::SnapshotPermits>,
    rows: u64,
    /// The publish order of the last chunk that carried rows (`0`: none).
    rows_seq: u64,
    done: bool,
}

impl<E: Engine> Drop for ChunkDriver<E> {
    fn drop(&mut self) {
        for lane in &self.lanes {
            lane.reader.abort();
        }
    }
}

impl<E: Engine> ChunkDriver<E> {
    /// Start the first lane's reader; the results of every lane come on
    /// the returned receiver, which the replication loop hands to
    /// [`accept`].
    pub(crate) fn start(
        s: ChunkedStart<E>,
    ) -> anyhow::Result<(Self, mpsc::Receiver<ChunkResult<E>>)> {
        let issued = s.cursor.issued.clone();
        let copy = match s.owner {
            Owner::Generation {
                queue,
                chain,
                generation,
                anchor,
                on_terminal,
            } => Copy::Generation {
                page_after: issued
                    .as_deref()
                    .map(|k| queue.items_after(generation, k)),
                queue,
                chain,
                generation,
                anchor,
                on_terminal: std::sync::Mutex::new(Some(on_terminal)),
                pending: VecDeque::new(),
                pages_done: false,
            },
            Owner::Job { jobs, id, items } => Copy::Job {
                next: items.partition_point(|(k, _)| {
                    issued.as_deref().is_some_and(|i| k.as_str() <= i)
                }),
                jobs,
                id,
                items,
                cancelled: false,
            },
        };
        let max_lanes = s.lanes.max(1);
        let (res_tx, res_rx) = mpsc::channel(max_lanes);
        let resumed = s
            .cursor
            .lanes
            .into_iter()
            .map(|l| (l.item, l.after))
            .collect();
        let mut d = Self {
            copy,
            run: s.run,
            lineage: s.lineage,
            issued,
            seq: s.seq,
            hold: s.hold,
            chunk_size: s.chunk_size.max(1),
            max_window_keys: s.max_window_keys.max(1),
            page_size: s.page_size.max(1),
            max_lanes,
            template: s.reader,
            results: res_tx,
            next_id: 0,
            lanes: Vec::new(),
            resumed,
            retries: 0,
            reader_failures: 0,
            permits: s.permits,
            rows: 0,
            rows_seq: 0,
            done: false,
        };
        // The first lane reads on the base connections.
        d.open_lane(None);
        Ok((d, res_rx))
    }

    fn open_lane(
        &mut self,
        permit: Option<crate::snapshot_permits::ExtraPermit>,
    ) {
        let (req_tx, req_rx) = mpsc::channel(1);
        let reader = E::spawn_reader(
            self.template.clone(),
            req_rx,
            self.results.clone(),
        );
        self.lanes.push(Lane {
            requests: req_tx,
            reader,
            _permit: permit,
            work: None,
        });
    }

    /// Whether the copy ended (its last position sent).
    pub(crate) fn is_done(&self) -> bool {
        self.done
    }

    /// The open window on `schema.table`, if a lane copies it.
    pub(crate) fn window_on(
        &mut self,
        schema: &str,
        table: &str,
    ) -> Option<&mut Window<E>> {
        self.lanes
            .iter_mut()
            .find_map(|l| match l.work.as_mut()?.phase {
                Phase::Waiting(ref mut w) | Phase::Ready(ref mut w, _)
                    if w.is(schema, table) =>
                {
                    Some(w)
                }
                _ => None,
            })
    }

    /// Every open window.
    pub(crate) fn windows(&mut self) -> impl Iterator<Item = &mut Window<E>> {
        self.lanes
            .iter_mut()
            .filter_map(|l| match l.work.as_mut()?.phase {
                Phase::Waiting(ref mut w) | Phase::Ready(ref mut w, _) => {
                    Some(w)
                }
                Phase::Idle => None,
            })
    }

    /// The copy's cursor: the last item taken and each lane's progress.
    fn cursor(&self) -> ChunkCursor {
        let mut lanes: Vec<LaneCursor> = self
            .lanes
            .iter()
            .filter_map(|l| l.work.as_ref())
            .map(|w| LaneCursor {
                item: w.key.clone(),
                after: w.after.clone(),
            })
            .collect();
        lanes.sort_by(|a, b| a.item.cmp(&b.item));
        ChunkCursor {
            issued: self.issued.clone(),
            lanes,
        }
    }

    fn mark(&self) -> Mark<'_, E> {
        match &self.copy {
            Copy::Generation {
                chain,
                generation,
                anchor,
                ..
            } => Mark::Generation {
                chain,
                generation: *generation,
                anchor,
            },
            Copy::Job { id, cancelled, .. } => Mark::Job {
                id: *id,
                cancelled: *cancelled,
            },
        }
    }

    /// The progress members every position carries while the copy runs.
    pub(crate) fn members(&self) -> Arc<str> {
        self.members_done(false)
    }

    fn members_done(&self, done: bool) -> Arc<str> {
        E::members(self.mark(), self.seq, self.cursor(), done)
    }

    /// The watermark of a position at `pos` of this copy.
    pub(crate) fn watermark(
        &self,
        pos: &E::Pos,
        completed: bool,
    ) -> Option<Arc<[u8]>> {
        self.watermark_at(pos, self.seq, completed)
    }

    fn watermark_at(
        &self,
        pos: &E::Pos,
        seq: u64,
        completed: bool,
    ) -> Option<Arc<[u8]>> {
        E::watermark(&self.lineage, self.mark(), pos, seq, completed)
    }

    /// Whether an item waits for a lane (a plan page is read if needed).
    async fn has_next(&mut self) -> anyhow::Result<bool> {
        if !self.resumed.is_empty() {
            return Ok(true);
        }
        match &mut self.copy {
            Copy::Generation {
                queue,
                generation,
                pending,
                page_after,
                pages_done,
                ..
            } => {
                if pending.is_empty() && !*pages_done {
                    let (items, next) = queue
                        .items_page(
                            *generation,
                            page_after.as_deref(),
                            self.page_size,
                        )
                        .await?;
                    *pages_done = next.is_none() || items.is_empty();
                    *page_after = next;
                    pending.extend(items);
                }
                Ok(!pending.is_empty())
            }
            Copy::Job {
                items,
                next,
                cancelled,
                ..
            } => Ok(!*cancelled && *next < items.len()),
        }
    }

    /// The next item for a lane: a resumed one first, then the plan's.
    async fn next_item(&mut self) -> anyhow::Result<Option<Work<E>>> {
        if !self.has_next().await? {
            return Ok(None);
        }
        let (key, item, after) = match self.resumed.pop_front() {
            Some((key, after)) => {
                let item = match &self.copy {
                    Copy::Generation { queue, .. } => queue.item(&key).await?,
                    Copy::Job { items, .. } => items
                        .binary_search_by(|(k, _)| k.as_str().cmp(&key))
                        .ok()
                        .map(|i| items[i].1.clone()),
                };
                let item = item.ok_or_else(|| {
                    anyhow!("the plan item {key} of the cursor is gone")
                })?;
                (key, item, after)
            }
            None => {
                let (key, item) = match &mut self.copy {
                    Copy::Generation { pending, .. } => {
                        pending.pop_front().expect("has next")
                    }
                    Copy::Job { items, next, .. } => {
                        *next += 1;
                        items[*next - 1].clone()
                    }
                };
                (key, item, None)
            }
        };
        if self.issued.as_deref().is_none_or(|i| i < key.as_str()) {
            self.issued = Some(key.clone());
        }
        Ok(Some(Work {
            key,
            item,
            after,
            phase: Phase::Idle,
            op: None,
            chunk_started: None,
            copied: 0,
            retries: 0,
        }))
    }

    /// Give every free lane an item, opening lanes while items wait and a
    /// connection is free. `true`: the cursor changed.
    async fn assign(&mut self) -> anyhow::Result<bool> {
        let mut changed = false;
        loop {
            let lane = match self.lanes.iter().position(|l| l.work.is_none()) {
                Some(i) => i,
                None if self.lanes.len() < self.max_lanes
                    && self.has_next().await? =>
                {
                    match self.permits.try_extra() {
                        Some(p) => {
                            self.open_lane(Some(p));
                            self.lanes.len() - 1
                        }
                        None => return Ok(changed),
                    }
                }
                None => return Ok(changed),
            };
            match self.next_item().await? {
                Some(work) => {
                    self.lanes[lane].work = Some(work);
                    changed = true;
                }
                None => return Ok(changed),
            }
        }
    }

    /// Ask for lane `i`'s next chunk, opening its window first.
    fn request(&mut self, i: usize, seen: E::Seen) -> anyhow::Result<()> {
        let (item, after) = {
            let w = self.lanes[i].work.as_mut().expect("a lane with work");
            if w.chunk_started.is_none() {
                w.chunk_started = w.op.as_ref().and_then(LongOp::now);
            }
            (w.item.clone(), w.after.clone())
        };
        let identity: Vec<KeyColumn> =
            serde_json::from_value(item.identity.clone())
                .context("the plan item's identity columns")?;
        self.next_id += 1;
        let window = Window::new(
            self.next_id,
            &item.qualifier,
            &item.table,
            identity.into_iter().map(KeyColumn::name).collect(),
            self.max_window_keys,
        );
        let req = ChunkRequest {
            id: self.next_id,
            after,
            item,
            limit: self.chunk_size,
            seen,
        };
        match self.lanes[i].requests.try_send(req) {
            Ok(()) => {
                self.lanes[i].work.as_mut().expect("work").phase =
                    Phase::Waiting(window);
                Ok(())
            }
            // The reader still has an earlier (stale) request: asked again
            // at the next step.
            Err(mpsc::error::TrySendError::Full(_)) => Ok(()),
            Err(mpsc::error::TrySendError::Closed(_)) => {
                Err(anyhow!("the chunk reader stopped"))
            }
        }
    }

    /// A reconnect: every open chunk is read again (its result, if any, is
    /// stale by its id).
    pub(crate) fn discard(&mut self) {
        for lane in &mut self.lanes {
            if let Some(w) = lane.work.as_mut()
                && !matches!(w.phase, Phase::Idle)
            {
                self.retries += 1;
                w.phase = Phase::Idle;
            }
        }
    }

    /// Every item copied: no lane has work and no item waits.
    async fn copied(&mut self) -> anyhow::Result<bool> {
        Ok(self.lanes.iter().all(|l| l.work.is_none())
            && !self.has_next().await?)
    }
}

/// The next reader result, if a copy runs (never otherwise).
pub(crate) async fn recv<E: Engine>(
    rx: &mut Option<mpsc::Receiver<ChunkResult<E>>>,
) -> Option<ChunkResult<E>> {
    match rx {
        Some(rx) => rx.recv().await,
        None => std::future::pending().await,
    }
}

fn fail(e: impl std::fmt::Display) -> SourceError {
    SourceError::Other(anyhow!("online snapshot: {e}"))
}

/// A reader result: the awaited chunk becomes ready (or is asked again);
/// a stale one is ignored. The caller then drives the copy ([`drive`]).
pub(crate) fn accept<E: Engine>(
    d: &mut ChunkDriver<E>,
    source_id: &str,
    result: ChunkResult<E>,
) -> Result<(), SourceError> {
    let waiting = d.lanes.iter_mut().filter_map(|l| l.work.as_mut()).find(
        |w| matches!(&w.phase, Phase::Waiting(window) if window.id == result.id),
    );
    let Some(work) = waiting else {
        return Ok(());
    };
    let Phase::Waiting(mut window) =
        std::mem::replace(&mut work.phase, Phase::Idle)
    else {
        unreachable!("matched above");
    };
    match result.outcome {
        Ok(read) => {
            debug!(
                source_id = %source_id,
                table = %format!("{}.{}", window.schema, window.table),
                rows = read.rows.len(),
                h = %read.h,
                end = read.end,
                "chunk read"
            );
            d.reader_failures = 0;
            window.read_with(&read.view);
            work.phase = Phase::Ready(window, read);
        }
        Err(e) => {
            let e = match read_failure(e) {
                ReadFailure::Stop(e) => {
                    if let Some(op) = &work.op {
                        op.end_err(&e);
                    }
                    return Err(e);
                }
                ReadFailure::Retry(e) => e,
            };
            d.reader_failures += 1;
            if d.reader_failures >= MAX_READER_FAILURES {
                return Err(fail(format!(
                    "the chunk reader failed {} times in a row: {e}",
                    d.reader_failures
                )));
            }
            warn!(
                source_id = %source_id,
                error = %e,
                "chunk read failed; reading it again"
            );
        }
    }
    Ok(())
}

/// Drive the copy: give free lanes their tables, ask for a chunk in every
/// lane without one open, emit read chunks once the stream passed them,
/// finish after the last. Emits and finishes only at a transaction
/// boundary.
pub(crate) async fn drive<E: Engine, S: Stream<E>>(
    d: &mut ChunkDriver<E>,
    s: &mut S,
) -> Result<(), SourceError> {
    loop {
        if d.assign().await.map_err(fail)? {
            s.set_progress(Some(d.members()));
        }
        for i in 0..d.lanes.len() {
            if !s.chunks_allowed() {
                break;
            }
            if let Some(w) = d.lanes[i]
                .work
                .as_mut()
                .filter(|w| matches!(w.phase, Phase::Idle))
            {
                w.op.get_or_insert_with(|| {
                    crate::op_traces::snapshot_table(
                        s.pipeline(),
                        E::SOURCE,
                        &format!("{}.{}", w.item.qualifier, w.item.table),
                        crate::op_traces::ONLINE,
                    )
                });
                d.request(i, s.seen()).map_err(fail)?;
                // The reader's answer is taken by this loop later, so the
                // window holds this before the chunk is accepted.
                if let Some(Phase::Waiting(window)) =
                    d.lanes[i].work.as_mut().map(|w| &mut w.phase)
                {
                    s.open_window(window);
                }
            }
        }
        if !s.at_tx_boundary() {
            return Ok(());
        }
        let pos = s.position();
        let mut emitted = false;
        for i in 0..d.lanes.len() {
            let passed = matches!(
                d.lanes[i].work.as_ref().map(|w| &w.phase),
                Some(Phase::Ready(_, read))
                    if E::passed(&pos, &read.h) && E::passed(&pos, &d.hold)
            );
            if !passed {
                continue;
            }
            let work = d.lanes[i].work.as_mut().expect("ready");
            let Phase::Ready(window, read) =
                std::mem::replace(&mut work.phase, Phase::Idle)
            else {
                unreachable!("matched above");
            };
            emit(d, s, i, &pos, &window, read).await?;
            emitted = true;
        }
        if emitted {
            continue;
        }
        if d.copied().await.map_err(fail)? {
            return finish(d, s).await;
        }
        return Ok(());
    }
}

/// The copy must still be this run's: a generation's control record shows
/// it running under this run; a job's record shows it running under this
/// run and not cancelled (`false`: cancelled or taken over, the job stops).
async fn check_owner<E: Engine>(
    d: &mut ChunkDriver<E>,
) -> Result<bool, SourceError> {
    let run = d.run.clone();
    match &mut d.copy {
        Copy::Generation {
            queue,
            chain,
            generation,
            ..
        } => match queue.read().await {
            Ok(Some(Stored::Current { control, .. }))
                if control.snapshot_chain == *chain
                    && control.generation == *generation
                    && control.run.as_deref() == Some(run.as_str())
                    && control.blocked.is_none()
                    && control.state == State::Running =>
            {
                Ok(true)
            }
            Ok(other) => Err(SourceError::Incompatible {
                details: format!(
                    "snapshot generation {generation} is no longer this \
                     run's: {other:?}"
                )
                .into(),
            }),
            Err(e) => {
                Err(fail(format!("read the snapshot control record: {e}")))
            }
        },
        Copy::Job {
            jobs,
            id,
            cancelled,
            ..
        } => match jobs.get(*id).await {
            Ok(Some((_, r)))
                if r.state == crate::snapshot_jobs::JobState::Running
                    && r.run.as_deref() == Some(run.as_str())
                    && !r.cancel_requested =>
            {
                Ok(true)
            }
            Ok(_) => {
                *cancelled = true;
                Ok(false)
            }
            Err(e) => Err(fail(format!("read snapshot job {id}: {e}"))),
        },
    }
}

/// Emit lane `lane`'s chunk, read and passed by the stream at `pos`.
async fn emit<E: Engine, S: Stream<E>>(
    d: &mut ChunkDriver<E>,
    s: &mut S,
    lane: usize,
    pos: &E::Pos,
    window: &Window<E>,
    read: ChunkRead<E>,
) -> Result<(), SourceError> {
    let table = format!("{}.{}", window.schema, window.table);
    let Some(keep) = window.keep(&read.view, &read.keys) else {
        d.retries += 1;
        if let Some(w) = d.lanes[lane].work.as_mut() {
            w.retries += 1;
        }
        if d.retries.is_multiple_of(RETRY_WARN_EVERY) {
            warn!(
                source_id = %s.source_id(),
                table = %table,
                retries = d.retries,
                "chunk changed while it was read; reading it again"
            );
        }
        metrics::counter!(
            "deltaforge_snapshot_chunk_retries_total",
            "pipeline" => s.pipeline().to_string(),
            "source" => s.source_id().to_string(),
        )
        .increment(1);
        return Ok(());
    };
    if !check_owner(d).await? {
        // Cancelled: no more chunks of any table.
        for lane in &mut d.lanes {
            lane.work = None;
        }
        return Ok(());
    }
    // Everything up to `pos` was received (a keepalive's position at a
    // boundary): the stream resumes there.
    s.received(pos);
    d.seq += 1;
    let traced = {
        let work = d.lanes[lane].work.as_mut().expect("a lane with work");
        if read.last.is_some() {
            work.after = read.last.clone();
        }
        work.op.clone().filter(LongOp::is_on).map(|op| {
            work.copied += keep.iter().filter(|k| **k).count() as u64;
            (op, work.chunk_started.take(), work.copied, work.retries)
        })
    };
    if read.end {
        d.lanes[lane].work = None;
    }
    s.set_progress(Some(d.members()));
    let boundary = SourceBoundary {
        checkpoint: s.checkpoint_at(pos),
        durable_watermark: d.watermark(pos, false),
    };
    let version = s.commit_version(pos);
    let mut rows: Vec<Event> = read
        .rows
        .into_iter()
        .zip(keep)
        .filter_map(|(ev, k)| k.then_some(ev))
        .map(|mut ev| {
            ev.source.position.commit_version = Some(version);
            ev
        })
        .collect();
    let kept = rows.len() as u64;
    match rows.pop() {
        None => s.send(SourceItem::Boundary { boundary }).await,
        Some(mut last) => {
            last.set_boundary(boundary);
            let mut r = Ok(());
            for ev in rows {
                r = s.send(SourceItem::event(ev)).await;
                if r.is_err() {
                    break;
                }
            }
            if r.is_ok() {
                r = s.send(SourceItem::event(last)).await;
            }
            r
        }
    }
    .map_err(|_| fail("the output channel closed"))?;
    d.rows += kept;
    if kept > 0 {
        d.rows_seq = d.seq;
    }
    let pipeline = s.pipeline().to_string();
    metrics::counter!(
        "deltaforge_snapshot_rows_total",
        deltaforge_core::table_metrics::with_table(
            vec![metrics::Label::new("pipeline", pipeline.clone())],
            deltaforge_core::table_metrics::for_pipeline(&pipeline)
                .label(&table)
                .as_ref(),
        )
    )
    .increment(kept);
    if let Some((op, started, copied, retries)) = traced {
        crate::op_traces::chunk(&op, started, kept as usize);
        if read.end {
            op.attr("deltaforge.rows", copied);
            op.attr("deltaforge.snapshot.chunk_retries", retries);
            op.end_ok();
        }
    }
    if read.end {
        info!(
            source_id = %s.source_id(),
            table = %table,
            "snapshot table copied"
        );
    }
    Ok(())
}

/// Every item read (or a job cancelled): the copy's end.
async fn finish<E: Engine, S: Stream<E>>(
    d: &mut ChunkDriver<E>,
    s: &mut S,
) -> Result<(), SourceError> {
    match d.copy {
        Copy::Generation { .. } => finish_generation(d, s).await,
        Copy::Job { .. } => finish_job(d, s).await,
    }
}

/// A table job's end: its done mark at the stream's position (positions at
/// that position after its chunks), then its record `copied` (or
/// `cancelled`); the sinks taking the mark make it `done`.
async fn finish_job<E: Engine, S: Stream<E>>(
    d: &mut ChunkDriver<E>,
    s: &mut S,
) -> Result<(), SourceError> {
    let Copy::Job {
        jobs,
        id,
        cancelled,
        ..
    } = &d.copy
    else {
        unreachable!("a job's driver");
    };
    let (jobs, id, cancelled) = (jobs.clone(), *id, *cancelled);
    let pos = s.position();
    s.received(&pos);
    s.set_progress(Some(d.members_done(true)));
    let boundary = SourceBoundary {
        checkpoint: s.checkpoint_at(&pos),
        durable_watermark: d.watermark_at(&pos, d.seq, true),
    };
    s.send(SourceItem::Boundary { boundary })
        .await
        .map_err(|_| fail("the output channel closed"))?;
    let rows = d.rows;
    // A row-less boundary need not reach a sink: a sink took the job once
    // it holds its last chunk with rows.
    let seq = d.rows_seq;
    let run = d.run.clone();
    jobs.update(id, |r| {
        if r.run.as_deref() != Some(run.as_str()) {
            return Err(crate::snapshot_jobs::JobError::State {
                id,
                state: r.state,
                what: "is no longer this run's",
            });
        }
        r.state = if cancelled || r.cancel_requested {
            crate::snapshot_jobs::JobState::Cancelled
        } else {
            crate::snapshot_jobs::JobState::Copied
        };
        r.done_at = Some(pos.to_string());
        r.done_seq = seq;
        r.rows = rows;
        Ok(())
    })
    .await
    .map_err(|e| fail(format!("record the end of snapshot job {id}: {e}")))?;
    info!(
        source_id = %s.source_id(),
        job = id,
        rows,
        position = %pos,
        cancelled,
        "snapshot job rows produced"
    );
    d.done = true;
    Ok(())
}

/// Every item read: `rows_produced`, then the terminal at the stream's
/// position, then the completion watch.
async fn finish_generation<E: Engine, S: Stream<E>>(
    d: &mut ChunkDriver<E>,
    s: &mut S,
) -> Result<(), SourceError> {
    let Copy::Generation {
        queue,
        generation,
        on_terminal,
        ..
    } = &d.copy
    else {
        unreachable!("a generation's driver");
    };
    let generation = *generation;
    let (version, control) = match queue.read().await {
        Ok(Some(Stored::Current { version, control })) => (version, *control),
        other => {
            return Err(fail(format!(
                "the snapshot control record changed: {other:?}"
            )));
        }
    };
    let (_, produced) = queue
        .rows_produced(version, &control, &d.run)
        .await
        .map_err(|e| SourceError::Incompatible {
            details: format!(
                "record the rows produced of snapshot generation \
                 {generation}: {e}"
            )
            .into(),
        })?;
    let pos = s.position();
    s.received(&pos);
    let boundary = SourceBoundary {
        checkpoint: s.completing(
            &pos,
            produced.generation,
            &produced.snapshot_chain,
        ),
        durable_watermark: d.watermark_at(&pos, d.seq + 1, true),
    };
    s.send(SourceItem::Barrier {
        barrier: Barrier {
            kind: BarrierKind::Terminal,
            boundary,
        },
    })
    .await
    .map_err(|_| fail("the output channel closed"))?;
    info!(
        source_id = %s.source_id(),
        generation,
        rows = d.rows,
        position = %pos,
        "online snapshot rows produced"
    );
    let f = on_terminal.lock().expect("not poisoned").take();
    if let Some(f) = f {
        f();
    }
    d.done = true;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A test engine: transactions are numbers, a view the highest one it
    /// sees.
    struct T;

    impl Engine for T {
        const SOURCE: &'static str = "test";
        type Tx = u32;
        type View = u32;
        type Pos = u64;
        type Anchor = ();
        type Reader = ();
        type Seen = ();

        fn visible(view: &u32, tx: &u32) -> bool {
            tx <= view
        }
        fn passed(pos: &u64, bound: &u64) -> bool {
            pos >= bound
        }
        fn spawn_reader(
            _: (),
            _: mpsc::Receiver<ChunkRequest<Self>>,
            _: mpsc::Sender<ChunkResult<Self>>,
        ) -> tokio::task::JoinHandle<()> {
            unreachable!("no reader in these tests")
        }
        fn members(
            _: Mark<'_, Self>,
            _: u64,
            _: ChunkCursor,
            _: bool,
        ) -> Arc<str> {
            Arc::from("")
        }
        fn watermark(
            _: &PersistedLineage,
            _: Mark<'_, Self>,
            _: &u64,
            _: u64,
            _: bool,
        ) -> Option<Arc<[u8]>> {
            None
        }
    }

    fn key(k: &str) -> Key {
        vec![Some(k.to_string())]
    }

    fn window(max_keys: usize) -> Window<T> {
        Window::new(1, "s", "t", vec!["id".into()], max_keys)
    }

    #[test]
    fn keys_changed_by_invisible_transactions_are_dropped() {
        let mut w = window(100);
        // Before the read: one transaction the chunk sees, one it does not.
        w.note(Some(4), Some(key("1")));
        w.note(Some(10), Some(key("2")));
        w.read_with(&5);
        // After the read: only later transactions are recorded.
        w.note(Some(3), Some(key("3")));
        w.note(Some(11), Some(key("4")));
        let keep = w
            .keep(&5, &[key("1"), key("2"), key("3"), key("4"), key("5")])
            .unwrap();
        assert_eq!(keep, [true, false, true, false, true]);
    }

    #[test]
    fn a_change_without_a_key_keeps_the_chunk_only_when_visible() {
        let mut w = window(100);
        w.note(Some(4), None);
        assert!(w.keep(&5, &[key("1")]).is_some());
        let mut w = window(100);
        w.note(Some(6), Some(key("1")));
        w.note(Some(6), None);
        assert!(w.keep(&5, &[key("1")]).is_none());
        // Outside any transaction: never usable.
        let mut w = window(100);
        w.note(None, Some(key("1")));
        assert!(w.keep(&5, &[key("1")]).is_none());
    }

    #[test]
    fn too_many_recorded_keys_read_the_chunk_again() {
        let mut w = window(2);
        w.note(Some(200), Some(key("1")));
        w.note(Some(200), Some(key("1")));
        w.note(Some(201), Some(key("2")));
        assert!(w.keep(&100, &[]).is_some());
        w.note(Some(201), Some(key("3")));
        assert!(w.keep(&100, &[]).is_none());
    }

    #[test]
    fn key_columns_are_read_as_objects_or_names() {
        let names = |v: serde_json::Value| {
            serde_json::from_value::<Vec<KeyColumn>>(v)
                .unwrap()
                .into_iter()
                .map(KeyColumn::name)
                .collect::<Vec<_>>()
        };
        assert_eq!(
            names(
                serde_json::json!([{"name": "a", "type": "int4"}, {"name": "b"}])
            ),
            ["a", "b"]
        );
        assert_eq!(names(serde_json::json!(["a", "b"])), ["a", "b"]);
    }

    #[test]
    fn a_classified_read_failure_stops_and_others_are_read_again() {
        let decode =
            anyhow::Error::new(crate::incident_drafts::source_decode_failed(
                "s", "public.t", "c", "int4[]", "bounds",
            ))
            .context("read chunk");
        match read_failure(decode) {
            ReadFailure::Stop(e) => assert!(
                format!("{e:?}").contains("SourceDecodeFailed"),
                "{e:?}"
            ),
            ReadFailure::Retry(e) => panic!("retried: {e}"),
        }
        match read_failure(anyhow!("connection reset")) {
            ReadFailure::Retry(e) => assert!(e.contains("connection reset")),
            ReadFailure::Stop(e) => panic!("stopped: {e:?}"),
        }
    }
}
