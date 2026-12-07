//! Online snapshot generations (PostgreSQL).
//!
//! Each planned table is read in key-ordered chunks while the replication
//! stream runs. A chunk is read in its own short REPEATABLE READ READ ONLY
//! transaction on the reader's connection: the transaction's snapshot
//! (`pg_current_snapshot()`), the rows (`key > last key ORDER BY key LIMIT
//! chunk_size`), then `H`, the WAL position after the read. No lock, no
//! write and no exported view on the source.
//!
//! Before the chunk is asked for, the replication loop opens the chunk's
//! window on the table: from then on it records, per transaction it decodes,
//! the keys that transaction changed in the table (by the key columns'
//! output text, as pgoutput sends them). The chunk is emitted once the
//! stream stands at a transaction boundary at or past `H`, without the rows
//! whose keys a transaction invisible to the chunk's snapshot changed:
//!
//! - every transaction visible to the snapshot committed before it, so
//!   before `H`: its effects are in the chunk, and its own events, all
//!   decoded before the chunk is emitted, carry the same state or an older
//!   one, which the chunk rows follow;
//! - every invisible transaction committed after the snapshot, so after the
//!   window opened: decoded before the chunk is emitted, its keys are
//!   dropped from the chunk (its events carry the newer state); decoded
//!   after, its events follow the chunk rows.
//!
//! So a consumer never sees a key go back to an older state. A transaction
//! that changed the table without a usable key (a truncate, a Relation
//! message, a key column sent unchanged) makes the chunk unusable when it is
//! invisible: the chunk is read again, as it is when the recorded keys pass
//! `max_window_keys` or the stream reconnects.
//!
//! Every position emitted while the generation runs carries its progress
//! (`snapshot_progress`: the cursor and the chunk order `seq`), so a restart
//! resumes at the sinks' lowest progress (see `ChunkedResume`).

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

use anyhow::{Context, anyhow, bail};
use deltaforge_core::{
    Barrier, BarrierKind, CheckpointMeta, Event, SourceBoundary, SourceError,
    SourceItem,
};
use pgwire_replication::Lsn;
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

use super::postgres_decode::TupleValue;
use super::postgres_errors::LoopControl;
use super::postgres_identity::quote_ident;
use super::postgres_object::RelationColumn;
use super::postgres_schema_loader::PostgresSchemaLoader;
use super::postgres_snapshot::{IdentitySpec, RowBuilder, SnapshotRead};
use super::{PgAnchor, PostgresCheckpoint, RunCtx};
use crate::durable_checkpoint::{DurableWatermark, WmPos};
use crate::snapshot_generation::PersistedLineage;
use crate::snapshot_position::{
    ChunkCursor, LaneCursor, PROGRESS_FORMAT, Progress,
};
use crate::snapshot_queue::{PlanItem, QueueStore, State, Stored};

/// One key: each key column's output text (`None`: NULL).
pub(crate) type Key = Vec<Option<String>>;

/// How often one chunk is read again in a row before a warning.
const RETRY_WARN_EVERY: u64 = 20;

/// Consecutive reader failures before the source stops.
const MAX_READER_FAILURES: u32 = 10;

// ============================================================================
// Visibility
// ============================================================================

/// A transaction snapshot (`pg_current_snapshot()`): which transactions
/// were committed for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct XidSnapshot {
    xmax: u32,
    xip: HashSet<u32>,
}

impl XidSnapshot {
    /// Parse `xmin:xmax:xip,...` (64-bit transaction ids; the stream
    /// carries their low 32 bits).
    pub(crate) fn parse(text: &str) -> Option<Self> {
        let mut parts = text.trim().splitn(3, ':');
        let _xmin: u64 = parts.next()?.parse().ok()?;
        let xmax: u64 = parts.next()?.parse().ok()?;
        let xip = match parts.next()? {
            "" => HashSet::new(),
            list => list
                .split(',')
                .map(|x| x.parse::<u64>().ok().map(|x| x as u32))
                .collect::<Option<HashSet<u32>>>()?,
        };
        Some(Self {
            xmax: xmax as u32,
            xip,
        })
    }

    /// Whether the decoded transaction `xid` (committed: the stream decodes
    /// committed transactions only) is visible in this snapshot: before
    /// `xmax`, modulo 2^32, and not in progress when it was taken.
    pub(crate) fn visible(&self, xid: u32) -> bool {
        (xid.wrapping_sub(self.xmax) as i32) < 0 && !self.xip.contains(&xid)
    }
}

// ============================================================================
// The window
// ============================================================================

/// What the stream changed in one table while a chunk of it was open.
#[derive(Debug)]
pub(crate) struct Window {
    id: u64,
    schema: String,
    table: String,
    key_cols: Vec<String>,
    /// Per transaction: the keys it changed (`None`: it changed the table
    /// without a usable key).
    touched: HashMap<u32, Option<HashSet<Key>>>,
    recorded: usize,
    max_keys: usize,
    /// More keys than `max_keys`, or a change outside any transaction.
    unusable: bool,
    /// Once the chunk was read: transactions visible to it are not recorded.
    snapshot: Option<XidSnapshot>,
}

impl Window {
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
            snapshot: None,
        }
    }

    fn is(&self, schema: &str, table: &str) -> bool {
        self.schema == schema && self.table == table
    }

    /// Transaction `xid` changed `key` (`None`: without a usable key).
    pub(crate) fn note(&mut self, xid: Option<u32>, key: Option<Key>) {
        let Some(xid) = xid else {
            self.unusable = true;
            return;
        };
        if self.snapshot.as_ref().is_some_and(|s| s.visible(xid)) {
            return;
        }
        let entry = self
            .touched
            .entry(xid)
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

    /// The chunk was read with `snapshot`: forget what it already shows.
    fn read_with(&mut self, snapshot: &XidSnapshot) {
        self.touched.retain(|xid, _| !snapshot.visible(*xid));
        self.snapshot = Some(snapshot.clone());
    }

    /// Which of the chunk's rows (by key, in order) may be emitted: `None`
    /// when the chunk cannot be kept and is read again.
    pub(crate) fn keep(
        &self,
        snapshot: &XidSnapshot,
        keys: &[Key],
    ) -> Option<Vec<bool>> {
        if self.unusable {
            return None;
        }
        let mut dropped: HashSet<&Key> = HashSet::new();
        for (xid, changed) in &self.touched {
            if snapshot.visible(*xid) {
                continue;
            }
            dropped.extend(changed.as_ref()?.iter());
        }
        Some(keys.iter().map(|k| !dropped.contains(k)).collect())
    }
}

/// The key of a decoded tuple, by the relation's column names: `None` when
/// a key column is missing or not sent as text.
fn tuple_key(
    columns: &[RelationColumn],
    values: &[TupleValue<'_>],
    key_cols: &[String],
) -> Option<Key> {
    key_cols
        .iter()
        .map(|k| {
            let i = columns.iter().position(|c| c.name == *k)?;
            match values.get(i)? {
                TupleValue::Null => Some(None),
                TupleValue::Text(b) => {
                    Some(Some(String::from_utf8(b.to_vec()).ok()?))
                }
                TupleValue::Unchanged | TupleValue::Binary => None,
            }
        })
        .collect()
}

// ============================================================================
// The reader
// ============================================================================

/// One chunk to read.
pub(crate) struct ChunkRequest {
    id: u64,
    item: PlanItem,
    after: Option<Key>,
    limit: usize,
}

/// What the reader answered.
pub(crate) struct ChunkResult {
    id: u64,
    outcome: Result<ChunkRead, anyhow::Error>,
}

/// What a failed read means for the generation.
enum ReadFailure {
    /// A classified failure (an incident, such as a value its type cannot
    /// decode): reading again meets it again, so the source stops with it.
    Stop(SourceError),
    /// Anything else (a lost connection, a statement error): read again.
    Retry(String),
}

fn read_failure(e: anyhow::Error) -> ReadFailure {
    match e.downcast::<SourceError>() {
        Ok(e) => ReadFailure::Stop(e),
        Err(e) => ReadFailure::Retry(format!("{e:#}")),
    }
}

/// One chunk, read.
pub(crate) struct ChunkRead {
    rows: Vec<Event>,
    keys: Vec<Key>,
    snapshot: XidSnapshot,
    /// The WAL position after the read.
    h: Lsn,
    /// The key of the last row read (`None`: no row).
    last: Option<Key>,
    /// Fewer rows than asked: the table's end.
    end: bool,
}

/// How one table is read, while its catalog stays the same.
struct TableRead {
    schema: String,
    table: String,
    /// The table's columns as `name:type oid:type modifier` (what the
    /// builder decodes with).
    columns: String,
    builder: RowBuilder,
    /// Each key column's payload position and type.
    keys: Vec<(usize, String)>,
}

/// What a lane's reader task needs.
#[derive(Clone)]
pub(crate) struct Reader {
    pub dsn: crate::credentials::ProtectedDsn,
    pub loader: PostgresSchemaLoader,
    pub source_id: String,
    pub pipeline: String,
    pub tenant: String,
    pub generation: u64,
    pub lineage: PersistedLineage,
    pub type_mapping: deltaforge_core::TypeMapping,
}

/// The catalog fingerprint of one table, as of the transaction's snapshot
/// (empty: the table is gone).
const COLUMNS_SQL: &str = "SELECT coalesce(string_agg(a.attname || ':' || \
     a.atttypid::text || ':' || a.atttypmod::text, ',' ORDER BY a.attnum), '') \
     FROM pg_attribute a WHERE a.attrelid = to_regclass($1) AND a.attnum > 0 \
     AND NOT a.attisdropped";

/// The WAL position after a read: the insert position on a primary, the
/// replay position on a standby (a transaction visible there is replayed).
const H_SQL: &str = "SELECT (CASE WHEN pg_is_in_recovery() \
     THEN pg_last_wal_replay_lsn() ELSE pg_current_wal_insert_lsn() END)::text";

fn columns_of(schema: &super::PostgresTableSchema) -> String {
    schema
        .columns
        .iter()
        .map(|c| {
            format!(
                "{}:{}:{}",
                c.name,
                c.type_oid.unwrap_or_default(),
                c.type_modifier.unwrap_or(-1)
            )
        })
        .collect::<Vec<_>>()
        .join(",")
}

impl Reader {
    /// Answer requests until the driver goes away.
    pub(crate) async fn run(
        self,
        mut requests: mpsc::Receiver<ChunkRequest>,
        results: mpsc::Sender<ChunkResult>,
    ) {
        let mut client: Option<tokio_postgres::Client> = None;
        let mut database: Option<String> = None;
        let mut table: Option<TableRead> = None;
        while let Some(req) = requests.recv().await {
            let outcome = self
                .read(&mut client, &mut database, &mut table, &req)
                .await;
            if outcome.is_err() {
                // A fresh connection next time.
                client = None;
            }
            if results
                .send(ChunkResult {
                    id: req.id,
                    outcome,
                })
                .await
                .is_err()
            {
                return;
            }
        }
    }

    async fn connect(&self) -> anyhow::Result<tokio_postgres::Client> {
        let (client, conn) =
            tokio_postgres::connect(self.dsn.expose(), tokio_postgres::NoTls)
                .await
                .context("connect the chunk reader")?;
        tokio::spawn(async move {
            if let Err(e) = conn.await {
                debug!(error = %e, "chunk reader connection ended");
            }
        });
        // Values are read as their output text under the settings
        // pgoutput's session pins too.
        client
            .batch_execute(&super::postgres_decode::pinned_session_sql())
            .await
            .context("pin the chunk reader's session")?;
        Ok(client)
    }

    /// Load `item`'s table as it is now: its columns, decoder and keys.
    async fn load(
        &self,
        client: &tokio_postgres::Client,
        database: &str,
        item: &PlanItem,
    ) -> anyhow::Result<Option<TableRead>> {
        let regclass = format!(
            "{}.{}",
            quote_ident(&item.qualifier),
            quote_ident(&item.table)
        );
        let before: String =
            client.query_one(COLUMNS_SQL, &[&regclass]).await?.get(0);
        if before.is_empty() {
            return Ok(None);
        }
        // The schema the plan loaded and registered, unless the table's
        // columns are no longer the ones it shows: then loaded again.
        let mut loaded = self
            .loader
            .load_schema(&item.qualifier, &item.table)
            .await
            .map_err(|e| anyhow!("load the schema of {regclass}: {e}"))?;
        let mut after = before.clone();
        if columns_of(&loaded.schema) != before {
            loaded = self
                .loader
                .reload_schema(&item.qualifier, &item.table)
                .await
                .map_err(|e| anyhow!("load the schema of {regclass}: {e}"))?;
            after = client.query_one(COLUMNS_SQL, &[&regclass]).await?.get(0);
        }
        let columns = columns_of(&loaded.schema);
        if before != after || columns != after {
            // Changed while it loaded: the next chunk loads it again.
            return Ok(Some(TableRead {
                schema: item.qualifier.clone(),
                table: item.table.clone(),
                columns: String::new(),
                builder: self.builder(database, item, &loaded)?,
                keys: Vec::new(),
            }));
        }
        let identity: Vec<IdentitySpec> =
            serde_json::from_value(item.identity.clone())
                .context("the plan item's identity columns")?;
        let mut keys = Vec::with_capacity(identity.len());
        for spec in &identity {
            let i = loaded
                .schema
                .columns
                .iter()
                .position(|c| c.name == spec.name)
                .ok_or_else(|| {
                    anyhow!("key column {:?} of {regclass} is gone", spec.name)
                })?;
            keys.push((i, loaded.schema.columns[i].data_type.clone()));
        }
        Ok(Some(TableRead {
            schema: item.qualifier.clone(),
            table: item.table.clone(),
            columns,
            builder: self.builder(database, item, &loaded)?,
            keys,
        }))
    }

    fn builder(
        &self,
        database: &str,
        item: &PlanItem,
        loaded: &super::postgres_schema_loader::LoadedSchema,
    ) -> anyhow::Result<RowBuilder> {
        Ok(RowBuilder {
            read: Arc::new(SnapshotRead::of(&loaded.schema).with_context(
                || format!("read plan for {}.{}", item.qualifier, item.table),
            )?),
            source_id: self.source_id.clone(),
            type_mapping: self.type_mapping,
            version: Some((loaded.fingerprint.to_string(), loaded.sequence)),
            database: database.to_string(),
            schema: item.qualifier.clone(),
            table: item.table.clone(),
            pipeline: self.pipeline.clone(),
            tenant: self.tenant.clone(),
            generation: self.generation,
            lineage: self.lineage.clone(),
            identity: serde_json::from_value(item.identity.clone())
                .context("the plan item's identity columns")?,
        })
    }

    async fn read(
        &self,
        client: &mut Option<tokio_postgres::Client>,
        database: &mut Option<String>,
        table: &mut Option<TableRead>,
        req: &ChunkRequest,
    ) -> anyhow::Result<ChunkRead> {
        if client.is_none() {
            *client = Some(self.connect().await?);
        }
        let c = client.as_ref().expect("connected");
        if database.is_none() {
            *database = Some(
                c.query_one("SELECT current_database()::text", &[])
                    .await?
                    .get(0),
            );
        }
        let db = database.as_deref().expect("read");
        let regclass = format!(
            "{}.{}",
            quote_ident(&req.item.qualifier),
            quote_ident(&req.item.table)
        );
        for _ in 0..5 {
            let current = table.as_ref().filter(|t| {
                t.schema == req.item.qualifier && t.table == req.item.table
            });
            if current.is_none() {
                match self.load(c, db, &req.item).await? {
                    Some(t) => *table = Some(t),
                    // Dropped: nothing more to read.
                    None => return gone(c).await,
                }
            }
            let t = table.as_ref().expect("loaded");
            c.batch_execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
                .await?;
            let read = self.read_in_transaction(c, t, &regclass, req).await;
            match read {
                Ok(Some(chunk)) => {
                    c.batch_execute("COMMIT").await?;
                    return Ok(chunk);
                }
                Ok(None) => {
                    // The table's columns changed: load it again.
                    c.batch_execute("ROLLBACK").await?;
                    *table = None;
                }
                Err(e) => {
                    let _ = c.batch_execute("ROLLBACK").await;
                    return Err(e);
                }
            }
        }
        bail!("the columns of {regclass} keep changing while it is read")
    }

    /// In the open transaction: the snapshot, the table's columns as of it
    /// (`Ok(None)`: not the ones `t` reads), the rows and `H`.
    async fn read_in_transaction(
        &self,
        c: &tokio_postgres::Client,
        t: &TableRead,
        regclass: &str,
        req: &ChunkRequest,
    ) -> anyhow::Result<Option<ChunkRead>> {
        let snapshot: String = c
            .query_one("SELECT pg_current_snapshot()::text", &[])
            .await?
            .get(0);
        let snapshot = XidSnapshot::parse(&snapshot)
            .ok_or_else(|| anyhow!("unreadable snapshot {snapshot:?}"))?;
        let columns: String =
            c.query_one(COLUMNS_SQL, &[&regclass]).await?.get(0);
        if columns.is_empty() {
            let h = h(c).await?;
            return Ok(Some(ChunkRead {
                rows: Vec::new(),
                keys: Vec::new(),
                snapshot,
                h,
                last: None,
                end: true,
            }));
        }
        if columns != t.columns {
            return Ok(None);
        }
        let key_names: Vec<String> = t
            .builder
            .identity
            .iter()
            .map(|s| format!("t.{}", quote_ident(&s.name)))
            .collect();
        let order = key_names.join(", ");
        let inner_order: Vec<String> = t
            .builder
            .identity
            .iter()
            .map(|s| quote_ident(&s.name))
            .collect();
        let (filter, params): (String, Vec<String>) = match &req.after {
            None => (String::new(), Vec::new()),
            Some(after) => {
                let mut values = Vec::with_capacity(after.len());
                let mut casts = Vec::with_capacity(after.len());
                for (n, (v, (_, ty))) in after.iter().zip(&t.keys).enumerate() {
                    let v = v.clone().ok_or_else(|| {
                        anyhow!(
                            "{regclass}: a NULL key column cannot order the \
                             online snapshot (use strategy point_in_time)"
                        )
                    })?;
                    values.push(v);
                    casts.push(format!("${}::text::{ty}", n + 1));
                }
                (
                    format!(
                        "WHERE ({}) > ({})",
                        inner_order.join(", "),
                        casts.join(", ")
                    ),
                    values,
                )
            }
        };
        let sql = format!(
            "SELECT {}{} FROM (SELECT * FROM {regclass} {filter} ORDER BY {} \
             LIMIT {}) t ORDER BY {order}",
            t.builder.read.payload,
            t.builder.identity_suffix(),
            inner_order.join(", "),
            req.limit,
        );
        let refs: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = params
            .iter()
            .map(|p| p as &(dyn tokio_postgres::types::ToSql + Sync))
            .collect();
        let rows = c
            .query(&sql, &refs)
            .await
            .with_context(|| format!("read a chunk of {regclass}"))?;
        let h = h(c).await?;
        let mut events = Vec::with_capacity(rows.len());
        let mut keys = Vec::with_capacity(rows.len());
        for row in &rows {
            let key = t
                .keys
                .iter()
                .map(|(i, _)| {
                    row.try_get::<_, Option<&str>>(*i)
                        .map(|v| v.map(str::to_string))
                })
                .collect::<Result<Key, _>>()
                .context("read the key columns")?;
            events.push(t.builder.build_event(row)?);
            keys.push(key);
        }
        Ok(Some(ChunkRead {
            end: rows.len() < req.limit,
            last: keys.last().cloned(),
            rows: events,
            keys,
            snapshot,
            h,
        }))
    }
}

async fn h(c: &tokio_postgres::Client) -> anyhow::Result<Lsn> {
    let text: Option<String> = c.query_one(H_SQL, &[]).await?.get(0);
    let text = text.ok_or_else(|| anyhow!("no WAL position"))?;
    Lsn::parse(&text).map_err(|e| anyhow!("WAL position {text:?}: {e}"))
}

/// A dropped table: an empty last chunk, at the current position.
async fn gone(c: &tokio_postgres::Client) -> anyhow::Result<ChunkRead> {
    c.batch_execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .await?;
    let snapshot: String = c
        .query_one("SELECT pg_current_snapshot()::text", &[])
        .await?
        .get(0);
    let h = h(c).await?;
    c.batch_execute("COMMIT").await?;
    Ok(ChunkRead {
        rows: Vec::new(),
        keys: Vec::new(),
        snapshot: XidSnapshot::parse(&snapshot)
            .ok_or_else(|| anyhow!("unreadable snapshot {snapshot:?}"))?,
        h,
        last: None,
        end: true,
    })
}

// ============================================================================
// The driver
// ============================================================================

enum Phase {
    /// No chunk asked for.
    Idle,
    /// A chunk asked for; its window open.
    Waiting(Window),
    /// A chunk read; emitted once the stream passes its `H`.
    Ready(Window, ChunkRead),
}

/// Whose copy a driver runs.
pub(crate) enum Owner {
    /// A snapshot generation: its durable plan (paged), its control record
    /// and its terminal.
    Generation {
        queue: QueueStore,
        chain: String,
        generation: u64,
        anchor: PgAnchor,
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
enum Copy {
    Generation {
        queue: QueueStore,
        chain: String,
        generation: u64,
        anchor: PgAnchor,
        anchor_lsn: u64,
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
pub(crate) struct ChunkedStart {
    pub owner: Owner,
    pub run: String,
    pub lineage: PersistedLineage,
    pub cursor: ChunkCursor,
    pub seq: u64,
    /// No chunk is emitted before the stream reaches it.
    pub hold: Lsn,
    pub chunk_size: usize,
    pub max_window_keys: usize,
    pub page_size: usize,
    /// The most tables copied at once (each its own reader connection).
    pub lanes: usize,
    pub reader: Reader,
    /// Held while the copy reads (its connections).
    pub permits: Arc<crate::snapshot_permits::SnapshotPermits>,
}

/// The table a lane copies.
struct Work {
    key: String,
    item: PlanItem,
    /// The last key emitted (`None`: none yet).
    after: Option<Key>,
    phase: Phase,
}

/// One lane: its reader (own connection) and the table it copies.
struct Lane {
    requests: mpsc::Sender<ChunkRequest>,
    reader: tokio::task::JoinHandle<()>,
    /// The connection permit of a lane above the first.
    _permit: Option<crate::snapshot_permits::ExtraPermit>,
    work: Option<Work>,
}

/// A running chunked copy (a generation or a table job), driven by the
/// replication loop.
pub(crate) struct ChunkDriver {
    copy: Copy,
    run: String,
    lineage: PersistedLineage,
    /// The key of the last plan item a lane took.
    issued: Option<String>,
    seq: u64,
    hold: Lsn,
    chunk_size: usize,
    max_window_keys: usize,
    page_size: usize,
    max_lanes: usize,
    template: Reader,
    results: mpsc::Sender<ChunkResult>,
    next_id: u64,
    lanes: Vec<Lane>,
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

impl Drop for ChunkDriver {
    fn drop(&mut self) {
        for lane in &self.lanes {
            lane.reader.abort();
        }
    }
}

impl ChunkDriver {
    /// Start the first lane's reader; the results of every lane come on
    /// the returned receiver, which the replication loop hands to
    /// [`on_result`].
    pub(crate) fn start(
        s: ChunkedStart,
    ) -> anyhow::Result<(Self, mpsc::Receiver<ChunkResult>)> {
        let issued = s.cursor.issued.clone();
        let copy = match s.owner {
            Owner::Generation {
                queue,
                chain,
                generation,
                anchor,
                on_terminal,
            } => Copy::Generation {
                anchor_lsn: crate::durable_checkpoint::parse_lsn(&anchor.lsn)
                    .ok_or_else(|| {
                    anyhow!("invalid anchor {:?}", anchor.lsn)
                })?,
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
        let reader = tokio::spawn(
            self.template.clone().run(req_rx, self.results.clone()),
        );
        self.lanes.push(Lane {
            requests: req_tx,
            reader,
            _permit: permit,
            work: None,
        });
    }

    /// The open window on `schema.table`, if a lane copies it.
    fn window_on(&mut self, schema: &str, table: &str) -> Option<&mut Window> {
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

    /// The progress members every position carries while the copy runs.
    pub(crate) fn members(&self) -> Arc<str> {
        self.members_done(false)
    }

    fn members_done(&self, done: bool) -> Arc<str> {
        match &self.copy {
            Copy::Generation {
                chain,
                generation,
                anchor,
                ..
            } => Arc::from(
                Progress {
                    format: PROGRESS_FORMAT,
                    snapshot_chain: chain.clone(),
                    generation: *generation,
                    anchor: anchor.clone(),
                    seq: self.seq,
                    cursor: self.cursor(),
                }
                .members(),
            ),
            Copy::Job { id, .. } => Arc::from(format!(
                ",\"snapshot_job\":{}",
                serde_json::to_string(&super::PgJobMark {
                    id: *id,
                    seq: self.seq,
                    done,
                    cursor: self.cursor(),
                })
                .expect("a job mark serializes")
            )),
        }
    }

    /// The watermark of a position at `lsn` of this generation.
    pub(crate) fn watermark(&self, lsn: Lsn, completed: bool) -> Arc<[u8]> {
        self.watermark_at(lsn, self.seq, completed)
    }

    fn watermark_at(&self, lsn: Lsn, seq: u64, completed: bool) -> Arc<[u8]> {
        let pos = match &self.copy {
            Copy::Generation {
                chain,
                generation,
                anchor_lsn,
                ..
            } => WmPos::PgSnapshotProgress {
                snapshot_chain: chain.clone(),
                generation: *generation,
                anchor: *anchor_lsn,
                lsn: lsn.as_u64(),
                seq,
                completed,
            },
            Copy::Job { id, .. } => WmPos::PgJob {
                lsn: lsn.as_u64(),
                job: *id,
                seq,
                done: completed,
            },
        };
        Arc::from(DurableWatermark::new(self.lineage.clone(), pos).to_bytes())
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
    async fn next_item(&mut self) -> anyhow::Result<Option<Work>> {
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
    fn request(&mut self, i: usize) -> anyhow::Result<()> {
        let (item, after) = {
            let w = self.lanes[i].work.as_ref().expect("a lane with work");
            (w.item.clone(), w.after.clone())
        };
        let identity: Vec<IdentitySpec> =
            serde_json::from_value(item.identity.clone())
                .context("the plan item's identity columns")?;
        self.next_id += 1;
        let window = Window::new(
            self.next_id,
            &item.qualifier,
            &item.table,
            identity.into_iter().map(|s| s.name).collect(),
            self.max_window_keys,
        );
        let req = ChunkRequest {
            id: self.next_id,
            after,
            item,
            limit: self.chunk_size,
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

/// A row change the stream decoded: record its keys in the open window of
/// its table.
pub(crate) fn note_change(
    ctx: &mut RunCtx,
    relation_id: u32,
    tuples: &[&[TupleValue<'_>]],
) {
    let Some(driver) = ctx.chunked.as_mut() else {
        return;
    };
    let Some(relation) = ctx.relation_map.get(&relation_id) else {
        return;
    };
    let Some(window) = driver.window_on(&relation.schema, &relation.table)
    else {
        return;
    };
    let xid = ctx.current_tx_id;
    for values in tuples {
        let key = tuple_key(&relation.columns, values, &window.key_cols);
        window.note(xid, key);
    }
}

/// The stream changed table `schema.table` in a way no key describes (a
/// truncate, a changed Relation).
pub(crate) fn note_table(ctx: &mut RunCtx, schema: &str, table: &str) {
    let xid = ctx.current_tx_id;
    if let Some(window) = ctx
        .chunked
        .as_mut()
        .and_then(|d| d.window_on(schema, table))
    {
        window.note(xid, None);
    }
}

/// The next reader result, if a generation runs (never otherwise).
pub(crate) async fn recv(
    rx: &mut Option<mpsc::Receiver<ChunkResult>>,
) -> Option<ChunkResult> {
    match rx {
        Some(rx) => rx.recv().await,
        None => std::future::pending().await,
    }
}

fn fail(e: impl std::fmt::Display) -> LoopControl {
    LoopControl::Fail(SourceError::Other(anyhow!("online snapshot: {e}")))
}

/// A reader result.
pub(crate) async fn on_result(
    ctx: &mut RunCtx,
    result: ChunkResult,
) -> Result<(), LoopControl> {
    let Some(d) = ctx.chunked.as_mut() else {
        return Ok(());
    };
    let waiting = d.lanes.iter_mut().filter_map(|l| l.work.as_mut()).find(
        |w| matches!(&w.phase, Phase::Waiting(window) if window.id == result.id),
    );
    // Not awaited (a stale result of a discarded chunk): ignored.
    if let Some(work) = waiting {
        let Phase::Waiting(mut window) =
            std::mem::replace(&mut work.phase, Phase::Idle)
        else {
            unreachable!("matched above");
        };
        match result.outcome {
            Ok(read) => {
                debug!(
                    source_id = %ctx.source_id,
                    table = %format!("{}.{}", window.schema, window.table),
                    rows = read.rows.len(),
                    h = %read.h,
                    end = read.end,
                    "chunk read"
                );
                d.reader_failures = 0;
                window.read_with(&read.snapshot);
                work.phase = Phase::Ready(window, read);
            }
            Err(e) => {
                let e = match read_failure(e) {
                    ReadFailure::Stop(e) => return Err(LoopControl::Fail(e)),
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
                    source_id = %ctx.source_id,
                    error = %e,
                    "chunk read failed; reading it again"
                );
            }
        }
    }
    step(ctx).await
}

/// Drive the generation: give free lanes their tables, ask for a chunk in
/// every lane without one open, emit read chunks once the stream passed
/// them, finish after the last. Emits and finishes only at a transaction
/// boundary.
pub(crate) async fn step(ctx: &mut RunCtx) -> Result<(), LoopControl> {
    let Some(mut d) = ctx.chunked.take() else {
        return Ok(());
    };
    let r = drive(&mut d, ctx).await;
    if !d.done {
        ctx.chunked = Some(d);
    } else {
        ctx.progress_members = None;
        ctx.refresh_stamp();
    }
    r
}

async fn drive(
    d: &mut ChunkDriver,
    ctx: &mut RunCtx,
) -> Result<(), LoopControl> {
    loop {
        if d.assign().await.map_err(fail)? {
            ctx.progress_members = Some(d.members());
            ctx.refresh_stamp();
        }
        for i in 0..d.lanes.len() {
            if d.lanes[i]
                .work
                .as_ref()
                .is_some_and(|w| matches!(w.phase, Phase::Idle))
            {
                d.request(i).map_err(fail)?;
            }
        }
        if !super::at_tx_boundary(ctx) {
            return Ok(());
        }
        let pos = ctx.resume_lsn.max(ctx.sent_lsn);
        let mut emitted = false;
        for i in 0..d.lanes.len() {
            let passed = matches!(
                d.lanes[i].work.as_ref().map(|w| &w.phase),
                Some(Phase::Ready(_, read)) if pos >= read.h && pos >= d.hold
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
            emit(d, ctx, i, pos, &window, read).await?;
            emitted = true;
        }
        if emitted {
            continue;
        }
        if d.copied().await.map_err(fail)? {
            return finish(d, ctx).await;
        }
        return Ok(());
    }
}

/// The copy must still be this run's: a generation's control record shows
/// it running under this run; a job's record shows it running under this
/// run and not cancelled (`false`: cancelled or taken over, the job stops).
async fn check_owner(d: &mut ChunkDriver) -> Result<bool, LoopControl> {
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
            Ok(other) => Err(LoopControl::Fail(SourceError::Incompatible {
                details: format!(
                    "snapshot generation {generation} is no longer this \
                     run's: {other:?}"
                )
                .into(),
            })),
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

/// The checkpoint of a position at `pos` (the stream's stamp and the
/// generation's progress).
fn checkpoint_at(ctx: &RunCtx, pos: Lsn) -> CheckpointMeta {
    super::postgres_helpers::make_checkpoint_meta(
        &pos,
        None,
        &ctx.stamp_members,
    )
}

/// Emit lane `lane`'s chunk, read and passed by the stream at `pos`.
async fn emit(
    d: &mut ChunkDriver,
    ctx: &mut RunCtx,
    lane: usize,
    pos: Lsn,
    window: &Window,
    read: ChunkRead,
) -> Result<(), LoopControl> {
    let table = format!("{}.{}", window.schema, window.table);
    let Some(keep) = window.keep(&read.snapshot, &read.keys) else {
        d.retries += 1;
        if d.retries.is_multiple_of(RETRY_WARN_EVERY) {
            warn!(
                source_id = %ctx.source_id,
                table = %table,
                retries = d.retries,
                "chunk changed while it was read; reading it again"
            );
        }
        metrics::counter!(
            "deltaforge_snapshot_chunk_retries_total",
            "pipeline" => ctx.pipeline.clone(),
            "source" => ctx.source_id.clone(),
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
    if pos > ctx.resume_lsn {
        ctx.resume_lsn = pos;
    }
    d.seq += 1;
    {
        let work = d.lanes[lane].work.as_mut().expect("a lane with work");
        if read.last.is_some() {
            work.after = read.last.clone();
        }
    }
    if read.end {
        d.lanes[lane].work = None;
    }
    ctx.progress_members = Some(d.members());
    ctx.refresh_stamp();
    let boundary = SourceBoundary {
        checkpoint: checkpoint_at(ctx, pos),
        durable_watermark: Some(d.watermark(pos, false)),
    };
    let mut rows: Vec<Event> = read
        .rows
        .into_iter()
        .zip(keep)
        .filter_map(|(ev, k)| k.then_some(ev))
        .collect();
    let kept = rows.len() as u64;
    let send = |item| async { ctx.tx.send(item).await };
    match rows.pop() {
        None => send(SourceItem::Boundary { boundary }).await,
        Some(mut last) => {
            last.set_boundary(boundary);
            let mut r = Ok(());
            for ev in rows {
                r = send(SourceItem::event(ev)).await;
                if r.is_err() {
                    break;
                }
            }
            if r.is_ok() {
                r = send(SourceItem::event(last)).await;
            }
            r
        }
    }
    .map_err(|_| fail("the output channel closed"))?;
    d.rows += kept;
    if kept > 0 {
        d.rows_seq = d.seq;
    }
    metrics::counter!(
        "deltaforge_snapshot_rows_total",
        deltaforge_core::table_metrics::with_table(
            vec![metrics::Label::new("pipeline", ctx.pipeline.clone())],
            deltaforge_core::table_metrics::for_pipeline(&ctx.pipeline)
                .label(&table)
                .as_ref(),
        )
    )
    .increment(kept);
    if read.end {
        info!(
            source_id = %ctx.source_id,
            table = %table,
            "snapshot table copied"
        );
    }
    Ok(())
}

/// Every item read (or a job cancelled): the copy's end.
async fn finish(
    d: &mut ChunkDriver,
    ctx: &mut RunCtx,
) -> Result<(), LoopControl> {
    match d.copy {
        Copy::Generation { .. } => finish_generation(d, ctx).await,
        Copy::Job { .. } => finish_job(d, ctx).await,
    }
}

/// A table job's end: its done mark at the stream's position (positions at
/// that position after its chunks), then its record `copied` (or
/// `cancelled`); the sinks taking the mark make it `done`.
async fn finish_job(
    d: &mut ChunkDriver,
    ctx: &mut RunCtx,
) -> Result<(), LoopControl> {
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
    let pos = ctx.resume_lsn.max(ctx.sent_lsn);
    if pos > ctx.resume_lsn {
        ctx.resume_lsn = pos;
    }
    ctx.progress_members = Some(d.members_done(true));
    ctx.refresh_stamp();
    let boundary = SourceBoundary {
        checkpoint: checkpoint_at(ctx, pos),
        durable_watermark: Some(d.watermark_at(pos, d.seq, true)),
    };
    ctx.tx
        .send(SourceItem::Boundary { boundary })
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
        source_id = %ctx.source_id,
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
async fn finish_generation(
    d: &mut ChunkDriver,
    ctx: &mut RunCtx,
) -> Result<(), LoopControl> {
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
        .map_err(|e| {
            LoopControl::Fail(SourceError::Incompatible {
                details: format!(
                    "record the rows produced of snapshot generation \
                     {generation}: {e}"
                )
                .into(),
            })
        })?;
    let pos = ctx.resume_lsn.max(ctx.sent_lsn);
    if pos > ctx.resume_lsn {
        ctx.resume_lsn = pos;
    }
    let stamp = ctx.active_stamp();
    let completing = serde_json::to_vec(&PostgresCheckpoint {
        lsn: pos.to_string(),
        tx_id: None,
        timeline: stamp.as_ref().map(|s| s.timeline),
        chain: stamp.as_ref().map(|s| s.chain_id.clone()),
        transition: stamp.as_ref().map(|s| s.transition),
        snapshot_completed: Some(produced.generation),
        snapshot_chain: Some(produced.snapshot_chain.clone()),
        snapshot_job: None,
    })
    .expect("a checkpoint always serializes");
    let boundary = SourceBoundary {
        checkpoint: CheckpointMeta::from_vec(completing),
        durable_watermark: Some(d.watermark_at(pos, d.seq + 1, true)),
    };
    ctx.tx
        .send(SourceItem::Barrier {
            barrier: Barrier {
                kind: BarrierKind::Terminal,
                boundary,
            },
        })
        .await
        .map_err(|_| fail("the output channel closed"))?;
    info!(
        source_id = %ctx.source_id,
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

/// Where a table job continues, from its sinks' stored positions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum JobResume {
    /// Every sink holds the job's done mark: its rows are all out.
    Copied,
    /// Copy at `cursor` (the lowest sink's), numbering chunks above `seq`
    /// (every sink's highest), emitting none before the stream reaches
    /// `hold` (the highest sink's position).
    At {
        cursor: ChunkCursor,
        seq: u64,
        hold: Lsn,
    },
}

/// [`JobResume`] of job `id` from each sink's stored checkpoint (`None`: a
/// sink without one).
pub(crate) fn job_resume(id: u64, stored: &[Option<Vec<u8>>]) -> JobResume {
    let marks: Vec<(&[u8], Option<PostgresCheckpoint>)> = stored
        .iter()
        .flatten()
        .map(|raw| {
            (
                raw.as_slice(),
                serde_json::from_slice::<PostgresCheckpoint>(raw).ok(),
            )
        })
        .collect();
    let mine = |cp: &Option<PostgresCheckpoint>| {
        cp.as_ref()
            .and_then(|c| c.snapshot_job.clone())
            .filter(|m| m.id == id)
    };
    let seq = marks
        .iter()
        .filter_map(|(_, cp)| mine(cp).map(|m| m.seq))
        .max()
        .unwrap_or(0);
    let hold = marks
        .iter()
        .filter_map(|(_, cp)| cp.as_ref().and_then(|c| Lsn::parse(&c.lsn).ok()))
        .max()
        .unwrap_or(Lsn::from(0));
    let mut low: Option<&(&[u8], Option<PostgresCheckpoint>)> = None;
    for m in &marks {
        if low.is_none_or(|l| {
            super::compare_pg_stream_checkpoints(m.0, l.0)
                == deltaforge_core::CheckpointOrder::Before
        }) {
            low = Some(m);
        }
    }
    match low.and_then(|l| mine(&l.1)) {
        Some(m) if m.done => JobResume::Copied,
        Some(m) => JobResume::At {
            cursor: m.cursor,
            seq,
            hold,
        },
        // The lowest sink is before the job: its copy starts over.
        None => JobResume::At {
            cursor: ChunkCursor::default(),
            seq,
            hold,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(k: &str) -> Key {
        vec![Some(k.to_string())]
    }

    fn snap(text: &str) -> XidSnapshot {
        XidSnapshot::parse(text).unwrap()
    }

    fn job_at(lsn: &str, mark: Option<(u64, u64, bool, &str)>) -> Vec<u8> {
        let mut cp = serde_json::json!({"lsn": lsn, "tx_id": null});
        if let Some((id, seq, done, item)) = mark {
            cp["snapshot_job"] = serde_json::json!({
                "id": id, "seq": seq, "done": done,
                "cursor": {"issued": item, "lanes": [{"item": item, "after": ["7"]}]}
            });
        }
        serde_json::to_vec(&cp).unwrap()
    }

    #[test]
    fn a_job_resumes_at_its_lowest_sink_numbering_above_every_sink() {
        let low = job_at("0/10", Some((3, 4, false, "a")));
        let high = job_at("0/20", Some((3, 9, false, "b")));
        match job_resume(3, &[Some(high.clone()), Some(low), None]) {
            JobResume::At { cursor, seq, hold } => {
                assert_eq!(cursor.issued.as_deref(), Some("a"));
                assert_eq!((seq, hold), (9, Lsn::parse("0/20").unwrap()));
            }
            other => panic!("{other:?}"),
        }
        // A sink before the job: the copy starts over, numbered above.
        match job_resume(3, &[Some(high.clone()), Some(job_at("0/5", None))]) {
            JobResume::At { cursor, seq, .. } => {
                assert_eq!((cursor, seq), (ChunkCursor::default(), 9));
            }
            other => panic!("{other:?}"),
        }
        // Another job's marks do not count.
        match job_resume(4, &[Some(high)]) {
            JobResume::At { cursor, seq, .. } => {
                assert_eq!((cursor, seq), (ChunkCursor::default(), 0));
            }
            other => panic!("{other:?}"),
        }
        let done = job_at("0/30", Some((3, 9, true, "b")));
        assert_eq!(job_resume(3, &[Some(done)]), JobResume::Copied);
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

    #[test]
    fn a_snapshot_tells_committed_transactions_from_later_ones() {
        let s = snap("100:105:101,103");
        for (xid, visible) in [
            (90, true),
            (100, true),
            (101, false),
            (102, true),
            (103, false),
            (104, true),
            (105, false),
            (200, false),
        ] {
            assert_eq!(s.visible(xid), visible, "xid {xid}");
        }
        assert_eq!(snap("7:7:").xip.len(), 0);
        assert!(XidSnapshot::parse("x:1:").is_none());
        // 64-bit ids compare by their low 32 bits across the wrap.
        let wrapped =
            snap(&format!("{}:{}:", (1u64 << 32) + 5, (1u64 << 32) + 10));
        assert!(wrapped.visible(9));
        assert!(!wrapped.visible(10));
        let near =
            snap(&format!("{}:{}:", u32::MAX as u64 - 2, (1u64 << 32) + 2));
        assert!(near.visible(u32::MAX - 1));
        assert!(near.visible(1));
        assert!(!near.visible(2));
    }

    #[test]
    fn keys_changed_by_invisible_transactions_are_dropped() {
        let mut w = Window::new(1, "public", "t", vec!["id".into()], 100);
        // Before the read: one transaction the chunk sees, one it does not.
        w.note(Some(102), Some(key("1")));
        w.note(Some(110), Some(key("2")));
        let s = snap("100:105:");
        w.read_with(&s);
        // After the read: only later transactions are recorded.
        w.note(Some(103), Some(key("3")));
        w.note(Some(111), Some(key("4")));
        let keep = w
            .keep(&s, &[key("1"), key("2"), key("3"), key("4"), key("5")])
            .unwrap();
        assert_eq!(keep, [true, false, true, false, true]);
    }

    #[test]
    fn a_change_without_a_key_keeps_the_chunk_only_when_visible() {
        let s = snap("100:105:101");
        let mut w = Window::new(1, "public", "t", vec!["id".into()], 100);
        w.note(Some(102), None);
        assert!(w.keep(&s, &[key("1")]).is_some());
        let mut w = Window::new(1, "public", "t", vec!["id".into()], 100);
        w.note(Some(101), Some(key("1")));
        w.note(Some(101), None);
        assert!(w.keep(&s, &[key("1")]).is_none());
        // Outside any transaction: never usable.
        let mut w = Window::new(1, "public", "t", vec!["id".into()], 100);
        w.note(None, Some(key("1")));
        assert!(w.keep(&s, &[key("1")]).is_none());
    }

    #[test]
    fn too_many_recorded_keys_read_the_chunk_again() {
        let s = snap("100:100:");
        let mut w = Window::new(1, "public", "t", vec!["id".into()], 2);
        w.note(Some(200), Some(key("1")));
        w.note(Some(200), Some(key("1")));
        w.note(Some(201), Some(key("2")));
        assert!(w.keep(&s, &[]).is_some());
        w.note(Some(201), Some(key("3")));
        assert!(w.keep(&s, &[]).is_none());
    }

    #[test]
    fn a_tuple_key_is_its_key_columns_text() {
        let cols = vec![
            RelationColumn {
                name: "a".into(),
                type_oid: 23,
                type_modifier: -1,
                flags: 1,
            },
            RelationColumn {
                name: "b".into(),
                type_oid: 25,
                type_modifier: -1,
                flags: 0,
            },
        ];
        let values = [TupleValue::Text(b"7"), TupleValue::Null];
        let names =
            |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        assert_eq!(
            tuple_key(&cols, &values, &names(&["a"])),
            Some(vec![Some("7".into())])
        );
        assert_eq!(
            tuple_key(&cols, &values, &names(&["b", "a"])),
            Some(vec![None, Some("7".into())])
        );
        let unchanged = [TupleValue::Unchanged, TupleValue::Null];
        assert_eq!(tuple_key(&cols, &unchanged, &names(&["a"])), None);
        assert_eq!(tuple_key(&cols, &values, &names(&["c"])), None);
    }
}
