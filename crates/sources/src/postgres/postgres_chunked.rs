//! Online snapshot copies, PostgreSQL side (the engine-neutral driver is
//! [`crate::online_snapshot`]).
//!
//! A chunk is read in its own short REPEATABLE READ READ ONLY transaction
//! on the reader's connection: the transaction's snapshot
//! (`pg_current_snapshot()`), the rows (`key > last key ORDER BY key LIMIT
//! chunk_size`), then `H`, the WAL position after the read. No lock, no
//! write and no exported view on the source.
//!
//! The replication loop records, per transaction it decodes, the keys that
//! transaction changed in a table with an open window (by the key columns'
//! output text, as pgoutput sends them). A chunk is emitted once the stream
//! stands at a transaction boundary at or past `H`, without the rows whose
//! keys a transaction invisible to the chunk's snapshot changed:
//!
//! - every transaction visible to the snapshot committed before it, so
//!   before `H`: its effects are in the chunk, and its own events, all
//!   decoded before the chunk is emitted, carry the same state or an older
//!   one, which the chunk rows follow;
//! - every invisible transaction was received after the window opened: a
//!   transaction is sent once its commit is flushed, before it is visible
//!   (a commit waiting for a synchronous standby is sent, not yet visible),
//!   so the chunk is read only once every transaction the stream received
//!   before it was asked for is visible to its snapshot (the request's
//!   `seen`; the reader reads again with a later snapshot until it is).
//!   Received before the chunk is emitted, its keys are dropped from the
//!   chunk (its events carry the newer state); received after, its events
//!   follow the chunk rows.
//!
//! A transaction that changed the table without a usable key (a truncate, a
//! Relation message, a key column sent unchanged) makes the chunk unusable
//! when it is invisible: the chunk is read again, as it is when the
//! recorded keys pass `max_window_keys` or the stream reconnects. So is a
//! chunk whose table was rewritten (a table-rewriting ALTER TABLE or a
//! TRUNCATE) after its snapshot: the read waits for the rewrite's lock and
//! then sees the new file, empty to that snapshot, and the rewrite itself
//! sends nothing on the stream.
//!
//! Every position emitted while the copy runs carries its progress
//! (`snapshot_progress`: the cursor and the chunk order `seq`), so a restart
//! resumes at the sinks' lowest progress (see `ChunkedResume`).

use std::collections::HashSet;
use std::sync::Arc;

use anyhow::{Context, anyhow, bail};
use deltaforge_core::{CheckpointMeta, SourceItem};
use pgwire_replication::Lsn;
use tokio::sync::mpsc;
use tracing::debug;

use super::postgres_decode::TupleValue;
use super::postgres_errors::LoopControl;
use super::postgres_identity::quote_ident;
use super::postgres_object::RelationColumn;
use super::postgres_schema_loader::PostgresSchemaLoader;
use super::postgres_snapshot::{IdentitySpec, RowBuilder, SnapshotRead};
use super::{PgAnchor, PostgresCheckpoint, RunCtx};
use crate::durable_checkpoint::{DurableWatermark, WmPos};
use crate::online_snapshot::{self, Engine, Key, Mark};
use crate::snapshot_generation::PersistedLineage;
use crate::snapshot_position::{ChunkCursor, PROGRESS_FORMAT, Progress};
use crate::snapshot_queue::PlanItem;

/// The PostgreSQL online copy.
pub(crate) type ChunkDriver = online_snapshot::ChunkDriver<Pg>;
pub(crate) type ChunkResult = online_snapshot::ChunkResult<Pg>;
pub(crate) type ChunkedStart = online_snapshot::ChunkedStart<Pg>;
pub(crate) type Owner = online_snapshot::Owner<Pg>;
type ChunkRequest = online_snapshot::ChunkRequest<Pg>;
type ChunkRead = online_snapshot::ChunkRead<Pg>;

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

/// How long a chunk waits for the transactions the stream received to be
/// visible before its read fails (and is asked again), and how often it
/// looks.
const UNSEEN_WAIT: std::time::Duration = std::time::Duration::from_secs(30);
const UNSEEN_RETRY: std::time::Duration = std::time::Duration::from_millis(10);

/// The catalog fingerprint of one table, as of the transaction's snapshot
/// (empty: the table is gone).
const COLUMNS_SQL: &str = "SELECT coalesce(string_agg(a.attname || ':' || \
     a.atttypid::text || ':' || a.atttypmod::text, ',' ORDER BY a.attnum), '') \
     FROM pg_attribute a WHERE a.attrelid = to_regclass($1) AND a.attnum > 0 \
     AND NOT a.attisdropped";

/// Whether the table's live file is not the one its catalog row names as of
/// the transaction's snapshot: it was rewritten after the snapshot.
const REWRITTEN_SQL: &str = "SELECT NULLIF(relfilenode, 0) IS DISTINCT FROM \
     pg_relation_filenode(oid) FROM pg_class WHERE oid = to_regclass($1)";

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
        let (client, conn) = df_tls::connect(self.dsn.expose())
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
        let deadline = tokio::time::Instant::now() + UNSEEN_WAIT;
        let mut reloads = 0;
        let mut rewrites = 0;
        loop {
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
                Ok(Attempt::Read(chunk)) => {
                    c.batch_execute("COMMIT").await?;
                    return Ok(chunk);
                }
                Ok(Attempt::Changed) => {
                    // The table's columns changed: load it again.
                    c.batch_execute("ROLLBACK").await?;
                    *table = None;
                    reloads += 1;
                    if reloads >= 5 {
                        bail!(
                            "the columns of {regclass} keep changing while \
                             it is read"
                        );
                    }
                }
                Ok(Attempt::Rewritten) => {
                    // Rewritten after the snapshot: its rows are in a file
                    // the snapshot sees as empty. Read with a later one.
                    c.batch_execute("ROLLBACK").await?;
                    rewrites += 1;
                    if rewrites >= 5 {
                        bail!(
                            "{regclass} keeps being rewritten while it is read"
                        );
                    }
                }
                Ok(Attempt::Unseen) => {
                    // A received transaction is not visible yet (its commit
                    // still ends, such as one waiting for a synchronous
                    // standby): read with a later snapshot.
                    c.batch_execute("ROLLBACK").await?;
                    if tokio::time::Instant::now() >= deadline {
                        bail!(
                            "a transaction the stream received is still not \
                             visible after {}s",
                            UNSEEN_WAIT.as_secs()
                        );
                    }
                    tokio::time::sleep(UNSEEN_RETRY).await;
                }
                Err(e) => {
                    let _ = c.batch_execute("ROLLBACK").await;
                    return Err(e);
                }
            }
        }
    }

    /// In the open transaction: the snapshot (it must show every
    /// transaction of `req.seen`), the table's columns as of it (they must
    /// be the ones `t` reads), the rows and `H`.
    async fn read_in_transaction(
        &self,
        c: &tokio_postgres::Client,
        t: &TableRead,
        regclass: &str,
        req: &ChunkRequest,
    ) -> anyhow::Result<Attempt> {
        let snapshot: String = c
            .query_one("SELECT pg_current_snapshot()::text", &[])
            .await?
            .get(0);
        let snapshot = XidSnapshot::parse(&snapshot)
            .ok_or_else(|| anyhow!("unreadable snapshot {snapshot:?}"))?;
        if req.seen.iter().any(|x| !snapshot.visible(*x)) {
            return Ok(Attempt::Unseen);
        }
        let columns: String =
            c.query_one(COLUMNS_SQL, &[&regclass]).await?.get(0);
        if columns.is_empty() {
            let h = h(c).await?;
            return Ok(Attempt::Read(ChunkRead {
                rows: Vec::new(),
                keys: Vec::new(),
                view: snapshot,
                h,
                last: None,
                end: true,
            }));
        }
        if columns != t.columns {
            return Ok(Attempt::Changed);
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
        // The read took the table's lock, which waits for a rewrite (a
        // table-rewriting ALTER TABLE or a TRUNCATE) and then sees its new
        // file, empty to a snapshot taken before it committed. The live
        // file differs from the one the snapshot's catalog names then.
        let rewritten = c
            .query_opt(REWRITTEN_SQL, &[&regclass])
            .await
            .with_context(|| format!("check {regclass} was not rewritten"))?
            .is_some_and(|r| r.get::<_, bool>(0));
        if rewritten {
            return Ok(Attempt::Rewritten);
        }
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
        Ok(Attempt::Read(ChunkRead {
            end: rows.len() < req.limit,
            last: keys.last().cloned(),
            rows: events,
            keys,
            view: snapshot,
            h,
        }))
    }
}

/// One try at a chunk, in its transaction.
enum Attempt {
    Read(ChunkRead),
    /// The table's columns are not the ones it was loaded with.
    Changed,
    /// A transaction the stream received is not visible to the snapshot.
    Unseen,
    /// The table was rewritten after the snapshot was taken.
    Rewritten,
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
        view: XidSnapshot::parse(&snapshot)
            .ok_or_else(|| anyhow!("unreadable snapshot {snapshot:?}"))?,
        h,
        last: None,
        end: true,
    })
}

// ============================================================================
// The engine
// ============================================================================

/// PostgreSQL as an online snapshot engine: transactions by xid, a chunk's
/// view its transaction snapshot, positions WAL positions.
pub(crate) struct Pg;

/// A generation's anchor with its WAL position.
#[derive(Clone)]
pub(crate) struct PgOnlineAnchor {
    anchor: PgAnchor,
    lsn: u64,
}

impl PgOnlineAnchor {
    pub(crate) fn new(anchor: PgAnchor) -> anyhow::Result<Self> {
        let lsn = crate::durable_checkpoint::parse_lsn(&anchor.lsn)
            .ok_or_else(|| anyhow!("invalid anchor {:?}", anchor.lsn))?;
        Ok(Self { anchor, lsn })
    }
}

impl Engine for Pg {
    const SOURCE: &'static str = "postgres";
    type Tx = u32;
    type View = XidSnapshot;
    type Pos = Lsn;
    type Anchor = PgOnlineAnchor;
    type Reader = Reader;
    type Seen = Vec<u32>;

    fn visible(view: &XidSnapshot, tx: &u32) -> bool {
        view.visible(*tx)
    }

    fn passed(pos: &Lsn, bound: &Lsn) -> bool {
        pos >= bound
    }

    fn spawn_reader(
        reader: Reader,
        requests: mpsc::Receiver<ChunkRequest>,
        results: mpsc::Sender<ChunkResult>,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(reader.run(requests, results))
    }

    fn members(
        mark: Mark<'_, Self>,
        seq: u64,
        cursor: ChunkCursor,
        done: bool,
    ) -> Arc<str> {
        match mark {
            Mark::Generation {
                chain,
                generation,
                anchor,
            } => Arc::from(
                Progress {
                    format: PROGRESS_FORMAT,
                    snapshot_chain: chain.to_string(),
                    generation,
                    anchor: anchor.anchor.clone(),
                    seq,
                    cursor,
                }
                .members(),
            ),
            Mark::Job { id, cancelled } => Arc::from(format!(
                ",\"snapshot_job\":{}",
                serde_json::to_string(&super::PgJobMark {
                    id,
                    seq,
                    done,
                    cancelled: done && cancelled,
                    cursor,
                })
                .expect("a job mark serializes")
            )),
        }
    }

    fn watermark(
        lineage: &PersistedLineage,
        mark: Mark<'_, Self>,
        pos: &Lsn,
        seq: u64,
        completed: bool,
    ) -> Option<Arc<[u8]>> {
        let pos = match mark {
            Mark::Generation {
                chain,
                generation,
                anchor,
            } => WmPos::PgSnapshotProgress {
                snapshot_chain: chain.to_string(),
                generation,
                anchor: anchor.lsn,
                lsn: pos.as_u64(),
                seq,
                completed,
            },
            Mark::Job { id, .. } => WmPos::PgJob {
                lsn: pos.as_u64(),
                job: id,
                seq,
                done: completed,
            },
        };
        Some(Arc::from(
            DurableWatermark::new(lineage.clone(), pos).to_bytes(),
        ))
    }
}

/// The replication loop as the copy's stream.
struct PgStream<'a>(&'a mut RunCtx);

impl online_snapshot::Stream<Pg> for PgStream<'_> {
    /// Every transaction committed after `pos` has a larger commit LSN.
    fn commit_version(&mut self, pos: &Lsn) -> u64 {
        pos.as_u64()
    }

    fn source_id(&self) -> &str {
        &self.0.source_id
    }

    fn pipeline(&self) -> &str {
        &self.0.pipeline
    }

    fn at_tx_boundary(&self) -> bool {
        super::at_tx_boundary(self.0)
    }

    fn position(&self) -> Lsn {
        self.0.resume_lsn.max(self.0.sent_lsn)
    }

    fn seen(&self) -> Vec<u32> {
        self.0.unseen.iter().copied().collect()
    }

    fn received(&mut self, pos: &Lsn) {
        if *pos > self.0.resume_lsn {
            self.0.resume_lsn = *pos;
        }
    }

    fn set_progress(&mut self, members: Option<Arc<str>>) {
        self.0.progress_members = members;
        self.0.refresh_stamp();
    }

    fn checkpoint_at(&self, pos: &Lsn) -> CheckpointMeta {
        super::postgres_helpers::make_checkpoint_meta(
            pos,
            None,
            &self.0.stamp_members,
        )
    }

    fn completing(
        &self,
        pos: &Lsn,
        generation: u64,
        chain: &str,
    ) -> CheckpointMeta {
        let stamp = self.0.active_stamp();
        CheckpointMeta::from_vec(
            serde_json::to_vec(&PostgresCheckpoint {
                lsn: pos.to_string(),
                tx_id: None,
                timeline: stamp.as_ref().map(|s| s.timeline),
                chain: stamp.as_ref().map(|s| s.chain_id.clone()),
                transition: stamp.as_ref().map(|s| s.transition),
                snapshot_completed: Some(generation),
                snapshot_chain: Some(chain.to_string()),
                snapshot_job: None,
            })
            .expect("a checkpoint always serializes"),
        )
    }

    fn send(
        &mut self,
        item: SourceItem,
    ) -> impl std::future::Future<Output = Result<(), ()>> + Send {
        let tx = &self.0.tx;
        async move { tx.send(item).await.map_err(|_| ()) }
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
    if let Some(xid) = ctx.current_tx_id {
        ctx.unseen.insert(xid);
    }
    let Some(relation) = ctx.relation_map.get(&relation_id) else {
        return;
    };
    let Some(window) = driver.window_on(&relation.schema, &relation.table)
    else {
        return;
    };
    let xid = ctx.current_tx_id;
    for values in tuples {
        let key = tuple_key(&relation.columns, values, window.key_cols());
        window.note(xid, key);
    }
}

/// The stream changed table `schema.table` in a way no key describes (a
/// truncate, a changed Relation).
pub(crate) fn note_table(ctx: &mut RunCtx, schema: &str, table: &str) {
    let xid = ctx.current_tx_id;
    if let Some(xid) = xid
        && ctx.chunked.is_some()
    {
        ctx.unseen.insert(xid);
    }
    if let Some(window) = ctx
        .chunked
        .as_mut()
        .and_then(|d| d.window_on(schema, table))
    {
        window.note(xid, None);
    }
}

/// The next reader result, if a copy runs (never otherwise).
pub(crate) async fn recv(
    rx: &mut Option<mpsc::Receiver<ChunkResult>>,
) -> Option<ChunkResult> {
    online_snapshot::recv(rx).await
}

/// A reader result, then a step.
pub(crate) async fn on_result(
    ctx: &mut RunCtx,
    result: ChunkResult,
) -> Result<(), LoopControl> {
    if let Ok(read) = &result.outcome {
        // Visible to this read, so to every later one.
        ctx.unseen.retain(|x| !read.view.visible(*x));
    }
    if let Some(d) = ctx.chunked.as_mut() {
        online_snapshot::accept(d, &ctx.source_id, result)
            .map_err(LoopControl::Fail)?;
    }
    step(ctx).await
}

/// Drive the copy ([`online_snapshot::drive`]).
pub(crate) async fn step(ctx: &mut RunCtx) -> Result<(), LoopControl> {
    let Some(mut d) = ctx.chunked.take() else {
        return Ok(());
    };
    let r = online_snapshot::drive(&mut d, &mut PgStream(ctx)).await;
    if !d.is_done() {
        ctx.chunked = Some(d);
    } else {
        ctx.progress_members = None;
        ctx.unseen.clear();
        ctx.refresh_stamp();
    }
    r.map_err(LoopControl::Fail)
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
