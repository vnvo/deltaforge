//! Online snapshot copies, MariaDB side (docs/specs/mariadb-design.md,
//! section 11; the engine-neutral driver is [`crate::online_snapshot`]).
//!
//! A chunk is read on its lane's own connection in a short
//! `START TRANSACTION WITH CONSISTENT SNAPSHOT`. The snapshot's reported
//! GTID position `V` (`binlog_snapshot_*` and `BINLOG_GTID_POS`) can be
//! another session's: the server keeps these status values in one buffer
//! for all sessions, and concurrent `SHOW STATUS` calls overwrite each
//! other's. So no transaction counts as visible to a chunk: its window
//! drops the keys of every transaction it records, and starts with the keys
//! the stream changed in the table just before it opened
//! ([`super::lookback`]). The chunk's bound `H` is `@@gtid_binlog_pos`
//! read after the read, a sure upper bound (a transaction is in the binlog
//! before InnoDB makes it visible). A read whose `V` does not hold what the
//! stream received before the chunk was asked for is done again after a
//! short wait. No lock, no write and no DDL on the source.
//!
//! A DDL committed after a snapshot opened does not always fail its reads
//! (an `ALTER ... ALGORITHM=INSTANT` is read in its new shape), so each
//! chunk is proven after its read: no DDL that may change the table is in
//! the binlog from where its shape was proven to a position read after the
//! read (the DDL reader's verdict), or, failing that, the table's catalog
//! captured after the read is its shape at `V` ([`prove`]). Another shape
//! is registered and the chunk read again.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, anyhow, bail};
use deltaforge_core::CheckpointOrder;
use mysql_async::Conn;
use mysql_async::prelude::Queryable;
use mysql_binlog_connector_rust::event::mariadb_event::MariadbGtid;
use storage::DurableSchemaRegistry;
use tokio::sync::mpsc;

use super::catalog::binlog_position;
use super::checkpoint::MariadbCheckpoint;
use super::ddl_index::Verdict;
use super::ddl_reader::DdlReader;
use super::gtid_position::MariadbGtidPosition;
use super::prover::{Proof, ProofLimits, prove};
use super::snapshot::snapshot_position;
use crate::durable_checkpoint::{DurableWatermark, WmPos};
use crate::mysql::MySqlTableSchema;
use crate::mysql::mysql_online::{KeyCol, chunk_sql, key_cols, row_keys};
use crate::mysql::mysql_schema_loader::LoadedSchema;
use crate::mysql::mysql_snapshot::{
    RowShape, SNAPSHOT_SESSION, mysql_schema_signature,
};
use crate::online_snapshot::{self, Engine, Mark};
use crate::registry_scope::SharedRegistryScope;
use crate::snapshot_generation::PersistedLineage;
use crate::snapshot_position::{ChunkCursor, PROGRESS_FORMAT, Progress};
use crate::snapshot_queue::PlanItem;

pub(crate) type ChunkDriver = online_snapshot::ChunkDriver<Mdb>;
pub(crate) type ChunkResult = online_snapshot::ChunkResult<Mdb>;
pub(crate) type ChunkedStart = online_snapshot::ChunkedStart<Mdb>;
pub(crate) type Owner = online_snapshot::Owner<Mdb>;
type ChunkRequest = online_snapshot::ChunkRequest<Mdb>;
type ChunkRead = online_snapshot::ChunkRead<Mdb>;

/// Reads of one chunk before a reader failure (another shape each time).
const SHAPE_ATTEMPTS: usize = 5;

/// The pause before a chunk is read again for a view that does not yet
/// hold what the stream received.
const VISIBLE_PAUSE: Duration = Duration::from_millis(20);

/// Whether every transaction of `a` is in `b`'s history.
fn within(a: &MariadbGtidPosition, b: &MariadbGtidPosition) -> bool {
    matches!(
        a.compare(b),
        CheckpointOrder::Before | CheckpointOrder::Equal
    )
}

/// How one table is read while its shape stays the same.
struct TableRead {
    db: String,
    table: String,
    /// The shape's signature (as plan items record it).
    signature: String,
    shape: RowShape,
    keys: Vec<KeyCol>,
    /// A position the shape was proven at (`None`: not yet).
    proven_at: Option<MariadbGtidPosition>,
}

/// What the proof after a read found.
enum Shape {
    /// The rows were read in the shape the chunk was decoded with.
    Same,
    /// The table has another shape at the view: read again in it.
    Other(MySqlTableSchema),
    /// A DDL between the view and the catalog capture: read again.
    Moved,
    /// The table does not exist at the view.
    Gone,
}

/// What a lane's reader task needs.
#[derive(Clone)]
pub(crate) struct Reader {
    /// The source's DSN: a connection opened before a credential rotation
    /// is replaced at the next chunk.
    pub dsn: crate::credentials::SharedDsn,
    pub source_id: String,
    pub pipeline: String,
    pub tenant: String,
    pub generation: u64,
    pub lineage: PersistedLineage,
    pub type_mapping: deltaforge_core::TypeMapping,
    pub registry: Arc<DurableSchemaRegistry>,
    pub scope: SharedRegistryScope,
    /// The stream's DDL reader (from at or before the stream's start).
    pub ddl: Arc<DdlReader>,
    pub limits: ProofLimits,
    /// How long a chunk waits for what the stream received to be visible.
    pub visible_wait: Duration,
    /// The run's failover drift checks.
    pub drift: Arc<super::drift::Drift>,
}

impl Reader {
    /// Answer requests until the driver goes away.
    async fn run(
        self,
        mut requests: mpsc::Receiver<ChunkRequest>,
        results: mpsc::Sender<ChunkResult>,
    ) {
        let mut conn: Option<Conn> = None;
        let mut opened: Option<crate::credentials::ProtectedDsn> = None;
        let mut table: Option<TableRead> = None;
        while let Some(req) = requests.recv().await {
            let now = self.dsn.current();
            if !opened.as_ref().is_some_and(|o| o.same_dsn(&now)) {
                // Opened with credentials a rotation replaced: a new one.
                conn = None;
                table = None;
            }
            let outcome = self.read(&mut conn, &mut table, &req, &now).await;
            opened = conn.is_some().then(|| now.clone());
            if outcome.is_err() {
                // A fresh connection (and table state) next time.
                conn = None;
                table = None;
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

    async fn connect(
        &self,
        dsn: &crate::credentials::ProtectedDsn,
    ) -> anyhow::Result<Conn> {
        let opts =
            crate::mysql::connect_opts(dsn.expose()).map_err(|e| anyhow!(e))?;
        let mut c =
            Conn::new(opts).await.context("connect the chunk reader")?;
        // Values are read as stored (TIMESTAMP in UTC, text as the column's
        // bytes), as the binlog carries them.
        for q in [
            "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ",
            SNAPSHOT_SESSION,
        ] {
            c.query_drop(q)
                .await
                .with_context(|| format!("set up the chunk reader: {q}"))?;
        }
        Ok(c)
    }

    /// A table's read state for `schema` (registered at `version`).
    fn table_read(
        &self,
        item: &PlanItem,
        loaded: Arc<LoadedSchema>,
    ) -> anyhow::Result<TableRead> {
        let (db, table) = (&item.qualifier, &item.table);
        let identity: Vec<String> =
            serde_json::from_value(item.identity.clone())
                .context("the plan item's identity columns")?;
        let keys = key_cols(&loaded, &identity, db, table)?;
        Ok(TableRead {
            db: db.clone(),
            table: table.clone(),
            signature: mysql_schema_signature(&loaded.schema),
            shape: RowShape {
                source_id: self.source_id.clone(),
                db: db.clone(),
                table: table.clone(),
                pipeline: self.pipeline.clone(),
                tenant: self.tenant.clone(),
                generation: self.generation,
                lineage: self.lineage.clone(),
                identity,
                version: Some((
                    loaded.fingerprint.to_string(),
                    loaded.sequence,
                )),
                loaded: Some(loaded),
                type_mapping: self.type_mapping,
                connector: "mariadb",
            },
            keys,
            proven_at: None,
        })
    }

    /// The plan item's registered shape (no catalog read).
    async fn planned(&self, item: &PlanItem) -> anyhow::Result<TableRead> {
        let key = self.scope.current()?.key(&item.qualifier, &item.table);
        let version = i32::try_from(item.schema_version)
            .map_err(|_| anyhow!("schema version {}", item.schema_version))?;
        let stored =
            self.registry.get_version(&key, version).await?.ok_or_else(
                || anyhow!("schema version {version} is not registered"),
            )?;
        let schema: MySqlTableSchema =
            serde_json::from_value(stored.schema_json)
                .context("the registered schema")?;
        if mysql_schema_signature(&schema) != item.signature {
            bail!(
                "the registered schema version {version} is not the planned one"
            );
        }
        let fingerprint = schema_registry::SourceSchema::fingerprint(&schema);
        self.table_read(
            item,
            Arc::new(LoadedSchema::new(
                schema,
                stored.version,
                fingerprint.into(),
                stored.sequence,
            )),
        )
    }

    /// Register `schema` (a shape proven at a chunk's view) and read the
    /// table in it.
    async fn reshaped(
        &self,
        item: &PlanItem,
        schema: MySqlTableSchema,
    ) -> anyhow::Result<TableRead> {
        // A halt is a `SourceError`: it stops the source, never retried.
        self.drift
            .check(&item.qualifier, &item.table, &schema)
            .await
            .map_err(anyhow::Error::from)?;
        let key = self.scope.current()?.key(&item.qualifier, &item.table);
        let fingerprint = schema_registry::SourceSchema::fingerprint(&schema);
        let json = serde_json::to_value(&schema)?;
        let registered = self
            .registry
            .register_version(&key, &fingerprint, &json, None)
            .await?;
        self.table_read(
            item,
            Arc::new(LoadedSchema::new(
                schema,
                registered.version,
                fingerprint.into(),
                registered.sequence,
            )),
        )
    }

    /// The proof of a chunk read at view `v` in `t`'s shape (module docs).
    async fn proven(
        &self,
        c: &mut Conn,
        t: &mut TableRead,
        v: &MariadbGtidPosition,
    ) -> anyhow::Result<Shape> {
        let wait = self.limits.reader_wait;
        if let Some(p) = t.proven_at.as_ref().filter(|p| within(p, v)) {
            let e = binlog_position(c).await.map_err(|e| anyhow!("{e}"))?;
            self.ddl
                .wait_covering(&e, wait)
                .await
                .map_err(|e| anyhow!("prove a chunk: {e}"))?;
            if self.ddl.verdict(&t.db, &t.table, p, &e) == Verdict::Proven {
                t.proven_at = Some(v.clone());
                return Ok(Shape::Same);
            }
        }
        let proof = prove(&self.ddl, c, &t.db, &t.table, v, self.limits)
            .await
            .map_err(|e| {
                anyhow!("prove a chunk of {}.{}: {e}", t.db, t.table)
            })?;
        Ok(match proof {
            Proof::Proven(captured) => match captured.schema {
                None => Shape::Gone,
                Some(s) if mysql_schema_signature(&s) == t.signature => {
                    t.proven_at = Some(v.clone());
                    Shape::Same
                }
                Some(s) => Shape::Other(s),
            },
            Proof::Changed { .. } => Shape::Moved,
        })
    }

    /// Open a consistent snapshot whose view holds `seen`: its view
    /// (`Err`: not within the wait).
    async fn open_view(
        &self,
        c: &mut Conn,
        seen: &MariadbGtidPosition,
    ) -> anyhow::Result<MariadbGtidPosition> {
        let deadline = tokio::time::Instant::now() + self.visible_wait;
        loop {
            c.query_drop("START TRANSACTION WITH CONSISTENT SNAPSHOT")
                .await
                .context("open the chunk's snapshot")?;
            let v = snapshot_position(c).await.map_err(|e| anyhow!("{e}"))?;
            if within(seen, &v) {
                return Ok(v);
            }
            c.query_drop("ROLLBACK")
                .await
                .context("end the chunk's snapshot")?;
            if tokio::time::Instant::now() >= deadline {
                bail!(
                    "transactions the stream received ({seen}) were not \
                     visible within {:?} (the snapshot is at {v})",
                    self.visible_wait
                );
            }
            tokio::time::sleep(VISIBLE_PAUSE).await;
        }
    }

    async fn read(
        &self,
        conn: &mut Option<Conn>,
        table: &mut Option<TableRead>,
        req: &ChunkRequest,
        dsn: &crate::credentials::ProtectedDsn,
    ) -> anyhow::Result<ChunkRead> {
        if conn.is_none() {
            *conn = Some(self.connect(dsn).await?);
        }
        let c = conn.as_mut().expect("connected");
        let (db, name) = (&req.item.qualifier, &req.item.table);
        for _ in 0..SHAPE_ATTEMPTS {
            let current = table
                .as_ref()
                .is_some_and(|t| t.db == *db && t.table == *name);
            if !current {
                *table = Some(self.planned(&req.item).await?);
            }
            let t = table.as_mut().expect("loaded");
            let (sql, params) =
                chunk_sql(&t.shape, &t.keys, req.after.as_ref(), req.limit)?;
            let v = self.open_view(c, &req.seen).await?;
            let read: Result<Vec<mysql_async::Row>, _> =
                c.exec(&sql, params).await;
            let rows = match read {
                Ok(rows) => {
                    c.query_drop("COMMIT")
                        .await
                        .context("end the chunk's snapshot")?;
                    Some(rows)
                }
                // A changed or dropped table: the proof tells which.
                Err(mysql_async::Error::Server(_)) => {
                    c.query_drop("ROLLBACK")
                        .await
                        .context("end the chunk's snapshot")?;
                    None
                }
                Err(e) => {
                    return Err(anyhow::Error::new(e)).with_context(|| {
                        format!("read a chunk of {db}.{name}")
                    });
                }
            };
            match self.proven(c, t, &v).await? {
                Shape::Gone => return Ok(gone(v)),
                Shape::Other(schema) => {
                    *table = Some(self.reshaped(&req.item, schema).await?);
                    continue;
                }
                Shape::Moved => {
                    t.proven_at = None;
                    continue;
                }
                Shape::Same => {}
            }
            let Some(rows) = rows else {
                bail!("a chunk of {db}.{name} cannot be read in its shape");
            };
            let n = rows.len();
            let events = t.shape.rows_to_events(rows)?;
            let keys = row_keys(&events, &t.keys, db, name)?;
            // After the read: every transaction it saw is in the binlog.
            let h = binlog_position(c).await.map_err(|e| anyhow!("{e}"))?;
            return Ok(ChunkRead {
                end: n < req.limit,
                last: keys.last().cloned(),
                rows: events,
                keys,
                h,
                view: v,
            });
        }
        bail!("the shape of {db}.{name} keeps changing while it is read")
    }
}

/// A dropped table: an empty last chunk at the view it was found gone in.
fn gone(v: MariadbGtidPosition) -> ChunkRead {
    ChunkRead {
        rows: Vec::new(),
        keys: Vec::new(),
        h: v.clone(),
        view: v,
        last: None,
        end: true,
    }
}

// ============================================================================
// The engine
// ============================================================================

/// MariaDB as an online snapshot engine: transactions by GTID, positions
/// GTID positions. A chunk's view is its snapshot's reported position, but
/// no transaction counts as visible in it (module docs).
pub(crate) struct Mdb;

impl Engine for Mdb {
    const SOURCE: &'static str = "mariadb";
    type Tx = MariadbGtid;
    type View = MariadbGtidPosition;
    type Pos = MariadbGtidPosition;
    type Anchor = MariadbCheckpoint;
    type Reader = Reader;
    type Seen = MariadbGtidPosition;

    fn visible(_view: &MariadbGtidPosition, _tx: &MariadbGtid) -> bool {
        false
    }

    fn passed(pos: &MariadbGtidPosition, bound: &MariadbGtidPosition) -> bool {
        within(bound, pos)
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
                    anchor: anchor.clone(),
                    seq,
                    cursor,
                }
                .members(),
            ),
            Mark::Job { id, cancelled } => Arc::from(format!(
                ",\"snapshot_job\":{}",
                serde_json::to_string(&crate::snapshot_jobs::JobMark {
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
        pos: &MariadbGtidPosition,
        seq: u64,
        completed: bool,
    ) -> Option<Arc<[u8]>> {
        let pos = match mark {
            Mark::Generation {
                chain,
                generation,
                anchor,
            } => WmPos::MariadbSnapshotProgress {
                snapshot_chain: chain.to_string(),
                generation,
                anchor: anchor.position.to_string(),
                position: pos.to_string(),
                seq,
                completed,
            },
            Mark::Job { id, .. } => WmPos::MariadbJob {
                position: pos.to_string(),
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

#[cfg(test)]
mod tests {
    use super::*;

    fn p(t: &str) -> MariadbGtidPosition {
        MariadbGtidPosition::parse(t).unwrap()
    }

    fn g(domain_id: u32, sequence: u64) -> MariadbGtid {
        MariadbGtid {
            domain_id,
            server_id: 1,
            sequence,
        }
    }

    #[test]
    fn no_transaction_counts_as_visible_in_a_view() {
        // The reported position can be another session's.
        let v = p("0-1-5,1-1-3");
        assert!(!Mdb::visible(&v, &g(0, 5)));
        assert!(!Mdb::visible(&v, &g(1, 1)));
        assert!(!Mdb::visible(&v, &g(0, 6)));
    }

    #[test]
    fn the_stream_passes_a_bound_only_in_every_domain() {
        let h = p("0-1-5,1-1-3");
        assert!(Mdb::passed(&p("0-1-5,1-1-3"), &h));
        assert!(Mdb::passed(&p("0-1-9,1-1-3"), &h));
        assert!(!Mdb::passed(&p("0-1-9,1-1-2"), &h));
        assert!(!Mdb::passed(&p("0-1-9"), &h));
    }

    #[test]
    fn a_progress_mark_is_read_back_as_the_generation_s_progress() {
        use crate::snapshot_position::{Classified, classify};
        let anchor = MariadbCheckpoint::new(
            "0123456789abcdef0123456789abcdef".into(),
            p("0-1-5"),
        );
        let members = Mdb::members(
            Mark::Generation {
                chain: "c",
                generation: 2,
                anchor: &anchor,
            },
            7,
            ChunkCursor::default(),
            false,
        );
        let mut raw =
            MariadbCheckpoint::new(anchor.lineage.clone(), p("0-1-9"))
                .to_bytes();
        let end = raw.len() - 1;
        raw.splice(end..end, members.bytes());
        match classify::<MariadbCheckpoint>(&raw).unwrap() {
            Classified::Progress(pr) => {
                assert_eq!(pr.generation, 2);
                assert_eq!(pr.seq, 7);
                assert_eq!(pr.anchor, anchor);
            }
            _ => panic!("not a progress mark"),
        }
        assert!(super::super::checkpoint::is_snapshot(&raw));
        // As a stream position it is the position without the mark.
        assert_eq!(
            MariadbCheckpoint::parse(&raw).unwrap().position,
            p("0-1-9")
        );
    }
}
