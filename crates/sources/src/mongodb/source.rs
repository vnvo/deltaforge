//! The MongoDB source: one change stream over the selected collections of
//! a replica set, resumed exactly from the sinks' committed position.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use checkpoints::CheckpointStore;
use deltaforge_config::{BeforeImages, JsonMode};
use deltaforge_core::canonical::{CanonicalRow, CanonicalValue};
use deltaforge_core::incident::{
    ActionCode, CauseCode, Component, EvidenceKey as K, IncidentDraft,
    ReasonCode, Retryability, SafetyState,
};
use deltaforge_core::{
    CaptureBoundary, CaptureOrigin, CaptureStart, CheckpointMeta,
    CheckpointOrder, Event, EventId, Op, Source, SourceBoundary, SourceError,
    SourceHandle, SourceInfo, SourceItem, SourcePosition, SourceReady,
    SourceResult, SourceTx, Transaction, TypeMapping,
};
use metrics::{counter, gauge};
use mongodb::Client;
use mongodb::bson::{Document, RawDocument, RawDocumentBuf, doc};
use mongodb::change_stream::ChangeStream;
use mongodb::change_stream::event::ResumeToken;
use mongodb::options::{FullDocumentBeforeChangeType, FullDocumentType};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use super::checkpoint::{self, MongoCheckpoint};
use super::decode::{Change, DecodeError, Decoded, Splits, decode};
use super::generation::{OnlinePrep, Start};
use super::online::{self as online, Mg, MongoPos, MongoTx};
use super::selection::{Scope, Selection};
use super::txn::{Grouping, Out, Txns};
use super::versions::Versions;
use crate::credentials::ProtectedDsn;
use crate::durable_checkpoint::{DurableWatermark, WmPos};
use crate::snapshot_generation::PersistedLineage;

/// The oldest supported server.
const MIN_MAJOR: u32 = 7;
/// How often an idle stream moves the sinks' position.
const IDLE_BOUNDARY_EVERY: Duration = Duration::from_secs(10);
/// How often a stream with no copy running looks for a table job.
const JOB_POLL: Duration = Duration::from_secs(2);
/// The longest wait between two reconnects.
const MAX_BACKOFF: Duration = Duration::from_secs(30);

/// A `type: mongodb` source.
#[derive(Clone)]
pub struct MongodbSource {
    pub id: String,
    pub pipeline: String,
    pub tenant: String,
    pub uri: ProtectedDsn,
    pub collections: Vec<String>,
    pub before_images: BeforeImages,
    pub json_mode: JsonMode,
    /// The initial snapshot and table jobs (online only).
    pub snapshot: deltaforge_config::SnapshotCfg,
    pub snapshot_cohort: crate::SnapshotCohortSlot,
    /// The snapshot state (generations, plans, jobs).
    pub backend: storage::ArcStorageBackend,
    /// The deployment this source last connected to (hex): the lineage a
    /// sink's generation start is checked against.
    pub lineage_seen: Arc<std::sync::OnceLock<String>>,
    /// The schema registry: one version per collection key shape.
    pub registry: Arc<storage::DurableSchemaRegistry>,
    /// The pipeline's registry scope (shared with its schema loader).
    pub registry_scope: crate::registry_scope::SharedRegistryScope,
}

/// What a stream error means.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamAction {
    /// Reopen the stream from the source's own position.
    Resume,
    /// The resume position left the oplog.
    HistoryLost,
    /// The server has no post-image (or required pre-image) of a change.
    ImageMissing,
    /// The stream cannot go on.
    Fatal,
}

/// The action of a server error `code` (`resumable`: the error has the
/// `ResumableChangeStreamError` label).
pub fn classify_code(code: i32, resumable: bool) -> StreamAction {
    match code {
        286 => StreamAction::HistoryLost,
        280 | 464 => StreamAction::Fatal,
        // NoMatchingDocument: a required image is gone.
        47 => StreamAction::ImageMissing,
        // Elections, lost cursors, nodes shutting down.
        6 | 7 | 43 | 89 | 91 | 189 | 262 | 9001 | 10107 | 11600 | 11602
        | 13435 | 13436 => StreamAction::Resume,
        _ if resumable => StreamAction::Resume,
        _ => StreamAction::Fatal,
    }
}

/// The action of a driver error.
pub fn classify(e: &mongodb::error::Error) -> StreamAction {
    use mongodb::error::ErrorKind;
    let resumable = e.contains_label("ResumableChangeStreamError");
    match e.kind.as_ref() {
        ErrorKind::Command(c) => classify_code(c.code, resumable),
        ErrorKind::Io(_)
        | ErrorKind::ConnectionPoolCleared { .. }
        | ErrorKind::ServerSelection { .. } => StreamAction::Resume,
        _ if resumable => StreamAction::Resume,
        _ => StreamAction::Fatal,
    }
}

/// The cluster time of a resume token (`_id` document bytes): MongoDB 7.0+
/// writes `_data` as hex of a key string that starts with the timestamp
/// (`0x82`, then the time and the increment, big-endian). `None` when the
/// token is not of that form.
/// A cluster time `(seconds, increment)` as one number in its order.
pub(crate) fn cluster_version(t: (u32, u32)) -> u64 {
    (u64::from(t.0) << 32) | u64::from(t.1)
}

pub fn token_cluster_time(token: &[u8]) -> Option<(u32, u32)> {
    let d = RawDocument::from_bytes(token).ok()?;
    let b = hex::decode(d.get_str("_data").ok()?).ok()?;
    if b.len() < 9 || b[0] != 0x82 {
        return None;
    }
    let time = u32::from_be_bytes(b[1..5].try_into().ok()?);
    let inc = u32::from_be_bytes(b[5..9].try_into().ok()?);
    Some((time, inc))
}

/// The cluster time one tick before `t`: the position of a token whose
/// time a change can still have.
pub fn tick_before(t: (u32, u32)) -> Option<(u32, u32)> {
    match t {
        (time, inc) if inc > 0 => Some((time, inc - 1)),
        (time, _) if time > 0 => Some((time - 1, u32::MAX)),
        _ => None,
    }
}

/// How the deployment is built.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Topology {
    ReplicaSet,
    /// A sharded cluster, reached through `mongos`.
    Sharded,
}

/// What the server checks found.
pub(crate) struct Server {
    /// The deployment's id: the replica set id, or the cluster id of a
    /// sharded cluster (both ObjectIds).
    pub(crate) lineage: [u8; 12],
    pub(crate) topology: Topology,
}

/// The topology of a `hello` reply: `mongos` answers `msg: isdbgrid`, a
/// replica set member has `setName`.
pub(crate) fn topology_of(hello: &Document) -> SourceResult<Topology> {
    if hello.get_str("msg") == Ok("isdbgrid") {
        Ok(Topology::Sharded)
    } else if hello.contains_key("configsvr") {
        Err(SourceError::Incompatible {
            details:
                "the server is a config server of a sharded cluster; give \
                      the source the address of mongos"
                    .into(),
        })
    } else if hello.get_str("setName").is_ok() {
        Ok(Topology::ReplicaSet)
    } else {
        Err(SourceError::Incompatible {
            details:
                "the server is not a replica set member or mongos; change \
                      streams need a replica set or a sharded cluster"
                    .into(),
        })
    }
}

/// The start position of an opened stream: one tick before its resume
/// token's time (a change at that time can still follow).
fn stream_start(
    stream: &ChangeStream<RawDocumentBuf>,
    lineage: &str,
) -> SourceResult<MongoCheckpoint> {
    let bytes = stream
        .resume_token()
        .and_then(|t| mongodb::bson::to_vec(&t).ok())
        .ok_or_else(|| SourceError::Checkpoint {
            details: "the change stream reported no start position".into(),
        })?;
    let ct = token_cluster_time(&bytes)
        .and_then(tick_before)
        .ok_or_else(|| SourceError::Checkpoint {
            details: "the change stream's start token shows no time".into(),
        })?;
    Ok(MongoCheckpoint::new(
        lineage.to_string(),
        ct,
        u32::MAX,
        bytes,
    ))
}

fn connect_error(what: &str, e: mongodb::error::Error) -> SourceError {
    SourceError::Connect {
        details: format!("{what}: {e}").into(),
    }
}

/// Whether a replica set member's `serverStatus` shows a shard of a sharded
/// cluster (a `sharding` section): its stream has that shard's changes only.
pub(crate) fn shard_member(status: &Document) -> bool {
    status.contains_key("sharding")
}

/// The server's version (7.0+), its topology and its lineage (the replica
/// set id, or the cluster id of a sharded cluster).
pub(crate) async fn check_server(client: &Client) -> SourceResult<Server> {
    let admin = client.database("admin");
    let hello = admin
        .run_command(doc! {"hello": 1})
        .await
        .map_err(|e| connect_error("hello", e))?;
    let topology = topology_of(&hello)?;
    let build = admin
        .run_command(doc! {"buildInfo": 1})
        .await
        .map_err(|e| connect_error("buildInfo", e))?;
    let version = build.get_str("version").unwrap_or("unknown").to_string();
    let major: u32 = version
        .split('.')
        .next()
        .and_then(|m| m.parse().ok())
        .unwrap_or(0);
    if major < MIN_MAJOR {
        return Err(SourceError::Incompatible {
            details: format!(
                "MongoDB {version}: the source needs 7.0 or later"
            )
            .into(),
        });
    }
    if topology == Topology::ReplicaSet {
        let status = admin
            .run_command(doc! {"serverStatus": 1})
            .await
            .map_err(|e| SourceError::Permission {
                details: format!(
                    "serverStatus (the clusterMonitor role has it): {e}"
                )
                .into(),
            })?;
        if shard_member(&status) {
            return Err(SourceError::Incompatible {
                details:
                    "the server is a shard of a sharded cluster: its change \
                          stream has the changes of this shard only; give the \
                          source the address of mongos"
                        .into(),
            });
        }
    }
    let lineage = match topology {
        Topology::ReplicaSet => replica_set_id(&admin).await?,
        Topology::Sharded => cluster_id(client).await?,
    };
    Ok(Server { lineage, topology })
}

/// The replica set id (`replSetGetConfig`).
async fn replica_set_id(admin: &mongodb::Database) -> SourceResult<[u8; 12]> {
    let cfg = admin
        .run_command(doc! {"replSetGetConfig": 1})
        .await
        .map_err(|e| SourceError::Permission {
            details: format!(
                "replSetGetConfig (the replica set id; the clusterMonitor role has it): {e}"
            )
            .into(),
        })?;
    Ok(cfg
        .get_document("config")
        .and_then(|c| c.get_document("settings"))
        .and_then(|s| s.get_object_id("replicaSetId"))
        .map_err(|e| SourceError::Incompatible {
            details: format!("the replica set has no replicaSetId: {e}").into(),
        })?
        .bytes())
}

/// The cluster id of a sharded cluster (`config.version`).
async fn cluster_id(client: &Client) -> SourceResult<[u8; 12]> {
    let version = client
        .database("config")
        .collection::<Document>("version")
        .find_one(doc! {})
        .await
        .map_err(|e| SourceError::Permission {
            details: format!(
                "read config.version (the cluster id; the clusterMonitor role has it): {e}"
            )
            .into(),
        })?;
    Ok(version
        .as_ref()
        .ok_or_else(|| "config.version is empty".to_string())
        .and_then(|d| d.get_object_id("clusterId").map_err(|e| e.to_string()))
        .map_err(|e| SourceError::Incompatible {
            details: format!("the sharded cluster has no clusterId: {e}")
                .into(),
        })?
        .bytes())
}

/// An incident of the MongoDB source `source_id` that halts it until the
/// operator acts.
pub(crate) fn source_incident(
    source_id: &str,
    reason: ReasonCode,
    class: &str,
    table: Option<&str>,
    action: ActionCode,
    cause: SourceError,
) -> SourceError {
    let cause_code = match reason {
        ReasonCode::MongodbLineageChanged => CauseCode::SourceLineage,
        ReasonCode::MongodbHistoryLost => CauseCode::SourceCheckpoint,
        _ => CauseCode::SourceSchema,
    };
    let mut draft = IncidentDraft::new(
        reason,
        Component::Source {
            id: source_id.to_string(),
        },
        Retryability::OperatorAction,
        SafetyState::HaltedSafe,
        cause_code,
    )
    .discriminate("class", class);
    if let Some(t) = table {
        draft = draft.discriminate("table", t);
    }
    let draft = draft
        .with_evidence(|e| {
            e.text(K::SourceId, source_id).text(K::ReasonClass, class);
            if let Some(t) = table {
                e.text(K::Table, t);
            }
        })
        .with_actions(&[action]);
    SourceError::incident(draft, cause)
}

/// The row of a change: the key columns and `document`.
pub(crate) fn row(
    key: &[(String, CanonicalValue)],
    document: CanonicalValue,
) -> SourceResult<CanonicalRow> {
    let mut cols = key.to_vec();
    cols.push(("document".to_string(), document));
    CanonicalRow::new(cols).map_err(|e| SourceError::Schema {
        details: format!("a document key repeats a column: {e}").into(),
    })
}

/// The run state of the emit side.
struct Emit<'a> {
    src: &'a MongodbSource,
    tx: &'a SourceTx,
    lineage: String,
    replica_set: [u8; 12],
    /// The deployment is a sharded cluster.
    sharded: bool,
    /// The registered versions of the collections' key shapes.
    versions: Arc<Versions>,
    tx_id: Option<String>,
    /// The last committed position: a commit's, an idle boundary's, or the
    /// stream's start.
    last: MongoCheckpoint,
    /// The cluster time the stream received through.
    seen: (u32, u32),
    /// The place of the open transaction's first change.
    tx_first: u32,
    /// A running online copy (a generation or a table job).
    chunked: Option<Box<crate::online_snapshot::ChunkDriver<Mg>>>,
    /// The copy's progress members, on every position while it runs.
    progress: Arc<str>,
    /// The server's snapshot history window (seconds).
    history_secs: u64,
}

impl Emit<'_> {
    async fn send(&self, item: SourceItem) -> SourceResult<()> {
        self.tx.send(item).await.map_err(|_| SourceError::Cancelled)
    }

    /// The checkpoint of `cp` with a running copy's progress.
    fn checkpoint(&self, cp: &MongoCheckpoint) -> CheckpointMeta {
        crate::mysql::mysql_helpers::with_members(
            CheckpointMeta::from_slice(&checkpoint::encode(cp)),
            &self.progress,
        )
    }

    /// Checkpoint and watermark of one position: while an online copy
    /// runs, it is a position of that copy.
    fn boundary(&self, cp: &MongoCheckpoint) -> SourceBoundary {
        let durable_watermark = match &self.chunked {
            Some(d) => d.watermark(&MongoPos::of(cp), false),
            None => Some(Arc::from(
                DurableWatermark::new(
                    PersistedLineage::Mongodb {
                        replica_set: self.replica_set,
                    },
                    WmPos::MongodbStream {
                        cluster_time: cp.cluster_time,
                        seq: cp.seq,
                    },
                )
                .to_bytes(),
            )),
        };
        SourceBoundary {
            checkpoint: self.checkpoint(cp),
            durable_watermark,
        }
    }

    /// A row-less position (an idle stream's): sent, then the copy steps.
    async fn idle_boundary(&mut self, cp: MongoCheckpoint) -> SourceResult<()> {
        self.seen = self.seen.max(cp.cluster_time);
        self.last = cp;
        let b = self.boundary(&self.last);
        self.send(SourceItem::Boundary { boundary: b }).await?;
        self.step().await
    }

    /// Record a change of a collection a lane copies in its window.
    fn note(&mut self, d: &Decoded) {
        let Some(drv) = self.chunked.as_mut() else {
            return;
        };
        let tx = MongoTx {
            cluster_time: d.cluster_time,
            first_seq: self.tx_first,
        };
        match &d.change {
            Change::Row {
                db,
                coll,
                window_key,
                ..
            } => {
                if let Some(w) = drv.window_on(db, coll) {
                    w.note(Some(tx), Some(window_key.clone()));
                }
            }
            Change::Truncate { db, coll } => {
                if let Some(w) = drv.window_on(db, coll) {
                    w.note(Some(tx), None);
                }
            }
            _ => {}
        }
    }

    /// Drive the online copy ([`crate::online_snapshot::drive`]).
    async fn step(&mut self) -> SourceResult<()> {
        let Some(mut d) = self.chunked.take() else {
            return Ok(());
        };
        let r = crate::online_snapshot::drive(&mut d, self).await;
        if d.is_done() {
            self.progress = Arc::from("");
        } else {
            self.chunked = Some(d);
        }
        r
    }

    /// With no copy running, at a transaction boundary: a table job pass (a
    /// failed pass is logged and tried again at the next one). A started
    /// job's copy becomes the running one; its results arrive on the
    /// returned channel.
    async fn poll_jobs(
        &mut self,
        chkpt: &Arc<dyn CheckpointStore>,
        job_run: &str,
        client: &Client,
        cancel: &CancellationToken,
    ) -> SourceResult<Option<tokio::sync::mpsc::Receiver<online::ChunkResult>>>
    {
        let polled = self
            .src
            .poll_jobs(super::jobs::JobCtx {
                chkpt,
                run: job_run,
                lineage: &self.lineage,
                replica_set: self.replica_set,
                sharded: self.sharded,
                versions: &self.versions,
                client,
                position: MongoPos::of(&self.last),
                cancel,
            })
            .await;
        match polled {
            Ok(Some((driver, rx))) => {
                self.progress = driver.members();
                self.chunked = Some(driver);
                self.step().await?;
                Ok(Some(rx))
            }
            Ok(None) => Ok(None),
            Err(e) if e.draft().is_some() => Err(e),
            Err(e) => {
                warn!(source_id = %self.src.id, error = %e, "snapshot jobs not polled");
                Ok(None)
            }
        }
    }

    /// A reader result, then a step of the online copy.
    async fn on_result(
        &mut self,
        result: online::ChunkResult,
    ) -> SourceResult<()> {
        if let Some(d) = self.chunked.as_mut() {
            crate::online_snapshot::accept(d, &self.src.id, result)?;
        }
        self.step().await
    }

    async fn out(&mut self, out: Out) -> SourceResult<()> {
        match out {
            Out::Begin(id) => {
                self.tx_first = id
                    .rsplit(':')
                    .next()
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0);
                self.tx_id = Some(id.clone());
                self.send(SourceItem::TxBegin { tx_id: id }).await
            }
            Out::Commit(id, cp) => {
                self.tx_id = None;
                let boundary = self.boundary(&cp);
                self.last = cp;
                self.send(SourceItem::TxCommit {
                    tx_id: id,
                    boundary,
                })
                .await?;
                self.step().await
            }
            Out::Row(d, cp) => {
                self.note(&d);
                // The version of the row's key shape (after the change; a
                // delete's key).
                let stamp = match &d.change {
                    Change::Row {
                        db,
                        coll,
                        op,
                        key,
                        after_key,
                        ..
                    } => Some(
                        self.versions
                            .of(
                                db,
                                coll,
                                if *op == Op::Delete { key } else { after_key },
                            )
                            .await?,
                    ),
                    _ => None,
                };
                let mut ev = self.event(*d, &cp)?;
                if let Some(s) = stamp {
                    ev.schema_version = Some(s.fingerprint.to_string());
                    ev.schema_sequence = Some(s.sequence);
                }
                self.send(SourceItem::event(ev)).await
            }
        }
    }

    fn event(&self, d: Decoded, cp: &MongoCheckpoint) -> SourceResult<Event> {
        let (db, coll, op, before, after) = match d.change {
            Change::Row {
                db,
                coll,
                op,
                key,
                after_key,
                before,
                after,
                ..
            } => {
                // An update of a shard key value: the before row has the
                // old key, the after row the new one.
                let before = before.map(|v| row(&key, v)).transpose()?;
                let after = after.map(|v| row(&after_key, v)).transpose()?;
                (db, coll, op, before, after)
            }
            Change::Truncate { db, coll } => {
                (db, coll, Op::Truncate, None, None)
            }
            other => {
                return Err(SourceError::Other(anyhow::anyhow!(
                    "mongodb source: {other:?} is not an event"
                )));
            }
        };
        let ts_ms = i64::from(cp.cluster_time.0) * 1000;
        let source = SourceInfo {
            version: concat!("deltaforge-", env!("CARGO_PKG_VERSION"))
                .to_string(),
            connector: "mongodb".to_string(),
            name: self.src.pipeline.clone(),
            ts_ms,
            db,
            schema: None,
            table: coll,
            snapshot: None,
            // The cluster time only grows in commit order (the changes of
            // one transaction share it).
            position: SourcePosition {
                commit_version: Some(cluster_version(cp.cluster_time)),
                ..Default::default()
            },
        };
        let mut ev = Event::new_row(
            EventId::mongodb_row(&self.lineage, cp.cluster_time, cp.seq),
            source,
            op,
            before,
            after,
            TypeMapping::V2,
            ts_ms,
            0,
        )
        .with_tenant(self.src.tenant.clone());
        // The position before the open transaction (`last` moves only at
        // a commit or an idle boundary), with the copy's progress of now.
        ev = ev.with_checkpoint(self.checkpoint(&self.last));
        ev.transaction = self.tx_id.as_ref().map(|id| Transaction {
            id: id.clone(),
            total_order: None,
            data_collection_order: None,
            split: false,
        });
        Ok(ev)
    }
}

impl crate::online_snapshot::Stream<Mg> for Emit<'_> {
    fn commit_version(&mut self, pos: &MongoPos) -> u64 {
        cluster_version(pos.cluster_time)
    }

    fn source_id(&self) -> &str {
        &self.src.id
    }

    fn pipeline(&self) -> &str {
        &self.src.pipeline
    }

    fn at_tx_boundary(&self) -> bool {
        self.tx_id.is_none()
    }

    fn position(&self) -> MongoPos {
        MongoPos::of(&self.last)
    }

    fn seen(&self) -> (u32, u32) {
        self.seen
    }

    fn chunks_allowed(&self) -> bool {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        online::fresh_enough(now, self.seen, self.history_secs)
    }

    fn received(&mut self, _pos: &MongoPos) {
        // The stream's position is what it handed over: nothing to move.
    }

    fn set_progress(&mut self, members: Option<Arc<str>>) {
        self.progress = members.unwrap_or_else(|| Arc::from(""));
    }

    fn checkpoint_at(&self, pos: &MongoPos) -> CheckpointMeta {
        debug_assert_eq!(*pos, MongoPos::of(&self.last));
        self.checkpoint(&MongoCheckpoint {
            cluster_time: pos.cluster_time,
            seq: pos.seq,
            ..self.last.clone()
        })
    }

    fn completing(
        &self,
        pos: &MongoPos,
        generation: u64,
        chain: &str,
    ) -> CheckpointMeta {
        CheckpointMeta::from_vec(checkpoint::encode(&MongoCheckpoint {
            cluster_time: pos.cluster_time,
            seq: pos.seq,
            snapshot_completed: Some(generation),
            snapshot_chain: Some(chain.to_string()),
            ..self.last.clone()
        }))
    }

    async fn send(&mut self, item: SourceItem) -> Result<(), ()> {
        self.tx.send(item).await.map_err(|_| ())
    }
}

impl MongodbSource {
    /// Record the source's lineage (its replica set): recovery relates
    /// snapshot state and checkpoints to it. A lineage of another engine
    /// under this source id is refused.
    async fn record_lineage(&self, replica_set: &str) -> SourceResult<()> {
        use storage::adapters::schema_key::LineageDescriptor;
        use storage::adapters::source_lineage;
        if let Some(r) =
            source_lineage::load(&self.backend, &self.tenant, &self.id)
                .await
                .map_err(SourceError::Other)?
            && !matches!(
                r.current.descriptor,
                LineageDescriptor::Mongodb { .. }
            )
        {
            return Err(SourceError::Lineage {
                details: format!(
                    "source {} has the lineage of another engine: {:?}",
                    self.id, r.current.descriptor
                )
                .into(),
            });
        }
        let descriptor = LineageDescriptor::mongodb(replica_set)
            .map_err(SourceError::Other)?;
        // The lineage, and the registry scope the schema versions are
        // registered under (shared with the pipeline's schema loader).
        crate::registry_scope::establish_scope(
            &self.backend,
            &self.registry_scope,
            &self.tenant,
            &self.id,
            descriptor,
        )
        .await
        .map_err(|e| SourceError::Other(anyhow::anyhow!("{e}")))?;
        Ok(())
    }

    fn incident(
        &self,
        reason: ReasonCode,
        class: &str,
        table: Option<&str>,
        action: ActionCode,
        cause: SourceError,
    ) -> SourceError {
        source_incident(&self.id, reason, class, table, action, cause)
    }

    fn token(raw: &[u8]) -> SourceResult<ResumeToken> {
        mongodb::bson::from_slice::<ResumeToken>(raw).map_err(|e| {
            SourceError::Checkpoint {
                details: format!("the resume token is not valid: {e}").into(),
            }
        })
    }

    /// The change stream after `after` (a resume token), or from now.
    async fn open(
        &self,
        client: &Client,
        sel: &Selection,
        after: Option<&[u8]>,
    ) -> SourceResult<Result<ChangeStream<RawDocumentBuf>, mongodb::error::Error>>
    {
        let token = after.map(Self::token).transpose()?;
        let pipeline: Vec<Document> =
            vec![sel.match_stage(), doc! {"$changeStreamSplitLargeEvent": {}}];
        let before = match self.before_images {
            BeforeImages::Off => FullDocumentBeforeChangeType::Off,
            BeforeImages::WhenAvailable => {
                FullDocumentBeforeChangeType::WhenAvailable
            }
            BeforeImages::Required => FullDocumentBeforeChangeType::Required,
        };
        let database;
        let watch = match sel.scope() {
            Scope::Database(db) => {
                database = client.database(&db);
                database.watch()
            }
            Scope::Deployment => client.watch(),
        };
        let watch = watch
            .pipeline(pipeline)
            .full_document(FullDocumentType::Required)
            .full_document_before_change(before)
            .max_await_time(Duration::from_secs(1));
        let watch = match token {
            Some(t) => watch.start_after(t),
            None => watch,
        };
        Ok(watch.await.map(|s| s.with_type::<RawDocumentBuf>()))
    }

    /// Opens the stream, reconnecting with backoff on resumable errors.
    async fn open_retrying(
        &self,
        client: &Client,
        sel: &Selection,
        after: Option<&[u8]>,
        cancel: &CancellationToken,
    ) -> SourceResult<ChangeStream<RawDocumentBuf>> {
        let mut backoff = Duration::from_secs(1);
        loop {
            match self.open(client, sel, after).await? {
                Ok(s) => return Ok(s),
                Err(e) => match classify(&e) {
                    StreamAction::Resume => {
                        warn!(source_id = %self.id, error = %e, "the change stream did not open; retrying");
                        tokio::select! {
                            _ = cancel.cancelled() => return Err(SourceError::Cancelled),
                            _ = tokio::time::sleep(backoff) => {}
                        }
                        backoff = (backoff * 2).min(MAX_BACKOFF);
                    }
                    action => return Err(self.stream_error(action, e)),
                },
            }
        }
    }

    fn stream_error(
        &self,
        action: StreamAction,
        e: mongodb::error::Error,
    ) -> SourceError {
        let cause = SourceError::Checkpoint {
            details: format!("change stream: {e}").into(),
        };
        match action {
            StreamAction::HistoryLost => self.incident(
                ReasonCode::MongodbHistoryLost,
                "history_lost",
                None,
                ActionCode::Resnapshot,
                cause,
            ),
            StreamAction::ImageMissing => self.incident(
                ReasonCode::MongodbImageMissing,
                "image_missing",
                None,
                ActionCode::Resnapshot,
                SourceError::Schema {
                    details: format!("change stream: {e}").into(),
                },
            ),
            _ => SourceError::Other(anyhow::anyhow!(
                "mongodb change stream: {e}"
            )),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_inner(
        &self,
        tx: SourceTx,
        chkpt: Arc<dyn CheckpointStore>,
        cancel: CancellationToken,
        paused: Arc<AtomicBool>,
        pause_notify: Arc<Notify>,
        ready: SourceReady,
        boundary: CaptureBoundary,
    ) -> SourceResult<()> {
        let client = Client::with_uri_str(self.uri.expose())
            .await
            .map_err(|e| connect_error("connect", e))?;
        let server = check_server(&client).await?;
        let lineage = hex::encode(server.lineage);
        let _ = self.lineage_seen.set(lineage.clone());
        let stored = chkpt.get_raw(&self.id).await.map_err(|e| {
            SourceError::Checkpoint {
                details: format!("read the checkpoint: {e}").into(),
            }
        })?;
        // The committed stream position, if the sinks hold one (a snapshot
        // position is the generation driver's).
        let stream_resume = match &stored {
            Some(raw) if !checkpoint::is_snapshot(raw) => {
                Some(checkpoint::decode(raw).ok_or_else(|| {
                    SourceError::Checkpoint {
                        details:
                            "the stored checkpoint is not a MongoDB checkpoint"
                                .into(),
                    }
                })?)
            }
            _ => None,
        };
        if let Some(cp) = &stream_resume
            && cp.lineage != lineage
        {
            return Err(self.incident(
                ReasonCode::MongodbLineageChanged,
                "replica_set",
                None,
                ActionCode::UseNewSourceId,
                SourceError::Lineage {
                    details: format!(
                        "the checkpoint belongs to deployment {}, the server is {lineage}",
                        cp.lineage
                    )
                    .into(),
                },
            ));
        }
        self.record_lineage(&lineage).await?;
        let versions = Arc::new(Versions::new(
            Arc::clone(&self.registry),
            self.registry_scope.clone(),
        ));
        let sel = Selection::new(&self.collections)
            .map_err(|e| SourceError::Incompatible { details: e.into() })?;
        // The snapshot decision is the generation driver's.
        let (start, inputs) = self
            .decide_snapshot(
                &chkpt,
                PersistedLineage::Mongodb {
                    replica_set: server.lineage,
                },
            )
            .await?;
        let mut prep: Option<OnlinePrep> = None;
        let mut opened = None;
        let (start_cp, origin) = match start {
            Start::Stream { completed_anchor } => {
                match (stream_resume, completed_anchor) {
                    (Some(cp), _) => (Some(cp), CaptureOrigin::Resume),
                    (None, Some(anchor)) => {
                        if anchor.lineage != lineage {
                            return Err(SourceError::Lineage {
                                details: "the completed snapshot belongs to \
                                          another deployment"
                                    .into(),
                            });
                        }
                        (Some(anchor), CaptureOrigin::Snapshot)
                    }
                    (None, None) if stored.is_none() => {
                        (None, CaptureOrigin::FirstStart)
                    }
                    (None, None) => {
                        return Err(SourceError::Checkpoint {
                            details: format!(
                                "source {}: the sinks hold a snapshot position \
                                 and no generation completes it",
                                self.id
                            )
                            .into(),
                        });
                    }
                }
            }
            Start::Resume { version, control } => {
                let p = self
                    .resume_online_generation(
                        version,
                        *control,
                        inputs.as_ref().expect("a generation has its inputs"),
                        &lineage,
                        &cancel,
                    )
                    .await?;
                let start = p.start.clone();
                prep = Some(p);
                (Some(start), CaptureOrigin::Snapshot)
            }
            Start::Generation { version, control } => {
                info!(source_id = %self.id, generation = control.generation, "starting the online snapshot generation");
                // The stream starts at the sinks' floor, or now (opened
                // before the plan: a collection created before it is
                // planned).
                let anchor = match self
                    .generation_floor(version, &control, &lineage)
                    .await?
                {
                    Some(f) => f,
                    None => {
                        let s = self
                            .open_retrying(&client, &sel, None, &cancel)
                            .await?;
                        let a = stream_start(&s, &lineage)?;
                        opened = Some(s);
                        a
                    }
                };
                let p = self
                    .start_online_generation(
                        &client,
                        version,
                        *control,
                        inputs.as_ref().expect("a generation has its inputs"),
                        anchor,
                        &tx,
                        &cancel,
                    )
                    .await?;
                let start = p.start.clone();
                prep = Some(p);
                (Some(start), CaptureOrigin::Snapshot)
            }
        };
        let mut stream = match opened {
            Some(s) => s,
            None => {
                self.open_retrying(
                    &client,
                    &sel,
                    start_cp.as_ref().map(|c| c.token.as_slice()),
                    &cancel,
                )
                .await?
            }
        };
        // A first start: the opened stream's start position.
        let start_cp = match start_cp {
            Some(c) => c,
            None => stream_start(&stream, &lineage)?,
        };
        chkpt
            .initialize_sink_checkpoints(
                &self.id,
                &checkpoint::encode(&start_cp),
            )
            .await
            .map_err(|e| SourceError::Checkpoint {
                details: format!("initialize the sink checkpoints: {e}").into(),
            })?;
        let grouping = match server.topology {
            Topology::ReplicaSet => Grouping::Session,
            Topology::Sharded => Grouping::Sharded,
        };
        let mut txns =
            Txns::resumed(grouping, start_cp.cluster_time, start_cp.seq);
        // An idle boundary's time (or a start one tick before a token's): a
        // later change at or before it fails closed.
        let mut floor =
            (start_cp.seq == u32::MAX).then_some(start_cp.cluster_time);
        let mut resume: Option<Vec<u8>> = Some(start_cp.token.clone());
        let capture_start = CaptureStart::Mongodb {
            origin,
            lineage: lineage.clone(),
            cluster_time: start_cp.cluster_time,
        };
        // An online copy starts once its stream is open; its capture
        // boundary is published when it completes.
        let mut chunk_rx = None;
        let mut chunked = None;
        if let Some(p) = prep.take() {
            let watch = (
                inputs.clone().expect("a generation has its inputs"),
                self.incidents(),
                Arc::clone(&self.snapshot_cohort),
                cancel.clone(),
                (boundary.clone(), capture_start.clone()),
            );
            let (driver, rx) = crate::online_snapshot::ChunkDriver::start(
                crate::online_snapshot::ChunkedStart {
                    owner: crate::online_snapshot::Owner::Generation {
                        queue: self.queue(),
                        chain: p.control.snapshot_chain.clone(),
                        generation: p.control.generation,
                        anchor: p.anchor,
                        on_terminal: Box::new(move || {
                            crate::snapshot_driver::spawn_completion_watch(
                                watch.0, watch.1, watch.2, watch.3, watch.4,
                            )
                        }),
                    },
                    run: p.run,
                    lineage: p.control.lineage.clone(),
                    cursor: p.cursor,
                    seq: p.seq,
                    hold: p.hold,
                    chunk_size: self.snapshot.chunk_size,
                    max_window_keys: self.snapshot.max_window_keys,
                    page_size: self.snapshot.discovery_page_size,
                    lanes: self.snapshot.max_parallel_tables,
                    reader: online::Reader {
                        versions: Arc::clone(&versions),
                        source_id: self.id.clone(),
                        sharded: server.topology == Topology::Sharded,
                        client: client.clone(),
                        lineage: p.control.lineage.clone(),
                        tenant: self.tenant.clone(),
                        json_mode: self.json_mode,
                        generation: p.control.generation,
                    },
                    permits: p.permits,
                },
            )
            .map_err(SourceError::Other)?;
            chunked = Some(Box::new(driver));
            chunk_rx = Some(rx);
        }
        ready.mark();
        if chunked.is_none() {
            boundary.publish(capture_start);
        }
        if server.topology == Topology::ReplicaSet {
            self.oplog_window(&client).await;
        }
        let mut window_at = Instant::now();
        info!(source_id = %self.id, lineage = %lineage, topology = ?server.topology, origin = ?origin, "mongodb change stream open");
        let mut emit = Emit {
            src: self,
            tx: &tx,
            lineage: lineage.clone(),
            replica_set: server.lineage,
            sharded: server.topology == Topology::Sharded,
            versions: Arc::clone(&versions),
            tx_id: None,
            seen: start_cp.cluster_time,
            last: start_cp,
            tx_first: 0,
            history_secs: online::history_window_secs(&client).await,
            progress: chunked
                .as_ref()
                .map_or_else(|| Arc::from(""), |d| d.members()),
            chunked,
        };
        emit.step().await?;
        // Table jobs: a run id (a job records the run copying it) and a
        // timer, so an idle stream still takes them. An interrupted job is
        // taken before any change: a position without its mark would make
        // it copy again from its start.
        let job_run = format!("{:032x}", rand::random::<u128>());
        if emit.chunked.is_none()
            && let Some(rx) =
                emit.poll_jobs(&chkpt, &job_run, &client, &cancel).await?
        {
            chunk_rx = Some(rx);
        }
        let mut job_poll = tokio::time::interval(JOB_POLL);
        job_poll
            .set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        job_poll.reset();
        let mut job_due = false;
        let mut splits = Splits::default();
        let mut last_idle = Instant::now();
        let mut backoff = Duration::from_secs(1);
        loop {
            while paused.load(Ordering::SeqCst) {
                tokio::select! {
                    _ = cancel.cancelled() => return Ok(()),
                    _ = pause_notify.notified() => {}
                    _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                }
            }
            // The getMore runs in its own task, which gives the stream back
            // with the result: the copy's reader results are taken while it
            // waits, and no getMore is ever cancelled half way.
            let mut get_more = tokio::spawn(async move {
                let r = stream.next_if_any().await;
                (stream, r)
            });
            let next = loop {
                tokio::select! {
                    _ = cancel.cancelled() => {
                        get_more.abort();
                        return Ok(());
                    }
                    Some(r) = crate::online_snapshot::recv(&mut chunk_rx) => {
                        emit.on_result(r).await?;
                        if emit.chunked.is_none() {
                            chunk_rx = None;
                        }
                    }
                    _ = job_poll.tick(), if emit.chunked.is_none() => {
                        // A transaction is open: MongoDB closes it only at
                        // the next change, so the pass runs there.
                        if emit.tx_id.is_some() {
                            job_due = true;
                        } else if let Some(rx) =
                            emit.poll_jobs(&chkpt, &job_run, &client, &cancel).await?
                        {
                            job_due = false;
                            chunk_rx = Some(rx);
                        }
                    }
                    j = &mut get_more => {
                        let (s, r) = j.map_err(|e| {
                            SourceError::Other(anyhow::anyhow!(
                                "the change stream task ended: {e}"
                            ))
                        })?;
                        stream = s;
                        break r;
                    }
                }
            };
            match next {
                Ok(Some(raw)) => {
                    backoff = Duration::from_secs(1);
                    if raw
                        .get_document("splitEvent")
                        .is_ok_and(|s| s.get_i32("fragment") == Ok(1))
                    {
                        counter!("deltaforge_source_mongodb_split_events_total", "pipeline" => self.pipeline.clone(), "source" => self.id.clone()).increment(1);
                    }
                    let Some(whole) =
                        splits.push(raw).map_err(|e| SourceError::Schema {
                            details: format!("a split change event: {e}")
                                .into(),
                        })?
                    else {
                        continue;
                    };
                    let token = whole
                        .get_document("_id")
                        .map(|d| d.as_bytes().to_vec())
                        .map_err(|e| SourceError::Schema {
                            details: format!("a change event without _id: {e}")
                                .into(),
                        })?;
                    let decoded = decode(
                        &whole,
                        &sel,
                        self.json_mode,
                        self.before_images,
                    )
                    .map_err(|e| self.decode_error(e))?;
                    resume = Some(token.clone());
                    for d in [decoded] {
                        match &d.change {
                            Change::Ignore => continue,
                            Change::Invalidated => {
                                info!(source_id = %self.id, "the change stream was invalidated; reopening after it");
                                counter!("deltaforge_source_mongodb_resumes_total", "pipeline" => self.pipeline.clone(), "source" => self.id.clone(), "cause" => "invalidated").increment(1);
                                stream = self
                                    .open_retrying(
                                        &client,
                                        &sel,
                                        Some(&token),
                                        &cancel,
                                    )
                                    .await?;
                                continue;
                            }
                            Change::RenamedIn { to, .. } => {
                                return Err(self.incident(
                                    ReasonCode::MongodbCollectionRenamed,
                                    "renamed_in",
                                    Some(to),
                                    ActionCode::Resnapshot,
                                    SourceError::Incompatible {
                                        details: format!(
                                            "collection {to} was renamed into the selection"
                                        )
                                        .into(),
                                    },
                                ));
                            }
                            Change::Row { .. } | Change::Truncate { .. } => {}
                        }
                        if let Some(f) = floor
                            && d.cluster_time <= f
                        {
                            return Err(SourceError::Checkpoint {
                                details: format!(
                                    "a change at cluster time {:?} came after the idle position \
                                     {f:?}; the position cannot be proven",
                                    d.cluster_time
                                )
                                .into(),
                            });
                        }
                        floor = None;
                        let now = std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .map(|d| d.as_secs_f64())
                            .unwrap_or(0.0);
                        gauge!("deltaforge_source_mongodb_lag_seconds", "pipeline" => self.pipeline.clone(), "source" => self.id.clone())
                            .set((now - f64::from(d.cluster_time.0)).max(0.0));
                        emit.seen = emit.seen.max(d.cluster_time);
                        for out in txns.push(d, &lineage) {
                            // A job pass that waited for a transaction to
                            // close: between its commit and the next begin.
                            if job_due
                                && matches!(out, Out::Begin(_))
                                && emit.chunked.is_none()
                                && emit.tx_id.is_none()
                            {
                                job_due = false;
                                if let Some(rx) = emit
                                    .poll_jobs(
                                        &chkpt, &job_run, &client, &cancel,
                                    )
                                    .await?
                                {
                                    chunk_rx = Some(rx);
                                }
                            }
                            emit.out(out).await?;
                        }
                    }
                }
                Ok(None) => {
                    // A closed cursor (the server ended the stream): reopen
                    // after the last whole event.
                    if !stream.is_alive() {
                        counter!("deltaforge_source_mongodb_resumes_total", "pipeline" => self.pipeline.clone(), "source" => self.id.clone(), "cause" => "closed").increment(1);
                        splits = Splits::default();
                        stream = self
                            .open_retrying(
                                &client,
                                &sel,
                                resume.as_deref(),
                                &cancel,
                            )
                            .await?;
                        continue;
                    }
                    // No position while an event is half put together.
                    if splits.is_open() {
                        continue;
                    }
                    for out in txns.idle() {
                        emit.out(out).await?;
                    }
                    let Some(pbrt) = stream.resume_token() else {
                        continue;
                    };
                    let Ok(bytes) = mongodb::bson::to_vec(&pbrt) else {
                        continue;
                    };
                    if resume.as_deref() == Some(bytes.as_slice()) {
                        continue;
                    }
                    resume = Some(bytes.clone());
                    // While a copy runs, every idle batch moves the
                    // position: its chunks wait for the stream to pass them.
                    if emit.chunked.is_none()
                        && last_idle.elapsed() < IDLE_BOUNDARY_EVERY
                    {
                        continue;
                    }
                    // The position just before the token's time: a change
                    // at that time can still follow.
                    let Some(ct) =
                        token_cluster_time(&bytes).and_then(tick_before)
                    else {
                        continue;
                    };
                    if !txns.before(ct) {
                        continue;
                    }
                    let cp = MongoCheckpoint::new(
                        lineage.clone(),
                        ct,
                        u32::MAX,
                        bytes,
                    );
                    emit.idle_boundary(cp).await?;
                    txns = Txns::resumed(grouping, ct, u32::MAX);
                    floor = Some(ct);
                    last_idle = Instant::now();
                    // The oplog of a sharded cluster is not visible
                    // through mongos.
                    if server.topology == Topology::ReplicaSet
                        && window_at.elapsed() >= Duration::from_secs(300)
                    {
                        self.oplog_window(&client).await;
                        window_at = Instant::now();
                    }
                }
                Err(e) => match classify(&e) {
                    StreamAction::Resume => {
                        warn!(source_id = %self.id, error = %e, "the change stream failed; reopening");
                        counter!("deltaforge_source_mongodb_resumes_total", "pipeline" => self.pipeline.clone(), "source" => self.id.clone(), "cause" => "stream_error").increment(1);
                        tokio::select! {
                            _ = cancel.cancelled() => return Ok(()),
                            _ = tokio::time::sleep(backoff) => {}
                        }
                        backoff = (backoff * 2).min(MAX_BACKOFF);
                        splits = Splits::default();
                        stream = self
                            .open_retrying(
                                &client,
                                &sel,
                                resume.as_deref(),
                                &cancel,
                            )
                            .await?;
                    }
                    action => return Err(self.stream_error(action, e)),
                },
            }
        }
    }

    /// The oplog window metric (when the source can read the oplog).
    async fn oplog_window(&self, client: &Client) {
        if let Some(w) = super::health::oplog_window_secs(client).await {
            gauge!("deltaforge_source_mongodb_oplog_window_seconds", "pipeline" => self.pipeline.clone(), "source" => self.id.clone())
                .set(w as f64);
        }
    }

    fn decode_error(&self, e: DecodeError) -> SourceError {
        match &e {
            DecodeError::ImageMissing { db, coll } => self.incident(
                ReasonCode::MongodbImageMissing,
                "image_missing",
                Some(&format!("{db}.{coll}")),
                ActionCode::Resnapshot,
                SourceError::Schema {
                    details: e.to_string().into(),
                },
            ),
            DecodeError::Malformed(_) => SourceError::Schema {
                details: e.to_string().into(),
            },
        }
    }
}

#[async_trait]
impl Source for MongodbSource {
    async fn run_queue(
        &self,
        tx: SourceTx,
        chkpt: Arc<dyn CheckpointStore>,
    ) -> SourceHandle {
        let cancel = CancellationToken::new();
        let paused = Arc::new(AtomicBool::new(false));
        let pause_notify = Arc::new(Notify::new());
        let ready = SourceReady::new();
        let boundary = CaptureBoundary::new();
        let this = self.clone();
        let (c, p, n, r, b) = (
            cancel.clone(),
            Arc::clone(&paused),
            Arc::clone(&pause_notify),
            ready.clone(),
            boundary.clone(),
        );
        let join = tokio::spawn(async move {
            let res = this.run_inner(tx, chkpt, c, p, n, r, b).await;
            if let Err(e) = &res {
                tracing::error!(error = ?e, "mongodb source ended with an error");
            }
            res
        });
        SourceHandle {
            cancel,
            paused,
            pause_notify,
            join,
            ready,
            boundary,
        }
    }

    fn compare_checkpoints(&self, a: &[u8], b: &[u8]) -> CheckpointOrder {
        checkpoint::compare(a, b)
    }

    fn checkpoint_generation_start(
        &self,
        prev: Option<&[u8]>,
        start: &deltaforge_core::GenerationStart,
    ) -> deltaforge_core::CheckpointStart {
        crate::snapshot_position::checkpoint_start(
            &checkpoint::MongodbOrder,
            prev,
            self.lineage_seen.get().map(String::as_str),
            start,
        )
    }

    fn checkpoint_is_snapshot(&self, raw: &[u8]) -> bool {
        checkpoint::is_snapshot(raw)
    }

    fn set_snapshot_cohort(&self, cohort: deltaforge_core::SnapshotCohort) {
        self.snapshot_cohort.lock().expect("not poisoned").cohort =
            Some(cohort);
    }

    fn resume_exclusions(&self) -> Vec<String> {
        self.snapshot_cohort
            .lock()
            .expect("not poisoned")
            .resume_exclusions
            .clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_topology_comes_from_hello() {
        assert_eq!(
            topology_of(&doc! {"msg": "isdbgrid"}).unwrap(),
            Topology::Sharded
        );
        assert_eq!(
            topology_of(&doc! {"setName": "rs0"}).unwrap(),
            Topology::ReplicaSet
        );
        let e = topology_of(&doc! {"isWritablePrimary": true}).unwrap_err();
        assert!(
            e.to_string().contains("replica set or a sharded cluster"),
            "{e}"
        );
    }

    #[test]
    fn members_of_a_sharded_cluster_are_refused() {
        // A config server member: hello has configsvr.
        let e =
            topology_of(&doc! {"setName": "cfg", "configsvr": 2}).unwrap_err();
        assert!(e.to_string().contains("mongos"), "{e}");
        // A shard member: serverStatus has a sharding section.
        assert!(shard_member(
            &doc! {"sharding": {"configsvrConnectionString": "cfg/x"}}
        ));
        assert!(!shard_member(&doc! {"repl": {"setName": "rs0"}}));
    }

    #[test]
    fn stream_errors_are_classified() {
        assert_eq!(classify_code(286, false), StreamAction::HistoryLost);
        assert_eq!(classify_code(280, true), StreamAction::Fatal);
        assert_eq!(classify_code(464, false), StreamAction::Fatal);
        assert_eq!(classify_code(47, false), StreamAction::ImageMissing);
        for code in [11602, 43, 91, 189] {
            assert_eq!(
                classify_code(code, false),
                StreamAction::Resume,
                "{code}"
            );
        }
        assert_eq!(classify_code(12345, true), StreamAction::Resume);
        assert_eq!(classify_code(12345, false), StreamAction::Fatal);
    }

    #[test]
    fn a_token_position_is_one_tick_before_its_time() {
        assert_eq!(tick_before((100, 5)), Some((100, 4)));
        assert_eq!(tick_before((100, 0)), Some((99, u32::MAX)));
        assert_eq!(tick_before((0, 0)), None);
    }

    #[test]
    fn the_cluster_time_is_read_from_a_token() {
        let data = format!(
            "82{:08X}{:08X}2B042C0100296E5A1004",
            1_700_000_000u32, 7u32
        );
        let token = mongodb::bson::rawdoc! {"_data": data};
        assert_eq!(
            token_cluster_time(token.as_bytes()),
            Some((1_700_000_000, 7))
        );
        let other = mongodb::bson::rawdoc! {"_data": "01ABCD"};
        assert_eq!(token_cluster_time(other.as_bytes()), None);
    }

    #[test]
    fn mongodb_watermarks_order_by_position_and_lineage() {
        use crate::durable_checkpoint::SourceCheckpointComparator;
        use deltaforge_core::CheckpointComparator;
        let wm = |rs: u8, ct: (u32, u32), seq: u32| {
            DurableWatermark::new(
                PersistedLineage::Mongodb {
                    replica_set: [rs; 12],
                },
                WmPos::MongodbStream {
                    cluster_time: ct,
                    seq,
                },
            )
            .to_bytes()
        };
        let c = SourceCheckpointComparator;
        assert_eq!(
            c.order(&wm(1, (5, 1), 1), &wm(1, (5, 1), 0)),
            CheckpointOrder::After
        );
        assert_eq!(
            c.order(&wm(1, (5, 0), 9), &wm(1, (5, 1), 0)),
            CheckpointOrder::Before
        );
        assert_eq!(
            c.order(&wm(1, (5, 1), 0), &wm(1, (5, 1), 0)),
            CheckpointOrder::Equal
        );
        assert_eq!(
            c.order(&wm(1, (5, 1), 0), &wm(2, (5, 1), 0)),
            CheckpointOrder::Incomparable
        );
    }
}
