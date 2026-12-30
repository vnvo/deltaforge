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
    SourceHandle, SourceInfo, SourceItem, SourceReady, SourceResult, SourceTx,
    Transaction, TypeMapping,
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
use super::selection::{Scope, Selection};
use super::txn::{Out, Txns};
use crate::credentials::ProtectedDsn;
use crate::durable_checkpoint::{DurableWatermark, WmPos};
use crate::snapshot_generation::PersistedLineage;

/// The oldest supported server.
const MIN_MAJOR: u32 = 7;
/// How often an idle stream moves the sinks' position.
const IDLE_BOUNDARY_EVERY: Duration = Duration::from_secs(10);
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

/// What the server checks found.
pub(crate) struct Server {
    pub(crate) replica_set: [u8; 12],
    pub(crate) operation_time: (u32, u32),
}

fn connect_error(what: &str, e: mongodb::error::Error) -> SourceError {
    SourceError::Connect {
        details: format!("{what}: {e}").into(),
    }
}

/// The server's version (7.0+), its topology (a replica set; a sharded
/// cluster comes later) and its replica set id.
pub(crate) async fn check_server(client: &Client) -> SourceResult<Server> {
    let admin = client.database("admin");
    let hello = admin
        .run_command(doc! {"hello": 1})
        .await
        .map_err(|e| connect_error("hello", e))?;
    if hello.get_str("msg") == Ok("isdbgrid") {
        return Err(SourceError::Incompatible {
            details: "the server is a sharded cluster (mongos); sharded clusters are \
                      not supported yet"
                .into(),
        });
    }
    if hello.get_str("setName").is_err() {
        return Err(SourceError::Incompatible {
            details:
                "the server is not a replica set member; change streams need a \
                      replica set"
                    .into(),
        });
    }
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
    let cfg = admin
        .run_command(doc! {"replSetGetConfig": 1})
        .await
        .map_err(|e| SourceError::Permission {
            details: format!(
                "replSetGetConfig (the replica set id; the clusterMonitor role has it): {e}"
            )
            .into(),
        })?;
    let replica_set = cfg
        .get_document("config")
        .and_then(|c| c.get_document("settings"))
        .and_then(|s| s.get_object_id("replicaSetId"))
        .map_err(|e| SourceError::Incompatible {
            details: format!("the replica set has no replicaSetId: {e}").into(),
        })?
        .bytes();
    let operation_time = hello
        .get_timestamp("operationTime")
        .map(|t| (t.time, t.increment))
        .unwrap_or((0, 0));
    Ok(Server {
        replica_set,
        operation_time,
    })
}

/// The row of a change: the key columns and `document`.
fn row(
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
    tx_id: Option<String>,
    /// The position before the current transaction (the last commit's, or
    /// the stream's start): every row of a transaction carries it, so a
    /// resume sends the transaction again from its start.
    before: Option<CheckpointMeta>,
}

impl Emit<'_> {
    async fn send(&self, item: SourceItem) -> SourceResult<()> {
        self.tx.send(item).await.map_err(|_| SourceError::Cancelled)
    }

    fn boundary(&self, cp: &MongoCheckpoint) -> SourceBoundary {
        SourceBoundary {
            checkpoint: CheckpointMeta::from_slice(&checkpoint::encode(cp)),
            durable_watermark: Some(Arc::from(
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
        }
    }

    async fn out(&mut self, out: Out) -> SourceResult<()> {
        match out {
            Out::Begin(id) => {
                self.tx_id = Some(id.clone());
                self.send(SourceItem::TxBegin { tx_id: id }).await
            }
            Out::Commit(id, cp) => {
                self.tx_id = None;
                let boundary = self.boundary(&cp);
                self.before = Some(boundary.checkpoint.clone());
                self.send(SourceItem::TxCommit {
                    tx_id: id,
                    boundary,
                })
                .await
            }
            Out::Row(d, cp) => {
                let ev = self.event(*d, &cp)?;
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
                before,
                after,
            } => {
                let before = before.map(|v| row(&key, v)).transpose()?;
                let after = after.map(|v| row(&key, v)).transpose()?;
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
            position: Default::default(),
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
        if let Some(b) = &self.before {
            ev = ev.with_checkpoint(b.clone());
        }
        ev.transaction = self.tx_id.as_ref().map(|id| Transaction {
            id: id.clone(),
            total_order: None,
            data_collection_order: None,
            split: false,
        });
        Ok(ev)
    }
}

impl MongodbSource {
    fn incident(
        &self,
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
                id: self.id.clone(),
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
                e.text(K::SourceId, &self.id).text(K::ReasonClass, class);
                if let Some(t) = table {
                    e.text(K::Table, t);
                }
            })
            .with_actions(&[action]);
        SourceError::incident(draft, cause)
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
                ActionCode::InspectLogs,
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
        let lineage = hex::encode(server.replica_set);
        let stored = match chkpt.get_raw(&self.id).await.map_err(|e| {
            SourceError::Checkpoint {
                details: format!("read the checkpoint: {e}").into(),
            }
        })? {
            None => None,
            Some(raw) => Some(checkpoint::decode(&raw).ok_or_else(|| {
                SourceError::Checkpoint {
                    details:
                        "the stored checkpoint is not a MongoDB checkpoint"
                            .into(),
                }
            })?),
        };
        if let Some(cp) = &stored
            && cp.lineage != lineage
        {
            return Err(self.incident(
                ReasonCode::MongodbLineageChanged,
                "replica_set",
                None,
                ActionCode::UseNewSourceId,
                SourceError::Lineage {
                    details: format!(
                        "the checkpoint belongs to replica set {}, the server is {lineage}",
                        cp.lineage
                    )
                    .into(),
                },
            ));
        }
        let sel = Selection::new(&self.collections)
            .map_err(|e| SourceError::Incompatible { details: e.into() })?;
        let mut txns = match &stored {
            Some(cp) => Txns::resumed(cp.cluster_time, cp.seq),
            None => Txns::default(),
        };
        // An idle boundary's time: a later change at or before it fails
        // closed.
        let mut floor = stored
            .as_ref()
            .filter(|cp| cp.seq == u32::MAX)
            .map(|cp| cp.cluster_time);
        let mut resume: Option<Vec<u8>> =
            stored.as_ref().map(|cp| cp.token.clone());
        let mut stream = self
            .open_retrying(&client, &sel, resume.as_deref(), &cancel)
            .await?;
        boundary.publish(CaptureStart::Mongodb {
            origin: if stored.is_some() {
                CaptureOrigin::Resume
            } else {
                CaptureOrigin::FirstStart
            },
            lineage: lineage.clone(),
            cluster_time: stored
                .as_ref()
                .map(|cp| cp.cluster_time)
                .unwrap_or(server.operation_time),
        });
        ready.mark();
        self.oplog_window(&client).await;
        let mut window_at = Instant::now();
        info!(source_id = %self.id, replica_set = %lineage, resumed = stored.is_some(), "mongodb change stream open");
        let mut emit = Emit {
            src: self,
            tx: &tx,
            lineage: lineage.clone(),
            replica_set: server.replica_set,
            tx_id: None,
            before: None,
        };
        emit.before = match &stored {
            Some(cp) => {
                Some(CheckpointMeta::from_slice(&checkpoint::encode(cp)))
            }
            // A first start: the stream's start position, when its token
            // shows its time.
            None => stream
                .resume_token()
                .and_then(|t| mongodb::bson::to_vec(&t).ok())
                .and_then(|bytes| {
                    token_cluster_time(&bytes).and_then(tick_before).map(|ct| {
                        CheckpointMeta::from_slice(&checkpoint::encode(
                            &MongoCheckpoint {
                                lineage: lineage.clone(),
                                cluster_time: ct,
                                seq: u32::MAX,
                                token: bytes,
                            },
                        ))
                    })
                }),
        };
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
            let next = tokio::select! {
                _ = cancel.cancelled() => return Ok(()),
                r = stream.next_if_any() => r,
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
                                    ActionCode::InspectLogs,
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
                        for out in txns.push(d, &lineage) {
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
                    if last_idle.elapsed() < IDLE_BOUNDARY_EVERY {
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
                    let cp = MongoCheckpoint {
                        lineage: lineage.clone(),
                        cluster_time: ct,
                        seq: u32::MAX,
                        token: bytes,
                    };
                    let b = emit.boundary(&cp);
                    emit.before = Some(b.checkpoint.clone());
                    emit.send(SourceItem::Boundary { boundary: b }).await?;
                    txns = Txns::resumed(ct, u32::MAX);
                    floor = Some(ct);
                    last_idle = Instant::now();
                    if window_at.elapsed() >= Duration::from_secs(300) {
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
                ActionCode::InspectLogs,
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
}

#[cfg(test)]
mod tests {
    use super::*;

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
