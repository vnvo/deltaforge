//! PostgreSQL CDC source implementation using logical replication.

use std::{
    collections::HashMap,
    sync::{Arc, atomic::AtomicBool},
    time::{Duration, Instant},
};

use async_trait::async_trait;
use deltaforge_config::{OnSchemaDrift, SnapshotMode};
use pgwire_replication::{Lsn, ReplicationClient};
use serde::{Deserialize, Serialize};
use storage::{ArcStorageBackend, DurableSchemaRegistry};
use tokio::sync::{Mutex, Notify};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use checkpoints::{CheckpointStore, CheckpointStoreExt};
use common::{AllowList, RetryPolicy, pause_until_resumed};

/// Retries of the first replication connect of a stream. After a takeover
/// (standby servers) the old server's connection can hold the slot until
/// PostgreSQL closes it (`wal_sender_timeout`, 60 s by default, after a
/// host loss). A short cap starts the stream within 5 seconds after the
/// slot is free, at the cost of one connection attempt every 5 seconds.
fn first_connect_retry() -> RetryPolicy {
    RetryPolicy::new(
        std::time::Duration::from_secs(1),
        std::time::Duration::from_secs(5),
        0.2,
        None,
    )
}
use deltaforge_core::incident::{
    ActionCode, CauseCode, Component, EvidenceKey as K, IncidentDraft,
    ReasonCode, Retryability, SafetyState,
};
use deltaforge_core::{
    CaptureOrigin, CaptureStart, CheckpointOrder, Source, SourceError,
    SourceHandle, SourceItem, SourceResult,
};
use storage::adapters::incidents::IncidentStore;

use crate::snapshot_generation::PersistedLineage;
use postgres_snapshot::IdentitySpec;

mod feedback_delay;
mod postgres_errors;
mod postgres_toast;
use postgres_errors::LoopControl;
pub use postgres_errors::{PostgresSourceError, PostgresSourceResult};

mod postgres_checkpoint_chain;
pub(crate) mod postgres_continuity;
mod postgres_helpers;
use postgres_helpers::{
    connect_replication_with_retries, ensure_publication_exists,
    ensure_slot_and_publication, prepare_replication_client,
};

pub mod postgres_adoption;
pub mod postgres_slot_owner;

pub mod postgres_rotation;
use postgres_slot_owner::prepare_snapshot_slot_anchor;

pub mod postgres_object;
pub mod postgres_publication;

mod postgres_activation_window;
mod postgres_builtin_types;
mod postgres_catalog_capture;
mod postgres_chunked;
pub mod postgres_decode;
pub mod postgres_event_schema;
mod postgres_jobs;
mod postgres_relation_binding;
mod postgres_schema_loader;
mod postgres_signal;
pub use postgres_schema_loader::{LoadedSchema, PostgresSchemaLoader};

mod postgres_event;
pub use postgres_event::RelationInfo;

pub mod postgres_event_id;
use postgres_event::*;
pub use postgres_event_id::pg_row_event_id;

pub mod postgres_identity;
pub use postgres_identity::{
    PgIdentityError, PgIdentityRaw, pg_identity_cell, pg_identity_kind,
    quote_ident, resolve_identity_kinds_many,
};

pub mod postgres_table_schema;
pub use postgres_table_schema::{PostgresColumn, PostgresTableSchema};

mod postgres_logical_message;

pub mod postgres_snapshot;
pub use postgres_snapshot::SnapshotProgress;

pub mod postgres_health;

use crate::failover::identity::{
    IdentityComparison, IdentityStore, ServerIdentity,
};
use crate::postgres::postgres_health::{
    PositionReachability, PostgresServerIdentity, check_position_reachability,
};
use crate::registry_scope::{
    RegistryError, ScopeChange, SharedRegistryScope, establish_scope,
};
use storage::adapters::LineageDescriptor;

// ============================================================================
// Checkpoint
// ============================================================================

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PostgresCheckpoint {
    pub lsn: String,
    pub tx_id: Option<u32>,
    /// The continuity stamp of the stream the position was read on: timeline,
    /// chain id and transition within the chain. All absent in checkpoints
    /// written before continuity was recorded; never partially present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeline: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chain: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transition: Option<u64>,
    /// On the position completing a snapshot generation (its anchor, with the
    /// anchor's continuity stamp): the generation and its snapshot chain.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_completed: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_chain: Option<String>,
    /// On a position emitted while a table job runs (and, once its last
    /// chunk is out, on positions still at that stream position): the job,
    /// its publish order and cursor. Orders positions at one stream position.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_job: Option<PgJobMark>,
}

/// A table job's mark on a stream position (see [`PostgresCheckpoint`]).
pub use crate::snapshot_jobs::JobMark as PgJobMark;

/// A snapshot generation's anchor: the slot's consistent point and the
/// continuity stamp of the server history it was taken on, when one was
/// recorded (all three members or none). A format-1 snapshot position
/// records the bare LSN text, read as an anchor without a stamp.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PgAnchor {
    pub lsn: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeline: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub chain: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transition: Option<u64>,
}

impl<'de> Deserialize<'de> for PgAnchor {
    fn deserialize<D: serde::Deserializer<'de>>(
        d: D,
    ) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Stamped {
            lsn: String,
            #[serde(default)]
            timeline: Option<u32>,
            #[serde(default)]
            chain: Option<String>,
            #[serde(default)]
            transition: Option<u64>,
        }
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Repr {
            Bare(String),
            Stamped(Stamped),
        }
        Ok(match Repr::deserialize(d)? {
            Repr::Bare(lsn) => PgAnchor {
                lsn,
                timeline: None,
                chain: None,
                transition: None,
            },
            Repr::Stamped(a) => PgAnchor {
                lsn: a.lsn,
                timeline: a.timeline,
                chain: a.chain,
                transition: a.transition,
            },
        })
    }
}

impl PgAnchor {
    pub(crate) fn new(
        lsn: Lsn,
        stamp: Option<&postgres_continuity::Stamp>,
    ) -> Self {
        Self {
            lsn: lsn.to_string(),
            timeline: stamp.map(|s| s.timeline),
            chain: stamp.map(|s| s.chain_id.clone()),
            transition: stamp.map(|s| s.transition),
        }
    }

    /// The anchor as a stream checkpoint (its LSN and stamp), for ordering
    /// against stream positions with the continuity rules.
    pub(crate) fn as_checkpoint(&self) -> Vec<u8> {
        serde_json::to_vec(&PostgresCheckpoint {
            lsn: self.lsn.clone(),
            tx_id: None,
            timeline: self.timeline,
            chain: self.chain.clone(),
            transition: self.transition,
            ..Default::default()
        })
        .expect("a checkpoint always serializes")
    }

    /// The completing position of `generation` of `snapshot_chain`: the
    /// anchor with its stamp, marked.
    pub(crate) fn completing(
        &self,
        snapshot_chain: &str,
        generation: u64,
    ) -> Vec<u8> {
        serde_json::to_vec(&PostgresCheckpoint {
            lsn: self.lsn.clone(),
            tx_id: None,
            timeline: self.timeline,
            chain: self.chain.clone(),
            transition: self.transition,
            snapshot_completed: Some(generation),
            snapshot_chain: Some(snapshot_chain.to_string()),
            snapshot_job: None,
        })
        .expect("a checkpoint always serializes")
    }

    /// The anchor's continuity position (`Err`: a partial stamp).
    fn chain_position(
        &self,
    ) -> Result<Option<postgres_continuity::ChainPosition>, String> {
        match (&self.chain, self.transition, self.timeline) {
            (Some(c), Some(t), Some(tl)) => {
                Ok(Some(postgres_continuity::ChainPosition {
                    chain_id: c.clone(),
                    transition: t,
                    timeline: tl,
                }))
            }
            (None, None, None) => Ok(None),
            _ => Err("a snapshot anchor carries a partial continuity stamp"
                .to_string()),
        }
    }
}

/// A resume position read from the checkpoint store.
#[derive(Debug, Clone)]
pub(crate) enum PgResumePosition {
    /// A snapshot no sink acknowledged as complete (an incomplete-snapshot
    /// position, or a pre-format snapshot checkpoint: the anchor LSN as
    /// text). It is not a stream position. `anchor` is where that
    /// snapshot's stream starts, `stamp` the history it belongs to.
    Snapshot {
        anchor: Lsn,
        stamp: Option<postgres_continuity::ChainPosition>,
    },
    /// A sink's start of a snapshot generation: no position at all.
    Started,
    /// A stream position (CDC, or the completing snapshot boundary at its
    /// anchor).
    Stream(PostgresCheckpoint),
    /// A stream position of a running online generation: the stream
    /// resumes at it, and the generation at its cursor.
    Progress(PostgresCheckpoint),
}

/// Whether an `anyhow` chain holds a TLS failure of a connect.
pub(crate) fn is_tls_in(e: &anyhow::Error) -> bool {
    e.chain().any(|c| {
        c.downcast_ref::<df_tls::ConnectError>()
            .is_some_and(df_tls::ConnectError::is_tls)
    })
}

/// A failed operation for `what` whose error may hold a failed connect
/// (an `anyhow` chain): a TLS failure in it is `Incompatible`, anything else
/// a connection error.
pub(crate) fn connect_error_in(what: &str, e: anyhow::Error) -> SourceError {
    if is_tls_in(&e) {
        SourceError::Incompatible {
            details: format!("{what}: TLS: {e:#}").into(),
        }
    } else {
        SourceError::Connect {
            details: format!("{what}: {e:#}").into(),
        }
    }
}

/// A failed PostgreSQL connect for `what`: a TLS failure is a
/// configuration or identity problem (`Incompatible`, not retried), any
/// other one a connection error.
pub(crate) fn connect_error(
    what: &str,
    e: df_tls::ConnectError,
) -> SourceError {
    if e.is_tls() {
        SourceError::Incompatible {
            details: format!("{what}: TLS: {e}").into(),
        }
    } else {
        SourceError::Connect {
            details: format!("{what}: {e}").into(),
        }
    }
}

/// Classify stored checkpoint bytes; anything else fails closed.
pub(crate) fn classify_pg_checkpoint(
    raw: &[u8],
) -> Result<PgResumePosition, String> {
    let anchor = |s: &str| {
        Lsn::parse(s).map_err(|e| format!("invalid snapshot anchor '{s}': {e}"))
    };
    match crate::snapshot_position::classify::<PgAnchor>(raw)? {
        crate::snapshot_position::Classified::Incomplete(i) => {
            return Ok(PgResumePosition::Snapshot {
                anchor: anchor(&i.anchor.lsn)?,
                stamp: i.anchor.chain_position()?,
            });
        }
        crate::snapshot_position::Classified::Adopted(_) => {
            return Ok(PgResumePosition::Started);
        }
        crate::snapshot_position::Classified::Progress(_) => {
            return serde_json::from_slice::<PostgresCheckpoint>(raw)
                .map(PgResumePosition::Progress)
                .map_err(|e| format!("malformed snapshot progress: {e}"));
        }
        crate::snapshot_position::Classified::Stream => {}
    }
    if let Ok(cp) = serde_json::from_slice::<PostgresCheckpoint>(raw) {
        return Ok(PgResumePosition::Stream(cp));
    }
    match std::str::from_utf8(raw) {
        Ok(text)
            if text.contains('/') && !text.trim_start().starts_with('{') =>
        {
            Ok(PgResumePosition::Snapshot {
                anchor: anchor(text)?,
                stamp: None,
            })
        }
        _ => Err("unrecognised checkpoint".to_string()),
    }
}

// ============================================================================
// Source Configuration
// ============================================================================

#[derive(Debug, Clone)]
pub struct PostgresSource {
    pub id: String,
    /// Protected connection DSN (redacted `Debug`, no serialization). Built at
    /// startup from inline config or resolved secret references.
    pub dsn: crate::credentials::ProtectedDsn,
    pub slot: String,
    pub publication: String,
    pub tables: Vec<String>,
    pub tenant: String,
    pub pipeline: String,
    pub registry: Arc<DurableSchemaRegistry>,
    /// Verified-lineage scope shared with the pipeline's schema loaders. The
    /// source establishes it before any registry access.
    pub registry_scope: crate::registry_scope::SharedRegistryScope,
    pub backend: ArcStorageBackend,
    pub outbox_prefixes: AllowList,
    /// The type-mapping version stamped on every event (always v2).
    pub type_mapping: deltaforge_core::TypeMapping,
    pub snapshot_cfg: deltaforge_config::SnapshotCfg,
    pub on_schema_drift: OnSchemaDrift,
    /// Per-table options (identity_columns, assume_unique), keyed by
    /// fully-qualified `schema.table`.
    pub table_options:
        std::collections::BTreeMap<String, deltaforge_config::TableOptions>,
    /// Controlled credential-rotation spec, when configured and file-backed.
    /// `None` disables rotation for this source.
    pub rotation: Option<Arc<crate::rotation_manager::RotationSpec>>,
    /// The commit policy and sink cohort a snapshot generation freezes, set
    /// by the runner before the source runs.
    pub snapshot_cohort: crate::SnapshotCohortSlot,
    /// The largest replication message accepted, in bytes (`None`: the
    /// protocol's 1 GiB). A larger one stops the source fail-closed.
    pub max_message_size: Option<usize>,
    /// Distinct relations one replication stream may carry before it is
    /// recycled at the next transaction boundary (`0`: never).
    pub max_stream_relations: usize,
    /// Activation windows captured ahead of the one being admitted (`0` or
    /// `1`; `postgres_activation_window`).
    pub activation_capture_concurrency: usize,
    /// While the captured tables are idle, a checkpoint at the server's
    /// replication position at most once per this many seconds (`0`: never).
    pub idle_checkpoint_secs: u64,
}

// ============================================================================
// Runtime Context
// ============================================================================

pub(crate) struct RunCtx {
    pub source_id: String,
    pub pipeline: String,
    pub tenant: String,
    #[allow(dead_code)]
    pub host: String,
    /// The database the source reads: `source.db` of every event (the
    /// table's schema is `source.schema`).
    pub database: String,
    pub dsn: crate::credentials::ProtectedDsn,
    pub tx: deltaforge_core::SourceTx,
    #[allow(dead_code)]
    pub chkpt: Arc<dyn CheckpointStore>,
    pub cancel: CancellationToken,
    pub paused: Arc<AtomicBool>,
    pub pause_notify: Arc<Notify>,
    pub schema: PostgresSchemaLoader,
    pub allow: AllowList,
    /// A sink of the pipeline needs complete rows (see `postgres_toast`).
    pub complete_rows: bool,
    /// The publication and the registration this run accepted (verified
    /// again before every stream's first message).
    pub publication: String,
    pub publication_registration: postgres_publication::Registration,
    pub retry: RetryPolicy,
    pub inactivity: Duration,
    pub relation_map: HashMap<u32, RelationInfo>,
    /// Names of the non-builtin types the session's Type messages announced.
    pub type_names: HashMap<u32, String>,
    /// The type-mapping version stamped on every event.
    pub type_mapping: deltaforge_core::TypeMapping,
    pub last_lsn: Lsn,
    /// Where an in-process reconnect resumes: the end of the last transaction
    /// whose commit was handed to the coordinator (or the start position).
    /// Never the read position, which keepalives and in-transaction messages
    /// move: a transaction cut off mid-stream must be decoded again in full.
    pub resume_lsn: Lsn,
    /// Resolves this source's schema-drift incidents as tables are accepted.
    pub drift_resolver: crate::incident_drafts::DriftResolver,
    /// Events handed to the coordinator for the open transaction.
    pub open_tx_events: u64,
    /// Idle checkpoints: at most one per this interval (`None`: off).
    pub idle_checkpoint_interval: Option<Duration>,
    /// When the last idle checkpoint was handed to the coordinator.
    pub last_idle_checkpoint: Option<std::time::Instant>,
    pub current_tx_id: Option<u32>,
    pub current_tx_commit_time: Option<i64>,
    /// The current transaction's final LSN (from `BEGIN`) - the stable identity
    /// coordinate for row/message changes in this transaction. `None` outside a
    /// transaction.
    pub current_final_lsn: Option<String>,
    /// Per-transaction change ordinal: reset at `BEGIN`, incremented for every
    /// identity-bearing change (insert/update/delete/truncate/transactional
    /// message) before filtering.
    pub change_ordinal: u32,
    /// Cluster `system_identifier` (per-connection lineage) - captured once at
    /// startup and mixed into provisional row/DDL/message ids. `0` if the
    /// catalog function was unavailable (provisional ids are then skipped).
    pub system_identifier: u64,
    /// Logical-message ordinal: reset at every transaction boundary (BEGIN and
    /// COMMIT), incremented **before filtering** for each logical message so a
    /// filtered message never renumbers a retained one.
    pub message_ordinal: u32,
    pub repl_client: Arc<Mutex<ReplicationClient>>,
    /// Bumped whenever `repl_client` is replaced (reconnect, credential
    /// rotation): a new client starts without the applied WAL feedback, so the
    /// cached durable frontier is re-applied to it.
    pub repl_epoch: Arc<std::sync::atomic::AtomicU64>,
    pub outbox_prefixes: AllowList,
    pub identity_store: IdentityStore,
    /// Verified-lineage registry scope (shared with the pipeline's loaders).
    pub registry_scope: SharedRegistryScope,
    /// Backend holding the durable source-lineage record.
    pub registry_backend: ArcStorageBackend,
    /// Cached event counter handles (bounded by the per-table policy).
    pub(crate) event_counters: crate::event_counters::EventCounters,
    /// Cached LSN string to avoid re-formatting the same LSN on consecutive events.
    pub cached_lsn: Option<(Lsn, String)>,
    /// The continuity stamp of the authoritative stream, set only when a
    /// stream is activated (`StreamProof::activate`).
    pub stamp: Arc<std::sync::RwLock<Option<postgres_continuity::Stamp>>>,
    /// That stamp as checkpoint JSON members, refreshed whenever another
    /// stream becomes authoritative (before its first event is read).
    pub stamp_members: Arc<str>,
    /// The authoritative stream's walsender token, for catalog proofs.
    pub(crate) stream_token:
        Arc<std::sync::RwLock<Option<postgres_helpers::StreamToken>>>,
    /// The catalog session (every read on it carries its own proof).
    pub(crate) catalog: postgres_catalog_capture::CatalogSession,
    /// Per table seen this run: the digest of its last captured catalog
    /// inputs (a changed stamp triggers a locked capture).
    pub(crate) catalog_digests: HashMap<(String, String), String>,
    /// The resolve scopes of this source's open `pg_annotation_unavailable`
    /// incidents: read once per run on first need, then kept current by the
    /// run's own raises and resolves (one pipeline instance owns them).
    pub(crate) open_annotation_incidents:
        Option<std::collections::HashSet<String>>,
    /// Events an activation window read ahead, dispatched in order before
    /// the stream is read again (`postgres_activation_window`).
    pub(crate) lookahead:
        std::collections::VecDeque<postgres_activation_window::Queued>,
    /// What ended a window's read ahead, returned once its queue is
    /// dispatched.
    pub(crate) deferred: Option<postgres_activation_window::Deferred>,
    /// Window tables' decisions, by relation, taken by their dispatch.
    pub(crate) prepared: HashMap<u32, postgres_activation_window::Prepared>,
    /// Re-sent Relations of known tables that a window's batched stamp
    /// proved unchanged since their last capture, by relation and the
    /// Relation proved: each takes the place of its dispatch's stamp, once.
    pub(crate) restamped:
        HashMap<u32, postgres_event_schema::RelationProjection>,
    /// The relations the current stream session has sent a Relation for:
    /// the walsender holds decoding state for each until it exits.
    pub(crate) stream_relations: std::collections::HashSet<u32>,
    /// The `repl_epoch` `stream_relations` was counted on.
    pub(crate) stream_relations_epoch: u64,
    /// The catalog session of the window captured ahead: `Some` when this
    /// run captures one window ahead (`activation_capture_concurrency`).
    pub(crate) catalog_ahead: Option<postgres_catalog_capture::CatalogSession>,
    /// The open activation window's trace (its phases are its children).
    pub(crate) window_op: deltaforge_core::op_trace::LongOp,
    /// The next window's capture, started before the current window's
    /// admission (`postgres_activation_window`).
    pub(crate) ahead: Option<postgres_activation_window::Ahead>,
    /// The running online snapshot generation, if any.
    pub(crate) chunked: Option<Box<postgres_chunked::ChunkDriver>>,
    /// Its progress, carried by every checkpoint while it runs.
    pub(crate) progress_members: Option<Arc<str>>,
    /// Transactions the stream received while it runs that no chunk read
    /// has seen visible yet (a chunk is read only once they are).
    pub(crate) unseen: std::collections::HashSet<u32>,
    /// The highest keepalive position received at a transaction boundary:
    /// every transaction committed at or before it was received.
    pub(crate) sent_lsn: Lsn,
    /// This source's table jobs (signals queue them).
    pub(crate) jobs: crate::snapshot_jobs::JobStore,
    /// The signal table (`schema`, `table`) and message prefix.
    pub(crate) signal_table: Option<(String, String)>,
    pub(crate) signal_prefix: String,
}

impl RunCtx {
    /// Take the stamp of the stream that just became authoritative (and
    /// the running online generation's progress).
    pub(crate) fn refresh_stamp(&mut self) {
        let stamp = self
            .stamp
            .read()
            .expect("not poisoned")
            .as_ref()
            .map(|s| s.checkpoint_members());
        self.stamp_members = match (stamp, &self.progress_members) {
            (None, None) => Arc::from(""),
            (Some(s), None) => Arc::from(s),
            (s, Some(p)) => Arc::from(format!("{}{p}", s.unwrap_or_default())),
        };
    }

    /// A second catalog session, for the window captured ahead.
    pub(crate) fn ahead_session(
        &self,
    ) -> postgres_catalog_capture::CatalogSession {
        postgres_catalog_capture::CatalogSession::new(self.dsn.clone())
            .with_stream_alive(stream_alive(&self.repl_client))
    }

    fn active_stamp(&self) -> Option<postgres_continuity::Stamp> {
        self.stamp.read().expect("not poisoned").clone()
    }
}

// ============================================================================
// Source Implementation
// ============================================================================

const MAX_STARTUP_BACKOFF_SECS: u64 = 60;

/// Whether the stream in `client` still runs, for the catalog session's
/// proofs. A client busy elsewhere (its lock taken) counts as running: the
/// proof then keeps its wait and asks again at its next retry.
fn stream_alive(
    client: &Arc<Mutex<ReplicationClient>>,
) -> postgres_catalog_capture::StreamAlive {
    let client = Arc::clone(client);
    Arc::new(move || client.try_lock().map_or(true, |c| c.is_running()))
}

/// End the current stream for a recycle: a graceful stop (the walsender
/// ends its stream and releases the slot), bounded, then a wait of up to
/// `RECYCLE_RELEASE_WAIT` for no session to hold `slot`. Neither is a
/// failure: the reconnect that follows retries on a held slot by itself.
async fn close_for_recycle(ctx: &mut RunCtx, slot: &str) {
    {
        let mut client = ctx.repl_client.lock().await;
        match tokio::time::timeout(RECYCLE_RELEASE_WAIT, client.shutdown())
            .await
        {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                debug!(source_id = %ctx.source_id, error = %e, "recycle: stream closed with an error")
            }
            Err(_) => {
                warn!(source_id = %ctx.source_id, "recycle: graceful stop timed out, aborting the stream");
                client.abort();
            }
        }
    }
    let deadline = tokio::time::Instant::now() + RECYCLE_RELEASE_WAIT;
    while tokio::time::Instant::now() < deadline {
        match ctx.catalog.slot_holder(slot).await {
            Ok(None) => return,
            Ok(Some(_)) | Err(_) => {
                tokio::time::sleep(Duration::from_millis(50)).await
            }
        }
    }
    warn!(source_id = %ctx.source_id, slot, "recycle: the slot is still held, reconnecting anyway");
}

/// How long a recycle waits for the old stream to stop and release its slot.
const RECYCLE_RELEASE_WAIT: Duration = Duration::from_secs(10);

/// The stream has carried `max` relations (`0`: no bound) and stands at a
/// transaction boundary: no open transaction, nothing an activation window
/// read ahead or prepared. A recycle there resumes at `resume_lsn` with
/// nothing delivered twice.
fn recycle_due(max: usize, ctx: &RunCtx) -> bool {
    max > 0 && ctx.stream_relations.len() >= max && at_tx_boundary(ctx)
}

/// No open transaction and nothing an activation window read ahead or
/// prepared: everything received so far has been handed to the coordinator.
pub(super) fn at_tx_boundary(ctx: &RunCtx) -> bool {
    ctx.current_tx_id.is_none()
        && ctx.open_tx_events == 0
        && ctx.lookahead.is_empty()
        && ctx.deferred.is_none()
        && ctx.prepared.is_empty()
}

/// A table of the snapshot plan: its identity columns with their kinds.
pub type PgPlannedTable = crate::snapshot_plan::PlannedTable<Vec<IdentitySpec>>;

/// The snapshot connections a PostgreSQL generation cannot start without:
/// the coordinator (catalog, slot and exported view), the WAL guard's
/// session and one table worker.
const PG_BASE_SNAPSHOT_CONNECTIONS: u32 = 3;

/// How often the replication loop looks for a table job to take.
const JOB_POLL: std::time::Duration = std::time::Duration::from_secs(2);

/// A control record's anchor as a PostgreSQL anchor.
fn pg_anchor_of(a: &crate::snapshot_queue::EngineAnchor) -> Option<PgAnchor> {
    match a {
        crate::snapshot_queue::EngineAnchor::Postgres {
            lsn,
            timeline,
            chain,
            transition,
        } => Some(PgAnchor {
            lsn: lsn.clone(),
            timeline: *timeline,
            chain: chain.clone(),
            transition: *transition,
        }),
        crate::snapshot_queue::EngineAnchor::Mysql { .. }
        | crate::snapshot_queue::EngineAnchor::Mariadb { .. }
        | crate::snapshot_queue::EngineAnchor::Mongodb { .. } => None,
    }
}

/// What a start decided for the snapshot (design section 4).
enum PgStart {
    /// Stream; `completed_anchor` is the anchor of the completed generation
    /// (the stream starts there when no sink holds a stream position yet).
    Stream { completed_anchor: Option<Lsn> },
    /// Run this generation (allocated, its start barrier pending).
    Generation {
        version: u64,
        control: Box<crate::snapshot_queue::GenerationControl>,
    },
    /// Resume this online generation at its sinks' progress.
    Resume {
        version: u64,
        control: Box<crate::snapshot_queue::GenerationControl>,
    },
}

/// What a PostgreSQL generation start or completion check reads.
type PgGenerationInputs = crate::snapshot_driver::GenerationInputs<PgOrder>;

impl PostgresSource {
    fn incidents(&self) -> IncidentStore {
        IncidentStore::new(Arc::clone(&self.backend), &self.pipeline)
    }

    fn queue(&self) -> crate::snapshot_queue::QueueStore {
        crate::snapshot_queue::QueueStore::new(
            Arc::clone(&self.backend),
            &self.id,
        )
    }

    /// The configuration part of a generation's fingerprint (format 3: the
    /// table patterns; each table's schema is bound by its plan item).
    fn config_fingerprint(&self) -> String {
        crate::snapshot_generation::SnapshotFingerprintBuilder::new(
            "postgres",
            &self.tables,
        )
        .finish()
        .as_str()
        .to_string()
    }

    /// The source lineage snapshot ids are minted from.
    async fn snapshot_lineage(&self) -> SourceResult<PersistedLineage> {
        let (client, conn) =
            df_tls::connect(self.dsn.expose()).await.map_err(|e| {
                crate::postgres::connect_error("read the snapshot lineage", e)
            })?;
        let conn_task = tokio::spawn(async move {
            let _ = conn.await;
        });
        let lineage = self.capture_snapshot_lineage(&client).await;
        conn_task.abort();
        lineage
    }

    /// Decide what this start does about the snapshot (design section 4),
    /// raising what it decided as incidents.
    async fn decide_snapshot(
        &self,
        chkpt_store: &Arc<dyn CheckpointStore>,
    ) -> SourceResult<(PgStart, Option<PgGenerationInputs>)> {
        let queue = self.queue();
        let cohort = self
            .snapshot_cohort
            .lock()
            .expect("not poisoned")
            .cohort
            .clone();
        let Some(cohort) = cohort else {
            // A source run outside a pipeline: only mode `never` without
            // any generation streams; a snapshot needs the frozen cohort.
            let stored = queue.read().await.map_err(|e| {
                SourceError::Other(anyhow::anyhow!("snapshot state: {e}"))
            })?;
            if self.snapshot_cfg.mode == SnapshotMode::Never && stored.is_none()
            {
                return Ok((
                    PgStart::Stream {
                        completed_anchor: None,
                    },
                    None,
                ));
            }
            return Err(SourceError::Other(anyhow::anyhow!(
                "source {}: a snapshot generation needs the pipeline's sink \
                 cohort, which was not set",
                self.id
            )));
        };
        let inputs = PgGenerationInputs {
            queue,
            checkpoints: Arc::clone(chkpt_store),
            source_id: self.id.clone(),
            lineage: self.snapshot_lineage().await?,
            fingerprint: self.config_fingerprint(),
            policy: crate::snapshot_queue::PolicySnapshot::from(&cohort),
            mode: self.snapshot_cfg.mode.clone(),
            engine: PgOrder,
            anchor_of: pg_anchor_of,
            legacy: self.legacy_proof(chkpt_store).await?,
        };
        let decided = crate::snapshot_driver::decide(
            &inputs,
            &self.incidents(),
            &self.snapshot_cohort,
        )
        .await
        .map_err(|e| crate::snapshot_driver::source_error(&self.id, e))?;
        self.retire_legacy_progress(chkpt_store).await?;
        let start = match decided {
            crate::snapshot_driver::Decided::Stream { completed } => {
                PgStart::Stream {
                    completed_anchor: completed
                        .as_ref()
                        .and_then(|c| c.anchor.as_ref())
                        .and_then(pg_anchor_of)
                        .and_then(|a| Lsn::parse(&a.lsn).ok()),
                }
            }
            crate::snapshot_driver::Decided::Generation {
                version,
                control,
            } => {
                crate::snapshot_probe::record_fixed(
                    crate::snapshot_probe::FixedOp::LineageCapture,
                );
                crate::snapshot_probe::record_fixed(
                    crate::snapshot_probe::FixedOp::GenerationAllocation,
                );
                PgStart::Generation {
                    version,
                    control: Box::new(control),
                }
            }
            crate::snapshot_driver::Decided::Resume { version, control } => {
                PgStart::Resume {
                    version,
                    control: Box::new(control),
                }
            }
        };
        Ok((start, Some(inputs)))
    }

    /// Prepare `tables` for a copy, on `client`'s catalog session: their
    /// schemas in one batched catalog read (registered), identity columns
    /// resolved and their types in one more query. Keyless tables,
    /// unsupported identity types and stored generated columns fail here,
    /// before any row.
    async fn prepare_tables(
        &self,
        loader: &PostgresSchemaLoader,
        client: &tokio_postgres::Client,
        tables: Vec<(String, String)>,
    ) -> SourceResult<Vec<crate::snapshot_queue::PlanItem>> {
        use crate::identity_resolution::{
            IdentitySchemaView, resolve_identity,
        };
        let loaded = loader.load_schemas_on(client, &tables).await?;
        let mut columns = Vec::with_capacity(tables.len());
        for ((schema, table), loaded) in tables.iter().zip(&loaded) {
            let s = &loaded.schema;
            // The stream could not send these columns: refused before any
            // row, as the stream refuses it.
            let generated: Vec<&str> = s
                .columns
                .iter()
                .filter(|c| c.is_generated)
                .map(|c| c.name.as_str())
                .collect();
            if !generated.is_empty() {
                return Err(
                    crate::incident_drafts::stored_generated_unsupported(
                        &self.id,
                        &format!("{schema}.{table}"),
                        &generated,
                    ),
                );
            }
            let col_names: Vec<String> =
                s.columns.iter().map(|c| c.name.clone()).collect();
            let fqn = format!("{schema}.{table}");
            let opts = self.table_options.get(&fqn);
            let view = IdentitySchemaView {
                columns: &col_names,
                primary_key: &s.primary_key,
                // Unique constraints are not captured in the schema today;
                // non-PK identity columns require assume_unique.
                unique_constraints: &[],
            };
            let resolved = resolve_identity(
                schema,
                table,
                &view,
                opts.and_then(|o| o.identity_columns.as_deref()),
                opts.map(|o| o.assume_unique).unwrap_or(false),
            )
            .map_err(|e| SourceError::Other(anyhow::anyhow!(e)))?;
            columns.push(resolved.columns);
        }
        let asked: Vec<(&str, &str, &[String])> = tables
            .iter()
            .zip(&columns)
            .map(|((s, t), c)| (s.as_str(), t.as_str(), c.as_slice()))
            .collect();
        let all_kinds = resolve_identity_kinds_many(client, &asked)
            .await
            .map_err(SourceError::Other)?;
        let mut items = Vec::with_capacity(tables.len());
        for (((schema, table), loaded), kinds) in
            tables.into_iter().zip(loaded).zip(all_kinds)
        {
            let s = &loaded.schema;
            let identity: Vec<IdentitySpec> = kinds
                .into_iter()
                .map(|(name, kind)| IdentitySpec { name, kind })
                .collect();
            items.push(crate::snapshot_queue::PlanItem {
                item_format: crate::snapshot_queue::ITEM_FORMAT,
                qualifier: schema,
                table,
                identity: serde_json::to_value(&identity)
                    .map_err(|e| SourceError::Other(e.into()))?,
                cursor_kind: postgres_snapshot::pg_cursor_kind(s),
                schema_version: loaded.registry_version as u64,
                signature: postgres_snapshot::pg_schema_signature(s),
                carried: false,
            });
        }
        Ok(items)
    }

    /// Discover the tables to copy (keyset pages of the catalog, filtered by
    /// the CDC matcher) in one catalog snapshot, prepare each exactly once
    /// (schema, identity columns and their types, cursor kind) and store it
    /// as an immutable plan item of `control`'s generation, page by page:
    /// the plan is never resident in full. Keyless tables or unsupported
    /// identity types fail here, before any row. The plan bounds are checked
    /// as it grows (design section 9).
    ///
    /// `catalog`: the session to read the catalog on. Point in time passes
    /// the coordinator that exported the read view, so the plan is that
    /// view's catalog; `None` opens a repeatable-read catalog session.
    async fn plan_generation(
        &self,
        loader: &PostgresSchemaLoader,
        version: u64,
        control: &crate::snapshot_queue::GenerationControl,
        catalog: Option<&tokio_postgres::Client>,
    ) -> SourceResult<crate::snapshot_queue::PlanSummary> {
        use crate::snapshot_driver::incidents as drafts;

        let queue = self.queue();
        let started = std::time::Instant::now();
        let fetches_before = loader.live_fetch_count();
        // One catalog session: discovery and identity kinds in one
        // repeatable-read transaction, so every discovery page sees the
        // same catalog snapshot. Discovery runs after the slot anchor, so a
        // table created after this snapshot is the CDC stream's.
        let own;
        let (client, conn_task) = match catalog {
            Some(client) => (client, None),
            None => {
                let (client, conn) =
                    df_tls::connect(self.dsn.expose())
                        .await
                        .map_err(|e| SourceError::Other(e.into()))?;
                let conn_task = tokio::spawn(async move {
                    let _ = conn.await;
                });
                client
                    .batch_execute(
                        "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY",
                    )
                    .await
                    .map_err(|e| SourceError::Other(e.into()))?;
                own = client;
                (&own, Some(scopeguard::guard(conn_task, |t| t.abort())))
            }
        };
        crate::snapshot_probe::record_fixed(
            crate::snapshot_probe::FixedOp::CatalogSession,
        );

        let mut discovery = crate::snapshot_discovery::Discovery::new(
            &self.tables,
            self.snapshot_cfg.discovery_page_size,
        );
        let mut digest = crate::snapshot_queue::PlanDigest::default();
        let (mut items, mut bytes, mut warned) = (0u64, 0u64, false);
        let mut carried = 0u64;
        let (max_items, max_bytes) = (
            self.snapshot_cfg.max_plan_items,
            self.snapshot_cfg.max_plan_bytes,
        );
        while !discovery.is_done() {
            let t = std::time::Instant::now();
            let rows = postgres_schema_loader::discovery_page(
                client,
                &self.tables,
                discovery.after(),
                discovery.page_size(),
            )
            .await?;
            crate::snapshot_probe::record_discovery_time(t.elapsed());
            let page = discovery.accept(rows)?;
            crate::snapshot_probe::after_discovery_page().await;
            for item in self.prepare_tables(loader, client, page).await? {
                let item =
                    queue.mark_carried(control, item).await.map_err(|e| {
                        SourceError::Other(anyhow::anyhow!("plan item: {e}"))
                    })?;
                carried += u64::from(item.carried);
                let (key, item_bytes) =
                    queue.put_item(control, &item).await.map_err(|e| {
                        SourceError::Other(anyhow::anyhow!("plan item: {e}"))
                    })?;
                digest.add(&key, &item_bytes);
                items += 1;
                bytes += item_bytes.len() as u64;
                crate::snapshot_probe::record_prepared_table();
                let over = if items > max_items {
                    Some("plan_items")
                } else if bytes > max_bytes {
                    Some("plan_bytes")
                } else {
                    None
                };
                if let Some(class) = over {
                    let draft = drafts::blocked(
                        deltaforge_core::incident::ReasonCode::SnapshotBoundExceeded,
                        &self.id,
                        control.generation,
                        class,
                    );
                    crate::snapshot_driver::block_generation(
                        &queue,
                        &self.incidents(),
                        control.generation,
                        None,
                        version,
                        &draft,
                    )
                    .await
                    .map_err(|e| SourceError::Other(e.into()))?;
                    return Err(SourceError::Incompatible {
                        details: format!(
                            "source {}: the snapshot plan exceeds its bound \
                             ({class}: {items} items, {bytes} bytes; limits \
                             {max_items} items, {max_bytes} bytes); the \
                             generation is blocked until an explicit resnapshot",
                            self.id
                        )
                        .into(),
                    });
                }
                if !warned
                    && (items * 5 >= max_items * 4
                        || bytes * 5 >= max_bytes * 4)
                {
                    warned = true;
                    let _ = self
                        .incidents()
                        .raise(
                            &drafts::bound_warning(
                                &self.id,
                                control.generation,
                                "plan_storage",
                            ),
                            1,
                        )
                        .await;
                }
            }
        }
        if conn_task.is_some() {
            client.batch_execute("COMMIT").await.ok();
        }
        crate::snapshot_probe::record_preparation(
            started.elapsed(),
            bytes as usize,
            loader.live_fetch_count() - fetches_before,
        );
        if let Some(carry) = &control.carry {
            info!(
                source_id = %self.id,
                generation = control.generation,
                from = carry.from,
                carried,
                tables = items,
                "an interrupted snapshot's tables every sink received whole \
                 are carried, not copied again"
            );
        }
        Ok(digest.seal())
    }

    /// After a failure of a running generation: when the control record no
    /// longer shows this run's generation, another process took over, and
    /// this one stops (a non-blocking `concurrent_owner` incident; the
    /// current owner's control record is never written). `None` when this
    /// run still owns it.
    async fn concurrent_owner(
        &self,
        queue: &crate::snapshot_queue::QueueStore,
        generation: u64,
        run: &str,
    ) -> Option<SourceError> {
        crate::snapshot_driver::owner_lost(
            queue,
            &self.incidents(),
            &self.id,
            generation,
            run,
        )
        .await
        .map(|why| SourceError::Incompatible {
            details: format!("source {}: {why}", self.id).into(),
        })
    }

    /// The on-disk size of the plan's tables, read page by page.
    async fn plan_size_bytes(
        &self,
        queue: &crate::snapshot_queue::QueueStore,
        generation: u64,
    ) -> SourceResult<i64> {
        let (client, conn) =
            df_tls::connect(self.dsn.expose()).await.map_err(|e| {
                crate::postgres::connect_error("size the snapshot plan", e)
            })?;
        let task = tokio::spawn(async move {
            let _ = conn.await;
        });
        let page = self.snapshot_cfg.discovery_page_size.max(1);
        let (mut total, mut after) = (0i64, None::<String>);
        loop {
            let (items, next) = queue
                .items_page(generation, after.as_deref(), page)
                .await
                .map_err(|e| SourceError::Other(anyhow::anyhow!("{e}")))?;
            let names: Vec<(&str, &str)> = items
                .iter()
                .map(|(_, i)| (i.qualifier.as_str(), i.table.as_str()))
                .collect();
            total +=
                postgres_health::table_size_bytes(&client, &names, page).await;
            match next {
                Some(n) => after = Some(n),
                None => break,
            }
        }
        task.abort();
        Ok(total)
    }

    /// What this source's legacy snapshot progress proves (design section
    /// 10), read only when the control record is a legacy one. A snapshot
    /// taken under the pre-hardening anchor (anchor version 0) is never
    /// proven, whatever its sinks committed: rows committed at the
    /// snapshot-to-stream seam may be missing, so it is copied once more.
    /// A malformed anchor proves nothing; an unknown anchor version or a
    /// corrupt record is refused, untouched.
    async fn legacy_proof(
        &self,
        chkpt_store: &Arc<dyn CheckpointStore>,
    ) -> SourceResult<Option<crate::snapshot_driver::LegacyProof<PgAnchor>>>
    {
        use crate::snapshot_driver::LegacyProof;
        let legacy = matches!(
            self.queue().read().await,
            Ok(Some(crate::snapshot_queue::Stored::Legacy { .. }))
        );
        if !legacy {
            return Ok(None);
        }
        let unproven = |why: &str| LegacyProof {
            unproven: Some(why.to_string()),
            ..Default::default()
        };
        let refused = |why: String| LegacyProof {
            refused: Some(why),
            ..Default::default()
        };
        let raw = chkpt_store
            .get_raw(&postgres_snapshot::progress_key(&self.id))
            .await
            .map_err(|e| SourceError::Checkpoint {
                details: format!("read the legacy snapshot progress: {e}")
                    .into(),
            })?;
        let Some(raw) = raw else {
            return Ok(Some(unproven(
                "no snapshot progress records its anchor",
            )));
        };
        let progress: SnapshotProgress = match serde_json::from_slice(&raw) {
            Ok(p) => p,
            Err(e) => {
                return Ok(Some(refused(format!(
                    "the legacy snapshot progress is corrupt: {e}"
                ))));
            }
        };
        let proof = match progress.anchor_version {
            v if v > postgres_snapshot::SNAPSHOT_ANCHOR_VERSION => {
                refused(format!(
                    "the legacy snapshot progress has anchor version {v}, which \
                 this release does not know"
                ))
            }
            0 => unproven(
                "it was taken under the pre-hardening anchor (anchor version \
                 0), which can lose rows committed at the snapshot-to-stream \
                 seam",
            ),
            _ if progress.start_lsn.is_empty() => {
                unproven("its progress records no anchor")
            }
            _ => match Lsn::parse(&progress.start_lsn) {
                Ok(lsn) => {
                    let anchor = PgAnchor::new(lsn, None);
                    LegacyProof {
                        anchor: Some((
                            anchor.clone(),
                            crate::snapshot_queue::EngineAnchor::Postgres {
                                lsn: anchor.lsn,
                                timeline: None,
                                chain: None,
                                transition: None,
                            },
                        )),
                        ..Default::default()
                    }
                }
                Err(e) => LegacyProof {
                    unproven: Some(format!(
                        "its recorded anchor {:?} is malformed: {e}",
                        progress.start_lsn
                    )),
                    ..Default::default()
                },
            },
        };
        Ok(Some(proof))
    }

    /// Once the control record is this release's, the legacy progress record
    /// is no longer read: delete it (idempotent; design section 3.3).
    async fn retire_legacy_progress(
        &self,
        chkpt_store: &Arc<dyn CheckpointStore>,
    ) -> SourceResult<()> {
        let current = matches!(
            self.queue().read().await,
            Ok(Some(crate::snapshot_queue::Stored::Current { .. }))
        );
        if current {
            chkpt_store
                .delete(&postgres_snapshot::progress_key(&self.id))
                .await
                .map_err(|e| SourceError::Checkpoint {
                    details: format!(
                        "retire the legacy snapshot progress: {e}"
                    )
                    .into(),
                })?;
        }
        Ok(())
    }

    /// Run generation `control` (design sections 2 to 6): the snapshot
    /// connections, the slot anchor and its continuity stamp, the exported
    /// read view and the paged plan read in it, the start
    /// barrier, the copy, the final checks, `rows_produced` and the
    /// terminal barrier. Returns the anchor, where the stream starts.
    /// Completion is then recorded in the background, once the frozen
    /// policy's frontier covers the terminal.
    #[allow(clippy::too_many_arguments)]
    async fn run_generation(
        &self,
        version: u64,
        control: crate::snapshot_queue::GenerationControl,
        inputs: &PgGenerationInputs,
        loader: &PostgresSchemaLoader,
        chkpt_store: &Arc<dyn CheckpointStore>,
        tx: &deltaforge_core::SourceTx,
        cancel: &CancellationToken,
    ) -> SourceResult<Lsn> {
        use crate::snapshot_permits::{SnapshotPermits, global_cap, validate};
        let other = |e: anyhow::Error| SourceError::Other(e);
        let queue = &inputs.queue;
        let run = format!("{:032x}", rand::random::<u128>());

        // 1. The snapshot's connections, before any catalog session or
        // anchor; cancellable while queued.
        let cfg = &self.snapshot_cfg;
        let source_cap = cfg.snapshot_connection_cap();
        let per_table = if cfg.intra_table_parallel {
            cfg.max_parallel_chunks.max(1)
        } else {
            1
        };
        let most = u32::try_from(
            (cfg.max_parallel_tables.max(1) * per_table).saturating_add(2),
        )
        .unwrap_or(u32::MAX);
        validate(global_cap(), source_cap, PG_BASE_SNAPSHOT_CONNECTIONS, most)
            .map_err(|e| SourceError::Incompatible {
                details: format!("source {}: {e}", self.id).into(),
            })?;
        let permits = Arc::new(
            SnapshotPermits::acquire(
                &self.pipeline,
                source_cap,
                PG_BASE_SNAPSHOT_CONNECTIONS,
                cancel,
            )
            .await
            .map_err(|_| SourceError::Cancelled)?,
        );

        // 2. The slot anchor, on one timeline of this server, with the
        // continuity stamp of that history.
        let (anchor_lsn, anchor) = self
            .generation_anchor(version, &control, queue, chkpt_store, true)
            .await?;

        // 3. The read view: the coordinator exports it and keeps it open.
        crate::snapshot_probe::before_anchor().await;
        let anchor_started = std::time::Instant::now();
        let (coord, coord_conn) =
            df_tls::connect(self.dsn.expose()).await.map_err(|e| {
                crate::postgres::connect_error("snapshot coordinator", e)
            })?;
        let coord_task = tokio::spawn(async move {
            if let Err(e) = coord_conn.await {
                error!(error = %e, "snapshot coordinator connection dropped");
            }
        });
        let _coord_task = scopeguard::guard(coord_task, |t| t.abort());
        coord
            .batch_execute("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            .await
            .map_err(|e| other(e.into()))?;
        let snapshot_id: String = coord
            .query_one("SELECT pg_export_snapshot()", &[])
            .await
            .map_err(|e| other(e.into()))?
            .get(0);
        crate::snapshot_probe::record_fixed(
            crate::snapshot_probe::FixedOp::Anchor,
        );
        crate::snapshot_probe::record_phase(
            crate::snapshot_probe::Phase::PreflightAnchor,
            anchor_started.elapsed(),
        );
        crate::snapshot_probe::after_view().await;

        // 4. The plan, page by page, read in that view: every table is
        // planned as the rows are read.
        let plan = self
            .plan_generation(loader, version, &control, Some(&coord))
            .await?;

        // The preflight: slot and WAL settings, and the size estimate over
        // the plan, page by page.
        let mut preflight = postgres_health::run_preflight(
            self.dsn.expose(),
            Some(&self.slot),
            postgres_health::SlotPresence::CreatedByDeltaforge,
            "",
            &[] as &[(&str, &str)],
            cfg.max_parallel_tables,
            cfg.discovery_page_size,
        )
        .await
        .map_err(|e| other(e.context("postgres snapshot preflight")))?;
        let total_bytes =
            self.plan_size_bytes(queue, control.generation).await?;
        preflight.apply_size_estimate(
            total_bytes,
            plan.items as usize,
            cfg.max_parallel_tables,
        );
        crate::snapshot_probe::record_fixed(
            crate::snapshot_probe::FixedOp::Preflight,
        );
        preflight
            .emit_and_check(&self.id, plan.items as usize)
            .map_err(other)?;

        // 5. Seal the plan, record the anchor and this run as the owner.
        let (version, control) = queue
            .seal_and_run(
                version,
                &control,
                plan,
                crate::snapshot_queue::EngineAnchor::Postgres {
                    lsn: anchor.lsn.clone(),
                    timeline: anchor.timeline,
                    chain: anchor.chain.clone(),
                    transition: anchor.transition,
                },
                &run,
                chrono::Utc::now().timestamp_millis(),
            )
            .await
            .map_err(|e| {
                other(anyhow::anyhow!("seal the snapshot plan: {e}"))
            })?;
        crate::snapshot_driver::reclaim_carried(queue, &self.id, &control)
            .await;
        // The version the guard may block at: the sealed record, then the
        // record once the start barrier is done.
        let guard_version =
            Arc::new(std::sync::atomic::AtomicU64::new(version));
        info!(
            source_id = %self.id,
            generation = control.generation,
            snapshot_id = %snapshot_id,
            anchor = %anchor.lsn,
            tables = control.plan.items,
            "snapshot generation running"
        );

        // The guard: slot WAL retention and the anchor-age bound block the
        // generation and stop the copy.
        let gen_cancel = cancel.child_token();
        let blocked: Arc<std::sync::Mutex<Option<String>>> = Default::default();
        let guard = postgres_snapshot::spawn_generation_guard(
            postgres_snapshot::GenerationGuard {
                dsn: self.dsn.clone(),
                slot: self.slot.clone(),
                source_id: self.id.clone(),
                generation: control.generation,
                anchored_at_ms: control.anchored_at_ms.unwrap_or_default(),
                max_anchor_age: Duration::from_secs(cfg.max_anchor_age_secs),
                run: run.clone(),
                version: Arc::clone(&guard_version),
                queue: queue.clone(),
                incidents: self.incidents(),
                cancel: gen_cancel.clone(),
                blocked: Arc::clone(&blocked),
            },
        );
        let _guard = scopeguard::guard(guard, |g| g.abort());
        let blocked_err = |blocked: &std::sync::Mutex<Option<String>>| {
            blocked.lock().expect("not poisoned").clone().map(|why| {
                SourceError::Incompatible {
                    details: format!(
                        "source {}: snapshot generation {} blocked: {why}",
                        self.id, control.generation
                    )
                    .into(),
                }
            })
        };

        // 6. The start barrier: no row before the whole cohort entered
        // the generation.
        let publisher = Arc::new(
            crate::snapshot_publish::GenerationPublisher::copying(
                queue.clone(),
                tx.clone(),
                control.clone(),
                &run,
                serde_json::to_value(&anchor)
                    .map_err(|e| other(anyhow::anyhow!("anchor: {e}")))?,
            )
            // Rows stand at the anchor LSN: every change committed
            // after it has a larger commit LSN.
            .with_commit_version(postgres_publication::parse_lsn(&anchor.lsn)),
        );
        if let Err(e) = publisher.start().await {
            return Err(self
                .concurrent_owner(queue, control.generation, &run)
                .await
                .unwrap_or_else(|| other(e.into())));
        }
        let adopted = crate::snapshot_driver::await_adoption(
            &inputs.input(),
            &gen_cancel,
        )
        .await
        .map_err(|e| match blocked_err(&blocked) {
            Some(b) => b,
            None if cancel.is_cancelled() => SourceError::Cancelled,
            None => other(anyhow::anyhow!("snapshot start barrier: {e}")),
        });
        match adopted {
            Ok((v, _)) => {
                guard_version.store(v, std::sync::atomic::Ordering::SeqCst)
            }
            Err(e) => {
                return Err(self
                    .concurrent_owner(queue, control.generation, &run)
                    .await
                    .unwrap_or(e));
            }
        }

        // 7. The copy.
        let copy_started = std::time::Instant::now();
        let copied =
            postgres_snapshot::copy_generation(&postgres_snapshot::PgCopyCtx {
                dsn: self.dsn.expose(),
                source_id: &self.id,
                pipeline: &self.pipeline,
                tenant: &self.tenant,
                cfg,
                schema_loader: loader,
                cancel: gen_cancel.clone(),
                queue,
                publisher: Arc::clone(&publisher),
                permits: Arc::clone(&permits),
                coord: &coord,
                snapshot_id: &snapshot_id,
                generation: control.generation,
                lineage: control.lineage.clone(),
                type_mapping: self.type_mapping,
            })
            .await;
        crate::snapshot_probe::record_phase(
            crate::snapshot_probe::Phase::RowCopy,
            copy_started.elapsed(),
        );
        if let Some(b) = blocked_err(&blocked) {
            return Err(b);
        }
        // The source stopping mid-copy is a stop, not a failure: the
        // generation is replaced at the next start.
        if copied.is_err() && cancel.is_cancelled() {
            return Err(SourceError::Cancelled);
        }
        if let Err(e) = copied {
            // A typed failure (a value the decoder refuses) stays typed.
            return Err(self
                .concurrent_owner(queue, control.generation, &run)
                .await
                .unwrap_or_else(|| {
                    e.downcast::<SourceError>().unwrap_or_else(other)
                }));
        }

        // 8. Final checks, then the rows are produced and the terminal
        // barrier carries the completing position.
        let final_started = std::time::Instant::now();
        postgres_health::verify_slot_still_healthy(
            self.dsn.expose(),
            &self.slot,
        )
        .await
        .map_err(|e| other(e.context("post-snapshot slot verification")))?;
        if let Some(b) = blocked_err(&blocked) {
            return Err(b);
        }
        coord.batch_execute("COMMIT").await.ok();
        drop(permits);
        let current = match queue.read().await {
            Ok(Some(crate::snapshot_queue::Stored::Current {
                version,
                control,
            })) => (version, *control),
            other_state => {
                return Err(self
                    .concurrent_owner(queue, control.generation, &run)
                    .await
                    .unwrap_or_else(|| {
                        other(anyhow::anyhow!(
                            "the snapshot control record changed during the \
                             copy: {other_state:?}"
                        ))
                    }));
            }
        };
        let produced = match queue
            .rows_produced(current.0, &current.1, &run)
            .await
        {
            Ok((_, produced)) => produced,
            Err(e) => {
                return Err(self
                    .concurrent_owner(queue, control.generation, &run)
                    .await
                    .unwrap_or_else(|| {
                        other(anyhow::anyhow!("record the rows produced: {e}"))
                    }));
            }
        };
        if let Err(e) = publisher
            .terminal(
                anchor
                    .completing(&produced.snapshot_chain, produced.generation),
            )
            .await
        {
            return Err(self
                .concurrent_owner(queue, control.generation, &run)
                .await
                .unwrap_or_else(|| other(e.into())));
        }
        crate::snapshot_probe::record_phase(
            crate::snapshot_probe::Phase::Finalization,
            final_started.elapsed(),
        );
        info!(
            source_id = %self.id,
            generation = produced.generation,
            anchor = %anchor.lsn,
            "snapshot rows produced; the stream starts at the anchor"
        );
        crate::snapshot_probe::after_terminal().await;

        // 9. Completion, in the background, once the frozen policy's
        // frontier covers the terminal: spawned by the run once its stream
        // start is durable (`run_inner`).
        Ok(anchor_lsn)
    }
}

/// An online generation, ready for its stream: anchored, sealed, its
/// cohort entered (`postgres_chunked`).
pub(crate) struct ChunkedPrep {
    control: crate::snapshot_queue::GenerationControl,
    run: String,
    anchor: PgAnchor,
    anchor_lsn: Lsn,
    cursor: crate::snapshot_position::ChunkCursor,
    seq: u64,
    hold: Lsn,
    permits: Arc<crate::snapshot_permits::SnapshotPermits>,
}

/// The LSN of a stored stream position.
fn stored_lsn(raw: &[u8]) -> SourceResult<Lsn> {
    let cp: PostgresCheckpoint =
        serde_json::from_slice(raw).map_err(|e| SourceError::Checkpoint {
            details: format!("read a sink's snapshot progress: {e}").into(),
        })?;
    Lsn::parse(&cp.lsn).map_err(|e| SourceError::Checkpoint {
        details: format!("invalid checkpoint LSN '{}': {e}", cp.lsn).into(),
    })
}

impl PostgresSource {
    /// The connections an online generation reads with, taken before
    /// anything else (cancellable while queued): the base, whose reader is
    /// the first lane's; each further lane takes one more when one is free.
    async fn chunked_permits(
        &self,
        cancel: &CancellationToken,
    ) -> SourceResult<Arc<crate::snapshot_permits::SnapshotPermits>> {
        use crate::snapshot_permits::{SnapshotPermits, global_cap, validate};
        let cap = self.snapshot_cfg.snapshot_connection_cap();
        let most = u32::try_from(
            self.snapshot_cfg
                .max_parallel_tables
                .max(1)
                .saturating_add(2),
        )
        .unwrap_or(u32::MAX);
        validate(global_cap(), cap, PG_BASE_SNAPSHOT_CONNECTIONS, most)
            .map_err(|e| SourceError::Incompatible {
                details: format!("source {}: {e}", self.id).into(),
            })?;
        Ok(Arc::new(
            SnapshotPermits::acquire(
                &self.pipeline,
                cap,
                PG_BASE_SNAPSHOT_CONNECTIONS,
                cancel,
            )
            .await
            .map_err(|_| SourceError::Cancelled)?,
        ))
    }

    /// The anchor of generation `control` (allocated at `version`): on one
    /// timeline of this server, with the continuity stamp of that history.
    /// A generation holding its sinks' floor keeps the owned slot and starts
    /// its stream there, so a change after it (a delete above all) reaches
    /// them; a slot that no longer streams from the floor blocks it.
    /// Otherwise the slot's consistent point, the slot created (or
    /// re-anchored) now. `progress_streams`: a progress resume position
    /// counts as a stream position.
    async fn generation_anchor(
        &self,
        version: u64,
        control: &crate::snapshot_queue::GenerationControl,
        queue: &crate::snapshot_queue::QueueStore,
        chkpt_store: &Arc<dyn CheckpointStore>,
        progress_streams: bool,
    ) -> SourceResult<(Lsn, PgAnchor)> {
        let other = |e: anyhow::Error| SourceError::Other(e);
        let facts = |what: &'static str| async move {
            let (client, conn) = df_tls::connect(self.dsn.expose())
                .await
                .map_err(|e| crate::postgres::connect_error(what, e))?;
            let task = tokio::spawn(async move {
                let _ = conn.await;
            });
            let facts = postgres_continuity::anchor_facts(&client).await;
            task.abort();
            facts.map_err(SourceError::Other)
        };
        let before = facts("snapshot anchor").await?;
        // A generation holding its sinks' floor keeps the owned slot and
        // starts its stream there, so a change after it (a delete above
        // all) reaches them after the copy; the read view is exported after
        // it as always. A slot that no longer streams from the floor blocks
        // the generation.
        let floor = control.floor.as_ref().and_then(pg_anchor_of);
        let incidents = self.incidents();
        let block = |class: &'static str| {
            crate::snapshot_driver::block_floor(
                queue,
                &incidents,
                &self.id,
                control.generation,
                version,
                class,
            )
        };
        let anchor_lsn = match &floor {
            Some(f) => {
                let Ok(at) = Lsn::parse(&f.lsn) else {
                    return Err(block("sinks_position_incomparable").await);
                };
                match postgres_slot_owner::hold_snapshot_slot(
                    self.dsn.expose(),
                    &self.slot,
                    &self.pipeline,
                    &self.id,
                    chkpt_store,
                    at,
                )
                .await?
                {
                    Ok(at) => at,
                    Err(class) => return Err(block(class).await),
                }
            }
            None => {
                prepare_snapshot_slot_anchor(
                    self.dsn.expose(),
                    &self.slot,
                    &self.pipeline,
                    &self.id,
                    chkpt_store,
                    &self.backend,
                    control.generation,
                )
                .await?
            }
        };
        let after = facts("snapshot anchor").await?;
        let record = postgres_continuity::load_record(&self.backend, &self.id)
            .await
            .map_err(other)?;
        let stream_position = match chkpt_store.get_raw(&self.id).await {
            Ok(Some(raw)) => match classify_pg_checkpoint(&raw) {
                Ok(PgResumePosition::Stream(cp)) => Some(cp.chain.is_some()),
                Ok(PgResumePosition::Progress(cp)) if progress_streams => {
                    Some(cp.chain.is_some())
                }
                _ => None,
            },
            Ok(None) => None,
            Err(e) => {
                return Err(SourceError::Checkpoint {
                    details: format!("read the resume checkpoint: {e}").into(),
                });
            }
        };
        let (stamp, new_record) = postgres_continuity::anchor_stamp(
            record.as_ref(),
            before,
            after,
            stream_position,
            &postgres_continuity::new_chain_id(),
        )
        .map_err(|why| SourceError::Incompatible {
            details: format!(
                "source {}: the snapshot anchor's continuity: {why}",
                self.id
            )
            .into(),
        })?;
        if let Some(r) = &new_record {
            postgres_continuity::store_record(&self.backend, &self.id, r)
                .await
                .map_err(other)?;
        }
        // A floor read on another history of the server cannot start this
        // generation's stream.
        if let Some(f) = &floor
            && f.chain.is_some()
            && (f.timeline, f.chain.as_deref(), f.transition)
                != (
                    Some(stamp.timeline),
                    Some(stamp.chain_id.as_str()),
                    Some(stamp.transition),
                )
        {
            return Err(block("sinks_position_incomparable").await);
        }
        Ok((anchor_lsn, PgAnchor::new(anchor_lsn, Some(&stamp))))
    }

    /// Start online generation `control`: the slot anchor (where its
    /// stream starts) with its continuity stamp, the paged plan, the seal,
    /// and the start barrier. No read view is held: the rows are read in
    /// chunks while the stream runs.
    #[allow(clippy::too_many_arguments)]
    async fn start_chunked_generation(
        &self,
        version: u64,
        control: crate::snapshot_queue::GenerationControl,
        inputs: &PgGenerationInputs,
        loader: &PostgresSchemaLoader,
        chkpt_store: &Arc<dyn CheckpointStore>,
        tx: &deltaforge_core::SourceTx,
        cancel: &CancellationToken,
    ) -> SourceResult<ChunkedPrep> {
        let other = |e: anyhow::Error| SourceError::Other(e);
        let queue = &inputs.queue;
        let run = format!("{:032x}", rand::random::<u128>());
        let permits = self.chunked_permits(cancel).await?;

        let (anchor_lsn, anchor) = self
            .generation_anchor(version, &control, queue, chkpt_store, false)
            .await?;

        let plan = self
            .plan_generation(loader, version, &control, None)
            .await?;
        let (version, control) = queue
            .seal_and_run_as(
                version,
                &control,
                plan,
                crate::snapshot_queue::EngineAnchor::Postgres {
                    lsn: anchor.lsn.clone(),
                    timeline: anchor.timeline,
                    chain: anchor.chain.clone(),
                    transition: anchor.transition,
                },
                &run,
                chrono::Utc::now().timestamp_millis(),
                crate::snapshot_queue::GenerationStrategy::Online,
            )
            .await
            .map_err(|e| {
                other(anyhow::anyhow!("seal the snapshot plan: {e}"))
            })?;
        let _ = version;
        info!(
            source_id = %self.id,
            generation = control.generation,
            anchor = %anchor.lsn,
            tables = control.plan.items,
            "online snapshot generation running"
        );

        // The start barrier: no row before the whole cohort entered it.
        let publisher = crate::snapshot_publish::GenerationPublisher::new(
            queue.clone(),
            tx.clone(),
            control.clone(),
            &run,
            Vec::new(),
        );
        if let Err(e) = publisher.start().await {
            return Err(self
                .concurrent_owner(queue, control.generation, &run)
                .await
                .unwrap_or_else(|| other(e.into())));
        }
        if let Err(e) =
            crate::snapshot_driver::await_adoption(&inputs.input(), cancel)
                .await
        {
            if cancel.is_cancelled() {
                return Err(SourceError::Cancelled);
            }
            return Err(self
                .concurrent_owner(queue, control.generation, &run)
                .await
                .unwrap_or_else(|| {
                    other(anyhow::anyhow!("snapshot start barrier: {e}"))
                }));
        }
        Ok(ChunkedPrep {
            control,
            run,
            anchor,
            anchor_lsn,
            cursor: Default::default(),
            seq: 0,
            hold: anchor_lsn,
            permits,
        })
    }

    /// Take over online generation `control` (another run's, interrupted)
    /// under a new run, where its sinks stand (`resume`).
    async fn resume_chunked_generation(
        &self,
        version: u64,
        control: crate::snapshot_queue::GenerationControl,
        resume: crate::snapshot_driver::ChunkedResume,
        inputs: &PgGenerationInputs,
        cancel: &CancellationToken,
    ) -> SourceResult<ChunkedPrep> {
        let permits = self.chunked_permits(cancel).await?;
        let run = format!("{:032x}", rand::random::<u128>());
        let (_, control) = inputs
            .queue
            .resume_run(version, &control, &run)
            .await
            .map_err(|e| SourceError::Incompatible {
                details: format!(
                    "source {}: resume snapshot generation {}: {e}",
                    self.id, control.generation
                )
                .into(),
            })?;
        let anchor = control
            .anchor
            .as_ref()
            .and_then(pg_anchor_of)
            .ok_or_else(|| SourceError::Checkpoint {
                details: "an online generation records no PostgreSQL anchor"
                    .into(),
            })?;
        let anchor_lsn =
            Lsn::parse(&anchor.lsn).map_err(|e| SourceError::Checkpoint {
                details: format!(
                    "invalid snapshot anchor '{}': {e}",
                    anchor.lsn
                )
                .into(),
            })?;
        let hold = match &resume.hold {
            Some(raw) => stored_lsn(raw)?,
            None => anchor_lsn,
        };
        info!(
            source_id = %self.id,
            generation = control.generation,
            cursor = ?resume.cursor,
            seq = resume.seq,
            hold = %hold,
            "online snapshot generation resumed"
        );
        Ok(ChunkedPrep {
            control,
            run,
            anchor,
            anchor_lsn,
            cursor: resume.cursor,
            seq: resume.seq,
            hold,
            permits,
        })
    }
}

impl PostgresSource {
    /// Whether unfinished legacy snapshot progress is ambiguous: among the
    /// tables the configured patterns expand to now (paged discovery, the
    /// same canonical `schema.table` identities the snapshot records), some
    /// are done and some pending.
    async fn legacy_progress_is_ambiguous(
        &self,
        progress: &postgres_snapshot::SnapshotProgress,
    ) -> SourceResult<bool> {
        let (client, conn) =
            df_tls::connect(self.dsn.expose()).await.map_err(|e| {
                crate::postgres::connect_error(
                    "discover tables to check snapshot progress",
                    e,
                )
            })?;
        let conn_task = tokio::spawn(async move {
            let _ = conn.await;
        });
        // One catalog snapshot for every page.
        client
            .batch_execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .await
            .map_err(|e| SourceError::Other(e.into()))?;
        let mut discovery = crate::snapshot_discovery::Discovery::new(
            &self.tables,
            self.snapshot_cfg.discovery_page_size,
        );
        let mut scan = crate::snapshot_frontier::LegacyProgressScan::default();
        while !discovery.is_done() && !scan.settled() {
            let rows = postgres_schema_loader::discovery_page(
                &client,
                &self.tables,
                discovery.after(),
                discovery.page_size(),
            )
            .await?;
            for (schema, table) in discovery.accept(rows)? {
                scan.observe(progress.table_done(&schema, &table));
            }
        }
        conn_task.abort();
        Ok(scan.ambiguous(progress.finished))
    }

    /// Freeze the PostgreSQL cluster lineage from `system_identifier` - the same
    /// authority used by the failover identity path (`pg_control_system()`, no
    /// superuser). Fails with an actionable error if it is unavailable.
    async fn capture_snapshot_lineage(
        &self,
        client: &tokio_postgres::Client,
    ) -> SourceResult<PersistedLineage> {
        let row = client
            .query_opt("SELECT system_identifier FROM pg_control_system()", &[])
            .await
            .map_err(|e| {
                SourceError::Other(anyhow::anyhow!(
                    "reading system_identifier (pg_control_system): {e}; the \
                     CDC role needs EXECUTE on pg_control_system()"
                ))
            })?;
        let sysid: i64 = row
            .ok_or_else(|| {
                SourceError::Other(anyhow::anyhow!(
                    "system_identifier unavailable; cannot mint stable \
                     snapshot ids"
                ))
            })?
            .get(0);
        Ok(PersistedLineage::Postgres {
            system_identifier: sysid as u64,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_inner(
        &self,
        tx: deltaforge_core::SourceTx,
        chkpt_store: Arc<dyn CheckpointStore>,
        cancel: CancellationToken,
        paused: Arc<AtomicBool>,
        pause_notify: Arc<Notify>,
        ready: deltaforge_core::SourceReady,
        boundary: deltaforge_core::CaptureBoundary,
    ) -> SourceResult<()> {
        // Verify the physical lineage (cluster system_identifier + database OID)
        // and establish the schema-registry scope BEFORE any registry access:
        // persist it durably (fail closed), then publish it to this pipeline's
        // loaders. A replaced database therefore gets a fresh schema namespace
        // instead of inheriting schemas through a reused source id.
        establish_registry_scope(
            self.dsn.expose(),
            &self.backend,
            &self.registry_scope,
            &self.tenant,
            &self.id,
        )
        .await?;

        let (components, config, last_checkpoint, _) =
            prepare_replication_client(
                self.dsn.expose(),
                &self.id,
                &self.slot,
                &self.publication,
                &chkpt_store,
            )
            .await?;

        // The snapshot decision is the generation driver's (design section
        // 4): an incomplete generation is replaced, never resumed as a
        // stream; a completed one streams.
        let (start, generation_inputs) =
            self.decide_snapshot(&chkpt_store).await?;
        let mut startup_retry = RetryPolicy::default();
        let needs_snapshot = matches!(start, PgStart::Generation { .. });
        // An online generation resumes where its sinks stand: the stream at
        // the lowest one (the anchor while a sink is at its start).
        let chunked_resume = match &start {
            PgStart::Resume { control, .. } => Some(
                crate::snapshot_driver::chunked_resume(
                    &generation_inputs
                        .as_ref()
                        .expect("a generation has its inputs")
                        .input(),
                    control,
                )
                .await
                .map_err(|e| {
                    crate::snapshot_driver::source_error(&self.id, e)
                })?,
            ),
            _ => None,
        };
        let resume = match &start {
            PgStart::Generation { .. } => None,
            PgStart::Resume { control, .. } => {
                let from =
                    chunked_resume.as_ref().and_then(|r| r.from.as_deref());
                Some(match from {
                    Some(raw) => stored_lsn(raw)?,
                    None => control
                        .anchor
                        .as_ref()
                        .and_then(pg_anchor_of)
                        .and_then(|a| Lsn::parse(&a.lsn).ok())
                        .ok_or_else(|| SourceError::Checkpoint {
                            details: "an online generation records no \
                                      PostgreSQL anchor"
                                .into(),
                        })?,
                })
            }
            PgStart::Stream { completed_anchor } => last_checkpoint
                .as_ref()
                .map(|_| config.start_lsn)
                .or(*completed_anchor),
        };

        crate::stream_probe::before_capture_boundary().await;
        // A first start's capture boundary is the slot's consistent point:
        // the slot holds it durably on the server, so a retry or restart
        // before the start checkpoint exists starts there again.
        let start_lsn = if let Some(resume) = resume {
            // Resuming from a checkpoint: the saved LSN is trusted only once
            // the slot is verified to hold it. Fails closed: replication never
            // opens while that is unknown; a plausibly transient cause is
            // retried (cancellably, for a bounded time), anything else stops.
            verify_resume_position(
                self.dsn.expose(),
                &self.id,
                &self.slot,
                &resume.to_string(),
                &cancel,
                REACHABILITY_RETRY_WINDOW,
                &IncidentStore::new(Arc::clone(&self.backend), &self.pipeline),
            )
            .await?;
            resume
        } else {
            loop {
                let ensure_result = if needs_snapshot {
                    // The slot anchor is established by
                    // prepare_snapshot_slot_anchor (below) at the slot's
                    // consistent point; here we only verify the publication.
                    ensure_publication_exists(
                        self.dsn.expose(),
                        &self.publication,
                        &self.tables,
                    )
                    .await
                    .map(|_| Lsn::from(0u64))
                } else {
                    ensure_slot_and_publication(
                        self.dsn.expose(),
                        &self.slot,
                        &self.publication,
                        &self.tables,
                        &postgres_slot_owner::StreamSlotOwner {
                            chkpt: &chkpt_store,
                            pipeline: &self.pipeline,
                            source_id: &self.id,
                        },
                    )
                    .await
                };
                match ensure_result {
                    Ok(lsn) => break lsn,
                    Err(LoopControl::Reconnect) => {
                        let delay = startup_retry
                            .next_backoff()
                            .min(Duration::from_secs(MAX_STARTUP_BACKOFF_SECS));
                        warn!(
                            source_id = %self.id,
                            delay_secs = delay.as_secs(),
                            "startup check failed, retrying after backoff"
                        );
                        tokio::select! {
                            _ = tokio::time::sleep(delay) => {}
                            _ = cancel.cancelled() => {
                                info!(source_id = %self.id, "cancelled during startup retry");
                                return Err(SourceError::Cancelled);
                            }
                        }
                    }
                    Err(LoopControl::Stop) => {
                        info!(source_id = %self.id, "stop requested during startup");
                        return Err(SourceError::Cancelled);
                    }
                    Err(LoopControl::Fail(e)) => {
                        error!(source_id = %self.id, error = %e, "fatal error during startup");
                        return Err(e);
                    }
                    Err(LoopControl::ReloadSchema { .. }) => continue,
                    // The ensure/startup path does not decode Relation messages,
                    // so drift cannot originate here; retry defensively.
                    Err(LoopControl::SchemaDrift(_)) => continue,
                }
            }
        };
        if crate::stream_probe::take_fail_after_capture_boundary() {
            return Err(SourceError::Connect {
                details: "stream open failed after the capture boundary was \
                          established (test seam)"
                    .into(),
            });
        }

        // Complete rows, before anything is snapshotted or streamed: a sink of
        // the pipeline needs every value, so every captured table with
        // TOAST-capable columns must send its full old row.
        if self
            .snapshot_cohort
            .lock()
            .expect("not poisoned")
            .complete_rows_required
        {
            postgres_toast::preflight(
                self.dsn.expose(),
                &self.id,
                std::slice::from_ref(&self.publication),
                &AllowList::new(&self.tables),
            )
            .await?;
        }

        // The immutable-publication contract, before anything is snapshotted,
        // decoded, emitted or checkpointed: registered, enforced, unchanged
        // since the registration this source accepted (or re-registered under
        // a recorded maintenance decision), and no stream from before it.
        let publication_key = postgres_publication::record_key(
            &self.tenant,
            &self.id,
            &self.publication,
        );
        let admitted = postgres_publication::verify_for_start(
            self.dsn.expose(),
            &self.id,
            &self.publication,
            &self.backend,
            &publication_key,
            if needs_snapshot {
                postgres_publication::Start::Generation
            } else {
                postgres_publication::Start::Stream(start_lsn.as_u64())
            },
        )
        .await?;
        let maintenance = admitted.abandon_to.is_some();
        let start_lsn = admitted.abandon_to.map(Lsn::from).unwrap_or(start_lsn);

        let schema_loader = PostgresSchemaLoader::new(
            self.dsn.clone(),
            self.registry.clone(),
            &self.tenant,
            &self.pipeline,
            self.registry_scope.clone(),
        );
        // No schema is enumerated or loaded at a CDC start: each table is
        // resolved at its first Relation (design spec 7.23). Only a snapshot
        // discovers the tables it copies (paged, in `prepare_snapshot`); the
        // per-Relation replica-identity warning covers what the startup loop
        // used to report.

        let chunked_strategy = self.snapshot_cfg.strategy
            == deltaforge_config::SnapshotStrategy::Online;
        let mut chunked_prep: Option<ChunkedPrep> = None;
        let start_lsn = match start {
            PgStart::Generation { version, control } if chunked_strategy => {
                info!(source_id = %self.id, "starting the online snapshot generation");
                let prep = self
                    .start_chunked_generation(
                        version,
                        *control,
                        generation_inputs
                            .as_ref()
                            .expect("a generation has its inputs"),
                        &schema_loader,
                        &chkpt_store,
                        &tx,
                        &cancel,
                    )
                    .await?;
                let lsn = prep.anchor_lsn;
                chunked_prep = Some(prep);
                lsn
            }
            PgStart::Resume { version, control } => {
                chunked_prep = Some(
                    self.resume_chunked_generation(
                        version,
                        *control,
                        chunked_resume.expect("a resume has its positions"),
                        generation_inputs
                            .as_ref()
                            .expect("a generation has its inputs"),
                        &cancel,
                    )
                    .await?,
                );
                start_lsn
            }
            PgStart::Generation { version, control } => {
                info!(source_id = %self.id, "starting the snapshot generation");
                self.run_generation(
                    version,
                    *control,
                    generation_inputs
                        .as_ref()
                        .expect("a generation has its inputs"),
                    &schema_loader,
                    &chkpt_store,
                    &tx,
                    &cancel,
                )
                .await?
            }
            PgStart::Stream { .. } => start_lsn,
        };

        // Flag a completed snapshot taken under the legacy (pre-hardening) anchor,
        // which could have lost rows committed during snapshot setup. The gauge is
        // held at 1 with a structured startup warning until a safe-anchor
        // re-snapshot records the current anchor version, then it reads 0.
        {
            let progress: SnapshotProgress = chkpt_store
                .get_raw(&postgres_snapshot::progress_key(&self.id))
                .await
                .ok()
                .flatten()
                .and_then(|b| serde_json::from_slice(&b).ok())
                .unwrap_or_default();
            let unsafe_legacy = progress.finished
                && progress.anchor_version
                    < postgres_snapshot::SNAPSHOT_ANCHOR_VERSION;
            if unsafe_legacy {
                warn!(
                    source_id = %self.id,
                    pipeline = %self.pipeline,
                    "initial snapshot was taken under the legacy anchor that could \
                     lose rows committed during snapshot setup; re-snapshot \
                     (snapshot mode 'always' once, or drop the checkpoint) to \
                     record the safe anchor and clear deltaforge_snapshot_unsafe_anchor"
                );
            }
            metrics::gauge!(
                "deltaforge_snapshot_unsafe_anchor",
                "pipeline" => self.pipeline.clone(),
                "source" => self.id.clone(),
            )
            .set(if unsafe_legacy { 1.0 } else { 0.0 });
        }

        // Re-verify the lineage immediately before opening replication (a
        // snapshot may have run since the startup read, and the server may have
        // changed meanwhile): another cluster is refused before
        // START_REPLICATION, and a first-seen identity is persisted first. The
        // verified read also gives the provisional row/DDL/message ids. If the
        // lineage cannot be verified we fail closed rather than open
        // replication on an unknown server.
        let stream_lineage =
            fetch_pg_lineage_verified(self.dsn.expose()).await?;
        refuse_server_change(
            &self.backend,
            &self.tenant,
            &self.id,
            &stream_lineage,
        )
        .await?;
        let system_identifier =
            stream_lineage.identity.system_identifier as u64;
        verify_identity_before_connect(
            &ServerIdentity::from(stream_lineage.identity.clone()),
            &IdentityStore::new(Arc::clone(&self.backend)),
            &self.id,
        )
        .await?;

        info!(
            source_id = %self.id, host = %components.host, slot = %self.slot,
            publication = %self.publication, start_lsn = %start_lsn,
            "postgres source starting"
        );

        let config = config.with_start_lsn(start_lsn);
        // The safety boundary of every stream this run opens: continuity of
        // the durable checkpoint, proven on each stream's own session before
        // its START_REPLICATION.
        let stream_proof = postgres_helpers::StreamProof {
            dsn: self.dsn.clone(),
            slot: self.slot.clone(),
            source_id: self.id.clone(),
            pipeline: self.pipeline.clone(),
            tenant: self.tenant.clone(),
            checkpoints: chkpt_store.clone(),
            backend: Arc::clone(&self.backend),
            active: Default::default(),
            recovery_window: REACHABILITY_RETRY_WINDOW,
            recovery_retry: Default::default(),
            token: Default::default(),
            max_message_size: self.max_message_size,
        };

        let client = connect_replication_with_retries(
            &self.id,
            config.clone(),
            &stream_proof,
            true,
            &cancel,
            first_connect_retry(),
        )
        .await?;

        let database = postgres_health::current_database(self.dsn.expose())
            .await
            .map_err(SourceError::Other)?;
        let backend = Arc::clone(&self.backend);
        let repl_client = Arc::new(Mutex::new(client));
        let mut ctx = RunCtx {
            source_id: self.id.clone(),
            pipeline: self.pipeline.clone(),
            tenant: self.tenant.clone(),
            host: components.host.clone(),
            database,
            dsn: self.dsn.clone(),
            tx,
            chkpt: chkpt_store.clone(),
            cancel,
            paused,
            pause_notify,
            schema: schema_loader,
            allow: AllowList::new(&self.tables),
            complete_rows: self
                .snapshot_cohort
                .lock()
                .expect("not poisoned")
                .complete_rows_required,
            publication: self.publication.clone(),
            publication_registration: admitted.registration.clone(),
            retry: RetryPolicy::default(),
            inactivity: Duration::from_secs(60),
            relation_map: HashMap::new(),
            type_names: HashMap::new(),
            type_mapping: self.type_mapping,
            last_lsn: start_lsn,
            resume_lsn: start_lsn,
            drift_resolver: crate::incident_drafts::DriftResolver::new(
                Arc::clone(&self.backend),
                &self.pipeline,
                &self.id,
            ),
            open_tx_events: 0,
            idle_checkpoint_interval: (self.idle_checkpoint_secs > 0)
                .then(|| Duration::from_secs(self.idle_checkpoint_secs)),
            last_idle_checkpoint: None,
            current_tx_id: None,
            current_tx_commit_time: None,
            current_final_lsn: None,
            change_ordinal: 0,
            system_identifier,
            message_ordinal: 0,
            repl_client: Arc::clone(&repl_client),
            repl_epoch: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            outbox_prefixes: self.outbox_prefixes.clone(),
            identity_store: IdentityStore::new(Arc::clone(&backend)),
            registry_scope: self.registry_scope.clone(),
            registry_backend: Arc::clone(&backend),
            event_counters: crate::event_counters::EventCounters::new(
                &self.pipeline,
                &self.id,
                deltaforge_core::table_metrics::for_pipeline(&self.pipeline),
            ),
            cached_lsn: None,
            stamp: Arc::clone(&stream_proof.active),
            stream_token: Arc::clone(&stream_proof.token),
            stamp_members: Arc::from(""),
            catalog: postgres_catalog_capture::CatalogSession::new(
                self.dsn.clone(),
            )
            .with_stream_alive(stream_alive(&repl_client)),
            catalog_digests: HashMap::new(),
            open_annotation_incidents: None,
            lookahead: Default::default(),
            deferred: None,
            prepared: HashMap::new(),
            restamped: HashMap::new(),
            stream_relations: Default::default(),
            stream_relations_epoch: 0,
            catalog_ahead: None,
            window_op: Default::default(),
            ahead: None,
            chunked: None,
            progress_members: None,
            unseen: Default::default(),
            sent_lsn: start_lsn,
            jobs: self.jobs(),
            signal_table: postgres_jobs::split_table(
                &self.snapshot_cfg.signal_table,
            ),
            signal_prefix: self.snapshot_cfg.signal_message_prefix.clone(),
        };
        if self.activation_capture_concurrency > 0 {
            ctx.catalog_ahead = Some(ctx.ahead_session());
        }
        ctx.refresh_stamp();

        // The server may have changed between the check above and the open:
        // verify again before the first message is read.
        check_identity_post_reconnect(&mut ctx).await?;

        // Before anything is delivered: every configured sink without a
        // checkpoint gets this start position, durably, so a batch it fails
        // before its first acknowledgement is replayed to it on restart.
        // Fails closed: no message is read without it.
        let start = serde_json::to_vec(&PostgresCheckpoint {
            lsn: start_lsn.to_string(),
            tx_id: None,
            timeline: ctx.active_stamp().map(|s| s.timeline),
            chain: ctx.active_stamp().map(|s| s.chain_id),
            transition: ctx.active_stamp().map(|s| s.transition),
            ..Default::default()
        })
        .map_err(|e| SourceError::Checkpoint {
            details: format!("encode the start checkpoint: {e}").into(),
        })?;
        chkpt_store
            .initialize_sink_checkpoints(&self.id, &start)
            .await
            .map_err(|e| SourceError::Checkpoint {
                details: format!(
                    "could not initialize the sink checkpoints at the start \
                     position: {e}"
                )
                .into(),
            })?;

        // The capture boundary: durable (the slot, and the start checkpoint
        // for every sink). A generation's anchor is published only once the
        // generation is durably completed; until then a failure replaces it.
        let in_generation = needs_snapshot || chunked_prep.is_some();
        let capture_start = CaptureStart::Postgres {
            origin: if in_generation {
                CaptureOrigin::Snapshot
            } else if maintenance {
                CaptureOrigin::Maintenance
            } else if last_checkpoint.is_some() {
                CaptureOrigin::Resume
            } else if resume.is_some() {
                CaptureOrigin::Snapshot
            } else {
                CaptureOrigin::FirstStart
            },
            lineage: self
                .registry_scope
                .current()
                .ok()
                .map(|s| s.lineage().lineage_hash.clone()),
            system_identifier,
            slot: self.slot.clone(),
            lsn: start_lsn.to_string(),
        };
        let mut chunk_rx = None;
        if let Some(prep) = chunked_prep.take() {
            // The completion watch starts once the rows are produced.
            let watch = (
                generation_inputs
                    .clone()
                    .expect("a generation has its inputs"),
                self.incidents(),
                Arc::clone(&self.snapshot_cohort),
                ctx.cancel.clone(),
                (boundary.clone(), capture_start.clone()),
            );
            let (driver, rx) = postgres_chunked::ChunkDriver::start(
                postgres_chunked::ChunkedStart {
                    owner: postgres_chunked::Owner::Generation {
                        queue: self.queue(),
                        chain: prep.control.snapshot_chain.clone(),
                        generation: prep.control.generation,
                        anchor: postgres_chunked::PgOnlineAnchor::new(
                            prep.anchor,
                        )
                        .map_err(SourceError::Other)?,
                        on_terminal: Box::new(move || {
                            crate::snapshot_driver::spawn_completion_watch(
                                watch.0, watch.1, watch.2, watch.3, watch.4,
                            )
                        }),
                    },
                    run: prep.run,
                    lineage: prep.control.lineage.clone(),
                    cursor: prep.cursor,
                    seq: prep.seq,
                    hold: prep.hold,
                    chunk_size: self.snapshot_cfg.chunk_size,
                    max_window_keys: self.snapshot_cfg.max_window_keys,
                    page_size: self.snapshot_cfg.discovery_page_size,
                    lanes: self.snapshot_cfg.max_parallel_tables,
                    reader: postgres_chunked::Reader {
                        dsn: self.dsn.clone(),
                        loader: ctx.schema.clone(),
                        source_id: self.id.clone(),
                        pipeline: self.pipeline.clone(),
                        tenant: self.tenant.clone(),
                        generation: prep.control.generation,
                        lineage: prep.control.lineage.clone(),
                        type_mapping: self.type_mapping,
                    },
                    permits: prep.permits,
                },
            )
            .map_err(SourceError::Other)?;
            ctx.progress_members = Some(driver.members());
            ctx.refresh_stamp();
            ctx.chunked = Some(Box::new(driver));
            chunk_rx = Some(rx);
        } else if needs_snapshot {
            crate::snapshot_driver::spawn_completion_watch(
                generation_inputs
                    .clone()
                    .expect("a generation has its inputs"),
                self.incidents(),
                Arc::clone(&self.snapshot_cohort),
                ctx.cancel.clone(),
                (boundary.clone(), capture_start.clone()),
            );
        }

        // Controlled credential rotation (opt-in, file-backed credentials only).
        // The runtime owns the watcher/manager task (a child of the source cancel
        // token); it is cancelled and joined after the loop on every exit path
        // (`shutdown` below), with `Drop` as the abort backstop for panics.
        let mut rotation = match &self.rotation {
            Some(spec) => Some(postgres_rotation::RotationRuntime::spawn(
                spec,
                ctx.dsn.clone(),
                self.id.clone(),
                self.pipeline.clone(),
                self.slot.clone(),
                self.publication.clone(),
                chkpt_store.clone(),
                stream_proof.clone(),
                &ctx.cancel,
            )?),
            None => None,
        };

        // Startup checks passed and the stream is open on the verified
        // server: the source half of the verified-running barrier.
        ready.mark();
        // A stream start's boundary is durable and its stream open: the
        // pipeline may report running. No data event is awaited.
        if !in_generation {
            boundary.publish(capture_start);
        }
        info!("entering replication loop");
        // Durable delivery frontier (separate from `ctx.last_lsn`, the read position):
        // the acknowledged LSN reported to PostgreSQL as flushed, sourced only from the
        // per-sink checkpoint store. Re-read change-driven (`WalFeedback`): the
        // coordinator publishes a generation after each persisted per-sink commit, and
        // a long fallback re-confirms during idle, so neither steady traffic nor idle
        // sources read the control store per event. Idle keepalives are emitted by the
        // replication worker, carrying whatever frontier is set.
        let mut wal_feedback =
            WalFeedback::new(chkpt_store.as_ref(), &self.pipeline, &self.id);
        // The loop runs inside an async block so its result can be captured and the
        // rotation runtime cancelled+joined before teardown, on both the normal and
        // fatal exit paths. A fatal result (including gate-6 rotation failures) is
        // re-propagated after join and before the teardown checkpoint put.
        let job_run = format!("{:032x}", rand::random::<u128>());
        // `None`: polled at once, before the stream hands over any position.
        // A job left running by an earlier run resumes from the progress its
        // sinks hold; a position handed over first would carry none and
        // replace that progress, and the job would start over.
        let mut job_poll: Option<std::time::Instant> = None;
        let loop_result: SourceResult<()> = async {
        loop {
            let was_paused = ctx.paused.load(std::sync::atomic::Ordering::SeqCst);
            if !pause_until_resumed(&ctx.cancel, &ctx.paused, &ctx.pause_notify)
                .await
            {
                break;
            }
            if was_paused {
                wal_feedback.invalidate();
            }

            // The online generation: ask for its next chunk, emit a read one
            // the stream passed, or finish.
            if ctx.chunked.is_none() {
                chunk_rx = None;
            }
            if let Err(c) = postgres_chunked::step(&mut ctx).await {
                match c {
                    LoopControl::Fail(e) => return Err(e),
                    _ => continue,
                }
            }
            // Table jobs: with no copy running, at a transaction boundary,
            // take the next one (or settle a copied one).
            if ctx.chunked.is_none()
                && at_tx_boundary(&ctx)
                && job_poll.is_none_or(|t| t.elapsed() >= JOB_POLL)
            {
                job_poll = Some(std::time::Instant::now());
                match self.poll_jobs(&mut ctx, &job_run, &chkpt_store).await {
                    Ok(Some(rx)) => chunk_rx = Some(rx),
                    Ok(None) => {}
                    Err(e) => {
                        warn!(source_id = %self.id, error = %e, "snapshot jobs not polled");
                    }
                }
            }

            // Rotation: schedule Stage-A preflight concurrently with the stream,
            // and apply the Stage-B swap only at a whole-transaction boundary.
            if let Some(rt) = rotation.as_mut() {
                rt.drive_preflight(&ctx);
                // Never while a window's queue waits: the replacement stream
                // would send its events again.
                if ctx.current_tx_id.is_none() && ctx.lookahead.is_empty() {
                    // A CloseUncertain/FailedClosed outcome returns an error from
                    // this block (gate 6). After join, `loop_result?` re-propagates
                    // it before the teardown checkpoint put, so the checkpoint never
                    // advances past the last committed transaction.
                    rt.apply_at_boundary(&mut ctx).await?;
                    // The replacement (or the restored old stream) is the
                    // authoritative one now, before its first event.
                    ctx.refresh_stamp();
                }
            }

            // A new stream session (reconnect, rotation) starts with no
            // relations; at the bound, recycle it at this boundary.
            let epoch = ctx.repl_epoch.load(std::sync::atomic::Ordering::SeqCst);
            if epoch != ctx.stream_relations_epoch {
                ctx.stream_relations.clear();
                ctx.stream_relations_epoch = epoch;
            }
            let recycle = recycle_due(self.max_stream_relations, &ctx);

            // Report the durable delivery frontier to PostgreSQL before blocking on the
            // next read, re-reading it only when it may have changed, so WAL is released
            // only up to what the sinks have durably acknowledged. Fails closed (stops
            // the source before the teardown put) on a malformed checkpoint or prolonged
            // checkpoint-store unavailability.
            let exclusions_version = self
                .snapshot_cohort
                .lock()
                .expect("not poisoned")
                .exclusions_version;
            advance_wal_feedback(
                &ctx,
                &chkpt_store,
                &mut wal_feedback,
                exclusions_version,
            )
            .await?;

            debug!(source_id = %self.id, "reading next event");

            // The read future is dropped when the rotation or feedback arm fires; both
            // are cancellation-safe (the mpsc receiver keeps any buffered event and the
            // client lock is released), so the next iteration simply reads again.
            // An activation window's queue first, in order; then what ended
            // its read ahead.
            let event_result = if recycle {
                Err(LoopControl::Reconnect)
            } else if let Some(q) = ctx.lookahead.pop_front() {
                postgres_activation_window::dispatch(&mut ctx, q.event, q.may_open)
                    .await
            } else if let Some(d) = ctx.deferred.take() {
                match d {
                    postgres_activation_window::Deferred::Ended => {
                        info!(source_id = %self.id, "replication stream ended");
                        break;
                    }
                    postgres_activation_window::Deferred::Control(c) => Err(c),
                }
            } else { match rotation.as_mut() {
                // Idle-source wakeup: race the read against rotation activity so a
                // rotation applies even when no events are flowing.
                Some(rt) => {
                    tokio::select! {
                        r = read_next_event(&ctx) => match r {
                            Ok(Some(event)) => {
                                postgres_activation_window::dispatch(&mut ctx, event, true).await
                            }
                            Ok(None) => {
                                info!(source_id = %self.id, "replication stream ended");
                                break;
                            }
                            Err(ctrl) => Err(ctrl),
                        },
                        _ = rt.wait_activity() => continue,
                        _ = wal_feedback.wait_due() => continue,
                        Some(r) = postgres_chunked::recv(&mut chunk_rx) => {
                            postgres_chunked::on_result(&mut ctx, r).await
                        }
                    }
                }
                None => {
                    tokio::select! {
                        r = read_next_event(&ctx) => match r {
                            Ok(Some(event)) => {
                                postgres_activation_window::dispatch(&mut ctx, event, true).await
                            }
                            Ok(None) => {
                                info!(source_id = %self.id, "replication stream ended");
                                break;
                            }
                            Err(ctrl) => Err(ctrl),
                        },
                        _ = wal_feedback.wait_due() => continue,
                        Some(r) = postgres_chunked::recv(&mut chunk_rx) => {
                            postgres_chunked::on_result(&mut ctx, r).await
                        }
                    }
                }
            } };

            // A catalog failure caused by the stream's own end reconnects.
            let event_result = match event_result {
                Err(LoopControl::Fail(e)) => {
                    Err(postgres_event::fail_or_reconnect(&mut ctx, e).await)
                }
                other => other,
            };
            match event_result {
                Ok(()) => {}
                Err(LoopControl::ReloadSchema { schema, table }) => {
                    // Fail closed if the reload fails: continuing would decode the
                    // rows that triggered the reload against a stale cached schema.
                    // (MySQL already propagates here; this matches it.)
                    if let (Some(s), Some(t)) = (schema, table) {
                        info!(schema = %s, table = %t, "reloading schema");
                        ctx.schema.reload_schema(&s, &t).await?;
                    } else {
                        // Never enumerates: forget every cached schema; each
                        // table reloads at its next use.
                        info!("clearing cached schemas");
                        ctx.schema.clear_cache().await;
                    }
                }
                Err(LoopControl::SchemaDrift(drift)) => {
                    // Apply the policy. Halt fails closed: the drift Relation
                    // precedes the transaction's rows, so the open transaction
                    // stays uncommitted (the coordinator discards it, no sink
                    // checkpoint advances past the last committed pre-drift
                    // transaction) and the graceful-stop checkpoint put is
                    // skipped. Adapt continues: the changed table's next row
                    // binds its new Relation (version, then binding, durable)
                    // before it is emitted.
                    apply_schema_drift(
                        &ctx.schema,
                        &self.on_schema_drift,
                        &drift,
                        &self.id,
                    )
                    .await?;
                    // Adapted: the table's changed schema is accepted.
                    ctx.drift_resolver
                        .accepted(&format!("{}.{}", drift.schema, drift.table))
                        .await;
                }
                Err(LoopControl::Reconnect) => {
                    // The new stream sends everything after the last commit
                    // again, Relations included.
                    ctx.lookahead.clear();
                    ctx.deferred = None;
                    ctx.prepared.clear();
                    ctx.restamped.clear();
                    postgres_activation_window::discard_ahead(&mut ctx);
                    if recycle {
                        // Not a failure: no backoff. The catalog session
                        // starts again with the stream (its cached state too).
                        info!(
                            source_id = %self.id,
                            relations = ctx.stream_relations.len(),
                            max_stream_relations = self.max_stream_relations,
                            "stream recycled"
                        );
                        metrics::counter!(
                            "deltaforge_pg_stream_recycles_total",
                            "pipeline" => self.pipeline.clone(),
                            "source" => self.id.clone(),
                        )
                        .increment(1);
                        // The old walsender holds the slot until its stream
                        // ends: close it, then wait for the release, so the
                        // new START_REPLICATION is not refused.
                        close_for_recycle(&mut ctx, &self.slot).await;
                        ctx.catalog.recycle();
                        if let Some(c) = ctx.catalog_ahead.as_mut() {
                            c.recycle();
                        }
                    } else {
                        let delay = ctx.retry.next_backoff();
                        warn!(
                            source_id = %self.id,
                            delay_ms = delay.as_millis(),
                            "scheduling reconnect after backoff"
                        );

                        tokio::select! {
                            _ = tokio::time::sleep(delay) => {}
                            _ = ctx.cancel.cancelled() => {
                                info!(source_id = %self.id, "cancelled during reconnect backoff");
                                break;
                            }
                        }
                    }

                    // Never send START_REPLICATION to another cluster.
                    if !verify_before_reconnect(&mut ctx).await? {
                        info!(source_id = %self.id, "cancelled during reconnect");
                        break;
                    }
                    // Resume at the last commit handed on; a transaction cut
                    // off mid-stream is abandoned here and sent again in full
                    // (from its BEGIN) by the new stream.
                    if let Some(xid) = ctx.current_tx_id.take() {
                        let abandoned = std::mem::take(&mut ctx.open_tx_events);
                        warn!(
                            source_id = %self.id,
                            pipeline = %self.pipeline,
                            xid,
                            final_lsn = ?ctx.current_final_lsn,
                            last_complete_position = %ctx.resume_lsn,
                            abandoned_events = abandoned,
                            duplicates_possible =
                                "only with batch.respect_source_tx=false",
                            "stream ended inside a transaction: abandoning it and \
                             replaying it in full from the last complete position"
                        );
                        metrics::counter!(
                            "deltaforge_source_transaction_aborts_total",
                            "pipeline" => self.pipeline.clone(),
                            "source" => self.id.clone(),
                        )
                        .increment(1);
                        metrics::counter!(
                            "deltaforge_source_replayed_events_total",
                            "pipeline" => self.pipeline.clone(),
                            "source" => self.id.clone(),
                        )
                        .increment(abandoned);
                        ctx.tx
                            .send(SourceItem::TxAbort {
                                tx_id: xid.to_string(),
                            })
                            .await
                            .map_err(|e| SourceError::Other(e.into()))?;
                        ctx.current_tx_commit_time = None;
                        ctx.current_final_lsn = None;
                    }
                    ctx.last_lsn = ctx.resume_lsn;
                    // The new stream sends everything after `resume_lsn`
                    // again: nothing after it counts as received, and an
                    // open chunk is read again.
                    ctx.sent_lsn = ctx.resume_lsn;
                    if let Some(d) = ctx.chunked.as_mut() {
                        d.discard();
                    }
                    // The current credentials (a rotation may have replaced
                    // the ones the source started with).
                    let reconnect_config = postgres_helpers::build_replication_config(
                        &postgres_helpers::parse_dsn(ctx.dsn.expose())?,
                        &self.slot,
                        &self.publication,
                        ctx.resume_lsn,
                    )?;

                    match connect_replication_with_retries(
                        &self.id,
                        reconnect_config,
                        &stream_proof.with_dsn(ctx.dsn.clone()),
                        true,
                        &ctx.cancel,
                        ctx.retry.clone(),
                    )
                    .await
                    {
                        Ok(new_client) => {
                            feedback_delay::FeedbackDelayMetrics::replace_client(
                                &mut *ctx.repl_client.lock().await,
                                new_client,
                            );
                            ctx.repl_epoch
                                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                            ctx.refresh_stamp();
                            ctx.retry.reset();
                            info!(source_id = %self.id, "reconnected successfully");
                            check_identity_post_reconnect(&mut ctx).await?;
                        }
                        Err(e) => {
                            error!(
                                source_id = %self.id, error = %e,
                                "reconnect failed after retries"
                            );
                            return Err(e);
                        }
                    }
                }
                Err(LoopControl::Stop) => {
                    info!(source_id = %self.id, "stop requested");
                    break;
                }
                Err(LoopControl::Fail(e)) => {
                    error!(source_id = %self.id, error = %e, "unrecoverable error");
                    return Err(e);
                }
            }
        }
        Ok(())
        }
        .await;

        // Cancel and join the rotation tasks on every exit path (normal or fatal),
        // so no watcher/preflight task outlives the source.
        if let Some(rt) = rotation.take() {
            rt.shutdown().await;
        }

        // Feedback-delay measurements still pending when the source stops
        // will never be observed.
        if wal_feedback.refresh_since.is_some() {
            wal_feedback.delay.dropped(feedback_delay::REFRESH);
        }
        if ctx
            .repl_client
            .lock()
            .await
            .feedback_pending_since()
            .is_some()
        {
            wal_feedback.delay.dropped(feedback_delay::SEND);
        }

        // Re-propagate a fatal loop outcome (e.g. a gate-6 rotation failure) before
        // the teardown checkpoint put, so the checkpoint never advances past the
        // last committed transaction.
        loop_result?;

        // Persist the read position as the aggregate checkpoint ONLY when this store
        // does not derive the resume position from per-sink checkpoints. In production
        // the coordinator writes per-sink checkpoints (only after sink acknowledgement)
        // and the resume position is their minimum; writing the read position here would
        // resume ahead of un-acknowledged deliveries and lose them on restart (e.g. a
        // clean stop during a sink outage).
        if !chkpt_store.manages_per_sink_checkpoints() {
            let _ = chkpt_store
                .put(
                    &self.id,
                    PostgresCheckpoint {
                        lsn: ctx.last_lsn.to_string(),
                        tx_id: None,
                        timeline: ctx.active_stamp().map(|s| s.timeline),
                        chain: ctx.active_stamp().map(|s| s.chain_id),
                        transition: ctx.active_stamp().map(|s| s.transition),
                        ..Default::default()
                    },
                )
                .await;
        }

        if let Err(e) = ctx.repl_client.lock().await.shutdown().await {
            warn!(error = %e, "error during replication client shutdown");
        }

        Ok(())
    }
}

/// How long the durable checkpoint store may be transiently unavailable before the
/// source stops fail-closed rather than keep consuming with stale recovery authority
/// (and unbounded retained WAL).
const FEEDBACK_STORE_UNAVAILABLE_STOP: Duration = Duration::from_secs(60);

/// How soon a transiently failed durable-frontier read is retried. The prior
/// frontier holds meanwhile, bounded by [`FEEDBACK_STORE_UNAVAILABLE_STOP`].
const FEEDBACK_RETRY_AFTER_FAILURE: Duration = Duration::from_secs(1);

/// WAL feedback across loop iterations: the last durable frontier read, when it
/// must be read again, and a transient store-unavailability window.
///
/// The frontier is re-read only when it may have changed: the store published a
/// checkpoint change (marked seen before each read, so a change landing during
/// the read is read next), the resume fold's exclusions changed, the
/// replication client was replaced (a new one starts without applied feedback),
/// at start and on resume, and after the fallback. Between reads the cached
/// frontier stands. It only ever lags durable state, which holds WAL longer and
/// never reports more than every required sink acknowledged.
struct WalFeedback {
    frontier: Option<Lsn>,
    unavailable_since: Option<Instant>,
    /// Edge latch so a persistent storage failure warns once, not every read.
    warned_unavailable: bool,
    changes: checkpoints::CheckpointChanges,
    /// The next poll reads regardless of published changes.
    stale: bool,
    /// The latest the next read happens: the fallback, or the retry after a
    /// transient failure.
    next_read: Instant,
    exclusions_version: u64,
    repl_epoch: u64,
    pipeline: String,
    source_id: String,
    /// Persistence time of the oldest observed checkpoint change not yet
    /// reflected in a raised frontier (the `refresh` stage).
    refresh_since: Option<tokio::time::Instant>,
    /// The last poll raised the frontier: the caller applies it and reports
    /// the `refresh` stage.
    refreshed: bool,
    delay: feedback_delay::FeedbackDelayMetrics,
}

impl WalFeedback {
    fn new(
        store: &dyn CheckpointStore,
        pipeline: &str,
        source_id: &str,
    ) -> Self {
        Self {
            frontier: None,
            unavailable_since: None,
            warned_unavailable: false,
            changes: checkpoints::CheckpointChanges::new(store),
            stale: true,
            next_read: Instant::now(),
            exclusions_version: 0,
            repl_epoch: 0,
            pipeline: pipeline.to_string(),
            source_id: source_id.to_string(),
            refresh_since: None,
            refreshed: false,
            delay: feedback_delay::FeedbackDelayMetrics::new(
                pipeline, source_id,
            ),
        }
    }

    /// A published checkpoint change was observed: start the `refresh` stage
    /// at its persistence time, unless an older one is still unreflected.
    fn note_change(&mut self) {
        if self.refresh_since.is_none() {
            self.refresh_since = self.changes.changed_at();
        }
    }

    /// After the caller raised the client's applied position from the last
    /// poll: how long the `refresh` stage took, if one was measured.
    fn take_refresh(&mut self) -> Option<std::time::Duration> {
        if !std::mem::take(&mut self.refreshed) {
            return None;
        }
        self.refresh_since.take().map(|since| since.elapsed())
    }

    /// Read on the next poll whatever was published (a resume after a pause).
    fn invalidate(&mut self) {
        self.stale = true;
    }

    /// Note the resume fold's exclusion version and the replication client's
    /// epoch: a change of either forces the next poll to read.
    fn observe(&mut self, exclusions_version: u64, repl_epoch: u64) {
        if exclusions_version != self.exclusions_version
            || repl_epoch != self.repl_epoch
        {
            self.exclusions_version = exclusions_version;
            self.repl_epoch = repl_epoch;
            self.stale = true;
        }
    }

    fn due(&self, now: Instant) -> bool {
        self.stale || now >= self.next_read || self.changes.has_changed()
    }

    /// Resolves once a poll must read. Cancellation-safe. Waiting consumes the
    /// published change, so a wake marks the frontier stale for the next poll.
    async fn wait_due(&mut self) {
        if self.stale {
            return;
        }
        let deadline = tokio::time::Instant::from_std(self.next_read);
        tokio::select! {
            _ = self.changes.changed() => self.note_change(),
            _ = tokio::time::sleep_until(deadline) => {}
        }
        self.stale = true;
    }

    /// When due, read and classify the durable frontier; returns the frontier
    /// to report (the newly read one, or the prior one held), or `None` when
    /// not due or nothing is durable yet.
    ///
    /// Fails closed on a malformed/incomparable durable checkpoint, or once the
    /// store has been transiently unavailable for longer than
    /// [`FEEDBACK_STORE_UNAVAILABLE_STOP`], so the source never keeps consuming
    /// indefinitely against unavailable recovery authority.
    async fn poll(
        &mut self,
        chkpt: &Arc<dyn CheckpointStore>,
        now: Instant,
    ) -> SourceResult<Option<Lsn>> {
        if !self.due(now) {
            return Ok(None);
        }
        if self.changes.has_changed() {
            self.note_change();
        }
        self.changes.mark_seen();
        self.stale = false;
        self.next_read = now + self.changes.fallback();
        metrics::counter!(
            "deltaforge_wal_feedback_reads_total",
            "pipeline" => self.pipeline.clone(),
            "source" => self.source_id.clone(),
        )
        .increment(1);
        match classify_durable_frontier(chkpt, &self.source_id, self.frontier)
            .await
        {
            FeedbackOutcome::Frontier(lsn) => {
                self.frontier = Some(lsn);
                self.refreshed = true;
                self.store_available();
            }
            // The observed change did not raise the frontier (another sink
            // still holds it back): nothing to report for it.
            FeedbackOutcome::Hold => {
                self.refresh_since = None;
                self.store_available();
            }
            FeedbackOutcome::Transient(detail) => {
                let since = *self.unavailable_since.get_or_insert(now);
                if !self.warned_unavailable {
                    warn!(source_id = %self.source_id, error = %detail,
                        "durable checkpoint store unavailable; holding WAL feedback");
                    self.warned_unavailable = true;
                    self.unavailable_gauge(1.0);
                }
                if now.duration_since(since) >= FEEDBACK_STORE_UNAVAILABLE_STOP
                {
                    return Err(SourceError::Other(anyhow::anyhow!(
                        "durable checkpoint store unavailable for {}s for source '{}'; \
                         stopping fail-closed to avoid unbounded WAL retention ({detail})",
                        FEEDBACK_STORE_UNAVAILABLE_STOP.as_secs(),
                        self.source_id
                    )));
                }
                // Hold the prior frontier and retry soon, never guessing ahead.
                self.next_read = now + FEEDBACK_RETRY_AFTER_FAILURE;
            }
            FeedbackOutcome::FailClosed(detail) => {
                return Err(SourceError::Other(anyhow::anyhow!(detail)));
            }
        }
        Ok(self.frontier)
    }

    fn store_available(&mut self) {
        self.unavailable_since = None;
        if self.warned_unavailable {
            self.warned_unavailable = false;
            self.unavailable_gauge(0.0);
        }
    }

    fn unavailable_gauge(&self, v: f64) {
        metrics::gauge!(
            "deltaforge_wal_feedback_store_unavailable",
            "pipeline" => self.pipeline.clone(),
            "source" => self.source_id.clone(),
        )
        .set(v);
    }
}

/// Classification of a durable-frontier read for WAL feedback.
#[derive(Debug, PartialEq, Eq)]
enum FeedbackOutcome {
    /// A usable durable frontier (strictly newer than the prior).
    Frontier(Lsn),
    /// Nothing durable yet (`Ok(None)`), or a valid checkpoint at/behind the prior
    /// frontier: hold the prior frontier, no error.
    Hold,
    /// The checkpoint store was transiently unavailable (I/O / backend): hold, but count
    /// toward a bounded stop threshold.
    Transient(String),
    /// The durable checkpoint is malformed or incomparable, or the store cannot serve it:
    /// terminal, fail closed.
    FailClosed(String),
}

/// Read and classify the durable delivery frontier from the checkpoint store. Never
/// collapses distinct failure modes into "hold": `Ok(None)` and a valid older checkpoint
/// hold; a malformed/incomparable checkpoint fails closed; transient storage
/// unavailability is reported so the caller can bound it.
async fn classify_durable_frontier(
    chkpt: &Arc<dyn CheckpointStore>,
    source_id: &str,
    prev: Option<Lsn>,
) -> FeedbackOutcome {
    let bytes = match chkpt.get_raw(source_id).await {
        Ok(Some(bytes)) => bytes,
        Ok(None) => return FeedbackOutcome::Hold, // nothing durable yet
        Err(e) => return classify_store_error(&e),
    };
    // A snapshot still being delivered (its sinks hold snapshot or start
    // positions): nothing durable to release yet.
    if matches!(
        classify_pg_checkpoint(&bytes),
        Ok(PgResumePosition::Snapshot { .. } | PgResumePosition::Started)
    ) {
        return FeedbackOutcome::Hold;
    }
    match serde_json::from_slice::<PostgresCheckpoint>(&bytes)
        .ok()
        .and_then(|cp| Lsn::parse(&cp.lsn).ok())
    {
        // Monotonic: a valid checkpoint at/behind the frontier holds; newer advances.
        Some(lsn) => match prev {
            Some(p) if lsn <= p => FeedbackOutcome::Hold,
            _ => FeedbackOutcome::Frontier(lsn),
        },
        None => FeedbackOutcome::FailClosed(format!(
            "durable checkpoint for source '{source_id}' is malformed (unparseable); \
             refusing to advance WAL feedback"
        )),
    }
}

/// Map a checkpoint-store error onto a feedback outcome. Malformed/incomparable/
/// unserviceable errors are terminal; I/O and backend errors are transient.
fn classify_store_error(e: &checkpoints::CheckpointError) -> FeedbackOutcome {
    use checkpoints::CheckpointError as E;
    match e {
        // Malformed, incomparable (proxy fold), or a store that cannot serve the
        // checkpoint: terminal.
        E::Data(_)
        | E::Serde(_)
        | E::NotSupported(_)
        | E::UnsupportedAtomicOperation(_) => FeedbackOutcome::FailClosed(
            format!("durable checkpoint is unusable: {e}"),
        ),
        // Storage unavailability: transient, bounded by the caller.
        E::Io(_) | E::Database(_) | E::Other(_) => {
            FeedbackOutcome::Transient(e.to_string())
        }
    }
}

/// Advance the WAL feedback sent to PostgreSQL to the durable delivery frontier - the
/// minimum per-sink checkpoint every required sink has acknowledged - never the
/// read/enqueued position. The store only ever holds committed, acknowledged checkpoints
/// at transaction boundaries, so the reported LSN can never be inside an open transaction
/// or ahead of an unacknowledged/backpressured batch. Reads the store only when
/// [`WalFeedback`] says the frontier may have changed.
async fn advance_wal_feedback(
    ctx: &RunCtx,
    chkpt: &Arc<dyn CheckpointStore>,
    state: &mut WalFeedback,
    exclusions_version: u64,
) -> SourceResult<()> {
    state.observe(
        exclusions_version,
        ctx.repl_epoch.load(std::sync::atomic::Ordering::SeqCst),
    );
    if let Some(lsn) = state.poll(chkpt, Instant::now()).await? {
        ctx.repl_client.lock().await.update_applied_lsn(lsn);
        if let Some(refresh) = state.take_refresh() {
            state.delay.observe(feedback_delay::REFRESH, refresh);
        }
    }
    Ok(())
}

/// Order two PostgreSQL checkpoints by LSN, failing closed.
///
/// `PostgresCheckpoint` is `{ lsn: "X/Y" (hex), tx_id: Option<u32> }`. A
/// checkpoint that does not parse, or whose LSN is not a valid `hi/lo` hex pair,
/// is [`CheckpointOrder::Incomparable`] rather than silently treated as an
/// orderable position - the per-sink fold turns that into a hard error instead
/// of resuming ahead of a sink.
///
/// Cross-lineage comparison (two LSNs from different PostgreSQL systems) is a
/// known gap: v1 checkpoints carry no lineage token, so same-lineage is assumed
/// here. See `docs/specs/postgres-checkpoint-comparison-lineage-design.md`.
///
/// Continuity: timeline numbers prove no ancestry (timelines 2 and 3 can both
/// fork from 1), so checkpoints order only within one proven continuity
/// chain. Same chain and transition: by LSN (a different timeline there is
/// corrupt, incomparable). Same chain, different transitions: by the proven
/// transition (a later transition at a lower LSN is corrupt, incomparable).
/// Different chains, or a partial stamp: incomparable. A checkpoint written
/// before continuity was recorded (no stamp) orders by LSN with another such
/// checkpoint and with the first link (transition 0) of a chain, which was
/// adopted from them on a single history or started fresh; never with a
/// later transition.
///
/// An incomplete-snapshot position (or a pre-format snapshot checkpoint, the
/// anchor LSN as text) equals only the same position of the same generation
/// and anchor, and orders before any stream position at or after its anchor
/// (the completing boundary's, or CDC after it). Against any other position -
/// another generation or anchor, or a stream position before the anchor - it
/// is incomparable.
pub fn compare_pg_checkpoints(a: &[u8], b: &[u8]) -> CheckpointOrder {
    crate::snapshot_position::order(&PgOrder, a, b)
}

/// Whether stored bytes are a PostgreSQL snapshot position (incomplete, a
/// bare legacy anchor, a generation start, or a running online
/// generation's progress), not a completed stream position.
pub fn pg_checkpoint_is_snapshot(raw: &[u8]) -> bool {
    matches!(
        classify_pg_checkpoint(raw),
        Ok(PgResumePosition::Snapshot { .. }
            | PgResumePosition::Started
            | PgResumePosition::Progress(_))
    )
}

/// PostgreSQL's part of the snapshot position order.
#[derive(Clone, Copy)]
pub(crate) struct PgOrder;

impl crate::snapshot_position::EngineOrder for PgOrder {
    type Anchor = PgAnchor;

    fn stream_order(&self, a: &[u8], b: &[u8]) -> CheckpointOrder {
        compare_pg_stream_checkpoints(a, b)
    }

    /// The anchor as a stream position (its LSN and continuity stamp)
    /// against a stream position, by the stream order: an anchor and a
    /// position of different continuity are incomparable.
    fn anchor_vs_stream(
        &self,
        anchor: &PgAnchor,
        stream: &[u8],
    ) -> CheckpointOrder {
        compare_pg_stream_checkpoints(&anchor.as_checkpoint(), stream)
    }

    fn completion_mark(&self, stream: &[u8]) -> Option<(Option<String>, u64)> {
        let cp = serde_json::from_slice::<PostgresCheckpoint>(stream).ok()?;
        cp.snapshot_completed.map(|g| (cp.snapshot_chain, g))
    }

    fn unmarked_completion_at_anchor(&self) -> bool {
        true
    }

    fn anchor_stream(&self, anchor: &PgAnchor) -> Vec<u8> {
        anchor.as_checkpoint()
    }

    fn stream_engine_anchor(
        &self,
        stream: &[u8],
    ) -> Option<crate::snapshot_queue::EngineAnchor> {
        let cp = serde_json::from_slice::<PostgresCheckpoint>(stream).ok()?;
        Lsn::parse(&cp.lsn).ok()?;
        Some(crate::snapshot_queue::EngineAnchor::Postgres {
            lsn: cp.lsn,
            timeline: cp.timeline,
            chain: cp.chain,
            transition: cp.transition,
        })
    }

    fn bare_legacy(&self, raw: &[u8]) -> Option<PgAnchor> {
        match classify_pg_checkpoint(raw) {
            Ok(PgResumePosition::Snapshot { anchor, .. })
                if !raw.starts_with(b"{") =>
            {
                Some(PgAnchor::new(anchor, None))
            }
            _ => None,
        }
    }
}

/// [`compare_pg_checkpoints`] of two stream positions.
fn compare_pg_stream_checkpoints(a: &[u8], b: &[u8]) -> CheckpointOrder {
    #[derive(serde::Deserialize)]
    struct Cp {
        lsn: String,
        #[serde(default)]
        timeline: Option<u32>,
        #[serde(default)]
        chain: Option<String>,
        #[serde(default)]
        transition: Option<u64>,
        #[serde(default)]
        snapshot_job: Option<PgJobMark>,
    }

    /// Whether two checkpoints share a proven continuity (see above).
    fn continuity_comparable(a: &Cp, la: u64, b: &Cp, lb: u64) -> bool {
        // `Some(None)`: no stamp (legacy); `None`: a partial stamp.
        let stamp = |c: &Cp| match (&c.chain, c.transition, c.timeline) {
            (Some(chain), Some(tr), Some(tl)) => {
                Some(Some((chain.clone(), tr, tl)))
            }
            (None, None, None) => Some(None),
            _ => None,
        };
        match (stamp(a), stamp(b)) {
            (Some(None), Some(None)) => true,
            (Some(None), Some(Some((_, 0, _))))
            | (Some(Some((_, 0, _))), Some(None)) => true,
            (Some(Some((ca, ta, tla))), Some(Some((cb, tb, tlb)))) => {
                ca == cb
                    && match ta.cmp(&tb) {
                        std::cmp::Ordering::Equal => tla == tlb,
                        std::cmp::Ordering::Less => la <= lb,
                        std::cmp::Ordering::Greater => la >= lb,
                    }
            }
            _ => false,
        }
    }

    fn parse_lsn(s: &str) -> Option<u64> {
        let (hi, lo) = s.split_once('/')?;
        // Each half is a 32-bit word. Parse as u32 so an out-of-range or
        // over-long hex component (e.g. "100000000") is rejected rather than
        // silently truncated or aliased into the combined u64.
        let hi = u32::from_str_radix(hi, 16).ok()?;
        let lo = u32::from_str_radix(lo, 16).ok()?;
        Some(((hi as u64) << 32) | (lo as u64))
    }

    let a: Cp = match serde_json::from_slice(a) {
        Ok(v) => v,
        Err(e) => {
            tracing::warn!(error = %e, "incomparable checkpoint a: parse failed");
            return CheckpointOrder::Incomparable;
        }
    };
    let b: Cp = match serde_json::from_slice(b) {
        Ok(v) => v,
        Err(e) => {
            tracing::warn!(error = %e, "incomparable checkpoint b: parse failed");
            return CheckpointOrder::Incomparable;
        }
    };
    let (Some(la), Some(lb)) = (parse_lsn(&a.lsn), parse_lsn(&b.lsn)) else {
        tracing::warn!(
            lsn_a = %a.lsn,
            lsn_b = %b.lsn,
            "incomparable checkpoint: malformed LSN"
        );
        return CheckpointOrder::Incomparable;
    };
    if !continuity_comparable(&a, la, &b, lb) {
        tracing::warn!(
            lsn_a = %a.lsn, chain_a = ?a.chain, transition_a = ?a.transition,
            timeline_a = ?a.timeline, lsn_b = %b.lsn, chain_b = ?b.chain,
            transition_b = ?b.transition, timeline_b = ?b.timeline,
            "incomparable checkpoints: no common proven continuity"
        );
        return CheckpointOrder::Incomparable;
    }
    // Same chain, different proven transitions: the transition orders them.
    if let (Some(ta), Some(tb)) = (a.transition, b.transition)
        && ta != tb
    {
        return if ta < tb {
            CheckpointOrder::Before
        } else {
            CheckpointOrder::After
        };
    }
    // At one stream position, a table job's marks order the positions.
    let ka = (la, PgJobMark::key(a.snapshot_job.as_ref()));
    let kb = (lb, PgJobMark::key(b.snapshot_job.as_ref()));
    match ka.cmp(&kb) {
        std::cmp::Ordering::Less => CheckpointOrder::Before,
        std::cmp::Ordering::Equal => CheckpointOrder::Equal,
        std::cmp::Ordering::Greater => CheckpointOrder::After,
    }
}

#[async_trait]
impl Source for PostgresSource {
    async fn run_queue(
        &self,
        tx: deltaforge_core::SourceTx,
        chkpt_store: Arc<dyn CheckpointStore>,
    ) -> SourceHandle {
        let cancel = CancellationToken::new();
        let paused = Arc::new(AtomicBool::new(false));
        let pause_notify = Arc::new(Notify::new());

        let this = self.clone();
        let cancel_for_task = cancel.clone();
        let paused_for_task = paused.clone();
        let pause_notify_for_task = pause_notify.clone();
        let ready = deltaforge_core::SourceReady::new();
        let ready_for_task = ready.clone();
        let boundary = deltaforge_core::CaptureBoundary::new();
        let boundary_for_task = boundary.clone();

        let join = tokio::spawn(async move {
            let res = this
                .run_inner(
                    tx,
                    chkpt_store,
                    cancel_for_task,
                    paused_for_task,
                    pause_notify_for_task,
                    ready_for_task,
                    boundary_for_task,
                )
                .await;
            if let Err(e) = &res {
                error!(error = ?e, "postgres source ended with error");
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
        compare_pg_checkpoints(a, b)
    }

    fn checkpoint_generation_start(
        &self,
        prev: Option<&[u8]>,
        start: &deltaforge_core::GenerationStart,
    ) -> deltaforge_core::CheckpointStart {
        crate::snapshot_position::checkpoint_start(&PgOrder, prev, None, start)
    }

    fn checkpoint_is_snapshot(&self, raw: &[u8]) -> bool {
        pg_checkpoint_is_snapshot(raw)
    }

    fn set_complete_rows_required(&self, required: bool) {
        self.snapshot_cohort
            .lock()
            .expect("not poisoned")
            .complete_rows_required = required;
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

    async fn check_durable_snapshot_startup(
        &self,
        checkpoint_store: &dyn CheckpointStore,
    ) -> Result<(), SourceError> {
        let progress: postgres_snapshot::SnapshotProgress = checkpoint_store
            .get_raw(&postgres_snapshot::progress_key(&self.id))
            .await
            .ok()
            .flatten()
            .and_then(|b| serde_json::from_slice(&b).ok())
            .unwrap_or_default();
        if !progress.finished
            && !progress.done_tables.is_empty()
            && self.legacy_progress_is_ambiguous(&progress).await?
        {
            return Err(SourceError::Other(anyhow::anyhow!(
                "durable_v2: interrupted legacy snapshot progress for source \
                 {} cannot be adopted (some tables done, some pending); finish \
                 it under legacy mode or start a new snapshot generation",
                self.id
            )));
        }
        Ok(())
    }
}

// ============================================================================
// Failover detection + reconciliation
// ============================================================================

/// Number of bounded attempts to obtain a verified server identity before
/// failing closed.
const IDENTITY_FETCH_ATTEMPTS: u32 = 5;

/// Verified PostgreSQL lineage: the schema-registry descriptor and the failover
/// identity, derived from the same live read.
#[derive(Debug, Clone)]
pub(crate) struct VerifiedPgLineage {
    pub descriptor: LineageDescriptor,
    pub identity: PostgresServerIdentity,
}

/// Fetch and verify the PostgreSQL lineage (cluster `system_identifier` +
/// current database OID), failing closed.
///
/// Retries a bounded number of times on transient fetch errors, then returns an
/// error rather than proceeding on an unverified lineage. A `None` result
/// (`pg_control_system()` restricted/unsupported) or a zero identifier is
/// unverifiable: we refuse to stream rather than freeze a bogus lineage into
/// event IDs, the failover check, or schema-registry keys. This is the single
/// authority for provisional event IDs, identity comparison, and the registry
/// scope.
async fn fetch_pg_lineage_verified(
    dsn: &str,
) -> SourceResult<VerifiedPgLineage> {
    let mut attempt = 0u32;
    loop {
        match postgres_health::fetch_registry_lineage(dsn).await {
            Ok(Some((sysid, dboid))) => {
                if sysid == 0 || dboid == 0 {
                    return Err(SourceError::Other(anyhow::anyhow!(
                        "server lineage has a zero system_identifier or \
                         database oid; cannot verify cluster lineage - \
                         refusing to stream"
                    )));
                }
                let descriptor =
                    LineageDescriptor::postgres(sysid as u64, dboid as u64)
                        .map_err(SourceError::Other)?;
                return Ok(VerifiedPgLineage {
                    descriptor,
                    identity: PostgresServerIdentity {
                        system_identifier: sysid,
                    },
                });
            }
            Ok(None) => {
                return Err(SourceError::Other(anyhow::anyhow!(
                    "server identity unavailable (pg_control_system() \
                     restricted or unsupported); cannot verify cluster \
                     lineage - refusing to stream"
                )));
            }
            Err(e) => {
                // A TLS failure meets the same answer on every attempt.
                if is_tls_in(&e) {
                    return Err(connect_error_in("fetch server identity", e));
                }
                attempt += 1;
                if attempt >= IDENTITY_FETCH_ATTEMPTS {
                    return Err(SourceError::Other(anyhow::anyhow!(
                        "failed to fetch server identity after {attempt} \
                         attempts: {e:#}; refusing to stream on unverified \
                         identity"
                    )));
                }
                warn!(
                    attempt, error = %format!("{e:#}"),
                    "postgres identity fetch failed; retrying before failing closed"
                );
                tokio::time::sleep(Duration::from_millis(
                    200 * 2u64.pow(attempt.min(5)),
                ))
                .await;
            }
        }
    }
}

/// Verify the live PostgreSQL lineage and establish it as the registry scope of
/// `(tenant, source_id)`: durably recorded (fail closed), then published into
/// `shared`. This is the startup step every PostgreSQL source runs before any
/// schema-registry access.
pub async fn establish_registry_scope(
    dsn: &str,
    backend: &ArcStorageBackend,
    shared: &SharedRegistryScope,
    tenant: &str,
    source_id: &str,
) -> SourceResult<ScopeChange> {
    let lineage = fetch_pg_lineage_verified(dsn).await?;
    refuse_server_change(backend, tenant, source_id, &lineage).await?;
    Ok(
        establish_scope(backend, shared, tenant, source_id, lineage.descriptor)
            .await?,
    )
}

/// Cross-cluster refusal: a PostgreSQL source never continues on another
/// cluster. Its checkpoint LSN and slot position belong to one cluster's WAL
/// history: a server with another `system_identifier`, or the same cluster
/// with a replaced database, cannot inherit them, however comparable its LSNs
/// look. This does NOT detect a promoted physical standby (it keeps the
/// `system_identifier`): continuity across a promotion or timeline change is
/// not proven here (design spec 7.24). Checked against both
/// durable authorities (the source lineage record and the failover identity)
/// before anything is persisted, snapshotted or streamed, and again before
/// every replication stream opens. Recovery is a new source id, which starts
/// with a snapshot.
async fn refuse_server_change(
    backend: &ArcStorageBackend,
    tenant: &str,
    source_id: &str,
    live: &VerifiedPgLineage,
) -> SourceResult<()> {
    if let Some(record) =
        storage::adapters::source_lineage::load(backend, tenant, source_id)
            .await
            .map_err(SourceError::Other)?
        && lineage_transition(&record.current.descriptor, &live.descriptor)
            != LineageTransition::Same
    {
        return Err(server_changed(
            source_id,
            &record.current.descriptor,
            &live.descriptor,
        ));
    }
    match IdentityStore::new(Arc::clone(backend))
        .compare(source_id, &ServerIdentity::from(live.identity.clone()))
        .await
        .map_err(SourceError::Other)?
    {
        IdentityComparison::Changed { previous, current } => {
            Err(server_changed(source_id, &previous, &current))
        }
        _ => Ok(()),
    }
}

/// How long a plausibly transient failure to verify the resume position is
/// retried before the source stops.
const REACHABILITY_RETRY_WINDOW: Duration = Duration::from_secs(120);

/// Verify the slot still holds the checkpoint position before replication
/// opens. A confirmed loss or an error answer from the server stops at once;
/// an unknown answer is retried with backoff while it is plausibly transient.
/// While it retries, the condition is an open auto-retry
/// `pg_continuity_unproven` incident (recorded in `incidents`); when the
/// window ends the source stops on the same incident, which then needs an
/// operator. Every stop is operator action; cancellation stops without one.
/// Nothing is streamed.
async fn verify_resume_position(
    dsn: &str,
    source_id: &str,
    slot: &str,
    checkpoint: &str,
    cancel: &CancellationToken,
    window: Duration,
    incidents: &IncidentStore,
) -> SourceResult<()> {
    let deadline = Instant::now() + window;
    let mut delay = Duration::from_secs(1);
    let mut retrying = None;
    loop {
        let outcome = check_position_reachability(dsn, slot)
            .await
            .unwrap_or_else(|e| PositionReachability::Unknown {
                transient: false,
                reason: format!("{e:#}"),
            });
        match outcome {
            PositionReachability::Reachable => return Ok(()),
            PositionReachability::Lost { class, reason } => {
                error!(
                    source_id, slot, %reason,
                    "resume position unreachable through the slot; halting"
                );
                return Err(continuity_unproven(
                    source_id,
                    slot,
                    checkpoint,
                    class.as_str(),
                    SourceError::Checkpoint {
                        details: format!(
                            "replication slot '{slot}' cannot resume from \
                             {checkpoint}: {reason}. Re-snapshot required."
                        )
                        .into(),
                    },
                ));
            }
            PositionReachability::Unknown { transient, reason } => {
                if transient && Instant::now() + delay < deadline {
                    if retrying.is_none() {
                        retrying = crate::incident_drafts::record_retrying(
                            incidents,
                            &continuity_unproven_draft(
                                source_id,
                                slot,
                                checkpoint,
                                "unknown_unreachable",
                                Retryability::AutoRetry,
                                CauseCode::SourceConnect,
                            ),
                        )
                        .await;
                    }
                    warn!(
                        source_id, slot, %reason,
                        retry_in_secs = delay.as_secs(),
                        "cannot verify the resume position yet; retrying \
                         (replication stays closed)"
                    );
                    tokio::select! {
                        _ = tokio::time::sleep(delay) => {}
                        _ = cancel.cancelled() => {
                            crate::incident_drafts::cancel_retrying(
                                incidents,
                                retrying,
                            )
                            .await;
                            return Err(SourceError::Cancelled);
                        }
                    }
                    delay = (delay * 2).min(Duration::from_secs(15));
                    continue;
                }
                error!(
                    source_id, slot, %reason, transient,
                    "cannot verify the resume position; halting before \
                     replication opens"
                );
                let class = if transient {
                    "unknown_unreachable"
                } else {
                    "unknown_query_failed"
                };
                let details = format!(
                    "cannot verify that replication slot '{slot}' holds the \
                     resume position {checkpoint}: {reason}"
                );
                let cause = if transient {
                    SourceError::Connect {
                        details: details.into(),
                    }
                } else {
                    SourceError::Checkpoint {
                        details: details.into(),
                    }
                };
                return Err(continuity_unproven(
                    source_id, slot, checkpoint, class, cause,
                ));
            }
        }
    }
}

/// The `pg_continuity_unproven` incident around `cause`: the source stops,
/// so it needs an operator.
fn continuity_unproven(
    source_id: &str,
    slot: &str,
    checkpoint: &str,
    class: &str,
    cause: SourceError,
) -> SourceError {
    let draft = continuity_unproven_draft(
        source_id,
        slot,
        checkpoint,
        class,
        Retryability::OperatorAction,
        cause.cause_code(),
    );
    SourceError::incident(draft, cause)
}

/// The `pg_continuity_unproven` incident for a slot that is not at or before
/// the durable checkpoint (`slot_beyond_checkpoint`), is missing, or reports
/// no position: streaming would skip changes or rest on an unknown position.
/// The slot's positions are evidence.
pub(super) fn slot_bound_incident(
    source_id: &str,
    slot: &str,
    checkpoint: &str,
    class: &str,
    restart: Option<String>,
    confirmed: Option<String>,
) -> SourceError {
    let details = match class {
        "slot_beyond_checkpoint" => format!(
            "replication slot '{slot}' is beyond the durable checkpoint \
             {checkpoint} (restart {}, confirmed {}): resuming would skip the \
             changes in between. Re-snapshot required.",
            restart.as_deref().unwrap_or("none"),
            confirmed.as_deref().unwrap_or("none")
        ),
        "slot_missing" => format!(
            "replication slot '{slot}' does not exist; it cannot resume from \
             {checkpoint}. Re-snapshot required."
        ),
        _ => format!(
            "replication slot '{slot}' reports no restart/confirmed position; \
             resuming from {checkpoint} cannot be proven"
        ),
    };
    let cause = SourceError::Checkpoint {
        details: details.into(),
    };
    let draft = continuity_unproven_draft(
        source_id,
        slot,
        checkpoint,
        class,
        Retryability::OperatorAction,
        cause.cause_code(),
    )
    .with_evidence(|e| {
        if let Some(r) = &restart {
            e.text(K::SlotRestartPosition, r);
        }
        if let Some(c) = &confirmed {
            e.text(K::SlotConfirmedPosition, c);
        }
    });
    SourceError::incident(draft, cause)
}

/// The `pg_continuity_unproven` incident of a continuity proof that failed
/// on the replication session (see `postgres_continuity`): the source stops
/// before START_REPLICATION. Timelines, the switch point, slot bounds, the WAL
/// flush and read positions are evidence.
pub(super) fn continuity_refusal(
    source_id: &str,
    slot: &str,
    checkpoint: Option<Lsn>,
    class: &str,
    ev: &postgres_continuity::RefusalEvidence,
) -> SourceError {
    let checkpoint = checkpoint.map_or("none".to_string(), |f| f.to_string());
    let shown = |v: Option<String>| v.unwrap_or_else(|| "unknown".into());
    let recorded = shown(ev.recorded_timeline.map(|t| t.to_string()));
    let live = shown(ev.live_timeline.map(|t| t.to_string()));
    let details = match class {
        "timeline_unrecorded" => format!(
            "no timeline is recorded for checkpoint {checkpoint}, and the \
             server (timeline {live}) has switched timeline: continuity of the \
             checkpoint cannot be proven. Adopt the current timeline \
             explicitly after verifying it, or re-snapshot."
        ),
        "timeline_not_descended" => format!(
            "the server's timeline {live} does not descend from timeline \
             {recorded}, on which checkpoint {checkpoint} was written: it is \
             another history. Re-snapshot required."
        ),
        "switch_before_checkpoint" | "switch_before_read_position" => format!(
            "timeline {recorded} ended at {} on this server, before the \
             position the source continues from (checkpoint {checkpoint}, \
             read position {}): changes after the switch point are not part \
             of this server's history. Re-snapshot required.",
            shown(ev.switch_point.map(|l| l.to_string())),
            shown(ev.start.map(|l| l.to_string())),
        ),
        "slot_not_synced" => format!(
            "the server switched from timeline {recorded} to {live}, but slot \
             '{slot}' is not a synchronized failover slot: its position \
             cannot be trusted to continue checkpoint {checkpoint}. \
             Re-snapshot required."
        ),
        "failover_unsupported_version" => format!(
            "the server switched from timeline {recorded} to {live}; \
             continuation across a timeline switch needs PostgreSQL 17 \
             failover slots. Re-snapshot required."
        ),
        "checkpoint_chain_mismatch" => format!(
            "checkpoint {checkpoint} carries a continuity stamp (chain {}, \
             transition {}) that the recorded continuity (chain {}, \
             transition {}) does not contain: it cannot be continued. \
             Inspect the source's state; re-snapshot required.",
            shown(ev.checkpoint_chain.clone()),
            shown(ev.checkpoint_transition.map(|t| t.to_string())),
            shown(ev.recorded_chain.clone()),
            shown(ev.recorded_transition.map(|t| t.to_string())),
        ),
        "server_in_recovery" => format!(
            "the server is a standby in recovery (timeline {live}): it can \
             switch timeline while a stream is open, so continuity of \
             checkpoint {checkpoint} cannot be proven on it. Point the source \
             at the primary."
        ),
        "wal_behind_checkpoint" => format!(
            "the server's WAL ends at {}, before checkpoint {checkpoint}: it \
             does not contain the source's history. Re-snapshot required.",
            shown(ev.flush.map(|l| l.to_string())),
        ),
        other => format!(
            "replication slot '{slot}' cannot continue checkpoint \
             {checkpoint} ({other})"
        ),
    };
    error!(
        source_id, slot, checkpoint = %checkpoint, class,
        recorded_timeline = %recorded, live_timeline = %live,
        "continuity of the resume position is not proven; refusing to stream"
    );
    let cause = SourceError::Checkpoint {
        details: details.into(),
    };
    let draft = continuity_unproven_draft(
        source_id,
        slot,
        &checkpoint,
        class,
        Retryability::OperatorAction,
        cause.cause_code(),
    )
    .with_evidence(|e| {
        let mut put = |k, v: Option<String>| {
            if let Some(v) = v {
                e.text(k, &v);
            }
        };
        put(
            K::RecordedTimeline,
            ev.recorded_timeline.map(|t| t.to_string()),
        );
        put(K::LiveTimeline, ev.live_timeline.map(|t| t.to_string()));
        put(
            K::TimelineSwitchPosition,
            ev.switch_point.map(|l| l.to_string()),
        );
        put(K::SlotRestartPosition, ev.restart.map(|l| l.to_string()));
        put(
            K::SlotConfirmedPosition,
            ev.confirmed.map(|l| l.to_string()),
        );
        put(K::WalFlushPosition, ev.flush.map(|l| l.to_string()));
        put(K::ReadPosition, ev.start.map(|l| l.to_string()));
        put(K::CheckpointChain, ev.checkpoint_chain.clone());
        put(
            K::CheckpointTransition,
            ev.checkpoint_transition.map(|t| t.to_string()),
        );
        put(K::RecordedChain, ev.recorded_chain.clone());
        put(
            K::RecordedTransition,
            ev.recorded_transition.map(|t| t.to_string()),
        );
    });
    SourceError::incident(draft, cause)
}

/// The running-degraded `pg_failover_slot_unavailable` incident: the slot of
/// a PostgreSQL 17+ server is not a failover slot. Resolved when a later
/// stream proves the slot is one.
pub(super) fn failover_slot_unavailable_draft(
    source_id: &str,
    slot: &str,
) -> IncidentDraft {
    IncidentDraft::new(
        ReasonCode::PgFailoverSlotUnavailable,
        Component::Source {
            id: source_id.to_string(),
        },
        Retryability::OperatorAction,
        SafetyState::RunningDegraded,
        CauseCode::SourceIncompatible,
    )
    .discriminate("slot", slot)
    .with_evidence(|e| {
        e.text(K::SourceId, source_id).text(K::Slot, slot);
    })
    .with_actions(&[ActionCode::EnableFailoverSlot])
}

/// The `pg_continuity_unproven` draft. Its identity is the slot, checkpoint
/// and class, never the retryability, so an automatic retry that exhausts
/// its window stays one incident.
pub(super) fn continuity_unproven_draft(
    source_id: &str,
    slot: &str,
    checkpoint: &str,
    class: &str,
    retryability: Retryability,
    cause_code: CauseCode,
) -> IncidentDraft {
    let lost = !class.starts_with("unknown_");
    let actions: &[ActionCode] = if class == "server_in_recovery" {
        // Route the source to the writable primary.
        &[ActionCode::VerifyEndpoint, ActionCode::InspectLogs]
    } else if class == "checkpoint_chain_mismatch" {
        // A recovery operation may later prove a route; for now inspect and
        // re-snapshot.
        &[ActionCode::InspectLogs, ActionCode::Resnapshot]
    } else if class == "timeline_unrecorded" {
        &[
            ActionCode::AdoptTimeline,
            ActionCode::Resnapshot,
            ActionCode::UseNewSourceId,
        ]
    } else if lost {
        &[ActionCode::Resnapshot, ActionCode::UseNewSourceId]
    } else {
        &[ActionCode::VerifyEndpoint, ActionCode::InspectLogs]
    };
    IncidentDraft::new(
        ReasonCode::PgContinuityUnproven,
        Component::Source {
            id: source_id.to_string(),
        },
        retryability,
        SafetyState::HaltedSafe,
        cause_code,
    )
    .discriminate("slot", slot)
    .discriminate("checkpoint", checkpoint)
    .discriminate("class", class)
    .with_evidence(|e| {
        e.text(K::SourceId, source_id)
            .text(K::Slot, slot)
            .text(K::CheckpointPosition, checkpoint)
            .text(K::ReasonClass, class);
    })
    .with_actions(actions)
}

/// The PostgreSQL identity a refusal compares: cluster `system_identifier`
/// and, when known, the database OID.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct PgEndpoint {
    system_identifier: Option<u64>,
    database_oid: Option<u64>,
}

pub(super) trait AsPgEndpoint: std::fmt::Debug {
    fn endpoint(&self) -> PgEndpoint;
}

impl AsPgEndpoint for PgEndpoint {
    fn endpoint(&self) -> PgEndpoint {
        *self
    }
}

impl AsPgEndpoint for LineageDescriptor {
    fn endpoint(&self) -> PgEndpoint {
        match self {
            LineageDescriptor::Postgres {
                system_identifier,
                database_oid,
            } => PgEndpoint {
                system_identifier: Some(*system_identifier),
                database_oid: Some(*database_oid),
            },
            _ => PgEndpoint::default(),
        }
    }
}

impl AsPgEndpoint for ServerIdentity {
    fn endpoint(&self) -> PgEndpoint {
        match self {
            ServerIdentity::Postgres(id) => PgEndpoint {
                system_identifier: Some(id.system_identifier as u64),
                database_oid: None,
            },
            _ => PgEndpoint::default(),
        }
    }
}

impl PgEndpoint {
    fn canonical(&self) -> String {
        let show =
            |v: Option<u64>| v.map_or("-".to_string(), |v| v.to_string());
        format!(
            "{}:{}",
            show(self.system_identifier),
            show(self.database_oid)
        )
    }
}

/// The `pg_different_cluster` incident: the source reached another cluster
/// (or a replaced database) and was refused before anything was recorded,
/// snapshotted or streamed.
fn different_cluster_draft(
    source_id: &str,
    expected: PgEndpoint,
    live: PgEndpoint,
) -> deltaforge_core::IncidentDraft {
    IncidentDraft::new(
        ReasonCode::PgDifferentCluster,
        Component::Source {
            id: source_id.to_string(),
        },
        Retryability::OperatorAction,
        SafetyState::HaltedSafe,
        CauseCode::SourceLineage,
    )
    .discriminate("expected", expected.canonical())
    .discriminate("live", live.canonical())
    .with_evidence(|e| {
        e.text(K::SourceId, source_id);
        if let Some(v) = expected.system_identifier {
            e.text(K::ExpectedSystemIdentifier, &v.to_string());
        }
        if let Some(v) = live.system_identifier {
            e.text(K::LiveSystemIdentifier, &v.to_string());
        }
        if let Some(v) = expected.database_oid {
            e.text(K::ExpectedDatabaseOid, &v.to_string());
        }
        if let Some(v) = live.database_oid {
            e.text(K::LiveDatabaseOid, &v.to_string());
        }
    })
    .with_actions(&[ActionCode::VerifyEndpoint, ActionCode::UseNewSourceId])
}

pub(super) fn server_changed(
    source_id: &str,
    expected: &impl AsPgEndpoint,
    live: &impl AsPgEndpoint,
) -> SourceError {
    error!(
        source_id, expected = ?expected, live = ?live,
        "connected to a different PostgreSQL server; refusing to resume"
    );
    SourceError::incident(
        different_cluster_draft(
            source_id,
            expected.endpoint(),
            live.endpoint(),
        ),
        SourceError::Lineage {
            details: format!(
                "source '{source_id}' is bound to PostgreSQL {expected:?} but \
                 is connected to {live:?}. Its checkpoint and replication \
                 slot position belong to the first server's WAL history and \
                 are never resumed on another cluster; nothing was streamed, \
                 snapshotted or recorded. To capture this server, configure a \
                 new source id (it starts with a snapshot)."
            )
            .into(),
        },
    )
}

/// Check a lineage just verified against the live server against the published
/// registry scope before any further registry access: any change (another
/// cluster, or a replaced database) fails closed. The scope is never moved to
/// another cluster mid-run.
fn sync_registry_lineage(
    ctx: &RunCtx,
    live: &LineageDescriptor,
) -> SourceResult<()> {
    let current = ctx.registry_scope.current()?;
    let expected = &current.lineage().descriptor;
    match lineage_transition(expected, live) {
        LineageTransition::Same => Ok(()),
        LineageTransition::ReplacedDatabase => {
            Err(RegistryError::LineageMismatch {
                source_id: ctx.source_id.clone(),
                expected: format!("{expected:?}"),
                live: format!("{live:?}"),
            }
            .into())
        }
        LineageTransition::OtherCluster => {
            Err(server_changed(&ctx.source_id, expected, live))
        }
    }
}

/// How a running PostgreSQL source's verified lineage moved.
#[derive(Debug, PartialEq, Eq)]
enum LineageTransition {
    Same,
    /// A different cluster: never resumed (`refuse_server_change`).
    OtherCluster,
    /// Same cluster, different database OID: the database was replaced under a
    /// running source. Not a failover; fail closed.
    ReplacedDatabase,
}

fn lineage_transition(
    expected: &LineageDescriptor,
    live: &LineageDescriptor,
) -> LineageTransition {
    if expected == live {
        return LineageTransition::Same;
    }
    match (expected, live) {
        (
            LineageDescriptor::Postgres {
                system_identifier: a,
                ..
            },
            LineageDescriptor::Postgres {
                system_identifier: b,
                ..
            },
        ) if a == b => LineageTransition::ReplacedDatabase,
        _ => LineageTransition::OtherCluster,
    }
}

#[cfg(test)]
mod lineage_transition_tests {
    use super::*;

    fn pg(sysid: u64, dboid: u64) -> LineageDescriptor {
        LineageDescriptor::postgres(sysid, dboid).unwrap()
    }

    #[test]
    fn unchanged_lineage_is_same() {
        assert_eq!(
            lineage_transition(&pg(1, 5), &pg(1, 5)),
            LineageTransition::Same
        );
    }

    #[test]
    fn different_cluster_is_another_cluster() {
        assert_eq!(
            lineage_transition(&pg(1, 5), &pg(2, 5)),
            LineageTransition::OtherCluster
        );
    }

    #[test]
    fn same_cluster_new_database_fails_closed() {
        assert_eq!(
            lineage_transition(&pg(1, 5), &pg(1, 6)),
            LineageTransition::ReplacedDatabase
        );
    }
}

/// Resolves the cluster identity **before** opening the replication stream,
/// against the durable authority:
///
/// - `FirstSeen`: persist the verified identity. A durable-write failure fails
///   closed here so no stream is ever opened on an unpersisted identity.
/// - `Same`: nothing to do.
/// - `Changed`: refused (`refuse_server_change`); the start position is never
///   moved to another cluster's slot.
///
/// The comparison and the persistence fail closed.
async fn verify_identity_before_connect(
    live: &ServerIdentity,
    id_store: &IdentityStore,
    source_id: &str,
) -> SourceResult<()> {
    match id_store
        .compare(source_id, live)
        .await
        .map_err(SourceError::Other)?
    {
        IdentityComparison::FirstSeen => {
            // Persist the verified identity BEFORE the stream opens. If the
            // durable write fails we stop startup with no replication opened,
            // rather than opening and only failing on the deferred write.
            id_store
                .store(source_id, live)
                .await
                .map_err(SourceError::Other)
        }
        IdentityComparison::Changed { previous, current } => {
            Err(server_changed(source_id, &previous, &current))
        }
        IdentityComparison::Same => Ok(()),
    }
}

/// Before a reconnect sends START_REPLICATION: wait, backing off and
/// cancellably, until the server answers with a verified lineage, then refuse
/// another cluster. An unreachable or unverifiable server is retried like any
/// connection failure, never streamed from. `false`: cancelled.
async fn verify_before_reconnect(ctx: &mut RunCtx) -> SourceResult<bool> {
    loop {
        match fetch_pg_lineage_verified(ctx.dsn.expose()).await {
            Ok(live) => {
                refuse_server_change(
                    &ctx.registry_backend,
                    &ctx.tenant,
                    &ctx.source_id,
                    &live,
                )
                .await?;
                sync_registry_lineage(ctx, &live.descriptor)?;
                return Ok(true);
            }
            Err(e) => {
                let delay = ctx.retry.next_backoff();
                warn!(
                    source_id = %ctx.source_id, error = %e,
                    delay_ms = delay.as_millis(),
                    "server not verifiable before reconnect; retrying"
                );
                tokio::select! {
                    _ = tokio::time::sleep(delay) => {}
                    _ = ctx.cancel.cancelled() => return Ok(false),
                }
            }
        }
    }
}

/// After a replication stream opens, before its first message is read: the
/// server it reached must still be the source's. An unverifiable identity
/// fails closed rather than skipping the check.
async fn check_identity_post_reconnect(ctx: &mut RunCtx) -> SourceResult<()> {
    postgres_publication::verify_for_reconnect(
        ctx.dsn.expose(),
        &ctx.source_id,
        &ctx.publication,
        &ctx.publication_registration,
    )
    .await?;
    let verified = fetch_pg_lineage_verified(ctx.dsn.expose()).await?;
    let (descriptor, live) =
        (verified.descriptor, ServerIdentity::from(verified.identity));
    // The registry scope never moves: another lineage fails closed before any
    // registry access on this connection.
    sync_registry_lineage(ctx, &descriptor)?;

    match ctx
        .identity_store
        .compare(&ctx.source_id, &live)
        .await
        .map_err(SourceError::Other)?
    {
        IdentityComparison::FirstSeen => {
            ctx.identity_store
                .store(&ctx.source_id, &live)
                .await
                .map_err(SourceError::Other)?;
        }
        IdentityComparison::Same => {}
        IdentityComparison::Changed { previous, current } => {
            return Err(server_changed(&ctx.source_id, &previous, &current));
        }
    }

    Ok(())
}

/// Apply the configured `on_schema_drift` policy to a detected drift. Under
/// Adapt, accept it without reading the catalog: the table's next row binds
/// the new Relation's event schema (registered, verified, bound durably)
/// before it is emitted. Under Halt, return a typed, actionable error naming
/// the table, the change and the remediation; the caller returns before
/// emitting any post-drift row or advancing the checkpoint.
pub(crate) async fn apply_schema_drift(
    loader: &PostgresSchemaLoader,
    policy: &OnSchemaDrift,
    drift: &postgres_errors::SchemaDrift,
    source_id: &str,
) -> SourceResult<()> {
    match policy {
        OnSchemaDrift::Adapt => {
            // The changed table's next rows resolve their event schema from
            // the new Relation (R, V, B); no catalog read is needed or
            // trusted. Forget its capture-time catalog entry.
            info!(
                schema = %drift.schema, table = %drift.table, change = %drift.detail,
                "schema drift accepted (on_schema_drift=adapt)"
            );
            loader.forget(&drift.schema, &drift.table).await;
            Ok(())
        }
        OnSchemaDrift::Halt => {
            error!(
                schema = %drift.schema, table = %drift.table, change = %drift.detail,
                "schema drift and on_schema_drift=halt; failing closed"
            );
            Err(crate::incident_drafts::schema_drift_blocked(
                source_id,
                &format!("{}.{}", drift.schema, drift.table),
                &drift.detail,
                SourceError::Schema {
                    details: format!(
                        "schema drift on table \"{}.{}\" ({}) and on_schema_drift=halt. \
                         No events under the changed schema were emitted and the \
                         checkpoint was not advanced. Review the schema change; to \
                         continue past it, restart with on_schema_drift=adapt.",
                        drift.schema, drift.table, drift.detail
                    )
                    .into(),
                },
            ))
        }
    }
}

async fn fetch_slot_confirmed_lsn(
    dsn: &str,
    slot: &str,
) -> anyhow::Result<Lsn> {
    let (client, conn) = df_tls::connect(dsn).await?;
    tokio::spawn(async move {
        conn.await.ok();
    });
    let row = client
        .query_one(
            "SELECT confirmed_flush_lsn::text \
             FROM pg_replication_slots WHERE slot_name = $1",
            &[&slot],
        )
        .await?;
    let s: &str = row.get(0);
    s.parse::<Lsn>().map_err(|e| anyhow::anyhow!("{e}"))
}

#[cfg(test)]
mod wal_feedback_tests {
    use super::{FeedbackOutcome, Lsn, classify_durable_frontier};
    use checkpoints::{
        CheckpointError, CheckpointResult, CheckpointStore, MemCheckpointStore,
    };
    use std::sync::Arc;

    fn cp(lsn: &str) -> Vec<u8> {
        format!(r#"{{"lsn":"{lsn}","tx_id":null}}"#).into_bytes()
    }

    /// A store whose reads fail with a caller-chosen error kind.
    struct FailingStore(fn() -> CheckpointError);
    #[async_trait::async_trait]
    impl CheckpointStore for FailingStore {
        async fn get_raw(
            &self,
            _key: &str,
        ) -> CheckpointResult<Option<Vec<u8>>> {
            Err((self.0)())
        }
        async fn put_raw(
            &self,
            _key: &str,
            _bytes: &[u8],
        ) -> CheckpointResult<()> {
            Ok(())
        }
        async fn delete(&self, _key: &str) -> CheckpointResult<bool> {
            Ok(false)
        }
        async fn list(&self) -> CheckpointResult<Vec<String>> {
            Ok(vec![])
        }
    }

    #[tokio::test]
    async fn no_durable_checkpoint_holds() {
        let store: Arc<dyn CheckpointStore> =
            Arc::new(MemCheckpointStore::new().unwrap());
        assert_eq!(
            classify_durable_frontier(&store, "s", None).await,
            FeedbackOutcome::Hold
        );
    }

    #[tokio::test]
    async fn newer_checkpoint_advances_frontier() {
        let store: Arc<dyn CheckpointStore> =
            Arc::new(MemCheckpointStore::new().unwrap());
        store.put_raw("s", &cp("0/200")).await.unwrap();
        assert_eq!(
            classify_durable_frontier(&store, "s", None).await,
            FeedbackOutcome::Frontier(Lsn::parse("0/200").unwrap())
        );
    }

    #[tokio::test]
    async fn valid_older_checkpoint_holds_monotonic() {
        // A committed checkpoint at/behind the prior frontier holds (never regresses).
        let store: Arc<dyn CheckpointStore> =
            Arc::new(MemCheckpointStore::new().unwrap());
        store.put_raw("s", &cp("0/100")).await.unwrap();
        let prev = Some(Lsn::parse("0/300").unwrap());
        assert_eq!(
            classify_durable_frontier(&store, "s", prev).await,
            FeedbackOutcome::Hold
        );
    }

    #[tokio::test]
    async fn transient_store_error_is_transient() {
        // I/O and backend errors are transient (bounded hold), not terminal.
        let io = FailingStore(|| {
            CheckpointError::Io(std::io::Error::other("unreachable"))
        });
        let store: Arc<dyn CheckpointStore> = Arc::new(io);
        assert!(matches!(
            classify_durable_frontier(&store, "s", None).await,
            FeedbackOutcome::Transient(_)
        ));
        let db: Arc<dyn CheckpointStore> =
            Arc::new(FailingStore(|| CheckpointError::Database("down".into())));
        assert!(matches!(
            classify_durable_frontier(&db, "s", None).await,
            FeedbackOutcome::Transient(_)
        ));
    }

    #[tokio::test]
    async fn incomparable_or_malformed_store_error_fails_closed() {
        // The proxy's incomparable/corrupt error is CheckpointError::Data -> terminal.
        let store: Arc<dyn CheckpointStore> = Arc::new(FailingStore(|| {
            CheckpointError::Data("incomparable per-sink checkpoints".into())
        }));
        assert!(matches!(
            classify_durable_frontier(&store, "s", None).await,
            FeedbackOutcome::FailClosed(_)
        ));
    }

    /// A snapshot still being delivered holds the frontier: its sinks
    /// hold snapshot or generation start positions, nothing to release.
    #[tokio::test]
    async fn a_snapshot_being_delivered_holds() {
        let anchor = super::PgAnchor::new(Lsn::parse("0/200").unwrap(), None);
        for raw in [
            crate::snapshot_position::encode_chained("c", 2, &anchor),
            crate::snapshot_position::encode_adopted("c", 2, "d"),
        ] {
            let store: Arc<dyn CheckpointStore> =
                Arc::new(MemCheckpointStore::new().unwrap());
            store.put_raw("s", &raw).await.unwrap();
            assert_eq!(
                classify_durable_frontier(&store, "s", None).await,
                FeedbackOutcome::Hold,
                "{}",
                String::from_utf8_lossy(&raw)
            );
        }
    }

    #[tokio::test]
    async fn corrupt_checkpoint_bytes_fail_closed() {
        // A malformed durable checkpoint is terminal, not a silent hold.
        let store: Arc<dyn CheckpointStore> =
            Arc::new(MemCheckpointStore::new().unwrap());
        store.put_raw("s", b"{ not json").await.unwrap();
        assert!(matches!(
            classify_durable_frontier(&store, "s", None).await,
            FeedbackOutcome::FailClosed(_)
        ));
    }
}

#[cfg(test)]
mod wal_feedback_cache_tests {
    use super::{Lsn, WalFeedback};
    use checkpoints::{
        CheckpointError, CheckpointGeneration, CheckpointResult,
        CheckpointStore, MemCheckpointStore,
    };
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::time::{Duration, Instant};

    fn cp(lsn: u64) -> Vec<u8> {
        format!(r#"{{"lsn":"0/{lsn:X}","tx_id":null}}"#).into_bytes()
    }

    fn lsn(v: u64) -> Lsn {
        Lsn::parse(&format!("0/{v:X}")).unwrap()
    }

    /// The per-sink proxy as the source sees it: durable checkpoints, a
    /// published generation the coordinator bumps after persisting, a read
    /// counter, and switches to fail reads or to land a commit mid-read.
    struct Durable {
        inner: MemCheckpointStore,
        generation: CheckpointGeneration,
        reads: AtomicU64,
        failing: AtomicBool,
        /// A commit (put + bump) of this LSN lands after the next read
        /// returned its bytes, before the reader waits again.
        commit_during_read: AtomicU64,
    }

    impl Durable {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                inner: MemCheckpointStore::new().unwrap(),
                generation: CheckpointGeneration::new(),
                reads: AtomicU64::new(0),
                failing: AtomicBool::new(false),
                commit_during_read: AtomicU64::new(0),
            })
        }

        /// The coordinator's persisted commit: write, then publish.
        async fn commit(&self, at: u64) {
            self.inner.put_raw("s", &cp(at)).await.unwrap();
            self.generation.bump();
        }

        /// A persisted commit whose publication was lost.
        async fn commit_unpublished(&self, at: u64) {
            self.inner.put_raw("s", &cp(at)).await.unwrap();
        }

        fn reads(&self) -> u64 {
            self.reads.load(Ordering::SeqCst)
        }
    }

    #[async_trait::async_trait]
    impl CheckpointStore for Durable {
        fn checkpoint_changes(
            &self,
        ) -> Option<tokio::sync::watch::Receiver<checkpoints::CheckpointChange>>
        {
            Some(self.generation.subscribe())
        }
        async fn get_raw(
            &self,
            key: &str,
        ) -> CheckpointResult<Option<Vec<u8>>> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            if self.failing.load(Ordering::SeqCst) {
                return Err(CheckpointError::Database("store down".into()));
            }
            let got = self.inner.get_raw(key).await;
            let racing = self.commit_during_read.swap(0, Ordering::SeqCst);
            if racing != 0 {
                self.commit(racing).await;
            }
            got
        }
        async fn put_raw(
            &self,
            key: &str,
            bytes: &[u8],
        ) -> CheckpointResult<()> {
            self.inner.put_raw(key, bytes).await
        }
        async fn delete(&self, key: &str) -> CheckpointResult<bool> {
            self.inner.delete(key).await
        }
        async fn list(&self) -> CheckpointResult<Vec<String>> {
            self.inner.list().await
        }
    }

    fn feedback(
        store: &Arc<Durable>,
    ) -> (WalFeedback, Arc<dyn CheckpointStore>) {
        let dynstore: Arc<dyn CheckpointStore> = store.clone();
        (WalFeedback::new(dynstore.as_ref(), "p", "s"), dynstore)
    }

    #[tokio::test]
    async fn steady_traffic_reads_the_store_once_per_published_change() {
        let store = Durable::new();
        store.commit(0x100).await;
        let (mut fb, chk) = feedback(&store);
        let now = Instant::now();
        assert_eq!(fb.poll(&chk, now).await.unwrap(), Some(lsn(0x100)));
        // Thousands of events with no commit between them: no read.
        for _ in 0..10_000 {
            assert_eq!(fb.poll(&chk, now).await.unwrap(), None);
        }
        assert_eq!(store.reads(), 1);
        // One commit: one read, then quiet again.
        store.commit(0x200).await;
        assert_eq!(fb.poll(&chk, now).await.unwrap(), Some(lsn(0x200)));
        for _ in 0..1_000 {
            fb.poll(&chk, now).await.unwrap();
        }
        assert_eq!(store.reads(), 2);
    }

    #[tokio::test]
    async fn coalesced_changes_are_read_once_at_the_newest() {
        let store = Durable::new();
        let (mut fb, chk) = feedback(&store);
        let now = Instant::now();
        fb.poll(&chk, now).await.unwrap();
        for at in 1..=100u64 {
            store.commit(at * 0x10).await;
        }
        assert_eq!(fb.poll(&chk, now).await.unwrap(), Some(lsn(100 * 0x10)));
        assert_eq!(fb.poll(&chk, now).await.unwrap(), None);
        assert_eq!(store.reads(), 2);
    }

    #[tokio::test]
    async fn a_commit_landing_during_the_read_is_read_next() {
        let store = Durable::new();
        store.commit(0x100).await;
        let (mut fb, chk) = feedback(&store);
        let now = Instant::now();
        // The read returns 0x100; 0x300 is persisted and published before
        // the reader would wait.
        store.commit_during_read.store(0x300, Ordering::SeqCst);
        assert_eq!(fb.poll(&chk, now).await.unwrap(), Some(lsn(0x100)));
        // The wait does not swallow it...
        tokio::time::timeout(Duration::from_secs(1), fb.wait_due())
            .await
            .expect("the published change wakes the reader");
        // ...and the next poll reads it.
        assert_eq!(fb.poll(&chk, now).await.unwrap(), Some(lsn(0x300)));
    }

    #[tokio::test]
    async fn a_lost_publication_is_read_at_the_fallback() {
        let store = Durable::new();
        store.commit(0x100).await;
        let (mut fb, chk) = feedback(&store);
        let now = Instant::now();
        fb.poll(&chk, now).await.unwrap();
        store.commit_unpublished(0x400).await;
        assert_eq!(
            fb.poll(&chk, now + Duration::from_secs(29)).await.unwrap(),
            None
        );
        assert_eq!(store.reads(), 1);
        assert_eq!(
            fb.poll(&chk, now + Duration::from_secs(30)).await.unwrap(),
            Some(lsn(0x400))
        );
    }

    #[tokio::test]
    async fn a_restart_reads_the_newer_durable_checkpoint_before_reporting() {
        let store = Durable::new();
        store.commit(0x100).await;
        let (mut fb, chk) = feedback(&store);
        assert_eq!(
            fb.poll(&chk, Instant::now()).await.unwrap(),
            Some(lsn(0x100))
        );
        // Persisted while the source was down; nothing published to the new run.
        store.commit_unpublished(0x900).await;
        let (mut restarted, chk) = feedback(&store);
        assert_eq!(
            restarted.poll(&chk, Instant::now()).await.unwrap(),
            Some(lsn(0x900))
        );
    }

    #[tokio::test]
    async fn a_changed_fold_or_replaced_client_forces_a_read() {
        let store = Durable::new();
        store.commit(0x100).await;
        let (mut fb, chk) = feedback(&store);
        let now = Instant::now();
        fb.poll(&chk, now).await.unwrap();
        // The resume fold's exclusions changed (a snapshot generation
        // completed): the minimum may have moved without a commit.
        store.commit_unpublished(0x200).await;
        fb.observe(1, 0);
        assert_eq!(fb.poll(&chk, now).await.unwrap(), Some(lsn(0x200)));
        // A replaced replication client starts without applied feedback:
        // the held frontier is reported to it again.
        fb.observe(1, 1);
        assert_eq!(fb.poll(&chk, now).await.unwrap(), Some(lsn(0x200)));
        // A resume after a pause.
        fb.invalidate();
        assert_eq!(fb.poll(&chk, now).await.unwrap(), Some(lsn(0x200)));
        assert_eq!(fb.poll(&chk, now).await.unwrap(), None);
        assert_eq!(store.reads(), 4);
    }

    #[tokio::test]
    async fn a_store_outage_holds_the_prior_frontier_then_recovers() {
        let store = Durable::new();
        store.commit(0x100).await;
        let (mut fb, chk) = feedback(&store);
        let now = Instant::now();
        fb.poll(&chk, now).await.unwrap();
        store.failing.store(true, Ordering::SeqCst);
        store.commit_unpublished(0x500).await;
        store.generation.bump();
        // The failed read holds the prior frontier, never guessing ahead.
        assert_eq!(fb.poll(&chk, now).await.unwrap(), Some(lsn(0x100)));
        // Retried after the bounded delay, not per event.
        assert_eq!(
            fb.poll(&chk, now + Duration::from_millis(500))
                .await
                .unwrap(),
            None
        );
        assert_eq!(store.reads(), 2);
        assert_eq!(
            fb.poll(&chk, now + Duration::from_secs(1)).await.unwrap(),
            Some(lsn(0x100))
        );
        store.failing.store(false, Ordering::SeqCst);
        assert_eq!(
            fb.poll(&chk, now + Duration::from_secs(2)).await.unwrap(),
            Some(lsn(0x500))
        );
    }

    #[tokio::test]
    async fn a_prolonged_store_outage_stops_the_source() {
        let store = Durable::new();
        let (mut fb, chk) = feedback(&store);
        store.failing.store(true, Ordering::SeqCst);
        let t0 = Instant::now();
        assert!(fb.poll(&chk, t0).await.is_ok());
        assert!(fb.poll(&chk, t0 + Duration::from_secs(30)).await.is_ok());
        assert!(fb.poll(&chk, t0 + Duration::from_secs(60)).await.is_err());
    }

    /// Whatever interleaving of commits (published or not) and polls, the
    /// reported frontier never passes the durable checkpoint and never moves
    /// back.
    #[tokio::test]
    async fn feedback_never_passes_durable_state() {
        let store = Durable::new();
        let (mut fb, chk) = feedback(&store);
        let t0 = Instant::now();
        let mut durable = 0u64;
        let mut reported = 0u64;
        let mut x: u64 = 0x9E37_79B9_7F4A_7C15;
        for step in 0..5_000u64 {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            match x % 4 {
                0 => {
                    durable += 1 + x % 64;
                    store.commit(durable).await;
                }
                1 => {
                    durable += 1 + x % 64;
                    store.commit_unpublished(durable).await;
                }
                _ => {
                    let now = t0 + Duration::from_millis(step * 20);
                    if let Some(l) = fb.poll(&chk, now).await.unwrap() {
                        let l = u64::from(l);
                        assert!(
                            l <= durable,
                            "reported {l:X} past durable {durable:X}"
                        );
                        assert!(
                            l >= reported,
                            "reported {l:X} behind {reported:X}"
                        );
                        reported = l;
                    }
                }
            }
        }
        assert!(reported > 0);
    }

    // ── The `refresh` stage of deltaforge_wal_feedback_delay_seconds ──

    #[tokio::test(start_paused = true)]
    async fn a_raised_frontier_reports_the_refresh_stage() {
        let store = Durable::new();
        let (mut fb, chk) = feedback(&store);
        fb.poll(&chk, Instant::now()).await.unwrap();
        store.commit(0x100).await; // persisted now
        tokio::time::advance(Duration::from_millis(300)).await;
        assert_eq!(
            fb.poll(&chk, Instant::now()).await.unwrap(),
            Some(lsn(0x100))
        );
        assert_eq!(fb.take_refresh(), Some(Duration::from_millis(300)));
        assert_eq!(fb.take_refresh(), None, "reported once");
    }

    #[tokio::test(start_paused = true)]
    async fn a_change_that_does_not_raise_the_frontier_reports_nothing() {
        let store = Durable::new();
        store.commit(0x100).await;
        let (mut fb, chk) = feedback(&store);
        fb.poll(&chk, Instant::now()).await.unwrap();
        fb.take_refresh();
        // Another sink's commit: published, the minimum unchanged.
        store.generation.bump();
        assert_eq!(
            fb.poll(&chk, Instant::now()).await.unwrap(),
            Some(lsn(0x100))
        );
        assert_eq!(fb.take_refresh(), None);
        assert!(fb.refresh_since.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_read_keeps_the_refresh_start() {
        let store = Durable::new();
        let (mut fb, chk) = feedback(&store);
        fb.poll(&chk, Instant::now()).await.unwrap();
        store.failing.store(true, Ordering::SeqCst);
        store.commit(0x200).await;
        tokio::time::advance(Duration::from_millis(400)).await;
        assert_eq!(fb.poll(&chk, Instant::now()).await.unwrap(), None);
        assert_eq!(fb.take_refresh(), None);
        store.failing.store(false, Ordering::SeqCst);
        // A newer change meanwhile; the older start is kept.
        store.commit(0x300).await;
        tokio::time::advance(Duration::from_millis(1100)).await;
        let later = Instant::now() + Duration::from_secs(2);
        assert_eq!(fb.poll(&chk, later).await.unwrap(), Some(lsn(0x300)));
        assert_eq!(fb.take_refresh(), Some(Duration::from_millis(1500)));
    }

    #[tokio::test(start_paused = true)]
    async fn an_unpublished_raise_is_not_measured() {
        let store = Durable::new();
        store.commit_unpublished(0x100).await;
        let (mut fb, chk) = feedback(&store);
        // The first read at start: no published change, nothing measured.
        assert_eq!(
            fb.poll(&chk, Instant::now()).await.unwrap(),
            Some(lsn(0x100))
        );
        assert_eq!(fb.take_refresh(), None);
    }
}

#[cfg(test)]
mod compare_checkpoints_tests {
    use super::{
        PostgresCheckpoint, compare_pg_checkpoints, postgres_continuity,
        postgres_helpers,
    };
    use deltaforge_core::CheckpointOrder;

    fn cp(lsn: &str) -> Vec<u8> {
        format!(r#"{{"lsn":"{lsn}","tx_id":null}}"#).into_bytes()
    }

    #[test]
    fn orders_valid_lsns() {
        assert_eq!(
            compare_pg_checkpoints(&cp("0/100"), &cp("0/200")),
            CheckpointOrder::Before
        );
        assert_eq!(
            compare_pg_checkpoints(&cp("0/200"), &cp("0/100")),
            CheckpointOrder::After
        );
        assert_eq!(
            compare_pg_checkpoints(&cp("0/100"), &cp("0/100")),
            CheckpointOrder::Equal
        );
    }

    #[test]
    fn high_word_dominates_low_word_boundary() {
        // 0/FFFFFFFF must be strictly before 1/0 (the hi word carries).
        assert_eq!(
            compare_pg_checkpoints(&cp("0/FFFFFFFF"), &cp("1/0")),
            CheckpointOrder::Before
        );
        assert_eq!(
            compare_pg_checkpoints(&cp("1/0"), &cp("0/FFFFFFFF")),
            CheckpointOrder::After
        );
    }

    #[test]
    fn malformed_is_incomparable_never_equal() {
        // Non-JSON, missing field, non-hex LSN, missing '/' separator all fail
        // closed - and specifically must NOT read as Equal (the old bug).
        for bad in [
            &b"not json"[..],
            &b"{}"[..],
            br#"{"lsn":"zz/yy","tx_id":null}"#,
            br#"{"lsn":"12345","tx_id":null}"#,
        ] {
            assert_eq!(
                compare_pg_checkpoints(bad, &cp("0/100")),
                CheckpointOrder::Incomparable,
                "malformed a must be Incomparable"
            );
            assert_eq!(
                compare_pg_checkpoints(&cp("0/100"), bad),
                CheckpointOrder::Incomparable,
                "malformed b must be Incomparable"
            );
            assert_ne!(
                compare_pg_checkpoints(bad, &cp("0/100")),
                CheckpointOrder::Equal
            );
        }
    }

    #[test]
    fn checkpoints_order_only_within_one_continuity_chain() {
        use CheckpointOrder::*;
        let at = |lsn: &str, chain: &str, transition: u64, timeline: u32| {
            format!(
                r#"{{"lsn":"{lsn}","tx_id":null,"timeline":{timeline},"chain":"{chain}","transition":{transition}}}"#
            )
            .into_bytes()
        };
        let cmp = |a: Vec<u8>, b: Vec<u8>| compare_pg_checkpoints(&a, &b);
        // Sibling timelines: 2 (lower LSN) and 3 (higher LSN) both forked
        // from 1. Timeline numbers prove nothing.
        let timeline_only = |lsn: &str, timeline: u32| {
            format!(r#"{{"lsn":"{lsn}","tx_id":null,"timeline":{timeline}}}"#)
                .into_bytes()
        };
        assert_eq!(
            cmp(timeline_only("0/100", 2), timeline_only("0/200", 3)),
            Incomparable
        );
        assert_eq!(
            cmp(at("0/100", "x", 1, 2), at("0/200", "y", 1, 3)),
            Incomparable,
            "two chains"
        );
        assert_eq!(
            cmp(at("0/100", "x", 1, 2), at("0/200", "y", 2, 3)),
            Incomparable,
            "two chains"
        );
        assert_eq!(
            cmp(at("0/100", "x", 1, 2), at("0/200", "x", 1, 3)),
            Incomparable,
            "one transition on two timelines is corrupt"
        );
        // The same chain with ordered proven transitions.
        assert_eq!(cmp(at("0/100", "x", 1, 2), at("0/200", "x", 2, 3)), Before);
        assert_eq!(cmp(at("0/200", "x", 2, 3), at("0/100", "x", 1, 2)), After);
        assert_eq!(cmp(at("0/100", "x", 0, 1), at("0/100", "x", 1, 2)), Before);
        assert_eq!(
            cmp(at("0/200", "x", 1, 2), at("0/100", "x", 2, 3)),
            Incomparable,
            "a later transition below an earlier position is corrupt"
        );
        // Within one transition: by LSN.
        assert_eq!(cmp(at("0/100", "x", 1, 2), at("0/100", "x", 1, 2)), Equal);
        assert_eq!(cmp(at("0/100", "x", 1, 2), at("0/180", "x", 1, 2)), Before);
        // Legacy (no stamp): with legacy and the first link only.
        assert_eq!(cmp(cp("0/100"), cp("0/200")), Before);
        assert_eq!(cmp(cp("0/100"), at("0/100", "x", 0, 1)), Equal);
        assert_eq!(cmp(cp("0/100"), at("0/200", "x", 1, 2)), Incomparable);
    }
    #[test]
    fn checkpoint_meta_round_trips_with_and_without_timeline() {
        use pgwire_replication::Lsn;
        let lsn = Lsn::parse("1/2A").unwrap();
        let stamp = postgres_continuity::Stamp {
            chain_id: "c0ffee".into(),
            transition: 2,
            timeline: 3,
        };
        for (tx, stamp) in
            [(None, None), (Some(7), None), (Some(7), Some(&stamp))]
        {
            let members =
                stamp.map_or(String::new(), |s| s.checkpoint_members());
            let meta =
                postgres_helpers::make_checkpoint_meta(&lsn, tx, &members);
            let cp: PostgresCheckpoint =
                serde_json::from_slice(meta.as_bytes()).unwrap();
            assert_eq!(cp.lsn, lsn.to_string());
            assert_eq!(cp.tx_id, tx);
            assert_eq!(cp.timeline, stamp.map(|s| s.timeline));
            assert_eq!(cp.chain, stamp.map(|s| s.chain_id.clone()));
            assert_eq!(cp.transition, stamp.map(|s| s.transition));
        }
        // A checkpoint written before timelines were recorded still reads.
        let legacy: PostgresCheckpoint =
            serde_json::from_slice(br#"{"lsn":"0/1","tx_id":null}"#).unwrap();
        assert_eq!(legacy.timeline, None);
    }

    #[test]
    fn well_formed_is_reflexively_equal() {
        // The per-sink fold relies on self-comparison to validate a lone
        // checkpoint: a well-formed one must be Equal to itself.
        assert_eq!(
            compare_pg_checkpoints(&cp("A/B"), &cp("A/B")),
            CheckpointOrder::Equal
        );
    }

    #[test]
    fn out_of_range_lsn_components_are_incomparable() {
        // Each PostgreSQL LSN half is a 32-bit word; a component that does not
        // fit u32 (0x100000000), or an excessively long hex run, must be
        // rejected rather than truncated/aliased into the combined u64.
        for bad_lsn in [
            "100000000/0",        // high half = 2^32, one past u32::MAX
            "0/100000000",        // low half = 2^32
            "FFFFFFFFF/0",        // 9 hex digits, overflows u32
            "0/FFFFFFFFFFFFFFFF", // 16 hex digits, overflows u32
        ] {
            assert_eq!(
                compare_pg_checkpoints(&cp(bad_lsn), &cp("0/100")),
                CheckpointOrder::Incomparable,
                "out-of-range LSN {bad_lsn} (a) must be Incomparable"
            );
            assert_eq!(
                compare_pg_checkpoints(&cp("0/100"), &cp(bad_lsn)),
                CheckpointOrder::Incomparable,
                "out-of-range LSN {bad_lsn} (b) must be Incomparable"
            );
        }
    }
}

#[cfg(test)]
mod schema_drift_policy_tests {
    use super::apply_schema_drift;
    use super::postgres_errors::SchemaDrift;
    use super::{OnSchemaDrift, PostgresSchemaLoader};
    use std::sync::Arc;
    use storage::{DurableSchemaRegistry, MemoryStorageBackend};

    async fn loader(dsn: &str) -> PostgresSchemaLoader {
        let backend = Arc::new(MemoryStorageBackend::new());
        let registry =
            DurableSchemaRegistry::new(backend).await.expect("registry");
        let scope = crate::registry_scope::SharedRegistryScope::new("src");
        scope.publish_for_test(
            "acme",
            storage::adapters::LineageDescriptor::postgres(1, 1).unwrap(),
        );
        PostgresSchemaLoader::new(dsn, registry, "acme", "acme", scope)
    }

    fn drift() -> SchemaDrift {
        SchemaDrift {
            schema: "public".into(),
            table: "orders".into(),
            detail: "columns [id] -> [id, status]".into(),
        }
    }

    #[tokio::test]
    async fn halt_fails_closed_with_typed_actionable_error() {
        // DSN is unused on the Halt path (no reload).
        let l = loader("host=127.0.0.1 port=1 dbname=x sslmode=disable").await;
        let err = apply_schema_drift(&l, &OnSchemaDrift::Halt, &drift(), "src")
            .await
            .expect_err("halt must fail closed");
        // A schema_drift_blocked incident: evidence names the table, the
        // recommendations include restarting with adapt; the typed cause keeps
        // the detailed message for the logs.
        use deltaforge_core::incident::{
            ActionCode, EvidenceKey, EvidenceValue, ReasonCode,
        };
        let draft = err.draft().expect("an incident");
        assert_eq!(draft.reason_code, ReasonCode::SchemaDriftBlocked);
        assert_eq!(
            draft.evidence.get(EvidenceKey::Table),
            Some(&EvidenceValue::Text {
                value: "public.orders".into()
            })
        );
        assert!(draft.actions.contains(&ActionCode::RestartWithAdapt));
        assert!(draft.resolve_scope.is_some(), "resolved per table");
        let deltaforge_core::SourceError::Schema { details } = err.root()
        else {
            panic!("typed cause: {err:?}");
        };
        assert!(details.contains("on_schema_drift=adapt"));
        assert!(err.to_string().contains("public.orders"));
    }

    #[tokio::test]
    async fn adapt_accepts_without_a_catalog_read() {
        // Unreachable DSN: Adapt never reads the catalog. The changed table's
        // event schema comes from its new Relation at the next row.
        let l = loader("host=127.0.0.1 port=1 dbname=x sslmode=disable").await;
        apply_schema_drift(&l, &OnSchemaDrift::Adapt, &drift(), "src")
            .await
            .expect("adapt accepts the drift");
    }
}

#[cfg(test)]
mod identity_fail_closed_tests {
    //! R3-C2: PostgreSQL identity/lineage authority fails closed.
    //!
    //! These exercise the real production functions (`fetch_pg_lineage_verified`,
    //! `verify_identity_before_connect`, `refuse_server_change`) directly.
    //! Container-backed refusal is covered by `tests/failover_e2e.rs`; here we
    //! prove that when the identity store is unavailable, or the server is
    //! another one, we refuse to open the stream.
    use super::*;
    use crate::failover::identity::{IdentityStore, ServerIdentity};
    use std::sync::Arc;
    use storage::{MemoryStorageBackend, StorageBackend};

    // Port 1 is not bound; a replication/identity connect fails fast rather than
    // hanging, and the short connect_timeout bounds the OS-level wait.
    const UNREACHABLE_DSN: &str = "host=127.0.0.1 port=1 user=none dbname=none connect_timeout=1 sslmode=disable";

    fn pg_identity(n: i64) -> ServerIdentity {
        ServerIdentity::Postgres(PostgresServerIdentity {
            system_identifier: n,
        })
    }

    /// A durable store whose identity read and/or write fail, standing in for an
    /// unavailable identity backend. Every other method delegates to a real
    /// in-memory backend so the double stays faithful to the trait contract.
    #[derive(Debug)]
    struct IdentityStoreDown {
        inner: MemoryStorageBackend,
        fail_get: bool,
        fail_put: bool,
    }

    impl IdentityStoreDown {
        /// Both the identity read and write fail (store fully unavailable).
        fn new() -> Self {
            Self {
                inner: MemoryStorageBackend::new(),
                fail_get: true,
                fail_put: true,
            }
        }
        /// Reads succeed (so a fresh source sees `FirstSeen`) but the durable
        /// write fails - the FirstSeen persistence-failure case.
        fn write_only_down() -> Self {
            Self {
                inner: MemoryStorageBackend::new(),
                fail_get: false,
                fail_put: true,
            }
        }
        fn boom() -> anyhow::Error {
            anyhow::anyhow!("identity store unavailable")
        }
    }

    #[async_trait::async_trait]
    impl StorageBackend for IdentityStoreDown {
        async fn kv_get(
            &self,
            ns: &str,
            key: &str,
        ) -> anyhow::Result<Option<Vec<u8>>> {
            if self.fail_get {
                return Err(Self::boom());
            }
            self.inner.kv_get(ns, key).await
        }
        async fn kv_put(
            &self,
            ns: &str,
            key: &str,
            value: &[u8],
        ) -> anyhow::Result<()> {
            if self.fail_put {
                return Err(Self::boom());
            }
            self.inner.kv_put(ns, key, value).await
        }
        async fn kv_put_with_ttl(
            &self,
            ns: &str,
            key: &str,
            value: &[u8],
            ttl_secs: u64,
        ) -> anyhow::Result<()> {
            self.inner.kv_put_with_ttl(ns, key, value, ttl_secs).await
        }
        async fn kv_delete(&self, ns: &str, key: &str) -> anyhow::Result<bool> {
            self.inner.kv_delete(ns, key).await
        }
        async fn kv_list(
            &self,
            ns: &str,
            prefix: Option<&str>,
        ) -> anyhow::Result<Vec<String>> {
            self.inner.kv_list(ns, prefix).await
        }
        async fn log_append(
            &self,
            ns: &str,
            key: &str,
            value: &[u8],
        ) -> anyhow::Result<u64> {
            self.inner.log_append(ns, key, value).await
        }
        async fn log_list(
            &self,
            ns: &str,
            key: &str,
        ) -> anyhow::Result<Vec<(u64, Vec<u8>)>> {
            self.inner.log_list(ns, key).await
        }
        async fn log_since(
            &self,
            ns: &str,
            key: &str,
            since_seq: u64,
        ) -> anyhow::Result<Vec<(u64, Vec<u8>)>> {
            self.inner.log_since(ns, key, since_seq).await
        }
        async fn log_latest(
            &self,
            ns: &str,
            key: &str,
        ) -> anyhow::Result<Option<(u64, Vec<u8>)>> {
            self.inner.log_latest(ns, key).await
        }
        async fn log_ns_max_seq(&self, ns: &str) -> anyhow::Result<u64> {
            self.inner.log_ns_max_seq(ns).await
        }
        async fn log_append_if_absent(
            &self,
            ns: &str,
            key: &str,
            capture_id: &str,
            value: &[u8],
        ) -> anyhow::Result<storage::LogAppendOutcome> {
            self.inner
                .log_append_if_absent(ns, key, capture_id, value)
                .await
        }
        async fn log_truncate(
            &self,
            ns: &str,
            key: &str,
            req: storage::LogTruncateRequest,
        ) -> anyhow::Result<storage::LogTruncateOutcome> {
            self.inner.log_truncate(ns, key, req).await
        }
        async fn log_stream_meta(
            &self,
            ns: &str,
            key: &str,
        ) -> anyhow::Result<storage::LogStreamMeta> {
            self.inner.log_stream_meta(ns, key).await
        }
        async fn log_read_meta_since(
            &self,
            ns: &str,
            key: &str,
            since_seq: u64,
            limit: usize,
        ) -> anyhow::Result<Vec<storage::LogEntryMeta>> {
            self.inner
                .log_read_meta_since(ns, key, since_seq, limit)
                .await
        }
        async fn slot_upsert(
            &self,
            ns: &str,
            key: &str,
            state: &[u8],
        ) -> anyhow::Result<u64> {
            self.inner.slot_upsert(ns, key, state).await
        }
        async fn slot_get(
            &self,
            ns: &str,
            key: &str,
        ) -> anyhow::Result<Option<(u64, Vec<u8>)>> {
            self.inner.slot_get(ns, key).await
        }
        async fn slot_cas(
            &self,
            ns: &str,
            key: &str,
            expected_version: u64,
            state: &[u8],
        ) -> anyhow::Result<bool> {
            self.inner.slot_cas(ns, key, expected_version, state).await
        }
        async fn slot_create(
            &self,
            ns: &str,
            key: &str,
            state: &[u8],
        ) -> anyhow::Result<Option<u64>> {
            self.inner.slot_create(ns, key, state).await
        }
        async fn slot_delete(
            &self,
            ns: &str,
            key: &str,
        ) -> anyhow::Result<bool> {
            self.inner.slot_delete(ns, key).await
        }
        async fn slot_list(
            &self,
            ns: &str,
            prefix: Option<&str>,
            cursor: Option<&str>,
            limit: usize,
        ) -> anyhow::Result<storage::SlotPage> {
            self.inner.slot_list(ns, prefix, cursor, limit).await
        }
        async fn queue_push(
            &self,
            ns: &str,
            key: &str,
            value: &[u8],
        ) -> anyhow::Result<u64> {
            self.inner.queue_push(ns, key, value).await
        }
        async fn queue_peek(
            &self,
            ns: &str,
            key: &str,
            limit: usize,
        ) -> anyhow::Result<Vec<(u64, Vec<u8>)>> {
            self.inner.queue_peek(ns, key, limit).await
        }
        async fn queue_ack(
            &self,
            ns: &str,
            key: &str,
            up_to_id: u64,
        ) -> anyhow::Result<usize> {
            self.inner.queue_ack(ns, key, up_to_id).await
        }
        async fn queue_len(&self, ns: &str, key: &str) -> anyhow::Result<u64> {
            self.inner.queue_len(ns, key).await
        }
        async fn queue_drop_oldest(
            &self,
            ns: &str,
            key: &str,
            count: usize,
        ) -> anyhow::Result<usize> {
            self.inner.queue_drop_oldest(ns, key, count).await
        }
    }

    #[tokio::test]
    async fn fetch_identity_verified_fails_closed_when_query_unavailable() {
        // The live identity query cannot reach the server: after bounded retries
        // this must return an error, never a silently-absent identity that would
        // let the stream open on an unknown lineage.
        let err = fetch_pg_lineage_verified(UNREACHABLE_DSN)
            .await
            .expect_err("unreachable server must fail closed");
        let msg = err.to_string();
        assert!(
            msg.contains("refusing to stream"),
            "error should refuse to stream, got: {msg}"
        );
    }

    /// A `pg_different_cluster` incident around a typed lineage error, with
    /// bounded evidence and actionable recommendations.
    fn is_cluster_refusal(r: &SourceResult<()>) -> bool {
        use deltaforge_core::incident::{ActionCode, ReasonCode, SafetyState};
        let Err(e) = r else { return false };
        let Some(d) = e.draft() else { return false };
        matches!(e.root(), SourceError::Lineage { .. })
            && d.reason_code == ReasonCode::PgDifferentCluster
            && d.safety_state == SafetyState::HaltedSafe
            && d.actions.contains(&ActionCode::UseNewSourceId)
            && !d.evidence.is_empty()
            && d.evidence.len()
                <= deltaforge_core::incident::MAX_EVIDENCE_ENTRIES
    }

    fn continuity_class(r: &SourceResult<()>) -> (String, String) {
        use deltaforge_core::incident::{EvidenceKey, EvidenceValue};
        let d = r.as_ref().unwrap_err().draft().expect("an incident");
        assert_eq!(
            d.reason_code,
            deltaforge_core::incident::ReasonCode::PgContinuityUnproven
        );
        assert_eq!(
            d.safety_state,
            deltaforge_core::incident::SafetyState::HaltedSafe
        );
        let class = match d.evidence.get(EvidenceKey::ReasonClass) {
            Some(EvidenceValue::Text { value }) => value.clone(),
            other => panic!("{other:?}"),
        };
        (class, d.retryability.as_str().to_string())
    }

    fn dead_dsn() -> String {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = l.local_addr().unwrap().port();
        drop(l);
        format!("host=127.0.0.1 port={port} user=u dbname=d sslmode=disable")
    }

    fn memory_incidents() -> IncidentStore {
        IncidentStore::new(Arc::new(MemoryStorageBackend::new()), "p")
    }

    /// An unreachable server (a plausibly transient cause) is retried until
    /// the window ends, then stops before replication opens. While it
    /// retries the condition is an open auto-retry incident; the stop turns
    /// that same incident into operator action (the injected window stands
    /// in for the two-minute budget).
    #[tokio::test]
    async fn an_exhausted_retry_turns_the_same_incident_into_operator_action() {
        let incidents = memory_incidents();
        let dsn = dead_dsn();
        let started = Instant::now();
        let task = {
            let incidents = incidents.clone();
            tokio::spawn(async move {
                verify_resume_position(
                    &dsn,
                    "src",
                    "slot",
                    "0/16B3748",
                    &CancellationToken::new(),
                    Duration::from_secs(3),
                    &incidents,
                )
                .await
            })
        };
        let retrying = loop {
            if let Some(rec) = incidents.list().await.unwrap().pop() {
                break rec;
            }
            assert!(!task.is_finished(), "recorded while it retries");
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        assert!(!task.is_finished());
        assert_eq!(retrying.retryability.as_str(), "auto_retry");
        assert_eq!(retrying.safety_state, SafetyState::HaltedSafe);

        let r = task.await.unwrap();
        assert!(started.elapsed() >= Duration::from_secs(1), "it retried");
        assert_eq!(
            continuity_class(&r),
            ("unknown_unreachable".into(), "operator_action".into())
        );
        // The supervisor records the stop bound to the recovery epoch: the
        // same incident, now operator action.
        let stopped = storage::adapters::incidents::bind_epoch(
            r.unwrap_err().draft().unwrap().clone(),
            incidents.recovery_epoch().await.unwrap(),
        );
        assert_eq!(stopped.incident_id("p"), retrying.incident_id);
        incidents.raise(&stopped, 1).await.unwrap();
        let all = incidents.list().await.unwrap();
        assert_eq!(all.len(), 1);
        assert_eq!(all[0].incident_id, retrying.incident_id);
        assert_eq!(all[0].retryability.as_str(), "operator_action");
        assert_eq!(all[0].safety_state, SafetyState::HaltedSafe);
    }

    /// Cancellation during the retry window stops promptly, without an
    /// operator incident: the auto-retry incident is withdrawn as
    /// `operation_cancelled`, so nothing blocks a later start.
    #[tokio::test]
    async fn cancellation_during_the_retry_stops_without_an_operator_incident()
    {
        let incidents = memory_incidents();
        let cancel = CancellationToken::new();
        let dsn = dead_dsn();
        let task = {
            let (incidents, cancel) = (incidents.clone(), cancel.clone());
            tokio::spawn(async move {
                verify_resume_position(
                    &dsn,
                    "src",
                    "slot",
                    "0/16B3748",
                    &cancel,
                    Duration::from_secs(120),
                    &incidents,
                )
                .await
            })
        };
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

    /// A server that answers with an error (not transient) stops at once.
    #[tokio::test]
    async fn a_server_error_answer_halts_without_retrying() {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = l.local_addr().unwrap().port();
        tokio::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            while let Ok((mut sock, _)) = l.accept().await {
                let mut buf = [0u8; 1024];
                let _ = sock.read(&mut buf).await;
                // ErrorResponse: FATAL 28000 (invalid authorization).
                let mut body = Vec::new();
                for (k, v) in
                    [(b'S', "FATAL"), (b'C', "28000"), (b'M', "denied")]
                {
                    body.push(k);
                    body.extend_from_slice(v.as_bytes());
                    body.push(0);
                }
                body.push(0);
                let mut msg = vec![b'E'];
                msg.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
                msg.extend_from_slice(&body);
                let _ = sock.write_all(&msg).await;
            }
        });
        let dsn = format!(
            "host=127.0.0.1 port={port} user=u dbname=d sslmode=disable"
        );
        let started = Instant::now();
        let r = verify_resume_position(
            &dsn,
            "src",
            "slot",
            "0/16B3748",
            &CancellationToken::new(),
            Duration::from_secs(30),
            &memory_incidents(),
        )
        .await;
        assert!(started.elapsed() < Duration::from_secs(5), "no retry");
        assert_eq!(
            continuity_class(&r),
            ("unknown_query_failed".into(), "operator_action".into())
        );
    }

    #[tokio::test]
    async fn identity_check_fails_closed_when_store_unavailable() {
        // Startup: the durable identity store is down, so the identity comparison
        // cannot be made. We must fail closed rather than assume Same and proceed.
        let store = IdentityStore::new(Arc::new(IdentityStoreDown::new()));
        let result =
            verify_identity_before_connect(&pg_identity(42), &store, "src1")
                .await;
        assert!(
            result.is_err(),
            "unavailable identity store must fail closed"
        );
    }

    #[tokio::test]
    async fn a_changed_identity_is_refused_before_connect() {
        // A different identity is already recorded: the live server is another
        // cluster. It is refused, never resumed from any position.
        let backend = Arc::new(MemoryStorageBackend::new());
        let store = IdentityStore::new(backend);
        store
            .store("src1", &pg_identity(111))
            .await
            .expect("seed previous identity");
        let result =
            verify_identity_before_connect(&pg_identity(222), &store, "src1")
                .await;
        assert!(
            is_cluster_refusal(&result),
            "another cluster must be refused: {result:?}"
        );
        assert!(
            matches!(
                store.compare("src1", &pg_identity(111)).await.unwrap(),
                IdentityComparison::Same
            ),
            "the recorded identity must not move"
        );
    }

    #[tokio::test]
    async fn identity_check_fails_closed_when_firstseen_persist_fails() {
        // Fresh source (FirstSeen): the identity read succeeds but the durable
        // write fails. The FirstSeen identity MUST be persisted before the stream
        // opens, so a persist failure fails closed here and no stream is ever
        // opened.
        let store =
            IdentityStore::new(Arc::new(IdentityStoreDown::write_only_down()));
        let result =
            verify_identity_before_connect(&pg_identity(99), &store, "src_new")
                .await;
        assert!(
            result.is_err(),
            "FirstSeen persist failure must fail closed before opening the stream"
        );
    }

    /// Either durable authority alone refuses another cluster, before
    /// anything is written: the lineage record (another cluster or a replaced
    /// database) and the identity store (another cluster).
    #[tokio::test]
    async fn another_cluster_is_refused_by_either_authority() {
        fn live(sysid: i64, dboid: u64) -> VerifiedPgLineage {
            VerifiedPgLineage {
                descriptor: LineageDescriptor::postgres(sysid as u64, dboid)
                    .unwrap(),
                identity: PostgresServerIdentity {
                    system_identifier: sysid,
                },
            }
        }
        let backend: ArcStorageBackend = Arc::new(MemoryStorageBackend::new());
        refuse_server_change(&backend, "acme", "src", &live(1, 5))
            .await
            .expect("nothing recorded: first use");
        storage::adapters::source_lineage::establish(
            &backend,
            "acme",
            "src",
            live(1, 5).descriptor,
        )
        .await
        .unwrap();
        refuse_server_change(&backend, "acme", "src", &live(1, 5))
            .await
            .expect("the same server");
        for other in [live(2, 5), live(1, 6)] {
            let r = refuse_server_change(&backend, "acme", "src", &other).await;
            assert!(is_cluster_refusal(&r), "{other:?} must be refused: {r:?}");
        }

        // No lineage record, only a recorded identity.
        let backend: ArcStorageBackend = Arc::new(MemoryStorageBackend::new());
        IdentityStore::new(Arc::clone(&backend))
            .store("src", &pg_identity(1))
            .await
            .unwrap();
        let r =
            refuse_server_change(&backend, "acme", "src", &live(2, 5)).await;
        assert!(is_cluster_refusal(&r), "{r:?}");
        refuse_server_change(&backend, "acme", "src", &live(1, 5))
            .await
            .expect("the recorded identity");
    }

    #[tokio::test]
    async fn identity_store_persist_failure_fails_closed() {
        // The persistence step after reconciliation (and the FirstSeen store at
        // startup) relies on IdentityStore::store surfacing backend errors. A
        // failed durable write must propagate, never be discarded.
        let store = IdentityStore::new(Arc::new(IdentityStoreDown::new()));
        let result = store.store("src1", &pg_identity(7)).await;
        assert!(
            result.is_err(),
            "a failed identity persist must propagate, not be swallowed"
        );
    }
}

#[cfg(test)]
mod pg_anchor_tests {
    use super::{Lsn, PgAnchor, PgOrder, postgres_continuity::Stamp};
    use crate::snapshot_driver::{SinkState, sink_state};

    fn stamp(transition: u64, timeline: u32) -> Stamp {
        Stamp {
            chain_id: "k".into(),
            transition,
            timeline,
        }
    }

    fn at(lsn: &str, s: Option<&Stamp>) -> PgAnchor {
        PgAnchor::new(Lsn::parse(lsn).unwrap(), s)
    }

    fn cdc(lsn: &str, s: &Stamp) -> Vec<u8> {
        format!(
            r#"{{"lsn":"{lsn}","tx_id":null{}}}"#,
            s.checkpoint_members()
        )
        .into_bytes()
    }

    #[test]
    fn an_anchor_reads_bare_or_stamped() {
        let bare: PgAnchor = serde_json::from_str(r#""0/500""#).unwrap();
        assert_eq!(bare, at("0/500", None));
        let stamped = at("0/500", Some(&stamp(1, 2)));
        let back: PgAnchor =
            serde_json::from_slice(&serde_json::to_vec(&stamped).unwrap())
                .unwrap();
        assert_eq!(back, stamped);
        assert!(
            serde_json::from_str::<PgAnchor>(r#"{"lsn":"0/1","x":1}"#).is_err()
        );
    }

    /// The completing position counts only at exactly the anchor's LSN and
    /// continuity stamp; a stream position counts only on that history.
    #[test]
    fn a_completion_is_bound_to_the_exact_anchor_and_stamp() {
        let s = stamp(1, 2);
        let a = at("0/500", Some(&s));
        let state = |raw: &[u8]| {
            sink_state(&PgOrder, Some(raw), "ch", 4, Some(&a), false)
        };
        assert_eq!(state(&a.completing("ch", 4)), SinkState::AtOrPast);
        assert_eq!(state(&a.completing("ch", 3)), SinkState::Behind);
        assert_eq!(state(&a.completing("other", 4)), SinkState::Foreign);
        assert_eq!(
            state(&at("0/501", Some(&s)).completing("ch", 4)),
            SinkState::Foreign,
            "another LSN"
        );
        assert_eq!(
            state(&at("0/500", Some(&stamp(2, 3))).completing("ch", 4)),
            SinkState::Foreign,
            "another continuity stamp"
        );
        assert_eq!(
            state(&at("0/500", None).completing("ch", 4)),
            SinkState::Foreign,
            "the stamp dropped"
        );
        assert_eq!(state(&cdc("0/600", &s)), SinkState::AtOrPast);
        assert_eq!(
            state(&cdc("0/700", &stamp(2, 3))),
            SinkState::AtOrPast,
            "a later proven transition of the chain"
        );
        let mut foreign = stamp(1, 2);
        foreign.chain_id = "other".into();
        assert_eq!(state(&cdc("0/600", &foreign)), SinkState::Foreign);
        assert_eq!(state(&cdc("0/400", &s)), SinkState::Behind);
        // #131: an unmarked position exactly at the anchor completed it.
        assert_eq!(state(&cdc("0/500", &s)), SinkState::AtOrPast);
    }
}

/// The per-table log streams PostgreSQL capture writes are the ones the
/// state store looks up without a capture index (its list names them).
#[cfg(test)]
mod short_capture_stream_tests {
    #[test]
    fn per_table_streams_are_on_the_store_list() {
        for ns in [
            storage::adapters::schema_registry::V1_NS,
            super::postgres_relation_binding::BINDING_NS,
            super::postgres_catalog_capture::ANNOTATION_NS,
        ] {
            assert!(
                storage::sqlite::SHORT_CAPTURE_STREAM_NAMESPACES.contains(&ns),
                "{ns} is not on the state store's per-table list"
            );
        }
    }
}

#[cfg(test)]
mod pg_job_order_tests {
    use super::compare_pg_stream_checkpoints as o;
    use deltaforge_core::CheckpointOrder::{After, Before, Equal};

    fn at(lsn: &str, job: Option<(u64, u64, bool)>) -> Vec<u8> {
        match job {
            None => format!(r#"{{"lsn":"{lsn}","tx_id":null}}"#),
            Some((id, seq, done)) => format!(
                r#"{{"lsn":"{lsn}","tx_id":null,"snapshot_job":{{"id":{id},"seq":{seq},"done":{done},"cursor":{{}}}}}}"#
            ),
        }
        .into_bytes()
    }

    /// At one stream position: an unmarked position (before the job), the
    /// job's chunks in publish order, its done mark, then a later job; the
    /// stream position decides first.
    #[test]
    fn job_positions_order_at_one_stream_position() {
        let plain = at("0/10", None);
        let c1 = at("0/10", Some((1, 1, false)));
        let c2 = at("0/10", Some((1, 2, false)));
        let done = at("0/10", Some((1, 2, true)));
        let next = at("0/10", Some((2, 1, false)));
        for (a, b) in [(&plain, &c1), (&c1, &c2), (&c2, &done), (&done, &next)]
        {
            assert_eq!(o(a, b), Before);
            assert_eq!(o(b, a), After);
        }
        assert_eq!(o(&c2, &at("0/10", Some((1, 2, false)))), Equal);
        assert_eq!(o(&done, &at("0/11", None)), Before);
        assert_eq!(o(&at("0/F", Some((9, 9, true))), &plain), Before);
    }
}
