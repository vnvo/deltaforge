use std::{
    collections::HashMap,
    sync::{Arc, atomic::AtomicBool},
    time::Duration,
};

use async_trait::async_trait;
use deltaforge_config::SnapshotMode;
use mysql_binlog_connector_rust::{
    binlog_client::BinlogClient, event::table_map_event::TableMapEvent,
};
use serde::{Deserialize, Serialize};
use storage::{ArcStorageBackend, DurableSchemaRegistry};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use checkpoints::{CheckpointStore, CheckpointStoreExt};
use common::{AllowList, RetryPolicy, pause_until_resumed};

use crate::gtid_set::GtidSet;
use crate::snapshot_generation::PersistedLineage;
use deltaforge_core::incident::{CauseCode, IncidentDraft, Retryability};
use deltaforge_core::{
    CaptureOrigin, CaptureStart, CheckpointOrder, Source, SourceError,
    SourceHandle, SourceItem, SourceResult,
};
mod mysql_errors;
pub use mysql_errors::{LoopControl, MySqlSourceError, MySqlSourceResult};

mod mysql_activation;
mod mysql_activation_window;
mod mysql_baseline;
mod mysql_behind_wait;
mod mysql_binlog_scan;
pub(crate) mod mysql_cache_cost;
mod mysql_cache_index;
mod mysql_checkpoint_lineage;
pub mod mysql_connections;
pub mod mysql_control;
pub(crate) mod mysql_ddl_attribution;
mod mysql_definitions;
mod mysql_failover_drift;
mod mysql_failure;
mod mysql_forward_proof;
pub(crate) mod mysql_helpers;
mod mysql_history;
mod mysql_jobs;
pub(crate) mod mysql_online;
mod mysql_proof_scanner;
mod mysql_proven_index;
mod mysql_read_ahead;
pub(crate) mod mysql_selection;
mod mysql_session;
pub(crate) mod mysql_signal;
pub(crate) mod mysql_signature;
pub(crate) mod mysql_tls;

/// The `mysql_async` options for a MySQL DSN with its TLS settings
/// (`ssl-mode`, `ssl-ca`, `ssl-cert`, `ssl-key`) applied: how every MySQL
/// connection of this crate is built, for callers that open their own.
pub fn connect_opts(dsn: &str) -> Result<mysql_async::Opts, String> {
    mysql_tls::opts(dsn)
}
mod mysql_window_budget;
mod mysql_window_speculation;
use mysql_helpers::{checkpoint_lineage, prepare_client};

pub mod mysql_decode;
pub(crate) mod mysql_decode_pool;
mod mysql_json_diff;
pub mod mysql_jsonb;

pub(crate) mod mysql_schema_loader;
pub(crate) use mysql_activation::ACTIVATION_NS as ACTIVATION_NS_NAME;
pub(crate) use mysql_history::{
    TIMELINE_MAX_BYTES, TooLarge as TimelineTooLarge,
};
pub use mysql_schema_loader::{LoadedSchema, MySqlSchemaLoader};
#[doc(hidden)]
pub use mysql_selection::{CacheProbe, ProbeMix};
pub(crate) use mysql_window_budget::Invalid as WindowInvalid;

pub mod mysql_rotation;

pub(crate) mod mysql_event;

pub mod mysql_event_id;
use mysql_event::*;
pub use mysql_event_id::mysql_row_event_id;

pub mod mysql_identity;
pub use mysql_identity::{
    MysqlIdentityError, mysql_identity_cell, mysql_identity_kind,
};

mod mysql_table_schema;
use crate::mysql::mysql_control::Class;
use crate::mysql::mysql_helpers::{Opened, connect_binlog_with_retries};
use crate::mysql::mysql_session::SessionError;
pub use mysql_table_schema::{MySqlColumn, MySqlTableSchema};

pub mod mysql_snapshot;
pub use mysql_snapshot::{MysqlSnapshotProgress, progress_key};

pub mod mysql_health;

use crate::failover::identity::{
    IdentityComparison, IdentityStore, ServerIdentity,
};
use crate::failover::reconciler::{ReconcileInput, SchemaReconciler};
use crate::mysql::mysql_health::{
    PositionReachability, check_position_reachability_on,
};
use crate::registry_scope::{
    ScopeChange, SharedRegistryScope, establish_scope, previous_scope,
};
use crate::snapshot_jobs::JobMark;
use storage::adapters::LineageDescriptor;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(into = "MySqlCheckpointWire", try_from = "MySqlCheckpointWire")]
pub struct MySqlCheckpoint {
    pub file: String,
    pub pos: u64,
    /// GTID mode: the exact executed set (see [`crate::gtid_set`]). Stored
    /// with `gtid_format` [`GTID_FORMAT`]; a stored GTID set without it was
    /// written by an earlier version that could over-claim, and is refused.
    pub gtid_set: Option<String>,
    /// Verified registry lineage hash of the server this position belongs to
    /// (MySQL `server_uuid`). `None` only in checkpoints written before
    /// lineage was recorded; see [`compare_mysql_checkpoints`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lineage: Option<String>,
    /// Set (to the generation) only on the checkpoint of the boundary that
    /// completes a snapshot, at its anchor: proof that the sinks committed the
    /// whole snapshot. A checkpoint at the anchor without it was written
    /// before the proof existed and proves nothing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_completed: Option<u64>,
    /// With `snapshot_completed`: the snapshot chain of the completed
    /// generation (absent on completions written before chains).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_chain: Option<String>,
    /// The last commit version given at this position (see
    /// `deltaforge_core::VersionClock`): a resume continues after it, so
    /// every event gets the version it got before.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit_version: Option<u64>,
}

/// The format of a stored MySQL GTID set. Format 2 sets are exact. Earlier
/// versions merged each new GTID into the set by extending its first
/// interval, so a set with a gap (`u:1-8:13`) was stored as `u:1-13`,
/// claiming transactions the server had not executed; resuming from it
/// skips them when they are committed later. Such a set cannot be repaired
/// from the server later (once the gap fills it is indistinguishable from a
/// contiguous one), so it is refused.
pub const GTID_FORMAT: u16 = 2;

/// [`MySqlCheckpoint`] as stored: the GTID set carries its format.
#[derive(Serialize, Deserialize)]
struct MySqlCheckpointWire {
    file: String,
    pos: u64,
    gtid_set: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    gtid_format: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    lineage: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    snapshot_completed: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    snapshot_chain: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    commit_version: Option<u64>,
}

impl From<MySqlCheckpoint> for MySqlCheckpointWire {
    fn from(c: MySqlCheckpoint) -> Self {
        Self {
            gtid_format: c.gtid_set.is_some().then_some(GTID_FORMAT),
            file: c.file,
            pos: c.pos,
            gtid_set: c.gtid_set,
            lineage: c.lineage,
            snapshot_completed: c.snapshot_completed,
            snapshot_chain: c.snapshot_chain,
            commit_version: c.commit_version,
        }
    }
}

impl TryFrom<MySqlCheckpointWire> for MySqlCheckpoint {
    type Error = String;

    fn try_from(w: MySqlCheckpointWire) -> Result<Self, String> {
        if let Some(g) = &w.gtid_set {
            if w.gtid_format != Some(GTID_FORMAT) {
                return Err(format!(
                    "MySQL checkpoint GTID set {g:?} was written before exact \
                     GTID sets (format {GTID_FORMAT}, found {:?}): it may \
                     claim transactions the server had not executed, so \
                     resuming from it could skip rows. Configure the \
                     source under a new source id to start it again with a \
                     snapshot",
                    w.gtid_format
                ));
            }
            if crate::gtid_set::GtidSet::parse(g).is_none() {
                return Err(format!(
                    "unparseable MySQL checkpoint GTID set {g:?}"
                ));
            }
        }
        Ok(Self {
            file: w.file,
            pos: w.pos,
            gtid_set: w.gtid_set,
            lineage: w.lineage,
            snapshot_completed: w.snapshot_completed,
            snapshot_chain: w.snapshot_chain,
            commit_version: w.commit_version,
        })
    }
}

/// A resume position read from the checkpoint store.
#[derive(Debug, Clone)]
pub(crate) enum MyResumePosition {
    /// A snapshot no sink acknowledged as complete, or a sink's start of a
    /// snapshot generation: not a stream position.
    Snapshot,
    /// A stream position (CDC, or the completing snapshot boundary).
    Stream(MySqlCheckpoint),
}

/// Classify stored checkpoint bytes; anything else fails closed.
pub(crate) fn classify_mysql_checkpoint(
    raw: &[u8],
) -> Result<MyResumePosition, String> {
    match crate::snapshot_position::classify::<MySqlCheckpoint>(raw)? {
        crate::snapshot_position::Classified::Incomplete(_)
        | crate::snapshot_position::Classified::Adopted(_)
        | crate::snapshot_position::Classified::Progress(_) => {
            return Ok(MyResumePosition::Snapshot);
        }
        crate::snapshot_position::Classified::Stream => {}
    }
    serde_json::from_slice::<MySqlCheckpoint>(raw)
        .map(MyResumePosition::Stream)
        .map_err(|e| format!("unrecognised checkpoint: {e}"))
}

/// Whether `resume` proves the sinks committed the snapshot `progress`
/// records: either its completing checkpoint (marked with that snapshot's
/// generation, exactly at its anchor), or an unmarked stream position the
/// comparator orders strictly after the anchor. A missing or unreadable
/// anchor, another generation, or a position at, before or incomparable with
/// the anchor proves nothing.

#[derive(Debug, Clone)]
pub struct MySqlSource {
    pub id: String,
    /// Protected connection DSN (redacted `Debug`, no serialization). Built at
    /// startup from inline config or resolved secret references.
    pub dsn: crate::credentials::ProtectedDsn,
    pub tables: Vec<String>,
    pub tenant: String,
    pub pipeline: String,
    pub registry: Arc<DurableSchemaRegistry>,
    /// Verified-lineage scope shared with the pipeline's schema loaders. The
    /// source establishes it before any registry access.
    pub registry_scope: crate::registry_scope::SharedRegistryScope,
    pub backend: ArcStorageBackend,
    pub outbox_tables: AllowList,
    /// The type-mapping version stamped on every event this source emits.
    pub type_mapping: deltaforge_core::TypeMapping,
    pub snapshot_cfg: deltaforge_config::SnapshotCfg,
    pub on_schema_drift: deltaforge_config::OnSchemaDrift,
    /// Per-table options (identity_columns, assume_unique), keyed by
    /// fully-qualified `db.table`.
    pub table_options:
        std::collections::BTreeMap<String, deltaforge_config::TableOptions>,
    /// Controlled credential-rotation spec, when configured and file-backed.
    /// `None` disables rotation for this source. Requires GTID mode.
    pub rotation: Option<Arc<crate::rotation_manager::RotationSpec>>,
    /// The commit policy and sink cohort a snapshot generation freezes, set
    /// by the runner before the source runs.
    pub snapshot_cohort: crate::SnapshotCohortSlot,
    /// Schema-proof bounds: the activation window and the binlog seek.
    pub proofs: deltaforge_config::MysqlProofCfg,
    /// Threads that decode row images off the source task (`None`: derived
    /// from the cores, `Some(0)`: decoded on the source task).
    pub decode_workers: Option<usize>,
    /// The selection cache's byte bound (`None`: the default).
    pub selection_cache_bytes: Option<u64>,
}

pub(crate) const HEARTBEAT_INTERVAL_SECS: u64 = 15;
pub(crate) const READ_TIMEOUT: u64 = 90;

pub(crate) struct RunCtx {
    /// The signal table and this source's table jobs (`None`: no signals,
    /// as in tests).
    signals: Option<mysql_signal::Signals>,
    source_id: String,
    pipeline: String,
    /// `deltaforge_source_events_total` handles, labelled by the pipeline's
    /// per-table label policy.
    event_counters: crate::event_counters::EventCounters,
    tenant: String,
    dsn: crate::credentials::SharedDsn,
    /// The run's capture context: the same DSN and the run's stop.
    capture: mysql_binlog_scan::CaptureCtx,
    #[allow(dead_code)]
    host: String,
    default_db: String,
    server_id: u64,
    tx: deltaforge_core::SourceTx,
    chkpt: Arc<dyn CheckpointStore>,
    cancel: CancellationToken,
    paused: Arc<AtomicBool>,
    pause_notify: Arc<Notify>,
    schema: MySqlSchemaLoader,
    allow: AllowList,
    retry: RetryPolicy,
    inactivity: Duration,
    /// The table maps of the transaction being dispatched, by table id:
    /// cleared at its commit boundary and when a stream is reopened (see
    /// `mysql_event::handle_table_map`).
    table_map: HashMap<u64, Arc<TableMapEvent>>,
    /// The stream parser's installed-table-map count last exported
    /// (`deltaforge_mysql_table_maps_installed_total{map="parser"}`).
    parser_table_maps_installed: u64,
    /// The source's fixed-label metric handles.
    meters: mysql_event::SourceMeters,
    /// What the read loop emitted and has not sent yet
    /// (see [`mysql_event::Outbox`]).
    outbox: mysql_event::Outbox,
    last_file: String,
    last_pos: u64,
    /// The executed set through the last proven transaction boundary (GTID
    /// mode): exact, holding only transactions seen or resumed past.
    last_gtid: Option<GtidSet>,
    /// The current transaction's exact GTID (`uuid:gno`), captured from the GTID
    /// event before it is merged into `last_gtid`'s accumulated executed set.
    /// Used as the immutable per-event identity coordinate.
    current_gtid: Option<String>,
    /// The commit versions of the stream's transactions (see
    /// `deltaforge_core::VersionClock`), continued from the start
    /// checkpoint.
    version_clock: deltaforge_core::VersionClock,
    /// The clock's last version before the open transaction: a checkpoint
    /// inside it carries this, so a resume gives the transaction its
    /// version again.
    version_before_tx: Option<u64>,
    /// The open transaction's commit version.
    tx_version: Option<u64>,
    /// Whether the current GTID transaction has entered an explicit `BEGIN` block
    /// (multi-event transaction ending in `Xid`/`COMMIT`/`ROLLBACK`). A GTID-backed
    /// autocommit statement (DDL, `FLUSH`, ...) never sets this, so it is its own
    /// single-statement transaction closed by its `QueryEvent`. Used to tell a
    /// control statement inside a transaction (e.g. `SAVEPOINT`) from a standalone
    /// autocommit statement.
    in_explicit_txn: bool,
    /// DDL message ordinal: reset per transaction (GTID / BEGIN), incremented
    /// **before filtering** for each DDL so a skipped DDL never renumbers a
    /// retained one.
    message_ordinal: u32,
    /// QueryEvent ordinal within the current GTID transaction (reset at each
    /// GTID, incremented for every QueryEvent): the event identity of the
    /// activation records a statement establishes, as the binlog scanner
    /// numbers them.
    query_ordinal: u32,
    /// Ordinal of the current rows event among its transaction's rows events
    /// (every table, before filtering; nested order in a compressed
    /// transaction). 0 before the first.
    rows_ordinal: u32,
    /// The server's `lower_case_table_names` (read at startup on a verified
    /// connection): how DDL table names map to registry keys.
    lower_case_table_names: u8,
    /// The version of the server that wrote the binlog being read (its
    /// format description), which evaluated the statements' versioned
    /// executable comments. `None` until a format description is read.
    binlog_server_version: Option<u32>,
    /// Evaluation position of rows (spec 7.3): the executed state immediately
    /// before the current transaction - the stream position after the last
    /// commit boundary (or the position the stream (re)started from).
    /// Held with its GTID set, so the rows' selection never parses it.
    txn_eval: Option<Arc<crate::durable_checkpoint::ParsedPos>>,
    /// The same position as binlog coordinates (lineage left unset): where a
    /// lazy baseline's scan starts.
    txn_eval_cp: Option<MySqlCheckpoint>,
    /// The last checkpoint built (rows and commits): a transaction's rows
    /// share the bytes its predecessor's commit built.
    checkpoint_memo: mysql_helpers::CheckpointMemo,
    /// The GTID commit watermarks of [`Self::durable_lineage`].
    gtid_watermarks: crate::durable_checkpoint::GtidCommitWatermarks,
    /// Each table's registry and backend keys under the current scope.
    table_keys: mysql_selection::TableKeys,
    /// GTID mode: the physical start of the current transaction (its GTID
    /// event), the first transaction after `txn_eval_cp`, observed on this
    /// stream (a stream anchor, `docs/design/mysql-proof-seek.md`). Its
    /// identity is the run's verified lineage, filled in when it is used;
    /// it lives only while its transaction is open.
    txn_anchor: Option<mysql_binlog_scan::Anchor>,
    /// Where the last positioned event started (`next_event_position -
    /// event_length`).
    last_event_start: u64,
    /// Events an activation window read ahead, dispatched before the
    /// stream is read again (`mysql_activation_window`).
    lookahead: std::collections::VecDeque<(
        mysql_binlog_connector_rust::event::event_header::EventHeader,
        mysql_binlog_connector_rust::event::event_data::EventData,
    )>,
    /// Events read from the stream while a window was admitted, with when
    /// each was received; read before the stream is read again
    /// (`mysql_activation_window`).
    prefetched: std::collections::VecDeque<mysql_window_speculation::Held>,
    /// The next held event's sequence number (from 1).
    next_held_seq: u64,
    /// The held sequence number of the event `read_next_event` last
    /// returned (0: read from the stream).
    last_seq: u64,
    /// The speculative windows, in stream order, while their heads are
    /// still ahead (`mysql_window_speculation`).
    pending: std::collections::VecDeque<mysql_window_speculation::Pending>,
    /// The next activation window's number (reservations name windows).
    next_window_id: u64,
    /// Windows committed so far (the proof trace's window numbers).
    window_seq: u64,
    /// While the proof trace is on: each table of the last committed window
    /// whose first row is not yet handed on, with its window and admission
    /// rank (measurement only; empty otherwise).
    release_watch: HashMap<(String, String), (u64, usize)>,
    /// The read error that ended a prefetch: raised where the stream is
    /// read next, once `prefetched` is empty.
    prefetch_error:
        Option<mysql_binlog_connector_rust::binlog_error::BinlogError>,
    /// When the event `read_next_event` last returned was received.
    last_received: std::time::Instant,
    /// Proofs an activation window prepared, by table, consumed by the lazy
    /// baseline of the table's rows.
    prepared: HashMap<(String, String), mysql_activation_window::Prepared>,
    /// Tables an activation window deferred because its capture started
    /// before their rows: the rows' start, and whether a later window's
    /// wait (`mysql_behind_wait`) has since seen the server's position
    /// cover it.
    behind_capture: HashMap<(String, String), (MySqlCheckpoint, bool)>,
    /// Schema-proof bounds.
    proofs: deltaforge_config::MysqlProofCfg,
    /// The source's shared proof scanner (`mysql_proof_scanner`), shared
    /// with a speculative window's capture task.
    proof_scanner: Arc<mysql_proof_scanner::ProofScanner>,
    /// Validated activation timelines and row-time selections.
    selection: mysql_selection::Caches,
    /// The current lineage's failover anchor (`Some(None)`: not entered by
    /// a failover; `None`: not loaded yet).
    failover: Option<Option<Arc<mysql_failover_drift::FailoverAnchor>>>,
    /// Tables whose failover drift check completed in this run.
    drift_checked: std::collections::HashSet<String>,
    /// Resolves this source's schema-drift incidents as tables are accepted.
    drift_resolver: crate::incident_drafts::DriftResolver,
    /// The pipeline's incidents: a retried resume-position check is reported
    /// here while it retries.
    incidents: storage::adapters::incidents::IncidentStore,
    /// Original checkpoint position, preserved even after a pre-connect failover
    /// adjustment clears last_gtid/last_file. Used by check_position_reachability
    /// to verify whether A's position actually exists on B.
    checkpoint_gtid: Option<String>,
    checkpoint_file: String,
    outbox_tables: AllowList,
    /// The type-mapping version stamped on every event.
    type_mapping: deltaforge_core::TypeMapping,
    identity_store: IdentityStore,
    reconciler: SchemaReconciler,
    /// Verified-lineage registry scope (shared with the pipeline's loaders).
    registry_scope: SharedRegistryScope,
    /// Backend holding the durable source-lineage record.
    registry_backend: ArcStorageBackend,
    on_schema_drift: deltaforge_config::OnSchemaDrift,
    /// Frozen source lineage captured once at startup, for durable CDC
    /// watermarks. `None` if lineage could not be resolved (durable mode then
    /// fails closed at the sink; non-durable pipelines are unaffected).
    durable_lineage: Option<PersistedLineage>,
    /// The online snapshot copy running, if any (`mysql_online`).
    chunked: Option<Box<mysql_online::ChunkDriver>>,
}

/// A table of the snapshot plan: its identity column names (in identity
/// order).
pub(crate) type MyPlannedTable =
    crate::snapshot_plan::PlannedTable<Vec<String>>;

/// What the preparation pass needs to apply the failover drift policy.
struct DriftCheck<'a> {
    anchor: &'a mysql_failover_drift::FailoverAnchor,
    env: mysql_failover_drift::DriftEnv<'a>,
}

/// The snapshot connections a MySQL generation cannot start without: the
/// read-lock connection (catalog, anchor), the guard's session and one
/// worker.
const MY_BASE_SNAPSHOT_CONNECTIONS: u32 = 3;

/// A failure as the source's error: a typed one (another server, a missing
/// privilege, an incompatible setting) as it is, anything else with
/// `context`.
fn typed(e: anyhow::Error, context: &'static str) -> SourceError {
    e.downcast::<SourceError>()
        .unwrap_or_else(|e| SourceError::Other(e.context(context)))
}

/// A control record's anchor as a MySQL anchor.
fn my_anchor_of(
    a: &crate::snapshot_queue::EngineAnchor,
) -> Option<MySqlCheckpoint> {
    match a {
        crate::snapshot_queue::EngineAnchor::Mysql {
            file,
            pos,
            gtid_set,
            lineage,
            commit_version,
        } => Some(MySqlCheckpoint {
            file: file.clone(),
            pos: *pos,
            gtid_set: gtid_set.clone(),
            lineage: lineage.clone(),
            snapshot_completed: None,
            snapshot_chain: None,
            commit_version: *commit_version,
        }),
        crate::snapshot_queue::EngineAnchor::Postgres { .. }
        | crate::snapshot_queue::EngineAnchor::Mariadb { .. }
        | crate::snapshot_queue::EngineAnchor::Mongodb { .. } => None,
    }
}

/// What a MySQL generation start or completion check reads.
type MyGenerationInputs = crate::snapshot_driver::GenerationInputs<MyOrder>;

/// What a start decided for the snapshot (design section 4).
enum MyStart {
    /// Stream; `completed_anchor` is the anchor of the completed generation
    /// (the stream starts there when no sink holds a stream position yet).
    Stream {
        completed_anchor: Option<MySqlCheckpoint>,
    },
    /// Run this generation (allocated, its start barrier pending).
    Generation {
        version: u64,
        control: Box<crate::snapshot_queue::GenerationControl>,
    },
    /// Resume this online generation (another run's) where its sinks are.
    Resume {
        version: u64,
        control: Box<crate::snapshot_queue::GenerationControl>,
    },
}

/// A generation this start ran: where the stream starts, and the plan
/// whose tables are proven at the anchor before completion is watched.
struct MyGenerationRun {
    anchor: MySqlCheckpoint,
    generation: u64,
    /// The run that owns the generation, and its publisher: the rows are
    /// recorded produced and the terminal barrier sent only once every
    /// final check passed, the anchor baselines included
    /// ([`MySqlSource::finish_generation`]).
    run: String,
    publisher: Arc<crate::snapshot_publish::GenerationPublisher>,
}

impl MySqlSource {
    fn incidents(&self) -> storage::adapters::incidents::IncidentStore {
        storage::adapters::incidents::IncidentStore::new(
            Arc::clone(&self.backend),
            &self.pipeline,
        )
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
            "mysql",
            &self.tables,
        )
        .finish()
        .as_str()
        .to_string()
    }

    /// Decide what this start does about the snapshot (design section 4).
    async fn decide_snapshot(
        &self,
        chkpt_store: &Arc<dyn CheckpointStore>,
        lineage: PersistedLineage,
    ) -> SourceResult<(MyStart, Option<MyGenerationInputs>)> {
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
                    MyStart::Stream {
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
        let inputs = MyGenerationInputs {
            queue,
            checkpoints: Arc::clone(chkpt_store),
            source_id: self.id.clone(),
            lineage,
            fingerprint: self.config_fingerprint(),
            policy: crate::snapshot_queue::PolicySnapshot::from(&cohort),
            mode: self.snapshot_cfg.mode.clone(),
            engine: MyOrder,
            anchor_of: my_anchor_of,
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
                MyStart::Stream {
                    completed_anchor: completed
                        .as_ref()
                        .and_then(|c| c.anchor.as_ref())
                        .and_then(my_anchor_of),
                }
            }
            crate::snapshot_driver::Decided::Generation {
                version,
                control,
            } => {
                // The lineage was captured at startup, not by the snapshot.
                crate::snapshot_probe::record_fixed(
                    crate::snapshot_probe::FixedOp::GenerationAllocation,
                );
                MyStart::Generation {
                    version,
                    control: Box::new(control),
                }
            }
            crate::snapshot_driver::Decided::Resume { version, control } => {
                MyStart::Resume {
                    version,
                    control: Box::new(control),
                }
            }
        };
        Ok((start, Some(inputs)))
    }

    /// A table's plan item from its loaded schema: identity resolved, its
    /// types checked (keyless tables or unsupported identity types fail).
    fn plan_item(
        &self,
        db: String,
        table: String,
        loaded: &LoadedSchema,
    ) -> SourceResult<crate::snapshot_queue::PlanItem> {
        use crate::identity_resolution::{
            IdentitySchemaView, resolve_identity,
        };
        let schema = &loaded.schema;
        let col_names: Vec<String> =
            schema.columns.iter().map(|c| c.name.clone()).collect();
        let fqn = format!("{db}.{table}");
        let opts = self.table_options.get(&fqn);
        let view = IdentitySchemaView {
            columns: &col_names,
            primary_key: &schema.primary_key,
            unique_constraints: &[],
        };
        let resolved = resolve_identity(
            &db,
            &table,
            &view,
            opts.and_then(|o| o.identity_columns.as_deref()),
            opts.map(|o| o.assume_unique).unwrap_or(false),
        )
        .map_err(|e| SourceError::Other(anyhow::anyhow!(e)))?;
        for name in &resolved.columns {
            let col = schema.column(name).ok_or_else(|| {
                SourceError::Other(anyhow::anyhow!(
                    "identity column {name:?} vanished from schema"
                ))
            })?;
            mysql_identity_kind(col)
                .map_err(|e| SourceError::Other(anyhow::anyhow!(e)))?;
        }
        Ok(crate::snapshot_queue::PlanItem {
            item_format: crate::snapshot_queue::ITEM_FORMAT,
            qualifier: db,
            table,
            identity: serde_json::to_value(&resolved.columns)
                .map_err(|e| SourceError::Other(e.into()))?,
            cursor_kind: mysql_snapshot::mysql_cursor_kind(schema),
            schema_version: loaded.registry_version as u64,
            signature: mysql_snapshot::mysql_schema_signature(schema),
            carried: false,
        })
    }

    /// Discover the tables to copy (keyset pages of the catalog, filtered by
    /// the CDC matcher) and prepare each exactly once - after a failover its
    /// drift policy first (before its schema is loaded or registered), then
    /// one schema resolution, identity resolution and type validation, cursor
    /// kind - and store it as an immutable plan item of `control`'s
    /// generation, page by page: the plan is never resident in full. Keyless
    /// tables or unsupported identity types fail here, before any row. The
    /// plan bounds are checked as it grows (design section 9).
    async fn plan_generation(
        &self,
        loader: &MySqlSchemaLoader,
        drift: Option<&DriftCheck<'_>>,
        version: u64,
        control: &crate::snapshot_queue::GenerationControl,
    ) -> SourceResult<crate::snapshot_queue::PlanSummary> {
        use crate::snapshot_driver::incidents as drafts;

        let queue = self.queue();
        let started = std::time::Instant::now();
        let fetches_before = loader.live_fetch_count();
        let mut conn = loader.discovery_conn().await?;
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
            let rows = mysql_schema_loader::discovery_page(
                &mut conn,
                &self.tables,
                discovery.after(),
                discovery.page_size(),
            )
            .await?;
            crate::snapshot_probe::record_discovery_time(t.elapsed());
            let page = discovery.accept(rows)?;
            crate::snapshot_probe::after_discovery_page().await;
            if let Some(d) = drift {
                // Batched: one capture and scan of (F, S] per chunk, one
                // atomic commit of its outcomes.
                mysql_failover_drift::check_snapshot_tables(
                    &d.env,
                    d.anchor,
                    &page,
                    self.proofs.capture_wait_secs,
                )
                .await?;
            }
            loader.warm_from_registry(&page).await?;
            // The page's schemas: one batched catalog read and grouped
            // registrations for those the registry did not have.
            let all_loaded = loader.load_schemas(&page).await?;
            for ((db, table), loaded) in page.into_iter().zip(all_loaded) {
                let item = self.plan_item(db, table, &loaded)?;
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
        drop(conn);
        loader.check_binlog_row_image().await?;
        crate::snapshot_probe::record_fixed(
            crate::snapshot_probe::FixedOp::RowImageCheck,
        );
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

    /// The preflight over the plan (design section 9): server settings, and
    /// the size and storage engine of every planned table, page by page.
    /// Returns the server's binlog retention, when it expires binlogs.
    async fn preflight_plan(
        &self,
        server_uuid: &str,
        generation: u64,
        tables: u64,
    ) -> SourceResult<Option<u64>> {
        let control = self.control_pool();
        let mut report = mysql_health::run_preflight_verified(
            &control,
            self.dsn.expose(),
            server_uuid,
            &[] as &[(&str, &str)],
            self.snapshot_cfg.max_parallel_tables,
        )
        .await
        .map_err(|e| typed(e, "snapshot preflight"))?;
        let mut conn = control_conn(
            &control,
            Class::Health,
            self.dsn.expose(),
            server_uuid,
        )
        .await
        .map_err(|e| e.into_source_error(server_uuid))?;
        let mut plan = mysql_snapshot::PlanPages::new(
            self.queue(),
            generation,
            self.snapshot_cfg.discovery_page_size,
        );
        let (mut total, mut page) = (0u64, Vec::new());
        loop {
            let next = plan.next().await.map_err(SourceError::Other)?;
            if let Some(t) = &next {
                page.push((t.qualifier.clone(), t.table.clone()));
            }
            if page.len() >= 1_000 || (next.is_none() && !page.is_empty()) {
                total += mysql_health::size_and_engines(
                    &mut conn,
                    &page,
                    &mut report,
                )
                .await;
                page.clear();
            }
            if next.is_none() {
                break;
            }
        }
        conn.release().await;
        report.apply_size_estimate(
            total,
            tables as usize,
            self.snapshot_cfg.max_parallel_tables,
        );
        crate::snapshot_probe::record_fixed(
            crate::snapshot_probe::FixedOp::Preflight,
        );
        report.emit(&self.id, tables as usize);
        let retention = report.retention_secs;
        if !report.hard_errors.is_empty() {
            let details = report.hard_errors.join("; ");
            return Err(SourceError::Incompatible {
                details: details.into(),
            });
        }
        Ok(retention)
    }

    /// After a failure of a running generation: when the control record no
    /// longer shows this run's generation, another process took over, and
    /// this one stops (a non-blocking `concurrent_owner` incident; the
    /// current owner's control record is never written).
    async fn concurrent_owner(
        &self,
        generation: u64,
        run: &str,
    ) -> Option<SourceError> {
        crate::snapshot_driver::owner_lost(
            &self.queue(),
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

    /// What this source's legacy snapshot progress proves (design section
    /// 10, the #131 rules), read only when the control record is a legacy
    /// one: its anchor (in the verified lineage, which the startup
    /// reconciliation already adopted pre-lineage checkpoints into) and the
    /// generation its completion mark names. A malformed anchor proves
    /// nothing; a corrupt record is refused, untouched.
    async fn legacy_proof(
        &self,
        chkpt_store: &Arc<dyn CheckpointStore>,
    ) -> SourceResult<
        Option<crate::snapshot_driver::LegacyProof<MySqlCheckpoint>>,
    > {
        use crate::snapshot_driver::LegacyProof;
        let legacy = matches!(
            self.queue().read().await,
            Ok(Some(crate::snapshot_queue::Stored::Legacy { .. }))
        );
        if !legacy {
            return Ok(None);
        }
        let progress = match mysql_snapshot::load_snapshot_progress(
            chkpt_store.as_ref(),
            &self.id,
        )
        .await
        {
            Ok(p) => p,
            Err(e) => {
                return Ok(Some(LegacyProof {
                    refused: Some(format!("{e:#}")),
                    ..Default::default()
                }));
            }
        };
        if progress.start_position.is_empty() {
            return Ok(Some(LegacyProof {
                unproven: Some("its progress records no anchor".into()),
                ..Default::default()
            }));
        }
        let mut anchor: MySqlCheckpoint =
            match serde_json::from_str(&progress.start_position) {
                Ok(a) => a,
                Err(e) => {
                    return Ok(Some(LegacyProof {
                        unproven: Some(format!(
                            "its recorded anchor is malformed: {e}"
                        )),
                        ..Default::default()
                    }));
                }
            };
        if anchor.lineage.is_none() {
            anchor.lineage = checkpoint_lineage(&self.registry_scope);
        }
        Ok(Some(LegacyProof {
            anchor: Some((
                anchor.clone(),
                crate::snapshot_queue::EngineAnchor::Mysql {
                    file: anchor.file,
                    pos: anchor.pos,
                    gtid_set: anchor.gtid_set,
                    lineage: anchor.lineage,
                    commit_version: anchor.commit_version,
                },
            )),
            mark_generation: (progress.generation != 0)
                .then_some(progress.generation),
            ..Default::default()
        }))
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
                .delete(&mysql_snapshot::progress_key(&self.id))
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
    /// connections, the plan, the preflight, the anchor (the plan verified
    /// and proven unmoved, every worker's consistent snapshot opened after
    /// its position, no lock), the start barrier, the copy, the final check,
    /// `rows_produced` and the terminal barrier. Returns the anchor, where
    /// the stream starts.
    #[allow(clippy::too_many_arguments)]
    async fn run_generation(
        &self,
        version: u64,
        control: crate::snapshot_queue::GenerationControl,
        inputs: &MyGenerationInputs,
        loader: &MySqlSchemaLoader,
        drift: Option<&DriftCheck<'_>>,
        server_uuid: &str,
        tx: &deltaforge_core::SourceTx,
        cancel: &CancellationToken,
    ) -> SourceResult<MyGenerationRun> {
        use crate::snapshot_permits::{SnapshotPermits, global_cap, validate};
        let other = |e: anyhow::Error| SourceError::Other(e);
        let queue = &inputs.queue;
        let run = format!("{:032x}", rand::random::<u128>());
        let t0 = std::time::Instant::now();

        // 1. The snapshot's connections, before any catalog session, lock or
        // anchor; cancellable while queued. Extra workers only when free now.
        let cfg = &self.snapshot_cfg;
        let source_cap = cfg.snapshot_connection_cap();
        let most =
            u32::try_from(cfg.max_parallel_tables.max(1).saturating_add(2))
                .unwrap_or(u32::MAX);
        validate(global_cap(), source_cap, MY_BASE_SNAPSHOT_CONNECTIONS, most)
            .map_err(|e| SourceError::Incompatible {
                details: format!("source {}: {e}", self.id).into(),
            })?;
        let permits = SnapshotPermits::acquire(
            &self.pipeline,
            source_cap,
            MY_BASE_SNAPSHOT_CONNECTIONS,
            cancel,
        )
        .await
        .map_err(|_| SourceError::Cancelled)?;

        // 2. The plan, page by page, and the preflight over it.
        let plan = self
            .plan_generation(loader, drift, version, &control)
            .await?;
        let retention = self
            .preflight_plan(server_uuid, control.generation, plan.items)
            .await?
            .map(Duration::from_secs);
        let mut extras = Vec::new();
        while extras.len() + 1 < cfg.max_parallel_tables.max(1)
            && (extras.len() as u64 + 1) < plan.items.max(1)
        {
            match permits.try_extra() {
                Some(p) => extras.push(p),
                None => break,
            }
        }
        let workers = 1 + extras.len();

        // 3. The anchor, without any lock on the source: the plan verified
        // live and proven unmoved from the binlog, the position E0, every
        // worker's consistent snapshot opened after it.
        crate::snapshot_probe::before_anchor().await;
        let lineage_hash = checkpoint_lineage(&self.registry_scope)
            .ok_or_else(|| SourceError::Lineage {
                details: "no registry lineage for the snapshot anchor".into(),
            })?;
        let (worker_conns, mut position) = mysql_snapshot::acquire_anchor(
            &self.id,
            self.dsn.expose(),
            server_uuid,
            &lineage_hash,
            &self.tables,
            workers,
            Duration::from_secs(cfg.anchor_timeout_secs.max(1)),
            || mysql_snapshot::PlanCheck {
                patterns: &self.tables,
                page_size: cfg.discovery_page_size,
                expected: mysql_snapshot::PlanPages::new(
                    queue.clone(),
                    control.generation,
                    cfg.discovery_page_size,
                ),
            },
        )
        .await
        .map_err(|e| {
            e.downcast::<SourceError>().unwrap_or_else(|e| {
                other(e.context("acquire the snapshot anchor"))
            })
        })?;
        crate::snapshot_probe::record_fixed(
            crate::snapshot_probe::FixedOp::Anchor,
        );
        position.lineage = checkpoint_lineage(&self.registry_scope);
        // A generation holding its sinks' floor starts its stream there, so
        // a change after it (a delete above all) reaches them after the
        // copy; the views stay at E0. The server must still have every
        // transaction after the floor, or the generation blocks.
        if let Some(floor) = control.floor.as_ref().and_then(my_anchor_of) {
            position = self
                .hold_floor(
                    server_uuid,
                    queue,
                    version,
                    &control,
                    floor,
                    &position,
                )
                .await?;
        }
        // The rows' commit version: after the floor's (a generation that
        // holds its sinks' floor), else the current time.
        // After every version already written (a clock that went back must
        // not give the rows a lower one), and after a held floor's.
        let written = crate::stored_commit_version(
            inputs.checkpoints.as_ref(),
            &inputs.source_id,
            "mysql",
        )
        .await
        .map_err(SourceError::Other)?;
        position.commit_version =
            Some(anchor_version(position.commit_version.max(written)));
        crate::snapshot_probe::record_phase(
            crate::snapshot_probe::Phase::PreflightAnchor,
            t0.elapsed(),
        );

        // 4. Seal the plan, record the anchor and this run as the owner.
        let (version, control) = queue
            .seal_and_run(
                version,
                &control,
                plan,
                crate::snapshot_queue::EngineAnchor::Mysql {
                    file: position.file.clone(),
                    pos: position.pos,
                    gtid_set: position.gtid_set.clone(),
                    lineage: position.lineage.clone(),
                    commit_version: position.commit_version,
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
        info!(
            source_id = %self.id,
            generation = control.generation,
            file = %position.file,
            pos = position.pos,
            tables = control.plan.items,
            workers,
            "snapshot generation running"
        );

        // The guard: the anchor's binlog, the anchor age and the binlog
        // retention block the generation and stop the copy.
        let guard_version =
            Arc::new(std::sync::atomic::AtomicU64::new(version));
        let gen_cancel = cancel.child_token();
        let stopped: Arc<std::sync::Mutex<Option<mysql_snapshot::GuardStop>>> =
            Default::default();
        let guard = mysql_snapshot::spawn_generation_guard(
            mysql_snapshot::GenerationGuard {
                control: self.control_pool(),
                dsn: self.dsn.clone(),
                expected_uuid: server_uuid.to_string(),
                captured_file: position.file.clone(),
                source_id: self.id.clone(),
                generation: control.generation,
                run: run.clone(),
                version: Arc::clone(&guard_version),
                anchored_at_ms: control.anchored_at_ms.unwrap_or_default(),
                max_anchor_age: Duration::from_secs(cfg.max_anchor_age_secs),
                retention,
                queue: queue.clone(),
                incidents: self.incidents(),
                cancel: gen_cancel.clone(),
                stopped: Arc::clone(&stopped),
            },
        );
        let _guard = scopeguard::guard(guard, |g| g.abort());
        let stopped_err = |stopped: &std::sync::Mutex<
            Option<mysql_snapshot::GuardStop>,
        >| {
            stopped.lock().expect("not poisoned").clone().map(|why| match why {
                    mysql_snapshot::GuardStop::WrongServer(why) => {
                        SourceError::Lineage {
                            details: format!("source {}: {why}", self.id).into(),
                        }
                    }
                    mysql_snapshot::GuardStop::Blocked(why) => {
                        SourceError::Incompatible {
                            details: format!(
                                "source {}: snapshot generation {} stopped: {why}",
                                self.id, control.generation
                            )
                            .into(),
                        }
                    }
                })
        };

        // 5. The start barrier: no row before the whole cohort entered the
        // generation.
        let publisher = Arc::new(
            crate::snapshot_publish::GenerationPublisher::copying(
                queue.clone(),
                tx.clone(),
                control.clone(),
                &run,
                serde_json::to_value(&position)
                    .map_err(|e| other(anyhow::anyhow!("anchor: {e}")))?,
            )
            .with_commit_version(position.commit_version),
        );
        if let Err(e) = publisher.start().await {
            return Err(self
                .concurrent_owner(control.generation, &run)
                .await
                .unwrap_or_else(|| other(e.into())));
        }
        let adopted = crate::snapshot_driver::await_adoption(
            &inputs.input(),
            &gen_cancel,
        )
        .await;
        match adopted {
            Ok((v, _)) => {
                guard_version.store(v, std::sync::atomic::Ordering::SeqCst)
            }
            Err(e) => {
                let e = match stopped_err(&stopped) {
                    Some(b) => b,
                    None if cancel.is_cancelled() => SourceError::Cancelled,
                    None => {
                        other(anyhow::anyhow!("snapshot start barrier: {e}"))
                    }
                };
                return Err(self
                    .concurrent_owner(control.generation, &run)
                    .await
                    .unwrap_or(e));
            }
        }

        // 6. The copy.
        let copy_started = std::time::Instant::now();
        let copied =
            mysql_snapshot::copy_generation(mysql_snapshot::MyCopyCtx {
                source_id: &self.id,
                pipeline: &self.pipeline,
                tenant: &self.tenant,
                cfg,
                schemas: Arc::new(loader.clone()),
                cancel: gen_cancel.clone(),
                plan: mysql_snapshot::PlanPages::new(
                    queue.clone(),
                    control.generation,
                    cfg.discovery_page_size,
                ),
                workers: worker_conns,
                publisher: Arc::clone(&publisher),
                generation: control.generation,
                lineage: control.lineage.clone(),
                type_mapping: self.type_mapping,
            })
            .await;
        crate::snapshot_probe::record_phase(
            crate::snapshot_probe::Phase::RowCopy,
            copy_started.elapsed(),
        );
        if let Some(b) = stopped_err(&stopped) {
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
                .concurrent_owner(control.generation, &run)
                .await
                .unwrap_or_else(|| typed(e, "snapshot copy")));
        }
        drop(extras);
        drop(permits);

        // 7. The anchor's binlog still there. The rows are recorded produced
        // only after the anchor baselines too ([`Self::finish_generation`]).
        let final_started = std::time::Instant::now();
        mysql_health::verify_binlog_position(
            &self.control_pool(),
            self.dsn.expose(),
            server_uuid,
            &position.file,
        )
        .await
        .map_err(|e| typed(e, "post-snapshot binlog position verification"))?;
        crate::snapshot_probe::record_phase(
            crate::snapshot_probe::Phase::Finalization,
            final_started.elapsed(),
        );
        Ok(MyGenerationRun {
            anchor: position,
            generation: control.generation,
            run,
            publisher,
        })
    }

    /// The last step of a generation, once every final check passed - the
    /// anchor baselines of its tables established included: `rows_produced`,
    /// then the terminal barrier with the completing position. Only from
    /// here can the generation complete (design section 4); a crash before
    /// it leaves the generation `running`, replaced at the next start.
    async fn finish_generation(
        &self,
        ran: &MyGenerationRun,
    ) -> SourceResult<()> {
        let other = |e: anyhow::Error| SourceError::Other(e);
        let queue = self.queue();
        let current = match queue.read().await {
            Ok(Some(crate::snapshot_queue::Stored::Current {
                version,
                control,
            })) => (version, *control),
            other_state => {
                return Err(self
                    .concurrent_owner(ran.generation, &ran.run)
                    .await
                    .unwrap_or_else(|| {
                        other(anyhow::anyhow!(
                            "the snapshot control record changed before the \
                             rows were produced: {other_state:?}"
                        ))
                    }));
            }
        };
        let produced = match queue
            .rows_produced(current.0, &current.1, &ran.run)
            .await
        {
            Ok((_, produced)) => produced,
            Err(e) => {
                return Err(self
                    .concurrent_owner(ran.generation, &ran.run)
                    .await
                    .unwrap_or_else(|| {
                        other(anyhow::anyhow!("record the rows produced: {e}"))
                    }));
            }
        };
        let completing = serde_json::to_vec(&MySqlCheckpoint {
            snapshot_completed: Some(produced.generation),
            snapshot_chain: Some(produced.snapshot_chain.clone()),
            ..ran.anchor.clone()
        })
        .map_err(|e| other(e.into()))?;
        if let Err(e) = ran.publisher.terminal(completing).await {
            return Err(self
                .concurrent_owner(ran.generation, &ran.run)
                .await
                .unwrap_or_else(|| other(e.into())));
        }
        info!(
            source_id = %self.id,
            generation = produced.generation,
            file = %ran.anchor.file,
            pos = ran.anchor.pos,
            "snapshot rows produced; the stream continues from the anchor"
        );
        crate::snapshot_probe::after_terminal().await;
        Ok(())
    }
}

/// How often the replication loop looks for a table job to take.
const JOB_POLL: Duration = Duration::from_secs(2);

/// The connections an online generation cannot start without: its first
/// lane's reader (further lanes take one more each when one is free).
const MY_ONLINE_BASE_CONNECTIONS: u32 = 1;

/// An online generation, ready for its stream: anchored, sealed, its cohort
/// entered (`mysql_online`).
struct OnlinePrep {
    control: crate::snapshot_queue::GenerationControl,
    run: String,
    anchor: MySqlCheckpoint,
    cursor: crate::snapshot_position::ChunkCursor,
    seq: u64,
    /// No chunk is emitted before the stream reaches it.
    hold: GtidSet,
    permits: Arc<crate::snapshot_permits::SnapshotPermits>,
    /// Where the stream starts: the anchor, or the lowest sink's position.
    start: MySqlCheckpoint,
    /// A new generation (not resumed): its tables are proven at the anchor
    /// before the stream is read.
    fresh: bool,
}

/// A stored position's checkpoint (an online generation's progress
/// position, its members aside).
fn stored_checkpoint(raw: &[u8]) -> SourceResult<MySqlCheckpoint> {
    serde_json::from_slice(raw).map_err(|e| SourceError::Checkpoint {
        details: format!("read a sink's snapshot progress: {e}").into(),
    })
}

/// A checkpoint's GTID set.
fn checkpoint_set(cp: &MySqlCheckpoint) -> SourceResult<GtidSet> {
    cp.gtid_set
        .as_deref()
        .and_then(GtidSet::parse)
        .ok_or_else(|| SourceError::Checkpoint {
            details: "an online snapshot position without its GTID set".into(),
        })
}

impl MySqlSource {
    /// The connections an online generation reads with, taken before
    /// anything else (cancellable while queued).
    async fn online_permits(
        &self,
        cancel: &CancellationToken,
    ) -> SourceResult<Arc<crate::snapshot_permits::SnapshotPermits>> {
        use crate::snapshot_permits::{SnapshotPermits, global_cap, validate};
        let cap = self.snapshot_cfg.snapshot_connection_cap();
        let most = u32::try_from(self.snapshot_cfg.max_parallel_tables.max(1))
            .unwrap_or(u32::MAX);
        validate(global_cap(), cap, MY_ONLINE_BASE_CONNECTIONS, most).map_err(
            |e| SourceError::Incompatible {
                details: format!("source {}: {e}", self.id).into(),
            },
        )?;
        Ok(Arc::new(
            SnapshotPermits::acquire(
                &self.pipeline,
                cap,
                MY_ONLINE_BASE_CONNECTIONS,
                cancel,
            )
            .await
            .map_err(|_| SourceError::Cancelled)?,
        ))
    }

    /// What an online generation needs of the server (fail closed, never a
    /// fall back to another strategy): GTIDs, to tell which changes a chunk
    /// saw, and full row images, so the last event of a key dropped from a
    /// chunk carries the whole row.
    async fn require_online(&self, server_uuid: &str) -> SourceResult<()> {
        use mysql_async::prelude::Queryable;
        let mut conn = control_conn(
            &self.control_pool(),
            Class::Health,
            self.dsn.expose(),
            server_uuid,
        )
        .await
        .map_err(|e| e.into_source_error(server_uuid))?;
        let row: Option<(String, String)> = conn
            .query_first("SELECT @@GLOBAL.gtid_mode, @@GLOBAL.binlog_row_image")
            .await
            .map_err(|e| SourceError::Other(e.into()))?;
        conn.release().await;
        let (gtid_mode, row_image) = row.ok_or_else(|| {
            SourceError::Other(anyhow::anyhow!(
                "the server reports no gtid_mode or binlog_row_image"
            ))
        })?;
        for (setting, value, required) in [
            ("gtid_mode", gtid_mode, "ON"),
            ("binlog_row_image", row_image, "FULL"),
        ] {
            if !value.eq_ignore_ascii_case(required) {
                return Err(
                    crate::incident_drafts::snapshot_requirement_unmet(
                        &self.id, "online", setting, &value, required,
                    ),
                );
            }
        }
        Ok(())
    }

    /// The anchor of generation `control` (allocated at `version`), which
    /// holds its sinks' `floor`, on a server now at `now`: the floor, when
    /// the server still has every transaction after it; otherwise the
    /// generation is blocked (`snapshot_anchor_unavailable`).
    async fn hold_floor(
        &self,
        server_uuid: &str,
        queue: &crate::snapshot_queue::QueueStore,
        version: u64,
        control: &crate::snapshot_queue::GenerationControl,
        floor: MySqlCheckpoint,
        now: &MySqlCheckpoint,
    ) -> SourceResult<MySqlCheckpoint> {
        let mut conn = control_conn(
            &self.control_pool(),
            Class::Health,
            self.dsn.expose(),
            server_uuid,
        )
        .await
        .map_err(|e| e.into_source_error(server_uuid))?;
        let (binlogs, purged) = mysql_snapshot::floor_server_state(&mut conn)
            .await
            .map_err(SourceError::Other)?;
        conn.release().await;
        if let Some(class) =
            mysql_snapshot::floor_refusal(&floor, now, &binlogs, &purged)
        {
            return Err(crate::snapshot_driver::block_floor(
                queue,
                &self.incidents(),
                &self.id,
                control.generation,
                version,
                class,
            )
            .await);
        }
        info!(
            source_id = %self.id,
            generation = control.generation,
            file = %floor.file,
            pos = floor.pos,
            "the snapshot's stream starts at the position its sinks hold"
        );
        Ok(floor)
    }

    /// Start online generation `control`: its requirements, the plan, the
    /// anchor (the server's position now, read without any lock: every row
    /// committed before it is read by a chunk, every change after it is
    /// streamed), the seal and the start barrier. No read view is held:
    /// the rows are read in chunks while the stream runs.
    #[allow(clippy::too_many_arguments)]
    async fn start_online_generation(
        &self,
        version: u64,
        control: crate::snapshot_queue::GenerationControl,
        inputs: &MyGenerationInputs,
        loader: &MySqlSchemaLoader,
        drift: Option<&DriftCheck<'_>>,
        server_uuid: &str,
        tx: &deltaforge_core::SourceTx,
        cancel: &CancellationToken,
    ) -> SourceResult<OnlinePrep> {
        let other = |e: anyhow::Error| SourceError::Other(e);
        self.require_online(server_uuid).await?;
        let queue = &inputs.queue;
        let run = format!("{:032x}", rand::random::<u128>());
        let permits = self.online_permits(cancel).await?;
        let plan = self
            .plan_generation(loader, drift, version, &control)
            .await?;
        let lineage_hash = checkpoint_lineage(&self.registry_scope)
            .ok_or_else(|| SourceError::Lineage {
                details: "no registry lineage for the snapshot anchor".into(),
            })?;
        let mut conn = control_conn(
            &self.control_pool(),
            Class::Position,
            self.dsn.expose(),
            server_uuid,
        )
        .await
        .map_err(|e| e.into_source_error(server_uuid))?;
        let read = mysql_binlog_scan::read_server_status(
            &mut conn,
            true,
            &lineage_hash,
        )
        .await;
        conn.release().await;
        let mut anchor = read.map_err(|e| {
            other(anyhow::anyhow!("read the snapshot anchor: {e}"))
        })?;
        anchor.lineage = Some(lineage_hash);
        anchor.snapshot_completed = None;
        anchor.snapshot_chain = None;
        // A generation holding its sinks' floor starts its stream there, so
        // a change after it (a delete above all) reaches them; the chunks
        // are read now, once the stream passed their reads.
        if let Some(floor) = control.floor.as_ref().and_then(my_anchor_of) {
            anchor = self
                .hold_floor(
                    server_uuid,
                    queue,
                    version,
                    &control,
                    floor,
                    &anchor,
                )
                .await?;
        }
        // Chunk rows and the stream's versions continue after the anchor's.
        let written = crate::stored_commit_version(
            inputs.checkpoints.as_ref(),
            &inputs.source_id,
            "mysql",
        )
        .await
        .map_err(SourceError::Other)?;
        anchor.commit_version =
            Some(anchor_version(anchor.commit_version.max(written)));
        let hold = checkpoint_set(&anchor)?;
        let (_, control) = queue
            .seal_and_run_as(
                version,
                &control,
                plan,
                crate::snapshot_queue::EngineAnchor::Mysql {
                    file: anchor.file.clone(),
                    pos: anchor.pos,
                    gtid_set: anchor.gtid_set.clone(),
                    lineage: anchor.lineage.clone(),
                    commit_version: anchor.commit_version,
                },
                &run,
                chrono::Utc::now().timestamp_millis(),
                crate::snapshot_queue::GenerationStrategy::Online,
            )
            .await
            .map_err(|e| {
                other(anyhow::anyhow!("seal the snapshot plan: {e}"))
            })?;
        info!(
            source_id = %self.id,
            generation = control.generation,
            gtid_set = ?anchor.gtid_set,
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
                .concurrent_owner(control.generation, &run)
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
                .concurrent_owner(control.generation, &run)
                .await
                .unwrap_or_else(|| {
                    other(anyhow::anyhow!("snapshot start barrier: {e}"))
                }));
        }
        Ok(OnlinePrep {
            control,
            run,
            start: anchor.clone(),
            anchor,
            cursor: Default::default(),
            seq: 0,
            hold,
            permits,
            fresh: true,
        })
    }

    /// Take over online generation `control` (another run's, interrupted)
    /// under a new run, where its sinks stand (`resume`).
    async fn resume_online_generation(
        &self,
        version: u64,
        control: crate::snapshot_queue::GenerationControl,
        resume: crate::snapshot_driver::ChunkedResume,
        inputs: &MyGenerationInputs,
        server_uuid: &str,
        cancel: &CancellationToken,
    ) -> SourceResult<OnlinePrep> {
        self.require_online(server_uuid).await?;
        let permits = self.online_permits(cancel).await?;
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
            .and_then(my_anchor_of)
            .ok_or_else(|| SourceError::Checkpoint {
                details: "an online generation records no MySQL anchor".into(),
            })?;
        let start = match &resume.from {
            Some(raw) => stored_checkpoint(raw)?,
            None => anchor.clone(),
        };
        let hold = match &resume.hold {
            Some(raw) => checkpoint_set(&stored_checkpoint(raw)?)?,
            None => checkpoint_set(&anchor)?,
        };
        info!(
            source_id = %self.id,
            generation = control.generation,
            cursor = ?resume.cursor,
            seq = resume.seq,
            hold = %hold,
            "online snapshot generation resumed"
        );
        Ok(OnlinePrep {
            control,
            run,
            anchor,
            cursor: resume.cursor,
            seq: resume.seq,
            hold,
            permits,
            start: MySqlCheckpoint {
                snapshot_completed: None,
                snapshot_chain: None,
                ..start
            },
            fresh: false,
        })
    }
}

impl MySqlSource {
    /// Whether unfinished legacy snapshot progress is ambiguous: among the
    /// tables the configured patterns expand to now (paged discovery, the
    /// same canonical `db.table` identities the snapshot records), some are
    /// done and some pending.
    async fn legacy_progress_is_ambiguous(
        &self,
        progress: &mysql_snapshot::MysqlSnapshotProgress,
    ) -> SourceResult<bool> {
        let mut conn = self
            .control_pool()
            .connect_unverified(
                Class::Catalog,
                self.dsn.expose(),
                Class::Catalog.wait(),
            )
            .await
            .map_err(|e| {
                e.into_connect_error(
                    "discover tables to check snapshot progress",
                )
            })?;
        let mut discovery = crate::snapshot_discovery::Discovery::new(
            &self.tables,
            self.snapshot_cfg.discovery_page_size,
        );
        let mut scan = crate::snapshot_frontier::LegacyProgressScan::default();
        while !discovery.is_done() && !scan.settled() {
            let rows = mysql_schema_loader::discovery_page(
                &mut conn,
                &self.tables,
                discovery.after(),
                discovery.page_size(),
            )
            .await?;
            for (db, table) in discovery.accept(rows)? {
                scan.observe(progress.table_done(&db, &table));
            }
        }
        conn.release().await;
        Ok(scan.ambiguous(progress.finished))
    }

    /// The resume position in the checkpoint store, classified (fails closed
    /// on bytes that are neither a snapshot position nor a stream position).
    async fn resume_position(
        &self,
        store: &Arc<dyn CheckpointStore>,
    ) -> SourceResult<Option<MyResumePosition>> {
        store
            .get_raw(&self.id)
            .await
            .map_err(|e| SourceError::Checkpoint {
                details: e.to_string().into(),
            })?
            .map(|raw| classify_mysql_checkpoint(&raw))
            .transpose()
            .map_err(|e| SourceError::Checkpoint {
                details: format!("source {}: {e}", self.id).into(),
            })
    }

    /// Freeze the source lineage for snapshot identity: prefer the stable
    /// `@@server_uuid` (file-free, rotation-immune); fall back to
    /// `server_id` + the current binlog file.
    async fn capture_snapshot_lineage(&self) -> SourceResult<PersistedLineage> {
        use mysql_async::{Row, prelude::Queryable};
        let mut conn = self
            .control_pool()
            .connect_unverified(
                Class::Position,
                self.dsn.expose(),
                Class::Position.wait(),
            )
            .await
            .map_err(|e| e.into_connect_error("read the server position"))?;
        // The first query of a run: a server DeltaForge does not support
        // (MariaDB, an old MySQL) is refused here, before any MySQL-only
        // query fails on it with a server error.
        mysql_health::require_supported_version(&mut conn)
            .await
            .map_err(|details| SourceError::Incompatible {
                details: details.into(),
            })?;
        let uuid: Option<String> = conn
            .query_first("SELECT @@global.server_uuid")
            .await
            .map_err(|e| SourceError::Other(e.into()))?;
        if let Some(u) = uuid {
            if let Some(bytes) = mysql_event_id::parse_uuid16(&u) {
                return Ok(PersistedLineage::MysqlGtid { source_uuid: bytes });
            }
        }
        // Non-GTID fallback lineage = (server_id, current binlog file). Both must
        // be real: a zero server_id or an empty/absent binlog file is an unverified
        // lineage. The build step returns an error rather than a bogus anchor, and
        // the caller propagates it with `?` at startup, so the source fails closed
        // before opening a stream instead of binding to a meaningless identity.
        let server_id: u32 = conn
            .query_first("SELECT @@server_id")
            .await
            .map_err(|e| SourceError::Other(e.into()))?
            .unwrap_or(0);
        let row: Option<Row> =
            match conn.query_first("SHOW BINARY LOG STATUS").await {
                Ok(r) => r,
                Err(_) => conn
                    .query_first("SHOW MASTER STATUS")
                    .await
                    .map_err(|e| SourceError::Other(e.into()))?,
            };
        let file: String = row
            .and_then(|mut r| r.take::<String, _>(0))
            .unwrap_or_default();
        mysql_server_lineage(server_id, file)
    }

    /// The source's control-plane pool (`mysql_control`): shared by every
    /// run and schema loader of the source.
    pub(crate) fn control_pool(&self) -> mysql_control::ControlPool {
        mysql_control::source_pool(
            &self.tenant,
            &self.id,
            self.proofs.control_connections,
        )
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
        // The run's one authoritative DSN, shared by every connection
        // factory of the run (see `SharedDsn`).
        let run_dsn = crate::credentials::SharedDsn::new(self.dsn.clone());
        // The run's one capture context (that DSN, the run's stop and the
        // source's control-plane pool), shared by every schema capture of
        // the run.
        let captures = mysql_binlog_scan::CaptureCtx::for_run(
            run_dsn.clone(),
            cancel.clone(),
            self.control_pool(),
        );
        // Verify the source lineage ONCE, before any snapshot, stream, or RunCtx.
        // Fail closed if it cannot be established: a swallowed error here would
        // proceed to snapshot/stream with no durable-watermark identity, leaving
        // correctness to downstream consumers instead of stopping the source. The
        // same verified value anchors both the snapshot generation and the CDC
        // durable watermarks.
        let durable_lineage = self.capture_snapshot_lineage().await?;

        // Verify the server_uuid lineage and establish the schema-registry scope
        // BEFORE any registry access (the snapshot preload below included), in
        // every binlog mode: persist it durably (fail closed), then publish it
        // to this pipeline's loaders. The snapshot lineage above was read on
        // another connection: both must name one server before anything is
        // recorded. From here on every connection proves it is this server
        // before it is trusted.
        let root =
            fetch_identity_verified(captures.control(), self.dsn.expose())
                .await?;
        let same_server = match (&durable_lineage, &root) {
            (
                PersistedLineage::MysqlGtid { source_uuid },
                ServerIdentity::MySql(id),
            ) => {
                mysql_event_id::parse_uuid16(&id.server_uuid)
                    == Some(*source_uuid)
            }
            _ => false,
        };
        if !same_server {
            return Err(SourceError::Lineage {
                details: format!(
                    "startup connections disagree on the server: snapshot \
                     lineage {durable_lineage:?}, identity {root:?}"
                )
                .into(),
            });
        }
        // A binlog that may miss applied transactions proves nothing:
        // refused before anything durable, any snapshot or any stream.
        let ServerIdentity::MySql(root_id) = &root else {
            return Err(SourceError::Other(anyhow::anyhow!(
                "MySQL source verified a non-MySQL identity"
            )));
        };
        require_supported_server(
            captures.control(),
            self.dsn.expose(),
            &root_id.server_uuid,
        )
        .await?;
        establish_scope(
            &self.backend,
            &self.registry_scope,
            &self.tenant,
            &self.id,
            mysql_registry_lineage(&root)?,
        )
        .await?;

        // Checkpoints carry the verified lineage. Before anything reads
        // snapshot progress or the resume position, reconcile the stored
        // checkpoints with it: adopt pre-lineage ones (no lineage change ever
        // recorded), carry a failover predecessor's GTID checkpoints over after
        // verifying them on the current server, and otherwise STOP here.
        let scope = self.registry_scope.current()?;
        let lineage_hash = scope.lineage().lineage_hash.clone();
        let storage::adapters::LineageDescriptor::Mysql { server_uuid } =
            scope.lineage().descriptor.clone()
        else {
            return Err(SourceError::Other(anyhow::anyhow!(
                "MySQL source established a non-MySQL lineage"
            )));
        };
        mysql_checkpoint_lineage::reconcile_checkpoint_lineage(
            chkpt_store.as_ref(),
            &self.backend,
            &self.tenant,
            &self.id,
            &lineage_hash,
            &mysql_checkpoint_lineage::LiveGtidAvailability {
                control: captures.control(),
                dsn: self.dsn.expose(),
                server_uuid: server_uuid.clone(),
            },
        )
        .await?;

        // A failover found at startup is anchored before anything is
        // snapshotted or streamed: F is the committed (carried-over) GTID
        // position, if this server has executed it (else unknown: every
        // table's drift check is then unprovable). Each table's drift policy
        // applies lazily at its first event (`mysql_failover_drift`).
        if let IdentityComparison::Changed { previous, .. } =
            IdentityStore::new(Arc::clone(&self.backend))
                .compare(&self.id, &root)
                .await
                .map_err(SourceError::Other)?
        {
            let committed = match self.resume_position(&chkpt_store).await? {
                Some(MyResumePosition::Stream(cp)) => Some(cp),
                _ => None,
            };
            let position = match committed.and_then(|c| c.gtid_set) {
                Some(set) => {
                    let mut conn = control_conn(
                        captures.control(),
                        Class::Position,
                        self.dsn.expose(),
                        &server_uuid,
                    )
                    .await
                    .map_err(|e| e.into_source_error(&server_uuid))?;
                    let proven =
                        mysql_health::require_gtid_executed(&mut conn, &set)
                            .await
                            .is_ok();
                    conn.release().await;
                    proven.then(|| MySqlCheckpoint {
                        file: String::new(),
                        pos: 0,
                        gtid_set: Some(set),
                        lineage: Some(lineage_hash.clone()),
                        snapshot_completed: None,
                        snapshot_chain: None,
                        commit_version: None,
                    })
                }
                None => None,
            };
            mysql_failover_drift::record_anchor(
                &self.backend,
                &self.tenant,
                &self.id,
                &mysql_registry_lineage(&previous)?.lineage_hash(),
                position,
            )
            .await
            .map_err(SourceError::Other)?;
        }

        // The snapshot decision is the generation driver's (design section
        // 4): an incomplete generation is replaced, never resumed as a
        // stream; a completed one streams.
        let resume = self.resume_position(&chkpt_store).await?;
        // The stream position a snapshot-free start resumes from.
        let stream_resume = match &resume {
            Some(MyResumePosition::Stream(cp)) => Some(cp.clone()),
            _ => None,
        };
        let (start, generation_inputs) = self
            .decide_snapshot(&chkpt_store, durable_lineage.clone())
            .await?;
        let needs_snapshot = matches!(start, MyStart::Generation { .. });
        // Whether this start continues from a committed resume position.
        let committed_resume = stream_resume.is_some() && !needs_snapshot;

        // The generation this start ran, if any.
        // One proof scanner for the whole run: the snapshot's drift checks
        // and baselines, then the stream's proofs.
        let proof_scanner = mysql_proof_scanner::ProofScanner::default()
            .with_scan_limits(mysql_binlog_scan::ScanLimits {
                max_seek: Duration::from_millis(self.proofs.max_seek_ms),
                ..Default::default()
            });
        let mut generation_run: Option<MyGenerationRun> = None;
        // The online generation this start runs or resumes, if any.
        let mut online_prep: Option<OnlinePrep> = None;
        let online = self.snapshot_cfg.strategy
            == deltaforge_config::SnapshotStrategy::Online;
        // The anchor a snapshot of this start, or the completed generation,
        // leaves the stream at.
        let mut snapshot_start: Option<MySqlCheckpoint> = None;
        match start {
            MyStart::Resume { version, control } => {
                let inputs = generation_inputs
                    .as_ref()
                    .expect("a generation has its inputs");
                // An online generation resumes where its sinks stand: the
                // stream at the lowest one (the anchor while a sink is at
                // its start).
                let resume = crate::snapshot_driver::chunked_resume(
                    &inputs.input(),
                    &control,
                )
                .await
                .map_err(|e| {
                    crate::snapshot_driver::source_error(&self.id, e)
                })?;
                let prep = self
                    .resume_online_generation(
                        version,
                        *control,
                        resume,
                        inputs,
                        &server_uuid,
                        &cancel,
                    )
                    .await?;
                snapshot_start = Some(prep.start.clone());
                online_prep = Some(prep);
            }
            MyStart::Stream { completed_anchor } => {
                if stream_resume.is_none() {
                    snapshot_start = completed_anchor.map(|mut a| {
                        a.lineage = checkpoint_lineage(&self.registry_scope);
                        a
                    });
                }
            }
            MyStart::Generation { version, control } => {
                info!(source_id = %self.id, "starting the snapshot generation");
                let snap_schema_loader = MySqlSchemaLoader::new(
                    self.dsn.clone(),
                    self.registry.clone(),
                    &self.tenant,
                    &self.pipeline,
                    self.registry_scope.clone(),
                );
                // After a failover, each snapshotted table's drift policy
                // applies before its schema is loaded or registered and
                // before any snapshot row (Round 38): in the planning pass,
                // page by page, from the one discovery.
                let drift_anchor = mysql_failover_drift::load_anchor(
                    &self.backend,
                    &self.tenant,
                    &self.id,
                )
                .await
                .map_err(SourceError::Other)?;
                let drift_scope = self.registry_scope.current()?;
                let drift = match &drift_anchor {
                    Some(anchor) => Some(DriftCheck {
                        anchor,
                        env: mysql_failover_drift::DriftEnv {
                            backend: &self.backend,
                            loader: &snap_schema_loader,
                            scope: &drift_scope,
                            capture: &captures,
                            server_uuid: &server_uuid,
                            source_id: &self.id,
                            halt: self.on_schema_drift
                                == deltaforge_config::OnSchemaDrift::Halt,
                            lower_case_table_names:
                                fetch_lower_case_table_names(
                                    captures.control(),
                                    self.dsn.expose(),
                                    &server_uuid,
                                )
                                .await?,
                            proofs: Some(&proof_scanner),
                        },
                    }),
                    None => None,
                };
                if online {
                    let prep = self
                        .start_online_generation(
                            version,
                            *control,
                            generation_inputs
                                .as_ref()
                                .expect("a generation has its inputs"),
                            &snap_schema_loader,
                            drift.as_ref(),
                            &server_uuid,
                            &tx,
                            &cancel,
                        )
                        .await?;
                    // The stream starts at the anchor while the rows are
                    // read in chunks.
                    snapshot_start = Some(prep.start.clone());
                    online_prep = Some(prep);
                } else {
                    let ran = self
                        .run_generation(
                            version,
                            *control,
                            generation_inputs
                                .as_ref()
                                .expect("a generation has its inputs"),
                            &snap_schema_loader,
                            drift.as_ref(),
                            &server_uuid,
                            &tx,
                            &cancel,
                        )
                        .await?;
                    // The stream starts at the anchor. No checkpoint is written
                    // here: only the sinks' commits record what was delivered.
                    snapshot_start = Some(ran.anchor.clone());
                    generation_run = Some(ran);
                    info!(source_id = %self.id, "snapshot rows produced, starting binlog streaming");
                }
            }
        }

        crate::stream_probe::before_capture_boundary().await;
        // binlog streaming - retry prepare_client on transient connection errors
        // (MySQL or toxiproxy may not be ready yet during startup). A first
        // start reads its capture boundary here; nothing is promised until
        // it is durable below, so a retry may read a newer one.
        let (host, default_db, server_id, mut client) = {
            let mut retry = common::retry::RetryPolicy::default();
            loop {
                match prepare_client(
                    captures.control(),
                    self.dsn.expose(),
                    &server_uuid,
                    &self.id,
                    snapshot_start.clone().or_else(|| stream_resume.clone()),
                )
                .await
                {
                    Ok(result) => break result,
                    Err(e) => {
                        let source_err: SourceError = e.into();
                        let retryable = matches!(
                            &source_err,
                            SourceError::Connect { .. }
                                | SourceError::Io(_)
                                | SourceError::Timeout { .. }
                        );
                        if retryable {
                            let delay = retry
                                .next_backoff()
                                .min(std::time::Duration::from_secs(60));
                            warn!(
                                source_id = %self.id,
                                error = %source_err,
                                delay_secs = delay.as_secs(),
                                "prepare_client failed, retrying after backoff"
                            );
                            tokio::select! {
                                _ = tokio::time::sleep(delay) => {}
                                _ = cancel.cancelled() => {
                                    return Err(SourceError::Cancelled);
                                }
                            }
                        } else {
                            return Err(source_err);
                        }
                    }
                }
            }
        };

        // Capture the original checkpoint position BEFORE any adjustment.
        // This is used later by check_position_reachability to determine whether
        // A's position actually exists on B - even if we've already switched the
        // connection to B's tail.
        let checkpoint_gtid =
            client.gtid_enabled.then(|| client.gtid_set.clone());
        let checkpoint_file = client.binlog_filename.clone();

        // Fetch and verify the live server identity ONCE, in every mode, before
        // opening the binlog stream. Reused below for the pre-connect position
        // decision and for the durable identity resolution. Fails closed: the
        // stream must not open on an unverified server.
        let live = fetch_identity_verified_as(
            captures.control(),
            self.dsn.expose(),
            &server_uuid,
        )
        .await?;
        let lower_case_table_names = fetch_lower_case_table_names(
            captures.control(),
            self.dsn.expose(),
            &server_uuid,
        )
        .await?;

        // A failover (stored identity != live) is reconciled below, before
        // the stream opens, against the EXACT position the stream will start
        // from: the (carried-over) checkpoint GTID set. A file/position start
        // across servers cannot be proven and stops there.
        // GTID mode: the start set, exact. The dump command gets its
        // canonical text.
        let init_gtid = if client.gtid_enabled {
            let set = GtidSet::parse(&client.gtid_set).ok_or_else(|| {
                SourceError::Checkpoint {
                    details: format!(
                        "unparseable start GTID set {:?}",
                        client.gtid_set
                    )
                    .into(),
                }
            })?;
            client.gtid_set = set.to_string();
            Some(set)
        } else {
            None
        };
        let init_file = client.binlog_filename.clone();
        let init_pos = client.binlog_position as u64;

        info!(source_id=%self.id, "prepare_client finished, loading schemas");
        let schema_loader = MySqlSchemaLoader::new(
            run_dsn.clone(),
            self.registry.clone(),
            &self.tenant,
            &self.pipeline,
            self.registry_scope.clone(),
        );

        // NOTE: preload deferred until after check_identity_post_reconnect so the
        // registry still holds A's schema when the reconciler computes the drift diff.

        info!(
            source_id=%self.id,
            host=%host,
            db=%default_db,
            "mysql source starting ...");

        let backend = Arc::clone(&self.backend);

        // Versions continue after the start checkpoint's (a snapshot's
        // anchor, or the committed resume position).
        let start_version = snapshot_start
            .as_ref()
            .or(stream_resume.as_ref())
            .and_then(|c| c.commit_version);
        let mut ctx = RunCtx {
            signals: crate::snapshot_jobs::split_table(
                &self.snapshot_cfg.signal_table,
            )
            .map(|(db, table)| mysql_signal::Signals {
                db,
                table,
                jobs: self.jobs(),
            }),
            source_id: self.id.clone(),
            pipeline: self.pipeline.clone(),
            event_counters: crate::event_counters::EventCounters::new(
                &self.pipeline,
                &self.id,
                deltaforge_core::table_metrics::for_pipeline(&self.pipeline),
            ),
            tenant: self.tenant.clone(),
            dsn: run_dsn,
            capture: captures,
            host,
            default_db,
            server_id,
            tx,
            chkpt: chkpt_store,
            cancel,
            paused,
            pause_notify,
            schema: schema_loader,
            allow: AllowList::new(&self.tables),
            retry: RetryPolicy::default(),
            identity_store: IdentityStore::new(Arc::clone(&backend)),
            reconciler: SchemaReconciler::new(
                Arc::clone(&self.registry),
                Arc::clone(&backend),
            ),
            registry_scope: self.registry_scope.clone(),
            registry_backend: Arc::clone(&backend),
            inactivity: Duration::from_secs(60),
            table_map: HashMap::new(),
            parser_table_maps_installed: 0,
            meters: mysql_event::SourceMeters::new(&self.pipeline, &self.id),
            outbox: mysql_event::Outbox::with_workers(
                self.decode_workers
                    .unwrap_or_else(mysql_decode_pool::default_workers),
            ),
            last_file: init_file,
            last_pos: init_pos,
            last_gtid: init_gtid,
            current_gtid: None,
            version_clock: deltaforge_core::VersionClock::after(start_version),
            version_before_tx: None,
            tx_version: None,
            in_explicit_txn: false,
            binlog_server_version: None,
            message_ordinal: 0,
            query_ordinal: 0,
            rows_ordinal: 0,
            lower_case_table_names,
            txn_eval: None,
            txn_eval_cp: None,
            checkpoint_memo: Default::default(),
            gtid_watermarks: Default::default(),
            table_keys: Default::default(),
            txn_anchor: None,
            last_event_start: 0,
            lookahead: Default::default(),
            prefetched: Default::default(),
            next_held_seq: 1,
            last_seq: 0,
            pending: std::collections::VecDeque::new(),
            next_window_id: 1,
            window_seq: 0,
            release_watch: Default::default(),
            prefetch_error: None,
            last_received: std::time::Instant::now(),
            prepared: Default::default(),
            behind_capture: Default::default(),
            proofs: self.proofs.clone(),
            proof_scanner: Arc::new(proof_scanner),
            selection: mysql_selection::Caches::new(
                &self.pipeline,
                &self.id,
                self.selection_cache_bytes,
            ),
            failover: None,
            drift_checked: Default::default(),
            drift_resolver: crate::incident_drafts::DriftResolver::new(
                Arc::clone(&self.backend),
                &self.pipeline,
                &self.id,
            ),
            incidents: storage::adapters::incidents::IncidentStore::new(
                Arc::clone(&self.backend),
                &self.pipeline,
            ),
            checkpoint_gtid,
            checkpoint_file,
            outbox_tables: self.outbox_tables.clone(),
            type_mapping: self.type_mapping,
            on_schema_drift: self.on_schema_drift.clone(),
            // Verified once above, before the stream opens.
            durable_lineage: Some(durable_lineage),
            chunked: None,
        };

        // Resolve the identity BEFORE opening the stream: persist FirstSeen,
        // reconcile a detected change, or verify a Same position is still
        // reachable. Reuse the identity already verified above. A failure here
        // means no binlog stream is opened. The registry still holds A's schema
        // for the reconciler's drift diff; preload stays deferred until after.
        let resume = ResumeAt::of(&client);
        check_identity_post_reconnect(&mut ctx, Some(live), &resume).await?;

        // A start that does not continue from the committed resume position
        // invalidates positional proof for every table from here: a
        // lineage-wide barrier at the start position, durable before the
        // stream opens. An ordinary restart at the committed position writes
        // none.
        if needs_snapshot || !committed_resume {
            record_stream_start(&mut ctx).await?;
        }
        initialize_sink_checkpoints(&ctx).await?;
        // The capture boundary is durable from here: every later attempt and
        // every restart resumes from it (or from a later committed position),
        // never from a newer tail. A generation's anchor is published only
        // once the generation is durably completed (the completion watch):
        // until then a failure replaces it.
        let capture_start = {
            let (file, pos, gtid_set) = ctx.resume_point();
            CaptureStart::Mysql {
                origin: if committed_resume {
                    CaptureOrigin::Resume
                } else if snapshot_start.is_some() {
                    CaptureOrigin::Snapshot
                } else {
                    CaptureOrigin::FirstStart
                },
                lineage: checkpoint_lineage(&self.registry_scope),
                server_uuid: server_uuid.clone(),
                file,
                pos,
                gtid_set,
            }
        };
        if crate::stream_probe::take_fail_after_capture_boundary() {
            return Err(SourceError::Connect {
                details: "stream open failed after the capture boundary was \
                          persisted (test seam)"
                    .into(),
            });
        }

        info!(source_id=%self.id, "connecting for binlog stream ..");
        let mut stream = mysql_read_ahead::ReadAhead::spawn(
            connect_first_stream(&ctx, client).await?,
        );
        ctx.mark_transaction_boundary();

        // No schema is enumerated or loaded here (except the tables a
        // snapshot just copied): each table's version is resolved, and if
        // needed proven by a lazy baseline, at its first rows (design spec
        // 7.21). CDC startup work is independent of the catalog.
        ctx.schema.check_binlog_row_image().await?;
        // A snapshot just copied its plan's tables: prove each at the anchor
        // now (no gap until its first CDC rows), page by page, before the
        // rows are recorded produced and the terminal barrier is sent; then
        // record completion once the frozen policy's frontier covers the
        // terminal (completion reclaims the plan). Nothing has been read
        // from the stream yet.
        // A new online generation's tables are proven at its anchor too,
        // before the stream is read (a resumed one's were, or are proven
        // lazily at their first rows); then its copy starts.
        let mut chunk_rx = None;
        if let Some(prep) = online_prep.take() {
            if prep.fresh {
                let mut plan = mysql_snapshot::PlanPages::new(
                    self.queue(),
                    prep.control.generation,
                    self.snapshot_cfg.discovery_page_size,
                );
                let mut page = Vec::new();
                loop {
                    let next = plan.next().await.map_err(SourceError::Other)?;
                    if let Some(t) = next.as_ref() {
                        page.push((t.qualifier.clone(), t.table.clone()));
                    }
                    if page.len()
                        >= self.snapshot_cfg.discovery_page_size.max(1)
                        || (next.is_none() && !page.is_empty())
                    {
                        mysql_baseline::establish(&ctx, &page).await?;
                        page.clear();
                    }
                    if next.is_none() {
                        break;
                    }
                }
            }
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
            let lineage_hash = checkpoint_lineage(&self.registry_scope)
                .ok_or_else(|| SourceError::Lineage {
                    details: "no registry lineage for the online snapshot"
                        .into(),
                })?;
            let (driver, rx) =
                mysql_online::ChunkDriver::start(mysql_online::ChunkedStart {
                    owner: mysql_online::Owner::Generation {
                        queue: self.queue(),
                        chain: prep.control.snapshot_chain.clone(),
                        generation: prep.control.generation,
                        anchor: mysql_online::MyOnlineAnchor::new(prep.anchor)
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
                    reader: mysql_online::Reader {
                        dsn: ctx.dsn.clone(),
                        expected_uuid: server_uuid.clone(),
                        lineage_hash,
                        loader: ctx.schema.clone(),
                        source_id: self.id.clone(),
                        pipeline: self.pipeline.clone(),
                        tenant: self.tenant.clone(),
                        generation: prep.control.generation,
                        lineage: prep.control.lineage.clone(),
                        type_mapping: self.type_mapping,
                        capture_wait: Duration::from_secs(u64::from(
                            self.proofs.capture_wait_secs.max(1),
                        )),
                    },
                    permits: prep.permits,
                })
                .map_err(SourceError::Other)?;
            ctx.checkpoint_memo.set_members(driver.members());
            ctx.chunked = Some(Box::new(driver));
            chunk_rx = Some(rx);
        }

        if let Some(ran) = &generation_run {
            let mut plan = mysql_snapshot::PlanPages::new(
                self.queue(),
                ran.generation,
                self.snapshot_cfg.discovery_page_size,
            );
            let mut page = Vec::new();
            loop {
                let next = plan.next().await.map_err(SourceError::Other)?;
                if let Some(t) = next.as_ref() {
                    page.push((t.qualifier.clone(), t.table.clone()));
                }
                if page.len() >= self.snapshot_cfg.discovery_page_size.max(1)
                    || (next.is_none() && !page.is_empty())
                {
                    mysql_baseline::establish(&ctx, &page).await?;
                    page.clear();
                }
                if next.is_none() {
                    break;
                }
            }
            // Every final check passed, the baselines included: only now
            // the rows are produced and the terminal barrier is sent, so a
            // completed generation always has its baselines.
            self.finish_generation(ran).await?;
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
        // GTID mode is mandatory for live rotation - fail startup otherwise. The
        // runtime owns the watcher/manager task; it is cancelled and joined after
        // the loop on every exit path, with `Drop` as the abort backstop.
        let mut rotation = match &self.rotation {
            Some(spec) => {
                mysql_rotation::require_gtid_mode(
                    ctx.capture.control(),
                    self.dsn.expose(),
                    &ctx.expected_uuid()?,
                )
                .await?;
                Some(mysql_rotation::MySqlRotationRuntime::spawn(
                    spec,
                    ctx.dsn.current(),
                    self.id.clone(),
                    self.pipeline.clone(),
                    ctx.capture.control().clone(),
                    Arc::clone(&self.backend),
                    ctx.server_id,
                    ctx.default_db.clone(),
                    &ctx.cancel,
                )?)
            }
            None => None,
        };

        // Startup checks passed and the stream is open on the verified
        // server: the source half of the verified-running barrier.
        ready.mark();
        // A stream start's boundary is durable and its stream open: the
        // pipeline may report running. No data event is awaited.
        if generation_run.is_none() && ctx.chunked.is_none() {
            boundary.publish(capture_start);
        }
        info!("entering binlog read loop");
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
            // The stream ended and no reconnect has succeeded yet.
            let mut lost = false;
            // The loop's items go out in bursts (see `mysql_event::Outbox`).
            ctx.outbox.set_hold(true);
            loop {
                // Nothing held waits on a pause, a rotation or a reconnect.
                if lost
                    || rotation.is_some()
                    || ctx.paused.load(std::sync::atomic::Ordering::SeqCst)
                {
                    mysql_event::barrier(&mut ctx).await?;
                    mysql_event::flush(&ctx.tx, &mut ctx.outbox).await;
                }
                if !pause_until_resumed(
                    &ctx.cancel,
                    &ctx.paused,
                    &ctx.pause_notify,
                )
                .await
                {
                    info!(source_id=%ctx.source_id, "resuming ..");
                    break;
                }

                // The online copy: ask for its next chunk, emit a read one
                // the stream passed, or finish (at a transaction boundary).
                if ctx.chunked.is_none() {
                    chunk_rx = None;
                } else if !lost && !ctx.transaction_open() {
                    if let Err(c) = mysql_online::step(&mut ctx).await {
                        match c {
                            LoopControl::Fail(e) => return Err(e),
                            _ => continue,
                        }
                    }
                }
                // Table jobs: with no copy running, at a transaction
                // boundary, take the next one (or settle a copied one).
                if ctx.chunked.is_none()
                    && !lost
                    && !ctx.transaction_open()
                    && job_poll.is_none_or(|t| t.elapsed() >= JOB_POLL)
                {
                    job_poll = Some(std::time::Instant::now());
                    match self
                        .poll_jobs(&mut ctx, &job_run, &server_uuid)
                        .await
                    {
                        Ok(Some(rx)) => chunk_rx = Some(rx),
                        Ok(None) => {}
                        Err(e) => {
                            warn!(source_id = %self.id, error = %e, "snapshot jobs not polled");
                        }
                    }
                }

                // Rotation: schedule Stage-A preflight concurrently with the stream,
                // and apply the Stage-B swap only at a whole-transaction GTID boundary
                // (between transactions, with an established GTID position).
                if let Some(rt) = rotation.as_mut() {
                    rt.drive_preflight(&ctx);
                    // Never while a window's read-ahead or prefetch is
                    // queued: a new stream would resume before those
                    // events and send them again.
                    if ctx.current_gtid.is_none()
                        && ctx.last_gtid.is_some()
                        && ctx.lookahead.is_empty()
                        && ctx.prefetched.is_empty()
                        && ctx.prefetch_error.is_none()
                        && ctx.pending.is_empty()
                    {
                        // A CloseUncertain/FailedClosed outcome returns an error from
                        // this block (gate 6); `loop_result?` re-propagates it before the
                        // teardown checkpoint put, so the checkpoint never advances.
                        let (s, replaced) = rt
                            .apply_at_boundary(&mut ctx, stream, lost)
                            .await?;
                        stream = s;
                        lost &= !replaced;
                    }
                }

                // A stream given up for a reconnect is never read again: what
                // it still holds is past the position the reconnect resumes
                // from (an abandoned transaction's remainder). One attempt per
                // pass, after the backoff; rotation activity cuts the wait
                // short so new credentials apply (at the top of the loop)
                // instead of retrying ones the server may have revoked.
                if lost {
                    let delay = ctx.retry.next_backoff();
                    warn!(
                        source_id = %ctx.source_id,
                        delay_ms = delay.as_millis(),
                        "scheduling reconnect after backoff"
                    );
                    let woken = match rotation.as_mut() {
                        Some(rt) => tokio::select! {
                            _ = tokio::time::sleep(delay) => false,
                            _ = rt.wait_activity() => true,
                            _ = ctx.cancel.cancelled() => break,
                        },
                        None => tokio::select! {
                            _ = tokio::time::sleep(delay) => false,
                            _ = ctx.cancel.cancelled() => break,
                        },
                    };
                    if woken {
                        continue;
                    }
                    match reconnect_stream(&mut ctx).await {
                        Ok(s) => {
                            stream = mysql_read_ahead::ReadAhead::spawn(s);
                            lost = false;
                            ctx.mark_transaction_boundary();
                            // Every open chunk is read again.
                            if let Some(d) = ctx.chunked.as_mut() {
                                d.discard();
                            }
                        }
                        Err(SourceError::Connect { .. })
                        | Err(SourceError::Io(_))
                        | Err(SourceError::Timeout { .. }) => {}
                        Err(SourceError::Cancelled) => break,
                        Err(e) => return Err(e),
                    }
                    continue;
                }

                // An activation window's read-ahead, in order, before the
                // stream is read again. A connection drop injected at an
                // event boundary (test hook) applies here too: the queue
                // goes with the stream, and the resume starts at the last
                // proven boundary.
                if !ctx.lookahead.is_empty() && crate::stream_probe::take_disconnect() {
                    ctx.abandon_open_transaction().await?;
                    lost = true;
                    continue;
                }
                if let Some((header, data)) = ctx.lookahead.pop_front() {
                    advance_position(&mut ctx, &header);
                    mysql_activation_window::dispatch_watched(&mut ctx, &header, data).await?;
                    continue;
                }

                debug!(source_id=%ctx.source_id, "reading the next event ..");
                // Idle-source wakeup: race the read against rotation activity so a
                // rotation applies even when no binlog events are flowing.
                let control: Result<(), LoopControl> = match rotation.as_mut() {
                    Some(rt) => tokio::select! {
                        r = read_next_event(&mut stream, &mut ctx) => match r {
                            Ok((header, data)) => match mysql_activation_window::maybe_window(
                                &mut ctx, &mut stream, &header, &data,
                            )
                            .await
                            {
                                Ok(head) => {
                                    hand_on(&mut ctx, head, header, data).await?;
                                    Ok(())
                                }
                                Err(ctrl) => Err(ctrl),
                            },
                            Err(ctrl) => Err(ctrl),
                        },
                        _ = rt.wait_activity() => continue,
                        Some(r) = mysql_online::recv(&mut chunk_rx) => {
                            mysql_online::on_result(&mut ctx, r).await
                        }
                    },
                    None => tokio::select! {
                        r = read_next_event(&mut stream, &mut ctx) => match r {
                            Ok((header, data)) => match mysql_activation_window::maybe_window(
                                &mut ctx, &mut stream, &header, &data,
                            )
                            .await
                            {
                                Ok(head) => {
                                    hand_on(&mut ctx, head, header, data).await?;
                                    Ok(())
                                }
                                Err(ctrl) => Err(ctrl),
                            },
                            Err(ctrl) => Err(ctrl),
                        },
                        Some(r) = mysql_online::recv(&mut chunk_rx) => {
                            mysql_online::on_result(&mut ctx, r).await
                        }
                    },
                };

                match control {
                    Ok(()) => {}
                    Err(LoopControl::ReloadSchema { db, table }) => {
                        apply_reload_request(&mut ctx, db, table).await?;
                        ctx.abandon_open_transaction().await?;
                        lost = true;
                    }
                    Err(LoopControl::Reconnect) => {
                        ctx.abandon_open_transaction().await?;
                        lost = true;
                    }
                    Err(LoopControl::Stop) => break,
                    Err(LoopControl::Fail(e)) => return Err(e),
                }
            }
            Ok(())
        }
        .await;
        // What the loop held goes out on every exit, before the teardown
        // below: exactly what was sent before a stop or a failure without
        // holding (a closed channel drops it, as it would have then).
        ctx.outbox.set_hold(false);
        mysql_event::flush(&ctx.tx, &mut ctx.outbox).await;
        // A rows event a decode worker could not decode came before anything
        // the loop did after it: that failure is the loop's result, as it
        // would have been without workers.
        let loop_result = match ctx.outbox.take_failure() {
            Some(e) => Err(e),
            None => loop_result,
        };

        // Cancel and join the rotation tasks on every exit path (normal or fatal).
        if let Some(rt) = rotation.take() {
            rt.shutdown().await;
        }
        match loop_result {
            // A stop cancelled work in flight (a capture): the event it
            // served is unfinished, so no checkpoint is written and a
            // restart handles that event again.
            Err(SourceError::Cancelled) if ctx.cancel.is_cancelled() => {
                return Ok(());
            }
            r => r?,
        }

        // Best-effort final checkpoint update. Persist the read position as the
        // aggregate checkpoint ONLY when this store does not derive the resume position
        // from per-sink checkpoints. In production the coordinator writes per-sink
        // checkpoints (only after sink acknowledgement) and the resume position is their
        // minimum; writing the read position here would resume ahead of un-acknowledged
        // deliveries and lose them on restart (a clean stop during a sink outage). MySQL
        // has no consumer-driven binlog purge, so there is no server-side WAL feedback to
        // fix - only this resume checkpoint.
        if !ctx.chkpt.manages_per_sink_checkpoints() {
            let _ = ctx
                .chkpt
                .put(&ctx.source_id, {
                    // Never inside a transaction: a stop mid-transaction
                    // restarts before it.
                    let (file, pos, gtid_set) = ctx.resume_point();
                    MySqlCheckpoint {
                        lineage: checkpoint_lineage(&ctx.registry_scope),
                        file,
                        pos,
                        gtid_set,
                        snapshot_completed: None,
                        snapshot_chain: None,
                        commit_version: ctx.checkpoint_version(),
                    }
                })
                .await;
        }

        Ok(())
    }
}

/// Order two MySQL checkpoints by binlog `(file, pos)`, failing closed.
///
/// `MySqlCheckpoint` is `{ file: String, pos: u64, gtid_set: Option<String> }`.
/// An unparseable checkpoint is [`CheckpointOrder::Incomparable`] rather than
/// silently treated as an orderable position (which could select a resume point
/// ahead of a sink and drop its events).
///
/// An incomplete-snapshot position equals only the same position of the same
/// generation and anchor, and orders before any stream position at or after
/// its anchor (the completing boundary's, or CDC after it). Against any other
/// position - another generation or anchor, or a stream position not after
/// the anchor - it is incomparable.
pub fn compare_mysql_checkpoints(a: &[u8], b: &[u8]) -> CheckpointOrder {
    crate::snapshot_position::order(&MyOrder, a, b)
}

/// MySQL's part of the snapshot position order.
#[derive(Clone, Copy)]
pub(crate) struct MyOrder;

impl crate::snapshot_position::EngineOrder for MyOrder {
    type Anchor = MySqlCheckpoint;

    fn stream_order(&self, a: &[u8], b: &[u8]) -> CheckpointOrder {
        compare_mysql_stream_checkpoints(a, b)
    }

    fn anchor_vs_stream(
        &self,
        anchor: &MySqlCheckpoint,
        stream: &[u8],
    ) -> CheckpointOrder {
        match serde_json::to_vec(anchor) {
            Ok(anchor) => compare_mysql_stream_checkpoints(&anchor, stream),
            Err(_) => CheckpointOrder::Incomparable,
        }
    }

    fn completion_mark(&self, stream: &[u8]) -> Option<(Option<String>, u64)> {
        let cp = serde_json::from_slice::<MySqlCheckpoint>(stream).ok()?;
        cp.snapshot_completed.map(|g| (cp.snapshot_chain, g))
    }

    fn stream_lineage(&self, stream: &[u8]) -> Option<String> {
        serde_json::from_slice::<MySqlCheckpoint>(stream)
            .ok()?
            .lineage
    }

    fn anchor_stream(&self, anchor: &MySqlCheckpoint) -> Vec<u8> {
        serde_json::to_vec(anchor).expect("a checkpoint always serializes")
    }

    fn stream_engine_anchor(
        &self,
        stream: &[u8],
    ) -> Option<crate::snapshot_queue::EngineAnchor> {
        let cp = serde_json::from_slice::<MySqlCheckpoint>(stream).ok()?;
        Some(crate::snapshot_queue::EngineAnchor::Mysql {
            file: cp.file,
            pos: cp.pos,
            gtid_set: cp.gtid_set,
            lineage: cp.lineage,
            commit_version: cp.commit_version,
        })
    }
}

/// The commit version of a snapshot anchor: after `prior` (the version a
/// held floor carries), else the current time in microseconds.
pub(crate) fn anchor_version(prior: Option<u64>) -> u64 {
    let now_us = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_micros() as u64)
        .unwrap_or(0);
    deltaforge_core::VersionClock::after(prior).next(now_us)
}

/// [`compare_mysql_checkpoints`] of two stream positions.
fn compare_mysql_stream_checkpoints(a: &[u8], b: &[u8]) -> CheckpointOrder {
    // Positions of different servers are never ordered: two checkpoints that
    // both carry a lineage must carry the same one; a lineage-bearing and a
    // legacy (pre-lineage) checkpoint are Incomparable; two legacy checkpoints
    // keep the position-only comparison for upgrade compatibility. Positions
    // then go to the shared comparator: GTID sets by inclusion, binlog
    // coordinates by (base, numeric index, pos) - never lexically - and a GTID
    // checkpoint against a file/pos one is Incomparable.
    let parse = |raw: &[u8], which: &str| -> Option<MySqlCheckpoint> {
        match serde_json::from_slice(raw) {
            Ok(v) => Some(v),
            Err(e) => {
                tracing::warn!(error = %e, "incomparable checkpoint {which}: parse failed");
                None
            }
        }
    };
    let position = |cp: &MySqlCheckpoint, which: &str| {
        let p = crate::durable_checkpoint::mysql_checkpoint_position(
            &cp.file,
            cp.pos,
            cp.gtid_set.as_deref(),
        );
        if p.is_none() {
            tracing::warn!(file = %cp.file, "incomparable checkpoint {which}: unrecognised binlog file name");
        }
        p
    };
    let (Some(ca), Some(cb)) = (parse(a, "a"), parse(b, "b")) else {
        return CheckpointOrder::Incomparable;
    };
    // A lineage must be a canonical hash; two identical malformed strings
    // are not evidence of the same server.
    let malformed = |cp: &MySqlCheckpoint| {
        cp.lineage
            .as_deref()
            .is_some_and(|l| !mysql_checkpoint_lineage::is_canonical_lineage(l))
    };
    if malformed(&ca) || malformed(&cb) {
        tracing::warn!("incomparable checkpoints: malformed lineage");
        return CheckpointOrder::Incomparable;
    }
    if ca.lineage != cb.lineage {
        tracing::warn!(
            a = ?ca.lineage,
            b = ?cb.lineage,
            "incomparable checkpoints: different (or missing) server lineage"
        );
        return CheckpointOrder::Incomparable;
    }
    match (position(&ca, "a"), position(&cb, "b")) {
        (Some(pa), Some(pb)) => {
            match crate::durable_checkpoint::order_positions(&pa, &pb) {
                // At one stream position, a table job's marks order the
                // positions.
                CheckpointOrder::Equal => match (job_mark(a), job_mark(b)) {
                    (Ok(ma), Ok(mb)) => match JobMark::key(ma.as_ref())
                        .cmp(&JobMark::key(mb.as_ref()))
                    {
                        std::cmp::Ordering::Less => CheckpointOrder::Before,
                        std::cmp::Ordering::Equal => CheckpointOrder::Equal,
                        std::cmp::Ordering::Greater => CheckpointOrder::After,
                    },
                    _ => CheckpointOrder::Incomparable,
                },
                other => other,
            }
        }
        _ => CheckpointOrder::Incomparable,
    }
}

/// The table job mark a stored MySQL position carries, if any.
pub(crate) fn job_mark(raw: &[u8]) -> serde_json::Result<Option<JobMark>> {
    #[derive(serde::Deserialize)]
    struct Marked {
        #[serde(default)]
        snapshot_job: Option<JobMark>,
    }
    serde_json::from_slice::<Marked>(raw).map(|m| m.snapshot_job)
}

#[async_trait]
impl Source for MySqlSource {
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
                error!(error=?e, "run task ended with error");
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
        compare_mysql_checkpoints(a, b)
    }

    fn checkpoint_generation_start(
        &self,
        prev: Option<&[u8]>,
        start: &deltaforge_core::GenerationStart,
    ) -> deltaforge_core::CheckpointStart {
        let lineage = checkpoint_lineage(&self.registry_scope);
        crate::snapshot_position::checkpoint_start(
            &MyOrder,
            prev,
            lineage.as_deref(),
            start,
        )
    }

    fn checkpoint_is_snapshot(&self, raw: &[u8]) -> bool {
        matches!(
            classify_mysql_checkpoint(raw),
            Ok(MyResumePosition::Snapshot)
        )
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
        let progress: mysql_snapshot::MysqlSnapshotProgress = checkpoint_store
            .get_raw(&mysql_snapshot::progress_key(&self.id))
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
// Stream helpers
// ============================================================================

async fn connect_first_stream(
    ctx: &RunCtx,
    client: BinlogClient,
) -> SourceResult<mysql_session::Session> {
    let init_gtid = client.gtid_enabled.then(|| client.gtid_set.clone());
    let init_file = if client.gtid_enabled {
        None
    } else {
        Some(client.binlog_filename.clone())
    };
    let init_pos = if client.gtid_enabled {
        None
    } else {
        Some(client.binlog_position)
    };

    let dsn = ctx.dsn.current();
    let sid = ctx.server_id;
    let make_client = move || {
        let mut c = BinlogClient {
            url: dsn.expose().to_string(),
            server_id: sid,
            heartbeat_interval_secs: HEARTBEAT_INTERVAL_SECS,
            timeout_secs: READ_TIMEOUT,
            ..Default::default()
        };

        if let Some(gtid) = init_gtid.clone() {
            c.gtid_enabled = true;
            c.gtid_set = gtid
        } else if let (Some(fname), Some(pos)) = (init_file.clone(), init_pos) {
            c.gtid_enabled = false;
            c.binlog_filename = fname;
            c.binlog_position = pos;
        }
        c
    };

    let expected = ctx.expected_uuid()?;
    match connect_binlog_with_retries(
        &ctx.source_id,
        &expected,
        make_client,
        &ctx.cancel,
        &ctx.default_db,
        ctx.retry.clone(),
    )
    .await?
    {
        // Checked again once the stream is open, before any event is read:
        // the setting changes only with a restart, which ends this stream.
        Opened::Stream(stream) => {
            require_supported_server(
                ctx.capture.control(),
                ctx.dsn.current().expose(),
                &expected,
            )
            .await?;
            Ok(*stream)
        }
        // Startup verified this server on every earlier connection: a
        // replication session elsewhere is split routing, never a failover.
        Opened::OtherServer(found) => Err(SourceError::Lineage {
            details: format!(
                "startup replication session reached server {found}, \
                 expected {expected}"
            )
            .into(),
        }),
    }
}

/// Reconnect using the best available resume position. Every replication
/// session is verified as the expected server before its dump command. A
/// session that reached another server U was closed before the dump: U is a
/// failover candidate, accepted only after reconciliation proves it on
/// connections verified as U and records it durably; a fresh session verified
/// as U is then opened. Callers see a ready stream regardless.
async fn reconnect_stream(
    ctx: &mut RunCtx,
) -> SourceResult<mysql_session::Session> {
    // Every reopen (same server, rotation recovery, failover candidate)
    // resumes from a proven boundary only.
    ctx.abandon_open_transaction().await?;
    let expected = ctx.expected_uuid()?;
    let (gtid_to_use, file_to_use, pos_to_use) = if let Some(g) = &ctx.last_gtid
    {
        (Some(g.to_string()), None, None)
    } else if !ctx.last_file.is_empty() && ctx.last_pos > 0 {
        (None, Some(ctx.last_file.clone()), Some(ctx.last_pos as u32))
    } else {
        // A run always holds its durable capture boundary: reopening at a
        // newer tail would skip changes after it. Fail closed.
        return Err(SourceError::Checkpoint {
            details: "no resume position to reopen the binlog stream from"
                .into(),
        });
    };

    // The exact position the replacement stream starts from: what any
    // failover below must prove on the new server.
    let resume = match &gtid_to_use {
        Some(g) => ResumeAt::Gtid(g.clone()),
        None => ResumeAt::FilePos {
            file: file_to_use.clone().unwrap_or_default(),
            pos: pos_to_use.unwrap_or_default().into(),
        },
    };
    let dsn = ctx.dsn.current();
    let sid = ctx.server_id;
    let make_client = move || {
        let mut c = BinlogClient {
            url: dsn.expose().to_string(),
            server_id: sid,
            heartbeat_interval_secs: HEARTBEAT_INTERVAL_SECS,
            timeout_secs: READ_TIMEOUT,
            ..Default::default()
        };

        if let Some(g) = gtid_to_use.clone() {
            c.gtid_enabled = true;
            c.gtid_set = g;
        } else if let (Some(f), Some(p)) = (file_to_use.clone(), pos_to_use) {
            c.gtid_enabled = false;
            c.binlog_filename = f;
            c.binlog_position = p;
        }
        c
    };

    let opened = connect_binlog_with_retries(
        &ctx.source_id,
        &expected,
        make_client.clone(),
        &ctx.cancel,
        &ctx.default_db,
        reconnect_attempt(&ctx.retry),
    )
    .await?;
    let found = match opened {
        Opened::Stream(stream) => {
            ctx.retry.reset();
            check_identity_post_reconnect(ctx, None, &resume).await?;
            return Ok(*stream);
        }
        Opened::OtherServer(found) => found,
    };

    // Failover candidate. Nothing has been read from it and nothing durable
    // has changed; reconciliation proves it (on connections verified as
    // `found`) and only then records it.
    warn!(
        source_id = %ctx.source_id,
        %expected,
        candidate = %found,
        "reconnect reached another server; reconciling a possible failover"
    );
    // A candidate whose binlog may miss applied transactions is refused
    // before reconciliation records anything.
    require_supported_server(
        ctx.capture.control(),
        ctx.dsn.current().expose(),
        &found,
    )
    .await?;
    let previous = mysql_identity(&expected);
    let current = mysql_identity(&found);
    run_failover_reconciliation(ctx, previous, current, &resume).await?;

    // The candidate is now the verified lineage: the fresh session must prove
    // it is that server before its dump command.
    let expected = ctx.expected_uuid()?;
    match connect_binlog_with_retries(
        &ctx.source_id,
        &expected,
        make_client,
        &ctx.cancel,
        &ctx.default_db,
        reconnect_attempt(&ctx.retry),
    )
    .await?
    {
        Opened::Stream(stream) => {
            ctx.retry.reset();
            require_supported_server(
                ctx.capture.control(),
                ctx.dsn.current().expose(),
                &expected,
            )
            .await?;
            Ok(*stream)
        }
        Opened::OtherServer(other) => Err(SourceError::Lineage {
            details: format!(
                "after failover to {expected}, the replication session \
                 reached server {other}"
            )
            .into(),
        }),
    }
}

/// One connect attempt per reconnect: the run loop owns the retry (with its
/// backoff), so between attempts a credential rotation can apply. Retrying
/// inside would keep presenting credentials the server may have revoked.
fn reconnect_attempt(retry: &RetryPolicy) -> RetryPolicy {
    let mut once = retry.clone();
    once.max_retries = Some(1);
    once
}

// ============================================================================
// Failover detection + reconciliation
// ============================================================================

/// Build a non-GTID MySQL lineage from `(server_id, binlog file)`, failing closed
/// on an unverified anchor. A zero `server_id` (server exposed neither a GTID
/// `server_uuid` nor a real `server_id`) or an empty binlog file (binary logging
/// off, or `SHOW BINARY LOG STATUS` returned nothing) must not be recorded: the
/// error is propagated by the caller (with `?`) at startup, so the source fails
/// closed before opening a stream rather than binding to a meaningless identity.
fn mysql_server_lineage(
    server_id: u32,
    file: String,
) -> SourceResult<PersistedLineage> {
    if server_id == 0 {
        return Err(SourceError::Other(anyhow::anyhow!(
            "cannot capture MySQL lineage: server exposes neither a server_uuid \
             (GTID) nor a nonzero server_id; refusing to record an unverified \
             lineage"
        )));
    }
    if file.is_empty() {
        return Err(SourceError::Other(anyhow::anyhow!(
            "cannot capture MySQL lineage: no current binlog file (is binary \
             logging enabled?); refusing to record an empty-file lineage"
        )));
    }
    Ok(PersistedLineage::MysqlServer { server_id, file })
}

impl RunCtx {
    /// The committed set plus the open transaction's GTID: the executed state
    /// through the current statement (the position a completed statement -
    /// a commit, an autocommit DDL - records). Not a resume position while a
    /// transaction is open.
    /// The canonical text of the executed set through the last boundary.
    pub(crate) fn gtid_text(&self) -> Option<String> {
        self.last_gtid.as_ref().map(GtidSet::text)
    }

    pub(crate) fn executed_through_current(&self) -> Option<GtidSet> {
        match (&self.last_gtid, &self.current_gtid) {
            (_, None) => self.last_gtid.clone(),
            (set, Some(g)) => {
                // `handle_gtid` admits only well-formed GTIDs.
                let mut s = set.clone().unwrap_or_default();
                let added = s.insert(g);
                debug_assert!(added, "current GTID {g:?} is well formed");
                Some(s)
            }
        }
    }

    /// Whether a transaction has started and not reached a proven boundary.
    pub(crate) fn transaction_open(&self) -> bool {
        self.current_gtid.is_some() || self.in_explicit_txn
    }

    /// Where a resume may start: the last proven transaction boundary while
    /// a transaction is open (its events are read again), else the current
    /// position. A resume position contains only transactions proven
    /// complete.
    pub(crate) fn resume_point(&self) -> (String, u64, Option<String>) {
        match (&self.txn_eval_cp, self.transaction_open()) {
            (Some(cp), true) => (cp.file.clone(), cp.pos, cp.gtid_set.clone()),
            _ => (self.last_file.clone(), self.last_pos, self.gtid_text()),
        }
    }

    /// The commit version a checkpoint at [`Self::resume_point`] carries:
    /// the last version before the open transaction, else the last one.
    pub(crate) fn checkpoint_version(&self) -> Option<u64> {
        if self.transaction_open() {
            self.version_before_tx
        } else {
            self.version_clock.last()
        }
    }

    /// The transaction whose GTID event was just read, committed at
    /// `commit_us`, gets its commit version.
    pub(crate) fn begin_version(&mut self, commit_us: u64) {
        self.version_before_tx = self.version_clock.last();
        self.tx_version = Some(self.version_clock.next(commit_us));
    }

    /// The checkpoint of the rows read now: [`Self::resume_point`] under the
    /// current lineage, shared with the last checkpoint built when that is
    /// the same boundary (the commit that opened the rows' transaction).
    pub(crate) fn row_checkpoint(&mut self) -> deltaforge_core::CheckpointMeta {
        let scope = self.registry_scope.current().ok();
        let lineage = scope.as_ref().map(|s| s.lineage().lineage_hash.as_str());
        let version = self.checkpoint_version();
        if let (Some(cp), true) = (&self.txn_eval_cp, self.transaction_open()) {
            return self.checkpoint_memo.get(
                &cp.file,
                cp.pos,
                cp.gtid_set.as_deref(),
                lineage,
                version,
            );
        }
        let gtid = self.gtid_text();
        self.checkpoint_memo.get(
            &self.last_file,
            self.last_pos,
            gtid.as_deref(),
            lineage,
            version,
        )
    }

    /// The checkpoint of the commit boundary at the stream's position with
    /// `gtid` executed, under the current lineage (shared with the rows of
    /// the next transaction).
    pub(crate) fn boundary_checkpoint(
        &mut self,
        gtid: Option<&str>,
    ) -> deltaforge_core::CheckpointMeta {
        let scope = self.registry_scope.current().ok();
        let lineage = scope.as_ref().map(|s| s.lineage().lineage_hash.as_str());
        // The committed transaction's version.
        let version = self.version_clock.last();
        self.checkpoint_memo.get(
            &self.last_file,
            self.last_pos,
            gtid,
            lineage,
            version,
        )
    }

    /// Before a stream is reopened: a transaction cut short by the
    /// disconnect is abandoned - the coordinator drops its buffered prefix
    /// (`TxAbort`), the decoder state is discarded and the cursor returns to
    /// the last proven boundary, so the server sends the whole transaction
    /// again. Duplicates of its rows are possible; skipping any is not.
    pub(crate) async fn abandon_open_transaction(
        &mut self,
    ) -> SourceResult<()> {
        // What a window read ahead (or prefetched) is past the position a
        // resume starts from: never dispatched.
        self.lookahead.clear();
        self.prefetched.clear();
        // The reopened stream sends the table maps again from the resume
        // boundary, to a new parser.
        mysql_event::release_table_maps(self);
        self.parser_table_maps_installed = 0;
        self.prefetch_error = None;
        // The speculative windows go too: their tasks are aborted.
        self.pending.clear();
        self.prepared.clear();
        if !self.transaction_open() {
            return Ok(());
        }
        let (file, pos, gtid) = self.resume_point();
        warn!(
            source_id = %self.source_id,
            open = ?self.current_gtid,
            resume_file = %file, resume_pos = pos, resume_gtid = ?gtid,
            "stream ended inside a transaction: resuming before it"
        );
        metrics::counter!(
            "deltaforge_source_abandoned_transactions_total",
            "pipeline" => self.pipeline.clone(),
            "source" => self.source_id.clone(),
        )
        .increment(1);
        // The transaction is read again and gets the same version again.
        self.version_clock =
            deltaforge_core::VersionClock::after(self.version_before_tx);
        self.tx_version = None;
        if let Some(tx_id) = self.current_gtid.take()
            && !mysql_event::emit(
                &self.tx,
                &mut self.outbox,
                SourceItem::TxAbort { tx_id },
            )
            .await
        {
            return Err(SourceError::Other(anyhow::anyhow!(
                "the coordinator channel is closed"
            )));
        }
        self.in_explicit_txn = false;
        self.txn_anchor = None;
        self.message_ordinal = 0;
        self.query_ordinal = 0;
        self.rows_ordinal = 0;
        self.last_file = file;
        self.last_pos = pos;
        self.last_gtid = match gtid {
            Some(g) => Some(GtidSet::parse(&g).ok_or_else(|| {
                SourceError::Checkpoint {
                    details: format!("unparseable resume GTID set {g:?}")
                        .into(),
                }
            })?),
            None => None,
        };
        Ok(())
    }

    /// The stream is at a transaction boundary: rows of the next transaction
    /// are evaluated at the current position. Returns the executed GTID set
    /// as text ([`Self::gtid_text`], written once here).
    pub(crate) fn mark_transaction_boundary(&mut self) -> Option<String> {
        use crate::durable_checkpoint::{ParsedPos, WmPos};
        self.rows_ordinal = 0;
        self.txn_anchor = None;
        let eval = match &self.last_gtid {
            Some(set) => Some(ParsedPos::gtid(set.clone())),
            None => crate::durable_checkpoint::mysql_checkpoint_position(
                &self.last_file,
                self.last_pos,
                None,
            )
            .map(ParsedPos::new),
        };
        let gtid = match eval.as_ref().map(ParsedPos::pos) {
            Some(WmPos::MysqlGtid { gtid_set }) => Some(gtid_set.clone()),
            _ => None,
        };
        self.txn_eval = eval.map(Arc::new);
        self.txn_eval_cp = Some(MySqlCheckpoint {
            file: self.last_file.clone(),
            pos: self.last_pos,
            gtid_set: gtid.clone(),
            lineage: None,
            snapshot_completed: None,
            snapshot_chain: None,
            commit_version: self.version_clock.last(),
        });
        gtid
    }

    /// The stream anchor at `txn_eval_cp`, of the verified identity
    /// `server_uuid` and `lineage`: the open transaction's GTID event.
    pub(crate) fn stream_anchor(
        &self,
        server_uuid: &str,
        lineage: &str,
    ) -> Option<mysql_binlog_scan::Anchor> {
        self.txn_anchor.as_ref().map(|a| mysql_binlog_scan::Anchor {
            server_uuid: server_uuid.to_string(),
            lineage: lineage.to_string(),
            ..a.clone()
        })
    }

    /// The verified `server_uuid` (the published registry lineage) that every
    /// connection of this run must prove it is before it is trusted.
    pub(crate) fn expected_uuid(&self) -> SourceResult<String> {
        match &self.registry_scope.current()?.lineage().descriptor {
            LineageDescriptor::Mysql { server_uuid } => Ok(server_uuid.clone()),
            other => Err(SourceError::Lineage {
                details: format!(
                    "MySQL source scoped to a non-MySQL lineage {other:?}"
                )
                .into(),
            }),
        }
    }
}

/// Refuse a server DeltaForge cannot run against: too old, MariaDB, or a
/// binlog that does not hold every transaction it applies
/// (`mysql_health::require_supported_server`).
pub(crate) async fn require_supported_server(
    control: &mysql_control::ControlPool,
    dsn: &str,
    expected_uuid: &str,
) -> SourceResult<()> {
    let mut conn = control_conn(control, Class::Position, dsn, expected_uuid)
        .await
        .map_err(|e| e.into_source_error(expected_uuid))?;
    let r = mysql_health::require_supported_server(&mut conn).await;
    if r.is_ok() {
        conn.release().await;
    }
    r.map_err(|details| SourceError::Incompatible {
        details: details.into(),
    })
}

/// `@@lower_case_table_names` of the verified server: how DDL table names map
/// to registry keys (0: as written; 1: stored lower case; 2: compared case
/// insensitively but stored as written).
async fn fetch_lower_case_table_names(
    control: &mysql_control::ControlPool,
    dsn: &str,
    expected_uuid: &str,
) -> SourceResult<u8> {
    use mysql_async::prelude::Queryable;
    let mut conn = control_conn(control, Class::Position, dsn, expected_uuid)
        .await
        .map_err(|e| e.into_source_error(expected_uuid))?;
    let value: Result<Option<u8>, _> =
        conn.query_first("SELECT @@lower_case_table_names").await;
    if value.is_ok() {
        conn.release().await;
    }
    match value {
        Ok(Some(v @ 0..=2)) => Ok(v),
        Ok(other) => Err(SourceError::Incompatible {
            details: format!("unexpected lower_case_table_names {other:?}")
                .into(),
        }),
        Err(e) => Err(SourceError::Connect {
            details: format!("read lower_case_table_names: {e}").into(),
        }),
    }
}

/// A schema reload requested by the stream. Never enumerates: a named table
/// is reloaded, any other request forgets every cached schema; the
/// activation timelines and selections cached for them go with them.
pub(crate) async fn apply_reload_request(
    ctx: &mut RunCtx,
    db: Option<String>,
    table: Option<String>,
) -> SourceResult<()> {
    if let (Some(d), Some(t)) = (db, table) {
        let _ = ctx.schema.reload_schema(&d, &t).await?;
        let key = ctx.registry_scope.current()?.key(&d, &t);
        ctx.selection.invalidate(&key);
    } else {
        ctx.schema.clear_cache().await;
        ctx.selection.invalidate_all();
    }
    Ok(())
}

/// Before anything is delivered: every configured sink without a
/// checkpoint gets the position this stream starts from, durably, so a
/// batch it fails before its first acknowledgement is replayed to it on
/// restart. Fails closed: no stream opens without it.
async fn initialize_sink_checkpoints(ctx: &RunCtx) -> SourceResult<()> {
    let (file, pos, gtid_set) = ctx.resume_point();
    let start = serde_json::to_vec(&MySqlCheckpoint {
        lineage: checkpoint_lineage(&ctx.registry_scope),
        file,
        pos,
        gtid_set,
        snapshot_completed: None,
        snapshot_chain: None,
        commit_version: ctx.checkpoint_version(),
    })
    .map_err(|e| SourceError::Checkpoint {
        details: format!("encode the start checkpoint: {e}").into(),
    })?;
    ctx.chkpt
        .initialize_sink_checkpoints(&ctx.source_id, &start)
        .await
        .map_err(|e| SourceError::Checkpoint {
            details: format!(
                "could not initialize the sink checkpoints at the start \
                 position: {e}"
            )
            .into(),
        })
}

/// The lineage-wide barrier of a stream discontinuity at the position the
/// stream starts from (its identity is that position, so a repeated start at
/// the same position re-derives it).
async fn record_stream_start(ctx: &mut RunCtx) -> SourceResult<()> {
    use mysql_activation::{BarrierScope, EventIdentity};
    let gtid = ctx.gtid_text();
    let position = crate::durable_checkpoint::mysql_checkpoint_position(
        &ctx.last_file,
        ctx.last_pos,
        gtid.as_deref(),
    )
    .ok_or_else(|| SourceError::Checkpoint {
        details: format!(
            "unparseable start position {}:{} {:?}",
            ctx.last_file, ctx.last_pos, ctx.last_gtid
        )
        .into(),
    })?;
    let key = ctx.registry_scope.current()?.key("", "");
    mysql_selection::append_barrier(
        &ctx.registry_backend,
        ctx.schema.registry(),
        &mut ctx.selection,
        &key,
        BarrierScope::Lineage,
        &EventIdentity::StreamStart {
            position: position.clone(),
        },
        position,
    )
    .await
    .map_err(|e| {
        SourceError::Other(e.context("persist the stream-start barrier"))
    })?;
    info!(source_id = %ctx.source_id, "stream discontinuity: activation barrier at the start position");
    Ok(())
}

/// Hand on the event a window was considered at: dispatched once the
/// position advances past it or, when the window deferred a table of its
/// own rows, held unadvanced in front of what the window held after it, so
/// the next window opens at it again (`mysql_activation_window::Head`).
async fn hand_on(
    ctx: &mut RunCtx,
    head: mysql_activation_window::Head,
    header: mysql_binlog_connector_rust::event::event_header::EventHeader,
    data: mysql_binlog_connector_rust::event::event_data::EventData,
) -> SourceResult<()> {
    match head {
        mysql_activation_window::Head::Dispatch => {
            advance_position(ctx, &header);
            mysql_activation_window::dispatch_watched(ctx, &header, data).await
        }
        mysql_activation_window::Head::Hold { received, seq } => {
            ctx.prefetched.push_front((received, seq, header, data));
            Ok(())
        }
    }
}

/// Advance the file/position cursor to the end of `header`'s event. The
/// server's artificial events at the start of a dump (the format description
/// after the fake rotate) carry no position (`0`): they never move it.
fn advance_position(
    ctx: &mut RunCtx,
    header: &mysql_binlog_connector_rust::event::event_header::EventHeader,
) {
    if header.next_event_position != 0 {
        ctx.last_pos = u64::from(header.next_event_position);
        ctx.last_event_start =
            ctx.last_pos.saturating_sub(u64::from(header.event_length));
    }
}

/// A control connection of `control` through `dsn`, proven to be
/// `expected_uuid`, within `class`'s wait.
async fn control_conn(
    control: &mysql_control::ControlPool,
    class: Class,
    dsn: &str,
    expected_uuid: &str,
) -> Result<mysql_control::ControlConn, mysql_control::ControlError> {
    control
        .connect(class, dsn, expected_uuid, class.wait())
        .await
}

fn mysql_identity(server_uuid: &str) -> ServerIdentity {
    ServerIdentity::MySql(mysql_health::MySqlServerIdentity {
        server_uuid: server_uuid.to_string(),
    })
}

/// The live identity, proven on a control connection to be `expected_uuid`
/// (the verified registry lineage). Transient connect failures are retried
/// (bounded); another server or an unverifiable identity is a lineage error.
async fn fetch_identity_verified_as(
    control: &mysql_control::ControlPool,
    dsn: &str,
    expected_uuid: &str,
) -> SourceResult<ServerIdentity> {
    let mut attempt = 0u32;
    loop {
        match control_conn(control, Class::Position, dsn, expected_uuid)
            .await
            .map_err(mysql_control::ControlError::into_session)
        {
            Ok(conn) => {
                conn.release().await;
                return Ok(mysql_identity(expected_uuid));
            }
            Err(SessionError::Connect(_, e)) => {
                attempt += 1;
                if attempt >= IDENTITY_FETCH_ATTEMPTS {
                    return Err(SourceError::Connect {
                        details: format!(
                            "failed to verify server identity after {attempt} \
                             attempts: {e}; refusing to stream on an unverified \
                             server"
                        )
                        .into(),
                    });
                }
                warn!(
                    attempt, error = %e,
                    "identity verification connect failed; retrying"
                );
                tokio::time::sleep(Duration::from_millis(
                    200 * 2u64.pow(attempt.min(5)),
                ))
                .await;
            }
            Err(e) => return Err(e.into_source_error(expected_uuid)),
        }
    }
}

/// Bounded attempts to fetch the live server identity before failing closed.
const IDENTITY_FETCH_ATTEMPTS: u32 = 5;

/// Fetch the live MySQL server identity with bounded retries, failing closed if
/// it cannot be obtained or is absent. Identity is a correctness authority: the
/// source must never continue against an unverified server, so a persistent
/// fetch failure (or a server that exposes no identity) stops the source rather
/// than being silently skipped.
async fn fetch_identity_verified(
    control: &mysql_control::ControlPool,
    dsn: &str,
) -> SourceResult<ServerIdentity> {
    let mut attempt = 0u32;
    loop {
        let fetched = match control
            .connect_unverified(Class::Position, dsn, Class::Position.wait())
            .await
        {
            Ok(mut conn) => {
                mysql_health::fetch_server_identity_on(&mut conn).await
            }
            // TLS fails the same way on every attempt.
            Err(e) if e.is_tls() => {
                return Err(e.into_connect_error("fetch server identity"));
            }
            Err(e) => Err(anyhow::anyhow!("connect: {e}")),
        };
        match fetched {
            Ok(Some(id)) => return Ok(ServerIdentity::from(id)),
            Ok(None) => {
                return Err(SourceError::Other(anyhow::anyhow!(
                    "server identity unavailable (no server_uuid/server_id); \
                     cannot verify server lineage - refusing to stream"
                )));
            }
            Err(e) => {
                attempt += 1;
                if attempt >= IDENTITY_FETCH_ATTEMPTS {
                    return Err(SourceError::Other(anyhow::anyhow!(
                        "failed to fetch server identity after {attempt} \
                         attempts: {e}; refusing to stream on unverified identity"
                    )));
                }
                warn!(
                    source_id = "?", attempt, error = %e,
                    "identity fetch failed; retrying before failing closed"
                );
                tokio::time::sleep(Duration::from_millis(
                    200 * 2u64.pow(attempt.min(5)),
                ))
                .await;
            }
        }
    }
}

/// The schema-registry lineage of a verified MySQL identity: its `server_uuid`,
/// in every binlog mode (GTID is not required to read `@@server_uuid`). An
/// empty or all-zero UUID fails closed - `server_id` is never a substitute,
/// since it is operator-assigned and reused after replacement.
fn mysql_registry_lineage(
    live: &ServerIdentity,
) -> SourceResult<LineageDescriptor> {
    match live {
        ServerIdentity::MySql(id) => LineageDescriptor::mysql(&id.server_uuid)
            .map_err(|e| SourceError::Incompatible {
                details: format!("{e:#}").into(),
            }),
        other => Err(SourceError::Other(anyhow::anyhow!(
            "expected a MySQL server identity, got {other:?}"
        ))),
    }
}

/// Verify the live MySQL `server_uuid` lineage and establish it as the registry
/// scope of `(tenant, source_id)`: durably recorded (fail closed), then
/// published into `shared`. This is the startup step every MySQL source runs
/// before any schema-registry access, in every binlog mode.
pub async fn establish_registry_scope(
    dsn: &str,
    backend: &ArcStorageBackend,
    shared: &SharedRegistryScope,
    tenant: &str,
    source_id: &str,
) -> SourceResult<ScopeChange> {
    let live = fetch_identity_verified(
        &mysql_control::source_pool_as_is(tenant, source_id),
        dsn,
    )
    .await?;
    Ok(establish_scope(
        backend,
        shared,
        tenant,
        source_id,
        mysql_registry_lineage(&live)?,
    )
    .await?)
}

/// Bring the published registry scope in line with a lineage just verified
/// against the live server, before any further registry access. A changed
/// `server_uuid` is a failover to another server: the new lineage is durably
/// recorded (fail closed) and published, giving it a fresh schema namespace and
/// invalidating caches from the old lineage.
async fn sync_registry_lineage(
    ctx: &RunCtx,
    live: &ServerIdentity,
) -> SourceResult<()> {
    let descriptor = mysql_registry_lineage(live)?;
    if ctx.registry_scope.current()?.lineage().descriptor == descriptor {
        return Ok(());
    }
    let change = establish_scope(
        &ctx.registry_backend,
        &ctx.registry_scope,
        &ctx.tenant,
        &ctx.source_id,
        descriptor,
    )
    .await?;
    warn!(
        source_id = %ctx.source_id,
        lineage = %change.scope.lineage().lineage_hash,
        "source lineage changed; schema registry re-scoped to the new server"
    );
    Ok(())
}

/// How long a plausibly transient failure to verify the resume position is
/// retried before the source stops.
const REACHABILITY_RETRY_WINDOW: Duration = Duration::from_secs(120);

/// Verify, on a connection proven to be `expected`, that the server has
/// executed the checkpoint's GTID set before reading on. Fails closed: a
/// confirmed loss or an error answer stops at once; an unknown answer is
/// retried with backoff while it is plausibly transient. While it retries,
/// the condition is an open auto-retry `mysql_gtid_position_unavailable`
/// incident; when the window ends the source stops on the same incident,
/// which then needs an operator. Every stop is operator action; cancellation
/// stops without one.
async fn verify_gtid_position(
    ctx: &RunCtx,
    expected: &str,
    window: Duration,
) -> SourceResult<()> {
    let deadline = std::time::Instant::now() + window;
    let mut delay = Duration::from_secs(1);
    let gtid = ctx.checkpoint_gtid.as_deref();
    let mut retrying = None;
    loop {
        let reach = match control_conn(
            ctx.capture.control(),
            Class::Position,
            ctx.dsn.current().expose(),
            expected,
        )
        .await
        .map_err(mysql_control::ControlError::into_session)
        {
            Ok(mut conn) => {
                let r = check_position_reachability_on(
                    &mut conn,
                    &ctx.checkpoint_file,
                    gtid,
                )
                .await;
                if r.is_ok() {
                    conn.release().await;
                }
                r.unwrap_or_else(|e| PositionReachability::Unknown {
                    transient: false,
                    reason: format!("{e:#}"),
                })
            }
            Err(SessionError::Connect(_, e)) => PositionReachability::Unknown {
                transient: true,
                reason: e,
            },
            Err(e) => return Err(e.into_source_error(expected)),
        };
        match reach {
            PositionReachability::Reachable => return Ok(()),
            PositionReachability::Lost { class, reason } => {
                error!(
                    source_id = %ctx.source_id, %reason,
                    "checkpoint position not available on this server; halting"
                );
                return Err(gtid_position_unavailable(
                    &ctx.source_id,
                    Some(expected),
                    gtid,
                    class,
                    SourceError::Checkpoint {
                        details: format!(
                            "checkpoint position not available on this \
                             server (binlog purge?): {reason}. Re-snapshot \
                             required."
                        )
                        .into(),
                    },
                ));
            }
            PositionReachability::Unknown { transient, reason } => {
                if transient && std::time::Instant::now() + delay < deadline {
                    if retrying.is_none() {
                        retrying = crate::incident_drafts::record_retrying(
                            &ctx.incidents,
                            &gtid_position_unavailable_draft(
                                &ctx.source_id,
                                Some(expected),
                                gtid,
                                "unknown_unreachable",
                                Retryability::AutoRetry,
                                CauseCode::SourceConnect,
                            ),
                        )
                        .await;
                    }
                    warn!(
                        source_id = %ctx.source_id, %reason,
                        retry_in_secs = delay.as_secs(),
                        "cannot verify the resume position yet; retrying \
                         (reading stays stopped)"
                    );
                    tokio::select! {
                        _ = tokio::time::sleep(delay) => {}
                        _ = ctx.cancel.cancelled() => {
                            crate::incident_drafts::cancel_retrying(
                                &ctx.incidents,
                                retrying,
                            )
                            .await;
                            return Err(SourceError::Cancelled);
                        }
                    }
                    delay = (delay * 2).min(Duration::from_secs(15));
                    continue;
                }
                let class = if transient {
                    "unknown_unreachable"
                } else {
                    "unknown_query_failed"
                };
                let details = format!(
                    "cannot verify that the server holds the resume position: \
                     {reason}"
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
                return Err(gtid_position_unavailable(
                    &ctx.source_id,
                    Some(expected),
                    gtid,
                    class,
                    cause,
                ));
            }
        }
    }
}

/// The `mysql_gtid_position_unavailable` incident around `cause`: the source
/// stops, so it needs an operator.
pub(crate) fn gtid_position_unavailable(
    source_id: &str,
    server_uuid: Option<&str>,
    gtid_set: Option<&str>,
    class: &str,
    cause: SourceError,
) -> SourceError {
    let draft = gtid_position_unavailable_draft(
        source_id,
        server_uuid,
        gtid_set,
        class,
        Retryability::OperatorAction,
        cause.cause_code(),
    );
    SourceError::incident(draft, cause)
}

/// The `mysql_gtid_position_unavailable` draft. The GTID set is exposed only
/// as a digest with its interval count. Its identity is the server, GTID set
/// and class, never the retryability, so an automatic retry that exhausts
/// its window stays one incident.
fn gtid_position_unavailable_draft(
    source_id: &str,
    server_uuid: Option<&str>,
    gtid_set: Option<&str>,
    class: &str,
    retryability: Retryability,
    cause_code: CauseCode,
) -> IncidentDraft {
    use deltaforge_core::incident::{
        ActionCode, Component, EvidenceKey as K, ReasonCode, SafetyState,
    };
    let unknown = class.starts_with("unknown_");
    let actions: &[ActionCode] = if unknown {
        &[ActionCode::VerifyEndpoint, ActionCode::InspectLogs]
    } else {
        &[
            ActionCode::Resnapshot,
            ActionCode::RestoreMissingTransactions,
        ]
    };
    let set = gtid_set.unwrap_or("");
    let intervals =
        set.split(',').filter(|p| !p.trim().is_empty()).count() as u64;
    IncidentDraft::new(
        ReasonCode::MysqlGtidPositionUnavailable,
        Component::Source {
            id: source_id.to_string(),
        },
        retryability,
        SafetyState::HaltedSafe,
        cause_code,
    )
    .discriminate("server_uuid", server_uuid.unwrap_or("-"))
    .discriminate("gtid_set", set)
    .discriminate("class", class)
    .with_evidence(|e| {
        e.text(K::SourceId, source_id).text(K::ReasonClass, class);
        if let Some(uuid) = server_uuid {
            e.text(K::ServerUuid, uuid);
        }
        if gtid_set.is_some() {
            e.digest(K::GtidSet, set.as_bytes(), intervals);
        }
    })
    .with_actions(actions)
}

/// Compare the live server identity against the stored one.
///
/// - `FirstSeen`: store and continue (clean start or wiped state).
/// - `Same`: normal reconnect, nothing to do.
/// - `Changed`: run full failover reconciliation before returning.
///
/// Identity fetch, comparison, and persistence are correctness authority: any
/// failure fails closed (propagated), never mapped to `Same`. The live
/// identity is the run's verified lineage, proven on a control connection.
///
/// `prefetched` reuses an identity already verified by the caller (startup path)
/// so the live server is queried once; `None` fetches and verifies here (the
/// reconnect path).
async fn check_identity_post_reconnect(
    ctx: &mut RunCtx,
    prefetched: Option<ServerIdentity>,
    resume: &ResumeAt,
) -> SourceResult<()> {
    let expected = ctx.expected_uuid()?;
    let live = match prefetched {
        Some(live) => live,
        None => {
            // A reconnect's stream is open, nothing read yet: the server
            // may have restarted with another configuration.
            require_supported_server(
                ctx.capture.control(),
                ctx.dsn.current().expose(),
                &expected,
            )
            .await?;
            fetch_identity_verified_as(
                ctx.capture.control(),
                ctx.dsn.current().expose(),
                &expected,
            )
            .await?
        }
    };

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
        IdentityComparison::Same => {
            // A RESET BINARY LOGS AND GTIDS wipes the GTID history without
            // changing the server UUID.  Run the position check here too so
            // we catch that case on the first reconnect after a purge.
            // Skip when there is no GTID checkpoint (file/pos mode or fresh
            // start) to avoid false positives from the file-presence fallback.
            if ctx.checkpoint_gtid.is_some() {
                verify_gtid_position(ctx, &expected, REACHABILITY_RETRY_WINDOW)
                    .await?;
            }
        }
        IdentityComparison::Changed { previous, current } => {
            warn!(
                source_id = %ctx.source_id,
                prev = ?previous,
                new = ?current,
                "server identity changed - failover detected, reconciling"
            );
            run_failover_reconciliation(ctx, previous, current, resume).await?;
        }
    }

    Ok(())
}

/// The exact position a stream (re)opens from, which a failover must prove on
/// the new server.
#[derive(Debug, Clone)]
pub(crate) enum ResumeAt {
    Gtid(String),
    FilePos { file: String, pos: u64 },
}

impl ResumeAt {
    fn of(client: &BinlogClient) -> Self {
        if client.gtid_enabled {
            Self::Gtid(client.gtid_set.clone())
        } else {
            Self::FilePos {
                file: client.binlog_filename.clone(),
                pos: client.binlog_position.into(),
            }
        }
    }
}

/// Reconcile a failover from `previous` to `current` and only then make
/// `current` the verified lineage.
///
/// Cross-server failover is supported only in GTID mode: the exact GTID set
/// the stream resumes from must be proven executed by `current`
/// (`GTID_SUBSET` exactly 1); a file/position resume is never comparable
/// across servers and stops. Every live-server fact is read on ONE control
/// connection that first proves it is `current`.
///
/// The reconciliation record (loaded when a previous attempt persisted it,
/// else created) is the single source of the drift decision: drift is
/// derived from it and `on_schema_drift=halt` applied on every attempt.
/// Order: proof, record, halt, durable lineage edge (the expected server of
/// every later connection), schema reloads (failures stop: no stream opens),
/// and only then the identity record, so a restart after any failure
/// re-enters this path from the stored record. A crash before the lineage
/// edge keeps the previous lineage; after it, startup carries eligible GTID
/// checkpoints over.
async fn run_failover_reconciliation(
    ctx: &mut RunCtx,
    previous: ServerIdentity,
    current: ServerIdentity,
    resume: &ResumeAt,
) -> SourceResult<()> {
    let ServerIdentity::MySql(current_id) = &current else {
        return Err(SourceError::Lineage {
            details: format!("failover to a non-MySQL identity {current:?}")
                .into(),
        });
    };
    let current_uuid = current_id.server_uuid.clone();
    let resume_set = match resume {
        ResumeAt::Gtid(set) => set,
        ResumeAt::FilePos { file, pos } => {
            return Err(SourceError::Lineage {
                details: format!(
                    "failover from {previous:?} to {current_uuid} at \
                     {file}:{pos}: binlog positions are not comparable across \
                     servers; cross-server failover requires GTID mode"
                )
                .into(),
            });
        }
    };

    let mut conn = control_conn(
        ctx.capture.control(),
        Class::Position,
        ctx.dsn.current().expose(),
        &current_uuid,
    )
    .await
    .map_err(|e| e.into_source_error(&current_uuid))?;
    let record =
        failover_record(ctx, &mut conn, &previous, &current, resume_set).await;
    drop(conn);
    let record = record?;

    // Schema drift is not decided here: each table is checked lazily at its
    // first event under the new lineage (`mysql_failover_drift`), wildcard
    // tables included, against the shape proven at the failover position.
    let _ = record;

    // Reconciled: record the lineage edge (fail closed) and publish it - from
    // here on every connection must prove it is `current`.
    sync_registry_lineage(ctx, &current).await?;
    // Nothing opened to the previous server is used again: the idle
    // connection closes now, those in use when returned (bounded).
    ctx.capture
        .control()
        .drain(mysql_control::DRAIN_TIMEOUT)
        .await;

    // The failover position F for every table's lazy drift check, durable
    // before the identity record (an earlier anchor for this lineage transition,
    // e.g. recorded at startup before a snapshot replaced the checkpoint,
    // is kept). Tables are re-checked under the new lineage.
    let previous_lineage = mysql_registry_lineage(&previous)?.lineage_hash();
    let current_lineage =
        ctx.registry_scope.current()?.lineage().lineage_hash.clone();
    mysql_failover_drift::record_anchor(
        &ctx.registry_backend,
        &ctx.tenant,
        &ctx.source_id,
        &previous_lineage,
        Some(MySqlCheckpoint {
            file: String::new(),
            pos: 0,
            gtid_set: Some(resume_set.clone()),
            lineage: Some(current_lineage),
            snapshot_completed: None,
            snapshot_chain: None,
            commit_version: None,
        }),
    )
    .await
    .map_err(SourceError::Other)?;
    ctx.failover = None;
    ctx.drift_checked.clear();

    // Persist new identity only after everything above completed. Fail closed
    // if the durable write does not commit.
    ctx.identity_store
        .store(&ctx.source_id, &current)
        .await
        .map_err(SourceError::Other)?;

    // The stream resumes from the proven set: keep it (a later reconnect
    // must not lose the previous server's part of it). File/position
    // coordinates of the previous server mean nothing here.
    ctx.last_gtid = Some(GtidSet::parse(resume_set).ok_or_else(|| {
        SourceError::Checkpoint {
            details: format!("unparseable failover resume set {resume_set:?}")
                .into(),
        }
    })?);
    ctx.current_gtid = None;
    ctx.message_ordinal = 0;
    ctx.query_ordinal = 0;
    ctx.rows_ordinal = 0;
    ctx.last_file = String::new();
    ctx.last_pos = 0;

    info!(source_id = %ctx.source_id, "failover reconciliation complete");
    Ok(())
}

/// Prove the exact resume set on `conn` (verified as the failover candidate
/// by the caller), then return the reconciliation record: the one a previous
/// attempt persisted, else a new one built from the live columns of every
/// configured table read on `conn`.
async fn failover_record(
    ctx: &RunCtx,
    conn: &mut mysql_async::Conn,
    previous: &ServerIdentity,
    current: &ServerIdentity,
    resume_set: &str,
) -> SourceResult<crate::failover::reconciler::ReconciliationRecord> {
    mysql_health::require_gtid_executed(conn, resume_set)
        .await
        .map_err(|why| {
            let uuid = match current {
                ServerIdentity::MySql(id) => Some(id.server_uuid.as_str()),
                _ => None,
            };
            gtid_position_unavailable(
                &ctx.source_id,
                uuid,
                Some(resume_set),
                why.class,
                SourceError::Checkpoint {
                    details: format!(
                        "failover to {current:?}: the resume position \
                         {resume_set:?} is not proven on the new server \
                         ({why}). Re-snapshot required."
                    )
                    .into(),
                },
            )
        })?;

    if let Some(record) = ctx
        .reconciler
        .already_completed(&ctx.source_id, previous, current)
        .await
        .map_err(SourceError::Other)?
    {
        return Ok(record);
    }

    // No eager per-table schema diff (it skipped wildcard tables): drift
    // is checked lazily per table (`mysql_failover_drift`).
    let inputs: Vec<ReconcileInput> = Vec::new();

    // Diff against the last-known schemas of the lineage the source ran
    // under before this failover: the published scope while it still is
    // that lineage (reconnect), else its recorded predecessor (startup,
    // where the scope was established on the new server already).
    let scope_now = ctx.registry_scope.current()?;
    let prior_recorded;
    let prior = if scope_now.lineage().descriptor
        == mysql_registry_lineage(current)?
    {
        prior_recorded =
            previous_scope(&ctx.registry_backend, &ctx.tenant, &ctx.source_id)
                .await?;
        prior_recorded.as_ref()
    } else {
        Some(scope_now.as_ref())
    };
    ctx.reconciler
        .run(&ctx.source_id, previous, current, prior, &inputs)
        .await
        .map_err(SourceError::Other)
}

#[cfg(test)]
mod server_lineage_tests {
    //! R3-C8: the non-GTID fallback lineage fails closed on a zero server_id or
    //! an empty binlog file, rather than persisting an unverified anchor.
    use super::{PersistedLineage, mysql_server_lineage};

    #[test]
    fn rejects_zero_server_id() {
        assert!(
            mysql_server_lineage(0, "binlog.000001".into()).is_err(),
            "a zero server_id is an unverified lineage"
        );
    }

    #[test]
    fn rejects_empty_binlog_file() {
        assert!(
            mysql_server_lineage(5, String::new()).is_err(),
            "an empty binlog file must not be recorded as lineage"
        );
    }

    #[test]
    fn accepts_valid_server_and_file() {
        match mysql_server_lineage(5, "binlog.000007".into()) {
            Ok(PersistedLineage::MysqlServer { server_id, file }) => {
                assert_eq!(server_id, 5);
                assert_eq!(file, "binlog.000007");
            }
            other => panic!("expected a MysqlServer lineage, got {other:?}"),
        }
    }
}

#[cfg(test)]
mod compare_checkpoints_tests {
    use super::compare_mysql_checkpoints;
    use deltaforge_core::CheckpointOrder;

    fn cp(file: &str, pos: u64) -> Vec<u8> {
        format!(r#"{{"file":"{file}","pos":{pos},"gtid_set":null}}"#)
            .into_bytes()
    }

    /// A GTID position through `1-{through}`, with a table job's mark.
    fn job_cp(through: u64, mark: Option<(u64, u64, bool)>) -> Vec<u8> {
        let mut v = serde_json::json!({
            "file": "bin.000001",
            "pos": 4,
            "gtid_set": format!("3e11fa47-71ca-11e1-9e33-c80aa9429562:1-{through}"),
            "gtid_format": super::GTID_FORMAT,
        });
        if let Some((id, seq, done)) = mark {
            v["snapshot_job"] = serde_json::json!(
                {"id": id, "seq": seq, "done": done, "cursor": {}}
            );
        }
        serde_json::to_vec(&v).unwrap()
    }

    /// At one executed set a table job's marks order the positions (an
    /// unmarked one first, then by job, publish order, done mark); a larger
    /// set orders after them whatever its mark.
    #[test]
    fn job_marks_order_positions_at_one_executed_set() {
        let chain = [
            job_cp(10, None),
            job_cp(10, Some((1, 1, false))),
            job_cp(10, Some((1, 2, false))),
            job_cp(10, Some((1, 2, true))),
            job_cp(10, Some((2, 1, false))),
            job_cp(11, None),
            job_cp(12, Some((1, 1, false))),
        ];
        for w in chain.windows(2) {
            assert_eq!(
                compare_mysql_checkpoints(&w[0], &w[1]),
                CheckpointOrder::Before
            );
            assert_eq!(
                compare_mysql_checkpoints(&w[1], &w[0]),
                CheckpointOrder::After
            );
        }
        assert_eq!(
            compare_mysql_checkpoints(
                &job_cp(10, Some((1, 2, false))),
                &job_cp(10, Some((1, 2, false)))
            ),
            CheckpointOrder::Equal
        );
    }

    // Regression: the (file, pos) ordering must be preserved exactly through the
    // CheckpointOrder conversion.
    #[test]
    fn orders_by_pos_within_same_file() {
        assert_eq!(
            compare_mysql_checkpoints(
                &cp("bin.000001", 100),
                &cp("bin.000001", 200)
            ),
            CheckpointOrder::Before
        );
        assert_eq!(
            compare_mysql_checkpoints(
                &cp("bin.000001", 200),
                &cp("bin.000001", 100)
            ),
            CheckpointOrder::After
        );
        assert_eq!(
            compare_mysql_checkpoints(
                &cp("bin.000001", 100),
                &cp("bin.000001", 100)
            ),
            CheckpointOrder::Equal
        );
    }

    #[test]
    fn file_dominates_pos() {
        // A later file with a smaller pos is still After.
        assert_eq!(
            compare_mysql_checkpoints(
                &cp("bin.000002", 1),
                &cp("bin.000001", 999)
            ),
            CheckpointOrder::After
        );
    }

    #[test]
    fn malformed_is_incomparable_never_equal() {
        for bad in [&b"not json"[..], &b"{}"[..], br#"{"file":"x"}"#] {
            assert_eq!(
                compare_mysql_checkpoints(bad, &cp("bin.000001", 1)),
                CheckpointOrder::Incomparable
            );
            assert_eq!(
                compare_mysql_checkpoints(&cp("bin.000001", 1), bad),
                CheckpointOrder::Incomparable
            );
            assert_ne!(
                compare_mysql_checkpoints(bad, &cp("bin.000001", 1)),
                CheckpointOrder::Equal
            );
        }
    }

    fn gcp(file: &str, pos: u64, gtid: &str) -> Vec<u8> {
        format!(
            r#"{{"file":"{file}","pos":{pos},"gtid_set":"{gtid}","gtid_format":2}}"#
        )
            .into_bytes()
    }

    /// Lexical file order is wrong once the index outgrows its zero padding;
    /// the numeric index decides.
    #[test]
    fn binlog_index_is_numeric_not_lexical() {
        assert_eq!(
            compare_mysql_checkpoints(
                &cp("bin.999999", 500),
                &cp("bin.1000000", 4)
            ),
            CheckpointOrder::Before
        );
        assert_eq!(
            compare_mysql_checkpoints(&cp("bin.000010", 4), &cp("bin.9", 900)),
            CheckpointOrder::After
        );
    }

    #[test]
    fn different_binlog_bases_are_incomparable() {
        assert_eq!(
            compare_mysql_checkpoints(
                &cp("bin.000001", 1),
                &cp("other.000001", 1)
            ),
            CheckpointOrder::Incomparable
        );
    }

    /// A GTID checkpoint stored before exact GTID sets is refused: its set
    /// may claim transactions the server had not executed.
    #[test]
    fn a_gtid_checkpoint_without_the_exact_format_is_refused() {
        let u = "3e11fa47-71ca-11e1-9e33-c80aa9429562";
        let old =
            format!(r#"{{"file":"bin.000001","pos":4,"gtid_set":"{u}:1-13"}}"#);
        let err = super::classify_mysql_checkpoint(old.as_bytes()).unwrap_err();
        assert!(err.contains("written before exact GTID sets"), "{err}");
        assert!(err.contains("under a new source id"), "{err}");
        let other = format!(
            r#"{{"file":"bin.000001","pos":4,"gtid_set":"{u}:1-13","gtid_format":1}}"#
        );
        assert!(super::classify_mysql_checkpoint(other.as_bytes()).is_err());
        // Never ordered either: the runner refuses an incomparable fold.
        assert_eq!(
            compare_mysql_checkpoints(
                old.as_bytes(),
                &gcp("bin.000001", 4, &format!("{u}:1-13"))
            ),
            CheckpointOrder::Incomparable
        );
        // A file/position checkpoint carries no GTID set and is unaffected.
        assert!(matches!(
            super::classify_mysql_checkpoint(&cp("bin.000001", 4)),
            Ok(super::MyResumePosition::Stream(_))
        ));
        // What this version writes carries the format and reads back.
        let new = super::MySqlCheckpoint {
            file: "bin.000001".into(),
            pos: 4,
            gtid_set: Some(format!("{u}:1-8:13")),
            lineage: None,
            snapshot_completed: None,
            snapshot_chain: None,
            commit_version: None,
        };
        let raw = serde_json::to_vec(&new).unwrap();
        assert!(String::from_utf8_lossy(&raw).contains(r#""gtid_format":2"#));
        assert!(matches!(
            super::classify_mysql_checkpoint(&raw),
            Ok(super::MyResumePosition::Stream(c)) if c == new
        ));
    }

    /// GTID checkpoints are ordered by set inclusion; the file/pos they also
    /// carry does not override it.
    #[test]
    fn gtid_sets_order_by_inclusion() {
        let u = "3e11fa47-71ca-11e1-9e33-c80aa9429562";
        let small = gcp("bin.000009", 900, &format!("{u}:1-5"));
        let large = gcp("bin.000001", 4, &format!("{u}:1-9"));
        assert_eq!(
            compare_mysql_checkpoints(&small, &large),
            CheckpointOrder::Before
        );
        assert_eq!(
            compare_mysql_checkpoints(&large, &small),
            CheckpointOrder::After
        );
        assert_eq!(
            compare_mysql_checkpoints(&small, &small),
            CheckpointOrder::Equal
        );
        // Multi-line Executed_Gtid_Set formatting is accepted.
        let v = "4f2a0b1c-71ca-11e1-9e33-c80aa9429562";
        let a = gcp("bin.000001", 4, &format!("{u}:1-5,\\n{v}:1-2"));
        let b = gcp("bin.000001", 4, &format!("{u}:1-6,{v}:1-2"));
        assert_eq!(compare_mysql_checkpoints(&a, &b), CheckpointOrder::Before);
    }

    #[test]
    fn disjoint_gtid_sets_are_incomparable() {
        let u = "3e11fa47-71ca-11e1-9e33-c80aa9429562";
        let v = "4f2a0b1c-71ca-11e1-9e33-c80aa9429562";
        assert_eq!(
            compare_mysql_checkpoints(
                &gcp("bin.000001", 1, &format!("{u}:1-5")),
                &gcp("bin.000001", 2, &format!("{v}:1-5"))
            ),
            CheckpointOrder::Incomparable
        );
    }

    #[test]
    fn gtid_against_file_pos_is_incomparable() {
        let u = "3e11fa47-71ca-11e1-9e33-c80aa9429562";
        assert_eq!(
            compare_mysql_checkpoints(
                &gcp("bin.000001", 1, &format!("{u}:1-5")),
                &cp("bin.000002", 1)
            ),
            CheckpointOrder::Incomparable
        );
    }

    #[test]
    fn malformed_gtid_or_file_is_incomparable() {
        assert_eq!(
            compare_mysql_checkpoints(
                &gcp("bin.000001", 1, "not-a-gtid-set"),
                &gcp("bin.000001", 1, "not-a-gtid-set")
            ),
            CheckpointOrder::Incomparable
        );
        assert_eq!(
            compare_mysql_checkpoints(&cp("binlog", 1), &cp("binlog", 1)),
            CheckpointOrder::Incomparable
        );
    }

    const LA: &str = "0123456789abcdef0123456789abcdef";
    const LB: &str = "fedcba9876543210fedcba9876543210";

    /// Identical but malformed lineage strings never make two checkpoints
    /// comparable.
    #[test]
    fn malformed_lineages_are_incomparable_even_when_identical() {
        for bad in ["lineage-a", "0123456789ABCDEF0123456789ABCDEF", ""] {
            let a = lcp("binlog.000010", 400, None, bad);
            assert_eq!(
                compare_mysql_checkpoints(&a, &a),
                CheckpointOrder::Incomparable,
                "{bad:?}"
            );
        }
    }

    fn lcp(file: &str, pos: u64, gtid: Option<&str>, lineage: &str) -> Vec<u8> {
        serde_json::to_vec(&super::MySqlCheckpoint {
            file: file.into(),
            pos,
            gtid_set: gtid.map(str::to_string),
            lineage: Some(lineage.into()),
            snapshot_completed: None,
            snapshot_chain: None,
            commit_version: None,
        })
        .unwrap()
    }

    /// The same coordinates on two different servers are never ordered - in
    /// file/pos mode (identical binlog names are common) and in GTID mode.
    #[test]
    fn same_coordinates_on_different_lineages_are_incomparable() {
        let u = "3e11fa47-71ca-11e1-9e33-c80aa9429562";
        let g = format!("{u}:1-5");
        for gtid in [None, Some(g.as_str())] {
            let a = lcp("binlog.000010", 400, gtid, LA);
            let b = lcp("binlog.000010", 400, gtid, LB);
            assert_eq!(
                compare_mysql_checkpoints(&a, &b),
                CheckpointOrder::Incomparable,
                "gtid {gtid:?}"
            );
            let later = lcp("binlog.000011", 4, gtid, LB);
            assert_eq!(
                compare_mysql_checkpoints(&a, &later),
                CheckpointOrder::Incomparable,
                "gtid {gtid:?}"
            );
        }
    }

    #[test]
    fn same_lineage_orders_by_position() {
        let u = "3e11fa47-71ca-11e1-9e33-c80aa9429562";
        assert_eq!(
            compare_mysql_checkpoints(
                &lcp("binlog.000010", 400, None, LA),
                &lcp("binlog.000011", 4, None, LA)
            ),
            CheckpointOrder::Before
        );
        assert_eq!(
            compare_mysql_checkpoints(
                &lcp("binlog.000010", 400, Some(&format!("{u}:1-9")), LA),
                &lcp("binlog.000010", 400, Some(&format!("{u}:1-5")), LA)
            ),
            CheckpointOrder::After
        );
    }

    /// A lineage-bearing checkpoint and a legacy one are never ordered; two
    /// legacy checkpoints keep the position comparison.
    #[test]
    fn legacy_and_lineage_checkpoints_do_not_mix() {
        let u = "3e11fa47-71ca-11e1-9e33-c80aa9429562";
        let g = format!("{u}:1-5");
        assert_eq!(
            compare_mysql_checkpoints(
                &lcp("binlog.000010", 400, None, LA),
                &cp("binlog.000011", 4)
            ),
            CheckpointOrder::Incomparable
        );
        assert_eq!(
            compare_mysql_checkpoints(
                &gcp("binlog.000010", 400, &g),
                &lcp("binlog.000010", 400, Some(&g), LA)
            ),
            CheckpointOrder::Incomparable
        );
        assert_eq!(
            compare_mysql_checkpoints(
                &cp("binlog.000010", 400),
                &cp("binlog.000011", 4)
            ),
            CheckpointOrder::Before
        );
    }

    /// Checkpoints written before lineage existed still parse.
    #[test]
    fn pre_lineage_checkpoint_bytes_parse_as_legacy() {
        let cp: super::MySqlCheckpoint = serde_json::from_slice(
            br#"{"file":"binlog.000001","pos":4,"gtid_set":null}"#,
        )
        .unwrap();
        assert_eq!(cp.lineage, None);
    }

    #[test]
    fn well_formed_is_reflexively_equal() {
        assert_eq!(
            compare_mysql_checkpoints(
                &cp("bin.000001", 42),
                &cp("bin.000001", 42)
            ),
            CheckpointOrder::Equal
        );
    }
}

#[cfg(test)]
mod identity_fail_closed_tests {
    //! R3-C2: MySQL live identity fetch fails closed.
    //!
    //! Container-backed failover behaviour (identity change detection, GTID tail
    //! switch, reconciliation) is covered by `tests/failover_e2e.rs`. Here we
    //! prove the shared `fetch_identity_verified` helper - used by both the
    //! pre-connect and post-reconnect paths - refuses to return when the live
    //! identity query cannot reach the server, instead of yielding an absent
    //! identity that would let the stream open on an unverified lineage.
    use super::fetch_identity_verified;

    // Port 1 is not bound; the connect is refused fast (ECONNREFUSED).
    const UNREACHABLE_DSN: &str = "mysql://root:none@127.0.0.1:1/none";

    #[tokio::test]
    async fn fetch_identity_verified_fails_closed_when_query_unavailable() {
        let err = fetch_identity_verified(
            &super::mysql_control::ControlPool::standalone("unreachable"),
            UNREACHABLE_DSN,
        )
        .await
        .expect_err("unreachable server must fail closed");
        let msg = err.to_string();
        assert!(
            msg.contains("refusing to stream"),
            "error should refuse to stream on unverified identity, got: {msg}"
        );
    }
}

#[cfg(test)]
mod snapshot_completion_tests {
    //! The #131 rules a legacy snapshot is proven complete by (design
    //! section 10), as the driver applies them with MySQL's order.
    use super::*;
    use crate::snapshot_driver::{SinkState, legacy_state};

    const UUID: &str = "3E11FA47-71CA-11E1-9E33-C80AA9429562";
    const LINEAGE: &str = "0123456789abcdef0123456789abcdef";

    fn at(set: &str) -> MySqlCheckpoint {
        MySqlCheckpoint {
            file: "mysql-bin.000003".into(),
            pos: 100,
            gtid_set: Some(format!("{UUID}:{set}")),
            lineage: Some(LINEAGE.into()),
            snapshot_completed: None,
            snapshot_chain: None,
            commit_version: None,
        }
    }

    fn marked(set: &str, generation: u64) -> MySqlCheckpoint {
        MySqlCheckpoint {
            snapshot_completed: Some(generation),
            ..at(set)
        }
    }

    /// Whether `cp` proves the legacy snapshot of generation `generation`
    /// (`0`: its progress recorded none) anchored at `1-5` complete.
    fn proven(generation: u64, cp: &MySqlCheckpoint) -> bool {
        legacy_state(
            &MyOrder,
            Some(&serde_json::to_vec(cp).unwrap()),
            &at("1-5"),
            (generation != 0).then_some(generation),
        ) == SinkState::AtOrPast
    }

    #[test]
    fn completion_is_proven_only_at_the_anchor_or_strictly_after_it() {
        // The completing checkpoint of this generation, at the anchor.
        assert!(proven(3, &marked("1-5", 3)));
        // Unmarked and strictly after the anchor (CDC past it).
        assert!(proven(3, &at("1-9")));

        // Marked for another generation, or not at the anchor.
        assert!(!proven(3, &marked("1-5", 2)));
        assert!(!proven(3, &marked("1-9", 3)));
        // Unmarked at the anchor (what earlier releases committed), or before.
        assert!(!proven(3, &at("1-5")));
        assert!(!proven(3, &at("1-2")));
        // Another server (lineage), or incomparable (file/pos vs GTID).
        let foreign = MySqlCheckpoint {
            lineage: Some("fedcba9876543210fedcba9876543210".into()),
            ..at("1-9")
        };
        assert!(!proven(3, &foreign));
        let file_pos = MySqlCheckpoint {
            gtid_set: None,
            pos: 900,
            ..at("1-9")
        };
        assert!(!proven(3, &file_pos));
        // No checkpoint at all.
        assert_eq!(
            legacy_state(&MyOrder, None, &at("1-5"), Some(3)),
            SinkState::Behind
        );
    }

    #[test]
    fn a_record_without_a_generation_proves_only_past_the_anchor() {
        // A record without a generation proves completion only past the
        // anchor, never by a mark.
        assert!(!proven(0, &marked("1-5", 0)));
        assert!(proven(0, &at("1-9")));
    }
}

#[cfg(test)]
mod my_completion_tests {
    use super::{MyOrder, MySqlCheckpoint};
    use crate::snapshot_driver::{SinkState, sink_state};

    fn at(gtid: &str) -> MySqlCheckpoint {
        MySqlCheckpoint {
            file: "bin.000003".into(),
            pos: 100,
            gtid_set: Some(format!(
                "3E11FA47-71CA-11E1-9E33-C80AA9429562:{gtid}"
            )),
            lineage: Some("0123456789abcdef0123456789abcdef".into()),
            snapshot_completed: None,
            snapshot_chain: None,
            commit_version: None,
        }
    }

    fn marked(gtid: &str, chain: &str, g: u64) -> Vec<u8> {
        serde_json::to_vec(&MySqlCheckpoint {
            snapshot_completed: Some(g),
            snapshot_chain: Some(chain.into()),
            ..at(gtid)
        })
        .unwrap()
    }

    /// The completing position counts only at exactly the anchor, for the
    /// generation and chain it names.
    #[test]
    fn a_completion_is_bound_to_its_chain_and_exact_anchor() {
        let anchor = at("1-5");
        let state = |raw: &[u8]| {
            sink_state(&MyOrder, Some(raw), "ch", 4, Some(&anchor), false)
        };
        assert_eq!(state(&marked("1-5", "ch", 4)), SinkState::AtOrPast);
        assert_eq!(state(&marked("1-5", "ch", 3)), SinkState::Behind);
        assert_eq!(state(&marked("1-5", "other", 4)), SinkState::Foreign);
        assert_eq!(state(&marked("1-7", "ch", 4)), SinkState::Foreign);
        let after = serde_json::to_vec(&at("1-9")).unwrap();
        assert_eq!(state(&after), SinkState::AtOrPast);
        let at_anchor = serde_json::to_vec(&at("1-5")).unwrap();
        assert_eq!(state(&at_anchor), SinkState::Behind, "unmarked");
        // A #131 mark (no chain) completes only the generation it names (a
        // legacy generation upgraded in place keeps its number).
        let legacy = |g| {
            serde_json::to_vec(&MySqlCheckpoint {
                snapshot_completed: Some(g),
                ..at("1-5")
            })
            .unwrap()
        };
        assert_eq!(state(&legacy(4)), SinkState::AtOrPast);
        assert_eq!(state(&legacy(3)), SinkState::Behind);
    }
}

/// MySQL's per-table activation streams are on the state store's list of
/// streams looked up without a capture index.
#[cfg(test)]
mod short_capture_stream_tests {
    #[test]
    fn activation_streams_are_on_the_store_list() {
        assert!(
            storage::sqlite::SHORT_CAPTURE_STREAM_NAMESPACES
                .contains(&super::mysql_activation::ACTIVATION_NS)
        );
    }
}
