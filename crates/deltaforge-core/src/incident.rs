//! Operator-facing incidents: one structured description of a condition that
//! stops a pipeline (or degrades it), shared by every connector.
//!
//! An incident is built from closed vocabularies only - reason, cause, action
//! and evidence-key enums - plus allow-listed evidence values, so what is
//! stored and served never contains an error's free text (driver messages can
//! carry DSNs, SQL, row values or paths). The human-readable explanation is
//! generated from those fields, never stored separately.
//!
//! A component raises a blocking incident by returning an error that carries an
//! [`IncidentDraft`] around its typed cause; the pipeline supervisor turns the
//! draft into the durable record once. Identity is deterministic: the same
//! condition (same reason and discriminator, which includes the durable epoch
//! or boundary it is about) is the same incident across retries and restarts,
//! and a later independent occurrence is a new one.

use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fmt;

/// Why an incident exists. Wire names are stable.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    serde::Serialize,
    serde::Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum ReasonCode {
    /// A PostgreSQL source reached another cluster (or a replaced database).
    PgDifferentCluster,
    /// A PostgreSQL resume position cannot be proven available on the server.
    PgContinuityUnproven,
    /// A PostgreSQL 17+ replication slot is not a failover slot: the source
    /// runs, but cannot continue across a failover.
    PgFailoverSlotUnavailable,
    /// A MySQL resume position (GTID set) is not available on the server.
    MysqlGtidPositionUnavailable,
    /// `on_schema_drift = halt` stopped on a schema change it could not accept.
    SchemaDriftBlocked,
    /// A sink write was submitted but its outcome is unknown.
    SinkAckUncertain,
    /// A sink could not represent an event's value exactly in its target
    /// encoding (for example an Avro field): no record was produced.
    SinkConversionFailed,
    /// A sink's schema registry rejected a schema as incompatible with the
    /// subject's registered versions: no record was produced.
    SinkSchemaRejected,
    /// A failure no mapping classifies yet.
    UnclassifiedFailure,
    /// The pipeline's open-incident limit was reached; this record counts the
    /// incidents not kept individually.
    IncidentOverflow,
    /// A sink is behind a completed snapshot generation (outside the policy
    /// that completed it, or added later): it will not receive that
    /// generation's remaining rows.
    SinkSnapshotIncomplete,
    /// An incomplete snapshot generation was replaced by the next one (for
    /// example its commit policy or sink cohort changed).
    SnapshotReplaced,
    /// A snapshot's anchor is no longer, or soon not, retained by the source.
    SnapshotAnchorUnavailable,
    /// Snapshot state is unreadable, of an unknown format, or written by
    /// another owner.
    SnapshotStateInvalid,
    /// A snapshot exceeded a hard resource bound.
    SnapshotBoundExceeded,
    /// A snapshot is approaching a resource bound.
    SnapshotBoundWarning,
    /// A PostgreSQL catalog session could not be proven to reach the node
    /// and live walsender of the stream at the Relation's position.
    PgCatalogVisibilityUnproven,
    /// A PostgreSQL capture-time catalog annotation could not be recorded
    /// (rows are unaffected).
    PgAnnotationUnavailable,
    /// A tracked PostgreSQL table uses an unsupported feature (for example a
    /// stored generated column).
    PgTableUnsupported,
    /// The source's PostgreSQL publication is not registered, or changed
    /// since the registration the source accepted.
    PgPublicationChanged,
    /// The database's publication enforcement is missing or tampered with.
    PgPublicationEnforcement,
    /// A source value cannot be decoded exactly by its column's declared
    /// type: no event of its transaction is delivered.
    SourceDecodeFailed,
    /// A sink destination written by key (a ClickHouse table, an
    /// Elasticsearch index) is bound to another source relation, was
    /// replaced since it was bound, or holds rows without a binding: nothing
    /// of the batch was delivered.
    SinkDestinationConflict,
    /// A database sink's target table differs from the source table's
    /// schema version in a way the sink cannot change exactly (a possible
    /// rename, an added column whose default is not known, a type change
    /// that can change values): nothing of the batch was written.
    TargetSchemaChange,
    /// A MongoDB resume position is no longer in the oplog: the source
    /// cannot continue without losing changes.
    MongodbHistoryLost,
    /// A MongoDB change event has no post-image (or no required
    /// pre-image): the collection's `changeStreamPreAndPostImages` is off
    /// or the image expired.
    MongodbImageMissing,
    /// A MongoDB collection was renamed into the selection: the source
    /// cannot know its documents.
    MongodbCollectionRenamed,
    /// A MongoDB source reached another replica set (or cluster) than its
    /// checkpoint's.
    MongodbLineageChanged,
    /// Two documents of a sharded MongoDB collection have the same `_id`
    /// (on different shards): the copy, ordered by `_id`, cannot tell them
    /// apart.
    MongodbDuplicateId,
    /// A PostgreSQL replication message is larger than the source's
    /// configured message limit: the stream stopped before it.
    PgMessageTooLarge,
    /// A MySQL activation window could not lock its tables' metadata for
    /// their schema capture (a DDL holds a lock) within its attempts: no
    /// event of the window was delivered.
    MysqlCaptureContention,
    /// A new state item exceeds the store's item limit: the source stopped
    /// before writing anything of the batch it belongs to.
    StateItemTooLarge,
    /// A MySQL table's state, from capture through commit, exceeds the
    /// per-table limit: no activation window can take it.
    MysqlTableStateTooLarge,
    /// A MySQL table's registry needs more reads than one plan allows (for
    /// example thousands of lineages): no activation window can take it.
    MysqlTableRegistryTooLarge,
    /// A MySQL schema capture could not get a control-plane connection
    /// within its wait: the runner's budget or the source's pool stayed
    /// full. Nothing of the window or drift check was delivered.
    MysqlControlPlaneSaturated,
    /// A MySQL table's activation timeline (its records and the barriers
    /// that apply) exceeds the per-timeline limit: it is never loaded
    /// whole, and the table's rows cannot be decoded.
    MysqlTimelineTooLarge,
    /// A MySQL DDL's forward proof could not be completed: retried in place
    /// while a transient failure lasts (auto retry), then the source stops
    /// before the DDL is emitted or checkpointed (operator action), as it
    /// does at once for an authentication or authorization failure.
    MysqlForwardProofUnavailable,
    /// A MySQL snapshot's anchor kept being refused: a statement that can
    /// change the snapshot's plan ran while each attempt was taken. Retried
    /// for at least 30 s; then the source stops before any row (auto
    /// retry on restart).
    MysqlSnapshotAnchorRefused,
    /// A MariaDB snapshot's anchor kept being refused, as
    /// [`Self::MysqlSnapshotAnchorRefused`].
    MariadbSnapshotAnchorRefused,
    /// A snapshot strategy needs a source setting the server does not have
    /// (MySQL `online`: `gtid_mode = ON`, `binlog_row_image = FULL`): the
    /// source stopped before any row.
    SnapshotRequirementUnmet,
    /// An exactly-once Kafka sink could not commit a source transaction
    /// delivered in pieces as one Kafka transaction.
    SplitTransactionFailed,
    /// A processor failed on a batch: nothing of the batch was delivered and
    /// the checkpoint stays before it.
    ProcessorFailed,
    /// A document does not fit the promoted version its data contract
    /// enforces (`enforce: fail`, or `dlq` without a usable DLQ).
    DocumentContractViolated,
}

impl ReasonCode {
    /// Every reason (bounded metric label values).
    pub const ALL: [ReasonCode; 43] = [
        Self::PgDifferentCluster,
        Self::PgContinuityUnproven,
        Self::PgFailoverSlotUnavailable,
        Self::MysqlGtidPositionUnavailable,
        Self::SchemaDriftBlocked,
        Self::SinkAckUncertain,
        Self::SinkConversionFailed,
        Self::SinkSchemaRejected,
        Self::UnclassifiedFailure,
        Self::IncidentOverflow,
        Self::SinkSnapshotIncomplete,
        Self::SnapshotReplaced,
        Self::SnapshotAnchorUnavailable,
        Self::SnapshotStateInvalid,
        Self::SnapshotBoundExceeded,
        Self::SnapshotBoundWarning,
        Self::PgCatalogVisibilityUnproven,
        Self::PgAnnotationUnavailable,
        Self::PgTableUnsupported,
        Self::PgPublicationChanged,
        Self::PgPublicationEnforcement,
        Self::SourceDecodeFailed,
        Self::SinkDestinationConflict,
        Self::TargetSchemaChange,
        Self::MongodbHistoryLost,
        Self::MongodbImageMissing,
        Self::MongodbCollectionRenamed,
        Self::MongodbLineageChanged,
        Self::MongodbDuplicateId,
        Self::PgMessageTooLarge,
        Self::MysqlCaptureContention,
        Self::StateItemTooLarge,
        Self::MysqlTableStateTooLarge,
        Self::MysqlTableRegistryTooLarge,
        Self::MysqlControlPlaneSaturated,
        Self::MysqlTimelineTooLarge,
        Self::MysqlForwardProofUnavailable,
        Self::MysqlSnapshotAnchorRefused,
        Self::MariadbSnapshotAnchorRefused,
        Self::SnapshotRequirementUnmet,
        Self::SplitTransactionFailed,
        Self::ProcessorFailed,
        Self::DocumentContractViolated,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::PgDifferentCluster => "pg_different_cluster",
            Self::PgContinuityUnproven => "pg_continuity_unproven",
            Self::PgFailoverSlotUnavailable => "pg_failover_slot_unavailable",
            Self::MysqlGtidPositionUnavailable => {
                "mysql_gtid_position_unavailable"
            }
            Self::SchemaDriftBlocked => "schema_drift_blocked",
            Self::SinkAckUncertain => "sink_ack_uncertain",
            Self::SinkConversionFailed => "sink_conversion_failed",
            Self::SinkSchemaRejected => "sink_schema_rejected",
            Self::UnclassifiedFailure => "unclassified_failure",
            Self::IncidentOverflow => "incident_overflow",
            Self::SinkSnapshotIncomplete => "sink_snapshot_incomplete",
            Self::SnapshotReplaced => "snapshot_replaced",
            Self::SnapshotAnchorUnavailable => "snapshot_anchor_unavailable",
            Self::SnapshotStateInvalid => "snapshot_state_invalid",
            Self::SnapshotBoundExceeded => "snapshot_bound_exceeded",
            Self::SnapshotBoundWarning => "snapshot_bound_warning",
            Self::PgCatalogVisibilityUnproven => {
                "pg_catalog_visibility_unproven"
            }
            Self::PgAnnotationUnavailable => "pg_annotation_unavailable",
            Self::PgTableUnsupported => "pg_table_unsupported",
            Self::PgPublicationChanged => "pg_publication_changed",
            Self::PgPublicationEnforcement => "pg_publication_enforcement",
            Self::SourceDecodeFailed => "source_decode_failed",
            Self::SinkDestinationConflict => "sink_destination_conflict",
            Self::TargetSchemaChange => "target_schema_change",
            Self::MongodbHistoryLost => "mongodb_history_lost",
            Self::MongodbImageMissing => "mongodb_image_missing",
            Self::MongodbCollectionRenamed => "mongodb_collection_renamed",
            Self::MongodbLineageChanged => "mongodb_lineage_changed",
            Self::MongodbDuplicateId => "mongodb_duplicate_id",
            Self::PgMessageTooLarge => "pg_message_too_large",
            Self::MysqlCaptureContention => "mysql_capture_contention",
            Self::StateItemTooLarge => "state_item_too_large",
            Self::MysqlTableStateTooLarge => "mysql_table_state_too_large",
            Self::MysqlTableRegistryTooLarge => {
                "mysql_table_registry_too_large"
            }
            Self::MysqlControlPlaneSaturated => "mysql_control_plane_saturated",
            Self::MysqlTimelineTooLarge => "mysql_timeline_too_large",
            Self::MysqlForwardProofUnavailable => {
                "mysql_forward_proof_unavailable"
            }
            Self::MysqlSnapshotAnchorRefused => "mysql_snapshot_anchor_refused",
            Self::MariadbSnapshotAnchorRefused => {
                "mariadb_snapshot_anchor_refused"
            }
            Self::SnapshotRequirementUnmet => "snapshot_requirement_unmet",
            Self::SplitTransactionFailed => "split_transaction_failed",
            Self::ProcessorFailed => "processor_failed",
            Self::DocumentContractViolated => "document_contract_violated",
        }
    }
}

/// Whether the condition can clear without an operator.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    serde::Serialize,
    serde::Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum Retryability {
    /// Transient: a retry or restart can clear it.
    AutoRetry,
    /// An operator must change something (routing, configuration, data).
    OperatorAction,
    /// Cannot clear for this source epoch.
    Terminal,
}

impl Retryability {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::AutoRetry => "auto_retry",
            Self::OperatorAction => "operator_action",
            Self::Terminal => "terminal",
        }
    }
}

/// What is known about the data at the point of the incident.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    serde::Serialize,
    serde::Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum SafetyState {
    /// Stopped before crossing the known-safe boundary.
    HaltedSafe,
    /// Stopped, but an external side effect may have occurred.
    HaltedUncertain,
    /// Still processing correctly; a non-safety capability is degraded.
    RunningDegraded,
}

impl SafetyState {
    /// Every safety state (bounded metric label values).
    pub const ALL: [SafetyState; 3] = [
        Self::HaltedSafe,
        Self::HaltedUncertain,
        Self::RunningDegraded,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::HaltedSafe => "halted_safe",
            Self::HaltedUncertain => "halted_uncertain",
            Self::RunningDegraded => "running_degraded",
        }
    }

    /// Whether the pipeline is stopped by it.
    pub fn is_blocking(self) -> bool {
        !matches!(self, Self::RunningDegraded)
    }
}

/// A recommended operator action. Wire names are stable.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    serde::Serialize,
    serde::Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum ActionCode {
    VerifyEndpoint,
    UseNewSourceId,
    Resnapshot,
    RestoreMissingTransactions,
    ReviewSchemaChange,
    RestartWithAdapt,
    VerifySinkState,
    InspectLogs,
    EnableFailoverSlot,
    /// Adopt the server's current timeline for checkpoints written before
    /// continuity was recorded (recovery operation `pg-adopt-timeline`).
    AdoptTimeline,
    /// Give a sink a fresh baseline (a re-snapshot reaching it, or a
    /// re-bootstrap from another sink).
    RebootstrapSink,
    /// Run the database-wide publication maintenance procedure (recovery
    /// operation `pg-publication-maintenance`).
    PublicationMaintenance,
    /// Raise the source's message limit (`max_message_bytes`) above the
    /// refused message, then restart.
    RaiseMessageLimit,
}

/// The pipeline part that raised it.
#[derive(
    Debug, Clone, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize,
)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Component {
    Source {
        id: String,
    },
    Sink {
        id: String,
    },
    Coordinator,
    /// The pipeline as a whole (e.g. its incident overflow record).
    Pipeline,
}

impl fmt::Display for Component {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Source { id } => write!(f, "source {}", safe_or_redacted(id)),
            Self::Sink { id } => write!(f, "sink {}", safe_or_redacted(id)),
            Self::Coordinator => f.write_str("coordinator"),
            Self::Pipeline => f.write_str("pipeline"),
        }
    }
}

/// The classified underlying cause (from the error's type, never its text).
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    serde::Serialize,
    serde::Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum CauseCode {
    SourceTimeout,
    SourceConnect,
    SourceAuth,
    SourcePermission,
    SourceNotFound,
    SourceIo,
    SourceCheckpoint,
    SourceIncompatible,
    SourceSchema,
    SourceLineage,
    SourceBackpressure,
    SourceOther,
    SourcePanicked,
    /// The source task ended without an error and without being stopped.
    SourceEnded,
    SinkConnect,
    SinkAuth,
    SinkIo,
    SinkSerialization,
    SinkBackpressure,
    SinkRouting,
    SinkFatal,
    SinkOther,
    OversizedTransaction,
    /// A replay-capture envelope over `journal.replay.max_envelope_bytes`.
    OversizedReplayEnvelope,
    TransactionProtocol,
    /// A processor failed on a batch.
    ProcessorFailed,
    /// A document broke its data contract.
    DocumentContract,
    CoordinatorOther,
    /// The coordinator stopped on its own without an error.
    CoordinatorEnded,
    /// The pipeline's incident limit (overflow accounting).
    IncidentLimit,
}

impl CauseCode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::SourceTimeout => "source_timeout",
            Self::SourceConnect => "source_connect",
            Self::SourceAuth => "source_auth",
            Self::SourcePermission => "source_permission",
            Self::SourceNotFound => "source_not_found",
            Self::SourceIo => "source_io",
            Self::SourceCheckpoint => "source_checkpoint",
            Self::SourceIncompatible => "source_incompatible",
            Self::SourceSchema => "source_schema",
            Self::SourceLineage => "source_lineage",
            Self::SourceBackpressure => "source_backpressure",
            Self::SourceOther => "source_other",
            Self::SourcePanicked => "source_panicked",
            Self::SourceEnded => "source_ended",
            Self::SinkConnect => "sink_connect",
            Self::SinkAuth => "sink_auth",
            Self::SinkIo => "sink_io",
            Self::SinkSerialization => "sink_serialization",
            Self::SinkBackpressure => "sink_backpressure",
            Self::SinkRouting => "sink_routing",
            Self::SinkFatal => "sink_fatal",
            Self::SinkOther => "sink_other",
            Self::OversizedTransaction => "oversized_transaction",
            Self::OversizedReplayEnvelope => "oversized_replay_envelope",
            Self::TransactionProtocol => "transaction_protocol",
            Self::ProcessorFailed => "processor_failed",
            Self::DocumentContract => "document_contract",
            Self::CoordinatorOther => "coordinator_other",
            Self::CoordinatorEnded => "coordinator_ended",
            Self::IncidentLimit => "incident_limit",
        }
    }
}

/// Allow-listed evidence keys. Wire names are stable.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    serde::Serialize,
    serde::Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum EvidenceKey {
    SourceId,
    SinkId,
    Slot,
    ExpectedSystemIdentifier,
    LiveSystemIdentifier,
    ExpectedDatabaseOid,
    LiveDatabaseOid,
    LineageTransition,
    CheckpointPosition,
    ServerUuid,
    GtidSet,
    Table,
    SchemaChange,
    Policy,
    ReasonClass,
    BatchBoundary,
    Attempts,
    BlockingCount,
    ObjectKey,
    ExpectedGeneration,
    ContentIdentity,
    SlotRestartPosition,
    SlotConfirmedPosition,
    RecordedTimeline,
    LiveTimeline,
    TimelineSwitchPosition,
    WalFlushPosition,
    ReadPosition,
    CheckpointChain,
    CheckpointTransition,
    RecordedChain,
    RecordedTransition,
    SnapshotChain,
    TargetPosition,
    Publication,
    Column,
    SourceType,
    TargetType,
    Subject,
    /// A sink destination (an index, a table), as the sink names it.
    Destination,
    /// A source relation's canonical identity.
    Relation,
    /// The relation a destination is bound to.
    BoundRelation,
    /// A digest of a destination's owner identity.
    Owner,
    /// A message's payload size, in bytes.
    MessageBytes,
    /// A configured message size limit, in bytes.
    MessageLimit,
    /// A state item's or a table's state size, in bytes.
    StateBytes,
    /// The limit that size exceeds, in bytes.
    StateLimit,
    /// A SHA-256 of a state item's namespace and key.
    KeyDigest,
    /// The reads one table's registration needs.
    ReadItems,
    /// A source server setting, by its name.
    Setting,
    /// The value a source server setting has.
    SettingValue,
    /// The value a source server setting needs.
    RequiredValue,
    /// A source transaction id (as in `transaction.id`).
    TransactionId,
    /// How many pieces of a split source transaction were delivered.
    Pieces,
    /// A processor's id (as in the pipeline's `processors`).
    ProcessorId,
    /// A sensed document key (`<namespace.table>:<column>`).
    DocumentKey,
    /// A path inside a document (`$.a.b[]`).
    DocumentPath,
    /// The type a schema expects at a path.
    ExpectedType,
    /// The type found at a path (never the value).
    ObservedType,
}

impl EvidenceKey {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::SourceId => "source_id",
            Self::SinkId => "sink_id",
            Self::Slot => "slot",
            Self::ExpectedSystemIdentifier => "expected_system_identifier",
            Self::LiveSystemIdentifier => "live_system_identifier",
            Self::ExpectedDatabaseOid => "expected_database_oid",
            Self::LiveDatabaseOid => "live_database_oid",
            Self::LineageTransition => "lineage_transition",
            Self::CheckpointPosition => "checkpoint_position",
            Self::ServerUuid => "server_uuid",
            Self::GtidSet => "gtid_set",
            Self::Table => "table",
            Self::SchemaChange => "schema_change",
            Self::Policy => "policy",
            Self::ReasonClass => "reason_class",
            Self::BatchBoundary => "batch_boundary",
            Self::Attempts => "attempts",
            Self::BlockingCount => "blocking_count",
            Self::ObjectKey => "object_key",
            Self::ExpectedGeneration => "expected_generation",
            Self::ContentIdentity => "content_identity",
            Self::SlotRestartPosition => "slot_restart_position",
            Self::SlotConfirmedPosition => "slot_confirmed_position",
            Self::RecordedTimeline => "recorded_timeline",
            Self::LiveTimeline => "live_timeline",
            Self::TimelineSwitchPosition => "timeline_switch_position",
            Self::WalFlushPosition => "wal_flush_position",
            Self::ReadPosition => "read_position",
            Self::CheckpointChain => "checkpoint_chain",
            Self::CheckpointTransition => "checkpoint_transition",
            Self::RecordedChain => "recorded_chain",
            Self::RecordedTransition => "recorded_transition",
            Self::SnapshotChain => "snapshot_chain",
            Self::TargetPosition => "target_position",
            Self::Publication => "publication",
            Self::Column => "column",
            Self::SourceType => "source_type",
            Self::TargetType => "target_type",
            Self::Subject => "subject",
            Self::Destination => "destination",
            Self::Relation => "relation",
            Self::BoundRelation => "bound_relation",
            Self::Owner => "owner",
            Self::MessageBytes => "message_bytes",
            Self::MessageLimit => "message_limit",
            Self::StateBytes => "state_bytes",
            Self::StateLimit => "state_limit",
            Self::KeyDigest => "key_digest",
            Self::ReadItems => "read_items",
            Self::Setting => "setting",
            Self::SettingValue => "setting_value",
            Self::RequiredValue => "required_value",
            Self::TransactionId => "transaction_id",
            Self::Pieces => "pieces",
            Self::ProcessorId => "processor_id",
            Self::DocumentKey => "document_key",
            Self::DocumentPath => "document_path",
            Self::ExpectedType => "expected_type",
            Self::ObservedType => "observed_type",
        }
    }
}

/// An evidence value: short safe text, a count, or a digest standing for a
/// value too large (or not safe) to expose.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum EvidenceValue {
    Text { value: String },
    Count { value: u64 },
    Digest { sha256: String, items: u64 },
}

impl fmt::Display for EvidenceValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Text { value } => f.write_str(value),
            Self::Count { value } => write!(f, "{value}"),
            Self::Digest { sha256, items } => {
                write!(f, "sha256:{} ({items} item(s))", &sha256[..16])
            }
        }
    }
}

/// Longest text an evidence value may hold.
pub const MAX_EVIDENCE_TEXT: usize = 256;
/// Most evidence entries an incident may hold.
pub const MAX_EVIDENCE_ENTRIES: usize = 16;

fn is_safe_text(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= MAX_EVIDENCE_TEXT
        && s.chars().all(|c| {
            c.is_ascii_alphanumeric()
                || matches!(c, '_' | '-' | '.' | ':' | '/' | ',' | '+' | '@')
        })
}

fn safe_or_redacted(s: &str) -> &str {
    if is_safe_text(s) { s } else { "<redacted>" }
}

fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

/// Bounded, allow-listed evidence. Text that is too long or contains
/// characters outside identifiers/positions is stored as a digest.
#[derive(
    Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize,
)]
pub struct Evidence(BTreeMap<EvidenceKey, EvidenceValue>);

impl Evidence {
    pub fn new() -> Self {
        Self::default()
    }

    fn put(&mut self, key: EvidenceKey, value: EvidenceValue) -> &mut Self {
        if self.0.len() < MAX_EVIDENCE_ENTRIES || self.0.contains_key(&key) {
            self.0.insert(key, value);
        }
        self
    }

    /// An identifier, position or name: kept as text when short and made of
    /// identifier characters only, otherwise as its digest.
    pub fn text(&mut self, key: EvidenceKey, value: &str) -> &mut Self {
        let v = if is_safe_text(value) {
            EvidenceValue::Text {
                value: value.to_string(),
            }
        } else {
            EvidenceValue::Digest {
                sha256: sha256_hex(value.as_bytes()),
                items: 1,
            }
        };
        self.put(key, v)
    }

    pub fn count(&mut self, key: EvidenceKey, value: u64) -> &mut Self {
        self.put(key, EvidenceValue::Count { value })
    }

    /// A large value (e.g. a GTID set) exposed only as its digest and size.
    pub fn digest(
        &mut self,
        key: EvidenceKey,
        bytes: &[u8],
        items: u64,
    ) -> &mut Self {
        self.put(
            key,
            EvidenceValue::Digest {
                sha256: sha256_hex(bytes),
                items,
            },
        )
    }

    pub fn get(&self, key: EvidenceKey) -> Option<&EvidenceValue> {
        self.0.get(&key)
    }

    /// `update`'s entries replace theirs here; every other entry stays.
    /// Bounded as every entry is.
    pub fn overlay(&mut self, update: &Evidence) -> &mut Self {
        for (k, v) in &update.0 {
            self.put(*k, v.clone());
        }
        self
    }

    /// Whether `key` holds `value`: as text, or as the digest it was stored
    /// as. A verifier recomputes a value and checks it here, so a digest
    /// still identifies exactly one value.
    pub fn holds(&self, key: EvidenceKey, value: &str) -> bool {
        match self.0.get(&key) {
            Some(EvidenceValue::Text { value: v }) => v == value,
            Some(EvidenceValue::Digest { sha256, .. }) => {
                *sha256 == sha256_hex(value.as_bytes())
            }
            _ => false,
        }
    }

    /// The text held under `key`, if it was stored as text.
    pub fn text_of(&self, key: EvidenceKey) -> Option<&str> {
        match self.0.get(&key) {
            Some(EvidenceValue::Text { value }) => Some(value),
            _ => None,
        }
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    fn show(&self, key: EvidenceKey) -> String {
        self.get(key)
            .map(|v| v.to_string())
            .unwrap_or_else(|| "unknown".into())
    }
}

/// The deterministic identity of an incident (64 hex chars).
#[derive(
    Debug, Clone, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct IncidentId(pub String);

impl fmt::Display for IncidentId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// What a component knows about an incident it raises. The durable record is
/// made from it once, by the pipeline supervisor.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct IncidentDraft {
    pub reason_code: ReasonCode,
    pub component: Component,
    pub retryability: Retryability,
    pub safety_state: SafetyState,
    pub cause_code: CauseCode,
    /// What makes this occurrence distinct: it must include the durable epoch
    /// or boundary the condition is about (lineage transition id, checkpoint
    /// or transaction boundary, table and schema transition, sink batch).
    /// Hashed in full; never exposed.
    pub discriminator: BTreeMap<String, String>,
    pub evidence: Evidence,
    pub actions: Vec<ActionCode>,
    /// What a scoped resolver matches on (e.g. the table a schema-drift
    /// incident is about), as an opaque digest. Not identity.
    #[serde(default)]
    pub resolve_scope: Option<String>,
}

/// The opaque scope key of `scope` within `component` (see
/// [`IncidentDraft::resolve_scope`]).
pub fn scope_key(component: &Component, scope: &str) -> String {
    let canonical =
        serde_json::json!({ "component": component, "scope": scope });
    sha256_hex(&crate::canonical_json_bytes(&canonical))
}

impl IncidentDraft {
    pub fn new(
        reason_code: ReasonCode,
        component: Component,
        retryability: Retryability,
        safety_state: SafetyState,
        cause_code: CauseCode,
    ) -> Self {
        Self {
            reason_code,
            component,
            retryability,
            safety_state,
            cause_code,
            discriminator: BTreeMap::new(),
            evidence: Evidence::new(),
            actions: Vec::new(),
            resolve_scope: None,
        }
    }

    pub fn discriminate(mut self, key: &str, value: impl Into<String>) -> Self {
        self.discriminator.insert(key.to_string(), value.into());
        self
    }

    pub fn with_evidence(mut self, f: impl FnOnce(&mut Evidence)) -> Self {
        f(&mut self.evidence);
        self
    }

    pub fn with_actions(mut self, actions: &[ActionCode]) -> Self {
        self.actions = actions.to_vec();
        self
    }

    /// Let a scoped resolver (e.g. "this table was accepted") resolve it.
    pub fn resolved_by_scope(mut self, scope: &str) -> Self {
        self.resolve_scope = Some(scope_key(&self.component, scope));
        self
    }

    /// The identity of this occurrence within `pipeline`: a hash of the full
    /// canonical (pipeline, component, reason, discriminator).
    pub fn incident_id(&self, pipeline: &str) -> IncidentId {
        let canonical = serde_json::json!({
            "v": 1,
            "pipeline": pipeline,
            "component": self.component,
            "reason": self.reason_code,
            "discriminator": self.discriminator,
        });
        IncidentId(sha256_hex(&crate::canonical_json_bytes(&canonical)))
    }

    /// The sanitized explanation, generated from codes and evidence only.
    pub fn explanation(&self) -> String {
        explain(
            self.reason_code,
            &self.component,
            self.cause_code,
            &self.evidence,
        )
    }
}

impl fmt::Display for IncidentDraft {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.explanation())
    }
}

/// The explanation template of each reason. Only enum names and evidence
/// (already allow-listed) are interpolated.
pub fn explain(
    reason: ReasonCode,
    component: &Component,
    cause: CauseCode,
    ev: &Evidence,
) -> String {
    use EvidenceKey as K;
    match reason {
        ReasonCode::PgDifferentCluster => format!(
            "{component} is connected to a different PostgreSQL cluster or \
             database (system_identifier {}, database oid {}; expected {}, {}). \
             It stopped before streaming, snapshotting or recording anything.",
            ev.show(K::LiveSystemIdentifier),
            ev.show(K::LiveDatabaseOid),
            ev.show(K::ExpectedSystemIdentifier),
            ev.show(K::ExpectedDatabaseOid),
        ),
        ReasonCode::PgContinuityUnproven => format!(
            "{component} cannot prove that its resume position {} is \
             available through slot {} ({}). It stopped before opening \
             replication.",
            ev.show(K::CheckpointPosition),
            ev.show(K::Slot),
            ev.show(K::ReasonClass),
        ),
        ReasonCode::PgCatalogVisibilityUnproven => format!(
            "{component} could not prove that its catalog session reaches the \
             node and walsender streaming slot {} at position {} ({}). It \
             stopped before using any catalog fact.",
            ev.show(K::Slot),
            ev.show(K::TargetPosition),
            ev.show(K::ReasonClass),
        ),
        ReasonCode::PgAnnotationUnavailable => format!(
            "{component} could not record the capture-time catalog \
             annotation of table {} ({}). Rows are unaffected.",
            ev.show(K::Table),
            ev.show(K::ReasonClass),
        ),
        ReasonCode::PgPublicationChanged => format!(
            "{component} stopped before streaming: publication {} {}. \
             Publications are immutable while registered; changing one \
             requires the publication maintenance procedure.",
            ev.show(K::Publication),
            ev.show(K::ReasonClass),
        ),
        ReasonCode::PgPublicationEnforcement => format!(
            "{component} stopped before streaming: the publication enforcement \
             of its database is missing or was tampered with ({}). Events \
             changed between the tampering and this check are not covered by \
             the guarantee.",
            ev.show(K::ReasonClass),
        ),
        ReasonCode::PgTableUnsupported
            if ev.text_of(K::ReasonClass)
                == Some("toast_without_full_identity") =>
        {
            format!(
                "{component} stopped before streaming: {} captured table(s) \
                 with TOAST-capable columns lack REPLICA IDENTITY FULL, which \
                 a sink of this pipeline needs to receive complete rows \
                 (first: {}). The source log names each table with its \
                 ALTER TABLE ... REPLICA IDENTITY FULL statement; or deliver \
                 these tables only to sinks that accept partial rows.",
                ev.show(K::BlockingCount),
                ev.show(K::Table),
            )
        }
        ReasonCode::PgTableUnsupported => format!(
            "{component} stopped before the next row of table {}: {}.",
            ev.show(K::Table),
            ev.show(K::ReasonClass),
        ),
        ReasonCode::PgFailoverSlotUnavailable => format!(
            "{component} streams through slot {}, which is not a failover \
             slot: it keeps running, but cannot continue on a promoted \
             standby after a failover.",
            ev.show(K::Slot),
        ),
        ReasonCode::MysqlGtidPositionUnavailable => format!(
            "{component} cannot resume: its GTID position {} is not available \
             on server {} ({}). It stopped before reading any event.",
            ev.show(K::GtidSet),
            ev.show(K::ServerUuid),
            ev.show(K::ReasonClass),
        ),
        ReasonCode::MysqlCaptureContention => format!(
            "{component} could not complete the schema capture of {} table(s) \
             (first {}) after {} attempt(s) ({}). It stopped before the rows \
             that needed it; the checkpoint stays at {}, and a restart retries. \
             capture_wait: the capture's budget ran out (no capture slot, or \
             transactions still committing on the server); relevant_ddl: schema \
             changes of the table kept landing inside every capture.",
            ev.show(K::BlockingCount),
            ev.show(K::Table),
            ev.show(K::Attempts),
            ev.show(K::ReasonClass),
            ev.show(K::CheckpointPosition),
        ),
        ReasonCode::StateItemTooLarge => format!(
            "{component} refused to write a state item of {} bytes for table \
             {}, over the store's {}-byte item limit (key digest {}). It \
             stopped before writing anything of that table's batch; the \
             checkpoint stays before its rows.",
            ev.show(K::StateBytes),
            ev.show(K::Table),
            ev.show(K::StateLimit),
            ev.show(K::KeyDigest),
        ),
        ReasonCode::MysqlTableStateTooLarge => format!(
            "{component} cannot admit table {}: its state from capture \
             through commit is {} bytes, over the {}-byte per-table limit. \
             It stopped before the table's first row; the checkpoint stays \
             before it.",
            ev.show(K::Table),
            ev.show(K::StateBytes),
            ev.show(K::StateLimit),
        ),
        ReasonCode::MysqlTableRegistryTooLarge => format!(
            "{component} cannot admit table {}: its registration needs {} \
             reads, over one plan's limit of {}. It stopped before the \
             table's first row; the checkpoint stays before it.",
            ev.show(K::Table),
            ev.show(K::ReadItems),
            ev.show(K::StateLimit),
        ),
        ReasonCode::MysqlControlPlaneSaturated => format!(
            "{component} could not get a MySQL control-plane connection for \
             the schema capture of {} table(s) (first {}): the {} bound stayed \
             full. It stopped before the rows that needed the capture; the \
             checkpoint stays at {}. Retried by a restart once connections \
             free up.",
            ev.show(K::BlockingCount),
            ev.show(K::Table),
            ev.show(K::ReasonClass),
            ev.show(K::CheckpointPosition),
        ),
        ReasonCode::MysqlTimelineTooLarge => format!(
            "{component} cannot decode the rows of table {}: its activation \
             timeline holds more than 100,000 records or {} bytes (counted \
             when read whole: {} records, {} bytes; stream key digest {}). \
             It stopped before the table's rows; the checkpoint stays at {}.",
            ev.show(K::Table),
            ev.show(K::StateLimit),
            ev.show(K::ReadItems),
            ev.show(K::StateBytes),
            ev.show(K::KeyDigest),
            ev.show(K::CheckpointPosition),
        ),
        ReasonCode::MysqlForwardProofUnavailable => format!(
            "{component} could not prove the schema of {} table(s) (first {}) \
             after a DDL: {} attempt(s), last failure {}. It stopped before \
             the DDL; the checkpoint stays at {}, and a restart replays the \
             DDL and proves it again.",
            ev.show(K::BlockingCount),
            ev.show(K::Table),
            ev.show(K::Attempts),
            ev.show(K::ReasonClass),
            ev.show(K::CheckpointPosition),
        ),
        ReasonCode::MysqlSnapshotAnchorRefused
        | ReasonCode::MariadbSnapshotAnchorRefused => format!(
            "{component} could not anchor its snapshot: {} attempt(s) were \
             refused ({}; last: {}). No row was read and no lock was taken on \
             the source; a restart takes the anchor again.",
            ev.show(K::Attempts),
            ev.show(K::ReasonClass),
            ev.show(K::SchemaChange),
        ),
        ReasonCode::SchemaDriftBlocked => format!(
            "{component} stopped on a schema change of table {} ({}) under \
             on_schema_drift = {}. No event under the changed schema was \
             emitted and the checkpoint was not advanced.",
            ev.show(K::Table),
            ev.show(K::SchemaChange),
            ev.show(K::Policy),
        ),
        ReasonCode::SinkAckUncertain => format!(
            "{component} submitted a write for batch {} but its outcome is \
             unknown after {} attempt(s). The checkpoint was not advanced; the \
             batch may already be visible downstream.{}",
            ev.show(K::BatchBoundary),
            ev.show(K::Attempts),
            match ev.get(K::ObjectKey) {
                Some(_) => format!(
                    " The write was a compare-and-swap of {} from generation \
                     {} to content {}.",
                    ev.show(K::ObjectKey),
                    ev.show(K::ExpectedGeneration),
                    ev.show(K::ContentIdentity),
                ),
                None => String::new(),
            },
        ),
        ReasonCode::SinkConversionFailed => format!(
            "{component} cannot represent the value of column {} ({}) exactly \
             as {}. No record was produced for the event; without a DLQ that \
             acknowledged it, the sink's checkpoint was not advanced.",
            ev.show(K::Column),
            ev.show(K::SourceType),
            ev.show(K::TargetType),
        ),
        ReasonCode::SourceDecodeFailed => format!(
            "{component} cannot decode a value of column {} ({}) of table {} \
             exactly ({}). It stopped before the value's transaction; the \
             checkpoint stays before it.",
            ev.show(K::Column),
            ev.show(K::SourceType),
            ev.show(K::Table),
            ev.show(K::ReasonClass),
        ),
        ReasonCode::SnapshotRequirementUnmet => format!(
            "{component} stopped before snapshotting: snapshot strategy {} \
             needs {} = {}, the server has {}. Change the setting, or choose \
             snapshot strategy point_in_time.",
            ev.show(K::ReasonClass),
            ev.show(K::Setting),
            ev.show(K::RequiredValue),
            ev.show(K::SettingValue),
        ),
        ReasonCode::DocumentContractViolated => format!(
            "A document of {} does not fit the promoted version its data \
             contract enforces (at {}: expected {}, found {}). Nothing of the \
             batch was delivered and the checkpoint stays before it. Fix the \
             data, promote a version it fits, or relax the contract \
             (enforce: dlq), then resume the pipeline.",
            ev.show(K::DocumentKey),
            ev.show(K::DocumentPath),
            ev.show(K::ExpectedType),
            ev.show(K::ObservedType),
        ),
        ReasonCode::ProcessorFailed => format!(
            "Processor {} failed on a batch ({}). Nothing of the batch was \
             delivered and the checkpoint stays before it, so a restart \
             processes it again. The log has the processor's error; fix the \
             processor, its input or its limits, then resume the pipeline.",
            ev.show(K::ProcessorId),
            ev.show(K::ReasonClass),
        ),
        ReasonCode::SplitTransactionFailed => format!(
            "{component} could not deliver source transaction {} (delivered \
             in {} pieces so far): {}. The checkpoint stays before it, so a \
             restart delivers it again whole; an exactly-once Kafka sink \
             shows nothing of it to read_committed consumers. Unless fenced, \
             the pipeline restarts automatically (at most 3 times for one \
             transaction). For timeout, raise transaction_timeout_ms (or \
             sink_batch_deadline_secs) above the time the transaction takes \
             to deliver (rows / throughput).",
            ev.show(K::TransactionId),
            ev.show(K::Pieces),
            ev.show(K::ReasonClass),
        ),
        ReasonCode::PgMessageTooLarge => format!(
            "{component} received a replication message of {} bytes, over its \
             limit of {} bytes (max_message_bytes). It stopped before the \
             message without reconnecting; the checkpoint stays before its \
             transaction. Raise max_message_bytes above the message size, then \
             restart the pipeline.",
            ev.show(K::MessageBytes),
            ev.show(K::MessageLimit),
        ),
        ReasonCode::SinkDestinationConflict => format!(
            "{component} refused to write source table {} to destination {} \
             ({}). The batch was not acknowledged and the sink's checkpoint \
             was not advanced. The destination is owned by the sink that \
             created it (see the sink's destination ownership \
             documentation); resolve the condition, then restart the \
             pipeline.",
            ev.show(K::Relation),
            ev.show(K::Destination),
            ev.show(K::ReasonClass),
        ),
        ReasonCode::TargetSchemaChange => format!(
            "{component} did not change target table {} to the source's \
             schema version ({}: {}). Nothing of the batch was written and \
             the checkpoint was not advanced. Change the target table to \
             match the source as the source changed it, then resume: the \
             sink checks the table again.",
            ev.show(K::Table),
            ev.show(K::ReasonClass),
            ev.show(K::SchemaChange),
        ),
        ReasonCode::MongodbHistoryLost => format!(
            "{component} cannot resume: its position is no longer in the \
             MongoDB oplog. No event was lost or emitted past the checkpoint, \
             but the changes after it are gone from the server. Run the \
             recovery operation resnapshot (the stream starts at the current \
             position and the collections are copied again), and size the \
             oplog above the longest stop."
        ),
        ReasonCode::MongodbImageMissing => format!(
            "{component} stopped at a change of collection {} that has no \
             post-image (or no required pre-image). No event of it was \
             emitted and the checkpoint was not advanced. Every resume meets \
             this change again. Turn on changeStreamPreAndPostImages for the \
             collection, then run the recovery operation resnapshot (the \
             stream starts at the current position and the collections are \
             copied again).",
            ev.show(K::Table),
        ),
        ReasonCode::MongodbCollectionRenamed => format!(
            "{component} stopped: collection {} was renamed into the selected \
             collections. The source cannot know its documents, and every \
             resume meets this change again. Run the recovery operation \
             resnapshot (the stream starts at the current position and the \
             collections are copied again).",
            ev.show(K::Table),
        ),
        ReasonCode::MongodbLineageChanged => format!(
            "{component} reached another MongoDB replica set or cluster ({}) \
             than its checkpoint's. Nothing was emitted. Point the source at \
             the original deployment, or take the collections again under a \
             new source id.",
            ev.show(K::ReasonClass),
        ),
        ReasonCode::MongodbDuplicateId => format!(
            "{component} stopped the copy of collection {}: two documents \
             have the same _id on different shards. The copy is ordered by \
             _id and would lose one of them, so no row of the chunk was \
             emitted. Make each _id unique across the shards, then run the \
             recovery operation resnapshot.",
            ev.show(K::Table),
        ),
        ReasonCode::SinkSchemaRejected => format!(
            "{component}'s schema registry rejected the schema for subject {} \
             as incompatible with the subject's registered versions. No \
             record was produced, the event was not dead-lettered and the \
             sink's checkpoint was not advanced. Make the subject's \
             compatibility setting or the schema mapping compatible, then \
             restart the pipeline.",
            ev.show(K::Subject),
        ),
        ReasonCode::SinkSnapshotIncomplete => format!(
            "{component} is behind completed snapshot generation {} of chain \
             {}: it was outside the policy that completed it (or added later) \
             and will not receive that generation's remaining rows. It keeps \
             receiving changes; give it a fresh baseline.",
            ev.show(K::ExpectedGeneration),
            ev.show(K::SnapshotChain),
        ),
        ReasonCode::SnapshotReplaced => format!(
            "{component} replaced incomplete snapshot generation {} ({}): \
             the whole snapshot is copied again.",
            ev.show(K::ExpectedGeneration),
            ev.show(K::ReasonClass),
        ),
        ReasonCode::SnapshotAnchorUnavailable => format!(
            "{component} stopped snapshot generation {} before its anchor \
             could be lost ({}). Nothing is copied again automatically: \
             resnapshot explicitly.",
            ev.show(K::ExpectedGeneration),
            ev.show(K::ReasonClass),
        ),
        ReasonCode::SnapshotStateInvalid => format!(
            "{component} stopped: its snapshot state is not usable ({}). \
             Nothing is changed automatically: resnapshot explicitly.",
            ev.show(K::ReasonClass),
        ),
        ReasonCode::SnapshotBoundExceeded => format!(
            "{component} stopped snapshot generation {}: it exceeded a \
             resource bound ({}). Resnapshot explicitly after raising the \
             bound or narrowing the tables.",
            ev.show(K::ExpectedGeneration),
            ev.show(K::ReasonClass),
        ),
        ReasonCode::SnapshotBoundWarning => format!(
            "{component} snapshot generation {} is approaching a resource \
             bound ({}); it keeps running.",
            ev.show(K::ExpectedGeneration),
            ev.show(K::ReasonClass),
        ),
        ReasonCode::IncidentOverflow => format!(
            "{component} reached its open-incident limit; {} further \
             incident(s) are counted here instead of recorded individually \
             ({} of them blocking).",
            ev.show(K::Attempts),
            ev.show(K::BlockingCount),
        ),
        ReasonCode::UnclassifiedFailure => format!(
            "{component} failed ({}). The pipeline stopped; this failure is \
             not classified yet, see the logs for details.",
            cause.as_str(),
        ),
    }
}

/// The `split_transaction_failed` incident around `cause`: a source
/// transaction delivered in pieces (`oversized_tx: split`) could not be
/// delivered by sink `sink_id`. `class` is `timeout`, `fenced`, `delivery`
/// or `abort`; `pieces` counts the pieces delivered so far, the failed one
/// included. A `fenced` cause needs an operator (another producer owns the
/// transactional id); the others restart automatically.
pub fn split_transaction_failed(
    sink_id: &str,
    tx_id: &str,
    pieces: u32,
    class: &str,
    cause: crate::SinkError,
) -> crate::SinkError {
    let retry = if class == "fenced" {
        Retryability::OperatorAction
    } else {
        Retryability::AutoRetry
    };
    let draft = IncidentDraft::new(
        ReasonCode::SplitTransactionFailed,
        Component::Sink {
            id: sink_id.to_string(),
        },
        retry,
        SafetyState::HaltedSafe,
        cause.cause_code(),
    )
    .discriminate("transaction", tx_id)
    .discriminate("cause", class)
    .with_evidence(|e| {
        e.text(EvidenceKey::SinkId, sink_id)
            .text(EvidenceKey::TransactionId, tx_id)
            .text(EvidenceKey::ReasonClass, class)
            .count(EvidenceKey::Pieces, u64::from(pieces));
    })
    .with_actions(&[ActionCode::InspectLogs]);
    crate::SinkError::incident(draft, cause)
}

/// The `processor_failed` incident of `failure`: halted safe (a processor
/// runs before any sink, so nothing of the batch was delivered), for an
/// operator. The error text stays in the log.
pub fn processor_failed(failure: &crate::ProcessorFailure) -> IncidentDraft {
    IncidentDraft::new(
        ReasonCode::ProcessorFailed,
        Component::Coordinator,
        Retryability::OperatorAction,
        SafetyState::HaltedSafe,
        CauseCode::ProcessorFailed,
    )
    .discriminate("processor", failure.processor_id.as_str())
    .discriminate("cause", failure.class.as_str())
    .with_evidence(|e| {
        e.text(EvidenceKey::ProcessorId, &failure.processor_id)
            .text(EvidenceKey::ReasonClass, &failure.class);
    })
    .with_actions(&[ActionCode::InspectLogs])
}

/// The `document_contract_violated` incident: halted safe (nothing of the
/// batch was delivered), the key, path and types as evidence (never the
/// value).
pub fn document_contract_violated(
    key: &str,
    path: &str,
    expected: &str,
    observed: &str,
) -> IncidentDraft {
    IncidentDraft::new(
        ReasonCode::DocumentContractViolated,
        Component::Coordinator,
        Retryability::OperatorAction,
        SafetyState::HaltedSafe,
        CauseCode::DocumentContract,
    )
    .discriminate("key", key)
    .with_evidence(|e| {
        e.text(EvidenceKey::DocumentKey, key)
            .text(EvidenceKey::DocumentPath, path)
            .text(EvidenceKey::ExpectedType, expected)
            .text(EvidenceKey::ObservedType, observed);
    })
    .with_actions(&[ActionCode::InspectLogs])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn draft() -> IncidentDraft {
        IncidentDraft::new(
            ReasonCode::PgDifferentCluster,
            Component::Source { id: "pg1".into() },
            Retryability::OperatorAction,
            SafetyState::HaltedSafe,
            CauseCode::SourceLineage,
        )
        .discriminate("expected", "1:5")
        .discriminate("live", "2:5")
    }

    #[test]
    fn identity_is_stable_and_bound_to_the_whole_discriminator() {
        let a = draft();
        assert_eq!(a.incident_id("p"), draft().incident_id("p"));
        assert_eq!(a.incident_id("p").0.len(), 64);
        // Evidence and actions are not identity.
        let b = draft()
            .with_evidence(|e| {
                e.count(EvidenceKey::Attempts, 3);
            })
            .with_actions(&[ActionCode::VerifyEndpoint]);
        assert_eq!(a.incident_id("p"), b.incident_id("p"));
        // Every discriminator entry, the pipeline, component and reason are.
        assert_ne!(
            a.incident_id("p"),
            draft().discriminate("transition", "t2").incident_id("p")
        );
        assert_ne!(a.incident_id("p"), a.incident_id("q"));
        let mut other = draft();
        other.component = Component::Source { id: "pg2".into() };
        assert_ne!(a.incident_id("p"), other.incident_id("p"));
        let mut reason = draft();
        reason.reason_code = ReasonCode::UnclassifiedFailure;
        assert_ne!(a.incident_id("p"), reason.incident_id("p"));
    }

    #[test]
    fn evidence_never_keeps_unsafe_or_oversized_text() {
        let mut e = Evidence::new();
        e.text(EvidenceKey::Slot, "slot_a");
        e.text(
            EvidenceKey::SourceId,
            "postgres://user:secret@host/db password=x",
        );
        e.text(EvidenceKey::Table, &"t".repeat(MAX_EVIDENCE_TEXT + 1));
        e.text(EvidenceKey::SchemaChange, "select * from t where a = 'v'");
        assert_eq!(
            e.get(EvidenceKey::Slot),
            Some(&EvidenceValue::Text {
                value: "slot_a".into()
            })
        );
        for k in [
            EvidenceKey::SourceId,
            EvidenceKey::Table,
            EvidenceKey::SchemaChange,
        ] {
            assert!(
                matches!(e.get(k), Some(EvidenceValue::Digest { .. })),
                "{k:?}"
            );
        }
        let json = serde_json::to_string(&e).unwrap();
        assert!(!json.contains("secret") && !json.contains("select"));
    }

    #[test]
    fn evidence_is_bounded() {
        let mut e = Evidence::new();
        for (i, k) in [
            EvidenceKey::SourceId,
            EvidenceKey::SinkId,
            EvidenceKey::Slot,
            EvidenceKey::ExpectedSystemIdentifier,
            EvidenceKey::LiveSystemIdentifier,
            EvidenceKey::ExpectedDatabaseOid,
            EvidenceKey::LiveDatabaseOid,
            EvidenceKey::LineageTransition,
            EvidenceKey::CheckpointPosition,
            EvidenceKey::ServerUuid,
            EvidenceKey::GtidSet,
            EvidenceKey::Table,
            EvidenceKey::SchemaChange,
            EvidenceKey::Policy,
            EvidenceKey::ReasonClass,
            EvidenceKey::BatchBoundary,
            EvidenceKey::Attempts,
            EvidenceKey::BlockingCount,
        ]
        .into_iter()
        .enumerate()
        {
            e.count(k, i as u64);
        }
        assert_eq!(e.len(), MAX_EVIDENCE_ENTRIES);
        // An existing key can still be updated at the bound.
        e.count(EvidenceKey::SourceId, 99);
        assert_eq!(
            e.get(EvidenceKey::SourceId),
            Some(&EvidenceValue::Count { value: 99 })
        );
    }

    #[test]
    fn explanations_use_only_codes_and_evidence() {
        let d = draft().with_evidence(|e| {
            e.text(EvidenceKey::LiveSystemIdentifier, "2")
                .text(EvidenceKey::ExpectedSystemIdentifier, "1");
        });
        let s = d.explanation();
        assert!(s.contains("source pg1") && s.contains("system_identifier 2"));
        assert_eq!(d.to_string(), s);
        // An unsafe component id is never echoed.
        let mut u = IncidentDraft::new(
            ReasonCode::UnclassifiedFailure,
            Component::Sink {
                id: "a b; DROP".into(),
            },
            Retryability::AutoRetry,
            SafetyState::HaltedUncertain,
            CauseCode::SinkConnect,
        );
        u.evidence.text(EvidenceKey::SinkId, "x");
        let s = u.explanation();
        assert!(s.contains("<redacted>") && !s.contains("DROP"), "{s}");
        assert!(s.contains("sink_connect"));
    }

    #[test]
    fn wire_names_are_stable() {
        assert_eq!(
            serde_json::to_value(ReasonCode::MysqlGtidPositionUnavailable)
                .unwrap(),
            "mysql_gtid_position_unavailable"
        );
        assert_eq!(
            ReasonCode::SinkAckUncertain.as_str(),
            serde_json::to_value(ReasonCode::SinkAckUncertain).unwrap()
        );
        assert_eq!(
            serde_json::to_value(SafetyState::HaltedUncertain).unwrap(),
            "halted_uncertain"
        );
        assert_eq!(
            serde_json::to_value(CauseCode::SourceLineage).unwrap(),
            CauseCode::SourceLineage.as_str()
        );
    }
}
