use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use thiserror::Error;
use tracing::{error, warn};
use walkdir::WalkDir;

mod storage;
pub use storage::*;

mod sanitize;

/// The retained-state binding: the canonical spec fields retained state
/// depends on (`docs/design/retained-state-compatibility.md`).
pub mod state_binding;
pub use sanitize::{
    inline_secret_fields, inline_secret_fields_in, sanitized_spec_value,
    serialize_sanitized_spec,
};

mod snapshot_cfg;
pub use snapshot_cfg::*;

mod metrics_cfg;
pub use metrics_cfg::*;

mod sinks_cfg;
pub use sinks_cfg::*;

mod flatten_cfg;
pub use flatten_cfg::*;

mod schema_sensing;
pub use schema_sensing::{
    ChangesConfig, ChangesKafkaConfig, ColumnFilter, ContractConfig,
    ContractEnforce, DeepInspectConfig, PromotionConfig, PromotionMode,
    SamplingConfig, SchemaSensingConfig, SensingOutputConfig, TableFilter,
    TrackingConfig,
};

mod outbox_capture;
pub use outbox_capture::{
    MysqlOutboxCapture, OUTBOX_SCHEMA_SENTINEL, OutboxColumns,
    OutboxProcessorCfg, PgOutboxCapture,
};

mod transaction_cfg;
pub use transaction_cfg::*;

mod wasm_cfg;
pub use wasm_cfg::*;

mod filter_cfg;
pub use filter_cfg::{
    FieldOp, FieldPredicate, FilterProcessorCfg, MatchMode, OpFilter,
};

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("failed to read config file {path}: {source}")]
    Io {
        path: String,
        #[source]
        source: std::io::Error,
    },

    #[error("failed to parse config file {path}: {source}")]
    Parse {
        path: String,
        #[source]
        source: serde_yaml::Error,
    },

    #[error("failed to expand environment variables in {path}: {source}")]
    Env {
        path: String,
        #[source]
        source: shellexpand::LookupError<std::env::VarError>,
    },

    #[error("no config files found at {0}")]
    NotFound(String),
}

pub type ConfigResult<T> = std::result::Result<T, ConfigError>;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PipelineSpec {
    /// General metadata for pipeline
    pub metadata: Metadata,

    /// Actual pipeline config/spec
    pub spec: Spec,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Metadata {
    /// Pipeline name (unique)
    pub name: String,

    /// Business oriented tenant identifier
    pub tenant: String,

    /// Key-value labels for filtering, grouping, and Grafana variables.
    /// Example: `{"env": "prod", "team": "platform", "tier": "critical"}`
    #[serde(default)]
    pub labels: std::collections::HashMap<String, String>,

    /// Free-form annotations for non-filtering metadata (docs, links, ownership).
    /// Example: `{"owner": "team-platform@company.com", "runbook": "https://..."}`
    #[serde(default)]
    pub annotations: std::collections::HashMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Spec {
    /// Sharding config for the pipeline
    pub sharding: Option<Sharding>,

    /// Source config
    pub source: SourceCfg,

    /// Multi (sequential) processors
    pub processors: Vec<ProcessorCfg>,

    /// Multi sink config
    pub sinks: Vec<SinkCfg>,

    /// Source connection policy
    pub connection_policy: Option<ConnectionPolicy>,

    /// Pipeline-level batch configuration (commit unit).
    pub batch: Option<BatchConfig>,

    /// How sink acknowledgements gate checkpoint commits.
    pub commit_policy: Option<CommitPolicy>,

    /// Coordinator-level safety net: max wall-clock seconds the coordinator
    /// waits for any single sink's `send_batch` per batch. A timeout here
    /// is treated as `SinkError::Backpressure` for that sink (then routed
    /// per `required`).
    ///
    /// This is the outer bound - *in addition to* each sink's own internal
    /// timeout (e.g. `send_timeout_secs` on the S3/Kafka/Redis/NATS/HTTP
    /// sinks). The internal timeout catches sink-specific library/protocol
    /// misbehavior; this outer timeout catches the sink itself misbehaving
    /// (deadlock, infinite retry loop, slow Rust code). `None` disables
    /// the outer bound.
    #[serde(default)]
    pub sink_batch_deadline_secs: Option<u32>,

    /// Schema sensing configuration.
    /// When enabled, automatically infers and tracks schema from event payloads.
    #[serde(default)]
    pub schema_sensing: SchemaSensingConfig,

    /// Event journal configuration (DLQ, future replay).
    /// When enabled, failed events are routed to a dead letter queue
    /// instead of blocking the pipeline.
    #[serde(default)]
    pub journal: Option<JournalConfig>,

    /// Pipeline-level secret-provider configuration. Assembles the shared resolver used
    /// for both source and sink credential references (Vault connection/auth, projected-
    /// volume file root, size policy). When absent, the resolver falls back to the
    /// source's rotation configuration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secrets: Option<SecretProvidersCfg>,

    /// Metrics configuration (per-table detail is opt-in).
    #[serde(default)]
    pub metrics: MetricsCfg,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum OnSchemaDrift {
    /// Detect drift, record it, reload the schema cache, and continue streaming.
    /// Safe for additive drift (new columns on B). Risky if B is missing columns
    /// that A had - row events may decode incorrectly against the wrong schema.
    #[default]
    Adapt,
    /// Stop the source when any schema drift is detected after failover.
    /// Requires operator intervention: verify B's schema, apply missing migrations,
    /// then restart. Use this when DDL sync to replicas is not guaranteed.
    Halt,
}

/// Per-table options keyed by a **fully-qualified, exact** table name (no
/// wildcards) in `table_options`. Kept separate from `tables` (which holds
/// selection patterns) so the selector/settings distinction stays clear and
/// future per-table settings can be added without new parallel maps.
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct TableOptions {
    /// Override the identity columns used for stable snapshot ids, in the
    /// **declared order** (order participates in identity). When absent, the
    /// table's declared primary key is used.
    #[serde(default)]
    pub identity_columns: Option<Vec<String>>,
    /// Explicit operator acknowledgement that `identity_columns` uniquely
    /// identify rows even though the database metadata cannot prove it (no
    /// matching primary key or unique constraint). Without this, unprovable
    /// `identity_columns` are rejected rather than silently assumed unique.
    #[serde(default)]
    pub assume_unique: bool,
}

/// Referenced credential fields that augment a non-secret base DSN. Each field is
/// a [`SecretReference`] (never a value); resolution happens at source startup.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct SourceCredentialsCfg {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub username: Option<secrets::SecretReference>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub password: Option<secrets::SecretReference>,
}

/// Username/password credential references shared by storage and sinks. Like
/// [`SourceCredentialsCfg`] but connector-agnostic. Each field is a
/// [`SecretReference`](secrets::SecretReference) (never a value).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct CredentialRefsCfg {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub username: Option<secrets::SecretReference>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub password: Option<secrets::SecretReference>,
}

/// Pipeline-level secret-provider configuration. It assembles the single resolver
/// shared by **both** source and sink credential resolution, so a `vault` or
/// projected-volume `file` reference on any sink works even when the source uses
/// ordinary (non-rotating) credentials. Independent of source rotation; when this is
/// absent the resolver falls back to the source's rotation configuration for backward
/// compatibility.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SecretProvidersCfg {
    /// Vault connection/auth for resolving `vault` references from the source or any
    /// sink. Reuses the same shape as a Vault rotation trigger.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vault: Option<VaultRotationCfg>,
    /// Trusted root that enables projected-volume (symlink) `file` references for source
    /// and sink credentials. When unset, `file` references must be regular files (strict
    /// mode, no symlink traversal).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub projected_file_root: Option<std::path::PathBuf>,
    /// Maximum size of any single resolved secret value.
    #[serde(default = "default_pipeline_max_secret_bytes")]
    pub max_secret_bytes: usize,
}

fn default_pipeline_max_secret_bytes() -> usize {
    secrets::DEFAULT_MAX_SECRET_BYTES
}

impl Default for SecretProvidersCfg {
    fn default() -> Self {
        Self {
            vault: None,
            projected_file_root: None,
            max_secret_bytes: default_pipeline_max_secret_bytes(),
        }
    }
}

/// Opt-in controlled credential rotation for a source. When set, the source
/// detects a rotated credential (via the configured `trigger`) and performs a
/// two-stage reconnect at a safe transaction boundary. Non-rotatable references
/// (an inline DSN, or an env value that never changes) fail closed at startup.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(try_from = "RawRotationCfg")]
pub struct CredentialRotationCfg {
    /// What drives rotation detection: watched projected-volume files, or Vault
    /// KV polling. Exactly one rotating authority per credential set; immutable
    /// env fields may be mixed alongside it.
    pub trigger: RotationTriggerCfg,
    /// How often to poll for a change (file mtime/inode/size, or Vault KV
    /// record version).
    pub poll_interval_ms: u64,
    /// How long an observed change must be stable before it is applied (guards
    /// against reading a half-written projected update). File trigger only; the
    /// Vault trigger uses atomic KV versions and ignores this. Zero is permitted
    /// (projected-volume swaps are atomic) but a small non-zero value is
    /// recommended to absorb non-atomic writers.
    pub debounce_ms: u64,
    /// Maximum size of any single resolved secret value.
    pub max_secret_bytes: usize,
    /// Per-step timeout bounding each stage of the boundary reconnect.
    pub apply_timeout_ms: u64,
}

/// Deserialization shim for [`CredentialRotationCfg`]. Accepts both the current
/// `trigger`-tagged shape and the deprecated flat file shape (a top-level
/// `trusted_root` with no `trigger`), normalizing the latter to a `File` trigger so
/// existing configurations keep parsing.
#[derive(Deserialize)]
struct RawRotationCfg {
    #[serde(default)]
    trigger: Option<RotationTriggerCfg>,
    /// Deprecated: the pre-`trigger` file-rotation shape. Equivalent to
    /// `trigger: { type: file, trusted_root: ... }`.
    #[serde(default)]
    trusted_root: Option<std::path::PathBuf>,
    #[serde(default = "default_rotation_poll_ms")]
    poll_interval_ms: u64,
    #[serde(default = "default_rotation_debounce_ms")]
    debounce_ms: u64,
    #[serde(default = "default_rotation_max_secret_bytes")]
    max_secret_bytes: usize,
    #[serde(default = "default_rotation_apply_timeout_ms")]
    apply_timeout_ms: u64,
}

impl TryFrom<RawRotationCfg> for CredentialRotationCfg {
    type Error = String;

    fn try_from(raw: RawRotationCfg) -> Result<Self, Self::Error> {
        let trigger = match (raw.trigger, raw.trusted_root) {
            (Some(_), Some(_)) => {
                return Err(
                    "rotation: set either `trigger` or the deprecated \
                            `trusted_root`, not both"
                        .to_string(),
                );
            }
            (Some(trigger), None) => trigger,
            // Deprecated flat shape -> file trigger (unchanged behavior).
            (None, Some(trusted_root)) => {
                RotationTriggerCfg::File { trusted_root }
            }
            (None, None) => {
                return Err(
                    "rotation requires a `trigger` (or the deprecated \
                            `trusted_root`)"
                        .to_string(),
                );
            }
        };
        Ok(CredentialRotationCfg {
            trigger,
            poll_interval_ms: raw.poll_interval_ms,
            debounce_ms: raw.debounce_ms,
            max_secret_bytes: raw.max_secret_bytes,
            apply_timeout_ms: raw.apply_timeout_ms,
        })
    }
}

/// The rotation trigger. Tagged by `type` (`file` or `vault`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum RotationTriggerCfg {
    /// Kubernetes projected-volume file(s) watched for atomic replacement.
    File {
        /// Trusted root directory for symlink resolution of the watched secret
        /// files. Watched references must resolve within it.
        trusted_root: std::path::PathBuf,
    },
    /// Vault KV v2 polled for a new record version.
    Vault(VaultRotationCfg),
}

/// Vault connection and auth for a Vault-triggered rotation. Non-secret: auth
/// material (token / SA JWT) is read from files at connect time, never stored here.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct VaultRotationCfg {
    /// Vault base address. Production requires `https://`; set
    /// `allow_insecure_http` for a dev/test Vault.
    pub address: String,
    /// Optional Vault namespace (Enterprise).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    /// How the client authenticates to Vault.
    pub auth: VaultAuthCfg,
    /// Permit `http://` for a dev/test Vault. Off by default.
    #[serde(default)]
    pub allow_insecure_http: bool,
    /// TLS settings of the Vault connection (CA, client certificate).
    /// Boxed: it is rarely set, and the rotation trigger enum stays small.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls: Option<Box<df_tls::TlsCfg>>,
    /// Connection timeout (ms). Defaults applied by the provider when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connect_timeout_ms: Option<u64>,
    /// Request timeout (ms). Defaults applied by the provider when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_timeout_ms: Option<u64>,
    /// Absolute safety margin (ms) before token expiry to renew. Defaults applied
    /// by the provider when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub renew_safety_margin_ms: Option<u64>,
}

/// Vault auth method. Tagged by `method` (`token_file` or `kubernetes`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "method", rename_all = "snake_case")]
pub enum VaultAuthCfg {
    /// A Vault token read from a mounted/projected file.
    TokenFile {
        path: std::path::PathBuf,
        /// When set, the path is a Kubernetes projected-volume symlink whose
        /// resolved target must stay within this root; otherwise the path must
        /// not be a symlink.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        projected_volume_root: Option<std::path::PathBuf>,
    },
    /// Kubernetes auth: POST the projected service-account JWT to
    /// `auth/<mount>/login`.
    Kubernetes {
        #[serde(default = "default_vault_k8s_mount")]
        mount: String,
        role: String,
        jwt_path: std::path::PathBuf,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        projected_volume_root: Option<std::path::PathBuf>,
    },
}

fn default_vault_k8s_mount() -> String {
    "kubernetes".to_string()
}

fn default_rotation_poll_ms() -> u64 {
    2000
}

fn default_rotation_debounce_ms() -> u64 {
    1000
}

fn default_rotation_max_secret_bytes() -> usize {
    64 * 1024
}

fn default_rotation_apply_timeout_ms() -> u64 {
    30_000
}

#[derive(Clone, Serialize, Deserialize)]
pub struct PostgresSrcCfg {
    pub id: String,
    /// Inline connection string (may embed credentials). Exactly one of `dsn` or
    /// `dsn_secret` must be set. Kept for backward compatibility.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dsn: Option<String>,
    /// Reference to a secret holding the entire DSN (resolved as UTF-8 at startup).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dsn_secret: Option<secrets::SecretReference>,
    /// Referenced username/password that augment a non-secret `dsn` lacking
    /// credentials. Not permitted alongside `dsn_secret` or an inline DSN that
    /// already carries credentials.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credentials: Option<SourceCredentialsCfg>,
    pub publication: String,
    pub slot: String,
    pub tables: Vec<String>,
    /// Options for concrete (fully-qualified) tables selected by `tables`.
    #[serde(default)]
    pub table_options: BTreeMap<String, TableOptions>,
    /// Starting position when no checkpoint exists.
    /// - "earliest" (default) starts from the beginning (LSN 0 / publication snapshot)
    /// - "latest" starts from pg_current_wal_lsn()
    /// - {"lsn": "..."} starts from a specific LSN string (e.g., "0/16B6C50")
    #[serde(default)]
    pub start_position: PostgresStartPosition,
    #[serde(default)]
    pub outbox: Option<PgOutboxCapture>,
    #[serde(default)]
    pub snapshot: SnapshotCfg,
    /// What to do when schema drift is detected after failover.
    #[serde(default)]
    pub on_schema_drift: OnSchemaDrift,
    /// Opt-in controlled credential rotation (file-backed credentials only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rotation: Option<CredentialRotationCfg>,
    /// The type-mapping version stamped on every event. PostgreSQL sources
    /// support only `v2`: there is no lossless legacy rendering to keep.
    #[serde(default, deserialize_with = "postgres_type_mapping")]
    pub type_mapping: deltaforge_core::TypeMapping,
    /// The largest replication message accepted, in bytes (1 to 1 GiB;
    /// default 1 GiB). Each row change arrives as one message, so a single
    /// wide row must fit. A larger message stops the source fail-closed
    /// (`pg_message_too_large`) before it, with the checkpoint held; raise
    /// the limit and restart to resume.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "postgres_max_message_bytes"
    )]
    pub max_message_bytes: Option<usize>,
    /// Distinct relations one replication stream may carry before the source
    /// recycles it at the next transaction boundary (`0`: never). PostgreSQL
    /// keeps per-relation decoding state in the walsender for the stream's
    /// whole life (about 9 KB per relation); a new stream starts empty.
    #[serde(default = "default_max_stream_relations")]
    pub max_stream_relations: usize,
    /// Activation windows formed and captured ahead of the window being
    /// admitted, on a second catalog session: `0` (default) or `1`. One
    /// ahead overlaps the next window's locked catalog capture with the
    /// current window's state-store writes; decisions and writes stay
    /// serial, in stream order. Up to two capture transactions are then
    /// open on the source at once.
    #[serde(
        default,
        deserialize_with = "postgres_activation_capture_concurrency"
    )]
    pub activation_capture_concurrency: usize,
    /// While the captured tables are idle, the source records the server's
    /// replication position as a checkpoint at most once per this many
    /// seconds (`0`: never), so WAL written outside the captured tables is
    /// released from the slot. Default 10.
    #[serde(default = "default_idle_checkpoint_secs")]
    pub idle_checkpoint_secs: u64,
}

/// The default `idle_checkpoint_secs`.
pub const DEFAULT_IDLE_CHECKPOINT_SECS: u64 = 10;

fn default_idle_checkpoint_secs() -> u64 {
    DEFAULT_IDLE_CHECKPOINT_SECS
}

/// A PostgreSQL source's `activation_capture_concurrency`: 0 or 1.
fn postgres_activation_capture_concurrency<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<usize, D::Error> {
    let n = usize::deserialize(d)?;
    if n > 1 {
        return Err(serde::de::Error::custom(format!(
            "activation_capture_concurrency must be 0 or 1 for a PostgreSQL \
             source, got {n}"
        )));
    }
    Ok(n)
}

/// The default `max_stream_relations` (about 0.9 GB of walsender memory).
pub const DEFAULT_MAX_STREAM_RELATIONS: usize = 100_000;

fn default_max_stream_relations() -> usize {
    DEFAULT_MAX_STREAM_RELATIONS
}

/// The largest `max_message_bytes` (the replication protocol's own limit).
pub const POSTGRES_MAX_MESSAGE_BYTES: usize = 1024 * 1024 * 1024;

/// A PostgreSQL source's `max_message_bytes`: 1 to 1 GiB.
fn postgres_max_message_bytes<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<Option<usize>, D::Error> {
    let bytes = usize::deserialize(d)?;
    if bytes == 0 || bytes > POSTGRES_MAX_MESSAGE_BYTES {
        return Err(serde::de::Error::custom(format!(
            "max_message_bytes must be between 1 and {POSTGRES_MAX_MESSAGE_BYTES} \
             (1 GiB), got {bytes}"
        )));
    }
    Ok(Some(bytes))
}

/// A PostgreSQL source's `type_mapping`: `v2` only.
fn postgres_type_mapping<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<deltaforge_core::TypeMapping, D::Error> {
    match deltaforge_core::TypeMapping::deserialize(d)? {
        deltaforge_core::TypeMapping::V2 => {
            Ok(deltaforge_core::TypeMapping::V2)
        }
        deltaforge_core::TypeMapping::V1 => Err(serde::de::Error::custom(
            "type_mapping v1 exists only for MySQL sources (PostgreSQL had \
             no lossless legacy output to keep); use v2",
        )),
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum PostgresStartPosition {
    #[default]
    Earliest,
    Latest,
    #[serde(rename = "lsn")]
    Lsn(String),
}

#[derive(Clone, Serialize, Deserialize)]
pub struct MysqlSrcCfg {
    pub id: String,
    /// Inline connection string (may embed credentials). Exactly one of `dsn` or
    /// `dsn_secret` must be set. Kept for backward compatibility.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dsn: Option<String>,
    /// Reference to a secret holding the entire DSN (resolved as UTF-8 at startup).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dsn_secret: Option<secrets::SecretReference>,
    /// Referenced username/password that augment a non-secret `dsn` lacking
    /// credentials. Not permitted alongside `dsn_secret` or an inline DSN that
    /// already carries credentials.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credentials: Option<SourceCredentialsCfg>,
    pub tables: Vec<String>,
    /// Options for concrete (fully-qualified) tables selected by `tables`.
    #[serde(default)]
    pub table_options: BTreeMap<String, TableOptions>,
    #[serde(default)]
    pub outbox: Option<MysqlOutboxCapture>,
    #[serde(default)]
    pub snapshot: SnapshotCfg,
    /// What to do when schema drift is detected after failover.
    #[serde(default)]
    pub on_schema_drift: OnSchemaDrift,
    /// Opt-in controlled credential rotation (file-backed credentials only).
    /// Requires the server to run in GTID mode; startup fails otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rotation: Option<CredentialRotationCfg>,
    /// The type-mapping version stamped on every event: `v2` (default) or
    /// the deprecated `v1`, which keeps only the legacy renderings that were
    /// lossless.
    #[serde(default)]
    pub type_mapping: deltaforge_core::TypeMapping,
    /// Schema-proof bounds: the activation window and the binlog seek.
    #[serde(default)]
    pub proofs: MysqlProofCfg,
    /// Threads that decode row images off the source task: absent derives
    /// them from the cores (the cores beyond two, at most four); `0` decodes
    /// on the source task. At most [`MYSQL_DECODE_WORKERS_MAX`].
    #[serde(
        default,
        deserialize_with = "bounded_decode_workers",
        skip_serializing_if = "Option::is_none"
    )]
    pub decode_workers: Option<usize>,
    /// The byte bound of the source's selection cache (validated timelines
    /// and selected schemas of its active tables): absent, a quarter of the
    /// process's memory limit, 256 MiB to 8 GiB (1 GiB with no limit).
    /// Within [`MYSQL_SELECTION_CACHE_BYTES`].
    #[serde(
        default,
        deserialize_with = "bounded_selection_cache_bytes",
        skip_serializing_if = "Option::is_none"
    )]
    pub selection_cache_bytes: Option<u64>,
}

/// Most decode workers a MySQL source may configure.
pub const MYSQL_DECODE_WORKERS_MAX: usize = 64;

/// The bounds a MySQL source's `selection_cache_bytes` may take: 16 MiB to
/// 10 GiB, enough for about 1M active tables of distinct definitions (about
/// 9.5 KB each; tables sharing a definition take about 2.7 KB).
pub const MYSQL_SELECTION_CACHE_BYTES: std::ops::RangeInclusive<u64> =
    16 * 1024 * 1024..=10 * 1024 * 1024 * 1024;

fn bounded_selection_cache_bytes<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<Option<u64>, D::Error> {
    let v = Option::<u64>::deserialize(d)?;
    if let Some(n) = v
        && !MYSQL_SELECTION_CACHE_BYTES.contains(&n)
    {
        return Err(serde::de::Error::custom(format!(
            "selection_cache_bytes {n} is outside {}..={}",
            MYSQL_SELECTION_CACHE_BYTES.start(),
            MYSQL_SELECTION_CACHE_BYTES.end()
        )));
    }
    Ok(v)
}

fn bounded_decode_workers<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<Option<usize>, D::Error> {
    let v = Option::<usize>::deserialize(d)?;
    if let Some(n) = v
        && n > MYSQL_DECODE_WORKERS_MAX
    {
        return Err(serde::de::Error::custom(format!(
            "decode_workers {n} is above {MYSQL_DECODE_WORKERS_MAX}"
        )));
    }
    Ok(v)
}

/// Bounds of the MySQL schema proofs (`docs/src/sources/mysql.md`,
/// "Schema proof bounds"). Every field is bounded (see the `MYSQL_PROOF_*`
/// ranges); a value outside its range fails configuration.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(try_from = "MysqlProofCfgRaw")]
pub struct MysqlProofCfg {
    /// How long an activation window reads ahead to batch the first rows
    /// of newly active tables into one capture and one scan.
    pub activation_window_ms: u64,
    /// At most this many events buffered by an activation window.
    pub activation_window_events: usize,
    /// At most this many bytes of events buffered by an activation window.
    pub activation_window_bytes: u64,
    /// A proof scan without a known start offset fails closed when the
    /// server sends no transaction within this bound (its seek through the
    /// binlog file's earlier events).
    pub max_seek_ms: u64,
    /// How long a schema capture may wait in all: for a capture slot, a
    /// control connection and, after its reads, for transactions still
    /// committing to be executed. A capture takes no lock on the source.
    /// Accepted under its earlier name `capture_lock_wait_secs`.
    pub capture_wait_secs: u32,
    /// The source's control-plane pool: at most this many SQL connections
    /// for captures, catalog reads, position queries and health checks,
    /// within the runner-wide `--max-mysql-control-connections`.
    pub control_connections: usize,
    /// At most this many activation windows formed and captured ahead of
    /// the window being decided, each on its own control connection
    /// (decisions and commits stay serial, in stream order). Absent: 2, or
    /// `control_connections - 1` when the pool is smaller.
    pub activation_capture_concurrency: usize,
    /// The bounds of a DDL's forward-proof retries. Fixed constants, never
    /// read from configuration: a test sets them per run.
    #[serde(skip)]
    pub forward_proof_retry: ForwardProofRetry,
}

/// The bounds of a MySQL DDL's forward-proof retries
/// (`docs/design/mysql-forward-proof-retry.md`, section 3.4).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForwardProofRetry {
    /// Attempts in total.
    pub attempts: u32,
    /// From the start of the first attempt, over every attempt and backoff.
    pub deadline: std::time::Duration,
    /// The wait before each attempt after the first (the last repeats).
    pub backoff: Vec<std::time::Duration>,
    /// No capture starts with less than this left before the deadline.
    pub min_capture: std::time::Duration,
    /// A capture's longest budget (less when less is left).
    pub capture_wait: std::time::Duration,
}

impl Default for ForwardProofRetry {
    fn default() -> Self {
        use std::time::Duration;
        Self {
            attempts: 4,
            deadline: Duration::from_secs(120),
            backoff: vec![
                Duration::from_secs(1),
                Duration::from_secs(4),
                Duration::from_secs(16),
            ],
            min_capture: Duration::from_secs(1),
            capture_wait: Duration::from_secs(30),
        }
    }
}

/// `activation_window_ms`: at least 1 (no window would mean a capture per
/// table), at most 1 s (the window holds the stream's dispatch).
pub const MYSQL_PROOF_WINDOW_MS: std::ops::RangeInclusive<u64> = 1..=1_000;
/// `activation_window_events`: the queue's memory bound.
pub const MYSQL_PROOF_WINDOW_EVENTS: std::ops::RangeInclusive<usize> =
    1..=100_000;
/// `activation_window_bytes`: 64 KiB to 256 MiB, the queue's memory bound.
pub const MYSQL_PROOF_WINDOW_BYTES: std::ops::RangeInclusive<u64> =
    64 * 1024..=256 * 1024 * 1024;
/// `max_seek_ms`: 100 ms to 600 s (a proof scan's whole time limit).
pub const MYSQL_PROOF_MAX_SEEK_MS: std::ops::RangeInclusive<u64> =
    100..=600_000;
/// `capture_wait_secs`: 1 s to 300 s (three attempts hold the stream).
pub const MYSQL_PROOF_CAPTURE_WAIT_SECS: std::ops::RangeInclusive<u32> =
    1..=300;
/// `control_connections`: 2 (a capture and one other use at once) to 16.
pub const MYSQL_PROOF_CONTROL_CONNECTIONS: std::ops::RangeInclusive<usize> =
    2..=16;
/// `activation_capture_concurrency`: 1 to 4 windows captured ahead, and at
/// most `control_connections - 1` (the decided window's own capture needs
/// one more).
pub const MYSQL_PROOF_CAPTURE_CONCURRENCY: std::ops::RangeInclusive<usize> =
    1..=4;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MysqlProofCfgRaw {
    #[serde(default = "MysqlProofCfg::default_window_ms")]
    activation_window_ms: u64,
    #[serde(default = "MysqlProofCfg::default_window_events")]
    activation_window_events: usize,
    #[serde(default = "MysqlProofCfg::default_window_bytes")]
    activation_window_bytes: u64,
    #[serde(default = "MysqlProofCfg::default_max_seek_ms")]
    max_seek_ms: u64,
    #[serde(
        default = "MysqlProofCfg::default_capture_wait_secs",
        alias = "capture_lock_wait_secs"
    )]
    capture_wait_secs: u32,
    #[serde(default = "MysqlProofCfg::default_control_connections")]
    control_connections: usize,
    #[serde(default)]
    activation_capture_concurrency: Option<usize>,
}

fn in_range<T: PartialOrd + std::fmt::Display + Copy>(
    name: &str,
    v: T,
    r: &std::ops::RangeInclusive<T>,
) -> Result<T, String> {
    if r.contains(&v) {
        Ok(v)
    } else {
        Err(format!(
            "proofs.{name} must be between {} and {}, got {v}",
            r.start(),
            r.end()
        ))
    }
}

impl TryFrom<MysqlProofCfgRaw> for MysqlProofCfg {
    type Error = String;

    fn try_from(r: MysqlProofCfgRaw) -> Result<Self, String> {
        let control_connections = in_range(
            "control_connections",
            r.control_connections,
            &MYSQL_PROOF_CONTROL_CONNECTIONS,
        )?;
        let activation_capture_concurrency = match r
            .activation_capture_concurrency
        {
            None => Self::default_capture_concurrency(control_connections),
            Some(k) => {
                let k = in_range(
                    "activation_capture_concurrency",
                    k,
                    &MYSQL_PROOF_CAPTURE_CONCURRENCY,
                )?;
                if k >= control_connections {
                    return Err(format!(
                        "proofs.activation_capture_concurrency must be below \
                             proofs.control_connections ({control_connections}), got {k}"
                    ));
                }
                k
            }
        };
        Ok(Self {
            activation_window_ms: in_range(
                "activation_window_ms",
                r.activation_window_ms,
                &MYSQL_PROOF_WINDOW_MS,
            )?,
            activation_window_events: in_range(
                "activation_window_events",
                r.activation_window_events,
                &MYSQL_PROOF_WINDOW_EVENTS,
            )?,
            activation_window_bytes: in_range(
                "activation_window_bytes",
                r.activation_window_bytes,
                &MYSQL_PROOF_WINDOW_BYTES,
            )?,
            max_seek_ms: in_range(
                "max_seek_ms",
                r.max_seek_ms,
                &MYSQL_PROOF_MAX_SEEK_MS,
            )?,
            capture_wait_secs: in_range(
                "capture_wait_secs",
                r.capture_wait_secs,
                &MYSQL_PROOF_CAPTURE_WAIT_SECS,
            )?,
            control_connections,
            activation_capture_concurrency,
            forward_proof_retry: ForwardProofRetry::default(),
        })
    }
}

impl MysqlProofCfg {
    fn default_window_ms() -> u64 {
        50
    }
    fn default_window_events() -> usize {
        10_000
    }
    fn default_window_bytes() -> u64 {
        16 * 1024 * 1024
    }
    fn default_max_seek_ms() -> u64 {
        10_000
    }
    fn default_capture_wait_secs() -> u32 {
        30
    }
    fn default_control_connections() -> usize {
        4
    }
    fn default_capture_concurrency(control_connections: usize) -> usize {
        2.min(control_connections - 1)
    }
}

impl Default for MysqlProofCfg {
    fn default() -> Self {
        Self {
            activation_window_ms: Self::default_window_ms(),
            activation_window_events: Self::default_window_events(),
            activation_window_bytes: Self::default_window_bytes(),
            max_seek_ms: Self::default_max_seek_ms(),
            capture_wait_secs: Self::default_capture_wait_secs(),
            control_connections: Self::default_control_connections(),
            activation_capture_concurrency: Self::default_capture_concurrency(
                Self::default_control_connections(),
            ),
            forward_proof_retry: ForwardProofRetry::default(),
        }
    }
}

/// Redacted rendering of an optional inline DSN for `Debug`. `Some` values have
/// their password stripped; the value itself is never printed in the clear.
fn debug_dsn(dsn: &Option<String>) -> String {
    match dsn {
        Some(d) => common::dsn::redact_dsn(d),
        None => "None".to_string(),
    }
}

impl std::fmt::Debug for PostgresSrcCfg {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostgresSrcCfg")
            .field("id", &self.id)
            .field("dsn", &debug_dsn(&self.dsn))
            .field("dsn_secret", &self.dsn_secret)
            .field("credentials", &self.credentials)
            .field("publication", &self.publication)
            .field("slot", &self.slot)
            .field("tables", &self.tables)
            .field("table_options", &self.table_options)
            .field("start_position", &self.start_position)
            .field("outbox", &self.outbox)
            .field("snapshot", &self.snapshot)
            .field("on_schema_drift", &self.on_schema_drift)
            .field("type_mapping", &self.type_mapping)
            .field("max_stream_relations", &self.max_stream_relations)
            .field(
                "activation_capture_concurrency",
                &self.activation_capture_concurrency,
            )
            .finish()
    }
}

impl std::fmt::Debug for MysqlSrcCfg {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MysqlSrcCfg")
            .field("id", &self.id)
            .field("dsn", &debug_dsn(&self.dsn))
            .field("dsn_secret", &self.dsn_secret)
            .field("credentials", &self.credentials)
            .field("tables", &self.tables)
            .field("table_options", &self.table_options)
            .field("outbox", &self.outbox)
            .field("snapshot", &self.snapshot)
            .field("on_schema_drift", &self.on_schema_drift)
            .field("type_mapping", &self.type_mapping)
            .field("proofs", &self.proofs)
            .finish()
    }
}

/// A MariaDB source (10.11, 11.4 or 11.8). Only these options: a MySQL
/// option the MariaDB source does not support (`type_mapping`, ...)
/// is a configuration error, never ignored.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MariadbSrcCfg {
    pub id: String,
    /// Inline connection string (`mysql://...`, may embed credentials).
    /// Exactly one of `dsn` or `dsn_secret` must be set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dsn: Option<String>,
    /// Reference to a secret holding the entire DSN.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dsn_secret: Option<secrets::SecretReference>,
    /// Referenced username/password that augment a `dsn` without
    /// credentials.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credentials: Option<SourceCredentialsCfg>,
    pub tables: Vec<String>,
    /// Options for concrete (fully-qualified) tables selected by `tables`.
    #[serde(default)]
    pub table_options: BTreeMap<String, TableOptions>,
    #[serde(default)]
    pub snapshot: SnapshotCfg,
    /// Outbox tables: their inserts are tagged `source.schema = "__outbox"`
    /// for the outbox processor, as for the MySQL source.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outbox: Option<MysqlOutboxCapture>,
    /// Threads that decode row images off the source task, as for the
    /// MySQL source: absent derives them from the cores (the cores beyond
    /// two, at most four); `0` decodes on the source task. At most
    /// [`MYSQL_DECODE_WORKERS_MAX`].
    #[serde(
        default,
        deserialize_with = "bounded_decode_workers",
        skip_serializing_if = "Option::is_none"
    )]
    pub decode_workers: Option<usize>,
    /// The byte bound of the source's schema cache (the proven schemas of
    /// its active tables; a schema left out is proven again at its table's
    /// next rows): absent, a quarter of the process's memory limit, 256 MiB
    /// to 8 GiB (1 GiB with no limit). Within
    /// [`MYSQL_SELECTION_CACHE_BYTES`].
    #[serde(
        default,
        deserialize_with = "bounded_selection_cache_bytes",
        skip_serializing_if = "Option::is_none"
    )]
    pub selection_cache_bytes: Option<u64>,
    /// Bounds of the schema proofs: see [`MariadbProofCfg`].
    #[serde(default)]
    pub proofs: MariadbProofCfg,
    /// Opt-in controlled credential rotation, as for the MySQL source
    /// (file-backed or Vault-backed credentials).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rotation: Option<CredentialRotationCfg>,
    /// What a table's changed schema after a failover does, as for the
    /// MySQL source: `adapt` (default) continues with the new schema,
    /// `halt` stops the source.
    #[serde(default)]
    pub on_schema_drift: OnSchemaDrift,
}

/// Bounds of the MariaDB schema proofs (`docs/src/sources/mariadb.md`,
/// "Schema proof bounds"). A proof reads the table's catalog entry (no lock,
/// no open transaction) and waits for the source's DDL reader to pass the
/// read. Every field is bounded (see the `MARIADB_PROOF_*` ranges); a value
/// outside its range fails configuration.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(try_from = "MariadbProofCfgRaw")]
pub struct MariadbProofCfg {
    /// How long a proof (and an online copy's read) waits for the DDL
    /// reader to pass its catalog read. Past it the source stops (fail
    /// closed).
    pub capture_wait_secs: u32,
    /// Catalog reads before one that the server answers with warnings is
    /// refused.
    pub capture_attempts: u32,
    /// The pause between those reads.
    pub capture_pause_ms: u64,
}

/// `capture_wait_secs`: 1 s to 300 s (as the MySQL source's).
pub const MARIADB_PROOF_CAPTURE_WAIT_SECS: std::ops::RangeInclusive<u32> =
    1..=300;
/// `capture_attempts`: 1 to 20.
pub const MARIADB_PROOF_CAPTURE_ATTEMPTS: std::ops::RangeInclusive<u32> =
    1..=20;
/// `capture_pause_ms`: 10 ms to 5 s.
pub const MARIADB_PROOF_CAPTURE_PAUSE_MS: std::ops::RangeInclusive<u64> =
    10..=5_000;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MariadbProofCfgRaw {
    #[serde(default = "MariadbProofCfg::default_capture_wait_secs")]
    capture_wait_secs: u32,
    #[serde(default = "MariadbProofCfg::default_capture_attempts")]
    capture_attempts: u32,
    #[serde(default = "MariadbProofCfg::default_capture_pause_ms")]
    capture_pause_ms: u64,
}

impl TryFrom<MariadbProofCfgRaw> for MariadbProofCfg {
    type Error = String;

    fn try_from(r: MariadbProofCfgRaw) -> Result<Self, String> {
        Ok(Self {
            capture_wait_secs: in_range(
                "capture_wait_secs",
                r.capture_wait_secs,
                &MARIADB_PROOF_CAPTURE_WAIT_SECS,
            )?,
            capture_attempts: in_range(
                "capture_attempts",
                r.capture_attempts,
                &MARIADB_PROOF_CAPTURE_ATTEMPTS,
            )?,
            capture_pause_ms: in_range(
                "capture_pause_ms",
                r.capture_pause_ms,
                &MARIADB_PROOF_CAPTURE_PAUSE_MS,
            )?,
        })
    }
}

impl MariadbProofCfg {
    fn default_capture_wait_secs() -> u32 {
        60
    }
    fn default_capture_attempts() -> u32 {
        5
    }
    fn default_capture_pause_ms() -> u64 {
        100
    }
}

impl Default for MariadbProofCfg {
    fn default() -> Self {
        Self {
            capture_wait_secs: Self::default_capture_wait_secs(),
            capture_attempts: Self::default_capture_attempts(),
            capture_pause_ms: Self::default_capture_pause_ms(),
        }
    }
}

impl std::fmt::Debug for MariadbSrcCfg {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MariadbSrcCfg")
            .field("id", &self.id)
            .field("dsn", &debug_dsn(&self.dsn))
            .field("dsn_secret", &self.dsn_secret)
            .field("credentials", &self.credentials)
            .field("tables", &self.tables)
            .field("table_options", &self.table_options)
            .field("snapshot", &self.snapshot)
            .field("outbox", &self.outbox)
            .field("decode_workers", &self.decode_workers)
            .field("selection_cache_bytes", &self.selection_cache_bytes)
            .field("proofs", &self.proofs)
            .field("rotation", &self.rotation)
            .field("on_schema_drift", &self.on_schema_drift)
            .finish()
    }
}

/// Before images of a MongoDB update or delete (pre-images, stored by the
/// server when the collection has `changeStreamPreAndPostImages` on).
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum BeforeImages {
    /// The before image is the key only.
    #[default]
    Off,
    /// The pre-image when the server has it, else the key only.
    WhenAvailable,
    /// The pre-image; a missing one stops the pipeline.
    Required,
}

/// The Extended JSON form of a MongoDB document.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum JsonMode {
    /// Readable: numbers as numbers, dates as ISO-8601 (years 1970 to
    /// 9999). Values are exact; the BSON number type is not kept.
    #[default]
    Relaxed,
    /// Every value keeps its BSON type (`{"$numberLong": "5"}`).
    Canonical,
}

/// A MongoDB source: one change stream over the selected collections of a
/// replica set (MongoDB 7.0 or later). Updates take the post-image, so
/// each selected collection needs `changeStreamPreAndPostImages` on.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MongodbSrcCfg {
    pub id: String,
    /// Inline connection string (`mongodb://...`, may embed credentials):
    /// a replica set member, or `mongos` of a sharded cluster.
    /// Exactly one of `uri` or `uri_secret` must be set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uri: Option<String>,
    /// Reference to a secret holding the entire connection string.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uri_secret: Option<secrets::SecretReference>,
    /// Collection patterns: `db.collection` or `db.*`.
    pub collections: Vec<String>,
    #[serde(default)]
    pub before_images: BeforeImages,
    #[serde(default)]
    pub json_mode: JsonMode,
    /// The initial snapshot and table jobs: online only.
    #[serde(default)]
    pub snapshot: SnapshotCfg,
}

impl std::fmt::Debug for MongodbSrcCfg {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MongodbSrcCfg")
            .field("id", &self.id)
            .field(
                "uri",
                &self.uri.as_ref().map(|u| common::dsn::redact_dsn(u)),
            )
            .field("uri_secret", &self.uri_secret)
            .field("collections", &self.collections)
            .field("before_images", &self.before_images)
            .field("json_mode", &self.json_mode)
            .field("snapshot", &self.snapshot)
            .finish()
    }
}

impl MongodbSrcCfg {
    /// The rules serde cannot express: one connection string; at least one
    /// collection; each pattern `db.collection` or `db.*`, never a system
    /// database.
    pub fn validate(&self) -> Result<(), String> {
        match (&self.uri, &self.uri_secret) {
            (Some(_), None) | (None, Some(_)) => {}
            _ => {
                return Err(format!(
                    "mongodb source {}: exactly one of uri or uri_secret must be set",
                    self.id
                ));
            }
        }
        if self.collections.is_empty() {
            return Err(format!(
                "mongodb source {}: collections must name at least one collection",
                self.id
            ));
        }
        for p in &self.collections {
            let ok = match p.split_once('.') {
                Some((db, coll)) => {
                    !db.is_empty()
                        && !coll.is_empty()
                        && db != "*"
                        && !db.contains('*')
                        && (coll == "*" || !coll.contains('*'))
                        && !matches!(db, "admin" | "local" | "config")
                }
                None => false,
            };
            if !ok {
                return Err(format!(
                    "mongodb source {}: collection pattern {p:?} must be `db.collection` or \
                     `db.*` outside the admin, local and config databases",
                    self.id
                ));
            }
        }
        let refused = if self.snapshot.strategy != SnapshotStrategy::Online {
            Some("a mongodb source copies online only")
        } else if self.snapshot.signal_table
            != snapshot_cfg::default_signal_table()
        {
            Some("a mongodb source has no signal_table")
        } else if self.snapshot.intra_table_parallel {
            Some("a mongodb source has no intra_table_parallel")
        } else {
            None
        };
        if let Some(r) = refused {
            return Err(format!("mongodb source {}: snapshot: {r}", self.id));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", content = "config", rename_all = "lowercase")]
pub enum SourceCfg {
    Postgres(PostgresSrcCfg),
    Mysql(MysqlSrcCfg),
    Mariadb(MariadbSrcCfg),
    Mongodb(MongodbSrcCfg),
}

impl SourceCfg {
    pub fn source_id(&self) -> &str {
        match self {
            SourceCfg::Postgres(c) => &c.id,
            SourceCfg::Mysql(c) => &c.id,
            SourceCfg::Mariadb(c) => &c.id,
            SourceCfg::Mongodb(c) => &c.id,
        }
    }

    /// The configured table patterns.
    pub fn tables(&self) -> &[String] {
        match self {
            SourceCfg::Postgres(c) => &c.tables,
            SourceCfg::Mysql(c) => &c.tables,
            SourceCfg::Mariadb(c) => &c.tables,
            SourceCfg::Mongodb(c) => &c.collections,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum ProcessorCfg {
    #[serde(rename = "javascript")]
    Javascript {
        id: String,
        inline: String,
        limits: Option<JsLimits>,
    },
    #[serde(rename = "outbox")]
    Outbox {
        #[serde(flatten)]
        config: Box<OutboxProcessorCfg>,
    },
    #[serde(rename = "flatten")]
    Flatten {
        #[serde(flatten)]
        config: Box<FlattenProcessorCfg>,
    },
    #[serde(rename = "filter")]
    Filter {
        #[serde(flatten)]
        config: Box<FilterProcessorCfg>,
    },
    /// One grouped event per source transaction.
    #[serde(rename = "transaction")]
    Transaction {
        #[serde(flatten)]
        config: Box<TransactionProcessorCfg>,
    },
    /// A WASM component run on each batch (`docs/src/processors.md`).
    #[serde(rename = "wasm")]
    Wasm {
        id: String,
        /// The component file.
        module: std::path::PathBuf,
        /// The SHA-256 of the component file, in hex.
        #[serde(deserialize_with = "wasm_cfg::sha256_hex")]
        sha256: String,
        limits: Option<WasmLimits>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Sharding {
    pub mode: String,
    pub count: Option<u32>,
    pub key: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectionPolicy {
    pub default_mode: Option<String>,
    pub preferred_replica: Option<String>,
    pub limits: Option<ConnectionLimits>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectionLimits {
    pub max_dedicated_per_source: Option<u32>,
}

/// What to do when a single source transaction exceeds the accumulation limits
/// (`max_tx_events` / `max_tx_bytes`) while `respect_source_tx` is in effect.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default,
)]
#[serde(rename_all = "snake_case")]
pub enum OversizedTxPolicy {
    /// Stop the pipeline with a typed fatal error rather than split or drop the
    /// transaction. The transaction is replayed whole from the last checkpoint
    /// on restart.
    #[default]
    Fail,
    /// Deliver the transaction in pieces of the batch size. The checkpoint
    /// stays before the transaction until its last piece, so a restart reads
    /// it again from its start (at-least-once). Its events carry
    /// `transaction.split: true`.
    Split,
}

impl OversizedTxPolicy {
    /// The `max_tx_events` cap when the pipeline does not set one.
    pub fn default_max_tx_events(self) -> usize {
        match self {
            Self::Fail => 250_000,
            Self::Split => 10_000,
        }
    }

    /// The `max_tx_bytes` cap when the pipeline does not set one.
    pub fn default_max_tx_bytes(self) -> usize {
        match self {
            Self::Fail => 128 * 1024 * 1024,
            Self::Split => 16 * 1024 * 1024,
        }
    }
}

/// The pipeline-level batch (the **commit unit**). Coordinator will build batches
/// using these thresholds and checkpoint after a batch is accepted by sinks.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct BatchConfig {
    /// Flush when this many events have been accumulated.
    pub max_events: Option<usize>,
    /// Flush when the decoded memory of the batch (`Event::size_bytes`)
    /// reaches this threshold (bytes).
    pub max_bytes: Option<usize>,
    /// Flush when this much time has elapsed since batch start (ms).
    pub max_ms: Option<u64>,
    /// When the input drains and nothing is in flight, a batch of whole
    /// transactions is delivered at once, but no sooner than this long
    /// (ms) after the previous such delivery: a steady trickle is batched
    /// over this window instead of delivered one transaction at a time.
    pub min_flush_interval_ms: Option<u64>,
    /// If true, never split a single source transaction (e.g., MySQL XID) across batches.
    pub respect_source_tx: Option<bool>,
    /// How many batches may be in-flight concurrently (keep 1 until we add WAL).
    pub max_inflight: Option<usize>,
    /// Hard cap on events buffered for one source transaction before the
    /// `oversized_tx` policy fires. Only consulted when `respect_source_tx`.
    /// Unset: [`OversizedTxPolicy::default_max_tx_events`] of the policy.
    pub max_tx_events: Option<usize>,
    /// Hard cap on the decoded memory (`Event::size_bytes`) of one source transaction
    /// before the `oversized_tx` policy fires. Only consulted when
    /// `respect_source_tx`. Unset: [`OversizedTxPolicy::default_max_tx_bytes`]
    /// of the policy.
    pub max_tx_bytes: Option<usize>,
    /// What to do when a transaction exceeds `max_tx_events`/`max_tx_bytes`.
    /// Unset: the runner picks `split`, or `fail` for a pipeline that needs
    /// every batch to end at a source transaction (exactly-once Kafka,
    /// durable S3, replay capture).
    pub oversized_tx: Option<OversizedTxPolicy>,
    /// Items the queue between the source and the coordinator holds.
    /// Unset: [`DEFAULT_SOURCE_QUEUE_EVENTS`].
    pub source_queue_events: Option<usize>,
    /// Decoded memory (`Event::size_bytes`) the queue between the source and
    /// the coordinator holds. Unset: two batches at `max_bytes` (clamped to
    /// [`MAX_SOURCE_QUEUE_BYTES`]), or [`DEFAULT_SOURCE_QUEUE_BYTES`] when
    /// `max_bytes` is unset.
    pub source_queue_bytes: Option<usize>,
}

/// Default item bound of the source queue.
pub const DEFAULT_SOURCE_QUEUE_EVENTS: usize =
    deltaforge_core::SOURCE_QUEUE_ITEMS;
/// Default byte bound of the source queue: two batches at the default
/// `max_bytes`.
pub const DEFAULT_SOURCE_QUEUE_BYTES: usize =
    deltaforge_core::SOURCE_QUEUE_BYTES;
/// Largest byte bound of the source queue (it counts bytes in a `u32`).
pub const MAX_SOURCE_QUEUE_BYTES: usize = u32::MAX as usize;
/// Largest item bound of the source queue.
pub const MAX_SOURCE_QUEUE_EVENTS: usize = u32::MAX as usize;

impl BatchConfig {
    /// The (items, bytes) bounds of the source queue, or why a setting is
    /// refused.
    pub fn source_queue_bounds(&self) -> Result<(usize, usize), String> {
        let events = self
            .source_queue_events
            .unwrap_or(DEFAULT_SOURCE_QUEUE_EVENTS);
        if events == 0 {
            return Err("batch.source_queue_events must be at least 1".into());
        }
        if events > MAX_SOURCE_QUEUE_EVENTS {
            return Err(format!(
                "batch.source_queue_events is {events}, above the largest \
                 queue bound {MAX_SOURCE_QUEUE_EVENTS}"
            ));
        }
        let bytes = match self.source_queue_bytes {
            Some(0) => {
                return Err(
                    "batch.source_queue_bytes must be at least 1".into()
                );
            }
            Some(b) if b > MAX_SOURCE_QUEUE_BYTES => {
                return Err(format!(
                    "batch.source_queue_bytes is {b}, above the largest \
                     queue bound {MAX_SOURCE_QUEUE_BYTES}"
                ));
            }
            Some(b) => b,
            None => self.max_bytes.map_or(DEFAULT_SOURCE_QUEUE_BYTES, |m| {
                m.saturating_mul(2).clamp(1, MAX_SOURCE_QUEUE_BYTES)
            }),
        };
        Ok((events, bytes))
    }
}

impl Default for BatchConfig {
    fn default() -> Self {
        Self {
            max_events: Some(2000),
            max_bytes: Some(16 * 1024 * 1024),
            max_ms: Some(50),
            min_flush_interval_ms: Some(40),
            respect_source_tx: Some(true),
            max_inflight: Some(1),
            max_tx_events: None,
            max_tx_bytes: None,
            oversized_tx: None,
            source_queue_events: None,
            source_queue_bytes: None,
        }
    }
}

/// Per-component performance knobs that do **not** change the commit unit.
/// Pipeline Components can optionally process the coordinator's batch in smaller chunks.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct MicrobatchConfig {
    pub max_events: Option<usize>,
    pub max_bytes: Option<usize>,
    pub max_ms: Option<u64>,
}

/// How sink acks gate checkpointing when multiple sinks are configured.
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum CommitPolicy {
    /// All sinks (or all marked as required) must ack the batch.
    All,
    /// Only sinks marked as `required: true` must ack; optional sinks are best-effort.
    #[default]
    Required,
    /// Checkpoint after at least `quorum` sinks ack (availability over consistency).
    Quorum { quorum: usize },
}

// ── Event journal (DLQ, replay) ──────────────────────────────────────────────

/// Top-level journal configuration. Opt-in: `enabled: false` by default.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct JournalConfig {
    /// Master switch. When false, no journal streams are active.
    pub enabled: bool,
    /// Maximum event payload size (bytes) stored in journal entries.
    /// Payloads exceeding this are truncated with `payload_truncated: true`.
    pub max_event_bytes: usize,
    /// DLQ stream configuration.
    pub dlq: DlqStreamConfig,
    /// Replay stream configuration. `None` = replay journaling disabled.
    #[serde(default)]
    pub replay: Option<ReplayStreamConfig>,
}

impl Default for JournalConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            max_event_bytes: 256 * 1024, // 256KB
            dlq: DlqStreamConfig::default(),
            replay: None,
        }
    }
}

/// Replay stream configuration. Present and `enabled` turns on pre-processing capture
/// of every committed source commit unit for later re-delivery.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ReplayStreamConfig {
    /// Turns capture on. When false the stream is configured but inert.
    pub enabled: bool,
    /// Retention: drop envelopes older than this many seconds (0 = no age limit),
    /// never past the pin of an active replay job.
    pub retention_secs: u64,
    /// Optional capacity caps enforced oldest-first (never past an active-job pin).
    /// 0 = unbounded.
    pub max_entries: u64,
    pub max_bytes: u64,
    /// A captured envelope larger than this fails closed (never truncated - replay
    /// source data must be lossless). 0 = unbounded.
    pub max_envelope_bytes: usize,
}

impl Default for ReplayStreamConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            retention_secs: 24 * 3600, // 24h
            max_entries: 0,
            max_bytes: 0,
            max_envelope_bytes: 8 * 1024 * 1024, // 8 MiB
        }
    }
}

/// Dead letter queue stream configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct DlqStreamConfig {
    /// Maximum number of entries in the DLQ queue.
    pub max_entries: u64,
    /// Auto-purge entries older than this (seconds). 0 = no age limit.
    pub max_age_secs: u64,
    /// What happens when the DLQ reaches max_entries.
    pub overflow_policy: OverflowPolicy,
}

impl Default for DlqStreamConfig {
    fn default() -> Self {
        Self {
            max_entries: 10_000,
            max_age_secs: 7 * 24 * 3600, // 7 days
            overflow_policy: OverflowPolicy::default(),
        }
    }
}

/// Behavior when the DLQ queue is full.
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum OverflowPolicy {
    /// Remove oldest entry, admit newest. Most recent failures are usually
    /// most valuable for investigation.
    #[default]
    DropOldest,
    /// Reject the write. The failed event is not persisted and is dropped
    /// after an error log.
    Reject,
    /// Block the pipeline until space is available (operator acks entries).
    /// Visible via health endpoint as `degraded`.
    Block,
}

pub fn load_from_path(file_path: &str) -> ConfigResult<PipelineSpec> {
    let raw = fs::read_to_string(file_path).map_err(|e| ConfigError::Io {
        path: file_path.to_owned(),
        source: e,
    })?;

    let with_env = shellexpand::env_with_context(&raw, |var_name: &str| {
        match std::env::var(var_name) {
            Ok(val) => Ok(Some(val)),
            Err(_) => {
                // Unknown variable - pass through as-is.
                // This allows routing templates like ${source.table}
                // to coexist with env vars like ${KAFKA_BROKERS}.
                warn!(
                    var = var_name,
                    "unresolved variable, passing through as template"
                );
                Ok::<Option<String>, std::env::VarError>(Some(format!(
                    "${{{}}}",
                    var_name
                )))
            }
        }
    })
    .map_err(|e| ConfigError::Env {
        path: file_path.to_owned(),
        source: e,
    })?
    .to_string();
    let spec: PipelineSpec =
        serde_yaml::from_str(&with_env).map_err(|e| ConfigError::Parse {
            path: file_path.to_owned(),
            source: e,
        })?;

    Ok(spec)
}

pub fn load_from_dir(dir_path: &str) -> ConfigResult<Vec<PipelineSpec>> {
    let mut specs = Vec::<PipelineSpec>::new();
    for entry in WalkDir::new(dir_path)
        .into_iter()
        .filter_map(|e| e.ok())
        .filter(|e| e.metadata().map(|m| m.is_file()).unwrap_or(false))
        .filter(|e| {
            e.path()
                .extension()
                .map(|ext| ext == "yaml" || ext == "yml")
                .unwrap_or(false)
        })
    {
        if let Some(path_str) = entry.path().to_str() {
            let spec = load_from_path(path_str)?;
            specs.push(spec);
        } else {
            error!(file=%entry.path().display(), "skipping file in config dir")
        }
    }

    Ok(specs)
}

pub fn load_cfg(path: &str) -> ConfigResult<Vec<PipelineSpec>> {
    let cfg_path = std::path::Path::new(path);

    match cfg_path.is_dir() {
        true => load_from_dir(path),
        false => {
            let spec = load_from_path(path)?;
            Ok(vec![spec])
        }
    }
}

#[cfg(test)]
mod rotation_trigger_tests {
    use super::*;

    #[test]
    fn file_trigger_parses() {
        let yaml = r#"
trigger:
  type: file
  trusted_root: /var/run/secrets/db
poll_interval_ms: 500
"#;
        let cfg: CredentialRotationCfg = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(cfg.poll_interval_ms, 500);
        match cfg.trigger {
            RotationTriggerCfg::File { trusted_root } => {
                assert_eq!(trusted_root.to_str(), Some("/var/run/secrets/db"))
            }
            other => panic!("expected file trigger, got {other:?}"),
        }
    }

    #[test]
    fn vault_trigger_token_file_parses_with_defaults() {
        let yaml = r#"
trigger:
  type: vault
  address: https://vault.internal:8200
  auth:
    method: token_file
    path: /var/run/secrets/vault/token
"#;
        let cfg: CredentialRotationCfg = serde_yaml::from_str(yaml).unwrap();
        // Shared timing defaults still apply.
        assert_eq!(cfg.poll_interval_ms, default_rotation_poll_ms());
        match cfg.trigger {
            RotationTriggerCfg::Vault(v) => {
                assert_eq!(v.address, "https://vault.internal:8200");
                assert!(!v.allow_insecure_http);
                match v.auth {
                    VaultAuthCfg::TokenFile { path, .. } => assert_eq!(
                        path.to_str(),
                        Some("/var/run/secrets/vault/token")
                    ),
                    other => panic!("expected token_file, got {other:?}"),
                }
            }
            other => panic!("expected vault trigger, got {other:?}"),
        }
    }

    #[test]
    fn vault_trigger_kubernetes_defaults_mount() {
        let yaml = r#"
trigger:
  type: vault
  address: https://vault:8200
  allow_insecure_http: false
  auth:
    method: kubernetes
    role: orders-app
    jwt_path: /var/run/secrets/kubernetes.io/serviceaccount/token
"#;
        let cfg: CredentialRotationCfg = serde_yaml::from_str(yaml).unwrap();
        match cfg.trigger {
            RotationTriggerCfg::Vault(v) => match v.auth {
                VaultAuthCfg::Kubernetes { mount, role, .. } => {
                    assert_eq!(mount, "kubernetes"); // defaulted
                    assert_eq!(role, "orders-app");
                }
                other => panic!("expected kubernetes, got {other:?}"),
            },
            other => panic!("expected vault trigger, got {other:?}"),
        }
    }

    #[test]
    fn missing_trigger_and_legacy_root_is_rejected() {
        // Neither a `trigger` nor the deprecated `trusted_root`: must not parse.
        let yaml = "poll_interval_ms: 500\n";
        assert!(serde_yaml::from_str::<CredentialRotationCfg>(yaml).is_err());
    }

    #[test]
    fn deprecated_flat_file_shape_parses_identically() {
        // Pre-`trigger` configurations used a top-level `trusted_root`; they must
        // keep parsing, identically to the explicit file trigger.
        let legacy = r#"
trusted_root: /var/run/secrets/db
poll_interval_ms: 300
debounce_ms: 100
"#;
        let modern = r#"
trigger:
  type: file
  trusted_root: /var/run/secrets/db
poll_interval_ms: 300
debounce_ms: 100
"#;
        let a: CredentialRotationCfg = serde_yaml::from_str(legacy).unwrap();
        let b: CredentialRotationCfg = serde_yaml::from_str(modern).unwrap();
        assert_eq!(a, b);
        assert!(matches!(a.trigger, RotationTriggerCfg::File { .. }));
    }

    #[test]
    fn trigger_and_legacy_root_together_is_rejected() {
        let yaml = r#"
trusted_root: /a
trigger:
  type: file
  trusted_root: /b
"#;
        assert!(serde_yaml::from_str::<CredentialRotationCfg>(yaml).is_err());
    }

    #[test]
    fn vault_trigger_requires_address() {
        let yaml = r#"
trigger:
  type: vault
  auth:
    method: token_file
    path: /t
"#;
        assert!(serde_yaml::from_str::<CredentialRotationCfg>(yaml).is_err());
    }
}

#[cfg(test)]
mod table_options_tests {
    use super::*;

    #[test]
    fn mysql_table_options_parse_with_identity_columns() {
        let yaml = r#"
id: m1
dsn: "mysql://root@localhost/shop"
tables:
  - shop.orders
  - shop.events_*
table_options:
  shop.orders:
    identity_columns: [tenant_id, order_id]
    assume_unique: true
"#;
        let cfg: MysqlSrcCfg = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(cfg.tables, vec!["shop.orders", "shop.events_*"]);
        let opts = cfg.table_options.get("shop.orders").unwrap();
        assert_eq!(
            opts.identity_columns.as_deref(),
            Some(&["tenant_id".to_string(), "order_id".to_string()][..])
        );
        assert!(opts.assume_unique);
    }

    #[test]
    fn table_options_defaults_when_absent() {
        let yaml = r#"
id: p1
dsn: "postgres://localhost/shop"
publication: pub1
slot: slot1
tables:
  - public.orders
"#;
        let cfg: PostgresSrcCfg = serde_yaml::from_str(yaml).unwrap();
        assert!(cfg.table_options.is_empty());
    }

    #[test]
    fn assume_unique_defaults_false() {
        let opts: TableOptions =
            serde_yaml::from_str("identity_columns: [id]").unwrap();
        assert!(!opts.assume_unique);
    }
}

#[cfg(test)]
mod mongodb_cfg_tests {
    use super::*;

    fn spec(config: &str) -> Result<PipelineSpec, serde_yaml::Error> {
        serde_yaml::from_str(&format!(
            r#"
metadata: {{name: p, tenant: t}}
spec:
  source:
    type: mongodb
    config:
{config}
  processors: []
  sinks: []
"#
        ))
    }

    fn mongo(s: &PipelineSpec) -> &MongodbSrcCfg {
        match &s.spec.source {
            SourceCfg::Mongodb(c) => c,
            _ => panic!("not a MongoDB source"),
        }
    }

    #[test]
    fn a_mongodb_snapshot_is_online_and_off_without_a_snapshot_block() {
        let s = spec(
            "      id: m\n      uri: \"mongodb://db/\"\n      collections: [shop.orders]",
        )
        .unwrap();
        // No snapshot block: no snapshot, as for every source.
        let c = mongo(&s);
        assert_eq!(c.snapshot.mode, SnapshotMode::Never);
        assert_eq!(c.snapshot.strategy, SnapshotStrategy::Online);
        c.validate().unwrap();
        // A snapshot block without a mode: the initial snapshot, online.
        let s = spec(
            "      id: m\n      uri: \"mongodb://db/\"\n      collections: [shop.orders]\n      snapshot: {}",
        )
        .unwrap();
        let c = mongo(&s);
        assert_eq!(c.snapshot.mode, SnapshotMode::Initial);
        assert_eq!(c.snapshot.strategy, SnapshotStrategy::Online);
        c.validate().unwrap();
    }

    #[test]
    fn point_in_time_signal_table_and_intra_table_parallel_are_refused_for_mongodb()
     {
        for (extra, word) in [
            ("snapshot: {strategy: point_in_time}", "online"),
            ("snapshot: {signal_table: shop.signals}", "signal_table"),
            (
                "snapshot: {intra_table_parallel: true}",
                "intra_table_parallel",
            ),
        ] {
            let s = spec(&format!(
                "      id: m\n      uri: \"mongodb://db/\"\n      collections: [shop.orders]\n      {extra}"
            ))
            .unwrap();
            let e = mongo(&s).validate().unwrap_err();
            assert!(e.contains(word), "{extra}: {e}");
        }
    }

    #[test]
    fn a_mongodb_source_parses_with_defaults() {
        let s = spec(
            "      id: m\n      uri: \"mongodb://db/?replicaSet=rs0\"\n      collections: [shop.orders]",
        )
        .unwrap();
        let c = mongo(&s);
        assert_eq!(s.spec.source.source_id(), "m");
        assert_eq!(s.spec.source.tables(), ["shop.orders"]);
        assert_eq!(c.before_images, BeforeImages::Off);
        assert_eq!(c.json_mode, JsonMode::Relaxed);
        c.validate().unwrap();
        let s = spec(
            "      id: m\n      uri: \"mongodb://db/\"\n      collections: [shop.orders]\n      before_images: required\n      json_mode: canonical",
        )
        .unwrap();
        assert_eq!(mongo(&s).before_images, BeforeImages::Required);
        assert_eq!(mongo(&s).json_mode, JsonMode::Canonical);
    }

    #[test]
    fn uri_and_uri_secret_are_exclusive_and_one_is_needed() {
        let none =
            spec("      id: m\n      collections: [shop.orders]").unwrap();
        assert!(mongo(&none).validate().unwrap_err().contains("uri"));
        let both = spec(
            "      id: m\n      uri: \"mongodb://db/\"\n      uri_secret: {provider: env, location: X}\n      collections: [shop.orders]",
        )
        .unwrap();
        assert!(mongo(&both).validate().unwrap_err().contains("uri"));
        let empty = spec(
            "      id: m\n      uri: \"mongodb://db/\"\n      collections: []",
        )
        .unwrap();
        assert!(
            mongo(&empty)
                .validate()
                .unwrap_err()
                .contains("collections")
        );
    }

    #[test]
    fn system_databases_and_bad_patterns_are_refused() {
        for p in [
            "admin.x", "local.*", "config.y", "nodot", "*.orders", ".x", "db.",
        ] {
            let s = spec(&format!(
                "      id: m\n      uri: \"mongodb://db/\"\n      collections: [\"{p}\"]"
            ))
            .unwrap();
            assert!(mongo(&s).validate().is_err(), "{p} must be refused");
        }
    }
}

#[cfg(test)]
mod mariadb_cfg_tests {
    use super::*;

    fn spec(config: &str) -> Result<PipelineSpec, serde_yaml::Error> {
        serde_yaml::from_str(&format!(
            r#"
metadata: {{name: p, tenant: t}}
spec:
  source:
    type: mariadb
    config:
{config}
  processors: []
  sinks: []
"#
        ))
    }

    #[test]
    fn a_mariadb_source_takes_its_options_and_refuses_mysql_only_ones() {
        let s = spec(
            r#"      id: m
      dsn: "mysql://df:PLANTED-MDB-PW@db:3306/"
      tables: [shop.orders]
      table_options: {shop.orders: {identity_columns: [id]}}
      snapshot: {mode: initial}
      outbox: {tables: ["*.outbox"]}
      decode_workers: 2
      selection_cache_bytes: 33554432
      proofs: {capture_wait_secs: 120, capture_attempts: 9, capture_pause_ms: 250}
      rotation: {trigger: {type: file, trusted_root: /run/secrets/db}}
      on_schema_drift: halt"#,
        )
        .unwrap();
        let SourceCfg::Mariadb(c) = &s.spec.source else {
            panic!("not a MariaDB source");
        };
        assert_eq!(s.spec.source.source_id(), "m");
        assert_eq!(s.spec.source.tables(), ["shop.orders"]);
        assert_eq!(
            c.table_options["shop.orders"].identity_columns.as_deref(),
            Some(&["id".to_string()][..])
        );
        assert!(
            c.outbox
                .as_ref()
                .expect("outbox")
                .allow_list()
                .matches("shop", "outbox")
        );
        assert_eq!(c.decode_workers, Some(2));
        assert_eq!(c.selection_cache_bytes, Some(32 * 1024 * 1024));
        assert_eq!(
            c.proofs,
            MariadbProofCfg {
                capture_wait_secs: 120,
                capture_attempts: 9,
                capture_pause_ms: 250,
            }
        );
        assert!(matches!(
            c.rotation.as_ref().map(|r| &r.trigger),
            Some(RotationTriggerCfg::File { trusted_root })
                if trusted_root == std::path::Path::new("/run/secrets/db")
        ));
        assert_eq!(c.on_schema_drift, OnSchemaDrift::Halt);
        // Neither Debug nor the sanitized view shows the password.
        assert!(!format!("{c:?}").contains("PLANTED-MDB-PW"));
        let shown = sanitized_spec_value(&s).to_string();
        assert!(!shown.contains("PLANTED-MDB-PW"), "{shown}");
        assert!(shown.contains("\"mariadb\""), "{shown}");

        for option in [
            "type_mapping: v2",
            // A MySQL proof bound has no meaning for MariaDB.
            "proofs: {max_seek_ms: 10}",
        ] {
            let err = spec(&format!(
                "      id: m\n      dsn: \"mysql://db/\"\n      tables: []\n      {option}"
            ))
            .err()
            .unwrap_or_else(|| panic!("{option} must be refused"));
            assert!(
                err.to_string().contains("unknown field"),
                "{option}: {err}"
            );
        }
        // The tuning options keep the MySQL source's bounds.
        for (option, field) in [
            ("decode_workers: 65", "decode_workers"),
            ("selection_cache_bytes: 1024", "selection_cache_bytes"),
            ("proofs: {capture_wait_secs: 0}", "proofs.capture_wait_secs"),
            (
                "proofs: {capture_wait_secs: 301}",
                "proofs.capture_wait_secs",
            ),
            ("proofs: {capture_attempts: 0}", "proofs.capture_attempts"),
            ("proofs: {capture_attempts: 21}", "proofs.capture_attempts"),
            ("proofs: {capture_pause_ms: 9}", "proofs.capture_pause_ms"),
            (
                "proofs: {capture_pause_ms: 5001}",
                "proofs.capture_pause_ms",
            ),
        ] {
            let err = spec(&format!(
                "      id: m\n      dsn: \"mysql://db/\"\n      tables: []\n      {option}"
            ))
            .err()
            .unwrap_or_else(|| panic!("{option} must be refused"));
            assert!(err.to_string().contains(field), "{option}: {err}");
        }
    }
}

#[cfg(test)]
mod source_queue_tests {
    use super::*;

    const MIB: usize = 1024 * 1024;

    #[test]
    fn the_defaults_are_unchanged() {
        assert_eq!(
            BatchConfig::default().source_queue_bounds(),
            Ok((8_192, 32 * MIB))
        );
    }

    #[test]
    fn the_byte_bound_follows_max_bytes() {
        let b = BatchConfig {
            max_bytes: Some(64 * MIB),
            ..Default::default()
        };
        assert_eq!(b.source_queue_bounds(), Ok((8_192, 128 * MIB)));
    }

    #[test]
    fn unbounded_batches_keep_the_default_queue() {
        let b = BatchConfig {
            max_bytes: None,
            ..Default::default()
        };
        assert_eq!(b.source_queue_bounds(), Ok((8_192, 32 * MIB)));
    }

    #[test]
    fn a_derived_bound_is_clamped_to_the_queue_limit() {
        let b = BatchConfig {
            max_bytes: Some(3 * 1024 * MIB),
            ..Default::default()
        };
        assert_eq!(b.source_queue_bounds(), Ok((8_192, 4_294_967_295)));
    }

    #[test]
    fn explicit_settings_win() {
        let b = BatchConfig {
            source_queue_events: Some(100),
            source_queue_bytes: Some(MIB),
            ..Default::default()
        };
        assert_eq!(b.source_queue_bounds(), Ok((100, MIB)));
    }

    #[test]
    fn bad_settings_are_refused_by_name() {
        for (b, name) in [
            (
                BatchConfig {
                    source_queue_events: Some(0),
                    ..Default::default()
                },
                "batch.source_queue_events",
            ),
            (
                BatchConfig {
                    source_queue_events: Some(4_294_967_296),
                    ..Default::default()
                },
                "batch.source_queue_events",
            ),
            (
                BatchConfig {
                    source_queue_bytes: Some(0),
                    ..Default::default()
                },
                "batch.source_queue_bytes",
            ),
            (
                BatchConfig {
                    source_queue_bytes: Some(4_294_967_296),
                    ..Default::default()
                },
                "batch.source_queue_bytes",
            ),
        ] {
            let e = b.source_queue_bounds().expect_err(name);
            assert!(e.contains(name), "{e}");
        }
    }

    #[test]
    fn the_settings_parse() {
        let b: BatchConfig = serde_yaml::from_str(
            "source_queue_events: 100\nsource_queue_bytes: 1048576\n",
        )
        .unwrap();
        assert_eq!(b.source_queue_events, Some(100));
        assert_eq!(b.source_queue_bytes, Some(MIB));
        assert_eq!(b.max_bytes, Some(16 * MIB));
    }
}
