//! DeltaForge Core Types
//!
//! This crate defines the core CDC event structure and traits used throughout DeltaForge.
//! The Event structure is designed to be Debezium-compatible at the payload level, enabling
//! seamless integration with existing CDC consumers and tooling.

use std::str::FromStr;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use anyhow::{Result, anyhow};
use async_trait::async_trait;
use checkpoints::CheckpointStore;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;
use tokio::{sync::Notify, task::JoinHandle};
use tokio_util::sync::CancellationToken;
use tracing::warn;

pub mod capture;
pub use capture::{CaptureBoundary, CaptureOrigin, CaptureStart};
pub mod encoding;
pub mod envelope;
pub mod errors;
pub use errors::{ProcessorError, ProcessorFailure, SinkError, SourceError};

pub mod incident;
pub use incident::{IncidentDraft, IncidentId};

pub mod routing;
pub use routing::EventRouting;

pub mod batch_context;
pub use batch_context::BatchContext;

pub mod event_id;
/// Compact JSON output, byte for byte `serde_json`'s.
pub mod json_out;
pub use event_id::{
    EventClass, EventId, IdentityCell, IdentityKind, IdentityValue,
    SourceLineage, TemporalKind,
};

pub mod journal;
pub mod memory_limit;
pub use journal::{DlqMeta, JournalEntry};

pub mod canonical;

/// Document schemas: the closed subset promoted schemas use.
pub mod doc_schema;
pub use canonical::{CanonicalRow, CanonicalValue, TypeMapping};
pub mod canonical_json;

/// Durable bindings between sink destinations and source relations.
pub mod ownership;

/// The identity of a source relation (a table).
pub mod relation;
pub use canonical_json::canonical_json_bytes;
pub use relation::SourceRelationIdentity;

mod event_forms;
pub use event_forms::{DurableEvent, NativeOpts, NativePayload};

pub mod replay;

pub mod table_metrics;

mod memory_size;
pub mod source_queue;
pub use source_queue::{
    SOURCE_QUEUE_BYTES, SOURCE_QUEUE_ITEMS, SourcePermit, SourceRx, SourceTx,
    source_queue,
};

/// Long operations recorded for trace export.
pub mod op_trace;

// ============================================================================
// Operation Type
// ============================================================================

/// CDC operation type.
///
/// Serializes to Debezium-compatible single-character codes:
/// - `Create` → "c" (insert)
/// - `Update` → "u"
/// - `Delete` → "d"
/// - `Read` → "r" (snapshot)
/// - `Truncate` → "t"
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Op {
    Create,
    Update,
    Delete,
    Read,
    Truncate,
}

impl Serialize for Op {
    fn serialize<S: Serializer>(
        &self,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for Op {
    fn deserialize<D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        s.parse().map_err(|_| {
            serde::de::Error::unknown_variant(&s, &["c", "u", "d", "r", "t"])
        })
    }
}

impl Op {
    /// Returns the Debezium-compatible string code.
    #[inline]
    pub const fn as_str(&self) -> &'static str {
        match self {
            Op::Create => "c",
            Op::Update => "u",
            Op::Delete => "d",
            Op::Read => "r",
            Op::Truncate => "t",
        }
    }
}

/// Error type for parsing Op from string.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParseOpError(String);

impl std::fmt::Display for ParseOpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "unknown operation code: '{}'", self.0)
    }
}

impl std::error::Error for ParseOpError {}

impl FromStr for Op {
    type Err = ParseOpError;

    /// Parse from Debezium string code.
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "c" => Ok(Op::Create),
            "u" => Ok(Op::Update),
            "d" => Ok(Op::Delete),
            "r" => Ok(Op::Read),
            "t" => Ok(Op::Truncate),
            _ => Err(ParseOpError(s.to_string())),
        }
    }
}

// ============================================================================
// Source Metadata (Debezium-compatible)
// ============================================================================

/// Source metadata block - matches Debezium's `source` structure.
///
/// Contains information about where the event originated, including
/// connector-specific position information for resume/replay.
///
/// Named `SourceInfo` to avoid collision with the `Source` trait.
/// Serializes to the `"source"` field in the Event JSON.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SourceInfo {
    /// DeltaForge version string (e.g., "deltaforge-0.1.0")
    #[serde(default = "default_version")]
    pub version: String,

    /// Connector type: "mysql", "postgresql", etc.
    pub connector: String,

    /// Logical server/pipeline name - primary identifier for consumers
    pub name: String,

    /// Source event timestamp in milliseconds since epoch
    pub ts_ms: i64,

    /// Database name
    pub db: String,

    /// Schema name (PostgreSQL) - None for MySQL
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schema: Option<String>,

    /// Table name (without schema/db prefix)
    pub table: String,

    /// Snapshot marker: "true", "first", "last", or None
    #[serde(skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<String>,

    /// Connector-specific position fields (flattened into source block)
    #[serde(flatten)]
    pub position: SourcePosition,
}

fn default_version() -> String {
    concat!("deltaforge-", env!("CARGO_PKG_VERSION")).to_string()
}

/// Sentinel `source.schema` of an outbox-captured event (set by the source,
/// cleared by the outbox processor).
pub const OUTBOX_SCHEMA_SENTINEL: &str = "__outbox";

impl SourceInfo {
    /// The namespace of the table's schema versions: [`Self::namespace`],
    /// except that the outbox sentinel names no real level, so an
    /// outbox-tagged row's versions are its database's.
    pub fn schema_namespace(&self) -> &str {
        match self.schema.as_deref() {
            Some(OUTBOX_SCHEMA_SENTINEL) | None => &self.db,
            Some(s) => s,
        }
    }

    /// The namespace that holds the table inside its database: the
    /// PostgreSQL schema. MySQL has no level between database and table, so
    /// its namespace is the database. For display, table selection and
    /// routing; a relation's identity is [`SourceRelationIdentity`].
    pub fn namespace(&self) -> &str {
        self.schema.as_deref().unwrap_or(&self.db)
    }

    /// `namespace.table`: the table within its source's database, as table
    /// selections name it. Not a uniqueness key across sources (see
    /// [`SourceRelationIdentity`]).
    pub fn full_table_name(&self) -> String {
        format!("{}.{}", self.namespace(), self.table)
    }
}

// ============================================================================
// Source Position (Connector-specific)
// ============================================================================

/// Connector-specific position information.
///
/// Flattened into the `source` block to match Debezium's format where
/// position fields appear alongside other source metadata.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct SourcePosition {
    // MySQL-specific fields
    #[serde(skip_serializing_if = "Option::is_none")]
    pub server_id: Option<u32>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub gtid: Option<String>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub file: Option<String>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub pos: Option<u64>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub row: Option<u32>,

    // PostgreSQL-specific fields
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lsn: Option<String>,

    #[serde(rename = "txId", skip_serializing_if = "Option::is_none")]
    pub tx_id: Option<i64>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub xmin: Option<i64>,

    /// The transaction's final LSN (from the `BEGIN` message) - the stable
    /// identity coordinate, distinct from the per-message `lsn`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tx_final_lsn: Option<String>,

    /// The relation OID for the changed table (stable across rename).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub relation_oid: Option<u32>,

    /// Per-transaction change ordinal - reset at `BEGIN`, incremented for every
    /// identity-bearing change before filtering.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub change_ordinal: Option<u32>,

    /// The event's place in the source's commit order, as a number that
    /// only grows: a later commit of the same row has a larger or equal
    /// value. Sinks that keep the highest version per key (Elasticsearch,
    /// ClickHouse) use it. PostgreSQL: the commit LSN (a snapshot row: the
    /// snapshot's LSN). MySQL, MariaDB: see [`VersionClock`]. MongoDB: the
    /// cluster time.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub commit_version: Option<u64>,

    // Snapshot-specific fields
    /// Durable snapshot generation for stable snapshot-row identity. Serialized
    /// (optional) - has lasting operational value.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub snapshot_generation: Option<u64>,

    // Generic sequence (for other sources)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sequence: Option<String>,
}

/// The commit versions of a source whose commit times come from a clock
/// (MySQL, MariaDB): each transaction's version is the larger of its commit
/// time in microseconds and the previous version + 1. Versions then grow
/// strictly in commit order, also when the server clock steps back, and a
/// pipeline started again from empty state starts near the current time,
/// above the versions it wrote before. The last version is kept in the
/// source checkpoint, so a restart gives every event the same version again.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct VersionClock {
    last: Option<u64>,
}

impl VersionClock {
    /// A clock that continues after `last` (from a checkpoint).
    pub fn after(last: Option<u64>) -> Self {
        Self { last }
    }

    /// The next version for a commit at `commit_us`.
    pub fn next(&mut self, commit_us: u64) -> u64 {
        let v = match self.last {
            Some(l) => commit_us.max(l.saturating_add(1)),
            None => commit_us,
        };
        self.last = Some(v);
        v
    }

    /// The last version given, for the checkpoint.
    pub fn last(&self) -> Option<u64> {
        self.last
    }
}

impl SourcePosition {
    /// Create MySQL position info
    pub fn mysql(
        server_id: u32,
        gtid: Option<String>,
        file: Option<String>,
        pos: Option<u64>,
        row: Option<u32>,
    ) -> Self {
        Self {
            server_id: Some(server_id),
            gtid,
            file,
            pos,
            row,
            ..Default::default()
        }
    }

    /// Create PostgreSQL position info
    pub fn postgres(
        lsn: String,
        tx_id: Option<i64>,
        xmin: Option<i64>,
    ) -> Self {
        Self {
            lsn: Some(lsn),
            tx_id,
            xmin,
            ..Default::default()
        }
    }

    /// This position with `version` as its commit version.
    pub fn with_commit_version(mut self, version: Option<u64>) -> Self {
        self.commit_version = version;
        self
    }

    /// Create generic position info
    pub fn generic(sequence: String) -> Self {
        Self {
            sequence: Some(sequence),
            ..Default::default()
        }
    }
}

// ============================================================================
// Transaction Metadata
// ============================================================================

/// Transaction metadata for event grouping.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Transaction {
    /// Transaction identifier (GTID, XID, etc.)
    pub id: String,

    /// Global ordering across all transactions
    #[serde(rename = "total_order", skip_serializing_if = "Option::is_none")]
    pub total_order: Option<u64>,

    /// Ordering within this transaction's data collections
    #[serde(
        rename = "data_collection_order",
        skip_serializing_if = "Option::is_none"
    )]
    pub data_collection_order: Option<u64>,

    /// The transaction was larger than the pipeline's transaction cap and is
    /// delivered in several batches (`oversized_tx: split`). Absent (false)
    /// for a transaction delivered in one batch.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub split: bool,
}

// ============================================================================
// CDC Event (Debezium-compatible payload)
// ============================================================================

/// CDC Event - Debezium-compatible at the payload level.
///
/// Row images are [`CanonicalRow`]s: the single representation of the
/// values. An event has two serialized forms, each chosen explicitly:
/// - the **native** rendering ([`NativePayload`], via
///   [`Event::native`]), which renders the values according to the event's
///   own [`TypeMapping`] and the sink's [`NativeOpts`];
/// - the lossless **durable** form ([`DurableEvent`]), kept by the replay
///   journal, the DLQ and durable objects, which reads back to the
///   identical event ([`Event::from_durable`]).
///
/// DeltaForge-specific extensions are additive and ignored by standard
/// Debezium consumers.
///
/// # Wire Format
///
/// The native rendering produces Debezium's payload structure:
/// ```json
/// {
///   "before": null,
///   "after": {"id": 1, "name": "Alice"},
///   "source": {
///     "version": "deltaforge-0.1.0",
///     "connector": "mysql",
///     "name": "prod-db",
///     "ts_ms": 1700000000000,
///     "db": "inventory",
///     "table": "customers",
///     "gtid": "abc:123",
///     "type_mapping": "v2"
///   },
///   "op": "c",
///   "ts_ms": 1700000000000
/// }
/// ```
///
/// For full Debezium envelope format `{"payload": {...}}`, use the
/// envelope module at serialization time.
#[derive(Debug, Clone)]
pub struct Event {
    // ========================================================================
    // Debezium-standard fields (ordered to match Debezium output)
    // ========================================================================
    /// Row image before the change (Update/Delete)
    pub before: Option<CanonicalRow>,

    /// Row image after the change (Create/Update)
    pub after: Option<CanonicalRow>,

    /// Source metadata (Debezium-compatible structure)
    pub source: SourceInfo,

    /// Operation type: "c", "u", "d", "r", "t"
    pub op: Op,

    /// Event timestamp in milliseconds since epoch
    pub ts_ms: i64,

    /// Transaction metadata
    pub transaction: Option<Transaction>,

    /// The type-mapping version this event's values render with, stamped by
    /// its source before batching, the replay journal or the DLQ. Every
    /// consumer renders the event's own version, never a pipeline setting.
    pub type_mapping: TypeMapping,

    // ========================================================================
    // DeltaForge extensions (Debezium consumers ignore unknown fields)
    // ========================================================================
    /// Stable, deterministic event identity (`dfid:v1:…`) for deduplication and
    /// tracing. The single authoritative identity location: every event that
    /// leaves a source or processor carries one. `Option` only so the JS bridge
    /// can build a transient event before assigning the resolved id - such an
    /// event must never escape without it.
    pub event_id: Option<EventId>,

    /// Tenant ID for multi-tenant deployments
    pub tenant_id: Option<String>,

    /// Schema registry version/fingerprint
    pub schema_version: Option<String>,

    /// Schema sequence number for replay correlation
    pub schema_sequence: Option<u64>,

    /// DDL payload for schema change events
    pub ddl: Option<Value>,

    /// Distributed tracing correlation ID
    pub trace_id: Option<String>,

    /// Processing tags (e.g., ["pii:redacted", "transformed"])
    pub tags: Option<Vec<String>>,

    /// Processor ID that synthesized this event (`Some`), or `None` if it
    /// came directly from a database source.
    ///
    /// Set automatically by `SyntheticMarkingProcessor` - processors that
    /// create new events (metrics, js fan-out) do not need to set this
    /// themselves; the framework detects new event IDs and fills it in.
    ///
    /// The value is the `id()` of the processor that first produced the event.
    pub synthetic: Option<String>,

    /// Routing overrides for sinks (topic, key, headers).
    /// Visible to processors but excluded from wire output by envelopes.
    pub routing: Option<EventRouting>,

    /// Transaction boundary marker (true = last event in transaction)
    /// Useful for batching decisions in the coordinator.
    pub tx_end: bool,

    // ========================================================================
    // Internal fields (never serialized to wire)
    // ========================================================================
    /// This event's durable boundary: its resume checkpoint and, atomically, the
    /// durable watermark for the SAME source state. One composite field (not two
    /// independent ones) so a caller cannot set a checkpoint without its matching
    /// watermark or vice versa - the pairing is type-enforced. Read via
    /// [`Event::checkpoint`]/[`Event::durable_watermark`], set via
    /// [`Event::set_boundary`]/[`Event::with_boundary`]/[`Event::with_checkpoint`].
    /// `None` for events with no durable boundary; the durable sink fails closed
    /// when a boundary is required and absent. Internal - never serialized.
    pub boundary: Option<SourceBoundary>,

    /// Decoded memory of the event (`Event::memory_size`), counted by the
    /// byte caps. 0 until the source queue stamps it.
    pub size_bytes: usize,

    /// Wall-clock time (ms since epoch) when this event was first parsed by
    /// the pipeline. Used for pipeline-internal latency tracking; always
    /// millisecond-precise regardless of source timestamp granularity.
    pub received_at_ms: i64,
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl Event {
    /// Stamp this event's durable boundary: its resume checkpoint and the durable
    /// watermark for the SAME source state, carried together as one
    /// [`SourceBoundary`] so the two can never drift.
    pub fn set_boundary(&mut self, boundary: SourceBoundary) {
        self.boundary = Some(boundary);
    }

    /// Builder form of [`Event::set_boundary`].
    pub fn with_boundary(mut self, boundary: SourceBoundary) -> Self {
        self.set_boundary(boundary);
        self
    }

    /// The resume checkpoint for this event's boundary, if any.
    pub fn checkpoint(&self) -> Option<&CheckpointMeta> {
        self.boundary.as_ref().map(|b| &b.checkpoint)
    }

    /// The durable watermark for this event's boundary, if any. Present only when
    /// the boundary carries one (a checkpoint-only boundary has none).
    pub fn durable_watermark(&self) -> Option<&Arc<[u8]>> {
        self.boundary
            .as_ref()
            .and_then(|b| b.durable_watermark.as_ref())
    }

    /// Create a new row-change event. The stable `event_id` is required -
    /// sources must derive it before emission.
    #[allow(clippy::too_many_arguments)]
    pub fn new_row(
        event_id: EventId,
        source: SourceInfo,
        op: Op,
        before: Option<CanonicalRow>,
        after: Option<CanonicalRow>,
        type_mapping: TypeMapping,
        ts_ms: i64,
        size_bytes: usize,
    ) -> Self {
        Self {
            before,
            after,
            source,
            op,
            ts_ms,
            transaction: None,
            type_mapping,
            event_id: Some(event_id),
            tenant_id: None,
            schema_version: None,
            schema_sequence: None,
            ddl: None,
            trace_id: None,
            tags: None,
            synthetic: None,
            routing: None,
            tx_end: true,
            boundary: None,
            size_bytes,

            received_at_ms: now_ms(),
        }
    }

    /// Create a new DDL/schema change event. `event_id` is required.
    pub fn new_ddl(
        event_id: EventId,
        source: SourceInfo,
        ddl: Value,
        type_mapping: TypeMapping,
        ts_ms: i64,
        size_bytes: usize,
    ) -> Self {
        Self {
            before: None,
            after: None,
            source,
            op: Op::Read, // DDL events use "r" in Debezium
            ts_ms,
            transaction: None,
            type_mapping,
            event_id: Some(event_id),
            tenant_id: None,
            schema_version: None,
            schema_sequence: None,
            ddl: Some(ddl),
            trace_id: None,
            tags: None,
            synthetic: None,
            routing: None,
            tx_end: true,
            boundary: None,
            size_bytes,

            received_at_ms: now_ms(),
        }
    }

    /// Set transaction metadata.
    pub fn with_transaction(
        mut self,
        transaction: Transaction,
        tx_end: bool,
    ) -> Self {
        self.transaction = Some(transaction);
        self.tx_end = tx_end;
        self
    }

    /// Set tenant ID.
    pub fn with_tenant(mut self, tenant_id: impl Into<String>) -> Self {
        self.tenant_id = Some(tenant_id.into());
        self
    }

    /// Set a checkpoint-only boundary (no durable watermark). Convenience for
    /// sources that resume from a checkpoint but do not (yet) carry a durable
    /// watermark; equivalent to `set_boundary(SourceBoundary::checkpoint_only(..))`.
    pub fn set_checkpoint(&mut self, checkpoint: CheckpointMeta) {
        self.boundary = Some(SourceBoundary::checkpoint_only(checkpoint));
    }

    /// Builder form of [`Event::set_checkpoint`].
    pub fn with_checkpoint(mut self, checkpoint: CheckpointMeta) -> Self {
        self.set_checkpoint(checkpoint);
        self
    }

    /// Generate idempotency key for deduplication.
    pub fn idempotency_key(&self) -> String {
        let mut key = String::with_capacity(160);
        key.push_str(self.tenant_id.as_deref().unwrap_or("_"));
        key.push('|');
        relation::write_source_canonical(&mut key, &self.source);
        key.push('|');
        if let Some(t) = &self.transaction {
            key.push_str(&t.id);
        }
        key.push('|');
        match &self.event_id {
            // The stable EventId's textual form is already globally unique.
            Some(id) => id.write_text(&mut key),
            None => key.push('_'),
        }
        key
    }

    /// Returns the fully-qualified table name.
    #[inline]
    pub fn full_table_name(&self) -> String {
        self.source.full_table_name()
    }

    /// Mark this event as synthesized by the given processor.
    ///
    /// Intended for processors that conjure events from nothing - metrics
    /// windows, alert fan-outs, etc. Call on new events before returning
    /// them from `process()`.
    #[must_use]
    pub fn mark_synthetic(mut self, processor_id: impl Into<String>) -> Self {
        self.synthetic = Some(processor_id.into());
        self
    }

    /// Returns true if this event was created by a processor rather than a source.
    #[inline]
    pub fn is_synthetic(&self) -> bool {
        self.synthetic.is_some()
    }
}

// ============================================================================
// Checkpoint (Internal)
// ============================================================================

/// Opaque checkpoint data for source resumption.
///
/// This is internal bookkeeping data, not part of the wire format.
/// Each source defines its own checkpoint structure serialized as bytes.
#[derive(Debug, Clone)]
pub enum CheckpointMeta {
    Opaque(Arc<[u8]>),
}

impl CheckpointMeta {
    pub fn from_vec(data: Vec<u8>) -> Self {
        Self::Opaque(data.into())
    }

    pub fn from_slice(data: &[u8]) -> Self {
        Self::Opaque(Arc::from(data))
    }

    pub fn as_bytes(&self) -> &[u8] {
        match self {
            Self::Opaque(data) => data,
        }
    }
}

impl Serialize for CheckpointMeta {
    fn serialize<S: Serializer>(
        &self,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match self {
            CheckpointMeta::Opaque(data) => serializer.serialize_bytes(data),
        }
    }
}

impl<'de> Deserialize<'de> for CheckpointMeta {
    fn deserialize<D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Self, D::Error> {
        let bytes: Vec<u8> = Deserialize::deserialize(deserializer)?;
        Ok(CheckpointMeta::Opaque(bytes.into()))
    }
}

// ============================================================================
// Supporting Types
// ============================================================================

#[derive(Debug, Clone)]
pub struct ShardCtx {
    pub shard_id: String,
    pub tenant_id: String,
}

#[derive(Debug, Clone, Copy)]
pub enum ConnectionMode {
    Shared,
    Dedicated,
}

pub type SourceResult<T> = Result<T, SourceError>;
pub type SinkResult<T> = std::result::Result<T, SinkError>;

/// Result of a batch send. Contains per-event failures that should be
/// routed to the DLQ alongside the successful delivery.
#[derive(Debug, Default)]
pub struct BatchResult {
    /// Events that failed preparation (serialization/routing).
    /// Each entry is `(index_in_original_batch, error)`.
    pub dlq_failures: Vec<(usize, SinkError)>,
}

impl BatchResult {
    /// Create an empty result (no DLQ failures).
    pub fn ok() -> Self {
        Self {
            dlq_failures: Vec::new(),
        }
    }
}

// ============================================================================
// Source stream item
// ============================================================================

/// An item on the source→coordinator stream. `TxCommit` is an **internal**
/// transaction-boundary marker - never a public wire event and never delivered
/// to sinks. It lets the coordinator form transaction-aligned batches and
/// checkpoint only at commit boundaries (even for empty or fully-filtered
/// transactions).
// `Event` is the hot-path variant - one per row. It is boxed: an `Event` is
// several hundred bytes and an item is moved at every stage on its way to the
// coordinator (outbox, channel slot, receive buffer), so a move costs a pointer
// rather than a copy of the whole event; the one allocation per event is
// cheaper than those copies.
#[derive(Debug, Clone)]
pub enum SourceItem {
    /// A change event; build one with [`SourceItem::event`].
    Event(Box<Event>),
    /// The start of a source transaction. `tx_id` matches the `transaction.id`
    /// stamped on that transaction's events and the `tx_id` of its closing
    /// [`SourceItem::TxCommit`]. Emitted exactly once per real transaction, so
    /// the coordinator can tell a valid **empty** transaction (a begin followed
    /// immediately by a commit) from a commit for an unknown transaction.
    TxBegin { tx_id: String },
    /// A committed-transaction boundary. `boundary` carries the COMMIT/XID
    /// **record's** checkpoint (not the last data event's) and, atomically, the
    /// durable watermark for that same boundary - both generated together by the
    /// source and passed through unchanged. `tx_id` matches the `transaction.id`
    /// carried by that transaction's events. Only an actual commit emits this -
    /// never a rollback, and never a transactional logical message (those are
    /// transaction *contents*).
    TxCommit {
        tx_id: String,
        boundary: SourceBoundary,
    },
    /// The source abandoned the open transaction `tx_id` before its commit:
    /// its stream was cut off and the transaction will be sent again in full,
    /// from its `TxBegin`. In transaction-aligned mode the coordinator discards
    /// the events it buffered for it, so they are delivered once, with the
    /// replay; nothing it carried advances a checkpoint. Without transaction
    /// alignment, events already flushed for it are delivered again with the
    /// replay (at-least-once duplicates).
    TxAbort { tx_id: String },
    /// A boundary carrying no data event: snapshot table-complete and
    /// snapshot-complete markers (and any future progress marker that must
    /// advance the durable watermark without a row). The coordinator applies it
    /// to the pending batch, or - if prior data already flushed - delivers an
    /// empty batch carrying it, so the boundary (e.g. the `completed = true`
    /// snapshot watermark) is durably acknowledged before it takes effect.
    Boundary { boundary: SourceBoundary },
    /// A checkpoint barrier (see [`Barrier`]): delivered after everything
    /// before it, to every sink, never merged into a batch.
    Barrier { barrier: Barrier },
}

/// A checkpoint barrier (`docs/design/snapshot-durable-queue.md`, section
/// 5): every event published before it is durably delivered, its checkpoint
/// is durably recorded per sink, and each sink acknowledges it.
#[derive(Debug, Clone)]
pub struct Barrier {
    pub kind: BarrierKind,
    /// The barrier's checkpoint and durable watermark. For a generation
    /// start, the watermark is the start position whose `replaced_digest`
    /// each sink fills from the state it replaces.
    pub boundary: SourceBoundary,
}

/// What a barrier does.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BarrierKind {
    /// A snapshot generation's start: each sink moves its own state into the
    /// generation, after a local check of that state (section 5.4).
    GenerationStart(GenerationStart),
    /// A snapshot generation's terminal barrier (section 5.3).
    Terminal,
}

/// The generation a start barrier moves the sinks into.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GenerationStart {
    pub snapshot_chain: String,
    pub generation: u64,
    /// The legacy generations the chain accepts states of.
    pub legacy_through: Option<u64>,
}

/// What a sink does with its own state at a generation start (section 5.4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartDecision {
    /// Compare-and-swap the state read to the generation start.
    Move,
    /// Already in this generation: acknowledge.
    Already,
    /// Not a state this generation may start from.
    Refuse,
}

/// The commit policy and sink cohort of a pipeline, handed to its source so a
/// snapshot generation can freeze it (`docs/design/snapshot-durable-queue.md`,
/// section 6.2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotCohort {
    pub policy: CohortPolicy,
    /// Every sink of the pipeline, in any order.
    pub sinks: Vec<CohortSink>,
}

/// The commit policy of a [`SnapshotCohort`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CohortPolicy {
    All,
    Required,
    Quorum(u32),
}

/// One sink of a [`SnapshotCohort`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CohortSink {
    pub id: String,
    pub required: bool,
}

/// A source's decision on one sink's stored checkpoint at a generation start.
#[derive(Debug, Clone)]
pub enum CheckpointStart {
    /// Replace it with this start checkpoint.
    Move(CheckpointMeta),
    /// Already in the generation.
    Already,
    /// Refused (another chain or lineage, a later generation, unknown).
    Refuse,
}

/// A legal checkpoint boundary emitted by a source: the resume `checkpoint`
/// (the source's own persisted/deserialized format) plus, atomically, the
/// `durable_watermark` for the *same* boundary state. The two are always
/// produced together so a sink can never pair a checkpoint with a watermark
/// from a different snapshot state. The watermark is opaque here (a serialized,
/// source-aware watermark); the durable S3 sink's injected comparator interprets
/// it, and legacy sinks ignore it.
#[derive(Debug, Clone)]
pub struct SourceBoundary {
    pub checkpoint: CheckpointMeta,
    pub durable_watermark: Option<Arc<[u8]>>,
}

impl SourceBoundary {
    /// A boundary carrying only a resume checkpoint (no durable watermark).
    pub fn checkpoint_only(checkpoint: CheckpointMeta) -> Self {
        Self {
            checkpoint,
            durable_watermark: None,
        }
    }
}

impl SourceItem {
    /// Convenience: wrap an event as a stream item.
    pub fn event(ev: Event) -> Self {
        SourceItem::Event(Box::new(ev))
    }
}

// ============================================================================
// Source Handle
// ============================================================================

/// Set once by a source when its startup checks have passed and its change
/// stream is open on the verified server: the source half of a pipeline's
/// verified-running barrier. Never cleared; a source that never sets it never
/// reaches the barrier.
#[derive(Clone, Default)]
pub struct SourceReady(Arc<(AtomicBool, Notify)>);

impl SourceReady {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn mark(&self) {
        self.0.0.store(true, Ordering::SeqCst);
        self.0.1.notify_waiters();
    }

    pub fn is_ready(&self) -> bool {
        self.0.0.load(Ordering::SeqCst)
    }

    /// Wait until marked (returns at once if it already is).
    pub async fn wait(&self) {
        loop {
            let notified = self.0.1.notified();
            if self.is_ready() {
                return;
            }
            notified.await;
        }
    }
}

/// Control handle for a running source.
pub struct SourceHandle {
    pub cancel: CancellationToken,
    pub paused: Arc<AtomicBool>,
    pub pause_notify: Arc<Notify>,
    pub join: JoinHandle<SourceResult<()>>,
    /// Marked when the source's startup checks passed and its stream is open.
    pub ready: SourceReady,
    /// Published once this run's capture boundary is fixed and protected
    /// against start-up retries; the pipeline is `running` only after it.
    pub boundary: CaptureBoundary,
}

impl SourceHandle {
    /// Pause the source temporarily.
    pub fn pause(&self) {
        self.paused.store(true, Ordering::SeqCst);
    }

    /// Resume a paused source.
    pub fn resume(&self) {
        self.paused.store(false, Ordering::SeqCst);
        self.pause_notify.notify_waiters();
    }

    /// Stop the source completely.
    pub fn stop(&self) {
        self.cancel.cancel();
        self.pause_notify.notify_waiters();
    }

    /// Wait for the source task to complete.
    pub async fn join(self) -> Result<()> {
        match self.join.await {
            Ok(r) => Ok(r?),
            Err(e) => Err(anyhow!("source task panicked: {e}")),
        }
    }

    pub fn is_paused(&self) -> bool {
        self.paused.load(Ordering::SeqCst)
    }
}

// ============================================================================
// Checkpoint ordering (source-aware)
// ============================================================================

/// Structured ordering of two source checkpoints. Unlike `std::cmp::Ordering`
/// this has an `Incomparable` case for checkpoints from different lineages or
/// generations (e.g. a MySQL failover to a new server, or a snapshot-generation
/// change) that must not be ordered against each other.
///
/// Ordering MUST use structured source semantics (PostgreSQL LSN + transaction
/// boundary, MySQL GTID/binlog coordinates, snapshot generation, etc.), never a
/// lexical comparison of serialized bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckpointOrder {
    /// `proposed` precedes `reference`.
    Before,
    /// `proposed` is the same position as `reference`.
    Equal,
    /// `proposed` follows `reference`.
    After,
    /// The two checkpoints belong to different lineages/generations and cannot
    /// be ordered; callers must fail closed.
    Incomparable,
}

/// The canonical identity of a durable watermark: the logical position, not
/// its encoding. Two encodings of the same position share it; different
/// positions never do (under SHA-256 of the canonical bytes). The durable S3
/// sink derives bounded object keys from it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WatermarkIdentity {
    /// The position type (`mysql_gtid`, `mysql_binlog`, `pg_lsn`, ...):
    /// domain-separates the digest across position types.
    pub kind: &'static str,
    /// Canonical bytes of the logical position, lineage included.
    pub canonical: Vec<u8>,
    /// A human-readable description of the position, for logs (never part
    /// of a key).
    pub summary: String,
}

/// Compares source checkpoints with [`CheckpointOrder`] semantics. Used by the
/// durable S3 sink to enforce that a published watermark only ever advances,
/// even when a valid new-epoch writer receives replayed older batches after a
/// crash between the durable HEAD CAS and the coordinator checkpoint.
pub trait CheckpointComparator: Send + Sync {
    /// Order `proposed` relative to `reference` using structured source
    /// semantics. Returns [`CheckpointOrder::Incomparable`] when the two cannot
    /// be meaningfully ordered.
    fn order(&self, proposed: &[u8], reference: &[u8]) -> CheckpointOrder;

    /// The generation start barrier's local check on a durable watermark
    /// (`prev`, `None` when empty) against the barrier's start watermark
    /// `start`: the decision and, on `Move`, the start watermark to record,
    /// binding the digest of `prev`. Default: refuse.
    fn generation_start(
        &self,
        _prev: Option<&[u8]>,
        _start: &[u8],
    ) -> (StartDecision, Option<Vec<u8>>) {
        (StartDecision::Refuse, None)
    }

    /// Whether `next` may follow `prev` in a durable chain without being
    /// ordered after it: a generation start whose own content (generation,
    /// legacy bound, digest of `prev`) proves the move was allowed. Default:
    /// never.
    fn start_follows(&self, _prev: Option<&[u8]>, _next: &[u8]) -> bool {
        false
    }

    /// The canonical identity of watermark `raw`, or `None` when it cannot
    /// be established (the sink then refuses to publish). Default: none.
    fn identity(&self, _raw: &[u8]) -> Option<WatermarkIdentity> {
        None
    }
}

// ============================================================================
// Traits
// ============================================================================

#[async_trait]
pub trait Source: Send + Sync {
    /// Start the source; its items go to `tx` (see [`source_queue`]).
    async fn run_queue(
        &self,
        tx: SourceTx,
        checkpoint_store: Arc<dyn CheckpointStore>,
    ) -> SourceHandle;

    /// [`Source::run_queue`] with anything that converts into the queue (a
    /// plain `mpsc` channel has no byte bound).
    async fn run<T>(
        &self,
        tx: T,
        checkpoint_store: Arc<dyn CheckpointStore>,
    ) -> SourceHandle
    where
        T: Into<SourceTx> + Send + 'async_trait,
        Self: Sized,
    {
        self.run_queue(tx.into(), checkpoint_store).await
    }

    /// Compare two checkpoint byte slices using structured source semantics.
    ///
    /// Used by the per-sink checkpoint system to find the minimum (earliest)
    /// checkpoint across all sinks so the source replays from the position
    /// the slowest sink needs.
    ///
    /// Each source MUST implement this correctly for its checkpoint format and
    /// MUST fail closed: return [`CheckpointOrder::Incomparable`] for malformed,
    /// unsupported, or structurally incompatible checkpoints (e.g. two positions
    /// from different lineages/generations). Returning any orderable value for
    /// inputs that cannot be meaningfully ordered risks selecting a resume
    /// position ahead of a sink and silently dropping that sink's events, so the
    /// consumer treats `Incomparable` as a hard startup/recovery error rather
    /// than choosing a checkpoint.
    fn compare_checkpoints(&self, a: &[u8], b: &[u8]) -> CheckpointOrder;

    /// Whether a stored checkpoint is a snapshot position (an incomplete
    /// snapshot, or a sink's start of a generation) rather than a stream
    /// position. Default: none is.
    fn checkpoint_is_snapshot(&self, _raw: &[u8]) -> bool {
        false
    }

    /// The sinks the resume fold leaves out while they hold a snapshot
    /// position: those the source classified behind a snapshot generation
    /// its control record durably shows completed
    /// (`docs/design/snapshot-durable-queue.md`, section 6.3). Default:
    /// none.
    fn resume_exclusions(&self) -> Vec<String> {
        Vec::new()
    }

    /// The pipeline's commit policy and sink cohort, set by the runner before
    /// [`Source::run`]. Default: ignored (a source without snapshot
    /// generations).
    fn set_snapshot_cohort(&self, _cohort: SnapshotCohort) {}

    /// Whether a sink of the pipeline needs complete rows
    /// ([`Sink::requires_complete_rows`]), set by the runner before
    /// [`Source::run`]: the strictest sink decides. Default: ignored (a
    /// source that always sends complete rows).
    fn set_complete_rows_required(&self, _required: bool) {}

    /// The generation start barrier's local check on one sink's stored
    /// checkpoint (`prev`, `None` when empty). Default: refuse, so a source
    /// that does not implement snapshot generations never moves a checkpoint.
    fn checkpoint_generation_start(
        &self,
        _prev: Option<&[u8]>,
        _start: &GenerationStart,
    ) -> CheckpointStart {
        CheckpointStart::Refuse
    }

    /// Called at startup when a durable sink is active, BEFORE any source
    /// emission. The source inspects its own snapshot progress and returns an
    /// error if it cannot be adopted by durable mode without ambiguity (e.g. an
    /// interrupted legacy snapshot: some tables done, some pending, not
    /// finished). Default: `Ok` (non-durable sources, or nothing to reconcile).
    async fn check_durable_snapshot_startup(
        &self,
        _checkpoint_store: &dyn CheckpointStore,
    ) -> Result<(), SourceError> {
        Ok(())
    }
}

#[async_trait]
pub trait Processor: Send + Sync {
    fn id(&self) -> &str;
    async fn process(
        &self,
        events: Vec<Event>,
        ctx: &BatchContext,
    ) -> Result<Vec<Event>>;

    /// Stable identity digest for this processor - the `processor_digest`
    /// component of a synthetic [`EventId`]. Sensitive to anything that changes
    /// the processor's output (source bytes and/or canonical config). Computed
    /// once at construction and returned by reference; never recomputed per
    /// event.
    fn identity_digest(&self) -> &str;
}

/// Authoritative per-batch delivery context, constructed by the coordinator /
/// runner from **pre-processing** source state. It carries the batch's commit
/// checkpoint and durable watermark so a sink never has to infer them from the
/// surviving (post-processor) events - which is unreliable, because a processor
/// can drop the event that carried the checkpoint and a fully-filtered
/// transaction can leave an empty batch whose checkpoint must still advance.
#[derive(Debug, Clone)]
pub struct SinkBatchContext {
    /// The batch's commit checkpoint (the source position it covers), captured
    /// before any processor ran.
    pub checkpoint: CheckpointMeta,
    /// Serialized, source-aware durable watermark (carrying source lineage) for
    /// HEAD ordering. Opaque here; the sink's injected [`CheckpointComparator`]
    /// interprets it. `None` when durable ordering is not in use.
    pub durable_watermark: Option<Vec<u8>>,
    /// Optional stable batch identity for diagnostics/logging.
    pub batch_id: Option<String>,
    /// Set on each piece of a source transaction delivered in pieces
    /// (`oversized_tx: split`); `None` for every other batch.
    pub piece: Option<Piece>,
    /// The table job whose mark the batch's position carries (positions
    /// emitted while a job runs, and its done mark); `None` otherwise.
    pub job: Option<BatchJob>,
}

/// A table job as a batch sees it: from the mark on the batch's position
/// and the job's record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchJob {
    pub id: u64,
    /// The position is the job's done mark: every chunk was emitted, or the
    /// copy stopped on a cancel (`cancelled`).
    pub done: bool,
    /// On the done mark: the copy stopped early on a cancel.
    pub cancelled: bool,
    /// The job's tables, `schema.table` (`database.table`), as asked.
    pub tables: std::sync::Arc<[String]>,
    /// The sinks that resync their target tables with this job.
    pub resync: std::sync::Arc<[String]>,
}

/// One piece of a source transaction delivered in pieces. Only the last
/// piece carries the transaction's commit boundary (its `checkpoint` and
/// `durable_watermark`); the others carry no boundary of their own.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Piece {
    /// The source transaction id (as in `transaction.id`).
    pub tx_id: String,
    /// 0 for the first piece.
    pub index: u32,
    /// The piece that holds the transaction's last row and its commit.
    pub last: bool,
}

/// What an authoritative read of one uncertain acknowledgement boundary
/// proved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BoundaryOutcome {
    /// The write applied: the batch is durable downstream.
    Committed,
    /// The write did not apply (the batch is redelivered from the checkpoint).
    Absent,
    /// Not decided; the uncertainty stays open.
    Unknown,
}

#[async_trait]
pub trait Sink: Send + Sync {
    fn id(&self) -> &str;

    /// Whether every delivered row must carry every column's value: an
    /// output that cannot represent a value the source did not send (an
    /// unchanged PostgreSQL TOAST value). A pipeline with such a sink needs
    /// complete rows from its source (REPLICA IDENTITY FULL on PostgreSQL
    /// tables whose columns can be TOASTed).
    /// Whether this sink's position is a progress record it writes in the
    /// target with every batch (exactly-once Kafka, the database sinks): a
    /// later batch moves it past any batch before, so a failed batch cannot
    /// be left behind by holding the stored checkpoint. Such a sink gets no
    /// further batch or barrier after a failure until the pipeline restarts.
    fn writes_progress(&self) -> bool {
        false
    }

    fn requires_complete_rows(&self) -> bool {
        false
    }

    fn required(&self) -> bool {
        true
    }

    async fn send(&self, event: &Event) -> SinkResult<()>;

    /// Send a batch of events. Returns `BatchResult` which may contain
    /// per-event DLQ failures (serialization/routing errors) alongside
    /// successful delivery of the remaining events.
    ///
    /// The `SinkError` return is for sink-level failures (connection, auth, etc.)
    /// that affect the entire batch. Per-event failures go in `BatchResult.dlq_failures`.
    async fn send_batch(&self, events: &[Event]) -> SinkResult<BatchResult> {
        for event in events {
            self.send(event).await?;
        }
        Ok(BatchResult::ok())
    }

    /// Send a batch with its authoritative [`SinkBatchContext`]. The default
    /// delegates to [`Sink::send_batch`], so existing sinks are unaffected; the
    /// durable S3 sink overrides this to derive its watermark from the context
    /// (never from the events) and requires it to be present.
    async fn send_batch_with_context(
        &self,
        events: &[Event],
        _ctx: &SinkBatchContext,
    ) -> SinkResult<BatchResult> {
        self.send_batch(events).await
    }

    /// Settle one write this sink reported uncertain (a `sink_ack_uncertain`
    /// incident with `evidence`) by an authoritative read of exactly that
    /// boundary. The default proves nothing: the incident stays open. A read
    /// that cannot decide is `Unknown`, never an error.
    /// A checkpoint barrier (see [`Barrier`]): called after every earlier
    /// batch was acknowledged by this sink. `Ok` means everything sent before
    /// it is durably delivered, and the barrier's watermark is recorded where
    /// this sink keeps one. Default: refused, never silently acknowledged.
    async fn barrier(
        &self,
        kind: &BarrierKind,
        _ctx: &SinkBatchContext,
    ) -> SinkResult<()> {
        Err(SinkError::Fatal {
            details: format!(
                "sink {} does not implement the checkpoint barrier ({:?})",
                self.id(),
                kind
            )
            .into(),
        })
    }

    async fn settle_uncertain(
        &self,
        _evidence: &incident::Evidence,
    ) -> BoundaryOutcome {
        BoundaryOutcome::Unknown
    }
}

#[async_trait]
pub trait SchemaRegistry: Send + Sync {
    async fn register(
        &self,
        tenant: &str,
        db: &str,
        table: &str,
        hash: &str,
        schema_json: &Value,
    ) -> Result<i32>;

    async fn latest(
        &self,
        tenant: &str,
        db: &str,
        table: &str,
    ) -> Result<Option<(i32, String)>>;
}

// ============================================================================
// Pipeline Types
// ============================================================================

pub type ArcDynSource = Arc<dyn Source>;
pub type ArcDynProcessor = Arc<dyn Processor>;
pub type ArcDynSink = Arc<dyn Sink>;

pub struct Pipeline {
    pub id: String,
    pub sources: Vec<ArcDynSource>,
    pub processors: Vec<ArcDynProcessor>,
    pub sinks: Vec<ArcDynSink>,
}

/// Handle for controlling a running pipeline.
pub struct PipelineHandle {
    id: String,
    cancel: CancellationToken,
    source_handles: Vec<SourceHandle>,
    join: JoinHandle<Result<()>>,
}

impl PipelineHandle {
    pub fn new(
        id: String,
        cancel: CancellationToken,
        source_handles: Vec<SourceHandle>,
        join: JoinHandle<Result<()>>,
    ) -> Self {
        Self {
            id,
            cancel,
            source_handles,
            join,
        }
    }

    pub fn pause(&self) {
        warn!(pipeline_id = %self.id, "pausing pipeline");
        self.source_handles.iter().for_each(|h| h.pause());
    }

    pub fn resume(&self) {
        warn!(pipeline_id = %self.id, "resuming pipeline");
        self.source_handles.iter().for_each(|h| h.resume());
    }

    pub fn stop(&self) {
        warn!(pipeline_id = %self.id, "stopping pipeline");
        self.cancel.cancel();
        self.source_handles.iter().for_each(|h| h.stop());
    }

    pub async fn join(self) -> Result<()> {
        match self.join.await {
            Ok(r) => r,
            Err(e) => Err(anyhow!("pipeline {} task panicked: {}", self.id, e)),
        }
    }

    pub async fn join_all_components(self) -> Result<()> {
        let PipelineHandle {
            id,
            cancel: _,
            source_handles,
            join,
        } = self;

        let mut first_err: Option<anyhow::Error> = None;

        if let Err(e) = match join.await {
            Ok(r) => r,
            Err(e) => Err(anyhow!("pipeline {} task panicked: {}", id, e)),
        } {
            first_err = Some(e);
        }

        for h in source_handles {
            if let Err(e) = h.join().await {
                if first_err.is_none() {
                    first_err = Some(e);
                }
            }
        }

        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// The default Kafka key is `tenant|relation|transaction|event id`
    /// (each absent part as before), written without building the
    /// relation identity.
    #[test]
    fn the_idempotency_key_is_tenant_relation_transaction_and_event_id() {
        let mut source = test_source();
        source.name = "a/b%".into();
        source.table = "t/1".into();
        let id = EventId::mysql_row_server(1, "f", 9, 0);
        for (tenant, tx, event_id) in [
            (None, None, None),
            (Some("acme"), Some("gtid:5"), Some(id)),
            (Some(""), Some(""), Some(id)),
        ] {
            let mut e = Event::new_row(
                id,
                source.clone(),
                Op::Create,
                None,
                None,
                TypeMapping::V2,
                0,
                0,
            );
            e.event_id = event_id;
            e.tenant_id = tenant.map(String::from);
            e.transaction = tx.map(|t| Transaction {
                id: t.into(),
                total_order: None,
                data_collection_order: None,
                split: false,
            });
            assert_eq!(
                e.idempotency_key(),
                format!(
                    "{}|{}|{}|{}",
                    tenant.unwrap_or("_"),
                    SourceRelationIdentity::of(&source).canonical(),
                    tx.unwrap_or(""),
                    event_id.map_or("_".to_string(), |i| i.to_string())
                )
            );
        }
    }

    fn test_source() -> SourceInfo {
        SourceInfo {
            version: "deltaforge-0.1.0".to_string(),
            connector: "mysql".to_string(),
            name: "prod-db".to_string(),
            ts_ms: 1700000000000,
            db: "inventory".to_string(),
            schema: None,
            table: "customers".to_string(),
            snapshot: None,
            position: SourcePosition::mysql(
                1,
                Some("abc:123".to_string()),
                Some("mysql-bin.000001".to_string()),
                Some(12345),
                Some(0),
            ),
        }
    }

    #[test]
    fn op_serializes_to_debezium_codes() {
        assert_eq!(serde_json::to_string(&Op::Create).unwrap(), r#""c""#);
        assert_eq!(serde_json::to_string(&Op::Update).unwrap(), r#""u""#);
        assert_eq!(serde_json::to_string(&Op::Delete).unwrap(), r#""d""#);
        assert_eq!(serde_json::to_string(&Op::Read).unwrap(), r#""r""#);
        assert_eq!(serde_json::to_string(&Op::Truncate).unwrap(), r#""t""#);
    }

    #[test]
    fn op_parses_from_debezium_codes() {
        assert_eq!("c".parse::<Op>().unwrap(), Op::Create);
        assert_eq!("u".parse::<Op>().unwrap(), Op::Update);
        assert_eq!("d".parse::<Op>().unwrap(), Op::Delete);
        assert_eq!("r".parse::<Op>().unwrap(), Op::Read);
        assert_eq!("t".parse::<Op>().unwrap(), Op::Truncate);
        assert!("x".parse::<Op>().is_err());
    }

    #[test]
    fn sink_error_dlq_eligibility() {
        // Only per-event serialization/routing errors are DLQ-eligible.
        assert!(
            SinkError::Serialization {
                details: "bad".into()
            }
            .is_dlq_eligible()
        );
        assert!(
            SinkError::Routing {
                details: "no route".into()
            }
            .is_dlq_eligible()
        );
        // Batch-fatal / transport errors are NOT (must fail the batch).
        assert!(
            !SinkError::Fatal {
                details: "fenced".into()
            }
            .is_dlq_eligible()
        );
        assert!(
            !SinkError::Connect {
                details: "refused".into()
            }
            .is_dlq_eligible()
        );
    }

    #[test]
    fn event_renders_to_debezium_structure() {
        let event = Event::new_row(
            crate::EventId::mysql_row_server(1, "t", 1, 0),
            test_source(),
            Op::Create,
            None,
            Some(canonical::fixture::row(json!({"id": 1, "name": "Alice"}))),
            TypeMapping::V2,
            1700000000000,
            128,
        );

        let json = event.native_value(NativeOpts::default()).unwrap();

        // Verify Debezium-standard fields
        assert_eq!(json["op"], "c");
        assert_eq!(json["ts_ms"], 1700000000000i64);
        assert!(json["before"].is_null());
        assert_eq!(json["after"]["name"], "Alice");

        // Verify source block structure
        assert_eq!(json["source"]["connector"], "mysql");
        assert_eq!(json["source"]["db"], "inventory");
        assert_eq!(json["source"]["table"], "customers");
        assert_eq!(json["source"]["type_mapping"], "v2");

        // Verify position fields are flattened into source
        assert_eq!(json["source"]["gtid"], "abc:123");
        assert_eq!(json["source"]["file"], "mysql-bin.000001");
        assert_eq!(json["source"]["pos"], 12345);
    }

    #[test]
    fn event_durable_roundtrip() {
        let original = Event::new_row(
            crate::EventId::mysql_row_server(1, "t", 1, 0),
            test_source(),
            Op::Update,
            Some(canonical::fixture::row(json!({"id": 1, "name": "Alice"}))),
            Some(canonical::fixture::row(
                json!({"id": 1, "name": "Alice Smith"}),
            )),
            TypeMapping::V1,
            1700000000000,
            256,
        )
        .with_tenant("acme");

        let text = serde_json::to_string(&DurableEvent(&original)).unwrap();
        let parsed =
            Event::from_durable(serde_json::from_str(&text).unwrap()).unwrap();

        assert_eq!(parsed.op, Op::Update);
        assert_eq!(parsed.tenant_id, Some("acme".to_string()));
        assert_eq!(parsed.source.connector, "mysql");
        assert_eq!(parsed.type_mapping, TypeMapping::V1);
        assert_eq!(parsed.before, original.before);
        assert_eq!(parsed.after, original.after);
    }
}

#[cfg(test)]
mod version_clock_tests {
    use super::VersionClock;

    /// A clock that steps back, or stands still, never gives a smaller or
    /// equal version; a clock read from a checkpoint continues the same way.
    #[test]
    fn versions_grow_when_the_clock_steps_back() {
        let mut c = VersionClock::default();
        assert_eq!(c.next(1_000), 1_000);
        assert_eq!(c.next(500), 1_001);
        assert_eq!(c.next(1_001), 1_002);
        assert_eq!(c.next(5_000), 5_000);
        let mut again = VersionClock::after(Some(1_001));
        assert_eq!(again.next(1_001), 1_002);
    }
}
