//! Avro encoding with Confluent Schema Registry support.
//!
//! Produces the [Confluent wire format]:
//! `[0x00][4-byte schema ID (big-endian)][Avro binary payload]`
//!
//! [Confluent wire format]: https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html#wire-format
//!
//! # Usage
//!
//! ```ignore
//! let encoder = AvroEncoder::new(
//!     "http://localhost:8081",
//!     SubjectStrategy::TopicName,
//!     None, // auth
//! ).await?;
//!
//! let bytes = encoder.encode("my-topic", &envelope_data).await?;
//! ```

use std::collections::HashMap;
use std::sync::{Arc, OnceLock};

use apache_avro::Schema as AvroSchema;
#[cfg(test)]
use apache_avro::types::Value as AvroValue;
use bytes::Bytes;
use metrics::counter;
use parking_lot::RwLock;
use serde::Serialize;
use tracing::debug;

use super::EncodingError;
use super::avro_cache::{Budget, Evict, SchemaCache, entry_overhead};
use super::avro_infer::Inferred;
use super::avro_plan::{BytesOut, Out, Plan, RecordPlan, ValueOut};
use super::proto_out::ProtoOut;
use super::proto_schema::MessageWire;
use crate::canonical::CanonicalRow;
use crate::envelope::EnvelopeData;

#[path = "avro_canonical.rs"]
mod canonical_rows;
#[path = "avro_doc.rs"]
mod doc_rows;

/// The promoted document schemas an event's columns use, by column name.
type Docs = Vec<(String, Arc<crate::doc_schema::PromotedDoc>)>;

// =============================================================================
// Source schema provider trait
// =============================================================================

/// The registered source schema version an event was produced under: the
/// schema registry's content hash of the table schema and, when the event
/// records it, the registry sequence of that version.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SchemaIdentity {
    pub fingerprint: String,
    pub sequence: Option<u64>,
}

impl SchemaIdentity {
    /// The identity an event carries (`schema_version`, `schema_sequence`),
    /// or `None` when it carries no schema version.
    pub fn of(
        fingerprint: Option<&str>,
        sequence: Option<u64>,
    ) -> Option<Self> {
        fingerprint.map(|f| Self {
            fingerprint: f.to_string(),
            sequence,
        })
    }
}

/// Provides DDL-derived Avro schemas for CDC events (Path A).
///
/// Implementors look up source table schemas and convert them to Avro
/// field definitions using the type converters in [`super::avro_types`].
///
/// The returned schema string is a complete Avro envelope schema JSON
/// (built by [`super::avro_schema::build_envelope_schema`]).
pub trait SourceSchemaProvider: Send + Sync {
    /// The Avro envelope schema of table `table` in `namespace` (see
    /// [`crate::SourceInfo::namespace`]) of `database` at exactly the
    /// registered version `identity` names, never the table's latest
    /// schema.
    fn get_envelope_schema(
        &self,
        connector: &str,
        database: &str,
        namespace: &str,
        table: &str,
        identity: &SchemaIdentity,
    ) -> EnvelopeSchemaLookup;

    /// Identifies the column-to-Avro type mapping (its version and
    /// options): the same source schema maps to a different Avro schema
    /// under another mapping.
    fn mapping_id(&self) -> &str;

    /// The pipeline's promoted document schemas: a JSON column with a
    /// promoted version is written typed (see [`doc_rows`]). `None`: every
    /// JSON column stays a string.
    fn document_schemas(
        &self,
    ) -> Option<&dyn crate::doc_schema::DocumentSchemas> {
        None
    }
}

/// Outcome of a DDL-derived Avro schema lookup.
#[derive(Debug, Clone)]
pub enum EnvelopeSchemaLookup {
    /// DDL is available: `(schema_json, parsed_schema)` (Path A).
    Found(String, Arc<AvroSchema>),
    /// The provider does not serve this source: fall back to JSON
    /// inference (Path C).
    Absent,
    /// The source schema cannot be read right now (for example the source has
    /// not yet verified its server). Encoding must fail retryably: inferring
    /// and registering a schema here would fix a wrong schema for the subject.
    Unavailable(String),
    /// The event's schema version is not the registered one: its
    /// fingerprint is unknown, or registered under another sequence.
    /// Encoding must stop: no schema can be trusted for the event.
    Conflict(String),
}

// =============================================================================
// Subject naming strategy
// =============================================================================

/// Subject naming strategy for Schema Registry (mirrors config type).
#[derive(Debug, Clone, Default)]
pub enum SubjectStrategy {
    /// `{topic}-value`
    #[default]
    TopicName,
    /// `{record_name}`
    RecordName,
    /// `{topic}-{record_name}`
    TopicRecordName,
}

impl SubjectStrategy {
    /// Resolve the subject name for a given topic and optional record name.
    pub fn resolve(&self, topic: &str, record_name: Option<&str>) -> String {
        match self {
            SubjectStrategy::TopicName => format!("{topic}-value"),
            SubjectStrategy::RecordName => {
                record_name.unwrap_or("deltaforge.Event").to_string()
            }
            SubjectStrategy::TopicRecordName => {
                let rn = record_name.unwrap_or("deltaforge.Event");
                format!("{topic}-{rn}")
            }
        }
    }
}

// =============================================================================
// Schema Registry client
// =============================================================================

/// The canonical hash of an Avro schema JSON: SHA-256 of its JSON with
/// object keys sorted and no whitespace. Two texts of the same schema share
/// it; schemas differing in any type, name, logical type or attribute do not.
pub fn canonical_schema_hash(
    schema_json: &str,
) -> Result<String, EncodingError> {
    let v: serde_json::Value = serde_json::from_str(schema_json)
        .map_err(|e| EncodingError::Avro(format!("schema is not JSON: {e}")))?;
    Ok(canonical_value_hash(&v, schema_json.len()))
}

/// [`canonical_schema_hash`] of a schema JSON already parsed (`len`: its
/// text's length, to size the canonical text).
fn canonical_value_hash(v: &serde_json::Value, len: usize) -> String {
    use sha2::{Digest, Sha256};
    let mut canonical = String::with_capacity(len);
    canonical_json(v, &mut canonical);
    hex::encode(Sha256::digest(canonical.as_bytes()))
}

/// JSON text with object keys sorted and no whitespace.
fn canonical_json(v: &serde_json::Value, out: &mut String) {
    match v {
        serde_json::Value::Object(m) => {
            let mut keys: Vec<&String> = m.keys().collect();
            keys.sort();
            out.push('{');
            for (i, k) in keys.into_iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out.push_str(&serde_json::Value::from(k.as_str()).to_string());
                out.push(':');
                canonical_json(&m[k], out);
            }
            out.push('}');
        }
        serde_json::Value::Array(a) => {
            out.push('[');
            for (i, x) in a.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                canonical_json(x, out);
            }
            out.push(']');
        }
        scalar => out.push_str(&scalar.to_string()),
    }
}

/// The Schema Registry requests one process has in flight to one registry
/// at most, default (every Avro sink of every pipeline together): the
/// first registration of many tables runs this many at once, and a process
/// never queues more than this at the registry.
pub const DEFAULT_MAX_REGISTRY_REQUESTS: u32 = 16;

/// The highest [`configure_registry_requests`] accepts.
pub const MAX_REGISTRY_REQUESTS: u32 = 64;

static REGISTRY_REQUESTS: OnceLock<u32> = OnceLock::new();

/// Set the process's limit of Schema Registry requests in flight per
/// registry (1 to [`MAX_REGISTRY_REQUESTS`]), before any Avro encoder is
/// built. Set once: another value afterwards is an error.
pub fn configure_registry_requests(cap: u32) -> Result<(), String> {
    if !(1..=MAX_REGISTRY_REQUESTS).contains(&cap) {
        return Err(format!(
            "max_avro_registry_requests must be 1 to {MAX_REGISTRY_REQUESTS}, not {cap}"
        ));
    }
    let set = *REGISTRY_REQUESTS.get_or_init(|| cap);
    if set == cap {
        Ok(())
    } else {
        Err(format!(
            "max_avro_registry_requests is already {set} for this process"
        ))
    }
}

/// The limit in force.
pub fn registry_requests() -> u32 {
    *REGISTRY_REQUESTS.get_or_init(|| DEFAULT_MAX_REGISTRY_REQUESTS)
}

/// The permits of the registry at `base_url`, shared by every client of
/// this process that uses it.
fn registry_permits(base_url: &str) -> Arc<tokio::sync::Semaphore> {
    static ALL: OnceLock<
        parking_lot::Mutex<HashMap<String, Arc<tokio::sync::Semaphore>>>,
    > = OnceLock::new();
    ALL.get_or_init(Default::default)
        .lock()
        .entry(base_url.to_string())
        .or_insert_with(|| {
            Arc::new(tokio::sync::Semaphore::new(registry_requests() as usize))
        })
        .clone()
}

/// Confluent Schema Registry HTTP client.
///
/// Registered schema IDs are cached per `(subject, canonical schema hash)`:
/// a cached ID is only ever returned for the exact schema it was
/// registered for, never for another version of the subject. The cache
/// holds IDs only (bounded, see [`SchemaRegistryClient::bound_ids`]): an
/// evicted ID is registered again, idempotently.
pub struct SchemaRegistryClient {
    /// Built again when a certificate file of the `tls` block changes.
    client: Arc<df_tls::reload::Reloading<reqwest::Client>>,
    base_url: String,
    ids: SchemaCache<u32>,
    /// This process's requests in flight to the registry (see
    /// [`configure_registry_requests`]); a request waits for a permit
    /// before it is sent, so its timeout runs from the send.
    permits: Arc<tokio::sync::Semaphore>,
}

/// The cache key of `(subject, hash)`: both parts length-prefixed.
fn id_key(subject: &str, hash: &str) -> String {
    format!("{}:{subject}{}:{hash}", subject.len(), hash.len())
}

/// Response from POST /subjects/{subject}/versions
#[derive(serde::Deserialize)]
struct RegisterResponse {
    id: u32,
}

/// Response from GET /subjects/{subject}/versions/latest
#[derive(serde::Deserialize)]
struct LatestResponse {
    schema: String,
}

/// Error response from Schema Registry
#[derive(serde::Deserialize)]
struct SrErrorResponse {
    message: Option<String>,
    error_code: Option<i32>,
}

impl SchemaRegistryClient {
    /// Create a new Schema Registry client.
    pub fn new(
        base_url: &str,
        _username: Option<&str>,
        _password: Option<&str>,
        tls: Option<&df_tls::TlsCfg>,
    ) -> Result<Self, EncodingError> {
        // Credentials are sent per request (see `AvroEncoder::auth`).
        let client = df_tls::reload::http_client(
            "schema registry",
            base_url,
            tls,
            |tls_config| {
                reqwest::Client::builder()
                    .use_preconfigured_tls(tls_config)
                    .timeout(std::time::Duration::from_secs(10))
                    .connect_timeout(std::time::Duration::from_secs(5))
                    .build()
                    .map_err(|e| e.to_string())
            },
        )
        .map_err(EncodingError::SchemaRegistry)?;
        let client = Arc::new(client);

        let base_url = base_url.trim_end_matches('/').to_string();
        Ok(Self {
            client,
            permits: registry_permits(&base_url),
            base_url,
            ids: SchemaCache::new(Budget::new(None)),
        })
    }

    /// A permit to send one request (held until its response is read).
    async fn permit(&self) -> tokio::sync::SemaphorePermit<'_> {
        self.permits
            .acquire()
            .await
            .expect("the registry permits are never closed")
    }

    /// Bound the ID cache to `limit` bytes (unbounded when `None`),
    /// dropping what it holds.
    pub fn bound_ids(&mut self, limit: Option<u64>) {
        self.ids = SchemaCache::new(Budget::new(limit));
    }

    /// The ID cache's budget.
    pub fn id_budget(&self) -> &Arc<Budget> {
        self.ids.budget()
    }

    /// Register `schema_json` under `subject`, or return its existing ID.
    ///
    /// Uses the Schema Registry's idempotent registration endpoint:
    /// POST /subjects/{subject}/versions
    pub async fn register_schema(
        &self,
        subject: &str,
        schema_json: &str,
        auth: Option<(&str, &str)>,
    ) -> Result<(u32, Arc<AvroSchema>), EncodingError> {
        let hash = canonical_schema_hash(schema_json)?;
        let schema = parse_schema(schema_json)?;
        let id = match self.get_cached(subject, &hash) {
            Some(id) => id,
            None => {
                self.register_hashed(subject, schema_json, &hash, auth)
                    .await?
            }
        };
        Ok((id, Arc::new(schema)))
    }

    /// Register `schema_json` (canonical hash `hash`, already parsed by the
    /// caller) under `subject` and cache its ID.
    async fn register_hashed(
        &self,
        subject: &str,
        schema_json: &str,
        hash: &str,
        auth: Option<(&str, &str)>,
    ) -> Result<u32, EncodingError> {
        self.register_typed(subject, schema_json, hash, auth, Format::Avro)
            .await
    }

    /// [`Self::register_hashed`] for a schema of `format` (its registry
    /// schema type).
    async fn register_typed(
        &self,
        subject: &str,
        schema_json: &str,
        hash: &str,
        auth: Option<(&str, &str)>,
        format: Format,
    ) -> Result<u32, EncodingError> {
        let url = format!("{}/subjects/{}/versions", self.base_url, subject);
        let body = serde_json::json!({
            "schema": schema_json,
            "schemaType": format.schema_type()
        });
        let mut req = self
            .client
            .current()
            .post(&url)
            .header("Content-Type", "application/vnd.schemaregistry.v1+json")
            .json(&body);
        if let Some((u, p)) = auth {
            req = req.basic_auth(u, Some(p));
        }

        let _permit = self.permit().await;
        let resp = req.send().await.map_err(|e| {
            // A TLS failure is not temporary: the sink stops.
            if let Some(why) = df_tls::tls_failure(&e) {
                return EncodingError::SchemaRegistry(format!(
                    "TLS failure: {why}"
                ));
            }
            EncodingError::SchemaRegistryUnavailable(format!(
                "failed to register schema for subject {subject}: {e}"
            ))
        })?;

        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            let details = match serde_json::from_str::<SrErrorResponse>(&body) {
                Ok(sr_err) => format!(
                    "{} (code: {})",
                    sr_err.message.unwrap_or_default(),
                    sr_err.error_code.unwrap_or(0),
                ),
                Err(_) => format!("HTTP {status}: {body}"),
            };
            return Err(registry_error(
                status,
                subject,
                format!("schema registration failed for {subject}: {details}"),
            ));
        }

        let register_resp: RegisterResponse =
            resp.json().await.map_err(|e| {
                EncodingError::SchemaRegistryUnavailable(format!(
                    "invalid response from schema registry: {e}"
                ))
            })?;
        debug!(
            subject,
            schema_id = register_resp.id,
            schema_type = format.schema_type(),
            "registered schema"
        );

        let key = id_key(subject, hash);
        let bytes = entry_overhead(&key);
        Ok(self.ids.insert(&key, register_resp.id, bytes))
    }

    /// The latest schema registered under `subject`, or `None` when the
    /// subject has none.
    pub async fn latest_schema(
        &self,
        subject: &str,
        auth: Option<(&str, &str)>,
    ) -> Result<Option<String>, EncodingError> {
        let url =
            format!("{}/subjects/{}/versions/latest", self.base_url, subject);
        let mut req = self.client.current().get(&url);
        if let Some((u, p)) = auth {
            req = req.basic_auth(u, Some(p));
        }
        let _permit = self.permit().await;
        let resp = req.send().await.map_err(|e| {
            // A TLS failure is not temporary: the sink stops.
            if let Some(why) = df_tls::tls_failure(&e) {
                return EncodingError::SchemaRegistry(format!(
                    "TLS failure: {why}"
                ));
            }
            EncodingError::SchemaRegistryUnavailable(format!(
                "latest schema lookup failed for {subject}: {e}"
            ))
        })?;
        if resp.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(registry_error(
                status,
                subject,
                format!(
                    "latest schema lookup failed for {subject}: HTTP {status}: {body}"
                ),
            ));
        }
        let latest: LatestResponse = resp.json().await.map_err(|e| {
            EncodingError::SchemaRegistryUnavailable(format!(
                "invalid latest schema response: {e}"
            ))
        })?;
        Ok(Some(latest.schema))
    }

    /// Every schema registered under `subject`, newest first (none when the
    /// subject has none).
    pub async fn all_schemas(
        &self,
        subject: &str,
        auth: Option<(&str, &str)>,
    ) -> Result<Vec<String>, EncodingError> {
        let versions: Option<Vec<u32>> = self
            .get_json(&format!("/subjects/{subject}/versions"), subject, auth)
            .await?;
        let mut versions = versions.unwrap_or_default();
        versions.sort_unstable_by(|a, b| b.cmp(a));
        let mut out = Vec::with_capacity(versions.len());
        for v in versions {
            let schema: Option<LatestResponse> = self
                .get_json(
                    &format!("/subjects/{subject}/versions/{v}"),
                    subject,
                    auth,
                )
                .await?;
            // A version deleted since the listing is skipped.
            if let Some(s) = schema {
                out.push(s.schema);
            }
        }
        Ok(out)
    }

    /// GET `path` as JSON: `None` on 404.
    async fn get_json<T: serde::de::DeserializeOwned>(
        &self,
        path: &str,
        subject: &str,
        auth: Option<(&str, &str)>,
    ) -> Result<Option<T>, EncodingError> {
        let url = format!("{}{path}", self.base_url);
        let mut req = self.client.current().get(&url);
        if let Some((u, p)) = auth {
            req = req.basic_auth(u, Some(p));
        }
        let _permit = self.permit().await;
        let resp = req.send().await.map_err(|e| {
            if let Some(why) = df_tls::tls_failure(&e) {
                return EncodingError::SchemaRegistry(format!(
                    "TLS failure: {why}"
                ));
            }
            EncodingError::SchemaRegistryUnavailable(format!(
                "schema lookup failed for {subject}: {e}"
            ))
        })?;
        if resp.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(registry_error(
                status,
                subject,
                format!(
                    "schema lookup failed for {subject}: HTTP {status}: {body}"
                ),
            ));
        }
        resp.json().await.map(Some).map_err(|e| {
            EncodingError::SchemaRegistryUnavailable(format!(
                "invalid schema registry response: {e}"
            ))
        })
    }

    /// The cached ID of exactly the schema with canonical hash `hash`
    /// under `subject`.
    pub fn get_cached(&self, subject: &str, hash: &str) -> Option<u32> {
        self.ids.get(&id_key(subject, hash))
    }

    /// Clear the ID cache; the next encode of each schema registers it
    /// again (idempotent in the registry).
    pub fn clear_cache(&self) {
        self.ids.clear();
    }
}

/// The error for a Schema Registry error response: an outage (5xx, 408,
/// 429) is retryable, 409 is a compatibility rejection, anything else a
/// registry error. None is a property of the event.
fn registry_error(
    status: reqwest::StatusCode,
    subject: &str,
    details: String,
) -> EncodingError {
    use reqwest::StatusCode as S;
    match status {
        S::CONFLICT => EncodingError::SchemaRejected {
            subject: subject.to_string(),
            details,
        },
        s if s.is_server_error()
            || s == S::REQUEST_TIMEOUT
            || s == S::TOO_MANY_REQUESTS =>
        {
            EncodingError::SchemaRegistryUnavailable(details)
        }
        _ => EncodingError::SchemaRegistry(details),
    }
}

// =============================================================================
// Avro Encoder
// =============================================================================

/// What a registry encoder writes. Both formats share the schemas (the Avro
/// envelope schema is the type policy of both), subjects, caches and the
/// registry client; a Protobuf schema is generated from the Avro one (see
/// [`super::proto_schema`]).
/// The envelope an encoder's events are wrapped in: the DDL-derived
/// schema (Path A) takes its shape (the provider's schema is the native
/// one).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum EnvelopeShape {
    #[default]
    Native,
    /// `{"schema": null, "payload": <native>}`.
    Debezium,
    /// The CloudEvents attributes and `data` (the row images, `op`,
    /// `type_mapping`, `unchanged_columns`).
    CloudEvents,
}

impl From<&crate::envelope::EnvelopeType> for EnvelopeShape {
    fn from(t: &crate::envelope::EnvelopeType) -> Self {
        match t {
            crate::envelope::EnvelopeType::Native => Self::Native,
            crate::envelope::EnvelopeType::Debezium => Self::Debezium,
            crate::envelope::EnvelopeType::CloudEvents { .. } => {
                Self::CloudEvents
            }
        }
    }
}

impl EnvelopeShape {
    fn of(envelope: &EnvelopeData<'_>) -> Self {
        match envelope {
            EnvelopeData::Native(_) => Self::Native,
            EnvelopeData::Debezium(_) => Self::Debezium,
            EnvelopeData::CloudEvents(_) => Self::CloudEvents,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Format {
    #[default]
    Avro,
    Protobuf,
}

impl Format {
    /// The registry's `schemaType`.
    pub const fn schema_type(self) -> &'static str {
        match self {
            Format::Avro => "AVRO",
            Format::Protobuf => "PROTOBUF",
        }
    }
}

/// The ID-cache hash of a registered Protobuf schema text (apart from every
/// Avro canonical hash).
fn proto_hash(text: &str) -> String {
    use sha2::Digest;
    format!(
        "proto:{}",
        hex::encode(sha2::Sha256::digest(text.as_bytes()))
    )
}

/// What a DDL-derived (Path A) schema is resolved for: the topic (its
/// subject), the source relation, the exact source schema version the
/// event was produced under, and the type mapping, written into `out` as
/// one string with every part length-prefixed (injective), so a cached
/// event builds no identity.
fn resolved_key(
    out: &mut String,
    topic: &str,
    event: &crate::Event,
    fingerprint: &str,
    mapping_id: &str,
) {
    use std::fmt::Write;
    let source = &event.source;
    // Distinct from every [`prepared_key`] (`P`) in the shared cache.
    out.push('A');
    let mut part = |p: &str| {
        let _ = write!(out, "{}:", p.len());
        out.push_str(p);
    };
    for p in [
        topic,
        &source.connector,
        &source.name,
        &source.db,
        source.namespace(),
        &source.table,
        fingerprint,
        mapping_id,
        event.type_mapping.as_str(),
    ] {
        part(p);
    }
    // The registry sequence: `s<digits>;`, or `n;` without one.
    let _ = match event.schema_sequence {
        Some(n) => write!(out, "s{n};"),
        None => write!(out, "n;"),
    };
}

/// The promoted document schemas `event` uses (none without a commit
/// version or a provider that serves them), each appended to `key`: a typed
/// schema is cached apart from the plain one.
fn docs_of(
    key: &mut String,
    provider: &dyn SourceSchemaProvider,
    event: &crate::Event,
) -> Docs {
    let (Some(schemas), Some(v)) = (
        provider.document_schemas(),
        event.source.position.commit_version,
    ) else {
        return Vec::new();
    };
    let docs = schemas.for_table(&event.source.full_table_name(), v);
    for (col, d) in &docs {
        use std::fmt::Write;
        let _ = write!(key, "|doc:{}:{col}#{}", col.len(), d.fingerprint);
    }
    docs
}

/// A schema registered for a subject, prepared for encoding.
type Registered = Arc<Prepared>;

/// A registered schema prepared once for encoding: its ID and its compiled
/// [`Plan`]. A DDL-derived schema (Path A) is encoded from the plan
/// directly, a few KB per table. An inferred schema (Path C) or the DDL
/// event schema also keeps apache-avro writers, which validate and encode
/// the value converted with the plan.
struct Prepared {
    id: u32,
    plan: Plan,
    /// Boxed: a schema without writers does not carry their slots.
    writers: Option<Box<Writers>>,
    /// The Protobuf wire of the registered Protobuf schema: values are
    /// written as Protobuf (and `writers` is `None`).
    proto: Option<Arc<MessageWire>>,
}

/// apache-avro writers of a schema. A writer holds its own resolved copy of
/// the schema, several times the schema's size, so a schema has one writer
/// until concurrent encodes find every writer busy, and at most
/// [`WRITERS`]. Each writer after the first is charged to the schema
/// cache's budget, and none is added when the budget is full or the schema
/// was evicted.
struct Writers {
    schema: Arc<AvroSchema>,
    slots: [OnceLock<Writer>; WRITERS],
    budget: Arc<Budget>,
    /// One writer's estimated bytes.
    writer_bytes: u64,
    /// The bytes charged for writers after the first, and whether the
    /// schema was evicted (then nothing more is charged).
    extra: parking_lot::Mutex<(u64, bool)>,
}

impl Evict for Registered {
    fn evict(&self) -> u64 {
        self.writers.as_ref().map_or(0, |w| {
            let mut extra = w.extra.lock();
            extra.1 = true;
            std::mem::take(&mut extra.0)
        })
    }
}

/// The estimated heap bytes of a parsed schema of `json_len` bytes of JSON
/// and of one writer's resolved copy of it: apache-avro 0.17, a linear fit
/// of measured sizes over envelopes of 1 to 251 columns (within a few
/// percent; `tests/avro_encoder_memory.rs` checks it).
fn schema_bytes(json_len: usize) -> (u64, u64) {
    let len = json_len as u64;
    let parsed = (len * 257 / 10).saturating_sub(17_000).max(len * 16);
    let writer = (len * 653 / 10).saturating_sub(69_000).max(len * 32);
    (parsed, writer)
}

type Writer = parking_lot::Mutex<apache_avro::GenericSingleObjectWriter>;

/// Writers per prepared schema at most: concurrent encoders beyond this
/// share them.
const WRITERS: usize = 8;

/// The length of the single-object header the writer puts before each
/// datum (`C3 01` and the schema's 8-byte fingerprint).
const SINGLE_OBJECT_HEADER: usize = 10;

impl Prepared {
    /// The prepared schema and its estimated bytes. With `writers`, the
    /// parsed schema and one writer are kept (and counted) as well.
    fn new(
        id: u32,
        schema: Arc<AvroSchema>,
        json_len: usize,
        budget: Arc<Budget>,
        writers: bool,
    ) -> Result<(Registered, u64), EncodingError> {
        let plan = Plan::compile(&schema)?;
        let mut bytes =
            plan.heap_bytes() + std::mem::size_of::<Prepared>() as u64 + 16; // the `Arc`'s counts
        let writers = if writers {
            let slots: [OnceLock<Writer>; WRITERS] = Default::default();
            let _ = slots[0].set(new_writer(&schema)?);
            let (parsed, writer_bytes) = schema_bytes(json_len);
            bytes +=
                parsed + writer_bytes + std::mem::size_of::<Writers>() as u64;
            Some(Box::new(Writers {
                schema,
                slots,
                budget,
                writer_bytes,
                extra: parking_lot::Mutex::new((0, false)),
            }))
        } else {
            None
        };
        Ok((
            Arc::new(Prepared {
                id,
                plan,
                writers,
                proto: None,
            }),
            bytes,
        ))
    }

    /// A Protobuf schema prepared: the Avro schema's plan (conversion reads
    /// it) and the Protobuf wire (`text_len` bytes of schema text estimate
    /// its size).
    fn new_proto(
        id: u32,
        schema: &AvroSchema,
        wire: Arc<MessageWire>,
        text_len: usize,
    ) -> Result<(Registered, u64), EncodingError> {
        let plan = Plan::compile(schema)?;
        let bytes = plan.heap_bytes()
            + (text_len as u64) * 2
            + std::mem::size_of::<Prepared>() as u64
            + 16;
        Ok((
            Arc::new(Prepared {
                id,
                plan,
                writers: None,
                proto: Some(wire),
            }),
            bytes,
        ))
    }
}

impl Writers {
    /// Charge one more writer, if the budget holds it and the schema is
    /// still cached.
    fn charge_writer(&self) -> bool {
        let mut extra = self.extra.lock();
        if extra.1 || !self.budget.try_charge(self.writer_bytes) {
            return false;
        }
        extra.0 += self.writer_bytes;
        true
    }

    /// A free writer, searched from `slot`'s; a new one when every existing
    /// writer is busy and fewer than [`WRITERS`] exist; else `slot`'s, once
    /// it is free (the first writer's when `slot` has none).
    fn writer(
        &self,
        slot: usize,
    ) -> parking_lot::MutexGuard<'_, apache_avro::GenericSingleObjectWriter>
    {
        let order = (0..WRITERS).map(|k| (slot + k) % WRITERS);
        for i in order.clone() {
            if let Some(w) = self.slots[i].get().and_then(|w| w.try_lock()) {
                return w;
            }
        }
        for i in order {
            if self.slots[i].get().is_none() {
                if !self.charge_writer() {
                    break;
                }
                // The schema resolved for the first writer, so it resolves
                // again; a failure leaves the waiting below.
                match new_writer(&self.schema) {
                    Ok(w) => {
                        if self.slots[i].set(w).is_err() {
                            // Another encode set this slot first.
                            self.release_writer();
                        }
                    }
                    Err(_) => self.release_writer(),
                }
                if let Some(w) = self.slots[i].get().and_then(|w| w.try_lock())
                {
                    return w;
                }
                break;
            }
        }
        self.slots[slot % WRITERS]
            .get()
            .or_else(|| self.slots[0].get())
            .expect("the first writer exists")
            .lock()
    }

    /// Return a charged writer's bytes (it was not added).
    fn release_writer(&self) {
        let mut extra = self.extra.lock();
        if !extra.1 {
            extra.0 -= self.writer_bytes;
            self.budget.release(self.writer_bytes);
        }
    }
}

fn parse_schema(json: &str) -> Result<AvroSchema, EncodingError> {
    AvroSchema::parse_str(json).map_err(|e| {
        EncodingError::Avro(format!("failed to parse schema: {e}"))
    })
}

fn new_writer(schema: &AvroSchema) -> Result<Writer, EncodingError> {
    apache_avro::GenericSingleObjectWriter::new_with_capacity(schema, 1024)
        .map(parking_lot::Mutex::new)
        .map_err(|e| EncodingError::Avro(format!("unresolvable schema: {e}")))
}

/// The Schema Registry subject of a topic's DDL events: stable, separate from
/// every row subject, so neither's compatibility checks affect the other.
pub fn ddl_subject(topic: &str) -> String {
    format!(
        "{topic}-deltaforge.DdlEvent-v{}",
        super::avro_schema::DDL_MAPPING_VERSION
    )
}

/// What a DDL schema is registered for: the subject, the canonical hash of
/// the explicit DDL schema and its mapping version.
type DdlKey = (String, String, u32);

/// The current widened inferred schema of a subject and record name.
struct InferredState {
    shape: Inferred,
    schema_json: String,
    hash: String,
}

/// Avro encoder that produces Confluent wire format.
///
/// Serializes events as:
/// - Byte 0: Magic byte (0x00)
/// - Bytes 1-4: Schema ID (big-endian u32)
/// - Bytes 5+: Avro binary-encoded payload
///
/// Each event is encoded with the schema it requires. A DDL-derived event
/// uses exactly the source schema version it carries (cached per subject,
/// table, version and type mapping), so events of different versions, in
/// any order, each get their own schema and ID. An event without a source
/// schema version uses the subject's inferred schema, widened to hold it.
pub struct AvroEncoder {
    registry: SchemaRegistryClient,
    /// What the encoder writes (Avro unless set by [`Self::with_format`]).
    format: Format,
    /// The sink's envelope (set by [`Self::with_envelope`]).
    envelope: EnvelopeShape,
    strategy: SubjectStrategy,
    auth: Option<(String, String)>,
    /// Optional DDL-derived schema provider (Path A).
    source_schemas: Option<Arc<dyn SourceSchemaProvider>>,
    /// Cache: topic → resolved subject name (avoids format! per event)
    subject_cache: RwLock<HashMap<String, String>>,
    /// Every prepared schema: Path A's by resolved version ([`resolved_key`],
    /// `A`-prefixed), the others by subject and hash ([`prepared_key`]).
    /// Bounded by bytes; an evicted schema is resolved again.
    schemas: SchemaCache<Registered>,
    /// The metric labels (pipeline, sink) of the schema cache's gauges.
    labels: Option<(String, String)>,
    /// When eviction was last warned about (seconds since the encoder was
    /// built, plus one; 0: never).
    warned: std::sync::atomic::AtomicU64,
    built: std::time::Instant,
    /// Path C: (subject, record name) → widened inferred schema.
    inferred: RwLock<HashMap<(String, String), InferredState>>,
    /// DDL schemas by connector: (schema JSON, canonical hash).
    ddl_schemas: RwLock<HashMap<String, (String, String)>>,
    /// DDL: the registered schema of each (subject, hash, mapping version).
    ddl: RwLock<HashMap<DdlKey, Registered>>,
}

/// The cache key of a schema prepared by subject and canonical hash.
fn prepared_key(subject: &str, hash: &str) -> String {
    format!("P{}:{subject}{}:{hash}", subject.len(), hash.len())
}

/// The share of an encoder's schema cache bound given to the Schema
/// Registry client's ID cache. An ID entry is about 300 bytes and a
/// DDL-derived table's plan about 6 KB: a quarter keeps about four times as
/// many IDs as plans, so a re-resolved table seldom registers again.
const ID_CACHE_SHARE: u64 = 4;

/// How often evictions are warned about at most.
const EVICTION_WARNING_EVERY: std::time::Duration =
    std::time::Duration::from_secs(300);

/// `deltaforge_avro_schema_cache_bytes{pipeline,sink}`: the estimated bytes
/// of the prepared schemas and registered IDs held.
pub const METRIC_CACHE_BYTES: &str = "deltaforge_avro_schema_cache_bytes";
/// `deltaforge_avro_schema_cache_limit_bytes{pipeline,sink}`: the bound in
/// force (absent when unbounded).
pub const METRIC_CACHE_LIMIT: &str = "deltaforge_avro_schema_cache_limit_bytes";
/// `deltaforge_avro_schema_cache_evictions_total{pipeline,sink}`.
pub const METRIC_CACHE_EVICTIONS: &str =
    "deltaforge_avro_schema_cache_evictions_total";

impl AvroEncoder {
    /// Create a new Avro encoder (Path C only — JSON inference fallback).
    pub fn new(
        schema_registry_url: &str,
        strategy: SubjectStrategy,
        username: Option<&str>,
        password: Option<&str>,
    ) -> Result<Self, EncodingError> {
        Self::with_source_schemas(
            schema_registry_url,
            strategy,
            username,
            password,
            None,
            None,
        )
    }

    /// Create a new Avro encoder with an optional DDL schema provider.
    ///
    /// When `source_schemas` is provided, the encoder uses DDL-derived
    /// Avro schemas (Path A) for events that carry their source schema
    /// version. Other events use JSON inference (Path C).
    pub fn with_source_schemas(
        schema_registry_url: &str,
        strategy: SubjectStrategy,
        username: Option<&str>,
        password: Option<&str>,
        source_schemas: Option<Arc<dyn SourceSchemaProvider>>,
        registry_tls: Option<&df_tls::TlsCfg>,
    ) -> Result<Self, EncodingError> {
        let registry = SchemaRegistryClient::new(
            schema_registry_url,
            username,
            password,
            registry_tls,
        )?;

        let auth = match (username, password) {
            (Some(u), Some(p)) => Some((u.to_string(), p.to_string())),
            _ => None,
        };

        Ok(Self {
            registry,
            format: Format::Avro,
            envelope: EnvelopeShape::Native,
            strategy,
            auth,
            source_schemas,
            subject_cache: RwLock::new(HashMap::new()),
            schemas: SchemaCache::new(Budget::new(None)),
            labels: None,
            warned: std::sync::atomic::AtomicU64::new(0),
            built: std::time::Instant::now(),
            inferred: RwLock::new(HashMap::new()),
            ddl_schemas: RwLock::new(HashMap::new()),
            ddl: RwLock::new(HashMap::new()),
        })
    }

    /// Bound the prepared schemas and registered IDs to about `limit` bytes
    /// (unbounded when `None`); `labels` (pipeline, sink) label the cache's
    /// metrics. Past the bound, the schemas used least recently are evicted
    /// and resolved again on their next event: the registry ID from its own
    /// cache (a share of the bound) or by registering again, idempotently.
    pub fn with_schema_cache(
        mut self,
        limit: Option<u64>,
        labels: Option<(&str, &str)>,
    ) -> Self {
        let ids = limit.map(|l| l / ID_CACHE_SHARE);
        self.registry.bound_ids(ids);
        self.schemas = SchemaCache::new(Budget::new(
            limit.map(|l| l - l / ID_CACHE_SHARE),
        ));
        self.labels = labels.map(|(p, s)| (p.to_string(), s.to_string()));
        if let (Some((p, s)), Some(l)) = (&self.labels, limit) {
            metrics::gauge!(METRIC_CACHE_LIMIT, "pipeline" => p.clone(), "sink" => s.clone())
                .set(l as f64);
        }
        self
    }

    /// Write `format` (Avro by default).
    pub fn with_format(mut self, format: Format) -> Self {
        self.format = format;
        self
    }

    /// The envelope the sink wraps events in: DDL-derived schemas (Path A)
    /// take its shape.
    pub fn with_envelope(mut self, envelope: EnvelopeShape) -> Self {
        self.envelope = envelope;
        self
    }

    /// What the encoder writes.
    pub fn format(&self) -> Format {
        self.format
    }

    /// The estimated bytes of the prepared schemas and registered IDs held.
    pub fn schema_cache_bytes(&self) -> u64 {
        self.schemas.budget().used() + self.registry.id_budget().used()
    }

    /// Prepared schemas evicted so far.
    pub fn schema_cache_evictions(&self) -> u64 {
        self.schemas.evictions()
    }

    /// Cache `prepared` (`bytes` estimated) under `key`, and report the
    /// cache's size and any evictions.
    fn cache(&self, key: &str, prepared: Registered, bytes: u64) -> Registered {
        let before = self.schemas.evictions();
        let prepared =
            self.schemas
                .insert(key, prepared, bytes + entry_overhead(key));
        let evicted = self.schemas.evictions() - before;
        if let Some((p, s)) = &self.labels {
            metrics::gauge!(METRIC_CACHE_BYTES, "pipeline" => p.clone(), "sink" => s.clone())
                .set(self.schema_cache_bytes() as f64);
            if evicted > 0 {
                counter!(METRIC_CACHE_EVICTIONS, "pipeline" => p.clone(), "sink" => s.clone())
                    .increment(evicted);
            }
        }
        if evicted > 0 {
            self.warn_eviction();
        }
        prepared
    }

    /// Warn, at most every [`EVICTION_WARNING_EVERY`], that the schema
    /// cache evicts: schemas are resolved again, which costs throughput.
    fn warn_eviction(&self) {
        use std::sync::atomic::Ordering;
        let now = self.built.elapsed().as_secs() + 1;
        let last = self.warned.load(Ordering::Relaxed);
        if last != 0 && now < last + EVICTION_WARNING_EVERY.as_secs() {
            return;
        }
        if self
            .warned
            .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
        {
            tracing::warn!(
                pipeline = self.labels.as_ref().map(|l| l.0.as_str()),
                sink = self.labels.as_ref().map(|l| l.1.as_str()),
                limit_bytes = self.schemas.budget().limit(),
                held_bytes = self.schema_cache_bytes(),
                evictions = self.schemas.evictions(),
                "the Avro schema cache is full and evicts schemas: each is \
                 resolved again on its next event; raise the sink's \
                 schema_cache_bytes if this repeats"
            );
        }
    }

    /// Set the source schema provider after construction.
    pub fn set_source_schemas(
        &mut self,
        provider: Arc<dyn SourceSchemaProvider>,
    ) {
        self.source_schemas = Some(provider);
        self.schemas.clear();
    }

    /// Drop every cached schema and ID. Encoding afterwards resolves and
    /// registers each schema again; inferred schemas resume from the
    /// subject's latest registered schema.
    pub fn clear_caches(&self) {
        self.registry.clear_cache();
        self.schemas.clear();
        self.inferred.write().clear();
        self.ddl.write().clear();
    }

    fn auth(&self) -> Option<(&str, &str)> {
        self.auth.as_ref().map(|(u, p)| (u.as_str(), p.as_str()))
    }

    /// The subject of `topic`'s records named `record` (the schema's full
    /// name) of mapping version `mapping`. The record-name strategies give
    /// each record, so each table of a shared topic, its own subject.
    fn subject(
        &self,
        topic: &str,
        record: &str,
        mapping: crate::TypeMapping,
    ) -> String {
        let base = match self.strategy {
            SubjectStrategy::TopicName => self.resolve_subject(topic),
            _ => self.strategy.resolve(topic, Some(record)),
        };
        format!("{base}-{}", mapping.as_str())
    }

    /// The `topic_name` subject of `topic`, cached (one per topic).
    fn resolve_subject(&self, topic: &str) -> String {
        {
            let cache = self.subject_cache.read();
            if let Some(cached) = cache.get(topic) {
                return cached.clone();
            }
        }
        let subject = self.strategy.resolve(topic, None);
        {
            let mut cache = self.subject_cache.write();
            cache.insert(topic.to_string(), subject.clone());
        }
        subject
    }

    /// Encode a serializable value to Confluent Avro wire format with an
    /// inferred schema (Path C).
    ///
    /// The subject's schema is widened to hold the value (see
    /// [`super::avro_infer`]), registered with the Schema Registry, and the
    /// value is encoded as Avro binary with the Confluent wire format prefix.
    ///
    /// # Arguments
    ///
    /// * `topic` - Kafka topic (used for subject naming)
    /// * `value` - Any serializable value (typically EnvelopeData)
    /// * `record_name` - Optional record name for RecordName/TopicRecordName strategies
    pub async fn encode<T: Serialize>(
        &self,
        topic: &str,
        value: &T,
        record_name: Option<&str>,
    ) -> Result<Bytes, EncodingError> {
        let json_value = serde_json::to_value(value)
            .map_err(|e| EncodingError::Avro(e.to_string()))?;
        let subject = self.strategy.resolve(topic, record_name);
        let name = record_name.unwrap_or("deltaforge.Event");
        self.encode_inferred(&subject, name, &json_value).await
    }

    /// The envelope as the JSON value the schema's converter reads: the
    /// row images as placeholders (converted from their canonical values),
    /// their extensions in their sibling slots.
    fn envelope_value(
        event: &crate::Event,
        envelope: &EnvelopeData<'_>,
    ) -> Result<serde_json::Value, EncodingError> {
        let mut json_value = serde_json::to_value(envelope.row_placeholders())
            .map_err(|e| EncodingError::Avro(e.to_string()))?;
        let shape = EnvelopeShape::of(envelope);
        if shape == EnvelopeShape::CloudEvents
            && let Some(serde_json::Value::Object(o)) =
                json_value.get_mut("data")
        {
            // Every field of the `data` record is present (a missing row
            // image is null, no unchanged column an empty list).
            for key in ["before", "after"] {
                o.entry(key).or_insert(serde_json::Value::Null);
            }
            o.entry("unchanged_columns")
                .or_insert(serde_json::Value::Array(Vec::new()));
        }
        // The row images' extensions fill their stable sibling slots (null
        // when a row has none) of the record that holds the row images
        // (the envelope, Debezium's `payload`, CloudEvents' `data`); the
        // rows' own records hold declared columns only.
        let body = match shape {
            EnvelopeShape::Native => Some(&mut json_value),
            EnvelopeShape::Debezium => json_value.get_mut("payload"),
            EnvelopeShape::CloudEvents => json_value.get_mut("data"),
        };
        if let Some(serde_json::Value::Object(o)) = body {
            for (key, row) in [
                ("before_extensions", &event.before),
                ("after_extensions", &event.after),
            ] {
                let ext = row
                    .as_ref()
                    .filter(|r| !r.extensions().is_empty())
                    .map(|r| {
                        serde_json::Value::Object(
                            r.extensions()
                                .iter()
                                .map(|(n, d)| {
                                    (
                                        n.clone(),
                                        serde_json::Value::String(
                                            d.canonical_text(),
                                        ),
                                    )
                                })
                                .collect(),
                        )
                    })
                    .unwrap_or(serde_json::Value::Null);
                o.insert(key.to_string(), ext);
            }
            // The Avro `Source` record holds the position as a record of its
            // own, where the JSON rendering flattens it into `source`.
            if let Some(serde_json::Value::Object(source)) = o.get_mut("source")
            {
                source.insert(
                    "position".to_string(),
                    super::avro_schema::position_value(
                        &event.source.connector,
                        &event.source.position,
                    ),
                );
            }
        }

        Ok(json_value)
    }

    /// The JSON an inferred (Path C) schema is built from and encoded with,
    /// from the envelope value of [`Self::envelope_value`].
    fn inferred_value(
        mut json_value: serde_json::Value,
        event: &crate::Event,
    ) -> Result<serde_json::Value, EncodingError> {
        // An inferred schema carries extensions as row fields, and the
        // position fields where the JSON rendering has them (flat in
        // `source`): the slots [`Self::envelope_value`] filled go, in the
        // record that holds the row images.
        // The CloudEvents `data` fields a DDL schema needs present: an
        // inferred schema has them only when the envelope writes them (a
        // present row image, a non-empty unchanged-column list).
        if json_value.get("specversion").is_some()
            && let Some(serde_json::Value::Object(d)) =
                json_value.get_mut("data")
        {
            for key in ["before", "after"] {
                if d.get(key).is_some_and(serde_json::Value::is_null) {
                    d.remove(key);
                }
            }
            if d.get("unchanged_columns")
                .and_then(serde_json::Value::as_array)
                .is_some_and(Vec::is_empty)
            {
                d.remove("unchanged_columns");
            }
        }
        for body in ["", "payload", "data"] {
            let target = if body.is_empty() {
                Some(&mut json_value)
            } else {
                json_value.get_mut(body)
            };
            if let Some(serde_json::Value::Object(o)) = target {
                o.remove("before_extensions");
                o.remove("after_extensions");
                if let Some(serde_json::Value::Object(source)) =
                    o.get_mut("source")
                {
                    source.remove("position");
                }
            }
        }
        if let serde_json::Value::Object(o) = &mut json_value {
            // The Avro schemas have no `transaction.split` (a DDL schema's
            // Transaction record has none either): an inferred schema must
            // not change when a transaction is delivered in pieces.
            if let Some(serde_json::Value::Object(t)) = o.get_mut("transaction")
            {
                t.remove("split");
            }
            if let Some(serde_json::Value::Object(t)) =
                o.get_mut("payload").and_then(|p| p.get_mut("transaction"))
            {
                t.remove("split");
            }
        }
        inference_json(json_value, event)
    }

    /// An encoder of events whose DDL-derived schema (Path A) is already
    /// registered, for one thread: it keeps the schema it last resolved
    /// (most events of a batch share one) and writes with writer `slot`, so
    /// encoders on several threads share neither the cache nor a writer.
    pub fn cached(&self, slot: usize) -> CachedEncoder<'_> {
        CachedEncoder {
            encoder: self,
            slot,
            key: String::with_capacity(160),
            last: None,
        }
    }

    /// Encode a CDC event with the schema it requires, under the subject
    /// of its mapping version (`<subject>-v1` / `<subject>-v2`: records of
    /// different versions never share a subject or a cached schema).
    ///
    /// An event carrying its source schema version is encoded with the
    /// DDL-derived schema of exactly that version (Path A), its row images
    /// converted from their canonical values; an event without one, or from
    /// a source the provider does not serve, with the subject's inferred
    /// schema (Path C).
    ///
    /// # Arguments
    ///
    /// * `topic` - Destination topic/stream/subject (used for SR subject naming)
    /// * `event` - The event (its rows, mapping version and schema version)
    /// * `envelope` - The event's envelope (its non-row fields are encoded
    ///   from it)
    pub async fn encode_event(
        &self,
        topic: &str,
        event: &crate::Event,
        envelope: &EnvelopeData<'_>,
    ) -> Result<Bytes, EncodingError> {
        let mapping = event.type_mapping;
        // The row images are converted from their canonical values (Path A)
        // or rebuilt from them (Path C): the envelope holds `{}` in their
        // places, never a rendering to discard.
        let json_value = Self::envelope_value(event, envelope)?;
        let connector = event.source.connector.as_str();
        let rows = row_paths(event);
        if let (Some(provider), Some(fingerprint)) = (
            self.source_schemas.as_ref(),
            event.schema_version.as_deref(),
        ) {
            let mut key = String::with_capacity(160);
            resolved_key(
                &mut key,
                topic,
                event,
                fingerprint,
                provider.mapping_id(),
            );
            let docs = docs_of(&mut key, provider.as_ref(), event);
            let cached = self.schemas.get(key.as_str());
            if let Some(prepared) = cached {
                return encode_in(&prepared, &json_value, &rows, None, &docs);
            }
            if let Some(prepared) = self
                .resolve_ddl(
                    topic,
                    event,
                    provider.as_ref(),
                    fingerprint,
                    &key,
                    &docs,
                )
                .await?
            {
                return encode_in(&prepared, &json_value, &rows, None, &docs);
            }
        }

        // The relation's full identity: Avro names carry its escaped parts,
        // so same-named tables of other databases or schemas never share a
        // name.
        let relation = crate::SourceRelationIdentity::of(&event.source);
        let (avro_ns, avro_table) = relation.avro_path();
        debug!(
            relation = %relation.canonical(),
            "no DDL schema version for the event: JSON inference (Path C)"
        );
        counter!("deltaforge_avro_encode_total", "path" => "inferred")
            .increment(1);
        let record_name =
            format!("deltaforge.{connector}.{avro_ns}.{avro_table}.Value");
        let json_value = Self::inferred_value(json_value, event)?;
        self.encode_inferred(
            &self.subject(topic, &record_name, mapping),
            &record_name,
            &json_value,
        )
        .await
    }

    /// The DDL-derived schema (Path A) of `event`, not cached under `key`
    /// (its [`resolved_key`]): looked up from the provider, registered,
    /// prepared and cached. `None` when the provider does not serve the
    /// event (then Path C).
    async fn resolve_ddl(
        &self,
        topic: &str,
        event: &crate::Event,
        provider: &dyn SourceSchemaProvider,
        fingerprint: &str,
        key: &str,
        docs: &Docs,
    ) -> Result<Option<Registered>, EncodingError> {
        let (connector, database, namespace, table) = (
            event.source.connector.as_str(),
            event.source.db.as_str(),
            event.source.namespace(),
            event.source.table.as_str(),
        );
        let identity = SchemaIdentity {
            fingerprint: fingerprint.to_string(),
            sequence: event.schema_sequence,
        };
        match provider.get_envelope_schema(
            connector, database, namespace, table, &identity,
        ) {
            EnvelopeSchemaLookup::Found(schema_json, schema) => {
                debug!(
                    relation = %crate::SourceRelationIdentity::of(&event.source).canonical(),
                    fingerprint = %identity.fingerprint,
                    "using DDL-derived Avro schema (Path A)"
                );
                counter!("deltaforge_avro_encode_total", "path" => "ddl")
                    .increment(1);
                let mapping = event.type_mapping;
                // Typed JSON columns: the schema with their documents.
                let (schema_json, schema) =
                    match doc_rows::with_documents(&schema_json, docs)? {
                        Some(typed) => {
                            let parsed = Arc::new(parse_schema(&typed)?);
                            (typed, parsed)
                        }
                        None => (schema_json, schema),
                    };
                // The sink's envelope: the native schema in its shape.
                let (schema_json, schema) = match self.envelope {
                    EnvelopeShape::Native => (schema_json, schema),
                    shape => {
                        let wrapped = super::avro_schema::shaped_envelope(
                            &schema_json,
                            shape,
                        )?;
                        let parsed = Arc::new(parse_schema(&wrapped)?);
                        (wrapped, parsed)
                    }
                };
                let (schema_json, hash) =
                    with_mapping_attr(&schema_json, mapping)?;
                let record = schema.name().map_or_else(
                    || "deltaforge.Event".to_string(),
                    |n| n.fullname(None),
                );
                // The provider's parsed schema is the registered one but for
                // the top-level mapping attribute, which encoding never
                // reads: it is compiled, not parsed again.
                let (prepared, bytes) = self
                    .prepare(
                        &self.subject(topic, &record, mapping),
                        &schema_json,
                        Some(&hash),
                        Some(schema),
                    )
                    .await?;
                Ok(Some(self.cache(key, prepared, bytes)))
            }
            EnvelopeSchemaLookup::Unavailable(reason) => {
                Err(EncodingError::SchemaUnavailable(format!(
                    "{connector} {database}.{namespace}.{table}: {reason}"
                )))
            }
            EnvelopeSchemaLookup::Conflict(reason) => {
                Err(EncodingError::SchemaConflict(format!(
                    "{connector} {database}.{namespace}.{table}: {reason}"
                )))
            }
            EnvelopeSchemaLookup::Absent => Ok(None),
        }
    }

    /// Resolve, before a batch is encoded in order, the DDL-derived schemas
    /// (Path A) its events need and the cache lacks, several at a time: the
    /// first event of each of many tables waits for its registry round trip
    /// together with the others, not after them. `items` are the batch's
    /// row events with their destinations (topic, subject, stream or URL).
    ///
    /// The misses of one subject resolve one after the other in event order
    /// (registration order decides a subject's versions and compatibility
    /// checks): with `topic_name` every table of a destination shares one
    /// subject, so its misses stay in order; with the record-name
    /// strategies each table has its own and tables resolve concurrently.
    /// At most [`registry_requests`] tables resolve at once, and the
    /// registry permits bound the requests in flight across the process.
    ///
    /// Nothing is returned: what resolves is cached, and a failure is
    /// dropped, so encoding the batch in order meets the same miss and gives
    /// its error exactly as without this step.
    pub async fn resolve_ahead<'e, D>(
        &self,
        items: impl IntoIterator<Item = (D, &'e crate::Event)>,
    ) where
        D: AsRef<str>,
    {
        use futures::StreamExt;
        let Some(provider) = self.source_schemas.as_deref() else {
            return;
        };
        let mut groups: Vec<Vec<(D, &crate::Event, String, Docs)>> = Vec::new();
        let mut group_of: HashMap<String, usize> = HashMap::new();
        let mut seen = std::collections::HashSet::new();
        for (dest, event) in items {
            let Some(fingerprint) = event.schema_version.as_deref() else {
                continue;
            };
            if event.ddl.is_some() {
                continue;
            }
            let mut key = String::with_capacity(160);
            resolved_key(
                &mut key,
                dest.as_ref(),
                event,
                fingerprint,
                provider.mapping_id(),
            );
            let docs = docs_of(&mut key, provider, event);
            if self.schemas.get(&key).is_some() || !seen.insert(key.clone()) {
                continue;
            }
            // Misses that may share a subject share a group.
            let group = match self.strategy {
                SubjectStrategy::TopicName => format!("T{}", dest.as_ref()),
                _ => format!(
                    "R{}:{}{}",
                    dest.as_ref().len(),
                    dest.as_ref(),
                    crate::SourceRelationIdentity::of(&event.source)
                        .canonical()
                ),
            };
            let i = *group_of.entry(group).or_insert_with(|| {
                groups.push(Vec::new());
                groups.len() - 1
            });
            groups[i].push((dest, event, key, docs));
        }
        futures::stream::iter(groups)
            .for_each_concurrent(
                Some(registry_requests() as usize),
                |group| async move {
                    for (dest, event, key, docs) in group {
                        let fingerprint =
                            event.schema_version.as_deref().expect("checked");
                        let _ = self
                            .resolve_ddl(
                                dest.as_ref(),
                                event,
                                provider,
                                fingerprint,
                                &key,
                                &docs,
                            )
                            .await;
                    }
                },
            )
            .await;
    }

    /// Encode a DDL event as the explicit DDL record (see
    /// [`super::avro_schema::build_ddl_schema`]) under the topic's DDL
    /// subject ([`ddl_subject`]), whatever the sink's envelope. A DDL event
    /// never enters row-schema inference and is never encoded with a row
    /// schema; the record stays on `topic`, identified by its schema ID.
    pub async fn encode_ddl(
        &self,
        topic: &str,
        event: &crate::Event,
    ) -> Result<Bytes, EncodingError> {
        use super::avro_schema::{DDL_MAPPING_VERSION, build_ddl_schema};
        let Some(ddl) = event.ddl.as_ref() else {
            return Err(EncodingError::Avro("not a DDL event".into()));
        };
        let connector = event.source.connector.as_str();
        let cached = self.ddl_schemas.read().get(connector).cloned();
        let (schema_json, hash) = match cached {
            Some(c) => c,
            None => {
                let (json, _) = build_ddl_schema(connector)?;
                let hash = canonical_schema_hash(&json)?;
                self.ddl_schemas.write().insert(
                    connector.to_string(),
                    (json.clone(), hash.clone()),
                );
                (json, hash)
            }
        };
        let record = serde_json::json!({
            "mapping_version": DDL_MAPPING_VERSION,
            "ddl": ddl,
            "source": event.source,
            "op": event.op.as_str(),
            "ts_ms": event.ts_ms,
            "event_id": event.event_id.map(|id| id.to_string()),
            "tenant_id": event.tenant_id,
            "transaction": event.transaction,
        });
        let subject = ddl_subject(topic);
        // The mapping version is also bound by the versioned subject, the
        // record's `mapping_version` field and the canonical schema hash, so
        // while it is a compile-time constant this component is defensive
        // domain separation (dropping it is an equivalent mutant). Should
        // several DDL versions become selectable in one process, add a
        // mixed-version regression that fails without it.
        let key = (subject, hash, DDL_MAPPING_VERSION);
        let cached = self.ddl.read().get(&key).cloned();
        let prepared = match cached {
            Some(r) => r,
            None => {
                let r =
                    self.register(&key.0, &schema_json, Some(&key.1)).await?;
                self.ddl.write().insert(key, r.clone());
                r
            }
        };
        counter!("deltaforge_avro_encode_total", "path" => "ddl_event")
            .increment(1);
        encode_with(&prepared, &record, &[])
    }

    /// Path C: widen the inferred schema of `(subject, record_name)` to
    /// hold `json_value`, register it, and encode the value with it.
    ///
    /// Inferred events carry no schema identity: an event replayed after the
    /// schema widened is encoded, exactly, with the current (newer,
    /// backward-compatible) schema and its ID, not the one it was first
    /// encoded with. Exact schema-identity replay for inferred events is a
    /// canonical-typing follow-up.
    async fn encode_inferred(
        &self,
        subject: &str,
        record_name: &str,
        json_value: &serde_json::Value,
    ) -> Result<Bytes, EncodingError> {
        let serde_json::Value::Object(map) = json_value else {
            return Err(EncodingError::Avro(
                "an inferred Avro schema needs a JSON object".into(),
            ));
        };
        let key = (subject.to_string(), record_name.to_string());
        if !self.inferred.read().contains_key(&key) {
            // Resume from the subject's latest schema so a restart widens it
            // instead of registering a narrower one.
            let seed =
                match self.registry.latest_schema(subject, self.auth()).await {
                    Ok(Some(latest)) => match self.format {
                        Format::Avro => Inferred::seeded(record_name, &latest),
                        // Generated from the inferred schema: read back to
                        // it (a schema of another shape starts afresh, and
                        // its registration then fails closed).
                        Format::Protobuf => {
                            super::proto_schema::parse(&latest).ok().and_then(
                                |f| Inferred::seeded_proto(record_name, &f),
                            )
                        }
                    },
                    Ok(None) => None,
                    Err(e) => {
                        counter!(
                            "deltaforge_avro_encode_failure_total",
                            "reason" => "sr_unavailable"
                        )
                        .increment(1);
                        return Err(e);
                    }
                };
            let shape = seed.unwrap_or_else(|| Inferred::new(record_name));
            let state = inferred_state(shape)?;
            self.inferred.write().entry(key.clone()).or_insert(state);
        }
        let (schema_json, hash) = {
            let mut states = self.inferred.write();
            let state = states.get_mut(&key).expect("inserted above");
            if !state.shape.covers(map) {
                let mut shape = state.shape.clone();
                shape.absorb(map);
                *state = inferred_state(shape)?;
            }
            (state.schema_json.clone(), state.hash.clone())
        };
        let prepared =
            self.register(subject, &schema_json, Some(&hash)).await?;
        encode_with(&prepared, json_value, &[])
    }

    /// Register a schema and prepare it, cached per subject and canonical
    /// hash.
    async fn register(
        &self,
        subject: &str,
        schema_json: &str,
        hash: Option<&str>,
    ) -> Result<Registered, EncodingError> {
        let hash = match hash {
            Some(h) => h.to_string(),
            None => canonical_schema_hash(schema_json)?,
        };
        let key = prepared_key(subject, &hash);
        if let Some(prepared) = self.schemas.get(&key) {
            return Ok(prepared);
        }
        let (prepared, bytes) = self
            .prepare(subject, schema_json, Some(&hash), None)
            .await?;
        Ok(self.cache(&key, prepared, bytes))
    }

    /// Register a schema (its ID cached per subject and canonical hash) and
    /// prepare it, uncached: the prepared schema and its estimated bytes. A
    /// DDL-derived schema (`parsed`, already parsed) is encoded from its
    /// plan alone; any other is parsed here and keeps apache-avro writers.
    async fn prepare(
        &self,
        subject: &str,
        schema_json: &str,
        hash: Option<&str>,
        parsed: Option<Arc<AvroSchema>>,
    ) -> Result<(Registered, u64), EncodingError> {
        if self.format == Format::Protobuf {
            let schema = match parsed {
                Some(s) => s,
                None => Arc::new(parse_schema(schema_json)?),
            };
            return self.prepare_proto(subject, &schema).await;
        }
        let hash = match hash {
            Some(h) => h.to_string(),
            None => canonical_schema_hash(schema_json)?,
        };
        let writers = parsed.is_none();
        let schema = match parsed {
            Some(s) => s,
            None => Arc::new(parse_schema(schema_json)?),
        };
        let id = match self.registry.get_cached(subject, &hash) {
            Some(id) => id,
            None => match self
                .registry
                .register_hashed(subject, schema_json, &hash, self.auth())
                .await
            {
                Ok(result) => {
                    counter!("deltaforge_avro_schema_registrations_total")
                        .increment(1);
                    result
                }
                Err(e) => {
                    counter!(
                        "deltaforge_avro_encode_failure_total",
                        "reason" => "sr_unavailable"
                    )
                    .increment(1);
                    return Err(e);
                }
            },
        };
        Prepared::new(
            id,
            schema,
            schema_json.len(),
            self.schemas.budget().clone(),
            writers,
        )
    }
}

impl AvroEncoder {
    /// The Protobuf schema of `schema` under `subject`, numbered after the
    /// subject's registered schemas, registered, and prepared.
    async fn prepare_proto(
        &self,
        subject: &str,
        schema: &AvroSchema,
    ) -> Result<(Registered, u64), EncodingError> {
        use super::proto_schema::{generate, parse};
        let unavailable = |e: EncodingError| {
            counter!(
                "deltaforge_avro_encode_failure_total",
                "reason" => "sr_unavailable"
            )
            .increment(1);
            e
        };
        let not_ours = |e: EncodingError| {
            EncodingError::SchemaRegistry(format!(
                "subject {subject}: a registered schema is not a Protobuf \
                 schema DeltaForge wrote, so its field numbers cannot be \
                 kept: {e}"
            ))
        };
        let mut prior = Vec::new();
        if let Some(text) = self
            .registry
            .latest_schema(subject, self.auth())
            .await
            .map_err(unavailable)?
        {
            prior.push(parse(&text).map_err(not_ours)?);
        }
        let mut generated = generate(schema, &prior)?;
        if generated.needs_history {
            let all = self
                .registry
                .all_schemas(subject, self.auth())
                .await
                .map_err(unavailable)?;
            prior = all
                .iter()
                .map(|t| parse(t).map_err(not_ours))
                .collect::<Result<_, _>>()?;
            generated = generate(schema, &prior)?;
        }
        let text = generated.file.render();
        let hash = proto_hash(&text);
        let id = match self.registry.get_cached(subject, &hash) {
            Some(id) => id,
            None => {
                let id = self
                    .registry
                    .register_typed(
                        subject,
                        &text,
                        &hash,
                        self.auth(),
                        Format::Protobuf,
                    )
                    .await
                    .map_err(unavailable)?;
                counter!("deltaforge_avro_schema_registrations_total")
                    .increment(1);
                id
            }
        };
        Prepared::new_proto(id, schema, generated.wire, text.len())
    }
}

fn inferred_state(shape: Inferred) -> Result<InferredState, EncodingError> {
    let schema_json = shape.schema_json();
    let hash = canonical_schema_hash(&schema_json)?;
    Ok(InferredState {
        shape,
        schema_json,
        hash,
    })
}

/// Encodes events whose schema is registered without waiting (see
/// [`AvroEncoder::cached`]).
pub struct CachedEncoder<'a> {
    encoder: &'a AvroEncoder,
    slot: usize,
    key: String,
    last: Option<(String, Registered)>,
}

impl CachedEncoder<'_> {
    /// Encode `event`, or `None` when its DDL-derived schema is not
    /// registered yet (the event is encoded by [`AvroEncoder::encode_event`],
    /// which registers or infers it): the bytes and errors that path gives.
    pub fn encode(
        &mut self,
        topic: &str,
        event: &crate::Event,
        envelope: &EnvelopeData<'_>,
    ) -> Option<Result<Bytes, EncodingError>> {
        let provider = self.encoder.source_schemas.as_ref()?;
        let fingerprint = event.schema_version.as_deref()?;
        self.key.clear();
        resolved_key(
            &mut self.key,
            topic,
            event,
            fingerprint,
            provider.mapping_id(),
        );
        let docs = docs_of(&mut self.key, provider.as_ref(), event);
        let prepared = match &self.last {
            Some((key, prepared)) if *key == self.key => Arc::clone(prepared),
            _ => {
                let prepared = self.encoder.schemas.get(self.key.as_str())?;
                self.last = Some((self.key.clone(), Arc::clone(&prepared)));
                prepared
            }
        };
        Some(AvroEncoder::envelope_value(event, envelope).and_then(|v| {
            encode_in(&prepared, &v, &row_paths(event), Some(self.slot), &docs)
        }))
    }
}

/// Convert `json_value` exactly to the prepared schema and frame it in the
/// Confluent wire format: `[0x00][schema_id:4][avro_payload]`.
fn encode_with(
    prepared: &Prepared,
    json_value: &serde_json::Value,
    rows: &[(&str, &CanonicalRow)],
) -> Result<Bytes, EncodingError> {
    encode_in(prepared, json_value, rows, None, &[])
}

/// [`encode_with`] with writer `slot` (any free writer when `None`).
/// A value that does not fit its generated Protobuf field (`what`: `a
/// date`): a conversion failure, as an Avro value that does not fit.
fn proto_mismatch(what: &'static str) -> EncodingError {
    EncodingError::Conversion(super::ConversionFailure {
        column: String::new(),
        source_type: what.to_string(),
        target_type: "Protobuf".to_string(),
        reason: "the value does not fit the generated Protobuf field",
    })
}

fn encode_in(
    prepared: &Prepared,
    json_value: &serde_json::Value,
    rows: &[(&str, &CanonicalRow)],
    slot: Option<usize>,
    docs: &[(String, Arc<crate::doc_schema::PromotedDoc>)],
) -> Result<Bytes, EncodingError> {
    let mismatch = |e| {
        counter!(
            "deltaforge_avro_encode_failure_total",
            "reason" => "schema_mismatch"
        )
        .increment(1);
        e
    };
    let cx = Cx::root(rows).with_docs(docs);
    if let Some(wire) = &prepared.proto {
        // The wire-format header: magic, schema ID, and the message indexes
        // `[0]` (the envelope is the file's first message) as one zero byte.
        let mut header = [0u8; 6];
        header[1..5].copy_from_slice(&prepared.id.to_be_bytes());
        let mut out = ProtoOut::with_prefix(&header, wire);
        convert(json_value, &prepared.plan, &cx, &mut out).map_err(mismatch)?;
        return out
            .finish()
            .map(Bytes::from)
            .map_err(|what| mismatch(proto_mismatch(what)));
    }
    let Some(writers) = &prepared.writers else {
        // Written directly: the wire-format header, then the datum.
        let mut header = [0u8; 5];
        header[1..].copy_from_slice(&prepared.id.to_be_bytes());
        let mut out = BytesOut::with_prefix(&header);
        convert(json_value, &prepared.plan, &cx, &mut out).map_err(mismatch)?;
        return Ok(Bytes::from(out.into_vec()));
    };
    let mut out = ValueOut::default();
    convert(json_value, &prepared.plan, &cx, &mut out).map_err(mismatch)?;
    let avro_value = out
        .finish()
        .ok_or_else(|| EncodingError::Avro("no value converted".into()))?;
    let mut out = Vec::with_capacity(256);
    writers
        .writer(slot.unwrap_or(0))
        .write_value_ref(&avro_value, &mut out)
        .map_err(|e| {
            // A failed validation names the reason only: never the value.
            let e = match e {
                apache_avro::Error::ValidationWithReason { .. } => {
                    apache_avro::Error::Validation
                }
                e => e,
            };
            EncodingError::Avro(format!("Avro encoding failed: {e}"))
        })?;
    // The writer's single-object header becomes the wire-format prefix.
    out.drain(..SINGLE_OBJECT_HEADER - 5);
    out[0] = 0x00;
    out[1..5].copy_from_slice(&prepared.id.to_be_bytes());
    Ok(Bytes::from(out))
}

// =============================================================================
// JSON → Avro value conversion
// =============================================================================

/// Convert a JSON value to an Avro value of `schema`.
///
/// Every conversion is exact. A value the target type cannot represent
/// exactly (out of range, the wrong kind, a lost fraction, an undecodable
/// text, an epoch number of undeclared unit, an unsupported target type)
/// fails before any record exists, with a [`ConversionFailure`] naming the
/// field, its source type (`deltaforge.source_type` on the field, else the
/// JSON kind) and the target type, never the value. Nothing is substituted,
/// rounded, truncated or defaulted.
///
/// In tests every conversion also writes the Avro binary encoding directly
/// and checks it against apache-avro's encoding of the value (see
/// [`differential`]).
#[cfg(test)]
fn json_to_avro(
    json: &serde_json::Value,
    schema: &AvroSchema,
) -> Result<AvroValue, EncodingError> {
    json_to_avro_rows(json, schema, &[])
}

/// [`json_to_avro`], with the event's row images (by envelope path)
/// converted from their canonical values wherever the schema has a row
/// image record.
#[cfg(test)]
fn json_to_avro_rows(
    json: &serde_json::Value,
    schema: &AvroSchema,
    rows: &[(&str, &CanonicalRow)],
) -> Result<AvroValue, EncodingError> {
    differential::convert(json, schema, rows)
}

/// The envelope paths of an event's row images, for every envelope.
fn row_paths(event: &crate::Event) -> Vec<(&'static str, &CanonicalRow)> {
    let mut rows = Vec::new();
    if let Some(b) = &event.before {
        rows.extend([("before", b), ("payload.before", b), ("data.before", b)]);
    }
    if let Some(a) = &event.after {
        rows.extend([("after", a), ("payload.after", a), ("data.after", a)]);
    }
    rows
}

/// The JSON an inferred (Path C) schema is built from and encoded with:
/// the envelope with each row image as exact JSON (integers as numbers,
/// JSON columns and documents as their canonical text). An unchanged TOAST
/// value has no value to infer from: a conversion failure.
fn inference_json(
    mut envelope: serde_json::Value,
    event: &crate::Event,
) -> Result<serde_json::Value, EncodingError> {
    use crate::canonical::view::value_view;
    use crate::canonical::{CanonicalValue, DbValue};
    let row_json = |image: &str,
                    row: &CanonicalRow|
     -> Result<serde_json::Value, EncodingError> {
        let mut m = serde_json::Map::new();
        for (name, v) in row.iter() {
            let j = match v {
                CanonicalValue::Unchanged => {
                    return Err(EncodingError::Conversion(
                        super::ConversionFailure {
                            column: format!("{image}.{name}"),
                            source_type: "unchanged TOAST".into(),
                            target_type: "Avro (inferred)".into(),
                            reason: "PostgreSQL did not send the value",
                        },
                    ));
                }
                CanonicalValue::Db(DbValue::Json(j)) => {
                    serde_json::Value::String(j.as_str().to_string())
                }
                CanonicalValue::Document(d) => {
                    serde_json::Value::String(d.canonical_text())
                }
                other => value_view(other, event.type_mapping)
                    .expect("not unchanged"),
            };
            m.insert(name.to_string(), j);
        }
        for (name, d) in row.extensions() {
            if m.contains_key(name) {
                return Err(EncodingError::Conversion(
                    super::ConversionFailure {
                        column: format!("{image}.{name}"),
                        source_type: "processor extension".into(),
                        target_type: "Avro (inferred)".into(),
                        reason: "an extension has a column's name",
                    },
                ));
            }
            m.insert(
                name.clone(),
                serde_json::Value::String(d.canonical_text()),
            );
        }
        Ok(serde_json::Value::Object(m))
    };
    for (path, row) in row_paths(event) {
        let (parent, image) = match path.split_once('.') {
            Some((p, i)) => (Some(p), i),
            None => (None, path),
        };
        let target = match parent {
            Some(p) => envelope.get_mut(p),
            None => Some(&mut envelope),
        };
        if let Some(serde_json::Value::Object(obj)) = target
            && obj.contains_key(image)
        {
            obj.insert(image.to_string(), row_json(image, row)?);
        }
    }
    Ok(envelope)
}

/// `schema_json` with `deltaforge.type_mapping` on its top-level record,
/// and that schema's canonical hash.
fn with_mapping_attr(
    schema_json: &str,
    mapping: crate::TypeMapping,
) -> Result<(String, String), EncodingError> {
    let mut v: serde_json::Value = serde_json::from_str(schema_json)
        .map_err(|e| EncodingError::Avro(format!("schema JSON: {e}")))?;
    if let serde_json::Value::Object(o) = &mut v {
        o.insert("deltaforge.type_mapping".into(), mapping.as_str().into());
    }
    let json = v.to_string();
    let hash = canonical_value_hash(&v, json.len());
    Ok((json, hash))
}

/// Where a conversion is: the field path and the field's declared source
/// type. The path is a chain of borrowed steps, written out only for a
/// failure (or to find a row image).
struct Cx<'a> {
    /// The enclosing context; `None` at the root.
    parent: Option<&'a Cx<'a>>,
    step: Step<'a>,
    source: Option<&'a str>,
    /// The event's canonical row images by envelope path (`after`,
    /// `payload.after`, ...): converted from their values, never from JSON.
    rows: &'a [(&'a str, &'a CanonicalRow)],
    /// The promoted document schemas of the event's typed JSON columns.
    docs: &'a [(String, Arc<crate::doc_schema::PromotedDoc>)],
}

/// One step of a field path.
#[derive(Clone, Copy)]
enum Step<'a> {
    Root,
    Field(&'a str),
    Item,
}

impl<'a> Cx<'a> {
    fn root(rows: &'a [(&'a str, &'a CanonicalRow)]) -> Self {
        Cx {
            parent: None,
            step: Step::Root,
            source: None,
            rows,
            docs: &[],
        }
    }

    /// This root with the event's typed JSON columns' documents.
    fn with_docs(
        self,
        docs: &'a [(String, Arc<crate::doc_schema::PromotedDoc>)],
    ) -> Self {
        Cx { docs, ..self }
    }

    /// The promoted document of the column this context is at.
    fn doc(&self) -> Option<&crate::doc_schema::PromotedDoc> {
        let Step::Field(name) = self.step else {
            return None;
        };
        self.docs
            .iter()
            .find(|(c, _)| c == name)
            .map(|(_, d)| d.as_ref())
    }

    /// The field path (`after.id`, `tags[]`).
    fn path(&self) -> String {
        let mut out = String::new();
        self.write_path(&mut out);
        out
    }

    fn write_path(&self, out: &mut String) {
        if let Some(p) = self.parent {
            p.write_path(out);
        }
        match self.step {
            Step::Root => {}
            Step::Field(name) => {
                if !out.is_empty() {
                    out.push('.');
                }
                out.push_str(name);
            }
            Step::Item => out.push_str("[]"),
        }
    }

    /// Whether the field path is exactly `path` (written out by
    /// [`Self::path`]), without writing it.
    fn path_is(&self, path: &str) -> bool {
        match (self.step, self.parent) {
            (Step::Root, _) | (_, None) => path.is_empty(),
            (Step::Item, Some(p)) => {
                path.strip_suffix("[]").is_some_and(|rest| p.path_is(rest))
            }
            (Step::Field(name), Some(p)) => match path.strip_suffix(name) {
                None => false,
                Some("") => p.path_is(""),
                Some(rest) => rest.strip_suffix('.').is_some_and(|r| {
                    // An empty parent path writes no separator.
                    !r.is_empty() && p.path_is(r)
                }),
            },
        }
    }

    fn row(&self) -> Option<&CanonicalRow> {
        self.rows
            .iter()
            .find(|(p, _)| self.path_is(p))
            .map(|(_, r)| *r)
    }

    fn field<'b>(&'b self, name: &'b str, source: Option<&'b str>) -> Cx<'b> {
        Cx {
            rows: self.rows,
            docs: self.docs,
            parent: Some(self),
            step: Step::Field(name),
            source,
        }
    }

    fn item(&self) -> Cx<'_> {
        Cx {
            rows: self.rows,
            docs: self.docs,
            parent: Some(self),
            step: Step::Item,
            source: self.source,
        }
    }

    fn fail(
        &self,
        json: &serde_json::Value,
        target: &str,
        reason: &'static str,
    ) -> EncodingError {
        EncodingError::Conversion(super::ConversionFailure {
            column: self.path(),
            source_type: self
                .source
                .map(str::to_string)
                .unwrap_or_else(|| format!("JSON {}", json_kind(json))),
            target_type: format!("Avro {target}"),
            reason,
        })
    }

    /// Whether the field's source type starts with `prefix` (ASCII case
    /// insensitive).
    fn source_is(&self, prefixes: &[&str]) -> bool {
        self.source.is_some_and(|s| {
            prefixes.iter().any(|p| {
                s.len() >= p.len()
                    && s.as_bytes()[..p.len()]
                        .eq_ignore_ascii_case(p.as_bytes())
            })
        })
    }
}

const MICROS_PER_DAY: i64 = 86_400_000_000;

/// The record a back reference names (alive while its plan is).
fn back(r: &std::sync::Weak<RecordPlan>) -> Plan {
    Plan::Record(r.upgrade().expect("a back reference's record is alive"))
}

fn convert<O: Out>(
    json: &serde_json::Value,
    plan: &Plan,
    cx: &Cx<'_>,
    out: &mut O,
) -> Result<(), EncodingError> {
    use serde_json::Value as J;
    match (plan, json) {
        (Plan::Null, J::Null) => out.null(),
        (Plan::Union(u), _) => return convert_union(json, u, cx, out),
        (Plan::Ref(target), _) => return convert(json, target, cx, out),
        (Plan::Back(r), _) => return convert(json, &back(r), cx, out),
        (Plan::Unresolved, _) => {
            return Err(cx.fail(
                json,
                "named type",
                "unresolved named reference",
            ));
        }
        // A row image the event carries canonically.
        (Plan::Record(r), _) if r.row_image && cx.row().is_some() => {
            return canonical_rows::convert_row(
                cx.row().expect("checked"),
                r,
                cx,
                out,
            );
        }
        (_, J::Null) => {
            return Err(cx.fail(
                json,
                plan.kind(),
                "null for a non-nullable field",
            ));
        }

        (Plan::Boolean, J::Bool(b)) => out.boolean(*b),
        (Plan::Int, J::Number(n)) => {
            out.int(n.as_i64().and_then(|v| i32::try_from(v).ok()).ok_or_else(
                || {
                    cx.fail(
                        json,
                        "int",
                        "not an integer in the signed 32-bit range",
                    )
                },
            )?)
        }
        (Plan::Long, J::Number(n)) => {
            out.long(n.as_i64().ok_or_else(|| {
                cx.fail(
                    json,
                    "long",
                    "not an integer in the signed 64-bit range",
                )
            })?)
        }
        (Plan::Float, J::Number(n)) => out.float(
            exact_f64(n)
                .filter(|f| (*f as f32) as f64 == *f)
                .map(|f| f as f32)
                .ok_or_else(|| {
                    cx.fail(
                        json,
                        "float",
                        "not exactly representable as a 32-bit float",
                    )
                })?,
        ),
        (Plan::Double, J::Number(n)) => {
            out.double(exact_f64(n).ok_or_else(|| {
                cx.fail(
                    json,
                    "double",
                    "not exactly representable as a 64-bit float",
                )
            })?)
        }

        (Plan::String, _) => out.string(&convert_string(json, cx)?),
        (Plan::Uuid, J::String(s)) => out.string(s),
        (Plan::Bytes, _) => out.bytes(&convert_bytes(json, cx, "bytes")?),
        (Plan::Fixed(size), _) => {
            let b = convert_bytes(json, cx, "fixed")?;
            if b.len() != *size {
                return Err(cx.fail(
                    json,
                    "fixed",
                    "byte length differs from the fixed size",
                ));
            }
            out.fixed(&b)
        }
        (Plan::Enum(symbols), J::String(s)) => {
            let i =
                symbols.iter().position(|x| **x == **s).ok_or_else(|| {
                    cx.fail(json, "enum", "not a symbol of the enum")
                })?;
            out.enum_symbol(i as u32, s)
        }

        (Plan::Date, J::Number(n)) => out.date(
            n.as_i64().and_then(|v| i32::try_from(v).ok()).ok_or_else(
                || cx.fail(json, "date", "not a day count in the 32-bit range"),
            )?,
        ),
        (Plan::Date, J::String(s)) => out.date(
            parse_date(s)
                .and_then(|d| i32::try_from(d).ok())
                .ok_or_else(|| {
                    cx.fail(json, "date", "not a calendar date (YYYY-MM-DD)")
                })?,
        ),
        (Plan::TimeMillis, J::String(s)) => out.time_millis(
            parse_time_of_day(s)
                .filter(|us| us % 1_000 == 0)
                .map(|us| (us / 1_000) as i32)
                .ok_or_else(|| {
                    cx.fail(
                        json,
                        "time-millis",
                        "not a time of day with at most millisecond precision",
                    )
                })?,
        ),
        (Plan::TimeMicros, J::String(s)) => {
            out.time_micros(parse_time_of_day(s).ok_or_else(|| {
                cx.fail(
                    json,
                    "time-micros",
                    "not a time of day with at most microsecond precision",
                )
            })?)
        }
        (Plan::TimeMillis, J::Number(n)) => out.time_millis(
            n.as_i64()
                .filter(|v| (0..86_400_000).contains(v))
                .map(|v| v as i32)
                .ok_or_else(|| {
                    cx.fail(
                        json,
                        "time-millis",
                        "not a time of day in milliseconds",
                    )
                })?,
        ),
        (Plan::TimeMicros, J::Number(n)) => out.time_micros(
            n.as_i64()
                .filter(|v| (0..MICROS_PER_DAY).contains(v))
                .ok_or_else(|| {
                    cx.fail(
                        json,
                        "time-micros",
                        "not a time of day in microseconds",
                    )
                })?,
        ),
        // An epoch number is accepted only where the source declares its
        // unit: MySQL TIMESTAMP values are epoch microseconds.
        (Plan::TimestampMicros, J::Number(n))
            if cx.source_is(&["timestamp"]) =>
        {
            out.timestamp_micros(n.as_i64().ok_or_else(|| {
                cx.fail(
                    json,
                    "timestamp-micros",
                    "not an integer in the signed 64-bit range",
                )
            })?)
        }
        (Plan::TimestampMillis | Plan::TimestampMicros, J::Number(_)) => {
            return Err(cx.fail(
                json,
                plan.kind(),
                "an epoch number whose unit the source does not declare",
            ));
        }
        (Plan::TimestampMillis, J::String(s)) => out.timestamp_millis(
            parse_instant_micros(s)
                .filter(|us| us % 1_000 == 0)
                .map(|us| us / 1_000)
                .ok_or_else(|| {
                    cx.fail(
                        json,
                        "timestamp-millis",
                        "not a date-time with at most millisecond precision",
                    )
                })?,
        ),
        (Plan::TimestampMicros, J::String(s)) => {
            out.timestamp_micros(parse_instant_micros(s).ok_or_else(|| {
                cx.fail(
                    json,
                    "timestamp-micros",
                    "not a date-time with at most microsecond precision",
                )
            })?)
        }
        (Plan::LocalTimestampMillis, J::String(s)) => out
            .local_timestamp_millis(
                parse_local_micros(s)
                    .filter(|us| us % 1_000 == 0)
                    .map(|us| us / 1_000)
                    .ok_or_else(|| {
                        cx.fail(
                        json,
                        "local-timestamp-millis",
                        "not a date-time with at most millisecond precision",
                    )
                    })?,
            ),
        (Plan::LocalTimestampMicros, J::String(s)) => out
            .local_timestamp_micros(parse_local_micros(s).ok_or_else(
                || {
                    cx.fail(
                        json,
                        "local-timestamp-micros",
                        "not a date-time with at most microsecond precision",
                    )
                },
            )?),

        (Plan::Record(r), J::Object(map)) => {
            // A row image (fields carrying their source column type) or a
            // strict record (a DDL payload) must represent every input
            // field: an unknown one fails before any record exists, never
            // dropped.
            if r.strict
                && let Some((k, v)) = map.iter().find(|(k, _)| !r.defines(k))
            {
                return Err(cx.field(k, None).fail(
                    v,
                    "record",
                    "a column the event's schema version does not define",
                ));
            }
            out.record_begin(r.fields.len());
            for field in r.fields.iter() {
                let value = map.get(&*field.name).unwrap_or(&J::Null);
                out.field(&field.name);
                convert(
                    value,
                    &field.plan,
                    &cx.field(&field.name, field.source.as_deref()),
                    out,
                )?;
            }
            out.record_end()
        }
        (Plan::Array(item), J::Array(items)) => {
            let item_cx = cx.item();
            out.array_begin(items.len());
            for v in items {
                convert(v, item, &item_cx, out)?;
            }
            out.array_end()
        }
        (Plan::Map(item), J::Object(map)) => {
            let item_cx = cx.item();
            out.map_begin(map.len());
            for (k, v) in map {
                out.map_key(k);
                convert(v, item, &item_cx, out)?;
            }
            out.map_end()
        }
        (Plan::Unsupported(kind), _) => {
            return Err(cx.fail(
                json,
                kind,
                "target type not supported by the converter",
            ));
        }
        _ => {
            return Err(cx.fail(
                json,
                plan.kind(),
                "the value's kind does not match the target type",
            ));
        }
    }
    Ok(())
}

fn convert_union<O: Out>(
    json: &serde_json::Value,
    variants: &[Plan],
    cx: &Cx<'_>,
    out: &mut O,
) -> Result<(), EncodingError> {
    // A row image the event carries canonically is present whatever its
    // JSON rendering.
    if json.is_null() && cx.row().is_none() {
        let i = variants
            .iter()
            .position(|v| matches!(v, Plan::Null))
            .ok_or_else(|| {
                cx.fail(json, "union", "null for a non-nullable field")
            })?;
        out.union_branch(i as u32);
        out.null();
        return Ok(());
    }
    let mut last = None;
    for (i, variant) in variants.iter().enumerate() {
        if matches!(variant, Plan::Null) {
            continue;
        }
        let mark = out.mark();
        out.union_branch(i as u32);
        match convert(json, variant, cx, out) {
            Ok(()) => return Ok(()),
            Err(e) => {
                out.reset(mark);
                last = Some(e);
            }
        }
    }
    Err(last.unwrap_or_else(|| {
        cx.fail(json, "union", "no branch accepts the value")
    }))
}

/// Text for a `string` field: a string as is; an integer or decimal number
/// as its exact decimal text (BIGINT UNSIGNED in string mode, numbers of
/// inferred schemas); `{"_base64"}` text that is valid UTF-8; a JSON
/// column's structured value as its JSON text. An ENUM or SET index is
/// never accepted for its label, and text bytes are never replaced.
fn convert_string<'j>(
    json: &'j serde_json::Value,
    cx: &Cx<'_>,
) -> Result<std::borrow::Cow<'j, str>, EncodingError> {
    use serde_json::Value as J;
    use std::borrow::Cow;
    let json_source = cx.source.is_none() || cx.source_is(&["json"]);
    match json {
        J::String(s) => Ok(Cow::Borrowed(s)),
        J::Number(_) if cx.source_is(&["enum", "set"]) => {
            Err(cx.fail(json, "string", "an index cannot stand for its label"))
        }
        J::Number(n) => Ok(Cow::Owned(n.to_string())),
        J::Object(m) if m.len() == 1 && m.contains_key("_base64") => {
            let bytes = m["_base64"]
                .as_str()
                .and_then(base64_decode)
                .ok_or_else(|| cx.fail(json, "string", "not valid base64"))?;
            String::from_utf8(bytes).map(Cow::Owned).map_err(|_| {
                cx.fail(json, "string", "bytes are not valid UTF-8 text")
            })
        }
        J::Bool(_) | J::Array(_) | J::Object(_) if json_source => {
            Ok(Cow::Owned(json.to_string()))
        }
        _ => {
            Err(cx.fail(json, "string", "a structured value for a text column"))
        }
    }
}

/// Bytes for a `bytes` or `fixed` field: a string's exact UTF-8 bytes or a
/// strictly decoded `{"_base64"}`. Numbers are never rendered as text.
fn convert_bytes<'j>(
    json: &'j serde_json::Value,
    cx: &Cx<'_>,
    target: &str,
) -> Result<std::borrow::Cow<'j, [u8]>, EncodingError> {
    use serde_json::Value as J;
    use std::borrow::Cow;
    match json {
        J::String(s) => Ok(Cow::Borrowed(s.as_bytes())),
        J::Object(m) if m.len() == 1 && m.contains_key("_base64") => {
            m["_base64"]
                .as_str()
                .and_then(base64_decode)
                .map(Cow::Owned)
                .ok_or_else(|| cx.fail(json, target, "not valid base64"))
        }
        _ => Err(cx.fail(json, target, "not bytes")),
    }
}

/// `n` as an `f64` when the conversion is exact.
fn exact_f64(n: &serde_json::Number) -> Option<f64> {
    if let Some(i) = n.as_i64() {
        let f = i as f64;
        return (f as i128 == i as i128).then_some(f);
    }
    if let Some(u) = n.as_u64() {
        let f = u as f64;
        return (f as u128 == u as u128 && f < 18_446_744_073_709_551_616.0)
            .then_some(f);
    }
    n.as_f64().filter(|f| f.is_finite())
}

/// Days since 1970-01-01 of a `YYYY-MM-DD` calendar date (zero and invalid
/// dates are not dates).
fn parse_date(s: &str) -> Option<i64> {
    let b = s.as_bytes();
    let shape = b.len() == 10
        && b[4] == b'-'
        && b[7] == b'-'
        && b.iter()
            .enumerate()
            .all(|(i, c)| i == 4 || i == 7 || c.is_ascii_digit());
    if !shape {
        return None;
    }
    let d = chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d").ok()?;
    let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1)?;
    Some((d - epoch).num_days())
}

/// Microseconds since midnight of `HH:MM:SS[.f{1,6}]`, a time of day
/// (`00:00:00` to `23:59:59.999999`).
fn parse_time_of_day(s: &str) -> Option<i64> {
    let (hms, frac) = match s.split_once('.') {
        Some((a, b)) => (a, Some(b)),
        None => (s, None),
    };
    let mut parts = hms.split(':');
    let (h, m, sec) = (parts.next()?, parts.next()?, parts.next()?);
    if parts.next().is_some() || h.len() != 2 || m.len() != 2 || sec.len() != 2
    {
        return None;
    }
    let digits = |x: &str| x.bytes().all(|b| b.is_ascii_digit());
    if !(digits(h) && digits(m) && digits(sec)) {
        return None;
    }
    let (h, m, sec): (i64, i64, i64) =
        (h.parse().ok()?, m.parse().ok()?, sec.parse().ok()?);
    if h > 23 || m > 59 || sec > 59 {
        return None;
    }
    let micros = match frac {
        None => 0,
        Some(f) if !f.is_empty() && f.len() <= 6 && digits(f) => {
            f.parse::<i64>().ok()? * 10_i64.pow(6 - f.len() as u32)
        }
        Some(_) => return None,
    };
    Some(((h * 60 + m) * 60 + sec) * 1_000_000 + micros)
}

/// A date-time `YYYY-MM-DD[ T]HH:MM:SS[.f{1,6}]`, split from an optional
/// UTC offset (`Z`, `+HH`, `+HH:MM`, `+HHMM`): (naive micros since the
/// epoch, offset seconds).
fn parse_date_time(s: &str) -> Option<(i64, Option<i64>)> {
    let sep = s.find([' ', 'T'])?;
    let (date, rest) = (&s[..sep], &s[sep + 1..]);
    let (time, offset) = if let Some(t) = rest.strip_suffix('Z') {
        (t, Some(0))
    } else if let Some(i) = rest.rfind(['+', '-']) {
        let (t, o) = rest.split_at(i);
        let sign = if o.starts_with('-') { -1 } else { 1 };
        let o = o[1..].replace(':', "");
        let secs = match o.len() {
            2 => o.parse::<i64>().ok()? * 3_600,
            4 => {
                o[..2].parse::<i64>().ok()? * 3_600
                    + o[2..].parse::<i64>().ok()? * 60
            }
            _ => return None,
        };
        (t, Some(sign * secs))
    } else {
        (rest, None)
    };
    let days = parse_date(date)?;
    let tod = parse_time_of_day(time)?;
    Some((days * MICROS_PER_DAY + tod, offset))
}

/// An instant in epoch microseconds. A date-time without an offset is read
/// as UTC (the `timestamp` mode of naive date-times).
fn parse_instant_micros(s: &str) -> Option<i64> {
    let (naive, offset) = parse_date_time(s)?;
    naive.checked_sub(offset.unwrap_or(0) * 1_000_000)
}

/// A local (zone-free) date-time in microseconds; an offset is refused.
fn parse_local_micros(s: &str) -> Option<i64> {
    match parse_date_time(s)? {
        (naive, None) => Some(naive),
        _ => None,
    }
}

/// The JSON kind of a value, for failures without a declared source type.
fn json_kind(v: &serde_json::Value) -> &'static str {
    match v {
        serde_json::Value::Null => "null",
        serde_json::Value::Bool(_) => "boolean",
        serde_json::Value::Number(n) if n.is_i64() || n.is_u64() => "integer",
        serde_json::Value::Number(_) => "number",
        serde_json::Value::String(_) => "string",
        serde_json::Value::Array(_) => "array",
        serde_json::Value::Object(_) => "object",
    }
}

/// Decode a base64 string. Returns None if decoding fails.
fn base64_decode(input: &str) -> Option<Vec<u8>> {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.decode(input).ok()
}

// =============================================================================
// Tests
// =============================================================================

/// The two outputs of one conversion checked against each other and against
/// apache-avro (tests only): both succeed or fail alike, apache-avro accepts
/// the value, and the directly written bytes are its encoding of the value.
#[cfg(test)]
mod differential {
    use super::*;

    /// Convert with both outputs; the value, after the checks.
    pub(super) fn convert(
        json: &serde_json::Value,
        schema: &AvroSchema,
        rows: &[(&str, &CanonicalRow)],
    ) -> Result<AvroValue, EncodingError> {
        let plan = Plan::compile(schema)?;
        let cx = Cx::root(rows);
        let mut value = ValueOut::default();
        let by_value = super::convert(json, &plan, &cx, &mut value);
        let mut bytes = BytesOut::with_prefix(&[]);
        let by_bytes = super::convert(json, &plan, &cx, &mut bytes);
        match (by_value, by_bytes) {
            (Ok(()), Ok(())) => {
                let value = value.finish().expect("one complete value");
                check(schema, &value, &bytes.into_vec());
                Ok(value)
            }
            (Err(a), Err(b)) => {
                assert_eq!(a.to_string(), b.to_string());
                Err(a)
            }
            (a, b) => panic!("the outputs disagree: {a:?} / {b:?}"),
        }
    }

    /// `bytes` is apache-avro's encoding of `value` (which it accepts). A
    /// map of several entries has no fixed order in apache-avro's value:
    /// then both encodings decode to the same value.
    pub(super) fn check(schema: &AvroSchema, value: &AvroValue, bytes: &[u8]) {
        let expected = apache_avro::to_avro_datum(schema, value.clone())
            .unwrap_or_else(|e| panic!("apache-avro refuses the value: {e}"));
        if !has_unordered_map(value) {
            assert_eq!(bytes, &expected[..], "the direct encoding differs");
            return;
        }
        let decode = |b: &[u8]| {
            apache_avro::from_avro_datum(schema, &mut &b[..], None)
                .expect("the encoding decodes")
        };
        assert_eq!(decode(bytes), decode(&expected));
    }

    fn has_unordered_map(v: &AvroValue) -> bool {
        match v {
            AvroValue::Map(m) => {
                m.len() > 1 || m.values().any(has_unordered_map)
            }
            AvroValue::Record(fields) => {
                fields.iter().any(|(_, v)| has_unordered_map(v))
            }
            AvroValue::Array(items) => items.iter().any(has_unordered_map),
            AvroValue::Union(_, v) => has_unordered_map(v),
            _ => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    struct UnavailableSchemas;

    impl SourceSchemaProvider for UnavailableSchemas {
        fn get_envelope_schema(
            &self,
            _connector: &str,
            _database: &str,
            _namespace: &str,
            _table: &str,
            _identity: &SchemaIdentity,
        ) -> EnvelopeSchemaLookup {
            EnvelopeSchemaLookup::Unavailable(
                "schema lineage not established".into(),
            )
        }

        fn mapping_id(&self) -> &str {
            "test"
        }
    }

    /// The schema the inference derives from `value` alone.
    fn derive_avro_schema(
        value: &serde_json::Value,
        _record_name: Option<&str>,
    ) -> String {
        let mut s = Inferred::new("deltaforge.Event");
        s.absorb(value.as_object().expect("an object"));
        s.schema_json()
    }

    #[tokio::test]
    async fn unavailable_source_schema_fails_retryably_without_inferring() {
        // The registry URL is unreachable: falling back to JSON inference would
        // try to register an inferred schema and fail with a registry error.
        // An unavailable source schema must instead stop before any registry
        // call, with the dedicated retryable error.
        let encoder = AvroEncoder::with_source_schemas(
            "http://127.0.0.1:1",
            SubjectStrategy::TopicName,
            None,
            None,
            Some(Arc::new(UnavailableSchemas)),
            None,
        )
        .unwrap();
        let mut event = crate::Event::new_row(
            crate::EventId::mysql_row_server(1, "t", 1, 0),
            crate::SourceInfo {
                version: "t".into(),
                connector: "mysql".into(),
                name: "p".into(),
                ts_ms: 1,
                db: "shop".into(),
                schema: None,
                table: "orders".into(),
                snapshot: None,
                position: Default::default(),
            },
            crate::Op::Create,
            None,
            Some(crate::canonical::fixture::row(json!({"id": 1}))),
            crate::TypeMapping::V2,
            1,
            1,
        );
        event.schema_version = Some("h1".into());
        event.schema_sequence = Some(1);
        let native = crate::envelope::EnvelopeType::Native.build();
        let envelope =
            native.wrap(&event, crate::NativeOpts::default()).unwrap();
        let err = encoder
            .encode_event("orders", &event, &envelope)
            .await
            .unwrap_err();
        assert!(
            matches!(err, EncodingError::SchemaUnavailable(ref m) if m.contains("lineage")),
            "{err:?}"
        );
        assert!(matches!(
            err.into_sink_error(),
            crate::SinkError::Backpressure { .. }
        ));
    }

    /// The `source.position` record an event of `connector` converts to
    /// under a DDL-derived schema (Path A), through the envelope the
    /// encoder builds.
    fn path_a_position(
        connector: &str,
        position: crate::SourcePosition,
    ) -> AvroValue {
        let event = crate::Event::new_row(
            crate::EventId::mysql_row_server(1, "t", 1, 0),
            crate::SourceInfo {
                version: "t".into(),
                connector: connector.into(),
                name: "p".into(),
                ts_ms: 1,
                db: "shop".into(),
                schema: None,
                table: "orders".into(),
                snapshot: None,
                position,
            },
            crate::Op::Create,
            None,
            Some(crate::canonical::fixture::row(json!({"id": 1}))),
            crate::TypeMapping::V2,
            1,
            1,
        );
        let native = crate::envelope::EnvelopeType::Native.build();
        let envelope =
            native.wrap(&event, crate::NativeOpts::default()).unwrap();
        let value = AvroEncoder::envelope_value(&event, &envelope).unwrap();
        let (_, schema) = super::super::avro_schema::build_envelope_schema(
            connector,
            "shop",
            "orders",
            json!({
                "type": "record",
                "name": "Value",
                "namespace": format!("deltaforge.{connector}.shop.orders"),
                "fields": [{
                    "name": "id",
                    "type": "long",
                    "deltaforge.source_type": "bigint"
                }]
            }),
        )
        .unwrap();
        let AvroValue::Record(fields) =
            json_to_avro_rows(&value, &schema, &row_paths(&event)).unwrap()
        else {
            panic!("an envelope record")
        };
        let source = fields.into_iter().find(|(n, _)| n == "source").unwrap().1;
        let AvroValue::Record(source) = source else {
            panic!("a source record")
        };
        source.into_iter().find(|(n, _)| n == "position").unwrap().1
    }

    fn present(position: AvroValue) -> Vec<(String, AvroValue)> {
        let AvroValue::Union(_, inner) = position else {
            panic!("a nullable position: {position:?}")
        };
        let AvroValue::Record(fields) = *inner else {
            panic!("a position record, not {inner:?}")
        };
        fields
    }

    #[test]
    fn a_mysql_position_is_encoded_under_a_ddl_schema() {
        // A server id above i32::MAX is a valid MySQL server_id.
        let fields = present(path_a_position(
            "mysql",
            crate::SourcePosition::mysql(
                3_000_000_000,
                Some("u:7".into()),
                Some("bin.000004".into()),
                Some(1234),
                Some(2),
            ),
        ));
        let n = |v: &str| {
            AvroValue::Union(1, Box::new(AvroValue::String(v.into())))
        };
        assert_eq!(
            fields,
            vec![
                (
                    "server_id".into(),
                    AvroValue::Union(
                        1,
                        Box::new(AvroValue::Long(3_000_000_000))
                    )
                ),
                ("file".into(), n("bin.000004")),
                (
                    "pos".into(),
                    AvroValue::Union(1, Box::new(AvroValue::Long(1234)))
                ),
                ("gtid".into(), n("u:7")),
                (
                    "row".into(),
                    AvroValue::Union(1, Box::new(AvroValue::Int(2)))
                ),
            ]
        );
    }

    #[test]
    fn a_mariadb_position_is_encoded_under_a_ddl_schema() {
        let fields = present(path_a_position(
            "mariadb",
            crate::SourcePosition::mysql(
                7,
                Some("0-7-12".into()),
                Some("mariadb-bin.000002".into()),
                Some(890),
                Some(0),
            ),
        ));
        let n = |v: &str| {
            AvroValue::Union(1, Box::new(AvroValue::String(v.into())))
        };
        assert_eq!(
            fields,
            vec![
                (
                    "server_id".into(),
                    AvroValue::Union(1, Box::new(AvroValue::Long(7)))
                ),
                ("file".into(), n("mariadb-bin.000002")),
                (
                    "pos".into(),
                    AvroValue::Union(1, Box::new(AvroValue::Long(890)))
                ),
                ("gtid".into(), n("0-7-12")),
                (
                    "row".into(),
                    AvroValue::Union(1, Box::new(AvroValue::Int(0)))
                ),
            ]
        );
    }

    #[test]
    fn a_postgres_position_is_encoded_under_a_ddl_schema() {
        let position = crate::SourcePosition {
            lsn: Some("0/16B3748".into()),
            tx_id: Some(771),
            ..Default::default()
        };
        let fields = present(path_a_position("postgresql", position));
        assert_eq!(
            fields,
            vec![
                (
                    "lsn".into(),
                    AvroValue::Union(
                        1,
                        Box::new(AvroValue::String("0/16B3748".into()))
                    )
                ),
                (
                    "tx_id".into(),
                    AvroValue::Union(1, Box::new(AvroValue::Long(771)))
                ),
                (
                    "xmin".into(),
                    AvroValue::Union(0, Box::new(AvroValue::Null))
                ),
            ]
        );
    }

    #[test]
    fn an_inferred_schema_keeps_the_position_flat_in_source() {
        let event = crate::Event::new_row(
            crate::EventId::mysql_row_server(1, "t", 1, 0),
            crate::SourceInfo {
                version: "t".into(),
                connector: "mysql".into(),
                name: "p".into(),
                ts_ms: 1,
                db: "shop".into(),
                schema: None,
                table: "orders".into(),
                snapshot: None,
                position: crate::SourcePosition::mysql(
                    7,
                    None,
                    Some("bin.000004".into()),
                    Some(1234),
                    None,
                ),
            },
            crate::Op::Create,
            None,
            Some(crate::canonical::fixture::row(json!({"id": 1}))),
            crate::TypeMapping::V2,
            1,
            1,
        );
        let native = crate::envelope::EnvelopeType::Native.build();
        let envelope =
            native.wrap(&event, crate::NativeOpts::default()).unwrap();
        let value = AvroEncoder::inferred_value(
            AvroEncoder::envelope_value(&event, &envelope).unwrap(),
            &event,
        )
        .unwrap();
        let source = value["source"].as_object().unwrap();
        assert!(!source.contains_key("position"), "{source:?}");
        assert_eq!(source["server_id"], json!(7));
        assert_eq!(source["file"], json!("bin.000004"));
        assert_eq!(source["pos"], json!(1234));
    }

    #[test]
    fn test_subject_strategy_topic_name() {
        let s = SubjectStrategy::TopicName;
        assert_eq!(s.resolve("my-topic", None), "my-topic-value");
    }

    #[test]
    fn test_subject_strategy_record_name() {
        let s = SubjectStrategy::RecordName;
        assert_eq!(
            s.resolve("my-topic", Some("com.acme.Order")),
            "com.acme.Order"
        );
        assert_eq!(s.resolve("my-topic", None), "deltaforge.Event");
    }

    #[test]
    fn test_subject_strategy_topic_record_name() {
        let s = SubjectStrategy::TopicRecordName;
        assert_eq!(
            s.resolve("my-topic", Some("com.acme.Order")),
            "my-topic-com.acme.Order"
        );
    }

    #[test]
    fn test_derive_schema_simple_object() {
        let value = json!({
            "id": 42,
            "name": "Alice",
            "active": true,
            "score": 3.15
        });
        let schema_json = derive_avro_schema(&value, None);
        // Should parse as valid Avro schema
        let schema = AvroSchema::parse_str(&schema_json);
        assert!(
            schema.is_ok(),
            "derived schema should be valid Avro: {:?}",
            schema.err()
        );
    }

    #[test]
    fn test_derive_schema_with_nested_object() {
        let value = json!({
            "id": 1,
            "source": {
                "db": "mydb",
                "table": "orders"
            }
        });
        let schema_json = derive_avro_schema(&value, None);
        let schema = AvroSchema::parse_str(&schema_json);
        assert!(
            schema.is_ok(),
            "nested schema should be valid: {:?}",
            schema.err()
        );
    }

    #[test]
    fn test_derive_schema_with_null_fields() {
        let value = json!({
            "id": 1,
            "deleted_at": null
        });
        let schema_json = derive_avro_schema(&value, None);
        let schema = AvroSchema::parse_str(&schema_json);
        assert!(
            schema.is_ok(),
            "schema with null fields should be valid: {:?}",
            schema.err()
        );
    }

    #[test]
    fn resolved_keys_differ_whenever_a_part_differs() {
        let event = |db: &str, table: &str, seq: Option<u64>| {
            let mut e = crate::Event::new_row(
                crate::EventId::mysql_row_server(1, "f", 1, 0),
                crate::SourceInfo {
                    version: "v".into(),
                    connector: "mysql".into(),
                    name: "src".into(),
                    ts_ms: 0,
                    db: db.into(),
                    schema: None,
                    table: table.into(),
                    snapshot: None,
                    position: Default::default(),
                },
                crate::Op::Create,
                None,
                Some(crate::canonical::fixture::row(json!({"id": 1}))),
                crate::TypeMapping::V2,
                0,
                1,
            );
            e.schema_sequence = seq;
            e
        };
        let key = |topic: &str, e: &crate::Event, fp: &str, m: &str| {
            let mut k = String::new();
            resolved_key(&mut k, topic, e, fp, m);
            k
        };
        let base = event("a", "b", Some(1));
        let k = key("t", &base, "fp", "m");
        assert_eq!(k, key("t", &event("a", "b", Some(1)), "fp", "m"));
        // A separator moved between parts, or any one part changed.
        for other in [
            key("t", &event("a1", "b", Some(1)), "fp", "m"),
            key("t", &event("a", "1b", Some(1)), "fp", "m"),
            key("t", &event("a:", "b", Some(1)), "fp", "m"),
            key("t", &event("a", "b", Some(11)), "fp", "m"),
            key("t", &event("a", "b", None), "fp", "m"),
            key("t2", &base, "fp", "m"),
            key("t", &base, "fp2", "m"),
            key("t", &base, "fp", "m2"),
            key("t", &event("a", "b", Some(1)), "f", "pm"),
        ] {
            assert_ne!(k, other);
        }
        let mut v1 = event("a", "b", Some(1));
        v1.type_mapping = crate::TypeMapping::V1;
        assert_ne!(k, key("t", &v1, "fp", "m"));
    }

    #[test]
    fn field_paths_match_exactly_without_being_written() {
        let root = Cx::root(&[]);
        let payload = root.field("payload", None);
        let after = payload.field("after", None);
        assert_eq!(after.path(), "payload.after");
        assert!(after.path_is("payload.after"));
        for other in [
            "after",
            "xpayload.after",
            "payload.xafter",
            "payload..after",
            ".after",
            "",
        ] {
            assert!(!after.path_is(other), "{other}");
        }
        let top = root.field("after", None);
        assert!(top.path_is("after"));
        assert!(!top.path_is("payload.after"));
        let tags = after.field("tags", Some("set('a')"));
        let item = tags.item();
        assert_eq!(item.path(), "payload.after.tags[]");
        assert!(item.path_is("payload.after.tags[]"));
        assert!(!item.path_is("payload.after.tags"));
        assert!(item.source_is(&["SET"]));
        assert!(root.path_is(""));
    }

    #[test]
    fn a_schema_adds_writers_only_while_every_writer_is_busy() {
        let schema = Arc::new(
            AvroSchema::parse_str(
                r#"{"type": "record", "name": "R", "fields": [
                    {"name": "a", "type": "long"},
                    {"name": "b", "type": ["null", "R"]}
                ]}"#,
            )
            .unwrap(),
        );
        let (prepared, _) =
            Prepared::new(1, schema, 100, Budget::new(None), true).unwrap();
        let w = prepared.writers.as_ref().unwrap();
        let count =
            |w: &Writers| w.slots.iter().filter(|s| s.get().is_some()).count();
        assert_eq!(count(w), 1);
        // Sequential encodes, from any slot, reuse the one writer.
        for slot in 0..20 {
            drop(w.writer(slot));
        }
        assert_eq!(count(w), 1);
        // Each encode that finds every writer busy adds one, up to WRITERS.
        let held: Vec<_> = (0..WRITERS).map(|s| w.writer(s)).collect();
        assert_eq!(count(w), WRITERS);
        drop(held);
    }

    #[test]
    fn extra_writers_are_charged_and_stop_at_a_full_budget_or_eviction() {
        let schema = Arc::new(
            AvroSchema::parse_str(
                r#"{"type": "record", "name": "R", "fields": [
                    {"name": "a", "type": "long"}]}"#,
            )
            .unwrap(),
        );
        let budget = Budget::new(Some(10_000_000));
        let (p, _) =
            Prepared::new(1, schema.clone(), 4000, budget.clone(), true)
                .unwrap();
        let w = p.writers.as_ref().unwrap();
        assert!(w.charge_writer());
        assert_eq!(budget.used(), w.writer_bytes);
        // Evicted: what the writers charged is returned, and no more.
        assert_eq!(p.evict(), w.writer_bytes);
        assert!(!w.charge_writer());
        let full = Budget::new(Some(0));
        let (p, _) =
            Prepared::new(1, schema, 4000, full.clone(), true).unwrap();
        let w = p.writers.as_ref().unwrap();
        assert!(!w.charge_writer());
        // Every writer busy and no room: an encode waits for the busy one
        // instead of adding one.
        let held = w.writer(0);
        std::thread::scope(|s| {
            let waiter = s.spawn(|| drop(w.writer(1)));
            std::thread::sleep(std::time::Duration::from_millis(50));
            assert!(!waiter.is_finished());
            assert!(w.slots[1].get().is_none());
            drop(held);
            waiter.join().unwrap();
        });
        assert_eq!(full.used(), 0);
    }

    #[test]
    fn a_ddl_derived_schema_keeps_its_plan_only() {
        let schema = Arc::new(
            AvroSchema::parse_str(
                r#"{"type": "record", "name": "R", "fields": [
                    {"name": "a", "type": "long"}]}"#,
            )
            .unwrap(),
        );
        let (p, bytes) =
            Prepared::new(1, schema.clone(), 60, Budget::new(None), false)
                .unwrap();
        assert!(p.writers.is_none());
        assert_eq!(p.evict(), 0);
        assert!(bytes < 1_000, "{bytes} bytes");
        let (with, with_bytes) =
            Prepared::new(1, schema, 60, Budget::new(None), true).unwrap();
        assert!(with.writers.is_some());
        assert!(with_bytes > bytes);
    }

    #[test]
    fn references_share_the_plan_they_name() {
        let schema = AvroSchema::parse_str(
            r#"{"type": "record", "name": "Envelope", "namespace": "n",
                "fields": [
                    {"name": "before", "type": ["null", {"type": "record",
                        "name": "Value", "fields": [{"name": "id", "type": "long"}]}]},
                    {"name": "after", "type": ["null", "Value"]},
                    {"name": "source", "type": {"type": "record",
                        "name": "Source", "fields": [{"name": "db", "type": "string"}]}}
                ]}"#,
        )
        .unwrap();
        let Plan::Record(env) = Plan::compile(&schema).unwrap() else {
            panic!("a record")
        };
        let branch = |i: usize| match &env.fields[i].plan {
            Plan::Union(v) => v[1].clone(),
            p => panic!("{p:?}"),
        };
        let (Plan::Record(before), Plan::Ref(after)) = (branch(0), branch(1))
        else {
            panic!("a record and a reference")
        };
        let Plan::Record(after) = *after else {
            panic!("a reference to the record")
        };
        assert!(Arc::ptr_eq(&before, &after));
        // A reference adds its box, not a second copy of the record.
        let one = env.fields[0].plan.heap_bytes();
        let other = env.fields[1].plan.heap_bytes();
        assert!(other < one, "{other} >= {one}");
    }

    /// Generated schemas and values (seeded): every conversion's direct
    /// bytes are apache-avro's encoding of its value, failures included
    /// alike (see [`differential`]).
    #[test]
    fn generated_schemas_and_values_encode_as_apache_avro_does() {
        struct Rng(u64);
        impl Rng {
            fn next(&mut self) -> u64 {
                self.0 ^= self.0 << 13;
                self.0 ^= self.0 >> 7;
                self.0 ^= self.0 << 17;
                self.0
            }
            fn below(&mut self, n: u64) -> u64 {
                self.next() % n
            }
        }
        fn schema(
            r: &mut Rng,
            depth: u32,
            names: &mut u32,
        ) -> serde_json::Value {
            fn name(names: &mut u32) -> String {
                *names += 1;
                format!("N{names}")
            }
            let pick = if depth == 0 { r.below(16) } else { r.below(21) };
            match pick {
                0 => json!("null"),
                1 => json!("boolean"),
                2 => json!("int"),
                3 => json!("long"),
                4 => json!("float"),
                5 => json!("double"),
                6 => json!("string"),
                7 => json!("bytes"),
                8 => json!({"type": "int", "logicalType": "date"}),
                9 => json!({"type": "int", "logicalType": "time-millis"}),
                10 => json!({"type": "long", "logicalType": "time-micros"}),
                11 => {
                    json!({"type": "long", "logicalType": "timestamp-millis"})
                }
                12 => {
                    json!({"type": "long", "logicalType": "timestamp-micros"})
                }
                13 => {
                    json!({"type": "long", "logicalType": "local-timestamp-micros"})
                }
                14 => json!({"type": "string", "logicalType": "uuid"}),
                15 => {
                    json!({"type": "fixed", "name": name(names), "size": 1 + r.below(4)})
                }
                16 => {
                    json!({"type": "enum", "name": name(names), "symbols": ["A", "B", "C"]})
                }
                17 => {
                    json!({"type": "array", "items": schema(r, depth - 1, names)})
                }
                18 => {
                    json!({"type": "map", "values": schema(r, depth - 1, names)})
                }
                19 => {
                    let inner = schema(r, depth - 1, names);
                    if inner.is_array() || inner == json!("null") {
                        inner
                    } else {
                        json!(["null", inner])
                    }
                }
                _ => {
                    let fields: Vec<_> = (0..1 + r.below(4))
                        .map(|i| {
                            let mut f = json!({"name": format!("f{i}"),
                                "type": schema(r, depth - 1, names)});
                            if r.below(3) == 0 {
                                f["deltaforge.source_type"] = json!("varchar");
                            }
                            f
                        })
                        .collect();
                    json!({"type": "record", "name": name(names), "fields": fields})
                }
            }
        }
        fn value(r: &mut Rng, s: &serde_json::Value) -> serde_json::Value {
            // A value of another kind, now and then: failures must agree too.
            if r.below(12) == 0 {
                return [
                    json!(null),
                    json!(7),
                    json!("x"),
                    json!([1]),
                    json!({"k": 1}),
                    json!(1.5),
                    json!(true),
                    json!(i64::MAX),
                    json!(u64::MAX),
                ][r.below(9) as usize]
                    .clone();
            }
            let t = match s {
                serde_json::Value::Array(v) => {
                    return if r.below(3) == 0 {
                        json!(null)
                    } else {
                        value(r, &v[1])
                    };
                }
                serde_json::Value::String(t) => t.as_str(),
                serde_json::Value::Object(o) => o
                    .get("logicalType")
                    .or_else(|| o.get("type"))
                    .and_then(|t| t.as_str())
                    .unwrap_or(""),
                _ => "",
            };
            match t {
                "null" => json!(null),
                "boolean" => json!(r.below(2) == 1),
                "int" => json!((r.next() as i64) >> (32 + r.below(32))),
                "long" => json!((r.next() as i64) >> r.below(64)),
                "float" => json!([0.5, 1.25, -3.0, 0.1][r.below(4) as usize]),
                "double" => json!([0.5, 1e300, -2.5, 0.1][r.below(4) as usize]),
                "string" => [
                    json!("héllo"),
                    json!(42),
                    json!({"_base64": "aGk="}),
                    json!(""),
                    json!(true),
                ][r.below(5) as usize]
                    .clone(),
                "bytes" => [json!("ab"), json!({"_base64": "AAEC"}), json!("")]
                    [r.below(3) as usize]
                    .clone(),
                "date" => {
                    [json!("2024-02-29"), json!(19000), json!("2023-02-30")]
                        [r.below(3) as usize]
                        .clone()
                }
                "time-millis" => {
                    [json!("12:34:56.789"), json!(1000), json!("25:00:00")]
                        [r.below(3) as usize]
                        .clone()
                }
                "time-micros" => {
                    [json!("00:00:00.000001"), json!(86_399_999_999_i64)]
                        [r.below(2) as usize]
                        .clone()
                }
                "timestamp-millis" | "timestamp-micros" => [
                    json!("2024-01-02T03:04:05.123Z"),
                    json!("2024-01-02 03:04:05.123456+02:00"),
                    json!(1_700_000_000_000_000_i64),
                ][r.below(3) as usize]
                    .clone(),
                "local-timestamp-micros" => [
                    json!("2024-01-02 03:04:05.5"),
                    json!("2024-01-02T03:04:05Z"),
                ][r.below(2) as usize]
                    .clone(),
                "uuid" => json!("1481531d-ccc9-46d9-a56f-5b67459c0537"),
                "fixed" => {
                    let n = s["size"].as_u64().unwrap() + r.below(2);
                    json!("abcdef"[..n as usize])
                }
                "enum" => json!(["A", "B", "C", "D"][r.below(4) as usize]),
                "array" => json!(
                    (0..r.below(4))
                        .map(|_| value(r, &s["items"]))
                        .collect::<Vec<_>>()
                ),
                "map" => serde_json::Value::Object(
                    (0..r.below(4))
                        .map(|i| (format!("k{i}"), value(r, &s["values"])))
                        .collect(),
                ),
                "record" => {
                    let mut m = serde_json::Map::new();
                    for f in s["fields"].as_array().unwrap() {
                        if r.below(8) != 0 {
                            m.insert(
                                f["name"].as_str().unwrap().into(),
                                value(r, &f["type"]),
                            );
                        }
                    }
                    if r.below(10) == 0 {
                        m.insert("undeclared".into(), json!(1));
                    }
                    serde_json::Value::Object(m)
                }
                _ => json!(null),
            }
        }
        let mut r = Rng(0x9E37_79B9_7F4A_7C15);
        let (mut ok, mut failed) = (0, 0);
        for _ in 0..3000 {
            let mut names = 0;
            let s = schema(&mut r, 3, &mut names);
            let parsed = AvroSchema::parse_str(&s.to_string())
                .unwrap_or_else(|e| panic!("{s}: {e}"));
            let v = value(&mut r, &s);
            match json_to_avro(&v, &parsed) {
                Ok(_) => ok += 1,
                Err(_) => failed += 1,
            }
        }
        // Both outcomes are exercised widely.
        assert!(
            ok > 1000 && failed > 300,
            "{ok} converted, {failed} refused"
        );
    }

    #[test]
    fn a_recursive_schema_encodes_through_its_back_reference() {
        let schema = AvroSchema::parse_str(
            r#"{"type": "record", "name": "R", "fields": [
                {"name": "a", "type": "long"},
                {"name": "b", "type": ["null", "R"]}
            ]}"#,
        )
        .unwrap();
        let v = json_to_avro(
            &json!({"a": 1, "b": {"a": 2, "b": {"a": 3, "b": null}}}),
            &schema,
        )
        .unwrap();
        let AvroValue::Record(fields) = v else {
            panic!("a record")
        };
        assert_eq!(fields[0].1, AvroValue::Long(1));
        // The plan holds no reference cycle: dropped, it is freed.
        let plan = Plan::compile(&schema).unwrap();
        let Plan::Record(r) = &plan else { panic!() };
        let weak = Arc::downgrade(r);
        drop(plan);
        assert!(weak.upgrade().is_none());
    }

    #[test]
    fn the_wire_format_is_the_magic_byte_the_schema_id_then_the_datum() {
        let schema = Arc::new(
            AvroSchema::parse_str(
                r#"{"type": "record", "name": "R", "fields": [
                    {"name": "a", "type": "long"},
                    {"name": "s", "type": ["null", "string"]}
                ]}"#,
            )
            .unwrap(),
        );
        // Written directly (a DDL-derived schema) and by apache-avro's writer
        // (twice: the writer's buffer is reused): the same frame.
        let direct =
            Prepared::new(42, schema.clone(), 100, Budget::new(None), false)
                .unwrap()
                .0;
        let written =
            Prepared::new(42, schema.clone(), 100, Budget::new(None), true)
                .unwrap()
                .0;
        for prepared in [&direct, &written, &written] {
            let bytes =
                encode_with(prepared, &json!({"a": 7, "s": "x"}), &[]).unwrap();
            assert_eq!(bytes[0], 0x00);
            assert_eq!(bytes[1..5], 42u32.to_be_bytes());
            let datum = apache_avro::to_avro_datum(
                &schema,
                AvroValue::Record(vec![
                    ("a".into(), AvroValue::Long(7)),
                    (
                        "s".into(),
                        AvroValue::Union(
                            1,
                            Box::new(AvroValue::String("x".into())),
                        ),
                    ),
                ]),
            )
            .unwrap();
            assert_eq!(bytes[5..], datum[..]);
        }
    }

    // ── json_to_avro tests ──────────────────────────────────────────────

    /// Helper: derive schema from JSON, parse it, convert value, encode to datum.
    /// This exercises the full path that was failing in production.
    fn roundtrip_json_to_avro(value: &serde_json::Value) {
        let schema_json = derive_avro_schema(value, None);
        let schema = AvroSchema::parse_str(&schema_json)
            .expect("derived schema should parse");
        let avro_value =
            json_to_avro(value, &schema).expect("json_to_avro should succeed");
        let encoded = apache_avro::to_avro_datum(&schema, avro_value);
        assert!(
            encoded.is_ok(),
            "to_avro_datum should succeed: {:?}",
            encoded.err()
        );
    }

    #[test]
    fn json_to_avro_simple_object() {
        roundtrip_json_to_avro(&json!({
            "id": 42,
            "name": "Alice",
            "active": true
        }));
    }

    #[test]
    fn json_to_avro_with_nulls() {
        roundtrip_json_to_avro(&json!({
            "id": 1,
            "name": "Bob",
            "deleted_at": null,
            "notes": null
        }));
    }

    #[test]
    fn json_to_avro_nested_object_in_union() {
        // This is the exact pattern that was failing: nested objects
        // inside nullable unions (CDC events have before/after/source as
        // nullable records).
        roundtrip_json_to_avro(&json!({
            "before": null,
            "after": {"id": 1, "name": "Alice", "email": "alice@test.com"},
            "source": {
                "connector": "mysql",
                "db": "orders",
                "table": "customers",
                "ts_ms": 1700000000000_i64
            },
            "op": "c",
            "ts_ms": 1700000000000_i64
        }));
    }

    #[test]
    fn json_to_avro_all_null_nested() {
        // DELETE event: after is null, before has data
        roundtrip_json_to_avro(&json!({
            "before": {"id": 1, "name": "Alice"},
            "after": null,
            "op": "d",
            "ts_ms": 1700000000000_i64
        }));
    }

    #[test]
    fn json_to_avro_mixed_types() {
        roundtrip_json_to_avro(&json!({
            "id": 42,
            "score": 3.15,
            "active": true,
            "name": "test",
            "tags": ["a", "b", "c"],
            "meta": null
        }));
    }

    #[test]
    fn json_to_avro_with_integer_types() {
        // Verify int vs long handling in unions
        roundtrip_json_to_avro(&json!({
            "small_int": 42,
            "big_int": 1700000000000_i64,
            "float_val": 3.15,
            "flag": true
        }));
    }

    // ── Edge case: union null handling ──────────────────────────────────

    #[test]
    fn json_to_avro_null_in_nullable_string() {
        let schema_json = r#"["null", "string"]"#;
        let schema = AvroSchema::parse_str(schema_json).unwrap();
        let val = json_to_avro(&json!(null), &schema).unwrap();
        assert!(
            matches!(val, AvroValue::Union(0, _)),
            "null should map to union branch 0: {val:?}"
        );
    }

    #[test]
    fn json_to_avro_value_in_nullable_string() {
        let schema_json = r#"["null", "string"]"#;
        let schema = AvroSchema::parse_str(schema_json).unwrap();
        let val = json_to_avro(&json!("hello"), &schema).unwrap();
        match &val {
            AvroValue::Union(idx, inner) => {
                assert_eq!(*idx, 1);
                assert!(matches!(inner.as_ref(), AvroValue::String(_)));
            }
            _ => panic!("expected Union, got {val:?}"),
        }
    }

    // ---- per-family conversion (slice 1: fail closed) ----------------------

    /// One record `After` with a single field `c` of `avro_type`, recording
    /// `source` as its `deltaforge.source_type` (as DDL-derived schemas do).
    fn field_schema(
        avro_type: serde_json::Value,
        source: Option<&str>,
    ) -> AvroSchema {
        let mut field =
            json!({"name": "c", "type": ["null", avro_type], "default": null});
        if let Some(src) = source {
            field["deltaforge.source_type"] = json!(src);
        }
        AvroSchema::parse(
            &json!({"type": "record", "name": "After", "fields": [field]}),
        )
        .unwrap()
    }

    fn one(
        v: serde_json::Value,
        ty: serde_json::Value,
        src: Option<&str>,
    ) -> Result<AvroValue, EncodingError> {
        json_to_avro(&json!({"c": v}), &field_schema(ty, src))
    }

    fn ok(
        v: serde_json::Value,
        ty: serde_json::Value,
        src: Option<&str>,
    ) -> AvroValue {
        match one(v.clone(), ty.clone(), src)
            .unwrap_or_else(|e| panic!("{v} as {ty}: {e}"))
        {
            AvroValue::Record(mut f) => match f.remove(0).1 {
                AvroValue::Union(_, inner) => *inner,
                other => other,
            },
            other => panic!("{other:?}"),
        }
    }

    /// The typed failure for `v`; it never contains the value's text.
    fn refused(
        v: serde_json::Value,
        ty: serde_json::Value,
        src: Option<&str>,
    ) -> super::super::ConversionFailure {
        match one(v.clone(), ty.clone(), src) {
            Err(EncodingError::Conversion(f)) => {
                let text = f.to_string();
                let shown = match &v {
                    serde_json::Value::String(s) => s.clone(),
                    other => other.to_string(),
                };
                if shown.len() > 3 {
                    assert!(!text.contains(&shown), "the value leaked: {text}");
                }
                assert_eq!(f.column, "c");
                f
            }
            other => panic!(
                "{v} as {ty}: expected a conversion failure, got {other:?}"
            ),
        }
    }

    #[test]
    fn unsigned_bigint_is_exact_or_refused() {
        let src = Some("bigint unsigned");
        assert_eq!(
            ok(json!(i64::MAX), json!("long"), src),
            AvroValue::Long(i64::MAX)
        );
        for v in [json!(i64::MAX as u64 + 1), json!(u64::MAX)] {
            let f = refused(v, json!("long"), src);
            assert_eq!(f.source_type, "bigint unsigned");
            assert_eq!(f.target_type, "Avro long");
        }
        for v in [i64::MAX as u64, i64::MAX as u64 + 1, u64::MAX] {
            assert_eq!(
                ok(json!(v), json!("string"), src),
                AvroValue::String(v.to_string())
            );
        }
        // INT UNSIGNED is a long; an int field refuses values above i32.
        assert_eq!(
            ok(
                json!(4_294_967_295_u64),
                json!("long"),
                Some("int unsigned")
            ),
            AvroValue::Long(4_294_967_295)
        );
        refused(json!(2_147_483_648_u64), json!("int"), Some("int"));
        refused(json!(1.5), json!("long"), None);
        refused(json!("12"), json!("long"), None);
    }

    #[test]
    fn floats_are_exact_or_refused() {
        // A FLOAT column's value is an f32 widened to f64: exact.
        assert_eq!(
            ok(json!(1.100000023841858_f64), json!("float"), Some("float")),
            AvroValue::Float(1.1)
        );
        refused(json!(0.1), json!("float"), Some("float"));
        assert_eq!(
            ok(json!(1e308), json!("double"), None),
            AvroValue::Double(1e308)
        );
        // 2^53 + 1 has no exact double.
        refused(json!(9_007_199_254_740_993_i64), json!("double"), None);
    }

    #[test]
    fn dates_convert_exactly_and_zero_dates_are_refused() {
        let date = json!({"type": "int", "logicalType": "date"});
        assert_eq!(
            ok(json!("1970-01-01"), date.clone(), Some("date")),
            AvroValue::Date(0)
        );
        assert_eq!(
            ok(json!("2024-02-29"), date.clone(), Some("date")),
            AvroValue::Date(19_782)
        );
        assert_eq!(
            ok(json!("1000-01-01"), date.clone(), Some("date")),
            AvroValue::Date(-354_285)
        );
        for v in [
            "0000-00-00",
            "0-00-00",
            "2023-02-29",
            "2024-1-5",
            "2024-01-02 BC",
        ] {
            let f = refused(json!(v), date.clone(), Some("date"));
            assert_eq!(f.target_type, "Avro date");
        }
    }

    #[test]
    fn timestamp_units_are_never_mixed() {
        let micros = json!({"type": "long", "logicalType": "timestamp-micros"});
        let millis = json!({"type": "long", "logicalType": "timestamp-millis"});
        // MySQL TIMESTAMP: epoch microseconds, declared by its source type.
        assert_eq!(
            ok(json!(1_000_000), micros.clone(), Some("timestamp")),
            AvroValue::TimestampMicros(1_000_000)
        );
        assert_eq!(
            ok(json!(1_000_000), micros.clone(), Some("timestamp(6)")),
            AvroValue::TimestampMicros(1_000_000)
        );
        // A number of undeclared unit is never passed through.
        refused(json!(1_000_000), micros.clone(), None);
        refused(json!(1_000_000), millis.clone(), Some("timestamp"));
        // Date-time text with an offset is an instant; precision is kept.
        assert_eq!(
            ok(
                json!("2024-01-02 03:04:05.123456+00"),
                micros.clone(),
                Some("timestamp with time zone")
            ),
            AvroValue::TimestampMicros(1_704_164_645_123_456)
        );
        assert_eq!(
            ok(json!("2024-01-02T05:04:05.123+02:00"), millis.clone(), None),
            AvroValue::TimestampMillis(1_704_164_645_123)
        );
        // Sub-millisecond digits are not dropped.
        refused(json!("2024-01-02 03:04:05.123456+00"), millis, None);
        for v in ["infinity", "0000-00-00 00:00:00", "2024-01-02 25:00:00"] {
            refused(json!(v), micros.clone(), Some("timestamp"));
        }
    }

    #[test]
    fn times_of_day_are_exact_and_durations_refused() {
        let micros = json!({"type": "long", "logicalType": "time-micros"});
        let millis = json!({"type": "int", "logicalType": "time-millis"});
        assert_eq!(
            ok(json!("12:34:56.5"), micros.clone(), None),
            AvroValue::TimeMicros(45_296_500_000)
        );
        assert_eq!(
            ok(json!("12:34:56.123000"), millis.clone(), None),
            AvroValue::TimeMillis(45_296_123)
        );
        refused(json!("12:34:56.123456"), millis, None);
        // MySQL TIME is a signed duration: not a time of day.
        for v in ["-00:00:00.500000", "838:59:59", "24:00:00"] {
            refused(json!(v), micros.clone(), Some("time(6)"));
        }
    }

    #[test]
    fn bits_enums_and_sets_are_never_rendered_from_numbers() {
        // BIT: a number is not its bytes (never its ASCII digits).
        let f = refused(json!(255), json!("bytes"), Some("bit(8)"));
        assert_eq!(f.target_type, "Avro bytes");
        refused(json!(1), json!("boolean"), Some("bit(1)"));
        assert_eq!(
            ok(json!({"_base64": "/w=="}), json!("bytes"), Some("bit(8)")),
            AvroValue::Bytes(vec![0xff])
        );
        // ENUM / SET: an index is not its label.
        let f = refused(json!(1), json!("string"), Some("enum('a','b','c')"));
        assert_eq!(f.reason, "an index cannot stand for its label");
        refused(json!(5), json!("string"), Some("set('x','y','z')"));
        assert_eq!(
            ok(json!("b"), json!("string"), Some("enum('a','b','c')")),
            AvroValue::String("b".into())
        );
        let avro_enum =
            json!({"type": "enum", "name": "c_enum", "symbols": ["a", "b"]});
        assert_eq!(
            ok(json!("b"), avro_enum.clone(), None),
            AvroValue::Enum(1, "b".into())
        );
        refused(json!("zz"), avro_enum, None);
    }

    #[test]
    fn text_is_exact_and_never_replaced() {
        use base64::Engine;
        let b64 = |b: &[u8]| json!({"_base64": base64::engine::general_purpose::STANDARD.encode(b)});
        // TEXT arrives base64-wrapped from the binlog: valid UTF-8 is exact.
        assert_eq!(
            ok(
                b64("multi\nline 😀".as_bytes()),
                json!("string"),
                Some("text")
            ),
            AvroValue::String("multi\nline 😀".into())
        );
        // latin1 bytes (é = 0xE9) are not UTF-8: refused, never U+FFFD.
        let f = refused(b64(b"d\xe9j\xe0"), json!("string"), Some("text"));
        assert_eq!(f.reason, "bytes are not valid UTF-8 text");
        refused(
            json!({"_base64": "not base64!"}),
            json!("string"),
            Some("text"),
        );
        // A JSON column's structured value is its JSON text; a structured
        // value for a text column is refused.
        assert_eq!(
            ok(json!({"a": 1}), json!("string"), Some("json")),
            AvroValue::String(r#"{"a":1}"#.into())
        );
        refused(json!({"a": 1}), json!("string"), Some("varchar(10)"));
        // Bytes: a string's exact bytes or a strict base64 decode.
        assert_eq!(
            ok(json!("ab"), json!("bytes"), Some("varbinary(4)")),
            AvroValue::Bytes(b"ab".to_vec())
        );
        refused(json!({"_base64": "@@"}), json!("bytes"), Some("blob"));
    }

    #[test]
    fn nulls_and_unsupported_targets_are_refused() {
        let schema = AvroSchema::parse(&json!({"type": "record", "name": "R", "fields": [
            {"name": "c", "type": "long", "deltaforge.source_type": "bigint"}]})).unwrap();
        match json_to_avro(&json!({"c": null}), &schema) {
            Err(EncodingError::Conversion(f)) => {
                assert_eq!(
                    (f.column.as_str(), f.source_type.as_str()),
                    ("c", "bigint")
                );
                assert_eq!(f.reason, "null for a non-nullable field");
            }
            other => panic!("{other:?}"),
        }
        let decimal = json!({"type": "bytes", "logicalType": "decimal", "precision": 5, "scale": 2});
        refused(json!("1.50"), decimal, Some("decimal(5,2)"));
    }

    /// A named type used twice is resolved, not converted best-effort.
    #[test]
    fn named_references_are_resolved_exactly() {
        let schema = AvroSchema::parse(&json!({"type": "record", "name": "E", "fields": [
            {"name": "before", "type": ["null", {"type": "record", "name": "V", "fields": [
                {"name": "b", "type": "long", "deltaforge.source_type": "bigint unsigned"}]}], "default": null},
            {"name": "after", "type": ["null", "V"], "default": null}]})).unwrap();
        let v =
            json_to_avro(&json!({"before": null, "after": {"b": 7}}), &schema)
                .unwrap();
        assert!(format!("{v:?}").contains("Long(7)"), "{v:?}");
        match json_to_avro(
            &json!({"before": null, "after": {"b": u64::MAX}}),
            &schema,
        ) {
            Err(EncodingError::Conversion(f)) => {
                assert_eq!(f.column, "after.b")
            }
            other => panic!("never a double or a wrapped long: {other:?}"),
        }
    }

    /// A conversion failure becomes the `sink_conversion_failed` incident:
    /// column, source and target type as evidence, never the value; still a
    /// DLQ-eligible serialization error.
    #[test]
    fn conversion_failures_raise_sink_conversion_failed() {
        let f =
            refused(json!(u64::MAX), json!("long"), Some("bigint unsigned"));
        let e = EncodingError::Conversion(f).into_sink_error_for("kafka");
        assert!(e.is_dlq_eligible());
        let draft = e.draft().expect("an incident draft");
        assert_eq!(
            draft.reason_code,
            crate::incident::ReasonCode::SinkConversionFailed
        );
        let json = serde_json::to_string(draft).unwrap();
        for want in ["\"column\"", "bigint_unsigned", "avro_long", "kafka"] {
            assert!(json.contains(want), "{want}: {json}");
        }
        assert!(!json.contains("18446744073709551615"), "{json}");
        assert!(!e.to_string().contains("18446744073709551615"));
    }

    /// Integers reach Avro `long`/`int` exactly or fail explicitly: an
    /// unsigned value above `i64::MAX` (MySQL BIGINT UNSIGNED in `long`
    /// mode) is never wrapped, zeroed or turned into a double.
    #[test]
    fn integers_encode_exactly_or_fail_explicitly() {
        let long = AvroSchema::parse_str(r#""long""#).unwrap();
        let nullable_long =
            AvroSchema::parse_str(r#"["null","long"]"#).unwrap();
        let int = AvroSchema::parse_str(r#""int""#).unwrap();
        for (v, want) in [
            (json!(4_294_967_295_u64), 4_294_967_295_i64),
            (json!(i64::MAX), i64::MAX),
            (json!(i64::MIN), i64::MIN),
        ] {
            assert_eq!(json_to_avro(&v, &long).unwrap(), AvroValue::Long(want));
            assert_eq!(
                json_to_avro(&v, &nullable_long).unwrap(),
                AvroValue::Union(1, Box::new(AvroValue::Long(want)))
            );
        }
        for v in [json!(i64::MAX as u64 + 1), json!(u64::MAX), json!(1.5)] {
            let e = json_to_avro(&v, &long).unwrap_err().to_string();
            assert!(
                e.contains("cannot be represented exactly as Avro long"),
                "{v}: {e}"
            );
            let e = json_to_avro(&v, &nullable_long).unwrap_err().to_string();
            assert!(
                e.contains("cannot be represented exactly as Avro long"),
                "{v}: {e}"
            );
        }
        assert_eq!(
            json_to_avro(&json!(i32::MAX), &int).unwrap(),
            AvroValue::Int(i32::MAX)
        );
        for v in [json!(i32::MAX as i64 + 1), json!(i32::MIN as i64 - 1)] {
            let e = json_to_avro(&v, &int).unwrap_err().to_string();
            assert!(
                e.contains("cannot be represented exactly as Avro int"),
                "{v}: {e}"
            );
        }
    }

    /// BIGINT UNSIGNED in `string` mode keeps the exact decimal value.
    #[test]
    fn unsigned_values_encode_as_exact_decimal_strings() {
        let schema = AvroSchema::parse_str(r#"["null","string"]"#).unwrap();
        for v in [i64::MAX as u64, i64::MAX as u64 + 1, u64::MAX] {
            assert_eq!(
                json_to_avro(&json!(v), &schema).unwrap(),
                AvroValue::Union(1, Box::new(AvroValue::String(v.to_string())))
            );
        }
    }

    #[test]
    fn json_to_avro_number_coerced_to_string() {
        let schema_json = r#"["null", "string"]"#;
        let schema = AvroSchema::parse_str(schema_json).unwrap();
        // Number should be coerced to string when schema expects string
        let val = json_to_avro(&json!(42), &schema).unwrap();
        match &val {
            AvroValue::Union(_, inner) => {
                assert!(
                    matches!(inner.as_ref(), AvroValue::String(_)),
                    "number should coerce to string: {inner:?}"
                );
            }
            _ => panic!("expected Union, got {val:?}"),
        }
    }

    #[test]
    fn json_to_avro_null_in_nullable_long() {
        let schema_json = r#"["null", "long"]"#;
        let schema = AvroSchema::parse_str(schema_json).unwrap();
        let val = json_to_avro(&json!(null), &schema).unwrap();
        assert!(matches!(val, AvroValue::Union(0, _)));
    }

    #[test]
    fn json_to_avro_int_in_nullable_long() {
        let schema_json = r#"["null", "long"]"#;
        let schema = AvroSchema::parse_str(schema_json).unwrap();
        let val = json_to_avro(&json!(12345), &schema).unwrap();
        match &val {
            AvroValue::Union(1, inner) => {
                assert!(matches!(inner.as_ref(), AvroValue::Long(12345)));
            }
            _ => panic!("expected Union(1, Long), got {val:?}"),
        }
    }

    // ── Edge case: nullable records ─────────────────────────────────────

    #[test]
    fn json_to_avro_null_in_nullable_record() {
        let schema_json = r#"["null", {"type":"record","name":"R","fields":[{"name":"id","type":"long"}]}]"#;
        let schema = AvroSchema::parse_str(schema_json).unwrap();
        let val = json_to_avro(&json!(null), &schema).unwrap();
        assert!(matches!(val, AvroValue::Union(0, _)));
    }

    #[test]
    fn json_to_avro_object_in_nullable_record() {
        let schema_json = r#"["null", {"type":"record","name":"R","fields":[{"name":"id","type":"long"},{"name":"name","type":["null","string"],"default":null}]}]"#;
        let schema = AvroSchema::parse_str(schema_json).unwrap();
        let val =
            json_to_avro(&json!({"id": 42, "name": "Alice"}), &schema).unwrap();
        match &val {
            AvroValue::Union(1, inner) => {
                assert!(matches!(inner.as_ref(), AvroValue::Record(_)));
            }
            _ => panic!("expected Union(1, Record), got {val:?}"),
        }
        // Should encode successfully
        let encoded = apache_avro::to_avro_datum(&schema, val);
        assert!(encoded.is_ok(), "encoding failed: {:?}", encoded.err());
    }

    // ── Edge case: record with missing/extra fields ─────────────────────

    #[test]
    fn json_to_avro_record_missing_nullable_field() {
        // JSON is missing "name" field — should default to null
        let schema_json = r#"{"type":"record","name":"R","fields":[{"name":"id","type":"long"},{"name":"name","type":["null","string"],"default":null}]}"#;
        let schema = AvroSchema::parse_str(schema_json).unwrap();
        let val = json_to_avro(&json!({"id": 1}), &schema).unwrap();
        if let AvroValue::Record(fields) = &val {
            assert_eq!(fields.len(), 2);
            assert_eq!(fields[1].0, "name");
            // Missing field should be null (wrapped in union)
        } else {
            panic!("expected Record, got {val:?}");
        }
        let encoded = apache_avro::to_avro_datum(&schema, val);
        assert!(encoded.is_ok(), "encoding failed: {:?}", encoded.err());
    }

    #[test]
    fn json_to_avro_record_extra_fields_ignored() {
        // JSON has "extra_field" not in schema — should be ignored
        let schema_json = r#"{"type":"record","name":"R","fields":[{"name":"id","type":"long"}]}"#;
        let schema = AvroSchema::parse_str(schema_json).unwrap();
        let val =
            json_to_avro(&json!({"id": 1, "extra_field": "ignored"}), &schema)
                .unwrap();
        if let AvroValue::Record(fields) = &val {
            assert_eq!(fields.len(), 1);
            assert_eq!(fields[0].0, "id");
        } else {
            panic!("expected Record, got {val:?}");
        }
        let encoded = apache_avro::to_avro_datum(&schema, val);
        assert!(encoded.is_ok(), "encoding failed: {:?}", encoded.err());
    }

    // ── Edge case: arrays ───────────────────────────────────────────────

    #[test]
    fn json_to_avro_empty_array() {
        let schema_json = r#"{"type":"array","items":"string"}"#;
        let schema = AvroSchema::parse_str(schema_json).unwrap();
        let val = json_to_avro(&json!([]), &schema).unwrap();
        assert!(matches!(val, AvroValue::Array(ref a) if a.is_empty()));
        let encoded = apache_avro::to_avro_datum(&schema, val);
        assert!(encoded.is_ok());
    }

    #[test]
    fn json_to_avro_array_of_records() {
        let schema_json = r#"{"type":"array","items":{"type":"record","name":"Item","fields":[{"name":"sku","type":"string"},{"name":"qty","type":"int"}]}}"#;
        let schema = AvroSchema::parse_str(schema_json).unwrap();
        let val = json_to_avro(
            &json!([{"sku": "A1", "qty": 5}, {"sku": "B2", "qty": 10}]),
            &schema,
        )
        .unwrap();
        if let AvroValue::Array(items) = &val {
            assert_eq!(items.len(), 2);
            assert!(matches!(&items[0], AvroValue::Record(_)));
        } else {
            panic!("expected Array, got {val:?}");
        }
        let encoded = apache_avro::to_avro_datum(&schema, val);
        assert!(encoded.is_ok(), "encoding failed: {:?}", encoded.err());
    }

    // ── Edge case: type coercion ────────────────────────────────────────

    #[test]
    fn json_to_avro_large_int_as_long() {
        // Number > i32 range should work with Long schema
        let schema_json = r#""long""#;
        let schema = AvroSchema::parse_str(schema_json).unwrap();
        let val = json_to_avro(&json!(1700000000000_i64), &schema).unwrap();
        assert!(matches!(val, AvroValue::Long(1700000000000)));
    }

    #[test]
    fn json_to_avro_float_as_double() {
        let schema_json = r#""double""#;
        let schema = AvroSchema::parse_str(schema_json).unwrap();
        let val = json_to_avro(&json!(3.15), &schema).unwrap();
        assert!(matches!(val, AvroValue::Double(_)));
    }

    #[test]
    fn json_to_avro_bool_coercion() {
        let schema_json = r#""boolean""#;
        let schema = AvroSchema::parse_str(schema_json).unwrap();
        let val = json_to_avro(&json!(true), &schema).unwrap();
        assert!(matches!(val, AvroValue::Boolean(true)));
    }

    // ── Edge case: map ──────────────────────────────────────────────────

    #[test]
    fn json_to_avro_map_string_values() {
        let schema_json = r#"{"type":"map","values":"string"}"#;
        let schema = AvroSchema::parse_str(schema_json).unwrap();
        let val =
            json_to_avro(&json!({"key1": "val1", "key2": "val2"}), &schema)
                .unwrap();
        assert!(matches!(val, AvroValue::Map(_)));
        let encoded = apache_avro::to_avro_datum(&schema, val);
        assert!(encoded.is_ok());
    }

    // ── Full CDC roundtrip tests ────────────────────────────────────────

    #[test]
    fn json_to_avro_cdc_insert_roundtrip() {
        // INSERT: before=null, after=row
        roundtrip_json_to_avro(&json!({
            "before": null,
            "after": {"id": 1, "name": "Alice"},
            "op": "c",
            "ts_ms": 1700000000000_i64,
            "source": {
                "connector": "mysql",
                "db": "shop",
                "table": "users"
            }
        }));
    }

    #[test]
    fn json_to_avro_cdc_update_roundtrip() {
        // UPDATE: before=old row, after=new row
        roundtrip_json_to_avro(&json!({
            "before": {"id": 1, "name": "Alice"},
            "after": {"id": 1, "name": "Alicia"},
            "op": "u",
            "ts_ms": 1700000000001_i64,
            "source": {
                "connector": "mysql",
                "db": "shop",
                "table": "users"
            }
        }));
    }

    #[test]
    fn json_to_avro_cdc_delete_roundtrip() {
        // DELETE: before=row, after=null
        roundtrip_json_to_avro(&json!({
            "before": {"id": 1, "name": "Alice"},
            "after": null,
            "op": "d",
            "ts_ms": 1700000000002_i64,
            "source": {
                "connector": "mysql",
                "db": "shop",
                "table": "users"
            }
        }));
    }

    // ── Envelope schema tests ───────────────────────────────────────────

    #[test]
    fn json_to_avro_envelope_schema() {
        // Test with the actual CDC envelope schema structure
        // (built by avro_schema module)
        use super::super::avro_schema::{
            build_envelope_schema, build_value_schema,
        };

        let value_schema = build_value_schema(
            "mysql",
            "orders",
            "customers",
            vec![
                json!({"name": "id", "type": "long"}),
                json!({"name": "name", "type": ["null", "string"], "default": null}),
                json!({"name": "email", "type": ["null", "string"], "default": null}),
            ],
        );

        let (schema_json, schema) =
            build_envelope_schema("mysql", "orders", "customers", value_schema)
                .expect("envelope schema should build");

        // Simulate a CDC INSERT event
        let event = json!({
            "before": null,
            "after": {"id": 1, "name": "Alice", "email": "alice@test.com"},
            "source": {
                "version": "deltaforge-test",
                "connector": "mysql",
                "name": "test-pipeline",
                "ts_ms": 1700000000000_i64,
                "db": "orders",
                "schema": null,
                "table": "customers",
                "snapshot": null,
                "position": {
                    "server_id": 1,
                    "file": "mysql-bin.000001",
                    "pos": 12345,
                    "gtid": null,
                    "row": null
                }
            },
            "op": "c",
            "ts_ms": 1700000000000_i64,
            "event_id": null,
            "schema_version": null,
            "transaction": null
        });

        let avro_value = json_to_avro(&event, &schema);
        assert!(
            avro_value.is_ok(),
            "CDC envelope should convert: schema={schema_json}, error={:?}",
            avro_value.err()
        );

        let encoded = apache_avro::to_avro_datum(&schema, avro_value.unwrap());
        assert!(
            encoded.is_ok(),
            "CDC envelope should encode to Avro datum: {:?}",
            encoded.err()
        );
    }

    // ── _base64 wrapper tests (MySQL TEXT/BLOB columns) ─────────────

    #[test]
    fn json_to_avro_base64_wrapper_as_string() {
        // MySQL TEXT column → JSON {"_base64": "aGVsbG8="} → Avro String
        let schema_json = r#"["null", "string"]"#;
        let schema = AvroSchema::parse_str(schema_json).unwrap();
        let val = json_to_avro(
            &json!({"_base64": "aGVsbG8="}), // "hello" in base64
            &schema,
        )
        .unwrap();
        match &val {
            AvroValue::Union(_, inner) => {
                if let AvroValue::String(s) = inner.as_ref() {
                    assert_eq!(s, "hello");
                } else {
                    panic!("expected String, got {inner:?}");
                }
            }
            _ => panic!("expected Union, got {val:?}"),
        }
    }

    #[test]
    fn json_to_avro_base64_wrapper_as_bytes() {
        // MySQL BLOB column → JSON {"_base64": "AQID"} → Avro Bytes
        let schema_json = r#"["null", "bytes"]"#;
        let schema = AvroSchema::parse_str(schema_json).unwrap();
        let val = json_to_avro(
            &json!({"_base64": "AQID"}), // [1, 2, 3] in base64
            &schema,
        )
        .unwrap();
        match &val {
            AvroValue::Union(_, inner) => {
                if let AvroValue::Bytes(b) = inner.as_ref() {
                    assert_eq!(b, &[1, 2, 3]);
                } else {
                    panic!("expected Bytes, got {inner:?}");
                }
            }
            _ => panic!("expected Union, got {val:?}"),
        }
    }

    #[test]
    fn json_to_avro_base64_roundtrip() {
        // Full roundtrip: record with _base64 field → encode → datum
        let schema_json = r#"{"type":"record","name":"R","fields":[
            {"name":"id","type":"int"},
            {"name":"data","type":["null","string"],"default":null},
            {"name":"blob_col","type":["null","bytes"],"default":null}
        ]}"#;
        let schema = AvroSchema::parse_str(schema_json).unwrap();
        let val = json_to_avro(
            &json!({
                "id": 1,
                "data": {"_base64": "aGVsbG8gd29ybGQ="},
                "blob_col": {"_base64": "AQIDBA=="}
            }),
            &schema,
        )
        .unwrap();
        let encoded = apache_avro::to_avro_datum(&schema, val);
        assert!(
            encoded.is_ok(),
            "base64 record should encode: {:?}",
            encoded.err()
        );
    }
}

/// Values converted from JSON to an Avro schema and written as Protobuf by
/// `ProtoOut`, decoded by prost-reflect against the generated schema
/// (compiled by protox): every type mapping, presence and nesting.
#[cfg(test)]
mod protobuf {
    use super::*;
    use crate::encoding::proto_schema::generate;
    use prost_reflect::{
        DescriptorPool, DynamicMessage, ReflectMessage, Value as V,
    };
    use serde_json::json;

    /// The decoded message of `value` converted to `schema`.
    fn round_trip(
        schema: serde_json::Value,
        value: serde_json::Value,
    ) -> DynamicMessage {
        let schema = AvroSchema::parse(&schema).unwrap();
        let generated = generate(&schema, &[]).unwrap();
        let text = generated.file.render();
        let plan = Plan::compile(&schema).unwrap();
        let mut out = ProtoOut::with_prefix(&[], &generated.wire);
        convert(&value, &plan, &Cx::root(&[]), &mut out).unwrap();
        let bytes = out.finish().unwrap();
        let dir = tempfile_dir();
        std::fs::write(dir.join("t.proto"), &text).unwrap();
        let fds = protox::compile(["t.proto"], [&dir])
            .unwrap_or_else(|e| panic!("{e:?}\n{text}"));
        let pool = DescriptorPool::from_file_descriptor_set(fds).unwrap();
        let full = format!(
            "{}.{}",
            generated.file.package, generated.file.messages[0].name
        );
        let desc = pool.get_message_by_name(&full).unwrap();
        DynamicMessage::decode(desc, bytes.as_slice()).unwrap()
    }

    fn tempfile_dir() -> std::path::PathBuf {
        static N: std::sync::atomic::AtomicU32 =
            std::sync::atomic::AtomicU32::new(0);
        let d = std::env::temp_dir().join(format!(
            "df-proto-{}-{}",
            std::process::id(),
            N.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    fn get(m: &DynamicMessage, path: &str) -> Option<V> {
        let mut cur = m.clone();
        let parts: Vec<&str> = path.split('.').collect();
        for (i, p) in parts.iter().enumerate() {
            let f = cur.descriptor().get_field_by_name(p)?;
            if !cur.has_field(&f) {
                return None;
            }
            let v = cur.get_field(&f).into_owned();
            if i + 1 == parts.len() {
                return Some(v);
            }
            cur = v.as_message()?.clone();
        }
        None
    }

    fn record(fields: serde_json::Value) -> serde_json::Value {
        json!({"type": "record", "name": "Envelope", "namespace": "t.ns", "fields": fields})
    }

    #[test]
    fn scalars_and_logical_types_decode_exactly() {
        let m = round_trip(
            record(json!([
                {"name": "i", "type": "int"},
                {"name": "l", "type": "long"},
                {"name": "d", "type": "double"},
                {"name": "f", "type": "float"},
                {"name": "b", "type": "boolean"},
                {"name": "s", "type": "string"},
                {"name": "raw", "type": "bytes"},
                {"name": "u", "type": "string", "deltaforge.source_type": "bigint unsigned"},
                {"name": "at", "type": {"type": "long", "logicalType": "timestamp-micros"}},
                {"name": "atms", "type": {"type": "long", "logicalType": "timestamp-millis"}},
                {"name": "day", "type": {"type": "int", "logicalType": "date"}},
                {"name": "tod", "type": {"type": "long", "logicalType": "time-micros"}},
                {"name": "local", "type": {"type": "long", "logicalType": "local-timestamp-micros"}},
                {"name": "id", "type": {"type": "string", "logicalType": "uuid"}}
            ])),
            json!({
                "i": -5, "l": 1i64 << 40, "d": 2.5, "f": 0.5, "b": true,
                "s": "héllo", "raw": {"_base64": "AAH/"},
                "u": "18446744073709551615",
                "at": "1969-12-31T23:59:58.500000Z",
                "atms": "2023-11-14T22:13:20.123Z",
                "day": "2022-01-08", "tod": "01:02:03.000004",
                "local": "2023-11-14T22:13:20.000001",
                "id": "67e55044-10b1-426f-9247-bb680e5fe0c8"
            }),
        );
        assert_eq!(get(&m, "i"), Some(V::I64(-5)));
        assert_eq!(get(&m, "l"), Some(V::I64(1 << 40)));
        assert_eq!(get(&m, "d"), Some(V::F64(2.5)));
        assert_eq!(get(&m, "f"), Some(V::F64(0.5)));
        assert_eq!(get(&m, "b"), Some(V::Bool(true)));
        assert_eq!(get(&m, "s"), Some(V::String("héllo".into())));
        assert_eq!(get(&m, "raw"), Some(V::Bytes(vec![0, 1, 255].into())));
        assert_eq!(get(&m, "u"), Some(V::U64(u64::MAX)));
        // -1.5 s: seconds -2, nanos 500,000,000 (nanos never negative).
        assert_eq!(get(&m, "at.seconds"), Some(V::I64(-2)));
        assert_eq!(get(&m, "at.nanos"), Some(V::I32(500_000_000)));
        assert_eq!(get(&m, "atms.seconds"), Some(V::I64(1_700_000_000)));
        assert_eq!(get(&m, "atms.nanos"), Some(V::I32(123_000_000)));
        assert_eq!(get(&m, "day"), Some(V::String("2022-01-08".into())));
        assert_eq!(get(&m, "tod"), Some(V::String("01:02:03.000004".into())));
        assert_eq!(
            get(&m, "local"),
            Some(V::String("2023-11-14T22:13:20.000001".into()))
        );
        assert_eq!(
            get(&m, "id"),
            Some(V::String("67e55044-10b1-426f-9247-bb680e5fe0c8".into()))
        );
    }

    #[test]
    fn null_is_absent_and_a_present_zero_is_kept() {
        let schema = record(json!([
            {"name": "n", "type": ["null", "long"]},
            {"name": "s", "type": ["null", "string"]},
            {"name": "row", "type": ["null", {"type": "record", "name": "Row", "fields": [
                {"name": "x", "type": "long"}
            ]}]}
        ]));
        let m = round_trip(
            schema.clone(),
            json!({"n": null, "s": null, "row": null}),
        );
        assert_eq!(get(&m, "n"), None);
        assert_eq!(get(&m, "s"), None);
        assert_eq!(get(&m, "row"), None);
        let m = round_trip(schema, json!({"n": 0, "s": "", "row": {"x": 7}}));
        assert_eq!(get(&m, "n"), Some(V::I64(0)), "a present zero");
        assert_eq!(get(&m, "s"), Some(V::String(String::new())));
        assert_eq!(get(&m, "row.x"), Some(V::I64(7)));
    }

    #[test]
    fn arrays_maps_enums_and_oneofs_decode() {
        let m = round_trip(
            record(json!([
                {"name": "tags", "type": {"type": "array", "items": "string"}},
                {"name": "maybe", "type": {"type": "array", "items": ["null", "long"]}},
                {"name": "opt", "type": ["null", {"type": "array", "items": "long"}]},
                {"name": "attrs", "type": {"type": "map", "values": ["null", "string"]}},
                {"name": "state", "type": {"type": "enum", "name": "State", "symbols": ["new", "done"]}},
                {"name": "either", "type": ["null", "long", "string"]},
                {"name": "big", "type": "string"},
                {"name": "nested", "type": {"type": "record", "name": "Nested", "fields": [
                    {"name": "t", "type": "string"},
                    {"name": "after", "type": "long"}
                ]}}
            ])),
            json!({
                "tags": ["a", "b"],
                "maybe": [1, null, 3],
                "opt": [],
                "attrs": {"k": "v".repeat(150), "z": null},
                "state": "done",
                "either": "text",
                // A long text: its length needs a two-byte varint.
                "big": "x".repeat(300),
                // A nested message and a map entry longer than 127 bytes:
                // their lengths, written when they end, take two bytes.
                "nested": {"t": "y".repeat(200), "after": 5}
            }),
        );
        let list = |v: Option<V>| v.unwrap().as_list().unwrap().to_vec();
        assert_eq!(
            list(get(&m, "tags")),
            [V::String("a".into()), V::String("b".into())]
        );
        let maybe: Vec<Option<V>> = list(get(&m, "maybe"))
            .into_iter()
            .map(|w| get(w.as_message().unwrap(), "value"))
            .collect();
        assert_eq!(maybe, [Some(V::I64(1)), None, Some(V::I64(3))]);
        // An empty array that is present: the wrapper without items.
        let opt = get(&m, "opt").expect("present");
        assert!(
            list(
                get(opt.as_message().unwrap(), "value")
                    .or(Some(V::List(vec![])))
            )
            .is_empty()
        );
        let attrs = get(&m, "attrs").unwrap();
        let attrs = attrs.as_map().unwrap();
        assert_eq!(attrs.len(), 2);
        assert_eq!(get(&m, "state"), Some(V::EnumNumber(1)));
        assert_eq!(get(&m, "either_string"), Some(V::String("text".into())));
        assert_eq!(get(&m, "either_long"), None);
        assert_eq!(get(&m, "big"), Some(V::String("x".repeat(300))));
        assert_eq!(get(&m, "nested.t"), Some(V::String("y".repeat(200))));
        assert_eq!(get(&m, "nested.after"), Some(V::I64(5)));
    }

    /// `value` converted to `schema` and written with `generated`.
    fn proto_bytes(
        schema: &AvroSchema,
        generated: &crate::encoding::proto_schema::Generated,
        value: &serde_json::Value,
    ) -> Vec<u8> {
        let plan = Plan::compile(schema).unwrap();
        let mut out = ProtoOut::with_prefix(&[], &generated.wire);
        convert(value, &plan, &Cx::root(&[]), &mut out).unwrap();
        out.finish().unwrap()
    }

    /// `bytes` decoded with the envelope of the schema text `text`.
    fn decode_text(text: &str, bytes: &[u8]) -> DynamicMessage {
        let dir = tempfile_dir();
        std::fs::write(dir.join("t.proto"), text).unwrap();
        let fds = protox::compile(["t.proto"], [&dir])
            .unwrap_or_else(|e| panic!("{e:?}\n{text}"));
        let pool = DescriptorPool::from_file_descriptor_set(fds).unwrap();
        let file = crate::encoding::proto_schema::parse(text).unwrap();
        let full = format!("{}.{}", file.package, file.messages[0].name);
        let desc = pool.get_message_by_name(&full).unwrap();
        DynamicMessage::decode(desc, bytes).unwrap()
    }

    fn number_of(text: &str, message: &str, field: &str) -> Option<u32> {
        let file = crate::encoding::proto_schema::parse(text).unwrap();
        let m = file.messages.iter().find(|m| m.name == message)?;
        m.items.iter().find_map(|i| match i {
            crate::encoding::proto_schema::Item::Field(f)
                if f.name == field =>
            {
                Some(f.number)
            }
            crate::encoding::proto_schema::Item::Oneof { fields, .. } => {
                fields.iter().find(|f| f.name == field).map(|f| f.number)
            }
            _ => None,
        })
    }

    const INFERRED: &str = "deltaforge.mysql.shop.t.Value";

    fn inferred_schema(
        shape: &super::super::avro_infer::Inferred,
    ) -> AvroSchema {
        AvroSchema::parse_str(&shape.schema_json()).unwrap()
    }

    #[test]
    fn inferred_events_decode_with_nulls_and_mixed_arrays() {
        let mut shape = super::super::avro_infer::Inferred::new(INFERRED);
        let v = json!({
            "op": "c", "before": null, "tenant_id": null,
            "after": {"id": 1, "tags": [1, 2], "mixed": [1, "a", null],
                      "j": {"k": true}}
        });
        shape.absorb(v.as_object().unwrap());
        let schema = inferred_schema(&shape);
        let generated = generate(&schema, &[]).unwrap();
        let text = generated.file.render();
        assert!(!text.contains("tenant_id"), "a null-only field: {text}");
        let m = decode_text(&text, &proto_bytes(&schema, &generated, &v));
        assert_eq!(get(&m, "op"), Some(V::String("c".into())));
        assert_eq!(get(&m, "before"), None);
        assert_eq!(get(&m, "after.id"), Some(V::I64(1)));
        assert_eq!(get(&m, "after.j.k"), Some(V::Bool(true)));
        let tags = get(&m, "after.tags").unwrap();
        assert_eq!(
            get(tags.as_message().unwrap(), "value")
                .unwrap()
                .as_list()
                .unwrap(),
            [V::I64(1), V::I64(2)]
        );
        let mixed = get(&m, "after.mixed").unwrap();
        let items: Vec<(Option<V>, Option<V>)> =
            get(mixed.as_message().unwrap(), "value")
                .unwrap()
                .as_list()
                .unwrap()
                .iter()
                .map(|w| {
                    let w = w.as_message().unwrap();
                    (get(w, "value_long"), get(w, "value_string"))
                })
                .collect();
        assert_eq!(
            items,
            [
                (Some(V::I64(1)), None),
                (None, Some(V::String("a".into()))),
                (None, None)
            ]
        );
    }

    #[test]
    fn a_widened_field_keeps_its_number_and_old_records_still_decode() {
        let mut shape = super::super::avro_infer::Inferred::new(INFERRED);
        let v1 = json!({"after": {"id": 1, "n": 5, "tags": [1], "arr": [7]}});
        shape.absorb(v1.as_object().unwrap());
        let s1 = inferred_schema(&shape);
        let g1 = generate(&s1, &[]).unwrap();
        let t1 = g1.file.render();
        let bytes1 = proto_bytes(&s1, &g1, &v1);

        // id and arr gain a string, tags gain a string item.
        let v2 = json!({"after": {"id": "x", "tags": [2, "b"], "arr": "s"}});
        shape.absorb(v2.as_object().unwrap());
        let s2 = inferred_schema(&shape);
        let prior = crate::encoding::proto_schema::parse(&t1).unwrap();
        let g2 = generate(&s2, &[prior]).unwrap();
        let t2 = g2.file.render();
        let after = "After";
        assert!(number_of(&t1, after, "id").is_some(), "{t1}");
        assert_eq!(
            number_of(&t2, after, "id_long"),
            number_of(&t1, after, "id"),
            "the member of the old type keeps the number: {t2}"
        );
        assert_eq!(number_of(&t2, after, "n"), number_of(&t1, after, "n"));
        assert_eq!(
            number_of(&t2, after, "arr_array"),
            number_of(&t1, after, "arr"),
            "an array keeps its wrapper and number in the oneof: {t2}"
        );
        assert!(!t2.contains("reserved \"id\""), "{t2}");
        // A v1 record decodes with the v2 schema.
        let m = decode_text(&t2, &bytes1);
        assert_eq!(get(&m, "after.id_long"), Some(V::I64(1)));
        assert_eq!(get(&m, "after.n"), Some(V::I64(5)));
        let arr = get(&m, "after.arr_array").expect("the old array");
        assert_eq!(
            get(arr.as_message().unwrap(), "value")
                .unwrap()
                .as_list()
                .unwrap(),
            [V::I64(7)]
        );
        // And a v2 record with its own schema.
        let m = decode_text(&t2, &proto_bytes(&s2, &g2, &v2));
        assert_eq!(get(&m, "after.id_string"), Some(V::String("x".into())));
        // The tags wrapper's field changed type (int64 items to wrapped
        // mixed items): a new number, the old one reserved.
        let (old, new) = (
            number_of(&t1, "After_tags", "value").unwrap(),
            number_of(&t2, "After_tags", "value").unwrap(),
        );
        assert_ne!(old, new, "{t2}");
        assert!(t2.contains(&format!("reserved {old};")), "{t2}");
        let tags = get(&m, "after.tags").unwrap();
        let tags = get(tags.as_message().unwrap(), "value").unwrap();
        assert_eq!(tags.as_list().unwrap().len(), 2, "written under {new}");
    }

    #[test]
    fn a_registered_inferred_schema_seeds_the_same_protobuf_schema() {
        let mut shape = super::super::avro_infer::Inferred::new(INFERRED);
        for v in [
            json!({"op": "c", "before": null, "tenant_id": null,
                   "after": {"id": 1, "tags": [1, null], "mixed": [1, "a"],
                             "j": {"value": {"deep": 1.5}}}}),
            json!({"after": {"id": "x", "o": {"z": 1}}}),
            json!({"after": {"o": "flat"}}),
        ] {
            shape.absorb(v.as_object().unwrap());
        }
        let g = generate(&inferred_schema(&shape), &[]).unwrap();
        let text = g.file.render();
        let file = crate::encoding::proto_schema::parse(&text).unwrap();
        let seeded =
            super::super::avro_infer::Inferred::seeded_proto(INFERRED, &file)
                .unwrap_or_else(|| panic!("not seeded from {text}"));
        let again = generate(&inferred_schema(&seeded), &[file]).unwrap();
        assert_eq!(again.file.render(), text);
        let file = crate::encoding::proto_schema::parse(&text).unwrap();
        assert!(
            super::super::avro_infer::Inferred::seeded_proto(
                "deltaforge.mysql.shop.other.Value",
                &file
            )
            .is_none(),
            "another record"
        );
    }

    #[test]
    fn a_ddl_event_record_decodes() {
        let (_, schema) =
            super::super::avro_schema::build_ddl_schema("mysql").unwrap();
        let generated = generate(&schema, &[]).unwrap();
        let text = generated.file.render();
        let record = json!({
            "mapping_version": 2,
            "ddl": {"ddl_format": 2, "scope": "tables",
                    "objects": [{"kind": "table", "database": "shop", "name": "orders"}],
                    "database": "shop", "session_database": null,
                    "sql": "ALTER TABLE shop.orders ADD COLUMN extra INT"},
            "source": {"version": "t", "connector": "mysql", "name": "p",
                       "ts_ms": 1, "db": "shop", "table": "_ddl"},
            "op": "r", "ts_ms": 1_700_000_000_000_i64,
            "event_id": null, "tenant_id": null, "transaction": null
        });
        let m = decode_text(&text, &proto_bytes(&schema, &generated, &record));
        assert_eq!(get(&m, "mapping_version"), Some(V::I64(2)));
        assert_eq!(
            get(&m, "ddl.sql"),
            Some(V::String(
                "ALTER TABLE shop.orders ADD COLUMN extra INT".into()
            ))
        );
        assert_eq!(get(&m, "ddl.session_database"), None);
        let objects = get(&m, "ddl.objects").unwrap();
        let list = get(objects.as_message().unwrap(), "value").unwrap();
        let first = list.as_list().unwrap()[0].as_message().unwrap().clone();
        assert_eq!(get(&first, "name"), Some(V::String("orders".into())));
        assert_eq!(get(&m, "op"), Some(V::String("r".into())));
    }

    #[test]
    fn a_value_of_the_wrong_kind_fails_before_any_record() {
        let schema = AvroSchema::parse(&record(json!([
            {"name": "u", "type": "string", "deltaforge.source_type": "bigint unsigned"}
        ])))
        .unwrap();
        let generated = generate(&schema, &[]).unwrap();
        let plan = Plan::compile(&schema).unwrap();
        let mut out = ProtoOut::with_prefix(&[], &generated.wire);
        // Text that is not a decimal u64 for a uint64 field.
        convert(&json!({"u": "abc"}), &plan, &Cx::root(&[]), &mut out).unwrap();
        let what = out.finish().unwrap_err();
        assert_eq!(what, "a string");
        // A conversion failure (`sink_conversion_failed`), never an
        // unclassified one.
        assert!(matches!(
            proto_mismatch(what),
            EncodingError::Conversion(super::super::ConversionFailure {
                target_type,
                ..
            }) if target_type == "Protobuf"
        ));
    }
}
