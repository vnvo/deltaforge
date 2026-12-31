use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// Debug helper: show a present inline secret as a redaction, `None` otherwise.
fn redact_opt(v: &Option<String>) -> Option<&'static str> {
    v.as_ref().map(|_| "***REDACTED***")
}

/// Debug helper: show a string map's keys with redacted values (values may be secrets,
/// e.g. HTTP header tokens or Kafka SASL entries). Ordered for stable output.
fn redact_map_values(
    m: &HashMap<String, String>,
) -> std::collections::BTreeMap<&str, &'static str> {
    m.keys().map(|k| (k.as_str(), "***REDACTED***")).collect()
}

// ============================================================================
// Envelope Configuration
// ============================================================================

/// Envelope format for sink serialization.
///
/// Controls the outer structure of serialized events.
/// Since Event is Debezium-compatible at the payload level, envelopes
/// are thin wrappers that add minimal overhead.
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum EnvelopeCfg {
    /// Direct Event serialization (Debezium payload structure).
    /// Output: `{"before":..., "after":..., "source":..., "op":"c", ...}`
    #[default]
    Native,

    /// Full Debezium envelope with payload wrapper.
    /// Output: `{"payload": {"before":..., "after":..., ...}}`
    Debezium,

    /// CloudEvents 1.0 specification.
    /// Output: `{"specversion":"1.0", "type":"prefix.created", "data":{...}}`
    CloudEvents {
        /// Type prefix for the CloudEvents `type` field.
        /// Example: "com.example.cdc" produces "com.example.cdc.created"
        type_prefix: String,
    },
}

// ============================================================================
// Encoding Configuration
// ============================================================================

/// Wire encoding format for sink serialization.
///
/// Controls how the envelope structure is serialized to bytes.
///
/// Supports two YAML forms:
/// - Simple: `encoding: json`
/// - Structured: `encoding: { type: avro, schema_registry_url: "..." }` or
///   `{ type: protobuf, ... }` (the same fields)
// Parsed once per pipeline at config load, never in a hot path, so the size
// difference between the unit `Json` variant and the credential-bearing
// registry variants is not worth a heap indirection.
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Default, PartialEq, Eq, Debug)]
pub enum EncodingCfg {
    /// JSON encoding (UTF-8).
    #[default]
    Json,

    /// Avro encoding with Confluent Schema Registry.
    ///
    /// Produces Confluent wire format: `[0x00][4-byte schema ID][avro payload]`.
    /// Schemas are auto-registered and cached.
    ///
    /// ```yaml
    /// encoding:
    ///   type: avro
    ///   schema_registry_url: "http://localhost:8081"
    ///   subject_strategy: topic_name   # default
    /// ```
    Avro(RegistryEncodingCfg),

    /// Protobuf encoding with Confluent Schema Registry (schema type
    /// `PROTOBUF`).
    ///
    /// Produces Confluent wire format: `[0x00][4-byte schema ID][message
    /// indexes][protobuf payload]`. The schema is generated from the same
    /// envelope and type policy as Avro's; field numbers are kept from the
    /// subject's registered versions.
    Protobuf(RegistryEncodingCfg),
}

/// The encodings that register their schemas with a Schema Registry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RegistryFormat {
    Avro,
    Protobuf,
}

/// The settings of a Schema Registry encoding (`avro` or `protobuf`).
#[derive(Clone, Default, PartialEq, Eq, Deserialize)]
pub struct RegistryEncodingCfg {
    /// Schema Registry URL (Confluent-compatible API).
    pub schema_registry_url: String,

    /// Subject naming strategy for schema registration.
    #[serde(default)]
    pub subject_strategy: SubjectStrategy,

    /// Basic auth username for Schema Registry. **Deprecated** as an inline secret;
    /// prefer `username_ref`.
    #[serde(default)]
    pub username: Option<String>,

    /// Basic auth password for Schema Registry. **Deprecated** as an inline secret;
    /// prefer `password_ref`.
    #[serde(default)]
    pub password: Option<String>,

    /// Reference resolving the Schema Registry username (mutually exclusive with
    /// `username`).
    #[serde(default)]
    pub username_ref: Option<secrets::SecretReference>,

    /// Reference resolving the Schema Registry password (mutually exclusive with
    /// `password`).
    #[serde(default)]
    pub password_ref: Option<secrets::SecretReference>,

    /// How to map MySQL BIGINT UNSIGNED. Default: "string" (safe; Protobuf
    /// writes it as `uint64`, exact).
    /// "long" risks overflow for values >= 2^63.
    #[serde(default)]
    pub unsigned_bigint_mode: Option<String>,

    /// How to map MySQL/PostgreSQL ENUM types. Default: "string" (safe).
    /// "enum" uses an Avro or Protobuf enum (compatibility risk on symbol
    /// changes).
    #[serde(default)]
    pub enum_mode: Option<String>,

    /// How to map naive (timezone-unaware) timestamps. Default: "string" (ISO-8601).
    /// "timestamp" uses timestamp types (semantically misleading for non-UTC).
    #[serde(default)]
    pub naive_timestamp_mode: Option<String>,

    /// The byte bound of the sink's schema cache (prepared table schemas
    /// and registered IDs, a few hundred KB per table): past it the schemas
    /// used least recently are evicted and resolved again. Absent: a sixth
    /// of the process's memory limit, 64 MiB to 4 GiB (1 GiB without a
    /// limit). Within [`AVRO_SCHEMA_CACHE_BYTES`].
    #[serde(default, deserialize_with = "bounded_schema_cache_bytes")]
    pub schema_cache_bytes: Option<u64>,

    /// TLS settings of the Schema Registry connection. The URL scheme
    /// selects TLS (`https://`).
    #[serde(default)]
    pub schema_registry_tls: Option<df_tls::TlsCfg>,
}

impl EncodingCfg {
    /// The Schema Registry settings and format of a registry encoding.
    pub fn registry(&self) -> Option<(&RegistryEncodingCfg, RegistryFormat)> {
        match self {
            EncodingCfg::Json => None,
            EncodingCfg::Avro(c) => Some((c, RegistryFormat::Avro)),
            EncodingCfg::Protobuf(c) => Some((c, RegistryFormat::Protobuf)),
        }
    }

    /// The Schema Registry settings of a registry encoding, mutably.
    pub fn registry_mut(&mut self) -> Option<&mut RegistryEncodingCfg> {
        match self {
            EncodingCfg::Json => None,
            EncodingCfg::Avro(c) | EncodingCfg::Protobuf(c) => Some(c),
        }
    }
}

/// The bounds an Avro sink's `schema_cache_bytes` may take: 16 MiB to
/// 64 GiB (one 250-column table's prepared schema is about 4.3 MB).
pub const AVRO_SCHEMA_CACHE_BYTES: std::ops::RangeInclusive<u64> =
    16 * 1024 * 1024..=64 * 1024 * 1024 * 1024;

fn bounded_schema_cache_bytes<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<Option<u64>, D::Error> {
    let v = Option::<u64>::deserialize(d)?;
    if let Some(n) = v
        && !AVRO_SCHEMA_CACHE_BYTES.contains(&n)
    {
        return Err(serde::de::Error::custom(format!(
            "schema_cache_bytes {n} is outside {}..={}",
            AVRO_SCHEMA_CACHE_BYTES.start(),
            AVRO_SCHEMA_CACHE_BYTES.end()
        )));
    }
    Ok(v)
}

impl std::fmt::Debug for RegistryEncodingCfg {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RegistryEncodingCfg")
            .field("schema_registry_url", &self.schema_registry_url)
            .field("subject_strategy", &self.subject_strategy)
            .field("username", &redact_opt(&self.username))
            .field("password", &redact_opt(&self.password))
            .field("username_ref", &self.username_ref)
            .field("password_ref", &self.password_ref)
            .field("unsigned_bigint_mode", &self.unsigned_bigint_mode)
            .field("enum_mode", &self.enum_mode)
            .field("naive_timestamp_mode", &self.naive_timestamp_mode)
            .field("schema_cache_bytes", &self.schema_cache_bytes)
            .field("schema_registry_tls", &self.schema_registry_tls)
            .finish()
    }
}

impl Serialize for EncodingCfg {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let (c, format) = match self.registry() {
            None => return serializer.serialize_str("json"),
            Some(r) => r,
        };
        use serde::ser::SerializeMap;
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry(
            "type",
            match format {
                RegistryFormat::Avro => "avro",
                RegistryFormat::Protobuf => "protobuf",
            },
        )?;
        map.serialize_entry("schema_registry_url", &c.schema_registry_url)?;
        map.serialize_entry("subject_strategy", &c.subject_strategy)?;
        if let Some(u) = &c.username {
            map.serialize_entry("username", u)?;
        }
        if let Some(p) = &c.password {
            map.serialize_entry("password", p)?;
        }
        if let Some(r) = &c.username_ref {
            map.serialize_entry("username_ref", r)?;
        }
        if let Some(r) = &c.password_ref {
            map.serialize_entry("password_ref", r)?;
        }
        if let Some(v) = &c.unsigned_bigint_mode {
            map.serialize_entry("unsigned_bigint_mode", v)?;
        }
        if let Some(v) = &c.enum_mode {
            map.serialize_entry("enum_mode", v)?;
        }
        if let Some(v) = &c.naive_timestamp_mode {
            map.serialize_entry("naive_timestamp_mode", v)?;
        }
        if let Some(v) = &c.schema_cache_bytes {
            map.serialize_entry("schema_cache_bytes", v)?;
        }
        if let Some(v) = &c.schema_registry_tls {
            map.serialize_entry("schema_registry_tls", v)?;
        }
        map.end()
    }
}

impl<'de> Deserialize<'de> for EncodingCfg {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        use serde::de;

        // Try as string first ("json"), then as map ({ type: avro, ... })
        struct EncodingVisitor;

        impl<'de> de::Visitor<'de> for EncodingVisitor {
            type Value = EncodingCfg;

            fn expecting(
                &self,
                formatter: &mut std::fmt::Formatter<'_>,
            ) -> std::fmt::Result {
                formatter.write_str(
                    r#""json" or { type: "avro" | "protobuf", schema_registry_url: "..." }"#,
                )
            }

            fn visit_str<E: de::Error>(
                self,
                v: &str,
            ) -> Result<Self::Value, E> {
                match v {
                    "json" => Ok(EncodingCfg::Json),
                    "avro" | "protobuf" => Err(de::Error::custom(format!(
                        "{v} encoding requires schema_registry_url; use {{ type: {v}, schema_registry_url: \"...\" }}",
                    ))),
                    other => Err(de::Error::unknown_variant(
                        other,
                        &["json", "avro", "protobuf"],
                    )),
                }
            }

            fn visit_map<A: de::MapAccess<'de>>(
                self,
                map: A,
            ) -> Result<Self::Value, A::Error> {
                #[allow(clippy::large_enum_variant)]
                #[derive(Deserialize)]
                #[serde(tag = "type", rename_all = "lowercase")]
                enum Tagged {
                    Json,
                    Avro(RegistryEncodingCfg),
                    Protobuf(RegistryEncodingCfg),
                }
                let tagged = Tagged::deserialize(
                    de::value::MapAccessDeserializer::new(map),
                )?;
                Ok(match tagged {
                    Tagged::Json => EncodingCfg::Json,
                    Tagged::Avro(c) => EncodingCfg::Avro(c),
                    Tagged::Protobuf(c) => EncodingCfg::Protobuf(c),
                })
            }
        }

        deserializer.deserialize_any(EncodingVisitor)
    }
}

/// Subject naming strategy for Schema Registry.
///
/// Determines how the Schema Registry subject name is derived.
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SubjectStrategy {
    /// `{topic}-value` - one schema per Kafka topic (default, most common).
    #[default]
    TopicName,

    /// `{record_name}` - one schema per record type (requires `record_name` in event).
    RecordName,

    /// `{topic}-{record_name}` - per-topic, per-record schema.
    TopicRecordName,
}

// ============================================================================
// ============================================================================
// Amazon SQS and SNS sink configuration
// ============================================================================

/// The settings the SQS and SNS sinks share. No inline secret: the AWS
/// default provider chain, the `*_ref` secret references, or `role_arn`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AwsMessageCfg {
    /// The AWS region (default: from the provider chain, or the queue URL).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub region: Option<String>,
    /// An endpoint override (an emulator or a VPC endpoint).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    /// A role to assume with the resolved credentials.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role_arn: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access_key_id_ref: Option<secrets::SecretReference>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret_access_key_ref: Option<secrets::SecretReference>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_token_ref: Option<secrets::SecretReference>,
    /// The message key (a `${path}` template): the `df-key` attribute and,
    /// on FIFO, the default message group.
    #[serde(default)]
    pub key: Option<String>,
    /// The FIFO message group (a `${path}` template; default: the key).
    #[serde(default)]
    pub message_group: Option<String>,
    #[serde(default)]
    pub envelope: EnvelopeCfg,
    #[serde(default)]
    pub encoding: EncodingCfg,
    #[serde(default)]
    pub json_wide_integers: deltaforge_core::canonical::render::WideIntegers,
    /// Calls in flight per sink (different keys; default 8).
    #[serde(default)]
    pub max_in_flight: Option<usize>,
    /// The largest message, body and attributes (default 262144).
    #[serde(default)]
    pub max_message_bytes: Option<usize>,
    #[serde(default)]
    pub required: Option<bool>,
    /// How long a batch may take, resends included (default 30).
    #[serde(default)]
    pub send_timeout_secs: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<SinkFilter>,
}

/// An Amazon SQS queue as target.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SqsSinkCfg {
    pub id: String,
    /// The queue URL (a `${path}` template); a FIFO queue's ends in `.fifo`.
    pub queue_url: String,
    #[serde(flatten)]
    pub aws: AwsMessageCfg,
}

/// An Amazon SNS topic as target.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnsSinkCfg {
    pub id: String,
    /// The topic ARN (a `${path}` template); a FIFO topic's ends in `.fifo`.
    pub topic_arn: String,
    #[serde(flatten)]
    pub aws: AwsMessageCfg,
}

/// An Amazon Kinesis data stream as target: exactly one of `stream_name`
/// and `stream_arn`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KinesisSinkCfg {
    pub id: String,
    /// The stream name (a `${path}` template).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stream_name: Option<String>,
    /// The stream ARN (a `${path}` template); it names the region.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stream_arn: Option<String>,
    #[serde(flatten)]
    pub aws: AwsMessageCfg,
}

/// A Google Cloud Pub/Sub topic as target.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PubsubSinkCfg {
    pub id: String,
    /// The Google Cloud project.
    pub project: String,
    /// The topic name (a `${path}` template).
    pub topic: String,
    /// An endpoint override (an emulator or a private endpoint).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    /// A service account key (JSON) as a secret reference (default: the
    /// application default credentials).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credentials_json_ref: Option<secrets::SecretReference>,
    /// Set the ordering key on every message (default true).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ordering: Option<bool>,
    /// The message key (a `${path}` template): the ordering key and the
    /// `df-key` attribute.
    #[serde(default)]
    pub key: Option<String>,
    #[serde(default)]
    pub envelope: EnvelopeCfg,
    #[serde(default)]
    pub encoding: EncodingCfg,
    #[serde(default)]
    pub json_wide_integers: deltaforge_core::canonical::render::WideIntegers,
    /// Calls in flight per sink (different keys; default 8).
    #[serde(default)]
    pub max_in_flight: Option<usize>,
    /// The largest message, data and attributes (default 10000000).
    #[serde(default)]
    pub max_message_bytes: Option<usize>,
    #[serde(default)]
    pub required: Option<bool>,
    /// How long a batch may take, resends included (default 30).
    #[serde(default)]
    pub send_timeout_secs: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<SinkFilter>,
}

// Sink Configurations
// ============================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", content = "config", rename_all = "lowercase")]
pub enum SinkCfg {
    Kafka(KafkaSinkCfg),
    Redis(RedisSinkCfg),
    Nats(NatsSinkCfg),
    Http(HttpSinkCfg),
    S3(S3SinkCfg),
    ClickHouse(ClickHouseSinkCfg),
    Elasticsearch(ElasticsearchSinkCfg),
    /// A PostgreSQL database as target (`docs/src/sinks/postgres.md`).
    Postgres(PostgresSinkCfg),
    /// A MySQL or MariaDB database as target (`docs/src/sinks/mysql.md`).
    Mysql(MysqlSinkCfg),
    /// An Amazon SQS queue (`docs/src/sinks/sqs.md`).
    Sqs(SqsSinkCfg),
    /// An Amazon SNS topic (`docs/src/sinks/sns.md`).
    Sns(SnsSinkCfg),
    /// An Amazon Kinesis data stream (`docs/src/sinks/kinesis.md`).
    Kinesis(KinesisSinkCfg),
    /// A Google Cloud Pub/Sub topic (`docs/src/sinks/pubsub.md`).
    Pubsub(PubsubSinkCfg),
}

impl SinkCfg {
    /// Return the sink's unique identifier.
    /// Whether delivery to this sink is required (the default).
    pub fn required(&self) -> bool {
        match self {
            Self::Kafka(c) => c.required,
            Self::Redis(c) => c.required,
            Self::Nats(c) => c.required,
            Self::Http(c) => c.required,
            Self::S3(c) => c.required,
            Self::ClickHouse(c) => c.required,
            Self::Elasticsearch(c) => c.required,
            Self::Postgres(c) => c.required,
            Self::Mysql(c) => c.required,
            Self::Sqs(c) => c.aws.required,
            Self::Sns(c) => c.aws.required,
            Self::Kinesis(c) => c.aws.required,
            Self::Pubsub(c) => c.required,
        }
        .unwrap_or(true)
    }

    pub fn sink_id(&self) -> &str {
        match self {
            Self::Kafka(c) => &c.id,
            Self::Redis(c) => &c.id,
            Self::Nats(c) => &c.id,
            Self::Http(c) => &c.id,
            Self::S3(c) => &c.id,
            Self::ClickHouse(c) => &c.id,
            Self::Elasticsearch(c) => &c.id,
            Self::Postgres(c) => &c.id,
            Self::Mysql(c) => &c.id,
            Self::Sqs(c) => &c.id,
            Self::Sns(c) => &c.id,
            Self::Kinesis(c) => &c.id,
            Self::Pubsub(c) => &c.id,
        }
    }
    /// Whether the configured sink writes typed columns and so needs complete
    /// rows of a known table (Avro or Protobuf encoding, Parquet files,
    /// ClickHouse): the
    /// configuration side of `Sink::requires_complete_rows`, for checks that
    /// run before any sink is built.
    pub fn needs_complete_rows(&self) -> bool {
        let avro = |e: &EncodingCfg| e.registry().is_some();
        match self {
            Self::Kafka(c) => avro(&c.encoding),
            Self::Redis(c) => avro(&c.encoding),
            Self::Nats(c) => avro(&c.encoding),
            Self::Sqs(c) => avro(&c.aws.encoding),
            Self::Sns(c) => avro(&c.aws.encoding),
            Self::Kinesis(c) => avro(&c.aws.encoding),
            Self::Pubsub(c) => avro(&c.encoding),
            Self::S3(c) => c.format == S3FileFormat::Parquet,
            Self::ClickHouse(_) => true,
            // An unchanged TOAST value is left out of the update: the
            // target row keeps it.
            Self::Postgres(_) | Self::Mysql(_) => false,
            Self::Http(_) | Self::Elasticsearch(_) => false,
        }
    }
}

// ============================================================================
// ClickHouse sink configuration
// ============================================================================

fn default_true() -> bool {
    true
}

fn default_send_timeout_secs() -> u64 {
    30
}

/// Target-table write shape. Selects validation + documents intent; the sink's
/// inserted row layout is identical either way (the target table engine decides
/// change-log vs current-state).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum ChMode {
    /// `ReplacingMergeTree` target - current-state / mirror.
    Upsert,
    /// `MergeTree` target - retain every change (default).
    #[default]
    Changelog,
}

/// Source of the monotonic `_version` used for `ReplacingMergeTree` replacement.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum ChVersionSource {
    /// Source LSN / binlog position (monotonic). Default.
    #[default]
    SourcePosition,
    /// Event `ts_ms` - weaker (ms ties per key are undefined).
    TsMs,
}

/// ClickHouse sink configuration (`type: clickhouse`).
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ClickHouseSinkCfg {
    /// Unique identifier for this sink.
    pub id: String,
    /// HTTP(S) endpoint, e.g. `https://clickhouse:8443` or `http://clickhouse:8123`.
    pub url: String,
    /// Target database.
    pub database: String,
    /// Target table (must be pre-created by the operator in v1).
    pub table: String,
    /// Write shape - see [`ChMode`]. Defaults to `changelog`.
    #[serde(default)]
    pub mode: ChMode,
    /// ClickHouse user. Values support `${ENV_VAR}` expansion. **Deprecated** as an
    /// inline secret; prefer `user_ref`.
    #[serde(default)]
    pub user: Option<String>,
    /// ClickHouse password/key. **Deprecated** as an inline secret; prefer `password_ref`.
    #[serde(default)]
    pub password: Option<String>,
    /// Reference resolving the ClickHouse user (mutually exclusive with `user`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_ref: Option<secrets::SecretReference>,
    /// Reference resolving the ClickHouse password (mutually exclusive with `password`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub password_ref: Option<secrets::SecretReference>,
    /// TLS settings. The URL scheme selects TLS (`https://`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls: Option<df_tls::TlsCfg>,
    /// Where `_version` comes from. Defaults to the source position.
    #[serde(default)]
    pub version_source: ChVersionSource,
    /// Per-batch insert timeout. Timeouts surface as `Backpressure`.
    #[serde(default = "default_send_timeout_secs")]
    pub send_timeout_secs: u64,
    /// Whether delivery is required (blocks) or best-effort (log + continue).
    #[serde(default)]
    pub required: Option<bool>,
    /// Auto-create the target table on first event (default true). Set false to
    /// require a pre-created table (locked-down environments).
    #[serde(default = "default_true")]
    pub auto_create: bool,
    /// The column holding each delivered row's processor-added document
    /// extensions, as a canonical JSON object (`Nullable(String)`, NULL
    /// when the row has none). A source column of this name is refused
    /// before any row is delivered.
    #[serde(default = "default_ch_extensions_column")]
    pub extensions_column: String,
}

fn default_ch_extensions_column() -> String {
    "_extensions".to_string()
}

impl std::fmt::Debug for ClickHouseSinkCfg {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClickHouseSinkCfg")
            .field("id", &self.id)
            .field("url", &self.url)
            .field("database", &self.database)
            .field("table", &self.table)
            .field("mode", &self.mode)
            .field("user", &redact_opt(&self.user))
            .field("password", &redact_opt(&self.password))
            .field("user_ref", &self.user_ref)
            .field("password_ref", &self.password_ref)
            .field("tls", &self.tls)
            .field("version_source", &self.version_source)
            .field("send_timeout_secs", &self.send_timeout_secs)
            .field("required", &self.required)
            .field("auto_create", &self.auto_create)
            .field("extensions_column", &self.extensions_column)
            .finish()
    }
}

// ============================================================================
// Elasticsearch sink configuration
// ============================================================================

fn default_id_separator() -> String {
    "_".to_string()
}

/// Source of the external `version` used for idempotent ES upserts.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum EsVersionSource {
    /// Source LSN / binlog position (monotonic). Default.
    #[default]
    SourcePosition,
    /// Event `ts_ms` - weaker (ms ties per key are undefined).
    TsMs,
}

/// Elasticsearch authentication. Tagged by `type`. Each secret may be inline
/// (**deprecated**) or a reference (`*_ref`); the two are mutually exclusive per field.
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum EsAuth {
    /// HTTP basic auth (self-hosted).
    Basic {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        username: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        password: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        username_ref: Option<secrets::SecretReference>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        password_ref: Option<secrets::SecretReference>,
    },
    /// Elastic Cloud / serverless API key (`Authorization: ApiKey <key>`).
    ApiKey {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        api_key: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        api_key_ref: Option<secrets::SecretReference>,
    },
    /// No auth.
    None,
}

impl std::fmt::Debug for EsAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            EsAuth::Basic {
                username,
                password,
                username_ref,
                password_ref,
            } => f
                .debug_struct("Basic")
                .field("username", &redact_opt(username))
                .field("password", &redact_opt(password))
                .field("username_ref", username_ref)
                .field("password_ref", password_ref)
                .finish(),
            EsAuth::ApiKey {
                api_key,
                api_key_ref,
            } => f
                .debug_struct("ApiKey")
                .field("api_key", &redact_opt(api_key))
                .field("api_key_ref", api_key_ref)
                .finish(),
            EsAuth::None => f.write_str("None"),
        }
    }
}

/// Elasticsearch sink configuration (`type: elasticsearch`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ElasticsearchSinkCfg {
    /// Unique identifier for this sink.
    pub id: String,
    /// HTTP(S) endpoint, e.g. `https://es:9200`. Supports `${ENV}` expansion.
    pub url: String,
    /// Target index name or template (`{db}`, `{schema}`, `{table}`).
    pub index: String,
    /// Create each index with a generated mapping on first use (default true).
    /// Set false to rely on a pre-created index / ES dynamic mapping.
    #[serde(default = "default_true")]
    pub auto_create_index: bool,
    /// Fields forming the document `_id`. Empty → use the source primary key.
    #[serde(default)]
    pub id_fields: Vec<String>,
    /// Separator joining composite `_id` values. Defaults to `_`.
    #[serde(default = "default_id_separator")]
    pub id_separator: String,
    /// Where the external `version` comes from. Defaults to the source position.
    #[serde(default)]
    pub version_source: EsVersionSource,
    /// Authentication. Values support `${ENV_VAR}` expansion.
    #[serde(default)]
    pub auth: Option<EsAuth>,
    /// TLS settings. The URL scheme selects TLS (`https://`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls: Option<df_tls::TlsCfg>,
    /// Per-batch `_bulk` timeout. Timeouts surface as `Backpressure`.
    #[serde(default = "default_send_timeout_secs")]
    pub send_timeout_secs: u64,
    /// Whether delivery is required (blocks) or best-effort (log + continue).
    #[serde(default)]
    pub required: Option<bool>,
}

/// Kafka sink configuration.
///
/// # Example
///
/// ```yaml
/// sinks:
///   - type: kafka
///     config:
///       id: kafka-events
///       brokers: localhost:9092
///       topic: deltaforge-events
///       envelope: debezium
///       encoding: json
///       required: true
///       exactly_once: false
///       send_timeout_secs: 30
///       client_conf:
///         security.protocol: SASL_SSL
///         sasl.mechanism: PLAIN
/// ```
///
/// # CloudEvents Example
///
/// ```yaml
/// sinks:
///   - type: kafka
///     config:
///       id: kafka-cloudevents
///       brokers: localhost:9092
///       topic: events
///       envelope:
///         type: cloudevents
///         type_prefix: "com.example.cdc"
///       encoding: json
/// ```
#[derive(Clone, Serialize, Deserialize)]
pub struct KafkaSinkCfg {
    /// Unique identifier for this sink instance.
    pub id: String,

    /// Comma-separated list of Kafka broker addresses.
    /// Example: "broker1:9092,broker2:9092"
    pub brokers: String,

    /// Target Kafka topic. Supports `${path}` templates for per-event routing.
    /// Examples: `"cdc.${source.table}"`, `"static-topic"`
    pub topic: String,

    /// Message key template for partition affinity.
    /// Supports `${path}` templates. When unset, uses `event.idempotency_key()`.
    /// Examples: `"${after.customer_id}"`, `"${source.table}"`
    #[serde(default)]
    pub key: Option<String>,

    /// Envelope format for event serialization.
    /// Default: native (Debezium payload structure)
    #[serde(default)]
    pub envelope: EnvelopeCfg,

    /// Wire encoding format.
    /// Default: json
    #[serde(default)]
    pub encoding: EncodingCfg,

    /// How native JSON renders 64-bit integers: `string` (default, exact
    /// in every JSON parser) or `number` (exact only for parsers that read
    /// 64-bit integers; JavaScript, `jq` and IEEE-double parsers silently
    /// round values above 2^53). Under `number`, an unsigned value above
    /// i64::MAX is a sink conversion failure. Avro is unaffected.
    #[serde(default)]
    pub json_wide_integers: deltaforge_core::canonical::render::WideIntegers,

    /// Whether this sink must succeed for checkpoint to proceed.
    /// Default: true
    #[serde(default)]
    pub required: Option<bool>,

    /// Exactly-once delivery: a `read_committed` consumer sees every source
    /// change once, across crashes and restarts. Each batch is one Kafka
    /// transaction that also writes the sink's position to `progress_topic`;
    /// a restart resumes from it and never commits a source transaction
    /// twice. Requires `batch.respect_source_tx: true`.
    /// Default: false (idempotent at-least-once)
    #[serde(default)]
    pub exactly_once: Option<bool>,

    /// The compacted topic holding each exactly-once sink's committed
    /// position, keyed `{pipeline}/{sink}`. Created when missing; an
    /// existing one that could drop the last record is refused.
    /// Default: `deltaforge.progress`
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub progress_topic: Option<String>,

    /// `transaction.timeout.ms` of an exactly-once sink, in milliseconds. A
    /// source transaction delivered in pieces (`oversized_tx: split`) is one
    /// Kafka transaction: set this above the time the largest transaction
    /// takes to deliver (rows / throughput), up to the broker's
    /// `transaction.max.timeout.ms`. Only with `exactly_once: true`.
    /// Default: 60000
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transaction_timeout_ms: Option<u64>,

    /// Timeout for individual message sends (seconds).
    /// Default: 30
    #[serde(default)]
    pub send_timeout_secs: Option<u32>,

    /// Raw librdkafka client configuration overrides.
    ///
    /// Keys and values are passed directly to `rdkafka::ClientConfig::set`.
    /// These are applied *after* DeltaForge's own defaults, so user values win.
    ///
    /// Common overrides:
    /// - `security.protocol`: PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL
    /// - `sasl.mechanism`: PLAIN, SCRAM-SHA-256, SCRAM-SHA-512
    /// - `sasl.username`, `sasl.password`: SASL credentials
    /// - `linger.ms`: Batching delay (default: 5)
    /// - `compression.type`: none, gzip, snappy, lz4, zstd (default: lz4)
    /// - `sasl.username`, `sasl.password`: prefer `secret_refs` over inline here.
    #[serde(default)]
    pub client_conf: HashMap<String, String>,

    /// librdkafka config values resolved from references (e.g. `sasl.password`), merged
    /// into `client_conf` at construction. A key present in both `client_conf` and
    /// `secret_refs` is a fail-closed conflict.
    #[serde(
        default,
        skip_serializing_if = "std::collections::HashMap::is_empty"
    )]
    pub secret_refs:
        std::collections::HashMap<String, secrets::SecretReference>,

    /// Optional filter applied before delivery. Events not matching the filter
    /// are silently ignored by this sink.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<SinkFilter>,

    /// Threads that encode an Avro batch's records (default 1: the batch is
    /// encoded on the delivery task). Records keep their order; the batch is
    /// encoded in full before any record is enqueued, as with one thread.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub encode_workers: Option<usize>,
}

/// The progress topic of an exactly-once Kafka sink when none is set.
pub const DEFAULT_PROGRESS_TOPIC: &str = "deltaforge.progress";

impl KafkaSinkCfg {
    /// The topic holding this sink's committed position.
    pub fn progress_topic(&self) -> &str {
        self.progress_topic
            .as_deref()
            .unwrap_or(DEFAULT_PROGRESS_TOPIC)
    }
}

impl std::fmt::Debug for KafkaSinkCfg {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaSinkCfg")
            .field("id", &self.id)
            .field("brokers", &self.brokers)
            .field("topic", &self.topic)
            .field("key", &self.key)
            .field("envelope", &self.envelope)
            .field("encoding", &self.encoding)
            .field("required", &self.required)
            .field("exactly_once", &self.exactly_once)
            .field("progress_topic", &self.progress_topic)
            .field("send_timeout_secs", &self.send_timeout_secs)
            // client_conf may hold SASL creds - redact all values.
            .field("client_conf", &redact_map_values(&self.client_conf))
            .field("secret_refs", &self.secret_refs.keys().collect::<Vec<_>>())
            .field("filter", &self.filter)
            .field("encode_workers", &self.encode_workers)
            .finish()
    }
}

/// Redis Streams sink configuration.
///
/// # Example
///
/// ```yaml
/// sinks:
///   - type: redis
///     config:
///       id: redis-events
///       uri: redis://localhost:6379
///       stream: deltaforge-events
///       envelope: native
///       encoding: json
///       required: true
/// ```
#[derive(Clone, Serialize, Deserialize)]
pub struct RedisSinkCfg {
    /// Unique identifier for this sink instance.
    pub id: String,

    /// Redis connection URI.
    /// Supports: redis://, rediss:// (TLS), redis+sentinel://
    /// Example: "redis://:password@localhost:6379/0". **Deprecated** when it embeds a
    /// password inline; prefer `uri_secret` or a password-less `uri` + `credentials`.
    pub uri: String,

    /// Reference resolving the whole Redis URI (mutually exclusive with `credentials` and
    /// with an inline password in `uri`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uri_secret: Option<secrets::SecretReference>,

    /// Username/password references injected into the (password-less) base `uri`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credentials: Option<crate::CredentialRefsCfg>,

    /// Target Redis Stream name for CDC events. Supports `${path}` templates.
    pub stream: String,

    /// Message key template for the "df-key" stream field.
    /// When unset, uses event_id. Supports `${path}` templates.
    #[serde(default)]
    pub key: Option<String>,

    /// Envelope format for event serialization.
    /// Default: native (Debezium payload structure)
    #[serde(default)]
    pub envelope: EnvelopeCfg,

    /// Wire encoding format.
    /// Default: json
    #[serde(default)]
    pub encoding: EncodingCfg,

    /// How native JSON renders 64-bit integers: `string` (default, exact
    /// in every JSON parser) or `number` (exact only for parsers that read
    /// 64-bit integers; JavaScript, `jq` and IEEE-double parsers silently
    /// round values above 2^53). Under `number`, an unsigned value above
    /// i64::MAX is a sink conversion failure. Avro is unaffected.
    #[serde(default)]
    pub json_wide_integers: deltaforge_core::canonical::render::WideIntegers,

    /// Whether this sink must succeed for checkpoint to proceed.
    /// Default: true
    #[serde(default)]
    pub required: Option<bool>,

    /// Timeout for individual XADD operations (seconds).
    /// Default: 5
    #[serde(default)]
    pub send_timeout_secs: Option<u32>,

    /// Timeout for batch pipeline operations (seconds).
    /// Default: 30
    #[serde(default)]
    pub batch_timeout_secs: Option<u32>,

    /// Timeout for connection establishment (seconds).
    /// Default: 10
    #[serde(default)]
    pub connect_timeout_secs: Option<u32>,

    /// Optional filter applied before delivery. Events not matching the filter
    /// are silently ignored by this sink.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<SinkFilter>,

    /// TLS settings for a `rediss://` URL: CA file, client certificate
    /// and key, or `insecure_skip_verify`. Refused with a plaintext URL.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls: Option<df_tls::TlsCfg>,
}

impl std::fmt::Debug for RedisSinkCfg {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedisSinkCfg")
            .field("id", &self.id)
            .field("uri", &common::dsn::redact_url_password(&self.uri))
            .field("uri_secret", &self.uri_secret)
            .field("credentials", &self.credentials)
            .field("stream", &self.stream)
            .field("key", &self.key)
            .field("envelope", &self.envelope)
            .field("encoding", &self.encoding)
            .field("required", &self.required)
            .field("send_timeout_secs", &self.send_timeout_secs)
            .field("batch_timeout_secs", &self.batch_timeout_secs)
            .field("connect_timeout_secs", &self.connect_timeout_secs)
            .field("filter", &self.filter)
            .field("tls", &self.tls)
            .finish()
    }
}

/// NATS JetStream sink configuration.
///
/// # Example
///
/// ```yaml
/// sinks:
///   - type: nats
///     config:
///       id: nats-events
///       url: nats://localhost:4222
///       subject: cdc.events
///       envelope: native
///       encoding: json
/// ```
#[derive(Clone, Serialize, Deserialize)]
pub struct NatsSinkCfg {
    /// Unique identifier for this sink.
    pub id: String,

    /// NATS server URL (e.g., "nats://localhost:4222").
    /// Supports comma-separated list for cluster connections.
    pub url: String,

    /// Subject to publish events to. Supports `${path}` templates.
    pub subject: String,

    /// Message key stored in NATS header "df-key".
    /// Supports `${path}` templates. Optional, no header if unset.
    #[serde(default)]
    pub key: Option<String>,

    /// Envelope format for event serialization.
    /// Default: native (Debezium payload structure)
    #[serde(default)]
    pub envelope: EnvelopeCfg,

    /// Wire encoding format.
    /// Default: json
    #[serde(default)]
    pub encoding: EncodingCfg,

    /// How native JSON renders 64-bit integers: `string` (default, exact
    /// in every JSON parser) or `number` (exact only for parsers that read
    /// 64-bit integers; JavaScript, `jq` and IEEE-double parsers silently
    /// round values above 2^53). Under `number`, an unsigned value above
    /// i64::MAX is a sink conversion failure. Avro is unaffected.
    #[serde(default)]
    pub json_wide_integers: deltaforge_core::canonical::render::WideIntegers,

    /// Optional JetStream stream name to verify exists.
    /// If provided, the sink will log a warning if the stream doesn't exist.
    #[serde(default)]
    pub stream: Option<String>,

    /// Whether this sink must succeed for checkpoint to proceed.
    /// Default: true
    #[serde(default)]
    pub required: Option<bool>,

    /// Timeout for individual publish operations (seconds).
    /// Default: 5
    #[serde(default)]
    pub send_timeout_secs: Option<u32>,

    /// Timeout for batch publish operations (seconds).
    /// Default: 30
    #[serde(default)]
    pub batch_timeout_secs: Option<u32>,

    /// Timeout for connection establishment (seconds).
    /// Default: 10
    #[serde(default)]
    pub connect_timeout_secs: Option<u32>,

    /// Path to NATS credentials file (.creds).
    #[serde(default)]
    pub credentials_file: Option<String>,

    /// Username for basic authentication.
    #[serde(default)]
    pub username: Option<String>,

    /// Password for basic authentication.
    #[serde(default)]
    pub password: Option<String>,

    /// Token for token-based authentication. **Deprecated** as an inline secret;
    /// prefer `token_ref`.
    #[serde(default)]
    pub token: Option<String>,

    /// Reference resolving the username (mutually exclusive with `username`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub username_ref: Option<secrets::SecretReference>,
    /// Reference resolving the password (mutually exclusive with `password`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub password_ref: Option<secrets::SecretReference>,
    /// Reference resolving the auth token (mutually exclusive with `token`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_ref: Option<secrets::SecretReference>,

    /// Optional filter applied before delivery. Events not matching the filter
    /// are silently ignored by this sink.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<SinkFilter>,

    /// TLS settings for a `tls://` URL: CA file, client certificate
    /// and key, or `insecure_skip_verify`. Refused with a plaintext URL.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls: Option<df_tls::TlsCfg>,
}

impl std::fmt::Debug for NatsSinkCfg {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NatsSinkCfg")
            .field("id", &self.id)
            .field("url", &common::dsn::redact_url_password(&self.url))
            .field("subject", &self.subject)
            .field("key", &self.key)
            .field("envelope", &self.envelope)
            .field("encoding", &self.encoding)
            .field("stream", &self.stream)
            .field("required", &self.required)
            .field("send_timeout_secs", &self.send_timeout_secs)
            .field("batch_timeout_secs", &self.batch_timeout_secs)
            .field("connect_timeout_secs", &self.connect_timeout_secs)
            .field("credentials_file", &self.credentials_file)
            .field("username", &redact_opt(&self.username))
            .field("password", &redact_opt(&self.password))
            .field("token", &redact_opt(&self.token))
            .field("username_ref", &self.username_ref)
            .field("password_ref", &self.password_ref)
            .field("token_ref", &self.token_ref)
            .field("filter", &self.filter)
            .field("tls", &self.tls)
            .finish()
    }
}

/// HTTP/Webhook sink configuration.
///
/// Delivers events via HTTP POST (or PUT) to any URL. Supports dynamic URL
/// templates, custom headers with env var expansion, and optional batch mode.
#[derive(Clone, Serialize, Deserialize)]
pub struct HttpSinkCfg {
    /// Unique identifier for this sink.
    pub id: String,

    /// Target URL. Supports `${path}` templates for per-event routing.
    /// Example: `https://api.example.com/cdc/${source.table}`
    pub url: String,

    /// HTTP method. Default: POST.
    #[serde(default = "default_http_method")]
    pub method: String,

    /// Static headers added to every request. Values support `${ENV_VAR}` expansion.
    /// Example: `{"Authorization": "Bearer ${API_TOKEN}", "X-Source": "deltaforge"}`.
    /// Sensitive header values (tokens, keys) should use `secret_refs` instead of inline.
    #[serde(default)]
    pub headers: std::collections::HashMap<String, String>,

    /// Header values resolved from references, merged into `headers` at construction. A
    /// header name present in both `headers` and `secret_refs` is a fail-closed conflict.
    #[serde(
        default,
        skip_serializing_if = "std::collections::HashMap::is_empty"
    )]
    pub secret_refs:
        std::collections::HashMap<String, secrets::SecretReference>,

    /// TLS settings. The URL scheme selects TLS (`https://`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls: Option<df_tls::TlsCfg>,

    /// Batch mode: if true, send a JSON array of events in one request.
    /// If false (default), send one request per event.
    #[serde(default)]
    pub batch_mode: bool,

    /// Envelope format for event serialization.
    #[serde(default)]
    pub envelope: EnvelopeCfg,

    /// Wire encoding format.
    #[serde(default)]
    pub encoding: EncodingCfg,

    /// How native JSON renders 64-bit integers: `string` (default, exact
    /// in every JSON parser) or `number` (exact only for parsers that read
    /// 64-bit integers; JavaScript, `jq` and IEEE-double parsers silently
    /// round values above 2^53). Under `number`, an unsigned value above
    /// i64::MAX is a sink conversion failure. Avro is unaffected.
    #[serde(default)]
    pub json_wide_integers: deltaforge_core::canonical::render::WideIntegers,

    /// Whether this sink must succeed for checkpoint to proceed.
    #[serde(default)]
    pub required: Option<bool>,

    /// Timeout for individual HTTP requests (seconds). Default: 10.
    #[serde(default)]
    pub send_timeout_secs: Option<u32>,

    /// Timeout for batch operations (seconds). Default: 30.
    #[serde(default)]
    pub batch_timeout_secs: Option<u32>,

    /// Timeout for TCP connection establishment (seconds). Default: 5.
    #[serde(default)]
    pub connect_timeout_secs: Option<u32>,

    /// Optional filter applied before delivery.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<SinkFilter>,
}

impl std::fmt::Debug for HttpSinkCfg {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpSinkCfg")
            .field("id", &self.id)
            .field("url", &common::dsn::redact_url_password(&self.url))
            .field("method", &self.method)
            // Header values may carry tokens - redact all values in Debug.
            .field("headers", &redact_map_values(&self.headers))
            .field("secret_refs", &self.secret_refs.keys().collect::<Vec<_>>())
            .field("tls", &self.tls)
            .field("batch_mode", &self.batch_mode)
            .field("envelope", &self.envelope)
            .field("encoding", &self.encoding)
            .field("required", &self.required)
            .field("send_timeout_secs", &self.send_timeout_secs)
            .field("batch_timeout_secs", &self.batch_timeout_secs)
            .field("connect_timeout_secs", &self.connect_timeout_secs)
            .field("filter", &self.filter)
            .finish()
    }
}

fn default_http_method() -> String {
    "POST".to_string()
}

// ============================================================================
// S3 / Parquet / JSON Lines file sink
// ============================================================================

/// S3 + Parquet (or JSON Lines) sink configuration.
///
/// Writes CDC events to S3-compatible object storage (S3, MinIO, GCS, Azure,
/// local FS) as Parquet or JSON Lines files. Files are partitioned by table +
/// UTC date in Hive style and roll on configurable size / event-count / age
/// thresholds.
///
/// # Example
///
/// ```yaml
/// sinks:
///   - type: s3
///     config:
///       id: orders-lake
///       bucket: my-data-lake
///       prefix: "deltaforge/orders"
///       region: us-east-1
///       endpoint: null              # null for AWS S3; set for MinIO/etc
///       access_key_id: "${S3_ACCESS_KEY}"
///       secret_access_key: "${S3_SECRET_KEY}"
///       format: parquet              # parquet | jsonl
///       compression: snappy          # snappy | gzip | zstd | none
///       file_roll:
///         max_bytes: 268435456       # 256 MiB
///         max_events: 1000000        # 1M
///         max_age_secs: 300          # 5 min
///         idle_age_secs: 600         # 10 min
///       required: true
/// ```
#[derive(Clone, Serialize, Deserialize)]
pub struct S3SinkCfg {
    /// Unique identifier for this sink instance.
    pub id: String,

    /// Target bucket name (S3) or root directory (for `local: true`).
    pub bucket: String,

    /// Prefix prepended to the Hive partition path. Trailing slashes are stripped.
    /// Final layout: `{prefix}/namespace={n}/table={t}/year={y}/month={m:02}/day={d:02}/<ulid>.{ext}`
    #[serde(default)]
    pub prefix: String,

    /// AWS region. Required for AWS S3, ignored by MinIO/local.
    #[serde(default)]
    pub region: Option<String>,

    /// Override endpoint for non-AWS S3 services (MinIO, Ceph, R2, etc.).
    /// Leave `None` for AWS S3.
    #[serde(default)]
    pub endpoint: Option<String>,

    /// Inline access key (supports `${ENV_VAR}` expansion). **Deprecated** as an inline
    /// secret; prefer `access_key_id_ref`, or omit all keys to use the ambient AWS
    /// identity (IAM instance/role credentials).
    #[serde(default)]
    pub access_key_id: Option<String>,

    /// Inline secret key. **Deprecated**; prefer `secret_access_key_ref`.
    #[serde(default)]
    pub secret_access_key: Option<String>,

    /// Optional session token for temporary AWS credentials (STS). **Deprecated** as an
    /// inline secret; prefer `session_token_ref`.
    #[serde(default)]
    pub session_token: Option<String>,

    /// Reference resolving the access key id (mutually exclusive with `access_key_id`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access_key_id_ref: Option<secrets::SecretReference>,
    /// Reference resolving the secret key (mutually exclusive with `secret_access_key`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret_access_key_ref: Option<secrets::SecretReference>,
    /// Reference resolving the session token (mutually exclusive with `session_token`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_token_ref: Option<secrets::SecretReference>,

    /// Use virtual-hosted-style addressing. Defaults to `false` (path-style),
    /// which works for MinIO. Set `true` for AWS S3 with custom domains.
    #[serde(default)]
    pub virtual_hosted_style: bool,

    /// Use local filesystem (`object_store::local::LocalFileSystem`) rooted
    /// at `bucket`. For tests and single-node deployments.
    #[serde(default)]
    pub local: bool,

    /// Output file format.
    #[serde(default)]
    pub format: S3FileFormat,

    /// Compression. Per-format: Parquet supports `snappy` (default), `gzip`,
    /// `zstd`, `none`. JSON Lines supports `gzip` (default) and `none`.
    #[serde(default)]
    pub compression: S3Compression,

    /// File rolling thresholds. A writer is rolled when any threshold fires.
    #[serde(default)]
    pub file_roll: S3FileRoll,

    /// Max seconds to wait for a single `send_batch` to complete inside
    /// the sink. If a batch (including any file rolls + multipart uploads
    /// triggered by it) exceeds this, the sink returns
    /// `SinkError::Backpressure` and the coordinator handles it per the
    /// `required` flag. Bounds worst-case latency contribution to the
    /// pipeline. Default: 60s.
    #[serde(default = "default_s3_send_timeout_secs")]
    pub send_timeout_secs: u32,

    /// Whether this sink must succeed for the checkpoint to advance.
    #[serde(default)]
    pub required: Option<bool>,

    /// Durability mode. Defaults to `durable_v2` (crash-durable, content-addressed,
    /// HEAD-CAS acknowledged): an absent or unspecified value ALWAYS resolves to the
    /// safe path, never legacy. `legacy_rolling` (the time/size-rolled path, which can
    /// lose acknowledged data before a roll) must be selected EXPLICITLY as an
    /// acknowledged rollback/compat mode and emits a prominent startup warning.
    #[serde(default)]
    pub durability: S3Durability,

    /// Optional filter applied before delivery. Events not matching the filter
    /// are silently ignored by this sink.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<SinkFilter>,

    /// TLS settings for an `https://` endpoint: CA file, client
    /// certificate and key, or `insecure_skip_verify`. Refused with an
    /// `http://` endpoint.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls: Option<df_tls::TlsCfg>,
}

impl std::fmt::Debug for S3SinkCfg {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3SinkCfg")
            .field("id", &self.id)
            .field("bucket", &self.bucket)
            .field("prefix", &self.prefix)
            .field("region", &self.region)
            .field("endpoint", &self.endpoint)
            .field("access_key_id", &redact_opt(&self.access_key_id))
            .field("secret_access_key", &redact_opt(&self.secret_access_key))
            .field("session_token", &redact_opt(&self.session_token))
            .field("access_key_id_ref", &self.access_key_id_ref)
            .field("secret_access_key_ref", &self.secret_access_key_ref)
            .field("session_token_ref", &self.session_token_ref)
            .field("virtual_hosted_style", &self.virtual_hosted_style)
            .field("local", &self.local)
            .field("format", &self.format)
            .field("compression", &self.compression)
            .field("file_roll", &self.file_roll)
            .field("send_timeout_secs", &self.send_timeout_secs)
            .field("required", &self.required)
            .field("durability", &self.durability)
            .field("filter", &self.filter)
            .field("tls", &self.tls)
            .finish()
    }
}

/// Durability mode for the S3 sink. Explicit and fail-closed: unknown values are
/// a parse error, and `durable_v2` never falls back to legacy behavior.
#[derive(
    Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq,
)]
#[serde(rename_all = "snake_case")]
pub enum S3Durability {
    /// Time/size-rolled files. Acknowledged data can be lost before a roll, so this is
    /// an explicit, acknowledged rollback/compat mode only (never the default) and is
    /// excluded from the durability guarantees.
    LegacyRolling,
    /// Crash-durable, content-addressed objects acknowledged only after a HEAD
    /// compare-and-swap. The DEFAULT: an unspecified `durability` resolves here.
    #[default]
    DurableV2,
}

#[derive(
    Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq,
)]
#[serde(rename_all = "lowercase")]
pub enum S3FileFormat {
    #[default]
    Parquet,
    Jsonl,
}

#[derive(
    Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq,
)]
#[serde(rename_all = "lowercase")]
pub enum S3Compression {
    None,
    #[default]
    Snappy,
    Gzip,
    Zstd,
}

/// File rolling thresholds. Writer rolls when any threshold is reached.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct S3FileRoll {
    /// Maximum buffered bytes (Parquet estimate / JSONL exact) before rolling.
    #[serde(default = "default_s3_max_bytes")]
    pub max_bytes: u64,

    /// Maximum events written to a single file before rolling.
    #[serde(default = "default_s3_max_events")]
    pub max_events: u64,

    /// Maximum age (seconds) of a writer measured from its first event.
    #[serde(default = "default_s3_max_age_secs")]
    pub max_age_secs: u64,

    /// Idle age (seconds): if no new events arrive within this window, the
    /// writer is rolled. Lets low-volume partitions land data eventually.
    #[serde(default = "default_s3_idle_age_secs")]
    pub idle_age_secs: u64,
}

impl Default for S3FileRoll {
    fn default() -> Self {
        Self {
            max_bytes: default_s3_max_bytes(),
            max_events: default_s3_max_events(),
            max_age_secs: default_s3_max_age_secs(),
            idle_age_secs: default_s3_idle_age_secs(),
        }
    }
}

fn default_s3_max_bytes() -> u64 {
    256 * 1024 * 1024
}
fn default_s3_max_events() -> u64 {
    1_000_000
}
fn default_s3_max_age_secs() -> u64 {
    300
}
fn default_s3_idle_age_secs() -> u64 {
    600
}
fn default_s3_send_timeout_secs() -> u32 {
    60
}

// ============================================================================
// Conversion helpers (config → core types)
// ============================================================================

impl EnvelopeCfg {
    /// Convert to core envelope type.
    pub fn to_envelope_type(&self) -> deltaforge_core::envelope::EnvelopeType {
        match self {
            EnvelopeCfg::Native => {
                deltaforge_core::envelope::EnvelopeType::Native
            }
            EnvelopeCfg::Debezium => {
                deltaforge_core::envelope::EnvelopeType::Debezium
            }
            EnvelopeCfg::CloudEvents { type_prefix } => {
                deltaforge_core::envelope::EnvelopeType::CloudEvents {
                    type_prefix: type_prefix.clone(),
                }
            }
        }
    }
}

impl EncodingCfg {
    /// Convert to core encoding type.
    pub fn to_encoding_type(&self) -> deltaforge_core::encoding::EncodingType {
        match self {
            EncodingCfg::Json => deltaforge_core::encoding::EncodingType::Json,
            // Registry encodings are handled at the sink level (they need
            // async Schema Registry access). The EncodingType returned here
            // is only used for content_type/name.
            EncodingCfg::Avro(_) => {
                deltaforge_core::encoding::EncodingType::Avro
            }
            EncodingCfg::Protobuf(_) => {
                deltaforge_core::encoding::EncodingType::Protobuf
            }
        }
    }
}

/// Filter applied before a sink receives events.
///
/// All configured conditions are AND-ed together. An event must satisfy
/// every condition to be delivered. Omitting a field means "no restriction".
///
/// # Example
///
/// ```yaml
/// sinks:
///   - type: kafka
///     config:
///       id: kafka-business
///       topic: "cdc.${source.table}"
///       filter:
///         exclude_synthetic: true    # drop processor-created events
///
///   - type: kafka
///     config:
///       id: kafka-metrics
///       topic: "_deltaforge.metrics"
///       filter:
///         synthetic_only: true       # only processor-created events
/// ```
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub struct SinkFilter {
    /// Drop all synthetic events (those created by processors, not sourced from a DB).
    /// Mutually exclusive with `synthetic_only`.
    #[serde(default)]
    pub exclude_synthetic: bool,

    /// Drop all non-synthetic events (only deliver processor-created events).
    /// Mutually exclusive with `exclude_synthetic`.
    #[serde(default)]
    pub synthetic_only: bool,

    /// Only deliver events produced by these processor IDs.
    /// Empty = no restriction. Works alongside `synthetic_only`.
    #[serde(default)]
    pub producers: Vec<String>,
}

impl SinkFilter {
    /// Returns true if any filter condition is configured.
    /// Used to skip wrapping sinks when no filtering is needed.
    pub fn is_active(&self) -> bool {
        self.exclude_synthetic
            || self.synthetic_only
            || !self.producers.is_empty()
    }

    /// Returns true if the given event should be delivered to the sink.
    pub fn allows(&self, event: &deltaforge_core::Event) -> bool {
        if self.exclude_synthetic && event.is_synthetic() {
            return false;
        }
        if self.synthetic_only && !event.is_synthetic() {
            return false;
        }
        if !self.producers.is_empty() {
            let producer = event.synthetic.as_deref().unwrap_or("");
            if !self.producers.iter().any(|p| p == producer) {
                return false;
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sqs_and_sns_configs_parse_and_print_no_secret() {
        let y = r#"
- type: sqs
  config:
    id: q
    queue_url: "https://sqs.us-east-1.amazonaws.com/1/orders.fifo"
    region: us-east-1
    key: "${source.table}"
    access_key_id_ref: {provider: env, location: AK}
    secret_access_key_ref: {provider: env, location: SK}
- type: sns
  config:
    id: t
    topic_arn: "arn:aws:sns:us-east-1:1:orders"
    max_in_flight: 4
"#;
        let sinks: Vec<SinkCfg> = serde_yaml::from_str(y).unwrap();
        let SinkCfg::Sqs(q) = &sinks[0] else {
            panic!("{:?}", sinks[0])
        };
        assert!(q.queue_url.ends_with(".fifo"));
        assert_eq!(q.aws.key.as_deref(), Some("${source.table}"));
        assert_eq!(sinks[0].sink_id(), "q");
        assert!(sinks[0].required());
        let SinkCfg::Sns(t) = &sinks[1] else {
            panic!("{:?}", sinks[1])
        };
        assert_eq!(t.aws.max_in_flight, Some(4));
    }

    #[test]
    fn kinesis_config_parses_and_prints_no_secret() {
        let y = r#"
- type: kinesis
  config:
    id: k
    stream_name: "orders"
    key: "${source.table}"
    access_key_id_ref: {provider: env, location: AK}
    secret_access_key_ref: {provider: env, location: SK}
- type: kinesis
  config:
    id: k2
    stream_arn: "arn:aws:kinesis:eu-west-1:1:stream/orders"
    max_message_bytes: 2000
"#;
        let sinks: Vec<SinkCfg> = serde_yaml::from_str(y).unwrap();
        let SinkCfg::Kinesis(k) = &sinks[0] else {
            panic!("{:?}", sinks[0])
        };
        assert_eq!(k.stream_name.as_deref(), Some("orders"));
        assert_eq!(k.stream_arn, None);
        assert_eq!(sinks[0].sink_id(), "k");
        assert!(sinks[0].required());
        let SinkCfg::Kinesis(k2) = &sinks[1] else {
            panic!("{:?}", sinks[1])
        };
        assert!(k2.stream_arn.is_some());
        assert_eq!(k2.aws.max_message_bytes, Some(2000));
    }

    #[test]
    fn pubsub_config_parses_and_prints_no_secret() {
        let y = r#"
- type: pubsub
  config:
    id: g
    project: proj
    topic: "orders-${source.table}"
    ordering: false
    credentials_json_ref: {provider: env, location: GCP_KEY}
"#;
        let sinks: Vec<SinkCfg> = serde_yaml::from_str(y).unwrap();
        let SinkCfg::Pubsub(g) = &sinks[0] else {
            panic!("{:?}", sinks[0])
        };
        assert_eq!(g.project, "proj");
        assert_eq!(g.ordering, Some(false));
        assert!(g.credentials_json_ref.is_some());
        assert_eq!(sinks[0].sink_id(), "g");
        assert!(sinks[0].required());
    }

    fn event(synthetic: Option<&str>) -> deltaforge_core::Event {
        use deltaforge_core::{Event, Op, SourceInfo, SourcePosition};
        let source = SourceInfo {
            version: "t".into(),
            connector: "mysql".into(),
            name: "t".into(),
            db: "db".into(),
            schema: None,
            table: "t".into(),
            ts_ms: 0,
            snapshot: None,
            position: SourcePosition::default(),
        };
        let mut e = Event::new_row(
            deltaforge_core::EventId::mysql_row_server(1, "t", 1, 0),
            source,
            Op::Create,
            None,
            None,
            deltaforge_core::TypeMapping::V2,
            0,
            0,
        );
        e.synthetic = synthetic.map(|s| s.to_string());
        e
    }

    #[test]
    fn sink_filter_is_active_when_any_condition_set() {
        assert!(!SinkFilter::default().is_active());
        assert!(
            SinkFilter {
                exclude_synthetic: true,
                ..Default::default()
            }
            .is_active()
        );
        assert!(
            SinkFilter {
                synthetic_only: true,
                ..Default::default()
            }
            .is_active()
        );
        assert!(
            SinkFilter {
                producers: vec!["p".into()],
                ..Default::default()
            }
            .is_active()
        );
    }

    #[test]
    fn sink_filter_allows_by_synthetic_and_producer() {
        // exclude_synthetic drops synthetic events, keeps real ones.
        let excl = SinkFilter {
            exclude_synthetic: true,
            ..Default::default()
        };
        assert!(!excl.allows(&event(Some("proc"))));
        assert!(excl.allows(&event(None)));

        // synthetic_only keeps synthetic, drops real.
        let only = SinkFilter {
            synthetic_only: true,
            ..Default::default()
        };
        assert!(only.allows(&event(Some("proc"))));
        assert!(!only.allows(&event(None)));

        // producers allow-list: only listed producers pass.
        let prod = SinkFilter {
            producers: vec!["good".into()],
            ..Default::default()
        };
        assert!(prod.allows(&event(Some("good"))));
        assert!(!prod.allows(&event(Some("bad"))));

        // No filter → everything allowed.
        assert!(SinkFilter::default().allows(&event(None)));
    }

    #[test]
    fn parse_native_envelope() {
        let yaml = r#"
            type: native
        "#;
        let cfg: EnvelopeCfg = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(cfg, EnvelopeCfg::Native);
    }

    #[test]
    fn parse_debezium_envelope() {
        let yaml = r#"
            type: debezium
        "#;
        let cfg: EnvelopeCfg = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(cfg, EnvelopeCfg::Debezium);
    }

    #[test]
    fn parse_cloudevents_envelope() {
        let yaml = r#"
            type: cloudevents
            type_prefix: "com.example.cdc"
        "#;
        let cfg: EnvelopeCfg = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(
            cfg,
            EnvelopeCfg::CloudEvents {
                type_prefix: "com.example.cdc".to_string()
            }
        );
    }

    #[test]
    fn parse_kafka_sink_with_envelope() {
        let yaml = r#"
            id: test-kafka
            brokers: localhost:9092
            topic: events
            envelope:
              type: debezium
            encoding: json
        "#;
        let cfg: KafkaSinkCfg = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(cfg.envelope, EnvelopeCfg::Debezium);
        assert_eq!(cfg.encoding, EncodingCfg::Json);
    }

    #[test]
    fn kafka_sink_defaults() {
        let yaml = r#"
            id: test-kafka
            brokers: localhost:9092
            topic: events
        "#;
        let cfg: KafkaSinkCfg = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(cfg.envelope, EnvelopeCfg::Native);
        assert_eq!(cfg.encoding, EncodingCfg::Json);
    }

    #[test]
    fn parse_avro_encoding() {
        let yaml = r#"
            id: test-kafka
            brokers: localhost:9092
            topic: events
            encoding:
              type: avro
              schema_registry_url: "http://localhost:8081"
        "#;
        let cfg: KafkaSinkCfg = serde_yaml::from_str(yaml).unwrap();
        let EncodingCfg::Avro(c) = &cfg.encoding else {
            panic!("expected Avro encoding");
        };
        assert_eq!(c.schema_registry_url, "http://localhost:8081");
        assert_eq!(c.subject_strategy, SubjectStrategy::TopicName);
    }

    #[test]
    fn parse_avro_encoding_with_strategy() {
        let yaml = r#"
            id: test-kafka
            brokers: localhost:9092
            topic: events
            encoding:
              type: avro
              schema_registry_url: "http://sr:8081"
              subject_strategy: record_name
              username: user
              password: pass
        "#;
        let cfg: KafkaSinkCfg = serde_yaml::from_str(yaml).unwrap();
        let EncodingCfg::Avro(c) = &cfg.encoding else {
            panic!("expected Avro encoding");
        };
        assert_eq!(c.subject_strategy, SubjectStrategy::RecordName);
        assert_eq!(c.username.as_deref(), Some("user"));
        assert_eq!(c.password.as_deref(), Some("pass"));
    }

    #[test]
    fn avro_schema_cache_bytes_is_bounded_and_round_trips() {
        let cfg = |bytes: &str| {
            serde_yaml::from_str::<KafkaSinkCfg>(&format!(
                r#"
                id: k
                brokers: b:9092
                topic: t
                encoding:
                  type: avro
                  schema_registry_url: "http://sr:8081"
                  {bytes}
                "#
            ))
        };
        let bound = |c: &KafkaSinkCfg| match &c.encoding {
            EncodingCfg::Avro(c) => c.schema_cache_bytes,
            _ => panic!("expected Avro encoding"),
        };
        assert_eq!(bound(&cfg("").unwrap()), None);
        let set = cfg("schema_cache_bytes: 1073741824").unwrap();
        assert_eq!(bound(&set), Some(1 << 30));
        let again: KafkaSinkCfg =
            serde_yaml::from_str(&serde_yaml::to_string(&set).unwrap())
                .unwrap();
        assert_eq!(bound(&again), Some(1 << 30));
        for out in [
            *AVRO_SCHEMA_CACHE_BYTES.start() - 1,
            *AVRO_SCHEMA_CACHE_BYTES.end() + 1,
        ] {
            let e = cfg(&format!("schema_cache_bytes: {out}")).unwrap_err();
            assert!(e.to_string().contains("schema_cache_bytes"), "{e}");
        }
    }

    #[test]
    fn a_protobuf_encoding_takes_the_registry_fields_and_round_trips() {
        let yaml = r#"
            id: k
            brokers: b:9092
            topic: t
            encoding:
              type: protobuf
              schema_registry_url: "http://sr:8081"
              subject_strategy: topic_record_name
        "#;
        let cfg: KafkaSinkCfg = serde_yaml::from_str(yaml).unwrap();
        let EncodingCfg::Protobuf(c) = &cfg.encoding else {
            panic!("expected Protobuf encoding: {:?}", cfg.encoding);
        };
        assert_eq!(c.schema_registry_url, "http://sr:8081");
        assert_eq!(c.subject_strategy, SubjectStrategy::TopicRecordName);
        assert!(cfg.encoding.registry().is_some());
        let again: KafkaSinkCfg =
            serde_yaml::from_str(&serde_yaml::to_string(&cfg).unwrap())
                .unwrap();
        assert_eq!(again.encoding, cfg.encoding);
        let e = serde_yaml::from_str::<EncodingCfg>("protobuf").unwrap_err();
        assert!(e.to_string().contains("schema_registry_url"), "{e}");
    }

    #[test]
    fn parse_json_string_encoding() {
        // Backward compat: `encoding: json` as bare string
        let yaml = r#"
            id: test-kafka
            brokers: localhost:9092
            topic: events
            encoding: json
        "#;
        let cfg: KafkaSinkCfg = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(cfg.encoding, EncodingCfg::Json);
    }

    #[test]
    fn parse_json_map_encoding() {
        // encoding: { type: json }
        let yaml = r#"
            id: test-kafka
            brokers: localhost:9092
            topic: events
            encoding:
              type: json
        "#;
        let cfg: KafkaSinkCfg = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(cfg.encoding, EncodingCfg::Json);
    }

    #[test]
    fn parse_s3_sink_parquet_default() {
        let yaml = r#"
            id: test-s3
            bucket: my-data-lake
            prefix: deltaforge/orders
            region: us-east-1
            access_key_id: ${S3_KEY}
            secret_access_key: ${S3_SECRET}
            format: parquet
            compression: snappy
            file_roll:
              max_bytes: 268435456
              max_events: 1000000
              max_age_secs: 300
              idle_age_secs: 600
            required: true
        "#;
        let cfg: S3SinkCfg = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(cfg.id, "test-s3");
        assert_eq!(cfg.bucket, "my-data-lake");
        assert_eq!(cfg.prefix, "deltaforge/orders");
        assert_eq!(cfg.region.as_deref(), Some("us-east-1"));
        assert_eq!(cfg.format, S3FileFormat::Parquet);
        assert_eq!(cfg.compression, S3Compression::Snappy);
        assert_eq!(cfg.file_roll.max_bytes, 268_435_456);
        assert_eq!(cfg.file_roll.max_events, 1_000_000);
        assert_eq!(cfg.required, Some(true));
    }

    #[test]
    fn parse_s3_sink_jsonl_gzip_minio() {
        let yaml = r#"
            id: chaos-s3-jsonl
            bucket: deltaforge-test
            prefix: audit
            endpoint: "http://minio:9000"
            region: us-east-1
            access_key_id: minioadmin
            secret_access_key: minioadmin
            format: jsonl
            compression: gzip
        "#;
        let cfg: S3SinkCfg = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(cfg.endpoint.as_deref(), Some("http://minio:9000"));
        assert_eq!(cfg.format, S3FileFormat::Jsonl);
        assert_eq!(cfg.compression, S3Compression::Gzip);
        // Defaults applied where unset.
        assert_eq!(cfg.file_roll.max_bytes, 256 * 1024 * 1024);
        assert!(!cfg.local);
        assert!(!cfg.virtual_hosted_style);
    }

    #[test]
    fn parse_s3_sink_send_timeout_default_and_override() {
        // Default applies when omitted.
        let yaml_default = r#"
            id: t
            bucket: b
        "#;
        let cfg: S3SinkCfg = serde_yaml::from_str(yaml_default).unwrap();
        assert_eq!(cfg.send_timeout_secs, 60);

        // Override is respected.
        let yaml_override = r#"
            id: t
            bucket: b
            send_timeout_secs: 30
        "#;
        let cfg: S3SinkCfg = serde_yaml::from_str(yaml_override).unwrap();
        assert_eq!(cfg.send_timeout_secs, 30);
    }

    #[test]
    fn parse_s3_sink_local_filesystem() {
        let yaml = r#"
            id: local-sink
            bucket: /tmp/deltaforge-out
            local: true
        "#;
        let cfg: S3SinkCfg = serde_yaml::from_str(yaml).unwrap();
        assert!(cfg.local);
        assert_eq!(cfg.bucket, "/tmp/deltaforge-out");
        // Format defaults to parquet
        assert_eq!(cfg.format, S3FileFormat::Parquet);
    }

    #[test]
    fn parse_full_pipeline_with_s3_sink() {
        let yaml = r#"
            sinks:
              - type: s3
                config:
                  id: orders-lake
                  bucket: my-lake
                  prefix: cdc/orders
                  format: parquet
                  compression: snappy
        "#;
        #[derive(serde::Deserialize)]
        struct Holder {
            sinks: Vec<SinkCfg>,
        }
        let h: Holder = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(h.sinks.len(), 1);
        match &h.sinks[0] {
            SinkCfg::S3(c) => {
                assert_eq!(c.id, "orders-lake");
                assert_eq!(c.format, S3FileFormat::Parquet);
            }
            other => panic!("expected S3, got {other:?}"),
        }
    }

    #[test]
    fn parses_clickhouse_sink() {
        let yaml = r#"
            sinks:
              - type: clickhouse
                config:
                  id: ch-orders
                  url: "https://clickhouse:8443"
                  database: analytics
                  table: orders
                  mode: upsert
                  user: default
                  password: "secret"
                  version_source: source_position
                  send_timeout_secs: 45
                  required: true
        "#;
        #[derive(serde::Deserialize)]
        struct Holder {
            sinks: Vec<SinkCfg>,
        }
        let h: Holder = serde_yaml::from_str(yaml).unwrap();
        match &h.sinks[0] {
            SinkCfg::ClickHouse(c) => {
                assert_eq!(c.id, "ch-orders");
                assert_eq!(c.database, "analytics");
                assert_eq!(c.table, "orders");
                assert_eq!(c.mode, ChMode::Upsert);
                assert_eq!(c.version_source, ChVersionSource::SourcePosition);
                assert_eq!(c.send_timeout_secs, 45);
                assert_eq!(c.required, Some(true));
            }
            other => panic!("expected ClickHouse, got {other:?}"),
        }
    }

    fn pg_sink(extra: &str) -> Result<PostgresSinkCfg, String> {
        let yaml = format!("type: postgres\nconfig:\n  id: replica\n{extra}");
        let cfg: SinkCfg =
            serde_yaml::from_str(&yaml).map_err(|e| e.to_string())?;
        let SinkCfg::Postgres(c) = cfg else {
            panic!("not a postgres sink: {cfg:?}");
        };
        c.validate()?;
        Ok(c)
    }

    #[test]
    fn parses_postgres_sink_with_defaults() {
        let c = pg_sink("  dsn: host=t dbname=d user=u\n").unwrap();
        assert_eq!(c.table, "${schema}.${table}");
        assert_eq!(c.progress_table, "public.deltaforge_progress");
        assert!(c.create_tables);
        assert_eq!(c.send_timeout_secs, 30);
        assert!(c.keyless_full_row.is_empty());
        let listed =
            pg_sink("  dsn: d\n  keyless_full_row: [\"shop.audit_*\"]\n")
                .unwrap();
        assert_eq!(listed.keyless_full_row, vec!["shop.audit_*".to_string()]);
        assert!(SinkCfg::Postgres(c.clone()).required());
        assert!(!SinkCfg::Postgres(c).needs_complete_rows());
    }

    #[test]
    fn refuses_postgres_sink_configs_it_cannot_keep_exact() {
        for (extra, why) in [
            ("  table: t_${table}\n", "exactly one of"),
            ("  dsn: d\n  required: false\n", "required: false"),
            ("  dsn: d\n  table: public.orders\n", "${table}"),
            ("  dsn: d\n  send_timeout_secs: 0\n", "greater than 0"),
            ("  dsn: d\n  mode: upsert\n", "unknown field"),
            (
                "  dsn_secret: {provider: env, location: X}\n  credentials: {}\n",
                "cannot be used",
            ),
        ] {
            let err = pg_sink(extra).unwrap_err();
            assert!(err.contains(why), "{extra}: {err}");
        }
    }

    #[test]
    fn clickhouse_defaults() {
        let yaml = r#"
            id: c
            url: "http://ch:8123"
            database: d
            table: t
        "#;
        let c: ClickHouseSinkCfg = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(c.mode, ChMode::Changelog);
        assert_eq!(c.version_source, ChVersionSource::SourcePosition);
        assert_eq!(c.send_timeout_secs, 30);
        assert!(c.tls.is_none());
        assert!(c.auto_create, "auto_create defaults to true");
    }

    #[test]
    fn parses_elasticsearch_sink() {
        let yaml = r#"
            sinks:
              - type: elasticsearch
                config:
                  id: es-orders
                  url: "https://es:9200"
                  index: "cdc-{db}.{table}"
                  auth:
                    type: basic
                    username: elastic
                    password: "secret"
        "#;
        #[derive(serde::Deserialize)]
        struct Holder {
            sinks: Vec<SinkCfg>,
        }
        let h: Holder = serde_yaml::from_str(yaml).unwrap();
        match &h.sinks[0] {
            SinkCfg::Elasticsearch(c) => {
                assert_eq!(c.id, "es-orders");
                assert_eq!(c.index, "cdc-{db}.{table}");
                assert!(c.auto_create_index, "auto_create_index defaults true");
                assert_eq!(c.id_separator, "_", "id_separator defaults _");
                assert_eq!(c.version_source, EsVersionSource::SourcePosition);
                assert!(matches!(c.auth, Some(EsAuth::Basic { .. })));
            }
            other => panic!("expected Elasticsearch, got {other:?}"),
        }
        assert_eq!(h.sinks[0].sink_id(), "es-orders");
    }

    #[test]
    fn elasticsearch_defaults() {
        let yaml = r#"
            id: e
            url: "http://es:9200"
            index: "t"
        "#;
        let c: ElasticsearchSinkCfg = serde_yaml::from_str(yaml).unwrap();
        assert!(c.auto_create_index);
        assert_eq!(c.id_separator, "_");
        assert!(c.id_fields.is_empty());
        assert_eq!(c.version_source, EsVersionSource::SourcePosition);
        assert_eq!(c.send_timeout_secs, 30);
        assert!(c.auth.is_none());
        assert!(c.tls.is_none());
    }

    #[test]
    fn s3_durability_defaults_to_durable_and_legacy_is_explicit() {
        // An unspecified durability ALWAYS resolves to the safe path (durable_v2),
        // never legacy.
        let base = r#"
            id: s
            bucket: b
            prefix: p
        "#;
        let c: S3SinkCfg = serde_yaml::from_str(base).unwrap();
        assert_eq!(c.durability, S3Durability::DurableV2);

        // durable_v2 can be named explicitly too.
        let durable = format!("{base}\n            durability: durable_v2\n");
        let c: S3SinkCfg = serde_yaml::from_str(&durable).unwrap();
        assert_eq!(c.durability, S3Durability::DurableV2);

        // legacy_rolling is an explicit, acknowledged rollback/compat mode.
        let legacy =
            format!("{base}\n            durability: legacy_rolling\n");
        let c: S3SinkCfg = serde_yaml::from_str(&legacy).unwrap();
        assert_eq!(c.durability, S3Durability::LegacyRolling);

        // An unknown value is a parse error (fail closed, no silent fallback).
        let bad = format!("{base}\n            durability: durable\n");
        assert!(serde_yaml::from_str::<S3SinkCfg>(&bad).is_err());
    }
}

// ============================================================================
// PostgreSQL sink configuration
// ============================================================================

fn default_pg_sink_table() -> String {
    "${schema}.${table}".to_string()
}

fn default_pg_progress_table() -> String {
    "public.deltaforge_progress".to_string()
}

/// What the PostgreSQL sink writes for a MySQL zero date.
#[derive(
    Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq,
)]
#[serde(rename_all = "lowercase")]
pub enum PgZeroDates {
    /// Stop the pipeline (the value is never changed silently).
    #[default]
    Fail,
    /// Write NULL.
    Null,
}

/// PostgreSQL sink configuration (`type: postgres`): keeps each target table
/// equal to its source table, exactly once (`docs/src/sinks/postgres.md`).
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PostgresSinkCfg {
    /// Unique identifier for this sink.
    pub id: String,
    /// Inline connection string (may embed credentials). Exactly one of
    /// `dsn` or `dsn_secret` must be set. TLS follows its libpq settings
    /// (`sslmode`, `sslrootcert`; default `verify-full`), as for the source.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dsn: Option<String>,
    /// Reference to a secret holding the entire DSN.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dsn_secret: Option<secrets::SecretReference>,
    /// Referenced username/password for a `dsn` without credentials.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credentials: Option<super::SourceCredentialsCfg>,
    /// The target table of a source table: `${db}`, `${schema}` and
    /// `${table}` are the source's names (`${schema}` is the source schema
    /// for a PostgreSQL source and the database for a MySQL source). The
    /// result is `schema.table` in the target database.
    #[serde(default = "default_pg_sink_table")]
    pub table: String,
    /// Create a missing target table from the source table (default true).
    #[serde(default = "default_true")]
    pub create_tables: bool,
    /// The table holding the sink's progress row and fence, as
    /// `schema.table` (created when missing).
    #[serde(default = "default_pg_progress_table")]
    pub progress_table: String,
    /// Per-batch timeout of the target transaction, in seconds.
    #[serde(default = "default_send_timeout_secs")]
    pub send_timeout_secs: u64,
    /// A MySQL zero date or date-time (`0000-00-00`), which PostgreSQL
    /// cannot hold: `fail` (default) stops the pipeline, `null` writes NULL.
    #[serde(default)]
    pub zero_dates: PgZeroDates,
    /// Source tables without a primary key that the sink takes anyway
    /// (patterns, `schema.table` or `database.table`, `*` allowed): an
    /// update or delete changes one row whose old values all match. Needs
    /// complete old row images (PostgreSQL `REPLICA IDENTITY FULL`, MySQL
    /// `binlog_row_image=FULL`); each update and delete scans the table.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub keyless_full_row: Vec<String>,
    /// Must stay required (the default): the target is kept exactly equal
    /// to the source, and an optional sink could fall behind for good.
    #[serde(default)]
    pub required: Option<bool>,
}

impl PostgresSinkCfg {
    /// Refuses a configuration the sink cannot keep exact.
    pub fn validate(&self) -> Result<(), String> {
        let id = &self.id;
        match (&self.dsn, &self.dsn_secret) {
            (Some(_), Some(_)) | (None, None) => {
                return Err(format!(
                    "postgres sink {id}: set exactly one of `dsn` or `dsn_secret`"
                ));
            }
            _ => {}
        }
        if self.dsn_secret.is_some() && self.credentials.is_some() {
            return Err(format!(
                "postgres sink {id}: `credentials` cannot be used with `dsn_secret`"
            ));
        }
        if self.required == Some(false) {
            return Err(format!(
                "postgres sink {id}: `required: false` is not supported (the \
                 target must stay exactly equal to the source)"
            ));
        }
        if !self.table.contains("${table}") {
            return Err(format!(
                "postgres sink {id}: `table` must contain `${{table}}`, so that \
                 each source table has its own target table"
            ));
        }
        if self.send_timeout_secs == 0 {
            return Err(format!(
                "postgres sink {id}: `send_timeout_secs` must be greater than 0"
            ));
        }
        Ok(())
    }
}

impl std::fmt::Debug for PostgresSinkCfg {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostgresSinkCfg")
            .field("id", &self.id)
            .field("dsn", &super::debug_dsn(&self.dsn))
            .field("dsn_secret", &self.dsn_secret)
            .field("credentials", &self.credentials)
            .field("table", &self.table)
            .field("create_tables", &self.create_tables)
            .field("progress_table", &self.progress_table)
            .field("send_timeout_secs", &self.send_timeout_secs)
            .field("zero_dates", &self.zero_dates)
            .field("keyless_full_row", &self.keyless_full_row)
            .field("required", &self.required)
            .finish()
    }
}

// ============================================================================
// MySQL sink configuration
// ============================================================================

fn default_mysql_progress_table() -> String {
    "deltaforge.deltaforge_progress".to_string()
}

/// MySQL or MariaDB sink configuration (`type: mysql`): keeps each target
/// table equal to its source table, exactly once (`docs/src/sinks/mysql.md`).
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct MysqlSinkCfg {
    /// Unique identifier for this sink.
    pub id: String,
    /// Connection URL (`mysql://user:pass@host:3306/`). TLS follows its
    /// settings (`ssl-mode`, `ssl-ca`), as for the source. Exactly one of
    /// `dsn` or `dsn_secret` must be set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dsn: Option<String>,
    /// Reference to a secret holding the entire URL.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dsn_secret: Option<secrets::SecretReference>,
    /// Referenced username/password for a `dsn` without credentials.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credentials: Option<super::SourceCredentialsCfg>,
    /// The target table of a source table, `database.table`: `${db}`,
    /// `${schema}` and `${table}` are the source's names (`${schema}` is the
    /// source schema of a PostgreSQL source and the database of a MySQL
    /// source). Must contain `${table}`.
    #[serde(default = "default_pg_sink_table")]
    pub table: String,
    /// Create a missing target table (and its database) (default true).
    #[serde(default = "default_true")]
    pub create_tables: bool,
    /// The table of the progress rows, as `database.table` (created when
    /// missing).
    #[serde(default = "default_mysql_progress_table")]
    pub progress_table: String,
    /// Per-batch timeout of the target transaction, in seconds.
    #[serde(default = "default_send_timeout_secs")]
    pub send_timeout_secs: u64,
    /// Source tables without a primary key that the sink takes anyway
    /// (patterns): an update or delete changes one row whose old values
    /// all match.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub keyless_full_row: Vec<String>,
    /// Must stay required (the default).
    #[serde(default)]
    pub required: Option<bool>,
}

impl MysqlSinkCfg {
    /// Refuses a configuration the sink cannot keep exact.
    pub fn validate(&self) -> Result<(), String> {
        let id = &self.id;
        match (&self.dsn, &self.dsn_secret) {
            (Some(_), Some(_)) | (None, None) => {
                return Err(format!(
                    "mysql sink {id}: set exactly one of `dsn` or `dsn_secret`"
                ));
            }
            _ => {}
        }
        if self.dsn_secret.is_some() && self.credentials.is_some() {
            return Err(format!(
                "mysql sink {id}: `credentials` cannot be used with `dsn_secret`"
            ));
        }
        if self.required == Some(false) {
            return Err(format!(
                "mysql sink {id}: `required: false` is not supported (the \
                 target must stay exactly equal to the source)"
            ));
        }
        if !self.table.contains("${table}") {
            return Err(format!(
                "mysql sink {id}: `table` must contain `${{table}}`"
            ));
        }
        if self.send_timeout_secs == 0 {
            return Err(format!(
                "mysql sink {id}: `send_timeout_secs` must be greater than 0"
            ));
        }
        if !self.progress_table.contains('.') {
            return Err(format!(
                "mysql sink {id}: `progress_table` must be database.table"
            ));
        }
        Ok(())
    }
}

impl std::fmt::Debug for MysqlSinkCfg {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MysqlSinkCfg")
            .field("id", &self.id)
            .field("dsn", &super::debug_dsn(&self.dsn))
            .field("dsn_secret", &self.dsn_secret)
            .field("credentials", &self.credentials)
            .field("table", &self.table)
            .field("create_tables", &self.create_tables)
            .field("progress_table", &self.progress_table)
            .field("send_timeout_secs", &self.send_timeout_secs)
            .field("keyless_full_row", &self.keyless_full_row)
            .field("required", &self.required)
            .finish()
    }
}
