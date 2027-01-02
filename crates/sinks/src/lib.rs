//! Sink implementations for DeltaForge.
//!
//! This crate provides sink implementations for writing CDC events to various
//! destinations. All sinks implement the `Sink` trait from `deltaforge_core`.
//!
//! # Available Sinks
//!
//! - **Kafka**: High-throughput message streaming with idempotent production
//! - **Redis**: Redis Streams for real-time event processing
//!
//! # Design Principles
//!
//! All sinks follow these patterns:
//!
//! - **Retry with backoff**: Transient failures trigger exponential backoff
//! - **Error classification**: Permanent vs transient errors for smart retry
//! - **Credential safety**: All connection strings are redacted in logs
//! - **Graceful shutdown**: Cancellation tokens respected throughout
//! - **Batch optimization**: Efficient batch operations where supported
//!
//! # Example
//!
//! ```ignore
//! use deltaforge_sinks::build_sinks;
//! use tokio_util::sync::CancellationToken;
//!
//! let cancel = CancellationToken::new();
//! let sinks = build_sinks(&pipeline_spec, cancel.clone())?;
//!
//! for sink in &sinks {
//!     sink.send(&event).await?;
//! }
//! ```

use std::sync::Arc;

mod ownership_guard;

/// The wire format of a configured Schema Registry encoding.
pub(crate) fn registry_format(
    format: deltaforge_config::RegistryFormat,
) -> deltaforge_core::encoding::avro::Format {
    use deltaforge_config::RegistryFormat as Cfg;
    use deltaforge_core::encoding::avro::Format;
    match format {
        Cfg::Avro => Format::Avro,
        Cfg::Protobuf => Format::Protobuf,
    }
}

/// The prefix of every ownership record key of `pipeline`'s sinks.
pub fn ownership_prefix(pipeline: &str) -> String {
    format!("{}/", ownership_guard::escape(pipeline))
}

/// Who owns the destinations this process's sinks create: the deployment
/// identity (one per state store) and the store of ownership records.
#[derive(Clone)]
pub struct SinkOwnership {
    pub deployment: String,
    pub store: Arc<dyn deltaforge_core::ownership::OwnershipStore>,
}

impl SinkOwnership {
    /// A deployment that lives only in this process (library use, tests).
    pub fn ephemeral() -> Self {
        SinkOwnership {
            deployment: deltaforge_core::ownership::random_token(),
            store: Arc::new(
                deltaforge_core::ownership::MemoryOwnershipStore::default(),
            ),
        }
    }

    pub(crate) fn guard(
        &self,
        pipeline: &str,
        sink: &str,
    ) -> ownership_guard::OwnershipGuard {
        ownership_guard::OwnershipGuard::new(
            deltaforge_core::ownership::OwnerIdentity {
                deployment: self.deployment.clone(),
                pipeline: pipeline.to_string(),
                sink: sink.to_string(),
            },
            Arc::clone(&self.store),
        )
    }
}
#[doc(hidden)]
pub mod cloud;
mod payload;

use deltaforge_config::{PipelineSpec, SinkCfg, SinkFilter};
use deltaforge_core::ArcDynSink;
use deltaforge_core::encoding::avro::SourceSchemaProvider;
use tokio_util::sync::CancellationToken;

pub mod clickhouse;
pub mod elasticsearch;
pub mod filter;
pub mod http;
pub(crate) mod incident;
pub mod kafka;
pub mod kafka_progress;
pub mod kinesis;
pub mod mysql_target;
pub mod nats;
pub mod postgres;
pub mod preflight;
pub mod pubsub;
pub mod redis;
pub(crate) mod row_key;
pub mod s3;
pub mod secret_resolve;
pub mod sns;
pub mod sqs;
pub use filter::FilteredSink;
pub use http::HttpSink;
pub use kafka::KafkaSink;
pub use nats::NatsSink;
pub use redis::RedisSink;
pub use s3::{S3Sink, build_s3_sink};
pub use secret_resolve::{
    ResolvedSinkCreds, ResolvedSinkSecrets, resolve_sink_secrets,
};

/// The DDL-derived schema provider (Path A) of each sink, by sink id:
/// each provider has its own sink's type options (`unsigned_bigint_mode`,
/// `enum_mode`, `naive_timestamp_mode`), never another sink's.
#[derive(Clone, Default)]
pub struct SinkSchemas(
    std::collections::HashMap<String, Arc<dyn SourceSchemaProvider>>,
);

impl SinkSchemas {
    pub fn new(
        by_sink: std::collections::HashMap<
            String,
            Arc<dyn SourceSchemaProvider>,
        >,
    ) -> Self {
        Self(by_sink)
    }

    /// The provider of sink `id`, if it has one.
    pub fn for_sink(&self, id: &str) -> Option<Arc<dyn SourceSchemaProvider>> {
        self.0.get(id).cloned()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// Build all sinks from a pipeline specification.
///
/// This function creates sink instances for each sink configuration in the
/// pipeline spec. All sinks share the same cancellation token for coordinated
/// shutdown.
///
/// # Arguments
///
/// * `ps` - Pipeline specification containing sink configurations
/// * `cancel` - Cancellation token for graceful shutdown
///
/// # Returns
///
/// A vector of arc-wrapped dynamic sink trait objects, or an error if any
/// sink fails to initialize.
///
/// # Errors
///
/// Returns an error if:
/// - A sink configuration is invalid (e.g., malformed connection string)
/// - A required resource cannot be accessed (e.g., Kafka broker unreachable
///   during initial metadata fetch)
///
/// # Example
///
/// ```ignore
/// use deltaforge_sinks::build_sinks;
/// use tokio_util::sync::CancellationToken;
///
/// let cancel = CancellationToken::new();
/// let sinks = build_sinks(&spec, cancel.clone())?;
///
/// // Send events to all sinks
/// for event in events {
///     for sink in &sinks {
///         sink.send(&event).await?;
///     }
/// }
///
/// // Graceful shutdown
/// cancel.cancel();
/// ```
pub fn build_sinks(
    ps: &PipelineSpec,
    cancel: CancellationToken,
    pipeline: &str,
) -> anyhow::Result<Vec<ArcDynSink>> {
    build_sinks_with_schemas(
        ps,
        cancel,
        pipeline,
        None,
        None,
        None,
        None,
        None,
        None,
        &ResolvedSinkSecrets::default(),
    )
}

/// Build all sinks, optionally injecting a DDL-derived schema provider for
/// Avro encoding (Path A), an Arrow `SchemaResolver` for the S3 sink, and/or a
/// `ClickHouseSchemaResolver` (source columns + PK) for the ClickHouse sink.
#[allow(clippy::too_many_arguments)]
pub fn build_sinks_with_schemas(
    ps: &PipelineSpec,
    cancel: CancellationToken,
    pipeline: &str,
    source_schemas: Option<SinkSchemas>,
    arrow_schema_resolver: Option<s3::SchemaResolver>,
    documents: Option<s3::DocumentResolver>,
    clickhouse_resolver: Option<clickhouse::ClickHouseSchemaResolver>,
    es_resolver: Option<elasticsearch::EsSchemaResolver>,
    ownership: Option<SinkOwnership>,
    secrets: &ResolvedSinkSecrets,
) -> anyhow::Result<Vec<ArcDynSink>> {
    // Public API: NEVER silently omit a configured sink. A durable_v2 S3 sink
    // cannot be built here (it needs async probe/recovery + an injected
    // comparator), so this fails closed rather than returning a list missing it.
    build_sinks_impl(
        ps,
        cancel,
        pipeline,
        source_schemas,
        arrow_schema_resolver,
        documents,
        clickhouse_resolver,
        es_resolver,
        ownership.clone(),
        secrets,
        /* defer_durable_s3 */ false,
    )
}

/// Runner-only builder that DEFERS durable_v2 S3 sinks and exactly-once
/// Kafka sinks (the runner constructs them async with an injected comparator,
/// before the source resumes). All other sinks are built here. Callers MUST then build the deferred durable
/// sinks and validate the final sink set against configuration.
#[allow(clippy::too_many_arguments)]
pub fn build_sinks_deferring_durable_s3(
    ps: &PipelineSpec,
    cancel: CancellationToken,
    pipeline: &str,
    source_schemas: Option<SinkSchemas>,
    arrow_schema_resolver: Option<s3::SchemaResolver>,
    documents: Option<s3::DocumentResolver>,
    clickhouse_resolver: Option<clickhouse::ClickHouseSchemaResolver>,
    es_resolver: Option<elasticsearch::EsSchemaResolver>,
    ownership: Option<SinkOwnership>,
    secrets: &ResolvedSinkSecrets,
) -> anyhow::Result<Vec<ArcDynSink>> {
    build_sinks_impl(
        ps,
        cancel,
        pipeline,
        source_schemas,
        arrow_schema_resolver,
        documents,
        clickhouse_resolver,
        es_resolver,
        ownership.clone(),
        secrets,
        /* defer_durable_s3 */ true,
    )
}

#[allow(clippy::too_many_arguments)]
fn build_sinks_impl(
    ps: &PipelineSpec,
    cancel: CancellationToken,
    pipeline: &str,
    source_schemas: Option<SinkSchemas>,
    arrow_schema_resolver: Option<s3::SchemaResolver>,
    documents: Option<s3::DocumentResolver>,
    clickhouse_resolver: Option<clickhouse::ClickHouseSchemaResolver>,
    es_resolver: Option<elasticsearch::EsSchemaResolver>,
    ownership: Option<SinkOwnership>,
    secrets: &ResolvedSinkSecrets,
    defer_durable_s3: bool,
) -> anyhow::Result<Vec<ArcDynSink>> {
    // Ownership records outlive the process only through the runner's
    // durable store and deployment identity; without them (library use,
    // tests) an ephemeral deployment owns destinations in memory.
    let ownership = ownership.unwrap_or_else(SinkOwnership::ephemeral);
    ps.spec
        .sinks
        .iter()
        .filter_map(|s| {
            // A durable_v2 S3 sink needs the runner's async durable path. Defer
            // it (skip) only when the caller will build it; otherwise fail
            // closed - never silently drop a configured sink.
            if let SinkCfg::S3(cfg) = s {
                if cfg.durability == deltaforge_config::S3Durability::DurableV2
                {
                    if defer_durable_s3 {
                        return None;
                    }
                    return Some(Err(anyhow::anyhow!(
                        "S3 sink '{}' selects durable_v2; it must be built via \
                         the runner's durable path, not build_sinks*",
                        cfg.id
                    )));
                }
            }
            // A MySQL sink is exactly-once: the runner builds it.
            if let SinkCfg::Mysql(cfg) = s {
                if defer_durable_s3 {
                    return None;
                }
                return Some(Err(anyhow::anyhow!(
                    "MySQL sink '{}' is exactly-once; it must be built via \
                     the runner's exactly-once path, not build_sinks*",
                    cfg.id
                )));
            }
            // A PostgreSQL sink is exactly-once: the runner builds it.
            if let SinkCfg::Postgres(cfg) = s {
                if defer_durable_s3 {
                    return None;
                }
                return Some(Err(anyhow::anyhow!(
                    "PostgreSQL sink '{}' is exactly-once; it must be built \
                     via the runner's exactly-once path, not build_sinks*",
                    cfg.id
                )));
            }
            // An exactly-once Kafka sink reads its committed position before
            // the source resumes: the runner builds it (with the same rule).
            if let SinkCfg::Kafka(cfg) = s
                && cfg.exactly_once == Some(true)
            {
                if defer_durable_s3 {
                    return None;
                }
                return Some(Err(anyhow::anyhow!(
                    "Kafka sink '{}' is exactly-once; it must be built via \
                     the runner's exactly-once path, not build_sinks*",
                    cfg.id
                )));
            }
            Some((|| -> anyhow::Result<ArcDynSink> {
                let (sink, filter): (ArcDynSink, Option<SinkFilter>) = match s {
                    SinkCfg::Kafka(cfg) => (
                        Arc::new(
                            KafkaSink::new(
                                cfg,
                                cancel.clone(),
                                pipeline,
                                source_schemas
                                    .as_ref()
                                    .and_then(|s| s.for_sink(&cfg.id)),
                                secrets.for_sink(&cfg.id),
                            )?
                            .with_table_resolver(es_resolver.clone()),
                        ) as ArcDynSink,
                        cfg.filter.clone(),
                    ),
                    SinkCfg::Redis(cfg) => (
                        Arc::new(RedisSink::new(
                            cfg,
                            cancel.clone(),
                            pipeline,
                            source_schemas
                                .as_ref()
                                .and_then(|s| s.for_sink(&cfg.id)),
                            secrets.for_sink(&cfg.id),
                        )?) as ArcDynSink,
                        cfg.filter.clone(),
                    ),
                    SinkCfg::Sqs(cfg) => (
                        Arc::new(sqs::SqsSink::from_cfg(
                            cfg,
                            cancel.clone(),
                            pipeline,
                            source_schemas
                                .as_ref()
                                .and_then(|s| s.for_sink(&cfg.id)),
                            secrets.for_sink(&cfg.id),
                            es_resolver.clone(),
                        )?) as ArcDynSink,
                        cfg.aws.filter.clone(),
                    ),
                    SinkCfg::Sns(cfg) => (
                        Arc::new(sns::SnsSink::from_cfg(
                            cfg,
                            cancel.clone(),
                            pipeline,
                            source_schemas
                                .as_ref()
                                .and_then(|s| s.for_sink(&cfg.id)),
                            secrets.for_sink(&cfg.id),
                            es_resolver.clone(),
                        )?) as ArcDynSink,
                        cfg.aws.filter.clone(),
                    ),
                    SinkCfg::Pubsub(cfg) => (
                        Arc::new(pubsub::PubsubSink::from_cfg(
                            cfg,
                            cancel.clone(),
                            pipeline,
                            source_schemas
                                .as_ref()
                                .and_then(|s| s.for_sink(&cfg.id)),
                            secrets.for_sink(&cfg.id),
                            es_resolver.clone(),
                        )?) as ArcDynSink,
                        cfg.filter.clone(),
                    ),
                    SinkCfg::Kinesis(cfg) => (
                        Arc::new(kinesis::KinesisSink::from_cfg(
                            cfg,
                            cancel.clone(),
                            pipeline,
                            source_schemas
                                .as_ref()
                                .and_then(|s| s.for_sink(&cfg.id)),
                            secrets.for_sink(&cfg.id),
                            es_resolver.clone(),
                        )?) as ArcDynSink,
                        cfg.aws.filter.clone(),
                    ),
                    SinkCfg::Nats(cfg) => (
                        Arc::new(NatsSink::new(
                            cfg,
                            cancel.clone(),
                            pipeline,
                            source_schemas
                                .as_ref()
                                .and_then(|s| s.for_sink(&cfg.id)),
                            secrets.for_sink(&cfg.id),
                        )?) as ArcDynSink,
                        cfg.filter.clone(),
                    ),
                    SinkCfg::Http(cfg) => (
                        Arc::new(HttpSink::new(
                            cfg,
                            cancel.clone(),
                            pipeline,
                            source_schemas
                                .as_ref()
                                .and_then(|s| s.for_sink(&cfg.id)),
                            secrets.for_sink(&cfg.id),
                        )?) as ArcDynSink,
                        cfg.filter.clone(),
                    ),
                    SinkCfg::S3(cfg) => (
                        Arc::new(build_s3_sink(
                            cfg,
                            cancel.clone(),
                            pipeline,
                            arrow_schema_resolver.clone(),
                            documents.clone(),
                            secrets.for_sink(&cfg.id),
                        )?) as ArcDynSink,
                        cfg.filter.clone(),
                    ),
                    SinkCfg::ClickHouse(cfg) => (
                        Arc::new(clickhouse::build_clickhouse_sink(
                            cfg,
                            cancel.clone(),
                            pipeline,
                            clickhouse_resolver.clone(),
                            &ownership,
                            secrets.for_sink(&cfg.id),
                        )?) as ArcDynSink,
                        // v1: ClickHouse sink does not support sink-level filters.
                        None,
                    ),
                    SinkCfg::Elasticsearch(cfg) => (
                        Arc::new(elasticsearch::build_elasticsearch_sink(
                            cfg,
                            cancel.clone(),
                            pipeline,
                            es_resolver.clone(),
                            &ownership,
                            secrets.for_sink(&cfg.id),
                        )?) as ArcDynSink,
                        // v1: Elasticsearch sink does not support sink-level filters.
                        None,
                    ),
                    SinkCfg::Postgres(cfg) => anyhow::bail!(
                        "PostgreSQL sink '{}' is built by the runner",
                        cfg.id
                    ),
                    SinkCfg::Mysql(cfg) => anyhow::bail!(
                        "MySQL sink '{}' is built by the runner",
                        cfg.id
                    ),
                };
                // Only wrap when filter has actual conditions - zero overhead otherwise
                let sink = match filter {
                    Some(f) if f.is_active() => FilteredSink::wrap(sink, f),
                    _ => sink,
                };
                Ok(sink)
            })())
        })
        .collect()
}

/// Build a single sink from configuration.
///
/// Lower-level API for when you need to create a specific sink type
/// without going through the full pipeline spec.
///
/// # Example
///
/// ```ignore
/// let redis_sink = build_sink(&SinkCfg::Redis(redis_cfg), cancel)?;
/// ```
pub fn build_sink(
    cfg: &SinkCfg,
    cancel: CancellationToken,
    pipeline: &str,
) -> anyhow::Result<ArcDynSink> {
    if let SinkCfg::Kafka(k) = cfg
        && k.exactly_once == Some(true)
    {
        anyhow::bail!(
            "Kafka sink '{}' is exactly-once; it must be built via the \
             runner's exactly-once path",
            k.id
        );
    }
    let sink: ArcDynSink = match cfg {
        SinkCfg::Kafka(kafka_cfg) => Arc::new(KafkaSink::new(
            kafka_cfg,
            cancel,
            pipeline,
            None,
            &ResolvedSinkCreds::default(),
        )?) as ArcDynSink,
        SinkCfg::Redis(redis_cfg) => Arc::new(RedisSink::new(
            redis_cfg,
            cancel,
            pipeline,
            None,
            &ResolvedSinkCreds::default(),
        )?) as ArcDynSink,
        SinkCfg::Sqs(c) => Arc::new(sqs::SqsSink::from_cfg(
            c,
            cancel,
            pipeline,
            None,
            &ResolvedSinkCreds::default(),
            None,
        )?) as ArcDynSink,
        SinkCfg::Sns(c) => Arc::new(sns::SnsSink::from_cfg(
            c,
            cancel,
            pipeline,
            None,
            &ResolvedSinkCreds::default(),
            None,
        )?) as ArcDynSink,
        SinkCfg::Pubsub(c) => Arc::new(pubsub::PubsubSink::from_cfg(
            c,
            cancel,
            pipeline,
            None,
            &ResolvedSinkCreds::default(),
            None,
        )?) as ArcDynSink,
        SinkCfg::Kinesis(c) => Arc::new(kinesis::KinesisSink::from_cfg(
            c,
            cancel,
            pipeline,
            None,
            &ResolvedSinkCreds::default(),
            None,
        )?) as ArcDynSink,
        SinkCfg::Nats(nats_sink_cfg) => Arc::new(NatsSink::new(
            nats_sink_cfg,
            cancel,
            pipeline,
            None,
            &ResolvedSinkCreds::default(),
        )?) as ArcDynSink,
        SinkCfg::Http(http_cfg) => Arc::new(HttpSink::new(
            http_cfg,
            cancel,
            pipeline,
            None,
            &ResolvedSinkCreds::default(),
        )?) as ArcDynSink,
        SinkCfg::S3(s3_cfg) => Arc::new(build_s3_sink(
            s3_cfg,
            cancel,
            pipeline,
            None,
            None,
            &ResolvedSinkCreds::default(),
        )?) as ArcDynSink,
        SinkCfg::Elasticsearch(cfg) => {
            Arc::new(elasticsearch::build_elasticsearch_sink(
                cfg,
                cancel,
                pipeline,
                None,
                &SinkOwnership::ephemeral(),
                &ResolvedSinkCreds::default(),
            )?) as ArcDynSink
        }
        SinkCfg::ClickHouse(cfg) => Arc::new(clickhouse::build_clickhouse_sink(
            cfg,
            cancel,
            pipeline,
            None,
            &SinkOwnership::ephemeral(),
            &ResolvedSinkCreds::default(),
        )?) as ArcDynSink,
        SinkCfg::Postgres(cfg) => anyhow::bail!(
            "PostgreSQL sink '{}' is exactly-once and is built by the runner",
            cfg.id
        ),
        SinkCfg::Mysql(cfg) => anyhow::bail!(
            "MySQL sink '{}' is exactly-once and is built by the runner",
            cfg.id
        ),
    };
    Ok(sink)
}

/// An exactly-once Kafka sink, started: its progress topic ensured and its
/// last committed progress record read (`None`: it never committed). The
/// runner reconciles the store with that record before the source resumes.
pub async fn build_exactly_once_kafka_sink(
    cfg: &deltaforge_config::KafkaSinkCfg,
    cancel: CancellationToken,
    pipeline: &str,
    source_schemas: Option<Arc<dyn SourceSchemaProvider>>,
    creds: &ResolvedSinkCreds,
    comparator: Arc<dyn deltaforge_core::CheckpointComparator>,
    table_resolver: Option<elasticsearch::EsSchemaResolver>,
) -> anyhow::Result<(ArcDynSink, Option<kafka_progress::ProgressRecord>)> {
    // Construction initializes the transactional producer (blocking, with
    // retries), as for every Kafka sink built at pipeline start.
    let mut sink =
        KafkaSink::new(cfg, cancel, pipeline, source_schemas, creds)?
            .with_table_resolver(table_resolver);
    let committed = sink.start_exactly_once(comparator).await?;
    let sink: ArcDynSink = Arc::new(sink);
    let sink = match &cfg.filter {
        Some(f) if f.is_active() => FilteredSink::wrap(sink, f.clone()),
        _ => sink,
    };
    Ok((sink, committed))
}

/// A Schema Registry stand-in for the sinks' `protobuf` tests: every
/// registration gets an ID per distinct schema text and is recorded
/// (subject, schema type, text); other requests are not found (no latest
/// schema).
#[cfg(test)]
pub(crate) mod test_registry {
    use std::sync::{Arc, Mutex};

    use deltaforge_core::canonical::{
        CanonicalRow, CanonicalValue, DbValue, IntWidth, TypeMapping,
    };
    use deltaforge_core::{Event, EventId, Op, SourceInfo};
    use prost_reflect::{DescriptorPool, DynamicMessage};
    use serde_json::{Value, json};

    pub(crate) type Seen = Arc<Mutex<Vec<(String, String, String)>>>;

    pub(crate) async fn start() -> (String, Seen) {
        let seen: Seen = Arc::default();
        let register =
            |axum::extract::State(seen): axum::extract::State<Seen>,
             axum::extract::Path(subject): axum::extract::Path<String>,
             axum::Json(body): axum::Json<Value>| async move {
                let kind =
                    body["schemaType"].as_str().unwrap_or("AVRO").to_string();
                let text = body["schema"].as_str().unwrap_or("").to_string();
                let mut seen = seen.lock().unwrap();
                let id = match seen.iter().position(|(_, _, t)| *t == text) {
                    Some(i) => i,
                    None => {
                        seen.push((subject, kind, text));
                        seen.len() - 1
                    }
                };
                axum::Json(json!({ "id": id + 1 }))
            };
        let app = axum::Router::new()
            .route(
                "/subjects/{subject}/versions",
                axum::routing::post(register),
            )
            .with_state(Arc::clone(&seen));
        let listener =
            tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (url, seen)
    }

    /// A `shop.orders` insert without a source schema version (its schema
    /// is inferred): `id` 7, `name` "Ada".
    pub(crate) fn row_event() -> Event {
        let row = CanonicalRow::new(vec![
            (
                "id".to_string(),
                CanonicalValue::Db(DbValue::int(7, IntWidth::W32).unwrap()),
            ),
            (
                "name".to_string(),
                CanonicalValue::Db(DbValue::Text("Ada".into())),
            ),
        ])
        .unwrap();
        Event::new_row(
            EventId::mysql_row_server(1, "binlog.000001", 4, 0),
            SourceInfo {
                version: "t".into(),
                connector: "mysql".into(),
                name: "p".into(),
                ts_ms: 1_700_000_000_000,
                db: "shop".into(),
                schema: None,
                table: "orders".into(),
                snapshot: None,
                position: Default::default(),
            },
            Op::Create,
            None,
            Some(row),
            TypeMapping::V2,
            1_700_000_000_000,
            0,
        )
    }

    /// `bytes` is the Protobuf wire format of [`row_event`] under the one
    /// `PROTOBUF` schema registered.
    pub(crate) fn assert_protobuf(seen: &Seen, bytes: &[u8]) {
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 1, "one schema registered");
        let (_, kind, text) = &seen[0];
        assert_eq!(kind, "PROTOBUF", "{text}");
        assert_eq!(bytes[0], 0, "magic byte");
        assert_eq!(&bytes[1..5], 1u32.to_be_bytes(), "the schema ID");
        assert_eq!(bytes[5], 0, "message indexes [0]");
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("s.proto"), text).unwrap();
        let fds = protox::compile(["s.proto"], [dir.path()]).unwrap();
        let pool = DescriptorPool::from_file_descriptor_set(fds).unwrap();
        let desc = pool
            .get_file_by_name("s.proto")
            .unwrap()
            .messages()
            .next()
            .unwrap();
        let m = DynamicMessage::decode(desc, &bytes[6..]).unwrap();
        let after = m.get_field_by_name("after").unwrap();
        let after = after.as_message().unwrap();
        assert_eq!(
            after.get_field_by_name("id").unwrap().as_i64(),
            Some(7),
            "{text}"
        );
        assert_eq!(
            after.get_field_by_name("name").unwrap().as_str(),
            Some("Ada")
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use deltaforge_config::{KafkaSinkCfg, RedisSinkCfg};

    // Note: Integration tests for sinks require running infrastructure
    // (Kafka, Redis) and are in the tests/ directory.

    #[test]
    #[allow(clippy::type_complexity)]
    fn module_exports_are_available() {
        // Compile-time check that re-exports work
        let _: fn(
            &KafkaSinkCfg,
            CancellationToken,
            &str,
            Option<Arc<dyn SourceSchemaProvider>>,
            &ResolvedSinkCreds,
        ) -> anyhow::Result<KafkaSink> = KafkaSink::new;
        let _: fn(
            &RedisSinkCfg,
            CancellationToken,
            &str,
            Option<Arc<dyn SourceSchemaProvider>>,
            &ResolvedSinkCreds,
        ) -> anyhow::Result<RedisSink> = RedisSink::new;
    }

    #[test]
    fn build_sink_constructs_elasticsearch() {
        use deltaforge_config::{ElasticsearchSinkCfg, EsVersionSource};
        let cfg = SinkCfg::Elasticsearch(ElasticsearchSinkCfg {
            id: "es1".into(),
            url: "http://es:9200".into(),
            index: "t".into(),
            auto_create_index: true,
            id_fields: vec!["id".into()],
            id_separator: "_".into(),
            version_source: EsVersionSource::SourcePosition,
            auth: None,
            tls: None,
            send_timeout_secs: 30,
            required: Some(true),
        });
        let sink = build_sink(&cfg, CancellationToken::new(), "p").unwrap();
        assert_eq!(sink.id(), "es1");
    }
}
