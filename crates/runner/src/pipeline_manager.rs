use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::coordinator::{
    Coordinator, PauseState, SchemaSensorState, build_barrier_fn,
    build_commit_fn,
};
use crate::replay_controller::{
    CoordinatorReplayDelivery, PauseIngestionControl, ReplayController,
};
use crate::replay_gate::ReplaySinkGate;
use crate::replay_job::{
    EncoderSchemaPolicy, ReplayJob, ReplayJobStore, ReplayPhase,
};
use crate::replay_worker::ReplayDelivery;
use crate::schema_provider::SchemaLoaderAdapter;
use anyhow::{Context, Result};
use async_trait::async_trait;
use checkpoints::{CheckpointError, CheckpointResult, CheckpointStore};
use deltaforge_core::CheckpointOrder;

// ── Per-sink checkpoint proxy ────────────────────────────────────────────────

/// Comparison function for opaque checkpoint bytes.
/// Each source provides its own implementation via `Source::compare_checkpoints`.
pub(crate) type CheckpointCmpFn =
    Arc<dyn Fn(&[u8], &[u8]) -> CheckpointOrder + Send + Sync>;

/// Whether opaque checkpoint bytes are a snapshot position
/// (`Source::checkpoint_is_snapshot`).
type IsSnapshotFn = Arc<dyn Fn(&[u8]) -> bool + Send + Sync>;

/// The sinks a source leaves out of the resume fold
/// (`Source::resume_exclusions`).
type ExclusionsFn = Arc<dyn Fn() -> Vec<String> + Send + Sync>;

/// Startup/recovery error for two per-sink checkpoints the source cannot order.
/// Carries the affected checkpoint keys so an operator can locate the corrupt or
/// incompatible entries.
fn incomparable_checkpoint_error(
    source_id: &str,
    key_a: &str,
    key_b: &str,
) -> CheckpointError {
    CheckpointError::Data(format!(
        "cannot determine resume position for source '{source_id}': per-sink \
         checkpoints '{key_a}' and '{key_b}' are incomparable (malformed or \
         from different lineages); refusing to choose a checkpoint"
    ))
}

/// Whether the source must send complete rows: the strictest sink decides,
/// so one sink that needs them is enough.
fn complete_rows_required(sinks: &[deltaforge_core::ArcDynSink]) -> bool {
    sinks.iter().any(|s| s.requires_complete_rows())
}

/// A pipeline's commit policy and sink cohort for its source (an unset policy
/// is `Required`, as the delivery task applies it).
pub fn snapshot_cohort(
    policy: Option<&deltaforge_config::CommitPolicy>,
    sinks: &[deltaforge_core::ArcDynSink],
) -> deltaforge_core::SnapshotCohort {
    use deltaforge_config::CommitPolicy;
    use deltaforge_core::CohortPolicy;
    deltaforge_core::SnapshotCohort {
        policy: match policy {
            Some(CommitPolicy::All) => CohortPolicy::All,
            Some(CommitPolicy::Required) | None => CohortPolicy::Required,
            Some(CommitPolicy::Quorum { quorum }) => {
                CohortPolicy::Quorum(u32::try_from(*quorum).unwrap_or(u32::MAX))
            }
        },
        sinks: sinks
            .iter()
            .map(|s| deltaforge_core::CohortSink {
                id: s.id().to_string(),
                required: s.required(),
            })
            .collect(),
    }
}

/// [`snapshot_cohort`] of a pipeline spec: its commit policy and its sinks
/// as configured. The cohort a running pipeline freezes and the one a
/// recovery plan binds come from here.
pub fn snapshot_cohort_of(
    spec: &deltaforge_config::PipelineSpec,
) -> deltaforge_core::SnapshotCohort {
    let mut cohort = snapshot_cohort(spec.spec.commit_policy.as_ref(), &[]);
    cohort.sinks = spec
        .spec
        .sinks
        .iter()
        .map(|s| deltaforge_core::CohortSink {
            id: s.sink_id().to_string(),
            required: s.required(),
        })
        .collect();
    cohort
}

/// Wraps a [`CheckpointStore`] to present the **minimum** per-sink checkpoint
/// when the source calls `get_raw(source_id)`.
///
/// Per-sink checkpoints are stored as `"{source_id}::sink::{sink_id}"`.
/// On `get_raw(source_id)`, this wrapper reads all per-sink keys and returns
/// the smallest (earliest) checkpoint so the source replays from the position
/// that the slowest sink needs.
///
/// Uses the source-provided comparison function for correctness - different
/// sources have different checkpoint formats (MySQL file:pos, Postgres LSN)
/// that cannot be compared lexicographically.
pub struct PerSinkCheckpointProxy {
    inner: Arc<dyn CheckpointStore>,
    source_id: String,
    cmp_fn: CheckpointCmpFn,
    /// Whether a checkpoint is a snapshot position
    /// (`Source::checkpoint_is_snapshot`).
    is_snapshot: IsSnapshotFn,
    /// The sinks left out of the fold while they hold a snapshot position
    /// (`Source::resume_exclusions`: behind a durably completed generation).
    exclusions: ExclusionsFn,
    /// Bumped by the coordinator after each persisted per-sink checkpoint
    /// commit, so the source refreshes WAL feedback change-driven rather than
    /// reading the store per event. Defaults to an unshared generation (never
    /// bumped), leaving a proxy built without wiring to the source's fallback.
    generation: checkpoints::CheckpointGeneration,
    /// The pipeline's configured sinks: each gets a checkpoint at the start
    /// position before the source delivers (`initialize_sink_checkpoints`).
    sinks: Vec<String>,
}

impl PerSinkCheckpointProxy {
    /// Build the proxy for a source, wiring the fold to the source's own
    /// `compare_checkpoints`. This is the exact production wiring used by the
    /// pipeline build path, exposed so integration tests can exercise the real
    /// resume-position computation.
    pub fn for_source(
        inner: Arc<dyn CheckpointStore>,
        source_id: String,
        source: &Arc<dyn deltaforge_core::Source>,
    ) -> Self {
        let (cmp, snap, excl) =
            (Arc::clone(source), Arc::clone(source), Arc::clone(source));
        Self {
            inner,
            source_id,
            cmp_fn: Arc::new(move |a, b| cmp.compare_checkpoints(a, b)),
            is_snapshot: Arc::new(move |raw| snap.checkpoint_is_snapshot(raw)),
            exclusions: Arc::new(move || excl.resume_exclusions()),
            generation: checkpoints::CheckpointGeneration::new(),
            sinks: Vec::new(),
        }
    }

    /// The pipeline's configured sinks, initialized at the start position.
    #[must_use]
    pub fn with_sinks(mut self, sinks: Vec<String>) -> Self {
        self.sinks = sinks;
        self
    }

    /// Wire the coordinator's checkpoint generation so WAL-feedback refreshes
    /// are change-driven.
    #[must_use]
    pub fn with_checkpoint_generation(
        mut self,
        generation: checkpoints::CheckpointGeneration,
    ) -> Self {
        self.generation = generation;
        self
    }
}

#[async_trait]
impl CheckpointStore for PerSinkCheckpointProxy {
    fn checkpoint_changes(
        &self,
    ) -> Option<tokio::sync::watch::Receiver<checkpoints::CheckpointChange>>
    {
        Some(self.generation.subscribe())
    }

    fn manages_per_sink_checkpoints(&self) -> bool {
        // The source's resume position is the minimum of the coordinator's per-sink
        // checkpoints (written only after sink acknowledgement), so the source must not
        // persist its own read position as the aggregate checkpoint.
        true
    }

    async fn get_raw(&self, key: &str) -> CheckpointResult<Option<Vec<u8>>> {
        if key == self.source_id {
            let prefix = format!("{}::sink::", self.source_id);
            let keys = self.inner.list_with_prefix(&prefix).await?;
            if keys.is_empty() {
                // Fallback: check legacy checkpoint key (pre per-sink format).
                // This allows seamless migration - old pipelines that saved
                // checkpoints under the plain source_id key still work.
                return self.inner.get_raw(key).await;
            }
            // Fold to the minimum (earliest) per-sink checkpoint. Fails closed:
            // any pair the source cannot order (malformed bytes, or - once
            // lineage tokens exist - cross-lineage positions) returns an error
            // naming the affected keys, rather than silently skipping one and
            // resuming ahead of the sink that needs it.
            //
            // A sink the source proved behind a durably completed snapshot
            // generation (`resume_exclusions`) is left out while it still
            // holds a snapshot position, so it never pulls the stream back
            // into that snapshot (snapshot design, section 6.3). Nothing is
            // left out on checkpoint shape alone.
            let excluded = (self.exclusions)();
            let mut stored = Vec::with_capacity(keys.len());
            for k in &keys {
                if let Some(data) = self.inner.get_raw(k).await? {
                    let sink = k.strip_prefix(&prefix).unwrap_or(k);
                    if excluded.iter().any(|e| e == sink)
                        && (self.is_snapshot)(&data)
                    {
                        continue;
                    }
                    stored.push((k, data));
                }
            }
            let mut min_data: Option<Vec<u8>> = None;
            let mut min_key: Option<String> = None;
            for (k, data) in stored {
                match min_data {
                    None => {
                        // Validate a lone checkpoint via self-comparison: a
                        // well-formed checkpoint is reflexively Equal, a
                        // malformed one is Incomparable. This catches a single
                        // corrupt per-sink checkpoint that never reaches a
                        // pairwise comparison below.
                        if (self.cmp_fn)(&data, &data)
                            == CheckpointOrder::Incomparable
                        {
                            return Err(incomparable_checkpoint_error(
                                &self.source_id,
                                k,
                                k,
                            ));
                        }
                        min_data = Some(data);
                        min_key = Some(k.clone());
                    }
                    Some(ref prev) => match (self.cmp_fn)(&data, prev) {
                        CheckpointOrder::Before => {
                            min_data = Some(data);
                            min_key = Some(k.clone());
                        }
                        CheckpointOrder::Equal | CheckpointOrder::After => {}
                        CheckpointOrder::Incomparable => {
                            return Err(incomparable_checkpoint_error(
                                &self.source_id,
                                min_key.as_deref().unwrap_or("?"),
                                k,
                            ));
                        }
                    },
                }
            }
            return Ok(min_data);
        }
        self.inner.get_raw(key).await
    }

    async fn put_raw(&self, key: &str, bytes: &[u8]) -> CheckpointResult<()> {
        self.inner.put_raw(key, bytes).await
    }

    async fn initialize_sink_checkpoints(
        &self,
        source_id: &str,
        checkpoint: &[u8],
    ) -> CheckpointResult<()> {
        if source_id != self.source_id {
            return Ok(());
        }
        for sink in &self.sinks {
            let key = format!("{}::sink::{sink}", self.source_id);
            if self.inner.get_raw(&key).await?.is_none() {
                self.inner.put_raw(&key, checkpoint).await?;
                tracing::info!(
                    source_id = %self.source_id,
                    sink = %sink,
                    "sink checkpoint initialized at the start position"
                );
            }
        }
        Ok(())
    }

    async fn delete(&self, key: &str) -> CheckpointResult<bool> {
        self.inner.delete(key).await
    }

    async fn list(&self) -> CheckpointResult<Vec<String>> {
        self.inner.list().await
    }

    /// Forwarded so the inner store's bounded prefix listing is used (the
    /// trait default would list every checkpoint key and filter).
    async fn list_with_prefix(
        &self,
        prefix: &str,
    ) -> CheckpointResult<Vec<String>> {
        self.inner.list_with_prefix(prefix).await
    }
}
use deltaforge_config::{PipelineSpec, SourceCfg};
use deltaforge_core::{SourceError, SourceHandle};
use metrics::{counter, gauge};
use parking_lot::RwLock;
use processors::build_processors;
use rest_api::{
    PipeInfo, PipelineAPIError, PipelineController, ReplayJobStatus,
    ReplayStartRequest, ReplayStartResponse,
};
use serde_json::Value;
use sources::{ArcSchemaLoader, build_schema_loader, build_source};
use storage::{
    ArcStorageBackend, BackendCheckpointStore, DurableSchemaRegistry,
    MemoryStorageBackend,
};
use tokio::{sync::watch, task::JoinHandle};
use tokio_util::sync::CancellationToken;
use tracing::info;

use crate::schema_provider::AvroSchemaProviderImpl;
use deltaforge_core::encoding::avro::SourceSchemaProvider;
use deltaforge_core::encoding::avro_types::TypeConversionOpts;

/// Build an Avro source schema provider if any sink uses Avro encoding.
///
/// Returns `None` if no sinks use Avro - zero overhead in that case.
/// The source connector name events carry (`source.connector`).
fn source_connector(spec: &PipelineSpec) -> &'static str {
    match &spec.spec.source {
        SourceCfg::Mysql(_) => "mysql",
        SourceCfg::Mariadb(_) => "mariadb",
        SourceCfg::Postgres(_) => "postgresql",
        SourceCfg::Mongodb(_) => "mongodb",
    }
}

/// Reads the bound past every commit version delivered before the stored
/// checkpoints of source `source_id` and its sinks.
fn delivered_version(
    store: Arc<dyn CheckpointStore>,
    source_id: String,
    connector: &'static str,
) -> crate::coordinator::DeliveredVersion {
    Arc::new(move || {
        let store = Arc::clone(&store);
        let source_id = source_id.clone();
        Box::pin(async move {
            sources::stored_commit_bound(store.as_ref(), &source_id, connector)
                .await
        })
    })
}

/// A registry encoding's type options: `unsigned_bigint_mode`,
/// `enum_mode`, `naive_timestamp_mode`, `schema_cache_bytes`.
type TypeOptions =
    (Option<String>, Option<String>, Option<String>, Option<u64>);

fn build_avro_provider(
    spec: &PipelineSpec,
    schema_loader: &Option<ArcSchemaLoader>,
    documents: &Arc<crate::promoted_store::PromotedCache>,
) -> Option<sinks::SinkSchemas> {
    use deltaforge_core::encoding::avro_types::{
        EnumMode, NaiveTimestampMode, UnsignedBigintMode,
    };

    let loader = schema_loader.as_ref()?;
    let connector = match &spec.spec.source {
        SourceCfg::Mysql(_) => "mysql",
        SourceCfg::Mariadb(_) => "mariadb",
        SourceCfg::Postgres(_) => "postgresql",
        SourceCfg::Mongodb(_) => "mongodb",
    };

    // Each registry-encoded sink gets a provider with its own type options
    // (never the first sink's for all); sinks with the same options share
    // one. S3, Elasticsearch, ClickHouse and the database sinks have no
    // registry encoding.
    let mut shared: HashMap<TypeOptions, Arc<dyn SourceSchemaProvider>> =
        HashMap::new();
    let mut by_sink = HashMap::new();
    for (id, options) in sink_type_options(spec) {
        let provider = shared
            .entry(options.clone())
            .or_insert_with(|| {
                let (ubm, em, ntm, cache_bytes) = options;
                let opts = TypeConversionOpts {
                    unsigned_bigint_mode: match ubm.as_deref() {
                        Some("long") => UnsignedBigintMode::Long,
                        _ => UnsignedBigintMode::String,
                    },
                    enum_mode: match em.as_deref() {
                        Some("enum") => EnumMode::Enum,
                        _ => EnumMode::String,
                    },
                    naive_timestamp_mode: match ntm.as_deref() {
                        Some("timestamp") => NaiveTimestampMode::Timestamp,
                        _ => NaiveTimestampMode::String,
                    },
                };
                let schema_provider =
                    Arc::new(SchemaLoaderAdapter::new(Arc::clone(loader)));
                Arc::new(
                    AvroSchemaProviderImpl::new(
                        schema_provider,
                        connector,
                        opts,
                    )
                    .with_documents(Arc::clone(documents))
                    .with_cache_bytes(Some(cache_bytes.unwrap_or_else(
                        deltaforge_core::encoding::avro_cache::default_schema_cache_bytes,
                    ))),
                ) as Arc<dyn SourceSchemaProvider>
            })
            .clone();
        by_sink.insert(id, provider);
    }
    (!by_sink.is_empty()).then(|| sinks::SinkSchemas::new(by_sink))
}

/// Each registry-encoded sink's id and its own type options, in
/// configuration order. S3, Elasticsearch, ClickHouse and the database
/// sinks have no registry encoding.
fn sink_type_options(spec: &PipelineSpec) -> Vec<(String, TypeOptions)> {
    use deltaforge_config::SinkCfg;
    spec.spec
        .sinks
        .iter()
        .filter_map(|s| {
            let (id, encoding) = match s {
                SinkCfg::Kafka(c) => (&c.id, &c.encoding),
                SinkCfg::Redis(c) => (&c.id, &c.encoding),
                SinkCfg::Nats(c) => (&c.id, &c.encoding),
                SinkCfg::Http(c) => (&c.id, &c.encoding),
                SinkCfg::Sqs(c) => (&c.id, &c.aws.encoding),
                SinkCfg::Sns(c) => (&c.id, &c.aws.encoding),
                SinkCfg::Kinesis(c) => (&c.id, &c.aws.encoding),
                SinkCfg::Pubsub(c) => (&c.id, &c.encoding),
                SinkCfg::S3(_)
                | SinkCfg::Elasticsearch(_)
                | SinkCfg::ClickHouse(_)
                | SinkCfg::Postgres(_)
                | SinkCfg::Mysql(_) => return None,
            };
            let (c, _) = encoding.registry()?;
            Some((
                id.clone(),
                (
                    c.unsigned_bigint_mode.clone(),
                    c.enum_mode.clone(),
                    c.naive_timestamp_mode.clone(),
                    c.schema_cache_bytes,
                ),
            ))
        })
        .collect()
}

/// Build an Arrow schema resolver if any sink is an S3/Parquet sink.
/// Returns `None` when no S3 sink is configured, so the factory can skip
/// the (cheap but unnecessary) closure construction.
fn build_arrow_resolver(
    spec: &PipelineSpec,
    schema_loader: &Option<ArcSchemaLoader>,
) -> Option<sinks::s3::SchemaResolver> {
    use deltaforge_config::SinkCfg;
    use deltaforge_core::encoding::avro_types::TypeConversionOpts;

    let has_s3 = spec.spec.sinks.iter().any(|s| matches!(s, SinkCfg::S3(_)));
    if !has_s3 {
        return None;
    }

    let loader = schema_loader.as_ref()?;
    let connector = match &spec.spec.source {
        SourceCfg::Mysql(_) => "mysql",
        SourceCfg::Mariadb(_) => "mariadb",
        SourceCfg::Postgres(_) => "postgresql",
        SourceCfg::Mongodb(_) => "mongodb",
    };

    let schema_provider =
        Arc::new(SchemaLoaderAdapter::new(Arc::clone(loader)));

    // For Phase 1g.2: use default TypeConversionOpts. S3SinkCfg could expose
    // per-sink type-conversion options later (mirroring EncodingCfg::Avro).
    Some(crate::schema_provider::build_arrow_schema_resolver(
        schema_provider,
        connector,
        TypeConversionOpts::default(),
    ))
}

/// Build a ClickHouse column resolver if the pipeline has a ClickHouse sink.
fn build_clickhouse_resolver(
    spec: &deltaforge_config::PipelineSpec,
    schema_loader: &Option<ArcSchemaLoader>,
) -> Option<sinks::clickhouse::ClickHouseSchemaResolver> {
    use deltaforge_config::SinkCfg;

    let has_ch = spec
        .spec
        .sinks
        .iter()
        .any(|s| matches!(s, SinkCfg::ClickHouse(_)));
    if !has_ch {
        return None;
    }
    let loader = schema_loader.as_ref()?;
    let schema_provider =
        Arc::new(SchemaLoaderAdapter::new(Arc::clone(loader)));
    Some(crate::schema_provider::build_clickhouse_schema_resolver(
        schema_provider,
    ))
}

/// Build the table lookup (columns and primary key) if the pipeline has an
/// Elasticsearch sink (the `_id` and the mapping), or a Kafka, Kinesis, SQS
/// or SNS sink (the default key).
fn build_table_resolver(
    spec: &deltaforge_config::PipelineSpec,
    schema_loader: &Option<ArcSchemaLoader>,
) -> Option<sinks::elasticsearch::EsSchemaResolver> {
    use deltaforge_config::SinkCfg;

    let needed = spec.spec.sinks.iter().any(|s| {
        matches!(
            s,
            SinkCfg::Elasticsearch(_)
                | SinkCfg::Kinesis(_)
                | SinkCfg::Sqs(_)
                | SinkCfg::Sns(_)
                | SinkCfg::Kafka(_)
                | SinkCfg::Pubsub(_)
        )
    });
    if !needed {
        return None;
    }
    let loader = schema_loader.as_ref()?;
    let schema_provider =
        Arc::new(SchemaLoaderAdapter::new(Arc::clone(loader)));
    Some(crate::schema_provider::build_elasticsearch_schema_resolver(
        schema_provider,
    ))
}

/// Build the durable_v2 S3 sinks in the correct startup order: FIRST validate
/// the source's snapshot migration (fail closed on an interrupted legacy
/// snapshot) so a config that cannot start never probes/creates HEAD or fences a
/// healthy prior writer, THEN probe/recover/acquire each durable sink and apply
/// its configured filter. Returns an empty vec when no durable_v2 S3 sink is
/// configured. The comparator is a core trait, injected here.
async fn build_durable_s3_sinks(
    spec: &PipelineSpec,
    source: &dyn deltaforge_core::Source,
    ckpt_store: &dyn CheckpointStore,
    pipeline: &str,
    arrow_resolver: Option<sinks::s3::SchemaResolver>,
    documents: Option<sinks::s3::DocumentResolver>,
    secrets: &sinks::ResolvedSinkSecrets,
) -> Result<Vec<deltaforge_core::ArcDynSink>> {
    use deltaforge_config::{S3Durability, SinkCfg};

    let durable: Vec<&deltaforge_config::S3SinkCfg> = spec
        .spec
        .sinks
        .iter()
        .filter_map(|s| match s {
            SinkCfg::S3(c) if c.durability == S3Durability::DurableV2 => {
                Some(c)
            }
            _ => None,
        })
        .collect();
    if durable.is_empty() {
        return Ok(Vec::new());
    }
    check_durable_batching(spec)?;

    // (2) Validate durable snapshot migration BEFORE any HEAD mutation.
    source
        .check_durable_snapshot_startup(ckpt_store)
        .await
        .context("durable_v2 snapshot startup check")?;

    // (3) Probe/recover/acquire each durable sink; apply the configured filter.
    let source_id = spec.spec.source.source_id().to_string();
    let mut out: Vec<deltaforge_core::ArcDynSink> =
        Vec::with_capacity(durable.len());
    for cfg in durable {
        let comparator: Arc<dyn deltaforge_core::CheckpointComparator> =
            Arc::new(sources::durable_checkpoint::SourceCheckpointComparator);
        let sink: deltaforge_core::ArcDynSink = Arc::new(
            sinks::s3::build_durable_s3_sink(
                cfg,
                pipeline,
                &source_id,
                comparator,
                arrow_resolver.clone(),
                documents.clone(),
                secrets.for_sink(&cfg.id),
            )
            .await
            .context("build durable_v2 S3 sink")?,
        );
        // Apply the configured filter exactly as legacy S3 does (the filter
        // wrapper forwards the delivery context, even for a fully-filtered batch).
        let sink = match &cfg.filter {
            Some(f) if f.is_active() => {
                sinks::FilteredSink::wrap(sink, f.clone())
            }
            _ => sink,
        };
        out.push(sink);
    }
    Ok(out)
}

/// A durable sink acknowledges a batch at its source boundary, so every batch
/// must end at one. Without transaction-aligned batching the soft limits cut
/// transactions and snapshot chunks, and the sink would refuse those batches
/// at run time: refused here, before the pipeline starts.
fn check_durable_batching(spec: &PipelineSpec) -> Result<()> {
    if spec.spec.batch.as_ref().and_then(|b| b.respect_source_tx) == Some(false)
    {
        anyhow::bail!(
            "a durable_v2 S3 sink needs transaction-aligned batching: remove \
             batch.respect_source_tx: false, or use durability: legacy_rolling"
        );
    }
    Ok(())
}

/// An exactly-once sink (Kafka with `exactly_once`, PostgreSQL) commits
/// each batch at its source position, so every batch must end at a source
/// transaction: refused at start without transaction-aligned batching.
fn check_exactly_once_batching(spec: &PipelineSpec) -> Result<()> {
    let eos = spec.spec.sinks.iter().any(|s| {
        matches!(s, deltaforge_config::SinkCfg::Kafka(k)
            if k.exactly_once == Some(true))
            || matches!(
                s,
                deltaforge_config::SinkCfg::Postgres(_)
                    | deltaforge_config::SinkCfg::Mysql(_)
            )
    });
    if eos
        && spec.spec.batch.as_ref().and_then(|b| b.respect_source_tx)
            == Some(false)
    {
        anyhow::bail!(
            "an exactly-once sink needs transaction-aligned batching: \
             remove batch.respect_source_tx: false"
        );
    }
    Ok(())
}

/// A `transaction` processor groups whole source transactions, so batches
/// must hold whole transactions; its grouped events are documents, not rows
/// of a table, so no typed sink (needing complete rows) may receive them.
/// Refused at start, before any sink is built.
fn check_transaction_processors(spec: &PipelineSpec) -> Result<()> {
    let Some(id) = spec.spec.processors.iter().find_map(|p| match p {
        deltaforge_config::ProcessorCfg::Transaction { config } => {
            Some(config.id.as_str())
        }
        _ => None,
    }) else {
        return Ok(());
    };
    if spec.spec.batch.as_ref().and_then(|b| b.respect_source_tx) == Some(false)
    {
        anyhow::bail!(
            "transaction processor {id} needs transaction-aligned batching: \
             remove batch.respect_source_tx: false"
        );
    }
    if let Some(sink) = spec.spec.sinks.iter().find(|s| s.needs_complete_rows())
    {
        anyhow::bail!(
            "transaction processor {id}: sink {} writes typed rows (Avro, \
             Parquet or ClickHouse) and cannot carry grouped events; use a \
             JSON sink for them",
            sink.sink_id()
        );
    }
    Ok(())
}

/// Why a pipeline needs every batch to end at a source transaction, so
/// that a transaction is never delivered in pieces.
fn whole_transactions_needed(spec: &PipelineSpec) -> Option<&'static str> {
    use deltaforge_config::{CommitPolicy, S3Durability, SinkCfg};
    let sinks = &spec.spec.sinks;
    // A required exactly-once Kafka sink writes a split transaction as one
    // Kafka transaction. An optional one (not required, or one a quorum can
    // pass without) keeps receiving batches after a failed split, which
    // later progress would then skip for good: whole transactions only.
    let quorum_skips = matches!(
        spec.spec.commit_policy,
        Some(CommitPolicy::Quorum { quorum }) if quorum < sinks.len()
    );
    if sinks.iter().any(|s| {
        matches!(s, SinkCfg::Kafka(k) if k.exactly_once == Some(true)
            && (k.required == Some(false) || quorum_skips))
    }) {
        return Some("an optional exactly-once Kafka sink");
    }
    // A PostgreSQL sink commits a batch in one target transaction: a
    // transaction in pieces cannot be atomic there.
    if sinks.iter().any(|s| matches!(s, SinkCfg::Postgres(_))) {
        return Some("a PostgreSQL sink");
    }
    if sinks.iter().any(|s| matches!(s, SinkCfg::Mysql(_))) {
        return Some("a MySQL sink");
    }
    if sinks.iter().any(|s| {
        matches!(s, SinkCfg::S3(c) if c.durability == S3Durability::DurableV2)
    }) {
        return Some("a durable_v2 S3 sink");
    }
    let replay = spec
        .spec
        .journal
        .as_ref()
        .filter(|j| j.enabled)
        .and_then(|j| j.replay.as_ref())
        .is_some_and(|r| r.enabled);
    replay.then_some("replay capture")
}

/// The batch settings the coordinator runs with: an unset `oversized_tx` is
/// `split`, or `fail` for a pipeline that needs whole transactions, where
/// an explicit `split` is refused. The spec itself is not changed (it is
/// what the API shows and the store binds).
fn effective_batch(
    spec: &PipelineSpec,
) -> Result<deltaforge_config::BatchConfig> {
    use deltaforge_config::OversizedTxPolicy;
    let mut batch = spec.spec.batch.clone().unwrap_or_default();
    let needed = whole_transactions_needed(spec);
    batch.oversized_tx = match (batch.oversized_tx, needed) {
        (Some(OversizedTxPolicy::Split), Some(why)) => anyhow::bail!(
            "batch.oversized_tx: split delivers a large transaction in \
             pieces, but {why} needs every batch to end at a source \
             transaction: use oversized_tx: fail"
        ),
        (Some(p), _) => Some(p),
        (None, Some(_)) => Some(OversizedTxPolicy::Fail),
        (None, None) => Some(OversizedTxPolicy::Split),
    };
    batch.source_queue_bounds().map_err(anyhow::Error::msg)?;
    Ok(batch)
}

/// The store key recording that exactly-once sink `sink` has committed a
/// progress record (outside `{source}::sink::`, which holds positions only).
fn progress_marker_key(source_id: &str, sink: &str) -> String {
    format!("{source_id}::progress::{sink}")
}

/// Build the exactly-once sinks (Kafka with `exactly_once`, PostgreSQL);
/// each reads its last committed progress record. Returns the sinks and,
/// per sink id, that record.
async fn build_exactly_once_sinks(
    spec: &PipelineSpec,
    cancel: &CancellationToken,
    pipeline: &str,
    source_schemas: Option<sinks::SinkSchemas>,
    secrets: &sinks::ResolvedSinkSecrets,
    schema_loader: &Option<ArcSchemaLoader>,
) -> Result<(
    Vec<deltaforge_core::ArcDynSink>,
    Vec<(String, Option<sinks::kafka_progress::ProgressRecord>)>,
)> {
    let mut built = Vec::new();
    let mut committed = Vec::new();
    for s in &spec.spec.sinks {
        if let deltaforge_config::SinkCfg::Mysql(cfg) = s {
            check_exactly_once_batching(spec)?;
            let loader = schema_loader.clone().ok_or_else(|| {
                anyhow::anyhow!(
                    "mysql sink {}: the source keeps no schema versions, which \
                     the sink needs for its target tables",
                    cfg.id
                )
            })?;
            // The source's TLS rules apply to the target URL too; the
            // connection counts found rows (the fence and row checks).
            let dsn =
                sinks::mysql_target::final_dsn(cfg, secrets.for_sink(&cfg.id))?;
            let opts = sources::mysql::connect_opts(&dsn)
                .map_err(|e| anyhow::anyhow!("mysql sink {}: {e}", cfg.id))?;
            let opts: sinks::mysql_target::Opts =
                sinks::mysql_target::OptsBuilder::from_opts(opts)
                    .client_found_rows(true)
                    .into();
            let comparator: Arc<dyn deltaforge_core::CheckpointComparator> =
                Arc::new(
                    sources::durable_checkpoint::SourceCheckpointComparator,
                );
            let (sink, record) = sinks::mysql_target::MySqlSink::start(
                cfg,
                pipeline,
                opts,
                crate::schema_context::build_pg_table_resolver(loader),
                comparator,
            )
            .await
            .with_context(|| format!("start mysql sink {}", cfg.id))?;
            built.push(sink as deltaforge_core::ArcDynSink);
            committed.push((cfg.id.clone(), record));
            continue;
        }
        if let deltaforge_config::SinkCfg::Postgres(cfg) = s {
            check_exactly_once_batching(spec)?;
            let loader = schema_loader.clone().ok_or_else(|| {
                anyhow::anyhow!(
                    "postgres sink {}: the source keeps no schema versions, \
                     which the sink needs for its target tables",
                    cfg.id
                )
            })?;
            let comparator: Arc<dyn deltaforge_core::CheckpointComparator> =
                Arc::new(
                    sources::durable_checkpoint::SourceCheckpointComparator,
                );
            let (sink, record) = sinks::postgres::PostgresSink::start(
                cfg,
                pipeline,
                secrets.for_sink(&cfg.id),
                crate::schema_context::build_pg_table_resolver(loader),
                comparator,
            )
            .await
            .with_context(|| format!("start postgres sink {}", cfg.id))?;
            built.push(sink as deltaforge_core::ArcDynSink);
            committed.push((cfg.id.clone(), record));
            continue;
        }
        let deltaforge_config::SinkCfg::Kafka(cfg) = s else {
            continue;
        };
        if cfg.exactly_once != Some(true) {
            continue;
        }
        check_exactly_once_batching(spec)?;
        let comparator: Arc<dyn deltaforge_core::CheckpointComparator> =
            Arc::new(sources::durable_checkpoint::SourceCheckpointComparator);
        let (sink, record) = sinks::build_exactly_once_kafka_sink(
            cfg,
            cancel.clone(),
            pipeline,
            source_schemas.as_ref().and_then(|s| s.for_sink(&cfg.id)),
            secrets.for_sink(&cfg.id),
            comparator,
            build_table_resolver(spec, schema_loader),
        )
        .await
        .with_context(|| format!("start exactly-once Kafka sink {}", cfg.id))?;
        built.push(sink);
        committed.push((cfg.id.clone(), record));
    }
    Ok((built, committed))
}

/// Before the source resumes, make each exactly-once sink's stored position
/// agree with its progress record (rulings 298, 308 a): the record is
/// authoritative. A store behind it (a crash after the Kafka commit, before
/// the store write) is raised to it; a store at or ahead of it stays (the
/// store also advances on batches that leave nothing for Kafka). A sink that
/// committed progress before and now finds none lost its progress topic:
/// refused, never silently downgraded.
async fn reconcile_exactly_once(
    store: &dyn CheckpointStore,
    compare: &(dyn Fn(&[u8], &[u8]) -> CheckpointOrder + Sync),
    source_id: &str,
    committed: &[(String, Option<sinks::kafka_progress::ProgressRecord>)],
) -> Result<()> {
    for (sink, record) in committed {
        let key = format!("{source_id}::sink::{sink}");
        let marker = progress_marker_key(source_id, sink);
        let Some(record) = record else {
            if store.get_raw(&marker).await?.is_some() {
                anyhow::bail!(
                    "exactly-once sink {sink} committed progress before, \
                     and its progress record is now missing (its progress \
                     topic or progress table was deleted, or the sink points \
                     at another target): refusing to start rather than \
                     deliver again what was delivered"
                );
            }
            continue;
        };
        match store.get_raw(&key).await? {
            None => store.put_raw(&key, &record.checkpoint).await?,
            Some(stored) => match compare(&stored, &record.checkpoint) {
                CheckpointOrder::Before => {
                    info!(
                        sink,
                        "raising the stored position to the exactly-once \
                         progress record"
                    );
                    store.put_raw(&key, &record.checkpoint).await?;
                }
                CheckpointOrder::Equal | CheckpointOrder::After => {}
                CheckpointOrder::Incomparable => anyhow::bail!(
                    "exactly-once sink {sink}: the stored position and the \
                     progress record cannot be ordered"
                ),
            },
        }
        if store.get_raw(&marker).await?.is_none() {
            store.put_raw(&marker, b"1").await?;
        }
    }
    Ok(())
}

/// Fail closed if the constructed sink set does not exactly match the configured
/// sink IDs - guards against silently dropping or duplicating a sink.
fn validate_sink_ids(
    spec: &PipelineSpec,
    sinks: &[deltaforge_core::ArcDynSink],
) -> Result<()> {
    use std::collections::BTreeMap;
    let mut want: BTreeMap<&str, usize> = BTreeMap::new();
    for s in &spec.spec.sinks {
        *want.entry(s.sink_id()).or_default() += 1;
    }
    let mut got: BTreeMap<&str, usize> = BTreeMap::new();
    for s in sinks {
        *got.entry(s.id()).or_default() += 1;
    }
    if want != got {
        anyhow::bail!(
            "constructed sinks {:?} do not match configured sink ids {:?}",
            got.keys().collect::<Vec<_>>(),
            want.keys().collect::<Vec<_>>()
        );
    }
    Ok(())
}

// ============================================================================
// Pipeline Runtime (internal)
// ============================================================================

#[allow(dead_code)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PipelineStatus {
    Running,
    Paused,
    Stopped,
    /// Destructive delete has begun (incarnation cleared and/or checkpoints being
    /// removed). The runtime is non-runnable: only another `delete` may proceed
    /// (start/resume/patch are rejected), so a delete that failed part-way is
    /// never restarted with half its checkpoints gone.
    Deleting,
}

impl PipelineStatus {
    pub(crate) fn as_str(&self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Paused => "paused",
            Self::Stopped => "stopped",
            Self::Deleting => "deleting",
        }
    }
}

pub(crate) struct PipelineRuntime {
    pub(crate) spec: PipelineSpec,
    pub(crate) status: PipelineStatus,
    /// The supervised task state: Failed (with its blocking incident) as soon
    /// as a source or coordinator task exits unexpectedly. Drives status,
    /// /ready and resume.
    pub(crate) health: Arc<crate::incidents::PipelineHealth>,
    pub(crate) cancel: CancellationToken,
    pub(crate) pause: watch::Sender<PauseState>,
    pub(crate) sources: Vec<SourceHandle>,
    pub(crate) join: Option<JoinHandle<Result<()>>>,
    pub(crate) schema_loader: Option<ArcSchemaLoader>,
    /// The verified-lineage registry scope shared by this pipeline's source and
    /// schema loader; unestablished until the source verifies its server.
    pub(crate) registry_scope: sources::registry_scope::SharedRegistryScope,
    pub(crate) table_patterns: Vec<String>,
    pub(crate) sensor_state: Option<Arc<SchemaSensorState>>,
    pub(crate) dlq_writer: Option<Arc<crate::dlq::DlqWriter>>,
    /// Background replay-retention task, when replay journaling is enabled. Owned here
    /// so it is aborted when the pipeline stops, is deleted, or the runtime is dropped.
    pub(crate) retention_task: Option<JoinHandle<()>>,
    /// Everything needed to build a replay controller (present when replay is enabled).
    pub(crate) replay_ctx: Option<ReplayContext>,
    /// The running replay controller task and its cancel handle, if a job is in progress.
    pub(crate) replay_controller: Option<(CancellationToken, JoinHandle<()>)>,
    pub(crate) started_at: std::time::Instant,
}

impl PipelineRuntime {
    /// A registered, stopped runtime with no task: a pipeline held by an
    /// unfinished recovery operation (`crate::recovery`). It is quiescent
    /// by construction and never starts until the operation completes.
    pub(crate) fn held(
        spec: PipelineSpec,
        incidents: crate::incidents::IncidentStore,
    ) -> Self {
        let (pause_tx, _pr) = watch::channel(PauseState::default());
        Self {
            spec,
            status: PipelineStatus::Stopped,
            health: crate::incidents::PipelineHealth::new_unprepared(incidents),
            cancel: CancellationToken::new(),
            pause: pause_tx,
            sources: vec![],
            join: None,
            schema_loader: None,
            registry_scope:
                sources::registry_scope::SharedRegistryScope::default(),
            table_patterns: vec![],
            sensor_state: None,
            dlq_writer: None,
            retention_task: None,
            replay_ctx: None,
            replay_controller: None,
            started_at: std::time::Instant::now(),
        }
    }
}

impl Drop for PipelineRuntime {
    fn drop(&mut self) {
        if let Some(task) = self.retention_task.take() {
            task.abort();
        }
        if let Some((cancel, task)) = self.replay_controller.take() {
            cancel.cancel();
            task.abort();
        }
    }
}

/// How long a replay start waits for the pipeline to reach a commit-unit
/// boundary before it refuses (an open transaction that does not end).
const REPLAY_START_QUIESCE_TIMEOUT: std::time::Duration =
    std::time::Duration::from_secs(60);

/// Everything needed to build a [`ReplayController`] for a replay-enabled pipeline. Held on
/// the runtime so a start request (Slice 4 REST) or a startup resume can spin one up. Cheap
/// to clone (Arc handles + a watch sender), so it can be lifted out from under the pipelines
/// lock before any async work.
#[derive(Clone)]
pub(crate) struct ReplayContext {
    backend: ArcStorageBackend,
    journal: Arc<dyn crate::replay_journal::JournalLog>,
    pipeline: String,
    incarnation: String,
    /// A unique token minted on every `spawn_pipeline`. The incarnation persists across
    /// stop/restart and config patches, so it alone cannot tell a replaced runtime apart;
    /// commit requires this generation to match too, so a controller reserved against one
    /// runtime can never attach to a replacement runtime.
    generation: String,
    gate: Arc<ReplaySinkGate>,
    pause: watch::Sender<PauseState>,
    /// Receives the coordinator's acknowledged quiesce, used by the handoff barrier.
    quiesced: watch::Receiver<bool>,
    /// Commit-policy and the full sink id set, for start-authorization validation.
    sink_ids: Arc<Vec<String>>,
    /// The exactly-once sinks: a replay into one needs `allow_duplicates`.
    exactly_once_sinks: Arc<Vec<String>>,
    commit_policy: Option<deltaforge_config::CommitPolicy>,
    delivery: Arc<dyn ReplayDelivery>,
    pin: Arc<AtomicU64>,
    /// Whether live ingestion passed the units journaled before the start
    /// (see `ReplayRecovery`): a replay start waits for it.
    recovery: Arc<crate::coordinator::ReplayRecovery>,
    batch_limit: usize,
    /// Serializes the whole start (reserve/commit/rollback) and cancel operations for this
    /// runtime, so concurrent starts cannot interleave their shared reservation-pin
    /// read/lower/restore. Shared across cloned contexts (an `Arc` of one per-runtime mutex).
    lifecycle_lock: Arc<tokio::sync::Mutex<()>>,
}

impl ReplayContext {
    fn store(&self) -> ReplayJobStore {
        ReplayJobStore::new(
            self.backend.clone(),
            &self.pipeline,
            &self.incarnation,
        )
    }

    fn build_controller(&self, cancel: CancellationToken) -> ReplayController {
        ReplayController::new(
            self.store(),
            self.journal.clone(),
            self.gate.clone(),
            Arc::new(PauseIngestionControl::new(
                self.pause.clone(),
                self.quiesced.clone(),
            )),
            self.delivery.clone(),
            self.pin.clone(),
            cancel,
            self.batch_limit,
            self.pipeline.clone(),
        )
    }
}

impl PipelineRuntime {
    pub(crate) fn pause(&mut self) {
        self.sources.iter().for_each(|s| s.pause());
        self.pause.send_modify(|s| s.operator = true);
        self.status = PipelineStatus::Paused;
        counter!(
            "deltaforge_pipeline_pauses_total",
            "pipeline" => self.spec.metadata.name.clone()
        )
        .increment(1);
    }

    pub(crate) fn resume(&mut self) {
        self.sources.iter().for_each(|s| s.resume());
        self.pause.send_modify(|s| s.operator = false);
        self.status = PipelineStatus::Running;
        counter!(
            "deltaforge_pipeline_resumes_total",
            "pipeline" => self.spec.metadata.name.clone()
        )
        .increment(1);
    }

    /// Whether a critical task has exited unexpectedly (operator intent in
    /// `status` notwithstanding).
    pub(crate) fn is_failed(&self) -> bool {
        self.status != PipelineStatus::Deleting && self.health.is_failed()
    }

    /// This run's capture boundary, once its source published it
    /// (`docs/design/startup-capture-boundary.md`).
    pub(crate) fn capture_start(
        &self,
    ) -> Option<deltaforge_core::CaptureStart> {
        self.sources.first().and_then(|s| s.boundary.get().cloned())
    }

    /// Whether a task of this run (its coordinator or a source) has not
    /// ended yet.
    /// Registered without tasks (stopped or paused after a restore): a
    /// resume must start it, not only lift the pause.
    pub(crate) fn is_dormant(&self) -> bool {
        self.join.is_none() && self.sources.is_empty()
    }

    fn tasks_running(&self) -> bool {
        self.join.as_ref().is_some_and(|j| !j.is_finished())
            || self.sources.iter().any(|s| !s.join.is_finished())
    }

    /// The status reported by the API: `failed` wins; an operator intent to
    /// run is `starting` until the current run publishes its capture
    /// boundary, then `running`; a stop is `stopping` until the run's tasks
    /// have ended (the last checkpoint commit included), then `stopped`.
    pub(crate) fn status_str(&self) -> &'static str {
        if self.is_failed() {
            "failed"
        } else if self.status == PipelineStatus::Running
            && self.capture_start().is_none()
        {
            "starting"
        } else if self.status == PipelineStatus::Stopped && self.tasks_running()
        {
            "stopping"
        } else {
            self.status.as_str()
        }
    }

    /// `deltaforge_pipeline_status` for [`Self::status_str`].
    pub(crate) fn status_gauge(&self) -> f64 {
        status_gauge_value(self.status_str())
    }

    pub(crate) fn info(&self) -> PipeInfo {
        PipeInfo {
            name: self.spec.metadata.name.clone(),
            status: self.status_str().to_string(),
            capture_start: self.capture_start(),
            // PipeInfo holds the real spec; its serialization is sanitized at the
            // boundary (see PipeInfo's serialize_with), so status/API output never
            // exposes an inline DSN password.
            spec: self.spec.clone(),
            ops: None,           // populated async by controller.get()
            incidents: None,     // populated async by the controller
            recovery: None,      // populated async by the controller
            restore_error: None, // populated by the controller
            overlay: None,
            hold: None,
        }
    }
}

/// Publish `name`'s status gauge on behalf of `run` (a run's capture
/// boundary is its identity): the value is computed from the runtime's
/// current state and handed to `set` inside the manager's exclusive lock,
/// and only while `run` is the pipeline's current run. Every writer acting
/// for a run (its boundary watcher, its source and coordinator monitors,
/// registration, the operator's lifecycle calls) holds this lock while it
/// computes and sets, and a failure transition completes before its writer
/// takes the lock, so the last write is computed after every earlier
/// transition: a value read while the run looked healthy can never be
/// published after its failure, and an old run never writes its
/// replacement's gauge. Returns the value set, if any.
pub(crate) fn publish_run_status(
    pipelines: &RwLock<HashMap<String, PipelineRuntime>>,
    name: &str,
    run: &deltaforge_core::CaptureBoundary,
    set: impl FnOnce(f64),
) -> Option<f64> {
    let guard = pipelines.write();
    let v = guard
        .get(name)
        .filter(|rt| {
            rt.sources.first().is_some_and(|s| s.boundary.same_run(run))
        })
        .map(PipelineRuntime::status_gauge)?;
    set(v);
    Some(v)
}

/// Set `name`'s status gauge to `v`.
fn set_status_gauge(name: &str, v: f64) {
    gauge!("deltaforge_pipeline_status", "pipeline" => name.to_string()).set(v);
}

/// `deltaforge_pipeline_status` per reported status: 1 running, 0.25
/// starting, 0.5 paused, 0 stopped (or deleting), -1 failed.
pub(crate) fn status_gauge_value(status: &str) -> f64 {
    match status {
        "running" => 1.0,
        "starting" => 0.25,
        "paused" => 0.5,
        "failed" => -1.0,
        _ => 0.0,
    }
}

/// Decide whether a coordinator task's exit represents a pipeline failure (drives
/// `alive` and therefore `/health` + `/ready`).
///
/// The coordinator returns `Err` on any internal failure, including a terminal
/// required-sink failure - and in that case its delivery task cancels the shared
/// cancellation token *before* `run` returns. So cancellation alone cannot distinguish
/// an operator stop from an internal failure: a returned error always means failure,
/// even when the token is cancelled. A clean `Ok` after an operator cancellation is the
/// only non-failure exit; a clean `Ok` with no cancellation means the coordinator
/// stopped on its own (e.g. the source closed the event channel), which is also a
/// failure.
pub(crate) fn coordinator_exit_failed(
    result: &Result<()>,
    cancelled: bool,
) -> bool {
    result.is_err() || !cancelled
}

// ============================================================================
// Pipeline Manager
// ============================================================================

/// Namespace for the durable "active source id" claim.
///
/// Checkpoint keys are `{source_id}::sink::{sink_id}` - they carry no tenant or
/// pipeline qualifier, so two pipelines that reuse the same `source_id` would
/// collide in the checkpoint store and corrupt each other's resume position.
/// A source id owned by another pipeline.
fn source_in_use(source_id: &str, owner: &str) -> PipelineAPIError {
    PipelineAPIError::Conflict(format!(
        "source id '{source_id}' is already in use by pipeline '{owner}'; a \
         source id must be unique across pipelines because checkpoints are \
         keyed by source id"
    ))
}

/// A refused binding check as an API error.
pub(crate) fn binding_api_error(
    e: crate::state_binding::BindingError,
) -> PipelineAPIError {
    use crate::state_binding::BindingError as B;
    let message = e.to_string();
    match e {
        B::Unclassified(_) => PipelineAPIError::BadRequest(message),
        B::Incompatible { .. } => PipelineAPIError::RetainedState {
            code: "RETAINED_STATE_INCOMPATIBLE",
            message,
        },
        B::Unbound { .. } => PipelineAPIError::RetainedState {
            code: "RETAINED_STATE_UNBOUND",
            message,
        },
        B::Undetermined(_) => {
            PipelineAPIError::RetainedStateUndetermined(message)
        }
    }
}

/// This claim rejects a second pipeline that reuses an active `source_id`. It is
/// keyed by `source_id` alone, matching the checkpoint-key collision domain
/// (keying it by tenant would not, since the keys themselves are not
/// tenant-scoped).
const ACTIVE_SOURCES_NS: &str = "active_sources";

#[derive(Clone)]
pub struct PipelineManager {
    pub(crate) pipelines: Arc<RwLock<HashMap<String, PipelineRuntime>>>,
    pub(crate) ckpt_store: Arc<dyn CheckpointStore>,
    pub(crate) registry: Arc<DurableSchemaRegistry>,
    pub(crate) backend: ArcStorageBackend,
    /// Serializes destructive lifecycle transitions (start / stop / delete /
    /// patch) within this manager so `check name -> claim source id -> spawn ->
    /// register` runs atomically and a delete's teardown+cleanup never interleaves
    /// with a concurrent start. This is single-instance containment: the pilot
    /// must run exactly ONE manager against a given checkpoint/claim store (see
    /// the deployment constraint in the pilot support envelope); two processes
    /// sharing storage are not protected by this lock.
    pub(crate) lifecycle: Arc<tokio::sync::Mutex<()>>,
    /// Pipelines a recovery operation is being applied to: inserted and
    /// checked under `lifecycle`, so start, resume, patch, pause and delete
    /// never interleave with an apply (`crate::recovery`).
    pub(crate) recovering:
        Arc<parking_lot::Mutex<std::collections::HashSet<String>>>,
    /// Protected retained state outside the store (a PostgreSQL slot, an
    /// S3 durable_v2 HEAD), consulted by the binding check.
    pub(crate) external: crate::state_binding::SharedExternalState,
    /// The pipelines from the config file, by name, as the file gives them
    /// (`crate::pipeline_store`).
    pub(crate) config_specs: Arc<RwLock<HashMap<String, PipelineSpec>>>,
    /// Saved pipelines that could not start at this server's start, and why.
    pub(crate) restore_errors: Arc<RwLock<HashMap<String, String>>>,
    /// Config pipelines held stopped until an operator acts.
    pub(crate) holds:
        Arc<RwLock<HashMap<String, rest_api::pipelines::PipelineHold>>>,
    /// The overlays of config pipelines, as `GET /pipelines` shows them.
    pub(crate) overlays:
        Arc<RwLock<HashMap<String, rest_api::pipelines::PipelineOverlay>>>,
    /// Restarts a pipeline whose split transaction failed.
    pub(crate) auto_restart: Arc<crate::auto_restart::AutoRestart>,
}

impl PipelineManager {
    /// Register `runtime` as `name`'s runtime and set its status gauge under
    /// the same lock the boundary watcher reads, so whichever of the two
    /// runs last leaves the gauge matching the reported status.
    pub(crate) fn register(
        &self,
        name: String,
        runtime: PipelineRuntime,
    ) -> PipeInfo {
        let mut guard = self.pipelines.write();
        set_status_gauge(&name, runtime.status_gauge());
        let info = runtime.info();
        guard.insert(name, runtime);
        info
    }

    /// Set `name`'s status gauge from its current runtime (0 without one),
    /// under the lock every run-scoped writer uses ([`publish_run_status`]).
    fn refresh_status_gauge(&self, name: &str) {
        let guard = self.pipelines.write();
        set_status_gauge(
            name,
            guard.get(name).map_or(0.0, PipelineRuntime::status_gauge),
        );
    }

    /// Get the DLQ writer for a pipeline. Clones the Arc so the RwLock guard
    /// is released before any async calls.
    fn get_dlq_writer(
        &self,
        name: &str,
    ) -> Result<Arc<crate::dlq::DlqWriter>, PipelineAPIError> {
        let guard = self.pipelines.read();
        let runtime = guard
            .get(name)
            .ok_or_else(|| PipelineAPIError::NotFound(name.to_string()))?;
        runtime.dlq_writer.as_ref().cloned().ok_or_else(|| {
            PipelineAPIError::Failed(anyhow::anyhow!(
                "DLQ not enabled for pipeline '{}'",
                name
            ))
        })
    }

    /// Production constructor - wires a `StorageBackend` into both
    /// checkpoint and schema registry subsystems. Replays the schema log
    /// on startup so the cache is warm before any pipeline starts.
    pub async fn with_backend(backend: ArcStorageBackend) -> Result<Self> {
        Self::with_backend_and_registry_config(
            backend,
            storage::adapters::RegistryConfig::default(),
        )
        .await
    }

    /// Like [`Self::with_backend`], with explicit schema-registry budgets
    /// (validated; an invalid budget fails construction).
    pub async fn with_backend_and_registry_config(
        backend: ArcStorageBackend,
        registry_config: storage::adapters::RegistryConfig,
    ) -> Result<Self> {
        let ckpt_store: Arc<dyn CheckpointStore> =
            Arc::new(BackendCheckpointStore::new(Arc::clone(&backend)));
        let registry = DurableSchemaRegistry::with_config(
            Arc::clone(&backend),
            registry_config,
        )
        .await?;

        Ok(Self {
            pipelines: Arc::new(RwLock::new(HashMap::new())),
            ckpt_store,
            registry,
            backend,
            lifecycle: Arc::new(tokio::sync::Mutex::new(())),
            recovering: Default::default(),
            external: Arc::new(crate::state_binding::LiveExternalState),
            config_specs: Default::default(),
            restore_errors: Default::default(),
            holds: Default::default(),
            overlays: Default::default(),
            auto_restart: Default::default(),
        })
    }

    /// Replace the probes of protected state outside the store (tests).
    pub fn with_external_state(
        mut self,
        external: crate::state_binding::SharedExternalState,
    ) -> Self {
        self.external = external;
        self
    }

    /// In-memory constructor for tests - no persistence.
    pub fn for_testing() -> Self {
        let backend: ArcStorageBackend = Arc::new(MemoryStorageBackend::new());
        let ckpt_store: Arc<dyn CheckpointStore> =
            Arc::new(BackendCheckpointStore::new(Arc::clone(&backend)));
        let registry = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current()
                .block_on(DurableSchemaRegistry::new(Arc::clone(&backend)))
                .expect("memory DurableSchemaRegistry never fails")
        });
        Self {
            pipelines: Arc::new(RwLock::new(HashMap::new())),
            ckpt_store,
            registry,
            backend,
            lifecycle: Arc::new(tokio::sync::Mutex::new(())),
            recovering: Default::default(),
            external: Arc::new(crate::state_binding::LiveExternalState),
            config_specs: Default::default(),
            restore_errors: Default::default(),
            holds: Default::default(),
            overlays: Default::default(),
            auto_restart: Default::default(),
        }
    }

    /// Access the schema registry (for version lookups).
    pub fn registry(&self) -> &Arc<DurableSchemaRegistry> {
        &self.registry
    }

    /// The durable state backend (lineage records, checkpoints, registry).
    pub(crate) fn backend(&self) -> &ArcStorageBackend {
        &self.backend
    }

    /// Get schema loader for a pipeline.
    pub fn get_loader(
        &self,
        pipeline: &str,
    ) -> Result<ArcSchemaLoader, PipelineAPIError> {
        self.pipelines
            .read()
            .get(pipeline)
            .ok_or_else(|| PipelineAPIError::NotFound(pipeline.to_string()))?
            .schema_loader
            .clone()
            .ok_or_else(|| {
                PipelineAPIError::Failed(anyhow::anyhow!("no schema loader"))
            })
    }

    /// Get sensor state for a pipeline.
    pub fn get_sensor(
        &self,
        pipeline: &str,
    ) -> Result<Arc<SchemaSensorState>, PipelineAPIError> {
        self.pipelines
            .read()
            .get(pipeline)
            .ok_or_else(|| PipelineAPIError::NotFound(pipeline.to_string()))?
            .sensor_state
            .clone()
            .ok_or_else(|| {
                PipelineAPIError::Failed(anyhow::anyhow!(
                    "schema sensing not enabled for this pipeline"
                ))
            })
    }

    #[cfg(test)]
    async fn spawn_pipeline(
        &self,
        spec: PipelineSpec,
    ) -> Result<PipelineRuntime> {
        self.spawn_pipeline_carrying(spec, Vec::new(), false).await
    }

    /// Spawn a runtime that also carries incidents a previous runtime could
    /// not persist (they stay visible as durability-pending and keep being
    /// retried).
    /// `paused`: the runtime starts paused by the operator (a saved pause
    /// state), so it delivers nothing before a resume.
    async fn spawn_pipeline_carrying(
        &self,
        spec: PipelineSpec,
        carried: Vec<deltaforge_core::IncidentDraft>,
        paused: bool,
    ) -> Result<PipelineRuntime> {
        // The per-table metrics policy is registered before the source,
        // sinks and coordinator are built, and rolled back if any step fails
        // (a failed start leaves no new entry and no changed policy).
        let registration = crate::pipeline_metrics::register(&spec)?;
        match self.spawn_pipeline_registered(spec, carried, paused).await {
            Ok(runtime) => {
                registration.commit();
                Ok(runtime)
            }
            Err(e) => {
                registration.rollback();
                Err(e)
            }
        }
    }

    async fn spawn_pipeline_registered(
        &self,
        spec: PipelineSpec,
        carried: Vec<deltaforge_core::IncidentDraft>,
        paused: bool,
    ) -> Result<PipelineRuntime> {
        let pipeline_name = spec.metadata.name.clone();
        counter!("deltaforge_pipelines_total").increment(1);

        // Create cancellation token early so it can be shared with sinks
        let cancel = CancellationToken::new();

        // Resolve source credentials (inline DSN, whole-DSN secret, or referenced
        // username/password) up front, before the source takes long-lived
        // ownership. A missing/invalid secret fails startup here, cleanly.
        // Use a projected-volume resolver when rotation is configured, so the
        // initial DSN (whose credential files are projected symlinks) resolves; the
        // strict default is retained otherwise.
        let resolver = sources::source_secret_resolver(&spec)
            .await
            .context("build source secret resolver")?;
        let source_dsn = sources::resolve_source_dsn(&spec, resolver.as_ref())
            .await
            .context("resolve source credentials")?;
        // One verified-lineage scope per pipeline, shared by the source (which
        // establishes it) and the schema loader (which fails closed until then).
        let registry_scope = sources::registry_scope::SharedRegistryScope::new(
            spec.spec.source.source_id(),
        );
        let source = build_source(
            &spec,
            source_dsn.clone(),
            self.registry.clone(),
            registry_scope.clone(),
            Arc::clone(&self.backend),
            resolver.clone(),
        )
        .await
        .context("build source")?;
        check_transaction_processors(&spec)?;
        effective_batch(&spec)?;
        let processors = build_processors(&spec, &pipeline_name)
            .context("build processors")?;
        let schema_loader = build_schema_loader(
            &spec,
            &source_dsn,
            self.registry.clone(),
            registry_scope.clone(),
        );

        // Build Avro schema provider if any sink uses Avro encoding
        // The pipeline's promoted document schemas, read before the first
        // event and every 30 s after (typed JSON columns).
        let promoted_cache =
            Arc::new(crate::promoted_store::PromotedCache::new(
                crate::promoted_store::PromotedStore::new(
                    self.backend.clone(),
                    pipeline_name.clone(),
                ),
            ));
        promoted_cache
            .refresh()
            .await
            .context("read the promoted document schemas")?;
        let avro_source_schemas =
            build_avro_provider(&spec, &schema_loader, &promoted_cache);
        // Build Arrow schema resolver if any sink is an S3/Parquet sink
        let arrow_schema_resolver = build_arrow_resolver(&spec, &schema_loader);

        // Data contracts enforce promoted versions: only with schema sensing
        // (which promotes them), each key `table:column`, once.
        let sensing = &spec.spec.schema_sensing;
        sensing
            .validate_contracts()
            .map_err(|e| anyhow::anyhow!(e))?;
        if !sensing.contracts.is_empty() && !sensing.enabled {
            anyhow::bail!(
                "schema_sensing.contracts needs schema_sensing.enabled: true \
                 (contracts enforce promoted versions)"
            );
        }
        let contracts = crate::contracts::Contracts::new(
            sensing,
            Arc::clone(&promoted_cache)
                as Arc<dyn deltaforge_core::doc_schema::DocumentSchemas>,
        )
        .map(Arc::new);

        // Only encoders and contracts read it between promotions: a
        // pipeline without an Avro, Protobuf or Parquet sink or a contract
        // does not poll the store.
        let _promoted_refresh = (avro_source_schemas.is_some()
            || arrow_schema_resolver.is_some()
            || contracts.is_some())
        .then(|| promoted_cache.spawn_refresh(cancel.clone()));

        // Build ClickHouse column resolver if any sink is a ClickHouse sink
        let clickhouse_resolver =
            build_clickhouse_resolver(&spec, &schema_loader);

        // Build Elasticsearch column resolver if any sink is an ES sink
        let es_resolver = build_table_resolver(&spec, &schema_loader);

        // Build every non-durable sink. Durable_v2 S3 sinks are deferred (the
        // builder fails closed on them via the public API): they are built below,
        // in order, only after the durable-startup guard.
        // Resolve every sink's credential references (protected runtime values) through
        // the pipeline resolver, before any sink client is constructed.
        let sink_secrets = Arc::new(
            sinks::resolve_sink_secrets(&spec, resolver.as_ref())
                .await
                .context("resolve sink credentials")?,
        );
        // The destinations a sink creates are owned by this deployment (one
        // identity per state store) and the sink.
        let ownership = sinks::SinkOwnership {
            deployment: crate::destination_ownership::deployment_identity(
                &self.backend,
            )
            .await
            .context("deployment identity")?,
            store: Arc::new(
                crate::destination_ownership::StorageOwnershipStore::new(
                    self.backend.clone(),
                ),
            ),
        };
        let eos_source_schemas = avro_source_schemas.clone();
        let replay_source_schemas = avro_source_schemas.clone();
        let mut sinks = sinks::build_sinks_deferring_durable_s3(
            &spec,
            cancel.clone(),
            &pipeline_name,
            avro_source_schemas,
            arrow_schema_resolver.clone(),
            Some(Arc::clone(&promoted_cache) as sinks::s3::DocumentResolver),
            clickhouse_resolver,
            es_resolver.clone(),
            Some(ownership),
            &sink_secrets,
        )
        .context("build sinks")?;

        // Durable startup order: (2) validate the source snapshot migration
        // BEFORE (3) probing/recovering/acquiring durable S3 - so a config that
        // cannot start never creates HEAD or fences a healthy prior writer - then
        // (4) confirm the constructed sink set matches configuration.
        let durable = build_durable_s3_sinks(
            &spec,
            source.as_ref(),
            self.ckpt_store.as_ref(),
            &pipeline_name,
            arrow_schema_resolver.clone(),
            Some(Arc::clone(&promoted_cache) as sinks::s3::DocumentResolver),
            &sink_secrets,
        )
        .await?;
        sinks.extend(durable);
        let (exactly_once, committed_progress) = build_exactly_once_sinks(
            &spec,
            &cancel,
            &pipeline_name,
            eos_source_schemas,
            &sink_secrets,
            &schema_loader,
        )
        .await?;
        sinks.extend(exactly_once);
        // Sinks built on the runner's async paths come last: put every sink
        // back in configuration order (the snapshot cohort and delivery
        // follow it).
        let position: HashMap<&str, usize> = spec
            .spec
            .sinks
            .iter()
            .enumerate()
            .map(|(i, s)| (s.sink_id(), i))
            .collect();
        sinks.sort_by_key(|s| {
            position.get(s.id()).copied().unwrap_or(usize::MAX)
        });
        validate_sink_ids(&spec, &sinks)
            .context("sink construction does not match configuration")?;

        let table_patterns = match &spec.spec.source {
            SourceCfg::Mysql(c) => c.tables.clone(),
            SourceCfg::Mariadb(c) => c.tables.clone(),
            SourceCfg::Postgres(_) | SourceCfg::Mongodb(_) => vec![],
        };

        // Repairs pending incident audit entries and an interrupted recovery
        // before any task starts, and carries over incidents a previous
        // runtime could not persist.
        let health = crate::incidents::PipelineHealth::start(
            crate::incidents::IncidentStore::new(
                self.backend.clone(),
                &pipeline_name,
            ),
            carried,
        )
        .await?;

        // Bounded by items and by decoded bytes: a backlog fills it, so the
        // bounds are the memory it may hold (see `source_queue`). The batch
        // settings set them (`batch.source_queue_events` / `_bytes`).
        let (queue_items, queue_bytes) = effective_batch(&spec)?
            .source_queue_bounds()
            .map_err(anyhow::Error::msg)?;
        let (event_tx, event_rx) =
            deltaforge_core::source_queue(queue_items, queue_bytes);
        // Signal the source (change-driven) after each per-sink commit so it refreshes
        // WAL feedback from the newly persisted durable minimum instead of polling.
        let checkpoint_generation = checkpoints::CheckpointGeneration::new();
        // Wrap checkpoint store so the source reads the minimum per-sink
        // checkpoint - it replays from the position the slowest sink needs.
        let source_ckpt: Arc<dyn CheckpointStore> = Arc::new(
            PerSinkCheckpointProxy::for_source(
                self.ckpt_store.clone(),
                spec.spec.source.source_id().to_string(),
                &source,
            )
            .with_checkpoint_generation(checkpoint_generation.clone())
            // The keys the coordinator commits to (`build_commit_fn` below).
            .with_sinks(sinks.iter().map(|s| s.id().to_string()).collect()),
        );

        // The cohort a snapshot generation freezes: this pipeline's commit
        // policy and its sinks.
        debug_assert_eq!(
            snapshot_cohort_of(&spec),
            snapshot_cohort(spec.spec.commit_policy.as_ref(), &sinks)
        );
        source.set_snapshot_cohort(snapshot_cohort_of(&spec));
        source.set_complete_rows_required(complete_rows_required(&sinks));
        reconcile_exactly_once(
            self.ckpt_store.as_ref(),
            &|a, b| source.compare_checkpoints(a, b),
            spec.spec.source.source_id(),
            &committed_progress,
        )
        .await
        .context("exactly-once sink start")?;
        let src_handle = source.run_queue(event_tx, source_ckpt).await;

        // Supervise the source task: the moment it exits without an explicit
        // cancellation the pipeline is Failed with the source's incident (its
        // own draft, or unclassified). The coordinator may be blocked in a long
        // I/O operation (Kafka flush, SQLite commit) and never return, so this
        // cannot wait for the coordinator.
        let health_for_src = Arc::clone(&health);
        let source_id_for_src = spec.spec.source.source_id().to_string();
        let cancel_for_src = cancel.clone();
        let SourceHandle {
            cancel: src_cancel,
            paused: src_paused,
            pause_notify: src_pause_notify,
            join: raw_join,
            ready: src_ready,
            boundary: src_boundary,
        } = src_handle;
        if paused {
            src_paused.store(true, std::sync::atomic::Ordering::SeqCst);
        }
        let (pipelines_for_src, run_for_src, name_for_src) = (
            Arc::clone(&self.pipelines),
            src_boundary.clone(),
            pipeline_name.clone(),
        );
        let monitored_join = tokio::spawn(async move {
            let res = raw_join.await;
            let exit = if cancel_for_src.is_cancelled() {
                crate::incidents::TaskExit::Clean
            } else {
                let epoch = health_for_src.epoch();
                crate::incidents::TaskExit::Failed(match &res {
                    Ok(r) => crate::incidents::classify_source_exit(
                        &source_id_for_src,
                        r.as_ref().map(|_| ()),
                        false,
                        epoch,
                    ),
                    Err(_) => crate::incidents::classify_source_exit(
                        &source_id_for_src,
                        Ok(()),
                        true,
                        epoch,
                    ),
                })
            };
            // The transition first, then the gauge, computed from it.
            health_for_src.exit(crate::incidents::Task::Source, exit);
            publish_run_status(
                &pipelines_for_src,
                &name_for_src,
                &run_for_src,
                |v| set_status_gauge(&name_for_src, v),
            );
            match res {
                Ok(r) => r,
                Err(e) => Err(SourceError::Other(anyhow::anyhow!(
                    "source task panicked: {e}"
                ))),
            }
        });
        // The verified-running barrier: once the source reports its startup
        // checks passed and its stream open, while the coordinator still runs
        // and nothing has failed, the pipeline has recovered (its open
        // unclassified incidents are resolved as `pipeline_recovered`).
        {
            let health = Arc::clone(&health);
            let ready = src_ready.clone();
            let cancel = cancel.clone();
            tokio::spawn(async move {
                tokio::select! {
                    _ = ready.wait() => health.source_ready().await,
                    _ = cancel.cancelled() => {}
                }
            });
        }
        // The capture boundary: once this run's source publishes it, the
        // pipeline reports running. Applied only to the runtime this run
        // belongs to (pointer identity), so a late publication from a
        // stopped, failed or replaced run never marks its replacement.
        {
            let pipelines = Arc::clone(&self.pipelines);
            let boundary = src_boundary.clone();
            let cancel = cancel.clone();
            let name = pipeline_name.clone();
            tokio::spawn(async move {
                tokio::select! {
                    _ = boundary.wait() => {}
                    _ = cancel.cancelled() => return,
                }
                publish_run_status(&pipelines, &name, &boundary, |v| {
                    set_status_gauge(&name, v)
                });
            });
        }
        let src_handle = SourceHandle {
            cancel: src_cancel,
            paused: src_paused,
            pause_notify: src_pause_notify,
            join: monitored_join,
            ready: src_ready,
            boundary: src_boundary,
        };

        // Keep a processor handle + a by-id sink map for the replay delivery, which runs
        // the CURRENT processors and sends to a job's target sinks out of band.
        let replay_processors = Arc::clone(&processors);
        let sinks_by_id: HashMap<String, deltaforge_core::ArcDynSink> = sinks
            .iter()
            .map(|s| (s.id().to_string(), Arc::clone(s)))
            .collect();

        // Processors type values against the events' own schema versions.
        let schema_context = schema_loader.as_ref().map(|loader| {
            Arc::new(crate::schema_context::LoaderSchemaContext::new(
                loader.clone(),
                crate::schema_context::DEFAULT_CAPACITY,
            ))
                as Arc<dyn deltaforge_core::canonical::schema::SchemaContext>
        });
        let batch_processor =
            crate::coordinator::build_batch_processor_with_schemas(
                processors,
                pipeline_name.clone(),
                schema_context.clone(),
            );

        // Build per-sink checkpoint commit functions.
        // Each sink gets its own checkpoint key: "{source_id}::sink::{sink_id}".
        let source_id = spec.spec.source.source_id().to_string();

        let (pause_tx, pause_rx) = watch::channel(PauseState {
            operator: paused,
            ..PauseState::default()
        });
        // Coordinator -> replay handoff acknowledged-quiesce channel.
        let (quiesce_ack_tx, quiesce_ack_rx) = watch::channel(false);

        // Schema sensing
        let sensing_cfg = spec.spec.schema_sensing.clone();
        let change_tracker = match sensing_cfg.enabled {
            true => Some(Arc::new(crate::sensing_changes::ChangeTracker::new(
                &pipeline_name,
                &sensing_cfg.changes,
                self.backend.clone(),
                crate::sensing_changes::spawn_publisher(
                    &pipeline_name,
                    &sensing_cfg.changes,
                    cancel.clone(),
                )
                .context("schema change publisher")?,
            ))),
            false => None,
        };
        let sensor = sensing_cfg.enabled.then(|| {
            Arc::new(
                SchemaSensorState::with_table_metrics(
                    sensing_cfg,
                    deltaforge_core::table_metrics::for_pipeline(
                        &pipeline_name,
                    ),
                )
                .with_promoted_store(crate::promoted_store::PromotedStore::new(
                    self.backend.clone(),
                    pipeline_name.clone(),
                ))
                .with_promoted_cache(Arc::clone(&promoted_cache))
                .with_changes(
                    change_tracker.clone().expect("sensing is enabled"),
                )
                .with_delivered_version(delivered_version(
                    self.ckpt_store.clone(),
                    spec.spec.source.source_id().to_string(),
                    source_connector(&spec),
                )),
            )
        });

        let mut builder = Coordinator::builder(pipeline_name.clone())
            .sinks(sinks.clone())
            .batch_config(Some(effective_batch(&spec)?))
            .commit_policy(spec.spec.commit_policy.clone())
            .sink_batch_deadline(
                spec.spec
                    .sink_batch_deadline_secs
                    .map(|s| std::time::Duration::from_secs(s.into())),
            )
            .checkpoint_generation(checkpoint_generation.clone())
            .contracts(contracts.clone())
            .process_fn(batch_processor);
        let cut_positions: Vec<Vec<u8>> = committed_progress
            .iter()
            .filter_map(|(_, r)| r.as_ref().map(|r| r.watermark.clone()))
            .collect();
        // A database sink resyncs tables with table jobs: each batch gets
        // its job from the job records.
        if spec.spec.sinks.iter().any(|s| {
            matches!(
                s,
                deltaforge_config::SinkCfg::Postgres(_)
                    | deltaforge_config::SinkCfg::Mysql(_)
            )
        }) {
            let jobs = sources::snapshot_jobs::JobStore::new(
                self.backend.clone(),
                &source_id,
            );
            let jobs = Arc::new(jobs);
            builder = builder.table_jobs(Arc::new(move |id| {
                let jobs = Arc::clone(&jobs);
                Box::pin(async move {
                    Ok(jobs
                        .get(id)
                        .await
                        .map_err(|e| anyhow::anyhow!("{e}"))?
                        .map(|(_, r)| (r.tables, r.resync)))
                })
            }));
        }
        if !cut_positions.is_empty() {
            builder =
                builder
                    .exactly_once_cuts(crate::coordinator::ExactlyOnceCuts::new(
                    Arc::new(
                        sources::durable_checkpoint::SourceCheckpointComparator,
                    ),
                    cut_positions,
                ));
        }

        for sink in &sinks {
            let sink_id = sink.id().to_string();
            let cp_key = format!("{}::sink::{}", source_id, sink_id);
            let commit_fn =
                build_commit_fn(self.ckpt_store.clone(), cp_key.clone());
            let barrier_fn = build_barrier_fn(
                self.ckpt_store.clone(),
                cp_key,
                Arc::clone(&source),
            );
            builder = builder
                .commit_fn(sink_id.clone(), commit_fn)
                .barrier_fn(sink_id, barrier_fn);
        }

        let sensor_for_runtime = sensor.clone();
        if let Some(s) = sensor {
            builder = builder.schema_sensor(s);
        }

        // DLQ writer - opt-in via journal config.
        let dlq_writer = if spec
            .spec
            .journal
            .as_ref()
            .map(|j| j.enabled)
            .unwrap_or(false)
        {
            let journal_cfg = spec.spec.journal.clone().unwrap();
            let writer = Arc::new(crate::dlq::DlqWriter::new(
                self.backend.clone(),
                pipeline_name.clone(),
                journal_cfg.dlq.clone(),
                journal_cfg.max_event_bytes,
            ));
            builder = builder.dlq_writer(Arc::clone(&writer));
            // Spawn background cleanup for max_age expiry.
            let _cleanup_handle = writer.spawn_cleanup_task(cancel.clone());
            tracing::info!(
                pipeline = %pipeline_name,
                max_entries = journal_cfg.dlq.max_entries,
                max_age_secs = journal_cfg.dlq.max_age_secs,
                "DLQ enabled with background cleanup"
            );
            Some(writer)
        } else {
            None
        };

        // Replay journal - opt-in, requires BOTH the journal master switch and the
        // replay sub-switch (replay is a journal feature; the master switch gates it).
        let mut retention_task: Option<tokio::task::JoinHandle<()>> = None;
        let mut replay_ctx: Option<ReplayContext> = None;
        if let Some(replay_cfg) = spec
            .spec
            .journal
            .as_ref()
            .filter(|j| j.enabled)
            .and_then(|j| j.replay.clone())
            .filter(|r| r.enabled)
        {
            use crate::replay_journal::{
                BackendJournalLog, JournalLog, REPLAY_NS, RetentionConfig,
                spawn_retention_task,
            };
            // Durable, incarnation-scoped identity: minted once per lifecycle and reused
            // across restarts (the slot is deleted on pipeline delete, so a recreated
            // pipeline mints a fresh incarnation and never inherits an old stream). The
            // read-back is deterministic, so retries bind the same identity.
            let inc_key = format!("{pipeline_name}:incarnation");
            let new_id = uuid::Uuid::now_v7().to_string();
            let incarnation = match self
                .backend
                .slot_create(REPLAY_NS, &inc_key, new_id.as_bytes())
                .await?
            {
                Some(_) => new_id,
                None => {
                    let (_, bytes) = self
                        .backend
                        .slot_get(REPLAY_NS, &inc_key)
                        .await?
                        .expect("incarnation slot exists after slot_create");
                    String::from_utf8_lossy(&bytes).into_owned()
                }
            };
            let identity = deltaforge_core::replay::PipelineIdentity {
                pipeline: pipeline_name.clone(),
                incarnation: incarnation.clone(),
                // Real source DB lineage (system_identifier / server-uuid) is not yet
                // exposed by the source trait; recorded as absent rather than a
                // placeholder. Lineage IS part of the identity and the capture id, so
                // changing it (None -> Some, or a different value) requires minting a new
                // incarnation - existing envelopes stay bound to the incarnation that
                // captured them and are only readable under that identity.
                source_lineage: None,
            };
            let journal: Arc<dyn JournalLog> = Arc::new(
                BackendJournalLog::new(self.backend.clone(), identity.clone()),
            );
            // Per-sink gate + retention pin, shared between the coordinator (which excludes
            // gated sinks from live delivery and commit policy) and the replay controller
            // (which flips the gate and reports the pin). The gate is installed from the
            // durable job below, before any live delivery, so a crash cannot strand a pause.
            let gate = Arc::new(ReplaySinkGate::with_exactly_once(
                progress_sink_ids(&spec),
            ));
            let pin = Arc::new(AtomicU64::new(u64::MAX));
            let recovery = Arc::new(
                replay_recovery(
                    journal.as_ref(),
                    self.ckpt_store.as_ref(),
                    &source_id,
                    {
                        let cmp = Arc::clone(&source);
                        let f: crate::coordinator::CheckpointOrderFn =
                            Arc::new(move |a, b| cmp.compare_checkpoints(a, b));
                        f
                    },
                )
                .await
                .context("replay recovery position")?,
            );
            builder = builder.replay_gate(Arc::clone(&gate));
            builder = builder.quiesce_ack(quiesce_ack_tx.clone());
            builder =
                builder.replay_capture(crate::coordinator::ReplayCapture {
                    recovery: Arc::clone(&recovery),
                    journal: Arc::clone(&journal),
                    identity,
                    max_envelope_bytes: replay_cfg.max_envelope_bytes,
                    // The schema-registry handle is not threaded here yet; the registry
                    // sequence is recorded as absent rather than a placeholder 0. It is
                    // provenance (excluded from capture_id) but still part of the stored
                    // canonical bytes, so whatever value it returns must be DETERMINISTIC
                    // and STABLE for a commit unit across retries - a differing value on
                    // retry would fail log_append_if_absent with a CaptureIdentityConflict.
                    // `None` is trivially stable. When bound for real, derive it from the
                    // unit's own retry-stable schema state (the registry sequence pinned to
                    // the events' schema versions), NOT a mutable global sequence sampled
                    // during capture.
                    registry_seq_fn: Arc::new(|| None),
                });
            let ret_cfg = RetentionConfig {
                max_age_ms: (replay_cfg.retention_secs > 0)
                    .then(|| (replay_cfg.retention_secs * 1000) as i64),
                max_entries: (replay_cfg.max_entries > 0)
                    .then_some(replay_cfg.max_entries),
                max_bytes: (replay_cfg.max_bytes > 0)
                    .then_some(replay_cfg.max_bytes),
                interval_secs: 60,
            };
            // Startup barrier + retention pin, installed synchronously from the durable job
            // BEFORE retention starts (its first tick fires immediately) and before the
            // coordinator consumes any event. This closes two races: retention truncating
            // below the job's needed seq on restart, and live delivery reaching a sink the
            // job means to keep paused.
            let store = ReplayJobStore::new(
                self.backend.clone(),
                &pipeline_name,
                &incarnation,
            );
            if let Some(stored) = store.get().await? {
                if let Some(p) = stored.job.pin_seq() {
                    pin.store(p, Ordering::SeqCst);
                }
                if stored.job.holds_pause() {
                    gate.exclude(
                        stored
                            .job
                            .selected_sinks
                            .iter()
                            .chain(stored.job.staged_sinks.iter())
                            .cloned(),
                    );
                }
            }

            // Retention is pinned to the active replay job through the shared `pin`: the
            // controller keeps it current while a job runs and clears it otherwise, so
            // retention never truncates envelopes a job still needs. The task is owned by
            // the PipelineRuntime and aborted on stop/delete/drop.
            let pin_for_ret = Arc::clone(&pin);
            retention_task = Some(spawn_retention_task(
                Arc::clone(&journal),
                pipeline_name.clone(),
                ret_cfg,
                Arc::new(move || pin_for_ret.load(Ordering::SeqCst)),
            ));

            let delivery: Arc<dyn ReplayDelivery> = Arc::new(
                CoordinatorReplayDelivery::new(
                    // Replay types values against the same schema context.
                    crate::coordinator::build_batch_processor_with_schemas(
                        replay_processors,
                        pipeline_name.clone(),
                        schema_context.clone(),
                    ),
                    sinks_by_id,
                    pipeline_name.clone(),
                )
                .with_exactly_once(
                    exactly_once_ids(&spec),
                    replay_sink_factory(
                        &spec,
                        &cancel,
                        &pipeline_name,
                        replay_source_schemas.clone(),
                        &sink_secrets,
                        es_resolver.clone(),
                    ),
                )
                .with_contracts(contracts.clone()),
            );
            let batch_limit = spec
                .spec
                .batch
                .as_ref()
                .and_then(|b| b.max_events)
                .unwrap_or(500)
                .max(1);
            let sink_ids: Arc<Vec<String>> =
                Arc::new(sinks.iter().map(|s| s.id().to_string()).collect());
            replay_ctx = Some(ReplayContext {
                backend: self.backend.clone(),
                journal,
                pipeline: pipeline_name.clone(),
                incarnation: incarnation.clone(),
                // Fresh per spawn so a replaced runtime (same incarnation) is distinguishable.
                generation: uuid::Uuid::now_v7().to_string(),
                gate,
                pause: pause_tx.clone(),
                quiesced: quiesce_ack_rx.clone(),
                sink_ids,
                exactly_once_sinks: Arc::new(exactly_once_ids(&spec)),
                commit_policy: spec.spec.commit_policy.clone(),
                delivery,
                pin,
                recovery,
                batch_limit,
                lifecycle_lock: Arc::new(tokio::sync::Mutex::new(())),
            });
            tracing::info!(
                pipeline = %pipeline_name,
                incarnation = %incarnation,
                "replay journaling enabled"
            );
        }

        let builder = builder.incidents(
            storage::adapters::incidents::IncidentStore::new(
                self.backend.clone(),
                &pipeline_name,
            ),
        );
        let coord = builder.build();
        let cancel_for_task = cancel.clone();
        let cancel_check = cancel.clone();
        let pname = pipeline_name.clone();

        let health_for_task = Arc::clone(&health);
        let (pipelines_for_coord, run_for_coord) =
            (Arc::clone(&self.pipelines), src_handle.boundary.clone());
        let mgr_for_restart = self.clone();

        let join = tokio::spawn(async move {
            let result = coord.run(event_rx, cancel_for_task, pause_rx).await;
            // A returned error means an internal failure (e.g. a terminal
            // required-sink failure), even though the coordinator self-cancelled
            // the shared token on its way out; an operator stop is a clean Ok
            // after cancellation. Mark the pipeline failed in every case except
            // that clean operator stop, so /health and /ready surface it.
            let exit = if coordinator_exit_failed(
                &result,
                cancel_check.is_cancelled(),
            ) {
                match &result {
                    Err(e) => {
                        let draft = crate::incidents::classify_coordinator_exit(
                            e,
                            health_for_task.epoch(),
                        );
                        crate::incidents::log_coordinator_failure(
                            &pname, e, &draft,
                        );
                        crate::incidents::TaskExit::Failed(draft)
                    }
                    // A clean stop nobody asked for: the source closed the
                    // event channel; its own exit attributes the failure.
                    Ok(()) => crate::incidents::TaskExit::ChannelClosed,
                }
            } else {
                crate::incidents::TaskExit::Clean
            };
            // A failed split transaction restarts the pipeline (bounded).
            // The restart acts only on this runtime, still failed: a patch,
            // a reset or an operator's own resume replaced or changed it.
            let mut exit = exit;
            if let crate::incidents::TaskExit::Failed(draft) = &mut exit {
                let mgr = mgr_for_restart.clone();
                let failed = Arc::clone(&health_for_task);
                let restart: crate::auto_restart::Restart =
                    Arc::new(move |name: String| {
                        let mgr = mgr.clone();
                        let failed = Arc::clone(&failed);
                        Box::pin(async move {
                            use crate::auto_restart::Outcome;
                            let same =
                                mgr.pipelines.read().get(&name).is_some_and(
                                    |rt| {
                                        Arc::ptr_eq(&rt.health, &failed)
                                            && rt.is_failed()
                                    },
                                );
                            if !same {
                                return Outcome::Skipped;
                            }
                            match PipelineController::resume(&mgr, &name).await
                            {
                                Ok(_) => Outcome::Done,
                                Err(e) => {
                                    tracing::warn!(
                                        pipeline = %name,
                                        error = %e,
                                        "the automatic restart failed"
                                    );
                                    Outcome::Failed
                                }
                            }
                        })
                    });
                mgr_for_restart
                    .auto_restart
                    .on_failure(&pname, draft, restart);
            }
            // The transition first, then the gauge, computed from it.
            health_for_task.exit(crate::incidents::Task::Coordinator, exit);
            publish_run_status(
                &pipelines_for_coord,
                &pname,
                &run_for_coord,
                |v| set_status_gauge(&pname, v),
            );
            info!(pipeline = %pname, "pipeline coordinator exited");
            result
        });

        // The status gauge is set when the runtime is registered (`register`),
        // under the lock every writer for this run uses.

        // Resume an in-flight replay job across a restart: if the durable job is still
        // active, spawn a controller to drive it to completion (the startup barrier above
        // already reinstalled its pauses before the coordinator began delivering).
        let mut replay_controller: Option<(CancellationToken, JoinHandle<()>)> =
            None;
        if let Some(ctx) = &replay_ctx {
            let has_active_job = ctx
                .store()
                .get()
                .await?
                .map(|s| s.job.is_active())
                .unwrap_or(false);
            if has_active_job {
                let job_cancel = CancellationToken::new();
                let controller = ctx.build_controller(job_cancel.clone());
                let pname = pipeline_name.clone();
                let task = tokio::spawn(async move {
                    if let Err(e) = controller.run().await {
                        tracing::warn!(
                            pipeline = %pname,
                            error = %format!("{e:#}"),
                            "resumed replay job failed"
                        );
                    }
                });
                replay_controller = Some((job_cancel, task));
            }
        }

        // Emit pipeline info metric with labels for Grafana joins.
        // This is a constant gauge (always 1) that carries metadata as labels.
        let tenant = spec.metadata.tenant.clone();
        let mut info_labels = vec![
            ("pipeline".to_string(), pipeline_name.clone()),
            ("tenant".to_string(), tenant),
        ];
        for (k, v) in &spec.metadata.labels {
            info_labels.push((k.clone(), v.clone()));
        }
        // Build gauge with dynamic labels - use the pipeline + tenant as fixed,
        // and emit user labels as part of the metric name context.
        gauge!(
            "deltaforge_pipeline_info",
            "pipeline" => pipeline_name.clone(),
            "tenant" => spec.metadata.tenant.clone(),
        )
        .set(1.0);

        Ok(PipelineRuntime {
            spec,
            status: if paused {
                PipelineStatus::Paused
            } else {
                PipelineStatus::Running
            },
            health,
            cancel,
            pause: pause_tx,
            sources: vec![src_handle],
            join: Some(join),
            schema_loader,
            registry_scope,
            table_patterns,
            sensor_state: sensor_for_runtime,
            dlq_writer,
            retention_task,
            replay_ctx,
            replay_controller,
            started_at: std::time::Instant::now(),
        })
    }

    /// Start a pipeline. Serialized against other start/stop/delete/patch
    /// operations so the name check, source-id claim, spawn, and registration
    /// happen atomically (no two concurrent starts can both pass the checks).
    pub async fn start_pipeline(
        &self,
        spec: PipelineSpec,
    ) -> Result<PipeInfo, PipelineAPIError> {
        let _lifecycle = self.lifecycle.lock().await;
        self.start_pipeline_locked(spec).await
    }

    /// Start body run while the lifecycle lock is held. Never acquires the lock
    /// itself, so lock-holding callers (`patch`) can reuse it without deadlock.
    async fn start_pipeline_locked(
        &self,
        spec: PipelineSpec,
    ) -> Result<PipeInfo, PipelineAPIError> {
        self.start_pipeline_locked_in(spec, false).await
    }

    /// [`Self::start_pipeline_locked`], paused from the start when `paused`.
    pub(crate) async fn start_pipeline_locked_in(
        &self,
        spec: PipelineSpec,
        paused: bool,
    ) -> Result<PipeInfo, PipelineAPIError> {
        let name = spec.metadata.name.clone();

        if self.pipelines.read().contains_key(&name) {
            return Err(PipelineAPIError::AlreadyExists(name));
        }

        // A pipeline with an unfinished recovery operation is registered
        // stopped and never started (`docs/design/recovery-cli.md`).
        if let Some(held) = self.held_for_recovery(&spec).await? {
            return Ok(self.register(name, held));
        }

        // Reject impossible commit-policy configurations up front (e.g. a
        // quorum larger than the sink count) so the operator gets an actionable
        // error instead of a pipeline that can never commit a checkpoint.
        crate::coordinator::validate_commit_policy(
            &spec.spec.commit_policy,
            spec.spec.sinks.len(),
        )
        .map_err(|e| PipelineAPIError::Failed(anyhow::anyhow!(e)))?;
        spec.spec
            .metrics
            .per_table
            .validate()
            .map_err(|e| PipelineAPIError::Failed(anyhow::anyhow!(e)))?;
        crate::pipeline_metrics::check(&spec)
            .map_err(PipelineAPIError::BadRequest)?;

        // The source id must be free, or this pipeline's, before its binding
        // is read or written: another pipeline's create must never replace
        // the binding of a source that is registered, starting or claimed.
        // (Starts are serialized by the lifecycle lock, so none is starting
        // concurrently.)
        let source_id = spec.spec.source.source_id().to_string();
        let registered_by_other =
            self.pipelines.read().iter().find_map(|(n, r)| {
                (n != &name && r.spec.spec.source.source_id() == source_id)
                    .then(|| n.clone())
            });
        if let Some(owner) = registered_by_other {
            return Err(source_in_use(&source_id, &owner));
        }
        if let Some((_, owner)) = self
            .backend
            .slot_get(ACTIVE_SOURCES_NS, &source_id)
            .await
            .map_err(PipelineAPIError::Failed)?
        {
            let owner = String::from_utf8_lossy(&owner).into_owned();
            if owner != name {
                return Err(source_in_use(&source_id, &owner));
            }
        }

        // Retained state: the spec must match the binding the source's
        // retained state was written under, or bind it on a first start.
        // Before the claim, and before anything reads or writes that state.
        crate::state_binding::check_and_bind(
            &self.backend,
            self.external.as_ref(),
            &spec,
        )
        .await
        .map_err(binding_api_error)?;

        // Claim the source id before spawning so two pipelines can never share a
        // source id and corrupt each other's checkpoints. A restart of the same
        // pipeline reuses its own claim; a different pipeline is rejected.
        let newly_claimed = self.claim_source_id(&source_id, &name).await?;

        let runtime = match self
            .spawn_pipeline_carrying(spec, Vec::new(), paused)
            .await
        {
            Ok(runtime) => runtime,
            Err(e) => {
                // A failed start must not leave behind a claim this call minted.
                // (A restart reused an existing claim; that one stays and is
                // released on delete.)
                if newly_claimed {
                    if let Err(re) = self
                        .backend
                        .slot_delete(ACTIVE_SOURCES_NS, &source_id)
                        .await
                    {
                        tracing::warn!(
                            pipeline = %name, source_id = %source_id, error = %re,
                            "failed to release active-source claim after a \
                             failed start; source id stays locked until retry"
                        );
                    }
                }
                return Err(PipelineAPIError::Failed(e));
            }
        };
        Ok(self.register(name, runtime))
    }

    /// Claim `source_id` for `pipeline_name` before the pipeline starts.
    ///
    /// Checkpoints are keyed by `source_id`, so two pipelines sharing one would
    /// clobber each other. This uses the durable create-only-if-absent slot to
    /// admit exactly one owner. Returns `true` when this call minted the claim,
    /// `false` when the same pipeline already owned it (a restart), and
    /// `Err(Conflict)` when a different pipeline owns it.
    async fn claim_source_id(
        &self,
        source_id: &str,
        pipeline_name: &str,
    ) -> Result<bool, PipelineAPIError> {
        match self
            .backend
            .slot_create(ACTIVE_SOURCES_NS, source_id, pipeline_name.as_bytes())
            .await
            .map_err(PipelineAPIError::Failed)?
        {
            Some(_) => Ok(true),
            None => {
                let owner = self
                    .backend
                    .slot_get(ACTIVE_SOURCES_NS, source_id)
                    .await
                    .map_err(PipelineAPIError::Failed)?
                    .map(|(_, bytes)| {
                        String::from_utf8_lossy(&bytes).into_owned()
                    })
                    .unwrap_or_default();
                if owner == pipeline_name {
                    Ok(false)
                } else {
                    Err(source_in_use(source_id, &owner))
                }
            }
        }
    }

    /// Stop a pipeline. Serialized against other lifecycle operations. Awaits
    /// full termination of the coordinator and source tasks before returning, so
    /// a caller can rely on the pipeline having stopped writing once this returns.
    /// Stop every pipeline and await its tasks (coordinator, source,
    /// retention, replay). On return no pipeline task - and so no schema
    /// registry writer - is running; the server then releases the store gate.
    pub async fn shutdown_all(&self) {
        let _lifecycle = self.lifecycle.lock().await;
        let names: Vec<String> =
            self.pipelines.read().keys().cloned().collect();
        for name in names {
            if let Err(e) = self.stop_pipeline_locked(&name).await {
                tracing::warn!(pipeline = %name, error = %e, "stop during shutdown");
            }
        }
    }

    pub async fn stop_pipeline(
        &self,
        name: &str,
    ) -> Result<(), PipelineAPIError> {
        let _lifecycle = self.lifecycle.lock().await;
        self.stop_pipeline_locked(name).await
    }

    /// Stop body run while the lifecycle lock is held. Cancels the coordinator,
    /// source, retention, and replay tasks and **awaits** the coordinator + source
    /// joins so the pipeline is confirmed terminated (no further checkpoint writes)
    /// before this returns - the synchronous teardown that `delete` depends on.
    pub(crate) async fn stop_pipeline_locked(
        &self,
        name: &str,
    ) -> Result<(), PipelineAPIError> {
        let mut runtime = self
            .pipelines
            .write()
            .remove(name)
            .ok_or_else(|| PipelineAPIError::NotFound(name.to_string()))?;

        runtime.cancel.cancel();
        // Stop the replay-retention background task with the coordinator.
        // Aborted tasks are awaited too, so nothing of this pipeline still
        // runs when stop returns.
        if let Some(task) = runtime.retention_task.take() {
            task.abort();
            let _ = task.await;
        }
        // Stop any in-flight replay controller (a restart's startup barrier resumes it).
        if let Some((c, task)) = runtime.replay_controller.take() {
            c.cancel();
            task.abort();
            let _ = task.await;
        }
        let sources = std::mem::take(&mut runtime.sources);
        for src in &sources {
            src.cancel.cancel();
        }

        if let Some(join) = runtime.join.take() {
            let _ = join.await;
        }
        for src in sources {
            let _ = src.join.await;
        }

        gauge!("deltaforge_pipeline_status", "pipeline" => name.to_string())
            .set(0.0);
        Ok(())
    }

    /// Cancel and AWAIT the coordinator + source tasks for `name` in place,
    /// without removing the runtime from the registry, so the caller (`delete`)
    /// stays retryable with full state if a later step fails. Awaits the join
    /// handles held in the runtime, so on return the tasks are confirmed
    /// terminated and no longer writing checkpoints. Idempotent: once the handles
    /// are taken and awaited, later calls find none and return at once. The
    /// lifecycle lock must be held.
    async fn terminate_pipeline_tasks(&self, name: &str) {
        let (cancel, sources, join, retention, replay) = {
            let mut guard = self.pipelines.write();
            let Some(rt) = guard.get_mut(name) else {
                return;
            };
            rt.status = PipelineStatus::Stopped;
            rt.health.shutdown();
            (
                rt.cancel.clone(),
                std::mem::take(&mut rt.sources),
                rt.join.take(),
                rt.retention_task.take(),
                rt.replay_controller.take(),
            )
        };

        cancel.cancel();
        if let Some(task) = retention {
            task.abort();
        }
        if let Some((c, task)) = replay {
            c.cancel();
            task.abort();
        }
        for src in &sources {
            src.cancel.cancel();
        }
        if let Some(join) = join {
            let _ = join.await;
        }
        for src in sources {
            let _ = src.join.await;
        }
        self.refresh_status_gauge(name);
    }

    fn health_of(
        &self,
        name: &str,
    ) -> Result<Arc<crate::incidents::PipelineHealth>, PipelineAPIError> {
        self.pipelines
            .read()
            .get(name)
            .map(|rt| Arc::clone(&rt.health))
            .ok_or_else(|| PipelineAPIError::NotFound(name.to_string()))
    }

    /// The incident status shown with a pipeline: its primary incident, open
    /// or acknowledged blocking incidents (durable ones and those whose write
    /// is still being retried) and the overflow's blocking count.
    async fn incident_status(
        &self,
        name: &str,
    ) -> Option<rest_api::pipelines::PipelineIncidents> {
        let health = self.health_of(name).ok()?;
        let known = health.known();
        let mut status = rest_api::pipelines::PipelineIncidents {
            primary: health.blocking_incident().map(|id| id.0),
            primary_final: health.primary_is_final(),
            durability_pending: known.iter().any(|k| !k.durable),
            ..Default::default()
        };
        let records = match health.store().list().await {
            Ok(r) => r,
            Err(_) => {
                status.store_unavailable = true;
                Vec::new()
            }
        };
        for rec in records.iter().filter(|r| r.is_blocking()) {
            match &rec.overflow {
                Some(summary) => status.overflow_blocking += summary.blocking,
                None => {
                    status.blocking.push(crate::incidents::record_view(rec))
                }
            }
        }
        for k in known.iter().filter(|k| !k.durable) {
            if k.draft.safety_state.is_blocking()
                && !records.iter().any(|r| r.incident_id == k.id)
            {
                status.blocking.push(crate::incidents::known_view(k));
            }
        }
        Some(status)
    }

    pub fn list_pipelines(&self) -> Vec<PipeInfo> {
        self.pipelines.read().values().map(|r| r.info()).collect()
    }

    pub fn get_pipeline(&self, name: &str) -> Option<PipeInfo> {
        self.pipelines.read().get(name).map(|r| r.info())
    }

    /// Lift the replay context out from under the pipelines lock (so async work does not
    /// hold the parking_lot guard).
    fn replay_ctx_of(
        &self,
        name: &str,
    ) -> Result<ReplayContext, PipelineAPIError> {
        let guard = self.pipelines.read();
        let rt = guard
            .get(name)
            .ok_or_else(|| PipelineAPIError::NotFound(name.to_string()))?;
        rt.replay_ctx.clone().ok_or_else(|| {
            PipelineAPIError::Failed(anyhow::anyhow!(
                "replay is not enabled for pipeline '{name}' (set journal.replay.enabled)"
            ))
        })
    }

    /// The table job store of source `source` of pipeline `name`, with its
    /// table patterns.
    fn job_store(
        &self,
        name: &str,
        source: &str,
    ) -> Result<(sources::snapshot_jobs::JobStore, Vec<String>), PipelineAPIError>
    {
        let guard = self.pipelines.read();
        let runtime = guard
            .get(name)
            .ok_or_else(|| PipelineAPIError::NotFound(name.to_string()))?;
        let (id, tables) = match &runtime.spec.spec.source {
            deltaforge_config::SourceCfg::Postgres(c) => (&c.id, &c.tables),
            deltaforge_config::SourceCfg::Mysql(c) => (&c.id, &c.tables),
            deltaforge_config::SourceCfg::Mariadb(c) => (&c.id, &c.tables),
            deltaforge_config::SourceCfg::Mongodb(c) => (&c.id, &c.collections),
        };
        if id != source {
            return Err(PipelineAPIError::NotFound(format!(
                "source {source} of pipeline {name}"
            )));
        }
        Ok((
            sources::snapshot_jobs::JobStore::new(self.backend.clone(), id),
            tables.clone(),
        ))
    }

    /// Start a replay job for a pipeline: create the durable job, then spawn a controller to
    /// drive it (historical delivery, catch-up, handoff). Returns the new job id. The store
    /// rejects a second active job, so callers get `AlreadyActive` rather than two runners.
    #[allow(clippy::too_many_arguments)]
    pub async fn start_replay(
        &self,
        name: &str,
        selected_sinks: Vec<String>,
        staged_sinks: Vec<String>,
        from_seq: u64,
        through_seq: Option<u64>,
        encoder_schema_policy: EncoderSchemaPolicy,
        dry_run: bool,
        allow_duplicates: bool,
    ) -> Result<String, PipelineAPIError> {
        // Its own task: a request dropped mid-start (a client disconnect)
        // never leaves ingestion paused or a job reserved and uncommitted.
        let this = self.clone();
        let name = name.to_string();
        tokio::spawn(async move {
            this.start_replay_now(
                &name,
                selected_sinks,
                staged_sinks,
                from_seq,
                through_seq,
                encoder_schema_policy,
                dry_run,
                allow_duplicates,
            )
            .await
        })
        .await
        .map_err(|e| {
            PipelineAPIError::Failed(anyhow::anyhow!("replay start task: {e}"))
        })?
    }

    #[allow(clippy::too_many_arguments)]
    async fn start_replay_now(
        &self,
        name: &str,
        selected_sinks: Vec<String>,
        staged_sinks: Vec<String>,
        from_seq: u64,
        through_seq: Option<u64>,
        encoder_schema_policy: EncoderSchemaPolicy,
        dry_run: bool,
        allow_duplicates: bool,
    ) -> Result<String, PipelineAPIError> {
        let ctx = self.replay_ctx_of(name)?;
        // Serialize the entire start against concurrent starts/cancels for this runtime, so
        // the shared reservation pin cannot be read/lowered/restored by two operations at
        // once. Cloned contexts share one per-runtime mutex.
        let _lifecycle = ctx.lifecycle_lock.clone();
        let _guard = _lifecycle.lock().await;

        // Authorize the request BEFORE creating the job or pausing anything. These are all
        // client errors (400).
        authorize_replay_start(
            name,
            &ctx.sink_ids,
            &ctx.commit_policy,
            &selected_sinks,
            &staged_sinks,
            &encoder_schema_policy,
            dry_run,
        )
        .and_then(|()| {
            check_exactly_once_replay(
                &ctx.exactly_once_sinks,
                &selected_sinks,
                allow_duplicates,
            )
        })
        .map_err(|e| PipelineAPIError::BadRequest(e.to_string()))?;

        // A sink stranded out of live delivery (a progress-writing sink after
        // a failed batch, or after a failed or cancelled job) missed changes
        // no replay range can name: only the restart delivers them again.
        if let Some(id) = selected_sinks
            .iter()
            .chain(&staged_sinks)
            .find(|id| ctx.gate.is_stranded(id))
        {
            return Err(PipelineAPIError::Conflict(format!(
                "sink {id} of pipeline '{name}' is out of live delivery until \
                 the pipeline restarts (it missed changes after a failure or \
                 a failed or cancelled replay); restart the pipeline first"
            )));
        }

        // A start past the journal head would skip the live events journaled
        // between the head and `from_seq` while the targets are excluded from
        // live delivery. The head only grows, so a start at or below it now
        // covers every event journaled after the exclusion.
        let head = ctx
            .journal
            .stream_meta()
            .await
            .map_err(PipelineAPIError::Failed)?
            .head_seq;
        if from_seq > head {
            return Err(PipelineAPIError::BadRequest(format!(
                "replay from_seq {from_seq} is past the journal head {head}"
            )));
        }

        let job_id = uuid::Uuid::now_v7().to_string();
        let now = now_ms();
        let job = ReplayJob::new(
            job_id.clone(),
            name,
            &ctx.incarnation,
            selected_sinks,
            staged_sinks,
            from_seq,
            through_seq,
            encoder_schema_policy,
            dry_run,
            now,
        )
        // Construction invariants (range, targets, sink hygiene) are client errors (400).
        .map_err(|e| PipelineAPIError::BadRequest(e.to_string()))?
        .with_allow_duplicates(allow_duplicates);

        // Exclude the targets only at a quiesced commit-unit boundary: a
        // live unit journaled before the exclusion but still being delivered
        // would otherwise reach neither the target (excluded when its
        // delivery runs) nor the replay (at or below a start at the head).
        // Quiesced, every journaled unit was delivered live, and every later
        // one is journaled past the head, inside the replayed range. The
        // durable job is created only once quiesced: a crash before that
        // leaves no job, a crash after it resumes a job whose every earlier
        // unit reached its targets.
        // After a restart the source reads again units the journal holds
        // (they keep their seq, at or below the head): until live ingestion
        // passed them, a start at the head could skip one not yet delivered.
        if job.holds_pause() && !ctx.recovery.caught_up() {
            return Err(PipelineAPIError::Conflict(format!(
                "pipeline '{name}' is still delivering again the changes \
                 journaled before its restart; retry the replay when it caught up"
            )));
        }

        // An active job refuses a second one (the durable create decides;
        // this only spares a quiesce that would be for nothing).
        if let Some(active) = ctx
            .store()
            .get()
            .await
            .map_err(PipelineAPIError::Failed)?
            .filter(|s| s.job.is_active())
        {
            return Err(PipelineAPIError::Conflict(format!(
                "replay job {} is already active for pipeline '{name}'",
                active.job.job_id
            )));
        }
        use crate::replay_controller::IngestionControl;
        let ingestion = crate::replay_controller::PauseIngestionControl::new(
            ctx.pause.clone(),
            ctx.quiesced.clone(),
        );
        let quiesced = job.holds_pause();
        if quiesced {
            let reached = tokio::time::timeout(
                REPLAY_START_QUIESCE_TIMEOUT,
                ingestion.quiesce(),
            )
            .await;
            let refused = match reached {
                Ok(Ok(())) => None,
                Ok(Err(e)) => Some(format!("{e:#}")),
                Err(_) => Some(format!(
                    "no transaction boundary within {}s",
                    REPLAY_START_QUIESCE_TIMEOUT.as_secs()
                )),
            };
            if let Some(why) = refused {
                ingestion.resume().await;
                return Err(PipelineAPIError::Conflict(format!(
                    "pipeline '{name}': {why}; replay not started"
                )));
            }
            // Drained: a sink that failed a batch in the drain is stranded
            // now, and stays so (nothing is delivered until the resume).
            if let Some(id) = job
                .selected_sinks
                .iter()
                .chain(&job.staged_sinks)
                .find(|id| ctx.gate.is_stranded(id))
            {
                ingestion.resume().await;
                return Err(PipelineAPIError::Conflict(format!(
                    "sink {id} of pipeline '{name}' failed a batch and is out \
                     of live delivery until the pipeline restarts"
                )));
            }
        }
        // Pre-install a RESERVATION pin (the lowest seq the job needs) before the durable
        // create, so concurrent retention cannot truncate the requested range during the
        // reserve window. Remember the prior pin to restore it if the create fails.
        let prev_pin = ctx.pin.load(Ordering::SeqCst);
        if let Some(p) = job.pin_seq() {
            ctx.pin.fetch_min(p, Ordering::SeqCst);
        }
        if let Err(e) = self.reserve_replay_job(&ctx, &job).await {
            // No job was created: restore the pin we speculatively lowered.
            ctx.pin.store(prev_pin, Ordering::SeqCst);
            if quiesced {
                ingestion.resume().await;
            }
            return Err(e);
        }

        // Exclude while quiesced, then resume before the controller exists:
        // its handoff quiesces again on its own, and no resume of this start
        // can release ingestion in the middle of that handoff.
        if quiesced {
            ctx.gate.exclude(job.selected_sinks.iter().cloned());
            ingestion.resume().await;
        }

        // Commit (promote the pin + install the gate + spawn/attach the controller) only if
        // the pipeline is still the same live runtime generation. Otherwise roll the reserved
        // job back, clearing the reservation pin ONLY once cancellation is durably confirmed.
        let committed = self.commit_replay_job(&ctx, &job);
        if !committed && quiesced {
            ctx.gate.include(job.selected_sinks.iter().cloned());
        }
        if committed {
            Ok(job_id)
        } else {
            self.rollback_replay_job(&ctx, prev_pin).await?;
            Err(PipelineAPIError::Conflict(format!(
                "pipeline '{name}' changed during replay start; job cancelled"
            )))
        }
    }

    /// Reserve a replay job by durably creating it. No gate/controller are installed here -
    /// those happen only on [`Self::commit_replay_job`]; the retention pin is pre-installed by
    /// the caller. `AlreadyActive` maps to a 409 conflict; other store errors to 500.
    async fn reserve_replay_job(
        &self,
        ctx: &ReplayContext,
        job: &ReplayJob,
    ) -> Result<(), PipelineAPIError> {
        ctx.store().create(job).await.map(|_| ()).map_err(|e| {
            if e.downcast_ref::<crate::replay_job::ReplayJobError>()
                .is_some_and(|e| {
                    matches!(
                        e,
                        crate::replay_job::ReplayJobError::AlreadyActive { .. }
                    )
                })
            {
                PipelineAPIError::Conflict(e.to_string())
            } else {
                PipelineAPIError::Failed(e)
            }
        })
    }

    /// Commit a reserved job under the pipelines write lock: if the pipeline is still the
    /// same live runtime (matching BOTH incarnation and per-spawn generation) and in an
    /// eligible state, promote the retention pin, install the sink exclusions, spawn the
    /// controller, and attach it (aborting any stale one). Returns whether it committed. The
    /// gate/spawn/attach side effects happen only on the committed path.
    fn commit_replay_job(&self, ctx: &ReplayContext, job: &ReplayJob) -> bool {
        let mut guard = self.pipelines.write();
        let Some(rt) = guard.get_mut(&ctx.pipeline) else {
            return false;
        };
        let same_runtime = rt.replay_ctx.as_ref().is_some_and(|c| {
            c.incarnation == ctx.incarnation && c.generation == ctx.generation
        });
        let eligible = same_runtime
            && matches!(
                rt.status,
                PipelineStatus::Running | PipelineStatus::Paused
            );
        if !eligible {
            return false;
        }
        // Promote the reservation pin to the committed job's pin (same value; the controller
        // maintains it from here).
        if let Some(pin) = job.pin_seq() {
            ctx.pin.store(pin, Ordering::SeqCst);
        }
        if job.holds_pause() {
            ctx.gate.exclude(job.selected_sinks.iter().cloned());
        }
        let job_cancel = CancellationToken::new();
        let controller = ctx.build_controller(job_cancel.clone());
        let pname = ctx.pipeline.clone();
        let task = tokio::spawn(async move {
            if let Err(e) = controller.run().await {
                tracing::warn!(
                    pipeline = %pname,
                    error = %format!("{e:#}"),
                    "replay job failed"
                );
            }
        });
        if let Some((c, t)) = rt.replay_controller.replace((job_cancel, task)) {
            c.cancel();
            t.abort();
        }
        true
    }

    /// Roll back a reserved-but-not-committed job: durably cancel it, then clear the
    /// reservation pin (restoring `prev_pin`). Read/CAS failures propagate: the caller must
    /// NOT report the job cancelled unless this returns `Ok`, and the reservation pin is left
    /// installed on failure so retention still protects the (still-active) reserved range.
    async fn rollback_replay_job(
        &self,
        ctx: &ReplayContext,
        prev_pin: u64,
    ) -> Result<(), PipelineAPIError> {
        if let Some(stored) =
            ctx.store().get().await.map_err(PipelineAPIError::Failed)?
        {
            if stored.job.is_active() {
                let cancelled = stored
                    .job
                    .advance(ReplayPhase::Cancelled, now_ms())
                    .map_err(|e| {
                        PipelineAPIError::Failed(anyhow::anyhow!(e))
                    })?;
                ctx.store()
                    .compare_and_set(stored.version, &cancelled)
                    .await
                    .map_err(PipelineAPIError::Failed)?;
            }
        }
        // Cancellation is durably confirmed (or there was no job): release the reservation pin.
        ctx.pin.store(prev_pin, Ordering::SeqCst);
        Ok(())
    }

    /// Cancel the active replay job for a pipeline: stop the controller, persist the
    /// cancellation, and only then return the paused/staged sinks to the live set. Idempotent
    /// when no active job exists.
    pub async fn cancel_replay(
        &self,
        name: &str,
    ) -> Result<(), PipelineAPIError> {
        let ctx = self.replay_ctx_of(name)?;
        // Serialize against concurrent starts/cancels for this runtime (shares the pin and
        // ownership with them).
        let _lifecycle = ctx.lifecycle_lock.clone();
        let _guard = _lifecycle.lock().await;

        // Stop the controller first so it cannot race the cancellation.
        if let Some(rt) = self.pipelines.write().get_mut(name) {
            if let Some((c, t)) = rt.replay_controller.take() {
                c.cancel();
                t.abort();
            }
        }

        // Persist the cancellation BEFORE releasing ownership. If it cannot be persisted
        // (persistent CAS conflict), return an error and leave the gate/pin/pause installed
        // so durable and runtime state never disagree.
        let targets =
            match self.persist_replay_cancellation(&ctx.store()).await? {
                Some(t) => t,
                None => return Ok(()), // no job to cancel
            };

        // Cancellation is durable: now restore live delivery.
        ctx.gate.include_held(targets.iter());
        ctx.pin.store(u64::MAX, Ordering::SeqCst);
        ctx.pause.send_modify(|s| s.replay = false);
        Ok(())
    }

    /// Persist the active job's cancellation, retrying on version conflict, and return the
    /// job's target sinks to release (or `None` when no job exists). A job already at
    /// `LiveRestored` is finalized to `Completed` (cancel is illegal there). A persistent
    /// conflict returns `Err` - the caller must NOT release ownership.
    async fn persist_replay_cancellation(
        &self,
        store: &ReplayJobStore,
    ) -> Result<Option<Vec<String>>, PipelineAPIError> {
        for _ in 0..5 {
            let stored =
                match store.get().await.map_err(PipelineAPIError::Failed)? {
                    Some(s) => s,
                    None => return Ok(None),
                };
            let targets: Vec<String> = stored
                .job
                .selected_sinks
                .iter()
                .chain(stored.job.staged_sinks.iter())
                .cloned()
                .collect();
            if !stored.job.is_active() {
                // Already terminal: nothing to persist, but release ownership below in case a
                // crash left it installed.
                return Ok(Some(targets));
            }
            let target =
                if matches!(stored.job.phase, ReplayPhase::LiveRestored) {
                    ReplayPhase::Completed
                } else {
                    ReplayPhase::Cancelled
                };
            let next = stored
                .job
                .advance(target, now_ms())
                .map_err(|e| PipelineAPIError::Failed(anyhow::anyhow!(e)))?;
            match store.compare_and_set(stored.version, &next).await {
                Ok(_) => return Ok(Some(targets)),
                Err(e) => {
                    if e.downcast_ref::<crate::replay_job::ReplayJobError>()
                        .is_some_and(|e| {
                            matches!(
                                e,
                                crate::replay_job::ReplayJobError::VersionConflict { .. }
                            )
                        })
                    {
                        continue;
                    }
                    return Err(PipelineAPIError::Failed(e));
                }
            }
        }
        Err(PipelineAPIError::Failed(anyhow::anyhow!(
            "could not persist replay cancellation after repeated version conflicts"
        )))
    }
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

/// Authorize a replay start against the pipeline's sinks and commit policy, before any job
/// is created or any sink is paused: staged-sink backfill is not supported yet, every
/// selected sink must exist, and excluding the selected sinks must leave the commit policy
/// satisfiable (so the live pipeline cannot stall while sinks are held out).
/// Builds a replay job's own producer for an exactly-once Kafka sink
/// ([`sinks::kafka::KafkaSink::new_replay`]), with the sink's filter.
fn replay_sink_factory(
    spec: &PipelineSpec,
    cancel: &CancellationToken,
    pipeline: &str,
    source_schemas: Option<sinks::SinkSchemas>,
    secrets: &Arc<sinks::ResolvedSinkSecrets>,
    table_resolver: Option<sinks::elasticsearch::EsSchemaResolver>,
) -> crate::replay_controller::ReplaySinkFactory {
    let cfgs: HashMap<String, deltaforge_config::KafkaSinkCfg> = spec
        .spec
        .sinks
        .iter()
        .filter_map(|s| match s {
            deltaforge_config::SinkCfg::Kafka(k)
                if k.exactly_once == Some(true) =>
            {
                Some((k.id.clone(), k.clone()))
            }
            _ => None,
        })
        .collect();
    let secrets = Arc::clone(secrets);
    let (cancel, pipeline) = (cancel.clone(), pipeline.to_string());
    Arc::new(move |job: &str, id: &str| {
        let cfg = cfgs
            .get(id)
            .ok_or_else(|| anyhow::anyhow!("no exactly-once sink '{id}'"))?;
        let creds = secrets.for_sink(id);
        let sink: deltaforge_core::ArcDynSink = Arc::new(
            sinks::kafka::KafkaSink::new_replay(
                cfg,
                cancel.clone(),
                &pipeline,
                source_schemas.as_ref().and_then(|s| s.for_sink(id)),
                creds,
                job,
            )?
            .with_table_resolver(table_resolver.clone()),
        );
        Ok(match &cfg.filter {
            Some(f) if f.is_active() => {
                sinks::FilteredSink::wrap(sink, f.clone())
            }
            _ => sink,
        })
    })
}

/// The ids of the pipeline's exactly-once Kafka sinks.
fn exactly_once_ids(spec: &PipelineSpec) -> Vec<String> {
    spec.spec
        .sinks
        .iter()
        .filter_map(|s| match s {
            deltaforge_config::SinkCfg::Kafka(k)
                if k.exactly_once == Some(true) =>
            {
                Some(k.id.clone())
            }
            _ => None,
        })
        .collect()
}

/// The replay recovery state at a start: the furthest checkpoints of the
/// retained journal units by the source's order (never by journal order:
/// after retention and a second restart a later entry can hold an earlier
/// position), and whether every stored checkpoint of the source and its
/// sinks is already past all of them (the source then reads none of the
/// journal's units again).
async fn replay_recovery(
    journal: &dyn crate::replay_journal::JournalLog,
    store: &dyn CheckpointStore,
    source_id: &str,
    compare: crate::coordinator::CheckpointOrderFn,
) -> Result<crate::coordinator::ReplayRecovery> {
    let meta = journal.stream_meta().await?;
    let at_or_past = |a: &[u8], b: &[u8]| {
        matches!(
            compare(a, b),
            CheckpointOrder::After | CheckpointOrder::Equal
        )
    };
    // The maximal retained checkpoints: each new one replaces those it
    // passes, and is dropped when one kept passes it.
    let mut targets: Vec<Vec<u8>> = Vec::new();
    let mut cursor = meta.min_valid_from_seq;
    if meta.oldest_seq.is_some() {
        loop {
            let page = journal.read_since(cursor, 256).await?;
            let Some(last) = page.last() else { break };
            cursor = last.seq;
            for env in &page {
                let cp = hex_bytes(&env.payload.boundary.checkpoint_hex)?;
                if targets.iter().any(|t| at_or_past(t, &cp)) {
                    continue;
                }
                targets.retain(|t| !at_or_past(&cp, t));
                targets.push(cp);
            }
        }
    }
    if targets.is_empty() {
        return Ok(crate::coordinator::ReplayRecovery::new(
            Vec::new(),
            true,
            compare,
        ));
    }
    let sinks = format!("{source_id}::sink::");
    let mut stored = 0usize;
    let mut all_past = true;
    for key in store.list_with_prefix(source_id).await? {
        if key != source_id && !key.starts_with(&sinks) {
            continue;
        }
        if let Some(raw) = store.get_raw(&key).await? {
            stored += 1;
            if !targets.iter().all(|t| at_or_past(&raw, t)) {
                all_past = false;
            }
        }
    }
    Ok(crate::coordinator::ReplayRecovery::new(
        targets,
        stored > 0 && all_past,
        compare,
    ))
}

/// `hex` as bytes.
fn hex_bytes(hex: &str) -> Result<Vec<u8>> {
    anyhow::ensure!(hex.len().is_multiple_of(2), "invalid hex length");
    (0..hex.len())
        .step_by(2)
        .map(|i| {
            u8::from_str_radix(&hex[i..i + 2], 16)
                .map_err(|e| anyhow::anyhow!("invalid hex: {e}"))
        })
        .collect()
}

/// The sinks whose position is a progress record they write in the target
/// with every batch (exactly-once Kafka and the database sinks): after a
/// failed or cancelled replay job they stay out of live delivery until the
/// pipeline restarts, as a held checkpoint cannot hold them.
fn progress_sink_ids(spec: &PipelineSpec) -> Vec<String> {
    let mut ids = exactly_once_ids(spec);
    ids.extend(spec.spec.sinks.iter().filter_map(|s| match s {
        deltaforge_config::SinkCfg::Mysql(c) => Some(c.id.clone()),
        deltaforge_config::SinkCfg::Postgres(c) => Some(c.id.clone()),
        // A durable_v2 S3 sink: its HEAD is its position.
        deltaforge_config::SinkCfg::S3(c)
            if c.durability == deltaforge_config::S3Durability::DurableV2 =>
        {
            Some(c.id.clone())
        }
        _ => None,
    }));
    ids
}

/// A replay re-sends history on purpose, so into an exactly-once sink it
/// can only deliver duplicates: refused unless the request accepts them
/// (`allow_duplicates`), and then written under the job's own
/// transactional id, never moving the sink's committed position.
fn check_exactly_once_replay(
    exactly_once: &[String],
    selected: &[String],
    allow_duplicates: bool,
) -> Result<()> {
    if let Some(id) = selected.iter().find(|s| exactly_once.contains(s))
        && !allow_duplicates
    {
        anyhow::bail!(
            "sink '{id}' is exactly-once: a replay into it delivers \
             duplicates; set allow_duplicates: true to accept them, or \
             replay to another sink"
        );
    }
    Ok(())
}

fn authorize_replay_start(
    pipeline: &str,
    sink_ids: &[String],
    commit_policy: &Option<deltaforge_config::CommitPolicy>,
    selected: &[String],
    staged: &[String],
    encoder_schema_policy: &EncoderSchemaPolicy,
    dry_run: bool,
) -> Result<()> {
    // The current Sink API cannot honor a pinned/at-capture encoder schema, so reject those
    // policies up front rather than creating a job that would fail on first delivery.
    if !matches!(encoder_schema_policy, EncoderSchemaPolicy::Current) {
        anyhow::bail!(
            "encoder_schema_policy other than 'current' is not supported yet (the sink API \
             cannot select a schema); use the default 'current' policy"
        );
    }
    if !staged.is_empty() {
        anyhow::bail!(
            "staged-sink backfill is not supported yet; staged_sinks must be empty"
        );
    }
    if selected.is_empty() {
        anyhow::bail!("replay requires at least one selected sink");
    }
    for id in selected {
        if !sink_ids.iter().any(|s| s == id) {
            anyhow::bail!(
                "replay target sink '{id}' is not a sink of pipeline '{pipeline}'"
            );
        }
    }
    // The commit-quorum satisfiability check applies only to a real (pausing) replay: a
    // dry-run pauses no sink, so excluding the selected sinks from quorum does not apply.
    if !dry_run {
        let live_after =
            sink_ids.iter().filter(|id| !selected.contains(id)).count();
        if let Some(deltaforge_config::CommitPolicy::Quorum { quorum }) =
            commit_policy
        {
            if *quorum > live_after {
                anyhow::bail!(
                    "replay would leave commit quorum {quorum} unsatisfiable: only \
                     {live_after} sink(s) would remain live"
                );
            }
        }
    }
    Ok(())
}

// ============================================================================
// PipelineController
// ============================================================================

#[async_trait::async_trait]
impl PipelineController for PipelineManager {
    async fn list(&self) -> Vec<PipeInfo> {
        let infos = self.list_pipelines();
        let mut out = Vec::with_capacity(infos.len());
        for mut info in infos {
            info.incidents = self.incident_status(&info.name).await;
            info.recovery = self.recovery_status(&info.name).await;
            info.restore_error = self.restore_error(&info.name);
            info.hold = self.hold_of(&info.name);
            info.overlay = self.overlay_of(&info.name);
            out.push(info);
        }
        out
    }

    async fn get(&self, name: &str) -> Result<PipeInfo, PipelineAPIError> {
        let (mut info, uptime) = {
            let guard = self.pipelines.read();
            let runtime = guard
                .get(name)
                .ok_or_else(|| PipelineAPIError::NotFound(name.to_string()))?;
            (runtime.info(), runtime.started_at.elapsed().as_secs_f64())
        };

        // Enrich with operational status.
        let checkpoints = self.checkpoints(name).await.unwrap_or_default();
        let dlq_count = match self.get_dlq_writer(name) {
            Ok(dlq) => dlq.len().await.unwrap_or(0),
            Err(_) => 0,
        };

        info.ops = Some(rest_api::pipelines::PipelineOpsStatus {
            lag_seconds: None,
            dlq_entries: dlq_count,
            sink_errors: Default::default(),
            uptime_seconds: Some(uptime),
            checkpoints,
        });
        info.incidents = self.incident_status(name).await;
        info.recovery = self.recovery_status(name).await;
        info.restore_error = self.restore_error(name);
        info.hold = self.hold_of(name);
        info.overlay = self.overlay_of(name);

        Ok(info)
    }

    async fn incidents(&self, name: &str) -> Result<Value, PipelineAPIError> {
        let health = self.health_of(name)?;
        let records = health
            .store()
            .list()
            .await
            .map_err(PipelineAPIError::Failed)?;
        let mut views: Vec<Value> =
            records.iter().map(crate::incidents::record_view).collect();
        for k in health.known().iter().filter(|k| !k.durable) {
            if !records.iter().any(|r| r.incident_id == k.id) {
                views.push(crate::incidents::known_view(k));
            }
        }
        Ok(serde_json::json!({
            "pipeline": name,
            "primary": health.blocking_incident(),
            "incidents": views,
        }))
    }

    async fn incident(
        &self,
        name: &str,
        id: &str,
    ) -> Result<Value, PipelineAPIError> {
        let health = self.health_of(name)?;
        let id = deltaforge_core::IncidentId(id.to_string());
        if let Some(rec) = health
            .store()
            .get(&id)
            .await
            .map_err(PipelineAPIError::Failed)?
        {
            return Ok(crate::incidents::record_view(&rec));
        }
        health
            .known()
            .iter()
            .find(|k| k.id == id)
            .map(crate::incidents::known_view)
            .ok_or_else(|| {
                PipelineAPIError::NotFound(format!("incident {id} of {name}"))
            })
    }

    async fn acknowledge_incident(
        &self,
        name: &str,
        id: &str,
        req: rest_api::pipelines::AcknowledgeRequest,
        origin: Option<String>,
    ) -> Result<Value, PipelineAPIError> {
        use crate::incidents::LifecycleError;
        let health = self.health_of(name)?;
        let id = deltaforge_core::IncidentId(id.to_string());
        let outcome = health
            .store()
            .acknowledge(
                &id,
                &req.asserted_actor,
                origin.as_deref(),
                &req.reason,
            )
            .await
            .map_err(PipelineAPIError::Failed)?;
        match outcome {
            Ok(rec) => {
                tracing::info!(
                    target: "audit",
                    pipeline = %name,
                    incident = %id,
                    asserted_actor = %req.asserted_actor,
                    actor_verified = false,
                    origin = origin.as_deref().unwrap_or("unknown"),
                    "incident acknowledged (still open; not resolved)"
                );
                Ok(crate::incidents::record_view(&rec))
            }
            Err(LifecycleError::AlreadyResolved(_)) => {
                Err(PipelineAPIError::Conflict(format!(
                    "incident {id} of {name} is already resolved"
                )))
            }
            Err(LifecycleError::NotFound(_)) => {
                if health.known().iter().any(|k| k.id == id) {
                    Err(PipelineAPIError::Conflict(format!(
                        "incident {id} of {name} is not durable yet (its \
                         write is being retried); acknowledge it once it is"
                    )))
                } else {
                    Err(PipelineAPIError::NotFound(format!(
                        "incident {id} of {name}"
                    )))
                }
            }
        }
    }

    async fn create(
        &self,
        spec: PipelineSpec,
        opts: rest_api::pipelines::SaveOptions,
    ) -> Result<PipeInfo, PipelineAPIError> {
        self.create_saved(spec, opts).await
    }

    async fn patch(
        &self,
        name: &str,
        patch: Value,
        opts: rest_api::pipelines::SaveOptions,
    ) -> Result<PipeInfo, PipelineAPIError> {
        // Serialize the whole reconfigure (read -> merge -> stop -> start) against
        // other lifecycle operations.
        let _lifecycle = self.lifecycle.lock().await;
        self.refuse_while_recovering(name).await?;

        let old_spec = {
            let guard = self.pipelines.read();
            let runtime = guard
                .get(name)
                .ok_or_else(|| PipelineAPIError::NotFound(name.to_string()))?;
            if runtime.status == PipelineStatus::Deleting {
                return Err(PipelineAPIError::Conflict(format!(
                    "pipeline '{name}' is being deleted and cannot be patched; \
                     retry delete to finish removing it"
                )));
            }
            runtime.spec.clone()
        };

        self.refuse_held(name)?;
        let new_spec = merge_spec(old_spec.clone(), patch)?;

        // Adding or removing a sink means creating or deleting a per-sink
        // checkpoint key, which is not crash-safe (a crash mid-change can leave a
        // sink with no checkpoint or an orphaned one). That reconfiguration path is
        // disabled for the pilot: reject any PATCH that changes the sink set, while
        // still allowing patches that leave the sink set intact. Delete and
        // recreate the pipeline to change its sinks.
        let old_sink_ids: std::collections::HashSet<&str> =
            old_spec.spec.sinks.iter().map(|s| s.sink_id()).collect();
        let new_sink_ids: std::collections::HashSet<&str> =
            new_spec.spec.sinks.iter().map(|s| s.sink_id()).collect();
        if old_sink_ids != new_sink_ids {
            return Err(PipelineAPIError::BadRequest(
                "changing a pipeline's sink set via PATCH is disabled in this \
                 build (per-sink checkpoint changes are not crash-safe); delete \
                 and recreate the pipeline to change its sinks"
                    .to_string(),
            ));
        }

        // A new source id is a new source lifecycle, never a change.
        if new_spec.spec.source.source_id() != old_spec.spec.source.source_id()
        {
            return Err(PipelineAPIError::BadRequest(format!(
                "changing source.id ('{}' to '{}') starts a new source \
                 lifecycle and cannot be done by PATCH; create a new pipeline \
                 with the new source id",
                old_spec.spec.source.source_id(),
                new_spec.spec.source.source_id()
            )));
        }
        // Retained state: the merged spec must match the binding, before
        // anything is stopped.
        crate::state_binding::check_patch(&self.backend, &old_spec, &new_spec)
            .await
            .map_err(binding_api_error)?;

        // Refuse settings that cannot apply before stopping anything.
        new_spec
            .spec
            .metrics
            .per_table
            .validate()
            .map_err(PipelineAPIError::BadRequest)?;
        crate::pipeline_metrics::check(&new_spec)
            .map_err(PipelineAPIError::BadRequest)?;
        effective_batch(&new_spec)
            .map_err(|e| PipelineAPIError::BadRequest(format!("{e:#}")))?;
        #[cfg(test)]
        let _ = crate::pipeline_metrics::run_patch_hook(name);

        // Saved before anything stops: a crash after this point restarts the
        // pipeline with the new spec.
        self.save_patched(&new_spec, opts).await?;
        self.stop_pipeline_locked(name).await?;
        self.start_pipeline_locked(new_spec).await
    }

    async fn pause(&self, name: &str) -> Result<PipeInfo, PipelineAPIError> {
        self.auto_restart.cancel(name);
        let _lifecycle = self.lifecycle.lock().await;
        self.refuse_while_recovering(name).await?;
        self.require_registered(name)?;
        self.refuse_held(name)?;
        self.save_state(name, crate::pipeline_store::RunState::Paused)
            .await?;
        let mut guard = self.pipelines.write();
        let runtime = guard
            .get_mut(name)
            .ok_or_else(|| PipelineAPIError::NotFound(name.to_string()))?;
        runtime.pause();
        set_status_gauge(name, runtime.status_gauge());
        Ok(runtime.info())
    }

    async fn resume(&self, name: &str) -> Result<PipeInfo, PipelineAPIError> {
        self.auto_restart.cancel(name);
        // Serialize against other lifecycle operations: the Stopped branch below
        // re-spawns and replaces the runtime, which must not interleave with a
        // concurrent delete/start of the same pipeline.
        let _lifecycle = self.lifecycle.lock().await;
        self.refuse_while_recovering(name).await?;

        let (status, failed, dormant) = {
            let guard = self.pipelines.read();
            let rt = guard
                .get(name)
                .ok_or_else(|| PipelineAPIError::NotFound(name.to_string()))?;
            (rt.status, rt.is_failed(), rt.is_dormant())
        };
        self.refuse_held(name)?;
        if status != PipelineStatus::Deleting {
            self.save_state(name, crate::pipeline_store::RunState::Running)
                .await?;
        }
        // A paused pipeline restored without tasks starts now, with the
        // checks of a start (recovery hold, binding, source claim); a
        // failed start keeps it registered with the error.
        if status == PipelineStatus::Paused && dormant {
            let spec = self
                .pipelines
                .read()
                .get(name)
                .expect("runtime was not removed")
                .spec
                .clone();
            return self
                .restart_in(
                    name,
                    spec,
                    crate::pipeline_store::RunState::Running,
                )
                .await;
        }

        // A failed pipeline is restarted like a stopped one: its tasks are
        // awaited to termination, then a fresh runtime is spawned. Its
        // incidents are flushed first; any still not durable are carried
        // into the new runtime (visible as durability-pending, retried). A
        // resume never acknowledges or resolves an incident.
        let mut carried = Vec::new();
        if failed {
            let health = Arc::clone(
                &self
                    .pipelines
                    .read()
                    .get(name)
                    .ok_or_else(|| {
                        PipelineAPIError::NotFound(name.to_string())
                    })?
                    .health,
            );
            carried = health.hand_over().await;
            if !carried.is_empty() {
                tracing::warn!(
                    pipeline = %name,
                    pending = carried.len(),
                    "resuming with incidents not yet durable; they stay \
                     visible as durability-pending"
                );
            }
        }
        let status = if failed {
            PipelineStatus::Stopped
        } else {
            status
        };

        match status {
            PipelineStatus::Paused => {
                let mut guard = self.pipelines.write();
                let runtime = guard.get_mut(name).ok_or_else(|| {
                    PipelineAPIError::NotFound(name.to_string())
                })?;
                runtime.resume();
                set_status_gauge(name, runtime.status_gauge());
                Ok(runtime.info())
            }
            PipelineStatus::Stopped => {
                // Await the stopped pipeline's tasks to full termination BEFORE
                // spawning the replacement, so the old source cannot still be
                // running (writing checkpoints / holding the slot) when the new
                // one opens. Interactive stop only cancels; cancellation is not
                // proof of termination.
                self.terminate_pipeline_tasks(name).await;

                let spec = self
                    .pipelines
                    .read()
                    .get(name)
                    .expect("runtime was not removed")
                    .spec
                    .clone();
                let new_runtime = self
                    .spawn_pipeline_carrying(spec, carried, false)
                    .await
                    .map_err(PipelineAPIError::Failed)?;
                self.restore_errors.write().remove(name);
                Ok(self.register(name.to_string(), new_runtime))
            }
            PipelineStatus::Running => Ok(self
                .pipelines
                .read()
                .get(name)
                .expect("runtime was not removed")
                .info()),
            PipelineStatus::Deleting => {
                Err(PipelineAPIError::Conflict(format!(
                    "pipeline '{name}' is being deleted and cannot be resumed; \
                 retry delete to finish removing it"
                )))
            }
        }
    }

    async fn stop(&self, name: &str) -> Result<PipeInfo, PipelineAPIError> {
        self.auto_restart.cancel(name);
        // Serialize against other lifecycle operations.
        let _lifecycle = self.lifecycle.lock().await;
        let status = self
            .pipelines
            .read()
            .get(name)
            .map(|r| r.status)
            .ok_or_else(|| PipelineAPIError::NotFound(name.to_string()))?;
        if !matches!(status, PipelineStatus::Stopped | PipelineStatus::Deleting)
        {
            self.save_state(name, crate::pipeline_store::RunState::Stopped)
                .await?;
        }

        // Interactive stop stays asynchronous: cancel the tasks and return
        // promptly without awaiting their shutdown (a source may be slow to notice
        // cancellation in a TCP read). Crucially it KEEPS the coordinator/source
        // join handles in the runtime rather than detaching them into a background
        // task, so a subsequent destructive delete can await confirmed termination
        // instead of racing an untracked join. A restart replaces the runtime and
        // drops the (already cancelled) handles.
        let info = {
            let mut guard = self.pipelines.write();
            let runtime = guard
                .get_mut(name)
                .ok_or_else(|| PipelineAPIError::NotFound(name.to_string()))?;

            if runtime.status == PipelineStatus::Stopped {
                return Ok(runtime.info());
            }

            runtime.status = PipelineStatus::Stopped;
            runtime.cancel.cancel();
            for src in &runtime.sources {
                src.cancel.cancel();
            }
            // Stop the replay-retention background task with the coordinator; there
            // is nothing to retain while the pipeline is not capturing.
            if let Some(task) = runtime.retention_task.take() {
                task.abort();
            }
            // Stop any in-flight replay controller (resumed by the barrier on restart).
            if let Some((c, task)) = runtime.replay_controller.take() {
                c.cancel();
                task.abort();
            }
            runtime.info()
        };

        self.refresh_status_gauge(name);
        Ok(info)
    }

    async fn reset(&self, name: &str) -> Result<PipeInfo, PipelineAPIError> {
        self.reset_overlay(name).await
    }

    async fn rebase(&self, name: &str) -> Result<PipeInfo, PipelineAPIError> {
        self.rebase_overlay(name).await
    }

    async fn delete(&self, name: &str) -> Result<(), PipelineAPIError> {
        self.auto_restart.cancel(name);
        // Serialize the whole destructive teardown against other lifecycle ops so
        // a replacement pipeline cannot start (and claim the freed source id) while
        // this one is still stopping or being cleaned up.
        let _lifecycle = self.lifecycle.lock().await;
        self.refuse_while_recovering(name).await?;

        // The source id is needed for checkpoint cleanup and claim release. Read it
        // from the still-registered runtime; the runtime is only removed at the very
        // end, so a delete that fails partway is retryable with full state.
        let source_id = match self
            .pipelines
            .read()
            .get(name)
            .map(|r| r.spec.spec.source.source_id().to_string())
        {
            Some(id) => id,
            None => return Err(PipelineAPIError::NotFound(name.to_string())),
        };
        self.refuse_config_delete(name)?;

        // The saved definition goes first: a delete that stops part-way
        // never brings the pipeline back at the next start.
        self.forget_saved(name).await?;

        // Fail-closed incarnation invalidation FIRST. If clearing the replay
        // incarnation slot fails, abort the delete: the pipeline stays registered
        // and deletable on retry, and we never report a successful deletion that
        // leaves the old incarnation behind for a recreated pipeline to inherit.
        // slot_delete is idempotent, so a non-replay pipeline is a no-op and a
        // retry after a partial delete still works.
        let inc_key = format!("{name}:incarnation");
        self.backend
            .slot_delete(crate::replay_journal::REPLAY_NS, &inc_key)
            .await
            .map_err(|e| {
                PipelineAPIError::Failed(e.context(
                    "failed to clear replay incarnation slot; delete aborted so the \
                     pipeline is not recreated with a stale incarnation",
                ))
            })?;

        // Synchronous teardown: cancel and AWAIT the coordinator + source tasks to
        // full termination before touching checkpoints, so the old source has
        // stopped writing. Runtime stays registered (retryable); it is removed only
        // after cleanup and claim release both succeed.
        self.terminate_pipeline_tasks(name).await;

        // A recreated pipeline starts with no promoted document schemas: no
        // promotion is stored after this (those in flight end first).
        let sensor = self
            .pipelines
            .read()
            .get(name)
            .and_then(|rt| rt.sensor_state.clone());
        if let Some(sensor) = sensor {
            sensor.close_promotions().await;
        }
        crate::promoted_store::PromotedStore::new(self.backend.clone(), name)
            .delete_all()
            .await
            .map_err(|e| {
                PipelineAPIError::Failed(
                    e.context("failed to remove the promoted document schemas"),
                )
            })?;
        crate::sensing_changes::ChangeLog::new(self.backend.clone(), name, 1)
            .delete_all()
            .await
            .map_err(|e| {
                PipelineAPIError::Failed(
                    e.context("failed to remove the schema change records"),
                )
            })?;

        // Mark the runtime non-runnable now that destructive cleanup is about to
        // begin (the replay incarnation is already cleared). If cleanup below
        // fails, the runtime stays in Deleting so resume/patch/start are rejected -
        // a half-deleted pipeline (some checkpoints gone, incarnation removed) can
        // never be restarted; only a delete retry may finish the teardown.
        if let Some(rt) = self.pipelines.write().get_mut(name) {
            rt.status = PipelineStatus::Deleting;
        }

        // Fail-closed checkpoint cleanup. If we cannot enumerate or delete every
        // per-sink checkpoint, abort the delete WITHOUT releasing the source-id
        // claim: a recreated pipeline reusing this source id would otherwise
        // inherit or collide with the leftovers - the exact corruption the claim
        // exists to prevent. The claim stays held (source id locked) and delete is
        // retryable.
        let prefix = format!("{}::sink::", source_id);
        let mut keys =
            self.ckpt_store.list_with_prefix(&prefix).await.map_err(|e| {
                PipelineAPIError::Failed(anyhow::anyhow!(
                    "failed to list checkpoints for cleanup ({e}); delete aborted \
                     and source id '{source_id}' stays locked so no pipeline reuses \
                     it while stale checkpoints remain"
                ))
            })?;
        // The exactly-once progress markers go with the positions.
        keys.extend(
            self.ckpt_store
                .list_with_prefix(&format!("{source_id}::progress::"))
                .await
                .map_err(|e| {
                    PipelineAPIError::Failed(anyhow::anyhow!(
                        "failed to list checkpoints for cleanup ({e}); delete \
                         aborted and source id '{source_id}' stays locked"
                    ))
                })?,
        );
        for key in keys {
            self.ckpt_store.delete(&key).await.map_err(|e| {
                PipelineAPIError::Failed(anyhow::anyhow!(
                    "failed to delete checkpoint '{key}' ({e}); delete aborted and \
                     source id '{source_id}' stays locked"
                ))
            })?;
        }
        tracing::info!(
            pipeline = %name,
            "cleaned up per-sink checkpoints on delete"
        );
        // The sinks' destination ownership records go with their
        // checkpoints, in this one operation (never on their own).
        crate::destination_ownership::StorageOwnershipStore::new(
            self.backend.clone(),
        )
        .remove_pipeline(name)
        .await
        .map_err(|e| {
            PipelineAPIError::Failed(anyhow::anyhow!(
                "failed to remove destination ownership records ({e}); delete \
                 aborted and source id '{source_id}' stays locked"
            ))
        })?;

        // Release the source-id claim only after confirmed shutdown AND successful
        // checkpoint cleanup. A release failure keeps the id locked (safe) and the
        // delete is retryable.
        self.backend
            .slot_delete(ACTIVE_SOURCES_NS, &source_id)
            .await
            .map_err(|e| {
                PipelineAPIError::Failed(anyhow::anyhow!(
                    "failed to release active-source claim for '{source_id}' ({e}); \
                     delete aborted, claim retained"
                ))
            })?;

        // Everything durable is cleaned; now drop the in-memory runtime.
        let removed = self.pipelines.write().remove(name);
        self.restore_errors.write().remove(name);
        crate::pipeline_metrics::forget(name);

        // The binding goes only when nothing it protects remains (state
        // Delete leaves behind keeps it authoritative). Kept when that
        // cannot be told: a stale binding is replaced at the next first
        // start.
        if let Some(rt) = removed {
            match crate::state_binding::release_if_unprotected(
                &self.backend,
                self.external.as_ref(),
                &rt.spec,
            )
            .await
            {
                Ok(true) => {
                    tracing::info!(pipeline = %name, "state binding removed")
                }
                Ok(false) => tracing::info!(
                    pipeline = %name, source_id = %source_id,
                    "state binding kept: retained state remains"
                ),
                Err(e) => tracing::warn!(
                    pipeline = %name, source_id = %source_id, error = %e,
                    "state binding kept: retained state could not be checked"
                ),
            }
        }
        Ok(())
    }

    // ── DLQ controller methods ───────────────────────────────────────────

    async fn dlq_peek(
        &self,
        name: &str,
        limit: usize,
    ) -> Result<Vec<serde_json::Value>, PipelineAPIError> {
        let dlq = self.get_dlq_writer(name)?;
        let entries =
            dlq.peek(limit).await.map_err(PipelineAPIError::Failed)?;
        entries
            .into_iter()
            .map(|e| {
                serde_json::to_value(e)
                    .map_err(|e| PipelineAPIError::Failed(e.into()))
            })
            .collect()
    }

    async fn dlq_count(&self, name: &str) -> Result<u64, PipelineAPIError> {
        let dlq = self.get_dlq_writer(name)?;
        dlq.len().await.map_err(PipelineAPIError::Failed)
    }

    async fn dlq_ack(
        &self,
        name: &str,
        up_to_seq: u64,
    ) -> Result<usize, PipelineAPIError> {
        let dlq = self.get_dlq_writer(name)?;
        dlq.ack(up_to_seq).await.map_err(PipelineAPIError::Failed)
    }

    async fn dlq_purge(&self, name: &str) -> Result<usize, PipelineAPIError> {
        let dlq = self.get_dlq_writer(name)?;
        dlq.purge().await.map_err(PipelineAPIError::Failed)
    }

    async fn snapshot_job_create(
        &self,
        name: &str,
        source: &str,
        req: rest_api::pipelines::SnapshotJobRequest,
    ) -> Result<serde_json::Value, PipelineAPIError> {
        let (jobs, patterns) = self.job_store(name, source)?;
        let allow = common::AllowList::new(&patterns);
        for t in &req.tables {
            match t.split_once('.') {
                Some((s, n)) if !s.is_empty() && !n.is_empty() => {
                    if !allow.matches(s, n) {
                        return Err(PipelineAPIError::BadRequest(format!(
                            "table {t} is not captured by source {source}"
                        )));
                    }
                }
                _ => {
                    return Err(PipelineAPIError::BadRequest(format!(
                        "{t:?} is not schema.table (database.table)"
                    )));
                }
            }
        }
        // A resync names sinks of this pipeline that resync their tables.
        if !req.resync.is_empty() {
            let spec = self
                .pipelines
                .read()
                .get(name)
                .map(|r| r.spec.clone())
                .ok_or_else(|| PipelineAPIError::NotFound(name.to_string()))?;
            for id in &req.resync {
                match spec.spec.sinks.iter().find(|s| s.sink_id() == id) {
                    Some(
                        deltaforge_config::SinkCfg::Postgres(_)
                        | deltaforge_config::SinkCfg::Mysql(_),
                    ) => {}
                    Some(_) => {
                        return Err(PipelineAPIError::BadRequest(format!(
                            "sink {id} cannot resync its tables (only a \
                             database sink can)"
                        )));
                    }
                    None => {
                        return Err(PipelineAPIError::BadRequest(format!(
                            "pipeline {name} has no sink {id}"
                        )));
                    }
                }
            }
        }
        let request_id = req
            .request_id
            .unwrap_or_else(sources::snapshot_jobs::new_request_id);
        let (job, _) = jobs
            .create_with(
                &request_id,
                sources::snapshot_jobs::JobOrigin::Rest,
                req.tables,
                req.resync,
            )
            .await
            .map_err(job_error)?;
        Ok(serde_json::to_value(job).expect("a job record serializes"))
    }

    async fn snapshot_jobs(
        &self,
        name: &str,
        source: &str,
    ) -> Result<serde_json::Value, PipelineAPIError> {
        let (jobs, _) = self.job_store(name, source)?;
        let list = jobs
            .list(None, sources::snapshot_jobs::FINISHED_KEPT + 64)
            .await
            .map_err(job_error)?;
        Ok(serde_json::to_value(list).expect("job records serialize"))
    }

    async fn snapshot_job(
        &self,
        name: &str,
        source: &str,
        id: u64,
    ) -> Result<serde_json::Value, PipelineAPIError> {
        let (jobs, _) = self.job_store(name, source)?;
        match jobs.get(id).await.map_err(job_error)? {
            Some((_, job)) => {
                Ok(serde_json::to_value(job).expect("a job record serializes"))
            }
            None => Err(PipelineAPIError::NotFound(format!(
                "snapshot job {id} of source {source}"
            ))),
        }
    }

    async fn snapshot_job_cancel(
        &self,
        name: &str,
        source: &str,
        id: u64,
    ) -> Result<serde_json::Value, PipelineAPIError> {
        let (jobs, _) = self.job_store(name, source)?;
        let job = jobs.cancel(id).await.map_err(job_error)?;
        Ok(serde_json::to_value(job).expect("a job record serializes"))
    }

    async fn checkpoints(
        &self,
        name: &str,
    ) -> Result<Vec<rest_api::pipelines::CheckpointInfo>, PipelineAPIError>
    {
        let (source_id, prefix) = {
            let guard = self.pipelines.read();
            let runtime = guard
                .get(name)
                .ok_or_else(|| PipelineAPIError::NotFound(name.to_string()))?;
            let sid = runtime.spec.spec.source.source_id().to_string();
            let pfx = format!("{}::sink::", sid);
            (sid, pfx)
        }; // guard dropped here
        let _ = source_id; // used for future expansion

        let keys = self
            .ckpt_store
            .list_with_prefix(&prefix)
            .await
            .map_err(|e| PipelineAPIError::Failed(e.into()))?;

        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs_f64())
            .unwrap_or(0.0);

        let mut result = Vec::with_capacity(keys.len());
        for key in &keys {
            let sink_id = key.strip_prefix(&prefix).unwrap_or(key).to_string();

            let position = match self.ckpt_store.get_raw(key).await {
                Ok(Some(bytes)) => serde_json::from_slice(&bytes)
                    .unwrap_or(serde_json::Value::Null),
                _ => serde_json::Value::Null,
            };

            // Checkpoint age: time since last write. We use the checkpoint
            // timestamp if available, otherwise report 0.
            let age = position
                .get("ts_ms")
                .and_then(|v| v.as_f64())
                .map(|ts| now - ts / 1000.0)
                .unwrap_or(0.0);

            result.push(rest_api::pipelines::CheckpointInfo {
                sink_id,
                position,
                age_seconds: age,
            });
        }

        Ok(result)
    }

    async fn replay_start(
        &self,
        name: &str,
        req: ReplayStartRequest,
    ) -> Result<ReplayStartResponse, PipelineAPIError> {
        let policy =
            parse_encoder_policy(req.encoder_schema_policy.as_deref())?;
        // Structured audit event for the replay REQUEST (not a confirmed outcome). It is
        // only as durable as the configured log collector; there is no request-level
        // identity in the API yet.
        tracing::info!(
            target: "audit",
            pipeline = %name,
            from_seq = req.from_seq,
            through_seq = ?req.through_seq,
            selected_sinks = ?req.selected_sinks,
            dry_run = req.dry_run,
            "replay start requested"
        );
        let job_id = self
            .start_replay(
                name,
                req.selected_sinks,
                req.staged_sinks,
                req.from_seq,
                req.through_seq,
                policy,
                req.dry_run,
                req.allow_duplicates,
            )
            .await?;
        // Audit the confirmed outcome with the job id.
        tracing::info!(target: "audit", pipeline = %name, job_id = %job_id, "replay started");
        Ok(ReplayStartResponse { job_id })
    }

    async fn replay_status(
        &self,
        name: &str,
    ) -> Result<Option<ReplayJobStatus>, PipelineAPIError> {
        let ctx = self.replay_ctx_of(name)?;
        let stored =
            ctx.store().get().await.map_err(PipelineAPIError::Failed)?;
        Ok(stored.map(|s| replay_job_status(&s.job)))
    }

    async fn replay_cancel(&self, name: &str) -> Result<(), PipelineAPIError> {
        self.cancel_replay(name).await?;
        // Audit the confirmed outcome (structured event; durability depends on the log
        // collector).
        tracing::info!(target: "audit", pipeline = %name, "replay cancelled");
        Ok(())
    }
}

/// Parse the REST `encoder_schema_policy` string into the domain enum. `None`/"current" is
/// the default; "at_capture_seq" and "pinned:<seq>" are parsed but rejected later by
/// [`authorize_replay_start`] until the sink API can honor them. A malformed value is a
/// client error (400).
fn parse_encoder_policy(
    s: Option<&str>,
) -> Result<EncoderSchemaPolicy, PipelineAPIError> {
    match s {
        None | Some("current") => Ok(EncoderSchemaPolicy::Current),
        Some("at_capture_seq") => Ok(EncoderSchemaPolicy::AtCaptureSeq),
        Some(other) if other.starts_with("pinned:") => {
            let seq = other["pinned:".len()..].parse::<u64>().map_err(|_| {
                PipelineAPIError::BadRequest(format!(
                    "invalid encoder_schema_policy '{other}' (expected 'pinned:<seq>')"
                ))
            })?;
            Ok(EncoderSchemaPolicy::Pinned { seq })
        }
        Some(other) => Err(PipelineAPIError::BadRequest(format!(
            "unknown encoder_schema_policy '{other}'"
        ))),
    }
}

fn replay_job_status(job: &ReplayJob) -> ReplayJobStatus {
    ReplayJobStatus {
        job_id: job.job_id.clone(),
        phase: job.phase.name().to_string(),
        cursor: job.cursor,
        from_seq: job.from_seq,
        through_seq: job.through_seq,
        selected_sinks: job.selected_sinks.clone(),
        staged_sinks: job.staged_sinks.clone(),
        dry_run: job.dry_run,
        allow_duplicates: job.allow_duplicates,
        created_at_ms: job.created_at_ms,
        updated_at_ms: job.updated_at_ms,
        error: job.error.clone(),
    }
}

// ============================================================================
// Helpers
// ============================================================================

fn merge_spec(
    base: PipelineSpec,
    patch: Value,
) -> Result<PipelineSpec, PipelineAPIError> {
    let mut merged = serde_json::to_value(&base)
        .map_err(|e| PipelineAPIError::Failed(e.into()))?;
    merge_values(&mut merged, patch);
    serde_json::from_value(merged)
        .map_err(|e| PipelineAPIError::Failed(e.into()))
}

pub(crate) fn merge_values(base: &mut Value, patch: Value) {
    match (base, patch) {
        (Value::Object(b), Value::Object(p)) => {
            for (k, v) in p {
                match b.get_mut(&k) {
                    Some(bv) => merge_values(bv, v),
                    None => {
                        b.insert(k, v);
                    }
                }
            }
        }
        // Deep-merge arrays element-wise by index. Patch elements that are
        // objects are merged into the corresponding base element; non-object
        // patch elements replace the base element. If the patch array is
        // longer than the base, extra elements are appended.
        (Value::Array(b), Value::Array(p)) => {
            for (i, pv) in p.into_iter().enumerate() {
                if i < b.len() {
                    merge_values(&mut b[i], pv);
                } else {
                    b.push(pv);
                }
            }
        }
        (b, p) => *b = p,
    }
}

/// A minimal pipeline spec for tests outside this module.
#[cfg(test)]
pub(crate) fn tests_support_spec(name: &str) -> PipelineSpec {
    tests::sample_spec(name)
}

fn job_error(e: sources::snapshot_jobs::JobError) -> PipelineAPIError {
    use sources::snapshot_jobs::JobError as E;
    match e {
        E::Invalid(m) => PipelineAPIError::BadRequest(m),
        E::NotFound(id) => {
            PipelineAPIError::NotFound(format!("snapshot job {id}"))
        }
        e @ (E::State { .. } | E::Conflict) => {
            PipelineAPIError::Conflict(e.to_string())
        }
        e => PipelineAPIError::Failed(anyhow::anyhow!(e)),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use deltaforge_config::{
        BatchConfig, CommitPolicy, Metadata, MysqlSrcCfg, RedisSinkCfg,
        SinkCfg, SnapshotCfg, SourceCfg, Spec,
    };

    /// Orders single-byte positions.
    fn by_byte(a: &[u8], b: &[u8]) -> CheckpointOrder {
        match a[0].cmp(&b[0]) {
            std::cmp::Ordering::Less => CheckpointOrder::Before,
            std::cmp::Ordering::Equal => CheckpointOrder::Equal,
            std::cmp::Ordering::Greater => CheckpointOrder::After,
        }
    }

    fn progress(at: u8) -> Option<sinks::kafka_progress::ProgressRecord> {
        Some(sinks::kafka_progress::ProgressRecord {
            pipeline: "p".into(),
            sink: "k".into(),
            checkpoint: vec![at],
            watermark: vec![at],
            transactional_id: "deltaforge-p-k".into(),
        })
    }

    /// The progress record is authoritative: a store behind it (or empty)
    /// is raised to it, a store at or ahead of it stays (ruling 308 a), and
    /// the sink is marked as having committed progress.
    #[tokio::test]
    async fn the_store_follows_the_progress_record_when_behind() {
        let store = checkpoints::MemCheckpointStore::new().unwrap();
        let key = "s::sink::k";
        for (stored, record, want) in [
            (None, 5u8, 5u8),
            (Some(3u8), 5, 5),
            (Some(5), 5, 5),
            (Some(7), 5, 7),
        ] {
            match stored {
                Some(v) => store.put_raw(key, &[v]).await.unwrap(),
                None => {
                    let _ = store.delete(key).await;
                }
            }
            reconcile_exactly_once(
                &store,
                &by_byte,
                "s",
                &[("k".into(), progress(record))],
            )
            .await
            .unwrap();
            assert_eq!(store.get_raw(key).await.unwrap(), Some(vec![want]));
            assert!(
                store
                    .get_raw(&progress_marker_key("s", "k"))
                    .await
                    .unwrap()
                    .is_some()
            );
        }
    }

    /// A sink that committed progress before and now finds no progress
    /// record lost its progress topic: refused. A new sink starts.
    #[tokio::test]
    async fn a_lost_progress_record_is_refused() {
        let store = checkpoints::MemCheckpointStore::new().unwrap();
        let none = [("k".to_string(), None)];
        reconcile_exactly_once(&store, &by_byte, "s", &none)
            .await
            .unwrap();
        store
            .put_raw(&progress_marker_key("s", "k"), b"1")
            .await
            .unwrap();
        let err = reconcile_exactly_once(&store, &by_byte, "s", &none)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("progress record is now missing"),
            "{err}"
        );
    }

    /// The marker lives outside the per-sink positions, so the resume fold
    /// (`{source}::sink::`) never reads it as a position.
    #[test]
    fn the_progress_marker_is_not_a_sink_position() {
        assert!(!progress_marker_key("s", "k").starts_with("s::sink::"));
    }

    #[test]
    fn a_replay_into_an_exactly_once_sink_needs_allow_duplicates() {
        let eos = vec!["k".to_string()];
        let sel = |ids: &[&str]| {
            ids.iter().map(|s| s.to_string()).collect::<Vec<_>>()
        };
        assert!(check_exactly_once_replay(&eos, &sel(&["r"]), false).is_ok());
        let e = check_exactly_once_replay(&eos, &sel(&["r", "k"]), false)
            .unwrap_err()
            .to_string();
        assert!(e.contains("allow_duplicates"), "{e}");
        assert!(check_exactly_once_replay(&eos, &sel(&["k"]), true).is_ok());
    }

    #[test]
    fn exactly_once_kafka_needs_transaction_aligned_batching() {
        let mut spec: PipelineSpec = serde_yaml::from_str(
            r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata: {name: p, tenant: t}
spec:
  source:
    type: mysql
    config: {id: m, dsn: "mysql://u:p@h/", tables: ["d.t"]}
  processors: []
  sinks:
    - type: kafka
      config: {id: k, brokers: "b:9092", topic: t, exactly_once: true}
"#,
        )
        .unwrap();
        assert!(check_exactly_once_batching(&spec).is_ok());
        spec.spec.batch = Some(BatchConfig {
            respect_source_tx: Some(false),
            ..Default::default()
        });
        let e = check_exactly_once_batching(&spec).unwrap_err().to_string();
        assert!(e.contains("respect_source_tx"), "{e}");
    }

    #[test]
    fn a_transaction_processor_needs_whole_transactions_and_json_sinks() {
        let spec = |sinks: &str, batch: &str| -> PipelineSpec {
            serde_yaml::from_str(&format!(
                r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata: {{name: p, tenant: t}}
spec:
  source:
    type: mysql
    config: {{id: m, dsn: "mysql://u:p@h/", tables: ["d.t"]}}
  processors:
    - type: transaction
      id: tx
      tables: ["d.t"]
  sinks:
{sinks}
{batch}
"#
            ))
            .unwrap()
        };
        let json = "    - type: kafka\n      config: {id: k, brokers: \"b:9092\", topic: t}";
        assert!(check_transaction_processors(&spec(json, "")).is_ok());
        let e = check_transaction_processors(&spec(
            json,
            "  batch: {respect_source_tx: false}",
        ))
        .unwrap_err()
        .to_string();
        assert!(e.contains("respect_source_tx"), "{e}");
        let avro = "    - type: kafka\n      config: {id: k, brokers: \"b:9092\", topic: t, encoding: {type: avro, schema_registry_url: \"http://sr:8081\"}}";
        let e = check_transaction_processors(&spec(avro, ""))
            .unwrap_err()
            .to_string();
        assert!(e.contains("sink k") && e.contains("typed"), "{e}");
    }

    #[test]
    fn an_unset_oversized_policy_is_split_unless_whole_transactions_are_needed()
    {
        use deltaforge_config::OversizedTxPolicy::{Fail, Split};
        let spec = |sink: &str, extra: &str| -> PipelineSpec {
            serde_yaml::from_str(&format!(
                r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata: {{name: p, tenant: t}}
spec:
  source:
    type: mysql
    config: {{id: m, dsn: "mysql://u:p@h/", tables: ["d.t"]}}
  processors: []
  sinks:
    - type: kafka
      config: {{id: k, brokers: "b:9092", topic: t{sink}}}
{extra}
"#
            ))
            .unwrap()
        };
        let policy =
            |s: &PipelineSpec| effective_batch(s).unwrap().oversized_tx;
        let plain = spec("", "");
        assert_eq!(policy(&plain), Some(Split));
        // The spec itself is unchanged (the API shows it, the store binds it).
        assert!(plain.spec.batch.is_none());
        let fail = spec("", "  batch: {oversized_tx: fail}");
        assert_eq!(policy(&fail), Some(Fail));

        // A required exactly-once Kafka sink writes a split transaction as
        // one Kafka transaction: split is its default, and accepted.
        let eos = spec(", exactly_once: true", "");
        assert_eq!(policy(&eos), Some(Split));
        let eos_split =
            spec(", exactly_once: true", "  batch: {oversized_tx: split}");
        assert_eq!(policy(&eos_split), Some(Split));

        // An optional one could skip a failed split for good: whole
        // transactions only.
        let optional = spec(", exactly_once: true, required: false", "");
        assert_eq!(policy(&optional), Some(Fail));
        let e = effective_batch(&spec(
            ", exactly_once: true, required: false",
            "  batch: {oversized_tx: split}",
        ))
        .unwrap_err()
        .to_string();
        assert!(
            e.contains("optional exactly-once Kafka") && e.contains("fail"),
            "{e}"
        );

        let replay = "  journal: {enabled: true, replay: {enabled: true}}";
        assert_eq!(policy(&spec("", replay)), Some(Fail));
        let e = effective_batch(&spec(
            "",
            &format!("{replay}\n  batch: {{oversized_tx: split}}"),
        ))
        .unwrap_err()
        .to_string();
        assert!(e.contains("replay capture"), "{e}");

        // The source queue bounds are checked with the other batch settings.
        let e = effective_batch(&spec("", "  batch: {source_queue_bytes: 0}"))
            .unwrap_err()
            .to_string();
        assert!(e.contains("batch.source_queue_bytes"), "{e}");
        let ok = effective_batch(&spec(
            "",
            "  batch: {source_queue_events: 100, max_bytes: 1048576}",
        ))
        .unwrap();
        assert_eq!(ok.source_queue_bounds(), Ok((100, 2 * 1048576)));
    }

    /// An exactly-once Kafka sink that a quorum commit policy can pass
    /// without is optional: whole transactions only.
    #[test]
    fn a_quorum_without_the_exactly_once_sink_needs_whole_transactions() {
        use deltaforge_config::OversizedTxPolicy::Fail;
        let spec: PipelineSpec = serde_yaml::from_str(
            r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata: {name: p, tenant: t}
spec:
  source:
    type: mysql
    config: {id: m, dsn: "mysql://u:p@h/", tables: ["d.t"]}
  processors: []
  commit_policy: {mode: quorum, quorum: 1}
  sinks:
    - type: kafka
      config: {id: k, brokers: "b:9092", topic: t, exactly_once: true}
    - type: kafka
      config: {id: k2, brokers: "b:9092", topic: t2}
"#,
        )
        .unwrap();
        assert_eq!(effective_batch(&spec).unwrap().oversized_tx, Some(Fail));
    }

    /// Each registry-encoded sink gets its own type options, in either
    /// order (never the first registry sink's for all); a JSON sink none.
    #[test]
    fn each_sink_gets_its_own_encoding_options() {
        let spec = |first: &str, second: &str| -> PipelineSpec {
            serde_yaml::from_str(&format!(
                r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata: {{name: p, tenant: t}}
spec:
  source:
    type: mysql
    config: {{id: m, dsn: "mysql://u:p@h/", tables: ["d.t"]}}
  processors: []
  sinks:
{first}
{second}
    - type: kafka
      config: {{id: j, brokers: "b:9092", topic: j}}
"#
            ))
            .unwrap()
        };
        let long = r#"    - type: kafka
      config: {id: a, brokers: "b:9092", topic: a, encoding: {type: avro, schema_registry_url: "http://r", unsigned_bigint_mode: long}}"#;
        let plain = r#"    - type: kafka
      config: {id: b, brokers: "b:9092", topic: b, encoding: {type: protobuf, schema_registry_url: "http://r"}}"#;
        for s in [spec(long, plain), spec(plain, long)] {
            let by: HashMap<String, TypeOptions> =
                sink_type_options(&s).into_iter().collect();
            assert_eq!(by.len(), 2, "{by:?}");
            assert_eq!(by["a"].0.as_deref(), Some("long"));
            assert_eq!(by["b"].0, None);
        }
    }

    struct RowsSink(bool);

    #[async_trait::async_trait]
    impl deltaforge_core::Sink for RowsSink {
        fn id(&self) -> &str {
            "rows"
        }
        async fn send(
            &self,
            _: &deltaforge_core::Event,
        ) -> deltaforge_core::SinkResult<()> {
            Ok(())
        }
        fn requires_complete_rows(&self) -> bool {
            self.0
        }
    }

    #[test]
    fn one_sink_needing_complete_rows_requires_them() {
        let sinks = |needs: &[bool]| -> Vec<deltaforge_core::ArcDynSink> {
            needs.iter().map(|n| Arc::new(RowsSink(*n)) as _).collect()
        };
        assert!(!complete_rows_required(&sinks(&[])));
        assert!(!complete_rows_required(&sinks(&[false, false])));
        assert!(complete_rows_required(&sinks(&[false, true])));
        assert!(complete_rows_required(&sinks(&[true])));
    }

    #[test]
    fn coordinator_exit_failed_classifies_every_exit() {
        // Internal failure that self-cancelled the shared token (required-sink
        // failure): still a failure despite cancellation.
        assert!(coordinator_exit_failed(
            &Err(anyhow::anyhow!("required sink failed")),
            true,
        ));
        // Internal error before any cancellation (e.g. startup validation).
        assert!(coordinator_exit_failed(
            &Err(anyhow::anyhow!("boom")),
            false,
        ));
        // Coordinator exited cleanly on its own (source closed the channel) with no
        // operator stop: a failure.
        assert!(coordinator_exit_failed(&Ok(()), false));
        // Clean stop after an operator cancellation: NOT a failure.
        assert!(!coordinator_exit_failed(&Ok(()), true));
    }

    #[test]
    fn authorize_replay_start_validates_targets_and_policy() {
        let sinks = vec!["kafka".to_string(), "s3".to_string()];
        let current = EncoderSchemaPolicy::Current;
        let auth = |cp: &Option<CommitPolicy>,
                    sel: &[String],
                    staged: &[String],
                    pol: &EncoderSchemaPolicy| {
            authorize_replay_start("p", &sinks, cp, sel, staged, pol, false)
        };

        // Happy path.
        assert!(auth(&None, &["kafka".into()], &[], &current).is_ok());

        // Staged sinks are rejected for this release.
        let err = auth(&None, &["kafka".into()], &["new".into()], &current)
            .unwrap_err();
        assert!(err.to_string().contains("staged"));

        // Unknown selected sink.
        let err = auth(&None, &["ghost".into()], &[], &current).unwrap_err();
        assert!(err.to_string().contains("not a sink"));

        // Empty selection.
        assert!(auth(&None, &[], &[], &current).is_err());

        // Non-current encoder policy is rejected up front.
        for pol in [
            EncoderSchemaPolicy::AtCaptureSeq,
            EncoderSchemaPolicy::Pinned { seq: 7 },
        ] {
            let err = auth(&None, &["kafka".into()], &[], &pol).unwrap_err();
            assert!(err.to_string().contains("encoder_schema_policy"));
        }

        // Quorum must remain satisfiable after excluding the selected sinks.
        let quorum2 = Some(CommitPolicy::Quorum { quorum: 2 });
        let err = auth(&quorum2, &["kafka".into()], &[], &current).unwrap_err();
        assert!(err.to_string().contains("quorum"));
        // Quorum 1 with one sink excluded leaves 1 live -> ok.
        let quorum1 = Some(CommitPolicy::Quorum { quorum: 1 });
        assert!(auth(&quorum1, &["kafka".into()], &[], &current).is_ok());

        // A DRY-RUN pauses nothing, so the quorum-exclusion rule does not apply: a job that
        // would break quorum for a real replay is allowed as a dry-run (targets/policy still
        // validated).
        assert!(
            authorize_replay_start(
                "p",
                &sinks,
                &quorum2,
                &["kafka".into()],
                &[],
                &current,
                true, // dry_run
            )
            .is_ok(),
            "dry-run skips the pause-induced quorum check"
        );
        // But a dry-run still validates targets.
        assert!(
            authorize_replay_start(
                "p",
                &sinks,
                &None,
                &["ghost".into()],
                &[],
                &current,
                true
            )
            .is_err()
        );
    }

    pub(crate) fn sample_spec(name: &str) -> PipelineSpec {
        PipelineSpec {
            metadata: Metadata {
                name: name.to_string(),
                tenant: "acme".to_string(),
                labels: Default::default(),
                annotations: Default::default(),
            },
            spec: Spec {
                metrics: Default::default(),
                sharding: None,
                source: SourceCfg::Mysql(MysqlSrcCfg {
                    id: "mysql".to_string(),
                    dsn: Some("mysql://root:root@localhost/db".to_string()),
                    dsn_secret: None,
                    credentials: None,
                    tables: vec![],
                    table_options: Default::default(),
                    outbox: None,
                    snapshot: SnapshotCfg::default(),
                    on_schema_drift: deltaforge_config::OnSchemaDrift::Adapt,
                    rotation: None,
                    type_mapping: Default::default(),
                    proofs: Default::default(),
                    decode_workers: None,
                    selection_cache_bytes: None,
                }),
                processors: vec![],
                sinks: vec![SinkCfg::Redis(RedisSinkCfg {
                    tls: None,
                    id: "redis".to_string(),
                    uri: "redis://localhost".to_string(),
                    uri_secret: None,
                    credentials: None,
                    stream: "events".to_string(),
                    key: None,
                    required: Some(true),
                    send_timeout_secs: None,
                    batch_timeout_secs: None,
                    connect_timeout_secs: None,
                    envelope: deltaforge_config::EnvelopeCfg::Debezium,
                    encoding: deltaforge_config::EncodingCfg::Json,
                    filter: None,
                    json_wide_integers: Default::default(),
                })],
                connection_policy: None,
                batch: Some(BatchConfig::default()),
                commit_policy: None,
                sink_batch_deadline_secs: None,
                schema_sensing: Default::default(),
                journal: None,
                secrets: None,
            },
        }
    }

    // ── Per-table metrics registration ───────────────────────────────────────

    /// `sample_spec` with per-table detail and no source DSN, so the start
    /// fails while resolving source credentials (after registration).
    pub(crate) fn failing_spec(
        name: &str,
        max_tables: Option<u32>,
    ) -> PipelineSpec {
        let mut spec = sample_spec(name);
        if let SourceCfg::Mysql(c) = &mut spec.spec.source {
            c.dsn = None;
            c.id = format!("src-{name}");
        }
        if let Some(max) = max_tables {
            spec.spec.metrics.per_table.enabled = true;
            spec.spec.metrics.per_table.max_tables = max;
        }
        spec
    }

    fn policy(
        max_tables: usize,
    ) -> deltaforge_core::table_metrics::PerTablePolicy {
        deltaforge_core::table_metrics::PerTablePolicy {
            max_tables,
            lag_idle: std::time::Duration::from_secs(300),
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn failed_starts_leave_no_metrics_registration() {
        use deltaforge_core::table_metrics::is_registered;
        let mgr = PipelineManager::for_testing();
        for i in 0..50 {
            let name = format!("failing-start-{i}");
            let result =
                mgr.start_pipeline(failing_spec(&name, Some(10))).await;
            assert!(result.is_err(), "the start fails");
            assert!(!is_registered(&name), "{name} left a registration");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_failed_restart_restores_the_previous_policy() {
        use deltaforge_core::table_metrics::{for_pipeline, register};
        let name = "failing-reconfigure";
        // The pipeline ran with per-table detail and admitted a table.
        let running = register(name, Some(policy(10))).unwrap();
        running.tables().label("db.t");
        // A restart that would disable detail fails during its start.
        let mgr = PipelineManager::for_testing();
        assert!(mgr.spawn_pipeline(failing_spec(name, None)).await.is_err());
        let tables = for_pipeline(name);
        assert_eq!(tables.policy(), Some(policy(10)), "policy restored");
        assert_eq!(tables.admitted(), 1, "admissions kept");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn create_refuses_a_max_tables_change_once_series_exist() {
        use deltaforge_core::table_metrics::{for_pipeline, register};
        let name = "fixed-cap";
        let earlier = register(name, Some(policy(5))).unwrap();
        earlier.tables().label("db.t");
        let mgr = PipelineManager::for_testing();
        match mgr.start_pipeline(failing_spec(name, Some(6))).await {
            Err(PipelineAPIError::BadRequest(msg)) => {
                assert!(msg.contains("fixed at 5"), "{msg}")
            }
            Err(other) => panic!("expected BadRequest, got {other:?}"),
            Ok(_) => panic!("expected BadRequest, the start succeeded"),
        }
        assert_eq!(for_pipeline(name).policy(), Some(policy(5)));
        // Nothing was claimed for the refused start.
        assert!(
            mgr.claim_source_id("src-fixed-cap", "another")
                .await
                .unwrap()
        );
    }

    /// The running pipeline admits its first table between PATCH's
    /// per-table check and the stop (the hook). A cap change is refused
    /// before anything stops, whether or not that admission happened; a
    /// change that keeps the cap applies.
    #[tokio::test(flavor = "multi_thread")]
    async fn patch_decides_the_cap_before_stopping_despite_a_racing_admission()
    {
        use deltaforge_core::table_metrics::for_pipeline;
        let name = "patch-race";
        let mgr = PipelineManager::for_testing();
        let mut spec = spec_dead(name);
        if let SourceCfg::Mysql(c) = &mut spec.spec.source {
            c.id = format!("src-{name}");
        }
        spec.spec.metrics.per_table.enabled = true;
        spec.spec.metrics.per_table.max_tables = 100;
        mgr.start_pipeline(spec).await.expect("pipeline starts");
        assert!(!for_pipeline(name).has_table_series(), "no series yet");
        let admit_first = || {
            crate::pipeline_metrics::set_patch_hook(
                name,
                Box::new(|| {
                    for_pipeline("patch-race").label("db.first");
                }),
            )
        };

        // A cap change: refused at the check, the old pipeline untouched.
        admit_first();
        let err = mgr
            .patch(
                name,
                serde_json::json!({"spec": {"metrics": {"per_table": {"max_tables": 5}}}}), Default::default(),
            )
            .await
            .map(|_| ())
            .expect_err("a cap change is refused");
        assert!(
            matches!(&err, PipelineAPIError::BadRequest(m) if m.contains("fixed at 100")),
            "{err:?}"
        );
        let running = mgr.get_pipeline(name).expect("still registered");
        assert_eq!(running.spec.spec.metrics.per_table.max_tables, 100);
        assert_eq!(for_pipeline(name).policy().unwrap().max_tables, 100);
        assert!(
            crate::pipeline_metrics::run_patch_hook(name),
            "refused before the point between check and stop"
        );
        assert!(
            running.status != "stopped" && running.status != "deleting",
            "the old pipeline was not stopped"
        );

        // A change that keeps the cap applies across the racing admission.
        admit_first();
        let info = mgr
            .patch(
                name,
                serde_json::json!({"spec": {"metrics": {"per_table": {"lag_idle_secs": 60}}}}), Default::default(),
            )
            .await
            .unwrap_or_else(|e| panic!("a compatible patch applies: {e:?}"));
        assert_eq!(info.spec.spec.metrics.per_table.lag_idle_secs, 60);
        let tables = for_pipeline(name);
        let policy = tables.policy().unwrap();
        assert_eq!((policy.max_tables, policy.lag_idle.as_secs()), (100, 60));
        assert_eq!(tables.admitted(), 1, "the racing admission was kept");
    }

    // ── R3-C3: duplicate active source-id containment ────────────────────────

    #[tokio::test(flavor = "multi_thread")]
    async fn duplicate_source_id_across_pipelines_is_rejected() {
        let mgr = PipelineManager::for_testing();

        // First pipeline claims the source id.
        assert!(
            mgr.claim_source_id("shared-src", "pipeline-a")
                .await
                .expect("first claim succeeds"),
            "first claim should be newly minted"
        );

        // The same pipeline restarting reuses its own claim (not a conflict, and
        // not a fresh mint).
        assert!(
            !mgr.claim_source_id("shared-src", "pipeline-a")
                .await
                .expect("restart re-claim succeeds"),
            "same-pipeline restart should reuse the existing claim"
        );

        // A different pipeline reusing the same source id is rejected - two
        // pipelines sharing a source id would collide on checkpoint keys.
        match mgr.claim_source_id("shared-src", "pipeline-b").await {
            Err(PipelineAPIError::Conflict(msg)) => {
                assert!(
                    msg.contains("shared-src") && msg.contains("pipeline-a"),
                    "conflict must name the source id and the owning pipeline, \
                     got: {msg}"
                );
            }
            other => {
                panic!(
                    "expected Conflict for a duplicate source id, got {other:?}"
                )
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn releasing_the_claim_frees_the_source_id_for_reuse() {
        let mgr = PipelineManager::for_testing();
        assert!(mgr.claim_source_id("src", "p1").await.unwrap());

        // While the claim is held, a different pipeline cannot take it.
        assert!(matches!(
            mgr.claim_source_id("src", "p2").await,
            Err(PipelineAPIError::Conflict(_))
        ));

        // delete() releases the claim via slot_delete on ACTIVE_SOURCES_NS; after
        // that same release a different pipeline can reuse the source id.
        mgr.backend
            .slot_delete(ACTIVE_SOURCES_NS, "src")
            .await
            .expect("release succeeds");
        assert!(
            mgr.claim_source_id("src", "p2")
                .await
                .expect("reuse after release succeeds"),
            "a released source id should be claimable by another pipeline"
        );
    }

    // ── R3-C3/C4/C5: lifecycle safety (serialization, fail-closed delete, PATCH) ──

    /// A spec whose source points at a dead TCP port, so a spawned source fails to
    /// connect fast and cancels promptly (no dependency on a live database).
    pub(crate) fn spec_dead(name: &str) -> PipelineSpec {
        let mut s = sample_spec(name);
        if let SourceCfg::Mysql(ref mut c) = s.spec.source {
            c.dsn = Some("mysql://root:root@127.0.0.1:59999/db".to_string());
        }
        s
    }

    /// Build a manager with a caller-supplied checkpoint store (for fault
    /// injection) sharing one in-memory backend for the claim/registry.
    async fn manager_with_ckpt(
        backend: ArcStorageBackend,
        ckpt: Arc<dyn CheckpointStore>,
    ) -> PipelineManager {
        let registry = DurableSchemaRegistry::new(Arc::clone(&backend))
            .await
            .expect("memory registry");
        PipelineManager {
            pipelines: Arc::new(RwLock::new(HashMap::new())),
            ckpt_store: ckpt,
            registry,
            backend,
            lifecycle: Arc::new(tokio::sync::Mutex::new(())),
            recovering: Default::default(),
            external: Arc::new(crate::state_binding::LiveExternalState),
            config_specs: Default::default(),
            restore_errors: Default::default(),
            holds: Default::default(),
            overlays: Default::default(),
            auto_restart: Default::default(),
        }
    }

    /// REST schema requests made before the pipeline's source has verified its
    /// server get the typed, retryable 503 - never an opaque internal error or
    /// an empty "no schema" answer.
    #[tokio::test]
    async fn schema_requests_before_lineage_are_typed_unavailable() {
        use rest_api::SchemaController;
        let backend: ArcStorageBackend = Arc::new(MemoryStorageBackend::new());
        let mgr = Arc::new(
            manager_with_ckpt(
                Arc::clone(&backend),
                Arc::new(checkpoints::MemCheckpointStore::new().unwrap()),
            )
            .await,
        );
        let mut rt = bare_runtime(sample_spec("p"), None);
        let scope = sources::registry_scope::SharedRegistryScope::new("mysql");
        rt.registry_scope = scope.clone();
        rt.schema_loader =
            Some(Arc::new(sources::mysql::MySqlSchemaLoader::new(
                "mysql://none@127.0.0.1:1/none",
                mgr.registry().clone(),
                "acme",
                "acme",
                scope,
            )));
        mgr.pipelines.write().insert("p".to_string(), rt);
        let api = crate::schema_api::SchemaApi::new(Arc::clone(&mgr));

        let unavailable = |r: Result<(), PipelineAPIError>, what: &str| {
            let err = r.expect_err(what);
            assert!(
                matches!(err, PipelineAPIError::SchemaLineageNotEstablished(ref m)
                    if m.contains("pipeline p") && m.contains("Retry")),
                "{what}: {err:?}"
            );
        };
        unavailable(
            api.get_schema("p", "shop", "orders").await.map(|_| ()),
            "get",
        );
        unavailable(api.list_schemas("p").await.map(|_| ()), "list");
        unavailable(
            api.reload_table_schema("p", "shop", "orders")
                .await
                .map(|_| ()),
            "reload table",
        );
        unavailable(api.reload_schemas("p").await.map(|_| ()), "reload all");
        unavailable(
            api.get_schema_versions("p", "shop", "orders")
                .await
                .map(|_| ()),
            "versions",
        );
    }

    /// After a restart the durable lineage record still names the PREVIOUS
    /// server. Until the restarted source verifies its current server, the
    /// versions endpoint must not serve that predecessor's history; only a
    /// definitively stopped pipeline may read the recorded lineage.
    #[tokio::test]
    async fn versions_do_not_expose_the_recorded_lineage_while_starting() {
        use rest_api::SchemaController;
        use storage::adapters::{LineageDescriptor, SchemaKey, source_lineage};
        let backend: ArcStorageBackend = Arc::new(MemoryStorageBackend::new());
        let mgr = Arc::new(
            manager_with_ckpt(
                Arc::clone(&backend),
                Arc::new(checkpoints::MemCheckpointStore::new().unwrap()),
            )
            .await,
        );
        // Previous run: lineage recorded and a version registered under it.
        let previous =
            LineageDescriptor::mysql("3e11fa47-71ca-11e1-9e33-c80aa9429562")
                .unwrap();
        let record =
            source_lineage::establish(&backend, "acme", "mysql", previous)
                .await
                .unwrap()
                .record;
        mgr.registry()
            .register_with_checkpoint(
                &SchemaKey::new(
                    "acme",
                    "mysql",
                    record.current.lineage_hash.as_str(),
                    "shop",
                    "orders",
                ),
                "h1",
                &serde_json::json!({"columns": []}),
                None,
            )
            .await
            .unwrap();

        // Restarted: running, but the source has not verified its server yet.
        let rt = bare_runtime(sample_spec("p"), None);
        assert!(matches!(rt.status, PipelineStatus::Running));
        mgr.pipelines.write().insert("p".to_string(), rt);
        let api = crate::schema_api::SchemaApi::new(Arc::clone(&mgr));
        let err = api
            .get_schema_versions("p", "shop", "orders")
            .await
            .expect_err(
                "a starting source must not expose the recorded lineage",
            );
        assert!(
            matches!(err, PipelineAPIError::SchemaLineageNotEstablished(_)),
            "{err:?}"
        );

        // Definitively stopped: the recorded lineage is the right one to read.
        mgr.pipelines.write().get_mut("p").unwrap().status =
            PipelineStatus::Stopped;
        let versions = api
            .get_schema_versions("p", "shop", "orders")
            .await
            .unwrap();
        assert_eq!(versions.len(), 1);
        assert_eq!(versions[0].fingerprint, "h1");
    }

    /// A registered runtime with no live tasks (unless `join` is supplied), for
    /// driving delete() without spawning a real source.
    pub(crate) fn bare_runtime(
        spec: PipelineSpec,
        join: Option<JoinHandle<Result<()>>>,
    ) -> PipelineRuntime {
        let (pause_tx, _pr) = watch::channel(PauseState::default());
        PipelineRuntime {
            spec,
            status: PipelineStatus::Running,
            health: crate::incidents::PipelineHealth::new_unprepared(
                crate::incidents::IncidentStore::new(
                    Arc::new(storage::MemoryStorageBackend::new()),
                    "test",
                ),
            ),
            cancel: CancellationToken::new(),
            pause: pause_tx,
            sources: vec![],
            join,
            schema_loader: None,
            registry_scope:
                sources::registry_scope::SharedRegistryScope::default(),
            table_patterns: vec![],
            sensor_state: None,
            dlq_writer: None,
            retention_task: None,
            replay_ctx: None,
            replay_controller: None,
            started_at: std::time::Instant::now(),
        }
    }

    /// A source handle of one run, its capture boundary `boundary`.
    fn run_handle(boundary: deltaforge_core::CaptureBoundary) -> SourceHandle {
        SourceHandle {
            cancel: CancellationToken::new(),
            paused: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            pause_notify: Arc::new(tokio::sync::Notify::new()),
            join: tokio::spawn(async { Ok(()) }),
            ready: deltaforge_core::SourceReady::new(),
            boundary,
        }
    }

    fn mysql_start(pos: u64) -> deltaforge_core::CaptureStart {
        deltaforge_core::CaptureStart::Mysql {
            origin: deltaforge_core::CaptureOrigin::FirstStart,
            lineage: None,
            server_uuid: "u".into(),
            file: "mysql-bin.000001".into(),
            pos,
            gtid_set: None,
        }
    }

    /// `running` only once the current run published its boundary; paused
    /// and failed win; the gauge follows the reported status.
    #[tokio::test]
    async fn a_pipeline_is_starting_until_its_run_publishes_its_boundary() {
        let boundary = deltaforge_core::CaptureBoundary::new();
        let mut rt = bare_runtime(sample_spec("p"), None);
        rt.sources.push(run_handle(boundary.clone()));
        assert_eq!(rt.info().status, "starting");
        assert_eq!(rt.info().capture_start, None);
        assert_eq!(rt.status_gauge(), 0.25);

        rt.pause();
        assert_eq!(rt.info().status, "paused");
        assert_eq!(rt.status_gauge(), 0.5);
        rt.resume();
        assert_eq!(rt.info().status, "starting");

        assert!(boundary.publish(mysql_start(4)));
        assert_eq!(rt.info().status, "running");
        assert_eq!(rt.info().capture_start, Some(mysql_start(4)));
        assert_eq!(rt.status_gauge(), 1.0);
    }

    /// A manager over a memory store, with one registered run of `name`:
    /// its boundary (identity) and health.
    async fn manager_with_run(
        name: &str,
    ) -> (
        Arc<PipelineManager>,
        deltaforge_core::CaptureBoundary,
        Arc<crate::incidents::PipelineHealth>,
    ) {
        let mgr = Arc::new(
            PipelineManager::with_backend(Arc::new(
                storage::MemoryStorageBackend::new(),
            ))
            .await
            .unwrap(),
        );
        let (boundary, health) = replace_run(&mgr, name);
        (mgr, boundary, health)
    }

    /// Register a new run of `name`, replacing any earlier one.
    fn replace_run(
        mgr: &PipelineManager,
        name: &str,
    ) -> (
        deltaforge_core::CaptureBoundary,
        Arc<crate::incidents::PipelineHealth>,
    ) {
        let boundary = deltaforge_core::CaptureBoundary::new();
        let mut rt = bare_runtime(sample_spec(name), None);
        rt.sources.push(run_handle(boundary.clone()));
        let health = Arc::clone(&rt.health);
        mgr.pipelines.write().insert(name.to_string(), rt);
        (boundary, health)
    }

    /// The gauge values a run's writers set, in order.
    #[derive(Clone, Default)]
    struct Gauge(Arc<std::sync::Mutex<Vec<f64>>>);

    impl Gauge {
        fn set(&self) -> impl FnOnce(f64) + use<> {
            let g = self.0.clone();
            move |v| g.lock().unwrap().push(v)
        }
        fn last(&self) -> Option<f64> {
            self.0.lock().unwrap().last().copied()
        }
        fn all(&self) -> Vec<f64> {
            self.0.lock().unwrap().clone()
        }
    }

    /// `/ready`'s status code, served by the real API router.
    async fn ready_code(mgr: Arc<PipelineManager>) -> u16 {
        let app = rest_api::router(rest_api::AppState { controller: mgr });
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/ready", l.local_addr().unwrap());
        tokio::spawn(async move {
            axum::serve(l, app).await.ok();
        });
        reqwest::get(url).await.unwrap().status().as_u16()
    }

    fn source_failure() -> crate::incidents::TaskExit {
        crate::incidents::TaskExit::Failed(
            crate::incidents::classify_source_exit(
                "src",
                Err(&SourceError::Connect {
                    details: "lost".into(),
                }),
                false,
                0,
            ),
        )
    }

    fn coordinator_failure() -> crate::incidents::TaskExit {
        crate::incidents::TaskExit::Failed(
            crate::incidents::classify_coordinator_exit(
                &anyhow::anyhow!("required sink failed"),
                0,
            ),
        )
    }

    /// The reviewed race: the boundary watcher computes `running` while the
    /// run is healthy and the run fails inside that critical section. The
    /// failure's writer (another thread) can only publish after the
    /// watcher, computing from the failed state; a late watcher computes
    /// `failed` too. Gauge -1, API `failed`, `/ready` 503.
    async fn a_failure_racing_the_boundary_leaves_the_run_failed(
        task: crate::incidents::Task,
        exit: fn() -> crate::incidents::TaskExit,
    ) {
        let (mgr, run, health) = manager_with_run("p").await;
        assert!(run.publish(mysql_start(4)));
        let gauge = Gauge::default();
        let (done_tx, done) = std::sync::mpsc::channel();
        let watcher = publish_run_status(&mgr.pipelines, "p", &run, |v| {
            // Computed while healthy (running); the run fails now, between
            // the watcher's computation and its write.
            health.exit(task, exit());
            let (mgr, run, set) = (Arc::clone(&mgr), run.clone(), gauge.set());
            let tx = done_tx.clone();
            std::thread::spawn(move || {
                tx.send(publish_run_status(&mgr.pipelines, "p", &run, set))
                    .unwrap()
            });
            // The failure's writer cannot get in while the watcher holds
            // the lock (a shared lock would let it write -1 here, and the
            // watcher's 1 below would then be the last value).
            assert!(
                done.recv_timeout(std::time::Duration::from_millis(300))
                    .is_err(),
                "the failure's writer ran inside the watcher's critical section"
            );
            gauge.set()(v);
        });
        assert_eq!(watcher, Some(1.0));
        assert_eq!(
            done.recv().unwrap(),
            Some(-1.0),
            "the failure's writer runs after the watcher, from the failed state"
        );
        // A watcher arriving late computes from the failed state as well.
        assert_eq!(
            publish_run_status(&mgr.pipelines, "p", &run, gauge.set()),
            Some(-1.0)
        );
        assert_eq!(gauge.all(), vec![1.0, -1.0, -1.0]);
        assert_eq!(gauge.last(), Some(-1.0));
        assert_eq!(
            PipelineController::get(mgr.as_ref(), "p")
                .await
                .unwrap()
                .status,
            "failed"
        );
        assert_eq!(ready_code(mgr).await, 503);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_source_failure_racing_the_boundary_leaves_the_run_failed() {
        a_failure_racing_the_boundary_leaves_the_run_failed(
            crate::incidents::Task::Source,
            source_failure,
        )
        .await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_coordinator_failure_racing_the_boundary_leaves_the_run_failed() {
        a_failure_racing_the_boundary_leaves_the_run_failed(
            crate::incidents::Task::Coordinator,
            coordinator_failure,
        )
        .await;
    }

    /// An old run (replaced) that publishes its boundary or fails later
    /// writes neither the status nor the gauge of its replacement.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_old_run_never_writes_its_replacements_status() {
        let (mgr, old, old_health) = manager_with_run("p").await;
        let (current, _) = replace_run(&mgr, "p");
        let gauge = Gauge::default();

        assert!(old.publish(mysql_start(4)));
        assert_eq!(
            publish_run_status(&mgr.pipelines, "p", &old, gauge.set()),
            None
        );
        old_health.exit(crate::incidents::Task::Source, source_failure());
        assert_eq!(
            publish_run_status(&mgr.pipelines, "p", &old, gauge.set()),
            None
        );
        assert_eq!(gauge.all(), Vec::<f64>::new(), "the old run wrote nothing");
        assert_eq!(
            PipelineController::get(mgr.as_ref(), "p")
                .await
                .unwrap()
                .status,
            "starting"
        );
        assert_eq!(ready_code(Arc::clone(&mgr)).await, 503);

        assert_eq!(
            publish_run_status(&mgr.pipelines, "p", &current, gauge.set()),
            Some(0.25)
        );
        assert!(current.publish(mysql_start(9)));
        assert_eq!(
            publish_run_status(&mgr.pipelines, "p", &current, gauge.set()),
            Some(1.0)
        );
        assert_eq!(
            PipelineController::get(mgr.as_ref(), "p")
                .await
                .unwrap()
                .status,
            "running"
        );
        assert_eq!(ready_code(mgr).await, 200);
    }

    /// Checkpoint store with injectable list/delete failures; other ops succeed.
    struct FaultyCheckpointStore {
        keys: Vec<String>,
        fail_list: bool,
        fail_delete: bool,
        /// Fail the delete of this exact key exactly once (transient), then
        /// succeed - to model a partial cleanup that a delete retry completes.
        fail_delete_key_once: Option<String>,
        once_fired: std::sync::atomic::AtomicBool,
    }

    impl FaultyCheckpointStore {
        fn new(keys: Vec<String>, fail_list: bool, fail_delete: bool) -> Self {
            Self {
                keys,
                fail_list,
                fail_delete,
                fail_delete_key_once: None,
                once_fired: std::sync::atomic::AtomicBool::new(false),
            }
        }
        fn fail_key_once(keys: Vec<String>, key: &str) -> Self {
            Self {
                keys,
                fail_list: false,
                fail_delete: false,
                fail_delete_key_once: Some(key.to_string()),
                once_fired: std::sync::atomic::AtomicBool::new(false),
            }
        }
    }

    #[async_trait]
    impl CheckpointStore for FaultyCheckpointStore {
        async fn get_raw(&self, _k: &str) -> CheckpointResult<Option<Vec<u8>>> {
            Ok(None)
        }
        async fn put_raw(&self, _k: &str, _b: &[u8]) -> CheckpointResult<()> {
            Ok(())
        }
        async fn delete(&self, k: &str) -> CheckpointResult<bool> {
            if self.fail_delete {
                return Err(CheckpointError::Data(
                    "injected delete failure".into(),
                ));
            }
            if self.fail_delete_key_once.as_deref() == Some(k)
                && !self
                    .once_fired
                    .swap(true, std::sync::atomic::Ordering::SeqCst)
            {
                return Err(CheckpointError::Data(
                    "injected transient delete failure".into(),
                ));
            }
            Ok(true)
        }
        async fn list(&self) -> CheckpointResult<Vec<String>> {
            if self.fail_list {
                Err(CheckpointError::Data("injected list failure".into()))
            } else {
                Ok(self.keys.clone())
            }
        }
    }

    // ── Blocker 3: concurrent starts serialize; only one owner spawns ──

    #[tokio::test(flavor = "multi_thread")]
    async fn concurrent_starts_same_name_admit_only_one() {
        let mgr = Arc::new(PipelineManager::for_testing());
        let (m1, m2) = (Arc::clone(&mgr), Arc::clone(&mgr));

        // Two concurrent starts of the SAME pipeline name. The lifecycle lock
        // serializes them, so the name check admits exactly one; the other is
        // rejected before it can spawn.
        let (r1, r2) = tokio::join!(
            tokio::spawn(
                async move { m1.start_pipeline(spec_dead("dup")).await }
            ),
            tokio::spawn(
                async move { m2.start_pipeline(spec_dead("dup")).await }
            ),
        );
        // Map the Ok payload away (PipeInfo is not Debug) so results are printable.
        let r1 = r1.unwrap().map(|_| ());
        let r2 = r2.unwrap().map(|_| ());

        let oks = [&r1, &r2].iter().filter(|r| r.is_ok()).count();
        let already = [&r1, &r2]
            .iter()
            .filter(|r| matches!(r, Err(PipelineAPIError::AlreadyExists(_))))
            .count();
        assert_eq!(
            oks, 1,
            "exactly one concurrent start may win: {r1:?} {r2:?}"
        );
        assert_eq!(already, 1, "the loser must see AlreadyExists");
        assert_eq!(
            mgr.list_pipelines().len(),
            1,
            "only one runtime registered"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn duplicate_source_id_rejected_at_start() {
        let mgr = PipelineManager::for_testing();
        // Both specs carry source id "mysql" (from sample_spec) under different
        // pipeline names.
        mgr.start_pipeline(spec_dead("p1"))
            .await
            .expect("first pipeline starts");
        let err = mgr
            .start_pipeline(spec_dead("p2"))
            .await
            .map(|_| ())
            .expect_err("second pipeline sharing the source id is rejected");
        assert!(
            matches!(err, PipelineAPIError::Conflict(_)),
            "expected Conflict, got {err:?}"
        );
    }

    // ── Blocker 1 / R3-C5: delete fails closed and keeps the claim ──

    #[tokio::test(flavor = "multi_thread")]
    async fn delete_fails_closed_on_checkpoint_list_failure_retains_claim() {
        let backend: ArcStorageBackend = Arc::new(MemoryStorageBackend::new());
        let ckpt: Arc<dyn CheckpointStore> =
            Arc::new(FaultyCheckpointStore::new(vec![], true, false));
        let mgr = manager_with_ckpt(Arc::clone(&backend), ckpt).await;

        // Register a pipeline (source id "mysql") and its claim.
        mgr.pipelines
            .write()
            .insert("pl".into(), bare_runtime(sample_spec("pl"), None));
        backend
            .slot_create(ACTIVE_SOURCES_NS, "mysql", b"pl")
            .await
            .unwrap();

        let err = mgr.delete("pl").await.expect_err("delete must fail closed");
        assert!(matches!(err, PipelineAPIError::Failed(_)));
        // Claim retained -> reuse still blocked.
        assert!(
            backend
                .slot_create(ACTIVE_SOURCES_NS, "mysql", b"other")
                .await
                .unwrap()
                .is_none(),
            "the source-id claim must be retained when cleanup fails"
        );
        // Runtime still registered -> delete is retryable with full state.
        assert!(mgr.get_pipeline("pl").is_some(), "runtime kept for retry");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn delete_fails_closed_on_checkpoint_delete_failure_retains_claim() {
        let backend: ArcStorageBackend = Arc::new(MemoryStorageBackend::new());
        let ckpt: Arc<dyn CheckpointStore> =
            Arc::new(FaultyCheckpointStore::new(
                vec!["mysql::sink::redis".into()],
                false,
                true,
            ));
        let mgr = manager_with_ckpt(Arc::clone(&backend), ckpt).await;

        mgr.pipelines
            .write()
            .insert("pl".into(), bare_runtime(sample_spec("pl"), None));
        backend
            .slot_create(ACTIVE_SOURCES_NS, "mysql", b"pl")
            .await
            .unwrap();

        let err = mgr.delete("pl").await.expect_err("delete must fail closed");
        assert!(matches!(err, PipelineAPIError::Failed(_)));
        assert!(
            backend
                .slot_create(ACTIVE_SOURCES_NS, "mysql", b"other")
                .await
                .unwrap()
                .is_none(),
            "the source-id claim must be retained when a checkpoint delete fails"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn delete_releases_claim_after_successful_cleanup() {
        let backend: ArcStorageBackend = Arc::new(MemoryStorageBackend::new());
        let ckpt: Arc<dyn CheckpointStore> =
            Arc::new(FaultyCheckpointStore::new(
                vec!["mysql::sink::redis".into()],
                false,
                false,
            ));
        let mgr = manager_with_ckpt(Arc::clone(&backend), ckpt).await;

        mgr.pipelines
            .write()
            .insert("pl".into(), bare_runtime(sample_spec("pl"), None));
        backend
            .slot_create(ACTIVE_SOURCES_NS, "mysql", b"pl")
            .await
            .unwrap();

        mgr.delete("pl").await.expect("delete succeeds");
        // Claim released -> reusable.
        assert!(
            backend
                .slot_create(ACTIVE_SOURCES_NS, "mysql", b"other")
                .await
                .unwrap()
                .is_some(),
            "a fully-deleted pipeline frees its source id"
        );
        assert!(
            mgr.get_pipeline("pl").is_none(),
            "runtime removed on success"
        );
    }

    // ── Blocker 2: delete awaits source termination before releasing the claim ──

    #[tokio::test(flavor = "multi_thread")]
    async fn delete_awaits_task_termination_before_release() {
        let backend: ArcStorageBackend = Arc::new(MemoryStorageBackend::new());
        let ckpt: Arc<dyn CheckpointStore> =
            Arc::new(FaultyCheckpointStore::new(vec![], false, false));
        let mgr = manager_with_ckpt(Arc::clone(&backend), ckpt).await;

        // A coordinator task that only finishes after a delay and records that it
        // finished. delete() must await this before releasing the claim.
        let finished = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let f2 = Arc::clone(&finished);
        let join: JoinHandle<Result<()>> = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
            f2.store(true, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        });
        mgr.pipelines
            .write()
            .insert("pl".into(), bare_runtime(sample_spec("pl"), Some(join)));
        backend
            .slot_create(ACTIVE_SOURCES_NS, "mysql", b"pl")
            .await
            .unwrap();

        mgr.delete("pl").await.expect("delete succeeds");
        // If delete released the claim without awaiting the task, this would be
        // false. Confirmed termination happens-before cleanup and release.
        assert!(
            finished.load(std::sync::atomic::Ordering::SeqCst),
            "delete must await task termination before releasing the claim"
        );
    }

    // ── R3-C4: sink-set PATCH is disabled for the pilot ──

    #[tokio::test(flavor = "multi_thread")]
    async fn patch_rejects_sink_set_change() {
        let mgr = PipelineManager::for_testing();
        mgr.start_pipeline(spec_dead("pl"))
            .await
            .expect("pipeline starts");

        // Rename the only sink via PATCH (id redis -> redis2) -> the sink-set
        // changes (a per-sink checkpoint key would be added/removed) -> rejected.
        let patch = serde_json::json!({
            "spec": { "sinks": [ { "config": { "id": "redis2" } } ] }
        });
        let err = mgr
            .patch("pl", patch, Default::default())
            .await
            .map(|_| ())
            .expect_err("sink-set change must be rejected");
        assert!(
            matches!(err, PipelineAPIError::BadRequest(_)),
            "expected BadRequest, got {err:?}"
        );
        // The pipeline is untouched and still registered.
        assert!(mgr.get_pipeline("pl").is_some());
    }

    /// A recreate whose spec differs from the binding of retained state
    /// that DELETE left behind is refused before the claim: nothing is
    /// claimed, registered or written; the same spec starts.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_recreate_against_retained_state_is_refused_before_the_claim() {
        let mgr = PipelineManager::for_testing();
        let backend = Arc::clone(&mgr.backend);
        mgr.start_pipeline(spec_dead("rb")).await.expect("starts");
        // State DELETE leaves behind: a legacy aggregate checkpoint.
        backend
            .kv_put(storage::CHECKPOINTS_NS, "mysql", b"cp")
            .await
            .unwrap();
        mgr.delete("rb").await.expect("delete succeeds");
        assert!(
            crate::state_binding::read(&backend, "mysql")
                .await
                .unwrap()
                .is_some(),
            "the binding stays while retained state remains"
        );

        let mut other = spec_dead("rb");
        if let SourceCfg::Mysql(ref mut c) = other.spec.source {
            c.tables = vec!["db.other".into()];
        }
        let err = mgr.start_pipeline(other).await.map(|_| ()).unwrap_err();
        match &err {
            PipelineAPIError::RetainedState { code, message } => {
                assert_eq!(*code, "RETAINED_STATE_INCOMPATIBLE");
                assert!(message.contains("source.tables"), "{message}");
                assert!(!message.contains("root:root"), "{message}");
            }
            e => panic!("{e:?}"),
        }
        assert!(
            backend
                .slot_get(ACTIVE_SOURCES_NS, "mysql")
                .await
                .unwrap()
                .is_none(),
            "nothing claimed"
        );
        assert!(mgr.get_pipeline("rb").is_none(), "nothing registered");

        mgr.start_pipeline(spec_dead("rb"))
            .await
            .expect("the recorded spec resumes");
    }

    /// A create by another pipeline for a source that is registered, or
    /// claimed by a pipeline not registered (after a restart), is refused
    /// before the binding is read or written: the original binding stays.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_refused_create_leaves_the_original_binding_unchanged() {
        let mgr = PipelineManager::for_testing();
        let backend = Arc::clone(&mgr.backend);
        mgr.start_pipeline(spec_dead("owner"))
            .await
            .expect("starts");
        let original = crate::state_binding::read(&backend, "mysql")
            .await
            .unwrap()
            .expect("bound")
            .1;
        let mut other = spec_dead("intruder");
        if let SourceCfg::Mysql(ref mut c) = other.spec.source {
            c.tables = vec!["db.other".into()];
        }
        let err = mgr
            .start_pipeline(other.clone())
            .await
            .map(|_| ())
            .unwrap_err();
        assert!(matches!(err, PipelineAPIError::Conflict(_)), "{err:?}");
        let after = crate::state_binding::read(&backend, "mysql")
            .await
            .unwrap()
            .unwrap()
            .1;
        assert_eq!(after, original, "registered: binding unchanged");

        // Claimed but not registered (a server restart): likewise.
        let fresh = PipelineManager::for_testing();
        let b2 = Arc::clone(&fresh.backend);
        fresh
            .start_pipeline(spec_dead("owner"))
            .await
            .expect("starts");
        fresh.pipelines.write().clear();
        let original = crate::state_binding::read(&b2, "mysql")
            .await
            .unwrap()
            .unwrap()
            .1;
        let err = fresh.start_pipeline(other).await.map(|_| ()).unwrap_err();
        assert!(matches!(err, PipelineAPIError::Conflict(_)), "{err:?}");
        assert_eq!(
            crate::state_binding::read(&b2, "mysql")
                .await
                .unwrap()
                .unwrap()
                .1,
            original,
            "claimed: binding unchanged"
        );
    }

    /// PATCH refuses a recorded change and a source id change before
    /// anything is stopped.
    #[tokio::test(flavor = "multi_thread")]
    async fn patch_refuses_recorded_changes_before_stopping() {
        let mgr = PipelineManager::for_testing();
        mgr.start_pipeline(spec_dead("pb")).await.expect("starts");
        let err = mgr
            .patch(
                "pb",
                serde_json::json!({"spec": {"sinks": [{"config": {"stream": "other"}}]}}), Default::default(),
            )
            .await
            .map(|_| ())
            .unwrap_err();
        assert!(
            matches!(&err, PipelineAPIError::RetainedState { code, .. }
                if *code == "RETAINED_STATE_INCOMPATIBLE"),
            "{err:?}"
        );
        let err = mgr
            .patch(
                "pb",
                serde_json::json!({"spec": {"source": {"config": {"id": "other"}}}}), Default::default(),
            )
            .await
            .map(|_| ())
            .unwrap_err();
        assert!(
            matches!(&err, PipelineAPIError::BadRequest(m) if m.contains("source.id")),
            "{err:?}"
        );
        let info = mgr.get_pipeline("pb").expect("still registered");
        assert_ne!(info.status, "stopped", "never stopped");
    }

    /// PATCH refuses a batch setting that cannot start before it saves the
    /// spec or stops the pipeline.
    #[tokio::test(flavor = "multi_thread")]
    async fn patch_refuses_a_bad_queue_bound_before_stopping() {
        let mgr = PipelineManager::for_testing();
        mgr.start_pipeline(spec_dead("pq")).await.expect("starts");
        let err = mgr
            .patch(
                "pq",
                serde_json::json!({"spec": {"batch": {"source_queue_bytes": 0}}}),
                Default::default(),
            )
            .await
            .map(|_| ())
            .unwrap_err();
        assert!(
            matches!(&err, PipelineAPIError::BadRequest(m)
                if m.contains("batch.source_queue_bytes")),
            "{err:?}"
        );
        let info = mgr.get_pipeline("pq").expect("still registered");
        assert_ne!(info.status, "stopped", "never stopped");
        assert!(
            info.spec
                .spec
                .batch
                .as_ref()
                .is_none_or(|b| b.source_queue_bytes.is_none()),
            "the spec is unchanged"
        );
    }

    /// A source that exits on its own fails the pipeline with its blocking
    /// incident, recorded durably without error text; a resume restarts it;
    /// the same condition again is the same incident, counted, not duplicated.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_failed_source_fails_the_pipeline_with_its_incident() {
        let mgr = PipelineManager::for_testing();
        mgr.start_pipeline(spec_dead("pf")).await.unwrap();
        let store =
            crate::incidents::IncidentStore::new(mgr.backend.clone(), "pf");

        async fn failed_with_incident(
            mgr: &PipelineManager,
            store: &crate::incidents::IncidentStore,
        ) -> crate::incidents::IncidentRecord {
            let deadline =
                std::time::Instant::now() + std::time::Duration::from_secs(120);
            loop {
                // Failed, and this runtime's occurrence written: the store
                // already holds the record of an earlier runtime.
                let id = {
                    let guard = mgr.pipelines.read();
                    let rt = guard.get("pf").unwrap();
                    rt.health.blocking_incident().filter(|_| {
                        rt.info().status == "failed"
                            && !rt.health.durability_pending()
                    })
                };
                if let Some(id) = id
                    && let Some(rec) = store.get(&id).await.unwrap()
                {
                    return rec;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "the pipeline never failed with an incident"
                );
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
        }

        let rec = failed_with_incident(&mgr, &store).await;
        assert_eq!(
            rec.component,
            deltaforge_core::incident::Component::Source { id: "mysql".into() }
        );
        assert_eq!(
            rec.reason_code,
            deltaforge_core::incident::ReasonCode::UnclassifiedFailure
        );
        assert_eq!(
            rec.safety_state,
            deltaforge_core::incident::SafetyState::HaltedUncertain
        );
        let json = serde_json::to_string(&rec).unwrap();
        assert!(
            !json.contains("root:root") && !json.contains("59999"),
            "{json}"
        );
        assert_eq!(rec.occurrences, 1);

        // A resume restarts a failed pipeline (it is not left "running").
        mgr.resume("pf").await.expect("resume restarts it");
        let again = failed_with_incident(&mgr, &store).await;
        assert_eq!(again.incident_id, rec.incident_id, "the same condition");
        assert_eq!(again.occurrences, 2);
        assert_eq!(store.list().await.unwrap().len(), 1);
    }

    /// While the state store rejects incident writes, the pipeline still
    /// fails with its incident (durability pending); a resume flushes it and,
    /// when it is still not durable, carries it into the new runtime, where it
    /// stays visible and is persisted once the store accepts writes.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_resume_carries_an_incident_that_is_not_durable_yet() {
        let fault = Arc::new(storage::adapters::test_util::FaultBackend::new());
        let backend: ArcStorageBackend = fault.clone();
        let mgr = manager_with_ckpt(
            Arc::clone(&backend),
            Arc::new(BackendCheckpointStore::new(Arc::clone(&backend))),
        )
        .await;
        fault
            .fail_writes_to
            .lock()
            .unwrap()
            .push(crate::incidents::INCIDENTS_NS.into());
        mgr.start_pipeline(spec_dead("pc")).await.unwrap();
        let deadline =
            std::time::Instant::now() + std::time::Duration::from_secs(120);
        let id = loop {
            let id = {
                let guard = mgr.pipelines.read();
                let rt = guard.get("pc").unwrap();
                rt.health.blocking_incident().filter(|_| rt.is_failed())
            };
            if let Some(id) = id {
                break id;
            }
            assert!(std::time::Instant::now() < deadline, "never failed");
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        };
        assert!(
            mgr.pipelines
                .read()
                .get("pc")
                .unwrap()
                .health
                .durability_pending()
        );

        mgr.resume("pc").await.expect("resume proceeds");
        {
            let guard = mgr.pipelines.read();
            let rt = guard.get("pc").unwrap();
            let carried = rt.health.known();
            assert!(
                carried.iter().any(|k| k.id == id && !k.durable),
                "the incident stays visible as durability-pending"
            );
        }
        let status = PipelineController::get(&mgr, "pc")
            .await
            .unwrap()
            .incidents
            .unwrap();
        assert!(status.durability_pending, "status says it is not durable");
        assert!(
            status
                .blocking
                .iter()
                .any(|b| b["incident_id"] == id.0 && b["durable"] == false),
            "and still shows it as blocking"
        );
        fault.fail_writes_to.lock().unwrap().clear();
        let store =
            crate::incidents::IncidentStore::new(Arc::clone(&backend), "pc");
        let deadline =
            std::time::Instant::now() + std::time::Duration::from_secs(120);
        while store.get(&id).await.unwrap().is_none() {
            assert!(std::time::Instant::now() < deadline, "never persisted");
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    }

    /// A failed pipeline exposes its incident through status and the incident
    /// API; acknowledging it records the caller-supplied actor and origin,
    /// keeps it open and blocking (status, readiness), and never resolves it.
    #[tokio::test(flavor = "multi_thread")]
    async fn incidents_are_exposed_and_acknowledgement_keeps_them_blocking() {
        let mgr = PipelineManager::for_testing();
        mgr.start_pipeline(spec_dead("px")).await.unwrap();
        let deadline =
            std::time::Instant::now() + std::time::Duration::from_secs(120);
        let id = loop {
            let info = PipelineController::get(&mgr, "px").await.unwrap();
            let inc = info.incidents.clone().unwrap();
            if info.status == "failed"
                && let Some(primary) = inc.primary.clone()
                && inc.blocking.iter().any(|b| b["incident_id"] == primary)
            {
                break primary;
            }
            assert!(std::time::Instant::now() < deadline, "never exposed");
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        };
        let listed = PipelineController::list(&mgr).await;
        assert!(listed[0].incidents.as_ref().unwrap().blocks_readiness());
        // Exposure is synchronous; the incident is written in the background
        // and reads `durable: false` until it is.
        let one = loop {
            let one = mgr.incident("px", &id).await.unwrap();
            if one["durable"] == true {
                break one;
            }
            assert!(std::time::Instant::now() < deadline, "never durable");
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        };
        assert_eq!(one["reason_code"], "unclassified_failure");
        assert_eq!(one["durable"], true);
        assert!(!one.to_string().contains("root:root"));
        assert!(
            mgr.incidents("px").await.unwrap()["incidents"]
                .as_array()
                .unwrap()
                .iter()
                .any(|v| v["incident_id"] == id)
        );

        let acked = mgr
            .acknowledge_incident(
                "px",
                &id,
                rest_api::pipelines::AcknowledgeRequest {
                    asserted_actor: "alice".into(),
                    reason: "investigating".into(),
                },
                Some("10.1.2.3".into()),
            )
            .await
            .unwrap();
        assert_eq!(acked["status"]["state"], "acknowledged");
        assert_eq!(acked["status"]["actor_verified"], false);
        assert_eq!(acked["status"]["origin"], "10.1.2.3");
        assert_eq!(acked["blocking"], true, "acknowledged is still blocking");
        let info = PipelineController::get(&mgr, "px").await.unwrap();
        assert_eq!(info.status, "failed");
        assert!(info.incidents.unwrap().blocks_readiness());
        let trail =
            crate::incidents::IncidentStore::new(mgr.backend.clone(), "px")
                .audit_trail(100)
                .await
                .unwrap();
        assert!(trail.iter().any(|e| matches!(
            &e.transition,
            crate::incidents::Transition::Acknowledged { asserted_actor, actor_verified: false, .. }
                if asserted_actor == "alice"
        )));

        assert!(matches!(
            mgr.incident("px", "nope").await,
            Err(PipelineAPIError::NotFound(_))
        ));
        assert!(matches!(
            mgr.acknowledge_incident(
                "px",
                "nope",
                rest_api::pipelines::AcknowledgeRequest {
                    asserted_actor: "a".into(),
                    reason: "r".into(),
                },
                None,
            )
            .await,
            Err(PipelineAPIError::NotFound(_))
        ));
        crate::incidents::IncidentStore::new(mgr.backend.clone(), "px")
            .resolve(
                &deltaforge_core::IncidentId(id.clone()),
                crate::incidents::Resolution::VerifiedRecovery {
                    check: "test".into(),
                },
            )
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            mgr.acknowledge_incident(
                "px",
                &id,
                rest_api::pipelines::AcknowledgeRequest {
                    asserted_actor: "a".into(),
                    reason: "r".into(),
                },
                None,
            )
            .await,
            Err(PipelineAPIError::Conflict(_))
        ));
    }

    /// An interactive stop returns before the pipeline's tasks end (the
    /// coordinator may still commit its last checkpoint): the pipeline is
    /// `stopping` until they have, then `stopped`.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_stopped_pipeline_is_stopping_until_its_tasks_end() {
        let mgr = PipelineManager::for_testing();
        let (finish, finished) = tokio::sync::oneshot::channel::<()>();
        let join: JoinHandle<Result<()>> = tokio::spawn(async move {
            let _ = finished.await;
            Ok(())
        });
        let mut rt = bare_runtime(spec_dead("ps"), Some(join));
        rt.status = PipelineStatus::Running;
        mgr.pipelines.write().insert("ps".into(), rt);

        let info = mgr.stop("ps").await.expect("stop succeeds");
        assert_eq!(info.status, "stopping");
        assert_eq!(mgr.pipelines.read()["ps"].info().status, "stopping");

        finish.send(()).unwrap();
        let deadline =
            tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while mgr.pipelines.read()["ps"].info().status != "stopped" {
            assert!(tokio::time::Instant::now() < deadline, "never stopped");
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }

    // ── Blocker 1: resume awaits stopped tasks before respawning ──

    #[tokio::test(flavor = "multi_thread")]
    async fn resume_awaits_old_task_termination_before_respawn() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let mgr = PipelineManager::for_testing();

        // A Stopped runtime whose coordinator task only finishes after a delay.
        // resume() must await it (via the synchronous termination helper) before
        // spawning the replacement, so two source instances never overlap.
        let finished = Arc::new(AtomicBool::new(false));
        let f2 = Arc::clone(&finished);
        let join: JoinHandle<Result<()>> = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
            f2.store(true, Ordering::SeqCst);
            Ok(())
        });
        let mut rt = bare_runtime(spec_dead("pl"), Some(join));
        rt.status = PipelineStatus::Stopped;
        mgr.pipelines.write().insert("pl".into(), rt);

        mgr.resume("pl").await.expect("resume succeeds");
        assert!(
            finished.load(Ordering::SeqCst),
            "resume must await the stopped task's termination before respawning"
        );
    }

    // ── Blocker 2: a failed delete leaves a non-runnable pipeline; only retry ──

    #[tokio::test(flavor = "multi_thread")]
    async fn partial_delete_failure_blocks_resume_patch_then_retry_succeeds() {
        let backend: ArcStorageBackend = Arc::new(MemoryStorageBackend::new());
        // list returns two sink checkpoints; deleting the second fails ONCE, so
        // the first delete partially cleans up and then fails, and a retry
        // completes the deletion.
        let ckpt: Arc<dyn CheckpointStore> =
            Arc::new(FaultyCheckpointStore::fail_key_once(
                vec!["mysql::sink::a".into(), "mysql::sink::b".into()],
                "mysql::sink::b",
            ));
        let mgr = manager_with_ckpt(Arc::clone(&backend), ckpt).await;

        mgr.pipelines
            .write()
            .insert("pl".into(), bare_runtime(sample_spec("pl"), None));
        backend
            .slot_create(ACTIVE_SOURCES_NS, "mysql", b"pl")
            .await
            .unwrap();

        // First delete: partial cleanup then fails -> runtime left in Deleting.
        assert!(mgr.delete("pl").await.is_err(), "first delete fails closed");
        assert_eq!(
            mgr.get_pipeline("pl").map(|i| i.status),
            Some("deleting".to_string()),
            "a half-deleted pipeline is marked non-runnable"
        );
        // Claim retained -> no reuse.
        assert!(
            backend
                .slot_create(ACTIVE_SOURCES_NS, "mysql", b"other")
                .await
                .unwrap()
                .is_none(),
            "claim retained while the pipeline is half-deleted"
        );

        // resume and patch are rejected for a Deleting pipeline.
        assert!(matches!(
            mgr.resume("pl").await,
            Err(PipelineAPIError::Conflict(_))
        ));
        assert!(matches!(
            mgr.patch("pl", serde_json::json!({}), Default::default())
                .await,
            Err(PipelineAPIError::Conflict(_))
        ));

        // A delete retry completes: the transient failure has cleared.
        mgr.delete("pl").await.expect("delete retry succeeds");
        assert!(mgr.get_pipeline("pl").is_none(), "runtime removed on retry");
        assert!(
            backend
                .slot_create(ACTIVE_SOURCES_NS, "mysql", b"other")
                .await
                .unwrap()
                .is_some(),
            "claim released after the delete finally succeeds"
        );
    }

    // ── Durable_v2 wiring: fail-closed builders, ID validation, startup order ──

    use deltaforge_config::{S3Durability, S3SinkCfg};

    fn durable_s3_cfg(id: &str, bucket: &str) -> S3SinkCfg {
        S3SinkCfg {
            tls: None,
            id: id.into(),
            bucket: bucket.into(),
            prefix: "root".into(),
            region: None,
            endpoint: None,
            access_key_id: None,
            secret_access_key: None,
            session_token: None,
            access_key_id_ref: None,
            secret_access_key_ref: None,
            session_token_ref: None,
            virtual_hosted_style: false,
            local: true,
            format: deltaforge_config::S3FileFormat::Jsonl,
            compression: deltaforge_config::S3Compression::None,
            file_roll: Default::default(),
            send_timeout_secs: 60,
            required: Some(true),
            durability: S3Durability::DurableV2,
            filter: None,
        }
    }

    fn spec_with_sinks(sinks: Vec<SinkCfg>) -> PipelineSpec {
        let mut s = sample_spec("p");
        s.spec.sinks = sinks;
        s
    }

    /// A durable_v2 S3 sink writes its position (HEAD) with every batch:
    /// after a failed or cancelled replay it stays out of live delivery, as
    /// the other progress-writing sinks; a rolling S3 sink is not one.
    #[test]
    fn durable_s3_is_a_progress_sink() {
        let mut rolling = durable_s3_cfg("s3-rolling", "/tmp/df-none");
        rolling.durability = S3Durability::LegacyRolling;
        let spec = spec_with_sinks(vec![
            SinkCfg::S3(durable_s3_cfg("s3", "/tmp/df-none")),
            SinkCfg::S3(rolling),
        ]);
        let ids = progress_sink_ids(&spec);
        assert!(ids.contains(&"s3".to_string()), "{ids:?}");
        assert!(!ids.contains(&"s3-rolling".to_string()), "{ids:?}");
    }

    /// Public build_sinks* must fail closed on a durable_v2 config - never
    /// return a sink list silently missing the configured S3 sink.
    #[test]
    fn public_build_sinks_fails_closed_on_durable_v2() {
        let spec = spec_with_sinks(vec![SinkCfg::S3(durable_s3_cfg(
            "s3",
            "/tmp/df-none",
        ))]);
        let err = sinks::build_sinks_with_schemas(
            &spec,
            CancellationToken::new(),
            "p",
            None,
            None,
            None,
            None,
            None,
            None,
            &sinks::ResolvedSinkSecrets::default(),
        );
        assert!(err.is_err(), "durable_v2 must not build via the public API");

        // The deferring builder omits it (the runner builds it), so the list is
        // shorter - which is exactly why the runner then validates IDs.
        let deferred = sinks::build_sinks_deferring_durable_s3(
            &spec,
            CancellationToken::new(),
            "p",
            None,
            None,
            None,
            None,
            None,
            None,
            &sinks::ResolvedSinkSecrets::default(),
        )
        .unwrap();
        assert!(deferred.is_empty(), "durable S3 deferred, not built here");
    }

    /// A recording sink for ID validation.
    struct NamedSink(String);
    #[async_trait]
    impl deltaforge_core::Sink for NamedSink {
        fn id(&self) -> &str {
            &self.0
        }
        async fn send(
            &self,
            _e: &deltaforge_core::Event,
        ) -> deltaforge_core::SinkResult<()> {
            Ok(())
        }
    }

    #[test]
    fn durable_s3_refuses_non_aligned_batching() {
        let mut spec: PipelineSpec = serde_yaml::from_str(
            r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata: {name: p, tenant: t}
spec:
  source:
    type: mysql
    config: {id: m, dsn: "mysql://u:p@h/", tables: ["d.t"]}
  processors: []
  sinks: []
"#,
        )
        .unwrap();
        assert!(check_durable_batching(&spec).is_ok());
        spec.spec.batch = Some(deltaforge_config::BatchConfig {
            respect_source_tx: Some(false),
            ..Default::default()
        });
        let e = check_durable_batching(&spec).unwrap_err().to_string();
        assert!(e.contains("respect_source_tx"), "{e}");
        spec.spec.batch = Some(deltaforge_config::BatchConfig {
            respect_source_tx: Some(true),
            ..Default::default()
        });
        assert!(check_durable_batching(&spec).is_ok());
    }

    #[test]
    fn validate_sink_ids_rejects_missing_sink() {
        let spec = spec_with_sinks(vec![
            SinkCfg::S3(durable_s3_cfg("s3", "/tmp/df-none")),
            SinkCfg::Redis(RedisSinkCfg {
                tls: None,
                id: "redis".into(),
                uri: "redis://x".into(),
                uri_secret: None,
                credentials: None,
                stream: "e".into(),
                key: None,
                required: Some(true),
                send_timeout_secs: None,
                batch_timeout_secs: None,
                connect_timeout_secs: None,
                envelope: deltaforge_config::EnvelopeCfg::Debezium,
                encoding: deltaforge_config::EncodingCfg::Json,
                filter: None,
                json_wide_integers: Default::default(),
            }),
        ]);
        // Only one of the two configured sinks constructed -> fail closed.
        let built: Vec<deltaforge_core::ArcDynSink> =
            vec![Arc::new(NamedSink("redis".into()))];
        assert!(validate_sink_ids(&spec, &built).is_err());
        // Both present -> ok.
        let both: Vec<deltaforge_core::ArcDynSink> = vec![
            Arc::new(NamedSink("redis".into())),
            Arc::new(NamedSink("s3".into())),
        ];
        assert!(validate_sink_ids(&spec, &both).is_ok());
    }

    /// A source whose durable startup check fails.
    struct FailCheckSource;
    #[async_trait]
    impl deltaforge_core::Source for FailCheckSource {
        async fn run_queue(
            &self,
            _tx: deltaforge_core::SourceTx,
            _ckpt: Arc<dyn CheckpointStore>,
        ) -> SourceHandle {
            unimplemented!("not started in this test")
        }
        fn compare_checkpoints(&self, _a: &[u8], _b: &[u8]) -> CheckpointOrder {
            CheckpointOrder::Equal
        }
        async fn check_durable_snapshot_startup(
            &self,
            _ckpt: &dyn CheckpointStore,
        ) -> Result<(), SourceError> {
            Err(SourceError::Other(anyhow::anyhow!("ambiguous legacy")))
        }
    }

    /// A failed snapshot-startup check must abort BEFORE the durable sink is
    /// built, so no probe/recovery/HEAD creation or epoch acquisition happens.
    #[tokio::test]
    async fn failed_startup_check_creates_no_head() {
        let dir = std::env::temp_dir()
            .join(format!("df-durable-guard-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let bucket = dir.to_string_lossy().to_string();
        let spec =
            spec_with_sinks(vec![SinkCfg::S3(durable_s3_cfg("s3", &bucket))]);
        let store: Arc<dyn CheckpointStore> =
            Arc::new(checkpoints::MemCheckpointStore::new().unwrap());

        let err = build_durable_s3_sinks(
            &spec,
            &FailCheckSource,
            store.as_ref(),
            "p",
            None,
            None,
            &sinks::ResolvedSinkSecrets::default(),
        )
        .await;
        assert!(err.is_err(), "startup check must abort construction");

        // Nothing was written: the bucket dir (and its _manifest) never appeared.
        let manifest = dir.join("root").join("p").join("_manifest");
        assert!(
            !manifest.exists(),
            "no HEAD/manifest created when the startup check fails"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    // ── Per-sink checkpoint proxy tests ─────────────────────────────────

    /// Test comparison function: parses `{"pos": N}` and compares numerically.
    /// Fails closed - an unparseable checkpoint is `Incomparable`.
    fn test_cmp_fn() -> CheckpointCmpFn {
        Arc::new(|a: &[u8], b: &[u8]| {
            #[derive(serde::Deserialize)]
            struct Cp {
                pos: u64,
            }
            let (Ok(a), Ok(b)) = (
                serde_json::from_slice::<Cp>(a),
                serde_json::from_slice::<Cp>(b),
            ) else {
                return CheckpointOrder::Incomparable;
            };
            match a.pos.cmp(&b.pos) {
                std::cmp::Ordering::Less => CheckpointOrder::Before,
                std::cmp::Ordering::Equal => CheckpointOrder::Equal,
                std::cmp::Ordering::Greater => CheckpointOrder::After,
            }
        })
    }

    /// Records whether the full listing (`list`) was used and which prefixes
    /// were listed by the store itself.
    #[derive(Default)]
    struct ListRecordingStore {
        inner: checkpoints::MemCheckpointStore,
        full_lists: std::sync::atomic::AtomicUsize,
        prefixes: parking_lot::Mutex<Vec<String>>,
    }

    #[async_trait::async_trait]
    impl CheckpointStore for ListRecordingStore {
        async fn get_raw(&self, k: &str) -> CheckpointResult<Option<Vec<u8>>> {
            self.inner.get_raw(k).await
        }
        async fn put_raw(&self, k: &str, v: &[u8]) -> CheckpointResult<()> {
            self.inner.put_raw(k, v).await
        }
        async fn delete(&self, k: &str) -> CheckpointResult<bool> {
            self.inner.delete(k).await
        }
        async fn list(&self) -> CheckpointResult<Vec<String>> {
            self.full_lists
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.inner.list().await
        }
        async fn list_with_prefix(
            &self,
            prefix: &str,
        ) -> CheckpointResult<Vec<String>> {
            self.prefixes.lock().push(prefix.to_string());
            self.inner.list_with_prefix(prefix).await
        }
    }

    /// The proxy forwards prefix listings to the inner store's own (bounded)
    /// prefix listing - for its resume fold and for callers - and never lists
    /// every checkpoint key to filter in memory.
    #[tokio::test]
    async fn per_sink_proxy_forwards_prefix_listings() {
        let store = Arc::new(ListRecordingStore {
            inner: checkpoints::MemCheckpointStore::new().unwrap(),
            ..Default::default()
        });
        store
            .put_raw("mysql::sink::kafka", b"{\"pos\":200}")
            .await
            .unwrap();
        store
            .put_raw("mysql-archive::sink::kafka", b"{\"pos\":1}")
            .await
            .unwrap();
        let proxy = PerSinkCheckpointProxy {
            inner: store.clone(),
            source_id: "mysql".to_string(),
            cmp_fn: test_cmp_fn(),
            is_snapshot: Arc::new(|_| false),
            exclusions: Arc::new(Vec::new),
            generation: checkpoints::CheckpointGeneration::new(),
            sinks: Vec::new(),
        };
        assert_eq!(
            proxy.list_with_prefix("mysql::sink::").await.unwrap(),
            ["mysql::sink::kafka"]
        );
        proxy.get_raw("mysql").await.unwrap();
        assert_eq!(
            store.full_lists.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "the full checkpoint namespace was listed"
        );
        assert_eq!(*store.prefixes.lock(), ["mysql::sink::", "mysql::sink::"]);
    }

    #[tokio::test]
    async fn per_sink_proxy_returns_none_when_no_checkpoints() {
        let store = Arc::new(checkpoints::MemCheckpointStore::new().unwrap());
        let proxy = PerSinkCheckpointProxy {
            inner: store,
            source_id: "mysql".to_string(),
            cmp_fn: test_cmp_fn(),
            is_snapshot: Arc::new(|_| false),
            exclusions: Arc::new(Vec::new),
            generation: checkpoints::CheckpointGeneration::new(),
            sinks: Vec::new(),
        };
        // No per-sink checkpoints and no legacy key - fresh start.
        let result = proxy.get_raw("mysql").await.unwrap();
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn per_sink_proxy_falls_back_to_legacy_key() {
        let store = Arc::new(checkpoints::MemCheckpointStore::new().unwrap());
        // Write a legacy checkpoint under the plain source_id key (pre per-sink format).
        store.put_raw("mysql", b"{\"pos\":500}").await.unwrap();
        let proxy = PerSinkCheckpointProxy {
            inner: store,
            source_id: "mysql".to_string(),
            cmp_fn: test_cmp_fn(),
            is_snapshot: Arc::new(|_| false),
            exclusions: Arc::new(Vec::new),
            generation: checkpoints::CheckpointGeneration::new(),
            sinks: Vec::new(),
        };
        // No per-sink keys exist, so it should fall back to the legacy key.
        let result = proxy.get_raw("mysql").await.unwrap().unwrap();
        assert_eq!(result, b"{\"pos\":500}");
    }

    /// The WAL-feedback reader's view through the proxy: it learns of each
    /// persisted per-sink commit from the coordinator's generation, and what it
    /// then reads is the slowest sink's checkpoint, never the fastest's.
    #[tokio::test]
    async fn per_sink_proxy_publishes_commits_and_folds_to_the_slowest_sink() {
        let store = Arc::new(checkpoints::MemCheckpointStore::new().unwrap());
        let generation = checkpoints::CheckpointGeneration::new();
        let proxy = PerSinkCheckpointProxy {
            inner: store.clone(),
            source_id: "pg".to_string(),
            cmp_fn: test_cmp_fn(),
            is_snapshot: Arc::new(|_| false),
            exclusions: Arc::new(Vec::new),
            generation: generation.clone(),
            sinks: Vec::new(),
        };
        let mut changes = checkpoints::CheckpointChanges::new(&proxy);
        changes.mark_seen();
        assert!(!changes.has_changed());

        // The coordinator persists both sinks' checkpoints, then publishes.
        store
            .put_raw("pg::sink::fast", b"{\"pos\":300}")
            .await
            .unwrap();
        store
            .put_raw("pg::sink::slow", b"{\"pos\":100}")
            .await
            .unwrap();
        generation.bump();
        assert!(changes.has_changed());
        changes.mark_seen();
        assert_eq!(
            proxy.get_raw("pg").await.unwrap().unwrap(),
            b"{\"pos\":100}"
        );

        // Only the fast sink advances: published, the minimum holds.
        store
            .put_raw("pg::sink::fast", b"{\"pos\":400}")
            .await
            .unwrap();
        generation.bump();
        assert!(changes.has_changed());
        assert_eq!(
            proxy.get_raw("pg").await.unwrap().unwrap(),
            b"{\"pos\":100}"
        );
    }

    #[tokio::test]
    async fn per_sink_proxy_returns_min_checkpoint() {
        let store = Arc::new(checkpoints::MemCheckpointStore::new().unwrap());

        // Write per-sink checkpoints with different positions.
        // Using simple JSON strings - lexicographic comparison works for these.
        store
            .put_raw("mysql::sink::kafka", b"{\"pos\":200}")
            .await
            .unwrap();
        store
            .put_raw("mysql::sink::redis", b"{\"pos\":100}")
            .await
            .unwrap();
        store
            .put_raw("mysql::sink::nats", b"{\"pos\":300}")
            .await
            .unwrap();

        let proxy = PerSinkCheckpointProxy {
            inner: store,
            source_id: "mysql".to_string(),
            cmp_fn: test_cmp_fn(),
            is_snapshot: Arc::new(|_| false),
            exclusions: Arc::new(Vec::new),
            generation: checkpoints::CheckpointGeneration::new(),
            sinks: Vec::new(),
        };

        // Should return the minimum (redis at pos 100).
        let result = proxy.get_raw("mysql").await.unwrap().unwrap();
        assert_eq!(result, b"{\"pos\":100}");
    }

    /// After a promotion (transition 1) only one sink committed before a
    /// crash: the fold of a transition-0 and a transition-1 checkpoint of one
    /// chain resumes from the conservative transition-0 one. Without the
    /// transition-0 adoption the other sink would still be unstamped, and that
    /// fold fails closed.
    #[tokio::test]
    async fn per_sink_proxy_folds_one_postgres_chain_across_a_transition() {
        let proxy = |entries: &[(&str, &[u8])]| {
            let store =
                Arc::new(checkpoints::MemCheckpointStore::new().unwrap());
            let entries: Vec<(String, Vec<u8>)> = entries
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_vec()))
                .collect();
            async move {
                for (k, v) in entries {
                    store.put_raw(&k, &v).await.unwrap();
                }
                PerSinkCheckpointProxy {
                    inner: store,
                    source_id: "pg".to_string(),
                    cmp_fn: Arc::new(sources::postgres::compare_pg_checkpoints),
                    is_snapshot: Arc::new(|_| false),
                    exclusions: Arc::new(Vec::new),
                    generation: checkpoints::CheckpointGeneration::new(),
                    sinks: Vec::new(),
                }
            }
        };
        let t0: &[u8] = br#"{"lsn":"0/300","tx_id":null,"timeline":1,"chain":"c","transition":0}"#;
        let t1: &[u8] = br#"{"lsn":"0/500","tx_id":null,"timeline":2,"chain":"c","transition":1}"#;
        let p = proxy(&[("pg::sink::kafka", t1), ("pg::sink::s3", t0)]).await;
        assert_eq!(p.get_raw("pg").await.unwrap().unwrap(), t0);

        let unstamped: &[u8] = br#"{"lsn":"0/300","tx_id":null}"#;
        let p = proxy(&[("pg::sink::kafka", t1), ("pg::sink::s3", unstamped)])
            .await;
        assert!(
            p.get_raw("pg").await.is_err(),
            "unstamped with transition 1"
        );
    }

    /// Mixed per-sink states during and after a snapshot: an incomplete
    /// snapshot position is the minimum against its completing anchor
    /// checkpoint and against later CDC positions; another generation or
    /// anchor, or a stream position before the anchor, fails closed.
    #[tokio::test]
    async fn per_sink_proxy_orders_an_incomplete_snapshot_before_its_completion()
     {
        type Cmp = fn(&[u8], &[u8]) -> deltaforge_core::CheckpointOrder;
        async fn fold(cmp: Cmp, entries: &[&[u8]]) -> Result<Vec<u8>, ()> {
            let store =
                Arc::new(checkpoints::MemCheckpointStore::new().unwrap());
            for (i, v) in entries.iter().enumerate() {
                store.put_raw(&format!("src::sink::s{i}"), v).await.unwrap();
            }
            let proxy = PerSinkCheckpointProxy {
                inner: store,
                source_id: "src".to_string(),
                cmp_fn: Arc::new(cmp),
                is_snapshot: Arc::new(|_| false),
                exclusions: Arc::new(Vec::new),
                generation: checkpoints::CheckpointGeneration::new(),
                sinks: Vec::new(),
            };
            proxy
                .get_raw("src")
                .await
                .map(|v| v.unwrap())
                .map_err(|_| ())
        }
        use sources::snapshot_position::encode;

        // PostgreSQL
        let pg: Cmp = sources::postgres::compare_pg_checkpoints;
        let inc = encode(3, "0/300");
        let completing: &[u8] = br#"{"lsn":"0/300","tx_id":null}"#;
        let cdc: &[u8] = br#"{"lsn":"0/500","tx_id":null,"timeline":1,"chain":"c","transition":0}"#;
        assert_eq!(fold(pg, &[completing, &inc]).await, Ok(inc.clone()));
        assert_eq!(fold(pg, &[&inc, cdc]).await, Ok(inc.clone()));
        assert_eq!(fold(pg, &[cdc, completing]).await, Ok(completing.to_vec()));
        assert_eq!(fold(pg, &[&inc, &inc]).await, Ok(inc.clone()));
        let other_generation = encode(4, "0/300");
        let other_anchor = encode(3, "0/400");
        let before_anchor: &[u8] = br#"{"lsn":"0/200","tx_id":null}"#;
        for foreign in [&other_generation[..], &other_anchor, before_anchor] {
            assert_eq!(fold(pg, &[&inc, foreign]).await, Err(()));
        }
        // A pre-format snapshot checkpoint (the anchor LSN as text) folds as
        // an incomplete snapshot position instead of blocking the restart.
        let bare: &[u8] = b"0/300";
        assert_eq!(fold(pg, &[completing, bare]).await, Ok(bare.to_vec()));
        assert_eq!(fold(pg, &[bare]).await, Ok(bare.to_vec()));

        // MySQL
        let my: Cmp = sources::mysql::compare_mysql_checkpoints;
        let uuid = "3E11FA47-71CA-11E1-9E33-C80AA9429562";
        let at = |set: &str, completed: Option<u64>| {
            sources::mysql::MySqlCheckpoint {
                file: "mysql-bin.000003".into(),
                pos: 100,
                gtid_set: Some(format!("{uuid}:{set}")),
                lineage: None,
                snapshot_completed: completed,
                snapshot_chain: None,
                commit_version: None,
            }
        };
        let anchor = at("1-5", None);
        let inc = encode(3, &anchor);
        let completing = serde_json::to_vec(&at("1-5", Some(3))).unwrap();
        let cdc = serde_json::to_vec(&at("1-9", None)).unwrap();
        assert_eq!(fold(my, &[&completing, &inc]).await, Ok(inc.clone()));
        assert_eq!(fold(my, &[&cdc, &inc]).await, Ok(inc.clone()));
        assert_eq!(
            fold(my, &[&cdc, &completing]).await,
            Ok(completing.clone())
        );
        let other_generation = encode(4, &anchor);
        let other_anchor = encode(3, at("1-7", None));
        let before_anchor = serde_json::to_vec(&at("1-2", None)).unwrap();
        for foreign in [&other_generation, &other_anchor, &before_anchor] {
            assert_eq!(fold(my, &[&inc, foreign]).await, Err(()));
        }
    }

    /// A sink is left out of the fold only when the source declared it
    /// behind a durably completed generation and it still holds a snapshot
    /// position. Without that proof (no control record, a generation still
    /// running or with its rows produced but not covered) nothing is left
    /// out: the fold never returns a position ahead of an incomplete sink.
    #[tokio::test]
    async fn per_sink_proxy_excludes_only_declared_lagging_snapshot_sinks() {
        async fn fold(
            entries: &[&[u8]],
            excluded: &[&str],
        ) -> Result<Vec<u8>, ()> {
            let store =
                Arc::new(checkpoints::MemCheckpointStore::new().unwrap());
            for (i, v) in entries.iter().enumerate() {
                store.put_raw(&format!("src::sink::s{i}"), v).await.unwrap();
            }
            let excluded: Vec<String> =
                excluded.iter().map(|s| s.to_string()).collect();
            let proxy = PerSinkCheckpointProxy {
                inner: store,
                source_id: "src".to_string(),
                cmp_fn: Arc::new(sources::postgres::compare_pg_checkpoints),
                is_snapshot: Arc::new(
                    sources::postgres::pg_checkpoint_is_snapshot,
                ),
                exclusions: Arc::new(move || excluded.clone()),
                generation: checkpoints::CheckpointGeneration::new(),
                sinks: Vec::new(),
            };
            proxy
                .get_raw("src")
                .await
                .map(|v| v.unwrap())
                .map_err(|_| ())
        }
        use sources::snapshot_position::{encode_adopted, encode_chained};
        let inc = encode_chained("c", 3, "0/300");
        let started = encode_adopted("c", 3, "d");
        let completing: &[u8] = br#"{"lsn":"0/300","tx_id":null,"snapshot_completed":3,"snapshot_chain":"c"}"#;
        let cdc: &[u8] = br#"{"lsn":"0/500","tx_id":null}"#;
        let mixed: [&[u8]; 3] = [&inc, completing, cdc];

        // No proof of completion: the incomplete sink is the minimum.
        assert_eq!(fold(&mixed, &[]).await, Ok(inc.clone()));
        // A generation start against a stream position: never ordered.
        assert_eq!(fold(&[&started, cdc], &[]).await, Err(()));

        // Durably completed, s0 declared behind it: the approved frontier.
        assert_eq!(fold(&mixed, &["s0"]).await, Ok(completing.to_vec()));
        assert_eq!(fold(&[&started, cdc], &["s0"]).await, Ok(cdc.to_vec()));
        // A declared sink holding a stream position still counts.
        assert_eq!(fold(&mixed, &["s2"]).await, Ok(inc.clone()));
        assert_eq!(
            fold(&[completing, cdc], &["s0"]).await,
            Ok(completing.to_vec()),
            "never skipped ahead of a declared sink's stream position"
        );
    }

    #[tokio::test]
    async fn per_sink_proxy_passes_through_other_keys() {
        let store = Arc::new(checkpoints::MemCheckpointStore::new().unwrap());
        store.put_raw("other-key", b"other-value").await.unwrap();

        let proxy = PerSinkCheckpointProxy {
            inner: store,
            source_id: "mysql".to_string(),
            cmp_fn: test_cmp_fn(),
            is_snapshot: Arc::new(|_| false),
            exclusions: Arc::new(Vec::new),
            generation: checkpoints::CheckpointGeneration::new(),
            sinks: Vec::new(),
        };

        // Non-source-id keys pass through directly.
        let result = proxy.get_raw("other-key").await.unwrap().unwrap();
        assert_eq!(result, b"other-value");
    }

    #[tokio::test]
    async fn per_sink_proxy_single_sink_returns_that_checkpoint() {
        let store = Arc::new(checkpoints::MemCheckpointStore::new().unwrap());
        store
            .put_raw("mysql::sink::kafka", b"{\"pos\":500}")
            .await
            .unwrap();

        let proxy = PerSinkCheckpointProxy {
            inner: store,
            source_id: "mysql".to_string(),
            cmp_fn: test_cmp_fn(),
            is_snapshot: Arc::new(|_| false),
            exclusions: Arc::new(Vec::new),
            generation: checkpoints::CheckpointGeneration::new(),
            sinks: Vec::new(),
        };

        let result = proxy.get_raw("mysql").await.unwrap().unwrap();
        assert_eq!(result, b"{\"pos\":500}");
    }

    // ── Per-sink fold fail-closed tests ─────────────────────────────────

    /// A checkpoint store that returns keys in a fixed insertion order, so a
    /// malformed entry can be placed at a known position in the fold. (The
    /// production Mem store is HashMap-backed and unordered.)
    #[derive(Default)]
    struct OrderedTestStore {
        entries: std::sync::Mutex<Vec<(String, Vec<u8>)>>,
    }
    impl OrderedTestStore {
        fn with(entries: &[(&str, &[u8])]) -> Arc<Self> {
            let s = Self::default();
            *s.entries.lock().unwrap() = entries
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_vec()))
                .collect();
            Arc::new(s)
        }
    }
    #[async_trait]
    impl CheckpointStore for OrderedTestStore {
        async fn get_raw(
            &self,
            key: &str,
        ) -> CheckpointResult<Option<Vec<u8>>> {
            Ok(self
                .entries
                .lock()
                .unwrap()
                .iter()
                .find(|(k, _)| k == key)
                .map(|(_, v)| v.clone()))
        }
        async fn put_raw(
            &self,
            key: &str,
            bytes: &[u8],
        ) -> CheckpointResult<()> {
            self.entries
                .lock()
                .unwrap()
                .push((key.to_string(), bytes.to_vec()));
            Ok(())
        }
        async fn delete(&self, key: &str) -> CheckpointResult<bool> {
            let mut e = self.entries.lock().unwrap();
            let before = e.len();
            e.retain(|(k, _)| k != key);
            Ok(e.len() != before)
        }
        async fn list(&self) -> CheckpointResult<Vec<String>> {
            Ok(self
                .entries
                .lock()
                .unwrap()
                .iter()
                .map(|(k, _)| k.clone())
                .collect())
        }
    }

    const VALID_A: &[u8] = b"{\"pos\":100}";
    const VALID_B: &[u8] = b"{\"pos\":200}";
    const MALFORMED: &[u8] = b"not json";

    async fn fold_err(entries: &[(&str, &[u8])]) -> CheckpointError {
        let proxy = PerSinkCheckpointProxy {
            inner: OrderedTestStore::with(entries),
            source_id: "src".to_string(),
            cmp_fn: test_cmp_fn(),
            is_snapshot: Arc::new(|_| false),
            exclusions: Arc::new(Vec::new),
            generation: checkpoints::CheckpointGeneration::new(),
            sinks: Vec::new(),
        };
        proxy
            .get_raw("src")
            .await
            .expect_err("malformed per-sink checkpoint must fail closed")
    }

    #[tokio::test]
    async fn fold_fails_closed_malformed_first() {
        let err = fold_err(&[
            ("src::sink::a", MALFORMED),
            ("src::sink::b", VALID_A),
            ("src::sink::c", VALID_B),
        ])
        .await;
        assert!(
            err.to_string().contains("src::sink::a"),
            "error must name the malformed key: {err}"
        );
    }

    #[tokio::test]
    async fn fold_fails_closed_malformed_middle() {
        let err = fold_err(&[
            ("src::sink::a", VALID_A),
            ("src::sink::b", MALFORMED),
            ("src::sink::c", VALID_B),
        ])
        .await;
        assert!(
            err.to_string().contains("src::sink::b"),
            "error must name the malformed key: {err}"
        );
    }

    #[tokio::test]
    async fn fold_fails_closed_malformed_last() {
        let err = fold_err(&[
            ("src::sink::a", VALID_A),
            ("src::sink::b", VALID_B),
            ("src::sink::c", MALFORMED),
        ])
        .await;
        assert!(
            err.to_string().contains("src::sink::c"),
            "error must name the malformed key: {err}"
        );
    }

    #[tokio::test]
    async fn fold_fails_closed_single_malformed() {
        // A lone corrupt per-sink checkpoint never reaches a pairwise compare;
        // self-comparison in the fold must still fail it closed.
        let err = fold_err(&[("src::sink::a", MALFORMED)]).await;
        assert!(
            err.to_string().contains("src::sink::a"),
            "error must name the malformed key: {err}"
        );
    }

    #[tokio::test]
    async fn fold_returns_min_when_all_valid() {
        // Regression: divergent but well-formed checkpoints still fold to the
        // earliest (slowest sink) position without error.
        let proxy = PerSinkCheckpointProxy {
            inner: OrderedTestStore::with(&[
                ("src::sink::a", VALID_B),
                ("src::sink::b", VALID_A),
            ]),
            source_id: "src".to_string(),
            cmp_fn: test_cmp_fn(),
            is_snapshot: Arc::new(|_| false),
            exclusions: Arc::new(Vec::new),
            generation: checkpoints::CheckpointGeneration::new(),
            sinks: Vec::new(),
        };
        let got = proxy.get_raw("src").await.unwrap().unwrap();
        assert_eq!(got, VALID_A, "must return the earliest checkpoint");
    }

    /// Divergent two-sink PostgreSQL fold: with the real PostgreSQL comparator
    /// driving the real per-sink fold, `get_raw` selects the slower sink's LSN
    /// (the resume position), never the faster one's. This is a fold-level unit
    /// test; the end-to-end restart behavior is covered by the live integration
    /// test `pg_two_sink_restart_resumes_from_slowest_sink` in the sources
    /// crate's postgres_cdc_e2e suite.
    #[tokio::test]
    async fn pg_two_sink_divergent_fold_selects_slowest() {
        let slow = br#"{"lsn":"0/1000","tx_id":null}"#.to_vec();
        let fast = br#"{"lsn":"0/2000","tx_id":null}"#.to_vec();
        let proxy = PerSinkCheckpointProxy {
            inner: OrderedTestStore::with(&[
                ("pg::sink::fast", fast.as_slice()),
                ("pg::sink::slow", slow.as_slice()),
            ]),
            source_id: "pg".to_string(),
            cmp_fn: Arc::new(|a: &[u8], b: &[u8]| {
                sources::postgres::compare_pg_checkpoints(a, b)
            }),
            is_snapshot: Arc::new(|_| false),
            exclusions: Arc::new(Vec::new),
            generation: checkpoints::CheckpointGeneration::new(),
            sinks: Vec::new(),
        };
        let got = proxy.get_raw("pg").await.unwrap().unwrap();
        assert_eq!(got, slow, "must rewind to the slower sink's LSN");
    }

    /// A proxy over `inner` for source "src" and the configured sinks.
    fn init_proxy(
        inner: Arc<dyn CheckpointStore>,
        sinks: &[&str],
    ) -> PerSinkCheckpointProxy {
        PerSinkCheckpointProxy {
            inner,
            source_id: "src".into(),
            cmp_fn: Arc::new(|_, _| CheckpointOrder::Equal),
            is_snapshot: Arc::new(|_| false),
            exclusions: Arc::new(Vec::new),
            generation: checkpoints::CheckpointGeneration::new(),
            sinks: sinks.iter().map(|s| s.to_string()).collect(),
        }
    }

    /// Every configured sink without a checkpoint gets the start position;
    /// an existing checkpoint is never changed.
    #[tokio::test]
    async fn sink_checkpoints_are_initialized_only_where_absent() {
        let inner = Arc::new(checkpoints::MemCheckpointStore::new().unwrap());
        inner.put_raw("src::sink::old", b"ahead").await.unwrap();
        let proxy = init_proxy(inner.clone(), &["old", "new"]);
        proxy
            .initialize_sink_checkpoints("src", b"start")
            .await
            .unwrap();
        assert_eq!(
            inner.get_raw("src::sink::old").await.unwrap().as_deref(),
            Some(&b"ahead"[..])
        );
        assert_eq!(
            inner.get_raw("src::sink::new").await.unwrap().as_deref(),
            Some(&b"start"[..])
        );
        // Another source's keys are not this proxy's to initialize.
        proxy
            .initialize_sink_checkpoints("other", b"x")
            .await
            .unwrap();
        assert_eq!(inner.list().await.unwrap().len(), 2);
    }

    /// A store that cannot persist: initialization fails (the source then
    /// stops before delivering).
    #[tokio::test]
    async fn sink_checkpoint_initialization_fails_closed() {
        struct NoWrites;
        #[async_trait]
        impl CheckpointStore for NoWrites {
            async fn get_raw(
                &self,
                _k: &str,
            ) -> CheckpointResult<Option<Vec<u8>>> {
                Ok(None)
            }
            async fn put_raw(
                &self,
                _k: &str,
                _b: &[u8],
            ) -> CheckpointResult<()> {
                Err(checkpoints::CheckpointError::Database("down".into()))
            }
            async fn delete(&self, _k: &str) -> CheckpointResult<bool> {
                Ok(false)
            }
            async fn list(&self) -> CheckpointResult<Vec<String>> {
                Ok(vec![])
            }
        }
        let proxy = init_proxy(Arc::new(NoWrites), &["a"]);
        assert!(
            proxy
                .initialize_sink_checkpoints("src", b"start")
                .await
                .is_err()
        );
    }

    /// A corrupt PostgreSQL per-sink checkpoint must fail the restart closed
    /// through the real comparator, not silently pick the other sink.
    #[tokio::test]
    async fn pg_corrupt_per_sink_checkpoint_fails_closed() {
        let good = br#"{"lsn":"0/1000","tx_id":null}"#.to_vec();
        let corrupt = b"{not-json".to_vec();
        let proxy = PerSinkCheckpointProxy {
            inner: OrderedTestStore::with(&[
                ("pg::sink::a", good.as_slice()),
                ("pg::sink::b", corrupt.as_slice()),
            ]),
            source_id: "pg".to_string(),
            cmp_fn: Arc::new(|a: &[u8], b: &[u8]| {
                sources::postgres::compare_pg_checkpoints(a, b)
            }),
            is_snapshot: Arc::new(|_| false),
            exclusions: Arc::new(Vec::new),
            generation: checkpoints::CheckpointGeneration::new(),
            sinks: Vec::new(),
        };
        let err = proxy
            .get_raw("pg")
            .await
            .expect_err("corrupt checkpoint must fail closed");
        assert!(
            err.to_string().contains("pg::sink::b"),
            "error must name the corrupt key: {err}"
        );
    }

    // ── SinkCfg::sink_id tests ──────────────────────────────────────────

    #[test]
    fn sink_cfg_returns_correct_id() {
        let kafka = SinkCfg::Redis(RedisSinkCfg {
            tls: None,
            id: "my-redis".to_string(),
            uri: "redis://localhost".to_string(),
            uri_secret: None,
            credentials: None,
            stream: "events".to_string(),
            key: None,
            required: Some(true),
            send_timeout_secs: None,
            batch_timeout_secs: None,
            connect_timeout_secs: None,
            envelope: deltaforge_config::EnvelopeCfg::Debezium,
            encoding: deltaforge_config::EncodingCfg::Json,
            filter: None,
            json_wide_integers: Default::default(),
        });
        assert_eq!(kafka.sink_id(), "my-redis");
    }

    // ── Existing tests ──────────────────────────────────────────────────

    #[test]
    fn merge_spec_overlays_nested() {
        let base = sample_spec("p1");
        let patch =
            serde_json::json!({"spec": {"batch": {"max_events": 2000}}});
        let merged = merge_spec(base, patch).unwrap();
        assert_eq!(merged.spec.batch.as_ref().unwrap().max_events, Some(2000));
    }

    // ── Replay lifecycle: reservation/commit + cancellation-CAS ─────────

    use crate::replay_journal::BackendJournalLog;
    use std::sync::atomic::AtomicUsize;
    use storage::{
        ArcStorageBackend, LogAppendOutcome, LogEntryMeta, LogStreamMeta,
        LogTruncateOutcome, LogTruncateRequest, MemoryStorageBackend,
        StorageBackend,
    };

    /// A StorageBackend that fails the next `fail_cas` `slot_cas` calls (returning a version
    /// conflict) and delegates everything else, to exercise persistent/transient CAS conflicts.
    #[derive(Debug)]
    struct FaultBackend {
        inner: ArcStorageBackend,
        fail_cas: AtomicUsize,
    }
    impl FaultBackend {
        fn new(inner: ArcStorageBackend, fail_cas: usize) -> Self {
            Self {
                inner,
                fail_cas: AtomicUsize::new(fail_cas),
            }
        }
    }
    #[async_trait]
    impl StorageBackend for FaultBackend {
        async fn kv_get(&self, ns: &str, key: &str) -> Result<Option<Vec<u8>>> {
            self.inner.kv_get(ns, key).await
        }
        async fn kv_put(
            &self,
            ns: &str,
            key: &str,
            value: &[u8],
        ) -> Result<()> {
            self.inner.kv_put(ns, key, value).await
        }
        async fn kv_put_with_ttl(
            &self,
            ns: &str,
            key: &str,
            value: &[u8],
            ttl_secs: u64,
        ) -> Result<()> {
            self.inner.kv_put_with_ttl(ns, key, value, ttl_secs).await
        }
        async fn kv_delete(&self, ns: &str, key: &str) -> Result<bool> {
            self.inner.kv_delete(ns, key).await
        }
        async fn kv_list(
            &self,
            ns: &str,
            prefix: Option<&str>,
        ) -> Result<Vec<String>> {
            self.inner.kv_list(ns, prefix).await
        }
        async fn log_append(
            &self,
            ns: &str,
            key: &str,
            value: &[u8],
        ) -> Result<u64> {
            self.inner.log_append(ns, key, value).await
        }
        async fn log_list(
            &self,
            ns: &str,
            key: &str,
        ) -> Result<Vec<(u64, Vec<u8>)>> {
            self.inner.log_list(ns, key).await
        }
        async fn log_since(
            &self,
            ns: &str,
            key: &str,
            since_seq: u64,
        ) -> Result<Vec<(u64, Vec<u8>)>> {
            self.inner.log_since(ns, key, since_seq).await
        }
        async fn log_latest(
            &self,
            ns: &str,
            key: &str,
        ) -> Result<Option<(u64, Vec<u8>)>> {
            self.inner.log_latest(ns, key).await
        }
        async fn log_ns_max_seq(&self, ns: &str) -> Result<u64> {
            self.inner.log_ns_max_seq(ns).await
        }
        async fn log_append_if_absent(
            &self,
            ns: &str,
            key: &str,
            capture_id: &str,
            value: &[u8],
        ) -> Result<LogAppendOutcome> {
            self.inner
                .log_append_if_absent(ns, key, capture_id, value)
                .await
        }
        async fn log_truncate(
            &self,
            ns: &str,
            key: &str,
            req: LogTruncateRequest,
        ) -> Result<LogTruncateOutcome> {
            self.inner.log_truncate(ns, key, req).await
        }
        async fn log_stream_meta(
            &self,
            ns: &str,
            key: &str,
        ) -> Result<LogStreamMeta> {
            self.inner.log_stream_meta(ns, key).await
        }
        async fn log_read_meta_since(
            &self,
            ns: &str,
            key: &str,
            since_seq: u64,
            limit: usize,
        ) -> Result<Vec<LogEntryMeta>> {
            self.inner
                .log_read_meta_since(ns, key, since_seq, limit)
                .await
        }
        async fn slot_upsert(
            &self,
            ns: &str,
            key: &str,
            state: &[u8],
        ) -> Result<u64> {
            self.inner.slot_upsert(ns, key, state).await
        }
        async fn slot_get(
            &self,
            ns: &str,
            key: &str,
        ) -> Result<Option<(u64, Vec<u8>)>> {
            self.inner.slot_get(ns, key).await
        }
        async fn slot_cas(
            &self,
            ns: &str,
            key: &str,
            expected_version: u64,
            state: &[u8],
        ) -> Result<bool> {
            if self.fail_cas.load(Ordering::SeqCst) > 0 {
                self.fail_cas.fetch_sub(1, Ordering::SeqCst);
                return Ok(false); // simulate a version conflict
            }
            self.inner.slot_cas(ns, key, expected_version, state).await
        }
        async fn slot_create(
            &self,
            ns: &str,
            key: &str,
            state: &[u8],
        ) -> Result<Option<u64>> {
            self.inner.slot_create(ns, key, state).await
        }
        async fn slot_delete(&self, ns: &str, key: &str) -> Result<bool> {
            self.inner.slot_delete(ns, key).await
        }
        async fn slot_list(
            &self,
            ns: &str,
            prefix: Option<&str>,
            cursor: Option<&str>,
            limit: usize,
        ) -> Result<storage::SlotPage> {
            self.inner.slot_list(ns, prefix, cursor, limit).await
        }
        async fn queue_push(
            &self,
            ns: &str,
            key: &str,
            value: &[u8],
        ) -> Result<u64> {
            self.inner.queue_push(ns, key, value).await
        }
        async fn queue_peek(
            &self,
            ns: &str,
            key: &str,
            limit: usize,
        ) -> Result<Vec<(u64, Vec<u8>)>> {
            self.inner.queue_peek(ns, key, limit).await
        }
        async fn queue_ack(
            &self,
            ns: &str,
            key: &str,
            up_to_id: u64,
        ) -> Result<usize> {
            self.inner.queue_ack(ns, key, up_to_id).await
        }
        async fn queue_len(&self, ns: &str, key: &str) -> Result<u64> {
            self.inner.queue_len(ns, key).await
        }
        async fn queue_drop_oldest(
            &self,
            ns: &str,
            key: &str,
            count: usize,
        ) -> Result<usize> {
            self.inner.queue_drop_oldest(ns, key, count).await
        }
    }

    #[derive(Debug)]
    struct NoopDelivery;
    #[async_trait]
    impl ReplayDelivery for NoopDelivery {
        async fn deliver(
            &self,
            _j: &ReplayJob,
            _e: &deltaforge_core::replay::StoredReplayEnvelope,
            _s: crate::replay_worker::ResolvedEncoderSchema,
        ) -> Result<()> {
            Ok(())
        }
    }

    /// A PipelineManager over `backend` with one replay-enabled runtime inserted directly
    /// (no real source), exposing the same gate/pin/pause the production code installs so
    /// tests can drive the real reserve/commit/cancel primitives and assert ownership.
    struct ReplayFixture {
        manager: PipelineManager,
        gate: Arc<ReplaySinkGate>,
        pin: Arc<AtomicU64>,
        pause_tx: watch::Sender<PauseState>,
        _quiesced_tx: watch::Sender<bool>,
        name: String,
        incarnation: String,
    }

    async fn replay_fixture(backend: ArcStorageBackend) -> ReplayFixture {
        let manager = PipelineManager::with_backend(backend.clone())
            .await
            .unwrap();
        let name = "p".to_string();
        let incarnation = "inc-1".to_string();
        let gate = Arc::new(ReplaySinkGate::new());
        let pin = Arc::new(AtomicU64::new(u64::MAX));
        let (pause_tx, _pause_rx) = watch::channel(PauseState::default());
        // Keep the quiesced sender alive so a spawned controller blocks at handoff quiesce
        // rather than failing closed.
        let (quiesced_tx, quiesced_rx) = watch::channel(false);
        let identity = deltaforge_core::replay::PipelineIdentity {
            pipeline: name.clone(),
            incarnation: incarnation.clone(),
            source_lineage: None,
        };
        let journal: Arc<dyn crate::replay_journal::JournalLog> =
            Arc::new(BackendJournalLog::new(backend.clone(), identity));
        let ctx = ReplayContext {
            backend: backend.clone(),
            journal,
            pipeline: name.clone(),
            incarnation: incarnation.clone(),
            generation: "gen-1".to_string(),
            gate: gate.clone(),
            pause: pause_tx.clone(),
            quiesced: quiesced_rx,
            sink_ids: Arc::new(vec!["kafka".to_string()]),
            exactly_once_sinks: Arc::new(vec![]),
            commit_policy: None,
            delivery: Arc::new(NoopDelivery),
            pin: pin.clone(),
            recovery: Arc::new(
                crate::coordinator::ReplayRecovery::caught_up_now(),
            ),
            batch_limit: 10,
            lifecycle_lock: Arc::new(tokio::sync::Mutex::new(())),
        };
        let (pause_tx2, _pr) = watch::channel(PauseState::default());
        let runtime = PipelineRuntime {
            spec: sample_spec(&name),
            status: PipelineStatus::Running,
            health: crate::incidents::PipelineHealth::new_unprepared(
                crate::incidents::IncidentStore::new(
                    Arc::new(storage::MemoryStorageBackend::new()),
                    "test",
                ),
            ),
            cancel: CancellationToken::new(),
            pause: pause_tx2,
            sources: vec![],
            join: None,
            schema_loader: None,
            registry_scope:
                sources::registry_scope::SharedRegistryScope::default(),
            table_patterns: vec![],
            sensor_state: None,
            dlq_writer: None,
            retention_task: None,
            replay_ctx: Some(ctx),
            replay_controller: None,
            started_at: std::time::Instant::now(),
        };
        manager.pipelines.write().insert(name.clone(), runtime);
        ReplayFixture {
            manager,
            gate,
            pin,
            pause_tx,
            _quiesced_tx: quiesced_tx,
            name,
            incarnation,
        }
    }

    /// Acknowledge the next replay quiesce (as the coordinator does at a
    /// commit-unit boundary) once, and withdraw the acknowledgement once the
    /// start excluded its targets: a later quiesce (the handoff) stays
    /// unacknowledged.
    fn ack_next_quiesce(fx: &ReplayFixture) {
        let mut rx = fx.pause_tx.subscribe();
        let ack = fx._quiesced_tx.clone();
        let gate = Arc::clone(&fx.gate);
        tokio::spawn(async move {
            while !rx.borrow_and_update().replay {
                if rx.changed().await.is_err() {
                    return;
                }
            }
            let _ = ack.send(true);
            while !gate.any_excluded() {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
            let _ = ack.send(false);
        });
    }

    /// A start excludes its targets only once ingestion is quiesced at a
    /// commit-unit boundary (no live unit in delivery), then resumes
    /// ingestion: a unit journaled before the exclusion was delivered live.
    #[tokio::test]
    async fn a_replay_start_excludes_only_at_a_quiesced_boundary() {
        let fx = replay_fixture(Arc::new(MemoryStorageBackend::new())).await;
        let mut pause = fx.pause_tx.subscribe();
        let start = fx.manager.start_replay(
            &fx.name,
            vec!["kafka".into()],
            vec![],
            0,
            None,
            EncoderSchemaPolicy::Current,
            false,
            false,
        );
        let watch = async {
            while !pause.borrow_and_update().replay {
                pause.changed().await.unwrap();
            }
            // Quiesce requested, not yet acknowledged: nothing excluded and
            // no durable job (a crash now leaves nothing to resume).
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            assert!(!fx.gate.any_excluded(), "excluded before the quiesce");
            let ctx = fx.manager.replay_ctx_of(&fx.name).unwrap();
            assert!(
                ctx.store().get().await.unwrap().is_none(),
                "a durable job before the quiesce"
            );
            fx._quiesced_tx.send(true).unwrap();
        };
        let (r, ()) = tokio::join!(start, watch);
        r.unwrap();
        // The job exists (its empty range may already be handed off, with
        // the acknowledgement still set).
        let ctx = fx.manager.replay_ctx_of(&fx.name).unwrap();
        assert!(ctx.store().get().await.unwrap().is_some());
        if let Some((c, t)) = fx
            .manager
            .pipelines
            .write()
            .get_mut(&fx.name)
            .unwrap()
            .replay_controller
            .take()
        {
            c.cancel();
            t.abort();
        }
    }

    /// One replay envelope for checkpoint `cp` of the fixture pipeline.
    fn envelope(cp: u8) -> deltaforge_core::replay::ReplayEnvelopePayload {
        use deltaforge_core::replay::*;
        ReplayEnvelopePayload {
            version: REPLAY_ENVELOPE_VERSION,
            pipeline_identity: PipelineIdentity {
                pipeline: "p".into(),
                incarnation: "inc-1".into(),
                source_lineage: None,
            },
            boundary: SourceBoundaryRecord::from_boundary(
                &deltaforge_core::SourceBoundary::checkpoint_only(
                    deltaforge_core::CheckpointMeta::from_vec(vec![cp]),
                ),
            ),
            events: vec![ReplayEventRecord {
                offset: 0,
                event_id: format!("e-{cp}"),
                tx_id: None,
                event: serde_json::json!({ "cp": cp }),
            }],
            schema_binding: SchemaBinding {
                source_tables: vec!["db.t".into()],
                registry_seq_at_capture: None,
            },
        }
    }

    /// Orders single-byte checkpoints by value.
    fn byte_order() -> crate::coordinator::CheckpointOrderFn {
        Arc::new(|a, b| match a.cmp(b) {
            std::cmp::Ordering::Less => CheckpointOrder::Before,
            std::cmp::Ordering::Equal => CheckpointOrder::Equal,
            std::cmp::Ordering::Greater => CheckpointOrder::After,
        })
    }

    /// At a start: recovery is done when nothing is retained, or when the
    /// source and every sink are at or past the newest retained unit;
    /// otherwise (a sink behind it, or no stored checkpoint) it waits.
    #[tokio::test]
    async fn replay_recovery_waits_for_units_read_again() {
        use crate::replay_journal::JournalLog;
        use checkpoints::CheckpointStore;
        let backend: ArcStorageBackend = Arc::new(MemoryStorageBackend::new());
        let identity = deltaforge_core::replay::PipelineIdentity {
            pipeline: "p".into(),
            incarnation: "inc-1".into(),
            source_lineage: None,
        };
        let journal = BackendJournalLog::new(backend, identity);
        let store = checkpoints::MemCheckpointStore::new().unwrap();
        async fn rec(
            j: &BackendJournalLog,
            s: &checkpoints::MemCheckpointStore,
        ) -> Result<crate::coordinator::ReplayRecovery> {
            replay_recovery(j, s, "src", byte_order()).await
        }
        assert!(
            rec(&journal, &store).await.unwrap().caught_up(),
            "empty journal"
        );
        journal.append(&envelope(1)).await.unwrap();
        journal.append(&envelope(3)).await.unwrap();
        assert!(
            !rec(&journal, &store).await.unwrap().caught_up(),
            "no checkpoint"
        );
        store.put_raw("src", &[3]).await.unwrap();
        store.put_raw("src::sink::kafka", &[2]).await.unwrap();
        assert!(
            !rec(&journal, &store).await.unwrap().caught_up(),
            "a sink behind"
        );
        store.put_raw("src::sink::kafka", &[4]).await.unwrap();
        assert!(rec(&journal, &store).await.unwrap().caught_up(), "all past");
        // Another source's checkpoint is not read.
        store.put_raw("src2::sink::kafka", &[0]).await.unwrap();
        assert!(rec(&journal, &store).await.unwrap().caught_up());
        // A later entry at an earlier position (retention and a second
        // restart): the furthest position (5) decides, not the newest (2).
        journal.append(&envelope(5)).await.unwrap();
        journal.append(&envelope(2)).await.unwrap();
        store.put_raw("src", &[4]).await.unwrap();
        store.put_raw("src::sink::kafka", &[4]).await.unwrap();
        let r = rec(&journal, &store).await.unwrap();
        assert!(!r.caught_up(), "sinks at 4 are behind the entry at 5");
        assert!(!r.passes(&[4]) && r.passes(&[5]));
    }

    /// While live ingestion has not passed the units read again after a
    /// restart, a start is refused (no job, no quiesce) and can be retried.
    #[tokio::test]
    async fn a_replay_start_waits_for_recovery() {
        let fx = replay_fixture(Arc::new(MemoryStorageBackend::new())).await;
        fx.manager
            .pipelines
            .write()
            .get_mut(&fx.name)
            .unwrap()
            .replay_ctx
            .as_mut()
            .unwrap()
            .recovery = Arc::new(crate::coordinator::ReplayRecovery::new(
            vec![vec![5]],
            false,
            byte_order(),
        ));
        let r = fx
            .manager
            .start_replay(
                &fx.name,
                vec!["kafka".into()],
                vec![],
                0,
                None,
                EncoderSchemaPolicy::Current,
                false,
                false,
            )
            .await;
        assert!(matches!(r, Err(PipelineAPIError::Conflict(_))), "{r:?}");
        let ctx = fx.manager.replay_ctx_of(&fx.name).unwrap();
        assert!(ctx.store().get().await.unwrap().is_none());
        assert!(!fx.pause_tx.borrow().replay, "no quiesce");
    }

    /// A sink that fails a batch while the start drains (stranded after the
    /// first check) is refused after the quiesce: no job, ingestion resumed.
    #[tokio::test]
    async fn a_sink_stranded_during_the_drain_is_refused() {
        let fx = replay_fixture(Arc::new(MemoryStorageBackend::new())).await;
        let mut pause = fx.pause_tx.subscribe();
        let start = fx.manager.start_replay(
            &fx.name,
            vec!["kafka".into()],
            vec![],
            0,
            None,
            EncoderSchemaPolicy::Current,
            false,
            false,
        );
        let drain = async {
            while !pause.borrow_and_update().replay {
                pause.changed().await.unwrap();
            }
            fx.gate.strand("kafka");
            fx._quiesced_tx.send(true).unwrap();
        };
        let (r, ()) = tokio::join!(start, drain);
        assert!(matches!(r, Err(PipelineAPIError::Conflict(_))), "{r:?}");
        let ctx = fx.manager.replay_ctx_of(&fx.name).unwrap();
        assert!(ctx.store().get().await.unwrap().is_none());
        assert!(!fx.pause_tx.borrow().replay, "resumed");
    }

    /// A sink stranded out of live delivery (after a failed batch or a
    /// failed or cancelled job) cannot be selected: no job, no quiesce.
    #[tokio::test]
    async fn a_stranded_sink_cannot_be_replayed_into() {
        let fx = replay_fixture(Arc::new(MemoryStorageBackend::new())).await;
        fx.gate.strand("kafka");
        let r = fx
            .manager
            .start_replay(
                &fx.name,
                vec!["kafka".into()],
                vec![],
                0,
                None,
                EncoderSchemaPolicy::Current,
                false,
                false,
            )
            .await;
        assert!(matches!(r, Err(PipelineAPIError::Conflict(_))), "{r:?}");
        let ctx = fx.manager.replay_ctx_of(&fx.name).unwrap();
        assert!(ctx.store().get().await.unwrap().is_none());
        assert!(!fx.pause_tx.borrow().replay, "no quiesce");
    }

    /// A start whose request is dropped while it waits for the quiesce (a
    /// client disconnect) still completes: the job is committed and
    /// ingestion resumed, never left paused.
    #[tokio::test]
    async fn a_dropped_start_request_still_completes() {
        let fx = replay_fixture(Arc::new(MemoryStorageBackend::new())).await;
        let mut pause = fx.pause_tx.subscribe();
        {
            let start = fx.manager.start_replay(
                &fx.name,
                vec!["kafka".into()],
                vec![],
                0,
                None,
                EncoderSchemaPolicy::Current,
                false,
                false,
            );
            tokio::select! {
                _ = start => panic!("the start cannot finish unquiesced"),
                _ = async {
                    while !pause.borrow_and_update().replay {
                        pause.changed().await.unwrap();
                    }
                } => {}
            }
            // The request future is dropped here.
        }
        fx._quiesced_tx.send(true).unwrap();
        let deadline =
            tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        let ctx = fx.manager.replay_ctx_of(&fx.name).unwrap();
        while ctx.store().get().await.unwrap().is_none() {
            assert!(tokio::time::Instant::now() < deadline, "start abandoned");
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        if let Some((c, t)) = fx
            .manager
            .pipelines
            .write()
            .get_mut(&fx.name)
            .unwrap()
            .replay_controller
            .take()
        {
            c.cancel();
            t.abort();
        }
    }

    /// A start past the journal head is refused before any job exists or
    /// any sink is excluded from live delivery.
    #[tokio::test]
    async fn a_replay_past_the_journal_head_is_refused() {
        let fx = replay_fixture(Arc::new(MemoryStorageBackend::new())).await;
        let r = fx
            .manager
            .start_replay(
                &fx.name,
                vec!["kafka".into()],
                vec![],
                100,
                None,
                EncoderSchemaPolicy::Current,
                false,
                false,
            )
            .await;
        assert!(matches!(r, Err(PipelineAPIError::BadRequest(_))), "{r:?}");
        let ctx = fx.manager.replay_ctx_of(&fx.name).unwrap();
        assert!(ctx.store().get().await.unwrap().is_none());
        assert!(!fx.gate.any_excluded());
    }

    fn a_job(fx: &ReplayFixture) -> ReplayJob {
        ReplayJob::new(
            "j",
            &fx.name,
            &fx.incarnation,
            vec!["kafka".into()],
            vec![],
            0,
            None,
            EncoderSchemaPolicy::Current,
            false,
            now_ms(),
        )
        .unwrap()
    }

    /// A start invalidated by a concurrent delete (runtime gone before commit) installs no
    /// gate/pin and durably cancels the reserved job.
    #[tokio::test]
    async fn start_loses_to_delete_rolls_back() {
        let fx = replay_fixture(Arc::new(MemoryStorageBackend::new())).await;
        let ctx = fx.manager.replay_ctx_of(&fx.name).unwrap();
        let job = a_job(&fx);
        fx.manager.reserve_replay_job(&ctx, &job).await.unwrap();

        // Delete wins after create, before attachment.
        fx.manager.pipelines.write().remove(&fx.name);

        assert!(
            !fx.manager.commit_replay_job(&ctx, &job),
            "commit must fail"
        );
        fx.manager
            .rollback_replay_job(&ctx, u64::MAX)
            .await
            .unwrap();

        let stored = ctx.store().get().await.unwrap().unwrap();
        assert_eq!(stored.job.phase, ReplayPhase::Cancelled);
        assert!(!fx.gate.any_excluded(), "loser installs no gate");
        assert_eq!(
            fx.pin.load(Ordering::SeqCst),
            u64::MAX,
            "loser installs no pin"
        );
    }

    /// A start invalidated by a stop+restart that keeps the SAME incarnation but mints a new
    /// runtime generation rolls back (the generation check, not incarnation, catches it).
    #[tokio::test]
    async fn start_loses_to_runtime_replacement_rolls_back() {
        let fx = replay_fixture(Arc::new(MemoryStorageBackend::new())).await;
        let ctx = fx.manager.replay_ctx_of(&fx.name).unwrap();
        let job = a_job(&fx);
        fx.manager.reserve_replay_job(&ctx, &job).await.unwrap();

        // Restart wins: same incarnation, but the runtime now carries a NEW generation, as a
        // real respawn (spawn_pipeline mints one) would.
        {
            let mut guard = fx.manager.pipelines.write();
            let rt = guard.get_mut(&fx.name).unwrap();
            let rc = rt.replay_ctx.as_mut().unwrap();
            assert_eq!(
                rc.incarnation, ctx.incarnation,
                "incarnation unchanged"
            );
            rc.generation = "gen-2".into();
        }

        assert!(
            !fx.manager.commit_replay_job(&ctx, &job),
            "generation mismatch must fail commit despite matching incarnation"
        );
        fx.manager
            .rollback_replay_job(&ctx, u64::MAX)
            .await
            .unwrap();
        let stored = ctx.store().get().await.unwrap().unwrap();
        assert_eq!(stored.job.phase, ReplayPhase::Cancelled);
        assert!(!fx.gate.any_excluded());
    }

    /// A start invalidated by a stop (runtime not Running/Paused) rolls back.
    #[tokio::test]
    async fn start_loses_to_stop_rolls_back() {
        let fx = replay_fixture(Arc::new(MemoryStorageBackend::new())).await;
        let ctx = fx.manager.replay_ctx_of(&fx.name).unwrap();
        let job = a_job(&fx);
        fx.manager.reserve_replay_job(&ctx, &job).await.unwrap();

        fx.manager
            .pipelines
            .write()
            .get_mut(&fx.name)
            .unwrap()
            .status = PipelineStatus::Stopped;

        assert!(!fx.manager.commit_replay_job(&ctx, &job));
        fx.manager
            .rollback_replay_job(&ctx, u64::MAX)
            .await
            .unwrap();
        let stored = ctx.store().get().await.unwrap().unwrap();
        assert_eq!(stored.job.phase, ReplayPhase::Cancelled);
        assert!(!fx.gate.any_excluded());
        assert_eq!(fx.pin.load(Ordering::SeqCst), u64::MAX);
    }

    /// If rollback cannot durably persist the cancellation (CAS keeps failing), it returns an
    /// error and LEAVES the reservation pin installed (so retention still protects the range)
    /// and the job active - the caller must not claim "cancelled".
    #[tokio::test]
    async fn rollback_leaves_pin_when_persistence_fails() {
        let backend: ArcStorageBackend = Arc::new(FaultBackend::new(
            Arc::new(MemoryStorageBackend::new()),
            100,
        ));
        let fx = replay_fixture(backend).await;
        let ctx = fx.manager.replay_ctx_of(&fx.name).unwrap();
        let job = a_job(&fx);
        // Pre-install the reservation pin (as start_replay does), then reserve.
        fx.pin.fetch_min(job.pin_seq().unwrap(), Ordering::SeqCst);
        assert_eq!(fx.pin.load(Ordering::SeqCst), 1);
        fx.manager.reserve_replay_job(&ctx, &job).await.unwrap();

        // Runtime replaced -> commit fails.
        fx.manager
            .pipelines
            .write()
            .get_mut(&fx.name)
            .unwrap()
            .replay_ctx
            .as_mut()
            .unwrap()
            .generation = "gen-2".into();
        assert!(!fx.manager.commit_replay_job(&ctx, &job));

        // Rollback cannot persist the cancellation -> Err, pin left installed, job active.
        let err = fx
            .manager
            .rollback_replay_job(&ctx, u64::MAX)
            .await
            .unwrap_err();
        assert!(matches!(err, PipelineAPIError::Failed(_)));
        assert_eq!(
            fx.pin.load(Ordering::SeqCst),
            1,
            "reservation pin stays installed on rollback failure"
        );
        assert!(
            ctx.store().get().await.unwrap().unwrap().job.is_active(),
            "job not cancelled when persistence failed"
        );
    }

    /// Two concurrent starts serialize on the per-runtime lifecycle lock: exactly one wins,
    /// the other is a conflict, and the winner's reservation pin is NOT cleared by the loser.
    #[tokio::test]
    async fn concurrent_starts_preserve_winner_pin() {
        let fx = replay_fixture(Arc::new(MemoryStorageBackend::new())).await;
        ack_next_quiesce(&fx);
        let start = || {
            fx.manager.start_replay(
                &fx.name,
                vec!["kafka".into()],
                vec![],
                0,
                None,
                EncoderSchemaPolicy::Current,
                false,
                false,
            )
        };
        let (a, b) = tokio::join!(start(), start());
        let results = [a, b];
        let oks = results.iter().filter(|r| r.is_ok()).count();
        let conflicts = results
            .iter()
            .filter(|r| matches!(r, Err(PipelineAPIError::Conflict(_))))
            .count();
        // The starts serialize: either the second finds the first active (a
        // conflict) or, the first (empty) job having already finished, it
        // starts the next job; never two active jobs.
        assert_eq!(oks + conflicts, 2, "{results:?}");
        assert!(oks >= 1);
        // While a winner's job is active, the loser never cleared its pin.
        let ctx = fx.manager.replay_ctx_of(&fx.name).unwrap();
        let active = ctx
            .store()
            .get()
            .await
            .unwrap()
            .is_some_and(|s| s.job.is_active());
        if active && conflicts == 1 {
            assert_eq!(
                fx.pin.load(Ordering::SeqCst),
                1,
                "the winning job's reservation pin is retained"
            );
        }
        // Tear down the winner's spawned controller (blocked at handoff quiesce).
        if let Some((c, t)) = fx
            .manager
            .pipelines
            .write()
            .get_mut(&fx.name)
            .unwrap()
            .replay_controller
            .take()
        {
            c.cancel();
            t.abort();
        }
    }

    /// The eligible path installs ownership and attaches the controller.
    #[tokio::test]
    async fn start_commits_when_eligible() {
        let fx = replay_fixture(Arc::new(MemoryStorageBackend::new())).await;
        let ctx = fx.manager.replay_ctx_of(&fx.name).unwrap();
        let job = a_job(&fx);
        fx.manager.reserve_replay_job(&ctx, &job).await.unwrap();

        assert!(fx.manager.commit_replay_job(&ctx, &job));
        assert!(fx.gate.is_excluded("kafka"), "gate installed on commit");
        assert_eq!(fx.pin.load(Ordering::SeqCst), 1, "pin installed on commit");
        {
            let mut guard = fx.manager.pipelines.write();
            let rt = guard.get_mut(&fx.name).unwrap();
            assert!(rt.replay_controller.is_some(), "controller attached");
            // Tear the spawned controller down (it is blocked at handoff quiesce).
            if let Some((c, t)) = rt.replay_controller.take() {
                c.cancel();
                t.abort();
            }
        }
    }

    /// Set up an active job with ownership installed, to drive cancellation tests.
    async fn active_job_with_ownership(fx: &ReplayFixture) {
        let ctx = fx.manager.replay_ctx_of(&fx.name).unwrap();
        ctx.store().create(&a_job(fx)).await.unwrap();
        fx.gate.exclude(["kafka".to_string()]);
        fx.pin.store(5, Ordering::SeqCst);
        fx.pause_tx.send_modify(|s| s.replay = true);
    }

    /// A persistent CAS conflict makes cancel return an error and leaves gate, pin, and the
    /// replay pause installed (durable and runtime state stay in agreement).
    #[tokio::test]
    async fn cancel_fails_closed_on_persistent_cas_conflict() {
        let backend: ArcStorageBackend = Arc::new(FaultBackend::new(
            Arc::new(MemoryStorageBackend::new()),
            100, // fail every cas
        ));
        let fx = replay_fixture(backend).await;
        active_job_with_ownership(&fx).await;

        let err = fx.manager.cancel_replay(&fx.name).await.unwrap_err();
        assert!(err.to_string().contains("could not persist"));
        // Ownership NOT released.
        assert!(fx.gate.is_excluded("kafka"));
        assert_eq!(fx.pin.load(Ordering::SeqCst), 5);
        assert!(fx.pause_tx.borrow().replay);
    }

    /// A transient CAS conflict (one failure then success) still cancels durably and releases
    /// ownership.
    #[tokio::test]
    async fn cancel_recovers_from_transient_cas_conflict() {
        let backend: ArcStorageBackend = Arc::new(FaultBackend::new(
            Arc::new(MemoryStorageBackend::new()),
            1, // fail the first cas, then succeed
        ));
        let fx = replay_fixture(backend).await;
        active_job_with_ownership(&fx).await;

        fx.manager.cancel_replay(&fx.name).await.unwrap();

        let ctx = fx.manager.replay_ctx_of(&fx.name).unwrap();
        let stored = ctx.store().get().await.unwrap().unwrap();
        assert_eq!(stored.job.phase, ReplayPhase::Cancelled);
        assert!(
            !fx.gate.any_excluded(),
            "ownership released after durable cancel"
        );
        assert_eq!(fx.pin.load(Ordering::SeqCst), u64::MAX);
        assert!(!fx.pause_tx.borrow().replay);
    }

    #[test]
    fn merge_values_deep_merges_arrays() {
        let mut base = serde_json::json!({
            "sinks": [
                {"type": "kafka", "config": {"id": "k1", "brokers": "localhost:9092", "topic": "t1"}},
                {"type": "redis", "config": {"id": "r1", "uri": "redis://localhost"}}
            ]
        });
        let patch = serde_json::json!({
            "sinks": [
                {"config": {"client_conf": {"linger.ms": "20"}}}
            ]
        });
        merge_values(&mut base, patch);
        // First sink should have client_conf merged in, keeping type/id/brokers/topic.
        let first = &base["sinks"][0];
        assert_eq!(first["type"], "kafka");
        assert_eq!(first["config"]["id"], "k1");
        assert_eq!(first["config"]["client_conf"]["linger.ms"], "20");
        // Second sink should be untouched.
        assert_eq!(base["sinks"][1]["type"], "redis");
    }

    // ── Recovery operations: lock, quiescence, restart ──────────────────
    mod recovery_ops {
        use super::*;
        use crate::recovery::RecoveryService;
        use rest_api::recovery::{
            ApplyRequest, Caller, PlanRequest, RecoveryController,
        };
        use std::collections::BTreeMap;
        use storage::adapters::incidents::IncidentStore;
        use storage::adapters::recovery::{RecordState, RecoveryStore};

        use crate::recovery::test_support::{NS, TestOp};

        struct Fixture {
            manager: Arc<PipelineManager>,
            service: Arc<RecoveryService>,
            gate: Arc<tokio::sync::Semaphore>,
            entered: Arc<tokio::sync::Notify>,
            backend: ArcStorageBackend,
        }

        async fn fixture(
            backend: ArcStorageBackend,
            permits: usize,
        ) -> Fixture {
            let manager = Arc::new(
                PipelineManager::with_backend(backend.clone())
                    .await
                    .unwrap(),
            );
            let gate = Arc::new(tokio::sync::Semaphore::new(permits));
            let entered = Arc::new(tokio::sync::Notify::new());
            let service = Arc::new(
                RecoveryService::new(Arc::clone(&manager)).with_operation(
                    Arc::new(TestOp::new(
                        Arc::clone(&gate),
                        Arc::clone(&entered),
                    )),
                ),
            );
            Fixture {
                manager,
                service,
                gate,
                entered,
                backend,
            }
        }

        fn register_stopped(f: &Fixture, name: &str) {
            f.manager.pipelines.write().insert(
                name.into(),
                PipelineRuntime::held(
                    sample_spec(name),
                    IncidentStore::new(f.backend.clone(), name),
                ),
            );
        }

        fn plan_req() -> PlanRequest {
            PlanRequest {
                operation: "test-op".into(),
                incident: None,
                args: BTreeMap::new(),
            }
        }

        async fn proof(f: &Fixture, name: &str) -> String {
            f.service.plan(name, plan_req()).await.unwrap()["proof"]
                .as_str()
                .unwrap()
                .to_string()
        }

        fn apply_req(proof: &str) -> ApplyRequest {
            ApplyRequest {
                plan: plan_req(),
                expect_proof: proof.into(),
                actor: "alice".into(),
                reason: "test".into(),
            }
        }

        fn caller() -> Caller {
            Caller {
                origin: "127.0.0.1:1".into(),
                credential: "token",
            }
        }

        fn code(e: &PipelineAPIError) -> String {
            e.to_string()
        }

        #[tokio::test]
        async fn lifecycle_changes_and_a_second_apply_wait_for_an_apply() {
            let f = fixture(Arc::new(MemoryStorageBackend::new()), 0).await;
            register_stopped(&f, "p");
            let p = proof(&f, "p").await;
            let svc = Arc::clone(&f.service);
            let first = {
                let p = p.clone();
                tokio::spawn(async move {
                    svc.apply("p", apply_req(&p), caller()).await
                })
            };
            f.entered.notified().await;
            // In flight: every lifecycle change and another apply refuse.
            let m = &f.manager;
            for (what, r) in [
                (
                    "resume",
                    PipelineController::resume(m.as_ref(), "p").await.err(),
                ),
                (
                    "pause",
                    PipelineController::pause(m.as_ref(), "p").await.err(),
                ),
                (
                    "delete",
                    PipelineController::delete(m.as_ref(), "p").await.err(),
                ),
                (
                    "patch",
                    PipelineController::patch(
                        m.as_ref(),
                        "p",
                        serde_json::json!({}),
                        Default::default(),
                    )
                    .await
                    .err(),
                ),
            ] {
                let e = r.unwrap_or_else(|| panic!("{what} was allowed"));
                assert!(
                    code(&e).contains("recovery_in_progress"),
                    "{what}: {e}"
                );
            }
            let second = f
                .service
                .apply("p", apply_req(&p), caller())
                .await
                .unwrap_err();
            assert_eq!(second.code, "recovery_in_progress");
            let planned = f.service.plan("p", plan_req()).await.unwrap();
            assert_eq!(planned["apply"]["possible"], false);
            assert_eq!(planned["apply"]["blocked_by"], "recovery_in_progress");
            f.gate.add_permits(1);
            let done = first.await.unwrap().unwrap();
            assert_eq!(done["state"], "completed");
            // Released: the lifecycle check passes again.
            let _l = m.lifecycle.lock().await;
            m.refuse_while_recovering("p").await.unwrap();
        }

        #[tokio::test]
        async fn apply_needs_a_quiescent_pipeline_before_anything_is_read() {
            let f = fixture(Arc::new(MemoryStorageBackend::new()), 1).await;
            f.manager
                .pipelines
                .write()
                .insert("p".into(), bare_runtime(sample_spec("p"), None));
            // Even an unreadable recovery record is not reached.
            f.backend
                .slot_create(
                    storage::adapters::recovery::RECOVERY_NS,
                    "p",
                    b"{}",
                )
                .await
                .unwrap();
            let e = f
                .service
                .apply("p", apply_req("x"), caller())
                .await
                .unwrap_err();
            assert_eq!(e.code, "pipeline_not_quiescent");
            let planned = f.service.plan("p", plan_req()).await.unwrap();
            assert_eq!(
                planned["apply"]["blocked_by"],
                "pipeline_not_quiescent"
            );
        }

        #[tokio::test]
        async fn a_changed_state_refuses_the_proof() {
            let f = fixture(Arc::new(MemoryStorageBackend::new()), 1).await;
            register_stopped(&f, "p");
            let p = proof(&f, "p").await;
            f.backend.slot_upsert(NS, "p", b"moved").await.unwrap();
            let e = f
                .service
                .apply("p", apply_req(&p), caller())
                .await
                .unwrap_err();
            assert_eq!(e.code, "proof_mismatch");
            assert_ne!(e.detail.unwrap()["proof"], serde_json::json!(p));
            assert!(
                RecoveryStore::new(f.backend.clone(), "p")
                    .read()
                    .await
                    .unwrap()
                    .is_none()
            );
        }

        #[tokio::test]
        async fn an_unfinished_operation_holds_the_pipeline_across_a_restart() {
            let backend: ArcStorageBackend =
                Arc::new(MemoryStorageBackend::new());
            // The first server crashed inside the write.
            {
                let f = fixture(backend.clone(), 0).await;
                register_stopped(&f, "p");
                let p = proof(&f, "p").await;
                let svc = Arc::clone(&f.service);
                let task = tokio::spawn(async move {
                    svc.apply("p", apply_req(&p), caller()).await
                });
                f.entered.notified().await;
                task.abort();
                let _ = task.await;
            }
            let (_, rec) = RecoveryStore::new(backend.clone(), "p")
                .read()
                .await
                .unwrap()
                .unwrap();
            assert_eq!(rec.state, RecordState::Applying);
            // The restarted server registers it stopped and never starts it.
            let f = fixture(backend.clone(), 1).await;
            let info =
                f.manager.start_pipeline(sample_spec("p")).await.unwrap();
            assert_eq!(info.status, "stopped");
            let got = PipelineController::get(f.manager.as_ref(), "p")
                .await
                .unwrap();
            let held = got.recovery.unwrap();
            assert_eq!(held.state, "recovery_pending");
            assert_eq!(held.proof.as_deref(), Some(rec.proof.as_str()));
            let Err(e) =
                PipelineController::resume(f.manager.as_ref(), "p").await
            else {
                panic!("resume was allowed")
            };
            assert!(code(&e).contains("recovery_pending"), "{e}");
            // Only the same proof resumes it, from the stored plan.
            let other = f
                .service
                .apply("p", apply_req("other"), caller())
                .await
                .unwrap_err();
            assert_eq!(other.code, "recovery_pending");
            let diag = f.service.diagnose("p").await.unwrap();
            assert_eq!(diag["recovery"]["state"], "applying");
            assert!(
                diag["recovery"]["remediation"]
                    .as_str()
                    .unwrap()
                    .contains(&rec.proof)
            );
            let done = f
                .service
                .apply("p", apply_req(&rec.proof), caller())
                .await
                .unwrap();
            assert_eq!(done["state"], "completed");
            assert!(f.manager.recovery_status("p").await.is_none());
            let _l = f.manager.lifecycle.lock().await;
            f.manager.refuse_while_recovering("p").await.unwrap();
        }
    }
}
