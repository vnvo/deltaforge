//! `S3Sink` - the `deltaforge_core::Sink` implementation that plugs the
//! S3/Parquet writer pool into the DeltaForge runtime.
//!
//! Architecture:
//! - Owns the `WriterPool` behind a `tokio::sync::Mutex` (interior mutability
//!   for the `&self` Sink trait contract).
//! - Translates `send_batch` calls into `WriterPool::append_batch`.
//! - Bounds per-batch latency via `send_timeout` (returns `Backpressure` on
//!   timeout); coordinator handles per `required` flag.
//! - Emits metrics for committed files, bytes, open writers, roll reasons,
//!   encoder errors, and put errors.
//! - Graceful shutdown via a cancellation token; on cancel, `WriterPool::abandon_all`
//!   is called to prevent partial files from landing.
//!
//! Error semantics:
//! - Per-row encoder failures are isolated by the pool's slow-path retry
//!   and surface in `BatchResult.dlq_failures` (Phase 2a).
//! - Sink-level failures (object-store unreachable, auth, etc.) bubble up
//!   as `SinkError::Io` / `SinkError::Fatal`.

use std::sync::Arc;

use async_trait::async_trait;
use deltaforge_core::{BatchResult, Event, Sink, SinkError, SinkResult};
use metrics::{counter, gauge};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use super::file_format::{Compression, FileFormat};
use super::jsonl_writer::JsonLinesFormat;
use super::object_writer::build_object_store;
use super::parquet_writer::ParquetFormat;
use super::rolling::RollingConfig;
use super::writer_pool::{
    CommittedFile, SchemaResolver, WriterPool, WriterPoolConfig,
};
use crate::s3::RollReason;
use anyhow::Context as _;

/// How often the background task sweeps for aged/idle writers to roll.
///
/// Time-based rolling (`max_age` / `idle_age`) is only evaluated inside
/// `append_batch`, which the coordinator calls only when events are flowing.
/// Without this timer, once the source goes idle the last open writers are
/// never rolled - their buffers (and uncommitted tail data) linger until the
/// pipeline stops. This background sweep makes idle/age rolling actually fire.
const IDLE_SWEEP_INTERVAL: std::time::Duration =
    std::time::Duration::from_secs(5);

/// `Sink` implementation for S3 + Parquet (or JSONL).
pub struct S3Sink {
    id: String,
    pipeline: String,
    required: bool,
    send_timeout: std::time::Duration,
    pool: Arc<Mutex<WriterPool>>,
    /// The file format needs every column's value in every row.
    complete_rows: bool,
    cancel: CancellationToken,
    /// Background task that periodically rolls aged/idle writers so time-based
    /// rolling works even when the source is idle (no `send_batch` calls).
    /// Aborted on drop.
    sweeper: tokio::task::JoinHandle<()>,
    /// The first TLS failure of the store: later errors are fatal.
    tls: super::tls::TlsWatch,
}

/// Constructor inputs for `S3Sink`. Phase 1g wires these from `S3SinkCfg`.
pub struct S3SinkArgs {
    pub id: String,
    pub pipeline: String,
    pub required: bool,
    pub send_timeout: std::time::Duration,
    pub store: Arc<dyn object_store::ObjectStore>,
    pub format: Arc<dyn FileFormat>,
    pub schema_resolver: SchemaResolver,
    /// Promoted document schemas (typed JSON columns; Parquet only).
    pub documents: Option<super::DocumentResolver>,
    pub pool_cfg: WriterPoolConfig,
    pub cancel: CancellationToken,
    /// The store's TLS watch (`ObjectStoreParams::tls_watch`).
    pub tls: super::tls::TlsWatch,
    /// How often the background task rolls aged/idle writers.
    pub idle_sweep_interval: std::time::Duration,
}

impl S3Sink {
    pub fn new(args: S3SinkArgs) -> Self {
        let S3SinkArgs {
            id,
            pipeline,
            required,
            send_timeout,
            store,
            format,
            schema_resolver,
            documents,
            pool_cfg,
            cancel,
            idle_sweep_interval,
            tls,
        } = args;
        let complete_rows = format.requires_complete_rows();
        let pool = WriterPool::new(store, format, schema_resolver, pool_cfg)
            .with_documents(documents);
        let pool = Arc::new(Mutex::new(pool));
        info!(
            sink = %id,
            pipeline = %pipeline,
            send_timeout_secs = send_timeout.as_secs(),
            idle_sweep_secs = idle_sweep_interval.as_secs(),
            "s3 sink initialized"
        );
        let sweeper = Self::spawn_idle_sweeper(
            Arc::clone(&pool),
            cancel.clone(),
            pipeline.clone(),
            id.clone(),
            idle_sweep_interval,
        );
        Self {
            id,
            pipeline,
            required,
            send_timeout,
            pool,
            complete_rows,
            cancel,
            sweeper,
            tls,
        }
    }

    /// Spawn the background task that periodically rolls aged/idle writers.
    ///
    /// It calls `WriterPool::idle_sweep` on a fixed interval - independent of
    /// `send_batch` - so `max_age` / `idle_age` rolling fires even when the
    /// source is idle. Stops when the pipeline `cancel` token fires or the
    /// task is aborted on drop. The first tick is delayed by one interval so a
    /// freshly-opened writer isn't swept immediately.
    fn spawn_idle_sweeper(
        pool: Arc<Mutex<WriterPool>>,
        cancel: CancellationToken,
        pipeline: String,
        sink: String,
        interval: std::time::Duration,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval_at(
                tokio::time::Instant::now() + interval,
                interval,
            );
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    _ = ticker.tick() => {
                        let mut guard = pool.lock().await;
                        let committed = guard.idle_sweep().await;
                        let open = guard.open_writer_count();
                        drop(guard);
                        if !committed.is_empty() {
                            record_committed(&pipeline, &sink, &committed);
                        }
                        record_writer_gauge(&pipeline, &sink, open);
                    }
                }
            }
        })
    }

    /// Flush all in-flight writers on graceful shutdown. Returns the
    /// committed files for the caller to log/observe.
    pub async fn flush_on_shutdown(&self) -> Vec<CommittedFile> {
        let mut pool = self.pool.lock().await;
        let committed = pool.close_all().await;
        self.observe_committed(&committed);
        gauge!(
            "deltaforge_sink_s3_writer_open",
            "pipeline" => self.pipeline.clone(),
            "sink" => self.id.clone(),
        )
        .set(pool.open_writer_count() as f64);
        committed
    }

    fn observe_committed(&self, committed: &[CommittedFile]) {
        record_committed(&self.pipeline, &self.id, committed);
    }

    fn observe_writer_count(&self, n: usize) {
        record_writer_gauge(&self.pipeline, &self.id, n);
    }

    fn observe_encode_failure(&self, reason: &str) {
        counter!(
            "deltaforge_sink_s3_encode_errors_total",
            "pipeline" => self.pipeline.clone(),
            "sink" => self.id.clone(),
            "reason" => reason.to_string(),
        )
        .increment(1);
    }

    fn observe_put_error(&self, reason: &str) {
        counter!(
            "deltaforge_sink_s3_put_errors_total",
            "pipeline" => self.pipeline.clone(),
            "sink" => self.id.clone(),
            "reason" => reason.to_string(),
        )
        .increment(1);
    }
}

/// Record commit + bytes metrics for a set of rolled files. Free function so
/// both `send_batch` and the background sweeper can call it.
fn record_committed(pipeline: &str, sink: &str, committed: &[CommittedFile]) {
    use deltaforge_core::table_metrics::{for_pipeline, with_table};
    use metrics::Label;
    let tables = for_pipeline(pipeline);
    for c in committed {
        // Qualified as the sources qualify it (`SourceInfo::full_table_name`).
        let table = tables
            .label(&format!("{}.{}", c.partition.namespace, c.partition.table));
        let base = || {
            vec![
                Label::new("pipeline", pipeline.to_string()),
                Label::new("sink", sink.to_string()),
            ]
        };
        let mut files = with_table(base(), table.as_ref());
        files.push(Label::new("reason", roll_label(c.reason)));
        counter!("deltaforge_sink_s3_files_committed_total", files)
            .increment(1);
        counter!(
            "deltaforge_sink_bytes_total",
            with_table(base(), table.as_ref())
        )
        .increment(c.result.bytes_written);
    }
}

/// Set the open-writer gauge. Free function for the same reason.
fn record_writer_gauge(pipeline: &str, sink: &str, n: usize) {
    gauge!(
        "deltaforge_sink_s3_writer_open",
        "pipeline" => pipeline.to_string(),
        "sink" => sink.to_string(),
    )
    .set(n as f64);
}

fn roll_label(reason: RollReason) -> String {
    match reason {
        RollReason::Bytes => "bytes",
        RollReason::Events => "events",
        RollReason::Age => "age",
        RollReason::Idle => "idle",
    }
    .to_string()
}

#[async_trait]
impl Sink for S3Sink {
    fn requires_complete_rows(&self) -> bool {
        self.complete_rows
    }

    /// Close and upload every open file (the weaker durability this mode
    /// declares otherwise acknowledges buffered rows); with nothing buffered,
    /// acknowledge without an object. A file that fails to close is
    /// abandoned by the pool, so the barrier refuses unless every open
    /// writer committed one.
    async fn barrier(
        &self,
        _kind: &deltaforge_core::BarrierKind,
        _ctx: &deltaforge_core::SinkBatchContext,
    ) -> SinkResult<()> {
        let result: SinkResult<()> = async {
            let mut pool = self.pool.lock().await;
            let open = pool.open_writer_count();
            let committed = pool.close_all().await;
            self.observe_committed(&committed);
            if committed.len() == open {
                Ok(())
            } else {
                Err(SinkError::Backpressure {
                details: format!(
                    "{} of {open} open files failed to close at a checkpoint \
                     barrier",
                    open - committed.len()
                )
                .into(),
            })
            }
        }
        .await;
        self.tls.gate(result)
    }

    fn id(&self) -> &str {
        &self.id
    }

    fn required(&self) -> bool {
        self.required
    }

    async fn send(&self, event: &Event) -> SinkResult<()> {
        let single = [event.clone()];
        self.send_batch(&single).await.map(|_| ())
    }

    async fn send_batch(&self, events: &[Event]) -> SinkResult<BatchResult> {
        let result: SinkResult<BatchResult> = async {
        // Cancellation: bail before doing any work so the coordinator can
        // hand events off to a replay.
        if self.cancel.is_cancelled() {
            return Err(SinkError::Fatal {
                details: "pipeline cancelled".into(),
            });
        }

        let mut pool = self.pool.lock().await;
        // Wrap the entire append in a per-batch timeout. If a writer's
        // multipart upload (or any pool-internal close) is stuck, this
        // bounds the worst-case wait the coordinator sees. On timeout we
        // surface SinkError::Backpressure - the coordinator routes per
        // `required` (block or log+continue).
        let append =
            tokio::time::timeout(self.send_timeout, pool.append_batch(events))
                .await;
        let outcome = match append {
            Err(_elapsed) => {
                self.observe_put_error("timeout");
                return Err(SinkError::Backpressure {
                    details: format!(
                        "S3 send_batch exceeded {}s timeout",
                        self.send_timeout.as_secs()
                    )
                    .into(),
                });
            }
            Ok(Ok(outcome)) => outcome,
            Ok(Err(e)) => {
                // Batch-level failure (object store unreachable, auth,
                // etc.) - the pool returns a top-level error for these
                // (per-row encoder errors are isolated into `outcome.failed`
                // and don't reach this arm).
                let msg = format!("{e:#}");
                self.observe_put_error("object_store");
                return Err(SinkError::Io(std::io::Error::other(msg)));
            }
        };

        self.observe_committed(&outcome.committed);
        self.observe_writer_count(pool.open_writer_count());

        // Per-row DLQ: surface each isolated failure as
        // SinkError::Serialization at its original batch index. The
        // coordinator routes these to the DLQ writer.
        let dlq_failures: Vec<(usize, SinkError)> = outcome
            .failed
            .into_iter()
            .map(|(idx, err)| {
                self.observe_encode_failure("per_row");
                // A value its column cannot hold is a
                // `sink_conversion_failed` incident, as in every typed sink.
                let err = match err
                    .downcast::<deltaforge_core::encoding::EncodingError>()
                {
                    Ok(
                        enc @ deltaforge_core::encoding::EncodingError::Conversion(
                            _,
                        ),
                    ) => enc.into_sink_error_for(&self.id),
                    Ok(other) => SinkError::Serialization {
                        details: other.to_string().into(),
                    },
                    Err(err) => SinkError::Serialization {
                        details: format!("{err:#}").into(),
                    },
                };
                (idx, err)
            })
            .collect();

        Ok(BatchResult { dlq_failures })
    }
        .await;
        self.tls.gate(result)
    }
}

impl Drop for S3Sink {
    fn drop(&mut self) {
        // Stop the background sweeper so it doesn't outlive the sink (it holds
        // an Arc clone of the pool).
        self.sweeper.abort();
        // If the sink is dropped without `flush_on_shutdown`, abandon all
        // in-progress writers so no partial files appear at the destination.
        // The Mutex::try_lock here is best-effort: in a panicking task the
        // lock may be poisoned, which is fine because we drop everything.
        if let Ok(mut pool) = self.pool.try_lock() {
            let n = pool.abandon_all();
            if n > 0 {
                warn!(
                    sink = %self.id,
                    pipeline = %self.pipeline,
                    abandoned = n,
                    "s3 sink dropped without flush - abandoning open writers"
                );
            }
        }
    }
}

// =============================================================================
// Builder - wire up an S3Sink from a config struct
// =============================================================================

/// Build an `S3Sink` from an `S3SinkCfg` plus an optional schema resolver.
///
/// If `schema_resolver` is `None`, a fallback "envelope-only" resolver is
/// used (only meta columns; no user data preserved). Production deployments
/// must supply a resolver derived from source DDL - see the runner's
/// `build_arrow_schema_resolver` for the canonical adapter.
pub fn build_s3_sink(
    cfg: &deltaforge_config::S3SinkCfg,
    cancel: CancellationToken,
    pipeline: &str,
    schema_resolver: Option<SchemaResolver>,
    documents: Option<super::DocumentResolver>,
    creds: &crate::ResolvedSinkCreds,
) -> anyhow::Result<S3Sink> {
    use deltaforge_config::{S3Compression as C, S3FileFormat as F};

    // Fail closed: the legacy rolling builder never silently serves a durable_v2
    // config. Durable sinks are constructed via `build_durable_s3_sink` (async,
    // with an injected comparator) from the runner.
    if cfg.durability == deltaforge_config::S3Durability::DurableV2 {
        anyhow::bail!(
            "S3 sink '{}' selects durable_v2; it must be built via the durable \
             path (build_durable_s3_sink), not the legacy rolling builder",
            cfg.id
        );
    }

    // Reaching here means `durability: legacy_rolling` was chosen EXPLICITLY (the
    // default is durable_v2). It is a non-durable, acknowledged rollback/compat mode:
    // acknowledged data can be lost before a size/age roll. Emit a prominent startup
    // warning AND the machine-readable `s3_non_durable_ack_mode` metric (set to 1) so
    // operators/tooling can alert on it, and note it is excluded from the durability
    // guarantees.
    tracing::warn!(
        sink_id = %cfg.id,
        pipeline = %pipeline,
        s3_non_durable_ack_mode = true,
        "S3 sink '{}' is running in legacy_rolling (NON-DURABLE) mode: acknowledged \
         data can be lost before a roll. This is an explicit rollback/compat mode \
         excluded from the durability guarantees; set durability: durable_v2 (the \
         default) for crash-durable acknowledgements.",
        cfg.id
    );
    // 1 = this sink acknowledges non-durably. Durable sinks report 0 (see
    // `build_durable_s3_sink`), so `deltaforge_sink_s3_non_durable_ack_mode == 1`
    // is a direct alerting condition.
    gauge!(
        "deltaforge_sink_s3_non_durable_ack_mode",
        "pipeline" => pipeline.to_string(),
        "sink" => cfg.id.clone(),
    )
    .set(1.0);

    // Build object store from config + resolved credential references.
    let params = super::object_writer::s3_object_store_params(cfg, creds)?;
    let store = build_object_store(&params).context("build S3 object store")?;

    // File format + compression.
    let compression = match cfg.compression {
        C::None => Compression::None,
        C::Snappy => Compression::Snappy,
        C::Gzip => Compression::Gzip,
        C::Zstd => Compression::Zstd,
    };
    let format: Arc<dyn FileFormat> = match cfg.format {
        F::Parquet => Arc::new(ParquetFormat::new(compression)),
        F::Jsonl => Arc::new(JsonLinesFormat::new(compression)),
    };

    // Pool config (rolling thresholds).
    let pool_cfg = WriterPoolConfig {
        prefix: cfg.prefix.clone(),
        rolling: RollingConfig {
            max_bytes: cfg.file_roll.max_bytes,
            max_events: cfg.file_roll.max_events,
            max_age: std::time::Duration::from_secs(cfg.file_roll.max_age_secs),
            idle_age: std::time::Duration::from_secs(
                cfg.file_roll.idle_age_secs,
            ),
        },
    };

    // Schema resolver: use the caller-provided one or fall back to
    // envelope-only (no user data columns; meta cols only).
    let resolver = schema_resolver.unwrap_or_else(fallback_envelope_resolver);

    Ok(S3Sink::new(S3SinkArgs {
        id: cfg.id.clone(),
        pipeline: pipeline.to_string(),
        required: cfg.required.unwrap_or(true),
        send_timeout: std::time::Duration::from_secs(
            cfg.send_timeout_secs.into(),
        ),
        store,
        format,
        schema_resolver: resolver,
        // Typed document columns exist in Parquet only.
        documents: documents.filter(|_| cfg.format == F::Parquet),
        pool_cfg,
        cancel,
        idle_sweep_interval: IDLE_SWEEP_INTERVAL,
        tls: params.tls_watch.clone(),
    }))
}

/// Fallback schema resolver used when no DDL-derived resolver is supplied.
/// Produces a schema containing only the envelope meta columns; user data
/// is *not* preserved. Logged as a warning so operators notice.
pub(crate) fn fallback_envelope_resolver() -> SchemaResolver {
    use deltaforge_core::encoding::arrow_schema::{
        Connector, build_envelope_arrow_schema_arc,
    };
    use deltaforge_core::encoding::avro_types::TypeConversionOpts;

    warn!(
        "S3 sink starting without a schema resolver - only envelope-meta \
         columns are defined, so a row with columns fails to encode (it is \
         never dropped). Wire a DDL-derived resolver from the runner for \
         production use."
    );
    Arc::new(move |_| {
        // Empty columns slice → only meta (and extension) columns.
        build_envelope_arrow_schema_arc(
            Connector::Mysql,
            &[],
            &TypeConversionOpts::default(),
        )
        .map_err(|e| anyhow::anyhow!(e))
    })
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use crate::s3::file_format::Compression;
    use crate::s3::object_writer::{ObjectStoreParams, build_object_store};
    use crate::s3::parquet_writer::ParquetFormat;
    use crate::s3::rolling::RollingConfig;
    use deltaforge_core::encoding::arrow_schema::{
        Connector, build_envelope_arrow_schema,
    };
    use deltaforge_core::encoding::avro_types::{
        ColumnDesc, TypeConversionOpts,
    };
    use deltaforge_core::{Event, Op, SourceInfo, SourcePosition};
    use serde_json::json;

    fn col(name: &str, data_type: &str) -> ColumnDesc {
        ColumnDesc {
            name: name.into(),
            data_type: data_type.into(),
            column_type: data_type.into(),
            nullable: true,
            precision: None,
            scale: None,
            unsigned: false,
            is_array: false,
            element_type: None,
        }
    }

    fn event_with(table: &str, after: serde_json::Value) -> Event {
        let ts_ms = chrono::NaiveDate::from_ymd_opt(2026, 5, 19)
            .unwrap()
            .and_hms_opt(12, 0, 0)
            .unwrap()
            .and_utc()
            .timestamp_millis();
        Event {
            before: None,
            after: Some(deltaforge_core::canonical::fixture::row(after)),
            source: SourceInfo {
                version: "1".into(),
                connector: "mysql".into(),
                name: "t".into(),
                ts_ms,
                db: "shop".into(),
                schema: None,
                table: table.into(),
                snapshot: None,
                position: SourcePosition::default(),
            },
            op: Op::Create,
            ts_ms,
            transaction: None,
            type_mapping: deltaforge_core::TypeMapping::V2,
            event_id: None,
            tenant_id: None,
            schema_version: None,
            schema_sequence: None,
            ddl: None,
            trace_id: None,
            tags: None,
            synthetic: None,
            routing: None,
            tx_end: false,
            boundary: None,
            size_bytes: 0,

            received_at_ms: ts_ms,
        }
    }

    async fn build_sink(
        tmp: &std::path::Path,
        rolling: RollingConfig,
    ) -> S3Sink {
        // Default: disable the background sweep (very long interval) so it
        // never interferes with tests that assert on writers staying open.
        build_sink_with_sweep(
            tmp,
            rolling,
            std::time::Duration::from_secs(3600),
        )
        .await
    }

    async fn build_sink_with_sweep(
        tmp: &std::path::Path,
        rolling: RollingConfig,
        idle_sweep_interval: std::time::Duration,
    ) -> S3Sink {
        let params =
            ObjectStoreParams::local(tmp.to_string_lossy().to_string());
        let store = build_object_store(&params).unwrap();
        let cols = [col("id", "bigint")];
        let schema = Arc::new(
            build_envelope_arrow_schema(
                Connector::Mysql,
                &cols,
                &TypeConversionOpts::default(),
            )
            .unwrap(),
        );
        let format: Arc<dyn FileFormat> =
            Arc::new(ParquetFormat::new(Compression::Snappy));
        let schema_resolver: SchemaResolver =
            Arc::new(move |_| Ok(schema.clone()));
        S3Sink::new(S3SinkArgs {
            tls: Default::default(),
            id: "test-s3".into(),
            pipeline: "test-pipeline".into(),
            required: true,
            send_timeout: std::time::Duration::from_secs(30),
            store,
            format,
            schema_resolver,
            documents: None,
            pool_cfg: WriterPoolConfig {
                prefix: "out".into(),
                rolling,
            },
            cancel: CancellationToken::new(),
            idle_sweep_interval,
        })
    }

    #[tokio::test]
    async fn send_batch_writes_and_rolls() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let sink = build_sink(
            tmp.path(),
            RollingConfig {
                max_events: 3,
                ..Default::default()
            },
        )
        .await;

        let events = vec![
            event_with("orders", json!({"id": 1})),
            event_with("orders", json!({"id": 2})),
            event_with("orders", json!({"id": 3})),
        ];
        let result = sink.send_batch(&events).await.unwrap();
        // No per-row DLQ failures in Phase 1f.
        assert!(result.dlq_failures.is_empty());

        // Flush on shutdown to verify there's nothing left open.
        let _ = sink.flush_on_shutdown().await;
        Ok(())
    }

    /// The barrier closes every open file (nothing stays buffered behind an
    /// acknowledged barrier); with nothing open it acknowledges without an
    /// object.
    #[tokio::test]
    async fn the_barrier_closes_every_buffered_file() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let sink = build_sink(tmp.path(), RollingConfig::default()).await;
        let ctx = deltaforge_core::SinkBatchContext {
            checkpoint: deltaforge_core::CheckpointMeta::from_vec(
                b"cp".to_vec(),
            ),
            durable_watermark: None,
            batch_id: None,
            piece: None,
            job: None,
        };
        let files = |dir: &std::path::Path| {
            walk(dir).into_iter().filter(|p| p.is_file()).count()
        };
        sink.barrier(&deltaforge_core::BarrierKind::Terminal, &ctx)
            .await?;
        assert_eq!(files(tmp.path()), 0, "no object for an empty barrier");

        sink.send_batch(&[
            event_with("orders", json!({"id": 1})),
            event_with("orders", json!({"id": 2})),
        ])
        .await?;
        assert_eq!(sink.pool.lock().await.open_writer_count(), 1);
        sink.barrier(&deltaforge_core::BarrierKind::Terminal, &ctx)
            .await?;
        assert_eq!(sink.pool.lock().await.open_writer_count(), 0);
        assert_eq!(files(tmp.path()), 1, "the buffered rows are in a file");
        Ok(())
    }

    fn walk(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
        let mut out = Vec::new();
        for e in std::fs::read_dir(dir).into_iter().flatten().flatten() {
            let p = e.path();
            if p.is_dir() {
                out.extend(walk(&p));
            } else {
                out.push(p);
            }
        }
        out
    }

    #[tokio::test]
    async fn send_batch_after_cancel_returns_fatal() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let sink = build_sink(tmp.path(), RollingConfig::default()).await;
        sink.cancel.cancel();
        let events = vec![event_with("orders", json!({"id": 1}))];
        let err = sink.send_batch(&events).await.unwrap_err();
        match err {
            SinkError::Fatal { details } => {
                assert!(details.contains("cancelled"));
            }
            other => panic!("expected Fatal, got {other:?}"),
        }
        Ok(())
    }

    #[tokio::test]
    async fn send_single_event_via_send() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let sink = build_sink(
            tmp.path(),
            RollingConfig {
                max_events: 1,
                ..Default::default()
            },
        )
        .await;
        sink.send(&event_with("orders", json!({"id": 7})))
            .await
            .unwrap();
        Ok(())
    }

    #[tokio::test]
    async fn flush_on_shutdown_drains_open_writers() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let sink = build_sink(tmp.path(), RollingConfig::default()).await;
        // Send 10 events; no rolling threshold hit, so writer stays open.
        let events: Vec<_> = (0..10)
            .map(|i| event_with("orders", json!({"id": i})))
            .collect();
        sink.send_batch(&events).await.unwrap();

        let committed = sink.flush_on_shutdown().await;
        assert_eq!(committed.len(), 1, "single writer flushed on shutdown");
        assert_eq!(committed[0].result.rows_written, 10);
        Ok(())
    }

    #[tokio::test]
    async fn idle_writer_rolls_via_background_sweep() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        // idle_age tiny + a fast sweep interval; the size/count/age thresholds
        // are huge, so ONLY the idle sweep can roll the writer.
        let sink = build_sink_with_sweep(
            tmp.path(),
            RollingConfig {
                max_bytes: 1 << 30,
                max_events: 1_000_000,
                max_age: std::time::Duration::from_secs(3600),
                idle_age: std::time::Duration::from_millis(50),
            },
            std::time::Duration::from_millis(50),
        )
        .await;

        // One event opens a writer that hits no size/count/age threshold, so
        // without an idle sweep it would stay open forever (the bug this fixes).
        sink.send_batch(&[event_with("orders", json!({"id": 1}))])
            .await
            .unwrap();

        // Wait for the background sweeper to see the writer go idle and roll it
        // - with NO further send_batch call.
        tokio::time::sleep(std::time::Duration::from_millis(400)).await;

        // The writer must already be closed by the sweep, so flush finds
        // nothing open. Before this fix, flush would return the stranded writer.
        let committed = sink.flush_on_shutdown().await;
        assert!(
            committed.is_empty(),
            "background idle sweep should have rolled the idle writer, \
             but flush still found {} open",
            committed.len()
        );
        Ok(())
    }

    #[tokio::test]
    async fn encoding_failure_isolated_as_per_row_dlq() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let sink = build_sink(tmp.path(), RollingConfig::default()).await;
        // `id` declared bigint; a text value is never parsed into an
        // integer, so it must trip the encoder for that row.
        let bad = event_with("orders", json!({"id": "not-a-number"}));
        let result = sink.send_batch(&[bad]).await.unwrap();
        // Phase 2: the batch returns Ok with one DLQ failure isolated.
        assert_eq!(result.dlq_failures.len(), 1);
        assert_eq!(result.dlq_failures[0].0, 0);
        assert_eq!(
            result.dlq_failures[0].1.draft().map(|d| d.reason_code),
            Some(deltaforge_core::incident::ReasonCode::SinkConversionFailed)
        );
        match result.dlq_failures[0].1.root() {
            SinkError::Serialization { details } => {
                // The column and the reason, never the value.
                assert!(
                    details.contains("after.id"),
                    "expected encoder details, got: {details}"
                );
                assert!(
                    !details.contains("not-a-number"),
                    "the value must not leak into the error: {details}"
                );
            }
            other => panic!("expected Serialization, got {other:?}"),
        }
        Ok(())
    }

    #[tokio::test]
    async fn mixed_batch_isolates_only_bad_row() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let sink = build_sink(
            tmp.path(),
            // Force a roll so we can inspect the committed file's row count.
            RollingConfig {
                max_events: 1_000_000,
                ..Default::default()
            },
        )
        .await;

        // 4 events in one batch: indices 0, 1, 3 are good, index 2 is bad.
        let events = vec![
            event_with("orders", json!({"id": 100})),
            event_with("orders", json!({"id": 200})),
            event_with("orders", json!({"id": "broken"})),
            event_with("orders", json!({"id": 300})),
        ];
        let result = sink.send_batch(&events).await.unwrap();
        assert_eq!(
            result.dlq_failures.len(),
            1,
            "exactly one bad row should be isolated"
        );
        assert_eq!(result.dlq_failures[0].0, 2, "index of the bad row");

        // The 3 good rows should have landed; flush to verify.
        let committed = sink.flush_on_shutdown().await;
        assert_eq!(committed.len(), 1, "single rolled file");
        assert_eq!(
            committed[0].result.rows_written, 3,
            "exactly the 3 good rows written; bad row was isolated"
        );
        Ok(())
    }

    #[tokio::test]
    async fn all_bad_rows_produce_full_dlq_no_committed_file()
    -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let sink = build_sink(
            tmp.path(),
            RollingConfig {
                max_events: 100,
                ..Default::default()
            },
        )
        .await;

        let events = vec![
            event_with("orders", json!({"id": "broken-1"})),
            event_with("orders", json!({"id": "broken-2"})),
        ];
        let result = sink.send_batch(&events).await.unwrap();
        assert_eq!(result.dlq_failures.len(), 2);
        // No commit yet (no roll), but the writer was opened (even if it
        // received zero events). flush_on_shutdown handles the empty case.
        let committed = sink.flush_on_shutdown().await;
        // Either 0 (writer was never opened because all events failed before
        // any good row) or 1 (writer opened but zero rows written). Both
        // are atomicity-safe - readers see no bad data.
        for c in &committed {
            assert_eq!(
                c.result.rows_written, 0,
                "no rows written for all-bad batch"
            );
        }
        Ok(())
    }

    #[test]
    fn roll_label_maps_each_reason() {
        assert_eq!(roll_label(RollReason::Bytes), "bytes");
        assert_eq!(roll_label(RollReason::Events), "events");
        assert_eq!(roll_label(RollReason::Age), "age");
        assert_eq!(roll_label(RollReason::Idle), "idle");
    }

    /// Slow FileFormat: every operation sleeps long enough to trip the
    /// sink's send_timeout. Used to verify the timeout fires.
    struct SlowFormat;

    #[async_trait::async_trait]
    impl FileFormat for SlowFormat {
        fn extension(&self) -> &'static str {
            "slow"
        }
        fn content_type(&self) -> &'static str {
            "application/octet-stream"
        }
        fn label(&self) -> &'static str {
            "slow"
        }
        async fn open_writer(
            &self,
            _store: Arc<dyn object_store::ObjectStore>,
            _path: object_store::path::Path,
            _schema: Arc<arrow_schema::Schema>,
        ) -> anyhow::Result<Box<dyn crate::s3::FileWriter + Send>> {
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            anyhow::bail!("slow format unreachable");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn send_batch_times_out_on_slow_sink() -> anyhow::Result<()> {
        use crate::s3::object_writer::{ObjectStoreParams, build_object_store};
        use deltaforge_core::encoding::arrow_schema::{
            Connector, build_envelope_arrow_schema,
        };
        use deltaforge_core::encoding::avro_types::TypeConversionOpts;

        let tmp = tempfile::tempdir()?;
        let params =
            ObjectStoreParams::local(tmp.path().to_string_lossy().to_string());
        let store = build_object_store(&params).unwrap();
        let cols = [col("id", "bigint")];
        let schema = Arc::new(
            build_envelope_arrow_schema(
                Connector::Mysql,
                &cols,
                &TypeConversionOpts::default(),
            )
            .unwrap(),
        );
        let format: Arc<dyn FileFormat> = Arc::new(SlowFormat);
        let schema_resolver: SchemaResolver =
            Arc::new(move |_| Ok(schema.clone()));
        let sink = S3Sink::new(S3SinkArgs {
            tls: Default::default(),
            id: "slow-s3".into(),
            pipeline: "test".into(),
            required: true,
            // Very short timeout so the test runs fast.
            send_timeout: std::time::Duration::from_millis(100),
            store,
            format,
            schema_resolver,
            documents: None,
            pool_cfg: WriterPoolConfig::default(),
            cancel: CancellationToken::new(),
            idle_sweep_interval: std::time::Duration::from_secs(3600),
        });
        let err = sink
            .send_batch(&[event_with("orders", json!({"id": 1}))])
            .await
            .unwrap_err();
        match err {
            SinkError::Backpressure { details } => {
                assert!(
                    details.contains("timeout"),
                    "expected timeout message, got: {details}"
                );
            }
            other => panic!("expected Backpressure, got {other:?}"),
        }
        Ok(())
    }

    fn legacy_cfg(id: &str, local_path: &str) -> deltaforge_config::S3SinkCfg {
        deltaforge_config::S3SinkCfg {
            tls: None,
            id: id.into(),
            bucket: local_path.into(),
            prefix: "out".into(),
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
            durability: deltaforge_config::S3Durability::LegacyRolling,
            filter: None,
        }
    }

    fn gauge_value(
        snap: &metrics_util::debugging::Snapshotter,
        name: &str,
    ) -> Option<f64> {
        use metrics_util::debugging::DebugValue;
        snap.snapshot()
            .into_vec()
            .into_iter()
            .find_map(|(ck, _, _, v)| match v {
                DebugValue::Gauge(g) if ck.key().name() == name => {
                    Some(g.into_inner())
                }
                _ => None,
            })
    }

    // Explicit legacy_rolling MUST emit the operational metric
    // `deltaforge_sink_s3_non_durable_ack_mode == 1` (not only a log field), so
    // operators can alert on a sink acknowledging non-durably.
    #[test]
    fn legacy_rolling_reports_non_durable_ack_metric() {
        let tmp = tempfile::tempdir().unwrap();
        let cfg = legacy_cfg("legacy-s3", &tmp.path().to_string_lossy());

        // build_s3_sink spawns an idle-sweep task, so a runtime must be in scope;
        // the metric itself is emitted synchronously on this thread, where the
        // local recorder is installed.
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let _guard = rt.enter();

        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let snap = recorder.snapshotter();
        metrics::with_local_recorder(&recorder, || {
            build_s3_sink(
                &cfg,
                CancellationToken::new(),
                "test-pipeline",
                None,
                None,
                &crate::ResolvedSinkCreds::default(),
            )
            .expect("legacy S3 sink builds");
        });

        assert_eq!(
            gauge_value(&snap, "deltaforge_sink_s3_non_durable_ack_mode"),
            Some(1.0),
            "legacy_rolling must report non-durable ack mode = 1"
        );
    }

    /// The files-committed and bytes counters' label sets for two files of
    /// same-named tables in two schemas, recorded under `pipeline`.
    fn committed_labels(
        pipeline: &str,
    ) -> Vec<(String, Vec<(String, String)>)> {
        use metrics_util::debugging::DebuggingRecorder;
        let file = |namespace: &str| CommittedFile {
            partition: crate::s3::router::PartitionKey {
                database: namespace.into(),
                namespace: namespace.into(),
                table: "orders".into(),
                type_mapping: deltaforge_core::TypeMapping::V2,
                documents: crate::s3::router::Documents::default(),
                table_version: None,
                year: 2026,
                month: 10,
                day: 7,
            },
            path: format!("{namespace}/orders.parquet"),
            result: crate::s3::file_format::WriteResult {
                rows_written: 1,
                bytes_written: 10,
            },
            reason: crate::s3::rolling::RollReason::Events,
        };
        let rec = DebuggingRecorder::new();
        metrics::with_local_recorder(&rec, || {
            record_committed(pipeline, "s3", &[file("east"), file("west")]);
        });
        let mut out: Vec<_> = rec
            .snapshotter()
            .snapshot()
            .into_vec()
            .into_iter()
            .map(|(k, ..)| {
                let mut labels: Vec<_> = k
                    .key()
                    .labels()
                    .map(|l| (l.key().to_string(), l.value().to_string()))
                    .collect();
                labels.sort();
                (k.key().name().to_string(), labels)
            })
            .collect();
        out.sort();
        out
    }

    #[test]
    fn committed_metrics_carry_no_table_by_default() {
        let series = committed_labels("s3-labels-off");
        assert_eq!(series.len(), 2, "one series per metric: {series:?}");
        for (name, labels) in series {
            assert!(
                labels
                    .iter()
                    .all(|(k, _)| k != "table" && k != "table_scope"),
                "{name}: {labels:?}"
            );
        }
    }

    #[test]
    fn committed_metrics_qualify_tables_when_enabled() {
        use deltaforge_core::table_metrics::{
            PerTablePolicy, register, unregister,
        };
        let pipeline = "s3-labels-on";
        let _registered = register(
            pipeline,
            Some(PerTablePolicy {
                max_tables: 10,
                lag_idle: std::time::Duration::from_secs(300),
            }),
        )
        .unwrap();
        let series = committed_labels(pipeline);
        unregister(pipeline);
        let tables: std::collections::BTreeSet<_> = series
            .iter()
            .flat_map(|(_, l)| l.iter().filter(|(k, _)| k == "table"))
            .map(|(_, v)| v.clone())
            .collect();
        assert_eq!(
            tables,
            ["east.orders".to_string(), "west.orders".to_string()].into(),
            "same-named tables in two schemas stay distinct"
        );
    }
}
