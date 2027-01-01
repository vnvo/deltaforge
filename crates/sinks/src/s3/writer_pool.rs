//! Multi-partition writer pool.
//!
//! Holds one in-progress `FileWriter` per active `PartitionKey`. On each
//! batch:
//! 1. Group events by partition.
//! 2. Append each group to its writer (creating one on first event).
//! 3. Sweep all writers: close + upload any that crossed a rolling threshold.
//! 4. Idle sweep: close writers whose `last_event_at` is older than `idle_age`.
//!
//! Concurrency: per-partition writers are independent, so close+upload runs
//! in parallel across partitions via `join_all`.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context, Result};
use arrow_schema::Schema;
use deltaforge_core::Event;
use futures::future::join_all;
use object_store::{ObjectStore, path::Path};
use tracing::{debug, warn};
use ulid::Ulid;

use super::encoder::RowEncodeError;
use super::file_format::{FileFormat, FileWriter, WriteResult};
use super::partition_for;
use super::rolling::{RollReason, RollingConfig, should_roll};
use super::router::PartitionKey;

/// A single closed file ready to be reported to metrics / coordinator.
#[derive(Debug, Clone)]
pub struct CommittedFile {
    pub partition: PartitionKey,
    pub path: String,
    pub result: WriteResult,
    pub reason: RollReason,
}

/// Result of an `append_batch` call.
///
/// `committed` is the list of files that rolled and uploaded during this call.
/// `failed` is `(index_in_input_events, error)` for events that could not be
/// encoded by their target format — these should be routed to the DLQ by the
/// caller (typically `S3Sink` mapping them into `BatchResult.dlq_failures`).
///
/// A batch-level error (the outer `Result::Err`) means the whole batch failed
/// in a way unrelated to per-event encoding (object store unreachable, etc.).
#[derive(Debug, Default)]
pub struct AppendOutcome {
    pub committed: Vec<CommittedFile>,
    pub failed: Vec<(usize, anyhow::Error)>,
}

/// Returns true if an error from `FileWriter::append` is an encoding-side
/// failure (per-row recoverable, marked [`RowEncodeError`]) rather than an
/// object-store failure (batch-level fatal). Used to gate the per-row DLQ
/// retry path.
fn is_encoder_error(err: &anyhow::Error) -> bool {
    err.downcast_ref::<RowEncodeError>().is_some()
}

/// One row in the pool — an open writer plus its lifecycle metadata.
struct ActiveWriter {
    writer: Box<dyn FileWriter + Send>,
    path: Path,
    opened_at: Instant,
    last_event_at: Instant,
}

/// Pool configuration. `prefix` is prepended to the Hive partition path:
/// `{prefix}/table=X/year=Y/month=MM/day=DD/<ulid>.<ext>`.
#[derive(Debug, Clone, Default)]
pub struct WriterPoolConfig {
    pub prefix: String,
    pub rolling: RollingConfig,
}

/// Resolves the Arrow schema for a given partition. Called once per new
/// partition writer. Implementations typically derive the schema from
/// source DDL via `deltaforge_core::encoding::arrow_schema`.
pub type SchemaResolver =
    Arc<dyn Fn(&PartitionKey) -> Result<Arc<Schema>> + Send + Sync>;

/// The promoted document schemas of the pipeline (typed JSON columns in
/// Parquet): each event's versions become part of its partition key, so a
/// file holds one set of versions and its schema has their typed columns.
pub type DocumentResolver =
    Arc<dyn deltaforge_core::doc_schema::DocumentSchemas>;

/// Multi-partition writer pool. Single-owner: not `Sync`. Wrap in a `Mutex`
/// or own from a single task if shared.
pub struct WriterPool {
    store: Arc<dyn ObjectStore>,
    format: Arc<dyn FileFormat>,
    schema_resolver: SchemaResolver,
    documents: Option<DocumentResolver>,
    cfg: WriterPoolConfig,
    writers: HashMap<PartitionKey, ActiveWriter>,
}

impl WriterPool {
    pub fn new(
        store: Arc<dyn ObjectStore>,
        format: Arc<dyn FileFormat>,
        schema_resolver: SchemaResolver,
        cfg: WriterPoolConfig,
    ) -> Self {
        Self {
            store,
            format,
            schema_resolver,
            documents: None,
            cfg,
            writers: HashMap::new(),
        }
    }

    /// Partition (and type) each event by its promoted document versions.
    pub fn with_documents(
        mut self,
        documents: Option<DocumentResolver>,
    ) -> Self {
        self.documents = documents;
        self
    }

    /// Convenience: build a pool with a single fixed schema for all partitions.
    /// Useful for tests and single-table use cases.
    pub fn with_fixed_schema(
        store: Arc<dyn ObjectStore>,
        format: Arc<dyn FileFormat>,
        schema: Arc<Schema>,
        cfg: WriterPoolConfig,
    ) -> Self {
        Self::new(store, format, Arc::new(move |_| Ok(schema.clone())), cfg)
    }

    /// Append a batch of events.
    ///
    /// Returns the list of files that were committed during this call
    /// (because they crossed a rolling threshold). The pool retains the
    /// remaining open writers for subsequent batches.
    pub async fn append_batch(
        &mut self,
        events: &[Event],
    ) -> Result<AppendOutcome> {
        if events.is_empty() {
            return Ok(AppendOutcome {
                committed: self.idle_sweep().await,
                failed: Vec::new(),
            });
        }

        // 1. Group events by partition key, preserving each event's
        //    original index so per-row DLQ entries can reference it.
        let mut groups: Vec<(PartitionKey, Vec<(usize, &Event)>)> = Vec::new();
        for (idx, e) in events.iter().enumerate() {
            let mut key = partition_for(e);
            key.documents =
                super::router::Documents::of(e, self.documents.as_deref());
            match groups.iter_mut().find(|(k, _)| *k == key) {
                Some((_, vec)) => vec.push((idx, e)),
                None => groups.push((key, vec![(idx, e)])),
            }
        }

        // 2. Append each group. Fast path = single batched append. On
        //    encoder errors, slow path = per-event retry on the same
        //    writer to isolate bad rows (those become DLQ failures).
        let now = Instant::now();
        let mut failed: Vec<(usize, anyhow::Error)> = Vec::new();
        for (key, group) in groups {
            let owned: Vec<Event> =
                group.iter().map(|(_, e)| (*e).clone()).collect();
            let writer = self.writer_for(&key, now).await?;

            match writer.writer.append(&owned).await {
                Ok(()) => {
                    writer.last_event_at = now;
                }
                Err(e) if is_encoder_error(&e) => {
                    debug!(
                        partition = key.hive_path(),
                        error = %e,
                        "encoder error on batch — retrying per-event for DLQ isolation"
                    );
                    // Both ParquetFileWriter and JsonLinesFileWriter roll
                    // back their state on per-call failure (Parquet's
                    // events_to_record_batch fails before writing; JSONL
                    // truncates its buf). The writer is safe to reuse.
                    let mut group_good: Vec<Event> =
                        Vec::with_capacity(group.len());
                    let mut group_good_count = 0;
                    for (orig_idx, event) in &group {
                        match writer
                            .writer
                            .append(std::slice::from_ref(*event))
                            .await
                        {
                            Ok(()) => {
                                group_good.push((**event).clone());
                                group_good_count += 1;
                            }
                            Err(per_row_err) => {
                                failed.push((
                                    *orig_idx,
                                    per_row_err.context(format!(
                                        "encoding event {} for partition {}",
                                        orig_idx,
                                        key.hive_path()
                                    )),
                                ));
                            }
                        }
                    }
                    if group_good_count > 0 {
                        writer.last_event_at = now;
                    }
                }
                Err(e) => {
                    // Non-encoder error (object store, etc.) — propagate
                    // as a batch-level failure.
                    return Err(e.context(format!(
                        "append to writer for {}",
                        key.hive_path()
                    )));
                }
            }
        }

        // 3. Roll any writers that crossed a threshold.
        let committed = self.roll_threshold_writers(now).await?;
        Ok(AppendOutcome { committed, failed })
    }

    /// Close any writer that has been idle longer than `idle_age` without
    /// receiving new events. Called at the start of every `append_batch`
    /// when the batch is empty, and indirectly via `roll_threshold_writers`
    /// otherwise.
    pub async fn idle_sweep(&mut self) -> Vec<CommittedFile> {
        let now = Instant::now();
        let to_close = self.collect_rollable(now);
        self.close_many(to_close).await
    }

    /// Close all open writers and return the committed files. Call this on
    /// **graceful** pipeline shutdown to flush in-flight partitions.
    pub async fn close_all(&mut self) -> Vec<CommittedFile> {
        let keys: Vec<_> = self.writers.keys().cloned().collect();
        let pairs: Vec<_> = keys
            .into_iter()
            .map(|k| (k, RollReason::Age /* shutdown */))
            .collect();
        self.close_many(pairs).await
    }

    /// Abandon all open writers without finalizing their files.
    ///
    /// Use this on **forced** shutdown (cancellation token fired, panic
    /// during batch, source replay needed) when you do not want partial
    /// data to land. Returns the number of writers that were abandoned.
    ///
    /// **Atomicity guarantee:** abandoned writers never produce a visible
    /// file at the object store. For S3-compatible backends, dropping a
    /// `BufWriter` mid-multipart leaves orphan parts that the bucket's
    /// lifecycle policy is expected to expire (see
    /// `docs/specs/s3-parquet-sink.md` for the recommended policy).
    pub fn abandon_all(&mut self) -> usize {
        let n = self.writers.len();
        // Just drop everything. `Box<dyn FileWriter>::drop` cascades to the
        // underlying AsyncArrowWriter and BufWriter; neither calls
        // shutdown/abort on drop, so the multipart is left abandoned. No
        // partial file appears at the target path.
        self.writers.clear();
        n
    }

    /// Number of currently open writers (one per active partition).
    pub fn open_writer_count(&self) -> usize {
        self.writers.len()
    }

    // -----------------------------------------------------------------------
    // Internals
    // -----------------------------------------------------------------------

    async fn writer_for(
        &mut self,
        key: &PartitionKey,
        _now: Instant,
    ) -> Result<&mut ActiveWriter> {
        if !self.writers.contains_key(key) {
            let writer = self.open_new_writer(key).await?;
            self.writers.insert(key.clone(), writer);
            debug!(
                partition = key.hive_path(),
                "opened new writer for partition"
            );
        }
        Ok(self.writers.get_mut(key).unwrap())
    }

    async fn open_new_writer(
        &mut self,
        key: &PartitionKey,
    ) -> Result<ActiveWriter> {
        // Pull the pieces we need out of `self` before the await so the
        // future doesn't capture `&Self` (which would require WriterPool: Sync).
        let ulid = Ulid::new().to_string();
        let ext = self.format.extension();
        let prefix = if self.cfg.prefix.is_empty() {
            String::new()
        } else {
            format!("{}/", self.cfg.prefix.trim_end_matches('/'))
        };
        let path_str = format!(
            "{prefix}{partition}/{ulid}.{ext}",
            partition = key.hive_path()
        );
        let path = Path::from(path_str);

        let schema = (self.schema_resolver)(key).with_context(|| {
            format!("resolve schema for partition {}", key.hive_path())
        })?;

        let store = self.store.clone();
        let format = self.format.clone();
        let hive_path = key.hive_path();
        let writer = format
            .open_writer(store, path.clone(), schema)
            .await
            .with_context(|| {
                format!("open writer for partition {hive_path}")
            })?;

        let opened_at = Instant::now();
        Ok(ActiveWriter {
            writer,
            path,
            opened_at,
            last_event_at: opened_at,
        })
    }

    fn collect_rollable(
        &self,
        now: Instant,
    ) -> Vec<(PartitionKey, RollReason)> {
        self.writers
            .iter()
            .filter_map(|(key, w)| {
                should_roll(
                    &self.cfg.rolling,
                    w.writer.bytes_written(),
                    w.writer.events_written(),
                    w.opened_at,
                    w.last_event_at,
                    now,
                )
                .map(|r| (key.clone(), r))
            })
            .collect()
    }

    async fn roll_threshold_writers(
        &mut self,
        now: Instant,
    ) -> Result<Vec<CommittedFile>> {
        let to_close = self.collect_rollable(now);
        Ok(self.close_many(to_close).await)
    }

    async fn close_many(
        &mut self,
        pairs: Vec<(PartitionKey, RollReason)>,
    ) -> Vec<CommittedFile> {
        if pairs.is_empty() {
            return Vec::new();
        }

        // Take ownership of each writer's state so we can close concurrently.
        let mut tasks = Vec::with_capacity(pairs.len());
        for (key, reason) in pairs {
            if let Some(active) = self.writers.remove(&key) {
                tasks.push(close_one(key, active, reason));
            }
        }

        let mut committed = Vec::new();
        for res in join_all(tasks).await {
            match res {
                Ok(c) => committed.push(c),
                Err((key, e)) => {
                    warn!(partition = key.hive_path(), error = %e,
                          "failed to close writer; file abandoned");
                }
            }
        }
        committed
    }
}

async fn close_one(
    key: PartitionKey,
    active: ActiveWriter,
    reason: RollReason,
) -> Result<CommittedFile, (PartitionKey, anyhow::Error)> {
    let ActiveWriter { writer, path, .. } = active;
    let path_str = path.to_string();
    match writer.close().await {
        Ok(result) => Ok(CommittedFile {
            partition: key,
            path: path_str,
            result,
            reason,
        }),
        Err(e) => Err((key, e)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::s3::file_format::Compression;
    use crate::s3::object_writer::{ObjectStoreParams, build_object_store};
    use crate::s3::parquet_writer::ParquetFormat;
    use deltaforge_core::encoding::arrow_schema::{
        Connector, build_envelope_arrow_schema,
    };
    use deltaforge_core::encoding::avro_types::{
        ColumnDesc, TypeConversionOpts,
    };
    use deltaforge_core::{Event, Op, SourceInfo, SourcePosition};
    use serde_json::json;
    use std::time::Duration;

    /// The marker classifies, wherever it sits in the chain; a message
    /// that merely looks like an encoding failure does not.
    #[test]
    fn is_encoder_error_classifies_by_the_row_encode_marker() {
        let marked = anyhow::anyhow!("not an integer").context(RowEncodeError);
        assert!(is_encoder_error(&marked));
        assert!(is_encoder_error(&marked.context("append parquet batch")));
        assert!(!is_encoder_error(&anyhow::anyhow!("could not parse value")));
    }

    /// Every per-row failure of the canonical Arrow encoder (the real
    /// errors `events_to_record_batch` returns) is classified as an encoder
    /// error, so the bad row goes to the DLQ instead of failing the batch.
    #[test]
    fn canonical_encoder_failures_are_encoder_errors() {
        let schema = build_schema(&[col("id", "bigint")]);
        let row = |v: serde_json::Value| {
            let mut e = make_event("orders", 19, 1);
            e.after = Some(deltaforge_core::canonical::fixture::row(v));
            e
        };
        for (what, event) in [
            ("text in an integer column", row(json!({"id": "x"}))),
            (
                "a document in an integer column",
                row(json!({"id": {"a": 1}})),
            ),
            ("an undeclared column", row(json!({"id": 1, "extra": 1}))),
        ] {
            let err = crate::s3::encoder::events_to_record_batch(
                &schema,
                std::slice::from_ref(&event),
            )
            .expect_err(what);
            assert!(
                is_encoder_error(&err),
                "{what} must be a per-row encoder error: {err:#}"
            );
        }
    }

    /// Object-store / transport failures are batch-fatal, NOT per-row DLQ
    /// candidates — misclassifying them would silently drop good rows.
    #[test]
    fn is_encoder_error_rejects_transport_failures() {
        assert!(!is_encoder_error(&anyhow::anyhow!(
            "connection reset by peer"
        )));
        assert!(!is_encoder_error(&anyhow::anyhow!("503 slow down")));
        assert!(!is_encoder_error(&anyhow::anyhow!("access denied")));
    }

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

    fn build_schema(cols: &[ColumnDesc]) -> Arc<Schema> {
        Arc::new(
            build_envelope_arrow_schema(
                Connector::Mysql,
                cols,
                &TypeConversionOpts::default(),
            )
            .unwrap(),
        )
    }

    fn make_event(table: &str, day: u32, id: i64) -> Event {
        let ts_ms = chrono::NaiveDate::from_ymd_opt(2026, 5, day)
            .unwrap()
            .and_hms_opt(12, 0, 0)
            .unwrap()
            .and_utc()
            .timestamp_millis();
        Event {
            before: None,
            after: Some(deltaforge_core::canonical::fixture::row(
                json!({"id": id}),
            )),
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

    async fn make_pool(
        tmp: &std::path::Path,
        cols: &[ColumnDesc],
        cfg: WriterPoolConfig,
    ) -> WriterPool {
        let params =
            ObjectStoreParams::local(tmp.to_string_lossy().to_string());
        let store = build_object_store(&params).unwrap();
        let format: Arc<dyn FileFormat> =
            Arc::new(ParquetFormat::new(Compression::Snappy));
        let schema = build_schema(cols);
        WriterPool::with_fixed_schema(store, format, schema, cfg)
    }

    /// Promoted versions of `shop.orders:attrs` (as `namespace.table`):
    /// version 1 from commit 100, version 2 (another shape) from 200.
    struct TwoVersions;

    impl deltaforge_core::doc_schema::DocumentSchemas for TwoVersions {
        fn for_table(
            &self,
            table: &str,
            commit_version: u64,
        ) -> Vec<(String, Arc<deltaforge_core::doc_schema::PromotedDoc>)>
        {
            let (seq, doc) = match commit_version {
                v if table == "shop.orders" && v >= 200 => (
                    2,
                    json!({"type": "object", "fields": {"a": {"type": "string"}}}),
                ),
                v if table == "shop.orders" && v >= 100 => (
                    1,
                    json!({"type": "object", "fields": {"a": {"type": "integer"}}}),
                ),
                _ => return Vec::new(),
            };
            let schema: deltaforge_core::doc_schema::DocSchema =
                serde_json::from_value(doc).unwrap();
            vec![(
                "attrs".into(),
                Arc::new(deltaforge_core::doc_schema::PromotedDoc {
                    sequence: seq,
                    fingerprint: schema.fingerprint(),
                    schema,
                }),
            )]
        }
    }

    /// A batch across a promotion writes one file per version, each with its
    /// own typed column; an event without a commit version keeps the plain
    /// schema; the same commit version always picks the same version.
    #[tokio::test]
    async fn a_batch_across_a_promotion_writes_a_file_per_version() -> Result<()>
    {
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        let tmp = tempfile::tempdir()?;
        let store = build_object_store(&ObjectStoreParams::local(
            tmp.path().to_string_lossy().to_string(),
        ))?;
        let base = build_schema(&[col("id", "bigint"), col("attrs", "json")]);
        let resolver: SchemaResolver = Arc::new(move |pk: &PartitionKey| {
            Ok(Arc::new(
                deltaforge_core::encoding::arrow_schema::with_typed_documents(
                    &base,
                    &pk.documents.0,
                ),
            ))
        });
        let mut pool = WriterPool::new(
            store,
            Arc::new(ParquetFormat::new(Compression::Snappy)),
            resolver,
            WriterPoolConfig::default(),
        )
        .with_documents(Some(Arc::new(TwoVersions)));
        let ev = |commit: Option<u64>, attrs: &str| {
            let mut e = make_event("orders", 10, 1);
            e.source.position.commit_version = commit;
            e.after = Some(
                deltaforge_core::CanonicalRow::new(vec![
                    (
                        "id".into(),
                        deltaforge_core::CanonicalValue::Db(
                            deltaforge_core::canonical::DbValue::int(
                                1,
                                deltaforge_core::canonical::IntWidth::W64,
                            )
                            .unwrap(),
                        ),
                    ),
                    (
                        "attrs".into(),
                        deltaforge_core::CanonicalValue::Db(
                            deltaforge_core::canonical::DbValue::Json(
                                deltaforge_core::canonical::JsonText::new(
                                    attrs.into(),
                                )
                                .unwrap(),
                            ),
                        ),
                    ),
                ])
                .unwrap(),
            );
            e
        };
        let outcome = pool
            .append_batch(&[
                ev(Some(150), r#"{"a": 1}"#),
                ev(Some(250), r#"{"a": "x"}"#),
                ev(Some(160), r#"{"a": 2}"#),
                ev(None, r#"{"a": 3}"#),
                ev(Some(199), r#"{"a": "late"}"#),
            ])
            .await?;
        assert!(outcome.failed.is_empty());
        assert_eq!(pool.open_writer_count(), 3);
        let mut files = pool.close_all().await;
        files.sort_by_key(|f| {
            f.partition.documents.0.first().map(|(_, d)| d.sequence)
        });
        let read = |path: &str| {
            let f = std::fs::File::open(tmp.path().join(path)).unwrap();
            let r = ParquetRecordBatchReaderBuilder::try_new(f)
                .unwrap()
                .build()
                .unwrap();
            r.map(|b| b.unwrap()).collect::<Vec<_>>()
        };
        // No commit version: the plain schema.
        let plain = read(&files[0].path);
        assert!(
            plain[0]
                .schema()
                .field_with_name("typed_after_attrs")
                .is_err()
        );
        // Version 1: two events (150, 160) plus 199 as a misfit (null).
        let v1 = read(&files[1].path);
        let rows: usize = v1.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 3);
        let f = v1[0]
            .schema()
            .field_with_name("typed_after_attrs")
            .unwrap()
            .clone();
        assert_eq!(f.metadata()["deltaforge.document_sequence"], "1");
        let typed = v1[0].column_by_name("typed_after_attrs").unwrap();
        assert_eq!(typed.null_count(), 1, "the string document misfits v1");
        // Version 2.
        let v2 = read(&files[2].path);
        let f = v2[0]
            .schema()
            .field_with_name("typed_after_attrs")
            .unwrap()
            .clone();
        assert_eq!(f.metadata()["deltaforge.document_sequence"], "2");
        Ok(())
    }

    #[tokio::test]
    async fn empty_batch_returns_no_files() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let mut pool = make_pool(
            tmp.path(),
            &[col("id", "bigint")],
            WriterPoolConfig::default(),
        )
        .await;
        let outcome = pool.append_batch(&[]).await?;
        let committed = outcome.committed;
        assert!(committed.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn distinct_partitions_open_distinct_writers() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let mut pool = make_pool(
            tmp.path(),
            &[col("id", "bigint")],
            WriterPoolConfig::default(),
        )
        .await;
        let events = vec![
            make_event("orders", 10, 1),
            make_event("orders", 11, 2),
            make_event("customers", 10, 3),
        ];
        let outcome = pool.append_batch(&events).await?;
        let committed = outcome.committed;
        assert!(committed.is_empty(), "no rolling threshold hit yet");
        assert_eq!(pool.open_writer_count(), 3);
        Ok(())
    }

    #[tokio::test]
    async fn roll_on_event_count_closes_and_commits_file() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let cfg = WriterPoolConfig {
            prefix: "lake".into(),
            rolling: RollingConfig {
                max_events: 5,
                ..Default::default()
            },
        };
        let mut pool = make_pool(tmp.path(), &[col("id", "bigint")], cfg).await;
        let events: Vec<_> =
            (0..5).map(|i| make_event("orders", 10, i as i64)).collect();
        let outcome = pool.append_batch(&events).await?;
        let committed = outcome.committed;
        assert_eq!(committed.len(), 1, "should roll on event count");
        assert_eq!(committed[0].reason, RollReason::Events);
        assert_eq!(committed[0].partition.table, "orders");
        assert!(
            committed[0]
                .path
                .starts_with("lake/database=shop/namespace=shop/table=orders/")
        );
        assert!(committed[0].path.ends_with(".parquet"));
        assert_eq!(committed[0].result.rows_written, 5);
        assert_eq!(pool.open_writer_count(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn idle_sweep_closes_old_writers() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let cfg = WriterPoolConfig {
            prefix: String::new(),
            rolling: RollingConfig {
                idle_age: Duration::from_millis(50),
                ..Default::default()
            },
        };
        let mut pool = make_pool(tmp.path(), &[col("id", "bigint")], cfg).await;
        let events = vec![make_event("orders", 10, 1)];
        pool.append_batch(&events).await?;
        assert_eq!(pool.open_writer_count(), 1);
        // Sleep past idle threshold then call append_batch with no events,
        // which triggers an idle sweep.
        tokio::time::sleep(Duration::from_millis(120)).await;
        let outcome = pool.append_batch(&[]).await?;
        let committed = outcome.committed;
        assert_eq!(committed.len(), 1);
        assert_eq!(committed[0].reason, RollReason::Idle);
        assert_eq!(pool.open_writer_count(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn close_all_flushes_remaining_writers() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let mut pool = make_pool(
            tmp.path(),
            &[col("id", "bigint")],
            WriterPoolConfig::default(),
        )
        .await;
        let events =
            vec![make_event("orders", 10, 1), make_event("customers", 10, 2)];
        pool.append_batch(&events).await?;
        assert_eq!(pool.open_writer_count(), 2);
        let committed = pool.close_all().await;
        assert_eq!(committed.len(), 2);
        assert_eq!(pool.open_writer_count(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn abandon_all_produces_no_visible_file() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let mut pool = make_pool(
            tmp.path(),
            &[col("id", "bigint")],
            WriterPoolConfig::default(),
        )
        .await;
        let events: Vec<_> = (0..1000)
            .map(|i| make_event("orders", 10, i as i64))
            .collect();
        pool.append_batch(&events).await?;
        assert_eq!(pool.open_writer_count(), 1);

        // Force-abandon — no close call.
        let abandoned = pool.abandon_all();
        assert_eq!(abandoned, 1);
        assert_eq!(pool.open_writer_count(), 0);

        // No file should be visible at any path under the prefix.
        let params =
            ObjectStoreParams::local(tmp.path().to_string_lossy().to_string());
        let store = build_object_store(&params)?;
        let mut listed: Vec<_> =
            futures::TryStreamExt::try_collect::<Vec<_>>(store.list(None))
                .await?;
        listed.sort_by(|a, b| a.location.cmp(&b.location));
        assert!(
            listed.is_empty(),
            "abandoned writer must not produce a visible file; got {} files",
            listed.len()
        );
        Ok(())
    }

    #[tokio::test]
    async fn drop_pool_without_close_produces_no_visible_file() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        {
            let mut pool = make_pool(
                tmp.path(),
                &[col("id", "bigint")],
                WriterPoolConfig::default(),
            )
            .await;
            let events: Vec<_> = (0..1000)
                .map(|i| make_event("orders", 10, i as i64))
                .collect();
            pool.append_batch(&events).await?;
            assert_eq!(pool.open_writer_count(), 1);
            // Pool drops here without close_all / abandon_all.
        }

        let params =
            ObjectStoreParams::local(tmp.path().to_string_lossy().to_string());
        let store = build_object_store(&params)?;
        let listed: Vec<_> =
            futures::TryStreamExt::try_collect::<Vec<_>>(store.list(None))
                .await?;
        // Local FS may leave a zero-byte file as multipart upload stub.
        // Either there is no file at all or any file is empty. The
        // atomicity guarantee is that no readable Parquet content lands.
        for entry in &listed {
            assert!(
                entry.size == 0,
                "dropped writer produced a non-empty file: {} ({} bytes)",
                entry.location,
                entry.size
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn partition_path_is_hive_style_with_ulid() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let cfg = WriterPoolConfig {
            prefix: "deltaforge/orders".into(),
            rolling: RollingConfig {
                max_events: 1,
                ..Default::default()
            },
        };
        let mut pool = make_pool(tmp.path(), &[col("id", "bigint")], cfg).await;
        let events = vec![make_event("orders", 15, 1)];
        let outcome = pool.append_batch(&events).await?;
        let committed = outcome.committed;
        assert_eq!(committed.len(), 1);
        let path = &committed[0].path;
        // expected: deltaforge/orders/database=shop/namespace=shop/table=orders/year=2026/month=05/day=15/<ULID>.parquet
        assert!(path.starts_with(
            "deltaforge/orders/database=shop/namespace=shop/table=orders/year=2026/month=05/day=15/"
        ));
        assert!(path.ends_with(".parquet"));
        // ULID is 26 chars, validate the basename length is right.
        let ulid_part = path
            .rsplit('/')
            .next()
            .unwrap()
            .trim_end_matches(".parquet");
        assert_eq!(ulid_part.len(), 26);
        Ok(())
    }
}
