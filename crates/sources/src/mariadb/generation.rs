//! A MariaDB source's snapshot generations (docs/specs/mariadb-design.md,
//! section 11): the start decision, the plan, the point-in-time run and its
//! completion, and the online start and resume (the online copy itself is
//! [`super::online`], driven by the stream). The engine-neutral generation layer (queue, driver,
//! publisher, permits, completion watch) is the MySQL and PostgreSQL
//! sources' own; [`super::snapshot`] has the MariaDB parts.

use std::sync::Arc;
use std::time::Duration;

use checkpoints::CheckpointStore;
use deltaforge_config::SnapshotMode;
use deltaforge_core::{SourceError, SourceResult};
use mysql_async::Conn;
use mysql_async::prelude::Queryable;
use tokio_util::sync::CancellationToken;
use tracing::info;

use super::catalog::{TableRead, binlog_position, read_table};
use super::checkpoint::{MariadbCheckpoint, MariadbOrder, anchor_of};
use super::ddl_reader::{DdlReader, ReaderTarget};
use super::gtid_position::MariadbGtidPosition;
use super::snapshot::{
    AnchorCtx, Guard, MariadbCopySchemas, acquire_anchor, floor_refusal,
    purged, purged_through, spawn_guard,
};
use super::source::MariadbSource;
use crate::mysql::MySqlTableSchema;
use crate::mysql::mysql_snapshot::{
    MyCopyCtx, PlanCheck, PlanPages, copy_generation, mysql_cursor_kind,
    mysql_schema_signature,
};
use crate::snapshot_generation::PersistedLineage;
use crate::snapshot_publish::GenerationPublisher;
use crate::snapshot_queue::{
    EngineAnchor, GenerationControl, PlanItem, PlanSummary, QueueStore,
};

/// What a MariaDB generation start or completion check reads.
pub(crate) type Inputs = crate::snapshot_driver::GenerationInputs<MariadbOrder>;

/// The snapshot connections a generation cannot start without: the control
/// connection (plan, anchor), the guard's (before the guard opens, the
/// anchor's commit block uses it) and one worker.
const BASE_SNAPSHOT_CONNECTIONS: u32 = 3;

/// The snapshot connections an online generation cannot start without:
/// its first lane's reader.
const ONLINE_BASE_CONNECTIONS: u32 = 1;

/// What a start decided for the snapshot (design section 4).
pub(crate) enum Start {
    /// Stream; `completed_anchor` is the anchor of the completed generation
    /// (the stream starts there when no sink holds a stream position yet).
    Stream {
        completed_anchor: Option<MariadbCheckpoint>,
    },
    /// Run this generation (allocated, its start barrier pending).
    Generation {
        version: u64,
        control: Box<GenerationControl>,
    },
    /// Resume this online generation (another run's) where its sinks are.
    Resume {
        version: u64,
        control: Box<GenerationControl>,
    },
}

/// An online generation, ready for its stream: anchored, sealed, its cohort
/// entered (or resumed where its sinks are).
pub(crate) struct OnlinePrep {
    pub control: GenerationControl,
    pub run: String,
    /// The generation's anchor: where its stream started.
    pub anchor: MariadbCheckpoint,
    pub cursor: crate::snapshot_position::ChunkCursor,
    pub seq: u64,
    /// No chunk is emitted before the stream reaches it.
    pub hold: MariadbGtidPosition,
    pub permits: Arc<crate::snapshot_permits::SnapshotPermits>,
    /// Where the stream starts: the anchor, or the lowest sink's position.
    pub start: MariadbCheckpoint,
    /// The DDL reader from the stream's start: the stream's and the
    /// chunk proofs'.
    pub reader: Arc<DdlReader>,
}

/// A generation this start ran.
pub(crate) struct GenerationRun {
    /// Where the stream starts: the anchor, or the sinks' floor the
    /// generation holds.
    pub start: MariadbCheckpoint,
    pub generation: u64,
    pub run: String,
    pub publisher: Arc<GenerationPublisher>,
    /// The DDL reader from at or before the stream start: the stream's.
    pub reader: Arc<DdlReader>,
}

fn other(e: impl Into<anyhow::Error>) -> SourceError {
    SourceError::Other(e.into())
}

fn sql(e: mysql_async::Error) -> SourceError {
    SourceError::Other(e.into())
}

impl MariadbSource {
    pub(crate) fn queue(&self) -> QueueStore {
        QueueStore::new(Arc::clone(&self.backend), &self.id)
    }

    pub(crate) fn incidents(
        &self,
    ) -> storage::adapters::incidents::IncidentStore {
        storage::adapters::incidents::IncidentStore::new(
            Arc::clone(&self.backend),
            &self.pipeline,
        )
    }

    /// The configuration part of a generation's fingerprint (the table
    /// patterns; each table's schema is bound by its plan item).
    fn config_fingerprint(&self) -> String {
        crate::snapshot_generation::SnapshotFingerprintBuilder::new(
            "mariadb",
            &self.tables,
        )
        .finish()
        .as_str()
        .to_string()
    }

    /// Decide what this start does about the snapshot (design section 4).
    pub(crate) async fn decide_snapshot(
        &self,
        chkpt: &Arc<dyn CheckpointStore>,
        lineage: PersistedLineage,
    ) -> SourceResult<(Start, Option<Inputs>)> {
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
            let stored = queue
                .read()
                .await
                .map_err(|e| other(anyhow::anyhow!("snapshot state: {e}")))?;
            if self.snapshot_cfg.mode == SnapshotMode::Never && stored.is_none()
            {
                return Ok((
                    Start::Stream {
                        completed_anchor: None,
                    },
                    None,
                ));
            }
            return Err(other(anyhow::anyhow!(
                "source {}: a snapshot generation needs the pipeline's sink \
                 cohort, which was not set",
                self.id
            )));
        };
        let inputs = Inputs {
            queue,
            checkpoints: Arc::clone(chkpt),
            source_id: self.id.clone(),
            lineage,
            fingerprint: self.config_fingerprint(),
            policy: crate::snapshot_queue::PolicySnapshot::from(&cohort),
            mode: self.snapshot_cfg.mode.clone(),
            engine: MariadbOrder,
            anchor_of,
            legacy: None,
        };
        let decided = crate::snapshot_driver::decide(
            &inputs,
            &self.incidents(),
            &self.snapshot_cohort,
        )
        .await
        .map_err(|e| crate::snapshot_driver::source_error(&self.id, e))?;
        let start = match decided {
            crate::snapshot_driver::Decided::Stream { completed } => {
                Start::Stream {
                    completed_anchor: completed
                        .as_ref()
                        .and_then(|c| c.anchor.as_ref())
                        .and_then(anchor_of),
                }
            }
            crate::snapshot_driver::Decided::Generation {
                version,
                control,
            } => Start::Generation {
                version,
                control: Box::new(control),
            },
            crate::snapshot_driver::Decided::Resume { version, control } => {
                Start::Resume {
                    version,
                    control: Box::new(control),
                }
            }
        };
        Ok((start, Some(inputs)))
    }

    /// The identity columns a plan item of `db`.`table` in `schema` gets
    /// (keyless tables or unsupported identity types fail). The online
    /// copy's lookback records keys by them too.
    pub(super) fn plan_identity(
        &self,
        db: &str,
        table: &str,
        schema: &MySqlTableSchema,
    ) -> SourceResult<Vec<String>> {
        use crate::identity_resolution::{
            IdentitySchemaView, resolve_identity,
        };
        let names: Vec<String> =
            schema.columns.iter().map(|c| c.name.clone()).collect();
        let view = IdentitySchemaView {
            columns: &names,
            primary_key: &schema.primary_key,
            unique_constraints: &[],
        };
        let opts = self.table_options.get(&format!("{db}.{table}"));
        let resolved = resolve_identity(
            db,
            table,
            &view,
            opts.and_then(|o| o.identity_columns.as_deref()),
            opts.is_some_and(|o| o.assume_unique),
        )
        .map_err(|e| other(anyhow::anyhow!(e)))?;
        for name in &resolved.columns {
            let col = schema.column(name).ok_or_else(|| {
                other(anyhow::anyhow!("identity column {name:?} vanished"))
            })?;
            crate::mysql::mysql_identity::mysql_identity_kind(col)
                .map_err(|e| other(anyhow::anyhow!(e)))?;
        }
        Ok(resolved.columns)
    }

    /// A table's plan item from its registered schema: identity resolved,
    /// its types checked (keyless tables or unsupported identity types
    /// fail).
    pub(super) fn plan_item(
        &self,
        db: String,
        table: String,
        schema: &MySqlTableSchema,
        registry_version: i32,
    ) -> SourceResult<PlanItem> {
        let identity = self.plan_identity(&db, &table, schema)?;
        Ok(PlanItem {
            item_format: crate::snapshot_queue::ITEM_FORMAT,
            qualifier: db,
            table,
            identity: serde_json::to_value(&identity).map_err(other)?,
            cursor_kind: mysql_cursor_kind(schema),
            schema_version: u64::try_from(registry_version).unwrap_or(0),
            signature: mysql_schema_signature(schema),
            carried: false,
        })
    }

    /// Discover the tables to copy (keyset pages of the catalog, filtered
    /// by the patterns), read and register each one's schema, and store
    /// each as an immutable plan item of `control`'s generation, page by
    /// page. Keyless tables or unsupported identity types fail here, before
    /// any row. The plan bounds are checked as it grows.
    async fn plan_generation(
        &self,
        conn: &mut Conn,
        version: u64,
        control: &GenerationControl,
        drift: &super::drift::Drift,
    ) -> SourceResult<PlanSummary> {
        use crate::snapshot_driver::incidents as drafts;
        let queue = self.queue();
        let scope = self.registry_scope.current()?;
        let mut discovery = crate::snapshot_discovery::Discovery::new(
            &self.tables,
            self.snapshot_cfg.discovery_page_size,
        );
        let mut digest = crate::snapshot_queue::PlanDigest::default();
        let (mut items, mut bytes, mut warned) = (0u64, 0u64, false);
        let (max_items, max_bytes) = (
            self.snapshot_cfg.max_plan_items,
            self.snapshot_cfg.max_plan_bytes,
        );
        while !discovery.is_done() {
            let rows = crate::mysql::mysql_schema_loader::discovery_page(
                conn,
                &self.tables,
                discovery.after(),
                discovery.page_size(),
            )
            .await?;
            for (db, table) in discovery.accept(rows)? {
                let schema = match read_table(conn, &db, &table).await? {
                    TableRead::Found(s) => s,
                    other_read => {
                        return Err(SourceError::Schema {
                            details: format!(
                                "plan the snapshot: {db}.{table} reads as \
                                 {other_read:?}"
                            )
                            .into(),
                        });
                    }
                };
                drift.check(&db, &table, &schema).await?;
                let fingerprint =
                    schema_registry::SourceSchema::fingerprint(&schema);
                let json = serde_json::to_value(&schema).map_err(other)?;
                let registered = self
                    .registry
                    .register_version(
                        &scope.key(&db, &table),
                        &fingerprint,
                        &json,
                        None,
                    )
                    .await
                    .map_err(SourceError::Other)?;
                let item =
                    self.plan_item(db, table, &schema, registered.version)?;
                let item = queue
                    .mark_carried(control, item)
                    .await
                    .map_err(|e| other(anyhow::anyhow!("plan item: {e}")))?;
                let (key, item_bytes) = queue
                    .put_item(control, &item)
                    .await
                    .map_err(|e| other(anyhow::anyhow!("plan item: {e}")))?;
                digest.add(&key, &item_bytes);
                items += 1;
                bytes += item_bytes.len() as u64;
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
                    .map_err(other)?;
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
        Ok(digest.seal())
    }

    /// After a failure of a running generation: when the control record no
    /// longer shows this run's generation, another process took over, and
    /// this one stops.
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

    /// Block generation `control` (allocated at `version`): its stream
    /// cannot start at its sinks' floor.
    async fn block_floor(
        &self,
        version: u64,
        control: &GenerationControl,
        class: &'static str,
    ) -> SourceError {
        crate::snapshot_driver::block_floor(
            &self.queue(),
            &self.incidents(),
            &self.id,
            control.generation,
            version,
            class,
        )
        .await
    }

    /// Run point-in-time generation `control` (design section 11): the
    /// snapshot connections, the plan, the DDL reader, the anchor (no
    /// lock), the floor check, the seal, the guard, the start barrier, the
    /// copy with a proof per table, and the final check. The rows are
    /// recorded produced by [`Self::finish_generation`].
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn run_generation(
        &self,
        version: u64,
        control: GenerationControl,
        inputs: &Inputs,
        lineage: &str,
        lower_case_table_names: u8,
        profile: super::server::ServerProfile,
        tx: &deltaforge_core::SourceTx,
        cancel: &CancellationToken,
        drift: &super::drift::Drift,
    ) -> SourceResult<GenerationRun> {
        use crate::snapshot_permits::{SnapshotPermits, global_cap, validate};
        let queue = &inputs.queue;
        let cfg = &self.snapshot_cfg;
        let run = format!("{:032x}", rand::random::<u128>());

        // 1. The snapshot's connections, before anything else.
        let source_cap = cfg.snapshot_connection_cap();
        let most =
            u32::try_from(cfg.max_parallel_tables.max(1).saturating_add(2))
                .unwrap_or(u32::MAX);
        validate(global_cap(), source_cap, BASE_SNAPSHOT_CONNECTIONS, most)
            .map_err(|e| SourceError::Incompatible {
                details: format!("source {}: {e}", self.id).into(),
            })?;
        let permits = SnapshotPermits::acquire(
            &self.pipeline,
            source_cap,
            BASE_SNAPSHOT_CONNECTIONS,
            cancel,
        )
        .await
        .map_err(|_| SourceError::Cancelled)?;

        // 2. The plan, page by page.
        let opts = self.connect_opts()?;
        let mut conn = Conn::new(opts.clone()).await.map_err(sql)?;
        let plan = self
            .plan_generation(&mut conn, version, &control, drift)
            .await?;
        let retention: Option<u64> = conn
            .query_first("SELECT @@binlog_expire_logs_seconds")
            .await
            .map_err(sql)?;
        let retention = retention.filter(|s| *s > 0).map(Duration::from_secs);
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

        // 3. The DDL reader, from the sinks' floor when the generation
        // holds it (the stream starts there), else from now.
        let now = binlog_position(&mut conn).await?;
        let floor = match control.floor.as_ref() {
            Some(f) => match anchor_of(f).filter(|f| f.lineage == lineage) {
                Some(f)
                    if matches!(
                        f.position.compare(&now),
                        deltaforge_core::CheckpointOrder::Before
                            | deltaforge_core::CheckpointOrder::Equal
                    ) =>
                {
                    Some(f.position)
                }
                _ => {
                    return Err(self
                        .block_floor(
                            version,
                            &control,
                            "sinks_position_incomparable",
                        )
                        .await);
                }
            },
            None => None,
        };
        // The reader reads from the floor: refused if the server purged it.
        if let Some(f) = &floor {
            if purged(f, &purged_through(&mut conn).await?) {
                return Err(self
                    .block_floor(version, &control, "sinks_position_purged")
                    .await);
            }
        }
        let reader = Arc::new(DdlReader::spawn(
            ReaderTarget {
                url: self.dsn.clone(),
                server_id: self.server_id + 1,
                profile,
            },
            floor.clone().unwrap_or_else(|| now.clone()),
            lower_case_table_names,
        ));

        // 4. The anchor, without any lock.
        let dsn_now = self.dsn.current();
        let anchored = acquire_anchor(
            AnchorCtx {
                source: &self.id,
                dsn: dsn_now.expose(),
                opts: &opts,
                conn: &mut conn,
                reader: &reader,
                patterns: &self.tables,
                lower_case_table_names,
                workers,
                timeout: Duration::from_secs(cfg.anchor_timeout_secs.max(1)),
                reader_wait: self.limits.reader_wait,
            },
            || PlanCheck {
                patterns: &self.tables,
                page_size: cfg.discovery_page_size,
                expected: PlanPages::new(
                    queue.clone(),
                    control.generation,
                    cfg.discovery_page_size,
                ),
            },
        )
        .await?;

        // A generation holding its sinks' floor starts its stream there, so
        // a change after it (a delete above all) reaches them after the
        // copy; the views stay at the anchor. The server must still have
        // every transaction after the floor.
        let start = match floor {
            Some(f) => {
                let purged_state = purged_through(&mut conn).await?;
                if let Some(class) =
                    floor_refusal(&f, &anchored.anchor, &purged_state)
                {
                    return Err(self
                        .block_floor(version, &control, class)
                        .await);
                }
                info!(source_id = %self.id, generation = control.generation, floor = %f, "the snapshot's stream starts at the position its sinks hold");
                f
            }
            None => anchored.anchor.clone(),
        };
        // The rows' commit version: the current time.
        let start = MariadbCheckpoint::new(lineage.to_string(), start)
            .with_commit_version(Some(crate::mysql::anchor_version(
                // After every version already written (a clock that went
                // back must not give the rows a lower one).
                crate::stored_commit_version(
                    inputs.checkpoints.as_ref(),
                    &inputs.source_id,
                    "mariadb",
                )
                .await
                .map_err(SourceError::Other)?,
            )));

        // 5. Seal the plan, record the anchor and this run as the owner.
        let (version, control) = queue
            .seal_and_run(
                version,
                &control,
                plan,
                EngineAnchor::Mariadb {
                    gtid: start.position.to_string(),
                    lineage: lineage.to_string(),
                    commit_version: start.commit_version,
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
            anchor = %anchored.anchor,
            start = %start.position,
            tables = control.plan.items,
            workers,
            "snapshot generation running"
        );

        // The guard: anchor age, retention, the stream start purged.
        let guard_version =
            Arc::new(std::sync::atomic::AtomicU64::new(version));
        let gen_cancel = cancel.child_token();
        let stopped: Arc<std::sync::Mutex<Option<String>>> = Default::default();
        let guard = spawn_guard(Guard {
            dsn: self.dsn.clone(),
            start: start.position.clone(),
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
        });
        let _guard = scopeguard::guard(guard, |g| g.abort());
        let stopped_err = |stopped: &std::sync::Mutex<Option<String>>| {
            stopped.lock().expect("not poisoned").clone().map(|why| {
                SourceError::Incompatible {
                    details: format!(
                        "source {}: snapshot generation {} stopped: {why}",
                        self.id, control.generation
                    )
                    .into(),
                }
            })
        };

        // 6. The start barrier: no row before the whole cohort entered the
        // generation.
        let publisher = Arc::new(
            GenerationPublisher::copying(
                queue.clone(),
                tx.clone(),
                control.clone(),
                &run,
                serde_json::to_value(&start).map_err(other)?,
            )
            .with_commit_version(start.commit_version),
        );
        if let Err(e) = publisher.start().await {
            return Err(self
                .concurrent_owner(control.generation, &run)
                .await
                .unwrap_or_else(|| other(e)));
        }
        match crate::snapshot_driver::await_adoption(
            &inputs.input(),
            &gen_cancel,
        )
        .await
        {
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

        // 7. The copy, each table proven after its last row.
        let copied = copy_generation(MyCopyCtx {
            source_id: &self.id,
            pipeline: &self.pipeline,
            tenant: &self.tenant,
            cfg,
            schemas: Arc::new(MariadbCopySchemas {
                registry: Arc::clone(&self.registry),
                scope: self.registry_scope.clone(),
                reader: Arc::clone(&reader),
                dsn: self.dsn.clone(),
                d0: anchored.d0,
                reader_wait: self.limits.reader_wait,
                conn: Default::default(),
            }),
            cancel: gen_cancel.clone(),
            plan: PlanPages::new(
                queue.clone(),
                control.generation,
                cfg.discovery_page_size,
            ),
            workers: anchored.workers,
            publisher: Arc::clone(&publisher),
            generation: control.generation,
            lineage: control.lineage.clone(),
            type_mapping: self.type_mapping,
        })
        .await;
        if let Some(b) = stopped_err(&stopped) {
            return Err(b);
        }
        if copied.is_err() && cancel.is_cancelled() {
            return Err(SourceError::Cancelled);
        }
        if let Err(e) = copied {
            return Err(self
                .concurrent_owner(control.generation, &run)
                .await
                .unwrap_or_else(|| {
                    e.downcast::<SourceError>()
                        .unwrap_or_else(|e| other(e.context("snapshot copy")))
                }));
        }
        drop(extras);
        drop(permits);

        // 8. The stream start still in the binlog.
        if purged(&start.position, &purged_through(&mut conn).await?) {
            return Err(SourceError::Incompatible {
                details: format!(
                    "source {}: the server purged binlog transactions after \
                     the snapshot's stream start {} during the copy",
                    self.id, start.position
                )
                .into(),
            });
        }
        Ok(GenerationRun {
            start,
            generation: control.generation,
            run,
            publisher,
            reader,
        })
    }

    /// The connections an online generation reads with, taken before
    /// anything else (cancellable while queued).
    pub(super) async fn online_permits(
        &self,
        cancel: &CancellationToken,
    ) -> SourceResult<Arc<crate::snapshot_permits::SnapshotPermits>> {
        use crate::snapshot_permits::{SnapshotPermits, global_cap, validate};
        let cap = self.snapshot_cfg.snapshot_connection_cap();
        let most = u32::try_from(self.snapshot_cfg.max_parallel_tables.max(1))
            .unwrap_or(u32::MAX);
        validate(global_cap(), cap, ONLINE_BASE_CONNECTIONS, most).map_err(
            |e| SourceError::Incompatible {
                details: format!("source {}: {e}", self.id).into(),
            },
        )?;
        Ok(Arc::new(
            SnapshotPermits::acquire(
                &self.pipeline,
                cap,
                ONLINE_BASE_CONNECTIONS,
                cancel,
            )
            .await
            .map_err(|_| SourceError::Cancelled)?,
        ))
    }

    /// Where generation `control` (allocated at `version`) starts its
    /// stream on a server now at `now`: its sinks' floor when it holds one
    /// (of this lineage, not after now, not purged), else now.
    async fn stream_start(
        &self,
        conn: &mut Conn,
        version: u64,
        control: &GenerationControl,
        lineage: &str,
        now: MariadbGtidPosition,
    ) -> SourceResult<MariadbGtidPosition> {
        let Some(f) = control.floor.as_ref() else {
            return Ok(now);
        };
        let floor = match anchor_of(f).filter(|f| f.lineage == lineage) {
            Some(f)
                if matches!(
                    f.position.compare(&now),
                    deltaforge_core::CheckpointOrder::Before
                        | deltaforge_core::CheckpointOrder::Equal
                ) =>
            {
                f.position
            }
            _ => {
                return Err(self
                    .block_floor(
                        version,
                        control,
                        "sinks_position_incomparable",
                    )
                    .await);
            }
        };
        if purged(&floor, &purged_through(conn).await?) {
            return Err(self
                .block_floor(version, control, "sinks_position_purged")
                .await);
        }
        info!(source_id = %self.id, generation = control.generation, floor = %floor, "the snapshot's stream starts at the position its sinks hold");
        Ok(floor)
    }

    /// Start online generation `control` (design section 11, online): the
    /// connections, the anchor (the server's position now, read without
    /// any lock, or the sinks' floor), the DDL reader from it, the plan
    /// (after the anchor: a table created before it is planned), the seal
    /// and the start barrier. No read view is held: the rows are read in
    /// chunks while the stream runs from the anchor.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn start_online_generation(
        &self,
        version: u64,
        control: GenerationControl,
        inputs: &Inputs,
        lineage: &str,
        lower_case_table_names: u8,
        profile: super::server::ServerProfile,
        tx: &deltaforge_core::SourceTx,
        cancel: &CancellationToken,
        drift: &super::drift::Drift,
    ) -> SourceResult<OnlinePrep> {
        let queue = &inputs.queue;
        let run = format!("{:032x}", rand::random::<u128>());
        let permits = self.online_permits(cancel).await?;
        let opts = self.connect_opts()?;
        let mut conn = Conn::new(opts).await.map_err(sql)?;
        let now = binlog_position(&mut conn).await?;
        let start = self
            .stream_start(&mut conn, version, &control, lineage, now)
            .await?;
        let reader = Arc::new(DdlReader::spawn(
            ReaderTarget {
                url: self.dsn.clone(),
                server_id: self.server_id + 1,
                profile,
            },
            start.clone(),
            lower_case_table_names,
        ));
        let plan = self
            .plan_generation(&mut conn, version, &control, drift)
            .await?;
        let anchor = MariadbCheckpoint::new(lineage.to_string(), start)
            .with_commit_version(Some(crate::mysql::anchor_version(
                // After every version already written (a clock that went
                // back must not give the rows a lower one).
                crate::stored_commit_version(
                    inputs.checkpoints.as_ref(),
                    &inputs.source_id,
                    "mariadb",
                )
                .await
                .map_err(SourceError::Other)?,
            )));
        let (_, control) = queue
            .seal_and_run_as(
                version,
                &control,
                plan,
                EngineAnchor::Mariadb {
                    gtid: anchor.position.to_string(),
                    lineage: lineage.to_string(),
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
            anchor = %anchor.position,
            tables = control.plan.items,
            "online snapshot generation running"
        );
        // The start barrier: no row before the whole cohort entered it.
        let publisher = GenerationPublisher::new(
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
                .unwrap_or_else(|| other(e)));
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
            hold: anchor.position.clone(),
            anchor,
            cursor: Default::default(),
            seq: 0,
            permits,
            reader,
        })
    }

    /// Take over online generation `control` (another run's, interrupted)
    /// under a new run, where its sinks stand: the stream from the lowest
    /// sink's position (the anchor while a sink is at the start), the copy
    /// at its cursor, no chunk before the highest sink's position.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn resume_online_generation(
        &self,
        version: u64,
        control: GenerationControl,
        inputs: &Inputs,
        lineage: &str,
        lower_case_table_names: u8,
        profile: super::server::ServerProfile,
        cancel: &CancellationToken,
    ) -> SourceResult<OnlinePrep> {
        let resume =
            crate::snapshot_driver::chunked_resume(&inputs.input(), &control)
                .await
                .map_err(|e| {
                    crate::snapshot_driver::source_error(&self.id, e)
                })?;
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
            .and_then(anchor_of)
            .filter(|a| a.lineage == lineage)
            .ok_or_else(|| SourceError::Checkpoint {
                details: "an online generation records no MariaDB anchor of \
                          this lineage"
                    .into(),
            })?;
        let checkpoint = |raw: &[u8]| {
            MariadbCheckpoint::parse(raw)
                .ok()
                .filter(|c| c.lineage == lineage)
                .ok_or_else(|| SourceError::Checkpoint {
                    details: "a sink's snapshot progress is not a position of \
                              this lineage"
                        .into(),
                })
        };
        // The stream resumes at the sinks' position with its versions: the
        // versions given after the anchor continue, never go back to it.
        let from = resume.from.as_deref().map(checkpoint).transpose()?;
        let (start, start_version) = resumed_start(from, &anchor);
        let hold = match &resume.hold {
            Some(raw) => checkpoint(raw)?.position,
            None => anchor.position.clone(),
        };
        let opts = self.connect_opts()?;
        let mut conn = Conn::new(opts).await.map_err(sql)?;
        if purged(&start, &purged_through(&mut conn).await?) {
            return Err(SourceError::Incompatible {
                details: format!(
                    "source {}: online snapshot generation {} cannot resume: \
                     the server purged transactions after its sinks' \
                     position {start}",
                    self.id, control.generation
                )
                .into(),
            });
        }
        let reader = Arc::new(DdlReader::spawn(
            ReaderTarget {
                url: self.dsn.clone(),
                server_id: self.server_id + 1,
                profile,
            },
            start.clone(),
            lower_case_table_names,
        ));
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
            start: MariadbCheckpoint::new(lineage.to_string(), start)
                .with_commit_version(start_version),
            anchor,
            cursor: resume.cursor,
            seq: resume.seq,
            hold,
            permits,
            reader,
        })
    }

    /// The last step of a generation, once its stream is open: record the
    /// rows produced, then send the terminal barrier with the completing
    /// position. Only from here can the generation complete; a crash before
    /// it leaves the generation `running`, replaced at the next start.
    pub(crate) async fn finish_generation(
        &self,
        ran: &GenerationRun,
    ) -> SourceResult<()> {
        let queue = self.queue();
        let (version, control) = match queue.read().await {
            Ok(Some(crate::snapshot_queue::Stored::Current {
                version,
                control,
            })) => (version, *control),
            state => {
                return Err(self
                    .concurrent_owner(ran.generation, &ran.run)
                    .await
                    .unwrap_or_else(|| {
                        other(anyhow::anyhow!(
                            "the snapshot control record changed before the \
                             rows were produced: {state:?}"
                        ))
                    }));
            }
        };
        let produced = match queue
            .rows_produced(version, &control, &ran.run)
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
        let completing = MariadbCheckpoint {
            snapshot_completed: Some(produced.generation),
            snapshot_chain: Some(produced.snapshot_chain.clone()),
            ..ran.start.clone()
        }
        .to_bytes();
        if let Err(e) = ran.publisher.terminal(completing).await {
            return Err(self
                .concurrent_owner(ran.generation, &ran.run)
                .await
                .unwrap_or_else(|| other(e)));
        }
        info!(
            source_id = %self.id,
            generation = produced.generation,
            start = %ran.start.position,
            "snapshot rows produced; the stream continues from the anchor"
        );
        Ok(())
    }
}

/// The stream start of a completed generation, as this source's lineage
/// knows it (`None` when it records another lineage).
/// Where a resumed online generation's stream starts, and the version its
/// clock continues after: the sinks' position with its version (else the
/// anchor's), or the anchor.
fn resumed_start(
    from: Option<MariadbCheckpoint>,
    anchor: &MariadbCheckpoint,
) -> (MariadbGtidPosition, Option<u64>) {
    match from {
        Some(c) => (c.position, c.commit_version.or(anchor.commit_version)),
        None => (anchor.position.clone(), anchor.commit_version),
    }
}

pub(crate) fn completed_start(
    anchor: MariadbCheckpoint,
    lineage: &str,
    version: &mut Option<u64>,
) -> Option<MariadbGtidPosition> {
    *version = anchor.commit_version;
    (anchor.lineage == lineage).then_some(anchor.position)
}

#[cfg(test)]
mod version_tests {
    use super::*;

    const L: &str = "0123456789abcdef0123456789abcdef";

    fn at(gtid: &str, version: Option<u64>) -> MariadbCheckpoint {
        MariadbCheckpoint::new(
            L.into(),
            MariadbGtidPosition::parse(gtid).unwrap(),
        )
        .with_commit_version(version)
    }

    /// A resumed online generation continues the versions its sinks' position
    /// holds, never the older anchor's (which would give later transactions
    /// smaller versions than the ones already written).
    #[test]
    fn a_resume_continues_the_sinks_versions() {
        let anchor = at("0-1-5", Some(100));
        let (pos, v) = resumed_start(Some(at("0-1-9", Some(900))), &anchor);
        assert_eq!((pos.to_string(), v), ("0-1-9".to_string(), Some(900)));
        let (_, v) = resumed_start(Some(at("0-1-9", None)), &anchor);
        assert_eq!(v, Some(100));
        let (pos, v) = resumed_start(None, &anchor);
        assert_eq!((pos.to_string(), v), ("0-1-5".to_string(), Some(100)));
    }
}
