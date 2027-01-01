//! The MariaDB source (docs/specs/mariadb-design.md, section 10): the
//! binlog stream, snapshots (point in time and online) and table jobs.
//!
//! Startup: the server version and binlog settings, the topology lineage
//! (minted at the first start, then reused), the resume position (the
//! committed checkpoint, else the server's current position) and its check
//! against the server's GTID state. Then the DDL reader and the stream open
//! at that position. Each transaction is a TxBegin, its rows, a TxCommit at
//! its end; a table's schema is proven at its first rows (and after each
//! DDL that may change it) by [`prove`].

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use checkpoints::CheckpointStore;
use common::AllowList;
use deltaforge_config::OUTBOX_SCHEMA_SENTINEL;
use deltaforge_core::{
    CaptureBoundary, CaptureOrigin, CaptureStart, CheckpointMeta,
    CheckpointOrder, Event, Op, Source, SourceBoundary, SourceError,
    SourceHandle, SourceInfo, SourceItem, SourcePosition, SourceReady,
    SourceResult, SourceTx, Transaction, TypeMapping,
};
use mysql_async::Conn;
use mysql_async::prelude::Queryable;
use mysql_binlog_connector_rust::binlog_stream::BinlogStream;
use mysql_binlog_connector_rust::event::event_data::EventData;
use mysql_binlog_connector_rust::event::event_header::EventHeader;
use mysql_binlog_connector_rust::event::mariadb_event::MariadbGtid;
use mysql_binlog_connector_rust::event::table_map_event::TableMapEvent;
use storage::adapters::LineageDescriptor;
use storage::{ArcStorageBackend, DurableSchemaRegistry};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use super::checkpoint::{MariadbCheckpoint, compare_checkpoints};
use super::ddl_reader::{DdlReader, ReaderTarget};
use super::generation::{OnlinePrep, Start, completed_start};
use super::gtid_position::MariadbGtidPosition;
use super::lookback::{LOOKBACK, Lookback, MAX_KEYS};
use super::online;
use super::prover::{Proof, ProofLimits, prove};
use super::schema_cache::SchemaCache;
use super::server::{
    ServerProfile, check_local_domain, check_position, check_server,
    connect_checked, read_profile, same_cluster,
};
use crate::durable_checkpoint::{DurableWatermark, WmPos};
use crate::mysql::mysql_ddl_attribution::{
    BarrierScopeOf, DdlEffect, classify_mariadb, parse_server_version,
    same_name,
};
use crate::mysql::mysql_decode_pool::{Images, RowsJob};
use crate::mysql::mysql_event::{self, Outbox};
use crate::mysql::mysql_selection::{
    evaluate_candidates, loaded_of, unique_match,
};
use crate::mysql::mysql_signature::{Signature, Verdict, compare, is_full};
use crate::mysql::{LoadedSchema, MySqlTableSchema};
use crate::registry_scope::{SharedRegistryScope, establish_scope};
use crate::snapshot_generation::PersistedLineage;

/// Event types with no effect on the stream: STOP, INTVAR, RAND, USER_VAR.
const HARMLESS_UNPARSED: [u8; 4] = [3, 5, 13, 14];

/// Stream reconnects in a row before the source stops.
const MAX_RECONNECTS: u32 = 5;

/// How often the loop looks for a table job while no copy runs.
const JOB_POLL: Duration = Duration::from_secs(2);

/// A MariaDB stream source.
#[derive(Clone)]
pub struct MariadbSource {
    pub id: String,
    /// `mysql://user:password@host:port/` with the MySQL DSN options
    /// (`ssl-mode`, VERIFY_IDENTITY by default): every connection, the
    /// binlog dumps included, uses its TLS settings. Shared by every
    /// connection of the source: each one takes the value now when it
    /// connects, and a credential rotation replaces it once applied.
    pub dsn: crate::credentials::SharedDsn,
    pub tables: Vec<String>,
    pub tenant: String,
    pub pipeline: String,
    pub registry: Arc<DurableSchemaRegistry>,
    pub registry_scope: SharedRegistryScope,
    pub backend: ArcStorageBackend,
    pub type_mapping: TypeMapping,
    /// Replica server id of the stream's dump; the DDL reader uses the next
    /// one. Both must be unique on the server.
    pub server_id: u64,
    pub limits: ProofLimits,
    pub snapshot_cfg: deltaforge_config::SnapshotCfg,
    /// The pipeline's frozen sink cohort, set before the run.
    pub snapshot_cohort: crate::SnapshotCohortSlot,
    /// Identity options of concrete tables (`db.table`).
    pub table_options:
        std::collections::BTreeMap<String, deltaforge_config::TableOptions>,
    /// Outbox tables: their inserts carry `source.schema = "__outbox"`.
    pub outbox_tables: AllowList,
    /// Row-decoding threads: `None` derives them from the cores, `0`
    /// decodes on the source task.
    pub decode_workers: Option<usize>,
    /// The schema cache's byte bound: `None` derives it from the process's
    /// memory limit.
    pub selection_cache_bytes: Option<u64>,
    /// Controlled credential rotation, if configured.
    pub rotation: Option<Arc<crate::rotation_manager::RotationSpec>>,
    /// A table's changed schema after a failover: `halt` stops the source
    /// ([`super::drift`]).
    pub on_schema_drift: deltaforge_config::OnSchemaDrift,
}

fn sql_error(e: mysql_async::Error) -> SourceError {
    SourceError::Connect {
        details: e.to_string().into(),
    }
}

fn incompatible(details: String) -> SourceError {
    SourceError::Incompatible {
        details: details.into(),
    }
}

/// The open transaction (event group).
struct Group {
    gtid: MariadbGtid,
    standalone: bool,
    /// Rows of the group so far (the next row's ordinal).
    rows: u32,
    file: String,
    pos: u64,
}

/// One run's state.
struct Run<'a> {
    src: &'a MariadbSource,
    tx: SourceTx,
    lineage: String,
    allow: AllowList,
    lower_case_table_names: u8,
    /// The server profile of the start: every reconnect must match it.
    profile: ServerProfile,
    /// After the last whole transaction.
    position: MariadbGtidPosition,
    file: String,
    group: Option<Group>,
    table_maps: HashMap<u64, Arc<TableMapEvent>>,
    schemas: SchemaCache,
    /// Every item on its way to the coordinator, in order: held while
    /// events arrive back to back, rows decoded by the decode workers
    /// ([`mysql_event::Outbox`]).
    outbox: Outbox,
    server_version: Option<u32>,
    reader: Arc<DdlReader>,
    catalog: Conn,
    /// The failover drift checks ([`super::drift`]).
    drift: Arc<super::drift::Drift>,
    /// The running online copy, if any.
    chunked: Option<Box<online::ChunkDriver>>,
    /// The stream's recent keys while a copy runs ([`super::lookback`]).
    lookback: Option<Lookback>,
    /// The progress members every checkpoint carries while it runs.
    progress: Arc<str>,
    /// The topology id the lineage hashes (table job rows carry it).
    topology: [u8; 16],
    /// The signal table (`database`, `table`), if configured.
    signals: Option<(String, String)>,
    /// The commit versions of the stream's transactions (see
    /// `deltaforge_core::VersionClock`).
    version_clock: deltaforge_core::VersionClock,
    /// The open transaction's commit version.
    tx_version: Option<u64>,
    /// The last committed transaction's version (the checkpoint's).
    committed_version: Option<u64>,
}

impl MariadbSource {
    pub(super) fn connect_opts(&self) -> SourceResult<mysql_async::Opts> {
        super::opts_now(&self.dsn)
            .map_err(|e| SourceError::Connect { details: e.into() })
    }

    async fn conn(&self) -> SourceResult<Conn> {
        Conn::new(self.connect_opts()?).await.map_err(sql_error)
    }

    /// The topology lineage (its registry hash and topology id): the
    /// recorded one, else a new one. A lineage of another engine under this
    /// source id is refused.
    async fn lineage(&self) -> SourceResult<(String, [u8; 16])> {
        let recorded = storage::adapters::source_lineage::load(
            &self.backend,
            &self.tenant,
            &self.id,
        )
        .await
        .map_err(SourceError::Other)?;
        let descriptor = match recorded.map(|r| r.current.descriptor) {
            Some(d @ LineageDescriptor::Mariadb { .. }) => d,
            Some(other) => {
                return Err(SourceError::Lineage {
                    details: format!(
                        "source {} has the lineage of another engine: {other:?}",
                        self.id
                    )
                    .into(),
                });
            }
            None => {
                let topology = format!("{:032x}", rand::random::<u128>() | 1);
                LineageDescriptor::mariadb(&topology)
                    .map_err(SourceError::Other)?
            }
        };
        let topology = match &descriptor {
            LineageDescriptor::Mariadb { topology } => {
                super::topology_bytes(topology)
            }
            _ => None,
        }
        .ok_or_else(|| SourceError::Lineage {
            details: format!(
                "source {}: malformed topology {descriptor:?}",
                self.id
            )
            .into(),
        })?;
        let change = establish_scope(
            &self.backend,
            &self.registry_scope,
            &self.tenant,
            &self.id,
            descriptor,
        )
        .await
        .map_err(|e| SourceError::Other(anyhow::anyhow!("{e}")))?;
        Ok((change.scope.lineage().lineage_hash.clone(), topology))
    }

    // The run's channel, store and handle parts, as in the MySQL source.
    #[allow(clippy::too_many_arguments)]
    async fn run_inner(
        &self,
        tx: SourceTx,
        chkpt: Arc<dyn CheckpointStore>,
        cancel: CancellationToken,
        paused: Arc<AtomicBool>,
        pause_notify: Arc<Notify>,
        ready: SourceReady,
        boundary: CaptureBoundary,
    ) -> SourceResult<()> {
        let mut catalog = self.conn().await?;
        let profile = check_server(&mut catalog).await?;
        if let Some(g) = &profile.galera
            && !g.disallow_local_gtid
        {
            warn!(
                source_id = %self.id,
                cluster_domain = g.gtid_domain_id,
                "Galera node without wsrep_mode=DISALLOW_LOCAL_GTID: node-local \
                 transactions (DDL in RSU mode, DML with wsrep_on=OFF) get GTIDs \
                 of a domain only this node has, and a later failover to another \
                 node is then refused"
            );
        }
        let (lineage, topology) = self.lineage().await?;

        // The committed stream position, if the sinks hold one (a snapshot
        // position is the generation driver's).
        let stored = chkpt.get_raw(&self.id).await.map_err(|e| {
            SourceError::Checkpoint {
                details: format!("read the checkpoint: {e}").into(),
            }
        })?;
        let stream_resume = match &stored {
            Some(raw) if !super::checkpoint::is_snapshot(raw) => {
                let cp = MariadbCheckpoint::parse(raw).map_err(|e| {
                    SourceError::Checkpoint { details: e.into() }
                })?;
                if cp.lineage != lineage {
                    return Err(SourceError::Lineage {
                        details: format!(
                            "the checkpoint belongs to lineage {}, the source is {lineage}",
                            cp.lineage
                        )
                        .into(),
                    });
                }
                Some((cp.position, cp.commit_version))
            }
            _ => None,
        };

        let server = super::drift::identity(&mut catalog, &profile).await?;
        // A restart on another server: the same checks as a reconnect,
        // against the recorded server (a restart with another DSN is the
        // usual failover).
        let guard = |recorded: &super::drift::ServerIdentity| {
            let before = recorded.profile();
            same_cluster(&before, &profile)?;
            if let Some((p, _)) = &stream_resume {
                check_local_domain(&before, &profile, p)?;
            }
            Ok(())
        };
        let drift = super::drift::Drift::open(
            super::drift::DriftCfg {
                backend: Arc::clone(&self.backend),
                registry: Arc::clone(&self.registry),
                scope: self.registry_scope.clone(),
                tenant: &self.tenant,
                pipeline: &self.pipeline,
                source_id: &self.id,
                lineage: &lineage,
                halt: self.on_schema_drift
                    == deltaforge_config::OnSchemaDrift::Halt,
            },
            server,
            guard,
        )
        .await?;
        let lower_case_table_names: u8 = catalog
            .query_first("SELECT @@lower_case_table_names")
            .await
            .map_err(sql_error)?
            .unwrap_or(0);

        // The snapshot decision is the generation driver's: an incomplete
        // generation is replaced, never resumed as a stream; a completed one
        // streams.
        let (start, inputs) = self
            .decide_snapshot(&chkpt, PersistedLineage::Mariadb { topology })
            .await?;
        let mut generation_run = None;
        let mut online_prep: Option<OnlinePrep> = None;
        let mut start_version = None;
        let (position, origin) = match start {
            Start::Stream { completed_anchor } => {
                match (stream_resume, completed_anchor, &stored) {
                    (Some((p, v)), _, _) => {
                        start_version = v;
                        (p, CaptureOrigin::Resume)
                    }
                    (None, Some(anchor), _) => (
                        completed_start(anchor, &lineage, &mut start_version)
                            .ok_or_else(|| SourceError::Lineage {
                            details: "the completed snapshot belongs to \
                                          another lineage"
                                .into(),
                        })?,
                        CaptureOrigin::Snapshot,
                    ),
                    (None, None, None) => (
                        super::catalog::binlog_position(&mut catalog).await?,
                        CaptureOrigin::FirstStart,
                    ),
                    (None, None, Some(_)) => {
                        return Err(SourceError::Checkpoint {
                            details: format!(
                                "source {}: the sinks hold a snapshot position \
                                 and no generation completes it",
                                self.id
                            )
                            .into(),
                        });
                    }
                }
            }
            Start::Resume { version, control } => {
                let prep = self
                    .resume_online_generation(
                        version,
                        *control,
                        inputs.as_ref().expect("a generation has its inputs"),
                        &lineage,
                        lower_case_table_names,
                        profile.clone(),
                        &cancel,
                    )
                    .await?;
                let start = prep.start.position.clone();
                start_version = prep.start.commit_version;
                online_prep = Some(prep);
                (start, CaptureOrigin::Snapshot)
            }
            Start::Generation { version, control }
                if self.snapshot_cfg.strategy
                    == deltaforge_config::SnapshotStrategy::Online =>
            {
                info!(source_id = %self.id, generation = control.generation, "starting the online snapshot generation");
                let prep = self
                    .start_online_generation(
                        version,
                        *control,
                        inputs.as_ref().expect("a generation has its inputs"),
                        &lineage,
                        lower_case_table_names,
                        profile.clone(),
                        &tx,
                        &cancel,
                        &drift,
                    )
                    .await?;
                let start = prep.start.position.clone();
                start_version = prep.start.commit_version;
                online_prep = Some(prep);
                (start, CaptureOrigin::Snapshot)
            }
            Start::Generation { version, control } => {
                info!(source_id = %self.id, generation = control.generation, "starting the snapshot generation");
                let ran = self
                    .run_generation(
                        version,
                        *control,
                        inputs.as_ref().expect("a generation has its inputs"),
                        &lineage,
                        lower_case_table_names,
                        profile.clone(),
                        &tx,
                        &cancel,
                        &drift,
                    )
                    .await?;
                let start = ran.start.position.clone();
                start_version = ran.start.commit_version;
                generation_run = Some(ran);
                (start, CaptureOrigin::Snapshot)
            }
        };
        chkpt
            .initialize_sink_checkpoints(
                &self.id,
                &MariadbCheckpoint::new(lineage.clone(), position.clone())
                    .with_commit_version(start_version)
                    .to_bytes(),
            )
            .await
            .map_err(|e| SourceError::Checkpoint {
                details: format!("initialize the sink checkpoints: {e}").into(),
            })?;
        check_position(&mut catalog, &position, &profile).await?;

        let dump = self.dsn.clone();
        let reader = match (&generation_run, &online_prep) {
            (Some(ran), _) => Arc::clone(&ran.reader),
            (None, Some(prep)) => Arc::clone(&prep.reader),
            (None, None) => Arc::new(DdlReader::spawn(
                ReaderTarget {
                    url: dump.clone(),
                    server_id: self.server_id + 1,
                    profile: profile.clone(),
                },
                position.clone(),
                lower_case_table_names,
            )),
        };
        let mut stream =
            open_stream(dump.current().expose(), self.server_id, &position)
                .await?;
        info!(source_id = %self.id, position = %position, "mariadb stream open");
        let capture_start = CaptureStart::Mariadb {
            origin,
            lineage: Some(lineage.clone()),
            gtid: position.to_string(),
        };
        // A generation's rows are produced only once its stream is open;
        // its capture boundary is published when it completes.
        if let Some(ran) = &generation_run {
            self.finish_generation(ran).await?;
            crate::snapshot_driver::spawn_completion_watch(
                inputs.clone().expect("a generation has its inputs"),
                self.incidents(),
                Arc::clone(&self.snapshot_cohort),
                cancel.clone(),
                (boundary.clone(), capture_start.clone()),
            );
        }
        // An online copy starts once its stream is open; its capture
        // boundary is published when it completes.
        let mut chunk_rx = None;
        let mut chunked = None;
        let online = online_prep.is_some();
        if let Some(prep) = online_prep.take() {
            let watch = (
                inputs.clone().expect("a generation has its inputs"),
                self.incidents(),
                Arc::clone(&self.snapshot_cohort),
                cancel.clone(),
                (boundary.clone(), capture_start.clone()),
            );
            let (driver, rx) =
                online::ChunkDriver::start(online::ChunkedStart {
                    owner: online::Owner::Generation {
                        queue: self.queue(),
                        chain: prep.control.snapshot_chain.clone(),
                        generation: prep.control.generation,
                        anchor: prep.anchor,
                        on_terminal: Box::new(move || {
                            crate::snapshot_driver::spawn_completion_watch(
                                watch.0, watch.1, watch.2, watch.3, watch.4,
                            )
                        }),
                    },
                    run: prep.run,
                    lineage: prep.control.lineage.clone(),
                    cursor: prep.cursor,
                    seq: prep.seq,
                    hold: prep.hold,
                    chunk_size: self.snapshot_cfg.chunk_size,
                    max_window_keys: self.snapshot_cfg.max_window_keys,
                    page_size: self.snapshot_cfg.discovery_page_size,
                    lanes: self.snapshot_cfg.max_parallel_tables,
                    reader: online::Reader {
                        dsn: self.dsn.clone(),
                        source_id: self.id.clone(),
                        pipeline: self.pipeline.clone(),
                        tenant: self.tenant.clone(),
                        generation: prep.control.generation,
                        lineage: prep.control.lineage.clone(),
                        type_mapping: self.type_mapping,
                        registry: Arc::clone(&self.registry),
                        scope: self.registry_scope.clone(),
                        ddl: Arc::clone(&reader),
                        limits: self.limits,
                        visible_wait: self.limits.reader_wait,
                        drift: Arc::clone(&drift),
                    },
                    permits: prep.permits,
                })
                .map_err(SourceError::Other)?;
            chunked = Some(Box::new(driver));
            chunk_rx = Some(rx);
        }
        ready.mark();
        if generation_run.is_none() && !online {
            boundary.publish(capture_start);
        }

        let mut run = Run {
            src: self,
            tx,
            lineage,
            allow: AllowList::new(&self.tables),
            lower_case_table_names,
            profile,
            position,
            file: String::new(),
            group: None,
            table_maps: HashMap::new(),
            schemas: SchemaCache::new(
                &self.pipeline,
                &self.id,
                self.selection_cache_bytes,
            ),
            outbox: {
                let mut out =
                    Outbox::with_workers(self.decode_workers.unwrap_or_else(
                        crate::mysql::mysql_decode_pool::default_workers,
                    ));
                out.set_hold(true);
                out
            },
            server_version: None,
            reader,
            catalog,
            drift,
            progress: chunked
                .as_ref()
                .map_or_else(|| Arc::from(""), |d| d.members()),
            lookback: chunked.as_ref().map(|_| new_lookback()),
            chunked,
            topology,
            signals: crate::snapshot_jobs::split_table(
                &self.snapshot_cfg.signal_table,
            ),
            version_clock: deltaforge_core::VersionClock::after(start_version),
            tx_version: None,
            committed_version: start_version,
        };
        run.step().await?;
        let mut reconnects = 0u32;
        // Table jobs: a run id (a job records the run copying it) and a
        // timer, so an idle stream still takes them.
        let job_run = format!("{:032x}", rand::random::<u128>());
        let mut job_poll = tokio::time::interval(JOB_POLL);
        job_poll
            .set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // Controlled credential rotation, if configured.
        let mut rotation = match &self.rotation {
            Some(spec) => Some(super::rotation::MariadbRotation::spawn(
                spec,
                self.dsn.current(),
                self.id.clone(),
                self.pipeline.clone(),
                self.server_id,
                &cancel,
            )?),
            None => None,
        };
        // A rotated stream's first event, read next.
        let mut handed: Option<(EventHeader, EventData)> = None;
        // `Ok` only when cancelled.
        let loop_result: SourceResult<()> = async {
            loop {
                // A rows event a decode worker could not decode ends the
                // stream where it would have without workers.
                run.failed()?;
                if paused.load(Ordering::SeqCst) {
                    // Nothing held waits on a pause.
                    run.flush().await?;
                }
                while paused.load(Ordering::SeqCst) && !cancel.is_cancelled() {
                    let woken = pause_notify.notified();
                    if !paused.load(Ordering::SeqCst) {
                        break;
                    }
                    tokio::select! {
                        _ = woken => {}
                        _ = cancel.cancelled() => {}
                    }
                }
                // Rotation: Stage A beside the stream; Stage B between
                // transactions, with nothing held, so the new stream
                // resumes exactly after what was sent.
                if let Some(rt) = rotation.as_mut() {
                    rt.drive_preflight(
                        &run.position,
                        run.lower_case_table_names,
                        run.profile.clone(),
                    );
                    if run.group.is_none() && handed.is_none() && rt.has_ready() {
                        run.flush().await?;
                        let applied = rt
                            .apply(
                                &self.dsn,
                                stream,
                                &run.position,
                                run.lower_case_table_names,
                                run.profile.clone(),
                            )
                            .await?;
                        stream = applied.stream;
                        if let Some(conn) = applied.catalog {
                            let old = std::mem::replace(&mut run.catalog, conn);
                            let _ = old.disconnect().await;
                            // New credentials may reach another server.
                            run.observe_server().await?;
                        }
                        if applied.first.is_some() {
                            // No connection of the old credentials stays in
                            // use: the DDL reader reopens its dump too.
                            run.reader.renew();
                            handed = applied.first;
                        }
                    }
                }
                // Held items go out before the loop would wait: what is
                // already received is taken without waiting (both reads
                // are cancel-safe: the vendored channel keeps what it
                // read), so items go out in bursts and decode batches
                // span transactions.
                let early = if let Some(first) = handed.take() {
                    Some(Next::Read(Ok(first)))
                } else if run.outbox.is_empty() {
                    None
                } else {
                    tokio::select! {
                        biased;
                        Some(r) = crate::online_snapshot::recv(&mut chunk_rx) => Some(Next::Chunk(r)),
                        // Under a stream that never pauses, a candidate or a
                        // finished preflight is still taken.
                        _ = async {
                            match rotation.as_mut() {
                                Some(rt) => rt.wait_activity().await,
                                None => std::future::pending().await,
                            }
                        } => Some(Next::Rotation),
                        r = stream.read() => Some(Next::Read(r)),
                        () = std::future::ready(()) => None,
                    }
                };
                let next = match early {
                    Some(next) => next,
                    None => {
                        run.flush().await?;
                        let lookback_until = run.lookback_wait();
                        tokio::select! {
                            r = stream.read() => Next::Read(r),
                            () = tokio::time::sleep_until(lookback_until.unwrap_or_else(tokio::time::Instant::now)), if lookback_until.is_some() => Next::Lookback,
                            Some(r) = crate::online_snapshot::recv(&mut chunk_rx) => Next::Chunk(r),
                            _ = job_poll.tick(), if run.chunked.is_none() && run.group.is_none() => Next::Jobs,
                            _ = async {
                                match rotation.as_mut() {
                                    Some(rt) => rt.wait_activity().await,
                                    None => std::future::pending().await,
                                }
                            } => Next::Rotation,
                            _ = cancel.cancelled() => return Ok(()),
                        }
                    }
                };
                let read = match next {
                    Next::Read(r) => r,
                    Next::Chunk(r) => {
                        run.on_result(r).await?;
                        if run.chunked.is_none() {
                            chunk_rx = None;
                        }
                        continue;
                    }
                    Next::Rotation => continue,
                    Next::Lookback => {
                        run.step().await?;
                        if run.chunked.is_none() {
                            chunk_rx = None;
                        }
                        continue;
                    }
                    Next::Jobs => {
                        if let Some(rx) =
                            run.poll_jobs(&chkpt, &job_run, &cancel).await?
                        {
                            chunk_rx = Some(rx);
                        }
                        continue;
                    }
                };
                match read {
                    Ok((header, data)) => {
                        run.event(&header, data).await?;
                        if run.group.is_none() {
                            reconnects = 0;
                            run.step().await?;
                            if run.chunked.is_none() {
                                chunk_rx = None;
                            }
                        }
                    }
                    Err(e) => {
                        reconnects += 1;
                        if reconnects > MAX_RECONNECTS {
                            return Err(SourceError::Connect {
                                details: format!(
                                    "the binlog stream failed {MAX_RECONNECTS} times: {e}"
                                )
                                .into(),
                            });
                        }
                        warn!(source_id = %self.id, error = %e, "binlog stream lost, reconnecting");
                        run.abandon().await;
                        // Nothing held waits on a reconnect.
                        run.flush().await?;
                        tokio::select! {
                            _ = tokio::time::sleep(Duration::from_millis(200 << reconnects)) => {}
                            _ = cancel.cancelled() => return Ok(()),
                        }
                        // The reconnect may reach another server: a new
                        // catalog connection, checked before any event is
                        // read.
                        match connect_checked(
                            self.connect_opts()?,
                            &run.position,
                            run.lower_case_table_names,
                            &run.profile,
                        )
                        .await
                        {
                            Ok(conn) => run.catalog = conn,
                            Err(SourceError::Connect { details }) => {
                                warn!(source_id = %self.id, error = %details, "reconnect failed");
                                continue;
                            }
                            Err(e) => return Err(e),
                        }
                        match run.observe_server().await {
                            Ok(()) => {}
                            Err(SourceError::Connect { details }) => {
                                warn!(source_id = %self.id, error = %details, "reconnect failed");
                                continue;
                            }
                            Err(e) => return Err(e),
                        }
                        stream = match open_stream(
                            dump.current().expose(),
                            self.server_id,
                            &run.position,
                        )
                        .await
                        {
                            Ok(s) => s,
                            Err(e) => {
                                warn!(source_id = %self.id, error = %e, "reconnect failed");
                                continue;
                            }
                        };
                    }
                }
            }
        }
        .await;
        // What the loop held goes out on every exit, before the stop
        // checkpoint: exactly what was sent before a stop or a failure
        // without holding (a closed channel drops it, as it would have
        // then). A rows event a decode worker could not decode came before
        // anything the loop did after it: that failure is the result.
        if let Some(rt) = rotation.take() {
            rt.shutdown().await;
        }
        run.outbox.set_hold(false);
        mysql_event::flush(&run.tx, &mut run.outbox).await;
        if let Some(e) = run.outbox.take_failure() {
            return Err(e);
        }
        loop_result?;
        run.stop(chkpt.as_ref()).await
    }
}

/// What the run loop takes next.
enum Next {
    Read(
        Result<
            (EventHeader, EventData),
            mysql_binlog_connector_rust::binlog_error::BinlogError,
        >,
    ),
    Chunk(online::ChunkResult),
    Jobs,
    /// The online copy may ask for chunks again ([`super::lookback`]).
    Lookback,
    /// A rotation candidate or a finished preflight.
    Rotation,
}

async fn open_stream(
    dsn: &str,
    server_id: u64,
    position: &MariadbGtidPosition,
) -> SourceResult<BinlogStream> {
    super::session::open_dump(dsn, server_id, position, Duration::from_secs(10))
        .await
        .map_err(|e| SourceError::Connect { details: e.into() })
}

fn ts_ms(header: &EventHeader) -> i64 {
    i64::from(header.timestamp) * 1000
}

impl Run<'_> {
    /// The checkpoint after the last whole transaction (with a running
    /// online copy's progress).
    fn checkpoint(&self) -> CheckpointMeta {
        self.checkpoint_at(&self.position)
    }

    fn checkpoint_at(&self, pos: &MariadbGtidPosition) -> CheckpointMeta {
        crate::mysql::mysql_helpers::with_members(
            CheckpointMeta::from_vec(
                MariadbCheckpoint::new(self.lineage.clone(), pos.clone())
                    .with_commit_version(self.committed_version)
                    .to_bytes(),
            ),
            &self.progress,
        )
    }

    /// A reader result, then a step of the online copy.
    async fn on_result(
        &mut self,
        result: online::ChunkResult,
    ) -> SourceResult<()> {
        if let Some(d) = self.chunked.as_mut() {
            crate::online_snapshot::accept(d, &self.src.id, result)?;
        }
        self.step().await
    }

    /// With no copy running, at a transaction boundary: a table job pass
    /// (a failed pass is logged and tried again at the next one). A started
    /// job's copy becomes the running one; its results arrive on the
    /// returned channel.
    async fn poll_jobs(
        &mut self,
        chkpt: &Arc<dyn CheckpointStore>,
        job_run: &str,
        cancel: &CancellationToken,
    ) -> SourceResult<Option<tokio::sync::mpsc::Receiver<online::ChunkResult>>>
    {
        let polled = self
            .src
            .poll_jobs(super::jobs::JobCtx {
                chkpt,
                run: job_run,
                lineage: &self.lineage,
                topology: self.topology,
                conn: &mut self.catalog,
                ddl: Arc::clone(&self.reader),
                position: &self.position,
                cancel,
                drift: &self.drift,
            })
            .await;
        match polled {
            Ok(Some((driver, rx))) => {
                self.progress = driver.members();
                self.chunked = Some(driver);
                self.lookback.get_or_insert_with(new_lookback);
                self.step().await?;
                Ok(Some(rx))
            }
            Ok(None) => Ok(None),
            // A schema drift halt (an incident) stops the source.
            Err(e) if e.draft().is_some() => Err(e),
            Err(e) => {
                warn!(source_id = %self.src.id, error = %e, "snapshot jobs not polled");
                Ok(None)
            }
        }
    }

    /// Rows of the signal table: inserted rows ask for (or cancel) table
    /// jobs; nothing of them is delivered.
    async fn signal(&mut self, tm: &TableMapEvent, images: &Images) {
        let Images::Insert { included, rows } = images else {
            return;
        };
        let loaded = match self.schema(tm).await {
            Ok(l) => l,
            Err(e) => {
                warn!(source_id = %self.src.id, error = %e, "signal table schema not loaded; signal ignored");
                return;
            }
        };
        let jobs = self.src.jobs();
        for (id, kind, data) in crate::mysql::mysql_signal::signal_rows(
            &self.src.id,
            &loaded.schema.columns,
            included,
            rows,
        ) {
            crate::snapshot_jobs::on_signal(
                &jobs,
                &self.src.id,
                crate::snapshot_jobs::JobOrigin::SignalTable,
                id,
                &kind,
                data,
            )
            .await;
        }
    }

    /// When the online copy may ask for chunks again, if it waits for its
    /// lookback ([`super::lookback`]) at a transaction boundary.
    fn lookback_wait(&self) -> Option<tokio::time::Instant> {
        if self.chunked.is_none() || self.group.is_some() {
            return None;
        }
        let at = self.lookback.as_ref()?.chunks_from();
        (at > tokio::time::Instant::now()).then_some(at)
    }

    /// Drive the online copy ([`crate::online_snapshot::drive`]).
    async fn step(&mut self) -> SourceResult<()> {
        let Some(mut d) = self.chunked.take() else {
            return Ok(());
        };
        let r = crate::online_snapshot::drive(&mut d, self).await;
        if d.is_done() {
            self.progress = Arc::from("");
            self.lookback = None;
        } else {
            self.chunked = Some(d);
        }
        r
    }

    /// A clean stop. A store that does not keep per-sink checkpoints gets
    /// the position after the last whole transaction (its sinks' commits
    /// never reach it); a per-sink store is never written here, so the
    /// resume position is what every sink acknowledged.
    async fn stop(&self, chkpt: &dyn CheckpointStore) -> SourceResult<()> {
        if !chkpt.manages_per_sink_checkpoints() {
            chkpt
                .put_raw(&self.src.id, self.checkpoint().as_bytes())
                .await
                .map_err(|e| SourceError::Checkpoint {
                    details: format!("write the stop checkpoint: {e}").into(),
                })?;
        }
        Ok(())
    }

    /// Emit `item` after everything emitted before it.
    async fn send(&mut self, item: SourceItem) -> SourceResult<()> {
        if mysql_event::emit(&self.tx, &mut self.outbox, item).await {
            Ok(())
        } else {
            Err(SourceError::Cancelled)
        }
    }

    /// Send everything emitted so far; a decode failure among it is the
    /// result.
    async fn flush(&mut self) -> SourceResult<()> {
        if !mysql_event::flush(&self.tx, &mut self.outbox).await {
            return Err(SourceError::Cancelled);
        }
        self.failed()
    }

    /// The decode failure a worker found, once.
    fn failed(&mut self) -> SourceResult<()> {
        match self.outbox.take_failure() {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// The stream was lost inside a transaction: it is sent again in full
    /// after the reconnect.
    async fn abandon(&mut self) {
        // The transaction is read again and gets the same version again.
        self.version_clock =
            deltaforge_core::VersionClock::after(self.committed_version);
        self.tx_version = None;
        if let Some(g) = self.group.take() {
            let _ = self
                .send(SourceItem::TxAbort {
                    tx_id: g.gtid.to_string(),
                })
                .await;
        }
        self.table_maps.clear();
        // Every open chunk is read again.
        if let Some(d) = self.chunked.as_mut() {
            d.discard();
        }
    }

    async fn event(
        &mut self,
        header: &EventHeader,
        data: EventData,
    ) -> SourceResult<()> {
        match data {
            EventData::FormatDescription(fde) => {
                self.server_version = parse_server_version(&fde.server_version);
            }
            EventData::Rotate(r) => self.file = r.binlog_filename,
            EventData::MariadbGtid(g) => {
                if let Some(open) = &self.group {
                    return Err(framing(format!(
                        "GTID {} inside the open transaction {}",
                        g.gtid, open.gtid
                    )));
                }
                if g.xa() {
                    return Err(incompatible(format!(
                        "XA transaction {} (not supported yet)",
                        g.gtid
                    )));
                }
                // Its commit version: MariaDB writes no commit time finer
                // than the event's seconds.
                self.tx_version = Some(
                    self.version_clock
                        .next(u64::from(header.timestamp) * 1_000_000),
                );
                self.group = Some(Group {
                    gtid: g.gtid,
                    standalone: g.standalone(),
                    rows: 0,
                    file: self.file.clone(),
                    pos: u64::from(header.next_event_position),
                });
                self.send(SourceItem::TxBegin {
                    tx_id: g.gtid.to_string(),
                })
                .await?;
            }
            EventData::TableMap(tm) => {
                self.table_maps.insert(tm.table_id, tm);
            }
            EventData::WriteRows(w) => {
                let images = Images::Insert {
                    included: w.included_columns,
                    rows: w.rows.into_iter().map(|r| r.column_values).collect(),
                };
                self.rows(header, w.table_id, Op::Create, images).await?;
            }
            EventData::UpdateRows(u) => {
                let images = Images::Update {
                    before: u.included_columns_before,
                    after: u.included_columns_after,
                    rows: u
                        .rows
                        .into_iter()
                        .map(|(b, a)| (b.column_values, a.column_values))
                        .collect(),
                };
                self.rows(header, u.table_id, Op::Update, images).await?;
            }
            EventData::DeleteRows(d) => {
                let images = Images::Delete {
                    included: d.included_columns,
                    rows: d.rows.into_iter().map(|r| r.column_values).collect(),
                };
                self.rows(header, d.table_id, Op::Delete, images).await?;
            }
            EventData::Query(q) => {
                let Some(group) = &self.group else {
                    return Err(framing(format!(
                        "a statement outside a transaction: {:.80}",
                        q.query
                    )));
                };
                let upper = q.query.trim().to_ascii_uppercase();
                let ends = group.standalone
                    || upper == "COMMIT"
                    || upper == "ROLLBACK";
                let tx = group.gtid;
                let effect = classify_mariadb(
                    &q.query,
                    Some(&q.schema),
                    self.server_version,
                );
                self.invalidate(&effect);
                if let Some(d) = self.chunked.as_mut() {
                    crate::mysql::mysql_online::note_statement_in(
                        d.windows(),
                        &effect,
                        self.lower_case_table_names,
                        Some(tx),
                        &self.src.id,
                    );
                }
                if ends {
                    self.commit().await?;
                }
            }
            EventData::Xid(_) => self.commit().await?,
            EventData::AnnotateRows(_)
            | EventData::HeartBeat
            | EventData::MariadbGtidList(_)
            | EventData::BinlogCheckpoint(_)
            | EventData::RowsQuery(_) => {}
            EventData::NotSupported
                if HARMLESS_UNPARSED.contains(&header.event_type) => {}
            _ => {
                return Err(framing(format!(
                    "binlog event type {} is not expected in a MariaDB stream",
                    header.event_type
                )));
            }
        }
        Ok(())
    }

    /// The catalog connection reaches the server the stream reads from
    /// (after a reconnect or a rotation): another server is a failover,
    /// and every schema the stream holds is proven again on it.
    async fn observe_server(&mut self) -> SourceResult<()> {
        // The server the stream is on from now: the next reconnect is
        // checked against it.
        self.profile = read_profile(&mut self.catalog).await?;
        let server =
            super::drift::identity(&mut self.catalog, &self.profile).await?;
        if self.drift.observe(server, &self.position).await? {
            self.schemas.clear();
        }
        Ok(())
    }

    /// Forget the schemas a DDL may change.
    fn invalidate(&mut self, effect: &DdlEffect) {
        let lc = self.lower_case_table_names;
        match effect {
            DdlEffect::Tables(ts) => self.schemas.retain(|db, table| {
                !ts.iter().any(|t| {
                    same_name(&t.db, db, lc) && same_name(&t.table, table, lc)
                })
            }),
            DdlEffect::Barrier(BarrierScopeOf::Database(d)) => {
                self.schemas.retain(|db, _| !same_name(d, db, lc))
            }
            DdlEffect::Barrier(BarrierScopeOf::Lineage) => self.schemas.clear(),
            DdlEffect::None | DdlEffect::SameShape(_) => {}
        }
    }

    async fn commit(&mut self) -> SourceResult<()> {
        let Some(group) = self.group.take() else {
            return Err(framing("a transaction end without a GTID".into()));
        };
        self.position
            .apply(group.gtid)
            .map_err(|e| SourceError::Lineage { details: e.into() })?;
        self.committed_version = self.tx_version.take();
        // Verdicts are asked for rows at this position or later; a running
        // online copy proves its chunks from earlier positions.
        if self.chunked.is_none() {
            self.reader.trim(&self.position);
        }
        // Watermark and checkpoint describe the same commit boundary; while
        // an online copy runs, it is a position of that copy.
        let durable_watermark = match &self.chunked {
            Some(d) => d.watermark(&self.position, false),
            None => Some(Arc::from(
                DurableWatermark::new(
                    PersistedLineage::Mariadb {
                        topology: self.topology,
                    },
                    WmPos::MariadbGtid {
                        position: self.position.to_string(),
                    },
                )
                .to_bytes(),
            )),
        };
        let boundary = SourceBoundary {
            checkpoint: self.checkpoint(),
            durable_watermark,
        };
        self.send(SourceItem::TxCommit {
            tx_id: group.gtid.to_string(),
            boundary,
        })
        .await
    }

    /// The schema of the table of `tm` for rows at the current position.
    async fn schema(
        &mut self,
        tm: &TableMapEvent,
    ) -> SourceResult<Arc<LoadedSchema>> {
        let (db, table) = (tm.database_name.as_str(), tm.table_name.as_str());
        let key = (db.to_string(), table.to_string());
        if let Some(s) = self.schemas.get(&key) {
            return Ok(s);
        }
        let src = self.src;
        let proof = prove(
            &self.reader,
            &mut self.catalog,
            db,
            table,
            &self.position,
            src.limits,
        )
        .await?;
        let loaded = match proof {
            Proof::Proven(captured) => {
                let Some(schema) = captured.schema else {
                    return Err(SourceError::Schema {
                        details: format!(
                            "{db}.{table} has rows at {} but no catalog entry",
                            self.position
                        )
                        .into(),
                    });
                };
                self.drift.check(db, table, &schema).await?;
                self.register(db, table, schema).await?
            }
            Proof::Changed { ddl, captured } => {
                let unproven = format!(
                    "the schema of {db}.{table} at {} cannot be proven: DDL {ddl} \
                     changed it before the catalog could be read",
                    self.position
                );
                if !is_full(tm) {
                    return Err(SourceError::Schema {
                        details: unproven.into(),
                    });
                }
                self.select_by_signature(tm, captured.schema, &unproven)
                    .await?
            }
        };
        self.schemas.insert(key, Arc::clone(&loaded));
        Ok(loaded)
    }

    /// Register a captured shape of `db`.`table` at the current position.
    async fn register(
        &self,
        db: &str,
        table: &str,
        schema: MySqlTableSchema,
    ) -> SourceResult<Arc<LoadedSchema>> {
        let src = self.src;
        let scope = src.registry_scope.current()?;
        let fingerprint = schema_registry::SourceSchema::fingerprint(&schema);
        let json = serde_json::to_value(&schema)
            .map_err(|e| SourceError::Other(e.into()))?;
        let registered = src
            .registry
            .register_version(
                &scope.key(db, table),
                &fingerprint,
                &json,
                Some(
                    &MariadbCheckpoint::new(
                        self.lineage.clone(),
                        self.position.clone(),
                    )
                    .to_bytes(),
                ),
            )
            .await
            .map_err(SourceError::Other)?;
        Ok(Arc::new(LoadedSchema::new(
            schema,
            registered.version,
            fingerprint.into(),
            registered.sequence,
        )))
    }

    /// Rows whose shape a DDL changed before the catalog read, under FULL
    /// metadata: the one recorded version the table map's signature
    /// matches (as the MySQL source selects). The captured, later shape is
    /// recorded first, so it is a candidate too. Not durable: a restart
    /// selects again, and recorded versions only add, so a later run can
    /// refuse but never select another version.
    async fn select_by_signature(
        &self,
        tm: &TableMapEvent,
        captured: Option<MySqlTableSchema>,
        unproven: &str,
    ) -> SourceResult<Arc<LoadedSchema>> {
        let (db, table) = (tm.database_name.as_str(), tm.table_name.as_str());
        // A table with no catalog entry any more has nothing to compare.
        if let Some(schema) = captured {
            self.drift.check(db, table, &schema).await?;
            self.register(db, table, schema).await?;
        }
        let src = self.src;
        let key = src.registry_scope.current()?.key(db, table);
        let registry: &DurableSchemaRegistry = &src.registry;
        let high_water = registry
            .get_latest(&key)
            .await
            .map_err(SourceError::Other)?
            .map_or(0, |v| v.version);
        let (candidates, _) =
            evaluate_candidates(registry, &key, high_water, &Signature::of(tm))
                .await
                .map_err(SourceError::Other)?;
        let (version, _) =
            unique_match(&candidates).map_err(|why| SourceError::Schema {
                details: format!(
                    "{unproven}, and its table map selects no recorded \
                     version: {why}"
                )
                .into(),
            })?;
        let v = registry
            .get_version(&key, version)
            .await
            .map_err(SourceError::Other)?
            .ok_or_else(|| {
                SourceError::Other(anyhow::anyhow!(
                    "version {version} of {db}.{table} is missing"
                ))
            })?;
        let loaded = loaded_of(&v).map_err(SourceError::Other)?;
        warn!(source_id = %src.id, %db, %table, version, "schema version selected by its FULL table map signature");
        Ok(Arc::new(loaded))
    }

    async fn rows(
        &mut self,
        header: &EventHeader,
        table_id: u64,
        op: Op,
        images: Images,
    ) -> SourceResult<()> {
        let Some(tm) = self.table_maps.get(&table_id).cloned() else {
            return Err(framing(format!(
                "rows of unmapped table id {table_id}"
            )));
        };
        if self.group.is_none() {
            return Err(framing("rows outside a transaction".into()));
        }
        if self
            .signals
            .as_ref()
            .is_some_and(|(d, t)| *d == tm.database_name && *t == tm.table_name)
        {
            self.signal(&tm, &images).await;
            return Ok(());
        }
        if !self.allow.matches(&tm.database_name, &tm.table_name) {
            return Ok(());
        }
        let loaded = self.schema(&tm).await?;
        // Every field the table map carries must agree with the shape.
        if let Verdict::Mismatch(why) = compare(&loaded.schema, &tm) {
            return Err(SourceError::Schema {
                details: format!(
                    "{}.{}: schema version {} contradicts the binlog rows ({why})",
                    tm.database_name, tm.table_name, loaded.registry_version
                )
                .into(),
            });
        }
        // Inside a transaction a row's checkpoint is the boundary before it.
        let checkpoint = self.checkpoint();
        let group = self.group.as_mut().expect("checked above");
        let transaction_gtid = group.gtid;
        let transaction = Transaction {
            id: group.gtid.to_string(),
            total_order: None,
            data_collection_order: None,
            split: false,
        };
        // Every row change of an outbox table is tagged: the outbox
        // processor publishes inserts and drops updates and deletes.
        let is_outbox = !self.src.outbox_tables.is_empty()
            && self
                .src
                .outbox_tables
                .matches(&tm.database_name, &tm.table_name);
        let mut shells = Vec::with_capacity(images.rows());
        for _ in 0..images.rows() {
            let ordinal = group.rows;
            group.rows += 1;
            let source = SourceInfo {
                version: concat!("deltaforge-", env!("CARGO_PKG_VERSION"))
                    .to_string(),
                connector: "mariadb".to_string(),
                name: self.src.pipeline.clone(),
                ts_ms: ts_ms(header),
                db: tm.database_name.clone(),
                schema: is_outbox.then(|| OUTBOX_SCHEMA_SENTINEL.to_string()),
                table: tm.table_name.clone(),
                snapshot: None,
                position: SourcePosition::mysql(
                    group.gtid.server_id,
                    Some(group.gtid.to_string()),
                    Some(group.file.clone()),
                    Some(group.pos),
                    Some(ordinal),
                )
                .with_commit_version(self.tx_version),
            };
            let id = deltaforge_core::EventId::mariadb_row(
                group.gtid.domain_id,
                group.gtid.server_id,
                group.gtid.sequence,
                ordinal,
            );
            let mut ev = Event::new_row(
                id,
                source,
                op,
                None,
                None,
                self.src.type_mapping,
                ts_ms(header),
                0, // sized after decode (`RowsJob::fill`)
            )
            .with_tenant(self.src.tenant.clone())
            .with_checkpoint(checkpoint.clone());
            ev.transaction = Some(transaction.clone());
            ev.schema_version = Some(loaded.fingerprint.to_string());
            ev.schema_sequence = Some(loaded.sequence);
            shells.push(ev);
        }
        if let Some(window) = self
            .chunked
            .as_mut()
            .and_then(|d| d.window_on(&tm.database_name, &tm.table_name))
        {
            crate::mysql::mysql_online::note_images(
                window,
                Some(transaction_gtid),
                &loaded.decoder,
                &images,
            );
        }
        if let Some(lookback) = self.lookback.as_mut() {
            let src = self.src;
            let (db, table) = (&tm.database_name, &tm.table_name);
            if lookback.knows(db, table, loaded.sequence, || {
                src.plan_identity(db, table, &loaded.schema).ok()
            }) {
                let keys = lookback.cols(db, table).and_then(|cols| {
                    crate::mysql::mysql_online::image_keys(
                        &loaded.decoder,
                        cols,
                        &images,
                    )
                });
                lookback.record(
                    tokio::time::Instant::now(),
                    db,
                    table,
                    transaction_gtid,
                    keys.unwrap_or_else(|| vec![None]),
                );
            }
        }
        let job = RowsJob {
            decoder: Arc::clone(&loaded.decoder),
            source_id: self.src.id.clone(),
            table: format!("{}.{}", tm.database_name, tm.table_name),
            images,
            shells,
        };
        if self.outbox.parallel() {
            if !mysql_event::queue_rows(&self.tx, &mut self.outbox, job).await {
                return Err(SourceError::Cancelled);
            }
            return self.failed();
        }
        for ev in job.fill()? {
            self.send(SourceItem::event(ev)).await?;
        }
        Ok(())
    }
}

/// A new lookback record ([`super::lookback`]).
fn new_lookback() -> Lookback {
    Lookback::new(tokio::time::Instant::now(), LOOKBACK, MAX_KEYS)
}

impl crate::online_snapshot::Stream<online::Mdb> for Run<'_> {
    /// At a boundary: the last committed transaction's version; the
    /// current time when the stream has committed none yet.
    fn commit_version(&mut self, _pos: &MariadbGtidPosition) -> u64 {
        match self.committed_version {
            Some(v) => v,
            None => {
                let v =
                    self.version_clock.next(crate::mysql::anchor_version(None));
                self.committed_version = Some(v);
                v
            }
        }
    }

    fn source_id(&self) -> &str {
        &self.src.id
    }

    fn pipeline(&self) -> &str {
        &self.src.pipeline
    }

    fn at_tx_boundary(&self) -> bool {
        self.group.is_none()
    }

    fn position(&self) -> MariadbGtidPosition {
        self.position.clone()
    }

    fn seen(&self) -> MariadbGtidPosition {
        let mut seen = self.position.clone();
        if let Some(g) = &self.group {
            // The open transaction was received too (in strict mode its
            // GTID follows the position).
            let _ = seen.apply(g.gtid);
        }
        seen
    }

    fn received(&mut self, _pos: &MariadbGtidPosition) {
        // The stream's position is what it handed over: nothing to move.
    }

    fn chunks_allowed(&self) -> bool {
        self.lookback
            .as_ref()
            .is_none_or(|l| tokio::time::Instant::now() >= l.chunks_from())
    }

    fn open_window(
        &mut self,
        window: &mut crate::online_snapshot::Window<online::Mdb>,
    ) {
        if let Some(l) = self.lookback.as_mut() {
            l.seed(tokio::time::Instant::now(), window);
        }
    }

    fn set_progress(&mut self, members: Option<Arc<str>>) {
        self.progress = members.unwrap_or_else(|| Arc::from(""));
    }

    fn checkpoint_at(&self, pos: &MariadbGtidPosition) -> CheckpointMeta {
        Run::checkpoint_at(self, pos)
    }

    fn completing(
        &self,
        pos: &MariadbGtidPosition,
        generation: u64,
        chain: &str,
    ) -> CheckpointMeta {
        CheckpointMeta::from_vec(
            MariadbCheckpoint {
                snapshot_completed: Some(generation),
                snapshot_chain: Some(chain.to_string()),
                ..MariadbCheckpoint::new(self.lineage.clone(), pos.clone())
            }
            .to_bytes(),
        )
    }

    async fn send(&mut self, item: SourceItem) -> Result<(), ()> {
        if mysql_event::emit(&self.tx, &mut self.outbox, item).await {
            Ok(())
        } else {
            Err(())
        }
    }
}

fn framing(details: String) -> SourceError {
    SourceError::Other(anyhow::anyhow!("mariadb binlog: {details}"))
}

#[async_trait::async_trait]
impl Source for MariadbSource {
    async fn run_queue(
        &self,
        tx: SourceTx,
        chkpt: Arc<dyn CheckpointStore>,
    ) -> SourceHandle {
        let cancel = CancellationToken::new();
        let paused = Arc::new(AtomicBool::new(false));
        let pause_notify = Arc::new(Notify::new());
        let ready = SourceReady::new();
        let boundary = CaptureBoundary::new();
        let this = self.clone();
        let (c, p, n, r, b) = (
            cancel.clone(),
            Arc::clone(&paused),
            Arc::clone(&pause_notify),
            ready.clone(),
            boundary.clone(),
        );
        let join = tokio::spawn(async move {
            let res = this.run_inner(tx, chkpt, c, p, n, r, b).await;
            if let Err(e) = &res {
                tracing::error!(error = ?e, "mariadb source ended with an error");
            }
            res
        });
        SourceHandle {
            cancel,
            paused,
            pause_notify,
            join,
            ready,
            boundary,
        }
    }

    fn compare_checkpoints(&self, a: &[u8], b: &[u8]) -> CheckpointOrder {
        compare_checkpoints(a, b)
    }

    fn checkpoint_generation_start(
        &self,
        prev: Option<&[u8]>,
        start: &deltaforge_core::GenerationStart,
    ) -> deltaforge_core::CheckpointStart {
        let lineage = self
            .registry_scope
            .current()
            .ok()
            .map(|s| s.lineage().lineage_hash.clone());
        crate::snapshot_position::checkpoint_start(
            &super::checkpoint::MariadbOrder,
            prev,
            lineage.as_deref(),
            start,
        )
    }

    fn checkpoint_is_snapshot(&self, raw: &[u8]) -> bool {
        super::checkpoint::is_snapshot(raw)
    }

    fn set_snapshot_cohort(&self, cohort: deltaforge_core::SnapshotCohort) {
        self.snapshot_cohort.lock().expect("not poisoned").cohort =
            Some(cohort);
    }

    fn resume_exclusions(&self) -> Vec<String> {
        self.snapshot_cohort
            .lock()
            .expect("not poisoned")
            .resume_exclusions
            .clone()
    }
}
