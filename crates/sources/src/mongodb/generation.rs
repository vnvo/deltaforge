//! A MongoDB source's snapshot generations: the start decision, the plan,
//! and the online start and resume (the online copy itself is
//! [`super::online`], driven by the stream). The engine-neutral generation
//! layer (queue, driver, publisher, permits, completion watch) is the other
//! sources'.

use std::sync::Arc;

use checkpoints::CheckpointStore;
use deltaforge_config::SnapshotMode;
use deltaforge_core::{SourceError, SourceResult};
use mongodb::Client;
use mongodb::bson::doc;
use tokio_util::sync::CancellationToken;
use tracing::info;

use super::checkpoint::{MongoCheckpoint, MongodbOrder, anchor_of};
use super::online::MongoPos;
use super::selection::Selection;
use super::source::MongodbSource;
use crate::durable_checkpoint::CursorKind;
use crate::snapshot_generation::PersistedLineage;
use crate::snapshot_publish::GenerationPublisher;
use crate::snapshot_queue::{
    EngineAnchor, GenerationControl, ITEM_FORMAT, PlanItem, PlanSummary,
    QueueStore,
};

/// What a MongoDB generation start or completion check reads.
pub(crate) type Inputs = crate::snapshot_driver::GenerationInputs<MongodbOrder>;

/// The snapshot connections an online generation cannot start without:
/// its first lane's reader.
const ONLINE_BASE_CONNECTIONS: u32 = 1;

/// The row shape of every MongoDB table (no schema registry yet): the
/// `_id` key column and the whole document.
pub(crate) const MONGODB_ROW_SIGNATURE: &str = "mongodb:1:_id,document";

/// The plan item of collection `coll` of database `db`.
pub(crate) fn plan_item(db: &str, coll: &str) -> PlanItem {
    PlanItem {
        item_format: ITEM_FORMAT,
        qualifier: db.to_string(),
        table: coll.to_string(),
        identity: serde_json::json!(["_id"]),
        cursor_kind: CursorKind::Unsigned,
        schema_version: 0,
        signature: MONGODB_ROW_SIGNATURE.to_string(),
        carried: false,
    }
}

/// The selected collections that exist now, in order: plain collections
/// only (no view, no time series, no `system.*`).
pub(crate) async fn selected_collections(
    client: &Client,
    sel: &Selection,
) -> SourceResult<Vec<(String, String)>> {
    let mut out = Vec::new();
    for db in sel.databases() {
        let names = client
            .database(&db)
            .list_collection_names()
            .filter(doc! {"type": "collection"})
            .await
            .map_err(|e| {
                other(anyhow::anyhow!("list the collections of {db}: {e}"))
            })?;
        for name in names {
            if !name.starts_with("system.") && sel.matches(&db, &name) {
                out.push((db.clone(), name));
            }
        }
    }
    out.sort();
    Ok(out)
}

/// What a start decided for the snapshot.
pub(crate) enum Start {
    /// Stream; `completed_anchor` is the anchor of the completed generation
    /// (the stream starts there when no sink holds a stream position yet).
    Stream {
        completed_anchor: Option<MongoCheckpoint>,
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
    pub anchor: MongoCheckpoint,
    pub cursor: crate::snapshot_position::ChunkCursor,
    pub seq: u64,
    /// No chunk is emitted before the stream reaches it.
    pub hold: MongoPos,
    pub permits: Arc<crate::snapshot_permits::SnapshotPermits>,
    /// Where the stream starts: the anchor, or the lowest sink's position.
    pub start: MongoCheckpoint,
}

fn other(e: impl Into<anyhow::Error>) -> SourceError {
    SourceError::Other(e.into())
}

impl MongodbSource {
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

    /// The configuration part of a generation's fingerprint (the
    /// collection patterns).
    fn config_fingerprint(&self) -> String {
        crate::snapshot_generation::SnapshotFingerprintBuilder::new(
            "mongodb",
            &self.collections,
        )
        .finish()
        .as_str()
        .to_string()
    }

    /// Decide what this start does about the snapshot.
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
            if self.snapshot.mode == SnapshotMode::Never && stored.is_none() {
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
            mode: self.snapshot.mode.clone(),
            engine: MongodbOrder,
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

    /// The connection permits of an online copy (its first lane).
    pub(crate) async fn online_permits(
        &self,
        cancel: &CancellationToken,
    ) -> SourceResult<Arc<crate::snapshot_permits::SnapshotPermits>> {
        use crate::snapshot_permits::{SnapshotPermits, global_cap, validate};
        let cap = self.snapshot.snapshot_connection_cap();
        let most = u32::try_from(self.snapshot.max_parallel_tables.max(1))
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
    /// stream: its sinks' floor when it holds one of this lineage (`None`:
    /// no floor; the stream starts now).
    pub(crate) async fn generation_floor(
        &self,
        version: u64,
        control: &GenerationControl,
        lineage: &str,
    ) -> SourceResult<Option<MongoCheckpoint>> {
        let Some(f) = control.floor.as_ref() else {
            return Ok(None);
        };
        match anchor_of(f).filter(|f| f.lineage == lineage) {
            Some(f) => {
                info!(source_id = %self.id, generation = control.generation, floor = ?f.cluster_time, "the snapshot's stream starts at the position its sinks hold");
                Ok(Some(f))
            }
            None => Err(self
                .block_floor(version, control, "sinks_position_incomparable")
                .await),
        }
    }

    /// Store each selected collection as an immutable plan item of
    /// `control`'s generation. The plan bounds are checked as it grows.
    async fn plan_generation(
        &self,
        client: &Client,
        version: u64,
        control: &GenerationControl,
    ) -> SourceResult<PlanSummary> {
        use crate::snapshot_driver::incidents as drafts;
        let queue = self.queue();
        let sel = Selection::new(&self.collections)
            .map_err(|e| SourceError::Incompatible { details: e.into() })?;
        let mut digest = crate::snapshot_queue::PlanDigest::default();
        let (mut items, mut bytes) = (0u64, 0u64);
        let (max_items, max_bytes) =
            (self.snapshot.max_plan_items, self.snapshot.max_plan_bytes);
        for (db, coll) in selected_collections(client, &sel).await? {
            let item = queue
                .mark_carried(control, plan_item(&db, &coll))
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
                         ({class}: {items} items, {bytes} bytes); the \
                         generation is blocked until an explicit resnapshot",
                        self.id
                    )
                    .into(),
                });
            }
        }
        Ok(digest.seal())
    }

    /// Start online generation `control` at `anchor` (the stream's start,
    /// opened already, or the sinks' floor): the connections, the plan
    /// (after the anchor: a collection created before it is planned), the
    /// seal and the start barrier. No read is held: the documents are read
    /// in chunks while the stream runs from the anchor.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn start_online_generation(
        &self,
        client: &Client,
        version: u64,
        control: GenerationControl,
        inputs: &Inputs,
        anchor: MongoCheckpoint,
        tx: &deltaforge_core::SourceTx,
        cancel: &CancellationToken,
    ) -> SourceResult<OnlinePrep> {
        let queue = &inputs.queue;
        let run = format!("{:032x}", rand::random::<u128>());
        let permits = self.online_permits(cancel).await?;
        let plan = self.plan_generation(client, version, &control).await?;
        let (_, control) = queue
            .seal_and_run_as(
                version,
                &control,
                plan,
                EngineAnchor::Mongodb {
                    cluster_time: anchor.cluster_time,
                    seq: anchor.seq,
                    token: hex::encode(&anchor.token),
                    lineage: anchor.lineage.clone(),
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
            anchor = ?anchor.cluster_time,
            collections = control.plan.items,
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
            hold: MongoPos::of(&anchor),
            anchor,
            cursor: Default::default(),
            seq: 0,
            permits,
        })
    }

    /// Take over online generation `control` (another run's, interrupted)
    /// under a new run, where its sinks stand: the stream from the lowest
    /// sink's position (the anchor while a sink is at the start), the copy
    /// at its cursor, no chunk before the highest sink's position.
    pub(crate) async fn resume_online_generation(
        &self,
        version: u64,
        control: GenerationControl,
        inputs: &Inputs,
        lineage: &str,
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
                details: "an online generation records no MongoDB anchor of \
                          this replica set"
                    .into(),
            })?;
        let position = |raw: &[u8]| {
            super::checkpoint::decode(raw)
                .filter(|c| c.lineage == lineage)
                .map(|c| MongoCheckpoint {
                    snapshot_completed: None,
                    snapshot_chain: None,
                    ..c
                })
                .ok_or_else(|| SourceError::Checkpoint {
                    details: "a sink's snapshot progress is not a position of \
                              this replica set"
                        .into(),
                })
        };
        let start = match &resume.from {
            Some(raw) => position(raw)?,
            None => anchor.clone(),
        };
        let hold = match &resume.hold {
            Some(raw) => MongoPos::of(&position(raw)?),
            None => MongoPos::of(&anchor),
        };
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
            start,
            anchor,
            cursor: resume.cursor,
            seq: resume.seq,
            hold,
            permits,
        })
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
    pub(crate) async fn block_floor(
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
}
