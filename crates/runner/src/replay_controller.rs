//! Replay controller and coordinator-backed delivery (Event Replay, Slice 3 checkpoint c).
//!
//! The controller orchestrates one replay job end to end: it installs the per-sink pause
//! (the startup barrier), runs the [`ReplayWorker`] through the historical and catch-up
//! phases, then performs the handoff - quiesce ingestion, deliver through the frozen tail
//! `H`, restore the paused/staged sinks to the live set, and resume ingestion so the first
//! live delivery to a restored sink is strictly after `H`. Pause state is derived from the
//! active job through the [`ReplaySinkGate`], never persisted per sink, so a crash cannot
//! strand a pause: the manager reinstalls the gate from the durable job before the source
//! starts, and the controller resumes from the durable phase/cursor.
//!
//! [`CoordinatorReplayDelivery`] is the real delivery: it reconstructs each envelope's
//! events, runs the pipeline's CURRENT processors, and sends to the job's target sinks.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context, Result};
use async_trait::async_trait;
use deltaforge_core::op_trace::{self, LongOp};
use deltaforge_core::replay::StoredReplayEnvelope;
use deltaforge_core::{ArcDynSink, CheckpointMeta, Event, SinkBatchContext};
use parking_lot::Mutex;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::coordinator::ProcessBatchFn;
use crate::replay_gate::ReplaySinkGate;
use crate::replay_job::{
    ReplayJob, ReplayJobStore, ReplayPhase, StoredReplayJob,
};
use crate::replay_journal::JournalLog;
use crate::replay_worker::{
    ReplayDelivery, ReplayWorker, ResolvedEncoderSchema,
};

/// Controls pipeline ingestion during the handoff: `quiesce` stops the coordinator from
/// capturing or delivering new commit units (so the journal tail is stable) and `resume`
/// lets it continue. Abstracted so the controller can be tested without a live coordinator.
#[async_trait]
pub trait IngestionControl: Send + Sync {
    /// Quiesce ingestion and wait for the coordinator's acknowledgement. Returns `Err` if
    /// the coordinator is gone (its ack channel closed) so the handoff fails closed rather
    /// than freezing `H` and restoring sinks without ever quiescing.
    async fn quiesce(&self) -> Result<()>;
    async fn resume(&self);
}

/// Real ingestion control over the coordinator's reason-tracked pause channel. Quiesce sets
/// the replay pause reason and waits for the coordinator's acknowledged quiesce (reached a
/// commit-unit boundary, drained in-flight delivery, capture durable); resume clears only
/// the replay reason, so a concurrent operator pause is preserved.
pub struct PauseIngestionControl {
    pause: watch::Sender<crate::coordinator::PauseState>,
    quiesced: watch::Receiver<bool>,
}

impl PauseIngestionControl {
    pub fn new(
        pause: watch::Sender<crate::coordinator::PauseState>,
        quiesced: watch::Receiver<bool>,
    ) -> Self {
        Self { pause, quiesced }
    }
}

#[async_trait]
impl IngestionControl for PauseIngestionControl {
    async fn quiesce(&self) -> Result<()> {
        self.pause.send_modify(|s| s.replay = true);
        // Wait for the coordinator to acknowledge a genuine, boundary-aligned quiesce. A
        // closed channel means the coordinator exited without acknowledging: fail closed so
        // the handoff does not proceed to freeze H and restore sinks unquiesced.
        let mut rx = self.quiesced.clone();
        loop {
            if *rx.borrow_and_update() {
                return Ok(());
            }
            if rx.changed().await.is_err() {
                anyhow::bail!(
                    "coordinator exited before acknowledging the replay quiesce"
                );
            }
        }
    }
    async fn resume(&self) {
        self.pause.send_modify(|s| s.replay = false);
    }
}

/// The set of sink ids a job targets: its selected (live) sinks plus its staged (backfill)
/// sinks.
fn job_targets(job: &ReplayJob) -> Vec<String> {
    job.selected_sinks
        .iter()
        .chain(job.staged_sinks.iter())
        .cloned()
        .collect()
}

/// Coordinator-backed [`ReplayDelivery`]: reconstructs an envelope's events, runs the
/// pipeline's current processors, and sends the result to the job's target sinks. Replay
/// does not commit source or per-sink checkpoints; it only delivers.
pub struct CoordinatorReplayDelivery {
    process: ProcessBatchFn<CheckpointMeta>,
    sinks_by_id: HashMap<String, ArcDynSink>,
    pipeline: String,
    /// Exactly-once sinks and the factory of a job's own producer for one
    /// (`allow_duplicates`); their live instance never receives a replay.
    exactly_once: Option<(Vec<String>, ReplaySinkFactory)>,
    /// The replay producers built so far, by job and sink.
    replay_sinks: Mutex<HashMap<(String, String), ArcDynSink>>,
    /// The pipeline's data contracts: the same decision as live delivery
    /// (the version for the event's commit version).
    contracts: Option<Arc<crate::contracts::Contracts>>,
}

/// Builds the replay producer of job `.0` for exactly-once sink `.1`.
pub type ReplaySinkFactory =
    Arc<dyn Fn(&str, &str) -> Result<ArcDynSink> + Send + Sync>;

impl CoordinatorReplayDelivery {
    pub fn new(
        process: ProcessBatchFn<CheckpointMeta>,
        sinks_by_id: HashMap<String, ArcDynSink>,
        pipeline: impl Into<String>,
    ) -> Self {
        Self {
            process,
            sinks_by_id,
            pipeline: pipeline.into(),
            exactly_once: None,
            replay_sinks: Mutex::new(HashMap::new()),
            contracts: None,
        }
    }

    /// Apply the pipeline's data contracts to replayed events.
    pub fn with_contracts(
        mut self,
        contracts: Option<Arc<crate::contracts::Contracts>>,
    ) -> Self {
        self.contracts = contracts;
        self
    }

    /// Route replays into the exactly-once sinks `ids` through `factory`.
    pub fn with_exactly_once(
        mut self,
        ids: Vec<String>,
        factory: ReplaySinkFactory,
    ) -> Self {
        if !ids.is_empty() {
            self.exactly_once = Some((ids, factory));
        }
        self
    }

    /// The instance a replay of `job` delivers to sink `id` through.
    fn target(&self, job: &ReplayJob, id: &str) -> Result<ArcDynSink> {
        if let Some((ids, factory)) = &self.exactly_once
            && ids.iter().any(|e| e == id)
        {
            anyhow::ensure!(
                job.allow_duplicates,
                "replay into exactly-once sink '{id}' needs allow_duplicates"
            );
            let key = (job.job_id.clone(), id.to_string());
            if let Some(sink) = self.replay_sinks.lock().get(&key) {
                return Ok(sink.clone());
            }
            let sink = factory(&job.job_id, id)?;
            self.replay_sinks.lock().insert(key, sink.clone());
            return Ok(sink);
        }
        self.sinks_by_id.get(id).cloned().ok_or_else(|| {
            anyhow::anyhow!("replay target sink '{id}' not found in pipeline")
        })
    }

    /// Run events through the current processors, without touching any
    /// checkpoint. Replay never feeds the live schema sensor: history is not
    /// a new document shape.
    async fn process(&self, events: Vec<Event>) -> Result<Vec<Event>> {
        // As live delivery: a processor that drops a transaction's last row
        // does not take its end with it.
        let ending = crate::coordinator::ending_transactions(&events);
        let mut out = (self.process)(events).await?.events;
        // Data contracts, as live delivery: a `dlq` misfit was written to
        // the DLQ when it was live, so the replay leaves it out; a `fail`
        // misfit fails the job.
        if let Some(contracts) = &self.contracts {
            let mut kept = Vec::with_capacity(out.len());
            for e in out {
                match contracts.check(&e) {
                    None => kept.push(e),
                    Some(v)
                        if v.enforce
                            == deltaforge_config::ContractEnforce::Dlq => {}
                    Some(v) => {
                        return Err(crate::contracts::ContractViolationError(
                            v,
                        )
                        .into());
                    }
                }
            }
            out = kept;
        }
        crate::coordinator::restore_tx_ends(&mut out, &ending);
        Ok(out)
    }
}

#[async_trait]
impl ReplayDelivery for CoordinatorReplayDelivery {
    async fn deliver(
        &self,
        job: &ReplayJob,
        envelope: &StoredReplayEnvelope,
        schema: ResolvedEncoderSchema,
    ) -> Result<()> {
        // The current Sink API has no schema-selection parameter, so only the default
        // `Current` policy is honorable today. A pinned/at-capture schema fails closed
        // rather than silently encoding against the current schema.
        if !matches!(schema, ResolvedEncoderSchema::Current) {
            anyhow::bail!(
                "replay encoder schema pinning is not yet supported by the sink API; \
                 use the default 'current' encoder_schema_policy"
            );
        }

        // Reconstruct the stored (already decoded) events.
        let mut events: Vec<Event> =
            Vec::with_capacity(envelope.payload.events.len());
        for rec in &envelope.payload.events {
            let ev: Event = Event::from_durable(rec.event.clone())
                .with_context(|| {
                    format!(
                        "replay could not reconstruct event {} at seq {}",
                        rec.event_id, envelope.seq
                    )
                })?;
            events.push(ev);
        }

        // Run the CURRENT processors then the schema-sensing stage (same path as live).
        let processed = self.process(events).await.with_context(|| {
            format!("replay processing failed at seq {}", envelope.seq)
        })?;
        if processed.is_empty() {
            // Everything was filtered by the current processors: nothing to deliver.
            return Ok(());
        }

        let ctx = build_ctx(envelope)?;
        for id in job_targets(job) {
            let sink = self.target(job, &id)?;
            let result = sink
                .send_batch_with_context(&processed, &ctx)
                .await
                .map_err(|e| {
                anyhow::anyhow!(
                    "replay delivery to sink '{id}' failed at seq {}: {e}",
                    envelope.seq
                )
            })?;
            // Replay is fail-closed on per-event encoding failures: surface them as a job
            // error rather than silently dropping (there is no live DLQ path for replay).
            if !result.dlq_failures.is_empty() {
                anyhow::bail!(
                    "replay delivery to sink '{id}' produced {} per-event failure(s) at \
                     seq {}",
                    result.dlq_failures.len(),
                    envelope.seq
                );
            }
        }
        let _ = &self.pipeline;
        Ok(())
    }
}

/// Build the sink delivery context from a stored envelope's boundary (checkpoint and
/// durable watermark, decoded from hex). Replay does not commit checkpoints, so this is
/// informational for sinks that consult it.
fn build_ctx(envelope: &StoredReplayEnvelope) -> Result<SinkBatchContext> {
    let checkpoint = CheckpointMeta::from_vec(hex_decode(
        &envelope.payload.boundary.checkpoint_hex,
    )?);
    let durable_watermark = match &envelope.payload.boundary.watermark_hex {
        Some(h) => Some(hex_decode(h)?),
        None => None,
    };
    Ok(SinkBatchContext {
        checkpoint,
        durable_watermark,
        batch_id: None,
        piece: None,
        job: None,
    })
}

fn hex_decode(s: &str) -> Result<Vec<u8>> {
    if !s.len().is_multiple_of(2) {
        anyhow::bail!("invalid hex length in replay boundary");
    }
    (0..s.len())
        .step_by(2)
        .map(|i| {
            u8::from_str_radix(&s[i..i + 2], 16).map_err(|e| {
                anyhow::anyhow!("invalid hex in replay boundary: {e}")
            })
        })
        .collect()
}

/// Orchestrates one replay job: startup barrier, worker delivery, and the handoff.
pub struct ReplayController {
    store: ReplayJobStore,
    journal: Arc<dyn JournalLog>,
    gate: Arc<ReplaySinkGate>,
    ingestion: Arc<dyn IngestionControl>,
    worker: ReplayWorker,
    cancel: CancellationToken,
    /// Retention pin shared with the retention task: the lowest seq the active job needs
    /// retained (`u64::MAX` = nothing pinned). Set while the job runs, reset when it ends,
    /// so retention never truncates envelopes the job has not yet replayed.
    pin: Arc<AtomicU64>,
    pipeline: String,
}

impl ReplayController {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        store: ReplayJobStore,
        journal: Arc<dyn JournalLog>,
        gate: Arc<ReplaySinkGate>,
        ingestion: Arc<dyn IngestionControl>,
        delivery: Arc<dyn ReplayDelivery>,
        pin: Arc<AtomicU64>,
        cancel: CancellationToken,
        batch_limit: usize,
        pipeline: impl Into<String>,
    ) -> Self {
        let pipeline = pipeline.into();
        let worker = ReplayWorker::new(
            store.clone(),
            journal.clone(),
            delivery,
            cancel.clone(),
            batch_limit,
            pipeline.clone(),
        );
        Self {
            store,
            journal,
            gate,
            ingestion,
            worker,
            cancel,
            pin,
            pipeline,
        }
    }

    /// Install the per-sink pause for an active, non-dry-run job. Idempotent, and safe to
    /// call before the source starts (the startup barrier) and again when the controller
    /// runs.
    pub async fn install_barrier(&self) -> Result<()> {
        if let Some(stored) = self.store.get().await? {
            if stored.job.holds_pause() {
                self.gate.exclude(job_targets(&stored.job));
            }
        }
        Ok(())
    }

    /// Run the job to completion (or until cancelled). On success the retention pin is
    /// released. On error, ownership (gate/pin/pause) is released ONLY after the durable job
    /// is recorded `Failed`, so durable and runtime state never disagree.
    pub async fn run(&self) -> Result<()> {
        let outcome = self.run_inner().await;
        match outcome {
            Ok(()) => {
                // The job reached a terminal/handoff-complete state (or there was nothing to
                // do, or the controller was cancelled and will be resumed by the startup
                // barrier). Releasing the pin is safe: on the cancel path the retention task
                // is torn down with the runtime.
                self.pin.store(u64::MAX, Ordering::SeqCst);
                Ok(())
            }
            Err(e) => {
                self.recover_from_failure(&e).await;
                Err(e)
            }
        }
    }

    async fn run_inner(&self) -> Result<()> {
        let stored = match self.store.get().await? {
            Some(s) if s.job.is_active() => s,
            _ => return Ok(()),
        };
        // Replay runs are rare: every one is exported.
        let op = LongOp::always(op_trace::REPLAY_RANGE);
        if op.is_on() {
            op.attr("deltaforge.pipeline", self.pipeline.as_str());
            op.attr("deltaforge.replay.phase", stored.job.phase.name());
            op.attr("deltaforge.replay.from_seq", stored.job.cursor);
            if let Some(through) = stored.job.through_seq {
                op.attr("deltaforge.replay.through_seq", through);
            }
            op.attr("deltaforge.replay.dry_run", stored.job.dry_run);
        }
        let run = self.run_job(stored, &op).await;
        op.attr("deltaforge.replay.cancelled", self.cancel.is_cancelled());
        op.end(&run);
        run
    }

    async fn run_job(
        &self,
        stored: StoredReplayJob,
        op: &LongOp,
    ) -> Result<()> {
        // Pin retention at the seq the job still needs, so retention cannot truncate
        // envelopes ahead of the cursor while the job runs.
        if let Some(pin) = stored.job.pin_seq() {
            self.pin.store(pin, Ordering::SeqCst);
        }
        // Startup barrier: ensure the gate reflects the job's exclusions.
        if stored.job.holds_pause() {
            self.gate.exclude(job_targets(&stored.job));
        }

        // Historical + catch-up delivery, only when starting/resuming in those phases. A
        // job resumed mid-handoff skips straight to the handoff recovery below.
        if matches!(
            stored.job.phase,
            ReplayPhase::Running | ReplayPhase::CatchingUp
        ) {
            let started = op.now();
            let phase = match self.worker.run_catch_up().await? {
                Some(p) => p,
                None => return Ok(()),
            };
            op.child("replay.deliver", started, || {
                vec![("deltaforge.replay.phase", phase.name().into())]
            });
            if self.cancel.is_cancelled() {
                return Ok(());
            }
            match phase {
                // Dry-run finished (delivered nothing); no handoff, nothing to restore.
                ReplayPhase::Completed => return Ok(()),
                // Caught up: fall through to the handoff.
                ReplayPhase::CatchingUp => {}
                // Failed/cancelled/other: nothing more to do here.
                _ => return Ok(()),
            }
        }
        if self.cancel.is_cancelled() {
            return Ok(());
        }
        let started = op.now();
        let handoff = self.handoff().await;
        op.child("replay.handoff", started, Vec::new);
        handoff
    }

    /// Drive the handoff to completion from whatever phase the durable job is in, so a
    /// restart mid-handoff recovers correctly (C4). All steps up to `LiveRestored` run while
    /// ingestion is quiesced; ingestion resumes only after the sinks have rejoined the live
    /// set and the phase is durably `LiveRestored`, so the first live delivery to a restored
    /// sink is strictly after `H`.
    async fn handoff(&self) -> Result<()> {
        let stored = self.store.get().await?.ok_or_else(|| {
            anyhow::anyhow!("replay job vanished during handoff")
        })?;
        let h = match &stored.job.phase {
            ReplayPhase::CatchingUp => {
                // Fresh handoff: quiesce ingestion and freeze the tail. A quiesce failure
                // (coordinator gone) propagates and fails the job closed.
                self.ingestion.quiesce().await?;
                let h = self.journal.stream_meta().await?.head_seq;
                self.set_phase(ReplayPhase::HandoffQuiesced { handoff_seq: h })
                    .await?;
                h
            }
            ReplayPhase::HandoffQuiesced { handoff_seq }
            | ReplayPhase::DeliveredThrough { handoff_seq } => {
                // Restart mid-handoff: `H` is durable. Re-quiesce (idempotent) and reuse it;
                // delivery through H may safely repeat.
                let h = *handoff_seq;
                self.ingestion.quiesce().await?;
                h
            }
            ReplayPhase::LiveRestored => {
                // Restart after restoration: the pause is already released; just finalize.
                self.set_phase(ReplayPhase::Completed).await?;
                return Ok(());
            }
            // Running (shouldn't reach here) or terminal: nothing to do.
            _ => return Ok(()),
        };

        // Deliver everything through the frozen tail H (idempotent: a re-run past the cursor
        // is a no-op). After a restart mid-handoff, the journal can hold live events past H
        // (the source read them before this quiesce, with the targets still excluded): they
        // are delivered too, through the journal's head now.
        let mut stored = self.store.get().await?.ok_or_else(|| {
            anyhow::anyhow!("replay job vanished during handoff delivery")
        })?;
        let head = self.journal.stream_meta().await?.head_seq;
        self.worker
            .deliver_through(&mut stored, h.max(head))
            .await?;
        self.set_phase(ReplayPhase::DeliveredThrough { handoff_seq: h })
            .await?;

        // Restore under the quiesced window: sinks rejoin the live set and the phase becomes
        // durably LiveRestored BEFORE ingestion resumes.
        let targets = self
            .store
            .get()
            .await?
            .map(|s| job_targets(&s.job))
            .unwrap_or_default();
        self.gate.include(targets);
        self.set_phase(ReplayPhase::LiveRestored).await?;
        self.ingestion.resume().await;
        self.set_phase(ReplayPhase::Completed).await?;
        info!(pipeline = %self.pipeline, handoff_seq = h, "replay completed and live delivery restored");
        Ok(())
    }

    /// Transition to `to`, idempotently: a job already in the target phase is left as-is (so
    /// a restart that re-drives the handoff does not attempt an illegal self-transition).
    async fn set_phase(&self, to: ReplayPhase) -> Result<()> {
        let stored = self.store.get().await?.ok_or_else(|| {
            anyhow::anyhow!("replay job vanished before phase change")
        })?;
        if stored.job.phase == to {
            return Ok(());
        }
        let next = stored.job.advance(to, now_ms())?;
        self.store.compare_and_set(stored.version, &next).await?;
        Ok(())
    }

    /// Fail-safe cleanup that keeps durable and runtime state in agreement: record the job
    /// `Failed` FIRST, and only then release ownership (resume ingestion, return sinks to the
    /// live set, clear the pin). If the job cannot be persisted `Failed`, leave the
    /// gate/pin/pause installed so a restart's startup barrier re-syncs from the still-active
    /// durable job rather than silently restoring live delivery over an active job.
    async fn recover_from_failure(&self, err: &anyhow::Error) {
        warn!(pipeline = %self.pipeline, error = %format!("{err:#}"), "replay controller failed");
        if !self.mark_failed(err).await {
            warn!(
                pipeline = %self.pipeline,
                "could not persist replay failure; leaving pause/gate/pin installed for restart"
            );
            return;
        }
        // Failure is durable: safe to restore live delivery. The targets did
        // not get the live events journaled during the job, so their
        // checkpoint is held until the pipeline restarts (the restart sends
        // the gap again; at-least-once).
        let targets = self
            .store
            .get()
            .await
            .ok()
            .flatten()
            .map(|s| job_targets(&s.job))
            .unwrap_or_default();
        self.gate.include_held(targets);
        self.pin.store(u64::MAX, Ordering::SeqCst);
        self.ingestion.resume().await;
    }

    /// Record the job `Failed`. Returns whether the durable state is terminal afterward
    /// (already terminal, no job, or a successful CAS to `Failed`).
    async fn mark_failed(&self, err: &anyhow::Error) -> bool {
        match self.store.get().await {
            Ok(Some(stored)) => {
                if !stored.job.is_active() {
                    return true; // the worker already failed it, or it is otherwise terminal
                }
                match stored.job.fail(format!("{err:#}"), now_ms()) {
                    Ok(failed) => self
                        .store
                        .compare_and_set(stored.version, &failed)
                        .await
                        .is_ok(),
                    Err(_) => false,
                }
            }
            Ok(None) => true, // no durable job to fail
            Err(_) => false,
        }
    }
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

    use deltaforge_core::SourceBoundary;
    use deltaforge_core::replay::{
        PipelineIdentity, REPLAY_ENVELOPE_VERSION, ReplayEnvelopePayload,
        ReplayEventRecord, SchemaBinding, SourceBoundaryRecord,
    };
    use storage::{ArcStorageBackend, MemoryStorageBackend};

    use crate::replay_job::{EncoderSchemaPolicy, ReplayJob};
    use crate::replay_journal::BackendJournalLog;

    fn identity() -> PipelineIdentity {
        PipelineIdentity {
            pipeline: "p".into(),
            incarnation: "inc-1".into(),
            source_lineage: None,
        }
    }

    fn envelope(cp: &[u8]) -> ReplayEnvelopePayload {
        ReplayEnvelopePayload {
            version: REPLAY_ENVELOPE_VERSION,
            pipeline_identity: identity(),
            boundary: SourceBoundaryRecord::from_boundary(
                &SourceBoundary::checkpoint_only(CheckpointMeta::from_vec(
                    cp.to_vec(),
                )),
            ),
            events: vec![ReplayEventRecord {
                offset: 0,
                event_id: format!("e-{}", cp[0]),
                tx_id: None,
                event: serde_json::json!({ "cp": cp[0] }),
            }],
            schema_binding: SchemaBinding {
                source_tables: vec!["db.t".into()],
                registry_seq_at_capture: None,
            },
        }
    }

    #[derive(Default)]
    struct RecordingDelivery {
        delivered: Mutex<Vec<u64>>,
    }

    #[async_trait]
    impl ReplayDelivery for RecordingDelivery {
        async fn deliver(
            &self,
            _job: &ReplayJob,
            envelope: &StoredReplayEnvelope,
            _schema: ResolvedEncoderSchema,
        ) -> Result<()> {
            self.delivered.lock().unwrap().push(envelope.seq);
            Ok(())
        }
    }

    struct FailingDelivery;
    #[async_trait]
    impl ReplayDelivery for FailingDelivery {
        async fn deliver(
            &self,
            _job: &ReplayJob,
            _envelope: &StoredReplayEnvelope,
            _schema: ResolvedEncoderSchema,
        ) -> Result<()> {
            anyhow::bail!("sink exploded")
        }
    }

    #[derive(Default)]
    struct MockIngestion {
        quiesced: AtomicUsize,
        resumed: AtomicUsize,
        /// When true, quiesce fails closed (simulating a gone coordinator).
        fail_quiesce: bool,
    }

    #[async_trait]
    impl IngestionControl for MockIngestion {
        async fn quiesce(&self) -> Result<()> {
            self.quiesced.fetch_add(1, Ordering::SeqCst);
            if self.fail_quiesce {
                anyhow::bail!("coordinator gone");
            }
            Ok(())
        }
        async fn resume(&self) {
            self.resumed.fetch_add(1, Ordering::SeqCst);
        }
    }

    async fn journal_with(
        n: usize,
    ) -> (ArcStorageBackend, Arc<dyn JournalLog>, Vec<u64>) {
        let be: ArcStorageBackend = Arc::new(MemoryStorageBackend::new());
        let jl: Arc<dyn JournalLog> =
            Arc::new(BackendJournalLog::new(be.clone(), identity()));
        let mut seqs = Vec::new();
        for i in 0..n {
            seqs.push(jl.append(&envelope(&[i as u8])).await.unwrap().seq);
        }
        (be, jl, seqs)
    }

    fn job(dry_run: bool) -> ReplayJob {
        ReplayJob::new(
            "job-1",
            "p",
            "inc-1",
            vec!["kafka".into()],
            vec!["s3-new".into()],
            0,
            None,
            EncoderSchemaPolicy::Current,
            dry_run,
            1_000,
        )
        .unwrap()
    }

    #[tokio::test]
    async fn full_run_delivers_hands_off_and_restores_live() {
        let (be, jl, seqs) = journal_with(3).await;
        let store = ReplayJobStore::new(be.clone(), "p", "inc-1");
        store.create(&job(false)).await.unwrap();
        let gate = Arc::new(ReplaySinkGate::new());
        let ingestion = Arc::new(MockIngestion::default());
        let delivery = Arc::new(RecordingDelivery::default());
        let controller = ReplayController::new(
            store.clone(),
            jl,
            gate.clone(),
            ingestion.clone(),
            delivery.clone(),
            Arc::new(AtomicU64::new(u64::MAX)),
            CancellationToken::new(),
            10,
            "p",
        );

        controller.run().await.unwrap();

        // Every envelope delivered to the targets.
        assert_eq!(*delivery.delivered.lock().unwrap(), seqs);
        // The job completed and live delivery was restored (gate cleared).
        let after = store.get().await.unwrap().unwrap();
        assert_eq!(after.job.phase, ReplayPhase::Completed);
        assert!(!gate.any_excluded(), "sinks returned to the live set");
        // Ingestion was quiesced once and resumed at least once.
        assert_eq!(ingestion.quiesced.load(Ordering::SeqCst), 1);
        assert!(ingestion.resumed.load(Ordering::SeqCst) >= 1);
    }

    fn traced_controller(
        store: &ReplayJobStore,
        jl: Arc<dyn JournalLog>,
        delivery: Arc<dyn ReplayDelivery>,
        pipeline: &str,
    ) -> ReplayController {
        crate::test_traces::traced();
        ReplayController::new(
            store.clone(),
            jl,
            Arc::new(ReplaySinkGate::new()),
            Arc::new(MockIngestion::default()),
            delivery,
            Arc::new(AtomicU64::new(u64::MAX)),
            CancellationToken::new(),
            10,
            pipeline,
        )
    }

    /// A replay run is one trace: its delivery, then its handoff.
    #[tokio::test]
    async fn a_replay_run_is_one_trace() {
        let (be, jl, _) = journal_with(3).await;
        let store = ReplayJobStore::new(be, "p", "inc-1");
        store.create(&job(false)).await.unwrap();
        let delivery = Arc::new(RecordingDelivery::default());
        traced_controller(&store, jl, delivery, "replay-traced")
            .run()
            .await
            .unwrap();

        let traces =
            crate::test_traces::traces(op_trace::REPLAY_RANGE, "replay-traced");
        assert_eq!(traces.len(), 1);
        let (root, children) = &traces[0];
        assert_eq!(root.status, opentelemetry::trace::Status::Unset);
        for kv in [
            opentelemetry::KeyValue::new("deltaforge.replay.from_seq", 0),
            opentelemetry::KeyValue::new("deltaforge.replay.dry_run", false),
            opentelemetry::KeyValue::new("deltaforge.replay.cancelled", false),
        ] {
            assert!(root.attributes.contains(&kv), "{kv:?}");
        }
        let mut children = children.clone();
        children.sort_by_key(|c| c.start_time);
        let names: Vec<_> = children.iter().map(|c| c.name.as_ref()).collect();
        assert_eq!(names, ["replay.deliver", "replay.handoff"]);
        assert!(children[0].end_time <= children[1].start_time);
        assert!(root.start_time <= children[0].start_time);
        assert!(children[1].end_time <= root.end_time);
    }

    /// A failed replay run is traced failed, without a handoff.
    #[tokio::test]
    async fn a_failed_replay_run_is_traced_failed() {
        let (be, jl, _) = journal_with(2).await;
        let store = ReplayJobStore::new(be, "p", "inc-1");
        store.create(&job(false)).await.unwrap();
        traced_controller(
            &store,
            jl,
            Arc::new(FailingDelivery),
            "replay-traced-failed",
        )
        .run()
        .await
        .unwrap_err();

        let traces = crate::test_traces::traces(
            op_trace::REPLAY_RANGE,
            "replay-traced-failed",
        );
        assert_eq!(traces.len(), 1);
        let (root, children) = &traces[0];
        let opentelemetry::trace::Status::Error { description } = &root.status
        else {
            panic!("{:?}", root.status);
        };
        assert!(
            description.contains("replay delivery failed"),
            "{description}"
        );
        assert!(children.is_empty(), "{children:?}");
    }

    #[tokio::test]
    async fn barrier_excludes_targets_while_active() {
        let (be, jl, _seqs) = journal_with(1).await;
        let store = ReplayJobStore::new(be.clone(), "p", "inc-1");
        store.create(&job(false)).await.unwrap();
        let gate = Arc::new(ReplaySinkGate::new());
        let controller = ReplayController::new(
            store.clone(),
            jl,
            gate.clone(),
            Arc::new(MockIngestion::default()),
            Arc::new(RecordingDelivery::default()),
            Arc::new(AtomicU64::new(u64::MAX)),
            CancellationToken::new(),
            10,
            "p",
        );
        controller.install_barrier().await.unwrap();
        assert_eq!(gate.excluded_ids(), vec!["kafka", "s3-new"]);
    }

    #[tokio::test]
    async fn dry_run_does_not_pause_or_hand_off() {
        let (be, jl, _seqs) = journal_with(2).await;
        let store = ReplayJobStore::new(be.clone(), "p", "inc-1");
        // Dry-run cannot stage sinks; use a selected-only dry-run job.
        let dry = ReplayJob::new(
            "job-dry",
            "p",
            "inc-1",
            vec!["kafka".into()],
            vec![],
            0,
            None,
            EncoderSchemaPolicy::Current,
            true,
            1_000,
        )
        .unwrap();
        store.create(&dry).await.unwrap();
        let gate = Arc::new(ReplaySinkGate::new());
        let ingestion = Arc::new(MockIngestion::default());
        let delivery = Arc::new(RecordingDelivery::default());
        let controller = ReplayController::new(
            store.clone(),
            jl,
            gate.clone(),
            ingestion.clone(),
            delivery.clone(),
            Arc::new(AtomicU64::new(u64::MAX)),
            CancellationToken::new(),
            10,
            "p",
        );
        controller.run().await.unwrap();
        assert!(delivery.delivered.lock().unwrap().is_empty());
        assert!(!gate.any_excluded(), "dry-run never pauses");
        assert_eq!(ingestion.quiesced.load(Ordering::SeqCst), 0, "no handoff");
        let after = store.get().await.unwrap().unwrap();
        assert_eq!(after.job.phase, ReplayPhase::Completed);
    }

    async fn advance(
        store: &ReplayJobStore,
        s: crate::replay_job::StoredReplayJob,
        to: ReplayPhase,
    ) -> crate::replay_job::StoredReplayJob {
        let next = s.job.advance(to, 2_000).unwrap();
        store.compare_and_set(s.version, &next).await.unwrap()
    }

    fn controller_for(
        be: &ArcStorageBackend,
        jl: Arc<dyn JournalLog>,
        gate: Arc<ReplaySinkGate>,
        ingestion: Arc<MockIngestion>,
        delivery: Arc<RecordingDelivery>,
    ) -> ReplayController {
        ReplayController::new(
            ReplayJobStore::new(be.clone(), "p", "inc-1"),
            jl,
            gate,
            ingestion,
            delivery,
            Arc::new(AtomicU64::new(u64::MAX)),
            CancellationToken::new(),
            10,
            "p",
        )
    }

    /// Crash recovery: a job resumed in HandoffQuiesced(H) re-quiesces, delivers through H,
    /// restores live, and completes.
    #[tokio::test]
    async fn restart_in_handoff_quiesced_recovers() {
        let (be, jl, seqs) = journal_with(3).await;
        let store = ReplayJobStore::new(be.clone(), "p", "inc-1");
        let h = *seqs.last().unwrap();
        let s = store.create(&job(false)).await.unwrap();
        let s = advance(&store, s, ReplayPhase::CatchingUp).await;
        advance(&store, s, ReplayPhase::HandoffQuiesced { handoff_seq: h })
            .await;

        let gate = Arc::new(ReplaySinkGate::new());
        let ingestion = Arc::new(MockIngestion::default());
        let delivery = Arc::new(RecordingDelivery::default());
        controller_for(
            &be,
            jl,
            gate.clone(),
            ingestion.clone(),
            delivery.clone(),
        )
        .run()
        .await
        .unwrap();

        assert_eq!(*delivery.delivered.lock().unwrap(), seqs);
        let after = store.get().await.unwrap().unwrap();
        assert_eq!(after.job.phase, ReplayPhase::Completed);
        assert!(!gate.any_excluded());
        assert!(ingestion.quiesced.load(Ordering::SeqCst) >= 1);
        assert!(ingestion.resumed.load(Ordering::SeqCst) >= 1);
    }

    /// Crash recovery: entries journaled past H before the new quiesce (the source read
    /// them after the restart, with the targets excluded) are delivered too.
    #[tokio::test]
    async fn restart_in_handoff_delivers_entries_past_h() {
        let (be, jl, seqs) = journal_with(5).await;
        let store = ReplayJobStore::new(be.clone(), "p", "inc-1");
        let h = seqs[2];
        let s = store.create(&job(false)).await.unwrap();
        let s = advance(&store, s, ReplayPhase::CatchingUp).await;
        advance(&store, s, ReplayPhase::HandoffQuiesced { handoff_seq: h })
            .await;
        let gate = Arc::new(ReplaySinkGate::new());
        let ingestion = Arc::new(MockIngestion::default());
        let delivery = Arc::new(RecordingDelivery::default());
        controller_for(&be, jl, gate, ingestion, delivery.clone())
            .run()
            .await
            .unwrap();
        assert_eq!(*delivery.delivered.lock().unwrap(), seqs);
    }

    /// Crash recovery: a job resumed in DeliveredThrough(H) with the cursor already at H
    /// re-delivers nothing (idempotent), restores live, and completes.
    #[tokio::test]
    async fn restart_in_delivered_through_restores_without_redelivery() {
        let (be, jl, seqs) = journal_with(3).await;
        let store = ReplayJobStore::new(be.clone(), "p", "inc-1");
        let h = *seqs.last().unwrap();
        let created = store.create(&job(false)).await.unwrap();
        // Cursor already advanced through H (delivered).
        let moved = created.job.with_cursor(h, 2_000).unwrap();
        let s = store
            .compare_and_set(created.version, &moved)
            .await
            .unwrap();
        let s = advance(&store, s, ReplayPhase::CatchingUp).await;
        let s =
            advance(&store, s, ReplayPhase::HandoffQuiesced { handoff_seq: h })
                .await;
        advance(&store, s, ReplayPhase::DeliveredThrough { handoff_seq: h })
            .await;

        let gate = Arc::new(ReplaySinkGate::new());
        let ingestion = Arc::new(MockIngestion::default());
        let delivery = Arc::new(RecordingDelivery::default());
        controller_for(
            &be,
            jl,
            gate.clone(),
            ingestion.clone(),
            delivery.clone(),
        )
        .run()
        .await
        .unwrap();

        assert!(
            delivery.delivered.lock().unwrap().is_empty(),
            "cursor was already at H; nothing re-delivered"
        );
        let after = store.get().await.unwrap().unwrap();
        assert_eq!(after.job.phase, ReplayPhase::Completed);
        assert!(!gate.any_excluded());
        assert!(ingestion.resumed.load(Ordering::SeqCst) >= 1);
    }

    /// Crash recovery: a job resumed in LiveRestored simply finalizes to Completed without
    /// re-quiescing (the pause was already released).
    #[tokio::test]
    async fn restart_in_live_restored_finalizes() {
        let (be, jl, seqs) = journal_with(3).await;
        let store = ReplayJobStore::new(be.clone(), "p", "inc-1");
        let h = *seqs.last().unwrap();
        let created = store.create(&job(false)).await.unwrap();
        let moved = created.job.with_cursor(h, 2_000).unwrap();
        let s = store
            .compare_and_set(created.version, &moved)
            .await
            .unwrap();
        let s = advance(&store, s, ReplayPhase::CatchingUp).await;
        let s =
            advance(&store, s, ReplayPhase::HandoffQuiesced { handoff_seq: h })
                .await;
        let s = advance(
            &store,
            s,
            ReplayPhase::DeliveredThrough { handoff_seq: h },
        )
        .await;
        advance(&store, s, ReplayPhase::LiveRestored).await;

        let gate = Arc::new(ReplaySinkGate::new());
        let ingestion = Arc::new(MockIngestion::default());
        let delivery = Arc::new(RecordingDelivery::default());
        controller_for(
            &be,
            jl,
            gate.clone(),
            ingestion.clone(),
            delivery.clone(),
        )
        .run()
        .await
        .unwrap();

        let after = store.get().await.unwrap().unwrap();
        assert_eq!(after.job.phase, ReplayPhase::Completed);
        assert_eq!(
            ingestion.quiesced.load(Ordering::SeqCst),
            0,
            "no re-quiesce after live was already restored"
        );
    }

    /// On a delivery failure the controller records the job Failed durably, then restores
    /// live delivery and clears the pin (durable and runtime stay in agreement).
    #[tokio::test]
    async fn failure_marks_failed_then_restores_live() {
        let (be, jl, _seqs) = journal_with(2).await;
        let store = ReplayJobStore::new(be.clone(), "p", "inc-1");
        store.create(&job(false)).await.unwrap();
        let gate = Arc::new(ReplaySinkGate::new());
        let ingestion = Arc::new(MockIngestion::default());
        let pin = Arc::new(AtomicU64::new(u64::MAX));
        let controller = ReplayController::new(
            store.clone(),
            jl,
            gate.clone(),
            ingestion.clone(),
            Arc::new(FailingDelivery),
            pin.clone(),
            CancellationToken::new(),
            10,
            "p",
        );

        let err = controller.run().await.unwrap_err();
        assert!(err.to_string().contains("replay delivery failed"));
        let after = store.get().await.unwrap().unwrap();
        assert_eq!(after.job.phase, ReplayPhase::Failed);
        assert!(after.job.error.is_some());
        assert!(!gate.any_excluded(), "live restored after durable Failed");
        assert!(
            gate.is_held("kafka"),
            "the target's checkpoint is held until restart (it missed the journal)"
        );
        assert_eq!(
            pin.load(Ordering::SeqCst),
            u64::MAX,
            "retention pin released"
        );
    }

    /// A replay quiesce/resume must not clear a concurrent operator pause.
    #[tokio::test]
    async fn replay_resume_preserves_operator_pause() {
        use crate::coordinator::PauseState;
        let (pause_tx, pause_rx) = watch::channel(PauseState {
            operator: true,
            replay: false,
        });
        // Pretend the coordinator has already acknowledged the quiesce.
        let (_ack_tx, ack_rx) = watch::channel(true);
        let ctrl = PauseIngestionControl::new(pause_tx, ack_rx);

        ctrl.quiesce().await.unwrap();
        assert!(pause_rx.borrow().operator && pause_rx.borrow().replay);

        ctrl.resume().await;
        let s = *pause_rx.borrow();
        assert!(s.operator, "operator pause preserved");
        assert!(!s.replay, "replay pause cleared");
        assert!(s.paused(), "still paused due to operator");
    }

    /// A closed acknowledgement channel (the coordinator exited before acking) makes
    /// quiesce fail closed rather than falsely succeed.
    #[tokio::test]
    async fn quiesce_fails_closed_when_coordinator_gone() {
        use crate::coordinator::PauseState;
        let (pause_tx, _pause_rx) = watch::channel(PauseState::default());
        let (ack_tx, ack_rx) = watch::channel(false);
        let ctrl = PauseIngestionControl::new(pause_tx, ack_rx);
        // Coordinator gone: drop the ack sender so the channel closes.
        drop(ack_tx);
        let err = ctrl.quiesce().await.unwrap_err();
        assert!(err.to_string().contains("coordinator exited"));
    }

    /// If the coordinator is gone at handoff, the controller fails the job closed and
    /// restores live delivery rather than freezing H and restoring sinks unquiesced.
    #[tokio::test]
    async fn handoff_quiesce_failure_fails_job_closed() {
        let (be, jl, _seqs) = journal_with(2).await;
        let store = ReplayJobStore::new(be.clone(), "p", "inc-1");
        store.create(&job(false)).await.unwrap();
        let gate = Arc::new(ReplaySinkGate::new());
        let ingestion = Arc::new(MockIngestion {
            fail_quiesce: true,
            ..Default::default()
        });
        let delivery = Arc::new(RecordingDelivery::default());
        let controller = ReplayController::new(
            store.clone(),
            jl,
            gate.clone(),
            ingestion.clone(),
            delivery.clone(),
            Arc::new(AtomicU64::new(u64::MAX)),
            CancellationToken::new(),
            10,
            "p",
        );

        let err = controller.run().await.unwrap_err();
        assert!(err.to_string().contains("coordinator gone"));
        let after = store.get().await.unwrap().unwrap();
        assert_eq!(after.job.phase, ReplayPhase::Failed);
        assert!(!gate.any_excluded(), "live restored after failed quiesce");
    }

    struct RecordingSink {
        id: String,
        count: AtomicUsize,
    }
    #[async_trait]
    impl deltaforge_core::Sink for RecordingSink {
        fn id(&self) -> &str {
            &self.id
        }
        async fn send(
            &self,
            _e: &deltaforge_core::Event,
        ) -> deltaforge_core::SinkResult<()> {
            self.count.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        async fn send_batch(
            &self,
            events: &[deltaforge_core::Event],
        ) -> deltaforge_core::SinkResult<deltaforge_core::BatchResult> {
            self.count.fetch_add(events.len(), Ordering::SeqCst);
            Ok(deltaforge_core::BatchResult::ok())
        }
    }

    /// End-to-end for the real delivery path: reconstruct the stored Event, run it through
    /// the (current) processors, and send it to the target sink. A non-current encoder
    /// schema fails closed.
    /// A replay into an exactly-once sink never reaches its live instance:
    /// refused without `allow_duplicates`, and with it delivered through one
    /// producer of the job's own, built once.
    #[test]
    fn a_replay_into_an_exactly_once_sink_uses_the_jobs_own_producer() {
        let live: deltaforge_core::ArcDynSink = Arc::new(RecordingSink {
            id: "kafka".into(),
            count: AtomicUsize::new(0),
        });
        let sinks = HashMap::from([("kafka".to_string(), Arc::clone(&live))]);
        let built = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&built);
        let factory: ReplaySinkFactory =
            Arc::new(move |job: &str, id: &str| {
                counter.fetch_add(1, Ordering::SeqCst);
                Ok(Arc::new(RecordingSink {
                    id: format!("{id}-replay-{job}"),
                    count: AtomicUsize::new(0),
                }) as deltaforge_core::ArcDynSink)
            });
        let delivery = CoordinatorReplayDelivery::new(
            crate::coordinator::build_batch_processor(
                Arc::from(vec![]),
                "p".to_string(),
            ),
            sinks,
            "p",
        )
        .with_exactly_once(vec!["kafka".into()], factory);
        let job = |allow| {
            ReplayJob::new(
                "j",
                "p",
                "inc-1",
                vec!["kafka".into()],
                vec![],
                0,
                None,
                EncoderSchemaPolicy::Current,
                false,
                1,
            )
            .unwrap()
            .with_allow_duplicates(allow)
        };
        let err = delivery.target(&job(false), "kafka").err().unwrap();
        assert!(err.to_string().contains("allow_duplicates"), "{err}");
        for _ in 0..2 {
            let target = delivery.target(&job(true), "kafka").unwrap();
            assert_eq!(target.id(), "kafka-replay-j");
        }
        assert_eq!(built.load(Ordering::SeqCst), 1);
    }

    struct DropLast;
    #[async_trait]
    impl deltaforge_core::Processor for DropLast {
        fn id(&self) -> &str {
            "drop-last"
        }
        async fn process(
            &self,
            mut events: Vec<deltaforge_core::Event>,
            _ctx: &deltaforge_core::BatchContext,
        ) -> anyhow::Result<Vec<deltaforge_core::Event>> {
            events.pop();
            Ok(events)
        }
        fn identity_digest(&self) -> &str {
            "drop-last-v1"
        }
    }

    /// Replay repairs `tx_end` as live delivery does: a processor that drops
    /// a transaction's last row leaves the end on its last remaining row.
    #[tokio::test]
    async fn replay_keeps_tx_end_after_a_dropped_last_row() {
        let process = crate::coordinator::build_batch_processor(
            Arc::from(vec![
                Arc::new(DropLast) as deltaforge_core::ArcDynProcessor
            ]),
            "p".to_string(),
        );
        let delivery =
            CoordinatorReplayDelivery::new(process, HashMap::new(), "p");
        let events: Vec<deltaforge_core::Event> = (0..3)
            .map(|i| {
                let mut e = deltaforge_core::Event::new_row(
                    deltaforge_core::EventId::mysql_row_server(1, "t", 1, i),
                    deltaforge_core::SourceInfo {
                        version: "t".into(),
                        connector: "mysql".into(),
                        name: "t".into(),
                        db: "db".into(),
                        schema: None,
                        table: "t".into(),
                        ts_ms: 0,
                        snapshot: None,
                        position: Default::default(),
                    },
                    deltaforge_core::Op::Create,
                    None,
                    Some(deltaforge_core::canonical::fixture::row(
                        serde_json::json!({ "id": i }),
                    )),
                    deltaforge_core::TypeMapping::V2,
                    0,
                    10,
                );
                e.transaction = Some(deltaforge_core::Transaction {
                    id: "t1".into(),
                    total_order: None,
                    data_collection_order: None,
                    split: false,
                });
                e.tx_end = i == 2;
                e
            })
            .collect();
        let out = delivery.process(events).await.unwrap();
        let ends: Vec<bool> = out.iter().map(|e| e.tx_end).collect();
        assert_eq!(ends, vec![false, true]);
    }

    #[tokio::test]
    async fn coordinator_replay_delivery_reconstructs_and_delivers() {
        let source = deltaforge_core::SourceInfo {
            version: "t".into(),
            connector: "mysql".into(),
            name: "t".into(),
            db: "db".into(),
            schema: None,
            table: "t".into(),
            ts_ms: 0,
            snapshot: None,
            position: Default::default(),
        };
        let ev = deltaforge_core::Event::new_row(
            deltaforge_core::EventId::mysql_row_server(1, "t", 1, 1),
            source,
            deltaforge_core::Op::Create,
            None,
            Some(deltaforge_core::canonical::fixture::row(
                serde_json::json!({ "id": 1 }),
            )),
            deltaforge_core::TypeMapping::V2,
            0,
            10,
        );
        let payload = ReplayEnvelopePayload {
            version: REPLAY_ENVELOPE_VERSION,
            pipeline_identity: identity(),
            boundary: SourceBoundaryRecord::from_boundary(
                &SourceBoundary::checkpoint_only(CheckpointMeta::from_vec(
                    b"cp".to_vec(),
                )),
            ),
            events: vec![ReplayEventRecord {
                offset: 0,
                event_id: "e1".into(),
                tx_id: None,
                event: ev.to_durable(),
            }],
            schema_binding: SchemaBinding {
                source_tables: vec!["db.t".into()],
                registry_seq_at_capture: None,
            },
        };
        let stored = StoredReplayEnvelope {
            seq: 1,
            stored_at_ms: 0,
            capture_id: payload.capture_id(),
            content_hash: "x".into(),
            payload,
        };

        let sink = Arc::new(RecordingSink {
            id: "kafka".into(),
            count: AtomicUsize::new(0),
        });
        let mut sinks: HashMap<String, deltaforge_core::ArcDynSink> =
            HashMap::new();
        sinks.insert(
            "kafka".to_string(),
            Arc::clone(&sink) as deltaforge_core::ArcDynSink,
        );
        let process = crate::coordinator::build_batch_processor(
            Arc::from(vec![]),
            "p".to_string(),
        );
        let delivery = CoordinatorReplayDelivery::new(process, sinks, "p");

        let job = ReplayJob::new(
            "j",
            "p",
            "inc-1",
            vec!["kafka".into()],
            vec![],
            0,
            None,
            EncoderSchemaPolicy::Current,
            false,
            1,
        )
        .unwrap();

        delivery
            .deliver(&job, &stored, ResolvedEncoderSchema::Current)
            .await
            .unwrap();
        assert_eq!(sink.count.load(Ordering::SeqCst), 1);

        // A non-current (pinned) schema is not honorable via the sink API: fail closed.
        let err = delivery
            .deliver(&job, &stored, ResolvedEncoderSchema::AtSeq(5))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("schema pinning"));
    }

    #[tokio::test]
    async fn hex_roundtrips_through_ctx() {
        let (_be, jl, _seqs) = journal_with(0).await;
        let _ = jl;
        let payload = envelope(&[0xde, 0xad, 0xbe, 0xef]);
        let stored = StoredReplayEnvelope {
            seq: 1,
            stored_at_ms: 0,
            capture_id: payload.capture_id(),
            content_hash: "x".into(),
            payload,
        };
        let ctx = build_ctx(&stored).unwrap();
        assert_eq!(ctx.checkpoint.as_bytes(), &[0xde, 0xad, 0xbe, 0xef]);
    }
}
