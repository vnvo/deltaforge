//! Table jobs of a MySQL source (see `crate::snapshot_jobs`): the
//! replication loop takes the next unfinished job when no copy runs,
//! prepares its tables and copies them with the online driver while the
//! stream continues; a copied job is done once every sink holds its done
//! mark.

use std::sync::Arc;
use std::time::Duration;

use checkpoints::CheckpointStore;
use deltaforge_core::{SourceError, SourceResult};
use tokio::sync::mpsc;
use tracing::{info, warn};

use super::mysql_online::{
    self, ChunkDriver, ChunkResult, ChunkedStart, JobResume, Owner, Reader,
};
use super::{MySqlSource, RunCtx};
use crate::gtid_set::GtidSet;
use crate::snapshot_generation::PersistedLineage;
use crate::snapshot_jobs::{JobError, JobRecord, JobState, JobStore};
use crate::snapshot_queue::PlanItem;

use crate::snapshot_jobs::{JOB_GENERATION_BASE, item_key, split_table};

/// How long a job waits for its connections before the loop goes on (it is
/// taken again at a later pass).
const PERMIT_WAIT: Duration = Duration::from_secs(1);

fn other(e: impl std::fmt::Display) -> SourceError {
    SourceError::Other(anyhow::anyhow!("snapshot job: {e}"))
}

impl MySqlSource {
    pub(crate) fn jobs(&self) -> JobStore {
        JobStore::new(self.backend.clone(), &self.id)
    }

    /// The sinks' stored checkpoints (the pipeline's cohort).
    async fn sink_positions(
        &self,
        chkpt_store: &Arc<dyn CheckpointStore>,
    ) -> SourceResult<Vec<Option<Vec<u8>>>> {
        let sinks: Vec<String> = self
            .snapshot_cohort
            .lock()
            .expect("not poisoned")
            .cohort
            .as_ref()
            .map(|c| c.sinks.iter().map(|s| s.id.clone()).collect())
            .unwrap_or_default();
        let mut out = Vec::with_capacity(sinks.len());
        for sink in sinks {
            out.push(
                chkpt_store
                    .get_raw(&crate::snapshot_driver::sink_key(&self.id, &sink))
                    .await
                    .map_err(|e| other(format!("read sink {sink}: {e}")))?,
            );
        }
        Ok(out)
    }

    /// A loop pass with no copy running: finish the bookkeeping of a copied
    /// job, or take the next queued (or interrupted) one and start it.
    pub(super) async fn poll_jobs(
        &self,
        ctx: &mut RunCtx,
        run: &str,
        server_uuid: &str,
    ) -> SourceResult<Option<mpsc::Receiver<ChunkResult>>> {
        let chkpt_store = &Arc::clone(&ctx.chkpt);
        // Never while the source's own snapshot generation is unfinished.
        if let Ok(Some(crate::snapshot_queue::Stored::Current {
            control, ..
        })) = self.queue().read().await
            && control.state != crate::snapshot_queue::State::Completed
        {
            return Ok(None);
        }
        let jobs = self.jobs();
        let Some((_, job)) = jobs.next_unfinished().await.map_err(other)?
        else {
            return Ok(None);
        };
        let stored = self.sink_positions(chkpt_store).await?;
        match job.state {
            JobState::Copied => {
                if every_sink_took(&job, &stored) {
                    set_state(&jobs, job.id, JobState::Done, None).await?;
                    info!(source_id = %self.id, job = job.id, "snapshot job done");
                }
                Ok(None)
            }
            JobState::Queued | JobState::Running if job.cancel_requested => {
                set_state(&jobs, job.id, JobState::Cancelled, None).await?;
                Ok(None)
            }
            JobState::Queued | JobState::Running => {
                match mysql_online::job_resume(job.id, &stored)
                    .map_err(other)?
                {
                    JobResume::Copied => {
                        set_state(&jobs, job.id, JobState::Done, None).await?;
                        Ok(None)
                    }
                    JobResume::At { cursor, seq, hold } => {
                        self.start_job(
                            ctx,
                            run,
                            server_uuid,
                            &jobs,
                            job,
                            (cursor, seq, hold),
                        )
                        .await
                    }
                }
            }
            _ => Ok(None),
        }
    }

    async fn start_job(
        &self,
        ctx: &mut RunCtx,
        run: &str,
        server_uuid: &str,
        jobs: &JobStore,
        job: JobRecord,
        (cursor, seq, hold): (
            crate::snapshot_position::ChunkCursor,
            u64,
            GtidSet,
        ),
    ) -> SourceResult<Option<mpsc::Receiver<ChunkResult>>> {
        let id = job.id;
        let mut tables = Vec::with_capacity(job.tables.len());
        for t in &job.tables {
            match split_table(t) {
                Some((d, n)) if ctx.allow.matches(&d, &n) => {
                    tables.push((d, n))
                }
                Some(_) => {
                    return fail_job(
                        jobs,
                        id,
                        format!("table {t} is not captured by this source"),
                    )
                    .await;
                }
                None => {
                    return fail_job(
                        jobs,
                        id,
                        format!("{t:?} is not database.table"),
                    )
                    .await;
                }
            }
        }
        tables.sort();
        tables.dedup();
        // A job reads like an online generation: GTIDs and full row images.
        if let Err(e) = self.require_online(server_uuid).await {
            return fail_job(jobs, id, format!("{e}")).await;
        }
        let Ok(permits) =
            tokio::time::timeout(PERMIT_WAIT, self.online_permits(&ctx.cancel))
                .await
        else {
            return Ok(None);
        };
        let permits = permits?;
        let run_s = run.to_string();
        jobs.update(id, |r| {
            if r.state.finished() {
                return Err(JobError::State {
                    id,
                    state: r.state,
                    what: "is finished",
                });
            }
            r.state = JobState::Running;
            r.run = Some(run_s.clone());
            Ok(())
        })
        .await
        .map_err(other)?;
        let items = match self.prepare_job(ctx, &tables).await {
            Ok(items) => items,
            Err(e) => return fail_job(jobs, id, format!("{e}")).await,
        };
        let mut items: Vec<(String, PlanItem)> =
            items.into_iter().map(|i| (item_key(&i), i)).collect();
        items.sort_by(|a, b| a.0.cmp(&b.0));
        let Some(uuid) = super::mysql_event_id::parse_uuid16(server_uuid)
        else {
            return fail_job(
                jobs,
                id,
                format!("server_uuid {server_uuid:?} is not a UUID"),
            )
            .await;
        };
        let lineage = PersistedLineage::MysqlGtid { source_uuid: uuid };
        let lineage_hash = super::checkpoint_lineage(&self.registry_scope)
            .ok_or_else(|| SourceError::Lineage {
                details: "no registry lineage for a snapshot job".into(),
            })?;
        let mut hold = hold;
        if let Some(seen) = ctx.executed_through_current() {
            hold.union(&seen);
        }
        let (driver, rx) = ChunkDriver::start(ChunkedStart {
            owner: Owner::Job {
                jobs: jobs.clone(),
                id,
                items,
            },
            run: run.to_string(),
            lineage: lineage.clone(),
            cursor,
            seq,
            hold,
            chunk_size: self.snapshot_cfg.chunk_size,
            max_window_keys: self.snapshot_cfg.max_window_keys,
            page_size: self.snapshot_cfg.discovery_page_size,
            lanes: self.snapshot_cfg.max_parallel_tables,
            reader: Reader {
                dsn: ctx.dsn.clone(),
                expected_uuid: server_uuid.to_string(),
                lineage_hash,
                loader: ctx.schema.clone(),
                source_id: self.id.clone(),
                pipeline: self.pipeline.clone(),
                tenant: self.tenant.clone(),
                generation: JOB_GENERATION_BASE + id,
                lineage,
                type_mapping: self.type_mapping,
                capture_wait: Duration::from_secs(u64::from(
                    self.proofs.capture_wait_secs.max(1),
                )),
            },
            permits,
        })
        .map_err(SourceError::Other)?;
        info!(
            source_id = %self.id,
            job = id,
            tables = job.tables.len(),
            request = %job.request_id,
            "snapshot job started"
        );
        ctx.checkpoint_memo.set_members(driver.members());
        ctx.chunked = Some(Box::new(driver));
        Ok(Some(rx))
    }

    /// The job's tables as plan items: their schemas (registered ones
    /// first, the rest read in one batch) with identity resolved.
    async fn prepare_job(
        &self,
        ctx: &RunCtx,
        tables: &[(String, String)],
    ) -> SourceResult<Vec<PlanItem>> {
        ctx.schema.warm_from_registry(tables).await?;
        let loaded = ctx.schema.load_schemas(tables).await?;
        tables
            .iter()
            .zip(loaded)
            .map(|((d, t), l)| self.plan_item(d.clone(), t.clone(), &l))
            .collect()
    }
}

async fn set_state(
    jobs: &JobStore,
    id: u64,
    state: JobState,
    error: Option<String>,
) -> SourceResult<()> {
    jobs.update(id, |r| {
        r.state = state;
        if error.is_some() {
            r.error = error.clone();
        }
        Ok(())
    })
    .await
    .map_err(other)?;
    Ok(())
}

async fn fail_job(
    jobs: &JobStore,
    id: u64,
    error: String,
) -> SourceResult<Option<mpsc::Receiver<ChunkResult>>> {
    warn!(job = id, error = %error, "snapshot job failed");
    set_state(jobs, id, JobState::Failed, Some(error)).await?;
    Ok(None)
}

/// Whether every sink took copied job `job`: its stored executed set
/// strictly contains the job's last position, or equals it holding the
/// job's mark at its last chunk or after (its done mark), or a later
/// job's. A job that emitted no chunk was taken. A sink without a position
/// has not taken it.
fn every_sink_took(job: &JobRecord, stored: &[Option<Vec<u8>>]) -> bool {
    if job.done_seq == 0 {
        return true;
    }
    let Some(done) = job.done_at.as_deref().and_then(GtidSet::parse) else {
        return false;
    };
    stored.iter().all(|raw| {
        let Some(raw) = raw.as_deref() else {
            return false;
        };
        let Some(set) = serde_json::from_slice::<super::MySqlCheckpoint>(raw)
            .ok()
            .and_then(|cp| cp.gtid_set)
            .and_then(|s| GtidSet::parse(&s))
        else {
            return false;
        };
        if !done.is_subset(&set) {
            return false;
        }
        if !set.is_subset(&done) {
            return true;
        }
        super::job_mark(raw).ok().flatten().is_some_and(|m| {
            m.id > job.id
                || (m.id == job.id && (m.done || m.seq >= job.done_seq))
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const U: &str = "3e11fa47-71ca-11e1-9e33-c80aa9429562";

    fn record(done_at: Option<&str>) -> JobRecord {
        JobRecord {
            format: crate::snapshot_jobs::JOB_FORMAT,
            id: 2,
            request_id: "r".into(),
            origin: crate::snapshot_jobs::JobOrigin::Rest,
            tables: vec!["db.t".into()],
            resync: vec![],
            state: JobState::Copied,
            run: None,
            cancel_requested: false,
            done_at: done_at.map(str::to_string),
            done_seq: 3,
            rows: 0,
            error: None,
            created_ms: 0,
            updated_ms: 0,
        }
    }

    fn cp(through: u64, mark: Option<(u64, u64, bool)>) -> Option<Vec<u8>> {
        let mut v = serde_json::json!({
            "file": "mysql-bin.000001",
            "pos": 4,
            "gtid_set": format!("{U}:1-{through}"),
            "gtid_format": super::super::GTID_FORMAT,
        });
        if let Some((id, seq, done)) = mark {
            v["snapshot_job"] = serde_json::json!(
                {"id": id, "seq": seq, "done": done, "cursor": {}}
            );
        }
        Some(serde_json::to_vec(&v).unwrap())
    }

    /// Job 2 emitted its last chunk at seq 3, executed set 1-20.
    #[test]
    fn a_copied_job_is_done_once_every_sink_took_its_last_chunk() {
        let at = format!("{U}:1-20");
        let job = record(Some(&at));
        let took = |s: &[Option<Vec<u8>>]| every_sink_took(&job, s);
        assert!(took(&[cp(21, None), cp(20, Some((2, 3, true)))]));
        assert!(took(&[cp(20, Some((2, 3, false)))]));
        assert!(took(&[cp(20, Some((3, 1, false)))]));
        assert!(!took(&[cp(20, Some((2, 2, false)))]));
        assert!(!took(&[cp(20, None)]));
        assert!(!took(&[cp(19, Some((2, 9, true)))]));
        assert!(!took(&[cp(30, None), None]));
        assert!(!every_sink_took(&record(None), &[cp(30, None)]));
        let empty = JobRecord {
            done_seq: 0,
            ..record(Some(&at))
        };
        assert!(every_sink_took(&empty, &[cp(1, None)]));
    }
}
