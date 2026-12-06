//! Table jobs of a PostgreSQL source (see `crate::snapshot_jobs`): the
//! replication loop takes the next unfinished job when no copy runs,
//! prepares its tables and copies them with the chunked driver while the
//! stream continues; a copied job is done once every sink holds its done
//! mark.

use std::sync::Arc;
use std::time::Duration;

use checkpoints::CheckpointStore;
use deltaforge_core::{SourceError, SourceResult};
use tokio::sync::mpsc;
use tracing::{info, warn};

use super::postgres_chunked::{
    self, ChunkDriver, ChunkResult, ChunkedStart, JobResume, Owner, Reader,
};
use super::{PostgresCheckpoint, PostgresSource, RunCtx};
use crate::snapshot_generation::PersistedLineage;
use crate::snapshot_jobs::{JobError, JobRecord, JobState, JobStore};
use crate::snapshot_queue::PlanItem;

/// Snapshot rows of table jobs are numbered apart from generations'.
pub(crate) const JOB_GENERATION_BASE: u64 = 1 << 62;

/// How long a job waits for its connections before the loop goes on (it is
/// taken again at a later pass).
const PERMIT_WAIT: Duration = Duration::from_secs(1);

fn other(e: impl std::fmt::Display) -> SourceError {
    SourceError::Other(anyhow::anyhow!("snapshot job: {e}"))
}

fn hex(s: &str) -> String {
    s.bytes().map(|b| format!("{b:02x}")).collect()
}

/// A job item's key (orders the job's tables and names them in its cursor).
fn item_key(item: &PlanItem) -> String {
    format!("{}/{}", hex(&item.qualifier), hex(&item.table))
}

/// `schema.table` as asked: its two parts.
pub(crate) fn split_table(t: &str) -> Option<(String, String)> {
    let (s, t) = t.trim().split_once('.')?;
    (!s.is_empty() && !t.is_empty()).then(|| (s.to_string(), t.to_string()))
}

impl PostgresSource {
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
        chkpt_store: &Arc<dyn CheckpointStore>,
    ) -> SourceResult<Option<mpsc::Receiver<ChunkResult>>> {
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
                match postgres_chunked::job_resume(job.id, &stored) {
                    JobResume::Copied => {
                        set_state(&jobs, job.id, JobState::Done, None).await?;
                        Ok(None)
                    }
                    JobResume::At { cursor, seq, hold } => {
                        self.start_job(ctx, run, &jobs, job, cursor, seq, hold)
                            .await
                    }
                }
            }
            _ => Ok(None),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn start_job(
        &self,
        ctx: &mut RunCtx,
        run: &str,
        jobs: &JobStore,
        job: JobRecord,
        cursor: crate::snapshot_position::ChunkCursor,
        seq: u64,
        hold: pgwire_replication::Lsn,
    ) -> SourceResult<Option<mpsc::Receiver<ChunkResult>>> {
        let id = job.id;
        let mut tables = Vec::with_capacity(job.tables.len());
        for t in &job.tables {
            match split_table(t) {
                Some((s, n)) if ctx.allow.matches(&s, &n) => {
                    tables.push((s, n))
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
                        format!("{t:?} is not schema.table"),
                    )
                    .await;
                }
            }
        }
        tables.sort();
        tables.dedup();
        let Ok(permits) = tokio::time::timeout(
            PERMIT_WAIT,
            self.chunked_permits(&ctx.cancel),
        )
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
        let items = match self.prepare_job(ctx, tables).await {
            Ok(items) => items,
            Err(e) => return fail_job(jobs, id, format!("{e}")).await,
        };
        let mut items: Vec<(String, PlanItem)> =
            items.into_iter().map(|i| (item_key(&i), i)).collect();
        items.sort_by(|a, b| a.0.cmp(&b.0));
        let lineage = PersistedLineage::Postgres {
            system_identifier: ctx.system_identifier,
        };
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
            hold: hold.max(ctx.resume_lsn),
            chunk_size: self.snapshot_cfg.chunk_size,
            max_window_keys: self.snapshot_cfg.max_window_keys,
            page_size: self.snapshot_cfg.discovery_page_size,
            lanes: self.snapshot_cfg.max_parallel_tables,
            reader: Reader {
                dsn: self.dsn.clone(),
                loader: ctx.schema.clone(),
                source_id: self.id.clone(),
                pipeline: self.pipeline.clone(),
                tenant: self.tenant.clone(),
                generation: JOB_GENERATION_BASE + id,
                lineage,
                type_mapping: self.type_mapping,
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
        ctx.progress_members = Some(driver.members());
        ctx.refresh_stamp();
        ctx.chunked = Some(Box::new(driver));
        Ok(Some(rx))
    }

    /// The job's tables prepared on one catalog session.
    async fn prepare_job(
        &self,
        ctx: &RunCtx,
        tables: Vec<(String, String)>,
    ) -> SourceResult<Vec<PlanItem>> {
        let (client, conn) =
            tokio_postgres::connect(self.dsn.expose(), tokio_postgres::NoTls)
                .await
                .map_err(|e| SourceError::Other(e.into()))?;
        let conn_task = tokio::spawn(async move {
            let _ = conn.await;
        });
        let r = async {
            client
                .batch_execute(
                    "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY",
                )
                .await
                .map_err(|e| SourceError::Other(e.into()))?;
            let items =
                self.prepare_tables(&ctx.schema, &client, tables).await?;
            client
                .batch_execute("COMMIT")
                .await
                .map_err(|e| SourceError::Other(e.into()))?;
            Ok(items)
        }
        .await;
        drop(client);
        conn_task.abort();
        r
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

/// Whether every sink took copied job `job`: its stored position is past
/// the job's last stream position, or holds the job's mark at its last
/// chunk or after (its done mark), or a later job's. A job that emitted no
/// chunk was taken. A sink without a position has not taken it.
fn every_sink_took(job: &JobRecord, stored: &[Option<Vec<u8>>]) -> bool {
    if job.done_seq == 0 {
        return true;
    }
    let Some(done) = job
        .done_at
        .as_deref()
        .and_then(|l| pgwire_replication::Lsn::parse(l).ok())
    else {
        return false;
    };
    stored.iter().all(|raw| {
        let Some(cp) = raw
            .as_deref()
            .and_then(|r| serde_json::from_slice::<PostgresCheckpoint>(r).ok())
        else {
            return false;
        };
        let Ok(lsn) = pgwire_replication::Lsn::parse(&cp.lsn) else {
            return false;
        };
        lsn > done
            || cp.snapshot_job.as_ref().is_some_and(|m| {
                m.id > job.id
                    || (m.id == job.id && (m.done || m.seq >= job.done_seq))
            })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(done_at: Option<&str>) -> JobRecord {
        JobRecord {
            format: crate::snapshot_jobs::JOB_FORMAT,
            id: 2,
            request_id: "r".into(),
            origin: crate::snapshot_jobs::JobOrigin::Rest,
            tables: vec!["public.t".into()],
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

    fn cp(lsn: &str, mark: Option<(u64, u64, bool)>) -> Option<Vec<u8>> {
        let mut v = serde_json::json!({"lsn": lsn, "tx_id": null});
        if let Some((id, seq, done)) = mark {
            v["snapshot_job"] = serde_json::json!(
                {"id": id, "seq": seq, "done": done, "cursor": {}}
            );
        }
        Some(serde_json::to_vec(&v).unwrap())
    }

    /// Job 2 emitted its last chunk at seq 3, position 0/20.
    #[test]
    fn a_copied_job_is_done_once_every_sink_took_its_last_chunk() {
        let job = record(Some("0/20"));
        let took = |s: &[Option<Vec<u8>>]| every_sink_took(&job, s);
        assert!(took(&[cp("0/21", None), cp("0/20", Some((2, 3, true)))]));
        assert!(took(&[cp("0/20", Some((2, 3, false)))]));
        assert!(took(&[cp("0/20", Some((3, 1, false)))]));
        assert!(!took(&[cp("0/20", Some((2, 2, false)))]));
        assert!(!took(&[cp("0/20", None)]));
        assert!(!took(&[cp("0/30", None), None]));
        assert!(!every_sink_took(&record(None), &[cp("0/30", None)]));
        let empty = JobRecord {
            done_seq: 0,
            ..record(Some("0/20"))
        };
        assert!(every_sink_took(&empty, &[cp("0/1", None)]));
    }

    #[test]
    fn a_table_is_named_schema_dot_table() {
        assert_eq!(
            split_table("public.orders"),
            Some(("public".into(), "orders".into()))
        );
        assert_eq!(split_table("orders"), None);
        assert_eq!(split_table(".x"), None);
    }
}
