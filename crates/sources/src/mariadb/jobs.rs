//! Table jobs of a MariaDB source (see `crate::snapshot_jobs`): the stream
//! loop takes the next unfinished job when no copy runs, prepares its
//! tables and copies them with the online driver while the stream
//! continues; a copied job is done once every sink holds its done mark.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, bail};
use checkpoints::CheckpointStore;
use common::AllowList;
use deltaforge_core::{CheckpointOrder, SourceError, SourceResult};
use mysql_async::Conn;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use super::catalog::{TableRead, read_table};
use super::checkpoint::{MariadbCheckpoint, compare_checkpoints};
use super::ddl_reader::DdlReader;
use super::gtid_position::MariadbGtidPosition;
use super::online;
use super::source::MariadbSource;
use crate::mysql::job_mark;
use crate::snapshot_generation::PersistedLineage;
use crate::snapshot_jobs::{
    JOB_GENERATION_BASE, JobError, JobRecord, JobState, JobStore, item_key,
    split_table,
};
use crate::snapshot_position::ChunkCursor;
use crate::snapshot_queue::PlanItem;

/// How long a job waits for its connections before the loop goes on (it is
/// taken again at a later pass).
const PERMIT_WAIT: Duration = Duration::from_secs(1);

fn other(e: impl std::fmt::Display) -> SourceError {
    SourceError::Other(anyhow::anyhow!("snapshot job: {e}"))
}

/// What a job pass needs from the running stream.
pub(super) struct JobCtx<'a> {
    pub chkpt: &'a Arc<dyn CheckpointStore>,
    /// This process run's id (a job records the run copying it).
    pub run: &'a str,
    pub lineage: &'a str,
    pub topology: [u8; 16],
    pub conn: &'a mut Conn,
    pub ddl: Arc<DdlReader>,
    /// The stream's position after its last whole transaction.
    pub position: &'a MariadbGtidPosition,
    pub cancel: &'a CancellationToken,
    /// The failover drift checks of the run.
    pub drift: &'a Arc<super::drift::Drift>,
}

/// A started job's copy.
pub(super) type Started = (
    Box<online::ChunkDriver>,
    mpsc::Receiver<online::ChunkResult>,
);

impl MariadbSource {
    pub(crate) fn jobs(&self) -> JobStore {
        JobStore::new(self.backend.clone(), &self.id)
    }

    /// The sinks' stored checkpoints (the pipeline's cohort).
    async fn sink_positions(
        &self,
        chkpt: &Arc<dyn CheckpointStore>,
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
                chkpt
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
        c: JobCtx<'_>,
    ) -> SourceResult<Option<Started>> {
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
        let stored = self.sink_positions(c.chkpt).await?;
        match job.state {
            JobState::Copied => {
                if every_sink_took(&job, c.lineage, &stored) {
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
                match job_resume(job.id, c.lineage, &stored).map_err(other)? {
                    JobResume::Copied => {
                        set_state(&jobs, job.id, JobState::Done, None).await?;
                        Ok(None)
                    }
                    JobResume::At { cursor, seq, hold } => {
                        let hold = match hold {
                            None => c.position.clone(),
                            Some(h) => match h.compare(c.position) {
                                CheckpointOrder::Before
                                | CheckpointOrder::Equal => c.position.clone(),
                                CheckpointOrder::After => h,
                                CheckpointOrder::Incomparable => {
                                    return fail_job(
                                        &jobs,
                                        job.id,
                                        format!(
                                            "the sinks' position {h} is not \
                                             in the stream's history ({})",
                                            c.position
                                        ),
                                    )
                                    .await;
                                }
                            },
                        };
                        self.start_job(c, &jobs, job, cursor, seq, hold).await
                    }
                }
            }
            _ => Ok(None),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn start_job(
        &self,
        c: JobCtx<'_>,
        jobs: &JobStore,
        job: JobRecord,
        cursor: ChunkCursor,
        seq: u64,
        hold: MariadbGtidPosition,
    ) -> SourceResult<Option<Started>> {
        let id = job.id;
        let allow = AllowList::new(&self.tables);
        let mut tables = Vec::with_capacity(job.tables.len());
        for t in &job.tables {
            match split_table(t) {
                Some((d, n)) if allow.matches(&d, &n) => tables.push((d, n)),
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
        let Ok(permits) =
            tokio::time::timeout(PERMIT_WAIT, self.online_permits(c.cancel))
                .await
        else {
            return Ok(None);
        };
        let permits = permits?;
        let run = c.run.to_string();
        jobs.update(id, |r| {
            if r.state.finished() {
                return Err(JobError::State {
                    id,
                    state: r.state,
                    what: "is finished",
                });
            }
            r.state = JobState::Running;
            r.run = Some(run.clone());
            Ok(())
        })
        .await
        .map_err(other)?;
        let items = match self.prepare_job(c.conn, &tables, c.drift).await {
            Ok(items) => items,
            // A schema drift halt fails the job and stops the source.
            Err(e) if e.draft().is_some() => {
                let _ = fail_job(jobs, id, format!("{e}")).await;
                return Err(e);
            }
            Err(e) => return fail_job(jobs, id, format!("{e}")).await,
        };
        let mut items: Vec<(String, PlanItem)> =
            items.into_iter().map(|i| (item_key(&i), i)).collect();
        items.sort_by(|a, b| a.0.cmp(&b.0));
        let lineage = PersistedLineage::Mariadb {
            topology: c.topology,
        };
        let (driver, rx) = online::ChunkDriver::start(online::ChunkedStart {
            owner: online::Owner::Job {
                jobs: jobs.clone(),
                id,
                items,
            },
            run,
            lineage: lineage.clone(),
            cursor,
            seq,
            hold,
            chunk_size: self.snapshot_cfg.chunk_size,
            max_window_keys: self.snapshot_cfg.max_window_keys,
            page_size: self.snapshot_cfg.discovery_page_size,
            lanes: self.snapshot_cfg.max_parallel_tables,
            reader: online::Reader {
                dsn: self.dsn.clone(),
                source_id: self.id.clone(),
                pipeline: self.pipeline.clone(),
                tenant: self.tenant.clone(),
                generation: JOB_GENERATION_BASE + id,
                lineage,
                type_mapping: self.type_mapping,
                registry: Arc::clone(&self.registry),
                scope: self.registry_scope.clone(),
                ddl: c.ddl,
                limits: self.limits,
                visible_wait: self.limits.reader_wait,
                drift: Arc::clone(c.drift),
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
        Ok(Some((Box::new(driver), rx)))
    }

    /// The job's tables as plan items: each one's schema read from the
    /// catalog and registered, identity resolved. The reader proves each
    /// table's shape at its first chunk.
    async fn prepare_job(
        &self,
        conn: &mut Conn,
        tables: &[(String, String)],
        drift: &super::drift::Drift,
    ) -> SourceResult<Vec<PlanItem>> {
        let scope = self.registry_scope.current()?;
        let mut items = Vec::with_capacity(tables.len());
        for (db, table) in tables {
            let schema = match read_table(conn, db, table).await? {
                TableRead::Found(s) => s,
                read => {
                    return Err(SourceError::Schema {
                        details: format!("{db}.{table} reads as {read:?}")
                            .into(),
                    });
                }
            };
            drift.check(db, table, &schema).await?;
            let fingerprint =
                schema_registry::SourceSchema::fingerprint(&schema);
            let json = serde_json::to_value(&schema).map_err(other)?;
            let registered = self
                .registry
                .register_version(
                    &scope.key(db, table),
                    &fingerprint,
                    &json,
                    None,
                )
                .await
                .map_err(SourceError::Other)?;
            items.push(self.plan_item(
                db.clone(),
                table.clone(),
                &schema,
                registered.version,
            )?);
        }
        Ok(items)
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
) -> SourceResult<Option<Started>> {
    warn!(job = id, error = %error, "snapshot job failed");
    set_state(jobs, id, JobState::Failed, Some(error)).await?;
    Ok(None)
}

/// Where a table job continues, from its sinks' stored positions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum JobResume {
    /// Every sink holds the job's done mark: its rows are all out.
    Copied,
    /// Copy at `cursor` (the lowest sink's), numbering chunks above `seq`
    /// (every sink's highest), emitting none before the stream holds `hold`
    /// (the highest sink's position; `None`: no sink has one).
    At {
        cursor: ChunkCursor,
        seq: u64,
        hold: Option<MariadbGtidPosition>,
    },
}

/// A sink's stored checkpoint of lineage `lineage`.
fn parse(raw: &[u8], lineage: &str) -> anyhow::Result<MariadbCheckpoint> {
    let cp = MariadbCheckpoint::parse(raw)
        .map_err(anyhow::Error::msg)
        .context("a sink's stored position")?;
    if cp.lineage != lineage {
        bail!(
            "a sink's stored position belongs to lineage {}, the source is \
             {lineage}",
            cp.lineage
        );
    }
    Ok(cp)
}

/// [`JobResume`] of job `id` from each sink's stored checkpoint (`None`: a
/// sink without one).
pub(crate) fn job_resume(
    id: u64,
    lineage: &str,
    stored: &[Option<Vec<u8>>],
) -> anyhow::Result<JobResume> {
    let mut seq = 0;
    let mut low: Option<&[u8]> = None;
    let mut high: Option<&[u8]> = None;
    for raw in stored.iter().flatten() {
        parse(raw, lineage)?;
        if let Some(m) = job_mark(raw)
            .context("a sink's job mark")?
            .filter(|m| m.id == id)
        {
            seq = seq.max(m.seq);
        }
        for (slot, keep) in [
            (&mut low, CheckpointOrder::Before),
            (&mut high, CheckpointOrder::After),
        ] {
            match slot {
                None => *slot = Some(raw),
                Some(cur) => match compare_checkpoints(raw, cur) {
                    o if o == keep => *slot = Some(raw),
                    CheckpointOrder::Incomparable => bail!(
                        "the sinks' stored positions are not ordered: the \
                         job cannot resume"
                    ),
                    _ => {}
                },
            }
        }
    }
    let hold = high
        .map(|h| parse(h, lineage).map(|cp| cp.position))
        .transpose()?;
    let mine = match low {
        Some(l) => job_mark(l)?.filter(|m| m.id == id),
        None => None,
    };
    Ok(match mine {
        Some(m) if m.done => JobResume::Copied,
        Some(m) => JobResume::At {
            cursor: m.cursor,
            seq,
            hold,
        },
        // The lowest sink is before the job: its copy starts over.
        None => JobResume::At {
            cursor: ChunkCursor::default(),
            seq,
            hold,
        },
    })
}

/// Whether every sink took copied job `job`: its stored position is past
/// the job's last position, or equals it holding the job's mark at its last
/// chunk or after (its done mark), or a later job's. A job that emitted no
/// chunk was taken. A sink without a position has not taken it.
fn every_sink_took(
    job: &JobRecord,
    lineage: &str,
    stored: &[Option<Vec<u8>>],
) -> bool {
    if job.done_seq == 0 {
        return true;
    }
    let Some(done) = job
        .done_at
        .as_deref()
        .and_then(|d| MariadbGtidPosition::parse(d).ok())
    else {
        return false;
    };
    stored.iter().all(|raw| {
        let Some(raw) = raw.as_deref() else {
            return false;
        };
        let Ok(cp) = parse(raw, lineage) else {
            return false;
        };
        match done.compare(&cp.position) {
            CheckpointOrder::Before => true,
            CheckpointOrder::Equal => {
                job_mark(raw).ok().flatten().is_some_and(|m| {
                    m.id > job.id
                        || (m.id == job.id && (m.done || m.seq >= job.done_seq))
                })
            }
            _ => false,
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const L: &str = "0123456789abcdef0123456789abcdef";

    fn cp(gtid: &str, mark: Option<(u64, u64, bool)>) -> Option<Vec<u8>> {
        let mut v: serde_json::Value = serde_json::from_slice(
            &MariadbCheckpoint::new(
                L.into(),
                MariadbGtidPosition::parse(gtid).unwrap(),
            )
            .to_bytes(),
        )
        .unwrap();
        if let Some((id, seq, done)) = mark {
            v["snapshot_job"] = serde_json::json!({
                "id": id, "seq": seq, "done": done,
                "cursor": {"issued": format!("k{seq}")}
            });
        }
        Some(serde_json::to_vec(&v).unwrap())
    }

    fn record(done_at: Option<&str>, done_seq: u64) -> JobRecord {
        JobRecord {
            format: crate::snapshot_jobs::JOB_FORMAT,
            id: 3,
            request_id: "r".into(),
            origin: crate::snapshot_jobs::JobOrigin::Rest,
            tables: vec!["d.t".into()],
            resync: vec![],
            state: JobState::Copied,
            cancel_requested: false,
            run: None,
            done_at: done_at.map(str::to_string),
            done_seq,
            rows: 0,
            error: None,
            created_ms: 0,
            updated_ms: 0,
        }
    }

    #[test]
    fn a_job_resumes_at_the_lowest_sinks_cursor_held_at_the_highest() {
        let r = job_resume(
            3,
            L,
            &[
                cp("0-1-9", Some((3, 4, false))),
                cp("0-1-7", Some((3, 2, false))),
                None,
            ],
        )
        .unwrap();
        let JobResume::At { cursor, seq, hold } = r else {
            panic!("{r:?}")
        };
        assert_eq!(cursor.issued.as_deref(), Some("k2"));
        assert_eq!(seq, 4);
        assert_eq!(hold.unwrap().to_string(), "0-1-9");
        // The lowest sink before the job: from the start.
        let r = job_resume(
            3,
            L,
            &[cp("0-1-5", None), cp("0-1-9", Some((3, 4, false)))],
        )
        .unwrap();
        assert!(
            matches!(r, JobResume::At { cursor, seq: 4, .. } if cursor == ChunkCursor::default())
        );
        // Every sink past the done mark: copied.
        assert_eq!(
            job_resume(3, L, &[cp("0-1-9", Some((3, 5, true)))]).unwrap(),
            JobResume::Copied
        );
        // Positions of two histories, or another lineage: refused.
        assert!(
            job_resume(3, L, &[cp("0-1-9", None), cp("0-2-9", None)]).is_err()
        );
        let foreign = MariadbCheckpoint::new(
            "1123456789abcdef0123456789abcdef".into(),
            MariadbGtidPosition::parse("0-1-9").unwrap(),
        )
        .to_bytes();
        assert!(job_resume(3, L, &[Some(foreign)]).is_err());
        // No sink position: from the start, no hold.
        assert_eq!(
            job_resume(3, L, &[None]).unwrap(),
            JobResume::At {
                cursor: ChunkCursor::default(),
                seq: 0,
                hold: None
            }
        );
    }

    #[test]
    fn a_copied_job_is_done_once_every_sink_took_its_last_chunk() {
        let job = record(Some("0-1-9"), 4);
        assert!(every_sink_took(&job, L, &[cp("0-1-10", None)]));
        assert!(every_sink_took(
            &job,
            L,
            &[cp("0-1-9", Some((3, 4, false)))]
        ));
        assert!(every_sink_took(&job, L, &[cp("0-1-9", Some((3, 4, true)))]));
        assert!(every_sink_took(
            &job,
            L,
            &[cp("0-1-9", Some((4, 1, false)))]
        ));
        assert!(!every_sink_took(
            &job,
            L,
            &[cp("0-1-9", Some((3, 3, false)))]
        ));
        assert!(!every_sink_took(&job, L, &[cp("0-1-9", None)]));
        assert!(!every_sink_took(&job, L, &[cp("0-1-8", None)]));
        assert!(!every_sink_took(&job, L, &[cp("0-1-10", None), None]));
        // A job that emitted no chunk was taken.
        assert!(every_sink_took(&record(None, 0), L, &[None]));
    }
}
