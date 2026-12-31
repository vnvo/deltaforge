//! Table jobs of a MongoDB source (see `crate::snapshot_jobs`): the stream
//! loop takes the next unfinished job when no copy runs and copies its
//! collections with the online driver while the stream continues; a copied
//! job is done once every sink holds its done mark.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, bail};
use checkpoints::CheckpointStore;
use deltaforge_core::{CheckpointOrder, SourceError, SourceResult};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use super::checkpoint::{self, MongoCheckpoint};
use super::generation::plan_item;
use super::online::{self, Mg, MongoPos};
use super::selection::Selection;
use super::source::MongodbSource;
use crate::snapshot_generation::PersistedLineage;
use crate::snapshot_jobs::{
    JOB_GENERATION_BASE, JobError, JobRecord, JobState, JobStore, item_key,
    job_mark, split_table,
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
    pub replica_set: [u8; 12],
    /// The deployment is a sharded cluster.
    pub sharded: bool,
    /// The registered versions of the collections' key shapes.
    pub versions: &'a Arc<super::versions::Versions>,
    pub client: &'a mongodb::Client,
    /// The stream's position after its last whole transaction.
    pub position: MongoPos,
    pub cancel: &'a CancellationToken,
}

/// A started job's copy.
pub(super) type Started = (
    Box<crate::online_snapshot::ChunkDriver<Mg>>,
    mpsc::Receiver<online::ChunkResult>,
);

impl MongodbSource {
    pub(crate) fn jobs(&self) -> JobStore {
        JobStore::new(Arc::clone(&self.backend), &self.id)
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
                        let hold =
                            hold.map_or(c.position, |h| h.max(c.position));
                        self.start_job(c, &jobs, job, cursor, seq, hold).await
                    }
                }
            }
            _ => Ok(None),
        }
    }

    async fn start_job(
        &self,
        c: JobCtx<'_>,
        jobs: &JobStore,
        job: JobRecord,
        cursor: ChunkCursor,
        seq: u64,
        hold: MongoPos,
    ) -> SourceResult<Option<Started>> {
        let id = job.id;
        let sel = Selection::new(&self.collections)
            .map_err(|e| SourceError::Incompatible { details: e.into() })?;
        let mut colls = Vec::with_capacity(job.tables.len());
        for t in &job.tables {
            match split_table(t) {
                Some((d, n)) if sel.matches(&d, &n) => colls.push((d, n)),
                Some(_) => {
                    return fail_job(
                        jobs,
                        id,
                        format!(
                            "collection {t} is not captured by this source"
                        ),
                    )
                    .await;
                }
                None => {
                    return fail_job(
                        jobs,
                        id,
                        format!("{t:?} is not database.collection"),
                    )
                    .await;
                }
            }
        }
        colls.sort();
        colls.dedup();
        // The same kind of collection the snapshot copies: a plain one (a
        // name that does not exist copies nothing).
        for (d, n) in &colls {
            if n.starts_with("system.") {
                return fail_job(
                    jobs,
                    id,
                    format!("{d}.{n} is a system collection"),
                )
                .await;
            }
            match collection_kind(c.client, d, n).await {
                Ok(None) => {}
                Ok(Some(kind)) if kind == "collection" => {}
                Ok(Some(kind)) => {
                    return fail_job(
                        jobs,
                        id,
                        format!("{d}.{n} is a {kind}, not a collection"),
                    )
                    .await;
                }
                Err(e) => return Err(other(e)),
            }
        }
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
        // A collection that does not exist copies nothing (an empty chunk).
        let mut items: Vec<(String, PlanItem)> = colls
            .iter()
            .map(|(d, n)| plan_item(d, n))
            .map(|i| (item_key(&i), i))
            .collect();
        items.sort_by(|a, b| a.0.cmp(&b.0));
        let lineage = PersistedLineage::Mongodb {
            replica_set: c.replica_set,
        };
        let cursor_log = cursor.clone();
        let (driver, rx) = crate::online_snapshot::ChunkDriver::start(
            crate::online_snapshot::ChunkedStart {
                owner: crate::online_snapshot::Owner::Job {
                    jobs: jobs.clone(),
                    id,
                    items,
                },
                run,
                lineage: lineage.clone(),
                cursor,
                seq,
                hold,
                chunk_size: self.snapshot.chunk_size,
                max_window_keys: self.snapshot.max_window_keys,
                page_size: self.snapshot.discovery_page_size,
                lanes: self.snapshot.max_parallel_tables,
                reader: online::Reader {
                    versions: Arc::clone(c.versions),
                    source_id: self.id.clone(),
                    sharded: c.sharded,
                    client: c.client.clone(),
                    lineage,
                    tenant: self.tenant.clone(),
                    json_mode: self.json_mode,
                    generation: JOB_GENERATION_BASE + id,
                },
                permits,
            },
        )
        .map_err(SourceError::Other)?;
        info!(
            source_id = %self.id,
            job = id,
            collections = job.tables.len(),
            request = %job.request_id,
            cursor = ?cursor_log,
            seq,
            "snapshot job started"
        );
        Ok(Some((Box::new(driver), rx)))
    }
}

/// The `type` listCollections gives collection `coll` of `db` (`None`: no
/// such collection).
async fn collection_kind(
    client: &mongodb::Client,
    db: &str,
    coll: &str,
) -> anyhow::Result<Option<String>> {
    let reply = client
        .database(db)
        .run_command(mongodb::bson::doc! {
            "listCollections": 1,
            "filter": {"name": coll},
            "nameOnly": false,
        })
        .await
        .with_context(|| format!("list collection {db}.{coll}"))?;
    let batch = reply
        .get_document("cursor")
        .and_then(|c| c.get_array("firstBatch"))
        .context("a listCollections reply without a cursor")?;
    Ok(batch
        .first()
        .and_then(|b| b.as_document())
        .map(|d| d.get_str("type").unwrap_or("collection").to_string()))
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
    /// Every sink holds the job's done mark: its documents are all out.
    Copied,
    /// Copy at `cursor` (the lowest sink's), numbering chunks above `seq`
    /// (every sink's highest), emitting none before the stream holds `hold`
    /// (the highest sink's position; `None`: no sink has one).
    At {
        cursor: ChunkCursor,
        seq: u64,
        hold: Option<MongoPos>,
    },
}

/// A sink's stored checkpoint of replica set `lineage`.
fn parse(raw: &[u8], lineage: &str) -> anyhow::Result<MongoCheckpoint> {
    let cp = checkpoint::decode(raw).context("a sink's stored position")?;
    if cp.lineage != lineage {
        bail!(
            "a sink's stored position belongs to replica set {}, the source \
             is {lineage}",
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
                Some(cur) => match checkpoint::stream_order(raw, cur) {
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
        .map(|h| parse(h, lineage).map(|cp| MongoPos::of(&cp)))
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
    let Some(done) = job.done_at.as_deref().and_then(MongoPos::parse) else {
        return false;
    };
    stored.iter().all(|raw| {
        let Some(raw) = raw.as_deref() else {
            return false;
        };
        let Ok(cp) = parse(raw, lineage) else {
            return false;
        };
        match done.cmp(&MongoPos::of(&cp)) {
            std::cmp::Ordering::Less => true,
            std::cmp::Ordering::Equal => {
                job_mark(raw).ok().flatten().is_some_and(|m| {
                    m.id > job.id
                        || (m.id == job.id && (m.done || m.seq >= job.done_seq))
                })
            }
            std::cmp::Ordering::Greater => false,
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cp(t: u32, seq: u32, job: Option<(u64, u64, bool)>) -> Vec<u8> {
        let mut raw = checkpoint::encode(&MongoCheckpoint::new(
            "rs".into(),
            (t, 1),
            seq,
            vec![t as u8, seq as u8],
        ));
        if let Some((id, s, done)) = job {
            let mark = crate::snapshot_jobs::JobMark {
                id,
                seq: s,
                done,
                cancelled: false,
                cursor: ChunkCursor::default(),
            };
            raw.truncate(raw.len() - 1);
            raw.extend_from_slice(
                format!(
                    ",\"snapshot_job\":{}}}",
                    serde_json::to_string(&mark).unwrap()
                )
                .as_bytes(),
            );
        }
        raw
    }

    #[test]
    fn a_stored_job_mark_gives_its_cursor() {
        let raw = br#"{"mongodb":1,"lineage":"6b35371ca7ef8a124b65b294","cluster_time":[1798649628,3024],"seq":4294967295,"token":"3100","snapshot_job":{"id":1,"seq":20,"cursor":{"issued":"73686f70/74","lanes":[{"item":"73686f70/74","after":["{\"$numberLong\":\"400\"}"]}]}}}"#;
        match job_resume(1, "6b35371ca7ef8a124b65b294", &[Some(raw.to_vec())])
            .unwrap()
        {
            JobResume::At { cursor, seq, .. } => {
                assert_eq!(seq, 20);
                assert_eq!(cursor.issued.as_deref(), Some("73686f70/74"));
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_position_round_trips_through_its_text() {
        let p = MongoPos {
            cluster_time: (10, 2),
            seq: u32::MAX,
        };
        assert_eq!(MongoPos::parse(&p.to_string()), Some(p));
        assert_eq!(MongoPos::parse("10.2"), None);
        assert_eq!(MongoPos::parse("a.b.c"), None);
    }

    #[test]
    fn a_job_resumes_at_its_lowest_sink_and_is_copied_at_its_done_mark() {
        // Both sinks hold job 1's done mark: copied.
        let done = cp(10, 0, Some((1, 4, true)));
        assert_eq!(
            job_resume(1, "rs", &[Some(done.clone()), Some(done)]).unwrap(),
            JobResume::Copied
        );
        // One sink is before the job: it starts over, held at the other's
        // position.
        let r = job_resume(
            1,
            "rs",
            &[Some(cp(9, 0, None)), Some(cp(10, 0, Some((1, 3, false))))],
        )
        .unwrap();
        assert_eq!(
            r,
            JobResume::At {
                cursor: ChunkCursor::default(),
                seq: 3,
                hold: Some(MongoPos {
                    cluster_time: (10, 1),
                    seq: 0
                }),
            }
        );
        // Another replica set: refused.
        let mut other = checkpoint::decode(&cp(9, 0, None)).unwrap();
        other.lineage = "rs-b".into();
        assert!(
            job_resume(1, "rs", &[Some(checkpoint::encode(&other))]).is_err()
        );
    }
}
