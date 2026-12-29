//! Table jobs: on-demand copies of some of a source's tables while it
//! streams (asked for through the REST API or a signal). One durable record
//! per job, numbered per source; a request id makes a request act once.
//!
//! Layout (slot namespace [`JOBS_NS`]), keys per source `hex(source)`:
//! - `{src}/next`: the next job number (a counter written by CAS);
//! - `{src}/job/{n:016x}`: job `n` (JSON [`JobRecord`]);
//! - `{src}/req/{hex(request id)}`: the job number a request created.
//!
//! The running source takes the lowest job still queued or running when no
//! other job and no snapshot generation runs; every change is a CAS.

use serde::{Deserialize, Serialize};
use storage::ArcStorageBackend;
use thiserror::Error;
use tracing::{info, warn};

pub const JOBS_NS: &str = "snapshot_jobs";
/// The record format this release writes and reads.
pub const JOB_FORMAT: u32 = 1;
/// The most tables one job may name.
pub const MAX_JOB_TABLES: usize = 10_000;
/// Finished jobs kept per source (older ones are removed as jobs are added).
pub const FINISHED_KEPT: usize = 100;

#[derive(Debug, Error)]
pub enum JobError {
    #[error("snapshot job store: {0}")]
    Store(String),
    #[error("snapshot job record is corrupt: {0}")]
    Corrupt(String),
    #[error("snapshot job {0} not found")]
    NotFound(u64),
    #[error("snapshot job {id} is {state:?}: {what}")]
    State {
        id: u64,
        state: JobState,
        what: &'static str,
    },
    #[error("snapshot job record changed concurrently")]
    Conflict,
    #[error("invalid snapshot job request: {0}")]
    Invalid(String),
}

pub type Result<T> = std::result::Result<T, JobError>;

/// Snapshot rows of table jobs are numbered apart from generations'.
pub(crate) const JOB_GENERATION_BASE: u64 = 1 << 62;

/// A job item's key (orders the job's tables and names them in its cursor).
pub(crate) fn item_key(item: &crate::snapshot_queue::PlanItem) -> String {
    format!("{}/{}", hex(&item.qualifier), hex(&item.table))
}

/// `schema.table` (PostgreSQL) or `database.table` (MySQL) as asked: its
/// two parts.
pub(crate) fn split_table(t: &str) -> Option<(String, String)> {
    let (s, t) = t.trim().split_once('.')?;
    (!s.is_empty() && !t.is_empty()).then(|| (s.to_string(), t.to_string()))
}

/// A table job's mark on a stream position: positions emitted while the
/// job runs (and its last, done mark) carry it. Orders positions at one
/// stream position.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JobMark {
    /// The job's number (rising per source).
    pub id: u64,
    /// The job's publish order: one more per chunk emitted.
    pub seq: u64,
    /// Every chunk of the job was emitted.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub done: bool,
    /// On the done mark: the copy stopped early on a cancel, so some rows
    /// of its tables were not emitted (a resync never sweeps after it).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub cancelled: bool,
    pub cursor: crate::snapshot_position::ChunkCursor,
}

/// The table-job mark of a position's checkpoint bytes (any source), if it
/// carries one.
pub fn job_mark(checkpoint: &[u8]) -> serde_json::Result<Option<JobMark>> {
    #[derive(Deserialize)]
    struct Marked {
        #[serde(default)]
        snapshot_job: Option<JobMark>,
    }
    if checkpoint.is_empty() {
        return Ok(None);
    }
    serde_json::from_slice::<Marked>(checkpoint).map(|m| m.snapshot_job)
}

impl JobMark {
    /// The order of positions at one stream position: unmarked first, then
    /// by job, publish order, and the done mark last.
    pub(crate) fn key(mark: Option<&Self>) -> (u64, u64, bool) {
        mark.map_or((0, 0, false), |m| (m.id, m.seq, m.done))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobState {
    /// Waiting for its turn.
    Queued,
    /// Its rows are being copied.
    Running,
    /// Every row was emitted; waiting for the sinks to take its last mark.
    Copied,
    /// The sinks took every row.
    Done,
    /// Cancelled before it finished (rows already emitted stay emitted).
    Cancelled,
    /// Stopped by an error (see `error`).
    Failed,
}

impl JobState {
    pub fn finished(self) -> bool {
        matches!(self, Self::Done | Self::Cancelled | Self::Failed)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobOrigin {
    Rest,
    SignalTable,
    SignalMessage,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JobRecord {
    pub format: u32,
    pub id: u64,
    pub request_id: String,
    pub origin: JobOrigin,
    /// The tables to copy, `schema.table`, as asked.
    pub tables: Vec<String>,
    /// Sinks that resync their target tables with this job: rows only the
    /// target has are deleted once every row was copied.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub resync: Vec<String>,
    pub state: JobState,
    /// The run (source process run) copying it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run: Option<String>,
    /// Cancel asked while it ran: the copy stops after its current chunks.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub cancel_requested: bool,
    /// The stream position of its done mark (state `copied` and after).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub done_at: Option<String>,
    /// The publish order of its last chunk (`0`: none was emitted).
    #[serde(default)]
    pub done_seq: u64,
    #[serde(default)]
    pub rows: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    pub created_ms: i64,
    pub updated_ms: i64,
}

/// One source's jobs.
#[derive(Clone)]
pub struct JobStore {
    backend: ArcStorageBackend,
    source: String,
}

/// A request id for a request that names none.
pub fn new_request_id() -> String {
    format!("req-{:032x}", rand::random::<u128>())
}

fn hex(s: &str) -> String {
    s.bytes().map(|b| format!("{b:02x}")).collect()
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

fn store(e: impl std::fmt::Display) -> JobError {
    JobError::Store(e.to_string())
}

impl JobStore {
    pub fn new(backend: ArcStorageBackend, source: &str) -> Self {
        Self {
            backend,
            source: source.to_string(),
        }
    }

    fn prefix(&self) -> String {
        hex(&self.source)
    }

    fn next_key(&self) -> String {
        format!("{}/next", self.prefix())
    }

    fn job_prefix(&self) -> String {
        format!("{}/job/", self.prefix())
    }

    fn job_key(&self, id: u64) -> String {
        format!("{}{id:016x}", self.job_prefix())
    }

    fn req_key(&self, request_id: &str) -> String {
        format!("{}/req/{}", self.prefix(), hex(request_id))
    }

    /// The job a request created, if any.
    pub async fn by_request(
        &self,
        request_id: &str,
    ) -> Result<Option<JobRecord>> {
        let Some((_, raw)) = self
            .backend
            .slot_get(JOBS_NS, &self.req_key(request_id))
            .await
            .map_err(store)?
        else {
            return Ok(None);
        };
        let id: u64 = serde_json::from_slice(&raw)
            .map_err(|e| JobError::Corrupt(e.to_string()))?;
        Ok(self.get(id).await?.map(|(_, r)| r))
    }

    /// Queue a job for `tables`, once per `request_id`: a request seen
    /// before answers its job (`false`: not created now).
    pub async fn create(
        &self,
        request_id: &str,
        origin: JobOrigin,
        tables: Vec<String>,
    ) -> Result<(JobRecord, bool)> {
        self.create_with(request_id, origin, tables, Vec::new())
            .await
    }

    /// [`Self::create`] with the sinks that resync their tables.
    pub async fn create_with(
        &self,
        request_id: &str,
        origin: JobOrigin,
        tables: Vec<String>,
        resync: Vec<String>,
    ) -> Result<(JobRecord, bool)> {
        if request_id.is_empty() || request_id.len() > 256 {
            return Err(JobError::Invalid(
                "a request id has 1 to 256 bytes".into(),
            ));
        }
        if tables.is_empty() || tables.len() > MAX_JOB_TABLES {
            return Err(JobError::Invalid(format!(
                "a job names 1 to {MAX_JOB_TABLES} tables"
            )));
        }
        if let Some(existing) = self.by_request(request_id).await? {
            return Ok((existing, false));
        }
        let id = self.allocate().await?;
        let now = now_ms();
        let record = JobRecord {
            format: JOB_FORMAT,
            id,
            request_id: request_id.to_string(),
            origin,
            tables,
            resync,
            state: JobState::Queued,
            run: None,
            cancel_requested: false,
            done_at: None,
            done_seq: 0,
            rows: 0,
            error: None,
            created_ms: now,
            updated_ms: now,
        };
        // The record first, then the request's index: a crash between the
        // two may run a request twice, never lose it.
        self.backend
            .slot_create(JOBS_NS, &self.job_key(id), &encode(&record)?)
            .await
            .map_err(store)?
            .ok_or_else(|| {
                JobError::Corrupt(format!("job number {id} already used"))
            })?;
        let index = serde_json::to_vec(&id).expect("a number serializes");
        let created = self
            .backend
            .slot_create(JOBS_NS, &self.req_key(request_id), &index)
            .await
            .map_err(store)?
            .is_some();
        if !created {
            // Another call created the request's job first.
            self.backend
                .slot_delete(JOBS_NS, &self.job_key(id))
                .await
                .map_err(store)?;
            let existing =
                self.by_request(request_id).await?.ok_or_else(|| {
                    JobError::Corrupt(format!(
                        "request {request_id} indexes a missing job"
                    ))
                })?;
            return Ok((existing, false));
        }
        self.trim().await?;
        Ok((record, true))
    }

    async fn allocate(&self) -> Result<u64> {
        for _ in 0..16 {
            match self
                .backend
                .slot_get(JOBS_NS, &self.next_key())
                .await
                .map_err(store)?
            {
                None => {
                    let next = serde_json::to_vec(&2u64).expect("number");
                    if self
                        .backend
                        .slot_create(JOBS_NS, &self.next_key(), &next)
                        .await
                        .map_err(store)?
                        .is_some()
                    {
                        return Ok(1);
                    }
                }
                Some((version, raw)) => {
                    let n: u64 = serde_json::from_slice(&raw)
                        .map_err(|e| JobError::Corrupt(e.to_string()))?;
                    let next = serde_json::to_vec(&(n + 1)).expect("number");
                    if self
                        .backend
                        .slot_cas(JOBS_NS, &self.next_key(), version, &next)
                        .await
                        .map_err(store)?
                    {
                        return Ok(n);
                    }
                }
            }
        }
        Err(JobError::Conflict)
    }

    pub async fn get(&self, id: u64) -> Result<Option<(u64, JobRecord)>> {
        match self
            .backend
            .slot_get(JOBS_NS, &self.job_key(id))
            .await
            .map_err(store)?
        {
            None => Ok(None),
            Some((v, raw)) => Ok(Some((v, decode(&raw)?))),
        }
    }

    /// A page of jobs in number order, after job `after`.
    pub async fn list(
        &self,
        after: Option<u64>,
        limit: usize,
    ) -> Result<Vec<JobRecord>> {
        let mut out = Vec::new();
        let mut cursor = after.map(|a| {
            storage::slot_cursor_after(
                JOBS_NS,
                Some(&self.job_prefix()),
                &self.job_key(a),
            )
        });
        while out.len() < limit {
            let page = self
                .backend
                .slot_list(
                    JOBS_NS,
                    Some(&self.job_prefix()),
                    cursor.as_deref(),
                    limit - out.len(),
                )
                .await
                .map_err(store)?;
            for rec in &page.records {
                out.push(decode(&rec.value)?);
            }
            match page.next_cursor {
                Some(c) if !page.records.is_empty() => cursor = Some(c),
                _ => break,
            }
        }
        Ok(out)
    }

    /// The job to run next: the lowest one queued, running or copied (an
    /// unfinished job is finished before a later one starts).
    pub async fn next_unfinished(&self) -> Result<Option<(u64, JobRecord)>> {
        let mut after = None;
        loop {
            let page = self.list(after, 64).await?;
            let Some(last) = page.last() else {
                return Ok(None);
            };
            after = Some(last.id);
            if let Some(r) = page.into_iter().find(|r| !r.state.finished()) {
                return self.get(r.id).await;
            }
        }
    }

    /// Change job `id` by `f` (CAS on its version); `f` refuses with an
    /// error. Retried on a concurrent change.
    pub async fn update(
        &self,
        id: u64,
        mut f: impl FnMut(&mut JobRecord) -> Result<()>,
    ) -> Result<JobRecord> {
        for _ in 0..16 {
            let (version, mut record) =
                self.get(id).await?.ok_or(JobError::NotFound(id))?;
            f(&mut record)?;
            record.updated_ms = now_ms();
            if self
                .backend
                .slot_cas(
                    JOBS_NS,
                    &self.job_key(id),
                    version,
                    &encode(&record)?,
                )
                .await
                .map_err(store)?
            {
                return Ok(record);
            }
        }
        Err(JobError::Conflict)
    }

    /// Cancel job `id`: a queued job at once; a running one asks the copy to
    /// stop (it moves to `cancelled` after its current chunks). A finished
    /// job is refused.
    pub async fn cancel(&self, id: u64) -> Result<JobRecord> {
        self.update(id, |r| match r.state {
            JobState::Queued => {
                r.state = JobState::Cancelled;
                Ok(())
            }
            JobState::Running | JobState::Copied => {
                r.cancel_requested = true;
                Ok(())
            }
            state => Err(JobError::State {
                id: r.id,
                state,
                what: "is finished",
            }),
        })
        .await
    }

    /// Remove the oldest finished jobs past [`FINISHED_KEPT`] (their request
    /// indexes too).
    async fn trim(&self) -> Result<()> {
        let mut finished = Vec::new();
        let mut after = None;
        loop {
            let page = self.list(after, 256).await?;
            let Some(last) = page.last() else { break };
            after = Some(last.id);
            finished.extend(page.into_iter().filter(|r| r.state.finished()));
        }
        let excess = finished.len().saturating_sub(FINISHED_KEPT);
        for r in finished.into_iter().take(excess) {
            self.backend
                .slot_delete(JOBS_NS, &self.req_key(&r.request_id))
                .await
                .map_err(store)?;
            self.backend
                .slot_delete(JOBS_NS, &self.job_key(r.id))
                .await
                .map_err(store)?;
        }
        Ok(())
    }
}

fn encode(r: &JobRecord) -> Result<Vec<u8>> {
    serde_json::to_vec(r).map_err(|e| JobError::Corrupt(e.to_string()))
}

fn decode(raw: &[u8]) -> Result<JobRecord> {
    let r: JobRecord = serde_json::from_slice(raw)
        .map_err(|e| JobError::Corrupt(e.to_string()))?;
    if r.format != JOB_FORMAT {
        return Err(JobError::Corrupt(format!(
            "job record of format {}, which this release does not know",
            r.format
        )));
    }
    Ok(r)
}

#[derive(Debug, Deserialize)]
struct SnapshotData {
    tables: Vec<String>,
    #[serde(default)]
    resync: Vec<String>,
}

#[derive(Debug, Deserialize)]
struct CancelData {
    request: String,
}

/// A signal (a signal table row, or a PostgreSQL logical message): `id` is
/// the request id (acted on once), `kind` `snapshot` (data `{"tables":
/// [...]}`) or `cancel_snapshot` (data `{"request": "<id>"}`).
pub(crate) async fn on_signal(
    jobs: &JobStore,
    source_id: &str,
    origin: JobOrigin,
    id: String,
    kind: &str,
    data: serde_json::Value,
) {
    match kind {
        "snapshot" => {
            let (tables, resync) = match serde_json::from_value::<SnapshotData>(
                data,
            ) {
                Ok(d) => (d.tables, d.resync),
                Err(e) => {
                    warn!(source_id = %source_id, id = %id, error = %e, "snapshot signal without a table list; ignored");
                    return;
                }
            };
            match jobs.create_with(&id, origin, tables, resync).await {
                Ok((job, true)) => {
                    info!(source_id = %source_id, id = %id, job = job.id, "snapshot signal queued a job");
                }
                Ok((_, false)) => {}
                Err(e) => {
                    warn!(source_id = %source_id, id = %id, error = %e, "snapshot signal not queued");
                }
            }
        }
        "cancel_snapshot" => {
            let request = match serde_json::from_value::<CancelData>(data) {
                Ok(d) => d.request,
                Err(e) => {
                    warn!(source_id = %source_id, id = %id, error = %e, "cancel signal without a request; ignored");
                    return;
                }
            };
            match jobs.by_request(&request).await {
                Ok(Some(job)) if !job.state.finished() => {
                    if let Err(e) = jobs.cancel(job.id).await {
                        warn!(source_id = %source_id, job = job.id, error = %e, "cancel signal not applied");
                    }
                }
                Ok(_) => {}
                Err(e) => {
                    warn!(source_id = %source_id, error = %e, "cancel signal not applied");
                }
            }
        }
        other => {
            warn!(source_id = %source_id, id = %id, kind = %other, "unknown signal kind; ignored");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn jobs() -> JobStore {
        JobStore::new(Arc::new(storage::MemoryStorageBackend::new()), "src")
    }

    fn t(names: &[&str]) -> Vec<String> {
        names.iter().map(|s| s.to_string()).collect()
    }

    #[tokio::test]
    async fn a_request_creates_one_job_and_jobs_run_in_number_order() {
        let s = jobs();
        let (a, created) = s
            .create("r1", JobOrigin::Rest, t(&["public.a"]))
            .await
            .unwrap();
        assert!(created);
        assert_eq!((a.id, a.state), (1, JobState::Queued));
        // The same request again (a signal delivered again): the same job.
        let (again, created) = s
            .create("r1", JobOrigin::SignalTable, t(&["public.b"]))
            .await
            .unwrap();
        assert!(!created);
        assert_eq!(again, a);
        let (b, _) = s
            .create("r2", JobOrigin::Rest, t(&["public.b"]))
            .await
            .unwrap();
        assert_eq!(b.id, 2);
        assert_eq!(s.next_unfinished().await.unwrap().unwrap().1.id, 1);
        s.update(1, |r| {
            r.state = JobState::Done;
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(s.next_unfinished().await.unwrap().unwrap().1.id, 2);
        let ids: Vec<u64> = s
            .list(None, 10)
            .await
            .unwrap()
            .iter()
            .map(|r| r.id)
            .collect();
        assert_eq!(ids, vec![1, 2]);
        assert_eq!(s.list(Some(1), 10).await.unwrap()[0].id, 2);
    }

    #[tokio::test]
    async fn cancel_stops_a_queued_job_and_asks_a_running_one() {
        let s = jobs();
        s.create("q", JobOrigin::Rest, t(&["public.a"]))
            .await
            .unwrap();
        s.create("r", JobOrigin::Rest, t(&["public.a"]))
            .await
            .unwrap();
        assert_eq!(s.cancel(1).await.unwrap().state, JobState::Cancelled);
        s.update(2, |r| {
            r.state = JobState::Running;
            Ok(())
        })
        .await
        .unwrap();
        let r = s.cancel(2).await.unwrap();
        assert_eq!((r.state, r.cancel_requested), (JobState::Running, true));
        assert!(matches!(s.cancel(1).await, Err(JobError::State { .. })));
        assert!(matches!(s.cancel(9).await, Err(JobError::NotFound(9))));
    }

    #[tokio::test]
    async fn invalid_requests_are_refused() {
        let s = jobs();
        assert!(s.create("", JobOrigin::Rest, t(&["a.b"])).await.is_err());
        assert!(s.create("x", JobOrigin::Rest, vec![]).await.is_err());
    }

    #[tokio::test]
    async fn finished_jobs_beyond_the_kept_number_are_removed() {
        let s = jobs();
        for i in 0..(FINISHED_KEPT + 3) {
            let (r, _) = s
                .create(&format!("r{i}"), JobOrigin::Rest, t(&["public.a"]))
                .await
                .unwrap();
            s.update(r.id, |r| {
                r.state = JobState::Done;
                Ok(())
            })
            .await
            .unwrap();
        }
        s.create("last", JobOrigin::Rest, t(&["public.a"]))
            .await
            .unwrap();
        let all = s.list(None, 1000).await.unwrap();
        assert_eq!(all.len(), FINISHED_KEPT + 1);
        assert!(s.by_request("r0").await.unwrap().is_none());
        assert_eq!(all.last().unwrap().state, JobState::Queued);
    }
}
