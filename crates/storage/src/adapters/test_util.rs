//! Shared fault-injecting storage backend for adapter unit tests.

use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::Result;

use crate::{
    ArcStorageBackend, LogAppendOutcome, LogEntryMeta, LogStreamMeta,
    LogTruncateOutcome, LogTruncateRequest, MemoryStorageBackend, SlotPage,
    StorageBackend,
};

/// Delegates to another backend (in-memory by default); each flag makes one
/// primitive fail.
#[derive(Debug)]
pub struct FaultBackend {
    inner: ArcStorageBackend,
    pub fail_log_list: AtomicBool,
    pub fail_log_latest: AtomicBool,
    pub fail_kv_get: AtomicBool,
    pub fail_kv_put: AtomicBool,
    pub fail_log_read_meta: AtomicBool,
    /// Writes still allowed before every further write fails (crash model).
    pub writes_left: std::sync::atomic::AtomicU64,
    /// When set, only the first write past the budget fails; later writes
    /// succeed again (a transient failure).
    one_shot: AtomicBool,
    /// Every `kv_list` call: (namespace, prefix).
    pub kv_list_calls: std::sync::Mutex<Vec<(String, Option<String>)>>,
    /// Every stream read: (namespace, key), one per `log_read_meta_since`
    /// call and one per stream of each `log_read_streams` call; and how
    /// many `log_read_streams` calls were made.
    pub stream_reads: std::sync::Mutex<Vec<(String, String)>>,
    pub batched_stream_reads: std::sync::atomic::AtomicU64,
    /// Every write to one of these namespaces fails while it is listed.
    pub fail_writes_to: std::sync::Mutex<Vec<String>>,
    /// `(namespace, n)`: allow `n` more writes to the namespace, fail the
    /// next one, then clear (a crash at that write).
    pub fail_after_writes_to: std::sync::Mutex<Option<(String, u64)>>,
    /// `(namespace, n)`: allow `n` more writes to the namespace, then fail
    /// every further one until cleared (a process that crashed there: no
    /// retry of it succeeds).
    pub crash_after_writes_to: std::sync::Mutex<Option<(String, u64)>>,
    /// Yield to the scheduler after every slot read, so concurrent
    /// read-modify-write cycles interleave as they can on a real store.
    pub yield_after_slot_reads: AtomicBool,
    /// One-shot: the next `slot_list` of a namespace signals `.0` with its
    /// result in hand and waits for `.1`, so a test can run other work
    /// between a task's listing and its next step.
    pub pause_after_slot_list: std::sync::Mutex<Option<SlotListPause>>,
    /// One-shot: when the next `apply_batch` fails, this `(ns, key, value)`
    /// is written to the inner store before the error is returned (another
    /// valid writer acting between an ambiguous commit and its resolution).
    pub write_after_batch_error:
        std::sync::Mutex<Option<(String, String, Vec<u8>)>>,
    /// Every `apply_batch` waits forever (a store that stopped answering).
    pub stall_batches: AtomicBool,
    /// One-shot: the next `apply_batch` writing to this namespace commits
    /// on the inner store, then fails (a lost acknowledgement: the outcome
    /// is ambiguous to the caller).
    pub lose_ack_for: std::sync::Mutex<Option<String>>,
    /// Every write call that reached the store (past the injected faults),
    /// one per call: its namespace,
    /// or `batch` for an `apply_batch` (one transaction on a SQL store).
    pub write_calls: std::sync::Mutex<Vec<String>>,
    /// One-shot: run before the next `apply_batch` reaches the store, with
    /// the inner store (another writer acting between a plan and its
    /// commit).
    pub before_next_batch: std::sync::Mutex<Option<BatchHook>>,
    /// One-shot: run before the next `read_batch` reaches the store, with
    /// the inner store (something happening while a plan is read).
    pub before_next_read_batch: std::sync::Mutex<Option<BatchHook>>,
}

/// What a [`BatchHook`] runs: given the inner store, a future to await.
pub type BatchHookFn = dyn FnOnce(
        ArcStorageBackend,
    )
        -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
    + Send;

/// See [`FaultBackend::before_next_batch`].
pub struct BatchHook(pub Box<BatchHookFn>);

impl std::fmt::Debug for BatchHook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("BatchHook")
    }
}

/// See [`FaultBackend::pause_after_slot_list`]: (namespace, reached,
/// release).
pub type SlotListPause = (
    String,
    std::sync::Arc<tokio::sync::Notify>,
    std::sync::Arc<tokio::sync::Notify>,
);

impl Default for FaultBackend {
    fn default() -> Self {
        Self::wrap(std::sync::Arc::new(MemoryStorageBackend::new()))
    }
}

impl FaultBackend {
    pub fn new() -> Self {
        Self::default()
    }

    /// Inject faults in front of `inner` (for example a SQLite store shared
    /// with another process).
    pub fn wrap(inner: ArcStorageBackend) -> Self {
        Self {
            inner,
            fail_log_list: AtomicBool::new(false),
            fail_log_latest: AtomicBool::new(false),
            fail_kv_get: AtomicBool::new(false),
            fail_kv_put: AtomicBool::new(false),
            fail_log_read_meta: AtomicBool::new(false),
            writes_left: std::sync::atomic::AtomicU64::new(u64::MAX),
            one_shot: AtomicBool::new(false),
            kv_list_calls: std::sync::Mutex::new(Vec::new()),
            stream_reads: std::sync::Mutex::new(Vec::new()),
            batched_stream_reads: std::sync::atomic::AtomicU64::new(0),
            fail_writes_to: std::sync::Mutex::new(Vec::new()),
            fail_after_writes_to: std::sync::Mutex::new(None),
            crash_after_writes_to: std::sync::Mutex::new(None),
            write_calls: std::sync::Mutex::new(Vec::new()),
            before_next_batch: std::sync::Mutex::new(None),
            before_next_read_batch: std::sync::Mutex::new(None),
            yield_after_slot_reads: AtomicBool::new(false),
            pause_after_slot_list: std::sync::Mutex::new(None),
            write_after_batch_error: std::sync::Mutex::new(None),
            stall_batches: AtomicBool::new(false),
            lose_ack_for: std::sync::Mutex::new(None),
        }
    }

    /// Allow exactly `n` more writes, fail the next one, then succeed again.
    pub fn fail_one_write_after(&self, n: u64) {
        self.one_shot.store(true, Ordering::SeqCst);
        self.writes_left.store(n, Ordering::SeqCst);
    }

    /// Allow exactly `n` more writes, then fail every write (a crash at that
    /// boundary). `u64::MAX` removes the limit.
    pub fn allow_writes(&self, n: u64) {
        self.one_shot.store(false, Ordering::SeqCst);
        self.writes_left.store(n, Ordering::SeqCst);
    }

    /// A write call to `ns`: checked against the faults, then counted.
    fn write(&self, ns: &str) -> Result<()> {
        self.check(ns)?;
        self.write_calls.lock().unwrap().push(ns.to_string());
        Ok(())
    }

    fn check(&self, ns: &str) -> Result<()> {
        anyhow::ensure!(
            !self.fail_writes_to.lock().unwrap().iter().any(|n| n == ns),
            "injected write failure in namespace {ns}"
        );
        {
            let mut after = self.fail_after_writes_to.lock().unwrap();
            if let Some((target, left)) = after.as_mut() {
                if target == ns {
                    if *left == 0 {
                        *after = None;
                        anyhow::bail!("injected crash at a write in {ns}");
                    }
                    *left -= 1;
                }
            }
        }
        if let Some((target, left)) =
            self.crash_after_writes_to.lock().unwrap().as_mut()
            && target == ns
        {
            anyhow::ensure!(*left > 0, "injected crash at a write in {ns}");
            *left -= 1;
        }
        let left = self.writes_left.load(Ordering::SeqCst);
        if left == 0 && self.one_shot.swap(false, Ordering::SeqCst) {
            self.writes_left.store(u64::MAX, Ordering::SeqCst);
            anyhow::bail!("injected transient write failure");
        }
        anyhow::ensure!(left > 0, "injected crash: write budget exhausted");
        if left != u64::MAX {
            self.writes_left.store(left - 1, Ordering::SeqCst);
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl StorageBackend for FaultBackend {
    fn gate_liveness(&self) -> crate::GateLiveness {
        self.inner.gate_liveness()
    }

    async fn enable_write_fence(&self, epoch: u64) -> Result<()> {
        self.inner.enable_write_fence(epoch).await
    }

    async fn read_batch(
        &self,
        reads: &[crate::BatchRead],
    ) -> Result<Vec<crate::BatchReadResult>> {
        let hook = self.before_next_read_batch.lock().unwrap().take();
        if let Some(hook) = hook {
            (hook.0)(self.inner.clone()).await;
        }
        self.inner.read_batch(reads).await
    }
    /// `fail_log_read_meta` fails the whole read: nothing partial is
    /// returned.
    async fn log_read_streams(
        &self,
        streams: &[(String, String)],
    ) -> Result<Vec<Vec<LogEntryMeta>>> {
        self.batched_stream_reads.fetch_add(1, Ordering::SeqCst);
        self.stream_reads
            .lock()
            .unwrap()
            .extend(streams.iter().cloned());
        anyhow::ensure!(
            !self.fail_log_read_meta.load(Ordering::SeqCst),
            "injected stream read failure"
        );
        self.inner.log_read_streams(streams).await
    }
    /// A write fault in any op's namespace fails the whole batch before it
    /// reaches the store: an atomic batch writes all or nothing.
    async fn apply_batch(
        &self,
        batch: &crate::AtomicBatch,
    ) -> Result<crate::BatchOutcome> {
        for op in &batch.ops {
            let ns = match op {
                crate::BatchOp::LogAppendIfAbsent { ns, .. }
                | crate::BatchOp::LogAppendIdempotent { ns, .. }
                | crate::BatchOp::KvPut { ns, .. }
                | crate::BatchOp::KvMaxSeq { ns, .. }
                | crate::BatchOp::KvMax { ns, .. } => ns,
                // The marker is the batch's own record, not a namespace
                // write.
                crate::BatchOp::CommitMarker { .. } => continue,
            };
            self.check(ns)?;
        }
        self.write_calls.lock().unwrap().push("batch".into());
        let hook = self.before_next_batch.lock().unwrap().take();
        if let Some(hook) = hook {
            (hook.0)(self.inner.clone()).await;
        }
        if self.stall_batches.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        let lose_ack = {
            let mut armed = self.lose_ack_for.lock().unwrap();
            let hit = armed.as_ref().is_some_and(|ns| {
                batch.ops.iter().any(|op| {
                    op.log_write().is_some_and(|w| w.0 == ns)
                        || matches!(op, crate::BatchOp::KvPut { ns: n, .. } if n == ns)
                })
            });
            hit && armed.take().is_some()
        };
        let out = self.inner.apply_batch(batch).await;
        if lose_ack && out.is_ok() {
            anyhow::bail!(
                "injected: the batch committed and its acknowledgement was lost"
            );
        }
        if out.is_err() {
            let later = self.write_after_batch_error.lock().unwrap().take();
            if let Some((ns, key, value)) = later {
                self.inner.kv_put(&ns, &key, &value).await?;
            }
        }
        out
    }
    async fn batch_commit_get(
        &self,
        batch_id: &str,
    ) -> Result<Option<crate::BatchCommitRecord>> {
        self.inner.batch_commit_get(batch_id).await
    }
    async fn batch_commit_sweep(
        &self,
        before_ms: i64,
        limit: usize,
    ) -> Result<usize> {
        self.inner.batch_commit_sweep(before_ms, limit).await
    }
    async fn log_find_capture(
        &self,
        ns: &str,
        key: &str,
        capture_id: &str,
    ) -> Result<Option<(u64, Vec<u8>)>> {
        self.inner.log_find_capture(ns, key, capture_id).await
    }
    async fn kv_get(&self, ns: &str, key: &str) -> Result<Option<Vec<u8>>> {
        anyhow::ensure!(
            !self.fail_kv_get.load(Ordering::SeqCst),
            "injected kv_get failure"
        );
        self.inner.kv_get(ns, key).await
    }
    async fn kv_put(&self, ns: &str, key: &str, value: &[u8]) -> Result<()> {
        self.write(ns)?;
        anyhow::ensure!(
            !self.fail_kv_put.load(Ordering::SeqCst),
            "injected kv_put failure"
        );
        self.inner.kv_put(ns, key, value).await
    }
    async fn kv_put_with_ttl(
        &self,
        ns: &str,
        key: &str,
        value: &[u8],
        ttl: u64,
    ) -> Result<()> {
        self.write(ns)?;
        self.inner.kv_put_with_ttl(ns, key, value, ttl).await
    }
    async fn kv_delete(&self, ns: &str, key: &str) -> Result<bool> {
        self.write(ns)?;
        self.inner.kv_delete(ns, key).await
    }
    async fn kv_list(
        &self,
        ns: &str,
        prefix: Option<&str>,
    ) -> Result<Vec<String>> {
        self.kv_list_calls
            .lock()
            .unwrap()
            .push((ns.to_string(), prefix.map(str::to_string)));
        self.inner.kv_list(ns, prefix).await
    }
    async fn log_append(
        &self,
        ns: &str,
        key: &str,
        value: &[u8],
    ) -> Result<u64> {
        self.write(ns)?;
        self.inner.log_append(ns, key, value).await
    }
    async fn log_list(
        &self,
        ns: &str,
        key: &str,
    ) -> Result<Vec<(u64, Vec<u8>)>> {
        anyhow::ensure!(
            !self.fail_log_list.load(Ordering::SeqCst),
            "log_list must not be used: full-history materialization"
        );
        self.inner.log_list(ns, key).await
    }
    async fn log_since(
        &self,
        ns: &str,
        key: &str,
        since: u64,
    ) -> Result<Vec<(u64, Vec<u8>)>> {
        self.inner.log_since(ns, key, since).await
    }
    async fn log_latest(
        &self,
        ns: &str,
        key: &str,
    ) -> Result<Option<(u64, Vec<u8>)>> {
        anyhow::ensure!(
            !self.fail_log_latest.load(Ordering::SeqCst),
            "injected log_latest failure"
        );
        self.inner.log_latest(ns, key).await
    }
    async fn log_ns_max_seq(&self, ns: &str) -> Result<u64> {
        self.inner.log_ns_max_seq(ns).await
    }
    async fn log_append_if_absent(
        &self,
        ns: &str,
        key: &str,
        capture_id: &str,
        value: &[u8],
    ) -> Result<LogAppendOutcome> {
        self.write(ns)?;
        self.inner
            .log_append_if_absent(ns, key, capture_id, value)
            .await
    }
    async fn log_truncate(
        &self,
        ns: &str,
        key: &str,
        req: LogTruncateRequest,
    ) -> Result<LogTruncateOutcome> {
        self.write(ns)?;
        self.inner.log_truncate(ns, key, req).await
    }
    async fn log_stream_meta(
        &self,
        ns: &str,
        key: &str,
    ) -> Result<LogStreamMeta> {
        self.inner.log_stream_meta(ns, key).await
    }
    async fn log_read_meta_since(
        &self,
        ns: &str,
        key: &str,
        since: u64,
        limit: usize,
    ) -> Result<Vec<LogEntryMeta>> {
        self.stream_reads
            .lock()
            .unwrap()
            .push((ns.to_string(), key.to_string()));
        anyhow::ensure!(
            !self.fail_log_read_meta.load(Ordering::SeqCst),
            "injected log_read_meta_since failure"
        );
        self.inner.log_read_meta_since(ns, key, since, limit).await
    }
    async fn slot_upsert(
        &self,
        ns: &str,
        key: &str,
        state: &[u8],
    ) -> Result<u64> {
        self.write(ns)?;
        self.inner.slot_upsert(ns, key, state).await
    }
    async fn slot_get(
        &self,
        ns: &str,
        key: &str,
    ) -> Result<Option<(u64, Vec<u8>)>> {
        let got = self.inner.slot_get(ns, key).await;
        if self.yield_after_slot_reads.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
        got
    }
    async fn slot_cas(
        &self,
        ns: &str,
        key: &str,
        expected: u64,
        state: &[u8],
    ) -> Result<bool> {
        self.write(ns)?;
        self.inner.slot_cas(ns, key, expected, state).await
    }
    async fn slot_create(
        &self,
        ns: &str,
        key: &str,
        state: &[u8],
    ) -> Result<Option<u64>> {
        self.write(ns)?;
        self.inner.slot_create(ns, key, state).await
    }
    async fn slot_delete(&self, ns: &str, key: &str) -> Result<bool> {
        self.write(ns)?;
        self.inner.slot_delete(ns, key).await
    }
    async fn slot_list(
        &self,
        ns: &str,
        prefix: Option<&str>,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<SlotPage> {
        let page = self.inner.slot_list(ns, prefix, cursor, limit).await;
        let pause = {
            let mut armed = self.pause_after_slot_list.lock().unwrap();
            match armed.as_ref() {
                Some((n, ..)) if n == ns => armed.take(),
                _ => None,
            }
        };
        if let Some((_, reached, release)) = pause {
            reached.notify_one();
            release.notified().await;
        }
        page
    }
    async fn queue_push(
        &self,
        ns: &str,
        key: &str,
        value: &[u8],
    ) -> Result<u64> {
        self.write(ns)?;
        self.inner.queue_push(ns, key, value).await
    }
    async fn queue_peek(
        &self,
        ns: &str,
        key: &str,
        limit: usize,
    ) -> Result<Vec<(u64, Vec<u8>)>> {
        self.inner.queue_peek(ns, key, limit).await
    }
    async fn queue_ack(
        &self,
        ns: &str,
        key: &str,
        up_to: u64,
    ) -> Result<usize> {
        self.write(ns)?;
        self.inner.queue_ack(ns, key, up_to).await
    }
    async fn queue_len(&self, ns: &str, key: &str) -> Result<u64> {
        self.inner.queue_len(ns, key).await
    }
    async fn queue_drop_oldest(
        &self,
        ns: &str,
        key: &str,
        count: usize,
    ) -> Result<usize> {
        self.write(ns)?;
        self.inner.queue_drop_oldest(ns, key, count).await
    }
}

/// Rewrite a source's stored lineage record (tests that must force a field,
/// e.g. a repeated `established_at_ms`).
pub async fn rewrite_lineage_record(
    backend: &ArcStorageBackend,
    tenant: &str,
    source_id: &str,
    edit: impl FnOnce(&mut super::source_lineage::SourceLineageRecord),
) -> Result<()> {
    let mut record = super::source_lineage::load(backend, tenant, source_id)
        .await?
        .ok_or_else(|| anyhow::anyhow!("no lineage record"))?;
    edit(&mut record);
    backend
        .kv_put(
            super::source_lineage::NS,
            &super::source_lineage::record_key(tenant, source_id),
            &serde_json::to_vec(&record)?,
        )
        .await
}
