//! Durable, mutually exclusive store gate shared by the DeltaForge server and
//! the schema migration command.
//!
//! Exactly one record (`store_gate/gate`) holds the gate state and it changes
//! only by create-only insert or version compare-and-swap, so a server start
//! and a migration apply can never both acquire it. The server acquires it
//! before any schema access and releases it only after a clean shutdown; the
//! migration command acquires it before planning and releases it when done.
//!
//! A server that dies while holding the gate is taken over by the next one
//! without an operator (`docs/specs/crash-recovery-design.md`):
//!
//! - **Lock** ([`GateLiveness::Lock`], a SQLite store on a local disk): the
//!   holder keeps an exclusive lock on a file next to the store for its
//!   lifetime. The kernel releases it when the holder dies, however it dies;
//!   a paused holder keeps it. Whoever gets the lock knows the recorded
//!   holder is gone and takes over at once.
//! - **Lease** (PostgreSQL, or SQLite on a network filesystem): the holder
//!   renews the record every `ttl / 5`. The next holder takes over once it
//!   has seen no renewal for `ttl` on its own monotonic clock. A holder that
//!   cannot confirm a renewal within `ttl - ttl / 5` of sending it stops
//!   ([`GateGuard::keep_alive`]), so it stops before anyone can take over,
//!   whatever the clock offsets between hosts. And every state write is
//!   fenced on the holder's epoch in the store ([`StorageBackend::enable_write_fence`]),
//!   so even a holder stalled between a check and a write cannot write
//!   after a takeover.
//!
//! Every acquisition raises the epoch. A migration's gate is never taken
//! over: the migration may have written part of its plan, so the only way
//! forward is [`resume_migration`], which hands the held gate to a new
//! process for the same proof without ever unlocking it. [`break_gate`]
//! stays as the manual override for a holder the product cannot judge (a
//! record from an older version, or a lock holder seen from a lease).

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::Context;
use chrono::Utc;
use serde::{Deserialize, Serialize};

use crate::{ArcStorageBackend, GateLiveness, StorageBackend};

const NS: &str = "store_gate";
const KEY: &str = "gate";
/// The store's current epoch, as decimal text. Only an acquisition writes
/// it; the write fence compares against it.
const EPOCH_KEY: &str = "epoch";
const FORMAT_VERSION: u32 = 2;
/// CAS retries when the record changes between read and write.
const ACQUIRE_ATTEMPTS: usize = 8;
/// Lease time of a lease holder.
pub const DEFAULT_TTL: Duration = Duration::from_secs(15);

/// Who holds the gate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GateRole {
    Server,
    Migration,
}

impl std::fmt::Display for GateRole {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            GateRole::Server => "server",
            GateRole::Migration => "migration",
        })
    }
}

/// How the holder proves it is alive.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Liveness {
    Lock,
    Lease,
}

/// The recorded holder, for diagnostics and for an explicit break.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GateHolder {
    pub role: GateRole,
    /// Unique per acquisition (UUIDv4).
    pub owner_id: String,
    pub hostname: String,
    pub pid: u32,
    pub acquired_at_ms: i64,
    /// For a migration: the proof digest being applied. A resume must apply
    /// the same proof.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub migration_proof: Option<String>,
    /// The epoch this acquisition issued (0 in a version 1 record).
    #[serde(default)]
    pub epoch: u64,
    /// `None` in a version 1 record: nothing proves that holder dead.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub liveness: Option<Liveness>,
    /// A lease holder's lease time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl_ms: Option<u64>,
    /// A lease holder's last renewal, by its own clock (diagnostic only:
    /// takeover never compares clocks).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub renewed_at_ms: Option<i64>,
}

impl std::fmt::Display for GateHolder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let at = |ms: i64| {
            chrono::DateTime::from_timestamp_millis(ms)
                .map(|t| t.to_rfc3339())
                .unwrap_or_else(|| ms.to_string())
        };
        write!(
            f,
            "{} (owner {}, host {}, pid {}, since {}",
            self.role,
            self.owner_id,
            self.hostname,
            self.pid,
            at(self.acquired_at_ms)
        )?;
        if self.epoch != 0 {
            write!(f, ", epoch {}", self.epoch)?;
        }
        match self.liveness {
            Some(Liveness::Lock) => f.write_str(", lock")?,
            Some(Liveness::Lease) => {
                f.write_str(", lease")?;
                if let Some(ms) = self.renewed_at_ms {
                    write!(f, " renewed {}", at(ms))?;
                }
            }
            None => {}
        }
        if let Some(proof) = &self.migration_proof {
            write!(f, ", proof {proof}")?;
        }
        f.write_str(")")
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct GateRecord {
    format_version: u32,
    /// The last epoch issued (kept when the gate is released).
    #[serde(default)]
    epoch: u64,
    holder: Option<GateHolder>,
}

/// Current gate state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GateState {
    Unlocked,
    Held(GateHolder),
}

/// What an operator can do about a gate held by `h` that the product cannot
/// judge.
fn remedy(h: &GateHolder) -> String {
    match h.role {
        GateRole::Server => format!(
            "Nothing proves whether that process is still running (a record \
             from an older version, or a lock holder seen from a store on a \
             network filesystem). If it is not, release the gate with \
             `deltaforge store-gate break --owner {}`",
            h.owner_id
        ),
        GateRole::Migration => format!(
            "A schema migration holds it and may have written part of its \
             plan, so the gate cannot be broken. If that process is no longer \
             running, verify it and finish the migration with `deltaforge \
             schema-migrate --mapping <same mapping> --apply --expect-proof {} \
             --resume-owner {}`",
            h.migration_proof.as_deref().unwrap_or("<proof>"),
            h.owner_id
        ),
    }
}

#[derive(Debug, thiserror::Error)]
pub enum GateError {
    #[error("the store is held by {0}. {}", remedy(.0))]
    Held(GateHolder),

    #[error(
        "the store is held by {0}, which is running: stop it first, or wait \
         for it to stop"
    )]
    Live(GateHolder),

    #[error(
        "the store is in use by another running DeltaForge process (it holds \
         the lock file {}){}", .path.display(),
        .holder.as_ref().map(|h| format!("; the gate records {h}")).unwrap_or_default()
    )]
    LockHeld {
        path: std::path::PathBuf,
        holder: Option<GateHolder>,
    },

    #[error(
        "the store gate is held by an unfinished schema migration: {0}. {}",
        remedy(.0)
    )]
    MigrationUnfinished(GateHolder),

    #[error("cannot resume: {reason}; current state: {current}")]
    NotResumable { reason: String, current: String },

    #[error(
        "store gate is not held by owner {owner}; current state: {current}"
    )]
    NotOwner { owner: String, current: String },

    #[error("store gate kept changing while acquiring it; retry")]
    Contended,

    #[error(
        "another holder took the store gate over during this acquisition \
         (the store is at epoch {current}, this acquisition issued {epoch})"
    )]
    Superseded { epoch: u64, current: u64 },

    #[error("store gate record is unreadable or unsupported: {0}")]
    Corrupt(String),

    #[error("store gate storage failure: {0:#}")]
    Storage(anyhow::Error),

    #[error("the wait for the store gate was stopped")]
    Stopped,
}

/// Timing of an acquisition.
#[derive(Debug, Clone)]
pub struct GateOptions {
    /// Lease time when this holder uses a lease.
    pub ttl: Duration,
    /// How long to wait for a running holder to stop or to be proven dead.
    pub wait: Duration,
    /// Wait at least twice the holder's lease time, when it is longer than
    /// `wait` allows: a holder that runs with a longer lease than this one
    /// is still taken over after a crash, instead of this start giving up
    /// before the lease can run out.
    pub wait_out_holder_lease: bool,
}

impl Default for GateOptions {
    fn default() -> Self {
        Self::with_ttl(DEFAULT_TTL)
    }
}

impl GateOptions {
    pub fn with_ttl(ttl: Duration) -> Self {
        Self {
            ttl,
            wait: ttl * 2,
            wait_out_holder_lease: true,
        }
    }
}

/// Proof of holding the gate. Release it explicitly with [`GateGuard::release`];
/// dropping it without releasing leaves the gate held, exactly like a crash
/// (and releases a lock, exactly like a crash).
#[derive(Debug)]
pub struct GateGuard {
    backend: ArcStorageBackend,
    holder: GateHolder,
    /// The lock file a lock holder keeps locked for its lifetime.
    lock: Option<std::fs::File>,
    /// Lease bookkeeping, shared with the renewal task.
    lease: Option<Arc<Lease>>,
    renewal: Option<tokio::task::JoinHandle<()>>,
}

#[derive(Debug)]
struct Lease {
    ttl: Duration,
    /// When the last confirmed write of the record was sent.
    confirmed_sent: Mutex<Instant>,
}

impl Lease {
    /// Past this instant the holder can no longer prove it still holds the
    /// gate: a waiter may take over `ttl` after the last write it saw.
    fn deadline(&self) -> Instant {
        *self.confirmed_sent.lock().expect("lease") + self.ttl - self.ttl / 5
    }
}

impl Drop for GateGuard {
    fn drop(&mut self) {
        if let Some(task) = self.renewal.take() {
            task.abort();
        }
    }
}

impl GateGuard {
    pub fn holder(&self) -> &GateHolder {
        &self.holder
    }

    /// Renew a lease until the guard is released or dropped. `on_lost` runs
    /// once, from the renewal task, when this process no longer holds the
    /// gate or cannot prove in time that it still does; the caller must stop
    /// using the store at once. A lock holder needs no renewal.
    pub fn keep_alive(
        &mut self,
        on_lost: impl FnOnce(String) + Send + 'static,
    ) {
        let Some(lease) = self.lease.clone() else {
            return;
        };
        if let Some(task) = self.renewal.take() {
            task.abort();
        }
        let backend = self.backend.clone();
        let holder = self.holder.clone();
        self.renewal = Some(tokio::spawn(async move {
            let reason = renew_until_lost(&backend, &holder, &lease).await;
            on_lost(reason);
        }));
    }

    /// Release the gate (only if this guard's owner still holds it).
    pub async fn release(mut self) -> Result<(), GateError> {
        if let Some(task) = self.renewal.take() {
            task.abort();
        }
        SERVER_HELD
            .lock()
            .expect("server-held gates")
            .retain(|(_, owner)| *owner != self.holder.owner_id);
        let released = release_owned(&self.backend, &self.holder.owner_id)
            .await
            .map(|_| ());
        // The lock goes last, after the record no longer names this holder.
        drop(self.lock.take());
        released
    }
}

/// Renew `holder`'s lease every `ttl / 5` until it is lost; returns why.
async fn renew_until_lost(
    backend: &ArcStorageBackend,
    holder: &GateHolder,
    lease: &Lease,
) -> String {
    let every = lease.ttl / 5;
    loop {
        let deadline = lease.deadline();
        tokio::time::sleep_until(tokio::time::Instant::from_std(
            (Instant::now() + every).min(deadline),
        ))
        .await;
        let sent = Instant::now();
        if sent >= lease.deadline() {
            return format!(
                "no renewal of the store gate was confirmed within {:?}",
                lease.ttl - lease.ttl / 5
            );
        }
        let attempt = tokio::time::timeout(
            lease.deadline().saturating_duration_since(sent),
            renew(backend, holder),
        )
        .await;
        match attempt {
            Ok(Ok(())) => *lease.confirmed_sent.lock().expect("lease") = sent,
            Ok(Err(Renewal::Lost(reason))) => return reason,
            Ok(Err(Renewal::Failed(e))) => {
                tracing::warn!(error = %e, "store gate renewal failed; retrying")
            }
            Err(_) => {}
        }
    }
}

enum Renewal {
    Lost(String),
    Failed(GateError),
}

/// Write `holder`'s record again with a fresh renewal time.
async fn renew(
    backend: &ArcStorageBackend,
    holder: &GateHolder,
) -> Result<(), Renewal> {
    for _ in 0..ACQUIRE_ATTEMPTS {
        let (version, record) = match read(backend).await {
            Ok(Some(found)) => found,
            Ok(None) => {
                return Err(Renewal::Lost("the gate record is gone".into()));
            }
            Err(e) => return Err(Renewal::Failed(e)),
        };
        match &record.holder {
            Some(h)
                if h.owner_id == holder.owner_id && h.epoch == holder.epoch => {
            }
            Some(h) => {
                return Err(Renewal::Lost(format!(
                    "the store gate is now held by {h}"
                )));
            }
            None => {
                return Err(Renewal::Lost(
                    "the store gate was released".into(),
                ));
            }
        }
        let renewed = GateHolder {
            renewed_at_ms: Some(Utc::now().timestamp_millis()),
            ..holder.clone()
        };
        match backend
            .slot_cas(NS, KEY, version, &encode(record.epoch, Some(&renewed)))
            .await
        {
            Ok(true) => return Ok(()),
            Ok(false) => continue,
            Err(e) => return Err(Renewal::Failed(GateError::Storage(e))),
        }
    }
    Err(Renewal::Failed(GateError::Contended))
}

fn hostname() -> String {
    std::fs::read_to_string("/proc/sys/kernel/hostname")
        .ok()
        .map(|h| h.trim().to_string())
        .filter(|h| !h.is_empty())
        .or_else(|| std::env::var("HOSTNAME").ok())
        .unwrap_or_else(|| "unknown".to_string())
}

async fn read(
    backend: &ArcStorageBackend,
) -> Result<Option<(u64, GateRecord)>, GateError> {
    let Some((version, bytes)) = backend
        .slot_get(NS, KEY)
        .await
        .context("read store gate")
        .map_err(GateError::Storage)?
    else {
        return Ok(None);
    };
    let record: GateRecord = serde_json::from_slice(&bytes)
        .map_err(|e| GateError::Corrupt(e.to_string()))?;
    if !(1..=FORMAT_VERSION).contains(&record.format_version) {
        return Err(GateError::Corrupt(format!(
            "format_version {} (this build reads 1 to {FORMAT_VERSION})",
            record.format_version
        )));
    }
    Ok(Some((version, record)))
}

fn encode(epoch: u64, holder: Option<&GateHolder>) -> Vec<u8> {
    serde_json::to_vec(&GateRecord {
        format_version: FORMAT_VERSION,
        epoch,
        holder: holder.cloned(),
    })
    .expect("gate record serializes")
}

/// Current state of the gate.
pub async fn status(
    backend: &ArcStorageBackend,
) -> Result<GateState, GateError> {
    Ok(match read(backend).await? {
        Some((
            _,
            GateRecord {
                holder: Some(h), ..
            },
        )) => GateState::Held(h),
        _ => GateState::Unlocked,
    })
}

fn new_holder(role: GateRole, migration_proof: Option<String>) -> GateHolder {
    GateHolder {
        role,
        owner_id: uuid::Uuid::new_v4().to_string(),
        hostname: hostname(),
        pid: std::process::id(),
        acquired_at_ms: Utc::now().timestamp_millis(),
        migration_proof,
        epoch: 0,
        liveness: None,
        ttl_ms: None,
        renewed_at_ms: None,
    }
}

/// Acquire the gate for `role`, taking over from a server proven dead.
pub async fn acquire(
    backend: &ArcStorageBackend,
    role: GateRole,
) -> Result<GateGuard, GateError> {
    acquire_with(backend, role, &GateOptions::default()).await
}

/// [`acquire`] with explicit timing.
pub async fn acquire_with(
    backend: &ArcStorageBackend,
    role: GateRole,
    options: &GateOptions,
) -> Result<GateGuard, GateError> {
    acquire_as(backend, new_holder(role, None), options, None).await
}

/// How a standby acquisition reports what it waits for, and how it stops.
pub struct StandbyWait<'a> {
    /// Called after each read of the gate with its holder (`None`: free).
    pub on_holder: &'a (dyn Fn(Option<&GateHolder>) + Send + Sync),
    /// Ends the wait when it completes; [`acquire_standby`] then returns
    /// `Ok(None)`. It is checked only between reads, never during a write,
    /// so a stop never leaves a half-made acquisition.
    pub stop: Pin<&'a mut (dyn Future<Output = ()> + Send)>,
}

/// Acquire the gate for `role` as a standby: wait with no time limit while
/// a live holder runs (also an unfinished schema migration, which an
/// ordinary start refuses), take the gate when the holder releases it or
/// stops renewing its lease, and return `Ok(None)` when `wait.stop` ends
/// the wait first.
pub async fn acquire_standby(
    backend: &ArcStorageBackend,
    role: GateRole,
    options: &GateOptions,
    wait: StandbyWait<'_>,
) -> Result<Option<GateGuard>, GateError> {
    match acquire_as(backend, new_holder(role, None), options, Some(wait)).await
    {
        Ok(guard) => Ok(Some(guard)),
        Err(GateError::Stopped) => Ok(None),
        Err(e) => Err(e),
    }
}

/// Acquire the gate for a migration applying `proof`.
pub async fn acquire_for_migration(
    backend: &ArcStorageBackend,
    proof: &str,
) -> Result<GateGuard, GateError> {
    acquire_as(
        backend,
        new_holder(GateRole::Migration, Some(proof.into())),
        &GateOptions::default(),
        None,
    )
    .await
}

/// Take the lock file at `path`: `None` if another process holds it.
fn take_lock(path: &std::path::Path) -> anyhow::Result<Option<std::fs::File>> {
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)
        .with_context(|| {
            format!("open the store lock file {}", path.display())
        })?;
    match file.try_lock() {
        Ok(()) => Ok(Some(file)),
        Err(std::fs::TryLockError::WouldBlock) => Ok(None),
        Err(std::fs::TryLockError::Error(e)) => Err(anyhow::Error::new(e)
            .context(format!("lock the store lock file {}", path.display()))),
    }
}

/// What the recorded holder `h` allows, seen by an acquirer using `mine`.
enum Verdict {
    /// Nothing can prove it dead.
    Unjudged,
    /// Dead: this acquirer holds the lock that holder held.
    Dead,
    /// Dead once no renewal is seen for this long.
    Lease(Duration),
}

fn judge(h: &GateHolder, mine: Liveness) -> Verdict {
    if h.role == GateRole::Migration {
        return Verdict::Unjudged;
    }
    match (h.liveness, mine) {
        (Some(Liveness::Lock), Liveness::Lock) => Verdict::Dead,
        (Some(Liveness::Lease), _) => Verdict::Lease(
            h.ttl_ms.map(Duration::from_millis).unwrap_or(DEFAULT_TTL),
        ),
        _ => Verdict::Unjudged,
    }
}

/// Take this store's lock file, if it uses one; a lock another process
/// holds is refused, naming the recorded holder.
async fn take_lock_of(
    backend: &ArcStorageBackend,
    liveness: &GateLiveness,
) -> Result<Option<std::fs::File>, GateError> {
    let GateLiveness::Lock(path) = liveness else {
        return Ok(None);
    };
    match take_lock(path).map_err(GateError::Storage)? {
        Some(file) => Ok(Some(file)),
        None => Err(GateError::LockHeld {
            path: path.clone(),
            holder: status(backend).await.ok().and_then(|s| match s {
                GateState::Held(h) => Some(h),
                GateState::Unlocked => None,
            }),
        }),
    }
}

async fn acquire_as(
    backend: &ArcStorageBackend,
    mut holder: GateHolder,
    options: &GateOptions,
    mut standby: Option<StandbyWait<'_>>,
) -> Result<GateGuard, GateError> {
    let liveness = backend.gate_liveness();
    let lock = take_lock_of(backend, &liveness).await?;
    let mine = if lock.is_some() {
        Liveness::Lock
    } else {
        Liveness::Lease
    };
    if let GateLiveness::Lease {
        reason: Some(reason),
    } = &liveness
    {
        tracing::warn!(
            reason,
            ttl = ?options.ttl,
            "the store gate uses a lease: after a crash, the next start \
             waits up to the lease time, and every state write checks the gate"
        );
    }
    holder.liveness = Some(mine);
    holder.ttl_ms =
        (mine == Liveness::Lease).then_some(options.ttl.as_millis() as u64);

    let started = Instant::now();
    let poll = (options.ttl / 10).max(Duration::from_millis(5));
    let mut wait = options.wait;
    // The record version last seen, and since when, while waiting out a lease.
    let mut seen: Option<(u64, Instant)> = None;
    let mut lost_races = 0;
    // A standby logs a holder it cannot judge once, then keeps waiting.
    let mut unjudged_logged = false;
    loop {
        let found = read(backend).await?;
        let current = found.as_ref().and_then(|(_, r)| r.holder.clone());
        if let Some(w) = &standby {
            (w.on_holder)(current.as_ref());
        }
        let take = match &current {
            None => true,
            Some(h) => match judge(h, mine) {
                Verdict::Unjudged if standby.is_some() => {
                    if !unjudged_logged {
                        tracing::warn!(holder = %h, "the store gate is held by a holder this server cannot prove gone; waiting until it releases the gate");
                        unjudged_logged = true;
                    }
                    seen = None;
                    false
                }
                Verdict::Unjudged => {
                    return Err(GateError::Held(h.clone()));
                }
                Verdict::Dead => {
                    tracing::warn!(previous = %h, "taking over the store gate from a holder that is gone");
                    true
                }
                Verdict::Lease(ttl) => {
                    if options.wait_out_holder_lease {
                        wait = wait.max(ttl * 2);
                    }
                    let version = found.as_ref().map(|(v, _)| *v);
                    match seen {
                        Some((v, since)) if Some(v) == version => {
                            if since.elapsed() >= ttl {
                                tracing::warn!(previous = %h, ?ttl, "taking over the store gate: its holder stopped renewing");
                                true
                            } else {
                                false
                            }
                        }
                        _ => {
                            if seen.is_none() {
                                tracing::info!(holder = %h, ?ttl, "the store gate is held; waiting for its holder to stop or for its lease to run out");
                            }
                            seen = version.map(|v| (v, Instant::now()));
                            false
                        }
                    }
                }
            },
        };
        if take {
            let epoch = found.as_ref().map_or(0, |(_, r)| r.epoch) + 1;
            holder.epoch = epoch;
            holder.renewed_at_ms = Some(Utc::now().timestamp_millis());
            let sent = Instant::now();
            let won = match &found {
                None => backend
                    .slot_create(NS, KEY, &encode(epoch, Some(&holder)))
                    .await
                    .context("create store gate")
                    .map_err(GateError::Storage)?
                    .is_some(),
                Some((version, _)) => backend
                    .slot_cas(NS, KEY, *version, &encode(epoch, Some(&holder)))
                    .await
                    .context("acquire store gate")
                    .map_err(GateError::Storage)?,
            };
            if won {
                return finish_acquire(
                    backend, holder, lock, mine, options, sent,
                )
                .await;
            }
            lost_races += 1;
            if lost_races >= ACQUIRE_ATTEMPTS {
                return Err(GateError::Contended);
            }
            seen = None;
            continue;
        }
        if let Some(w) = &mut standby {
            // Races lost to another standby count per takeover, not per life.
            lost_races = 0;
            tokio::select! {
                _ = tokio::time::sleep(poll) => {}
                _ = w.stop.as_mut() => return Err(GateError::Stopped),
            }
            continue;
        }
        let waited = started.elapsed();
        if waited >= wait {
            let h = current.expect("waiting only on a holder");
            return Err(GateError::Live(h));
        }
        tokio::time::sleep(poll.min(wait - waited)).await;
    }
}

/// After winning the record: publish the epoch, fence this handle's writes
/// on it, and hand out the guard.
async fn finish_acquire(
    backend: &ArcStorageBackend,
    holder: GateHolder,
    lock: Option<std::fs::File>,
    mine: Liveness,
    options: &GateOptions,
    sent: Instant,
) -> Result<GateGuard, GateError> {
    publish_epoch(backend, holder.epoch).await?;
    if mine == Liveness::Lease {
        backend
            .enable_write_fence(holder.epoch)
            .await
            .context("fence state writes on the store gate")
            .map_err(GateError::Storage)?;
    }
    if holder.role == GateRole::Server {
        SERVER_HELD
            .lock()
            .expect("server-held gates")
            .push((Arc::downgrade(backend), holder.owner_id.clone()));
    }
    Ok(GateGuard {
        backend: backend.clone(),
        lease: (mine == Liveness::Lease).then(|| {
            Arc::new(Lease {
                ttl: options.ttl,
                confirmed_sent: Mutex::new(sent),
            })
        }),
        holder,
        lock,
        renewal: None,
    })
}

/// Raise the store's epoch to `epoch`. A higher epoch already there means
/// another holder took over meanwhile.
async fn publish_epoch(
    backend: &ArcStorageBackend,
    epoch: u64,
) -> Result<(), GateError> {
    let text = epoch.to_string();
    for _ in 0..ACQUIRE_ATTEMPTS {
        let found = backend
            .slot_get(NS, EPOCH_KEY)
            .await
            .context("read the store epoch")
            .map_err(GateError::Storage)?;
        let written = match found {
            None => backend
                .slot_create(NS, EPOCH_KEY, text.as_bytes())
                .await
                .map(|v| v.is_some()),
            Some((version, bytes)) => {
                let current = std::str::from_utf8(&bytes)
                    .ok()
                    .and_then(|t| t.parse::<u64>().ok())
                    .ok_or_else(|| {
                        GateError::Corrupt(
                            "the store epoch is not a number".into(),
                        )
                    })?;
                if current >= epoch {
                    return if current == epoch {
                        Ok(())
                    } else {
                        Err(GateError::Superseded { epoch, current })
                    };
                }
                backend
                    .slot_cas(NS, EPOCH_KEY, version, text.as_bytes())
                    .await
            }
        };
        if written
            .context("write the store epoch")
            .map_err(GateError::Storage)?
        {
            return Ok(());
        }
    }
    Err(GateError::Contended)
}

/// The stores whose gate this process acquired as `server` and has not
/// released, by the backend it acquired them through.
static SERVER_HELD: std::sync::Mutex<
    Vec<(std::sync::Weak<dyn StorageBackend>, String)>,
> = std::sync::Mutex::new(Vec::new());

/// Whether this process holds the store gate of `backend` as `server`,
/// acquired through this exact backend: then no other server or migration
/// writes to the store while it runs (`docs/design/mysql-ddl-proof-transactions.md`,
/// C3 writer ownership). A backend that only wraps or shares the store is
/// not that witness. A server that loses the gate stops
/// ([`GateGuard::keep_alive`]), so the witness never outlives ownership.
pub fn server_holds(backend: &ArcStorageBackend) -> bool {
    let addr = |b: &ArcStorageBackend| Arc::as_ptr(b) as *const ();
    SERVER_HELD
        .lock()
        .expect("server-held gates")
        .iter()
        .any(|(held, _)| {
            held.upgrade().is_some_and(|h| addr(&h) == addr(backend))
        })
}

/// Take over a gate held by the unfinished migration `owner_id` for the same
/// `proof`, in one CAS: the gate passes from the old owner to a new one
/// without ever being unlocked. The operator must have verified that the old
/// owner is no longer running. Exactly one concurrent resume can win.
pub async fn resume_migration(
    backend: &ArcStorageBackend,
    owner_id: &str,
    proof: &str,
) -> Result<GateGuard, GateError> {
    let liveness = backend.gate_liveness();
    let lock = take_lock_of(backend, &liveness).await?;
    let mine = if lock.is_some() {
        Liveness::Lock
    } else {
        Liveness::Lease
    };
    let options = GateOptions::default();
    let mut holder = new_holder(GateRole::Migration, Some(proof.into()));
    holder.liveness = Some(mine);
    holder.ttl_ms =
        (mine == Liveness::Lease).then_some(options.ttl.as_millis() as u64);
    for _ in 0..ACQUIRE_ATTEMPTS {
        let (version, epoch, current) = match read(backend).await? {
            Some((
                version,
                GateRecord {
                    epoch,
                    holder: Some(h),
                    ..
                },
            )) => (version, epoch, h),
            _ => {
                return Err(GateError::NotResumable {
                    reason: "no migration holds the store gate".into(),
                    current: "unlocked".into(),
                });
            }
        };
        let reason = if current.role != GateRole::Migration {
            Some("the gate is not held by a migration".to_string())
        } else if current.owner_id != owner_id {
            Some(format!("the gate is not held by owner {owner_id}"))
        } else if current.migration_proof.as_deref() != Some(proof) {
            Some(format!(
                "the unfinished migration applies proof {}, not {proof}",
                current.migration_proof.as_deref().unwrap_or("(none)")
            ))
        } else {
            None
        };
        if let Some(reason) = reason {
            return Err(GateError::NotResumable {
                reason,
                current: format!("held by {current}"),
            });
        }
        holder.epoch = epoch + 1;
        holder.renewed_at_ms = Some(Utc::now().timestamp_millis());
        let sent = Instant::now();
        if backend
            .slot_cas(NS, KEY, version, &encode(holder.epoch, Some(&holder)))
            .await
            .context("take over store gate")
            .map_err(GateError::Storage)?
        {
            return finish_acquire(backend, holder, lock, mine, &options, sent)
                .await;
        }
    }
    Err(GateError::Contended)
}

/// Operator break: release a SERVER's gate if, and only if, `owner_id`
/// still holds it. A migration's gate is refused
/// ([`GateError::MigrationUnfinished`]); finish it with [`resume_migration`].
/// Returns the holder that was released.
pub async fn break_gate(
    backend: &ArcStorageBackend,
    owner_id: &str,
) -> Result<GateHolder, GateError> {
    if let Some((
        _,
        GateRecord {
            holder: Some(h), ..
        },
    )) = read(backend).await?
        && h.role == GateRole::Migration
    {
        return Err(GateError::MigrationUnfinished(h));
    }
    release_owned(backend, owner_id).await
}

/// Release the gate if, and only if, `owner_id` still holds it. The epoch is
/// kept, so the next holder's is higher.
async fn release_owned(
    backend: &ArcStorageBackend,
    owner_id: &str,
) -> Result<GateHolder, GateError> {
    for _ in 0..ACQUIRE_ATTEMPTS {
        let (version, epoch, holder) = match read(backend).await? {
            Some((
                version,
                GateRecord {
                    epoch,
                    holder: Some(h),
                    ..
                },
            )) if h.owner_id == owner_id => (version, epoch, h),
            other => {
                return Err(GateError::NotOwner {
                    owner: owner_id.to_string(),
                    current: match other {
                        Some((
                            _,
                            GateRecord {
                                holder: Some(h), ..
                            },
                        )) => {
                            format!("held by {h}")
                        }
                        _ => "unlocked".to_string(),
                    },
                });
            }
        };
        if backend
            .slot_cas(NS, KEY, version, &encode(epoch, None))
            .await
            .context("release store gate")
            .map_err(GateError::Storage)?
        {
            return Ok(holder);
        }
    }
    Err(GateError::Contended)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MemoryStorageBackend;
    use std::sync::Arc;

    fn backend() -> ArcStorageBackend {
        Arc::new(MemoryStorageBackend::new())
    }

    const TTL: Duration = Duration::from_millis(300);

    /// Short leases; `wait` short enough that a waiter never outlasts a lease.
    fn impatient() -> GateOptions {
        GateOptions {
            ttl: Duration::from_secs(30),
            wait: Duration::from_millis(50),
            wait_out_holder_lease: false,
        }
    }

    fn temp_dir(tag: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir()
            .join(format!("gate_{tag}_{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[tokio::test]
    async fn acquire_release_cycle_for_both_roles() {
        let b = backend();
        assert_eq!(status(&b).await.unwrap(), GateState::Unlocked);
        let server = acquire(&b, GateRole::Server).await.unwrap();
        assert!(
            matches!(status(&b).await.unwrap(), GateState::Held(h) if h.role == GateRole::Server)
        );
        server.release().await.unwrap();
        assert_eq!(status(&b).await.unwrap(), GateState::Unlocked);
        let migration = acquire(&b, GateRole::Migration).await.unwrap();
        migration.release().await.unwrap();
        assert_eq!(status(&b).await.unwrap(), GateState::Unlocked);
    }

    /// Every acquisition issues a higher epoch, published for the fence;
    /// a release keeps it.
    #[tokio::test]
    async fn each_acquisition_raises_the_epoch() {
        let b = backend();
        let mut last = 0;
        for _ in 0..3 {
            let g = acquire(&b, GateRole::Server).await.unwrap();
            assert_eq!(g.holder().epoch, last + 1);
            last = g.holder().epoch;
            let (_, stored) = b.slot_get(NS, EPOCH_KEY).await.unwrap().unwrap();
            assert_eq!(stored, last.to_string().into_bytes());
            g.release().await.unwrap();
        }
    }

    /// The witness names only the exact backend a server acquired the gate
    /// through, only while it holds it; a migration's gate, another backend
    /// over its own store, and a released gate are not the witness.
    #[tokio::test]
    async fn only_a_held_server_gate_is_the_witness() {
        let (a, other) = (backend(), backend());
        assert!(!server_holds(&a));
        let server = acquire(&a, GateRole::Server).await.unwrap();
        assert!(server_holds(&a));
        assert!(!server_holds(&other));
        server.release().await.unwrap();
        assert!(!server_holds(&a));
        let migration = acquire(&a, GateRole::Migration).await.unwrap();
        assert!(!server_holds(&a));
        migration.release().await.unwrap();
    }

    #[tokio::test]
    async fn roles_exclude_each_other() {
        let b = backend();
        let server = acquire_with(&b, GateRole::Server, &impatient())
            .await
            .unwrap();
        let err = acquire_with(&b, GateRole::Migration, &impatient())
            .await
            .unwrap_err();
        assert!(
            matches!(err, GateError::Live(ref h) if h.owner_id == server.holder().owner_id),
            "{err}"
        );
        assert!(err.to_string().contains("stop it first"), "{err}");
        assert!(matches!(
            acquire_with(&b, GateRole::Server, &impatient())
                .await
                .unwrap_err(),
            GateError::Live(_)
        ));
    }

    #[tokio::test]
    async fn concurrent_acquires_have_exactly_one_winner() {
        for _ in 0..25 {
            let b = backend();
            let opts = impatient();
            let (a, m) = tokio::join!(
                acquire_with(&b, GateRole::Server, &opts),
                acquire_with(&b, GateRole::Migration, &opts)
            );
            assert_eq!(
                [a.is_ok(), m.is_ok()].iter().filter(|w| **w).count(),
                1,
                "exactly one role may hold the store"
            );
        }
    }

    /// A lease holder that keeps renewing is never taken over, however long
    /// the next one waits.
    #[tokio::test]
    async fn a_renewing_holder_is_never_taken_over() {
        let b = backend();
        let opts = GateOptions::with_ttl(TTL);
        let mut held = acquire_with(&b, GateRole::Server, &opts).await.unwrap();
        let lost = Arc::new(Mutex::new(None));
        let sink = Arc::clone(&lost);
        held.keep_alive(move |r| *sink.lock().unwrap() = Some(r));
        let waiter = GateOptions {
            ttl: TTL,
            wait: TTL * 5,
            wait_out_holder_lease: true,
        };
        let err = acquire_with(&b, GateRole::Server, &waiter)
            .await
            .unwrap_err();
        assert!(matches!(err, GateError::Live(_)), "{err}");
        assert!(lost.lock().unwrap().is_none());
        held.release().await.unwrap();
    }

    /// A lease holder that died (dropped without release: no more renewals)
    /// is taken over once no renewal was seen for its lease time, under a
    /// higher epoch.
    #[tokio::test]
    async fn a_dead_lease_holder_is_taken_over_after_its_lease() {
        let b = backend();
        let opts = GateOptions::with_ttl(TTL);
        let dead = {
            let g = acquire_with(&b, GateRole::Server, &opts).await.unwrap();
            g.holder().clone()
        };
        let started = Instant::now();
        let next = acquire_with(&b, GateRole::Server, &opts).await.unwrap();
        assert!(started.elapsed() >= TTL, "{:?}", started.elapsed());
        assert!(started.elapsed() < TTL * 3, "{:?}", started.elapsed());
        assert_eq!(next.holder().epoch, dead.epoch + 1);
        assert!(server_holds(&b));
        // The dead holder's id no longer releases anything.
        assert!(release_owned(&b, &dead.owner_id).await.is_err());
        next.release().await.unwrap();
    }

    /// A start with a shorter lease than the dead holder's still waits the
    /// holder's lease out and takes over, instead of giving up after twice
    /// its own lease time.
    #[tokio::test]
    async fn a_shorter_lease_start_waits_out_a_longer_lease() {
        let b = backend();
        let long = TTL * 4;
        let dead = {
            let opts = GateOptions::with_ttl(long);
            let g = acquire_with(&b, GateRole::Server, &opts).await.unwrap();
            g.holder().clone()
        };
        let started = Instant::now();
        let next =
            acquire_with(&b, GateRole::Server, &GateOptions::with_ttl(TTL))
                .await
                .unwrap();
        assert!(started.elapsed() >= long, "{:?}", started.elapsed());
        assert_eq!(next.holder().epoch, dead.epoch + 1);
        assert_eq!(next.holder().ttl_ms, Some(TTL.as_millis() as u64));
        next.release().await.unwrap();
    }

    /// Holders a standby wait saw, and a stop it can be given.
    struct Watched {
        seen: Arc<Mutex<Vec<Option<u64>>>>,
        stop: Arc<tokio::sync::Notify>,
    }

    impl Watched {
        fn new() -> Self {
            Self {
                seen: Arc::default(),
                stop: Arc::default(),
            }
        }

        /// A standby acquisition on `b` in a task.
        fn spawn(
            &self,
            b: &ArcStorageBackend,
        ) -> tokio::task::JoinHandle<Result<Option<GateGuard>, GateError>>
        {
            let (b, seen, stop) =
                (b.clone(), self.seen.clone(), self.stop.clone());
            tokio::spawn(async move {
                let on_holder = move |h: Option<&GateHolder>| {
                    seen.lock().unwrap().push(h.map(|h| h.epoch));
                };
                let stopped = stop.notified();
                let opts = GateOptions::with_ttl(TTL);
                acquire_standby(
                    &b,
                    GateRole::Server,
                    &opts,
                    StandbyWait {
                        on_holder: &on_holder,
                        stop: std::pin::pin!(stopped),
                    },
                )
                .await
            })
        }
    }

    /// A standby waits for a live holder with no time limit, reports it,
    /// and takes the gate when the holder releases it.
    #[tokio::test]
    async fn a_standby_waits_without_limit_and_takes_a_released_gate() {
        let b = backend();
        let mut held =
            acquire_with(&b, GateRole::Server, &GateOptions::with_ttl(TTL))
                .await
                .unwrap();
        held.keep_alive(|_| {});
        let epoch = held.holder().epoch;
        let w = Watched::new();
        let standby = w.spawn(&b);
        tokio::time::sleep(TTL * 5).await;
        assert!(!standby.is_finished(), "the standby gave up or took over");
        assert!(w.seen.lock().unwrap().contains(&Some(epoch)));
        held.release().await.unwrap();
        let next = tokio::time::timeout(TTL * 2, standby)
            .await
            .expect("the standby takes a released gate at once")
            .unwrap()
            .unwrap()
            .expect("acquired");
        assert_eq!(next.holder().epoch, epoch + 1);
        next.release().await.unwrap();
    }

    /// A standby takes over from a holder that stopped renewing.
    #[tokio::test]
    async fn a_standby_takes_over_a_holder_that_stopped_renewing() {
        let b = backend();
        let dead =
            acquire_with(&b, GateRole::Server, &GateOptions::with_ttl(TTL))
                .await
                .unwrap()
                .holder()
                .clone();
        let started = Instant::now();
        let next = Watched::new().spawn(&b).await.unwrap().unwrap().unwrap();
        assert!(started.elapsed() >= TTL, "{:?}", started.elapsed());
        assert_eq!(next.holder().epoch, dead.epoch + 1);
        next.release().await.unwrap();
    }

    /// A stop ends a standby wait without touching the holder's gate.
    #[tokio::test]
    async fn a_stopped_standby_leaves_the_gate_alone() {
        let b = backend();
        let mut held =
            acquire_with(&b, GateRole::Server, &GateOptions::with_ttl(TTL))
                .await
                .unwrap();
        held.keep_alive(|_| {});
        let w = Watched::new();
        let standby = w.spawn(&b);
        tokio::time::sleep(TTL).await;
        w.stop.notify_one();
        let out = tokio::time::timeout(TTL * 2, standby)
            .await
            .expect("the stop ends the wait")
            .unwrap()
            .unwrap();
        assert!(out.is_none());
        assert!(matches!(
            status(&b).await.unwrap(),
            GateState::Held(h) if h.owner_id == held.holder().owner_id
        ));
        held.release().await.unwrap();
    }

    /// A standby waits for an unfinished schema migration instead of
    /// exiting, and takes the gate when the migration releases it.
    #[tokio::test]
    async fn a_standby_waits_for_a_migration() {
        let b = backend();
        let migration = acquire_for_migration(&b, "proof").await.unwrap();
        let standby = Watched::new().spawn(&b);
        tokio::time::sleep(TTL * 3).await;
        assert!(!standby.is_finished(), "the standby left the wait");
        migration.release().await.unwrap();
        let next = tokio::time::timeout(TTL * 2, standby)
            .await
            .expect("the standby takes the released gate")
            .unwrap()
            .unwrap()
            .expect("acquired");
        assert_eq!(next.holder().role, GateRole::Server);
        next.release().await.unwrap();
    }

    /// A released gate is taken at once, without waiting out any lease.
    #[tokio::test]
    async fn a_released_gate_is_taken_at_once() {
        let b = backend();
        let opts = GateOptions::with_ttl(Duration::from_secs(30));
        acquire_with(&b, GateRole::Server, &opts)
            .await
            .unwrap()
            .release()
            .await
            .unwrap();
        let started = Instant::now();
        acquire_with(&b, GateRole::Server, &opts).await.unwrap();
        assert!(started.elapsed() < Duration::from_secs(1));
    }

    /// A holder that another one replaced learns it at its next renewal and
    /// is told to stop.
    #[tokio::test]
    async fn a_holder_taken_over_is_told_to_stop() {
        let b = backend();
        let opts = GateOptions::with_ttl(Duration::from_secs(10));
        let mut stalled =
            acquire_with(&b, GateRole::Server, &opts).await.unwrap();
        break_gate(&b, &stalled.holder().owner_id).await.unwrap();
        let next = acquire_with(&b, GateRole::Server, &opts).await.unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel();
        stalled.keep_alive(move |r| {
            let _ = tx.send(r);
        });
        let reason = tokio::time::timeout(Duration::from_secs(5), rx)
            .await
            .unwrap()
            .unwrap();
        assert!(reason.contains(&next.holder().owner_id), "{reason}");
    }

    /// A holder whose renewals fail stops before anyone may take over: its
    /// deadline is `ttl - ttl / 5` after its last confirmed write was sent.
    #[tokio::test]
    async fn a_holder_that_cannot_renew_stops_before_its_lease_ends() {
        let fault = Arc::new(crate::adapters::test_util::FaultBackend::new());
        let b: ArcStorageBackend = fault.clone();
        let opts = GateOptions::with_ttl(TTL);
        let mut held = acquire_with(&b, GateRole::Server, &opts).await.unwrap();
        let acquired = Instant::now();
        fault.fail_writes_to.lock().unwrap().push(NS.to_string());
        let (tx, rx) = tokio::sync::oneshot::channel();
        held.keep_alive(move |r| {
            let _ = tx.send(r);
        });
        let reason = tokio::time::timeout(TTL * 3, rx).await.unwrap().unwrap();
        let stopped = acquired.elapsed();
        assert!(reason.contains("no renewal"), "{reason}");
        assert!(stopped < TTL, "stopped after {stopped:?}");
        assert!(
            stopped >= TTL - TTL / 5 - TTL / 10,
            "stopped after {stopped:?}"
        );
    }

    /// A record from before liveness (format 1) proves nothing about its
    /// holder: it is never taken over, only broken by an operator.
    #[tokio::test]
    async fn a_version_1_holder_needs_an_explicit_break() {
        let b = backend();
        let v1 = serde_json::json!({
            "format_version": 1,
            "holder": {"role": "server", "owner_id": "old", "hostname": "h",
                       "pid": 1, "acquired_at_ms": 0}
        });
        b.slot_create(NS, KEY, &serde_json::to_vec(&v1).unwrap())
            .await
            .unwrap();
        let err =
            acquire_with(&b, GateRole::Server, &GateOptions::with_ttl(TTL))
                .await
                .unwrap_err();
        assert!(matches!(err, GateError::Held(ref h) if h.owner_id == "old"));
        assert!(
            err.to_string().contains("store-gate break --owner old"),
            "{err}"
        );
        break_gate(&b, "old").await.unwrap();
        let g = acquire(&b, GateRole::Server).await.unwrap();
        assert_eq!(g.holder().epoch, 1);
    }

    #[tokio::test]
    async fn a_stale_guard_cannot_release_a_newer_holder() {
        let b = backend();
        let first = acquire(&b, GateRole::Server).await.unwrap();
        let first_owner = first.holder().owner_id.clone();
        break_gate(&b, &first_owner).await.unwrap(); // operator break
        let second = acquire(&b, GateRole::Migration).await.unwrap();
        // The original guard is released late: it must not free the new holder.
        assert!(first.release().await.is_err());
        assert!(
            matches!(status(&b).await.unwrap(), GateState::Held(h) if h.owner_id == second.holder().owner_id)
        );
    }

    #[tokio::test]
    async fn an_unfinished_migration_cannot_be_broken_only_resumed() {
        let b = backend();
        let owner = {
            let g = acquire_for_migration(&b, "proof-a").await.unwrap();
            g.holder().owner_id.clone()
            // dropped: the migration died mid-apply
        };

        // Nobody else gets in, even after its lease, and the break is refused.
        let held =
            acquire_with(&b, GateRole::Server, &GateOptions::with_ttl(TTL))
                .await
                .unwrap_err();
        assert!(held.to_string().contains("--resume-owner"), "{held}");
        assert!(held.to_string().contains("proof-a"), "{held}");
        assert!(matches!(
            break_gate(&b, &owner).await.unwrap_err(),
            GateError::MigrationUnfinished(h) if h.owner_id == owner
        ));

        // A resume must name the recorded owner and the same proof.
        for (who, proof) in [("someone-else", "proof-a"), (&*owner, "proof-b")]
        {
            assert!(matches!(
                resume_migration(&b, who, proof).await.unwrap_err(),
                GateError::NotResumable { .. }
            ));
        }

        // The handover never unlocks: the new owner holds it immediately,
        // under a higher epoch, and the old owner id is no longer valid.
        let resumed = resume_migration(&b, &owner, "proof-a").await.unwrap();
        assert_ne!(resumed.holder().owner_id, owner);
        assert_eq!(resumed.holder().epoch, 2);
        assert!(matches!(
            status(&b).await.unwrap(),
            GateState::Held(h) if h.owner_id == resumed.holder().owner_id
                && h.role == GateRole::Migration
                && h.migration_proof.as_deref() == Some("proof-a")
        ));
        assert!(resume_migration(&b, &owner, "proof-a").await.is_err());
        assert!(release_owned(&b, &owner).await.is_err());

        resumed.release().await.unwrap();
        assert_eq!(status(&b).await.unwrap(), GateState::Unlocked);
    }

    #[tokio::test]
    async fn concurrent_resumes_have_exactly_one_winner() {
        for _ in 0..25 {
            let b = backend();
            let owner = acquire_for_migration(&b, "p")
                .await
                .unwrap()
                .holder()
                .owner_id
                .clone();
            let (x, y) = tokio::join!(
                resume_migration(&b, &owner, "p"),
                resume_migration(&b, &owner, "p")
            );
            assert_eq!(
                [x.is_ok(), y.is_ok()].iter().filter(|w| **w).count(),
                1
            );
        }
    }

    #[tokio::test]
    async fn a_server_gate_cannot_be_resumed_as_a_migration() {
        let b = backend();
        let owner = acquire(&b, GateRole::Server)
            .await
            .unwrap()
            .holder()
            .owner_id
            .clone();
        assert!(matches!(
            resume_migration(&b, &owner, "p").await.unwrap_err(),
            GateError::NotResumable { .. }
        ));
        break_gate(&b, &owner).await.unwrap();
    }

    /// On SQLite on a local disk, two handles to one file (as a server and a
    /// migration process would open it) exclude each other through the lock
    /// file, and a holder that is gone (its lock released, as by any crash)
    /// is taken over at once.
    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn sqlite_gate_lock_excludes_and_recovers_at_once() {
        let dir = temp_dir("lock");
        let path = dir.join("store.db");
        let a: ArcStorageBackend =
            crate::SqliteStorageBackend::open(&path).unwrap();
        let m: ArcStorageBackend =
            crate::SqliteStorageBackend::open(&path).unwrap();
        assert!(matches!(a.gate_liveness(), GateLiveness::Lock(_)));

        for _ in 0..25 {
            let (x, y) = tokio::join!(
                acquire(&a, GateRole::Server),
                acquire(&m, GateRole::Migration)
            );
            let winners: Vec<_> = [x, y].into_iter().flatten().collect();
            assert_eq!(winners.len(), 1, "exactly one role may hold the store");
            winners.into_iter().next().unwrap().release().await.unwrap();
            assert_eq!(status(&m).await.unwrap(), GateState::Unlocked);
        }

        let held = acquire(&a, GateRole::Server).await.unwrap();
        assert!(matches!(
            acquire(&m, GateRole::Migration).await.unwrap_err(),
            GateError::LockHeld {
                holder: Some(_),
                ..
            }
        ));
        let gone = held.holder().clone();
        drop(held); // the process died: its lock is released

        let started = Instant::now();
        let next = acquire(&m, GateRole::Server).await.unwrap();
        assert!(started.elapsed() < Duration::from_secs(1));
        assert_eq!(next.holder().epoch, gone.epoch + 1);
        assert_eq!(next.holder().liveness, Some(Liveness::Lock));
        next.release().await.unwrap();
        drop((a, m));
        let _ = std::fs::remove_dir_all(dir);
    }

    /// On SQLite on a network filesystem the gate uses a lease, and once a
    /// holder is taken over every state write it makes fails in the store.
    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn sqlite_lease_takeover_fences_the_old_holder() {
        let dir = temp_dir("lease");
        let path = dir.join("store.db");
        let old: ArcStorageBackend =
            crate::SqliteStorageBackend::open_as_network_fs(&path).unwrap();
        let new: ArcStorageBackend =
            crate::SqliteStorageBackend::open_as_network_fs(&path).unwrap();
        let opts = GateOptions::with_ttl(TTL);

        let stalled =
            acquire_with(&old, GateRole::Server, &opts).await.unwrap();
        assert_eq!(stalled.holder().liveness, Some(Liveness::Lease));
        old.kv_put("ns", "k", b"before").await.unwrap();

        let next = acquire_with(&new, GateRole::Server, &opts).await.unwrap();
        assert_eq!(next.holder().epoch, stalled.holder().epoch + 1);
        let fenced = old.kv_put("ns", "k", b"after").await.unwrap_err();
        assert!(
            format!("{fenced:#}").contains("store gate fenced"),
            "{fenced:#}"
        );
        assert!(old.slot_upsert("ns", "s", b"x").await.is_err());
        assert!(old.log_append("ns", "l", b"x").await.is_err());
        assert!(old.queue_push("ns", "q", b"x").await.is_err());

        new.kv_put("ns", "k", b"new").await.unwrap();
        assert_eq!(new.kv_get("ns", "k").await.unwrap().unwrap(), b"new");
        next.release().await.unwrap();
        drop((old, new, stalled));
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A fresh PostgreSQL database for one test (the gate slot is fixed).
    #[cfg(feature = "postgres")]
    async fn pg_db(
        tag: &str,
    ) -> (String, deadpool_postgres::tokio_postgres::Client, String) {
        let dsn = std::env::var("DELTAFORGE_IT_PG_DSN")
            .expect("DELTAFORGE_IT_PG_DSN must be set to run this test");
        let db = format!("gate_{tag}_{}", uuid::Uuid::new_v4().simple());
        let (admin, conn) = df_tls::connect(&dsn).await.unwrap();
        tokio::spawn(conn);
        admin
            .batch_execute(&format!("CREATE DATABASE {db}"))
            .await
            .unwrap();
        (format!("{dsn} dbname={db}"), admin, db)
    }

    /// On PostgreSQL, a holder that is taken over can no longer write state
    /// through any write path: every one fails in the store.
    #[cfg(feature = "postgres")]
    #[tokio::test]
    #[ignore = "requires a live PostgreSQL (DELTAFORGE_IT_PG_DSN)"]
    async fn pg_lease_takeover_fences_every_write_path() {
        use crate::{AtomicBatch, BatchOp, LogTruncateRequest};
        let (dsn, admin, db) = pg_db("fence").await;
        let old: ArcStorageBackend =
            crate::PostgresStorageBackend::connect(&dsn).await.unwrap();
        let new: ArcStorageBackend =
            crate::PostgresStorageBackend::connect(&dsn).await.unwrap();
        let opts = GateOptions::with_ttl(TTL);

        let stalled =
            acquire_with(&old, GateRole::Server, &opts).await.unwrap();
        // Every path works while the gate is held; each leaves something
        // for the same path to change after the takeover.
        old.kv_put("ns", "k", b"v").await.unwrap();
        old.log_append("ns", "l", b"v").await.unwrap();
        let v = old.slot_upsert("ns", "s", b"v").await.unwrap();
        old.queue_push("ns", "q", b"v").await.unwrap();
        old.queue_push("ns", "q", b"v").await.unwrap();
        assert!(matches!(
            acquire_with(&new, GateRole::Server, &impatient())
                .await
                .unwrap_err(),
            GateError::Live(_)
        ));

        let next = acquire_with(&new, GateRole::Server, &opts).await.unwrap();
        assert_eq!(next.holder().epoch, stalled.holder().epoch + 1);
        let truncate = LogTruncateRequest {
            older_than_ms: Some(i64::MAX),
            pin_seq: u64::MAX,
            max_entries: None,
            max_bytes: None,
        };
        let batch = AtomicBatch {
            preconditions: vec![],
            ops: vec![BatchOp::LogAppendIfAbsent {
                ns: "ns".into(),
                key: "b".into(),
                capture_id: "c".into(),
                value: b"v".to_vec(),
            }],
        };
        let writes: Vec<(&str, anyhow::Result<()>)> = vec![
            ("kv_put", old.kv_put("ns", "k", b"x").await),
            (
                "kv_put_with_ttl",
                old.kv_put_with_ttl("ns", "t", b"x", 60).await,
            ),
            ("kv_delete", old.kv_delete("ns", "k").await.map(drop)),
            (
                "log_append",
                old.log_append("ns", "l", b"x").await.map(drop),
            ),
            (
                "log_append_if_absent",
                old.log_append_if_absent("ns", "l", "c", b"x")
                    .await
                    .map(drop),
            ),
            (
                "log_truncate",
                old.log_truncate("ns", "l", truncate).await.map(drop),
            ),
            (
                "slot_upsert",
                old.slot_upsert("ns", "s", b"x").await.map(drop),
            ),
            ("slot_cas", old.slot_cas("ns", "s", v, b"x").await.map(drop)),
            (
                "slot_create",
                old.slot_create("ns", "s2", b"x").await.map(drop),
            ),
            ("slot_delete", old.slot_delete("ns", "s").await.map(drop)),
            (
                "queue_push",
                old.queue_push("ns", "q", b"x").await.map(drop),
            ),
            (
                "queue_ack",
                old.queue_ack("ns", "q", u64::MAX).await.map(drop),
            ),
            (
                "queue_drop_oldest",
                old.queue_drop_oldest("ns", "q", 1).await.map(drop),
            ),
            ("apply_batch", old.apply_batch(&batch).await.map(drop)),
        ];
        for (path, result) in writes {
            let err = result.expect_err(path);
            assert!(
                format!("{err:#}").contains("store gate fenced"),
                "{path}: {err:#}"
            );
        }
        // Nothing of the old holder's changed; the new holder writes.
        assert_eq!(new.kv_get("ns", "k").await.unwrap().unwrap(), b"v");
        assert_eq!(new.queue_len("ns", "q").await.unwrap(), 2);
        new.kv_put("ns", "k", b"new").await.unwrap();
        next.release().await.unwrap();

        drop((old, new, stalled));
        let _ = admin
            .batch_execute(&format!("DROP DATABASE {db} WITH (FORCE)"))
            .await;
    }

    /// On PostgreSQL, a takeover waits for the old holder's write already in
    /// flight (it commits), and the old holder's next write fails.
    #[cfg(feature = "postgres")]
    #[tokio::test]
    #[ignore = "requires a live PostgreSQL (DELTAFORGE_IT_PG_DSN)"]
    async fn pg_takeover_waits_for_a_write_in_flight() {
        let (dsn, admin, db) = pg_db("inflight").await;
        let old: ArcStorageBackend =
            crate::PostgresStorageBackend::connect(&dsn).await.unwrap();
        let new: ArcStorageBackend =
            crate::PostgresStorageBackend::connect(&dsn).await.unwrap();
        let opts = GateOptions::with_ttl(TTL);
        let stalled =
            acquire_with(&old, GateRole::Server, &opts).await.unwrap();
        let epoch = stalled.holder().epoch;

        // A connection of the old holder, in the middle of a write.
        let (writer, conn) = df_tls::connect(&dsn).await.unwrap();
        tokio::spawn(conn);
        writer
            .batch_execute(&format!(
                "{}; BEGIN; INSERT INTO df_kv (ns, key, val, updated_at) \
                 VALUES ('ns', 'inflight', 'v', 0)",
                crate::postgres::session_setup(epoch)
            ))
            .await
            .unwrap();

        let takeover = tokio::spawn({
            let new = new.clone();
            let opts = opts.clone();
            async move { acquire_with(&new, GateRole::Server, &opts).await }
        });
        tokio::time::sleep(TTL * 3).await;
        assert!(!takeover.is_finished(), "the takeover waits for the write");
        writer.batch_execute("COMMIT").await.unwrap();
        let next = tokio::time::timeout(Duration::from_secs(5), takeover)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(new.kv_get("ns", "inflight").await.unwrap().unwrap(), b"v");
        let late = writer
            .batch_execute(
                "INSERT INTO df_kv (ns, key, val, updated_at) \
                 VALUES ('ns', 'late', 'v', 0)",
            )
            .await
            .unwrap_err();
        assert!(
            late.to_string().contains("store gate fenced")
                || format!("{late:?}").contains("store gate fenced"),
            "{late:?}"
        );
        next.release().await.unwrap();

        drop((old, new, stalled, writer));
        let _ = admin
            .batch_execute(&format!("DROP DATABASE {db} WITH (FORCE)"))
            .await;
    }

    /// On PostgreSQL, a holder stopped in the middle of a write transaction
    /// (paused, or cut off) does not block a takeover for as long as it
    /// stays stopped: the server ends its session and its write is undone.
    #[cfg(feature = "postgres")]
    #[tokio::test]
    #[ignore = "requires a live PostgreSQL (DELTAFORGE_IT_PG_DSN)"]
    async fn pg_a_holder_stopped_inside_a_write_does_not_block_a_takeover() {
        let (dsn, admin, db) = pg_db("stopped").await;
        let old: ArcStorageBackend =
            crate::PostgresStorageBackend::connect(&dsn).await.unwrap();
        let new: ArcStorageBackend =
            crate::PostgresStorageBackend::connect(&dsn).await.unwrap();
        let opts = GateOptions::with_ttl(TTL);
        let stalled =
            acquire_with(&old, GateRole::Server, &opts).await.unwrap();

        // A store connection of the old holder that stops mid-transaction.
        let (writer, conn) = df_tls::connect(&dsn).await.unwrap();
        tokio::spawn(conn);
        writer
            .batch_execute(&format!(
                "{}; BEGIN; INSERT INTO df_kv (ns, key, val, updated_at) \
                 VALUES ('ns', 'stopped', 'v', 0)",
                crate::postgres::session_setup(stalled.holder().epoch)
            ))
            .await
            .unwrap();

        let started = Instant::now();
        let next = tokio::time::timeout(
            Duration::from_secs(30),
            acquire_with(&new, GateRole::Server, &opts),
        )
        .await
        .expect("the takeover is not blocked by the stopped transaction")
        .unwrap();
        assert!(
            started.elapsed() >= Duration::from_secs(4),
            "{:?}",
            started.elapsed()
        );
        assert_eq!(new.kv_get("ns", "stopped").await.unwrap(), None);
        assert!(writer.batch_execute("COMMIT").await.is_err());
        next.release().await.unwrap();

        drop((old, new, stalled, writer));
        let _ = admin
            .batch_execute(&format!("DROP DATABASE {db} WITH (FORCE)"))
            .await;
    }

    #[tokio::test]
    async fn unsupported_records_are_refused() {
        let b = backend();
        b.slot_create(
            NS,
            KEY,
            &serde_json::to_vec(
                &serde_json::json!({"format_version": 9, "holder": null}),
            )
            .unwrap(),
        )
        .await
        .unwrap();
        assert!(matches!(
            status(&b).await.unwrap_err(),
            GateError::Corrupt(_)
        ));
        assert!(matches!(
            acquire(&b, GateRole::Server).await.unwrap_err(),
            GateError::Corrupt(_)
        ));
    }
}
