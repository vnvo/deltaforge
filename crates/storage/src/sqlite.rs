//! SQLite `StorageBackend` for single-node production deployments.
//!
//! Uses WAL mode with a single `Arc<Mutex<Connection>>` - all reads and writes
//! are serialized through it via `spawn_blocking`, matching the pattern used by
//! `checkpoints/src/sqlite_store.rs`. This avoids a second `rusqlite`/
//! `libsqlite3-sys` dependency version in the workspace.
//!
//! A background task sweeps expired KV entries every 60 seconds.
//!
//! A file-backed store copies its WAL into the database on a background
//! thread with its own connection ([`CHECKPOINT_EVERY`], `PASSIVE`, which
//! never blocks the writer or readers), instead of inside the commit that
//! crosses SQLite's default 1,000-page threshold while holding the
//! connection. The commit still checkpoints inline past
//! [`WAL_HARD_PAGES`], the WAL's bound while the checkpointer is behind.
//! Under continuous commits the WAL never finds every frame copied, so it
//! would not start over: past [`WAL_RESTART_PAGES`] the checkpointer
//! follows with a `RESTART`, which holds the writer off while it copies
//! the frames left and makes the next commit start the WAL over.

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Result, anyhow};
use async_trait::async_trait;
use rusqlite::{Connection, OptionalExtension, params};
use tokio::task::JoinHandle;
use tracing::{error, info, warn};

use crate::{
    AppendStatus, AtomicBatch, BatchFault, BatchFaults, BatchOp, BatchOutcome,
    BatchRead, BatchReadResult, BatchValue, LogAppendOutcome, LogEntryMeta,
    LogError, LogStreamMeta, LogTruncateOutcome, LogTruncateRequest,
    Precondition, StorageBackend, content_digest, max_seq_value, render_seq,
};

/// A key's live value (an expired one reads as absent).
fn kv_live(
    conn: &Connection,
    ns: &str,
    key: &str,
) -> rusqlite::Result<Option<Vec<u8>>> {
    let row: Option<(Vec<u8>, Option<i64>)> = conn
        .prepare_cached(
            "SELECT val, expires_at FROM df_kv WHERE ns=?1 AND key=?2",
        )?
        .query_row(params![ns, key], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?;
    let now = now_secs();
    Ok(row.and_then(|(v, exp)| (!exp.is_some_and(|e| e <= now)).then_some(v)))
}

/// Namespaces whose log streams hold one table's entries each, a few per
/// table, so a capture lookup reads its stream's entries instead of a
/// unique capture index (one random index page fewer per append).
pub const SHORT_CAPTURE_STREAM_NAMESPACES: [&str; 4] = [
    "schemas.v1",
    "schemas.v1.pg.relation_binding",
    "schemas.v1.pg.catalog_annotation",
    "schemas.v1.activation",
];

/// `ns NOT IN (<SHORT_CAPTURE_STREAM_NAMESPACES>)`: the capture index's
/// scope, repeated verbatim in its lookup so the planner can use it.
static LONG_STREAM_TERM: LazyLock<String> = LazyLock::new(|| {
    let list = SHORT_CAPTURE_STREAM_NAMESPACES
        .iter()
        .map(|ns| format!("'{ns}'"))
        .collect::<Vec<_>>()
        .join(", ");
    format!("ns NOT IN ({list})")
});

/// The unique capture index of every stream outside the per-table
/// namespaces (as stored in `sqlite_master`, so a changed scope is seen).
static CAPTURE_INDEX_SQL: LazyLock<String> = LazyLock::new(|| {
    format!(
        "CREATE UNIQUE INDEX df_log_capture_long ON df_log(ns, key, capture_id) \
         WHERE capture_id IS NOT NULL AND {}",
        *LONG_STREAM_TERM
    )
});

static LONG_STREAM_LOOKUP: LazyLock<String> = LazyLock::new(|| {
    format!(
        "SELECT seq, val, content_hash FROM df_log INDEXED BY df_log_capture_long \
         WHERE ns=?1 AND key=?2 AND capture_id=?3 AND {}",
        *LONG_STREAM_TERM
    )
});

/// The statement that finds `(seq, val, content_hash)` of a capture id in
/// a stream of `ns` (parameters ns, key, capture id). `INDEXED BY` makes a
/// lookup that cannot use its index fail to prepare instead of scanning.
fn capture_lookup_sql(ns: &str) -> &'static str {
    if SHORT_CAPTURE_STREAM_NAMESPACES.contains(&ns) {
        "SELECT seq, val, content_hash FROM df_log INDEXED BY df_log_stream \
         WHERE ns=?1 AND key=?2 AND capture_id=?3"
    } else {
        LONG_STREAM_LOOKUP.as_str()
    }
}

/// A log entry's `(seq, val, content_hash)`.
type CaptureRow = (i64, Vec<u8>, Option<String>);

/// A capture id's `(seq, val, content_hash)` in its stream.
fn find_capture(
    conn: &Connection,
    ns: &str,
    key: &str,
    capture_id: &str,
) -> rusqlite::Result<Option<CaptureRow>> {
    conn.prepare_cached(capture_lookup_sql(ns))?
        .query_row(params![ns, key, capture_id], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?))
        })
        .optional()
}

/// One stream index `(ns, key, seq, capture_id)` serves ordered reads and
/// per-table capture lookups; the unique capture index covers the other
/// namespaces. Replaces the earlier `df_log_ns_key_seq` + `df_log_capture`
/// pair in one transaction (each admitted table then dirties one random
/// index page per log entry fewer). Capture identity in the per-table
/// namespaces is the check every append runs before it inserts.
/// Returns whether it changed the indexes.
fn migrate_log_indexes(conn: &Connection) -> Result<bool> {
    let stored: Option<String> = conn
        .query_row(
            "SELECT sql FROM sqlite_master WHERE type='index' AND name='df_log_capture_long'",
            [],
            |r| r.get(0),
        )
        .optional()?;
    let earlier: i64 = conn.query_row(
        "SELECT COUNT(*) FROM sqlite_master WHERE type='index'
         AND name IN ('df_log_ns_key_seq', 'df_log_capture')",
        [],
        |r| r.get(0),
    )?;
    let has_stream: bool = conn.query_row(
        "SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name='df_log_stream'",
        [],
        |r| r.get::<_, i64>(0).map(|n| n > 0),
    )?;
    if stored.as_deref() == Some(CAPTURE_INDEX_SQL.as_str())
        && earlier == 0
        && has_stream
    {
        return Ok(false);
    }
    let started = std::time::Instant::now();
    let tx = write_tx(conn)?;
    tx.execute_batch(
        "CREATE INDEX IF NOT EXISTS df_log_stream ON df_log(ns, key, seq, capture_id);
         DROP INDEX IF EXISTS df_log_capture_long;",
    )?;
    tx.execute_batch(&CAPTURE_INDEX_SQL)?;
    tx.execute_batch(
        "DROP INDEX IF EXISTS df_log_ns_key_seq;
         DROP INDEX IF EXISTS df_log_capture;",
    )?;
    tx.commit()?;
    if stored.is_some() || earlier > 0 {
        info!(
            elapsed_ms = started.elapsed().as_millis() as u64,
            "state store log indexes rebuilt"
        );
    }
    Ok(true)
}

/// A stream's last sequence (0 when empty).
fn log_head(conn: &Connection, ns: &str, key: &str) -> rusqlite::Result<u64> {
    let seq: Option<i64> = conn
        .prepare_cached(
            "SELECT seq FROM df_log WHERE ns=?1 AND key=?2 ORDER BY seq DESC LIMIT 1",
        )?
        .query_row(params![ns, key], |r| r.get(0))
        .optional()?;
    Ok(seq.map_or(0, |s| s as u64))
}

fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

/// Additively add the replay columns to a pre-existing `df_log` table. Idempotent:
/// a column that already exists is skipped. No data is rewritten.
fn migrate_df_log_columns(conn: &Connection) -> Result<()> {
    let existing: std::collections::HashSet<String> = {
        let mut stmt = conn.prepare("PRAGMA table_info(df_log)")?;
        let cols = stmt.query_map([], |r| r.get::<_, String>(1))?;
        cols.collect::<rusqlite::Result<_>>()?
    };
    for (col, decl) in [
        ("ts_ms", "INTEGER"),
        ("capture_id", "TEXT"),
        ("content_hash", "TEXT"),
    ] {
        if !existing.contains(col) {
            conn.execute(
                &format!("ALTER TABLE df_log ADD COLUMN {col} {decl}"),
                [],
            )?;
        }
    }
    Ok(())
}

/// A transaction that may write: it takes the write lock when it begins.
/// SQLite waits (`busy_timeout`) for a lock another connection holds (the
/// checkpointer's WAL restart) only for a transaction that holds none yet; a
/// deferred transaction that read first fails at once when it writes.
fn write_tx(conn: &Connection) -> rusqlite::Result<rusqlite::Transaction<'_>> {
    rusqlite::Transaction::new_unchecked(
        conn,
        rusqlite::TransactionBehavior::Immediate,
    )
}

/// Lazily create the metadata row for a stream, initializing `head_seq` from the
/// current maximum sequence (non-destructive). No-op if it already exists.
fn ensure_log_meta(
    conn: &Connection,
    ns: &str,
    key: &str,
) -> rusqlite::Result<()> {
    // The common case (the row exists) is one primary-key probe: the
    // stream's maximum is read only when the row is created.
    let exists = conn
        .prepare_cached("SELECT 1 FROM df_log_meta WHERE ns=?1 AND key=?2")?
        .query_row(params![ns, key], |_| Ok(()))
        .optional()?
        .is_some();
    if exists {
        return Ok(());
    }
    conn.prepare_cached(
        "INSERT OR IGNORE INTO df_log_meta(ns, key, min_valid_from_seq, head_seq)
         VALUES(?1, ?2, 0,
                COALESCE((SELECT MAX(seq) FROM df_log WHERE ns=?1 AND key=?2), 0))",
    )?
    .execute(params![ns, key])?;
    Ok(())
}

/// How often the background checkpointer copies the WAL into the database.
const CHECKPOINT_EVERY: Duration = Duration::from_millis(200);
/// The WAL size, in pages, past which a commit checkpoints inline (SQLite's
/// `wal_autocheckpoint`; 64 MiB at the default 4 KiB page).
const WAL_HARD_PAGES: i64 = 16_384;
/// The WAL size, in pages, past which the checkpointer restarts the WAL.
const WAL_RESTART_PAGES: i64 = WAL_HARD_PAGES / 2;
/// How long a `RESTART` waits for the writer and readers.
const RESTART_WAIT: Duration = Duration::from_secs(1);

/// Copy the WAL of the database at `path` into it every
/// [`CHECKPOINT_EVERY`] on a thread of its own, until `stop` is set.
fn spawn_checkpointer(path: &Path, stop: Arc<AtomicBool>) -> Result<()> {
    let conn = Connection::open(path)?;
    // It only copies frames: a small page cache.
    conn.execute_batch("PRAGMA cache_size=-2048;")?;
    conn.busy_timeout(RESTART_WAIT)?;
    std::thread::Builder::new()
        .name("df-store-checkpoint".into())
        .spawn(move || {
            let mut failing = false;
            while !stop.load(Ordering::Relaxed) {
                std::thread::sleep(CHECKPOINT_EVERY);
                match checkpoint(&conn) {
                    Ok(()) => failing = false,
                    Err(e) if !failing => {
                        failing = true;
                        warn!(
                            "state store: background WAL checkpoint failed \
                             (commits checkpoint inline past the WAL bound): {e}"
                        );
                    }
                    Err(_) => {}
                }
            }
        })?;
    Ok(())
}

/// One background pass: copy the WAL, and restart it when it is past
/// [`WAL_RESTART_PAGES`].
fn checkpoint(conn: &Connection) -> rusqlite::Result<()> {
    let frames: i64 =
        conn.query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |r| r.get(1))?;
    if frames >= WAL_RESTART_PAGES {
        conn.query_row("PRAGMA wal_checkpoint(RESTART)", [], |_| Ok(()))?;
    }
    Ok(())
}

pub struct SqliteStorageBackend {
    conn: Arc<Mutex<Connection>>,
    _sweep_handle: JoinHandle<()>,
    /// Stops the background checkpointer when the store is dropped.
    checkpointer_stop: Arc<AtomicBool>,
    /// Test hook: when set, `log_truncate` returns an error AFTER performing the
    /// delete + horizon update but BEFORE committing, to prove neither is durable
    /// unless the transaction commits. Always false in production (one atomic load).
    fail_truncate_after_delete: Arc<std::sync::atomic::AtomicBool>,
    /// Test-only fault point of `apply_batch` (one shot).
    batch_fault: Arc<Mutex<Option<BatchFault>>>,
    /// How a store gate holder proves it is alive: a lock on a file next to
    /// the database, unless the database is on a network filesystem.
    liveness: crate::GateLiveness,
}

impl SqliteStorageBackend {
    /// A backend over `conn` for the background commit-marker sweep (no
    /// TTL task of its own).
    fn marker_sweeper(conn: Arc<Mutex<Connection>>) -> Self {
        Self {
            conn,
            _sweep_handle: tokio::spawn(async {}),
            checkpointer_stop: Arc::new(AtomicBool::new(false)),
            fail_truncate_after_delete: Arc::new(
                std::sync::atomic::AtomicBool::new(false),
            ),
            batch_fault: Arc::new(Mutex::new(None)),
            liveness: crate::GateLiveness::Lease { reason: None },
        }
    }
}

impl Drop for SqliteStorageBackend {
    fn drop(&mut self) {
        self.checkpointer_stop.store(true, Ordering::Relaxed);
    }
}

impl BatchFaults for SqliteStorageBackend {
    fn set_batch_fault(&self, fault: Option<BatchFault>) {
        *self.batch_fault.lock().expect("batch fault") = fault;
    }
}

impl std::fmt::Debug for SqliteStorageBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqliteStorageBackend")
            .finish_non_exhaustive()
    }
}

/// Prepared statements kept per connection.
const STATEMENT_CACHE: usize = 64;

const MIB: u64 = 1 << 20;
const GIB: u64 = 1 << 30;
/// The smallest and largest page cache a setting may give.
pub const CACHE_BYTES_MIN: u64 = 16 * MIB;
pub const CACHE_BYTES_MAX: u64 = 64 * GIB;
/// `deltaforge_store_cache_limit_bytes`: the page cache bound in force.
pub const METRIC_CACHE_LIMIT: &str = "deltaforge_store_cache_limit_bytes";

/// The default page cache of the data connection.
///
/// The cache is process memory, which host-level reclaim does not take
/// (no swap), unlike the operating system's page cache. A larger default
/// was measured (2026-12-19, first-sight admissions on a 300k-table store)
/// and gave no gain; under a tight memory limit it displaced the operating
/// system's cache and gave more disk reads. So the default stays, and
/// `--storage-cache-bytes` sets it.
pub const DEFAULT_CACHE_BYTES: u64 = 64 * MIB;

/// Options of a SQLite store.
#[derive(Debug, Clone, Copy)]
pub struct SqliteOptions {
    /// The bound of the data connection's page cache, in bytes. SQLite
    /// fills it as pages are read, so memory grows only up to it.
    pub cache_bytes: u64,
}

impl Default for SqliteOptions {
    fn default() -> Self {
        Self {
            cache_bytes: DEFAULT_CACHE_BYTES,
        }
    }
}

/// The schema, and the connection's settings: WAL, `synchronous=NORMAL`, and
/// a 64 MiB page cache (`cache_size` in KiB when negative) that
/// [`SqliteOptions::cache_bytes`] replaces when the store opens.
const SCHEMA: &str = r#"
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;
PRAGMA busy_timeout=5000;
PRAGMA foreign_keys=ON;
PRAGMA cache_size=-65536;

CREATE TABLE IF NOT EXISTS df_kv (
    ns          TEXT    NOT NULL,
    key         TEXT    NOT NULL,
    val         BLOB    NOT NULL,
    updated_at  INTEGER NOT NULL DEFAULT (unixepoch()),
    expires_at  INTEGER,
    PRIMARY KEY (ns, key)
);
CREATE INDEX IF NOT EXISTS df_kv_expires ON df_kv(expires_at) WHERE expires_at IS NOT NULL;

CREATE TABLE IF NOT EXISTS df_log (
    seq          INTEGER PRIMARY KEY AUTOINCREMENT,
    ns           TEXT    NOT NULL,
    key          TEXT    NOT NULL,
    val          BLOB    NOT NULL,
    ts           INTEGER NOT NULL DEFAULT (unixepoch()),
    ts_ms        INTEGER,
    capture_id   TEXT,
    content_hash TEXT
);
-- NOTE: the log indexes are created in init() AFTER the additive column
-- migration, because an upgraded database does not yet have capture_id here.

-- Durable per-stream metadata: the retention horizon and head sequence, owned by
-- log_truncate / the append paths (never an independently updated slot).
CREATE TABLE IF NOT EXISTS df_log_meta (
    ns                 TEXT    NOT NULL,
    key                TEXT    NOT NULL,
    min_valid_from_seq INTEGER NOT NULL DEFAULT 0,
    head_seq           INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (ns, key)
);

CREATE TABLE IF NOT EXISTS df_slot (
    ns          TEXT    NOT NULL,
    key         TEXT    NOT NULL,
    version     INTEGER NOT NULL DEFAULT 1,
    state       BLOB    NOT NULL,
    updated_at  INTEGER NOT NULL DEFAULT (unixepoch()),
    PRIMARY KEY (ns, key)
);

CREATE TABLE IF NOT EXISTS df_queue (
    id   INTEGER PRIMARY KEY AUTOINCREMENT,
    ns   TEXT    NOT NULL,
    key  TEXT    NOT NULL,
    val  BLOB    NOT NULL,
    ts   INTEGER NOT NULL DEFAULT (unixepoch())
);
CREATE INDEX IF NOT EXISTS df_queue_ns_key_id ON df_queue(ns, key, id);

CREATE TABLE IF NOT EXISTS df_batch_commit (
    batch_id     TEXT    PRIMARY KEY,
    digest       BLOB    NOT NULL,
    result       BLOB    NOT NULL,
    committed_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS df_batch_commit_at ON df_batch_commit(committed_at);
"#;

impl SqliteStorageBackend {
    /// Open (or create) a SQLite database at the given path.
    pub fn open(path: impl AsRef<Path>) -> Result<Arc<Self>> {
        Self::open_with(path, SqliteOptions::default())
    }

    /// [`Self::open`] with `opts`.
    pub fn open_with(
        path: impl AsRef<Path>,
        opts: SqliteOptions,
    ) -> Result<Arc<Self>> {
        anyhow::ensure!(
            (CACHE_BYTES_MIN..=CACHE_BYTES_MAX).contains(&opts.cache_bytes),
            "the store page cache must be {} MiB to {} GiB, not {} bytes",
            CACHE_BYTES_MIN / MIB,
            CACHE_BYTES_MAX / GIB,
            opts.cache_bytes
        );
        let conn = Connection::open(path.as_ref())?;
        let be = Self::init(conn, Some(path.as_ref()))?;
        be.set_cache_bytes(opts.cache_bytes)?;
        Ok(be)
    }

    /// Set the data connection's page cache bound.
    fn set_cache_bytes(&self, bytes: u64) -> Result<()> {
        let kib = i64::try_from(bytes / 1024).unwrap_or(i64::MAX);
        self.conn
            .lock()
            .map_err(|_| anyhow!("store connection lock poisoned"))?
            .pragma_update(None, "cache_size", -kib)?;
        metrics::gauge!(METRIC_CACHE_LIMIT).set(bytes as f64);
        tracing::info!(cache_mib = bytes / MIB, "state store page cache bound");
        Ok(())
    }

    /// The data connection's page cache bound, in bytes.
    pub fn cache_bytes(&self) -> Result<u64> {
        let v: i64 = self
            .conn
            .lock()
            .map_err(|_| anyhow!("store connection lock poisoned"))?
            .query_row("PRAGMA cache_size", [], |r| r.get(0))?;
        Ok(if v < 0 {
            (-v as u64) * 1024
        } else {
            v as u64 * 4096
        })
    }

    /// In-memory database - for testing only.
    pub fn in_memory() -> Result<Arc<Self>> {
        let conn = Connection::open_in_memory()?;
        Self::init(conn, None)
    }

    /// The store gate liveness of a database at `path`: a lock on
    /// `<path>.gate`, or a lease where a lock cannot be trusted.
    fn liveness_at(path: &Path) -> crate::GateLiveness {
        match filesystem_kind(path) {
            Ok(None) => {
                let mut lock = path.as_os_str().to_owned();
                lock.push(".gate");
                crate::GateLiveness::Lock(lock.into())
            }
            Ok(Some(kind)) => crate::GateLiveness::Lease {
                reason: Some(format!(
                    "the store is on a network filesystem ({kind}), where a \
                     file lock cannot be trusted"
                )),
            },
            Err(e) => crate::GateLiveness::Lease {
                reason: Some(format!(
                    "the store's filesystem could not be identified ({e})"
                )),
            },
        }
    }

    /// `checkpoint`: the database file, whose WAL a background thread
    /// checkpoints (none in memory).
    fn init(conn: Connection, checkpoint: Option<&Path>) -> Result<Arc<Self>> {
        conn.execute_batch(SCHEMA)?;
        // Every hot statement is prepared once and kept: more distinct
        // statements than the default 16 are in use at once.
        conn.set_prepared_statement_cache_capacity(STATEMENT_CACHE);
        // Additive migration for pre-existing df_log tables (no destructive backfill).
        migrate_df_log_columns(&conn)?;
        // Only now that capture_id is guaranteed to exist (fresh CREATE TABLE or the
        // migration above) can the log indexes be built - on an upgraded
        // database the column did not exist when SCHEMA ran.
        let _ = migrate_log_indexes(&conn)?;

        let checkpointer_stop = Arc::new(AtomicBool::new(false));
        if let Some(path) = checkpoint {
            conn.pragma_update(None, "wal_autocheckpoint", WAL_HARD_PAGES)?;
            spawn_checkpointer(path, Arc::clone(&checkpointer_stop))?;
        }

        let conn = Arc::new(Mutex::new(conn));

        // Commit-marker sweep every hour, in chunks on the one connection.
        let marker_conn = Arc::clone(&conn);
        tokio::spawn(async move {
            let be = SqliteStorageBackend::marker_sweeper(marker_conn);
            let mut interval =
                tokio::time::interval(std::time::Duration::from_secs(3600));
            loop {
                interval.tick().await;
                if let Err(e) = crate::sweep_batch_markers(&be, now_ms()).await
                {
                    error!("commit-marker sweep error: {e:#}");
                }
            }
        });

        // TTL sweep every 60s
        let sweep_conn = Arc::clone(&conn);
        let sweep_handle = tokio::spawn(async move {
            let mut interval =
                tokio::time::interval(std::time::Duration::from_secs(60));
            loop {
                interval.tick().await;
                let c = Arc::clone(&sweep_conn);
                let res = tokio::task::spawn_blocking(move || {
                    let conn = c.lock().unwrap();
                    conn.execute(
                        "DELETE FROM df_kv WHERE expires_at IS NOT NULL AND expires_at < ?1",
                        params![now_secs()],
                    )
                })
                .await;
                if let Err(e) = res {
                    error!("TTL sweep error: {e}");
                }
            }
        });

        info!("SQLite storage backend initialized");
        Ok(Arc::new(Self {
            conn,
            _sweep_handle: sweep_handle,
            checkpointer_stop,
            fail_truncate_after_delete: Arc::new(
                std::sync::atomic::AtomicBool::new(false),
            ),
            batch_fault: Arc::new(Mutex::new(None)),
            liveness: match checkpoint {
                Some(path) => Self::liveness_at(path),
                None => crate::GateLiveness::Lease { reason: None },
            },
        }))
    }

    /// A file store that behaves as if it were on a network filesystem: its
    /// store gate uses a lease and fences writes.
    #[cfg(test)]
    pub(crate) fn open_as_network_fs(
        path: impl AsRef<Path>,
    ) -> Result<Arc<Self>> {
        let Ok(mut be) = Arc::try_unwrap(Self::open(path)?) else {
            unreachable!("a new store has one owner");
        };
        be.liveness = crate::GateLiveness::Lease {
            reason: Some("test: as if on a network filesystem".into()),
        };
        Ok(Arc::new(be))
    }

    /// Test hook: force `log_truncate` to fail after the delete + horizon update but
    /// before commit, so a test can prove the transaction rolls back both together.
    #[cfg(test)]
    pub(crate) fn set_fail_truncate_after_delete(&self, v: bool) {
        self.fail_truncate_after_delete
            .store(v, std::sync::atomic::Ordering::SeqCst);
    }
}

// SQLite cannot turn `(? IS NULL OR key >= ?)` into an index bound, so the
// key-range queries below include only the bounds that exist; each present
// bound is then part of the `(ns, key)` primary-key range (BINARY collation =
// byte-wise, matching the in-memory backend).

/// `kv_list` with a prefix: `[?1 ns, ?2 lower, ?3 upper?, now]`.
fn kv_list_prefix_sql(has_upper: bool) -> &'static str {
    if has_upper {
        "SELECT key FROM df_kv WHERE ns=?1 AND key >= ?2 AND key < ?3
         AND (expires_at IS NULL OR expires_at > ?4) ORDER BY key"
    } else {
        "SELECT key FROM df_kv WHERE ns=?1 AND key >= ?2
         AND (expires_at IS NULL OR expires_at > ?3) ORDER BY key"
    }
}

/// `slot_list`: parameters in order ns, [lower], [upper], [after], limit.
fn slot_list_sql(lower: bool, upper: bool, after: bool) -> String {
    let mut sql =
        String::from("SELECT key, version, state FROM df_slot WHERE ns = ?");
    if lower {
        sql.push_str(" AND key >= ?");
    }
    if upper {
        sql.push_str(" AND key < ?");
    }
    if after {
        sql.push_str(" AND key > ?");
    }
    sql.push_str(" ORDER BY key ASC LIMIT ?");
    sql
}

/// The kind of network filesystem `path` is on, if it is on one: there a
/// file lock is emulated or advisory between hosts, and cannot prove that
/// its holder is the only writer.
fn filesystem_kind(path: &Path) -> std::io::Result<Option<&'static str>> {
    #[cfg(target_os = "linux")]
    {
        let magic = rustix::fs::statfs(path)?.f_type as i64;
        Ok(network_filesystem(magic))
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = path;
        Ok(None)
    }
}

/// The network or cluster filesystem with this `statfs` magic number.
fn network_filesystem(magic: i64) -> Option<&'static str> {
    Some(match magic as u32 {
        0x6969 => "nfs",
        0x517b => "smb",
        0xff53_4d42 => "cifs",
        0xfe53_4d42 => "smb2",
        0x6573_5546 => "fuse",
        0x0102_1997 => "9p",
        0x00c3_6400 => "ceph",
        0x5346_414f => "afs",
        0x0116_1970 => "gfs2",
        0x7461_636f => "ocfs2",
        _ => return None,
    })
}

/// Triggers that fail every write of this connection once the store's gate
/// epoch is no longer `epoch` (`adapters::store_gate`). SQLite runs one
/// writer at a time, so the check and the write are atomic with a takeover.
fn write_fence_sql(epoch: u64) -> String {
    let mut sql = format!(
        "CREATE TEMP TABLE IF NOT EXISTS df_gate_fence(epoch INTEGER NOT NULL);
         DELETE FROM temp.df_gate_fence;
         INSERT INTO temp.df_gate_fence VALUES({epoch});"
    );
    for table in [
        "df_kv",
        "df_log",
        "df_log_meta",
        "df_slot",
        "df_queue",
        "df_batch_commit",
    ] {
        for op in ["INSERT", "UPDATE", "DELETE"] {
            sql.push_str(&format!(
                "CREATE TEMP TRIGGER IF NOT EXISTS df_gate_fence_{table}_{op}
                 BEFORE {op} ON main.{table}
                 WHEN (SELECT epoch FROM temp.df_gate_fence) IS NOT
                      (SELECT CAST(CAST(state AS TEXT) AS INTEGER) FROM main.df_slot
                       WHERE ns = 'store_gate' AND key = 'epoch')
                 BEGIN SELECT RAISE(ABORT, 'store gate fenced: another holder took the store'); END;"
            ));
        }
    }
    sql
}

/// Dispatch a closure to the blocking thread pool with the locked connection.
macro_rules! db {
    ($self:expr, $body:expr) => {{
        let conn = Arc::clone(&$self.conn);
        tokio::task::spawn_blocking(move || {
            let guard = conn.lock().unwrap();
            ($body)(&*guard)
        })
        .await
        .map_err(|e| anyhow!("spawn_blocking panic: {e}"))?
    }};
}

impl SqliteStorageBackend {
    /// Stream reads within `within` (see `StreamBudget`): one snapshot,
    /// stepped row by row and stopped at the budget.
    async fn read_streams_budgeted(
        &self,
        streams: &[(String, String)],
        mut within: crate::StreamBudget,
    ) -> Result<Vec<Vec<LogEntryMeta>>> {
        let streams = streams.to_vec();
        db!(self, move |conn: &Connection| {
            let tx = conn.unchecked_transaction()?;
            let mut out: Vec<Vec<LogEntryMeta>> = Vec::new();
            {
                let mut stmt = tx.prepare_cached(
                    "SELECT seq, COALESCE(ts_ms, ts*1000), capture_id, content_hash, val
                     FROM df_log WHERE ns=?1 AND key=?2 ORDER BY seq ASC",
                )?;
                'streams: for (i, (ns, key)) in streams.iter().enumerate() {
                    let mut rows = stmt.query(params![ns, key])?;
                    let mut entries = Vec::new();
                    while let Some(r) = rows.next()? {
                        let m = LogEntryMeta {
                            seq: r.get::<_, i64>(0)? as u64,
                            stored_at_ms: r.get(1)?,
                            capture_id: r.get(2)?,
                            content_hash: r.get(3)?,
                            value: r.get(4)?,
                        };
                        if !within.take(i, &m) {
                            break 'streams;
                        }
                        entries.push(m);
                    }
                    out.push(entries);
                }
            }
            tx.commit()?;
            crate::note_stream_reads(&streams[..out.len()], &out);
            Ok(out)
        })
    }
}

#[async_trait]
impl StorageBackend for SqliteStorageBackend {
    fn gate_liveness(&self) -> crate::GateLiveness {
        self.liveness.clone()
    }

    async fn enable_write_fence(&self, epoch: u64) -> Result<()> {
        // A lock proves the holder is the only writer; no fence needed.
        if matches!(self.liveness, crate::GateLiveness::Lock(_)) {
            return Ok(());
        }
        let sql = write_fence_sql(epoch);
        db!(self, move |conn: &Connection| Ok(conn.execute_batch(&sql)?))
    }

    async fn read_batch(
        &self,
        reads: &[BatchRead],
    ) -> Result<Vec<BatchReadResult>> {
        let reads = reads.to_vec();
        db!(self, move |conn: &Connection| {
            // One snapshot: every read inside one transaction.
            let tx = conn.unchecked_transaction()?;
            let mut out = Vec::with_capacity(reads.len());
            for r in &reads {
                out.push(match r {
                    BatchRead::KvGet { ns, key } => BatchReadResult::Kv(kv_live(&tx, ns, key)?),
                    BatchRead::LogLatest { ns, key } => BatchReadResult::Latest(
                        tx.prepare_cached(
                            "SELECT seq, val FROM df_log WHERE ns=?1 AND key=?2 \
                             ORDER BY seq DESC LIMIT 1",
                        )?
                        .query_row(params![ns, key], |r| {
                            Ok((r.get::<_, i64>(0)? as u64, r.get(1)?))
                        })
                        .optional()?,
                    ),
                    BatchRead::LogHead { ns, key } => BatchReadResult::Head(log_head(&tx, ns, key)?),
                    BatchRead::LogLen { ns, key } => BatchReadResult::Len(
                        tx.prepare_cached(
                            "SELECT COUNT(*) FROM df_log WHERE ns=?1 AND key=?2",
                        )?
                        .query_row(params![ns, key], |r| r.get::<_, i64>(0))?
                            as u64,
                    ),
                });
            }
            tx.commit()?;
            crate::note_batch_reads(&reads, &out);
            Ok(out)
        })
    }

    async fn log_read_streams_within(
        &self,
        streams: &[(String, String)],
        budget: u64,
    ) -> Result<Vec<Vec<LogEntryMeta>>> {
        self.read_streams_budgeted(streams, crate::StreamBudget::new(budget))
            .await
    }

    async fn log_read_streams_bounded(
        &self,
        streams: &[(String, String)],
        max_bytes: u64,
        max_entries: u64,
    ) -> Result<Vec<Vec<LogEntryMeta>>> {
        self.read_streams_budgeted(
            streams,
            crate::StreamBudget::bounded(max_bytes, max_entries),
        )
        .await
    }

    async fn log_read_streams(
        &self,
        streams: &[(String, String)],
    ) -> Result<Vec<Vec<LogEntryMeta>>> {
        let streams = streams.to_vec();
        db!(self, move |conn: &Connection| {
            // One snapshot: every stream inside one read transaction, with
            // one prepared statement.
            let tx = conn.unchecked_transaction()?;
            let mut out = Vec::with_capacity(streams.len());
            {
                let mut stmt = tx.prepare_cached(
                    "SELECT seq, COALESCE(ts_ms, ts*1000), capture_id, content_hash, val
                     FROM df_log WHERE ns=?1 AND key=?2 ORDER BY seq ASC",
                )?;
                for (ns, key) in &streams {
                    let rows = stmt.query_map(params![ns, key], |r| {
                        Ok(LogEntryMeta {
                            seq: r.get::<_, i64>(0)? as u64,
                            stored_at_ms: r.get(1)?,
                            capture_id: r.get(2)?,
                            content_hash: r.get(3)?,
                            value: r.get(4)?,
                        })
                    })?;
                    out.push(rows.collect::<rusqlite::Result<Vec<_>>>()?);
                }
            }
            tx.commit()?;
            crate::note_stream_reads(&streams, &out);
            Ok(out)
        })
    }

    async fn apply_batch(&self, batch: &AtomicBatch) -> Result<BatchOutcome> {
        batch.validate()?;
        let batch = batch.clone();
        let fault = self.batch_fault.lock().expect("batch fault").take();
        if fault == Some(BatchFault::BeforeTransaction) {
            anyhow::bail!("injected failure before the transaction");
        }
        db!(self, move |conn: &Connection| {
            // One writer transaction on the one connection: preconditions,
            // then every write; contiguous sequences; nothing visible before
            // the commit, and nothing at all unless it commits.
            let tx = rusqlite::Transaction::new_unchecked(
                conn,
                rusqlite::TransactionBehavior::Immediate,
            )?;
            for (i, p) in batch.preconditions.iter().enumerate() {
                let holds = match p {
                    Precondition::LogHead { ns, key, seq } => {
                        log_head(&tx, ns, key)? == *seq
                    }
                    Precondition::KvIs { ns, key, value } => {
                        kv_live(&tx, ns, key)? == *value
                    }
                };
                if !holds {
                    return Ok(BatchOutcome::Conflict {
                        why: format!(
                            "precondition {i} no longer holds ({p:?})"
                        ),
                    });
                }
            }
            let mut seqs: Vec<Option<u64>> = vec![None; batch.ops.len()];
            let canonical = crate::canonical_log_ops(&batch.ops)?;
            for (i, op) in batch.ops.iter().enumerate() {
                if fault == Some(BatchFault::AfterWrites(i)) {
                    anyhow::bail!("injected failure after {i} staged writes");
                }
                match op {
                    BatchOp::LogAppendIfAbsent { .. }
                    | BatchOp::LogAppendIdempotent { .. } => {
                        let (ns, key, capture_id, value, idempotent) =
                            op.log_write().expect("a log write");
                        // A collapsed repeat: its first position's sequence.
                        if canonical[i] != i {
                            seqs[i] = seqs[canonical[i]];
                            continue;
                        }
                        let stored = find_capture(&tx, ns, key, capture_id)?;
                        if let Some((seq, stored, _)) = stored {
                            if !idempotent {
                                return Ok(BatchOutcome::Conflict {
                                    why: format!(
                                        "{capture_id} already exists in {key}"
                                    ),
                                });
                            }
                            if stored != value {
                                return Err(
                                    crate::LogError::CaptureIdentityConflict {
                                        capture_id: capture_id.to_string(),
                                    }
                                    .into(),
                                );
                            }
                            seqs[i] = Some(seq as u64);
                            continue;
                        }
                        ensure_log_meta(&tx, ns, key)?;
                        tx.prepare_cached(
                            "INSERT INTO df_log(ns, key, val, ts, ts_ms, capture_id, content_hash)
                             VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                            )?
                            .execute(
                            params![
                                ns,
                                key,
                                value,
                                now_secs(),
                                now_ms(),
                                capture_id,
                                content_digest(value)
                            ],
                        )?;
                        let seq = tx.last_insert_rowid() as u64;
                        tx.prepare_cached(
                            "UPDATE df_log_meta SET head_seq=MAX(head_seq, ?3) WHERE ns=?1 AND key=?2",
                            )?
                            .execute(
                            params![ns, key, seq as i64],
                        )?;
                        seqs[i] = Some(seq);
                    }
                    BatchOp::KvPut { ns, key, value } => {
                        let bytes = match value {
                            BatchValue::Bytes(b) => b.clone(),
                            BatchValue::SeqTemplate { template, of } => {
                                render_seq(
                                    template,
                                    seqs[*of].expect("validated"),
                                )
                            }
                        };
                        tx.prepare_cached(
                            "INSERT INTO df_kv(ns, key, val, updated_at, expires_at)
                             VALUES(?1, ?2, ?3, ?4, NULL)
                             ON CONFLICT(ns, key) DO UPDATE SET
                               val=excluded.val, updated_at=excluded.updated_at, expires_at=NULL",
                            )?
                            .execute(
                            params![ns, key, bytes, now_secs()],
                        )?;
                    }
                    BatchOp::KvMaxSeq { .. } | BatchOp::KvMax { .. } => {
                        let (ns, key, n) = match op {
                            BatchOp::KvMaxSeq { ns, key, of } => {
                                (ns, key, seqs[*of].expect("validated"))
                            }
                            BatchOp::KvMax { ns, key, value } => {
                                (ns, key, *value)
                            }
                            _ => unreachable!(),
                        };
                        let current = kv_live(&tx, ns, key)?;
                        let bytes = max_seq_value(current.as_deref(), n)?;
                        tx.prepare_cached(
                            "INSERT INTO df_kv(ns, key, val, updated_at, expires_at)
                             VALUES(?1, ?2, ?3, ?4, NULL)
                             ON CONFLICT(ns, key) DO UPDATE SET
                               val=excluded.val, updated_at=excluded.updated_at, expires_at=NULL",
                            )?
                            .execute(
                            params![ns, key, bytes, now_secs()],
                        )?;
                    }
                    BatchOp::CommitMarker { batch_id, digest } => {
                        let result = crate::encode_batch_result(
                            &batch.ops[..i],
                            &seqs[..i],
                        )?;
                        tx.prepare_cached(
                            "INSERT INTO df_batch_commit(batch_id, digest, result, committed_at)
                             VALUES(?1, ?2, ?3, ?4)",
                        )?
                        .execute(params![batch_id, digest, result, now_ms()])?;
                    }
                }
            }
            if fault == Some(BatchFault::AfterWrites(batch.ops.len())) {
                anyhow::bail!("injected failure after every write was staged");
            }
            tx.commit()?;
            if fault == Some(BatchFault::AfterCommit) {
                anyhow::bail!("injected failure after the commit");
            }
            Ok(BatchOutcome::Committed { seqs })
        })
    }

    async fn batch_commit_get(
        &self,
        batch_id: &str,
    ) -> Result<Option<crate::BatchCommitRecord>> {
        // The one connection serializes this read after any batch that
        // could still write the marker.
        let batch_id = batch_id.to_string();
        db!(self, move |conn: &Connection| {
            Ok(conn
                .query_row(
                    "SELECT digest, result, committed_at FROM df_batch_commit WHERE batch_id=?1",
                    params![batch_id],
                    |r| {
                        Ok(crate::BatchCommitRecord {
                            digest: r.get(0)?,
                            result: r.get(1)?,
                            committed_at_ms: r.get(2)?,
                        })
                    },
                )
                .optional()?)
        })
    }

    async fn batch_commit_sweep(
        &self,
        before_ms: i64,
        limit: usize,
    ) -> Result<usize> {
        db!(self, move |conn: &Connection| {
            Ok(conn.execute(
                "DELETE FROM df_batch_commit WHERE batch_id IN (
                   SELECT batch_id FROM df_batch_commit WHERE committed_at < ?1
                   ORDER BY committed_at LIMIT ?2)",
                params![before_ms, limit as i64],
            )?)
        })
    }

    async fn log_find_capture(
        &self,
        ns: &str,
        key: &str,
        capture_id: &str,
    ) -> Result<Option<(u64, Vec<u8>)>> {
        let (ns, key, capture_id) =
            (ns.to_string(), key.to_string(), capture_id.to_string());
        db!(self, move |conn: &Connection| {
            Ok(find_capture(conn, &ns, &key, &capture_id)?
                .map(|(seq, val, _)| (seq as u64, val)))
        })
    }

    async fn kv_get(&self, ns: &str, key: &str) -> Result<Option<Vec<u8>>> {
        let ns = ns.to_string();
        let key = key.to_string();
        let now = now_secs();
        db!(self, move |conn: &Connection| {
            let row: Option<(Vec<u8>, Option<i64>)> = conn
                .query_row(
                    "SELECT val, expires_at FROM df_kv WHERE ns=?1 AND key=?2",
                    params![ns, key],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;
            Ok(row.and_then(|(val, exp)| {
                if exp.is_some_and(|e| e <= now) {
                    None
                } else {
                    Some(val)
                }
            }))
        })
    }

    async fn kv_put(&self, ns: &str, key: &str, value: &[u8]) -> Result<()> {
        crate::check_guarded_write(ns, key, value.len())?;
        let ns = ns.to_string();
        let key = key.to_string();
        let value = value.to_vec();
        db!(self, move |conn: &Connection| {
            conn.execute(
                "INSERT INTO df_kv(ns, key, val, updated_at, expires_at)
                 VALUES(?1, ?2, ?3, ?4, NULL)
                 ON CONFLICT(ns, key) DO UPDATE SET
                   val=excluded.val, updated_at=excluded.updated_at, expires_at=NULL",
                params![ns, key, value, now_secs()],
            )?;
            Ok(())
        })
    }

    async fn kv_put_with_ttl(
        &self,
        ns: &str,
        key: &str,
        value: &[u8],
        ttl_secs: u64,
    ) -> Result<()> {
        crate::check_guarded_write(ns, key, value.len())?;
        anyhow::ensure!(
            !crate::is_guarded_namespace(ns),
            "a key in guarded namespace {ns} cannot carry a TTL"
        );
        let ns = ns.to_string();
        let key = key.to_string();
        let value = value.to_vec();
        let expires_at = now_secs() + ttl_secs as i64;
        db!(self, move |conn: &Connection| {
            conn.execute(
                "INSERT INTO df_kv(ns, key, val, updated_at, expires_at)
                 VALUES(?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT(ns, key) DO UPDATE SET
                   val=excluded.val, updated_at=excluded.updated_at, expires_at=excluded.expires_at",
                params![ns, key, value, now_secs(), expires_at],
            )?;
            Ok(())
        })
    }

    async fn kv_delete(&self, ns: &str, key: &str) -> Result<bool> {
        let ns = ns.to_string();
        let key = key.to_string();
        db!(self, move |conn: &Connection| {
            Ok(conn.execute(
                "DELETE FROM df_kv WHERE ns=?1 AND key=?2",
                params![ns, key],
            )? > 0)
        })
    }

    async fn kv_list(
        &self,
        ns: &str,
        prefix: Option<&str>,
    ) -> Result<Vec<String>> {
        let ns = ns.to_string();
        // Literal, byte-wise "starts with": a range on the key (never LIKE,
        // whose `%`/`_` wildcards and ASCII case-folding would match other
        // keys). Same semantics as the in-memory `starts_with`.
        let bounds =
            prefix.map(|p| (p.to_string(), crate::prefix_successor(p)));
        let now = now_secs();
        db!(self, move |conn: &Connection| {
            let mut keys = Vec::new();
            if let Some((lower, upper)) = &bounds {
                let mut stmt =
                    conn.prepare(kv_list_prefix_sql(upper.is_some()))?;
                let rows: Vec<String> = match upper {
                    Some(upper) => stmt
                        .query_map(params![ns, lower, upper, now], |r| {
                            r.get(0)
                        })?
                        .collect::<rusqlite::Result<_>>()?,
                    None => stmt
                        .query_map(params![ns, lower, now], |r| r.get(0))?
                        .collect::<rusqlite::Result<_>>()?,
                };
                keys.extend(rows);
            } else {
                let mut stmt = conn.prepare(
                    "SELECT key FROM df_kv WHERE ns=?1
                     AND (expires_at IS NULL OR expires_at > ?2) ORDER BY key",
                )?;
                let rows = stmt.query_map(params![ns, now], |r| r.get(0))?;
                for r in rows {
                    keys.push(r?);
                }
            }
            Ok(keys)
        })
    }

    async fn log_append(
        &self,
        ns: &str,
        key: &str,
        value: &[u8],
    ) -> Result<u64> {
        crate::check_guarded_write(ns, key, value.len())?;
        let ns = ns.to_string();
        let key = key.to_string();
        let value = value.to_vec();
        db!(self, move |conn: &Connection| {
            let tx = write_tx(conn)?;
            tx.execute(
                "INSERT INTO df_log(ns, key, val, ts, ts_ms) VALUES(?1, ?2, ?3, ?4, ?5)",
                params![ns, key, value, now_secs(), now_ms()],
            )?;
            let seq = tx.last_insert_rowid() as u64;
            // Maintain head_seq atomically where stream metadata exists.
            tx.execute(
                "UPDATE df_log_meta SET head_seq=MAX(head_seq, ?3) WHERE ns=?1 AND key=?2",
                params![ns, key, seq as i64],
            )?;
            tx.commit()?;
            Ok(seq)
        })
    }

    async fn log_list(
        &self,
        ns: &str,
        key: &str,
    ) -> Result<Vec<(u64, Vec<u8>)>> {
        let ns = ns.to_string();
        let key = key.to_string();
        db!(self, move |conn: &Connection| {
            query_log(conn, &ns, &key, None)
        })
    }

    async fn log_since(
        &self,
        ns: &str,
        key: &str,
        since_seq: u64,
    ) -> Result<Vec<(u64, Vec<u8>)>> {
        let ns = ns.to_string();
        let key = key.to_string();
        db!(self, move |conn: &Connection| {
            query_log(conn, &ns, &key, Some(since_seq))
        })
    }

    async fn log_latest(
        &self,
        ns: &str,
        key: &str,
    ) -> Result<Option<(u64, Vec<u8>)>> {
        let ns = ns.to_string();
        let key = key.to_string();
        db!(self, move |conn: &Connection| {
            conn.query_row(
                "SELECT seq, val FROM df_log WHERE ns=?1 AND key=?2 ORDER BY seq DESC LIMIT 1",
                params![ns, key],
                |r| Ok((r.get::<_, i64>(0)? as u64, r.get(1)?)),
            )
            .optional()
            .map_err(Into::into)
        })
    }

    async fn log_ns_max_seq(&self, ns: &str) -> Result<u64> {
        let ns = ns.to_string();
        db!(self, move |conn: &Connection| {
            let seq: i64 = conn.query_row(
                "SELECT COALESCE(MAX(seq), 0) FROM df_log WHERE ns=?1",
                params![ns],
                |r| r.get(0),
            )?;
            Ok(seq as u64)
        })
    }

    async fn log_append_if_absent(
        &self,
        ns: &str,
        key: &str,
        capture_id: &str,
        value: &[u8],
    ) -> Result<LogAppendOutcome> {
        crate::check_guarded_write(ns, key, value.len())?;
        let ns = ns.to_string();
        let key = key.to_string();
        let capture_id = capture_id.to_string();
        let value = value.to_vec();
        db!(self, move |conn: &Connection| {
            let digest = content_digest(&value);
            let tx = write_tx(conn)?;
            ensure_log_meta(&tx, &ns, &key)?;
            let existing = find_capture(&tx, &ns, &key, &capture_id)?;
            if let Some((seq, val, ch)) = existing {
                // Cheap digest check, then authoritative exact-bytes comparison.
                if ch.as_deref() == Some(digest.as_str()) && val == value {
                    tx.commit()?;
                    return Ok(LogAppendOutcome {
                        seq: seq as u64,
                        status: AppendStatus::AlreadyPresent,
                    });
                }
                // Different bytes under an existing identity: never overwrite.
                return Err(LogError::CaptureIdentityConflict {
                    capture_id: capture_id.clone(),
                }
                .into());
            }
            tx.execute(
                "INSERT INTO df_log(ns, key, val, ts, ts_ms, capture_id, content_hash)
                 VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![ns, key, value, now_secs(), now_ms(), capture_id, digest],
            )?;
            let seq = tx.last_insert_rowid() as u64;
            tx.execute(
                "UPDATE df_log_meta SET head_seq=MAX(head_seq, ?3) WHERE ns=?1 AND key=?2",
                params![ns, key, seq as i64],
            )?;
            tx.commit()?;
            Ok(LogAppendOutcome {
                seq,
                status: AppendStatus::Inserted,
            })
        })
    }

    async fn log_truncate(
        &self,
        ns: &str,
        key: &str,
        req: LogTruncateRequest,
    ) -> Result<LogTruncateOutcome> {
        let ns = ns.to_string();
        let key = key.to_string();
        let fail_flag = Arc::clone(&self.fail_truncate_after_delete);
        db!(self, move |conn: &Connection| {
            let tx = write_tx(conn)?;
            ensure_log_meta(&tx, &ns, &key)?;

            // (seq, byte_len, ts_ms) ascending by seq. ts_ms falls back to ts*1000
            // for rows predating the ms column.
            let rows: Vec<(i64, i64, i64)> = {
                let mut stmt = tx.prepare(
                    "SELECT seq, LENGTH(val), COALESCE(ts_ms, ts*1000)
                     FROM df_log WHERE ns=?1 AND key=?2 ORDER BY seq ASC",
                )?;
                let mapped = stmt.query_map(params![ns, key], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?))
                })?;
                mapped.collect::<rusqlite::Result<_>>()?
            };
            let n = rows.len();
            let below_pin = rows
                .iter()
                .take_while(|(seq, _, _)| (*seq as u64) < req.pin_seq)
                .count();
            let age_remove = match req.older_than_ms {
                Some(cutoff) => {
                    rows.iter().take_while(|(_, _, tms)| *tms < cutoff).count()
                }
                None => 0,
            };
            let entries_cap_remove = match req.max_entries {
                Some(max) => n.saturating_sub(max as usize),
                None => 0,
            };
            let bytes_cap_remove = match req.max_bytes {
                Some(max) => {
                    let total: i64 = rows.iter().map(|(_, len, _)| *len).sum();
                    let mut over = (total as u64).saturating_sub(max);
                    let mut cnt = 0usize;
                    for (_, len, _) in &rows {
                        if over == 0 {
                            break;
                        }
                        over = over.saturating_sub(*len as u64);
                        cnt += 1;
                    }
                    cnt
                }
                None => 0,
            };
            let desired =
                age_remove.max(entries_cap_remove).max(bytes_cap_remove);
            let actual = desired.min(below_pin);
            let capacity_pinned =
                entries_cap_remove.max(bytes_cap_remove) > below_pin;

            let (removed_bytes, highest_removed_seq) = if actual > 0 {
                let rb: i64 =
                    rows.iter().take(actual).map(|(_, len, _)| *len).sum();
                (rb as u64, Some(rows[actual - 1].0 as u64))
            } else {
                (0, None)
            };
            if let Some(h) = highest_removed_seq {
                tx.execute(
                    "DELETE FROM df_log WHERE ns=?1 AND key=?2 AND seq<=?3",
                    params![ns, key, h as i64],
                )?;
                tx.execute(
                    "UPDATE df_log_meta SET min_valid_from_seq=MAX(min_valid_from_seq, ?3)
                     WHERE ns=?1 AND key=?2",
                    params![ns, key, h as i64],
                )?;
            }
            let (mvfs, head): (i64, i64) = tx.query_row(
                "SELECT min_valid_from_seq, head_seq FROM df_log_meta WHERE ns=?1 AND key=?2",
                params![ns, key],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            let oldest: Option<i64> = tx.query_row(
                "SELECT MIN(seq) FROM df_log WHERE ns=?1 AND key=?2",
                params![ns, key],
                |r| r.get::<_, Option<i64>>(0),
            )?;
            // Test hook: fail after the delete + horizon update, before commit.
            // Dropping `tx` here rolls back BOTH.
            if fail_flag.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(anyhow!(
                    "injected truncate failure after delete, before commit"
                ));
            }
            tx.commit()?;
            Ok(LogTruncateOutcome {
                removed: actual,
                removed_bytes,
                oldest_seq: oldest.map(|s| s as u64),
                highest_removed_seq,
                min_valid_from_seq: mvfs as u64,
                head_seq: head as u64,
                capacity_pinned,
            })
        })
    }

    async fn log_stream_meta(
        &self,
        ns: &str,
        key: &str,
    ) -> Result<LogStreamMeta> {
        let ns = ns.to_string();
        let key = key.to_string();
        db!(self, move |conn: &Connection| {
            let tx = write_tx(conn)?;
            ensure_log_meta(&tx, &ns, &key)?;
            let (mvfs, head): (i64, i64) = tx.query_row(
                "SELECT min_valid_from_seq, head_seq FROM df_log_meta WHERE ns=?1 AND key=?2",
                params![ns, key],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            let oldest: Option<i64> = tx.query_row(
                "SELECT MIN(seq) FROM df_log WHERE ns=?1 AND key=?2",
                params![ns, key],
                |r| r.get::<_, Option<i64>>(0),
            )?;
            let len: i64 = tx.query_row(
                "SELECT COUNT(*) FROM df_log WHERE ns=?1 AND key=?2",
                params![ns, key],
                |r| r.get(0),
            )?;
            tx.commit()?;
            Ok(LogStreamMeta {
                min_valid_from_seq: mvfs as u64,
                oldest_seq: oldest.map(|s| s as u64),
                head_seq: head as u64,
                len: len as u64,
            })
        })
    }

    async fn log_read_meta_since(
        &self,
        ns: &str,
        key: &str,
        since_seq: u64,
        limit: usize,
    ) -> Result<Vec<LogEntryMeta>> {
        let ns = ns.to_string();
        let key = key.to_string();
        db!(self, move |conn: &Connection| {
            let mut stmt = conn.prepare_cached(
                "SELECT seq, COALESCE(ts_ms, ts*1000), capture_id, content_hash, val
                 FROM df_log WHERE ns=?1 AND key=?2 AND seq>?3
                 ORDER BY seq ASC LIMIT ?4",
            )?;
            let rows = stmt.query_map(
                params![ns, key, since_seq as i64, limit as i64],
                |r| {
                    Ok(LogEntryMeta {
                        seq: r.get::<_, i64>(0)? as u64,
                        stored_at_ms: r.get(1)?,
                        capture_id: r.get(2)?,
                        content_hash: r.get(3)?,
                        value: r.get(4)?,
                    })
                },
            )?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
                .map_err(Into::into)
        })
    }

    async fn slot_upsert(
        &self,
        ns: &str,
        key: &str,
        state: &[u8],
    ) -> Result<u64> {
        let ns = ns.to_string();
        let key = key.to_string();
        let state = state.to_vec();
        db!(self, move |conn: &Connection| {
            conn.execute(
                "INSERT INTO df_slot(ns, key, version, state, updated_at)
                 VALUES(?1, ?2, 1, ?3, ?4)
                 ON CONFLICT(ns, key) DO UPDATE SET
                   version=df_slot.version+1, state=excluded.state, updated_at=excluded.updated_at",
                params![ns, key, state, now_secs()],
            )?;
            let v: i64 = conn.query_row(
                "SELECT version FROM df_slot WHERE ns=?1 AND key=?2",
                params![ns, key],
                |r| r.get(0),
            )?;
            Ok(v as u64)
        })
    }

    async fn slot_get(
        &self,
        ns: &str,
        key: &str,
    ) -> Result<Option<(u64, Vec<u8>)>> {
        let ns = ns.to_string();
        let key = key.to_string();
        db!(self, move |conn: &Connection| {
            conn.query_row(
                "SELECT version, state FROM df_slot WHERE ns=?1 AND key=?2",
                params![ns, key],
                |r| Ok((r.get::<_, i64>(0)? as u64, r.get(1)?)),
            )
            .optional()
            .map_err(Into::into)
        })
    }

    async fn slot_cas(
        &self,
        ns: &str,
        key: &str,
        expected_version: u64,
        state: &[u8],
    ) -> Result<bool> {
        let ns = ns.to_string();
        let key = key.to_string();
        let state = state.to_vec();
        db!(self, move |conn: &Connection| {
            let n = conn.execute(
                "UPDATE df_slot SET state=?1, version=version+1, updated_at=?2
                 WHERE ns=?3 AND key=?4 AND version=?5",
                params![state, now_secs(), ns, key, expected_version as i64],
            )?;
            Ok(n == 1)
        })
    }

    async fn slot_create(
        &self,
        ns: &str,
        key: &str,
        state: &[u8],
    ) -> Result<Option<u64>> {
        let ns = ns.to_string();
        let key = key.to_string();
        let state = state.to_vec();
        db!(self, move |conn: &Connection| {
            let n = conn.execute(
                "INSERT INTO df_slot(ns, key, version, state, updated_at)
                 VALUES(?1, ?2, 1, ?3, ?4)
                 ON CONFLICT(ns, key) DO NOTHING",
                params![ns, key, state, now_secs()],
            )?;
            Ok(if n == 1 { Some(1u64) } else { None })
        })
    }

    async fn slot_delete(&self, ns: &str, key: &str) -> Result<bool> {
        let ns = ns.to_string();
        let key = key.to_string();
        db!(self, move |conn: &Connection| {
            Ok(conn.execute(
                "DELETE FROM df_slot WHERE ns=?1 AND key=?2",
                params![ns, key],
            )? > 0)
        })
    }

    async fn slot_list(
        &self,
        ns: &str,
        prefix: Option<&str>,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<crate::SlotPage> {
        let prefix_norm = prefix.unwrap_or("");
        let after = match cursor {
            Some(c) => Some(crate::decode_slot_cursor(c, ns, prefix_norm)?),
            None => None,
        };
        let eff = limit.min(crate::SLOT_LIST_MAX_LIMIT);
        if eff == 0 {
            return Ok(crate::SlotPage {
                records: Vec::new(),
                next_cursor: None,
            });
        }
        let ns_owned = ns.to_string();
        // Inclusive lower / exclusive upper bounds for "starts with prefix"; empty
        // prefix means no prefix bounds (NULL).
        let (lower, upper) = if prefix_norm.is_empty() {
            (None, None)
        } else {
            (
                Some(prefix_norm.to_string()),
                crate::prefix_successor(prefix_norm),
            )
        };
        let ns_for_cursor = ns.to_string();
        let prefix_for_cursor = prefix_norm.to_string();
        let ns = ns_owned;
        // Comparison uses SQLite's default BINARY collation (case-sensitive,
        // byte-wise), matching the in-memory `starts_with`/`>` semantics.
        db!(self, move |conn: &Connection| {
            use rusqlite::types::Value as V;
            let mut stmt = conn.prepare(&slot_list_sql(
                lower.is_some(),
                upper.is_some(),
                after.is_some(),
            ))?;
            let mut args = vec![V::Text(ns.clone())];
            args.extend(
                [lower, upper, after].into_iter().flatten().map(V::Text),
            );
            args.push(V::Integer((eff as i64) + 1));
            let rows =
                stmt.query_map(rusqlite::params_from_iter(args), |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, i64>(1)? as u64,
                        r.get::<_, Vec<u8>>(2)?,
                    ))
                })?;
            let mut all: Vec<(String, u64, Vec<u8>)> = Vec::new();
            for row in rows {
                all.push(row?);
            }
            let has_more = all.len() > eff;
            all.truncate(eff);
            let next_cursor = if has_more {
                all.last().map(|(k, _, _)| {
                    crate::encode_slot_cursor(
                        &ns_for_cursor,
                        &prefix_for_cursor,
                        k,
                    )
                })
            } else {
                None
            };
            let records = all
                .into_iter()
                .map(|(key, version, value)| crate::SlotRecord {
                    key,
                    version,
                    value,
                })
                .collect();
            Ok(crate::SlotPage {
                records,
                next_cursor,
            })
        })
    }

    async fn queue_push(
        &self,
        ns: &str,
        key: &str,
        value: &[u8],
    ) -> Result<u64> {
        let ns = ns.to_string();
        let key = key.to_string();
        let value = value.to_vec();
        db!(self, move |conn: &Connection| {
            conn.execute(
                "INSERT INTO df_queue(ns, key, val, ts) VALUES(?1, ?2, ?3, ?4)",
                params![ns, key, value, now_secs()],
            )?;
            Ok(conn.last_insert_rowid() as u64)
        })
    }

    async fn queue_peek(
        &self,
        ns: &str,
        key: &str,
        limit: usize,
    ) -> Result<Vec<(u64, Vec<u8>)>> {
        let ns = ns.to_string();
        let key = key.to_string();
        db!(self, move |conn: &Connection| {
            let mut stmt = conn.prepare(
                "SELECT id, val FROM df_queue WHERE ns=?1 AND key=?2 ORDER BY id ASC LIMIT ?3",
            )?;
            let rows = stmt.query_map(params![ns, key, limit as i64], |r| {
                Ok((r.get::<_, i64>(0)? as u64, r.get(1)?))
            })?;
            rows.map(|r| r.map_err(Into::into)).collect()
        })
    }

    async fn queue_ack(
        &self,
        ns: &str,
        key: &str,
        up_to_id: u64,
    ) -> Result<usize> {
        let ns = ns.to_string();
        let key = key.to_string();
        db!(self, move |conn: &Connection| {
            Ok(conn.execute(
                "DELETE FROM df_queue WHERE ns=?1 AND key=?2 AND id<=?3",
                params![ns, key, i64::try_from(up_to_id).unwrap_or(i64::MAX)],
            )?)
        })
    }

    async fn queue_len(&self, ns: &str, key: &str) -> Result<u64> {
        let ns = ns.to_string();
        let key = key.to_string();
        db!(self, move |conn: &Connection| {
            let n: i64 = conn.query_row(
                "SELECT COUNT(*) FROM df_queue WHERE ns=?1 AND key=?2",
                params![ns, key],
                |r| r.get(0),
            )?;
            Ok(n as u64)
        })
    }

    async fn queue_drop_oldest(
        &self,
        ns: &str,
        key: &str,
        count: usize,
    ) -> Result<usize> {
        let ns = ns.to_string();
        let key = key.to_string();
        db!(self, move |conn: &Connection| {
            Ok(conn.execute(
                "DELETE FROM df_queue WHERE rowid IN (
                   SELECT rowid FROM df_queue WHERE ns=?1 AND key=?2
                   ORDER BY id ASC LIMIT ?3
                 )",
                params![ns, key, count as i64],
            )?)
        })
    }
}

fn query_log(
    conn: &Connection,
    ns: &str,
    key: &str,
    since_seq: Option<u64>,
) -> Result<Vec<(u64, Vec<u8>)>> {
    let entries = if let Some(since) = since_seq {
        let mut stmt = conn.prepare_cached(
            "SELECT seq, val FROM df_log WHERE ns=?1 AND key=?2 AND seq>?3 ORDER BY seq ASC",
        )?;
        stmt.query_map(params![ns, key, since as i64], |r| {
            Ok((r.get::<_, i64>(0)? as u64, r.get(1)?))
        })?
        .map(|r| r.map_err(Into::into))
        .collect::<Result<Vec<_>>>()?
    } else {
        let mut stmt = conn.prepare_cached(
            "SELECT seq, val FROM df_log WHERE ns=?1 AND key=?2 ORDER BY seq ASC",
        )?;
        stmt.query_map(params![ns, key], |r| {
            Ok((r.get::<_, i64>(0)? as u64, r.get(1)?))
        })?
        .map(|r| r.map_err(Into::into))
        .collect::<Result<Vec<_>>>()?
    };
    Ok(entries)
}

#[cfg(test)]
mod tests {
    /// Network and cluster filesystems are recognised; local ones are not.
    #[test]
    fn network_filesystems_are_recognised() {
        assert_eq!(super::network_filesystem(0x6969), Some("nfs"));
        assert_eq!(super::network_filesystem(0xff53_4d42), Some("cifs"));
        assert_eq!(super::network_filesystem(0x6573_5546), Some("fuse"));
        for local in [0xef53_i64, 0x5846_5342, 0x9123_683e, 0x0102_1994] {
            assert_eq!(super::network_filesystem(local), None, "{local:#x}");
        }
    }

    /// A store on a local disk uses a lock file next to the database.
    #[test]
    fn a_local_store_gate_uses_a_lock_file() {
        let dir = std::env::temp_dir()
            .join(format!("gate_lock_{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = dir.join("store.db");
        std::fs::write(&db, b"").unwrap();
        assert_eq!(
            super::SqliteStorageBackend::liveness_at(&db),
            crate::GateLiveness::Lock(dir.join("store.db.gate"))
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    use super::*;

    #[tokio::test]
    async fn a_store_opens_with_the_default_cache() {
        let store = TempStore::new("df_cache_default");
        let be = SqliteStorageBackend::open(&store.path).unwrap();
        assert_eq!(be.cache_bytes().unwrap(), DEFAULT_CACHE_BYTES);
    }

    #[tokio::test]
    async fn a_store_opens_with_its_cache_bound_and_refuses_one_out_of_range() {
        let store = TempStore::new("df_cache_bound");
        let path = store.path.clone();
        let be = SqliteStorageBackend::open_with(
            &path,
            SqliteOptions {
                cache_bytes: 300 * MIB,
            },
        )
        .unwrap();
        assert_eq!(be.cache_bytes().unwrap(), 300 * MIB);
        drop(be);
        for bad in [CACHE_BYTES_MIN - 1, CACHE_BYTES_MAX + 1] {
            let Err(err) = SqliteStorageBackend::open_with(
                &path,
                SqliteOptions { cache_bytes: bad },
            ) else {
                panic!("a cache of {bad} bytes must be refused");
            };
            assert!(format!("{err:#}").contains("page cache"), "{err:#}");
        }
    }
    use crate::LogTruncateRequest;

    fn be() -> Arc<dyn StorageBackend> {
        SqliteStorageBackend::in_memory().unwrap()
    }

    /// A store file in a fresh temporary directory. The directory, with
    /// the WAL and shared-memory files, is removed when the guard is
    /// dropped, also when the test panics.
    struct TempStore {
        dir: std::path::PathBuf,
        path: std::path::PathBuf,
    }

    impl TempStore {
        fn new(prefix: &str) -> Self {
            let dir = std::env::temp_dir()
                .join(format!("{prefix}_{}", uuid::Uuid::new_v4().simple()));
            std::fs::create_dir_all(&dir).unwrap();
            let path = dir.join("store.db");
            Self { dir, path }
        }
    }

    impl Drop for TempStore {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    /// Connections to one store file open and close at the same time
    /// without a deadlock. The backend and its WAL checkpointer each hold a
    /// connection to the file, and both close when the store is dropped
    /// (at every shutdown). SQLite 3.51.1 could deadlock there: a close took
    /// the unix VFS global mutex then the file's lock mutex, while a lock
    /// call on another connection took them in the other order. The process
    /// then hung at exit with no CPU use.
    #[test]
    fn connections_to_one_store_close_at_once_without_a_deadlock() {
        let store = TempStore::new("close_race");
        let path = store.path.clone();
        {
            let rt = tokio::runtime::Runtime::new().unwrap();
            let _enter = rt.enter();
            let be = SqliteStorageBackend::open(&path).unwrap();
            rt.block_on(be.kv_put("ns", "k", b"v")).unwrap();
        }
        let run_for = Duration::from_secs(3);
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        for _ in 0..4 {
            let path = path.clone();
            let done_tx = done_tx.clone();
            std::thread::spawn(move || {
                let started = std::time::Instant::now();
                let mut rounds = 0u64;
                while started.elapsed() < run_for {
                    let conn = Connection::open(&path).unwrap();
                    let _: i64 = conn
                        .query_row("SELECT count(*) FROM df_kv", [], |r| {
                            r.get(0)
                        })
                        .unwrap();
                    drop(conn);
                    rounds += 1;
                }
                let _ = done_tx.send(rounds);
            });
        }
        drop(done_tx);
        let mut rounds = 0;
        for _ in 0..4 {
            rounds += done_rx
                .recv_timeout(run_for + Duration::from_secs(30))
                .expect("a connection close deadlocked");
        }
        assert!(rounds > 100, "only {rounds} open/close rounds ran");
    }

    /// A commit reaches the database file within about a second without a
    /// later commit: the background checkpointer copies the WAL, so a WAL
    /// below the inline threshold does not wait for one.
    #[tokio::test]
    async fn a_commit_reaches_the_database_file_without_another_commit() {
        let store = TempStore::new("sqlite_ckpt");
        let path = store.path.clone();
        let be = SqliteStorageBackend::open(&path).unwrap();
        let before = std::fs::metadata(&path).unwrap().len();
        // About 64 pages, far below SQLite's 1,000-page inline threshold.
        for i in 0..64 {
            be.kv_put("t", &format!("k{i}"), &[7u8; 4096])
                .await
                .unwrap();
        }
        let deadline =
            std::time::Instant::now() + std::time::Duration::from_secs(3);
        loop {
            let now = std::fs::metadata(&path).unwrap().len();
            if now >= before + 64 * 4096 {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the database file stayed at {now} bytes (was {before}): \
                 the WAL was not checkpointed"
            );
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }

    /// Under continuous commits the WAL starts over before it reaches its
    /// bound: a commit never finds every frame copied, so without a
    /// restart the WAL fills past the bound and checkpoints inline. How far
    /// past the restart point it grows depends on the disk, so only the
    /// bound is asserted.
    #[tokio::test]
    async fn the_wal_starts_over_under_continuous_commits() {
        let store = TempStore::new("sqlite_ckpt");
        let path = store.path.clone();
        let be = SqliteStorageBackend::open(&path).unwrap();
        let wal_path = path.with_extension("db-wal");
        let bound = (WAL_HARD_PAGES * 4096) as u64;
        let mut largest = 0;
        // 160 MiB at about 20 MiB/s, past the 64 MiB bound.
        for i in 0..800 {
            be.kv_put("t", &format!("k{i}"), &[7u8; 200 * 1024])
                .await
                .unwrap();
            largest = largest.max(std::fs::metadata(&wal_path).unwrap().len());
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(
            largest < bound,
            "the WAL grew to {largest} bytes, past its {bound}-byte bound: \
             it did not start over"
        );
    }

    /// With the background checkpointer stopped, commits still checkpoint
    /// inline past the WAL bound: the WAL stays bounded.
    #[tokio::test]
    async fn the_wal_stays_bounded_without_the_checkpointer() {
        let store = TempStore::new("sqlite_ckpt");
        let path = store.path.clone();
        let be = SqliteStorageBackend::open(&path).unwrap();
        be.checkpointer_stop.store(true, Ordering::Relaxed);
        tokio::time::sleep(CHECKPOINT_EVERY * 2).await;
        // 120 MiB of commits, well past the 64 MiB bound.
        for i in 0..600 {
            be.kv_put("t", &format!("k{i}"), &[7u8; 200 * 1024])
                .await
                .unwrap();
        }
        let wal = std::fs::metadata(path.with_extension("db-wal"))
            .unwrap()
            .len();
        assert!(
            wal <= 72 * 1024 * 1024,
            "the WAL grew to {wal} bytes past its bound"
        );
    }

    #[tokio::test]
    async fn idempotency() {
        crate::log_contract_suite::idempotency(be(), "journal").await;
    }
    #[tokio::test]
    async fn conflict_rejected() {
        crate::log_contract_suite::conflict_rejected(be(), "journal").await;
    }
    #[tokio::test]
    async fn horizon_with_global_gaps() {
        crate::log_contract_suite::horizon_with_global_gaps(be(), "journal")
            .await;
    }
    #[tokio::test]
    async fn pin_invariant() {
        crate::log_contract_suite::pin_invariant(be(), "journal").await;
    }
    #[tokio::test]
    async fn empty_vs_truncated() {
        crate::log_contract_suite::empty_vs_truncated(be(), "journal").await;
    }
    #[tokio::test]
    async fn concurrent_appends() {
        crate::log_contract_suite::concurrent_appends(be(), "journal").await;
        crate::log_contract_suite::ns_max_seq_scoped(be(), "nsmax").await;
    }

    /// Every prefix/cursor shape of `kv_list` and `slot_list` is a bounded
    /// range on the `(ns, key)` primary key: no table scan, and every present
    /// bound is part of the index search.
    #[tokio::test]
    async fn prefix_listings_are_primary_key_ranges() {
        let be = SqliteStorageBackend::in_memory().unwrap();
        let conn = be.conn.lock().unwrap();
        let plan = |sql: &str, n: usize| -> String {
            let placeholders: Vec<rusqlite::types::Value> = (0..n)
                .map(|_| rusqlite::types::Value::Text("x".into()))
                .collect();
            let mut stmt =
                conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
            let rows = stmt
                .query_map(rusqlite::params_from_iter(placeholders), |r| {
                    r.get::<_, String>(3)
                })
                .unwrap();
            rows.map(|r| r.unwrap()).collect::<Vec<_>>().join(" | ")
        };
        let mut cases = vec![
            (kv_list_prefix_sql(true).to_string(), 4, "key>? AND key<?"),
            (kv_list_prefix_sql(false).to_string(), 3, "key>?"),
        ];
        for (l, u, a) in [
            (true, true, false),
            (true, true, true),
            (true, false, false),
            (false, false, true),
            (true, false, true),
        ] {
            let n = 2 + [l, u, a].iter().filter(|b| **b).count();
            let want = match (l || a, u) {
                (true, true) => "key>? AND key<?",
                (true, false) => "key>?",
                (false, _) => "key<?",
            };
            cases.push((slot_list_sql(l, u, a), n, want));
        }
        for (sql, n, want) in cases {
            let p = plan(&sql, n);
            assert!(!p.contains("SCAN"), "table scan: {p}\n{sql}");
            assert!(
                p.contains("PRIMARY KEY") || p.contains("sqlite_autoindex"),
                "not the (ns, key) index: {p}"
            );
            assert!(
                p.contains(&format!("ns=? AND {want}")),
                "bounds not in the index search: {p}\n{sql}"
            );
        }
    }

    #[tokio::test]
    async fn kv_list_prefix_is_literal() {
        crate::kv_list_contract_suite::literal_prefix(be(), "kvp").await;
    }

    // slot_list contract suite.
    #[tokio::test]
    async fn slot_list_namespace_isolation() {
        crate::slot_list_contract_suite::namespace_isolation(be(), "slots")
            .await;
    }
    #[tokio::test]
    async fn slot_list_prefix_correctness() {
        crate::slot_list_contract_suite::prefix_correctness(be(), "slots")
            .await;
    }
    #[tokio::test]
    async fn slot_list_pagination_without_duplicates() {
        crate::slot_list_contract_suite::pagination_without_duplicates(
            be(),
            "slots",
        )
        .await;
    }
    #[tokio::test]
    async fn slot_list_concurrent_mutation_tolerance() {
        crate::slot_list_contract_suite::concurrent_mutation_tolerance(
            be(),
            "slots",
        )
        .await;
    }
    #[tokio::test]
    async fn slot_list_malformed_cursor_rejected() {
        crate::slot_list_contract_suite::malformed_cursor_rejected(
            be(),
            "slots",
        )
        .await;
    }
    #[tokio::test]
    async fn slot_list_zero_limit_is_empty() {
        crate::slot_list_contract_suite::zero_limit_is_empty(be(), "slots")
            .await;
    }
    #[tokio::test]
    async fn slot_list_unicode_ordering() {
        crate::slot_list_contract_suite::unicode_ordering_and_pagination(
            be(),
            "slots",
        )
        .await;
    }
    #[tokio::test]
    async fn slot_list_prefix_utf8_length_boundary() {
        crate::slot_list_contract_suite::prefix_across_utf8_length_boundary(
            be(),
            "slots",
        )
        .await;
    }
    #[tokio::test]
    async fn slot_list_cursor_validation() {
        crate::slot_list_contract_suite::cursor_validation(be(), "slots").await;
    }

    /// A failure after the delete + horizon update but before commit rolls BOTH
    /// back: neither the deletion nor the horizon advancement is durable alone.
    #[tokio::test]
    async fn truncate_rollback_is_atomic() {
        let be = SqliteStorageBackend::in_memory().unwrap();
        let s1 = be
            .log_append_if_absent("journal", "s", "c1", b"a")
            .await
            .unwrap()
            .seq;
        be.log_append_if_absent("journal", "s", "c2", b"b")
            .await
            .unwrap();
        be.log_append_if_absent("journal", "s", "c3", b"c")
            .await
            .unwrap();

        be.set_fail_truncate_after_delete(true);
        let err = be
            .log_truncate(
                "journal",
                "s",
                LogTruncateRequest {
                    older_than_ms: Some(i64::MAX),
                    pin_seq: u64::MAX,
                    max_entries: Some(0),
                    max_bytes: None,
                },
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("injected"), "got: {err}");
        be.set_fail_truncate_after_delete(false);

        // Deletion rolled back.
        assert_eq!(be.log_since("journal", "s", 0).await.unwrap().len(), 3);
        // Horizon advancement rolled back.
        let meta = be.log_stream_meta("journal", "s").await.unwrap();
        assert_eq!(meta.min_valid_from_seq, 0);
        assert_eq!(meta.oldest_seq, Some(s1));

        // A subsequent real truncate commits normally.
        let out = be
            .log_truncate(
                "journal",
                "s",
                LogTruncateRequest {
                    older_than_ms: Some(i64::MAX),
                    pin_seq: u64::MAX,
                    max_entries: Some(0),
                    max_bytes: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(out.removed, 3);
    }

    /// An existing stream's metadata row is left exactly as it is; a new
    /// stream's starts at its current maximum sequence.
    #[test]
    fn ensuring_log_meta_keeps_an_existing_row_and_initializes_a_new_one() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        migrate_df_log_columns(&conn).unwrap();
        for _ in 0..3 {
            conn.execute(
                "INSERT INTO df_log(ns, key, val) VALUES('n', 'k', x'00')",
                [],
            )
            .unwrap();
        }
        ensure_log_meta(&conn, "n", "k").unwrap();
        let row = |c: &Connection| -> (i64, i64) {
            c.query_row(
                "SELECT min_valid_from_seq, head_seq FROM df_log_meta
                 WHERE ns='n' AND key='k'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap()
        };
        assert_eq!(row(&conn), (0, 3), "a new row starts at the maximum");
        conn.execute(
            "UPDATE df_log_meta SET min_valid_from_seq=2, head_seq=9",
            [],
        )
        .unwrap();
        ensure_log_meta(&conn, "n", "k").unwrap();
        assert_eq!(row(&conn), (2, 9), "an existing row is untouched");
    }

    /// A transaction that reads, then writes, waits for another connection's
    /// write lock (the checkpointer's WAL restart holds it) instead of
    /// failing at once: SQLite does not wait on behalf of a transaction that
    /// already read.
    #[tokio::test]
    async fn a_read_then_write_waits_for_another_connections_write_lock() {
        let store = TempStore::new("df_busy");
        let path = store.path.clone();
        let be = SqliteStorageBackend::open(&path).unwrap();
        let other = Connection::open(&path).unwrap();
        other.execute_batch("BEGIN IMMEDIATE").unwrap();
        let release = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(300));
            other.execute_batch("COMMIT").unwrap();
        });
        // No meta row yet: reading the stream's meta creates it.
        let meta = be.log_stream_meta("journal", "fresh").await;
        release.join().unwrap();
        drop(be);
        let meta = meta.unwrap();
        assert_eq!((meta.head_seq, meta.len), (0, 0));
    }

    /// An old-format df_log (no replay columns, no metadata, no capture index) with
    /// existing data opens through the new backend: startup succeeds, data is
    /// preserved, and the new APIs work.
    #[tokio::test]
    async fn migrates_old_schema_and_preserves_data() {
        let store = TempStore::new("df_migrate");
        let path = store.path.clone();
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(
                "CREATE TABLE df_log (
                     seq INTEGER PRIMARY KEY AUTOINCREMENT,
                     ns  TEXT NOT NULL, key TEXT NOT NULL, val BLOB NOT NULL,
                     ts  INTEGER NOT NULL DEFAULT (unixepoch()));
                 CREATE INDEX df_log_ns_key_seq ON df_log(ns, key, seq);",
            )
            .unwrap();
            conn.execute(
                "INSERT INTO df_log(ns, key, val) VALUES('journal', 's', ?1)",
                params![b"old-1".to_vec()],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO df_log(ns, key, val) VALUES('journal', 's', ?1)",
                params![b"old-2".to_vec()],
            )
            .unwrap();
        }

        // Opening runs the additive migration; startup must not fail.
        let be = SqliteStorageBackend::open(&path).unwrap();

        // Old data preserved.
        let entries = be.log_since("journal", "s", 0).await.unwrap();
        assert_eq!(
            entries.iter().map(|(_, v)| v.clone()).collect::<Vec<_>>(),
            vec![b"old-1".to_vec(), b"old-2".to_vec()],
        );
        // Metadata lazily initialized from the existing max sequence.
        let meta = be.log_stream_meta("journal", "s").await.unwrap();
        assert_eq!(meta.head_seq, entries.last().unwrap().0);
        assert_eq!(meta.min_valid_from_seq, 0);
        assert_eq!(meta.len, 2);
        // New APIs work post-migration.
        let ins = be
            .log_append_if_absent("journal", "s", "cap-new", b"new")
            .await
            .unwrap();
        assert_eq!(ins.status, AppendStatus::Inserted);
        let again = be
            .log_append_if_absent("journal", "s", "cap-new", b"new")
            .await
            .unwrap();
        assert_eq!(again.status, AppendStatus::AlreadyPresent);
        assert_eq!(ins.seq, again.seq);

        drop(be);
    }

    /// Cached statements carry nothing from one batch to the next: on the
    /// one connection, committed, conflicting, failed-midway and ambiguous
    /// (acknowledgement lost) batches alternate, each binding different
    /// keys and values, and afterwards every stream and key holds exactly
    /// what its own committed batch wrote (and the failed ones nothing).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cached_statements_carry_nothing_between_batches() {
        use crate::{
            AtomicBatch, BatchFault, BatchFaults, BatchOp, BatchOutcome,
            BatchValue, CommitResult, Precondition, commit_atomic,
        };
        let b = SqliteStorageBackend::in_memory().unwrap();
        let batch = |k: usize, tag: u8| AtomicBatch {
            preconditions: vec![Precondition::LogHead {
                ns: "n".into(),
                key: format!("k{k}"),
                seq: 0,
            }],
            ops: vec![
                BatchOp::LogAppendIfAbsent {
                    ns: "n".into(),
                    key: format!("k{k}"),
                    capture_id: format!("c{k}"),
                    value: vec![tag; 3 + k % 7],
                },
                BatchOp::KvPut {
                    ns: "kv".into(),
                    key: format!("k{k}"),
                    value: BatchValue::Bytes(vec![tag; 1 + k % 5]),
                },
            ],
        };
        for k in 0..20usize {
            let tag = k as u8 + 1;
            assert!(matches!(
                b.apply_batch(&batch(k, tag)).await.unwrap(),
                BatchOutcome::Committed { .. }
            ));
            assert!(matches!(
                b.apply_batch(&batch(k, 0xEE)).await.unwrap(),
                BatchOutcome::Conflict { .. }
            ));
            b.set_batch_fault(Some(BatchFault::AfterWrites(1)));
            assert!(b.apply_batch(&batch(k + 100, 0xDD)).await.is_err());
            b.set_batch_fault(Some(BatchFault::AfterCommit));
            assert!(matches!(
                commit_atomic(b.as_ref(), &batch(k + 200, 0xCC), 3)
                    .await
                    .unwrap(),
                CommitResult::Committed(_)
            ));
        }
        for k in 0..20usize {
            let tag = k as u8 + 1;
            let log = b.log_list("n", &format!("k{k}")).await.unwrap();
            assert_eq!(log.len(), 1, "k{k}");
            assert_eq!(log[0].1, vec![tag; 3 + k % 7], "k{k}");
            assert_eq!(
                b.kv_get("kv", &format!("k{k}")).await.unwrap(),
                Some(vec![tag; 1 + k % 5]),
                "k{k}"
            );
            let failed = format!("k{}", k + 100);
            assert!(b.log_list("n", &failed).await.unwrap().is_empty());
            assert_eq!(b.kv_get("kv", &failed).await.unwrap(), None);
            let ambiguous = format!("k{}", k + 200);
            let log = b.log_list("n", &ambiguous).await.unwrap();
            assert_eq!(log.len(), 1, "{ambiguous}");
            assert_eq!(log[0].1, vec![0xCC; 3 + (k + 200) % 7]);
        }
    }

    /// The shared atomic-batch conformance suite.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn atomic_batch_conformance() {
        let b = SqliteStorageBackend::in_memory().unwrap();
        crate::atomic_batch_suite::all(b.clone(), b.as_ref(), "batch").await;
    }

    /// The query plan a capture lookup in `ns` gets.
    fn capture_lookup_plan(conn: &Connection, ns: &str) -> String {
        let mut stmt = conn
            .prepare(&format!("EXPLAIN QUERY PLAN {}", capture_lookup_sql(ns)))
            .unwrap();
        let rows = stmt
            .query_map(params![ns, "k", "c"], |r| r.get::<_, String>(3))
            .unwrap();
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
            .join("; ")
    }

    /// A capture lookup reaches its entry through an index keyed by the
    /// capture id in a stream that can grow long (the replay journal: one
    /// entry per commit unit), and through the stream's own entries in a
    /// per-table stream, which stays short.
    #[tokio::test]
    async fn capture_lookups_do_not_scan_long_streams() {
        let b = SqliteStorageBackend::in_memory().unwrap();
        let conn = b.conn.lock().unwrap();
        for ns in ["journal", "dlq", "schemas.v1.activation.barrier"] {
            let plan = capture_lookup_plan(&conn, ns);
            assert!(
                plan.contains("capture_id=?"),
                "{ns}: the lookup must seek by capture id: {plan}"
            );
        }
        for ns in SHORT_CAPTURE_STREAM_NAMESPACES {
            let plan = capture_lookup_plan(&conn, ns);
            assert!(
                plan.contains("df_log_stream (ns=? AND key=?)"),
                "{ns}: the lookup reads the stream's entries: {plan}"
            );
        }
    }

    /// Every capture-identity rule holds in a per-table stream (no unique
    /// index behind it) exactly as in any other stream.
    #[tokio::test]
    async fn per_table_streams_keep_capture_identity() {
        use crate::{AtomicBatch, BatchOp, BatchOutcome};
        let b = SqliteStorageBackend::in_memory().unwrap();
        let op = |ns: &str, idempotent: bool, value: &[u8]| {
            let (ns, key, capture_id, value) =
                (ns.into(), "k".into(), "c".into(), value.to_vec());
            if idempotent {
                BatchOp::LogAppendIdempotent {
                    ns,
                    key,
                    capture_id,
                    value,
                }
            } else {
                BatchOp::LogAppendIfAbsent {
                    ns,
                    key,
                    capture_id,
                    value,
                }
            }
        };
        let batch = |op| AtomicBatch {
            preconditions: vec![],
            ops: vec![op],
        };
        for ns in SHORT_CAPTURE_STREAM_NAMESPACES.iter().chain(&["journal"]) {
            let seq = match b.apply_batch(&batch(op(ns, false, b"v"))).await {
                Ok(BatchOutcome::Committed { seqs, .. }) => seqs[0].unwrap(),
                other => panic!("{ns}: first append: {other:?}"),
            };
            assert!(
                matches!(
                    b.apply_batch(&batch(op(ns, false, b"v"))).await,
                    Ok(BatchOutcome::Conflict { .. })
                ),
                "{ns}: a second if-absent append conflicts"
            );
            match b.apply_batch(&batch(op(ns, true, b"v"))).await {
                Ok(BatchOutcome::Committed { seqs, .. }) => {
                    assert_eq!(seqs[0], Some(seq), "{ns}: idempotent repeat")
                }
                other => panic!("{ns}: idempotent repeat: {other:?}"),
            }
            let err = b
                .apply_batch(&batch(op(ns, true, b"other")))
                .await
                .unwrap_err();
            assert!(
                matches!(
                    err.downcast_ref::<LogError>(),
                    Some(LogError::CaptureIdentityConflict { .. })
                ),
                "{ns}: different bytes: {err:#}"
            );
            let again =
                b.log_append_if_absent(ns, "k", "c", b"v").await.unwrap();
            assert_eq!(
                (again.seq, again.status),
                (seq, AppendStatus::AlreadyPresent),
                "{ns}"
            );
            let err = b
                .log_append_if_absent(ns, "k", "c", b"other")
                .await
                .unwrap_err();
            assert!(
                matches!(
                    err.downcast_ref::<LogError>(),
                    Some(LogError::CaptureIdentityConflict { .. })
                ),
                "{ns}: different bytes: {err:#}"
            );
            assert_eq!(
                b.log_find_capture(ns, "k", "c").await.unwrap(),
                Some((seq, b"v".to_vec())),
                "{ns}"
            );
            assert_eq!(b.log_since(ns, "k", 0).await.unwrap().len(), 1, "{ns}");
        }
    }

    /// The indexes `df_log` carries, by name.
    fn df_log_indexes(conn: &Connection) -> Vec<String> {
        let mut stmt = conn
            .prepare(
                "SELECT name FROM sqlite_master
                 WHERE type='index' AND tbl_name='df_log' ORDER BY name",
            )
            .unwrap();
        let rows = stmt.query_map([], |r| r.get(0)).unwrap();
        rows.collect::<rusqlite::Result<_>>().unwrap()
    }

    /// A store written with the earlier pair of log indexes opens with one
    /// stream index and the scoped capture index, its entries intact and
    /// their capture identities still found.
    #[tokio::test]
    async fn an_earlier_store_moves_to_the_stream_index() {
        let store = TempStore::new("df_stream_index");
        let path = store.path.clone();
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(SCHEMA).unwrap();
            conn.execute_batch(
                "CREATE INDEX IF NOT EXISTS df_log_ns_key_seq ON df_log(ns, key, seq);
                 CREATE UNIQUE INDEX IF NOT EXISTS df_log_capture
                 ON df_log(ns, key, capture_id) WHERE capture_id IS NOT NULL;
                 DROP INDEX IF EXISTS df_log_stream;
                 DROP INDEX IF EXISTS df_log_capture_long;
                 INSERT INTO df_log(ns, key, val, capture_id)
                 VALUES('journal', 's', x'01', 'j1'),
                       ('schemas.v1', 't', x'02', 'reg/1/a');",
            )
            .unwrap();
        }
        let b = SqliteStorageBackend::open(&path).unwrap();
        {
            let conn = b.conn.lock().unwrap();
            assert_eq!(
                df_log_indexes(&conn),
                ["df_log_capture_long", "df_log_stream"]
            );
            assert!(
                !migrate_log_indexes(&conn).unwrap(),
                "a store already moved is not rebuilt at the next open"
            );
        }
        assert_eq!(
            b.log_find_capture("journal", "s", "j1").await.unwrap(),
            Some((1, vec![1]))
        );
        assert_eq!(
            b.log_find_capture("schemas.v1", "t", "reg/1/a")
                .await
                .unwrap(),
            Some((2, vec![2]))
        );
        drop(b);
    }
}
