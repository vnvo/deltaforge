//! Row decoding on worker threads, and a bounded schema cache, change
//! nothing a MariaDB source emits.
//!
//! The same binlog is read several times from the same checkpoint, with
//! rows decoded on the source task (`decode_workers: 0`), with four decode
//! workers, and with a schema cache too small for one table:
//!
//! - every item between two marker transactions is identical, in the same
//!   order: events with their images, checkpoints and event ids,
//!   transaction markers. The workload has 1-row transactions, multi-row
//!   events larger than a decode batch, updates, deletes, NULL values and
//!   rows of three tables in turn;
//! - a row the source cannot decode (an ENUM index 0) stops the inline and
//!   the worker runs the same way: the same items before it, no event of
//!   that row or after it, and the same error.
//!
//! ```bash
//! cargo test -p sources --test mariadb_decode_pool_e2e -- --include-ignored --test-threads=1
//! ```

use std::sync::Arc;
use std::time::{Duration, Instant};

use checkpoints::{CheckpointStore, MemCheckpointStore};
use deltaforge_core::canonical::{CanonicalValue, DbValue};
use deltaforge_core::{Source, SourceItem};
use gate_ownership::GateOwned;
use mysql_async::prelude::Queryable;
use sources::mariadb::source::MariadbSource;
use storage::{ArcStorageBackend, MemoryStorageBackend};
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};
use tokio::time::timeout;

mod test_common;

const ID: &str = "maria_decode";
/// The marker rows: the window compared starts after the first one's
/// transaction and ends before the last one's.
const START: i64 = -1;
const END: i64 = -2;
const TABLES: [&str; 3] = ["t", "u", "w"];

struct Server {
    _c: ContainerAsync<GenericImage>,
    port: u16,
}

impl Server {
    async fn start() -> Self {
        let c = GenericImage::new("mariadb", test_common::mariadb_tag())
            // The init script first runs a temporary server without TCP
            // (`port: 0`) that logs the same readiness line.
            .with_wait_for(WaitFor::message_on_stderr(
                "port: 3306  mariadb.org binary distribution",
            ))
            .with_exposed_port(IntoContainerPort::tcp(3306))
            .with_env_var("MARIADB_ROOT_PASSWORD", "pw")
            .with_cmd([
                "--log-bin=mysql-bin",
                "--binlog-format=ROW",
                "--log-slave-updates",
                "--server-id=7",
            ])
            .gate_owned()
            .start()
            .await
            .expect("start mariadb");
        let port = c.get_host_port_ipv4(3306).await.unwrap();
        let s = Self { _c: c, port };
        let mut ddl = vec!["CREATE DATABASE db".to_string()];
        for t in TABLES {
            ddl.push(format!(
                "CREATE TABLE db.{t} (id BIGINT PRIMARY KEY, v VARCHAR(64), \
                 d DECIMAL(12,2), e ENUM('a','b'))"
            ));
        }
        s.exec(&ddl).await;
        s
    }

    fn dsn(&self) -> String {
        // MariaDB 11.4 serves a self-signed certificate.
        format!("mysql://root:pw@127.0.0.1:{}/?ssl-mode=DISABLED", self.port)
    }

    async fn exec(&self, statements: &[String]) {
        let opts = sources::mysql::connect_opts(&self.dsn()).unwrap();
        let mut c = mysql_async::Conn::new(opts).await.unwrap();
        for s in statements {
            c.query_drop(s.as_str())
                .await
                .unwrap_or_else(|e| panic!("{s}: {e}"));
        }
        c.disconnect().await.unwrap();
    }
}

/// How a run decodes and caches.
#[derive(Clone, Copy, Debug)]
struct Mode {
    workers: usize,
    cache_bytes: Option<u64>,
}

const INLINE: Mode = Mode {
    workers: 0,
    cache_bytes: None,
};
const WORKERS: Mode = Mode {
    workers: 4,
    cache_bytes: None,
};
/// A bound below one table's schema: every table change evicts.
const TINY_CACHE: Mode = Mode {
    workers: 0,
    cache_bytes: Some(1),
};

async fn source(
    s: &Server,
    backend: &ArcStorageBackend,
    mode: Mode,
) -> MariadbSource {
    MariadbSource {
        on_schema_drift: Default::default(),
        id: ID.into(),
        dsn: s.dsn().into(),
        tables: TABLES.iter().map(|t| format!("db.{t}")).collect(),
        tenant: "acme".into(),
        pipeline: "decode".into(),
        registry: test_common::registry_on(backend).await,
        registry_scope: Default::default(),
        backend: Arc::clone(backend),
        type_mapping: deltaforge_core::TypeMapping::V2,
        server_id: 9300,
        limits: Default::default(),
        // Stream only: no snapshot.
        snapshot_cfg: Default::default(),
        snapshot_cohort: Default::default(),
        table_options: Default::default(),
        outbox_tables: Default::default(),
        decode_workers: Some(mode.workers),
        selection_cache_bytes: mode.cache_bytes,
        rotation: None,
    }
}

/// The state each run resumes from: a checkpoint after a first row of each
/// table (so every table's schema is recorded), and the storage that holds
/// the schema history. The storage is shared, as a restarted source shares
/// it.
struct Resume {
    backend: ArcStorageBackend,
    ckpt: Arc<dyn CheckpointStore>,
}

async fn checkpoint_here(s: &Server) -> Resume {
    let backend: ArcStorageBackend = Arc::new(MemoryStorageBackend::new());
    let ckpt: Arc<dyn CheckpointStore> =
        Arc::new(MemCheckpointStore::new().unwrap());
    let src = source(s, &backend, INLINE).await;
    let (tx, mut rx) = test_common::committing_channel(&src, &ckpt, ID, 1024);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;
    timeout(Duration::from_secs(60), handle.ready.wait())
        .await
        .expect("the first run is ready");
    let prime: Vec<String> = TABLES
        .iter()
        .map(|t| format!("INSERT INTO db.{t} (id, v) VALUES (-100, 'prime')"))
        .collect();
    s.exec(&prime).await;
    let mut commits = 0;
    while commits < TABLES.len() {
        let item = timeout(Duration::from_secs(60), rx.recv())
            .await
            .expect("the prime rows arrive")
            .expect("the first run runs");
        commits += usize::from(matches!(item, SourceItem::TxCommit { .. }));
    }
    handle.stop();
    timeout(Duration::from_secs(30), handle.join())
        .await
        .expect("the first run stops")
        .expect("the first run stops cleanly");
    assert!(
        !ckpt.list().await.unwrap().is_empty(),
        "the first run left no checkpoint"
    );
    Resume { backend, ckpt }
}

/// A separate store holding every checkpoint of `from`, so each run starts
/// from the same state and none sees what another one stored.
async fn copy_of(from: &Arc<dyn CheckpointStore>) -> Arc<dyn CheckpointStore> {
    let to: Arc<dyn CheckpointStore> =
        Arc::new(MemCheckpointStore::new().unwrap());
    for key in from.list().await.unwrap() {
        let bytes = from.get_raw(&key).await.unwrap().expect("listed key");
        to.put_raw(&key, &bytes).await.unwrap();
    }
    to
}

/// The `id` of an event's row.
fn id_of(item: &SourceItem) -> Option<i64> {
    let SourceItem::Event(e) = item else {
        return None;
    };
    match e.after.as_ref().or(e.before.as_ref())?.get("id")? {
        CanonicalValue::Db(DbValue::Int { value, .. }) => Some(*value),
        other => panic!("id is not an integer: {other:?}"),
    }
}

/// An item as text without its receive time, the one field that is the
/// wall clock of the run rather than the binlog.
fn comparable(item: &SourceItem) -> String {
    let text = format!("{item:?}");
    let mut out = String::with_capacity(text.len());
    let mut rest = text.as_str();
    while let Some(k) = rest.find("received_at_ms: ") {
        let (head, tail) = rest.split_at(k + "received_at_ms: ".len());
        out.push_str(head);
        out.push('_');
        rest = tail.trim_start_matches(|c: char| c.is_ascii_digit());
    }
    out.push_str(rest);
    out
}

/// What a run emitted: every item from the start marker's transaction
/// commit to the end marker's event (or to the source's end), as text, and
/// the error the source stopped with, if it stopped.
struct Emitted {
    items: Vec<String>,
    ids: Vec<i64>,
    error: Option<String>,
}

/// Run from a copy of `from`'s checkpoint (the same one for each run) until
/// the end marker arrives or the source stops.
async fn read(s: &Server, mode: Mode, from: &Resume) -> Emitted {
    let ckpt = copy_of(&from.ckpt).await;
    let src = source(s, &from.backend, mode).await;
    let (tx, mut rx) = test_common::acked_channel(&src, &ckpt, ID, 1024);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;
    let deadline = Instant::now() + Duration::from_secs(120);
    let (mut started, mut seen_start) = (false, false);
    let mut out = Emitted {
        items: Vec::new(),
        ids: Vec::new(),
        error: None,
    };
    loop {
        let left = deadline
            .checked_duration_since(Instant::now())
            .unwrap_or_else(|| panic!("{mode:?}: no end marker"));
        let Ok(next) = timeout(left, rx.recv()).await else {
            panic!("{mode:?}: no end marker in time")
        };
        let Some(item) = next else { break };
        let id = id_of(&item);
        if !started {
            seen_start |= id == Some(START);
            started = seen_start && matches!(item, SourceItem::TxCommit { .. });
            continue;
        }
        if id == Some(END) {
            handle.stop();
            break;
        }
        out.ids.extend(id);
        out.items.push(comparable(&item));
    }
    match timeout(Duration::from_secs(60), handle.join()).await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => out.error = Some(e.to_string()),
        Err(_) => panic!("{mode:?}: the source did not stop"),
    }
    assert!(
        started,
        "{mode:?}: the start marker never arrived ({:?})",
        out.error
    );
    out
}

fn marker(id: i64) -> String {
    format!("INSERT INTO db.t (id, v) VALUES ({id}, 'marker')")
}

fn assert_same(a: &Emitted, b: &Emitted, what: &str) {
    assert_eq!(a.items.len(), b.items.len(), "{what}: item count");
    for (k, (x, y)) in a.items.iter().zip(&b.items).enumerate() {
        assert_eq!(x, y, "{what}: item {k} differs");
    }
}

/// The same workload decoded inline, by four workers and with a schema
/// cache too small for one table emits the same items in the same order.
#[tokio::test]
#[ignore = "requires docker"]
async fn the_stream_is_the_same_with_decode_workers_and_a_tiny_schema_cache() {
    let s = Server::start().await;
    let ckpt = checkpoint_here(&s).await;

    let mut w = vec![marker(START)];
    // 1-row transactions, the three tables in turn (each one evicts the
    // others from the tiny cache).
    for i in 0..900i64 {
        let t = TABLES[i as usize % TABLES.len()];
        w.push(format!(
            "INSERT INTO db.{t} VALUES ({i}, 'v{i}', {i}.25, 'a')"
        ));
    }
    // One rows event larger than a decode batch, NULLs included.
    let many: Vec<String> = (1_000..1_700)
        .map(|i| {
            if i % 7 == 0 {
                format!("({i}, NULL, NULL, NULL)")
            } else {
                format!("({i}, 'm{i}', -{i}.5, 'b')")
            }
        })
        .collect();
    w.push(format!("INSERT INTO db.t VALUES {}", many.join(", ")));
    // Multi-row update and delete events, then one transaction over all
    // three tables.
    w.push(
        "UPDATE db.t SET v = CONCAT(v, '!'), e = 'b' WHERE id BETWEEN 1000 AND 1399"
            .into(),
    );
    w.push("DELETE FROM db.t WHERE id BETWEEN 1400 AND 1599".into());
    w.push("START TRANSACTION".into());
    for i in 2_000..2_030i64 {
        let t = TABLES[i as usize % TABLES.len()];
        w.push(format!("INSERT INTO db.{t} (id, v) VALUES ({i}, 'txn')"));
    }
    w.push("UPDATE db.u SET d = 1 WHERE id BETWEEN 2000 AND 2029".into());
    w.push("COMMIT".into());
    w.push(marker(END));
    s.exec(&w).await;

    let inline = read(&s, INLINE, &ckpt).await;
    let workers = read(&s, WORKERS, &ckpt).await;
    let tiny = read(&s, TINY_CACHE, &ckpt).await;
    for (run, what) in
        [(&inline, "inline"), (&workers, "workers"), (&tiny, "tiny")]
    {
        assert!(run.error.is_none(), "{what}: {:?}", run.error);
    }
    // Inserts 0..900, 1000..1700 and 2000..2030, 400 updates, 200
    // deletes, 10 updates (the ids of db.u in 2000..2030).
    assert_eq!(inline.ids.len(), 900 + 700 + 30 + 400 + 200 + 10);
    assert_same(&inline, &workers, "workers");
    assert_same(&inline, &tiny, "tiny cache");
}

/// A row that cannot be decoded stops the source the same way inline and
/// with workers: the same items before it, nothing of it or after it, the
/// same error.
#[tokio::test]
#[ignore = "requires docker"]
async fn a_decode_failure_stops_both_the_same_way() {
    let s = Server::start().await;
    let ckpt = checkpoint_here(&s).await;

    const BAD: i64 = 600;
    let mut w = vec![marker(START)];
    for i in 0..300 {
        w.push(format!("INSERT INTO db.t VALUES ({i}, 'v{i}', 0, 'a')"));
    }
    let many: Vec<String> = (300..BAD)
        .map(|i| format!("({i}, 'm{i}', 1, 'b')"))
        .collect();
    w.push(format!("INSERT INTO db.t VALUES {}", many.join(", ")));
    // An invalid ENUM value is stored as index 0 in a permissive session.
    w.push("SET SESSION sql_mode = ''".into());
    w.push(format!("INSERT INTO db.t VALUES ({BAD}, 'bad', 0, 'zzz')"));
    w.push("SET SESSION sql_mode = DEFAULT".into());
    for i in BAD + 1..BAD + 300 {
        w.push(format!(
            "INSERT INTO db.t (id, v, e) VALUES ({i}, 'later', 'a')"
        ));
    }
    w.push(marker(END));
    s.exec(&w).await;

    let inline = read(&s, INLINE, &ckpt).await;
    let workers = read(&s, WORKERS, &ckpt).await;
    let error = inline.error.clone().expect("the inline run stops");
    assert!(error.contains("value_not_decodable"), "{error}");
    assert_eq!(workers.error.as_deref(), Some(error.as_str()));
    assert_eq!(inline.ids, (0..BAD).collect::<Vec<_>>());
    assert_same(&inline, &workers, "workers");
}
