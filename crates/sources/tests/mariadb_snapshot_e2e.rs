//! The MariaDB point-in-time snapshot on a live MariaDB 11.4
//! (docs/specs/mariadb-design.md, section 11): the snapshot and the stream
//! after it lose no row under concurrent writes; a completed snapshot is
//! not taken again; a DDL of a planned table during the copy loses the
//! generation, and the next start replaces it; a resnapshot streams from
//! the sinks' position, and is blocked when the server purged it.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use checkpoints::{CheckpointStore, MemCheckpointStore};
use deltaforge_config::{SnapshotCfg, SnapshotMode, SnapshotStrategy};
use deltaforge_core::{
    Event, Op, Source, SourceError, SourceHandle, SourceItem,
};
use gate_ownership::GateOwned;
use mysql_async::prelude::Queryable;
use sources::mariadb::source::MariadbSource;
use storage::{ArcStorageBackend, MemoryStorageBackend};
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};
use tokio::sync::mpsc::Receiver;
use tokio::time::{Instant, timeout};

mod test_common;

struct Server {
    _c: ContainerAsync<GenericImage>,
    port: u16,
}

impl Server {
    async fn start() -> Self {
        let c = GenericImage::new("mariadb", "11.4")
            // The init script first runs a temporary server without TCP
            // (`port: 0`) that logs the same readiness line.
            .with_wait_for(WaitFor::message_on_stderr(
                "port: 3306  mariadb.org binary distribution",
            ))
            .with_exposed_port(3306.tcp())
            .with_env_var("MARIADB_ROOT_PASSWORD", "pw")
            .with_cmd([
                "--log-bin=mysql-bin",
                "--binlog-format=ROW",
                "--server-id=7",
            ])
            .gate_owned()
            .start()
            .await
            .expect("start mariadb");
        let port = c.get_host_port_ipv4(3306).await.unwrap();
        let s = Self { _c: c, port };
        s.run(&["CREATE DATABASE db"]).await;
        s
    }

    fn dsn(&self) -> String {
        // MariaDB 11.4 serves a self-signed certificate.
        format!("mysql://root:pw@127.0.0.1:{}/?ssl-mode=DISABLED", self.port)
    }

    async fn conn(&self) -> mysql_async::Conn {
        let opts = sources::mysql::connect_opts(&self.dsn()).unwrap();
        mysql_async::Conn::new(opts).await.unwrap()
    }

    async fn run(&self, statements: &[&str]) {
        let mut c = self.conn().await;
        for s in statements {
            c.query_drop(*s).await.unwrap();
        }
        c.disconnect().await.unwrap();
    }

    /// A table of `rows` rows (`id` 1..=rows).
    async fn table(&self, name: &str, rows: usize) {
        let mut c = self.conn().await;
        c.query_drop(format!(
            "CREATE TABLE db.{name}(id INT PRIMARY KEY, s VARCHAR(40))"
        ))
        .await
        .unwrap();
        for chunk in (1..=rows).collect::<Vec<_>>().chunks(500) {
            let values: Vec<String> =
                chunk.iter().map(|i| format!("({i}, 'r{i}')")).collect();
            c.query_drop(format!(
                "INSERT INTO db.{name} VALUES {}",
                values.join(",")
            ))
            .await
            .unwrap();
        }
        c.disconnect().await.unwrap();
    }

    async fn ids(&self, table: &str) -> BTreeSet<i64> {
        let mut c = self.conn().await;
        let ids: Vec<i64> =
            c.query(format!("SELECT id FROM db.{table}")).await.unwrap();
        ids.into_iter().collect()
    }
}

/// One source's state across runs: its storage, registry and checkpoints.
struct Fixture {
    backend: ArcStorageBackend,
    ckpt: Arc<dyn CheckpointStore>,
    tables: Vec<String>,
}

fn point_in_time(mode: SnapshotMode) -> SnapshotCfg {
    SnapshotCfg {
        mode,
        strategy: SnapshotStrategy::PointInTime,
        chunk_size: 25,
        max_parallel_tables: 2,
        ..Default::default()
    }
}

impl Fixture {
    fn new(tables: &[&str]) -> Self {
        test_common::init_test_tracing();
        Self {
            backend: Arc::new(MemoryStorageBackend::new()),
            ckpt: Arc::new(MemCheckpointStore::new().unwrap()),
            tables: tables.iter().map(|t| format!("db.{t}")).collect(),
        }
    }

    async fn source(&self, s: &Server, cfg: SnapshotCfg) -> MariadbSource {
        MariadbSource {
            id: "maria".into(),
            dsn: s.dsn(),
            tables: self.tables.clone(),
            tenant: "acme".into(),
            pipeline: "test".into(),
            registry: test_common::registry_on(&self.backend).await,
            registry_scope: Default::default(),
            backend: Arc::clone(&self.backend),
            type_mapping: deltaforge_core::TypeMapping::V2,
            server_id: 9200,
            limits: Default::default(),
            snapshot_cfg: cfg,
            snapshot_cohort: Default::default(),
        }
    }

    /// Start a run; its items (each boundary committed as a sink would).
    async fn start(
        &self,
        s: &Server,
        cfg: SnapshotCfg,
        cap: usize,
    ) -> (SourceHandle, Receiver<SourceItem>) {
        let src = self.source(s, cfg).await;
        let (tx, rx) =
            test_common::committing_channel(&src, &self.ckpt, &src.id, cap);
        (src.run(tx, Arc::clone(&self.ckpt)).await, rx)
    }

    async fn state(&self) -> Option<(String, u64)> {
        test_common::snapshot_state(&self.backend, "maria").await
    }

    /// Wait for the snapshot state `want` (a generation's completion is
    /// recorded once its terminal is committed).
    async fn wait_state(&self, want: &str) -> u64 {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if let Some((state, generation)) = self.state().await {
                if state == want {
                    return generation;
                }
            }
            assert!(
                Instant::now() < deadline,
                "state {:?}",
                self.state().await
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

fn row_id(e: &Event) -> Option<i64> {
    e.after
        .as_ref()
        .or(e.before.as_ref())
        .map(test_common::row_view)
        .and_then(|v| v.get("id").cloned())
        .and_then(|v| v.as_i64())
}

/// Events until `until` holds for them, or `dur` passes.
async fn collect_until(
    rx: &mut Receiver<SourceItem>,
    dur: Duration,
    until: impl Fn(&[Event]) -> bool,
) -> Vec<Event> {
    let mut events = Vec::new();
    let deadline = Instant::now() + dur;
    while Instant::now() < deadline {
        if let Ok(Some(SourceItem::Event(e))) =
            timeout(Duration::from_millis(100), rx.recv()).await
        {
            events.push(*e);
            if until(&events) {
                return events;
            }
        }
    }
    events
}

fn has(table: &'static str, id: i64) -> impl Fn(&[Event]) -> bool {
    move |e| {
        e.iter()
            .any(|x| x.source.table == table && row_id(x) == Some(id))
    }
}

/// Apply `events` in order to `held`, per table the keys a sink holds.
fn apply(held: &mut BTreeMap<String, BTreeSet<i64>>, events: &[Event]) {
    for e in events {
        let Some(id) = row_id(e) else { continue };
        let keys = held.entry(e.source.table.clone()).or_default();
        match e.op {
            Op::Delete => {
                keys.remove(&id);
            }
            _ => {
                keys.insert(id);
            }
        }
    }
}

fn reads<'a>(events: &'a [Event], table: &str) -> Vec<&'a Event> {
    events
        .iter()
        .filter(|e| e.op == Op::Read && e.source.table == table)
        .collect()
}

async fn stop(handle: SourceHandle) {
    handle.cancel.cancel();
    let _ = timeout(Duration::from_secs(30), handle.join).await;
}

/// The snapshot and the stream after it lose no row while a writer
/// inserts into the table being copied: the sink ends with exactly the
/// source's rows. Snapshot rows are reads of the MariaDB connector with
/// one id per key; the generation completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn the_snapshot_and_the_stream_lose_no_row_under_writes() {
    let s = Server::start().await;
    s.table("t", 2_000).await;
    s.table("u", 300).await;
    let f = Fixture::new(&["t", "u"]);
    let (handle, mut rx) =
        f.start(&s, point_in_time(SnapshotMode::Initial), 64).await;
    let mut writer = s.conn().await;
    let writes = tokio::spawn(async move {
        for i in 5_001..5_300 {
            writer
                .query_drop(format!("INSERT INTO db.t VALUES ({i}, 'w')"))
                .await
                .unwrap();
            if i % 50 == 0 {
                writer
                    .query_drop(format!(
                        "DELETE FROM db.t WHERE id = {}",
                        i - 4_900
                    ))
                    .await
                    .unwrap();
            }
        }
        writer
            .query_drop("INSERT INTO db.t VALUES (9999, 'end')")
            .await
            .unwrap();
    });
    let events =
        collect_until(&mut rx, Duration::from_secs(120), has("t", 9999)).await;
    writes.await.unwrap();

    let mut held = BTreeMap::new();
    apply(&mut held, &events);
    assert_eq!(held["t"], s.ids("t").await, "no lost or extra row of t");
    assert_eq!(held["u"], s.ids("u").await);
    let snap = reads(&events, "t");
    assert!(snap.len() >= 1_900, "{} snapshot rows of t", snap.len());
    assert_eq!(reads(&events, "u").len(), 300);
    let mut ids = BTreeSet::new();
    for e in events.iter().filter(|e| e.op == Op::Read) {
        assert_eq!(e.source.connector, "mariadb");
        assert_eq!(e.source.snapshot.as_deref(), Some("true"));
        assert!(
            ids.insert(e.event_id.unwrap().to_string()),
            "one id per key"
        );
    }
    assert_eq!(f.wait_state("completed").await, 1);
    stop(handle).await;
}

/// A completed snapshot is not taken again: a restart streams from the
/// committed position.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn a_restart_after_completion_streams_without_a_new_snapshot() {
    let s = Server::start().await;
    s.table("t", 50).await;
    let f = Fixture::new(&["t"]);
    let (handle, mut rx) =
        f.start(&s, point_in_time(SnapshotMode::Initial), 64).await;
    let events = collect_until(&mut rx, Duration::from_secs(60), |e| {
        reads(e, "t").len() == 50
    })
    .await;
    assert_eq!(reads(&events, "t").len(), 50);
    f.wait_state("completed").await;
    stop(handle).await;

    s.run(&["INSERT INTO db.t VALUES (51, 'later')"]).await;
    let (handle, mut rx) =
        f.start(&s, point_in_time(SnapshotMode::Initial), 64).await;
    let events =
        collect_until(&mut rx, Duration::from_secs(60), has("t", 51)).await;
    assert!(reads(&events, "t").is_empty(), "no second snapshot");
    assert_eq!(
        events.iter().map(|e| (e.op, row_id(e))).collect::<Vec<_>>(),
        [(Op::Create, Some(51))]
    );
    stop(handle).await;
}

/// An INSTANT ALTER of a planned table the copy has not read yet is read in
/// its new shape by a worker whose snapshot is older (MariaDB does not fail
/// the read): the copy's proof loses the generation, and the next start
/// replaces it with one of the new shape.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn a_ddl_of_a_table_not_copied_yet_loses_the_generation() {
    let s = Server::start().await;
    s.table("a", 400).await;
    s.table("b", 5).await;
    let f = Fixture::new(&["a", "b"]);
    let cfg = SnapshotCfg {
        chunk_size: 1,
        max_parallel_tables: 1,
        ..point_in_time(SnapshotMode::Initial)
    };
    let (handle, mut rx) = f.start(&s, cfg.clone(), 1).await;
    let first = collect_until(&mut rx, Duration::from_secs(60), |e| {
        !reads(e, "a").is_empty()
    })
    .await;
    assert!(!reads(&first, "a").is_empty());
    s.run(&["ALTER TABLE db.b ADD COLUMN c INT DEFAULT 7, ALGORITHM=INSTANT"])
        .await;
    // Drain until the source stops.
    let drain = tokio::spawn(async move { while rx.recv().await.is_some() {} });
    let ended = timeout(Duration::from_secs(120), handle.join)
        .await
        .expect("the source stops")
        .expect("the task ends");
    drain.abort();
    match ended {
        Err(e) => {
            let msg = format!("{e:#}");
            assert!(
                msg.contains("db.b") && msg.contains("while it was copied"),
                "{msg}"
            );
        }
        Ok(()) => panic!("the generation must be lost"),
    }

    let (handle, mut rx) = f.start(&s, cfg, 64).await;
    let events = collect_until(&mut rx, Duration::from_secs(120), |e| {
        reads(e, "b").len() == 5
    })
    .await;
    let b = reads(&events, "b");
    assert_eq!(b.len(), 5);
    let row = test_common::row_view(b[0].after.as_ref().unwrap());
    assert_eq!(row["c"], serde_json::json!(7), "{row}");
    assert_eq!(f.wait_state("completed").await, 2, "the replacement");
    stop(handle).await;
}

/// A resnapshot of a source whose sinks hold a stream position streams
/// from that position after the copy: a row deleted while the source was
/// stopped reaches the sink as a delete.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn a_resnapshot_streams_from_the_sinks_position() {
    let s = Server::start().await;
    s.table("t", 0).await;
    let f = Fixture::new(&["t"]);
    let (handle, mut rx) =
        f.start(&s, point_in_time(SnapshotMode::Never), 64).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    s.run(&["INSERT INTO db.t VALUES (1, 'a'), (2, 'b'), (3, 'c')"])
        .await;
    let events =
        collect_until(&mut rx, Duration::from_secs(60), has("t", 3)).await;
    let mut held = BTreeMap::new();
    apply(&mut held, &events);
    stop(handle).await;

    s.run(&[
        "DELETE FROM db.t WHERE id = 2",
        "INSERT INTO db.t VALUES (4, 'd')",
    ])
    .await;
    let (handle, mut rx) =
        f.start(&s, point_in_time(SnapshotMode::Always), 64).await;
    let events = collect_until(&mut rx, Duration::from_secs(60), |e| {
        e.iter().any(|x| x.op == Op::Delete && row_id(x) == Some(2))
    })
    .await;
    let read: BTreeSet<_> = reads(&events, "t")
        .iter()
        .filter_map(|e| row_id(e))
        .collect();
    assert_eq!(read, BTreeSet::from([1, 3, 4]));
    apply(&mut held, &events);
    assert_eq!(held["t"], s.ids("t").await);
    stop(handle).await;
}

/// A resnapshot whose sinks' position the server purged is blocked before
/// any row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn a_purged_sinks_position_blocks_the_resnapshot() {
    let s = Server::start().await;
    s.table("t", 0).await;
    let f = Fixture::new(&["t"]);
    let (handle, mut rx) =
        f.start(&s, point_in_time(SnapshotMode::Never), 64).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    s.run(&["INSERT INTO db.t VALUES (1, 'a')"]).await;
    collect_until(&mut rx, Duration::from_secs(60), has("t", 1)).await;
    stop(handle).await;

    s.run(&[
        "FLUSH BINARY LOGS",
        "INSERT INTO db.t VALUES (2, 'b')",
        "FLUSH BINARY LOGS",
    ])
    .await;
    // MariaDB keeps the binlog of its last binlog checkpoint until the
    // checkpoint moves: purge until only the newest binlog is left.
    let mut c = s.conn().await;
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let rows: Vec<mysql_async::Row> =
            c.query("SHOW BINARY LOGS").await.unwrap();
        if rows.len() == 1 {
            break;
        }
        assert!(Instant::now() < deadline, "the binlogs are not purged");
        let newest: String = rows.last().cloned().unwrap().take(0).unwrap();
        c.query_drop(format!("PURGE BINARY LOGS TO '{newest}'"))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    c.disconnect().await.unwrap();

    let (handle, rx) =
        f.start(&s, point_in_time(SnapshotMode::Always), 64).await;
    let ended = timeout(Duration::from_secs(60), handle.join)
        .await
        .expect("the source stops")
        .expect("the task ends");
    drop(rx);
    match ended {
        Err(e) => {
            let msg = format!("{e:#}");
            assert!(msg.contains("sinks_position_purged"), "{msg}");
        }
        Ok(()) => panic!("the resnapshot must be blocked"),
    }
    let stored =
        sources::snapshot_queue::QueueStore::new(f.backend.clone(), "maria")
            .read()
            .await
            .unwrap();
    match stored {
        Some(sources::snapshot_queue::Stored::Current { control, .. }) => {
            let blocked = control.blocked.expect("the generation is blocked");
            assert_eq!(blocked.reason, "snapshot_anchor_unavailable");
        }
        other => panic!("{other:?}"),
    }
}

/// A table created and dropped under the patterns right after the anchor
/// verified the plan, unseen by that check, refuses the attempt; the next
/// attempt anchors. The armed statements run at each of the first two
/// attempts: both are refused, and each counts itself in a table outside
/// the patterns.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn a_plan_moving_statement_refuses_the_anchor_attempt() {
    let s = Server::start().await;
    s.table("t", 3).await;
    s.run(&[
        "CREATE DATABASE aux",
        "CREATE TABLE aux.attempts (n INT AUTO_INCREMENT PRIMARY KEY)",
    ])
    .await;
    sources::snapshot_probe::run_after_plan_verified(
        &s.dsn(),
        vec![
            "CREATE TABLE db.brief (id INT PRIMARY KEY)".into(),
            "DROP TABLE db.brief".into(),
            "INSERT INTO aux.attempts VALUES ()".into(),
        ],
        2,
    );
    let f = Fixture::new(&["*"]);
    let (handle, mut rx) =
        f.start(&s, point_in_time(SnapshotMode::Initial), 64).await;
    let events = collect_until(&mut rx, Duration::from_secs(60), |e| {
        reads(e, "t").len() == 3
    })
    .await;
    assert_eq!(reads(&events, "t").len(), 3);
    f.wait_state("completed").await;
    stop(handle).await;
    let mut c = s.conn().await;
    let attempts: Option<i64> = c
        .query_first("SELECT COUNT(*) FROM aux.attempts")
        .await
        .unwrap();
    assert_eq!(attempts, Some(2), "two refused attempts, then the anchor");
}

/// Online snapshots of MariaDB are not supported yet: refused before any
/// row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn an_online_snapshot_is_refused() {
    let s = Server::start().await;
    s.table("t", 3).await;
    let f = Fixture::new(&["t"]);
    let cfg = SnapshotCfg {
        strategy: SnapshotStrategy::Online,
        ..point_in_time(SnapshotMode::Initial)
    };
    let (handle, rx) = f.start(&s, cfg, 64).await;
    let ended = timeout(Duration::from_secs(60), handle.join)
        .await
        .expect("the source stops")
        .expect("the task ends");
    drop(rx);
    match ended {
        Err(SourceError::Incompatible { details }) => {
            assert!(
                details.contains("online snapshots of MariaDB"),
                "{details}"
            );
        }
        other => panic!("expected a refusal, got {other:?}"),
    }
}
