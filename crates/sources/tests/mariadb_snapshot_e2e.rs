//! The MariaDB point-in-time snapshot on a live MariaDB 11.4
//! (docs/specs/mariadb-design.md, section 11): the snapshot and the stream
//! after it lose no row under concurrent writes; a completed snapshot is
//! not taken again; a DDL of a planned table during the copy loses the
//! generation, and the next start replaces it; a resnapshot streams from
//! the sinks' position, and is blocked when the server purged it. The
//! online copy loses no row and keeps no old value under writes, reads an
//! instant ALTER in its new shape and resumes where its sinks are. Table
//! jobs (asked for in the job store or by a signal row) copy a table while
//! the source streams, keep no old value and resume at their progress.
//! MariaDB types (uuid, inet4, inet6, JSON) read alike in the snapshot and
//! the stream, as the server's text; a JSON value that is not JSON stops
//! the source; an online copy keyed by a UUID reads every row once.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use checkpoints::{CheckpointStore, MemCheckpointStore};
use deltaforge_config::{SnapshotCfg, SnapshotMode, SnapshotStrategy};
use deltaforge_core::{Event, Op, Source, SourceHandle, SourceItem};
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
        let c = GenericImage::new("mariadb", test_common::mariadb_tag())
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
                "--log-slave-updates",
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
    table_options: BTreeMap<String, deltaforge_config::TableOptions>,
    /// The DSN the source connects with, when not the server's root DSN.
    dsn: Option<String>,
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
            table_options: BTreeMap::new(),
            dsn: None,
        }
    }

    async fn source(&self, s: &Server, cfg: SnapshotCfg) -> MariadbSource {
        MariadbSource {
            on_schema_drift: Default::default(),
            id: "maria".into(),
            dsn: self.dsn.clone().unwrap_or_else(|| s.dsn()).into(),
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
            table_options: self.table_options.clone(),
            outbox_tables: Default::default(),
            decode_workers: None,
            selection_cache_bytes: None,
            rotation: None,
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

/// The events still in `rx` after its source stopped. The test sink
/// commits an item when it hands it to `rx`, before the test reads it, so
/// a committed item is either read already or still here: a test that
/// models the sink must apply these too.
async fn drain(mut rx: Receiver<SourceItem>) -> Vec<Event> {
    let mut events = Vec::new();
    while let Ok(Some(item)) = timeout(Duration::from_secs(10), rx.recv()).await
    {
        if let SourceItem::Event(e) = item {
            events.push(*e);
        }
    }
    events
}

/// Whether the last event is of `table`'s key `id` ([`collect_until`] asks
/// after each event, so this is whether any is; the last alone keeps the
/// check cheap on long runs).
fn has(table: &'static str, id: i64) -> impl Fn(&[Event]) -> bool {
    move |e| {
        e.last()
            .is_some_and(|x| x.source.table == table && row_id(x) == Some(id))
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

/// The grants the MariaDB source page documents are enough: the online
/// snapshot and the stream with the first two, `point_in_time` with
/// `RELOAD` too (its anchor blocks commits for a moment). Without `RELOAD`,
/// a `point_in_time` snapshot stops at once with an error naming it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn the_documented_grants_are_enough_to_snapshot_and_stream() {
    let s = Server::start().await;
    s.table("t", 100).await;
    s.run(&[
        "CREATE USER 'deltaforge'@'%' IDENTIFIED BY 'dfpw'",
        "GRANT REPLICATION SLAVE, BINLOG MONITOR ON *.* TO 'deltaforge'@'%'",
        "GRANT SELECT ON db.* TO 'deltaforge'@'%'",
    ])
    .await;
    let online = SnapshotCfg {
        mode: SnapshotMode::Initial,
        strategy: SnapshotStrategy::Online,
        chunk_size: 25,
        max_parallel_tables: 2,
        ..Default::default()
    };
    let dsn = format!(
        "mysql://deltaforge:dfpw@127.0.0.1:{}/?ssl-mode=DISABLED",
        s.port
    );
    // Without RELOAD, point_in_time stops before any row.
    {
        let mut f = Fixture::new(&["t"]);
        f.dsn = Some(dsn.clone());
        let (handle, mut rx) =
            f.start(&s, point_in_time(SnapshotMode::Initial), 64).await;
        let drain =
            tokio::spawn(async move { while rx.recv().await.is_some() {} });
        let ended = timeout(Duration::from_secs(60), handle.join)
            .await
            .expect("the source stops")
            .expect("the task ends");
        drain.abort();
        match ended {
            Err(e @ deltaforge_core::SourceError::Auth { .. }) => {
                assert!(format!("{e}").contains("RELOAD"), "{e}");
            }
            other => panic!("expected the RELOAD error, got {other:?}"),
        }
    }
    s.run(&["GRANT RELOAD ON *.* TO 'deltaforge'@'%'"]).await;
    for (n, cfg) in [online, point_in_time(SnapshotMode::Initial)]
        .into_iter()
        .enumerate()
    {
        let mut f = Fixture::new(&["t"]);
        f.dsn = Some(dsn.clone());
        let (handle, mut rx) = f.start(&s, cfg.clone(), 64).await;
        let snap = collect_until(&mut rx, Duration::from_secs(60), |e| {
            reads(e, "t").len() == 100
        })
        .await;
        assert_eq!(reads(&snap, "t").len(), 100, "{:?}", cfg.strategy);
        let id = 1_000 + n as i64;
        s.run(&[&format!("INSERT INTO db.t VALUES ({id}, 'streamed')")])
            .await;
        let events =
            collect_until(&mut rx, Duration::from_secs(60), has("t", id)).await;
        assert!(
            has("t", id)(&events),
            "{:?}: the streamed row",
            cfg.strategy
        );
        assert_eq!(f.wait_state("completed").await, 1);
        stop(handle).await;
    }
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

/// While another session holds the commit block (a backup), the
/// point-in-time anchor cannot block commits: each attempt waits 5 s, and
/// after three the source stops with `mariadb_snapshot_anchor_refused`
/// (`commit_block_timeout`) before any row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn a_commit_block_that_cannot_be_taken_stops_the_anchor() {
    use deltaforge_core::incident::{EvidenceKey, EvidenceValue, ReasonCode};
    let s = Server::start().await;
    s.table("t", 3).await;
    // A backup holds the commit block for the whole test.
    let mut backup = s.conn().await;
    backup.query_drop("BACKUP STAGE START").await.unwrap();
    backup
        .query_drop("BACKUP STAGE BLOCK_COMMIT")
        .await
        .unwrap();
    let f = Fixture::new(&["t"]);
    let (handle, mut rx) =
        f.start(&s, point_in_time(SnapshotMode::Initial), 64).await;
    let rows = tokio::spawn(async move {
        let mut n = 0;
        while let Some(item) = rx.recv().await {
            if matches!(item, SourceItem::Event(e) if e.op == Op::Read) {
                n += 1;
            }
        }
        n
    });
    let ended = timeout(Duration::from_secs(90), handle.join)
        .await
        .expect("the source stops")
        .expect("the task ends");
    backup.query_drop("BACKUP STAGE END").await.unwrap();
    let e = ended.expect_err("the anchor is refused");
    let draft = e.draft().unwrap_or_else(|| panic!("an incident: {e}"));
    assert_eq!(
        draft.reason_code,
        ReasonCode::MariadbSnapshotAnchorRefused,
        "{e}"
    );
    match draft.evidence.get(EvidenceKey::ReasonClass) {
        Some(EvidenceValue::Text { value }) => {
            assert_eq!(value, "commit_block_timeout")
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(rows.await.unwrap(), 0, "no row was read");
}

fn online() -> SnapshotCfg {
    SnapshotCfg {
        mode: SnapshotMode::Initial,
        strategy: SnapshotStrategy::Online,
        chunk_size: 20,
        max_parallel_tables: 2,
        ..Default::default()
    }
}

/// Keep reading the items (a source blocks on a full channel) until the
/// generation completes, then a little more.
async fn until_completed(
    f: &Fixture,
    rx: &mut Receiver<SourceItem>,
    events: &mut Vec<Event>,
) {
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        events.extend(
            collect_until(rx, Duration::from_millis(200), |_| false).await,
        );
        if f.state().await.is_some_and(|(s, _)| s == "completed") {
            events.extend(
                collect_until(rx, Duration::from_secs(1), |_| false).await,
            );
            return;
        }
        if Instant::now() >= deadline {
            let sink = f
                .ckpt
                .get_raw(&format!("maria::sink::{}", test_common::TEST_SINK))
                .await
                .unwrap()
                .map(|b| String::from_utf8_lossy(&b).into_owned());
            panic!("state {:?}; the sink holds {sink:?}", f.state().await);
        }
    }
}

fn text(e: &Event, col: &str) -> Option<String> {
    e.after
        .as_ref()
        .map(test_common::row_view)
        .and_then(|v| v.get(col).cloned())
        .and_then(|v| v.as_str().map(str::to_string))
}

/// Apply `events` in order: per key of `table`, the `s` value a sink holds.
fn apply_values(
    held: &mut BTreeMap<i64, Option<String>>,
    events: &[Event],
    table: &str,
) {
    for e in events.iter().filter(|e| e.source.table == table) {
        let Some(id) = row_id(e) else { continue };
        match e.op {
            Op::Delete => {
                held.remove(&id);
            }
            _ => {
                held.insert(id, text(e, "s"));
            }
        }
    }
}

async fn values(s: &Server, table: &str) -> BTreeMap<i64, Option<String>> {
    let mut c = s.conn().await;
    let rows: Vec<(i64, Option<String>)> = c
        .query(format!("SELECT id, s FROM db.{table}"))
        .await
        .unwrap();
    rows.into_iter().collect()
}

/// Under versioned writes to `db.t` (`s` = `v<i>`, higher later): no key
/// goes back. A snapshot row is never older than an event the sink
/// already holds for its key, nor after the key's delete.
fn no_key_goes_back(events: &[Event]) {
    let version = |e: &Event| {
        text(e, "s")
            .and_then(|v| v.strip_prefix('v').and_then(|n| n.parse().ok()))
            .unwrap_or(0i64)
    };
    let mut seen: BTreeMap<i64, i64> = BTreeMap::new();
    let mut deleted = BTreeSet::new();
    for e in events.iter().filter(|e| e.source.table == "t") {
        let Some(id) = row_id(e) else { continue };
        match e.op {
            Op::Delete => {
                deleted.insert(id);
            }
            Op::Read => {
                assert!(
                    !deleted.contains(&id),
                    "key {id} read after its delete"
                );
                let v = version(e);
                let last = seen.entry(id).or_default();
                assert!(v >= *last, "key {id} went back from v{last} to v{v}");
                *last = v;
            }
            _ => {
                let last = seen.entry(id).or_default();
                *last = (*last).max(version(e));
            }
        }
    }
}

/// An online copy runs while the stream does: under concurrent inserts,
/// updates and deletes of the table being copied, the sink ends with
/// exactly the source's rows and values (a chunk row older than an event
/// already sent would leave an old value). The generation completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn an_online_copy_loses_no_row_and_keeps_no_old_value_under_writes() {
    let s = Server::start().await;
    s.table("t", 2_000).await;
    s.table("u", 300).await;
    let f = Fixture::new(&["t", "u"]);
    let cfg = SnapshotCfg {
        chunk_size: 10,
        ..online()
    };
    let (handle, mut rx) = f.start(&s, cfg, 64).await;
    // The writes start with the copy.
    let mut events = collect_until(&mut rx, Duration::from_secs(60), |e| {
        !reads(e, "t").is_empty()
    })
    .await;
    let mut writer = s.conn().await;
    // Each update gives a tenth of the keys a higher version (`v<i>`).
    let writes = tokio::spawn(async move {
        for i in 1..300i64 {
            writer
                .query_drop(format!(
                    "UPDATE db.t SET s = 'v{i}' WHERE id % 10 = {}",
                    i % 10
                ))
                .await
                .unwrap();
            writer
                .query_drop(format!(
                    "INSERT INTO db.t VALUES ({}, 'n')",
                    5_000 + i
                ))
                .await
                .unwrap();
            if i % 20 == 0 {
                writer
                    .query_drop(format!(
                        "DELETE FROM db.t WHERE id = {}",
                        (i * 53) % 2_000 + 1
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
    events.extend(
        collect_until(&mut rx, Duration::from_secs(180), has("t", 9999)).await,
    );
    writes.await.unwrap();
    until_completed(&f, &mut rx, &mut events).await;

    no_key_goes_back(&events);
    let mut held = BTreeMap::new();
    apply_values(&mut held, &events, "t");
    assert_eq!(held, values(&s, "t").await, "the sink holds t as it is");
    let mut held_u = BTreeMap::new();
    apply_values(&mut held_u, &events, "u");
    assert_eq!(held_u, values(&s, "u").await);
    // Every row the stream changed in the 10 s before its chunk comes from
    // the stream (the writer changes every row many times): the copy
    // emits the others.
    assert!(!reads(&events, "t").is_empty());
    assert_eq!(reads(&events, "u").len(), 300, "u has no writes");
    for e in events.iter().filter(|e| e.op == Op::Read) {
        assert_eq!(e.source.connector, "mariadb");
        assert_eq!(e.source.snapshot.as_deref(), Some("true"));
    }
    stop(handle).await;
}

/// A MariaDB snapshot's reported binlog position can be another session's
/// (concurrent `SHOW STATUS` calls share one buffer), so a chunk's window
/// takes the keys the
/// stream changed just before it opened, and drops them whatever the
/// position says. A row updated after the copy started, before its first
/// chunk is asked for (the copy first records the stream's changes for
/// 10 s), comes only from the stream: the copy does not emit it, and the
/// sink ends with the source's values.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn a_row_the_stream_changed_just_before_its_chunk_comes_from_the_stream()
{
    let s = Server::start().await;
    s.table("t", 100).await;
    let f = Fixture::new(&["t"]);
    let cfg = SnapshotCfg {
        chunk_size: 10,
        ..online()
    };
    let (handle, mut rx) = f.start(&s, cfg, 64).await;
    // The stream runs; the copy waits for its lookback.
    tokio::time::sleep(Duration::from_secs(3)).await;
    s.run(&["UPDATE db.t SET s = 'changed' WHERE id = 5"]).await;
    let mut events = Vec::new();
    until_completed(&f, &mut rx, &mut events).await;

    let of_5: Vec<_> = events
        .iter()
        .filter(|e| e.source.table == "t" && row_id(e) == Some(5))
        .collect();
    assert!(
        of_5.iter().all(|e| e.op != Op::Read),
        "the copy emits no row the stream changed before its chunk: {:?}",
        of_5.iter().map(|e| e.op).collect::<Vec<_>>()
    );
    assert_eq!(of_5.len(), 1, "the stream's update");
    assert_eq!(reads(&events, "t").len(), 99);
    let mut held = BTreeMap::new();
    apply_values(&mut held, &events, "t");
    assert_eq!(held, values(&s, "t").await, "the sink holds t as it is");
    stop(handle).await;
}

/// An `ALTER ... ALGORITHM=INSTANT` of the table during its online copy:
/// the chunks after it are proven in the new shape (registered, read
/// again), and no row is lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn an_instant_alter_during_the_online_copy_is_read_in_its_new_shape() {
    let s = Server::start().await;
    s.table("t", 4_000).await;
    let f = Fixture::new(&["t"]);
    let cfg = SnapshotCfg {
        chunk_size: 10,
        ..online()
    };
    let (handle, mut rx) = f.start(&s, cfg, 64).await;
    let mut events = collect_until(&mut rx, Duration::from_secs(60), |e| {
        !reads(e, "t").is_empty()
    })
    .await;
    s.run(&[
        "ALTER TABLE db.t ADD COLUMN c INT NOT NULL DEFAULT 7, ALGORITHM=INSTANT",
        "INSERT INTO db.t VALUES (9999, 'end', 8)",
    ])
    .await;
    until_completed(&f, &mut rx, &mut events).await;
    let mut held = BTreeMap::new();
    apply(&mut held, &events);
    assert_eq!(held["t"], s.ids("t").await, "no lost or extra row");
    let reshaped = reads(&events, "t")
        .into_iter()
        .filter(|e| {
            e.after
                .as_ref()
                .map(test_common::row_view)
                .and_then(|v| v.get("c").cloned())
                .and_then(|v| v.as_i64())
                == Some(7)
        })
        .count();
    assert!(reshaped > 0, "chunks after the ALTER carry its column");
    stop(handle).await;
}

/// An online copy stopped half way resumes where its sinks are: the same
/// generation, the copy at their cursor (not from the start), and the
/// sink ends with exactly the source's rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn an_interrupted_online_copy_resumes_where_its_sinks_are() {
    let s = Server::start().await;
    s.table("t", 3_000).await;
    let f = Fixture::new(&["t"]);
    let (handle, mut rx) = f.start(&s, online(), 64).await;
    let mut first = collect_until(&mut rx, Duration::from_secs(60), |e| {
        reads(e, "t").len() >= 400
    })
    .await;
    stop(handle).await;
    first.extend(drain(rx).await);
    let generation = f.state().await.map(|(_, g)| g);
    s.run(&[
        "DELETE FROM db.t WHERE id = 1",
        "UPDATE db.t SET s = 'late' WHERE id = 2999",
        "INSERT INTO db.t VALUES (9999, 'end')",
    ])
    .await;

    let (handle, mut rx) = f.start(&s, online(), 64).await;
    let mut second = Vec::new();
    until_completed(&f, &mut rx, &mut second).await;
    assert_eq!(f.state().await.map(|(_, g)| g), generation);
    let again = reads(&second, "t").len();
    assert!(
        again < 3_000 - 300,
        "the copy resumed at the sinks' cursor ({again} rows read again)"
    );
    let mut held = BTreeMap::new();
    apply_values(&mut held, &first, "t");
    apply_values(&mut held, &second, "t");
    assert_eq!(held, values(&s, "t").await, "the sink holds t as it is");
    stop(handle).await;
}

/// A source that streams without a snapshot of its own, for table jobs.
fn streaming() -> SnapshotCfg {
    SnapshotCfg {
        mode: SnapshotMode::Never,
        signal_table: "db.deltaforge_signal".into(),
        ..online()
    }
}

/// Keep reading the items until job `id` is done (its done mark taken),
/// then a little more.
async fn until_job_done(
    jobs: &sources::snapshot_jobs::JobStore,
    id: u64,
    rx: &mut Receiver<SourceItem>,
    events: &mut Vec<Event>,
) {
    use sources::snapshot_jobs::JobState;
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        events.extend(
            collect_until(rx, Duration::from_millis(200), |_| false).await,
        );
        let state = jobs.get(id).await.unwrap().map(|(_, r)| r.state);
        if state == Some(JobState::Done) {
            events.extend(
                collect_until(rx, Duration::from_secs(1), |_| false).await,
            );
            return;
        }
        assert!(Instant::now() < deadline, "job {id} is {state:?}");
    }
}

/// A table job copies a table again while the source streams and the
/// table is written to: no key goes back to an older value, the sink ends
/// with exactly the table's rows, and the job is done once the sink holds
/// its done mark.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn a_table_job_copies_a_table_while_it_streams_and_keeps_no_old_value() {
    use sources::snapshot_jobs::{JobOrigin, JobStore};
    let s = Server::start().await;
    s.table("t", 2_000).await;
    let f = Fixture::new(&["t"]);
    let cfg = SnapshotCfg {
        chunk_size: 10,
        ..streaming()
    };
    let (handle, mut rx) = f.start(&s, cfg, 64).await;
    // The stream runs before the job is asked for.
    let mut events =
        collect_until(&mut rx, Duration::from_secs(2), |_| false).await;
    let jobs = JobStore::new(Arc::clone(&f.backend), "maria");
    let (job, created) = jobs
        .create("first", JobOrigin::Rest, vec!["db.t".into()])
        .await
        .unwrap();
    assert!(created);
    events.extend(
        collect_until(&mut rx, Duration::from_secs(60), |e| {
            !reads(e, "t").is_empty()
        })
        .await,
    );
    let mut writer = s.conn().await;
    let writes = tokio::spawn(async move {
        for i in 1..300i64 {
            writer
                .query_drop(format!(
                    "UPDATE db.t SET s = 'v{i}' WHERE id % 10 = {}",
                    i % 10
                ))
                .await
                .unwrap();
            writer
                .query_drop(format!(
                    "INSERT INTO db.t VALUES ({}, 'n')",
                    5_000 + i
                ))
                .await
                .unwrap();
            if i % 20 == 0 {
                writer
                    .query_drop(format!(
                        "DELETE FROM db.t WHERE id = {}",
                        (i * 53) % 2_000 + 1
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
    events.extend(
        collect_until(&mut rx, Duration::from_secs(180), has("t", 9999)).await,
    );
    writes.await.unwrap();
    until_job_done(&jobs, job.id, &mut rx, &mut events).await;

    no_key_goes_back(&events);
    let mut held = BTreeMap::new();
    apply_values(&mut held, &events, "t");
    assert_eq!(held, values(&s, "t").await, "the sink holds t as it is");
    // Every row the stream changed in the 10 s before its chunk comes from
    // the stream (the writer changes every row many times).
    let read = reads(&events, "t").len() as u64;
    assert!(read > 0);
    let done = jobs.get(job.id).await.unwrap().unwrap().1;
    assert!(done.rows == read && done.done_at.is_some(), "{done:?}");
    for e in events.iter().filter(|e| e.op == Op::Read) {
        assert_eq!(e.source.connector, "mariadb");
    }
    stop(handle).await;
}

/// A row in the signal table queues one table job (acted on once, by id),
/// which copies the table; the signal row is never delivered, though the
/// source's patterns capture the signal table too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn a_signal_row_queues_a_table_job_and_is_never_delivered() {
    use sources::snapshot_jobs::{JobOrigin, JobState, JobStore};
    let s = Server::start().await;
    s.table("t", 500).await;
    s.run(&[
        "CREATE TABLE db.deltaforge_signal (id VARCHAR(64) PRIMARY KEY, \
             kind VARCHAR(32) NOT NULL, data JSON)",
    ])
    .await;
    let f = Fixture::new(&["t", "deltaforge_signal"]);
    let (handle, mut rx) = f.start(&s, streaming(), 64).await;
    let mut events =
        collect_until(&mut rx, Duration::from_secs(2), |_| false).await;
    let jobs = JobStore::new(Arc::clone(&f.backend), "maria");
    s.run(&[
        "INSERT INTO db.deltaforge_signal VALUES ('s1', 'snapshot', \
             '{\"tables\": [\"db.t\"]}')",
    ])
    .await;
    let deadline = Instant::now() + Duration::from_secs(90);
    let job = loop {
        events.extend(
            collect_until(&mut rx, Duration::from_millis(200), |_| false).await,
        );
        if let Some(job) = jobs.by_request("s1").await.unwrap()
            && job.state == JobState::Done
        {
            break job;
        }
        assert!(Instant::now() < deadline, "the job of s1 is not done");
    };
    stop(handle).await;
    assert_eq!(job.origin, JobOrigin::SignalTable);
    assert_eq!(reads(&events, "t").len(), 500, "one copy of 500 rows");
    let leaked: Vec<_> = events
        .iter()
        .filter(|e| e.source.table == "deltaforge_signal")
        .map(|e| e.op)
        .collect();
    assert!(leaked.is_empty(), "delivered: {leaked:?}");
    assert_eq!(jobs.list(None, 10).await.unwrap().len(), 1);
}

/// A table job stopped part way resumes at its sink's progress after a
/// restart: the copy does not start over and the sink ends with exactly
/// the table's rows, though the table changed meanwhile.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn an_interrupted_table_job_resumes_at_its_progress() {
    use sources::snapshot_jobs::{JobOrigin, JobState, JobStore};
    let s = Server::start().await;
    s.table("t", 3_000).await;
    let f = Fixture::new(&["t"]);
    let jobs = JobStore::new(Arc::clone(&f.backend), "maria");
    let (handle, mut rx) = f.start(&s, streaming(), 64).await;
    let mut first =
        collect_until(&mut rx, Duration::from_secs(2), |_| false).await;
    let (job, _) = jobs
        .create("resume", JobOrigin::Rest, vec!["db.t".into()])
        .await
        .unwrap();
    first.extend(
        collect_until(&mut rx, Duration::from_secs(60), |e| {
            reads(e, "t").len() >= 400
        })
        .await,
    );
    stop(handle).await;
    first.extend(drain(rx).await);
    assert_eq!(
        jobs.get(job.id).await.unwrap().unwrap().1.state,
        JobState::Running
    );
    s.run(&[
        "DELETE FROM db.t WHERE id = 1",
        "UPDATE db.t SET s = 'late' WHERE id = 2999",
        "INSERT INTO db.t VALUES (9999, 'end')",
    ])
    .await;

    let (handle, mut rx) = f.start(&s, streaming(), 64).await;
    let mut second = Vec::new();
    until_job_done(&jobs, job.id, &mut rx, &mut second).await;
    let again = reads(&second, "t").len();
    assert!(
        again < 3_000 - 300,
        "the job resumed at the sink's cursor ({again} rows read again)"
    );
    let mut held = BTreeMap::new();
    apply_values(&mut held, &first, "t");
    apply_values(&mut held, &second, "t");
    assert_eq!(held, values(&s, "t").await, "the sink holds t as it is");
    stop(handle).await;
}

/// The MariaDB types' edge values: uuid, inet4, inet6, JSON (the type and
/// a user's `json_valid` check) and plain longtext.
const TYPED_VALUES: &[&str] = &[
    "'6ccd780c-baba-1026-9564-5b8c656024db', '192.168.0.1', '2001:db8::ff00:42:8329', '{\"a\": 1}', '[1,2]', 'x'",
    "'01890a5d-ac96-774b-bcce-b302099a8057', '10.0.0.0', '::ffff:1.2.3.4', 'null', '{}', NULL",
    "'00000000-0000-0000-0000-000000000000', '0.0.0.0', '::', NULL, NULL, ''",
    "'123e4567-e89b-12d3-a456-426614170000', '255.255.255.255', '::1.2.3.4', '\"s\"', '1', '{oops'",
    "'ffffffff-ffff-ffff-ffff-ffffffffffff', '1.0.0.0', '1::2:3:4:5:6:7', '[]', 'true', 't'",
    "NULL, NULL, '::0.1.0.0', NULL, NULL, NULL",
    "NULL, NULL, '1:2:3:4:5:6:7::', NULL, NULL, NULL",
    "NULL, NULL, '::ffff:0.0.0.1', NULL, NULL, NULL",
];

async fn insert_typed(s: &Server, first_id: usize) {
    let rows: Vec<String> = TYPED_VALUES
        .iter()
        .enumerate()
        .map(|(i, v)| format!("({}, {v})", first_id + i))
        .collect();
    s.run(&[&format!("INSERT INTO db.ty VALUES {}", rows.join(","))])
        .await;
}

fn without_id(e: &Event) -> serde_json::Value {
    let mut v = e.after.as_ref().map(test_common::row_view).unwrap();
    v.as_object_mut().unwrap().remove("id");
    v
}

/// Every MariaDB type decodes to the same value from a snapshot read and
/// from the binlog, as the server's own text (uuid, inet). A JSON column
/// holding text that is not JSON (written with checks disabled) stops the
/// source: it is never sent as JSON or as text.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn mariadb_types_read_alike_in_the_snapshot_and_the_stream() {
    let s = Server::start().await;
    s.run(&["CREATE TABLE db.ty(id INT PRIMARY KEY, u UUID, i4 INET4, \
             i6 INET6, j JSON, j2 LONGTEXT CHECK (json_valid(j2)), t LONGTEXT)"])
        .await;
    insert_typed(&s, 1).await;
    let f = Fixture::new(&["ty"]);
    let (handle, mut rx) =
        f.start(&s, point_in_time(SnapshotMode::Initial), 64).await;
    let n = TYPED_VALUES.len();
    let snap = collect_until(&mut rx, Duration::from_secs(60), |e| {
        reads(e, "ty").len() == n
    })
    .await;
    insert_typed(&s, 101).await;
    let last = 100 + n as i64;
    let stream =
        collect_until(&mut rx, Duration::from_secs(60), has("ty", last)).await;

    let mut c = s.conn().await;
    type Texts = (i64, Option<String>, Option<String>, Option<String>);
    let server: Vec<Texts> = c
        .query(
            "SELECT id, CAST(u AS CHAR), CAST(i4 AS CHAR), CAST(i6 AS CHAR) \
             FROM db.ty WHERE id < 100 ORDER BY id",
        )
        .await
        .unwrap();
    for (id, u, i4, i6) in server {
        let read = snap.iter().find(|e| row_id(e) == Some(id)).unwrap();
        let streamed = stream.iter().find(|e| row_id(e) == Some(id + 100));
        let streamed = streamed.unwrap_or_else(|| panic!("row {}", id + 100));
        assert_eq!(without_id(read), without_id(streamed), "row {id}");
        let v = without_id(read);
        let text = |c: &str| v[c].as_str().map(str::to_string);
        assert_eq!((text("u"), text("i4"), text("i6")), (u, i4, i6), "{id}");
    }
    let first = without_id(snap.iter().find(|e| row_id(e) == Some(1)).unwrap());
    // JSON values, not text.
    assert_eq!(first["j"], serde_json::json!({"a": 1}));
    assert_eq!(first["j2"], serde_json::json!([1, 2]));
    assert_eq!(first["t"], serde_json::json!("x"));

    s.run(&[
        "SET SESSION check_constraint_checks = 0",
        "INSERT INTO db.ty(id, j) VALUES (500, '{oops')",
    ])
    .await;
    let stopped = timeout(Duration::from_secs(30), handle.join)
        .await
        .expect("the source stops");
    let err = match stopped {
        Ok(Err(e)) => e.to_string(),
        other => panic!("expected a source error, got {other:?}"),
    };
    assert!(
        err.contains("column j (longtext)")
            && err.contains("value_not_decodable"),
        "{err}"
    );
}

/// An online copy keyed by a UUID reads in the server's UUID order
/// (version 1 UUIDs sort by their swapped segments, not their text):
/// every row once, and the copy completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn an_online_copy_keyed_by_a_uuid_reads_every_row_once() {
    let s = Server::start().await;
    s.run(&["CREATE TABLE db.k(id INT NOT NULL UNIQUE, u UUID PRIMARY KEY)"])
        .await;
    let rows: Vec<String> =
        (1..=150).map(|i| format!("({i}, UUID())")).collect();
    s.run(&[&format!(
        "INSERT INTO db.k(id, u) VALUES {}",
        rows.join(",")
    )])
    .await;
    let f = Fixture::new(&["k"]);
    let (handle, mut rx) = f.start(&s, online(), 64).await;
    let mut events = Vec::new();
    until_completed(&f, &mut rx, &mut events).await;
    let read: Vec<i64> = reads(&events, "k")
        .iter()
        .filter_map(|e| row_id(e))
        .collect();
    let once: BTreeSet<i64> = read.iter().copied().collect();
    assert_eq!(read.len(), 150, "every row once");
    assert_eq!(once, s.ids("k").await);
    stop(handle).await;
}

/// A table without a primary key is copied by the identity columns its
/// `table_options` name (with `assume_unique`); without them its plan
/// fails before any row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn a_keyless_table_is_copied_by_its_configured_identity_columns() {
    let s = Server::start().await;
    s.run(&["CREATE TABLE db.nk(id INT NOT NULL, v INT)"]).await;
    let rows: Vec<String> = (1..=60).map(|i| format!("({i}, {i})")).collect();
    s.run(&[&format!("INSERT INTO db.nk VALUES {}", rows.join(","))])
        .await;

    let f = Fixture::new(&["nk"]);
    let (handle, rx) = f.start(&s, online(), 64).await;
    let ended = timeout(Duration::from_secs(60), handle.join)
        .await
        .expect("the source stops")
        .expect("the task ends");
    drop(rx);
    let msg = match ended {
        Err(e) => format!("{e:#}"),
        Ok(()) => panic!("a keyless table without identity must fail"),
    };
    assert!(msg.contains("db.nk"), "{msg}");

    let mut f = Fixture::new(&["nk"]);
    f.table_options.insert(
        "db.nk".into(),
        deltaforge_config::TableOptions {
            identity_columns: Some(vec!["id".into()]),
            assume_unique: true,
        },
    );
    let (handle, mut rx) = f.start(&s, online(), 64).await;
    let mut events = Vec::new();
    until_completed(&f, &mut rx, &mut events).await;
    let read: Vec<i64> = reads(&events, "nk")
        .iter()
        .filter_map(|e| row_id(e))
        .collect();
    assert_eq!(read.len(), 60, "every row once");
    assert_eq!(
        read.iter().copied().collect::<BTreeSet<_>>(),
        s.ids("nk").await
    );
    stop(handle).await;
}
