//! The MariaDB stream source on a live MariaDB 11.4
//! (docs/specs/mariadb-design.md, section 10): rows with their transactions,
//! GTID positions and event ids; restart from the committed position; the
//! schema after a DDL; fail-closed starts. Section 12: MariaDB executable
//! comments attributed to their tables; under `binlog_row_metadata=FULL`
//! every type matches its table map, and rows before a backlog DDL decode
//! with the one recorded (or live) version their table map matches, else
//! the source stops.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use checkpoints::{CheckpointStore, MemCheckpointStore};
use deltaforge_core::{EventId, Source, SourceError, SourceHandle, SourceItem};
use gate_ownership::GateOwned;
use mysql_async::prelude::Queryable;
use sources::durable_checkpoint::{DurableWatermark, WmPos};
use sources::mariadb::checkpoint::MariadbCheckpoint;
use sources::mariadb::source::MariadbSource;
use sources::snapshot_generation::PersistedLineage;
use storage::{ArcStorageBackend, MemoryStorageBackend};
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};
use tokio::sync::mpsc::Receiver;
use tokio::time::timeout;

mod test_common;

/// The last log lines of this test binary (all its tests), kept in memory
/// and shown when a source is not ready in time: a failure then shows what
/// the source was doing, and passing tests print nothing.
fn log_lines() -> &'static Mutex<VecDeque<String>> {
    static LINES: OnceLock<Mutex<VecDeque<String>>> = OnceLock::new();
    LINES.get_or_init(|| {
        let _ = tracing_subscriber::fmt()
            .with_env_filter("info,sources=debug")
            .with_ansi(false)
            .with_writer(|| LogWriter)
            .try_init();
        Mutex::new(VecDeque::new())
    })
}

struct LogWriter;

impl std::io::Write for LogWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let mut lines = log_lines().lock().unwrap();
        for line in String::from_utf8_lossy(buf).lines() {
            if lines.len() >= 4000 {
                lines.pop_front();
            }
            lines.push_back(line.to_string());
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn recent_logs(n: usize) -> String {
    let lines = log_lines().lock().unwrap();
    let skip = lines.len().saturating_sub(n);
    lines
        .iter()
        .skip(skip)
        .cloned()
        .collect::<Vec<_>>()
        .join("\n")
}

struct Server {
    _c: ContainerAsync<GenericImage>,
    port: u16,
}

impl Server {
    async fn start(compressed: bool) -> Self {
        Self::start_with(compressed, false).await
    }

    /// A server whose table maps carry `binlog_row_metadata=FULL`.
    async fn start_full() -> Self {
        Self::start_with(false, true).await
    }

    async fn start_with(compressed: bool, full: bool) -> Self {
        Self::start_opts(compressed, full, false).await
    }

    /// A server with TLS (the shared test CA's certificate for
    /// `127.0.0.1`) and the ed25519 account `ed` (password `edpw`).
    async fn start_tls_ed25519() -> Self {
        let s = Self::start_opts(false, false, true).await;
        s.run(&[
            "INSTALL SONAME 'auth_ed25519'",
            "CREATE USER 'ed'@'%' IDENTIFIED VIA ed25519 USING PASSWORD('edpw')",
            "GRANT ALL PRIVILEGES ON *.* TO 'ed'@'%'",
        ])
        .await;
        s
    }

    async fn start_opts(compressed: bool, full: bool, tls: bool) -> Self {
        let mut cmd = vec![
            "--log-bin=mysql-bin".to_string(),
            "--binlog-format=ROW".into(),
            "--log-slave-updates".into(),
            "--server-id=7".into(),
        ];
        if full {
            cmd.push("--binlog-row-metadata=FULL".into());
        }
        if compressed {
            cmd.push("--log-bin-compress=ON".into());
            cmd.push("--log-bin-compress-min-len=10".into());
        }
        let mut image =
            GenericImage::new("mariadb", test_common::mariadb_tag())
                // The init script first runs a temporary server without TCP
                // (`port: 0`) that logs the same readiness line.
                .with_wait_for(WaitFor::message_on_stderr(
                    "port: 3306  mariadb.org binary distribution",
                ))
                .with_exposed_port(3306.tcp())
                .with_env_var("MARIADB_ROOT_PASSWORD", "pw");
        if tls {
            let t = test_common::test_tls();
            cmd.push("--ssl-cert=/tls/server.pem".into());
            cmd.push("--ssl-key=/tls/server.key".into());
            image = image
                .with_copy_to(
                    "/tls/server.pem",
                    t.server_cert.clone().into_bytes(),
                )
                .with_copy_to(
                    "/tls/server.key",
                    t.server_key.clone().into_bytes(),
                );
        }
        let c = image
            .with_cmd(cmd)
            .gate_owned()
            .start()
            .await
            .expect("start mariadb");
        let port = c.get_host_port_ipv4(3306).await.unwrap();
        let s = Self { _c: c, port };
        s.run(&[
            "CREATE DATABASE db",
            "CREATE TABLE db.t(id INT PRIMARY KEY, s VARCHAR(40))",
            "CREATE TABLE db.other(id INT PRIMARY KEY)",
        ])
        .await;
        s
    }

    fn dsn(&self) -> String {
        // MariaDB 11.4 serves a self-signed certificate.
        format!("mysql://root:pw@127.0.0.1:{}/?ssl-mode=DISABLED", self.port)
    }

    async fn run(&self, statements: &[&str]) {
        let opts = sources::mysql::connect_opts(&self.dsn()).unwrap();
        let mut c = mysql_async::Conn::new(opts).await.unwrap();
        for s in statements {
            c.query_drop(*s).await.unwrap();
        }
        c.disconnect().await.unwrap();
    }
}

/// One source's state across runs: its storage, registry and checkpoints.
struct Fixture {
    backend: ArcStorageBackend,
    ckpt: Arc<dyn CheckpointStore>,
    /// The source's DSN, when not the server's root DSN.
    dsn: Option<String>,
}

impl Fixture {
    fn new() -> Self {
        Self {
            backend: Arc::new(MemoryStorageBackend::new()),
            ckpt: Arc::new(MemCheckpointStore::new().unwrap()),
            dsn: None,
        }
    }

    fn with_dsn(dsn: String) -> Self {
        Self {
            dsn: Some(dsn),
            ..Self::new()
        }
    }

    async fn source(&self, s: &Server) -> MariadbSource {
        MariadbSource {
            on_schema_drift: Default::default(),
            id: "maria".into(),
            dsn: self.dsn.clone().unwrap_or_else(|| s.dsn()).into(),
            tables: vec!["db.t".into()],
            tenant: "acme".into(),
            pipeline: "test".into(),
            registry: test_common::registry_on(&self.backend).await,
            registry_scope: Default::default(),
            backend: Arc::clone(&self.backend),
            type_mapping: deltaforge_core::TypeMapping::V2,
            server_id: 9100,
            limits: Default::default(),
            // Stream only: no snapshot.
            snapshot_cfg: Default::default(),
            snapshot_cohort: Default::default(),
            table_options: Default::default(),
            outbox_tables: Default::default(),
            decode_workers: None,
            selection_cache_bytes: None,
            rotation: None,
        }
    }

    /// Start a run; its items (each boundary committed as a sink would).
    async fn start(&self, s: &Server) -> (SourceHandle, Receiver<SourceItem>) {
        let _ = log_lines();
        let src = self.source(s).await;
        let (tx, rx) =
            test_common::committing_channel(&src, &self.ckpt, &src.id, 256);
        let handle = src.run(tx, Arc::clone(&self.ckpt)).await;
        if timeout(Duration::from_secs(60), handle.ready.wait())
            .await
            .is_err()
        {
            panic!(
                "the source is not ready within 60 s; the last log lines of \
                 this test binary:\n{}",
                recent_logs(300)
            );
        }
        (handle, rx)
    }

    async fn stopped(&self, s: &Server) -> SourceResult {
        let src = self.source(s).await;
        let (tx, _rx) =
            test_common::committing_channel(&src, &self.ckpt, &src.id, 256);
        let handle = src.run(tx, Arc::clone(&self.ckpt)).await;
        timeout(Duration::from_secs(60), handle.join)
            .await
            .expect("the source stops by itself")
            .expect("the task ends")
    }

    async fn checkpoint(&self) -> MariadbCheckpoint {
        let raw = self
            .ckpt
            .get_raw("maria")
            .await
            .unwrap()
            .expect("a checkpoint");
        MariadbCheckpoint::parse(&raw).unwrap()
    }
}

type SourceResult = deltaforge_core::SourceResult<()>;

/// What the stream sent, in order, in a compact form.
#[derive(Debug, PartialEq)]
enum Seen {
    Begin(String),
    Row {
        op: &'static str,
        gtid: String,
        id: EventId,
        after: serde_json::Value,
    },
    Commit(String, String),
}

/// Items until `commits` transactions have committed.
async fn read(rx: &mut Receiver<SourceItem>, commits: usize) -> Vec<Seen> {
    let mut out = Vec::new();
    let mut n = 0;
    while n < commits {
        let item = timeout(Duration::from_secs(30), rx.recv())
            .await
            .expect("an item in 30 s")
            .expect("the source is running");
        match item {
            SourceItem::TxBegin { tx_id } => out.push(Seen::Begin(tx_id)),
            SourceItem::TxCommit { tx_id, boundary } => {
                let cp =
                    MariadbCheckpoint::parse(boundary.checkpoint.as_bytes())
                        .unwrap();
                // Each commit carries the durable watermark of the same
                // position.
                let wm = boundary
                    .durable_watermark
                    .as_deref()
                    .and_then(DurableWatermark::parse)
                    .expect("a durable watermark");
                assert_eq!(
                    wm.pos,
                    WmPos::MariadbGtid {
                        position: cp.position.to_string()
                    }
                );
                assert!(matches!(wm.lineage, PersistedLineage::Mariadb { .. }));
                out.push(Seen::Commit(tx_id, cp.position.to_string()));
                n += 1;
            }
            SourceItem::Event(ev) => {
                let op = match ev.op {
                    deltaforge_core::Op::Create => "c",
                    deltaforge_core::Op::Update => "u",
                    deltaforge_core::Op::Delete => "d",
                    _ => "other",
                };
                assert_eq!(ev.source.connector, "mariadb");
                out.push(Seen::Row {
                    op,
                    gtid: ev.source.position.gtid.clone().unwrap(),
                    id: ev.event_id.unwrap(),
                    after: ev
                        .after
                        .as_ref()
                        .map_or(serde_json::Value::Null, test_common::row_view),
                });
            }
            other => panic!("unexpected {other:?}"),
        }
    }
    out
}

fn row(
    op: &'static str,
    d: u32,
    seq: u64,
    ordinal: u32,
    after: serde_json::Value,
) -> Seen {
    Seen::Row {
        op,
        gtid: format!("{d}-7-{seq}"),
        id: EventId::mariadb_row(d, 7, seq, ordinal),
        after,
    }
}

fn begin(g: &str) -> Seen {
    Seen::Begin(g.into())
}

fn commit(g: &str, pos: &str) -> Seen {
    Seen::Commit(g.into(), pos.into())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn rows_stream_with_their_transactions_positions_and_ids() {
    let s = Server::start(false).await;
    let f = Fixture::new();
    let (handle, mut rx) = f.start(&s).await;
    s.run(&[
        "BEGIN",
        "INSERT INTO db.t VALUES (1, 'one'), (2, 'two')",
        "UPDATE db.t SET s = 'uno' WHERE id = 1",
        "COMMIT",
        "INSERT INTO db.other VALUES (1)",
        "DELETE FROM db.t WHERE id = 2",
        "SET SESSION gtid_domain_id = 5",
        "INSERT INTO db.t VALUES (3, 'three')",
    ])
    .await;
    let seen = read(&mut rx, 4).await;
    assert_eq!(
        seen,
        [
            begin("0-7-4"),
            row("c", 0, 4, 0, serde_json::json!({"id": 1, "s": "one"})),
            row("c", 0, 4, 1, serde_json::json!({"id": 2, "s": "two"})),
            row("u", 0, 4, 2, serde_json::json!({"id": 1, "s": "uno"})),
            commit("0-7-4", "0-7-4"),
            // Another table's transaction: no rows, its position still moves.
            begin("0-7-5"),
            commit("0-7-5", "0-7-5"),
            begin("0-7-6"),
            row("d", 0, 6, 0, serde_json::Value::Null),
            commit("0-7-6", "0-7-6"),
            begin("5-7-1"),
            row("c", 5, 1, 0, serde_json::json!({"id": 3, "s": "three"})),
            commit("5-7-1", "0-7-6,5-7-1"),
        ]
    );
    handle.cancel.cancel();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn a_restart_resumes_after_the_committed_position() {
    let s = Server::start(false).await;
    let f = Fixture::new();
    let (handle, mut rx) = f.start(&s).await;
    s.run(&["INSERT INTO db.t VALUES (1, 'first run')"]).await;
    assert_eq!(read(&mut rx, 1).await.len(), 3);
    handle.cancel.cancel();
    let _ = handle.join.await;
    let lineage = f.checkpoint().await.lineage;

    // Written while the source is stopped.
    s.run(&["INSERT INTO db.t VALUES (2, 'while stopped')"])
        .await;
    let (handle, mut rx) = f.start(&s).await;
    assert_eq!(
        read(&mut rx, 1).await,
        [
            begin("0-7-5"),
            row(
                "c",
                0,
                5,
                0,
                serde_json::json!({"id": 2, "s": "while stopped"})
            ),
            commit("0-7-5", "0-7-5"),
        ],
        "nothing before the committed position again"
    );
    assert_eq!(f.checkpoint().await.lineage, lineage, "the same topology");
    handle.cancel.cancel();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn a_ddl_while_streaming_gives_the_new_shape() {
    let s = Server::start(false).await;
    let f = Fixture::new();
    let (handle, mut rx) = f.start(&s).await;
    s.run(&["INSERT INTO db.t VALUES (1, 'before')"]).await;
    read(&mut rx, 1).await;
    s.run(&[
        "ALTER TABLE db.t ADD COLUMN n INT",
        "INSERT INTO db.t VALUES (2, 'after', 42)",
    ])
    .await;
    let seen = read(&mut rx, 2).await;
    assert_eq!(
        seen[3],
        row(
            "c",
            0,
            6,
            0,
            serde_json::json!({"id": 2, "s": "after", "n": 42})
        )
    );
    handle.cancel.cancel();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn compressed_rows_stream_as_plain_rows_do() {
    let s = Server::start(true).await;
    let f = Fixture::new();
    let (handle, mut rx) = f.start(&s).await;
    s.run(&[
        "INSERT INTO db.t VALUES (1, REPEAT('compressed ', 3))",
        "UPDATE db.t SET s = REPEAT('again ', 4) WHERE id = 1",
    ])
    .await;
    let seen = read(&mut rx, 2).await;
    assert_eq!(
        seen[1],
        row(
            "c",
            0,
            4,
            0,
            serde_json::json!({"id": 1, "s": "compressed ".repeat(3)})
        )
    );
    assert_eq!(
        seen[4],
        row(
            "u",
            0,
            5,
            0,
            serde_json::json!({"id": 1, "s": "again ".repeat(4)})
        )
    );
    handle.cancel.cancel();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn a_ddl_in_the_backlog_stops_the_source() {
    let s = Server::start(false).await;
    let f = Fixture::new();
    let (handle, mut rx) = f.start(&s).await;
    // The old shape is recorded, but without FULL metadata the table map
    // cannot prove it is the rows' shape (column types only).
    s.run(&["INSERT INTO db.t VALUES (1, 'records the shape')"])
        .await;
    read(&mut rx, 1).await;
    handle.cancel.cancel();
    let _ = handle.join.await;
    // Rows of db.t, then a DDL of db.t, before the source reads them: the
    // catalog has only the later shape.
    s.run(&[
        "INSERT INTO db.t VALUES (2, 'old shape')",
        "ALTER TABLE db.t ADD COLUMN n INT",
    ])
    .await;
    match f.stopped(&s).await {
        Err(SourceError::Schema { details }) => {
            assert!(
                details.contains("db.t") && details.contains("DDL 0-7-6"),
                "{details}"
            );
        }
        other => panic!("expected a schema refusal, got {other:?}"),
    }
}

fn rows_of(seen: Vec<Seen>) -> Vec<serde_json::Value> {
    seen.into_iter()
        .filter_map(|x| match x {
            Seen::Row { after, .. } => Some(after),
            _ => None,
        })
        .collect()
}

/// Under `binlog_row_metadata=FULL`, rows read before a DDL of their table
/// in the backlog decode with the recorded version their table map
/// matches; the rows after the DDL with the new shape.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn a_ddl_in_the_backlog_selects_the_recorded_version_under_full_metadata()
{
    let s = Server::start_full().await;
    let f = Fixture::new();
    let (handle, mut rx) = f.start(&s).await;
    s.run(&["INSERT INTO db.t VALUES (1, 'records the shape')"])
        .await;
    read(&mut rx, 1).await;
    handle.cancel.cancel();
    let _ = handle.join.await;
    s.run(&[
        "INSERT INTO db.t VALUES (2, 'old shape')",
        "ALTER TABLE db.t ADD COLUMN n INT",
        "INSERT INTO db.t VALUES (3, 'new shape', 7)",
    ])
    .await;
    let (handle, mut rx) = f.start(&s).await;
    assert_eq!(
        rows_of(read(&mut rx, 3).await),
        [
            serde_json::json!({"id": 2, "s": "old shape"}),
            serde_json::json!({"id": 3, "s": "new shape", "n": 7}),
        ]
    );
    handle.cancel.cancel();
}

/// Under FULL metadata, a backlog DDL whose earlier shape was never
/// recorded leaves no version to select: the source stops.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn a_ddl_in_the_backlog_without_a_matching_version_stops_the_source() {
    let s = Server::start_full().await;
    let f = Fixture::new();
    let (handle, _rx) = f.start(&s).await;
    handle.cancel.cancel();
    let _ = handle.join.await;
    s.run(&[
        "INSERT INTO db.t VALUES (1, 'old shape')",
        "ALTER TABLE db.t ADD COLUMN n INT",
    ])
    .await;
    match f.stopped(&s).await {
        Err(SourceError::Schema { details }) => {
            assert!(
                details.contains("db.t")
                    && details.contains("no recorded or live shape matches"),
                "{details}"
            );
        }
        other => panic!("expected a schema refusal, got {other:?}"),
    }
}

/// Under FULL metadata, a backlog DDL that keeps the table map (a column
/// comment) leaves the captured shape as the one match: the rows decode
/// with it, though no earlier shape was recorded.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn a_ddl_in_the_backlog_that_keeps_the_table_map_selects_the_live_shape()
{
    let s = Server::start_full().await;
    let f = Fixture::new();
    let (handle, _rx) = f.start(&s).await;
    handle.cancel.cancel();
    let _ = handle.join.await;
    s.run(&[
        "INSERT INTO db.t VALUES (1, 'before the comment')",
        "ALTER TABLE db.t MODIFY s VARCHAR(40) COMMENT 'a note'",
    ])
    .await;
    let (handle, mut rx) = f.start(&s).await;
    assert_eq!(
        rows_of(read(&mut rx, 1).await),
        [serde_json::json!({"id": 1, "s": "before the comment"})]
    );
    handle.cancel.cancel();
}

/// Every MariaDB column type, collation, the primary key prefix and an
/// invisible column match the table map's FULL metadata: no false
/// mismatch stops the source.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn every_type_matches_its_table_map_under_full_metadata() {
    let s = Server::start_full().await;
    s.run(&[
        "DROP TABLE db.t",
        "CREATE TABLE db.t(id INT UNSIGNED NOT NULL, s VARCHAR(40) NOT NULL, \
         c CHAR(3) CHARACTER SET latin1, g VARCHAR(8) COLLATE utf8mb4_general_ci, \
         d DECIMAL(10,2), e ENUM('a','b'), st SET('x','y'), dt DATETIME(3), \
         ts TIMESTAMP(6) NULL, y YEAR, b BIT(5), bl BLOB, j JSON, u UUID, \
         i4 INET4, i6 INET6, f DOUBLE, h INT INVISIBLE, \
         PRIMARY KEY (id, s(4)))",
    ])
    .await;
    let f = Fixture::new();
    let (handle, mut rx) = f.start(&s).await;
    s.run(&[
        "INSERT INTO db.t(id, s, c, g, d, e, st, dt, ts, y, b, bl, j, u, \
             i4, i6, f, h) VALUES (1, 'abcdef', 'xyz', 'g', 1.50, 'b', 'x,y', \
             '2024-01-02 03:04:05.678', '2024-01-02 03:04:05.123456', 2024, \
             b'10101', 'blob', '{\"k\": [1]}', \
             '6ccd780c-baba-1026-9564-5b8c656024db', '1.2.3.4', '::1', 1.5, 9)",
    ])
    .await;
    let rows = rows_of(read(&mut rx, 1).await);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["u"], "6ccd780c-baba-1026-9564-5b8c656024db");
    assert_eq!(rows[0]["i6"], "::1");
    assert_eq!(rows[0]["h"], 9);
    handle.cancel.cancel();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn mariadb_executable_comments_are_attributed_to_their_tables() {
    let s = Server::start(false).await;
    let f = Fixture::new();
    let (handle, _rx) = f.start(&s).await;
    handle.cancel.cancel();
    let _ = handle.join.await;
    // DDL of another table, in MariaDB executable comments, after rows of
    // db.t in the backlog: no DDL of db.t, so its shape is proven.
    s.run(&[
        "INSERT INTO db.t VALUES (1, 'kept')",
        "ALTER TABLE db.other ADD COLUMN a INT /*M!100100 , ADD b INT */",
        "ALTER TABLE db.other ADD COLUMN c INT /*!100100 , ADD d INT */",
    ])
    .await;
    let (handle, mut rx) = f.start(&s).await;
    let seen = read(&mut rx, 1).await;
    assert_eq!(
        seen[1],
        row("c", 0, 4, 0, serde_json::json!({"id": 1, "s": "kept"}))
    );
    handle.cancel.cancel();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn a_position_of_another_history_is_refused() {
    let s = Server::start(false).await;
    let f = Fixture::new();
    let (handle, _rx) = f.start(&s).await;
    handle.cancel.cancel();
    let _ = handle.join.await;
    let lineage = f.checkpoint().await.lineage;
    // A domain this server has never had.
    let foreign = MariadbCheckpoint::new(
        lineage,
        sources::mariadb::gtid_position::MariadbGtidPosition::parse(
            "0-7-3,9-7-5",
        )
        .unwrap(),
    );
    f.ckpt.put_raw("maria", &foreign.to_bytes()).await.unwrap();
    match f.stopped(&s).await {
        Err(SourceError::Lineage { details }) => {
            assert!(details.contains("9-7-5"), "{details}");
        }
        other => panic!("expected a lineage refusal, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn a_checkpoint_of_another_lineage_is_refused() {
    let s = Server::start(false).await;
    let f = Fixture::new();
    let other = MariadbCheckpoint::new(
        "0123456789abcdef0123456789abcdef".into(),
        sources::mariadb::gtid_position::MariadbGtidPosition::parse("0-7-3")
            .unwrap(),
    );
    f.ckpt.put_raw("maria", &other.to_bytes()).await.unwrap();
    let result = f.stopped(&s).await;
    assert!(
        matches!(result, Err(SourceError::Lineage { .. })),
        "never adopted: {result:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn the_stream_resumes_after_its_connection_is_killed() {
    let s = Server::start(false).await;
    let f = Fixture::new();
    let (handle, mut rx) = f.start(&s).await;
    s.run(&["INSERT INTO db.t VALUES (1, 'before')"]).await;
    read(&mut rx, 1).await;

    let opts = sources::mysql::connect_opts(&s.dsn()).unwrap();
    let mut c = mysql_async::Conn::new(opts).await.unwrap();
    let ids: Vec<u64> = c
        .query("SELECT ID FROM information_schema.PROCESSLIST WHERE COMMAND = 'Binlog Dump'")
        .await
        .unwrap();
    assert_eq!(ids.len(), 2, "the stream and the DDL reader");
    for id in ids {
        c.query_drop(format!("KILL {id}")).await.unwrap();
    }
    s.run(&["INSERT INTO db.t VALUES (2, 'after')"]).await;
    // Nothing sent twice: the next transaction, once.
    assert_eq!(
        read(&mut rx, 1).await,
        [
            begin("0-7-5"),
            row("c", 0, 5, 0, serde_json::json!({"id": 2, "s": "after"})),
            commit("0-7-5", "0-7-5"),
        ]
    );
    assert!(!handle.join.is_finished());
    handle.cancel.cancel();
}

/// An account with MariaDB's ed25519 plugin reads the catalog (the
/// catalog connection) and the binlog stream (the vendored client's auth
/// switch with the raw nonce), in plaintext and over verified TLS.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn an_ed25519_account_reads_the_catalog_and_the_stream() {
    let s = Server::start_tls_ed25519().await;
    let opts = sources::mysql::connect_opts(&s.dsn()).unwrap();
    let mut c = mysql_async::Conn::new(opts).await.unwrap();
    let plugin: Option<String> = c
        .query_first("SELECT plugin FROM mysql.user WHERE user = 'ed'")
        .await
        .unwrap();
    assert_eq!(plugin.as_deref(), Some("ed25519"));
    c.disconnect().await.unwrap();
    let ca = &test_common::test_tls().ca_file;
    for (n, query) in [
        (1, "ssl-mode=DISABLED".to_string()),
        (2, format!("ssl-mode=VERIFY_IDENTITY&ssl-ca={ca}")),
    ] {
        let f = Fixture::with_dsn(format!(
            "mysql://ed:edpw@127.0.0.1:{}/?{query}",
            s.port
        ));
        let (handle, mut rx) = f.start(&s).await;
        s.run(&[&format!("INSERT INTO db.t VALUES ({n}, 'ed{n}')")])
            .await;
        let rows = rows_of(read(&mut rx, 1).await);
        assert_eq!(
            rows,
            [serde_json::json!({"id": n, "s": format!("ed{n}")})],
            "{query}"
        );
        handle.cancel.cancel();
        let _ = handle.join.await;
    }
}
