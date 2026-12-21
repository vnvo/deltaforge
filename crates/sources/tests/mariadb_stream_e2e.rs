//! The MariaDB stream source on a live MariaDB 11.4
//! (docs/specs/mariadb-design.md, section 10): rows with their transactions,
//! GTID positions and event ids; restart from the committed position; the
//! schema after a DDL; fail-closed starts.

use std::sync::Arc;
use std::time::Duration;

use checkpoints::{CheckpointStore, MemCheckpointStore};
use deltaforge_core::{EventId, Source, SourceError, SourceHandle, SourceItem};
use gate_ownership::GateOwned;
use mysql_async::prelude::Queryable;
use sources::mariadb::checkpoint::MariadbCheckpoint;
use sources::mariadb::source::MariadbSource;
use storage::{ArcStorageBackend, MemoryStorageBackend};
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};
use tokio::sync::mpsc::Receiver;
use tokio::time::timeout;

mod test_common;

struct Server {
    _c: ContainerAsync<GenericImage>,
    port: u16,
}

impl Server {
    async fn start(compressed: bool) -> Self {
        let mut cmd = vec![
            "--log-bin=mysql-bin".to_string(),
            "--binlog-format=ROW".into(),
            "--server-id=7".into(),
        ];
        if compressed {
            cmd.push("--log-bin-compress=ON".into());
            cmd.push("--log-bin-compress-min-len=10".into());
        }
        let c = GenericImage::new("mariadb", "11.4")
            // The init script first runs a temporary server without TCP
            // (`port: 0`) that logs the same readiness line.
            .with_wait_for(WaitFor::message_on_stderr(
                "port: 3306  mariadb.org binary distribution",
            ))
            .with_exposed_port(3306.tcp())
            .with_env_var("MARIADB_ROOT_PASSWORD", "pw")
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
}

impl Fixture {
    fn new() -> Self {
        Self {
            backend: Arc::new(MemoryStorageBackend::new()),
            ckpt: Arc::new(MemCheckpointStore::new().unwrap()),
        }
    }

    async fn source(&self, s: &Server) -> MariadbSource {
        MariadbSource {
            id: "maria".into(),
            dsn: s.dsn(),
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
        }
    }

    /// Start a run; its items (each boundary committed as a sink would).
    async fn start(&self, s: &Server) -> (SourceHandle, Receiver<SourceItem>) {
        let src = self.source(s).await;
        let (tx, rx) =
            test_common::committing_channel(&src, &self.ckpt, &src.id, 256);
        let handle = src.run(tx, Arc::clone(&self.ckpt)).await;
        timeout(Duration::from_secs(60), handle.ready.wait())
            .await
            .expect("the source is ready");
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
    let (handle, _rx) = f.start(&s).await;
    handle.cancel.cancel();
    let _ = handle.join.await;
    // Rows of db.t, then a DDL of db.t, before the source reads them: the
    // catalog has only the later shape.
    s.run(&[
        "INSERT INTO db.t VALUES (1, 'old shape')",
        "ALTER TABLE db.t ADD COLUMN n INT",
    ])
    .await;
    match f.stopped(&s).await {
        Err(SourceError::Schema { details }) => {
            assert!(
                details.contains("db.t") && details.contains("0-7-5"),
                "{details}"
            );
        }
        other => panic!("expected a schema refusal, got {other:?}"),
    }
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
