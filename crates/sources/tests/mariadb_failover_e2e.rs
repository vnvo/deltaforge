//! The MariaDB stream source across a failover, on live MariaDB 11.4
//! servers of one GTID replication topology (docs/specs/mariadb-design.md,
//! section 14):
//!
//! - A restart with the replica's DSN continues at the committed GTID
//!   position: nothing missed, nothing again, the same event ids; after the
//!   replica is promoted, its own transactions continue the stream.
//! - A failover behind the same address (a TCP proxy whose target changes
//!   and whose connections drop): the stream and the DDL reader reconnect
//!   to the replica and continue.
//! - A server with `log_slave_updates` OFF is refused before any event, at
//!   startup and on a reconnect behind the same address.
//!
//! ```bash
//! cargo test -p sources --test mariadb_failover_e2e -- --include-ignored --test-threads=1
//! ```

use std::sync::Arc;
use std::sync::atomic::{AtomicU16, AtomicU32, Ordering};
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
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc::Receiver;
use tokio::sync::watch;
use tokio::time::timeout;

mod test_common;

static UNIQ: AtomicU32 = AtomicU32::new(0);

struct Server {
    _c: ContainerAsync<GenericImage>,
    name: String,
    port: u16,
}

impl Server {
    /// A server `server_id` on `network`, its binlog with or without
    /// `log_slave_updates`.
    async fn start(
        network: &str,
        name: String,
        server_id: u32,
        slave_updates: bool,
    ) -> Self {
        let mut cmd = vec![
            "--log-bin=mysql-bin".to_string(),
            "--binlog-format=ROW".into(),
            "--binlog-row-metadata=FULL".into(),
            format!("--server-id={server_id}"),
        ];
        if slave_updates {
            cmd.push("--log-slave-updates".into());
        }
        let c = GenericImage::new("mariadb", test_common::mariadb_tag())
            // The init script first runs a temporary server without TCP
            // (`port: 0`) that logs the same readiness line.
            .with_wait_for(WaitFor::message_on_stderr(
                "port: 3306  mariadb.org binary distribution",
            ))
            .with_exposed_port(3306.tcp())
            .with_env_var("MARIADB_ROOT_PASSWORD", "pw")
            .with_network(network.to_string())
            .with_container_name(name.clone())
            .with_cmd(cmd)
            .gate_owned()
            .start()
            .await
            .expect("start mariadb");
        let port = c.get_host_port_ipv4(3306).await.unwrap();
        Self { _c: c, name, port }
    }

    fn dsn(&self) -> String {
        dsn(self.port)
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

    /// Replicate from `primary` by GTID, from its first transaction.
    async fn replicate(&self, primary: &Server) {
        self.run(&[
            &format!(
                "CHANGE MASTER TO MASTER_HOST='{}', MASTER_USER='root', \
                 MASTER_PASSWORD='pw', MASTER_USE_GTID=slave_pos",
                primary.name
            ),
            "START SLAVE",
        ])
        .await;
    }

    /// Wait until this replica has applied everything `primary` has.
    async fn caught_up(&self, primary: &Server) {
        let mut p = primary.conn().await;
        let pos: String = p
            .query_first("SELECT @@gtid_binlog_pos")
            .await
            .unwrap()
            .unwrap();
        p.disconnect().await.unwrap();
        let mut c = self.conn().await;
        let waited: Option<i64> = c
            .query_first(format!("SELECT MASTER_GTID_WAIT('{pos}', 60)"))
            .await
            .unwrap();
        assert_eq!(waited, Some(0), "the replica applied {pos}");
        c.disconnect().await.unwrap();
    }
}

fn dsn(port: u16) -> String {
    // MariaDB 11.4 serves a self-signed certificate.
    format!("mysql://root:pw@127.0.0.1:{port}/?ssl-mode=DISABLED")
}

/// A primary (server id 7, with the captured tables) and a GTID replica of
/// it (server id 8), both with `log_slave_updates`, and a second replica
/// (server id 9) without it.
struct Topology {
    primary: Server,
    replica: Server,
    replica_off: Server,
}

async fn topology() -> Topology {
    let tag = format!(
        "{}-{}",
        std::process::id(),
        UNIQ.fetch_add(1, Ordering::Relaxed)
    );
    let network = format!("df-mariadb-failover-{tag}");
    let primary =
        Server::start(&network, format!("df-mariadb-primary-{tag}"), 7, true)
            .await;
    primary
        .run(&[
            "CREATE DATABASE db",
            "CREATE TABLE db.t(id INT PRIMARY KEY, s VARCHAR(40))",
        ])
        .await;
    let replica =
        Server::start(&network, format!("df-mariadb-replica-{tag}"), 8, true)
            .await;
    let replica_off =
        Server::start(&network, format!("df-mariadb-off-{tag}"), 9, false)
            .await;
    for r in [&replica, &replica_off] {
        r.replicate(&primary).await;
        r.caught_up(&primary).await;
    }
    Topology {
        primary,
        replica,
        replica_off,
    }
}

/// A TCP proxy on a local port to the server port it targets now: a
/// failover behind the same address. A switch drops every open connection.
struct Proxy {
    port: u16,
    target: Arc<AtomicU16>,
    epoch: watch::Sender<u64>,
}

impl Proxy {
    async fn start(target: u16) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let target = Arc::new(AtomicU16::new(target));
        let (epoch, _) = watch::channel(0u64);
        let (t, e) = (Arc::clone(&target), epoch.clone());
        tokio::spawn(async move {
            loop {
                let Ok((mut client, _)) = listener.accept().await else {
                    return;
                };
                let to = t.load(Ordering::SeqCst);
                let mut dropped = e.subscribe();
                tokio::spawn(async move {
                    let Ok(mut server) =
                        TcpStream::connect(("127.0.0.1", to)).await
                    else {
                        return;
                    };
                    tokio::select! {
                        _ = tokio::io::copy_bidirectional(&mut client, &mut server) => {}
                        _ = dropped.changed() => {}
                    }
                });
            }
        });
        Self {
            port,
            target,
            epoch,
        }
    }

    /// Point the address at `target` and drop every open connection.
    fn switch(&self, target: u16) {
        self.target.store(target, Ordering::SeqCst);
        self.epoch.send_modify(|n| *n += 1);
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

    async fn source(&self, dsn: String) -> MariadbSource {
        MariadbSource {
            id: "maria".into(),
            dsn: dsn.into(),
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
    async fn start(&self, dsn: String) -> (SourceHandle, Receiver<SourceItem>) {
        let src = self.source(dsn).await;
        let (tx, rx) =
            test_common::committing_channel(&src, &self.ckpt, &src.id, 256);
        let handle = src.run(tx, Arc::clone(&self.ckpt)).await;
        timeout(Duration::from_secs(60), handle.ready.wait())
            .await
            .expect("the source is ready");
        (handle, rx)
    }

    async fn stopped(&self, dsn: String) -> deltaforge_core::SourceResult<()> {
        let src = self.source(dsn).await;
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

/// A streamed row: its op, GTID, event id and after image.
#[derive(Debug, PartialEq)]
struct Row {
    op: &'static str,
    gtid: String,
    id: EventId,
    after: serde_json::Value,
}

fn insert(server: u32, seq: u64, id: i64, s: &str) -> Row {
    Row {
        op: "c",
        gtid: format!("0-{server}-{seq}"),
        id: EventId::mariadb_row(0, server, seq, 0),
        after: serde_json::json!({"id": id, "s": s}),
    }
}

/// The rows of the next `commits` transactions.
async fn rows(rx: &mut Receiver<SourceItem>, commits: usize) -> Vec<Row> {
    let mut out = Vec::new();
    let mut n = 0;
    while n < commits {
        let item = timeout(Duration::from_secs(60), rx.recv())
            .await
            .expect("an item in 60 s")
            .expect("the source is running");
        match item {
            SourceItem::TxBegin { .. } => {}
            SourceItem::TxCommit { .. } => n += 1,
            SourceItem::Event(ev) => out.push(Row {
                op: match ev.op {
                    deltaforge_core::Op::Create => "c",
                    deltaforge_core::Op::Update => "u",
                    deltaforge_core::Op::Delete => "d",
                    _ => "other",
                },
                gtid: ev.source.position.gtid.clone().unwrap(),
                id: ev.event_id.unwrap(),
                after: ev
                    .after
                    .as_ref()
                    .map_or(serde_json::Value::Null, test_common::row_view),
            }),
            other => panic!("unexpected {other:?}"),
        }
    }
    out
}

/// The GTID sequence number the primary gives its next transaction.
async fn next_seq(s: &Server) -> u64 {
    let mut c = s.conn().await;
    let pos: String = c
        .query_first("SELECT @@gtid_binlog_pos")
        .await
        .unwrap()
        .unwrap();
    c.disconnect().await.unwrap();
    pos.rsplit('-').next().unwrap().parse::<u64>().unwrap() + 1
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn a_restart_on_the_replica_continues_at_the_committed_position() {
    let t = topology().await;
    let f = Fixture::new();
    let (handle, mut rx) = f.start(t.primary.dsn()).await;
    let a = next_seq(&t.primary).await;
    t.primary
        .run(&["INSERT INTO db.t VALUES (1, 'on the primary')"])
        .await;
    assert_eq!(rows(&mut rx, 1).await, [insert(7, a, 1, "on the primary")]);
    handle.cancel.cancel();
    let _ = handle.join.await;
    let lineage = f.checkpoint().await.lineage;

    // Written while the source is stopped, applied by the replica.
    t.primary
        .run(&["INSERT INTO db.t VALUES (2, 'while stopped')"])
        .await;
    t.replica.caught_up(&t.primary).await;

    let (handle, mut rx) = f.start(t.replica.dsn()).await;
    assert_eq!(
        rows(&mut rx, 1).await,
        [insert(7, a + 1, 2, "while stopped")],
        "the primary's transaction, once, with its own event id"
    );
    // The replica is promoted: its own transactions continue the stream.
    t.replica
        .run(&[
            "STOP SLAVE",
            "INSERT INTO db.t VALUES (3, 'on the new primary')",
        ])
        .await;
    assert_eq!(
        rows(&mut rx, 1).await,
        [insert(8, a + 2, 3, "on the new primary")]
    );
    let cp = f.checkpoint().await;
    assert_eq!(cp.lineage, lineage, "the same topology");
    assert_eq!(cp.position.to_string(), format!("0-8-{}", a + 2));
    assert!(!handle.join.is_finished());
    handle.cancel.cancel();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn a_failover_behind_the_same_address_continues_on_the_replica() {
    let t = topology().await;
    let proxy = Proxy::start(t.primary.port).await;
    let f = Fixture::new();
    let (handle, mut rx) = f.start(dsn(proxy.port)).await;
    let a = next_seq(&t.primary).await;
    t.primary
        .run(&["INSERT INTO db.t VALUES (1, 'before')"])
        .await;
    assert_eq!(rows(&mut rx, 1).await, [insert(7, a, 1, "before")]);

    // The address now reaches the replica; the stream and the DDL reader
    // lose their connections.
    t.replica.caught_up(&t.primary).await;
    proxy.switch(t.replica.port);
    t.primary
        .run(&["INSERT INTO db.t VALUES (2, 'after')"])
        .await;
    t.replica.caught_up(&t.primary).await;
    assert_eq!(
        rows(&mut rx, 1).await,
        [insert(7, a + 1, 2, "after")],
        "the next transaction, once, read from the replica"
    );
    // A DDL on the new server: the DDL reader runs on it too.
    t.replica
        .run(&[
            "STOP SLAVE",
            "ALTER TABLE db.t ADD COLUMN n INT",
            "INSERT INTO db.t VALUES (3, 'new shape', 30)",
        ])
        .await;
    let after = rows(&mut rx, 2).await;
    assert_eq!(after.len(), 1, "{after:?}");
    assert_eq!(
        after[0].after,
        serde_json::json!({"id": 3, "s": "new shape", "n": 30})
    );
    assert_eq!(after[0].gtid, format!("0-8-{}", a + 3));
    assert!(!handle.join.is_finished());
    handle.cancel.cancel();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn a_server_without_log_slave_updates_is_refused_at_startup() {
    let t = topology().await;
    let f = Fixture::new();
    match f.stopped(t.replica_off.dsn()).await {
        Err(SourceError::Incompatible { details }) => {
            assert!(details.contains("log_slave_updates"), "{details}");
        }
        other => panic!("expected a refusal, got {other:?}"),
    }
    assert!(
        f.ckpt.get_raw("maria").await.unwrap().is_none(),
        "nothing recorded"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn a_reconnect_to_a_server_without_log_slave_updates_is_refused() {
    let t = topology().await;
    let proxy = Proxy::start(t.primary.port).await;
    let f = Fixture::new();
    let (handle, mut rx) = f.start(dsn(proxy.port)).await;
    let a = next_seq(&t.primary).await;
    t.primary
        .run(&["INSERT INTO db.t VALUES (1, 'before')"])
        .await;
    assert_eq!(rows(&mut rx, 1).await, [insert(7, a, 1, "before")]);

    t.replica_off.caught_up(&t.primary).await;
    proxy.switch(t.replica_off.port);
    t.primary
        .run(&["INSERT INTO db.t VALUES (2, 'after')"])
        .await;
    let result = timeout(Duration::from_secs(60), handle.join)
        .await
        .expect("the source stops by itself")
        .expect("the task ends");
    let message = format!("{result:?}");
    assert!(
        result.is_err() && message.contains("log_slave_updates"),
        "{message}"
    );
    // Nothing read from that server.
    while let Ok(item) = rx.try_recv() {
        assert!(
            !matches!(item, SourceItem::Event(_)),
            "an event after the switch: {item:?}"
        );
    }
    assert_eq!(
        f.checkpoint().await.position.to_string(),
        format!("0-7-{a}")
    );
}
