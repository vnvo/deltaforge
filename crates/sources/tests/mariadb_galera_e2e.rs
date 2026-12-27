//! The MariaDB source on a live Galera cluster (three MariaDB 11.4 nodes,
//! `wsrep_gtid_mode=ON`, cluster domain 100, rsync state transfer):
//!
//! - A failover to another node continues at the committed GTID position,
//!   after a restart with that node's DSN and behind the same address:
//!   nothing missed, nothing again, the same event ids. Nodes with
//!   different `server_id` give the same GTIDs, so the failover passes.
//! - A Galera node with `wsrep_gtid_mode=OFF` is refused before any event;
//!   a reconnect from a Galera node to a server that is not one is refused.
//! - A node-local transaction (`wsrep_on=OFF`) puts a domain in the
//!   position that the other nodes do not have: the failover is refused
//!   with a text that names `DISALLOW_LOCAL_GTID`.
//! - A `point_in_time` snapshot on a node while another node writes: no row
//!   lost or extra; the writer's longest commit is printed.
//!
//! ```bash
//! cargo test -p sources --test mariadb_galera_e2e -- --include-ignored --test-threads=1
//! ```

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU16, AtomicU32, Ordering};
use std::time::{Duration, Instant};

use checkpoints::{CheckpointStore, MemCheckpointStore};
use deltaforge_config::{SnapshotCfg, SnapshotMode, SnapshotStrategy};
use deltaforge_core::{
    Event, Op, Source, SourceError, SourceHandle, SourceItem,
};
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

/// The cluster domain of the write sets.
const DOMAIN: u32 = 100;

fn dsn(port: u16) -> String {
    // MariaDB 11.4 serves a self-signed certificate.
    format!("mysql://root:pw@127.0.0.1:{port}/?ssl-mode=DISABLED")
}

struct Node {
    c: ContainerAsync<GenericImage>,
    port: u16,
}

impl Node {
    /// A MariaDB server: a Galera node when `galera` holds its cluster
    /// address and whether it bootstraps the cluster; `local_domain` is its
    /// `gtid_domain_id` (node-local transactions).
    async fn start(
        network: &str,
        name: &str,
        server_id: u32,
        local_domain: u32,
        galera: Option<(&str, bool)>,
        gtid_mode: bool,
    ) -> Self {
        let mut cmd = vec![
            "--log-bin=mysql-bin".to_string(),
            "--binlog-format=ROW".into(),
            "--log-slave-updates".into(),
            format!("--server-id={server_id}"),
        ];
        if let Some((address, bootstrap)) = galera {
            cmd.extend([
                "--wsrep-on=ON".to_string(),
                "--wsrep-provider=/usr/lib/galera/libgalera_smm.so".into(),
                format!("--wsrep-cluster-address=gcomm://{address}"),
                "--wsrep-sst-method=rsync".into(),
                "--innodb-autoinc-lock-mode=2".into(),
                format!(
                    "--wsrep-gtid-mode={}",
                    if gtid_mode { "ON" } else { "OFF" }
                ),
                format!("--wsrep-gtid-domain-id={DOMAIN}"),
                format!("--gtid-domain-id={local_domain}"),
            ]);
            if bootstrap {
                cmd.push("--wsrep-new-cluster".into());
            }
        }
        let c = GenericImage::new("mariadb", test_common::mariadb_tag())
            .with_wait_for(WaitFor::message_on_stderr(
                "port: 3306  mariadb.org binary distribution",
            ))
            .with_exposed_port(3306.tcp())
            .with_env_var("MARIADB_ROOT_PASSWORD", "pw")
            .with_network(network.to_string())
            .with_container_name(name.to_string())
            .with_cmd(cmd)
            .with_startup_timeout(Duration::from_secs(180))
            .gate_owned()
            .start()
            .await
            .expect("start mariadb");
        let port = c.get_host_port_ipv4(3306).await.unwrap();
        Self { c, port }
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

    async fn gtid_pos(&self) -> String {
        let mut c = self.conn().await;
        let pos: String = c
            .query_first("SELECT @@gtid_binlog_pos")
            .await
            .unwrap()
            .unwrap();
        c.disconnect().await.unwrap();
        pos
    }

    /// Wait until the node is synced with a cluster of `size` nodes.
    async fn synced(&self, size: u32) {
        let deadline = Instant::now() + Duration::from_secs(180);
        loop {
            let opts = sources::mysql::connect_opts(&self.dsn()).unwrap();
            if let Ok(mut c) = mysql_async::Conn::new(opts).await {
                let rows: Vec<(String, String)> = c
                    .query(
                        "SHOW STATUS WHERE Variable_name IN \
                         ('wsrep_local_state_comment', 'wsrep_cluster_size')",
                    )
                    .await
                    .unwrap_or_default();
                let _ = c.disconnect().await;
                let get = |k: &str| {
                    rows.iter()
                        .find(|(n, _)| n == k)
                        .map(|(_, v)| v.clone())
                        .unwrap_or_default()
                };
                if get("wsrep_local_state_comment") == "Synced"
                    && get("wsrep_cluster_size") == size.to_string()
                {
                    return;
                }
            }
            assert!(Instant::now() < deadline, "the node did not sync");
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    /// Wait until this node's binlog has every write set of `pos` (the
    /// Galera applier does not move `gtid_slave_pos`, so `MASTER_GTID_WAIT`
    /// does not apply): each domain of `pos` at its sequence number or
    /// later.
    async fn applied(&self, pos: &str) {
        fn seqs(p: &str) -> BTreeMap<u32, u64> {
            p.split(',')
                .filter_map(|g| {
                    let mut it = g.trim().split('-');
                    let d = it.next()?.parse().ok()?;
                    let seq = it.nth(1)?.parse().ok()?;
                    Some((d, seq))
                })
                .collect()
        }
        let want = seqs(pos);
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let have = seqs(&self.gtid_pos().await);
            if want
                .iter()
                .all(|(d, s)| have.get(d).is_some_and(|h| h >= s))
            {
                return;
            }
            assert!(Instant::now() < deadline, "the node applied {pos}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

/// A network and container names of one test.
fn names() -> (String, impl Fn(&str) -> String) {
    let tag = format!(
        "{}-{}",
        std::process::id(),
        UNIQ.fetch_add(1, Ordering::Relaxed)
    );
    let network = format!("df-galera-{tag}");
    (network, move |n: &str| format!("df-galera-{n}-{tag}"))
}

/// A synced cluster of three nodes with the server ids `ids` and a local
/// domain of their own (11, 12, 13), and the captured table `db.t`.
async fn cluster(ids: [u32; 3]) -> (String, Vec<Node>) {
    cluster_with(ids, [11, 12, 13]).await
}

/// A synced cluster of three nodes with the server ids `ids` and the local
/// domains `locals`, and the captured table `db.t`.
async fn cluster_with(ids: [u32; 3], locals: [u32; 3]) -> (String, Vec<Node>) {
    let (network, name) = names();
    let all: Vec<String> = ["n1", "n2", "n3"].iter().map(|n| name(n)).collect();
    let address = all.join(",");
    let mut nodes = vec![
        Node::start(
            &network,
            &all[0],
            ids[0],
            locals[0],
            Some((&address, true)),
            true,
        )
        .await,
    ];
    nodes[0].synced(1).await;
    for (i, id) in ids.iter().enumerate().skip(1) {
        nodes.push(
            Node::start(
                &network,
                &all[i],
                *id,
                locals[i],
                Some((&address, false)),
                true,
            )
            .await,
        );
        nodes[i].synced(i as u32 + 1).await;
    }
    nodes[0]
        .run(&[
            "CREATE DATABASE db",
            "CREATE TABLE db.t(id INT PRIMARY KEY, s VARCHAR(40))",
        ])
        .await;
    let pos = nodes[0].gtid_pos().await;
    for n in &nodes[1..] {
        n.applied(&pos).await;
    }
    (network, nodes)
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

    fn switch(&self, target: u16) {
        self.target.store(target, Ordering::SeqCst);
        self.epoch.send_modify(|n| *n += 1);
    }
}

/// A TCP proxy that sends each new connection to the next of `targets` in
/// turn (a load-balancing address in front of a cluster).
async fn round_robin(targets: Vec<u16>) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let mut next = 0usize;
        loop {
            let Ok((mut client, _)) = listener.accept().await else {
                return;
            };
            let to = targets[next % targets.len()];
            next += 1;
            tokio::spawn(async move {
                if let Ok(mut server) =
                    TcpStream::connect(("127.0.0.1", to)).await
                {
                    let _ =
                        tokio::io::copy_bidirectional(&mut client, &mut server)
                            .await;
                }
            });
        }
    });
    port
}

/// A one-node cluster of its own (bootstrapped alone: another cluster
/// history), with the captured table `db.t`.
async fn lone(network: &str, name: &str) -> Node {
    let n = Node::start(network, name, 1, 21, Some((name, true)), true).await;
    n.synced(1).await;
    n.run(&[
        "CREATE DATABASE db",
        "CREATE TABLE db.t(id INT PRIMARY KEY, s VARCHAR(40))",
    ])
    .await;
    n
}

/// One source's state across runs.
struct Fixture {
    backend: ArcStorageBackend,
    ckpt: Arc<dyn CheckpointStore>,
    snapshot: SnapshotCfg,
    tables: Vec<String>,
}

impl Fixture {
    fn new() -> Self {
        Self::with_snapshot(SnapshotCfg::default())
    }

    fn with_snapshot(snapshot: SnapshotCfg) -> Self {
        test_common::init_test_tracing();
        Self {
            backend: Arc::new(MemoryStorageBackend::new()),
            ckpt: Arc::new(MemCheckpointStore::new().unwrap()),
            snapshot,
            tables: vec!["db.t".into()],
        }
    }

    async fn source(&self, dsn: String) -> MariadbSource {
        MariadbSource {
            on_schema_drift: Default::default(),
            id: "maria".into(),
            dsn: dsn.into(),
            tables: self.tables.clone(),
            tenant: "acme".into(),
            pipeline: "test".into(),
            registry: test_common::registry_on(&self.backend).await,
            registry_scope: Default::default(),
            backend: Arc::clone(&self.backend),
            type_mapping: deltaforge_core::TypeMapping::V2,
            server_id: 9100,
            limits: Default::default(),
            snapshot_cfg: self.snapshot.clone(),
            snapshot_cohort: Default::default(),
            table_options: Default::default(),
            outbox_tables: Default::default(),
            decode_workers: None,
            selection_cache_bytes: None,
            rotation: None,
        }
    }

    async fn start(&self, dsn: String) -> (SourceHandle, Receiver<SourceItem>) {
        let src = self.source(dsn).await;
        let (tx, rx) =
            test_common::committing_channel(&src, &self.ckpt, &src.id, 256);
        let handle = src.run(tx, Arc::clone(&self.ckpt)).await;
        timeout(Duration::from_secs(120), handle.ready.wait())
            .await
            .expect("the source is ready");
        (handle, rx)
    }

    /// Start a run without waiting for it to be ready (a snapshot is ready
    /// only after its rows are read).
    async fn spawn(&self, dsn: String) -> (SourceHandle, Receiver<SourceItem>) {
        let src = self.source(dsn).await;
        let (tx, rx) =
            test_common::committing_channel(&src, &self.ckpt, &src.id, 256);
        (src.run(tx, Arc::clone(&self.ckpt)).await, rx)
    }

    async fn stopped(&self, dsn: String) -> deltaforge_core::SourceResult<()> {
        let src = self.source(dsn).await;
        let (tx, _rx) =
            test_common::committing_channel(&src, &self.ckpt, &src.id, 256);
        let handle = src.run(tx, Arc::clone(&self.ckpt)).await;
        timeout(Duration::from_secs(120), handle.join)
            .await
            .expect("the source stops by itself")
            .expect("the task ends")
    }

    async fn position(&self) -> String {
        let raw = self
            .ckpt
            .get_raw("maria")
            .await
            .unwrap()
            .expect("a checkpoint");
        MariadbCheckpoint::parse(&raw).unwrap().position.to_string()
    }
}

/// A streamed row: its GTID, event id and after image.
#[derive(Debug, PartialEq)]
struct Row {
    gtid: String,
    id: String,
    after: serde_json::Value,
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
                gtid: ev.source.position.gtid.clone().unwrap(),
                id: ev.event_id.unwrap().to_string(),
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

fn after(rows: &[Row]) -> Vec<serde_json::Value> {
    rows.iter().map(|r| r.after.clone()).collect()
}

/// Every row GTID is of the cluster domain, and no GTID is read twice.
fn assert_cluster_gtids(rows: &[Row]) {
    let mut seen = BTreeSet::new();
    for r in rows {
        assert!(r.gtid.starts_with(&format!("{DOMAIN}-")), "{r:?}");
        assert!(seen.insert(r.id.clone()), "a row twice: {r:?}");
    }
}

async fn stop(handle: SourceHandle) {
    handle.cancel.cancel();
    let _ = timeout(Duration::from_secs(30), handle.join).await;
}

/// The source on node 1; node 1 stops; a restart on node 2's DSN continues
/// with the write sets of node 2 and node 3, once each.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn galera_failover_with_a_new_dsn_continues() {
    let (_net, nodes) = cluster([1, 1, 1]).await;
    let f = Fixture::new();
    let (handle, mut rx) = f.start(nodes[0].dsn()).await;
    nodes[0].run(&["INSERT INTO db.t VALUES (1, 'n1')"]).await;
    nodes[1].run(&["INSERT INTO db.t VALUES (2, 'n2')"]).await;
    let first = rows(&mut rx, 2).await;
    assert_eq!(
        after(&first),
        [
            serde_json::json!({"id": 1, "s": "n1"}),
            serde_json::json!({"id": 2, "s": "n2"})
        ]
    );
    stop(handle).await;
    let committed = f.position().await;
    nodes[0].c.stop().await.unwrap();

    nodes[2].run(&["INSERT INTO db.t VALUES (3, 'n3')"]).await;
    let (handle, mut rx) = f.start(nodes[1].dsn()).await;
    nodes[1]
        .run(&["INSERT INTO db.t VALUES (4, 'n2 again')"])
        .await;
    let next = rows(&mut rx, 2).await;
    assert_eq!(
        after(&next),
        [
            serde_json::json!({"id": 3, "s": "n3"}),
            serde_json::json!({"id": 4, "s": "n2 again"})
        ],
        "after {committed}: nothing missed, nothing again"
    );
    let all: Vec<Row> = first.into_iter().chain(next).collect();
    assert_cluster_gtids(&all);
    stop(handle).await;
}

/// The source behind a proxy on node 1; the address moves to node 2: the
/// stream and the DDL reader continue there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn galera_failover_behind_a_proxy_continues() {
    let (_net, nodes) = cluster([1, 1, 1]).await;
    let proxy = Proxy::start(nodes[0].port).await;
    let f = Fixture::new();
    let (handle, mut rx) = f.start(dsn(proxy.port)).await;
    nodes[0]
        .run(&["INSERT INTO db.t VALUES (1, 'before')"])
        .await;
    let first = rows(&mut rx, 1).await;
    assert_eq!(after(&first), [serde_json::json!({"id": 1, "s": "before"})]);

    proxy.switch(nodes[1].port);
    nodes[0]
        .run(&["INSERT INTO db.t VALUES (2, 'after')"])
        .await;
    let moved = rows(&mut rx, 1).await;
    assert_eq!(after(&moved), [serde_json::json!({"id": 2, "s": "after"})]);
    // A DDL on another node, after the stream reads on node 2: the DDL
    // reader runs there too. (A DDL that the server applied before the
    // stream's first read on the new node stops the source: the table's
    // schema at that read cannot be proven, as after any failover.)
    nodes[2]
        .run(&[
            "ALTER TABLE db.t ADD COLUMN n INT",
            "INSERT INTO db.t VALUES (3, 'new shape', 30)",
        ])
        .await;
    let next = rows(&mut rx, 2).await;
    assert_eq!(
        after(&next),
        [serde_json::json!({"id": 3, "s": "new shape", "n": 30})]
    );
    let all: Vec<Row> = first.into_iter().chain(moved).chain(next).collect();
    assert_cluster_gtids(&all);
    assert!(!handle.join.is_finished());
    stop(handle).await;
}

/// Nodes with different `server_id` write the same GTID for a write set,
/// so the failover passes exactly as with equal ids.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn different_server_ids_per_node() {
    let (_net, nodes) = cluster([1, 2, 3]).await;
    nodes[2].run(&["INSERT INTO db.t VALUES (1, 'n3')"]).await;
    let pos = nodes[2].gtid_pos().await;
    for n in &nodes[..2] {
        n.applied(&pos).await;
        assert_eq!(n.gtid_pos().await, pos, "the same GTID on every node");
    }
    let f = Fixture::new();
    let (handle, mut rx) = f.start(nodes[0].dsn()).await;
    nodes[1].run(&["INSERT INTO db.t VALUES (2, 'n2')"]).await;
    let first = rows(&mut rx, 1).await;
    stop(handle).await;
    nodes[1]
        .run(&["INSERT INTO db.t VALUES (3, 'while stopped')"])
        .await;
    let (handle, mut rx) = f.start(nodes[2].dsn()).await;
    let next = rows(&mut rx, 1).await;
    assert_eq!(
        after(&next),
        [serde_json::json!({"id": 3, "s": "while stopped"})]
    );
    let all: Vec<Row> = first.into_iter().chain(next).collect();
    assert_cluster_gtids(&all);
    stop(handle).await;
}

/// A Galera node with `wsrep_gtid_mode=OFF` is refused before any event.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn a_galera_node_without_wsrep_gtid_mode_is_refused() {
    let (network, name) = names();
    let n1 = name("off");
    let node =
        Node::start(&network, &n1, 1, 11, Some((&n1, true)), false).await;
    node.synced(1).await;
    node.run(&[
        "CREATE DATABASE db",
        "CREATE TABLE db.t(id INT PRIMARY KEY, s VARCHAR(40))",
    ])
    .await;
    let f = Fixture::new();
    match f.stopped(node.dsn()).await {
        Err(SourceError::Incompatible { details }) => {
            assert!(details.contains("wsrep_gtid_mode=ON"), "{details}")
        }
        other => panic!("expected a refusal, got {other:?}"),
    }
    assert!(
        f.ckpt.get_raw("maria").await.unwrap().is_none(),
        "nothing recorded"
    );
}

/// A reconnect from a Galera node to a server that is not one: refused as
/// another topology, nothing read from it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn a_switch_to_a_non_galera_server_is_refused() {
    let (network, nodes) = cluster([1, 1, 1]).await;
    let (_, name) = names();
    let plain = Node::start(&network, &name("plain"), 7, 0, None, true).await;
    plain
        .run(&[
            "CREATE DATABASE db",
            "CREATE TABLE db.t(id INT PRIMARY KEY, s VARCHAR(40))",
            // A domain the position has, so only the cluster check refuses.
            &format!("SET SESSION gtid_domain_id = {DOMAIN}"),
            "SET SESSION gtid_seq_no = 1000",
            "INSERT INTO db.t VALUES (99, 'plain')",
        ])
        .await;
    let proxy = Proxy::start(nodes[0].port).await;
    let f = Fixture::new();
    let (handle, mut rx) = f.start(dsn(proxy.port)).await;
    nodes[0]
        .run(&["INSERT INTO db.t VALUES (1, 'before')"])
        .await;
    rows(&mut rx, 1).await;
    let committed = f.position().await;

    proxy.switch(plain.port);
    nodes[0]
        .run(&["INSERT INTO db.t VALUES (2, 'after')"])
        .await;
    let result = timeout(Duration::from_secs(60), handle.join)
        .await
        .expect("the source stops by itself")
        .expect("the task ends");
    // The stream or the DDL reader meets the server first; either stops
    // the source with the cluster refusal.
    let message = format!("{result:?}");
    assert!(result.is_err() && message.contains("Galera"), "{message}");
    while let Ok(item) = rx.try_recv() {
        assert!(
            !matches!(item, SourceItem::Event(_)),
            "an event after the switch: {item:?}"
        );
    }
    assert_eq!(f.position().await, committed);
}

/// A node-local write (`wsrep_on=OFF`) on node 1 is captured with its own
/// domain; a restart on node 2, which never had that domain, is refused
/// with the Galera text.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn a_node_local_domain_refuses_the_failover() {
    let (_net, nodes) = cluster([1, 1, 1]).await;
    let f = Fixture::new();
    let (handle, mut rx) = f.start(nodes[0].dsn()).await;
    nodes[0]
        .run(&[
            "SET SESSION wsrep_on = OFF",
            "INSERT INTO db.t VALUES (1, 'local')",
        ])
        .await;
    let local = rows(&mut rx, 1).await;
    assert!(local[0].gtid.starts_with("11-"), "{local:?}");
    stop(handle).await;
    assert!(f.position().await.contains("11-"), "the local domain");

    match f.stopped(nodes[1].dsn()).await {
        Err(SourceError::Lineage { details }) => {
            assert!(details.contains("DISALLOW_LOCAL_GTID"), "{details}");
            assert!(details.contains("node-local"), "{details}");
        }
        other => panic!("expected a refusal, got {other:?}"),
    }
}

/// A `point_in_time` snapshot on node 1 while node 2 writes: the sink ends
/// with exactly the cluster's rows; the writer's longest commit is printed
/// (the commit block can pause the cluster through flow control).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn a_point_in_time_snapshot_on_a_galera_node_under_writes() {
    let (_net, nodes) = cluster([1, 1, 1]).await;
    let values: Vec<String> =
        (1..=2_000).map(|i| format!("({i}, 'seed')")).collect();
    nodes[0]
        .run(&[&format!("INSERT INTO db.t VALUES {}", values.join(","))])
        .await;
    let f = Fixture::with_snapshot(SnapshotCfg {
        mode: SnapshotMode::Initial,
        strategy: SnapshotStrategy::PointInTime,
        chunk_size: 100,
        ..Default::default()
    });
    let mut writer = nodes[1].conn().await;
    let writes = tokio::spawn(async move {
        let mut longest = Duration::ZERO;
        for i in 5_001..7_000 {
            let t = Instant::now();
            writer
                .query_drop(format!("INSERT INTO db.t VALUES ({i}, 'w')"))
                .await
                .unwrap();
            longest = longest.max(t.elapsed());
        }
        writer
            .query_drop("INSERT INTO db.t VALUES (9999, 'end')")
            .await
            .unwrap();
        longest
    });
    let (handle, mut rx) = f.spawn(nodes[0].dsn()).await;
    let mut held = BTreeMap::<i64, usize>::new();
    let deadline = Instant::now() + Duration::from_secs(180);
    while !held.contains_key(&9999) {
        assert!(Instant::now() < deadline, "the end marker in 180 s");
        if let Ok(Some(SourceItem::Event(e))) =
            timeout(Duration::from_millis(200), rx.recv()).await
        {
            let e: Event = *e;
            let id = e
                .after
                .as_ref()
                .map(test_common::row_view)
                .and_then(|v| v.get("id").and_then(|x| x.as_i64()))
                .expect("a row id");
            assert_ne!(e.op, Op::Delete);
            *held.entry(id).or_default() += 1;
        }
    }
    let longest = writes.await.unwrap();
    println!("galera point_in_time: writer's longest commit {longest:?}");
    let mut c = nodes[0].conn().await;
    let ids: Vec<i64> =
        c.query("SELECT id FROM db.t ORDER BY id").await.unwrap();
    c.disconnect().await.unwrap();
    let got: Vec<i64> = held.keys().copied().collect();
    assert_eq!(got, ids, "no lost or extra row");
    stop(handle).await;
}

/// The default setup where every node has the same `gtid_domain_id`: node
/// 1's node-local GTID 11-1-1 is in the position, and node 2 has its own,
/// other, 11-1-1. A restart on node 2 is refused (before, the position
/// check passed: node 2 has domain 11).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn a_shared_local_domain_refuses_the_failover() {
    let (_net, nodes) = cluster_with([1, 1, 1], [11, 11, 11]).await;
    let f = Fixture::new();
    let (handle, mut rx) = f.start(nodes[0].dsn()).await;
    nodes[0]
        .run(&[
            "SET SESSION wsrep_on = OFF",
            "INSERT INTO db.t VALUES (1, 'n1 local')",
        ])
        .await;
    let local = rows(&mut rx, 1).await;
    assert!(local[0].gtid.starts_with("11-"), "{local:?}");
    stop(handle).await;
    nodes[1]
        .run(&[
            "SET SESSION wsrep_on = OFF",
            "INSERT INTO db.t VALUES (2, 'n2 local')",
        ])
        .await;
    assert!(
        nodes[1].gtid_pos().await.contains("11-"),
        "node 2 has domain 11"
    );
    match f.stopped(nodes[1].dsn()).await {
        Err(SourceError::Lineage { details }) => {
            assert!(details.contains("same gtid_domain_id"), "{details}")
        }
        other => panic!("expected a refusal, got {other:?}"),
    }
}

/// A restart on a node of another cluster (the same cluster domain, its own
/// bootstrap), or on a server that is not a Galera node: refused from the
/// recorded server, before any event. A refused server is not recorded: a
/// restart on the first cluster continues.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn a_restart_on_another_cluster_or_a_plain_server_is_refused() {
    let (network, name) = names();
    let a = lone(&network, &name("a")).await;
    let b = lone(&network, &name("b")).await;
    let plain = Node::start(&network, &name("plain"), 7, 0, None, true).await;
    plain
        .run(&[
            "CREATE DATABASE db",
            "CREATE TABLE db.t(id INT PRIMARY KEY, s VARCHAR(40))",
            // The cluster domain, so only the Galera check refuses.
            &format!("SET SESSION gtid_domain_id = {DOMAIN}"),
            "INSERT INTO db.t VALUES (99, 'plain')",
        ])
        .await;
    let f = Fixture::new();
    let (handle, mut rx) = f.start(a.dsn()).await;
    a.run(&["INSERT INTO db.t VALUES (1, 'a')"]).await;
    rows(&mut rx, 1).await;
    stop(handle).await;
    let committed = f.position().await;

    match f.stopped(b.dsn()).await {
        Err(SourceError::Lineage { details }) => {
            assert!(details.contains("another cluster"), "{details}")
        }
        other => panic!("expected a refusal, got {other:?}"),
    }
    match f.stopped(plain.dsn()).await {
        Err(SourceError::Lineage { details }) => {
            assert!(details.contains("not a Galera node"), "{details}")
        }
        other => panic!("expected a refusal, got {other:?}"),
    }
    assert_eq!(f.position().await, committed);

    let (handle, mut rx) = f.start(a.dsn()).await;
    a.run(&["INSERT INTO db.t VALUES (2, 'a again')"]).await;
    assert_eq!(
        after(&rows(&mut rx, 1).await),
        [serde_json::json!({"id": 2, "s": "a again"})]
    );
    stop(handle).await;
}

/// A `point_in_time` snapshot through an address that spreads connections
/// over two nodes: the workers are not all on the commit block's node, so
/// the snapshot is refused before it reads a row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn a_point_in_time_snapshot_through_a_round_robin_address_is_refused() {
    let (_net, nodes) = cluster([1, 1, 1]).await;
    let mut tables = vec!["db.t".to_string()];
    for t in ["u", "v", "w"] {
        nodes[0]
            .run(&[&format!(
                "CREATE TABLE db.{t}(id INT PRIMARY KEY, s VARCHAR(40))"
            )])
            .await;
        tables.push(format!("db.{t}"));
    }
    let pos = nodes[0].gtid_pos().await;
    nodes[1].applied(&pos).await;
    let mut f = Fixture::with_snapshot(SnapshotCfg {
        mode: SnapshotMode::Initial,
        strategy: SnapshotStrategy::PointInTime,
        max_parallel_tables: 4,
        ..Default::default()
    });
    f.tables = tables;
    let port = round_robin(vec![nodes[0].port, nodes[1].port]).await;
    let result = f.stopped(dsn(port)).await;
    let message = format!("{result:?}");
    assert!(
        result.is_err() && message.contains("spreads connections"),
        "{message}"
    );
}
