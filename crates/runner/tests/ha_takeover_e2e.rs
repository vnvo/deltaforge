//! HA takeover under a continuous write load, through the real `deltaforge`
//! binary: an active and a `--standby` server share one PostgreSQL state
//! store and the same pipeline config; each pipeline has an exactly-once
//! Kafka sink and an at-least-once Kafka sink. The active server is killed
//! (SIGKILL) or frozen past its lease (SIGSTOP) while rows are written. The
//! standby takes over, and:
//!
//! - every source row is in the at-least-once topic;
//! - a `read_committed` consumer sees every row in the exactly-once topic
//!   exactly once, also when the standby replays rows the old server had
//!   committed to Kafka but not to the store, and when the old server was
//!   frozen with a delivery open (it exits with the gate-lost status when it
//!   wakes up; the producer fence itself is proven in
//!   `sinks/tests/kafka_exactly_once.rs`);
//! - PostgreSQL source: the standby takes the replication slot over once
//!   the old server's replication connection closes (at once after a crash;
//!   after a freeze, when the old server stops).
//!
//! `#[ignore]`d: requires docker.
#![cfg(unix)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{Duration, Instant};

use ctor::dtor;
use gate_ownership::GateOwned;
use mysql_async::prelude::Queryable;
use rdkafka::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::Message;
use storage::ArcStorageBackend;
use storage::adapters::store_gate::{self, GateRole, GateState};
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};
use tokio_postgres::NoTls;

const KAFKA_NAME: &str = "df-ha-e2e-kafka";
const KAFKA_PORT: u16 = 9397;
const PW: &str = "pw";
/// The lease of both servers (`--gate-ttl`).
const TTL: Duration = Duration::from_secs(5);
/// Rows written by each test, one source transaction each.
const ROWS: i64 = 3_000;
/// The active server is stopped once this many rows are written.
/// How long the frozen PostgreSQL active server holds the slot after the
/// takeover (a host loss holds it until `wal_sender_timeout`, 60 s).
const SLOT_HELD: Duration = Duration::from_secs(45);
const STOP_AT: i64 = 1_000;

static IDS: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

#[dtor]
fn cleanup() {
    for id in IDS.lock().unwrap().iter() {
        Command::new("docker").args(["rm", "-f", id]).output().ok();
    }
}

fn brokers() -> String {
    format!("localhost:{KAFKA_PORT}")
}

// ---- containers -------------------------------------------------------------

async fn kafka() -> ContainerAsync<GenericImage> {
    Command::new("docker")
        .args(["rm", "-f", KAFKA_NAME])
        .output()
        .ok();
    let c = GenericImage::new("confluentinc/cp-kafka", "7.5.0")
        .with_wait_for(WaitFor::Duration {
            length: Duration::from_secs(15),
        })
        .with_container_name(KAFKA_NAME)
        .with_env_var("KAFKA_NODE_ID", "1")
        .with_env_var("KAFKA_PROCESS_ROLES", "broker,controller")
        .with_env_var("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:29093")
        .with_env_var(
            "KAFKA_LISTENERS",
            format!(
                "PLAINTEXT://0.0.0.0:29092,CONTROLLER://0.0.0.0:29093,\
                 EXTERNAL://0.0.0.0:{KAFKA_PORT}"
            ),
        )
        .with_env_var(
            "KAFKA_ADVERTISED_LISTENERS",
            format!(
                "PLAINTEXT://localhost:29092,EXTERNAL://localhost:{KAFKA_PORT}"
            ),
        )
        .with_env_var(
            "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP",
            "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT,EXTERNAL:PLAINTEXT",
        )
        .with_env_var("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER")
        .with_env_var("KAFKA_INTER_BROKER_LISTENER_NAME", "PLAINTEXT")
        .with_env_var("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1")
        .with_env_var("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
        .with_env_var("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1")
        .with_env_var("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
        .with_env_var("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "true")
        .with_env_var("CLUSTER_ID", "MkU3OEVBNTcwNTJENDM2Qj")
        .with_mapped_port(KAFKA_PORT, KAFKA_PORT.tcp())
        .gate_owned()
        .start()
        .await
        .expect("start kafka");
    IDS.lock().unwrap().push(c.id().to_string());
    c
}

async fn mysql() -> ContainerAsync<GenericImage> {
    let c = GenericImage::new("mysql", "8.4")
        .with_wait_for(WaitFor::message_on_stderr(
            "ready for connections. Version: '8.4",
        ))
        .with_env_var("MYSQL_ROOT_PASSWORD", PW)
        .with_cmd(vec![
            "--server-id=61",
            "--log-bin=mysql-bin",
            "--binlog-format=ROW",
            "--binlog-row-image=FULL",
            "--gtid-mode=ON",
            "--enforce-gtid-consistency=ON",
        ])
        .gate_owned()
        .start()
        .await
        .expect("start mysql");
    IDS.lock().unwrap().push(c.id().to_string());
    c
}

/// One PostgreSQL for the state store (database `store`) and, in the
/// PostgreSQL test, the source (database `postgres`).
async fn postgres() -> (ContainerAsync<GenericImage>, u16) {
    let c = GenericImage::new("postgres", "17")
        .with_wait_for(WaitFor::message_on_stderr("database system is ready"))
        .with_env_var("POSTGRES_PASSWORD", PW)
        .with_cmd(["postgres", "-c", "wal_level=logical"])
        .gate_owned()
        .start()
        .await
        .expect("start postgres");
    IDS.lock().unwrap().push(c.id().to_string());
    let port = c.get_host_port_ipv4(5432).await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        match tokio_postgres::connect(&pg_dsn(port, "postgres"), NoTls).await {
            Ok((client, conn)) => {
                tokio::spawn(conn);
                client.batch_execute("CREATE DATABASE store").await.unwrap();
                break;
            }
            Err(e) => {
                assert!(Instant::now() < deadline, "postgres: {e}");
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    }
    (c, port)
}

fn pg_dsn(port: u16, db: &str) -> String {
    format!(
        "host=127.0.0.1 port={port} user=postgres password={PW} \
         dbname={db} sslmode=disable"
    )
}

async fn pg(port: u16) -> tokio_postgres::Client {
    let (c, conn) = tokio_postgres::connect(&pg_dsn(port, "postgres"), NoTls)
        .await
        .unwrap();
    tokio::spawn(conn);
    c
}

async fn mysql_dsn(m: &ContainerAsync<GenericImage>) -> String {
    let port = m.get_host_port_ipv4(3306).await.unwrap();
    format!("mysql://root:{PW}@127.0.0.1:{port}/?ssl-mode=DISABLED")
}

// ---- servers ----------------------------------------------------------------

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// A `--standby` server on the PostgreSQL store `store`, with the pipeline
/// config `config`.
struct Server {
    child: Child,
    api: String,
    log: PathBuf,
}

impl Server {
    fn start(store: &str, config: &Path, dir: &Path, name: &str) -> Self {
        let api = free_port();
        let log = dir.join(format!("{name}.log"));
        let child = Command::new(env!("CARGO_BIN_EXE_runner"))
            .arg("--config")
            .arg(config)
            .args([
                "--standby",
                "--gate-ttl",
                &TTL.as_secs().to_string(),
                "--api-addr",
                &format!("127.0.0.1:{api}"),
                "--metrics-addr",
                &format!("127.0.0.1:{}", free_port()),
                "--storage-backend",
                "postgres",
            ])
            .env("DELTAFORGE_STORAGE_DSN", store)
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(&log).unwrap())
            .spawn()
            .expect("spawn server");
        Self {
            child,
            api: format!("http://127.0.0.1:{api}"),
            log,
        }
    }

    fn log(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    fn signal(&self, sig: &str) {
        let ok = Command::new("kill")
            .args([sig, &self.child.id().to_string()])
            .status()
            .unwrap()
            .success();
        assert!(ok, "kill {sig}");
    }

    fn wait_exit(&mut self) -> std::process::ExitStatus {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return status;
            }
            assert!(Instant::now() < deadline, "no exit:\n{}", self.log());
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// `GET path` on the API: the status, or `None` when it does not answer.
    async fn status_of(&self, path: &str) -> Option<u16> {
        http()
            .get(format!("{}{path}", self.api))
            .send()
            .await
            .ok()
            .map(|r| r.status().as_u16())
    }

    /// Wait until `/ready` is 200: this server holds the gate and runs
    /// every pipeline.
    async fn wait_ready(&self) {
        let deadline = Instant::now() + Duration::from_secs(120);
        while self.status_of("/ready").await != Some(200) {
            assert!(Instant::now() < deadline, "never ready:\n{}", self.log());
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Wait until the API answers `/health`.
    async fn wait_api(&self) {
        let deadline = Instant::now() + Duration::from_secs(30);
        while self.status_of("/health").await != Some(200) {
            assert!(Instant::now() < deadline, "no API:\n{}", self.log());
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn http() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap()
}

async fn wait_for_holder(b: &ArcStorageBackend, pid: u32) {
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        if let GateState::Held(h) = store_gate::status(b).await.unwrap()
            && h.role == GateRole::Server
            && h.pid == pid
        {
            return;
        }
        assert!(Instant::now() < deadline, "{pid} never took the gate");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The pipeline config directory with `yaml` as its only pipeline.
fn config_dir(dir: &Path, yaml: &str) -> PathBuf {
    let config = dir.join("pipelines");
    std::fs::create_dir(&config).unwrap();
    std::fs::write(config.join("pipeline.yaml"), yaml).unwrap();
    config
}

/// The sinks of every pipeline: exactly-once to `<prefix>_once`, at least
/// once to `<prefix>_plain`.
fn sinks_yaml(prefix: &str) -> String {
    format!(
        r#"  sinks:
    - type: kafka
      config:
        id: once
        brokers: "{brokers}"
        client_conf: {{security.protocol: plaintext}}
        topic: {prefix}_once
        envelope: {{type: native}}
        exactly_once: true
        progress_topic: {prefix}_progress
    - type: kafka
      config:
        id: plain
        brokers: "{brokers}"
        client_conf: {{security.protocol: plaintext}}
        topic: {prefix}_plain
        envelope: {{type: native}}
"#,
        brokers = brokers()
    )
}

// ---- topics -----------------------------------------------------------------

/// The row id of a native-envelope record.
fn row_id(payload: &[u8]) -> i64 {
    let v: serde_json::Value = serde_json::from_slice(payload).unwrap();
    let after = if v.get("after").is_some() {
        &v["after"]
    } else {
        &v["payload"]["after"]
    };
    after["id"]
        .as_i64()
        .or_else(|| after["id"].as_str().and_then(|s| s.parse().ok()))
        .unwrap_or_else(|| panic!("no row id in {v}"))
}

/// How many times each row id is in `topic`, read `read_committed`, once
/// every id up to `rows` arrived and the topic stayed quiet.
async fn ids_in(topic: &str, rows: i64) -> BTreeMap<i64, usize> {
    let c: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .set("group.id", format!("ha-e2e-{}", uuid::Uuid::new_v4()))
        .set("auto.offset.reset", "earliest")
        .set("enable.auto.commit", "false")
        .set("isolation.level", "read_committed")
        .create()
        .unwrap();
    c.subscribe(&[topic]).unwrap();
    let deadline = Instant::now() + Duration::from_secs(180);
    let mut seen = BTreeMap::new();
    loop {
        let all = seen.len() as i64 == rows;
        let quiet = Duration::from_secs(if all { 5 } else { 1 });
        match tokio::time::timeout(quiet, c.recv()).await {
            Ok(Ok(m)) => {
                *seen.entry(row_id(m.payload().unwrap())).or_insert(0) += 1;
            }
            Ok(Err(rdkafka::error::KafkaError::MessageConsumption(
                rdkafka::types::RDKafkaErrorCode::UnknownTopicOrPartition,
            ))) => {
                assert!(Instant::now() < deadline, "{topic} never appeared");
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            Ok(Err(e)) => panic!("consume {topic}: {e}"),
            Err(_) if all => return seen,
            Err(_) => assert!(
                Instant::now() < deadline,
                "{topic}: {} of {rows} rows",
                seen.len()
            ),
        }
    }
}

/// Every row 1 to `rows` at least once in the at-least-once topic, and
/// exactly once in the exactly-once topic. Returns how many rows the
/// at-least-once topic has more than once.
async fn assert_delivered(prefix: &str, rows: i64) -> usize {
    let plain = ids_in(&format!("{prefix}_plain"), rows).await;
    let missing: Vec<i64> =
        (1..=rows).filter(|i| !plain.contains_key(i)).collect();
    assert!(missing.is_empty(), "rows lost: {missing:?}");
    let again = plain.values().filter(|n| **n > 1).count();
    eprintln!("{prefix}: {again} rows delivered again to the plain topic");

    let once = ids_in(&format!("{prefix}_once"), rows).await;
    let wrong: BTreeMap<i64, usize> =
        once.into_iter().filter(|(_, n)| *n != 1).collect();
    assert!(wrong.is_empty(), "not exactly once: {wrong:?}");
    again
}

fn docker(args: &[&str]) {
    let out = Command::new("docker").args(args).output().unwrap();
    assert!(out.status.success(), "docker {args:?}: {out:?}");
}

/// The stored position of sink `sink` of source `source`.
async fn position(b: &ArcStorageBackend, source: &str, sink: &str) -> Vec<u8> {
    use checkpoints::CheckpointStore;
    storage::BackendCheckpointStore::new(Arc::clone(b))
        .get_raw(&format!("{source}::sink::{sink}"))
        .await
        .unwrap()
        .unwrap_or_else(|| panic!("no position of {source} {sink}"))
}

/// Put `pos` back as the stored position of every sink of `source`.
async fn put_back(b: &ArcStorageBackend, source: &str, pos: &[u8]) {
    use checkpoints::CheckpointStore;
    let store = storage::BackendCheckpointStore::new(Arc::clone(b));
    for sink in ["once", "plain"] {
        store
            .put_raw(&format!("{source}::sink::{sink}"), pos)
            .await
            .unwrap();
    }
}

// ---- writers ----------------------------------------------------------------

/// Write rows 1 to [`ROWS`] (one transaction each) with `write`, counting
/// them in `written`.
fn writer<F, Fut>(
    written: Arc<AtomicI64>,
    write: F,
) -> tokio::task::JoinHandle<()>
where
    F: Fn(i64) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send,
{
    tokio::spawn(async move {
        for i in 1..=ROWS {
            write(i).await;
            written.store(i, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
}

async fn until_written(written: &AtomicI64, n: i64) {
    let deadline = Instant::now() + Duration::from_secs(120);
    while written.load(Ordering::SeqCst) < n {
        assert!(Instant::now() < deadline, "the writer is stuck");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

// ---- MySQL ------------------------------------------------------------------

struct MySqlRig {
    _kafka: ContainerAsync<GenericImage>,
    mysql: ContainerAsync<GenericImage>,
    _pg: ContainerAsync<GenericImage>,
    store: String,
    backend: ArcStorageBackend,
    config: PathBuf,
    dir: tempfile::TempDir,
}

async fn mysql_rig(prefix: &str) -> MySqlRig {
    let (kafka, mysql, (pg, pg_port)) =
        tokio::join!(kafka(), mysql(), postgres());
    let dsn = mysql_dsn(&mysql).await;
    let mut c =
        mysql_async::Conn::new(sources::mysql::connect_opts(&dsn).unwrap())
            .await
            .unwrap();
    c.query_drop("CREATE DATABASE shop").await.unwrap();
    c.query_drop("CREATE TABLE shop.t (id INT PRIMARY KEY, v VARCHAR(16))")
        .await
        .unwrap();
    c.disconnect().await.ok();

    let dir = tempfile::tempdir().unwrap();
    let config = config_dir(
        dir.path(),
        &format!(
            r#"apiVersion: deltaforge/v1
kind: Pipeline
metadata: {{name: ha, tenant: t}}
spec:
  source:
    type: mysql
    config:
      id: src-ha
      dsn: "{dsn}"
      tables: [shop.t]
      snapshot: {{mode: never}}
  processors: []
{sinks}"#,
            sinks = sinks_yaml(prefix)
        ),
    );
    let store = pg_dsn(pg_port, "store");
    let backend: ArcStorageBackend =
        storage::PostgresStorageBackend::connect(&store)
            .await
            .unwrap();
    MySqlRig {
        _kafka: kafka,
        mysql,
        _pg: pg,
        store,
        backend,
        config,
        dir,
    }
}

async fn mysql_writer(
    m: &ContainerAsync<GenericImage>,
    written: Arc<AtomicI64>,
) -> tokio::task::JoinHandle<()> {
    let pool = mysql_async::Pool::new(
        sources::mysql::connect_opts(&mysql_dsn(m).await).unwrap(),
    );
    writer(written, move |i| {
        let pool = pool.clone();
        async move {
            pool.get_conn()
                .await
                .unwrap()
                .query_drop(format!("INSERT INTO shop.t VALUES ({i}, 'v{i}')"))
                .await
                .unwrap();
        }
    })
}

/// MySQL source: the active server is killed under load, in the crash
/// window between its Kafka commits and its store writes (both sinks'
/// stored positions are put back to an older one before the standby looks).
/// The standby takes over within the lease plus a bound and replays from
/// the older position: the at-least-once topic has the replayed rows again,
/// no row is lost, and the exactly-once topic has every row once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn mysql_a_killed_active_under_load_is_taken_over_without_loss() {
    let rig = mysql_rig("hak").await;
    let mut active =
        Server::start(&rig.store, &rig.config, rig.dir.path(), "active");
    wait_for_holder(&rig.backend, active.child.id()).await;
    active.wait_ready().await;
    let standby =
        Server::start(&rig.store, &rig.config, rig.dir.path(), "standby");
    standby.wait_api().await;

    let written = Arc::new(AtomicI64::new(0));
    let w = mysql_writer(&rig.mysql, Arc::clone(&written)).await;
    until_written(&written, STOP_AT / 2).await;
    let older = position(&rig.backend, "src-ha", "plain").await;
    until_written(&written, STOP_AT).await;
    active.signal("-KILL");
    active.wait_exit();
    let killed = Instant::now();
    put_back(&rig.backend, "src-ha", &older).await;
    wait_for_holder(&rig.backend, standby.child.id()).await;
    let gate = killed.elapsed();
    standby.wait_ready().await;
    let ready = killed.elapsed();
    eprintln!("SIGKILL takeover: gate after {gate:?}, ready after {ready:?}");
    assert!(gate < TTL * 2, "took the gate after {gate:?}");

    w.await.unwrap();
    let again = assert_delivered("hak", ROWS).await;
    assert!(again > 0, "the standby replayed from the older position");
}

/// MySQL source: the active server is frozen past its lease under load,
/// with a delivery open (the broker is paused while the server delivers,
/// then the server is frozen and the broker resumed). The standby takes
/// over and delivers the open delivery's rows again; no row is lost, the
/// exactly-once topic has every row once, and `read_committed` consumers
/// are not held back by a transaction of the old server. When the frozen
/// server wakes up it exits with the gate-lost status. (That the new
/// producer fences the old one is proven by the sinks suite: the frozen
/// server's transaction does not reach the broker here.)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn mysql_a_frozen_active_under_load_is_fenced() {
    let rig = mysql_rig("haf").await;
    let mut active =
        Server::start(&rig.store, &rig.config, rig.dir.path(), "active");
    wait_for_holder(&rig.backend, active.child.id()).await;
    active.wait_ready().await;
    let standby =
        Server::start(&rig.store, &rig.config, rig.dir.path(), "standby");
    standby.wait_api().await;

    let written = Arc::new(AtomicI64::new(0));
    let w = mysql_writer(&rig.mysql, Arc::clone(&written)).await;
    until_written(&written, STOP_AT).await;
    // The next delivery begins a transaction that cannot complete.
    docker(&["pause", KAFKA_NAME]);
    tokio::time::sleep(Duration::from_secs(2)).await;
    active.signal("-STOP");
    docker(&["unpause", KAFKA_NAME]);
    let frozen = Instant::now();
    wait_for_holder(&rig.backend, standby.child.id()).await;
    standby.wait_ready().await;
    eprintln!("SIGSTOP takeover: ready after {:?}", frozen.elapsed());

    // The standby delivers while the old server is still frozen.
    until_written(&written, ROWS * 2 / 3).await;
    active.signal("-CONT");
    let status = active.wait_exit();
    assert_eq!(
        status.code(),
        Some(runner::EXIT_STORE_GATE_LOST),
        "{}",
        active.log()
    );

    w.await.unwrap();
    // An open transaction that was not fenced keeps read_committed
    // consumers before it until it times out (60 s).
    let done = Instant::now();
    assert_delivered("haf", ROWS).await;
    assert!(
        done.elapsed() < Duration::from_secs(30),
        "rows visible only after {:?}",
        done.elapsed()
    );
    let GateState::Held(h) = store_gate::status(&rig.backend).await.unwrap()
    else {
        panic!("the standby holds the gate");
    };
    assert_eq!(h.pid, standby.child.id());
}

// ---- PostgreSQL -------------------------------------------------------------

struct PgRig {
    _kafka: ContainerAsync<GenericImage>,
    _pg: ContainerAsync<GenericImage>,
    pg_port: u16,
    store: String,
    backend: ArcStorageBackend,
    config: PathBuf,
    dir: tempfile::TempDir,
}

async fn pg_rig(prefix: &str) -> PgRig {
    let (kafka, (pg_c, pg_port)) = tokio::join!(kafka(), postgres());
    let c = pg(pg_port).await;
    c.batch_execute(
        "CREATE TABLE orders (id INT PRIMARY KEY, v TEXT);
         CREATE PUBLICATION ha_pub FOR TABLE orders;",
    )
    .await
    .unwrap();
    sources::postgres::postgres_publication::register(
        &c,
        &["ha_pub".to_string()],
    )
    .await
    .unwrap();

    let dir = tempfile::tempdir().unwrap();
    let config = config_dir(
        dir.path(),
        &format!(
            r#"apiVersion: deltaforge/v1
kind: Pipeline
metadata: {{name: ha, tenant: t}}
spec:
  source:
    type: postgres
    config:
      id: pg-ha
      dsn: "{dsn}"
      slot: ha_slot
      publication: ha_pub
      tables: [public.orders]
      snapshot: {{mode: never}}
  processors: []
{sinks}"#,
            dsn = pg_dsn(pg_port, "postgres"),
            sinks = sinks_yaml(prefix)
        ),
    );
    let store = pg_dsn(pg_port, "store");
    let backend: ArcStorageBackend =
        storage::PostgresStorageBackend::connect(&store)
            .await
            .unwrap();
    PgRig {
        _kafka: kafka,
        _pg: pg_c,
        pg_port,
        store,
        backend,
        config,
        dir,
    }
}

async fn pg_writer(
    port: u16,
    written: Arc<AtomicI64>,
) -> tokio::task::JoinHandle<()> {
    let c = Arc::new(pg(port).await);
    writer(written, move |i| {
        let c = Arc::clone(&c);
        async move {
            c.execute(
                "INSERT INTO orders VALUES ($1, 'v')",
                &[&i32::try_from(i).unwrap()],
            )
            .await
            .unwrap();
        }
    })
}

/// The pid of the backend that streams the slot, if it is active.
async fn slot_pid(port: u16) -> Option<i32> {
    pg(port)
        .await
        .query_one(
            "SELECT active_pid FROM pg_replication_slots \
             WHERE slot_name = 'ha_slot'",
            &[],
        )
        .await
        .unwrap()
        .get(0)
}

/// PostgreSQL source: the active server is killed under load; its
/// replication connection closes with it, and the standby takes the slot
/// over and loses no row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn postgres_a_killed_active_under_load_hands_the_slot_over() {
    let rig = pg_rig("hpk").await;
    let mut active =
        Server::start(&rig.store, &rig.config, rig.dir.path(), "active");
    wait_for_holder(&rig.backend, active.child.id()).await;
    active.wait_ready().await;
    let standby =
        Server::start(&rig.store, &rig.config, rig.dir.path(), "standby");
    standby.wait_api().await;
    let old_walsender = slot_pid(rig.pg_port).await.expect("the slot streams");

    let written = Arc::new(AtomicI64::new(0));
    let w = pg_writer(rig.pg_port, Arc::clone(&written)).await;
    until_written(&written, STOP_AT).await;
    active.signal("-KILL");
    active.wait_exit();
    let killed = Instant::now();
    wait_for_holder(&rig.backend, standby.child.id()).await;
    standby.wait_ready().await;
    eprintln!(
        "SIGKILL takeover (PostgreSQL): ready after {:?}",
        killed.elapsed()
    );

    w.await.unwrap();
    assert_delivered("hpk", ROWS).await;
    let new_walsender = slot_pid(rig.pg_port).await;
    assert!(
        new_walsender.is_some() && new_walsender != Some(old_walsender),
        "the standby streams the slot ({new_walsender:?}, old {old_walsender})"
    );
}

/// PostgreSQL source: the active server is frozen past its lease under
/// load. Its replication connection stays open, so the standby takes the
/// gate but cannot stream the slot yet; it keeps trying. When the frozen
/// server wakes up it exits with the gate-lost status, the slot is free,
/// and the standby streams every row. The slot is held for 45 seconds, as
/// a host loss holds it until `wal_sender_timeout`: the standby must still
/// start soon after it is free (its retries do not back off for long).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn postgres_a_frozen_active_keeps_the_slot_until_it_stops() {
    let rig = pg_rig("hpf").await;
    let mut active =
        Server::start(&rig.store, &rig.config, rig.dir.path(), "active");
    wait_for_holder(&rig.backend, active.child.id()).await;
    active.wait_ready().await;
    let standby =
        Server::start(&rig.store, &rig.config, rig.dir.path(), "standby");
    standby.wait_api().await;
    let old_walsender = slot_pid(rig.pg_port).await.expect("the slot streams");

    let written = Arc::new(AtomicI64::new(0));
    let w = pg_writer(rig.pg_port, Arc::clone(&written)).await;
    until_written(&written, STOP_AT).await;
    active.signal("-STOP");
    wait_for_holder(&rig.backend, standby.child.id()).await;
    // Retries of the slot while the frozen server still holds it.
    tokio::time::sleep(SLOT_HELD).await;
    assert_eq!(slot_pid(rig.pg_port).await, Some(old_walsender));

    active.signal("-CONT");
    let status = active.wait_exit();
    assert_eq!(
        status.code(),
        Some(runner::EXIT_STORE_GATE_LOST),
        "{}",
        active.log()
    );
    let woke = Instant::now();
    standby.wait_ready().await;
    let started = woke.elapsed();
    eprintln!(
        "SIGSTOP takeover (PostgreSQL): ready {started:?} after the old server stopped"
    );
    assert!(
        started < Duration::from_secs(10),
        "the standby started {started:?} after the slot was free"
    );

    w.await.unwrap();
    assert_delivered("hpf", ROWS).await;
    assert_ne!(slot_pid(rig.pg_port).await, Some(old_walsender));
}
