//! The `wasm` processor through the pipeline manager, with the test guests
//! of `crates/processors/tests/fixtures` and a Kafka JSON sink.
//!
//! - PostgreSQL: `mask.wasm` masks a column of every insert, update and
//!   delete, and a restart delivers nothing again.
//! - MySQL: `derive.wasm` adds a derived event for each row. After a
//!   restart whose stored position is rolled back (a crash between delivery
//!   and the position write), the replayed rows give the same derived ids.
//!   A PostgreSQL slot refuses such a rollback, so the replay is checked on
//!   MySQL.
//! - PostgreSQL: `err.wasm` fails each batch. The pipeline fails with the
//!   blocking incident `processor_failed` (class `err`), delivers nothing
//!   and its sink position does not move.
//!
//! `#[ignore]`d: requires docker.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use checkpoints::CheckpointStore;
use ctor::dtor;
use deltaforge_config::PipelineSpec;
use gate_ownership::GateOwned;
use mysql_async::prelude::Queryable;
use rdkafka::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::Message;
use rest_api::PipelineController;
use runner::pipeline_manager::PipelineManager;
use serde_json::Value;
use sha2::{Digest, Sha256};
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};
use tokio::sync::OnceCell;

const KAFKA_NAME: &str = "df-wasm-e2e-kafka";
const KAFKA_PORT: u16 = 9403;
const PW: &str = "pw";
/// The topic of the derived events of `derive.wasm`.
const AUDIT: &str = "audit";

static IDS: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());
static KAFKA: OnceCell<ContainerAsync<GenericImage>> = OnceCell::const_new();

#[dtor]
fn cleanup() {
    for id in IDS.lock().unwrap().iter() {
        std::process::Command::new("docker")
            .args(["rm", "-f", id])
            .output()
            .ok();
    }
}

fn brokers() -> String {
    format!("localhost:{KAFKA_PORT}")
}

async fn kafka() {
    KAFKA
        .get_or_init(|| async {
            std::process::Command::new("docker")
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
                .with_env_var(
                    "KAFKA_CONTROLLER_QUORUM_VOTERS",
                    "1@localhost:29093",
                )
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
                .with_env_var("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
                .with_env_var("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "true")
                .with_env_var("CLUSTER_ID", "MkU3OEVBNTcwNTJENDM2Qk")
                .with_mapped_port(KAFKA_PORT, KAFKA_PORT.tcp())
                .gate_owned()
                .start()
                .await
                .expect("start kafka");
            IDS.lock().unwrap().push(c.id().to_string());
            c
        })
        .await;
}

/// A source under test: how to run SQL on it and its source YAML.
enum Db {
    Mysql(ContainerAsync<GenericImage>),
    Postgres(ContainerAsync<GenericImage>),
}

impl Db {
    async fn mysql() -> Db {
        let c = GenericImage::new("mysql", "8.4")
            // The image's init script first runs a temporary server
            // without TCP (`port: 0`) that logs the same readiness line;
            // only the real server listens on 3306.
            .with_wait_for(WaitFor::message_on_stderr(
                "port: 3306  MySQL Community Server",
            ))
            .with_env_var("MYSQL_ROOT_PASSWORD", PW)
            .with_cmd(vec![
                "--server-id=62",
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
        Db::Mysql(c)
    }

    async fn postgres() -> Db {
        let c = GenericImage::new("postgres", "17")
            .with_wait_for(WaitFor::message_on_stderr(
                "database system is ready to accept connections",
            ))
            .with_env_var("POSTGRES_PASSWORD", PW)
            .with_cmd(["postgres", "-c", "wal_level=logical"])
            .gate_owned()
            .start()
            .await
            .expect("start postgres");
        IDS.lock().unwrap().push(c.id().to_string());
        let db = Db::Postgres(c);
        let deadline = Instant::now() + Duration::from_secs(120);
        while tokio_postgres::connect(&db.dsn().await, tokio_postgres::NoTls)
            .await
            .is_err()
        {
            assert!(Instant::now() < deadline, "postgres never ready");
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        db
    }

    async fn dsn(&self) -> String {
        match self {
            Db::Mysql(c) => format!(
                "mysql://root:{PW}@127.0.0.1:{}/?ssl-mode=DISABLED",
                c.get_host_port_ipv4(3306).await.unwrap()
            ),
            Db::Postgres(c) => format!(
                "host=127.0.0.1 port={} user=postgres password={PW} \
                 dbname=postgres sslmode=disable",
                c.get_host_port_ipv4(5432).await.unwrap()
            ),
        }
    }

    async fn sql(&self, stmts: &[&str]) {
        match self {
            Db::Mysql(_) => {
                let mut c = mysql_async::Conn::new(
                    sources::mysql::connect_opts(&self.dsn().await).unwrap(),
                )
                .await
                .unwrap();
                for s in stmts {
                    c.query_drop(*s)
                        .await
                        .unwrap_or_else(|e| panic!("{s}: {e}"));
                }
                c.disconnect().await.ok();
            }
            Db::Postgres(_) => {
                let (c, conn) = tokio_postgres::connect(
                    &self.dsn().await,
                    tokio_postgres::NoTls,
                )
                .await
                .unwrap();
                tokio::spawn(conn);
                for s in stmts {
                    c.batch_execute(s)
                        .await
                        .unwrap_or_else(|e| panic!("{s}: {e}"));
                }
            }
        }
    }

    /// The table `shop.users (id, email)` and, on PostgreSQL, its
    /// publication `pub_<name>`.
    async fn setup(&self, name: &str) {
        let table = "CREATE TABLE shop.users (id INT PRIMARY KEY, email TEXT)";
        match self {
            Db::Mysql(_) => self.sql(&["CREATE DATABASE shop", table]).await,
            Db::Postgres(_) => {
                let publication = format!(
                    "CREATE PUBLICATION pub_{name} FOR TABLE shop.users"
                );
                self.sql(&[
                    "CREATE SCHEMA shop",
                    table,
                    "ALTER TABLE shop.users REPLICA IDENTITY FULL",
                    &publication,
                ])
                .await;
                let (c, conn) = tokio_postgres::connect(
                    &self.dsn().await,
                    tokio_postgres::NoTls,
                )
                .await
                .unwrap();
                tokio::spawn(conn);
                sources::postgres::postgres_publication::register(
                    &c,
                    &[format!("pub_{name}")],
                )
                .await
                .expect("register publication");
            }
        }
    }

    async fn source_yaml(&self, id: &str, name: &str) -> String {
        match self {
            Db::Mysql(_) => format!(
                r#"
    type: mysql
    config:
      id: {id}
      dsn: "{dsn}"
      tables: [shop.users]
      snapshot: {{mode: never}}"#,
                dsn = self.dsn().await
            ),
            Db::Postgres(_) => format!(
                r#"
    type: postgres
    config:
      id: {id}
      dsn: "{dsn}"
      slot: slot_{name}
      publication: pub_{name}
      tables: [shop.users]
      snapshot: {{mode: never}}"#,
                dsn = self.dsn().await,
            ),
        }
    }
}

fn guest(name: &str) -> (PathBuf, String) {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../processors/tests/fixtures")
        .join(name);
    let bytes = std::fs::read(&path).unwrap_or_else(|e| panic!("{name}: {e}"));
    (path, hex::encode(Sha256::digest(bytes)))
}

fn spec(name: &str, source: &str, wasm: &str) -> PipelineSpec {
    let (module, sha256) = guest(wasm);
    let yaml = format!(
        r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata: {{name: {name}, tenant: t}}
spec:
  source:{source}
  processors:
    - type: wasm
      id: guest
      module: "{module}"
      sha256: {sha256}
  sinks:
    - type: kafka
      config:
        id: k
        brokers: "{brokers}"
        client_conf: {{security.protocol: plaintext}}
        topic: {name}
        envelope: {{type: native}}
"#,
        module = module.display(),
        brokers = brokers(),
    );
    serde_yaml::from_str(&yaml).unwrap_or_else(|e| panic!("{e}: {yaml}"))
}

async fn until_status(mgr: &PipelineManager, name: &str, want: &str) -> String {
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let info = mgr.get(name).await.ok();
        let status = info.as_ref().map(|p| p.status.clone());
        let shown = info
            .map(|p| serde_json::to_string(&p).unwrap_or_default())
            .unwrap_or_default();
        if status.as_deref() == Some(want) {
            return shown;
        }
        assert!(
            Instant::now() < deadline
                && (want == "failed" || status.as_deref() != Some("failed")),
            "{name} never reached {want}: {shown}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// Every record of `topic` (native payloads), once at least `want` arrived
/// and the topic stayed quiet.
async fn records(topic: &str, want: usize) -> Vec<Value> {
    let c: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .set("group.id", format!("wasm-e2e-{}", uuid::Uuid::new_v4()))
        .set("auto.offset.reset", "earliest")
        .set("enable.auto.commit", "false")
        .create()
        .unwrap();
    c.subscribe(&[topic]).unwrap();
    let deadline = Instant::now() + Duration::from_secs(120);
    let mut out = Vec::new();
    loop {
        let quiet = if out.len() >= want {
            Duration::from_secs(5)
        } else {
            Duration::from_secs(1)
        };
        match tokio::time::timeout(quiet, c.recv()).await {
            Ok(Ok(m)) => {
                out.push(serde_json::from_slice(m.payload().unwrap()).unwrap())
            }
            Ok(Err(rdkafka::error::KafkaError::MessageConsumption(
                rdkafka::types::RDKafkaErrorCode::UnknownTopicOrPartition,
            ))) => {
                assert!(Instant::now() < deadline, "{topic} never appeared");
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            Ok(Err(e)) => panic!("consume {topic}: {e}"),
            Err(_) if out.len() >= want => return out,
            Err(_) => assert!(
                Instant::now() < deadline,
                "{topic}: {} of {want} records",
                out.len()
            ),
        }
    }
}

/// The records of `topic` that are there now (none when the topic does not
/// exist).
async fn records_now(topic: &str) -> Vec<Value> {
    let c: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .set("group.id", format!("wasm-e2e-{}", uuid::Uuid::new_v4()))
        .set("auto.offset.reset", "earliest")
        .set("enable.auto.commit", "false")
        .create()
        .unwrap();
    c.subscribe(&[topic]).unwrap();
    let mut out = Vec::new();
    while let Ok(m) =
        tokio::time::timeout(Duration::from_secs(5), c.recv()).await
    {
        match m {
            Ok(m) => {
                out.push(serde_json::from_slice(m.payload().unwrap()).unwrap())
            }
            Err(_) => break,
        }
    }
    out
}

fn backend() -> storage::ArcStorageBackend {
    Arc::new(storage::MemoryStorageBackend::new())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn a_wasm_processor_masks_a_column_end_to_end() {
    let name = "wasmmask";
    kafka().await;
    let db = Db::postgres().await;
    db.setup(name).await;
    let backend = backend();
    let mgr = PipelineManager::with_backend(Arc::clone(&backend))
        .await
        .unwrap();
    let source = db.source_yaml("src-wasmmask", name).await;
    mgr.start_pipeline(spec(name, &source, "mask.wasm"))
        .await
        .expect("create pipeline");
    until_status(&mgr, name, "running").await;

    db.sql(&[
        "INSERT INTO shop.users VALUES (1, 'a@x'), (2, 'b@x')",
        "UPDATE shop.users SET email = 'c@x' WHERE id = 1",
        "DELETE FROM shop.users WHERE id = 2",
    ])
    .await;
    let first = records(name, 4).await;
    assert_eq!(first.len(), 4, "{first:#?}");
    let ops: Vec<&str> =
        first.iter().map(|r| r["op"].as_str().unwrap()).collect();
    assert_eq!(ops, ["c", "c", "u", "d"]);
    // The guest masks `after.email`; a delete has no `after`.
    for r in &first {
        match r["op"].as_str() {
            Some("d") => assert_eq!(r["after"], Value::Null, "{r}"),
            _ => assert_eq!(r["after"]["email"], "***", "{r}"),
        }
        assert!(r["event_id"].is_string(), "{r}");
    }

    // A restart delivers nothing again; a new row is masked too.
    mgr.stop(name).await.unwrap();
    until_status(&mgr, name, "stopped").await;
    mgr.resume(name).await.unwrap();
    until_status(&mgr, name, "running").await;
    db.sql(&["INSERT INTO shop.users VALUES (3, 'd@x')"]).await;
    let after = records(name, 5).await;
    assert_eq!(after.len(), 5, "{after:#?}");
    assert_eq!(&after[..4], &first[..]);
    assert_eq!(after[4]["after"]["email"], "***");
    mgr.stop(name).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn derived_ids_are_the_same_after_a_replay() {
    let name = "wasmderive";
    kafka().await;
    let db = Db::mysql().await;
    db.setup(name).await;
    let backend = backend();
    let store = storage::BackendCheckpointStore::new(Arc::clone(&backend));
    let mgr = PipelineManager::with_backend(Arc::clone(&backend))
        .await
        .unwrap();
    let source_id = "src-wasmderive";
    let source = db.source_yaml(source_id, name).await;
    mgr.start_pipeline(spec(name, &source, "derive.wasm"))
        .await
        .expect("create pipeline");
    until_status(&mgr, name, "running").await;

    // The guest keeps each input on this topic and routes a derived copy
    // (with its own id) to the topic `audit`.
    db.sql(&["INSERT INTO shop.users VALUES (1, 'a@x')"]).await;
    assert_eq!(records(AUDIT, 1).await.len(), 1);
    let behind = store
        .get_raw(&format!("{source_id}::sink::k"))
        .await
        .unwrap()
        .expect("the sink's position after row 1");
    db.sql(&[
        "INSERT INTO shop.users VALUES (2, 'b@x')",
        "UPDATE shop.users SET email = 'c@x' WHERE id = 1",
    ])
    .await;
    let rows = records(name, 3).await;
    let derived = records(AUDIT, 3).await;
    assert_eq!(rows.len(), 3, "{rows:#?}");
    assert_eq!(derived.len(), 3, "{derived:#?}");
    let id = |r: &Value| r["event_id"].as_str().unwrap().to_string();
    for (row, copy) in rows.iter().zip(&derived) {
        assert_ne!(id(row), id(copy), "{row} {copy}");
        assert_eq!(row["after"], copy["after"]);
    }

    // A crash after delivery, before the position write: row 2 and the
    // update are read again and give the same derived events and ids.
    mgr.stop(name).await.unwrap();
    until_status(&mgr, name, "stopped").await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    store
        .put_raw(&format!("{source_id}::sink::k"), &behind)
        .await
        .unwrap();
    mgr.resume(name).await.unwrap();
    until_status(&mgr, name, "running").await;
    let again = records(AUDIT, 5).await;
    assert_eq!(again.len(), 5, "{again:#?}");
    assert_eq!(&again[3..], &derived[1..], "replayed derived events");
    assert_eq!(records(name, 5).await[3..], rows[1..], "replayed rows");
    mgr.stop(name).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn a_failing_guest_stops_without_a_checkpoint() {
    let name = "wasmerr";
    kafka().await;
    let db = Db::postgres().await;
    db.setup(name).await;
    let backend = backend();
    let store = storage::BackendCheckpointStore::new(Arc::clone(&backend));
    let mgr = PipelineManager::with_backend(Arc::clone(&backend))
        .await
        .unwrap();
    let source_id = "src-wasmerr";
    let source = db.source_yaml(source_id, name).await;
    mgr.start_pipeline(spec(name, &source, "err.wasm"))
        .await
        .expect("create pipeline");
    until_status(&mgr, name, "running").await;
    // The capture start stores the sink position before any row.
    let key = format!("{source_id}::sink::k");
    let start = store.get_raw(&key).await.unwrap();
    assert!(start.is_some(), "the sink position at the capture start");

    db.sql(&["INSERT INTO shop.users VALUES (1, 'a@x')"]).await;
    let shown = until_status(&mgr, name, "failed").await;
    // The pipeline shows a blocking `processor_failed` incident: the
    // processor and its class, never the guest's error text.
    let info: Value = serde_json::from_str(&shown).unwrap();
    let blocking = &info["incidents"]["blocking"][0];
    assert_eq!(blocking["reason_code"], "processor_failed", "{shown}");
    assert_eq!(blocking["safety_state"], "halted_safe", "{shown}");
    assert_eq!(blocking["component"]["kind"], "coordinator", "{shown}");
    assert_eq!(blocking["blocking"], true, "{shown}");
    let evidence = &blocking["evidence"];
    assert_eq!(evidence["processor_id"]["value"], "guest", "{shown}");
    assert_eq!(evidence["reason_class"]["value"], "err", "{shown}");
    // The guest's error text stays in the log.
    assert!(!shown.contains("bad batch"), "{shown}");
    assert_eq!(
        store.get_raw(&key).await.unwrap(),
        start,
        "the sink position does not move after a failed batch"
    );
    assert!(records_now(name).await.is_empty(), "nothing delivered");
}
