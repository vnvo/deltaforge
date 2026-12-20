//! The `transaction` processor through the pipeline manager, on a live MySQL
//! and a live PostgreSQL source with a Kafka JSON sink.
//!
//! Each source transaction with rows of the grouped tables gets one grouped
//! event on its own topic, keyed by the order id; a transaction without
//! grouped rows gets none; one past `max_rows` gets the oversized marker and
//! its rows. On MySQL, after a restart whose stored position is rolled back
//! (a crash between delivery and the position write), the replayed
//! transactions give the same grouped events with the same ids; a
//! PostgreSQL slot refuses such a rollback, so there a plain restart is
//! checked. A pipeline with
//! `respect_source_tx: false` is refused. `#[ignore]`d: requires docker.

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
use serde_json::{Value, json};
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};
use tokio::sync::OnceCell;

const KAFKA_NAME: &str = "df-txp-e2e-kafka";
const KAFKA_PORT: u16 = 9399;
const PW: &str = "pw";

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
                .with_env_var("CLUSTER_ID", "MkU3OEVBNTcwNTJENDM2Qj")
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

    /// Run `stmts`; a statement holding `;` is a transaction (one batch).
    async fn sql(&self, stmts: &[&str]) {
        match self {
            Db::Mysql(_) => {
                let mut c = mysql_async::Conn::new(
                    sources::mysql::connect_opts(&self.dsn().await).unwrap(),
                )
                .await
                .unwrap();
                for s in stmts {
                    for part in s.split(';').filter(|p| !p.trim().is_empty()) {
                        c.query_drop(part)
                            .await
                            .unwrap_or_else(|e| panic!("{part}: {e}"));
                    }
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

    async fn setup(&self) {
        let tables = [
            "CREATE TABLE shop.orders (id INT PRIMARY KEY, total INT)",
            "CREATE TABLE shop.items (id INT PRIMARY KEY, order_id INT, sku TEXT)",
            "CREATE TABLE shop.audit (id INT PRIMARY KEY, note TEXT)",
        ];
        match self {
            Db::Mysql(_) => {
                let mut s = vec!["CREATE DATABASE shop"];
                s.extend(tables);
                self.sql(&s).await;
            }
            Db::Postgres(_) => {
                let mut s = vec!["CREATE SCHEMA shop"];
                s.extend(tables);
                s.extend([
                    "ALTER TABLE shop.orders REPLICA IDENTITY FULL",
                    "ALTER TABLE shop.items REPLICA IDENTITY FULL",
                    "CREATE PUBLICATION txp FOR TABLE shop.orders, \
                     shop.items, shop.audit",
                ]);
                self.sql(&s).await;
                let (c, conn) = tokio_postgres::connect(
                    &self.dsn().await,
                    tokio_postgres::NoTls,
                )
                .await
                .unwrap();
                tokio::spawn(conn);
                sources::postgres::postgres_publication::register(
                    &c,
                    &["txp".to_string()],
                )
                .await
                .expect("register publication");
            }
        }
    }

    /// Statements of one transaction.
    fn tx(&self, stmts: &[&str]) -> String {
        let begin = match self {
            Db::Mysql(_) => "START TRANSACTION",
            Db::Postgres(_) => "BEGIN",
        };
        format!("{begin}; {}; COMMIT", stmts.join("; "))
    }

    async fn source_yaml(&self, id: &str) -> String {
        match self {
            Db::Mysql(_) => format!(
                r#"
    type: mysql
    config:
      id: {id}
      dsn: "{dsn}"
      tables: [shop.orders, shop.items, shop.audit]
      snapshot: {{mode: never}}"#,
                dsn = self.dsn().await
            ),
            Db::Postgres(_) => format!(
                r#"
    type: postgres
    config:
      id: {id}
      dsn: "{dsn}"
      slot: {slot}
      publication: txp
      tables: [shop.orders, shop.items, shop.audit]
      snapshot: {{mode: never}}"#,
                dsn = self.dsn().await,
                slot = id.replace('-', "_"),
            ),
        }
    }
}

fn spec(name: &str, source: &str, batch: &str) -> PipelineSpec {
    let yaml = format!(
        r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata: {{name: {name}, tenant: t}}
spec:
  source:{source}
  processors:
    - type: transaction
      id: orders_tx
      tables: [shop.orders, shop.items]
      topic: {name}_grouped
      key: shop.orders.id
      max_rows: 4
  sinks:
    - type: kafka
      config:
        id: k
        brokers: "{brokers}"
        client_conf: {{security.protocol: plaintext}}
        topic: {name}_rows
        envelope: {{type: native}}
{batch}
"#,
        brokers = brokers(),
    );
    serde_yaml::from_str(&yaml).unwrap_or_else(|e| panic!("{e}: {yaml}"))
}

async fn until_status(mgr: &PipelineManager, name: &str, want: &str) {
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let info = mgr.get(name).await.ok();
        let status = info.as_ref().map(|p| p.status.clone());
        if status.as_deref() == Some(want) {
            return;
        }
        assert!(
            Instant::now() < deadline && status.as_deref() != Some("failed"),
            "{name} never reached {want}: {}",
            info.map(|p| serde_json::to_string(&p).unwrap_or_default())
                .unwrap_or_default()
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// Every record of `topic` as `(key, native payload)`, once at least `want`
/// arrived and the topic stayed quiet.
async fn records(topic: &str, want: usize) -> Vec<(Option<String>, Value)> {
    let c: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .set("group.id", format!("txp-e2e-{}", uuid::Uuid::new_v4()))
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
            Ok(Ok(m)) => out.push((
                m.key().map(|k| String::from_utf8_lossy(k).into_owned()),
                serde_json::from_slice(m.payload().unwrap()).unwrap(),
            )),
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

/// A grouped row entry's `after` (or `before`) column value as an i64.
fn col(entry: &Value, image: &str, c: &str) -> i64 {
    let v = &entry[image][c];
    v.as_i64()
        .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
        .unwrap_or_else(|| panic!("{image}.{c} in {entry}"))
}

async fn grouped_transactions_reach_their_topic(db: Db, name: &str) {
    kafka().await;
    db.setup().await;
    let backend: storage::ArcStorageBackend =
        Arc::new(storage::MemoryStorageBackend::new());
    let store = storage::BackendCheckpointStore::new(Arc::clone(&backend));
    let mgr = PipelineManager::with_backend(Arc::clone(&backend))
        .await
        .unwrap();
    let source_id = format!("src-{name}");
    let source = db.source_yaml(&source_id).await;

    // Refused: grouping needs whole transactions.
    let refused = spec(
        &format!("{name}-split"),
        &db.source_yaml(&format!("src-{name}-split")).await,
        "  batch: {respect_source_tx: false}",
    );
    let err = match mgr.start_pipeline(refused).await {
        Err(e) => e.to_string(),
        Ok(_) => {
            let deadline = Instant::now() + Duration::from_secs(60);
            loop {
                let p = mgr.get(&format!("{name}-split")).await.unwrap();
                let shown = serde_json::to_string(&p).unwrap_or_default();
                if p.status == "failed" {
                    break shown;
                }
                assert!(Instant::now() < deadline, "not refused: {shown}");
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        }
    };
    assert!(err.contains("respect_source_tx"), "{err}");

    mgr.start_pipeline(spec(name, &source, ""))
        .await
        .expect("create pipeline");
    until_status(&mgr, name, "running").await;

    // 1: an order with two items (and an audit row, not grouped).
    db.sql(&[&db.tx(&[
        "INSERT INTO shop.orders VALUES (1, 30)",
        "INSERT INTO shop.items VALUES (10, 1, 'a')",
        "INSERT INTO shop.audit VALUES (1, 'placed')",
        "INSERT INTO shop.items VALUES (11, 1, 'b')",
    ])])
    .await;
    let grouped = records(&format!("{name}_grouped"), 1).await;
    let behind = store
        .get_raw(&format!("{source_id}::sink::k"))
        .await
        .unwrap()
        .expect("the sink's position after transaction 1");
    // 2: an update and a delete; 3: no grouped row; 4: past max_rows.
    db.sql(&[
        &db.tx(&[
            "UPDATE shop.orders SET total = 20 WHERE id = 1",
            "DELETE FROM shop.items WHERE id = 11",
        ]),
        &db.tx(&["INSERT INTO shop.audit VALUES (2, 'noop')"]),
        &db.tx(&[
            "INSERT INTO shop.orders VALUES (2, 50)",
            "INSERT INTO shop.items VALUES (20, 2, 'a')",
            "INSERT INTO shop.items VALUES (21, 2, 'b')",
            "INSERT INTO shop.items VALUES (22, 2, 'c')",
            "INSERT INTO shop.items VALUES (23, 2, 'd')",
        ]),
    ])
    .await;
    let grouped_all = records(&format!("{name}_grouped"), 3).await;
    assert_eq!(grouped_all.len(), 3, "{grouped_all:#?}");
    assert_eq!(grouped_all[0], grouped[0]);

    // Transaction 1: every grouped row in source order, keyed by order 1.
    let (key, g1) = &grouped_all[0];
    assert_eq!(key.as_deref(), Some("1"));
    assert_eq!(g1["op"], "c");
    assert_eq!(g1["tx_end"], true);
    assert_eq!(g1["after"]["transaction"]["rows"], 3);
    let t1 = &g1["after"]["tables"];
    assert_eq!(col(&t1["shop.orders"][0], "after", "total"), 30);
    let items: Vec<i64> = t1["shop.items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| col(e, "after", "id"))
        .collect();
    assert_eq!(items, [10, 11]);
    assert!(t1.get("shop.audit").is_none());

    // Transaction 2: the update's two images and the delete's old row.
    let (key, g2) = &grouped_all[1];
    assert_eq!(key.as_deref(), Some("1"));
    let t2 = &g2["after"]["tables"];
    assert_eq!(t2["shop.orders"][0]["op"], "u");
    assert_eq!(col(&t2["shop.orders"][0], "before", "total"), 30);
    assert_eq!(col(&t2["shop.orders"][0], "after", "total"), 20);
    assert_eq!(t2["shop.items"][0]["op"], "d");
    assert_eq!(col(&t2["shop.items"][0], "before", "id"), 11);
    assert_eq!(t2["shop.items"][0]["after"], Value::Null);

    // Transaction 4: 5 grouped rows > max_rows 4: the marker.
    let (key, g4) = &grouped_all[2];
    assert_eq!(key.as_deref(), Some("2"));
    assert_eq!(g4["after"]["oversized"], true);
    assert_eq!(
        g4["after"]["tables"],
        json!({"shop.orders": 1, "shop.items": 4})
    );

    // Every row also reached the row topic (keep_rows), the oversized
    // transaction's rows included: 4 + 2 + 1 + 5.
    assert_eq!(records(&format!("{name}_rows"), 12).await.len(), 12);

    if matches!(db, Db::Postgres(_)) {
        // A PostgreSQL slot only advances after the position is stored, so
        // a rolled-back position is refused (`slot_beyond_checkpoint`)
        // rather than replayed: a plain restart delivers nothing again.
        mgr.stop(name).await.unwrap();
        until_status(&mgr, name, "stopped").await;
        mgr.resume(name).await.unwrap();
        until_status(&mgr, name, "running").await;
        db.sql(&[&db.tx(&["INSERT INTO shop.orders VALUES (3, 1)"])])
            .await;
        let after = records(&format!("{name}_grouped"), 4).await;
        assert_eq!(after.len(), 4, "{after:#?}");
        assert_eq!(&after[..3], &grouped_all[..]);
        mgr.stop(name).await.unwrap();
        return;
    }

    // A crash after delivery, before the position write: transactions 2 to
    // 4 are read again and give the same grouped events and ids.
    mgr.stop(name).await.unwrap();
    until_status(&mgr, name, "stopped").await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    store
        .put_raw(&format!("{source_id}::sink::k"), &behind)
        .await
        .unwrap();
    mgr.resume(name).await.unwrap();
    until_status(&mgr, name, "running").await;
    let again = records(&format!("{name}_grouped"), 5).await;
    assert_eq!(again.len(), 5, "{again:#?}");
    assert_eq!(&again[3..], &grouped_all[1..], "replayed grouped events");
    assert!(again[1].1["event_id"].is_string());
    mgr.stop(name).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn mysql_transactions_are_grouped_and_replay_identically() {
    grouped_transactions_reach_their_topic(Db::mysql().await, "txmy").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn postgres_transactions_are_grouped_across_a_restart() {
    grouped_transactions_reach_their_topic(Db::postgres().await, "txpg").await;
}
