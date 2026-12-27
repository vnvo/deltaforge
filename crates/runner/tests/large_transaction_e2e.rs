//! Large source transactions through the pipeline manager, on a live MySQL
//! and a live PostgreSQL source with a Kafka JSON sink.
//!
//! With the default `oversized_tx` (split) a transaction above
//! `max_tx_events` is delivered in pieces: the pipeline keeps running,
//! every row arrives marked `transaction.split`, and the next transaction
//! is whole again. On MySQL, after a restart whose stored position is
//! rolled back to before the large transaction, the transaction is read
//! again and delivered again in full (at-least-once); a PostgreSQL slot
//! refuses such a rollback, so there a plain restart is checked. An
//! explicit `split` with an exactly-once Kafka sink is refused.
//! `#[ignore]`d: requires docker.

use std::collections::BTreeSet;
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
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};
use tokio::sync::OnceCell;

const KAFKA_NAME: &str = "df-ltx-e2e-kafka";
const KAFKA_PORT: u16 = 9401;
const PW: &str = "pw";
/// Rows of the large transaction; above `max_tx_events` (2,000).
const ROWS: i64 = 10_000;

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
        let tables = ["CREATE TABLE shop.big (id INT PRIMARY KEY, v INT)"];
        match self {
            Db::Mysql(_) => {
                let mut s = vec!["CREATE DATABASE shop"];
                s.extend(tables);
                self.sql(&s).await;
            }
            Db::Postgres(_) => {
                let mut s = vec!["CREATE SCHEMA shop"];
                s.extend(tables);
                s.push("CREATE PUBLICATION ltx FOR TABLE shop.big");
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
                    &["ltx".to_string()],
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
      tables: [shop.big]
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
      publication: ltx
      tables: [shop.big]
      snapshot: {{mode: never}}"#,
                dsn = self.dsn().await,
                slot = id.replace('-', "_"),
            ),
        }
    }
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
        .set("group.id", format!("ltx-e2e-{}", uuid::Uuid::new_v4()))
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

fn spec(name: &str, source: &str, extra: &str) -> PipelineSpec {
    let yaml = format!(
        r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata: {{name: {name}, tenant: t}}
spec:
  source:{source}
  processors: []
  sinks:
    - type: kafka
      config:
        id: k
        brokers: "{brokers}"
        client_conf: {{security.protocol: plaintext}}
        topic: {name}_rows
        envelope: {{type: native}}{extra}
  batch: {{max_events: 500, max_tx_events: 2000}}
"#,
        brokers = brokers(),
    );
    serde_yaml::from_str(&yaml).unwrap_or_else(|e| panic!("{e}: {yaml}"))
}

/// One transaction inserting rows 1..=ROWS of `shop.big`.
fn large_tx(db: &Db) -> String {
    insert_tx(db, ROWS)
}

/// One transaction inserting rows 1..=`n` of `shop.big`.
fn insert_tx(db: &Db, n: i64) -> String {
    insert_range_tx(db, 1, n)
}

/// The `id` and `transaction.split` of each record.
fn rows(records: &[(Option<String>, Value)]) -> Vec<(i64, bool)> {
    records
        .iter()
        .map(|(_, r)| {
            let id = &r["after"]["id"];
            let id = id
                .as_i64()
                .or_else(|| id.as_str().and_then(|s| s.parse().ok()))
                .unwrap_or_else(|| panic!("id in {r}"));
            (id, r["transaction"]["split"] == true)
        })
        .collect()
}

async fn a_large_transaction_is_delivered_in_pieces(db: Db, name: &str) {
    kafka().await;
    db.setup().await;
    let backend: storage::ArcStorageBackend =
        Arc::new(storage::MemoryStorageBackend::new());
    let store = storage::BackendCheckpointStore::new(Arc::clone(&backend));
    let mgr = PipelineManager::with_backend(Arc::clone(&backend))
        .await
        .unwrap();
    let source_id = format!("src-{name}");

    // Refused: an optional exactly-once sink needs whole transactions per
    // batch (a required one writes a split transaction as one Kafka
    // transaction).
    let mut refused = spec(
        &format!("{name}-eos"),
        &db.source_yaml(&format!("src-{name}-eos")).await,
        "\n        exactly_once: true\n        required: false",
    );
    refused.spec.batch.as_mut().unwrap().oversized_tx =
        Some(deltaforge_config::OversizedTxPolicy::Split);
    let err = match mgr.start_pipeline(refused).await {
        Err(e) => format!("{e:#}"),
        Ok(_) => {
            let deadline = Instant::now() + Duration::from_secs(60);
            loop {
                let p = mgr.get(&format!("{name}-eos")).await.unwrap();
                let shown = serde_json::to_string(&p).unwrap_or_default();
                if p.status == "failed" {
                    break shown;
                }
                assert!(Instant::now() < deadline, "not refused: {shown}");
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        }
    };
    assert!(err.contains("oversized_tx: split"), "{err}");

    mgr.start_pipeline(spec(name, &db.source_yaml(&source_id).await, ""))
        .await
        .expect("create pipeline");
    until_status(&mgr, name, "running").await;
    db.sql(&["INSERT INTO shop.big VALUES (0, 0)"]).await;
    records(&format!("{name}_rows"), 1).await;
    let before = store
        .get_raw(&format!("{source_id}::sink::k"))
        .await
        .unwrap()
        .expect("the position before the large transaction");

    db.sql(&[&large_tx(&db), "INSERT INTO shop.big VALUES (100001, 1)"])
        .await;
    let want = 1 + ROWS as usize + 1;
    let got = rows(&records(&format!("{name}_rows"), want).await);
    assert_eq!(got.len(), want, "every row once");
    let mut expected = vec![(0, false)];
    expected.extend((1..=ROWS).map(|n| (n, true)));
    expected.push((100001, false));
    assert_eq!(got, expected, "source order, the large transaction marked");
    let p = mgr.get(name).await.unwrap();
    assert_eq!(p.status, "running");
    let after = store
        .get_raw(&format!("{source_id}::sink::k"))
        .await
        .unwrap()
        .unwrap();
    assert_ne!(after, before, "the position moved past the transaction");

    if matches!(db, Db::Postgres(_)) {
        // A PostgreSQL slot refuses a rolled-back position: a plain
        // restart delivers nothing again.
        mgr.stop(name).await.unwrap();
        until_status(&mgr, name, "stopped").await;
        mgr.resume(name).await.unwrap();
        until_status(&mgr, name, "running").await;
        db.sql(&["INSERT INTO shop.big VALUES (100002, 1)"]).await;
        let again = rows(&records(&format!("{name}_rows"), want + 1).await);
        assert_eq!(again.len(), want + 1);
        assert_eq!(again[want], (100002, false));
        mgr.stop(name).await.unwrap();
        return;
    }

    // A crash before the position passed the transaction: it is read again
    // from its start and delivered again in full, still in pieces.
    mgr.stop(name).await.unwrap();
    until_status(&mgr, name, "stopped").await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    store
        .put_raw(&format!("{source_id}::sink::k"), &before)
        .await
        .unwrap();
    mgr.resume(name).await.unwrap();
    until_status(&mgr, name, "running").await;
    let again = rows(&records(&format!("{name}_rows"), 2 * want - 1).await);
    assert_eq!(
        again.len(),
        2 * want - 1,
        "the transaction and the row after"
    );
    assert_eq!(&again[want..], &expected[1..], "replayed in full");
    let ids: BTreeSet<i64> = again.iter().map(|(id, _)| *id).collect();
    assert_eq!(ids.len(), want);
    mgr.stop(name).await.unwrap();
}

/// The byte cap counts the decoded memory of the held events, not their
/// source bytes: under a 1 MiB cap a transaction of 100 narrow rows stays
/// whole, one of 5,000 narrow rows (about 100 KB of source bytes) is split.
async fn a_narrow_transaction_counts_its_memory(db: Db, name: &str) {
    const SMALL: i64 = 100;
    const LARGE: i64 = 5_000;
    kafka().await;
    db.setup().await;
    let backend: storage::ArcStorageBackend =
        Arc::new(storage::MemoryStorageBackend::new());
    let mgr = PipelineManager::with_backend(backend).await.unwrap();
    let mut s = spec(name, &db.source_yaml(&format!("src-{name}")).await, "");
    let batch = s.spec.batch.as_mut().unwrap();
    batch.max_tx_bytes = Some(1 << 20);
    batch.max_tx_events = Some(100_000);
    mgr.start_pipeline(s).await.expect("create pipeline");
    until_status(&mgr, name, "running").await;

    db.sql(&[&insert_tx(&db, SMALL)]).await;
    let got = rows(&records(&format!("{name}_rows"), SMALL as usize).await);
    let whole: Vec<(i64, bool)> = (1..=SMALL).map(|n| (n, false)).collect();
    assert_eq!(got, whole, "a small transaction stays whole");

    db.sql(&[&insert_range_tx(&db, SMALL + 1, SMALL + LARGE)])
        .await;
    let want = (SMALL + LARGE) as usize;
    let got = rows(&records(&format!("{name}_rows"), want).await);
    let mut expected = whole;
    expected.extend((SMALL + 1..=SMALL + LARGE).map(|n| (n, true)));
    assert_eq!(got, expected, "a large narrow transaction is split");
    mgr.stop(name).await.unwrap();
}

/// One transaction inserting rows `from..=to` of `shop.big`.
fn insert_range_tx(db: &Db, from: i64, to: i64) -> String {
    match db {
        Db::Mysql(_) => db.tx(&[&format!(
            "SET SESSION cte_max_recursion_depth = {to}; \
             INSERT INTO shop.big WITH RECURSIVE s(n) AS \
             (SELECT {from} UNION ALL SELECT n + 1 FROM s WHERE n < {to}) \
             SELECT n, n FROM s"
        )]),
        Db::Postgres(_) => db.tx(&[&format!(
            "INSERT INTO shop.big SELECT n, n FROM generate_series({from}, {to}) n"
        )]),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn mysql_a_narrow_transaction_is_split_by_memory() {
    a_narrow_transaction_counts_its_memory(Db::mysql().await, "ltnmy").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn postgres_a_narrow_transaction_is_split_by_memory() {
    a_narrow_transaction_counts_its_memory(Db::postgres().await, "ltnpg").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn mysql_large_transactions_are_split_and_replay_in_full() {
    a_large_transaction_is_delivered_in_pieces(Db::mysql().await, "ltmy").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn postgres_large_transactions_are_split_across_a_restart() {
    a_large_transaction_is_delivered_in_pieces(Db::postgres().await, "ltpg")
        .await;
}
