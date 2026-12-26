//! Exactly-once Kafka delivery through the pipeline manager: a live MySQL
//! source, an exactly-once Kafka sink and an at-least-once Kafka sink in one
//! pipeline. After a restart whose stored positions are both rolled back
//! (the exactly-once sink's: the crash window between a Kafka commit and the
//! store write; the other sink's: a sink that is behind), the source replays
//! from the older position. The at-least-once topic receives the replayed
//! rows again; a `read_committed` consumer of the exactly-once topic sees
//! every row exactly once. `#[ignore]`d: requires docker.

use std::collections::BTreeMap;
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
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};

const KAFKA_NAME: &str = "df-eos-e2e-kafka";
const KAFKA_PORT: u16 = 9390;
const ROOT_PW: &str = "pw";

static IDS: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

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

async fn kafka() -> ContainerAsync<GenericImage> {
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
        // Timed-out transactions are aborted within half a second (the
        // split transaction timeout test).
        .with_env_var(
            "KAFKA_TRANSACTION_ABORT_TIMED_OUT_TRANSACTION_CLEANUP_INTERVAL_MS",
            "500",
        )
        .with_env_var("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "true")
        .with_env_var("CLUSTER_ID", "MkU3OEVBNTcwNTJENDM2Qi")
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
        .with_env_var("MYSQL_ROOT_PASSWORD", ROOT_PW)
        .with_cmd(vec![
            "--server-id=51",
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

async fn dsn(m: &ContainerAsync<GenericImage>) -> String {
    let port = m.get_host_port_ipv4(3306).await.unwrap();
    format!("mysql://root:{ROOT_PW}@127.0.0.1:{port}/?ssl-mode=DISABLED")
}

async fn sql(m: &ContainerAsync<GenericImage>, stmts: &[String]) {
    let mut c = mysql_async::Conn::new(
        sources::mysql::connect_opts(&dsn(m).await).unwrap(),
    )
    .await
    .unwrap();
    for s in stmts {
        c.query_drop(s.as_str())
            .await
            .unwrap_or_else(|e| panic!("{s}: {e}"));
    }
    c.disconnect().await.ok();
}

/// Rows `ids`, one source transaction each.
async fn insert(
    m: &ContainerAsync<GenericImage>,
    ids: std::ops::RangeInclusive<i64>,
) {
    let stmts: Vec<String> = ids
        .map(|i| format!("INSERT INTO shop.t VALUES ({i}, 'v{i}')"))
        .collect();
    sql(m, &stmts).await;
}

async fn until_status(mgr: &PipelineManager, name: &str, want: &str) {
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let status = mgr.get(name).await.map(|p| p.status).ok();
        if status.as_deref() == Some(want) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{name} never reached {want} (status {status:?})"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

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
/// at least `want` records arrived and the topic stayed quiet.
async fn ids_in(topic: &str, want: usize) -> BTreeMap<i64, usize> {
    let c: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .set("group.id", format!("eos-e2e-{}", uuid::Uuid::new_v4()))
        .set("auto.offset.reset", "earliest")
        .set("enable.auto.commit", "false")
        .set("isolation.level", "read_committed")
        .create()
        .unwrap();
    c.subscribe(&[topic]).unwrap();
    let deadline = Instant::now() + Duration::from_secs(120);
    let mut seen = BTreeMap::new();
    let mut total = 0;
    loop {
        let quiet = if total >= want {
            Duration::from_secs(5)
        } else {
            Duration::from_secs(1)
        };
        match tokio::time::timeout(quiet, c.recv()).await {
            Ok(Ok(m)) => {
                *seen.entry(row_id(m.payload().unwrap())).or_insert(0) += 1;
                total += 1;
            }
            // The topic appears with the first delivery.
            Ok(Err(rdkafka::error::KafkaError::MessageConsumption(
                rdkafka::types::RDKafkaErrorCode::UnknownTopicOrPartition,
            ))) => {
                assert!(Instant::now() < deadline, "{topic} never appeared");
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            Ok(Err(e)) => panic!("consume {topic}: {e}"),
            Err(_) if total >= want => return seen,
            Err(_) => assert!(
                Instant::now() < deadline,
                "{topic}: {total} of {want} records"
            ),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn a_replay_across_a_restart_reaches_the_exactly_once_topic_once() {
    let (_k, m) = tokio::join!(kafka(), mysql());
    sql(
        &m,
        &[
            "CREATE DATABASE shop".into(),
            "CREATE TABLE shop.t (id INT PRIMARY KEY, v VARCHAR(16))".into(),
        ],
    )
    .await;
    let backend: storage::ArcStorageBackend =
        Arc::new(storage::MemoryStorageBackend::new());
    let store = storage::BackendCheckpointStore::new(Arc::clone(&backend));
    let mgr = PipelineManager::with_backend(Arc::clone(&backend))
        .await
        .unwrap();
    let yaml = format!(
        r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata: {{name: eos, tenant: t}}
spec:
  source:
    type: mysql
    config:
      id: src-eos
      dsn: "{dsn}"
      tables: [shop.t]
      snapshot: {{mode: never}}
  processors: []
  sinks:
    - type: kafka
      config:
        id: once
        brokers: "{brokers}"
        client_conf: {{security.protocol: plaintext}}
        topic: eos_once
        envelope: {{type: native}}
        exactly_once: true
        progress_topic: eos_progress
    - type: kafka
      config:
        id: plain
        brokers: "{brokers}"
        client_conf: {{security.protocol: plaintext}}
        topic: eos_plain
        envelope: {{type: native}}
"#,
        dsn = dsn(&m).await,
        brokers = brokers(),
    );
    let spec: PipelineSpec = serde_yaml::from_str(&yaml).expect("spec");
    mgr.start_pipeline(spec).await.expect("create pipeline");
    until_status(&mgr, "eos", "running").await;

    insert(&m, 1..=5).await;
    assert_eq!(ids_in("eos_plain", 5).await.len(), 5);
    let behind = store
        .get_raw("src-eos::sink::plain")
        .await
        .unwrap()
        .expect("the plain sink's position after row 5");

    insert(&m, 6..=10).await;
    assert_eq!(ids_in("eos_once", 10).await.len(), 10);
    assert_eq!(ids_in("eos_plain", 10).await.len(), 10);

    mgr.stop("eos").await.unwrap();
    until_status(&mgr, "eos", "stopped").await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    // Both stored positions back to row 5: the exactly-once sink's as if
    // its store write was lost after the Kafka commit, the plain sink's as
    // a sink that is behind.
    for key in ["src-eos::sink::once", "src-eos::sink::plain"] {
        store.put_raw(key, &behind).await.unwrap();
    }

    mgr.resume("eos").await.unwrap();
    until_status(&mgr, "eos", "running").await;
    insert(&m, 11..=12).await;

    // The source replayed rows 6 to 10: the plain topic has them twice.
    let plain = ids_in("eos_plain", 17).await;
    assert!(
        (6..=10).all(|i| plain.get(&i) == Some(&2)),
        "the source replayed rows 6 to 10: {plain:?}"
    );
    // The exactly-once topic has every row once.
    let once = ids_in("eos_once", 12).await;
    let want: BTreeMap<i64, usize> = (1..=12).map(|i| (i, 1)).collect();
    assert_eq!(once, want);
    // And its stored position was raised to its progress record.
    assert_ne!(
        store.get_raw("src-eos::sink::once").await.unwrap(),
        Some(behind)
    );
    mgr.stop("eos").await.unwrap();
}

/// A pipeline `name` reading `shop.t` into exactly-once topic
/// `{name}_once` (and plain topic `{name}_plain`), with pieces of 200 rows
/// above 1,000 rows, and `extra` on the exactly-once sink.
async fn split_spec(
    m: &ContainerAsync<GenericImage>,
    name: &str,
    extra: &str,
) -> PipelineSpec {
    let yaml = format!(
        r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata: {{name: {name}, tenant: t}}
spec:
  source:
    type: mysql
    config:
      id: src-{name}
      dsn: "{dsn}"
      tables: [shop.t]
      snapshot: {{mode: never}}
  processors: []
  sinks:
    - type: kafka
      config:
        id: once
        brokers: "{brokers}"
        client_conf: {{security.protocol: plaintext}}
        topic: {name}_once
        envelope: {{type: native}}
        exactly_once: true
        progress_topic: {name}_progress{extra}
    - type: kafka
      config:
        id: plain
        brokers: "{brokers}"
        client_conf: {{security.protocol: plaintext}}
        topic: {name}_plain
        envelope: {{type: native}}
  batch: {{max_events: 200, max_tx_events: 1000}}
"#,
        dsn = dsn(m).await,
        brokers = brokers(),
    );
    serde_yaml::from_str(&yaml).expect("spec")
}

/// Rows `ids` inserted in one source transaction.
async fn insert_one_tx(
    m: &ContainerAsync<GenericImage>,
    ids: std::ops::RangeInclusive<i64>,
) {
    let values: Vec<String> = ids.map(|i| format!("({i}, 'v{i}')")).collect();
    sql(
        m,
        &[format!("INSERT INTO shop.t VALUES {}", values.join(","))],
    )
    .await;
}

async fn shop(m: &ContainerAsync<GenericImage>) {
    sql(
        m,
        &[
            "CREATE DATABASE shop".into(),
            "CREATE TABLE shop.t (id INT PRIMARY KEY, v VARCHAR(16))".into(),
        ],
    )
    .await;
}

/// A transaction of 3,000 rows (15 pieces) is one Kafka transaction: every
/// row once in the exactly-once topic.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn a_large_transaction_is_one_kafka_transaction() {
    let (_k, m) = tokio::join!(kafka(), mysql());
    shop(&m).await;
    let mgr = PipelineManager::with_backend(Arc::new(
        storage::MemoryStorageBackend::new(),
    ))
    .await
    .unwrap();
    mgr.start_pipeline(split_spec(&m, "big", "").await)
        .await
        .expect("create pipeline");
    until_status(&mgr, "big", "running").await;
    insert_one_tx(&m, 1..=3000).await;
    let once = ids_in("big_once", 3000).await;
    let want: BTreeMap<i64, usize> = (1..=3000).map(|i| (i, 1)).collect();
    assert_eq!(once, want);
    mgr.stop("big").await.unwrap();
}

/// Kafka stops answering in the middle of a split transaction (paused for
/// 40 s): the split fails, the pipeline restarts by itself and writes the
/// transaction again; the exactly-once topic has every row once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn a_short_kafka_failure_mid_split_restarts_and_writes_once() {
    let (_k, m) = tokio::join!(kafka(), mysql());
    shop(&m).await;
    let mgr = PipelineManager::with_backend(Arc::new(
        storage::MemoryStorageBackend::new(),
    ))
    .await
    .unwrap();
    mgr.start_pipeline(split_spec(&m, "blip", "").await)
        .await
        .expect("create pipeline");
    until_status(&mgr, "blip", "running").await;
    insert(&m, 1..=1).await;
    assert_eq!(ids_in("blip_once", 1).await.len(), 1);

    let docker = |cmd: &str| {
        std::process::Command::new("docker")
            .args([cmd, KAFKA_NAME])
            .output()
            .expect("docker");
    };
    // Kafka paused before the transaction, for longer than the 30 s
    // message timeout: its first piece's delivery fails.
    docker("pause");
    insert_one_tx(&m, 2..=30_001).await;
    tokio::time::sleep(Duration::from_secs(40)).await;
    docker("unpause");

    until_status(&mgr, "blip", "failed").await;
    until_status(&mgr, "blip", "running").await;
    let once = ids_in("blip_once", 30_001).await;
    let want: BTreeMap<i64, usize> = (1..=30_001).map(|i| (i, 1)).collect();
    assert_eq!(once, want);
    // The restarted pipeline settled the incident: nothing blocks it.
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let p = mgr.get("blip").await.unwrap();
        if !p.incidents.as_ref().is_some_and(|i| i.blocks_readiness()) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "still blocked: {}",
            serde_json::to_string(&p.incidents).unwrap()
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    mgr.stop("blip").await.unwrap();
}

/// A split transaction that can never commit within its timeout (1 s for
/// 200,000 rows) restarts 3 times (5, 30, 120 s), then the pipeline stays
/// failed with `split_transaction_failed`; nothing of it is visible.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn a_too_short_timeout_stops_after_three_restarts() {
    let (_k, m) = tokio::join!(kafka(), mysql());
    shop(&m).await;
    let mgr = PipelineManager::with_backend(Arc::new(
        storage::MemoryStorageBackend::new(),
    ))
    .await
    .unwrap();
    mgr.start_pipeline(
        split_spec(&m, "slow", "\n        transaction_timeout_ms: 1000").await,
    )
    .await
    .expect("create pipeline");
    until_status(&mgr, "slow", "running").await;
    insert_one_tx(&m, 1..=200_000).await;

    // 3 failures each followed by a restart, then the 4th stays failed.
    let started = Instant::now();
    let mut failures = 0;
    let mut last = String::new();
    while started.elapsed() < Duration::from_secs(400) {
        let p = mgr.get("slow").await.unwrap();
        if p.status == "failed" && last != "failed" {
            failures += 1;
        }
        last = p.status.clone();
        if failures == 4 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert_eq!(failures, 4, "3 restarts, then failed");
    // It stays failed: no 4th restart.
    tokio::time::sleep(Duration::from_secs(10)).await;
    let p = mgr.get("slow").await.unwrap();
    assert_eq!(p.status, "failed");
    let shown = serde_json::to_string(&p.incidents).unwrap();
    assert!(shown.contains("split_transaction_failed"), "{shown}");
    assert!(shown.contains("timeout"), "{shown}");
    assert!(ids_in_quiet("slow_once").await == 0, "nothing committed");
}

/// The records a `read_committed` consumer sees in `topic` within 10 s.
async fn ids_in_quiet(topic: &str) -> usize {
    let c: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .set("group.id", format!("eos-e2e-{}", uuid::Uuid::new_v4()))
        .set("auto.offset.reset", "earliest")
        .set("isolation.level", "read_committed")
        .create()
        .unwrap();
    c.subscribe(&[topic]).unwrap();
    let mut n = 0;
    while let Ok(r) =
        tokio::time::timeout(Duration::from_secs(10), c.recv()).await
    {
        if r.is_ok() {
            n += 1;
        }
    }
    n
}
