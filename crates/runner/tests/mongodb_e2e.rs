//! A MongoDB source through the pipeline manager: a one-member replica set
//! (MongoDB 8.0) into an exactly-once Kafka sink and an at-least-once Kafka
//! sink. After a restart whose stored positions are rolled back, the source
//! replays from the older position: the at-least-once topic receives the
//! replayed documents again, a `read_committed` consumer of the
//! exactly-once topic sees every change once. The preflight refuses a
//! collection without pre- and post-images. `#[ignore]`d: requires docker.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use checkpoints::{CheckpointStore, MemCheckpointStore};
use ctor::dtor;
use deltaforge_config::PipelineSpec;
use gate_ownership::GateOwned;
use mongodb::Client;
use mongodb::bson::{Document, doc};
use rdkafka::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::Message;
use rest_api::PipelineController;
use runner::pipeline_manager::PipelineManager;
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};

const KAFKA_NAME: &str = "df-mongo-e2e-kafka";
/// The Kafka host port: used by no other suite (the gate runs this suite
/// beside the serial ones; `throughput_e2e` holds 9391).
const KAFKA_PORT: u16 = 9404;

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
        .with_wait_for(WaitFor::Duration { length: Duration::from_secs(15) })
        .with_container_name(KAFKA_NAME)
        .with_env_var("KAFKA_NODE_ID", "1")
        .with_env_var("KAFKA_PROCESS_ROLES", "broker,controller")
        .with_env_var("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:29093")
        .with_env_var(
            "KAFKA_LISTENERS",
            format!(
                "PLAINTEXT://0.0.0.0:29092,CONTROLLER://0.0.0.0:29093,EXTERNAL://0.0.0.0:{KAFKA_PORT}"
            ),
        )
        .with_env_var(
            "KAFKA_ADVERTISED_LISTENERS",
            format!("PLAINTEXT://localhost:29092,EXTERNAL://localhost:{KAFKA_PORT}"),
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

/// A one-member replica set; its URI and a client.
async fn mongo() -> (ContainerAsync<GenericImage>, String, Client) {
    let c = GenericImage::new("mongo", "8.0")
        .with_wait_for(WaitFor::message_on_stdout("Waiting for connections"))
        .with_exposed_port(27017.tcp())
        .with_cmd(["--replSet", "rs0", "--bind_ip_all"])
        .gate_owned()
        .start()
        .await
        .expect("start mongo");
    IDS.lock().unwrap().push(c.id().to_string());
    let port = c.get_host_port_ipv4(27017).await.unwrap();
    let uri = format!("mongodb://127.0.0.1:{port}/?directConnection=true");
    let client = Client::with_uri_str(&uri).await.unwrap();
    client
        .database("admin")
        .run_command(doc! {"replSetInitiate": {
            "_id": "rs0", "members": [{"_id": 0, "host": "localhost:27017"}]
        }})
        .await
        .unwrap();
    for _ in 0..120 {
        let hello = client
            .database("admin")
            .run_command(doc! {"hello": 1})
            .await
            .unwrap();
        if hello.get_bool("isWritablePrimary").unwrap_or(false) {
            return (c, uri, client);
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    panic!("the replica set has no primary");
}

async fn insert(client: &Client, ids: std::ops::RangeInclusive<i64>) {
    let orders = client.database("shop").collection::<Document>("orders");
    for id in ids {
        orders.insert_one(doc! {"_id": id, "v": "x"}).await.unwrap();
    }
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

/// The document id of a native-envelope record.
fn doc_id(payload: &[u8]) -> i64 {
    let v: serde_json::Value = serde_json::from_slice(payload).unwrap();
    let after = if v.get("after").is_some() {
        &v["after"]
    } else {
        &v["payload"]["after"]
    };
    // A 64-bit integer renders as a JSON string.
    after["_id"]
        .as_i64()
        .or_else(|| after["_id"].as_str().and_then(|s| s.parse().ok()))
        .unwrap_or_else(|| panic!("no _id in {v}"))
}

/// How many times each id is in `topic`, read `read_committed`, once at
/// least `want` records arrived and the topic stayed quiet.
async fn ids_in(topic: &str, want: usize) -> BTreeMap<i64, usize> {
    let c: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .set("group.id", format!("mongo-e2e-{}", uuid::Uuid::new_v4()))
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
                *seen.entry(doc_id(m.payload().unwrap())).or_insert(0) += 1;
                total += 1;
            }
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

fn spec(uri: &str) -> PipelineSpec {
    let yaml = format!(
        r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata: {{name: mg, tenant: t}}
spec:
  source:
    type: mongodb
    config:
      id: src-mg
      uri: "{uri}"
      collections: [shop.orders]
  processors: []
  sinks:
    - type: kafka
      config:
        id: once
        brokers: "{brokers}"
        client_conf: {{security.protocol: plaintext}}
        topic: mg_once
        envelope: {{type: native}}
        exactly_once: true
        progress_topic: mg_progress
    - type: kafka
      config:
        id: plain
        brokers: "{brokers}"
        client_conf: {{security.protocol: plaintext}}
        topic: mg_plain
        envelope: {{type: native}}
"#,
        brokers = brokers(),
    );
    serde_yaml::from_str(&yaml).expect("spec")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn a_mongodb_collection_streams_into_kafka_exactly_once() {
    let (_k, (_m, uri, client)) = tokio::join!(kafka(), mongo());
    client
        .database("shop")
        .run_command(doc! {"create": "orders", "changeStreamPreAndPostImages": {"enabled": true}})
        .await
        .unwrap();
    let backend: storage::ArcStorageBackend =
        Arc::new(storage::MemoryStorageBackend::new());
    let store = storage::BackendCheckpointStore::new(Arc::clone(&backend));
    let mgr = PipelineManager::with_backend(Arc::clone(&backend))
        .await
        .unwrap();
    mgr.start_pipeline(spec(&uri))
        .await
        .expect("create pipeline");
    until_status(&mgr, "mg", "running").await;

    insert(&client, 1..=5).await;
    assert_eq!(ids_in("mg_plain", 5).await.len(), 5);
    let behind = store
        .get_raw("src-mg::sink::plain")
        .await
        .unwrap()
        .expect("the plain sink's position after document 5");

    insert(&client, 6..=10).await;
    assert_eq!(ids_in("mg_once", 10).await.len(), 10);
    assert_eq!(ids_in("mg_plain", 10).await.len(), 10);

    mgr.stop("mg").await.unwrap();
    until_status(&mgr, "mg", "stopped").await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    for key in ["src-mg::sink::once", "src-mg::sink::plain"] {
        store.put_raw(key, &behind).await.unwrap();
    }

    mgr.resume("mg").await.unwrap();
    until_status(&mgr, "mg", "running").await;
    insert(&client, 11..=12).await;

    let plain = ids_in("mg_plain", 17).await;
    assert!(
        (6..=10).all(|i| plain.get(&i) == Some(&2)),
        "the source replayed documents 6 to 10: {plain:?}"
    );
    let once = ids_in("mg_once", 12).await;
    let want: BTreeMap<i64, usize> = (1..=12).map(|i| (i, 1)).collect();
    assert_eq!(once, want);
    mgr.stop("mg").await.unwrap();
}

/// Documents there before the start are copied online while writes go
/// on, and a restart in the middle of the copy repeats nothing in the
/// exactly-once topic: every document is in it once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn a_mongodb_collection_snapshots_and_streams_into_kafka_exactly_once() {
    let (_k, (_m, uri, client)) = tokio::join!(kafka(), mongo());
    client
        .database("shop")
        .run_command(doc! {"create": "orders", "changeStreamPreAndPostImages": {"enabled": true}})
        .await
        .unwrap();
    let docs: Vec<Document> =
        (1..=1_000i64).map(|i| doc! {"_id": i, "v": "x"}).collect();
    client
        .database("shop")
        .collection::<Document>("orders")
        .insert_many(docs)
        .await
        .unwrap();
    let backend: storage::ArcStorageBackend =
        Arc::new(storage::MemoryStorageBackend::new());
    let mgr = PipelineManager::with_backend(Arc::clone(&backend))
        .await
        .unwrap();
    let mut s = spec(&uri);
    if let deltaforge_config::SourceCfg::Mongodb(c) = &mut s.spec.source {
        c.snapshot = deltaforge_config::SnapshotCfg {
            mode: deltaforge_config::SnapshotMode::Initial,
            chunk_size: 5,
            max_parallel_tables: 1,
            ..Default::default()
        };
    }
    s.metadata.name = "mgsnap".into();
    if let deltaforge_config::SourceCfg::Mongodb(c) = &mut s.spec.source {
        c.id = "src-mgsnap".into();
    }
    for sink in &mut s.spec.sinks {
        if let deltaforge_config::SinkCfg::Kafka(k) = sink {
            k.topic = k.topic.replace("mg_", "mgs_");
            if let Some(p) = k.progress_topic.as_mut() {
                *p = p.replace("mg_", "mgs_");
            }
        }
    }
    mgr.start_pipeline(s).await.expect("create pipeline");
    until_status(&mgr, "mgsnap", "running").await;
    insert(&client, 2_001..=2_020).await;
    // Stop once part of the copy arrived, then resume.
    ids_in("mgs_plain", 200).await;
    mgr.stop("mgsnap").await.unwrap();
    until_status(&mgr, "mgsnap", "stopped").await;
    mgr.resume("mgsnap").await.unwrap();
    until_status(&mgr, "mgsnap", "running").await;
    insert(&client, 2_021..=2_030).await;
    let once = ids_in("mgs_once", 1_030).await;
    let want: BTreeMap<i64, usize> =
        (1..=1_000).chain(2_001..=2_030).map(|i| (i, 1)).collect();
    assert_eq!(once, want, "every document once in the exactly-once topic");
    mgr.stop("mgsnap").await.unwrap();
}

/// `spec` under pipeline `name`, source id `src-<name>` and topics of
/// `<name>_`.
fn named(uri: &str, name: &str) -> PipelineSpec {
    let mut s = spec(uri);
    s.metadata.name = name.into();
    if let deltaforge_config::SourceCfg::Mongodb(c) = &mut s.spec.source {
        c.id = format!("src-{name}");
    }
    for sink in &mut s.spec.sinks {
        if let deltaforge_config::SinkCfg::Kafka(k) = sink {
            k.topic = k.topic.replace("mg_", &format!("{name}_"));
            if let Some(p) = k.progress_topic.as_mut() {
                *p = p.replace("mg_", &format!("{name}_"));
            }
        }
    }
    s
}

fn job(tables: &[&str]) -> rest_api::pipelines::SnapshotJobRequest {
    rest_api::pipelines::SnapshotJobRequest {
        tables: tables.iter().map(|t| t.to_string()).collect(),
        request_id: None,
        resync: vec![],
    }
}

/// A table job asked for through the API copies the collection again:
/// each document arrives once more, as a read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn a_table_job_through_the_api_copies_a_collection_again() {
    let (_k, (_m, uri, client)) = tokio::join!(kafka(), mongo());
    client
        .database("shop")
        .run_command(doc! {"create": "orders", "changeStreamPreAndPostImages": {"enabled": true}})
        .await
        .unwrap();
    let backend: storage::ArcStorageBackend =
        Arc::new(storage::MemoryStorageBackend::new());
    let mgr = PipelineManager::with_backend(Arc::clone(&backend))
        .await
        .unwrap();
    mgr.start_pipeline(named(&uri, "mgjob"))
        .await
        .expect("create pipeline");
    until_status(&mgr, "mgjob", "running").await;
    insert(&client, 1..=5).await;
    assert_eq!(ids_in("mgjob_plain", 5).await.len(), 5);
    let created = mgr
        .snapshot_job_create("mgjob", "src-mgjob", job(&["shop.orders"]))
        .await
        .expect("create a table job");
    assert!(created.get("id").is_some(), "{created}");
    let twice: BTreeMap<i64, usize> = (1..=5).map(|i| (i, 2)).collect();
    assert_eq!(ids_in("mgjob_plain", 10).await, twice);
    assert_eq!(ids_in("mgjob_once", 10).await, twice);
    mgr.stop("mgjob").await.unwrap();
}

/// A job for a collection the source does not capture is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn a_job_for_an_unselected_collection_is_refused() {
    let (_k, (_m, uri, client)) = tokio::join!(kafka(), mongo());
    client
        .database("shop")
        .run_command(doc! {"create": "orders", "changeStreamPreAndPostImages": {"enabled": true}})
        .await
        .unwrap();
    let backend: storage::ArcStorageBackend =
        Arc::new(storage::MemoryStorageBackend::new());
    let mgr = PipelineManager::with_backend(Arc::clone(&backend))
        .await
        .unwrap();
    mgr.start_pipeline(named(&uri, "mgref"))
        .await
        .expect("create pipeline");
    until_status(&mgr, "mgref", "running").await;
    let e = mgr
        .snapshot_job_create("mgref", "src-mgref", job(&["shop.other"]))
        .await
        .expect_err("refused");
    assert!(format!("{e:?}").contains("shop.other"), "{e:?}");
    mgr.stop("mgref").await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn the_preflight_refuses_a_collection_without_images() {
    let (_m, uri, client) = mongo().await;
    client
        .database("shop")
        .create_collection("orders")
        .await
        .unwrap();
    let chkpt: Arc<dyn CheckpointStore> =
        Arc::new(MemCheckpointStore::new().unwrap());
    let report = runner::preflight::check_all(&[spec(&uri)], &chkpt).await;
    let hard = &report.pipelines[0].hard_errors;
    assert!(
        hard.iter().any(|e| e.contains("shop.orders")
            && e.contains("changeStreamPreAndPostImages")),
        "{hard:?}"
    );
    client
        .database("shop")
        .run_command(doc! {"collMod": "orders", "changeStreamPreAndPostImages": {"enabled": true}})
        .await
        .unwrap();
    let report = runner::preflight::check_all(&[spec(&uri)], &chkpt).await;
    let hard = &report.pipelines[0].hard_errors;
    assert!(
        !hard
            .iter()
            .any(|e| e.contains("changeStreamPreAndPostImages")),
        "{hard:?}"
    );
}
