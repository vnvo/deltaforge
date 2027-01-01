//! The Kafka sink against the Azure Event Hubs emulator (its Kafka
//! endpoint): order per key, the default key and the event id on a resend.
//! The emulator advertises its Kafka listener as port 9092, so the suite
//! maps host port 9092 (no other suite uses it). Exactly-once is not
//! tested: the emulator has no Kafka transactions.
//!
//! Run with:
//! ```bash
//! cargo test -p sinks --test event_hubs_kafka_tests -- --include-ignored
//! ```

#[path = "sink_test_common.rs"]
#[allow(dead_code)]
mod sink_test_common;

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use ctor::dtor;
use deltaforge_config::KafkaSinkCfg;
use deltaforge_core::canonical::fixture;
use deltaforge_core::{Event, Sink};
use gate_ownership::GateOwned;
use rdkafka::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::Message;
use serde_json::{Value, json};
use sink_test_common::{
    make_event_for_table, make_large_event, make_test_event,
};
use sinks::KafkaSink;
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};
use tokio::sync::OnceCell;
use tokio_util::sync::CancellationToken;

/// The emulator's connection string (its documented development key).
const CONNECTION: &str = "Endpoint=sb://localhost;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";

/// The event hubs: `orders` (4 partitions), `resend` (1), `pk` (2), `small`
/// (1) and `codec` (1), each with consumer group `cg1`.
const CONFIG: &str = r#"{"UserConfig":{"NamespaceConfig":[{"Type":"EventHub","Name":"emulatorNs1","Entities":[
{"Name":"orders","PartitionCount":4,"ConsumerGroups":[{"Name":"cg1"}]},
{"Name":"resend","PartitionCount":1,"ConsumerGroups":[{"Name":"cg1"}]},
{"Name":"pk","PartitionCount":2,"ConsumerGroups":[{"Name":"cg1"}]},
{"Name":"small","PartitionCount":1,"ConsumerGroups":[{"Name":"cg1"}]},
{"Name":"codec","PartitionCount":1,"ConsumerGroups":[{"Name":"cg1"}]}]}],
"LoggingConfig":{"Type":"Console"}}}"#;

struct Emulator {
    emulator: ContainerAsync<GenericImage>,
    azurite: ContainerAsync<GenericImage>,
    kafka: String,
}

static EMULATOR: OnceCell<Emulator> = OnceCell::const_new();

#[dtor]
fn cleanup() {
    if let Some(e) = EMULATOR.get() {
        // `-v`: Azurite's `/data` volume too.
        for id in [e.emulator.id(), e.azurite.id()] {
            std::process::Command::new("docker")
                .args(["rm", "-f", "-v", id])
                .output()
                .ok();
        }
    }
    // The suite's own network, also after a failed start (an error if it
    // does not exist is ignored).
    std::process::Command::new("docker")
        .args(["network", "rm", &network_name()])
        .output()
        .ok();
}

/// The test process's container network.
fn network_name() -> String {
    format!("df-eventhubs-{}", std::process::id())
}

async fn emulator() -> &'static Emulator {
    EMULATOR
        .get_or_init(|| async {
            // The emulator needs host port 9092; say so when it is taken.
            if let Err(e) = std::net::TcpListener::bind("0.0.0.0:9092") {
                panic!(
                    "host port 9092 is in use ({e}): the Event Hubs emulator needs it \
                     (stop a local Kafka, for example the dev compose stack)"
                );
            }
            let tag = std::process::id();
            let network = network_name();
            let azurite_name = format!("df-azurite-{tag}");
            let azurite = GenericImage::new(
                "mcr.microsoft.com/azure-storage/azurite",
                "3.38.0@sha256:c26024d62bf4a5b88a40968afd217234c00e1fc9a4790dc6105d1ca7979f6eec",
            )
            .with_wait_for(WaitFor::message_on_stdout("Table service is successfully listening"))
            .with_network(network.clone())
            .with_container_name(azurite_name.clone())
            .gate_owned()
            .start()
            .await
            .expect("start Azurite");
            let emulator = GenericImage::new(
                "mcr.microsoft.com/azure-messaging/eventhubs-emulator",
                "2.2.1@sha256:be413f0d59541621879e6d197d73f64f3b3ac5fa45861641fdc1430252b8b44b",
            )
            .with_mapped_port(9092, 9092.tcp())
            .with_network(network)
            .with_env_var("ACCEPT_EULA", "Y")
            .with_env_var("BLOB_SERVER", azurite_name.clone())
            .with_env_var("METADATA_SERVER", azurite_name)
            .with_copy_to(
                "/Eventhubs_Emulator/ConfigFiles/Config.json",
                CONFIG.as_bytes().to_vec(),
            )
            .gate_owned()
            .start()
            .await
            .expect("start the Event Hubs emulator");
            // Ready when the Kafka endpoint answers a metadata request for
            // a configured event hub (the emulator's health check can stay
            // unhealthy for a while after start).
            let kafka = "127.0.0.1:9092".to_string();
            let deadline = Instant::now() + Duration::from_secs(120);
            while partitions(&kafka, "orders").await.is_none() {
                if Instant::now() > deadline {
                    let logs = emulator.stdout_to_vec().await.unwrap_or_default();
                    panic!(
                        "the Event Hubs emulator answers no Kafka metadata within 120 s:\n{}",
                        String::from_utf8_lossy(&logs)
                    );
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            Emulator {
                emulator,
                azurite,
                kafka,
            }
        })
        .await
}

/// SASL over plaintext with the emulator's connection string.
fn sasl() -> Value {
    json!({
        "security.protocol": "SASL_PLAINTEXT",
        "sasl.mechanism": "PLAIN",
        "sasl.username": "$ConnectionString",
        "sasl.password": CONNECTION,
        // Event Hubs takes no LZ4 (the sink's default); gzip only on
        // Premium and Dedicated, and not on the emulator.
        "compression.type": "none",
    })
}

fn sink_with(
    topic: &str,
    extra: Value,
    lookup: Option<sinks::elasticsearch::EsSchemaResolver>,
) -> anyhow::Result<KafkaSink> {
    let e = EMULATOR.get().expect("emulator started");
    let mut v = json!({
        "id": "eh",
        "brokers": e.kafka,
        "topic": topic,
        "client_conf": sasl(),
        "send_timeout_secs": 30,
    });
    for (k, x) in extra.as_object().unwrap() {
        if k == "client_conf" {
            v["client_conf"]
                .as_object_mut()
                .unwrap()
                .extend(x.as_object().unwrap().clone());
        } else {
            v[k] = x.clone();
        }
    }
    let cfg: KafkaSinkCfg = serde_json::from_value(v)?;
    Ok(KafkaSink::new(
        &cfg,
        CancellationToken::new(),
        "eh",
        None,
        &sinks::ResolvedSinkCreds::default(),
    )?
    .with_table_resolver(lookup))
}

/// A consumer of the emulator (no group membership: partitions are
/// assigned directly, so tests that run at the same time never rebalance
/// each other).
fn consumer(kafka: &str) -> StreamConsumer {
    let mut cfg = ClientConfig::new();
    cfg.set("bootstrap.servers", kafka)
        .set("group.id", "cg1")
        .set("enable.auto.commit", "false");
    for k in [
        "security.protocol",
        "sasl.mechanism",
        "sasl.username",
        "sasl.password",
    ] {
        cfg.set(k, sasl()[k].as_str().unwrap());
    }
    cfg.create().unwrap()
}

/// The partition count of `topic`, if the endpoint answers within 2 s.
async fn partitions(kafka: &str, topic: &str) -> Option<i32> {
    let c = consumer(kafka);
    let topic = topic.to_string();
    tokio::task::spawn_blocking(move || {
        let md = c
            .fetch_metadata(Some(&topic), Duration::from_secs(2))
            .ok()?;
        let t = md.topics().iter().find(|t| t.name() == topic)?;
        (t.error().is_none() && !t.partitions().is_empty())
            .then(|| t.partitions().len() as i32)
    })
    .await
    .ok()
    .flatten()
}

/// Every record of `topic` from the start: (key, native body), within 30 s,
/// then 3 s of quiet once `n` arrived.
async fn read(topic: &str, n: usize) -> Vec<(String, Value)> {
    use rdkafka::{Offset, TopicPartitionList};
    let e = emulator().await;
    let count = partitions(&e.kafka, topic).await.expect("topic metadata");
    let c = consumer(&e.kafka);
    let mut tpl = TopicPartitionList::new();
    for p in 0..count {
        tpl.add_partition_offset(topic, p, Offset::Beginning)
            .unwrap();
    }
    c.assign(&tpl).unwrap();
    let mut out = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let wait = if out.len() >= n {
            Duration::from_secs(3)
        } else {
            deadline.saturating_duration_since(Instant::now())
        };
        match tokio::time::timeout(wait, c.recv()).await {
            Ok(Ok(m)) => out.push((
                m.key()
                    .map(|k| String::from_utf8_lossy(k).into_owned())
                    .unwrap_or_default(),
                serde_json::from_slice(m.payload().unwrap_or_default())
                    .unwrap_or(Value::Null),
            )),
            Ok(Err(err)) => panic!("consume {topic}: {err}"),
            Err(_) => return out,
        }
    }
}

fn event_id(body: &Value) -> String {
    body["event_id"].as_str().unwrap_or_default().to_string()
}

fn want_id(e: &Event) -> String {
    e.event_id.as_ref().unwrap().to_string()
}

#[tokio::test]
#[ignore = "requires docker"]
async fn rows_arrive_in_order_per_key() {
    emulator().await;
    let s =
        sink_with("orders", json!({"key": "${source.table}"}), None).unwrap();
    let tables = ["a", "b", "c"];
    let events: Vec<Event> = (1..=30)
        .map(|i| make_event_for_table(i, tables[(i % 3) as usize]))
        .collect();
    let r = s.send_batch(&events).await.unwrap();
    assert!(r.dlq_failures.is_empty());
    let got = read("orders", 30).await;
    assert_eq!(got.len(), 30);
    let mut by_key: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (k, body) in &got {
        by_key.entry(k.clone()).or_default().push(event_id(body));
    }
    for t in tables {
        let want: Vec<String> = events
            .iter()
            .filter(|e| e.source.table == t)
            .map(want_id)
            .collect();
        assert_eq!(by_key.get(t), Some(&want), "key {t}");
    }
}

#[tokio::test]
#[ignore = "requires docker"]
async fn the_default_key_is_the_table_and_primary_key() {
    emulator().await;
    let lookup: sinks::elasticsearch::EsSchemaResolver =
        std::sync::Arc::new(|_t: &str| {
            Ok(Some(sinks::clickhouse::TableColumns {
                columns: vec![],
                primary_key: vec!["id".into()],
            }))
        });
    let s = sink_with("pk", json!({}), Some(lookup)).unwrap();
    let events: Vec<Event> = (1..=10)
        .map(|i| {
            let mut e = make_test_event(i);
            e.after = Some(fixture::row(json!({"id": 1 + i % 2, "n": i})));
            e
        })
        .collect();
    s.send_batch(&events).await.unwrap();
    let got = read("pk", 10).await;
    assert_eq!(got.len(), 10);
    for row in [1i64, 2] {
        let key = format!("testdb.table|{row}");
        let ids: Vec<String> = got
            .iter()
            .filter(|(k, _)| *k == key)
            .map(|(_, b)| event_id(b))
            .collect();
        let want: Vec<String> = events
            .iter()
            .enumerate()
            .filter(|(i, _)| 1 + (*i as i64 + 1) % 2 == row)
            .map(|(_, e)| want_id(e))
            .collect();
        assert_eq!(ids, want, "key {key}");
    }
}

#[tokio::test]
#[ignore = "requires docker"]
async fn a_resent_batch_carries_the_same_event_ids() {
    emulator().await;
    let s = sink_with("resend", json!({}), None).unwrap();
    let events: Vec<Event> = (1..=10).map(make_test_event).collect();
    s.send_batch(&events).await.unwrap();
    s.send_batch(&events).await.unwrap();
    let got = read("resend", 20).await;
    assert_eq!(got.len(), 20);
    let mut count: BTreeMap<String, usize> = BTreeMap::new();
    for (_, b) in &got {
        *count.entry(event_id(b)).or_default() += 1;
    }
    let want: BTreeSet<String> = events.iter().map(want_id).collect();
    assert_eq!(count.keys().cloned().collect::<BTreeSet<_>>(), want);
    assert!(count.values().all(|n| *n == 2), "{count:?}");
}

/// The sink's default codec (LZ4) is refused by Event Hubs: the sink stops
/// with a fatal error (it is not retried forever).
#[tokio::test]
#[ignore = "requires docker"]
async fn the_default_lz4_stops_with_an_incident() {
    emulator().await;
    let s = sink_with(
        "codec",
        json!({"client_conf": {"compression.type": "lz4"}, "send_timeout_secs": 10}),
        None,
    )
    .unwrap();
    let started = Instant::now();
    let e = s.send_batch(&[make_test_event(1)]).await.unwrap_err();
    assert!(
        matches!(e, deltaforge_core::SinkError::Fatal { .. }),
        "{e:?}"
    );
    assert!(e.to_string().contains("broker_refused"), "{e}");
    assert!(
        started.elapsed() < Duration::from_secs(30),
        "{:?}",
        started.elapsed()
    );
}

/// A record over `message.max.bytes` (1 MB on Event Hubs) fails on its own;
/// the others arrive.
#[tokio::test]
#[ignore = "requires docker"]
async fn an_oversized_record_is_a_per_event_failure() {
    emulator().await;
    let s = sink_with(
        "small",
        json!({"client_conf": {"message.max.bytes": "1000000"}}),
        None,
    )
    .unwrap();
    let events = vec![
        make_test_event(1),
        make_large_event(2, 1_200_000),
        make_test_event(3),
    ];
    let r = s.send_batch(&events).await.unwrap();
    let idx: Vec<usize> = r.dlq_failures.iter().map(|(i, _)| *i).collect();
    assert_eq!(idx, [1], "{:?}", r.dlq_failures);
    assert_eq!(read("small", 2).await.len(), 2);
}
