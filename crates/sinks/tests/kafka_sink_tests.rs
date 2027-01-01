//! Integration tests for Kafka sink.
//!
//! These tests require Docker and pull `confluentinc/cp-kafka:7.5.0`.
//!
//! Run with:
//! ```bash
//! cargo test -p sinks --test kafka_sink_tests -- --include-ignored --nocapture --test-threads=1
//! ```

use anyhow::Result;
use ctor::dtor;
use deltaforge_config::{EncodingCfg, EnvelopeCfg, KafkaSinkCfg};
use deltaforge_core::canonical::fixture;
use deltaforge_core::{
    Event, EventRouting, Op, Sink, SourceInfo, SourcePosition, TypeMapping,
};
use gate_ownership::GateOwned;
use rdkafka::Message;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::Headers;
use serde_json::json;
use sinks::kafka::KafkaSink;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;
use testcontainers::{
    ContainerAsync, GenericImage, ImageExt,
    core::{IntoContainerPort, WaitFor},
    runners::AsyncRunner,
};
use tokio::sync::OnceCell;
use tokio::time::{Duration, sleep, timeout};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

mod sink_test_common;
use sink_test_common::{
    init_test_tracing, make_event_for_table, make_large_event, make_test_event,
};

// =============================================================================
// Shared Test Infrastructure
// =============================================================================

const KAFKA_PORT: u16 = 9192;
const KAFKA_INTERNAL_PORT: u16 = 29092;

/// Shared Kafka container - initialized once, reused by all tests.
static KAFKA_CONTAINER: OnceCell<ContainerAsync<GenericImage>> =
    OnceCell::const_new();

#[dtor]
fn cleanup() {
    // Force container cleanup on process exit
    if let Some(container) = KAFKA_CONTAINER.get() {
        std::process::Command::new("docker")
            .args(["rm", "-f", container.id()])
            .output()
            .ok();
    }
}

/// Get or start the shared Kafka container (KRaft mode, no Zookeeper).
async fn get_kafka_container() -> &'static ContainerAsync<GenericImage> {
    KAFKA_CONTAINER
        .get_or_init(|| async {
            info!("starting Kafka container (KRaft mode)...");

            // Use KRaft-based Kafka (no Zookeeper needed)
            let image = GenericImage::new("confluentinc/cp-kafka", "7.5.0")
                .with_wait_for(WaitFor::Duration { length: Duration::from_secs(15) })
                .with_env_var("KAFKA_NODE_ID", "1")
                .with_env_var("KAFKA_PROCESS_ROLES", "broker,controller")
                .with_env_var("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:29093")
                .with_env_var("KAFKA_LISTENERS", format!(
                    "PLAINTEXT://0.0.0.0:{},CONTROLLER://0.0.0.0:29093,EXTERNAL://0.0.0.0:{}",
                    KAFKA_INTERNAL_PORT, KAFKA_PORT
                ))
                .with_env_var("KAFKA_ADVERTISED_LISTENERS", format!(
                    "PLAINTEXT://localhost:{},EXTERNAL://localhost:{}",
                    KAFKA_INTERNAL_PORT, KAFKA_PORT
                ))
                .with_env_var("KAFKA_LISTENER_SECURITY_PROTOCOL_MAP", 
                    "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT,EXTERNAL:PLAINTEXT")
                .with_env_var("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER")
                .with_env_var("KAFKA_INTER_BROKER_LISTENER_NAME", "PLAINTEXT")
                .with_env_var("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1")
                .with_env_var("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
                .with_env_var("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1")
                .with_env_var("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
                .with_env_var("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "true")
                .with_env_var("CLUSTER_ID", "MkU3OEVBNTcwNTJENDM2Qg")
                .with_mapped_port(KAFKA_PORT, KAFKA_PORT.tcp());

            let container = image.gate_owned().start().await.expect("start kafka container");
            info!("Kafka container started: {}", container.id());

            // Wait for Kafka to be fully ready
            wait_for_kafka(&brokers(), Duration::from_secs(60))
                .await
                .expect("Kafka should be ready");

            container
        })
        .await
}

/// Poll Kafka until it's ready to accept connections.
async fn wait_for_kafka(
    brokers: &str,
    timeout_duration: Duration,
) -> Result<()> {
    let deadline = Instant::now() + timeout_duration;

    while Instant::now() < deadline {
        // Try to create an admin client and list topics
        let admin_result: Result<AdminClient<DefaultClientContext>, _> =
            ClientConfig::new()
                .set("bootstrap.servers", brokers)
                .set("socket.timeout.ms", "5000")
                .set("request.timeout.ms", "5000")
                .create();

        if let Ok(admin) = admin_result {
            // Try to fetch metadata
            let metadata_result = tokio::task::spawn_blocking(move || {
                admin
                    .inner()
                    .fetch_metadata(None, std::time::Duration::from_secs(5))
            })
            .await;

            if let Ok(Ok(_)) = metadata_result {
                info!("Kafka is ready");
                return Ok(());
            }
        }

        debug!("waiting for Kafka...");
        sleep(Duration::from_millis(500)).await;
    }

    anyhow::bail!("Kafka not ready after {:?}", timeout_duration)
}

fn brokers() -> String {
    format!("localhost:{}", KAFKA_PORT)
}

/// Create a unique topic name for each test.
fn test_topic(test_name: &str) -> String {
    format!("df-test-{}", test_name.replace('_', "-"))
}

/// Create a topic with proper configuration.
async fn create_topic(
    brokers: &str,
    topic: &str,
    partitions: i32,
) -> Result<()> {
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .create()?;

    let new_topic =
        NewTopic::new(topic, partitions, TopicReplication::Fixed(1));

    let opts =
        AdminOptions::new().operation_timeout(Some(Duration::from_secs(10)));

    let results = admin.create_topics(&[new_topic], &opts).await?;

    for result in results {
        match result {
            Ok(_) => debug!("created topic: {}", topic),
            Err((_, err)) => {
                // Ignore "topic already exists" error
                if !err.to_string().contains("already exists") {
                    warn!("failed to create topic {}: {:?}", topic, err);
                }
            }
        }
    }

    // Give Kafka a moment to propagate topic metadata
    sleep(Duration::from_millis(500)).await;
    Ok(())
}

/// Delete a topic (cleanup).
async fn delete_topic(brokers: &str, topic: &str) -> Result<()> {
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .create()?;

    let opts =
        AdminOptions::new().operation_timeout(Some(Duration::from_secs(10)));
    let _ = admin.delete_topics(&[topic], &opts).await;
    debug!("deleted topic: {}", topic);
    Ok(())
}

/// Create a consumer for reading messages from a topic.
fn create_consumer(
    brokers: &str,
    topic: &str,
    group_id: &str,
) -> Result<StreamConsumer> {
    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("group.id", group_id)
        .set("auto.offset.reset", "earliest")
        .set("enable.partition.eof", "false")
        .set("session.timeout.ms", "6000")
        .create()?;

    consumer.subscribe(&[topic])?;
    Ok(consumer)
}

/// Consume messages from a topic until a condition is met or timeout.
async fn consume_until<F>(
    consumer: &StreamConsumer,
    timeout_duration: Duration,
    mut condition: F,
) -> Vec<Vec<u8>>
where
    F: FnMut(&[Vec<u8>]) -> bool,
{
    let deadline = Instant::now() + timeout_duration;
    let mut messages = Vec::new();

    while Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(Instant::now());
        match timeout(remaining, consumer.recv()).await {
            Ok(Ok(msg)) => {
                if let Some(payload) = msg.payload() {
                    messages.push(payload.to_vec());
                    if condition(&messages) {
                        break;
                    }
                }
            }
            Ok(Err(e)) => {
                warn!("consumer error: {}", e);
                break;
            }
            Err(_) => break,
        }
    }

    messages
}

// =============================================================================
// Test Helpers
// =============================================================================

/// Standard per-test setup: tracing, shared container, brokers, topic creation.
/// Returns (brokers, topic). Container is kept alive via the shared static.
async fn setup(test_name: &str, partitions: i32) -> Result<(String, String)> {
    init_test_tracing();
    get_kafka_container().await;
    let brokers = brokers();
    let topic = test_topic(test_name);
    create_topic(&brokers, &topic, partitions).await?;
    Ok((brokers, topic))
}

/// Build a KafkaSink with standard defaults (Native envelope, Json, required,
/// 30s timeout). Pass the varying fields; everything else is zero-config.
fn make_sink(
    id: &str,
    brokers: &str,
    topic: &str,
    envelope: EnvelopeCfg,
) -> Result<KafkaSink> {
    let cfg = KafkaSinkCfg {
        encode_workers: None,
        json_wide_integers: Default::default(),
        id: id.into(),
        brokers: brokers.into(),
        topic: topic.into(),
        key: None,
        envelope,
        encoding: EncodingCfg::Json,
        required: Some(true),
        exactly_once: None,
        progress_topic: None,
        transaction_timeout_ms: None,
        send_timeout_secs: Some(30),
        client_conf: HashMap::from([(
            "security.protocol".to_string(),
            "plaintext".to_string(),
        )]),
        secret_refs: Default::default(),
        filter: None,
    };
    KafkaSink::new(
        &cfg,
        CancellationToken::new(),
        "",
        None,
        &sinks::ResolvedSinkCreds::default(),
    )
}

/// Consume up to `n` messages, waiting at most `secs` seconds.
async fn consume_n(
    consumer: &StreamConsumer,
    n: usize,
    secs: u64,
) -> Vec<Vec<u8>> {
    consume_until(consumer, Duration::from_secs(secs), |m| m.len() >= n).await
}

// =============================================================================
// Basic Functionality Tests
// =============================================================================

/// Test that a single event is written to the topic correctly.
#[tokio::test]
#[ignore = "requires docker"]
async fn kafka_sink_sends_single_event() -> Result<()> {
    let (brokers, topic) = setup("single", 1).await?;

    let sink = make_sink("test-kafka", &brokers, &topic, EnvelopeCfg::Native)?;

    let event = make_test_event(1);
    sink.send(&event).await?;

    // Consume and verify
    let consumer = create_consumer(&brokers, &topic, "test-single-consumer")?;
    let messages = consume_n(&consumer, 1, 10).await;

    assert!(!messages.is_empty(), "should receive at least one message");

    let parsed: serde_json::Value = serde_json::from_slice(&messages[0])?;
    // The native envelope is the event's native rendering.
    assert_eq!(
        parsed,
        event.native_value(deltaforge_core::NativeOpts::default())?
    );

    info!("✓ single event sent successfully");
    delete_topic(&brokers, &topic).await?;
    Ok(())
}

/// Test batch send with rdkafka batching.
#[tokio::test]
#[ignore = "requires docker"]
async fn kafka_sink_sends_batch() -> Result<()> {
    let (brokers, topic) = setup("batch", 3).await?;

    let sink =
        make_sink("test-kafka-batch", &brokers, &topic, EnvelopeCfg::Native)?;

    // Send a batch of 100 events
    let events: Vec<Event> = (0..100).map(make_test_event).collect();
    sink.send_batch(&events).await?;
    // Nothing stays buffered behind an acknowledged batch: the checkpoint
    // barrier acknowledges.
    sink.barrier(
        &deltaforge_core::BarrierKind::Terminal,
        &deltaforge_core::SinkBatchContext {
            checkpoint: deltaforge_core::CheckpointMeta::from_vec(
                b"cp".to_vec(),
            ),
            durable_watermark: None,
            batch_id: None,
            piece: None,
            job: None,
        },
    )
    .await?;

    // Consume all messages
    let consumer = create_consumer(&brokers, &topic, "test-batch-consumer")?;
    let messages = consume_n(&consumer, 100, 30).await;

    assert_eq!(messages.len(), 100, "should receive all 100 messages");

    info!("✓ batch of 100 events sent successfully");
    delete_topic(&brokers, &topic).await?;
    Ok(())
}

/// A large batch's encoding gives way to the runtime's other tasks: on one
/// thread, a task beside it is never held up for long, so a source sharing
/// the sink's worker is not queued behind a whole batch's encoding.
#[tokio::test(flavor = "current_thread")]
#[ignore = "requires docker"]
async fn kafka_sink_batch_lets_other_tasks_run() -> Result<()> {
    let (brokers, topic) = setup("cooperative", 3).await?;
    let sink = make_sink(
        "test-kafka-cooperative",
        &brokers,
        &topic,
        EnvelopeCfg::Native,
    )?;
    let events: Vec<Event> = (0..30_000).map(make_test_event).collect();
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    // Timed from before the batch starts: a task never run during the
    // batch waited all of it.
    let mut last = Instant::now();
    let beside = tokio::spawn({
        let stop = Arc::clone(&stop);
        async move {
            let mut longest = Duration::ZERO;
            loop {
                let now = Instant::now();
                longest = longest.max(now - last);
                last = now;
                if stop.load(std::sync::atomic::Ordering::SeqCst) {
                    return longest;
                }
                tokio::task::yield_now().await;
            }
        }
    });
    let started = Instant::now();
    sink.send_batch(&events).await?;
    let took = started.elapsed();
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    let longest = beside.await?;
    info!(?took, ?longest, "30000-event batch beside a yielding task");
    assert!(
        longest < Duration::from_millis(50),
        "the task beside the batch waited {longest:?} (the batch took {took:?})"
    );
    delete_topic(&brokers, &topic).await?;
    Ok(())
}

/// Test that empty batch is a no-op.
#[tokio::test]
#[ignore = "requires docker"]
async fn kafka_sink_empty_batch_is_noop() -> Result<()> {
    let (brokers, topic) = setup("empty-batch", 1).await?;

    let sink =
        make_sink("test-kafka-empty", &brokers, &topic, EnvelopeCfg::Native)?;

    // Send empty batch - should not produce any messages
    sink.send_batch(&[]).await?;

    info!("✓ empty batch is a no-op");
    delete_topic(&brokers, &topic).await?;
    Ok(())
}

// =============================================================================
// Envelope Format Tests
// =============================================================================

/// Test Native envelope format (direct Event serialization).
#[tokio::test]
#[ignore = "requires docker"]
async fn kafka_sink_native_envelope() -> Result<()> {
    let (brokers, topic) = setup("native-envelope", 1).await?;

    let sink = make_sink("test-native", &brokers, &topic, EnvelopeCfg::Native)?;

    let event = make_test_event(1);
    sink.send(&event).await?;

    let consumer = create_consumer(&brokers, &topic, "test-native-consumer")?;
    let messages = consume_n(&consumer, 1, 10).await;

    assert!(!messages.is_empty(), "should receive message");

    // Native envelope serializes Event directly (Debezium payload structure)
    let parsed: serde_json::Value = serde_json::from_slice(&messages[0])?;

    // Verify native format has top-level Debezium-compatible fields
    assert!(
        parsed.get("op").is_some(),
        "native format should have 'op' field at top level"
    );
    assert!(
        parsed.get("source").is_some(),
        "native format should have 'source' field at top level"
    );

    // Verify it's NOT wrapped in a payload (that's what Debezium envelope does)
    assert!(
        parsed.get("payload").is_none(),
        "native format should NOT have 'payload' wrapper"
    );

    // Verify the op value is a valid Debezium code
    let op = parsed.get("op").and_then(|v| v.as_str());
    assert!(
        matches!(
            op,
            Some("c") | Some("u") | Some("d") | Some("r") | Some("t")
        ),
        "op should be a valid Debezium operation code, got: {:?}",
        op
    );

    info!("✓ native envelope format works correctly");
    delete_topic(&brokers, &topic).await?;
    Ok(())
}

/// Test Debezium envelope format (payload wrapper).
#[tokio::test]
#[ignore = "requires docker"]
async fn kafka_sink_debezium_envelope() -> Result<()> {
    let (brokers, topic) = setup("debezium-envelope", 1).await?;

    let sink =
        make_sink("test-debezium", &brokers, &topic, EnvelopeCfg::Debezium)?;

    let event = make_test_event(1);
    sink.send(&event).await?;

    let consumer = create_consumer(&brokers, &topic, "test-debezium-consumer")?;
    let messages = consume_n(&consumer, 1, 10).await;

    assert!(!messages.is_empty(), "should receive message");

    // Debezium envelope wraps event in {"payload": <event>}
    let parsed: serde_json::Value = serde_json::from_slice(&messages[0])?;

    // Verify Debezium format has payload wrapper
    assert!(
        parsed.get("schema").is_some(),
        "debezium format must have 'schema' field"
    );
    assert!(
        parsed.get("schema").unwrap().is_null(),
        "debezium schema should be null (schemaless mode)"
    );
    assert!(
        parsed.get("payload").is_some(),
        "debezium format must have 'payload' wrapper"
    );
    assert!(
        parsed.get("payload").unwrap().is_object(),
        "payload must be an object"
    );

    // Verify payload contains the event fields (op, source, etc.)
    let payload = parsed.get("payload").unwrap();
    assert!(
        payload.get("op").is_some(),
        "payload should contain 'op' field"
    );
    assert!(
        payload.get("source").is_some(),
        "payload should contain 'source' field"
    );

    // Verify the op value is a valid Debezium code
    let op = payload.get("op").and_then(|v| v.as_str());
    assert!(
        matches!(
            op,
            Some("c") | Some("u") | Some("d") | Some("r") | Some("t")
        ),
        "op should be a valid Debezium operation code, got: {:?}",
        op
    );

    // Verify source block has connector info
    let source = payload.get("source").unwrap();
    assert!(
        source.get("connector").is_some(),
        "source should have 'connector' field"
    );

    info!("✓ debezium envelope format works correctly");
    delete_topic(&brokers, &topic).await?;
    Ok(())
}

/// Verify exact wire format for Debezium envelope.
#[tokio::test]
#[ignore = "requires docker"]
async fn kafka_sink_debezium_wire_format() -> Result<()> {
    let (brokers, topic) = setup("debezium-wire-format", 1).await?;

    let sink =
        make_sink("test-wire-format", &brokers, &topic, EnvelopeCfg::Debezium)?;

    let event = make_test_event(1);
    sink.send(&event).await?;

    let consumer =
        create_consumer(&brokers, &topic, "test-wire-format-consumer")?;
    let messages = consume_n(&consumer, 1, 10).await;

    let raw = String::from_utf8_lossy(&messages[0]);

    // Verify wire format starts with expected structure
    // This catches field ordering changes and unexpected fields
    assert!(
        raw.starts_with(r#"{"schema":null,"payload":{"#),
        "Debezium wire format should start with {{\"schema\":null,\"payload\":{{, got: {}",
        &raw[..raw.len().min(100)]
    );

    info!("✓ debezium wire format matches spec");
    delete_topic(&brokers, &topic).await?;
    Ok(())
}

/// Test CloudEvents envelope format.
#[tokio::test]
#[ignore = "requires docker"]
async fn kafka_sink_cloudevents_envelope() -> Result<()> {
    let (brokers, topic) = setup("cloudevents-envelope", 1).await?;

    let sink = make_sink(
        "test-cloudevents",
        &brokers,
        &topic,
        EnvelopeCfg::CloudEvents {
            type_prefix: "com.deltaforge.cdc".into(),
        },
    )?;

    let event = make_test_event(1);
    sink.send(&event).await?;

    let consumer =
        create_consumer(&brokers, &topic, "test-cloudevents-consumer")?;
    let messages = consume_n(&consumer, 1, 10).await;

    assert!(!messages.is_empty(), "should receive message");

    // CloudEvents envelope restructures to CE 1.0 spec
    let parsed: serde_json::Value = serde_json::from_slice(&messages[0])?;

    // Verify CloudEvents 1.0 required attributes
    assert_eq!(
        parsed.get("specversion").and_then(|v| v.as_str()),
        Some("1.0"),
        "CloudEvents must have specversion 1.0"
    );

    assert!(
        parsed.get("id").is_some(),
        "CloudEvents must have 'id' attribute"
    );

    assert!(
        parsed.get("source").is_some(),
        "CloudEvents must have 'source' attribute"
    );
    // Source format: deltaforge/{name}/{full_table_name}
    let source = parsed.get("source").and_then(|v| v.as_str()).unwrap_or("");
    assert!(
        source.starts_with("deltaforge/"),
        "CloudEvents source should start with 'deltaforge/', got: {}",
        source
    );

    assert!(
        parsed.get("type").is_some(),
        "CloudEvents must have 'type' attribute"
    );
    // Type format: {prefix}.{op_suffix} where op_suffix is created/updated/deleted/snapshot/truncated
    let type_field = parsed.get("type").and_then(|v| v.as_str()).unwrap_or("");
    assert!(
        type_field.starts_with("com.deltaforge.cdc."),
        "CloudEvents type should start with configured prefix, got: {}",
        type_field
    );
    // Verify suffix is valid operation
    let valid_suffixes =
        ["created", "updated", "deleted", "snapshot", "truncated"];
    let has_valid_suffix =
        valid_suffixes.iter().any(|s| type_field.ends_with(s));
    assert!(
        has_valid_suffix,
        "CloudEvents type should end with valid op suffix (created/updated/deleted/snapshot/truncated), got: {}",
        type_field
    );

    // Verify optional but expected attributes
    assert_eq!(
        parsed.get("datacontenttype").and_then(|v| v.as_str()),
        Some("application/json"),
        "CloudEvents should have datacontenttype application/json"
    );

    assert!(
        parsed.get("time").is_some(),
        "CloudEvents should have 'time' attribute"
    );

    // Verify data payload contains before/after/op
    assert!(
        parsed.get("data").is_some(),
        "CloudEvents must have 'data' attribute containing event data"
    );
    let data = parsed.get("data").unwrap();
    assert!(
        data.get("op").is_some(),
        "CloudEvents data should contain 'op' field"
    );
    // Op in data uses Debezium codes (c/u/d/r/t)
    let data_op = data.get("op").and_then(|v| v.as_str());
    assert!(
        matches!(
            data_op,
            Some("c") | Some("u") | Some("d") | Some("r") | Some("t")
        ),
        "data.op should be a valid Debezium operation code, got: {:?}",
        data_op
    );

    info!("✓ cloudevents envelope format works correctly");
    delete_topic(&brokers, &topic).await?;
    Ok(())
}

/// Test batch send with Debezium envelope.
#[tokio::test]
#[ignore = "requires docker"]
async fn kafka_sink_debezium_envelope_batch() -> Result<()> {
    let (brokers, topic) = setup("debezium-batch", 3).await?;

    let sink = make_sink(
        "test-debezium-batch",
        &brokers,
        &topic,
        EnvelopeCfg::Debezium,
    )?;

    let events: Vec<Event> = (0..50).map(make_test_event).collect();
    sink.send_batch(&events).await?;

    let consumer =
        create_consumer(&brokers, &topic, "test-debezium-batch-consumer")?;
    let messages = consume_n(&consumer, 50, 30).await;

    assert_eq!(messages.len(), 50, "should receive all 50 messages");

    // Verify all messages have Debezium envelope
    for msg in &messages {
        let parsed: serde_json::Value = serde_json::from_slice(msg)?;
        assert!(
            parsed.get("payload").is_some(),
            "all batch messages should have Debezium payload wrapper"
        );
    }

    info!("✓ debezium envelope batch works correctly");
    delete_topic(&brokers, &topic).await?;
    Ok(())
}

/// Test CloudEvents envelope with different operation types.
#[tokio::test]
#[ignore = "requires docker"]
async fn kafka_sink_cloudevents_operations() -> Result<()> {
    let (brokers, topic) = setup("cloudevents-ops", 1).await?;

    let sink = make_sink(
        "test-cloudevents-ops",
        &brokers,
        &topic,
        EnvelopeCfg::CloudEvents {
            type_prefix: "io.deltaforge.test".into(),
        },
    )?;

    // Create events with different operations
    let create_event = Event::new_row(
        deltaforge_core::EventId::mysql_row_server(1, "t", 1, 0),
        SourceInfo {
            version: "deltaforge-test".into(),
            connector: "test".into(),
            name: "test-db".into(),
            ts_ms: 1_700_000_000_000,
            db: "testdb".into(),
            schema: None,
            table: "table".into(),
            snapshot: None,
            position: SourcePosition::default(),
        },
        Op::Create,
        None,
        Some(fixture::row(json!({"id": 1}))),
        TypeMapping::V2,
        1_700_000_000_000,
        64,
    );

    let update_event = Event::new_row(
        deltaforge_core::EventId::mysql_row_server(1, "t", 1, 0),
        SourceInfo {
            version: "deltaforge-test".into(),
            connector: "test".into(),
            name: "test-db".into(),
            ts_ms: 1_700_000_000_001,
            db: "testdb".into(),
            schema: None,
            table: "table".into(),
            snapshot: None,
            position: SourcePosition::default(),
        },
        Op::Update,
        Some(fixture::row(json!({"id": 2, "name": "old"}))),
        Some(fixture::row(json!({"id": 2, "name": "new"}))),
        TypeMapping::V2,
        1_700_000_000_001,
        64,
    );

    let delete_event = Event::new_row(
        deltaforge_core::EventId::mysql_row_server(1, "t", 1, 0),
        SourceInfo {
            version: "deltaforge-test".into(),
            connector: "test".into(),
            name: "test-db".into(),
            ts_ms: 1_700_000_000_002,
            db: "testdb".into(),
            schema: None,
            table: "table".into(),
            snapshot: None,
            position: SourcePosition::default(),
        },
        Op::Delete,
        Some(fixture::row(json!({"id": 3}))),
        None,
        TypeMapping::V2,
        1_700_000_000_002,
        64,
    );

    sink.send(&create_event).await?;
    sink.send(&update_event).await?;
    sink.send(&delete_event).await?;

    let consumer =
        create_consumer(&brokers, &topic, "test-cloudevents-ops-consumer")?;
    let messages = consume_n(&consumer, 3, 10).await;

    assert_eq!(messages.len(), 3, "should receive all 3 messages");

    // Collect all type suffixes found
    let mut type_suffixes: Vec<String> = Vec::new();
    for msg in &messages {
        let parsed: serde_json::Value = serde_json::from_slice(msg)?;

        // Verify CloudEvents structure
        assert_eq!(
            parsed.get("specversion").and_then(|v| v.as_str()),
            Some("1.0"),
            "all messages should be CloudEvents 1.0"
        );

        let type_field =
            parsed.get("type").and_then(|v| v.as_str()).unwrap_or("");
        assert!(
            type_field.starts_with("io.deltaforge.test."),
            "type should have configured prefix"
        );

        // Extract suffix (created/updated/deleted)
        let suffix =
            type_field.strip_prefix("io.deltaforge.test.").unwrap_or("");
        type_suffixes.push(suffix.to_string());

        // Verify data has op field with valid Debezium code
        let data = parsed.get("data").expect("should have data");
        let op = data.get("op").and_then(|v| v.as_str());
        assert!(
            matches!(
                op,
                Some("c") | Some("u") | Some("d") | Some("r") | Some("t")
            ),
            "data.op should be a valid Debezium code, got: {:?}",
            op
        );
    }

    // Verify we got all three operation type suffixes
    // Op::Create -> "created", Op::Update -> "updated", Op::Delete -> "deleted"
    assert!(
        type_suffixes.contains(&"created".to_string()),
        "should have 'created' type for Op::Create, found: {:?}",
        type_suffixes
    );
    assert!(
        type_suffixes.contains(&"updated".to_string()),
        "should have 'updated' type for Op::Update, found: {:?}",
        type_suffixes
    );
    assert!(
        type_suffixes.contains(&"deleted".to_string()),
        "should have 'deleted' type for Op::Delete, found: {:?}",
        type_suffixes
    );

    info!("✓ cloudevents envelope handles all operation types correctly");
    delete_topic(&brokers, &topic).await?;
    Ok(())
}

// =============================================================================
// Exactly-Once Semantics Tests
// =============================================================================

/// Test idempotent producer (default mode).
#[tokio::test]
#[ignore = "requires docker"]
async fn kafka_sink_idempotent_mode() -> Result<()> {
    let (brokers, topic) = setup("idempotent", 1).await?;

    let sink = KafkaSink::new(
        &KafkaSinkCfg {
            encode_workers: None,
            json_wide_integers: Default::default(),
            id: "test-idempotent".into(),
            brokers: brokers.clone(),
            topic: topic.clone(),
            key: None,
            envelope: EnvelopeCfg::Native,
            encoding: EncodingCfg::Json,
            required: Some(true),
            exactly_once: Some(false),
            progress_topic: None,
            transaction_timeout_ms: None,
            send_timeout_secs: Some(30),
            client_conf: HashMap::from([(
                "security.protocol".to_string(),
                "plaintext".to_string(),
            )]),
            secret_refs: Default::default(),
            filter: None,
        },
        CancellationToken::new(),
        "",
        None,
        &sinks::ResolvedSinkCreds::default(),
    )?;

    // Send multiple events
    for i in 0..10 {
        let event = make_test_event(i);
        sink.send(&event).await?;
    }

    let consumer =
        create_consumer(&brokers, &topic, "test-idempotent-consumer")?;
    let messages = consume_n(&consumer, 10, 10).await;

    assert_eq!(messages.len(), 10, "should receive all 10 messages");

    info!("✓ idempotent producer works correctly");
    delete_topic(&brokers, &topic).await?;
    Ok(())
}

/// Test exactly-once enabled producer.
#[tokio::test]
#[ignore = "requires docker"]
async fn kafka_sink_exactly_once_mode() -> Result<()> {
    let (brokers, topic) = setup("exactly-once", 1).await?;

    let sink = KafkaSink::new(
        &KafkaSinkCfg {
            encode_workers: None,
            json_wide_integers: Default::default(),
            id: "test-exactly-once".into(),
            brokers: brokers.clone(),
            topic: topic.clone(),
            key: None,
            envelope: EnvelopeCfg::Native,
            encoding: EncodingCfg::Json,
            required: Some(true),
            exactly_once: Some(true),
            progress_topic: None,
            transaction_timeout_ms: None,
            send_timeout_secs: Some(30),
            client_conf: HashMap::from([(
                "security.protocol".to_string(),
                "plaintext".to_string(),
            )]),
            secret_refs: Default::default(),
            filter: None,
        },
        CancellationToken::new(),
        "",
        None,
        &sinks::ResolvedSinkCreds::default(),
    )?;

    // Note: Full EOS testing requires transaction support; this just validates
    // that the producer can be created and send messages
    let event = make_test_event(1);
    sink.send(&event).await?;

    let consumer = create_consumer(&brokers, &topic, "test-eos-consumer")?;
    let messages = consume_n(&consumer, 1, 10).await;

    assert!(!messages.is_empty(), "should receive message in EOS mode");

    info!("✓ exactly-once producer created and sends successfully");
    delete_topic(&brokers, &topic).await?;
    Ok(())
}

// =============================================================================
// Connection and Retry Tests
// =============================================================================

/// Test sink with invalid brokers fails gracefully.
#[tokio::test]
#[ignore = "requires docker"]
async fn kafka_sink_invalid_brokers() -> Result<()> {
    init_test_tracing();
    get_kafka_container().await;

    let sink = make_sink(
        "test-invalid",
        "invalid-host:9999",
        "df-test-invalid",
        EnvelopeCfg::Native,
    )?;

    // Send should fail (after retries/timeout)
    let event = make_test_event(1);
    let result = sink.send(&event).await;

    assert!(result.is_err(), "send to invalid brokers should fail");
    info!("✓ invalid brokers fails gracefully: {:?}", result.err());
    Ok(())
}

// =============================================================================
// Large Payload Tests
// =============================================================================

/// Test handling of large events.
#[tokio::test]
#[ignore = "requires docker"]
async fn kafka_sink_large_events() -> Result<()> {
    let (brokers, topic) = setup("large", 1).await?;

    let sink = make_sink("test-large", &brokers, &topic, EnvelopeCfg::Native)?;

    // Send a 500KB event (default max is 1MB)
    let large_event = make_large_event(1, 500 * 1024);
    sink.send(&large_event).await?;

    let consumer = create_consumer(&brokers, &topic, "test-large-consumer")?;
    let messages = consume_n(&consumer, 1, 10).await;

    assert!(!messages.is_empty(), "large event should be delivered");

    info!("✓ large event (500KB) sent successfully");
    delete_topic(&brokers, &topic).await?;
    Ok(())
}

/// A record larger than the topic's limit (but under the producer's
/// `message.max.bytes`) fails on its own; the others are delivered.
#[tokio::test]
#[ignore = "requires docker"]
async fn a_record_over_the_topic_limit_is_a_per_event_failure() -> Result<()> {
    let brokers = brokers();
    get_kafka_container().await;
    let topic = test_topic("topic_limit");
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .create()?;
    admin
        .create_topics(
            &[NewTopic::new(&topic, 1, TopicReplication::Fixed(1))
                .set("max.message.bytes", "2000")],
            &AdminOptions::new()
                .operation_timeout(Some(Duration::from_secs(10))),
        )
        .await?;
    sleep(Duration::from_millis(500)).await;
    let sink =
        make_sink("test-topic-limit", &brokers, &topic, EnvelopeCfg::Native)?;
    let events = vec![
        make_test_event(1),
        random_event(2, 20_000),
        make_test_event(3),
    ];
    let r = sink.send_batch(&events).await?;
    let idx: Vec<usize> = r.dlq_failures.iter().map(|(i, _)| *i).collect();
    assert_eq!(idx, [1], "{:?}", r.dlq_failures);
    assert!(r.dlq_failures[0].1.is_dlq_eligible());
    let consumer =
        create_consumer(&brokers, &topic, "test-topic-limit-consumer")?;
    let messages = consume_n(&consumer, 2, 15).await;
    assert_eq!(messages.len(), 2);
    delete_topic(&brokers, &topic).await?;
    Ok(())
}

/// A sink like `make_sink` with extra `client_conf`.
fn make_sink_conf(
    id: &str,
    brokers: &str,
    topic: &str,
    conf: &[(&str, &str)],
) -> Result<KafkaSink> {
    let mut client_conf = HashMap::from([(
        "security.protocol".to_string(),
        "plaintext".to_string(),
    )]);
    for (k, v) in conf {
        client_conf.insert(k.to_string(), v.to_string());
    }
    let cfg = KafkaSinkCfg {
        encode_workers: None,
        json_wide_integers: Default::default(),
        id: id.into(),
        brokers: brokers.into(),
        topic: topic.into(),
        key: None,
        envelope: EnvelopeCfg::Native,
        encoding: EncodingCfg::Json,
        required: Some(true),
        exactly_once: None,
        progress_topic: None,
        transaction_timeout_ms: None,
        send_timeout_secs: Some(30),
        client_conf,
        secret_refs: Default::default(),
        filter: None,
    };
    Ok(KafkaSink::new(
        &cfg,
        CancellationToken::new(),
        "",
        None,
        &sinks::ResolvedSinkCreds::default(),
    )?)
}

/// A topic limited to `max_bytes` per record batch.
async fn limited_topic(
    brokers: &str,
    topic: &str,
    max_bytes: &str,
) -> Result<()> {
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .create()?;
    admin
        .create_topics(
            &[NewTopic::new(topic, 1, TopicReplication::Fixed(1))
                .set("max.message.bytes", max_bytes)],
            &AdminOptions::new()
                .operation_timeout(Some(Duration::from_secs(10))),
        )
        .await?;
    sleep(Duration::from_millis(500)).await;
    Ok(())
}

/// One key's records span two record batches; the broker refuses the first
/// (over the topic limit) and accepts the second. The last delivery of each
/// record is still in input order (at-least-once: repeats are allowed).
#[tokio::test]
#[ignore = "requires docker"]
async fn one_key_keeps_its_order_when_a_record_batch_is_refused() -> Result<()>
{
    let brokers = brokers();
    get_kafka_container().await;
    let topic = test_topic("batch_refused_order");
    limited_topic(&brokers, &topic, "2000").await?;
    // Record batches of up to 3,000 bytes: the first is over the topic's
    // limit, the last (the rest) is under it; no record is too large alone.
    let sink = make_sink_conf(
        "test-batch-order",
        &brokers,
        &topic,
        &[
            ("batch.size", "3000"),
            ("linger.ms", "50"),
            ("compression.type", "none"),
        ],
    )?;
    let events: Vec<Event> = (1..=19).map(|i| random_event(i, 200)).collect();
    let r = sink.send_batch(&events).await?;
    assert!(r.dlq_failures.is_empty(), "{:?}", r.dlq_failures);
    let consumer =
        create_consumer(&brokers, &topic, "test-batch-order-consumer")?;
    // Every record, repeats included: read for 20 s.
    let messages =
        consume_until(&consumer, Duration::from_secs(20), |_| false).await;
    let ids: Vec<String> = messages
        .iter()
        .map(|m| {
            let v: serde_json::Value = serde_json::from_slice(m).unwrap();
            v["event_id"].as_str().unwrap().to_string()
        })
        .collect();
    // The last occurrence of each record, in log order.
    let mut last: Vec<String> = Vec::new();
    for id in ids.iter().rev() {
        if !last.contains(id) {
            last.push(id.clone());
        }
    }
    last.reverse();
    let want: Vec<String> = events
        .iter()
        .map(|e| e.event_id.as_ref().unwrap().to_string())
        .collect();
    assert_eq!(last, want, "log: {ids:?}");
    delete_topic(&brokers, &topic).await?;
    Ok(())
}

/// `send` of one record over the topic's limit: a per-event failure.
#[tokio::test]
#[ignore = "requires docker"]
async fn send_of_a_record_over_the_topic_limit_is_a_per_event_failure()
-> Result<()> {
    let brokers = brokers();
    get_kafka_container().await;
    let topic = test_topic("send_topic_limit");
    limited_topic(&brokers, &topic, "2000").await?;
    let sink =
        make_sink("test-send-limit", &brokers, &topic, EnvelopeCfg::Native)?;
    let e = sink.send(&random_event(1, 20_000)).await.unwrap_err();
    assert!(e.is_dlq_eligible(), "{e:?}");
    delete_topic(&brokers, &topic).await?;
    Ok(())
}

// =============================================================================
// Concurrent Access Tests
// =============================================================================

/// Test concurrent sends from multiple tasks.
#[tokio::test]
#[ignore = "requires docker"]
async fn kafka_sink_concurrent_sends() -> Result<()> {
    let (brokers, topic) = setup("concurrent", 3).await?;

    let sink = Arc::new(make_sink(
        "test-concurrent",
        &brokers,
        &topic,
        EnvelopeCfg::Native,
    )?);

    // Spawn 10 concurrent tasks, each sending 10 events
    let mut handles = Vec::new();
    for task_id in 0..10 {
        let sink = sink.clone();
        handles.push(tokio::spawn(async move {
            for i in 0..10 {
                let event = make_test_event(task_id * 100 + i);
                sink.send(&event).await?;
            }
            Ok::<_, anyhow::Error>(())
        }));
    }

    // Wait for all tasks
    for handle in handles {
        handle.await??;
    }

    // Consume and verify
    let consumer =
        create_consumer(&brokers, &topic, "test-concurrent-consumer")?;
    let messages = consume_n(&consumer, 100, 30).await;

    assert_eq!(
        messages.len(),
        100,
        "all concurrent events should be delivered"
    );

    info!("✓ 100 concurrent events sent successfully");
    delete_topic(&brokers, &topic).await?;
    Ok(())
}

// =============================================================================
// Client Configuration Tests
// =============================================================================

/// Test custom client configuration overrides.
#[tokio::test]
#[ignore = "requires docker"]
async fn kafka_sink_custom_config() -> Result<()> {
    let (brokers, topic) = setup("custom-config", 1).await?;

    let mut client_conf = HashMap::new();
    client_conf.insert("linger.ms".to_string(), "10".to_string());
    client_conf
        .insert("security.protocol".to_string(), "plaintext".to_string());
    client_conf.insert("compression.type".to_string(), "gzip".to_string());

    let cfg = KafkaSinkCfg {
        encode_workers: None,
        json_wide_integers: Default::default(),
        id: "test-custom".into(),
        brokers: brokers.clone(),
        topic: topic.clone(),
        key: None,
        envelope: EnvelopeCfg::Native,
        encoding: EncodingCfg::Json,
        required: Some(true),
        exactly_once: None,
        progress_topic: None,
        transaction_timeout_ms: None,
        send_timeout_secs: Some(30),
        client_conf,
        secret_refs: Default::default(),
        filter: None,
    };

    let sink = KafkaSink::new(
        &cfg,
        CancellationToken::new(),
        "",
        None,
        &sinks::ResolvedSinkCreds::default(),
    )?;

    let event = make_test_event(1);
    sink.send(&event).await?;

    let consumer = create_consumer(&brokers, &topic, "test-custom-consumer")?;
    let messages = consume_n(&consumer, 1, 10).await;

    assert!(
        !messages.is_empty(),
        "message should be delivered with custom config"
    );

    info!("✓ custom client configuration works");
    delete_topic(&brokers, &topic).await?;
    Ok(())
}

// =============================================================================
// Trait Implementation Tests
// =============================================================================

/// Test Sink trait methods.
#[tokio::test]
#[ignore = "requires docker"]
async fn kafka_sink_trait_implementation() -> Result<()> {
    init_test_tracing();
    get_kafka_container().await;

    let sink = make_sink(
        "test-trait",
        &brokers(),
        "df-test-trait",
        EnvelopeCfg::Native,
    )?;

    // Test id()
    assert_eq!(sink.id(), "test-trait");

    // Test required()
    assert!(sink.required());

    info!("✓ Sink trait methods work correctly");
    Ok(())
}

/// Test required() returns false when configured.
#[tokio::test]
#[ignore = "requires docker"]
async fn kafka_sink_optional() -> Result<()> {
    init_test_tracing();
    get_kafka_container().await;

    let cfg = KafkaSinkCfg {
        encode_workers: None,
        json_wide_integers: Default::default(),
        id: "test-optional".into(),
        brokers: brokers(),
        topic: "df-test-optional".into(),
        key: None,
        envelope: EnvelopeCfg::Native,
        encoding: EncodingCfg::Json,
        required: Some(false),
        exactly_once: None,
        progress_topic: None,
        transaction_timeout_ms: None,
        send_timeout_secs: None,
        client_conf: HashMap::from([(
            "security.protocol".to_string(),
            "plaintext".to_string(),
        )]),
        secret_refs: Default::default(),
        filter: None,
    };

    let sink = KafkaSink::new(
        &cfg,
        CancellationToken::new(),
        "",
        None,
        &sinks::ResolvedSinkCreds::default(),
    )?;

    assert!(!sink.required(), "sink should be optional");

    info!("✓ optional sink configuration works");
    Ok(())
}

// =============================================================================
// Reconnection and Recovery Tests
// =============================================================================

/// Test that sink recovers after Kafka broker restarts.
#[tokio::test]
#[ignore = "requires docker"]
async fn kafka_sink_recovers_after_restart() -> Result<()> {
    init_test_tracing();

    // Start a dedicated container for this test (not shared)
    let restart_port: u16 = 9193;
    let image = GenericImage::new("confluentinc/cp-kafka", "7.5.0")
        .with_wait_for(WaitFor::Duration { length: Duration::from_secs(15) })
        .with_env_var("KAFKA_NODE_ID", "1")
        .with_env_var("KAFKA_PROCESS_ROLES", "broker,controller")
        .with_env_var("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:29093")
        .with_env_var("KAFKA_LISTENERS", format!(
            "PLAINTEXT://0.0.0.0:29092,CONTROLLER://0.0.0.0:29093,EXTERNAL://0.0.0.0:{}",
            restart_port
        ))
        .with_env_var("KAFKA_ADVERTISED_LISTENERS", format!(
            "PLAINTEXT://localhost:29092,EXTERNAL://localhost:{}",
            restart_port
        ))
        .with_env_var("KAFKA_LISTENER_SECURITY_PROTOCOL_MAP", 
            "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT,EXTERNAL:PLAINTEXT")
        .with_env_var("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER")
        .with_env_var("KAFKA_INTER_BROKER_LISTENER_NAME", "PLAINTEXT")
        .with_env_var("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1")
        .with_env_var("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
        .with_env_var("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1")
        .with_env_var("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
        .with_env_var("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "true")
        .with_env_var("CLUSTER_ID", "NkU3OEVBNTcwNTJENDM2Qg")
        .with_mapped_port(restart_port, restart_port.tcp());

    let container = image.gate_owned().start().await?;
    let brokers = format!("localhost:{}", restart_port);

    wait_for_kafka(&brokers, Duration::from_secs(60)).await?;

    let topic = "df-test-restart";
    create_topic(&brokers, topic, 1).await?;

    let cancel = CancellationToken::new();
    let sink = Arc::new(KafkaSink::new(
        &KafkaSinkCfg {
            encode_workers: None,
            json_wide_integers: Default::default(),
            id: "test-restart".into(),
            brokers: brokers.clone(),
            topic: topic.into(),
            key: None,
            envelope: EnvelopeCfg::Native,
            encoding: EncodingCfg::Json,
            required: Some(true),
            exactly_once: None,
            progress_topic: None,
            transaction_timeout_ms: None,
            send_timeout_secs: Some(30),
            client_conf: HashMap::from([(
                "security.protocol".to_string(),
                "plaintext".to_string(),
            )]),
            secret_refs: Default::default(),
            filter: None,
        },
        cancel.clone(),
        "",
        None,
        &sinks::ResolvedSinkCreds::default(),
    )?);

    // Send first event successfully
    let event1 = make_test_event(1);
    sink.send(&event1).await?;
    info!("✓ first event sent before restart");

    // Stop the container (simulates Kafka going down)
    info!("stopping Kafka container...");
    container.stop().await?;
    sleep(Duration::from_secs(2)).await;

    // Start sending in background - should retry until Kafka comes back
    let sink_clone = sink.clone();
    let send_handle = tokio::spawn(async move {
        let event2 = make_test_event(2);
        sink_clone.send(&event2).await
    });

    // Wait for retries to start
    sleep(Duration::from_secs(3)).await;

    // Restart the container
    info!("restarting Kafka container...");
    container.start().await?;
    wait_for_kafka(&brokers, Duration::from_secs(60)).await?;
    info!("Kafka is back up");

    // The send should eventually succeed (give it extra time for broker recovery)
    let result = timeout(Duration::from_secs(60), send_handle).await??;
    assert!(
        result.is_ok(),
        "send should succeed after Kafka recovers: {:?}",
        result.err()
    );

    info!("✓ sink recovered after Kafka restart");
    Ok(())
}

/// Test that producer handles temporary broker unavailability.
#[tokio::test]
#[ignore = "requires docker"]
async fn kafka_sink_handles_broker_hiccup() -> Result<()> {
    let (brokers, topic) = setup("hiccup", 1).await?;

    let sink = Arc::new(make_sink(
        "test-hiccup",
        &brokers,
        &topic,
        EnvelopeCfg::Native,
    )?);

    // Send multiple events rapidly
    // rdkafka's internal retry should handle any transient issues
    let mut handles = Vec::new();
    for i in 0..50 {
        let sink = sink.clone();
        handles.push(tokio::spawn(async move {
            let event = make_test_event(i);
            sink.send(&event).await
        }));
    }

    // Wait for all sends
    let mut success_count = 0;
    for handle in handles {
        if handle.await?.is_ok() {
            success_count += 1;
        }
    }

    assert_eq!(success_count, 50, "all events should be delivered");

    // Verify by consuming
    let consumer = create_consumer(&brokers, &topic, "test-hiccup-consumer")?;
    let messages = consume_n(&consumer, 50, 30).await;

    assert_eq!(messages.len(), 50, "all 50 messages should be consumable");

    info!("✓ handled rapid sends without issues");
    delete_topic(&brokers, &topic).await?;
    Ok(())
}

/// Test batch delivery with intermittent failures.
#[tokio::test]
#[ignore = "requires docker"]
async fn kafka_sink_batch_resilience() -> Result<()> {
    let (brokers, topic) = setup("batch-resilience", 3).await?;

    let sink = make_sink(
        "test-batch-resilience",
        &brokers,
        &topic,
        EnvelopeCfg::Native,
    )?;

    // Send multiple batches in sequence
    for batch_num in 0..5 {
        let events: Vec<Event> = (0..20)
            .map(|i| make_test_event(batch_num * 100 + i))
            .collect();

        sink.send_batch(&events).await?;
        debug!("batch {} delivered", batch_num);
    }

    // Verify all messages
    let consumer =
        create_consumer(&brokers, &topic, "test-batch-resilience-consumer")?;
    let messages = consume_n(&consumer, 100, 30).await;

    assert_eq!(messages.len(), 100, "all 100 messages should be delivered");

    info!("✓ batch delivery is resilient");
    delete_topic(&brokers, &topic).await?;
    Ok(())
}

// =============================================================================
// Cancellation Tests
// =============================================================================

/// Test that cancellation is propagated correctly.
#[tokio::test]
#[ignore = "requires docker"]
async fn kafka_sink_respects_cancellation() -> Result<()> {
    init_test_tracing();
    get_kafka_container().await;

    // Use an invalid broker so retry loop keeps trying
    let cancel = CancellationToken::new();
    let sink = Arc::new(KafkaSink::new(
        &KafkaSinkCfg {
            encode_workers: None,
            json_wide_integers: Default::default(),
            id: "test-cancel".into(),
            brokers: "invalid-host:9999".into(),
            topic: "df-test-cancel".into(),
            key: None,
            envelope: EnvelopeCfg::Native,
            encoding: EncodingCfg::Json,
            required: Some(true),
            exactly_once: None,
            progress_topic: None,
            transaction_timeout_ms: None,
            send_timeout_secs: Some(2),
            client_conf: HashMap::from([(
                "security.protocol".to_string(),
                "plaintext".to_string(),
            )]),
            secret_refs: Default::default(),
            filter: None,
        },
        cancel.clone(),
        "",
        None,
        &sinks::ResolvedSinkCreds::default(),
    )?);

    let sink_clone = sink.clone();
    let send_handle = tokio::spawn(async move {
        let event = make_test_event(1);
        sink_clone.send(&event).await
    });

    // Give it a moment to start, then cancel
    sleep(Duration::from_millis(100)).await;
    cancel.cancel();

    let result = send_handle.await?;
    assert!(result.is_err(), "cancelled operation should fail");

    info!("✓ cancellation respected");
    Ok(())
}

// =============================================================================
// Envelope Default Tests
// =============================================================================

/// Test that default envelope is Native.
#[tokio::test]
#[ignore = "requires docker"]
async fn kafka_sink_default_envelope_is_native() -> Result<()> {
    let (brokers, topic) = setup("default-envelope", 1).await?;

    // Verify defaults
    assert_eq!(EnvelopeCfg::default(), EnvelopeCfg::Native);
    assert_eq!(EncodingCfg::default(), EncodingCfg::Json);

    let sink =
        make_sink("test-default", &brokers, &topic, EnvelopeCfg::Native)?;

    let event = make_test_event(1);
    sink.send(&event).await?;

    let consumer = create_consumer(&brokers, &topic, "test-default-consumer")?;
    let messages = consume_n(&consumer, 1, 10).await;

    assert!(!messages.is_empty(), "should receive message with defaults");

    // Verify native format (no payload wrapper, op at top level)
    let parsed: serde_json::Value = serde_json::from_slice(&messages[0])?;
    assert!(
        parsed.get("payload").is_none(),
        "default (native) envelope should NOT have payload wrapper"
    );
    assert!(
        parsed.get("op").is_some(),
        "default (native) envelope should have 'op' at top level"
    );
    assert!(
        parsed.get("source").is_some(),
        "default (native) envelope should have 'source' at top level"
    );

    info!("✓ default envelope is Native");
    delete_topic(&brokers, &topic).await?;
    Ok(())
}

// =============================================================================
// Dynamic Routing Tests
// =============================================================================

struct ConsumedMessage {
    payload: Vec<u8>,
    key: Option<String>,
    headers: HashMap<String, String>,
}

/// Like `consume_until` but also captures message key and headers.
async fn consume_messages_until<F>(
    consumer: &StreamConsumer,
    timeout_duration: Duration,
    mut condition: F,
) -> Vec<ConsumedMessage>
where
    F: FnMut(&[ConsumedMessage]) -> bool,
{
    let deadline = Instant::now() + timeout_duration;
    let mut messages = Vec::new();

    while Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(Instant::now());
        match timeout(remaining, consumer.recv()).await {
            Ok(Ok(msg)) => {
                if let Some(payload) = msg.payload() {
                    let key = msg
                        .key()
                        .map(|k| String::from_utf8_lossy(k).to_string());
                    let mut headers = HashMap::new();
                    if let Some(h) = msg.headers() {
                        for header in h.iter() {
                            if let Some(val) = header.value {
                                headers.insert(
                                    header.key.to_string(),
                                    String::from_utf8_lossy(val).to_string(),
                                );
                            }
                        }
                    }
                    messages.push(ConsumedMessage {
                        payload: payload.to_vec(),
                        key,
                        headers,
                    });
                    if condition(&messages) {
                        break;
                    }
                }
            }
            Ok(Err(e)) => {
                warn!("consumer error: {}", e);
                break;
            }
            Err(_) => break,
        }
    }

    messages
}

/// Topic template routes events to per-table Kafka topics.
#[tokio::test]
#[ignore = "requires docker"]
async fn kafka_sink_topic_template_routes_by_table() -> Result<()> {
    init_test_tracing();
    get_kafka_container().await;

    let brokers = brokers();
    let topic_orders = test_topic("route-orders");
    let topic_users = test_topic("route-users");
    create_topic(&brokers, &topic_orders, 1).await?;
    create_topic(&brokers, &topic_users, 1).await?;

    let sink = make_sink(
        "test-routing",
        &brokers,
        "df-test-route-${source.table}",
        EnvelopeCfg::Native,
    )?;

    sink.send_batch(&[
        make_event_for_table(1, "orders"),
        make_event_for_table(2, "users"),
    ])
    .await?;

    let consumer =
        create_consumer(&brokers, &topic_orders, "route-orders-consumer")?;
    let msgs =
        consume_messages_until(&consumer, Duration::from_secs(10), |m| {
            !m.is_empty()
        })
        .await;
    assert_eq!(msgs.len(), 1);
    let parsed: serde_json::Value = serde_json::from_slice(&msgs[0].payload)?;
    assert_eq!(parsed["source"]["table"], "orders");

    let consumer =
        create_consumer(&brokers, &topic_users, "route-users-consumer")?;
    let msgs =
        consume_messages_until(&consumer, Duration::from_secs(10), |m| {
            !m.is_empty()
        })
        .await;
    assert_eq!(msgs.len(), 1);
    let parsed: serde_json::Value = serde_json::from_slice(&msgs[0].payload)?;
    assert_eq!(parsed["source"]["table"], "users");

    info!("✓ topic template routes events to correct topics");
    delete_topic(&brokers, &topic_orders).await?;
    delete_topic(&brokers, &topic_users).await?;
    Ok(())
}

/// EventRouting.topic overrides the configured topic.
#[tokio::test]
#[ignore = "requires docker"]
async fn kafka_sink_event_routing_override() -> Result<()> {
    init_test_tracing();
    get_kafka_container().await;

    let brokers = brokers();
    let default_topic = test_topic("route-default");
    let override_topic = test_topic("route-override");
    create_topic(&brokers, &default_topic, 1).await?;
    create_topic(&brokers, &override_topic, 1).await?;

    let sink = make_sink(
        "test-override",
        &brokers,
        &default_topic,
        EnvelopeCfg::Native,
    )?;

    let ev1 = make_test_event(1);
    let mut ev2 = make_test_event(2);
    ev2.routing = Some(EventRouting {
        topic: Some(override_topic.clone()),
        ..Default::default()
    });

    sink.send_batch(&[ev1, ev2]).await?;

    let consumer =
        create_consumer(&brokers, &default_topic, "default-consumer")?;
    let msgs = consume_n(&consumer, 1, 10).await;
    assert_eq!(msgs.len(), 1);

    let consumer =
        create_consumer(&brokers, &override_topic, "override-consumer")?;
    let msgs = consume_n(&consumer, 1, 10).await;
    assert_eq!(msgs.len(), 1);

    info!("✓ EventRouting.topic overrides static config");
    delete_topic(&brokers, &default_topic).await?;
    delete_topic(&brokers, &override_topic).await?;
    Ok(())
}

/// Key template resolves and routing headers land on the Kafka message.
#[tokio::test]
#[ignore = "requires docker"]
async fn kafka_sink_routing_key_and_headers() -> Result<()> {
    let (brokers, topic) = setup("route-key-headers", 1).await?;

    let cfg = KafkaSinkCfg {
        encode_workers: None,
        json_wide_integers: Default::default(),
        id: "test-kh".into(),
        brokers: brokers.clone(),
        topic: topic.clone(),
        key: Some("${after.customer_id}".into()),
        envelope: EnvelopeCfg::Native,
        encoding: EncodingCfg::Json,
        required: Some(true),
        exactly_once: None,
        progress_topic: None,
        transaction_timeout_ms: None,
        send_timeout_secs: Some(30),
        client_conf: HashMap::from([(
            "security.protocol".to_string(),
            "plaintext".to_string(),
        )]),
        secret_refs: Default::default(),
        filter: None,
    };

    let sink = KafkaSink::new(
        &cfg,
        CancellationToken::new(),
        "",
        None,
        &sinks::ResolvedSinkCreds::default(),
    )?;

    let mut event = make_event_for_table(1, "orders");
    event.after =
        Some(fixture::row(json!({"id": 1, "customer_id": "cust-42"})));
    event.routing = Some(EventRouting {
        headers: Some(HashMap::from([
            ("trace-id".into(), "abc-123".into()),
            ("x-source".into(), "deltaforge".into()),
        ])),
        ..Default::default()
    });

    sink.send(&event).await?;

    let consumer = create_consumer(&brokers, &topic, "kh-consumer")?;
    let msgs =
        consume_messages_until(&consumer, Duration::from_secs(10), |m| {
            !m.is_empty()
        })
        .await;
    assert_eq!(msgs.len(), 1);

    let msg = &msgs[0];
    assert_eq!(msg.key.as_deref(), Some("cust-42"), "key from template");
    assert_eq!(
        msg.headers.get("trace-id").map(|s| s.as_str()),
        Some("abc-123")
    );
    assert_eq!(
        msg.headers.get("x-source").map(|s| s.as_str()),
        Some("deltaforge")
    );
    assert_eq!(
        msg.headers.get("df-type-mapping").map(|s| s.as_str()),
        Some("v2"),
        "every message names its mapping version"
    );

    info!("✓ key template + routing headers delivered correctly");
    delete_topic(&brokers, &topic).await?;
    Ok(())
}

// =============================================================================
// Raw Payload Tests (Outbox)
// =============================================================================

/// When routing.raw_payload is true, the sink should serialize event.after
/// directly to the wire, bypassing the configured envelope format.
/// This test uses Debezium envelope to prove the bypass works.
#[tokio::test]
#[ignore = "requires docker"]
async fn kafka_sink_raw_payload_bypasses_envelope() -> Result<()> {
    let (brokers, topic) = setup("raw-payload", 1).await?;

    // Deliberately use Debezium envelope - raw_payload should bypass it
    let sink = make_sink("test-raw", &brokers, &topic, EnvelopeCfg::Debezium)?;

    // Event with raw_payload flag (simulates outbox processor output)
    let mut raw_event = make_test_event(1);
    raw_event.after =
        Some(fixture::row(json!({"order_id": 42, "total": 99.99})));
    raw_event.routing = Some(EventRouting {
        raw_payload: true,
        headers: Some(HashMap::from([(
            "df-aggregate-type".into(),
            "Order".into(),
        )])),
        ..Default::default()
    });

    // Normal event without raw_payload
    let normal_event = make_test_event(2);

    sink.send_batch(&[raw_event, normal_event]).await?;

    let consumer = create_consumer(&brokers, &topic, "raw-payload-consumer")?;
    let msgs =
        consume_messages_until(&consumer, Duration::from_secs(10), |m| {
            m.len() >= 2
        })
        .await;
    assert_eq!(msgs.len(), 2, "should receive both messages");

    // Find raw vs normal by checking structure
    let parsed: Vec<serde_json::Value> = msgs
        .iter()
        .map(|m| serde_json::from_slice(&m.payload).unwrap())
        .collect();

    // One message should be raw (just {order_id, total}), the other wrapped
    let raw_msg = parsed
        .iter()
        .find(|v| v.get("order_id").is_some())
        .expect("should have a raw payload message");
    let envelope_msg = parsed
        .iter()
        .find(|v| v.get("payload").is_some())
        .expect("should have a Debezium-wrapped message");

    // Raw: just the payload, no envelope wrapping
    assert_eq!(raw_msg["order_id"], 42);
    assert_eq!(raw_msg["total"], 99.99);
    assert!(raw_msg.get("op").is_none(), "raw should have no 'op' field");
    assert!(
        raw_msg.get("source").is_none(),
        "raw should have no 'source' field"
    );
    assert!(
        raw_msg.get("schema").is_none(),
        "raw should have no 'schema' field"
    );

    // Normal: full Debezium envelope
    assert!(envelope_msg["payload"].get("op").is_some());
    assert!(envelope_msg["payload"].get("source").is_some());

    // Verify headers still delivered on raw message
    let raw_kafka_msg = msgs
        .iter()
        .find(|m| {
            let v: serde_json::Value =
                serde_json::from_slice(&m.payload).unwrap();
            v.get("order_id").is_some()
        })
        .unwrap();
    assert_eq!(
        raw_kafka_msg
            .headers
            .get("df-aggregate-type")
            .map(|s| s.as_str()),
        Some("Order"),
        "routing headers should still be delivered"
    );

    info!("✓ raw_payload bypasses envelope, normal events still wrapped");
    delete_topic(&brokers, &topic).await?;
    Ok(())
}

// =============================================================================
// Exactly-Once / Transactional Tests
// =============================================================================

/// Build a KafkaSink with exactly_once enabled (transactional producer).
fn make_txn_sink(
    id: &str,
    brokers: &str,
    topic: &str,
    pipeline: &str,
) -> Result<KafkaSink> {
    let cfg = KafkaSinkCfg {
        encode_workers: None,
        json_wide_integers: Default::default(),
        id: id.into(),
        brokers: brokers.into(),
        topic: topic.into(),
        key: None,
        envelope: EnvelopeCfg::Native,
        encoding: EncodingCfg::Json,
        required: Some(true),
        exactly_once: Some(true),
        progress_topic: None,
        transaction_timeout_ms: None,
        send_timeout_secs: Some(30),
        client_conf: HashMap::from([(
            "security.protocol".to_string(),
            "plaintext".to_string(),
        )]),
        secret_refs: Default::default(),
        filter: None,
    };
    KafkaSink::new(
        &cfg,
        CancellationToken::new(),
        pipeline,
        None,
        &sinks::ResolvedSinkCreds::default(),
    )
}

/// Create a consumer with read_committed isolation — only sees committed
/// transactional messages.
fn create_read_committed_consumer(
    brokers: &str,
    topic: &str,
    group_id: &str,
) -> Result<StreamConsumer> {
    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("group.id", group_id)
        .set("auto.offset.reset", "earliest")
        .set("enable.partition.eof", "false")
        .set("session.timeout.ms", "6000")
        .set("isolation.level", "read_committed")
        .create()?;

    consumer.subscribe(&[topic])?;
    Ok(consumer)
}

/// Verify that a transactional batch is delivered atomically —
/// a read_committed consumer sees all events from the batch.
#[tokio::test]
#[ignore = "requires docker"]
async fn kafka_sink_exactly_once_batch_atomic() -> Result<()> {
    let (brokers, topic) = setup("eo-atomic", 1).await?;

    let sink = make_txn_sink("eo-kafka", &brokers, &topic, "test-eo")?;

    let events: Vec<Event> = (0..50).map(make_test_event).collect();
    sink.send_batch(&events).await?;

    // read_committed consumer should see all 50 events
    let consumer =
        create_read_committed_consumer(&brokers, &topic, "eo-atomic-cg")?;
    let messages = consume_n(&consumer, 50, 15).await;

    assert_eq!(
        messages.len(),
        50,
        "read_committed consumer must see exactly 50 committed events"
    );

    // Verify event IDs are correct
    for (i, msg) in messages.iter().enumerate() {
        let parsed: serde_json::Value = serde_json::from_slice(msg)?;
        assert_eq!(
            parsed["after"]["id"],
            json!(i as i64),
            "event {} should have correct id",
            i
        );
    }

    info!("✓ transactional batch delivered atomically (50 events)");
    delete_topic(&brokers, &topic).await?;
    Ok(())
}

/// Verify that single-event send() also goes through the transactional path.
#[tokio::test]
#[ignore = "requires docker"]
async fn kafka_sink_exactly_once_single_event() -> Result<()> {
    let (brokers, topic) = setup("eo-single", 1).await?;

    let sink = make_txn_sink("eo-single-kafka", &brokers, &topic, "test-eo-s")?;

    let event = make_test_event(42);
    sink.send(&event).await?;

    let consumer =
        create_read_committed_consumer(&brokers, &topic, "eo-single-cg")?;
    let messages = consume_n(&consumer, 1, 10).await;

    assert_eq!(
        messages.len(),
        1,
        "should receive exactly 1 committed event"
    );
    let parsed: serde_json::Value = serde_json::from_slice(&messages[0])?;
    // The native envelope is the event's native rendering.
    assert_eq!(
        parsed,
        event.native_value(deltaforge_core::NativeOpts::default())?
    );

    info!("✓ single event via transactional send");
    delete_topic(&brokers, &topic).await?;
    Ok(())
}

/// Verify that two producers with the same transactional.id fence each other —
/// the second producer causes the first to fail with a fatal error.
#[tokio::test]
#[ignore = "requires docker"]
async fn kafka_sink_exactly_once_producer_fencing() -> Result<()> {
    let (brokers, topic) = setup("eo-fence", 1).await?;

    // First producer
    let sink1 = make_txn_sink("eo-fence-kafka", &brokers, &topic, "test-eo-f")?;

    // Send a batch — this works fine
    let events: Vec<Event> = (0..10).map(make_test_event).collect();
    sink1.send_batch(&events).await?;

    // Second producer with SAME pipeline name + sink id → same transactional.id
    // This will fence the first producer
    let sink2 = make_txn_sink("eo-fence-kafka", &brokers, &topic, "test-eo-f")?;

    // sink2 should work fine
    let events2: Vec<Event> = (10..20).map(make_test_event).collect();
    sink2.send_batch(&events2).await?;

    // sink1 should now fail with a fatal error (fenced)
    let events3: Vec<Event> = (20..30).map(make_test_event).collect();
    let result = sink1.send_batch(&events3).await;
    assert!(result.is_err(), "fenced producer should fail");

    let err = result.unwrap_err();
    assert!(
        matches!(err.root(), deltaforge_core::SinkError::Fatal { .. }),
        "fenced producer should return Fatal error, got: {:?}",
        err
    );

    info!("✓ producer fencing detected as fatal error");
    delete_topic(&brokers, &topic).await?;
    Ok(())
}

/// Verify that multiple transactional batches are delivered in sequence
/// and a read_committed consumer sees them in order.
#[tokio::test]
#[ignore = "requires docker"]
async fn kafka_sink_exactly_once_multiple_batches() -> Result<()> {
    let (brokers, topic) = setup("eo-multi", 1).await?;

    let sink = make_txn_sink("eo-multi-kafka", &brokers, &topic, "test-eo-m")?;

    // Send 5 batches of 20 events each
    for batch_idx in 0..5u32 {
        let start = (batch_idx * 20) as i64;
        let events: Vec<Event> =
            (start..start + 20).map(make_test_event).collect();
        sink.send_batch(&events).await?;
    }

    let consumer =
        create_read_committed_consumer(&brokers, &topic, "eo-multi-cg")?;
    let messages = consume_n(&consumer, 100, 20).await;

    assert_eq!(
        messages.len(),
        100,
        "should receive all 100 events across 5 transactions"
    );

    // Verify ordering within partition (single partition topic)
    for (i, msg) in messages.iter().enumerate() {
        let parsed: serde_json::Value = serde_json::from_slice(msg)?;
        assert_eq!(
            parsed["after"]["id"],
            json!(i as i64),
            "event {} out of order",
            i
        );
    }

    info!("✓ 5 transactional batches delivered in order (100 events)");
    delete_topic(&brokers, &topic).await?;
    Ok(())
}

/// An event of about `n` bytes of random text (it does not compress, so a
/// topic limit applies to its real size).
fn random_event(id: i64, n: usize) -> deltaforge_core::Event {
    let mut e = make_test_event(id);
    let blob: String = (0..n / 32 + 1)
        .map(|_| uuid::Uuid::new_v4().simple().to_string())
        .collect();
    e.after = Some(deltaforge_core::canonical::fixture::row(
        serde_json::json!({"id": id, "blob": blob}),
    ));
    e
}
