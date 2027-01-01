//! Exactly-once Kafka delivery against a real broker (`#[ignore]`d: requires
//! docker): every batch commits with its progress record, a restarted sink
//! resumes from that record and never commits a source position twice, the
//! progress topic is created compacted (an unsafe one is refused), an
//! uncertain commit is settled by the record, a snapshot generation start
//! moves the record, and a takeover by another server fences the old sink.
//!
//! Positions are `generation:sequence` text, ordered by a test comparator
//! (the real one orders source watermarks).

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use ctor::dtor;
use deltaforge_config::{EncodingCfg, EnvelopeCfg, KafkaSinkCfg};
use deltaforge_core::incident::{Evidence, EvidenceKey as K};
use deltaforge_core::{
    BarrierKind, BoundaryOutcome, CheckpointComparator, CheckpointMeta,
    CheckpointOrder, GenerationStart, Sink, SinkBatchContext, SinkError,
    StartDecision,
};
use gate_ownership::GateOwned;
use rdkafka::admin::{
    AdminClient, AdminOptions, NewTopic, ResourceSpecifier, TopicReplication,
};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use sha2::{Digest, Sha256};
use sinks::kafka::KafkaSink;
use testcontainers::{
    ContainerAsync, GenericImage, ImageExt,
    core::{IntoContainerPort, WaitFor},
    runners::AsyncRunner,
};
use tokio::sync::OnceCell;
use tokio_util::sync::CancellationToken;

// Only the event builder of the shared helpers is used here.
#[allow(dead_code)]
mod sink_test_common;
use sink_test_common::make_test_event;

const KAFKA_PORT: u16 = 9293;

static KAFKA: OnceCell<ContainerAsync<GenericImage>> = OnceCell::const_new();

#[dtor]
fn cleanup() {
    if let Some(c) = KAFKA.get() {
        std::process::Command::new("docker")
            .args(["rm", "-f", c.id()])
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
            let image = GenericImage::new("confluentinc/cp-kafka", "7.5.0")
                .with_wait_for(WaitFor::Duration {
                    length: Duration::from_secs(15),
                })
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
                .with_env_var(
                    "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR",
                    "1",
                )
                .with_env_var("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1")
                .with_env_var("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
                .with_env_var("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "true")
                .with_env_var("CLUSTER_ID", "MkU3OEVBNTcwNTJENDM2Qh")
                .with_mapped_port(KAFKA_PORT, KAFKA_PORT.tcp());
            let c = image.gate_owned().start().await.expect("start kafka");
            let deadline = Instant::now() + Duration::from_secs(90);
            loop {
                let admin: AdminClient<DefaultClientContext> =
                    ClientConfig::new()
                        .set("bootstrap.servers", brokers())
                        .create()
                        .unwrap();
                let ok = tokio::task::spawn_blocking(move || {
                    admin
                        .inner()
                        .fetch_metadata(None, Duration::from_secs(5))
                        .is_ok()
                })
                .await
                .unwrap();
                if ok {
                    break;
                }
                assert!(Instant::now() < deadline, "kafka never became ready");
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            c
        })
        .await;
}

/// Orders `generation:sequence`; positions of two generations are
/// incomparable, and a generation start `g:0` follows any position of
/// generation `g - 1`.
struct GenSeq;

fn parse(b: &[u8]) -> (u64, u64) {
    let s = std::str::from_utf8(b).unwrap();
    let (g, q) = s.split_once(':').unwrap();
    (g.parse().unwrap(), q.parse().unwrap())
}

impl CheckpointComparator for GenSeq {
    fn order(&self, proposed: &[u8], reference: &[u8]) -> CheckpointOrder {
        let ((pg, pq), (rg, rq)) = (parse(proposed), parse(reference));
        if pg != rg {
            return CheckpointOrder::Incomparable;
        }
        match pq.cmp(&rq) {
            std::cmp::Ordering::Less => CheckpointOrder::Before,
            std::cmp::Ordering::Equal => CheckpointOrder::Equal,
            std::cmp::Ordering::Greater => CheckpointOrder::After,
        }
    }

    fn generation_start(
        &self,
        prev: Option<&[u8]>,
        start: &[u8],
    ) -> (StartDecision, Option<Vec<u8>>) {
        let (sg, _) = parse(start);
        match prev.map(parse) {
            Some((pg, _)) if pg == sg => (StartDecision::Already, None),
            Some((pg, _)) if pg + 1 == sg => {
                (StartDecision::Move, Some(start.to_vec()))
            }
            None => (StartDecision::Move, Some(start.to_vec())),
            _ => (StartDecision::Refuse, None),
        }
    }

    fn start_follows(&self, prev: Option<&[u8]>, next: &[u8]) -> bool {
        let (ng, nq) = parse(next);
        nq == 0 && prev.map(parse).is_none_or(|(pg, _)| pg + 1 == ng)
    }
}

fn unique(tag: &str) -> String {
    format!("eos-{tag}-{}", uuid::Uuid::new_v4().simple())
}

fn cfg(topic: &str, progress: &str) -> KafkaSinkCfg {
    KafkaSinkCfg {
        encode_workers: None,
        json_wide_integers: Default::default(),
        id: "k".into(),
        brokers: brokers(),
        topic: topic.into(),
        key: None,
        envelope: EnvelopeCfg::Native,
        encoding: EncodingCfg::Json,
        required: Some(true),
        exactly_once: Some(true),
        progress_topic: Some(progress.into()),
        transaction_timeout_ms: None,
        send_timeout_secs: Some(30),
        client_conf: HashMap::from([(
            "security.protocol".to_string(),
            "plaintext".to_string(),
        )]),
        secret_refs: Default::default(),
        filter: None,
    }
}

/// A started exactly-once sink and the progress record it read.
async fn started(
    cfg: &KafkaSinkCfg,
    pipeline: &str,
) -> (KafkaSink, Option<sinks::kafka_progress::ProgressRecord>) {
    let mut sink = KafkaSink::new(
        cfg,
        CancellationToken::new(),
        pipeline,
        None,
        &sinks::ResolvedSinkCreds::default(),
    )
    .unwrap();
    let record = sink.start_exactly_once(Arc::new(GenSeq)).await.unwrap();
    (sink, record)
}

fn ctx(position: &str) -> SinkBatchContext {
    SinkBatchContext {
        checkpoint: CheckpointMeta::from_slice(
            format!("cp-{position}").as_bytes(),
        ),
        durable_watermark: Some(position.as_bytes().to_vec()),
        batch_id: None,
        piece: None,
        job: None,
    }
}

/// Every record a `read_committed` consumer sees in `topic`.
async fn committed_records(topic: &str) -> usize {
    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .set("group.id", unique("reader"))
        .set("auto.offset.reset", "earliest")
        .set("isolation.level", "read_committed")
        .create()
        .unwrap();
    consumer.subscribe(&[topic]).unwrap();
    let mut n = 0;
    while let Ok(Ok(_)) =
        tokio::time::timeout(Duration::from_secs(5), consumer.recv()).await
    {
        n += 1;
    }
    n
}

/// A crash after a Kafka commit and before the store's write replays that
/// batch from the source: the restarted sink reads its progress record and
/// skips everything at or before it, so a `read_committed` consumer sees
/// each change once.
#[tokio::test]
#[ignore = "requires docker"]
async fn a_restart_never_commits_a_position_twice() {
    kafka().await;
    let (topic, progress) = (unique("data"), unique("progress"));
    let c = cfg(&topic, &progress);

    let (first, none) = started(&c, "p").await;
    assert!(none.is_none());
    first
        .send_batch_with_context(
            &[make_test_event(1), make_test_event(2)],
            &ctx("1:1"),
        )
        .await
        .unwrap();
    first
        .send_batch_with_context(&[make_test_event(3)], &ctx("1:2"))
        .await
        .unwrap();
    drop(first); // the store never recorded 1:2

    let (second, record) = started(&c, "p").await;
    let record = record.expect("the committed position");
    assert_eq!(record.watermark, b"1:2");
    assert_eq!(record.checkpoint, b"cp-1:2");
    // The source replays from the store's older position.
    for (events, at) in [
        (vec![make_test_event(1), make_test_event(2)], "1:1"),
        (vec![make_test_event(3)], "1:2"),
        (vec![make_test_event(4)], "1:3"),
    ] {
        second
            .send_batch_with_context(&events, &ctx(at))
            .await
            .unwrap();
    }
    assert_eq!(committed_records(&topic).await, 4);

    let (_, record) = started(&c, "p").await;
    assert_eq!(record.unwrap().watermark, b"1:3");
}

/// A takeover: another server starts the same pipeline's sink while the old
/// one is still alive (frozen, then awake). The new sink fences the old
/// producer: the old sink's next batch fails as fatal (the pipeline stops;
/// it never starts a new producer that would fence the new one back) and
/// nothing of it is committed; the new sink delivers.
#[tokio::test]
#[ignore = "requires docker"]
async fn a_takeover_fences_the_old_sink() {
    kafka().await;
    let (topic, progress) = (unique("data"), unique("progress"));
    let c = cfg(&topic, &progress);
    let pipeline = unique("takeover");

    let (old, _) = started(&c, &pipeline).await;
    old.send_batch_with_context(&[make_test_event(1)], &ctx("1:1"))
        .await
        .unwrap();

    let (new, record) = started(&c, &pipeline).await;
    assert_eq!(record.expect("the old sink's commit").watermark, b"1:1");
    let err = old
        .send_batch_with_context(&[make_test_event(2)], &ctx("1:2"))
        .await
        .expect_err("the old producer is fenced");
    assert!(matches!(err, SinkError::Fatal { .. }), "{err:?}");

    new.send_batch_with_context(&[make_test_event(3)], &ctx("1:2"))
        .await
        .unwrap();
    assert_eq!(committed_records(&topic).await, 2);
}

/// Batches without a source position cannot be committed exactly once.
#[tokio::test]
#[ignore = "requires docker"]
async fn a_batch_without_a_position_is_refused() {
    kafka().await;
    let c = cfg(&unique("data"), &unique("progress"));
    let (sink, _) = started(&c, "p").await;
    let no_ctx = sink.send_batch(&[make_test_event(1)]).await.unwrap_err();
    assert!(matches!(no_ctx, SinkError::Fatal { .. }), "{no_ctx:?}");
    let mut no_wm = ctx("1:1");
    no_wm.durable_watermark = None;
    let err = sink
        .send_batch_with_context(&[make_test_event(1)], &no_wm)
        .await
        .unwrap_err();
    assert!(matches!(err, SinkError::Fatal { .. }), "{err:?}");
}

/// The progress topic is created compacted; an existing one whose cleanup
/// could delete a record is refused at start.
#[tokio::test]
#[ignore = "requires docker"]
async fn the_progress_topic_is_created_compacted_and_an_unsafe_one_refused() {
    kafka().await;
    let progress = unique("progress");
    let _ = started(&cfg(&unique("data"), &progress), "p").await;
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .create()
        .unwrap();
    let opts = AdminOptions::new();
    let described = admin
        .describe_configs([&ResourceSpecifier::Topic(&progress)], &opts)
        .await
        .unwrap();
    let resource = described.into_iter().next().unwrap().unwrap();
    assert_eq!(
        resource
            .get("cleanup.policy")
            .and_then(|e| e.value.as_deref()),
        Some("compact")
    );

    let unsafe_topic = unique("deleting");
    admin
        .create_topics(
            [&NewTopic::new(&unsafe_topic, 1, TopicReplication::Fixed(1))
                .set("cleanup.policy", "delete")],
            &opts,
        )
        .await
        .unwrap();
    let mut sink = KafkaSink::new(
        &cfg(&unique("data"), &unsafe_topic),
        CancellationToken::new(),
        "p",
        None,
        &sinks::ResolvedSinkCreds::default(),
    )
    .unwrap();
    let err = sink.start_exactly_once(Arc::new(GenSeq)).await.unwrap_err();
    assert!(format!("{err:#}").contains("unsafe"), "{err:#}");
}

fn digest(b: &[u8]) -> String {
    hex::encode(Sha256::digest(b))
}

/// The evidence of an uncertain commit of `proposed` after `previous`.
fn uncertain(progress: &str, previous: &str, proposed: &str) -> Evidence {
    let mut e = Evidence::new();
    e.text(K::ObjectKey, &format!("{progress}/p/k"))
        .text(K::ExpectedGeneration, previous)
        .text(K::ContentIdentity, proposed);
    e
}

/// An uncertain commit is settled by the progress record: the proposed
/// position there means committed, the one before it means not.
#[tokio::test]
#[ignore = "requires docker"]
async fn an_uncertain_commit_settles_from_the_progress_record() {
    kafka().await;
    let progress = unique("progress");
    let c = cfg(&unique("data"), &progress);
    let (sink, _) = started(&c, "p").await;
    sink.send_batch_with_context(&[make_test_event(1)], &ctx("1:1"))
        .await
        .unwrap();
    let (one, two) = (digest(b"1:1"), digest(b"1:2"));
    assert_eq!(
        sink.settle_uncertain(&uncertain(&progress, "genesis", &one))
            .await,
        BoundaryOutcome::Committed
    );
    assert_eq!(
        sink.settle_uncertain(&uncertain(&progress, &one, &two))
            .await,
        BoundaryOutcome::Absent
    );
    assert_eq!(
        sink.settle_uncertain(&uncertain(&progress, &two, &digest(b"1:3")))
            .await,
        BoundaryOutcome::Unknown
    );
    assert_eq!(
        sink.settle_uncertain(&uncertain("other", "genesis", &one))
            .await,
        BoundaryOutcome::Unknown
    );
}

/// A snapshot generation start moves the committed position into the new
/// generation, so its batches order after it, across a restart too.
#[tokio::test]
#[ignore = "requires docker"]
async fn a_generation_start_moves_the_progress_record() {
    kafka().await;
    let (topic, progress) = (unique("data"), unique("progress"));
    let c = cfg(&topic, &progress);
    let (sink, _) = started(&c, "p").await;
    sink.send_batch_with_context(&[make_test_event(1)], &ctx("1:5"))
        .await
        .unwrap();
    let start = BarrierKind::GenerationStart(GenerationStart {
        snapshot_chain: "c".into(),
        generation: 2,
        legacy_through: None,
    });
    sink.barrier(&start, &ctx("2:0")).await.unwrap();
    sink.send_batch_with_context(&[make_test_event(2)], &ctx("2:1"))
        .await
        .unwrap();
    drop(sink);

    let (restarted, record) = started(&c, "p").await;
    assert_eq!(record.unwrap().watermark, b"2:1");
    restarted
        .send_batch_with_context(&[make_test_event(2)], &ctx("2:1"))
        .await
        .unwrap();
    assert_eq!(committed_records(&topic).await, 2);
}

/// The context of one piece of source transaction `tx`; only the last piece
/// carries a position (the transaction's end).
fn piece_ctx(tx: &str, index: u32, last: bool, end: &str) -> SinkBatchContext {
    let mut c = ctx(end);
    if !last {
        c.checkpoint = CheckpointMeta::from_slice(b"");
        c.durable_watermark = None;
    }
    c.piece = Some(deltaforge_core::Piece {
        tx_id: tx.into(),
        index,
        last,
    });
    c
}

/// Every record a `read_uncommitted` consumer sees in `topic`.
async fn uncommitted_records(topic: &str) -> usize {
    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .set("group.id", unique("reader"))
        .set("auto.offset.reset", "earliest")
        .set("isolation.level", "read_uncommitted")
        .create()
        .unwrap();
    consumer.subscribe(&[topic]).unwrap();
    let mut n = 0;
    while let Ok(Ok(_)) =
        tokio::time::timeout(Duration::from_secs(5), consumer.recv()).await
    {
        n += 1;
    }
    n
}

/// A source transaction delivered in three pieces is one Kafka transaction:
/// a `read_committed` consumer sees nothing until the last piece, then
/// every row once, with one progress record.
#[tokio::test]
#[ignore = "requires docker"]
async fn a_split_transaction_is_one_kafka_transaction() {
    kafka().await;
    let (topic, progress) = (unique("data"), unique("progress"));
    let c = cfg(&topic, &progress);
    let (sink, _) = started(&c, "p").await;
    for (i, ev) in [(0, 1), (1, 2)] {
        sink.send_batch_with_context(
            &[make_test_event(ev)],
            &piece_ctx("tx-1", i, false, "1:1"),
        )
        .await
        .unwrap();
    }
    assert_eq!(committed_records(&topic).await, 0, "open transaction");
    assert_eq!(uncommitted_records(&topic).await, 2);
    sink.send_batch_with_context(
        &[make_test_event(3)],
        &piece_ctx("tx-1", 2, true, "1:1"),
    )
    .await
    .unwrap();
    assert_eq!(committed_records(&topic).await, 3);
    let (_, record) = started(&c, "p").await;
    assert_eq!(record.unwrap().watermark, b"1:1");
}

/// A split transaction committed before a restart and replayed by the
/// source is not visible twice: its last piece is at the committed
/// position, so the sink aborts the Kafka transaction it wrote the pieces
/// into.
#[tokio::test]
#[ignore = "requires docker"]
async fn a_committed_split_replayed_is_not_written_again() {
    kafka().await;
    let (topic, progress) = (unique("data"), unique("progress"));
    let c = cfg(&topic, &progress);
    let pieces = |sink: KafkaSink| async move {
        for (i, last) in [(0, false), (1, false), (2, true)] {
            sink.send_batch_with_context(
                &[make_test_event(i as i64)],
                &piece_ctx("tx-1", i, last, "1:1"),
            )
            .await
            .unwrap();
        }
    };
    pieces(started(&c, "p").await.0).await;
    pieces(started(&c, "p").await.0).await;
    assert_eq!(committed_records(&topic).await, 3);
}

/// A source that sends a split transaction again from its start (a piece 0
/// while one is open): the open Kafka transaction is aborted, and only the
/// second delivery is visible.
#[tokio::test]
#[ignore = "requires docker"]
async fn a_split_sent_again_from_its_start_is_written_once() {
    kafka().await;
    let (topic, progress) = (unique("data"), unique("progress"));
    let c = cfg(&topic, &progress);
    let (sink, _) = started(&c, "p").await;
    for (i, last) in [(0, false), (1, false), (0, false), (1, false), (2, true)]
    {
        sink.send_batch_with_context(
            &[make_test_event(i as i64)],
            &piece_ctx("tx-1", i, last, "1:1"),
        )
        .await
        .unwrap();
    }
    assert_eq!(committed_records(&topic).await, 3);
}

/// A piece out of order fails the batch.
#[tokio::test]
#[ignore = "requires docker"]
async fn a_gap_in_pieces_fails() {
    kafka().await;
    let (topic, progress) = (unique("data"), unique("progress"));
    let c = cfg(&topic, &progress);
    let (sink, _) = started(&c, "p").await;
    sink.send_batch_with_context(
        &[make_test_event(1)],
        &piece_ctx("tx-1", 0, false, "1:1"),
    )
    .await
    .unwrap();
    let err = sink
        .send_batch_with_context(
            &[make_test_event(2)],
            &piece_ctx("tx-1", 2, false, "1:1"),
        )
        .await
        .expect_err("a gap");
    assert!(err.to_string().contains("piece 2"), "{err}");
    assert_eq!(committed_records(&topic).await, 0);
}

/// A split transaction whose rows all go to the dead-letter queue (every
/// topic fails to resolve) begins no Kafka transaction: each piece reports
/// its failures, the last piece ends the split, and a whole batch after it
/// is accepted (no split is left open).
#[tokio::test]
#[ignore = "requires docker"]
async fn an_all_dlq_split_leaves_no_open_transaction() {
    kafka().await;
    let (topic, progress) = (unique("data"), unique("progress"));
    let mut c = cfg(&topic, &progress);
    c.topic = "${no_such_field}".into();
    let (sink, _) = started(&c, "p").await;
    for (i, last) in [(0, false), (1, false), (2, true)] {
        let r = sink
            .send_batch_with_context(
                &[make_test_event(i as i64)],
                &piece_ctx("tx-1", i, last, "1:1"),
            )
            .await
            .unwrap();
        assert_eq!(r.dlq_failures.len(), 1, "piece {i}");
    }
    let r = sink
        .send_batch_with_context(&[make_test_event(9)], &ctx("1:2"))
        .await
        .expect("no split is open");
    assert_eq!(r.dlq_failures.len(), 1);
}

/// A transaction timeout below the producer's 30 s message timeout starts
/// (the message, delivery and request timeouts are capped at it) and
/// commits.
#[tokio::test]
#[ignore = "requires docker"]
async fn a_short_transaction_timeout_starts_and_commits() {
    kafka().await;
    let (topic, progress) = (unique("data"), unique("progress"));
    let mut c = cfg(&topic, &progress);
    c.transaction_timeout_ms = Some(5_000);
    let (sink, _) = started(&c, "p").await;
    sink.send_batch_with_context(&[make_test_event(1)], &ctx("1:1"))
        .await
        .unwrap();
    assert_eq!(committed_records(&topic).await, 1);
}

/// Exactly-once: a record larger than the topic's limit aborts the batch's
/// transaction (nothing visible to `read_committed`) and stops the sink.
#[tokio::test]
#[ignore = "requires docker"]
async fn a_record_over_the_topic_limit_aborts_and_stops() {
    kafka().await;
    let (topic, progress) = (unique("limit"), unique("progress"));
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .create()
        .unwrap();
    admin
        .create_topics(
            [&NewTopic::new(&topic, 1, TopicReplication::Fixed(1))
                .set("max.message.bytes", "2000")],
            &AdminOptions::new(),
        )
        .await
        .unwrap();
    // Its own pipeline name: the transactional id must not fence the
    // other tests of this suite.
    let (sink, _) = started(&cfg(&topic, &progress), &unique("limit-p")).await;
    let err = sink
        .send_batch_with_context(
            &[
                make_test_event(1),
                random_event(2, 20_000),
                make_test_event(3),
            ],
            &ctx("1:1"),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, SinkError::Fatal { .. }), "{err:?}");
    assert!(err.to_string().contains("message_too_large"), "{err}");
    assert_eq!(committed_records(&topic).await, 0);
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

/// Exactly-once: a record over the topic's limit early in a large batch (its
/// delivery report arrives while later records are still enqueued) still
/// stops the sink, not endless backpressure.
#[tokio::test]
#[ignore = "requires docker"]
async fn a_too_large_record_early_in_a_large_batch_stops() {
    kafka().await;
    let (topic, progress) = (unique("early"), unique("progress"));
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .create()
        .unwrap();
    admin
        .create_topics(
            [&NewTopic::new(&topic, 1, TopicReplication::Fixed(1))
                .set("max.message.bytes", "2000")],
            &AdminOptions::new(),
        )
        .await
        .unwrap();
    let (sink, _) = started(&cfg(&topic, &progress), &unique("early-p")).await;
    let mut events = vec![make_test_event(1), random_event(2, 20_000)];
    events.extend((3..30_000).map(make_test_event));
    let err = sink
        .send_batch_with_context(&events, &ctx("1:1"))
        .await
        .unwrap_err();
    assert!(matches!(err, SinkError::Fatal { .. }), "{err:?}");
    assert!(err.to_string().contains("message_too_large"), "{err}");
    assert_eq!(committed_records(&topic).await, 0);
}
