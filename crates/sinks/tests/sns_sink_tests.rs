//! The SNS sink against MiniStack: a topic delivered to an SQS queue, a
//! FIFO topic (the group and the deduplication id) and a missing topic.
//! Credentials come through `*_ref` secret references.
//!
//! Run with:
//! ```bash
//! cargo test -p sinks --test sns_sink_tests -- --include-ignored
//! ```

#[path = "cloud_test_common.rs"]
mod cloud_test_common;
#[path = "sink_test_common.rs"]
#[allow(dead_code)]
mod sink_test_common;

use aws_sdk_sqs::types::QueueAttributeName;
use cloud_test_common::{ministack, receive, sdk, secret_files};
use deltaforge_config::{PipelineSpec, SinkCfg};
use deltaforge_core::{Event, Sink};
use sink_test_common::{make_event_for_table, make_test_event};
use sinks::sns::SnsSink;
use tokio_util::sync::CancellationToken;

/// A topic, and a queue subscribed to it with raw delivery (the message
/// attributes become the queue message's attributes). FIFO when `fifo`.
async fn topic_and_queue(name: &str, fifo: bool) -> (String, String) {
    let conf = sdk(&ministack().await.endpoint).await;
    let sns = aws_sdk_sns::Client::new(&conf);
    let sqs = aws_sdk_sqs::Client::new(&conf);
    let suffix = if fifo { ".fifo" } else { "" };
    let mut t = sns.create_topic().name(format!("{name}{suffix}"));
    let mut q = sqs.create_queue().queue_name(format!("{name}-q{suffix}"));
    if fifo {
        t = t.attributes("FifoTopic", "true");
        q = q.attributes(QueueAttributeName::FifoQueue, "true");
    }
    let topic = t.send().await.unwrap().topic_arn().unwrap().to_string();
    let queue_url = q.send().await.unwrap().queue_url().unwrap().to_string();
    let queue_arn = sqs
        .get_queue_attributes()
        .queue_url(&queue_url)
        .attribute_names(QueueAttributeName::QueueArn)
        .send()
        .await
        .unwrap()
        .attributes()
        .and_then(|a| a.get(&QueueAttributeName::QueueArn).cloned())
        .unwrap();
    sns.subscribe()
        .topic_arn(&topic)
        .protocol("sqs")
        .endpoint(queue_arn)
        .attributes("RawMessageDelivery", "true")
        .send()
        .await
        .unwrap();
    (topic, queue_url)
}

async fn sink(topic_arn: &str, extra: &str) -> SnsSink {
    let m = ministack().await;
    let yaml = format!(
        r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata: {{name: p, tenant: t}}
spec:
  source:
    type: mysql
    config: {{id: s, dsn: "mysql://u:p@127.0.0.1:1/db", tables: [db.t]}}
  processors: []
  sinks:
    - type: sns
      config:
        id: t
        topic_arn: "{topic_arn}"
        region: us-east-1
        endpoint: "{endpoint}"
        access_key_id_ref: {{provider: file, location: "{ak}"}}
        secret_access_key_ref: {{provider: file, location: "{sk}"}}
{extra}
"#,
        endpoint = m.endpoint,
        ak = secret_files().1,
        sk = secret_files().2,
    );
    let spec: PipelineSpec = serde_yaml::from_str(&yaml).unwrap();
    let resolver = secrets::CompositeResolver::new(
        secrets::EnvResolver::from_process(),
        secrets::FileResolver::new(Default::default()),
    );
    let resolved =
        sinks::secret_resolve::resolve_sink_secrets(&spec, &resolver)
            .await
            .unwrap();
    let SinkCfg::Sns(cfg) = &spec.spec.sinks[0] else {
        unreachable!()
    };
    SnsSink::from_cfg(
        cfg,
        CancellationToken::new(),
        "p",
        None,
        resolved.for_sink("t"),
        None,
    )
    .unwrap()
}

/// The `df-event-id` of a received message: a message attribute (raw
/// delivery), or inside the SNS notification body.
fn event_id(m: &aws_sdk_sqs::types::Message) -> Option<String> {
    if let Some(v) = cloud_test_common::attr(m, "df-event-id") {
        return Some(v);
    }
    let body: serde_json::Value = serde_json::from_str(m.body()?).ok()?;
    body["MessageAttributes"]["df-event-id"]["Value"]
        .as_str()
        .map(str::to_string)
}

#[tokio::test]
#[ignore = "requires docker"]
async fn rows_reach_an_sqs_queue_through_a_topic() {
    let (topic, queue) = topic_and_queue("rows", false).await;
    let s = sink(&topic, "").await;
    let events: Vec<Event> = (1..=20).map(make_test_event).collect();
    let r = s.send_batch(&events).await.unwrap();
    assert!(r.dlq_failures.is_empty());
    let sqs = aws_sdk_sqs::Client::new(&sdk(&ministack().await.endpoint).await);
    let got = receive(&sqs, &queue, 20).await;
    assert_eq!(got.len(), 20);
    let mut ids: Vec<String> = got.iter().filter_map(event_id).collect();
    ids.sort();
    let mut want: Vec<String> =
        events.iter().map(|e| e.idempotency_key()).collect();
    want.sort();
    assert_eq!(ids, want);
}

#[tokio::test]
#[ignore = "requires docker"]
async fn a_fifo_topic_keeps_order_per_key_and_drops_repeats() {
    let (topic, queue) = topic_and_queue("rows", true).await;
    let s = sink(&topic, "        key: \"${source.table}\"").await;
    let events: Vec<Event> = (1..=12)
        .map(|i| make_event_for_table(i, if i % 2 == 0 { "a" } else { "b" }))
        .collect();
    s.send_batch(&events).await.unwrap();
    s.send_batch(&events).await.unwrap();
    let sqs = aws_sdk_sqs::Client::new(&sdk(&ministack().await.endpoint).await);
    let got = receive(&sqs, &queue, 24).await;
    let ids: Vec<String> = got.iter().filter_map(event_id).collect();
    for t in ["a", "b"] {
        let want: Vec<String> = events
            .iter()
            .filter(|e| e.source.table == t)
            .map(|e| e.idempotency_key())
            .collect();
        let seen: Vec<String> =
            ids.iter().filter(|i| want.contains(i)).cloned().collect();
        assert_eq!(seen, want, "key {t}: {} messages in all", got.len());
    }
    assert_eq!(got.len(), 12, "the repeats were dropped");
}

#[tokio::test]
#[ignore = "requires docker"]
async fn a_missing_topic_stops_the_sink() {
    let (topic, _) = topic_and_queue("present", false).await;
    let missing = topic.replace("present", "absent");
    let s = sink(&missing, "        send_timeout_secs: 5").await;
    let e = s.send_batch(&[make_test_event(1)]).await.unwrap_err();
    assert!(matches!(e, deltaforge_core::SinkError::Fatal { .. }), "{e}");
}
