//! The SQS sink against MiniStack: a standard queue, a FIFO queue (order
//! per group, the deduplication id), a missing queue, an oversized message
//! and Avro bodies. Credentials come through `*_ref` secret references,
//! resolved as a pipeline resolves them.
//!
//! Run with:
//! ```bash
//! cargo test -p sinks --test sqs_sink_tests -- --include-ignored
//! ```

#[path = "cloud_test_common.rs"]
mod cloud_test_common;
#[path = "sink_test_common.rs"]
#[allow(dead_code)]
mod sink_test_common;

use cloud_test_common::{
    attr, ministack, receive, secret_files, sqs_client as client,
};

use std::collections::BTreeMap;

use aws_sdk_sqs::types::{MessageSystemAttributeName, QueueAttributeName};
use deltaforge_config::{PipelineSpec, SinkCfg};
use deltaforge_core::{Event, Sink};
use sink_test_common::{
    make_event_for_table, make_large_event, make_test_event,
};
use sinks::sqs::SqsSink;
use tokio_util::sync::CancellationToken;

async fn create_queue(c: &aws_sdk_sqs::Client, name: &str) -> String {
    let mut req = c.create_queue().queue_name(name);
    if name.ends_with(".fifo") {
        req = req.attributes(QueueAttributeName::FifoQueue, "true");
    }
    req.send().await.unwrap().queue_url().unwrap().to_string()
}

/// A sink from YAML `extra` (beside `id`, `queue_url`, the endpoint and the
/// credential references), with its secrets resolved as a pipeline does.
async fn sink(queue_url: &str, extra: &str) -> SqsSink {
    sink_with(queue_url, extra, None).await
}

async fn sink_with(
    queue_url: &str,
    extra: &str,
    lookup: Option<sinks::elasticsearch::EsSchemaResolver>,
) -> SqsSink {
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
    - type: sqs
      config:
        id: q
        queue_url: "{queue_url}"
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
    let SinkCfg::Sqs(cfg) = &spec.spec.sinks[0] else {
        unreachable!()
    };
    SqsSink::from_cfg(
        cfg,
        CancellationToken::new(),
        "p",
        None,
        resolved.for_sink("q"),
        lookup,
    )
    .unwrap()
}

#[tokio::test]
#[ignore = "requires docker"]
async fn rows_arrive_on_a_standard_queue() {
    let c = client(&ministack().await.endpoint).await;
    let url = create_queue(&c, "rows").await;
    let s = sink(&url, "").await;
    let events: Vec<Event> = (1..=20).map(make_test_event).collect();
    let r = s.send_batch(&events).await.unwrap();
    assert!(r.dlq_failures.is_empty());
    let got = receive(&c, &url, 20).await;
    assert_eq!(got.len(), 20);
    let mut ids: Vec<String> =
        got.iter().filter_map(|m| attr(m, "df-event-id")).collect();
    ids.sort();
    let mut want: Vec<String> =
        events.iter().map(|e| e.idempotency_key()).collect();
    want.sort();
    assert_eq!(ids, want);
    let body: serde_json::Value =
        serde_json::from_str(got[0].body().unwrap()).unwrap();
    assert!(body.is_object());
}

#[tokio::test]
#[ignore = "requires docker"]
async fn a_fifo_queue_keeps_order_per_key_and_drops_repeats() {
    let c = client(&ministack().await.endpoint).await;
    let url = create_queue(&c, "rows.fifo").await;
    let s = sink(&url, "        key: \"${source.table}\"").await;
    let tables = ["a", "b", "c"];
    let events: Vec<Event> = (1..=30)
        .map(|i| make_event_for_table(i, tables[(i % 3) as usize]))
        .collect();
    s.send_batch(&events).await.unwrap();
    // The same batch again (a replay): the queue drops the repeats.
    s.send_batch(&events).await.unwrap();
    let got = receive(&c, &url, 60).await;
    let mut by_group: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for m in &got {
        let group = m
            .attributes()
            .and_then(|a| a.get(&MessageSystemAttributeName::MessageGroupId))
            .cloned()
            .unwrap_or_default();
        by_group
            .entry(group)
            .or_default()
            .push(attr(m, "df-event-id").unwrap());
    }
    for t in tables {
        let want: Vec<String> = events
            .iter()
            .filter(|e| e.source.table == t)
            .map(|e| e.idempotency_key())
            .collect();
        assert_eq!(
            by_group.get(t),
            Some(&want),
            "group {t}: {} messages in all",
            got.len()
        );
    }
    assert_eq!(got.len(), 30, "the repeats were dropped");
}

#[tokio::test]
#[ignore = "requires docker"]
async fn a_missing_queue_stops_the_sink() {
    let m = ministack().await;
    let c = client(&m.endpoint).await;
    let url = create_queue(&c, "present").await;
    let missing = url.replace("present", "absent");
    let s = sink(&missing, "        send_timeout_secs: 5").await;
    let e = s.send_batch(&[make_test_event(1)]).await.unwrap_err();
    assert!(matches!(e, deltaforge_core::SinkError::Fatal { .. }), "{e}");
}

#[tokio::test]
#[ignore = "requires docker"]
async fn an_oversized_message_is_a_per_event_failure() {
    let c = client(&ministack().await.endpoint).await;
    let url = create_queue(&c, "small").await;
    let s = sink(&url, "        max_message_bytes: 2000").await;
    let events = vec![
        make_test_event(1),
        make_large_event(2, 5000),
        make_test_event(3),
    ];
    let r = s.send_batch(&events).await.unwrap();
    let idx: Vec<usize> = r.dlq_failures.iter().map(|(i, _)| *i).collect();
    assert_eq!(idx, [1]);
    assert!(r.dlq_failures[0].1.is_dlq_eligible());
    assert_eq!(receive(&c, &url, 2).await.len(), 2);
}

/// A sink built from `yaml` (the sink config fields) with no resolved
/// secrets: the AWS default provider chain applies.
fn plain_sink(yaml: &str) -> SqsSink {
    let cfg: deltaforge_config::SqsSinkCfg =
        serde_yaml::from_str(yaml).unwrap();
    SqsSink::from_cfg(
        &cfg,
        CancellationToken::new(),
        "p",
        None,
        &sinks::ResolvedSinkCreds::default(),
        None,
    )
    .unwrap()
}

#[tokio::test]
#[ignore = "requires docker"]
async fn a_sink_without_credentials_stops() {
    let m = ministack().await;
    let c = client(&m.endpoint).await;
    let url = create_queue(&c, "nocreds").await;
    let s = plain_sink(&format!(
        "id: q\nqueue_url: \"{url}\"\nregion: us-east-1\nendpoint: \"{}\"\nsend_timeout_secs: 20\n",
        m.endpoint
    ));
    let started = std::time::Instant::now();
    let e = s.send_batch(&[make_test_event(1)]).await.unwrap_err();
    assert!(matches!(e, deltaforge_core::SinkError::Fatal { .. }), "{e}");
    assert!(e.to_string().contains("credentials"), "{e}");
    assert!(
        started.elapsed() < std::time::Duration::from_secs(15),
        "fatal at once, not after retries"
    );
}

#[tokio::test]
#[ignore = "requires docker"]
async fn a_sink_without_a_region_stops() {
    let m = ministack().await;
    let c = client(&m.endpoint).await;
    let url = create_queue(&c, "noregion").await;
    let s = plain_sink(&format!(
        "id: q\nqueue_url: \"{url}\"\nendpoint: \"{}\"\nsend_timeout_secs: 20\n",
        m.endpoint
    ));
    let e = s.send_batch(&[make_test_event(1)]).await.unwrap_err();
    assert!(matches!(e, deltaforge_core::SinkError::Fatal { .. }), "{e}");
    assert!(e.to_string().contains("region"), "{e}");
}

#[tokio::test]
#[ignore = "requires docker"]
async fn a_fifo_queue_without_a_key_groups_by_row() {
    let c = client(&ministack().await.endpoint).await;
    let url = create_queue(&c, "byrow.fifo").await;
    let lookup: sinks::elasticsearch::EsSchemaResolver =
        std::sync::Arc::new(|_t: &str| {
            Ok(Some(sinks::clickhouse::TableColumns {
                columns: vec![],
                primary_key: vec!["id".into()],
            }))
        });
    let s = sink_with(&url, "", Some(lookup)).await;
    let events: Vec<Event> = (1..=10)
        .map(|i| {
            let mut e = make_test_event(i);
            e.after = Some(deltaforge_core::canonical::fixture::row(
                serde_json::json!({"id": 1 + i % 2, "n": i}),
            ));
            e
        })
        .collect();
    s.send_batch(&events).await.unwrap();
    let got = receive(&c, &url, 10).await;
    assert_eq!(got.len(), 10);
    let mut by_group: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for m in &got {
        let group = m
            .attributes()
            .and_then(|a| a.get(&MessageSystemAttributeName::MessageGroupId))
            .cloned()
            .unwrap_or_default();
        by_group
            .entry(group)
            .or_default()
            .push(attr(m, "df-event-id").unwrap());
    }
    for row in [1i64, 2] {
        let want: Vec<String> = events
            .iter()
            .enumerate()
            .filter(|(i, _)| 1 + (*i as i64 + 1) % 2 == row)
            .map(|(_, e)| e.idempotency_key())
            .collect();
        assert_eq!(
            by_group.get(&format!("testdb.table|{row}")),
            Some(&want),
            "row {row}: groups {:?}",
            by_group.keys().collect::<Vec<_>>()
        );
    }
}
