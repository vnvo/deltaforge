//! The Kinesis sink against MiniStack: order per partition key, the default
//! key (table and primary key), the event id in the envelope on a resend,
//! a stream ARN, a missing stream, an oversized record and a hot key.
//! Credentials come through `*_ref` secret references, resolved as a
//! pipeline resolves them.
//!
//! Run with:
//! ```bash
//! cargo test -p sinks --test kinesis_sink_tests -- --include-ignored
//! ```

#[path = "cloud_test_common.rs"]
mod cloud_test_common;
#[path = "sink_test_common.rs"]
#[allow(dead_code)]
mod sink_test_common;

use cloud_test_common::{
    create_stream, kinesis_client, ministack, read_stream, secret_files,
};

use std::collections::{BTreeMap, BTreeSet};

use deltaforge_config::{PipelineSpec, SinkCfg};
use deltaforge_core::canonical::fixture;
use deltaforge_core::{Event, Sink};
use serde_json::{Value, json};
use sink_test_common::{
    make_event_for_table, make_large_event, make_test_event,
};
use sinks::kinesis::KinesisSink;
use tokio_util::sync::CancellationToken;

/// A sink from YAML `extra` (beside `id`, the endpoint and the credential
/// references; `target` is the `stream_name: ...` or `stream_arn: ...`
/// line), with its secrets resolved as a pipeline does.
async fn sink_with(
    target: &str,
    extra: &str,
    lookup: Option<sinks::elasticsearch::EsSchemaResolver>,
) -> KinesisSink {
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
    - type: kinesis
      config:
        id: k
        {target}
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
    let SinkCfg::Kinesis(cfg) = &spec.spec.sinks[0] else {
        unreachable!()
    };
    KinesisSink::from_cfg(
        cfg,
        CancellationToken::new(),
        "p",
        None,
        resolved.for_sink("k"),
        lookup,
    )
    .unwrap()
}

async fn sink(stream: &str, extra: &str) -> KinesisSink {
    sink_with(&format!("stream_name: {stream}"), extra, None).await
}

/// The `event_id` of a record's native body.
fn event_id(data: &[u8]) -> String {
    let v: Value = serde_json::from_slice(data).unwrap();
    v["event_id"]
        .as_str()
        .unwrap_or_else(|| panic!("no event_id in {v}"))
        .to_string()
}

fn want_id(e: &Event) -> String {
    e.event_id.as_ref().unwrap().to_string()
}

#[tokio::test]
#[ignore = "requires docker"]
async fn rows_arrive_in_order_per_key() {
    let c = kinesis_client(&ministack().await.endpoint).await;
    create_stream(&c, "rows", 2).await;
    let s = sink("rows", "        key: \"${source.table}\"").await;
    let tables = ["a", "b", "c"];
    let events: Vec<Event> = (1..=30)
        .map(|i| make_event_for_table(i, tables[(i % 3) as usize]))
        .collect();
    let r = s.send_batch(&events).await.unwrap();
    assert!(r.dlq_failures.is_empty());
    let got = read_stream(&c, "rows").await;
    assert_eq!(got.len(), 30);
    let mut by_key: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (_, pk, data) in &got {
        by_key.entry(pk.clone()).or_default().push(event_id(data));
    }
    for t in tables {
        let want: Vec<String> = events
            .iter()
            .filter(|e| e.source.table == t)
            .map(want_id)
            .collect();
        assert_eq!(by_key.get(t), Some(&want), "key {t}");
    }
    let shards: BTreeSet<&String> = got.iter().map(|(s, _, _)| s).collect();
    assert_eq!(shards.len(), 2, "the keys spread over both shards");
}

#[tokio::test]
#[ignore = "requires docker"]
async fn the_default_key_is_the_table_and_primary_key() {
    let c = kinesis_client(&ministack().await.endpoint).await;
    create_stream(&c, "pk", 1).await;
    let lookup: sinks::elasticsearch::EsSchemaResolver =
        std::sync::Arc::new(|_t: &str| {
            Ok(Some(sinks::clickhouse::TableColumns {
                columns: vec![],
                primary_key: vec!["id".into()],
            }))
        });
    let s = sink_with("stream_name: pk", "", Some(lookup)).await;
    let events: Vec<Event> = (1..=10)
        .map(|i| {
            let mut e = make_test_event(i);
            e.after = Some(fixture::row(json!({"id": 1 + i % 2, "n": i})));
            e
        })
        .collect();
    s.send_batch(&events).await.unwrap();
    let got = read_stream(&c, "pk").await;
    assert_eq!(got.len(), 10);
    for row in [1, 2] {
        let key = format!("testdb.table|{row}");
        let ids: Vec<String> = got
            .iter()
            .filter(|(_, pk, _)| *pk == key)
            .map(|(_, _, d)| event_id(d))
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
    let c = kinesis_client(&ministack().await.endpoint).await;
    create_stream(&c, "resend", 1).await;
    let s = sink("resend", "").await;
    let events: Vec<Event> = (1..=10).map(make_test_event).collect();
    s.send_batch(&events).await.unwrap();
    s.send_batch(&events).await.unwrap();
    let got = read_stream(&c, "resend").await;
    assert_eq!(got.len(), 20);
    let mut count: BTreeMap<String, usize> = BTreeMap::new();
    for (_, _, d) in &got {
        *count.entry(event_id(d)).or_default() += 1;
    }
    let want: BTreeSet<String> = events.iter().map(want_id).collect();
    assert_eq!(count.keys().cloned().collect::<BTreeSet<_>>(), want);
    assert!(count.values().all(|n| *n == 2), "{count:?}");
}

#[tokio::test]
#[ignore = "requires docker"]
async fn a_stream_arn_target_works() {
    let c = kinesis_client(&ministack().await.endpoint).await;
    create_stream(&c, "byarn", 1).await;
    let arn = c
        .describe_stream_summary()
        .stream_name("byarn")
        .send()
        .await
        .unwrap()
        .stream_description_summary()
        .unwrap()
        .stream_arn()
        .to_string();
    let s = sink_with(&format!("stream_arn: \"{arn}\""), "", None).await;
    let events: Vec<Event> = (1..=5).map(make_test_event).collect();
    s.send_batch(&events).await.unwrap();
    assert_eq!(read_stream(&c, "byarn").await.len(), 5);
}

#[tokio::test]
#[ignore = "requires docker"]
async fn a_missing_stream_stops_the_sink() {
    let s = sink("absent", "        send_timeout_secs: 5").await;
    let e = s.send_batch(&[make_test_event(1)]).await.unwrap_err();
    assert!(matches!(e, deltaforge_core::SinkError::Fatal { .. }), "{e}");
}

#[tokio::test]
#[ignore = "requires docker"]
async fn an_oversized_record_is_a_per_event_failure() {
    let c = kinesis_client(&ministack().await.endpoint).await;
    create_stream(&c, "small", 1).await;
    let s = sink("small", "        max_message_bytes: 2000").await;
    let events = vec![
        make_test_event(1),
        make_large_event(2, 5000),
        make_test_event(3),
    ];
    let r = s.send_batch(&events).await.unwrap();
    let idx: Vec<usize> = r.dlq_failures.iter().map(|(i, _)| *i).collect();
    assert_eq!(idx, [1]);
    assert!(r.dlq_failures[0].1.is_dlq_eligible());
    assert_eq!(read_stream(&c, "small").await.len(), 2);
}

#[tokio::test]
#[ignore = "requires docker"]
async fn a_hot_key_batch_arrives_whole_and_in_order() {
    let c = kinesis_client(&ministack().await.endpoint).await;
    create_stream(&c, "hot", 2).await;
    let s = sink("hot", "        key: \"${source.table}\"").await;
    let events: Vec<Event> =
        (1..=50).map(|i| make_event_for_table(i, "hot")).collect();
    s.send_batch(&events).await.unwrap();
    let got: Vec<String> = read_stream(&c, "hot")
        .await
        .iter()
        .map(|(_, _, d)| event_id(d))
        .collect();
    let want: Vec<String> = events.iter().map(want_id).collect();
    assert_eq!(got, want);
}
