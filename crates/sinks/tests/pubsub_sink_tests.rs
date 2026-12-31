//! The Pub/Sub sink against the Pub/Sub emulator: order per ordering key,
//! the default key (table and primary key), the event id on a resend, a
//! topic template, a missing topic and an oversized message.
//!
//! Run with:
//! ```bash
//! cargo test -p sinks --test pubsub_sink_tests -- --include-ignored
//! ```

#[path = "sink_test_common.rs"]
#[allow(dead_code)]
mod sink_test_common;

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use ctor::dtor;
use deltaforge_config::PubsubSinkCfg;
use deltaforge_core::canonical::fixture;
use deltaforge_core::{Event, Sink};
use gate_ownership::GateOwned;
use google_cloud_pubsub::client::{Subscriber, SubscriptionAdmin, TopicAdmin};
use serde_json::json;
use sink_test_common::{
    make_event_for_table, make_large_event, make_test_event,
};
use sinks::pubsub::PubsubSink;
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};
use tokio::sync::OnceCell;
use tokio_util::sync::CancellationToken;

const PROJECT: &str = "test";

struct Emulator {
    container: ContainerAsync<GenericImage>,
    endpoint: String,
}

static EMULATOR: OnceCell<Emulator> = OnceCell::const_new();

#[dtor]
fn cleanup() {
    if let Some(e) = EMULATOR.get() {
        std::process::Command::new("docker")
            .args(["rm", "-f", e.container.id()])
            .output()
            .ok();
    }
}

async fn emulator() -> &'static Emulator {
    EMULATOR
        .get_or_init(|| async {
            // The test's own clients need the crypto provider the sink
            // installs for itself.
            df_tls::install_default_provider();
            let container = GenericImage::new(
                "gcr.io/google.com/cloudsdktool/google-cloud-cli",
                "596.0.2-emulators@sha256:a3c59aaecf004bc3f1d17fa32e2603480b443357886350aed6a7089ee9a6f836",
            )
            .with_wait_for(WaitFor::message_on_stderr("Server started"))
            .with_exposed_port(8085.tcp())
            .with_cmd([
                "gcloud",
                "beta",
                "emulators",
                "pubsub",
                "start",
                "--project=test",
                "--host-port=0.0.0.0:8085",
            ])
            .gate_owned()
            .start()
            .await
            .expect("start the Pub/Sub emulator");
            let port = container.get_host_port_ipv4(8085).await.unwrap();
            Emulator {
                container,
                endpoint: format!("http://127.0.0.1:{port}"),
            }
        })
        .await
}

fn anonymous() -> google_cloud_auth::credentials::Credentials {
    google_cloud_auth::credentials::anonymous::Builder::new().build()
}

/// Create topic `name` and an ordered subscription `name-sub`.
async fn topic(name: &str) {
    let e = emulator().await;
    let topics = TopicAdmin::builder()
        .with_endpoint(&e.endpoint)
        .with_credentials(anonymous())
        .build()
        .await
        .unwrap();
    topics
        .create_topic()
        .set_name(format!("projects/{PROJECT}/topics/{name}"))
        .send()
        .await
        .unwrap();
    let subs = SubscriptionAdmin::builder()
        .with_endpoint(&e.endpoint)
        .with_credentials(anonymous())
        .build()
        .await
        .unwrap();
    subs.create_subscription()
        .set_name(format!("projects/{PROJECT}/subscriptions/{name}-sub"))
        .set_topic(format!("projects/{PROJECT}/topics/{name}"))
        .set_enable_message_ordering(true)
        .send()
        .await
        .unwrap();
}

/// A received message: ordering key, attributes, data.
struct Got {
    key: String,
    attrs: std::collections::HashMap<String, String>,
    data: Vec<u8>,
}

/// Up to `n` messages of `name-sub`, acknowledged, within 30 s (then 3 s
/// of quiet to catch extra messages).
async fn receive(name: &str, n: usize) -> Vec<Got> {
    let e = emulator().await;
    let sub = Subscriber::builder()
        .with_endpoint(&e.endpoint)
        .with_credentials(anonymous())
        .build()
        .await
        .unwrap();
    let mut stream = sub
        .subscribe(format!("projects/{PROJECT}/subscriptions/{name}-sub"))
        .build();
    let mut out = Vec::new();
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        let wait = if out.len() >= n {
            Duration::from_secs(3)
        } else {
            deadline.saturating_duration_since(std::time::Instant::now())
        };
        match tokio::time::timeout(wait, stream.next()).await {
            Ok(Some(Ok((m, h)))) => {
                out.push(Got {
                    key: m.ordering_key.clone(),
                    attrs: m.attributes.clone().into_iter().collect(),
                    data: m.data.to_vec(),
                });
                h.ack();
            }
            Ok(Some(Err(err))) => panic!("receive: {err}"),
            Ok(None) | Err(_) => return out,
        }
    }
}

async fn sink_with(
    yaml: &str,
    lookup: Option<sinks::elasticsearch::EsSchemaResolver>,
) -> PubsubSink {
    let e = emulator().await;
    let cfg: PubsubSinkCfg = serde_yaml::from_str(&format!(
        "id: g\nproject: {PROJECT}\nendpoint: \"{}\"\n{yaml}",
        e.endpoint
    ))
    .unwrap();
    PubsubSink::from_cfg(
        &cfg,
        CancellationToken::new(),
        "p",
        None,
        &sinks::ResolvedSinkCreds::default(),
        lookup,
    )
    .unwrap()
}

fn id_of(g: &Got) -> String {
    g.attrs["df-event-id"].clone()
}

#[tokio::test]
#[ignore = "requires docker"]
async fn rows_arrive_in_order_per_key() {
    topic("rows").await;
    let s = sink_with("topic: rows\nkey: \"${source.table}\"\n", None).await;
    let tables = ["a", "b", "c"];
    let events: Vec<Event> = (1..=30)
        .map(|i| make_event_for_table(i, tables[(i % 3) as usize]))
        .collect();
    let r = s.send_batch(&events).await.unwrap();
    assert!(r.dlq_failures.is_empty());
    let got = receive("rows", 30).await;
    assert_eq!(got.len(), 30);
    let mut by_key: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for g in &got {
        by_key.entry(g.key.clone()).or_default().push(id_of(g));
    }
    for t in tables {
        let want: Vec<String> = events
            .iter()
            .filter(|e| e.source.table == t)
            .map(|e| e.idempotency_key())
            .collect();
        assert_eq!(by_key.get(t), Some(&want), "key {t}");
    }
    let body: serde_json::Value = serde_json::from_slice(&got[0].data).unwrap();
    assert!(body.is_object());
}

#[tokio::test]
#[ignore = "requires docker"]
async fn the_default_key_is_the_table_and_primary_key() {
    topic("bypk").await;
    let lookup: sinks::elasticsearch::EsSchemaResolver =
        std::sync::Arc::new(|_t: &str| {
            Ok(Some(sinks::clickhouse::TableColumns {
                columns: vec![],
                primary_key: vec!["id".into()],
            }))
        });
    let s = sink_with("topic: bypk\n", Some(lookup)).await;
    let events: Vec<Event> = (1..=10)
        .map(|i| {
            let mut e = make_test_event(i);
            e.after = Some(fixture::row(json!({"id": 1 + i % 2, "n": i})));
            e
        })
        .collect();
    s.send_batch(&events).await.unwrap();
    let got = receive("bypk", 10).await;
    assert_eq!(got.len(), 10);
    for row in [1i64, 2] {
        let key = format!("testdb.table|{row}");
        let ids: Vec<String> =
            got.iter().filter(|g| g.key == key).map(id_of).collect();
        let want: Vec<String> = events
            .iter()
            .enumerate()
            .filter(|(i, _)| 1 + (*i as i64 + 1) % 2 == row)
            .map(|(_, e)| e.idempotency_key())
            .collect();
        assert_eq!(ids, want, "key {key}");
    }
}

#[tokio::test]
#[ignore = "requires docker"]
async fn a_resent_batch_carries_the_same_event_ids() {
    topic("resend").await;
    let s = sink_with("topic: resend\n", None).await;
    let events: Vec<Event> = (1..=10).map(make_test_event).collect();
    s.send_batch(&events).await.unwrap();
    s.send_batch(&events).await.unwrap();
    let got = receive("resend", 20).await;
    assert_eq!(got.len(), 20);
    let mut count: BTreeMap<String, usize> = BTreeMap::new();
    for g in &got {
        *count.entry(id_of(g)).or_default() += 1;
    }
    let want: BTreeSet<String> =
        events.iter().map(|e| e.idempotency_key()).collect();
    assert_eq!(count.keys().cloned().collect::<BTreeSet<_>>(), want);
    assert!(count.values().all(|n| *n == 2), "{count:?}");
}

#[tokio::test]
#[ignore = "requires docker"]
async fn a_topic_template_publishes_to_each_topic() {
    topic("tt-x").await;
    topic("tt-y").await;
    let s = sink_with("topic: \"tt-${source.table}\"\n", None).await;
    let events: Vec<Event> = (1..=6)
        .map(|i| make_event_for_table(i, if i % 2 == 0 { "x" } else { "y" }))
        .collect();
    s.send_batch(&events).await.unwrap();
    // The second batch reuses the publishers of the first.
    s.send_batch(&events).await.unwrap();
    assert_eq!(receive("tt-x", 6).await.len(), 6);
    assert_eq!(receive("tt-y", 6).await.len(), 6);
}

#[tokio::test]
#[ignore = "requires docker"]
async fn a_missing_topic_stops_the_sink() {
    emulator().await;
    let s = sink_with("topic: absent\nsend_timeout_secs: 5\n", None).await;
    let e = s.send_batch(&[make_test_event(1)]).await.unwrap_err();
    assert!(matches!(e, deltaforge_core::SinkError::Fatal { .. }), "{e}");
}

#[tokio::test]
#[ignore = "requires docker"]
async fn an_oversized_message_is_a_per_event_failure() {
    topic("small").await;
    let s = sink_with("topic: small\nmax_message_bytes: 2000\n", None).await;
    let events = vec![
        make_test_event(1),
        make_large_event(2, 5000),
        make_test_event(3),
    ];
    let r = s.send_batch(&events).await.unwrap();
    let idx: Vec<usize> = r.dlq_failures.iter().map(|(i, _)| *i).collect();
    assert_eq!(idx, [1]);
    assert!(r.dlq_failures[0].1.is_dlq_eligible());
    assert_eq!(receive("small", 2).await.len(), 2);
}
