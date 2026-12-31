//! The SQS sink against MiniStack: a standard queue, a FIFO queue (order
//! per group, the deduplication id), a missing queue, an oversized message
//! and Avro bodies. Credentials come through `*_ref` secret references,
//! resolved as a pipeline resolves them.
//!
//! Run with:
//! ```bash
//! cargo test -p sinks --test sqs_sink_tests -- --include-ignored
//! ```

#[path = "sink_test_common.rs"]
#[allow(dead_code)]
mod sink_test_common;

use std::collections::BTreeMap;
use std::time::Duration;

use aws_sdk_sqs::types::{MessageSystemAttributeName, QueueAttributeName};
use ctor::dtor;
use deltaforge_config::{PipelineSpec, SinkCfg};
use deltaforge_core::{Event, Sink};
use gate_ownership::GateOwned;
use sink_test_common::{
    make_event_for_table, make_large_event, make_test_event,
};
use sinks::sqs::SqsSink;
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage};
use tokio::sync::OnceCell;
use tokio_util::sync::CancellationToken;

/// The test credentials as secret files (MiniStack takes any key); the
/// directory lives for the whole test process.
fn secret_files() -> &'static (tempfile::TempDir, String, String) {
    static FILES: std::sync::OnceLock<(tempfile::TempDir, String, String)> =
        std::sync::OnceLock::new();
    FILES.get_or_init(|| {
        let dir = tempfile::tempdir().unwrap();
        let ak = dir.path().join("ak");
        let sk = dir.path().join("sk");
        std::fs::write(&ak, "test").unwrap();
        std::fs::write(&sk, "test").unwrap();
        let (ak, sk) = (ak.display().to_string(), sk.display().to_string());
        (dir, ak, sk)
    })
}

struct Ministack {
    container: ContainerAsync<GenericImage>,
    endpoint: String,
}

static MINISTACK: OnceCell<Ministack> = OnceCell::const_new();

#[dtor]
fn cleanup() {
    if let Some(m) = MINISTACK.get() {
        std::process::Command::new("docker")
            .args(["rm", "-f", m.container.id()])
            .output()
            .ok();
    }
}

async fn ministack() -> &'static Ministack {
    MINISTACK
        .get_or_init(|| async {
            let container = GenericImage::new(
                "ministackorg/ministack",
                "1.4.9@sha256:9acaad157381441088506b2c2db11e790f84f6b6bd4baa46cf1acebb541c76cd",
            )
            .with_wait_for(WaitFor::seconds(3))
            .with_exposed_port(4566.tcp())
            .gate_owned()
            .start()
            .await
            .expect("start MiniStack");
            let port = container.get_host_port_ipv4(4566).await.unwrap();
            Ministack {
                container,
                endpoint: format!("http://127.0.0.1:{port}"),
            }
        })
        .await
}

/// A client of MiniStack's SQS (for the test's own calls).
async fn client(endpoint: &str) -> aws_sdk_sqs::Client {
    let conf = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .region(aws_config::Region::new("us-east-1"))
        .endpoint_url(endpoint)
        .credentials_provider(aws_credential_types::Credentials::new(
            "test", "test", None, None, "test",
        ))
        .http_client(
            aws_smithy_http_client::Builder::new()
                .tls_provider(aws_smithy_http_client::tls::Provider::Rustls(
                    aws_smithy_http_client::tls::rustls_provider::CryptoMode::Ring,
                ))
                .build_https(),
        )
        .load()
        .await;
    aws_sdk_sqs::Client::new(&conf)
}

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
    )
    .unwrap()
}

/// Up to `n` messages of `queue_url` (with their attributes), within 20 s.
async fn receive(
    c: &aws_sdk_sqs::Client,
    queue_url: &str,
    n: usize,
) -> Vec<aws_sdk_sqs::types::Message> {
    let mut out = Vec::new();
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while out.len() < n && std::time::Instant::now() < deadline {
        let r = c
            .receive_message()
            .queue_url(queue_url)
            .max_number_of_messages(10)
            .wait_time_seconds(1)
            .message_attribute_names("All")
            .message_system_attribute_names(MessageSystemAttributeName::All)
            .send()
            .await
            .unwrap();
        for msg in r.messages() {
            c.delete_message()
                .queue_url(queue_url)
                .receipt_handle(msg.receipt_handle().unwrap())
                .send()
                .await
                .unwrap();
            out.push(msg.clone());
        }
    }
    out
}

fn attr(m: &aws_sdk_sqs::types::Message, k: &str) -> Option<String> {
    m.message_attributes()
        .and_then(|a| a.get(k))
        .and_then(|v| v.string_value())
        .map(str::to_string)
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
