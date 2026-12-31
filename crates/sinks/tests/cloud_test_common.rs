//! Shared helpers of the cloud sink suites: one MiniStack container per
//! test process, the test credentials as secret files, an SQS client and
//! a receiver.

#![allow(dead_code)]

use std::time::Duration;

use aws_sdk_sqs::types::MessageSystemAttributeName;
use ctor::dtor;
use gate_ownership::GateOwned;
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage};
use tokio::sync::OnceCell;

/// The test credentials as secret files (MiniStack takes any key); the
/// directory lives for the whole test process.
pub fn secret_files() -> &'static (tempfile::TempDir, String, String) {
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

pub struct Ministack {
    container: ContainerAsync<GenericImage>,
    pub endpoint: String,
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

pub async fn ministack() -> &'static Ministack {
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
pub async fn sqs_client(endpoint: &str) -> aws_sdk_sqs::Client {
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

/// Up to `n` messages of `queue_url` (with their attributes), within 20 s.
pub async fn receive(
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

pub fn attr(m: &aws_sdk_sqs::types::Message, k: &str) -> Option<String> {
    m.message_attributes()
        .and_then(|a| a.get(k))
        .and_then(|v| v.string_value())
        .map(str::to_string)
}

/// An SDK configuration for MiniStack (for the test's own clients).
pub async fn sdk(endpoint: &str) -> aws_config::SdkConfig {
    aws_config::defaults(aws_config::BehaviorVersion::latest())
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
        .await
}

/// A client of MiniStack's Kinesis (for the test's own calls).
pub async fn kinesis_client(endpoint: &str) -> aws_sdk_kinesis::Client {
    aws_sdk_kinesis::Client::new(&sdk(endpoint).await)
}

/// Create stream `name` with `shards` shards and wait until it is active.
pub async fn create_stream(
    c: &aws_sdk_kinesis::Client,
    name: &str,
    shards: i32,
) {
    c.create_stream()
        .stream_name(name)
        .shard_count(shards)
        .send()
        .await
        .unwrap();
    for _ in 0..100 {
        let s = c
            .describe_stream_summary()
            .stream_name(name)
            .send()
            .await
            .unwrap();
        let status = s
            .stream_description_summary()
            .map(|d| d.stream_status().as_str().to_string())
            .unwrap_or_default();
        if status == "ACTIVE" {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("stream {name} is not active");
}

/// Every record of stream `name`, per shard in shard order: (shard id,
/// partition key, data).
pub async fn read_stream(
    c: &aws_sdk_kinesis::Client,
    name: &str,
) -> Vec<(String, String, Vec<u8>)> {
    use aws_sdk_kinesis::types::ShardIteratorType;
    let shards = c.list_shards().stream_name(name).send().await.unwrap();
    let mut out = Vec::new();
    for shard in shards.shards() {
        let id = shard.shard_id().to_string();
        let mut it = c
            .get_shard_iterator()
            .stream_name(name)
            .shard_id(&id)
            .shard_iterator_type(ShardIteratorType::TrimHorizon)
            .send()
            .await
            .unwrap()
            .shard_iterator()
            .map(str::to_string);
        let mut empty = 0;
        while let Some(i) = it {
            let r = c.get_records().shard_iterator(i).send().await.unwrap();
            if r.records().is_empty() {
                empty += 1;
                if empty >= 2 {
                    break;
                }
            }
            for rec in r.records() {
                out.push((
                    id.clone(),
                    rec.partition_key().unwrap_or_default().to_string(),
                    rec.data().as_ref().to_vec(),
                ));
            }
            it = r.next_shard_iterator().map(str::to_string);
        }
    }
    out
}
