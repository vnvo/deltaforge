//! Kafka sink TLS and SASL against a real broker (apache/kafka, KRaft).
//!
//! The broker has these client listeners:
//! - `SSL` (19393): a server certificate for `localhost` and `127.0.0.1`.
//! - `SASL_SSL` (19394): SCRAM-SHA-512 and OAUTHBEARER (unsecured tokens).
//! - `BADNAME` (19395): TLS with a certificate for another host name.
//! - `MTLS` (19396): TLS that requires a client certificate.
//!
//! Run with:
//! ```bash
//! cargo test -p sinks --test kafka_tls_e2e -- --include-ignored --test-threads=1
//! ```

use std::collections::HashMap;
use std::time::{Duration, Instant};

use ctor::dtor;
use deltaforge_config::{EncodingCfg, EnvelopeCfg, KafkaSinkCfg};
use deltaforge_core::Sink;
use gate_ownership::GateOwned;
use sinks::kafka::KafkaSink;
use testcontainers::{
    ContainerAsync, GenericImage, ImageExt,
    core::{IntoContainerPort, WaitFor},
    runners::AsyncRunner,
};
use tokio::sync::OnceCell;
use tokio_util::sync::CancellationToken;

#[allow(dead_code)]
mod sink_test_common;
use sink_test_common::{init_test_tracing, make_test_event};

const SSL_PORT: u16 = 19393;
const SASL_SSL_PORT: u16 = 19394;
const BADNAME_PORT: u16 = 19395;
const MTLS_PORT: u16 = 19396;

/// A security failure must stop the sink well before the producer's
/// message timeout (60 s).
const STOP_WITHIN: Duration = Duration::from_secs(25);

const SCRAM_USER: &str = "df";
const SCRAM_PASSWORD: &str = "df-secret";

/// Certificates of one test run: a trusted CA, an unrelated CA, and the
/// files that the broker and the clients use.
struct Pki {
    ca_file: String,
    other_ca_file: String,
    client_cert_file: String,
    client_key_file: String,
    ca_pem: String,
    /// Private key and certificate, the broker's PEM keystore format.
    server_keystore: String,
    badname_keystore: String,
}

static PKI: std::sync::OnceLock<Pki> = std::sync::OnceLock::new();

fn pki() -> &'static Pki {
    PKI.get_or_init(|| {
        use rcgen::{
            BasicConstraints, CertificateParams, DnType, IsCa, KeyPair,
        };
        let new_ca = |name: &str| {
            let mut p = CertificateParams::new(Vec::<String>::new()).unwrap();
            p.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
            p.distinguished_name.push(DnType::CommonName, name);
            let key = KeyPair::generate().unwrap();
            let cert = p.self_signed(&key).unwrap();
            (cert, key)
        };
        let (ca, ca_key) = new_ca("df kafka test CA");
        let (other, _) = new_ca("df kafka other CA");
        let leaf = |names: &[&str]| {
            let mut p = CertificateParams::new(
                names.iter().map(|n| n.to_string()).collect::<Vec<_>>(),
            )
            .unwrap();
            p.distinguished_name.push(DnType::CommonName, names[0]);
            let key = KeyPair::generate().unwrap();
            let cert = p.signed_by(&key, &ca, &ca_key).unwrap();
            (cert.pem(), key.serialize_pem())
        };
        let (server, server_key) = leaf(&["localhost", "127.0.0.1"]);
        let (badname, badname_key) = leaf(&["wrong.invalid"]);
        let (client, client_key) = leaf(&["df-client"]);

        let dir = std::env::temp_dir()
            .join(format!("df-kafka-test-tls-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let write = |name: &str, body: &str| {
            let path = dir.join(name);
            std::fs::write(&path, body).unwrap();
            path.display().to_string()
        };
        Pki {
            ca_file: write("ca.pem", &ca.pem()),
            other_ca_file: write("other-ca.pem", &other.pem()),
            client_cert_file: write("client.pem", &client),
            client_key_file: write("client.key", &client_key),
            ca_pem: ca.pem(),
            server_keystore: format!("{server_key}{server}"),
            badname_keystore: format!("{badname_key}{badname}"),
        }
    })
}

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

fn server_properties() -> String {
    format!(
        "process.roles=broker,controller
node.id=1
controller.quorum.voters=1@localhost:19397
listeners=INTERNAL://:19398,CONTROLLER://:19397,SSL://:{SSL_PORT},SASL_SSL://:{SASL_SSL_PORT},BADNAME://:{BADNAME_PORT},MTLS://:{MTLS_PORT}
advertised.listeners=INTERNAL://localhost:19398,SSL://localhost:{SSL_PORT},SASL_SSL://localhost:{SASL_SSL_PORT},BADNAME://localhost:{BADNAME_PORT},MTLS://localhost:{MTLS_PORT}
listener.security.protocol.map=INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT,SSL:SSL,SASL_SSL:SASL_SSL,BADNAME:SSL,MTLS:SSL
inter.broker.listener.name=INTERNAL
controller.listener.names=CONTROLLER
log.dirs=/tmp/kraft-logs
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
auto.create.topics.enable=true
ssl.keystore.type=PEM
ssl.keystore.location=/tls/server.pem
listener.name.badname.ssl.keystore.type=PEM
listener.name.badname.ssl.keystore.location=/tls/badname.pem
listener.name.mtls.ssl.client.auth=required
listener.name.mtls.ssl.truststore.type=PEM
listener.name.mtls.ssl.truststore.location=/tls/ca.pem
sasl.enabled.mechanisms=SCRAM-SHA-512,OAUTHBEARER
listener.name.sasl_ssl.scram-sha-512.sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required;
listener.name.sasl_ssl.oauthbearer.sasl.jaas.config=org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required unsecuredLoginStringClaim_sub=\"broker\";
"
    )
}

async fn kafka() {
    KAFKA
        .get_or_init(|| async {
            let pki = pki();
            let start = format!(
                "/opt/kafka/bin/kafka-storage.sh format -t MkU3OEVBNTcwNTJENDM2Qg \
                 -c /tls/server.properties \
                 --add-scram 'SCRAM-SHA-512=[name={SCRAM_USER},password={SCRAM_PASSWORD}]' \
                 && exec /opt/kafka/bin/kafka-server-start.sh /tls/server.properties"
            );
            let mut img = GenericImage::new("apache/kafka", "3.9.1")
                .with_wait_for(WaitFor::message_on_stdout("Kafka Server started"))
                .with_entrypoint("bash")
                .with_cmd(vec!["-c".to_string(), start])
                .with_copy_to(
                    "/tls/server.properties",
                    server_properties().into_bytes(),
                )
                .with_copy_to(
                    "/tls/server.pem",
                    pki.server_keystore.clone().into_bytes(),
                )
                .with_copy_to(
                    "/tls/badname.pem",
                    pki.badname_keystore.clone().into_bytes(),
                )
                .with_copy_to("/tls/ca.pem", pki.ca_pem.clone().into_bytes());
            for port in [SSL_PORT, SASL_SSL_PORT, BADNAME_PORT, MTLS_PORT] {
                img = img.with_mapped_port(port, port.tcp());
            }
            img.gate_owned().start().await.expect("start kafka")
        })
        .await;
}

fn sink(
    port: u16,
    conf: &[(&str, &str)],
    exactly_once: bool,
) -> anyhow::Result<KafkaSink> {
    KafkaSink::new(
        &cfg(port, conf, exactly_once),
        CancellationToken::new(),
        "tls-e2e",
        None,
        &sinks::ResolvedSinkCreds::default(),
    )
}

fn cfg(port: u16, conf: &[(&str, &str)], exactly_once: bool) -> KafkaSinkCfg {
    KafkaSinkCfg {
        encode_workers: None,
        json_wide_integers: Default::default(),
        id: "tls".into(),
        brokers: format!("localhost:{port}"),
        topic: "tls_e2e".into(),
        key: None,
        envelope: EnvelopeCfg::Native,
        encoding: EncodingCfg::Json,
        required: Some(true),
        exactly_once: exactly_once.then_some(true),
        progress_topic: None,
        transaction_timeout_ms: None,
        send_timeout_secs: Some(30),
        client_conf: conf
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect::<HashMap<_, _>>(),
        secret_refs: Default::default(),
        filter: None,
    }
}

async fn delivers(port: u16, conf: &[(&str, &str)]) {
    init_test_tracing();
    kafka().await;
    let sink = sink(port, conf, false).expect("sink");
    let result = sink
        .send_batch(&[make_test_event(1), make_test_event(2)])
        .await
        .expect("the batch is delivered");
    assert!(result.dlq_failures.is_empty(), "{result:?}");
}

/// The sink stops with a classified error (`kind`) that holds the cause,
/// before the message timeout.
async fn stops(port: u16, conf: &[(&str, &str)], kind: &str, cause: &str) {
    init_test_tracing();
    kafka().await;
    let sink = sink(port, conf, false).expect("sink");
    let started = Instant::now();
    let err = sink
        .send_batch(&[make_test_event(1)])
        .await
        .expect_err("the batch must fail");
    let elapsed = started.elapsed();
    let text = err.to_string();
    assert!(
        matches!(err, deltaforge_core::SinkError::Fatal { .. }),
        "not fatal: {text}"
    );
    assert!(text.contains(kind), "no {kind:?} in: {text}");
    assert!(
        text.to_lowercase().contains(cause),
        "no {cause:?} in: {text}"
    );
    assert!(elapsed < STOP_WITHIN, "stopped after {elapsed:?}");
}

#[tokio::test]
#[ignore = "requires docker"]
async fn tls_with_the_trusted_ca_delivers() {
    // No security.protocol: TLS is the default.
    delivers(SSL_PORT, &[("ssl.ca.location", &pki().ca_file)]).await;
}

#[tokio::test]
#[ignore = "requires docker"]
async fn an_untrusted_server_certificate_stops_the_sink() {
    stops(
        SSL_PORT,
        &[("ssl.ca.location", &pki().other_ca_file)],
        "TLS",
        "certificate verify failed",
    )
    .await;
}

/// Without a CA setting, only the system's trusted CAs apply: a private
/// CA is refused.
#[tokio::test]
#[ignore = "requires docker"]
async fn system_roots_refuse_a_private_ca() {
    stops(SSL_PORT, &[], "TLS", "certificate verify failed").await;
}

#[tokio::test]
#[ignore = "requires docker"]
async fn a_server_certificate_for_another_host_stops_the_sink() {
    stops(
        BADNAME_PORT,
        &[("ssl.ca.location", &pki().ca_file)],
        "TLS",
        "certificate verify failed",
    )
    .await;
    // The control: the same certificate chain is trusted, so only the host
    // name check refused it.
    delivers(
        BADNAME_PORT,
        &[
            ("ssl.ca.location", &pki().ca_file),
            ("ssl.endpoint.identification.algorithm", "none"),
        ],
    )
    .await;
}

#[tokio::test]
#[ignore = "requires docker"]
async fn a_client_certificate_delivers() {
    let p = pki();
    delivers(
        MTLS_PORT,
        &[
            ("ssl.ca.location", &p.ca_file),
            ("ssl.certificate.location", &p.client_cert_file),
            ("ssl.key.location", &p.client_key_file),
        ],
    )
    .await;
}

#[tokio::test]
#[ignore = "requires docker"]
async fn scram_over_tls_delivers() {
    delivers(
        SASL_SSL_PORT,
        &[
            ("security.protocol", "SASL_SSL"),
            ("sasl.mechanism", "SCRAM-SHA-512"),
            ("sasl.username", SCRAM_USER),
            ("sasl.password", SCRAM_PASSWORD),
            ("ssl.ca.location", &pki().ca_file),
        ],
    )
    .await;
}

#[tokio::test]
#[ignore = "requires docker"]
async fn a_wrong_scram_password_stops_the_sink() {
    stops(
        SASL_SSL_PORT,
        &[
            ("security.protocol", "SASL_SSL"),
            ("sasl.mechanism", "SCRAM-SHA-512"),
            ("sasl.username", SCRAM_USER),
            ("sasl.password", "wrong"),
            ("ssl.ca.location", &pki().ca_file),
        ],
        "authentication",
        "authentication",
    )
    .await;
}

#[tokio::test]
#[ignore = "requires docker"]
async fn oauthbearer_over_tls_delivers() {
    delivers(
        SASL_SSL_PORT,
        &[
            ("security.protocol", "SASL_SSL"),
            ("sasl.mechanism", "OAUTHBEARER"),
            ("enable.sasl.oauthbearer.unsecure.jwt", "true"),
            ("sasl.oauthbearer.config", "principal=df"),
            ("ssl.ca.location", &pki().ca_file),
        ],
    )
    .await;
}

/// An exactly-once sink fails at its start (`init_transactions`) with the
/// TLS cause, and does not try again.
#[tokio::test]
#[ignore = "requires docker"]
async fn an_exactly_once_sink_with_an_untrusted_certificate_fails_to_start() {
    init_test_tracing();
    kafka().await;
    let err = match sink(
        SSL_PORT,
        &[("ssl.ca.location", &pki().other_ca_file)],
        true,
    ) {
        Ok(_) => panic!("the sink must not start"),
        Err(e) => format!("{e:#}"),
    };
    assert!(err.contains("TLS"), "{err}");
    assert!(err.contains("certificate verify failed"), "{err}");
}

/// The connection check of `deltaforge preflight`: a metadata request with
/// the producer's connection settings, its failures by class.
#[tokio::test]
#[ignore = "requires docker"]
async fn preflight_checks_the_brokers_with_the_producer_settings() {
    use df_tls::probe::Failure;
    init_test_tracing();
    kafka().await;
    let p = pki();
    let check = |port, conf: &[(&str, &str)]| {
        let c = deltaforge_config::SinkCfg::Kafka(cfg(port, conf, false));
        async move {
            sinks::preflight::check_sink(
                &c,
                &sinks::ResolvedSinkCreds::default(),
            )
            .await
            .remove(0)
        }
    };
    let ok = check(SSL_PORT, &[("ssl.ca.location", &p.ca_file)]).await;
    assert!(ok.ok(), "{ok:?}");
    assert_eq!(ok.transport.as_deref(), Some("1 brokers"));

    let untrusted =
        check(SSL_PORT, &[("ssl.ca.location", &p.other_ca_file)]).await;
    assert_eq!(untrusted.failure, Some(Failure::Handshake), "{untrusted:?}");
    assert!(
        untrusted
            .error
            .as_deref()
            .unwrap_or_default()
            .contains("certificate verify failed"),
        "{untrusted:?}"
    );

    let refused = check(
        SASL_SSL_PORT,
        &[
            ("security.protocol", "SASL_SSL"),
            ("sasl.mechanism", "SCRAM-SHA-512"),
            ("sasl.username", SCRAM_USER),
            ("sasl.password", "wrong"),
            ("ssl.ca.location", &p.ca_file),
        ],
    )
    .await;
    assert_eq!(
        refused.failure,
        Some(Failure::Authentication),
        "{refused:?}"
    );

    let mtls = check(
        MTLS_PORT,
        &[
            ("ssl.ca.location", &p.ca_file),
            ("ssl.certificate.location", &p.client_cert_file),
            ("ssl.key.location", &p.client_key_file),
        ],
    )
    .await;
    assert!(mtls.ok(), "{mtls:?}");
    assert!(mtls.client_not_after.is_some());
}

/// A copy of the trusted CA file that one test replaces.
fn own_ca_file(name: &str) -> String {
    let path = std::path::Path::new(&pki().ca_file)
        .with_file_name(format!("{name}-ca.pem"));
    std::fs::copy(&pki().ca_file, &path).unwrap();
    path.display().to_string()
}

/// More than one check interval of the certificate files.
const AFTER_A_CHECK: Duration = Duration::from_secs(31);

/// A replaced CA file is used by the next batch, with no restart: the
/// producer is made again and the broker's certificate is refused.
async fn a_replaced_ca_file_is_used(exactly_once: bool) {
    init_test_tracing();
    kafka().await;
    let ca = own_ca_file(if exactly_once { "eos" } else { "alo" });
    let sink = sink(SSL_PORT, &[("ssl.ca.location", &ca)], exactly_once)
        .expect("sink");
    sink.send_batch(&[make_test_event(1)])
        .await
        .expect("the first batch is delivered");
    std::fs::copy(&pki().other_ca_file, &ca).unwrap();
    tokio::time::sleep(AFTER_A_CHECK).await;
    let err = sink
        .send_batch(&[make_test_event(2)])
        .await
        .expect_err("the new CA file refuses the broker");
    let text = err.to_string();
    assert!(
        matches!(err, deltaforge_core::SinkError::Fatal { .. }),
        "not fatal: {text}"
    );
    assert!(text.contains("certificate verify failed"), "{text}");
}

#[tokio::test]
#[ignore = "requires docker"]
async fn a_replaced_ca_file_is_used_without_a_restart() {
    a_replaced_ca_file_is_used(false).await;
}

#[tokio::test]
#[ignore = "requires docker"]
async fn an_exactly_once_sink_uses_a_replaced_ca_file_without_a_restart() {
    a_replaced_ca_file_is_used(true).await;
}

/// A replaced file that librdkafka cannot read leaves the current producer
/// in use.
#[tokio::test]
#[ignore = "requires docker"]
async fn an_unreadable_replaced_ca_file_keeps_the_current_producer() {
    init_test_tracing();
    kafka().await;
    let ca = own_ca_file("garbage");
    let sink =
        sink(SSL_PORT, &[("ssl.ca.location", &ca)], false).expect("sink");
    sink.send_batch(&[make_test_event(1)])
        .await
        .expect("the first batch is delivered");
    std::fs::write(&ca, "not a certificate\n").unwrap();
    tokio::time::sleep(AFTER_A_CHECK).await;
    sink.send_batch(&[make_test_event(2)])
        .await
        .expect("the current producer delivers");
}

/// A certificate file that changes while a split transaction is open does
/// not end it: the exactly-once sink makes its new producer only after the
/// split commits (a new producer would abort the open Kafka transaction).
#[tokio::test]
#[ignore = "requires docker"]
async fn a_certificate_change_during_a_split_waits_for_its_commit() {
    use deltaforge_core::{CheckpointMeta, Piece, SinkBatchContext};
    init_test_tracing();
    kafka().await;
    let ca = own_ca_file("split");
    let mut sink =
        sink(SSL_PORT, &[("ssl.ca.location", &ca)], true).expect("sink");
    sink.start_exactly_once(std::sync::Arc::new(Seq))
        .await
        .expect("start");
    let piece = |index: u32, last: bool| SinkBatchContext {
        checkpoint: CheckpointMeta::from_slice(if last {
            b"cp-1"
        } else {
            b""
        }),
        durable_watermark: last.then(|| b"1".to_vec()),
        batch_id: None,
        piece: Some(Piece {
            tx_id: "tx-1".into(),
            index,
            last,
        }),
        job: None,
    };
    sink.send_batch_with_context(&[make_test_event(1)], &piece(0, false))
        .await
        .expect("piece 0");
    // The same certificate, written again: a change the watch sees.
    let body = std::fs::read(&ca).unwrap();
    std::fs::write(&ca, &body).unwrap();
    tokio::time::sleep(AFTER_A_CHECK).await;
    sink.send_batch_with_context(&[make_test_event(2)], &piece(1, false))
        .await
        .expect("piece 1 in the same Kafka transaction");
    sink.send_batch_with_context(&[make_test_event(3)], &piece(2, true))
        .await
        .expect("the split commits");
}

/// Orders decimal positions.
struct Seq;

impl deltaforge_core::CheckpointComparator for Seq {
    fn order(
        &self,
        proposed: &[u8],
        reference: &[u8],
    ) -> deltaforge_core::CheckpointOrder {
        let n =
            |b: &[u8]| std::str::from_utf8(b).unwrap().parse::<u64>().unwrap();
        match n(proposed).cmp(&n(reference)) {
            std::cmp::Ordering::Less => {
                deltaforge_core::CheckpointOrder::Before
            }
            std::cmp::Ordering::Equal => {
                deltaforge_core::CheckpointOrder::Equal
            }
            std::cmp::Ordering::Greater => {
                deltaforge_core::CheckpointOrder::After
            }
        }
    }
}
