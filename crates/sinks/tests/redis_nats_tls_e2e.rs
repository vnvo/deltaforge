//! Redis and NATS sink TLS against real servers.
//!
//! Each server type runs twice:
//! - a TLS server that accepts a client certificate but does not require one;
//! - a TLS server that requires a client certificate (mutual TLS).
//!
//! The server certificates are for `localhost` and `127.0.0.1`. A URL with
//! the host `127.0.0.2` reaches the same server with a name that the
//! certificate does not hold.
//!
//! Run with:
//! ```bash
//! cargo test -p sinks --test redis_nats_tls_e2e -- --include-ignored --test-threads=1
//! ```

use std::time::{Duration, Instant};

use ctor::dtor;
use deltaforge_config::{EncodingCfg, EnvelopeCfg, NatsSinkCfg, RedisSinkCfg};
use deltaforge_core::{Sink, SinkError};
use df_tls::TlsCfg;
use gate_ownership::GateOwned;
use sinks::nats::NatsSink;
use sinks::redis::RedisSink;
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

/// A TLS failure must stop the sink at once, not after the connect retries.
const STOP_WITHIN: Duration = Duration::from_secs(25);

const SUBJECT: &str = "df.tls.events";
const STREAM: &str = "DF_TLS";

struct Pki {
    ca_file: String,
    client_cert_file: String,
    client_key_file: String,
    ca_pem: String,
    server_pem: String,
    server_key: String,
}

static PKI: std::sync::OnceLock<Pki> = std::sync::OnceLock::new();

fn pki() -> &'static Pki {
    PKI.get_or_init(|| {
        use rcgen::{
            BasicConstraints, CertificateParams, DnType, IsCa, KeyPair,
        };
        let mut p = CertificateParams::new(Vec::<String>::new()).unwrap();
        p.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        p.distinguished_name
            .push(DnType::CommonName, "df redis-nats test CA");
        let ca_key = KeyPair::generate().unwrap();
        let ca = p.self_signed(&ca_key).unwrap();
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
        let (client, client_key) = leaf(&["df-client"]);

        let dir = std::env::temp_dir()
            .join(format!("df-redis-nats-test-tls-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let write = |name: &str, body: &str| {
            let path = dir.join(name);
            std::fs::write(&path, body).unwrap();
            path.display().to_string()
        };
        Pki {
            ca_file: write("ca.pem", &ca.pem()),
            client_cert_file: write("client.pem", &client),
            client_key_file: write("client.key", &client_key),
            ca_pem: ca.pem(),
            server_pem: server,
            server_key,
        }
    })
}

fn with_tls_files(
    img: GenericImage,
) -> testcontainers::ContainerRequest<GenericImage> {
    let pki = pki();
    img.with_copy_to("/tls/ca.pem", pki.ca_pem.clone().into_bytes())
        .with_copy_to("/tls/server.pem", pki.server_pem.clone().into_bytes())
        .with_copy_to("/tls/server.key", pki.server_key.clone().into_bytes())
}

static REDIS: OnceCell<ContainerAsync<GenericImage>> = OnceCell::const_new();
static REDIS_MTLS: OnceCell<ContainerAsync<GenericImage>> =
    OnceCell::const_new();
static NATS: OnceCell<ContainerAsync<GenericImage>> = OnceCell::const_new();
static NATS_MTLS: OnceCell<ContainerAsync<GenericImage>> =
    OnceCell::const_new();

#[dtor]
fn cleanup() {
    for c in [&REDIS, &REDIS_MTLS, &NATS, &NATS_MTLS] {
        if let Some(c) = c.get() {
            std::process::Command::new("docker")
                .args(["rm", "-f", "-v", c.id()])
                .output()
                .ok();
        }
    }
}

async fn redis_server(mtls: bool) -> u16 {
    let cell = if mtls { &REDIS_MTLS } else { &REDIS };
    let c = cell
        .get_or_init(|| async move {
            let auth = if mtls { "yes" } else { "optional" };
            let img = GenericImage::new("redis", "7-alpine")
                .with_exposed_port(6380.tcp())
                .with_wait_for(WaitFor::message_on_stdout(
                    "Ready to accept connections tls",
                ));
            with_tls_files(img)
                .with_cmd(
                    [
                        "redis-server",
                        "--port",
                        "0",
                        "--tls-port",
                        "6380",
                        "--tls-cert-file",
                        "/tls/server.pem",
                        "--tls-key-file",
                        "/tls/server.key",
                        "--tls-ca-cert-file",
                        "/tls/ca.pem",
                        "--tls-auth-clients",
                        auth,
                    ]
                    .map(String::from),
                )
                .gate_owned()
                .start()
                .await
                .expect("start redis")
        })
        .await;
    c.get_host_port_ipv4(6380).await.expect("redis port")
}

async fn nats_server(mtls: bool) -> u16 {
    let cell = if mtls { &NATS_MTLS } else { &NATS };
    let c = cell
        .get_or_init(|| async move {
            let conf = format!(
                "port: 4222\n\
                 jetstream {{ store_dir: \"/tmp/js\" }}\n\
                 tls {{\n  cert_file: \"/tls/server.pem\"\n  \
                 key_file: \"/tls/server.key\"\n  ca_file: \"/tls/ca.pem\"\n  \
                 verify: {mtls}\n  timeout: 5\n}}\n"
            );
            let img = GenericImage::new("nats", "2.10-alpine")
                .with_exposed_port(4222.tcp())
                .with_wait_for(WaitFor::message_on_stderr("Server is ready"));
            with_tls_files(img)
                .with_copy_to("/tls/nats.conf", conf.into_bytes())
                .with_cmd(["-c", "/tls/nats.conf"].map(String::from))
                .gate_owned()
                .start()
                .await
                .expect("start nats")
        })
        .await;
    let port = c.get_host_port_ipv4(4222).await.expect("nats port");
    ensure_stream(port, mtls).await;
    port
}

/// The JetStream stream that the sink publishes into, made by a test
/// client that trusts the test CA.
async fn ensure_stream(port: u16, mtls: bool) {
    df_tls::install_default_provider();
    let pki = pki();
    let mut opts = async_nats::ConnectOptions::new()
        .require_tls(true)
        .add_root_certificates(pki.ca_file.clone().into());
    if mtls {
        opts = opts.add_client_certificate(
            pki.client_cert_file.clone().into(),
            pki.client_key_file.clone().into(),
        );
    }
    let client = opts
        .connect(format!("tls://localhost:{port}"))
        .await
        .expect("admin connect");
    async_nats::jetstream::new(client)
        .get_or_create_stream(async_nats::jetstream::stream::Config {
            name: STREAM.into(),
            subjects: vec![SUBJECT.into()],
            ..Default::default()
        })
        .await
        .expect("stream");
}

fn trusted() -> TlsCfg {
    TlsCfg {
        ca_file: Some(pki().ca_file.clone()),
        ..TlsCfg::default()
    }
}

fn with_client_cert() -> TlsCfg {
    let pki = pki();
    TlsCfg {
        ca_file: Some(pki.ca_file.clone()),
        cert_file: Some(pki.client_cert_file.clone()),
        key_file: Some(pki.client_key_file.clone()),
        ..TlsCfg::default()
    }
}

fn skip_verify() -> TlsCfg {
    TlsCfg {
        insecure_skip_verify: true,
        ..TlsCfg::default()
    }
}

fn redis_sink(uri: &str, tls: Option<TlsCfg>) -> anyhow::Result<RedisSink> {
    RedisSink::new(
        &redis_cfg(uri, tls),
        CancellationToken::new(),
        "tls-e2e",
        None,
        &sinks::ResolvedSinkCreds::default(),
    )
}

fn redis_cfg(uri: &str, tls: Option<TlsCfg>) -> RedisSinkCfg {
    RedisSinkCfg {
        tls,
        json_wide_integers: Default::default(),
        id: "redis-tls".into(),
        uri: uri.into(),
        uri_secret: None,
        credentials: None,
        stream: "df-tls".into(),
        key: None,
        envelope: EnvelopeCfg::Native,
        encoding: EncodingCfg::Json,
        required: Some(true),
        send_timeout_secs: Some(5),
        batch_timeout_secs: Some(30),
        connect_timeout_secs: Some(10),
        filter: None,
    }
}

fn nats_sink(url: &str, tls: Option<TlsCfg>) -> anyhow::Result<NatsSink> {
    NatsSink::new(
        &nats_cfg(url, tls),
        CancellationToken::new(),
        "tls-e2e",
        None,
        &sinks::ResolvedSinkCreds::default(),
    )
}

fn nats_cfg(url: &str, tls: Option<TlsCfg>) -> NatsSinkCfg {
    NatsSinkCfg {
        tls,
        json_wide_integers: Default::default(),
        id: "nats-tls".into(),
        url: url.into(),
        subject: SUBJECT.into(),
        key: None,
        envelope: EnvelopeCfg::Native,
        encoding: EncodingCfg::Json,
        stream: None,
        required: Some(true),
        send_timeout_secs: Some(5),
        batch_timeout_secs: Some(30),
        connect_timeout_secs: Some(10),
        credentials_file: None,
        username: None,
        password: None,
        token: None,
        username_ref: None,
        password_ref: None,
        token_ref: None,
        filter: None,
    }
}

async fn delivers(sink: &dyn Sink) {
    let result = sink
        .send_batch(&[make_test_event(1), make_test_event(2)])
        .await
        .expect("the batch is delivered");
    assert!(result.dlq_failures.is_empty(), "{result:?}");
}

/// The sink stops at once with a fatal error that names the cause.
async fn stops(sink: &dyn Sink, cause: &str) {
    let started = Instant::now();
    let err = sink
        .send_batch(&[make_test_event(1)])
        .await
        .expect_err("the batch must fail");
    let elapsed = started.elapsed();
    let text = err.to_string();
    assert!(matches!(err, SinkError::Fatal { .. }), "not fatal: {text}");
    assert!(text.contains("TLS failure"), "no TLS failure in: {text}");
    assert!(
        text.to_lowercase().contains(cause),
        "no {cause:?} in: {text}"
    );
    assert!(elapsed < STOP_WITHIN, "stopped after {elapsed:?}");
}

fn refused(result: anyhow::Result<impl Sized>, why: &str) {
    let Err(e) = result else {
        panic!("the sink must be refused ({why})");
    };
    let text = format!("{e:#}");
    assert!(text.contains(why), "no {why:?} in: {text}");
}

// --- Redis ------------------------------------------------------------------

#[tokio::test]
#[ignore = "requires docker"]
async fn redis_with_the_trusted_ca_delivers() {
    init_test_tracing();
    let port = redis_server(false).await;
    let sink =
        redis_sink(&format!("rediss://localhost:{port}"), Some(trusted()))
            .unwrap();
    delivers(&sink).await;
}

#[tokio::test]
#[ignore = "requires docker"]
async fn redis_an_untrusted_certificate_stops_the_sink() {
    init_test_tracing();
    let port = redis_server(false).await;
    let sink = redis_sink(&format!("rediss://localhost:{port}"), None).unwrap();
    stops(&sink, "unknownissuer").await;
}

#[tokio::test]
#[ignore = "requires docker"]
async fn redis_a_certificate_for_another_host_stops_the_sink() {
    init_test_tracing();
    let port = redis_server(false).await;
    let sink =
        redis_sink(&format!("rediss://127.0.0.2:{port}"), Some(trusted()))
            .unwrap();
    stops(&sink, "not valid for name").await;
}

#[tokio::test]
#[ignore = "requires docker"]
async fn redis_a_client_certificate_delivers_and_its_absence_stops_the_sink() {
    init_test_tracing();
    let port = redis_server(true).await;
    let url = format!("rediss://localhost:{port}");
    delivers(&redis_sink(&url, Some(with_client_cert())).unwrap()).await;
    stops(&redis_sink(&url, Some(trusted())).unwrap(), "certificate").await;
}

#[tokio::test]
#[ignore = "requires docker"]
async fn redis_insecure_skip_verify_delivers_to_an_untrusted_server() {
    init_test_tracing();
    let port = redis_server(false).await;
    let sink =
        redis_sink(&format!("rediss://127.0.0.2:{port}"), Some(skip_verify()))
            .unwrap();
    delivers(&sink).await;
}

#[test]
fn redis_a_tls_block_with_a_plaintext_url_is_refused() {
    refused(
        redis_sink("redis://localhost:6379", Some(trusted())),
        "does not select TLS",
    );
}

#[test]
fn redis_the_insecure_url_fragment_is_refused() {
    refused(
        redis_sink("rediss://localhost:6380/#insecure", None),
        "tls.insecure_skip_verify",
    );
}

#[test]
fn redis_a_missing_ca_file_is_refused_at_startup() {
    let tls = TlsCfg {
        ca_file: Some("/nonexistent/ca.pem".into()),
        ..TlsCfg::default()
    };
    refused(
        redis_sink("rediss://localhost:6380", Some(tls)),
        "/nonexistent/ca.pem",
    );
}

// --- NATS -------------------------------------------------------------------

#[tokio::test]
#[ignore = "requires docker"]
async fn nats_with_the_trusted_ca_delivers() {
    init_test_tracing();
    let port = nats_server(false).await;
    let sink =
        nats_sink(&format!("tls://localhost:{port}"), Some(trusted())).unwrap();
    delivers(&sink).await;
}

#[tokio::test]
#[ignore = "requires docker"]
async fn nats_an_untrusted_certificate_stops_the_sink() {
    init_test_tracing();
    let port = nats_server(false).await;
    let sink = nats_sink(&format!("tls://localhost:{port}"), None).unwrap();
    stops(&sink, "unknownissuer").await;
}

#[tokio::test]
#[ignore = "requires docker"]
async fn nats_a_certificate_for_another_host_stops_the_sink() {
    init_test_tracing();
    let port = nats_server(false).await;
    let sink =
        nats_sink(&format!("tls://127.0.0.2:{port}"), Some(trusted())).unwrap();
    stops(&sink, "not valid for name").await;
}

#[tokio::test]
#[ignore = "requires docker"]
async fn nats_a_client_certificate_delivers_and_its_absence_stops_the_sink() {
    init_test_tracing();
    let port = nats_server(true).await;
    let url = format!("tls://localhost:{port}");
    delivers(&nats_sink(&url, Some(with_client_cert())).unwrap()).await;
    stops(&nats_sink(&url, Some(trusted())).unwrap(), "certificate").await;
}

#[tokio::test]
#[ignore = "requires docker"]
async fn nats_insecure_skip_verify_delivers_to_an_untrusted_server() {
    init_test_tracing();
    let port = nats_server(false).await;
    let sink =
        nats_sink(&format!("tls://127.0.0.2:{port}"), Some(skip_verify()))
            .unwrap();
    delivers(&sink).await;
}

#[test]
fn nats_a_tls_block_with_a_plaintext_url_is_refused() {
    refused(
        nats_sink("nats://localhost:4222", Some(trusted())),
        "does not select TLS",
    );
}

#[test]
fn nats_a_url_list_with_tls_and_plaintext_is_refused() {
    refused(
        nats_sink("tls://a.example:4222,nats://b.example:4222", None),
        "every URL",
    );
}

#[test]
fn nats_a_missing_ca_file_is_refused_at_startup() {
    let tls = TlsCfg {
        ca_file: Some("/nonexistent/ca.pem".into()),
        ..TlsCfg::default()
    };
    refused(
        nats_sink("tls://localhost:4222", Some(tls)),
        "/nonexistent/ca.pem",
    );
}

/// The connection check of `deltaforge preflight` (`sinks::preflight`):
/// the handshake with each sink's own TLS configuration (NATS after its
/// plaintext INFO line), the client certificate's refusal found.
#[tokio::test]
#[ignore = "requires docker"]
async fn preflight_reaches_redis_and_nats_over_tls() {
    use deltaforge_config::SinkCfg;
    use df_tls::probe::Failure;
    init_test_tracing();
    let check = |c: SinkCfg| async move {
        sinks::preflight::check_sink(&c, &sinks::ResolvedSinkCreds::default())
            .await
            .remove(0)
    };
    let redis = redis_server(false).await;
    let ok = check(SinkCfg::Redis(redis_cfg(
        &format!("rediss://localhost:{redis}"),
        Some(trusted()),
    )))
    .await;
    assert!(ok.ok(), "{ok:?}");
    assert_eq!(ok.transport.as_deref(), Some("TLSv1_3"));
    let untrusted = check(SinkCfg::Redis(redis_cfg(
        &format!("rediss://localhost:{redis}"),
        None,
    )))
    .await;
    assert_eq!(
        untrusted.failure,
        Some(Failure::UntrustedCa),
        "{untrusted:?}"
    );

    let redis_mtls = redis_server(true).await;
    let refused = check(SinkCfg::Redis(redis_cfg(
        &format!("rediss://localhost:{redis_mtls}"),
        Some(trusted()),
    )))
    .await;
    assert_eq!(
        refused.failure,
        Some(Failure::ClientCertificate),
        "{refused:?}"
    );

    let nats = nats_server(false).await;
    let ok = check(SinkCfg::Nats(nats_cfg(
        &format!("tls://localhost:{nats}"),
        Some(trusted()),
    )))
    .await;
    assert!(ok.ok(), "{ok:?}");
    assert!(
        ok.transport
            .as_deref()
            .unwrap_or_default()
            .starts_with("TLSv1_")
    );
    let nats_mtls = nats_server(true).await;
    let refused = check(SinkCfg::Nats(nats_cfg(
        &format!("tls://localhost:{nats_mtls}"),
        Some(trusted()),
    )))
    .await;
    assert_eq!(
        refused.failure,
        Some(Failure::ClientCertificate),
        "{refused:?}"
    );
    let mtls = check(SinkCfg::Nats(nats_cfg(
        &format!("tls://localhost:{nats_mtls}"),
        Some(with_client_cert()),
    )))
    .await;
    assert!(mtls.ok(), "{mtls:?}");
    assert!(mtls.client_not_after.is_some());
}

/// A replaced client certificate file is used after the next check (every
/// 30 s), without a restart: the sink makes a new NATS client, and the
/// server refuses the new certificate, which its CA did not sign.
#[tokio::test]
#[ignore = "requires docker"]
async fn nats_uses_a_replaced_client_certificate_without_a_restart() {
    init_test_tracing();
    let port = nats_server(true).await;
    let p = pki();
    let dir = std::env::temp_dir()
        .join(format!("df-nats-reload-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let cert = dir.join("client.pem").display().to_string();
    let key = dir.join("client.key").display().to_string();
    std::fs::copy(&p.client_cert_file, &cert).unwrap();
    std::fs::copy(&p.client_key_file, &key).unwrap();
    let tls = TlsCfg {
        ca_file: Some(p.ca_file.clone()),
        cert_file: Some(cert.clone()),
        key_file: Some(key.clone()),
        ..TlsCfg::default()
    };
    ensure_stream(port, true).await;
    let sink =
        nats_sink(&format!("tls://localhost:{port}"), Some(tls)).unwrap();
    delivers(&sink).await;

    let other_key = rcgen::KeyPair::generate().unwrap();
    let other = rcgen::CertificateParams::new(vec!["df-client".to_string()])
        .unwrap()
        .self_signed(&other_key)
        .unwrap();
    std::fs::write(&cert, other.pem()).unwrap();
    std::fs::write(&key, other_key.serialize_pem()).unwrap();
    tokio::time::sleep(
        df_tls::reload::CLIENT_CHECK_EVERY + Duration::from_secs(1),
    )
    .await;
    let err = sink
        .send_batch(&[make_test_event(3)])
        .await
        .expect_err("the server refuses the new certificate");
    assert!(err.to_string().to_lowercase().contains("tls"), "{err}");
    let _ = std::fs::remove_dir_all(dir);
}
