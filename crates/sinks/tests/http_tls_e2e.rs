//! TLS of the HTTP clients (HTTP sink, ClickHouse, Elasticsearch, Schema
//! Registry) against a local HTTPS server: trusted, untrusted and
//! mismatched certificates, client certificates, the process CA file and
//! refused settings. No containers.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use deltaforge_config::{ClickHouseSinkCfg, ElasticsearchSinkCfg, HttpSinkCfg};
use deltaforge_core::encoding::EncodingError;
use deltaforge_core::encoding::avro::SchemaRegistryClient;
use deltaforge_core::{Sink, SinkError};
use df_tls::TlsCfg;
use object_store::ObjectStoreExt as _;
use rcgen::{
    BasicConstraints, Certificate, CertificateParams, DnType, IsCa, KeyPair,
};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use sinks::clickhouse::client::{ChTransport, ClickHouseClient};
use sinks::elasticsearch::client::{
    ElasticsearchClient, EsAuthResolved, EsTransport,
};
use sinks::http::HttpSink;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_util::sync::CancellationToken;

#[allow(dead_code)]
mod sink_test_common;
use sink_test_common::make_test_event;

/// A CA and the files of its certificate.
struct Ca {
    cert: Certificate,
    key: KeyPair,
    pem: String,
    file: String,
}

fn dir() -> std::path::PathBuf {
    let d = std::env::temp_dir()
        .join(format!("df-http-tls-e2e-{}", std::process::id()));
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn write(name: &str, body: &str) -> String {
    let p = dir().join(name);
    std::fs::write(&p, body).unwrap();
    p.display().to_string()
}

fn ca(name: &str) -> Ca {
    let key = KeyPair::generate().unwrap();
    let mut p = CertificateParams::new(Vec::<String>::new()).unwrap();
    p.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    p.distinguished_name.push(DnType::CommonName, name);
    let cert = p.self_signed(&key).unwrap();
    let pem = cert.pem();
    let file = write(&format!("{name}.pem"), &pem);
    Ca {
        cert,
        key,
        pem,
        file,
    }
}

/// A certificate for `names` signed by `ca`: (certificate PEM, key PEM).
fn leaf(ca: &Ca, names: &[&str]) -> (String, String) {
    let key = KeyPair::generate().unwrap();
    let p = CertificateParams::new(
        names.iter().map(|n| n.to_string()).collect::<Vec<_>>(),
    )
    .unwrap();
    (
        p.signed_by(&key, &ca.cert, &ca.key).unwrap().pem(),
        key.serialize_pem(),
    )
}

/// A server that answers every request with `200 {"id":1}`; it counts
/// the requests it reads. With `client_ca`, it requires a client
/// certificate signed by that CA.
async fn serve(
    cert: &str,
    key: &str,
    client_ca: Option<&str>,
) -> (u16, Arc<AtomicUsize>) {
    // ring kept on purpose (rustls 0.23.48+ marks it deprecated).
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let chain = CertificateDer::pem_slice_iter(cert.as_bytes())
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let key = PrivateKeyDer::from_pem_slice(key.as_bytes()).unwrap();
    let builder = rustls::ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .unwrap();
    let builder = match client_ca {
        Some(pem) => {
            let mut roots = rustls::RootCertStore::empty();
            for c in CertificateDer::pem_slice_iter(pem.as_bytes()) {
                roots.add(c.unwrap()).unwrap();
            }
            builder.with_client_cert_verifier(
                rustls::server::WebPkiClientVerifier::builder_with_provider(
                    Arc::new(roots),
                    provider,
                )
                .build()
                .unwrap(),
            )
        }
        None => builder.with_no_client_auth(),
    };
    let config = builder.with_single_cert(chain, key).unwrap();
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let requests = Arc::new(AtomicUsize::new(0));
    let count = requests.clone();
    tokio::spawn(async move {
        loop {
            let Ok((tcp, _)) = listener.accept().await else {
                return;
            };
            let acceptor = acceptor.clone();
            let count = count.clone();
            tokio::spawn(async move {
                let Ok(mut tls) = acceptor.accept(tcp).await else {
                    return;
                };
                let mut buf = Vec::new();
                let mut chunk = [0u8; 4096];
                let body_at = loop {
                    let Ok(n) = tls.read(&mut chunk).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                    if let Some(i) =
                        buf.windows(4).position(|w| w == b"\r\n\r\n")
                    {
                        break i + 4;
                    }
                };
                let head =
                    String::from_utf8_lossy(&buf[..body_at]).to_lowercase();
                let len = head
                    .lines()
                    .find_map(|l| l.strip_prefix("content-length:"))
                    .and_then(|v| v.trim().parse::<usize>().ok())
                    .unwrap_or(0);
                while buf.len() < body_at + len {
                    let Ok(n) = tls.read(&mut chunk).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                }
                count.fetch_add(1, Ordering::SeqCst);
                let body = r#"{"id":1}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\n\
                     etag: \"1\"\r\ncontent-length: {}\r\n\
                     connection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = tls.write_all(resp.as_bytes()).await;
                let _ = tls.shutdown().await;
            });
        }
    });
    (port, requests)
}

fn http_cfg(url: &str, tls: Option<TlsCfg>) -> HttpSinkCfg {
    let mut cfg: HttpSinkCfg = serde_yaml::from_str(&format!(
        "id: tls-http\nurl: {url}\nsend_timeout_secs: 5\nconnect_timeout_secs: 2\n"
    ))
    .unwrap();
    cfg.tls = tls;
    cfg
}

fn sink(url: &str, tls: Option<TlsCfg>) -> anyhow::Result<HttpSink> {
    HttpSink::new(
        &http_cfg(url, tls),
        CancellationToken::new(),
        "test",
        None,
        &sinks::ResolvedSinkCreds::default(),
    )
}

fn trust(ca: &Ca) -> Option<TlsCfg> {
    Some(TlsCfg {
        ca_file: Some(ca.file.clone()),
        ..Default::default()
    })
}

/// The send fails at once with a fatal TLS failure, with no retry, and
/// the server reads no request.
async fn stops(sink: &HttpSink, requests: &AtomicUsize, cause: &str) {
    let started = Instant::now();
    let e = sink.send(&make_test_event(1)).await.unwrap_err();
    let SinkError::Fatal { details } = &e else {
        panic!("expected a fatal TLS failure, got {e:?}");
    };
    assert!(details.contains("TLS failure"), "{details}");
    assert!(
        details.to_lowercase().contains(cause),
        "expected {cause:?} in {details}"
    );
    assert!(started.elapsed() < Duration::from_secs(3), "retried");
    assert_eq!(requests.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_trusted_ca_delivers() {
    let ca = ca("trusted-ca");
    let (cert, key) = leaf(&ca, &["127.0.0.1", "localhost"]);
    let (port, requests) = serve(&cert, &key, None).await;
    let s = sink(&format!("https://127.0.0.1:{port}/e"), trust(&ca)).unwrap();
    s.send(&make_test_event(1)).await.unwrap();
    assert_eq!(requests.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn an_untrusted_certificate_stops_the_sink() {
    let other = ca("untrusted-ca");
    let (cert, key) = leaf(&other, &["127.0.0.1"]);
    let (port, requests) = serve(&cert, &key, None).await;
    let s = sink(&format!("https://127.0.0.1:{port}/e"), None).unwrap();
    stops(&s, &requests, "unknownissuer").await;
}

#[tokio::test]
async fn a_certificate_for_another_host_stops_the_sink() {
    let ca = ca("name-ca");
    let (cert, key) = leaf(&ca, &["other.example"]);
    let (port, requests) = serve(&cert, &key, None).await;
    let s = sink(&format!("https://127.0.0.1:{port}/e"), trust(&ca)).unwrap();
    stops(&s, &requests, "not valid for name").await;
}

#[tokio::test]
async fn a_client_certificate_delivers_and_its_absence_stops_the_sink() {
    let server_ca = ca("mtls-server-ca");
    let client_ca = ca("mtls-client-ca");
    let (cert, key) = leaf(&server_ca, &["127.0.0.1"]);
    let (port, requests) = serve(&cert, &key, Some(&client_ca.pem)).await;
    let url = format!("https://127.0.0.1:{port}/e");

    let without = sink(&url, trust(&server_ca)).unwrap();
    stops(&without, &requests, "certificate").await;

    let (ccert, ckey) = leaf(&client_ca, &["deltaforge"]);
    let tls = TlsCfg {
        ca_file: Some(server_ca.file.clone()),
        cert_file: Some(write("client.pem", &ccert)),
        key_file: Some(write("client.key", &ckey)),
        ..Default::default()
    };
    sink(&url, Some(tls))
        .unwrap()
        .send(&make_test_event(1))
        .await
        .unwrap();
    assert_eq!(requests.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn insecure_skip_verify_delivers_to_an_untrusted_server() {
    let other = ca("skip-ca");
    let (cert, key) = leaf(&other, &["other.example"]);
    let (port, requests) = serve(&cert, &key, None).await;
    let tls = TlsCfg {
        insecure_skip_verify: true,
        ..Default::default()
    };
    sink(&format!("https://127.0.0.1:{port}/e"), Some(tls))
        .unwrap()
        .send(&make_test_event(1))
        .await
        .unwrap();
    assert_eq!(requests.load(Ordering::SeqCst), 1);
}

/// The only test that sets the process CA file (it is set once per
/// process); every other test uses certificates of other CAs.
#[tokio::test]
async fn the_process_ca_file_is_trusted_without_a_tls_block() {
    let process = ca("process-ca");
    df_tls::set_default_ca_file(&process.file).unwrap();
    let (cert, key) = leaf(&process, &["127.0.0.1"]);
    let (port, requests) = serve(&cert, &key, None).await;
    sink(&format!("https://127.0.0.1:{port}/e"), None)
        .unwrap()
        .send(&make_test_event(1))
        .await
        .unwrap();
    assert_eq!(requests.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_tls_block_with_an_http_url_is_refused() {
    let e = sink("http://127.0.0.1:1/e", trust(&ca("refused-ca")))
        .err()
        .unwrap()
        .to_string();
    assert!(e.contains("does not select TLS"), "{e}");
}

#[tokio::test]
async fn a_missing_ca_file_is_refused_at_startup() {
    let tls = TlsCfg {
        ca_file: Some("/nonexistent/ca.pem".into()),
        ..Default::default()
    };
    let e = sink("https://127.0.0.1:1/e", Some(tls))
        .err()
        .unwrap()
        .to_string();
    assert!(e.contains("/nonexistent/ca.pem"), "{e}");
}

fn clickhouse(url: &str, tls: Option<TlsCfg>) -> ClickHouseClient {
    let mut cfg: ClickHouseSinkCfg = serde_yaml::from_str(&format!(
        "id: tls-ch\nurl: {url}\ndatabase: d\ntable: t\nmode: upsert\n"
    ))
    .unwrap();
    cfg.tls = tls;
    ClickHouseClient::new(&cfg, None, None).unwrap()
}

fn elasticsearch(url: &str, tls: Option<TlsCfg>) -> ElasticsearchClient {
    let mut cfg: ElasticsearchSinkCfg =
        serde_yaml::from_str(&format!("id: tls-es\nurl: {url}\nindex: i\n"))
            .unwrap();
    cfg.tls = tls;
    ElasticsearchClient::new(&cfg, EsAuthResolved::None).unwrap()
}

#[tokio::test]
async fn clickhouse_and_elasticsearch_use_the_tls_block() {
    let ca = ca("store-ca");
    let (cert, key) = leaf(&ca, &["127.0.0.1"]);
    let (port, requests) = serve(&cert, &key, None).await;
    let url = format!("https://127.0.0.1:{port}");

    clickhouse(&url, trust(&ca))
        .query_text("SELECT 1")
        .await
        .unwrap();
    elasticsearch(&url, trust(&ca)).get_json("/").await.unwrap();
    assert_eq!(requests.load(Ordering::SeqCst), 2);

    for e in [
        clickhouse(&url, None)
            .query_text("SELECT 1")
            .await
            .unwrap_err(),
        elasticsearch(&url, None).get_json("/").await.unwrap_err(),
    ] {
        let SinkError::Fatal { details } = &e else {
            panic!("expected a fatal TLS failure, got {e:?}");
        };
        assert!(details.contains("TLS failure"), "{details}");
    }
    assert_eq!(requests.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn the_schema_registry_uses_its_tls_block() {
    let ca = ca("registry-ca");
    let (cert, key) = leaf(&ca, &["127.0.0.1"]);
    let (port, requests) = serve(&cert, &key, None).await;
    let url = format!("https://127.0.0.1:{port}");
    let schema = r#"{"type":"record","name":"r","fields":[]}"#;

    let tls = trust(&ca).unwrap();
    let ok = SchemaRegistryClient::new(&url, None, None, Some(&tls)).unwrap();
    let (id, _) = ok.register_schema("s-value", schema, None).await.unwrap();
    assert_eq!(id, 1);
    assert_eq!(requests.load(Ordering::SeqCst), 1);

    let refused = SchemaRegistryClient::new(&url, None, None, None).unwrap();
    let e = refused
        .register_schema("s-value", schema, None)
        .await
        .err()
        .unwrap();
    assert!(
        matches!(&e, EncodingError::SchemaRegistry(m) if m.contains("TLS failure")),
        "{e:?}"
    );
    // A TLS failure stops the sink.
    assert!(matches!(e.into_sink_error(), SinkError::Fatal { .. }));
    assert_eq!(requests.load(Ordering::SeqCst), 1);
}

// --- S3 ---------------------------------------------------------------------

fn s3_params(port: u16, tls: Option<TlsCfg>) -> sinks::s3::ObjectStoreParams {
    let mut p = sinks::s3::ObjectStoreParams::s3_compatible(
        "bucket",
        format!("https://localhost:{port}"),
        "key",
        "secret",
    );
    p.tls = tls;
    p
}

async fn s3_put(
    params: &sinks::s3::ObjectStoreParams,
) -> object_store::Result<object_store::PutResult> {
    let store = sinks::s3::build_object_store(params).expect("store");
    store
        .put(&object_store::path::Path::from("t/a.json"), "x".into())
        .await
}

#[tokio::test]
async fn s3_a_trusted_ca_puts_an_object() {
    let ca = ca("s3-ca");
    let (cert, key) = leaf(&ca, &["localhost"]);
    let (port, requests) = serve(&cert, &key, None).await;
    s3_put(&s3_params(port, trust(&ca))).await.expect("put");
    assert_eq!(requests.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn s3_an_untrusted_certificate_fails_at_once_and_is_recorded() {
    let ca = ca("s3-untrusted-ca");
    let (cert, key) = leaf(&ca, &["localhost"]);
    let (port, requests) = serve(&cert, &key, None).await;
    let params = s3_params(port, None);
    let started = Instant::now();
    s3_put(&params).await.expect_err("an untrusted server");
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "retried for {:?}",
        started.elapsed()
    );
    assert_eq!(requests.load(Ordering::SeqCst), 0);
    let why = params.tls_watch.failure().expect("a recorded TLS failure");
    assert!(why.to_lowercase().contains("unknownissuer"), "{why}");
}

#[tokio::test]
async fn s3_a_client_certificate_puts_and_its_absence_fails() {
    let ca = ca("s3-mtls-ca");
    let (cert, key) = leaf(&ca, &["localhost"]);
    let (client, client_key) = leaf(&ca, &["df-client"]);
    let (port, _) = serve(&cert, &key, Some(&ca.pem)).await;
    let with_cert = TlsCfg {
        ca_file: Some(ca.file.clone()),
        cert_file: Some(write("s3-client.pem", &client)),
        key_file: Some(write("s3-client.key", &client_key)),
        ..TlsCfg::default()
    };
    s3_put(&s3_params(port, Some(with_cert)))
        .await
        .expect("put");
    let params = s3_params(port, trust(&ca));
    s3_put(&params).await.expect_err("no client certificate");
    assert!(params.tls_watch.failure().is_some());
}

#[test]
fn s3_a_tls_block_with_an_http_endpoint_is_refused() {
    let ca = ca("s3-http-ca");
    let mut params = s3_params(1, trust(&ca));
    params.endpoint = Some("http://localhost:1".into());
    let err = sinks::s3::build_object_store(&params).expect_err("refused");
    assert!(err.to_string().contains("does not select TLS"), "{err:#}");
}

#[test]
fn s3_a_missing_ca_file_is_refused_at_startup() {
    let params = s3_params(
        1,
        Some(TlsCfg {
            ca_file: Some("/nonexistent/s3-ca.pem".into()),
            ..TlsCfg::default()
        }),
    );
    let err = sinks::s3::build_object_store(&params).expect_err("refused");
    assert!(
        format!("{err:#}").contains("/nonexistent/s3-ca.pem"),
        "{err:#}"
    );
}

#[tokio::test]
async fn s3_a_durable_startup_read_names_the_tls_failure() {
    let ca = ca("s3-durable-ca");
    let (cert, key) = leaf(&ca, &["localhost"]);
    let (port, _) = serve(&cert, &key, None).await;
    let cfg: deltaforge_config::S3SinkCfg = serde_yaml::from_str(&format!(
        "id: s3-tls\nbucket: bucket\nendpoint: https://localhost:{port}\n\
         region: us-east-1\naccess_key_id: key\nsecret_access_key: secret\n"
    ))
    .unwrap();
    let err = sinks::s3::durable_state(
        &cfg,
        &sinks::ResolvedSinkCreds::default(),
        "p",
    )
    .await
    .expect_err("an untrusted server");
    let text = format!("{err:#}");
    assert!(text.contains("s3 TLS failure"), "{text}");
    assert!(text.to_lowercase().contains("unknownissuer"), "{text}");
}

// The connection check of `deltaforge preflight` (`sinks::preflight`).

use deltaforge_config::SinkCfg;
use df_tls::probe::Failure;
use sinks::preflight::{EndpointCheck, check_sink};

async fn check(cfg: SinkCfg) -> Vec<EndpointCheck> {
    check_sink(&cfg, &sinks::ResolvedSinkCreds::default()).await
}

#[tokio::test]
async fn preflight_reports_the_tls_version_and_writes_nothing() {
    let ca = ca("check-ca");
    let (cert, key) = leaf(&ca, &["127.0.0.1"]);
    let (port, requests) = serve(&cert, &key, None).await;
    let url = format!("https://127.0.0.1:{port}/e");
    let checks = check(SinkCfg::Http(http_cfg(&url, trust(&ca)))).await;
    assert_eq!(checks.len(), 1);
    let c = &checks[0];
    assert!(c.ok(), "{c:?}");
    assert_eq!(c.component, "sink tls-http");
    assert_eq!(c.endpoint, format!("127.0.0.1:{port}"));
    assert_eq!(c.transport.as_deref(), Some("TLSv1_3"));
    assert!(c.peer_not_after.is_some());
    assert!(c.warnings.is_empty(), "{:?}", c.warnings);
    assert_eq!(requests.load(Ordering::SeqCst), 0, "a request was sent");
}

#[tokio::test]
async fn preflight_classes_the_tls_failures() {
    let ca = ca("check-fail-ca");
    let (cert, key) = leaf(&ca, &["other.example"]);
    let (port, _) = serve(&cert, &key, None).await;
    let url = format!("https://127.0.0.1:{port}/e");
    let failure = |c: Vec<EndpointCheck>| c[0].failure;
    assert_eq!(
        failure(check(SinkCfg::Http(http_cfg(&url, None))).await),
        Some(Failure::UntrustedCa)
    );
    assert_eq!(
        failure(check(SinkCfg::Http(http_cfg(&url, trust(&ca)))).await),
        Some(Failure::HostName)
    );
    let skip = TlsCfg {
        insecure_skip_verify: true,
        ..Default::default()
    };
    let c = check(SinkCfg::Http(http_cfg(&url, Some(skip)))).await;
    assert_eq!(
        c[0].transport.as_deref(),
        Some("TLSv1_3 (certificate not verified)")
    );
}

#[tokio::test]
async fn preflight_finds_a_missing_client_certificate() {
    let server_ca = ca("check-mtls-server-ca");
    let client_ca = ca("check-mtls-client-ca");
    let (cert, key) = leaf(&server_ca, &["127.0.0.1"]);
    let (port, _) = serve(&cert, &key, Some(&client_ca.pem)).await;
    let url = format!("https://127.0.0.1:{port}/e");
    let c = check(SinkCfg::Http(http_cfg(&url, trust(&server_ca)))).await;
    assert_eq!(c[0].failure, Some(Failure::ClientCertificate), "{c:?}");

    let (ccert, ckey) = leaf(&client_ca, &["deltaforge"]);
    let tls = TlsCfg {
        ca_file: Some(server_ca.file.clone()),
        cert_file: Some(write("check-client.pem", &ccert)),
        key_file: Some(write("check-client.key", &ckey)),
        ..Default::default()
    };
    let c = check(SinkCfg::Http(http_cfg(&url, Some(tls)))).await;
    assert!(c[0].ok(), "{c:?}");
    assert!(c[0].client_not_after.is_some());
}

#[tokio::test]
async fn preflight_checks_plaintext_and_the_schema_registry() {
    let ca = ca("check-sr-ca");
    let (cert, key) = leaf(&ca, &["127.0.0.1"]);
    let (sr_port, _) = serve(&cert, &key, None).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let plain = listener.local_addr().unwrap().port();
    let mut cfg: HttpSinkCfg = serde_yaml::from_str(&format!(
        "id: sr-http\nurl: http://127.0.0.1:{plain}/e\n\
         encoding:\n  type: avro\n  schema_registry_url: https://127.0.0.1:{sr_port}\n  \
         schema_registry_tls:\n    ca_file: {}\n",
        ca.file
    ))
    .unwrap();
    cfg.tls = None;
    let c = check(SinkCfg::Http(cfg)).await;
    assert_eq!(c.len(), 2, "{c:?}");
    assert_eq!(c[0].transport.as_deref(), Some("plaintext"));
    assert_eq!(c[1].component, "sink sr-http schema registry");
    assert_eq!(c[1].transport.as_deref(), Some("TLSv1_3"), "{c:?}");

    drop(listener);
    let c = check(SinkCfg::Http(http_cfg(
        &format!("http://127.0.0.1:{plain}/e"),
        None,
    )))
    .await;
    assert_eq!(c[0].failure, Some(Failure::Unreachable), "{c:?}");
}

/// A replaced client certificate file is used by new connections after the
/// next check (every 30 s), without a restart: here the new certificate is
/// of a CA the server does not trust, so the server now refuses it.
#[tokio::test]
async fn a_replaced_client_certificate_file_is_used_without_a_restart() {
    let server_ca = ca("reload-server-ca");
    let client_ca = ca("reload-client-ca");
    let other_ca = ca("reload-other-ca");
    let (cert, key) = leaf(&server_ca, &["127.0.0.1"]);
    let (port, requests) = serve(&cert, &key, Some(&client_ca.pem)).await;
    let (ccert, ckey) = leaf(&client_ca, &["deltaforge"]);
    let tls = TlsCfg {
        ca_file: Some(server_ca.file.clone()),
        cert_file: Some(write("reload-client.pem", &ccert)),
        key_file: Some(write("reload-client.key", &ckey)),
        ..Default::default()
    };
    let s = sink(&format!("https://127.0.0.1:{port}/e"), Some(tls)).unwrap();
    s.send(&make_test_event(1)).await.unwrap();
    assert_eq!(requests.load(Ordering::SeqCst), 1);

    let (ocert, okey) = leaf(&other_ca, &["deltaforge"]);
    write("reload-client.pem", &ocert);
    write("reload-client.key", &okey);
    tokio::time::sleep(
        df_tls::reload::CLIENT_CHECK_EVERY + Duration::from_secs(1),
    )
    .await;
    let e = s.send(&make_test_event(2)).await.unwrap_err();
    assert!(e.to_string().to_lowercase().contains("unknownca"), "{e}");
    assert_eq!(requests.load(Ordering::SeqCst), 1);
}

/// The S3 store's client uses a replaced client certificate file after the
/// next check (every 30 s), without a new store.
#[tokio::test]
async fn s3_a_replaced_client_certificate_file_is_used_without_a_restart() {
    let server_ca = ca("s3-reload-server-ca");
    let client_ca = ca("s3-reload-client-ca");
    let other_ca = ca("s3-reload-other-ca");
    let (cert, key) = leaf(&server_ca, &["localhost"]);
    let (port, requests) = serve(&cert, &key, Some(&client_ca.pem)).await;
    let (ccert, ckey) = leaf(&client_ca, &["deltaforge"]);
    let tls = TlsCfg {
        ca_file: Some(server_ca.file.clone()),
        cert_file: Some(write("s3-reload-client.pem", &ccert)),
        key_file: Some(write("s3-reload-client.key", &ckey)),
        ..Default::default()
    };
    let store = sinks::s3::build_object_store(&s3_params(port, Some(tls)))
        .expect("store");
    let path = object_store::path::Path::from("t/a.json");
    store.put(&path, "x".into()).await.expect("put");
    assert_eq!(requests.load(Ordering::SeqCst), 1);

    let (ocert, okey) = leaf(&other_ca, &["deltaforge"]);
    write("s3-reload-client.pem", &ocert);
    write("s3-reload-client.key", &okey);
    tokio::time::sleep(
        df_tls::reload::CLIENT_CHECK_EVERY + Duration::from_secs(1),
    )
    .await;
    let e = store.put(&path, "y".into()).await.unwrap_err();
    assert!(
        format!("{e:?}").to_lowercase().contains("unknownca"),
        "{e:?}"
    );
    assert_eq!(requests.load(Ordering::SeqCst), 1);
}
