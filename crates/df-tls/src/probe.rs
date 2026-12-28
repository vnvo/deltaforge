//! The connection check of `deltaforge preflight`: connect to an endpoint
//! and do the TLS handshake with the client configuration the component
//! uses in production, then report the TLS version, the expiry of the
//! certificates, or the failure by class. Nothing is sent after the
//! handshake.

use std::io;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, ServerName};
use rustls::{AlertDescription, CertificateError, ClientConfig};
use serde::Serialize;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

use crate::Error;

/// How long one connect, prelude or handshake may take.
pub const PROBE_TIMEOUT: Duration = Duration::from_secs(10);

/// How long the check waits after the handshake for the server to refuse
/// the client certificate (TLS 1.3 sends that refusal after the client
/// has finished its handshake).
pub const REFUSAL_WAIT: Duration = Duration::from_secs(1);

/// A certificate that expires within this time gives a warning.
pub const EXPIRY_WARNING: Duration = Duration::from_secs(14 * 24 * 3600);

/// What the server sends before the TLS handshake.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Prelude {
    /// Nothing: TLS from the first byte (HTTPS, Redis).
    None,
    /// One plaintext `INFO` line, then TLS (NATS). A server that sends
    /// nothing first (TLS first) is handshaken directly.
    NatsInfo,
}

/// Why a check failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Failure {
    /// The host name did not resolve or the TCP connect failed.
    Unreachable,
    /// No answer in time.
    Timeout,
    /// The server's certificate chain does not end at a trusted CA.
    UntrustedCa,
    /// The server's certificate is not for this host name.
    HostName,
    /// The server's certificate (or one in its chain) has expired.
    Expired,
    /// The server's certificate is not valid yet.
    NotYetValid,
    /// The server refused the client certificate, or asked for one that
    /// was not given.
    ClientCertificate,
    /// Another TLS failure (protocol, cipher, a revoked certificate).
    Handshake,
    /// The server refused the credentials (Kafka SASL).
    Authentication,
    /// The client configuration could not be built (a bad file).
    Config,
}

impl Failure {
    /// The class of a rustls error.
    pub fn of(e: &rustls::Error) -> Self {
        use AlertDescription as A;
        use CertificateError as C;
        use rustls::Error::{AlertReceived, InvalidCertificate};
        match e {
            InvalidCertificate(
                C::UnknownIssuer
                | C::BadSignature
                | C::UnhandledCriticalExtension,
            ) => Self::UntrustedCa,
            InvalidCertificate(
                C::NotValidForName | C::NotValidForNameContext { .. },
            ) => Self::HostName,
            InvalidCertificate(C::Expired | C::ExpiredContext { .. }) => {
                Self::Expired
            }
            InvalidCertificate(
                C::NotValidYet | C::NotValidYetContext { .. },
            ) => Self::NotYetValid,
            AlertReceived(
                A::BadCertificate
                | A::CertificateRequired
                | A::CertificateUnknown
                | A::CertificateExpired
                | A::CertificateRevoked
                | A::UnsupportedCertificate
                | A::UnknownCA
                | A::AccessDenied,
            ) => Self::ClientCertificate,
            _ => Self::Handshake,
        }
    }
}

/// A failed check: its class and the error text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProbeError {
    pub failure: Failure,
    pub detail: String,
}

impl std::fmt::Display for ProbeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.detail)
    }
}

impl ProbeError {
    pub fn new(failure: Failure, detail: impl Into<String>) -> Self {
        Self {
            failure,
            detail: detail.into(),
        }
    }

    /// The class of an I/O error of the handshake: the rustls error it
    /// holds, else a handshake failure.
    fn of_io(e: &io::Error) -> Self {
        let tls = e
            .get_ref()
            .and_then(|inner| inner.downcast_ref::<rustls::Error>());
        match tls {
            Some(t) => Self::new(Failure::of(t), t.to_string()),
            None => Self::new(Failure::Handshake, e.to_string()),
        }
    }
}

/// The result of a successful handshake.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Handshake {
    /// For example `TLSv1_3`.
    pub version: String,
    /// The notAfter of the certificate the server presented, as a Unix
    /// time in seconds.
    pub peer_not_after: Option<i64>,
}

/// Connect to `host:port` and do the TLS handshake with `config`.
/// `host` names the server for the certificate check (a name or an IP
/// address, IPv6 with or without brackets).
pub async fn handshake(
    host: &str,
    port: u16,
    config: ClientConfig,
    prelude: Prelude,
) -> Result<Handshake, ProbeError> {
    let host = host.trim_start_matches('[').trim_end_matches(']');
    let name = ServerName::try_from(host.to_string()).map_err(|e| {
        ProbeError::new(Failure::Config, format!("server name {host}: {e}"))
    })?;
    let connector = TlsConnector::from(Arc::new(config));
    let mut tcp = connect(host, port).await?;
    if prelude == Prelude::NatsInfo && !read_nats_info(&mut tcp).await? {
        // No INFO line: a server that wants TLS first.
        tcp = connect(host, port).await?;
    }
    let mut tls = timed(connector.connect(name, tcp))
        .await?
        .map_err(|e| ProbeError::of_io(&e))?;
    let (_, session) = tls.get_ref();
    let version = session
        .protocol_version()
        .map(|v| format!("{v:?}"))
        .unwrap_or_default();
    let peer_not_after = session
        .peer_certificates()
        .and_then(|chain| chain.first())
        .map(|leaf| not_after(leaf.as_ref()))
        .transpose()
        .map_err(|e| {
            ProbeError::new(
                Failure::Handshake,
                format!("peer certificate: {e}"),
            )
        })?;
    // A refusal of the client certificate comes after the client's
    // handshake in TLS 1.3: wait a moment for it. Data or silence means
    // the server accepted the connection.
    let mut byte = [0u8; 1];
    if let Ok(Err(e)) =
        tokio::time::timeout(REFUSAL_WAIT, tls.read(&mut byte)).await
    {
        return Err(ProbeError::of_io(&e));
    }
    Ok(Handshake {
        version,
        peer_not_after,
    })
}

/// Connect to `host:port` (TCP only), for a plaintext endpoint.
pub async fn tcp(host: &str, port: u16) -> Result<(), ProbeError> {
    connect(host.trim_start_matches('[').trim_end_matches(']'), port)
        .await
        .map(drop)
}

async fn connect(host: &str, port: u16) -> Result<TcpStream, ProbeError> {
    timed(TcpStream::connect((host, port))).await?.map_err(|e| {
        ProbeError::new(
            Failure::Unreachable,
            format!("connect {host}:{port}: {e}"),
        )
    })
}

async fn timed<T>(
    f: impl std::future::Future<Output = T>,
) -> Result<T, ProbeError> {
    tokio::time::timeout(PROBE_TIMEOUT, f).await.map_err(|_| {
        ProbeError::new(
            Failure::Timeout,
            format!("no answer in {} s", PROBE_TIMEOUT.as_secs()),
        )
    })
}

/// Read the NATS `INFO` line. `false` when the server sends nothing in
/// [`REFUSAL_WAIT`] (TLS first).
async fn read_nats_info(tcp: &mut TcpStream) -> Result<bool, ProbeError> {
    let mut reader = BufReader::new(tcp).take(64 * 1024);
    let mut line = Vec::new();
    match tokio::time::timeout(
        REFUSAL_WAIT,
        reader.read_until(b'\n', &mut line),
    )
    .await
    {
        Err(_) => Ok(false),
        Ok(Err(e)) => Err(ProbeError::new(
            Failure::Unreachable,
            format!("read the NATS INFO line: {e}"),
        )),
        Ok(Ok(_)) if line.starts_with(b"INFO ") && line.ends_with(b"\n") => {
            // A buffered byte after the line would belong to the TLS
            // stream; the server sends nothing more before the client.
            Ok(true)
        }
        Ok(Ok(_)) => Err(ProbeError::new(
            Failure::Handshake,
            "the server did not send a NATS INFO line",
        )),
    }
}

/// The notAfter of a DER certificate, as a Unix time in seconds.
pub fn not_after(der: &[u8]) -> Result<i64, Error> {
    let (_, cert) = x509_parser::parse_x509_certificate(der)
        .map_err(|e| format!("parse the certificate: {e}"))?;
    Ok(cert.validity().not_after.timestamp())
}

/// The notAfter of the first certificate in the PEM file `path` (the
/// leaf of a client certificate chain), as a Unix time in seconds.
pub fn file_not_after(path: &str) -> Result<i64, Error> {
    let first = CertificateDer::pem_file_iter(path)
        .map_err(|e| format!("{path}: {e}"))?
        .next()
        .ok_or_else(|| format!("{path}: no certificate"))?
        .map_err(|e| format!("{path}: {e}"))?;
    not_after(first.as_ref()).map_err(|e| format!("{path}: {e}").into())
}

/// A warning when `not_after` (Unix seconds) is within [`EXPIRY_WARNING`]
/// of `now`, or past.
pub fn expiry_warning(
    what: &str,
    not_after: i64,
    now: SystemTime,
) -> Option<String> {
    let now = now
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs() as i64);
    let left = not_after - now;
    if left < 0 {
        Some(format!("{what} expired {} days ago", (-left) / 86_400))
    } else if left < EXPIRY_WARNING.as_secs() as i64 {
        Some(format!("{what} expires in {} days", left / 86_400))
    } else {
        None
    }
}

/// `host` and `port` of `url`, the port from the scheme when the URL has
/// none.
pub fn host_port(url: &str) -> Result<(String, u16), Error> {
    let parsed = url::Url::parse(url).map_err(|e| format!("URL {url}: {e}"))?;
    let host = parsed
        .host_str()
        .ok_or_else(|| format!("URL {url}: no host"))?
        .to_string();
    let port = parsed
        .port_or_known_default()
        .or(match parsed.scheme() {
            "rediss" | "redis" | "valkeys" | "valkey" => Some(6379),
            "tls" | "nats" => Some(4222),
            _ => None,
        })
        .ok_or_else(|| format!("URL {url}: no port"))?;
    Ok((host, port))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn certificate_errors_have_their_class() {
        let cert = |c| rustls::Error::InvalidCertificate(c);
        assert_eq!(
            Failure::of(&cert(CertificateError::UnknownIssuer)),
            Failure::UntrustedCa
        );
        assert_eq!(
            Failure::of(&cert(CertificateError::NotValidForName)),
            Failure::HostName
        );
        assert_eq!(
            Failure::of(&cert(CertificateError::Expired)),
            Failure::Expired
        );
        assert_eq!(
            Failure::of(&cert(CertificateError::NotValidYet)),
            Failure::NotYetValid
        );
        assert_eq!(
            Failure::of(&rustls::Error::AlertReceived(
                AlertDescription::CertificateRequired
            )),
            Failure::ClientCertificate
        );
        assert_eq!(
            Failure::of(&rustls::Error::AlertReceived(
                AlertDescription::ProtocolVersion
            )),
            Failure::Handshake
        );
    }

    #[test]
    fn an_expiry_close_or_past_is_a_warning() {
        let now = UNIX_EPOCH + Duration::from_secs(1_000_000_000);
        let t = 1_000_000_000i64;
        assert_eq!(expiry_warning("c", t + 30 * 86_400, now), None);
        assert_eq!(
            expiry_warning("c", t + 13 * 86_400, now).as_deref(),
            Some("c expires in 13 days")
        );
        assert_eq!(
            expiry_warning("c", t - 2 * 86_400, now).as_deref(),
            Some("c expired 2 days ago")
        );
    }

    #[test]
    fn urls_give_host_and_port() {
        assert_eq!(
            host_port("https://ch:8443/x").unwrap(),
            ("ch".to_string(), 8443)
        );
        assert_eq!(host_port("https://es").unwrap(), ("es".to_string(), 443));
        assert_eq!(
            host_port("rediss://:pw@r").unwrap(),
            ("r".to_string(), 6379)
        );
        assert_eq!(host_port("tls://n").unwrap(), ("n".to_string(), 4222));
        assert_eq!(
            host_port("https://[::1]:9200").unwrap(),
            ("[::1]".to_string(), 9200)
        );
    }

    // In-process TLS servers with a test CA.
    use rcgen::{
        BasicConstraints, Certificate, CertificateParams, IsCa, KeyPair,
    };
    use rustls::pki_types::PrivateKeyDer;
    use rustls::server::WebPkiClientVerifier;
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;

    struct Ca {
        cert: Certificate,
        key: KeyPair,
    }

    fn ca() -> Ca {
        ca_until(4096)
    }

    fn ca_until(year: i32) -> Ca {
        let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
        params.not_after = rcgen::date_time_ymd(year, 1, 1);
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let key = KeyPair::generate().unwrap();
        let cert = params.self_signed(&key).unwrap();
        Ca { cert, key }
    }

    /// A leaf for `name` signed by `ca`, valid until `until` (a year).
    fn leaf(
        ca: &Ca,
        name: &str,
        until: i32,
    ) -> (CertificateDer<'static>, KeyPair) {
        let (cert, key) = leaf_cert(ca, name, until);
        (cert.der().clone(), key)
    }

    fn leaf_cert(ca: &Ca, name: &str, until: i32) -> (Certificate, KeyPair) {
        let mut params =
            CertificateParams::new(vec![name.to_string()]).unwrap();
        params.not_before = rcgen::date_time_ymd(2000, 1, 1);
        params.not_after = rcgen::date_time_ymd(until, 1, 1);
        let key = KeyPair::generate().unwrap();
        let cert = params.signed_by(&key, &ca.cert, &ca.key).unwrap();
        (cert, key)
    }

    /// A PEM file with a name of its own. Tests run in parallel: the clock
    /// alone can give two files the same name (one test then reads the
    /// other's CA), so a counter makes each name unique in the process.
    fn pem_file(tag: &str, pem: &str) -> String {
        static NEXT: std::sync::atomic::AtomicU64 =
            std::sync::atomic::AtomicU64::new(0);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "df-tls-probe-{}-{tag}-{n}-{}.pem",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::write(&path, pem).unwrap();
        path.display().to_string()
    }

    /// Serve TLS on a local port: `client_ca` asks for a client
    /// certificate of that CA; `nats` sends an INFO line first.
    async fn serve(
        cert: CertificateDer<'static>,
        key: &KeyPair,
        client_ca: Option<&Ca>,
        nats: bool,
    ) -> u16 {
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let builder =
            rustls::ServerConfig::builder_with_provider(Arc::clone(&provider))
                .with_safe_default_protocol_versions()
                .unwrap();
        let builder = match client_ca {
            Some(ca) => {
                let mut roots = rustls::RootCertStore::empty();
                roots.add(ca.cert.der().clone()).unwrap();
                builder.with_client_cert_verifier(
                    WebPkiClientVerifier::builder_with_provider(
                        Arc::new(roots),
                        provider,
                    )
                    .build()
                    .unwrap(),
                )
            }
            None => builder.with_no_client_auth(),
        };
        let config = builder
            .with_single_cert(
                vec![cert],
                PrivateKeyDer::Pkcs8(key.serialize_der().into()),
            )
            .unwrap();
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((mut tcp, _)) = listener.accept().await {
                let acceptor = acceptor.clone();
                tokio::spawn(async move {
                    if nats {
                        let _ = tcp.write_all(b"INFO {}\r\n").await;
                    }
                    if let Ok(mut tls) = acceptor.accept(tcp).await {
                        let mut buf = [0u8; 64];
                        let _ = tls.read(&mut buf).await;
                    }
                });
            }
        });
        port
    }

    fn client(ca: &Ca, cert_key: Option<(&str, &str)>) -> ClientConfig {
        let roots = pem_file("ca", &ca.cert.pem());
        crate::client_config_for(&crate::ClientTls {
            verify: crate::Verify::Full,
            root_cert: Some(&roots),
            cert: cert_key.map(|c| c.0),
            key: cert_key.map(|c| c.1),
        })
        .unwrap()
    }

    #[test]
    fn pem_files_never_share_a_name() {
        let names: std::collections::HashSet<String> = (0..1000)
            .map(|_| pem_file("ca", "x"))
            .inspect(|p| {
                let _ = std::fs::remove_file(p);
            })
            .collect();
        assert_eq!(names.len(), 1000);
    }

    #[tokio::test]
    async fn a_trusted_server_reports_its_version_and_expiry() {
        let ca = ca();
        let (cert, key) = leaf(&ca, "localhost", 2100);
        let port = serve(cert, &key, None, false).await;
        let h = handshake("localhost", port, client(&ca, None), Prelude::None)
            .await
            .unwrap();
        assert_eq!(h.version, "TLSv1_3");
        assert_eq!(h.peer_not_after, Some(4_102_444_800)); // 2100-01-01
    }

    #[tokio::test]
    async fn failures_have_their_class() {
        let ca = ca();
        let (cert, key) = leaf(&ca, "localhost", 2100);
        let port = serve(cert, &key, None, false).await;
        let other = self::ca();
        let fail = |r: Result<Handshake, ProbeError>| r.unwrap_err().failure;
        assert_eq!(
            fail(
                handshake(
                    "localhost",
                    port,
                    client(&other, None),
                    Prelude::None
                )
                .await
            ),
            Failure::UntrustedCa
        );
        assert_eq!(
            fail(
                handshake("127.0.0.1", port, client(&ca, None), Prelude::None)
                    .await
            ),
            Failure::HostName
        );
        let (old, old_key) = leaf(&ca, "localhost", 2001);
        let old_port = serve(old, &old_key, None, false).await;
        assert_eq!(
            fail(
                handshake(
                    "localhost",
                    old_port,
                    client(&ca, None),
                    Prelude::None
                )
                .await
            ),
            Failure::Expired
        );
        let closed = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let closed_port = closed.local_addr().unwrap().port();
        drop(closed);
        assert_eq!(
            fail(
                handshake(
                    "localhost",
                    closed_port,
                    client(&ca, None),
                    Prelude::None
                )
                .await
            ),
            Failure::Unreachable
        );
    }

    #[tokio::test]
    async fn a_server_that_wants_a_client_certificate_refuses_none() {
        let ca = ca();
        let (cert, key) = leaf(&ca, "localhost", 2100);
        let port = serve(cert, &key, Some(&ca), false).await;
        let r = handshake("localhost", port, client(&ca, None), Prelude::None)
            .await;
        assert_eq!(r.unwrap_err().failure, Failure::ClientCertificate);

        // With a client certificate of that CA it is accepted.
        let (c, k) = leaf_cert(&ca, "client", 2100);
        let cert_file = pem_file("client-cert", &c.pem());
        let key_file = pem_file("client-key", &k.serialize_pem());
        handshake(
            "localhost",
            port,
            client(&ca, Some((&cert_file, &key_file))),
            Prelude::None,
        )
        .await
        .unwrap();
        assert_eq!(file_not_after(&cert_file).unwrap(), 4_102_444_800);
    }

    #[tokio::test]
    async fn a_nats_server_sends_info_before_tls() {
        let ca = ca();
        let (cert, key) = leaf(&ca, "localhost", 2100);
        let port = serve(cert, &key, None, true).await;
        handshake("localhost", port, client(&ca, None), Prelude::NatsInfo)
            .await
            .unwrap();
        // A TLS-first server is handshaken directly.
        let (cert, key) = leaf(&ca, "localhost", 2100);
        let first = serve(cert, &key, None, false).await;
        handshake("localhost", first, client(&ca, None), Prelude::NatsInfo)
            .await
            .unwrap();
    }

    // The certificate expiry metric (`crate::expiry`).

    /// `(role, source) -> value` of every expiry series recorded while `f`
    /// runs on a runtime of its own (the recorder is this thread's).
    fn expiry_series(
        f: impl std::future::Future<Output = ()>,
    ) -> Vec<(String, String, String, f64)> {
        use metrics_util::debugging::{DebugValue, DebuggingRecorder};
        let recorder = DebuggingRecorder::new();
        let snap = recorder.snapshotter();
        metrics::with_local_recorder(&recorder, || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(f)
        });
        let mut out: Vec<_> = snap
            .snapshot()
            .into_vec()
            .into_iter()
            .filter(|(ck, ..)| ck.key().name() == crate::expiry::METRIC)
            .filter_map(|(ck, _, _, v)| {
                let label = |n: &str| {
                    ck.key()
                        .labels()
                        .find(|l| l.key() == n)
                        .map(|l| l.value().to_string())
                        .unwrap_or_default()
                };
                match v {
                    DebugValue::Gauge(g) => Some((
                        label("component"),
                        label("role"),
                        label("source"),
                        g.into_inner(),
                    )),
                    _ => None,
                }
            })
            .collect();
        out.sort_by(|a, b| a.1.cmp(&b.1));
        out
    }

    const Y2100: f64 = 4_102_444_800.0;
    const Y2090: f64 = 3_786_912_000.0;
    const Y2080: f64 = 3_471_292_800.0;

    #[test]
    fn a_named_client_reports_its_files_and_the_peer() {
        let ca = ca();
        let (cert, key) = leaf(&ca, "localhost", 2100);
        let (c, k) = leaf_cert(&ca, "client", 2090);
        let cert_file = pem_file("expiry-client", &c.pem());
        let key_file = pem_file("expiry-key", &k.serialize_pem());
        // A CA file whose second certificate expires first (2080).
        let later = ca_until(2080);
        let ca_file = pem_file(
            "expiry-ca",
            &format!("{}{}", ca.cert.pem(), later.cert.pem()),
        );
        let series = expiry_series(async {
            let port = serve(cert, &key, None, false).await;
            let config = crate::client_config_of(
                "sink s1",
                &crate::ClientTls {
                    verify: crate::Verify::Full,
                    root_cert: Some(&ca_file),
                    cert: Some(&cert_file),
                    key: Some(&key_file),
                },
            )
            .unwrap();
            handshake("localhost", port, config, Prelude::None)
                .await
                .unwrap();
        });
        let ca_min = Y2080;
        let s = |c: &str, r: &str, src: &str, v: f64| {
            (c.to_string(), r.to_string(), src.to_string(), v)
        };
        assert_eq!(
            series,
            vec![
                s("sink s1", "ca", &ca_file, ca_min),
                s("sink s1", "client", &cert_file, Y2090),
                s("sink s1", "peer", "localhost", Y2100),
            ]
        );
    }

    #[test]
    fn an_unnamed_client_reports_nothing_and_a_failed_handshake_no_peer() {
        let ca = ca();
        let other = self::ca();
        let (cert, key) = leaf(&ca, "localhost", 2100);
        let other_file = pem_file("expiry-other", &other.cert.pem());
        let series = expiry_series(async {
            let port = serve(cert, &key, None, false).await;
            handshake("localhost", port, client(&ca, None), Prelude::None)
                .await
                .unwrap();
            let refused = crate::client_config_of(
                "sink s2",
                &crate::ClientTls {
                    verify: crate::Verify::Full,
                    root_cert: Some(&other_file),
                    cert: None,
                    key: None,
                },
            )
            .unwrap();
            handshake("localhost", port, refused, Prelude::None)
                .await
                .unwrap_err();
        });
        // Only the CA file of the named client; no peer (not verified).
        assert_eq!(series.len(), 1, "{series:?}");
        assert_eq!(series[0].1, "ca");
    }
}
