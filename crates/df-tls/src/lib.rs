//! TLS for PostgreSQL client connections (`tokio_postgres` and pools built
//! on it), configured by the libpq settings of the DSN
//! ([`common::split_pg_ssl`]).
//!
//! One rustls stack: `verify-full` checks the certificate chain and the
//! host name, `verify-ca` the chain only, `require` encrypts without
//! verifying. Trusted roots are `sslrootcert` or, without it, the public
//! (Mozilla) roots, the system roots and the process CA file
//! ([`set_default_ca_file`]), the same on every TLS client. Certificate files
//! are read at every connect, so a replaced file is used by the next
//! connection.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};

use common::{PgSsl, PgSslMode};
use rustls::client::WebPkiServerVerifier;
use rustls::client::danger::{
    HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier,
};
use rustls::crypto::CryptoProvider;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::{
    CertificateError, ClientConfig, DigitallySignedStruct, RootCertStore,
    SignatureScheme,
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio_postgres::tls::{
    ChannelBinding, MakeTlsConnect, TlsConnect, TlsStream,
};

pub use tokio_postgres;

pub mod expiry;
pub mod probe;
pub mod reload;

/// An error while setting TLS up (files, names), or the handshake's.
pub type Error = Box<dyn std::error::Error + Send + Sync>;

/// Connect to `dsn` with the TLS its libpq settings ask for (default
/// `verify-full`). A setting this product refuses (`sslmode=prefer`) is a
/// TLS error of the connect.
pub async fn connect(
    dsn: &str,
) -> Result<
    (
        tokio_postgres::Client,
        tokio_postgres::Connection<tokio_postgres::Socket, PgTlsStream>,
    ),
    ConnectError,
> {
    let (dsn, tls) = MakePgTls::from_dsn(dsn);
    tokio_postgres::connect(&dsn, tls)
        .await
        .map_err(ConnectError)
}

/// A failed connect: the `tokio_postgres` error (it derefs to it), shown
/// with its causes, which `tokio_postgres` alone leaves out ("error
/// performing TLS handshake" without why).
#[derive(Debug)]
pub struct ConnectError(pub tokio_postgres::Error);

impl ConnectError {
    /// Whether it is a TLS failure (a refused setting, an unreadable
    /// certificate file, a failed handshake or verification): a
    /// configuration or identity problem, never transient.
    pub fn is_tls(&self) -> bool {
        is_tls_error(&self.0)
    }
}

impl std::ops::Deref for ConnectError {
    type Target = tokio_postgres::Error;
    fn deref(&self) -> &tokio_postgres::Error {
        &self.0
    }
}

impl std::fmt::Display for ConnectError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&describe(&self.0))
    }
}

impl std::error::Error for ConnectError {}

impl From<ConnectError> for tokio_postgres::Error {
    fn from(e: ConnectError) -> Self {
        e.0
    }
}

/// Whether a `tokio_postgres` error is a TLS failure (see
/// [`ConnectError::is_tls`]).
pub fn is_tls_error(e: &tokio_postgres::Error) -> bool {
    e.to_string().starts_with("error performing TLS handshake")
}

/// The `tokio_postgres` TLS connector for one DSN's settings.
#[derive(Clone, Debug)]
pub struct MakePgTls {
    ssl: Result<Arc<PgSsl>, Arc<str>>,
    component: Arc<str>,
}

impl MakePgTls {
    /// The connector for `dsn` and the DSN to hand `tokio_postgres` (TLS
    /// settings taken out, `sslmode` `require` or `disable`). A refused
    /// setting is reported by the first connect as a TLS error, so callers
    /// keep one error path.
    pub fn from_dsn(dsn: &str) -> (String, Self) {
        match common::split_pg_ssl(dsn) {
            Ok((dsn, ssl)) => (
                dsn,
                Self {
                    ssl: Ok(Arc::new(ssl)),
                    component: PG_COMPONENT.into(),
                },
            ),
            // `tokio_postgres` always asks the connector after the socket
            // connects, whatever `sslmode` says.
            Err(e) => (
                dsn.to_string(),
                Self {
                    ssl: Err(e.into()),
                    component: PG_COMPONENT.into(),
                },
            ),
        }
    }

    /// A connector for settings already split.
    pub fn new(ssl: PgSsl) -> Self {
        Self {
            ssl: Ok(Arc::new(ssl)),
            component: PG_COMPONENT.into(),
        }
    }

    /// The files its connections read: the CA file (the process CA file
    /// without one), the client certificate and key.
    pub fn files(&self) -> Vec<std::path::PathBuf> {
        let Ok(ssl) = &self.ssl else {
            return Vec::new();
        };
        let ca = ssl.root_cert.as_deref().or(default_ca_file());
        [ca, ssl.cert.as_deref(), ssl.key.as_deref()]
            .into_iter()
            .flatten()
            .map(std::path::PathBuf::from)
            .collect()
    }

    /// The same connector, its certificates reported as `component` in the
    /// expiry metric (default `postgres`).
    pub fn named(mut self, component: &str) -> Self {
        self.component = component.into();
        self
    }

    fn client_config(&self) -> Result<Option<Arc<ClientConfig>>, Error> {
        let ssl = self.ssl.as_ref().map_err(|e| e.to_string())?;
        if !ssl.mode.encrypts() {
            return Ok(None);
        }
        client_config(&self.component, ssl).map(|c| Some(Arc::new(c)))
    }
}

/// The expiry metric's component of a PostgreSQL connection that is not
/// named ([`MakePgTls::named`]).
const PG_COMPONENT: &str = "postgres";

// rustls 0.23.48+ marks the ring provider deprecated (no post-quantum key
// exchange). DeltaForge keeps ring on purpose; a provider change is a
// separate decision.
#[allow(deprecated)]
fn provider() -> Arc<CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

fn client_config(component: &str, ssl: &PgSsl) -> Result<ClientConfig, Error> {
    client_config_of(
        component,
        &ClientTls {
            verify: match ssl.mode {
                PgSslMode::Require => Verify::Nothing,
                PgSslMode::VerifyCa => Verify::Chain,
                PgSslMode::VerifyFull | PgSslMode::Disable => Verify::Full,
            },
            root_cert: ssl.root_cert.as_deref(),
            cert: ssl.cert.as_deref(),
            key: ssl.key.as_deref(),
        },
    )
}

/// How a TLS client verifies the server's certificate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verify {
    /// Not at all (the connection is encrypted; the handshake signatures
    /// are still checked).
    Nothing,
    /// The chain, not the host name.
    Chain,
    /// The chain and the host name (an IP host against the certificate's
    /// IP addresses).
    Full,
}

/// A TLS client's settings: verification, trusted roots (a PEM file; the
/// public roots, the system roots and the process CA file without it) and an optional client certificate and key
/// (PEM files, both or neither).
#[derive(Debug, Clone, Copy)]
pub struct ClientTls<'a> {
    pub verify: Verify,
    pub root_cert: Option<&'a str>,
    pub cert: Option<&'a str>,
    pub key: Option<&'a str>,
}

/// The rustls client configuration for `tls` (ring provider), its files read
/// now. Every DeltaForge TLS client builds its configuration here, so the
/// same settings verify the same way on every connection.
pub fn client_config_for(tls: &ClientTls<'_>) -> Result<ClientConfig, Error> {
    build_client_config(tls, None)
}

/// [`client_config_for`] for the client `component` (for example
/// `sink kafka-main`), which also sets the certificate expiry metric
/// ([`expiry`]) of its client certificate and CA files now, and of the
/// server's certificate at each verified handshake.
pub fn client_config_of(
    component: &str,
    tls: &ClientTls<'_>,
) -> Result<ClientConfig, Error> {
    build_client_config(tls, Some(component))
}

fn build_client_config(
    tls: &ClientTls<'_>,
    component: Option<&str>,
) -> Result<ClientConfig, Error> {
    let provider = provider();
    let roots = Arc::new(root_store(tls.root_cert)?);
    let builder = ClientConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()?;
    let verifier: Arc<dyn ServerCertVerifier> = match tls.verify {
        Verify::Nothing => Arc::new(NoVerify(provider)),
        Verify::Chain => Arc::new(ChainOnly(
            WebPkiServerVerifier::builder_with_provider(roots, provider)
                .build()?,
        )),
        Verify::Full => {
            WebPkiServerVerifier::builder_with_provider(roots, provider)
                .build()?
        }
    };
    let verifier: Arc<dyn ServerCertVerifier> = match component {
        Some(c) => {
            if let Some(cert) = tls.cert {
                expiry::record_client_file(c, cert);
            }
            match tls.root_cert {
                Some(ca) => expiry::record_ca_file(c, ca),
                None => {
                    if let Some(ca) = default_ca_file() {
                        expiry::record_ca_file(c, ca);
                    }
                }
            }
            Arc::new(expiry::RecordPeer {
                inner: verifier,
                component: c.into(),
            })
        }
        None => verifier,
    };
    let builder = builder
        .dangerous()
        .with_custom_certificate_verifier(verifier);
    Ok(match (tls.cert, tls.key) {
        (Some(cert), Some(key)) => {
            let chain = CertificateDer::pem_file_iter(cert)
                .map_err(|e| format!("sslcert {cert}: {e}"))?
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| format!("sslcert {cert}: {e}"))?;
            if chain.is_empty() {
                return Err(format!("sslcert {cert}: no certificate").into());
            }
            let key = PrivateKeyDer::from_pem_file(key)
                .map_err(|e| format!("sslkey {key}: {e}"))?;
            builder.with_client_auth_cert(chain, key)?
        }
        _ => builder.with_no_client_auth(),
    })
}

fn root_store(path: Option<&str>) -> Result<RootCertStore, Error> {
    root_store_with(path, default_ca_file(), system_roots())
}

/// The trusted roots: `path` alone when it is set. Without it, the public
/// (Mozilla) roots, the `system` roots and the process CA file
/// (`default_ca`).
fn root_store_with(
    path: Option<&str>,
    default_ca: Option<&str>,
    system: &[CertificateDer<'static>],
) -> Result<RootCertStore, Error> {
    let mut roots = RootCertStore::empty();
    match path {
        None => {
            roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
            // A system root that rustls cannot use is left out, as the
            // system's other clients do.
            roots.add_parsable_certificates(system.iter().cloned());
            if let Some(ca) = default_ca {
                add_pem_file(&mut roots, ca, "the process CA file")?;
            }
        }
        Some(path) => add_pem_file(&mut roots, path, "sslrootcert")?,
    }
    Ok(roots)
}

/// Add every certificate in the PEM file `path` (`what` names the setting
/// in errors). A file without a certificate is an error.
fn add_pem_file(
    roots: &mut RootCertStore,
    path: &str,
    what: &str,
) -> Result<(), Error> {
    let mut added = 0;
    for cert in CertificateDer::pem_file_iter(path)
        .map_err(|e| format!("{what} {path}: {e}"))?
    {
        let cert = cert.map_err(|e| format!("{what} {path}: {e}"))?;
        roots.add(cert).map_err(|e| format!("{what} {path}: {e}"))?;
        added += 1;
    }
    if added == 0 {
        return Err(format!("{what} {path}: no certificate").into());
    }
    Ok(())
}

static DEFAULT_CA_FILE: OnceLock<String> = OnceLock::new();
static SYSTEM_ROOTS: OnceLock<Vec<CertificateDer<'static>>> = OnceLock::new();

/// Trust the CA certificates in the PEM file `path` on every TLS connection
/// that has no CA setting of its own (`--tls-ca-file`). The file is read
/// now, to find an error at startup, and again at every connect, so a
/// replaced file is used by the next connection. Set once per process.
pub fn set_default_ca_file(path: &str) -> Result<(), Error> {
    add_pem_file(&mut RootCertStore::empty(), path, "--tls-ca-file")?;
    expiry::record_ca_file("process", path);
    DEFAULT_CA_FILE
        .set(path.to_string())
        .map_err(|_| "the process CA file is already set".into())
}

/// The process CA file, when one is set.
pub fn default_ca_file() -> Option<&'static str> {
    DEFAULT_CA_FILE.get().map(String::as_str)
}

/// For a client that takes one CA bundle (librdkafka): when a process CA
/// file is set, the system roots and that file as one PEM text, read now.
/// `None` without a process CA file (the client uses the system roots).
pub fn default_roots_pem() -> Result<Option<String>, Error> {
    let Some(ca) = default_ca_file() else {
        return Ok(None);
    };
    roots_pem(system_roots(), Some(ca)).map(Some)
}

/// For a client that adds PEM roots to its own public roots
/// (`mysql_async`): the system roots and the process CA file (when one is
/// set) as one PEM text, read now.
pub fn system_roots_pem() -> Result<String, Error> {
    roots_pem(system_roots(), default_ca_file())
}

/// For a client that takes one root set in place of its own
/// (pgwire-replication): the public (Mozilla) roots, the system roots and
/// the process CA file (when one is set) as one PEM text, read now. The
/// same roots as a connection without its own CA setting.
pub fn trusted_roots_pem() -> Result<String, Error> {
    let roots: Vec<CertificateDer<'static>> =
        webpki_root_certs::TLS_SERVER_ROOT_CERTS
            .iter()
            .chain(system_roots())
            .cloned()
            .collect();
    roots_pem(&roots, default_ca_file())
}

fn roots_pem(
    system: &[CertificateDer<'static>],
    ca: Option<&str>,
) -> Result<String, Error> {
    use base64::Engine as _;
    let mut out = String::new();
    for cert in system {
        // Leave out a root that rustls cannot use, as the root store does.
        if RootCertStore::empty().add(cert.clone()).is_err() {
            continue;
        }
        let b64 = base64::engine::general_purpose::STANDARD.encode(cert);
        out.push_str("-----BEGIN CERTIFICATE-----\n");
        for line in b64.as_bytes().chunks(64) {
            out.push_str(std::str::from_utf8(line).expect("base64 is ASCII"));
            out.push('\n');
        }
        out.push_str("-----END CERTIFICATE-----\n");
    }
    if let Some(ca) = ca {
        add_pem_file(&mut RootCertStore::empty(), ca, "--tls-ca-file")?;
        let file = std::fs::read_to_string(ca)
            .map_err(|e| format!("--tls-ca-file {ca}: {e}"))?;
        out.push_str(&file);
        if !out.ends_with('\n') {
            out.push('\n');
        }
    }
    Ok(out)
}

/// The system's trusted roots (`SSL_CERT_FILE`, `SSL_CERT_DIR` or the
/// operating system store), read once per process.
fn system_roots() -> &'static [CertificateDer<'static>] {
    SYSTEM_ROOTS.get_or_init(|| rustls_native_certs::load_native_certs().certs)
}

/// The `tls` block of an HTTPS, Redis or NATS connection. The URL scheme
/// selects TLS (`https://`, `rediss://`, `tls://`); this block only sets
/// how TLS works. Without `ca_file`, the public roots, the system roots and
/// the process CA file are trusted. Files are read at every connect.
#[derive(
    Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize,
)]
#[serde(deny_unknown_fields)]
pub struct TlsCfg {
    /// PEM file with the CA certificates to trust (replaces the defaults).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ca_file: Option<String>,
    /// PEM file with the client certificate chain (with `key_file`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cert_file: Option<String>,
    /// PEM file with the client private key (with `cert_file`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_file: Option<String>,
    /// Do not verify the server certificate. For tests only.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub insecure_skip_verify: bool,
}

impl TlsCfg {
    /// The files a client of this block reads: the CA file (the process CA
    /// file without one), the client certificate and its key. A client
    /// rebuilds its TLS settings when one of them changes
    /// ([`reload::Reloading`]).
    pub fn files(&self) -> Vec<std::path::PathBuf> {
        let ca = self.ca_file.as_deref().or(default_ca_file());
        [ca, self.cert_file.as_deref(), self.key_file.as_deref()]
            .into_iter()
            .flatten()
            .map(std::path::PathBuf::from)
            .collect()
    }

    /// The client settings of this block.
    pub fn client_tls(&self) -> ClientTls<'_> {
        ClientTls {
            verify: if self.insecure_skip_verify {
                Verify::Nothing
            } else {
                Verify::Full
            },
            root_cert: self.ca_file.as_deref(),
            cert: self.cert_file.as_deref(),
            key: self.key_file.as_deref(),
        }
    }
}

/// The rustls configuration of an HTTP client of `component` (for example
/// `sink clickhouse-main`) for `url`, its files read now. It refuses a
/// contradiction: a `tls` block with an `http://` URL, or a client
/// certificate without its key. It logs a warning (and sets the
/// `deltaforge_tls_verify_disabled` gauge) when verification is off, and a
/// warning for plaintext to a host that is not loopback.
pub fn http_client_config(
    component: &str,
    url: &str,
    tls: Option<&TlsCfg>,
) -> Result<ClientConfig, Error> {
    let scheme = url
        .split_once("://")
        .map(|(s, _)| s.to_ascii_lowercase())
        .unwrap_or_default();
    let tls_url = scheme == "https";
    check_transport(component, url, tls_url, tls)?;
    let default = TlsCfg::default();
    let mut config =
        client_config_of(component, &tls.unwrap_or(&default).client_tls())?;
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(config)
}

/// The rustls client config for a stream client (Redis, NATS): the
/// checks of [`check_transport`], then the `tls` block (or the defaults
/// when there is no block). `tls_url` is whether the URL selects TLS.
pub fn stream_client_config(
    component: &str,
    url: &str,
    tls_url: bool,
    tls: Option<&TlsCfg>,
) -> Result<ClientConfig, Error> {
    check_transport(component, url, tls_url, tls)?;
    let default = TlsCfg::default();
    client_config_of(component, &tls.unwrap_or(&default).client_tls())
}

/// The checks and warnings of [`http_client_config`] for any scheme:
/// `tls_url` is whether the URL selects TLS.
pub fn check_transport(
    component: &str,
    url: &str,
    tls_url: bool,
    tls: Option<&TlsCfg>,
) -> Result<(), Error> {
    if let Some(t) = tls {
        if t.cert_file.is_some() != t.key_file.is_some() {
            return Err(format!(
                "{component}: tls.cert_file and tls.key_file must be set \
                 together"
            )
            .into());
        }
        if !tls_url {
            return Err(format!(
                "{component}: a tls block is set, but the URL does not select \
                 TLS; use a TLS scheme (https://, rediss:// or tls://)"
            )
            .into());
        }
    }
    let skip = tls.is_some_and(|t| t.insecure_skip_verify);
    metrics::gauge!("deltaforge_tls_verify_disabled", "component" => component.to_string())
        .set(if skip { 1.0 } else { 0.0 });
    if skip {
        tracing::warn!(
            component,
            "TLS certificate verification is off (tls.insecure_skip_verify)"
        );
    }
    if !tls_url && !is_loopback(url) {
        tracing::warn!(
            component,
            "plaintext connection to a host that is not loopback"
        );
    }
    Ok(())
}

fn is_loopback(url: &str) -> bool {
    let Ok(u) = url::Url::parse(url) else {
        return false;
    };
    match u.host() {
        Some(url::Host::Domain(d)) => d.eq_ignore_ascii_case("localhost"),
        Some(url::Host::Ipv4(a)) => a.is_loopback(),
        Some(url::Host::Ipv6(a)) => a.is_loopback(),
        None => false,
    }
}

/// `verify-ca`: the chain is verified, a name mismatch accepted.
#[derive(Debug)]
struct ChainOnly(Arc<WebPkiServerVerifier>);

impl ServerCertVerifier for ChainOnly {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        match self.0.verify_server_cert(
            end_entity,
            intermediates,
            server_name,
            ocsp,
            now,
        ) {
            Err(rustls::Error::InvalidCertificate(
                CertificateError::NotValidForName
                | CertificateError::NotValidForNameContext { .. },
            )) => Ok(ServerCertVerified::assertion()),
            other => other,
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.supported_verify_schemes()
    }
}

/// `require`: encrypted, the certificate not verified (the handshake
/// signatures still are).
#[derive(Debug)]
struct NoVerify(Arc<CryptoProvider>);

impl ServerCertVerifier for NoVerify {
    fn verify_server_cert(
        &self,
        _: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        _: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

impl<S> MakeTlsConnect<S> for MakePgTls
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    type Stream = PgTlsStream<S>;
    type TlsConnect = PgTlsConnect;
    type Error = Error;

    fn make_tls_connect(
        &mut self,
        domain: &str,
    ) -> Result<PgTlsConnect, Error> {
        let config = self.client_config()?;
        let name = match &config {
            None => None,
            Some(_) => Some(
                ServerName::try_from(domain.to_string())
                    .map_err(|e| format!("TLS server name '{domain}': {e}"))?,
            ),
        };
        Ok(PgTlsConnect { config, name })
    }
}

/// One connection's TLS handshake.
pub struct PgTlsConnect {
    config: Option<Arc<ClientConfig>>,
    name: Option<ServerName<'static>>,
}

impl<S> TlsConnect<S> for PgTlsConnect
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    type Stream = PgTlsStream<S>;
    type Error = Error;
    type Future =
        Pin<Box<dyn Future<Output = Result<PgTlsStream<S>, Error>> + Send>>;

    fn connect(self, stream: S) -> Self::Future {
        Box::pin(async move {
            let (Some(config), Some(name)) = (self.config, self.name) else {
                return Err("TLS requested with sslmode=disable".into());
            };
            let tls = tokio_rustls::TlsConnector::from(config)
                .connect(name, stream)
                .await?;
            Ok(PgTlsStream(Box::new(tls)))
        })
    }
}

/// An encrypted PostgreSQL connection.
pub struct PgTlsStream<S = tokio_postgres::Socket>(
    Box<tokio_rustls::client::TlsStream<S>>,
);

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncRead for PgTlsStream<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.0).poll_read(cx, buf)
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncWrite for PgTlsStream<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut *self.0).poll_write(cx, buf)
    }

    fn poll_flush(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.0).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.0).poll_shutdown(cx)
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> TlsStream for PgTlsStream<S> {
    fn channel_binding(&self) -> ChannelBinding {
        ChannelBinding::none()
    }
}

/// `e` with its causes (`tokio_postgres` shows only its kind, e.g. "error
/// performing TLS handshake", not why).
pub fn describe(e: &(dyn std::error::Error + 'static)) -> String {
    let mut out = e.to_string();
    let mut cause = e.source();
    while let Some(c) = cause {
        let s = c.to_string();
        if !out.ends_with(&s) {
            out.push_str(": ");
            out.push_str(&s);
        }
        cause = c.source();
    }
    out
}

/// When the error chain of `e` holds a TLS failure (an untrusted or
/// expired certificate, a host name mismatch, a refused client
/// certificate, a failed handshake), the chain described. A TLS failure is
/// not temporary: a client stops on it at once and does not retry.
pub fn tls_failure(e: &(dyn std::error::Error + 'static)) -> Option<String> {
    let mut cur: Option<&(dyn std::error::Error + 'static)> = Some(e);
    while let Some(err) = cur {
        if let Some(tls) = err.downcast_ref::<rustls::Error>() {
            let all = describe(e);
            let tls = tls.to_string();
            return Some(if all.contains(&tls) {
                all
            } else {
                format!("{all}: {tls}")
            });
        }
        // `io::Error::source` skips the error it wraps: follow that error.
        cur = match err.downcast_ref::<io::Error>() {
            Some(io) => io
                .get_ref()
                .map(|inner| inner as &(dyn std::error::Error + 'static)),
            None => err.source(),
        };
    }
    None
}

/// Install this crate's crypto provider (ring) as the process default, for
/// TLS clients that build their configuration with the default provider
/// (`mysql_async`). Several providers are compiled into the binary, and
/// rustls has no default then. Idempotent.
#[allow(deprecated)]
pub fn install_default_provider() {
    let _ = rustls::crypto::ring::default_provider().install_default();
}

/// The RSA private key in `path` (PEM, PKCS#1 or PKCS#8) as PKCS#1 DER,
/// for clients that accept only that form (`mysql_async` with rustls).
pub fn rsa_pkcs1_key(path: &str) -> Result<Vec<u8>, Error> {
    match PrivateKeyDer::from_pem_file(path)
        .map_err(|e| format!("key {path}: {e}"))?
    {
        PrivateKeyDer::Pkcs1(k) => Ok(k.secret_pkcs1_der().to_vec()),
        PrivateKeyDer::Pkcs8(k) => {
            pkcs8_rsa(k.secret_pkcs8_der()).ok_or_else(|| {
                format!(
                    "key {path}: not an RSA key (MySQL client certificates \
                     need an RSA key)"
                )
                .into()
            })
        }
        _ => Err(format!(
            "key {path}: not an RSA key (MySQL client certificates need an \
             RSA key)"
        )
        .into()),
    }
}

/// The PKCS#1 key inside a PKCS#8 `PrivateKeyInfo` whose algorithm is
/// rsaEncryption: `SEQUENCE { INTEGER, SEQUENCE { OID, .. }, OCTET STRING }`.
fn pkcs8_rsa(der: &[u8]) -> Option<Vec<u8>> {
    const RSA_ENCRYPTION: &[u8] =
        &[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x01];
    let (tag, info, _) = der_tlv(der)?;
    if tag != 0x30 {
        return None;
    }
    let (tag, _, rest) = der_tlv(info)?; // version
    if tag != 0x02 {
        return None;
    }
    let (tag, alg, rest) = der_tlv(rest)?;
    if tag != 0x30 {
        return None;
    }
    let (tag, oid, _) = der_tlv(alg)?;
    if tag != 0x06 || oid != RSA_ENCRYPTION {
        return None;
    }
    let (tag, key, _) = der_tlv(rest)?;
    (tag == 0x04).then(|| key.to_vec())
}

/// One DER element: `(tag, contents, rest)`.
fn der_tlv(b: &[u8]) -> Option<(u8, &[u8], &[u8])> {
    let tag = *b.first()?;
    let first = *b.get(1)?;
    let (len, at) = if first < 0x80 {
        (first as usize, 2)
    } else {
        let n = (first & 0x7f) as usize;
        if n == 0 || n > 4 {
            return None;
        }
        let mut len = 0usize;
        for i in 0..n {
            len = (len << 8) | *b.get(2 + i)? as usize;
        }
        (len, 2 + n)
    };
    let end = at.checked_add(len)?;
    Some((tag, b.get(at..end)?, b.get(end..)?))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write(name: &str, body: &str) -> String {
        let dir = std::env::temp_dir()
            .join(format!("df-tls-unit-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join(name);
        std::fs::write(&p, body).unwrap();
        p.display().to_string()
    }

    /// A throwaway 2048-bit RSA key (test fixture only), in both PEM forms.
    const FIXTURES: &str =
        concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/rsa-test-key");

    #[test]
    fn an_rsa_key_is_given_as_pkcs1_from_either_form() {
        let from8 = rsa_pkcs1_key(&format!("{FIXTURES}.pkcs8.pem")).unwrap();
        let from1 = rsa_pkcs1_key(&format!("{FIXTURES}.pkcs1.pem")).unwrap();
        assert_eq!(from8, from1);
        // A PKCS#1 RSAPrivateKey is a SEQUENCE starting with version 0.
        assert_eq!(from1[0], 0x30);
    }

    #[test]
    fn an_ec_key_is_refused_with_the_reason() {
        let key = rcgen::KeyPair::generate().unwrap();
        let e = rsa_pkcs1_key(&write("ec.pem", &key.serialize_pem()))
            .unwrap_err()
            .to_string();
        assert!(e.contains("not an RSA key"), "{e}");
    }

    fn ca_pem() -> String {
        let key = rcgen::KeyPair::generate().unwrap();
        let mut p =
            rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        p.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        p.self_signed(&key).unwrap().pem()
    }

    #[test]
    fn without_a_ca_setting_the_public_system_and_process_roots_are_trusted() {
        let public = webpki_roots::TLS_SERVER_ROOTS.len();
        let system =
            CertificateDer::from_pem_slice(ca_pem().as_bytes()).unwrap();
        let process = write("process-ca.pem", &ca_pem());
        let roots = root_store_with(None, Some(&process), &[system]).unwrap();
        assert_eq!(roots.len(), public + 2);
    }

    #[test]
    fn a_ca_setting_replaces_every_default_root() {
        let own = write("own-ca.pem", &ca_pem());
        let process = write("process-ca2.pem", &ca_pem());
        let system =
            CertificateDer::from_pem_slice(ca_pem().as_bytes()).unwrap();
        let roots =
            root_store_with(Some(&own), Some(&process), &[system]).unwrap();
        assert_eq!(roots.len(), 1);
    }

    #[test]
    fn a_process_ca_file_without_a_certificate_is_refused() {
        let bad = write("empty-ca.pem", "not a certificate\n");
        let e = set_default_ca_file(&bad).unwrap_err().to_string();
        assert!(
            e.contains("--tls-ca-file") && e.contains("no certificate"),
            "{e}"
        );
        assert!(default_ca_file().is_none());
    }

    #[test]
    fn a_tls_block_with_an_http_url_is_refused() {
        let tls = TlsCfg {
            insecure_skip_verify: true,
            ..Default::default()
        };
        let e = http_client_config("sink s", "http://db:8123", Some(&tls))
            .unwrap_err()
            .to_string();
        assert!(
            e.contains("sink s") && e.contains("does not select TLS"),
            "{e}"
        );
    }

    #[test]
    fn a_client_certificate_without_its_key_is_refused() {
        let tls = TlsCfg {
            cert_file: Some("c.pem".into()),
            ..Default::default()
        };
        let e = http_client_config("sink s", "https://db", Some(&tls))
            .unwrap_err()
            .to_string();
        assert!(e.contains("must be set together"), "{e}");
    }

    #[test]
    fn the_tls_block_refuses_unknown_settings() {
        let e = serde_json::from_str::<TlsCfg>(r#"{"enabled": true}"#)
            .unwrap_err()
            .to_string();
        assert!(e.contains("unknown field `enabled`"), "{e}");
    }

    #[test]
    fn loopback_hosts_are_known() {
        assert!(is_loopback("http://localhost:9200"));
        assert!(is_loopback("http://127.0.0.1:9200"));
        assert!(is_loopback("http://[::1]:9200"));
        assert!(!is_loopback("http://es.internal:9200"));
    }

    #[test]
    fn the_bundle_holds_the_system_roots_and_the_process_ca() {
        let system =
            CertificateDer::from_pem_slice(ca_pem().as_bytes()).unwrap();
        let process = write("bundle-ca.pem", &ca_pem());
        let pem =
            roots_pem(std::slice::from_ref(&system), Some(&process)).unwrap();
        let certs: Vec<_> = CertificateDer::pem_slice_iter(pem.as_bytes())
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(certs.len(), 2);
        assert_eq!(certs[0], system);
    }

    #[test]
    fn the_trusted_roots_text_holds_the_public_roots() {
        let pem = trusted_roots_pem().unwrap();
        let certs: std::collections::HashSet<_> =
            CertificateDer::pem_slice_iter(pem.as_bytes())
                .collect::<Result<_, _>>()
                .unwrap();
        let public = webpki_root_certs::TLS_SERVER_ROOT_CERTS;
        assert!(!public.is_empty());
        assert!(public.iter().all(|c| certs.contains(c)));
    }

    #[test]
    fn a_rustls_error_in_the_chain_is_a_tls_failure() {
        let tls =
            rustls::Error::InvalidCertificate(CertificateError::UnknownIssuer);
        let io = io::Error::new(io::ErrorKind::InvalidData, tls);
        let why = tls_failure(&io).unwrap();
        assert!(
            why.contains("UnknownIssuer") || why.contains("unknown issuer"),
            "{why}"
        );
        let refused =
            io::Error::new(io::ErrorKind::ConnectionRefused, "refused");
        assert!(tls_failure(&refused).is_none());
    }
}
