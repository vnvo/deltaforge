//! TLS for PostgreSQL client connections (`tokio_postgres` and pools built
//! on it), configured by the libpq settings of the DSN
//! ([`common::split_pg_ssl`]).
//!
//! One rustls stack: `verify-full` checks the certificate chain and the
//! host name, `verify-ca` the chain only, `require` encrypts without
//! verifying. Trusted roots are `sslrootcert` or, without it, the public
//! (Mozilla) roots, the same as the replication stream. Certificate files
//! are read at every connect, so a replaced file is used by the next
//! connection.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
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
                },
            ),
            // `tokio_postgres` always asks the connector after the socket
            // connects, whatever `sslmode` says.
            Err(e) => (dsn.to_string(), Self { ssl: Err(e.into()) }),
        }
    }

    /// A connector for settings already split.
    pub fn new(ssl: PgSsl) -> Self {
        Self {
            ssl: Ok(Arc::new(ssl)),
        }
    }

    fn client_config(&self) -> Result<Option<Arc<ClientConfig>>, Error> {
        let ssl = self.ssl.as_ref().map_err(|e| e.to_string())?;
        if !ssl.mode.encrypts() {
            return Ok(None);
        }
        client_config(ssl).map(|c| Some(Arc::new(c)))
    }
}

fn provider() -> Arc<CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

fn client_config(ssl: &PgSsl) -> Result<ClientConfig, Error> {
    client_config_for(&ClientTls {
        verify: match ssl.mode {
            PgSslMode::Require => Verify::Nothing,
            PgSslMode::VerifyCa => Verify::Chain,
            PgSslMode::VerifyFull | PgSslMode::Disable => Verify::Full,
        },
        root_cert: ssl.root_cert.as_deref(),
        cert: ssl.cert.as_deref(),
        key: ssl.key.as_deref(),
    })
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
/// public roots without it) and an optional client certificate and key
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
    let mut roots = RootCertStore::empty();
    match path {
        None => roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned()),
        Some(path) => {
            for cert in CertificateDer::pem_file_iter(path)
                .map_err(|e| format!("sslrootcert {path}: {e}"))?
            {
                let cert =
                    cert.map_err(|e| format!("sslrootcert {path}: {e}"))?;
                roots
                    .add(cert)
                    .map_err(|e| format!("sslrootcert {path}: {e}"))?;
            }
            if roots.is_empty() {
                return Err(
                    format!("sslrootcert {path}: no certificate").into()
                );
            }
        }
    }
    Ok(roots)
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

/// Install this crate's crypto provider (ring) as the process default, for
/// TLS clients that build their configuration with the default provider
/// (`mysql_async`). Several providers are compiled into the binary, and
/// rustls has no default then. Idempotent.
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
}
