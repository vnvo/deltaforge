//! The certificate expiry metric:
//! `deltaforge_tls_certificate_expiry_timestamp_seconds{component, role,
//! source}`, the notAfter of a certificate as a Unix time. Alert on
//! `metric - time() < 14 * 86400`.
//!
//! - `client`: the first certificate of a client certificate file;
//! - `ca`: the certificate that expires first in a CA file DeltaForge loads
//!   (a `ca_file`, `sslrootcert`, `--tls-ca-file`);
//! - `server`: the first certificate of a listener's certificate file;
//! - `peer`: the certificate a server presented at the last verified
//!   handshake.
//!
//! `source` is the file path, or the server name for `peer`: both stay the
//! same when a certificate is replaced, so a replaced certificate updates
//! its series instead of leaving an old one behind. Files are read when a
//! component loads them (at startup and at each new connection).

use std::sync::Arc;

use rustls::client::danger::{
    HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier,
};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{DigitallySignedStruct, SignatureScheme};

use crate::probe::not_after;

/// The metric name.
pub const METRIC: &str = "deltaforge_tls_certificate_expiry_timestamp_seconds";

/// Set the metric for one certificate.
pub fn record(component: &str, role: &'static str, source: &str, at: i64) {
    metrics::gauge!(
        METRIC,
        "component" => component.to_string(),
        "role" => role,
        "source" => source.to_string(),
    )
    .set(at as f64);
}

/// The notAfter of every certificate in the PEM file `path`, in file
/// order. A file that cannot be read or parsed gives none: the component
/// that loads it reports that error itself.
fn file_expiries(path: &str) -> Vec<i64> {
    let Ok(certs) = CertificateDer::pem_file_iter(path) else {
        return Vec::new();
    };
    certs
        .filter_map(Result::ok)
        .filter_map(|c| not_after(c.as_ref()).ok())
        .collect()
}

/// Record a client certificate file (its first certificate).
pub fn record_client_file(component: &str, path: &str) {
    if let Some(&at) = file_expiries(path).first() {
        record(component, "client", path, at);
    }
}

/// Record a CA file (the certificate in it that expires first).
pub fn record_ca_file(component: &str, path: &str) {
    if let Some(&at) = file_expiries(path).iter().min() {
        record(component, "ca", path, at);
    }
}

/// Record a listener's certificate file (its first certificate).
pub fn record_server_file(component: &str, path: &str) {
    if let Some(&at) = file_expiries(path).first() {
        record(component, "server", path, at);
    }
}

/// A verifier that records the peer certificate of each verified
/// handshake, then answers as `inner` does.
#[derive(Debug)]
pub(crate) struct RecordPeer {
    pub(crate) inner: Arc<dyn ServerCertVerifier>,
    pub(crate) component: Arc<str>,
}

impl ServerCertVerifier for RecordPeer {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        let verified = self.inner.verify_server_cert(
            end_entity,
            intermediates,
            server_name,
            ocsp,
            now,
        )?;
        if let Ok(at) = not_after(end_entity.as_ref()) {
            record(&self.component, "peer", &server_name.to_str(), at);
        }
        Ok(verified)
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.inner.supported_verify_schemes()
    }

    fn requires_raw_public_keys(&self) -> bool {
        self.inner.requires_raw_public_keys()
    }

    fn root_hint_subjects(&self) -> Option<&[rustls::DistinguishedName]> {
        self.inner.root_hint_subjects()
    }
}
