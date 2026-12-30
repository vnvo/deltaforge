//! HTTP or HTTPS serving of a router, for the API and metrics listeners.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::extract::ConnectInfo;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use hyper_util::service::TowerToHyperService;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt as _;

use crate::reload::Reloading;

/// The longest TLS handshake.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// The TLS files of a listener.
#[derive(Clone, Debug)]
pub struct ServerTlsFiles {
    pub cert_file: PathBuf,
    pub key_file: PathBuf,
    /// With a CA file, a client certificate signed by it is required.
    pub client_ca_file: Option<PathBuf>,
}

/// The server TLS config of a listener, loaded again when a file changes.
pub struct ServerTls(Reloading<rustls::ServerConfig>);

impl ServerTls {
    /// Load the files now: a bad file is a startup error.
    pub fn load(
        what: &'static str,
        files: ServerTlsFiles,
    ) -> Result<Self, String> {
        let mut paths = vec![files.cert_file.clone(), files.key_file.clone()];
        paths.extend(files.client_ca_file.clone());
        let load = move || server_config(what, &files);
        Ok(Self(Reloading::new(what, paths, load)?))
    }
}

fn server_config(
    what: &str,
    files: &ServerTlsFiles,
) -> Result<rustls::ServerConfig, String> {
    let read = |p: &PathBuf| {
        std::fs::read(p).map_err(|e| format!("{what} {}: {e}", p.display()))
    };
    let chain = CertificateDer::pem_slice_iter(&read(&files.cert_file)?)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("{what} {}: {e}", files.cert_file.display()))?;
    if chain.is_empty() {
        return Err(format!(
            "{what} {}: no certificate",
            files.cert_file.display()
        ));
    }
    let key = PrivateKeyDer::from_pem_slice(&read(&files.key_file)?)
        .map_err(|e| format!("{what} {}: {e}", files.key_file.display()))?;
    // ring kept on purpose (rustls 0.23.48+ marks it deprecated).
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = rustls::ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(|e| format!("{what}: {e}"))?;
    let builder = match &files.client_ca_file {
        Some(ca) => {
            let mut roots = rustls::RootCertStore::empty();
            for cert in CertificateDer::pem_slice_iter(&read(ca)?) {
                let cert =
                    cert.map_err(|e| format!("{what} {}: {e}", ca.display()))?;
                roots
                    .add(cert)
                    .map_err(|e| format!("{what} {}: {e}", ca.display()))?;
            }
            if roots.is_empty() {
                return Err(format!("{what} {}: no certificate", ca.display()));
            }
            let verifier =
                rustls::server::WebPkiClientVerifier::builder_with_provider(
                    Arc::new(roots),
                    provider,
                )
                .build()
                .map_err(|e| format!("{what} {}: {e}", ca.display()))?;
            builder.with_client_cert_verifier(verifier)
        }
        None => builder.with_no_client_auth(),
    };
    let mut config = builder
        .with_single_cert(chain, key)
        .map_err(|e| format!("{what}: {e}"))?;
    config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    // The expiry metric, at each load: `API TLS` is component `api`.
    let component = what.trim_end_matches(" TLS").to_ascii_lowercase();
    df_tls::expiry::record_server_file(
        &component,
        &files.cert_file.display().to_string(),
    );
    if let Some(ca) = &files.client_ca_file {
        df_tls::expiry::record_ca_file(&component, &ca.display().to_string());
    }
    Ok(config)
}

/// Serve `router` on `listener` until `shutdown`: plain HTTP without
/// `tls`, HTTPS with it. Handlers can read the peer address
/// (`ConnectInfo<SocketAddr>`).
pub async fn serve(
    listener: TcpListener,
    router: Router,
    tls: Option<Arc<ServerTls>>,
    shutdown: CancellationToken,
) -> std::io::Result<()> {
    let Some(tls) = tls else {
        return axum::serve(
            listener,
            router.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .with_graceful_shutdown(shutdown.cancelled_owned())
        .await;
    };
    loop {
        let (tcp, peer) = tokio::select! {
            _ = shutdown.cancelled() => return Ok(()),
            accepted = listener.accept() => match accepted {
                Ok(a) => a,
                Err(e) => {
                    tracing::warn!(error = %e, "accept failed");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                }
            },
        };
        let acceptor = tokio_rustls::TlsAcceptor::from(tls.0.current());
        let router = router.clone();
        let stop = shutdown.clone();
        tokio::spawn(async move {
            let stream = match tokio::time::timeout(
                HANDSHAKE_TIMEOUT,
                acceptor.accept(tcp),
            )
            .await
            {
                Ok(Ok(s)) => s,
                Ok(Err(e)) => {
                    tracing::debug!(%peer, error = %e, "TLS handshake refused");
                    return;
                }
                Err(_) => {
                    tracing::debug!(%peer, "TLS handshake timed out");
                    return;
                }
            };
            let service = router.map_request(
                move |req: axum::http::Request<hyper::body::Incoming>| {
                    let mut req = req.map(axum::body::Body::new);
                    req.extensions_mut().insert(ConnectInfo(peer));
                    req
                },
            );
            let builder = auto::Builder::new(TokioExecutor::new());
            let conn = builder.serve_connection_with_upgrades(
                TokioIo::new(stream),
                TowerToHyperService::new(service),
            );
            tokio::pin!(conn);
            tokio::select! {
                r = conn.as_mut() => {
                    if let Err(e) = r {
                        tracing::debug!(%peer, error = %e, "connection ended");
                    }
                }
                _ = stop.cancelled() => {
                    conn.as_mut().graceful_shutdown();
                    let _ = conn.await;
                }
            }
        });
    }
}
