//! TLS for MySQL connections, from the DSN's settings
//! ([`common::split_mysql_ssl`]: `ssl-mode`, `VERIFY_IDENTITY` by default,
//! `ssl-ca`, `ssl-cert`, `ssl-key`). Every MySQL connection the source opens
//! is built here: `mysql_async` connections with [`opts`], replication
//! sessions with [`binlog_tls`]. Certificate files are read when a
//! connection is built, so a replaced file is used by the next one.

use std::sync::Arc;

use common::{MySqlSsl, MySqlSslMode};
use mysql_async::{ClientIdentity, Opts, OptsBuilder, SslOpts};
use rustls::pki_types::ServerName;

/// The `mysql_async` options for `dsn`, with its TLS settings applied.
pub(crate) fn opts(dsn: &str) -> Result<Opts, String> {
    df_tls::install_default_provider();
    let (url, ssl) = common::split_mysql_ssl(dsn)?;
    let opts = Opts::from_url(&url).map_err(|e| e.to_string())?;
    Ok(OptsBuilder::from_opts(opts)
        .ssl_opts(ssl_opts(&ssl)?)
        .into())
}

fn ssl_opts(ssl: &MySqlSsl) -> Result<Option<SslOpts>, String> {
    if !ssl.mode.encrypts() {
        return Ok(None);
    }
    let mut o = SslOpts::default()
        .with_danger_accept_invalid_certs(ssl.mode == MySqlSslMode::Required);
    if let Some(ca) = &ssl.ca {
        // The given CAs replace the public roots, as on every connection.
        o = o
            .with_root_certs(vec![std::path::PathBuf::from(ca).into()])
            .with_disable_built_in_roots(true);
    } else {
        // The system roots and the process CA file, with the public roots.
        let pem = df_tls::system_roots_pem().map_err(|e| e.to_string())?;
        if !pem.is_empty() {
            o = o.with_root_certs(vec![pem.into_bytes().into()]);
        }
    }
    if let (Some(cert), Some(key)) = (&ssl.cert, &ssl.key) {
        let key = df_tls::rsa_pkcs1_key(key).map_err(|e| e.to_string())?;
        o = o.with_client_identity(Some(ClientIdentity::new(
            std::path::PathBuf::from(cert).into(),
            key.into(),
        )));
    }
    Ok(Some(o))
}

/// The TLS a replication session to `dsn` sets up before authenticating:
/// `None` for `ssl-mode=DISABLED`.
pub(crate) fn binlog_tls(
    dsn: &str,
) -> Result<Option<(Arc<rustls::ClientConfig>, ServerName<'static>)>, String> {
    let (url, ssl) = common::split_mysql_ssl(dsn)?;
    if !ssl.mode.encrypts() {
        return Ok(None);
    }
    let host = url::Url::parse(&url)
        .map_err(|e| e.to_string())?
        .host_str()
        .unwrap_or("localhost")
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_string();
    let config = df_tls::client_config_of(
        "mysql",
        &df_tls::ClientTls {
            verify: match ssl.mode {
                MySqlSslMode::Required => df_tls::Verify::Nothing,
                MySqlSslMode::VerifyIdentity | MySqlSslMode::Disabled => {
                    df_tls::Verify::Full
                }
            },
            root_cert: ssl.ca.as_deref(),
            cert: ssl.cert.as_deref(),
            key: ssl.key.as_deref(),
        },
    )
    .map_err(|e| e.to_string())?;
    let name = ServerName::try_from(host.clone())
        .map_err(|e| format!("TLS server name '{host}': {e}"))?;
    Ok(Some((Arc::new(config), name)))
}
