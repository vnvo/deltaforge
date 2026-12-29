//! MySQL and MariaDB sink: keeps each target table equal to its source
//! table, exactly once (`docs/src/sinks/mysql.md`).

pub(crate) mod ddl;
pub(crate) mod progress;
pub mod sink;
pub(crate) mod sql;
pub mod types;

pub use mysql_async::{Opts, OptsBuilder};
pub use sink::MySqlSink;

use anyhow::{Result, anyhow};
use deltaforge_config::MysqlSinkCfg;
use zeroize::Zeroizing;

use crate::secret_resolve::ResolvedSinkCreds;

/// The connection URL: the inline or secret URL, with referenced
/// credentials put in when configured. The runner turns it into connection
/// options with the source's TLS rules (`ssl-mode`, `ssl-ca`).
pub fn final_dsn(
    cfg: &MysqlSinkCfg,
    creds: &ResolvedSinkCreds,
) -> Result<Zeroizing<String>> {
    let base = match (&cfg.dsn, creds.get("dsn")) {
        (Some(d), _) => d.clone(),
        (None, Some(d)) => d.to_string(),
        (None, None) => {
            return Err(anyhow!(
                "mysql sink {}: the URL secret was not resolved",
                cfg.id
            ));
        }
    };
    let Some(_) = &cfg.credentials else {
        return Ok(Zeroizing::new(base));
    };
    let user = creds.get("username").ok_or_else(|| {
        anyhow!(
            "mysql sink {}: credentials.username was not resolved",
            cfg.id
        )
    })?;
    let pass = creds.get("password").ok_or_else(|| {
        anyhow!(
            "mysql sink {}: credentials.password was not resolved",
            cfg.id
        )
    })?;
    common::dsn::inject_url_credentials(&base, user, pass)
        .map(Zeroizing::new)
        .map_err(|e| {
            anyhow!(
                "mysql sink {}: the URL cannot take the credentials: {e}",
                cfg.id
            )
        })
}

/// Preflight: the server answers on its address (the full connection with
/// TLS is the sink's start).
pub async fn probe(
    cfg: &MysqlSinkCfg,
    creds: &ResolvedSinkCreds,
) -> Result<String, df_tls::probe::ProbeError> {
    use df_tls::probe::{Failure, ProbeError};
    let dsn = final_dsn(cfg, creds)
        .map_err(|e| ProbeError::new(Failure::Config, format!("{e:#}")))?;
    let url = url::Url::parse(&dsn).map_err(|e| {
        ProbeError::new(Failure::Config, format!("the URL: {e}"))
    })?;
    let host = url
        .host_str()
        .ok_or_else(|| ProbeError::new(Failure::Config, "the URL has no host"))?
        .to_string();
    let port = url.port().unwrap_or(3306);
    df_tls::probe::tcp(&host, port).await?;
    Ok(format!("MySQL at {host}:{port}"))
}
