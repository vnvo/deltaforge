//! PostgreSQL sink: keeps each target table equal to its source table,
//! exactly once (`docs/src/sinks/postgres.md`).

pub(crate) mod apply;
pub(crate) mod ddl;
pub(crate) mod progress;
pub mod sink;
pub(crate) mod steps;
pub mod types;

pub use sink::{PgTableResolver, PostgresSink, TableAtVersion};

use anyhow::{Context, Result, anyhow};
use deltaforge_config::PostgresSinkCfg;
use zeroize::Zeroizing;

use crate::secret_resolve::ResolvedSinkCreds;

/// The connection string: the inline or secret DSN, with referenced
/// credentials put in when configured.
pub(crate) fn final_dsn(
    cfg: &PostgresSinkCfg,
    creds: &ResolvedSinkCreds,
) -> Result<Zeroizing<String>> {
    let base = match (&cfg.dsn, creds.get("dsn")) {
        (Some(d), _) => d.clone(),
        (None, Some(d)) => d.to_string(),
        (None, None) => {
            return Err(anyhow!(
                "postgres sink {}: the DSN secret was not resolved",
                cfg.id
            ));
        }
    };
    let Some(_) = &cfg.credentials else {
        return Ok(Zeroizing::new(base));
    };
    let user = creds.get("username").ok_or_else(|| {
        anyhow!(
            "postgres sink {}: credentials.username was not resolved",
            cfg.id
        )
    })?;
    let pass = creds.get("password").ok_or_else(|| {
        anyhow!(
            "postgres sink {}: credentials.password was not resolved",
            cfg.id
        )
    })?;
    let dsn = if base.starts_with("postgres://")
        || base.starts_with("postgresql://")
    {
        common::dsn::inject_url_credentials(&base, user, pass)
    } else {
        common::dsn::replace_libpq_credentials(&base, user, pass)
    }
    .map_err(|e| {
        anyhow!(
            "postgres sink {}: the DSN cannot take the credentials: {e}",
            cfg.id
        )
    })?;
    Ok(Zeroizing::new(dsn))
}

/// A connected client; its connection task runs until the client drops.
pub(crate) async fn connect(dsn: &str) -> Result<tokio_postgres::Client> {
    let (client, conn) = df_tls::connect(dsn).await.context("connect")?;
    tokio::spawn(async move {
        if let Err(e) = conn.await {
            tracing::warn!(error = %e, "postgres sink connection ended");
        }
    });
    Ok(client)
}

/// Preflight: connect and read the server version, within the probe time.
pub async fn probe(
    cfg: &PostgresSinkCfg,
    creds: &ResolvedSinkCreds,
) -> Result<String, df_tls::probe::ProbeError> {
    use df_tls::probe::{Failure, PROBE_TIMEOUT, ProbeError};
    let dsn = final_dsn(cfg, creds)
        .map_err(|e| ProbeError::new(Failure::Config, format!("{e:#}")))?;
    let run = async {
        let (client, conn) = df_tls::connect(&dsn).await.map_err(|e| {
            let auth =
                e.0.as_db_error()
                    .is_some_and(|d| d.code().code().starts_with("28"));
            let kind = if auth {
                Failure::Authentication
            } else {
                Failure::Unreachable
            };
            ProbeError::new(kind, e.to_string())
        })?;
        tokio::spawn(conn);
        let row = client.query_one("SHOW server_version", &[]).await.map_err(
            |e| ProbeError::new(Failure::Unreachable, e.to_string()),
        )?;
        Ok(format!("PostgreSQL {}", row.get::<_, String>(0)))
    };
    tokio::time::timeout(PROBE_TIMEOUT, run)
        .await
        .unwrap_or_else(|_| {
            Err(ProbeError::new(Failure::Timeout, "no answer in time"))
        })
}
