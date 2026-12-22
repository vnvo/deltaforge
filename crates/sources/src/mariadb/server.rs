//! The checks a MariaDB server must pass before any event is read from it:
//! at startup, and again before every reconnect of the stream and of the DDL
//! reader, because a reconnect can reach another server (a failover behind
//! the same address).

use std::collections::HashSet;

use deltaforge_core::{SourceError, SourceResult};
use mysql_async::Conn;
use mysql_async::prelude::Queryable;

use super::gtid_position::MariadbGtidPosition;
use crate::mysql::mysql_ddl_attribution::parse_server_version;

/// The oldest MariaDB release line the source supports (10.11 LTS).
pub(crate) const MIN_VERSION: u32 = 10_11_00;

fn sql_error(e: mysql_async::Error) -> SourceError {
    SourceError::Connect {
        details: e.to_string().into(),
    }
}

fn incompatible(details: String) -> SourceError {
    SourceError::Incompatible {
        details: details.into(),
    }
}

/// MariaDB 10.11 or later, with a row-based full-image binlog that holds
/// every transaction the server applies: `log_slave_updates` must be ON on
/// every server, primary or replica. With it OFF, transactions applied
/// through any replication channel (configured now or later) change the
/// data and the schema without reaching the binlog, so changes and DDL would
/// be missed. The settings are read-only (a restart changes them, which
/// ends every session).
pub(crate) async fn check_server(conn: &mut Conn) -> SourceResult<()> {
    let version: String = conn
        .query_first("SELECT VERSION()")
        .await
        .map_err(sql_error)?
        .unwrap_or_default();
    if !version.contains("MariaDB") {
        return Err(incompatible(format!(
            "the MariaDB source needs a MariaDB server, not {version}"
        )));
    }
    match parse_server_version(&version) {
        Some(v) if v >= MIN_VERSION => {}
        _ => {
            return Err(incompatible(format!(
                "MariaDB {version} is older than 10.11"
            )));
        }
    }
    let row: Option<(i64, String, String)> = conn
        .query_first("SELECT @@log_bin, @@binlog_format, @@binlog_row_image")
        .await
        .map_err(sql_error)?;
    match row {
        Some((1, format, image)) if format == "ROW" && image == "FULL" => {}
        other => {
            return Err(incompatible(format!(
                "the MariaDB source needs log_bin=ON, binlog_format=ROW and \
                 binlog_row_image=FULL; the server has {other:?}"
            )));
        }
    }
    let updates: Option<i64> = conn
        .query_first("SELECT @@GLOBAL.log_slave_updates")
        .await
        .map_err(sql_error)?;
    match updates {
        Some(1) => Ok(()),
        other => Err(incompatible(format!(
            "log_slave_updates is {other:?}, it must be ON (1): with it OFF, \
             transactions this server applies through replication are not in \
             its binlog, so changes and schema changes would be missed. \
             Enable log_slave_updates and restart the server."
        ))),
    }
}

/// Every domain of `position` must be in the server's GTID state: the
/// server accepts a domain it never had (and would send it from its start),
/// so another server's position would pass unseen. A GTID of a known domain
/// that is not in the binlog is refused by the server when the dump opens.
pub(crate) async fn check_position(
    conn: &mut Conn,
    position: &MariadbGtidPosition,
) -> SourceResult<()> {
    let state: Option<String> = conn
        .query_first("SELECT @@gtid_binlog_state")
        .await
        .map_err(sql_error)?;
    let domains: HashSet<u32> = state
        .unwrap_or_default()
        .split(',')
        .filter_map(|g| g.trim().split('-').next()?.parse().ok())
        .collect();
    let missing: Vec<String> = position
        .gtids()
        .filter(|g| !domains.contains(&g.domain_id))
        .map(|g| g.to_string())
        .collect();
    if missing.is_empty() {
        Ok(())
    } else {
        Err(SourceError::Lineage {
            details: format!(
                "the resume position {position} has domains the server has never had \
                 ({}): another server's history",
                missing.join(", ")
            )
            .into(),
        })
    }
}

/// A connection to the server `opts` reaches now, checked to continue a
/// stream at `position`: the server checks, the same
/// `lower_case_table_names` (table names are matched by it), and the
/// position's domains. A connection failure is a `Connect` error (the
/// caller retries); every other error is a refusal.
pub(crate) async fn connect_checked(
    opts: mysql_async::Opts,
    position: &MariadbGtidPosition,
    lower_case_table_names: u8,
) -> SourceResult<Conn> {
    let mut conn = Conn::new(opts).await.map_err(sql_error)?;
    check_server(&mut conn).await?;
    let lc: Option<u8> = conn
        .query_first("SELECT @@lower_case_table_names")
        .await
        .map_err(sql_error)?;
    if lc.unwrap_or(0) != lower_case_table_names {
        return Err(incompatible(format!(
            "the server has lower_case_table_names={}, the stream started with \
             {lower_case_table_names}",
            lc.unwrap_or(0)
        )));
    }
    check_position(&mut conn, position).await?;
    Ok(conn)
}
