//! A MariaDB binlog dump session: authenticated with the DSN's TLS settings
//! (`ssl-mode`, VERIFY_IDENTITY by default, as for MySQL), then MariaDB's
//! GTID dump from a position on that same connection.

use std::time::Duration;

use mysql_binlog_connector_rust::binlog_client::mariadb_connect_state;
use mysql_binlog_connector_rust::binlog_parser::BinlogParser;
use mysql_binlog_connector_rust::binlog_stream::BinlogStream;
use mysql_binlog_connector_rust::command::authenticator::Authenticator;
use mysql_binlog_connector_rust::command::command_util::CommandUtil;

use super::gtid_position::MariadbGtidPosition;

/// Network read timeout of a session.
const TIMEOUT_SECS: u64 = 60;

/// Open a dump of the binlog after `position` on the server of `dsn`, as
/// replica `server_id`, with server heartbeats every `heartbeat`.
pub(crate) async fn open_dump(
    dsn: &str,
    server_id: u64,
    position: &MariadbGtidPosition,
    heartbeat: Duration,
) -> Result<BinlogStream, String> {
    let state = mariadb_connect_state(&position.to_string())
        .map_err(|e| e.to_string())?;
    let tls = crate::mysql::mysql_tls::binlog_tls(dsn)?;
    let mut channel = Authenticator::new(dsn, TIMEOUT_SECS, None)
        .map_err(|e| e.to_string())?
        .with_tls(tls)
        .connect()
        .await
        .map_err(|e| e.to_string())?;
    let checksum = CommandUtil::fetch_binlog_checksum(&mut channel)
        .await
        .map_err(|e| e.to_string())?;
    CommandUtil::setup_binlog_connection(&mut channel)
        .await
        .map_err(|e| e.to_string())?;
    CommandUtil::enable_heartbeat(&mut channel, heartbeat.as_secs().max(1))
        .await
        .map_err(|e| e.to_string())?;
    CommandUtil::dump_binlog_mariadb(&mut channel, server_id, &state)
        .await
        .map_err(|e| e.to_string())?;
    Ok(BinlogStream {
        channel,
        parser: BinlogParser::new(checksum.get_length()),
    })
}
