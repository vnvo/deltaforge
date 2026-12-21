use std::time::Duration;

use crate::{
    binlog_error::BinlogError,
    binlog_parser::BinlogParser,
    binlog_stream::BinlogStream,
    command::{authenticator::Authenticator, command_util::CommandUtil},
    network::packet_channel::KeepAliveConfig,
};

pub enum StartPosition {
    BinlogPosition(String, u32),
    Gtid(String),
    Latest,
    /// DeltaForge patch: a MariaDB GTID position (`domain-server-seq`, one
    /// per domain, comma separated; empty: the start of the binlog), see
    /// [`BinlogClient::mariadb_gtid`].
    MariadbGtid(String),
}

#[derive(Default)]
pub struct BinlogClient {
    /// MySQL server connection URL in format "mysql://user:password@host:port"
    pub url: String,
    /// Name of the binlog file to start replication from, e.g. "mysql-bin.000001"
    /// Only used when gtid_enabled is false
    pub binlog_filename: String,
    /// Position in the binlog file to start replication from
    pub binlog_position: u32,
    /// Unique identifier for this replication client
    /// Must be different from other clients connected to the same MySQL server
    pub server_id: u64,
    /// Whether to enable GTID mode for replication
    pub gtid_enabled: bool,
    /// GTID set in format "uuid:1-100,uuid2:1-200"
    /// Only used when gtid_enabled is true
    pub gtid_set: String,
    /// GTID mode only (DeltaForge patch): the binlog file and offset at which
    /// the server starts the dump, sent with `gtid_set`. The server still
    /// skips the transactions in `gtid_set`. `None` (the default) sends no
    /// file name and offset 4, so the server picks the first file not covered
    /// by `gtid_set` and reads it from its start, as before. The position
    /// must be a transaction boundary the caller has observed in a stream
    /// and validates when the dump opens.
    pub gtid_start: Option<(String, u32)>,
    /// DeltaForge patch: MariaDB GTID mode. The dump starts after this
    /// position (`@slave_connect_state`, MariaDB's GTID dump protocol over
    /// COM_BINLOG_DUMP) and sends MariaDB GTID events
    /// (`@mariadb_slave_capability=4`). The server refuses a GTID of a
    /// domain it has that is not in its binlog, but it accepts a domain it
    /// has never had and sends a domain out of sequence order: the caller
    /// checks both. The binlog file, position and `gtid_enabled` are not
    /// used. Only the canonical text of [`mariadb_connect_state`] is sent.
    pub mariadb_gtid: Option<String>,
    /// Heartbeat interval in seconds
    /// Server will send a heartbeat event if no binlog events are received within this interval
    /// If heartbeat_interval_secs=0, server won't send heartbeat events
    pub heartbeat_interval_secs: u64,
    /// Network operation timeout in seconds
    /// Maximum wait time for operations like connection establishment and data reading
    /// If timeout_secs=0, the default value(60) will be used
    pub timeout_secs: u64,

    /// TCP keepalive idle time in seconds
    /// The time period after which the first keepalive packet is sent if no data has been exchanged between the two endpoints
    /// If keepalive_idle_secs=0, TCP keepalive will not be enabled
    pub keepalive_idle_secs: u64,
    /// TCP keepalive interval time in seconds
    /// The time period between keepalive packets if the connection is still active
    /// If keepalive_interval_secs=0, TCP keepalive will not be enabled
    pub keepalive_interval_secs: u64,
}

const MIN_BINLOG_POSITION: u32 = 4;

impl BinlogClient {
    pub fn new(url: &str, server_id: u64, position: StartPosition) -> Self {
        let mut client = Self {
            url: url.to_string(),
            server_id,
            timeout_secs: 60,
            ..Default::default()
        };
        match position {
            StartPosition::BinlogPosition(binlog_filename, binlog_position) => {
                client.binlog_filename = binlog_filename.to_string();
                client.binlog_position = binlog_position;
            }
            StartPosition::Gtid(gtid_set) => {
                client.gtid_set = gtid_set.to_string();
                client.gtid_enabled = true;
            }
            StartPosition::Latest => {}
            StartPosition::MariadbGtid(pos) => client.mariadb_gtid = Some(pos),
        }
        client
    }

    pub fn with_master_heartbeat(self, heartbeat_interval: Duration) -> Self {
        Self {
            heartbeat_interval_secs: heartbeat_interval.as_secs(),
            ..self
        }
    }

    pub fn with_read_timeout(self, timeout: Duration) -> Self {
        Self {
            timeout_secs: timeout.as_secs(),
            ..self
        }
    }

    pub fn with_keepalive(self, keepalive_idle: Duration, keepalive_interval: Duration) -> Self {
        Self {
            keepalive_idle_secs: keepalive_idle.as_secs(),
            keepalive_interval_secs: keepalive_interval.as_secs(),
            ..self
        }
    }

    pub async fn connect(&mut self) -> Result<BinlogStream, BinlogError> {
        // Checked before anything is sent.
        let mariadb_gtid = match &self.mariadb_gtid {
            Some(pos) => Some(mariadb_connect_state(pos)?),
            None => None,
        };
        // init connect
        let timeout_secs = if self.timeout_secs > 0 {
            self.timeout_secs
        } else {
            60
        };
        let mut authenticator =
            Authenticator::new(&self.url, timeout_secs, self.build_keepalive_config())?;
        let mut channel = authenticator.connect().await?;

        if mariadb_gtid.is_some() {
            // MariaDB GTID mode: the server picks the file from the position.
        } else if self.gtid_enabled {
            if self.gtid_set.is_empty() {
                let (_, _, gtid_set) = CommandUtil::fetch_binlog_info(&mut channel).await?;
                self.gtid_set = gtid_set;
            }
        } else {
            // fetch binlog info
            if self.binlog_filename.is_empty() {
                let (binlog_filename, binlog_position, _) =
                    CommandUtil::fetch_binlog_info(&mut channel).await?;
                self.binlog_filename = binlog_filename;
                self.binlog_position = binlog_position;
            }

            if self.binlog_position < MIN_BINLOG_POSITION {
                self.binlog_position = MIN_BINLOG_POSITION;
            }
        }

        // fetch binlog checksum
        let binlog_checksum = CommandUtil::fetch_binlog_checksum(&mut channel).await?;

        // setup connection
        CommandUtil::setup_binlog_connection(&mut channel).await?;

        if self.heartbeat_interval_secs > 0 {
            CommandUtil::enable_heartbeat(&mut channel, self.heartbeat_interval_secs).await?;
        }

        // dump binlog
        match &mariadb_gtid {
            Some(state) => {
                CommandUtil::dump_binlog_mariadb(&mut channel, self.server_id, state).await?
            }
            None => CommandUtil::dump_binlog(&mut channel, self).await?,
        }

        // list for binlog
        let parser = BinlogParser::new(binlog_checksum.get_length());

        Ok(BinlogStream { channel, parser })
    }

    fn build_keepalive_config(&self) -> Option<KeepAliveConfig> {
        if self.keepalive_idle_secs == 0 || self.keepalive_interval_secs == 0 {
            return None;
        }

        Some(KeepAliveConfig {
            keepidle_secs: self.keepalive_idle_secs,
            keepintvl_secs: self.keepalive_interval_secs,
        })
    }
}

/// DeltaForge patch: the canonical text of a MariaDB GTID position
/// (`domain-server-seq`, comma separated, at most one GTID per domain;
/// empty for the start of the binlog). Anything else is refused: the text is
/// sent in a SQL statement.
pub fn mariadb_connect_state(pos: &str) -> Result<String, BinlogError> {
    let bad = || BinlogError::UnexpectedData(format!("not a MariaDB GTID position: {pos:?}"));
    let mut domains = std::collections::BTreeSet::new();
    let mut parts = Vec::new();
    for part in pos.split(',').map(str::trim).filter(|p| !p.is_empty()) {
        let mut it = part.split('-');
        let (Some(d), Some(s), Some(n), None) = (it.next(), it.next(), it.next(), it.next()) else {
            return Err(bad());
        };
        let digits = |x: &str| !x.is_empty() && x.bytes().all(|b| b.is_ascii_digit());
        if !(digits(d) && digits(s) && digits(n)) {
            return Err(bad());
        }
        let domain: u32 = d.parse().map_err(|_| bad())?;
        let server: u32 = s.parse().map_err(|_| bad())?;
        let seq: u64 = n.parse().map_err(|_| bad())?;
        if !domains.insert(domain) {
            return Err(bad());
        }
        parts.push(format!("{domain}-{server}-{seq}"));
    }
    Ok(parts.join(","))
}

#[cfg(test)]
mod mariadb_tests {
    use super::*;

    #[test]
    fn a_mariadb_position_is_sent_in_its_canonical_text() {
        assert_eq!(
            mariadb_connect_state("0-7-3, 5-7-01").unwrap(),
            "0-7-3,5-7-1"
        );
        assert_eq!(mariadb_connect_state("").unwrap(), "");
    }

    #[test]
    fn anything_but_a_mariadb_position_is_refused() {
        for bad in [
            "0-7",
            "0-7-3-4",
            "0-7-x",
            "0-7-3,0-8-4",
            "0-7-3'; DROP TABLE t; --",
            "-1-7-3",
            "4294967296-7-3",
            "uuid:1-5",
        ] {
            assert!(mariadb_connect_state(bad).is_err(), "{bad}");
        }
    }
}
