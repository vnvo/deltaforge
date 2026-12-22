//! Preflight checks of a MariaDB source server: what the source refuses at
//! startup, found before a start, plus warnings.

use anyhow::{Context, Result};
use mysql_async::prelude::Queryable;

use crate::mysql::mysql_ddl_attribution::parse_server_version;
use crate::mysql::mysql_health::{
    PreflightReport, retention_on, size_and_engines,
};

/// The oldest supported MariaDB (as `parse_server_version` reads it).
use super::server::MIN_VERSION;

/// The release lines the source is tested on (major * 100 + minor).
const TESTED_LINES: [u32; 3] = [10_11, 11_04, 11_08];

/// Run the MariaDB preflight checks on the server of `dsn` and return the
/// report (callers decide what to do with hard errors).
pub async fn run_preflight<S: AsRef<str>>(
    dsn: &str,
    tables: &[(S, S)],
    max_parallel_tables: usize,
) -> Result<PreflightReport> {
    let opts = crate::mysql::connect_opts(dsn)
        .map_err(anyhow::Error::msg)
        .context("the source DSN")?;
    let mut conn = mysql_async::Conn::new(opts)
        .await
        .context("preflight: failed to connect")?;
    let report = run_preflight_on(&mut conn, tables, max_parallel_tables).await;
    conn.disconnect().await.ok();
    report
}

async fn run_preflight_on<S: AsRef<str>>(
    conn: &mut mysql_async::Conn,
    tables: &[(S, S)],
    max_parallel_tables: usize,
) -> Result<PreflightReport> {
    let mut report = PreflightReport {
        hard_errors: Vec::new(),
        warnings: Vec::new(),
        estimated_size_bytes: None,
        estimated_duration_secs: None,
        retention_secs: None,
    };

    let version: String = conn
        .query_first("SELECT VERSION()")
        .await
        .context("read the server version")?
        .unwrap_or_default();
    if let Some(refusal) = version_check(&version, &mut report.warnings) {
        report.hard_errors.push(refusal);
        return Ok(report);
    }

    let settings: Option<(i64, String, String, String, i64)> = conn
        .query_first(
            "SELECT @@log_bin, @@binlog_format, @@binlog_row_image, \
             @@binlog_row_metadata, @@GLOBAL.log_slave_updates",
        )
        .await
        .context("read the binlog settings")?;
    let Some((log_bin, format, image, metadata, slave_updates)) = settings
    else {
        report
            .hard_errors
            .push("the server returned no binlog settings".into());
        return Ok(report);
    };
    settings_check(
        Binlog {
            log_bin,
            format: &format,
            image: &image,
            metadata: &metadata,
            slave_updates,
        },
        &mut report,
    );
    if !report.hard_errors.is_empty() {
        return Ok(report);
    }

    report.retention_secs = retention_on(conn).await;
    if !tables.is_empty() {
        let total = size_and_engines(conn, tables, &mut report).await;
        report.apply_size_estimate(total, tables.len(), max_parallel_tables);
    }
    Ok(report)
}

/// A refusal of the server `version` (not MariaDB, or older than 10.11);
/// a warning when it is not a tested release line.
fn version_check(version: &str, warnings: &mut Vec<String>) -> Option<String> {
    if !version.contains("MariaDB") {
        return Some(format!(
            "the server is not MariaDB ({version}); use a `mysql` source for \
             MySQL"
        ));
    }
    let v = match parse_server_version(version) {
        Some(v) if v >= MIN_VERSION => v,
        _ => return Some(format!("MariaDB {version} is older than 10.11")),
    };
    if !TESTED_LINES.contains(&(v / 100)) {
        warnings.push(format!(
            "MariaDB {version} is not a tested release line (10.11, 11.4 \
             and 11.8 are)"
        ));
    }
    None
}

/// The server's binlog settings.
struct Binlog<'a> {
    log_bin: i64,
    format: &'a str,
    image: &'a str,
    metadata: &'a str,
    slave_updates: i64,
}

/// The binlog settings the source needs (hard errors) and recommends
/// (warnings).
fn settings_check(b: Binlog<'_>, report: &mut PreflightReport) {
    let Binlog {
        log_bin,
        format,
        image,
        metadata,
        slave_updates,
    } = b;
    if log_bin != 1 {
        report.hard_errors.push(
            "binary logging is disabled (log_bin=OFF); start the server with \
             --log-bin and --binlog-format=ROW"
                .into(),
        );
        return;
    }
    if format != "ROW" {
        report
            .hard_errors
            .push(format!("binlog_format is {format}, it must be ROW"));
    }
    if image != "FULL" {
        report
            .hard_errors
            .push(format!("binlog_row_image is {image}, it must be FULL"));
    }
    if slave_updates != 1 {
        report.hard_errors.push(
            "log_slave_updates is OFF: transactions this server applies \
             through replication (a channel configured now or later) would \
             not be in its binlog, so changes and schema changes would be \
             missed; start the server with --log-slave-updates"
                .into(),
        );
    }
    if metadata != "FULL" {
        report.warnings.push(format!(
            "binlog_row_metadata is {metadata}: a DDL of a captured table \
             that the source reads in its backlog (after a restart or a \
             pause) stops the source; with FULL it selects the recorded \
             table version and continues"
        ));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn report() -> PreflightReport {
        PreflightReport {
            hard_errors: Vec::new(),
            warnings: Vec::new(),
            estimated_size_bytes: None,
            estimated_duration_secs: None,
            retention_secs: None,
        }
    }

    #[test]
    fn only_mariadb_10_11_or_later_passes_and_untested_lines_warn() {
        let mut w = Vec::new();
        assert!(version_check("8.4.3", &mut w).is_some());
        assert!(version_check("10.6.20-MariaDB", &mut w).is_some());
        assert!(w.is_empty());
        for tested in
            ["10.11.20-MariaDB", "11.4.14-MariaDB-log", "11.8.10-MariaDB"]
        {
            assert_eq!(version_check(tested, &mut w), None, "{tested}");
        }
        assert!(w.is_empty(), "{w:?}");
        assert_eq!(version_check("11.2.6-MariaDB", &mut w), None);
        assert_eq!(w.len(), 1);
        assert!(w[0].contains("not a tested release line"), "{w:?}");
    }

    fn binlog<'a>(
        log_bin: i64,
        format: &'a str,
        image: &'a str,
        metadata: &'a str,
        slave_updates: i64,
    ) -> Binlog<'a> {
        Binlog {
            log_bin,
            format,
            image,
            metadata,
            slave_updates,
        }
    }

    #[test]
    fn binlog_settings_are_refused_or_warned() {
        let mut r = report();
        settings_check(binlog(1, "ROW", "FULL", "FULL", 1), &mut r);
        assert!(r.hard_errors.is_empty() && r.warnings.is_empty());

        let mut r = report();
        settings_check(binlog(0, "ROW", "FULL", "FULL", 1), &mut r);
        assert_eq!(r.hard_errors.len(), 1);
        assert!(r.hard_errors[0].contains("log_bin"));

        let mut r = report();
        settings_check(binlog(1, "MIXED", "MINIMAL", "FULL", 1), &mut r);
        assert_eq!(r.hard_errors.len(), 2, "{:?}", r.hard_errors);

        let mut r = report();
        settings_check(binlog(1, "ROW", "FULL", "FULL", 0), &mut r);
        assert_eq!(r.hard_errors.len(), 1, "{:?}", r.hard_errors);
        assert!(r.hard_errors[0].contains("log_slave_updates is OFF"));

        let mut r = report();
        settings_check(binlog(1, "ROW", "FULL", "NO_LOG", 1), &mut r);
        assert!(r.hard_errors.is_empty());
        assert_eq!(r.warnings.len(), 1);
        assert!(r.warnings[0].contains("binlog_row_metadata is NO_LOG"));
    }
}
