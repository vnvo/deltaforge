//! A table's schema at the binlog position its rows were read at
//! (docs/specs/mariadb-design.md, section 9): a bracketed catalog capture,
//! proven by the DDL reader to hold no DDL of the table between the rows
//! and the capture's end.

use std::time::Duration;

use deltaforge_core::{CheckpointOrder, SourceError, SourceResult};
use mysql_async::Conn;
use mysql_binlog_connector_rust::event::mariadb_event::MariadbGtid;

use super::catalog::{Captured, capture};
use super::ddl_index::Verdict;
use super::ddl_reader::DdlReader;
use super::gtid_position::MariadbGtidPosition;

/// The result of a proof.
#[derive(Debug, Clone, PartialEq)]
pub enum Proof {
    /// The captured shape is the table's shape at the rows' position.
    Proven(Captured),
    /// This DDL may change the table between the rows and the capture's
    /// end: the catalog has only a later shape.
    Changed {
        ddl: MariadbGtid,
        captured: Captured,
    },
}

/// Bounds of a proof.
#[derive(Debug, Clone, Copy)]
pub struct ProofLimits {
    /// Catalog reads before an invalid one (warnings) is refused.
    pub capture_attempts: u32,
    /// Pause between those reads.
    pub capture_pause: Duration,
    /// Wait for the DDL reader to reach the capture's end.
    pub reader_wait: Duration,
}

impl Default for ProofLimits {
    fn default() -> Self {
        Self {
            capture_attempts: 5,
            capture_pause: Duration::from_millis(100),
            reader_wait: Duration::from_secs(60),
        }
    }
}

/// The schema of `db`.`table` for rows read at `q`, captured on `conn` (no
/// open transaction, no locks). Not proven (an error) when the reader
/// stops, does not reach the capture in time, or does not cover `q`, or
/// when `q` is not in the capture's history.
pub async fn prove(
    reader: &DdlReader,
    conn: &mut Conn,
    db: &str,
    table: &str,
    q: &MariadbGtidPosition,
    limits: ProofLimits,
) -> SourceResult<Proof> {
    let captured = capture(
        conn,
        db,
        table,
        limits.capture_attempts,
        limits.capture_pause,
    )
    .await?;
    // The rows were in the binlog before the capture started.
    if !matches!(
        q.compare(&captured.before),
        CheckpointOrder::Before | CheckpointOrder::Equal
    ) {
        return Err(SourceError::Lineage {
            details: format!(
                "rows of {db}.{table} at {q} are not in the history of the \
                 server's position {}",
                captured.before
            )
            .into(),
        });
    }
    reader
        .wait_covering(&captured.after, limits.reader_wait)
        .await
        .map_err(|e| SourceError::Other(anyhow::anyhow!(e)))?;
    match reader.verdict(db, table, q, &captured.after) {
        Verdict::Proven => Ok(Proof::Proven(captured)),
        Verdict::Changed(ddl) => Ok(Proof::Changed { ddl, captured }),
        Verdict::Behind => Err(SourceError::Other(anyhow::anyhow!(
            "the DDL reader does not cover {q} to {}",
            captured.after
        ))),
    }
}
