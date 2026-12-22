//! MariaDB catalog reads and the bracketed schema capture
//! (docs/specs/mariadb-design.md, section 9).
//!
//! A DDL holds an exclusive metadata lock on its table from the table
//! change until after its binlog write, and an information_schema read of
//! the table waits for that lock when its session holds no other locks. So
//! a read between two reads of `@@gtid_binlog_pos` (b, then a) shows the
//! table as of some binlog position p with b <= p <= a. With other locks
//! held, the server skips the table with a warning (1684) instead of
//! waiting: a read with any warning is invalid.

use std::time::Duration;

use deltaforge_core::{SourceError, SourceResult};
use mysql_async::prelude::Queryable;
use mysql_async::{Conn, Row};

use super::gtid_position::MariadbGtidPosition;
use crate::mysql::MySqlTableSchema;
use crate::mysql::mysql_schema_loader::column_from_row;

/// One table's catalog read.
#[derive(Debug, Clone, PartialEq)]
pub enum TableRead {
    Found(MySqlTableSchema),
    /// The catalog has no columns for the table.
    Missing,
    /// The server returned warnings: the read is not the table's state.
    Invalid {
        warnings: u64,
    },
}

/// A capture: the table read between the binlog positions `before` and
/// `after`.
#[derive(Debug, Clone, PartialEq)]
pub struct Captured {
    pub before: MariadbGtidPosition,
    pub after: MariadbGtidPosition,
    /// `None`: the table did not exist.
    pub schema: Option<MySqlTableSchema>,
}

fn query_error(e: mysql_async::Error) -> SourceError {
    SourceError::Other(e.into())
}

const COLUMNS: &str = r#"
    SELECT
        COLUMN_NAME,
        COLUMN_TYPE,
        DATA_TYPE,
        IS_NULLABLE,
        ORDINAL_POSITION,
        COLUMN_DEFAULT,
        EXTRA,
        COLUMN_COMMENT,
        CHARACTER_MAXIMUM_LENGTH,
        NUMERIC_PRECISION,
        NUMERIC_SCALE,
        CHARACTER_OCTET_LENGTH,
        DATETIME_PRECISION,
        CHARACTER_SET_NAME,
        (SELECT a.ID
         FROM INFORMATION_SCHEMA.COLLATION_CHARACTER_SET_APPLICABILITY a
         WHERE a.FULL_COLLATION_NAME = c.COLLATION_NAME) AS COLLATION_ID
    FROM INFORMATION_SCHEMA.COLUMNS c
    WHERE c.TABLE_SCHEMA = ? AND c.TABLE_NAME = ?
    ORDER BY ORDINAL_POSITION
"#;

const PRIMARY_KEY: &str = r#"
    SELECT COLUMN_NAME
    FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE
    WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND CONSTRAINT_NAME = 'PRIMARY'
    ORDER BY ORDINAL_POSITION
"#;

const KEY_PREFIX: &str = r#"
    SELECT COLUMN_NAME, SUB_PART
    FROM INFORMATION_SCHEMA.STATISTICS
    WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?
      AND INDEX_NAME = 'PRIMARY' AND SUB_PART IS NOT NULL
"#;

const TABLE_METADATA: &str = r#"
    SELECT ENGINE, TABLE_COLLATION
    FROM INFORMATION_SCHEMA.TABLES
    WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?
"#;

/// Every check of the table (column and table level), as the server prints
/// them.
const CHECKS: &str = r#"
    SELECT CHECK_CLAUSE
    FROM INFORMATION_SCHEMA.CHECK_CONSTRAINTS
    WHERE CONSTRAINT_SCHEMA = ? AND TABLE_NAME = ?
"#;

/// The column a check makes MariaDB JSON: exactly `json_valid(`col`)` (the
/// server's form of the JSON type's check and of a user's equal check).
/// Any other clause (`json_valid(c) OR c IS NULL`) proves nothing.
fn json_checked(clause: &str) -> Option<String> {
    let quoted = clause.strip_prefix("json_valid(`")?.strip_suffix("`)")?;
    let mut name = String::with_capacity(quoted.len());
    let mut chars = quoted.chars();
    while let Some(c) = chars.next() {
        if c == '`' {
            // Inside the quotes a backtick is doubled.
            if chars.next() != Some('`') {
                return None;
            }
        }
        name.push(c);
    }
    Some(name)
}

/// Run one catalog query and the warning count of it.
async fn read(
    conn: &mut Conn,
    sql: &str,
    db: &str,
    table: &str,
) -> SourceResult<(Vec<Row>, u64)> {
    let rows: Vec<Row> =
        conn.exec(sql, (db, table)).await.map_err(query_error)?;
    let warnings: Option<u64> = conn
        .query_first("SELECT @@warning_count")
        .await
        .map_err(query_error)?;
    Ok((rows, warnings.unwrap_or(u64::MAX)))
}

/// The catalog state of `db`.`table`, by name (each query looks the table
/// up by its names; no catalog scan). Five queries: a DDL between two of
/// them is caught by the capture's interval (see [`capture`]).
pub async fn read_table(
    conn: &mut Conn,
    db: &str,
    table: &str,
) -> SourceResult<TableRead> {
    let (rows, w) = read(conn, COLUMNS, db, table).await?;
    if w > 0 {
        return Ok(TableRead::Invalid { warnings: w });
    }
    if rows.is_empty() {
        return Ok(TableRead::Missing);
    }
    let mut schema = MySqlTableSchema {
        columns: rows
            .into_iter()
            .map(|mut r| {
                let mut c = column_from_row(&mut r);
                // MariaDB's collation ids are not MySQL's: the decoder
                // takes the character set from its name.
                c.charset_name =
                    r.take("CHARACTER_SET_NAME").unwrap_or_default();
                c
            })
            .collect(),
        primary_key: Vec::new(),
        engine: None,
        charset: None,
        collation: None,
    };

    let (rows, w) = read(conn, PRIMARY_KEY, db, table).await?;
    if w > 0 {
        return Ok(TableRead::Invalid { warnings: w });
    }
    for mut r in rows {
        schema
            .primary_key
            .push(r.take("COLUMN_NAME").unwrap_or_default());
    }

    let (rows, w) = read(conn, KEY_PREFIX, db, table).await?;
    if w > 0 {
        return Ok(TableRead::Invalid { warnings: w });
    }
    for mut r in rows {
        let name: String = r.take("COLUMN_NAME").unwrap_or_default();
        let sub_part: Option<i64> = r.take("SUB_PART").unwrap_or_default();
        if let Some(c) = schema.columns.iter_mut().find(|c| c.name == name) {
            c.primary_key_prefix = sub_part;
        }
    }

    let (rows, w) = read(conn, TABLE_METADATA, db, table).await?;
    if w > 0 {
        return Ok(TableRead::Invalid { warnings: w });
    }
    if let Some(mut r) = rows.into_iter().next() {
        schema.engine = r.take("ENGINE").unwrap_or_default();
        schema.collation = r.take("TABLE_COLLATION").unwrap_or_default();
    }

    let (rows, w) = read(conn, CHECKS, db, table).await?;
    if w > 0 {
        return Ok(TableRead::Invalid { warnings: w });
    }
    for mut r in rows {
        let clause: String = r.take("CHECK_CLAUSE").unwrap_or_default();
        if let Some(name) = json_checked(&clause)
            && let Some(c) = schema.columns.iter_mut().find(|c| c.name == name)
        {
            c.json_check = true;
        }
    }
    Ok(TableRead::Found(schema))
}

/// The server's binlog position (`@@gtid_binlog_pos`).
pub async fn binlog_position(
    conn: &mut Conn,
) -> SourceResult<MariadbGtidPosition> {
    let text: Option<String> = conn
        .query_first("SELECT @@gtid_binlog_pos")
        .await
        .map_err(query_error)?;
    MariadbGtidPosition::parse(text.as_deref().unwrap_or_default()).map_err(
        |e| SourceError::Other(anyhow::anyhow!("@@gtid_binlog_pos: {e}")),
    )
}

/// Capture `db`.`table`: the binlog position, the catalog read, the binlog
/// position again, on `conn`. The connection must hold no locks and no
/// open transaction (else the server may skip the table): an open
/// transaction is refused. An invalid read is repeated up to `attempts`
/// times, `pause` apart, then refused.
pub async fn capture(
    conn: &mut Conn,
    db: &str,
    table: &str,
    attempts: u32,
    pause: Duration,
) -> SourceResult<Captured> {
    let open: Option<i64> = conn
        .query_first("SELECT @@in_transaction")
        .await
        .map_err(query_error)?;
    if open != Some(0) {
        return Err(SourceError::Other(anyhow::anyhow!(
            "a schema capture of {db}.{table} needs a connection without an \
             open transaction"
        )));
    }
    let mut last = 0;
    for attempt in 0..attempts.max(1) {
        if attempt > 0 {
            tokio::time::sleep(pause).await;
        }
        let before = binlog_position(conn).await?;
        let read = read_table(conn, db, table).await?;
        let after = binlog_position(conn).await?;
        let schema = match read {
            TableRead::Found(s) => Some(s),
            TableRead::Missing => None,
            TableRead::Invalid { warnings } => {
                last = warnings;
                continue;
            }
        };
        return Ok(Captured {
            before,
            after,
            schema,
        });
    }
    Err(SourceError::Other(anyhow::anyhow!(
        "the catalog read of {db}.{table} returned {last} warning(s) on each \
         of {attempts} attempts"
    )))
}

#[cfg(test)]
mod tests {
    use super::json_checked;

    #[test]
    fn only_the_exact_json_valid_check_names_a_column() {
        assert_eq!(json_checked("json_valid(`j`)"), Some("j".into()));
        assert_eq!(json_checked("json_valid(`a``b`)"), Some("a`b".into()));
        for other in [
            "json_valid(`j`) or `j` is null",
            "json_valid(`a`b`)",
            "json_valid(j)",
            "`j` > 0",
            "",
        ] {
            assert_eq!(json_checked(other), None, "{other}");
        }
    }
}
