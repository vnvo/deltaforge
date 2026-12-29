//! The sink's progress row in the target (InnoDB): the source position of
//! the last committed batch and the fence of the server that may write
//! (see [`crate::postgres::progress`] for the model). The connection counts
//! found rows, so the fenced update reports 1 also when nothing changed.

use mysql_async::prelude::Queryable;
use mysql_async::{Conn, TxOpts};

use super::sql::quote_ident;

/// The progress table as `` `db`.`table` ``, and its database.
pub(crate) fn qualified(
    progress_table: &str,
) -> Result<(String, String), String> {
    match progress_table.split_once('.') {
        Some((d, t)) if !d.is_empty() && !t.is_empty() => Ok((
            format!("{}.{}", quote_ident(d), quote_ident(t)),
            d.to_string(),
        )),
        _ => Err(format!(
            "progress_table {progress_table:?} must be database.table"
        )),
    }
}

pub(crate) fn create_sql(table: &str, database: &str) -> [String; 2] {
    [
        format!("CREATE DATABASE IF NOT EXISTS {}", quote_ident(database)),
        format!(
            "CREATE TABLE IF NOT EXISTS {table} (\
             pipeline VARCHAR(190) NOT NULL, \
             sink VARCHAR(190) NOT NULL, \
             checkpoint LONGBLOB, \
             watermark LONGBLOB, \
             fence BIGINT NOT NULL, \
             updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6), \
             PRIMARY KEY (pipeline, sink)) ENGINE=InnoDB"
        ),
    ]
}

/// The claimed fence and the last committed checkpoint and watermark.
pub(crate) type Claim = (i64, Option<Vec<u8>>, Option<Vec<u8>>);

/// Creates the table when missing and claims the row: the fence goes up by
/// one, in one transaction with the read of the position.
pub(crate) async fn claim(
    conn: &mut Conn,
    table: &str,
    database: &str,
    pipeline: &str,
    sink: &str,
) -> mysql_async::Result<Claim> {
    for sql in create_sql(table, database) {
        conn.query_drop(sql).await?;
    }
    let mut tx = conn.start_transaction(TxOpts::default()).await?;
    tx.exec_drop(
        format!(
            "INSERT INTO {table} (pipeline, sink, fence) VALUES (?, ?, 1) \
             ON DUPLICATE KEY UPDATE fence = fence + 1"
        ),
        (pipeline, sink),
    )
    .await?;
    let row: Option<Claim> = tx
        .exec_first(
            format!("SELECT fence, checkpoint, watermark FROM {table} WHERE pipeline = ? AND sink = ?"),
            (pipeline, sink),
        )
        .await?;
    tx.commit().await?;
    Ok(row.expect("the claimed row exists"))
}

/// The fenced update of the position, the last statement of a batch
/// transaction: true when this server still holds the fence.
pub(crate) async fn commit(
    tx: &mut mysql_async::Transaction<'_>,
    table: &str,
    pipeline: &str,
    sink: &str,
    fence: i64,
    checkpoint: &[u8],
    watermark: &[u8],
) -> mysql_async::Result<bool> {
    tx.exec_drop(
        format!(
            "UPDATE {table} SET checkpoint = ?, watermark = ?, \
             updated_at = CURRENT_TIMESTAMP(6) \
             WHERE pipeline = ? AND sink = ? AND fence = ?"
        ),
        (checkpoint, watermark, pipeline, sink, fence),
    )
    .await?;
    Ok(tx.affected_rows() == 1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_progress_table_is_database_dot_table() {
        assert_eq!(
            qualified("deltaforge.deltaforge_progress").unwrap(),
            (
                "`deltaforge`.`deltaforge_progress`".into(),
                "deltaforge".into()
            )
        );
        assert!(qualified("progress").is_err());
    }
}
