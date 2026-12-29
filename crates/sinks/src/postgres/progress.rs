//! The sink's progress row in the target database: the source position of
//! the last committed batch, and the fence of the server that may write.
//!
//! The claim at start increments the fence and reads the position. Every
//! batch transaction ends with an update of the row that holds only while
//! the fence is the claimed one: a server that was taken over (a newer claim
//! incremented the fence) fails its next commit and writes nothing. Under
//! READ COMMITTED, an update that waits for a newer claim's row lock reads
//! the new fence after the claim commits, so the race has one winner.

use tokio_postgres::{GenericClient, Transaction};

use super::apply::quote_ident;

/// The progress table as `"schema"."table"`, from `schema.table`.
pub(crate) fn qualified(progress_table: &str) -> Result<String, String> {
    let mut parts = progress_table.splitn(2, '.');
    match (parts.next(), parts.next()) {
        (Some(s), Some(t)) if !s.is_empty() && !t.is_empty() => {
            Ok(format!("{}.{}", quote_ident(s), quote_ident(t)))
        }
        _ => Err(format!(
            "progress_table {progress_table:?} must be schema.table"
        )),
    }
}

/// The claimed position: the fence and the last committed checkpoint and
/// watermark (none before the first commit).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Claim {
    pub fence: i64,
    pub checkpoint: Option<Vec<u8>>,
    pub watermark: Option<Vec<u8>>,
}

/// A commit refused: another server claimed the progress row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Fenced;

pub(crate) fn create_sql(table: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {table} (\
         pipeline text NOT NULL, \
         sink text NOT NULL, \
         checkpoint bytea, \
         watermark bytea, \
         fence bigint NOT NULL, \
         updated_at timestamptz NOT NULL DEFAULT now(), \
         PRIMARY KEY (pipeline, sink))"
    )
}

/// Creates the table when missing and claims the row of `(pipeline, sink)`:
/// the fence goes up by one.
pub(crate) async fn claim(
    client: &impl GenericClient,
    table: &str,
    pipeline: &str,
    sink: &str,
) -> Result<Claim, tokio_postgres::Error> {
    client.batch_execute(&create_sql(table)).await?;
    let row = client
        .query_one(
            &format!(
                "INSERT INTO {table} AS p (pipeline, sink, fence) \
                 VALUES ($1, $2, 1) \
                 ON CONFLICT (pipeline, sink) DO UPDATE SET fence = p.fence + 1 \
                 RETURNING fence, checkpoint, watermark"
            ),
            &[&pipeline, &sink],
        )
        .await?;
    Ok(Claim {
        fence: row.get(0),
        checkpoint: row.get(1),
        watermark: row.get(2),
    })
}

/// The last statement of a batch transaction: the new position, written
/// only while `fence` is still the row's.
pub(crate) async fn commit(
    tx: &Transaction<'_>,
    table: &str,
    pipeline: &str,
    sink: &str,
    fence: i64,
    checkpoint: &[u8],
    watermark: Option<&[u8]>,
) -> Result<Result<(), Fenced>, tokio_postgres::Error> {
    let n = tx
        .execute(
            &format!(
                "UPDATE {table} SET checkpoint = $1, watermark = $2, \
                 updated_at = now() \
                 WHERE pipeline = $3 AND sink = $4 AND fence = $5"
            ),
            &[&checkpoint, &watermark, &pipeline, &sink, &fence],
        )
        .await?;
    Ok(if n == 1 { Ok(()) } else { Err(Fenced) })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_progress_table_must_be_schema_dot_table() {
        assert_eq!(
            qualified("public.deltaforge_progress").unwrap(),
            "\"public\".\"deltaforge_progress\""
        );
        assert!(qualified("progress").is_err());
        assert!(qualified(".t").is_err());
    }
}
