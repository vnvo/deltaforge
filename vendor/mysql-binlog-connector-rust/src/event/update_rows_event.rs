use std::sync::Arc;
use std::{collections::HashMap, io::Cursor};

use serde::{Deserialize, Serialize};

use crate::{binlog_error::BinlogError, ext::cursor_ext::CursorExt};

use super::{event_header::EventHeader, row_event::RowEvent, table_map_event::TableMapEvent};

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct UpdateRowsEvent {
    pub table_id: u64,
    pub included_columns_before: Vec<bool>,
    pub included_columns_after: Vec<bool>,
    pub rows: Vec<(RowEvent, RowEvent)>,
}

impl UpdateRowsEvent {
    pub fn parse(
        cursor: &mut Cursor<&Vec<u8>>,
        table_map_event_by_table_id: &mut HashMap<u64, Arc<TableMapEvent>>,
        row_event_version: u8,
    ) -> Result<Self, BinlogError> {
        Self::parse_with(
            cursor,
            table_map_event_by_table_id,
            row_event_version,
            false,
        )
    }

    /// DeltaForge patch: `partial` parses a PARTIAL_UPDATE_ROWS event (its
    /// after images carry value options, see
    /// [`RowEvent::parse_partial_after`]).
    pub fn parse_with(
        cursor: &mut Cursor<&Vec<u8>>,
        table_map_event_by_table_id: &mut HashMap<u64, Arc<TableMapEvent>>,
        row_event_version: u8,
        partial: bool,
    ) -> Result<Self, BinlogError> {
        let (table_id, column_count, included_columns_before) =
            EventHeader::parse_rows_event_common_header(cursor, row_event_version)?;
        let included_columns_after = cursor.read_bits(column_count, false)?;
        let table_map_event = table_map_event_by_table_id
            .get(&table_id)
            .ok_or(BinlogError::UnmappedTableId(table_id))?;

        let mut rows: Vec<(RowEvent, RowEvent)> = Vec::new();
        while cursor.available() > 0 {
            let before = RowEvent::parse(cursor, table_map_event, &included_columns_before)?;
            let after = if partial {
                RowEvent::parse_partial_after(cursor, table_map_event, &included_columns_after)?
            } else {
                RowEvent::parse(cursor, table_map_event, &included_columns_after)?
            };
            rows.push((before, after));
        }

        Ok(Self {
            table_id,
            included_columns_before,
            included_columns_after,
            rows,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::column::column_value::{ColumnValue, JsonDiff, JsonDiffOp};

    fn unhex(s: &str) -> Vec<u8> {
        s.split_whitespace()
            .map(|b| u8::from_str_radix(b, 16).unwrap())
            .collect()
    }

    /// Bodies MySQL 8.4 wrote (`binlog_row_value_options=PARTIAL_JSON`,
    /// row image FULL) for `t (id INT PRIMARY KEY, j JSON, k INT, j2 JSON)`
    /// and `UPDATE t SET j = JSON_SET(j, '$.zz', 'new'), j = JSON_REMOVE(j,
    /// '$.arr[1]') WHERE id = 1`.
    const TABLE_MAP: &str =
        "55 00 00 00 00 00 01 00 01 64 00 01 74 00 04 03 f5 03 f5 02 04 04 0e 01 01 00";
    const PARTIAL: &str = "55 00 00 00 00 00 01 00 02 00 04 ff ff 00 01 00 00 00 5f 00 00 00 00 03 00 5e 00 19 00 01 00 1a 00 03 00 1d 00 03 00 05 02 00 02 20 00 0c 2d 00 61 61 72 72 70 61 64 03 00 0d 00 05 01 00 05 02 00 05 03 00 30 30 31 32 33 34 35 36 37 38 39 61 62 63 64 65 66 30 31 32 33 34 35 36 37 38 39 61 62 63 64 65 66 30 31 32 33 34 35 36 37 38 39 61 62 63 64 65 66 05 00 00 00 08 00 00 00 02 01 00 07 00 05 01 00 01 03 00 01 00 00 00 16 00 00 00 01 04 24 2e 7a 7a 05 0c 03 6e 65 77 02 08 24 2e 61 72 72 5b 31 5d 05 00 00 00 00 00 00 00";

    #[test]
    fn a_partial_json_update_from_mysql_parses_into_diffs() {
        let tm_bytes = unhex(TABLE_MAP);
        let tm = TableMapEvent::parse(&mut Cursor::new(&tm_bytes)).unwrap();
        let mut maps = HashMap::from([(tm.table_id, Arc::new(tm))]);
        let body = unhex(PARTIAL);
        let mut cursor = Cursor::new(&body);
        let ev = UpdateRowsEvent::parse_with(&mut cursor, &mut maps, 2, true).unwrap();
        assert_eq!(
            cursor.position() as usize,
            body.len(),
            "the whole body is read"
        );
        assert_eq!(ev.rows.len(), 1);
        let (before, after) = &ev.rows[0];
        assert!(matches!(&before.column_values[1], ColumnValue::Json(b) if b.len() == 0x5f));
        assert_eq!(after.column_values[0], ColumnValue::Long(1));
        assert_eq!(
            after.column_values[1],
            ColumnValue::JsonDiff(vec![
                JsonDiff {
                    op: JsonDiffOp::Insert,
                    path: "$.zz".into(),
                    value: Some(vec![0x0c, 0x03, b'n', b'e', b'w']),
                },
                JsonDiff {
                    op: JsonDiffOp::Remove,
                    path: "$.arr[1]".into(),
                    value: None
                },
            ])
        );
        assert_eq!(after.column_values[2], ColumnValue::Long(5));
        // j2 did not change: partial form with no diff.
        assert_eq!(after.column_values[3], ColumnValue::JsonDiff(vec![]));
    }
}
