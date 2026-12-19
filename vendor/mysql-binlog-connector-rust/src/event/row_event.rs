use std::io::Cursor;

use byteorder::{LittleEndian, ReadBytesExt};

use serde::{Deserialize, Serialize};

use crate::{
    binlog_error::BinlogError,
    column::{column_type::ColumnType, column_value::ColumnValue},
    ext::cursor_ext::CursorExt,
};

use super::table_map_event::TableMapEvent;

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct RowEvent {
    pub column_values: Vec<ColumnValue>,
}

impl RowEvent {
    /// One row image: a null bit per included column, then the included
    /// non-NULL columns' values. `column_values` holds one value per
    /// included column, in column order (a partial image under
    /// `binlog_row_image` MINIMAL or NOBLOB holds fewer than the table).
    pub fn parse(
        cursor: &mut Cursor<&Vec<u8>>,
        table_map_event: &TableMapEvent,
        included_columns: &[bool],
    ) -> Result<Self, BinlogError> {
        Self::parse_image(cursor, table_map_event, included_columns, false)
    }

    /// DeltaForge patch: a PARTIAL_UPDATE_ROWS after image. It starts with
    /// `value_options` (packed); when PARTIAL_JSON_UPDATES (bit 0) is set,
    /// one bit per included JSON column follows, set for a column in
    /// partial form ([`ColumnValue::JsonDiff`]).
    pub fn parse_partial_after(
        cursor: &mut Cursor<&Vec<u8>>,
        table_map_event: &TableMapEvent,
        included_columns: &[bool],
    ) -> Result<Self, BinlogError> {
        Self::parse_image(cursor, table_map_event, included_columns, true)
    }

    fn parse_image(
        cursor: &mut Cursor<&Vec<u8>>,
        table_map_event: &TableMapEvent,
        included_columns: &[bool],
        value_options: bool,
    ) -> Result<Self, BinlogError> {
        let json =
            |i: usize| table_map_event.column_types.get(i).copied() == Some(ColumnType::Json as u8);
        let mut partial_json: Vec<bool> = Vec::new();
        if value_options {
            let options = cursor.read_packed_number()?;
            if options & !1 != 0 {
                return Err(BinlogError::UnexpectedData(format!(
                    "row value options {options:#x}"
                )));
            }
            if options & 1 != 0 {
                let n = included_columns
                    .iter()
                    .enumerate()
                    .filter(|(i, inc)| **inc && json(*i))
                    .count();
                partial_json = cursor.read_bits(n, false)?;
            }
        }
        let mut json_index = 0;
        let included = included_columns.iter().filter(|i| **i).count();
        let null_columns = cursor.read_bits(included, false)?;
        let mut column_values = Vec::with_capacity(included);
        let columns = included_columns
            .iter()
            .enumerate()
            .filter(|(_, inc)| **inc)
            .map(|(i, _)| i);
        for (index, i) in columns.enumerate() {
            if i >= table_map_event.column_types.len() {
                return Err(BinlogError::UnexpectedData(format!(
                    "row image column {i} beyond the table map's {}",
                    table_map_event.column_types.len()
                )));
            }
            let partial = if json(i) {
                json_index += 1;
                partial_json.get(json_index - 1).copied().unwrap_or(false)
            } else {
                false
            };
            if null_columns[index] {
                column_values.push(ColumnValue::None);
                continue;
            }

            let column_meta = table_map_event.column_metas[i];
            if partial {
                let size = cursor.read_uint::<LittleEndian>(column_meta as usize)? as usize;
                let bytes = cursor.read_bytes(size)?;
                column_values.push(ColumnValue::JsonDiff(
                    crate::column::column_value::JsonDiff::parse_all(&bytes)?,
                ));
                continue;
            }
            let mut column_type = table_map_event.column_types[i];
            let mut column_length = column_meta;

            if column_type == ColumnType::String as u8 && column_meta >= 256 {
                (column_type, column_length) =
                    ColumnType::parse_string_column_meta(column_meta, column_type)?;
            }

            let col_value = ColumnValue::parse(
                cursor,
                ColumnType::from_code(column_type),
                column_meta,
                column_length,
            )?;
            column_values.push(col_value);
        }

        Ok(Self { column_values })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ints(n: usize) -> TableMapEvent {
        TableMapEvent {
            table_id: 1,
            database_name: "d".into(),
            table_name: "t".into(),
            column_types: vec![ColumnType::Long as u8; n],
            column_metas: vec![0; n],
            null_bits: vec![true; n],
            table_metadata: None,
        }
    }

    /// MySQL writes one null bit per included column (a partial row image
    /// under `binlog_row_image` MINIMAL or NOBLOB) and only the included
    /// columns' values.
    #[test]
    fn a_partial_image_holds_only_its_included_columns() {
        let tm = ints(10);
        let mut included = vec![false; 10];
        included[0] = true;
        included[9] = true;
        // Null bitmap (2 bits, 1 byte): column 9 is NULL. Then column 0.
        let mut bytes = vec![0b10u8];
        bytes.extend(7i32.to_le_bytes());
        bytes.extend(42i32.to_le_bytes()); // the next row's data
        let mut cursor = Cursor::new(&bytes);
        let row = RowEvent::parse(&mut cursor, &tm, &included).unwrap();
        assert_eq!(
            row.column_values,
            vec![ColumnValue::Long(7), ColumnValue::None]
        );
        assert_eq!(cursor.position(), 5, "the next row starts after this one");
    }

    #[test]
    fn a_full_image_holds_every_column() {
        let tm = ints(3);
        let mut bytes = vec![0b010u8];
        bytes.extend(1i32.to_le_bytes());
        bytes.extend(3i32.to_le_bytes());
        let mut cursor = Cursor::new(&bytes);
        let row = RowEvent::parse(&mut cursor, &tm, &[true; 3]).unwrap();
        assert_eq!(
            row.column_values,
            vec![
                ColumnValue::Long(1),
                ColumnValue::None,
                ColumnValue::Long(3)
            ]
        );
    }
}
