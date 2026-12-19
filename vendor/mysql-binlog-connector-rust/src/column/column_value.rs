use super::column_type::ColumnType;
use crate::{binlog_error::BinlogError, ext::cursor_ext::CursorExt};
use byteorder::{BigEndian, LittleEndian, ReadBytesExt};
use serde::{Deserialize, Serialize};
use std::io::{Cursor, Read};

#[derive(Debug, Deserialize, Serialize, Clone, PartialEq)]
pub enum ColumnValue {
    None,
    // A 8 bit signed integer
    Tiny(i8),
    // A 16 bit signed integer
    Short(i16),
    // A 32 bit signed integer
    Long(i32),
    // A 64 bit signed integer
    LongLong(i64),
    // A 32 bit floating point number
    Float(f32),
    // A 64 bit floating point number
    Double(f64),
    // A decimal value
    Decimal(String),
    // A datatype to store a time value (a signed duration)
    Time(MysqlTime),
    // A datatype to store a date value (zero parts kept as stored)
    Date(MysqlDate),
    // A datatype containing timestamp values ranging from
    // '1000-01-01 00:00:00' to '9999-12-31 23:59:59'.
    DateTime(MysqlDateTime),
    // A datatype containing timestamp values ranging from
    // 1970-01-01 00:00:01' UTC to '2038-01-19 03:14:07' UTC.
    // MySQL converts TIMESTAMP values from the current time zone to UTC for storage,
    // and back from UTC to the current time zone for retrieval.
    // (This does not occur for other types such as DATETIME.)
    // refer: https://dev.mysql.com/doc/refman/8.0/en/datetime.html
    Timestamp(i64),
    // A datatype to store year with a range of 1901 to 2155,
    // refer: https://dev.mysql.com/doc/refman/8.0/en/year.html
    Year(u16),
    // A datatype for string values
    String(Vec<u8>),
    // A datatype containing binary large objects
    Blob(Vec<u8>),
    // A datatype containing a set of bit
    Bit(u64),
    // A user defined set type
    // refer: https://dev.mysql.com/doc/refman/8.0/en/set.html
    // A SET column can have a maximum of 64 distinct members.
    Set(u64),
    // A user defined enum type
    // refer: https://dev.mysql.com/doc/refman/8.0/en/enum.html
    // An ENUM column can have a maximum of 65,535 distinct elements.
    Enum(u32),
    Json(Vec<u8>),
    /// DeltaForge patch: a JSON column of a PARTIAL_UPDATE_ROWS after image
    /// in partial form (`binlog_row_value_options=PARTIAL_JSON`): the
    /// changes to apply, in order, to the column's before value. Empty: the
    /// column did not change.
    JsonDiff(Vec<JsonDiff>),
}

/// DeltaForge patch: one change of a partial JSON update.
#[derive(Debug, Deserialize, Serialize, Clone, PartialEq, Eq)]
pub struct JsonDiff {
    pub op: JsonDiffOp,
    /// The JSON path MySQL wrote (`$.a`, `$.arr[1]`, `$."a b"`).
    pub path: String,
    /// The new value as MySQL binary JSON (`None` for a removal).
    pub value: Option<Vec<u8>>,
}

/// DeltaForge patch: a partial JSON update's operation (MySQL
/// `enum_json_diff_operation`).
#[derive(Debug, Deserialize, Serialize, Clone, Copy, PartialEq, Eq)]
pub enum JsonDiffOp {
    /// The value at the path is replaced.
    Replace,
    /// A value is added at the path (a new object member, or an array
    /// element inserted before the index).
    Insert,
    /// The value at the path is removed.
    Remove,
}

impl JsonDiff {
    /// The diffs of one partial JSON value (its length prefix read).
    pub fn parse_all(bytes: &[u8]) -> Result<Vec<JsonDiff>, BinlogError> {
        let owned = bytes.to_vec();
        let mut cursor = Cursor::new(&owned);
        let mut out = Vec::new();
        while (cursor.position() as usize) < owned.len() {
            let op = match cursor.read_u8()? {
                0 => JsonDiffOp::Replace,
                1 => JsonDiffOp::Insert,
                2 => JsonDiffOp::Remove,
                other => {
                    return Err(BinlogError::UnexpectedData(format!(
                        "partial JSON operation {other}"
                    )));
                }
            };
            let path_len = cursor.read_packed_number()?;
            let path = String::from_utf8(cursor.read_bytes(path_len)?).map_err(|_| {
                BinlogError::UnexpectedData("partial JSON path is not UTF-8".into())
            })?;
            let value = if op == JsonDiffOp::Remove {
                None
            } else {
                let n = cursor.read_packed_number()?;
                Some(cursor.read_bytes(n)?)
            };
            out.push(JsonDiff { op, path, value });
        }
        Ok(out)
    }
}

/// A DATE as stored: zero year, month or day parts are kept.
#[derive(Debug, Deserialize, Serialize, Clone, Copy, PartialEq, Eq)]
pub struct MysqlDate {
    pub year: u16,
    pub month: u8,
    pub day: u8,
}

/// A TIME as stored: a signed duration.
#[derive(Debug, Deserialize, Serialize, Clone, Copy, PartialEq, Eq)]
pub struct MysqlTime {
    pub negative: bool,
    pub hours: u32,
    pub minutes: u8,
    pub seconds: u8,
    pub micros: u32,
}

/// A DATETIME as stored.
#[derive(Debug, Deserialize, Serialize, Clone, Copy, PartialEq, Eq)]
pub struct MysqlDateTime {
    pub date: MysqlDate,
    pub hour: u8,
    pub minute: u8,
    pub second: u8,
    pub micros: u32,
}

const DIG_PER_DEC: usize = 9;
const COMPRESSED_BYTES: [usize; 10] = [0, 1, 1, 2, 2, 3, 3, 4, 4, 4];

impl ColumnValue {
    // refer: https://mariadb.com/kb/en/rows_event_v1v2-rows_compressed_event_v1/
    pub fn parse(
        cursor: &mut Cursor<&Vec<u8>>,
        column_type: ColumnType,
        column_meta: u16,
        column_length: u16,
    ) -> Result<Self, BinlogError> {
        let value = match column_type {
            ColumnType::Bit => ColumnValue::Bit(Self::parse_bit(cursor, column_meta)?),

            ColumnType::Tiny => ColumnValue::Tiny(cursor.read_i8()?),

            ColumnType::Short => ColumnValue::Short(cursor.read_i16::<LittleEndian>()?),

            ColumnType::Int24 => ColumnValue::Long(cursor.read_i24::<LittleEndian>()?),

            ColumnType::Long => ColumnValue::Long(cursor.read_i32::<LittleEndian>()?),

            ColumnType::LongLong => ColumnValue::LongLong(cursor.read_i64::<LittleEndian>()?),

            ColumnType::Float => ColumnValue::Float(cursor.read_f32::<LittleEndian>()?),

            ColumnType::Double => ColumnValue::Double(cursor.read_f64::<LittleEndian>()?),

            ColumnType::NewDecimal => {
                let precision = (column_meta & 0xFF) as usize;
                let scale = (column_meta >> 8) as usize;
                ColumnValue::Decimal(Self::parse_decimal(cursor, precision, scale)?)
            }

            ColumnType::Date => ColumnValue::Date(Self::parse_date(cursor)?),

            ColumnType::Time => ColumnValue::Time(Self::parse_time(cursor)?),

            ColumnType::Time2 => ColumnValue::Time(Self::parse_time2(cursor, column_meta)?),

            ColumnType::TimeStamp => ColumnValue::Timestamp(Self::parse_timestamp(cursor)?),

            ColumnType::TimeStamp2 => {
                ColumnValue::Timestamp(Self::parse_timestamp2(cursor, column_meta)?)
            }

            ColumnType::DateTime => ColumnValue::DateTime(Self::parse_datetime(cursor)?),

            ColumnType::DateTime2 => {
                ColumnValue::DateTime(Self::parse_datetime2(cursor, column_meta)?)
            }

            // 0 is the zero year '0000', not 1900.
            ColumnType::Year => ColumnValue::Year(match cursor.read_u8()? {
                0 => 0,
                y => y as u16 + 1900,
            }),

            ColumnType::VarChar | ColumnType::VarString => {
                ColumnValue::String(Self::parse_string(cursor, column_meta)?)
            }

            ColumnType::String => ColumnValue::String(Self::parse_string(cursor, column_length)?),

            ColumnType::Blob
            | ColumnType::Geometry
            | ColumnType::TinyBlob
            | ColumnType::MediumBlob
            | ColumnType::LongBlob => ColumnValue::Blob(Self::parse_blob(cursor, column_meta)?),

            ColumnType::Enum => {
                ColumnValue::Enum(cursor.read_int::<LittleEndian>(column_length as usize)? as u32)
            }

            ColumnType::Set => {
                ColumnValue::Set(cursor.read_int::<LittleEndian>(column_length as usize)? as u64)
            }

            ColumnType::Json => ColumnValue::Json(Self::parse_blob(cursor, column_meta)?),

            _ => {
                return Err(BinlogError::UnsupportedColumnType(format!(
                    "{:?}",
                    column_type
                )))
            }
        };

        Ok(value)
    }

    #[allow(clippy::needless_range_loop)]
    fn parse_bit(cursor: &mut Cursor<&Vec<u8>>, column_meta: u16) -> Result<u64, BinlogError> {
        let bit_count = (column_meta >> 8) * 8 + (column_meta & 0xFF);
        let bytes = cursor.read_bits_as_bytes(bit_count as usize, true)?;
        let mut result = 0u64;
        for i in 0..bytes.len() {
            result |= (bytes[i] as u64) << (i * 8);
        }
        Ok(result)
    }

    fn parse_date(cursor: &mut Cursor<&Vec<u8>>) -> Result<MysqlDate, BinlogError> {
        // Stored as a 3 byte value where bits 1 to 5 store the day,
        // bits 6 to 9 store the month and the remaining bits store the year.
        let date_val = cursor.read_u24::<LittleEndian>()?;
        Ok(MysqlDate {
            year: (date_val >> 9) as u16,
            month: ((date_val >> 5) % 16) as u8,
            day: (date_val % 32) as u8,
        })
    }

    fn parse_time(cursor: &mut Cursor<&Vec<u8>>) -> Result<MysqlTime, BinlogError> {
        // refer: https://dev.mysql.com/doc/refman/8.0/en/time.html
        // A signed 3-byte HHMMSS.
        let time_val = cursor.read_i24::<LittleEndian>()?;
        let abs = time_val.unsigned_abs();
        Ok(MysqlTime {
            negative: time_val < 0,
            hours: abs / 10000,
            minutes: ((abs / 100) % 100) as u8,
            seconds: (abs % 100) as u8,
            micros: 0,
        })
    }

    fn parse_time2(
        cursor: &mut Cursor<&Vec<u8>>,
        column_meta: u16,
    ) -> Result<MysqlTime, BinlogError> {
        // (in big endian)

        // 1 bit sign (1= non-negative, 0= negative)
        // 1 bit unused (reserved for future extensions)
        // 10 bits hour (0-838)
        // 6 bits minute (0-59)
        // 6 bits second (0-59)

        // (3 bytes in total)

        // + fractional-seconds storage (size depends on meta)

        // refer to: https://github.com/debezium/debezium/blob/main/debezium-connector-binlog/src/main/java/io/debezium/connector/binlog/event/RowDeserializers.java#L341

        let fraction_bytes = column_meta.div_ceil(2) as usize;
        let payload_bytes = 3 + fraction_bytes;
        let payload_bits = payload_bytes * 8;

        let mut time = cursor.read_uint::<BigEndian>(payload_bytes)?;
        let negative = Self::bit_slice(time, 0, 1, payload_bits) == 0;

        if negative {
            time = !time + 1;
        }

        let hour = Self::bit_slice(time, 2, 10, payload_bits);
        let minute = Self::bit_slice(time, 12, 6, payload_bits);
        let second = Self::bit_slice(time, 18, 6, payload_bits);

        let mut micro_second = 0;
        if fraction_bytes > 0 {
            let fraction: u64 = Self::bit_slice(time, 24, fraction_bytes * 8, payload_bits);
            micro_second = fraction * 10_000 / u64::pow(100, fraction_bytes as u32 - 1);
        }

        Ok(MysqlTime {
            negative,
            hours: hour as u32,
            minutes: minute as u8,
            seconds: second as u8,
            micros: micro_second as u32,
        })
    }

    fn parse_fraction(cursor: &mut Cursor<&Vec<u8>>, column_meta: u16) -> Result<u32, BinlogError> {
        let mut fraction = 0;
        let length = column_meta.div_ceil(2) as u32;
        if length > 0 {
            fraction = cursor.read_uint::<BigEndian>(length as usize)?;
            fraction *= u64::pow(100, 3 - length);
        }
        Ok(fraction as u32)
    }

    fn parse_timestamp(cursor: &mut Cursor<&Vec<u8>>) -> Result<i64, BinlogError> {
        // Stored as a 4 byte UNIX timestamp (number of seconds since 00:00, Jan 1 1970 UTC).
        Ok((cursor.read_u32::<LittleEndian>()?) as i64 * 1000000)
    }

    fn parse_timestamp2(
        cursor: &mut Cursor<&Vec<u8>>,
        column_meta: u16,
    ) -> Result<i64, BinlogError> {
        let second = cursor.read_u32::<BigEndian>()?;
        let micros = Self::parse_fraction(cursor, column_meta)?;
        Ok(1000000 * second as i64 + micros as i64)
    }

    fn parse_datetime(cursor: &mut Cursor<&Vec<u8>>) -> Result<MysqlDateTime, BinlogError> {
        // An 8-byte YYYYMMDDHHMMSS.
        let datetime_val = cursor.read_u64::<LittleEndian>()?;
        let date_val = datetime_val / 1000000;
        let time_val = datetime_val % 1000000;
        Ok(MysqlDateTime {
            date: MysqlDate {
                year: (date_val / 10000) as u16,
                month: ((date_val / 100) % 100) as u8,
                day: (date_val % 100) as u8,
            },
            hour: (time_val / 10000) as u8,
            minute: ((time_val / 100) % 100) as u8,
            second: (time_val % 100) as u8,
            micros: 0,
        })
    }

    fn parse_datetime2(
        cursor: &mut Cursor<&Vec<u8>>,
        column_meta: u16,
    ) -> Result<MysqlDateTime, BinlogError> {
        // Stored as 4-byte value,
        // The number of decimals for the fractional part is stored in the table metadata as a one byte value.
        // The number of bytes that follow the 5 byte datetime value can be calculated
        // with the following formula: (decimals + 1) / 2
        let val = cursor.read_uint::<BigEndian>(5)? - 0x8000000000;
        let micros = Self::parse_fraction(cursor, column_meta)?;
        let d_val = val >> 17;
        let t_val = val % (1 << 17);
        Ok(MysqlDateTime {
            date: MysqlDate {
                year: ((d_val >> 5) / 13) as u16,
                month: ((d_val >> 5) % 13) as u8,
                day: (d_val % (1 << 5)) as u8,
            },
            hour: ((val >> 12) % (1 << 5)) as u8,
            minute: ((t_val >> 6) % (1 << 6)) as u8,
            second: (t_val % (1 << 6)) as u8,
            micros,
        })
    }

    fn parse_string(
        cursor: &mut Cursor<&Vec<u8>>,
        column_meta: u16,
    ) -> Result<Vec<u8>, BinlogError> {
        let size = if column_meta < 256 {
            cursor.read_u8()? as usize
        } else {
            cursor.read_u16::<LittleEndian>()? as usize
        };
        // charset is not present in the binary log, return byte[] instead of an actual String
        cursor.read_bytes(size)
    }

    fn parse_blob(cursor: &mut Cursor<&Vec<u8>>, column_meta: u16) -> Result<Vec<u8>, BinlogError> {
        let size = cursor.read_uint::<LittleEndian>(column_meta as usize)? as usize;
        cursor.read_bytes(size)
    }

    #[allow(clippy::needless_range_loop)]
    pub fn parse_decimal(
        cursor: &mut Cursor<&Vec<u8>>,
        precision: usize,
        scale: usize,
    ) -> Result<String, BinlogError> {
        // Given a column to be DECIMAL(13,4), the numbers mean:
        // 13: precision, the maximum number of digits, the maximum precesion for DECIMAL is 65.
        // 4: scale, the number of digits to the right of the decimal point.
        // 13 - 4: integral, the maximum number of digits to the left of the decimal point.
        let integral = precision - scale;

        // A decimal is stored in binlog like following:
        // ([compressed bytes, 1-4]) ([fixed bytes: 4] * n) . ([fixed bytes: 4] * n) ([compressed bytes, 1-4])
        // Both integral and scale are stored in BigEndian.
        // refer: https://github.com/mysql/mysql-server/blob/8.0/strings/decimal.cc#L1488
        // Examples:
        // DECIMAL(10,4): [3 bytes] . [2 bytes]
        // DECIMAL(18,9): [4 bytes] . [4 bytes]
        // DECIMAL(27,13): [3 bytes][4 bytes] . [4 bytes][2 bytes]
        // DECIMAL(47,25): [2 bytes][4 bytes][4 bytes] . [4 bytes][4 bytes][4 bytes]
        // DIG_PER_DEC = 9: each 4 bytes represent 9 digits in a decimal number.
        // COMPRESSED_BYTES = [0, 1, 1, 2, 2, 3, 3, 4, 4, 4]: bytes needed to compress n digits.
        let uncomp_intg = integral / DIG_PER_DEC;
        let uncomp_frac = scale / DIG_PER_DEC;
        let comp_intg = integral - (uncomp_intg * DIG_PER_DEC);
        let comp_frac = scale - (uncomp_frac * DIG_PER_DEC);

        let comp_frac_bytes = COMPRESSED_BYTES[comp_frac];
        let comp_intg_bytes = COMPRESSED_BYTES[comp_intg];

        let total_bytes = 4 * uncomp_intg + 4 * uncomp_frac + comp_frac_bytes + comp_intg_bytes;
        let mut buf = vec![0u8; total_bytes];
        cursor.read_exact(&mut buf)?;

        // handle negative
        let is_negative = (buf[0] & 0x80) == 0;
        buf[0] ^= 0x80;
        if is_negative {
            for i in 0..buf.len() {
                buf[i] ^= 0xFF;
            }
        }

        // negative sign
        let mut intg_str = String::new();
        if is_negative {
            intg_str = "-".to_string();
        }

        let mut decimal_cursor = Cursor::new(buf);
        let mut is_intg_empty = true;
        // compressed integral
        if comp_intg_bytes > 0 {
            let value = decimal_cursor.read_uint::<BigEndian>(comp_intg_bytes)?;
            if value > 0 {
                intg_str += value.to_string().as_str();
                is_intg_empty = false;
            }
        }

        // uncompressed integral
        for _ in 0..uncomp_intg {
            let value = decimal_cursor.read_u32::<BigEndian>()?;
            if is_intg_empty {
                if value > 0 {
                    intg_str += value.to_string().as_str();
                    is_intg_empty = false;
                }
            } else {
                intg_str += format!("{value:0size$}", value = value, size = DIG_PER_DEC).as_str();
            }
        }

        if is_intg_empty {
            intg_str += "0";
        }

        let mut frac_str = String::new();
        // uncompressed fractional
        for _ in 0..uncomp_frac {
            let value = decimal_cursor.read_u32::<BigEndian>()?;
            frac_str += format!("{value:0size$}", value = value, size = DIG_PER_DEC).as_str();
        }

        // compressed fractional
        if comp_frac_bytes > 0 {
            let value = decimal_cursor.read_uint::<BigEndian>(comp_frac_bytes)?;
            frac_str += format!("{value:0size$}", value = value, size = comp_frac).as_str();
        }

        if frac_str.is_empty() {
            Ok(intg_str)
        } else {
            Ok(intg_str + "." + frac_str.as_str())
        }
    }

    fn bit_slice(value: u64, bit_offset: usize, num_bits: usize, payload_size: usize) -> u64 {
        (value >> (payload_size - (bit_offset + num_bits))) & ((1 << num_bits) - 1)
    }
}
