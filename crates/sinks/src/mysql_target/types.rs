//! Canonical column types to MySQL column types, and canonical values to
//! MySQL protocol values (binary protocol, prepared statements).
//!
//! A MySQL or MariaDB source's declared column type is used as it is, so a
//! MySQL to MySQL copy has the source's types. A PostgreSQL source's types
//! are mapped (owner decisions 2026-12-29: `uuid` as `CHAR(36)`, `numeric`
//! without precision as `DECIMAL(65,30)`, `timestamptz` as `DATETIME(p)`
//! holding UTC). A value the target cannot hold exactly is refused.

use chrono::{Datelike, Timelike};
use deltaforge_core::canonical::render::{decimal_text, uuid_text};
use deltaforge_core::canonical::schema::ColumnType;
use deltaforge_core::canonical::{
    CanonicalValue, DateTimeValue, DateValue, DbValue, Decimal, Engine,
    IntWidth, Precision, TimestampValue,
};
use mysql_async::Value;

use crate::postgres::types::Unmappable;

/// Longest text or binary key column (InnoDB's 3,072-byte key limit with
/// four-byte characters).
const KEY_CHARS: u32 = 768;

fn fsp(p: &Precision) -> String {
    match p {
        Precision::Fixed(d) => format!("({})", (*d).min(6)),
        Precision::Variable => "(6)".to_string(),
    }
}

/// `numeric(p,s)` / `decimal(p,s)` of a declared type, if it has both.
fn declared_decimal(declared: Option<&str>) -> Option<(u32, u32)> {
    let d = declared?.to_ascii_lowercase();
    let inner = d.split_once('(')?.1.split_once(')')?.0.to_string();
    let (p, s) = inner.split_once(',')?;
    Some((p.trim().parse().ok()?, s.trim().parse().ok()?))
}

/// `character varying(n)` / `varchar(n)` length of a declared type.
fn declared_length(declared: Option<&str>) -> Option<u32> {
    let d = declared?.to_ascii_lowercase();
    if !(d.starts_with("character varying") || d.starts_with("varchar")) {
        return None;
    }
    d.split_once('(')?.1.split_once(')')?.0.trim().parse().ok()
}

/// The MySQL column type of a source column. `declared` is the source's
/// declared type text (MySQL `column_type`, PostgreSQL `data_type`); `key`
/// marks a primary key column (a text or binary key needs a bounded type).
pub fn mysql_type(
    t: &ColumnType,
    declared: Option<&str>,
    engine: Engine,
    key: bool,
) -> Result<String, Unmappable> {
    if engine == Engine::Mysql
        && let Some(d) = declared
        && !matches!(t, ColumnType::Unsupported(_))
    {
        return Ok(d.to_string());
    }
    use IntWidth::*;
    Ok(match t {
        ColumnType::Int { width, unsigned } => {
            let base = match width {
                W8 => "TINYINT",
                W16 => "SMALLINT",
                W24 => "MEDIUMINT",
                W32 => "INT",
                W64 => "BIGINT",
            };
            if *unsigned {
                format!("{base} UNSIGNED")
            } else {
                base.to_string()
            }
        }
        ColumnType::Decimal => match declared_decimal(declared) {
            // PostgreSQL allows a scale above the precision
            // (`numeric(2,4)`); MySQL does not: the wide type holds it.
            Some((p, s)) if p <= 65 && s <= 30 && s <= p => {
                format!("DECIMAL({p},{s})")
            }
            _ => "DECIMAL(65,30)".to_string(),
        },
        ColumnType::Float32 => "FLOAT".to_string(),
        ColumnType::Float64 => "DOUBLE".to_string(),
        ColumnType::Bool => "TINYINT(1)".to_string(),
        ColumnType::Text | ColumnType::Enum { .. } | ColumnType::Set { .. } => {
            match (declared_length(declared), key) {
                (Some(n), _) if n <= KEY_CHARS => format!("VARCHAR({n})"),
                (_, true) => format!("VARCHAR({KEY_CHARS})"),
                _ => "LONGTEXT".to_string(),
            }
        }
        ColumnType::Binary { fixed: Some(n) } if *n <= 255 => {
            format!("BINARY({n})")
        }
        ColumnType::Binary { .. } => {
            if key {
                format!("VARBINARY({})", KEY_CHARS * 4)
            } else {
                "LONGBLOB".to_string()
            }
        }
        ColumnType::Bits { len } => format!("BIT({len})"),
        ColumnType::Json => "JSON".to_string(),
        ColumnType::Date => "DATE".to_string(),
        ColumnType::Time { precision } => format!("TIME{}", fsp(precision)),
        ColumnType::DateTime { precision }
        | ColumnType::Timestamp { precision } => {
            format!("DATETIME{}", fsp(precision))
        }
        ColumnType::Year => "YEAR".to_string(),
        ColumnType::Uuid => "CHAR(36)".to_string(),
        ColumnType::Array { .. } => "JSON".to_string(),
        ColumnType::Opaque(_) => {
            if key {
                format!("VARCHAR({KEY_CHARS})")
            } else {
                "LONGTEXT".to_string()
            }
        }
        ColumnType::Unsupported(name) => {
            return Err(Unmappable(format!(
                "the source type {name} has no target type"
            )));
        }
    })
}

/// Refuses finite decimal `text` when MySQL column type `column_type`
/// cannot hold it exactly. MySQL rounds extra fraction digits with only a
/// note, also in strict mode, so two distinct keys could become one row.
/// Trailing fraction zeros are not lost. A column that is not a decimal
/// is not checked here.
pub(crate) fn decimal_fits(
    text: &str,
    column_type: &str,
) -> Result<(), Unmappable> {
    let (base, args, _) = super::ddl::parts(column_type);
    if !matches!(base.as_str(), "decimal" | "numeric" | "dec" | "fixed") {
        return Ok(());
    }
    let (p, s) = match args.split_once(',') {
        Some((p, s)) => (p.trim().parse::<usize>(), s.trim().parse::<usize>()),
        None if args.is_empty() => (Ok(10), Ok(0)),
        None => (args.trim().parse::<usize>(), Ok(0)),
    };
    let (Ok(p), Ok(s)) = (p, s) else {
        return Err(refuse(format!(
            "the column type {column_type} has no readable precision"
        )));
    };
    let body = text.strip_prefix('-').unwrap_or(text);
    let (int, frac) = body.split_once('.').unwrap_or((body, ""));
    let int_digits = int.trim_start_matches('0').len();
    let frac_digits = frac.trim_end_matches('0').len();
    if frac_digits > s || int_digits > p.saturating_sub(s) {
        return Err(refuse(format!(
            "the decimal has {int_digits} integer and {frac_digits} fraction \
             digits; the column {column_type} holds {} and {s} (MySQL would \
             round it)",
            p.saturating_sub(s)
        )));
    }
    Ok(())
}

fn refuse(why: impl Into<String>) -> Unmappable {
    Unmappable(why.into())
}

fn finite(f: f64) -> Result<f64, Unmappable> {
    if f.is_finite() {
        Ok(f)
    } else {
        Err(refuse("MySQL cannot hold NaN or an infinity"))
    }
}

fn civil(y: i32, m: u8, d: u8) -> Result<(u16, u8, u8), Unmappable> {
    if !(0..=9999).contains(&y) {
        return Err(refuse(format!("the year {y} is outside 0 to 9999")));
    }
    Ok((y as u16, m, d))
}

fn split_micros(micros_of_day: i64) -> (u8, u8, u8, u32) {
    let us = micros_of_day.rem_euclid(1_000_000) as u32;
    let secs = micros_of_day.div_euclid(1_000_000);
    (
        (secs / 3600) as u8,
        ((secs / 60) % 60) as u8,
        (secs % 60) as u8,
        us,
    )
}

/// The protocol value of `v`. `Unchanged` is never given here (the caller
/// leaves the column out).
pub fn value(v: &CanonicalValue) -> Result<Value, Unmappable> {
    Ok(match v {
        CanonicalValue::Null => Value::NULL,
        CanonicalValue::Unchanged => {
            return Err(refuse("an unchanged value has no value"));
        }
        CanonicalValue::Db(d) => db_value(d)?,
        CanonicalValue::Opaque(o) => Value::Bytes(o.text.clone().into_bytes()),
        CanonicalValue::Document(d) => {
            Value::Bytes(d.canonical_text().into_bytes())
        }
        CanonicalValue::Bytes(b) => Value::Bytes(b.clone()),
    })
}

fn db_value(d: &DbValue) -> Result<Value, Unmappable> {
    Ok(match d {
        DbValue::Int { value, .. } => Value::Int(*value),
        DbValue::UInt { value, .. } => Value::UInt(*value),
        DbValue::Decimal(x) => match x {
            Decimal::Finite(_) => {
                // The column's precision is checked by the caller
                // (`decimal_fits`): MySQL rounds extra fraction digits.
                Value::Bytes(decimal_text(x).as_bytes().to_vec())
            }
            _ => return Err(refuse("MySQL cannot hold NaN or an infinity")),
        },
        DbValue::Float32(f) => Value::Float(finite(*f as f64)? as f32),
        DbValue::Float64(f) => Value::Double(finite(*f)?),
        DbValue::Bool(b) => Value::Int(i64::from(*b)),
        DbValue::Text(s) => Value::Bytes(s.clone().into_bytes()),
        DbValue::Binary(b) => Value::Bytes(b.clone()),
        DbValue::Bits(b) => Value::UInt(b.to_u64()),
        DbValue::Enum(e) => Value::Bytes(e.label.clone().into_bytes()),
        DbValue::Set(s) => Value::Bytes(s.members().join(",").into_bytes()),
        DbValue::Json(j) => Value::Bytes(j.as_str().as_bytes().to_vec()),
        DbValue::Date(dv) => match dv {
            DateValue::Civil(c) => {
                let (y, m, d) = civil(c.year(), c.month(), c.day())?;
                Value::Date(y, m, d, 0, 0, 0, 0)
            }
            _ => return Err(refuse("MySQL cannot hold an infinite date")),
        },
        DbValue::Time(t) => {
            let micros = t.micros();
            let neg = micros < 0;
            let abs = micros.unsigned_abs() as i64;
            let total_h = abs / 3_600_000_000;
            if total_h > 838 {
                return Err(refuse(
                    "the time is outside -838:59:59 to 838:59:59",
                ));
            }
            let (_, mi, s, us) = split_micros(abs);
            Value::Time(
                neg,
                (total_h / 24) as u32,
                (total_h % 24) as u8,
                mi,
                s,
                us,
            )
        }
        DbValue::DateTime(dt) => match dt {
            DateTimeValue::Civil {
                date,
                micros_of_day,
                ..
            } => {
                let (y, m, d) = civil(date.year(), date.month(), date.day())?;
                let (h, mi, s, us) = split_micros(*micros_of_day);
                Value::Date(y, m, d, h, mi, s, us)
            }
            _ => return Err(refuse("MySQL cannot hold an infinite date-time")),
        },
        DbValue::Timestamp(ts) => match ts {
            TimestampValue::Instant { micros, .. } => {
                let t = chrono::DateTime::from_timestamp_micros(*micros)
                    .ok_or_else(|| refuse("the instant is out of range"))?
                    .naive_utc();
                let (y, m, d) =
                    civil(t.year(), t.month() as u8, t.day() as u8)?;
                Value::Date(
                    y,
                    m,
                    d,
                    t.hour() as u8,
                    t.minute() as u8,
                    t.second() as u8,
                    t.nanosecond() / 1000,
                )
            }
            TimestampValue::Zero { .. } => Value::Date(0, 0, 0, 0, 0, 0, 0),
            _ => return Err(refuse("MySQL cannot hold an infinite timestamp")),
        },
        DbValue::Year(y) => Value::UInt(u64::from(*y)),
        DbValue::Uuid(u) => Value::Bytes(uuid_text(u).into_bytes()),
        DbValue::Array(a) => {
            Value::Bytes(serde_json::to_vec(&array_json(a)?).expect("JSON"))
        }
    })
}

/// A PostgreSQL array as a JSON array: numbers and booleans as JSON
/// values, everything else as its text.
fn array_json(
    a: &deltaforge_core::canonical::ArrayValue,
) -> Result<serde_json::Value, Unmappable> {
    use serde_json::Value as J;
    let mut out = Vec::with_capacity(a.items().len());
    for item in a.items() {
        out.push(match item {
            CanonicalValue::Null => J::Null,
            CanonicalValue::Db(DbValue::Array(inner)) => array_json(inner)?,
            CanonicalValue::Db(DbValue::Int { value, .. }) => J::from(*value),
            CanonicalValue::Db(DbValue::UInt { value, .. }) => J::from(*value),
            CanonicalValue::Db(DbValue::Bool(b)) => J::Bool(*b),
            other => J::String(
                crate::postgres::types::value_text(other)?.unwrap_or_default(),
            ),
        });
    }
    Ok(J::Array(out))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A decimal the column would round is refused: PostgreSQL numeric
    /// with more than 30 fraction digits into DECIMAL(65,30) (two distinct
    /// keys would be one row), too many integer digits, a declared scale;
    /// trailing fraction zeros are kept exactly, so they fit.
    #[test]
    fn a_decimal_the_column_would_round_is_refused() {
        let f30 = format!("0.{}", "1".repeat(30));
        let f31 = format!("0.{}1", "1".repeat(30));
        let i35 = "9".repeat(35);
        let ok = |t: &str, c: &str| decimal_fits(t, c).is_ok();
        assert!(ok(&f30, "decimal(65,30)"));
        assert!(!ok(&f31, "decimal(65,30)"));
        assert!(!ok(&f31.replacen("0.", "-0.", 1), "DECIMAL(65,30)"));
        assert!(ok(&format!("{f30}000"), "decimal(65,30)"));
        assert!(ok(&i35, "decimal(65,30)"));
        assert!(!ok(&format!("{i35}9"), "decimal(65,30)"));
        assert!(ok("-12345678.99", "decimal(10,2)"));
        assert!(!ok("123456789.0", "decimal(10,2)"));
        assert!(!ok("1.239", "decimal(10,2) unsigned"));
        assert!(ok("0.5", "decimal(1,1)"));
        assert!(ok("9999999999", "decimal"));
        assert!(!ok("0.5", "decimal"));
        assert!(!ok("12", "decimal(1)"));
        assert!(ok("0.123", "double"));
        assert!(!ok("1", "decimal(x,2)"));
        let err = decimal_fits(&f31, "decimal(65,30)").unwrap_err();
        assert!(!err.0.contains("111"), "never the value: {}", err.0);
    }
    use deltaforge_core::canonical::{CivilDate, TimeValue};

    #[test]
    fn a_mysql_source_keeps_its_declared_type() {
        let t = ColumnType::Decimal;
        assert_eq!(
            mysql_type(&t, Some("decimal(10,2)"), Engine::Mysql, false)
                .unwrap(),
            "decimal(10,2)"
        );
    }

    #[test]
    fn postgres_types_map_by_the_owner_decisions() {
        let pg = |t: ColumnType, d: Option<&str>, key: bool| {
            mysql_type(&t, d, Engine::Postgres, key).unwrap()
        };
        assert_eq!(pg(ColumnType::Uuid, None, false), "CHAR(36)");
        assert_eq!(pg(ColumnType::Decimal, None, false), "DECIMAL(65,30)");
        assert_eq!(
            pg(ColumnType::Decimal, Some("numeric(2,4)"), false),
            "DECIMAL(65,30)"
        );
        assert_eq!(
            pg(ColumnType::Decimal, Some("numeric(4,4)"), false),
            "DECIMAL(4,4)"
        );
        assert_eq!(
            pg(ColumnType::Decimal, Some("numeric(10,2)"), false),
            "DECIMAL(10,2)"
        );
        assert_eq!(
            pg(
                ColumnType::Timestamp {
                    precision: Precision::Fixed(3)
                },
                None,
                false
            ),
            "DATETIME(3)"
        );
        assert_eq!(pg(ColumnType::Text, None, false), "LONGTEXT");
        assert_eq!(pg(ColumnType::Text, None, true), "VARCHAR(768)");
        assert_eq!(
            pg(ColumnType::Text, Some("character varying(40)"), true),
            "VARCHAR(40)"
        );
        assert_eq!(
            pg(
                ColumnType::Int {
                    width: IntWidth::W64,
                    unsigned: true
                },
                None,
                false
            ),
            "BIGINT UNSIGNED"
        );
    }

    #[test]
    fn values_are_exact_or_refused() {
        let db = |d: DbValue| value(&CanonicalValue::Db(d));
        assert_eq!(db(DbValue::Bool(true)).unwrap(), Value::Int(1));
        assert!(db(DbValue::Float64(f64::NAN)).is_err());
        assert!(db(DbValue::Decimal(Decimal::NaN)).is_err());
        assert!(db(DbValue::Date(DateValue::PosInfinity)).is_err());
        // A MySQL zero date stays a zero date.
        let zero = CivilDate::mysql(0, 0, 0).unwrap();
        assert_eq!(
            db(DbValue::Date(DateValue::Civil(zero))).unwrap(),
            Value::Date(0, 0, 0, 0, 0, 0, 0)
        );
        // A UTC instant becomes its UTC date-time.
        let ts = TimestampValue::Instant {
            micros: 1_767_323_045_123_456,
            precision: Precision::Fixed(6),
        };
        assert_eq!(
            db(DbValue::Timestamp(ts)).unwrap(),
            Value::Date(2026, 1, 2, 3, 4, 5, 123_456)
        );
        let t = TimeValue::mysql(
            -(838 * 3600 + 59 * 60 + 59) * 1_000_000,
            Precision::Fixed(0),
        )
        .unwrap();
        assert_eq!(
            db(DbValue::Time(t)).unwrap(),
            Value::Time(true, 34, 22, 59, 59, 0)
        );
    }
}
