//! Canonical column types to PostgreSQL column types, and canonical values
//! to the PostgreSQL text input form.
//!
//! Every value goes to the target as a text parameter with an explicit
//! cast (`$n::text::<type>`): PostgreSQL parses it with its own input rules,
//! so a value is stored exactly or the statement fails. A value that the
//! target type cannot hold (a MySQL zero date, for example) is refused
//! here, before the statement.

use deltaforge_core::canonical::render::{
    date_text, datetime_text, decimal_text, time_text, timestamp_text,
    uuid_text,
};
use deltaforge_core::canonical::schema::ColumnType;
use deltaforge_core::canonical::{
    CanonicalValue, DateTimeValue, DateValue, DbValue, Engine, IntWidth,
    Precision, TimestampValue,
};

/// A column type or value the target cannot hold exactly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unmappable(pub String);

impl std::fmt::Display for Unmappable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

fn precision(p: &Precision) -> String {
    match p {
        Precision::Fixed(d) => format!("({d})"),
        Precision::Variable => String::new(),
    }
}

/// The PostgreSQL column type that holds every value of `t` exactly.
/// `engine` is the source's: a MySQL TIME is a signed duration up to 838
/// hours (`interval`), a PostgreSQL TIME a time of day.
pub fn pg_type(t: &ColumnType, engine: Engine) -> Result<String, Unmappable> {
    use IntWidth::*;
    Ok(match t {
        ColumnType::Int { width, unsigned } => match (width, unsigned) {
            (W8 | W16, false) | (W8, true) => "smallint",
            (W16 | W24, true) | (W24 | W32, false) => "integer",
            (W32, true) | (W64, false) => "bigint",
            (W64, true) => "numeric(20,0)",
        }
        .to_string(),
        // Unconstrained: holds every source precision and scale exactly.
        ColumnType::Decimal => "numeric".to_string(),
        ColumnType::Float32 => "real".to_string(),
        ColumnType::Float64 => "double precision".to_string(),
        ColumnType::Bool => "boolean".to_string(),
        ColumnType::Text => "text".to_string(),
        ColumnType::Binary { .. } => "bytea".to_string(),
        ColumnType::Bits { len } => format!("bit varying({len})"),
        ColumnType::Enum { .. } | ColumnType::Set { .. } => "text".to_string(),
        ColumnType::Json => "jsonb".to_string(),
        ColumnType::Date => "date".to_string(),
        ColumnType::Time { precision: p } => match engine {
            Engine::Mysql => "interval".to_string(),
            Engine::Postgres => format!("time{}", precision(p)),
        },
        ColumnType::DateTime { precision: p } => {
            format!("timestamp{}", precision(p))
        }
        ColumnType::Timestamp { precision: p } => {
            format!("timestamptz{}", precision(p))
        }
        ColumnType::Year => "smallint".to_string(),
        ColumnType::Uuid => "uuid".to_string(),
        ColumnType::Array { element, .. } => {
            format!("{}[]", pg_type(element, engine)?)
        }
        // The source's deterministic text, kept as text.
        ColumnType::Opaque(_) => "text".to_string(),
        ColumnType::Unsupported(name) => {
            return Err(Unmappable(format!(
                "the source type {name} has no target type"
            )));
        }
    })
}

/// How values the target cannot hold are written.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ValueOpts {
    /// A MySQL zero date or date-time (`0000-00-00`) becomes NULL instead
    /// of failing the batch (sink option `zero_dates: null`).
    pub zero_dates_null: bool,
}

/// The text input form of `v`; `None` for SQL NULL. `Unchanged` is never
/// given here (the caller leaves the column out).
pub fn value_text(v: &CanonicalValue) -> Result<Option<String>, Unmappable> {
    value_text_with(v, ValueOpts::default())
}

/// [`value_text`] with the sink's value options.
pub fn value_text_with(
    v: &CanonicalValue,
    opts: ValueOpts,
) -> Result<Option<String>, Unmappable> {
    if opts.zero_dates_null && is_zero_date(v) {
        return Ok(None);
    }
    value_text_strict(v)
}

/// A MySQL zero date, date-time or TIMESTAMP.
fn is_zero_date(v: &CanonicalValue) -> bool {
    match v {
        CanonicalValue::Db(DbValue::Date(DateValue::Civil(c))) => {
            c.has_zero_part()
        }
        CanonicalValue::Db(DbValue::DateTime(DateTimeValue::Civil {
            date,
            ..
        })) => date.has_zero_part(),
        CanonicalValue::Db(DbValue::Timestamp(TimestampValue::Zero {
            ..
        })) => true,
        _ => false,
    }
}

fn value_text_strict(v: &CanonicalValue) -> Result<Option<String>, Unmappable> {
    match v {
        CanonicalValue::Null => Ok(None),
        CanonicalValue::Unchanged => Err(Unmappable(
            "an unchanged value has no text (left out of the statement)".into(),
        )),
        CanonicalValue::Db(d) => db_text(d).map(Some),
        CanonicalValue::Opaque(o) => Ok(Some(o.text.clone())),
        // A document (a processor-added field, a schema-less column).
        CanonicalValue::Document(d) => Ok(Some(d.canonical_text())),
        CanonicalValue::Bytes(b) => Ok(Some(format!("\\x{}", hex::encode(b)))),
    }
}

fn float_text(f: f64) -> String {
    if f.is_nan() {
        "NaN".into()
    } else if f == f64::INFINITY {
        "Infinity".into()
    } else if f == f64::NEG_INFINITY {
        "-Infinity".into()
    } else {
        f.to_string()
    }
}

fn db_text(d: &DbValue) -> Result<String, Unmappable> {
    Ok(match d {
        DbValue::Int { value, .. } => value.to_string(),
        DbValue::UInt { value, .. } => value.to_string(),
        DbValue::Decimal(x) => decimal_text(x).to_string(),
        // Shortest text that reads back as the same value.
        DbValue::Float32(f) => {
            if f.is_finite() {
                f.to_string()
            } else {
                float_text(*f as f64)
            }
        }
        DbValue::Float64(f) => float_text(*f),
        DbValue::Bool(b) => if *b { "t" } else { "f" }.to_string(),
        DbValue::Text(s) => s.clone(),
        DbValue::Binary(b) => format!("\\x{}", hex::encode(b)),
        DbValue::Bits(b) => {
            format!("{:0width$b}", b.to_u64(), width = b.len() as usize)
        }
        DbValue::Enum(e) => e.label.clone(),
        DbValue::Set(s) => s.members().join(","),
        DbValue::Json(j) => j.as_str().to_string(),
        DbValue::Date(dv) => {
            if let DateValue::Civil(c) = dv
                && c.has_zero_part()
            {
                return Err(Unmappable(format!(
                    "the date {} has a zero part, which PostgreSQL cannot hold",
                    date_text(dv)
                )));
            }
            date_text(dv)
        }
        DbValue::Time(t) => time_text(t),
        DbValue::DateTime(dt) => {
            if let DateTimeValue::Civil { date, .. } = dt
                && date.has_zero_part()
            {
                return Err(Unmappable(format!(
                    "the date-time {} has a zero part, which PostgreSQL \
                     cannot hold",
                    datetime_text(dt)
                )));
            }
            datetime_text(dt)
        }
        DbValue::Timestamp(ts) => {
            if let TimestampValue::Zero { .. } = ts {
                return Err(Unmappable(
                    "the zero TIMESTAMP 0000-00-00 00:00:00 cannot be held \
                     by PostgreSQL"
                        .into(),
                ));
            }
            timestamp_text(ts)
        }
        DbValue::Year(y) => y.to_string(),
        DbValue::Uuid(u) => uuid_text(u),
        DbValue::Array(a) => {
            let mut out = String::from("{");
            for (i, item) in a.items().iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                match item {
                    CanonicalValue::Null => out.push_str("NULL"),
                    CanonicalValue::Db(DbValue::Array(_)) => {
                        // An inner dimension: its own braces, unquoted.
                        let CanonicalValue::Db(inner) = item else {
                            unreachable!()
                        };
                        out.push_str(&db_text(inner)?);
                    }
                    other => {
                        let text =
                            value_text_strict(other)?.unwrap_or_default();
                        out.push('"');
                        for c in text.chars() {
                            if c == '"' || c == '\\' {
                                out.push('\\');
                            }
                            out.push(c);
                        }
                        out.push('"');
                    }
                }
            }
            out.push('}');
            out
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use deltaforge_core::canonical::{Bits, CivilDate, Decimal};

    fn int(width: IntWidth, unsigned: bool) -> String {
        pg_type(&ColumnType::Int { width, unsigned }, Engine::Mysql).unwrap()
    }

    #[test]
    fn each_integer_type_holds_its_whole_range() {
        use IntWidth::*;
        assert_eq!(int(W8, false), "smallint");
        assert_eq!(int(W8, true), "smallint");
        assert_eq!(int(W16, false), "smallint");
        assert_eq!(int(W16, true), "integer");
        assert_eq!(int(W24, true), "integer");
        assert_eq!(int(W32, false), "integer");
        assert_eq!(int(W32, true), "bigint");
        assert_eq!(int(W64, false), "bigint");
        assert_eq!(int(W64, true), "numeric(20,0)");
    }

    #[test]
    fn temporal_types_follow_the_source_engine_and_precision() {
        let p3 = Precision::Fixed(3);
        let t = ColumnType::Time { precision: p3 };
        assert_eq!(pg_type(&t, Engine::Mysql).unwrap(), "interval");
        assert_eq!(pg_type(&t, Engine::Postgres).unwrap(), "time(3)");
        assert_eq!(
            pg_type(&ColumnType::Timestamp { precision: p3 }, Engine::Mysql)
                .unwrap(),
            "timestamptz(3)"
        );
        assert_eq!(
            pg_type(
                &ColumnType::DateTime {
                    precision: Precision::Variable
                },
                Engine::Postgres
            )
            .unwrap(),
            "timestamp"
        );
        assert!(
            pg_type(&ColumnType::Unsupported("x".into()), Engine::Mysql)
                .is_err()
        );
    }

    fn text(d: DbValue) -> String {
        value_text(&CanonicalValue::Db(d)).unwrap().unwrap()
    }

    #[test]
    fn values_have_their_exact_text_form() {
        assert_eq!(
            text(DbValue::uint(u64::MAX, IntWidth::W64).unwrap()),
            "18446744073709551615"
        );
        assert_eq!(text(DbValue::Float64(0.1)), "0.1");
        assert_eq!(text(DbValue::Float64(f64::NAN)), "NaN");
        assert_eq!(text(DbValue::Float32(f32::NEG_INFINITY)), "-Infinity");
        assert_eq!(text(DbValue::Bool(false)), "f");
        assert_eq!(text(DbValue::Binary(vec![0, 255])), "\\x00ff");
        assert_eq!(
            text(DbValue::Bits(Bits::from_u64(5, 0b00101).unwrap())),
            "00101"
        );
        assert_eq!(
            text(DbValue::Decimal(Decimal::Finite("-12.340".into()))),
            "-12.340"
        );
        assert_eq!(value_text(&CanonicalValue::Null).unwrap(), None);
    }

    #[test]
    fn a_zero_date_is_null_only_by_the_option() {
        let zero = CivilDate::mysql(2024, 0, 0).unwrap();
        let v = CanonicalValue::Db(DbValue::Date(DateValue::Civil(zero)));
        assert!(value_text(&v).is_err());
        let opts = ValueOpts {
            zero_dates_null: true,
        };
        assert_eq!(value_text_with(&v, opts).unwrap(), None);
    }

    #[test]
    fn a_zero_date_is_refused_never_changed() {
        let zero = CivilDate::mysql(0, 0, 0).unwrap();
        let err = value_text(&CanonicalValue::Db(DbValue::Date(
            DateValue::Civil(zero),
        )))
        .unwrap_err();
        assert!(err.0.contains("zero part"), "{err}");
    }
}
