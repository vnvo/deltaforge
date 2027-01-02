//! DDL column description → ClickHouse column type.
//!
//! Used both for RowBinary encoding (exact byte layout) and for generating
//! `CREATE TABLE` DDL (auto table creation).

/// A ClickHouse column type in the v1 supported set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChType {
    Int8,
    UInt8,
    Int16,
    Int32,
    Int64,
    UInt64,
    Float64,
    String,
    Decimal { p: u32, s: u32 },
    DateTime64_3,
    Bool,
}

/// A source column description the sink learns from the schema resolver.
#[derive(Debug, Clone)]
pub struct ColDesc {
    pub name: String,
    pub data_type: String,
    pub full_type: String,
    pub nullable: bool,
    pub unsigned: bool,
    pub precision: Option<i64>,
    pub scale: Option<i64>,
}

/// Map a source column to its ClickHouse type.
pub fn map_column(c: &ColDesc) -> ChType {
    let dt = c.data_type.to_lowercase();
    match dt.as_str() {
        "boolean" | "bool" => ChType::Bool,
        // Each integer type holds its column's whole range.
        "tinyint" if c.unsigned => ChType::UInt8,
        "tinyint" => ChType::Int8,
        "smallint" if c.unsigned => ChType::Int32,
        "smallint" => ChType::Int16,
        "mediumint" => ChType::Int32,
        "int" | "integer" if c.unsigned => ChType::Int64,
        "int" | "integer" => ChType::Int32,
        "bigint" => {
            if c.unsigned {
                ChType::UInt64
            } else {
                ChType::Int64
            }
        }
        "float" | "double" | "real" => ChType::Float64,
        // ClickHouse decimals stop at precision 76: a wider one (PostgreSQL
        // numeric(100)) is its exact text.
        "decimal" | "numeric" => {
            let (p, s) = declared_decimal(c).unwrap_or((38, 0));
            match decimal_shape(p, s) {
                (p, _) if p > 76 => ChType::String,
                (p, s) => ChType::Decimal { p, s },
            }
        }
        "date" | "datetime" | "timestamp" | "timestamptz" => {
            ChType::DateTime64_3
        }
        // varchar/text/json/uuid/enum/arrays → String (JSON kept as text in v1)
        _ => ChType::String,
    }
}

/// The declared `(precision, scale)` of a decimal column: the numeric
/// metadata, else parsed from the full type string (e.g. `"decimal(10,2)"`;
/// some schema loaders leave the metadata unset). `None` without a declared
/// precision (PostgreSQL `numeric`). The scale may be negative or above the
/// precision (PostgreSQL 15+).
pub(crate) fn declared_decimal(c: &ColDesc) -> Option<(i64, i64)> {
    if let Some(p) = c.precision {
        return Some((p, c.scale.unwrap_or(0)));
    }
    parse_decimal_str(&c.full_type)
}

pub(crate) use deltaforge_core::encoding::arrow_types::decimal_shape;

/// Parse `(p, s)` from a type like `"decimal(10,2)"` / `"numeric(38)"` /
/// `"numeric(4,-2)"`. Shared with the Elasticsearch sink's mapping.
pub(crate) fn parse_decimal_str(full_type: &str) -> Option<(i64, i64)> {
    let open = full_type.find('(')?;
    let close = full_type.find(')')?;
    let inner = full_type.get(open + 1..close)?;
    let mut parts = inner.split(',');
    let p: i64 = parts.next()?.trim().parse().ok()?;
    let s: i64 = match parts.next() {
        Some(x) => x.trim().parse().ok()?,
        None => 0,
    };
    Some((p, s))
}

impl ChType {
    /// ClickHouse type name for `CREATE TABLE` DDL and validation messages.
    pub fn ddl_name(&self) -> String {
        match self {
            ChType::Int8 => "Int8".into(),
            ChType::UInt8 => "UInt8".into(),
            ChType::Int16 => "Int16".into(),
            ChType::Int32 => "Int32".into(),
            ChType::Int64 => "Int64".into(),
            ChType::UInt64 => "UInt64".into(),
            ChType::Float64 => "Float64".into(),
            ChType::String => "String".into(),
            ChType::Decimal { p, s } => format!("Decimal({p}, {s})"),
            ChType::DateTime64_3 => "DateTime64(3)".into(),
            ChType::Bool => "UInt8".into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn col(dt: &str, full: &str) -> ColDesc {
        ColDesc {
            name: "x".into(),
            data_type: dt.into(),
            full_type: full.into(),
            nullable: false,
            unsigned: false,
            precision: None,
            scale: None,
        }
    }

    #[test]
    fn maps_core_types() {
        assert_eq!(map_column(&col("bigint", "bigint")), ChType::Int64);
        assert_eq!(map_column(&col("int", "int")), ChType::Int32);
        assert_eq!(map_column(&col("varchar", "varchar(255)")), ChType::String);
        assert_eq!(map_column(&col("boolean", "boolean")), ChType::Bool);
    }

    #[test]
    fn maps_unsigned_bigint_to_uint64() {
        let c = ColDesc {
            unsigned: true,
            ..col("bigint", "bigint unsigned")
        };
        assert_eq!(map_column(&c), ChType::UInt64);
    }

    #[test]
    fn maps_decimal_with_precision_scale() {
        let c = ColDesc {
            precision: Some(12),
            scale: Some(2),
            ..col("decimal", "decimal(12,2)")
        };
        assert_eq!(map_column(&c), ChType::Decimal { p: 12, s: 2 });
    }

    #[test]
    fn decimal_precision_parsed_from_type_string_when_metadata_missing() {
        // Some schema loaders leave numeric_precision unset — parse from the type.
        let c = col("decimal", "decimal(10,2)");
        assert_eq!(map_column(&c), ChType::Decimal { p: 10, s: 2 });
        let c2 = col("numeric", "numeric(38)");
        assert_eq!(map_column(&c2), ChType::Decimal { p: 38, s: 0 });
        assert_eq!(
            map_column(&col("numeric", "numeric(76,2)")),
            ChType::Decimal { p: 76, s: 2 }
        );
        assert_eq!(
            map_column(&col("numeric", "numeric(77,2)")),
            ChType::String
        );
    }

    /// A PostgreSQL scale below zero or above the precision is a valid
    /// ClickHouse decimal that holds every value (never `Decimal(2, 4)`
    /// or `Decimal(4, 2046)`).
    #[test]
    fn a_negative_or_large_scale_is_a_valid_decimal() {
        let meta = |p, s| ColDesc {
            precision: Some(p),
            scale: Some(s),
            ..col("numeric", "numeric")
        };
        assert_eq!(map_column(&meta(4, -2)), ChType::Decimal { p: 6, s: 0 });
        assert_eq!(map_column(&meta(2, 4)), ChType::Decimal { p: 4, s: 4 });
        assert_eq!(map_column(&meta(4, 4)), ChType::Decimal { p: 4, s: 4 });
        assert_eq!(map_column(&meta(75, -2)), ChType::String);
        assert_eq!(map_column(&meta(1, 77)), ChType::String);
        assert_eq!(
            map_column(&col("numeric", "numeric(4,-2)")),
            ChType::Decimal { p: 6, s: 0 }
        );
        assert_eq!(decimal_shape(i64::MAX, i64::MIN).0, u32::MAX);
    }

    #[test]
    fn ddl_names_render() {
        assert_eq!(ChType::Int64.ddl_name(), "Int64");
        assert_eq!(
            ChType::Decimal { p: 12, s: 2 }.ddl_name(),
            "Decimal(12, 2)"
        );
        assert_eq!(ChType::DateTime64_3.ddl_name(), "DateTime64(3)");
    }
}
