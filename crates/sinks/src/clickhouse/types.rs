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
        "decimal" | "numeric" => match decimal_params(c) {
            (p, _) if p > 76 => ChType::String,
            (p, s) => ChType::Decimal { p, s },
        },
        "date" | "datetime" | "timestamp" | "timestamptz" => {
            ChType::DateTime64_3
        }
        // varchar/text/json/uuid/enum/arrays → String (JSON kept as text in v1)
        _ => ChType::String,
    }
}

/// Resolve decimal precision/scale: prefer the numeric metadata, else parse it
/// out of the full type string (e.g. `"decimal(10,2)"`). Some schema loaders
/// leave `numeric_precision`/`numeric_scale` unset even for `DECIMAL` columns.
fn decimal_params(c: &ColDesc) -> (u32, u32) {
    if let Some(p) = c.precision {
        return (p as u32, c.scale.unwrap_or(0) as u32);
    }
    if let Some((p, s)) = parse_decimal_str(&c.full_type) {
        return (p, s);
    }
    (38, 0)
}

/// Parse `(p, s)` from a type like `"decimal(10,2)"` / `"numeric(38)"`.
/// Shared with the Elasticsearch sink's mapping generation.
pub(crate) fn parse_decimal_str(full_type: &str) -> Option<(u32, u32)> {
    let open = full_type.find('(')?;
    let close = full_type.find(')')?;
    let inner = full_type.get(open + 1..close)?;
    let mut parts = inner.split(',');
    let p: u32 = parts.next()?.trim().parse().ok()?;
    let s: u32 = parts
        .next()
        .and_then(|x| x.trim().parse().ok())
        .unwrap_or(0);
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
