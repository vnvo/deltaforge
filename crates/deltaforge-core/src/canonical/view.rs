//! The path view of canonical values: JSON for evaluating dotted paths
//! (filter predicates, routing templates, schema sensing), never an output
//! format. Integers are exact JSON numbers (never strings: nothing here is
//! read by a JSON parser that rounds), a SQL JSON column is its parsed
//! document (so a path can descend into it), and an unchanged TOAST column
//! is absent (its value is not in the event). Every other value is its
//! native rendering for the event's mapping version.

use serde_json::{Map, Value};

use super::render::{RenderOpts, WideIntegers, render_value};
use super::{CanonicalRow, CanonicalValue, DbValue, TypeMapping};

/// A value's view; `None` for an unchanged TOAST value.
pub fn value_view(v: &CanonicalValue, mapping: TypeMapping) -> Option<Value> {
    Some(match v {
        CanonicalValue::Unchanged => return None,
        CanonicalValue::Db(DbValue::Int { value, .. }) => Value::from(*value),
        CanonicalValue::Db(DbValue::UInt { value, .. }) => Value::from(*value),
        // Valid JSON the parser cannot load as a value (a number beyond a
        // double such as `1e400`, nesting deeper than 128) is its text:
        // never a panic. Output that must be exact uses
        // [`exact_value_view`].
        CanonicalValue::Db(DbValue::Json(j)) => {
            serde_json::from_str(j.as_str())
                .unwrap_or_else(|_| Value::String(j.as_str().to_string()))
        }
        CanonicalValue::Db(DbValue::Array(a)) => Value::Array(
            a.items()
                .iter()
                .map(|i| value_view(i, mapping).unwrap_or(Value::Null))
                .collect(),
        ),
        other => render_value(
            other,
            RenderOpts {
                mapping,
                wide_integers: WideIntegers::String,
            },
        )
        .expect("only unchanged values and number-mode integers fail"),
    })
}

/// A value's view for output (a processor that writes it as a document):
/// as [`value_view`], but a JSON column whose document would not hold a
/// number exactly (beyond 64-bit integers and doubles), or that the parser
/// cannot load (`1e400`, nesting deeper than 128), is an error naming the
/// reason (never the value), not a rounded or replaced document.
pub fn exact_value_view(
    v: &CanonicalValue,
    mapping: TypeMapping,
) -> Result<Option<Value>, String> {
    match v {
        CanonicalValue::Db(DbValue::Json(j)) => {
            if crate::doc_schema::has_inexact_number(j.as_str()) {
                return Err("a JSON number a 64-bit integer or a double \
                            cannot hold exactly"
                    .into());
            }
            serde_json::from_str(j.as_str()).map(Some).map_err(|_| {
                "JSON nested deeper than 128 levels, or a number beyond a \
                 double"
                    .into()
            })
        }
        CanonicalValue::Db(DbValue::Array(a)) => a
            .items()
            .iter()
            .map(|i| {
                exact_value_view(i, mapping).map(|v| v.unwrap_or(Value::Null))
            })
            .collect::<Result<Vec<_>, _>>()
            .map(|items| Some(Value::Array(items))),
        other => Ok(value_view(other, mapping)),
    }
}

/// [`row_view`] with [`exact_value_view`]: an error names the column.
pub fn exact_row_view(
    row: &CanonicalRow,
    mapping: TypeMapping,
) -> Result<Map<String, Value>, String> {
    let mut m = Map::new();
    for (n, v) in row.iter() {
        if let Some(v) = exact_value_view(v, mapping)
            .map_err(|why| format!("column {n}: {why}"))?
        {
            m.insert(n.to_string(), v);
        }
    }
    for (n, d) in row.extensions() {
        m.entry(n.clone()).or_insert_with(|| d.value().clone());
    }
    Ok(m)
}

/// A row's view: its present columns and its extensions.
pub fn row_view(
    row: &CanonicalRow,
    mapping: TypeMapping,
) -> Map<String, Value> {
    let mut m: Map<String, Value> = row
        .iter()
        .filter_map(|(n, v)| value_view(v, mapping).map(|v| (n.to_string(), v)))
        .collect();
    for (n, d) in row.extensions() {
        m.entry(n.clone()).or_insert_with(|| d.value().clone());
    }
    m
}

/// One entry of [`row_view`], without building the others: the column's
/// view, or the extension of that name when the column is absent or
/// unchanged.
pub fn column_view(
    row: &CanonicalRow,
    name: &str,
    mapping: TypeMapping,
) -> Option<Value> {
    row.iter()
        .find(|(n, _)| *n == name)
        .and_then(|(_, v)| value_view(v, mapping))
        .or_else(|| row.extensions().get(name).map(|d| d.value().clone()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::canonical::{IntWidth, JsonText};
    use serde_json::json;

    /// Valid JSON the parser cannot load never panics the path view (it is
    /// its text); the exact view refuses it, and refuses numbers that a
    /// document would round, while exact numbers pass.
    #[test]
    fn unloadable_or_inexact_json_never_panics_and_is_refused_exactly() {
        let j = |t: &str| {
            CanonicalValue::Db(DbValue::Json(JsonText::new(t.into()).unwrap()))
        };
        let deep = format!("{}{}", "[".repeat(130), "]".repeat(130));
        let m = TypeMapping::V2;
        for bad in ["1e400", deep.as_str(), r#"{"a": -1e400}"#] {
            assert_eq!(value_view(&j(bad), m), Some(Value::String(bad.into())));
            assert!(exact_value_view(&j(bad), m).is_err(), "{bad}");
        }
        for inexact in [
            "0.1000000000000000055511151231257827",
            "0.1000000000000000055511151231257828",
            "18446744073709551616",
            "1000000000000000.3",
            // The double is exactly ...0.25, but it is written as ...0.2.
            "1000000000000000.25",
            r#"{"n": [1, 12345678901234567890123]}"#,
        ] {
            let e = exact_value_view(&j(inexact), m).unwrap_err();
            assert!(!e.contains("0.1"), "never the value: {e}");
        }
        for fine in ["0.1", "9007199254740993", "-9223372036854775808", "1e300"]
        {
            let v = exact_value_view(&j(fine), m).unwrap().unwrap();
            assert_eq!(
                v.to_string(),
                serde_json::from_str::<Value>(fine).unwrap().to_string()
            );
        }
        let row = CanonicalRow::new(vec![("doc".into(), j("1e400"))]).unwrap();
        assert!(exact_row_view(&row, m).unwrap_err().contains("column doc"));
        assert!(row_view(&row, m).contains_key("doc"));
    }

    #[test]
    fn integers_are_exact_numbers_and_json_columns_are_documents() {
        let row = CanonicalRow::new(vec![
            (
                "big".into(),
                CanonicalValue::Db(
                    DbValue::uint(u64::MAX, IntWidth::W64).unwrap(),
                ),
            ),
            (
                "doc".into(),
                CanonicalValue::Db(DbValue::Json(
                    JsonText::new(r#"{"a": [1]}"#.into()).unwrap(),
                )),
            ),
            (
                "jnull".into(),
                CanonicalValue::Db(DbValue::Json(
                    JsonText::new("null".into()).unwrap(),
                )),
            ),
            ("toast".into(), CanonicalValue::Unchanged),
            ("n".into(), CanonicalValue::Null),
        ])
        .unwrap();
        let v = Value::Object(row_view(&row, TypeMapping::V2));
        assert_eq!(v["big"], json!(u64::MAX));
        assert_eq!(v["doc"]["a"][0], json!(1));
        assert!(v.get("toast").is_none());
        assert_eq!(v["n"], Value::Null);
        assert_eq!(v["jnull"], Value::Null);
    }
}
