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

/// Whether JSON texts `a` and `b` hold the same value at `path` (object
/// keys below the document; empty for the document), exactly: numbers
/// compare by decimal value (`42` is `42.0`, but two decimals that round
/// to one double differ, and `1e400` is read), object keys in any order. A
/// missing path and JSON null are the same. `None` when a text cannot be
/// read, or nests deeper than 128 levels below the path.
pub fn json_eq_at(a: &str, b: &str, path: &[&str]) -> Option<bool> {
    use serde_json::value::RawValue;
    fn at<'a>(text: &'a str, path: &[&str]) -> Option<Option<&'a RawValue>> {
        let mut cur: &'a RawValue = serde_json::from_str(text).ok()?;
        for seg in path {
            if !cur.get().trim_start().starts_with('{') {
                return Some(None);
            }
            let map: std::collections::BTreeMap<String, &'a RawValue> =
                serde_json::from_str(cur.get()).ok()?;
            match map.get(*seg) {
                Some(v) => cur = v,
                None => return Some(None),
            }
        }
        Some((cur.get().trim() != "null").then_some(cur))
    }
    fn eq(a: &RawValue, b: &RawValue, depth: usize) -> Option<bool> {
        if depth > 128 {
            return None;
        }
        type Obj<'a> = std::collections::BTreeMap<String, &'a RawValue>;
        let (ta, tb) = (a.get().trim(), b.get().trim());
        let number =
            |t: &str| t.starts_with(|c: char| c == '-' || c.is_ascii_digit());
        match (ta.as_bytes().first()?, tb.as_bytes().first()?) {
            (b'{', b'{') => {
                let x: Obj<'_> = serde_json::from_str(ta).ok()?;
                let y: Obj<'_> = serde_json::from_str(tb).ok()?;
                if x.len() != y.len() {
                    return Some(false);
                }
                for (k, v) in &x {
                    match y.get(k) {
                        Some(w) if eq(v, w, depth + 1)? => {}
                        _ => return Some(false),
                    }
                }
                Some(true)
            }
            (b'[', b'[') => {
                let x: Vec<&RawValue> = serde_json::from_str(ta).ok()?;
                let y: Vec<&RawValue> = serde_json::from_str(tb).ok()?;
                if x.len() != y.len() {
                    return Some(false);
                }
                for (v, w) in x.iter().zip(&y) {
                    if !eq(v, w, depth + 1)? {
                        return Some(false);
                    }
                }
                Some(true)
            }
            _ if number(ta) && number(tb) => {
                use crate::doc_schema::decimal_value;
                Some(match (decimal_value(ta), decimal_value(tb)) {
                    (Some(x), Some(y)) => x == y,
                    // An exponent beyond 64 bits: only the same text is
                    // known to be the same number.
                    _ => ta == tb,
                })
            }
            _ if number(ta) || number(tb) => Some(false),
            _ => Some(
                serde_json::from_str::<Value>(ta).ok()?
                    == serde_json::from_str::<Value>(tb).ok()?,
            ),
        }
    }
    match (at(a, path)?, at(b, path)?) {
        (Some(x), Some(y)) => eq(x, y, 0),
        (None, None) => Some(true),
        _ => Some(false),
    }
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

    /// Exact equality at a path: decimal values (never doubles), any key
    /// order, escapes decoded, null is absent, paths descend only into
    /// objects; a text the parser cannot nest that deep is unreadable.
    #[test]
    fn json_eq_at_compares_exact_values() {
        let same = |a: &str, b: &str, p: &[&str]| json_eq_at(a, b, p);
        for (a, b) in [
            ("42", "42.0"),
            ("-0", "0.0e5"),
            ("1e2", "100"),
            ("1e400", "10E399"),
            (r#"{"a":1,"b":2}"#, r#"{ "b": 2, "a": 1 }"#),
            (r#""\u0041""#, r#""A""#),
            ("null", "null"),
            ("[1, [2]]", "[1.0,[2e0]]"),
        ] {
            assert_eq!(same(a, b, &[]), Some(true), "{a} = {b}");
        }
        for (a, b) in [
            ("0.12345678901234567891", "0.12345678901234567892"),
            ("1e99999999999999999999", "2e99999999999999999999"),
            ("1", r#""1""#),
            ("true", "1"),
            ("[1]", "[1, 1]"),
            (r#"{"a":1}"#, r#"{"a":1,"b":null}"#),
            ("[]", "{}"),
        ] {
            assert_eq!(same(a, b, &[]), Some(false), "{a} != {b}");
        }
        assert_eq!(
            same(r#"{"a":{"b":null}}"#, r#"{"a":{}}"#, &["a", "b"]),
            Some(true)
        );
        assert_eq!(
            same(r#"{"a":[{"b":1}]}"#, r#"{"a":[{"b":2}]}"#, &["a", "b"]),
            Some(true)
        );
        assert_eq!(
            same(r#"{"a":{"b":1}}"#, r#"{"a":1}"#, &["a", "b"]),
            Some(false)
        );
        // A duplicate key: the last one, as the parsed document keeps it.
        assert_eq!(same(r#"{"a":1,"a":2}"#, r#"{"a":2}"#, &["a"]), Some(true));
        // Deep nesting is compared to 128 levels, then unreadable (never a
        // stack overflow).
        let nest = |n: usize, leaf: &str| {
            format!("{}{leaf}{}", "[".repeat(n), "]".repeat(n))
        };
        assert_eq!(same(&nest(100, "1"), &nest(100, "1.0"), &[]), Some(true));
        assert_eq!(same(&nest(100, "1"), &nest(100, "2"), &[]), Some(false));
        assert_eq!(same(&nest(200, "1"), &nest(200, "1"), &[]), None);
        assert_eq!(same(&nest(200, "1"), "[]", &[]), Some(false));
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
