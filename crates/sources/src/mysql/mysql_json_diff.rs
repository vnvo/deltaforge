//! Partial JSON updates (`binlog_row_value_options=PARTIAL_JSON`) applied
//! to the column's before value.
//!
//! MySQL logs a JSON column it changed in place as a list of changes to its
//! old value (REPLACE, INSERT or REMOVE at a JSON path, the new values as
//! binary JSON). The new value is the old one (the before image's binary
//! JSON) with every change applied in order, rendered exactly as
//! [`super::mysql_jsonb`] renders a full value: object members in MySQL's
//! stored order (shorter keys first, then by bytes), the same scalar text.
//! So a partial update gives the same text as a full image of the value.
//!
//! A change that does not fit the old value (a missing member or element,
//! an INSERT over an existing member, a path MySQL would not write) is an
//! error, never a guess.

use mysql_binlog_connector_rust::column::column_value::{JsonDiff, JsonDiffOp};
use mysql_common::binlog::jsonb;
use mysql_common::io::ParseBuf;
use mysql_common::proto::MyDeserialize;

use super::mysql_jsonb::{io_err, render_value, write_string};

/// A JSON value as a tree whose scalars are already MySQL text.
#[derive(Debug, Clone, PartialEq)]
enum Doc {
    Scalar(String),
    Array(Vec<Doc>),
    /// Members in MySQL's stored order.
    Object(Vec<(String, Doc)>),
}

/// One step of a JSON path.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Leg {
    Member(String),
    Index(usize),
}

/// MySQL's stored member order: shorter keys first, then by bytes.
fn key_order(a: &str, b: &str) -> std::cmp::Ordering {
    a.len()
        .cmp(&b.len())
        .then_with(|| a.as_bytes().cmp(b.as_bytes()))
}

fn parse_doc(bytes: &[u8]) -> Result<Doc, String> {
    if bytes.is_empty() {
        return Ok(Doc::Scalar("null".into()));
    }
    let mut pb = ParseBuf(bytes);
    let v =
        jsonb::Value::deserialize((), &mut pb).map_err(|e| e.to_string())?;
    to_doc(&v)
}

fn to_doc(v: &jsonb::Value<'_>) -> Result<Doc, String> {
    use jsonb::Value as V;
    let err = |e: super::mysql_jsonb::JsonbError| e.to_string();
    let key = |k: &[u8]| {
        std::str::from_utf8(k)
            .map(str::to_string)
            .map_err(|_| "key is not UTF-8".to_string())
    };
    Ok(match v {
        V::SmallArray(a) => Doc::Array(
            a.iter()
                .map(|i| to_doc(&i.map_err(io_err).map_err(err)?))
                .collect::<Result<_, _>>()?,
        ),
        V::LargeArray(a) => Doc::Array(
            a.iter()
                .map(|i| to_doc(&i.map_err(io_err).map_err(err)?))
                .collect::<Result<_, _>>()?,
        ),
        V::SmallObject(o) => Doc::Object(
            o.iter()
                .map(|e| {
                    let (k, v) = e.map_err(io_err).map_err(err)?;
                    Ok((key(k.value_raw())?, to_doc(&v)?))
                })
                .collect::<Result<_, String>>()?,
        ),
        V::LargeObject(o) => Doc::Object(
            o.iter()
                .map(|e| {
                    let (k, v) = e.map_err(io_err).map_err(err)?;
                    Ok((key(k.value_raw())?, to_doc(&v)?))
                })
                .collect::<Result<_, String>>()?,
        ),
        scalar => Doc::Scalar(render_value(scalar).map_err(err)?),
    })
}

fn render(doc: &Doc, out: &mut String) {
    match doc {
        Doc::Scalar(s) => out.push_str(s),
        Doc::Array(a) => {
            out.push('[');
            for (i, d) in a.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                render(d, out);
            }
            out.push(']');
        }
        Doc::Object(o) => {
            out.push('{');
            for (i, (k, d)) in o.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                write_string(out, k);
                out.push_str(": ");
                render(d, out);
            }
            out.push('}');
        }
    }
}

/// A path as MySQL writes it in a partial update: `$`, then `.member`,
/// `."quoted member"` or `[index]` legs.
fn parse_path(path: &str) -> Result<Vec<Leg>, String> {
    let bad = || format!("unsupported JSON path {path:?}");
    let rest = path.strip_prefix('$').ok_or_else(bad)?;
    let b = rest.as_bytes();
    let mut legs = Vec::new();
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'.' if b.get(i + 1) == Some(&b'"') => {
                // A JSON string: find its closing quote.
                let start = i + 1;
                let mut j = start + 1;
                while j < b.len() && b[j] != b'"' {
                    j += if b[j] == b'\\' { 2 } else { 1 };
                }
                if j >= b.len() {
                    return Err(bad());
                }
                let key: String = serde_json::from_str(&rest[start..=j])
                    .map_err(|_| bad())?;
                legs.push(Leg::Member(key));
                i = j + 1;
            }
            b'.' => {
                let start = i + 1;
                let mut j = start;
                while j < b.len() && b[j] != b'.' && b[j] != b'[' {
                    j += 1;
                }
                if j == start {
                    return Err(bad());
                }
                legs.push(Leg::Member(rest[start..j].to_string()));
                i = j;
            }
            b'[' => {
                let end = rest[i..].find(']').ok_or_else(bad)? + i;
                let n: usize =
                    rest[i + 1..end].trim().parse().map_err(|_| bad())?;
                legs.push(Leg::Index(n));
                i = end + 1;
            }
            _ => return Err(bad()),
        }
    }
    Ok(legs)
}

fn apply_one(doc: &mut Doc, d: &JsonDiff) -> Result<(), String> {
    let legs = parse_path(&d.path)?;
    let value = match &d.value {
        Some(b) => Some(parse_doc(b)?),
        None => None,
    };
    let what = |m: &str| format!("{m} at {:?}", d.path);
    let Some((last, parents)) = legs.split_last() else {
        // The whole document.
        return match (d.op, value) {
            (JsonDiffOp::Replace, Some(v)) => {
                *doc = v;
                Ok(())
            }
            _ => Err(what(
                "a change of the whole document that is not a replace",
            )),
        };
    };
    let mut node = doc;
    for leg in parents {
        node = match (leg, node) {
            (Leg::Member(k), Doc::Object(o)) => o
                .iter_mut()
                .find(|(key, _)| key == k)
                .map(|(_, v)| v)
                .ok_or_else(|| what("no such member"))?,
            (Leg::Index(n), Doc::Array(a)) => {
                a.get_mut(*n).ok_or_else(|| what("no such element"))?
            }
            _ => return Err(what("the path does not fit the value")),
        };
    }
    match (last, node, d.op, value) {
        (Leg::Member(k), Doc::Object(o), JsonDiffOp::Replace, Some(v)) => {
            let slot = o
                .iter_mut()
                .find(|(key, _)| key == k)
                .ok_or_else(|| what("replace of a missing member"))?;
            slot.1 = v;
        }
        (Leg::Member(k), Doc::Object(o), JsonDiffOp::Insert, Some(v)) => {
            match o.binary_search_by(|(key, _)| key_order(key, k)) {
                Ok(_) => return Err(what("insert of an existing member")),
                Err(at) => o.insert(at, (k.clone(), v)),
            }
        }
        (Leg::Member(k), Doc::Object(o), JsonDiffOp::Remove, None) => {
            let at = o
                .iter()
                .position(|(key, _)| key == k)
                .ok_or_else(|| what("removal of a missing member"))?;
            o.remove(at);
        }
        (Leg::Index(n), Doc::Array(a), JsonDiffOp::Replace, Some(v)) => {
            *a.get_mut(*n)
                .ok_or_else(|| what("replace of a missing element"))? = v;
        }
        (Leg::Index(n), Doc::Array(a), JsonDiffOp::Insert, Some(v)) => {
            // MySQL inserts past the end as an append.
            let at = (*n).min(a.len());
            a.insert(at, v);
        }
        (Leg::Index(n), Doc::Array(a), JsonDiffOp::Remove, None) => {
            if *n >= a.len() {
                return Err(what("removal of a missing element"));
            }
            a.remove(*n);
        }
        _ => return Err(what("the change does not fit the value")),
    }
    Ok(())
}

/// The text of `before` (binary JSON) with `diffs` applied in order.
pub fn apply(before: &[u8], diffs: &[JsonDiff]) -> Result<String, String> {
    let mut doc = parse_doc(before)?;
    for d in diffs {
        apply_one(&mut doc, d)?;
    }
    let mut out = String::with_capacity(before.len());
    render(&doc, &mut out);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Binary JSON of a text document (small containers; keys sorted as
    /// MySQL stores them), checked by decoding it back.
    fn jb(text: &str) -> Vec<u8> {
        let v: serde_json::Value = serde_json::from_str(text).unwrap();
        let (t, data) = enc(&v);
        let mut out = vec![t];
        out.extend(data);
        let back =
            super::super::mysql_jsonb::jsonb_to_mysql_text(&out).unwrap();
        let reparsed: serde_json::Value = serde_json::from_str(&back).unwrap();
        assert_eq!(reparsed, v, "the test encoder round-trips {text}");
        out
    }

    /// (type, data) of a value in MySQL's binary JSON.
    fn enc(v: &serde_json::Value) -> (u8, Vec<u8>) {
        use serde_json::Value as J;
        match v {
            J::Null => (0x04, vec![0x00]),
            J::Bool(b) => (0x04, vec![if *b { 0x01 } else { 0x02 }]),
            J::Number(n) => match n.as_i64() {
                Some(i) if i16::try_from(i).is_ok() => {
                    (0x05, (i as i16).to_le_bytes().to_vec())
                }
                Some(i) => (0x09, i.to_le_bytes().to_vec()),
                None => (0x0b, n.as_f64().unwrap().to_le_bytes().to_vec()),
            },
            J::String(s) => {
                assert!(s.len() < 128);
                let mut d = vec![s.len() as u8];
                d.extend(s.as_bytes());
                (0x0c, d)
            }
            J::Array(a) => (0x02, container(None, a.iter().collect())),
            J::Object(o) => {
                let mut members: Vec<(&String, &J)> = o.iter().collect();
                members.sort_by(|a, b| key_order(a.0, b.0));
                let keys = members.iter().map(|m| m.0.as_str()).collect();
                (
                    0x00,
                    container(
                        Some(keys),
                        members.iter().map(|m| m.1).collect(),
                    ),
                )
            }
        }
    }

    /// A small object (with `keys`) or array: count, size, key entries,
    /// value entries, keys, values; offsets from the container's start.
    fn container(
        keys: Option<Vec<&str>>,
        values: Vec<&serde_json::Value>,
    ) -> Vec<u8> {
        let n = values.len();
        let header = 4 + keys.as_ref().map_or(0, |_| 4 * n) + 3 * n;
        let mut key_bytes: Vec<u8> = Vec::new();
        let mut key_entries = Vec::new();
        let mut at = header;
        for k in keys.iter().flatten() {
            key_entries.extend((at as u16).to_le_bytes());
            key_entries.extend((k.len() as u16).to_le_bytes());
            key_bytes.extend(k.as_bytes());
            at += k.len();
        }
        let mut value_entries = Vec::new();
        let mut value_bytes = Vec::new();
        for v in values {
            let (t, data) = enc(v);
            value_entries.push(t);
            // Literals and 16-bit integers are inlined.
            if t == 0x04 || t == 0x05 {
                let mut inline = data.clone();
                inline.resize(2, 0);
                value_entries.extend(inline);
            } else {
                value_entries
                    .extend(((at + value_bytes.len()) as u16).to_le_bytes());
                value_bytes.extend(data);
            }
        }
        let size = header + key_bytes.len() + value_bytes.len();
        let mut out = Vec::with_capacity(size);
        out.extend((n as u16).to_le_bytes());
        out.extend((size as u16).to_le_bytes());
        out.extend(key_entries);
        out.extend(value_entries);
        out.extend(key_bytes);
        out.extend(value_bytes);
        out
    }

    fn diff(op: JsonDiffOp, path: &str, value: Option<&str>) -> JsonDiff {
        JsonDiff {
            op,
            path: path.into(),
            value: value.map(jb),
        }
    }

    use JsonDiffOp::{Insert, Remove, Replace};

    #[test]
    fn changes_apply_in_order_and_render_like_a_full_value() {
        let before = jb(r#"{"a": 1, "arr": [1, 2, 3], "pad": "x"}"#);
        let got = apply(
            &before,
            &[
                diff(Insert, "$.zz", Some(r#""new""#)),
                diff(Remove, "$.arr[1]", None),
                diff(Replace, "$.a", Some("2.5")),
            ],
        )
        .unwrap();
        // `zz` sorts after `a` (shorter keys first) and before `arr`.
        assert_eq!(
            got,
            r#"{"a": 2.5, "zz": "new", "arr": [1, 3], "pad": "x"}"#
        );
        assert_eq!(
            super::super::mysql_jsonb::jsonb_to_mysql_text(&jb(&got)).unwrap(),
            got,
            "the same text as a full value of the result"
        );
    }

    #[test]
    fn nested_quoted_and_array_paths() {
        let before = jb(r#"{"a b": {"x": [10, {"k": 1}]}}"#);
        let got = apply(
            &before,
            &[
                diff(Replace, r#"$."a b".x[1].k"#, Some("[true, null]")),
                diff(Insert, r#"$."a b".x[0]"#, Some("0")),
                diff(Insert, r#"$."a b".x[9]"#, Some(r#""end""#)),
                diff(Insert, r#"$."a b"."é""#, Some("{}")),
            ],
        )
        .unwrap();
        assert_eq!(
            got,
            r#"{"a b": {"x": [0, 10, {"k": [true, null]}, "end"], "é": {}}}"#
        );
    }

    #[test]
    fn a_change_that_does_not_fit_is_refused() {
        let before = jb(r#"{"a": [1]}"#);
        for d in [
            diff(Replace, "$.b", Some("1")),
            diff(Insert, "$.a", Some("1")),
            diff(Remove, "$.a[5]", None),
            diff(Replace, "$.a.x", Some("1")),
            diff(Replace, "$.a[last]", Some("1")),
            diff(Remove, "$", None),
        ] {
            assert!(apply(&before, std::slice::from_ref(&d)).is_err(), "{d:?}");
        }
    }

    #[test]
    fn the_whole_document_can_be_replaced() {
        let got = apply(&jb("[1]"), &[diff(Replace, "$", Some(r#"{"b": 1}"#))]);
        assert_eq!(got.unwrap(), r#"{"b": 1}"#);
    }
}
