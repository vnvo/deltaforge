//! Document schemas: a small closed subset of JSON Schema that maps
//! exactly to Avro, Protobuf and Arrow (design section 5.2).
//!
//! A promoted schema is immutable once stored. What the subset cannot say
//! (mixed types other than null, a map with dynamic keys, a value deeper than
//! the depth limit) is kept as `json`: the value as JSON text, said
//! explicitly, nothing lost.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// One type of the subset, with whether it may be JSON `null`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DocSchema {
    #[serde(flatten)]
    pub kind: DocKind,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub nullable: bool,
}

/// The subset's types.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum DocKind {
    Object {
        fields: BTreeMap<String, DocField>,
    },
    Array {
        items: Box<DocSchema>,
    },
    String,
    Boolean,
    /// A 64-bit signed integer.
    Integer,
    /// A double.
    Number,
    /// Kept as JSON text.
    Json,
}

/// A field of an object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DocField {
    #[serde(flatten)]
    pub schema: DocSchema,
    /// Present in every document (an optional field may be absent).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub required: bool,
}

/// Why a document does not fit a schema: where, and the expected and
/// observed types (never the value).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Misfit {
    /// `$` for the document, `$.a.b[]` below it.
    pub path: String,
    pub expected: String,
    pub observed: String,
}

impl std::fmt::Display for Misfit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "at {}: expected {}, found {}",
            self.path, self.expected, self.observed
        )
    }
}

impl DocSchema {
    /// `kind`, not nullable.
    pub fn of(kind: DocKind) -> Self {
        Self {
            kind,
            nullable: false,
        }
    }

    /// Check `value` against this schema.
    pub fn check(&self, value: &serde_json::Value) -> Result<(), Misfit> {
        check(self, value, &mut String::from("$"))
    }

    /// The canonical JSON text: fields in name order, no spaces.
    pub fn canonical(&self) -> String {
        serde_json::to_string(self).expect("a schema serializes")
    }

    /// SHA-256 of the canonical text, in hex.
    pub fn fingerprint(&self) -> String {
        Sha256::digest(self.canonical().as_bytes())
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect()
    }

    /// The type's name for a misfit (`string or null`).
    pub fn name(&self) -> String {
        let base = match &self.kind {
            DocKind::Object { .. } => "object",
            DocKind::Array { .. } => "array",
            DocKind::String => "string",
            DocKind::Boolean => "boolean",
            DocKind::Integer => "integer",
            DocKind::Number => "number",
            DocKind::Json => "json",
        };
        if self.nullable {
            format!("{base} or null")
        } else {
            base.to_string()
        }
    }
}

/// Whether `n` is written as a double without changing its value.
fn exact_double(n: &serde_json::Number) -> bool {
    const LIMIT: u64 = 1 << 53;
    match (n.as_i64(), n.as_u64()) {
        (Some(i), _) => i.unsigned_abs() <= LIMIT,
        (None, Some(u)) => u <= LIMIT,
        (None, None) => true,
    }
}

fn kind_of(v: &serde_json::Value) -> &'static str {
    match v {
        serde_json::Value::Null => "null",
        serde_json::Value::Bool(_) => "boolean",
        serde_json::Value::Number(n) if n.is_i64() => "integer",
        serde_json::Value::Number(_) => "number",
        serde_json::Value::String(_) => "string",
        serde_json::Value::Array(_) => "array",
        serde_json::Value::Object(_) => "object",
    }
}

fn check(
    s: &DocSchema,
    v: &serde_json::Value,
    path: &mut String,
) -> Result<(), Misfit> {
    use serde_json::Value;
    let misfit = |path: &str| Misfit {
        path: path.to_string(),
        expected: s.name(),
        observed: kind_of(v).to_string(),
    };
    match (&s.kind, v) {
        (_, Value::Null) if s.nullable => Ok(()),
        // A `json` node holds any value but null when it is not nullable.
        (DocKind::Json, Value::Null) => Err(misfit(path)),
        (DocKind::Json, _) => Ok(()),
        (DocKind::String, Value::String(_))
        | (DocKind::Boolean, Value::Bool(_)) => Ok(()),
        (DocKind::Integer, Value::Number(n)) if n.is_i64() => Ok(()),
        // A double holds integers exactly up to 2^53: a larger one would
        // be written as another number.
        (DocKind::Number, Value::Number(n)) if exact_double(n) => Ok(()),
        (DocKind::Array { items }, Value::Array(values)) => {
            let at = path.len();
            path.push_str("[]");
            for item in values {
                check(items, item, path)?;
            }
            path.truncate(at);
            Ok(())
        }
        (DocKind::Object { fields }, Value::Object(map)) => {
            let at = path.len();
            for (name, f) in fields {
                path.push('.');
                path.push_str(name);
                match map.get(name) {
                    Some(value) => check(&f.schema, value, path)?,
                    None if f.required => {
                        return Err(Misfit {
                            path: path.clone(),
                            expected: f.schema.name(),
                            observed: "missing".into(),
                        });
                    }
                    None => {}
                }
                path.truncate(at);
            }
            if let Some(extra) = map.keys().find(|k| !fields.contains_key(*k)) {
                return Err(Misfit {
                    path: format!("{path}.{extra}"),
                    expected: "no such field".into(),
                    observed: kind_of(&map[extra]).to_string(),
                });
            }
            Ok(())
        }
        _ => Err(misfit(path)),
    }
}

/// Documents that do not fit their promoted version, written as their
/// text (design 5.3 policy `string`).
pub const METRIC_UNFIT: &str = "deltaforge_sensing_documents_unfit_total";

/// JSON `text` as `doc`'s typed value for columnar output (Arrow): `None`
/// when it does not fit (counted in [`METRIC_UNFIT`]): not valid JSON, a
/// number the parsed value does not hold exactly, or a misfit. A fitting
/// document keeps only its schema's fields; a `json` node, an object whose
/// field names are not field names and a string are strings (a `json` node
/// is its JSON text, so `"1"` and `1` differ).
pub fn typed_value(text: &str, doc: &DocSchema) -> Option<serde_json::Value> {
    let unfit = || {
        metrics::counter!(METRIC_UNFIT).increment(1);
        None
    };
    if has_inexact_number(text) {
        return unfit();
    }
    let Ok(value) = serde_json::from_str::<serde_json::Value>(text) else {
        return unfit();
    };
    if doc.check(&value).is_err() {
        return unfit();
    }
    Some(typed_form(&value, doc))
}

/// `v` (checked against `doc`) in its typed form.
fn typed_form(v: &serde_json::Value, doc: &DocSchema) -> serde_json::Value {
    use serde_json::Value;
    match (&doc.kind, v) {
        (_, Value::Null) => Value::Null,
        (DocKind::Object { fields }, Value::Object(map))
            if !fields.is_empty()
                && fields.keys().all(|f| is_field_name(f)) =>
        {
            Value::Object(
                fields
                    .iter()
                    .map(|(f, fd)| {
                        let inner = map.get(f).unwrap_or(&Value::Null);
                        (f.clone(), typed_form(inner, &fd.schema))
                    })
                    .collect(),
            )
        }
        (DocKind::Array { items }, Value::Array(values)) => {
            Value::Array(values.iter().map(|x| typed_form(x, items)).collect())
        }
        (
            DocKind::Boolean
            | DocKind::Integer
            | DocKind::Number
            | DocKind::String,
            _,
        ) => v.clone(),
        // A `json` node, or an object kept as JSON text.
        _ => Value::String(v.to_string()),
    }
}

/// Whether JSON `text` holds a number literal that its parsed value does
/// not hold exactly: an integer literal (no fraction or exponent) outside
/// the 64-bit signed and unsigned ranges, or any other literal whose double
/// is not the same decimal value (`0.1` and `1e2` are exact; a twentieth
/// significant digit, `1e400` and `1e-400` are not).
pub fn has_inexact_number(text: &str) -> bool {
    let b = text.as_bytes();
    let (mut i, mut in_string) = (0, false);
    while i < b.len() {
        let c = b[i];
        if in_string {
            match c {
                b'\\' => i += 1,
                b'"' => in_string = false,
                _ => {}
            }
            i += 1;
            continue;
        }
        if c == b'"' {
            in_string = true;
            i += 1;
            continue;
        }
        if c == b'-' || c.is_ascii_digit() {
            let start = i;
            i += 1;
            while i < b.len()
                && (b[i].is_ascii_digit()
                    || matches!(b[i], b'.' | b'e' | b'E' | b'+' | b'-'))
            {
                i += 1;
            }
            let token = &text[start..i];
            let exact = if token.contains(['.', 'e', 'E']) {
                exact_decimal(token)
            } else {
                token.parse::<i64>().is_ok() || token.parse::<u64>().is_ok()
            };
            if !exact {
                return true;
            }
            continue;
        }
        i += 1;
    }
    false
}

/// Whether decimal literal `token` parses to a finite double of the same
/// decimal value: the text the serializer writes for that double (`zmij`,
/// as serde_json and `json_out` write numbers) names the same number.
fn exact_decimal(token: &str) -> bool {
    match token.parse::<f64>() {
        Ok(x) if x.is_finite() => {
            decimal_value(token)
                == decimal_value(zmij::Buffer::new().format_finite(x))
        }
        _ => false,
    }
}

/// The value of a decimal literal as (negative, significant digits,
/// exponent) with the digits stripped of leading and trailing zeros, so
/// equal values give equal triples (every zero is `(false, "", 0)`).
/// `None` for text that is not a decimal literal.
pub fn decimal_value(token: &str) -> Option<(bool, String, i64)> {
    let (negative, rest) = match token.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, token),
    };
    let (mantissa, exp) = match rest.find(['e', 'E']) {
        Some(at) => (&rest[..at], rest[at + 1..].parse::<i64>().ok()?),
        None => (rest, 0),
    };
    let (int, frac) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if int.is_empty() && frac.is_empty() {
        return None;
    }
    if !int.bytes().chain(frac.bytes()).all(|c| c.is_ascii_digit()) {
        return None;
    }
    let all = format!("{int}{frac}");
    let lead = all.len() - all.trim_start_matches('0').len();
    let digits = all.trim_matches('0');
    if digits.is_empty() {
        return Some((false, String::new(), 0));
    }
    // value = 0.<digits> x 10^point
    let point = exp
        .checked_add(int.len() as i64)?
        .checked_sub(lead as i64)?;
    Some((negative, digits.to_string(), point))
}

/// Check JSON `text` against `doc`: a misfit names the path and the
/// expected and observed types (never the value); text that is not JSON,
/// or holds a number the parsed value does not hold exactly, misfits at
/// `$`.
pub fn check_text(text: &str, doc: &DocSchema) -> Result<(), Misfit> {
    let at_root = |observed: &str| Misfit {
        path: "$".into(),
        expected: doc.name(),
        observed: observed.into(),
    };
    if has_inexact_number(text) {
        return Err(at_root("a number beyond 64-bit precision"));
    }
    let value: serde_json::Value =
        serde_json::from_str(text).map_err(|_| at_root("invalid JSON"))?;
    doc.check(&value)
}

/// A promoted version of a document key, as encoders use it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PromotedDoc {
    /// 1 for the key's first version, then one more per version.
    pub sequence: u32,
    pub fingerprint: String,
    pub schema: DocSchema,
}

/// The promoted document schemas of a pipeline, for typed output.
pub trait DocumentSchemas: Send + Sync {
    /// The promoted versions the columns of `table` (`namespace.table`) use
    /// for an event at `commit_version`: by column name, in name order.
    /// Empty when none applies (output stays as before).
    fn for_table(
        &self,
        table: &str,
        commit_version: u64,
    ) -> Vec<(String, std::sync::Arc<PromotedDoc>)>;
}

/// Whether `name` is a valid Avro and Protobuf field name
/// (`[A-Za-z_][A-Za-z0-9_]*`): an object with another field name is kept as
/// JSON text in typed output.
pub fn is_field_name(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// check() accepts a fitting document and names the path, the expected
    /// and the observed type of a misfit, never the value.
    #[test]
    fn a_misfit_names_its_path_and_types() {
        let s: DocSchema = serde_json::from_value(json!({
            "type": "object",
            "fields": {
                "id": {"type": "integer", "required": true},
                "tags": {"type": "array", "items": {"type": "string"}},
                "note": {"type": "string", "nullable": true}
            }
        }))
        .unwrap();
        assert!(
            s.check(&json!({"id": 1, "tags": ["a"], "note": null}))
                .is_ok()
        );
        assert_eq!(
            s.check(&json!({"id": 1, "tags": ["a", 2]})).unwrap_err(),
            Misfit {
                path: "$.tags[]".into(),
                expected: "string".into(),
                observed: "integer".into()
            }
        );
        assert_eq!(
            s.check(&json!({"tags": []})).unwrap_err().observed,
            "missing"
        );
        assert_eq!(
            s.check(&json!({"id": 1, "secret": "x"})).unwrap_err().path,
            "$.secret"
        );
        assert_eq!(
            s.check(&json!({"id": 1.5})).unwrap_err().expected,
            "integer"
        );
    }

    /// A `json` node holds any value, but null only when it is nullable,
    /// at a field, an array item and the root.
    #[test]
    fn a_json_node_refuses_null_unless_nullable() {
        let s: DocSchema = serde_json::from_value(json!({
            "type": "object",
            "fields": {
                "j": {"type": "json", "required": true},
                "n": {"type": "json", "nullable": true},
                "a": {"type": "array", "items": {"type": "json"}}
            }
        }))
        .unwrap();
        for fine in [json!({"j": 1}), json!({"j": {}, "n": null, "a": [[]]})] {
            assert!(s.check(&fine).is_ok(), "{fine}");
        }
        for (bad, path) in [
            (json!({"j": null}), "$.j"),
            (json!({"j": 1, "a": [1, null]}), "$.a[]"),
        ] {
            let m = s.check(&bad).unwrap_err();
            assert_eq!((m.path.as_str(), m.expected.as_str()), (path, "json"));
            assert_eq!(m.observed, "null");
        }
        let root = DocSchema::of(DocKind::Json);
        assert!(root.check(&json!(null)).is_err());
        assert!(root.check(&json!("x")).is_ok());
    }

    /// A `number` holds integers exactly up to 2^53 only: a larger one does
    /// not fit (it would be written as another number).
    #[test]
    fn a_number_refuses_integers_a_double_cannot_hold() {
        let s: DocSchema =
            serde_json::from_value(json!({"type": "number"})).unwrap();
        assert!(s.check(&json!(9007199254740992_u64)).is_ok());
        assert!(s.check(&json!(9007199254740993_u64)).is_err());
        assert!(s.check(&json!(-9007199254740993_i64)).is_err());
        assert!(s.check(&json!(1.5)).is_ok());
    }

    /// The fingerprint depends on the schema, not on field order in the
    /// text it came from.
    #[test]
    fn the_fingerprint_is_canonical() {
        let a: DocSchema = serde_json::from_str(
            r#"{"type":"object","fields":{"a":{"type":"string"},"b":{"type":"integer"}}}"#,
        )
        .unwrap();
        let b: DocSchema = serde_json::from_str(
            r#"{"fields":{"b":{"type":"integer"},"a":{"type":"string"}},"type":"object"}"#,
        )
        .unwrap();
        assert_eq!(a.fingerprint(), b.fingerprint());
        assert_eq!(a.fingerprint().len(), 64);
    }

    /// `typed_value`: a fitting document keeps only its schema's fields
    /// with `json` nodes as text; a misfit, invalid JSON or an inexact
    /// number is `None`.
    #[test]
    fn typed_values_fit_or_are_refused() {
        let doc: DocSchema =
            serde_json::from_value(json!({"type": "object", "fields": {
                "n": {"type": "integer"}, "j": {"type": "json"},
                "o": {"type": "object", "fields": {"x y": {"type": "integer"}}},
                "e": {"type": "object", "fields": {}}
            }}))
            .unwrap();
        assert_eq!(
            typed_value(
                r#"{"n": 1, "j": {"a": [1, "2"]}, "o": {"x y": 2}, "e": {}}"#,
                &doc
            ),
            Some(
                json!({"n": 1, "j": r#"{"a":[1,"2"]}"#, "o": r#"{"x y":2}"#, "e": "{}"})
            )
        );
        assert_eq!(
            typed_value(r#"{"j": "1"}"#, &doc).unwrap()["j"],
            json!(r#""1""#)
        );
        assert_eq!(typed_value(r#"{"j": 1}"#, &doc).unwrap()["j"], json!("1"));
        assert_eq!(typed_value(r#"{"n": null}"#, &doc), None, "not nullable");
        for bad in [
            r#"{"n": "1"}"#,
            r#"{"z": 1}"#,
            "{",
            r#"{"n": 18446744073709551616}"#,
            r#"{"j": 1e400}"#,
            "[]",
        ] {
            assert_eq!(typed_value(bad, &doc), None, "{bad}");
        }
    }
}
