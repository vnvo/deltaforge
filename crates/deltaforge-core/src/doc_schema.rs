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
}
