//! Promoted document schemas: a small closed subset of JSON Schema that maps
//! exactly to Avro, Protobuf and Arrow (design section 5.2).
//!
//! A promoted schema is immutable once stored. What the subset cannot say
//! (mixed types other than null, a map with dynamic keys, a value deeper than
//! the depth limit) is kept as `json`: the value as JSON text, said
//! explicitly, nothing lost.

use std::collections::BTreeMap;

use schema_analysis::Schema;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// The key the sensor gives a map whose keys are dynamic (see
/// `high_cardinality`).
const DYNAMIC_KEY: &str = "<dynamic>";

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
    fn of(kind: DocKind) -> Self {
        Self {
            kind,
            nullable: false,
        }
    }

    /// The subset schema of an inferred schema, `max_depth` levels deep at
    /// most.
    pub fn from_inferred(schema: &Schema, max_depth: usize) -> Self {
        convert(schema, 0, max_depth)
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

    fn name(&self) -> String {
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

fn convert(schema: &Schema, depth: usize, max_depth: usize) -> DocSchema {
    if depth > max_depth {
        return DocSchema::of(DocKind::Json);
    }
    match schema {
        Schema::Null(_) => DocSchema {
            kind: DocKind::Json,
            nullable: true,
        },
        Schema::Boolean(_) => DocSchema::of(DocKind::Boolean),
        Schema::Integer(_) => DocSchema::of(DocKind::Integer),
        Schema::Float(_) => DocSchema::of(DocKind::Number),
        Schema::String(_) | Schema::Bytes(_) => DocSchema::of(DocKind::String),
        Schema::Sequence { field, .. } => {
            let items = match &field.schema {
                Some(s) => {
                    let mut item = convert(s, depth + 1, max_depth);
                    item.nullable |= field.status.may_be_null;
                    item
                }
                // Only empty arrays were seen: their items are unknown.
                None => DocSchema::of(DocKind::Json),
            };
            DocSchema::of(DocKind::Array {
                items: Box::new(items),
            })
        }
        Schema::Struct { fields, .. } => {
            if fields.contains_key(DYNAMIC_KEY) {
                return DocSchema::of(DocKind::Json);
            }
            let fields = fields
                .iter()
                .map(|(name, f)| {
                    let mut s = match &f.schema {
                        Some(s) => convert(s, depth + 1, max_depth),
                        None => DocSchema {
                            kind: DocKind::Json,
                            nullable: true,
                        },
                    };
                    s.nullable |= f.status.may_be_null;
                    let field = DocField {
                        schema: s,
                        required: !f.status.may_be_missing,
                    };
                    (name.clone(), field)
                })
                .collect();
            DocSchema::of(DocKind::Object { fields })
        }
        Schema::Union { variants } => union(variants, depth, max_depth),
    }
}

/// A union: one type and null is that type, nullable; an integer and a
/// number is a number; anything else is `json`.
fn union(variants: &[Schema], depth: usize, max_depth: usize) -> DocSchema {
    let mut nullable = false;
    let mut kinds: Vec<DocSchema> = Vec::new();
    for v in variants {
        let c = convert(v, depth, max_depth);
        if matches!(v, Schema::Null(_)) {
            nullable = true;
            continue;
        }
        nullable |= c.nullable;
        kinds.push(DocSchema {
            nullable: false,
            ..c
        });
    }
    let kind = match kinds.as_slice() {
        [] => DocKind::Json,
        [one] => one.kind.clone(),
        many if many
            .iter()
            .all(|k| matches!(k.kind, DocKind::Integer | DocKind::Number)) =>
        {
            DocKind::Number
        }
        _ => DocKind::Json,
    };
    DocSchema { kind, nullable }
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
        (DocKind::Number, Value::Number(_)) => Ok(()),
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

#[cfg(test)]
mod tests {
    use super::*;
    use schema_analysis::InferredSchema;
    use serde_json::json;

    /// The sensor's candidate after `docs` (every shape merged).
    fn infer(docs: &[serde_json::Value]) -> DocSchema {
        let mut sensor = crate::SchemaSensor::new(crate::SchemaSensingConfig {
            enabled: true,
            ..Default::default()
        });
        for d in docs {
            sensor.observe_value("t:c", d).unwrap();
        }
        DocSchema::from_inferred(sensor.get_schema("t:c").unwrap(), 10)
    }

    /// Each subset type, an optional field, a nullable field, an array and
    /// a nested object come out as the subset says.
    #[test]
    fn inferred_documents_become_subset_schemas() {
        let s = infer(&[
            json!({"id": 1, "name": "a", "ok": true, "score": 1.5,
                   "tags": ["x"], "addr": {"zip": "1"}, "note": null}),
            json!({"id": 2, "name": "b", "ok": false, "score": 2,
                   "tags": [], "addr": {"zip": "2"}, "note": "n", "extra": 7}),
        ]);
        let DocKind::Object { fields } = &s.kind else {
            panic!("{s:?}")
        };
        assert_eq!(fields["id"].schema.kind, DocKind::Integer);
        assert!(fields["id"].required);
        assert_eq!(fields["score"].schema.kind, DocKind::Number);
        assert_eq!(fields["ok"].schema.kind, DocKind::Boolean);
        assert!(matches!(fields["tags"].schema.kind, DocKind::Array { .. }));
        assert!(matches!(fields["addr"].schema.kind, DocKind::Object { .. }));
        assert_eq!(fields["note"].schema.kind, DocKind::String);
        assert!(fields["note"].schema.nullable);
        assert!(!fields["extra"].required);
    }

    /// Mixed types other than null, and a depth past the limit, are kept as
    /// `json`.
    #[test]
    fn what_the_subset_cannot_say_is_json() {
        let s = infer(&[json!({"v": 1}), json!({"v": "a"})]);
        let DocKind::Object { fields } = &s.kind else {
            panic!()
        };
        assert_eq!(fields["v"].schema.kind, DocKind::Json);
        let deep = DocSchema::from_inferred(
            &serde_json::from_slice::<InferredSchema>(
                br#"{"a":{"b":{"c":1}}}"#,
            )
            .unwrap()
            .schema,
            1,
        );
        let DocKind::Object { fields } = &deep.kind else {
            panic!()
        };
        let DocKind::Object { fields } = &fields["a"].schema.kind else {
            panic!()
        };
        assert_eq!(fields["b"].schema.kind, DocKind::Json);
    }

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
