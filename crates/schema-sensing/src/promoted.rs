//! Promoted document schemas (design section 5.2): the subset type is
//! `deltaforge_core::doc_schema`; this builds one from an inferred schema.

use schema_analysis::Schema;

pub use deltaforge_core::doc_schema::{DocField, DocKind, DocSchema, Misfit};

/// The key the sensor gives a map whose keys are dynamic (see
/// `high_cardinality`).
const DYNAMIC_KEY: &str = "<dynamic>";

/// The subset schema of an inferred schema, `max_depth` levels deep at most.
pub fn from_inferred(schema: &Schema, max_depth: usize) -> DocSchema {
    convert(schema, 0, max_depth)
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
        // `integer` is 64-bit signed: a value seen beyond it (an unsigned
        // 64-bit one) keeps the field as JSON text, so the schema accepts
        // its own input.
        Schema::Integer(ctx) => {
            let fits = |v: Option<i128>| {
                v.is_none_or(|v| {
                    (i128::from(i64::MIN)..=i128::from(i64::MAX)).contains(&v)
                })
            };
            if fits(ctx.min_max.min) && fits(ctx.min_max.max) {
                DocSchema::of(DocKind::Integer)
            } else {
                DocSchema::of(DocKind::Json)
            }
        }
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

#[cfg(test)]
mod tests {
    use super::*;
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
        from_inferred(sensor.get_schema("t:c").unwrap(), 10)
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

    /// An integer beyond 64-bit signed (an unsigned 64-bit value) is kept as
    /// JSON text: the schema accepts the documents it came from.
    #[test]
    fn a_schema_accepts_integers_beyond_64_bit_signed() {
        let docs = [json!({"n": 1}), json!({"n": u64::MAX})];
        let s = infer(&docs);
        for d in &docs {
            assert!(s.check(d).is_ok(), "{s:?} rejects {d}");
        }
        let DocKind::Object { fields } = &s.kind else {
            panic!()
        };
        assert_eq!(fields["n"].schema.kind, DocKind::Json);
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
        let deep = from_inferred(
            &serde_json::from_slice::<schema_analysis::InferredSchema>(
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
}
