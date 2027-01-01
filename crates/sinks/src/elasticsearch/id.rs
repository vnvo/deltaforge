//! Derive the Elasticsearch document `_id` from an event.
//!
//! `_id` comes from the configured `id_fields`, else the source primary key,
//! joined by the separator. A table with neither is a hard error — never fall
//! back to ES auto-id, which would silently break upsert and delete.
//!
//! In a composite id each value escapes `\` and every character of the
//! separator with `\`, so two different keys never give the same id
//! (`("a_b", "c")` is `a\_b_c`, `("a", "b_c")` is `a_b\_c`; with `::`,
//! `("a:", "b")` is `a\:::b` and `("a", ":b")` is `a::\:b`). A single-field
//! id is the value as it is.

use deltaforge_core::{Event, SinkError};

/// `image` as its path view (exact integers).
fn view(
    ev: &Event,
    image: &deltaforge_core::CanonicalRow,
) -> serde_json::Value {
    serde_json::Value::Object(deltaforge_core::canonical::view::row_view(
        image,
        ev.type_mapping,
    ))
}

/// Compute the `_id` for an event from the row body carrying the id values
/// (`after` for insert/update, `before` for deletes, which have no
/// `after`). `id_fields` overrides `pk` when non-empty.
pub fn derive_id(
    ev: &Event,
    id_fields: &[String],
    pk: &[String],
    sep: &str,
) -> Result<String, SinkError> {
    let image = ev.after.as_ref().or(ev.before.as_ref());
    id_of(ev, image, id_fields, pk, sep)
}

/// The `_id` the row had before an update (from its `before` image):
/// `None` for another event, or an update without a before image whose id
/// comes from primary key columns only (unchanged: a key change carries
/// the old key). An error when the old id cannot be known. An update that
/// changes the id moves the document: the caller deletes the old one.
pub fn derive_before_id(
    ev: &Event,
    id_fields: &[String],
    pk: &[String],
    sep: &str,
) -> Option<Result<String, SinkError>> {
    if ev.op != deltaforge_core::Op::Update {
        return None;
    }
    match ev.before.as_ref() {
        Some(before) => Some(id_of(ev, Some(before), id_fields, pk, sep)),
        // Without a before image only a primary key change is announced
        // (a PostgreSQL source then sends the old key): an id built from
        // other fields may have changed unseen, so the old document cannot
        // be found.
        None if id_fields.iter().any(|f| !pk.contains(f)) => {
            Some(Err(SinkError::Serialization {
                details: "elasticsearch _id: id_fields hold columns outside \
                          the primary key and this update has no before image, \
                          so a changed _id cannot be followed (give the source \
                          table full before images, for example PostgreSQL \
                          REPLICA IDENTITY FULL)"
                    .into(),
            }))
        }
        None => None,
    }
}

fn id_of(
    ev: &Event,
    image: Option<&deltaforge_core::CanonicalRow>,
    id_fields: &[String],
    pk: &[String],
    sep: &str,
) -> Result<String, SinkError> {
    let fields = if id_fields.is_empty() { pk } else { id_fields };
    if fields.is_empty() {
        return Err(SinkError::Routing {
            details: "elasticsearch _id: source table has no primary key and \
                      no id_fields configured"
                .into(),
        });
    }
    let image = image.ok_or_else(|| SinkError::Serialization {
        details: "elasticsearch _id: event has no row body".into(),
    })?;
    let obj = view(ev, image);
    let mut parts = Vec::with_capacity(fields.len());
    for f in fields {
        if let Some(deltaforge_core::CanonicalValue::Unchanged) = image.get(f) {
            return Err(SinkError::Serialization {
                details: format!("elasticsearch _id: field '{f}' was not sent by the source (unchanged TOAST or a partial MySQL row image)").into(),
            });
        }
        let v = obj.get(f).ok_or_else(|| SinkError::Serialization {
            details: format!("elasticsearch _id: field '{f}' missing from row")
                .into(),
        })?;
        parts.push(match v {
            serde_json::Value::String(s) => s.clone(),
            serde_json::Value::Null => {
                return Err(SinkError::Serialization {
                    details: format!("elasticsearch _id: field '{f}' is null")
                        .into(),
                });
            }
            other => other.to_string(),
        });
    }
    if parts.len() == 1 {
        return Ok(parts.pop().expect("one part"));
    }
    Ok(parts
        .iter()
        .map(|p| escape(p, sep))
        .collect::<Vec<_>>()
        .join(sep))
}

/// `value` with `\` before every `\` and every character of `sep`: only the
/// joining separators are left unescaped, so the parts can be told apart
/// whatever the separator (`::` with `a:` is `a\:`).
fn escape(value: &str, sep: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for c in value.chars() {
        if c == '\\' || sep.contains(c) {
            out.push('\\');
        }
        out.push(c);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::elasticsearch::test_support::mk_event;
    use deltaforge_core::Op;
    use serde_json::json;

    fn ev(after: serde_json::Value) -> Event {
        mk_event(Op::Create, after, json!(null), "d", None, "t", 1, None)
    }

    #[test]
    fn single_pk_from_after() {
        let e = ev(json!({"id": 42, "name": "x"}));
        assert_eq!(derive_id(&e, &[], &["id".into()], "_").unwrap(), "42");
    }

    #[test]
    fn composite_pk_joined() {
        let e = ev(json!({"tenant": "acme", "id": 7}));
        let pk = vec!["tenant".to_string(), "id".to_string()];
        assert_eq!(derive_id(&e, &[], &pk, "_").unwrap(), "acme_7");
    }

    /// Values that hold the separator never give another key's id.
    #[test]
    fn composite_ids_of_different_keys_differ() {
        let pk = vec!["a".to_string(), "b".to_string()];
        let one =
            derive_id(&ev(json!({"a": "us_east", "b": "1"})), &[], &pk, "_");
        let two =
            derive_id(&ev(json!({"a": "us", "b": "east_1"})), &[], &pk, "_");
        assert_eq!(one.unwrap(), "us\\_east_1");
        assert_eq!(two.unwrap(), "us_east\\_1");
        let bs = derive_id(&ev(json!({"a": "x\\", "b": "_y"})), &[], &pk, "_");
        assert_eq!(bs.unwrap(), "x\\\\_\\_y");
    }

    /// A separator of several characters: a value ending or starting with
    /// part of it never joins into another key's id.
    #[test]
    fn a_long_separator_never_makes_ids_collide() {
        let pk = vec!["a".to_string(), "b".to_string()];
        let id = |a: &str, b: &str| {
            derive_id(&ev(json!({"a": a, "b": b})), &[], &pk, "::").unwrap()
        };
        assert_eq!(id("a:", "b"), "a\\:::b");
        assert_eq!(id("a", ":b"), "a::\\:b");
        let all =
            [id("a:", "b"), id("a", ":b"), id("a::", "b"), id("a", "::b")];
        let distinct: std::collections::HashSet<_> = all.iter().collect();
        assert_eq!(distinct.len(), all.len());
    }

    #[test]
    fn id_fields_override_pk() {
        let e = ev(json!({"id": 1, "uuid": "abc"}));
        assert_eq!(
            derive_id(&e, &["uuid".into()], &["id".into()], "_").unwrap(),
            "abc"
        );
    }

    #[test]
    fn delete_uses_before_body() {
        let e = mk_event(
            Op::Delete,
            json!(null),
            json!({"id": 9}),
            "d",
            None,
            "t",
            1,
            None,
        );
        assert_eq!(derive_id(&e, &[], &["id".into()], "_").unwrap(), "9");
    }

    #[test]
    fn no_pk_no_id_fields_errors() {
        let e = ev(json!({"id": 1}));
        assert!(derive_id(&e, &[], &[], "_").is_err());
    }

    #[test]
    fn missing_field_errors() {
        let e = ev(json!({"id": 1}));
        assert!(derive_id(&e, &["nope".into()], &[], "_").is_err());
    }
}
