//! MongoDB values: typed key columns, and the whole document as one
//! Extended JSON value (relaxed or canonical).

use deltaforge_config::JsonMode;
use deltaforge_core::canonical::{CanonicalValue, DbValue, IntWidth, JsonText};
use mongodb::bson::{Bson, RawBsonRef, RawDocument, spec::BinarySubtype};

/// `v` as an Extended JSON value of `mode`.
fn ext_json(v: Bson, mode: JsonMode) -> serde_json::Value {
    match mode {
        JsonMode::Relaxed => v.into_relaxed_extjson(),
        JsonMode::Canonical => v.into_canonical_extjson(),
    }
}

/// A key column's value: 32- and 64-bit integers as integers, a UUID
/// binary as uuid; any other value (an ObjectId too) as its canonical
/// Extended JSON text, and a string as itself, or as its JSON string text
/// when it reads as JSON. Extended JSON is never a JSON string, and a
/// string that is not JSON is neither, so two different values never share
/// one key text: `true` is `true`, the string `"true"` is `"true"` with
/// its quotes; `ObjectId("665f...")` is `{"$oid":"665f..."}`, the string
/// `{"$oid":"665f..."}` is that text quoted; the string `665f...` is
/// `665f...`. A value that is not valid BSON is refused.
pub fn key_value(v: RawBsonRef<'_>) -> Result<CanonicalValue, String> {
    let db = match v {
        RawBsonRef::String(s) => DbValue::Text(string_key(s)),
        RawBsonRef::Int32(i) => DbValue::Int {
            value: i64::from(i),
            width: IntWidth::W32,
        },
        RawBsonRef::Int64(i) => DbValue::Int {
            value: i,
            width: IntWidth::W64,
        },
        RawBsonRef::Binary(b)
            if b.subtype == BinarySubtype::Uuid && b.bytes.len() == 16 =>
        {
            let mut u = [0u8; 16];
            u.copy_from_slice(b.bytes);
            DbValue::Uuid(u)
        }
        other => {
            let b = Bson::try_from(other.to_raw_bson()).map_err(|e| {
                format!("a document key is not valid BSON: {e}")
            })?;
            DbValue::Text(ext_json(b, JsonMode::Canonical).to_string())
        }
    };
    Ok(CanonicalValue::Db(db))
}

/// A string key's text: itself, or its JSON string text when it reads as
/// JSON (so it never equals another type's Extended JSON text) or is the
/// text a UUID key renders as downstream (lowercase, hyphenated: a Kafka
/// key or Elasticsearch id of a UUID key is that text).
fn string_key(s: &str) -> String {
    let uuid_text =
        uuid::Uuid::try_parse(s).is_ok_and(|u| u.hyphenated().to_string() == s);
    if uuid_text || serde_json::from_str::<serde::de::IgnoredAny>(s).is_ok() {
        serde_json::Value::String(s.to_string()).to_string()
    } else {
        s.to_string()
    }
}

/// The window and cursor key of a document's `_id`: its canonical Extended
/// JSON text. The stream and the chunk reader both use it (never the key
/// column text), and [`id_of`] gives the exact `_id` back.
pub(crate) fn id_key(
    id: RawBsonRef<'_>,
) -> Result<crate::online_snapshot::Key, String> {
    let b = Bson::try_from(id.to_raw_bson())
        .map_err(|e| format!("a document key is not valid BSON: {e}"))?;
    Ok(vec![Some(ext_json(b, JsonMode::Canonical).to_string())])
}

/// The `_id` of a key made by [`id_key`].
pub(crate) fn id_of(key: &crate::online_snapshot::Key) -> Result<Bson, String> {
    let [Some(text)] = key.as_slice() else {
        return Err(format!("not a document key: {key:?}"));
    };
    let v: serde_json::Value = serde_json::from_str(text)
        .map_err(|e| format!("a document key is not JSON: {e}"))?;
    Bson::try_from(v)
        .map_err(|e| format!("a document key is not Extended JSON: {e}"))
}

/// The whole document as one JSON value of `mode`.
pub fn document_value(
    doc: &RawDocument,
    mode: JsonMode,
) -> Result<CanonicalValue, String> {
    let d = mongodb::bson::Document::try_from(doc)
        .map_err(|e| format!("a document is not valid BSON: {e}"))?;
    let text = ext_json(Bson::Document(d), mode).to_string();
    JsonText::new(text)
        .map(|j| CanonicalValue::Db(DbValue::Json(j)))
        .map_err(|e| format!("a document is not valid JSON: {e}"))
}

/// The key columns of a `documentKey`, in its order (`_id` last when a
/// shard key comes first).
pub fn key_columns(
    document_key: &RawDocument,
) -> Result<Vec<(String, CanonicalValue)>, String> {
    let mut out = Vec::new();
    for item in document_key {
        let (name, value) =
            item.map_err(|e| format!("a document key is not valid BSON: {e}"))?;
        // A dotted name is a shard key field inside a sub-document: the
        // post-image has no top-level field of that name, so the key
        // would lose it.
        if name.contains('.') {
            return Err(format!(
                "the shard key field {name} is inside a sub-document; such \
                 shard keys are not supported"
            ));
        }
        out.push((name.to_string(), key_value(value)?));
    }
    if out.is_empty() {
        return Err("a document key is empty".into());
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use deltaforge_core::canonical::{DbValue, IntWidth};

    const UUID: &str = "0f8fad5b-d9cb-469f-a165-70867728950e";

    /// Key values of different types, or a string that spells another
    /// type's Extended JSON, never share one key text; a plain string key
    /// stays itself.
    #[test]
    fn different_key_values_never_share_a_text() {
        use mongodb::bson::RawBson;
        let oid = ObjectId::parse_str("665f1c2b9a1d4e7f00a1b2c3").unwrap();
        let oid_text = r#"{"$oid":"665f1c2b9a1d4e7f00a1b2c3"}"#;
        let values = [
            RawBson::Boolean(true),
            RawBson::String("true".into()),
            RawBson::String(" true".into()),
            RawBson::ObjectId(oid),
            RawBson::String(oid_text.into()),
            RawBson::String("665f1c2b9a1d4e7f00a1b2c3".into()),
            RawBson::Null,
            RawBson::String("null".into()),
            RawBson::Double(2.5),
            RawBson::String(r#"{"$numberDouble":"2.5"}"#.into()),
            RawBson::String("2.5".into()),
            RawBson::String(r#""true""#.into()),
            RawBson::String("".into()),
            RawBson::String("abc".into()),
            RawBson::Binary(mongodb::bson::Binary {
                subtype: BinarySubtype::Uuid,
                bytes: uuid::Uuid::parse_str(UUID).unwrap().as_bytes().to_vec(),
            }),
            RawBson::String(UUID.into()),
            RawBson::String(format!("\"{UUID}\"")),
        ];
        // The text each key has downstream: a UUID key renders as its
        // lowercase hyphenated text (Kafka keys, Elasticsearch ids).
        let texts: Vec<String> = values
            .iter()
            .map(|v| match key_value(v.as_raw_bson_ref()).unwrap() {
                CanonicalValue::Db(DbValue::Text(t)) => t,
                CanonicalValue::Db(DbValue::Uuid(u)) => {
                    deltaforge_core::canonical::render::uuid_text(&u)
                }
                other => panic!("{other:?}"),
            })
            .collect();
        let unique: std::collections::HashSet<_> = texts.iter().collect();
        assert_eq!(unique.len(), texts.len(), "{texts:?}");
        assert_eq!(texts[0], "true");
        assert_eq!(texts[1], r#""true""#);
        assert_eq!(texts[5], "665f1c2b9a1d4e7f00a1b2c3");
        assert_eq!(texts[12], "");
        assert_eq!(texts[13], "abc");
        assert_eq!(texts[14], UUID);
        assert_eq!(texts[15], format!("\"{UUID}\""));
        // Another spelling of a UUID is not the rendered text: it stays.
        let upper = UUID.to_uppercase();
        assert_eq!(string_key(&upper), upper);
        assert_eq!(string_key(&UUID.replace('-', "")), UUID.replace('-', ""));
    }

    #[test]
    fn id_key_round_trips_every_id_type() {
        let mut u = [0u8; 16];
        u[0] = 7;
        let ids = [
            Bson::Int32(5),
            Bson::Int64(1 << 40),
            Bson::Double(2.5),
            Bson::String("a".into()),
            Bson::ObjectId(
                ObjectId::parse_str("665f1c2b9a1d4e7f00a1b2c3").unwrap(),
            ),
            Bson::Document(bson::doc! {"x": 1, "y": "z"}),
            Bson::Binary(Binary {
                subtype: BinarySubtype::Uuid,
                bytes: u.to_vec(),
            }),
            Bson::Decimal128("1.50".parse::<Decimal128>().unwrap()),
        ];
        for id in ids {
            let raw = bson::RawBson::try_from(id.clone()).unwrap();
            let key = id_key(raw.as_raw_bson_ref()).unwrap();
            assert_eq!(key.len(), 1);
            assert_eq!(id_of(&key).unwrap(), id, "{key:?}");
        }
        // Values of different types never share a key.
        let a = id_key(bson::RawBsonRef::Int32(1)).unwrap();
        let b = id_key(bson::RawBsonRef::String("1")).unwrap();
        assert_ne!(a, b);
    }
    use mongodb::bson::{
        self, Binary, DateTime, Decimal128, oid::ObjectId, rawdoc,
        spec::BinarySubtype,
    };

    fn json(v: CanonicalValue) -> serde_json::Value {
        match v {
            CanonicalValue::Db(DbValue::Json(j)) => {
                serde_json::from_str(j.as_str()).unwrap()
            }
            other => panic!("not JSON: {other:?}"),
        }
    }

    #[test]
    fn keys_of_different_types_never_share_a_value() {
        let oid = ObjectId::parse_str("665f1c2e9b1e8a3d4c5b6a79").unwrap();
        let d = rawdoc! {"o": oid, "s": "665f1c2e9b1e8a3d4c5b6a79"};
        let o = key_value(d.get("o").unwrap().unwrap()).unwrap();
        let s = key_value(d.get("s").unwrap().unwrap()).unwrap();
        assert_ne!(o, s);
        assert_eq!(
            o,
            CanonicalValue::Db(DbValue::Text(
                r#"{"$oid":"665f1c2e9b1e8a3d4c5b6a79"}"#.into()
            ))
        );
    }

    #[test]
    fn key_values_are_typed() {
        let oid = ObjectId::parse_str("665f1c2e9b1e8a3d4c5b6a79").unwrap();
        let uuid = [7u8; 16];
        let d = rawdoc! {
            "o": oid,
            "s": "abc",
            "i": 5i32,
            "l": 6i64,
            "u": Binary { subtype: BinarySubtype::Uuid, bytes: uuid.to_vec() },
            "d": Decimal128::from_bytes([0u8; 16]),
        };
        let v = |k: &str| key_value(d.get(k).unwrap().unwrap()).unwrap();
        assert_eq!(
            v("o"),
            CanonicalValue::Db(DbValue::Text(
                r#"{"$oid":"665f1c2e9b1e8a3d4c5b6a79"}"#.into()
            ))
        );
        assert_eq!(v("s"), CanonicalValue::Db(DbValue::Text("abc".into())));
        assert_eq!(
            v("i"),
            CanonicalValue::Db(DbValue::Int {
                value: 5,
                width: IntWidth::W32
            })
        );
        assert_eq!(
            v("l"),
            CanonicalValue::Db(DbValue::Int {
                value: 6,
                width: IntWidth::W64
            })
        );
        assert_eq!(v("u"), CanonicalValue::Db(DbValue::Uuid(uuid)));
        match v("d") {
            CanonicalValue::Db(DbValue::Text(t)) => {
                assert!(t.contains("$numberDecimal"), "{t}")
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn relaxed_json_keeps_values() {
        let d = rawdoc! {"a": 5i64, "d": 1.5, "t": DateTime::from_millis(0)};
        assert_eq!(
            json(document_value(&d, JsonMode::Relaxed).unwrap()),
            serde_json::json!({"a": 5, "d": 1.5, "t": {"$date": "1970-01-01T00:00:00Z"}})
        );
    }

    #[test]
    fn canonical_json_keeps_types() {
        let d = rawdoc! {"a": 5i64, "d": 1.5, "t": DateTime::from_millis(0)};
        assert_eq!(
            json(document_value(&d, JsonMode::Canonical).unwrap()),
            serde_json::json!({
                "a": {"$numberLong": "5"},
                "d": {"$numberDouble": "1.5"},
                "t": {"$date": {"$numberLong": "0"}}
            })
        );
    }

    #[test]
    fn decimal_binary_and_object_id_are_the_same_in_both_modes() {
        let d = rawdoc! {
            "o": ObjectId::parse_str("665f1c2e9b1e8a3d4c5b6a79").unwrap(),
            "b": Binary { subtype: BinarySubtype::Generic, bytes: vec![1, 2] },
            "m": "12.50".parse::<Decimal128>().unwrap(),
        };
        assert_eq!(
            json(document_value(&d, JsonMode::Relaxed).unwrap()),
            json(document_value(&d, JsonMode::Canonical).unwrap())
        );
    }

    #[test]
    fn a_date_outside_1970_to_9999_is_canonical_in_relaxed_mode() {
        let d = rawdoc! {"t": DateTime::from_millis(-1000)};
        assert_eq!(
            json(document_value(&d, JsonMode::Relaxed).unwrap()),
            serde_json::json!({"t": {"$date": {"$numberLong": "-1000"}}})
        );
    }

    #[test]
    fn key_columns_follow_the_document_key() {
        let k = rawdoc! {"region": "eu", "_id": 3i32};
        let cols = key_columns(&k).unwrap();
        assert_eq!(
            cols.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>(),
            ["region", "_id"]
        );
        let _ = bson::doc! {};
        // A shard key field inside a sub-document is refused, never lost.
        let e = key_columns(&rawdoc! {"a.b": 5i32, "_id": 1i32}).unwrap_err();
        assert!(e.contains("a.b") && e.contains("not supported"), "{e}");
    }
}
