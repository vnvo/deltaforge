//! The schema of a collection: its key columns (names and types, from a
//! row's key) and `document`. One version per key shape is registered.

use deltaforge_core::canonical::{CanonicalValue, DbValue};
use serde::{Deserialize, Serialize};

/// The type of a column of a collection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MongoKind {
    /// An int32 or int64 key value.
    Int64,
    /// A string key value, or the canonical Extended JSON of another one.
    Text,
    /// A UUID binary (subtype 4) key value.
    Uuid,
    /// The document.
    Json,
}

/// A column of a collection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MongoColumn {
    pub name: String,
    pub kind: MongoKind,
}

/// A collection's schema for one key shape: the key columns in key order,
/// then `document`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MongoTableSchema {
    pub columns: Vec<MongoColumn>,
    pub primary_key: Vec<String>,
}

/// The schema of a row whose key columns are `key`.
pub fn schema_of(
    key: &[(String, CanonicalValue)],
) -> Result<MongoTableSchema, String> {
    let mut columns = Vec::with_capacity(key.len() + 1);
    for (name, value) in key {
        let kind = match value {
            CanonicalValue::Db(DbValue::Int { .. }) => MongoKind::Int64,
            CanonicalValue::Db(DbValue::Text(_)) => MongoKind::Text,
            CanonicalValue::Db(DbValue::Uuid(_)) => MongoKind::Uuid,
            other => {
                return Err(format!(
                    "key column {name} has a value of no key type: {other:?}"
                ));
            }
        };
        columns.push(MongoColumn {
            name: name.clone(),
            kind,
        });
    }
    columns.push(MongoColumn {
        name: "document".to_string(),
        kind: MongoKind::Json,
    });
    Ok(MongoTableSchema {
        columns,
        primary_key: key.iter().map(|(n, _)| n.clone()).collect(),
    })
}

impl MongoTableSchema {
    /// The registry fingerprint of this shape.
    pub fn fingerprint(&self) -> String {
        schema_registry::compute_fingerprint(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use deltaforge_core::canonical::{CanonicalValue, DbValue, IntWidth};

    fn int(v: i64, width: IntWidth) -> CanonicalValue {
        CanonicalValue::Db(DbValue::Int { value: v, width })
    }

    fn text(s: &str) -> CanonicalValue {
        CanonicalValue::Db(DbValue::Text(s.into()))
    }

    #[test]
    fn int32_and_int64_keys_have_one_schema() {
        let a = schema_of(&[("_id".into(), int(5, IntWidth::W32))]).unwrap();
        let b = schema_of(&[("_id".into(), int(5, IntWidth::W64))]).unwrap();
        assert_eq!(a.fingerprint(), b.fingerprint());
        assert_eq!(a.primary_key, ["_id"]);
        assert_eq!(a.columns.last().unwrap().name, "document");
    }

    #[test]
    fn another_key_type_is_another_schema() {
        let i = schema_of(&[("_id".into(), int(5, IntWidth::W64))]).unwrap();
        let t = schema_of(&[("_id".into(), text("5"))]).unwrap();
        assert_ne!(i.fingerprint(), t.fingerprint());
    }
}
