//! The registered schema versions of the source's collections: one per key
//! shape, registered at its first row and cached for the process run.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use deltaforge_core::canonical::CanonicalValue;
use deltaforge_core::{SourceError, SourceResult};
use storage::DurableSchemaRegistry;

use super::schema::schema_of;
use crate::registry_scope::SharedRegistryScope;

/// The registered version a row carries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stamp {
    /// The fingerprint (the event's `schema_version`).
    pub fingerprint: Arc<str>,
    /// The version's registry sequence (the event's `schema_sequence`).
    pub sequence: u64,
    /// The version number of the collection.
    pub version: i32,
}

/// The registered versions of the collections, by key shape.
pub struct Versions {
    registry: Arc<DurableSchemaRegistry>,
    scope: SharedRegistryScope,
    cache: Mutex<HashMap<(String, String, String), Stamp>>,
}

impl Versions {
    pub fn new(
        registry: Arc<DurableSchemaRegistry>,
        scope: SharedRegistryScope,
    ) -> Self {
        Self {
            registry,
            scope,
            cache: Mutex::new(HashMap::new()),
        }
    }

    /// The version of a row of `db.coll` whose key columns are `key`
    /// (registered at the first row of its key shape).
    pub async fn of(
        &self,
        db: &str,
        coll: &str,
        key: &[(String, CanonicalValue)],
    ) -> SourceResult<Stamp> {
        let schema = schema_of(key).map_err(|e| SourceError::Schema {
            details: format!("{db}.{coll}: {e}").into(),
        })?;
        let fingerprint = schema.fingerprint();
        let cache_key = (db.to_string(), coll.to_string(), fingerprint.clone());
        if let Some(s) = self.cache.lock().expect("versions").get(&cache_key) {
            return Ok(s.clone());
        }
        let scope = self
            .scope
            .current()
            .map_err(|e| SourceError::Other(anyhow::anyhow!("{e}")))?;
        let json = serde_json::to_value(&schema)
            .map_err(|e| SourceError::Other(e.into()))?;
        let registered = self
            .registry
            .register_version(&scope.key(db, coll), &fingerprint, &json, None)
            .await
            .map_err(|e| {
                SourceError::Other(anyhow::anyhow!(
                    "register the schema of {db}.{coll}: {e:#}"
                ))
            })?;
        let stamp = Stamp {
            fingerprint: Arc::from(fingerprint.as_str()),
            sequence: registered.sequence,
            version: registered.version,
        };
        self.cache
            .lock()
            .expect("versions")
            .insert(cache_key, stamp.clone());
        Ok(stamp)
    }
}

/// A cache over a fresh in-memory registry, its scope established (tests).
#[cfg(test)]
pub(crate) async fn for_tests() -> Arc<Versions> {
    let backend: storage::ArcStorageBackend =
        Arc::new(storage::MemoryStorageBackend::new());
    let registry = DurableSchemaRegistry::new(backend.clone()).await.unwrap();
    let scope = SharedRegistryScope::new("mongo");
    crate::registry_scope::establish_scope(
        &backend,
        &scope,
        "acme",
        "mongo",
        storage::adapters::schema_key::LineageDescriptor::mongodb(
            "6b35371ca7ef8a124b65b294",
        )
        .unwrap(),
    )
    .await
    .unwrap();
    Arc::new(Versions::new(registry, scope))
}

#[cfg(test)]
mod tests {
    use super::*;
    use deltaforge_core::canonical::{CanonicalValue, DbValue, IntWidth};
    use storage::adapters::schema_key::LineageDescriptor;

    async fn versions()
    -> (Versions, Arc<DurableSchemaRegistry>, SharedRegistryScope) {
        let backend: storage::ArcStorageBackend =
            Arc::new(storage::MemoryStorageBackend::new());
        let registry =
            DurableSchemaRegistry::new(backend.clone()).await.unwrap();
        let scope = SharedRegistryScope::new("mongo");
        crate::registry_scope::establish_scope(
            &backend,
            &scope,
            "acme",
            "mongo",
            LineageDescriptor::mongodb("6b35371ca7ef8a124b65b294").unwrap(),
        )
        .await
        .unwrap();
        (
            Versions::new(Arc::clone(&registry), scope.clone()),
            registry,
            scope,
        )
    }

    fn int(v: i64) -> Vec<(String, CanonicalValue)> {
        vec![(
            "_id".into(),
            CanonicalValue::Db(DbValue::Int {
                value: v,
                width: IntWidth::W32,
            }),
        )]
    }

    #[tokio::test]
    async fn a_key_shape_is_registered_once() {
        let (v, registry, scope) = versions().await;
        let a = v.of("shop", "orders", &int(1)).await.unwrap();
        let b = v.of("shop", "orders", &int(2)).await.unwrap();
        assert_eq!(a, b);
        let key = scope.current().unwrap().key("shop", "orders");
        let latest = registry.get_latest(&key).await.unwrap().unwrap();
        assert_eq!(latest.version, 1);
        assert_eq!(latest.hash, *a.fingerprint);
        assert_eq!(latest.sequence, a.sequence);
    }

    #[tokio::test]
    async fn a_new_key_type_is_a_new_version() {
        let (v, _, _) = versions().await;
        let a = v.of("shop", "orders", &int(1)).await.unwrap();
        let t = v
            .of(
                "shop",
                "orders",
                &[(
                    "_id".into(),
                    CanonicalValue::Db(DbValue::Text("x".into())),
                )],
            )
            .await
            .unwrap();
        assert_eq!((a.version, t.version), (1, 2));
        assert_ne!(a.fingerprint, t.fingerprint);
    }
}
