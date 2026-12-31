//! The MongoDB schema loader: the registered versions only.
//!
//! A collection has no catalog schema: the source registers one version per
//! key shape (its key columns and `document`) when it first sends a row of
//! that shape. Encoders and sinks get the version an event was stamped
//! with; `load` gives a collection's latest recorded version. A schema
//! reload is refused.

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use std::sync::Mutex;
use storage::DurableSchemaRegistry;

use crate::registry_scope::SharedRegistryScope;
use crate::schema_loader::{
    LoadedSchema, SchemaListEntry, SchemaReloadUnsupported, SourceSchemaLoader,
    load_registered_version, registered_schema,
};

/// Registered MongoDB collection versions, by the source's lineage.
pub struct MongodbSchemaLoader {
    registry: Arc<DurableSchemaRegistry>,
    scope: SharedRegistryScope,
    /// The latest version of each table `load` gave, with the scope
    /// generation it was read under (for the API's list).
    seen: Mutex<BTreeMap<(String, String), (u64, SchemaListEntry)>>,
}

impl MongodbSchemaLoader {
    pub fn new(
        registry: Arc<DurableSchemaRegistry>,
        scope: SharedRegistryScope,
    ) -> Self {
        Self {
            registry,
            scope,
            seen: Mutex::new(BTreeMap::new()),
        }
    }
}

#[async_trait]
impl SourceSchemaLoader for MongodbSchemaLoader {
    fn source_type(&self) -> &'static str {
        "mongodb"
    }

    async fn load(
        &self,
        db: &str,
        table: &str,
    ) -> anyhow::Result<LoadedSchema> {
        let scope = self.scope.current()?;
        let generation = self.scope.generation();
        let Some(v) = self.registry.get_latest(&scope.key(db, table)).await?
        else {
            anyhow::bail!(
                "no schema of {db}.{table} is recorded yet (the MongoDB source \
                 records a collection's schema when it first sends its rows)"
            );
        };
        let loaded = registered_schema(db, table, &v);
        self.seen.lock().expect("schema list").insert(
            (db.to_string(), table.to_string()),
            (generation, SchemaListEntry::from(&loaded)),
        );
        Ok(loaded)
    }

    async fn reload(
        &self,
        _db: &str,
        _table: &str,
    ) -> anyhow::Result<LoadedSchema> {
        Err(SchemaReloadUnsupported {
            source_type: "mongodb",
        }
        .into())
    }

    async fn reload_all(
        &self,
        _patterns: &[String],
    ) -> anyhow::Result<Vec<(String, String)>> {
        Err(SchemaReloadUnsupported {
            source_type: "mongodb",
        }
        .into())
    }

    async fn list_cached(&self) -> Vec<SchemaListEntry> {
        let generation = self.scope.generation();
        self.seen
            .lock()
            .expect("schema list")
            .values()
            .filter(|(g, _)| *g == generation)
            .map(|(_, e)| e.clone())
            .collect()
    }

    fn lineage_established(&self) -> bool {
        self.scope.generation() != 0
    }

    async fn load_version(
        &self,
        db: &str,
        table: &str,
        fingerprint: &str,
        sequence: Option<u64>,
    ) -> anyhow::Result<Option<LoadedSchema>> {
        let key = self.scope.current()?.key(db, table);
        load_registered_version(
            &self.registry,
            &key,
            db,
            table,
            fingerprint,
            sequence,
        )
        .await
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema_loader::SourceSchemaLoader;
    use deltaforge_core::canonical::{CanonicalValue, DbValue};

    #[tokio::test]
    async fn the_loader_gives_registered_versions() {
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
            storage::adapters::schema_key::LineageDescriptor::mongodb(
                "6b35371ca7ef8a124b65b294",
            )
            .unwrap(),
        )
        .await
        .unwrap();
        let versions = super::super::versions::Versions::new(
            Arc::clone(&registry),
            scope.clone(),
        );
        let stamp = versions
            .of(
                "shop",
                "orders",
                &[(
                    "_id".into(),
                    CanonicalValue::Db(DbValue::Text("a".into())),
                )],
            )
            .await
            .unwrap();
        let loader = MongodbSchemaLoader::new(registry, scope);
        assert_eq!(loader.source_type(), "mongodb");
        let latest = loader.load("shop", "orders").await.unwrap();
        assert_eq!(latest.columns, ["_id", "document"]);
        assert_eq!(latest.primary_key, ["_id"]);
        let v = loader
            .load_version(
                "shop",
                "orders",
                &stamp.fingerprint,
                Some(stamp.sequence),
            )
            .await
            .unwrap()
            .expect("the version");
        assert_eq!(v.fingerprint, latest.fingerprint);
        assert!(loader.reload("shop", "orders").await.is_err());
    }
}
