//! The MariaDB schema loader: the registered versions only.
//!
//! The MariaDB source records every table shape it reads (catalog capture
//! proven against the binlog), so the loader never reads the catalog: a
//! live read here could not be bound to a binlog position. Encoders get
//! the version an event was stamped with; `load` gives a table's latest
//! recorded version. A schema reload is refused (the stream records new
//! shapes when a DDL passes).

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

/// Registered MariaDB table versions, by the source's topology lineage.
pub struct MariadbSchemaLoader {
    registry: Arc<DurableSchemaRegistry>,
    scope: SharedRegistryScope,
    /// The latest version of each table `load` gave, with the scope
    /// generation it was read under (for the API's list).
    seen: Mutex<BTreeMap<(String, String), (u64, SchemaListEntry)>>,
}

impl MariadbSchemaLoader {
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
impl SourceSchemaLoader for MariadbSchemaLoader {
    fn source_type(&self) -> &'static str {
        "mariadb"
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
                "no schema of {db}.{table} is recorded yet (the MariaDB source \
                 records a table's schema when it first reads its rows)"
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
            source_type: "mariadb",
        }
        .into())
    }

    async fn reload_all(
        &self,
        _patterns: &[String],
    ) -> anyhow::Result<Vec<(String, String)>> {
        Err(SchemaReloadUnsupported {
            source_type: "mariadb",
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
