//! The pipeline's schema context: an event's schema reference resolved to
//! the declared column types of exactly that registered version, for the
//! processors (see `deltaforge_core::canonical::schema`).
//!
//! Versions are read through the source's schema loader and typed by the
//! source's own type mapping (`sources::declared_types`). Resolved versions
//! are immutable, so they are cached by their exact (table, fingerprint,
//! sequence) in a bounded cache (oldest evicted first).

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use async_trait::async_trait;
use deltaforge_core::canonical::schema::{
    ColumnTypes, SchemaContext, SchemaContextError, SchemaRef,
};
use parking_lot::Mutex;
use sources::ArcSchemaLoader;

/// Resolved versions kept at most.
pub const DEFAULT_CAPACITY: usize = 4096;

/// A bounded first-in-first-out cache of resolved versions.
struct Bounded {
    capacity: usize,
    map: HashMap<SchemaRef, Arc<ColumnTypes>>,
    order: VecDeque<SchemaRef>,
}

impl Bounded {
    fn get(&self, r: &SchemaRef) -> Option<Arc<ColumnTypes>> {
        self.map.get(r).cloned()
    }

    fn insert(&mut self, r: SchemaRef, t: Arc<ColumnTypes>) {
        if self.map.insert(r.clone(), t).is_none() {
            self.order.push_back(r);
            while self.order.len() > self.capacity {
                if let Some(old) = self.order.pop_front() {
                    self.map.remove(&old);
                }
            }
        }
    }
}

/// The schema context of a pipeline whose source has a schema loader.
pub struct LoaderSchemaContext {
    loader: ArcSchemaLoader,
    cache: Mutex<Bounded>,
}

impl LoaderSchemaContext {
    pub fn new(loader: ArcSchemaLoader, capacity: usize) -> Self {
        Self {
            loader,
            cache: Mutex::new(Bounded {
                capacity: capacity.max(1),
                map: HashMap::new(),
                order: VecDeque::new(),
            }),
        }
    }

    #[cfg(test)]
    fn cached(&self) -> usize {
        self.cache.lock().map.len()
    }
}

#[async_trait]
impl SchemaContext for LoaderSchemaContext {
    async fn resolve(
        &self,
        r: &SchemaRef,
    ) -> Result<Arc<ColumnTypes>, SchemaContextError> {
        if let Some(t) = self.cache.lock().get(r) {
            return Ok(t);
        }
        let table = format!("{}.{}", r.namespace, r.table);
        let loaded = match self
            .loader
            .load_version(&r.namespace, &r.table, &r.fingerprint, r.sequence)
            .await
        {
            Ok(Some(loaded)) => loaded,
            Ok(None) => {
                return Err(SchemaContextError::Conflict(format!(
                    "{table}: schema version {} is not registered",
                    r.fingerprint
                )));
            }
            Err(e)
                if e.downcast_ref::<sources::schema_loader::SchemaVersionConflict>()
                    .is_some() =>
            {
                return Err(SchemaContextError::Conflict(format!("{table}: {e:#}")));
            }
            Err(e) => {
                return Err(SchemaContextError::Unavailable(format!("{table}: {e:#}")));
            }
        };
        if loaded.fingerprint != r.fingerprint {
            return Err(SchemaContextError::Conflict(format!(
                "{table}: loaded version {} for reference {}",
                loaded.fingerprint, r.fingerprint
            )));
        }
        let types = sources::declared_types::column_types(
            &r.connector,
            &loaded.schema_json,
            r.fingerprint.as_str().into(),
            r.sequence,
        )
        .map_err(|e| {
            SchemaContextError::Conflict(format!(
                "{table}: incompatible source metadata: {e:#}"
            ))
        })?;
        let types = Arc::new(types);
        self.cache.lock().insert(r.clone(), Arc::clone(&types));
        Ok(types)
    }
}

/// Each column's declared type text in a schema (MySQL `column_type`,
/// PostgreSQL catalog `data_type`).
fn declared_types(
    schema_json: &serde_json::Value,
) -> std::collections::BTreeMap<String, String> {
    schema_json["columns"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|c| {
                    let name = c["name"].as_str()?;
                    // MySQL: the full column type. PostgreSQL: the type
                    // name with its length or precision and scale.
                    if let Some(t) = c["column_type"].as_str() {
                        return Some((name.to_string(), t.to_string()));
                    }
                    let base = c["data_type"].as_str()?;
                    let t = match (
                        c["char_max_length"].as_i64(),
                        c["numeric_precision"].as_i64(),
                        c["numeric_scale"].as_i64(),
                    ) {
                        (Some(n), _, _) if !base.contains('(') => {
                            format!("{base}({n})")
                        }
                        (_, Some(p), Some(s)) if base == "numeric" => {
                            format!("numeric({p},{s})")
                        }
                        _ => base.to_string(),
                    };
                    Some((name.to_string(), t))
                })
                .collect()
        })
        .unwrap_or_default()
}

/// Each column's default expression in a catalog schema (`default_value`).
fn catalog_defaults(
    schema_json: &serde_json::Value,
) -> std::collections::BTreeMap<String, Option<String>> {
    schema_json["columns"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|c| {
                    Some((
                        c["name"].as_str()?.to_string(),
                        c["default_value"].as_str().map(str::to_string),
                    ))
                })
                .collect()
        })
        .unwrap_or_default()
}

/// The key of a schema version. A PostgreSQL version from the replication
/// stream (`pg_event_v2`) marks the replica identity columns: with the
/// default identity they are the primary key, with an index identity a
/// unique not-null key; with a full identity the primary key comes from the
/// catalog (each of its columns must be in the version); with no identity
/// there is none. Other versions carry their primary key.
async fn version_key(
    loader: &ArcSchemaLoader,
    r: &SchemaRef,
    loaded: &sources::schema_loader::LoadedSchema,
) -> anyhow::Result<Vec<String>> {
    let json = &loaded.schema_json;
    if json["format"].as_str() != Some("pg_event_v2") {
        return Ok(loaded.primary_key.clone());
    }
    let columns: Vec<(&str, bool)> = json["columns"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|c| {
                    Some((
                        c["name"].as_str()?,
                        c["key"].as_bool().unwrap_or(false),
                    ))
                })
                .collect()
        })
        .unwrap_or_default();
    match json["replica_identity"].as_str() {
        Some("d") | Some("i") => Ok(columns
            .iter()
            .filter(|(_, k)| *k)
            .map(|(n, _)| n.to_string())
            .collect()),
        Some("f") => {
            let catalog = loader.load(&r.namespace, &r.table).await?;
            let in_version = |k: &String| columns.iter().any(|(n, _)| n == k);
            if catalog.primary_key.iter().all(in_version) {
                Ok(catalog.primary_key)
            } else {
                anyhow::bail!(
                    "{}.{}: the catalog primary key {:?} is not in schema \
                     version {}",
                    r.namespace,
                    r.table,
                    catalog.primary_key,
                    r.fingerprint
                )
            }
        }
        _ => Ok(Vec::new()),
    }
}

/// The PostgreSQL sink's table resolver: an event's schema reference to
/// the declared types and the primary key of exactly that version.
pub fn build_pg_table_resolver(
    loader: ArcSchemaLoader,
) -> sinks::postgres::PgTableResolver {
    let context = Arc::new(LoaderSchemaContext::new(
        Arc::clone(&loader),
        DEFAULT_CAPACITY,
    ));
    Arc::new(move |r: SchemaRef| {
        let context = Arc::clone(&context);
        let loader = Arc::clone(&loader);
        Box::pin(async move {
            if r.fingerprint.is_empty() {
                // The table's current catalog schema (a snapshot row
                // without a version).
                let latest = loader.load(&r.namespace, &r.table).await?;
                let types = sources::declared_types::column_types(
                    &r.connector,
                    &latest.schema_json,
                    latest.fingerprint.as_str().into(),
                    None,
                )?;
                return Ok(sinks::postgres::TableAtVersion {
                    types: Arc::new(types),
                    primary_key: latest.primary_key.clone(),
                    defaults: catalog_defaults(&latest.schema_json),
                    declared: declared_types(&latest.schema_json),
                });
            }
            let types = context
                .resolve(&r)
                .await
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            let loaded = loader
                .load_version(
                    &r.namespace,
                    &r.table,
                    &r.fingerprint,
                    r.sequence,
                )
                .await?
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "{}.{}: schema version {} is not registered",
                        r.namespace,
                        r.table,
                        r.fingerprint
                    )
                })?;
            let primary_key = version_key(&loader, &r, &loaded).await?;
            // Defaults matter only for a column the version adds: the
            // version's own schema first (a MySQL version carries them), then
            // the catalog, read again from the source when a column of the
            // version is missing there. A column still missing has no default
            // information, which the sink treats as unknown.
            let mut defaults = catalog_defaults(&loaded.schema_json);
            let missing =
                |d: &std::collections::BTreeMap<String, Option<String>>| {
                    types.columns().iter().any(|(c, _)| !d.contains_key(c))
                };
            if missing(&defaults)
                && let Ok(latest) = loader.load(&r.namespace, &r.table).await
            {
                for (k, v) in catalog_defaults(&latest.schema_json) {
                    defaults.entry(k).or_insert(v);
                }
            }
            if missing(&defaults)
                && let Ok(fresh) = loader.reload(&r.namespace, &r.table).await
            {
                for (k, v) in catalog_defaults(&fresh.schema_json) {
                    defaults.entry(k).or_insert(v);
                }
            }
            // Declared types: the version's own (MySQL), else the catalog's.
            let mut declared = declared_types(&loaded.schema_json);
            if declared.is_empty()
                && let Ok(latest) = loader.load(&r.namespace, &r.table).await
            {
                declared = declared_types(&latest.schema_json);
            }
            Ok(sinks::postgres::TableAtVersion {
                types,
                primary_key,
                defaults,
                declared,
            })
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_cache_is_bounded_oldest_first() {
        let mut c = Bounded {
            capacity: 2,
            map: HashMap::new(),
            order: VecDeque::new(),
        };
        let r = |fp: &str| SchemaRef {
            connector: "mysql".into(),
            database: "d".into(),
            namespace: "d".into(),
            table: "t".into(),
            fingerprint: fp.into(),
            sequence: Some(1),
        };
        let t = Arc::new(ColumnTypes::new("x".into(), Some(1), vec![]));
        c.insert(r("a"), t.clone());
        c.insert(r("b"), t.clone());
        c.insert(r("a"), t.clone());
        c.insert(r("c"), t.clone());
        assert!(c.get(&r("a")).is_none(), "oldest evicted");
        assert!(c.get(&r("b")).is_some() && c.get(&r("c")).is_some());
        assert_eq!(c.map.len(), 2);
        // The exact sequence is part of the key.
        let mut other = r("c");
        other.sequence = Some(2);
        assert!(c.get(&other).is_none());
        let _ = LoaderSchemaContext::cached;
    }
}
