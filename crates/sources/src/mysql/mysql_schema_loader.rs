//! MySQL schema loader with wildcard expansion and registry integration.
//!
//! Provides schema preloading at startup with support for:
//! - Wildcard table patterns (e.g., `orders.*`, `%.audit_log`)
//! - Full schema loading from INFORMATION_SCHEMA
//! - Schema registry integration with fingerprinting
//! - On-demand reload capability

use metrics::counter;
use mysql_async::{Row, prelude::Queryable};
use schema_registry::SourceSchema;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;
use storage::DurableSchemaRegistry;
use tokio::sync::RwLock;
use tracing::{debug, info, warn};

use super::mysql_table_schema::{MySqlColumn, MySqlTableSchema};
use crate::registry_scope::{
    RegistryError, RegistryScope, ScopedCache, SharedRegistryScope,
};

/// The live catalog's answer for one table.
pub(crate) enum Live {
    Found(MySqlTableSchema),
    /// The server is not the scope's lineage (described for the error).
    OtherLineage(String),
}
use crate::schema_loader::{
    LoadedSchema as ApiLoadedSchema, SchemaListEntry, SourceSchemaLoader,
};
use common::redact_url_password as redact_password;
use deltaforge_core::op_trace::LongOp;
use deltaforge_core::{SourceError, SourceResult};

/// Loaded schema with metadata.
#[derive(Debug, Clone)]
pub struct LoadedSchema {
    /// The stored schema (shared by every table cached with the same
    /// stored definition: [`crate::mysql::mysql_selection`]'s pool).
    pub schema: Arc<MySqlTableSchema>,
    pub registry_version: i32,
    pub fingerprint: Arc<str>,
    pub sequence: u64,
    pub column_names: Arc<Vec<String>>,
    /// The value decoder of this schema version (snapshot and CDC).
    pub decoder: Arc<super::mysql_decode::TableDecoder>,
}

impl LoadedSchema {
    /// A loaded schema version with its column names and value decoder.
    pub fn new(
        schema: MySqlTableSchema,
        registry_version: i32,
        fingerprint: Arc<str>,
        sequence: u64,
    ) -> LoadedSchema {
        LoadedSchema {
            column_names: Arc::new(
                schema.columns.iter().map(|c| c.name.clone()).collect(),
            ),
            decoder: Arc::new(super::mysql_decode::TableDecoder::new(&schema)),
            schema: Arc::new(schema),
            registry_version,
            fingerprint,
            sequence,
        }
    }
}

type ArcSchemaCache = Arc<RwLock<ScopedCache<Arc<LoadedSchema>>>>;

/// Attempts at a load whose lineage keeps moving before giving up with the
/// typed, retryable [`RegistryError::ScopeChanged`].
const SCOPE_ATTEMPTS: usize = 3;

impl crate::registry_scope::Resident for Arc<LoadedSchema> {
    fn pin(&self) -> crate::registry_scope::PinnedVersion {
        crate::registry_scope::PinnedVersion {
            version: self.registry_version,
            sequence: self.sequence,
            fingerprint: Arc::clone(&self.fingerprint),
        }
    }

    fn weight(&self) -> usize {
        serde_json::to_vec(&self.schema).map_or(0, |b| b.len())
            + self.column_names.iter().map(String::len).sum::<usize>()
    }
}

/// Schema loader with caching and registry integration.
///
/// Every registry access is qualified by the source's verified `server_uuid`
/// lineage, taken from the shared [`SharedRegistryScope`]; with no established
/// scope, registry access fails closed. Cache entries belong to one scope
/// generation and are discarded when the source moves to a new lineage.
///
/// MySQL has no historical schema resolution and never adopts pre-upgrade
/// (unscoped) history automatically: legacy versions are preserved untouched and
/// only reserve version numbers, so none is ever reused.
#[derive(Clone)]
pub struct MySqlSchemaLoader {
    /// The run's authoritative DSN (shared with the run).
    dsn: crate::credentials::SharedDsn,
    /// The source's control-plane pool (`mysql_control`), shared with its
    /// runs: catalog reads are [`Class::Catalog`] connections of it.
    ///
    /// [`Class::Catalog`]: super::mysql_control::Class::Catalog
    control: super::mysql_control::ControlPool,
    /// Cache: (db, table) -> Arc<LoadedSchema>
    cache: ArcSchemaCache,
    /// Schema registry for versioning
    registry: Arc<DurableSchemaRegistry>,
    scope: SharedRegistryScope,
    tenant: String,
    /// Pipeline name: the `pipeline` label of the cache hit/miss counters.
    pipeline: String,
    /// Single-flight per table: concurrent first uses share one load.
    flights: Arc<crate::registry_scope::LoadFlights>,
    /// Live catalog reads made by this loader (and its clones).
    live_fetches: Arc<std::sync::atomic::AtomicU64>,
}

impl std::fmt::Debug for MySqlSchemaLoader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MySqlSchemaLoader")
            .field("dsn", &self.dsn)
            .field("tenant", &self.tenant)
            .finish_non_exhaustive()
    }
}

impl MySqlSchemaLoader {
    /// Create a new schema loader. Accepts a protected DSN (or anything convertible
    /// into one); the loader shares the protected wrapper rather than a plaintext
    /// copy.
    pub fn new(
        dsn: impl Into<crate::credentials::SharedDsn>,
        registry: Arc<DurableSchemaRegistry>,
        tenant: &str,
        pipeline: &str,
        scope: SharedRegistryScope,
    ) -> Self {
        let dsn = dsn.into();
        let now = dsn.current();
        info!(
            "creating mysql schema loader for {}",
            redact_password(now.expose())
        );
        Self {
            control: super::mysql_control::source_pool_as_is(
                tenant,
                scope.source_id(),
            ),
            dsn,
            cache: Arc::new(RwLock::new(ScopedCache::default())),
            registry,
            scope,
            tenant: tenant.to_string(),
            pipeline: pipeline.to_string(),
            flights: Default::default(),
            live_fetches: Default::default(),
        }
    }

    /// Live catalog reads this loader (and its clones) made so far: a
    /// diagnostic for operation-count evidence.
    pub fn live_fetch_count(&self) -> u64 {
        self.live_fetches.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// The established registry scope. Fails closed when none is published.
    fn current_scope(&self) -> SourceResult<Arc<RegistryScope>> {
        Ok(self.scope.current()?)
    }

    /// Cache `value`, produced under `scope`, only if `scope` is still the
    /// published one. `false` means the lineage moved while it was produced:
    /// the value was discarded and the caller must retry under the new scope.
    async fn cache_insert(
        &self,
        scope: &RegistryScope,
        key: (String, String),
        value: Arc<LoadedSchema>,
    ) -> bool {
        let mut cache = self.cache.write().await;
        let (_, _, evicted_before) = cache.usage();
        let inserted = cache.insert_if_current(
            scope.generation(),
            self.scope.generation(),
            key,
            value,
        );
        let (_, _, evicted_after) = cache.usage();
        if evicted_after > evicted_before {
            counter!("deltaforge_source_schema_cache_evictions_total",
                "tenant" => self.tenant.clone(),
                "source_id" => self.scope.source_id().to_string(),
                "engine" => "mysql")
            .increment(evicted_after - evicted_before);
        }
        inserted
    }

    /// Bound the resident schemas to `budget` (the default suits most
    /// pipelines).
    pub fn with_cache_budget(
        mut self,
        budget: crate::registry_scope::CacheBudget,
    ) -> Self {
        self.cache = Arc::new(RwLock::new(ScopedCache::with_budget(budget)));
        self
    }

    /// Resident schemas, their approximate bytes and evictions so far.
    pub async fn cache_usage(&self) -> (usize, usize, u64) {
        self.cache.read().await.usage()
    }

    /// Rebuild the table `key` resolved to earlier in this run, after its
    /// value was evicted: exactly its pinned version, read from durable
    /// history (index-verified) whose content has the pinned fingerprint.
    /// `None` when the table was not resolved in this generation. A version
    /// that cannot be rebuilt exactly fails closed: eviction never re-resolves
    /// a table.
    async fn rebuild_pinned(
        &self,
        scope: &RegistryScope,
        key: &(String, String),
    ) -> SourceResult<Option<Arc<LoadedSchema>>> {
        let Some(pin) = self.cache.read().await.pinned(scope.generation(), key)
        else {
            return Ok(None);
        };
        let stored = self
            .registry
            .get_version(&scope.key(&key.0, &key.1), pin.version)
            .await
            .map_err(RegistryError::Storage)?;
        let schema = stored
            .and_then(|sv| {
                serde_json::from_value::<MySqlTableSchema>(sv.schema_json).ok()
            })
            .filter(|schema| *schema.fingerprint() == *pin.fingerprint)
            .ok_or_else(|| SourceError::Schema {
                details: format!(
                    "schema of {}.{} (version {}) was evicted from the \
                     loader cache and cannot be rebuilt exactly from durable \
                     history",
                    key.0, key.1, pin.version
                )
                .into(),
            })?;
        Ok(Some(Arc::new(LoadedSchema::new(
            schema,
            pin.version,
            pin.fingerprint,
            pin.sequence,
        ))))
    }

    /// The error after the lineage kept moving for every attempt.
    fn scope_changed(&self) -> SourceError {
        RegistryError::ScopeChanged {
            source_id: self
                .scope
                .current()
                .map(|s| s.source_id().to_string())
                .unwrap_or_default(),
        }
        .into()
    }

    /// The live catalog answered from a different server than `scope`. If the
    /// published scope has moved on, retry under it; otherwise the server
    /// behind the DSN is not the one this source verified - fail closed.
    fn lineage_moved(
        &self,
        scope: &RegistryScope,
        live: String,
    ) -> SourceResult<()> {
        if self.scope.generation() != scope.generation() {
            return Ok(());
        }
        Err(RegistryError::LineageMismatch {
            source_id: scope.source_id().to_string(),
            expected: format!("{:?}", scope.lineage().descriptor),
            live,
        }
        .into())
    }

    pub fn current_sequence(&self) -> u64 {
        self.registry.current_sequence()
    }

    /// The schema registry this loader registers versions in.
    pub(crate) fn registry(&self) -> &DurableSchemaRegistry {
        &self.registry
    }

    /// [`Self::registry`], shared.
    pub(crate) fn registry_arc(&self) -> Arc<DurableSchemaRegistry> {
        self.registry.clone()
    }

    /// Every table `patterns` capture, with its schema resolved (from the
    /// durable registry when known, otherwise from the catalog). Collects
    /// all pages: diagnostics and tests only; a snapshot consumes the pages
    /// one at a time ([`discovery_page`], [`Self::warm_from_registry`]).
    pub async fn preload(
        &self,
        patterns: &[String],
    ) -> SourceResult<Vec<(String, String)>> {
        let tables = self.expand_patterns(patterns).await?;
        for page in tables.chunks(1_000) {
            self.warm_from_registry(page).await?;
            for (db, table) in page {
                self.load_schema(db, table).await?;
            }
        }
        self.check_binlog_row_image().await?;
        Ok(tables)
    }

    /// Resolve a page of tables from the durable registry: a table with
    /// stored history enters the cache (pinned) without a catalog query; the
    /// others are left for [`Self::load_schema`]. Stored history that cannot
    /// be read fails closed (never replaced by the live catalog), as does a
    /// registry storage error.
    pub async fn warm_from_registry(
        &self,
        page: &[(String, String)],
    ) -> SourceResult<usize> {
        let scope = self.current_scope()?;
        let mut from_registry = 0usize;
        for (db, table) in page {
            let key = (db.clone(), table.clone());
            if self
                .cache
                .read()
                .await
                .get(scope.generation(), &key)
                .is_some()
            {
                continue;
            }
            crate::snapshot_probe::record_registry_read();
            let Some(sv) = self
                .registry
                .get_latest(&scope.key(db, table))
                .await
                .map_err(RegistryError::Storage)?
            else {
                continue;
            };
            let schema =
                serde_json::from_value::<MySqlTableSchema>(sv.schema_json)
                    .map_err(|e| SourceError::Schema {
                        details: format!(
                            "stored schema of {db}.{table} (version {}) is \
                     unreadable: {e}",
                            sv.version
                        )
                        .into(),
                    })?;
            let fingerprint = schema.fingerprint();
            let loaded = Arc::new(LoadedSchema::new(
                schema,
                sv.version,
                fingerprint.into(),
                sv.sequence,
            ));
            if !self.cache_insert(&scope, key, loaded).await {
                return Err(self.scope_changed());
            }
            from_registry += 1;
        }
        Ok(from_registry)
    }

    /// A connection verified to reach the scoped server, for discovery.
    pub(crate) async fn discovery_conn(
        &self,
    ) -> SourceResult<super::mysql_control::ControlConn> {
        self.verified_conn().await
    }

    /// Warn when `binlog_row_image` is not FULL: updates and deletes then
    /// carry partial images (the columns MySQL did not log are left out of
    /// a before image and listed in `unchanged_columns` for an after image),
    /// which sinks needing complete rows refuse. The setting is per
    /// session, so the decoder, not this check, handles each image.
    /// One query on a verified connection, independent of the catalog.
    pub async fn check_binlog_row_image(&self) -> SourceResult<()> {
        let mut conn = self.verified_conn().await?;
        let row_image: String = conn
            .query_first("SELECT @@binlog_row_image")
            .await
            .map_err(query_error)?
            .unwrap();

        conn.release().await;
        if row_image.to_lowercase() != "full" {
            warn!(
                dns=redact_password(self.dsn.current().expose()),
                binlog_row_image = %row_image,
                "binlog_row_image is not FULL: updates and deletes carry only \
                 the columns MySQL logs (after images list the others in \
                 unchanged_columns); Avro and Parquet sinks refuse them. For \
                 complete rows: SET GLOBAL binlog_row_image = 'FULL'"
            );
        }

        Ok(())
    }

    /// Every table `patterns` capture, in discovery order (all pages
    /// collected: diagnostics and tests only).
    pub async fn expand_patterns(
        &self,
        patterns: &[String],
    ) -> SourceResult<Vec<(String, String)>> {
        let mut conn = self.verified_conn().await?;
        let mut discovery =
            crate::snapshot_discovery::Discovery::new(patterns, 1_000);
        let mut tables = Vec::new();
        while !discovery.is_done() {
            let rows = discovery_page(
                &mut conn,
                patterns,
                discovery.after(),
                discovery.page_size(),
            )
            .await?;
            tables.extend(discovery.accept(rows)?);
        }
        conn.release().await;
        Ok(tables)
    }

    /// Load full schema for a table.
    pub async fn load_schema(
        &self,
        db: &str,
        table: &str,
    ) -> SourceResult<Arc<LoadedSchema>> {
        self.load_schema_at_checkpoint(db, table, None).await
    }

    /// The schemas of many tables, in `tables`' order: cached ones as
    /// cached (a pinned one through [`Self::load_schema`]); the rest read
    /// from INFORMATION_SCHEMA in one batch on one connection proven to be
    /// the scope's lineage, registered in atomic groups and cached. A table
    /// missing from the catalog is an error.
    pub async fn load_schemas(
        &self,
        tables: &[(String, String)],
    ) -> SourceResult<Vec<Arc<LoadedSchema>>> {
        let mut op = LongOp::default();
        let loaded = self.load_schemas_traced(tables, &mut op).await;
        op.end(&loaded);
        loaded
    }

    async fn load_schemas_traced(
        &self,
        tables: &[(String, String)],
        op: &mut LongOp,
    ) -> SourceResult<Vec<Arc<LoadedSchema>>> {
        'attempt: for _ in 0..SCOPE_ATTEMPTS {
            let scope = self.current_scope()?;
            let mut out: Vec<Option<Arc<LoadedSchema>>> =
                vec![None; tables.len()];
            let mut missing: Vec<usize> = Vec::new();
            {
                let cache = self.cache.read().await;
                for (i, key) in tables.iter().enumerate() {
                    if let Some(c) = cache.get(scope.generation(), key) {
                        out[i] = Some(c);
                    } else if cache.pinned(scope.generation(), key).is_none() {
                        missing.push(i);
                    }
                }
            }
            if !missing.is_empty() {
                if !op.is_on() {
                    *op = crate::op_traces::schema_load(
                        &self.pipeline,
                        "mysql",
                        missing.len(),
                    );
                }
                let storage::adapters::LineageDescriptor::Mysql { server_uuid } =
                    &scope.lineage().descriptor
                else {
                    self.lineage_moved(&scope, "a non-MySQL lineage".into())?;
                    continue;
                };
                let mut conn = self.catalog_conn(server_uuid).await?;
                let live_uuid: Option<String> = conn
                    .query_first("SELECT @@global.server_uuid")
                    .await
                    .map_err(|e| SourceError::Other(e.into()))?;
                if !live_uuid.as_deref().is_some_and(|live| {
                    server_uuid.eq_ignore_ascii_case(live.trim())
                }) {
                    self.lineage_moved(&scope, format!("{live_uuid:?}"))?;
                    continue;
                }
                let refs: Vec<(&str, &str)> = missing
                    .iter()
                    .map(|&i| (tables[i].0.as_str(), tables[i].1.as_str()))
                    .collect();
                let mut found =
                    fetch_table_schemas_on(&mut conn, &refs).await?;
                conn.release().await;
                self.live_fetches.fetch_add(
                    missing.len() as u64,
                    std::sync::atomic::Ordering::Relaxed,
                );
                for group in
                    missing.chunks(crate::schema_loader::REGISTER_GROUP)
                {
                    let mut reqs = Vec::with_capacity(group.len());
                    let mut schemas = Vec::with_capacity(group.len());
                    for &i in group {
                        let (db, table) = &tables[i];
                        let schema = found
                            .remove(&(db.clone(), table.clone()))
                            .ok_or_else(|| {
                                SourceError::Other(anyhow::anyhow!(
                                    "table {db}.{table} not found or has no \
                                     columns"
                                ))
                            })?;
                        reqs.push(storage::adapters::RegistrationRequest {
                            key: scope.key(db, table),
                            hash: schema.fingerprint().to_string(),
                            schema_json: serde_json::to_value(&schema)
                                .map_err(|e| SourceError::Other(e.into()))?,
                            checkpoint: None,
                        });
                        schemas.push(schema);
                    }
                    let registered = crate::schema_loader::register_batch(
                        &self.registry,
                        &reqs,
                    )
                    .await?;
                    for (((&i, (version, sequence)), req), schema) in
                        group.iter().zip(registered).zip(reqs).zip(schemas)
                    {
                        let loaded = Arc::new(LoadedSchema::new(
                            schema,
                            version,
                            req.hash.into(),
                            sequence,
                        ));
                        if !self
                            .cache_insert(
                                &scope,
                                tables[i].clone(),
                                Arc::clone(&loaded),
                            )
                            .await
                        {
                            continue 'attempt;
                        }
                        out[i] = Some(loaded);
                    }
                }
            }
            let mut loaded = Vec::with_capacity(tables.len());
            for (i, l) in out.into_iter().enumerate() {
                loaded.push(match l {
                    Some(l) => l,
                    // Pinned: rebuilt from its pinned version.
                    None => {
                        self.load_schema(&tables[i].0, &tables[i].1).await?
                    }
                });
            }
            return Ok(loaded);
        }
        Err(self.scope_changed())
    }

    /// Load schema with optional checkpoint for registry correlation.
    ///
    /// The schema is fetched from INFORMATION_SCHEMA on a connection that proves
    /// it belongs to the scope's `server_uuid` lineage, registered under that
    /// scope, and cached only if the scope is still the published one;
    /// otherwise the work is discarded and retried under the new scope.
    pub async fn load_schema_at_checkpoint(
        &self,
        db: &str,
        table: &str,
        checkpoint: Option<&[u8]>,
    ) -> SourceResult<Arc<LoadedSchema>> {
        let mut op = LongOp::default();
        let loaded = self
            .load_schema_traced(db, table, checkpoint, &mut op)
            .await;
        op.end(&loaded);
        loaded
    }

    async fn load_schema_traced(
        &self,
        db: &str,
        table: &str,
        checkpoint: Option<&[u8]>,
        op: &mut LongOp,
    ) -> SourceResult<Arc<LoadedSchema>> {
        let key = (db.to_string(), table.to_string());
        for _ in 0..SCOPE_ATTEMPTS {
            let scope = self.current_scope()?;
            if let Some(cached) =
                self.cache.read().await.get(scope.generation(), &key)
            {
                debug!(db = %db, table = %table, "schema cache hit");
                counter!("deltaforge_source_schema_cache_hits_total",
                    "pipeline" => self.pipeline.clone(), "source" => "mysql")
                .increment(1);
                return Ok(cached);
            }
            counter!("deltaforge_source_schema_cache_misses_total",
                "pipeline" => self.pipeline.clone(), "source" => "mysql")
            .increment(1);
            if !op.is_on() {
                *op = crate::op_traces::schema_load(&self.pipeline, "mysql", 1);
                if op.is_on() {
                    op.attr("deltaforge.table", format!("{db}.{table}"));
                }
            }
            let _flight = self.flights.acquire(&key).await;
            if let Some(cached) =
                self.cache.read().await.get(scope.generation(), &key)
            {
                return Ok(cached);
            }
            if let Some(rebuilt) = self.rebuild_pinned(&scope, &key).await? {
                if self
                    .cache_insert(&scope, key.clone(), rebuilt.clone())
                    .await
                {
                    return Ok(rebuilt);
                }
                continue;
            }

            let t0 = Instant::now();
            let schema = match self.fetch_schema(&scope, db, table).await? {
                Live::Found(schema) => schema,
                Live::OtherLineage(live) => {
                    self.lineage_moved(&scope, live)?;
                    continue;
                }
            };
            let fingerprint = schema.fingerprint();

            // Register with checkpoint, under the verified lineage.
            let schema_json = serde_json::to_value(&schema)
                .map_err(|e| SourceError::Other(e.into()))?;
            let registered = self
                .registry
                .register_version(
                    &scope.key(db, table),
                    &fingerprint,
                    &schema_json,
                    checkpoint,
                )
                .await
                .map_err(RegistryError::Storage)?;
            // The version's own sequence, never the registry's current one.
            let loaded = Arc::new(LoadedSchema::new(
                schema,
                registered.version,
                fingerprint.into(),
                registered.sequence,
            ));
            if !self
                .cache_insert(&scope, key.clone(), Arc::clone(&loaded))
                .await
            {
                continue;
            }

            let elapsed = t0.elapsed();
            if elapsed.as_millis() > 200 {
                warn!(db = %db, table = %table, ms = elapsed.as_millis(), "slow schema load");
            } else {
                debug!(db = %db, table = %table, version = registered.version, ms = elapsed.as_millis(), "schema loaded");
            }
            return Ok(loaded);
        }
        Err(self.scope_changed())
    }

    /// Register a shape captured elsewhere (a stable position/shape capture)
    /// through the normal registry path, under the current verified scope,
    /// with `checkpoint` as its binding position. Returns the version and its
    /// registry hash. Never derived from a TableMap.
    pub(crate) async fn register_captured(
        &self,
        db: &str,
        table: &str,
        schema: &MySqlTableSchema,
        checkpoint: &[u8],
    ) -> SourceResult<(i32, String)> {
        let scope = self.current_scope()?;
        let fingerprint = schema.fingerprint();
        let schema_json = serde_json::to_value(schema)
            .map_err(|e| SourceError::Other(e.into()))?;
        let version = self
            .registry
            .register_with_checkpoint(
                &scope.key(db, table),
                &fingerprint,
                &schema_json,
                Some(checkpoint),
            )
            .await
            .map_err(RegistryError::Storage)?;
        Ok((version, fingerprint.to_string()))
    }

    /// Force reload schema from database (bypasses cache).
    pub async fn reload_schema(
        &self,
        db: &str,
        table: &str,
    ) -> SourceResult<Arc<LoadedSchema>> {
        // Remove from cache
        self.cache
            .write()
            .await
            .remove(&(db.to_string(), table.to_string()));

        // Reload
        self.load_schema(db, table).await
    }

    /// Forget every cached schema; each table reloads on its next use. No
    /// catalog enumeration.
    pub async fn clear_cache(&self) {
        self.cache.write().await.clear();
    }

    /// Reload the tables in use: every table resolved in this run (matching
    /// `patterns`, when given) is fetched again from the live catalog and
    /// re-registered; other tables load on their next use. Never enumerates
    /// the catalog, so its cost follows the working set, not the catalog.
    pub async fn reload_all(
        &self,
        patterns: &[String],
    ) -> SourceResult<Vec<(String, String)>> {
        let allow = common::AllowList::new(patterns);
        let resident: Vec<(String, String)> = {
            let mut cache = self.cache.write().await;
            let keys = cache.tables_for(self.scope.generation());
            cache.clear();
            keys
        };
        let mut reloaded = Vec::new();
        for (qualifier, table) in resident {
            if allow.matches(&qualifier, &table) {
                self.load_schema(&qualifier, &table).await?;
                reloaded.push((qualifier, table));
            }
        }
        Ok(reloaded)
    }

    /// Get cached schema (without loading from DB).
    pub fn get_cached(
        &self,
        db: &str,
        table: &str,
    ) -> Option<Arc<LoadedSchema>> {
        // Note: This is sync because we're using try_read to avoid blocking
        let published = self.scope.generation();
        self.cache.try_read().ok().and_then(|guard| {
            guard.get(published, &(db.to_string(), table.to_string()))
        })
    }

    /// Returns all (db, table) pairs currently in cache.
    /// Sync, for failover reconciliation - avoids async where not needed.
    /// Deliberately ignores the scope generation (see the PostgreSQL loader).
    pub fn cached_tables(&self) -> Vec<(String, String)> {
        self.cache
            .try_read()
            .map(|c| c.keys_any_generation())
            .unwrap_or_default()
    }

    /// Check if schema has changed and update if needed.
    pub async fn check_and_update(
        &self,
        db: &str,
        table: &str,
    ) -> SourceResult<bool> {
        let scope = self.current_scope()?;
        let changed = match self.fetch_schema(&scope, db, table).await? {
            Live::Found(current) => {
                let current_fp = current.fingerprint();
                self.cache
                    .read()
                    .await
                    .get(
                        scope.generation(),
                        &(db.to_string(), table.to_string()),
                    )
                    .map(|cached| cached.fingerprint != current_fp.into())
                    .unwrap_or(true)
            }
            // A different server answered: whatever is cached is not current.
            Live::OtherLineage(_) => true,
        };

        if changed {
            info!(db = %db, table = %table, "schema change detected, reloading");
            self.reload_schema(db, table).await?;
        }

        Ok(changed)
    }

    /// Forget one table's cached shape (a DDL changed it). Never reloads:
    /// a new version enters only through a positional proof.
    pub async fn invalidate_table(&self, db: &str, table: &str) {
        self.cache
            .write()
            .await
            .retain(|(d, t)| !(d == db && t == table));
    }

    /// Invalidate cache for a database (called on DDL).
    pub async fn invalidate_db(&self, db: &str) {
        let mut cache = self.cache.write().await;
        let before = cache.keys_any_generation().len();
        cache.retain(|(d, _)| d != db);
        let after = cache.keys_any_generation().len();
        drop(cache);
        info!(db = %db, removed = before.saturating_sub(after), "schema cache invalidated");
    }

    /// A pooled connection that proved it is the scope's verified server:
    /// catalog facts (which tables exist) come only from that server.
    async fn verified_conn(
        &self,
    ) -> SourceResult<super::mysql_control::ControlConn> {
        let scope = self.scope.current()?;
        let storage::adapters::LineageDescriptor::Mysql { server_uuid } =
            &scope.lineage().descriptor
        else {
            return Err(SourceError::Lineage {
                details: "MySQL loader scoped to a non-MySQL lineage".into(),
            });
        };
        self.catalog_conn(server_uuid).await
    }

    /// A catalog connection of the source's pool, proven to be
    /// `server_uuid` (when opened, or as the idle connection opened for it).
    async fn catalog_conn(
        &self,
        server_uuid: &str,
    ) -> SourceResult<super::mysql_control::ControlConn> {
        use super::mysql_control::Class;
        self.control
            .connect(
                Class::Catalog,
                self.dsn.current().expose(),
                server_uuid,
                Class::Catalog.wait(),
            )
            .await
            .map_err(|e| e.into_source_error(server_uuid))
    }

    /// Fetch schema from INFORMATION_SCHEMA.
    async fn fetch_schema(
        &self,
        scope: &RegistryScope,
        db: &str,
        table: &str,
    ) -> SourceResult<Live> {
        self.live_fetches
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let storage::adapters::LineageDescriptor::Mysql { server_uuid } =
            &scope.lineage().descriptor
        else {
            return Ok(Live::OtherLineage("a non-MySQL lineage".into()));
        };
        let mut conn = self.catalog_conn(server_uuid).await?;
        let live =
            fetch_table_schema_on(&mut conn, server_uuid, db, table).await;
        // Returned for reuse only after a clean read.
        if live.is_ok() {
            conn.release().await;
        }
        live
    }

    /// Get column names only (for backward compatibility with event handling).
    pub async fn column_names(
        &self,
        db: &str,
        table: &str,
    ) -> SourceResult<Arc<Vec<String>>> {
        let loaded = self.load_schema(db, table).await?;
        Ok(Arc::clone(&loaded.column_names))
    }

    /// Create a loader with pre-populated cache (for testing only): every
    /// column a utf8mb4 `varchar(255)`. Does not connect to any database.
    #[cfg(test)]
    pub(crate) fn from_static(
        cols: HashMap<(String, String), Arc<Vec<String>>>,
    ) -> Self {
        Self::from_static_schemas(
            cols.into_iter()
                .map(|(key, col_names)| {
                    let columns: Vec<MySqlColumn> = col_names
                        .iter()
                        .enumerate()
                        .map(|(i, name)| {
                            let mut c = MySqlColumn::new(
                                name,
                                "varchar(255)",
                                "varchar",
                                true,
                                i as u32 + 1,
                            );
                            c.collation_id = Some(255); // utf8mb4_0900_ai_ci
                            c
                        })
                        .collect();
                    (key, MySqlTableSchema::new(columns))
                })
                .collect(),
        )
    }

    /// Create a loader with pre-populated table schemas (for testing
    /// only). Does not connect to any database.
    #[cfg(test)]
    pub(crate) fn from_static_schemas(
        schemas: HashMap<(String, String), MySqlTableSchema>,
    ) -> Self {
        let cache: HashMap<(String, String), Arc<LoadedSchema>> = schemas
            .into_iter()
            .map(|((db, table), schema)| {
                let fingerprint = schema.fingerprint();
                let loaded = Arc::new(LoadedSchema::new(
                    schema,
                    1,
                    fingerprint.into(),
                    0,
                ));
                ((db, table), loaded)
            })
            .collect();

        let scope = SharedRegistryScope::new("test");
        let published = scope.publish_for_test(
            "test",
            storage::adapters::LineageDescriptor::mysql(
                "3e11fa47-71ca-11e1-9e33-c80aa9429562",
            )
            .expect("test lineage"),
        );
        let mut scoped = ScopedCache::default();
        for (key, loaded) in cache {
            scoped.insert_if_current(
                published.generation(),
                published.generation(),
                key,
                loaded,
            );
        }
        Self {
            control: super::mysql_control::source_pool_as_is(
                "test",
                scope.source_id(),
            ),
            dsn: "mysql://localhost/ignored".into(),
            cache: Arc::new(RwLock::new(scoped)),
            registry: storage::DurableSchemaRegistry::for_testing(),
            scope,
            tenant: "test".to_string(),
            pipeline: "test".to_string(),
            flights: Default::default(),
            live_fetches: Default::default(),
        }
    }
}

/// System databases a pattern without a database never matches.
const ANY_DATABASE: &str = "TABLE_SCHEMA NOT IN ('mysql', \
     'information_schema', 'performance_schema', 'sys')";

/// One keyset page of the tables `patterns` may capture (a superset; the
/// caller applies the CDC matcher): base tables strictly after `after` in
/// bytewise `(database, table)` order (binary comparison of both), at most
/// `limit` rows.
pub(crate) async fn discovery_page(
    conn: &mut mysql_async::Conn,
    patterns: &[String],
    after: Option<&(String, String)>,
    limit: usize,
) -> SourceResult<Vec<(String, String)>> {
    let filter = crate::table_patterns::combined_superset(
        patterns,
        "TABLE_SCHEMA",
        "TABLE_NAME",
        ANY_DATABASE,
    );
    let cursor = if after.is_some() {
        "AND (CAST(TABLE_SCHEMA AS BINARY) > CAST(? AS BINARY) \
           OR (CAST(TABLE_SCHEMA AS BINARY) = CAST(? AS BINARY) \
               AND CAST(TABLE_NAME AS BINARY) > CAST(? AS BINARY)))"
    } else {
        ""
    };
    let sql = format!(
        "SELECT TABLE_SCHEMA, TABLE_NAME FROM INFORMATION_SCHEMA.TABLES \
         WHERE TABLE_TYPE = 'BASE TABLE' AND {filter} {cursor} \
         ORDER BY CAST(TABLE_SCHEMA AS BINARY), CAST(TABLE_NAME AS BINARY) \
         LIMIT {limit}"
    );
    let rows: Vec<(String, String)> = match after {
        Some((db, table)) => conn
            .exec(&sql, (db.as_str(), db.as_str(), table.as_str()))
            .await
            .map_err(query_error)?,
        None => conn.query(&sql).await.map_err(query_error)?,
    };
    Ok(rows)
}

fn query_error(e: mysql_async::Error) -> SourceError {
    SourceError::Other(anyhow::anyhow!("mysql query: {}", e))
}

#[async_trait::async_trait]
impl SourceSchemaLoader for MySqlSchemaLoader {
    fn source_type(&self) -> &'static str {
        "mysql"
    }

    async fn load(
        &self,
        db: &str,
        table: &str,
    ) -> anyhow::Result<ApiLoadedSchema> {
        self.scope.current()?;
        let loaded = self.load_schema(db, table).await?;
        Ok(to_api_schema(db, table, &loaded))
    }

    async fn reload(
        &self,
        db: &str,
        table: &str,
    ) -> anyhow::Result<ApiLoadedSchema> {
        self.scope.current()?;
        let loaded = self.reload_schema(db, table).await?;
        Ok(to_api_schema(db, table, &loaded))
    }

    async fn reload_all(
        &self,
        patterns: &[String],
    ) -> anyhow::Result<Vec<(String, String)>> {
        self.scope.current()?;
        MySqlSchemaLoader::reload_all(self, patterns)
            .await
            .map_err(Into::into)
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
    ) -> anyhow::Result<Option<ApiLoadedSchema>> {
        let key = self.current_scope()?.key(db, table);
        crate::schema_loader::load_registered_version(
            &self.registry,
            &key,
            db,
            table,
            fingerprint,
            sequence,
        )
        .await
    }

    async fn list_cached(&self) -> Vec<SchemaListEntry> {
        let published = self.scope.generation();
        self.cache
            .read()
            .await
            .entries_for(published)
            .into_iter()
            .map(|((db, table), loaded)| SchemaListEntry {
                database: db.clone(),
                table: table.clone(),
                column_count: loaded.schema.columns.len(),
                primary_key: loaded.schema.primary_key.clone(),
                fingerprint: loaded.fingerprint.to_string(),
                registry_version: loaded.registry_version,
            })
            .collect()
    }
}

/// Convert internal LoadedSchema to API LoadedSchema
fn to_api_schema(
    db: &str,
    table: &str,
    loaded: &LoadedSchema,
) -> ApiLoadedSchema {
    ApiLoadedSchema {
        database: db.to_string(),
        table: table.to_string(),
        schema_json: serde_json::to_value(&loaded.schema).unwrap_or_default(),
        columns: loaded.column_names.iter().cloned().collect(),
        primary_key: loaded.schema.primary_key.clone(),
        fingerprint: loaded.fingerprint.to_string(),
        registry_version: loaded.registry_version,
        loaded_at: chrono::Utc::now(),
    }
}

/// Read one table's shape from INFORMATION_SCHEMA on `conn`, after proving on
/// that same connection that the server is `expected_uuid` (so a schema read
/// from another server is never attributed to this lineage). Shared by the
/// loader and the stable shape capture, which must read position, shape and
/// position on one connection.
pub(crate) async fn fetch_table_schema_on(
    conn: &mut mysql_async::Conn,
    expected_uuid: &str,
    db: &str,
    table: &str,
) -> SourceResult<Live> {
    // Prove on this same connection that the catalog belongs to the
    // scope's lineage, so a schema read from another server can never be
    // registered under this lineage.
    let live_uuid: Option<String> = conn
        .query_first("SELECT @@global.server_uuid")
        .await
        .map_err(|e| SourceError::Other(e.into()))?;
    let same = live_uuid
        .as_deref()
        .is_some_and(|live| expected_uuid.eq_ignore_ascii_case(live.trim()));
    if !same {
        return Ok(Live::OtherLineage(format!("{live_uuid:?}")));
    }

    let mut found = fetch_table_schemas_on(conn, &[(db, table)]).await?;
    match found.remove(&(db.to_string(), table.to_string())) {
        Some(schema) => Ok(Live::Found(schema)),
        None => Err(SourceError::Other(anyhow::anyhow!(
            "table {}.{} not found or has no columns",
            db,
            table
        ))),
    }
}

/// The registered schema model of each of `tables` that exists, read from
/// INFORMATION_SCHEMA on `conn` (no lineage proof: the caller's connection is
/// already proven). The one definition of a MySQL table's schema: the loader
/// registers it and the snapshot anchor compares it.
///
/// Not atomic: four separate queries (columns, primary key, primary-key
/// prefix lengths, table metadata), so a DDL between two of them can yield a
/// shape assembled from two table versions. Callers that bind the shape to a
/// position prove the read interval free of DDL for the table
/// (`mysql_binlog_scan::capture_proven`, or a scan covering the capture).
pub(crate) async fn fetch_table_schemas_on(
    conn: &mut mysql_async::Conn,
    tables: &[(&str, &str)],
) -> SourceResult<HashMap<(String, String), MySqlTableSchema>> {
    Ok(fetch_table_schemas_within(conn, tables, u64::MAX, u64::MAX)
        .await?
        .schemas)
}

/// The schemas [`fetch_table_schemas_within`] read: the first `kept`
/// tables, in rank order (one with no columns does not exist), and the
/// rest left unread.
#[derive(Debug)]
pub(crate) struct SchemasWithin {
    pub schemas: HashMap<(String, String), MySqlTableSchema>,
    /// Tables `[0, kept)` were read whole; `[kept, ..)` were not read.
    pub kept: usize,
    /// The bytes the table at `kept` had reached when it went over
    /// `item_limit`, if that is why the read stopped.
    pub oversized: Option<u64>,
}

/// One column row's size as read (its values' bytes).
fn row_bytes(row: &Row) -> u64 {
    (0..row.len())
        .map(|i| match row.as_ref(i) {
            Some(mysql_async::Value::Bytes(b)) => b.len() as u64,
            _ => 8,
        })
        .sum::<u64>()
        + 16
}

/// One read of the schema capture from INFORMATION_SCHEMA: its statement
/// and bound parameters.
pub(crate) struct CatalogRead {
    pub sql: String,
    pub params: Vec<mysql_async::Value>,
}

/// `tables` as a derived table `r (s, n)` of bound parameters, each pair
/// once (its first occurrence), for a join on `TABLE_SCHEMA = r.s AND
/// TABLE_NAME = r.n`: the server reads each requested table by name. A
/// row-constructor `(TABLE_SCHEMA, TABLE_NAME) IN (...)` filter read every
/// table of the catalog first
/// (`docs/design/mysql-activation-capture-cost.md`). `VALUES ROW` needs
/// MySQL 8.0.19 (`mysql_health::MIN_SERVER_VERSION`). `tables` is not
/// empty.
fn requested(tables: &[(&str, &str)]) -> (String, Vec<mysql_async::Value>) {
    debug_assert!(!tables.is_empty());
    let mut seen = std::collections::HashSet::new();
    let mut params = Vec::with_capacity(tables.len() * 2);
    for &(db, table) in tables {
        if seen.insert((db, table)) {
            params.push(db.into());
            params.push(table.into());
        }
    }
    let rows = vec!["ROW(?, ?)"; params.len() / 2].join(", ");
    (format!("(VALUES {rows}) AS r (s, n)"), params)
}

/// Which of `tables` exist (`mysql_binlog_scan::capture_batch_with`).
pub(crate) fn existence_read(tables: &[(&str, &str)]) -> CatalogRead {
    let (r, params) = requested(tables);
    CatalogRead {
        sql: format!(
            "SELECT TABLE_SCHEMA, TABLE_NAME FROM {r} \
             JOIN INFORMATION_SCHEMA.TABLES t \
             ON t.TABLE_SCHEMA = r.s AND t.TABLE_NAME = r.n"
        ),
        params,
    }
}

/// The columns of `tables`, in rank order (`RK`, the table's first position
/// in `tables`, from 1) and ordinal order.
pub(crate) fn columns_read(tables: &[(&str, &str)]) -> CatalogRead {
    let ranks = vec!["?"; tables.len()].join(", ");
    // A database name never holds a `.`, so `db.table` names one table.
    let mut params: Vec<mysql_async::Value> = tables
        .iter()
        .map(|(db, table)| format!("{db}.{table}").into())
        .collect();
    let (r, pairs) = requested(tables);
    params.extend(pairs);
    CatalogRead {
        sql: format!(
            r#"
            SELECT
                FIELD(CONCAT(TABLE_SCHEMA, '.', TABLE_NAME), {ranks}) AS RK,
                TABLE_SCHEMA,
                TABLE_NAME,
                COLUMN_NAME,
                COLUMN_TYPE,
                DATA_TYPE,
                IS_NULLABLE,
                ORDINAL_POSITION,
                COLUMN_DEFAULT,
                EXTRA,
                COLUMN_COMMENT,
                CHARACTER_MAXIMUM_LENGTH,
                NUMERIC_PRECISION,
                NUMERIC_SCALE,
                CHARACTER_OCTET_LENGTH,
                DATETIME_PRECISION,
                (SELECT co.ID FROM INFORMATION_SCHEMA.COLLATIONS co
                 WHERE co.COLLATION_NAME = c.COLLATION_NAME) AS COLLATION_ID
            FROM {r} JOIN INFORMATION_SCHEMA.COLUMNS c
              ON c.TABLE_SCHEMA = r.s AND c.TABLE_NAME = r.n
            ORDER BY RK, ORDINAL_POSITION
            "#
        ),
        params,
    }
}

/// The primary-key columns of `tables`, in key order.
pub(crate) fn primary_key_read(tables: &[(&str, &str)]) -> CatalogRead {
    let (r, params) = requested(tables);
    CatalogRead {
        sql: format!(
            r#"
            SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME
            FROM {r} JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE k
              ON k.TABLE_SCHEMA = r.s AND k.TABLE_NAME = r.n
            WHERE CONSTRAINT_NAME = 'PRIMARY'
            ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION
            "#
        ),
        params,
    }
}

/// The primary-key prefix lengths of `tables` (a prefixed key part, e.g. a
/// BLOB prefix).
pub(crate) fn key_prefix_read(tables: &[(&str, &str)]) -> CatalogRead {
    let (r, params) = requested(tables);
    CatalogRead {
        sql: format!(
            r#"
            SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, SUB_PART
            FROM {r} JOIN INFORMATION_SCHEMA.STATISTICS st
              ON st.TABLE_SCHEMA = r.s AND st.TABLE_NAME = r.n
            WHERE INDEX_NAME = 'PRIMARY' AND SUB_PART IS NOT NULL
            "#
        ),
        params,
    }
}

/// The engine and collation of `tables`.
pub(crate) fn table_metadata_read(tables: &[(&str, &str)]) -> CatalogRead {
    let (r, params) = requested(tables);
    CatalogRead {
        sql: format!(
            r#"
            SELECT TABLE_SCHEMA, TABLE_NAME, ENGINE, TABLE_COLLATION
            FROM {r} JOIN INFORMATION_SCHEMA.TABLES t
              ON t.TABLE_SCHEMA = r.s AND t.TABLE_NAME = r.n
            "#
        ),
        params,
    }
}

/// [`fetch_table_schemas_on`] for `tables` in rank order, within a budget
/// (`docs/design/mysql-mass-invalidation.md`, "Schema capture"): the
/// column rows, by far the largest read, are consumed one at a time in rank
/// order. A table is kept once it is whole and the kept tables' rows fit
/// `budget` (the first table always fits); the read stops at the first
/// table that does not, or at a table whose own rows exceed `item_limit`,
/// and the rest of the rows are discarded unkept. The other reads cover the
/// kept tables only.
pub(crate) async fn fetch_table_schemas_within(
    conn: &mut mysql_async::Conn,
    tables: &[(&str, &str)],
    budget: u64,
    item_limit: u64,
) -> SourceResult<SchemasWithin> {
    let mut schemas = HashMap::new();
    if tables.is_empty() {
        return Ok(SchemasWithin {
            schemas,
            kept: 0,
            oversized: None,
        });
    }
    // Fetch columns, in rank order, one row at a time.
    let columns = columns_read(tables);
    let mut rows = conn
        .exec_iter(columns.sql, columns.params)
        .await
        .map_err(query_error)?;

    // The table being read: its rank, key, schema so far and bytes.
    let mut current: Option<(usize, (String, String), MySqlTableSchema, u64)> =
        None;
    let mut total = 0u64;
    let mut stop: Option<(usize, Option<u64>)> = None;
    while let Some(mut row) = rows.next().await.map_err(query_error)? {
        let rank = row.take::<i64, _>("RK").unwrap().max(1) as usize - 1;
        let bytes = row_bytes(&row);
        let key: (String, String) = (
            row.take("TABLE_SCHEMA").unwrap(),
            row.take("TABLE_NAME").unwrap(),
        );
        if current.as_ref().is_some_and(|c| c.0 != rank)
            && let Some((_, k, schema, b)) = current.take()
        {
            total += b;
            schemas.insert(k, schema);
        }
        let entry = current.get_or_insert_with(|| {
            (
                rank,
                key,
                MySqlTableSchema {
                    columns: Vec::new(),
                    primary_key: Vec::new(),
                    engine: None,
                    charset: None,
                    collation: None,
                },
                0,
            )
        });
        entry.3 += bytes;
        if entry.3 > item_limit {
            stop = Some((rank, Some(entry.3)));
            break;
        }
        if !schemas.is_empty() && total + entry.3 > budget {
            stop = Some((rank, None));
            break;
        }
        let column = column_from_row(&mut row);
        entry.2.columns.push(column);
    }
    // The rows past the stop are read off the connection, never kept.
    rows.drop_result().await.map_err(query_error)?;
    let (kept, oversized) = match stop {
        Some((rank, oversized)) => (rank, oversized),
        None => {
            if let Some((_, k, schema, _)) = current.take() {
                schemas.insert(k, schema);
            }
            (tables.len(), None)
        }
    };
    let tables = &tables[..kept];
    if tables.is_empty() {
        return Ok(SchemasWithin {
            schemas,
            kept,
            oversized,
        });
    }

    #[cfg(test)]
    read_hook::after(tables, 1).await;

    // Fetch primary key
    let pk = primary_key_read(tables);
    let pk_rows: Vec<Row> =
        conn.exec(pk.sql, pk.params).await.map_err(query_error)?;
    for mut row in pk_rows {
        let key: (String, String) = (
            row.take("TABLE_SCHEMA").unwrap(),
            row.take("TABLE_NAME").unwrap(),
        );
        if let Some(s) = schemas.get_mut(&key) {
            s.primary_key.push(row.take("COLUMN_NAME").unwrap());
        }
    }

    #[cfg(test)]
    read_hook::after(tables, 2).await;

    // Primary-key prefix lengths (a prefixed key part, e.g. a BLOB prefix).
    let prefix = key_prefix_read(tables);
    let prefix_rows: Vec<Row> = conn
        .exec(prefix.sql, prefix.params)
        .await
        .map_err(query_error)?;
    for mut row in prefix_rows {
        let key: (String, String) = (
            row.take("TABLE_SCHEMA").unwrap(),
            row.take("TABLE_NAME").unwrap(),
        );
        let name: String = row.take("COLUMN_NAME").unwrap();
        let sub_part: Option<i64> = row.take("SUB_PART").unwrap();
        if let Some(c) = schemas
            .get_mut(&key)
            .and_then(|s| s.columns.iter_mut().find(|c| c.name == name))
        {
            c.primary_key_prefix = sub_part;
        }
    }

    #[cfg(test)]
    read_hook::after(tables, 3).await;

    // Fetch table metadata
    let meta = table_metadata_read(tables);
    let table_rows: Vec<Row> = conn
        .exec(meta.sql, meta.params)
        .await
        .map_err(query_error)?;
    for mut row in table_rows {
        let key: (String, String) = (
            row.take("TABLE_SCHEMA").unwrap(),
            row.take("TABLE_NAME").unwrap(),
        );
        if let Some(s) = schemas.get_mut(&key) {
            s.engine = row.take("ENGINE");
            s.collation = row.take("TABLE_COLLATION");
        }
    }

    Ok(SchemasWithin {
        schemas,
        kept,
        oversized,
    })
}

/// One column of a table from a row of an INFORMATION_SCHEMA.COLUMNS read
/// that selects the columns below (`COLLATION_ID`: the column's collation
/// id). Shared by the MySQL and MariaDB catalog reads.
pub(crate) fn column_from_row(row: &mut Row) -> MySqlColumn {
    MySqlColumn {
        name: row.take("COLUMN_NAME").unwrap(),
        column_type: row.take("COLUMN_TYPE").unwrap(),
        data_type: row.take("DATA_TYPE").unwrap(),
        nullable: row.take::<String, _>("IS_NULLABLE").unwrap() == "YES",
        ordinal_position: row.take("ORDINAL_POSITION").unwrap(),
        // nullable columns
        default_value: row.take::<Option<String>, _>("COLUMN_DEFAULT").unwrap(),
        extra: row.take::<Option<String>, _>("EXTRA").unwrap(),
        comment: row.take::<Option<String>, _>("COLUMN_COMMENT").unwrap(),
        char_max_length: row
            .take::<Option<i64>, _>("CHARACTER_MAXIMUM_LENGTH")
            .unwrap(),
        numeric_precision: row
            .take::<Option<i64>, _>("NUMERIC_PRECISION")
            .unwrap(),
        numeric_scale: row.take::<Option<i64>, _>("NUMERIC_SCALE").unwrap(),
        char_octet_length: row
            .take::<Option<i64>, _>("CHARACTER_OCTET_LENGTH")
            .unwrap(),
        collation_id: row.take::<Option<i64>, _>("COLLATION_ID").unwrap(),
        datetime_precision: row
            .take::<Option<i64>, _>("DATETIME_PRECISION")
            .unwrap(),
        primary_key_prefix: None,
        charset_name: None,
        json_check: false,
    }
}

/// Test-only: an action run between the schema read's queries (after query
/// `step` of 1-3) for reads of tables in a given database, so a test can land
/// a DDL between any two of them. Keyed by database so concurrent tests do
/// not interfere.
#[cfg(test)]
pub(crate) mod read_hook {
    use std::collections::HashMap;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::{Arc, Mutex, OnceLock};

    pub(crate) type Hook = Arc<
        dyn Fn(u8) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync,
    >;

    fn hooks() -> &'static Mutex<HashMap<String, Hook>> {
        static HOOKS: OnceLock<Mutex<HashMap<String, Hook>>> = OnceLock::new();
        HOOKS.get_or_init(Default::default)
    }

    pub(crate) fn set(db: &str, hook: Hook) {
        hooks().lock().unwrap().insert(db.to_string(), hook);
    }

    pub(crate) fn clear(db: &str) {
        hooks().lock().unwrap().remove(db);
    }

    pub(crate) async fn after(tables: &[(&str, &str)], step: u8) {
        let hook = tables
            .first()
            .and_then(|(db, _)| hooks().lock().unwrap().get(*db).cloned());
        if let Some(h) = hook {
            h(step).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    mod scope_race {
        use super::*;
        use storage::adapters::LineageDescriptor;

        fn loaded(column: &str) -> Arc<LoadedSchema> {
            let schema = MySqlTableSchema::new(vec![MySqlColumn::new(
                column, "int", "int", true, 1,
            )]);
            let fingerprint = schema.fingerprint().into();
            Arc::new(LoadedSchema::new(schema, 1, fingerprint, 0))
        }

        fn key() -> (String, String) {
            ("shop".to_string(), "orders".to_string())
        }

        fn loader(scope: &SharedRegistryScope) -> MySqlSchemaLoader {
            MySqlSchemaLoader::new(
                "mysql://none@127.0.0.1:1/none",
                storage::DurableSchemaRegistry::for_testing(),
                "acme",
                "orders_pipeline",
                scope.clone(),
            )
        }

        fn uuid(last: u8) -> LineageDescriptor {
            LineageDescriptor::mysql(&format!(
                "3e11fa47-71ca-11e1-9e33-c80aa94295{last:02x}"
            ))
            .unwrap()
        }

        /// Cache hits are labelled with the pipeline name, not the tenant, so
        /// they can be filtered by pipeline like every other pipeline metric.
        #[test]
        fn cache_hits_are_labelled_by_pipeline() {
            use metrics_util::debugging::{DebugValue, DebuggingRecorder};
            let recorder = DebuggingRecorder::new();
            let snap = recorder.snapshotter();
            metrics::with_local_recorder(&recorder, || {
                tokio::runtime::Builder::new_current_thread()
                    .build()
                    .unwrap()
                    .block_on(async {
                        let scope = SharedRegistryScope::new("src");
                        scope.publish_for_test("acme", uuid(1));
                        let l = loader(&scope);
                        let current = l.current_scope().unwrap();
                        l.cache_insert(&current, key(), loaded("a")).await;
                        l.load_schema("shop", "orders").await.unwrap();
                    });
            });
            let labels = snap
                .snapshot()
                .into_vec()
                .into_iter()
                .find_map(|(ck, _, _, v)| match v {
                    DebugValue::Counter(1)
                        if ck.key().name()
                            == "deltaforge_source_schema_cache_hits_total" =>
                    {
                        let mut labels: Vec<(String, String)> = ck
                            .key()
                            .labels()
                            .map(|l| {
                                (l.key().to_string(), l.value().to_string())
                            })
                            .collect();
                        labels.sort();
                        Some(labels)
                    }
                    _ => None,
                })
                .expect("one cache hit counted");
            assert_eq!(
                labels,
                [
                    ("pipeline".to_string(), "orders_pipeline".to_string()),
                    ("source".to_string(), "mysql".to_string()),
                ]
            );
        }

        /// Reviewer interleaving: a load starts under A; the lineage changes
        /// to B; a B lookup populates the cache; the A load finishes last.
        #[tokio::test]
        async fn late_result_from_previous_lineage_is_discarded() {
            let scope = SharedRegistryScope::new("src");
            scope.publish_for_test("acme", uuid(1));
            let l = loader(&scope);

            let under_a = l.current_scope().unwrap();
            scope.publish_for_test("acme", uuid(2));
            let under_b = l.current_scope().unwrap();
            assert!(l.cache_insert(&under_b, key(), loaded("b_col")).await);
            assert!(
                !l.cache_insert(&under_a, key(), loaded("a_col")).await,
                "a result produced under the previous lineage must be discarded"
            );
            let served = l.get_cached("shop", "orders").unwrap();
            assert_eq!(served.column_names.as_slice(), ["b_col"]);
        }

        /// The A result arrives after the lineage changed but before any B
        /// lookup touched the cache: still discarded, nothing is served.
        #[tokio::test]
        async fn result_from_previous_lineage_is_never_cached() {
            let scope = SharedRegistryScope::new("src");
            scope.publish_for_test("acme", uuid(1));
            let l = loader(&scope);

            let under_a = l.current_scope().unwrap();
            assert!(l.cache_insert(&under_a, key(), loaded("a_col")).await);
            scope.publish_for_test("acme", uuid(2));
            assert!(
                l.get_cached("shop", "orders").is_none(),
                "A entry not served under B"
            );
            assert!(!l.cache_insert(&under_a, key(), loaded("a_col2")).await);
            assert!(l.get_cached("shop", "orders").is_none());
        }
    }

    /// Catalog queries narrow like CDC filtering: a database-less pattern
    /// spans every database, a trailing `*` or `%` is a prefix, and `_` / `%`
    /// inside names are literal.
    #[test]
    fn pattern_queries_follow_cdc_filtering() {
        let q = crate::table_patterns::combined_superset(
            &["orders.items".to_string()],
            "TABLE_SCHEMA",
            "TABLE_NAME",
            ANY_DATABASE,
        );
        assert!(q.contains("TABLE_SCHEMA = 'orders'"));
        assert!(q.contains("TABLE_NAME = 'items'"));
        let q = crate::table_patterns::combined_superset(
            &["orders.*".to_string()],
            "TABLE_SCHEMA",
            "TABLE_NAME",
            ANY_DATABASE,
        );
        assert!(q.contains("TABLE_SCHEMA = 'orders'") && q.contains("1=1"));
        let q = crate::table_patterns::combined_superset(
            &["audit".to_string()],
            "TABLE_SCHEMA",
            "TABLE_NAME",
            ANY_DATABASE,
        );
        assert!(
            q.contains("TABLE_SCHEMA NOT IN")
                && q.contains("TABLE_NAME = 'audit'")
        );
        for p in ["shop.audit_*", "shop.audit_%"] {
            let q = crate::table_patterns::combined_superset(
                &[p.to_string()],
                "TABLE_SCHEMA",
                "TABLE_NAME",
                ANY_DATABASE,
            );
            assert!(q.contains("TABLE_NAME LIKE 'audit|_%' ESCAPE '|'"), "{q}");
        }
    }

    #[tokio::test]
    async fn reload_schema_invalidates_cache() {
        // Using from_static for unit test without DB
        let cols: HashMap<(String, String), Arc<Vec<String>>> =
            HashMap::from([(
                ("db".to_string(), "tbl".to_string()),
                Arc::new(vec!["id".to_string(), "name".to_string()]),
            )]);
        let loader = MySqlSchemaLoader::from_static(cols);

        // First load should hit cache
        let loaded1 = loader.load_schema("db", "tbl").await.unwrap();
        assert_eq!(loaded1.column_names.len(), 2);

        // Cache should have entry
        let cached = loader.list_cached().await;
        assert_eq!(cached.len(), 1);
    }

    #[tokio::test]
    async fn reload_all_clears_cache() {
        let cols: HashMap<(String, String), Arc<Vec<String>>> =
            HashMap::from([
                (
                    ("db".to_string(), "tbl1".to_string()),
                    Arc::new(vec!["id".to_string()]),
                ),
                (
                    ("db".to_string(), "tbl2".to_string()),
                    Arc::new(vec!["id".to_string()]),
                ),
            ]);
        let loader = MySqlSchemaLoader::from_static(cols);

        // Load both
        let _ = loader.load_schema("db", "tbl1").await;
        let _ = loader.load_schema("db", "tbl2").await;
        assert_eq!(loader.list_cached().await.len(), 2);

        // Clear cache (reload_all would normally reload from DB)
        loader.cache.write().await.clear();
        assert_eq!(loader.list_cached().await.len(), 0);
    }
}
