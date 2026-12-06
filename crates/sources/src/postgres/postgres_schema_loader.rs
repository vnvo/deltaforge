//! PostgreSQL schema loader with wildcard expansion and registry integration.
//!
//! Provides schema preloading at startup with support for:
//! - Wildcard table patterns (e.g., `public.*`, `%.audit_log`)
//! - Full schema loading from information_schema
//! - Schema registry integration with fingerprinting
//! - On-demand reload capability

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use metrics::counter;
use schema_registry::SourceSchema;
use storage::DurableSchemaRegistry;
use storage::adapters::LineageDescriptor;
use tokio::sync::RwLock;
use tokio_postgres::NoTls;
use tracing::{debug, info, warn};

use deltaforge_core::{SourceError, SourceResult};

use super::postgres_helpers::redact_password;
use super::postgres_table_schema::{PostgresColumn, PostgresTableSchema};
use crate::registry_scope::{
    RegistryError, RegistryScope, ScopedCache, SharedRegistryScope,
};
use crate::schema_loader::{
    LoadedSchema as ApiLoadedSchema, SchemaListEntry, SourceSchemaLoader,
};

/// Attempts at a load whose lineage keeps moving before giving up with the
/// typed, retryable [`RegistryError::ScopeChanged`].
const SCOPE_ATTEMPTS: usize = 3;

/// The live catalog's answer for one table.
enum Live {
    Found(PostgresTableSchema),
    Missing,
    /// The catalog is not the scope's lineage (described for the error).
    OtherLineage(String),
}

/// Loaded schema with metadata.
///
/// Wrapped fields use `Arc` to avoid deep-cloning per event on cache hits.
#[derive(Debug, Clone)]
pub struct LoadedSchema {
    pub schema: Arc<PostgresTableSchema>,
    pub registry_version: i32,
    pub fingerprint: Arc<str>,
    pub sequence: u64,
    pub column_names: Arc<Vec<String>>,
}

impl crate::registry_scope::Resident for LoadedSchema {
    fn pin(&self) -> crate::registry_scope::PinnedVersion {
        crate::registry_scope::PinnedVersion {
            version: self.registry_version,
            sequence: self.sequence,
            fingerprint: Arc::clone(&self.fingerprint),
        }
    }

    fn weight(&self) -> usize {
        serde_json::to_vec(&*self.schema).map_or(0, |b| b.len())
            + self.column_names.iter().map(String::len).sum::<usize>()
    }
}

/// Schema loader with caching and registry integration.
///
/// Every registry access is qualified by the source's verified lineage, taken
/// from the shared [`SharedRegistryScope`]; with no established scope, registry
/// access fails closed. Cache entries belong to one scope generation and are
/// discarded when the source moves to a new lineage.
#[derive(Clone)]
pub struct PostgresSchemaLoader {
    dsn: crate::credentials::ProtectedDsn,
    cache: Arc<RwLock<ScopedCache<LoadedSchema>>>,
    registry: Arc<DurableSchemaRegistry>,
    scope: SharedRegistryScope,
    tenant: String,
    /// Single-flight per table: concurrent first uses share one load.
    flights: Arc<crate::registry_scope::LoadFlights>,
    /// Live catalog reads made by this loader (and its clones).
    live_fetches: Arc<std::sync::atomic::AtomicU64>,
}

impl std::fmt::Debug for PostgresSchemaLoader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostgresSchemaLoader")
            .field("dsn", &self.dsn)
            .field("tenant", &self.tenant)
            .finish_non_exhaustive()
    }
}

impl PostgresSchemaLoader {
    /// Create a new schema loader. Accepts a protected DSN (or anything convertible
    /// into one); the loader shares the protected wrapper rather than a plaintext
    /// copy.
    pub fn new(
        dsn: impl Into<crate::credentials::ProtectedDsn>,
        registry: Arc<DurableSchemaRegistry>,
        tenant: &str,
        scope: SharedRegistryScope,
    ) -> Self {
        let dsn = dsn.into();
        info!(
            "creating postgres schema loader for {}",
            redact_password(dsn.expose())
        );
        Self {
            dsn,
            cache: Arc::new(RwLock::new(ScopedCache::default())),
            registry,
            scope,
            tenant: tenant.to_string(),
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
    /// The schema registry this loader registers into.
    pub(crate) fn registry(&self) -> &Arc<DurableSchemaRegistry> {
        &self.registry
    }

    pub(crate) fn current_scope(&self) -> SourceResult<Arc<RegistryScope>> {
        Ok(self.scope.current()?)
    }

    /// Cache `value`, produced under `scope`, only if `scope` is still the
    /// published one. `false` means the lineage moved while it was produced:
    /// the value was discarded and the caller must retry under the new scope.
    async fn cache_insert(
        &self,
        scope: &RegistryScope,
        key: (String, String),
        value: LoadedSchema,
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
                "engine" => "postgres")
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
    ) -> SourceResult<Option<LoadedSchema>> {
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
                serde_json::from_value::<PostgresTableSchema>(sv.schema_json)
                    .ok()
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
        let column_names: Arc<Vec<String>> =
            Arc::new(schema.columns.iter().map(|c| c.name.clone()).collect());
        Ok(Some(LoadedSchema {
            schema: Arc::new(schema),
            registry_version: pin.version,
            fingerprint: pin.fingerprint,
            sequence: pin.sequence,
            column_names,
        }))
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

    /// The live catalog answered from a different lineage than `scope`. If the
    /// published scope has moved on, retry under it; otherwise the database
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

    /// Replace the connection DSN after a credential rotation. The loader shares
    /// the protected wrapper; the cache (shared via `Arc`) is preserved, and only
    /// subsequent connections use the new credentials. Called by the run loop at a
    /// quiesced boundary once the replacement stream is confirmed, so no schema
    /// query is in flight against the old DSN.
    pub(crate) fn set_dsn(&mut self, dsn: crate::credentials::ProtectedDsn) {
        self.dsn = dsn;
    }

    /// Get a database connection.
    async fn connect(&self) -> SourceResult<tokio_postgres::Client> {
        let (client, conn) = tokio_postgres::connect(self.dsn.expose(), NoTls)
            .await
            .map_err(|e| SourceError::Connect {
                details: format!("postgres connect: {}", e).into(),
            })?;

        tokio::spawn(async move {
            if let Err(e) = conn.await {
                tracing::error!("postgres connection error: {}", e);
            }
        });

        Ok(client)
    }

    pub fn current_sequence(&self) -> u64 {
        self.registry.current_sequence()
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
            for (schema, table) in page {
                self.load_schema(schema, table).await?;
            }
        }
        Ok(tables)
    }

    /// Every table `patterns` capture, in discovery order (all pages
    /// collected: diagnostics and tests only).
    pub async fn expand_patterns(
        &self,
        patterns: &[String],
    ) -> SourceResult<Vec<(String, String)>> {
        let client = self.connect().await?;
        client
            .batch_execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .await
            .map_err(query_error)?;
        let mut discovery =
            crate::snapshot_discovery::Discovery::new(patterns, 1_000);
        let mut tables = Vec::new();
        while !discovery.is_done() {
            let rows = discovery_page(
                &client,
                patterns,
                discovery.after(),
                discovery.page_size(),
            )
            .await?;
            tables.extend(discovery.accept(rows)?);
        }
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
        for (schema, table) in page {
            let key = (schema.clone(), table.clone());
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
                .get_latest(&scope.key(schema, table))
                .await
                .map_err(RegistryError::Storage)?
            else {
                continue;
            };
            let pg_schema =
                serde_json::from_value::<PostgresTableSchema>(sv.schema_json)
                    .map_err(|e| SourceError::Schema {
                    details: format!(
                        "stored schema of {schema}.{table} (version {}) is \
                     unreadable: {e}",
                        sv.version
                    )
                    .into(),
                })?;
            let fingerprint = pg_schema.fingerprint();
            let column_names = Arc::new(
                pg_schema
                    .columns
                    .iter()
                    .map(|c| c.name.clone())
                    .collect::<Vec<_>>(),
            );
            let loaded = LoadedSchema {
                schema: Arc::new(pg_schema),
                registry_version: sv.version,
                fingerprint: fingerprint.into(),
                sequence: sv.sequence,
                column_names,
            };
            if !self.cache_insert(&scope, key, loaded).await {
                return Err(self.scope_changed());
            }
            from_registry += 1;
        }
        Ok(from_registry)
    }

    /// Resolve many tables from the catalog as `client`'s session sees it
    /// (the snapshot preparation's repeatable-read session), register and
    /// cache them: one lineage proof and one batched catalog read (three
    /// queries whatever the count), then the registrations in atomic
    /// groups. Never answered from the cache or another connection, so a
    /// plan prepared on one session uses one coherent catalog view. In
    /// `tables`' order; a table missing from the catalog is an error.
    pub(crate) async fn load_schemas_on(
        &self,
        client: &tokio_postgres::Client,
        tables: &[(String, String)],
    ) -> SourceResult<Vec<LoadedSchema>> {
        'attempt: for _ in 0..SCOPE_ATTEMPTS {
            let scope = self.current_scope()?;
            if let Some(live) = self.other_lineage_on(client, &scope).await? {
                self.lineage_moved(&scope, live)?;
                continue;
            }
            let refs: Vec<(&str, &str)> = tables
                .iter()
                .map(|(s, t)| (s.as_str(), t.as_str()))
                .collect();
            let mut found = fetch_tables_on(client, &refs).await?;
            self.live_fetches.fetch_add(
                tables.len() as u64,
                std::sync::atomic::Ordering::Relaxed,
            );
            let mut schemas = Vec::with_capacity(tables.len());
            for (schema, table) in tables {
                let key = (schema.clone(), table.clone());
                let Some(pg_schema) = found.remove(&key) else {
                    return Err(SourceError::Schema {
                        details: format!("table {schema}.{table} not found")
                            .into(),
                    });
                };
                schemas.push(pg_schema);
            }
            let mut loaded = Vec::with_capacity(tables.len());
            let mut schemas = schemas.into_iter();
            for group in tables.chunks(REGISTER_GROUP) {
                let part: Vec<PostgresTableSchema> =
                    schemas.by_ref().take(group.len()).collect();
                for l in self.register_many(&scope, group, part).await? {
                    loaded.push(l);
                }
            }
            for ((schema, table), l) in tables.iter().zip(&loaded) {
                let key = (schema.clone(), table.clone());
                if !self.cache_insert(&scope, key, l.clone()).await {
                    continue 'attempt;
                }
            }
            return Ok(loaded);
        }
        Err(self.scope_changed())
    }

    /// Load full schema for a table.
    pub async fn load_schema(
        &self,
        schema: &str,
        table: &str,
    ) -> SourceResult<LoadedSchema> {
        self.load_schema_at_checkpoint(schema, table, None).await
    }

    /// Load schema with optional checkpoint for registry correlation.
    ///
    /// The schema is fetched from the live catalog on a connection that proves
    /// it belongs to the scope's lineage, registered under that scope, and
    /// cached only if the scope is still the published one; otherwise the work
    /// is discarded and retried under the new scope (bounded).
    pub async fn load_schema_at_checkpoint(
        &self,
        schema: &str,
        table: &str,
        checkpoint: Option<&[u8]>,
    ) -> SourceResult<LoadedSchema> {
        let key = (schema.to_string(), table.to_string());
        for _ in 0..SCOPE_ATTEMPTS {
            let scope = self.current_scope()?;
            if let Some(cached) =
                self.cache.read().await.get(scope.generation(), &key)
            {
                debug!(schema = %schema, table = %table, "schema cache hit");
                counter!("deltaforge_source_schema_cache_hits_total",
                    "pipeline" => self.tenant.clone(), "source" => "postgres")
                .increment(1);
                return Ok(cached);
            }
            counter!("deltaforge_source_schema_cache_misses_total",
                "pipeline" => self.tenant.clone(), "source" => "postgres")
            .increment(1);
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
            let pg_schema = match self.fetch_live(&scope, schema, table).await?
            {
                Live::Found(s) => s,
                Live::Missing => {
                    return Err(SourceError::Schema {
                        details: format!("table {schema}.{table} not found")
                            .into(),
                    });
                }
                Live::OtherLineage(live) => {
                    self.lineage_moved(&scope, live)?;
                    continue;
                }
            };
            let loaded = self
                .register(&scope, schema, table, pg_schema, checkpoint)
                .await?;
            if !self.cache_insert(&scope, key.clone(), loaded.clone()).await {
                continue;
            }

            let elapsed = t0.elapsed();
            if elapsed.as_millis() > 200 {
                warn!(schema = %schema, table = %table, ms = elapsed.as_millis(), "slow schema load");
            } else {
                debug!(schema = %schema, table = %table, version = loaded.registry_version, ms = elapsed.as_millis(), "schema loaded");
            }
            return Ok(loaded);
        }
        Err(self.scope_changed())
    }

    /// [`Self::register`] for many tables in one atomic state-store batch,
    /// numbered as one registration each would be: planned from batched
    /// reads, a version registered before read back and verified, retried
    /// on a conflict or after repairing a key's indexes.
    async fn register_many(
        &self,
        scope: &RegistryScope,
        tables: &[(String, String)],
        schemas: Vec<PostgresTableSchema>,
    ) -> SourceResult<Vec<LoadedSchema>> {
        use storage::adapters::{RegistrationPlanning, RegistrationRequest};
        use storage::{AtomicBatch, CommitResult, commit_atomic};
        let other = |e: anyhow::Error| SourceError::Other(e);
        let fingerprints: Vec<String> =
            schemas.iter().map(|s| s.fingerprint()).collect();
        let reqs = tables
            .iter()
            .zip(&schemas)
            .zip(&fingerprints)
            .map(|(((schema, table), s), fp)| {
                Ok(RegistrationRequest {
                    key: scope.key(schema, table),
                    hash: fp.clone(),
                    schema_json: serde_json::to_value(s)
                        .map_err(|e| other(e.into()))?,
                    checkpoint: None,
                })
            })
            .collect::<SourceResult<Vec<_>>>()?;
        for _ in 0..REGISTER_ATTEMPTS {
            let (preconditions, regs) = match self
                .registry
                .plan_registrations(&reqs, chrono::Utc::now())
                .await
                .map_err(RegistryError::Storage)?
            {
                RegistrationPlanning::Planned {
                    preconditions,
                    registrations,
                } => (preconditions, registrations),
                RegistrationPlanning::NeedsRepair(broken) => {
                    for k in &broken {
                        self.registry
                            .repair_key(k)
                            .await
                            .map_err(RegistryError::Storage)?;
                    }
                    continue;
                }
            };
            let existing: Vec<_> = regs
                .iter()
                .filter(|r| r.entry_op.is_none())
                .map(|r| (r.key.clone(), r.version))
                .collect();
            let mut stored = self
                .registry
                .get_versions(&existing)
                .await
                .map_err(RegistryError::Storage)?
                .into_iter();
            let mut batch = AtomicBatch {
                preconditions,
                ops: Vec::new(),
            };
            // Per table: its entry's op (a new version) or its stored
            // sequence.
            let mut at: Vec<Result<usize, u64>> =
                Vec::with_capacity(regs.len());
            for (reg, fp) in regs.iter().zip(&fingerprints) {
                let base = batch.push_group(reg.ops.clone());
                at.push(match reg.entry_op {
                    Some(e) => Ok(base + e),
                    None => {
                        let v = stored.next().flatten().ok_or_else(|| {
                            SourceError::Schema {
                                details: format!(
                                    "schema registry: version {} of {} is \
                                     missing though its hash is indexed",
                                    reg.version,
                                    reg.key.backend_key()
                                )
                                .into(),
                            }
                        })?;
                        if &v.hash != fp {
                            return Err(SourceError::Schema {
                                details: format!(
                                    "schema registry: version {} of {} has \
                                     fingerprint {} instead of {fp}",
                                    reg.version,
                                    reg.key.backend_key(),
                                    v.hash
                                )
                                .into(),
                            });
                        }
                        Err(v.sequence)
                    }
                });
            }
            let seqs = match commit_atomic(
                self.registry.backend().as_ref(),
                &batch,
                REGISTER_ATTEMPTS,
            )
            .await
            .map_err(RegistryError::Storage)?
            {
                CommitResult::Committed(seqs) => seqs,
                CommitResult::Conflict(_) => continue,
            };
            let mut loaded = Vec::with_capacity(regs.len());
            for ((reg, at), s) in regs.iter().zip(at).zip(schemas.iter()) {
                crate::snapshot_probe::record_registry_read();
                let sequence = match at {
                    Ok(op) => {
                        let seq = seqs.get(op).copied().flatten().ok_or_else(
                            || {
                                other(anyhow::anyhow!(
                                    "schema registry: no sequence for a \
                                     committed entry"
                                ))
                            },
                        )?;
                        self.registry.admit_committed(reg, seq);
                        seq
                    }
                    Err(seq) => seq,
                };
                loaded.push(LoadedSchema {
                    schema: Arc::new(s.clone()),
                    registry_version: reg.version,
                    fingerprint: reg.hash.clone().into(),
                    sequence,
                    column_names: Arc::new(
                        s.columns.iter().map(|c| c.name.clone()).collect(),
                    ),
                });
            }
            return Ok(loaded);
        }
        Err(SourceError::Other(anyhow::anyhow!(
            "schema registry: {} registrations kept conflicting",
            tables.len()
        )))
    }

    /// Register a freshly fetched schema under `scope` (not cached here).
    async fn register(
        &self,
        scope: &RegistryScope,
        schema: &str,
        table: &str,
        pg_schema: PostgresTableSchema,
        checkpoint: Option<&[u8]>,
    ) -> SourceResult<LoadedSchema> {
        let fingerprint = pg_schema.fingerprint();
        let column_names: Arc<Vec<String>> = Arc::new(
            pg_schema.columns.iter().map(|c| c.name.clone()).collect(),
        );
        let schema_json = serde_json::to_value(&pg_schema)
            .map_err(|e| SourceError::Other(e.into()))?;
        let registered = self
            .registry
            .register_version(
                &scope.key(schema, table),
                &fingerprint,
                &schema_json,
                checkpoint,
            )
            .await
            .map_err(RegistryError::Storage)?;
        Ok(LoadedSchema {
            schema: Arc::new(pg_schema),
            registry_version: registered.version,
            fingerprint: fingerprint.into(),
            // The version's own sequence, never the registry's current one.
            sequence: registered.sequence,
            column_names,
        })
    }

    /// Force reload schema from database (bypasses cache).
    pub async fn reload_schema(
        &self,
        schema: &str,
        table: &str,
    ) -> SourceResult<LoadedSchema> {
        self.cache
            .write()
            .await
            .remove(&(schema.to_string(), table.to_string()));
        self.load_schema(schema, table).await
    }

    /// Forget one table's cached catalog schema.
    pub async fn forget(&self, schema: &str, table: &str) {
        self.cache
            .write()
            .await
            .remove(&(schema.to_string(), table.to_string()));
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
        schema: &str,
        table: &str,
    ) -> Option<LoadedSchema> {
        let published = self.scope.generation();
        self.cache.try_read().ok().and_then(|c| {
            c.get(published, &(schema.to_string(), table.to_string()))
        })
    }

    /// Fetch the live schema of `schema_name.table_name`, proving on the SAME
    /// connection that the catalog belongs to `scope`'s lineage, so a schema read
    /// from another server can never be registered under this lineage.
    async fn fetch_live(
        &self,
        scope: &RegistryScope,
        schema_name: &str,
        table_name: &str,
    ) -> SourceResult<Live> {
        let client = self.connect().await?;
        self.fetch_live_on(&client, scope, schema_name, table_name)
            .await
    }

    /// [`Self::fetch_live`] on a given session (every query on `client`).
    async fn fetch_live_on(
        &self,
        client: &tokio_postgres::Client,
        scope: &RegistryScope,
        schema_name: &str,
        table_name: &str,
    ) -> SourceResult<Live> {
        self.live_fetches
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if let Some(live) = self.other_lineage_on(client, scope).await? {
            return Ok(Live::OtherLineage(live));
        }
        let mut found =
            fetch_tables_on(client, &[(schema_name, table_name)]).await?;
        Ok(
            match found
                .remove(&(schema_name.to_string(), table_name.to_string()))
            {
                Some(schema) => Live::Found(schema),
                None => Live::Missing,
            },
        )
    }

    /// Whether `client`'s server and database are not `scope`'s lineage
    /// (`Some`: what it is instead).
    async fn other_lineage_on(
        &self,
        client: &tokio_postgres::Client,
        scope: &RegistryScope,
    ) -> SourceResult<Option<String>> {
        let live = client
            .query_opt(
                "SELECT s.system_identifier, d.oid::int8 \
                 FROM pg_control_system() s, pg_database d \
                 WHERE d.datname = current_database()",
                &[],
            )
            .await
            .map_err(query_error)?
            .map(|r| (r.get::<_, i64>(0) as u64, r.get::<_, i64>(1) as u64));
        let same = matches!(
            (&scope.lineage().descriptor, live),
            (
                LineageDescriptor::Postgres { system_identifier, database_oid },
                Some((sysid, dboid)),
            ) if *system_identifier == sysid && *database_oid == dboid
        );
        Ok((!same).then(|| format!("{live:?}")))
    }

    /// Get column names only (for backward compatibility).
    pub async fn column_names(
        &self,
        schema: &str,
        table: &str,
    ) -> SourceResult<Arc<Vec<String>>> {
        Ok(Arc::clone(
            &self.load_schema(schema, table).await?.column_names,
        ))
    }

    /// Returns all (db, table) pairs currently in cache.
    /// Sync, for failover reconciliation — avoids async where not needed.
    /// Deliberately ignores the scope generation: right after a lineage change
    /// these are the tables that were tracked under the previous lineage, which
    /// is exactly the set failover reconciliation must diff.
    pub fn cached_tables(&self) -> Vec<(String, String)> {
        self.cache
            .try_read()
            .map(|c| c.keys_any_generation())
            .unwrap_or_default()
    }
}

/// Tables registered in one atomic state-store batch.
const REGISTER_GROUP: usize = 256;
/// Plans (and commits) of one registration batch before giving up.
const REGISTER_ATTEMPTS: usize = 5;

/// Build PostgresColumn from query row.
/// The registered schema model of each of `tables` that exists, read on
/// `client` in one batch and in that session's catalog snapshot (no lineage
/// proof: the caller's session is already proven). The one definition of a
/// PostgreSQL table's schema: the loader registers it and the snapshot
/// anchor compares it.
pub(crate) async fn fetch_tables_on(
    client: &tokio_postgres::Client,
    tables: &[(&str, &str)],
) -> SourceResult<HashMap<(String, String), PostgresTableSchema>> {
    let mut schemas: HashMap<(String, String), PostgresTableSchema> =
        HashMap::new();
    if tables.is_empty() {
        return Ok(schemas);
    }
    let names: Vec<&str> = tables.iter().map(|(s, _)| *s).collect();
    let rels: Vec<&str> = tables.iter().map(|(_, t)| *t).collect();

    // `a.atttypid` is the column's pgoutput type OID; it is joined in so the
    // persisted schema carries the same (name, type_oid) signature the
    // logical-replication Relation message sends, enabling drift detection at
    // first resolution with no extra catalog query.
    let col_rows = client
        .query(
            r#"
            SELECT
                c.column_name, c.data_type, c.udt_name, c.is_nullable,
                c.ordinal_position, c.column_default, c.character_maximum_length,
                c.numeric_precision, c.numeric_scale, c.is_identity,
                c.identity_generation, c.is_generated, a.atttypid,
                a.atttypmod, c.table_schema::text, c.table_name::text
            FROM unnest($1::text[], $2::text[]) AS k(s, t)
            JOIN information_schema.columns c
                ON c.table_schema = k.s AND c.table_name = k.t
            JOIN pg_catalog.pg_namespace nsp
                ON nsp.nspname = c.table_schema
            JOIN pg_catalog.pg_class cl
                ON cl.relname = c.table_name AND cl.relnamespace = nsp.oid
            JOIN pg_catalog.pg_attribute a
                ON a.attrelid = cl.oid AND a.attname = c.column_name
                AND a.attnum > 0 AND NOT a.attisdropped
            -- Implied by the join; lets the planner reach the view's
            -- pg_class by its name index instead of scanning the whole
            -- catalog per call (O(catalog) per table, O(n^2) per snapshot).
            WHERE c.table_schema = ANY($1::text[])
                AND c.table_name = ANY($2::text[])
            ORDER BY c.table_schema, c.table_name, c.ordinal_position
            "#,
            &[&names, &rels],
        )
        .await
        .map_err(query_error)?;
    for row in &col_rows {
        schemas
            .entry((row.get(14), row.get(15)))
            .or_insert_with(|| PostgresTableSchema {
                columns: Vec::new(),
                primary_key: Vec::new(),
                replica_identity: None,
                oid: None,
                schema_name: Some(row.get(14)),
            })
            .columns
            .push(build_column(row));
    }

    let pk_rows = client
        .query(
            r#"
            SELECT k.s, k.t, a.attname
            FROM unnest($1::text[], $2::text[]) AS k(s, t)
            JOIN pg_namespace n ON n.nspname = k.s
            JOIN pg_class c ON c.relname = k.t AND c.relnamespace = n.oid
            JOIN pg_index i ON i.indrelid = c.oid AND i.indisprimary
            JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
            ORDER BY k.s, k.t, array_position(i.indkey, a.attnum)
            "#,
            &[&names, &rels],
        )
        .await
        .map_err(query_error)?;
    for row in pk_rows {
        if let Some(s) = schemas.get_mut(&(row.get(0), row.get(1))) {
            s.primary_key.push(row.get(2));
        }
    }

    // Catalog joins, not a `::regclass` cast: a cast resolves against the
    // latest catalog, not the session's snapshot.
    let rel_rows = client
        .query(
            r#"
            SELECT k.s, k.t, c.oid, c.relreplident
            FROM unnest($1::text[], $2::text[]) AS k(s, t)
            JOIN pg_namespace n ON n.nspname = k.s
            JOIN pg_class c ON c.relname = k.t AND c.relnamespace = n.oid
            "#,
            &[&names, &rels],
        )
        .await
        .map_err(query_error)?;
    for row in rel_rows {
        if let Some(s) = schemas.get_mut(&(row.get(0), row.get(1))) {
            s.oid = Some(row.get::<_, u32>(2));
            s.replica_identity = Some(
                match row.get::<_, i8>(3) as u8 as char {
                    'd' => "default",
                    'n' => "nothing",
                    'f' => "full",
                    'i' => "index",
                    _ => "unknown",
                }
                .to_string(),
            );
        }
    }

    Ok(schemas)
}

fn build_column(row: &tokio_postgres::Row) -> PostgresColumn {
    let name: String = row.get(0);
    let data_type: String = row.get(1);
    let udt_name: String = row.get(2);
    let is_nullable: String = row.get(3);
    let ordinal: i32 = row.get(4);
    let default: Option<String> = row.get(5);
    let char_max_len: Option<i32> = row.get(6);
    let num_precision: Option<i32> = row.get(7);
    let num_scale: Option<i32> = row.get(8);
    let is_identity: String = row.get(9);
    let identity_gen: Option<String> = row.get(10);
    let is_generated: String = row.get(11);
    let type_oid: u32 = row.get(12);
    let type_modifier: i32 = row.get(13);

    let is_array = data_type == "ARRAY";
    let effective_type = if is_array {
        format!("{}[]", udt_name.trim_start_matches('_'))
    } else {
        data_type.clone()
    };

    let mut col = PostgresColumn::new(
        &name,
        &effective_type,
        is_nullable == "YES",
        ordinal,
    );

    if let Some(def) = default {
        col = col.with_default(def);
    }
    if let Some(len) = char_max_len {
        col = col.with_char_max_length(len);
    }
    if let (Some(prec), Some(scale)) = (num_precision, num_scale) {
        col = col.with_numeric(prec, scale);
    }
    if is_identity == "YES" {
        col = col.with_identity(identity_gen.unwrap_or_default());
    }
    if is_generated == "ALWAYS" {
        col.is_generated = true;
    }
    if is_array {
        col = col.as_array(udt_name.trim_start_matches('_'));
    }
    col.udt_name = Some(udt_name);
    col.type_oid = Some(type_oid);
    // -1: the type takes no modifier.
    col.type_modifier = (type_modifier >= 0).then_some(type_modifier);

    col
}

/// System schemas a pattern without a schema never matches.
const ANY_SCHEMA: &str =
    "table_schema NOT IN ('pg_catalog', 'information_schema', 'pg_toast')";

/// One keyset page of the tables `patterns` may capture (a superset; the
/// caller applies the CDC matcher): base tables strictly after `after` in
/// bytewise `(schema, table)` order (`COLLATE "C"`), at most `limit` rows.
pub(crate) async fn discovery_page(
    client: &tokio_postgres::Client,
    patterns: &[String],
    after: Option<&(String, String)>,
    limit: usize,
) -> SourceResult<Vec<(String, String)>> {
    let filter = crate::table_patterns::combined_superset(
        patterns,
        "table_schema",
        "table_name",
        ANY_SCHEMA,
    );
    let sql = format!(
        "SELECT table_schema::text, table_name::text \
         FROM information_schema.tables \
         WHERE table_type = 'BASE TABLE' AND {filter} \
           AND ($1::text IS NULL \
             OR table_schema::text COLLATE \"C\" > $1::text COLLATE \"C\" \
             OR (table_schema::text COLLATE \"C\" = $1::text COLLATE \"C\" \
                 AND table_name::text COLLATE \"C\" > $2::text COLLATE \"C\")) \
         ORDER BY table_schema::text COLLATE \"C\", \
                  table_name::text COLLATE \"C\" \
         LIMIT $3"
    );
    let (schema, table) = match after {
        Some((s, t)) => (Some(s.as_str()), Some(t.as_str())),
        None => (None, None),
    };
    let rows = client
        .query(&sql, &[&schema, &table, &(limit as i64)])
        .await
        .map_err(query_error)?;
    Ok(rows.into_iter().map(|r| (r.get(0), r.get(1))).collect())
}

fn query_error(e: tokio_postgres::Error) -> SourceError {
    SourceError::Other(anyhow::anyhow!("postgres query: {}", e))
}

#[async_trait::async_trait]
impl SourceSchemaLoader for PostgresSchemaLoader {
    fn source_type(&self) -> &'static str {
        "postgres"
    }

    async fn load(
        &self,
        schema: &str,
        table: &str,
    ) -> anyhow::Result<ApiLoadedSchema> {
        self.scope.current()?;
        let loaded = self.load_schema(schema, table).await?;
        Ok(ApiLoadedSchema {
            database: schema.to_string(),
            table: table.to_string(),
            schema_json: serde_json::to_value(&*loaded.schema)
                .unwrap_or_default(),
            columns: loaded.column_names.iter().cloned().collect(),
            primary_key: loaded.schema.primary_key.clone(),
            fingerprint: loaded.fingerprint.to_string(),
            registry_version: loaded.registry_version,
            loaded_at: chrono::Utc::now(),
        })
    }

    async fn reload(
        &self,
        schema: &str,
        table: &str,
    ) -> anyhow::Result<ApiLoadedSchema> {
        self.scope.current()?;
        let loaded = self.reload_schema(schema, table).await?;
        Ok(ApiLoadedSchema {
            database: schema.to_string(),
            table: table.to_string(),
            schema_json: serde_json::to_value(&*loaded.schema)
                .unwrap_or_default(),
            columns: loaded.column_names.iter().cloned().collect(),
            primary_key: loaded.schema.primary_key.clone(),
            fingerprint: loaded.fingerprint.to_string(),
            registry_version: loaded.registry_version,
            loaded_at: chrono::Utc::now(),
        })
    }

    async fn reload_all(
        &self,
        patterns: &[String],
    ) -> anyhow::Result<Vec<(String, String)>> {
        self.scope.current()?;
        PostgresSchemaLoader::reload_all(self, patterns)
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
            .map(|((schema, table), loaded)| SchemaListEntry {
                database: schema.clone(),
                table: table.clone(),
                column_count: loaded.schema.columns.len(),
                primary_key: loaded.schema.primary_key.clone(),
                fingerprint: loaded.fingerprint.to_string(),
                registry_version: loaded.registry_version,
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    mod scope_race {
        use super::*;

        fn loaded(column: &str) -> LoadedSchema {
            let pg_schema =
                PostgresTableSchema::new(vec![PostgresColumn::new(
                    column, "integer", true, 1,
                )]);
            LoadedSchema {
                fingerprint: pg_schema.fingerprint().into(),
                schema: Arc::new(pg_schema),
                registry_version: 1,
                sequence: 0,
                column_names: Arc::new(vec![column.to_string()]),
            }
        }

        fn key() -> (String, String) {
            ("public".to_string(), "orders".to_string())
        }

        fn loader(scope: &SharedRegistryScope) -> PostgresSchemaLoader {
            PostgresSchemaLoader::new(
                "host=127.0.0.1 port=1 user=none dbname=none",
                DurableSchemaRegistry::for_testing(),
                "acme",
                scope.clone(),
            )
        }

        fn pg(n: u64) -> LineageDescriptor {
            LineageDescriptor::postgres(n, n).unwrap()
        }

        /// Evictions are counted with truthful bounded labels: tenant, the
        /// configured source id and the engine.
        #[test]
        fn evictions_are_labelled_by_tenant_source_and_engine() {
            use metrics_util::debugging::{DebugValue, DebuggingRecorder};
            let recorder = DebuggingRecorder::new();
            let snap = recorder.snapshotter();
            metrics::with_local_recorder(&recorder, || {
                tokio::runtime::Builder::new_current_thread()
                    .build()
                    .unwrap()
                    .block_on(async {
                        let scope = SharedRegistryScope::new("src");
                        scope.publish_for_test("acme", pg(1));
                        let l = loader(&scope).with_cache_budget(
                            crate::registry_scope::CacheBudget {
                                max_entries: 1,
                                max_bytes: usize::MAX,
                            },
                        );
                        let current = l.current_scope().unwrap();
                        let other = ("public".to_string(), "items".to_string());
                        l.cache_insert(&current, key(), loaded("a")).await;
                        l.cache_insert(&current, other, loaded("b")).await;
                    });
            });
            let (labels, value) = snap
                .snapshot()
                .into_vec()
                .into_iter()
                .find_map(|(ck, _, _, v)| match v {
                    DebugValue::Counter(n)
                        if ck.key().name()
                            == "deltaforge_source_schema_cache_evictions_total" =>
                    {
                        let mut labels: Vec<(String, String)> = ck
                            .key()
                            .labels()
                            .map(|l| (l.key().to_string(), l.value().to_string()))
                            .collect();
                        labels.sort();
                        Some((labels, n))
                    }
                    _ => None,
                })
                .expect("eviction counted");
            assert_eq!(value, 1);
            assert_eq!(
                labels,
                [
                    ("engine".to_string(), "postgres".to_string()),
                    ("source_id".to_string(), "src".to_string()),
                    ("tenant".to_string(), "acme".to_string()),
                ]
            );
        }

        /// An evicted table is rebuilt exactly from durable history (its
        /// pinned version, sequence and fingerprint, no live read); a pinned
        /// version that is gone or differs fails closed instead of being
        /// re-resolved.
        #[tokio::test]
        async fn an_evicted_table_is_rebuilt_exactly_or_fails_closed() {
            let scope = SharedRegistryScope::new("src");
            scope.publish_for_test("acme", pg(1));
            let l = loader(&scope).with_cache_budget(
                crate::registry_scope::CacheBudget {
                    max_entries: 1,
                    max_bytes: usize::MAX,
                },
            );
            let current = l.current_scope().unwrap();
            let mut orders = loaded("id");
            orders.registry_version = l
                .registry
                .register_with_checkpoint(
                    &current.key("public", "orders"),
                    &orders.fingerprint,
                    &serde_json::to_value(&*orders.schema).unwrap(),
                    None,
                )
                .await
                .unwrap();
            orders.sequence = 42;
            assert!(l.cache_insert(&current, key(), orders.clone()).await);
            let other = ("public".to_string(), "items".to_string());
            assert!(l.cache_insert(&current, other.clone(), loaded("x")).await);
            assert!(l.get_cached("public", "orders").is_none(), "evicted");

            let rebuilt =
                l.rebuild_pinned(&current, &key()).await.unwrap().unwrap();
            assert_eq!(
                (
                    rebuilt.registry_version,
                    rebuilt.sequence,
                    &rebuilt.fingerprint
                ),
                (orders.registry_version, 42, &orders.fingerprint)
            );
            assert_eq!(rebuilt.schema, orders.schema);
            assert_eq!(l.live_fetch_count(), 0);

            // `items` was pinned to version 1, which was never registered.
            let version = orders.registry_version;
            l.cache_insert(&current, key(), orders).await;
            let gone = l.rebuild_pinned(&current, &other).await.unwrap_err();
            assert!(matches!(gone, SourceError::Schema { .. }), "{gone:?}");

            // A pin whose stored version (which exists) holds other content.
            let mut differs = loaded("other");
            differs.registry_version = version;
            l.cache_insert(&current, key(), differs).await;
            l.cache_insert(&current, other, loaded("x")).await;
            let changed = l.rebuild_pinned(&current, &key()).await.unwrap_err();
            assert!(matches!(changed, SourceError::Schema { .. }));
        }

        /// Reviewer interleaving: a load starts under A; the lineage changes
        /// to B; a B lookup populates the cache; the A load finishes last.
        #[tokio::test]
        async fn late_result_from_previous_lineage_is_discarded() {
            let scope = SharedRegistryScope::new("src");
            scope.publish_for_test("acme", pg(1));
            let l = loader(&scope);

            let under_a = l.current_scope().unwrap();
            scope.publish_for_test("acme", pg(2));
            let under_b = l.current_scope().unwrap();
            assert!(l.cache_insert(&under_b, key(), loaded("b_col")).await);
            assert!(
                !l.cache_insert(&under_a, key(), loaded("a_col")).await,
                "a result produced under the previous lineage must be discarded"
            );
            let served = l.get_cached("public", "orders").unwrap();
            assert_eq!(served.column_names.as_slice(), ["b_col"]);
        }

        /// The A result arrives after the lineage changed but before any B
        /// lookup touched the cache: still discarded, nothing is served.
        #[tokio::test]
        async fn result_from_previous_lineage_is_never_cached() {
            let scope = SharedRegistryScope::new("src");
            scope.publish_for_test("acme", pg(1));
            let l = loader(&scope);

            let under_a = l.current_scope().unwrap();
            assert!(l.cache_insert(&under_a, key(), loaded("a_col")).await);
            scope.publish_for_test("acme", pg(2));
            assert!(
                l.get_cached("public", "orders").is_none(),
                "A entry not served under B"
            );
            assert!(!l.cache_insert(&under_a, key(), loaded("a_col2")).await);
            assert!(l.get_cached("public", "orders").is_none());
            assert!(
                l.cached_tables().contains(&key()),
                "reconciliation still sees A's tables"
            );
        }
    }

    /// Catalog queries narrow like CDC filtering: a schema-less pattern
    /// spans every schema, a trailing `*` or `%` is a prefix, and `_` / `%`
    /// inside names are literal.
    #[test]
    fn pattern_queries_follow_cdc_filtering() {
        let q = crate::table_patterns::combined_superset(
            &["public.users".to_string()],
            "table_schema",
            "table_name",
            ANY_SCHEMA,
        );
        assert!(q.contains("table_schema = 'public'"));
        assert!(q.contains("table_name = 'users'"));
        let q = crate::table_patterns::combined_superset(
            &["public.*".to_string()],
            "table_schema",
            "table_name",
            ANY_SCHEMA,
        );
        assert!(q.contains("table_schema = 'public'") && q.contains("1=1"));
        let q = crate::table_patterns::combined_superset(
            &["orders".to_string()],
            "table_schema",
            "table_name",
            ANY_SCHEMA,
        );
        assert!(
            q.contains("table_schema NOT IN")
                && q.contains("table_name = 'orders'")
        );
        for p in ["public.audit_*", "public.audit_%"] {
            let q = crate::table_patterns::combined_superset(
                &[p.to_string()],
                "table_schema",
                "table_name",
                ANY_SCHEMA,
            );
            assert!(q.contains("table_name LIKE 'audit|_%' ESCAPE '|'"), "{q}");
        }
    }
}
