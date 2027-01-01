//! CDC source implementations for DeltaForge.
//!
//! This crate provides database CDC sources that implement the `Source` trait:
//!
//! - **MySQL**: Binlog-based CDC using `mysql_binlog_connector_rust`
//! - **PostgreSQL**: Logical replication using pgoutput protocol
//!
//! Each source captures row-level changes and emits them as `Event`s
//! to be processed by the pipeline coordinator.

pub mod credentials;
pub mod declared_types;
pub mod durable_checkpoint;
pub(crate) mod event_counters;
pub mod failover;
pub mod gtid_set;
pub mod identity_resolution;
pub(crate) mod incident_drafts;
pub(crate) mod json_template;
pub mod mariadb;
pub mod mongodb;
pub mod mysql;
pub(crate) mod online_snapshot;
pub(crate) mod op_traces;
pub(crate) mod perf_phases;
pub mod postgres;
pub mod registry_scope;
pub mod rotation;
pub mod rotation_manager;
pub mod schema_loader;
pub(crate) mod snapshot_discovery;
pub mod snapshot_driver;
pub mod snapshot_event_id;
pub mod snapshot_frontier;
pub mod snapshot_generation;
pub mod snapshot_permits;
pub mod snapshot_plan;
pub mod snapshot_position;
pub mod snapshot_probe;
pub mod snapshot_publish;
#[cfg(test)]
pub(crate) mod test_alloc;

/// A source's state shared with the runner: the commit policy and sink
/// cohort the runner set before the source runs
/// (`Source::set_snapshot_cohort`), which a generation freezes; the sinks the
/// resume fold leaves out (`Source::resume_exclusions`); and whether the
/// pipeline's sinks need complete rows
/// (`Source::set_complete_rows_required`).
#[derive(Debug, Clone, Default)]
pub struct SnapshotShared {
    pub cohort: Option<deltaforge_core::SnapshotCohort>,
    /// Set only from a durably completed generation; empty otherwise.
    pub resume_exclusions: Vec<String>,
    /// Bumped on every change of `resume_exclusions`, so a reader holding a
    /// fold computed under the previous set knows to recompute it.
    pub exclusions_version: u64,
    /// A sink of the pipeline cannot deliver a row missing a value the
    /// source did not send (`Sink::requires_complete_rows`).
    pub complete_rows_required: bool,
}

impl SnapshotShared {
    pub fn set_resume_exclusions(&mut self, exclusions: Vec<String>) {
        if self.resume_exclusions != exclusions {
            self.resume_exclusions = exclusions;
            self.exclusions_version = self.exclusions_version.wrapping_add(1);
        }
    }
}

/// [`SnapshotShared`], shared by a source and its clones.
pub type SnapshotCohortSlot = std::sync::Arc<std::sync::Mutex<SnapshotShared>>;
pub mod catalog_probe;
pub mod snapshot_jobs;
pub mod snapshot_queue;
pub mod snapshot_recovery;
pub mod stream_probe;
mod table_patterns;
// Phase 2 lease-lifecycle machinery (models + durable store + pure state machine).
// Consumed by the Phase 2 integration slice (Vault lease ops/scheduler/recovery) and
// Phase 3; unused in production until then, so its API is allowed to be dead here.
#[cfg(feature = "vault")]
#[allow(dead_code)]
mod vault_lease;
#[cfg(feature = "vault")]
#[allow(dead_code)]
mod vault_lease_manager;
// Live Vault + PostgreSQL/MySQL lease lifecycle integration tests (ignored, env-gated).
#[cfg(all(test, feature = "vault"))]
mod vault_lease_e2e;

use anyhow::{Context, Result};
use deltaforge_config::{PipelineSpec, RotationTriggerCfg, SourceCfg};
use deltaforge_core::ArcDynSource;
use secrets::{
    CompositeResolver, EnvResolver, FileMode, FilePolicy, FileResolver,
    SecretResolver,
};
use std::sync::Arc;
use storage::{ArcStorageBackend, DurableSchemaRegistry};

// Re-export loader types
pub use schema_loader::{
    ArcSchemaLoader, LoadedSchema, SchemaListEntry, SourceSchemaLoader,
};

pub use credentials::{
    CredentialError, MysqlCredentials, PostgresCredentials, ProtectedDsn,
    default_secret_resolver, resolve_mariadb_credentials,
    resolve_mysql_credentials, resolve_postgres_credentials,
};
pub use mysql::{MySqlCheckpoint, MySqlSchemaLoader, MySqlSource};
pub use postgres::{PostgresCheckpoint, PostgresSource};
pub use rotation::{
    ApplyOutcome, Candidate, DbKind, FieldSource, RetryConfig,
    RotationComposition, RotationCoordinator, RotationReject, apply_two_stage,
    compose, earliest_expiry,
};

/// The effective secret providers for a pipeline: the projected-volume file root, the
/// Vault connection, and the size policy that the shared resolver must satisfy.
///
/// Pipeline-level `spec.secrets` is primary; the source's rotation configuration is a
/// backward-compatible fallback for each provider it did not set.
struct EffectiveSecretProviders {
    projected_root: Option<std::path::PathBuf>,
    vault: Option<deltaforge_config::VaultRotationCfg>,
    max_secret_bytes: usize,
}

fn effective_secret_providers(
    pipeline: &PipelineSpec,
) -> EffectiveSecretProviders {
    let providers = pipeline.spec.secrets.as_ref();
    let rotation = match &pipeline.spec.source {
        SourceCfg::Postgres(c) => c.rotation.as_ref(),
        SourceCfg::Mysql(c) => c.rotation.as_ref(),
        SourceCfg::Mariadb(c) => c.rotation.as_ref(),
        SourceCfg::Mongodb(_) => None,
    };

    // Projected-volume file root: pipeline-level first, else a source File trigger's
    // trusted root.
    let projected_root = providers
        .and_then(|p| p.projected_file_root.clone())
        .or_else(|| match rotation.map(|r| &r.trigger) {
            Some(RotationTriggerCfg::File { trusted_root }) => {
                Some(trusted_root.clone())
            }
            _ => None,
        });

    // Vault connection: pipeline-level first, else a source Vault trigger's config.
    let vault = providers.and_then(|p| p.vault.clone()).or_else(|| {
        match rotation.map(|r| &r.trigger) {
            Some(RotationTriggerCfg::Vault(v)) => Some(v.clone()),
            _ => None,
        }
    });

    // Size policy: pipeline-level when present (its own default applies), else the
    // source rotation's, else the crate default.
    let max_secret_bytes = match (providers, rotation) {
        (Some(p), _) => p.max_secret_bytes,
        (None, Some(r)) => r.max_secret_bytes,
        (None, None) => secrets::DEFAULT_MAX_SECRET_BYTES,
    };

    EffectiveSecretProviders {
        projected_root,
        vault,
        max_secret_bytes,
    }
}

/// Build the secret resolver shared by a pipeline's source **and** sink credential
/// resolution, plus (for a Vault-triggered source rotation) the rotation manager's
/// polling.
///
/// Returned in an `Arc` because it is shared by the initial-DSN resolution,
/// [`build_source`], and sink construction. The resolver's providers come from
/// pipeline-level `spec.secrets` first, then fall back to the source's rotation
/// configuration, so a `vault` or projected-volume `file` reference on any sink works
/// even when the source uses ordinary (non-rotating) credentials:
/// - **File references:** run in [`FileMode::ProjectedVolume`] when a trusted root is
///   configured (pipeline-level or a source File trigger), else strict-symlink mode.
/// - **Vault references:** a Vault backend is connected and installed when configured
///   (pipeline-level or a source Vault trigger). Connection is attempted here, so an
///   invalid or unavailable Vault configuration fails **before source construction**.
pub async fn source_secret_resolver(
    pipeline: &PipelineSpec,
) -> Result<Arc<CompositeResolver>> {
    build_secret_resolver(effective_secret_providers(pipeline)).await
}

/// Assemble a composite resolver (env + file, plus Vault when configured) from the
/// effective providers. Fails closed if Vault is configured but cannot be connected.
async fn build_secret_resolver(
    providers: EffectiveSecretProviders,
) -> Result<Arc<CompositeResolver>> {
    let mode = match &providers.projected_root {
        Some(root) => FileMode::ProjectedVolume {
            trusted_root: root.clone(),
        },
        None => FileMode::Strict,
    };
    let base = CompositeResolver::new(
        EnvResolver::from_process(),
        FileResolver::new(FilePolicy {
            max_size: providers.max_secret_bytes,
            mode,
            trim_trailing_newline: false,
        }),
    );
    match &providers.vault {
        None => Ok(Arc::new(base)),
        Some(vcfg) => {
            install_vault(base, vcfg, providers.max_secret_bytes).await
        }
    }
}

/// Connect a Vault backend and install it on an existing composite resolver. Fails
/// closed on an invalid config or an unreachable/unauthenticated Vault, before any
/// source is constructed.
#[cfg(feature = "vault")]
async fn install_vault(
    base: CompositeResolver,
    vcfg: &deltaforge_config::VaultRotationCfg,
    max_secret_bytes: usize,
) -> Result<Arc<CompositeResolver>> {
    let conn = vault_connection(vcfg, max_secret_bytes)
        .context("invalid Vault configuration")?;
    let vault = secrets::VaultResolver::connect(conn)
        .await
        .map_err(|e| anyhow::anyhow!("connect to Vault: {e}"))
        .context("Vault credential resolution")?;
    Ok(Arc::new(base.with_vault(vault)))
}

/// Without the `vault` feature, a Vault-configured pipeline fails closed at startup.
#[cfg(not(feature = "vault"))]
async fn install_vault(
    _base: CompositeResolver,
    _vcfg: &deltaforge_config::VaultRotationCfg,
    _max_secret_bytes: usize,
) -> Result<Arc<CompositeResolver>> {
    Err(anyhow::anyhow!(
        "a Vault secret provider is configured, but this binary was built without \
         the `vault` feature; rebuild with `--features vault` or use env/file \
         references"
    ))
}

/// Map the serde Vault config onto a validated [`secrets::VaultConnection`]. Public so
/// other startup paths (e.g. the storage bootstrap resolver) reuse the same validated
/// mapping instead of duplicating it.
#[cfg(feature = "vault")]
pub fn vault_connection(
    vcfg: &deltaforge_config::VaultRotationCfg,
    max_secret_bytes: usize,
) -> Result<secrets::VaultConnection> {
    use deltaforge_config::VaultAuthCfg;
    use secrets::{
        RenewPolicy, VaultAuth, VaultAuthFile, VaultConnection, VaultTimeouts,
    };
    use std::time::Duration;

    fn auth_file(
        path: &std::path::Path,
        root: &Option<std::path::PathBuf>,
    ) -> VaultAuthFile {
        match root {
            Some(r) => VaultAuthFile::ProjectedVolume {
                path: path.to_path_buf(),
                trusted_root: r.clone(),
            },
            None => VaultAuthFile::Strict {
                path: path.to_path_buf(),
            },
        }
    }

    let auth = match &vcfg.auth {
        VaultAuthCfg::TokenFile {
            path,
            projected_volume_root,
        } => VaultAuth::TokenFile(auth_file(path, projected_volume_root)),
        VaultAuthCfg::Kubernetes {
            mount,
            role,
            jwt_path,
            projected_volume_root,
        } => VaultAuth::Kubernetes {
            mount: mount.clone(),
            role: role.clone(),
            jwt: auth_file(jwt_path, projected_volume_root),
        },
    };

    let mut renew = RenewPolicy::default();
    if let Some(ms) = vcfg.renew_safety_margin_ms {
        renew.safety_margin = Duration::from_millis(ms);
    }
    let mut timeouts = VaultTimeouts::default();
    if let Some(ms) = vcfg.connect_timeout_ms {
        timeouts.connect = Duration::from_millis(ms);
    }
    if let Some(ms) = vcfg.request_timeout_ms {
        timeouts.request = Duration::from_millis(ms);
    }

    VaultConnection::new(
        vcfg.address.clone(),
        vcfg.namespace.clone(),
        auth,
        max_secret_bytes,
        renew,
        timeouts,
        vcfg.allow_insecure_http,
    )
    .and_then(|c| c.with_tls(vcfg.tls.as_deref().cloned()))
    .map_err(|e| anyhow::anyhow!("{e}"))
}

/// Resolve the source's connection DSN from configuration (inline, whole-DSN
/// secret, or base DSN plus referenced credentials). This performs all secret
/// resolution up front, before any source takes long-lived ownership, so a
/// missing or invalid secret fails startup cleanly. The resulting [`ProtectedDsn`]
/// is shared into both the source and its schema loader.
pub async fn resolve_source_dsn(
    pipeline: &PipelineSpec,
    resolver: &dyn SecretResolver,
) -> Result<ProtectedDsn> {
    let dsn = match &pipeline.spec.source {
        SourceCfg::Postgres(c) => resolve_postgres_credentials(c, resolver)
            .await
            .and_then(|spec| spec.build_dsn()),
        SourceCfg::Mysql(c) => resolve_mysql_credentials(c, resolver)
            .await
            .and_then(|spec| spec.build_dsn()),
        SourceCfg::Mariadb(c) => resolve_mariadb_credentials(c, resolver)
            .await
            .and_then(|spec| spec.build_dsn()),
        SourceCfg::Mongodb(c) => {
            credentials::resolve_mongodb_uri(c, resolver).await
        }
    }
    .context("resolve source credentials")?;
    Ok(dsn)
}

/// Build a CDC source from pipeline configuration and a pre-resolved DSN.
///
/// `registry_scope` is the pipeline's shared registry scope: the source
/// establishes its verified lineage into it, and the pipeline's schema loader
/// (see [`build_schema_loader`]) reads the same handle.
///
/// `resolver` resolves fixed (env) credential fields for controlled rotation and,
/// for a Vault trigger, is retained in the rotation spec to poll for new record
/// versions. A misconfigured rotation fails closed here.
pub async fn build_source(
    pipeline: &PipelineSpec,
    dsn: ProtectedDsn,
    registry: Arc<DurableSchemaRegistry>,
    registry_scope: registry_scope::SharedRegistryScope,
    backend: ArcStorageBackend,
    resolver: Arc<CompositeResolver>,
) -> Result<ArcDynSource> {
    let resolver: Arc<dyn SecretResolver> = resolver;
    match &pipeline.spec.source {
        SourceCfg::Mongodb(c) => {
            c.validate().map_err(|e| anyhow::anyhow!(e))?;
            Ok(Arc::new(mongodb::source::MongodbSource {
                id: c.id.clone(),
                pipeline: pipeline.metadata.name.clone(),
                tenant: pipeline.metadata.tenant.clone(),
                uri: dsn,
                collections: c.collections.clone(),
                before_images: c.before_images,
                json_mode: c.json_mode,
                snapshot: c.snapshot.clone(),
                snapshot_cohort: Default::default(),
                backend: Arc::clone(&backend),
                lineage_seen: Default::default(),
                registry,
                registry_scope,
            }))
        }
        SourceCfg::Postgres(c) => {
            let rotation = postgres::postgres_rotation::build_spec(
                c,
                Arc::clone(&resolver),
            )
            .await?;
            Ok(Arc::new(postgres::PostgresSource {
                id: c.id.clone(),
                dsn,
                slot: c.slot.clone(),
                publication: c.publication.clone(),
                tables: c.tables.clone(),
                pipeline: pipeline.metadata.name.clone(),
                tenant: pipeline.metadata.tenant.clone(),
                registry,
                registry_scope,
                backend: Arc::clone(&backend),
                outbox_prefixes: c
                    .outbox
                    .as_ref()
                    .map(|o| o.allow_list())
                    .unwrap_or_default(),
                type_mapping: c.type_mapping,
                snapshot_cfg: c.snapshot.clone(),
                on_schema_drift: c.on_schema_drift.clone(),
                table_options: c.table_options.clone(),
                rotation,
                snapshot_cohort: Default::default(),
                max_message_size: c.max_message_bytes,
                activation_capture_concurrency: c
                    .activation_capture_concurrency,
                max_stream_relations: c.max_stream_relations,
                idle_checkpoint_secs: c.idle_checkpoint_secs,
            }))
        }

        SourceCfg::Mysql(c) => {
            let rotation =
                mysql::mysql_rotation::build_spec(c, Arc::clone(&resolver))
                    .await?;
            if c.type_mapping == deltaforge_core::TypeMapping::V1 {
                tracing::warn!(
                    source_id = %c.id,
                    "type_mapping v1 is deprecated and will be removed after \
                     rc.1's support window; it keeps only the legacy \
                     renderings that were lossless (see the migration guide)"
                );
            }
            Ok(Arc::new(mysql::MySqlSource {
                id: c.id.clone(),
                dsn,
                tables: c.tables.clone(),
                tenant: pipeline.metadata.tenant.clone(),
                pipeline: pipeline.metadata.name.clone(),
                registry,
                registry_scope,
                backend: Arc::clone(&backend),
                outbox_tables: c
                    .outbox
                    .as_ref()
                    .map(|o| o.allow_list())
                    .unwrap_or_default(),
                type_mapping: c.type_mapping,
                snapshot_cfg: c.snapshot.clone(),
                on_schema_drift: c.on_schema_drift.clone(),
                table_options: c.table_options.clone(),
                rotation,
                snapshot_cohort: Default::default(),
                proofs: c.proofs.clone(),
                decode_workers: c.decode_workers,
                selection_cache_bytes: c.selection_cache_bytes,
            }))
        }

        SourceCfg::Mariadb(c) => Ok(Arc::new(mariadb::source::MariadbSource {
            id: c.id.clone(),
            rotation: mariadb::rotation::build_spec(c, Arc::clone(&resolver))
                .await?,
            dsn: dsn.into(),
            tables: c.tables.clone(),
            tenant: pipeline.metadata.tenant.clone(),
            pipeline: pipeline.metadata.name.clone(),
            registry,
            registry_scope,
            backend: Arc::clone(&backend),
            type_mapping: deltaforge_core::TypeMapping::V2,
            server_id: mysql::mysql_helpers::derive_server_id(&c.id),
            limits: mariadb::prover::ProofLimits::from_cfg(&c.proofs),
            snapshot_cfg: c.snapshot.clone(),
            snapshot_cohort: Default::default(),
            table_options: c.table_options.clone(),
            outbox_tables: c
                .outbox
                .as_ref()
                .map(|o| o.allow_list())
                .unwrap_or_default(),
            decode_workers: c.decode_workers,
            selection_cache_bytes: c.selection_cache_bytes,
            on_schema_drift: c.on_schema_drift.clone(),
        })),
    }
}

/// Build a schema loader from pipeline configuration and the pre-resolved DSN.
///
/// The loader shares `registry_scope` with the pipeline's source; it can reach
/// the registry only once the source has established its verified lineage, and
/// fails closed before that.
///
/// Returns None for sources that handle schemas internally.
pub fn build_schema_loader(
    pipeline: &PipelineSpec,
    dsn: &ProtectedDsn,
    registry: Arc<DurableSchemaRegistry>,
    registry_scope: registry_scope::SharedRegistryScope,
) -> Option<ArcSchemaLoader> {
    match &pipeline.spec.source {
        // A MongoDB collection has no catalog schema: the source registers
        // its key shapes, and the loader reads those versions only.
        SourceCfg::Mongodb(_) => {
            Some(Arc::new(mongodb::schema_loader::MongodbSchemaLoader::new(
                registry,
                registry_scope,
            )))
        }
        SourceCfg::Postgres(_) => {
            Some(Arc::new(postgres::PostgresSchemaLoader::new(
                dsn.clone(),
                registry,
                &pipeline.metadata.tenant,
                &pipeline.metadata.name,
                registry_scope,
            )))
        }

        SourceCfg::Mysql(_) => Some(Arc::new(mysql::MySqlSchemaLoader::new(
            dsn.clone(),
            registry,
            &pipeline.metadata.tenant,
            &pipeline.metadata.name,
            registry_scope,
        ))),

        SourceCfg::Mariadb(_) => {
            Some(Arc::new(mariadb::schema_loader::MariadbSchemaLoader::new(
                registry,
                registry_scope,
            )))
        }
    }
}

#[cfg(test)]
mod vault_wiring_tests {
    use deltaforge_config::{VaultAuthCfg, VaultRotationCfg};

    fn cfg(address: &str, allow_insecure_http: bool) -> VaultRotationCfg {
        VaultRotationCfg {
            address: address.to_string(),
            namespace: None,
            auth: VaultAuthCfg::TokenFile {
                path: "/run/secrets/vault/token".into(),
                projected_volume_root: None,
            },
            allow_insecure_http,
            tls: None,
            connect_timeout_ms: Some(500),
            request_timeout_ms: Some(500),
            renew_safety_margin_ms: None,
        }
    }

    /// Without the `vault` feature, a Vault secret provider fails closed at startup
    /// rather than silently disabling it or constructing a source.
    #[cfg(not(feature = "vault"))]
    #[tokio::test]
    async fn vault_provider_fails_closed_without_feature() {
        let providers = super::EffectiveSecretProviders {
            projected_root: None,
            vault: Some(cfg("https://vault:8200", false)),
            max_secret_bytes: 4096,
        };
        let result = super::build_secret_resolver(providers).await;
        let err = result.err().expect("must fail closed without the feature");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("vault") && msg.contains("feature"),
            "expected a fail-closed 'missing vault feature' error, got: {msg}"
        );
    }

    /// With the `vault` feature, an invalid Vault configuration is rejected before
    /// any source is constructed (config validation, no network).
    #[cfg(feature = "vault")]
    #[test]
    fn invalid_vault_config_rejected_before_construction() {
        // http without the explicit dev opt-in is rejected.
        assert!(
            super::vault_connection(&cfg("http://vault:8200", false), 4096)
                .is_err()
        );
        // A zero size limit is rejected.
        assert!(
            super::vault_connection(&cfg("https://vault:8200", false), 0)
                .is_err()
        );
        // A valid https config maps successfully.
        assert!(
            super::vault_connection(&cfg("https://vault:8200", false), 4096)
                .is_ok()
        );
    }
}

/// Regression tests for pipeline-level secret providers assembling the SHARED
/// source/sink resolver, independent of source rotation configuration.
#[cfg(test)]
mod resolver_assembly_tests {
    use super::effective_secret_providers;
    use deltaforge_config::PipelineSpec;

    /// A minimal ordinary (non-rotation) PostgreSQL pipeline, with the given
    /// `spec.secrets` block spliced in (or omitted when null).
    fn spec_with_secrets(secrets: serde_json::Value) -> PipelineSpec {
        let mut spec = serde_json::json!({
            "apiVersion": "deltaforge/v1",
            "kind": "Pipeline",
            "metadata": { "name": "t", "tenant": "t" },
            "spec": {
                "source": {
                    "type": "postgres",
                    "config": {
                        "id": "pg",
                        "dsn": "postgres://localhost:5432/db",
                        "publication": "p",
                        "slot": "s",
                        "tables": ["public.t"]
                    }
                },
                "processors": [],
                "sinks": []
            }
        });
        if !secrets.is_null() {
            spec["spec"]["secrets"] = secrets;
        }
        serde_json::from_value(spec).expect("valid pipeline spec")
    }

    #[test]
    fn pipeline_vault_selected_for_ordinary_source() {
        // Before the fix an ordinary source produced the default resolver with no Vault,
        // so a Vault-backed sink failed UnsupportedProvider. Pipeline-level Vault config
        // must now drive the shared resolver.
        let spec = spec_with_secrets(serde_json::json!({
            "vault": {
                "address": "https://vault:8200",
                "auth": { "method": "token_file", "path": "/run/secrets/vault/token" }
            }
        }));
        let providers = effective_secret_providers(&spec);
        assert!(
            providers.vault.is_some(),
            "pipeline-level Vault must be selected"
        );
        assert!(providers.projected_root.is_none());
    }

    #[test]
    fn pipeline_projected_root_selected_for_ordinary_source() {
        let spec = spec_with_secrets(serde_json::json!({
            "projected_file_root": "/var/run/secrets"
        }));
        let providers = effective_secret_providers(&spec);
        assert_eq!(
            providers.projected_root.as_deref(),
            Some(std::path::Path::new("/var/run/secrets"))
        );
        assert!(providers.vault.is_none());
    }

    #[test]
    fn no_providers_without_config() {
        let providers = effective_secret_providers(&spec_with_secrets(
            serde_json::Value::Null,
        ));
        assert!(providers.vault.is_none());
        assert!(providers.projected_root.is_none());
    }

    /// Without the `vault` feature (the CI default), an ordinary source configured with
    /// a pipeline-level Vault provider fails closed at startup rather than silently
    /// ignoring it - proving pipeline-level Vault config is honored, not dropped.
    #[cfg(not(feature = "vault"))]
    #[tokio::test]
    async fn ordinary_source_with_pipeline_vault_fails_closed_without_feature()
    {
        let spec = spec_with_secrets(serde_json::json!({
            "vault": {
                "address": "https://vault:8200",
                "auth": { "method": "token_file", "path": "/run/secrets/vault/token" }
            }
        }));
        let err = super::source_secret_resolver(&spec)
            .await
            .err()
            .expect("must fail closed without the vault feature");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("vault") && msg.contains("feature"),
            "expected a fail-closed 'missing vault feature' error, got: {msg}"
        );
    }
}

/// The commit version a stream checkpoint of source `connector` stands at:
/// every event delivered before it has a commit version at or below this
/// (see `SourcePosition::commit_version`). `None` for a checkpoint that is
/// not a stream position (a snapshot's), or one written before commit
/// versions (MySQL, MariaDB).
pub fn checkpoint_commit_version(connector: &str, raw: &[u8]) -> Option<u64> {
    match connector {
        "mysql" => {
            serde_json::from_slice::<mysql::MySqlCheckpoint>(raw)
                .ok()?
                .commit_version
        }
        "mariadb" => {
            mariadb::checkpoint::MariadbCheckpoint::parse(raw)
                .ok()?
                .commit_version
        }
        "postgresql" | "postgres" => postgres::postgres_publication::parse_lsn(
            &serde_json::from_slice::<postgres::PostgresCheckpoint>(raw)
                .ok()?
                .lsn,
        ),
        "mongodb" => {
            let t = serde_json::from_slice::<
                mongodb::checkpoint::MongoCheckpoint,
            >(raw)
            .ok()?
            .cluster_time;
            Some((u64::from(t.0) << 32) | u64::from(t.1))
        }
        _ => None,
    }
}

/// A bound above the commit version of every event delivered before a
/// checkpoint of source `connector` (exclusive: an event at the bound or
/// past it was not delivered). Every engine's checkpoint can hold the
/// version of an event it covers: MySQL, MariaDB and MongoDB hold the last
/// version given, and PostgreSQL snapshot rows stand at their checkpoint's
/// LSN (the anchor or the emit position). So the bound is the next one.
pub fn checkpoint_commit_bound(connector: &str, raw: &[u8]) -> Option<u64> {
    Some(checkpoint_commit_version(connector, raw)?.saturating_add(1))
}

/// The highest [`checkpoint_commit_bound`] of the stored checkpoints of
/// source `source_id` and its sinks: a promotion starts at or past it.
pub async fn stored_commit_bound(
    store: &dyn checkpoints::CheckpointStore,
    source_id: &str,
    connector: &str,
) -> anyhow::Result<Option<u64>> {
    let sinks = format!("{source_id}::sink::");
    let mut highest = None;
    for key in store.list_with_prefix(source_id).await? {
        if key != source_id && !key.starts_with(&sinks) {
            continue;
        }
        if let Some(raw) = store.get_raw(&key).await?
            && let Some(v) = checkpoint_commit_bound(connector, &raw)
        {
            highest = highest.max(Some(v));
        }
    }
    Ok(highest)
}

/// The highest commit version in the stored checkpoints of source
/// `source_id` and its sinks (`None`: none holds one): what was delivered
/// before. A new snapshot anchor, and a promotion, start after it.
pub async fn stored_commit_version(
    store: &dyn checkpoints::CheckpointStore,
    source_id: &str,
    connector: &str,
) -> anyhow::Result<Option<u64>> {
    let sinks = format!("{source_id}::sink::");
    let mut highest = None;
    for key in store.list_with_prefix(source_id).await? {
        if key != source_id && !key.starts_with(&sinks) {
            continue;
        }
        if let Some(raw) = store.get_raw(&key).await?
            && let Some(v) = checkpoint_commit_version(connector, &raw)
        {
            highest = highest.max(Some(v));
        }
    }
    Ok(highest)
}

#[cfg(test)]
mod commit_version_tests {
    /// Each engine's stream checkpoint gives the commit version it stands
    /// at; anything else gives none.
    #[test]
    fn a_stream_checkpoint_gives_its_commit_version() {
        let my = serde_json::json!({"file": "b.1", "pos": 4, "gtid_set": null,
            "commit_version": 77});
        assert_eq!(
            super::checkpoint_commit_version(
                "mysql",
                my.to_string().as_bytes()
            ),
            Some(77)
        );
        let pg = serde_json::json!({"lsn": "1/10", "tx_id": null});
        assert_eq!(
            super::checkpoint_commit_version(
                "postgresql",
                pg.to_string().as_bytes()
            ),
            Some((1 << 32) | 0x10)
        );
        assert_eq!(super::checkpoint_commit_version("mysql", b"{}"), None);
        assert_eq!(super::checkpoint_commit_version("other", b"{}"), None);
    }

    /// The bound is exclusive: the next version on every engine.
    #[test]
    fn the_bound_is_past_every_delivered_version() {
        let my = serde_json::json!({"file": "b.1", "pos": 4, "gtid_set": null,
            "commit_version": 77});
        assert_eq!(
            super::checkpoint_commit_bound("mysql", my.to_string().as_bytes()),
            Some(78)
        );
        let pg = serde_json::json!({"lsn": "1/10", "tx_id": null});
        assert_eq!(
            super::checkpoint_commit_bound(
                "postgresql",
                pg.to_string().as_bytes()
            ),
            Some(((1 << 32) | 0x10) + 1)
        );
    }

    /// A row that stands at its checkpoint's version (a PostgreSQL
    /// snapshot row at the anchor LSN, the last event of the other
    /// engines) is below the bound on every engine, also at the top of
    /// the range.
    #[test]
    fn a_row_at_its_checkpoint_version_is_below_the_bound() {
        let cases = [
            (
                "postgresql",
                serde_json::json!({"lsn": "1/10", "tx_id": null}),
            ),
            ("postgres", serde_json::json!({"lsn": "0/0", "tx_id": null})),
            (
                "mysql",
                serde_json::json!({"file": "b.1", "pos": 4,
                "gtid_set": null, "commit_version": 5}),
            ),
            (
                "mysql",
                serde_json::json!({"file": "b.1", "pos": 4,
                "gtid_set": null, "commit_version": u64::MAX - 1}),
            ),
        ];
        for (engine, cp) in cases {
            let raw = cp.to_string();
            let row = super::checkpoint_commit_version(engine, raw.as_bytes())
                .expect(engine);
            let bound =
                super::checkpoint_commit_bound(engine, raw.as_bytes()).unwrap();
            assert!(row < bound, "{engine}: row {row} bound {bound}");
        }
    }

    /// The highest version among the source's and its sinks' checkpoints;
    /// another source's is not read.
    #[tokio::test]
    async fn the_stored_version_is_the_highest_of_the_source_and_its_sinks() {
        use checkpoints::CheckpointStore;
        let store = checkpoints::MemCheckpointStore::new().unwrap();
        let cp = |v: u64| {
            serde_json::json!({"file": "b.1", "pos": 4, "gtid_set": null,
                "commit_version": v})
            .to_string()
        };
        store.put_raw("s", cp(50).as_bytes()).await.unwrap();
        store
            .put_raw("s::sink::fast", cp(90).as_bytes())
            .await
            .unwrap();
        store.put_raw("s2", cp(900).as_bytes()).await.unwrap();
        assert_eq!(
            super::stored_commit_version(&store, "s", "mysql")
                .await
                .unwrap(),
            Some(90)
        );
        assert_eq!(
            super::stored_commit_version(&store, "none", "mysql")
                .await
                .unwrap(),
            None
        );
    }
}
