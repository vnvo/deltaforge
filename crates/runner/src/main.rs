// crates/runner/src/main.rs — full replacement

#[cfg(feature = "jemalloc")]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

use anyhow::{Context, Result};
use axum::Router;
use clap::{Parser, Subcommand};
use deltaforge_config::{StorageBackendKind, StorageConfig, load_cfg};
use rest_api::{AppState, SchemaState, SensingState, router_full};
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info};

use runner::storage_secrets;
use runner::{PipelineManager, SchemaApi, SensingApi};

mod version;

#[derive(Parser, Debug)]
#[command(name = "deltaforge")]
#[command(version = version::VERSION)]
#[command(about = "High-performance Change Data Capture Engine")]
struct Args {
    /// Optional subcommand. With none, DeltaForge starts the server.
    #[command(subcommand)]
    command: Option<Command>,
    /// Pipeline config file or directory. Omit to start with no pipelines
    /// (pipelines can be added via REST API).
    #[arg(short, long)]
    config: Option<String>,
    /// REST API listen address (host:port). Loopback by default. An address
    /// that is not loopback needs `--api-token-file` (or `--api-insecure`).
    #[arg(long, default_value = "127.0.0.1:8080")]
    api_addr: String,
    /// Prometheus metrics listen address (host:port). Defaults to all interfaces
    /// on port 9000. The endpoint needs no token unless
    /// `--metrics-require-token` is set - restrict it to loopback or a private
    /// interface (e.g. 127.0.0.1:9000) when the scraper is local, or
    /// firewall / network-policy it otherwise. An invalid or unavailable address
    /// fails startup.
    #[arg(long, default_value = "0.0.0.0:9000")]
    metrics_addr: String,
    /// OTLP endpoint to push metrics and traces to (base URL, for example
    /// http://otel-collector:4318). Off when unset; also enabled by the
    /// standard OTEL_EXPORTER_OTLP_ENDPOINT and per-signal
    /// OTEL_EXPORTER_OTLP_{METRICS,TRACES}_ENDPOINT variables, and tuned by
    /// OTEL_EXPORTER_OTLP_PROTOCOL (http/protobuf or grpc),
    /// OTEL_EXPORTER_OTLP_HEADERS, OTEL_METRIC_EXPORT_INTERVAL,
    /// OTEL_EXPORTER_OTLP_TIMEOUT, OTEL_TRACES_SAMPLER(_ARG),
    /// OTEL_SERVICE_NAME and OTEL_RESOURCE_ATTRIBUTES.
    /// OTEL_{METRICS,TRACES}_EXPORTER=none turns one signal off.
    #[arg(long)]
    otlp_endpoint: Option<String>,
    /// Storage backend: sqlite (default), memory, or postgres
    #[arg(long, global = true, default_value = "sqlite")]
    storage_backend: String,
    /// SQLite database path (sqlite backend only)
    #[arg(long, global = true, default_value = "./data/deltaforge.db")]
    storage_path: String,
    /// Bound of the SQLite store's page cache, in bytes (sqlite backend
    /// only; 16 MiB to 64 GiB). Default: 64 MiB. The cache is process
    /// memory, so host memory pressure does not take it.
    #[arg(long, global = true, env = "DELTAFORGE_STORAGE_CACHE_BYTES")]
    storage_cache_bytes: Option<u64>,
    /// PostgreSQL DSN (postgres backend only). Prefer the environment
    /// variable for a DSN with a password: process arguments are visible to
    /// other users of the host.
    #[arg(
        long,
        global = true,
        env = "DELTAFORGE_STORAGE_DSN",
        hide_env_values = true
    )]
    storage_dsn: Option<String>,
    /// Lease time of the store gate, in seconds (minimum 5), for a store
    /// that uses a lease (PostgreSQL, or SQLite on a network filesystem).
    /// The server renews its lease every fifth of it and stops itself when
    /// it cannot confirm a renewal in time; after a crash, another server
    /// takes over once it has seen no renewal for this time. A shorter
    /// lease gives a faster takeover; a slow store then stops the server
    /// sooner.
    #[arg(
        long,
        env = "DELTAFORGE_GATE_TTL",
        default_value_t = storage::adapters::store_gate::DEFAULT_TTL.as_secs(),
        value_parser = clap::value_parser!(u64).range(5..)
    )]
    gate_ttl: u64,
    /// Standby mode (HA): serve the API at once and wait for the store gate
    /// with no time limit while another server holds it, then take over and
    /// create the configured pipelines. Needs a store that several servers
    /// share (PostgreSQL). Pipelines come only from `--config`: the API
    /// refuses to make, change, delete, pause, resume or stop a pipeline.
    #[arg(long, env = "DELTAFORGE_STANDBY")]
    standby: bool,
    /// Kubernetes, with `--standby`: when this server takes the store gate,
    /// it labels its pod `deltaforge.io/role=active` and removes that label
    /// from the other pods that match this label selector (the pods of the
    /// same deployment), so that a Service can send API calls to the active
    /// server. Needs `DELTAFORGE_POD_NAME` and a service account that may
    /// get, list and patch pods in its namespace.
    #[arg(
        long,
        env = "DELTAFORGE_K8S_LABEL_ACTIVE_POD",
        requires = "standby",
        value_name = "SELECTOR"
    )]
    k8s_label_active_pod: Option<String>,
    /// Byte budget for cached latest schema versions, shared by all pipelines
    /// (primary bound; a conservative estimate of resident memory). A schema
    /// larger than the whole budget is served without being cached.
    #[arg(long, default_value_t = 64 * 1024 * 1024)]
    schema_cache_max_bytes: usize,
    /// Maximum number of cached latest schema versions, shared by all
    /// pipelines (secondary bound, one entry per table).
    #[arg(long, default_value_t = 50_000)]
    schema_cache_max_entries: usize,
    /// Snapshot connections allowed at once across every pipeline of this
    /// process (coordinator, lock, workers, intra-table readers). Snapshots
    /// beyond it queue; each source's own share is
    /// `snapshot.max_snapshot_connections`.
    #[arg(long, default_value_t = sources::snapshot_permits::DEFAULT_MAX_SNAPSHOT_CONNECTIONS)]
    max_snapshot_connections: u32,
    /// MySQL control-plane connections allowed at once across every source
    /// of this process (captures, catalog reads, position queries, health
    /// checks and cancellations; 4 of them are reserved for cancellations).
    /// Each source's own pool is `proofs.control_connections`.
    #[arg(long, default_value_t = sources::mysql::mysql_control::DEFAULT_MAX_CONTROL_CONNECTIONS)]
    max_mysql_control_connections: u32,
    /// Schema Registry requests in flight to one registry at once, across
    /// every Avro sink of every pipeline of this process (1 to 64): the
    /// first registration of many tables runs this many at once.
    #[arg(long, default_value_t = deltaforge_core::encoding::avro::DEFAULT_MAX_REGISTRY_REQUESTS)]
    max_avro_registry_requests: u32,
    /// Recovery admin listener (`deltaforge recover`). Loopback only; use an
    /// SSH tunnel for remote administration.
    #[arg(long, default_value = "127.0.0.1:9091")]
    admin_addr: String,
    /// File holding the admin bearer token (mode 600, at least 32 bytes).
    /// Without it the recovery admin listener does not start.
    #[arg(long)]
    admin_token_file: Option<std::path::PathBuf>,
    /// File with the REST API bearer tokens (mode 600): one per line,
    /// `admin <token>` or `read <token>` (at least 32 bytes). A `read` token
    /// may use GET and HEAD; `/health` and `/ready` need no token. Read
    /// again when it changes.
    #[arg(long, env = "DELTAFORGE_API_TOKEN_FILE")]
    api_token_file: Option<std::path::PathBuf>,
    /// Serve the REST API without a token file on an address that is not
    /// loopback. Anyone who can reach the address can control DeltaForge.
    #[arg(long)]
    api_insecure: bool,
    /// PEM certificate chain of the REST API: the API serves HTTPS.
    #[arg(long, requires = "api_tls_key")]
    api_tls_cert: Option<std::path::PathBuf>,
    /// PEM private key of `--api-tls-cert`.
    #[arg(long, requires = "api_tls_cert")]
    api_tls_key: Option<std::path::PathBuf>,
    /// PEM CA certificates: the REST API requires a client certificate
    /// signed by one of them (mutual TLS), in addition to the token.
    #[arg(long, requires = "api_tls_cert")]
    api_tls_client_ca: Option<std::path::PathBuf>,
    /// PEM certificate chain of the metrics listener: it serves HTTPS.
    #[arg(long, requires = "metrics_tls_key")]
    metrics_tls_cert: Option<std::path::PathBuf>,
    /// PEM private key of `--metrics-tls-cert`.
    #[arg(long, requires = "metrics_tls_cert")]
    metrics_tls_key: Option<std::path::PathBuf>,
    /// The metrics listener requires a bearer token from
    /// `--api-token-file` (either role).
    #[arg(long, requires = "api_token_file")]
    metrics_require_token: bool,
    /// PEM file with CA certificates to trust on every TLS connection that
    /// has no CA setting of its own (sources, state store, sinks, schema
    /// registry, Vault), in addition to the public and system roots. Read
    /// at startup and at every connect.
    #[arg(long, global = true, env = "DELTAFORGE_TLS_CA_FILE")]
    tls_ca_file: Option<String>,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Validate a pipeline config against its live source before deploying.
    ///
    /// Resolves secrets, connects to the source, and runs the source preflight
    /// checks (PostgreSQL: wal_level, replication slot, publication, WAL
    /// retention; MySQL: gtid_mode, binlog_format, InnoDB) plus
    /// local config validation. Exits non-zero if any check fails.
    Preflight {
        /// Pipeline config file or directory.
        config: String,
        /// Emit a JSON report instead of human-readable text.
        #[arg(long)]
        json: bool,
        /// Preflight of a standby server (HA): a replication slot that this
        /// config owns and that is active (the active server reads it) is a
        /// warning, not an error.
        #[arg(long, env = "DELTAFORGE_STANDBY")]
        standby: bool,
    },
    /// Migrate pre-upgrade schema history to explicitly mapped sources.
    ///
    /// Dry run by default: prints the plan and its proof digest and writes
    /// nothing. `--apply --expect-proof <digest>` applies exactly the reviewed
    /// plan while holding the store gate, so the server must be stopped.
    /// Legacy records are never deleted.
    SchemaMigrate {
        /// Mapping file (YAML): explicit tables per source and asserted lineage.
        #[arg(long)]
        mapping: String,
        /// Only mapping entries of this tenant.
        #[arg(long)]
        tenant: Option<String>,
        /// Only mapping entries of this source id.
        #[arg(long)]
        source: Option<String>,
        /// Write the migration (requires --expect-proof).
        #[arg(long, requires = "expect_proof")]
        apply: bool,
        /// Proof digest printed by the dry run being applied.
        #[arg(long)]
        expect_proof: Option<String>,
        /// Take over and finish an unfinished migration (owner id from
        /// `store-gate status` or the failed run). Verify first that the
        /// recorded process is no longer running.
        #[arg(long, requires = "apply")]
        resume_owner: Option<String>,
        /// Emit JSON instead of human-readable text.
        #[arg(long)]
        json: bool,
    },
    /// Administer the retained-state bindings
    /// (`docs/design/retained-state-compatibility.md`).
    StateBinding {
        #[command(subcommand)]
        action: BindingAction,
    },
    /// Inspect or break the store gate that keeps the server and the schema
    /// migration from using the state store at the same time.
    StoreGate {
        #[command(subcommand)]
        action: GateAction,
    },
    /// Administer the immutable-publication contract of a PostgreSQL
    /// database (superuser): status, register, unregister, uninstall.
    PgPublication {
        /// File holding a superuser DSN for the database (never accepted on
        /// the command line).
        #[arg(long)]
        dsn_file: std::path::PathBuf,
        #[command(subcommand)]
        action: PgPublicationAction,
    },
    /// Diagnose, plan and apply recovery operations through the running
    /// server's loopback admin listener (see "Recovery Operations").
    ///
    /// Exit codes: 0 ok; 2 invalid input or authentication; 3 proof
    /// mismatch; 4 pipeline state; 5 recovery pending, diverged or stopped;
    /// 6 transport or server failure (outcome may be unknown).
    Recover {
        /// The admin listener (loopback http only).
        #[arg(long, default_value = "http://127.0.0.1:9091")]
        admin_url: String,
        /// File holding the admin token (mode 600). The token is never
        /// accepted on the command line.
        #[arg(long)]
        admin_token_file: std::path::PathBuf,
        /// Emit the server's JSON instead of text.
        #[arg(long)]
        json: bool,
        #[command(subcommand)]
        action: RecoverAction,
    },
}

#[derive(Subcommand, Debug, Clone)]
enum RecoverAction {
    /// Read-only: state, recovery operation, incidents, next safe action.
    Diagnose {
        /// The pipeline.
        pipeline: String,
    },
    /// Read-only: the canonical plan of an operation, ending with its proof.
    Plan {
        /// The operation (for example `resnapshot`).
        operation: String,
        #[arg(long)]
        pipeline: String,
        /// The incident the operation answers.
        #[arg(long)]
        incident: Option<String>,
        /// Operation arguments, `key=value`.
        #[arg(long = "arg")]
        args: Vec<String>,
    },
    /// Apply exactly the reviewed plan. Never retried automatically.
    Apply {
        operation: String,
        #[arg(long)]
        pipeline: String,
        #[arg(long)]
        incident: Option<String>,
        #[arg(long = "arg")]
        args: Vec<String>,
        /// The proof printed by `recover plan`.
        #[arg(long)]
        expect_proof: String,
        /// Who applies it (recorded, not verified).
        #[arg(long)]
        actor: String,
        /// Why (recorded in the audit).
        #[arg(long)]
        reason: String,
    },
}

#[derive(Subcommand, Debug)]
enum PgPublicationAction {
    /// Publications, owners, registrations and the state of enforcement.
    Status,
    /// Register publications: makes publication DDL governance database-wide
    /// (shown before anything changes; requires --confirm).
    Register {
        #[arg(long = "publication", required = true)]
        publications: Vec<String>,
        /// Confirm the database-wide impact shown.
        #[arg(long)]
        confirm: bool,
    },
    /// Remove registrations (each publication back to its previous owner).
    /// Stop every source using them first.
    Unregister {
        #[arg(long = "publication", required = true)]
        publications: Vec<String>,
    },
    /// Remove enforcement; refused while any publication is registered.
    Uninstall,
}

#[derive(Subcommand, Debug)]
enum BindingAction {
    /// Bind the retained state of one source written before bindings
    /// existed, to the spec that wrote it. Dry run by default: lists the
    /// state found, what was verified against the spec and what is adopted
    /// on the operator's statement, and prints the proof digest.
    /// `--apply --expect-proof <digest>` writes the binding only if the
    /// store still produces that proof, holding the store gate (stop the
    /// server first).
    Adopt {
        /// The pipeline spec file (one pipeline).
        #[arg(long)]
        spec: String,
        /// Write the binding (requires --expect-proof).
        #[arg(long, requires = "expect_proof")]
        apply: bool,
        /// Proof digest printed by the dry run being applied.
        #[arg(long)]
        expect_proof: Option<String>,
        /// Who applies it (recorded in the audit, not verified).
        #[arg(long, default_value = "operator")]
        actor: String,
        /// Emit JSON instead of human-readable text.
        #[arg(long)]
        json: bool,
    },
}

#[derive(Subcommand, Debug)]
enum GateAction {
    /// Show who holds the store gate.
    Status {
        #[arg(long)]
        json: bool,
    },
    /// Release a server's gate left behind by a process that is no longer
    /// running. Verify first that the recorded owner (host/pid) is not alive.
    /// A migration's gate cannot be broken: finish it with
    /// `schema-migrate ... --resume-owner`.
    Break {
        /// The owner id shown by `store-gate status`.
        #[arg(long)]
        owner: String,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    // The process CA file, before any TLS connection.
    if let Some(ca) = &args.tls_ca_file {
        df_tls::set_default_ca_file(ca).map_err(|e| anyhow::anyhow!(e))?;
    }
    // The process-wide snapshot connection cap, before any pipeline starts.
    sources::snapshot_permits::configure(args.max_snapshot_connections)
        .map_err(|e| anyhow::anyhow!(e))?;
    // The process-wide MySQL control-plane budget, likewise.
    sources::mysql::mysql_control::configure(
        args.max_mysql_control_connections,
    )
    .map_err(|e| anyhow::anyhow!(e))?;
    // The process-wide Schema Registry request limit, before any encoder.
    deltaforge_core::encoding::avro::configure_registry_requests(
        args.max_avro_registry_requests,
    )
    .map_err(|e| anyhow::anyhow!(e))?;

    // One-shot subcommands run before server/observability boot (no port binds).
    if let Some(Command::Recover {
        admin_url,
        admin_token_file,
        json,
        action,
    }) = &args.command
    {
        use runner::recover_cli::{Action, Client, run};
        let client = match Client::new(admin_url, admin_token_file) {
            Ok(c) => c,
            Err(e) => {
                eprintln!("{}", e.message);
                std::process::exit(e.code);
            }
        };
        let action = match action.clone() {
            RecoverAction::Diagnose { pipeline } => {
                Action::Diagnose { pipeline }
            }
            RecoverAction::Plan {
                operation,
                pipeline,
                incident,
                args,
            } => Action::Plan {
                operation,
                pipeline,
                incident,
                args,
            },
            RecoverAction::Apply {
                operation,
                pipeline,
                incident,
                args,
                expect_proof,
                actor,
                reason,
            } => Action::Apply {
                operation,
                pipeline,
                incident,
                args,
                expect_proof,
                actor,
                reason,
            },
        };
        let code = run(
            &client,
            action,
            *json,
            &mut std::io::stdout(),
            &mut std::io::stderr(),
        )
        .await;
        std::process::exit(code);
    }
    if let Some(Command::Preflight {
        config,
        json,
        standby,
    }) = &args.command
    {
        // Use the deployment's own storage backend so slot-ownership checks see
        // the same durable owner records startup uses.
        let storage_cfg = storage_config_from(&args);
        let backend = build_storage_backend(&storage_cfg)
            .await
            .context("initialise storage backend for preflight")?;
        let chkpt: Arc<dyn checkpoints::CheckpointStore> =
            Arc::new(storage::BackendCheckpointStore::new(backend));
        let options = runner::preflight::Options { standby: *standby };
        return runner::preflight::run(config, *json, chkpt, options).await;
    }
    if let Some(Command::SchemaMigrate {
        mapping,
        tenant,
        source,
        apply,
        expect_proof,
        resume_owner,
        json,
    }) = &args.command
    {
        let backend = build_storage_backend(&storage_config_from(&args))
            .await
            .context("initialise storage backend for schema-migrate")?;
        let migrate = runner::schema_migrate::MigrateArgs {
            mapping: mapping.clone(),
            tenant: tenant.clone(),
            source: source.clone(),
            apply: *apply,
            expect_proof: expect_proof.clone(),
            resume_owner: resume_owner.clone(),
            json: *json,
        };
        return runner::schema_migrate::run(migrate, backend).await;
    }
    if let Some(Command::PgPublication { dsn_file, action }) = &args.command {
        let dsn = std::fs::read_to_string(dsn_file)
            .with_context(|| format!("read {}", dsn_file.display()))?;
        return runner::pg_publication_cli::run(
            dsn.trim(),
            match action {
                PgPublicationAction::Status => {
                    runner::pg_publication_cli::Action::Status
                }
                PgPublicationAction::Register {
                    publications,
                    confirm,
                } => runner::pg_publication_cli::Action::Register {
                    publications: publications.clone(),
                    confirm: *confirm,
                },
                PgPublicationAction::Unregister { publications } => {
                    runner::pg_publication_cli::Action::Unregister {
                        publications: publications.clone(),
                    }
                }
                PgPublicationAction::Uninstall => {
                    runner::pg_publication_cli::Action::Uninstall
                }
            },
        )
        .await;
    }
    if let Some(Command::StateBinding {
        action:
            BindingAction::Adopt {
                spec,
                apply,
                expect_proof,
                actor,
                json,
            },
    }) = &args.command
    {
        let backend = build_storage_backend(&storage_config_from(&args))
            .await
            .context("initialise storage backend for state-binding")?;
        let spec = deltaforge_config::load_from_path(spec)
            .with_context(|| format!("load the pipeline spec {spec}"))?;
        let external = runner::state_binding::LiveExternalState;
        let plan = if *apply {
            let expected = expect_proof
                .as_deref()
                .context("--apply requires --expect-proof <digest>")?;
            runner::state_binding::adopt_apply(
                &backend, &external, &spec, expected, actor,
            )
            .await?
        } else {
            runner::state_binding::adopt_plan(&backend, &external, &spec)
                .await?
        };
        if *json {
            println!("{}", serde_json::to_string_pretty(&plan)?);
        } else {
            println!("Source id: {}", plan.source_id);
            println!("Retained state found:");
            for (kind, key) in &plan.found {
                println!("  {kind}: {key}");
            }
            println!("Verified against the spec:");
            for v in &plan.verified {
                println!("  {v}");
            }
            println!("Adopted on the operator's statement:");
            for u in &plan.unverified {
                println!("  {u}");
            }
            println!(
                "Binding:\n{}",
                serde_json::to_string_pretty(&plan.binding)?
            );
            println!("Proof: {}", plan.proof);
            if *apply {
                println!("Applied: the binding was written and audited.");
            } else {
                println!(
                    "\nDry run: nothing was written. To apply exactly this \
                     (stop the DeltaForge server first):\n  deltaforge \
                     state-binding adopt --spec <file> --apply --expect-proof {}",
                    plan.proof
                );
            }
        }
        return Ok(());
    }
    if let Some(Command::StoreGate { action }) = &args.command {
        let backend = build_storage_backend(&storage_config_from(&args))
            .await
            .context("initialise storage backend for store-gate")?;
        return match action {
            GateAction::Status { json } => {
                runner::schema_migrate::gate_status(backend, *json).await
            }
            GateAction::Break { owner } => {
                runner::schema_migrate::gate_break(backend, owner).await
            }
        };
    }

    // Register SIGTERM/SIGINT handling first, before the store gate can be
    // acquired: from here on a signal no longer kills the process but cancels
    // `shutdown`, which startup and serving both honour, so every signal after
    // acquisition reaches the quiesce-and-release path.
    let shutdown = CancellationToken::new();
    install_shutdown_signals(shutdown.clone())?;

    eprintln!("{}", version::startup_banner());

    // Parse listen addresses up front so an invalid value fails startup clearly.
    let metrics_addr = parse_listen_addr("metrics-addr", &args.metrics_addr)?;
    let env = |k: &str| std::env::var(k).ok();
    let otlp = o11y::otlp::Config::resolve(
        o11y::otlp::Signal::Metrics,
        args.otlp_endpoint.as_deref(),
        env,
        version::GIT_VERSION,
    )
    .map_err(|e| anyhow::anyhow!("OTLP export: {e}"))?;
    let traces = {
        let traces_err = |e| anyhow::anyhow!("OTLP trace export: {e}");
        let otlp = o11y::otlp::Config::resolve(
            o11y::otlp::Signal::Traces,
            args.otlp_endpoint.as_deref(),
            env,
            version::GIT_VERSION,
        )
        .map_err(traces_err)?;
        let ratio = o11y::otlp::trace::batch_ratio(env).map_err(traces_err)?;
        let queue = o11y::otlp::trace::queue_len(env).map_err(traces_err)?;
        let slow =
            o11y::otlp::trace::slow_threshold(env).map_err(traces_err)?;
        otlp.zip(ratio)
            .map(|(otlp, batch_ratio)| o11y::TracesConfig {
                otlp,
                batch_ratio,
                queue,
                slow,
            })
    };

    let cfg = o11y::O11yConfig {
        logging: o11y::logging::Config {
            level: std::env::var("RUST_LOG").ok(),
            json: false,
            with_targets: false,
        },
        metrics: o11y::df_metrics::Config {
            enable: true,
            // The runner serves the metrics listener (TLS, token).
            http_listener: None,
            otlp,
        },
        traces,
        install_panic_hook: true,
    };
    // Fail startup if observability init fails (e.g. the metrics port is taken).
    o11y::init_all(&cfg)
        .map_err(|e| anyhow::anyhow!("initialize observability: {e}"))?;
    o11y::df_metrics::set_build_info(
        version::GIT_VERSION,
        version::GIT_HASH,
        version::BUILD_DATE,
    );
    let listeners = Listeners::plan(&args, metrics_addr)?;
    listeners.serve_metrics()?;

    let pipeline_specs = match &args.config {
        Some(path) => {
            load_pipeline_cfgs(path).context("load pipeline specs")?
        }
        None => vec![],
    };

    // ── Build storage backend ─────────────────────────────────────────────────
    let storage_cfg = storage_config_from(&args);

    let backend = build_storage_backend(&storage_cfg)
        .await
        .context("initialise storage backend")?;

    info!(backend = %args.storage_backend, "storage backend ready");

    // ── Store gate ────────────────────────────────────────────────────────────
    // Held from before any schema access until every pipeline has stopped, so
    // the schema migration can never write while this server runs. After a
    // crash the next start takes it over without an operator: at once on a
    // local SQLite store, after the lease time otherwise.
    // A standby serves the API while it waits (a liveness probe passes);
    // a store it cannot share is refused before anything else.
    let early_api = match args.standby {
        true => {
            if let storage::GateLiveness::Lock(path) = backend.gate_liveness() {
                anyhow::bail!(
                    "--standby needs a state store that several servers \
                     share (PostgreSQL): this SQLite store is on a local \
                     disk, and its lock file {} keeps it to one host",
                    path.display()
                );
            }
            Some(EarlyApi::start(&listeners, &shutdown).await?)
        }
        false => None,
    };
    // Built before the wait, so a wrong setting stops the server at once.
    let pod_labeler = match &args.k8s_label_active_pod {
        Some(peers) => {
            let pod = std::env::var("DELTAFORGE_POD_NAME").context(
                "--k8s-label-active-pod needs DELTAFORGE_POD_NAME (the \
                 name of this pod, from the downward API)",
            )?;
            let labeler =
                runner::k8s_role::PodLabeler::in_cluster(pod, peers.clone())
                    .context("--k8s-label-active-pod")?;
            // A pod restarted after a crash keeps the label of its earlier
            // process; this server holds no gate yet.
            if let Err(e) = labeler.clear_own().await {
                tracing::warn!(
                    error = %format!("{e:#}"),
                    "kubernetes: cannot remove the active label of this pod"
                );
            }
            Some(labeler)
        }
        None => None,
    };
    hold_startup_for_test("before-gate", &shutdown).await;
    if shutdown.is_cancelled() {
        info!("shutdown requested before startup; exiting");
        return match early_api {
            Some(early) => api_ended(early.task.await),
            None => Ok(()),
        };
    }
    let gate_options = storage::adapters::store_gate::GateOptions::with_ttl(
        std::time::Duration::from_secs(args.gate_ttl),
    );
    let mut gate = match &early_api {
        None => storage::adapters::store_gate::acquire_with(
            &backend,
            storage::adapters::store_gate::GateRole::Server,
            &gate_options,
        )
        .await
        .context("acquire the store gate")?,
        Some(early) => {
            metrics::gauge!("deltaforge_standby").set(1.0);
            // 0 while it waits, 1 after it takes the gate over from another
            // server: summed over the servers, it counts the takeovers.
            metrics::counter!("deltaforge_standby_takeovers_total").absolute(0);
            info!("standby: waiting for the store gate");
            let saw_holder = std::sync::atomic::AtomicBool::new(false);
            let on_holder =
                |h: Option<&storage::adapters::store_gate::GateHolder>| {
                    if h.is_some() {
                        saw_holder
                            .store(true, std::sync::atomic::Ordering::Relaxed);
                    }
                    early.standby.set_holder(h.map(|h| {
                        rest_api::standby::Holder {
                            host: h.hostname.clone(),
                            pid: h.pid,
                            epoch: h.epoch,
                            since_ms: h.acquired_at_ms,
                        }
                    }))
                };
            let acquired = storage::adapters::store_gate::acquire_standby(
                &backend,
                storage::adapters::store_gate::GateRole::Server,
                &gate_options,
                storage::adapters::store_gate::StandbyWait {
                    on_holder: &on_holder,
                    stop: std::pin::pin!(shutdown.cancelled()),
                },
            )
            .await
            .context("acquire the store gate")?;
            match acquired {
                Some(gate) => {
                    metrics::gauge!("deltaforge_standby").set(0.0);
                    if saw_holder.load(std::sync::atomic::Ordering::Relaxed) {
                        metrics::counter!("deltaforge_standby_takeovers_total")
                            .increment(1);
                        info!("standby: took the store gate over");
                    }
                    gate
                }
                None => {
                    info!("shutdown requested while standby; exiting");
                    let early = early_api.expect("standby");
                    return api_ended(early.task.await);
                }
            }
        }
    };
    gate.keep_alive(runner::store_gate_lost);
    info!(holder = %gate.holder(), "store gate acquired");
    if let Some(labeler) = pod_labeler {
        labeler.spawn(shutdown.clone());
    }

    let mut manager_slot = None;
    let served = serve(
        &args,
        &listeners,
        early_api,
        backend,
        pipeline_specs,
        &mut manager_slot,
        &shutdown,
    )
    .await;

    // Quiesce every pipeline (and with it every registry writer) before the
    // gate is released, on a clean shutdown and on a startup failure alike.
    if let Some(manager) = manager_slot {
        info!("stopping pipelines");
        manager.shutdown_all().await;
    }
    // Final OTLP export of what the stopped pipelines recorded (no-op when
    // export is off); it blocks for at most the export timeout.
    let _ = tokio::task::spawn_blocking(|| {
        o11y::otlp::trace::shutdown();
        o11y::otlp::shutdown();
    })
    .await;
    let released = gate.release().await;
    // A startup/serve failure is the primary error; report it over a failed release.
    if let Err(e) = served {
        if let Err(r) = released {
            tracing::error!(error = %r, "release the store gate");
        }
        return Err(e);
    }
    released.context("release the store gate")?;
    info!("store gate released");
    Ok(())
}

async fn serve(
    args: &Args,
    listeners: &Listeners,
    early_api: Option<EarlyApi>,
    backend: storage::ArcStorageBackend,
    pipeline_specs: Vec<deltaforge_config::PipelineSpec>,
    manager_slot: &mut Option<Arc<PipelineManager>>,
    shutdown: &CancellationToken,
) -> Result<()> {
    // Startup steps are never abandoned half-way (a dropped pipeline start
    // could leave tasks the manager does not track); a shutdown requested
    // meanwhile is honoured between steps.
    // Summary lines, before manager.create() consumes the specs.
    let pipeline_specs_summary: Vec<String> =
        pipeline_specs.iter().map(format_pipeline_summary).collect();
    let stop_requested = || {
        let requested = shutdown.is_cancelled();
        if requested {
            info!("shutdown requested during startup");
        }
        requested
    };
    // ── Build pipeline manager ────────────────────────────────────────────────
    let registry_config = storage::adapters::RegistryConfig {
        cache_max_bytes: args.schema_cache_max_bytes,
        cache_max_entries: args.schema_cache_max_entries,
        ..storage::adapters::RegistryConfig::default()
    };
    info!(
        cache_max_bytes = registry_config.cache_max_bytes,
        cache_max_entries = registry_config.cache_max_entries,
        "schema registry cache budget"
    );
    let manager = Arc::new(
        PipelineManager::with_backend_and_registry_config(
            backend,
            registry_config,
        )
        .await
        .context("build pipeline manager")?,
    );
    *manager_slot = Some(manager.clone());
    // The recovery admin listener: loopback only, a token always.
    let admin = match &args.admin_token_file {
        Some(path) => {
            let addr = runner::recovery::admin_addr(&args.admin_addr)?;
            let token = runner::recovery::load_admin_token(path)?;
            let listener = TcpListener::bind(addr)
                .await
                .with_context(|| format!("bind --admin-addr {addr}"))?;
            info!(%addr, "recovery admin listening");
            Some((listener, token))
        }
        None => {
            info!("recovery admin listener disabled (no --admin-token-file)");
            None
        }
    };
    let schema_api = Arc::new(SchemaApi::new(manager.clone()));
    let sensing_api = Arc::new(SensingApi::new(manager.clone()));

    // ── HTTP server ───────────────────────────────────────────────────────────
    let app: Router = router_full(
        AppState {
            controller: manager.clone(),
        },
        SchemaState {
            controller: schema_api,
        },
        SensingState {
            controller: sensing_api,
        },
    );

    if let Some((listener, token)) = admin {
        let admin_app =
            rest_api::recovery::router(rest_api::recovery::RecoveryState {
                controller: Arc::new(
                    runner::recovery::RecoveryService::new(manager.clone())
                        .with_operation(Arc::new(
                            runner::recovery_resnapshot::Resnapshot,
                        ))
                        .with_operation(Arc::new(
                            runner::recovery_adopt_timeline::AdoptTimeline::default(),
                        ))
                        .with_operation(Arc::new(
                            runner::recovery_publication::PublicationMaintenance,
                        )),
                ),
                token,
            });
        let stop = shutdown.clone();
        tokio::spawn(async move {
            if let Err(e) = axum::serve(
                listener,
                admin_app.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .with_graceful_shutdown(stop.cancelled_owned())
            .await
            {
                tracing::error!(error = %e, "recovery admin listener stopped");
            }
        });
    }

    // ── API listener, before the configured pipelines are created ────────────
    // A pipeline start can wait a long time (a sink that cannot reach its
    // broker retries); the API must answer meanwhile, so a liveness probe on
    // `/health` passes. `/ready` stays 503 until every configured pipeline
    // is created.
    // The config file's pipelines, then the pipelines saved through the
    // API, each in its saved run state.
    let plan = manager
        .startup_plan(pipeline_specs)
        .await
        .context("read the saved pipelines")?;
    let startup = rest_api::startup::Startup::new(
        plan.iter().map(|r| r.spec.metadata.name.clone()).collect(),
    );
    let app = rest_api::startup::hold_ready_until_started(app, startup.clone());
    // A standby's API already serves; it switches to the full router.
    let early = match early_api {
        Some(early) => {
            early.standby.activate(app);
            early
        }
        None => EarlyApi::bind(listeners, shutdown, Some(app)).await?,
    };
    let EarlyApi {
        task: api,
        _stop_on_drop: _stop_api_on_return,
        ..
    } = early;

    // A shutdown stops the API too (a child token); wait for it to drain.
    hold_startup_for_test("after-gate", shutdown).await;
    if stop_requested() {
        return api_ended(api.await);
    }

    for r in plan {
        let name = r.spec.metadata.name.clone();
        // Never abandoned half-way (see above), so not raced against the
        // API task; an API failure is reported when the task is awaited.
        manager.restore(r).await?;
        startup.created(&name);
        if stop_requested() {
            return api_ended(api.await);
        }
    }

    version::print_runtime_info(
        &listeners.api_url(),
        &listeners.metrics_url(),
        &args.storage_backend,
        pipeline_specs_summary.len(),
    );
    for summary in &pipeline_specs_summary {
        eprintln!("{summary}");
    }
    if pipeline_specs_summary.is_empty() {
        eprintln!(
            "  Use REST API to add pipelines: POST {}/pipelines",
            listeners.api_url()
        );
    }
    eprintln!();

    api_ended(api.await)
}

/// The API listener, serving a [`rest_api::standby::Standby`] router: standby
/// answers until the full router is activated. Dropping it stops the API
/// (for a startup that fails).
struct EarlyApi {
    standby: rest_api::standby::Standby,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
    _stop_on_drop: tokio_util::sync::DropGuard,
}

impl EarlyApi {
    /// Bind the API address and serve standby answers (`--standby`).
    async fn start(
        listeners: &Listeners,
        shutdown: &CancellationToken,
    ) -> Result<Self> {
        let api = Self::bind(listeners, shutdown, None).await?;
        info!("standby: the API serves standby answers until a takeover");
        Ok(api)
    }

    /// Bind the API address and serve `app` (standby answers until one is
    /// activated, when `None`); a shutdown stops the API too.
    async fn bind(
        listeners: &Listeners,
        shutdown: &CancellationToken,
        app: Option<Router>,
    ) -> Result<Self> {
        let standby = rest_api::standby::Standby::new();
        if let Some(app) = app {
            standby.activate(app);
        }
        // `/metrics` is served only on the metrics listener.
        let app = match &listeners.api_auth {
            Some(auth) => {
                rest_api::auth::protect(standby.router(), auth.clone())
            }
            None => standby.router(),
        };
        let addr = listeners.api_addr;
        let listener = TcpListener::bind(addr)
            .await
            .with_context(|| format!("bind --api-addr {addr}"))?;
        info!(%addr, tls = listeners.api_tls.is_some(), "api listening");
        let api_stop = shutdown.child_token();
        let stop_on_drop = api_stop.clone().drop_guard();
        // Connection info lets audited operator actions (incident
        // acknowledgement) record the peer address as their origin.
        let task = tokio::spawn(rest_api::listener::serve(
            listener,
            app,
            listeners.api_tls.clone(),
            api_stop,
        ));
        Ok(Self {
            standby,
            task,
            _stop_on_drop: stop_on_drop,
        })
    }
}

/// The result of the API server task.
fn api_ended(
    served: Result<std::io::Result<()>, tokio::task::JoinError>,
) -> Result<()> {
    served
        .context("the API server task")?
        .context("serve the API")?;
    info!("api server stopped");
    Ok(())
}

/// Test hook: with `DELTAFORGE_TEST_HOLD_STARTUP=<point>`, startup waits at
/// `point` (`before-gate`: signal handling installed, gate not yet acquired;
/// `after-gate`: gate held, pipeline manager built, API serving, no pipeline
/// created) until a shutdown is requested, so a test can signal the process
/// at that exact point.
async fn hold_startup_for_test(point: &str, shutdown: &CancellationToken) {
    if std::env::var("DELTAFORGE_TEST_HOLD_STARTUP")
        .ok()
        .as_deref()
        != Some(point)
    {
        return;
    }
    eprintln!("DELTAFORGE_TEST_HOLD_STARTUP: holding at {point}");
    tokio::select! {
        _ = shutdown.cancelled() => {}
        _ = tokio::time::sleep(std::time::Duration::from_secs(120)) => {}
    }
}

/// Register SIGTERM and SIGINT handlers now (registration is synchronous, so
/// a signal arriving at any later point is caught) and cancel `shutdown` on
/// the first one.
fn install_shutdown_signals(shutdown: CancellationToken) -> Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = signal(SignalKind::terminate())
            .context("install the SIGTERM handler")?;
        let mut int = signal(SignalKind::interrupt())
            .context("install the SIGINT handler")?;
        tokio::spawn(async move {
            tokio::select! {
                _ = term.recv() => {}
                _ = int.recv() => {}
            }
            info!("shutdown signal received");
            shutdown.cancel();
        });
    }
    #[cfg(not(unix))]
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        info!("shutdown signal received");
        shutdown.cancel();
    });
    Ok(())
}

/// Parse a `host:port` listen address, failing with a clear message on bad input.
/// The API and metrics listeners: addresses, tokens and TLS, checked
/// before the store gate is acquired.
struct Listeners {
    api_addr: SocketAddr,
    metrics_addr: SocketAddr,
    api_auth: Option<rest_api::auth::ApiAuth>,
    api_tls: Option<Arc<rest_api::listener::ServerTls>>,
    metrics_auth: Option<rest_api::auth::ApiAuth>,
    metrics_tls: Option<Arc<rest_api::listener::ServerTls>>,
}

impl Listeners {
    fn plan(args: &Args, metrics_addr: SocketAddr) -> Result<Self> {
        let api_addr = parse_listen_addr("api-addr", &args.api_addr)?;
        let api_auth = match &args.api_token_file {
            Some(path) => Some(
                rest_api::auth::ApiAuth::from_file(path.clone())
                    .map_err(|e| anyhow::anyhow!("{e}"))?,
            ),
            None => None,
        };
        if api_auth.is_none() && !api_addr.ip().is_loopback() {
            if !args.api_insecure {
                anyhow::bail!(
                    "--api-addr {api_addr} is not a loopback address and no \
                     --api-token-file is set: anyone who can reach it could \
                     control DeltaForge. Set --api-token-file, bind a loopback \
                     address, or accept the risk with --api-insecure"
                );
            }
            tracing::warn!(
                %api_addr,
                "the REST API accepts requests without a token (--api-insecure)"
            );
        }
        metrics::gauge!("deltaforge_api_insecure").set(
            if api_auth.is_none() && !api_addr.ip().is_loopback() {
                1.0
            } else {
                0.0
            },
        );
        let tls =
            |what: &'static str,
             cert: &Option<std::path::PathBuf>,
             key: &Option<std::path::PathBuf>,
             ca: &Option<std::path::PathBuf>|
             -> Result<Option<Arc<rest_api::listener::ServerTls>>> {
                let (Some(cert), Some(key)) = (cert, key) else {
                    return Ok(None);
                };
                let files = rest_api::listener::ServerTlsFiles {
                    cert_file: cert.clone(),
                    key_file: key.clone(),
                    client_ca_file: ca.clone(),
                };
                Ok(Some(Arc::new(
                    rest_api::listener::ServerTls::load(what, files)
                        .map_err(|e| anyhow::anyhow!("{e}"))?,
                )))
            };
        Ok(Self {
            api_addr,
            metrics_addr,
            api_tls: tls(
                "API TLS",
                &args.api_tls_cert,
                &args.api_tls_key,
                &args.api_tls_client_ca,
            )?,
            metrics_tls: tls(
                "metrics TLS",
                &args.metrics_tls_cert,
                &args.metrics_tls_key,
                &None,
            )?,
            metrics_auth: if args.metrics_require_token {
                api_auth.clone()
            } else {
                None
            },
            api_auth,
        })
    }

    fn api_url(&self) -> String {
        let scheme = if self.api_tls.is_some() {
            "https"
        } else {
            "http"
        };
        format!("{scheme}://{}", self.api_addr)
    }

    fn metrics_url(&self) -> String {
        let scheme = if self.metrics_tls.is_some() {
            "https"
        } else {
            "http"
        };
        format!("{scheme}://{}/metrics", self.metrics_addr)
    }

    /// Bind the metrics listener now (an unavailable address fails startup)
    /// and serve it for the life of the process.
    fn serve_metrics(&self) -> Result<()> {
        let std_listener =
            o11y::df_metrics::bind_metrics_listener(self.metrics_addr)
                .with_context(|| {
                    format!(
                        "metrics listener cannot bind to {}; check the \
                         configured metrics address and that the port is free",
                        self.metrics_addr
                    )
                })?;
        let listener =
            TcpListener::from_std(std_listener).context("metrics listener")?;
        let router = o11y::df_metrics::router_with_metrics();
        let router = match &self.metrics_auth {
            Some(auth) => rest_api::auth::protect(router, auth.clone()),
            None => router,
        };
        let tls = self.metrics_tls.clone();
        info!(addr = %self.metrics_addr, tls = tls.is_some(), "metrics listener bound");
        tokio::spawn(async move {
            // Never cancelled: metrics stay up through a shutdown.
            let forever = CancellationToken::new();
            if let Err(e) =
                rest_api::listener::serve(listener, router, tls, forever).await
            {
                tracing::error!(error = %e, "metrics server exited");
            }
        });
        Ok(())
    }
}

fn parse_listen_addr(flag: &str, value: &str) -> Result<SocketAddr> {
    value.parse().with_context(|| {
        format!(
            "invalid --{flag} '{value}' (expected host:port, e.g. 127.0.0.1:9000)"
        )
    })
}

fn storage_config_from(args: &Args) -> StorageConfig {
    StorageConfig {
        backend: match args.storage_backend.as_str() {
            "memory" => StorageBackendKind::Memory,
            "postgres" => StorageBackendKind::Postgres,
            _ => StorageBackendKind::Sqlite,
        },
        path: args.storage_path.clone(),
        cache_bytes: args.storage_cache_bytes,
        dsn: args.storage_dsn.clone(),
        ..Default::default()
    }
}

async fn build_storage_backend(
    cfg: &StorageConfig,
) -> Result<storage::ArcStorageBackend> {
    match cfg.backend {
        StorageBackendKind::Memory => {
            info!("using in-memory storage backend (ephemeral)");
            Ok(Arc::new(storage::MemoryStorageBackend::new())
                as storage::ArcStorageBackend)
        }
        StorageBackendKind::Sqlite => {
            if let Some(parent) = std::path::Path::new(&cfg.path).parent() {
                std::fs::create_dir_all(parent)
                    .context("create storage directory")?;
            }
            info!(path = %cfg.path, "using SQLite storage backend");
            let mut opts = storage::SqliteOptions::default();
            if let Some(bytes) = cfg.cache_bytes {
                opts.cache_bytes = bytes;
            }
            let cache_bytes = opts.cache_bytes;
            let be = storage::SqliteStorageBackend::open_with(&cfg.path, opts);
            if be.is_ok() {
                runner::store_pressure::spawn(cache_bytes);
            }
            be.map(|b| b as storage::ArcStorageBackend)
                .context("open SQLite storage backend")
        }
        StorageBackendKind::Postgres => {
            // Resolve credentials (inline dsn | dsn_secret | base + credential refs)
            // through the bootstrap resolver and fail closed BEFORE opening the backend.
            let dsn = storage_secrets::resolve_storage_dsn(cfg)
                .await
                .context("resolve storage credentials")?
                .context(
                    "storage postgres backend requires a dsn, dsn_secret, or \
                     base dsn + credentials",
                )?;
            info!("using PostgreSQL storage backend");
            storage::PostgresStorageBackend::connect(&dsn)
                .await
                .map(|b| b as storage::ArcStorageBackend)
                .context("connect PostgreSQL storage backend")
        }
    }
}

fn load_pipeline_cfgs(
    path: &str,
) -> Result<Vec<deltaforge_config::PipelineSpec>> {
    let specs = load_cfg(path)?;
    info!(specs_found = specs.len(), "pipeline specs loaded");
    debug!(pipeline_specs = ?specs, "pipeline spec");
    Ok(specs)
}

fn format_pipeline_summary(ps: &deltaforge_config::PipelineSpec) -> String {
    use deltaforge_config::{ProcessorCfg, SourceCfg};

    let name = &ps.metadata.name;

    let source_type = match &ps.spec.source {
        SourceCfg::Mysql(_) => "mysql",
        SourceCfg::Mariadb(_) => "mariadb",
        SourceCfg::Postgres(_) => "postgres",
        SourceCfg::Mongodb(_) => "mongodb",
    };
    let source_id = ps.spec.source.source_id();

    let processors: Vec<&str> = ps
        .spec
        .processors
        .iter()
        .map(|p| match p {
            ProcessorCfg::Javascript { id, .. } => id.as_str(),
            ProcessorCfg::Outbox { .. } => "outbox",
            ProcessorCfg::Flatten { .. } => "flatten",
            ProcessorCfg::Filter { .. } => "filter",
            ProcessorCfg::Transaction { .. } => "transaction",
            ProcessorCfg::Wasm { id, .. } => id.as_str(),
        })
        .collect();

    let sinks: Vec<String> = ps
        .spec
        .sinks
        .iter()
        .map(|s| {
            let kind = match s {
                deltaforge_config::SinkCfg::Kafka(_) => "kafka",
                deltaforge_config::SinkCfg::Redis(_) => "redis",
                deltaforge_config::SinkCfg::Nats(_) => "nats",
                deltaforge_config::SinkCfg::Http(_) => "http",
                deltaforge_config::SinkCfg::S3(_) => "s3",
                deltaforge_config::SinkCfg::ClickHouse(_) => "clickhouse",
                deltaforge_config::SinkCfg::Elasticsearch(_) => "elasticsearch",
                deltaforge_config::SinkCfg::Postgres(_) => "postgres",
                deltaforge_config::SinkCfg::Mysql(_) => "mysql",
                deltaforge_config::SinkCfg::Sqs(_) => "sqs",
                deltaforge_config::SinkCfg::Sns(_) => "sns",
                deltaforge_config::SinkCfg::Kinesis(_) => "kinesis",
                deltaforge_config::SinkCfg::Pubsub(_) => "pubsub",
            };
            format!("{kind}:{}", s.sink_id())
        })
        .collect();

    let procs_str = if processors.is_empty() {
        "none".to_string()
    } else {
        processors.join(", ")
    };

    format!(
        "  [{name}]  {source_type}:{source_id} -> [{procs_str}] -> {sinks}",
        sinks = sinks.join(", "),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_listen_addr_accepts_valid_and_rejects_invalid() {
        assert!(parse_listen_addr("metrics-addr", "127.0.0.1:9000").is_ok());
        assert!(parse_listen_addr("metrics-addr", "0.0.0.0:9000").is_ok());
        assert!(parse_listen_addr("metrics-addr", "[::1]:9000").is_ok());
        // missing port
        assert!(parse_listen_addr("metrics-addr", "127.0.0.1").is_err());
        // not an address
        assert!(parse_listen_addr("metrics-addr", "nonsense").is_err());
        // empty
        assert!(parse_listen_addr("metrics-addr", "").is_err());
    }
}
