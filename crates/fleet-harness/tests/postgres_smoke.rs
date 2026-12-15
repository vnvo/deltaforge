//! End-to-end smoke test of the fleet harness on a PostgreSQL topology at
//! toy scale: a real PostgreSQL 17 (the source, with `wal_level=logical`,
//! and the DeltaForge state store in another database), a real Kafka, and
//! a DeltaForge pipeline manager served in-process behind its real REST API.
//! It proves the harness's PostgreSQL path, not any capacity: the fixture
//! (schemas, tables with full row images, the registered publication, the
//! CDC role), its reuse, the PostgreSQL source spec, the writers' PostgreSQL
//! transactions, and the verifying consumer and offline completeness check,
//! in a steady run (F0) and a backlog drain (D2).
//!
//! ```bash
//! cargo test -p fleet-harness --test postgres_smoke -- --include-ignored --test-threads=1
//! ```

use std::sync::Arc;
use std::time::{Duration, Instant};

use fleet_harness::config::RunConfig;
use fleet_harness::pgfixture;
use fleet_harness::run::{RunOptions, sweep};
use gate_ownership::GateOwned;
use rdkafka::ClientConfig;
use rest_api::AppState;
use runner::pipeline_manager::PipelineManager;
use serde_json::Value;
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};

const KAFKA_INTERNAL_PORT: u16 = 29092;

/// Unique among the gated suites: the parallel and serial lanes run at once.
fn kafka_port() -> u16 {
    std::env::var("FLEET_HARNESS_PG_KAFKA_PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(9389)
}

async fn start_kafka() -> (ContainerAsync<GenericImage>, String) {
    let kp = kafka_port();
    let container = GenericImage::new("confluentinc/cp-kafka", "7.5.0")
        .with_wait_for(WaitFor::Duration { length: Duration::from_secs(15) })
        .with_env_var("KAFKA_NODE_ID", "1")
        .with_env_var("KAFKA_PROCESS_ROLES", "broker,controller")
        .with_env_var("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:29093")
        .with_env_var(
            "KAFKA_LISTENERS",
            format!("PLAINTEXT://0.0.0.0:{KAFKA_INTERNAL_PORT},CONTROLLER://0.0.0.0:29093,EXTERNAL://0.0.0.0:{kp}"),
        )
        .with_env_var(
            "KAFKA_ADVERTISED_LISTENERS",
            format!("PLAINTEXT://localhost:{KAFKA_INTERNAL_PORT},EXTERNAL://localhost:{kp}"),
        )
        .with_env_var(
            "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP",
            "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT,EXTERNAL:PLAINTEXT",
        )
        .with_env_var("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER")
        .with_env_var("KAFKA_INTER_BROKER_LISTENER_NAME", "PLAINTEXT")
        .with_env_var("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1")
        .with_env_var("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
        .with_env_var("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1")
        .with_env_var("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
        .with_env_var("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
        .with_env_var("KAFKA_NUM_PARTITIONS", "3")
        .with_env_var("CLUSTER_ID", "MkU3OEVBNTcwNTJENDM2Qg")
        .with_mapped_port(kp, kp.tcp())
        .gate_owned()
        .start()
        .await
        .expect("start kafka");
    let brokers = format!("localhost:{kp}");
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        use rdkafka::consumer::{BaseConsumer, Consumer};
        let ok = ClientConfig::new()
            .set("bootstrap.servers", &brokers)
            .create::<BaseConsumer>()
            .ok()
            .and_then(|c| c.fetch_metadata(None, Duration::from_secs(2)).ok())
            .is_some();
        if ok {
            break;
        }
        assert!(Instant::now() < deadline, "kafka never became ready");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    (container, brokers)
}

/// The source and the state store: one PostgreSQL 17 with logical WAL.
async fn start_postgres() -> (ContainerAsync<GenericImage>, u16) {
    let c = GenericImage::new("postgres", "17")
        .with_wait_for(WaitFor::message_on_stderr("database system is ready"))
        .with_env_var("POSTGRES_PASSWORD", "password")
        .with_cmd(vec![
            "-c",
            "wal_level=logical",
            "-c",
            "max_replication_slots=8",
        ])
        .gate_owned()
        .start()
        .await
        .expect("start postgres");
    let port = c.get_host_port_ipv4(5432).await.expect("postgres port");
    let dsn = store_dsn(port);
    // The first banner is the init server's; wait for the real one.
    let deadline = Instant::now() + Duration::from_secs(60);
    while tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
        .await
        .is_err()
    {
        assert!(
            Instant::now() < deadline,
            "postgres never accepted connections"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    tokio::time::sleep(Duration::from_secs(2)).await;
    (c, port)
}

fn store_dsn(port: u16) -> String {
    format!(
        "host=127.0.0.1 port={port} user=postgres password=password dbname=postgres sslmode=disable"
    )
}

/// The instance under test: a pipeline manager with a PostgreSQL state
/// store behind the real REST API, plus a metrics route.
async fn serve_deltaforge(store_dsn: &str) -> String {
    let backend: storage::ArcStorageBackend =
        storage::PostgresStorageBackend::connect(store_dsn)
            .await
            .expect("state store");
    let mgr = Arc::new(
        PipelineManager::with_backend(backend)
            .await
            .expect("manager"),
    );
    let app = rest_api::router(AppState { controller: mgr }).route(
        "/metrics",
        axum::routing::get(|| async { "deltaforge_pipelines_total 1\n" }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });
    format!("http://{addr}")
}

fn config(
    scenario: &str,
    port: u16,
    brokers: &str,
    api: &str,
    out: &str,
    work: &str,
) -> RunConfig {
    let store = store_dsn(port);
    let yaml = format!(
        r#"
class: exploratory
profile: cdc
output_dir: {out}
topology:
  dialect: postgres
  postgres_database: fleet
  servers: [{{name: p01, host: 127.0.0.1, port: {port}}}]
  admin_user: postgres
  admin_password: password
  databases_per_server: 3
  tables_per_database: 4
  seed: 3
deltaforge:
  api_url: {api}
  metrics_url: {api}/metrics
  process: {{kind: pid, pid: {pid}}}
  state_store: postgres
  cdc_user: df
  cdc_password: dfpw
  kafka_brokers: {brokers}
  key: {{mode: template, template: "${{after.id}}"}}
  topic_partitions: 2
verifier:
  kafka_brokers: {brokers}
  expected_key: none
  work_dir: {work}
traffic:
  changes_per_sec_avg: 40
  changes_per_sec_peak: 40
  peak_fraction: 0
  op_mix: {{insert: 0.6, update: 0.3, delete: 0.1}}
  row_bytes: 64
  rows_per_txn: 2
  zipf_exponent: 0
  active_set: {{pattern: fixed, fraction: 1.0}}
  writers_per_server: 2
measure:
  interval_secs: 1
  state_store_dsn: "{store}"
  cdc_users: [df]
run:
  scenario: {scenario}
  duration_secs: 20
  warmup_secs: 3
  sources: [1]
"#,
        pid = std::process::id()
    );
    let cfg: RunConfig = serde_yaml::from_str(&yaml).expect("config");
    cfg.validate().unwrap();
    cfg
}

fn result(out: &str, run_id: &str) -> Value {
    let path = std::path::Path::new(out)
        .join("exploratory")
        .join(run_id)
        .join("result.json");
    serde_json::from_slice(&std::fs::read(&path).expect("result.json"))
        .expect("json")
}

fn assert_complete(r: &Value) {
    assert_eq!(r["outcome"], "completed", "{r}");
    let c = &r["completeness"];
    assert!(c["written"].as_u64().unwrap() > 0, "{c}");
    for k in [
        "missing",
        "unexpected",
        "final_state_mismatches",
        "partition_order_violations",
    ] {
        assert_eq!(c[k], 0, "{k}: {c}");
    }
    assert_eq!(r["stream"]["decode_errors"], 0, "{}", r["stream"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "docker: PostgreSQL and Kafka"]
async fn the_harness_runs_on_a_postgres_topology_end_to_end() {
    let out = tempfile::tempdir().unwrap();
    let work = tempfile::tempdir().unwrap();
    let (_kafka, brokers) = start_kafka().await;
    let (_pg, port) = start_postgres().await;
    let api = serve_deltaforge(&store_dsn(port)).await;
    let (out_s, work_s) =
        (out.path().to_str().unwrap(), work.path().to_str().unwrap());
    let opts = RunOptions {
        drain_idle: Duration::from_secs(8),
        drain_max: Duration::from_secs(120),
        recovery_timeout: Duration::from_secs(60),
        start_timeout: Duration::from_secs(120),
        status_poll: Duration::from_secs(1),
        ..RunOptions::default()
    };

    // The fixture: 12 tables in 3 schemas, published and registered; a
    // second build reuses it.
    let cfg = config("F0", port, &brokers, &api, out_s, work_s);
    let server = cfg.topology.servers[0].clone();
    let built = pgfixture::build(&cfg, &server, 2, false).await.unwrap();
    assert_eq!((built.tables, built.reused), (12, false));
    assert_eq!(built.spec, "3x4:cust_:3:v1:pg");
    let again = pgfixture::build(&cfg, &server, 2, false).await.unwrap();
    assert!(again.reused);
    let admin = pgfixture::admin_client(&cfg, &server).await.unwrap();
    let published: i64 = admin
        .query_one(
            "SELECT count(*) FROM pg_publication_tables WHERE pubname = 'df_pub_p01'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(published, 12);
    let registered =
        sources::postgres::postgres_publication::registrations(&admin)
            .await
            .unwrap();
    assert_eq!(registered.len(), 1);
    assert_eq!(registered[0].pubname, "df_pub_p01");
    let full: i64 = admin
        .query_one(
            "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname LIKE 'cust\\_%' AND c.relkind = 'r' AND c.relreplident = 'f'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(full, 12, "full row images on every fixture table");

    // F0: steady writes with deletes; every committed change is delivered,
    // once, in order, and the final states match.
    let f0 = sweep(cfg, opts.clone()).await.unwrap();
    let r = result(out_s, &f0.points[0].runs[0]);
    assert_complete(&r);
    assert!(r["driver"]["p01"]["deletes"].as_u64().unwrap() > 0, "{r}");
    // Every sample while the pipeline ran carries its slot.
    let samples = std::fs::read_to_string(
        std::path::Path::new(out_s)
            .join("exploratory")
            .join(r["run_id"].as_str().unwrap())
            .join("samples.jsonl"),
    )
    .unwrap();
    let with_slot = samples
        .lines()
        .map(|l| serde_json::from_str::<Value>(l).unwrap())
        .filter(|v| v["slots"]["p01"]["retained_bytes"].as_f64().is_some())
        .count();
    assert!(with_slot >= 10, "{with_slot} samples with the slot");
    assert!(
        r["environment"]["postgres"]["p01"]["wal_level"] == "logical",
        "{}",
        r["environment"]
    );

    // D2: the pipeline paused from the first write, a 300-change backlog,
    // then the drain.
    let mut cfg = config("D2", port, &brokers, &api, out_s, work_s);
    cfg.run.duration_secs = 120;
    cfg.run.warmup_secs = 0;
    cfg.run.backlog_changes = Some(300);
    cfg.traffic.activation = fleet_harness::config::Activation::Sweep;
    cfg.traffic.changes_per_sec_avg.value = 200.0;
    cfg.traffic.changes_per_sec_peak.value = 200.0;
    let d2 = sweep(cfg, opts.clone()).await.unwrap();
    let r = result(out_s, &d2.points[0].runs[0]);
    assert_complete(&r);
    assert!(d2.points[0].correctness_ok, "{}", r["completeness"]);
    let ops: u64 = r["driver"]
        .as_object()
        .unwrap()
        .values()
        .map(|c| c["ops"].as_u64().unwrap())
        .sum();
    assert_eq!(ops, 300, "{r}");
    let drain: Value = serde_json::from_slice(
        &std::fs::read(
            std::path::Path::new(out_s)
                .join("exploratory")
                .join(r["run_id"].as_str().unwrap())
                .join("backlog-drain.json"),
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(drain["outcome"], "drained", "{drain}");
    assert_eq!(
        drain["backlog_events"], drain["expected_row_events"],
        "{drain}"
    );
}
