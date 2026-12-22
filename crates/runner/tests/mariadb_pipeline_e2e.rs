//! A `type: mariadb` pipeline end to end on the production path: the
//! pipeline manager builds it from its YAML, a live MariaDB 11.4 server
//! feeds it, and a Kafka sink writes Avro with DDL-derived schemas to a
//! real Schema Registry. Every record is decoded with the schema it was
//! registered under.
//!
//! - The snapshot (online) and the stream give the MariaDB types as their
//!   text: `uuid`, `inet4`, `inet6`, and JSON (a `longtext` with its
//!   `json_valid` check) as its JSON text.
//! - `source.connector` is `mariadb`, and a streamed record's JSON source
//!   block carries its GTID (`domain-server-seq`; a JSON mirror sink), the
//!   same GTID its Avro `source.position` record holds.
//! - The schema API serves the recorded version and refuses a reload.
//! - A REST table job copies a table again.
//! - Preflight passes, and warns when `binlog_row_metadata` is not FULL.
//! - An exactly-once Kafka sink is refused at start.
//!
//! ```bash
//! cargo test -p runner --test mariadb_pipeline_e2e -- --include-ignored --test-threads=1
//! ```

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use apache_avro::types::Value as Avro;
use ctor::dtor;
use deltaforge_config::PipelineSpec;
use gate_ownership::GateOwned;
use mysql_async::prelude::Queryable;
use rdkafka::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::error::RDKafkaErrorCode;
use rdkafka::message::Message;
use rest_api::{PipelineAPIError, PipelineController, SchemaController};
use runner::pipeline_manager::PipelineManager;
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};
use tokio::sync::OnceCell;

const NETWORK: &str = "df-mariadb-pipeline-net";
const KAFKA_NAME: &str = "df-mariadb-pipeline-kafka";
const KAFKA_INTERNAL_PORT: u16 = 29092;
/// The host listener (unique among the gate's fixed ports).
const KAFKA_HOST_PORT: u16 = 9402;

struct Infra {
    _kafka: ContainerAsync<GenericImage>,
    sr: ContainerAsync<GenericImage>,
    mariadb: ContainerAsync<GenericImage>,
}

static INFRA: OnceCell<Infra> = OnceCell::const_new();

#[dtor]
fn cleanup() {
    if let Some(i) = INFRA.get() {
        for id in [i.sr.id(), i._kafka.id(), i.mariadb.id()] {
            std::process::Command::new("docker")
                .args(["rm", "-f", "-v", id])
                .output()
                .ok();
        }
    }
}

fn brokers() -> String {
    format!("localhost:{KAFKA_HOST_PORT}")
}

async fn start() -> Infra {
    std::process::Command::new("docker")
        .args(["rm", "-f", KAFKA_NAME])
        .output()
        .ok();
    let kafka = GenericImage::new("confluentinc/cp-kafka", "7.5.0")
        .with_wait_for(WaitFor::Duration {
            length: Duration::from_secs(15),
        })
        .with_container_name(KAFKA_NAME)
        .with_network(NETWORK)
        .with_env_var("KAFKA_NODE_ID", "1")
        .with_env_var("KAFKA_PROCESS_ROLES", "broker,controller")
        .with_env_var("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:29093")
        .with_env_var(
            "KAFKA_LISTENERS",
            format!(
                "PLAINTEXT://0.0.0.0:{KAFKA_INTERNAL_PORT},CONTROLLER://0.0.0.0:29093,EXTERNAL://0.0.0.0:{KAFKA_HOST_PORT}"
            ),
        )
        .with_env_var(
            "KAFKA_ADVERTISED_LISTENERS",
            format!(
                "PLAINTEXT://{KAFKA_NAME}:{KAFKA_INTERNAL_PORT},EXTERNAL://localhost:{KAFKA_HOST_PORT}"
            ),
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
        .with_env_var("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "true")
        .with_env_var("CLUSTER_ID", "MkU3OEVBNTcwNTJENDM2Qg")
        .with_mapped_port(KAFKA_HOST_PORT, KAFKA_HOST_PORT.tcp())
        .gate_owned()
        .start()
        .await
        .expect("start kafka");
    let sr = GenericImage::new("confluentinc/cp-schema-registry", "7.5.0")
        .with_exposed_port(8081.tcp())
        .with_wait_for(WaitFor::Duration {
            length: Duration::from_secs(5),
        })
        .with_network(NETWORK)
        .with_env_var("SCHEMA_REGISTRY_HOST_NAME", "schema-registry")
        .with_env_var(
            "SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS",
            format!("PLAINTEXT://{KAFKA_NAME}:{KAFKA_INTERNAL_PORT}"),
        )
        .with_env_var("SCHEMA_REGISTRY_LISTENERS", "http://0.0.0.0:8081")
        .gate_owned()
        .start()
        .await
        .expect("start schema registry");
    let mariadb = GenericImage::new("mariadb", "11.4")
        // The init script first runs a temporary server without TCP
        // (`port: 0`) that logs the same readiness line.
        .with_wait_for(WaitFor::message_on_stderr(
            "port: 3306  mariadb.org binary distribution",
        ))
        .with_exposed_port(3306.tcp())
        .with_env_var("MARIADB_ROOT_PASSWORD", "pw")
        .with_cmd([
            "--log-bin=mysql-bin",
            "--binlog-format=ROW",
            "--log-slave-updates",
            "--binlog-row-metadata=FULL",
            "--server-id=7",
        ])
        .gate_owned()
        .start()
        .await
        .expect("start mariadb");
    let infra = Infra {
        _kafka: kafka,
        sr,
        mariadb,
    };
    let deadline = Instant::now() + Duration::from_secs(120);
    let http = reqwest::Client::new();
    loop {
        let sr_ok = http
            .get(format!("{}/subjects", sr_url(&infra).await))
            .send()
            .await
            .is_ok_and(|r| r.status().is_success());
        let db_ok = mysql_async::Conn::new(
            sources::mysql::connect_opts(&dsn(&infra).await).unwrap(),
        )
        .await
        .is_ok();
        if sr_ok && db_ok {
            break;
        }
        assert!(Instant::now() < deadline, "infrastructure never ready");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    infra
}

async fn sr_url(i: &Infra) -> String {
    format!(
        "http://127.0.0.1:{}",
        i.sr.get_host_port_ipv4(8081).await.unwrap()
    )
}

async fn dsn(i: &Infra) -> String {
    let port = i.mariadb.get_host_port_ipv4(3306).await.unwrap();
    // MariaDB 11.4 serves a self-signed certificate.
    format!("mysql://root:pw@127.0.0.1:{port}/?ssl-mode=DISABLED")
}

async fn sql(i: &Infra, stmts: &[String]) {
    let mut c = mysql_async::Conn::new(
        sources::mysql::connect_opts(&dsn(i).await).unwrap(),
    )
    .await
    .unwrap();
    for s in stmts {
        c.query_drop(s.as_str())
            .await
            .unwrap_or_else(|e| panic!("{s}: {e}"));
    }
    c.disconnect().await.ok();
}

async fn manager() -> Arc<PipelineManager> {
    let backend: storage::ArcStorageBackend =
        Arc::new(storage::MemoryStorageBackend::new());
    Arc::new(PipelineManager::with_backend(backend).await.unwrap())
}

/// The spec of a pipeline `name` from `db.t` to topic `db` (Avro), and to
/// topic `{db}_json` (JSON, native envelope).
async fn spec(i: &Infra, name: &str, db: &str) -> PipelineSpec {
    let yaml = format!(
        r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata: {{name: {name}, tenant: t}}
spec:
  source:
    type: mariadb
    config:
      id: src-{name}
      dsn: "{dsn}"
      tables: ["{db}.t"]
      snapshot: {{mode: initial}}
  processors: []
  sinks:
    - type: kafka
      config:
        id: kafka
        brokers: "{brokers}"
        client_conf: {{security.protocol: plaintext}}
        topic: {db}
        envelope: {{type: native}}
        required: true
        encoding:
          type: avro
          schema_registry_url: "{sr}"
    - type: kafka
      config:
        id: json
        brokers: "{brokers}"
        client_conf: {{security.protocol: plaintext}}
        topic: {db}_json
        envelope: {{type: native}}
        required: true
"#,
        dsn = dsn(i).await,
        brokers = brokers(),
        sr = sr_url(i).await,
    );
    serde_yaml::from_str(&yaml).expect("spec")
}

async fn until_status(mgr: &PipelineManager, name: &str, want: &str) {
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let status = mgr.get(name).await.map(|p| p.status).ok();
        if status.as_deref() == Some(want) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{name} never reached {want} (status {status:?})"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

fn unwrap_union(v: Avro) -> Avro {
    match v {
        Avro::Union(_, inner) => *inner,
        other => other,
    }
}

fn record(v: Avro) -> BTreeMap<String, Avro> {
    match unwrap_union(v) {
        Avro::Record(fields) => fields
            .into_iter()
            .map(|(k, v)| (k, unwrap_union(v)))
            .collect(),
        other => panic!("not a record: {other:?}"),
    }
}

/// One decoded record.
#[derive(Debug)]
struct Rec {
    op: String,
    before: Option<BTreeMap<String, Avro>>,
    after: Option<BTreeMap<String, Avro>>,
    source: BTreeMap<String, Avro>,
}

impl Rec {
    fn id(&self) -> Option<i32> {
        match self.after.as_ref().or(self.before.as_ref())?.get("id") {
            Some(Avro::Int(id)) => Some(*id),
            _ => None,
        }
    }
}

/// Decode a Confluent-framed Avro record knowing only its schema ID, as a
/// generic consumer of the topic does.
async fn decode(i: &Infra, bytes: &[u8]) -> Rec {
    assert_eq!(bytes[0], 0, "magic byte");
    let id = u32::from_be_bytes(bytes[1..5].try_into().unwrap());
    let body: serde_json::Value =
        reqwest::get(format!("{}/schemas/ids/{id}", sr_url(i).await))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
    let schema =
        apache_avro::Schema::parse_str(body["schema"].as_str().unwrap())
            .unwrap();
    let value =
        apache_avro::from_avro_datum(&schema, &mut &bytes[5..], None).unwrap();
    let mut fields = record(value);
    let image = |v: Option<Avro>| match v {
        None | Some(Avro::Null) => None,
        Some(v) => Some(record(v)),
    };
    Rec {
        op: match fields.remove("op") {
            Some(Avro::String(s)) => s,
            other => panic!("op: {other:?}"),
        },
        before: image(fields.remove("before")),
        after: image(fields.remove("after")),
        source: record(fields.remove("source").expect("source")),
    }
}

/// The records on `topic` from `from` on, until `want` of them arrived and
/// the topic stayed quiet for a moment (or two minutes passed).
async fn consume(i: &Infra, topic: &str, from: usize, want: usize) -> Vec<Rec> {
    let mut out = Vec::new();
    for bytes in consume_raw(topic, from, want).await {
        out.push(decode(i, &bytes).await);
    }
    out
}

/// [`consume`]'s raw record values.
async fn consume_raw(topic: &str, from: usize, want: usize) -> Vec<Vec<u8>> {
    let c: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .set(
            "group.id",
            format!(
                "mp-{topic}-{}",
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ),
        )
        .set("auto.offset.reset", "earliest")
        .set("enable.auto.commit", "false")
        .create()
        .unwrap();
    c.subscribe(&[topic]).unwrap();
    let deadline = Instant::now() + Duration::from_secs(120);
    let mut raw = Vec::new();
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        let wait = if raw.len() >= from + want {
            Duration::from_secs(2).min(left)
        } else {
            left
        };
        match tokio::time::timeout(wait, c.recv()).await {
            Ok(Ok(m)) => raw.push(m.payload().unwrap().to_vec()),
            // The sink creates the topic with its first record.
            Ok(Err(e))
                if e.rdkafka_error_code()
                    == Some(RDKafkaErrorCode::UnknownTopicOrPartition) =>
            {
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
            Ok(Err(e)) => panic!("consume {topic}: {e}"),
            Err(_) => break,
        }
    }
    raw.into_iter().skip(from).collect()
}

fn s(v: &str) -> Avro {
    Avro::String(v.to_string())
}

/// The typed table and its first row (read by the snapshot).
async fn typed_table(i: &Infra, db: &str) {
    sql(
        i,
        &[
            format!("CREATE DATABASE {db}"),
            format!(
                "CREATE TABLE {db}.t (id INT PRIMARY KEY, u UUID, a INET4, \
                 b INET6, j LONGTEXT CHECK (json_valid(j)))"
            ),
            format!(
                "INSERT INTO {db}.t VALUES (1, \
                 '123e4567-e89b-12d3-a456-426614174000', '192.0.2.1', \
                 '2001:db8::1', '{{\"k\": [1, 2]}}')"
            ),
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "docker: MariaDB, Kafka and Schema Registry"]
async fn a_mariadb_pipeline_snapshots_and_streams_its_types_through_avro() {
    let i = INFRA.get_or_init(start).await;
    let db = "mp_types";
    typed_table(i, db).await;
    let mgr = manager().await;
    mgr.start_pipeline(spec(i, "mp-types", db).await)
        .await
        .expect("create pipeline");
    until_status(&mgr, "mp-types", "running").await;

    let snap = consume(i, db, 0, 1).await;
    assert_eq!(snap.len(), 1, "{snap:?}");
    assert_eq!(snap[0].op, "r");
    let row = snap[0].after.as_ref().unwrap();
    assert_eq!(row["u"], s("123e4567-e89b-12d3-a456-426614174000"));
    assert_eq!(row["a"], s("192.0.2.1"));
    assert_eq!(row["b"], s("2001:db8::1"));
    let j: serde_json::Value = match &row["j"] {
        Avro::String(t) => serde_json::from_str(t).unwrap(),
        other => panic!("j: {other:?}"),
    };
    assert_eq!(j, serde_json::json!({"k": [1, 2]}));
    assert_eq!(snap[0].source["connector"], s("mariadb"));

    sql(
        i,
        &[
            format!(
                "INSERT INTO {db}.t VALUES (2, \
                 '00000000-0000-0000-0000-000000000001', '10.0.0.255', \
                 '::ffff:10.0.0.1', '[]')"
            ),
            format!("UPDATE {db}.t SET a = '198.51.100.7' WHERE id = 1"),
            format!("DELETE FROM {db}.t WHERE id = 2"),
        ],
    )
    .await;
    let streamed = consume(i, db, 1, 3).await;
    let ops: Vec<(&str, Option<i32>)> =
        streamed.iter().map(|r| (r.op.as_str(), r.id())).collect();
    assert_eq!(ops, [("c", Some(2)), ("u", Some(1)), ("d", Some(2))]);
    let inserted = streamed[0].after.as_ref().unwrap();
    assert_eq!(inserted["u"], s("00000000-0000-0000-0000-000000000001"));
    assert_eq!(inserted["b"], s("::ffff:10.0.0.1"));
    assert_eq!(inserted["j"], s("[]"));
    assert_eq!(streamed[1].before.as_ref().unwrap()["a"], s("192.0.2.1"));
    assert_eq!(streamed[1].after.as_ref().unwrap()["a"], s("198.51.100.7"));
    assert_eq!(streamed[2].before.as_ref().unwrap()["id"], Avro::Int(2));
    for r in &streamed {
        assert_eq!(r.source["connector"], s("mariadb"));
    }
    // The Avro source carries the position as its own record.
    let avro_gtids: Vec<String> = streamed
        .iter()
        .map(|r| {
            let Avro::Record(fields) = &r.source["position"] else {
                panic!("source.position: {:?}", r.source["position"]);
            };
            match fields.iter().find(|(n, _)| n == "gtid") {
                Some((_, Avro::Union(_, g))) => match g.as_ref() {
                    Avro::String(g) => g.clone(),
                    other => panic!("gtid: {other:?}"),
                },
                other => panic!("gtid: {other:?}"),
            }
        })
        .collect();
    let json = consume_raw(&format!("{db}_json"), 1, 3).await;
    assert_eq!(json.len(), 3);
    let json_gtids: Vec<String> = json
        .iter()
        .map(|b| {
            let v: serde_json::Value = serde_json::from_slice(b).unwrap();
            v["source"]["gtid"].as_str().unwrap_or_default().to_string()
        })
        .collect();
    assert_eq!(avro_gtids, json_gtids);
    for bytes in &json {
        let v: serde_json::Value = serde_json::from_slice(bytes).unwrap();
        assert_eq!(v["source"]["connector"], "mariadb", "{v}");
        let gtid = v["source"]["gtid"].as_str().unwrap_or_else(|| {
            panic!("no GTID in the source block: {v}");
        });
        let parts: Vec<&str> = gtid.split('-').collect();
        assert!(
            parts.len() == 3
                && parts[..2] == ["0", "7"]
                && parts[2].parse::<u64>().is_ok(),
            "{gtid}"
        );
    }
    mgr.stop_pipeline("mp-types").await.ok();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "docker: MariaDB, Kafka and Schema Registry"]
async fn the_schema_api_serves_the_recorded_version_and_a_table_job_copies_again()
 {
    let i = INFRA.get_or_init(start).await;
    let db = "mp_api";
    typed_table(i, db).await;
    let mgr = manager().await;
    mgr.start_pipeline(spec(i, "mp-api", db).await)
        .await
        .expect("create pipeline");
    until_status(&mgr, "mp-api", "running").await;
    assert_eq!(consume(i, db, 0, 1).await.len(), 1);

    let schemas = runner::SchemaApi::new(Arc::clone(&mgr));
    let detail = schemas
        .get_schema("mp-api", db, "t")
        .await
        .expect("the recorded schema");
    let names: Vec<&str> =
        detail.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["id", "u", "a", "b", "j"]);
    assert_eq!(detail.primary_key, ["id"]);
    match schemas.reload_schemas("mp-api").await {
        Err(PipelineAPIError::BadRequest(why)) => {
            assert!(why.contains("not supported"), "{why}");
        }
        other => panic!("a reload must be refused: {other:?}"),
    }

    let job = mgr
        .snapshot_job_create(
            "mp-api",
            "src-mp-api",
            rest_api::pipelines::SnapshotJobRequest {
                tables: vec![format!("{db}.t")],
                request_id: None,
            },
        )
        .await
        .expect("create a table job");
    assert!(job.get("id").is_some(), "{job}");
    let again = consume(i, db, 1, 1).await;
    assert_eq!(again.len(), 1, "{again:?}");
    assert_eq!((again[0].op.as_str(), again[0].id()), ("r", Some(1)));
    mgr.stop_pipeline("mp-api").await.ok();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "docker: MariaDB, Kafka and Schema Registry"]
async fn preflight_passes_and_warns_without_full_row_metadata() {
    let i = INFRA.get_or_init(start).await;
    let db = "mp_preflight";
    typed_table(i, db).await;
    let specs = vec![spec(i, "mp-preflight", db).await];
    let chkpt: Arc<dyn checkpoints::CheckpointStore> =
        Arc::new(checkpoints::MemCheckpointStore::new().unwrap());

    let report = runner::preflight::check_all(&specs, &chkpt).await;
    let check = &report.pipelines[0];
    assert!(report.ok, "{check:?}");
    assert_eq!(check.source, "mariadb:src-mp-preflight");
    assert!(check.warnings.is_empty(), "{check:?}");

    sql(i, &["SET GLOBAL binlog_row_metadata = MINIMAL".into()]).await;
    let report = runner::preflight::check_all(&specs, &chkpt).await;
    sql(i, &["SET GLOBAL binlog_row_metadata = FULL".into()]).await;
    let check = &report.pipelines[0];
    assert!(report.ok, "{check:?}");
    assert!(
        check
            .warnings
            .iter()
            .any(|w| w.contains("binlog_row_metadata is MINIMAL")),
        "{check:?}"
    );
}

/// Exactly-once Kafka needs durable source positions, which the MariaDB
/// source does not have yet: the pipeline is refused when it starts, before
/// its source runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "docker: MariaDB, Kafka and Schema Registry"]
async fn an_exactly_once_sink_is_refused_at_start() {
    let i = INFRA.get_or_init(start).await;
    let mgr = manager().await;
    let mut s = spec(i, "mp-eos", "mp_eos").await;
    for sink in &mut s.spec.sinks {
        if let deltaforge_config::SinkCfg::Kafka(k) = sink {
            k.exactly_once = Some(true);
        }
    }
    let e = match mgr.start_pipeline(s).await {
        Ok(_) => panic!("an exactly-once sink with a mariadb source started"),
        Err(e) => format!("{e:#}"),
    };
    assert!(e.contains("not available with a mariadb source"), "{e}");
    assert!(
        mgr.get("mp-eos")
            .await
            .map(|p| p.status != "running")
            .unwrap_or(true),
        "not running"
    );
}
