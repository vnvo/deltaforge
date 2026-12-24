//! The Protobuf encoding against a real Confluent Schema Registry
//! (`confluentinc/cp-schema-registry`, with its own Kafka on a private
//! network): DDL-derived schemas register as `PROTOBUF`, the records decode
//! with the schema the registry returns for their ID, and a column keeps its
//! field number across versions, also after it is dropped and comes back.
//! Inferred schemas (events without a source schema version) widen across
//! restarts under the registry's default compatibility, and DDL events
//! register their own Protobuf schema.
//!
//! ```bash
//! cargo test -p sinks --test protobuf_encoding_tests -- --include-ignored --test-threads=1
//! ```

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use ctor::dtor;
use deltaforge_core::canonical::{
    CanonicalRow, CanonicalValue, DbValue, IntWidth, TypeMapping,
};
use deltaforge_core::encoding::avro::{
    AvroEncoder, EnvelopeSchemaLookup, Format, SchemaIdentity,
    SourceSchemaProvider, SubjectStrategy,
};
use deltaforge_core::encoding::avro_schema::{
    build_envelope_schema, build_value_schema,
};
use deltaforge_core::encoding::avro_types::{
    ColumnDesc, TypeConversionOpts, mysql_column_to_avro,
};
use deltaforge_core::envelope::EnvelopeType;
use deltaforge_core::{
    Event, EventId, NativeOpts, Op, SourceInfo, SourcePosition,
};
use gate_ownership::GateOwned;
use prost_reflect::{
    DescriptorPool, DynamicMessage, ReflectMessage, Value as V,
};
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};
use tokio::sync::OnceCell;

const SR_PORT: u16 = 8182;
const NETWORK: &str = "df-proto-encoding-net";
const KAFKA_HOST: &str = "df-proto-encoding-kafka";
const SR_NAME: &str = "df-proto-encoding-sr";

struct Infra {
    #[allow(dead_code)]
    kafka: ContainerAsync<GenericImage>,
    #[allow(dead_code)]
    sr: ContainerAsync<GenericImage>,
}

static INFRA: OnceCell<Infra> = OnceCell::const_new();

#[dtor]
fn cleanup() {
    if let Some(i) = INFRA.get() {
        for id in [i.sr.id(), i.kafka.id()] {
            let _ = std::process::Command::new("docker")
                .args(["rm", "-f", id])
                .output();
        }
    }
}

fn sr_url() -> String {
    format!("http://localhost:{SR_PORT}")
}

async fn infra() -> &'static Infra {
    INFRA
        .get_or_init(|| async {
            for name in [KAFKA_HOST, SR_NAME] {
                let _ = std::process::Command::new("docker")
                    .args(["rm", "-f", name])
                    .output();
            }
            let kafka = GenericImage::new("confluentinc/cp-kafka", "7.5.0")
                .with_wait_for(WaitFor::Duration {
                    length: Duration::from_secs(15),
                })
                .with_container_name(KAFKA_HOST)
                .with_network(NETWORK)
                .with_env_var("KAFKA_NODE_ID", "1")
                .with_env_var("KAFKA_PROCESS_ROLES", "broker,controller")
                .with_env_var(
                    "KAFKA_CONTROLLER_QUORUM_VOTERS",
                    "1@localhost:29093",
                )
                .with_env_var(
                    "KAFKA_LISTENERS",
                    "PLAINTEXT://0.0.0.0:29092,CONTROLLER://0.0.0.0:29093",
                )
                .with_env_var(
                    "KAFKA_ADVERTISED_LISTENERS",
                    format!("PLAINTEXT://{KAFKA_HOST}:29092"),
                )
                .with_env_var(
                    "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP",
                    "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT",
                )
                .with_env_var("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER")
                .with_env_var("KAFKA_INTER_BROKER_LISTENER_NAME", "PLAINTEXT")
                .with_env_var("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1")
                .with_env_var("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
                .with_env_var("CLUSTER_ID", "MkU3OEVBNTcwNTJENDM2Qg")
                .gate_owned()
                .start()
                .await
                .expect("start kafka");
            let sr =
                GenericImage::new("confluentinc/cp-schema-registry", "7.5.0")
                    .with_wait_for(WaitFor::Duration {
                        length: Duration::from_secs(10),
                    })
                    .with_container_name(SR_NAME)
                    .with_network(NETWORK)
                    .with_env_var("SCHEMA_REGISTRY_HOST_NAME", "localhost")
                    .with_env_var(
                        "SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS",
                        format!("PLAINTEXT://{KAFKA_HOST}:29092"),
                    )
                    .with_env_var(
                        "SCHEMA_REGISTRY_LISTENERS",
                        format!("http://0.0.0.0:{SR_PORT}"),
                    )
                    .with_mapped_port(SR_PORT, SR_PORT.tcp())
                    .gate_owned()
                    .start()
                    .await
                    .expect("start schema registry");
            let client = reqwest::Client::new();
            let deadline = Instant::now() + Duration::from_secs(90);
            loop {
                let ok = client
                    .get(format!("{}/subjects", sr_url()))
                    .timeout(Duration::from_secs(2))
                    .send()
                    .await
                    .is_ok_and(|r| r.status().is_success());
                if ok {
                    break;
                }
                assert!(Instant::now() < deadline, "schema registry not ready");
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            Infra { kafka, sr }
        })
        .await
}

/// A column: name, data type, column type, nullable.
type Column = (&'static str, &'static str, &'static str, bool);

/// DDL-derived envelope schemas of `shop.<table>` by schema fingerprint:
/// each fingerprint's columns.
#[derive(Default)]
struct Versions(Mutex<HashMap<String, Vec<Column>>>);

impl SourceSchemaProvider for Versions {
    fn get_envelope_schema(
        &self,
        connector: &str,
        db: &str,
        _: &str,
        table: &str,
        identity: &SchemaIdentity,
    ) -> EnvelopeSchemaLookup {
        let Some(cols) =
            self.0.lock().unwrap().get(&identity.fingerprint).cloned()
        else {
            return EnvelopeSchemaLookup::Conflict("unknown version".into());
        };
        let fields = cols
            .iter()
            .map(|(name, dt, ct, nullable)| {
                mysql_column_to_avro(
                    &ColumnDesc {
                        name: name.to_string(),
                        data_type: dt.to_string(),
                        column_type: ct.to_string(),
                        nullable: *nullable,
                        precision: None,
                        scale: None,
                        unsigned: ct.contains("unsigned"),
                        is_array: false,
                        element_type: None,
                    },
                    &TypeConversionOpts::default(),
                )
            })
            .collect();
        let value = build_value_schema(connector, db, table, fields);
        let (json, schema) =
            build_envelope_schema(connector, db, table, value).unwrap();
        EnvelopeSchemaLookup::Found(json, Arc::new(schema))
    }

    fn mapping_id(&self) -> &str {
        "protobuf-live"
    }
}

fn event(
    table: &str,
    fingerprint: &str,
    sequence: u64,
    row: Vec<(&str, CanonicalValue)>,
) -> Event {
    let row = CanonicalRow::new(
        row.into_iter().map(|(n, v)| (n.to_string(), v)).collect(),
    )
    .unwrap();
    let mut e = Event::new_row(
        EventId::mysql_row_server(7, "binlog.000002", 100 + sequence, 0),
        SourceInfo {
            version: "deltaforge-test".into(),
            connector: "mysql".into(),
            name: "protobuf".into(),
            ts_ms: 1_760_000_000_000,
            db: "shop".into(),
            schema: None,
            table: table.into(),
            snapshot: None,
            position: SourcePosition {
                server_id: Some(7),
                file: Some("binlog.000002".into()),
                pos: Some(100),
                ..Default::default()
            },
        },
        Op::Create,
        None,
        Some(row),
        TypeMapping::V2,
        1_760_000_000_000,
        64,
    );
    e.schema_version = Some(fingerprint.to_string());
    e.schema_sequence = Some(sequence);
    e
}

fn int(v: i64) -> CanonicalValue {
    CanonicalValue::Db(DbValue::int(v, IntWidth::W32).unwrap())
}

fn text(v: &str) -> CanonicalValue {
    CanonicalValue::Db(DbValue::Text(v.to_string()))
}

async fn encode(encoder: &AvroEncoder, topic: &str, e: &Event) -> Vec<u8> {
    let envelope = EnvelopeType::Native.build();
    let data = envelope.wrap(e, NativeOpts::default()).unwrap();
    encoder
        .encode_event(topic, e, &data)
        .await
        .unwrap()
        .to_vec()
}

/// The schema the registry holds for `id`: its type and text.
async fn schema_of(id: u32) -> (String, String) {
    let body: serde_json::Value =
        reqwest::get(format!("{}/schemas/ids/{id}", sr_url()))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
    (
        body["schemaType"].as_str().unwrap_or("AVRO").to_string(),
        body["schema"].as_str().unwrap().to_string(),
    )
}

/// The envelope descriptor of a registered schema text: its first message
/// (message index `[0]`).
fn envelope(text: &str) -> prost_reflect::MessageDescriptor {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("s.proto"), text).unwrap();
    let fds = protox::compile(["s.proto"], [dir.path()])
        .unwrap_or_else(|e| panic!("{e:?}\n{text}"));
    let pool = DescriptorPool::from_file_descriptor_set(fds).unwrap();
    let file = pool.get_file_by_name("s.proto").expect("the compiled file");
    file.messages().next().expect("a first message")
}

/// The schema ID of a record and the message its schema decodes.
async fn decoded(bytes: &[u8]) -> (u32, String, DynamicMessage) {
    assert_eq!(bytes[0], 0, "magic byte");
    let id = u32::from_be_bytes(bytes[1..5].try_into().unwrap());
    assert_eq!(bytes[5], 0, "message indexes [0]");
    let (kind, text) = schema_of(id).await;
    assert_eq!(kind, "PROTOBUF", "{text}");
    let m = DynamicMessage::decode(envelope(&text), &bytes[6..]).unwrap();
    (id, text, m)
}

/// The number of `field` (a field or oneof member) of `message`.
fn number_in(text: &str, message: &str, field: &str) -> Option<u32> {
    envelope(text)
        .parent_pool()
        .all_messages()
        .find(|m| m.name() == message)?
        .get_field_by_name(field)
        .map(|f| f.number())
}

fn field(m: &DynamicMessage, path: &str) -> Option<V> {
    let mut cur = m.clone();
    let parts: Vec<&str> = path.split('.').collect();
    for (i, p) in parts.iter().enumerate() {
        let f = cur.descriptor().get_field_by_name(p)?;
        if !cur.has_field(&f) {
            return None;
        }
        let v = cur.get_field(&f).into_owned();
        if i + 1 == parts.len() {
            return Some(v);
        }
        cur = v.as_message()?.clone();
    }
    None
}

fn encoder(provider: Arc<Versions>) -> AvroEncoder {
    AvroEncoder::with_source_schemas(
        &sr_url(),
        SubjectStrategy::TopicName,
        None,
        None,
        Some(provider),
        None,
    )
    .unwrap()
    .with_format(Format::Protobuf)
}

#[tokio::test]
#[ignore = "requires docker"]
async fn a_ddl_schema_registers_as_protobuf_and_its_records_decode() {
    infra().await;
    let versions = Arc::new(Versions::default());
    versions.0.lock().unwrap().insert(
        "fp1".into(),
        vec![
            ("id", "int", "int", false),
            ("name", "varchar", "varchar(64)", true),
            ("big", "bigint", "bigint(20) unsigned", true),
            ("note", "varchar", "varchar(64)", true),
        ],
    );
    let enc = encoder(Arc::clone(&versions));
    let e = event(
        "orders",
        "fp1",
        1,
        vec![
            ("id", int(42)),
            ("name", text("Ada")),
            (
                "big",
                CanonicalValue::Db(
                    DbValue::uint(u64::MAX, IntWidth::W64).unwrap(),
                ),
            ),
            ("note", CanonicalValue::Null),
        ],
    );
    let bytes = encode(&enc, "proto-orders", &e).await;
    assert_eq!(bytes[0], 0, "magic byte");
    let id = u32::from_be_bytes(bytes[1..5].try_into().unwrap());
    assert_eq!(bytes[5], 0, "message indexes [0]: the envelope");
    let (kind, text) = schema_of(id).await;
    assert_eq!(kind, "PROTOBUF", "{text}");
    let m = DynamicMessage::decode(envelope(&text), &bytes[6..]).unwrap();
    assert_eq!(field(&m, "after.id"), Some(V::I64(42)));
    assert_eq!(field(&m, "after.name"), Some(V::String("Ada".into())));
    assert_eq!(field(&m, "after.big"), Some(V::U64(u64::MAX)));
    assert_eq!(field(&m, "after.note"), None, "null is absent");
    assert_eq!(field(&m, "before"), None);
    assert_eq!(field(&m, "op"), Some(V::String("c".into())));
    assert_eq!(
        field(&m, "source.connector"),
        Some(V::String("mysql".into()))
    );
    assert_eq!(field(&m, "source.db"), Some(V::String("shop".into())));

    // Encoded again from the cache: the same bytes.
    assert_eq!(encode(&enc, "proto-orders", &e).await, bytes);
}

#[tokio::test]
#[ignore = "requires docker"]
async fn a_column_keeps_its_number_when_dropped_and_added_again() {
    infra().await;
    let versions = Arc::new(Versions::default());
    {
        let mut v = versions.0.lock().unwrap();
        v.insert(
            "v1".into(),
            vec![
                ("id", "int", "int", false),
                ("a", "varchar", "varchar(8)", true),
                ("b", "varchar", "varchar(8)", true),
            ],
        );
        v.insert(
            "v2".into(),
            vec![
                ("id", "int", "int", false),
                ("a", "varchar", "varchar(8)", true),
            ],
        );
        v.insert(
            "v3".into(),
            vec![
                ("id", "int", "int", false),
                ("a", "varchar", "varchar(8)", true),
                ("b", "varchar", "varchar(8)", true),
                ("c", "int", "int", true),
            ],
        );
    }
    let topic = "proto-evolve";
    let ids = {
        let mut ids = Vec::new();
        for (n, (fp, row)) in [
            (
                "v1",
                vec![("id", int(1)), ("a", text("x")), ("b", text("y"))],
            ),
            ("v2", vec![("id", int(2)), ("a", text("x"))]),
            (
                "v3",
                vec![
                    ("id", int(3)),
                    ("a", text("x")),
                    ("b", text("z")),
                    ("c", int(9)),
                ],
            ),
        ]
        .into_iter()
        .enumerate()
        {
            // A new encoder each time: numbers come from the registry, not
            // from anything the process kept.
            let enc = encoder(Arc::clone(&versions));
            let bytes =
                encode(&enc, topic, &event("items", fp, n as u64 + 1, row))
                    .await;
            let id = u32::from_be_bytes(bytes[1..5].try_into().unwrap());
            let (_, text) = schema_of(id).await;
            let m =
                DynamicMessage::decode(envelope(&text), &bytes[6..]).unwrap();
            assert_eq!(field(&m, "after.id"), Some(V::I64(n as i64 + 1)));
            ids.push((id, text));
        }
        ids
    };
    let number = |text: &str, name: &str| {
        envelope(text)
            .parent_pool()
            .all_messages()
            .find(|m| m.name() == "AfterValue")
            .unwrap()
            .get_field_by_name(name)
            .map(|f| f.number())
    };
    assert_eq!(number(&ids[0].1, "b"), Some(3));
    assert_eq!(number(&ids[1].1, "b"), None, "dropped in v2");
    assert!(ids[1].1.contains("reserved 3;"), "{}", ids[1].1);
    assert_eq!(
        number(&ids[2].1, "b"),
        Some(3),
        "b came back with its number"
    );
    assert_eq!(number(&ids[2].1, "c"), Some(4), "a new column after it");
    assert_eq!(number(&ids[2].1, "a"), Some(2));
    // A v1 record decodes with the v3 schema: b keeps its meaning.
    let v1_again = encode(
        &encoder(Arc::clone(&versions)),
        topic,
        &event(
            "items",
            "v1",
            1,
            vec![("id", int(1)), ("a", text("x")), ("b", text("y"))],
        ),
    )
    .await;
    let m =
        DynamicMessage::decode(envelope(&ids[2].1), &v1_again[6..]).unwrap();
    assert_eq!(field(&m, "after.b"), Some(V::String("y".into())));
}

#[tokio::test]
#[ignore = "requires docker"]
async fn inferred_schemas_widen_across_restarts_and_keep_their_numbers() {
    infra().await;
    let topic = "proto-inferred";
    // No source schema version: the schema is inferred from the event.
    let inferred = |row: Vec<(&str, CanonicalValue)>| {
        let mut e = event("people", "unused", 1, row);
        e.schema_version = None;
        e.schema_sequence = None;
        e
    };
    let first = inferred(vec![
        ("id", int(1)),
        ("name", text("Ada")),
        ("note", CanonicalValue::Null),
    ]);
    let widened = inferred(vec![("id", text("x"))]);

    let bytes1 = encode(&encoder(Arc::default()), topic, &first).await;
    let (id1, text1, m) = decoded(&bytes1).await;
    assert_eq!(field(&m, "after.id"), Some(V::I64(1)));
    assert_eq!(field(&m, "after.name"), Some(V::String("Ada".into())));

    // A restart: a new encoder resumes from the registered schema, so the
    // widened one keeps name (not seen in this event) and moves id into a
    // oneof whose int64 member keeps id's number.
    let bytes2 = encode(&encoder(Arc::default()), topic, &widened).await;
    let (id2, text2, m) = decoded(&bytes2).await;
    assert_ne!(id1, id2, "a widened schema");
    assert_eq!(field(&m, "after.id_string"), Some(V::String("x".into())));
    assert!(number_in(&text1, "After", "id").is_some(), "{text1}");
    assert_eq!(
        number_in(&text2, "After", "id_long"),
        number_in(&text1, "After", "id"),
        "{text2}"
    );
    assert_eq!(
        number_in(&text2, "After", "name"),
        number_in(&text1, "After", "name"),
        "kept across the restart: {text2}"
    );
    // A record of the first schema decodes with the widened one.
    let m = DynamicMessage::decode(envelope(&text2), &bytes1[6..]).unwrap();
    assert_eq!(field(&m, "after.id_long"), Some(V::I64(1)));
    assert_eq!(field(&m, "after.name"), Some(V::String("Ada".into())));

    // Another restart: the first event fits the widened schema as it is.
    let bytes3 = encode(&encoder(Arc::default()), topic, &first).await;
    let (id3, _, m) = decoded(&bytes3).await;
    assert_eq!(id3, id2, "no narrower schema registered");
    assert_eq!(field(&m, "after.id_long"), Some(V::I64(1)));
}

#[tokio::test]
#[ignore = "requires docker"]
async fn a_ddl_event_registers_its_own_protobuf_schema() {
    infra().await;
    let sql = "ALTER TABLE shop.orders ADD COLUMN extra INT";
    let e = Event::new_ddl(
        EventId::mysql_row_server(7, "binlog.000002", 90, 0),
        SourceInfo {
            version: "deltaforge-test".into(),
            connector: "mysql".into(),
            name: "protobuf".into(),
            ts_ms: 1_760_000_000_000,
            db: "shop".into(),
            schema: None,
            table: "_ddl".into(),
            snapshot: None,
            position: SourcePosition::default(),
        },
        serde_json::json!({
            "ddl_format": 2, "scope": "tables",
            "objects": [{"kind": "table", "database": "shop", "name": "orders"}],
            "database": "shop", "session_database": null, "sql": sql
        }),
        TypeMapping::V2,
        1_760_000_000_000,
        0,
    );
    let enc = encoder(Arc::default());
    let bytes = enc.encode_ddl("proto-ddl", &e).await.unwrap().to_vec();
    let (_, text, m) = decoded(&bytes).await;
    assert!(text.contains("message DdlEvent"), "{text}");
    assert_eq!(field(&m, "ddl.sql"), Some(V::String(sql.into())));
    assert_eq!(field(&m, "ddl.session_database"), None, "null is absent");
    assert_eq!(field(&m, "source.db"), Some(V::String("shop".into())));
    assert_eq!(field(&m, "op"), Some(V::String(e.op.as_str().into())));
    assert_eq!(
        enc.encode_ddl("proto-ddl", &e).await.unwrap().to_vec(),
        bytes
    );
}
