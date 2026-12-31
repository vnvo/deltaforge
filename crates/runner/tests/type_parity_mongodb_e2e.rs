//! Type parity, part: MongoDB documents. The shared code is in
//! `type_parity/common.rs` (Kafka, Schema Registry and RustFS, the sink
//! configurations and the record readers).
//!
//! One collection holds a document per BSON type (`v`), and one collection
//! per key kind (ObjectId, string, UUID) holds a few documents. Each
//! document is written once before the pipelines start (copied by the
//! initial snapshot) and once after (a change), with the same content. Per
//! sink (Kafka JSON, Avro and Protobuf; S3 Parquet durable and legacy), the
//! copied row and the changed row must carry equal key column types and an
//! equal document (without its `_id`).
//!
//! Run with:
//! ```bash
//! cargo test -p runner --test type_parity_mongodb_e2e -- --include-ignored
//! ```
// Each part uses a part of the shared code.
#![allow(dead_code, unused_imports)]

const KAFKA_HOST_PORT: u16 = 9416;

include!("type_parity/common.rs");

use mongodb::bson::{
    Binary, Bson, DateTime as BsonDateTime, Decimal128, Document as BsonDoc,
    Regex, Timestamp as BsonTimestamp, doc as bdoc, oid::ObjectId,
    spec::BinarySubtype,
};

/// The collections and their key kinds.
const MG_COLLECTIONS: [&str; 4] = ["types", "oid", "str", "uuid"];

/// A one-member replica set; its URI and a client.
async fn mg_mongo() -> (ContainerAsync<GenericImage>, String, mongodb::Client) {
    let c = GenericImage::new("mongo", "8.0")
        .with_wait_for(WaitFor::message_on_stdout("Waiting for connections"))
        .with_exposed_port(27017.tcp())
        .with_cmd(["--replSet", "rs0", "--bind_ip_all"])
        .gate_owned()
        .start()
        .await
        .expect("start mongo");
    let port = c.get_host_port_ipv4(27017).await.unwrap();
    let uri = format!("mongodb://127.0.0.1:{port}/?directConnection=true");
    let client = mongodb::Client::with_uri_str(&uri).await.unwrap();
    client
        .database("admin")
        .run_command(bdoc! {"replSetInitiate": {
            "_id": "rs0", "members": [{"_id": 0, "host": "localhost:27017"}]
        }})
        .await
        .unwrap();
    for _ in 0..120 {
        let hello = client
            .database("admin")
            .run_command(bdoc! {"hello": 1})
            .await
            .unwrap();
        if hello.get_bool("isWritablePrimary").unwrap_or(false) {
            return (c, uri, client);
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    panic!("the replica set has no primary");
}

/// The value of each BSON type, by label.
fn mg_values() -> Vec<(&'static str, Bson)> {
    vec![
        ("int32", Bson::Int32(-7)),
        ("int64", Bson::Int64(9_007_199_254_740_993)),
        ("double", Bson::Double(1.5)),
        (
            "decimal128",
            Bson::Decimal128(
                "12345.678901234567890".parse::<Decimal128>().unwrap(),
            ),
        ),
        ("string", Bson::String("ünï \"q\" \n".into())),
        ("bool", Bson::Boolean(true)),
        (
            "date",
            Bson::DateTime(BsonDateTime::from_millis(1_767_225_600_123)),
        ),
        (
            "date_old",
            Bson::DateTime(BsonDateTime::from_millis(-62_135_596_800_000)),
        ),
        (
            "objectid",
            Bson::ObjectId(
                ObjectId::parse_str("6b35371ca7ef8a124b65b294").unwrap(),
            ),
        ),
        (
            "binary",
            Bson::Binary(Binary {
                subtype: BinarySubtype::Generic,
                bytes: vec![0, 1, 254, 255],
            }),
        ),
        (
            "uuid",
            Bson::Binary(Binary {
                subtype: BinarySubtype::Uuid,
                bytes: (0u8..16).collect(),
            }),
        ),
        ("null", Bson::Null),
        (
            "array",
            Bson::Array(vec![
                Bson::Int32(1),
                Bson::String("a".into()),
                Bson::Null,
            ]),
        ),
        (
            "nested",
            Bson::Document(bdoc! {"a": {"b": [1, 2]}, "z": 1.25}),
        ),
        (
            "regex",
            Bson::RegularExpression(Regex {
                pattern: "^a.c$".into(),
                options: "i".into(),
            }),
        ),
        (
            "timestamp",
            Bson::Timestamp(BsonTimestamp {
                time: 1_700_000_000,
                increment: 3,
            }),
        ),
    ]
}

/// The documents of `coll` for `phase` (`snap` or `cdc`): each with its
/// label, phase and value, and an `_id` of the collection's key kind.
fn mg_docs(coll: &str, phase: &str) -> Vec<BsonDoc> {
    let base: i64 = if phase == "snap" { 0 } else { 1_000 };
    let id = |n: i64| -> Bson {
        match coll {
            "types" => Bson::Int64(base + n),
            "oid" => Bson::ObjectId(ObjectId::new()),
            "str" => Bson::String(format!("{phase}-{n}")),
            _ => Bson::Binary(Binary {
                subtype: BinarySubtype::Uuid,
                bytes: {
                    let mut b = [0u8; 16];
                    b[..8].copy_from_slice(&(base + n).to_be_bytes());
                    b.to_vec()
                },
            }),
        }
    };
    let values = if coll == "types" {
        mg_values()
    } else {
        mg_values().into_iter().take(3).collect()
    };
    values
        .into_iter()
        .enumerate()
        .map(|(n, (label, v))| {
            bdoc! {"_id": id(n as i64 + 1), "label": label, "phase": phase, "v": v}
        })
        .collect()
}

fn mg_spec(uri: &str, sink_yaml: &str, sink: Sink, coll: &str) -> PipelineSpec {
    let name = pipeline_name("mongo", sink, coll);
    let yaml = format!(
        r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata: {{name: {name}, tenant: {TENANT}}}
spec:
  source:
    type: mongodb
    config:
      id: {name}
      uri: "{uri}"
      collections: ["probe.{coll}"]
      snapshot: {{mode: initial}}
  processors: []
  sinks:{sink_yaml}
"#,
    );
    serde_yaml::from_str(&yaml).unwrap_or_else(|e| panic!("{e}: {yaml}"))
}

/// The after image of a record: its key column type tag and its document
/// (parsed when a sink carries it as text), without `_id`.
fn mg_after(rec: &Value) -> Option<(Value, Value)> {
    let after = rec["images"]
        .as_array()?
        .iter()
        .find(|img| img[0] == "after")
        .map(|img| img[1].clone())?;
    let key_type = after["_id"]["type"].clone();
    let doc = &after["document"]["value"];
    let mut doc: Value = match doc {
        Value::String(s) => serde_json::from_str(s).ok()?,
        other => other.clone(),
    };
    doc.as_object_mut()?.remove("_id");
    Some((key_type, doc))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "live: MongoDB, Kafka, Schema Registry and RustFS"]
async fn mongodb_documents_keep_parity_across_snapshot_cdc_and_sinks() {
    let i = infra().await;
    let (_m, uri, client) = mg_mongo().await;
    let db = client.database("probe");
    for coll in MG_COLLECTIONS {
        db.run_command(bdoc! {"create": coll, "changeStreamPreAndPostImages": {"enabled": true}})
            .await
            .unwrap();
        db.collection::<BsonDoc>(coll)
            .insert_many(mg_docs(coll, "snap"))
            .await
            .unwrap();
    }
    let backend: storage::ArcStorageBackend =
        Arc::new(storage::MemoryStorageBackend::new());
    let mgr = PipelineManager::with_backend(backend).await.unwrap();
    let mut names = Vec::new();
    for coll in MG_COLLECTIONS {
        for s in SINKS {
            let yaml = sink_yaml(
                i,
                s,
                &topic("mongo", s, coll),
                &s3_prefix("mongo", s, coll),
            )
            .await;
            mgr.start_pipeline(mg_spec(&uri, &yaml, s, coll))
                .await
                .expect("create");
            names.push((s, coll, pipeline_name("mongo", s, coll)));
        }
    }
    let deadline = Instant::now() + Duration::from_secs(180);
    for (_, _, name) in &names {
        loop {
            let st = mgr.get(name).await.map(|p| p.status).unwrap_or_default();
            assert_ne!(
                st,
                "failed",
                "{name} failed: {:?}",
                reasons(&mgr, name).await
            );
            if st == "running" {
                break;
            }
            assert!(Instant::now() < deadline, "{name} is {st}");
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }
    for coll in MG_COLLECTIONS {
        let c = db.collection::<BsonDoc>(coll);
        c.insert_many(mg_docs(coll, "cdc")).await.unwrap();
    }

    // Every pipeline sends every document twice (copied and changed).
    let mut failures = Vec::new();
    for (s, coll, name) in &names {
        let want = mg_docs(coll, "snap").len();
        let deadline = Instant::now() + Duration::from_secs(180);
        let recs = loop {
            let recs = records(i, "mongo", *s, coll).await;
            let afters: Vec<_> = recs.iter().filter_map(mg_after).collect();
            if afters.len() >= 2 * want || Instant::now() >= deadline {
                break recs;
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        };
        // An int64 key is a 64-bit integer in every typed sink (JSON writes
        // 64-bit integers as strings by default: `wide_integers`).
        if *coll == "types" {
            let want = match s {
                Sink::Json => "string",
                Sink::Avro => "long",
                Sink::Protobuf => "int64",
                Sink::Parquet | Sink::ParquetLegacy => "Int64",
            };
            let got: BTreeSet<String> = recs
                .iter()
                .filter_map(mg_after)
                .map(|(t, _)| t.as_str().unwrap_or_default().to_string())
                .collect();
            if got != BTreeSet::from([want.to_string()]) {
                failures.push(format!(
                    "{name}: the int64 _id is typed {got:?}, want {want}"
                ));
            }
        }
        let mut by: BTreeMap<(String, String), Vec<(Value, Value)>> =
            BTreeMap::new();
        for (key_type, doc) in recs.iter().filter_map(mg_after) {
            let label = doc["label"].as_str().unwrap_or_default().to_string();
            let phase = doc["phase"].as_str().unwrap_or_default().to_string();
            let mut d = doc.clone();
            d.as_object_mut().unwrap().remove("phase");
            by.entry((label, phase)).or_default().push((key_type, d));
        }
        for d in mg_docs(coll, "snap") {
            let label = d.get_str("label").unwrap().to_string();
            let snap = by.get(&(label.clone(), "snap".into()));
            let cdc = by.get(&(label.clone(), "cdc".into()));
            match (snap.and_then(|v| v.first()), cdc.and_then(|v| v.first())) {
                (Some(a), Some(b)) if a == b => {}
                (a, b) => failures.push(format!(
                    "{name} {label}: copied {a:?}, changed {b:?}; incidents {:?}",
                    reasons(&mgr, name).await
                )),
            }
        }
    }
    assert!(
        failures.is_empty(),
        "{} differences:\n{}",
        failures.len(),
        failures.join("\n")
    );
}
