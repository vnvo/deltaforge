//! Type parity, part: PostgreSQL tables of the same name in two schemas. The suite description and how to run it
//! are in `type_parity_mysql_e2e.rs`; the shared code is in
//! `type_parity/common.rs`.
// Each part uses a part of the shared code.
#![allow(dead_code, unused_imports)]

const KAFKA_HOST_PORT: u16 = 9414;

include!("type_parity/common.rs");

/// Two schemas of one database hold identically named tables with the same
/// DDL. Snapshot and CDC events keep them apart everywhere: `source.db` is
/// the database and `source.schema` the schema; each table has its own
/// schema versions; routing (Kafka topics templated by schema), Avro record
/// names and subjects, and S3 partitions and objects never mix them.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "live: PostgreSQL, Kafka, Schema Registry and RustFS"]
async fn postgres_same_named_tables_in_two_schemas_keep_separate_identities() {
    let _ = out_dir();
    let i = infra().await;
    let schemas = ["ident_a", "ident_b"];
    let mut sql = Sql::new(Engine::Postgres).await;
    for s in schemas {
        sql.run(&format!("CREATE SCHEMA {s}"), false).await;
        sql.run(
            &format!("CREATE TABLE {s}.t (id BIGINT PRIMARY KEY, v TEXT)"),
            false,
        )
        .await;
        // `v` is TOAST-capable; the Avro and Parquet sinks need complete
        // rows.
        sql.run(&format!("ALTER TABLE {s}.t REPLICA IDENTITY FULL"), false)
            .await;
        sql.run(&format!("INSERT INTO {s}.t VALUES (1, '{s}')"), false)
            .await;
    }
    sql.run(
        "CREATE PUBLICATION pub_ident FOR TABLE ident_a.t, ident_b.t",
        false,
    )
    .await;
    sources::postgres::postgres_publication::register(
        &pg_client().await,
        &["pub_ident".to_string()],
    )
    .await
    .expect("register");

    let backend: storage::ArcStorageBackend =
        Arc::new(storage::MemoryStorageBackend::new());
    let mgr = Arc::new(PipelineManager::with_backend(backend).await.unwrap());
    let topic_of = |sink: Sink, schema: &str| {
        format!("probe-ident-{}-{schema}-t", sink.name())
    };
    let prefix_of = |sink: Sink| format!("probe/ident/{}", sink.name());
    for sink in SINKS {
        let name = format!("p-ident-{}", sink.name());
        let sinks = sink_yaml(
            i,
            sink,
            &format!(
                "probe-ident-{}-${{source.schema}}-${{source.table}}",
                sink.name()
            ),
            &prefix_of(sink),
        )
        .await;
        let yaml = format!(
            r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata: {{name: {name}, tenant: {TENANT}}}
spec:
  source:
    type: postgres
    config:
      id: {name}
      dsn: "{dsn}"
      slot: {slot}
      publication: pub_ident
      tables: ["ident_a.t", "ident_b.t"]
      snapshot: {{mode: initial}}
  processors: []
  sinks:{sinks}
"#,
            dsn = pg_dsn().await,
            slot = name.replace('-', "_"),
        );
        mgr.start_pipeline(serde_yaml::from_str(&yaml).unwrap())
            .await
            .expect("create");
    }

    // Snapshot rows (id 1) first, then CDC rows (id 2).
    let records_of = async |sink: Sink, schema: &str| -> Vec<Value> {
        match sink {
            Sink::Json | Sink::Avro | Sink::Protobuf => {
                kafka_records(i, &topic_of(sink, schema), sink).await
            }
            _ => parquet_records(i, &prefix_of(sink))
                .await
                .0
                .into_iter()
                .filter(|r| r["source"]["schema"] == schema)
                .collect(),
        }
    };
    let deadline = Instant::now() + Duration::from_secs(240);
    let mut inserted = false;
    let mut failures = Vec::new();
    'wait: loop {
        let mut complete = true;
        for sink in SINKS {
            for schema in schemas {
                let ids: BTreeSet<i64> = records_of(sink, schema)
                    .await
                    .iter()
                    .filter_map(rec_id)
                    .collect();
                complete &= ids.contains(&1) && (!inserted || ids.contains(&2));
            }
        }
        if complete && inserted {
            break 'wait;
        }
        if complete {
            for s in schemas {
                sql.run(&format!("INSERT INTO {s}.t VALUES (2, '{s}')"), false)
                    .await;
            }
            inserted = true;
        }
        if Instant::now() > deadline {
            failures.push(format!(
                "not every sink delivered both schemas' rows (inserted: {inserted})"
            ));
            break 'wait;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    let mut refs: BTreeMap<&str, BTreeSet<(String, u64)>> = BTreeMap::new();
    for sink in SINKS {
        for schema in schemas {
            let ctx = format!("{} {schema}", sink.name());
            for r in records_of(sink, schema).await {
                // Every row is its own schema's.
                let v = r["images"]
                    .as_array()
                    .and_then(|imgs| imgs.iter().find(|img| img[0] == "after"))
                    .map(|img| img[1]["v"]["value"].clone());
                if v != Some(json!(schema)) {
                    failures
                        .push(format!("{ctx}: a row of another table: {v:?}"));
                }
                match sink {
                    Sink::Json => {
                        let src = &r["raw"]["source"];
                        if src["db"] != "postgres" || src["schema"] != schema {
                            failures.push(format!(
                                "{ctx}: source.db {} source.schema {}, expected \
                                 postgres and {schema}",
                                src["db"], src["schema"]
                            ));
                        }
                        let fp =
                            r["raw"]["schema_version"].as_str().unwrap_or("");
                        let seq =
                            r["raw"]["schema_sequence"].as_u64().unwrap_or(0);
                        refs.entry(schema)
                            .or_default()
                            .insert((fp.into(), seq));
                    }
                    Sink::Avro => {
                        // The relation's escaped database, schema and table.
                        let (path, table) =
                            deltaforge_core::relation::avro_path(
                                "postgres", schema, "t",
                            );
                        let want = format!(".{path}.{table}");
                        let ns =
                            r["schema"]["namespace"].as_str().unwrap_or("");
                        if !ns.ends_with(&want) {
                            failures.push(format!(
                                "{ctx}: Avro namespace {ns} does not end with {want}"
                            ));
                        }
                    }
                    Sink::Protobuf => {
                        // The Avro namespace is the Protobuf package.
                        let (path, table) =
                            deltaforge_core::relation::avro_path(
                                "postgres", schema, "t",
                            );
                        let want = format!(".{path}.{table}");
                        let package =
                            r["schema"]["package"].as_str().unwrap_or("");
                        if !package.ends_with(&want) {
                            failures.push(format!(
                                "{ctx}: Protobuf package {package} does not end with {want}"
                            ));
                        }
                    }
                    Sink::Parquet | Sink::ParquetLegacy => {
                        if r["source"]["db"] != "postgres" {
                            failures.push(format!(
                                "{ctx}: source_db {}",
                                r["source"]["db"]
                            ));
                        }
                        let object = r["object"].as_str().unwrap_or("");
                        if sink == Sink::ParquetLegacy
                            && !object.contains(&format!(
                                "database=postgres/namespace={schema}/table=t/"
                            ))
                        {
                            failures.push(format!(
                                "{ctx}: object {object} outside its namespace partition"
                            ));
                        }
                    }
                }
            }
        }
    }
    // Same DDL, separate tables: never one schema version.
    if let (Some(a), Some(b)) = (refs.get("ident_a"), refs.get("ident_b"))
        && !a.is_disjoint(b)
    {
        failures.push(format!(
            "the two tables share a schema version: {a:?} {b:?}"
        ));
    }
    if refs.len() != 2 {
        failures.push(format!("schema references of {} tables", refs.len()));
    }
    // A durable object holds one table: its rows share one schema.
    let mut by_object: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for r in parquet_records(i, &prefix_of(Sink::Parquet)).await.0 {
        by_object
            .entry(r["object"].as_str().unwrap_or("").to_string())
            .or_default()
            .insert(r["source"]["schema"].to_string());
    }
    for (object, schemas) in by_object {
        if schemas.len() != 1 {
            failures.push(format!("object {object} mixes tables: {schemas:?}"));
        }
    }
    for sink in SINKS {
        mgr.delete(&format!("p-ident-{}", sink.name())).await.ok();
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
