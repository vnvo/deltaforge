//! MongoDB into the PostgreSQL and MySQL database sinks through a real
//! pipeline (PipelineManager): the copy and the stream make the target
//! table equal to the collection, a restart applies nothing twice, a drop
//! empties the target, a key type change stops the sink, and a sharded
//! collection with shard key updates keeps one row per document.
//!
//! The sharded test uses fixed container names: the suite runs alone,
//! one test at a time.
//!
//! Run with:
//! ```bash
//! cargo test -p runner --test mongodb_db_sink_e2e -- --include-ignored --test-threads=1
//! ```

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use gate_ownership::GateOwned;
use mongodb::Client;
use mongodb::bson::{Document, doc, oid::ObjectId};
use rest_api::PipelineController;
use runner::pipeline_manager::PipelineManager;
use storage::{ArcStorageBackend, MemoryStorageBackend};
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};
use tokio::time::sleep;
use tokio_postgres::NoTls;

const PASS: &str = "pg";

// ---------------------------------------------------------------- MongoDB

/// A one-member replica set; its URI and a client.
async fn mongo() -> (ContainerAsync<GenericImage>, String, Client) {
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
    let client = Client::with_uri_str(&uri).await.unwrap();
    client
        .database("admin")
        .run_command(doc! {"replSetInitiate": {
            "_id": "rs0", "members": [{"_id": 0, "host": "localhost:27017"}]
        }})
        .await
        .unwrap();
    for _ in 0..120 {
        let hello = client
            .database("admin")
            .run_command(doc! {"hello": 1})
            .await
            .unwrap();
        if hello.get_bool("isWritablePrimary").unwrap_or(false) {
            return (c, uri, client);
        }
        sleep(Duration::from_millis(250)).await;
    }
    panic!("the replica set has no primary");
}

/// `shop.orders` with pre- and post-images on.
async fn orders(client: &Client) -> mongodb::Collection<Document> {
    client
        .database("shop")
        .run_command(doc! {"create": "orders", "changeStreamPreAndPostImages": {"enabled": true}})
        .await
        .unwrap();
    client.database("shop").collection::<Document>("orders")
}

/// The collection as `n` to `v`.
async fn source_rows(client: &Client) -> BTreeMap<i64, i64> {
    let mut cursor = client
        .database("shop")
        .collection::<Document>("orders")
        .find(doc! {})
        .await
        .unwrap();
    let mut out = BTreeMap::new();
    while cursor.advance().await.unwrap() {
        let d = cursor.deserialize_current().unwrap();
        out.insert(d.get_i64("n").unwrap(), d.get_i64("v").unwrap_or(0));
    }
    out
}

// ------------------------------------------------------------- PostgreSQL

async fn pg_client(port: u16, db: &str) -> tokio_postgres::Client {
    let dsn = format!(
        "host=127.0.0.1 port={port} user=postgres password={PASS} dbname={db} sslmode=disable"
    );
    let (c, conn) = tokio_postgres::connect(&dsn, NoTls).await.unwrap();
    tokio::spawn(async move {
        conn.await.ok();
    });
    c
}

async fn start_postgres() -> (ContainerAsync<GenericImage>, u16) {
    let c = GenericImage::new("postgres", "17")
        .with_wait_for(WaitFor::message_on_stderr("database system is ready"))
        .with_env_var("POSTGRES_PASSWORD", PASS)
        .gate_owned()
        .start()
        .await
        .expect("start postgres");
    let port = c.get_host_port_ipv4(5432).await.expect("pg port");
    sleep(Duration::from_secs(3)).await;
    pg_client(port, "postgres")
        .await
        .execute("CREATE DATABASE mirror", &[])
        .await
        .unwrap();
    (c, port)
}

/// The PostgreSQL target as `n` to `v`.
async fn pg_rows(c: &tokio_postgres::Client) -> BTreeMap<i64, i64> {
    c.query(
        "SELECT (document->>'n')::bigint, coalesce((document->>'v')::bigint, 0) \
         FROM public.orders",
        &[],
    )
    .await
    .map(|rows| rows.iter().map(|r| (r.get(0), r.get(1))).collect())
    .unwrap_or_default()
}

fn pg_sink(port: u16) -> String {
    format!(
        "    - type: postgres\n      config:\n        id: replica\n        dsn: \"host=127.0.0.1 port={port} user=postgres password={PASS} dbname=mirror sslmode=disable\"\n        table: \"public.${{table}}\""
    )
}

// ------------------------------------------------------------------ MySQL

async fn start_mysql() -> (ContainerAsync<GenericImage>, String) {
    let c = GenericImage::new("mysql", "8.4")
        .with_wait_for(WaitFor::message_on_stderr(
            "port: 3306  MySQL Community Server",
        ))
        .with_env_var("MYSQL_ROOT_PASSWORD", PASS)
        .gate_owned()
        .start()
        .await
        .expect("start mysql");
    let port = c.get_host_port_ipv4(3306).await.unwrap();
    let dsn =
        format!("mysql://root:{PASS}@127.0.0.1:{port}/?ssl-mode=DISABLED");
    my_exec(&dsn, &["CREATE DATABASE mirror"]).await;
    (c, dsn)
}

async fn my_exec(dsn: &str, stmts: &[&str]) {
    use mysql_async::prelude::Queryable;
    let mut c =
        mysql_async::Conn::new(sources::mysql::connect_opts(dsn).unwrap())
            .await
            .unwrap();
    for s in stmts {
        c.query_drop(*s)
            .await
            .unwrap_or_else(|e| panic!("{s}: {e}"));
    }
    c.disconnect().await.ok();
}

/// The MySQL target as `n` to `v`.
async fn my_rows(dsn: &str) -> BTreeMap<i64, i64> {
    use mysql_async::prelude::Queryable;
    let Ok(mut c) =
        mysql_async::Conn::new(sources::mysql::connect_opts(dsn).unwrap())
            .await
    else {
        return BTreeMap::new();
    };
    let rows: Vec<(i64, i64)> = c
        .query(
            "SELECT CAST(JSON_EXTRACT(document, '$.n') AS SIGNED), \
             COALESCE(CAST(JSON_EXTRACT(document, '$.v') AS SIGNED), 0) \
             FROM mirror.orders",
        )
        .await
        .unwrap_or_default();
    c.disconnect().await.ok();
    rows.into_iter().collect()
}

fn my_sink(dsn: &str) -> String {
    format!(
        "    - type: mysql\n      config:\n        id: replica\n        dsn: \"{dsn}\"\n        table: \"mirror.${{table}}\""
    )
}

// --------------------------------------------------------------- pipeline

fn spec(
    name: &str,
    uri: &str,
    snapshot: bool,
    sink: &str,
) -> deltaforge_config::PipelineSpec {
    let snapshot = if snapshot {
        "\n      snapshot: {mode: initial, chunk_size: 100}"
    } else {
        ""
    };
    let yaml = format!(
        r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata:
  name: {name}
  tenant: acme
spec:
  source:
    type: mongodb
    config:
      id: mg-src
      uri: "{uri}"
      collections: [shop.orders]{snapshot}
  processors: []
  sinks:
{sink}
  batch:
    max_events: 100
    max_ms: 50
"#
    );
    serde_yaml::from_str(&yaml).expect("pipeline spec")
}

async fn manager() -> PipelineManager {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("warn,sinks=info")
        .with_test_writer()
        .try_init();
    let backend: ArcStorageBackend = Arc::new(MemoryStorageBackend::new());
    PipelineManager::with_backend(backend).await.unwrap()
}

async fn until_running(mgr: &PipelineManager, name: &str) {
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let info = PipelineController::get(mgr, name).await.unwrap();
        assert_ne!(info.status, "failed", "{:?}", info.incidents);
        if info.status == "running" {
            return;
        }
        assert!(Instant::now() < deadline, "not running: {}", info.status);
        sleep(Duration::from_millis(200)).await;
    }
}

/// Wait until `target()` equals the collection.
async fn until_equal<F, Fut>(
    mgr: &PipelineManager,
    name: &str,
    client: &Client,
    target: F,
) where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = BTreeMap<i64, i64>>,
{
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let (s, d) = (source_rows(client).await, target().await);
        if s == d {
            return;
        }
        if Instant::now() >= deadline {
            let info = PipelineController::get(mgr, name).await.unwrap();
            panic!(
                "source {} rows, target {} rows; first difference {:?}; pipeline {} incidents {}",
                s.len(),
                d.len(),
                s.iter().find(|(k, v)| d.get(k) != Some(v)),
                info.status,
                serde_json::to_string(&info.incidents).unwrap_or_default()
            );
        }
        sleep(Duration::from_millis(300)).await;
    }
}

/// Inserts, updates, a replace and a delete on `shop.orders` (documents
/// with ObjectId `_id`, `n` 1..=500 before the start).
async fn changes(coll: &mongodb::Collection<Document>) {
    coll.update_many(doc! {"n": {"$lte": 10i64}}, doc! {"$set": {"v": 1i64}})
        .await
        .unwrap();
    coll.replace_one(doc! {"n": 20i64}, doc! {"n": 20i64, "v": 7i64})
        .await
        .unwrap();
    coll.delete_one(doc! {"n": 30i64}).await.unwrap();
    coll.insert_one(doc! {"_id": ObjectId::new(), "n": 1_000i64, "v": 3i64})
        .await
        .unwrap();
}

async fn fill(coll: &mongodb::Collection<Document>) {
    let docs: Vec<Document> = (1..=500i64)
        .map(|n| doc! {"_id": ObjectId::new(), "n": n, "v": 0i64})
        .collect();
    coll.insert_many(docs).await.unwrap();
}

// ------------------------------------------------------------------ tests

/// The copy and the stream make the PostgreSQL target equal to the
/// collection; after a stop and a resume no row write is applied twice.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires docker"]
async fn a_mongodb_collection_follows_into_postgres_exactly_once() -> Result<()>
{
    let (_m, uri, client) = mongo().await;
    let coll = orders(&client).await;
    fill(&coll).await;
    let (_pg, port) = start_postgres().await;
    let dst = pg_client(port, "mirror").await;
    let mgr = manager().await;
    mgr.start_pipeline(spec("mgpg", &uri, true, &pg_sink(port)))
        .await?;
    until_running(&mgr, "mgpg").await;
    until_equal(&mgr, "mgpg", &client, || pg_rows(&dst)).await;
    changes(&coll).await;
    until_equal(&mgr, "mgpg", &client, || pg_rows(&dst)).await;

    // Count every row write in the target from here on.
    dst.batch_execute(
        "CREATE TABLE writes (n bigint NOT NULL);
         INSERT INTO writes VALUES (0);
         CREATE FUNCTION count_write() RETURNS trigger AS $$
           BEGIN UPDATE writes SET n = n + 1; RETURN NULL; END $$ LANGUAGE plpgsql;
         CREATE TRIGGER count_write AFTER INSERT OR UPDATE OR DELETE ON public.orders
           FOR EACH ROW EXECUTE FUNCTION count_write();",
    )
    .await?;
    let writes = || async {
        dst.query_one("SELECT n FROM writes", &[])
            .await
            .unwrap()
            .get::<_, i64>(0)
    };
    coll.insert_one(doc! {"_id": ObjectId::new(), "n": 2_000i64})
        .await?;
    until_equal(&mgr, "mgpg", &client, || pg_rows(&dst)).await;
    assert_eq!(writes().await, 1);
    PipelineController::stop(&mgr, "mgpg").await?;
    sleep(Duration::from_secs(1)).await;
    PipelineController::resume(&mgr, "mgpg").await?;
    until_running(&mgr, "mgpg").await;
    coll.update_one(doc! {"n": 2_000i64}, doc! {"$set": {"v": 5i64}})
        .await?;
    until_equal(&mgr, "mgpg", &client, || pg_rows(&dst)).await;
    assert_eq!(writes().await, 2, "one write per source change");
    mgr.delete("mgpg").await?;
    Ok(())
}

/// The copy and the stream into the MySQL target.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires docker"]
async fn a_mongodb_collection_follows_into_mysql() -> Result<()> {
    let (_m, uri, client) = mongo().await;
    let coll = orders(&client).await;
    fill(&coll).await;
    let (_my, dsn) = start_mysql().await;
    let mgr = manager().await;
    mgr.start_pipeline(spec("mgmy", &uri, true, &my_sink(&dsn)))
        .await?;
    until_running(&mgr, "mgmy").await;
    until_equal(&mgr, "mgmy", &client, || my_rows(&dsn)).await;
    changes(&coll).await;
    until_equal(&mgr, "mgmy", &client, || my_rows(&dsn)).await;
    mgr.delete("mgmy").await?;
    Ok(())
}

/// A drop of the collection empties the target table.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires docker"]
async fn a_drop_empties_the_target() -> Result<()> {
    let (_m, uri, client) = mongo().await;
    let coll = orders(&client).await;
    let (_pg, port) = start_postgres().await;
    let dst = pg_client(port, "mirror").await;
    let mgr = manager().await;
    mgr.start_pipeline(spec("mgdrop", &uri, false, &pg_sink(port)))
        .await?;
    until_running(&mgr, "mgdrop").await;
    for n in 1..=5i64 {
        coll.insert_one(doc! {"_id": ObjectId::new(), "n": n})
            .await?;
    }
    until_equal(&mgr, "mgdrop", &client, || pg_rows(&dst)).await;
    coll.drop().await?;
    until_equal(&mgr, "mgdrop", &client, || pg_rows(&dst)).await;
    mgr.delete("mgdrop").await?;
    Ok(())
}

/// Integer `_id` documents, then one string `_id`: the key type changes, the
/// PostgreSQL sink stops, and the target holds every integer document once.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires docker"]
async fn a_key_type_change_stops_the_sink() -> Result<()> {
    let (_m, uri, client) = mongo().await;
    let coll = orders(&client).await;
    let (_pg, port) = start_postgres().await;
    let dst = pg_client(port, "mirror").await;
    let mgr = manager().await;
    mgr.start_pipeline(spec("mgkey", &uri, false, &pg_sink(port)))
        .await?;
    until_running(&mgr, "mgkey").await;
    for n in 1..=3i64 {
        coll.insert_one(doc! {"_id": n, "n": n}).await?;
    }
    until_equal(&mgr, "mgkey", &client, || pg_rows(&dst)).await;
    coll.insert_one(doc! {"_id": "four", "n": 4i64}).await?;
    let deadline = Instant::now() + Duration::from_secs(90);
    loop {
        let info = PipelineController::get(&mgr, "mgkey").await.unwrap();
        let incidents =
            serde_json::to_string(&info.incidents).unwrap_or_default();
        if info.status == "failed" || incidents.contains("schema") {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the sink goes on: {} {incidents}",
            info.status
        );
        sleep(Duration::from_millis(300)).await;
    }
    let held = pg_rows(&dst).await;
    assert_eq!(held, (1..=3).map(|n| (n, 0)).collect::<BTreeMap<_, _>>());
    mgr.delete("mgkey").await.ok();
    Ok(())
}

// ------------------------------------------------------------ sharded set

const NET: &str = "df-mongo-dbsink-net";

async fn node(name: &str, args: &[&str]) -> ContainerAsync<GenericImage> {
    let mut cmd: Vec<String> = args.iter().map(|s| s.to_string()).collect();
    cmd.push("--bind_ip_all".into());
    GenericImage::new("mongo", "8.0")
        .with_wait_for(WaitFor::message_on_stdout("Waiting for connections"))
        .with_exposed_port(27017.tcp())
        .with_network(NET)
        .with_container_name(name)
        .with_cmd(cmd)
        .gate_owned()
        .start()
        .await
        .unwrap_or_else(|e| panic!("start {name}: {e}"))
}

async fn initiate(c: &ContainerAsync<GenericImage>, set: &str, host: &str) {
    let port = c.get_host_port_ipv4(27017).await.unwrap();
    let client = Client::with_uri_str(format!(
        "mongodb://127.0.0.1:{port}/?directConnection=true"
    ))
    .await
    .unwrap();
    let admin = client.database("admin");
    let mut cfg = doc! {"_id": set, "members": [{"_id": 0, "host": format!("{host}:27017")}]};
    if set == "cfg" {
        cfg.insert("configsvr", true);
    }
    admin
        .run_command(doc! {"replSetInitiate": cfg})
        .await
        .unwrap();
    for _ in 0..240 {
        let hello = admin.run_command(doc! {"hello": 1}).await.unwrap();
        if hello.get_bool("isWritablePrimary").unwrap_or(false) {
            return;
        }
        sleep(Duration::from_millis(250)).await;
    }
    panic!("replica set {set} has no primary");
}

/// A sharded cluster (config server, two shards, mongos) with
/// `shop.orders` sharded on `{region: 1}`: region below 0 on shard `sa`.
async fn sharded() -> (Vec<ContainerAsync<GenericImage>>, String, Client) {
    let cfg = node(
        "df-dbsink-cfg",
        &["--configsvr", "--replSet", "cfg", "--port", "27017"],
    )
    .await;
    initiate(&cfg, "cfg", "df-dbsink-cfg").await;
    let mut all = vec![cfg];
    for (name, set) in [("df-dbsink-a", "sa"), ("df-dbsink-b", "sb")] {
        let c =
            node(name, &["--shardsvr", "--replSet", set, "--port", "27017"])
                .await;
        initiate(&c, set, name).await;
        all.push(c);
    }
    let s = GenericImage::new("mongo", "8.0")
        .with_entrypoint("mongos")
        .with_wait_for(WaitFor::message_on_stdout("Waiting for connections"))
        .with_exposed_port(27017.tcp())
        .with_network(NET)
        .with_container_name("df-dbsink-s")
        .with_cmd([
            "--configdb",
            "cfg/df-dbsink-cfg:27017",
            "--bind_ip_all",
            "--port",
            "27017",
        ])
        .gate_owned()
        .start()
        .await
        .expect("start mongos");
    let port = s.get_host_port_ipv4(27017).await.unwrap();
    all.push(s);
    let uri = format!("mongodb://127.0.0.1:{port}/");
    let client = Client::with_uri_str(&uri).await.unwrap();
    let admin = client.database("admin");
    for (set, name) in [("sa", "df-dbsink-a"), ("sb", "df-dbsink-b")] {
        admin
            .run_command(
                doc! {"addShard": format!("{set}/{name}:27017"), "name": set},
            )
            .await
            .unwrap();
    }
    orders(&client).await;
    admin
        .run_command(
            doc! {"shardCollection": "shop.orders", "key": {"region": 1}},
        )
        .await
        .unwrap();
    admin
        .run_command(doc! {"split": "shop.orders", "middle": {"region": 0}})
        .await
        .unwrap();
    for (region, to) in [(-1, "sa"), (1, "sb")] {
        if let Err(e) = admin
            .run_command(doc! {"moveChunk": "shop.orders", "find": {"region": region}, "to": to})
            .await
        {
            assert!(e.to_string().contains("already"), "moveChunk: {e}");
        }
    }
    (all, uri, client)
}

/// A sharded collection into PostgreSQL: key `(region, _id)`; a shard key
/// update on one shard and one across shards keep one row per document.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires docker"]
async fn a_sharded_collection_follows_into_postgres() -> Result<()> {
    let (_set, uri, client) = sharded().await;
    let coll = client.database("shop").collection::<Document>("orders");
    let (_pg, port) = start_postgres().await;
    let dst = pg_client(port, "mirror").await;
    let mgr = manager().await;
    mgr.start_pipeline(spec("mgsh", &uri, false, &pg_sink(port)))
        .await?;
    until_running(&mgr, "mgsh").await;
    for n in 1..=6i64 {
        let region = if n % 2 == 0 { 1 } else { -2 };
        coll.insert_one(doc! {"_id": n, "region": region, "n": n})
            .await?;
    }
    until_equal(&mgr, "mgsh", &client, || pg_rows(&dst)).await;
    // On one shard: -2 to -3. Across shards: -2 to 2.
    coll.update_one(
        doc! {"_id": 1i64, "region": -2},
        doc! {"$set": {"region": -3}},
    )
    .await?;
    coll.update_one(
        doc! {"_id": 3i64, "region": -2},
        doc! {"$set": {"region": 2}},
    )
    .await?;
    coll.update_one(
        doc! {"_id": 6i64, "region": 1},
        doc! {"$set": {"v": 9i64}},
    )
    .await?;
    until_equal(&mgr, "mgsh", &client, || pg_rows(&dst)).await;
    let keys: Vec<(i64, i64)> = dst
        .query("SELECT region, _id FROM public.orders ORDER BY _id", &[])
        .await?
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect();
    assert_eq!(keys, [(-3, 1), (1, 2), (2, 3), (1, 4), (-2, 5), (1, 6)]);
    mgr.delete("mgsh").await?;
    Ok(())
}
