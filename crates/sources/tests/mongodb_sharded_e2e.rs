//! The MongoDB source against a sharded cluster (MongoDB 8.0): a config
//! server, two shards and `mongos`, each a container on one network. Fixed
//! container names: the suite runs alone (serial lane), one test at a time.
//!
//! Run with:
//! ```bash
//! cargo test -p sources --test mongodb_sharded_e2e -- --include-ignored --test-threads=1
//! ```

mod test_common;

use std::sync::Arc;
use std::time::Duration;

use checkpoints::{CheckpointStore, MemCheckpointStore};
use deltaforge_config::{BeforeImages, JsonMode};
use deltaforge_core::canonical::CanonicalValue;
use deltaforge_core::{Op, Source, SourceHandle, SourceItem};
use gate_ownership::GateOwned;
use mongodb::Client;
use mongodb::bson::{Document, doc};
use sources::mongodb::checkpoint;
use sources::mongodb::source::MongodbSource;
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};
use tokio::sync::mpsc::Receiver;
use tokio::time::timeout;

const TAG: &str = "8.0";
const NET: &str = "df-mongo-shard-net";

/// A sharded cluster reached through `mongos`.
struct Cluster {
    uri: String,
    client: Client,
    _containers: Vec<ContainerAsync<GenericImage>>,
}

/// A container of the cluster on [`NET`], named `name`.
async fn node(name: &str, args: &[&str]) -> ContainerAsync<GenericImage> {
    let mut cmd: Vec<String> = args.iter().map(|s| s.to_string()).collect();
    cmd.push("--bind_ip_all".into());
    GenericImage::new("mongo", TAG)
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

/// A client of a container's mapped port.
async fn direct(c: &ContainerAsync<GenericImage>) -> Client {
    let port = c.get_host_port_ipv4(27017).await.unwrap();
    Client::with_uri_str(format!(
        "mongodb://127.0.0.1:{port}/?directConnection=true"
    ))
    .await
    .unwrap()
}

/// Initiate a one-member replica set `set` whose member is `host` (its
/// network name), and wait for its primary.
async fn initiate(c: &ContainerAsync<GenericImage>, set: &str, host: &str) {
    let client = direct(c).await;
    let admin = client.database("admin");
    let mut cfg = doc! {
        "_id": set,
        "members": [{"_id": 0, "host": format!("{host}:27017")}],
    };
    if set == "cfg" {
        cfg.insert("configsvr", true);
    }
    admin
        .run_command(doc! {"replSetInitiate": cfg})
        .await
        .unwrap_or_else(|e| panic!("initiate {set}: {e}"));
    for _ in 0..240 {
        let hello = admin.run_command(doc! {"hello": 1}).await.unwrap();
        if hello.get_bool("isWritablePrimary").unwrap_or(false) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    panic!("replica set {set} has no primary");
}

/// The cluster: config server `cfg`, shards `sa` and `sb`, and `mongos`.
async fn cluster() -> Cluster {
    let cfg = node(
        "df-mongo-shard-cfg",
        &["--configsvr", "--replSet", "cfg", "--port", "27017"],
    )
    .await;
    initiate(&cfg, "cfg", "df-mongo-shard-cfg").await;
    let mut shards = Vec::new();
    for (name, set) in [("df-mongo-shard-a", "sa"), ("df-mongo-shard-b", "sb")]
    {
        let c =
            node(name, &["--shardsvr", "--replSet", set, "--port", "27017"])
                .await;
        initiate(&c, set, name).await;
        shards.push(c);
    }
    let s = GenericImage::new("mongo", TAG)
        .with_entrypoint("mongos")
        .with_wait_for(WaitFor::message_on_stdout("Waiting for connections"))
        .with_exposed_port(27017.tcp())
        .with_network(NET)
        .with_container_name("df-mongo-shard-s")
        .with_cmd([
            "--configdb",
            "cfg/df-mongo-shard-cfg:27017",
            "--bind_ip_all",
            "--port",
            "27017",
        ])
        .gate_owned()
        .start()
        .await
        .expect("start mongos");
    let port = s.get_host_port_ipv4(27017).await.unwrap();
    let uri = format!("mongodb://127.0.0.1:{port}/");
    let client = Client::with_uri_str(&uri).await.unwrap();
    for (set, name) in [("sa", "df-mongo-shard-a"), ("sb", "df-mongo-shard-b")]
    {
        client
            .database("admin")
            .run_command(
                doc! {"addShard": format!("{set}/{name}:27017"), "name": set},
            )
            .await
            .unwrap_or_else(|e| panic!("addShard {set}: {e}"));
    }
    let mut containers = vec![cfg];
    containers.extend(shards);
    containers.push(s);
    Cluster {
        uri,
        client,
        _containers: containers,
    }
}

/// Shard `db.coll` on `{region: 1}` with pre- and post-images on: region
/// below 0 on shard `sa`, 0 and above on shard `sb`.
async fn shard_coll(client: &Client, db: &str, coll: &str) {
    let ns = format!("{db}.{coll}");
    client
        .database(db)
        .run_command(doc! {"create": coll, "changeStreamPreAndPostImages": {"enabled": true}})
        .await
        .unwrap();
    let admin = client.database("admin");
    admin
        .run_command(doc! {"shardCollection": &ns, "key": {"region": 1}})
        .await
        .unwrap();
    admin
        .run_command(doc! {"split": &ns, "middle": {"region": 0}})
        .await
        .unwrap();
    for (region, to) in [(-1, "sa"), (1, "sb")] {
        if let Err(e) = admin
            .run_command(
                doc! {"moveChunk": &ns, "find": {"region": region}, "to": to},
            )
            .await
        {
            assert!(
                e.to_string().contains("already"),
                "moveChunk to {to}: {e}"
            );
        }
    }
}

struct Harness {
    ckpt: Arc<dyn CheckpointStore>,
    collections: Vec<String>,
}

impl Harness {
    fn new(collections: &[&str]) -> Self {
        Self {
            ckpt: Arc::new(MemCheckpointStore::new().unwrap()),
            collections: collections.iter().map(|s| s.to_string()).collect(),
        }
    }

    fn source(&self, c: &Cluster) -> MongodbSource {
        MongodbSource {
            id: "mongo".into(),
            pipeline: "test".into(),
            tenant: "acme".into(),
            uri: c.uri.clone().into(),
            collections: self.collections.clone(),
            before_images: BeforeImages::Off,
            json_mode: JsonMode::Relaxed,
            snapshot: Default::default(),
            snapshot_cohort: Default::default(),
            backend: Arc::new(storage::MemoryStorageBackend::new()),
            lineage_seen: Default::default(),
        }
    }

    async fn start(&self, c: &Cluster) -> (SourceHandle, Receiver<SourceItem>) {
        let src = self.source(c);
        let (tx, rx) =
            test_common::committing_channel(&src, &self.ckpt, &src.id, 256);
        let handle = src.run(tx, Arc::clone(&self.ckpt)).await;
        timeout(Duration::from_secs(60), handle.ready.wait())
            .await
            .expect("the source is ready in 60 s");
        (handle, rx)
    }
}

/// A key or document value as JSON.
fn val(v: &CanonicalValue) -> serde_json::Value {
    use deltaforge_core::canonical::DbValue as D;
    match v {
        CanonicalValue::Db(D::Int { value, .. }) => serde_json::json!(value),
        CanonicalValue::Db(D::Text(s)) => serde_json::json!(s),
        CanonicalValue::Db(D::Json(j)) => {
            serde_json::from_str(j.as_str()).unwrap()
        }
        other => panic!("unexpected value {other:?}"),
    }
}

/// A row: its op, its key columns (name and value, in order) and `_id`.
#[derive(Debug, Clone, PartialEq)]
struct Row {
    op: Op,
    key: Vec<String>,
    region: serde_json::Value,
    id: serde_json::Value,
}

/// Rows until `n` rows arrived (transaction marks and boundaries skipped).
async fn rows(rx: &mut Receiver<SourceItem>, n: usize) -> Vec<Row> {
    let mut out = Vec::new();
    while out.len() < n {
        let item = timeout(Duration::from_secs(60), rx.recv())
            .await
            .expect("an item in 60 s")
            .expect("the source is running");
        if let SourceItem::Event(e) = item {
            let row = e.after.as_ref().or(e.before.as_ref()).expect("a row");
            out.push(Row {
                op: e.op,
                key: row
                    .iter()
                    .map(|(n, _)| n.to_string())
                    .filter(|n| n != "document")
                    .collect(),
                region: val(row.get("region").expect("region")),
                id: val(row.get("_id").expect("_id")),
            });
        }
    }
    out
}

#[tokio::test]
#[ignore = "needs docker"]
async fn a_sharded_collection_streams_through_mongos() {
    let c = cluster().await;
    shard_coll(&c.client, "shop", "orders").await;
    let h = Harness::new(&["shop.orders"]);
    let (_handle, mut rx) = h.start(&c).await;
    let orders = c.client.database("shop").collection::<Document>("orders");
    orders
        .insert_one(doc! {"_id": 1, "region": -1, "qty": 1})
        .await
        .unwrap();
    orders
        .insert_one(doc! {"_id": 2, "region": 1, "qty": 1})
        .await
        .unwrap();
    orders
        .update_one(doc! {"_id": 1, "region": -1}, doc! {"$set": {"qty": 2}})
        .await
        .unwrap();
    orders
        .update_one(doc! {"_id": 2, "region": 1}, doc! {"$set": {"qty": 2}})
        .await
        .unwrap();
    orders
        .delete_one(doc! {"_id": 1, "region": -1})
        .await
        .unwrap();
    let got = rows(&mut rx, 5).await;
    let ops: Vec<_> = got
        .iter()
        .map(|r| (r.op, r.id.clone(), r.region.clone()))
        .collect();
    use serde_json::json;
    assert_eq!(
        ops,
        vec![
            (Op::Create, json!(1), json!(-1)),
            (Op::Create, json!(2), json!(1)),
            (Op::Update, json!(1), json!(-1)),
            (Op::Update, json!(2), json!(1)),
            (Op::Delete, json!(1), json!(-1)),
        ]
    );
    for r in &got {
        assert_eq!(r.key, vec!["region".to_string(), "_id".to_string()]);
    }
    // The lineage is the cluster id.
    let version = c
        .client
        .database("config")
        .collection::<Document>("version")
        .find_one(doc! {})
        .await
        .unwrap()
        .unwrap();
    let cluster_id = version.get_object_id("clusterId").unwrap().to_hex();
    let mut stored = None;
    for _ in 0..40 {
        stored = h.ckpt.get_raw("mongo").await.unwrap();
        if stored.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    let cp = checkpoint::decode(&stored.expect("a stored checkpoint"))
        .expect("a MongoDB checkpoint");
    assert_eq!(cp.lineage, cluster_id);
}
