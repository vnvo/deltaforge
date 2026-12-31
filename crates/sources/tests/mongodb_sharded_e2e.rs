//! The MongoDB source against a sharded cluster (MongoDB 8.0): a config
//! server, two shards and `mongos`, each a container on one network. Fixed
//! container names: the suite runs alone (serial lane), one test at a time.
//!
//! Run with:
//! ```bash
//! cargo test -p sources --test mongodb_sharded_e2e -- --include-ignored --test-threads=1
//! ```

mod test_common;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use checkpoints::{CheckpointStore, MemCheckpointStore};
use deltaforge_config::{BeforeImages, JsonMode, SnapshotCfg, SnapshotMode};
use deltaforge_core::canonical::CanonicalValue;
use deltaforge_core::incident::ReasonCode;
use deltaforge_core::{
    Event, Op, Source, SourceError, SourceHandle, SourceItem,
};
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
    backend: storage::ArcStorageBackend,
    collections: Vec<String>,
}

/// An online initial snapshot in chunks of `chunk_size`, two lanes.
fn online(chunk_size: usize) -> SnapshotCfg {
    SnapshotCfg {
        mode: SnapshotMode::Initial,
        chunk_size,
        max_parallel_tables: 2,
        ..Default::default()
    }
}

impl Harness {
    fn new(collections: &[&str]) -> Self {
        Self {
            ckpt: Arc::new(MemCheckpointStore::new().unwrap()),
            backend: Arc::new(storage::MemoryStorageBackend::new()),
            collections: collections.iter().map(|s| s.to_string()).collect(),
        }
    }

    async fn source(
        &self,
        c: &Cluster,
        snapshot: SnapshotCfg,
    ) -> MongodbSource {
        MongodbSource {
            id: "mongo".into(),
            pipeline: "test".into(),
            tenant: "acme".into(),
            uri: c.uri.clone().into(),
            collections: self.collections.clone(),
            before_images: BeforeImages::Off,
            json_mode: JsonMode::Relaxed,
            snapshot,
            snapshot_cohort: Default::default(),
            backend: Arc::clone(&self.backend),
            lineage_seen: Default::default(),
            registry: storage::DurableSchemaRegistry::new(Arc::clone(
                &self.backend,
            ))
            .await
            .unwrap(),
            registry_scope: sources::registry_scope::SharedRegistryScope::new(
                "mongo",
            ),
        }
    }

    /// Start a run with no snapshot and wait until it is ready.
    async fn start(&self, c: &Cluster) -> (SourceHandle, Receiver<SourceItem>) {
        let (handle, rx) = self.run(c, SnapshotCfg::default()).await;
        timeout(Duration::from_secs(60), handle.ready.wait())
            .await
            .expect("the source is ready in 60 s");
        (handle, rx)
    }

    /// Start a run (each boundary committed as a sink would).
    async fn run(
        &self,
        c: &Cluster,
        snapshot: SnapshotCfg,
    ) -> (SourceHandle, Receiver<SourceItem>) {
        let src = self.source(c, snapshot).await;
        let (tx, rx) =
            test_common::committing_channel(&src, &self.ckpt, &src.id, 256);
        (src.run(tx, Arc::clone(&self.ckpt)).await, rx)
    }

    /// The end of a run that stops by itself.
    async fn stopped(
        &self,
        c: &Cluster,
        snapshot: SnapshotCfg,
    ) -> deltaforge_core::SourceResult<()> {
        let (handle, mut rx) = self.run(c, snapshot).await;
        let drain =
            tokio::spawn(async move { while rx.recv().await.is_some() {} });
        let end = timeout(Duration::from_secs(120), handle.join)
            .await
            .expect("the source stops by itself")
            .expect("the task ends");
        drain.abort();
        end
    }

    async fn state(&self) -> Option<(String, u64)> {
        test_common::snapshot_state(&self.backend, "mongo").await
    }
}

fn reason(e: &SourceError) -> Option<ReasonCode> {
    match e {
        SourceError::Incident { draft, .. } => Some(draft.reason_code),
        _ => None,
    }
}

async fn stop(handle: SourceHandle) {
    handle.cancel.cancel();
    let _ = timeout(Duration::from_secs(30), handle.join).await;
}

/// Events until `until` holds for them, or `dur` passes.
async fn collect_until(
    rx: &mut Receiver<SourceItem>,
    dur: Duration,
    until: impl Fn(&[Event]) -> bool,
) -> Vec<Event> {
    let mut events = Vec::new();
    let deadline = Instant::now() + dur;
    while Instant::now() < deadline {
        if let Ok(Some(SourceItem::Event(e))) =
            timeout(Duration::from_millis(100), rx.recv()).await
        {
            events.push(*e);
            if until(&events) {
                return events;
            }
        }
    }
    events
}

/// A row's `_id` (an integer) and the document's `v`.
fn id_v(e: &Event) -> Option<(i64, Option<i64>)> {
    let row = e.after.as_ref().or(e.before.as_ref())?;
    let id = test_common::row_view(row).get("_id")?.as_i64()?;
    let v = e.after.as_ref().and_then(|r| {
        let doc = test_common::row_view(r).get("document")?.clone();
        let doc = match doc {
            serde_json::Value::String(s) => serde_json::from_str(&s).ok()?,
            other => other,
        };
        doc.get("v")?.as_i64()
    });
    Some((id, v))
}

/// A row's key column names (all but `document`), in order.
fn key_names(e: &Event) -> Vec<String> {
    e.after
        .as_ref()
        .or(e.before.as_ref())
        .map(|r| {
            r.iter()
                .map(|(n, _)| n.to_string())
                .filter(|n| n != "document")
                .collect()
        })
        .unwrap_or_default()
}

/// Apply `events` in order: per `_id`, the `v` a sink holds.
fn apply(held: &mut BTreeMap<i64, i64>, events: &[Event]) {
    for e in events {
        match e.op {
            Op::Truncate => held.clear(),
            Op::Delete => {
                if let Some((id, _)) = id_v(e) {
                    held.remove(&id);
                }
            }
            _ => {
                if let Some((id, Some(v))) = id_v(e) {
                    held.insert(id, v);
                }
            }
        }
    }
}

/// The documents of `shop.orders`: `_id` to `v`.
async fn values(c: &Cluster) -> BTreeMap<i64, i64> {
    let mut cursor = c
        .client
        .database("shop")
        .collection::<Document>("orders")
        .find(doc! {})
        .await
        .unwrap();
    let mut out = BTreeMap::new();
    while cursor.advance().await.unwrap() {
        let d = cursor.deserialize_current().unwrap();
        out.insert(d.get_i64("_id").unwrap(), d.get_i64("v").unwrap_or(0));
    }
    out
}

/// `n` documents with `_id` 1..=n (i64), `v` 0, alternately on each shard.
async fn fill(c: &Cluster, n: i64) -> mongodb::Collection<Document> {
    let orders = c.client.database("shop").collection::<Document>("orders");
    let docs: Vec<Document> = (1..=n)
        .map(|i| doc! {"_id": i, "region": if i % 2 == 0 { 1 } else { -1 }, "v": 0i64})
        .collect();
    orders.insert_many(docs).await.unwrap();
    orders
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

/// Transactions that write on both shards (each part has its shard's commit
/// time): each transaction's rows arrive inside one source transaction.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs docker"]
async fn a_transaction_over_two_shards_arrives_whole() {
    let c = cluster().await;
    shard_coll(&c.client, "shop", "orders").await;
    let h = Harness::new(&["shop.orders"]);
    let (_handle, mut rx) = h.start(&c).await;
    let orders = c.client.database("shop").collection::<Document>("orders");
    const TXNS: i64 = 30;
    for t in 0..TXNS {
        let mut s = c.client.start_session().await.unwrap();
        s.start_transaction().await.unwrap();
        for region in [-1, 1] {
            orders
                .insert_one(doc! {"_id": t * 2 + i64::from(region > 0), "region": region, "t": t})
                .session(&mut s)
                .await
                .unwrap();
        }
        s.commit_transaction().await.unwrap();
    }
    // Per transaction mark: the ids of the transaction rows it holds.
    let mut groups: Vec<Vec<i64>> = Vec::new();
    let mut open: Option<Vec<i64>> = None;
    let mut txn_rows = 0;
    let deadline = Instant::now() + Duration::from_secs(120);
    while txn_rows < TXNS * 2 {
        assert!(Instant::now() < deadline, "{txn_rows} transaction rows");
        let Ok(Some(item)) = timeout(Duration::from_secs(5), rx.recv()).await
        else {
            continue;
        };
        match item {
            SourceItem::TxBegin { .. } => open = Some(Vec::new()),
            SourceItem::TxCommit { .. } => groups.extend(open.take()),
            SourceItem::Event(e) => {
                let (id, _) = id_v(&e).expect("an integer _id");
                if id < 10_000 {
                    txn_rows += 1;
                    open.as_mut().expect("a row inside a transaction").push(id);
                }
            }
            _ => {}
        }
    }
    groups.extend(open.take());
    for t in 0..TXNS {
        let pair = [t * 2, t * 2 + 1];
        let holding: Vec<&Vec<i64>> = groups
            .iter()
            .filter(|g| g.iter().any(|id| pair.contains(id)))
            .collect();
        assert_eq!(holding.len(), 1, "transaction {t} is in {holding:?}");
        assert!(pair.iter().all(|id| holding[0].contains(id)), "{holding:?}");
    }
}

/// A restart resumes at the stored checkpoint through mongos: every
/// document arrives, and the second run repeats almost nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs docker"]
async fn a_restart_resumes_exactly_through_mongos() {
    let c = cluster().await;
    shard_coll(&c.client, "shop", "orders").await;
    let h = Harness::new(&["shop.orders"]);
    let (handle, mut rx) = h.start(&c).await;
    let orders = c.client.database("shop").collection::<Document>("orders");
    for i in 1..=100i64 {
        orders
            .insert_one(
                doc! {"_id": i, "region": if i % 2 == 0 { 1 } else { -1 }},
            )
            .await
            .unwrap();
    }
    let first =
        collect_until(&mut rx, Duration::from_secs(60), |e| e.len() >= 100)
            .await;
    assert_eq!(first.len(), 100);
    // Let the last commit's checkpoint be stored, then stop.
    tokio::time::sleep(Duration::from_secs(2)).await;
    stop(handle).await;
    drop(rx);
    for i in 101..=200i64 {
        orders
            .insert_one(
                doc! {"_id": i, "region": if i % 2 == 0 { 1 } else { -1 }},
            )
            .await
            .unwrap();
    }
    let (handle, mut rx) = h.start(&c).await;
    let second = collect_until(&mut rx, Duration::from_secs(60), |e| {
        e.iter().any(|e| id_v(e).is_some_and(|(id, _)| id == 200))
    })
    .await;
    let mut ids: Vec<i64> = first
        .iter()
        .chain(&second)
        .filter_map(|e| id_v(e).map(|(id, _)| id))
        .collect();
    let all = ids.len();
    ids.sort();
    ids.dedup();
    assert_eq!(ids, (1..=200).collect::<Vec<_>>());
    assert!(all - ids.len() <= 1, "{} rows sent again", all - ids.len());
    stop(handle).await;
}

/// An online copy of a sharded collection under writes: the sink ends
/// with exactly the collection, the generation completes, and a copied row
/// has the key columns of a change of the same document.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs docker"]
async fn an_online_snapshot_of_a_sharded_collection_under_writes() {
    let c = cluster().await;
    shard_coll(&c.client, "shop", "orders").await;
    let orders = fill(&c, 2_000).await;
    // A document without the shard key field.
    orders
        .insert_one(doc! {"_id": 3_000i64, "v": 0i64})
        .await
        .unwrap();
    let h = Harness::new(&["shop.orders"]);
    let (handle, mut rx) = h.run(&c, online(100)).await;
    let mut events = collect_until(&mut rx, Duration::from_secs(60), |e| {
        e.iter().any(|e| e.op == Op::Read)
    })
    .await;
    let writes = tokio::spawn(async move {
        for i in 1..200i64 {
            orders
                .update_many(
                    doc! {"_id": {"$mod": [10, i % 10]}},
                    doc! {"$set": {"v": i}},
                )
                .await
                .unwrap();
            orders
                .insert_one(doc! {"_id": 5_000 + i, "region": if i % 2 == 0 { 1 } else { -1 }, "v": i})
                .await
                .unwrap();
            if i % 20 == 0 {
                orders
                    .delete_one(doc! {"_id": (i * 53) % 2_000 + 1})
                    .await
                    .unwrap();
            }
        }
        orders
            .update_one(doc! {"_id": 3_000i64}, doc! {"$set": {"v": 7i64}})
            .await
            .unwrap();
        // The last write: once its row arrives, every change before it did.
        orders
            .insert_one(doc! {"_id": 9_999i64, "region": 1, "v": 1i64})
            .await
            .unwrap();
    });
    writes.await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(180);
    loop {
        events.extend(
            collect_until(&mut rx, Duration::from_millis(200), |_| false).await,
        );
        if h.state().await.is_some_and(|(s, _)| s == "completed")
            && events.iter().any(|e| {
                e.op == Op::Create && id_v(e).is_some_and(|(id, _)| id == 9_999)
            })
        {
            events.extend(
                collect_until(&mut rx, Duration::from_secs(1), |_| false).await,
            );
            break;
        }
        assert!(Instant::now() < deadline, "state {:?}", h.state().await);
    }
    let mut held = BTreeMap::new();
    apply(&mut held, &events);
    let real = values(&c).await;
    let bad: Vec<i64> = real
        .iter()
        .filter(|(id, v)| held.get(id) != Some(v))
        .map(|(id, _)| *id)
        .chain(held.keys().filter(|id| !real.contains_key(id)).copied())
        .collect();
    if !bad.is_empty() {
        eprintln!(
            "DIAG {} of {} differ; first {:?}",
            bad.len(),
            real.len(),
            &bad[..bad.len().min(8)]
        );
        for id in bad.iter().take(2) {
            eprintln!(
                "DIAG id {id} real {:?} held {:?}",
                real.get(id),
                held.get(id)
            );
            for e in events
                .iter()
                .filter(|e| id_v(e).is_some_and(|(x, _)| x == *id))
            {
                eprintln!(
                    "DIAG   {:?} v {:?} snap {:?} event {:?}",
                    e.op,
                    id_v(e).and_then(|(_, v)| v),
                    e.source.snapshot,
                    e.event_id
                );
            }
        }
    }
    assert!(bad.is_empty(), "{} documents differ", bad.len());
    for e in events.iter().filter(|e| e.op == Op::Read) {
        let (id, _) = id_v(e).unwrap();
        if id != 3_000 {
            assert_eq!(key_names(e), ["region", "_id"], "read of {id}");
        }
    }
    // The document without the shard key: the same key columns copied and
    // changed.
    let of = |op: Op| {
        events
            .iter()
            .find(|e| e.op == op && id_v(e).is_some_and(|(id, _)| id == 3_000))
            .map(key_names)
    };
    if let Some(read) = of(Op::Read) {
        assert_eq!(Some(read), of(Op::Update));
    }
    stop(handle).await;
}

/// A table job copies a sharded collection again while the source streams.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs docker"]
async fn a_table_job_copies_a_sharded_collection_again() {
    use sources::snapshot_jobs::{JobOrigin, JobState, JobStore};
    let c = cluster().await;
    shard_coll(&c.client, "shop", "orders").await;
    fill(&c, 1_000).await;
    let h = Harness::new(&["shop.orders"]);
    let (handle, mut rx) = h.start(&c).await;
    let jobs = JobStore::new(Arc::clone(&h.backend), "mongo");
    let (job, _) = jobs
        .create("again", JobOrigin::Rest, vec!["shop.orders".into()])
        .await
        .unwrap();
    let mut events = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(180);
    loop {
        events.extend(
            collect_until(&mut rx, Duration::from_millis(200), |_| false).await,
        );
        let state = jobs.get(job.id).await.unwrap().map(|(_, r)| r.state);
        if state == Some(JobState::Done) {
            break;
        }
        assert!(Instant::now() < deadline, "job is {state:?}");
    }
    let mut read: Vec<i64> = events
        .iter()
        .filter(|e| e.op == Op::Read)
        .filter_map(|e| id_v(e).map(|(id, _)| id))
        .collect();
    read.sort();
    read.dedup();
    assert_eq!(read, (1..=1_000).collect::<Vec<_>>());
    stop(handle).await;
}

/// Two documents with one `_id` on two shards: the copy stops with an
/// incident and loses nothing silently.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs docker"]
async fn a_duplicate_id_on_two_shards_stops_the_copy() {
    let c = cluster().await;
    shard_coll(&c.client, "shop", "orders").await;
    let orders = c.client.database("shop").collection::<Document>("orders");
    for region in [-1, 1] {
        orders
            .insert_one(doc! {"_id": 7i64, "region": region})
            .await
            .unwrap();
    }
    let h = Harness::new(&["shop.orders"]);
    let e = h.stopped(&c, online(100)).await.unwrap_err();
    assert_eq!(reason(&e), Some(ReasonCode::MongodbDuplicateId), "{e}");
}

/// A checkpoint of another deployment (a replica set's) is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs docker"]
async fn a_replica_set_checkpoint_is_refused_on_the_cluster() {
    let c = cluster().await;
    shard_coll(&c.client, "shop", "orders").await;
    let h = Harness::new(&["shop.orders"]);
    let other = checkpoint::MongoCheckpoint::new(
        "aaaaaaaaaaaaaaaaaaaaaaaa".into(),
        (1, 1),
        0,
        b"token".to_vec(),
    );
    h.ckpt
        .put_raw("mongo", &checkpoint::encode(&other))
        .await
        .unwrap();
    let e = h.stopped(&c, SnapshotCfg::default()).await.unwrap_err();
    assert_eq!(reason(&e), Some(ReasonCode::MongodbLineageChanged), "{e}");
}

/// The preflight of a sharded cluster: no hard error, and the oplog
/// warning names the check on each shard.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs docker"]
async fn the_preflight_passes_on_a_sharded_cluster() {
    let c = cluster().await;
    shard_coll(&c.client, "shop", "orders").await;
    let cfg: deltaforge_config::MongodbSrcCfg =
        serde_json::from_value(serde_json::json!({
            "id": "mongo",
            "uri": c.uri,
            "collections": ["shop.orders"],
        }))
        .unwrap();
    let r = sources::mongodb::health::run_preflight(&c.uri, &cfg).await;
    assert!(r.hard_errors.is_empty(), "{:?}", r.hard_errors);
    assert!(
        r.warnings.iter().any(|w| w.contains("each shard")),
        "{:?}",
        r.warnings
    );
}

/// An update that changes a document's shard key moves it between shards:
/// a sink keyed by (region, _id) ends with the document once, under its
/// new key.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs docker"]
async fn a_shard_key_update_moves_the_document() {
    let c = cluster().await;
    shard_coll(&c.client, "shop", "orders").await;
    let h = Harness::new(&["shop.orders"]);
    let (handle, mut rx) = h.start(&c).await;
    let orders = c.client.database("shop").collection::<Document>("orders");
    orders
        .insert_one(doc! {"_id": 1i64, "region": -1, "v": 1i64})
        .await
        .unwrap();
    orders
        .update_one(
            doc! {"_id": 1i64, "region": -1},
            doc! {"$set": {"region": 1}},
        )
        .await
        .unwrap();
    orders
        .insert_one(doc! {"_id": 2i64, "region": 1})
        .await
        .unwrap();
    let events = collect_until(&mut rx, Duration::from_secs(60), |e| {
        e.iter().any(|e| id_v(e).is_some_and(|(id, _)| id == 2))
    })
    .await;
    let key = |e: &Event| {
        let row = e.after.as_ref().or(e.before.as_ref()).unwrap();
        let v = test_common::row_view(row);
        (
            v.get("region").map(|x| x.to_string()),
            v.get("_id").map(|x| x.to_string()),
        )
    };
    let mut held = std::collections::BTreeSet::new();
    for e in events
        .iter()
        .filter(|e| id_v(e).is_some_and(|(id, _)| id == 1))
    {
        match e.op {
            Op::Delete => {
                held.remove(&key(e));
            }
            _ => {
                held.insert(key(e));
            }
        }
    }
    assert_eq!(
        held.into_iter().collect::<Vec<_>>(),
        vec![(Some("1".to_string()), Some("1".to_string()))],
        "{:?}",
        events.iter().map(|e| (e.op, key(e))).collect::<Vec<_>>()
    );
    stop(handle).await;
}

/// The (region, _id) key of a row image, as text.
fn key_of(row: &deltaforge_core::CanonicalRow) -> (String, String) {
    let v = test_common::row_view(row);
    (
        v.get("region").map(|x| x.to_string()).unwrap_or_default(),
        v.get("_id").map(|x| x.to_string()).unwrap_or_default(),
    )
}

/// An update that changes a document's shard key value and keeps it on its
/// shard: a sink keyed by (region, _id), which applies an update as "the
/// row of the old key gets the new key", ends with the document once,
/// under its new key.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs docker"]
async fn a_shard_key_change_on_one_shard_leaves_no_old_row() {
    let c = cluster().await;
    shard_coll(&c.client, "shop", "orders").await;
    let h = Harness::new(&["shop.orders"]);
    let (handle, mut rx) = h.start(&c).await;
    let orders = c.client.database("shop").collection::<Document>("orders");
    orders
        .insert_one(doc! {"_id": 1i64, "region": -2, "v": 1i64})
        .await
        .unwrap();
    orders
        .update_one(
            doc! {"_id": 1i64, "region": -2},
            doc! {"$set": {"region": -3}},
        )
        .await
        .unwrap();
    orders
        .insert_one(doc! {"_id": 2i64, "region": 1})
        .await
        .unwrap();
    let events = collect_until(&mut rx, Duration::from_secs(60), |e| {
        e.iter().any(|e| id_v(e).is_some_and(|(id, _)| id == 2))
    })
    .await;
    let mut held = std::collections::BTreeSet::new();
    let mut seen = Vec::new();
    for e in events
        .iter()
        .filter(|e| id_v(e).is_some_and(|(id, _)| id == 1))
    {
        let before = e.before.as_ref().map(key_of);
        let after = e.after.as_ref().map(key_of);
        seen.push((e.op, before.clone(), after.clone()));
        if let Some(k) = before {
            held.remove(&k);
        }
        if e.op != Op::Delete
            && let Some(k) = after
        {
            held.insert(k);
        }
    }
    assert_eq!(
        held.into_iter().collect::<Vec<_>>(),
        vec![("-3".to_string(), "1".to_string())],
        "{seen:?}"
    );
    stop(handle).await;
}

/// A source given the address of a shard (or of the config server), not of
/// mongos, is refused: that stream has one shard's changes only.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs docker"]
async fn a_shard_or_config_server_address_is_refused() {
    let c = cluster().await;
    shard_coll(&c.client, "shop", "orders").await;
    // _containers: config server, shard a, shard b, mongos.
    for i in [0, 1] {
        let port = c._containers[i].get_host_port_ipv4(27017).await.unwrap();
        let member = Cluster {
            uri: format!("mongodb://127.0.0.1:{port}/?directConnection=true"),
            client: c.client.clone(),
            _containers: Vec::new(),
        };
        let h = Harness::new(&["shop.orders"]);
        let e = h
            .stopped(&member, SnapshotCfg::default())
            .await
            .unwrap_err();
        assert!(
            matches!(e, SourceError::Incompatible { .. })
                && e.to_string().contains("mongos"),
            "member {i}: {e}"
        );
    }
}
