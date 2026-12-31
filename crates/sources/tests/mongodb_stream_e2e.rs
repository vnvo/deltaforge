//! The MongoDB source against one-member replica sets (MongoDB 7.0, 8.0 and
//! 9.0 containers): rows, transactions, resume, split events, the idle
//! boundary and the incidents.
//!
//! Run with:
//! ```bash
//! cargo test -p sources --test mongodb_stream_e2e -- --include-ignored
//! ```

mod test_common;

use std::sync::Arc;
use std::time::Duration;

use checkpoints::{CheckpointStore, MemCheckpointStore};
use deltaforge_config::{BeforeImages, JsonMode};
use deltaforge_core::incident::ReasonCode;
use deltaforge_core::{Op, Source, SourceError, SourceHandle, SourceItem};
use gate_ownership::GateOwned;
use mongodb::bson::{Document, doc};
use mongodb::{Client, Database};
use sources::mongodb::checkpoint;
use sources::mongodb::source::MongodbSource;
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};
use tokio::sync::mpsc::Receiver;
use tokio::time::timeout;

struct Mongo {
    _c: ContainerAsync<GenericImage>,
    uri: String,
    client: Client,
}

/// A one-member replica set of `tag`.
async fn mongo(tag: &str) -> Mongo {
    let c = GenericImage::new("mongo", tag)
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
            return Mongo { _c: c, uri, client };
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    panic!("the replica set has no primary");
}

impl Mongo {
    fn shop(&self) -> Database {
        self.client.database("shop")
    }

    /// A collection with pre- and post-images on.
    async fn collection(&self, db: &str, name: &str) {
        self.client
            .database(db)
            .run_command(doc! {"create": name, "changeStreamPreAndPostImages": {"enabled": true}})
            .await
            .unwrap();
    }
}

struct Harness {
    ckpt: Arc<dyn CheckpointStore>,
    backend: storage::ArcStorageBackend,
    collections: Vec<String>,
    before_images: BeforeImages,
}

impl Harness {
    fn new(collections: &[&str]) -> Self {
        Self {
            ckpt: Arc::new(MemCheckpointStore::new().unwrap()),
            backend: Arc::new(storage::MemoryStorageBackend::new()),
            collections: collections.iter().map(|s| s.to_string()).collect(),
            before_images: BeforeImages::Off,
        }
    }

    async fn source(&self, m: &Mongo) -> MongodbSource {
        MongodbSource {
            id: "mongo".into(),
            pipeline: "test".into(),
            tenant: "acme".into(),
            uri: m.uri.clone().into(),
            collections: self.collections.clone(),
            before_images: self.before_images,
            json_mode: JsonMode::Relaxed,
            snapshot: Default::default(),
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

    async fn start(&self, m: &Mongo) -> (SourceHandle, Receiver<SourceItem>) {
        let src = self.source(m).await;
        let (tx, rx) =
            test_common::committing_channel(&src, &self.ckpt, &src.id, 256);
        let handle = src.run(tx, Arc::clone(&self.ckpt)).await;
        timeout(Duration::from_secs(60), handle.ready.wait())
            .await
            .expect("the source is ready in 60 s");
        (handle, rx)
    }

    /// The source's end when it stops by itself.
    async fn stopped(&self, m: &Mongo) -> deltaforge_core::SourceResult<()> {
        let src = self.source(m).await;
        let (tx, _rx) =
            test_common::committing_channel(&src, &self.ckpt, &src.id, 256);
        let handle = src.run(tx, Arc::clone(&self.ckpt)).await;
        timeout(Duration::from_secs(60), handle.join)
            .await
            .expect("the source stops by itself")
            .expect("the task ends")
    }
}

/// What the stream sent, compact.
#[derive(Debug, Clone, PartialEq)]
enum Seen {
    Begin,
    Row {
        op: Op,
        coll: String,
        id: serde_json::Value,
        doc: Option<serde_json::Value>,
    },
    Commit,
    Idle,
}

/// A key or document value as JSON.
fn val(v: &deltaforge_core::canonical::CanonicalValue) -> serde_json::Value {
    use deltaforge_core::canonical::{CanonicalValue as C, DbValue as D};
    match v {
        C::Db(D::Int { value, .. }) => serde_json::json!(value),
        C::Db(D::Text(s)) => serde_json::json!(s),
        C::Db(D::Json(j)) => serde_json::from_str(j.as_str()).unwrap(),
        other => panic!("unexpected value {other:?}"),
    }
}

fn seen(item: SourceItem) -> Option<Seen> {
    Some(match item {
        SourceItem::TxBegin { .. } => Seen::Begin,
        SourceItem::TxCommit { .. } => Seen::Commit,
        SourceItem::Boundary { .. } => Seen::Idle,
        SourceItem::Event(e) if e.op == Op::Truncate => Seen::Row {
            op: e.op,
            coll: e.source.table.clone(),
            id: serde_json::Value::Null,
            doc: None,
        },
        SourceItem::Event(e) => {
            let row =
                e.after.as_ref().or(e.before.as_ref()).expect("a row image");
            let id = val(row.get("_id").expect("the key column"));
            let doc = e
                .after
                .as_ref()
                .map(|r| val(r.get("document").expect("document")));
            Seen::Row {
                op: e.op,
                coll: e.source.table.clone(),
                id,
                doc,
            }
        }
        _ => return None,
    })
}

/// Items until `commits` transactions committed (idle boundaries skipped).
async fn read(rx: &mut Receiver<SourceItem>, commits: usize) -> Vec<Seen> {
    let mut out = Vec::new();
    let mut n = 0;
    while n < commits {
        let item = timeout(Duration::from_secs(30), rx.recv())
            .await
            .expect("an item in 30 s")
            .expect("the source is running");
        match seen(item) {
            Some(Seen::Idle) | None => {}
            Some(s) => {
                if s == Seen::Commit {
                    n += 1;
                }
                out.push(s);
            }
        }
    }
    out
}

fn rows(seen: &[Seen]) -> Vec<(Op, String)> {
    seen.iter()
        .filter_map(|s| match s {
            Seen::Row { op, coll, .. } => Some((*op, coll.clone())),
            _ => None,
        })
        .collect()
}

fn reason(e: &SourceError) -> Option<ReasonCode> {
    match e {
        SourceError::Incident { draft, .. } => Some(draft.reason_code),
        _ => None,
    }
}

async fn rows_on(tag: &str) {
    let m = mongo(tag).await;
    m.collection("shop", "orders").await;
    m.collection("shop", "other").await;
    let h = Harness::new(&["shop.orders"]);
    let (_handle, mut rx) = h.start(&m).await;
    let orders = m.shop().collection::<Document>("orders");
    orders
        .insert_one(doc! {"_id": 1, "sku": "a", "qty": 1})
        .await
        .unwrap();
    orders
        .update_one(doc! {"_id": 1}, doc! {"$set": {"qty": 2}})
        .await
        .unwrap();
    orders
        .replace_one(doc! {"_id": 1}, doc! {"sku": "b", "qty": 3})
        .await
        .unwrap();
    m.shop()
        .collection::<Document>("other")
        .insert_one(doc! {"_id": 9})
        .await
        .unwrap();
    orders.delete_one(doc! {"_id": 1}).await.unwrap();
    let s = read(&mut rx, 4).await;
    assert_eq!(
        rows(&s),
        vec![
            (Op::Create, "orders".into()),
            (Op::Update, "orders".into()),
            (Op::Update, "orders".into()),
            (Op::Delete, "orders".into()),
        ],
        "{tag}: {s:?}"
    );
    // The update carries the whole post-image.
    match &s[4] {
        Seen::Row { doc: Some(d), .. } => {
            assert_eq!(
                d,
                &serde_json::json!({"_id": 1, "sku": "a", "qty": 2}),
                "{tag}"
            )
        }
        other => panic!("{tag}: {other:?}"),
    }
    // Each change is its own transaction.
    assert_eq!(s.iter().filter(|x| **x == Seen::Begin).count(), 4);
}

#[tokio::test]
#[ignore]
async fn rows_of_selected_collections_are_streamed() {
    for tag in ["7.0", "8.0", "9.0"] {
        rows_on(tag).await;
    }
}

#[tokio::test]
#[ignore]
async fn a_transaction_over_two_collections_is_one_transaction() {
    let m = mongo("8.0").await;
    m.collection("shop", "orders").await;
    m.collection("shop", "items").await;
    let h = Harness::new(&["shop.*"]);
    let (_handle, mut rx) = h.start(&m).await;
    let mut session = m.client.start_session().await.unwrap();
    session.start_transaction().await.unwrap();
    m.shop()
        .collection::<Document>("orders")
        .insert_one(doc! {"_id": 1})
        .session(&mut session)
        .await
        .unwrap();
    m.shop()
        .collection::<Document>("items")
        .insert_one(doc! {"_id": 1, "order": 1})
        .session(&mut session)
        .await
        .unwrap();
    session.commit_transaction().await.unwrap();
    m.shop()
        .collection::<Document>("orders")
        .insert_one(doc! {"_id": 2})
        .await
        .unwrap();
    let s = read(&mut rx, 2).await;
    let kinds: Vec<&str> = s
        .iter()
        .map(|x| match x {
            Seen::Begin => "B",
            Seen::Row { .. } => "R",
            Seen::Commit => "C",
            Seen::Idle => "I",
        })
        .collect();
    assert_eq!(kinds, ["B", "R", "R", "C", "B", "R", "C"], "{s:?}");
}

#[tokio::test]
#[ignore]
async fn a_restart_inside_a_transaction_resumes_at_its_start() {
    let m = mongo("8.0").await;
    m.collection("shop", "orders").await;
    let h = Harness::new(&["shop.orders"]);
    let (handle, mut rx) = h.start(&m).await;
    let orders = m.shop().collection::<Document>("orders");
    orders.insert_one(doc! {"_id": 1}).await.unwrap();
    assert_eq!(rows(&read(&mut rx, 1).await).len(), 1);
    let committed = h
        .ckpt
        .get_raw("mongo")
        .await
        .unwrap()
        .expect("a checkpoint");
    // A transaction of three rows; the source stops after its first row.
    let mut session = m.client.start_session().await.unwrap();
    session.start_transaction().await.unwrap();
    for id in 2..=4 {
        orders
            .insert_one(doc! {"_id": id})
            .session(&mut session)
            .await
            .unwrap();
    }
    session.commit_transaction().await.unwrap();
    loop {
        let item = timeout(Duration::from_secs(30), rx.recv())
            .await
            .unwrap()
            .unwrap();
        if matches!(item, SourceItem::Event(_)) {
            break;
        }
    }
    handle.cancel.cancel();
    let _ = handle.join.await;
    // The source's own key still holds the first transaction's commit (the
    // second never committed).
    let now = h.ckpt.get_raw("mongo").await.unwrap().unwrap();
    assert_eq!(
        checkpoint::compare(&now, &committed),
        deltaforge_core::CheckpointOrder::Equal
    );
    let (_handle, mut rx) = h.start(&m).await;
    let s = read(&mut rx, 1).await;
    let ids: Vec<serde_json::Value> = s
        .iter()
        .filter_map(|x| match x {
            Seen::Row { id, .. } => Some(id.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(
        ids.len(),
        3,
        "the whole transaction again, nothing before it: {s:?}"
    );
    assert_eq!(s.first(), Some(&Seen::Begin));
}

#[tokio::test]
#[ignore]
async fn a_bulk_insert_resumes_exactly() {
    let m = mongo("8.0").await;
    m.collection("shop", "orders").await;
    let h = Harness::new(&["shop.orders"]);
    let (handle, mut rx) = h.start(&m).await;
    let docs: Vec<Document> = (1..=50).map(|i| doc! {"_id": i}).collect();
    m.shop()
        .collection::<Document>("orders")
        .insert_many(docs)
        .await
        .unwrap();
    let mut ids = Vec::new();
    for s in read(&mut rx, 20).await {
        if let Seen::Row { id, .. } = s {
            ids.push(id);
        }
    }
    handle.cancel.cancel();
    let _ = handle.join.await;
    // Items the channel had already passed on count as delivered.
    while let Some(item) = rx.recv().await {
        if let Some(Seen::Row { id, .. }) = seen(item) {
            ids.push(id);
        }
    }
    let (_handle, mut rx) = h.start(&m).await;
    while ids.len() < 50 {
        let item = timeout(Duration::from_secs(30), rx.recv())
            .await
            .unwrap()
            .unwrap();
        if let Some(Seen::Row { id, .. }) = seen(item) {
            ids.push(id);
        }
    }
    let want: Vec<serde_json::Value> =
        (1..=50).map(|i| serde_json::json!(i)).collect();
    assert_eq!(ids, want, "each document once, in order");
}

#[tokio::test]
#[ignore]
async fn a_large_document_is_joined() {
    let m = mongo("8.0").await;
    m.collection("shop", "orders").await;
    let mut h = Harness::new(&["shop.orders"]);
    h.before_images = BeforeImages::WhenAvailable;
    let (_handle, mut rx) = h.start(&m).await;
    let big = "x".repeat(12 * 1024 * 1024);
    let orders = m.shop().collection::<Document>("orders");
    orders
        .insert_one(doc! {"_id": 1, "big": &big, "n": 1})
        .await
        .unwrap();
    // Pre- and post-image together are over 16 MB: the event is split.
    orders
        .update_one(doc! {"_id": 1}, doc! {"$set": {"n": 2}})
        .await
        .unwrap();
    let s = read(&mut rx, 2).await;
    assert_eq!(
        rows(&s),
        vec![(Op::Create, "orders".into()), (Op::Update, "orders".into())]
    );
    match s.iter().rev().find(|x| matches!(x, Seen::Row { .. })) {
        Some(Seen::Row { doc: Some(d), .. }) => assert_eq!(d["n"], 2),
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
#[ignore]
async fn an_idle_stream_advances_its_resume_point() {
    let m = mongo("8.0").await;
    m.collection("shop", "orders").await;
    m.collection("shop", "other").await;
    let h = Harness::new(&["shop.orders"]);
    let (_handle, mut rx) = h.start(&m).await;
    m.shop()
        .collection::<Document>("orders")
        .insert_one(doc! {"_id": 1})
        .await
        .unwrap();
    read(&mut rx, 1).await;
    let first = h.ckpt.get_raw("mongo").await.unwrap().unwrap();
    // Only an unselected collection changes.
    for i in 0..5 {
        m.shop()
            .collection::<Document>("other")
            .insert_one(doc! {"_id": i})
            .await
            .unwrap();
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(40);
    loop {
        let now = h.ckpt.get_raw("mongo").await.unwrap().unwrap();
        if checkpoint::compare(&now, &first)
            == deltaforge_core::CheckpointOrder::After
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the resume point did not move"
        );
        let _ = timeout(Duration::from_secs(1), rx.recv()).await;
    }
    // A restart from the idle position goes on with the next change.
    m.shop()
        .collection::<Document>("orders")
        .insert_one(doc! {"_id": 2})
        .await
        .unwrap();
    let s = read(&mut rx, 1).await;
    assert_eq!(rows(&s), vec![(Op::Create, "orders".into())]);
}

#[tokio::test]
#[ignore]
async fn a_missing_post_image_stops_with_an_incident() {
    let m = mongo("8.0").await;
    // No pre- and post-images on this collection.
    m.shop().create_collection("orders").await.unwrap();
    m.shop()
        .collection::<Document>("orders")
        .insert_one(doc! {"_id": 1})
        .await
        .unwrap();
    let h = Harness::new(&["shop.orders"]);
    let (handle, _rx) = h.start(&m).await;
    m.shop()
        .collection::<Document>("orders")
        .update_one(doc! {"_id": 1}, doc! {"$set": {"a": 1}})
        .await
        .unwrap();
    let res = timeout(Duration::from_secs(30), handle.join)
        .await
        .unwrap()
        .unwrap();
    let err = res.unwrap_err();
    assert_eq!(reason(&err), Some(ReasonCode::MongodbImageMissing), "{err}");
}

#[tokio::test]
#[ignore]
async fn a_checkpoint_of_another_replica_set_stops() {
    let a = mongo("8.0").await;
    a.collection("shop", "orders").await;
    let h = Harness::new(&["shop.orders"]);
    let (handle, mut rx) = h.start(&a).await;
    a.shop()
        .collection::<Document>("orders")
        .insert_one(doc! {"_id": 1})
        .await
        .unwrap();
    read(&mut rx, 1).await;
    handle.cancel.cancel();
    let _ = handle.join.await;
    let b = mongo("8.0").await;
    b.collection("shop", "orders").await;
    let err = h.stopped(&b).await.unwrap_err();
    assert_eq!(
        reason(&err),
        Some(ReasonCode::MongodbLineageChanged),
        "{err}"
    );
}

#[tokio::test]
#[ignore]
async fn drop_truncates_and_rename_in_stops() {
    let m = mongo("8.0").await;
    m.collection("shop", "orders").await;
    m.collection("shop", "staging").await;
    let h = Harness::new(&["shop.orders", "shop.items"]);
    let (handle, mut rx) = h.start(&m).await;
    m.shop()
        .collection::<Document>("orders")
        .insert_one(doc! {"_id": 1})
        .await
        .unwrap();
    m.shop()
        .collection::<Document>("orders")
        .drop()
        .await
        .unwrap();
    let s = read(&mut rx, 2).await;
    assert_eq!(
        rows(&s),
        vec![
            (Op::Create, "orders".into()),
            (Op::Truncate, "orders".into())
        ]
    );
    // A rename into the selection: the source cannot know the documents.
    m.client
        .database("admin")
        .run_command(
            doc! {"renameCollection": "shop.staging", "to": "shop.items"},
        )
        .await
        .unwrap();
    let res = timeout(Duration::from_secs(30), handle.join)
        .await
        .unwrap()
        .unwrap();
    let err = res.unwrap_err();
    assert_eq!(
        reason(&err),
        Some(ReasonCode::MongodbCollectionRenamed),
        "{err}"
    );
}

#[tokio::test]
#[ignore]
async fn a_server_below_7_is_refused() {
    let m = mongo("6.0").await;
    let h = Harness::new(&["shop.orders"]);
    let err = h.stopped(&m).await.unwrap_err();
    assert!(err.to_string().contains("7.0"), "{err}");
}

/// A dropped database on a database stream: its collections are truncated,
/// and the stream goes on with the database created again.
#[tokio::test]
#[ignore]
async fn a_dropped_database_is_truncated_and_the_stream_goes_on() {
    let m = mongo("8.0").await;
    m.collection("shop", "orders").await;
    m.collection("shop", "items").await;
    let h = Harness::new(&["shop.*"]);
    let (_handle, mut rx) = h.start(&m).await;
    m.shop()
        .collection::<Document>("orders")
        .insert_one(doc! {"_id": 1})
        .await
        .unwrap();
    m.shop()
        .collection::<Document>("items")
        .insert_one(doc! {"_id": 1})
        .await
        .unwrap();
    read(&mut rx, 2).await;
    m.shop().drop().await.unwrap();
    let s = read(&mut rx, 2).await;
    let mut got = rows(&s);
    got.sort_by(|a, b| a.1.cmp(&b.1));
    assert_eq!(
        got,
        vec![
            (Op::Truncate, "items".into()),
            (Op::Truncate, "orders".into())
        ],
        "{s:?}"
    );
    m.collection("shop", "orders").await;
    m.shop()
        .collection::<Document>("orders")
        .insert_one(doc! {"_id": 2})
        .await
        .unwrap();
    let s = read(&mut rx, 1).await;
    assert_eq!(rows(&s), vec![(Op::Create, "orders".into())]);
}

/// Every row carries the registered schema version of its collection's key
/// shape: the same version as the registry's latest of the collection.
#[tokio::test]
#[ignore = "requires docker"]
async fn rows_carry_a_registered_version() {
    let m = mongo("8.0").await;
    m.collection("shop", "orders").await;
    let h = Harness::new(&["shop.orders"]);
    let (_handle, mut rx) = h.start(&m).await;
    let orders = m.shop().collection::<Document>("orders");
    orders.insert_one(doc! {"_id": 1, "qty": 1}).await.unwrap();
    orders
        .update_one(doc! {"_id": 1}, doc! {"$set": {"qty": 2}})
        .await
        .unwrap();
    let mut stamps = Vec::new();
    while stamps.len() < 2 {
        let item = timeout(Duration::from_secs(30), rx.recv())
            .await
            .expect("an item in 30 s")
            .expect("the source is running");
        if let SourceItem::Event(e) = item {
            stamps.push((e.schema_version.clone(), e.schema_sequence));
        }
    }
    assert_eq!(stamps[0], stamps[1]);
    let (Some(fp), Some(seq)) = stamps[0].clone() else {
        panic!("rows without a schema version: {stamps:?}")
    };
    let registry = storage::DurableSchemaRegistry::new(Arc::clone(&h.backend))
        .await
        .unwrap();
    let lineage =
        storage::adapters::source_lineage::load(&h.backend, "acme", "mongo")
            .await
            .unwrap()
            .expect("a recorded lineage");
    let key = storage::adapters::schema_key::SchemaKey::new(
        "acme",
        "mongo",
        lineage.current.descriptor.lineage_hash(),
        "shop",
        "orders",
    );
    let latest = registry.get_latest(&key).await.unwrap().expect("a version");
    assert_eq!((latest.hash.as_str(), latest.sequence), (fp.as_str(), seq));
}
