//! Live tests of the MongoDB source's online snapshot: a one-member replica
//! set per test (Docker).
//!
//! ```bash
//! cargo test -p sources --test mongodb_snapshot_e2e -- --include-ignored --test-threads=2
//! ```

mod test_common;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use checkpoints::{CheckpointStore, MemCheckpointStore};
use deltaforge_config::{BeforeImages, JsonMode, SnapshotCfg, SnapshotMode};
use deltaforge_core::{
    CaptureStart, Event, Op, Source, SourceHandle, SourceItem,
};
use gate_ownership::GateOwned;
use mongodb::bson::{Document, doc};
use mongodb::{Client, Collection};
use sources::mongodb::source::MongodbSource;
use storage::{ArcStorageBackend, MemoryStorageBackend};
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};
use tokio::sync::mpsc::Receiver;
use tokio::time::{Instant, timeout};

struct Mongo {
    _c: ContainerAsync<GenericImage>,
    uri: String,
    client: Client,
}

/// A one-member replica set of `tag`.
async fn mongo(tag: &str) -> Mongo {
    mongo_with(tag, &[]).await
}

/// A one-member replica set of `tag`, with more server arguments.
async fn mongo_with(tag: &str, extra: &[&str]) -> Mongo {
    let mut cmd = vec!["--replSet", "rs0", "--bind_ip_all"];
    cmd.extend_from_slice(extra);
    let c = GenericImage::new("mongo", tag)
        .with_wait_for(WaitFor::message_on_stdout("Waiting for connections"))
        .with_exposed_port(27017.tcp())
        .with_cmd(cmd)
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
    /// Collection `shop.<name>` with pre- and post-images on and `n`
    /// documents `{_id: i, v: 0}` (`i` from 1).
    async fn filled(&self, name: &str, n: i64) -> Collection<Document> {
        let db = self.client.database("shop");
        db.run_command(doc! {"create": name, "changeStreamPreAndPostImages": {"enabled": true}})
            .await
            .unwrap();
        let c = db.collection::<Document>(name);
        if n > 0 {
            let docs: Vec<Document> =
                (1..=n).map(|i| doc! {"_id": i, "v": 0i64}).collect();
            c.insert_many(docs).await.unwrap();
        }
        c
    }

    /// `_id` -> `v` of `shop.<name>`.
    async fn values(&self, name: &str) -> BTreeMap<i64, i64> {
        let c = self.client.database("shop").collection::<Document>(name);
        let mut cur = c.find(doc! {}).await.unwrap();
        let mut out = BTreeMap::new();
        while cur.advance().await.unwrap() {
            let d = cur.deserialize_current().unwrap();
            let int = |k: &str| match d.get(k) {
                Some(mongodb::bson::Bson::Int32(i)) => i64::from(*i),
                Some(mongodb::bson::Bson::Int64(i)) => *i,
                other => panic!("{k}: {other:?}"),
            };
            out.insert(int("_id"), int("v"));
        }
        out
    }
}

/// One source's state across runs.
struct Fixture {
    backend: ArcStorageBackend,
    ckpt: Arc<dyn CheckpointStore>,
    collections: Vec<String>,
}

fn online(chunk_size: usize, lanes: usize) -> SnapshotCfg {
    SnapshotCfg {
        mode: SnapshotMode::Initial,
        chunk_size,
        max_parallel_tables: lanes,
        ..Default::default()
    }
}

impl Fixture {
    fn new(collections: &[&str]) -> Self {
        test_common::init_test_tracing();
        Self {
            backend: Arc::new(MemoryStorageBackend::new()),
            ckpt: Arc::new(MemCheckpointStore::new().unwrap()),
            collections: collections
                .iter()
                .map(|c| format!("shop.{c}"))
                .collect(),
        }
    }

    async fn source(&self, m: &Mongo, snapshot: SnapshotCfg) -> MongodbSource {
        MongodbSource {
            id: "mongo".into(),
            pipeline: "test".into(),
            tenant: "acme".into(),
            uri: m.uri.clone().into(),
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

    /// Start a run; its items (each boundary committed as a sink would).
    async fn start(
        &self,
        m: &Mongo,
        snapshot: SnapshotCfg,
    ) -> (SourceHandle, Receiver<SourceItem>) {
        let src = self.source(m, snapshot).await;
        let (tx, rx) =
            test_common::committing_channel(&src, &self.ckpt, &src.id, 64);
        (src.run(tx, Arc::clone(&self.ckpt)).await, rx)
    }

    async fn state(&self) -> Option<(String, u64)> {
        test_common::snapshot_state(&self.backend, "mongo").await
    }
}

/// A row's `_id` (an integer) and the document's `v`.
fn id_v(e: &Event) -> Option<(i64, Option<i64>)> {
    let row = e.after.as_ref().or(e.before.as_ref())?;
    let view = test_common::row_view(row);
    let id = view.get("_id")?.as_i64()?;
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

/// Keep reading until the generation completes, then a little more.
async fn until_completed(
    f: &Fixture,
    rx: &mut Receiver<SourceItem>,
    events: &mut Vec<Event>,
) {
    let deadline = Instant::now() + Duration::from_secs(180);
    loop {
        events.extend(
            collect_until(rx, Duration::from_millis(200), |_| false).await,
        );
        if f.state().await.is_some_and(|(s, _)| s == "completed") {
            events.extend(
                collect_until(rx, Duration::from_secs(1), |_| false).await,
            );
            return;
        }
        assert!(Instant::now() < deadline, "state {:?}", f.state().await);
    }
}

/// The events still in `rx` after its source stopped (committed items).
async fn drain(mut rx: Receiver<SourceItem>) -> Vec<Event> {
    let mut events = Vec::new();
    while let Ok(Some(item)) = timeout(Duration::from_secs(10), rx.recv()).await
    {
        if let SourceItem::Event(e) = item {
            events.push(*e);
        }
    }
    events
}

async fn stop(handle: SourceHandle) {
    handle.cancel.cancel();
    let _ = timeout(Duration::from_secs(30), handle.join).await;
}

fn reads<'a>(events: &'a [Event], coll: &str) -> Vec<&'a Event> {
    events
        .iter()
        .filter(|e| e.op == Op::Read && e.source.table == coll)
        .collect()
}

/// Apply `events` of `coll` in order: per `_id`, the `v` a sink holds.
fn apply(held: &mut BTreeMap<i64, i64>, events: &[Event], coll: &str) {
    for e in events.iter().filter(|e| e.source.table == coll) {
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

/// Under writes that only raise `v`: no key goes back to a lower `v`, and
/// no key is read after its delete.
fn no_key_goes_back(events: &[Event], coll: &str) {
    let mut seen: BTreeMap<i64, i64> = BTreeMap::new();
    let mut deleted = BTreeSet::new();
    for e in events.iter().filter(|e| e.source.table == coll) {
        let Some((id, v)) = id_v(e) else { continue };
        match e.op {
            Op::Delete => {
                deleted.insert(id);
            }
            Op::Read => {
                assert!(
                    !deleted.contains(&id),
                    "key {id} read after its delete"
                );
                let v = v.unwrap_or(0);
                let last = seen.entry(id).or_default();
                assert!(v >= *last, "key {id} went back from v{last} to v{v}");
                *last = v;
            }
            _ => {
                deleted.remove(&id);
                let last = seen.entry(id).or_default();
                *last = (*last).max(v.unwrap_or(0));
            }
        }
    }
}

/// An online copy under inserts, updates, deletes and transactions over
/// two collections: the sink ends with exactly the source's documents, no
/// key goes back, and the generation completes.
async fn online_copy_under_writes(tag: &str) {
    let m = mongo(tag).await;
    let t = m.filled("t", 2_000).await;
    let u = m.filled("u", 300).await;
    let f = Fixture::new(&["t", "u"]);
    let (handle, mut rx) = f.start(&m, online(100, 2)).await;
    let mut events = collect_until(&mut rx, Duration::from_secs(60), |e| {
        !reads(e, "t").is_empty()
    })
    .await;
    let client = m.client.clone();
    let writes = tokio::spawn(async move {
        for i in 1..200i64 {
            t.update_many(
                doc! {"_id": {"$mod": [10, i % 10]}},
                doc! {"$set": {"v": i}},
            )
            .await
            .unwrap();
            t.insert_one(doc! {"_id": 5_000 + i, "v": i}).await.unwrap();
            if i % 20 == 0 {
                t.delete_one(doc! {"_id": (i * 53) % 2_000 + 1})
                    .await
                    .unwrap();
                // A transaction over both collections.
                let mut s = client.start_session().await.unwrap();
                s.start_transaction().await.unwrap();
                t.update_one(doc! {"_id": 7}, doc! {"$set": {"v": i}})
                    .session(&mut s)
                    .await
                    .unwrap();
                u.update_one(doc! {"_id": 7}, doc! {"$set": {"v": i}})
                    .session(&mut s)
                    .await
                    .unwrap();
                s.commit_transaction().await.unwrap();
            }
        }
        t.insert_one(doc! {"_id": 9_999, "v": 1_000i64})
            .await
            .unwrap();
    });
    events.extend(
        collect_until(&mut rx, Duration::from_secs(180), |e| {
            e.last().and_then(id_v).is_some_and(|(id, _)| id == 9_999)
        })
        .await,
    );
    writes.await.unwrap();
    until_completed(&f, &mut rx, &mut events).await;
    no_key_goes_back(&events, "t");
    for coll in ["t", "u"] {
        let mut held = BTreeMap::new();
        apply(&mut held, &events, coll);
        assert_eq!(
            held,
            m.values(coll).await,
            "the sink holds {coll} as it is"
        );
    }
    // Only `_id` 7 of u changes during the copy: its chunk may drop it.
    let u_reads = reads(&events, "u").len();
    assert!((299..=300).contains(&u_reads), "u reads {u_reads}");
    for e in events.iter().filter(|e| e.op == Op::Read) {
        assert_eq!(e.source.connector, "mongodb");
        assert_eq!(e.source.snapshot.as_deref(), Some("true"));
    }
    stop(handle).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn an_online_copy_loses_no_document_and_keeps_no_old_value_under_writes()
{
    online_copy_under_writes("7.0").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn an_online_copy_loses_no_document_and_keeps_no_old_value_on_8_0() {
    online_copy_under_writes("8.0").await;
}

/// A document changed after the copy started, before its chunk is read,
/// comes from the stream: the copy never sends its older state after the
/// change.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn a_document_changed_just_before_its_chunk_comes_from_the_stream() {
    let m = mongo("7.0").await;
    let t = m.filled("t", 200).await;
    let f = Fixture::new(&["t"]);
    let (handle, mut rx) = f.start(&m, online(10, 1)).await;
    let mut events = collect_until(&mut rx, Duration::from_secs(60), |e| {
        !reads(e, "t").is_empty()
    })
    .await;
    t.update_one(doc! {"_id": 199}, doc! {"$set": {"v": 1i64}})
        .await
        .unwrap();
    until_completed(&f, &mut rx, &mut events).await;
    no_key_goes_back(&events, "t");
    let last = events
        .iter()
        .rfind(|e| id_v(e).is_some_and(|(id, _)| id == 199))
        .and_then(id_v);
    assert_eq!(last, Some((199, Some(1))));
    stop(handle).await;
}

/// A copy stopped part way resumes where its sink is: the sink ends with
/// every document, and the generation completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn an_interrupted_online_copy_resumes_where_its_sinks_are() {
    let m = mongo("7.0").await;
    m.filled("t", 1_000).await;
    let f = Fixture::new(&["t"]);
    let (handle, mut rx) = f.start(&m, online(20, 1)).await;
    let mut events = collect_until(&mut rx, Duration::from_secs(60), |e| {
        reads(e, "t").len() >= 100
    })
    .await;
    stop(handle).await;
    events.extend(drain(rx).await);
    assert!(
        f.state().await.is_some_and(|(s, _)| s != "completed"),
        "stopped part way"
    );
    let (handle, mut rx) = f.start(&m, online(20, 1)).await;
    until_completed(&f, &mut rx, &mut events).await;
    let mut held = BTreeMap::new();
    apply(&mut held, &events, "t");
    assert_eq!(held, m.values("t").await);
    stop(handle).await;
}

/// After a completed copy, a restart streams: no document is read again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn a_restart_after_completion_streams_without_a_new_snapshot() {
    let m = mongo("7.0").await;
    let t = m.filled("t", 50).await;
    let f = Fixture::new(&["t"]);
    let (handle, mut rx) = f.start(&m, online(20, 1)).await;
    let mut events = Vec::new();
    until_completed(&f, &mut rx, &mut events).await;
    assert_eq!(reads(&events, "t").len(), 50);
    stop(handle).await;
    drop(rx);
    let (handle, mut rx) = f.start(&m, online(20, 1)).await;
    t.insert_one(doc! {"_id": 1_000, "v": 1i64}).await.unwrap();
    let events = collect_until(&mut rx, Duration::from_secs(60), |e| {
        e.iter().any(|e| e.op == Op::Create)
    })
    .await;
    assert!(reads(&events, "t").is_empty(), "no new snapshot");
    assert_eq!(
        events.iter().find(|e| e.op == Op::Create).and_then(id_v),
        Some((1_000, Some(1)))
    );
    stop(handle).await;
}

/// A collection dropped while it is copied: its copy ends, the drop's
/// truncate follows, no copied document of it comes after the truncate, and
/// the generation completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn a_collection_dropped_during_its_copy_ends_with_its_truncate() {
    let m = mongo("7.0").await;
    let a = m.filled("a", 2_000).await;
    m.filled("b", 30).await;
    let f = Fixture::new(&["a", "b"]);
    let (handle, mut rx) = f.start(&m, online(10, 1)).await;
    let mut events = collect_until(&mut rx, Duration::from_secs(60), |e| {
        !reads(e, "a").is_empty()
    })
    .await;
    a.drop().await.unwrap();
    until_completed(&f, &mut rx, &mut events).await;
    let truncate = events
        .iter()
        .position(|e| e.op == Op::Truncate && e.source.table == "a")
        .expect("the drop truncates a");
    assert!(
        events[truncate..]
            .iter()
            .all(|e| !(e.op == Op::Read && e.source.table == "a")),
        "no copied document of a after its truncate"
    );
    assert_eq!(reads(&events, "b").len(), 30);
    stop(handle).await;
}

/// Mode `never`: the source streams from now and copies nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn snapshot_mode_never_streams_from_now() {
    let m = mongo("7.0").await;
    let t = m.filled("t", 20).await;
    let f = Fixture::new(&["t"]);
    let (handle, mut rx) = f.start(&m, SnapshotCfg::default()).await;
    timeout(Duration::from_secs(60), handle.ready.wait())
        .await
        .expect("ready");
    t.insert_one(doc! {"_id": 100, "v": 1i64}).await.unwrap();
    let events = collect_until(&mut rx, Duration::from_secs(60), |e| {
        e.iter().any(|e| e.op == Op::Create)
    })
    .await;
    assert!(reads(&events, "t").is_empty());
    assert!(f.state().await.is_none(), "no generation");
    stop(handle).await;
}

/// The capture start of a snapshot is the stream's start position: the
/// generation's anchor, not a time read before the stream opened.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn the_capture_start_is_the_streams_start_position() {
    let m = mongo("7.0").await;
    m.filled("t", 10).await;
    let f = Fixture::new(&["t"]);
    let (handle, mut rx) = f.start(&m, online(20, 1)).await;
    let mut events = Vec::new();
    until_completed(&f, &mut rx, &mut events).await;
    let start = timeout(Duration::from_secs(30), handle.boundary.wait())
        .await
        .expect("the capture start is published");
    let control = match sources::snapshot_queue::QueueStore::new(
        Arc::clone(&f.backend),
        "mongo",
    )
    .read()
    .await
    .unwrap()
    {
        Some(sources::snapshot_queue::Stored::Current { control, .. }) => {
            control
        }
        other => panic!("{other:?}"),
    };
    let anchor = match control.anchor {
        Some(sources::snapshot_queue::EngineAnchor::Mongodb {
            cluster_time,
            ..
        }) => cluster_time,
        other => panic!("{other:?}"),
    };
    match start {
        CaptureStart::Mongodb { cluster_time, .. } => {
            assert_eq!(cluster_time, anchor)
        }
        other => panic!("{other:?}"),
    }
    stop(handle).await;
}

/// A stop longer than the server's snapshot history window in the middle
/// of a copy: at the restart the stream is behind the history window, so
/// the copy waits until the stream catches up, then completes exactly.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn a_copy_resumes_after_a_stop_longer_than_the_history_window() {
    let m = mongo_with(
        "7.0",
        &["--setParameter", "minSnapshotHistoryWindowInSeconds=20"],
    )
    .await;
    let t = m.filled("t", 300).await;
    let f = Fixture::new(&["t"]);
    let (handle, mut rx) = f.start(&m, online(10, 1)).await;
    let mut events = collect_until(&mut rx, Duration::from_secs(60), |e| {
        reads(e, "t").len() >= 30
    })
    .await;
    stop(handle).await;
    events.extend(drain(rx).await);
    assert!(f.state().await.is_some_and(|(s, _)| s != "completed"));
    t.update_many(doc! {}, doc! {"$set": {"v": 1i64}})
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_secs(25)).await;
    let (handle, mut rx) = f.start(&m, online(10, 1)).await;
    until_completed(&f, &mut rx, &mut events).await;
    let mut held = BTreeMap::new();
    apply(&mut held, &events, "t");
    assert_eq!(held, m.values("t").await);
    stop(handle).await;
}

/// Rows carry the position before their transaction with the copy's
/// progress of now: after the copy completed, no row checkpoint carries
/// the copy's progress (a split transaction commits a row's checkpoint).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn rows_after_the_copy_carry_no_copy_progress() {
    let m = mongo("7.0").await;
    let t = m.filled("t", 50).await;
    let f = Fixture::new(&["t"]);
    let (handle, mut rx) = f.start(&m, online(10, 1)).await;
    let mut events = Vec::new();
    until_completed(&f, &mut rx, &mut events).await;
    let mut s = m.client.start_session().await.unwrap();
    s.start_transaction().await.unwrap();
    t.insert_one(doc! {"_id": 1_001, "v": 1i64})
        .session(&mut s)
        .await
        .unwrap();
    t.insert_one(doc! {"_id": 1_002, "v": 1i64})
        .session(&mut s)
        .await
        .unwrap();
    s.commit_transaction().await.unwrap();
    let after = collect_until(&mut rx, Duration::from_secs(60), |e| {
        e.iter().filter(|e| e.op == Op::Create).count() >= 2
    })
    .await;
    let creates: Vec<&Event> =
        after.iter().filter(|e| e.op == Op::Create).collect();
    assert_eq!(creates.len(), 2);
    for e in creates {
        let cp = e.checkpoint().expect("a row checkpoint");
        let text = String::from_utf8_lossy(cp.as_bytes());
        assert!(!text.contains("snapshot_progress"), "{text}");
    }
    stop(handle).await;
}

/// A source that streams without a snapshot of its own, for table jobs.
fn streaming(chunk_size: usize) -> SnapshotCfg {
    SnapshotCfg {
        mode: SnapshotMode::Never,
        ..online(chunk_size, 1)
    }
}

/// Keep reading until job `id` is done (its done mark taken), then a
/// little more.
async fn until_job_done(
    jobs: &sources::snapshot_jobs::JobStore,
    id: u64,
    rx: &mut Receiver<SourceItem>,
    events: &mut Vec<Event>,
) {
    use sources::snapshot_jobs::JobState;
    let deadline = Instant::now() + Duration::from_secs(180);
    loop {
        events.extend(
            collect_until(rx, Duration::from_millis(200), |_| false).await,
        );
        let state = jobs.get(id).await.unwrap().map(|(_, r)| r.state);
        if state == Some(JobState::Done) {
            events.extend(
                collect_until(rx, Duration::from_secs(1), |_| false).await,
            );
            return;
        }
        assert!(Instant::now() < deadline, "job {id} is {state:?}");
    }
}

/// A table job copies a collection again while the source streams and
/// the collection is written to: no key goes back, the sink ends with
/// exactly the collection's documents, and the job is done.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn a_table_job_copies_a_collection_while_it_streams_and_keeps_no_old_value()
 {
    use sources::snapshot_jobs::{JobOrigin, JobStore};
    let m = mongo("7.0").await;
    let t = m.filled("t", 2_000).await;
    let f = Fixture::new(&["t"]);
    let (handle, mut rx) = f.start(&m, streaming(50)).await;
    timeout(Duration::from_secs(60), handle.ready.wait())
        .await
        .expect("ready");
    let jobs = JobStore::new(Arc::clone(&f.backend), "mongo");
    let (job, created) = jobs
        .create("first", JobOrigin::Rest, vec!["shop.t".into()])
        .await
        .unwrap();
    assert!(created);
    let mut events = collect_until(&mut rx, Duration::from_secs(60), |e| {
        !reads(e, "t").is_empty()
    })
    .await;
    let writes = tokio::spawn(async move {
        for i in 1..200i64 {
            t.update_many(
                doc! {"_id": {"$mod": [10, i % 10]}},
                doc! {"$set": {"v": i}},
            )
            .await
            .unwrap();
            t.insert_one(doc! {"_id": 5_000 + i, "v": i}).await.unwrap();
            if i % 20 == 0 {
                t.delete_one(doc! {"_id": (i * 53) % 2_000 + 1})
                    .await
                    .unwrap();
            }
        }
        t.insert_one(doc! {"_id": 9_999i64, "v": 1_000i64})
            .await
            .unwrap();
    });
    writes.await.unwrap();
    until_job_done(&jobs, job.id, &mut rx, &mut events).await;
    events.extend(
        collect_until(&mut rx, Duration::from_secs(180), |e| {
            e.last().and_then(id_v).is_some_and(|(id, _)| id == 9_999)
        })
        .await,
    );
    no_key_goes_back(&events, "t");
    // The sink had no copy before the job: the job's reads and the
    // stream's changes give the collection as it is.
    let mut held = BTreeMap::new();
    apply(&mut held, &events, "t");
    assert_eq!(held, m.values("t").await);
    stop(handle).await;
}

/// A job stopped part way resumes at its sinks' progress: it copies far
/// fewer documents again than the whole collection, and the sink ends
/// exact.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn an_interrupted_table_job_resumes_at_its_progress() {
    use sources::snapshot_jobs::{JobOrigin, JobState, JobStore};
    let m = mongo("7.0").await;
    let t = m.filled("t", 3_000).await;
    let f = Fixture::new(&["t"]);
    let jobs = JobStore::new(Arc::clone(&f.backend), "mongo");
    let (handle, mut rx) = f.start(&m, streaming(20)).await;
    timeout(Duration::from_secs(60), handle.ready.wait())
        .await
        .expect("ready");
    let (job, _) = jobs
        .create("resume", JobOrigin::Rest, vec!["shop.t".into()])
        .await
        .unwrap();
    let mut first = collect_until(&mut rx, Duration::from_secs(60), |e| {
        reads(e, "t").len() >= 400
    })
    .await;
    stop(handle).await;
    first.extend(drain(rx).await);
    assert_eq!(
        jobs.get(job.id).await.unwrap().unwrap().1.state,
        JobState::Running
    );
    t.delete_one(doc! {"_id": 1}).await.unwrap();
    t.update_one(doc! {"_id": 2_999}, doc! {"$set": {"v": 7i64}})
        .await
        .unwrap();
    let (handle, mut rx) = f.start(&m, streaming(20)).await;
    let mut second = Vec::new();
    until_job_done(&jobs, job.id, &mut rx, &mut second).await;
    let again = reads(&second, "t").len();
    assert!(
        again < 3_000 - 300,
        "the job resumed at the sink's cursor ({again} documents read again)"
    );
    let mut held = BTreeMap::new();
    apply(&mut held, &first, "t");
    apply(&mut held, &second, "t");
    assert_eq!(held, m.values("t").await);
    stop(handle).await;
}

/// A cancelled job stops copying and is cancelled; the stream goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn a_cancelled_table_job_stops_copying() {
    use sources::snapshot_jobs::{JobOrigin, JobState, JobStore};
    let m = mongo("7.0").await;
    let t = m.filled("t", 20_000).await;
    let f = Fixture::new(&["t"]);
    let jobs = JobStore::new(Arc::clone(&f.backend), "mongo");
    let (handle, mut rx) = f.start(&m, streaming(20)).await;
    timeout(Duration::from_secs(60), handle.ready.wait())
        .await
        .expect("ready");
    let (job, _) = jobs
        .create("cancel", JobOrigin::Rest, vec!["shop.t".into()])
        .await
        .unwrap();
    let mut events = collect_until(&mut rx, Duration::from_secs(60), |e| {
        reads(e, "t").len() >= 200
    })
    .await;
    assert!(reads(&events, "t").len() >= 200, "the job copies");
    jobs.cancel(job.id).await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    while jobs.get(job.id).await.unwrap().unwrap().1.state
        != JobState::Cancelled
    {
        events.extend(
            collect_until(&mut rx, Duration::from_millis(200), |_| false).await,
        );
        assert!(Instant::now() < deadline, "not cancelled");
    }
    assert!(reads(&events, "t").len() < 20_000, "the copy stopped early");
    t.insert_one(doc! {"_id": 99_999, "v": 1i64}).await.unwrap();
    let after = collect_until(&mut rx, Duration::from_secs(60), |e| {
        e.iter().any(|e| e.op == Op::Create)
    })
    .await;
    assert!(
        after.iter().any(|e| e.op == Op::Create),
        "the stream goes on"
    );
    stop(handle).await;
}

/// A job queued while the source sees only back-to-back multi-document
/// transactions still starts and completes: MongoDB closes a transaction
/// only at the next change, so the loop is almost never between two.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn a_job_starts_under_back_to_back_transactions() {
    use sources::snapshot_jobs::{JobOrigin, JobState, JobStore};
    use std::sync::atomic::{AtomicBool, Ordering};
    let m = mongo("7.0").await;
    m.filled("t", 500).await;
    let w = m.filled("w", 0).await;
    let f = Fixture::new(&["t", "w"]);
    let (handle, mut rx) = f.start(&m, streaming(50)).await;
    timeout(Duration::from_secs(60), handle.ready.wait())
        .await
        .expect("ready");
    let stop_writes = Arc::new(AtomicBool::new(false));
    let (client, flag) = (m.client.clone(), Arc::clone(&stop_writes));
    let writer = tokio::spawn(async move {
        let mut i = 0i64;
        while !flag.load(Ordering::SeqCst) {
            let Ok(mut s) = client.start_session().await else {
                return;
            };
            if s.start_transaction().await.is_err() {
                return;
            }
            for _ in 0..2 {
                i += 1;
                if w.insert_one(doc! {"_id": i, "v": 0i64})
                    .session(&mut s)
                    .await
                    .is_err()
                {
                    return;
                }
            }
            if s.commit_transaction().await.is_err() {
                return;
            }
        }
    });
    tokio::time::sleep(Duration::from_secs(2)).await;
    let jobs = JobStore::new(Arc::clone(&f.backend), "mongo");
    let (job, _) = jobs
        .create("busy", JobOrigin::Rest, vec!["shop.t".into()])
        .await
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let _ =
            collect_until(&mut rx, Duration::from_millis(200), |_| false).await;
        let state = jobs.get(job.id).await.unwrap().unwrap().1.state;
        if matches!(state, JobState::Copied | JobState::Done) {
            break;
        }
        assert!(Instant::now() < deadline, "the job is {state:?}");
    }
    stop_writes.store(true, Ordering::SeqCst);
    writer.await.unwrap();
    stop(handle).await;
}

/// A job for a view (the snapshot copies plain collections only) fails as
/// a job; the source and its stream go on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires docker"]
async fn a_job_for_a_view_fails_and_the_stream_goes_on() {
    use sources::snapshot_jobs::{JobOrigin, JobState, JobStore};
    let m = mongo("7.0").await;
    let t = m.filled("t", 10).await;
    m.client
        .database("shop")
        .run_command(doc! {"create": "v", "viewOn": "t", "pipeline": []})
        .await
        .unwrap();
    let f = Fixture::new(&["*"]);
    let (handle, mut rx) = f.start(&m, streaming(5)).await;
    timeout(Duration::from_secs(60), handle.ready.wait())
        .await
        .expect("ready");
    let jobs = JobStore::new(Arc::clone(&f.backend), "mongo");
    let (job, _) = jobs
        .create("view", JobOrigin::Rest, vec!["shop.v".into()])
        .await
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    let record = loop {
        let _ =
            collect_until(&mut rx, Duration::from_millis(200), |_| false).await;
        let (_, r) = jobs.get(job.id).await.unwrap().unwrap();
        if r.state == JobState::Failed {
            break r;
        }
        assert!(Instant::now() < deadline, "the job is {:?}", r.state);
    };
    assert!(
        record
            .error
            .as_deref()
            .is_some_and(|e| e.contains("shop.v")),
        "{:?}",
        record.error
    );
    t.insert_one(doc! {"_id": 100, "v": 1i64}).await.unwrap();
    let after = collect_until(&mut rx, Duration::from_secs(60), |e| {
        e.iter().any(|e| e.op == Op::Create)
    })
    .await;
    assert!(
        after.iter().any(|e| e.op == Op::Create),
        "the stream goes on"
    );
    stop(handle).await;
}
