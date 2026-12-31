//! Online snapshot copies, MongoDB side (the engine-neutral driver is
//! [`crate::online_snapshot`]).
//!
//! A chunk is one short snapshot read (a `snapshot: true` session) in
//! `_id` index order. Its view is the session's `atClusterTime` `T`: a
//! write is in the read when its cluster time is at or before `T`, and all
//! events of one MongoDB transaction share their commit's cluster time. So
//! a transaction is visible to the chunk when its cluster time is at or
//! before `T`, and the chunk's bound `H` is `(T, seq u32::MAX)`: the stream
//! has passed it once it received every event of cluster time `T`.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, anyhow, bail};
use deltaforge_core::canonical::CanonicalValue;
use deltaforge_core::incident::{ActionCode, ReasonCode};
use deltaforge_core::{
    Event, Op, SourceError, SourceInfo, SourcePosition, TypeMapping,
};
use mongodb::bson::{RawDocument, RawDocumentBuf, doc};
use mongodb::options::Hint;
use tokio::sync::mpsc;

use super::values::{document_value, id_key, id_of, key_value};
use crate::online_snapshot::Key;
use crate::snapshot_event_id::{
    OwnedIdentityCell, OwnedIdentityValue, snapshot_row_event_id,
};

use super::checkpoint::MongoCheckpoint;
use crate::durable_checkpoint::{DurableWatermark, WmPos};
use crate::online_snapshot::{self, Engine, Mark};
use crate::snapshot_generation::PersistedLineage;
use crate::snapshot_position::{ChunkCursor, PROGRESS_FORMAT, Progress};

pub(crate) type ChunkRequest = online_snapshot::ChunkRequest<Mg>;
pub(crate) type ChunkResult = online_snapshot::ChunkResult<Mg>;
type ChunkRead = online_snapshot::ChunkRead<Mg>;

/// The pause before a chunk is read again for a view that does not yet
/// show what the stream received.
const VISIBLE_PAUSE: Duration = Duration::from_millis(20);

/// A MongoDB stream position: a change's cluster time and its place among
/// the changes of that time (`u32::MAX`: every change of that time).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub(crate) struct MongoPos {
    pub cluster_time: (u32, u32),
    pub seq: u32,
}

impl std::fmt::Display for MongoPos {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}.{}.{}",
            self.cluster_time.0, self.cluster_time.1, self.seq
        )
    }
}

impl MongoPos {
    /// The position of its text (`t.i.seq`, as `Display` writes it).
    pub(crate) fn parse(text: &str) -> Option<Self> {
        let mut parts = text.split('.');
        let (t, i, seq) = (parts.next()?, parts.next()?, parts.next()?);
        if parts.next().is_some() {
            return None;
        }
        Some(Self {
            cluster_time: (t.parse().ok()?, i.parse().ok()?),
            seq: seq.parse().ok()?,
        })
    }

    /// The position of a checkpoint.
    pub(crate) fn of(cp: &MongoCheckpoint) -> Self {
        Self {
            cluster_time: cp.cluster_time,
            seq: cp.seq,
        }
    }
}

/// A source transaction: its cluster time (its commit's) and the place of
/// its first change at that time.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub(crate) struct MongoTx {
    pub cluster_time: (u32, u32),
    pub first_seq: u32,
}

/// The bound of a chunk read at view `view`: the stream has passed it once
/// it received every change of that cluster time.
pub(crate) fn bound(view: (u32, u32)) -> MongoPos {
    MongoPos {
        cluster_time: view,
        seq: u32::MAX,
    }
}

/// Whether a chunk read at `view` may be kept: it must show everything the
/// stream received before the chunk was asked for (`seen`).
pub(crate) fn admit(view: (u32, u32), seen: (u32, u32)) -> bool {
    view >= seen
}

/// Whether a chunk may be read at `seen` when the time is `now_secs`: the
/// server keeps a snapshot read's history for `history_secs`
/// (`minSnapshotHistoryWindowInSeconds`), so a stream behind by most of it
/// holds the copy until it catches up (a read there fails, and ten failures
/// in a row stop the source).
pub(crate) fn fresh_enough(
    now_secs: u64,
    seen: (u32, u32),
    history_secs: u64,
) -> bool {
    now_secs.saturating_sub(u64::from(seen.0)) < history_secs * 4 / 5
}

/// The server's snapshot history window in seconds (300 when it cannot be
/// read).
pub(crate) async fn history_window_secs(client: &mongodb::Client) -> u64 {
    client
        .database("admin")
        .run_command(
            doc! {"getParameter": 1, "minSnapshotHistoryWindowInSeconds": 1},
        )
        .await
        .ok()
        .and_then(|d| match d.get("minSnapshotHistoryWindowInSeconds") {
            Some(mongodb::bson::Bson::Int32(v)) => u64::try_from(*v).ok(),
            Some(mongodb::bson::Bson::Int64(v)) => u64::try_from(*v).ok(),
            _ => None,
        })
        .unwrap_or(300)
}

/// The first `_id` window key that one chunk read returned twice: two
/// documents with one `_id` on different shards of a sharded collection.
pub(crate) fn repeated_id(keys: &[Key]) -> Option<&Key> {
    let mut seen = std::collections::HashSet::with_capacity(keys.len());
    keys.iter().find(|k| !seen.insert(*k))
}

/// The key columns of a copied document, as a change event's `documentKey`
/// gives them: the shard key fields the document has (`shard_key`, in
/// shard key order, without `_id`), then `_id`. A shard key field inside a
/// sub-document is refused.
pub(crate) fn snapshot_key(
    d: &RawDocument,
    shard_key: &[String],
) -> Result<Vec<(String, CanonicalValue)>, String> {
    let mut out = Vec::with_capacity(shard_key.len() + 1);
    for f in shard_key {
        if f.contains('.') {
            return Err(format!(
                "the shard key field {f} is inside a sub-document; such \
                 shard keys are not supported"
            ));
        }
        if let Some(v) = d
            .get(f)
            .map_err(|e| format!("a document is not valid BSON: {e}"))?
        {
            out.push((f.clone(), key_value(v)?));
        }
    }
    let id = d
        .get("_id")
        .map_err(|e| format!("a document is not valid BSON: {e}"))?
        .ok_or_else(|| "a document has no _id".to_string())?;
    out.push(("_id".to_string(), key_value(id)?));
    Ok(out)
}

/// The shard key fields of `db.coll` other than `_id`, in order (empty for
/// a collection that is not sharded).
async fn shard_key(
    client: &mongodb::Client,
    db: &str,
    coll: &str,
) -> anyhow::Result<Vec<String>> {
    let found = client
        .database("config")
        .collection::<mongodb::bson::Document>("collections")
        .find_one(doc! {"_id": format!("{db}.{coll}")})
        .await
        .with_context(|| {
            format!("read the shard key of {db}.{coll} (config.collections)")
        })?;
    Ok(found
        .and_then(|d| d.get_document("key").ok().cloned())
        .map(|k| k.keys().filter(|f| *f != "_id").cloned().collect())
        .unwrap_or_default())
}

/// What a lane's reader needs.
#[derive(Clone)]
pub(crate) struct Reader {
    /// The registered versions of the collections' key shapes.
    pub versions: Arc<super::versions::Versions>,
    /// The source's id (for its incidents).
    pub source_id: String,
    /// The deployment is a sharded cluster: rows carry the shard key.
    pub sharded: bool,
    pub client: mongodb::Client,
    pub lineage: PersistedLineage,
    pub tenant: String,
    pub json_mode: deltaforge_config::JsonMode,
    /// The generation's number, or `JOB_GENERATION_BASE + id` for a job.
    pub generation: u64,
}

impl Reader {
    /// Answer `requests` on `results` until the driver goes away.
    async fn run(
        self,
        mut requests: mpsc::Receiver<ChunkRequest>,
        results: mpsc::Sender<ChunkResult>,
    ) {
        while let Some(req) = requests.recv().await {
            let outcome = self.read(&req).await;
            if results
                .send(ChunkResult {
                    id: req.id,
                    outcome,
                })
                .await
                .is_err()
            {
                return;
            }
        }
    }

    /// One chunk: a snapshot read at `req.seen` of up to `limit` documents
    /// after `req.after`, in `_id` index order (a view older than what the
    /// stream received is never kept).
    async fn read(&self, req: &ChunkRequest) -> anyhow::Result<ChunkRead> {
        let (db, name) = (&req.item.qualifier, &req.item.table);
        let after = req
            .after
            .as_ref()
            .map(id_of)
            .transpose()
            .map_err(|e| anyhow!("{db}.{name}: {e}"))?;
        // A sharded collection's rows carry its shard key, as its change
        // events' `documentKey` does.
        let shard_key = if self.sharded {
            shard_key(&self.client, db, name).await?
        } else {
            Vec::new()
        };
        loop {
            // The read is at the time the stream received through: the
            // stream has passed (or soon passes) the chunk's bound without
            // waiting for a later oplog entry.
            let mut session = self
                .client
                .start_session()
                .snapshot(true)
                .snapshot_time(mongodb::bson::Timestamp {
                    time: req.seen.0,
                    increment: req.seen.1,
                })
                .await
                .context("start a snapshot session")?;
            let coll =
                self.client.database(db).collection::<RawDocumentBuf>(name);
            // `min` is inclusive: one more document, the first skipped
            // when it is `after` itself.
            let n = req.limit + usize::from(after.is_some());
            let mut find = coll
                .find(doc! {})
                .sort(doc! {"_id": 1})
                .hint(Hint::Keys(doc! {"_id": 1}))
                .limit(i64::try_from(n).unwrap_or(i64::MAX))
                .batch_size(u32::try_from(n).unwrap_or(u32::MAX));
            if let Some(a) = &after {
                find = find.min(doc! {"_id": a.clone()});
            }
            let mut cursor = find
                .session(&mut session)
                .await
                .with_context(|| format!("read a chunk of {db}.{name}"))?;
            let mut docs = Vec::with_capacity(n);
            while let Some(d) = cursor.next(&mut session).await {
                docs.push(
                    d.with_context(|| format!("read a chunk of {db}.{name}"))?,
                );
            }
            let Some(t) = session.snapshot_time() else {
                bail!("the snapshot read of {db}.{name} has no cluster time");
            };
            let view = (t.time, t.increment);
            if !admit(view, req.seen) {
                tokio::time::sleep(VISIBLE_PAUSE).await;
                continue;
            }
            // Documents in `_id` order: one `_id` twice (on two shards)
            // cannot be copied exactly; the skip below could drop either.
            let ids: Vec<Key> = docs
                .iter()
                .filter_map(|d| {
                    d.get("_id").ok().flatten().and_then(|v| id_key(v).ok())
                })
                .collect();
            if let Some(k) = repeated_id(&ids) {
                let id = k.first().cloned().flatten().unwrap_or_default();
                return Err(super::source::source_incident(
                    &self.source_id,
                    ReasonCode::MongodbDuplicateId,
                    "duplicate_id",
                    Some(&format!("{db}.{name}")),
                    ActionCode::Resnapshot,
                    SourceError::Schema {
                        details: format!(
                            "collection {db}.{name}: two documents have _id {id}; a \
                             sharded collection needs a unique _id across shards for \
                             the copy"
                        )
                        .into(),
                    },
                )
                .into());
            }
            // Exactly `after` (type, value and field order; a NaN too):
            // never a different document with an equal value.
            if let (Some(a), Some(first)) = (&req.after, docs.first())
                && first
                    .get("_id")
                    .ok()
                    .flatten()
                    .and_then(|v| id_key(v).ok())
                    .as_ref()
                    == Some(a)
            {
                docs.remove(0);
            }
            let end = docs.len() < req.limit;
            docs.truncate(req.limit);
            let mut rows = Vec::with_capacity(docs.len());
            let mut keys = Vec::with_capacity(docs.len());
            for d in &docs {
                let (mut ev, key) = self.row(db, name, d, view, &shard_key)?;
                // A copied row has the version of its key columns, as a
                // change of the same document does.
                let cols = snapshot_key(d, &shard_key)
                    .map_err(|e| anyhow!("{db}.{name}: {e}"))?;
                let stamp = self.versions.of(db, name, &cols).await?;
                ev.schema_version = Some(stamp.fingerprint.to_string());
                ev.schema_sequence = Some(stamp.sequence);
                rows.push(ev);
                keys.push(key);
            }
            return Ok(ChunkRead {
                last: keys.last().cloned(),
                rows,
                keys,
                view,
                h: bound(view),
                end,
            });
        }
    }

    /// One document as a snapshot row and its window key.
    fn row(
        &self,
        db: &str,
        coll: &str,
        d: &RawDocumentBuf,
        view: (u32, u32),
        shard_key: &[String],
    ) -> anyhow::Result<(Event, Key)> {
        let schema = |details: String| SourceError::Schema {
            details: format!("{db}.{coll}: {details}").into(),
        };
        let id = d
            .get("_id")
            .map_err(|e| schema(format!("a document is not valid BSON: {e}")))?
            .ok_or_else(|| schema("a document has no _id".into()))?;
        let key = id_key(id).map_err(schema)?;
        let after = super::source::row(
            &snapshot_key(d, shard_key).map_err(schema)?,
            document_value(d, self.json_mode).map_err(schema)?,
        )?;
        let id_text = key[0].clone().unwrap_or_default();
        let event_id = snapshot_row_event_id(
            &self.lineage.as_source_lineage(),
            self.generation,
            db,
            coll,
            &[OwnedIdentityValue {
                name: "_id".to_string(),
                cell: OwnedIdentityCell::Text(id_text),
            }],
        );
        let ts_ms = i64::from(view.0) * 1000;
        let source = SourceInfo {
            version: concat!("deltaforge-", env!("CARGO_PKG_VERSION"))
                .to_string(),
            connector: "mongodb".to_string(),
            name: String::new(),
            ts_ms,
            db: db.to_string(),
            schema: None,
            table: coll.to_string(),
            snapshot: Some("true".to_string()),
            position: SourcePosition {
                snapshot_generation: Some(self.generation),
                ..Default::default()
            },
        };
        let ev = Event::new_row(
            event_id,
            source,
            Op::Read,
            None,
            Some(after),
            TypeMapping::V2,
            ts_ms,
            0,
        )
        .with_tenant(self.tenant.clone());
        Ok((ev, key))
    }
}

/// MongoDB as an online snapshot engine (module docs).
pub(crate) struct Mg;

impl Engine for Mg {
    const SOURCE: &'static str = "mongodb";
    type Tx = MongoTx;
    type View = (u32, u32);
    type Pos = MongoPos;
    type Anchor = MongoCheckpoint;
    type Reader = Reader;
    type Seen = (u32, u32);

    fn visible(view: &(u32, u32), tx: &MongoTx) -> bool {
        tx.cluster_time <= *view
    }

    fn passed(pos: &MongoPos, bound: &MongoPos) -> bool {
        pos >= bound
    }

    fn spawn_reader(
        reader: Reader,
        requests: mpsc::Receiver<ChunkRequest>,
        results: mpsc::Sender<ChunkResult>,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(reader.run(requests, results))
    }

    fn members(
        mark: Mark<'_, Self>,
        seq: u64,
        cursor: ChunkCursor,
        done: bool,
    ) -> Arc<str> {
        match mark {
            Mark::Generation {
                chain,
                generation,
                anchor,
            } => Arc::from(
                Progress {
                    format: PROGRESS_FORMAT,
                    snapshot_chain: chain.to_string(),
                    generation,
                    anchor: anchor.clone(),
                    seq,
                    cursor,
                }
                .members(),
            ),
            Mark::Job { id, cancelled } => Arc::from(format!(
                ",\"snapshot_job\":{}",
                serde_json::to_string(&crate::snapshot_jobs::JobMark {
                    id,
                    seq,
                    done,
                    cancelled: done && cancelled,
                    cursor,
                })
                .expect("a job mark serializes")
            )),
        }
    }

    fn watermark(
        lineage: &PersistedLineage,
        mark: Mark<'_, Self>,
        pos: &MongoPos,
        seq: u64,
        completed: bool,
    ) -> Option<Arc<[u8]>> {
        let pos = match mark {
            Mark::Generation {
                chain,
                generation,
                anchor,
            } => WmPos::MongodbSnapshotProgress {
                snapshot_chain: chain.to_string(),
                generation,
                anchor_cluster_time: anchor.cluster_time,
                anchor_seq: anchor.seq,
                cluster_time: pos.cluster_time,
                seq_in_time: pos.seq,
                seq,
                completed,
            },
            Mark::Job { id, .. } => WmPos::MongodbJob {
                cluster_time: pos.cluster_time,
                seq_in_time: pos.seq,
                job: id,
                seq,
                done: completed,
            },
        };
        Some(Arc::from(
            DurableWatermark::new(lineage.clone(), pos).to_bytes(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pos(t: u32, i: u32, seq: u32) -> MongoPos {
        MongoPos {
            cluster_time: (t, i),
            seq,
        }
    }

    fn tx(t: u32, i: u32) -> MongoTx {
        MongoTx {
            cluster_time: (t, i),
            first_seq: 0,
        }
    }

    #[test]
    fn chunks_wait_while_the_stream_is_behind_the_history_window() {
        // A 300 s window: chunks until the stream is 240 s behind.
        assert!(fresh_enough(1_000, (900, 5), 300));
        assert!(fresh_enough(1_000, (761, 0), 300));
        assert!(!fresh_enough(1_000, (760, 0), 300));
        assert!(!fresh_enough(1_000, (100, 0), 300));
        // A clock behind the server's: never held.
        assert!(fresh_enough(1_000, (1_005, 0), 300));
    }

    #[test]
    fn a_chunk_with_a_repeated_id_is_refused() {
        let k = |s: &str| vec![Some(s.to_string())];
        assert_eq!(repeated_id(&[k("1"), k("2"), k("2")]), Some(&k("2")));
        assert_eq!(repeated_id(&[k("1"), k("2")]), None);
    }

    #[test]
    fn snapshot_key_columns_follow_the_shard_key() {
        use mongodb::bson::rawdoc;
        let d = rawdoc! {"_id": 7, "region": -1, "qty": 3};
        let names = |cols: Vec<(String, CanonicalValue)>| {
            cols.into_iter().map(|(n, _)| n).collect::<Vec<_>>()
        };
        assert_eq!(names(snapshot_key(&d, &[]).unwrap()), ["_id"]);
        assert_eq!(
            names(snapshot_key(&d, &["region".to_string()]).unwrap()),
            ["region", "_id"]
        );
        // A shard key field the document does not have is left out.
        assert_eq!(
            names(snapshot_key(&d, &["zone".to_string()]).unwrap()),
            ["_id"]
        );
        let e = snapshot_key(&d, &["a.b".to_string()]).unwrap_err();
        assert!(e.contains("a.b"), "{e}");
    }

    #[test]
    fn a_view_older_than_the_stream_is_read_again() {
        assert!(!admit((10, 1), (10, 2)));
        assert!(admit((10, 2), (10, 2)));
        assert!(admit((11, 0), (10, 2)));
    }

    /// A one-member replica set of `tag`.
    async fn mongo(
        tag: &str,
    ) -> (
        testcontainers::ContainerAsync<testcontainers::GenericImage>,
        mongodb::Client,
    ) {
        use gate_ownership::GateOwned;
        use mongodb::bson::doc;
        use testcontainers::core::{IntoContainerPort, WaitFor};
        use testcontainers::runners::AsyncRunner;
        use testcontainers::{GenericImage, ImageExt};
        let c = GenericImage::new("mongo", tag)
            .with_wait_for(WaitFor::message_on_stdout(
                "Waiting for connections",
            ))
            .with_exposed_port(27017.tcp())
            .with_cmd(["--replSet", "rs0", "--bind_ip_all"])
            .gate_owned()
            .start()
            .await
            .expect("start mongo");
        let port = c.get_host_port_ipv4(27017).await.unwrap();
        let client = mongodb::Client::with_uri_str(format!(
            "mongodb://127.0.0.1:{port}/?directConnection=true"
        ))
        .await
        .unwrap();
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
                return (c, client);
            }
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        }
        panic!("the replica set has no primary");
    }

    #[tokio::test]
    #[ignore = "live: needs Docker (mongo:7.0)"]
    async fn documents_with_mixed_id_types_are_each_copied_once() {
        use mongodb::bson::{Bson, doc, oid::ObjectId};
        let (_c, client) = mongo("7.0").await;
        let coll = client
            .database("shop")
            .collection::<mongodb::bson::Document>("mixed");
        let oid = ObjectId::new();
        coll.insert_many([
            doc! {"_id": "a", "v": 1},
            doc! {"_id": 1, "v": 2},
            doc! {"_id": {"x": 1}, "v": 3},
            doc! {"_id": 2.5, "v": 4},
            doc! {"_id": oid, "v": 5},
        ])
        .await
        .unwrap();
        let reader = Reader {
            versions: super::super::versions::for_tests().await,
            source_id: "mongo".into(),
            sharded: false,
            client: client.clone(),
            lineage: PersistedLineage::Mongodb {
                replica_set: [1u8; 12],
            },
            tenant: "t".into(),
            json_mode: deltaforge_config::JsonMode::Relaxed,
            generation: 1,
        };
        let (req_tx, req_rx) = mpsc::channel(1);
        let (res_tx, mut res_rx) = mpsc::channel(1);
        let task = Mg::spawn_reader(reader, req_rx, res_tx);
        let item = super::super::generation::plan_item("shop", "mixed");
        let seen = client
            .database("admin")
            .run_command(doc! {"hello": 1})
            .await
            .unwrap()
            .get_timestamp("operationTime")
            .map(|t| (t.time, t.increment))
            .unwrap();
        let mut after = None;
        let mut ids = Vec::new();
        for id in 0.. {
            req_tx
                .send(ChunkRequest {
                    id,
                    item: item.clone(),
                    after: after.clone(),
                    limit: 2,
                    seen,
                })
                .await
                .unwrap();
            let r = res_rx.recv().await.unwrap();
            assert_eq!(r.id, id);
            let read = r.outcome.unwrap();
            assert_eq!(read.rows.len(), read.keys.len());
            assert_eq!(read.h, bound(read.view));
            for k in &read.keys {
                ids.push(super::super::values::id_of(k).unwrap());
            }
            if read.end {
                break;
            }
            after = read.last.clone();
        }
        drop(req_tx);
        task.await.unwrap();
        // Every document once, in BSON order: numbers, strings, objects,
        // ObjectIds.
        assert_eq!(
            ids,
            vec![
                Bson::Int32(1),
                Bson::Double(2.5),
                Bson::String("a".into()),
                Bson::Document(doc! {"x": 1}),
                Bson::ObjectId(oid),
            ]
        );
    }

    #[tokio::test]
    #[ignore = "live: needs Docker (mongo:7.0)"]
    async fn a_deleted_last_document_hides_no_other_and_nan_moves_on() {
        use mongodb::bson::{Bson, doc};
        let (_c, client) = mongo("7.0").await;
        let coll = client
            .database("shop")
            .collection::<mongodb::bson::Document>("odd");
        // In `_id` order: NaN, 5, {a:1,b:2}, {b:2,a:1} (two different
        // `_id`s: field order counts).
        coll.insert_many([
            doc! {"_id": {"b": 2, "a": 1}},
            doc! {"_id": {"a": 1, "b": 2}},
            doc! {"_id": 5},
            doc! {"_id": f64::NAN},
        ])
        .await
        .unwrap();
        let reader = Reader {
            versions: super::super::versions::for_tests().await,
            source_id: "mongo".into(),
            sharded: false,
            client: client.clone(),
            lineage: PersistedLineage::Mongodb {
                replica_set: [1u8; 12],
            },
            tenant: "t".into(),
            json_mode: deltaforge_config::JsonMode::Relaxed,
            generation: 1,
        };
        let (req_tx, req_rx) = mpsc::channel(1);
        let (res_tx, mut res_rx) = mpsc::channel(1);
        let task = Mg::spawn_reader(reader, req_rx, res_tx);
        let item = super::super::generation::plan_item("shop", "odd");
        let mut after = None;
        let mut keys: Vec<Key> = Vec::new();
        for id in 0..10 {
            // The time now: the reads must see the delete below.
            let t = client
                .database("admin")
                .run_command(doc! {"hello": 1})
                .await
                .unwrap()
                .get_timestamp("operationTime")
                .map(|t| (t.time, t.increment))
                .unwrap();
            req_tx
                .send(ChunkRequest {
                    id,
                    item: item.clone(),
                    after: after.clone(),
                    limit: 1,
                    seen: t,
                })
                .await
                .unwrap();
            let read = res_rx.recv().await.unwrap().outcome.unwrap();
            keys.extend(read.keys.iter().cloned());
            if read.end {
                break;
            }
            // The last document read is gone before the next chunk.
            if read
                .keys
                .first()
                .map(|k| super::super::values::id_of(k).unwrap())
                == Some(Bson::Document(doc! {"a": 1, "b": 2}))
            {
                coll.delete_one(doc! {"_id": {"a": 1, "b": 2}})
                    .await
                    .unwrap();
            }
            after = read.last.clone();
        }
        drop(req_tx);
        task.await.unwrap();
        let want: Vec<Key> = [
            Bson::Double(f64::NAN),
            Bson::Int32(5),
            Bson::Document(doc! {"a": 1, "b": 2}),
            Bson::Document(doc! {"b": 2, "a": 1}),
        ]
        .into_iter()
        .map(|b| {
            let raw = mongodb::bson::RawBson::try_from(b).unwrap();
            super::super::values::id_key(raw.as_raw_bson_ref()).unwrap()
        })
        .collect();
        assert_eq!(keys, want, "each document once, in _id order");
    }

    #[test]
    fn a_transaction_at_the_view_time_is_visible() {
        let view = (10, 2);
        assert!(Mg::visible(&view, &tx(10, 2)));
        assert!(!Mg::visible(&view, &tx(10, 3)));
        assert!(Mg::visible(&view, &tx(9, 9)));
    }

    #[test]
    fn the_stream_passes_a_bound_only_after_its_cluster_time() {
        let b = bound((10, 2));
        assert!(!Mg::passed(&pos(10, 2, 7), &b));
        assert!(Mg::passed(&pos(10, 3, 0), &b));
        assert!(Mg::passed(&pos(10, 2, u32::MAX), &b));
        assert!(!Mg::passed(&pos(10, 1, u32::MAX), &b));
    }

    #[test]
    fn members_and_watermarks_of_a_generation_and_a_job() {
        let lineage = PersistedLineage::Mongodb {
            replica_set: [1u8; 12],
        };
        let anchor = super::super::checkpoint::MongoCheckpoint::new(
            "rs".into(),
            (5, 1),
            u32::MAX,
            vec![1],
        );
        let g = || Mark::Generation {
            chain: "c",
            generation: 2,
            anchor: &anchor,
        };
        let j = || Mark::Job {
            id: 4,
            cancelled: false,
        };
        assert!(
            Mg::members(g(), 1, ChunkCursor::default(), false)
                .starts_with(",\"snapshot_progress\":")
        );
        assert!(
            Mg::members(j(), 1, ChunkCursor::default(), true)
                .starts_with(",\"snapshot_job\":")
        );
        let wm = |m| {
            crate::durable_checkpoint::DurableWatermark::parse(
                &Mg::watermark(&lineage, m, &pos(10, 1, 0), 3, false).unwrap(),
            )
            .unwrap()
            .version
        };
        assert_eq!(wm(g()), 12);
        assert_eq!(wm(j()), 13);
    }
}
