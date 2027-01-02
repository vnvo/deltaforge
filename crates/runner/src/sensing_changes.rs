//! Schema change records (schema sensing design 5.5): a new candidate, a
//! changed candidate and a promotion, each with the old and new
//! fingerprints and a structural diff, kept for the API (a bounded store)
//! and published best effort (a webhook, a Kafka topic).

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use deltaforge_config::ChangesConfig;
use deltaforge_core::doc_schema::{DocKind, DocSchema};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use storage::ArcStorageBackend;
use tracing::warn;

/// Storage namespace of the change records (one queue per pipeline).
pub const CHANGES_NS: &str = "sensing_changes";

/// Candidate changes a rate limit held back.
const METRIC_SUPPRESSED: &str = "deltaforge_sensing_changes_suppressed_total";
/// Records that could not be published (they stay in the store).
const METRIC_PUBLISH_FAILED: &str =
    "deltaforge_sensing_change_publish_failures_total";

/// What changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChangeKind {
    CandidateNew,
    CandidateChanged,
    Promoted,
}

/// Paths (`$`, `$.a.b`, `$.a[]`) that differ between two schemas.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Diff {
    pub added: Vec<String>,
    pub removed: Vec<String>,
    pub retyped: Vec<String>,
}

/// One schema change.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChangeRecord {
    /// The store's id (0 before it is stored).
    #[serde(default)]
    pub seq: u64,
    pub at_ms: i64,
    /// `<namespace.table>:<column>`.
    pub key: String,
    pub kind: ChangeKind,
    pub old_fingerprint: Option<String>,
    pub new_fingerprint: String,
    /// A promotion's version sequence.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sequence: Option<u32>,
    pub diff: Diff,
}

/// The structural difference from `old` (none: everything is added) to
/// `new`, by path and type name.
pub fn diff(old: Option<&DocSchema>, new: &DocSchema) -> Diff {
    let mut a = BTreeMap::new();
    if let Some(old) = old {
        flatten(old, "$".into(), &mut a);
    }
    let mut b = BTreeMap::new();
    flatten(new, "$".into(), &mut b);
    let mut d = Diff::default();
    for (path, ty) in &b {
        match a.get(path) {
            None => d.added.push(path.clone()),
            Some(t) if t != ty => d.retyped.push(path.clone()),
            Some(_) => {}
        }
    }
    d.removed = a.keys().filter(|p| !b.contains_key(*p)).cloned().collect();
    d
}

/// Every path of `doc` with its type name. A field name is quoted when it
/// is not a plain name, so `a.b` (one field) and `a` / `b` (nested) differ.
fn flatten(doc: &DocSchema, path: String, out: &mut BTreeMap<String, String>) {
    out.insert(path.clone(), doc.name());
    match &doc.kind {
        DocKind::Object { fields } => {
            for (f, fd) in fields {
                let seg = if deltaforge_core::doc_schema::is_field_name(f) {
                    format!("{path}.{f}")
                } else {
                    format!("{path}[{}]", serde_json::Value::String(f.clone()))
                };
                flatten(&fd.schema, seg, out);
            }
        }
        DocKind::Array { items } => flatten(items, format!("{path}[]"), out),
        _ => {}
    }
}

/// The bounded store of a pipeline's change records.
pub struct ChangeLog {
    backend: ArcStorageBackend,
    key: String,
    retain: u64,
}

impl ChangeLog {
    pub fn new(
        backend: ArcStorageBackend,
        pipeline: &str,
        retain: u64,
    ) -> Self {
        Self {
            backend,
            key: pipeline.to_string(),
            retain: retain.max(1),
        }
    }

    /// Store `rec` (its `seq` set), dropping the oldest past `retain`.
    pub async fn append(&self, mut rec: ChangeRecord) -> Result<ChangeRecord> {
        let bytes = serde_json::to_vec(&rec)?;
        rec.seq = self
            .backend
            .queue_push(CHANGES_NS, &self.key, &bytes)
            .await?;
        let len = self.backend.queue_len(CHANGES_NS, &self.key).await?;
        if len > self.retain {
            self.backend
                .queue_drop_oldest(
                    CHANGES_NS,
                    &self.key,
                    (len - self.retain) as usize,
                )
                .await?;
        }
        Ok(rec)
    }

    /// Up to `limit` records after `since`, oldest first.
    pub async fn since(
        &self,
        since: u64,
        limit: usize,
    ) -> Result<Vec<ChangeRecord>> {
        let all = self
            .backend
            .queue_peek(CHANGES_NS, &self.key, self.retain as usize)
            .await?;
        let mut out = Vec::new();
        for (id, bytes) in all {
            if id <= since {
                continue;
            }
            let mut rec: ChangeRecord = serde_json::from_slice(&bytes)?;
            rec.seq = id;
            out.push(rec);
            if out.len() >= limit {
                break;
            }
        }
        Ok(out)
    }

    /// Remove every record (pipeline delete).
    pub async fn delete_all(&self) -> Result<()> {
        let len = self.backend.queue_len(CHANGES_NS, &self.key).await?;
        if len > 0 {
            self.backend
                .queue_drop_oldest(CHANGES_NS, &self.key, len as usize)
                .await?;
        }
        Ok(())
    }
}

/// The last candidate record published for a key.
struct Published {
    fingerprint: String,
    schema: DocSchema,
    at: Instant,
}

/// Turns sensor results and promotions into records: rate-limited per key
/// for candidates (a held-back change is in the next record's diff), kept
/// in the store, and published.
pub struct ChangeTracker {
    pipeline: String,
    log: ChangeLog,
    min_interval: Duration,
    published: Mutex<HashMap<String, Published>>,
    pending: Mutex<Vec<ChangeRecord>>,
    publisher: Option<tokio::sync::mpsc::Sender<ChangeRecord>>,
}

impl ChangeTracker {
    pub fn new(
        pipeline: &str,
        cfg: &ChangesConfig,
        backend: ArcStorageBackend,
        publisher: Option<tokio::sync::mpsc::Sender<ChangeRecord>>,
    ) -> Self {
        Self {
            pipeline: pipeline.to_string(),
            log: ChangeLog::new(backend, pipeline, cfg.retain),
            min_interval: Duration::from_secs(cfg.min_interval_secs),
            published: Mutex::new(HashMap::new()),
            pending: Mutex::new(Vec::new()),
            publisher,
        }
    }

    pub fn log(&self) -> &ChangeLog {
        &self.log
    }

    /// The candidate of `key` is `schema` (new or changed): a record,
    /// unless one was published for the key within the interval (then the
    /// change waits for the next one, which diffs against the last
    /// published schema, so nothing is hidden).
    pub fn candidate(&self, key: &str, schema: &DocSchema, now: Instant) {
        let fingerprint = schema.fingerprint();
        let mut published = self.published.lock();
        let (old, kind) = match published.get(key) {
            Some(p) if p.fingerprint == fingerprint => return,
            Some(p) if now.duration_since(p.at) < self.min_interval => {
                metrics::counter!(METRIC_SUPPRESSED, "pipeline" => self.pipeline.clone())
                    .increment(1);
                return;
            }
            Some(p) => (Some(p), ChangeKind::CandidateChanged),
            None => (None, ChangeKind::CandidateNew),
        };
        let rec = ChangeRecord {
            seq: 0,
            at_ms: now_ms(),
            key: key.to_string(),
            kind,
            old_fingerprint: old.map(|p| p.fingerprint.clone()),
            new_fingerprint: fingerprint.clone(),
            sequence: None,
            diff: diff(old.map(|p| &p.schema), schema),
        };
        published.insert(
            key.to_string(),
            Published {
                fingerprint,
                schema: schema.clone(),
                at: now,
            },
        );
        self.pending.lock().push(rec);
    }

    /// A promotion of `key` to `new` (version `sequence`), after `old`:
    /// always a record.
    pub fn promoted(
        &self,
        key: &str,
        old: Option<&DocSchema>,
        new: &DocSchema,
        sequence: u32,
    ) {
        self.pending.lock().push(ChangeRecord {
            seq: 0,
            at_ms: now_ms(),
            key: key.to_string(),
            kind: ChangeKind::Promoted,
            old_fingerprint: old.map(DocSchema::fingerprint),
            new_fingerprint: new.fingerprint(),
            sequence: Some(sequence),
            diff: diff(old, new),
        });
    }

    /// Store and publish the records made so far. A store failure is
    /// logged: change records never stop delivery.
    pub async fn flush(&self) {
        let pending = std::mem::take(&mut *self.pending.lock());
        for rec in pending {
            match self.log.append(rec).await {
                Ok(stored) => {
                    if let Some(tx) = &self.publisher
                        && tx.try_send(stored).is_err()
                    {
                        metrics::counter!(METRIC_PUBLISH_FAILED, "pipeline" => self.pipeline.clone())
                            .increment(1);
                    }
                }
                Err(e) => {
                    warn!(pipeline = %self.pipeline, error = %e, "could not store a schema change record");
                }
            }
        }
    }
}

/// Start the publisher of `cfg` (`None` without a URL or topic): a bounded
/// queue and one task, each record POSTed and/or produced, 3 attempts.
pub fn spawn_publisher(
    pipeline: &str,
    cfg: &ChangesConfig,
    cancel: tokio_util::sync::CancellationToken,
) -> Result<Option<tokio::sync::mpsc::Sender<ChangeRecord>>> {
    if cfg.url.is_none() && cfg.kafka.is_none() {
        return Ok(None);
    }
    let producer = match &cfg.kafka {
        Some(k) => {
            let mut c = rdkafka::ClientConfig::new();
            c.set("bootstrap.servers", &k.brokers);
            for (n, v) in &k.client_conf {
                c.set(n, v);
            }
            let p: rdkafka::producer::FutureProducer = c
                .create()
                .map_err(|e| anyhow::anyhow!("schema change producer: {e}"))?;
            Some((p, k.topic.clone()))
        }
        None => None,
    };
    let url = cfg.url.clone();
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()?;
    let (tx, mut rx) = tokio::sync::mpsc::channel::<ChangeRecord>(1000);
    let pipeline = pipeline.to_string();
    tokio::spawn(async move {
        loop {
            let rec = tokio::select! {
                _ = cancel.cancelled() => return,
                r = rx.recv() => match r { Some(r) => r, None => return },
            };
            let Ok(body) = serde_json::to_vec(&rec) else {
                continue;
            };
            let mut ok = true;
            if let Some(url) = &url {
                ok &= attempt(|| async {
                    client
                        .post(url)
                        .header("content-type", "application/json")
                        .body(body.clone())
                        .send()
                        .await?
                        .error_for_status()
                        .map(|_| ())
                        .map_err(anyhow::Error::from)
                })
                .await;
            }
            if let Some((p, topic)) = &producer {
                ok &= attempt(|| async {
                    let r = rdkafka::producer::FutureRecord::to(topic)
                        .key(rec.key.as_bytes())
                        .payload(&body);
                    p.send(r, Duration::from_secs(10))
                        .await
                        .map(|_| ())
                        .map_err(|(e, _)| anyhow::anyhow!("{e}"))
                })
                .await;
            }
            if !ok {
                metrics::counter!(METRIC_PUBLISH_FAILED, "pipeline" => pipeline.clone())
                    .increment(1);
                warn!(pipeline = %pipeline, key = %rec.key, seq = rec.seq,
                    "could not publish a schema change record (it stays in the store)");
            }
        }
    });
    Ok(Some(tx))
}

/// Run `f` up to 3 times (1 s, 2 s between): whether it succeeded.
async fn attempt<F, Fut>(f: F) -> bool
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = Result<()>>,
{
    for i in 0..3u32 {
        if f().await.is_ok() {
            return true;
        }
        if i < 2 {
            tokio::time::sleep(Duration::from_secs(1 << i)).await;
        }
    }
    false
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// A shared tracker.
pub type ArcChangeTracker = Arc<ChangeTracker>;

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn schema(v: serde_json::Value) -> DocSchema {
        serde_json::from_value(v).unwrap()
    }

    /// Added, removed and retyped paths through nested objects and arrays
    /// of objects; field names that are not plain names never collide with
    /// nested paths.
    #[test]
    fn diff_names_every_changed_path() {
        let old = schema(json!({"type": "object", "fields": {
            "a": {"type": "object", "fields": {"b": {"type": "integer"}, "c": {"type": "string"}}},
            "xs": {"type": "array", "items": {"type": "object", "fields": {"k": {"type": "boolean"}}}},
            "gone": {"type": "string"}
        }}));
        let new = schema(json!({"type": "object", "fields": {
            "a": {"type": "object", "fields": {"b": {"type": "number"}, "c": {"type": "string"}, "d": {"type": "json"}}},
            "xs": {"type": "array", "items": {"type": "object", "fields": {"k": {"type": "boolean", "nullable": true}}}},
            "a.b": {"type": "integer"}
        }}));
        let d = diff(Some(&old), &new);
        assert_eq!(d.added, vec!["$.a.d", r#"$["a.b"]"#]);
        assert_eq!(d.removed, vec!["$.gone"]);
        assert_eq!(d.retyped, vec!["$.a.b", "$.xs[].k"]);
        let first = diff(None, &old);
        assert!(first.removed.is_empty() && first.retyped.is_empty());
        assert!(first.added.contains(&"$.xs[].k".to_string()));
        assert_eq!(diff(Some(&old), &old), Diff::default());
    }

    fn tracker(interval: u64) -> ChangeTracker {
        let cfg = ChangesConfig {
            min_interval_secs: interval,
            retain: 3,
            ..Default::default()
        };
        ChangeTracker::new(
            "p",
            &cfg,
            Arc::new(storage::MemoryStorageBackend::new()),
            None,
        )
    }

    /// Within the interval a change is held back; the next record diffs
    /// against the last published schema, so the held change is in it.
    /// The same schema again makes no record; promotions always do.
    #[tokio::test]
    async fn rate_limited_changes_are_never_hidden() {
        let t = tracker(60);
        let s1 = schema(
            json!({"type": "object", "fields": {"a": {"type": "integer"}}}),
        );
        let s2 = schema(
            json!({"type": "object", "fields": {"a": {"type": "integer"}, "b": {"type": "string"}}}),
        );
        let s3 = schema(
            json!({"type": "object", "fields": {"a": {"type": "string"}, "b": {"type": "string"}}}),
        );
        let t0 = Instant::now();
        t.candidate("shop.t:doc", &s1, t0);
        t.candidate("shop.t:doc", &s1, t0);
        t.candidate("shop.t:doc", &s2, t0 + Duration::from_secs(10));
        t.candidate("shop.t:doc", &s3, t0 + Duration::from_secs(61));
        t.promoted("shop.t:doc", None, &s3, 1);
        t.flush().await;
        let recs = t.log().since(0, 100).await.unwrap();
        let kinds: Vec<ChangeKind> = recs.iter().map(|r| r.kind).collect();
        assert_eq!(
            kinds,
            vec![
                ChangeKind::CandidateNew,
                ChangeKind::CandidateChanged,
                ChangeKind::Promoted
            ]
        );
        assert_eq!(
            recs[1].old_fingerprint.as_deref(),
            Some(s1.fingerprint().as_str())
        );
        assert_eq!(
            recs[1].diff.added,
            vec!["$.b"],
            "the held-back change is in it"
        );
        assert_eq!(recs[1].diff.retyped, vec!["$.a"]);
        assert_eq!(recs[2].sequence, Some(1));
        // Keys sharing a prefix are separate.
        t.candidate("shop.t:doc_2", &s1, t0);
        t.flush().await;
        let recs = t.log().since(recs[2].seq, 100).await.unwrap();
        assert_eq!(recs.len(), 1);
        assert_eq!(recs[0].kind, ChangeKind::CandidateNew);
    }

    /// The store keeps the last `retain` records; `since` pages through
    /// them in order.
    #[tokio::test]
    async fn the_store_keeps_the_last_records() {
        let t = tracker(0);
        for i in 0..5 {
            let s = schema(
                json!({"type": "object", "fields": {"a": {"type": if i % 2 == 0 { "integer" } else { "string" }}}}),
            );
            t.promoted("k:c", None, &s, i + 1);
        }
        t.flush().await;
        let recs = t.log().since(0, 100).await.unwrap();
        let seqs: Vec<Option<u32>> = recs.iter().map(|r| r.sequence).collect();
        assert_eq!(seqs, vec![Some(3), Some(4), Some(5)]);
        assert!(recs.windows(2).all(|w| w[0].seq < w[1].seq));
        let page = t.log().since(recs[0].seq, 1).await.unwrap();
        assert_eq!(page[0].sequence, Some(4));
        t.log().delete_all().await.unwrap();
        assert!(t.log().since(0, 100).await.unwrap().is_empty());
    }
}
