//! Exactly-once Kafka delivery: the progress topic.
//!
//! An exactly-once sink writes, in every Kafka transaction, one progress
//! record with the source position the transaction covers, to a compacted
//! progress topic shared by every exactly-once sink on the cluster. The record
//! commits with the batch or not at all, so it is the sink's authoritative
//! position: a restart reads the last committed record for its key and never
//! commits a source transaction twice (`docs/src/guarantees.md`).
//!
//! The record's key is `{pipeline}/{sink}`; its partition is chosen here from
//! the key and the topic's partition count (never by the client's
//! partitioner), so the writer and a later reader agree on it.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use anyhow::{Context, anyhow, bail};
use rdkafka::admin::{
    AdminClient, AdminOptions, NewTopic, ResourceSpecifier, TopicReplication,
};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::error::KafkaError;
use rdkafka::types::RDKafkaErrorCode;
use rdkafka::{Message, Offset, TopicPartitionList};
use serde::{Deserialize, Serialize};
use tracing::info;

/// Version of the progress record's value.
const FORMAT: u32 = 1;
/// Partitions of a progress topic this sink creates.
const CREATED_PARTITIONS: i32 = 16;
/// Records read first from the end of the key's partition; the window grows
/// eightfold until the record is found or the partition's start is reached.
const FIRST_WINDOW: i64 = 1024;
/// Rolls the active segment hourly so that compaction can clean it.
const SEGMENT_MS: &str = "3600000";
/// How long a topic created elsewhere may take to show its settings.
const SETTLE: Duration = Duration::from_secs(10);

/// One committed position of one exactly-once sink.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProgressRecord {
    pub pipeline: String,
    pub sink: String,
    /// The source checkpoint (as stored for the sink) the transaction covers.
    pub checkpoint: Vec<u8>,
    /// The durable watermark of the same source state.
    pub watermark: Vec<u8>,
    /// The producer that committed it.
    pub transactional_id: String,
}

#[derive(Serialize, Deserialize)]
struct Wire {
    format: u32,
    pipeline: String,
    sink: String,
    checkpoint: String,
    watermark: String,
    transactional_id: String,
}

impl ProgressRecord {
    pub fn encode(&self) -> Vec<u8> {
        serde_json::to_vec(&Wire {
            format: FORMAT,
            pipeline: self.pipeline.clone(),
            sink: self.sink.clone(),
            checkpoint: hex::encode(&self.checkpoint),
            watermark: hex::encode(&self.watermark),
            transactional_id: self.transactional_id.clone(),
        })
        .expect("progress record serializes")
    }

    pub fn decode(bytes: &[u8]) -> anyhow::Result<Self> {
        let w: Wire =
            serde_json::from_slice(bytes).context("progress record")?;
        if w.format != FORMAT {
            bail!(
                "progress record format {} (this build reads {FORMAT})",
                w.format
            );
        }
        Ok(Self {
            pipeline: w.pipeline,
            sink: w.sink,
            checkpoint: hex::decode(&w.checkpoint)
                .context("progress record checkpoint")?,
            watermark: hex::decode(&w.watermark)
                .context("progress record watermark")?,
            transactional_id: w.transactional_id,
        })
    }
}

/// The progress key of a sink.
pub fn progress_key(pipeline: &str, sink: &str) -> String {
    format!("{pipeline}/{sink}")
}

/// The partition holding `key` in a topic of `partitions` partitions
/// (FNV-1a, stable across versions and platforms).
pub fn partition_for(key: &str, partitions: i32) -> i32 {
    assert!(partitions > 0, "a topic has at least one partition");
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in key.as_bytes() {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    (h % partitions as u64) as i32
}

/// Replication of a progress topic created on a cluster of `brokers`:
/// `(replication factor, min.insync.replicas)`.
pub fn created_replication(brokers: usize) -> (i32, i32) {
    let rf = brokers.clamp(1, 3) as i32;
    (rf, rf.min(2))
}

/// Why an existing progress topic is unsafe, if it is: anything but
/// compaction alone can delete a sink's last record (time or size
/// retention under `delete`).
pub fn unsafe_settings(configs: &HashMap<String, String>) -> Option<String> {
    let policy = configs
        .get("cleanup.policy")
        .map(String::as_str)
        .unwrap_or("delete");
    let parts: Vec<&str> = policy.split(',').map(str::trim).collect();
    (parts != ["compact"]).then(|| {
        format!(
            "cleanup.policy is `{policy}`; a progress topic must be \
             `compact` only, or retention could delete a sink's committed \
             position"
        )
    })
}

/// Create the progress topic `topic` when missing; refuse an existing one
/// with unsafe settings. Returns its partition count.
pub async fn ensure_topic(
    client: &ClientConfig,
    topic: &str,
    timeout: Duration,
) -> anyhow::Result<i32> {
    let admin: AdminClient<DefaultClientContext> =
        client.create().context("create a Kafka admin client")?;
    let metadata = admin
        .inner()
        .fetch_metadata(None, timeout)
        .context("read the Kafka cluster metadata")?;
    let brokers = metadata.brokers().len();
    let exists = metadata.topics().iter().any(|t| t.name() == topic);
    let opts = AdminOptions::new().request_timeout(Some(timeout));
    let mut created_here = false;
    if !exists {
        let (rf, min_isr) = created_replication(brokers);
        let min_isr = min_isr.to_string();
        let new = NewTopic::new(
            topic,
            CREATED_PARTITIONS,
            TopicReplication::Fixed(rf),
        )
        .set("cleanup.policy", "compact")
        .set("min.insync.replicas", &min_isr)
        .set("segment.ms", SEGMENT_MS);
        let created = admin
            .create_topics([&new], &opts)
            .await
            .context("create the progress topic")?;
        for r in created {
            match r {
                Ok(_) => {
                    created_here = true;
                    info!(
                        topic,
                        partitions = CREATED_PARTITIONS,
                        replication = rf,
                        min_insync = %min_isr,
                        "created the exactly-once progress topic"
                    );
                }
                Err((_, RDKafkaErrorCode::TopicAlreadyExists)) => {}
                Err((t, code)) => {
                    bail!("create the progress topic {t}: {code}")
                }
            }
        }
    }
    // A topic's settings and partitions reach every broker shortly after it
    // is created: a new topic briefly reads with the broker's defaults. A
    // topic created here is compacted by construction; another one is read
    // again until its settings are stable or the time is up.
    let deadline = Instant::now() + timeout.min(SETTLE);
    loop {
        let unsafe_why = if created_here {
            None
        } else {
            let described = admin
                .describe_configs([&ResourceSpecifier::Topic(topic)], &opts)
                .await
                .context("read the progress topic's settings")?;
            let resource = described
                .into_iter()
                .next()
                .ok_or_else(|| anyhow!("no settings returned for {topic}"))?
                .map_err(|code| {
                    anyhow!("read the settings of {topic}: {code}")
                })?;
            let configs: HashMap<String, String> = resource
                .entries
                .into_iter()
                .filter_map(|e| e.value.map(|v| (e.name, v)))
                .collect();
            unsafe_settings(&configs)
        };
        let partitions = admin
            .inner()
            .fetch_metadata(Some(topic), timeout)
            .context("read the progress topic's partitions")?
            .topics()
            .iter()
            .find(|t| t.name() == topic)
            // Usable only once every partition has a leader: a new topic's
            // partitions are listed before their leaders are elected, and a
            // read or write before then fails.
            .filter(|t| {
                t.partitions()
                    .iter()
                    .all(|p| p.leader() >= 0 && p.error().is_none())
            })
            .map(|t| t.partitions().len() as i32)
            .unwrap_or(0);
        match (unsafe_why, partitions) {
            (None, n) if n > 0 => return Ok(n),
            (why, _) if Instant::now() >= deadline => bail!(
                "the progress topic {topic} is unsafe: {}",
                why.unwrap_or_else(|| {
                    "it has no partitions, or a partition has no leader".into()
                })
            ),
            _ => tokio::time::sleep(Duration::from_millis(250)).await,
        }
    }
}

/// Whether `e` only says a partition's leader is moving or not elected yet.
fn leader_moving(e: &KafkaError) -> bool {
    matches!(
        e.rdkafka_error_code(),
        Some(
            RDKafkaErrorCode::NotLeaderForPartition
                | RDKafkaErrorCode::LeaderNotAvailable
                | RDKafkaErrorCode::UnknownTopicOrPartition
        )
    )
}

/// The last committed progress record of `key` in `partition` of `topic`
/// (`read_committed`: a transaction that never committed is never seen).
pub async fn read_last(
    client: &ClientConfig,
    topic: &str,
    partition: i32,
    key: &str,
    timeout: Duration,
) -> anyhow::Result<Option<ProgressRecord>> {
    let mut cfg = client.clone();
    cfg.set(
        "group.id",
        format!("deltaforge-progress-{}", uuid::Uuid::new_v4()),
    )
    .set("enable.auto.commit", "false")
    .set("isolation.level", "read_committed")
    .set("enable.partition.eof", "true")
    .set("auto.offset.reset", "earliest");
    let consumer: StreamConsumer =
        cfg.create().context("create a progress reader")?;
    let deadline = Instant::now() + timeout;
    let (low, high) = loop {
        let left = deadline.saturating_duration_since(Instant::now());
        match consumer.fetch_watermarks(topic, partition, left) {
            Ok(marks) => break marks,
            // A leader change (election, broker restart) is transient: read
            // again until the time is up.
            Err(e) if leader_moving(&e) && !left.is_zero() => {
                tokio::time::sleep(Duration::from_millis(250)).await
            }
            Err(e) => {
                return Err(e).context("read the progress partition's offsets");
            }
        }
    };
    let mut window = FIRST_WINDOW;
    loop {
        let start = (high - window).max(low);
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset(topic, partition, Offset::Offset(start))
            .context("position the progress reader")?;
        consumer
            .assign(&tpl)
            .context("assign the progress partition")?;
        let mut last: Option<Vec<u8>> = None;
        if start < high {
            loop {
                let left = deadline.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    bail!("reading the progress topic {topic} timed out");
                }
                match tokio::time::timeout(left, consumer.recv()).await {
                    Err(_) => {
                        bail!("reading the progress topic {topic} timed out")
                    }
                    Ok(Err(KafkaError::PartitionEOF(_))) => break,
                    Ok(Err(e)) => {
                        return Err(e).context("read the progress topic");
                    }
                    Ok(Ok(m)) => {
                        if m.key() == Some(key.as_bytes()) {
                            last = m.payload().map(<[u8]>::to_vec);
                        }
                    }
                }
            }
        }
        if let Some(bytes) = last {
            return ProgressRecord::decode(&bytes).map(Some);
        }
        if start <= low {
            return Ok(None);
        }
        window = window.saturating_mul(8);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A moving or not-yet-elected leader is waited out; any other error is not.
    #[test]
    fn only_leader_moves_are_retried() {
        use RDKafkaErrorCode as C;
        for code in [
            C::NotLeaderForPartition,
            C::LeaderNotAvailable,
            C::UnknownTopicOrPartition,
        ] {
            assert!(
                leader_moving(&KafkaError::MetadataFetch(code)),
                "{code:?}"
            );
        }
        for code in [
            C::TopicAuthorizationFailed,
            C::BrokerTransportFailure,
            C::InvalidReplicationFactor,
        ] {
            assert!(
                !leader_moving(&KafkaError::MetadataFetch(code)),
                "{code:?}"
            );
        }
    }

    #[test]
    fn a_record_round_trips() {
        let r = ProgressRecord {
            pipeline: "p".into(),
            sink: "k".into(),
            checkpoint: vec![0, 1, 255],
            watermark: b"wm".to_vec(),
            transactional_id: "deltaforge-p-k".into(),
        };
        assert_eq!(ProgressRecord::decode(&r.encode()).unwrap(), r);
        let mut v: serde_json::Value =
            serde_json::from_slice(&r.encode()).unwrap();
        v["format"] = 2.into();
        let err = ProgressRecord::decode(&serde_json::to_vec(&v).unwrap())
            .unwrap_err();
        assert!(err.to_string().contains("format 2"), "{err}");
    }

    /// The partition is a pure function of the key and the partition count:
    /// stable (fixed values), in range, and spread over the partitions.
    #[test]
    fn the_partition_is_stable_and_spread() {
        // Fixed values: a change here moves every sink's progress record.
        let fixed: Vec<i32> = ["a/b", "orders/kafka", "p/s"]
            .iter()
            .map(|k| partition_for(k, 16))
            .collect();
        assert_eq!(fixed, vec![1, 5, 9]);
        assert_eq!(partition_for("", 1), 0);
        let used: std::collections::HashSet<i32> = (0..1000)
            .map(|i| partition_for(&format!("p{i}/s"), 16))
            .collect();
        assert_eq!(used.len(), 16);
        assert!(used.iter().all(|p| (0..16).contains(p)));
    }

    #[test]
    fn replication_follows_the_cluster_size() {
        assert_eq!(created_replication(1), (1, 1));
        assert_eq!(created_replication(2), (2, 2));
        assert_eq!(created_replication(3), (3, 2));
        assert_eq!(created_replication(9), (3, 2));
    }

    #[test]
    fn only_compaction_alone_is_safe() {
        let with = |p: &str| {
            HashMap::from([("cleanup.policy".to_string(), p.to_string())])
        };
        assert_eq!(unsafe_settings(&with("compact")), None);
        assert!(unsafe_settings(&with("delete")).is_some());
        assert!(unsafe_settings(&with("compact,delete")).is_some());
        assert!(unsafe_settings(&HashMap::new()).is_some());
    }
}
