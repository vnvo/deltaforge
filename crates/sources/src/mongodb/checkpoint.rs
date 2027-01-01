//! The MongoDB source's checkpoint: the replica set (lineage), the
//! position `(cluster_time, seq)` and the resume token. The token is
//! opaque: positions are ordered by `(cluster_time, seq)` only.

use deltaforge_core::CheckpointOrder;
use serde::{Deserialize, Serialize};

/// The format tag: another engine's checkpoint is malformed here.
const FORMAT: u32 = 1;

/// A stream position of a MongoDB source.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct MongoCheckpoint {
    /// The replica set id (or a sharded cluster's id).
    pub lineage: String,
    /// The event's `clusterTime`: BSON timestamp `(time, increment)`.
    pub cluster_time: (u32, u32),
    /// The event's place among the events of its `cluster_time`, from 0.
    pub seq: u32,
    /// The raw resume token (`_id` document bytes).
    #[serde(with = "hex_bytes")]
    pub token: Vec<u8>,
    /// The generation this position completes (its terminal position).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_completed: Option<u64>,
    /// The snapshot chain of `snapshot_completed`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_chain: Option<String>,
}

impl MongoCheckpoint {
    /// A stream position without a snapshot mark.
    pub fn new(
        lineage: String,
        cluster_time: (u32, u32),
        seq: u32,
        token: Vec<u8>,
    ) -> Self {
        Self {
            lineage,
            cluster_time,
            seq,
            token,
            snapshot_completed: None,
            snapshot_chain: None,
        }
    }
}

#[derive(Serialize, Deserialize)]
struct Tagged {
    mongodb: u32,
    #[serde(flatten)]
    cp: MongoCheckpoint,
}

mod hex_bytes {
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(b: &[u8], s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&hex::encode(b))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        d: D,
    ) -> Result<Vec<u8>, D::Error> {
        hex::decode(String::deserialize(d)?).map_err(serde::de::Error::custom)
    }
}

/// The stored form (JSON with the format tag).
pub fn encode(cp: &MongoCheckpoint) -> Vec<u8> {
    serde_json::to_vec(&Tagged {
        mongodb: FORMAT,
        cp: cp.clone(),
    })
    .expect("a checkpoint serializes")
}

/// The checkpoint of `raw`, `None` when it is not one of this format.
pub fn decode(raw: &[u8]) -> Option<MongoCheckpoint> {
    let t: Tagged = serde_json::from_slice(raw).ok()?;
    (t.mongodb == FORMAT).then_some(t.cp)
}

/// The order of two stored checkpoints (the source's comparator): see
/// [`stream_order`].
pub fn compare(a: &[u8], b: &[u8]) -> CheckpointOrder {
    stream_order(a, b)
}

/// Two stream checkpoints of one lineage, by `(cluster_time, seq)`; at one
/// position, by their table job marks (unmarked first). Fails closed:
/// another lineage, a malformed checkpoint, one without a token, or one
/// position with two tokens is [`CheckpointOrder::Incomparable`].
pub(crate) fn stream_order(a: &[u8], b: &[u8]) -> CheckpointOrder {
    use crate::snapshot_jobs::{JobMark, job_mark};
    let (Some(ca), Some(cb)) = (decode(a), decode(b)) else {
        return CheckpointOrder::Incomparable;
    };
    if ca.lineage != cb.lineage || ca.token.is_empty() || cb.token.is_empty() {
        return CheckpointOrder::Incomparable;
    }
    let order = match (ca.cluster_time, ca.seq).cmp(&(cb.cluster_time, cb.seq))
    {
        std::cmp::Ordering::Equal if ca.token != cb.token => {
            return CheckpointOrder::Incomparable;
        }
        std::cmp::Ordering::Equal => {
            let (Ok(ma), Ok(mb)) = (job_mark(a), job_mark(b)) else {
                return CheckpointOrder::Incomparable;
            };
            JobMark::key(ma.as_ref()).cmp(&JobMark::key(mb.as_ref()))
        }
        other => other,
    };
    match order {
        std::cmp::Ordering::Less => CheckpointOrder::Before,
        std::cmp::Ordering::Equal => CheckpointOrder::Equal,
        std::cmp::Ordering::Greater => CheckpointOrder::After,
    }
}

/// Whether a stored position is a snapshot's (the generation driver's):
/// an incomplete snapshot, a generation start or a copy's progress.
pub fn is_snapshot(raw: &[u8]) -> bool {
    use crate::snapshot_position::Classified;
    matches!(
        crate::snapshot_position::classify::<MongoCheckpoint>(raw),
        Ok(Classified::Incomplete(_)
            | Classified::Adopted(_)
            | Classified::Progress(_))
    )
}

/// MongoDB's part of the snapshot position order. An anchor is a stream
/// checkpoint without a mark.
#[derive(Clone, Copy)]
pub(crate) struct MongodbOrder;

impl crate::snapshot_position::EngineOrder for MongodbOrder {
    type Anchor = MongoCheckpoint;

    fn stream_order(&self, a: &[u8], b: &[u8]) -> CheckpointOrder {
        stream_order(a, b)
    }

    fn anchor_vs_stream(
        &self,
        anchor: &MongoCheckpoint,
        stream: &[u8],
    ) -> CheckpointOrder {
        stream_order(&encode(anchor), stream)
    }

    fn completion_mark(&self, stream: &[u8]) -> Option<(Option<String>, u64)> {
        let cp = decode(stream)?;
        cp.snapshot_completed.map(|g| (cp.snapshot_chain, g))
    }

    fn stream_lineage(&self, stream: &[u8]) -> Option<String> {
        decode(stream).map(|cp| cp.lineage)
    }

    fn anchor_stream(&self, anchor: &MongoCheckpoint) -> Vec<u8> {
        encode(anchor)
    }

    fn stream_engine_anchor(
        &self,
        stream: &[u8],
    ) -> Option<crate::snapshot_queue::EngineAnchor> {
        let cp = decode(stream)?;
        Some(crate::snapshot_queue::EngineAnchor::Mongodb {
            cluster_time: cp.cluster_time,
            seq: cp.seq,
            token: hex::encode(&cp.token),
            lineage: cp.lineage,
        })
    }
}

/// A control record's anchor as a MongoDB anchor (`None`: another
/// engine's, or malformed).
pub(crate) fn anchor_of(
    a: &crate::snapshot_queue::EngineAnchor,
) -> Option<MongoCheckpoint> {
    match a {
        crate::snapshot_queue::EngineAnchor::Mongodb {
            cluster_time,
            seq,
            token,
            lineage,
        } => Some(MongoCheckpoint {
            lineage: lineage.clone(),
            cluster_time: *cluster_time,
            seq: *seq,
            token: hex::decode(token).ok()?,
            snapshot_completed: None,
            snapshot_chain: None,
        }),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use deltaforge_core::CheckpointOrder::*;

    fn cp(ct: (u32, u32), seq: u32) -> Vec<u8> {
        encode(&MongoCheckpoint::new(
            "rs-a".into(),
            ct,
            seq,
            format!("t{}.{}.{}", ct.0, ct.1, seq).into_bytes(),
        ))
    }

    #[test]
    fn later_cluster_time_is_after() {
        assert_eq!(compare(&cp((10, 1), 0), &cp((10, 0), 0)), After);
        assert_eq!(compare(&cp((9, 5), 0), &cp((10, 0), 0)), Before);
    }

    #[test]
    fn seq_orders_events_of_one_cluster_time() {
        assert_eq!(compare(&cp((10, 1), 2), &cp((10, 1), 1)), After);
        assert_eq!(compare(&cp((10, 1), 1), &cp((10, 1), 1)), Equal);
    }

    #[test]
    fn another_lineage_is_incomparable() {
        let mut other = decode(&cp((10, 1), 0)).unwrap();
        other.lineage = "rs-b".into();
        assert_eq!(compare(&encode(&other), &cp((10, 1), 0)), Incomparable);
    }

    #[test]
    fn a_malformed_or_tokenless_checkpoint_is_incomparable() {
        let good = cp((10, 1), 0);
        assert_eq!(compare(b"{}", &good), Incomparable);
        assert_eq!(compare(b"mysql-bin.000001:4", &good), Incomparable);
        let mut empty = decode(&good).unwrap();
        empty.token.clear();
        assert_eq!(compare(&encode(&empty), &good), Incomparable);
        // One position with two tokens: two events cannot share it.
        let mut twin = decode(&good).unwrap();
        twin.token = b"other".to_vec();
        assert_eq!(compare(&encode(&twin), &good), Incomparable);
    }

    fn base() -> MongoCheckpoint {
        decode(&cp((10, 1), 0)).unwrap()
    }

    fn marked(c: &MongoCheckpoint, job: Option<(u64, u64)>) -> Vec<u8> {
        let mut raw = encode(c);
        if let Some((id, seq)) = job {
            let mark = crate::snapshot_jobs::JobMark {
                id,
                seq,
                done: false,
                cancelled: false,
                cursor: Default::default(),
            };
            let members = format!(
                ",\"snapshot_job\":{}",
                serde_json::to_string(&mark).unwrap()
            );
            raw.truncate(raw.len() - 1);
            raw.extend_from_slice(members.as_bytes());
            raw.push(b'}');
        }
        raw
    }

    #[test]
    fn completion_fields_round_trip_and_progress_members_are_ignored() {
        let mut c = base();
        c.snapshot_completed = Some(3);
        c.snapshot_chain = Some("chain-a".into());
        assert_eq!(decode(&encode(&c)), Some(c.clone()));
        // A slice 1 checkpoint (no completion fields) still decodes.
        assert_eq!(decode(&cp((10, 1), 0)).unwrap().snapshot_completed, None);
        // Progress members appended to a stream checkpoint are ignored.
        let mut raw = encode(&base());
        raw.truncate(raw.len() - 1);
        raw.extend_from_slice(br#","snapshot_progress":{"format":1}}"#);
        assert_eq!(decode(&raw), Some(base()));
    }

    #[test]
    fn equal_positions_order_by_their_job_marks() {
        let c = base();
        let (plain, j10, j13) = (
            marked(&c, None),
            marked(&c, Some((1, 0))),
            marked(&c, Some((1, 3))),
        );
        assert_eq!(stream_order(&plain, &j10), Before);
        assert_eq!(stream_order(&j10, &j13), Before);
        assert_eq!(stream_order(&j13, &j13), Equal);
        assert_eq!(stream_order(&j13, &plain), After);
        // The position still comes first.
        assert_eq!(stream_order(&j13, &cp((10, 2), 0)), Before);
    }

    #[test]
    fn an_anchor_is_a_stream_position_without_a_mark() {
        use crate::snapshot_position::EngineOrder;
        let a = base();
        assert_eq!(MongodbOrder.anchor_vs_stream(&a, &encode(&a)), Equal);
        assert_eq!(MongodbOrder.anchor_vs_stream(&a, &cp((11, 0), 0)), Before);
        assert_eq!(MongodbOrder.anchor_stream(&a), encode(&a));
    }

    #[test]
    fn completion_mark_reads_the_chain_and_generation() {
        use crate::snapshot_position::EngineOrder;
        let mut c = base();
        assert_eq!(MongodbOrder.completion_mark(&encode(&c)), None);
        c.snapshot_completed = Some(2);
        c.snapshot_chain = Some("ch".into());
        assert_eq!(
            MongodbOrder.completion_mark(&encode(&c)),
            Some((Some("ch".into()), 2))
        );
        assert_eq!(
            MongodbOrder.stream_lineage(&encode(&c)),
            Some("rs-a".into())
        );
    }

    #[test]
    fn a_mongodb_engine_anchor_maps_back_to_its_checkpoint() {
        use crate::snapshot_position::EngineOrder;
        let c = base();
        let a = MongodbOrder.stream_engine_anchor(&encode(&c)).unwrap();
        assert_eq!(anchor_of(&a), Some(c));
        let other = crate::snapshot_queue::EngineAnchor::Mariadb {
            gtid: "0-1-1".into(),
            lineage: "x".into(),
            commit_version: None,
        };
        assert_eq!(anchor_of(&other), None);
    }

    #[test]
    fn encode_then_decode_is_identity() {
        let c = MongoCheckpoint::new(
            "rs".into(),
            (u32::MAX, 7),
            3,
            vec![0, 255, 10],
        );
        assert_eq!(decode(&encode(&c)), Some(c));
    }
}
