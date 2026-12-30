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

/// The order of two stored checkpoints. Fails closed: another lineage, a
/// malformed checkpoint, one without a token, or one position with two
/// tokens is [`CheckpointOrder::Incomparable`].
pub fn compare(a: &[u8], b: &[u8]) -> CheckpointOrder {
    let (Some(a), Some(b)) = (decode(a), decode(b)) else {
        return CheckpointOrder::Incomparable;
    };
    if a.lineage != b.lineage || a.token.is_empty() || b.token.is_empty() {
        return CheckpointOrder::Incomparable;
    }
    match (a.cluster_time, a.seq).cmp(&(b.cluster_time, b.seq)) {
        std::cmp::Ordering::Less => CheckpointOrder::Before,
        std::cmp::Ordering::Greater => CheckpointOrder::After,
        std::cmp::Ordering::Equal if a.token == b.token => {
            CheckpointOrder::Equal
        }
        std::cmp::Ordering::Equal => CheckpointOrder::Incomparable,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use deltaforge_core::CheckpointOrder::*;

    fn cp(ct: (u32, u32), seq: u32) -> Vec<u8> {
        encode(&MongoCheckpoint {
            lineage: "rs-a".into(),
            cluster_time: ct,
            seq,
            token: format!("t{}.{}.{}", ct.0, ct.1, seq).into_bytes(),
        })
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

    #[test]
    fn encode_then_decode_is_identity() {
        let c = MongoCheckpoint {
            lineage: "rs".into(),
            cluster_time: (u32::MAX, 7),
            seq: 3,
            token: vec![0, 255, 10],
        };
        assert_eq!(decode(&encode(&c)), Some(c));
    }
}
