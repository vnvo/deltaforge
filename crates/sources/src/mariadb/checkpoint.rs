//! The MariaDB source's checkpoint: the GTID position after the last whole
//! transaction, bound to the source's topology lineage
//! (docs/specs/mariadb-design.md, sections 10 and 11). MariaDB writes no
//! position for events inside a transaction, so a checkpoint is always at a
//! transaction boundary. The checkpoint that completes a snapshot
//! generation carries its mark (`snapshot_completed`, `snapshot_chain`).

use deltaforge_core::CheckpointOrder;
use serde::{Deserialize, Serialize};

use super::gtid_position::MariadbGtidPosition;
use crate::snapshot_queue::EngineAnchor;

/// The checkpoint format version.
const VERSION: u32 = 1;

/// A stored MariaDB checkpoint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "Wire", into = "Wire")]
pub struct MariadbCheckpoint {
    /// The schema-registry lineage hash of the source's topology.
    pub lineage: String,
    pub position: MariadbGtidPosition,
    /// The snapshot generation this checkpoint completes, if any.
    pub snapshot_completed: Option<u64>,
    /// That generation's snapshot chain.
    pub snapshot_chain: Option<String>,
    /// The last commit version given at this position (see
    /// `deltaforge_core::VersionClock`).
    pub commit_version: Option<u64>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Wire {
    mariadb: u32,
    lineage: String,
    gtid: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    snapshot_completed: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    snapshot_chain: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    commit_version: Option<u64>,
    /// A running online generation's progress mark: the generation layer
    /// reads it ([`crate::snapshot_position::classify`]); as a stream
    /// position the checkpoint is the same without it.
    #[serde(default, rename = "snapshot_progress", skip_serializing)]
    _snapshot_progress: Option<serde::de::IgnoredAny>,
    /// A running table job's mark: it orders positions at one GTID
    /// position ([`stream_order`]); the position is the same without it.
    #[serde(default, rename = "snapshot_job", skip_serializing)]
    _snapshot_job: Option<serde::de::IgnoredAny>,
}

impl From<MariadbCheckpoint> for Wire {
    fn from(c: MariadbCheckpoint) -> Self {
        Wire {
            mariadb: VERSION,
            lineage: c.lineage,
            gtid: c.position.to_string(),
            snapshot_completed: c.snapshot_completed,
            snapshot_chain: c.snapshot_chain,
            commit_version: c.commit_version,
            _snapshot_progress: None,
            _snapshot_job: None,
        }
    }
}

impl TryFrom<Wire> for MariadbCheckpoint {
    type Error = String;

    fn try_from(w: Wire) -> Result<Self, String> {
        if w.mariadb != VERSION {
            return Err(format!("MariaDB checkpoint version {}", w.mariadb));
        }
        if super::topology_bytes(&w.lineage).is_none() {
            return Err(format!("not a lineage hash: {:?}", w.lineage));
        }
        Ok(Self {
            lineage: w.lineage,
            position: MariadbGtidPosition::parse(&w.gtid)?,
            snapshot_completed: w.snapshot_completed,
            snapshot_chain: w.snapshot_chain,
            commit_version: w.commit_version,
        })
    }
}

impl MariadbCheckpoint {
    /// A stream checkpoint (no snapshot mark).
    pub fn new(lineage: String, position: MariadbGtidPosition) -> Self {
        Self {
            lineage,
            position,
            snapshot_completed: None,
            snapshot_chain: None,
            commit_version: None,
        }
    }

    /// This checkpoint with `version` as its last commit version.
    pub fn with_commit_version(mut self, version: Option<u64>) -> Self {
        self.commit_version = version;
        self
    }

    /// The stored bytes.
    pub fn to_bytes(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("a checkpoint serializes")
    }

    /// Parse stored bytes: exactly this format and version, a lineage hash
    /// (32 lowercase hex digits) and a GTID position; anything else is an
    /// error.
    pub fn parse(raw: &[u8]) -> Result<Self, String> {
        serde_json::from_slice(raw)
            .map_err(|e| format!("not a MariaDB checkpoint: {e}"))
    }
}

/// Order two stored checkpoints: stream positions, incomplete-snapshot
/// positions and generation starts, as [`crate::snapshot_position::order`]
/// orders them. Anything not proven ordered (malformed bytes, different
/// lineages) is incomparable (callers fail closed).
pub fn compare_checkpoints(a: &[u8], b: &[u8]) -> CheckpointOrder {
    crate::snapshot_position::order(&MariadbOrder, a, b)
}

/// Whether stored bytes are a snapshot's position (an incomplete
/// generation's boundary, a generation start or an online progress mark),
/// not a stream position.
pub fn is_snapshot(raw: &[u8]) -> bool {
    use crate::snapshot_position::Classified;
    matches!(
        crate::snapshot_position::classify::<MariadbCheckpoint>(raw),
        Ok(Classified::Incomplete(_)
            | Classified::Adopted(_)
            | Classified::Progress(_))
    )
}

/// Two stream checkpoints of one lineage, by position, domain by domain;
/// at one position, by their table job marks (unmarked first).
fn stream_order(a: &[u8], b: &[u8]) -> CheckpointOrder {
    use crate::snapshot_jobs::JobMark;
    let (ca, cb) =
        match (MariadbCheckpoint::parse(a), MariadbCheckpoint::parse(b)) {
            (Ok(ca), Ok(cb)) if ca.lineage == cb.lineage => (ca, cb),
            _ => return CheckpointOrder::Incomparable,
        };
    match ca.position.compare(&cb.position) {
        CheckpointOrder::Equal => {
            match (crate::mysql::job_mark(a), crate::mysql::job_mark(b)) {
                (Ok(ma), Ok(mb)) => match JobMark::key(ma.as_ref())
                    .cmp(&JobMark::key(mb.as_ref()))
                {
                    std::cmp::Ordering::Less => CheckpointOrder::Before,
                    std::cmp::Ordering::Equal => CheckpointOrder::Equal,
                    std::cmp::Ordering::Greater => CheckpointOrder::After,
                },
                _ => CheckpointOrder::Incomparable,
            }
        }
        other => other,
    }
}

/// MariaDB's part of the snapshot position order. An anchor is a stream
/// checkpoint without a mark.
#[derive(Clone, Copy)]
pub(crate) struct MariadbOrder;

impl crate::snapshot_position::EngineOrder for MariadbOrder {
    type Anchor = MariadbCheckpoint;

    fn stream_order(&self, a: &[u8], b: &[u8]) -> CheckpointOrder {
        stream_order(a, b)
    }

    fn anchor_vs_stream(
        &self,
        anchor: &MariadbCheckpoint,
        stream: &[u8],
    ) -> CheckpointOrder {
        stream_order(&anchor.to_bytes(), stream)
    }

    fn completion_mark(&self, stream: &[u8]) -> Option<(Option<String>, u64)> {
        let cp = MariadbCheckpoint::parse(stream).ok()?;
        cp.snapshot_completed.map(|g| (cp.snapshot_chain, g))
    }

    fn stream_lineage(&self, stream: &[u8]) -> Option<String> {
        MariadbCheckpoint::parse(stream).ok().map(|cp| cp.lineage)
    }

    fn anchor_stream(&self, anchor: &MariadbCheckpoint) -> Vec<u8> {
        anchor.to_bytes()
    }

    fn stream_engine_anchor(&self, stream: &[u8]) -> Option<EngineAnchor> {
        let cp = MariadbCheckpoint::parse(stream).ok()?;
        Some(EngineAnchor::Mariadb {
            gtid: cp.position.to_string(),
            lineage: cp.lineage,
            commit_version: cp.commit_version,
        })
    }
}

/// A control record's anchor as a MariaDB anchor (`None`: another engine's,
/// or malformed).
pub(crate) fn anchor_of(a: &EngineAnchor) -> Option<MariadbCheckpoint> {
    match a {
        EngineAnchor::Mariadb {
            gtid,
            lineage,
            commit_version,
        } => {
            super::topology_bytes(lineage)?;
            Some(
                MariadbCheckpoint::new(
                    lineage.clone(),
                    MariadbGtidPosition::parse(gtid).ok()?,
                )
                .with_commit_version(*commit_version),
            )
        }
        EngineAnchor::Postgres { .. }
        | EngineAnchor::Mysql { .. }
        | EngineAnchor::Mongodb { .. } => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::snapshot_position::{
        EngineOrder, encode_adopted, encode_chained,
    };
    use CheckpointOrder::*;

    const L: &str = "0123456789abcdef0123456789abcdef";

    fn at(lineage: &str, gtid: &str) -> MariadbCheckpoint {
        MariadbCheckpoint::new(
            lineage.into(),
            MariadbGtidPosition::parse(gtid).unwrap(),
        )
    }

    fn cp(lineage: &str, gtid: &str) -> Vec<u8> {
        at(lineage, gtid).to_bytes()
    }

    #[test]
    fn a_checkpoint_is_read_back_as_written() {
        let raw = cp(L, "5-7-4,0-7-5");
        assert_eq!(
            std::str::from_utf8(&raw).unwrap(),
            format!(r#"{{"mariadb":1,"lineage":"{L}","gtid":"0-7-5,5-7-4"}}"#)
        );
        let back = MariadbCheckpoint::parse(&raw).unwrap();
        assert_eq!(back.position.to_string(), "0-7-5,5-7-4");
        assert_eq!(back.lineage, L);
        assert_eq!(back.snapshot_completed, None);
    }

    #[test]
    fn a_completing_checkpoint_carries_its_mark() {
        let done = MariadbCheckpoint {
            snapshot_completed: Some(3),
            snapshot_chain: Some("c1".into()),
            ..at(L, "0-7-5")
        };
        let raw = done.to_bytes();
        assert_eq!(
            std::str::from_utf8(&raw).unwrap(),
            format!(
                r#"{{"mariadb":1,"lineage":"{L}","gtid":"0-7-5","snapshot_completed":3,"snapshot_chain":"c1"}}"#
            )
        );
        assert_eq!(MariadbCheckpoint::parse(&raw).unwrap(), done);
        assert_eq!(
            MariadbOrder.completion_mark(&raw),
            Some((Some("c1".into()), 3))
        );
        assert_eq!(MariadbOrder.completion_mark(&cp(L, "0-7-5")), None);
        // The mark does not move the position.
        assert_eq!(compare_checkpoints(&raw, &cp(L, "0-7-5")), Equal);
    }

    #[test]
    fn anything_else_is_refused() {
        for bad in [
            r#"{"mariadb":2,"lineage":"0123456789abcdef0123456789abcdef","gtid":""}"#,
            r#"{"mariadb":1,"lineage":"MYSQL","gtid":""}"#,
            r#"{"mariadb":1,"lineage":"0123456789ABCDEF0123456789ABCDEF","gtid":""}"#,
            r#"{"mariadb":1,"lineage":"0123456789abcdef0123456789abcdef","gtid":"uuid:1-5"}"#,
            r#"{"mariadb":1,"lineage":"0123456789abcdef0123456789abcdef","gtid":"","file":"x"}"#,
            r#"{"file":"mysql-bin.000001","pos":4}"#,
            "",
        ] {
            assert!(MariadbCheckpoint::parse(bad.as_bytes()).is_err(), "{bad}");
        }
    }

    #[test]
    fn checkpoints_order_by_position_within_one_lineage() {
        assert_eq!(
            compare_checkpoints(&cp(L, "0-7-4"), &cp(L, "0-7-5")),
            Before
        );
        assert_eq!(
            compare_checkpoints(&cp(L, "0-7-5"), &cp(L, "0-7-5")),
            Equal
        );
        assert_eq!(
            compare_checkpoints(&cp(L, "0-7-6"), &cp(L, "0-7-5,5-7-1")),
            Incomparable
        );
        let other = "1123456789abcdef0123456789abcdef";
        assert_eq!(
            compare_checkpoints(&cp(L, "0-7-5"), &cp(other, "0-7-5")),
            Incomparable,
            "another topology"
        );
        assert_eq!(compare_checkpoints(b"{}", b"{}"), Incomparable);
    }

    /// A checkpoint at `gtid` with table job mark `(id, seq, done)`.
    fn job_cp(gtid: &str, mark: Option<(u64, u64, bool)>) -> Vec<u8> {
        let mut v: serde_json::Value =
            serde_json::from_slice(&cp(L, gtid)).unwrap();
        if let Some((id, seq, done)) = mark {
            v["snapshot_job"] = serde_json::json!(
                {"id": id, "seq": seq, "done": done, "cursor": {}}
            );
        }
        serde_json::to_vec(&v).unwrap()
    }

    #[test]
    fn job_marks_order_checkpoints_at_one_position() {
        let chain = [
            job_cp("0-7-5", None),
            job_cp("0-7-5", Some((1, 1, false))),
            job_cp("0-7-5", Some((1, 2, false))),
            job_cp("0-7-5", Some((1, 2, true))),
            job_cp("0-7-5", Some((2, 1, false))),
            job_cp("0-7-6", None),
            job_cp("0-7-7", Some((1, 1, false))),
        ];
        for w in chain.windows(2) {
            assert_eq!(compare_checkpoints(&w[0], &w[1]), Before);
            assert_eq!(compare_checkpoints(&w[1], &w[0]), After);
        }
        let marked = job_cp("0-7-5", Some((1, 2, false)));
        assert_eq!(compare_checkpoints(&marked, &marked), Equal);
        // A marked checkpoint is a stream position.
        assert!(!is_snapshot(&marked));
        assert_eq!(MariadbCheckpoint::parse(&marked).unwrap(), at(L, "0-7-5"));
    }

    #[test]
    fn a_snapshot_position_orders_before_the_stream_after_its_anchor() {
        let anchor = at(L, "0-7-5");
        let snap = encode_chained("c1", 2, &anchor);
        assert!(is_snapshot(&snap));
        assert!(!is_snapshot(&cp(L, "0-7-5")));
        assert_eq!(compare_checkpoints(&snap, &cp(L, "0-7-6")), Before);
        assert_eq!(compare_checkpoints(&cp(L, "0-7-6"), &snap), After);
        // Not after its anchor, or another lineage: no order.
        assert_eq!(compare_checkpoints(&snap, &cp(L, "0-7-4")), Incomparable);
        assert_eq!(
            compare_checkpoints(
                &snap,
                &cp("1123456789abcdef0123456789abcdef", "0-7-9")
            ),
            Incomparable
        );
        let start = encode_adopted("c1", 2, "");
        assert!(is_snapshot(&start));
    }

    #[test]
    fn a_stream_checkpoint_is_the_anchor_a_control_record_holds() {
        let stream = cp(L, "0-7-5,1-7-2");
        assert_eq!(
            MariadbOrder.stream_engine_anchor(&stream),
            Some(EngineAnchor::Mariadb {
                gtid: "0-7-5,1-7-2".into(),
                lineage: L.into(),
                commit_version: None,
            })
        );
        let anchor = at(L, "0-7-5,1-7-2");
        assert_eq!(MariadbOrder.anchor_stream(&anchor), stream);
        assert_eq!(MariadbOrder.anchor_vs_stream(&anchor, &stream), Equal);
        assert_eq!(MariadbOrder.stream_engine_anchor(b"{}"), None);
    }

    #[test]
    fn a_control_record_anchor_reads_back_as_the_stream_anchor() {
        let stream = cp(L, "0-7-5,1-7-2");
        let engine = MariadbOrder.stream_engine_anchor(&stream).unwrap();
        assert_eq!(
            engine,
            EngineAnchor::Mariadb {
                gtid: "0-7-5,1-7-2".into(),
                lineage: L.into(),
                commit_version: None,
            }
        );
        let anchor = anchor_of(&engine).unwrap();
        assert_eq!(MariadbOrder.anchor_stream(&anchor), stream);
        assert_eq!(MariadbOrder.anchor_vs_stream(&anchor, &stream), Equal);
        for foreign in [
            EngineAnchor::Mariadb {
                gtid: "x".into(),
                lineage: L.into(),
                commit_version: None,
            },
            EngineAnchor::Mariadb {
                gtid: "0-7-5".into(),
                lineage: "nope".into(),
                commit_version: None,
            },
            EngineAnchor::Mysql {
                file: "b.1".into(),
                pos: 4,
                gtid_set: None,
                lineage: None,
                commit_version: None,
            },
        ] {
            assert_eq!(anchor_of(&foreign), None, "{foreign:?}");
        }
    }
}
