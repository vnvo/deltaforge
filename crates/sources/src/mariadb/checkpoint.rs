//! The MariaDB source's checkpoint: the GTID position after the last whole
//! transaction, bound to the source's topology lineage
//! (docs/specs/mariadb-design.md, section 10). MariaDB writes no position
//! for events inside a transaction, so a checkpoint is always at a
//! transaction boundary.

use deltaforge_core::CheckpointOrder;
use serde::{Deserialize, Serialize};

use super::gtid_position::MariadbGtidPosition;

/// The checkpoint format version.
const VERSION: u32 = 1;

/// A stored MariaDB checkpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MariadbCheckpoint {
    /// The schema-registry lineage hash of the source's topology.
    pub lineage: String,
    pub position: MariadbGtidPosition,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Wire {
    mariadb: u32,
    lineage: String,
    gtid: String,
}

impl MariadbCheckpoint {
    /// The stored bytes.
    pub fn to_bytes(&self) -> Vec<u8> {
        serde_json::to_vec(&Wire {
            mariadb: VERSION,
            lineage: self.lineage.clone(),
            gtid: self.position.to_string(),
        })
        .expect("a checkpoint serializes")
    }

    /// Parse stored bytes: exactly this format and version, a lineage hash
    /// (32 lowercase hex digits) and a GTID position; anything else is an
    /// error.
    pub fn parse(raw: &[u8]) -> Result<Self, String> {
        let w: Wire = serde_json::from_slice(raw)
            .map_err(|e| format!("not a MariaDB checkpoint: {e}"))?;
        if w.mariadb != VERSION {
            return Err(format!("MariaDB checkpoint version {}", w.mariadb));
        }
        let hex = w.lineage.len() == 32
            && w.lineage
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
        if !hex {
            return Err(format!("not a lineage hash: {:?}", w.lineage));
        }
        Ok(Self {
            lineage: w.lineage,
            position: MariadbGtidPosition::parse(&w.gtid)?,
        })
    }
}

/// Order two stored checkpoints. Malformed bytes or different lineages are
/// incomparable (callers fail closed); else the positions, domain by
/// domain.
pub fn compare_checkpoints(a: &[u8], b: &[u8]) -> CheckpointOrder {
    match (MariadbCheckpoint::parse(a), MariadbCheckpoint::parse(b)) {
        (Ok(a), Ok(b)) if a.lineage == b.lineage => {
            a.position.compare(&b.position)
        }
        _ => CheckpointOrder::Incomparable,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use CheckpointOrder::*;

    const L: &str = "0123456789abcdef0123456789abcdef";

    fn cp(lineage: &str, gtid: &str) -> Vec<u8> {
        MariadbCheckpoint {
            lineage: lineage.into(),
            position: MariadbGtidPosition::parse(gtid).unwrap(),
        }
        .to_bytes()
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
    }

    #[test]
    fn anything_else_is_refused() {
        for bad in [
            r#"{"mariadb":2,"lineage":"0123456789abcdef0123456789abcdef","gtid":""}"#,
            r#"{"mariadb":1,"lineage":"MYSQL","gtid":""}"#,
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
}
