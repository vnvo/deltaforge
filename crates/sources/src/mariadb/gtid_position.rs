//! A MariaDB GTID position: the last GTID (`domain-server-seq`) of each
//! replication domain.
//!
//! Sequence numbers increase within a domain on every server of a
//! replication topology (GTID strict mode, which DeltaForge's dump asks
//! for), so two positions are ordered domain by domain. The same sequence
//! number with another server id is another history: incomparable.

use std::collections::BTreeMap;
use std::fmt;

use deltaforge_core::CheckpointOrder;
use mysql_binlog_connector_rust::event::mariadb_event::MariadbGtid;

/// The last GTID of each domain. Empty: no transaction yet.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MariadbGtidPosition(BTreeMap<u32, MariadbGtid>);

impl MariadbGtidPosition {
    /// Parse `domain-server-seq,...` (at most one GTID per domain; empty
    /// text is the empty position).
    pub fn parse(text: &str) -> Result<Self, String> {
        let canonical =
            mysql_binlog_connector_rust::binlog_client::mariadb_connect_state(
                text,
            )
            .map_err(|e| e.to_string())?;
        let mut pos = Self::default();
        for part in canonical.split(',').filter(|p| !p.is_empty()) {
            let mut it = part.split('-');
            let mut next = || it.next().unwrap_or_default();
            let gtid = MariadbGtid {
                domain_id: next().parse().map_err(|_| part.to_string())?,
                server_id: next().parse().map_err(|_| part.to_string())?,
                sequence: next().parse().map_err(|_| part.to_string())?,
            };
            pos.0.insert(gtid.domain_id, gtid);
        }
        Ok(pos)
    }

    /// The last GTID of `domain_id`, if any.
    pub fn get(&self, domain_id: u32) -> Option<MariadbGtid> {
        self.0.get(&domain_id).copied()
    }

    /// The GTIDs, by domain.
    pub fn gtids(&self) -> impl Iterator<Item = MariadbGtid> + '_ {
        self.0.values().copied()
    }

    /// Whether the transaction `gtid` is in this position's history.
    pub fn holds(&self, gtid: &MariadbGtid) -> bool {
        self.0
            .get(&gtid.domain_id)
            .is_some_and(|last| last.sequence >= gtid.sequence)
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The position after the transaction `gtid`. A sequence number not
    /// past the domain's last one is refused: a stream in strict mode never
    /// sends it, so the stream is not the history this position is in.
    pub fn apply(&mut self, gtid: MariadbGtid) -> Result<(), String> {
        if let Some(last) = self.0.get(&gtid.domain_id) {
            if gtid.sequence <= last.sequence {
                return Err(format!(
                    "GTID {gtid} does not follow {last} in domain {}",
                    gtid.domain_id
                ));
            }
        }
        self.0.insert(gtid.domain_id, gtid);
        Ok(())
    }

    /// Whether every transaction of `self` is in `other`'s history.
    fn within(&self, other: &Self) -> bool {
        self.0.iter().all(|(d, a)| match other.0.get(d) {
            Some(b) if b.sequence > a.sequence => true,
            Some(b) => b == a,
            None => false,
        })
    }

    /// `self` against `other`, domain by domain.
    pub fn compare(&self, other: &Self) -> CheckpointOrder {
        match (self.within(other), other.within(self)) {
            (true, true) => CheckpointOrder::Equal,
            (true, false) => CheckpointOrder::Before,
            (false, true) => CheckpointOrder::After,
            (false, false) => CheckpointOrder::Incomparable,
        }
    }
}

impl fmt::Display for MariadbGtidPosition {
    /// The canonical text: by domain, comma separated.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, g) in self.0.values().enumerate() {
            if i > 0 {
                f.write_str(",")?;
            }
            write!(f, "{g}")?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use CheckpointOrder::*;

    fn p(text: &str) -> MariadbGtidPosition {
        MariadbGtidPosition::parse(text).unwrap()
    }

    fn g(domain_id: u32, server_id: u32, sequence: u64) -> MariadbGtid {
        MariadbGtid {
            domain_id,
            server_id,
            sequence,
        }
    }

    #[test]
    fn the_text_is_canonical() {
        assert_eq!(p("5-7-4, 0-7-5").to_string(), "0-7-5,5-7-4");
        assert_eq!(p("").to_string(), "");
        assert!(p("").is_empty());
        assert_eq!(p("0-7-5").get(0), Some(g(0, 7, 5)));
        assert!(MariadbGtidPosition::parse("0-7-5,0-8-6").is_err());
        assert!(MariadbGtidPosition::parse("3E11FA47-71CA:1-5").is_err());
    }

    #[test]
    fn a_transaction_moves_its_domain_only() {
        let mut pos = p("0-7-5,5-7-4");
        pos.apply(g(5, 9, 5)).unwrap();
        assert_eq!(pos.to_string(), "0-7-5,5-9-5");
        pos.apply(g(2, 7, 1)).unwrap();
        assert_eq!(pos.to_string(), "0-7-5,2-7-1,5-9-5");
    }

    #[test]
    fn a_sequence_not_past_the_domain_is_refused() {
        let mut pos = p("0-7-5");
        assert!(pos.apply(g(0, 7, 5)).is_err());
        assert!(pos.apply(g(0, 8, 4)).is_err());
        assert_eq!(pos.to_string(), "0-7-5", "unchanged");
    }

    #[test]
    fn positions_order_domain_by_domain() {
        assert_eq!(p("0-7-5").compare(&p("0-7-5")), Equal);
        assert_eq!(p("0-7-4").compare(&p("0-7-5")), Before);
        assert_eq!(p("0-7-6").compare(&p("0-7-5")), After);
        // Another server of the topology continued the domain.
        assert_eq!(p("0-7-5").compare(&p("0-9-8")), Before);
        // A new domain is later history.
        assert_eq!(p("0-7-5").compare(&p("0-7-5,5-7-1")), Before);
        assert_eq!(p("").compare(&p("0-7-1")), Before);
        assert_eq!(p("").compare(&p("")), Equal);
    }

    #[test]
    fn diverged_positions_are_incomparable() {
        // Each is ahead in one domain.
        assert_eq!(p("0-7-6,5-7-1").compare(&p("0-7-5,5-7-2")), Incomparable);
        // The same sequence number from another server: another history.
        assert_eq!(p("0-7-5").compare(&p("0-8-5")), Incomparable);
        // A domain only one side has, and the other ahead elsewhere.
        assert_eq!(p("0-7-6").compare(&p("0-7-5,5-7-1")), Incomparable);
    }
}
