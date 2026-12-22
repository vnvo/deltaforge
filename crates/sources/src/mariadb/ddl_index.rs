//! The DDL of the binlog ahead of the stream (docs/specs/mariadb-design.md,
//! section 9): each transaction's GTID and the tables its DDL may change.
//!
//! A capture of table T between the binlog positions b and a (b <= a) shows
//! T as of some position in [b, a]. Rows of T read at position q <= b have
//! that shape if no DDL that may change T is in (q, a]: a transaction g is
//! in (q, a] when q does not hold it and a does.

use std::collections::VecDeque;

use mysql_binlog_connector_rust::event::mariadb_event::MariadbGtid;

use super::gtid_position::MariadbGtidPosition;
use crate::mysql::mysql_ddl_attribution::{
    BarrierScopeOf, DdlEffect, same_name,
};
use deltaforge_core::CheckpointOrder;

/// Whether `pos` holds the transaction `gtid` (sequence numbers increase
/// within a domain).
fn holds(pos: &MariadbGtidPosition, gtid: &MariadbGtid) -> bool {
    pos.get(gtid.domain_id)
        .is_some_and(|last| last.sequence >= gtid.sequence)
}

/// Whether every transaction of `a` is in `b`'s history.
fn within(a: &MariadbGtidPosition, b: &MariadbGtidPosition) -> bool {
    matches!(
        a.compare(b),
        CheckpointOrder::Before | CheckpointOrder::Equal
    )
}

/// What the index says about a capture.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict {
    /// No DDL that may change the table in (q, a].
    Proven,
    /// This DDL may change the table and is in (q, a].
    Changed(MariadbGtid),
    /// The index does not cover (q, a] (yet).
    Behind,
}

#[derive(Debug)]
struct Entry {
    gtid: MariadbGtid,
    effect: DdlEffect,
}

/// The DDL in the binlog after `start`, read up to `frontier`.
#[derive(Debug)]
pub struct DdlIndex {
    start: MariadbGtidPosition,
    frontier: MariadbGtidPosition,
    entries: VecDeque<Entry>,
    lower_case_table_names: u8,
}

impl DdlIndex {
    /// An index of the binlog after `start`, nothing read yet.
    pub fn new(start: MariadbGtidPosition, lower_case_table_names: u8) -> Self {
        Self {
            frontier: start.clone(),
            start,
            entries: VecDeque::new(),
            lower_case_table_names,
        }
    }

    /// The position read up to.
    /// The server's `lower_case_table_names` the index matches names by.
    pub fn lower_case_table_names(&self) -> u8 {
        self.lower_case_table_names
    }

    pub fn frontier(&self) -> &MariadbGtidPosition {
        &self.frontier
    }

    /// DDL entries held.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// The transaction `gtid`, read next, with the effects of its
    /// statements. A GTID that does not follow its domain is refused and
    /// changes nothing.
    pub(crate) fn record(
        &mut self,
        gtid: MariadbGtid,
        effects: Vec<DdlEffect>,
    ) -> Result<(), String> {
        self.frontier.apply(gtid)?;
        for effect in effects {
            if matches!(effect, DdlEffect::Tables(_) | DdlEffect::Barrier(_)) {
                self.entries.push_back(Entry { gtid, effect });
            }
        }
        Ok(())
    }

    fn affects(&self, effect: &DdlEffect, db: &str, table: &str) -> bool {
        let lc = self.lower_case_table_names;
        match effect {
            DdlEffect::Tables(ts) => ts.iter().any(|t| {
                same_name(&t.db, db, lc) && same_name(&t.table, table, lc)
            }),
            DdlEffect::Barrier(BarrierScopeOf::Database(d)) => {
                same_name(d, db, lc)
            }
            DdlEffect::Barrier(BarrierScopeOf::Lineage) => true,
            DdlEffect::None | DdlEffect::SameShape(_) => false,
        }
    }

    /// The verdict for a capture of `db`.`table` ending at `a`, for rows
    /// read at `q` (`q` <= the capture's start).
    pub fn verdict(
        &self,
        db: &str,
        table: &str,
        q: &MariadbGtidPosition,
        a: &MariadbGtidPosition,
    ) -> Verdict {
        if !within(&self.start, q) || !within(a, &self.frontier) {
            return Verdict::Behind;
        }
        self.entries
            .iter()
            .find(|e| {
                !holds(q, &e.gtid)
                    && holds(a, &e.gtid)
                    && self.affects(&e.effect, db, table)
            })
            .map_or(Verdict::Proven, |e| Verdict::Changed(e.gtid))
    }

    /// The first DDL in (q, a] whose effect `hits` (its GTID and what
    /// `hits` says of it); `Err(())` when the index does not cover (q, a].
    pub(crate) fn first_in(
        &self,
        q: &MariadbGtidPosition,
        a: &MariadbGtidPosition,
        hits: impl Fn(&DdlEffect) -> Option<String>,
    ) -> Result<Option<(MariadbGtid, String)>, ()> {
        if !within(&self.start, q) || !within(a, &self.frontier) {
            return Err(());
        }
        Ok(self
            .entries
            .iter()
            .filter(|e| !holds(q, &e.gtid) && holds(a, &e.gtid))
            .find_map(|e| hits(&e.effect).map(|why| (e.gtid, why))))
    }

    /// Forget what the stream has passed: entries `committed` holds. Only
    /// when `committed` is between the start and the frontier (else
    /// nothing changes); verdicts then need `q` at or after `committed`.
    pub fn trim(&mut self, committed: &MariadbGtidPosition) {
        if within(&self.start, committed) && within(committed, &self.frontier) {
            self.entries.retain(|e| !holds(committed, &e.gtid));
            self.start = committed.clone();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mysql::mysql_ddl_attribution::classify_mariadb;

    fn p(t: &str) -> MariadbGtidPosition {
        MariadbGtidPosition::parse(t).unwrap()
    }

    fn g(domain_id: u32, sequence: u64) -> MariadbGtid {
        MariadbGtid {
            domain_id,
            server_id: 7,
            sequence,
        }
    }

    fn ddl(sql: &str) -> Vec<DdlEffect> {
        vec![classify_mariadb(sql, Some("db"), Some(110_414))]
    }

    /// db.t altered at 0-7-3, db.u at 0-7-5, rows at 0-7-2/4/6.
    fn index() -> DdlIndex {
        let mut i = DdlIndex::new(p("0-7-1"), 0);
        i.record(g(0, 2), vec![]).unwrap();
        i.record(g(0, 3), ddl("ALTER TABLE t ADD COLUMN c INT"))
            .unwrap();
        i.record(g(0, 4), vec![]).unwrap();
        i.record(g(0, 5), ddl("ALTER TABLE db.u ADD COLUMN c INT"))
            .unwrap();
        i.record(g(0, 6), vec![]).unwrap();
        i
    }

    #[test]
    fn a_capture_after_the_table_last_changed_is_proven() {
        let i = index();
        // Rows at 0-7-3 (after the ALTER), captured up to 0-7-6.
        assert_eq!(
            i.verdict("db", "t", &p("0-7-3"), &p("0-7-6")),
            Verdict::Proven
        );
        // Another table's DDL in the interval does not matter.
        assert_eq!(
            i.verdict("db", "t", &p("0-7-4"), &p("0-7-5")),
            Verdict::Proven
        );
    }

    #[test]
    fn a_ddl_of_the_table_in_the_interval_is_reported() {
        let i = index();
        assert_eq!(
            i.verdict("db", "t", &p("0-7-2"), &p("0-7-6")),
            Verdict::Changed(g(0, 3))
        );
        assert_eq!(
            i.verdict("db", "u", &p("0-7-4"), &p("0-7-5")),
            Verdict::Changed(g(0, 5))
        );
        // Before the DDL's position the capture does not reach it.
        assert_eq!(
            i.verdict("db", "t", &p("0-7-1"), &p("0-7-2")),
            Verdict::Proven
        );
    }

    #[test]
    fn the_first_matching_ddl_of_an_interval_is_found() {
        let i = index();
        let any = |e: &DdlEffect| Some(format!("{e:?}"));
        let of_u = |e: &DdlEffect| match e {
            DdlEffect::Tables(ts) if ts.iter().any(|t| t.table == "u") => {
                Some("u".to_string())
            }
            _ => None,
        };
        assert_eq!(
            i.first_in(&p("0-7-2"), &p("0-7-6"), any)
                .unwrap()
                .unwrap()
                .0,
            g(0, 3)
        );
        assert_eq!(
            i.first_in(&p("0-7-2"), &p("0-7-6"), of_u).unwrap(),
            Some((g(0, 5), "u".into()))
        );
        // (q, a] excludes q's own transaction and what follows a.
        assert_eq!(i.first_in(&p("0-7-3"), &p("0-7-4"), any).unwrap(), None);
        assert_eq!(
            i.first_in(&p("0-7-3"), &p("0-7-5"), of_u).unwrap(),
            Some((g(0, 5), "u".into()))
        );
        assert_eq!(i.first_in(&p("0-7-4"), &p("0-7-7"), any), Err(()));
        assert_eq!(i.first_in(&p(""), &p("0-7-6"), any), Err(()));
    }

    #[test]
    fn an_interval_the_index_does_not_cover_is_behind() {
        let i = index();
        assert_eq!(
            i.verdict("db", "t", &p("0-7-4"), &p("0-7-7")),
            Verdict::Behind
        );
        assert_eq!(
            i.verdict("db", "t", &p("0-7-4"), &p("0-7-6,1-7-1")),
            Verdict::Behind,
            "a domain the index has not read"
        );
        assert_eq!(i.verdict("db", "t", &p(""), &p("0-7-6")), Verdict::Behind);
    }

    #[test]
    fn barriers_and_other_effects() {
        let mut i = DdlIndex::new(p(""), 0);
        i.record(g(0, 1), ddl("TRUNCATE TABLE t")).unwrap();
        i.record(g(0, 2), ddl("DROP DATABASE other")).unwrap();
        assert_eq!(i.verdict("db", "t", &p(""), &p("0-7-2")), Verdict::Proven);
        assert_eq!(
            i.verdict("other", "t", &p(""), &p("0-7-2")),
            Verdict::Changed(g(0, 2))
        );
        // A MariaDB executable comment is part of the statement.
        i.record(g(0, 3), ddl("/*M!100100 ALTER TABLE x ADD COLUMN c INT */"))
            .unwrap();
        assert_eq!(
            i.verdict("db", "x", &p("0-7-2"), &p("0-7-3")),
            Verdict::Changed(g(0, 3))
        );
        assert_eq!(
            i.verdict("db", "t", &p("0-7-2"), &p("0-7-3")),
            Verdict::Proven
        );
        // A guard that is not five or six digits: every table.
        i.record(g(0, 4), ddl("/*M!1001 ALTER TABLE x ADD COLUMN c INT */"))
            .unwrap();
        assert_eq!(
            i.verdict("db", "t", &p("0-7-3"), &p("0-7-4")),
            Verdict::Changed(g(0, 4))
        );
        assert_eq!(i.len(), 3);
    }

    #[test]
    fn domains_are_checked_one_by_one() {
        let mut i = DdlIndex::new(p("0-7-1"), 0);
        i.record(g(5, 1), ddl("ALTER TABLE t ADD COLUMN c INT"))
            .unwrap();
        i.record(g(0, 2), vec![]).unwrap();
        // The rows' position already holds the other domain's DDL.
        assert_eq!(
            i.verdict("db", "t", &p("0-7-1,5-7-1"), &p("0-7-2,5-7-1")),
            Verdict::Proven
        );
        assert_eq!(
            i.verdict("db", "t", &p("0-7-1"), &p("0-7-2,5-7-1")),
            Verdict::Changed(g(5, 1))
        );
    }

    #[test]
    fn names_compare_as_the_server_does() {
        let mut i = DdlIndex::new(p(""), 1);
        i.record(g(0, 1), ddl("ALTER TABLE DB.T ADD COLUMN c INT"))
            .unwrap();
        assert_eq!(
            i.verdict("db", "t", &p(""), &p("0-7-1")),
            Verdict::Changed(g(0, 1))
        );
        let mut cs = DdlIndex::new(p(""), 0);
        cs.record(g(0, 1), ddl("ALTER TABLE DB.T ADD COLUMN c INT"))
            .unwrap();
        assert_eq!(cs.verdict("db", "t", &p(""), &p("0-7-1")), Verdict::Proven);
    }

    #[test]
    fn an_out_of_order_transaction_is_refused() {
        let mut i = index();
        assert!(i.record(g(0, 6), vec![]).is_err());
        assert_eq!(i.frontier().to_string(), "0-7-6");
    }

    #[test]
    fn trimming_keeps_what_the_stream_has_not_passed() {
        let mut i = index();
        i.trim(&p("0-7-4"));
        assert_eq!(i.len(), 1);
        assert_eq!(
            i.verdict("db", "u", &p("0-7-4"), &p("0-7-6")),
            Verdict::Changed(g(0, 5))
        );
        // Rows before the trimmed start are not covered any more.
        assert_eq!(
            i.verdict("db", "t", &p("0-7-2"), &p("0-7-6")),
            Verdict::Behind
        );
        // A position past the frontier changes nothing.
        i.trim(&p("0-7-9"));
        assert_eq!(i.len(), 1);
    }
}
