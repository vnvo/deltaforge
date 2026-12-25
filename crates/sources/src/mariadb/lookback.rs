//! The keys the MariaDB stream changed in the last [`LOOKBACK`], for the
//! windows of the online copy.
//!
//! A MariaDB consistent snapshot cannot be placed exactly in the binlog:
//! its reported position (`binlog_snapshot_*`) can be another session's
//! (the server keeps these status values in one buffer for all sessions,
//! and concurrent `SHOW STATUS` calls overwrite each other's), and no other
//! server value is a sure lower bound of what a read shows (a transaction
//! is in the binlog before InnoDB makes it visible).
//! So a chunk's window drops the keys of every transaction it records,
//! whatever the snapshot position says, and it starts with the keys the
//! stream changed in its table during the last [`LOOKBACK`]: a transaction
//! the stream received before that is visible to the read. Dropping a key
//! the stream changed is always safe: with full row images the stream sent
//! the key's newer state.
//!
//! The copy asks for no chunk until the record has run for [`LOOKBACK`],
//! and for none during [`LOOKBACK`] after the record overflowed (its oldest
//! keys were dropped).

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use mysql_binlog_connector_rust::event::mariadb_event::MariadbGtid;
use tokio::time::Instant;

use super::online::Mdb;
use crate::online_snapshot::{Key, Window};

/// How far back a new window takes the stream's changes.
pub(crate) const LOOKBACK: Duration = Duration::from_secs(10);

/// The most keys the record holds.
pub(crate) const MAX_KEYS: usize = 262_144;

/// A table the record knows: its name and its identity columns.
#[derive(Debug)]
struct Table {
    db: String,
    table: String,
    cols: Vec<String>,
}

/// A table's schema sequence and what is known of it then (`None`: no
/// identity).
type Known = (u64, Option<Arc<Table>>);

/// One changed key.
struct Entry {
    at: Instant,
    table: Arc<Table>,
    tx: MariadbGtid,
    key: Option<Key>,
}

/// The stream's recent changes (module docs).
pub(crate) struct Lookback {
    started: Instant,
    lookback: Duration,
    max_keys: usize,
    entries: VecDeque<Entry>,
    /// When the record last dropped a key younger than `lookback`.
    overflowed: Option<Instant>,
    /// Per table: the schema sequence its identity was resolved at, and
    /// the table (`None`: no identity, so it is never copied).
    tables: HashMap<(String, String), Known>,
}

impl Lookback {
    pub(crate) fn new(
        now: Instant,
        lookback: Duration,
        max_keys: usize,
    ) -> Self {
        Self {
            started: now,
            lookback,
            max_keys: max_keys.max(1),
            entries: VecDeque::new(),
            overflowed: None,
            tables: HashMap::new(),
        }
    }

    /// When a chunk may be asked for: [`LOOKBACK`] after the record started
    /// and after its last overflow.
    pub(crate) fn chunks_from(&self) -> Instant {
        let start = self.started + self.lookback;
        match self.overflowed {
            Some(t) => start.max(t + self.lookback),
            None => start,
        }
    }

    /// The identity columns of `db`.`table` at schema `sequence`
    /// (`resolve` when not known at it): `false` when it has none.
    pub(crate) fn knows(
        &mut self,
        db: &str,
        table: &str,
        sequence: u64,
        resolve: impl FnOnce() -> Option<Vec<String>>,
    ) -> bool {
        let k = (db.to_string(), table.to_string());
        if let Some((seq, t)) = self.tables.get(&k)
            && *seq == sequence
        {
            return t.is_some();
        }
        let t = resolve().map(|cols| {
            Arc::new(Table {
                db: db.to_string(),
                table: table.to_string(),
                cols,
            })
        });
        let known = t.is_some();
        self.tables.insert(k, (sequence, t));
        known
    }

    /// The identity columns of a table [`knows`](Self::knows) accepted.
    pub(crate) fn cols(&self, db: &str, table: &str) -> Option<&[String]> {
        self.tables
            .get(&(db.to_string(), table.to_string()))
            .and_then(|(_, t)| t.as_deref())
            .map(|t| t.cols.as_slice())
    }

    /// Transaction `tx` changed `keys` of `db`.`table` (a table
    /// [`knows`](Self::knows) accepted; its keys by its identity columns).
    pub(crate) fn record(
        &mut self,
        now: Instant,
        db: &str,
        table: &str,
        tx: MariadbGtid,
        keys: impl IntoIterator<Item = Option<Key>>,
    ) {
        let Some(t) = self
            .tables
            .get(&(db.to_string(), table.to_string()))
            .and_then(|(_, t)| t.clone())
        else {
            return;
        };
        self.prune(now);
        for key in keys {
            if self.entries.len() >= self.max_keys {
                self.entries.pop_front();
                self.overflowed = Some(now);
            }
            self.entries.push_back(Entry {
                at: now,
                table: Arc::clone(&t),
                tx,
                key,
            });
        }
    }

    /// A new window: the keys its table changed in the last `lookback`. A
    /// key recorded by other identity columns than the window's (the table
    /// changed shape) is a change without a usable key: the chunk is read
    /// again once it is older than `lookback`.
    ///
    /// The keys are noted as one transaction's (the newest of them): no
    /// MariaDB transaction counts as visible to a chunk, so which one
    /// changed a key does not matter, and a key changed many times counts
    /// once against the window's key cap.
    pub(crate) fn seed(&mut self, now: Instant, window: &mut Window<Mdb>) {
        self.prune(now);
        let (db, table) =
            (window.schema().to_string(), window.table().to_string());
        let ours = |e: &&Entry| e.table.db == db && e.table.table == table;
        let Some(tx) = self.entries.iter().rev().find(ours).map(|e| e.tx)
        else {
            return;
        };
        for e in self.entries.iter().filter(ours) {
            if e.table.cols.as_slice() == window.key_cols() {
                window.note(Some(tx), e.key.clone());
            } else {
                window.note(Some(tx), None);
            }
        }
    }

    fn prune(&mut self, now: Instant) {
        while self
            .entries
            .front()
            .is_some_and(|e| e.at + self.lookback < now)
        {
            self.entries.pop_front();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mariadb::gtid_position::MariadbGtidPosition;

    const LB: Duration = Duration::from_secs(10);

    fn gtid(sequence: u64) -> MariadbGtid {
        MariadbGtid {
            domain_id: 0,
            server_id: 1,
            sequence,
        }
    }

    fn key(id: &str) -> Option<Key> {
        Some(vec![Some(id.to_string())])
    }

    fn window(table: &str) -> Window<Mdb> {
        Window::new(1, "db", table, vec!["id".to_string()], 1_000)
    }

    fn view(t: &str) -> MariadbGtidPosition {
        MariadbGtidPosition::parse(t).unwrap()
    }

    fn known(now: Instant, max_keys: usize) -> Lookback {
        let mut l = Lookback::new(now, LB, max_keys);
        for t in ["t", "u"] {
            assert!(l.knows("db", t, 1, || Some(vec!["id".into()])));
        }
        l
    }

    #[test]
    fn chunks_wait_for_a_full_lookback() {
        let now = Instant::now();
        let l = Lookback::new(now, LB, 10);
        assert_eq!(l.chunks_from(), now + LB);
    }

    #[test]
    fn an_overflow_holds_chunks_for_a_lookback() {
        let now = Instant::now();
        let mut l = known(now, 2);
        let later = now + Duration::from_secs(30);
        l.record(later, "db", "t", gtid(1), [key("1"), key("2"), key("3")]);
        assert_eq!(l.chunks_from(), later + LB);
    }

    #[test]
    fn a_window_drops_the_keys_its_table_changed_in_the_lookback() {
        let now = Instant::now();
        let mut l = known(now, 100);
        l.record(now, "db", "t", gtid(1), [key("old")]);
        let t1 = now + Duration::from_secs(5);
        l.record(t1, "db", "t", gtid(2), [key("a"), key("b")]);
        l.record(t1, "db", "u", gtid(3), [key("c")]);
        let mut w = window("t");
        l.seed(now + Duration::from_secs(12), &mut w);
        // The read's view holds every one of these transactions: the
        // window drops their keys anyway.
        let keys = [key("old"), key("a"), key("b"), key("c"), key("d")]
            .map(|k| k.unwrap());
        let keep = w.keep(&view("0-1-9"), &keys).unwrap();
        assert_eq!(keep, [true, false, false, true, true]);
    }

    #[test]
    fn a_key_changed_many_times_counts_once_against_the_cap() {
        let now = Instant::now();
        let mut l = known(now, 100);
        for i in 0..10 {
            l.record(now, "db", "t", gtid(i), [key("hot")]);
        }
        let mut w = Window::new(1, "db", "t", vec!["id".to_string()], 1);
        l.seed(now, &mut w);
        assert!(w.keep(&view("0-1-9"), &[]).is_some());
    }

    #[test]
    fn a_key_of_other_identity_columns_reads_the_chunk_again() {
        let now = Instant::now();
        let mut l = Lookback::new(now, LB, 100);
        // Recorded by `k`; the window's chunk is keyed by `id`.
        assert!(l.knows("db", "t", 1, || Some(vec!["k".into()])));
        l.record(now, "db", "t", gtid(1), [key("a")]);
        let mut w = window("t");
        l.seed(now, &mut w);
        assert!(w.keep(&view("0-1-9"), &[]).is_none());
    }

    #[test]
    fn a_table_without_identity_is_not_recorded() {
        let now = Instant::now();
        let mut l = Lookback::new(now, LB, 100);
        assert!(!l.knows("db", "k", 1, || None));
        l.record(now, "db", "k", gtid(1), [key("a")]);
        assert!(l.entries.is_empty());
    }
}
