//! Transactions of a change stream. On a replica set
//! ([`Grouping::Session`]) a transaction is the run of events with the same
//! `(lsid, txnNumber)`, and a write outside a transaction is a transaction
//! of one event. On a sharded cluster ([`Grouping::Sharded`]) `mongos`
//! orders events by cluster time, then by their place in their transaction:
//! writes of different shards with one cluster time interleave, and the part
//! of a transaction on each shard has that shard's commit time. There an
//! event joins the open transaction when it has the cluster time of the last
//! event, or the `(lsid, txnNumber)` of an event already in it. A
//! transaction over several shards with another write between its parts in
//! the stream arrives as more than one transaction (each part whole). A
//! transaction ends when the next event does not belong to it, or when the
//! stream reports a position without an event.

use super::checkpoint::MongoCheckpoint;
use super::decode::Decoded;

/// What the source emits, in order.
#[derive(Debug)]
pub enum Out {
    /// A transaction starts (its id).
    Begin(String),
    /// A change at its position.
    Row(Box<Decoded>, MongoCheckpoint),
    /// A transaction ends; its checkpoint is its last event's.
    Commit(String, MongoCheckpoint),
}

struct Open {
    id: String,
    txn: Option<(Vec<u8>, i64)>,
    /// Every `(lsid, txnNumber)` in the transaction ([`Grouping::Sharded`]).
    sessions: Vec<(Vec<u8>, i64)>,
    last: MongoCheckpoint,
}

/// Which events form one transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Grouping {
    /// The same `(lsid, txnNumber)` (a replica set).
    Session,
    /// The cluster time of the last event, or the `(lsid, txnNumber)` of
    /// an event already in the transaction (a sharded cluster).
    Sharded,
}

/// The transaction grouping and the `seq` of each position.
pub struct Txns {
    grouping: Grouping,
    /// The last position: `(cluster_time, seq)`.
    last: Option<((u32, u32), u32)>,
    open: Option<Open>,
}

impl Txns {
    /// A grouping with no position yet.
    pub fn new(grouping: Grouping) -> Self {
        Self {
            grouping,
            last: None,
            open: None,
        }
    }

    /// After a resume at the committed position `(cluster_time, seq)`.
    pub fn resumed(
        grouping: Grouping,
        cluster_time: (u32, u32),
        seq: u32,
    ) -> Self {
        Self {
            grouping,
            last: Some((cluster_time, seq)),
            open: None,
        }
    }

    /// The items of one change, at its position.
    pub fn push(&mut self, d: Decoded, lineage: &str) -> Vec<Out> {
        let seq = match self.last {
            Some((ct, s)) if ct == d.cluster_time => s + 1,
            _ => 0,
        };
        self.last = Some((d.cluster_time, seq));
        let cp = MongoCheckpoint::new(
            lineage.to_string(),
            d.cluster_time,
            seq,
            d.token.clone(),
        );
        let mut out = Vec::new();
        let joins = match self.grouping {
            Grouping::Session => matches!(
                (&self.open, &d.txn),
                (Some(o), Some(t)) if o.txn.as_ref() == Some(t)
            ),
            Grouping::Sharded => self.open.as_ref().is_some_and(|o| {
                o.last.cluster_time == d.cluster_time
                    || d.txn.as_ref().is_some_and(|t| o.sessions.contains(t))
            }),
        };
        if joins {
            if let Some(o) = self.open.as_mut() {
                o.last = cp.clone();
                if let Some(t) = &d.txn
                    && !o.sessions.contains(t)
                {
                    o.sessions.push(t.clone());
                }
            }
        } else {
            out.extend(self.idle());
            let id =
                format!("{}:{}:{}", d.cluster_time.0, d.cluster_time.1, seq);
            out.push(Out::Begin(id.clone()));
            self.open = Some(Open {
                id,
                txn: d.txn.clone(),
                sessions: d.txn.iter().cloned().collect(),
                last: cp.clone(),
            });
        }
        // A single write ends its transaction at once on a replica set; on
        // a sharded cluster another event can still have its cluster time.
        let single = self.grouping == Grouping::Session && d.txn.is_none();
        out.push(Out::Row(Box::new(d), cp));
        if single {
            out.extend(self.idle());
        }
        out
    }

    /// Whether a position at `cluster_time` (after every change of that
    /// time) follows the last change, with no transaction open.
    pub fn before(&self, cluster_time: (u32, u32)) -> bool {
        self.open.is_none()
            && match self.last {
                Some((ct, seq)) => (ct, seq) < (cluster_time, u32::MAX),
                None => true,
            }
    }

    /// The stream reported a position without an event: the open
    /// transaction (if any) is complete.
    pub fn idle(&mut self) -> Vec<Out> {
        self.open
            .take()
            .map(|o| vec![Out::Commit(o.id, o.last)])
            .unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mongodb::decode::{Change, Decoded};
    use deltaforge_core::Op;

    fn d(ct: (u32, u32), txn: Option<i64>) -> Decoded {
        Decoded {
            change: Change::Row {
                db: "shop".into(),
                coll: "orders".into(),
                op: Op::Create,
                key: vec![],
                after_key: vec![],
                window_key: vec![],
                before: None,
                after: None,
            },
            txn: txn.map(|n| (b"lsid-a".to_vec(), n)),
            cluster_time: ct,
            token: format!("{}.{}.{:?}", ct.0, ct.1, txn).into_bytes(),
        }
    }

    fn kinds(out: &[Out]) -> String {
        out.iter()
            .map(|o| match o {
                Out::Begin(_) => "B",
                Out::Row(..) => "R",
                Out::Commit(..) => "C",
            })
            .collect()
    }

    fn commit_pos(o: &Out) -> ((u32, u32), u32) {
        let Out::Commit(_, cp) = o else {
            panic!("not a commit: {o:?}")
        };
        (cp.cluster_time, cp.seq)
    }

    #[test]
    fn interleaved_transactions_at_one_cluster_time_stay_in_one_transaction() {
        // Shard A transaction 1 (ops 0, 1) and shard B transaction 2 (op 0),
        // merged by mongos as A0, B0, A1 at cluster time (10, 1).
        let mut t = Txns::new(Grouping::Sharded);
        let mut out = Vec::new();
        out.extend(t.push(d((10, 1), Some(1)), "l"));
        out.extend(t.push(d((10, 1), Some(2)), "l"));
        out.extend(t.push(d((10, 1), Some(1)), "l"));
        out.extend(t.push(d((10, 2), None), "l"));
        assert_eq!(kinds(&out), "BRRRCBR");
        assert_eq!(commit_pos(&out[4]), ((10, 1), 2));
    }

    #[test]
    fn a_transaction_over_two_shards_with_two_cluster_times_stays_whole() {
        // The part of transaction 1 on each shard has that shard's commit
        // time: (10, 1) and (10, 2).
        let mut t = Txns::new(Grouping::Sharded);
        let mut out = Vec::new();
        out.extend(t.push(d((10, 1), Some(1)), "l"));
        out.extend(t.push(d((10, 2), Some(1)), "l"));
        out.extend(t.push(d((10, 3), None), "l"));
        assert_eq!(kinds(&out), "BRRCBR");
        assert_eq!(commit_pos(&out[3]), ((10, 2), 0));
    }

    #[test]
    fn a_single_write_commits_when_its_cluster_time_ends() {
        let mut t = Txns::new(Grouping::Sharded);
        assert_eq!(kinds(&t.push(d((10, 1), None), "l")), "BR");
        assert!(!t.before((10, 1)));
        assert_eq!(kinds(&t.idle()), "C");
    }

    #[test]
    fn the_session_grouping_is_unchanged() {
        let mut t = Txns::new(Grouping::Session);
        assert_eq!(kinds(&t.push(d((10, 1), None), "l")), "BRC");
    }

    #[test]
    fn events_of_one_transaction_share_one_commit() {
        let mut t = Txns::new(Grouping::Session);
        let mut out = Vec::new();
        for _ in 0..3 {
            out.extend(t.push(d((5, 1), Some(9)), "rs"));
        }
        out.extend(t.push(d((6, 1), None), "rs"));
        assert_eq!(kinds(&out), "BRRRCBRC");
        // The commit carries the last event's position.
        let Out::Commit(id, cp) = &out[4] else {
            panic!()
        };
        assert_eq!((cp.cluster_time, cp.seq), ((5, 1), 2));
        let Out::Begin(begin) = &out[0] else { panic!() };
        assert_eq!(id, begin);
    }

    #[test]
    fn idle_commits_the_open_transaction() {
        let mut t = Txns::new(Grouping::Session);
        let mut out = t.push(d((5, 1), Some(9)), "rs");
        out.extend(t.push(d((5, 1), Some(9)), "rs"));
        assert_eq!(kinds(&out), "BRR");
        assert_eq!(kinds(&t.idle()), "C");
        assert!(t.idle().is_empty());
    }

    #[test]
    fn seq_restarts_for_each_cluster_time() {
        let mut t = Txns::new(Grouping::Session);
        let mut seqs = Vec::new();
        for ct in [(5, 1), (5, 1), (5, 2)] {
            for o in t.push(d(ct, None), "rs") {
                if let Out::Row(_, cp) = o {
                    seqs.push(cp.seq);
                }
            }
        }
        assert_eq!(seqs, vec![0, 1, 0]);
    }

    #[test]
    fn a_resumed_stream_continues_the_seq() {
        // After a resume at (5,1) seq 1, the next event of (5,1) is seq 2.
        let mut t = Txns::resumed(Grouping::Session, (5, 1), 1);
        let out = t.push(d((5, 1), None), "rs");
        let Out::Row(_, cp) = &out[1] else { panic!() };
        assert_eq!(cp.seq, 2);
    }
}
