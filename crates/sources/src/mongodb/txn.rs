//! Transactions of a change stream: the run of events with the same
//! `(lsid, txnNumber)`; a write outside a transaction is a transaction of
//! one event. A transaction ends when the next event does not belong to it,
//! or when the stream reports a position without an event.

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
    last: MongoCheckpoint,
}

/// The transaction grouping and the `seq` of each position.
#[derive(Default)]
pub struct Txns {
    /// The last position: `(cluster_time, seq)`.
    last: Option<((u32, u32), u32)>,
    open: Option<Open>,
}

impl Txns {
    /// After a resume at the committed position `(cluster_time, seq)`.
    pub fn resumed(cluster_time: (u32, u32), seq: u32) -> Self {
        Self {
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
        let joins = matches!(
            (&self.open, &d.txn),
            (Some(o), Some(t)) if o.txn.as_ref() == Some(t)
        );
        if joins {
            if let Some(o) = self.open.as_mut() {
                o.last = cp.clone();
            }
        } else {
            out.extend(self.idle());
            let id =
                format!("{}:{}:{}", d.cluster_time.0, d.cluster_time.1, seq);
            out.push(Out::Begin(id.clone()));
            self.open = Some(Open {
                id,
                txn: d.txn.clone(),
                last: cp.clone(),
            });
        }
        let single = d.txn.is_none();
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

    #[test]
    fn events_of_one_transaction_share_one_commit() {
        let mut t = Txns::default();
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
        let mut t = Txns::default();
        let mut out = t.push(d((5, 1), Some(9)), "rs");
        out.extend(t.push(d((5, 1), Some(9)), "rs"));
        assert_eq!(kinds(&out), "BRR");
        assert_eq!(kinds(&t.idle()), "C");
        assert!(t.idle().is_empty());
    }

    #[test]
    fn seq_restarts_for_each_cluster_time() {
        let mut t = Txns::default();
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
        let mut t = Txns::resumed((5, 1), 1);
        let out = t.push(d((5, 1), None), "rs");
        let Out::Row(_, cp) = &out[1] else { panic!() };
        assert_eq!(cp.seq, 2);
    }
}
