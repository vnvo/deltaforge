//! The queue between a source and its coordinator, bounded by items and by
//! bytes.
//!
//! A source reads faster than its sinks write during any backlog, so the
//! queue fills to its bounds. An item bound alone does not bound memory for
//! wide rows (8,192 rows of 1 MB each), so the queue also bounds the source
//! bytes of the events it holds (`Event::size_bytes`). An event larger than
//! the byte bound passes alone: it waits until the queue holds no bytes, so a
//! source never stalls on it.
//!
//! The weight of an item is computed from the item at both ends (the sender
//! takes it, the receiver gives it back), so the accounting cannot drift.
//! Plain `mpsc` channels convert into the queue without a byte bound (tests
//! and tools that build their own channel).

use std::sync::Arc;

use tokio::sync::mpsc::error::{SendError, TrySendError};
use tokio::sync::{Semaphore, SemaphorePermit, TryAcquireError, mpsc};

use crate::SourceItem;

/// Items the queue of a pipeline holds.
pub const SOURCE_QUEUE_ITEMS: usize = 8_192;

/// Source bytes of the events the queue of a pipeline holds: two batches at
/// the default `batch.max_bytes`.
pub const SOURCE_QUEUE_BYTES: usize = 32 * 1024 * 1024;

/// The byte bound shared by the two ends.
#[derive(Clone)]
struct Budget {
    permits: Arc<Semaphore>,
    limit: u32,
}

impl Budget {
    /// The bytes `item` holds of the bound (an event larger than the bound
    /// holds all of it).
    fn weight(&self, item: &SourceItem) -> u32 {
        match item {
            SourceItem::Event(ev) => {
                ev.size_bytes.min(self.limit as usize) as u32
            }
            _ => 0,
        }
    }
}

/// A queue of at most `items` items and `bytes` source bytes.
pub fn source_queue(items: usize, bytes: usize) -> (SourceTx, SourceRx) {
    let limit = bytes.clamp(1, Semaphore::MAX_PERMITS.min(u32::MAX as usize));
    let budget = Budget {
        permits: Arc::new(Semaphore::new(limit)),
        limit: limit as u32,
    };
    let (tx, rx) = mpsc::channel(items);
    (
        SourceTx {
            tx,
            budget: Some(budget.clone()),
        },
        SourceRx {
            rx,
            budget: Some(budget),
        },
    )
}

/// The source's end of the queue.
#[derive(Clone)]
pub struct SourceTx {
    tx: mpsc::Sender<SourceItem>,
    budget: Option<Budget>,
}

impl From<mpsc::Sender<SourceItem>> for SourceTx {
    /// A plain channel: bounded by its items only.
    fn from(tx: mpsc::Sender<SourceItem>) -> Self {
        Self { tx, budget: None }
    }
}

impl SourceTx {
    /// Send `item`, waiting for room (items and bytes). An error when the
    /// receiver is gone.
    pub async fn send(
        &self,
        item: SourceItem,
    ) -> Result<(), SendError<SourceItem>> {
        match self.reserve_for(&item).await {
            Ok(room) => {
                room.send(item);
                Ok(())
            }
            Err(_) => Err(SendError(item)),
        }
    }

    /// Send `item` if the queue has room for it now.
    pub fn try_send(
        &self,
        item: SourceItem,
    ) -> Result<(), TrySendError<SourceItem>> {
        let bytes = match &self.budget {
            Some(b) => match b.weight(&item) {
                0 => None,
                w => match b.permits.try_acquire_many(w) {
                    Ok(p) => Some(p),
                    Err(TryAcquireError::NoPermits) => {
                        return Err(TrySendError::Full(item));
                    }
                    Err(TryAcquireError::Closed) => {
                        return Err(TrySendError::Closed(item));
                    }
                },
            },
            None => None,
        };
        match self.tx.try_reserve() {
            Ok(slot) => {
                if let Some(p) = bytes {
                    p.forget();
                }
                slot.send(item);
                Ok(())
            }
            // The bytes taken go back as `bytes` drops.
            Err(TrySendError::Full(())) => Err(TrySendError::Full(item)),
            Err(TrySendError::Closed(())) => Err(TrySendError::Closed(item)),
        }
    }

    /// Wait for room for `item` without taking it: the caller keeps the item
    /// until the room is in hand, so a cancelled wait loses nothing. The
    /// room is for this item only ([`SourcePermit::send`]).
    pub async fn reserve_for(
        &self,
        item: &SourceItem,
    ) -> Result<SourcePermit<'_>, SendError<()>> {
        let (bytes, weight) = match &self.budget {
            Some(b) => match b.weight(item) {
                0 => (None, 0),
                w => {
                    let p = b
                        .permits
                        .acquire_many(w)
                        .await
                        .map_err(|_| SendError(()))?;
                    (Some(p), w)
                }
            },
            None => (None, 0),
        };
        let slot = self.tx.reserve().await?;
        Ok(SourcePermit {
            slot,
            bytes,
            weight,
            budget: self.budget.as_ref(),
        })
    }
}

/// Room in the queue for one item, from [`SourceTx::reserve_for`].
pub struct SourcePermit<'a> {
    slot: mpsc::Permit<'a, SourceItem>,
    bytes: Option<SemaphorePermit<'a>>,
    weight: u32,
    budget: Option<&'a Budget>,
}

impl SourcePermit<'_> {
    /// Send the item the room was reserved for.
    pub fn send(self, item: SourceItem) {
        debug_assert_eq!(
            self.budget.map_or(0, |b| b.weight(&item)),
            self.weight,
            "the room is sent with the item it was reserved for"
        );
        if let Some(p) = self.bytes {
            p.forget();
        }
        self.slot.send(item);
    }
}

/// The coordinator's end of the queue.
pub struct SourceRx {
    rx: mpsc::Receiver<SourceItem>,
    budget: Option<Budget>,
}

impl From<mpsc::Receiver<SourceItem>> for SourceRx {
    /// A plain channel: bounded by its items only.
    fn from(rx: mpsc::Receiver<SourceItem>) -> Self {
        Self { rx, budget: None }
    }
}

impl SourceRx {
    fn release(&self, item: &SourceItem) {
        if let Some(b) = &self.budget {
            let w = b.weight(item);
            if w > 0 {
                b.permits.add_permits(w as usize);
            }
        }
    }

    /// The next item; `None` once every sender is gone and the queue is
    /// empty. Cancel-safe.
    pub async fn recv(&mut self) -> Option<SourceItem> {
        let item = self.rx.recv().await;
        if let Some(i) = &item {
            self.release(i);
        }
        item
    }

    /// Up to `limit` queued items appended to `buf` (waits for the first);
    /// the number received. Cancel-safe.
    pub async fn recv_many(
        &mut self,
        buf: &mut Vec<SourceItem>,
        limit: usize,
    ) -> usize {
        let start = buf.len();
        let n = self.rx.recv_many(buf, limit).await;
        // One release for the burst: the permits are shared with the
        // source's thread.
        if let Some(b) = &self.budget {
            let w: usize =
                buf[start..].iter().map(|i| b.weight(i) as usize).sum();
            if w > 0 {
                b.permits.add_permits(w);
            }
        }
        n
    }

    /// Whether no item is queued.
    pub fn is_empty(&self) -> bool {
        self.rx.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Event, EventId, Op, SourceInfo, SourcePosition};
    use std::time::Duration;

    fn event(size: usize) -> SourceItem {
        let source = SourceInfo {
            version: "t".into(),
            connector: "mysql".into(),
            name: "p".into(),
            ts_ms: 0,
            db: "d".into(),
            schema: None,
            table: "t".into(),
            snapshot: None,
            position: SourcePosition::default(),
        };
        SourceItem::event(Event::new_row(
            EventId::mysql_row_gtid(&[1; 16], 1, 1, 0),
            source,
            Op::Create,
            None,
            None,
            Default::default(),
            0,
            size,
        ))
    }

    fn marker() -> SourceItem {
        SourceItem::TxBegin { tx_id: "t".into() }
    }

    #[tokio::test]
    async fn the_queue_is_bounded_by_bytes() {
        let (tx, mut rx) = source_queue(100, 1_000);
        tx.try_send(event(600)).unwrap();
        assert!(matches!(
            tx.try_send(event(600)),
            Err(TrySendError::Full(_))
        ));
        // A marker holds no bytes.
        tx.try_send(marker()).unwrap();
        tx.try_send(event(400)).unwrap();
        rx.recv().await.unwrap();
        tx.try_send(event(600)).unwrap();
    }

    #[tokio::test]
    async fn the_queue_is_bounded_by_items() {
        let (tx, mut rx) = source_queue(2, 1_000);
        tx.try_send(marker()).unwrap();
        tx.try_send(marker()).unwrap();
        assert!(matches!(tx.try_send(event(1)), Err(TrySendError::Full(_))));
        // The bytes taken for the refused event went back.
        rx.recv().await.unwrap();
        tx.try_send(event(1_000)).unwrap();
    }

    #[tokio::test]
    async fn an_event_larger_than_the_bound_passes_alone() {
        let (tx, mut rx) = source_queue(100, 1_000);
        tx.try_send(event(10)).unwrap();
        let big = tokio::spawn({
            let tx = tx.clone();
            async move { tx.send(event(1_000_000)).await.is_ok() }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!big.is_finished(), "waits while the queue holds bytes");
        rx.recv().await.unwrap();
        // A defect fails the test rather than hanging it.
        let passed = tokio::time::timeout(Duration::from_secs(5), big)
            .await
            .expect("the large event passes once the queue is empty");
        assert!(passed.unwrap(), "then passes");
        assert!(matches!(tx.try_send(event(1)), Err(TrySendError::Full(_))));
        let mut buf = Vec::new();
        assert_eq!(rx.recv_many(&mut buf, 10).await, 1);
        tx.try_send(event(1_000)).unwrap();
    }

    #[tokio::test]
    async fn a_cancelled_wait_keeps_no_bytes() {
        let (tx, mut rx) = source_queue(100, 1_000);
        tx.try_send(event(900)).unwrap();
        let item = event(500);
        let wait = tokio::time::timeout(
            Duration::from_millis(20),
            tx.reserve_for(&item),
        )
        .await;
        assert!(wait.is_err(), "no room yet");
        rx.recv().await.unwrap();
        // All 1,000 bytes are free again.
        tx.try_send(event(1_000)).unwrap();
    }

    #[tokio::test]
    async fn the_bytes_go_back_with_recv_many() {
        let (tx, mut rx) = source_queue(100, 1_000);
        for _ in 0..4 {
            tx.try_send(event(250)).unwrap();
        }
        assert!(matches!(tx.try_send(event(1)), Err(TrySendError::Full(_))));
        let mut buf = Vec::new();
        assert_eq!(rx.recv_many(&mut buf, 10).await, 4);
        tx.try_send(event(1_000)).unwrap();
    }

    #[tokio::test]
    async fn a_plain_channel_has_no_byte_bound() {
        let (tx, rx) = mpsc::channel::<SourceItem>(4);
        let (tx, mut rx): (SourceTx, SourceRx) = (tx.into(), rx.into());
        tx.try_send(event(usize::MAX / 2)).unwrap();
        tx.try_send(event(usize::MAX / 2)).unwrap();
        assert!(rx.recv().await.is_some());
    }
}
