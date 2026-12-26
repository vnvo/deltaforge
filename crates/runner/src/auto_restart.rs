//! The automatic restart of a pipeline whose split transaction failed
//! (`split_transaction_failed`): the pipeline restarts through the resume
//! path after 5 s, 30 s and 120 s, at most 3 times for the same source
//! transaction, then stays failed. A `fenced` cause is never restarted
//! (another producer owns the transactional id). An operator stop, pause,
//! resume or delete cancels a pending restart; a restart whose runtime was
//! replaced (a patch, a reset) or is no longer failed does nothing.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use deltaforge_core::incident::{
    EvidenceKey, IncidentDraft, ReasonCode, Retryability,
};
use futures::future::BoxFuture;
use metrics::counter;
use tracing::warn;

/// The waits before the 1st, 2nd and 3rd restart for one transaction.
pub(crate) const DELAYS: [Duration; 3] = [
    Duration::from_secs(5),
    Duration::from_secs(30),
    Duration::from_secs(120),
];

/// What one restart attempt did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Outcome {
    /// The pipeline was resumed.
    Done,
    /// Nothing to do: the runtime that failed was replaced or is no longer
    /// failed.
    Skipped,
    /// The resume failed: the next try follows, if one is left.
    Failed,
}

/// Restarts one pipeline by name (the resume path).
pub(crate) type Restart =
    Arc<dyn Fn(String) -> BoxFuture<'static, Outcome> + Send + Sync>;

#[derive(Default)]
struct Entry {
    /// The source transaction the restarts count for.
    tx_id: String,
    /// Restarts done or pending for it.
    tries: usize,
    /// Bumped by `cancel`: a pending restart from an older generation does
    /// nothing.
    generation: u64,
    /// A restart is waiting.
    pending: bool,
}

#[derive(Default)]
pub(crate) struct AutoRestart {
    entries: parking_lot::Mutex<HashMap<String, Entry>>,
}

impl AutoRestart {
    /// The wait before restarting `pipeline` after it failed with `draft`,
    /// or `None` when it is not restarted: another reason, cause `fenced`,
    /// a restart already pending, or 3 restarts used for this transaction.
    /// A `split_transaction_failed` draft gets the attempts so far and, when
    /// no restart follows, operator action.
    pub(crate) fn delay_for(
        &self,
        pipeline: &str,
        draft: &mut IncidentDraft,
    ) -> Option<(Duration, u64)> {
        if draft.reason_code != ReasonCode::SplitTransactionFailed {
            return None;
        }
        let ev = &draft.evidence;
        let fenced = ev.text_of(EvidenceKey::ReasonClass) == Some("fenced");
        let tx_id = ev
            .text_of(EvidenceKey::TransactionId)
            .unwrap_or("")
            .to_string();
        let mut entries = self.entries.lock();
        let e = entries.entry(pipeline.to_string()).or_default();
        if e.tx_id != tx_id {
            e.tx_id = tx_id;
            e.tries = 0;
        }
        let was_pending = e.pending;
        let next = if fenced || was_pending {
            None
        } else {
            DELAYS.get(e.tries).copied()
        };
        if next.is_some() {
            e.tries += 1;
            e.pending = true;
        }
        draft.evidence.count(EvidenceKey::Attempts, e.tries as u64);
        if next.is_none() && !was_pending {
            draft.retryability = Retryability::OperatorAction;
        }
        next.map(|d| (d, e.generation))
    }

    /// The next wait after a restart of `pipeline` failed, if a try is left
    /// for its transaction.
    fn after_failed_restart(&self, pipeline: &str) -> Option<(Duration, u64)> {
        let mut entries = self.entries.lock();
        let e = entries.get_mut(pipeline)?;
        let delay = DELAYS.get(e.tries).copied()?;
        e.tries += 1;
        e.pending = true;
        Some((delay, e.generation))
    }

    /// Cancel a pending restart of `pipeline` (an operator acted).
    pub(crate) fn cancel(&self, pipeline: &str) {
        if let Some(e) = self.entries.lock().get_mut(pipeline) {
            e.generation += 1;
            e.pending = false;
        }
    }

    /// Whether the restart scheduled at `generation` still goes ahead; it
    /// is no longer pending either way.
    fn take(&self, pipeline: &str, generation: u64) -> bool {
        let mut entries = self.entries.lock();
        match entries.get_mut(pipeline) {
            Some(e) if e.pending && e.generation == generation => {
                e.pending = false;
                true
            }
            _ => false,
        }
    }

    /// Handle a failure of `pipeline` with `draft`: schedule a restart when
    /// [`Self::delay_for`] allows one. A failed restart uses the next try.
    pub(crate) fn on_failure(
        self: &Arc<Self>,
        pipeline: &str,
        draft: &mut IncidentDraft,
        restart: Restart,
    ) {
        let Some(mut next) = self.delay_for(pipeline, draft) else {
            if draft.reason_code == ReasonCode::SplitTransactionFailed {
                warn!(
                    pipeline,
                    "a split transaction failed: the pipeline stays failed \
                     (fenced, a restart pending, or 3 automatic restarts used)"
                );
            }
            return;
        };
        warn!(
            pipeline,
            delay_secs = next.0.as_secs(),
            "a split transaction failed: the pipeline restarts automatically"
        );
        let this = Arc::clone(self);
        let name = pipeline.to_string();
        tokio::spawn(async move {
            loop {
                let (delay, generation) = next;
                tokio::time::sleep(delay).await;
                if !this.take(&name, generation) {
                    return;
                }
                counter!(
                    "deltaforge_pipeline_auto_restarts_total",
                    "pipeline" => name.clone(),
                    "reason" => "split_transaction_failed",
                )
                .increment(1);
                match restart(name.clone()).await {
                    Outcome::Done | Outcome::Skipped => return,
                    Outcome::Failed => match this.after_failed_restart(&name) {
                        Some(n) => next = n,
                        None => {
                            warn!(
                                pipeline = %name,
                                "the automatic restart failed and no try is \
                                 left: the pipeline stays failed"
                            );
                            return;
                        }
                    },
                }
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use deltaforge_core::SinkError;
    use deltaforge_core::incident::EvidenceValue;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn draft(tx: &str, class: &str) -> IncidentDraft {
        match deltaforge_core::incident::split_transaction_failed(
            "k",
            tx,
            2,
            class,
            SinkError::Backpressure {
                details: "x".into(),
            },
        ) {
            SinkError::Incident { draft, .. } => *draft,
            other => panic!("{other:?}"),
        }
    }

    fn counting(
        outcome: Outcome,
    ) -> (Arc<AutoRestart>, Arc<AtomicUsize>, Restart) {
        let n = Arc::new(AtomicUsize::new(0));
        let c = Arc::clone(&n);
        let restart: Restart = Arc::new(move |_| {
            let c = Arc::clone(&c);
            Box::pin(async move {
                c.fetch_add(1, Ordering::SeqCst);
                outcome
            })
        });
        (Arc::new(AutoRestart::default()), n, restart)
    }

    /// Ends a pending restart without running it.
    fn finish(a: &AutoRestart, generation: u64) {
        assert!(a.take("p", generation));
    }

    fn attempts(d: &IncidentDraft) -> Option<&EvidenceValue> {
        d.evidence.get(EvidenceKey::Attempts)
    }

    #[test]
    fn delays_are_5_30_120_then_none() {
        let a = AutoRestart::default();
        for want in [5, 30, 120] {
            let (delay, g) =
                a.delay_for("p", &mut draft("tx-1", "timeout")).unwrap();
            assert_eq!(delay, Duration::from_secs(want));
            finish(&a, g);
        }
        assert!(a.delay_for("p", &mut draft("tx-1", "timeout")).is_none());
    }

    #[test]
    fn the_draft_carries_attempts_and_operator_action_at_the_end() {
        let a = AutoRestart::default();
        for want in 1..=3u64 {
            let mut d = draft("tx-1", "timeout");
            let (_, g) = a.delay_for("p", &mut d).unwrap();
            assert_eq!(
                attempts(&d),
                Some(&EvidenceValue::Count { value: want })
            );
            assert_eq!(d.retryability, Retryability::AutoRetry);
            finish(&a, g);
        }
        let mut d = draft("tx-1", "timeout");
        assert!(a.delay_for("p", &mut d).is_none());
        assert_eq!(d.retryability, Retryability::OperatorAction);
    }

    #[test]
    fn fenced_is_not_restarted() {
        let a = AutoRestart::default();
        let mut d = draft("tx-1", "fenced");
        assert!(a.delay_for("p", &mut d).is_none());
        assert_eq!(d.retryability, Retryability::OperatorAction);
    }

    #[test]
    fn other_reasons_are_not_restarted() {
        let a = AutoRestart::default();
        let mut d = draft("tx-1", "timeout");
        d.reason_code = ReasonCode::SinkAckUncertain;
        assert!(a.delay_for("p", &mut d).is_none());
    }

    #[test]
    fn another_tx_id_has_its_own_count() {
        let a = AutoRestart::default();
        for _ in 0..3 {
            let (_, g) =
                a.delay_for("p", &mut draft("tx-1", "delivery")).unwrap();
            finish(&a, g);
        }
        let (delay, _) =
            a.delay_for("p", &mut draft("tx-2", "delivery")).unwrap();
        assert_eq!(delay, Duration::from_secs(5));
    }

    /// Two exactly-once sinks failing the same split give one restart; the
    /// second draft keeps auto-retry (one is pending).
    #[test]
    fn a_second_failure_while_pending_is_one_restart() {
        let a = AutoRestart::default();
        assert!(a.delay_for("p", &mut draft("tx-1", "delivery")).is_some());
        let mut d = draft("tx-1", "abort");
        assert!(a.delay_for("p", &mut d).is_none());
        assert_eq!(d.retryability, Retryability::AutoRetry);
    }

    #[tokio::test(start_paused = true)]
    async fn a_split_failure_restarts_after_its_delay() {
        let (a, n, r) = counting(Outcome::Done);
        a.on_failure("p", &mut draft("tx-1", "timeout"), r);
        tokio::time::sleep(Duration::from_secs(4)).await;
        assert_eq!(n.load(Ordering::SeqCst), 0);
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(n.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_cancels_a_pending_restart() {
        let (a, n, r) = counting(Outcome::Done);
        a.on_failure("p", &mut draft("tx-1", "timeout"), r);
        tokio::time::sleep(Duration::from_secs(1)).await;
        a.cancel("p");
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert_eq!(n.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn the_fourth_failure_stays_failed() {
        let (a, n, r) = counting(Outcome::Done);
        for _ in 0..4 {
            a.on_failure("p", &mut draft("tx-1", "timeout"), Arc::clone(&r));
            tokio::time::sleep(Duration::from_secs(121)).await;
        }
        assert_eq!(n.load(Ordering::SeqCst), 3);
    }

    /// A resume that fails uses the next try, up to 3 in all.
    #[tokio::test(start_paused = true)]
    async fn a_failed_restart_uses_the_next_try() {
        let (a, n, r) = counting(Outcome::Failed);
        a.on_failure("p", &mut draft("tx-1", "timeout"), r);
        tokio::time::sleep(Duration::from_secs(5 + 30 + 120 + 10)).await;
        assert_eq!(n.load(Ordering::SeqCst), 3);
    }

    /// A restart whose runtime was replaced does nothing more.
    #[tokio::test(start_paused = true)]
    async fn a_skipped_restart_ends() {
        let (a, n, r) = counting(Outcome::Skipped);
        a.on_failure("p", &mut draft("tx-1", "timeout"), r);
        tokio::time::sleep(Duration::from_secs(200)).await;
        assert_eq!(n.load(Ordering::SeqCst), 1);
    }
}
