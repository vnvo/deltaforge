//! Delivery of prepared messages: by target, then by key lane; each lane's
//! calls one at a time and in order, lanes at the same time; a call that a
//! service accepts in part is sent again whole.

use std::collections::BTreeMap;
use std::hash::{Hash, Hasher};
use std::time::{Duration, Instant};

use deltaforge_core::{SinkError, SinkResult};
use futures::StreamExt;
use tokio_util::sync::CancellationToken;

/// One message, prepared for a service.
#[derive(Debug, Clone)]
pub struct CloudMessage {
    /// The event's position in the coordinator batch.
    pub index: usize,
    /// The queue, topic or stream.
    pub target: String,
    /// The order key: messages with one key go in order, one call at a time
    /// (FIFO: the message group; else the message key). `None`: no order.
    pub lane_key: Option<String>,
    /// The FIFO message group.
    pub group: Option<String>,
    /// The payload: UTF-8 text for SQS and SNS, raw bytes for Kinesis.
    pub body: Vec<u8>,
    pub attributes: Vec<(String, String)>,
    pub dedup_id: String,
    /// The Kinesis partition key (counted in the size).
    pub partition_key: Option<String>,
}

impl CloudMessage {
    /// The bytes a service counts: body, attributes and partition key.
    /// (Each attribute counts its name, its data type `String` and its
    /// value, as the services count them.)
    pub(crate) fn size(&self) -> usize {
        self.body.len()
            + self.partition_key.as_ref().map_or(0, String::len)
            + self
                .attributes
                .iter()
                .map(|(k, v)| k.len() + ATTRIBUTE_TYPE.len() + v.len())
                .sum::<usize>()
    }
}

/// The data type of every message attribute.
pub(crate) const ATTRIBUTE_TYPE: &str = "String";

/// A service's call limits and the sink's concurrency.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Limits {
    pub max_count: usize,
    pub max_bytes: usize,
    pub max_in_flight: usize,
    /// At most one message per order key in a call (Kinesis: `PutRecords`
    /// does not keep the order of records inside one call).
    pub one_per_key: bool,
}

/// What a call did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallOutcome {
    /// Every message accepted.
    All,
    /// The service refused these messages (indexes into the call).
    Some { refused: Vec<usize> },
}

/// Why a call failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallError {
    /// Throttling, a timeout, a server or connection error: send again.
    Retryable(String),
    /// Authentication, permission, a missing target, a malformed request.
    Fatal(String),
}

/// A service client: one call sends messages of one target.
#[async_trait::async_trait]
pub trait CloudClient: Send + Sync {
    async fn call(
        &self,
        target: &str,
        msgs: &[&CloudMessage],
    ) -> Result<CallOutcome, CallError>;
}

/// The longest wait between two sends of a call.
const MAX_BACKOFF: Duration = Duration::from_secs(5);

/// Deliver `msgs`: per target, in lanes by order key (at most
/// `max_in_flight` lanes at a time); each lane sends its messages in order,
/// in calls of at most `max_count` messages and `max_bytes`, one call at a
/// time. A call accepted in part, or failed with a retryable error, is sent
/// again whole until `timeout`.
pub(crate) async fn deliver<C: CloudClient>(
    client: &C,
    msgs: Vec<CloudMessage>,
    limits: &Limits,
    timeout: Duration,
    cancel: &CancellationToken,
    sink_id: &str,
) -> SinkResult<()> {
    let slots = limits.max_in_flight.max(1);
    let mut lanes: BTreeMap<(String, usize), Vec<CloudMessage>> =
        BTreeMap::new();
    for m in msgs {
        let slot = match &m.lane_key {
            Some(k) => {
                let mut h = std::collections::hash_map::DefaultHasher::new();
                k.hash(&mut h);
                (h.finish() % slots as u64) as usize
            }
            None => m.index % slots,
        };
        lanes.entry((m.target.clone(), slot)).or_default().push(m);
    }
    let deadline = Instant::now() + timeout;
    let mut results = futures::stream::iter(lanes.into_iter().map(
        |((target, _), lane)| async move {
            for chunk in chunks(&lane, limits) {
                send_chunk(client, &target, chunk, deadline, cancel, sink_id)
                    .await?;
            }
            Ok::<(), SinkError>(())
        },
    ))
    .buffer_unordered(slots);
    let mut first = None;
    while let Some(r) = results.next().await {
        if let Err(e) = r
            && first.is_none()
        {
            first = Some(e);
        }
    }
    first.map_or(Ok(()), Err)
}

/// Consecutive runs of `lane` within the call limits (a message larger
/// than `max_bytes` is a call of its own). With `one_per_key`, a message
/// whose order key is already in the run starts a new run.
fn chunks<'a>(
    lane: &'a [CloudMessage],
    limits: &Limits,
) -> Vec<Vec<&'a CloudMessage>> {
    let mut out: Vec<Vec<&CloudMessage>> = Vec::new();
    let mut bytes = 0;
    for m in lane {
        let size = m.size();
        let fits = out.last().is_some_and(|c| {
            c.len() < limits.max_count.max(1)
                && bytes + size <= limits.max_bytes
                && !(limits.one_per_key
                    && m.lane_key.is_some()
                    && c.iter().any(|o| o.lane_key == m.lane_key))
        });
        if fits {
            bytes += size;
            out.last_mut().expect("a chunk").push(m);
        } else {
            bytes = size;
            out.push(vec![m]);
        }
    }
    out
}

/// A FIFO group (in `chunk`) whose later message was accepted after an
/// earlier one was refused (`refused`: indexes into the chunk).
fn out_of_order(chunk: &[&CloudMessage], refused: &[usize]) -> Option<String> {
    let mut first_refused: BTreeMap<&str, usize> = BTreeMap::new();
    for &i in refused {
        if let Some(g) = chunk.get(i).and_then(|m| m.group.as_deref()) {
            first_refused
                .entry(g)
                .and_modify(|p| *p = (*p).min(i))
                .or_insert(i);
        }
    }
    chunk.iter().enumerate().find_map(|(j, m)| {
        let g = m.group.as_deref()?;
        let after = first_refused.get(g).is_some_and(|&i| j > i);
        (after && !refused.contains(&j)).then(|| g.to_string())
    })
}

async fn send_chunk<C: CloudClient>(
    client: &C,
    target: &str,
    chunk: Vec<&CloudMessage>,
    deadline: Instant,
    cancel: &CancellationToken,
    sink_id: &str,
) -> SinkResult<()> {
    let mut backoff = Duration::from_millis(100);
    loop {
        if cancel.is_cancelled() {
            return Err(SinkError::Other(anyhow::anyhow!(
                "sink {sink_id}: cancelled"
            )));
        }
        // Each call gets only the time left: `send_timeout_secs` is a hard
        // deadline, also for a call that hangs.
        let left = deadline.saturating_duration_since(Instant::now());
        let called = tokio::select! {
            r = tokio::time::timeout(left, client.call(target, &chunk)) => r,
            () = cancel.cancelled() => {
                return Err(SinkError::Other(anyhow::anyhow!(
                    "sink {sink_id}: cancelled"
                )));
            }
        };
        let Ok(called) = called else {
            return Err(SinkError::Backpressure {
                details: format!(
                    "sink {sink_id} target {target}: not delivered in time: a call \
                     did not finish before the send timeout"
                )
                .into(),
            });
        };
        let why = match called {
            Ok(CallOutcome::All) => return Ok(()),
            Ok(CallOutcome::Some { refused }) => {
                if let Some(group) = out_of_order(&chunk, &refused) {
                    return Err(SinkError::Fatal {
                        details: format!(
                            "sink {sink_id} target {target}: FIFO order broken: the service \
                             accepted a later message of group {group} after it refused an \
                             earlier one, so the queue holds them out of order"
                        )
                        .into(),
                    });
                }
                format!(
                    "{} of {} messages refused; the call is sent again whole",
                    refused.len(),
                    chunk.len()
                )
            }
            Err(CallError::Retryable(e)) => e,
            Err(CallError::Fatal(e)) => {
                return Err(SinkError::Fatal {
                    details: format!("sink {sink_id} target {target}: {e}")
                        .into(),
                });
            }
        };
        if Instant::now() + backoff > deadline {
            return Err(SinkError::Backpressure {
                details: format!(
                    "sink {sink_id} target {target}: not delivered in time: {why}"
                )
                .into(),
            });
        }
        tracing::warn!(sink = %sink_id, target = %target, reason = %why, "cloud sink call sent again");
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn msg(index: usize, key: &str, bytes: usize) -> CloudMessage {
        CloudMessage {
            index,
            target: "q".into(),
            lane_key: Some(key.into()),
            group: None,
            body: "x".repeat(bytes).into_bytes(),
            attributes: vec![],
            dedup_id: format!("d{index}"),
            partition_key: None,
        }
    }

    /// Records calls; refuses entry 1 of the call number in `refuse_call`.
    #[derive(Default)]
    struct Fake {
        calls: Mutex<Vec<Vec<usize>>>,
        in_flight: Mutex<HashMap<String, usize>>,
        max_seen: AtomicUsize,
        refuse_call: Option<usize>,
        fatal: bool,
        retry_forever: bool,
        delay_ms: u64,
        /// Refuse the first message of every call (of more than one).
        refuse_first: bool,
    }

    #[async_trait::async_trait]
    impl CloudClient for Fake {
        async fn call(
            &self,
            _target: &str,
            msgs: &[&CloudMessage],
        ) -> Result<CallOutcome, CallError> {
            let key = msgs[0].lane_key.clone().unwrap_or_default();
            {
                let mut f = self.in_flight.lock().unwrap();
                let n = f.entry(key.clone()).or_default();
                *n += 1;
                self.max_seen.fetch_max(*n, Ordering::SeqCst);
            }
            tokio::time::sleep(Duration::from_millis(self.delay_ms)).await;
            let n = {
                let mut c = self.calls.lock().unwrap();
                c.push(msgs.iter().map(|m| m.index).collect());
                c.len() - 1
            };
            *self.in_flight.lock().unwrap().get_mut(&key).unwrap() -= 1;
            if self.fatal {
                return Err(CallError::Fatal("denied".into()));
            }
            if self.retry_forever {
                return Err(CallError::Retryable("throttled".into()));
            }
            if self.refuse_first && msgs.len() > 1 {
                return Ok(CallOutcome::Some { refused: vec![0] });
            }
            if Some(n) == self.refuse_call && msgs.len() > 1 {
                return Ok(CallOutcome::Some { refused: vec![1] });
            }
            Ok(CallOutcome::All)
        }
    }

    fn limits(
        max_count: usize,
        max_bytes: usize,
        max_in_flight: usize,
    ) -> Limits {
        Limits {
            max_count,
            max_bytes,
            max_in_flight,
            one_per_key: false,
        }
    }

    async fn run(
        fake: &Fake,
        msgs: Vec<CloudMessage>,
        l: Limits,
        ms: u64,
    ) -> SinkResult<()> {
        deliver(
            fake,
            msgs,
            &l,
            Duration::from_millis(ms),
            &CancellationToken::new(),
            "s",
        )
        .await
    }

    #[test]
    fn one_per_key_chunks_never_hold_a_key_twice() {
        let keys = ["a", "a", "b", "a", "c", "b"];
        let lane: Vec<_> =
            keys.iter().enumerate().map(|(i, k)| msg(i, k, 1)).collect();
        let mut l = limits(500, 1 << 20, 1);
        l.one_per_key = true;
        let c: Vec<Vec<usize>> = chunks(&lane, &l)
            .iter()
            .map(|c| c.iter().map(|m| m.index).collect())
            .collect();
        assert_eq!(c, vec![vec![0], vec![1, 2], vec![3, 4, 5]]);
        // Without the rule, one chunk.
        l.one_per_key = false;
        assert_eq!(chunks(&lane, &l).len(), 1);
    }

    #[test]
    fn size_counts_the_partition_key() {
        let mut m = msg(0, "k", 10);
        m.partition_key = Some("abc".into());
        assert_eq!(m.size(), 13);
    }

    #[tokio::test]
    async fn a_hung_call_ends_at_the_send_timeout() {
        let fake = Fake {
            delay_ms: 5_000,
            ..Default::default()
        };
        let started = Instant::now();
        let e = run(&fake, vec![msg(0, "k", 1)], limits(10, 1000, 1), 200)
            .await
            .unwrap_err();
        assert!(matches!(e, SinkError::Backpressure { .. }), "{e}");
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "{:?}",
            started.elapsed()
        );
    }

    #[test]
    fn size_counts_the_attribute_type() {
        let mut m = msg(0, "k", 10);
        m.attributes =
            vec![("ab".into(), "cde".into()), ("f".into(), "g".into())];
        // body 10, names and values 7, data type "String" twice.
        assert_eq!(m.size(), 10 + 7 + 12);
    }

    #[tokio::test]
    async fn a_later_message_of_a_group_accepted_after_a_refusal_stops() {
        // FIFO: entry 0 of group g refused, entry 1 of g accepted: the queue
        // holds them out of order, so the sink stops.
        let fake = Fake {
            refuse_first: true,
            ..Default::default()
        };
        let mut a = msg(0, "g", 1);
        let mut b = msg(1, "g", 1);
        a.group = Some("g".into());
        b.group = Some("g".into());
        let e = run(&fake, vec![a, b], limits(10, 1000, 1), 5_000)
            .await
            .unwrap_err();
        assert!(matches!(e, SinkError::Fatal { .. }), "{e}");
        assert!(e.to_string().contains("order"), "{e}");
    }

    #[tokio::test]
    async fn a_partial_failure_resends_the_whole_call() {
        let fake = Fake {
            refuse_call: Some(0),
            ..Default::default()
        };
        let msgs = (0..3).map(|i| msg(i, "k", 1)).collect();
        run(&fake, msgs, limits(10, 1000, 4), 5_000).await.unwrap();
        let calls = fake.calls.lock().unwrap().clone();
        assert_eq!(calls, vec![vec![0, 1, 2], vec![0, 1, 2]]);
    }

    #[tokio::test]
    async fn a_key_never_has_two_calls_in_flight() {
        let fake = Fake {
            refuse_call: Some(2),
            delay_ms: 5,
            ..Default::default()
        };
        let keys = ["a", "b", "c", "d"];
        let msgs: Vec<_> = (0..40).map(|i| msg(i, keys[i % 4], 1)).collect();
        run(&fake, msgs, limits(3, 1000, 4), 10_000).await.unwrap();
        assert_eq!(fake.max_seen.load(Ordering::SeqCst), 1);
        // Per key, the first delivery of each message is in input order.
        let calls = fake.calls.lock().unwrap().clone();
        for k in 0..4 {
            let mut seen = Vec::new();
            for c in &calls {
                for i in c {
                    if i % 4 == k && !seen.contains(i) {
                        seen.push(*i);
                    }
                }
            }
            let want: Vec<usize> = (0..40).filter(|i| i % 4 == k).collect();
            assert_eq!(seen, want, "key {k}");
        }
    }

    #[tokio::test]
    async fn chunks_respect_count_and_bytes() {
        let fake = Fake::default();
        let msgs = (0..5).map(|i| msg(i, "k", 40)).collect();
        run(&fake, msgs, limits(10, 100, 1), 5_000).await.unwrap();
        let calls = fake.calls.lock().unwrap().clone();
        assert_eq!(calls, vec![vec![0, 1], vec![2, 3], vec![4]]);
    }

    #[tokio::test]
    async fn fatal_stops_and_retryable_times_out() {
        let fake = Fake {
            fatal: true,
            ..Default::default()
        };
        let e = run(&fake, vec![msg(0, "k", 1)], limits(10, 100, 1), 5_000)
            .await
            .unwrap_err();
        assert!(matches!(e, SinkError::Fatal { .. }), "{e}");
        let fake = Fake {
            retry_forever: true,
            ..Default::default()
        };
        let e = run(&fake, vec![msg(0, "k", 1)], limits(10, 100, 1), 300)
            .await
            .unwrap_err();
        assert!(matches!(e, SinkError::Backpressure { .. }), "{e}");
    }
}
