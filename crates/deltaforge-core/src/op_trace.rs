//! Long operations recorded for trace export: snapshot tables and their
//! chunks, schema loads on a cache miss, catalog activation windows and
//! replay runs.
//!
//! An operation is kept in memory while it runs and handed, when it ends,
//! to the sink the trace exporter installs ([`install`]), which decides
//! whether it is exported (failed and slow ones always, the rest sampled):
//! a snapshot of a million tables must not queue a million traces. Spans
//! carry explicit timestamps, so deciding at the end loses nothing. With
//! no sink installed (trace export off) an [`LongOp`] is empty and every call
//! on it is a no-op after one atomic load.
//!
//! An operation keeps at most [`MAX_CHILDREN`] child spans (the slowest);
//! the count of all of them goes with it.

use std::fmt::Display;
use std::sync::{Arc, OnceLock};
use std::time::SystemTime;

use parking_lot::Mutex;

/// One table of a snapshot (point-in-time or online), from its first read
/// to its last chunk.
pub const SNAPSHOT_TABLE: &str = "snapshot.table";
/// One chunk of a snapshot table: its read and its publication.
pub const SNAPSHOT_CHUNK: &str = "snapshot.chunk";
/// A schema read from the source catalog (a cache miss) and registered.
pub const SCHEMA_LOAD: &str = "schema.load";
/// A catalog activation window: newly seen tables captured and admitted
/// together.
pub const CATALOG_ACTIVATION: &str = "catalog.activation";
/// A replay job run: the requested range, then the catch-up.
pub const REPLAY_RANGE: &str = "replay.range";

/// The most child spans one operation keeps (the slowest).
pub const MAX_CHILDREN: usize = 64;

/// An attribute value.
#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Int(i64),
    Str(String),
    Bool(bool),
}

impl From<i64> for Value {
    fn from(v: i64) -> Self {
        Self::Int(v)
    }
}

impl From<u64> for Value {
    fn from(v: u64) -> Self {
        Self::Int(i64::try_from(v).unwrap_or(i64::MAX))
    }
}

impl From<usize> for Value {
    fn from(v: usize) -> Self {
        Self::Int(i64::try_from(v).unwrap_or(i64::MAX))
    }
}

impl From<u32> for Value {
    fn from(v: u32) -> Self {
        Self::Int(i64::from(v))
    }
}

impl From<bool> for Value {
    fn from(v: bool) -> Self {
        Self::Bool(v)
    }
}

impl From<&str> for Value {
    fn from(v: &str) -> Self {
        Self::Str(v.to_string())
    }
}

impl From<String> for Value {
    fn from(v: String) -> Self {
        Self::Str(v)
    }
}

/// Attributes of a span.
pub type Attrs = Vec<(&'static str, Value)>;

/// One recorded span.
#[derive(Clone, Debug, PartialEq)]
pub struct Span {
    pub name: &'static str,
    pub start: SystemTime,
    pub end: SystemTime,
    pub attrs: Attrs,
    /// Set when it failed.
    pub error: Option<String>,
}

impl Span {
    fn took(&self) -> std::time::Duration {
        self.end.duration_since(self.start).unwrap_or_default()
    }
}

/// An ended operation, as handed to the sink.
#[derive(Clone, Debug, PartialEq)]
pub struct Finished {
    pub root: Span,
    /// Its kept children, in start order.
    pub children: Vec<Span>,
    /// How many children it had (kept or not).
    pub children_total: u64,
    /// Exported whatever its outcome or duration ([`LongOp::always`]).
    pub always: bool,
}

type Sink = Box<dyn Fn(Finished) + Send + Sync>;

static SINK: OnceLock<Sink> = OnceLock::new();

/// Hand every ended operation to `sink` from now on; `false` when a sink
/// is installed already (it stays).
pub fn install(sink: impl Fn(Finished) + Send + Sync + 'static) -> bool {
    SINK.set(Box::new(sink)).is_ok()
}

/// One operation being recorded, or nothing (trace export off). Clones
/// share it, so parallel readers of one table record into one operation.
/// It is handed to the sink when [`LongOp::end`] is first called; dropped
/// without it, nothing is exported.
#[derive(Clone, Debug, Default)]
pub struct LongOp(Option<Arc<Live>>);

#[derive(Debug)]
struct Live {
    name: &'static str,
    start: SystemTime,
    always: bool,
    /// `None` once ended.
    state: Mutex<Option<State>>,
}

#[derive(Debug, Default)]
struct State {
    attrs: Attrs,
    children: Vec<Span>,
    total: u64,
}

impl LongOp {
    /// Start recording an operation named `name` now (sampled at its end).
    pub fn start(name: &'static str) -> Self {
        Self::begin(name, false)
    }

    /// Start recording an operation exported whatever its outcome.
    pub fn always(name: &'static str) -> Self {
        Self::begin(name, true)
    }

    fn begin(name: &'static str, always: bool) -> Self {
        if SINK.get().is_none() {
            return Self(None);
        }
        Self(Some(Arc::new(Live {
            name,
            start: SystemTime::now(),
            always,
            state: Mutex::new(Some(State::default())),
        })))
    }

    /// Whether it is recorded (attributes are worth computing).
    pub fn is_on(&self) -> bool {
        self.0.is_some()
    }

    /// Set an attribute (a later value for the same key replaces it).
    pub fn attr(&self, key: &'static str, value: impl Into<Value>) {
        if let Some(live) = &self.0
            && let Some(state) = live.state.lock().as_mut()
        {
            let value = value.into();
            match state.attrs.iter_mut().find(|(k, _)| *k == key) {
                Some(slot) => slot.1 = value,
                None => state.attrs.push((key, value)),
            }
        }
    }

    /// The current time when recorded (a child's start); `None` otherwise.
    pub fn now(&self) -> Option<SystemTime> {
        self.0.as_ref().map(|_| SystemTime::now())
    }

    /// Record a child named `name` from `start` (from [`LongOp::now`]) to now,
    /// with `attrs` (only evaluated when recorded).
    pub fn child(
        &self,
        name: &'static str,
        start: Option<SystemTime>,
        attrs: impl FnOnce() -> Attrs,
    ) {
        if let (Some(_), Some(start)) = (&self.0, start) {
            self.record(Span {
                name,
                start,
                end: SystemTime::now(),
                attrs: attrs(),
                error: None,
            });
        }
    }

    /// Record a child span as it is.
    pub fn record(&self, span: Span) {
        let Some(live) = &self.0 else { return };
        let mut guard = live.state.lock();
        let Some(state) = guard.as_mut() else { return };
        state.total += 1;
        if state.children.len() < MAX_CHILDREN {
            state.children.push(span);
            return;
        }
        // Full: keep the slowest.
        let (i, fastest) = state
            .children
            .iter()
            .enumerate()
            .min_by_key(|(_, c)| c.took())
            .expect("full");
        if span.took() > fastest.took() {
            state.children[i] = span;
        }
    }

    /// End it with `result`: hand it to the sink (the first call only).
    pub fn end<T, E: Display>(&self, result: &Result<T, E>) {
        self.finish(result.as_ref().err().map(|e| format!("{e:#}")));
    }

    /// End it, successful.
    pub fn end_ok(&self) {
        self.finish(None);
    }

    /// End it, failed with `error`.
    pub fn end_err(&self, error: impl Display) {
        self.finish(Some(format!("{error:#}")));
    }

    fn finish(&self, error: Option<String>) {
        let Some(live) = &self.0 else { return };
        let Some(state) = live.state.lock().take() else {
            return;
        };
        let Some(sink) = SINK.get() else { return };
        let mut children = state.children;
        children.sort_by_key(|c| c.start);
        sink(Finished {
            root: Span {
                name: live.name,
                start: live.start,
                end: SystemTime::now(),
                attrs: state.attrs,
                error,
            },
            children,
            children_total: state.total,
            always: live.always,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    static SEEN: Mutex<Vec<Finished>> = Mutex::new(Vec::new());

    /// Install the recording sink (once per process) and return the ended
    /// operations whose `deltaforge.test` attribute is `tag`.
    fn finished(tag: &str) -> Vec<Finished> {
        let _ = install(|f| SEEN.lock().push(f));
        SEEN.lock()
            .iter()
            .filter(|f| {
                f.root
                    .attrs
                    .contains(&("deltaforge.test", Value::from(tag)))
            })
            .cloned()
            .collect()
    }

    fn op(tag: &str) -> LongOp {
        let _ = finished(tag);
        let op = LongOp::start(SNAPSHOT_TABLE);
        op.attr("deltaforge.test", tag);
        op
    }

    #[test]
    fn an_ended_operation_is_handed_over_once_with_its_children() {
        let op = op("once");
        op.attr("deltaforge.rows", 1u64);
        op.attr("deltaforge.rows", 7u64);
        let parallel = op.clone();
        let t = op.now();
        parallel.child(SNAPSHOT_CHUNK, t, || {
            vec![("deltaforge.rows", 7u64.into())]
        });
        op.end(&Err::<(), _>(anyhow::anyhow!("read").context("chunk 3")));
        op.end_ok();
        op.child(SNAPSHOT_CHUNK, op.now(), Vec::new);

        let f = finished("once");
        assert_eq!(f.len(), 1);
        let f = &f[0];
        assert_eq!(f.root.name, SNAPSHOT_TABLE);
        assert_eq!(f.root.error.as_deref(), Some("chunk 3: read"));
        assert!(f.root.attrs.contains(&("deltaforge.rows", Value::Int(7))));
        assert_eq!(f.root.attrs.len(), 2, "a key set twice is kept once");
        assert_eq!(f.children_total, 1);
        assert_eq!(f.children[0].name, SNAPSHOT_CHUNK);
        assert!(f.children[0].start >= f.root.start);
        assert!(f.children[0].end <= f.root.end);
        assert!(!f.always);
    }

    #[test]
    fn a_dropped_operation_is_not_handed_over() {
        drop(op("dropped"));
        assert!(finished("dropped").is_empty());
    }

    #[test]
    fn the_slowest_children_are_kept_in_start_order() {
        let op = op("slowest");
        let base = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000);
        let n = MAX_CHILDREN as u64 + 10;
        // Child i starts at i s and takes i ms: the first 10 are the
        // fastest.
        for i in (0..n).rev() {
            let start = base + Duration::from_secs(i);
            op.record(Span {
                name: SNAPSHOT_CHUNK,
                start,
                end: start + Duration::from_millis(i),
                attrs: vec![("i", i.into())],
                error: None,
            });
        }
        op.end_ok();
        let f = &finished("slowest")[0];
        assert_eq!(f.children_total, n);
        let kept: Vec<_> =
            f.children.iter().map(|c| c.attrs[0].1.clone()).collect();
        let want: Vec<_> = (10..n).map(Value::from).collect();
        assert_eq!(kept, want);
    }
}
