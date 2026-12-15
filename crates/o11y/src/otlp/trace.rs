//! OTLP trace export through the OpenTelemetry SDK (off by default).
//!
//! Only deliberate spans are exported: the pipeline creates them through
//! [`Trace`], straight on the SDK tracer, never from `tracing` spans, so no
//! log span, dependency span or per-event span reaches the exporter. When
//! export is off a [`Trace`] is empty and every call on it is a no-op after
//! one atomic load.
//!
//! Sampling: a delivered batch is one trace (`pipeline.batch`), sampled at
//! a ratio (default [`DEFAULT_BATCH_RATIO`]); every other root (long
//! operations) is always sampled; children follow their root. Finished
//! spans wait in a bounded queue for the batch exporter: a full queue drops
//! the span (counted in `deltaforge_otlp_spans_dropped_total`), never
//! blocking a pipeline.
//!
//! Long operations ([`deltaforge_core::op_trace`]) are decided when they
//! end ([`keep`]): failed and slow ones (`DELTAFORGE_TRACE_SLOW_MS`,
//! default [`DEFAULT_SLOW`]) always, the rest at the batch-trace ratio.

use std::fmt::Display;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime};

use deltaforge_core::op_trace;
use opentelemetry::trace::{
    Link, Span as _, SpanKind, Status, TraceContextExt as _, TraceId,
    Tracer as _, TracerProvider as _,
};
use opentelemetry::{Context, InstrumentationScope, KeyValue, Value};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::trace::{
    BatchConfigBuilder, BatchSpanProcessor, Sampler, SamplingDecision,
    SamplingResult, SdkTracer, SdkTracerProvider, ShouldSample, SpanData,
    SpanExporter, SpanProcessor,
};

/// The root span of one delivered batch: the only ratio-sampled root.
pub const BATCH: &str = "pipeline.batch";

/// The batch-trace sampling ratio when `OTEL_TRACES_SAMPLER` is unset.
pub const DEFAULT_BATCH_RATIO: f64 = 0.01;

/// The span queue length when `OTEL_BSP_MAX_QUEUE_SIZE` is unset.
pub const DEFAULT_QUEUE: usize = 2048;

/// A long operation at least this slow is always exported, when
/// `DELTAFORGE_TRACE_SLOW_MS` is unset.
pub const DEFAULT_SLOW: Duration = Duration::from_secs(1);

static TRACER: OnceLock<SdkTracer> = OnceLock::new();
static PROVIDER: OnceLock<SdkTracerProvider> = OnceLock::new();

/// The batch-trace sampling ratio from `OTEL_TRACES_SAMPLER` and
/// `OTEL_TRACES_SAMPLER_ARG`; `None` turns traces off (`always_off`).
/// The ratio applies to batch traces only: other roots are always sampled.
pub fn batch_ratio(
    env: impl Fn(&str) -> Option<String>,
) -> Result<Option<f64>, String> {
    let get = |k: &str| env(k).filter(|v| !v.trim().is_empty());
    let Some(sampler) = get("OTEL_TRACES_SAMPLER") else {
        return Ok(Some(DEFAULT_BATCH_RATIO));
    };
    match sampler.trim() {
        "always_on" | "parentbased_always_on" => Ok(Some(1.0)),
        "always_off" | "parentbased_always_off" => Ok(None),
        "traceidratio" | "parentbased_traceidratio" => {
            match get("OTEL_TRACES_SAMPLER_ARG") {
                // The specification's default argument.
                None => Ok(Some(1.0)),
                Some(arg) => match arg.trim().parse::<f64>() {
                    Ok(r) if (0.0..=1.0).contains(&r) => Ok(Some(r)),
                    _ => Err(format!(
                        "OTEL_TRACES_SAMPLER_ARG: {arg:?} is not a ratio \
                         between 0 and 1"
                    )),
                },
            }
        }
        s => Err(format!(
            "OTEL_TRACES_SAMPLER {s:?} is not supported; use always_on, \
             always_off, traceidratio or their parentbased_ forms"
        )),
    }
}

/// The span queue length (`OTEL_BSP_MAX_QUEUE_SIZE`).
pub fn queue_len(
    env: impl Fn(&str) -> Option<String>,
) -> Result<usize, String> {
    match env("OTEL_BSP_MAX_QUEUE_SIZE").filter(|v| !v.trim().is_empty()) {
        None => Ok(DEFAULT_QUEUE),
        Some(v) => match v.trim().parse::<usize>() {
            Ok(n) if n > 0 => Ok(n),
            _ => Err(format!(
                "OTEL_BSP_MAX_QUEUE_SIZE: {v:?} is not a positive number"
            )),
        },
    }
}

/// The long-operation threshold (`DELTAFORGE_TRACE_SLOW_MS`): a long
/// operation (snapshot table, schema load, activation window) at least
/// this slow is always exported.
pub fn slow_threshold(
    env: impl Fn(&str) -> Option<String>,
) -> Result<Duration, String> {
    match env("DELTAFORGE_TRACE_SLOW_MS").filter(|v| !v.trim().is_empty()) {
        None => Ok(DEFAULT_SLOW),
        Some(v) => {
            v.trim()
                .parse::<u64>()
                .map(Duration::from_millis)
                .map_err(|_| {
                    format!(
                        "DELTAFORGE_TRACE_SLOW_MS: {v:?} is not a number of \
                     milliseconds"
                    )
                })
        }
    }
}

/// Which ended long operations are exported.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct OpPolicy {
    /// The share of the rest exported (the batch-trace ratio).
    pub ratio: f64,
    /// At least this slow: always exported.
    pub slow: Duration,
}

/// Whether the ended operation `f` is exported, `roll` being a uniform
/// draw in `[0, 1)`: one exported whatever its outcome, a failed one and
/// a slow one always; the rest at the ratio.
pub fn keep(f: &op_trace::Finished, policy: OpPolicy, roll: f64) -> bool {
    f.always
        || f.root.error.is_some()
        || f.root.end.duration_since(f.root.start).unwrap_or_default()
            >= policy.slow
        || roll < policy.ratio
}

fn value(v: op_trace::Value) -> Value {
    match v {
        op_trace::Value::Int(i) => i.into(),
        op_trace::Value::Str(s) => s.into(),
        op_trace::Value::Bool(b) => b.into(),
    }
}

fn span_on(parent: &Trace, s: op_trace::Span) {
    let t = parent.child(s.name, || s.start);
    for (k, v) in s.attrs {
        t.attr(k, value(v));
    }
    if let Some(e) = s.error {
        t.error(e);
    }
    t.end_at(s.end);
}

/// Export the ended operation `f` on `tracer`: a root span and its kept
/// children, at their recorded times.
pub fn emit(tracer: &SdkTracer, f: op_trace::Finished) {
    let root = Trace::root_on(tracer, f.root.name, f.root.start);
    for (k, v) in f.root.attrs {
        root.attr(k, value(v));
    }
    if f.children_total > f.children.len() as u64 {
        root.attr("deltaforge.children", f.children_total as i64);
        root.attr("deltaforge.children_exported", f.children.len() as i64);
    }
    if let Some(e) = f.root.error {
        root.error(e);
    }
    for c in f.children {
        span_on(&root, c);
    }
    root.end_at(f.root.end);
}

/// Roots: batch traces at the ratio, everything else always. (Wrapped in
/// a parent-based sampler, so children follow their root.)
#[derive(Clone, Debug)]
struct RootSampler {
    batch: Sampler,
}

impl ShouldSample for RootSampler {
    fn should_sample(
        &self,
        parent_context: Option<&Context>,
        trace_id: TraceId,
        name: &str,
        span_kind: &SpanKind,
        attributes: &[KeyValue],
        links: &[Link],
    ) -> SamplingResult {
        if name == BATCH {
            return self.batch.should_sample(
                parent_context,
                trace_id,
                name,
                span_kind,
                attributes,
                links,
            );
        }
        SamplingResult {
            decision: SamplingDecision::RecordAndSample,
            attributes: Vec::new(),
            trace_state: Default::default(),
        }
    }
}

/// The sampler for a batch-trace `ratio`.
pub fn sampler(ratio: f64) -> Sampler {
    Sampler::ParentBased(Box::new(RootSampler {
        batch: Sampler::TraceIdRatioBased(ratio),
    }))
}

/// Spans queued or being exported, shared by [`Bounded`] and the exporter
/// wrapper that releases them.
#[derive(Debug, Default)]
pub struct Pending(AtomicUsize);

impl Pending {
    /// Release `n` spans after their export attempt.
    pub fn release(&self, n: usize) {
        self.0.fetch_sub(n, Ordering::AcqRel);
    }
}

/// A span processor that admits at most `cap` spans into the batch
/// processor (queued plus being exported) and counts the rest as dropped.
/// The batch processor's own queue is `cap` long and holds a subset of
/// those spans, so it never drops one uncounted.
#[derive(Debug)]
pub struct Bounded {
    inner: BatchSpanProcessor,
    pending: Arc<Pending>,
    cap: usize,
}

impl Bounded {
    pub fn new(
        inner: BatchSpanProcessor,
        pending: Arc<Pending>,
        cap: usize,
    ) -> Self {
        Self {
            inner,
            pending,
            cap,
        }
    }
}

impl SpanProcessor for Bounded {
    fn on_start(
        &self,
        span: &mut opentelemetry_sdk::trace::Span,
        cx: &Context,
    ) {
        self.inner.on_start(span, cx);
    }

    fn on_end(&self, span: SpanData) {
        let admitted = self
            .pending
            .0
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                (n < self.cap).then_some(n + 1)
            })
            .is_ok();
        if admitted {
            self.inner.on_end(span);
        } else {
            metrics::counter!("deltaforge_otlp_spans_dropped_total")
                .increment(1);
        }
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.inner.force_flush()
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        self.inner.shutdown_with_timeout(timeout)
    }

    fn set_resource(&mut self, resource: &Resource) {
        self.inner.set_resource(resource);
    }
}

/// A tracer provider exporting through `exporter` (which must release
/// each exported batch from `pending`), sampling batch traces at `ratio`.
pub fn provider<E: SpanExporter + 'static>(
    exporter: E,
    pending: Arc<Pending>,
    ratio: f64,
    queue: usize,
    delay: Duration,
    resource: &[(String, String)],
) -> SdkTracerProvider {
    let batch = BatchSpanProcessor::builder(exporter)
        .with_batch_config(
            BatchConfigBuilder::default()
                .with_max_queue_size(queue)
                .with_max_export_batch_size(queue.min(512))
                .with_scheduled_delay(delay)
                .build(),
        )
        .build();
    SdkTracerProvider::builder()
        .with_resource(
            Resource::builder_empty()
                .with_attributes(
                    resource
                        .iter()
                        .map(|(k, v)| KeyValue::new(k.clone(), v.clone())),
                )
                .build(),
        )
        .with_sampler(sampler(ratio))
        .with_span_processor(Bounded::new(batch, pending, queue))
        .build()
}

/// The tracer of `provider`, scoped `deltaforge` at `version`.
pub fn tracer(provider: &SdkTracerProvider, version: &str) -> SdkTracer {
    provider.tracer_with_scope(
        InstrumentationScope::builder(super::SCOPE)
            .with_version(version.to_string())
            .build(),
    )
}

/// Make `provider` the process tracer: [`Trace`] exports through it from
/// now on, and so do the long operations `policy` keeps.
pub fn install(
    provider: SdkTracerProvider,
    version: &str,
    policy: OpPolicy,
) -> Result<(), String> {
    let t = tracer(&provider, version);
    PROVIDER
        .set(provider)
        .map_err(|_| "OTLP trace export is already installed".to_string())?;
    let _ = TRACER.set(t);
    op_trace::install(move |f| {
        if keep(&f, policy, rand::random::<f64>())
            && let Some(t) = TRACER.get()
        {
            emit(t, f);
        }
    });
    Ok(())
}

/// Export the queued spans and stop (on shutdown); a no-op when off.
pub fn shutdown() {
    if let Some(p) = PROVIDER.get()
        && let Err(e) = p.shutdown()
    {
        tracing::warn!(error = %e, "OTLP trace export shutdown failed");
    }
}

/// One exported span and its trace context, or nothing (export off, or
/// the trace not sampled). Ends when [`Trace::end`] is called or the last
/// clone is dropped.
#[derive(Clone, Debug, Default)]
pub struct Trace(Option<Arc<Live>>);

#[derive(Debug)]
struct Live {
    tracer: SdkTracer,
    cx: Context,
}

impl Trace {
    /// A new root span named `name` started at `start` (only evaluated
    /// when traces are exported), on the process tracer.
    pub fn root(
        name: &'static str,
        start: impl FnOnce() -> SystemTime,
    ) -> Self {
        match TRACER.get() {
            Some(t) => Self::root_on(t, name, start()),
            None => Self(None),
        }
    }

    /// A new root span on `tracer`.
    pub fn root_on(
        tracer: &SdkTracer,
        name: &'static str,
        start: SystemTime,
    ) -> Self {
        Self::start(tracer, name, start, &Context::new())
    }

    fn start(
        tracer: &SdkTracer,
        name: &'static str,
        start: SystemTime,
        parent: &Context,
    ) -> Self {
        let span = tracer
            .span_builder(name)
            .with_start_time(start)
            .start_with_context(tracer, parent);
        if !span.is_recording() {
            return Self(None);
        }
        Self(Some(Arc::new(Live {
            tracer: tracer.clone(),
            cx: Context::new().with_span(span),
        })))
    }

    /// A child span of this one named `name` started at `start` (only
    /// evaluated when this trace is exported); nothing otherwise.
    pub fn child(
        &self,
        name: &'static str,
        start: impl FnOnce() -> SystemTime,
    ) -> Self {
        match &self.0 {
            Some(live) => Self::start(&live.tracer, name, start(), &live.cx),
            None => Self(None),
        }
    }

    /// Whether this span is exported (attributes are worth computing).
    pub fn is_on(&self) -> bool {
        self.0.is_some()
    }

    /// Set an attribute.
    pub fn attr(&self, key: &'static str, value: impl Into<Value>) {
        if let Some(live) = &self.0 {
            live.cx.span().set_attribute(KeyValue::new(key, value));
        }
    }

    /// Mark the span failed with `error`.
    pub fn error(&self, error: impl Display) {
        if let Some(live) = &self.0 {
            live.cx.span().set_status(Status::error(error.to_string()));
        }
    }

    /// End the span now.
    pub fn end(self) {
        if let Some(live) = &self.0 {
            live.cx.span().end();
        }
    }

    /// End the span at `end`.
    pub fn end_at(self, end: SystemTime) {
        if let Some(live) = &self.0 {
            live.cx.span().end_with_timestamp(end);
        }
    }
}

/// Export the queued spans now (tests, diagnostics); a no-op when off.
pub fn force_flush() {
    if let Some(p) = PROVIDER.get() {
        let _ = p.force_flush();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry::trace::{SpanId, Status};
    use opentelemetry_sdk::trace::InMemorySpanExporter;
    use std::collections::HashMap;

    fn env(vars: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let vars: HashMap<String, String> = vars
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        move |k| vars.get(k).cloned()
    }

    fn local(
        ratio: f64,
        queue: usize,
    ) -> (SdkTracerProvider, SdkTracer, InMemorySpanExporter) {
        let exporter = InMemorySpanExporter::default();
        // The in-memory exporter never releases: the queue fills for good.
        let provider = provider(
            exporter.clone(),
            Arc::new(Pending::default()),
            ratio,
            queue,
            Duration::from_secs(3600),
            &[("service.name".into(), "t".into())],
        );
        let tracer = tracer(&provider, "1");
        (provider, tracer, exporter)
    }

    #[test]
    fn sampling_follows_the_opentelemetry_variables() {
        assert_eq!(batch_ratio(env(&[])), Ok(Some(DEFAULT_BATCH_RATIO)));
        for (s, want) in [
            ("always_on", Some(1.0)),
            ("parentbased_always_on", Some(1.0)),
            ("always_off", None),
            ("parentbased_always_off", None),
            ("traceidratio", Some(1.0)),
        ] {
            assert_eq!(
                batch_ratio(env(&[("OTEL_TRACES_SAMPLER", s)])),
                Ok(want)
            );
        }
        assert_eq!(
            batch_ratio(env(&[
                ("OTEL_TRACES_SAMPLER", "parentbased_traceidratio"),
                ("OTEL_TRACES_SAMPLER_ARG", "0.25"),
            ])),
            Ok(Some(0.25))
        );
        assert!(
            batch_ratio(env(&[
                ("OTEL_TRACES_SAMPLER", "traceidratio"),
                ("OTEL_TRACES_SAMPLER_ARG", "2"),
            ]))
            .is_err()
        );
        assert!(
            batch_ratio(env(&[("OTEL_TRACES_SAMPLER", "jaeger_remote")]))
                .is_err()
        );
        assert_eq!(queue_len(env(&[])), Ok(DEFAULT_QUEUE));
        assert_eq!(
            queue_len(env(&[("OTEL_BSP_MAX_QUEUE_SIZE", "64")])),
            Ok(64)
        );
        assert!(queue_len(env(&[("OTEL_BSP_MAX_QUEUE_SIZE", "0")])).is_err());
    }

    #[test]
    fn nothing_is_traced_without_a_process_tracer() {
        let t = Trace::root(BATCH, SystemTime::now);
        assert!(!t.is_on());
        assert!(!t.child("processors", SystemTime::now).is_on());
    }

    #[test]
    fn batch_roots_are_ratio_sampled_and_other_roots_always() {
        let (provider, tracer, exporter) = local(0.0, 1024);
        let batch = Trace::root_on(&tracer, BATCH, SystemTime::now());
        assert!(!batch.is_on(), "a batch trace at ratio 0 is not sampled");
        assert!(!batch.child("sink.deliver", SystemTime::now).is_on());
        let snapshot =
            Trace::root_on(&tracer, "snapshot.table", SystemTime::now());
        assert!(snapshot.is_on(), "long operations are always sampled");
        snapshot.child("snapshot.chunk", SystemTime::now).end();
        snapshot.end();
        provider.force_flush().unwrap();
        let names: Vec<_> = exporter
            .get_finished_spans()
            .unwrap()
            .into_iter()
            .map(|s| s.name.to_string())
            .collect();
        assert_eq!(names, ["snapshot.chunk", "snapshot.table"]);
    }

    #[test]
    fn children_carry_their_parent_timestamps_and_status() {
        let (provider, tracer, exporter) = local(1.0, 1024);
        let start = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000);
        let root = Trace::root_on(&tracer, BATCH, start);
        root.attr("deltaforge.pipeline", "p");
        let child =
            root.child("sink.deliver", || start + Duration::from_secs(1));
        child.error("sink down");
        child.end_at(start + Duration::from_secs(2));
        root.end_at(start + Duration::from_secs(3));
        provider.force_flush().unwrap();
        let spans = exporter.get_finished_spans().unwrap();
        let root = spans.iter().find(|s| s.name == BATCH).unwrap();
        let child = spans.iter().find(|s| s.name == "sink.deliver").unwrap();
        assert_eq!(root.parent_span_id, SpanId::INVALID);
        assert_eq!(child.parent_span_id, root.span_context.span_id());
        assert_eq!(child.span_context.trace_id(), root.span_context.trace_id());
        assert_eq!(root.start_time, start);
        assert_eq!(child.end_time, start + Duration::from_secs(2));
        assert_eq!(child.status, Status::error("sink down"));
        assert!(
            root.attributes
                .contains(&KeyValue::new("deltaforge.pipeline", "p"))
        );
    }

    #[test]
    fn a_full_queue_drops_spans_and_counts_them() {
        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let (provider, tracer, exporter) = local(1.0, 2);
        metrics::with_local_recorder(&recorder, || {
            for _ in 0..5 {
                Trace::root_on(&tracer, "schema.load", SystemTime::now()).end();
            }
        });
        provider.force_flush().unwrap();
        assert_eq!(exporter.get_finished_spans().unwrap().len(), 2);
        let dropped: u64 = snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .filter(|(k, ..)| {
                k.key().name() == "deltaforge_otlp_spans_dropped_total"
            })
            .map(|(.., v)| match v {
                metrics_util::debugging::DebugValue::Counter(c) => c,
                _ => 0,
            })
            .sum();
        assert_eq!(dropped, 3);
    }

    fn finished(
        took: Duration,
        error: Option<&str>,
        always: bool,
    ) -> op_trace::Finished {
        let start = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000);
        op_trace::Finished {
            root: op_trace::Span {
                name: op_trace::SNAPSHOT_TABLE,
                start,
                end: start + took,
                attrs: vec![("deltaforge.table", "db.t".into())],
                error: error.map(str::to_string),
            },
            children: Vec::new(),
            children_total: 0,
            always,
        }
    }

    #[test]
    fn the_slow_threshold_reads_its_variable() {
        assert_eq!(slow_threshold(env(&[])), Ok(DEFAULT_SLOW));
        assert_eq!(
            slow_threshold(env(&[("DELTAFORGE_TRACE_SLOW_MS", "250")])),
            Ok(Duration::from_millis(250))
        );
        assert!(
            slow_threshold(env(&[("DELTAFORGE_TRACE_SLOW_MS", "1s")])).is_err()
        );
    }

    #[test]
    fn failed_slow_and_always_operations_are_kept_and_the_rest_sampled() {
        let policy = OpPolicy {
            ratio: 0.25,
            slow: Duration::from_secs(1),
        };
        let fast = finished(Duration::from_millis(999), None, false);
        assert!(keep(&fast, policy, 0.2), "sampled in");
        assert!(!keep(&fast, policy, 0.25), "sampled out");
        let slow = finished(Duration::from_secs(1), None, false);
        assert!(keep(&slow, policy, 0.99));
        let failed = finished(Duration::ZERO, Some("lost"), false);
        assert!(keep(&failed, policy, 0.99));
        let always = finished(Duration::ZERO, None, true);
        assert!(keep(&always, policy, 0.99));
    }

    #[test]
    fn an_operation_is_exported_as_one_trace_at_its_recorded_times() {
        let (provider, tracer, exporter) = local(0.0, 1024);
        let mut f = finished(Duration::from_secs(3), Some("chunk 2"), false);
        let start = f.root.start;
        f.children = vec![op_trace::Span {
            name: op_trace::SNAPSHOT_CHUNK,
            start: start + Duration::from_secs(1),
            end: start + Duration::from_secs(2),
            attrs: vec![("deltaforge.rows", 7u64.into())],
            error: None,
        }];
        f.children_total = 5;
        emit(&tracer, f);
        provider.force_flush().unwrap();
        let spans = exporter.get_finished_spans().unwrap();
        let root = spans
            .iter()
            .find(|s| s.name == op_trace::SNAPSHOT_TABLE)
            .unwrap();
        let chunk = spans
            .iter()
            .find(|s| s.name == op_trace::SNAPSHOT_CHUNK)
            .unwrap();
        assert_eq!(spans.len(), 2);
        assert_eq!(chunk.parent_span_id, root.span_context.span_id());
        assert_eq!(
            (root.start_time, root.end_time),
            (start, start + Duration::from_secs(3))
        );
        assert_eq!(
            (chunk.start_time, chunk.end_time),
            (
                start + Duration::from_secs(1),
                start + Duration::from_secs(2)
            )
        );
        assert_eq!(root.status, Status::error("chunk 2"));
        for kv in [
            KeyValue::new("deltaforge.table", "db.t"),
            KeyValue::new("deltaforge.children", 5),
            KeyValue::new("deltaforge.children_exported", 1),
        ] {
            assert!(root.attributes.contains(&kv), "{kv:?}");
        }
        assert!(
            chunk
                .attributes
                .contains(&KeyValue::new("deltaforge.rows", 7))
        );
    }
}
