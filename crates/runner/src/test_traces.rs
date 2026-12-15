//! The process tracer of unit tests that read exported traces.

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use opentelemetry_sdk::trace::{InMemorySpanExporter, SpanData};

/// The process tracer for trace tests: every batch and long operation
/// exported, spans kept in memory (installed once; other tests' traces
/// land there too, so each test reads only its own pipeline's).
pub(crate) fn traced() -> &'static InMemorySpanExporter {
    static SPANS: OnceLock<InMemorySpanExporter> = OnceLock::new();
    SPANS.get_or_init(|| {
        let spans = InMemorySpanExporter::default();
        let provider = o11y::otlp::trace::provider(
            spans.clone(),
            Arc::default(),
            1.0,
            1 << 20,
            Duration::from_secs(3600),
            &[],
        );
        o11y::otlp::trace::install(
            provider,
            "test",
            o11y::otlp::trace::OpPolicy {
                ratio: 1.0,
                slow: Duration::ZERO,
            },
        )
        .unwrap();
        spans
    })
}

/// The finished traces named `root` of `pipeline`: (root, children).
pub(crate) fn traces(
    root: &str,
    pipeline: &str,
) -> Vec<(SpanData, Vec<SpanData>)> {
    o11y::otlp::trace::force_flush();
    let spans = traced().get_finished_spans().unwrap();
    let tag = opentelemetry::KeyValue::new(
        "deltaforge.pipeline",
        pipeline.to_string(),
    );
    spans
        .iter()
        .filter(|s| s.name == root && s.attributes.contains(&tag))
        .map(|r| {
            let children = spans
                .iter()
                .filter(|s| {
                    s.parent_span_id == r.span_context.span_id()
                        && s.span_context.trace_id()
                            == r.span_context.trace_id()
                })
                .cloned()
                .collect();
            (r.clone(), children)
        })
        .collect()
}
