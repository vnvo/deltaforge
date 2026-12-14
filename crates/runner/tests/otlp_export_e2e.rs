//! OTLP metrics export against a real OpenTelemetry Collector.
//!
//! Installs the production recorder (`o11y::df_metrics::init` with OTLP
//! export on, `http/protobuf`) pointed at a collector container whose file
//! exporter writes what it receives as OTLP JSON to a bind-mounted
//! directory; a second test exports over `grpc`. Asserts that
//! counters arrive as cumulative monotonic sums (and stay cumulative across
//! exports), gauges as gauges, histograms as exponential histograms, labels
//! as attributes, the resource and the request headers; that Prometheus
//! `/metrics` keeps working beside the export; and that a collector outage
//! is counted, not fatal.
//!
//! Run: cargo test -p runner --test otlp_export_e2e -- --include-ignored --test-threads=1

use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::time::{Duration, Instant};

use gate_ownership::GateOwned;
use serde_json::Value;
use testcontainers::core::{IntoContainerPort, Mount, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};

const COLLECTOR: (&str, &str) =
    ("otel/opentelemetry-collector-contrib", "0.115.1");

const CONFIG: &str = r#"
receivers:
  otlp:
    protocols:
      http:
        endpoint: 0.0.0.0:4318
        include_metadata: true
      grpc:
        endpoint: 0.0.0.0:4317
        include_metadata: true
processors:
  attributes/header:
    actions:
      - key: received_header
        from_context: metadata.x-deltaforge-test
        action: upsert
exporters:
  file:
    path: /out/metrics.json
    flush_interval: 100ms
service:
  pipelines:
    metrics:
      receivers: [otlp]
      processors: [attributes/header]
      exporters: [file]
"#;

/// Every exported metric named `name`, newest export last.
fn exported(out: &Path, name: &str) -> Vec<Value> {
    let Ok(text) = std::fs::read_to_string(out.join("metrics.json")) else {
        return Vec::new();
    };
    let mut found = Vec::new();
    for line in text.lines().filter(|l| !l.trim().is_empty()) {
        let Ok(v) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        for rm in v["resourceMetrics"].as_array().into_iter().flatten() {
            for sm in rm["scopeMetrics"].as_array().into_iter().flatten() {
                for m in sm["metrics"].as_array().into_iter().flatten() {
                    if m["name"] == name {
                        let mut m = m.clone();
                        m["resource"] = rm["resource"].clone();
                        found.push(m);
                    }
                }
            }
        }
    }
    found
}

fn attr(point: &Value, key: &str) -> Option<String> {
    point["attributes"]
        .as_array()?
        .iter()
        .find(|a| a["key"] == key)?["value"]["stringValue"]
        .as_str()
        .map(str::to_string)
}

async fn wait_for(what: &str, mut ok: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while !ok() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// The latest value of the counter `name` with `pipeline`, as exported.
fn latest_counter(out: &Path, name: &str, pipeline: &str) -> Option<i64> {
    exported(out, name).iter().rev().find_map(|m| {
        assert_eq!(m["sum"]["isMonotonic"], true, "{name} is a monotonic sum");
        assert_eq!(
            m["sum"]["aggregationTemporality"], 2,
            "{name} is cumulative"
        );
        m["sum"]["dataPoints"].as_array()?.iter().find_map(|p| {
            (attr(p, "pipeline").as_deref() == Some(pipeline))
                .then(|| p["asInt"].as_str()?.parse().ok())?
        })
    })
}

/// A collector writing what it receives to a fresh directory.
async fn collector() -> (ContainerAsync<GenericImage>, tempfile::TempDir) {
    let out = tempfile::tempdir().unwrap();
    // The collector runs as an unprivileged user.
    std::fs::set_permissions(
        out.path(),
        std::fs::Permissions::from_mode(0o777),
    )
    .unwrap();
    let collector = GenericImage::new(COLLECTOR.0, COLLECTOR.1)
        .with_exposed_port(4318.tcp())
        .with_exposed_port(4317.tcp())
        .with_wait_for(WaitFor::message_on_stderr("Everything is ready"))
        .with_copy_to(
            "/etc/otelcol-contrib/config.yaml",
            CONFIG.as_bytes().to_vec(),
        )
        .with_mount(Mount::bind_mount(out.path().to_string_lossy(), "/out"))
        .gate_owned()
        .start()
        .await
        .expect("start the collector");
    (collector, out)
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn metrics_reach_a_real_collector_as_otlp() {
    let (collector, out) = collector().await;
    let port = collector.get_host_port_ipv4(4318).await.unwrap();

    let otlp = o11y::otlp::Config {
        endpoint: format!("http://127.0.0.1:{port}/v1/metrics"),
        protocol: o11y::otlp::Protocol::HttpProtobuf,
        headers: vec![("x-deltaforge-test".into(), "yes".into())],
        interval: Duration::from_millis(500),
        timeout: Duration::from_secs(2),
        resource: vec![
            ("service.name".into(), "deltaforge".into()),
            ("service.instance.id".into(), "e2e-1".into()),
        ],
    };
    o11y::df_metrics::init(&o11y::df_metrics::Config {
        enable: true,
        http_listener: None,
        otlp: Some(otlp),
    })
    .expect("install the recorder");

    metrics::counter!("deltaforge_sink_events_total", "pipeline" => "p1", "sink" => "k").increment(7);
    metrics::gauge!("deltaforge_source_lag_seconds", "pipeline" => "p1")
        .set(1.5);
    for v in [0.002, 0.2, 3.0] {
        metrics::histogram!("deltaforge_e2e_latency_seconds", "pipeline" => "p1").record(v);
    }
    let path = out.path();

    wait_for("the first counter value", || {
        latest_counter(path, "deltaforge_sink_events_total", "p1") == Some(7)
    })
    .await;
    // Cumulative across exports: the next value includes the first.
    metrics::counter!("deltaforge_sink_events_total", "pipeline" => "p1", "sink" => "k").increment(3);
    wait_for("the cumulative counter value", || {
        latest_counter(path, "deltaforge_sink_events_total", "p1") == Some(10)
    })
    .await;

    let events = exported(path, "deltaforge_sink_events_total")
        .pop()
        .unwrap();
    let res = &events["resource"];
    assert_eq!(attr(res, "service.name").as_deref(), Some("deltaforge"));
    assert_eq!(attr(res, "service.instance.id").as_deref(), Some("e2e-1"));
    let point = &events["sum"]["dataPoints"][0];
    assert_eq!(attr(point, "sink").as_deref(), Some("k"));
    assert_eq!(
        attr(point, "received_header").as_deref(),
        Some("yes"),
        "request headers are sent"
    );
    assert_eq!(events["unit"], "1");

    let lag = exported(path, "deltaforge_source_lag_seconds")
        .pop()
        .expect("gauge exported");
    assert_eq!(lag["gauge"]["dataPoints"][0]["asDouble"], 1.5);

    let lat = exported(path, "deltaforge_e2e_latency_seconds")
        .pop()
        .expect("histogram exported");
    let h = &lat["exponentialHistogram"];
    assert_eq!(h["aggregationTemporality"], 2);
    let p = &h["dataPoints"][0];
    assert_eq!(p["count"], "3");
    assert!((p["sum"].as_f64().unwrap() - 3.202).abs() < 1e-9);
    assert_eq!(
        (p["min"].as_f64(), p["max"].as_f64()),
        (Some(0.002), Some(3.0))
    );
    let buckets: u64 = p["positive"]["bucketCounts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c.as_str().unwrap().parse::<u64>().unwrap())
        .sum();
    assert_eq!(buckets, 3);

    // Prometheus keeps working beside the export.
    let text = o11y::df_metrics::metrics_handler().await;
    assert!(
        text.lines()
            .any(|l| l.starts_with("deltaforge_sink_events_total{")
                && l.contains("pipeline=\"p1\"")
                && l.ends_with(" 10")),
        "{text}"
    );

    // A collector outage is counted and logged, never fatal.
    collector.stop().await.unwrap();
    wait_for("a counted export failure", || {
        futures_lite_block(o11y::df_metrics::metrics_handler())
            .lines()
            .any(|l| l.starts_with("deltaforge_otlp_export_failures_total{"))
    })
    .await;
    metrics::counter!("deltaforge_sink_events_total", "pipeline" => "p1", "sink" => "k").increment(1);
    let text = o11y::df_metrics::metrics_handler().await;
    assert!(text.contains("deltaforge_otlp_exports_total "), "{text}");
}

/// The same export over gRPC (the production exporter, a local recorder):
/// counters, headers as metadata, the resource.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn metrics_reach_a_real_collector_over_grpc() {
    let (collector, out) = collector().await;
    let port = collector.get_host_port_ipv4(4317).await.unwrap();
    let (provider, recorder) = o11y::otlp::start(&o11y::otlp::Config {
        endpoint: format!("http://127.0.0.1:{port}"),
        protocol: o11y::otlp::Protocol::Grpc,
        headers: vec![("X-DeltaForge-Test".into(), "grpc".into())],
        interval: Duration::from_secs(3600),
        timeout: Duration::from_secs(5),
        resource: vec![("service.name".into(), "deltaforge".into())],
    })
    .expect("build the gRPC exporter");
    metrics::with_local_recorder(&recorder, || {
        metrics::counter!("deltaforge_sink_events_total", "pipeline" => "g")
            .increment(4);
    });
    // The periodic reader exports on its own thread: flush off the runtime.
    tokio::task::spawn_blocking(move || provider.force_flush())
        .await
        .unwrap()
        .expect("export over gRPC");
    let path = out.path();
    wait_for("the gRPC counter value", || {
        latest_counter(path, "deltaforge_sink_events_total", "g") == Some(4)
    })
    .await;
    let m = exported(path, "deltaforge_sink_events_total")
        .pop()
        .unwrap();
    assert_eq!(
        attr(&m["resource"], "service.name").as_deref(),
        Some("deltaforge")
    );
    assert_eq!(
        attr(&m["sum"]["dataPoints"][0], "received_header").as_deref(),
        Some("grpc"),
        "headers are sent as gRPC metadata"
    );
}

/// `metrics_handler` only renders: block on it inside the sync predicate.
fn futures_lite_block(f: impl std::future::Future<Output = String>) -> String {
    tokio::task::block_in_place(|| {
        tokio::runtime::Handle::current().block_on(f)
    })
}
