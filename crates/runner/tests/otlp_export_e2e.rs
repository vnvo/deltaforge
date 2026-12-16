//! OTLP metrics and trace export against a real OpenTelemetry Collector.
//!
//! Installs the production recorder (`o11y::df_metrics::init` with OTLP
//! export on, `http/protobuf`) pointed at a collector container whose file
//! exporter writes what it receives as OTLP JSON to a bind-mounted
//! directory; a second test exports over `grpc`. Asserts that
//! counters arrive as cumulative monotonic sums (and stay cumulative across
//! exports), gauges as gauges, histograms as exponential histograms, labels
//! as attributes, the resource and the request headers; that Prometheus
//! `/metrics` keeps working beside the export; and that a collector outage
//! is counted, not fatal. A third test exports a batch trace over both
//! protocols: span names, parenting, status, resource and headers.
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
  file/traces:
    path: /out/traces.json
    flush_interval: 100ms
service:
  pipelines:
    metrics:
      receivers: [otlp]
      processors: [attributes/header]
      exporters: [file]
    traces:
      receivers: [otlp]
      processors: [attributes/header]
      exporters: [file/traces]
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
        tls: None,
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
    assert!(
        text.lines().any(|l| l
            .starts_with("deltaforge_otlp_exports_total{signal=\"metrics\"} ")),
        "{text}"
    );
}

/// The same export over gRPC (the production exporter, a local recorder):
/// counters, headers as metadata, the resource.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn metrics_reach_a_real_collector_over_grpc() {
    let (collector, out) = collector().await;
    let port = collector.get_host_port_ipv4(4317).await.unwrap();
    let (provider, recorder) = o11y::otlp::start(&o11y::otlp::Config {
        tls: None,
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

/// Every exported span, with its resource.
fn exported_spans(out: &Path) -> Vec<Value> {
    let Ok(text) = std::fs::read_to_string(out.join("traces.json")) else {
        return Vec::new();
    };
    let mut found = Vec::new();
    for line in text.lines().filter(|l| !l.trim().is_empty()) {
        let Ok(v) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        for rs in v["resourceSpans"].as_array().into_iter().flatten() {
            for ss in rs["scopeSpans"].as_array().into_iter().flatten() {
                for sp in ss["spans"].as_array().into_iter().flatten() {
                    let mut sp = sp.clone();
                    sp["resource"] = rs["resource"].clone();
                    found.push(sp);
                }
            }
        }
    }
    found
}

/// A batch trace exported by the production exporter over each protocol:
/// the root and its children in one trace, a failed child's status, the
/// resource, the request headers.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn traces_reach_a_real_collector() {
    use o11y::otlp::trace::{BATCH, Trace};
    use std::time::SystemTime;

    let (collector, out) = collector().await;
    for (protocol, port, endpoint, pipeline) in [
        (
            o11y::otlp::Protocol::HttpProtobuf,
            4318,
            "/v1/traces",
            "http",
        ),
        (o11y::otlp::Protocol::Grpc, 4317, "", "grpc"),
    ] {
        let port = collector.get_host_port_ipv4(port).await.unwrap();
        let cfg = o11y::otlp::Config {
            tls: None,
            endpoint: format!("http://127.0.0.1:{port}{endpoint}"),
            protocol,
            headers: vec![("X-DeltaForge-Test".into(), pipeline.into())],
            interval: Duration::from_secs(3600),
            timeout: Duration::from_secs(5),
            resource: vec![("service.name".into(), "deltaforge".into())],
        };
        let provider = o11y::otlp::start_traces(&cfg, 1.0, 64)
            .expect("build the span exporter");
        let tracer = o11y::otlp::trace::tracer(&provider, "1");
        let root = Trace::root_on(&tracer, BATCH, SystemTime::now());
        root.attr("deltaforge.pipeline", pipeline);
        root.child("processors", SystemTime::now).end();
        let sink = root.child("sink.deliver", SystemTime::now);
        sink.error("sink down");
        sink.end();
        root.error("sink down");
        root.end();
        tokio::task::spawn_blocking(move || provider.force_flush())
            .await
            .unwrap()
            .expect("export the spans");

        let path = out.path();
        let mine = || {
            exported_spans(path)
                .into_iter()
                .filter(|s| {
                    attr(s, "received_header").as_deref() == Some(pipeline)
                })
                .collect::<Vec<_>>()
        };
        wait_for("the exported spans", || mine().len() == 3).await;
        let spans = mine();
        let by_name = |n: &str| {
            spans
                .iter()
                .find(|s| s["name"] == n)
                .unwrap_or_else(|| panic!("{n} exported: {spans:?}"))
        };
        let root = by_name(BATCH);
        assert_eq!(
            attr(root, "deltaforge.pipeline").as_deref(),
            Some(pipeline)
        );
        assert_eq!(
            attr(&root["resource"], "service.name").as_deref(),
            Some("deltaforge")
        );
        assert_eq!(root["status"]["code"], 2, "the batch failed");
        for child in ["processors", "sink.deliver"] {
            let c = by_name(child);
            assert_eq!(c["traceId"], root["traceId"], "{child} in the trace");
            assert_eq!(c["parentSpanId"], root["spanId"], "{child} parent");
        }
        assert_eq!(by_name("sink.deliver")["status"]["message"], "sink down");
    }
}

/// `metrics_handler` only renders: block on it inside the sync predicate.
fn futures_lite_block(f: impl std::future::Future<Output = String>) -> String {
    tokio::task::block_in_place(|| {
        tokio::runtime::Handle::current().block_on(f)
    })
}

/// A collector that accepts OTLP only over TLS with a client certificate
/// signed by the test CA, on both protocols.
const TLS_CONFIG: &str = r#"
receivers:
  otlp:
    protocols:
      http:
        endpoint: 0.0.0.0:4318
        tls:
          cert_file: /tls/server.pem
          key_file: /tls/server.key
          client_ca_file: /tls/ca.pem
      grpc:
        endpoint: 0.0.0.0:4317
        tls:
          cert_file: /tls/server.pem
          key_file: /tls/server.key
          client_ca_file: /tls/ca.pem
exporters:
  file:
    path: /out/metrics.json
    flush_interval: 100ms
service:
  pipelines:
    metrics:
      receivers: [otlp]
      exporters: [file]
"#;

/// The test CA, a server certificate for `localhost` and a client
/// certificate, as PEM: (ca, server, server key, client, client key).
fn otlp_pki() -> (String, String, String, String, String) {
    use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, KeyPair};
    let mut p = CertificateParams::new(Vec::<String>::new()).unwrap();
    p.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    p.distinguished_name
        .push(DnType::CommonName, "df otlp test CA");
    let ca_key = KeyPair::generate().unwrap();
    let ca = p.self_signed(&ca_key).unwrap();
    let leaf = |names: &[&str]| {
        let p = CertificateParams::new(
            names.iter().map(|n| n.to_string()).collect::<Vec<_>>(),
        )
        .unwrap();
        let key = KeyPair::generate().unwrap();
        let cert = p.signed_by(&key, &ca, &ca_key).unwrap();
        (cert.pem(), key.serialize_pem())
    };
    let (server, server_key) = leaf(&["localhost", "127.0.0.1"]);
    let (client, client_key) = leaf(&["df-client"]);
    (ca.pem(), server, server_key, client, client_key)
}

/// Metrics reach a collector over mutual TLS with the OTLP certificate
/// settings, on both protocols; without the client certificate, or
/// without the CA, the export fails.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
async fn metrics_reach_a_collector_over_mutual_tls() {
    let (ca, server, server_key, client, client_key) = otlp_pki();
    let files = tempfile::tempdir().unwrap();
    let write = |name: &str, body: &str| {
        let path = files.path().join(name);
        std::fs::write(&path, body).unwrap();
        path.display().to_string()
    };
    let ca_file = write("ca.pem", &ca);
    let client_file = write("client.pem", &client);
    let client_key_file = write("client.key", &client_key);

    let out = tempfile::tempdir().unwrap();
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
            TLS_CONFIG.as_bytes().to_vec(),
        )
        .with_copy_to("/tls/ca.pem", ca.into_bytes())
        .with_copy_to("/tls/server.pem", server.into_bytes())
        .with_copy_to("/tls/server.key", server_key.into_bytes())
        .with_mount(Mount::bind_mount(out.path().to_string_lossy(), "/out"))
        .gate_owned()
        .start()
        .await
        .expect("start the TLS collector");
    let http = collector.get_host_port_ipv4(4318).await.unwrap();
    let grpc = collector.get_host_port_ipv4(4317).await.unwrap();

    let full = df_tls::TlsCfg {
        ca_file: Some(ca_file.clone()),
        cert_file: Some(client_file),
        key_file: Some(client_key_file),
        insecure_skip_verify: false,
    };
    let ca_only = df_tls::TlsCfg {
        ca_file: Some(ca_file),
        ..df_tls::TlsCfg::default()
    };
    let export = |endpoint: String,
                  protocol: o11y::otlp::Protocol,
                  tls: Option<df_tls::TlsCfg>,
                  pipeline: &'static str| async move {
        let (provider, recorder) = o11y::otlp::start(&o11y::otlp::Config {
            tls,
            endpoint,
            protocol,
            headers: Vec::new(),
            interval: Duration::from_secs(3600),
            timeout: Duration::from_secs(5),
            resource: vec![("service.name".into(), "deltaforge".into())],
        })
        .expect("build the exporter");
        metrics::with_local_recorder(&recorder, || {
            metrics::counter!(
                "deltaforge_sink_events_total",
                "pipeline" => pipeline
            )
            .increment(3);
        });
        tokio::task::spawn_blocking(move || provider.force_flush())
            .await
            .unwrap()
    };
    use o11y::otlp::Protocol::{Grpc, HttpProtobuf};
    let http_url = format!("https://localhost:{http}/v1/metrics");
    let grpc_url = format!("https://localhost:{grpc}");

    export(
        http_url.clone(),
        HttpProtobuf,
        Some(full.clone()),
        "tls-http",
    )
    .await
    .expect("export over HTTPS");
    export(grpc_url.clone(), Grpc, Some(full), "tls-grpc")
        .await
        .expect("export over gRPC with TLS");
    let path = out.path();
    wait_for("both TLS exports", || {
        latest_counter(path, "deltaforge_sink_events_total", "tls-http")
            == Some(3)
            && latest_counter(path, "deltaforge_sink_events_total", "tls-grpc")
                == Some(3)
    })
    .await;

    for (url, protocol) in [(http_url, HttpProtobuf), (grpc_url, Grpc)] {
        export(url.clone(), protocol, Some(ca_only.clone()), "no-client")
            .await
            .expect_err("no client certificate");
        export(url, protocol, None, "untrusted")
            .await
            .expect_err("the test CA is not trusted");
    }
    assert_eq!(
        latest_counter(path, "deltaforge_sink_events_total", "no-client"),
        None
    );
    assert_eq!(
        latest_counter(path, "deltaforge_sink_events_total", "untrusted"),
        None
    );
}
