//! OTLP metrics export (off by default).
//!
//! When an endpoint is configured, the process recorder fans out to the
//! Prometheus recorder and to [`OtlpRecorder`], an atomic registry with the
//! same per-call cost. A background task snapshots that registry every
//! interval and POSTs it as OTLP/HTTP protobuf: counters as cumulative
//! monotonic sums, gauges as gauges, histograms as cumulative exponential
//! histograms. Per-table lag (kept outside the recorder, see
//! [`crate::table_lag`]) is exported as a gauge. An export that fails is
//! logged and counted; it never blocks or slows a pipeline, and the next
//! export carries the cumulative state.

pub mod config;
pub mod exp_hist;
pub mod proto;

use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use metrics::{
    Counter, Gauge, Histogram, Key, KeyName, Metadata, Recorder, SharedString,
    Unit, counter,
};
use metrics_util::registry::{AtomicStorage, Registry};
use prost::Message as _;

pub use config::Config;
use exp_hist::ExpHistogram;

/// The instrumentation scope of every exported metric.
const SCOPE: &str = "deltaforge";

/// A recorder that keeps every series in an atomic registry for export.
#[derive(Clone)]
pub struct OtlpRecorder {
    inner: Arc<Inner>,
}

struct Inner {
    registry: Registry<Key, AtomicStorage>,
    /// Name -> (unit, description) from the `describe_*` calls.
    described: Mutex<HashMap<String, (Option<Unit>, String)>>,
    /// Cumulative histogram state, fed by draining the registry's buckets.
    histograms: Mutex<HashMap<Key, ExpHistogram>>,
    start_unix_nano: u64,
}

fn unix_nanos(t: SystemTime) -> u64 {
    t.duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as u64)
}

impl Default for OtlpRecorder {
    fn default() -> Self {
        Self {
            inner: Arc::new(Inner {
                registry: Registry::atomic(),
                described: Mutex::default(),
                histograms: Mutex::default(),
                start_unix_nano: unix_nanos(SystemTime::now()),
            }),
        }
    }
}

impl OtlpRecorder {
    fn describe(
        &self,
        key: KeyName,
        unit: Option<Unit>,
        description: SharedString,
    ) {
        self.inner
            .described
            .lock()
            .expect("otlp describe lock")
            .insert(key.as_str().to_string(), (unit, description.into_owned()));
    }

    /// Every series as OTLP metrics, at `now`: one metric per name, one
    /// data point per label set, sorted by name. Histogram samples recorded
    /// since the last snapshot are folded into their cumulative state.
    pub fn snapshot(&self, now: SystemTime) -> Vec<proto::Metric> {
        let now = unix_nanos(now);
        let start = self.inner.start_unix_nano;
        let mut by_name: std::collections::BTreeMap<String, proto::Metric> =
            Default::default();
        let described = self
            .inner
            .described
            .lock()
            .expect("otlp describe lock")
            .clone();
        let number = |key: &Key, value: proto::Number| proto::NumberDataPoint {
            attributes: attributes(key),
            start_time_unix_nano: start,
            time_unix_nano: now,
            value: Some(value),
        };

        self.inner.registry.visit_counters(|key, c| {
            let point = number(
                key,
                proto::Number::AsInt(c.load(Ordering::Relaxed) as i64),
            );
            let m = entry(&mut by_name, &described, key.name());
            match &mut m.data {
                Some(proto::Data::Sum(s)) => s.data_points.push(point),
                _ => {
                    m.data = Some(proto::Data::Sum(proto::Sum {
                        data_points: vec![point],
                        aggregation_temporality: proto::CUMULATIVE,
                        is_monotonic: true,
                    }))
                }
            }
        });
        self.inner.registry.visit_gauges(|key, g| {
            let v = f64::from_bits(g.load(Ordering::Relaxed));
            let point = number(key, proto::Number::AsDouble(v));
            push_gauge(entry(&mut by_name, &described, key.name()), point);
        });
        let mut states =
            self.inner.histograms.lock().expect("otlp histogram lock");
        self.inner.registry.visit_histograms(|key, bucket| {
            let state = states.entry(key.clone()).or_default();
            bucket.clear_with(|values| {
                values.iter().for_each(|v| state.record(*v))
            });
            let mut point = state.data_point();
            point.attributes = attributes(key);
            point.start_time_unix_nano = start;
            point.time_unix_nano = now;
            let m = entry(&mut by_name, &described, key.name());
            match &mut m.data {
                Some(proto::Data::ExponentialHistogram(h)) => {
                    h.data_points.push(point)
                }
                _ => {
                    m.data = Some(proto::Data::ExponentialHistogram(
                        proto::ExponentialHistogram {
                            data_points: vec![point],
                            aggregation_temporality: proto::CUMULATIVE,
                        },
                    ))
                }
            }
        });
        drop(states);
        by_name.into_values().collect()
    }
}

/// The metric `name` in `by_name`, created with its unit and description.
fn entry<'a>(
    by_name: &'a mut std::collections::BTreeMap<String, proto::Metric>,
    described: &HashMap<String, (Option<Unit>, String)>,
    name: &str,
) -> &'a mut proto::Metric {
    by_name.entry(name.to_string()).or_insert_with(|| {
        let (unit, description) = described
            .get(name)
            .map(|(u, d)| (u.map(otlp_unit).unwrap_or(""), d.clone()))
            .unwrap_or_default();
        proto::Metric {
            name: name.to_string(),
            description,
            unit: unit.to_string(),
            data: None,
        }
    })
}

fn push_gauge(m: &mut proto::Metric, point: proto::NumberDataPoint) {
    match &mut m.data {
        Some(proto::Data::Gauge(g)) => g.data_points.push(point),
        _ => {
            m.data = Some(proto::Data::Gauge(proto::Gauge {
                data_points: vec![point],
            }))
        }
    }
}

fn attributes(key: &Key) -> Vec<proto::KeyValue> {
    key.labels()
        .map(|l| proto::kv(l.key(), l.value()))
        .collect()
}

/// The UCUM unit of a `metrics` unit (the OTLP convention).
fn otlp_unit(unit: Unit) -> &'static str {
    match unit {
        Unit::Count => "1",
        Unit::Percent => "%",
        Unit::Seconds => "s",
        Unit::Milliseconds => "ms",
        Unit::Microseconds => "us",
        Unit::Nanoseconds => "ns",
        Unit::Bytes => "By",
        Unit::Kibibytes => "KiBy",
        Unit::Mebibytes => "MiBy",
        Unit::Gibibytes => "GiBy",
        Unit::Tebibytes => "TiBy",
        Unit::BitsPerSecond => "bit/s",
        Unit::KilobitsPerSecond => "kbit/s",
        Unit::MegabitsPerSecond => "Mbit/s",
        Unit::GigabitsPerSecond => "Gbit/s",
        Unit::TerabitsPerSecond => "Tbit/s",
        Unit::CountPerSecond => "1/s",
    }
}

impl Recorder for OtlpRecorder {
    fn describe_counter(
        &self,
        key: KeyName,
        unit: Option<Unit>,
        d: SharedString,
    ) {
        self.describe(key, unit, d)
    }
    fn describe_gauge(
        &self,
        key: KeyName,
        unit: Option<Unit>,
        d: SharedString,
    ) {
        self.describe(key, unit, d)
    }
    fn describe_histogram(
        &self,
        key: KeyName,
        unit: Option<Unit>,
        d: SharedString,
    ) {
        self.describe(key, unit, d)
    }
    fn register_counter(&self, key: &Key, _: &Metadata<'_>) -> Counter {
        self.inner
            .registry
            .get_or_create_counter(key, |c| Counter::from_arc(c.clone()))
    }
    fn register_gauge(&self, key: &Key, _: &Metadata<'_>) -> Gauge {
        self.inner
            .registry
            .get_or_create_gauge(key, |g| Gauge::from_arc(g.clone()))
    }
    fn register_histogram(&self, key: &Key, _: &Metadata<'_>) -> Histogram {
        self.inner
            .registry
            .get_or_create_histogram(key, |h| Histogram::from_arc(h.clone()))
    }
}

/// The export request for one snapshot: the recorder's metrics plus the
/// per-table lag gauge, under the configured resource.
pub fn request(
    recorder: &OtlpRecorder,
    resource: &[(String, String)],
    now: SystemTime,
) -> proto::ExportMetricsServiceRequest {
    let mut metrics = recorder.snapshot(now);
    let lag = crate::table_lag::global().snapshot(Instant::now());
    if !lag.is_empty() {
        let mut m = proto::Metric {
            name: crate::table_lag::NAME.to_string(),
            description: crate::table_lag::HELP.to_string(),
            unit: "s".to_string(),
            data: None,
        };
        let t = unix_nanos(now);
        for s in lag {
            push_gauge(
                &mut m,
                proto::NumberDataPoint {
                    attributes: vec![
                        proto::kv("pipeline", s.pipeline),
                        proto::kv("table", s.table),
                        proto::kv("table_scope", s.scope),
                    ],
                    start_time_unix_nano: 0,
                    time_unix_nano: t,
                    value: Some(proto::Number::AsDouble(s.lag_secs)),
                },
            );
        }
        metrics.push(m);
    }
    proto::ExportMetricsServiceRequest {
        resource_metrics: vec![proto::ResourceMetrics {
            resource: Some(proto::Resource {
                attributes: resource
                    .iter()
                    .map(|(k, v)| proto::kv(k, v))
                    .collect(),
            }),
            scope_metrics: vec![proto::ScopeMetrics {
                scope: Some(proto::InstrumentationScope {
                    name: SCOPE.to_string(),
                    version: resource
                        .iter()
                        .find(|(k, _)| k == "service.version")
                        .map(|(_, v)| v.clone())
                        .unwrap_or_default(),
                }),
                metrics,
            }],
        }],
    }
}

/// Export `recorder` to `cfg.url` every `cfg.interval` until the runtime
/// stops. Failures are counted (`deltaforge_otlp_export_failures_total`)
/// and logged once per failure streak.
pub fn spawn_exporter(
    recorder: OtlpRecorder,
    cfg: Config,
) -> Result<(), String> {
    let mut headers = reqwest::header::HeaderMap::new();
    for (k, v) in &cfg.headers {
        let name = reqwest::header::HeaderName::from_bytes(k.as_bytes())
            .map_err(|e| format!("OTLP header {k:?}: {e}"))?;
        let value = reqwest::header::HeaderValue::from_str(v)
            .map_err(|e| format!("OTLP header {k:?}: {e}"))?;
        headers.insert(name, value);
    }
    let client = reqwest::Client::builder()
        .timeout(cfg.timeout)
        .default_headers(headers)
        .build()
        .map_err(|e| format!("OTLP client: {e}"))?;
    tracing::info!(url = %cfg.url, interval_ms = cfg.interval.as_millis() as u64, "OTLP metrics export enabled");
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(cfg.interval);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        tick.tick().await;
        let mut failing = false;
        loop {
            tick.tick().await;
            let body = request(&recorder, &cfg.resource, SystemTime::now())
                .encode_to_vec();
            let outcome = client
                .post(&cfg.url)
                .header(reqwest::header::CONTENT_TYPE, "application/x-protobuf")
                .body(body)
                .send()
                .await;
            let failure = match outcome {
                Ok(r) if r.status().is_success() => None,
                Ok(r) => Some(("status", format!("HTTP {}", r.status()))),
                Err(e) if e.is_timeout() => Some(("timeout", e.to_string())),
                Err(e) => Some(("transport", e.to_string())),
            };
            match failure {
                None => {
                    counter!("deltaforge_otlp_exports_total").increment(1);
                    if failing {
                        tracing::info!(url = %cfg.url, "OTLP metrics export recovered");
                        failing = false;
                    }
                }
                Some((reason, detail)) => {
                    counter!("deltaforge_otlp_export_failures_total", "reason" => reason)
                        .increment(1);
                    if !failing {
                        tracing::warn!(url = %cfg.url, reason, %detail, "OTLP metrics export failed; retrying every interval");
                        failing = true;
                    }
                }
            }
        }
    });
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn find<'a>(ms: &'a [proto::Metric], name: &str) -> &'a proto::Metric {
        ms.iter()
            .find(|m| m.name == name)
            .unwrap_or_else(|| panic!("{name} missing"))
    }

    /// The production recorder's snapshot: cumulative counters, last gauge
    /// values, cumulative histograms across snapshots, labels as
    /// attributes, descriptions and units from `describe_*`.
    #[test]
    fn snapshots_are_cumulative_and_labelled() {
        let r = OtlpRecorder::default();
        metrics::with_local_recorder(&r, || {
            metrics::describe_counter!("t_events_total", Unit::Count, "events");
            metrics::counter!("t_events_total", "pipeline" => "a").increment(3);
            metrics::counter!("t_events_total", "pipeline" => "b").increment(1);
            metrics::gauge!("t_lag_seconds", "pipeline" => "a").set(2.5);
            metrics::histogram!("t_latency_seconds").record(0.25);
        });
        let first = r.snapshot(SystemTime::now());
        metrics::with_local_recorder(&r, || {
            metrics::counter!("t_events_total", "pipeline" => "a").increment(2);
            metrics::gauge!("t_lag_seconds", "pipeline" => "a").set(1.0);
            metrics::histogram!("t_latency_seconds").record(4.0);
        });
        let second = r.snapshot(SystemTime::now());

        let events = find(&second, "t_events_total");
        assert_eq!(
            (events.unit.as_str(), events.description.as_str()),
            ("1", "events")
        );
        let Some(proto::Data::Sum(sum)) = &events.data else {
            panic!("sum")
        };
        assert!(
            sum.is_monotonic
                && sum.aggregation_temporality == proto::CUMULATIVE
        );
        let mut points: Vec<_> = sum
            .data_points
            .iter()
            .map(|p| (p.attributes.clone(), p.value.clone()))
            .collect();
        points.sort_by_key(|(a, _)| format!("{a:?}"));
        assert_eq!(
            points,
            [
                (
                    vec![proto::kv("pipeline", "a")],
                    Some(proto::Number::AsInt(5))
                ),
                (
                    vec![proto::kv("pipeline", "b")],
                    Some(proto::Number::AsInt(1))
                ),
            ]
        );

        let Some(proto::Data::Gauge(g)) = &find(&second, "t_lag_seconds").data
        else {
            panic!("gauge")
        };
        assert_eq!(g.data_points[0].value, Some(proto::Number::AsDouble(1.0)));

        let hist =
            |ms: &[proto::Metric]| match &find(ms, "t_latency_seconds").data {
                Some(proto::Data::ExponentialHistogram(h)) => {
                    h.data_points[0].clone()
                }
                _ => panic!("histogram"),
            };
        assert_eq!(hist(&first).count, 1);
        let h = hist(&second);
        assert_eq!(
            (h.count, h.sum, h.min, h.max),
            (2, Some(4.25), Some(0.25), Some(4.0))
        );
        assert!(
            h.start_time_unix_nano > 0
                && h.time_unix_nano >= h.start_time_unix_nano
        );
    }

    /// The request carries the resource and scope, and decodes as OTLP.
    #[test]
    fn requests_round_trip_with_the_resource() {
        let r = OtlpRecorder::default();
        metrics::with_local_recorder(&r, || {
            metrics::counter!("t_total").increment(1)
        });
        let resource = vec![
            ("service.name".to_string(), "deltaforge".to_string()),
            ("service.version".to_string(), "9.9".to_string()),
        ];
        let bytes = request(&r, &resource, SystemTime::now()).encode_to_vec();
        let back = proto::ExportMetricsServiceRequest::decode(bytes.as_slice())
            .unwrap();
        let rm = &back.resource_metrics[0];
        assert_eq!(
            rm.resource.as_ref().unwrap().attributes[0],
            proto::kv("service.name", "deltaforge")
        );
        let scope = &rm.scope_metrics[0];
        assert_eq!(scope.scope.as_ref().unwrap().version, "9.9");
        assert!(scope.metrics.iter().any(|m| m.name == "t_total"));
    }
}
