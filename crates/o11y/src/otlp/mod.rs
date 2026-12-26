//! OTLP metrics export through the OpenTelemetry SDK (off by default).
//!
//! When an endpoint is configured, the process recorder fans out to the
//! Prometheus recorder and to [`OtelRecorder`], which bridges the `metrics`
//! facade to an OpenTelemetry meter:
//!
//! - counters and gauges live in atomic cells (one atomic operation per
//!   update, as in the Prometheus recorder) that observable instruments read
//!   at each collection, so they export as cumulative monotonic sums and
//!   gauges with no per-update SDK cost;
//! - histograms record into SDK histograms aggregated as base-2 exponential
//!   histograms;
//! - per-table lag (kept outside the recorder, see [`crate::table_lag`]) is
//!   an observable gauge.
//!
//! The SDK's periodic reader exports every interval over OTLP
//! (`http/protobuf` or `grpc`). A failed export is logged once per failure
//! streak and counted; it never blocks a pipeline, and the next export
//! carries the cumulative state.

pub mod config;
pub mod trace;

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::{Duration, Instant};

use metrics::{
    Counter, Gauge, Histogram, HistogramFn, Key, KeyName, Metadata, Recorder,
    SharedString, Unit, counter,
};
use opentelemetry::metrics::{Meter, MeterProvider as _};
use opentelemetry::{InstrumentationScope, KeyValue};
use opentelemetry_otlp::{
    MetricExporter, WithExportConfig as _, WithHttpConfig as _,
    WithTonicConfig as _,
};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::error::{OTelSdkError, OTelSdkResult};
use opentelemetry_sdk::metrics::data::ResourceMetrics;
use opentelemetry_sdk::metrics::exporter::PushMetricExporter;
use opentelemetry_sdk::metrics::{
    Aggregation, Instrument, InstrumentKind, PeriodicReader, SdkMeterProvider,
    Stream, Temporality,
};

pub use config::{Config, Protocol, Signal};

/// The instrumentation scope of every exported metric.
const SCOPE: &str = "deltaforge";

/// Label sets exported per metric before the SDK folds the rest into one
/// overflow series (`otel.metric.overflow=true`). The SDK default (2,000) is
/// too low for a large fleet.
pub const CARDINALITY_LIMIT: usize = 100_000;

/// The provider, kept for the life of the process (dropping it stops export).
static PROVIDER: OnceLock<SdkMeterProvider> = OnceLock::new();

/// The series of one counter or gauge name: label set -> atomic cell.
type Cells = RwLock<HashMap<Key, Arc<AtomicU64>>>;

/// One histogram name: its SDK instrument and a handle per label set.
struct HistogramSeries {
    instrument: opentelemetry::metrics::Histogram<f64>,
    series: RwLock<HashMap<Key, Arc<OtelHistogram>>>,
}

struct OtelHistogram {
    instrument: opentelemetry::metrics::Histogram<f64>,
    attributes: Vec<KeyValue>,
}

impl HistogramFn for OtelHistogram {
    fn record(&self, value: f64) {
        self.instrument.record(value, &self.attributes);
    }
}

/// A `metrics` recorder that exports through an OpenTelemetry meter.
#[derive(Clone)]
pub struct OtelRecorder {
    inner: Arc<Inner>,
}

struct Inner {
    meter: Meter,
    /// Name -> (unit, description) from the `describe_*` calls.
    described: Mutex<HashMap<String, (Option<Unit>, String)>>,
    counters: RwLock<HashMap<String, Arc<Cells>>>,
    gauges: RwLock<HashMap<String, Arc<Cells>>>,
    histograms: RwLock<HashMap<String, Arc<HistogramSeries>>>,
}

/// The value for `key` in `map`, created by `make` on first use (read lock
/// on the hot path).
fn get_or_insert<K, V, Q>(
    map: &RwLock<HashMap<K, Arc<V>>>,
    key: &Q,
    make: impl FnOnce() -> Arc<V>,
) -> Arc<V>
where
    K: std::borrow::Borrow<Q> + std::hash::Hash + Eq,
    Q: std::hash::Hash + Eq + ToOwned<Owned = K> + ?Sized,
{
    if let Some(v) = map.read().expect("otel map lock").get(key) {
        return v.clone();
    }
    let mut w = map.write().expect("otel map lock");
    if let Some(v) = w.get(key) {
        return v.clone();
    }
    let v = make();
    w.insert(key.to_owned(), v.clone());
    v
}

fn attributes(key: &Key) -> Vec<KeyValue> {
    key.labels()
        .map(|l| KeyValue::new(l.key().to_string(), l.value().to_string()))
        .collect()
}

impl OtelRecorder {
    /// A recorder on `meter`. Registers the per-table lag gauge.
    pub fn new(meter: Meter) -> Self {
        meter
            .f64_observable_gauge(crate::table_lag::NAME)
            .with_description(crate::table_lag::HELP)
            .with_unit("s")
            .with_callback(|o| {
                for s in crate::table_lag::global().snapshot(Instant::now()) {
                    o.observe(
                        s.lag_secs,
                        &[
                            KeyValue::new("pipeline", s.pipeline),
                            KeyValue::new("table", s.table),
                            KeyValue::new("table_scope", s.scope),
                        ],
                    );
                }
            })
            .build();
        Self {
            inner: Arc::new(Inner {
                meter,
                described: Mutex::default(),
                counters: RwLock::default(),
                gauges: RwLock::default(),
                histograms: RwLock::default(),
            }),
        }
    }

    fn describe(
        &self,
        key: KeyName,
        unit: Option<Unit>,
        description: SharedString,
    ) {
        self.inner
            .described
            .lock()
            .expect("otel describe lock")
            .insert(key.as_str().to_string(), (unit, description.into_owned()));
    }

    /// The UCUM unit and the description of `name` (empty when undescribed).
    fn description(&self, name: &str) -> (String, String) {
        self.inner
            .described
            .lock()
            .expect("otel describe lock")
            .get(name)
            .map(|(u, d)| {
                (u.map(otlp_unit).unwrap_or("").to_string(), d.clone())
            })
            .unwrap_or_default()
    }

    /// The cell of counter `key`; the first series of a name registers its
    /// observable counter.
    fn counter_cell(&self, key: &Key) -> Arc<AtomicU64> {
        let name = key.name();
        let cells = get_or_insert(&self.inner.counters, name, || {
            let cells = Arc::new(Cells::default());
            let read = cells.clone();
            let (unit, description) = self.description(name);
            self.inner
                .meter
                .u64_observable_counter(name.to_string())
                .with_unit(unit)
                .with_description(description)
                .with_callback(move |o| {
                    for (k, v) in read.read().expect("otel cells lock").iter() {
                        o.observe(v.load(Ordering::Relaxed), &attributes(k));
                    }
                })
                .build();
            cells
        });
        get_or_insert(&cells, key, Default::default)
    }

    /// The cell (f64 bits) of gauge `key`; the first series of a name
    /// registers its observable gauge.
    fn gauge_cell(&self, key: &Key) -> Arc<AtomicU64> {
        let name = key.name();
        let cells = get_or_insert(&self.inner.gauges, name, || {
            let cells = Arc::new(Cells::default());
            let read = cells.clone();
            let (unit, description) = self.description(name);
            self.inner
                .meter
                .f64_observable_gauge(name.to_string())
                .with_unit(unit)
                .with_description(description)
                .with_callback(move |o| {
                    for (k, v) in read.read().expect("otel cells lock").iter() {
                        o.observe(
                            f64::from_bits(v.load(Ordering::Relaxed)),
                            &attributes(k),
                        );
                    }
                })
                .build();
            cells
        });
        get_or_insert(&cells, key, Default::default)
    }

    fn histogram(&self, key: &Key) -> Arc<OtelHistogram> {
        let name = key.name();
        let h = get_or_insert(&self.inner.histograms, name, || {
            let (unit, description) = self.description(name);
            Arc::new(HistogramSeries {
                instrument: self
                    .inner
                    .meter
                    .f64_histogram(name.to_string())
                    .with_unit(unit)
                    .with_description(description)
                    .build(),
                series: RwLock::default(),
            })
        });
        get_or_insert(&h.series, key, || {
            Arc::new(OtelHistogram {
                instrument: h.instrument.clone(),
                attributes: attributes(key),
            })
        })
    }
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

impl Recorder for OtelRecorder {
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
        Counter::from_arc(self.counter_cell(key))
    }
    fn register_gauge(&self, key: &Key, _: &Metadata<'_>) -> Gauge {
        Gauge::from_arc(self.gauge_cell(key))
    }
    fn register_histogram(&self, key: &Key, _: &Metadata<'_>) -> Histogram {
        Histogram::from_arc(self.histogram(key))
    }
}

/// The view applied to every instrument: the fleet-scale cardinality limit,
/// and exponential aggregation for histograms (bounded size whatever the
/// unit or range, no bucket boundaries to configure).
pub fn view(i: &Instrument) -> Option<Stream> {
    let mut stream =
        Stream::builder().with_cardinality_limit(CARDINALITY_LIMIT);
    if i.kind() == InstrumentKind::Histogram {
        stream =
            stream.with_aggregation(Aggregation::Base2ExponentialHistogram {
                max_size: 160,
                max_scale: 20,
                record_min_max: true,
            });
    }
    stream.build().ok()
}

/// A meter provider exporting through `exporter` every `interval`, with
/// `resource` and the fleet [`view`].
pub fn provider<E: PushMetricExporter>(
    exporter: E,
    interval: Duration,
    resource: &[(String, String)],
) -> SdkMeterProvider {
    let reader = PeriodicReader::builder(exporter)
        .with_interval(interval)
        .build();
    SdkMeterProvider::builder()
        .with_resource(
            Resource::builder_empty()
                .with_attributes(
                    resource
                        .iter()
                        .map(|(k, v)| KeyValue::new(k.clone(), v.clone())),
                )
                .build(),
        )
        .with_reader(reader)
        .with_view(view)
        .build()
}

/// The meter of `provider`, scoped `deltaforge` at `version`.
pub fn meter(provider: &SdkMeterProvider, version: &str) -> Meter {
    provider.meter_with_scope(
        InstrumentationScope::builder(SCOPE)
            .with_version(version.to_string())
            .build(),
    )
}

/// Start exporting per `cfg` and return the recorder to fan out to; export
/// lasts for the life of the process. Must be called inside a Tokio runtime
/// (the gRPC transport needs one).
pub fn install(cfg: &Config) -> Result<OtelRecorder, String> {
    let (provider, recorder) = start(cfg)?;
    PROVIDER
        .set(provider)
        .map_err(|_| "OTLP export is already installed".to_string())?;
    tracing::info!(
        endpoint = %cfg.endpoint,
        protocol = ?cfg.protocol,
        interval_ms = cfg.interval.as_millis() as u64,
        "OTLP metrics export enabled"
    );
    Ok(recorder)
}

/// Request headers as gRPC metadata.
fn grpc_metadata(
    headers: &[(String, String)],
) -> Result<opentelemetry_otlp::tonic_types::metadata::MetadataMap, String> {
    let mut metadata =
        opentelemetry_otlp::tonic_types::metadata::MetadataMap::new();
    for (k, v) in headers {
        let key = k
            .to_ascii_lowercase()
            .parse::<tonic::metadata::MetadataKey<_>>()
            .map_err(|e| format!("OTLP header {k:?}: {e}"))?;
        let value = v.parse().map_err(|e| format!("OTLP header {k:?}: {e}"))?;
        metadata.insert(key, value);
    }
    Ok(metadata)
}

/// TLS for an `https://` gRPC endpoint: the CA file, or else the public
/// CA list, the system CA store and the process CA file; and the client
/// certificate.
fn grpc_tls(
    cfg: &Config,
) -> Result<
    Option<opentelemetry_otlp::tonic_types::transport::ClientTlsConfig>,
    String,
> {
    use opentelemetry_otlp::tonic_types::transport::{
        Certificate, ClientTlsConfig, Identity,
    };
    if !cfg.endpoint.starts_with("https://") {
        return Ok(None);
    }
    let read = |path: &str| {
        std::fs::read(path).map_err(|e| format!("OTLP TLS file {path}: {e}"))
    };
    let tls = cfg.tls.clone().unwrap_or_default();
    let mut config = ClientTlsConfig::new();
    config = match &tls.ca_file {
        Some(ca) => config.ca_certificate(Certificate::from_pem(read(ca)?)),
        None => {
            let extra = match df_tls::default_roots_pem() {
                Ok(Some(bundle)) => bundle,
                Ok(None) => df_tls::system_roots_pem()
                    .map_err(|e| format!("OTLP TLS: {e}"))?,
                Err(e) => return Err(format!("OTLP TLS: {e}")),
            };
            let config = config.with_webpki_roots();
            if extra.is_empty() {
                config
            } else {
                config.ca_certificate(Certificate::from_pem(extra))
            }
        }
    };
    if let (Some(cert), Some(key)) = (&tls.cert_file, &tls.key_file) {
        config = config.identity(Identity::from_pem(read(cert)?, read(key)?));
    }
    Ok(Some(config))
}

/// The blocking HTTP client of an OTLP/HTTP exporter, with the `df-tls`
/// client config, built again when a file of its TLS settings changes
/// (checked every 30 s). A blocking client cannot be built inside the async
/// runtime, so each build runs on a thread of its own.
fn http_client(cfg: &Config) -> Result<ReloadingClient, String> {
    let tls = cfg.tls.clone().unwrap_or_default();
    let timeout = cfg.timeout;
    let files = tls.files();
    let client = df_tls::reload::Reloading::every(
        "otlp",
        files,
        df_tls::reload::CLIENT_CHECK_EVERY,
        move || {
            let mut config =
                df_tls::client_config_of("otlp", &tls.client_tls())
                    .map_err(|e| format!("OTLP TLS: {e}"))?;
            config.alpn_protocols = vec![b"http/1.1".to_vec()];
            std::thread::spawn(move || {
                reqwest::blocking::Client::builder()
                    .tls_backend_preconfigured(config)
                    .timeout(timeout)
                    .build()
            })
            .join()
            .map_err(|_| {
                "OTLP HTTP client: the builder thread panicked".to_string()
            })?
            .map_err(|e| format!("OTLP HTTP client: {e}"))
        },
    )?;
    Ok(ReloadingClient(std::sync::Arc::new(client)))
}

/// The OTLP/HTTP exporter's client: each export uses the current client.
#[derive(Debug, Clone)]
struct ReloadingClient(
    std::sync::Arc<df_tls::reload::Reloading<reqwest::blocking::Client>>,
);

#[async_trait::async_trait]
impl opentelemetry_http::HttpClient for ReloadingClient {
    async fn send_bytes(
        &self,
        request: opentelemetry_http::Request<bytes::Bytes>,
    ) -> Result<
        opentelemetry_http::Response<bytes::Bytes>,
        opentelemetry_http::HttpError,
    > {
        let client = self.0.current();
        client.send_bytes(request).await
    }
}

fn service_version(cfg: &Config) -> String {
    cfg.resource
        .iter()
        .find(|(k, _)| k == "service.version")
        .map(|(_, v)| v.clone())
        .unwrap_or_default()
}

/// The provider exporting per `cfg` and a recorder on it; export stops when
/// the provider is dropped. [`install`] keeps it for the process.
pub fn start(cfg: &Config) -> Result<(SdkMeterProvider, OtelRecorder), String> {
    let exporter = match cfg.protocol {
        Protocol::HttpProtobuf => MetricExporter::builder()
            .with_http()
            .with_http_client(http_client(cfg)?)
            .with_endpoint(cfg.endpoint.clone())
            .with_timeout(cfg.timeout)
            .with_headers(cfg.headers.iter().cloned().collect())
            .with_temporality(Temporality::Cumulative)
            .build(),
        Protocol::Grpc => {
            let mut b = MetricExporter::builder()
                .with_tonic()
                .with_endpoint(cfg.endpoint.clone())
                .with_timeout(cfg.timeout)
                .with_metadata(grpc_metadata(&cfg.headers)?)
                .with_temporality(Temporality::Cumulative);
            if let Some(tls) = grpc_tls(cfg)? {
                b = b.with_tls_config(tls);
            }
            b.build()
        }
    }
    .map_err(|e| format!("OTLP exporter: {e}"))?;
    let provider = provider(
        Counted::new(exporter, cfg.endpoint.clone(), "metrics"),
        cfg.interval,
        &cfg.resource,
    );
    let recorder = OtelRecorder::new(meter(&provider, &service_version(cfg)));
    Ok((provider, recorder))
}

/// The tracer provider exporting per `cfg`, sampling batch traces at
/// `ratio`, with a `queue`-span export queue. Must be called inside a Tokio
/// runtime (the gRPC transport needs one).
pub fn start_traces(
    cfg: &Config,
    ratio: f64,
    queue: usize,
) -> Result<opentelemetry_sdk::trace::SdkTracerProvider, String> {
    let exporter = match cfg.protocol {
        Protocol::HttpProtobuf => opentelemetry_otlp::SpanExporter::builder()
            .with_http()
            .with_http_client(http_client(cfg)?)
            .with_endpoint(cfg.endpoint.clone())
            .with_timeout(cfg.timeout)
            .with_headers(cfg.headers.iter().cloned().collect())
            .build(),
        Protocol::Grpc => {
            let mut b = opentelemetry_otlp::SpanExporter::builder()
                .with_tonic()
                .with_endpoint(cfg.endpoint.clone())
                .with_timeout(cfg.timeout)
                .with_metadata(grpc_metadata(&cfg.headers)?);
            if let Some(tls) = grpc_tls(cfg)? {
                b = b.with_tls_config(tls);
            }
            b.build()
        }
    }
    .map_err(|e| format!("OTLP span exporter: {e}"))?;
    let pending = Arc::new(trace::Pending::default());
    Ok(trace::provider(
        Released {
            inner: Counted::new(exporter, cfg.endpoint.clone(), "traces"),
            pending: pending.clone(),
        },
        pending,
        ratio,
        queue,
        cfg.interval,
        &cfg.resource,
    ))
}

/// Start trace export per `cfg` for the life of the process.
pub fn install_traces(
    cfg: &Config,
    ratio: f64,
    queue: usize,
    slow: std::time::Duration,
) -> Result<(), String> {
    let provider = start_traces(cfg, ratio, queue)?;
    trace::install(
        provider,
        &service_version(cfg),
        trace::OpPolicy { ratio, slow },
    )?;
    tracing::info!(
        endpoint = %cfg.endpoint,
        protocol = ?cfg.protocol,
        batch_ratio = ratio,
        slow_ms = slow.as_millis() as u64,
        "OTLP trace export enabled"
    );
    Ok(())
}

/// A span exporter that releases each exported batch from the queue
/// accounting of [`trace::Bounded`], whatever the outcome.
#[derive(Debug)]
struct Released<E> {
    inner: E,
    pending: Arc<trace::Pending>,
}

impl<E: opentelemetry_sdk::trace::SpanExporter>
    opentelemetry_sdk::trace::SpanExporter for Released<E>
{
    async fn export(
        &self,
        batch: Vec<opentelemetry_sdk::trace::SpanData>,
    ) -> OTelSdkResult {
        let n = batch.len();
        let result = self.inner.export(batch).await;
        self.pending.release(n);
        result
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        self.inner.shutdown_with_timeout(timeout)
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.inner.force_flush()
    }

    fn set_resource(&mut self, resource: &Resource) {
        self.inner.set_resource(resource);
    }
}

/// Export what is pending and stop (on shutdown); a no-op when export is off.
pub fn shutdown() {
    if let Some(p) = PROVIDER.get()
        && let Err(e) = p.shutdown()
    {
        tracing::warn!(error = %e, "OTLP metrics export shutdown failed");
    }
}

/// An exporter that counts outcomes (`deltaforge_otlp_exports_total`,
/// `deltaforge_otlp_export_failures_total{reason}`, both by `signal`) and
/// logs a failure once per streak (the SDK would otherwise stay silent or
/// log every interval).
#[derive(Debug)]
struct Counted<E> {
    inner: E,
    endpoint: String,
    signal: &'static str,
    failing: AtomicBool,
}

impl<E> Counted<E> {
    fn new(inner: E, endpoint: String, signal: &'static str) -> Self {
        Self {
            inner,
            endpoint,
            signal,
            failing: AtomicBool::new(false),
        }
    }

    fn record(&self, result: &OTelSdkResult) {
        let signal = self.signal;
        match result {
            Ok(()) => {
                counter!("deltaforge_otlp_exports_total", "signal" => signal)
                    .increment(1);
                if self.failing.swap(false, Ordering::Relaxed) {
                    tracing::info!(endpoint = %self.endpoint, signal, "OTLP export recovered");
                }
            }
            Err(e) => {
                let reason = match e {
                    OTelSdkError::Timeout(_) => "timeout",
                    _ => "error",
                };
                counter!("deltaforge_otlp_export_failures_total", "signal" => signal, "reason" => reason)
                    .increment(1);
                if !self.failing.swap(true, Ordering::Relaxed) {
                    tracing::warn!(endpoint = %self.endpoint, signal, reason, error = %e, "OTLP export failed; retrying on the next export");
                }
            }
        }
    }
}

impl<E: PushMetricExporter> PushMetricExporter for Counted<E> {
    async fn export(&self, metrics: &ResourceMetrics) -> OTelSdkResult {
        let result = self.inner.export(metrics).await;
        self.record(&result);
        result
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.inner.force_flush()
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        self.inner.shutdown_with_timeout(timeout)
    }

    fn temporality(&self) -> Temporality {
        self.inner.temporality()
    }
}

impl<E: opentelemetry_sdk::trace::SpanExporter>
    opentelemetry_sdk::trace::SpanExporter for Counted<E>
{
    async fn export(
        &self,
        batch: Vec<opentelemetry_sdk::trace::SpanData>,
    ) -> OTelSdkResult {
        let result = self.inner.export(batch).await;
        self.record(&result);
        result
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        self.inner.shutdown_with_timeout(timeout)
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.inner.force_flush()
    }

    fn set_resource(&mut self, resource: &Resource) {
        self.inner.set_resource(resource);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry_sdk::metrics::InMemoryMetricExporter;
    use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};

    /// The bridge on a real SDK pipeline (in-memory exporter, the production
    /// view): cumulative counters, last gauge values, exponential
    /// histograms, labels as attributes, units and descriptions.
    #[test]
    fn the_bridge_exports_cumulative_labelled_series() {
        let exporter = InMemoryMetricExporter::default();
        let provider =
            provider(exporter.clone(), Duration::from_secs(3600), &[]);
        let r = OtelRecorder::new(meter(&provider, "1.0"));
        metrics::with_local_recorder(&r, || {
            metrics::describe_counter!("t_events_total", Unit::Count, "events");
            metrics::counter!("t_events_total", "pipeline" => "a").increment(3);
            metrics::counter!("t_events_total", "pipeline" => "b").increment(1);
            metrics::gauge!("t_lag_seconds", "pipeline" => "a").set(2.5);
            metrics::histogram!("t_latency_seconds").record(0.25);
        });
        provider.force_flush().unwrap();
        metrics::with_local_recorder(&r, || {
            metrics::counter!("t_events_total", "pipeline" => "a").increment(2);
            metrics::gauge!("t_lag_seconds", "pipeline" => "a").decrement(1.5);
            metrics::histogram!("t_latency_seconds").record(4.0);
        });
        provider.force_flush().unwrap();

        let exports = exporter.get_finished_metrics().unwrap();
        let last = exports.last().unwrap();
        let scope = last.scope_metrics().next().unwrap();
        assert_eq!(scope.scope().name(), "deltaforge");
        assert_eq!(scope.scope().version(), Some("1.0"));
        let find = |name: &str| {
            scope
                .metrics()
                .find(|m| m.name() == name)
                .unwrap_or_else(|| panic!("{name} missing"))
        };

        let events = find("t_events_total");
        assert_eq!((events.unit(), events.description()), ("1", "events"));
        let AggregatedMetrics::U64(MetricData::Sum(sum)) = events.data() else {
            panic!("sum")
        };
        assert!(sum.is_monotonic());
        assert_eq!(sum.temporality(), Temporality::Cumulative);
        let mut points: Vec<_> = sum
            .data_points()
            .map(|p| {
                (
                    p.attributes()
                        .map(|a| a.value.to_string())
                        .collect::<Vec<_>>(),
                    p.value(),
                )
            })
            .collect();
        points.sort();
        assert_eq!(
            points,
            [(vec!["a".to_string()], 5), (vec!["b".to_string()], 1)]
        );

        let AggregatedMetrics::F64(MetricData::Gauge(g)) =
            find("t_lag_seconds").data()
        else {
            panic!("gauge")
        };
        assert_eq!(g.data_points().next().unwrap().value(), 1.0);

        let AggregatedMetrics::F64(MetricData::ExponentialHistogram(h)) =
            find("t_latency_seconds").data()
        else {
            panic!("exponential histogram")
        };
        assert_eq!(h.temporality(), Temporality::Cumulative);
        let p = h.data_points().next().unwrap();
        assert_eq!(
            (p.count(), p.sum(), p.min(), p.max()),
            (2, 4.25, Some(0.25), Some(4.0))
        );
    }

    /// Past the SDK default of 2,000 label sets nothing folds into the
    /// overflow series: a large fleet keeps every series.
    #[test]
    fn a_large_fleet_keeps_every_series() {
        let exporter = InMemoryMetricExporter::default();
        let provider =
            provider(exporter.clone(), Duration::from_secs(3600), &[]);
        let r = OtelRecorder::new(meter(&provider, "1.0"));
        metrics::with_local_recorder(&r, || {
            for i in 0..5_000 {
                metrics::counter!("t_tables_total", "table" => format!("t{i}"))
                    .increment(1);
            }
        });
        provider.force_flush().unwrap();
        let exports = exporter.get_finished_metrics().unwrap();
        let m = exports[0]
            .scope_metrics()
            .next()
            .unwrap()
            .metrics()
            .find(|m| m.name() == "t_tables_total")
            .unwrap();
        let AggregatedMetrics::U64(MetricData::Sum(sum)) = m.data() else {
            panic!("sum")
        };
        assert_eq!(sum.data_points().count(), 5_000);
        assert!(sum.data_points().all(|p| {
            p.attributes()
                .all(|a| a.key.as_str() != "otel.metric.overflow")
        }));
    }
}
