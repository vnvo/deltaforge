//! HTTP/Webhook sink — delivers CDC events via HTTP POST/PUT to any URL.
//!
//! Supports dynamic URL templates, custom headers with env var expansion,
//! batch mode (JSON array), and retry with exponential backoff on 5xx/network errors.

use std::borrow::Cow;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use async_trait::async_trait;
use common::retry::{RetryOutcome, RetryPolicy, retry_async};
use common::routing::CompiledTemplate;
use deltaforge_config::HttpSinkCfg;
use deltaforge_core::encoding::EncodingType;
use deltaforge_core::encoding::avro::{AvroEncoder, SourceSchemaProvider};
use deltaforge_core::envelope::Envelope;
use deltaforge_core::{BatchResult, Event, Sink, SinkError, SinkResult};
use metrics::counter;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, instrument, warn};

/// Default timeout for individual HTTP requests.
const DEFAULT_SEND_TIMEOUT: Duration = Duration::from_secs(10);
/// Default timeout for batch operations.
const DEFAULT_BATCH_TIMEOUT: Duration = Duration::from_secs(30);
/// Default timeout for TCP connection establishment.
const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

pub struct HttpSink {
    id: String,
    pipeline: String,
    /// Built again when a certificate file of the `tls` block changes.
    client: Arc<df_tls::reload::Reloading<reqwest::Client>>,
    url: String,
    url_template: CompiledTemplate,
    method: reqwest::Method,
    headers: reqwest::header::HeaderMap,
    /// The headers of a raw payload (the outbox `raw_payload`: JSON): the
    /// encoding's default content type is `application/json` there. A
    /// configured content type is kept.
    raw_headers: reqwest::header::HeaderMap,
    batch_mode: bool,
    envelope: Box<dyn Envelope>,
    /// Native-JSON rendering settings (`json_wide_integers`).
    json_opts: deltaforge_core::NativeOpts,
    avro_encoder: Option<AvroEncoder>,
    /// Avro or Protobuf: a column the source did not send has no value.
    complete_rows: bool,
    required: bool,
    send_timeout: Duration,
    batch_timeout: Duration,
    cancel: CancellationToken,
}

impl HttpSink {
    #[instrument(skip_all, fields(sink_id = %cfg.id, url = %cfg.url))]
    pub fn new(
        cfg: &HttpSinkCfg,
        cancel: CancellationToken,
        pipeline: &str,
        source_schemas: Option<Arc<dyn SourceSchemaProvider>>,
        creds: &crate::ResolvedSinkCreds,
    ) -> anyhow::Result<Self> {
        let connect_timeout = cfg
            .connect_timeout_secs
            .map(|s| Duration::from_secs(s as u64))
            .unwrap_or(DEFAULT_CONNECT_TIMEOUT);

        let send_timeout = cfg
            .send_timeout_secs
            .map(|s| Duration::from_secs(s as u64))
            .unwrap_or(DEFAULT_SEND_TIMEOUT);

        let batch_timeout = cfg
            .batch_timeout_secs
            .map(|s| Duration::from_secs(s as u64))
            .unwrap_or(DEFAULT_BATCH_TIMEOUT);

        // The reqwest client (connection pooling, timeouts), built again
        // when a certificate file changes: requests in flight finish on the
        // old client.
        let client = df_tls::reload::http_client(
            &format!("sink {}", cfg.id),
            &cfg.url,
            cfg.tls.as_ref(),
            move |config| {
                reqwest::Client::builder()
                    .use_preconfigured_tls(config)
                    // A redirect is a failure: following a 301/302/303 turns
                    // the request into a GET without its body, and its 2xx
                    // would acknowledge a payload the target never got.
                    .redirect(reqwest::redirect::Policy::none())
                    .connect_timeout(connect_timeout)
                    .timeout(send_timeout)
                    .pool_max_idle_per_host(10)
                    .build()
                    .map_err(|e| format!("failed to build HTTP client: {e}"))
            },
        )
        .map_err(|e| anyhow::anyhow!("{e}"))?;
        let client = Arc::new(client);

        // Parse URL template.
        let url_template = CompiledTemplate::parse(&cfg.url)
            .map_err(|e| anyhow::anyhow!("invalid URL template: {e}"))?;

        if !url_template.is_static() {
            info!(
                id = %cfg.id,
                template = %cfg.url,
                "URL uses dynamic routing template"
            );
        }

        // Parse HTTP method.
        let method = cfg.method.parse::<reqwest::Method>().map_err(|e| {
            anyhow::anyhow!("invalid HTTP method '{}': {e}", cfg.method)
        })?;

        let envelope_type = cfg.envelope.to_envelope_type();
        let encoding_type = cfg.encoding.to_encoding_type();
        if cfg.batch_mode && encoding_type != EncodingType::Json {
            anyhow::bail!(
                "HTTP sink '{}': batch_mode sends one JSON array and needs \
                 `encoding: json` ({} records are not JSON)",
                cfg.id,
                encoding_type.name()
            );
        }

        // Build static headers with env var expansion: the encoding's
        // content type unless the headers set one.
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert(
            reqwest::header::CONTENT_TYPE,
            reqwest::header::HeaderValue::from_static(
                encoding_type.content_type(),
            ),
        );
        for (key, value) in &cfg.headers {
            // Expand ${ENV_VAR} in header values.
            let expanded =
                shellexpand::env(value).unwrap_or(Cow::Borrowed(value));
            let header_name =
                key.parse::<reqwest::header::HeaderName>().map_err(|e| {
                    anyhow::anyhow!("invalid header name '{key}': {e}")
                })?;
            let header_value = expanded
                .parse::<reqwest::header::HeaderValue>()
                .map_err(|e| {
                    anyhow::anyhow!("invalid header value for '{key}': {e}")
                })?;
            headers.insert(header_name, header_value);
        }
        // Merge resolved header references (protected runtime values). A name cannot
        // collide with an inline header (rejected during resolution).
        for (key, value) in creds.iter() {
            let header_name =
                key.parse::<reqwest::header::HeaderName>().map_err(|e| {
                    anyhow::anyhow!("invalid header name '{key}': {e}")
                })?;
            let header_value =
                value.parse::<reqwest::header::HeaderValue>().map_err(|e| {
                    anyhow::anyhow!("invalid header value for '{key}': {e}")
                })?;
            headers.insert(header_name, header_value);
        }

        let avro_encoder = if let Some((registry, format)) =
            cfg.encoding.registry()
        {
            let deltaforge_config::RegistryEncodingCfg {
                schema_registry_url,
                subject_strategy,
                username,
                password,
                schema_cache_bytes,
                schema_registry_tls,
                ..
            } = registry;
            use deltaforge_config::SubjectStrategy as CfgStrategy;
            use deltaforge_core::encoding::avro::SubjectStrategy as CoreStrategy;

            let strategy = match subject_strategy {
                CfgStrategy::TopicName => CoreStrategy::TopicName,
                CfgStrategy::RecordName => CoreStrategy::RecordName,
                CfgStrategy::TopicRecordName => CoreStrategy::TopicRecordName,
            };

            Some(
                AvroEncoder::with_source_schemas(
                    schema_registry_url,
                    strategy,
                    creds.schema_registry_username().or(username.as_deref()),
                    creds.schema_registry_password().or(password.as_deref()),
                    source_schemas,
                    schema_registry_tls.as_ref(),
                )
                .context("creating Avro encoder")?
                .with_format(crate::registry_format(format))
                .with_envelope((&envelope_type).into())
                .with_schema_cache(
                    Some(schema_cache_bytes.unwrap_or_else(
                        deltaforge_core::encoding::avro_cache::default_schema_cache_bytes,
                    )),
                    Some((pipeline, cfg.id.as_str())),
                ),
            )
        } else {
            None
        };

        info!(
            url = %cfg.url,
            method = %cfg.method,
            batch_mode = cfg.batch_mode,
            headers = cfg.headers.len(),
            envelope = %envelope_type.name(),
            encoding = encoding_type.name(),
            send_timeout_ms = send_timeout.as_millis(),
            "http sink created"
        );

        let configured_type = cfg
            .headers
            .keys()
            .map(String::as_str)
            .chain(creds.iter().map(|(k, _)| k))
            .any(|k| k.eq_ignore_ascii_case("content-type"));
        let mut raw_headers = headers.clone();
        if !configured_type {
            raw_headers.insert(
                reqwest::header::CONTENT_TYPE,
                reqwest::header::HeaderValue::from_static("application/json"),
            );
        }

        Ok(Self {
            id: cfg.id.clone(),
            pipeline: pipeline.to_string(),
            client,
            url: cfg.url.clone(),
            url_template,
            method,
            headers,
            raw_headers,
            batch_mode: cfg.batch_mode,
            envelope: envelope_type.build(),
            json_opts: deltaforge_core::NativeOpts {
                wide_integers: cfg.json_wide_integers,
            },
            avro_encoder,
            complete_rows: encoding_type != EncodingType::Json,
            required: cfg.required.unwrap_or(true),
            send_timeout,
            batch_timeout,
            cancel,
        })
    }

    fn resolve_url(&self, event: &Event) -> SinkResult<String> {
        // Check event routing override.
        if let Some(t) =
            event.routing.as_ref().and_then(|r| r.effective_topic())
        {
            return Ok(t.to_string());
        }
        // Fast path: static URL.
        if self.url_template.is_static() {
            return Ok(self.url.clone());
        }
        // Resolve template against event JSON.
        let event_json = crate::payload::RouteView::new(event);
        self.url_template.resolve_strict(&event_json).map_err(|e| {
            SinkError::Routing {
                details: e.to_string().into(),
            }
        })
    }

    fn serialize_event(&self, event: &Event) -> SinkResult<Vec<u8>> {
        // Outbox raw mode: write event.after directly.
        if event.routing.as_ref().is_some_and(|r| r.raw_payload) {
            return crate::payload::raw_payload(
                event,
                self.json_opts,
                &self.id,
            );
        }
        // Wrap with envelope and encode.
        crate::payload::native_json(
            self.envelope.as_ref(),
            event,
            self.json_opts,
            &self.id,
        )
    }

    /// Serialize event using Avro encoding (async — requires Schema Registry).
    async fn serialize_event_avro(
        &self,
        event: &Event,
        dest: &str,
    ) -> SinkResult<Vec<u8>> {
        let encoder = self
            .avro_encoder
            .as_ref()
            .expect("avro_encoder must be set");

        if event.routing.as_ref().is_some_and(|r| r.raw_payload) {
            return crate::payload::raw_payload(
                event,
                self.json_opts,
                &self.id,
            );
        }

        // A DDL event is its own record under the topic's DDL subject,
        // never a row of the envelope's row schema.
        if event.ddl.is_some() {
            let bytes = encoder
                .encode_ddl(dest, event)
                .await
                .map_err(|e| e.into_sink_error_for(&self.id))?;
            return Ok(bytes.to_vec());
        }

        let envelope =
            self.envelope.wrap(event, self.json_opts).map_err(|e| {
                deltaforge_core::encoding::EncodingError::from(e)
                    .into_sink_error_for(&self.id)
            })?;

        let bytes = encoder
            .encode_event(dest, event, &envelope)
            .await
            .map_err(|e| e.into_sink_error_for(&self.id))?;

        Ok(bytes.to_vec())
    }

    /// Serialize event, choosing JSON or Avro path.
    async fn encode_event(
        &self,
        event: &Event,
        dest: &str,
    ) -> SinkResult<Vec<u8>> {
        if self.avro_encoder.is_some() {
            self.serialize_event_avro(event, dest).await
        } else {
            self.serialize_event(event)
        }
    }

    /// Send a single HTTP request with the given body to the given URL.
    async fn do_send(
        &self,
        url: &str,
        body: Vec<u8>,
        raw: bool,
    ) -> Result<(), HttpRetryError> {
        let headers = if raw {
            &self.raw_headers
        } else {
            &self.headers
        };
        let resp = self
            .client
            .current()
            .request(self.method.clone(), url)
            .headers(headers.clone())
            .body(body)
            .send()
            .await
            .map_err(|e| {
                if let Some(why) = df_tls::tls_failure(&e) {
                    HttpRetryError::Tls(why)
                } else if e.is_connect() {
                    HttpRetryError::Connect(e.to_string())
                } else if e.is_timeout() {
                    HttpRetryError::Timeout
                } else {
                    HttpRetryError::Network(e.to_string())
                }
            })?;

        let status = resp.status();
        if status.is_success() {
            return Ok(());
        }

        let body = resp.text().await.unwrap_or_default();
        let msg = format!("{status}: {body}");

        match status.as_u16() {
            300..=399 => Err(HttpRetryError::Permanent(format!(
                "{msg} (a redirect is not followed: set `url` to the target)"
            ))),
            401 | 403 => Err(HttpRetryError::Auth(msg)),
            408 | 429 => Err(HttpRetryError::Retryable(msg)),
            s if s >= 500 => Err(HttpRetryError::Retryable(msg)),
            _ => Err(HttpRetryError::Permanent(msg)),
        }
    }
}

/// The events' payloads grouped by resolved URL, in the order each URL first
/// appears, each group in event order.
fn group_by_url(serialized: &[(String, Vec<u8>)]) -> Vec<(String, Vec<&[u8]>)> {
    let mut groups: Vec<(String, Vec<&[u8]>)> = Vec::new();
    for (url, payload) in serialized {
        match groups.iter_mut().find(|(u, _)| u == url) {
            Some((_, g)) => g.push(payload.as_slice()),
            None => groups.push((url.clone(), vec![payload.as_slice()])),
        }
    }
    groups
}

/// The batch-mode body: the events' JSON payloads as one JSON array, each
/// payload's bytes as they are (never parsed and written again, which would
/// change numbers beyond 64 bits and drop a payload that does not parse).
fn json_array<'p>(payloads: impl Iterator<Item = &'p [u8]>) -> Vec<u8> {
    let mut body = Vec::with_capacity(256);
    body.push(b'[');
    for (i, payload) in payloads.enumerate() {
        if i > 0 {
            body.push(b',');
        }
        body.extend_from_slice(payload);
    }
    body.push(b']');
    body
}

#[async_trait]
impl Sink for HttpSink {
    /// Avro and Protobuf carry no value for a column the source did not
    /// send.
    fn requires_complete_rows(&self) -> bool {
        self.complete_rows
    }

    /// Nothing is buffered after an acknowledged batch: every request of an acknowledged batch returned 2xx before `send_batch` returned, and a
    /// barrier is delivered only after every earlier batch was acknowledged.
    /// This sink keeps no watermark of its own.
    async fn barrier(
        &self,
        _kind: &deltaforge_core::BarrierKind,
        _ctx: &deltaforge_core::SinkBatchContext,
    ) -> SinkResult<()> {
        Ok(())
    }

    fn id(&self) -> &str {
        &self.id
    }

    fn required(&self) -> bool {
        self.required
    }

    #[instrument(skip_all, fields(sink_id = %self.id))]
    async fn send(&self, event: &Event) -> SinkResult<()> {
        let url = self.resolve_url(event)?;
        let payload = self.encode_event(event, &url).await?;
        let raw = event.routing.as_ref().is_some_and(|r| r.raw_payload);

        let policy = RetryPolicy::new(
            Duration::from_millis(100),
            Duration::from_secs(10),
            0.2,
            Some(3),
        );

        let result = retry_async(
            |attempt| {
                let url = url.clone();
                let payload = payload.clone();
                async move {
                    debug!(attempt, url = %url, "sending event via HTTP");
                    self.do_send(&url, payload, raw).await
                }
            },
            |e| e.is_retryable(),
            self.send_timeout,
            policy,
            &self.cancel,
            "http_send",
        )
        .await;

        match result {
            Ok(_) => {
                counter!(
                    "deltaforge_sink_bytes_total",
                    "pipeline" => self.pipeline.clone(),
                    "sink" => self.id.clone(),
                )
                .increment(payload.len() as u64);
                debug!("event sent via HTTP");
                Ok(())
            }
            Err(outcome) => Err(outcome_to_sink_error(outcome)),
        }
    }

    #[instrument(skip_all, fields(sink_id = %self.id, count = events.len()))]
    async fn send_batch(&self, events: &[Event]) -> SinkResult<BatchResult> {
        if events.is_empty() {
            return Ok(BatchResult::ok());
        }

        // Pre-serialize with resolved URLs.
        let mut serialized: Vec<(String, Vec<u8>)> =
            Vec::with_capacity(events.len());
        let mut dlq_failures: Vec<(usize, SinkError)> = Vec::new();
        let mut raw_flags: Vec<bool> = Vec::with_capacity(events.len());

        // The Avro schemas the batch needs and the cache lacks, resolved
        // several at a time before the batch is encoded in order.
        if let Some(encoder) = self.avro_encoder.as_ref() {
            encoder
                .resolve_ahead(
                    events
                        .iter()
                        .filter(|e| {
                            !e.routing.as_ref().is_some_and(|r| r.raw_payload)
                        })
                        .filter_map(|e| {
                            self.resolve_url(e).ok().map(|d| (d, e))
                        }),
                )
                .await;
        }

        for (i, e) in events.iter().enumerate() {
            let prepared = async {
                let url = self.resolve_url(e)?;
                let payload = self.encode_event(e, &url).await?;
                Ok::<_, SinkError>((url, payload))
            }
            .await;
            match prepared {
                Ok(prepared) => {
                    serialized.push(prepared);
                    raw_flags.push(
                        e.routing.as_ref().is_some_and(|r| r.raw_payload),
                    );
                }
                Err(e) if e.is_dlq_eligible() => {
                    counter!(
                        "deltaforge_sink_routing_errors_total",
                        "pipeline" => self.pipeline.clone(),
                        "sink" => self.id.clone(),
                        "kind" => e.kind(),
                    )
                    .increment(1);
                    dlq_failures.push((i, e));
                }
                Err(e) => {
                    counter!(
                        "deltaforge_sink_routing_errors_total",
                        "pipeline" => self.pipeline.clone(),
                        "sink" => self.id.clone(),
                        "kind" => e.kind(),
                    )
                    .increment(1);
                    return Err(e);
                }
            }
        }

        if serialized.is_empty() {
            return Ok(BatchResult { dlq_failures });
        }

        if self.batch_mode {
            // Batch mode: one JSON array per resolved URL (a URL template
            // routes events to different URLs), in the order each URL first
            // appears; each URL's events keep their order.
            let policy = RetryPolicy::new(
                Duration::from_millis(200),
                Duration::from_secs(15),
                0.2,
                Some(3),
            );
            for (url, payloads) in group_by_url(&serialized) {
                let array_body = json_array(payloads.iter().copied());
                let event_count = payloads.len();
                let result = retry_async(
                    |attempt| {
                        let url = url.clone();
                        let body = array_body.clone();
                        async move {
                            debug!(
                                attempt,
                                count = event_count,
                                "sending batch via HTTP"
                            );
                            self.do_send(&url, body, false).await
                        }
                    },
                    |e| e.is_retryable(),
                    self.batch_timeout,
                    policy.clone(),
                    &self.cancel,
                    "http_batch",
                )
                .await;
                if let Err(outcome) = result {
                    return Err(outcome_to_sink_error(outcome));
                }
            }
            let total_bytes: u64 =
                serialized.iter().map(|(_, p)| p.len() as u64).sum();
            counter!(
                "deltaforge_sink_bytes_total",
                "pipeline" => self.pipeline.clone(),
                "sink" => self.id.clone(),
            )
            .increment(total_bytes);
            debug!(
                count = events.len(),
                dlq_failures = dlq_failures.len(),
                "batch sent via HTTP"
            );
            Ok(BatchResult { dlq_failures })
        } else {
            // Per-event mode: send each event individually.
            let policy = RetryPolicy::new(
                Duration::from_millis(100),
                Duration::from_secs(10),
                0.2,
                Some(3),
            );

            for ((url, payload), &raw) in serialized.iter().zip(&raw_flags) {
                let url = url.clone();
                let payload = payload.clone();
                let result = retry_async(
                    |attempt| {
                        let url = url.clone();
                        let payload = payload.clone();
                        async move {
                            debug!(attempt, "sending event via HTTP");
                            self.do_send(&url, payload, raw).await
                        }
                    },
                    |e| e.is_retryable(),
                    self.send_timeout,
                    policy.clone(),
                    &self.cancel,
                    "http_send",
                )
                .await;

                if let Err(outcome) = result {
                    return Err(outcome_to_sink_error(outcome));
                }
            }

            let total_bytes: u64 =
                serialized.iter().map(|(_, p)| p.len() as u64).sum();
            counter!(
                "deltaforge_sink_bytes_total",
                "pipeline" => self.pipeline.clone(),
                "sink" => self.id.clone(),
            )
            .increment(total_bytes);
            debug!(
                count = events.len(),
                dlq_failures = dlq_failures.len(),
                "batch sent via HTTP (per-event)"
            );
            Ok(BatchResult { dlq_failures })
        }
    }
}

// =============================================================================
// Error handling
// =============================================================================

#[derive(Debug, Clone)]
enum HttpRetryError {
    /// A TLS failure: not retried, the sink stops.
    Tls(String),
    Connect(String),
    Timeout,
    Network(String),
    Auth(String),
    Retryable(String),
    Permanent(String),
}

impl HttpRetryError {
    fn is_retryable(&self) -> bool {
        matches!(
            self,
            Self::Connect(_)
                | Self::Timeout
                | Self::Network(_)
                | Self::Retryable(_)
        )
    }
}

impl std::fmt::Display for HttpRetryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Tls(msg) => write!(f, "TLS failure: {msg}"),
            Self::Connect(msg) => write!(f, "connection error: {msg}"),
            Self::Timeout => write!(f, "request timed out"),
            Self::Network(msg) => write!(f, "network error: {msg}"),
            Self::Auth(msg) => write!(f, "auth error: {msg}"),
            Self::Retryable(msg) => write!(f, "retryable error: {msg}"),
            Self::Permanent(msg) => write!(f, "permanent error: {msg}"),
        }
    }
}

fn outcome_to_sink_error(outcome: RetryOutcome<HttpRetryError>) -> SinkError {
    match outcome {
        RetryOutcome::Cancelled => {
            SinkError::Other(anyhow::anyhow!("operation cancelled"))
        }
        RetryOutcome::Timeout { action } => SinkError::Backpressure {
            details: format!("timeout: {action}").into(),
        },
        RetryOutcome::Exhausted {
            attempts,
            last_error,
        } => match &last_error {
            HttpRetryError::Auth(msg) => SinkError::Auth {
                details: msg.clone().into(),
            },
            _ => SinkError::Connect {
                details: format!(
                    "exhausted after {attempts} attempts: {last_error}"
                )
                .into(),
            },
        },
        RetryOutcome::Failed(e) => match &e {
            HttpRetryError::Tls(msg) => SinkError::Fatal {
                details: format!("http sink TLS failure: {msg}").into(),
            },
            HttpRetryError::Auth(msg) => SinkError::Auth {
                details: msg.clone().into(),
            },
            HttpRetryError::Permanent(msg) => SinkError::Connect {
                details: msg.clone().into(),
            },
            _ => SinkError::Connect {
                details: e.to_string().into(),
            },
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A `protobuf` sink encodes with the registry's Protobuf schema (an
    /// inferred one here) and needs complete rows.
    #[tokio::test]
    async fn a_protobuf_sink_writes_the_protobuf_wire_format() {
        use deltaforge_core::Sink as _;
        let (url, seen) = crate::test_registry::start().await;
        let cfg: HttpSinkCfg = serde_json::from_value(serde_json::json!({
            "id": "h", "url": "http://127.0.0.1:1/orders",
            "encoding": {"type": "protobuf", "schema_registry_url": url}
        }))
        .unwrap();
        let sink = HttpSink::new(
            &cfg,
            CancellationToken::new(),
            "p",
            None,
            &crate::ResolvedSinkCreds::default(),
        )
        .unwrap();
        assert!(sink.requires_complete_rows());
        let bytes = sink
            .encode_event(&crate::test_registry::row_event(), "orders")
            .await
            .unwrap();
        crate::test_registry::assert_protobuf(&seen, &bytes);
    }

    /// A server that records each request (path, body) and answers with
    /// `status` (and `Location: /elsewhere` for a 3xx).
    async fn recording_server(
        status: u16,
    ) -> (
        String,
        std::sync::Arc<std::sync::Mutex<Vec<(String, String)>>>,
    ) {
        use axum::{Router, extract::Request, response::IntoResponse};
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let s = seen.clone();
        let app = Router::new().fallback(move |req: Request| {
            let s = s.clone();
            async move {
                let path = req.uri().path().to_string();
                let body = axum::body::to_bytes(req.into_body(), usize::MAX)
                    .await
                    .unwrap();
                s.lock()
                    .unwrap()
                    .push((path, String::from_utf8_lossy(&body).into_owned()));
                let code = axum::http::StatusCode::from_u16(status).unwrap();
                (code, [("location", "/elsewhere")]).into_response()
            }
        });
        let listener =
            tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (url, seen)
    }

    fn event_for(table: &str, id: i64) -> Event {
        let mut e = crate::test_registry::row_event();
        e.source.table = table.into();
        e.after = Some(deltaforge_core::canonical::fixture::row(
            serde_json::json!({"id": id}),
        ));
        e
    }

    /// Batch mode with a URL template: one request per resolved URL, each
    /// with only its own events, in order.
    #[tokio::test]
    async fn batch_mode_sends_each_url_its_own_events() {
        use deltaforge_core::Sink as _;
        let (url, seen) = recording_server(200).await;
        let sink = sink_of(serde_json::json!({
            "id": "h", "url": format!("{url}/${{source.table}}"),
            "batch_mode": true
        }))
        .unwrap();
        let events = [event_for("a", 1), event_for("b", 2), event_for("a", 3)];
        sink.send_batch(&events).await.unwrap();
        let seen = seen.lock().unwrap().clone();
        assert_eq!(seen.len(), 2, "{seen:?}");
        let ids = |body: &str| -> Vec<i64> {
            let v: serde_json::Value = serde_json::from_str(body).unwrap();
            v.as_array()
                .unwrap()
                .iter()
                .map(|e| e["after"]["id"].as_i64().unwrap())
                .collect()
        };
        assert_eq!(seen[0].0, "/a");
        assert_eq!(ids(&seen[0].1), [1, 3]);
        assert_eq!(seen[1].0, "/b");
        assert_eq!(ids(&seen[1].1), [2]);
    }

    /// A redirect is a failure (not followed): a 302 never acknowledges.
    #[tokio::test]
    async fn a_redirect_is_not_an_acknowledgement() {
        use deltaforge_core::Sink as _;
        let (url, seen) = recording_server(302).await;
        for batch_mode in [false, true] {
            let sink = sink_of(serde_json::json!({
                "id": "h", "url": format!("{url}/in"), "batch_mode": batch_mode
            }))
            .unwrap();
            let e = sink.send_batch(&[event_for("a", 1)]).await.unwrap_err();
            assert!(e.to_string().contains("redirect"), "{e}");
        }
        assert!(
            seen.lock().unwrap().iter().all(|(p, _)| p == "/in"),
            "the redirect was followed"
        );
    }

    fn sink_of(cfg: serde_json::Value) -> anyhow::Result<HttpSink> {
        let cfg: HttpSinkCfg = serde_json::from_value(cfg).unwrap();
        HttpSink::new(
            &cfg,
            CancellationToken::new(),
            "p",
            None,
            &crate::ResolvedSinkCreds::default(),
        )
    }

    /// The `Content-Type` follows the encoding; a configured one wins.
    /// Avro, as Protobuf, needs complete rows.
    #[test]
    fn the_content_type_follows_the_encoding() {
        use deltaforge_core::Sink as _;
        let content_type = |encoding: serde_json::Value, headers| {
            let sink = sink_of(serde_json::json!({
                "id": "h", "url": "http://127.0.0.1:1/orders",
                "encoding": encoding, "headers": headers
            }))
            .unwrap();
            let ct = sink.headers[reqwest::header::CONTENT_TYPE]
                .to_str()
                .unwrap()
                .to_string();
            (ct, sink.requires_complete_rows())
        };
        let registry = |kind: &str| serde_json::json!({"type": kind, "schema_registry_url": "http://127.0.0.1:1"});
        let none = serde_json::json!({});
        assert_eq!(
            content_type(serde_json::json!({"type": "json"}), none.clone()),
            ("application/json".into(), false)
        );
        assert_eq!(
            content_type(registry("avro"), none.clone()),
            ("application/avro".into(), true)
        );
        assert_eq!(
            content_type(registry("protobuf"), none),
            ("application/x-protobuf".into(), true)
        );
        assert_eq!(
            content_type(
                registry("avro"),
                serde_json::json!({"content-type": "application/vnd.x+avro"})
            ),
            ("application/vnd.x+avro".into(), true)
        );
    }

    /// A raw payload (outbox `raw_payload`) is JSON: its content type is
    /// `application/json` on an Avro or Protobuf sink, unless a content
    /// type is configured.
    #[test]
    fn a_raw_payload_is_sent_as_json() {
        let registry = |kind: &str| serde_json::json!({"type": kind, "schema_registry_url": "http://127.0.0.1:1"});
        let ct = |m: &reqwest::header::HeaderMap| {
            m[reqwest::header::CONTENT_TYPE]
                .to_str()
                .unwrap()
                .to_string()
        };
        for kind in ["avro", "protobuf"] {
            let sink = sink_of(serde_json::json!({
                "id": "h", "url": "http://127.0.0.1:1/o", "encoding": registry(kind)
            }))
            .unwrap();
            assert_eq!(ct(&sink.raw_headers), "application/json");
            assert_ne!(ct(&sink.headers), "application/json");
        }
        let sink = sink_of(serde_json::json!({
            "id": "h", "url": "http://127.0.0.1:1/o", "encoding": registry("avro"),
            "headers": {"Content-Type": "application/vnd.x+avro"}
        }))
        .unwrap();
        assert_eq!(ct(&sink.raw_headers), "application/vnd.x+avro");
    }

    /// Batch mode sends one JSON array: a binary encoding is refused at
    /// start (its records are not JSON).
    #[test]
    fn batch_mode_needs_the_json_encoding() {
        for kind in ["avro", "protobuf"] {
            let err = sink_of(serde_json::json!({
                "id": "h", "url": "http://127.0.0.1:1/orders",
                "batch_mode": true,
                "encoding": {"type": kind, "schema_registry_url": "http://127.0.0.1:1"}
            }))
            .err()
            .unwrap_or_else(|| panic!("{kind} with batch_mode built"));
            assert!(err.to_string().contains("batch_mode"), "{err}");
        }
    }

    /// The batch body holds every payload's bytes as they are: a number
    /// beyond 64 bits and a number's form are kept exactly.
    #[test]
    fn the_batch_body_keeps_every_payload_exactly() {
        let payloads: [&[u8]; 2] = [
            br#"{"d":123456789012345678901234567890,"f":1.50}"#,
            br#"{"x":"y"}"#,
        ];
        assert_eq!(
            json_array(payloads.iter().copied()),
            br#"[{"d":123456789012345678901234567890,"f":1.50},{"x":"y"}]"#
        );
        assert_eq!(json_array(std::iter::empty()), b"[]");
    }
}
