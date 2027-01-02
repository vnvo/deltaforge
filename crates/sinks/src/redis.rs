//! Redis Streams sink implementation.
//!
//! This sink writes CDC events to Redis Streams using pipelining for
//! efficient batch operations.
//!
//! # Features
//!
//! - **Connection pooling**: Maintains a persistent multiplexed connection
//! - **Automatic reconnection**: Exponential backoff with jitter on failures
//! - **Pipelining**: Batch operations use Redis pipelines for single round-trip
//! - **Graceful shutdown**: Respects cancellation tokens during operations
//! - **Configurable envelope**: Native, Debezium, or CloudEvents
//! - **Configurable encoding**: JSON or Avro (Confluent Schema Registry)
//!
//! # Configuration
//!
//! ```yaml
//! sinks:
//!   - redis:
//!       id: redis-events
//!       uri: redis://localhost:6379
//!       stream: deltaforge-events
//!       envelope: native            # native | debezium | cloudevents
//!       encoding: json              # or: avro
//!       required: true
//!       send_timeout_secs: 5        # Per-message timeout
//!       batch_timeout_secs: 30      # Batch pipeline timeout
//!       connect_timeout_secs: 10    # Connection establishment timeout
//! ```

use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use async_trait::async_trait;
use common::CompiledTemplate;
use common::{RetryOutcome, RetryPolicy, redact_url_password, retry_async};
use deltaforge_config::RedisSinkCfg;
use deltaforge_core::encoding::EncodingType;
use deltaforge_core::encoding::avro::{AvroEncoder, SourceSchemaProvider};
use deltaforge_core::envelope::Envelope;
use deltaforge_core::{BatchResult, Event, Sink, SinkError, SinkResult};
use metrics::counter;
use redis::IntoConnectionInfo;
use redis::aio::MultiplexedConnection;
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, instrument, warn};

// =============================================================================
// Constants
// =============================================================================

/// Default timeout for individual send operations.
const DEFAULT_SEND_TIMEOUT: Duration = Duration::from_secs(5);

/// Default timeout for batch pipeline operations.
const DEFAULT_BATCH_TIMEOUT: Duration = Duration::from_secs(30);

/// Default timeout for connection establishment.
const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

// =============================================================================
// Redis Sink
// =============================================================================

/// Redis Streams sink with connection pooling and retry logic.
pub struct RedisSink {
    id: String,
    pipeline: String,
    cfg: RedisSinkCfg,
    endpoint: Endpoint,

    stream: String, // static fallback
    stream_template: CompiledTemplate,
    key_template: Option<CompiledTemplate>,

    /// Envelope for wrapping events (Native, Debezium, CloudEvents)
    envelope: Box<dyn Envelope>,
    /// Native-JSON rendering settings (`json_wide_integers`).
    json_opts: deltaforge_core::NativeOpts,
    /// Encoding type (currently just JSON)
    #[allow(dead_code)]
    encoding: EncodingType,
    /// Avro encoder (present when encoding is Avro)
    avro_encoder: Option<AvroEncoder>,
    /// Cached multiplexed connection with RwLock for interior mutability.
    /// Using Option to allow lazy initialization and reconnection.
    conn: RwLock<Option<MultiplexedConnection>>,
    /// Cancellation token for graceful shutdown.
    cancel: CancellationToken,
    /// Timeouts (extracted from config or defaults).
    send_timeout: Duration,
    batch_timeout: Duration,
    connect_timeout: Duration,
}

impl RedisSink {
    /// Create a new Redis sink.
    ///
    /// # Arguments
    ///
    /// * `cfg` - Redis sink configuration
    /// * `cancel` - Cancellation token for graceful shutdown
    ///
    /// # Example
    ///
    /// ```ignore
    /// let sink = RedisSink::new(&cfg, cancel.clone())?;
    /// ```
    #[instrument(skip_all, fields(sink_id = %cfg.id, stream = %cfg.stream))]
    pub fn new(
        cfg: &RedisSinkCfg,
        cancel: CancellationToken,
        pipeline: &str,
        source_schemas: Option<Arc<dyn SourceSchemaProvider>>,
        creds: &crate::ResolvedSinkCreds,
    ) -> anyhow::Result<Self> {
        // Effective URI: a resolved whole-URI reference wins; else inject resolved
        // username/password references into the base URI; else the inline URI.
        let uri: String = if let Some(u) = creds.get("uri") {
            u.to_string()
        } else if let Some(pw) = creds.get("password") {
            common::dsn::inject_url_credentials(
                &cfg.uri,
                creds.get("username").unwrap_or(""),
                pw,
            )
            .map_err(|e| {
                anyhow::anyhow!(
                    "inject redis credentials into {}: {e}",
                    redact_url_password(&cfg.uri)
                )
            })?
        } else {
            cfg.uri.clone()
        };
        let endpoint = Endpoint::new(&cfg.id, &uri, cfg.tls.as_ref())?;

        // Extract timeouts from config or use defaults
        let send_timeout = cfg
            .send_timeout_secs
            .map(|s| Duration::from_secs(s as u64))
            .unwrap_or(DEFAULT_SEND_TIMEOUT);

        let batch_timeout = cfg
            .batch_timeout_secs
            .map(|s| Duration::from_secs(s as u64))
            .unwrap_or(DEFAULT_BATCH_TIMEOUT);

        let connect_timeout = cfg
            .connect_timeout_secs
            .map(|s| Duration::from_secs(s as u64))
            .unwrap_or(DEFAULT_CONNECT_TIMEOUT);

        // Build envelope and encoding from config
        let envelope_type = cfg.envelope.to_envelope_type();
        let encoding_type = cfg.encoding.to_encoding_type();

        // Build Avro encoder if configured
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

        let stream_template = CompiledTemplate::parse(&cfg.stream)
            .map_err(|e| anyhow::anyhow!("invalid stream template: {}", e))?;

        let key_template = cfg
            .key
            .as_ref()
            .map(|k| CompiledTemplate::parse(k))
            .transpose()
            .map_err(|e| anyhow::anyhow!("invalid key template: {}", e))?;

        if !stream_template.is_static() {
            info!(id=%cfg.id, template = %cfg.stream, "stream uses dynamic routing template");
        }

        info!(
            uri = %redact_url_password(&cfg.uri),
            envelope = %envelope_type.name(),
            encoding = encoding_type.name(),
            send_timeout_ms = send_timeout.as_millis(),
            batch_timeout_ms = batch_timeout.as_millis(),
            "redis sink created"
        );

        Ok(Self {
            id: cfg.id.clone(),
            pipeline: pipeline.to_string(),
            cfg: cfg.clone(),
            endpoint,
            stream: cfg.stream.clone(),
            stream_template,
            key_template,
            envelope: envelope_type.build(),
            json_opts: deltaforge_core::NativeOpts {
                wide_integers: cfg.json_wide_integers,
            },
            encoding: encoding_type,
            avro_encoder,
            conn: RwLock::new(None),
            cancel,
            send_timeout,
            batch_timeout,
            connect_timeout,
        })
    }

    /// Resolve stream, strict (empty stream = error).
    fn resolve_stream(&self, event: &Event) -> SinkResult<String> {
        if let Some(t) =
            event.routing.as_ref().and_then(|r| r.effective_topic())
        {
            return Ok(t.to_string());
        }
        if self.stream_template.is_static() {
            return Ok(self.stream.clone());
        }
        let event_json = crate::payload::RouteView::new(event);
        self.stream_template
            .resolve_strict(&event_json)
            .map_err(|e| SinkError::Routing {
                details: e.to_string().into(),
            })
    }

    /// Resolve key, lenient (empty = use event_id).
    fn resolve_key(&self, event: &Event) -> String {
        if let Some(k) = event.routing.as_ref().and_then(|r| r.key.as_deref()) {
            return k.to_string();
        }
        if let Some(ref tmpl) = self.key_template {
            if tmpl.is_static() {
                return tmpl.resolve_lenient(&serde_json::Value::Null);
            }
            {
                let event_json = crate::payload::RouteView::new(event);
                let resolved = tmpl.resolve_lenient(&event_json);
                if !resolved.is_empty() {
                    return resolved;
                }
            }
        }
        event.event_id.map(|id| id.to_string()).unwrap_or_default()
    }

    /// Serialize event using configured envelope.
    fn serialize_event(&self, event: &Event) -> SinkResult<Vec<u8>> {
        if event.routing.as_ref().is_some_and(|r| r.raw_payload) {
            // Outbox raw mode: write event.after directly
            return crate::payload::raw_payload(
                event,
                self.json_opts,
                &self.id,
            );
        }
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

    /// Get or establish a multiplexed connection with retry logic.
    ///
    /// This method implements connection pooling by caching the connection
    /// and only reconnecting when necessary.
    async fn get_connection(&self) -> SinkResult<MultiplexedConnection> {
        // Fast path: check if we have a valid cached connection
        {
            let guard = self.conn.read().await;
            if let Some(ref conn) = *guard {
                return Ok(conn.clone());
            }
        }

        // Slow path: need to establish connection
        let mut guard = self.conn.write().await;

        // Double-check after acquiring write lock (another task may have connected)
        if let Some(ref conn) = *guard {
            return Ok(conn.clone());
        }

        // Establish new connection with retry
        let conn = self.connect_with_retry().await?;
        *guard = Some(conn.clone());

        Ok(conn)
    }

    /// Establish connection with exponential backoff retry.
    async fn connect_with_retry(&self) -> SinkResult<MultiplexedConnection> {
        let policy = RetryPolicy::new(
            Duration::from_millis(100),
            Duration::from_secs(10),
            0.2,     // 20% jitter
            Some(5), // Max 5 attempts for connection
        );

        let uri_redacted = redact_url_password(&self.cfg.uri);

        let result = retry_async(
            |attempt| async move {
                debug!(attempt, "attempting redis connection");
                self.endpoint.connect().await
            },
            |e| e.is_retryable(),
            self.connect_timeout,
            policy,
            &self.cancel,
            "redis_connect",
        )
        .await;

        match result {
            Ok(conn) => {
                info!(uri = %uri_redacted, "redis connection established");
                counter!(
                    "deltaforge_sink_reconnects_total",
                    "pipeline" => self.pipeline.clone(),
                    "sink" => self.id.clone(),
                )
                .increment(1);
                Ok(conn)
            }
            Err(outcome) => {
                let err = match outcome {
                    RetryOutcome::Cancelled => SinkError::Connect {
                        details: "cancelled during connection".into(),
                    },
                    RetryOutcome::Exhausted {
                        attempts,
                        last_error,
                    } => SinkError::Connect {
                        details: format!(
                            "failed after {} attempts: {}",
                            attempts, last_error
                        )
                        .into(),
                    },
                    RetryOutcome::Timeout { action } => SinkError::Connect {
                        details: format!("connection timeout: {}", action)
                            .into(),
                    },
                    RetryOutcome::Failed(e @ RedisRetryError::Tls(_)) => {
                        SinkError::Fatal {
                            details: format!("redis {e}").into(),
                        }
                    }
                    RetryOutcome::Failed(e) => SinkError::Connect {
                        details: format!("permanent failure: {}", e).into(),
                    },
                };
                Err(err)
            }
        }
    }

    /// Invalidate the cached connection (e.g., after an error).
    async fn invalidate_connection(&self) {
        let mut guard = self.conn.write().await;
        *guard = None;
        debug!("redis connection invalidated");
    }

    /// Execute a single XADD command with timeout.
    async fn xadd_single(
        &self,
        conn: &mut MultiplexedConnection,
        stream: &str,
        event_id: &str,
        key: &str,
        idem_key: &str,
        payload: &[u8],
    ) -> Result<(), RedisRetryError> {
        let result = tokio::time::timeout(self.send_timeout, async {
            let mut cmd = redis::cmd("XADD");
            cmd.arg(stream)
                .arg("*")
                .arg("event_id")
                .arg(event_id)
                .arg("idempotency_key")
                .arg(idem_key)
                .arg("df-event")
                .arg(payload);

            // Add df-key field if key is non-empty
            if !key.is_empty() {
                cmd.arg("df-key").arg(key);
            }

            // Add routing headers as df-headers JSON
            // (handled by caller passing serialized headers)

            cmd.query_async::<()>(conn).await
        })
        .await;

        match result {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(e)) => Err(RedisRetryError::Command(e.to_string())),
            Err(_) => Err(RedisRetryError::Timeout),
        }
    }

    /// Execute a batch of XADD commands using a pipeline.
    async fn execute_pipeline(
        &self,
        conn: &mut MultiplexedConnection,
        items: &[(String, String, String, String, Vec<u8>)], // (stream, event_id, key, idem_key, payload)
    ) -> Result<(), RedisRetryError> {
        let result = tokio::time::timeout(self.batch_timeout, async {
            let mut pipe = redis::pipe();

            for (stream, event_id, key, idem_key, payload) in items {
                let cmd = pipe
                    .cmd("XADD")
                    .arg(stream)
                    .arg("*")
                    .arg("event_id")
                    .arg(event_id)
                    .arg("idempotency_key")
                    .arg(idem_key)
                    .arg("df-event")
                    .arg(payload);

                if !key.is_empty() {
                    cmd.arg("df-key").arg(key);
                }
            }

            pipe.query_async::<()>(conn).await
        })
        .await;

        match result {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(e)) => Err(RedisRetryError::Command(e.to_string())),
            Err(_) => Err(RedisRetryError::Timeout),
        }
    }
}

#[async_trait]
impl Sink for RedisSink {
    /// Avro carries no value for a column the source did not send.
    fn requires_complete_rows(&self) -> bool {
        matches!(self.encoding, EncodingType::Avro | EncodingType::Protobuf)
    }

    /// Nothing is buffered after an acknowledged batch: every pipeline of an acknowledged batch had its replies before `send_batch` returned, and a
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
        self.cfg.required.unwrap_or(true)
    }

    #[instrument(skip_all, fields(sink_id = %self.id))]
    async fn send(&self, event: &Event) -> SinkResult<()> {
        // Serialize using configured envelope
        let stream = self.resolve_stream(event)?;
        let payload = self.encode_event(event, &stream).await?;
        let event_id =
            event.event_id.map(|id| id.to_string()).unwrap_or_default();
        let key = self.resolve_key(event);
        let idem_key = event.idempotency_key();

        // Retry loop for transient failures
        let policy = RetryPolicy::new(
            Duration::from_millis(50),
            Duration::from_secs(5),
            0.2,
            Some(3),
        );

        let result = retry_async(
            |attempt| {
                let payload = payload.clone();
                let event_id = event_id.clone();
                let stream = stream.clone();
                let key = key.clone();
                let idem_key = idem_key.clone();

                async move {
                    debug!(attempt, "sending event to redis");

                    let mut conn = self
                        .get_connection()
                        .await
                        .map_err(RedisRetryError::from_connect)?;

                    match self
                        .xadd_single(
                            &mut conn, &stream, &event_id, &key, &idem_key,
                            &payload,
                        )
                        .await
                    {
                        Ok(_) => Ok(()),
                        Err(e) => {
                            // Invalidate connection on error to force reconnect
                            self.invalidate_connection().await;
                            Err(e)
                        }
                    }
                }
            },
            |e| e.is_retryable(),
            self.send_timeout,
            policy,
            &self.cancel,
            "redis_send",
        )
        .await;

        match result {
            Ok(_) => {
                debug!(stream = %self.stream, "event sent to redis");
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

        // Pre-serialize with resolved stream/key/idempotency_key.
        // Per-event DLQ-eligible errors are collected; non-DLQ errors fail the batch.
        let mut serialized: Vec<(String, String, String, String, Vec<u8>)> =
            Vec::with_capacity(events.len());
        let mut dlq_failures: Vec<(usize, SinkError)> = Vec::new();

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
                            self.resolve_stream(e).ok().map(|d| (d, e))
                        }),
                )
                .await;
        }

        for (i, e) in events.iter().enumerate() {
            let prepared = async {
                let stream = self.resolve_stream(e)?;
                let payload = self.encode_event(e, &stream).await?;
                let key = self.resolve_key(e);
                let event_id =
                    e.event_id.map(|id| id.to_string()).unwrap_or_default();
                let idem_key = e.idempotency_key();
                Ok::<_, SinkError>((stream, event_id, key, idem_key, payload))
            }
            .await;
            match prepared {
                Ok(prepared) => serialized.push(prepared),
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

        // Retry loop for transient failures
        let policy = RetryPolicy::new(
            Duration::from_millis(100),
            Duration::from_secs(10),
            0.2,
            Some(3),
        );

        let result = retry_async(
            |attempt| {
                let serialized = serialized.clone();
                async move {
                    debug!(
                        attempt,
                        count = serialized.len(),
                        "sending batch to redis"
                    );

                    let mut conn = self
                        .get_connection()
                        .await
                        .map_err(RedisRetryError::from_connect)?;

                    match self.execute_pipeline(&mut conn, &serialized).await {
                        Ok(_) => Ok(()),
                        Err(e) => {
                            self.invalidate_connection().await;
                            Err(e)
                        }
                    }
                }
            },
            |e| e.is_retryable(),
            self.batch_timeout,
            policy,
            &self.cancel,
            "redis_batch",
        )
        .await;

        match result {
            Ok(_) => {
                let total_bytes: u64 = serialized
                    .iter()
                    .map(|(_, _, _, _, p)| p.len() as u64)
                    .sum();
                counter!(
                    "deltaforge_sink_bytes_total",
                    "pipeline" => self.pipeline.clone(),
                    "sink" => self.id.clone(),
                )
                .increment(total_bytes);
                debug!(stream = %self.stream, count = events.len(), dlq_failures = dlq_failures.len(), "batch sent to redis");
                Ok(BatchResult { dlq_failures })
            }
            Err(outcome) => Err(outcome_to_sink_error(outcome)),
        }
    }
}

// =============================================================================
// Error Handling
// =============================================================================

/// Internal error type for retry classification.
#[derive(Debug, Clone)]
enum RedisRetryError {
    /// Connection establishment failed.
    Connect(String),
    /// Redis command failed.
    Command(String),
    /// Operation timed out.
    Timeout,
    /// The TLS handshake failed: not retried.
    Tls(String),
    /// A connect step already stopped the sink: not retried.
    Fatal(String),
}

impl std::fmt::Display for RedisRetryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Tls(msg) => write!(f, "TLS failure: {msg}"),
            Self::Fatal(msg) => f.write_str(msg),
            Self::Connect(msg) => write!(f, "connection error: {}", msg),
            Self::Command(msg) => write!(f, "command error: {}", msg),
            Self::Timeout => write!(f, "operation timed out"),
        }
    }
}

impl RedisRetryError {
    /// Determine if this error is retryable.
    fn is_retryable(&self) -> bool {
        match self {
            // Connection errors are generally retryable
            Self::Connect(msg) => !is_permanent_failure(msg),
            // Command errors depend on the message
            Self::Command(msg) => !is_permanent_failure(msg),
            // Timeouts are always retryable
            Self::Timeout => true,
            Self::Tls(_) | Self::Fatal(_) => false,
        }
    }

    /// The error of a connect step inside a send: a fatal connect error
    /// stays fatal.
    fn from_connect(e: SinkError) -> Self {
        match e {
            SinkError::Fatal { details } => Self::Fatal(details.into_owned()),
            e => Self::Connect(e.to_string()),
        }
    }

    /// A TLS failure, or else a connect error.
    fn classify(e: &(dyn std::error::Error + 'static)) -> Self {
        match df_tls::tls_failure(e) {
            Some(why) => Self::Tls(why),
            None => Self::Connect(df_tls::describe(e)),
        }
    }
}

/// Check if an error message indicates a permanent (non-retryable) failure.
fn is_permanent_failure(msg: &str) -> bool {
    let lower = msg.to_lowercase();
    lower.contains("authentication")
        || lower.contains("noauth")
        || lower.contains("wrongpass")
        || lower.contains("permission denied")
        || lower.contains("invalid")
}

/// Convert a RetryOutcome to SinkError.
fn outcome_to_sink_error(outcome: RetryOutcome<RedisRetryError>) -> SinkError {
    match outcome {
        RetryOutcome::Cancelled => {
            SinkError::Other(anyhow::anyhow!("operation cancelled"))
        }
        RetryOutcome::Timeout { action } => SinkError::Backpressure {
            details: format!("timeout: {}", action).into(),
        },
        RetryOutcome::Exhausted {
            attempts,
            last_error,
        } => SinkError::Connect {
            details: format!(
                "exhausted after {} attempts: {}",
                attempts, last_error
            )
            .into(),
        },
        RetryOutcome::Failed(RedisRetryError::Fatal(details)) => {
            SinkError::Fatal {
                details: details.into(),
            }
        }
        RetryOutcome::Failed(e @ RedisRetryError::Tls(_)) => SinkError::Fatal {
            details: format!("redis {e}").into(),
        },
        RetryOutcome::Failed(e) => SinkError::Connect {
            details: e.to_string().into(),
        },
    }
}

// =============================================================================
// Endpoint
// =============================================================================

/// Where the sink connects. The URL scheme selects TLS: `rediss://` (or
/// `valkeys://`) connects through `df-tls`, with the trusted roots and the
/// `tls` block of every DeltaForge client.
enum Endpoint {
    Plain(redis::Client),
    Tls(TlsEndpoint),
}

struct TlsEndpoint {
    /// The component name of the expiry metric (`sink <id>`).
    component: String,
    host: String,
    port: u16,
    redis: redis::RedisConnectionInfo,
    tls: df_tls::TlsCfg,
}

impl Endpoint {
    /// Parse `uri` and check the `tls` block: a contradiction or a bad
    /// certificate file stops the sink at startup.
    fn new(
        id: &str,
        uri: &str,
        tls: Option<&df_tls::TlsCfg>,
    ) -> anyhow::Result<Self> {
        let component = format!("sink {id}");
        let invalid =
            || format!("invalid redis URI: {}", redact_url_password(uri));
        let parsed = url::Url::parse(uri).with_context(invalid)?;
        let plain_scheme = match parsed.scheme() {
            "rediss" => Some("redis"),
            "valkeys" => Some("valkey"),
            _ => None,
        };
        let Some(plain_scheme) = plain_scheme else {
            df_tls::check_transport(&component, uri, false, tls)
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            let client = redis::Client::open(uri).with_context(invalid)?;
            return Ok(Self::Plain(client));
        };
        if parsed.fragment() == Some("insecure") {
            anyhow::bail!(
                "{component}: the #insecure URL fragment is not supported; \
                 set tls.insecure_skip_verify"
            );
        }
        df_tls::stream_client_config(&component, uri, true, tls)
            .map_err(|e| anyhow::anyhow!("{e}"))?;
        // The same URL with the plain scheme gives the host, the port and
        // the Redis handshake settings (user, password, database).
        let mut plain = parsed;
        plain
            .set_scheme(plain_scheme)
            .map_err(|()| anyhow::anyhow!("{}", invalid()))?;
        let info = plain
            .as_str()
            .into_connection_info()
            .with_context(invalid)?;
        let redis::ConnectionAddr::Tcp(host, port) = info.addr else {
            anyhow::bail!("{}: not a TCP address", invalid());
        };
        Ok(Self::Tls(TlsEndpoint {
            component: component.clone(),
            host,
            port,
            redis: info.redis,
            tls: tls.cloned().unwrap_or_default(),
        }))
    }

    async fn connect(&self) -> Result<MultiplexedConnection, RedisRetryError> {
        match self {
            Self::Plain(client) => client
                .get_multiplexed_async_connection()
                .await
                .map_err(|e| RedisRetryError::Connect(e.to_string())),
            Self::Tls(t) => t.connect().await,
        }
    }
}

impl TlsEndpoint {
    /// TCP, then the TLS handshake, then the Redis handshake. The
    /// certificate files are read again at each connect.
    async fn connect(&self) -> Result<MultiplexedConnection, RedisRetryError> {
        let config =
            df_tls::client_config_of(&self.component, &self.tls.client_tls())
                .map_err(|e| RedisRetryError::Tls(e.to_string()))?;
        let host = self.host.trim_start_matches('[').trim_end_matches(']');
        let name = rustls::pki_types::ServerName::try_from(host.to_string())
            .map_err(|e| {
                RedisRetryError::Tls(format!("server name {host}: {e}"))
            })?;
        let tcp = tokio::net::TcpStream::connect((host, self.port))
            .await
            .map_err(|e| RedisRetryError::Connect(e.to_string()))?;
        let _ = tcp.set_nodelay(true);
        let stream = tokio_rustls::TlsConnector::from(Arc::new(config))
            .connect(name, tcp)
            .await
            .map_err(|e| RedisRetryError::classify(&e))?;
        let (conn, driver) = MultiplexedConnection::new_with_config(
            &self.redis,
            stream,
            redis::AsyncConnectionConfig::new(),
        )
        .await
        .map_err(|e| RedisRetryError::classify(&e))?;
        tokio::spawn(driver);
        Ok(conn)
    }
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    /// A `protobuf` sink encodes with the registry's Protobuf schema (an
    /// inferred one here) and needs complete rows.
    #[tokio::test]
    async fn a_protobuf_sink_writes_the_protobuf_wire_format() {
        use deltaforge_core::Sink as _;
        let (url, seen) = crate::test_registry::start().await;
        let cfg: RedisSinkCfg = serde_json::from_value(serde_json::json!({
            "id": "r", "uri": "redis://127.0.0.1:1", "stream": "orders",
            "encoding": {"type": "protobuf", "schema_registry_url": url}
        }))
        .unwrap();
        let sink = RedisSink::new(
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

    #[test]
    fn permanent_failures_are_not_retryable() {
        assert!(is_permanent_failure("NOAUTH Authentication required"));
        assert!(is_permanent_failure("WRONGPASS invalid password"));
        assert!(is_permanent_failure("Permission denied"));

        assert!(!is_permanent_failure("connection reset"));
        assert!(!is_permanent_failure("broken pipe"));
    }

    #[test]
    fn retry_error_classification() {
        let timeout = RedisRetryError::Timeout;
        assert!(timeout.is_retryable());

        let connection_reset =
            RedisRetryError::Connect("connection reset by peer".into());
        assert!(connection_reset.is_retryable());

        let auth_failed =
            RedisRetryError::Connect("NOAUTH Authentication required".into());
        assert!(!auth_failed.is_retryable());
    }
}
