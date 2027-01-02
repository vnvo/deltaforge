//! NATS JetStream sink implementation.
//!
//! This sink writes CDC events to NATS JetStream for durable, distributed
//! event streaming with at-least-once delivery guarantees.
//!
//! # Features
//!
//! - **JetStream**: Uses NATS JetStream for durable message delivery
//! - **Automatic reconnection**: Exponential backoff with jitter on failures
//! - **Batch optimization**: Publishes batches concurrently for throughput
//! - **Graceful shutdown**: Respects cancellation tokens during operations
//! - **Configurable envelope**: Native, Debezium, or CloudEvents
//! - **Configurable encoding**: JSON or Avro (Confluent Schema Registry)
//!
//! # Configuration
//!
//! ```yaml
//! sinks:
//!   - nats:
//!       id: nats-events
//!       url: nats://localhost:4222
//!       subject: deltaforge.events
//!       stream: DELTAFORGE          # Optional: JetStream stream name
//!       envelope: cloudevents       # native | debezium | cloudevents
//!       encoding: json              # or: avro
//!       required: true
//!       send_timeout_secs: 5        # Per-message timeout
//!       batch_timeout_secs: 30      # Batch publish timeout
//!       connect_timeout_secs: 10    # Connection establishment timeout
//!       credentials_file: /path/to/creds.json  # Optional
//! ```

use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use async_nats::Client;
use async_nats::jetstream::{self, Context as JetStreamContext};
use async_trait::async_trait;
use common::CompiledTemplate;
use common::{RetryOutcome, RetryPolicy, retry_async};
use deltaforge_config::NatsSinkCfg;
use deltaforge_core::encoding::EncodingType;
use deltaforge_core::encoding::avro::{AvroEncoder, SourceSchemaProvider};
use deltaforge_core::envelope::Envelope;
use deltaforge_core::{BatchResult, Event, Sink, SinkError, SinkResult};
use futures::future::try_join_all;
use metrics::counter;
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, instrument, warn};

// =============================================================================
// Constants
// =============================================================================

/// Default timeout for individual publish operations.
const DEFAULT_SEND_TIMEOUT: Duration = Duration::from_secs(5);

/// Default timeout for batch publish operations.
const DEFAULT_BATCH_TIMEOUT: Duration = Duration::from_secs(30);

/// Default timeout for connection establishment.
const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

// =============================================================================
// NATS Sink
// =============================================================================

/// NATS JetStream sink with connection management and retry logic.
/// Effective NATS auth (resolved references win over inline config). Runtime-only,
/// zeroized on drop; never serialized.
#[derive(Clone, Default)]
struct NatsAuth {
    username: Option<zeroize::Zeroizing<String>>,
    password: Option<zeroize::Zeroizing<String>>,
    token: Option<zeroize::Zeroizing<String>>,
}

pub struct NatsSink {
    id: String,
    pipeline: String,
    cfg: NatsSinkCfg,
    auth: NatsAuth,

    subject: String, // static fallback
    subject_template: CompiledTemplate,
    key_template: Option<CompiledTemplate>,

    /// Envelope for wrapping events (Native, Debezium, CloudEvents)
    envelope: Box<dyn Envelope>,
    /// Native-JSON rendering settings (`json_wide_integers`).
    json_opts: deltaforge_core::NativeOpts,
    /// Encoding type (currently just JSON)
    #[allow(dead_code)]
    encoding: EncodingType,
    /// Optional Avro encoder (requires Schema Registry).
    avro_encoder: Option<AvroEncoder>,
    /// Cached NATS client and JetStream context with RwLock for interior mutability.
    /// Using Option to allow lazy initialization and reconnection.
    client: RwLock<Option<ClientState>>,
    /// The `tls` block's files: a client made before one changed is
    /// replaced at the next use.
    certs: df_tls::reload::FileWatch,
    /// Cancellation token for graceful shutdown.
    cancel: CancellationToken,
    /// Timeouts (extracted from config or defaults).
    send_timeout: Duration,
    batch_timeout: Duration,
    connect_timeout: Duration,
}

/// Internal state holding the NATS client and JetStream context.
struct ClientState {
    _client: Client,
    jetstream: JetStreamContext,
    /// When it connected (to compare with a certificate file change).
    created: std::time::Instant,
}

impl NatsSink {
    /// Create a new NATS sink.
    ///
    /// # Arguments
    ///
    /// * `cfg` - NATS sink configuration
    /// * `cancel` - Cancellation token for graceful shutdown
    ///
    /// # Example
    ///
    /// ```ignore
    /// let sink = NatsSink::new(&cfg, cancel.clone())?;
    /// ```
    #[instrument(skip_all, fields(sink_id = %cfg.id, subject = %cfg.subject))]
    pub fn new(
        cfg: &NatsSinkCfg,
        cancel: CancellationToken,
        pipeline: &str,
        source_schemas: Option<Arc<dyn SourceSchemaProvider>>,
        creds: &crate::ResolvedSinkCreds,
    ) -> anyhow::Result<Self> {
        // Effective auth: a resolved reference wins over the inline (deprecated) value.
        let effective = |field: &str, inline: &Option<String>| {
            creds
                .get(field)
                .map(|v| zeroize::Zeroizing::new(v.to_string()))
                .or_else(|| inline.clone().map(zeroize::Zeroizing::new))
        };
        let auth = NatsAuth {
            username: effective("username", &cfg.username),
            password: effective("password", &cfg.password),
            token: effective("token", &cfg.token),
        };
        check_tls(cfg)?;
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

        let subject_template = CompiledTemplate::parse(&cfg.subject)
            .map_err(|e| anyhow::anyhow!("invalid subject template: {}", e))?;

        let key_template = cfg
            .key
            .as_ref()
            .map(|k| CompiledTemplate::parse(k))
            .transpose()
            .map_err(|e| anyhow::anyhow!("invalid key template: {}", e))?;

        info!(
            url = %redact_nats_url(&cfg.url),
            subject = %cfg.subject,
            stream = ?cfg.stream,
            subject_templ=?subject_template,
            key_templ=?key_template,
            envelope = %envelope_type.name(),
            encoding = encoding_type.name(),
            send_timeout_ms = send_timeout.as_millis(),
            batch_timeout_ms = batch_timeout.as_millis(),
            "nats sink created"
        );

        Ok(Self {
            auth,
            id: cfg.id.clone(),
            pipeline: pipeline.to_string(),
            cfg: cfg.clone(),
            subject: cfg.subject.clone(),
            subject_template,
            key_template,
            envelope: envelope_type.build(),
            json_opts: deltaforge_core::NativeOpts {
                wide_integers: cfg.json_wide_integers,
            },
            encoding: encoding_type,
            avro_encoder,
            client: RwLock::new(None),
            certs: df_tls::reload::FileWatch::new(
                cfg.tls.clone().unwrap_or_default().files(),
                df_tls::reload::CLIENT_CHECK_EVERY,
            ),
            cancel,
            send_timeout,
            batch_timeout,
            connect_timeout,
        })
    }

    /// Resolve NATS subject, strict with validation.
    /// Invalid chars in NATS subjects: space, `.` is a token separator (valid in paths),
    /// `*` and `>` are wildcards (not valid in published subjects).
    fn resolve_subject(&self, event: &Event) -> SinkResult<String> {
        if let Some(t) =
            event.routing.as_ref().and_then(|r| r.effective_topic())
        {
            Self::validate_nats_subject(t)?;
            return Ok(t.to_string());
        }
        if self.subject_template.is_static() {
            return Ok(self.subject.clone());
        }
        let event_json = crate::payload::RouteView::new(event);
        let resolved = self
            .subject_template
            .resolve_strict(&event_json)
            .map_err(|e| SinkError::Routing {
                details: e.to_string().into(),
            })?;

        Self::validate_nats_subject(&resolved)?;
        Ok(resolved)
    }

    /// Validate NATS subject - fail on wildcards or spaces.
    fn validate_nats_subject(subject: &str) -> SinkResult<()> {
        if subject.is_empty() {
            return Err(SinkError::Routing {
                details: "NATS subject cannot be empty".into(),
            });
        }
        if subject.contains(' ')
            || subject.contains('*')
            || subject.contains('>')
        {
            return Err(SinkError::Routing {
                details: format!(
                    "NATS subject '{}' contains invalid chars (space, *, >)",
                    subject
                )
                .into(),
            });
        }
        Ok(())
    }

    /// Resolve key, stored in NATS header "df-key" if present.
    fn resolve_key(&self, event: &Event) -> Option<String> {
        if let Some(k) = event.routing.as_ref().and_then(|r| r.key.as_deref()) {
            return Some(k.to_string());
        }
        if let Some(ref tmpl) = self.key_template {
            {
                let event_json = crate::payload::RouteView::new(event);
                let resolved = tmpl.resolve_lenient(&event_json);
                if !resolved.is_empty() {
                    return Some(resolved);
                }
            }
        }
        None // NATS has no native key concept - omit header if no key
    }

    /// Build NATS headers from routing key + routing headers.
    ///
    /// Always sets `Nats-Msg-Id` to the event's idempotency key for
    /// JetStream server-side deduplication. On replay after crash recovery,
    /// the server rejects messages with duplicate `Nats-Msg-Id` within the
    /// stream's `duplicate_window` — providing effectively-once delivery.
    /// A routing header may not set a header the sink sets (`df-key`) or
    /// one the server acts on (any `Nats-` name: `Nats-Msg-Id` would merge
    /// distinct events in deduplication, `Nats-Rollup` purges a stream):
    /// that event fails on its own (DLQ-eligible).
    fn build_nats_headers(
        &self,
        event: &Event,
    ) -> SinkResult<async_nats::HeaderMap> {
        let mut headers = async_nats::HeaderMap::new();
        if let Some(map) =
            event.routing.as_ref().and_then(|r| r.headers.as_ref())
        {
            if let Some(name) = map.keys().find(|k| reserved_header(k)) {
                return Err(SinkError::Serialization {
                    details: format!(
                        "nats sink {}: the routing header {name} has a name \
                         the sink or the server sets",
                        self.id
                    )
                    .into(),
                });
            }
            for (k, v) in map {
                headers.insert(k.as_str(), v.as_str());
            }
        }

        // Idempotency key for JetStream dedup.
        headers.insert("Nats-Msg-Id", event.idempotency_key().as_str());

        if let Some(k) = self.resolve_key(event) {
            headers.insert("df-key", k.as_str());
        }
        Ok(headers)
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

    /// Get or establish a NATS connection with retry logic.
    ///
    /// This method implements connection caching by storing the client
    /// and only reconnecting when necessary.
    async fn get_client(&self) -> SinkResult<JetStreamContext> {
        // Fast path: check if we have a valid cached connection
        {
            let guard = self.client.read().await;
            if let Some(ref state) = *guard
                && !self.certs.changed_since(state.created)
            {
                return Ok(state.jetstream.clone());
            }
        }

        // Slow path: need to establish connection
        let mut guard = self.client.write().await;

        // Double-check after acquiring write lock (another task may have connected)
        if let Some(ref state) = *guard
            && !self.certs.changed_since(state.created)
        {
            return Ok(state.jetstream.clone());
        }

        // Establish new connection with retry
        let state = self.connect_with_retry().await?;
        let jetstream = state.jetstream.clone();
        *guard = Some(state);

        Ok(jetstream)
    }

    /// Establish connection with exponential backoff retry.
    async fn connect_with_retry(&self) -> SinkResult<ClientState> {
        let policy = RetryPolicy::new(
            Duration::from_millis(100),
            Duration::from_secs(10),
            0.2,     // 20% jitter
            Some(5), // Max 5 attempts for connection
        );

        let cfg = self.cfg.clone();
        let auth = self.auth.clone();
        let url_redacted = redact_nats_url(&cfg.url);

        let result = retry_async(
            |attempt| {
                let cfg = cfg.clone();
                let auth = auth.clone();
                async move {
                    debug!(attempt, "attempting nats connection");
                    connect_nats(&cfg, &auth)
                        .await
                        .map_err(|e| NatsRetryError::classify(&e))
                }
            },
            |e| e.is_retryable(),
            self.connect_timeout,
            policy,
            &self.cancel,
            "nats_connect",
        )
        .await;

        match result {
            Ok(state) => {
                info!(url = %url_redacted, "nats connection established");
                counter!(
                    "deltaforge_sink_reconnects_total",
                    "pipeline" => self.pipeline.clone(),
                    "sink" => self.id.clone(),
                )
                .increment(1);
                Ok(state)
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
                    RetryOutcome::Failed(e @ NatsRetryError::Tls(_)) => {
                        SinkError::Fatal {
                            details: format!("nats {e}").into(),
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
        let mut guard = self.client.write().await;
        *guard = None;
        debug!("nats connection invalidated");
    }

    /// Publish a single message with timeout.
    async fn publish_single(
        &self,
        jetstream: &JetStreamContext,
        subject: String,
        payload: Vec<u8>,
        headers: Option<async_nats::HeaderMap>,
    ) -> Result<(), NatsRetryError> {
        let result = tokio::time::timeout(self.send_timeout, async {
            let ack_fut = if let Some(hdrs) = headers {
                jetstream
                    .publish_with_headers(subject, hdrs, payload.into())
                    .await
            } else {
                jetstream.publish(subject, payload.into()).await
            };
            ack_fut
                .map_err(|e| NatsRetryError::Publish(e.to_string()))?
                .await
                .map_err(|e| NatsRetryError::Publish(e.to_string()))
        })
        .await;

        match result {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(e)) => Err(e),
            Err(_) => Err(NatsRetryError::Timeout),
        }
    }
}

/// Connect to NATS and create JetStream context.
async fn connect_nats(
    cfg: &NatsSinkCfg,
    auth: &NatsAuth,
) -> anyhow::Result<ClientState> {
    // The certificate files are read again at each connect. The config
    // also serves a server that asks for TLS on a `nats://` URL.
    let tls = cfg.tls.clone().unwrap_or_default();
    let config = df_tls::client_config_of(
        &format!("sink {}", cfg.id),
        &tls.client_tls(),
    )
    .map_err(|e| anyhow::anyhow!("tls: {e}"))?;
    let mut options = async_nats::ConnectOptions::new()
        .tls_client_config(config)
        .require_tls(nats_urls_select_tls(&cfg.url)?);

    // Apply credentials if provided
    if let Some(ref creds_file) = cfg.credentials_file {
        options =
            options
                .credentials_file(creds_file)
                .await
                .with_context(|| {
                    format!("loading credentials from {}", creds_file)
                })?;
    }

    // Apply resolved username/password if provided
    if let (Some(user), Some(pass)) = (&auth.username, &auth.password) {
        options = options.user_and_password(user.to_string(), pass.to_string());
    }

    // Apply resolved token if provided
    if let Some(token) = &auth.token {
        options = options.token(token.to_string());
    }

    let client = options.connect(&cfg.url).await.with_context(|| {
        format!("connecting to NATS at {}", redact_nats_url(&cfg.url))
    })?;

    let jetstream = jetstream::new(client.clone());

    Ok(ClientState {
        _client: client,
        jetstream,
        created: std::time::Instant::now(),
    })
}

#[async_trait]
impl Sink for NatsSink {
    /// Avro carries no value for a column the source did not send.
    fn requires_complete_rows(&self) -> bool {
        matches!(self.encoding, EncodingType::Avro | EncodingType::Protobuf)
    }

    /// Nothing is buffered after an acknowledged batch: every message of an acknowledged batch had its JetStream PubAck before `send_batch` returned, and a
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
        let subject = self.resolve_subject(event)?;
        let payload = self.encode_event(event, &subject).await?;
        let headers = Some(self.build_nats_headers(event)?);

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
                let subject = subject.clone();
                let headers = headers.clone();

                async move {
                    debug!(attempt, "sending event to nats");

                    let jetstream = self
                        .get_client()
                        .await
                        .map_err(NatsRetryError::from_connect)?;

                    match self
                        .publish_single(&jetstream, subject, payload, headers)
                        .await
                    {
                        Ok(_) => Ok(()),
                        Err(e) => {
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
            "nats_send",
        )
        .await;

        match result {
            Ok(_) => {
                debug!(subject = %self.subject, "event sent to nats");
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

        // Pre-serialize all payloads with resolved subjects and headers.
        // Per-event DLQ-eligible errors are collected; non-DLQ errors fail the batch.
        let mut serialized: Vec<(String, Vec<u8>, async_nats::HeaderMap)> =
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
                            self.resolve_subject(e).ok().map(|d| (d, e))
                        }),
                )
                .await;
        }

        for (i, e) in events.iter().enumerate() {
            let prepared = async {
                let subject = self.resolve_subject(e)?;
                let payload = self.encode_event(e, &subject).await?;
                let headers = self.build_nats_headers(e)?;
                Ok::<_, SinkError>((subject, payload, headers))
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
                        "sending batch to nats"
                    );

                    let jetstream = self
                        .get_client()
                        .await
                        .map_err(NatsRetryError::from_connect)?;

                    // Publish all messages concurrently (always with headers
                    // since Nats-Msg-Id is always set for dedup).
                    let futures: Vec<_> = serialized
                        .iter()
                        .map(|(subject, payload, headers)| {
                            let subject = subject.clone();
                            let jetstream = jetstream.clone();
                            let payload = payload.clone();
                            let headers = headers.clone();
                            async move {
                                jetstream
                                    .publish_with_headers(
                                        subject,
                                        headers,
                                        payload.into(),
                                    )
                                    .await
                                    .map_err(|e| {
                                        NatsRetryError::Publish(e.to_string())
                                    })?
                                    .await
                                    .map_err(|e| {
                                        NatsRetryError::Publish(e.to_string())
                                    })
                            }
                        })
                        .collect();

                    let result = tokio::time::timeout(
                        self.batch_timeout,
                        try_join_all(futures),
                    )
                    .await;

                    match result {
                        Ok(Ok(_)) => Ok(()),
                        Ok(Err(e)) => {
                            self.invalidate_connection().await;
                            Err(e)
                        }
                        Err(_) => {
                            self.invalidate_connection().await;
                            Err(NatsRetryError::Timeout)
                        }
                    }
                }
            },
            |e| e.is_retryable(),
            self.batch_timeout,
            policy,
            &self.cancel,
            "nats_batch",
        )
        .await;

        match result {
            Ok(_) => {
                let total_bytes: u64 =
                    serialized.iter().map(|(_, p, _)| p.len() as u64).sum();
                counter!(
                    "deltaforge_sink_bytes_total",
                    "pipeline" => self.pipeline.clone(),
                    "sink" => self.id.clone(),
                )
                .increment(total_bytes);
                debug!(
                    count = events.len(),
                    dlq_failures = dlq_failures.len(),
                    "batch sent to nats"
                );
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
enum NatsRetryError {
    /// Connection establishment failed.
    Connect(String),
    /// Publish operation failed.
    Publish(String),
    /// Operation timed out.
    Timeout,
    /// The TLS handshake failed: not retried.
    Tls(String),
    /// A connect step already stopped the sink: not retried.
    Fatal(String),
}

impl std::fmt::Display for NatsRetryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Tls(msg) => write!(f, "TLS failure: {msg}"),
            Self::Fatal(msg) => f.write_str(msg),
            Self::Connect(msg) => write!(f, "connection error: {}", msg),
            Self::Publish(msg) => write!(f, "publish error: {}", msg),
            Self::Timeout => write!(f, "operation timed out"),
        }
    }
}

impl NatsRetryError {
    /// Determine if this error is retryable.
    fn is_retryable(&self) -> bool {
        match self {
            // Connection errors are generally retryable unless auth-related
            Self::Connect(msg) => !is_permanent_failure(msg),
            // Publish errors depend on the message
            Self::Publish(msg) => !is_permanent_failure(msg),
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
    fn classify(e: &anyhow::Error) -> Self {
        match df_tls::tls_failure(e.as_ref()) {
            Some(why) => Self::Tls(why),
            None => Self::Connect(format!("{e:#}")),
        }
    }
}

/// Whether the NATS URL list selects TLS: every URL uses `tls://` (or
/// `wss://`), or none does. A mixed list is refused.
fn nats_urls_select_tls(urls: &str) -> anyhow::Result<bool> {
    let mut tls = None;
    for url in urls.split(',').map(str::trim).filter(|u| !u.is_empty()) {
        let scheme = url
            .split_once("://")
            .map(|(s, _)| s.to_ascii_lowercase())
            .unwrap_or_default();
        let this = scheme == "tls" || scheme == "wss";
        if *tls.get_or_insert(this) != this {
            anyhow::bail!(
                "every URL in the NATS list must select TLS (tls://) or \
                 none must"
            );
        }
    }
    Ok(tls.unwrap_or(false))
}

/// The startup checks of the URL list and the `tls` block: a
/// contradiction or a bad certificate file stops the sink.
fn check_tls(cfg: &NatsSinkCfg) -> anyhow::Result<()> {
    let component = format!("sink {}", cfg.id);
    let tls_url = nats_urls_select_tls(&cfg.url)
        .map_err(|e| anyhow::anyhow!("{component}: {e}"))?;
    for url in cfg.url.split(',').map(str::trim).filter(|u| !u.is_empty()) {
        df_tls::check_transport(&component, url, tls_url, cfg.tls.as_ref())
            .map_err(|e| anyhow::anyhow!("{e}"))?;
    }
    df_tls::client_config_for(
        &cfg.tls.clone().unwrap_or_default().client_tls(),
    )
    .map_err(|e| anyhow::anyhow!("{component}: tls: {e}"))?;
    Ok(())
}

/// Check if an error message indicates a permanent (non-retryable) failure.
fn is_permanent_failure(msg: &str) -> bool {
    let lower = msg.to_lowercase();
    lower.contains("authentication")
        || lower.contains("authorization")
        || lower.contains("permission denied")
        || lower.contains("invalid credentials")
        || lower.contains("not authorized")
        || lower.contains("no responders") // Subject doesn't exist
}

/// Redact sensitive information from NATS URL for logging.
fn redact_nats_url(url: &str) -> String {
    // Handle nats://user:pass@host:port format
    if let Some(at_idx) = url.find('@') {
        if let Some(colon_idx) = url[..at_idx].rfind(':') {
            // Find the protocol separator
            if let Some(proto_end) = url.find("://") {
                let proto_len = proto_end + 3;
                if colon_idx > proto_len {
                    return format!(
                        "{}***{}",
                        &url[..colon_idx + 1],
                        &url[at_idx..]
                    );
                }
            }
        }
    }
    url.to_string()
}

/// Convert a RetryOutcome to SinkError.
fn outcome_to_sink_error(outcome: RetryOutcome<NatsRetryError>) -> SinkError {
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
        RetryOutcome::Failed(NatsRetryError::Fatal(details)) => {
            SinkError::Fatal {
                details: details.into(),
            }
        }
        RetryOutcome::Failed(e @ NatsRetryError::Tls(_)) => SinkError::Fatal {
            details: format!("nats {e}").into(),
        },
        RetryOutcome::Failed(e) => SinkError::Connect {
            details: e.to_string().into(),
        },
    }
}

// =============================================================================
// Tests
// =============================================================================

/// A header name a routing header may not set: the sink's `df-key`, or a
/// `Nats-` header the server acts on (names compared without case).
fn reserved_header(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    lower == "df-key" || lower.starts_with("nats-")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A routing header cannot set `Nats-Msg-Id` (distinct events would
    /// share one deduplication id), another `Nats-` header or `df-key`, in
    /// any case: the event fails on its own (DLQ-eligible). Other headers
    /// pass, and `Nats-Msg-Id` is the event's idempotency key.
    #[test]
    fn routing_headers_cannot_set_reserved_headers() {
        let cfg: NatsSinkCfg = serde_json::from_value(serde_json::json!({
            "id": "n", "url": "nats://127.0.0.1:1", "subject": "orders"
        }))
        .unwrap();
        let sink = NatsSink::new(
            &cfg,
            CancellationToken::new(),
            "p",
            None,
            &crate::ResolvedSinkCreds::default(),
        )
        .unwrap();
        let with = |name: &str| {
            let mut e = crate::test_registry::row_event();
            e.routing = Some(deltaforge_core::EventRouting {
                headers: Some(
                    [(name.to_string(), "same".to_string())]
                        .into_iter()
                        .collect(),
                ),
                ..Default::default()
            });
            e
        };
        for name in [
            "Nats-Msg-Id",
            "nats-msg-id",
            "Nats-Rollup",
            "df-key",
            "DF-KEY",
        ] {
            let err = sink.build_nats_headers(&with(name)).unwrap_err();
            assert!(err.is_dlq_eligible(), "{name}: {err}");
        }
        let e = with("x-tenant");
        let h = sink.build_nats_headers(&e).unwrap();
        assert_eq!(h.get("x-tenant").map(|v| v.as_str()), Some("same"));
        assert_eq!(
            h.get("Nats-Msg-Id").map(|v| v.as_str().to_string()),
            Some(e.idempotency_key())
        );
    }

    /// A `protobuf` sink encodes with the registry's Protobuf schema (an
    /// inferred one here) and needs complete rows.
    #[tokio::test]
    async fn a_protobuf_sink_writes_the_protobuf_wire_format() {
        use deltaforge_core::Sink as _;
        let (url, seen) = crate::test_registry::start().await;
        let cfg: NatsSinkCfg = serde_json::from_value(serde_json::json!({
            "id": "n", "url": "nats://127.0.0.1:1", "subject": "orders",
            "encoding": {"type": "protobuf", "schema_registry_url": url}
        }))
        .unwrap();
        let sink = NatsSink::new(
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
        assert!(is_permanent_failure("Authentication failed"));
        assert!(is_permanent_failure("Authorization error"));
        assert!(is_permanent_failure("not authorized to publish"));
        assert!(is_permanent_failure("Permission denied"));

        assert!(!is_permanent_failure("connection reset"));
        assert!(!is_permanent_failure("broken pipe"));
        assert!(!is_permanent_failure("timeout"));
    }

    #[test]
    fn retry_error_classification() {
        let timeout = NatsRetryError::Timeout;
        assert!(timeout.is_retryable());

        let connection_reset =
            NatsRetryError::Connect("connection reset by peer".into());
        assert!(connection_reset.is_retryable());

        let auth_failed =
            NatsRetryError::Connect("Authentication failed".into());
        assert!(!auth_failed.is_retryable());
    }

    #[test]
    fn url_redaction() {
        // No credentials
        assert_eq!(
            redact_nats_url("nats://localhost:4222"),
            "nats://localhost:4222"
        );

        // With credentials
        assert_eq!(
            redact_nats_url("nats://user:secret@localhost:4222"),
            "nats://user:***@localhost:4222"
        );
    }
}
