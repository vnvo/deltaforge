//! Kafka sink implementation.
//!
//! This sink writes CDC events to Kafka topics using rdkafka with support
//! for idempotent production and optional exactly-once semantics.
//!
//! # Features
//!
//! - **Idempotent producer**: Enabled by default for at-least-once delivery
//! - **Exactly-once semantics**: Optional transactional mode
//! - **Batching**: Leverages rdkafka's internal batching with concurrent delivery awaits
//! - **Compression**: LZ4 compression by default
//! - **Graceful shutdown**: Respects cancellation tokens
//! - **Configurable envelope**: Native, Debezium, or CloudEvents
//! - **Configurable encoding**: JSON or Avro (Confluent Schema Registry)
//!
//! # Configuration
//!
//! ```yaml
//! sinks:
//!   - kafka:
//!       id: kafka-events
//!       brokers: localhost:9092
//!       topic: deltaforge-events
//!       envelope: debezium          # native | debezium | cloudevents
//!       encoding: json              # or: avro
//!       exactly_once: false
//!       required: true
//!       send_timeout_secs: 30
//!       client_conf:
//!         security.protocol: SASL_SSL
//!         sasl.mechanism: PLAIN
//! ```

use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Context;
use async_trait::async_trait;
use common::CompiledTemplate;
use common::{RetryOutcome, RetryPolicy, retry_async};
use deltaforge_config::EncodingCfg;
use deltaforge_config::KafkaSinkCfg;
use deltaforge_core::encoding::EncodingType;
use deltaforge_core::encoding::avro::{AvroEncoder, SourceSchemaProvider};
use deltaforge_core::envelope::Envelope;
use deltaforge_core::{BatchResult, Event, Sink, SinkError, SinkResult};
use metrics::{counter, gauge};
use rdkafka::config::ClientConfig;
use rdkafka::error::KafkaError;
use rdkafka::message::{Header, OwnedHeaders};
use rdkafka::producer::{
    DeliveryFuture, FutureProducer, FutureRecord, Producer,
};
use rdkafka::types::RDKafkaErrorCode;
use rdkafka::util::Timeout;
use rdkafka::{ClientContext, Statistics};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, instrument, warn};

/// A record ready to enqueue: payload, topic, key and headers.
type Prepared<'a> = (
    Vec<u8>,
    std::borrow::Cow<'a, str>,
    String,
    Option<OwnedHeaders>,
);

/// Why a record could not be enqueued.
enum Enqueue {
    /// The batch's transaction could not begin: the batch's error.
    Begin(SinkError),
    /// librdkafka refused the record: it fails the batch as a failed
    /// delivery would.
    Kafka(KafkaError),
}

/// Why sending refused records one at a time did not end.
enum SendAlone {
    /// A transient fault: the batch is retried.
    Retry(KafkaRetryError),
    /// The sink stops.
    Stop(SinkError),
}

/// What a produce error means for the record and the pipeline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ProduceClass {
    /// The record is larger than a limit (the producer's or the topic's):
    /// that record fails, a retry cannot help.
    TooLarge,
    /// The broker refuses the request for a reason a retry cannot fix
    /// (format or codec, invalid record, not authorized): the pipeline stops.
    Permanent,
    /// Anything else (timeouts, leader changes, a broker down): retried.
    Transient,
}

/// The class of a produce error (enqueue or delivery report).
pub(crate) fn produce_class(e: &KafkaError) -> ProduceClass {
    use RDKafkaErrorCode as C;
    let code = match e {
        KafkaError::MessageProduction(c) => Some(*c),
        other => other.rdkafka_error_code(),
    };
    match code {
        Some(C::MessageSizeTooLarge | C::MessageBatchTooLarge) => {
            ProduceClass::TooLarge
        }
        Some(
            C::UnsupportedForMessageFormat
            | C::UnsupportedCompressionType
            | C::InvalidRecord
            | C::InvalidRequiredAcks
            | C::TopicAuthorizationFailed
            | C::ClusterAuthorizationFailed
            | C::TransactionalIdAuthorizationFailed
            | C::InvalidTopic
            | C::PolicyViolation,
        ) => ProduceClass::Permanent,
        _ => ProduceClass::Transient,
    }
}

/// The bytes librdkafka counts for `message.max.bytes`: its record overhead,
/// payload, key and headers.
pub(crate) fn record_size(
    payload: &[u8],
    key: &str,
    headers: Option<&OwnedHeaders>,
) -> usize {
    use rdkafka::message::Headers as _;
    // librdkafka's per-record overhead (`RD_KAFKAP_MESSAGE_V2_MAX_OVERHEAD`)
    // and, per header, a length varint for its name and its value.
    36 + payload.len()
        + key.len()
        + headers.map_or(0, |h| {
            h.iter()
                .map(|x| 2 + x.key.len() + x.value.map_or(0, <[u8]>::len))
                .sum()
        })
}

/// librdkafka's default `message.max.bytes`.
const DEFAULT_MESSAGE_MAX_BYTES: usize = 1_000_000;

/// Default timeout for individual send operations.
const DEFAULT_SEND_TIMEOUT: Duration = Duration::from_secs(10);

/// Statistics interval for rdkafka broker metrics.
const STATS_INTERVAL_MS: &str = "5000";

// =============================================================================
// rdkafka metrics context
// =============================================================================

/// Custom rdkafka ClientContext that emits broker-level stats as Prometheus metrics.
struct KafkaMetricsContext {
    pipeline: String,
    sink_id: String,
    security: SecurityFailure,
}

/// The first TLS or SASL failure that librdkafka reported. librdkafka does
/// not fail a produce call on such a failure: it tries the connection again
/// until each message times out. The sink stops with this cause instead.
#[derive(Clone, Default)]
struct SecurityFailure(Arc<SecurityFailureState>);

#[derive(Default)]
struct SecurityFailureState {
    cause: std::sync::Mutex<Option<String>>,
    recorded: tokio::sync::Notify,
}

impl SecurityFailure {
    fn record(&self, kind: &str, reason: &str) {
        let mut slot = self.0.cause.lock().expect("security failure");
        if slot.is_none() {
            *slot = Some(format!("{kind}: {reason}"));
            self.0.recorded.notify_waiters();
        }
    }

    fn get(&self) -> Option<String> {
        self.0.cause.lock().expect("security failure").clone()
    }

    /// Completes when a failure is recorded (at once if one is).
    async fn recorded(&self) {
        let notified = self.0.recorded.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if self.get().is_some() {
            return;
        }
        notified.await;
    }
}

/// The kind of a TLS or SASL failure, or `None` for other errors.
fn security_kind(code: Option<RDKafkaErrorCode>) -> Option<&'static str> {
    match code? {
        RDKafkaErrorCode::SSL => Some("TLS"),
        RDKafkaErrorCode::Authentication
        | RDKafkaErrorCode::SaslAuthenticationFailed => Some("authentication"),
        _ => None,
    }
}

impl ClientContext for KafkaMetricsContext {
    fn error(&self, error: KafkaError, reason: &str) {
        if let Some(kind) = security_kind(error.rdkafka_error_code()) {
            self.security.record(kind, reason);
        }
        tracing::error!("librdkafka: {}: {}", error, reason);
    }

    fn stats(&self, statistics: Statistics) {
        let (total_retries, total_connects, total_requests) = statistics
            .brokers
            .values()
            .fold((0u64, 0u64, 0u64), |acc, b| {
                (
                    acc.0 + b.txretries,
                    acc.1 + b.connects.unwrap_or(0) as u64,
                    acc.2 + b.tx,
                )
            });

        counter!(
            "deltaforge_kafka_requests_total",
            "pipeline" => self.pipeline.clone(),
            "sink" => self.sink_id.clone(),
        )
        .absolute(total_requests);

        counter!(
            "deltaforge_kafka_produce_retries_total",
            "pipeline" => self.pipeline.clone(),
            "sink" => self.sink_id.clone(),
        )
        .absolute(total_retries);

        counter!(
            "deltaforge_sink_reconnects_total",
            "pipeline" => self.pipeline.clone(),
            "sink" => self.sink_id.clone(),
        )
        .absolute(total_connects);

        gauge!(
            "deltaforge_kafka_producer_queue_messages",
            "pipeline" => self.pipeline.clone(),
            "sink" => self.sink_id.clone(),
        )
        .set(statistics.msg_cnt as f64);

        gauge!(
            "deltaforge_kafka_producer_queue_bytes",
            "pipeline" => self.pipeline.clone(),
            "sink" => self.sink_id.clone(),
        )
        .set(statistics.msg_size as f64);
    }
}

/// The connection settings of this sink's clients: `(defaults, base)`.
/// `defaults` has the brokers, the client id and the security defaults;
/// `base` adds `client_conf` and the referenced credentials over them.
fn connection_config(
    cfg: &KafkaSinkCfg,
    creds: &crate::ResolvedSinkCreds,
) -> anyhow::Result<(ClientConfig, ClientConfig)> {
    let mut defaults = ClientConfig::new();
    defaults
        .set("bootstrap.servers", &cfg.brokers)
        .set("client.id", format!("deltaforge-{}", cfg.id))
        .set("socket.keepalive.enable", "true");
    let roots_pem = df_tls::default_roots_pem()
        .map_err(|e| anyhow::anyhow!("kafka sink {}: {e}", cfg.id))?;
    for (k, v) in
        security_defaults(&cfg.client_conf, creds, roots_pem.as_deref())
    {
        defaults.set(k, v);
    }
    let mut base = defaults.clone();
    for (k, v) in &cfg.client_conf {
        base.set(k, v);
    }
    for (k, v) in creds.iter() {
        base.set(k, v);
    }
    record_cert_expiry(&cfg.id, &base);
    Ok((defaults, base))
}

/// librdkafka reads the certificate files itself: the expiry metric reads
/// them when a client is made.
fn record_cert_expiry(sink: &str, cfg: &ClientConfig) {
    let component = format!("sink {sink}");
    if let Some(cert) = cfg.get("ssl.certificate.location") {
        df_tls::expiry::record_client_file(&component, cert);
    }
    // "probe" is librdkafka's system store, not a file.
    if let Some(ca) = cfg.get("ssl.ca.location").filter(|ca| *ca != "probe") {
        df_tls::expiry::record_ca_file(&component, ca);
    }
}

/// Records the first TLS or SASL failure of a preflight client.
struct ProbeContext(SecurityFailure);

impl ClientContext for ProbeContext {
    fn error(&self, error: KafkaError, reason: &str) {
        if let Some(kind) = security_kind(error.rdkafka_error_code()) {
            self.0.record(kind, reason);
        }
    }
}

impl rdkafka::producer::ProducerContext for ProbeContext {
    type DeliveryOpaque = ();
    fn delivery(
        &self,
        _: &rdkafka::producer::DeliveryResult<'_>,
        _: Self::DeliveryOpaque,
    ) {
    }
}

/// The connection check of `deltaforge preflight`: a metadata request
/// with the connection settings the producer uses. Nothing is produced.
/// `Ok`: the number of brokers in the answer.
pub(crate) async fn probe(
    cfg: &KafkaSinkCfg,
    creds: &crate::ResolvedSinkCreds,
) -> Result<usize, df_tls::probe::ProbeError> {
    use df_tls::probe::{Failure, PROBE_TIMEOUT, ProbeError};
    let (_, base) = connection_config(cfg, creds)
        .map_err(|e| ProbeError::new(Failure::Config, format!("{e:#}")))?;
    let security = SecurityFailure::default();
    let producer: rdkafka::producer::BaseProducer<ProbeContext> = base
        .create_with_context(ProbeContext(security.clone()))
        .map_err(|e| ProbeError::new(Failure::Config, e.to_string()))?;
    let seen = security.clone();
    let answer = tokio::task::spawn_blocking(move || {
        let answer = producer
            .client()
            .fetch_metadata(None, PROBE_TIMEOUT)
            .map(|m| m.brokers().len());
        // The client's errors reach its context only when it is polled:
        // serve them to find a TLS or SASL cause.
        if answer.is_err() {
            for _ in 0..10 {
                producer.poll(Duration::from_millis(100));
                if seen.get().is_some() {
                    break;
                }
            }
        }
        answer
    })
    .await
    .map_err(|e| ProbeError::new(Failure::Config, e.to_string()))?;
    answer.map_err(|e| match security.get() {
        Some(cause) if cause.starts_with("TLS") => {
            ProbeError::new(Failure::Handshake, cause)
        }
        Some(cause) => ProbeError::new(Failure::Authentication, cause),
        None => ProbeError::new(
            Failure::Unreachable,
            format!("no broker answered in {} s: {e}", PROBE_TIMEOUT.as_secs()),
        ),
    })
}

/// Default linger time for batching (ms).
/// Keep at 5ms: the coordinator enqueues entire batches (hundreds–thousands of
/// messages) in one burst, so rdkafka batches naturally without needing a long
/// linger wait. Higher values (20ms+) bottleneck throughput on small batches.
const DEFAULT_LINGER_MS: &str = "5";
/// The most threads an Avro batch is encoded on.
const MAX_ENCODE_WORKERS: usize = 64;

/// Default linger time of an Avro sink (ms). Its batch is encoded in full
/// before any record is enqueued, so linger has nothing left to gather:
/// every batch's requests are already full (as many records per request at
/// 1 ms as at 5 ms), and a longer linger only delays the batch's last
/// request, which the batch's acknowledgement waits for.
const DEFAULT_AVRO_LINGER_MS: &str = "1";

/// The security settings that apply unless `client_conf` (or a secret
/// reference) sets them: TLS (`ssl`), and the trusted CA certificates. The
/// CAs are the system's (`probe`: the built-in OpenSSL does not know the
/// system's CA paths), or `roots_pem` (the system roots and the process CA
/// file, [`df_tls::default_roots_pem`]) when it is set. Plaintext is only
/// the operator's explicit choice.
fn security_defaults(
    conf: &std::collections::HashMap<String, String>,
    creds: &crate::ResolvedSinkCreds,
    roots_pem: Option<&str>,
) -> Vec<(&'static str, String)> {
    let set =
        |k: &str| conf.contains_key(k) || creds.iter().any(|(c, _)| c == k);
    let mut out = Vec::new();
    let explicit =
        conf.get("security.protocol")
            .map(String::as_str)
            .or_else(|| {
                creds
                    .iter()
                    .find(|(k, _)| *k == "security.protocol")
                    .map(|(_, v)| v)
            });
    let protocol = match explicit {
        Some(p) => p.to_ascii_lowercase(),
        None => {
            out.push(("security.protocol", "ssl".to_string()));
            "ssl".to_string()
        }
    };
    let tls = matches!(protocol.as_str(), "ssl" | "sasl_ssl");
    if tls
        && !set("ssl.ca.location")
        && !set("ssl.ca.pem")
        && !set("ssl.ca.certificate.stores")
    {
        out.push(match roots_pem {
            Some(pem) => ("ssl.ca.pem", pem.to_string()),
            None => ("ssl.ca.location", "probe".to_string()),
        });
    }
    out
}

/// The producer's `linger.ms` unless `client_conf` sets it.
fn default_linger_ms(encoding: &EncodingCfg) -> &'static str {
    match encoding {
        EncodingCfg::Avro(_) | EncodingCfg::Protobuf(_) => {
            DEFAULT_AVRO_LINGER_MS
        }
        EncodingCfg::Json => DEFAULT_LINGER_MS,
    }
}
const DEFAULT_BATCH_SIZE: &str = "1048576"; // 1 MB — rdkafka default (16 KB) is too small for high throughput

/// Kafka sink with idempotent production and optional exactly-once semantics.
pub struct KafkaSink {
    id: String,
    pipeline: String,
    cfg: KafkaSinkCfg,
    /// The producer, made again when a certificate file changes
    /// ([`KafkaSink::reload_if_changed`]).
    slot: std::sync::Mutex<ProducerSlot>,
    /// The producer's settings, for a producer made again.
    producer_cfg: ClientConfig,
    /// The certificate files librdkafka reads when a producer is made.
    certs: df_tls::reload::FileWatch,
    /// Calls that use the producer hold it shared; a new producer replaces
    /// the current one only when no call holds it (between batches, never
    /// in an open transaction).
    calls: tokio::sync::RwLock<()>,

    /// static fallback (kept for fast path)
    topic: String,

    topic_template: CompiledTemplate,
    key_template: Option<CompiledTemplate>,
    /// The key of an event without a routing key or a `key` template: the
    /// table and the row's primary key values.
    default_key: crate::row_key::DefaultKey,

    /// Envelope for wrapping events (Native, Debezium, CloudEvents)
    envelope: Box<dyn Envelope>,
    /// Native-JSON rendering settings (`json_wide_integers`).
    json_opts: deltaforge_core::NativeOpts,

    /// Encoding type (used for content-type headers)
    #[allow(dead_code)]
    encoding: EncodingType,

    /// Avro encoder (present when encoding is Avro)
    avro_encoder: Option<AvroEncoder>,

    /// Cancellation token for graceful shutdown.
    cancel: CancellationToken,

    /// Per-message send timeout.
    send_timeout: Duration,

    /// Whether this sink uses Kafka transactions for exactly-once delivery.
    transactional: bool,

    /// The producer's `transactional.id` (transactional mode).
    transactional_id: String,

    /// Connection and security settings without the producer's, for the
    /// progress topic's admin client and reader.
    client_base: ClientConfig,

    /// Exactly-once delivery state, set by [`KafkaSink::start_exactly_once`]
    /// before the first batch.
    eos: Option<ExactlyOnce>,

    /// The source transaction delivered in pieces whose Kafka transaction
    /// is open (exactly-once only).
    open_split: std::sync::Mutex<Option<OpenSplit>>,

    /// Set for the whole call of a piece (the open split is taken out of
    /// `open_split` during it): no new producer while it is set.
    in_piece: std::sync::atomic::AtomicBool,

    /// `transaction.timeout.ms`: a split transaction open longer than this
    /// is aborted by the broker.
    txn_timeout: Duration,

    /// The first TLS or SASL failure of the producer.
    security: SecurityFailure,
}

/// The sink's producer and when it was made.
struct ProducerSlot {
    producer: Arc<FutureProducer<KafkaMetricsContext>>,
    created: Instant,
    /// After a new producer could not be made, the next try is not before
    /// this time.
    next_try: Instant,
}

/// The certificate files of a librdkafka configuration ("probe" is the
/// system store, not a file).
fn cert_files(cfg: &ClientConfig) -> Vec<std::path::PathBuf> {
    [
        "ssl.ca.location",
        "ssl.certificate.location",
        "ssl.key.location",
        "ssl.keystore.location",
    ]
    .iter()
    .filter_map(|k| cfg.get(k))
    .filter(|v| *v != "probe")
    .map(std::path::PathBuf::from)
    .collect()
}

/// The default `transaction.timeout.ms` of an exactly-once sink.
pub const DEFAULT_TXN_TIMEOUT_MS: u64 = 60_000;

/// A source transaction delivered in pieces, written into one open Kafka
/// transaction until its last piece.
#[derive(Debug, Clone, PartialEq, Eq)]
struct OpenSplit {
    tx_id: String,
    /// The index the next piece must have.
    next_index: u32,
    /// Whether the Kafka transaction has begun (a piece whose rows all went
    /// to the dead-letter queue begins nothing).
    began: bool,
    /// When the Kafka transaction began.
    began_at: Option<Instant>,
}

/// What a delivery does with the Kafka transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TxnStep {
    /// Begin and commit (a whole batch).
    Whole,
    /// Begin, do not commit (the first piece).
    Begin,
    /// Write into the open transaction, do not commit (a middle piece).
    Continue,
    /// Write into the open transaction, then the progress record, and
    /// commit (the last piece).
    Finish,
}

impl TxnStep {
    fn commits(self) -> bool {
        matches!(self, Self::Whole | Self::Finish)
    }
}

/// The open split after `piece` arrives with `open` as the current one, and
/// whether an open Kafka transaction must be aborted first: a piece 0 while
/// a split is open means the source sent the transaction again from its
/// start. Any other piece must continue the open split in order.
fn next_split(
    open: Option<OpenSplit>,
    piece: &deltaforge_core::Piece,
) -> Result<(OpenSplit, bool), String> {
    match open {
        _ if piece.index == 0 => {
            let abort = open.as_ref().is_some_and(|o| o.began);
            Ok((
                OpenSplit {
                    tx_id: piece.tx_id.clone(),
                    next_index: 0,
                    began: false,
                    began_at: None,
                },
                abort,
            ))
        }
        Some(o) if o.tx_id == piece.tx_id && o.next_index == piece.index => {
            Ok((o, false))
        }
        Some(o) => Err(format!(
            "piece {} of transaction {} arrived while piece {} of \
             transaction {} was expected",
            piece.index, piece.tx_id, o.next_index, o.tx_id
        )),
        None => Err(format!(
            "piece {} of transaction {} arrived without its first piece",
            piece.index, piece.tx_id
        )),
    }
}

/// The class of a split transaction failure, from the error text. The
/// broker reports an abort for its transaction timeout as an invalid
/// producer epoch, as it does a fence: a failure at or after the timeout
/// since the begin is `timeout`, an earlier one `fenced`.
fn split_cause(
    error: &str,
    open_for: Option<Duration>,
    timeout: Duration,
) -> &'static str {
    let e = error.to_lowercase();
    if e.contains("fenced") || e.contains("epoch") {
        if open_for.is_some_and(|d| d >= timeout) {
            "timeout"
        } else {
            "fenced"
        }
    } else if e.contains("aborted") || e.contains("abort") {
        "abort"
    } else {
        "delivery"
    }
}

/// The broker's default `transaction.max.timeout.ms`.
const BROKER_DEFAULT_MAX_TXN_TIMEOUT_MS: u64 = 900_000;

/// `transaction.timeout.ms` of `cfg` and a startup warning, if any. Set
/// only with `exactly_once`; never 0.
fn txn_timeout(
    cfg: &KafkaSinkCfg,
) -> anyhow::Result<(Duration, Option<String>)> {
    let Some(ms) = cfg.transaction_timeout_ms else {
        return Ok((Duration::from_millis(DEFAULT_TXN_TIMEOUT_MS), None));
    };
    anyhow::ensure!(
        cfg.exactly_once == Some(true),
        "sink {}: transaction_timeout_ms needs exactly_once: true",
        cfg.id
    );
    anyhow::ensure!(
        ms > 0,
        "sink {}: transaction_timeout_ms must be above 0",
        cfg.id
    );
    let warn = (ms > BROKER_DEFAULT_MAX_TXN_TIMEOUT_MS).then(|| {
        format!(
            "sink {}: transaction_timeout_ms {ms} is above the broker's default \
             transaction.max.timeout.ms ({BROKER_DEFAULT_MAX_TXN_TIMEOUT_MS}): \
             the broker must allow it, or init_transactions fails",
            cfg.id
        )
    });
    Ok((Duration::from_millis(ms), warn))
}

/// The producer timeouts of an exactly-once sink: 30 s per message and
/// delivery, 15 s per request, capped at `transaction.timeout.ms` (which
/// librdkafka requires).
fn transactional_timeouts(txn: Duration) -> [(&'static str, String); 3] {
    let cap = |ms: u128| ms.min(txn.as_millis()).to_string();
    [
        ("message.timeout.ms", cap(30_000)),
        ("delivery.timeout.ms", cap(30_000)),
        ("request.timeout.ms", cap(15_000)),
    ]
}

/// The exactly-once state of a transactional sink (`docs/src/guarantees.md`).
struct ExactlyOnce {
    /// Orders source positions (durable watermarks).
    comparator: Arc<dyn deltaforge_core::CheckpointComparator>,
    topic: String,
    partition: i32,
    key: String,
    /// The watermark of the last committed progress record.
    committed: std::sync::Mutex<Option<Vec<u8>>>,
}

/// The progress record one transaction writes, and the position before it.
struct ProgressWrite<'a> {
    eos: &'a ExactlyOnce,
    record: Vec<u8>,
    /// The batch's checkpoint (the uncertainty incident's boundary).
    boundary: &'a [u8],
    watermark: &'a [u8],
    previous: Option<Vec<u8>>,
}

/// How long the start step may take to reach the progress topic.
const PROGRESS_TIMEOUT: Duration = Duration::from_secs(30);

impl KafkaSink {
    /// Create a new Kafka sink.
    ///
    /// # Arguments
    ///
    /// * `cfg` - Kafka sink configuration
    /// * `cancel` - Cancellation token for graceful shutdown
    ///
    /// # Producer Configuration
    ///
    /// The producer is configured with sensible defaults:
    /// - Idempotent production (prevents duplicates on retry)
    /// - LZ4 compression
    /// - 5ms linger for micro-batching (1ms for Avro: see
    ///   [`default_linger_ms`])
    /// - Appropriate timeouts for reliability
    ///
    /// User-provided `client_conf` overrides are applied last.
    #[instrument(skip_all, fields(sink_id = %cfg.id, topic = %cfg.topic))]
    pub fn new(
        cfg: &KafkaSinkCfg,
        cancel: CancellationToken,
        pipeline: &str,
        source_schemas: Option<Arc<dyn SourceSchemaProvider>>,
        creds: &crate::ResolvedSinkCreds,
    ) -> anyhow::Result<Self> {
        Self::build(cfg, cancel, pipeline, source_schemas, creds, None)
    }

    /// The producer a replay job writes to an exactly-once sink's topics
    /// with (`allow_duplicates`): transactional under its own id
    /// (`deltaforge-{pipeline}-{sink}-replay-{job}`, never fencing the live
    /// producer) and without a progress record, so the sink's committed
    /// position never moves. Its batches are deliberate duplicates.
    pub fn new_replay(
        cfg: &KafkaSinkCfg,
        cancel: CancellationToken,
        pipeline: &str,
        source_schemas: Option<Arc<dyn SourceSchemaProvider>>,
        creds: &crate::ResolvedSinkCreds,
        job: &str,
    ) -> anyhow::Result<Self> {
        Self::build(
            cfg,
            cancel,
            pipeline,
            source_schemas,
            creds,
            Some(format!("deltaforge-{}-{}-replay-{job}", pipeline, cfg.id)),
        )
    }

    fn build(
        cfg: &KafkaSinkCfg,
        cancel: CancellationToken,
        pipeline: &str,
        source_schemas: Option<Arc<dyn SourceSchemaProvider>>,
        creds: &crate::ResolvedSinkCreds,
        transactional_id: Option<String>,
    ) -> anyhow::Result<Self> {
        if let Some(n) = cfg.encode_workers
            && !(1..=MAX_ENCODE_WORKERS).contains(&n)
        {
            anyhow::bail!(
                "encode_workers must be from 1 to {MAX_ENCODE_WORKERS} (got {n})"
            );
        }
        let (mut client_cfg, client_base) = connection_config(cfg, creds)?;
        let transactional_id = transactional_id
            .unwrap_or_else(|| format!("deltaforge-{}-{}", pipeline, cfg.id));

        // Batching and compression
        client_cfg
            .set("compression.type", "lz4")
            .set("linger.ms", default_linger_ms(&cfg.encoding))
            .set("batch.size", DEFAULT_BATCH_SIZE);

        // Reliability settings
        let transactional = cfg.exactly_once == Some(true);

        // Timeout configuration.
        // When transactional, all timeouts must be <= transaction.timeout.ms
        // (default 60000ms). Use shorter timeouts to stay within the bound.
        let (txn_timeout, txn_warning) = txn_timeout(cfg)?;
        if let Some(w) = txn_warning {
            warn!("{w}");
        }
        if transactional {
            client_cfg
                .set(
                    "transaction.timeout.ms",
                    txn_timeout.as_millis().to_string(),
                )
                .set("retry.backoff.ms", "100");
            for (k, v) in transactional_timeouts(txn_timeout) {
                client_cfg.set(k, v);
            }
        } else {
            client_cfg
                .set("message.timeout.ms", "60000")
                .set("delivery.timeout.ms", "120000")
                .set("request.timeout.ms", "30000")
                .set("retry.backoff.ms", "100");
        }
        if transactional {
            // Exactly-once: transactional semantics.
            // transactional.id must be stable across restarts to allow the
            // broker to fence zombie producers from a previous incarnation.
            client_cfg
                .set("transactional.id", &transactional_id)
                .set("enable.idempotence", "true")
                .set("acks", "all")
                .set("retries", "1000000") // rdkafka caps appropriately
                .set("max.in.flight.requests.per.connection", "5");
        } else {
            // At-least-once: idempotent production
            client_cfg
                .set("enable.idempotence", "true")
                .set("acks", "all")
                .set("retries", "10")
                .set("max.in.flight.requests.per.connection", "5");
        }

        // Enable rdkafka statistics for broker-level metrics
        client_cfg.set("statistics.interval.ms", STATS_INTERVAL_MS);

        // Apply user overrides last
        for (k, v) in &cfg.client_conf {
            client_cfg.set(k, v);
        }
        // Merge resolved client_conf references (protected runtime values, e.g.
        // sasl.password). A key cannot collide with an inline one (rejected during
        // resolution).
        for (k, v) in creds.iter() {
            client_cfg.set(k, v);
        }

        let security = SecurityFailure::default();
        let context = KafkaMetricsContext {
            pipeline: pipeline.to_string(),
            sink_id: cfg.id.clone(),
            security: security.clone(),
        };
        let created = Instant::now();
        let producer: FutureProducer<KafkaMetricsContext> =
            client_cfg.create_with_context(context).with_context(|| {
                format!(
                    "creating kafka producer for {}",
                    redact_brokers(&cfg.brokers)
                )
            })?;

        let send_timeout = cfg
            .send_timeout_secs
            .map(|s| Duration::from_secs(s as u64))
            .unwrap_or(DEFAULT_SEND_TIMEOUT);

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

        // routing templates
        let topic_template = CompiledTemplate::parse(&cfg.topic)
            .map_err(|e| anyhow::anyhow!("invalid topic template: {}", e))?;

        let key_template = cfg
            .key
            .as_ref()
            .map(|k| CompiledTemplate::parse(k))
            .transpose()
            .map_err(|e| anyhow::anyhow!("invalid key template: {}", e))?;

        if !topic_template.is_static() {
            info!(
                template = %cfg.topic,
                "topic uses dynamic routing template"
            );
        }

        // Initialize transactions if exactly-once is enabled.
        // Retry with backoff because the broker may not be ready yet during startup.
        if transactional {
            let mut retry_policy = common::retry::RetryPolicy::new(
                Duration::from_secs(1),
                Duration::from_secs(30),
                0.2,
                Some(10),
            );
            let mut attempt = 0u32;
            loop {
                attempt += 1;
                match producer
                    .init_transactions(std::time::Duration::from_secs(30))
                {
                    Ok(()) => {
                        info!(sink_id = %cfg.id, "kafka transactions initialized");
                        break;
                    }
                    Err(e) => {
                        if let Some(why) = security.get() {
                            anyhow::bail!("kafka sink {}: {why}", cfg.id);
                        }
                        if !retry_policy.should_retry(attempt) {
                            anyhow::bail!(
                                "init_transactions failed after retries for sink {} — \
                                 is the Kafka broker reachable? Last error: {e}",
                                cfg.id
                            );
                        }
                        let delay = retry_policy.next_backoff();
                        warn!(
                            sink_id = %cfg.id,
                            error = %e,
                            delay_ms = delay.as_millis(),
                            "init_transactions failed, retrying"
                        );
                        // Blocking sleep is acceptable here — this is sync construction
                        // and runs once at pipeline startup, not on the hot path.
                        std::thread::sleep(delay);
                    }
                }
            }
        }

        info!(
            brokers = %redact_brokers(&cfg.brokers),
            topic = %cfg.topic,
            envelope = %envelope_type.name(),
            encoding = encoding_type.name(),
            exactly_once = transactional,
            send_timeout_ms = send_timeout.as_millis(),
            "kafka sink created"
        );

        Ok(Self {
            id: cfg.id.clone(),
            pipeline: pipeline.to_string(),
            cfg: cfg.clone(),
            slot: std::sync::Mutex::new(ProducerSlot {
                producer: Arc::new(producer),
                created,
                next_try: created,
            }),
            certs: df_tls::reload::FileWatch::new(
                cert_files(&client_cfg),
                df_tls::reload::CLIENT_CHECK_EVERY,
            ),
            producer_cfg: client_cfg,
            calls: tokio::sync::RwLock::new(()),
            topic: cfg.topic.clone(),
            topic_template,
            key_template,
            default_key: crate::row_key::DefaultKey::new(None),
            envelope: envelope_type.build(),
            json_opts: deltaforge_core::NativeOpts {
                wide_integers: cfg.json_wide_integers,
            },
            encoding: encoding_type,
            avro_encoder,
            cancel,
            send_timeout,
            transactional,
            transactional_id,
            client_base,
            eos: None,
            open_split: std::sync::Mutex::new(None),
            in_piece: std::sync::atomic::AtomicBool::new(false),
            txn_timeout,
            security,
        })
    }

    /// The exactly-once start step, before the first batch and before the
    /// source resumes: create the progress topic when missing (or refuse an
    /// unsafe one) and read this sink's last committed position. Runs after
    /// `init_transactions` (in [`KafkaSink::new`]), which ended any
    /// transaction a previous instance left open, so the read sees every
    /// committed record. Returns that record, if any.
    pub async fn start_exactly_once(
        &mut self,
        comparator: Arc<dyn deltaforge_core::CheckpointComparator>,
    ) -> anyhow::Result<Option<crate::kafka_progress::ProgressRecord>> {
        use crate::kafka_progress as progress;
        anyhow::ensure!(
            self.transactional,
            "sink {} is not exactly-once",
            self.id
        );
        let topic = self.cfg.progress_topic().to_string();
        let partitions =
            progress::ensure_topic(&self.client_base, &topic, PROGRESS_TIMEOUT)
                .await?;
        let key = progress::progress_key(&self.pipeline, &self.id);
        let partition = progress::partition_for(&key, partitions);
        let last = progress::read_last(
            &self.client_base,
            &topic,
            partition,
            &key,
            PROGRESS_TIMEOUT,
        )
        .await?;
        if let Some(r) = &last
            && (r.pipeline != self.pipeline || r.sink != self.id)
        {
            anyhow::bail!(
                "the progress record under {key} names pipeline {} sink {}",
                r.pipeline,
                r.sink
            );
        }
        info!(
            topic,
            partition,
            committed = last.is_some(),
            "exactly-once progress read"
        );
        self.eos = Some(ExactlyOnce {
            comparator,
            topic,
            partition,
            key,
            committed: std::sync::Mutex::new(
                last.as_ref().map(|r| r.watermark.clone()),
            ),
        });
        Ok(last)
    }

    /// Order `proposed` against `reference`; a generation start bound to
    /// exactly `reference` follows it.
    fn order(
        eos: &ExactlyOnce,
        proposed: &[u8],
        reference: &[u8],
    ) -> deltaforge_core::CheckpointOrder {
        use deltaforge_core::CheckpointOrder;
        match eos.comparator.order(proposed, reference) {
            CheckpointOrder::Incomparable
                if eos.comparator.start_follows(Some(reference), proposed) =>
            {
                CheckpointOrder::After
            }
            other => other,
        }
    }

    fn progress_record(&self, checkpoint: &[u8], watermark: &[u8]) -> Vec<u8> {
        crate::kafka_progress::ProgressRecord {
            pipeline: self.pipeline.clone(),
            sink: self.id.clone(),
            checkpoint: checkpoint.to_vec(),
            watermark: watermark.to_vec(),
            transactional_id: self.transactional_id.clone(),
        }
        .encode()
    }

    /// Enqueue the transaction's progress record to its partition.
    fn enqueue_progress(
        &self,
        write: &ProgressWrite<'_>,
    ) -> Result<DeliveryFuture, KafkaError> {
        let record = FutureRecord::to(&write.eos.topic)
            .partition(write.eos.partition)
            .key(&write.eos.key)
            .payload(&write.record);
        self.producer().send_result(record).map_err(|(e, _)| e)
    }

    /// The commit of a transaction carrying a progress record failed in a
    /// way no read could settle yet: a `sink_ack_uncertain` incident naming
    /// the position proposed and the one before it, settled by reading the
    /// progress record ([`Sink::settle_uncertain`]).
    fn progress_uncertain(
        &self,
        write: &ProgressWrite<'_>,
        attempts: u32,
        reason: &str,
    ) -> SinkError {
        use sha2::Digest as _;
        let digest = |b: &[u8]| hex::encode(sha2::Sha256::digest(b));
        let object = format!("{}/{}", write.eos.topic, write.eos.key);
        let expected = write
            .previous
            .as_deref()
            .map(digest)
            .unwrap_or_else(|| "genesis".into());
        let content = digest(write.watermark);
        crate::incident::ack_uncertain(
            &self.id,
            write.boundary,
            u64::from(attempts),
            crate::incident::ConditionalWrite {
                object_key: &object,
                expected_generation: &expected,
                content: &content,
            },
            uncertain_commit(attempts, reason),
        )
    }

    /// A transaction holding only a progress record (a generation start).
    async fn commit_progress_only(
        &self,
        write: &ProgressWrite<'_>,
    ) -> SinkResult<()> {
        let _call = self.calls.read().await;
        if let Err(e) = self.producer().begin_transaction() {
            return Err(SinkError::Connect {
                details: format!("begin_transaction failed: {e}").into(),
            });
        }
        let delivered = match self.enqueue_progress(write) {
            Ok(d) => d.await,
            Err(e) => {
                self.abort_after_failure();
                return Err(SinkError::Backpressure {
                    details: format!("progress record: {e}").into(),
                });
            }
        };
        if !matches!(delivered, Ok(Ok(_))) {
            self.abort_after_failure();
            return Err(SinkError::Backpressure {
                details: "progress record not delivered".into(),
            });
        }
        match finish_transaction(&ProducerTxn(&self.producer())) {
            TxnEnd::Committed => Ok(()),
            TxnEnd::Aborted(reason) => Err(SinkError::Connect {
                details: format!("progress commit aborted: {reason}").into(),
            }),
            TxnEnd::Uncertain { attempts, reason } => {
                Err(self.progress_uncertain(write, attempts, &reason))
            }
        }
    }

    /// A record of an Avro batch prepared without waiting: `None` for one
    /// the asynchronous path prepares (a schema not registered yet, a DDL or
    /// raw-payload event), otherwise its record or its error exactly as that
    /// path would give them.
    fn prepare_cached<'a>(
        &'a self,
        e: &'a Event,
        encoder: &mut deltaforge_core::encoding::avro::CachedEncoder<'_>,
    ) -> Option<SinkResult<Prepared<'a>>> {
        if e.ddl.is_some() || e.routing.as_ref().is_some_and(|r| r.raw_payload)
        {
            return None;
        }
        let topic = match self.resolve_topic(e) {
            Ok(t) => t,
            Err(err) => return Some(Err(err)),
        };
        let envelope = match self.envelope.wrap(e, self.json_opts) {
            Ok(v) => v,
            Err(err) => {
                return Some(Err(
                    deltaforge_core::encoding::EncodingError::from(err)
                        .into_sink_error_for(&self.id),
                ));
            }
        };
        let payload = match encoder.encode(&topic, e, &envelope)? {
            Ok(b) => b.to_vec(),
            Err(err) => {
                warn!(
                    table = %e.source.table,
                    error = %err,
                    "Avro encoding failed"
                );
                return Some(Err(err.into_sink_error_for(&self.id)));
            }
        };
        // On an encoding thread (no runtime): the default key only from the
        // cache that `check_default_keys` filled; a miss is prepared by the
        // delivery task.
        let key = if self.has_explicit_key(e) {
            self.key_of(e)
        } else {
            match self.default_key.key_if_cached(e)? {
                Ok(k) => Ok(k),
                Err(err) => Err(crate::row_key::key_error(&self.id, err)),
            }
        };
        let key = match key {
            Ok(k) => k,
            Err(err) => return Some(Err(err)),
        };
        let headers = self.build_headers(e);
        let prepared = (payload, topic, key, headers);
        if let Err(err) = self.check_size(&prepared) {
            return Some(Err(err));
        }
        Some(Ok(prepared))
    }

    /// The records of an Avro batch prepared on `encode_workers` threads
    /// (contiguous slices of the batch, results in its order), when more
    /// than one is configured and the runtime can lend its thread; empty
    /// otherwise (the batch is prepared on the delivery task).
    fn prepare_parallel<'a>(
        &'a self,
        events: &'a [Event],
    ) -> Vec<Option<SinkResult<Prepared<'a>>>> {
        let workers = self.cfg.encode_workers.unwrap_or(1).min(events.len());
        let multi_thread =
            tokio::runtime::Handle::try_current().is_ok_and(|h| {
                h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread
            });
        let Some(encoder) = self.avro_encoder.as_ref() else {
            return Vec::new();
        };
        if workers < 2 || !multi_thread {
            return Vec::new();
        }
        let chunk = events.len().div_ceil(workers);
        // Each thread encodes one slice with an encoder of its own.
        let prepare = |slot: usize, part: &'a [Event]| {
            let mut cached = encoder.cached(slot);
            part.iter()
                .map(|e| self.prepare_cached(e, &mut cached))
                .collect::<Vec<_>>()
        };
        tokio::task::block_in_place(|| {
            std::thread::scope(|scope| {
                let rest: Vec<_> = events
                    .chunks(chunk)
                    .enumerate()
                    .skip(1)
                    .map(|(slot, part)| {
                        scope.spawn(move || prepare(slot, part))
                    })
                    .collect();
                let mut out = prepare(0, &events[..chunk]);
                for part in rest {
                    out.extend(
                        part.join().expect("an encoding thread panicked"),
                    );
                }
                out
            })
        })
    }

    /// Resolve topic, strict. Returns Err if template produces empty/invalid topic.
    fn resolve_topic<'a>(
        &'a self,
        event: &'a Event,
    ) -> SinkResult<std::borrow::Cow<'a, str>> {
        // 1. Check explicit routing override (empty string = no override)
        if let Some(t) =
            event.routing.as_ref().and_then(|r| r.effective_topic())
        {
            return Ok(t.into());
        }

        // 2. Resolve template (or return static, borrowed)
        if self.topic_template.is_static() {
            return Ok(self.topic.as_str().into());
        }

        let event_json = crate::payload::RouteView::new(event);

        let resolved = self
            .topic_template
            .resolve_strict(&event_json)
            .map_err(|e| SinkError::Routing {
                details: e.to_string().into(),
            })?;

        if resolved.is_empty() {
            return Err(SinkError::Routing {
                details: format!(
                    "topic template '{}' resolved to empty string",
                    self.topic_template.raw()
                )
                .into(),
            });
        }
        Ok(resolved.into())
    }

    /// The table lookup for the default key (the runner's; `None`: the
    /// default key is the table).
    pub fn with_table_resolver(
        mut self,
        table_resolver: Option<crate::row_key::TableResolver>,
    ) -> Self {
        self.default_key = crate::row_key::DefaultKey::new(table_resolver);
        self
    }

    /// Whether `event` has a routing key or the sink a `key` template, so
    /// the default key does not apply.
    fn has_explicit_key(&self, event: &Event) -> bool {
        event
            .routing
            .as_ref()
            .and_then(|r| r.key.as_deref())
            .is_some()
            || self.key_template.is_some()
    }

    /// The record key: the routing key, else the `key` template (lenient),
    /// else the default key (the table and the row's primary key values).
    fn resolve_key(
        &self,
        event: &Event,
    ) -> Result<String, crate::row_key::KeyError> {
        if let Some(k) = event.routing.as_ref().and_then(|r| r.key.as_deref()) {
            return Ok(k.to_string());
        }
        if let Some(ref tmpl) = self.key_template {
            if tmpl.is_static() {
                return Ok(tmpl.resolve_lenient(&serde_json::Value::Null));
            }
            let event_json = crate::payload::RouteView::new(event);
            return Ok(tmpl.resolve_lenient(&event_json));
        }
        self.default_key.key(event)
    }

    /// `resolve_key` as a sink error.
    fn key_of(&self, event: &Event) -> SinkResult<String> {
        self.resolve_key(event)
            .map_err(|err| crate::row_key::key_error(&self.id, err))
    }

    /// The producer's `message.max.bytes` (the default, or `client_conf`).
    fn max_message_bytes(&self) -> usize {
        self.producer_cfg
            .get("message.max.bytes")
            .and_then(|v| v.trim().parse().ok())
            .unwrap_or(DEFAULT_MESSAGE_MAX_BYTES)
    }

    /// A record over `message.max.bytes` fails on its own, before it is
    /// enqueued (so it never enters a batch's transaction).
    fn check_size(&self, p: &Prepared<'_>) -> SinkResult<()> {
        let size = record_size(&p.0, &p.2, p.3.as_ref());
        let limit = self.max_message_bytes();
        if size > limit {
            return Err(self.too_large_error(&format!(
                "a record of {size} bytes (payload, key and headers), the most is \
                 {limit} (message.max.bytes)"
            )));
        }
        Ok(())
    }

    /// A record too large: a DLQ-eligible `sink_conversion_failed`
    /// incident, class `message_too_large`.
    fn too_large_error(&self, details: &str) -> SinkError {
        use deltaforge_core::incident::{
            CauseCode, Component, EvidenceKey as K, ReasonCode, Retryability,
            SafetyState,
        };
        let draft = deltaforge_core::IncidentDraft::new(
            ReasonCode::SinkConversionFailed,
            Component::Sink {
                id: self.id.clone(),
            },
            Retryability::OperatorAction,
            SafetyState::HaltedSafe,
            CauseCode::SinkSerialization,
        )
        .discriminate("class", "message_too_large")
        .with_evidence(|ev| {
            ev.text(K::SinkId, &self.id)
                .text(K::ReasonClass, "message_too_large");
        });
        SinkError::incident(
            draft,
            SinkError::Serialization {
                details: format!("kafka sink {}: {details}", self.id).into(),
            },
        )
    }

    /// Send the records `indexes` of `events` (in order) one at a time, each
    /// its own request, after the broker refused their batch as too large.
    /// A record refused again alone is too large itself: a per-event failure.
    async fn send_alone(
        &self,
        events: &[Event],
        indexes: &[usize],
    ) -> Result<Vec<(usize, SinkError)>, SendAlone> {
        let mut failed = Vec::new();
        for &i in indexes {
            let e = &events[i];
            let prepared = async {
                let topic = self.resolve_topic(e)?;
                let payload = self.encode_event(e, &topic).await?;
                let key = self.key_of(e)?;
                Ok::<_, SinkError>((payload, topic, key, self.build_headers(e)))
            }
            .await;
            let (payload, topic, key, headers) = match prepared {
                Ok(p) => p,
                Err(err) if err.is_dlq_eligible() => {
                    failed.push((i, err));
                    continue;
                }
                Err(err) => return Err(SendAlone::Stop(err)),
            };
            let mut record =
                FutureRecord::to(&topic).payload(&payload).key(&key);
            if let Some(h) = headers {
                record = record.headers(h);
            }
            match self
                .producer()
                .send(record, Timeout::After(self.send_timeout))
                .await
            {
                Ok(_) => {}
                Err((err, _)) => match produce_class(&err) {
                    ProduceClass::TooLarge => failed.push((
                        i,
                        self.too_large_error(&format!(
                            "the broker refused the record alone: {err}"
                        )),
                    )),
                    ProduceClass::Permanent => {
                        return Err(SendAlone::Stop(self.refused_error(&err)));
                    }
                    ProduceClass::Transient => {
                        return Err(SendAlone::Retry(KafkaRetryError::from(
                            err,
                        )));
                    }
                },
            }
        }
        Ok(failed)
    }

    /// The fatal error of a produce error that stops the sink: a permanent
    /// refusal, or a record too large inside a transaction (an exactly-once
    /// batch cannot drop one record).
    fn stop_error(&self, e: &KafkaError) -> SinkError {
        if produce_class(e) == ProduceClass::Permanent {
            return self.refused_error(e);
        }
        SinkError::Fatal {
            details: format!(
                "kafka sink {}: message_too_large: a record is larger than the \
                 topic's limit, and an exactly-once batch cannot drop one record \
                 (raise the topic's max.message.bytes, or lower message.max.bytes \
                 so the record fails before it is sent): {e}",
                self.id
            )
            .into(),
        }
    }

    /// A permanent broker refusal: fatal (the pipeline stops).
    fn refused_error(&self, e: &KafkaError) -> SinkError {
        SinkError::Fatal {
            details: format!(
                "kafka sink {}: broker_refused: the broker refused the records and a \
                 retry cannot help: {e}",
                self.id
            )
            .into(),
        }
    }

    /// Start a batch: forget cached primary keys, then fail the batch (with
    /// nothing enqueued) when a table of it is not known to the lookup yet.
    fn check_default_keys(&self, events: &[Event]) -> SinkResult<()> {
        self.default_key.begin_batch();
        for e in events {
            if self.has_explicit_key(e) {
                continue;
            }
            self.default_key
                .ensure(e)
                .map_err(|err| crate::row_key::key_error(&self.id, err))?;
        }
        Ok(())
    }

    /// Build rdkafka OwnedHeaders from routing.headers.
    /// Kafka headers: the event's routing headers, and `df-type-mapping`,
    /// the mapping version its values are rendered with.
    /// Enqueue one prepared record, beginning the batch's transaction (in
    /// transactional mode) before its first record. A full queue is retried
    /// every 100 ms until `send_timeout`, as `FutureProducer::send` does.
    async fn enqueue(
        &self,
        (payload, topic, key, headers): Prepared<'_>,
        index: usize,
        began: &mut bool,
        deliveries: &mut Vec<(Option<usize>, DeliveryFuture)>,
        total_bytes: &mut u64,
    ) -> Result<(), Enqueue> {
        if self.transactional && !*began {
            if let Err(e) = self.producer().begin_transaction() {
                let is_fatal =
                    matches!(&e, KafkaError::Transaction(re) if re.is_fatal());
                // ProducerFenced or other fatal error — cannot recover: the
                // pipeline must stop; retrying is pointless.
                return Err(Enqueue::Begin(if is_fatal {
                    SinkError::Fatal {
                        details: format!("begin_transaction fatal: {e}").into(),
                    }
                } else {
                    SinkError::Connect {
                        details: format!("begin_transaction failed: {e}")
                            .into(),
                    }
                }));
            }
            *began = true;
        }
        *total_bytes += payload.len() as u64;
        let start = Instant::now();
        // The record takes its headers: librdkafka owns them once enqueued.
        let mut record = FutureRecord::to(&topic).payload(&payload).key(&key);
        if let Some(h) = headers {
            record = record.headers(h);
        }
        loop {
            match self.producer().send_result(record) {
                Ok(delivery) => {
                    deliveries.push((Some(index), delivery));
                    return Ok(());
                }
                Err((
                    KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull),
                    r,
                )) if start.elapsed() < self.send_timeout => {
                    record = r;
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err((e, _)) => return Err(Enqueue::Kafka(e)),
            }
        }
    }

    /// Abort the batch's transaction after a failure that stops the batch
    /// before its delivery reports.
    fn abort_after_failure(&self) {
        counter!(
            "deltaforge_sink_txn_aborts_total",
            "pipeline" => self.pipeline.clone(),
            "sink" => self.id.clone(),
        )
        .increment(1);
        if let Err(e) = self
            .producer()
            .abort_transaction(std::time::Duration::from_secs(10))
        {
            warn!(error = %e, "abort_transaction failed after a preparation failure");
        }
    }

    fn build_headers(&self, event: &Event) -> Option<OwnedHeaders> {
        let routing = event.routing.as_ref().and_then(|r| r.headers.as_ref());
        let mut headers =
            OwnedHeaders::new_with_capacity(1 + routing.map_or(0, |m| m.len()))
                .insert(Header {
                    key: "df-type-mapping",
                    value: Some(event.type_mapping.as_str().as_bytes()),
                });
        if let Some(map) = routing {
            for (k, v) in map {
                headers = headers.insert(Header {
                    key: k,
                    value: Some(v.as_bytes()),
                });
            }
        }
        Some(headers)
    }

    /// Serialize event using configured envelope (JSON path only).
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
        topic: &str,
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
                .encode_ddl(topic, event)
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
            .encode_event(topic, event, &envelope)
            .await
            .map_err(|e| {
                warn!(
                    table = %event.source.table,
                    error = %e,
                    "Avro encoding failed"
                );
                e.into_sink_error_for(&self.id)
            })?;

        Ok(bytes.to_vec())
    }

    /// Serialize event, choosing JSON or Avro path.
    async fn encode_event(
        &self,
        event: &Event,
        topic: &str,
    ) -> SinkResult<Vec<u8>> {
        if self.avro_encoder.is_some() {
            self.serialize_event_avro(event, topic).await
        } else {
            self.serialize_event(event)
        }
    }
}

#[async_trait]
impl Sink for KafkaSink {
    /// An exactly-once sink commits its progress record with each batch.
    fn writes_progress(&self) -> bool {
        self.eos.is_some()
    }

    /// Avro carries no value for a column the source did not send.
    fn requires_complete_rows(&self) -> bool {
        matches!(self.encoding, EncodingType::Avro | EncodingType::Protobuf)
    }

    /// Nothing is buffered after an acknowledged batch: every record of an acknowledged batch had its delivery report (`acks=all`) before `send_batch` returned (and its transaction committed, in transactional mode), and a
    /// barrier is delivered only after every earlier batch was acknowledged.
    /// An exactly-once sink moves its committed position into a new snapshot
    /// generation at its start barrier (a transaction holding only the
    /// progress record), so later batches order after it across a restart.
    async fn barrier(
        &self,
        kind: &deltaforge_core::BarrierKind,
        ctx: &deltaforge_core::SinkBatchContext,
    ) -> SinkResult<()> {
        use deltaforge_core::{BarrierKind, StartDecision};
        let (Some(eos), BarrierKind::GenerationStart(_)) = (&self.eos, kind)
        else {
            return Ok(());
        };
        let start = ctx.durable_watermark.as_deref().ok_or_else(|| {
            SinkError::Fatal {
                details: "a generation start barrier without a durable \
                          position"
                    .into(),
            }
        })?;
        let previous = eos.committed.lock().expect("committed").clone();
        match eos.comparator.generation_start(previous.as_deref(), start) {
            (StartDecision::Already, _) => Ok(()),
            (StartDecision::Move, Some(recorded)) => {
                let write = ProgressWrite {
                    eos,
                    record: self
                        .progress_record(ctx.checkpoint.as_bytes(), &recorded),
                    boundary: ctx.checkpoint.as_bytes(),
                    watermark: &recorded,
                    previous,
                };
                self.commit_progress_only(&write).await?;
                *eos.committed.lock().expect("committed") = Some(recorded);
                Ok(())
            }
            _ => Err(SinkError::Fatal {
                details: format!(
                    "exactly-once sink {}: the snapshot generation cannot \
                     start from its committed position",
                    self.id
                )
                .into(),
            }),
        }
    }

    /// An uncertain exactly-once commit is settled by this sink's progress
    /// record: the position the transaction proposed is there (committed),
    /// or the position before it still is (not committed). Anything else,
    /// or a failed read, proves nothing.
    async fn settle_uncertain(
        &self,
        evidence: &deltaforge_core::incident::Evidence,
    ) -> deltaforge_core::BoundaryOutcome {
        use deltaforge_core::BoundaryOutcome;
        use deltaforge_core::incident::EvidenceKey as K;
        use sha2::Digest as _;
        let Some(eos) = &self.eos else {
            return BoundaryOutcome::Unknown;
        };
        let (Some(object), Some(expected), Some(content)) = (
            evidence.text_of(K::ObjectKey),
            evidence.text_of(K::ExpectedGeneration),
            evidence.text_of(K::ContentIdentity),
        ) else {
            return BoundaryOutcome::Unknown;
        };
        if object != format!("{}/{}", eos.topic, eos.key) {
            return BoundaryOutcome::Unknown;
        }
        let last = match crate::kafka_progress::read_last(
            &self.client_base,
            &eos.topic,
            eos.partition,
            &eos.key,
            PROGRESS_TIMEOUT,
        )
        .await
        {
            Ok(last) => last,
            Err(e) => {
                warn!(error = %e, "reading the progress record to settle a commit");
                return BoundaryOutcome::Unknown;
            }
        };
        let found = last
            .map(|r| hex::encode(sha2::Sha256::digest(&r.watermark)))
            .unwrap_or_else(|| "genesis".into());
        if found == content {
            BoundaryOutcome::Committed
        } else if found == expected {
            BoundaryOutcome::Absent
        } else {
            BoundaryOutcome::Unknown
        }
    }

    fn id(&self) -> &str {
        &self.id
    }

    fn required(&self) -> bool {
        self.cfg.required.unwrap_or(true)
    }

    #[instrument(skip_all, fields(sink_id = %self.id))]
    async fn send(&self, event: &Event) -> SinkResult<()> {
        // Transactional producers must wrap every send in begin/commit.
        // Delegate to send_batch which handles the transaction boundary.
        if self.transactional {
            return self
                .send_batch(std::slice::from_ref(event))
                .await
                .map(|_| ());
        }

        self.check_default_keys(std::slice::from_ref(event))?;
        let topic = self.resolve_topic(event)?;
        let payload = self.encode_event(event, &topic).await?;
        let key = self.key_of(event)?;

        let policy = RetryPolicy::new(
            Duration::from_millis(100),
            Duration::from_secs(10),
            0.2,
            Some(3),
        );

        let headers = self.build_headers(event);
        let size = record_size(&payload, &key, headers.as_ref());
        if size > self.max_message_bytes() {
            return Err(self.too_large_error(&format!(
                "a record of {size} bytes (payload, key and headers), the most is {} \
                 (message.max.bytes)",
                self.max_message_bytes()
            )));
        }

        let result = self.guarded(async { Ok(retry_async(
            |attempt| {
                let payload = payload.clone();
                let key = key.clone();
                let topic = topic.clone();
                let headers = headers.clone();
                async move {
                    debug!(attempt, key = %key, topic = %topic, "sending to kafka");

                    let mut record = FutureRecord::to(&topic)
                        .payload(&payload)
                        .key(&key);

                    if let Some(ref h) = headers {
                        record = record.headers(h.clone());
                    }

                    self.producer()
                        .send(record, Timeout::After(self.send_timeout))
                        .await
                        .map(|_| ())
                        .map_err(|(e, _msg)| KafkaRetryError::from(e))
                }
            },
            |e| e.is_retryable(),
            self.send_timeout,
            policy,
            &self.cancel,
            "kafka_send",
        )
        .await) })
        .await?;

        match result {
            Ok(_) => {
                debug!(topic = %topic, "event sent to kafka");
                Ok(())
            }
            Err(RetryOutcome::Failed(KafkaRetryError::MessageTooLarge)) => {
                Err(self.too_large_error(
                    "the broker refused the record as too large",
                ))
            }
            Err(outcome) => {
                Err(self.or_security(outcome_to_sink_error(outcome)))
            }
        }
    }

    #[instrument(skip_all, fields(sink_id = %self.id, count = events.len()))]
    async fn send_batch(&self, events: &[Event]) -> SinkResult<BatchResult> {
        if self.eos.is_some() {
            return Err(SinkError::Fatal {
                details: format!(
                    "exactly-once sink {} received a batch without its source \
                     position",
                    self.id
                )
                .into(),
            });
        }
        self.deliver(events, None, TxnStep::Whole, &mut false)
            .await
            .map(|(r, _)| r)
    }

    /// An exactly-once sink commits each batch with its progress record and
    /// never commits a source position twice: a batch at or before the last
    /// committed position is acknowledged without writing (the source
    /// replays from the lowest sink's position). Batches never straddle that
    /// position (the coordinator ends a batch there).
    #[instrument(skip_all, fields(sink_id = %self.id, count = events.len()))]
    async fn send_batch_with_context(
        &self,
        events: &[Event],
        ctx: &deltaforge_core::SinkBatchContext,
    ) -> SinkResult<BatchResult> {
        use deltaforge_core::CheckpointOrder;
        let Some(eos) = &self.eos else {
            return self.send_batch(events).await;
        };
        if let Some(piece) = &ctx.piece {
            return self.send_piece(events, ctx, eos, piece).await;
        }
        if let Some(open) = self.take_open_split() {
            return Err(self.abandon_split(
                &open,
                "a whole batch arrived while a split transaction was open"
                    .into(),
            ));
        }
        let watermark = ctx.durable_watermark.as_deref().ok_or_else(|| {
            SinkError::Fatal {
                details: format!(
                    "exactly-once sink {} needs the source's durable position, \
                     and this batch has none",
                    self.id
                )
                .into(),
            }
        })?;
        let previous = eos.committed.lock().expect("committed").clone();
        if let Some(prev) = &previous {
            match Self::order(eos, watermark, prev) {
                CheckpointOrder::After => {}
                CheckpointOrder::Before | CheckpointOrder::Equal => {
                    counter!(
                        "deltaforge_sink_exactly_once_skipped_batches_total",
                        "pipeline" => self.pipeline.clone(),
                        "sink" => self.id.clone(),
                    )
                    .increment(1);
                    debug!("batch already committed; skipped");
                    return Ok(BatchResult::ok());
                }
                CheckpointOrder::Incomparable => {
                    return Err(SinkError::Fatal {
                        details: format!(
                            "exactly-once sink {}: the batch's source position \
                             cannot be ordered against the committed one",
                            self.id
                        )
                        .into(),
                    });
                }
            }
        }
        let write = ProgressWrite {
            eos,
            record: self.progress_record(ctx.checkpoint.as_bytes(), watermark),
            boundary: ctx.checkpoint.as_bytes(),
            watermark,
            previous,
        };
        let (result, committed) = self
            .deliver(events, Some(&write), TxnStep::Whole, &mut false)
            .await?;
        if committed {
            *eos.committed.lock().expect("committed") =
                Some(watermark.to_vec());
        }
        Ok(result)
    }
}

impl KafkaSink {
    /// The open split, taken out (a failure leaves none).
    fn take_open_split(&self) -> Option<OpenSplit> {
        self.open_split.lock().expect("open split").take()
    }

    /// Abort the open Kafka transaction of `open` (its outcome is logged:
    /// nothing of it is visible either way) and the error that stops the
    /// pipeline.
    fn abandon_split(&self, open: &OpenSplit, why: String) -> SinkError {
        if open.began {
            self.abort_after_failure();
        }
        SinkError::Fatal {
            details: format!("kafka sink {}: {why}", self.id).into(),
        }
    }

    /// The `split_transaction_failed` incident around `cause`.
    fn split_failed(
        &self,
        tx_id: &str,
        pieces: u32,
        class: &str,
        cause: SinkError,
    ) -> SinkError {
        counter!(
            "deltaforge_sink_split_transaction_failures_total",
            "pipeline" => self.pipeline.clone(),
            "sink" => self.id.clone(),
            "cause" => class.to_string(),
        )
        .increment(1);
        deltaforge_core::incident::split_transaction_failed(
            &self.id, tx_id, pieces, class, cause,
        )
    }

    /// One piece of a source transaction delivered in pieces: written into
    /// one Kafka transaction that the last piece commits with the progress
    /// record. The last piece carries the transaction's end position: at or
    /// before the committed one, the transaction was committed before (a
    /// replay after a restart), and the Kafka transaction is aborted instead.
    async fn send_piece(
        &self,
        events: &[Event],
        ctx: &deltaforge_core::SinkBatchContext,
        eos: &ExactlyOnce,
        piece: &deltaforge_core::Piece,
    ) -> SinkResult<BatchResult> {
        use deltaforge_core::CheckpointOrder;
        use std::sync::atomic::Ordering;
        /// Clears `in_piece` however the call ends (also when dropped).
        struct InPiece<'a>(&'a std::sync::atomic::AtomicBool);
        impl Drop for InPiece<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::SeqCst);
            }
        }
        self.in_piece.store(true, Ordering::SeqCst);
        let _in_piece = InPiece(&self.in_piece);
        let (mut open, abort_first) =
            match next_split(self.take_open_split(), piece) {
                Ok(next) => next,
                Err(why) => {
                    // The open split (if any) was taken: abort its
                    // transaction, whichever producer state it is in.
                    self.abort_after_failure();
                    return Err(SinkError::Fatal {
                        details: format!("kafka sink {}: {why}", self.id)
                            .into(),
                    });
                }
            };
        if abort_first {
            warn!(
                sink_id = %self.id,
                tx_id = %piece.tx_id,
                "the source sent a split transaction again from its start: \
                 the open Kafka transaction is aborted"
            );
            self.abort_after_failure();
        }
        let mut write = None;
        let step = if piece.last {
            let watermark =
                ctx.durable_watermark.as_deref().ok_or_else(|| {
                    SinkError::Fatal {
                        details: format!(
                            "exactly-once sink {}: the last piece of a split \
                             transaction has no source position",
                            self.id
                        )
                        .into(),
                    }
                })?;
            let previous = eos.committed.lock().expect("committed").clone();
            if let Some(prev) = &previous {
                match Self::order(eos, watermark, prev) {
                    CheckpointOrder::After => {}
                    CheckpointOrder::Before | CheckpointOrder::Equal => {
                        if open.began {
                            self.abort_after_failure();
                        }
                        counter!(
                            "deltaforge_sink_exactly_once_skipped_batches_total",
                            "pipeline" => self.pipeline.clone(),
                            "sink" => self.id.clone(),
                        )
                        .increment(1);
                        debug!("split transaction already committed; aborted");
                        return Ok(BatchResult::ok());
                    }
                    CheckpointOrder::Incomparable => {
                        if open.began {
                            self.abort_after_failure();
                        }
                        return Err(SinkError::Fatal {
                            details: format!(
                                "exactly-once sink {}: the split \
                                 transaction's source position cannot be \
                                 ordered against the committed one",
                                self.id
                            )
                            .into(),
                        });
                    }
                }
            }
            write = Some(ProgressWrite {
                eos,
                record: self
                    .progress_record(ctx.checkpoint.as_bytes(), watermark),
                boundary: ctx.checkpoint.as_bytes(),
                watermark,
                previous,
            });
            TxnStep::Finish
        } else if piece.index == 0 {
            TxnStep::Begin
        } else {
            TxnStep::Continue
        };
        let started = Instant::now();
        let mut began = open.began;
        match self.deliver(events, write.as_ref(), step, &mut began).await {
            Ok((result, committed)) => {
                if began && open.began_at.is_none() {
                    open.began_at = Some(started);
                }
                open.began = began;
                if piece.last {
                    if committed && let Some(w) = &write {
                        *eos.committed.lock().expect("committed") =
                            Some(w.watermark.to_vec());
                    }
                } else {
                    open.next_index += 1;
                    *self.open_split.lock().expect("open split") = Some(open);
                }
                Ok(result)
            }
            Err(e) => {
                // An uncertain commit keeps its own incident (settled by
                // reading the progress record).
                if matches!(&e, SinkError::Incident { draft, .. }
                    if draft.reason_code
                        == deltaforge_core::incident::ReasonCode::SinkAckUncertain)
                {
                    return Err(e);
                }
                let open_for = open.began_at.map(|t| t.elapsed());
                let class =
                    split_cause(&format!("{e:#}"), open_for, self.txn_timeout);
                Err(self.split_failed(&piece.tx_id, piece.index + 1, class, e))
            }
        }
    }

    /// Deliver a batch (with `progress`, in the transaction that carries
    /// that progress record; returns whether it committed one).
    ///
    /// Batch send for Kafka: queue all messages, then await all deliveries.
    ///
    /// This leverages rdkafka's internal batching by:
    /// 1. Pre-serializing all events (fail fast on serialization errors)
    /// 2. Enqueuing all messages to rdkafka's buffer
    /// 3. Awaiting all delivery futures concurrently
    ///
    /// The `linger.ms` setting controls how long rdkafka waits to batch
    /// messages before sending.
    async fn deliver(
        &self,
        events: &[Event],
        progress: Option<&ProgressWrite<'_>>,
        step: TxnStep,
        began: &mut bool,
    ) -> SinkResult<(BatchResult, bool)> {
        self.guarded(self.deliver_unchecked(events, progress, step, began))
            .await
    }

    /// Runs `work` until it completes or librdkafka reports a TLS or SASL
    /// failure. A record waiting for its delivery report does not wait for
    /// its message timeout: the failure stops the work at once.
    async fn guarded<T>(
        &self,
        work: impl std::future::Future<Output = SinkResult<T>>,
    ) -> SinkResult<T> {
        if let Some(e) = self.security_error() {
            return Err(e);
        }
        self.reload_if_changed().await?;
        let _call = self.calls.read().await;
        tokio::select! {
            r = work => r.map_err(|e| self.or_security(e)),
            () = self.security.recorded() => Err(self
                .security_error()
                .expect("a recorded security failure")),
        }
    }

    /// The current producer.
    fn producer(&self) -> Arc<FutureProducer<KafkaMetricsContext>> {
        self.slot.lock().expect("producer slot").producer.clone()
    }

    /// Make the producer again when a certificate file changed after it
    /// was made: librdkafka reads the files only when a producer is made.
    /// Runs only when no call uses the producer. An exactly-once producer
    /// starts with `init_transactions` under the same `transactional.id`,
    /// as after a restart. A producer that cannot be made (a file that
    /// cannot be read) leaves the current one in use, and the next try
    /// waits [`df_tls::reload::CLIENT_CHECK_EVERY`]. A TLS or SASL failure
    /// of the new producer stops the sink, as it does at startup.
    async fn reload_if_changed(&self) -> SinkResult<()> {
        // A new producer would end the open Kafka transaction of a split.
        if self.in_piece.load(std::sync::atomic::Ordering::SeqCst)
            || self.open_split.lock().expect("open split").is_some()
        {
            return Ok(());
        }
        let due = {
            let slot = self.slot.lock().expect("producer slot");
            slot.next_try <= Instant::now()
                && self.certs.changed_since(slot.created)
        };
        if !due {
            return Ok(());
        }
        let Ok(_only) = self.calls.try_write() else {
            return Ok(());
        };
        let started = Instant::now();
        let cfg = self.producer_cfg.clone();
        let context = KafkaMetricsContext {
            pipeline: self.pipeline.clone(),
            sink_id: self.id.clone(),
            security: self.security.clone(),
        };
        let transactional = self.transactional;
        let made = tokio::task::spawn_blocking(move || {
            let producer: FutureProducer<KafkaMetricsContext> = cfg
                .create_with_context(context)
                .map_err(|e| (false, e.to_string()))?;
            if transactional {
                producer
                    .init_transactions(Duration::from_secs(30))
                    .map_err(|e| (true, e.to_string()))?;
            }
            Ok(producer)
        })
        .await
        .map_err(|e| SinkError::Connect {
            details: format!("making a new kafka producer: {e}").into(),
        })?;
        match made {
            Ok(producer) => {
                record_cert_expiry(&self.id, &self.producer_cfg);
                let old = std::mem::replace(
                    &mut *self.slot.lock().expect("producer slot"),
                    ProducerSlot {
                        producer: Arc::new(producer),
                        created: started,
                        next_try: started,
                    },
                );
                info!(
                    sink_id = %self.id,
                    "kafka producer made again with the changed certificate files"
                );
                // Every record of the old producer had its delivery report:
                // dropping it does not wait for records.
                tokio::task::spawn_blocking(move || drop(old));
                Ok(())
            }
            Err((initialized, e)) => {
                if let Some(e) = self.security_error() {
                    return Err(e);
                }
                if initialized {
                    // The new producer may have fenced the current one:
                    // the batch fails and the next call tries again.
                    return Err(SinkError::Connect {
                        details: format!(
                            "init_transactions of a new kafka producer: {e}"
                        )
                        .into(),
                    });
                }
                warn!(
                    sink_id = %self.id,
                    error = %e,
                    "a new kafka producer could not be made; the current one \
                     stays in use"
                );
                self.slot.lock().expect("producer slot").next_try =
                    Instant::now() + df_tls::reload::CLIENT_CHECK_EVERY;
                Ok(())
            }
        }
    }

    /// A TLS or SASL failure that librdkafka reported is fatal: the sink
    /// stops with its cause, and DeltaForge does not try again.
    fn security_error(&self) -> Option<SinkError> {
        self.security.get().map(|why| SinkError::Fatal {
            details: format!("kafka sink {}: {why}", self.id).into(),
        })
    }

    /// `e`, or the TLS or SASL failure that caused it.
    fn or_security(&self, e: SinkError) -> SinkError {
        self.security_error().unwrap_or(e)
    }

    async fn deliver_unchecked(
        &self,
        events: &[Event],
        progress: Option<&ProgressWrite<'_>>,
        step: TxnStep,
        began: &mut bool,
    ) -> SinkResult<(BatchResult, bool)> {
        // The last piece of a split commits even without rows of its own.
        if events.is_empty() && !(step == TxnStep::Finish && *began) {
            return Ok((BatchResult::ok(), false));
        }
        // A table the default key's lookup does not know yet fails the
        // batch before any record is enqueued (and before a transaction
        // begins); a split transaction already begun is aborted.
        if let Err(e) = self.check_default_keys(events) {
            if *began {
                self.abort_after_failure();
            }
            return Err(e);
        }

        // Prepare each event (topic, payload, key, headers). Per-event
        // DLQ-eligible errors (serialization, routing) are collected instead
        // of failing the batch; a non-DLQ error fails the batch.
        //
        // A native JSON record is enqueued as soon as it is prepared, so
        // librdkafka sends early records while later ones are encoded: its
        // preparation fails only per event. An Avro batch is prepared in full
        // first, because a schema registry failure fails the whole batch, and
        // then nothing of it may have been enqueued.
        let interleave = self.avro_encoder.is_none();
        let mut prepared_all: Vec<(usize, Prepared<'_>)> = Vec::new();
        let mut deliveries = Vec::with_capacity(events.len());
        let mut dlq_failures: Vec<(usize, SinkError)> = Vec::new();
        let mut total_bytes = 0u64;
        let mut enqueue_error: Option<KafkaError> = None;

        // An Avro batch's records prepared ahead on several threads (when
        // configured); a record they could not prepare without waiting is
        // prepared here, in order.
        // The schemas the batch needs and the cache lacks, resolved several
        // at a time before the batch is encoded in order.
        if let Some(encoder) = self.avro_encoder.as_ref() {
            encoder
                .resolve_ahead(
                    events
                        .iter()
                        .filter(|e| {
                            !e.routing.as_ref().is_some_and(|r| r.raw_payload)
                        })
                        .filter_map(|e| {
                            self.resolve_topic(e).ok().map(|t| (t, e))
                        }),
                )
                .await;
        }
        let mut ahead = self.prepare_parallel(events);
        for (i, e) in events.iter().enumerate() {
            // Encoding a batch is CPU work with nothing to wait on: it gives
            // way whenever the task's budget is spent, so a task sharing the
            // worker (the source) is never queued behind a whole batch.
            tokio::task::consume_budget().await;
            let prepared = match ahead.get_mut(i).and_then(Option::take) {
                Some(prepared) => prepared,
                None => {
                    async {
                        let topic = self.resolve_topic(e)?;
                        let payload = self.encode_event(e, &topic).await?;
                        let key = self.key_of(e)?;
                        let headers = self.build_headers(e);
                        let prepared = (payload, topic, key, headers);
                        self.check_size(&prepared)?;
                        Ok::<_, SinkError>(prepared)
                    }
                    .await
                }
            };
            match prepared {
                Ok(prepared) if interleave => {
                    if let Err(e) = self
                        .enqueue(
                            prepared,
                            i,
                            &mut *began,
                            &mut deliveries,
                            &mut total_bytes,
                        )
                        .await
                    {
                        match e {
                            Enqueue::Begin(err) => return Err(err),
                            // A record librdkafka refuses as too large fails
                            // on its own (outside a transaction).
                            Enqueue::Kafka(err)
                                if produce_class(&err)
                                    == ProduceClass::TooLarge =>
                            {
                                dlq_failures.push((
                                    i,
                                    self.too_large_error(&format!(
                                        "the producer refused a record: {err}"
                                    )),
                                ));
                            }
                            Enqueue::Kafka(err) => {
                                enqueue_error = Some(err);
                                break;
                            }
                        }
                    }
                }
                Ok(prepared) => prepared_all.push((i, prepared)),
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
                    // Unreachable for interleaved (JSON) batches; should it
                    // happen, records already enqueued outside a transaction
                    // are delivered at least once more on the retry.
                    if *began {
                        self.abort_after_failure();
                    }
                    return Err(e);
                }
            }
        }
        for (i, prepared) in prepared_all {
            tokio::task::consume_budget().await;
            if let Err(e) = self
                .enqueue(
                    prepared,
                    i,
                    &mut *began,
                    &mut deliveries,
                    &mut total_bytes,
                )
                .await
            {
                match e {
                    Enqueue::Begin(err) => return Err(err),
                    Enqueue::Kafka(err)
                        if produce_class(&err) == ProduceClass::TooLarge =>
                    {
                        dlq_failures.push((
                            i,
                            self.too_large_error(&format!(
                                "the producer refused a record: {err}"
                            )),
                        ));
                    }
                    Enqueue::Kafka(err) => {
                        enqueue_error = Some(err);
                        break;
                    }
                }
            }
        }

        // The progress record goes last, in the same transaction: it
        // commits with the batch's records or not at all.
        if let Some(write) = progress
            && *began
            && enqueue_error.is_none()
        {
            match self.enqueue_progress(write) {
                Ok(d) => deliveries.push((None, d)),
                Err(e) => enqueue_error = Some(e),
            }
        }

        if deliveries.is_empty() && enqueue_error.is_none() {
            // All events failed preparation — nothing to send.
            return Ok((BatchResult { dlq_failures }, false));
        }

        // Await every delivery report, each with its event's position (an
        // enqueue that failed fails the batch as its delivery would have).
        // A record too large for the topic fails on its own outside a
        // transaction; a permanent refusal, or a record too large inside a
        // transaction, stops the sink; anything else is retried.
        let mut stop: Option<SinkError> = None;
        // The deliveries already enqueued are awaited also after an enqueue
        // error: a refusal among them (which also makes later enqueues fail
        // with a state error inside a transaction) decides the batch.
        let reports = futures::future::join_all(
            deliveries
                .into_iter()
                .map(|(i, d)| async move { (i, d.await) }),
        )
        .await;
        let mut transient = None;
        // Outside a transaction: records the broker refused as too large.
        let mut too_large: Vec<usize> = Vec::new();
        for (i, r) in reports {
            let e = match r {
                Ok(Ok(_)) => continue,
                Ok(Err((e, _))) => e,
                Err(_) => panic!("producer unexpectedly dropped"),
            };
            match (produce_class(&e), i) {
                (ProduceClass::TooLarge, Some(i)) if !self.transactional => {
                    too_large.push(i);
                }
                (ProduceClass::Transient, _) => {
                    transient.get_or_insert(KafkaRetryError::from(e));
                }
                _ => {
                    stop.get_or_insert_with(|| self.stop_error(&e));
                }
            }
        }
        if let Some(e) = enqueue_error {
            match produce_class(&e) {
                ProduceClass::Transient => {
                    transient.get_or_insert(KafkaRetryError::from(e));
                }
                _ => {
                    stop.get_or_insert_with(|| self.stop_error(&e));
                }
            }
        }
        if transient.is_none() && stop.is_none() && !too_large.is_empty() {
            // The broker refuses a whole record batch, and librdkafka may
            // deliver the partition's later batches before this point. So
            // every record from the first refused one to the end of the batch
            // is sent again, one at a time in order (repeats are allowed,
            // at-least-once): each key's last record is written last. A record
            // refused alone is too large itself: a per-event failure.
            let first = too_large.iter().copied().min().unwrap_or(0);
            let failed: std::collections::HashSet<usize> =
                dlq_failures.iter().map(|(i, _)| *i).collect();
            let again: Vec<usize> = (first..events.len())
                .filter(|i| !failed.contains(i))
                .collect();
            warn!(
                refused = too_large.len(),
                resent = again.len(),
                "the broker refused a record batch as too large (the topic's \
                 max.message.bytes is below the producer's message.max.bytes); \
                 records are sent again one at a time"
            );
            counter!(
                "deltaforge_sink_kafka_records_resent_alone_total",
                "pipeline" => self.pipeline.clone(),
                "sink" => self.id.clone(),
            )
            .increment(again.len() as u64);
            match self.send_alone(events, &again).await {
                Ok(f) => dlq_failures.extend(f),
                Err(SendAlone::Retry(e)) => transient = Some(e),
                Err(SendAlone::Stop(e)) => stop = Some(e),
            }
        }
        let result: Result<(), KafkaRetryError> = transient.map_or(Ok(()), Err);
        if let Some(err) = stop {
            if *began {
                self.abort_after_failure();
            }
            return Err(err);
        }
        dlq_failures.sort_by_key(|(i, _)| *i);

        match result {
            Ok(_) => {
                // Commit transaction if exactly-once (a piece before the
                // last keeps it open).
                if self.transactional && step.commits() {
                    match finish_transaction(&ProducerTxn(&self.producer())) {
                        TxnEnd::Committed => {}
                        TxnEnd::Aborted(reason) => {
                            // Definitely not committed: nothing visible.
                            counter!(
                                "deltaforge_sink_txn_aborts_total",
                                "pipeline" => self.pipeline.clone(),
                                "sink" => self.id.clone(),
                            )
                            .increment(1);
                            return Err(SinkError::Connect {
                                details: format!(
                                    "commit_transaction failed and the \
                                     transaction was aborted: {reason}"
                                )
                                .into(),
                            });
                        }
                        TxnEnd::Uncertain { attempts, reason } => {
                            return Err(match progress {
                                Some(w) => self
                                    .progress_uncertain(w, attempts, &reason),
                                None => uncertain_commit(attempts, &reason),
                            });
                        }
                    }
                    counter!(
                        "deltaforge_sink_txn_commits_total",
                        "pipeline" => self.pipeline.clone(),
                        "sink" => self.id.clone(),
                    )
                    .increment(1);
                }

                counter!(
                    "deltaforge_sink_bytes_total",
                    "pipeline" => self.pipeline.clone(),
                    "sink" => self.id.clone(),
                )
                .increment(total_bytes);
                debug!(
                    count = events.len(),
                    dlq_failures = dlq_failures.len(),
                    transactional = self.transactional,
                    "batch sent to kafka"
                );
                Ok((BatchResult { dlq_failures }, progress.is_some()))
            }
            Err(e) => {
                // Abort transaction on delivery failure.
                let mut fatal = false;
                if self.transactional {
                    counter!(
                        "deltaforge_sink_txn_aborts_total",
                        "pipeline" => self.pipeline.clone(),
                        "sink" => self.id.clone(),
                    )
                    .increment(1);
                    if let Err(abort_err) = self
                        .producer()
                        .abort_transaction(std::time::Duration::from_secs(10))
                    {
                        warn!(error = %abort_err, "abort_transaction failed after delivery failure");
                        // If abort itself fails with a fatal/fenced error, the
                        // producer is permanently broken.
                        let msg = abort_err.to_string();
                        if msg.contains("fenced") || msg.contains("Fatal") {
                            fatal = true;
                        }
                    }
                }
                warn!(error = %e, "batch delivery failed");
                if fatal {
                    Err(SinkError::Fatal {
                        details: format!(
                            "producer fenced during delivery: {e}"
                        )
                        .into(),
                    })
                } else {
                    Err(SinkError::Backpressure {
                        details: format!("kafka batch error: {}", e).into(),
                    })
                }
            }
        }
    }
}

// =============================================================================
// Transaction completion
// =============================================================================

/// What one transactional producer call reported.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TxnCallError {
    /// Retriable: the outcome of a commit is unknown and the commit may be
    /// retried.
    Retriable(String),
    /// The transaction must be aborted (it was not committed).
    RequiresAbort(String),
    /// The producer cannot continue (a commit's outcome is still unknown).
    Fatal(String),
    Other(String),
}

impl From<&KafkaError> for TxnCallError {
    fn from(e: &KafkaError) -> Self {
        match e {
            KafkaError::Transaction(re) if re.is_fatal() => {
                Self::Fatal(e.to_string())
            }
            KafkaError::Transaction(re) if re.txn_requires_abort() => {
                Self::RequiresAbort(e.to_string())
            }
            KafkaError::Transaction(re) if re.is_retriable() => {
                Self::Retriable(e.to_string())
            }
            _ => Self::Other(e.to_string()),
        }
    }
}

/// The transactional calls the completion decision needs.
pub(crate) trait TxnOps {
    fn commit(&self) -> Result<(), TxnCallError>;
    fn abort(&self) -> Result<(), TxnCallError>;
}

struct ProducerTxn<'a>(&'a FutureProducer<KafkaMetricsContext>);

impl TxnOps for ProducerTxn<'_> {
    fn commit(&self) -> Result<(), TxnCallError> {
        self.0
            .commit_transaction(std::time::Duration::from_secs(30))
            .map_err(|e| TxnCallError::from(&e))
    }
    fn abort(&self) -> Result<(), TxnCallError> {
        self.0
            .abort_transaction(std::time::Duration::from_secs(10))
            .map_err(|e| TxnCallError::from(&e))
    }
}

/// How a transaction ended, by authoritative outcome.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TxnEnd {
    /// The commit succeeded (possibly on a retry after an unknown outcome).
    Committed,
    /// It was definitely not committed (aborted).
    Aborted(String),
    /// Submitted, outcome unknown: neither a commit nor an abort settled it.
    Uncertain { attempts: u32, reason: String },
}

/// Commit attempts while the outcome stays unknown (retriable errors).
pub(crate) const COMMIT_ATTEMPTS: u32 = 3;

/// Finish a transaction whose messages were all delivered. A retriable commit
/// error leaves the outcome unknown, so the commit is retried (librdkafka
/// makes a retried commit settle it); a commit that requires an abort is
/// aborted, and a completed abort is a definite "not committed". A fatal
/// error, an unknown error, or an abort that fails leave the outcome unknown:
/// uncertain (a fatal error does not prove the commit did not apply).
pub(crate) fn finish_transaction(ops: &dyn TxnOps) -> TxnEnd {
    let mut attempts = 0;
    loop {
        attempts += 1;
        match ops.commit() {
            Ok(()) => return TxnEnd::Committed,
            Err(TxnCallError::Retriable(reason)) => {
                if attempts < COMMIT_ATTEMPTS {
                    warn!(%reason, attempts, "commit outcome unknown; retrying the commit");
                    continue;
                }
                return TxnEnd::Uncertain { attempts, reason };
            }
            Err(TxnCallError::RequiresAbort(reason)) => {
                return match ops.abort() {
                    Ok(()) => TxnEnd::Aborted(reason),
                    Err(abort) => TxnEnd::Uncertain {
                        attempts,
                        reason: format!("{reason}; abort failed: {abort:?}"),
                    },
                };
            }
            Err(TxnCallError::Fatal(reason) | TxnCallError::Other(reason)) => {
                return TxnEnd::Uncertain { attempts, reason };
            }
        }
    }
}

// =============================================================================
// Error Handling
// =============================================================================

/// Internal error type for retry classification.
#[derive(Debug, Clone)]
enum KafkaRetryError {
    /// Queue is full (backpressure).
    QueueFull,
    /// Message timed out.
    Timeout,
    /// Broker connection error.
    BrokerConnection(String),
    /// Authentication/authorization error.
    Auth(String),
    /// Message too large.
    MessageTooLarge,
    /// A permanent broker refusal ([`ProduceClass::Permanent`]).
    Permanent(String),
    /// Other Kafka error.
    Other(String),
}

impl From<KafkaError> for KafkaRetryError {
    fn from(e: KafkaError) -> Self {
        if produce_class(&e) == ProduceClass::Permanent {
            return Self::Permanent(e.to_string());
        }
        match &e {
            KafkaError::MessageProduction(code) => match code {
                rdkafka::types::RDKafkaErrorCode::QueueFull => Self::QueueFull,
                rdkafka::types::RDKafkaErrorCode::MessageTimedOut => {
                    Self::Timeout
                }
                rdkafka::types::RDKafkaErrorCode::MessageSizeTooLarge => {
                    Self::MessageTooLarge
                }
                _ => Self::Other(e.to_string()),
            },
            KafkaError::ClientCreation(msg) => {
                if is_auth_error(msg) {
                    Self::Auth(msg.clone())
                } else {
                    Self::BrokerConnection(msg.clone())
                }
            }
            _ => {
                let msg = e.to_string();
                if is_auth_error(&msg) {
                    Self::Auth(msg)
                } else if msg.contains("timeout") || msg.contains("timed out") {
                    Self::Timeout
                } else {
                    Self::Other(msg)
                }
            }
        }
    }
}

impl std::fmt::Display for KafkaRetryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::QueueFull => write!(f, "producer queue full (backpressure)"),
            Self::Timeout => write!(f, "message timed out"),
            Self::BrokerConnection(msg) => {
                write!(f, "broker connection: {}", msg)
            }
            Self::Auth(msg) => write!(f, "authentication error: {}", msg),
            Self::MessageTooLarge => write!(f, "message too large"),
            Self::Permanent(msg) => write!(f, "broker_refused: {msg}"),
            Self::Other(msg) => write!(f, "{}", msg),
        }
    }
}

impl KafkaRetryError {
    /// Determine if this error is retryable.
    fn is_retryable(&self) -> bool {
        match self {
            // Backpressure: retry after producer clears
            Self::QueueFull => true,
            // Timeouts are retryable
            Self::Timeout => true,
            // Broker connection issues are retryable
            Self::BrokerConnection(_) => true,
            // Auth errors are NOT retryable
            Self::Auth(_) => false,
            // Message too large is NOT retryable (won't change on retry)
            Self::MessageTooLarge => false,
            Self::Permanent(_) => false,
            // Other errors: check message content
            Self::Other(msg) => {
                !is_auth_error(msg) && !msg.contains("too large")
            }
        }
    }
}

/// Check if an error message indicates an authentication error.
fn is_auth_error(msg: &str) -> bool {
    let lower = msg.to_lowercase();
    lower.contains("authentication")
        || lower.contains("sasl")
        || lower.contains("unauthorized")
        || lower.contains("access denied")
        || lower.contains("permission denied")
}

/// Redact sensitive information from broker list for logging.
///
/// If brokers contain credentials (unlikely but possible in some setups),
/// this provides basic redaction.
fn redact_brokers(brokers: &str) -> String {
    // Most Kafka setups don't have credentials in broker string,
    // but handle the case where they might
    if brokers.contains('@') {
        // Has credentials, redact password portion
        brokers
            .split(',')
            .map(|b| {
                if let Some(at_idx) = b.find('@') {
                    if let Some(colon_idx) = b[..at_idx].rfind(':') {
                        format!("{}:***{}", &b[..colon_idx], &b[at_idx..])
                    } else {
                        b.to_string()
                    }
                } else {
                    b.to_string()
                }
            })
            .collect::<Vec<_>>()
            .join(",")
    } else {
        brokers.to_string()
    }
}

/// Convert a RetryOutcome to SinkError.
fn outcome_to_sink_error(outcome: RetryOutcome<KafkaRetryError>) -> SinkError {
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
        } => {
            let details = format!(
                "exhausted after {} attempts: {}",
                attempts, last_error
            );
            match last_error {
                KafkaRetryError::QueueFull => SinkError::Backpressure {
                    details: details.into(),
                },
                _ => SinkError::Connect {
                    details: details.into(),
                },
            }
        }
        RetryOutcome::Failed(e) => match e {
            KafkaRetryError::Auth(msg) => SinkError::Connect {
                details: msg.into(),
            },
            KafkaRetryError::MessageTooLarge => {
                SinkError::Other(anyhow::anyhow!("message too large for Kafka"))
            }
            KafkaRetryError::Permanent(msg) => SinkError::Fatal {
                details: format!(
                    "broker_refused: the broker refused the record and a retry cannot \
                     help: {msg}"
                )
                .into(),
            },
            _ => SinkError::Connect {
                details: e.to_string().into(),
            },
        },
    }
}

#[cfg(test)]
mod txn_end_tests {
    use super::*;
    use std::sync::Mutex;

    /// Scripted transactional calls: each commit/abort pops its next result.
    struct Script {
        commits: Mutex<Vec<Result<(), TxnCallError>>>,
        aborts: Mutex<Vec<Result<(), TxnCallError>>>,
    }

    impl Script {
        fn new(
            commits: Vec<Result<(), TxnCallError>>,
            aborts: Vec<Result<(), TxnCallError>>,
        ) -> Self {
            Self {
                commits: Mutex::new(commits),
                aborts: Mutex::new(aborts),
            }
        }
    }

    impl TxnOps for Script {
        fn commit(&self) -> Result<(), TxnCallError> {
            self.commits.lock().unwrap().remove(0)
        }
        fn abort(&self) -> Result<(), TxnCallError> {
            self.aborts.lock().unwrap().remove(0)
        }
    }

    fn retriable() -> Result<(), TxnCallError> {
        Err(TxnCallError::Retriable("timed out".into()))
    }

    #[test]
    fn a_commit_settles_as_committed() {
        assert_eq!(
            finish_transaction(&Script::new(vec![Ok(())], vec![])),
            TxnEnd::Committed
        );
    }

    /// Ambiguous after the commit was submitted, then settled by the retried
    /// commit: authoritative success.
    #[test]
    fn an_unknown_outcome_settled_by_a_retry_is_committed() {
        assert_eq!(
            finish_transaction(&Script::new(
                vec![retriable(), retriable(), Ok(())],
                vec![]
            )),
            TxnEnd::Committed
        );
    }

    /// Ambiguous after the commit was submitted and never settled: uncertain.
    #[test]
    fn an_unknown_outcome_never_settled_is_uncertain() {
        let end = finish_transaction(&Script::new(
            vec![retriable(), retriable(), retriable()],
            vec![],
        ));
        assert!(
            matches!(end, TxnEnd::Uncertain { attempts, .. } if attempts == COMMIT_ATTEMPTS),
            "{end:?}"
        );
    }

    /// The broker requires an abort and the abort completes: authoritative
    /// absence, a definite failure (not uncertain).
    #[test]
    fn a_completed_abort_is_a_definite_failure() {
        let end = finish_transaction(&Script::new(
            vec![Err(TxnCallError::RequiresAbort("abortable".into()))],
            vec![Ok(())],
        ));
        assert!(matches!(end, TxnEnd::Aborted(_)), "{end:?}");
    }

    /// Neither a failed abort nor a fatal error proves the commit did not
    /// apply: uncertain.
    #[test]
    fn a_failed_abort_or_a_fatal_error_is_uncertain() {
        let failed_abort = finish_transaction(&Script::new(
            vec![Err(TxnCallError::RequiresAbort("abortable".into()))],
            vec![Err(TxnCallError::Other("broker gone".into()))],
        ));
        assert!(matches!(failed_abort, TxnEnd::Uncertain { .. }));
        let fatal = finish_transaction(&Script::new(
            vec![Err(TxnCallError::Fatal("connection lost".into()))],
            vec![],
        ));
        assert!(matches!(fatal, TxnEnd::Uncertain { .. }));
    }

    /// An unsettled commit stops the pipeline but is not a
    /// `sink_ack_uncertain` incident (no operator recovery path exists for
    /// it yet): it is classified as an unclassified failure.
    #[test]
    fn an_uncertain_commit_is_fatal_without_a_sink_ack_uncertain_incident() {
        let err = super::uncertain_commit(3, "transaction timed out");
        assert!(err.draft().is_none());
        assert!(matches!(err, SinkError::Fatal { .. }));
    }
}

/// The error for a commit whose outcome stays unknown: fatal, the checkpoint
/// is not advanced. An exactly-once sink wraps it in a `sink_ack_uncertain`
/// incident that its progress record settles; without a progress record no
/// read can settle a Kafka transaction outcome.
fn uncertain_commit(attempts: u32, reason: &str) -> SinkError {
    SinkError::Fatal {
        details: format!(
            "commit_transaction outcome unknown after {attempts} \
             attempt(s): {reason}"
        )
        .into(),
    }
}

#[cfg(test)]
impl KafkaSink {
    /// Whether the producer holds no record. librdkafka's out-queue also
    /// counts connection events until the poll thread takes them (about
    /// every 100 ms), so a count above zero can pass on its own; an
    /// enqueued record stays until its message timeout (300 s). So: zero
    /// within 2 s.
    async fn nothing_enqueued(&self) -> bool {
        for _ in 0..40 {
            if self.producer().in_flight_count() == 0 {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        false
    }
}

#[cfg(test)]
mod produce_error_tests {
    use super::*;
    use rdkafka::types::RDKafkaErrorCode as C;
    use serde_json::json;

    #[test]
    fn produce_errors_are_classed() {
        let p = |c: C| produce_class(&KafkaError::MessageProduction(c));
        for c in [C::MessageSizeTooLarge, C::MessageBatchTooLarge] {
            assert_eq!(p(c), ProduceClass::TooLarge, "{c:?}");
        }
        for c in [
            C::UnsupportedForMessageFormat,
            C::InvalidRecord,
            C::InvalidRequiredAcks,
            C::TopicAuthorizationFailed,
            C::ClusterAuthorizationFailed,
            C::TransactionalIdAuthorizationFailed,
            C::InvalidTopic,
            C::PolicyViolation,
        ] {
            assert_eq!(p(c), ProduceClass::Permanent, "{c:?}");
        }
        for c in [
            C::QueueFull,
            // CORRUPT_MESSAGE: retriable (a CRC error in transit).
            C::InvalidMessage,
            C::MessageTimedOut,
            C::RequestTimedOut,
            C::NotLeaderForPartition,
            C::LeaderNotAvailable,
            C::NetworkException,
            C::NotEnoughReplicas,
            C::UnknownTopicOrPartition,
            C::AllBrokersDown,
        ] {
            assert_eq!(p(c), ProduceClass::Transient, "{c:?}");
        }
    }

    #[test]
    fn the_size_check_counts_key_and_headers() {
        let h = OwnedHeaders::new().insert(Header {
            key: "abc",
            value: Some(&b"12345"[..]),
        });
        // librdkafka's per-record overhead (36) and two length varints per
        // header, as `rd_kafka_msg_max_wire_size` counts them.
        assert_eq!(
            record_size(&[0u8; 100], "kk", Some(&h)),
            36 + 100 + 2 + (3 + 5 + 2)
        );
        assert_eq!(record_size(&[0u8; 100], "kk", None), 36 + 102);
    }

    fn big_event(n: usize) -> Event {
        let mut e = crate::test_registry::row_event();
        e.after = Some(deltaforge_core::canonical::fixture::row(
            json!({"id": 9, "name": "x".repeat(n)}),
        ));
        e
    }

    #[tokio::test]
    async fn a_record_over_message_max_bytes_is_a_per_event_failure_before_enqueue()
     {
        let cfg: KafkaSinkCfg = serde_json::from_value(json!({
            "id": "k",
            "brokers": "127.0.0.1:1",
            "topic": "orders",
            "send_timeout_secs": 2,
            "client_conf": {
                "message.max.bytes": "2000",
                "message.timeout.ms": "1500",
            },
        }))
        .unwrap();
        let s = KafkaSink::new(
            &cfg,
            CancellationToken::new(),
            "p",
            None,
            &crate::ResolvedSinkCreds::default(),
        )
        .unwrap();
        assert_eq!(s.max_message_bytes(), 2000);
        // Only the large record: it must fail on its own, before delivery
        // (no broker here, so a record that reached the queue would end as
        // a timeout of the batch instead).
        let r = s.send_batch(&[big_event(5000)]).await.unwrap();
        assert_eq!(r.dlq_failures.len(), 1);
        assert!(r.dlq_failures[0].1.is_dlq_eligible());
        let dbg = format!("{:?}", r.dlq_failures[0].1);
        assert!(dbg.contains("message_too_large"), "{dbg}");
    }
}

#[cfg(test)]
mod default_key_tests {
    use super::*;
    use serde_json::json;

    fn cfg(extra: serde_json::Value) -> KafkaSinkCfg {
        let mut v =
            json!({"id": "k", "brokers": "127.0.0.1:1", "topic": "orders"});
        v.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        serde_json::from_value(v).unwrap()
    }

    fn sink(extra: serde_json::Value, pk: Option<&[&str]>) -> KafkaSink {
        let lookup = pk.map(|pk| {
            let pk: Vec<String> = pk.iter().map(|s| s.to_string()).collect();
            let r: crate::row_key::TableResolver = Arc::new(move |_t: &str| {
                Ok(Some(crate::clickhouse::TableColumns {
                    columns: vec![],
                    primary_key: pk.clone(),
                }))
            });
            r
        });
        KafkaSink::new(
            &cfg(extra),
            CancellationToken::new(),
            "p",
            None,
            &crate::ResolvedSinkCreds::default(),
        )
        .unwrap()
        .with_table_resolver(lookup)
    }

    fn row() -> Event {
        crate::test_registry::row_event()
    }

    #[tokio::test]
    async fn the_default_key_is_the_table_and_primary_key() {
        let s = sink(json!({}), Some(&["id"]));
        assert_eq!(s.resolve_key(&row()).unwrap(), "shop.orders|7");
        let s = sink(json!({}), None);
        assert_eq!(s.resolve_key(&row()).unwrap(), "shop.orders");
    }

    #[tokio::test]
    async fn a_template_or_routing_key_wins_over_the_default() {
        let s = sink(json!({"key": "${source.table}"}), Some(&["id"]));
        assert_eq!(s.resolve_key(&row()).unwrap(), "orders");
        let mut e = row();
        e.routing = Some(deltaforge_core::EventRouting {
            key: Some("r".into()),
            ..Default::default()
        });
        let s = sink(json!({}), Some(&["id"]));
        assert_eq!(s.resolve_key(&e).unwrap(), "r");
    }

    #[tokio::test]
    async fn a_key_not_ready_fails_the_batch_and_a_missing_value_is_per_event()
    {
        let s = KafkaSink::new(
            &cfg(json!({})),
            CancellationToken::new(),
            "p",
            None,
            &crate::ResolvedSinkCreds::default(),
        )
        .unwrap()
        // The first event's table is known, the second's is not: the batch
        // must fail before the first record is enqueued.
        .with_table_resolver(Some(Arc::new(|t: &str| {
            Ok(
                (t == "shop.orders").then(|| crate::clickhouse::TableColumns {
                    columns: vec![],
                    primary_key: vec!["id".into()],
                }),
            )
        })));
        let mut later = row();
        later.source.table = "later".into();
        let e = s.send_batch(&[row(), later]).await.unwrap_err();
        assert!(!e.is_dlq_eligible(), "{e}");
        assert!(s.nothing_enqueued().await, "nothing enqueued");

        let s = sink(json!({}), Some(&["id", "region"]));
        let r = s.send_batch(&[row()]).await.unwrap();
        assert_eq!(r.dlq_failures.len(), 1);
        assert!(r.dlq_failures[0].1.is_dlq_eligible());
    }

    #[tokio::test]
    async fn a_processor_event_without_a_key_uses_the_table() {
        let s = sink(json!({}), Some(&["id"]));
        let mut e = row();
        e.synthetic = Some("tx".into());
        e.after = Some(deltaforge_core::canonical::fixture::row(
            json!({"transaction": {"id": "1"}}),
        ));
        assert_eq!(s.resolve_key(&e).unwrap(), "shop.orders");
    }

    #[tokio::test]
    async fn replay_and_live_keys_match() {
        let lookup: crate::row_key::TableResolver = Arc::new(|_t: &str| {
            Ok(Some(crate::clickhouse::TableColumns {
                columns: vec![],
                primary_key: vec!["id".into()],
            }))
        });
        let live = KafkaSink::new(
            &cfg(json!({})),
            CancellationToken::new(),
            "p",
            None,
            &crate::ResolvedSinkCreds::default(),
        )
        .unwrap()
        .with_table_resolver(Some(lookup.clone()));
        let replay = KafkaSink::new_replay(
            &cfg(json!({})),
            CancellationToken::new(),
            "p",
            None,
            &crate::ResolvedSinkCreds::default(),
            "j1",
        );
        // A replay producer is transactional: without a broker it may not
        // start; then the key rule is checked on the live sink only.
        if let Ok(replay) = replay {
            let replay = replay.with_table_resolver(Some(lookup));
            assert_eq!(
                replay.resolve_key(&row()).unwrap(),
                live.resolve_key(&row()).unwrap()
            );
        }
        assert_eq!(live.resolve_key(&row()).unwrap(), "shop.orders|7");
    }
}

#[cfg(test)]
mod tests {

    mod split {
        use super::super::{OpenSplit, next_split, split_cause};
        use deltaforge_core::Piece;
        use std::time::Duration;

        fn piece(tx: &str, index: u32) -> Piece {
            Piece {
                tx_id: tx.into(),
                index,
                last: false,
            }
        }

        fn open(tx: &str, next_index: u32, began: bool) -> OpenSplit {
            OpenSplit {
                tx_id: tx.into(),
                next_index,
                began,
                began_at: None,
            }
        }

        fn kafka_cfg(
            exactly_once: bool,
            timeout: Option<u64>,
        ) -> deltaforge_config::KafkaSinkCfg {
            let mut c: deltaforge_config::KafkaSinkCfg =
                serde_yaml::from_str("{id: k, brokers: \"b:9092\", topic: t}")
                    .unwrap();
            c.exactly_once = exactly_once.then_some(true);
            c.transaction_timeout_ms = timeout;
            c
        }

        /// librdkafka refuses a message or delivery timeout above
        /// `transaction.timeout.ms`: a short transaction timeout caps them.
        #[test]
        fn a_short_transaction_timeout_caps_the_producer_timeouts() {
            let t = super::super::transactional_timeouts(
                Duration::from_millis(1000),
            );
            for key in [
                "message.timeout.ms",
                "delivery.timeout.ms",
                "request.timeout.ms",
            ] {
                let v: u64 = t
                    .iter()
                    .find(|(k, _)| *k == key)
                    .unwrap()
                    .1
                    .parse()
                    .unwrap();
                assert!(v <= 1000, "{key} = {v}");
            }
            let t = super::super::transactional_timeouts(
                Duration::from_millis(60_000),
            );
            let get = |key: &str| {
                t.iter().find(|(k, _)| *k == key).unwrap().1.clone()
            };
            assert_eq!(get("message.timeout.ms"), "30000");
            assert_eq!(get("request.timeout.ms"), "15000");
        }

        #[test]
        fn transaction_timeout_defaults_to_60s() {
            let (t, warn) =
                super::super::txn_timeout(&kafka_cfg(true, None)).unwrap();
            assert_eq!(t, Duration::from_millis(60_000));
            assert!(warn.is_none());
            let (t, _) =
                super::super::txn_timeout(&kafka_cfg(true, Some(300_000)))
                    .unwrap();
            assert_eq!(t, Duration::from_millis(300_000));
        }

        #[test]
        fn a_timeout_above_900s_warns() {
            let (_, warn) =
                super::super::txn_timeout(&kafka_cfg(true, Some(900_001)))
                    .unwrap();
            assert!(warn.unwrap().contains("transaction.max.timeout.ms"));
        }

        #[test]
        fn transaction_timeout_without_exactly_once_is_refused() {
            let e = super::super::txn_timeout(&kafka_cfg(false, Some(1000)))
                .unwrap_err()
                .to_string();
            assert!(e.contains("exactly_once"), "{e}");
            assert!(
                super::super::txn_timeout(&kafka_cfg(true, Some(0))).is_err()
            );
        }

        #[test]
        fn piece_0_starts_a_split() {
            let (o, abort) = next_split(None, &piece("t", 0)).unwrap();
            assert_eq!(o, open("t", 0, false));
            assert!(!abort);
        }

        #[test]
        fn the_next_piece_continues_the_split() {
            let (o, abort) =
                next_split(Some(open("t", 1, true)), &piece("t", 1)).unwrap();
            assert_eq!(o, open("t", 1, true));
            assert!(!abort);
        }

        #[test]
        fn piece_0_while_open_aborts_and_begins_again() {
            let (o, abort) =
                next_split(Some(open("t", 2, true)), &piece("t", 0)).unwrap();
            assert_eq!(o, open("t", 0, false));
            assert!(abort, "the open Kafka transaction is aborted");
            // Nothing began yet: nothing to abort.
            let (_, abort) =
                next_split(Some(open("t", 1, false)), &piece("t", 0)).unwrap();
            assert!(!abort);
        }

        #[test]
        fn a_gap_in_pieces_fails() {
            let e = next_split(Some(open("t", 1, true)), &piece("t", 2))
                .unwrap_err();
            assert!(e.contains("piece 2") && e.contains("piece 1"), "{e}");
        }

        #[test]
        fn another_tx_id_while_open_fails() {
            assert!(
                next_split(Some(open("t", 1, true)), &piece("u", 1)).is_err()
            );
        }

        #[test]
        fn a_later_piece_without_its_first_fails() {
            assert!(next_split(None, &piece("t", 3)).is_err());
        }

        #[test]
        fn an_epoch_error_after_the_timeout_is_cause_timeout() {
            let t = Duration::from_secs(60);
            assert_eq!(
                split_cause(
                    "Invalid producer epoch",
                    Some(Duration::from_secs(61)),
                    t
                ),
                "timeout"
            );
        }

        #[test]
        fn an_epoch_error_before_the_timeout_is_cause_fenced() {
            let t = Duration::from_secs(60);
            assert_eq!(
                split_cause("Producer fenced", Some(Duration::from_secs(3)), t),
                "fenced"
            );
            assert_eq!(split_cause("producer fenced", None, t), "fenced");
        }

        #[test]
        fn other_failures_are_abort_or_delivery() {
            let t = Duration::from_secs(60);
            assert_eq!(
                split_cause(
                    "commit_transaction failed and the transaction was aborted",
                    None,
                    t
                ),
                "abort"
            );
            assert_eq!(
                split_cause("kafka batch error: Message timed out", None, t),
                "delivery"
            );
        }
    }
    use super::*;

    /// TLS and SASL settings that a Kafka client needs (the build links
    /// OpenSSL and curl into librdkafka).
    #[test]
    fn librdkafka_has_the_security_features() {
        let native = ClientConfig::new().create_native_config().unwrap();
        let features = native.get("builtin.features").unwrap();
        for f in [
            "ssl",
            "sasl_plain",
            "sasl_scram",
            "sasl_oauthbearer",
            "oidc",
        ] {
            assert!(
                features.split(',').any(|x| x == f),
                "{f} is not in {features}"
            );
        }
    }

    fn conf(
        pairs: &[(&str, &str)],
    ) -> std::collections::HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    fn defaults(
        c: &std::collections::HashMap<String, String>,
        creds: &crate::ResolvedSinkCreds,
        roots_pem: Option<&str>,
    ) -> Vec<(String, String)> {
        security_defaults(c, creds, roots_pem)
            .into_iter()
            .map(|(k, v)| (k.to_string(), v))
            .collect()
    }

    fn pairs(p: &[(&str, &str)]) -> Vec<(String, String)> {
        p.iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn tls_with_system_roots_is_the_default() {
        let none = crate::ResolvedSinkCreds::default();
        assert_eq!(
            defaults(&conf(&[]), &none, None),
            pairs(&[
                ("security.protocol", "ssl"),
                ("ssl.ca.location", "probe")
            ])
        );
        assert_eq!(
            defaults(&conf(&[("security.protocol", "SASL_SSL")]), &none, None),
            pairs(&[("ssl.ca.location", "probe")])
        );
        for ca in ["ssl.ca.location", "ssl.ca.pem", "ssl.ca.certificate.stores"]
        {
            assert_eq!(
                defaults(&conf(&[(ca, "x")]), &none, Some("bundle")),
                pairs(&[("security.protocol", "ssl")])
            );
        }
        let mut creds = crate::ResolvedSinkCreds::default();
        creds.insert("ssl.ca.pem", "pem".to_string().into());
        assert_eq!(
            defaults(&conf(&[]), &creds, None),
            pairs(&[("security.protocol", "ssl")])
        );
    }

    #[test]
    fn the_process_ca_bundle_replaces_the_probe() {
        let none = crate::ResolvedSinkCreds::default();
        assert_eq!(
            defaults(&conf(&[]), &none, Some("bundle")),
            pairs(&[("security.protocol", "ssl"), ("ssl.ca.pem", "bundle")])
        );
    }

    #[test]
    fn plaintext_is_only_explicit() {
        let none = crate::ResolvedSinkCreds::default();
        for p in ["plaintext", "SASL_PLAINTEXT"] {
            assert!(
                defaults(&conf(&[("security.protocol", p)]), &none, Some("b"))
                    .is_empty()
            );
        }
    }

    #[test]
    fn tls_and_sasl_failures_are_security_failures() {
        use RDKafkaErrorCode as C;
        assert_eq!(security_kind(Some(C::SSL)), Some("TLS"));
        assert_eq!(
            security_kind(Some(C::Authentication)),
            Some("authentication")
        );
        assert_eq!(
            security_kind(Some(C::SaslAuthenticationFailed)),
            Some("authentication")
        );
        for other in [
            C::AllBrokersDown,
            C::BrokerTransportFailure,
            C::MessageTimedOut,
        ] {
            assert_eq!(security_kind(Some(other)), None);
        }
        assert_eq!(security_kind(None), None);
    }

    /// The first failure is kept, and a waiter wakes at once.
    #[tokio::test]
    async fn a_recorded_failure_wakes_the_waiter() {
        let failure = SecurityFailure::default();
        let waiter = {
            let f = failure.clone();
            tokio::spawn(async move { f.recorded().await })
        };
        tokio::task::yield_now().await;
        failure.record("TLS", "certificate verify failed");
        failure.record("authentication", "later");
        tokio::time::timeout(Duration::from_secs(5), waiter)
            .await
            .expect("the waiter woke")
            .unwrap();
        assert_eq!(failure.get().unwrap(), "TLS: certificate verify failed");
        // A failure that is already recorded completes at once.
        tokio::time::timeout(Duration::from_secs(1), failure.recorded())
            .await
            .unwrap();
    }

    /// An Avro sink's records prepared on several threads, against a mock
    /// Schema Registry and the DDL schema of one table (no broker: nothing
    /// is enqueued).
    mod parallel_avro {
        use super::*;
        use deltaforge_core::canonical::fixture;
        use deltaforge_core::encoding::avro::{
            EnvelopeSchemaLookup, SchemaIdentity,
        };
        use deltaforge_core::encoding::avro_schema::{
            build_envelope_schema, build_value_schema,
        };
        use deltaforge_core::encoding::avro_types::{
            ColumnDesc, TypeConversionOpts, mysql_column_to_avro,
        };
        use serde_json::json;

        /// A registry that gives every distinct schema the next id.
        async fn registry() -> String {
            registry_counting(false).await.0
        }

        /// [`registry`], refusing every registration (HTTP 500) when
        /// `refuse`, with the number of registration requests it received.
        async fn registry_counting(
            refuse: bool,
        ) -> (String, Arc<std::sync::atomic::AtomicUsize>) {
            use std::sync::atomic::{AtomicUsize, Ordering};
            type Ids = Arc<std::sync::Mutex<Vec<String>>>;
            let calls = Arc::new(AtomicUsize::new(0));
            let counted = Arc::clone(&calls);
            let ids: Ids = Arc::default();
            let register = move |axum::extract::State(ids): axum::extract::State<Ids>,
                                 axum::Json(body): axum::Json<serde_json::Value>| {
                let counted = Arc::clone(&counted);
                async move {
                    counted.fetch_add(1, Ordering::SeqCst);
                    if refuse {
                        return (
                            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                            axum::Json(json!({"error_code": 50001, "message": "refused"})),
                        );
                    }
                    let schema = body["schema"].as_str().unwrap_or("").to_string();
                    let mut ids = ids.lock().unwrap();
                    let id = match ids.iter().position(|s| *s == schema) {
                        Some(i) => i,
                        None => {
                            ids.push(schema);
                            ids.len() - 1
                        }
                    };
                    (axum::http::StatusCode::OK, axum::Json(json!({ "id": id + 1 })))
                }
            };
            let app = axum::Router::new()
                .route(
                    "/subjects/{subject}/versions",
                    axum::routing::post(register),
                )
                .with_state(ids);
            let listener =
                tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            tokio::spawn(
                async move { axum::serve(listener, app).await.unwrap() },
            );
            (url, calls)
        }

        /// The envelope schema of `shop.orders` (`id int`, `name
        /// varchar(20)`) for the fingerprint `h1`.
        struct Orders(String);

        impl Orders {
            fn new() -> Self {
                let col = |name: &str, data_type: &str, column_type: &str| {
                    ColumnDesc {
                        name: name.into(),
                        data_type: data_type.into(),
                        column_type: column_type.into(),
                        nullable: true,
                        precision: None,
                        scale: None,
                        unsigned: false,
                        is_array: false,
                        element_type: None,
                    }
                };
                let opts = TypeConversionOpts::default();
                let fields = [
                    col("id", "int", "int"),
                    col("name", "varchar", "varchar(20)"),
                ]
                .iter()
                .map(|c| mysql_column_to_avro(c, &opts))
                .collect();
                let vs = build_value_schema("mysql", "shop", "orders", fields);
                Orders(
                    build_envelope_schema("mysql", "shop", "orders", vs)
                        .unwrap()
                        .0,
                )
            }
        }

        impl SourceSchemaProvider for Orders {
            fn get_envelope_schema(
                &self,
                _: &str,
                _: &str,
                _: &str,
                _: &str,
                identity: &SchemaIdentity,
            ) -> EnvelopeSchemaLookup {
                assert_eq!(identity.fingerprint, "h1");
                let schema = apache_avro::Schema::parse_str(&self.0).unwrap();
                EnvelopeSchemaLookup::Found(self.0.clone(), Arc::new(schema))
            }

            fn mapping_id(&self) -> &str {
                "test-mapping"
            }
        }

        fn sink(
            url: &str,
            workers: Option<usize>,
        ) -> anyhow::Result<KafkaSink> {
            let cfg: KafkaSinkCfg = serde_json::from_value(json!({
                "id": "k",
                "brokers": "127.0.0.1:1",
                "topic": "orders",
                "encoding": {"type": "avro", "schema_registry_url": url},
                "encode_workers": workers,
            }))
            .unwrap();
            KafkaSink::new(
                &cfg,
                CancellationToken::new(),
                "p",
                Some(Arc::new(Orders::new())),
                &crate::ResolvedSinkCreds::default(),
            )
        }

        /// `n` inserts into `shop.orders`; the one at `bad` has an id no
        /// Avro `int` holds, so its conversion fails.
        fn batch(n: i64, bad: i64) -> Vec<Event> {
            (0..n)
                .map(|i| {
                    let id = if i == bad {
                        json!(1_i64 << 40)
                    } else {
                        json!(i)
                    };
                    let mut e = Event::new_row(
                        deltaforge_core::EventId::mysql_row_server(
                            1, "orders", i as u64, 0,
                        ),
                        deltaforge_core::SourceInfo {
                            version: "t".into(),
                            connector: "mysql".into(),
                            name: "t".into(),
                            ts_ms: 1_700_000_000_000,
                            db: "shop".into(),
                            schema: None,
                            table: "orders".into(),
                            snapshot: None,
                            position: deltaforge_core::SourcePosition::default(
                            ),
                        },
                        deltaforge_core::Op::Create,
                        None,
                        Some(fixture::row(
                            json!({"id": id, "name": format!("n{i}")}),
                        )),
                        deltaforge_core::TypeMapping::V2,
                        1_700_000_000_000,
                        0,
                    );
                    e.schema_version = Some("h1".into());
                    e
                })
                .collect()
        }

        /// The envelope schema of each table `shop.<table>` (`id int`).
        struct Tables;

        impl SourceSchemaProvider for Tables {
            fn get_envelope_schema(
                &self,
                _: &str,
                _: &str,
                _: &str,
                table: &str,
                _: &SchemaIdentity,
            ) -> EnvelopeSchemaLookup {
                let id = mysql_column_to_avro(
                    &ColumnDesc {
                        name: "id".into(),
                        data_type: "int".into(),
                        column_type: "int".into(),
                        nullable: true,
                        precision: None,
                        scale: None,
                        unsigned: false,
                        is_array: false,
                        element_type: None,
                    },
                    &TypeConversionOpts::default(),
                );
                let vs = build_value_schema("mysql", "shop", table, vec![id]);
                let (json, schema) =
                    build_envelope_schema("mysql", "shop", table, vs).unwrap();
                EnvelopeSchemaLookup::Found(json, Arc::new(schema))
            }

            fn mapping_id(&self) -> &str {
                "test-mapping"
            }
        }

        /// A batch of many tables with their own subjects registers their
        /// schemas several at a time before it is encoded in order (the
        /// registry sees concurrent requests), and every record is still
        /// prepared in order: here each fails its conversion, at its index.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn a_batch_of_many_tables_registers_them_concurrently() {
            use std::sync::atomic::{AtomicUsize, Ordering};
            let (in_flight, peak) =
                (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
            let (f, p) = (Arc::clone(&in_flight), Arc::clone(&peak));
            let register =
                move |axum::extract::Path(subject): axum::extract::Path<
                    String,
                >| {
                    let (f, p) = (Arc::clone(&f), Arc::clone(&p));
                    async move {
                        let now = f.fetch_add(1, Ordering::SeqCst) + 1;
                        p.fetch_max(now, Ordering::SeqCst);
                        tokio::time::sleep(std::time::Duration::from_millis(
                            20,
                        ))
                        .await;
                        f.fetch_sub(1, Ordering::SeqCst);
                        let id = subject.len() as u32 + 1;
                        axum::Json(json!({ "id": id }))
                    }
                };
            let app = axum::Router::new().route(
                "/subjects/{subject}/versions",
                axum::routing::post(register),
            );
            let listener =
                tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            tokio::spawn(
                async move { axum::serve(listener, app).await.unwrap() },
            );
            let cfg: KafkaSinkCfg = serde_json::from_value(json!({
                "id": "k",
                "brokers": "127.0.0.1:1",
                "topic": "orders",
                "encoding": {"type": "avro", "schema_registry_url": url,
                    "subject_strategy": "topic_record_name"},
            }))
            .unwrap();
            let sink = KafkaSink::new(
                &cfg,
                CancellationToken::new(),
                "p",
                Some(Arc::new(Tables)),
                &crate::ResolvedSinkCreds::default(),
            )
            .unwrap();
            let events: Vec<Event> = (0..24)
                .map(|i| {
                    let mut e = batch(1, 0).remove(0);
                    e.source.table = format!("t{i:02}");
                    e
                })
                .collect();
            let result = sink.send_batch(&events).await.unwrap();
            assert!(sink.nothing_enqueued().await, "nothing enqueued");
            let failed: Vec<usize> =
                result.dlq_failures.iter().map(|(i, _)| *i).collect();
            assert_eq!(failed, (0..24).collect::<Vec<_>>());
            assert!(
                peak.load(Ordering::SeqCst) > 1,
                "registered one at a time"
            );
        }

        /// With the schema registered, four threads prepare every record
        /// exactly as the delivery task does, in order: the same topic, key
        /// and payload bytes, and the failing record's error at its index.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn records_prepared_on_several_threads_are_the_sequential_ones() {
            let url = registry().await;
            let events = batch(301, 157);
            // Both with the default key's table lookup (primary key `id`).
            let pk: crate::row_key::TableResolver = Arc::new(|_t: &str| {
                Ok(Some(crate::clickhouse::TableColumns {
                    columns: vec![],
                    primary_key: vec!["id".into()],
                }))
            });
            let one = sink(&url, None)
                .unwrap()
                .with_table_resolver(Some(pk.clone()));
            let four =
                sink(&url, Some(4)).unwrap().with_table_resolver(Some(pk));
            // Registered by the sequential path (a cache miss waits).
            four.encode_event(&events[0], "orders").await.unwrap();
            // As the delivery task does before preparing: the tables' keys.
            four.check_default_keys(&events).unwrap();
            one.check_default_keys(&events).unwrap();

            let ahead = four.prepare_parallel(&events);
            assert_eq!(ahead.len(), events.len());
            for (i, (e, got)) in events.iter().zip(ahead).enumerate() {
                let got = got.expect("a registered schema is prepared ahead");
                let want = one.encode_event(e, "orders").await;
                match (got, want) {
                    (Ok((payload, topic, key, _)), Ok(bytes)) => {
                        assert_eq!(payload, bytes, "record {i}");
                        assert_eq!(topic, "orders");
                        assert_eq!(key, one.resolve_key(e).unwrap());
                    }
                    (Err(got), Err(want)) => {
                        assert_eq!(i, 157);
                        assert_eq!(got.to_string(), want.to_string());
                    }
                    (got, want) => panic!(
                        "record {i}: {:?} vs {:?}",
                        got.map(|_| ()),
                        want.map(|_| ())
                    ),
                }
            }
        }

        /// A `protobuf` sink: the Confluent Protobuf wire format (magic,
        /// schema id, message indexes `[0]`), the same bytes from several
        /// threads as from the delivery task, a value its column type cannot
        /// hold failing at its index, and complete rows required.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn a_protobuf_sink_writes_the_protobuf_wire_format() {
            let url = registry().await;
            let proto = |workers: Option<usize>| {
                let cfg: KafkaSinkCfg = serde_json::from_value(json!({
                    "id": "k",
                    "brokers": "127.0.0.1:1",
                    "topic": "orders",
                    "encoding": {"type": "protobuf", "schema_registry_url": url},
                    "encode_workers": workers,
                }))
                .unwrap();
                KafkaSink::new(
                    &cfg,
                    CancellationToken::new(),
                    "p",
                    Some(Arc::new(Orders::new())),
                    &crate::ResolvedSinkCreds::default(),
                )
                .unwrap()
            };
            let (one, four) = (proto(None), proto(Some(4)));
            assert!(one.requires_complete_rows());
            let events = batch(41, 17);
            let first = one.encode_event(&events[0], "orders").await.unwrap();
            assert_eq!(first[0], 0, "magic byte");
            assert_eq!(&first[1..5], 1u32.to_be_bytes(), "the schema id");
            assert_eq!(first[5], 0, "message indexes [0]");
            // The Avro sink of the same table writes other bytes.
            let avro = sink(&url, None)
                .unwrap()
                .encode_event(&events[0], "orders")
                .await
                .unwrap();
            assert_ne!(avro[5..], first[5..]);
            four.encode_event(&events[0], "orders").await.unwrap();
            for (i, (e, got)) in events
                .iter()
                .zip(four.prepare_parallel(&events))
                .enumerate()
            {
                let got = got.expect("a registered schema is prepared ahead");
                match (got, one.encode_event(e, "orders").await) {
                    (Ok((payload, ..)), Ok(bytes)) => {
                        assert_eq!(payload, bytes, "record {i}")
                    }
                    (Err(_), Err(_)) => assert_eq!(i, 17),
                    (got, want) => panic!(
                        "record {i}: {:?} vs {:?}",
                        got.map(|_| ()),
                        want.map(|_| ())
                    ),
                }
            }
        }

        /// Before its schema is registered no record is prepared ahead: the
        /// delivery task registers it (and nothing registers concurrently).
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn an_unregistered_schema_leaves_every_record_to_the_delivery_task()
         {
            let url = registry().await;
            let events = batch(40, -1);
            let four = sink(&url, Some(4)).unwrap();
            let ahead = four.prepare_parallel(&events);
            assert_eq!(ahead.len(), events.len());
            assert!(ahead.iter().all(Option::is_none));
        }

        /// One thread (the default) prepares nothing ahead, and zero is
        /// refused.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn one_encode_worker_prepares_on_the_delivery_task_and_out_of_range_counts_are_refused()
         {
            let url = registry().await;
            let events = batch(10, -1);
            assert!(
                sink(&url, None)
                    .unwrap()
                    .prepare_parallel(&events)
                    .is_empty()
            );
            assert!(
                sink(&url, Some(1))
                    .unwrap()
                    .prepare_parallel(&events)
                    .is_empty()
            );
            for refused in [0, MAX_ENCODE_WORKERS + 1] {
                let err = sink(&url, Some(refused)).err().expect("refused");
                assert!(err.to_string().contains("encode_workers"), "{err}");
            }
            assert!(sink(&url, Some(MAX_ENCODE_WORKERS)).is_ok());
        }

        /// A schema the registry refuses fails the batch with several
        /// threads as with one: registered from the delivery task only (as
        /// many requests as with one thread, none concurrent), and nothing of
        /// the batch enqueued.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn a_refused_registration_fails_the_batch_from_one_thread_and_enqueues_nothing()
         {
            let events = batch(400, -1);
            let mut seen = Vec::new();
            for workers in [None, Some(4)] {
                let (url, calls) = registry_counting(true).await;
                let sink = sink(&url, workers).unwrap();
                let err = sink.send_batch(&events).await.expect_err("refused");
                assert!(!err.is_dlq_eligible(), "{err}");
                assert!(sink.nothing_enqueued().await, "nothing enqueued");
                seen.push((
                    calls.load(std::sync::atomic::Ordering::SeqCst),
                    err.to_string().replace(&url, "<registry>"),
                ));
            }
            assert!(seen[0].0 >= 1);
            assert_eq!(
                seen[0], seen[1],
                "the same requests and error with four threads"
            );
        }

        /// A delivery cancelled while its batch is being encoded on several
        /// threads stops cleanly (no panic; every encoding thread is joined
        /// before the delivery task can be dropped) and the sink prepares
        /// later batches exactly as before.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn a_delivery_cancelled_while_encoding_leaves_the_sink_usable() {
            let url = registry().await;
            let events = batch(20_000, -1);
            let four = Arc::new(sink(&url, Some(4)).unwrap());
            four.encode_event(&events[0], "orders").await.unwrap();
            for delay in [0_u64, 1, 5] {
                let (sink, batch) = (Arc::clone(&four), events.clone());
                let task =
                    tokio::spawn(async move { sink.send_batch(&batch).await });
                tokio::time::sleep(std::time::Duration::from_millis(delay))
                    .await;
                task.abort();
                match task.await {
                    Err(e) => assert!(e.is_cancelled(), "{e}"),
                    Ok(r) => panic!(
                        "an unreachable broker cannot acknowledge: {:?}",
                        r.map(|_| ())
                    ),
                }
            }
            let one = sink(&url, None).unwrap();
            let small = batch(64, -1);
            for (e, got) in small.iter().zip(four.prepare_parallel(&small)) {
                let (payload, ..) = got.expect("prepared").unwrap();
                assert_eq!(
                    payload,
                    one.encode_event(e, "orders").await.unwrap()
                );
            }
        }
    }

    #[test]
    fn an_avro_sink_lingers_one_millisecond_and_json_five() {
        let avro: EncodingCfg = serde_json::from_value(serde_json::json!(
            {"type": "avro", "schema_registry_url": "http://sr:8081"}
        ))
        .unwrap();
        assert_eq!(default_linger_ms(&avro), "1");
        assert_eq!(default_linger_ms(&EncodingCfg::Json), "5");
    }

    #[test]
    fn auth_errors_are_not_retryable() {
        let auth = KafkaRetryError::Auth("SASL authentication failed".into());
        assert!(!auth.is_retryable());

        let other_auth = KafkaRetryError::Other("authentication error".into());
        assert!(!other_auth.is_retryable());
    }

    #[test]
    fn transient_errors_are_retryable() {
        assert!(KafkaRetryError::QueueFull.is_retryable());
        assert!(KafkaRetryError::Timeout.is_retryable());
        assert!(
            KafkaRetryError::BrokerConnection("connection reset".into())
                .is_retryable()
        );
    }

    #[test]
    fn message_too_large_is_not_retryable() {
        assert!(!KafkaRetryError::MessageTooLarge.is_retryable());
    }

    #[test]
    fn broker_redaction_without_credentials() {
        let brokers = "broker1:9092,broker2:9092";
        assert_eq!(redact_brokers(brokers), brokers);
    }

    #[test]
    fn broker_redaction_with_credentials() {
        let brokers = "user:password@broker1:9092,user:secret@broker2:9092";
        let redacted = redact_brokers(brokers);
        assert!(!redacted.contains("password"));
        assert!(!redacted.contains("secret"));
        assert!(redacted.contains("***"));
    }
}
