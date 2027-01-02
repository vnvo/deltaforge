//! The `Sink` of a cloud message service: events are prepared, then
//! delivered by the service's backend (`sqs.rs`, `sns.rs`).

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use common::CompiledTemplate;
use deltaforge_config::AwsMessageCfg;
use deltaforge_core::encoding::avro::SourceSchemaProvider;
use deltaforge_core::{BatchResult, Event, Sink, SinkResult};
use metrics::counter;
use tokio_util::sync::CancellationToken;

use super::deliver::{CloudClient, Limits, deliver};
use super::prepare::{AttrKind, Prepare, Shape};

/// The settings every cloud sink shares, from its own config struct.
pub(crate) struct CloudOpts<'a> {
    pub key: Option<&'a str>,
    pub message_group: Option<&'a str>,
    pub envelope: &'a deltaforge_config::EnvelopeCfg,
    pub encoding: &'a deltaforge_config::EncodingCfg,
    pub json_wide_integers: deltaforge_core::canonical::render::WideIntegers,
    pub max_in_flight: Option<usize>,
    pub max_message_bytes: Option<usize>,
    pub send_timeout_secs: Option<u32>,
    pub required: Option<bool>,
    pub target_prefix: Option<String>,
}

impl<'a> CloudOpts<'a> {
    pub(crate) fn from_aws(aws: &'a AwsMessageCfg) -> Self {
        Self {
            key: aws.key.as_deref(),
            message_group: aws.message_group.as_deref(),
            envelope: &aws.envelope,
            encoding: &aws.encoding,
            json_wide_integers: aws.json_wide_integers,
            max_in_flight: aws.max_in_flight,
            max_message_bytes: aws.max_message_bytes,
            send_timeout_secs: aws.send_timeout_secs,
            required: aws.required,
            target_prefix: None,
        }
    }
}

/// A service's client and limits.
#[async_trait]
pub trait Backend: CloudClient + Sized + 'static {
    /// The sink type (`sqs`, `sns`, `kinesis`, `pubsub`).
    const KIND: &'static str;
    /// The most messages in one call.
    const MAX_COUNT: usize;
    /// The form of the service's messages.
    const SHAPE: Shape = Shape::Attributes;
    /// The most bytes in one call (`None`: the largest message).
    const MAX_CALL_BYTES: Option<usize> = None;
    /// The largest message by default.
    const DEFAULT_MESSAGE_BYTES: usize = 262_144;
    /// The service's attribute rules and most attributes.
    const ATTR_KIND: AttrKind = AttrKind::Aws;
    const MAX_ATTRIBUTES: usize = 10;
    /// What the client is made from (endpoint, region, credentials).
    type Connect: Send + Sync + 'static;
    /// The client, made at the first batch. A setting that cannot work (no
    /// region, bad credentials) is fatal.
    async fn connect(c: &Self::Connect) -> SinkResult<Self>;
}

/// Calls in flight per sink by default.
const DEFAULT_IN_FLIGHT: usize = 8;
/// How long a batch may take by default, resends included.
const DEFAULT_SEND_TIMEOUT: Duration = Duration::from_secs(30);

pub struct CloudSink<B: Backend> {
    id: String,
    pipeline: String,
    required: bool,
    connect: B::Connect,
    prepare: Prepare,
    limits: Limits,
    timeout: Duration,
    backend: tokio::sync::OnceCell<B>,
    cancel: CancellationToken,
}

impl<B: Backend> CloudSink<B> {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        id: &str,
        target: &str,
        opts: CloudOpts<'_>,
        connect: B::Connect,
        cancel: CancellationToken,
        pipeline: &str,
        source_schemas: Option<Arc<dyn SourceSchemaProvider>>,
        creds: &crate::ResolvedSinkCreds,
        default_key: Option<crate::elasticsearch::EsSchemaResolver>,
    ) -> anyhow::Result<Self> {
        let parse = |what: &str, t: &str| {
            CompiledTemplate::parse(t).map_err(|e| {
                anyhow::anyhow!(
                    "{} sink {id}: invalid {what} template: {e}",
                    B::KIND
                )
            })
        };
        let encoding = opts.encoding.to_encoding_type();
        let max_bytes =
            opts.max_message_bytes.unwrap_or(B::DEFAULT_MESSAGE_BYTES);
        let prepare = Prepare {
            sink_id: id.to_string(),
            target: parse("target", target)?,
            key: opts.key.map(|k| parse("key", k)).transpose()?,
            group: opts
                .message_group
                .map(|g| parse("message_group", g))
                .transpose()?,
            fifo: B::SHAPE == Shape::Attributes && target.ends_with(".fifo"),
            envelope: opts.envelope.to_envelope_type().build(),
            json_opts: deltaforge_core::NativeOpts {
                wide_integers: opts.json_wide_integers,
            },
            avro: super::registry_encoder(
                opts.encoding,
                creds,
                source_schemas,
                pipeline,
                id,
            )?
            .map(|e| {
                e.with_envelope((&opts.envelope.to_envelope_type()).into())
            }),
            content_type: super::content_type(encoding),
            max_message_bytes: max_bytes,
            max_attributes: B::MAX_ATTRIBUTES,
            attr_kind: B::ATTR_KIND,
            target_prefix: opts.target_prefix.clone(),
            shape: B::SHAPE,
            default_key,
        };
        Ok(Self {
            id: id.to_string(),
            pipeline: pipeline.to_string(),
            required: opts.required.unwrap_or(true),
            connect,
            prepare,
            limits: Limits {
                max_count: B::MAX_COUNT,
                max_bytes: B::MAX_CALL_BYTES.unwrap_or(max_bytes),
                one_per_key: B::SHAPE == Shape::Record,
                max_in_flight: opts
                    .max_in_flight
                    .unwrap_or(DEFAULT_IN_FLIGHT)
                    .max(1),
            },
            timeout: opts
                .send_timeout_secs
                .map(|s| Duration::from_secs(u64::from(s)))
                .unwrap_or(DEFAULT_SEND_TIMEOUT),
            backend: tokio::sync::OnceCell::new(),
            cancel,
        })
    }

    /// The service client, made at the first batch.
    async fn backend(&self) -> SinkResult<&B> {
        self.backend
            .get_or_try_init(|| B::connect(&self.connect))
            .await
    }
}

#[async_trait]
impl<B: Backend> Sink for CloudSink<B> {
    fn id(&self) -> &str {
        &self.id
    }

    fn requires_complete_rows(&self) -> bool {
        self.prepare.avro.is_some()
    }

    fn required(&self) -> bool {
        self.required
    }

    async fn send(&self, event: &Event) -> SinkResult<()> {
        let r = self.send_batch(std::slice::from_ref(event)).await?;
        match r.dlq_failures.into_iter().next() {
            Some((_, e)) => Err(e),
            None => Ok(()),
        }
    }

    async fn send_batch(&self, events: &[Event]) -> SinkResult<BatchResult> {
        if events.is_empty() {
            return Ok(BatchResult::ok());
        }
        // `send_timeout_secs` bounds the whole batch: preparation (schema
        // registry calls), the client's first connection and delivery.
        let deadline = std::time::Instant::now() + self.timeout;
        let late = |what: &str| {
            deltaforge_core::SinkError::Backpressure {
            details: format!(
                "{} sink {}: not delivered in time: {what} did not finish before \
                 the send timeout",
                B::KIND,
                self.id
            )
            .into(),
        }
        };
        let (msgs, dlq_failures) = tokio::time::timeout_at(
            deadline.into(),
            self.prepare.prepare(events),
        )
        .await
        .map_err(|_| late("preparing the messages"))??;
        for (_, e) in &dlq_failures {
            counter!("deltaforge_sink_routing_errors_total", "pipeline" => self.pipeline.clone(), "sink" => self.id.clone(), "kind" => e.kind()).increment(1);
        }
        let count = msgs.len() as u64;
        let bytes: u64 = msgs.iter().map(|m| m.size() as u64).sum();
        if !msgs.is_empty() {
            let backend =
                tokio::time::timeout_at(deadline.into(), self.backend())
                    .await
                    .map_err(|_| late("connecting the client"))??;
            deliver(
                backend,
                msgs,
                &self.limits,
                deadline,
                &self.cancel,
                &self.id,
            )
            .await?;
        }
        counter!("deltaforge_sink_bytes_total", "pipeline" => self.pipeline.clone(), "sink" => self.id.clone()).increment(bytes);
        counter!("deltaforge_sink_cloud_messages_total", "pipeline" => self.pipeline.clone(), "sink" => self.id.clone()).increment(count);
        Ok(BatchResult { dlq_failures })
    }

    /// Every message of an acknowledged batch was accepted by the service:
    /// nothing is buffered, and there is no watermark to record.
    async fn barrier(
        &self,
        _kind: &deltaforge_core::BarrierKind,
        _ctx: &deltaforge_core::SinkBatchContext,
    ) -> SinkResult<()> {
        Ok(())
    }
}
