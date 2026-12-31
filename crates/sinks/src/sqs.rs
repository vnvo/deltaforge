//! The Amazon SQS sink (`docs/src/sinks/sqs.md`): messages by
//! `SendMessageBatch` (10 per call). A FIFO queue (its URL ends in `.fifo`)
//! gets the message group and the deduplication id.

use async_trait::async_trait;
use aws_sdk_sqs::types::{MessageAttributeValue, SendMessageBatchRequestEntry};
use deltaforge_config::SqsSinkCfg;
use deltaforge_core::encoding::avro::SourceSchemaProvider;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

use crate::cloud::deliver::{
    CallError, CallOutcome, CloudClient, CloudMessage,
};
use crate::cloud::sink::{Backend, CloudSink};

/// The HTTP status of a raw response.
trait HttpStatus {
    fn status_code(&self) -> u16;
}

impl HttpStatus for aws_sdk_sqs::config::http::HttpResponse {
    fn status_code(&self) -> u16 {
        self.status().as_u16()
    }
}

pub type SqsSink = CloudSink<SqsBackend>;

impl CloudSink<SqsBackend> {
    pub fn from_cfg(
        cfg: &SqsSinkCfg,
        cancel: CancellationToken,
        pipeline: &str,
        source_schemas: Option<Arc<dyn SourceSchemaProvider>>,
        creds: &crate::ResolvedSinkCreds,
    ) -> anyhow::Result<Self> {
        Self::new(
            &cfg.id,
            &cfg.queue_url,
            &cfg.aws,
            cancel,
            pipeline,
            source_schemas,
            creds,
        )
    }
}

pub struct SqsBackend(aws_sdk_sqs::Client);

#[async_trait]
impl Backend for SqsBackend {
    const KIND: &'static str = "sqs";
    const MAX_COUNT: usize = 10;

    async fn connect(sdk: &aws_config::SdkConfig) -> Self {
        Self(aws_sdk_sqs::Client::new(sdk))
    }
}

#[async_trait]
impl CloudClient for SqsBackend {
    async fn call(
        &self,
        target: &str,
        msgs: &[&CloudMessage],
    ) -> Result<CallOutcome, CallError> {
        let fifo = target.ends_with(".fifo");
        let mut entries = Vec::with_capacity(msgs.len());
        for (i, m) in msgs.iter().enumerate() {
            let mut b = SendMessageBatchRequestEntry::builder()
                .id(i.to_string())
                .message_body(&m.body);
            if fifo {
                b = b
                    .set_message_group_id(m.group.clone())
                    .message_deduplication_id(&m.dedup_id);
            }
            for (k, v) in &m.attributes {
                let value = MessageAttributeValue::builder()
                    .data_type("String")
                    .string_value(v)
                    .build()
                    .map_err(|e| CallError::Fatal(e.to_string()))?;
                b = b.message_attributes(k, value);
            }
            entries
                .push(b.build().map_err(|e| CallError::Fatal(e.to_string()))?);
        }
        match self
            .0
            .send_message_batch()
            .queue_url(target)
            .set_entries(Some(entries))
            .send()
            .await
        {
            Ok(out) => {
                let failed = out.failed();
                if failed.is_empty() {
                    return Ok(CallOutcome::All);
                }
                if let Some(f) = failed.iter().find(|f| f.sender_fault()) {
                    return Err(CallError::Fatal(format!(
                        "the queue refused a message: {} {}",
                        f.code(),
                        f.message().unwrap_or_default()
                    )));
                }
                Ok(CallOutcome::Some {
                    refused: failed
                        .iter()
                        .filter_map(|f| f.id().parse().ok())
                        .collect(),
                })
            }
            Err(e) => Err(classify(e)),
        }
    }
}

fn classify<E, R>(e: aws_sdk_sqs::error::SdkError<E, R>) -> CallError
where
    E: aws_sdk_sqs::error::ProvideErrorMetadata
        + std::error::Error
        + Send
        + Sync
        + 'static,
    R: std::fmt::Debug + HttpStatus,
{
    use aws_sdk_sqs::error::SdkError;
    match &e {
        SdkError::ServiceError(s) => {
            let code = s.err().code().unwrap_or_default().to_string();
            let msg = s.err().message().unwrap_or_default().to_string();
            let status = s.raw().status_code();
            if crate::cloud::aws::retryable_code(&code)
                || crate::cloud::aws::retryable_status(status)
            {
                CallError::Retryable(format!("{code}: {msg}"))
            } else {
                CallError::Fatal(format!("{code}: {msg}"))
            }
        }
        SdkError::ConstructionFailure(_) => CallError::Fatal(format!("{e:?}")),
        // A connection or timeout fault is worth a resend; a dispatch that
        // failed before the request was sent (no credentials, no endpoint)
        // is not.
        SdkError::DispatchFailure(d) if !(d.is_io() || d.is_timeout()) => {
            CallError::Fatal(
                aws_sdk_sqs::error::DisplayErrorContext(&e).to_string(),
            )
        }
        _ => CallError::Retryable(
            aws_sdk_sqs::error::DisplayErrorContext(&e).to_string(),
        ),
    }
}
