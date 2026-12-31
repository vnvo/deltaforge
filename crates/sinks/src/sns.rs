//! The Amazon SNS sink (`docs/src/sinks/sns.md`): messages by
//! `PublishBatch` (10 per call). A FIFO topic (its ARN ends in `.fifo`)
//! gets the message group and the deduplication id.

use async_trait::async_trait;
use aws_sdk_sns::types::{MessageAttributeValue, PublishBatchRequestEntry};
use deltaforge_config::SnsSinkCfg;
use deltaforge_core::encoding::avro::SourceSchemaProvider;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

use crate::cloud::deliver::{
    CallError, CallOutcome, CloudClient, CloudMessage,
};
use crate::cloud::sink::{Backend, CloudSink};
use crate::cloud::text;

pub type SnsSink = CloudSink<SnsBackend>;

impl CloudSink<SnsBackend> {
    pub fn from_cfg(
        cfg: &SnsSinkCfg,
        cancel: CancellationToken,
        pipeline: &str,
        source_schemas: Option<Arc<dyn SourceSchemaProvider>>,
        creds: &crate::ResolvedSinkCreds,
        table_resolver: Option<crate::row_key::TableResolver>,
    ) -> anyhow::Result<Self> {
        Self::new(
            &cfg.id,
            &cfg.topic_arn,
            crate::cloud::sink::CloudOpts::from_aws(&cfg.aws),
            crate::cloud::aws::AwsConnect::new(
                "sns",
                &cfg.id,
                &cfg.aws,
                creds,
                &cfg.topic_arn,
            ),
            cancel,
            pipeline,
            source_schemas,
            creds,
            table_resolver,
        )
    }
}

pub struct SnsBackend(aws_sdk_sns::Client);

#[async_trait]
impl Backend for SnsBackend {
    const KIND: &'static str = "sns";
    const MAX_COUNT: usize = 10;

    type Connect = crate::cloud::aws::AwsConnect;

    async fn connect(c: &Self::Connect) -> deltaforge_core::SinkResult<Self> {
        Ok(Self(aws_sdk_sns::Client::new(&c.sdk().await?)))
    }
}

#[async_trait]
impl CloudClient for SnsBackend {
    async fn call(
        &self,
        target: &str,
        msgs: &[&CloudMessage],
    ) -> Result<CallOutcome, CallError> {
        let fifo = target.ends_with(".fifo");
        let mut entries = Vec::with_capacity(msgs.len());
        for (i, m) in msgs.iter().enumerate() {
            let mut b = PublishBatchRequestEntry::builder()
                .id(i.to_string())
                .message(text(m)?);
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
            .publish_batch()
            .topic_arn(target)
            .set_publish_batch_request_entries(Some(entries))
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
                        "the topic refused a message: {} {}",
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
            Err(e) => Err(crate::cloud::aws::classify(e)),
        }
    }
}
