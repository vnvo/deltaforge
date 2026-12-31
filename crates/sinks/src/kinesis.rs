//! The Amazon Kinesis Data Streams sink (`docs/src/sinks/kinesis.md`):
//! records by `PutRecords` (500 records and 5 MiB per call), at most one
//! record per partition key in a call, because `PutRecords` does not keep
//! the order of records inside one call.

use async_trait::async_trait;
use aws_sdk_kinesis::primitives::Blob;
use aws_sdk_kinesis::types::PutRecordsRequestEntry;
use deltaforge_config::KinesisSinkCfg;
use deltaforge_core::encoding::avro::SourceSchemaProvider;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

use crate::cloud::Shape;
use crate::cloud::deliver::{
    CallError, CallOutcome, CloudClient, CloudMessage,
};
use crate::cloud::sink::{Backend, CloudSink};

pub type KinesisSink = CloudSink<KinesisBackend>;

impl CloudSink<KinesisBackend> {
    /// A Kinesis sink. `table_resolver` (the runner's table lookup) gives
    /// the default partition key: the table and the row's primary key
    /// values.
    pub fn from_cfg(
        cfg: &KinesisSinkCfg,
        cancel: CancellationToken,
        pipeline: &str,
        source_schemas: Option<Arc<dyn SourceSchemaProvider>>,
        creds: &crate::ResolvedSinkCreds,
        table_resolver: Option<crate::elasticsearch::EsSchemaResolver>,
    ) -> anyhow::Result<Self> {
        let target = match (&cfg.stream_name, &cfg.stream_arn) {
            (Some(n), None) => n,
            (None, Some(a)) => a,
            _ => anyhow::bail!(
                "kinesis sink {}: set exactly one of stream_name and stream_arn",
                cfg.id
            ),
        };
        if cfg.aws.message_group.is_some() {
            anyhow::bail!(
                "kinesis sink {}: message_group is for SQS and SNS FIFO only; \
                 Kinesis orders by the partition key (`key`)",
                cfg.id
            );
        }
        Self::new(
            &cfg.id,
            target,
            crate::cloud::sink::CloudOpts::from_aws(&cfg.aws),
            crate::cloud::aws::AwsConnect::new(
                "kinesis", &cfg.id, &cfg.aws, creds, target,
            ),
            cancel,
            pipeline,
            source_schemas,
            creds,
            table_resolver,
        )
    }
}

pub struct KinesisBackend(aws_sdk_kinesis::Client);

#[async_trait]
impl Backend for KinesisBackend {
    const KIND: &'static str = "kinesis";
    const MAX_COUNT: usize = 500;
    const SHAPE: Shape = Shape::Record;
    const MAX_CALL_BYTES: Option<usize> = Some(5_242_880);
    const DEFAULT_MESSAGE_BYTES: usize = 1_048_576;

    type Connect = crate::cloud::aws::AwsConnect;

    async fn connect(c: &Self::Connect) -> deltaforge_core::SinkResult<Self> {
        Ok(Self(aws_sdk_kinesis::Client::new(&c.sdk().await?)))
    }
}

/// What to do with a record the stream refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RecordError {
    /// Throttling or a service fault: the call is sent again.
    Resend,
    /// Any other code (for example a KMS key the stream cannot use).
    Fatal,
}

/// The class of a per-record error code of `PutRecords`.
pub(crate) fn record_error(code: &str) -> RecordError {
    match code {
        "ProvisionedThroughputExceededException" | "InternalFailure" => {
            RecordError::Resend
        }
        _ => RecordError::Fatal,
    }
}

#[async_trait]
impl CloudClient for KinesisBackend {
    async fn call(
        &self,
        target: &str,
        msgs: &[&CloudMessage],
    ) -> Result<CallOutcome, CallError> {
        let mut entries = Vec::with_capacity(msgs.len());
        for m in msgs {
            let pk = m.partition_key.as_deref().ok_or_else(|| {
                CallError::Fatal("a record has no partition key".into())
            })?;
            entries.push(
                PutRecordsRequestEntry::builder()
                    .data(Blob::new(m.body.clone()))
                    .partition_key(pk)
                    .build()
                    .map_err(|e| CallError::Fatal(e.to_string()))?,
            );
        }
        // A stream name cannot hold `:`, so an `arn:` target is an ARN.
        let req = self.0.put_records().set_records(Some(entries));
        let req = if target.starts_with("arn:") {
            req.stream_arn(target)
        } else {
            req.stream_name(target)
        };
        match req.send().await {
            Ok(out) => {
                if out.failed_record_count().unwrap_or(0) == 0 {
                    return Ok(CallOutcome::All);
                }
                let mut refused = Vec::new();
                for (i, r) in out.records().iter().enumerate() {
                    let Some(code) = r.error_code() else { continue };
                    if record_error(code) == RecordError::Fatal {
                        return Err(CallError::Fatal(format!(
                            "the stream refused a record: {code} {}",
                            r.error_message().unwrap_or_default()
                        )));
                    }
                    refused.push(i);
                }
                Ok(CallOutcome::Some { refused })
            }
            Err(e) => Err(crate::cloud::aws::classify(e)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(yaml: &str) -> deltaforge_config::KinesisSinkCfg {
        serde_yaml::from_str(yaml).unwrap()
    }

    fn build(yaml: &str) -> anyhow::Result<KinesisSink> {
        KinesisSink::from_cfg(
            &cfg(yaml),
            CancellationToken::new(),
            "p",
            None,
            &crate::ResolvedSinkCreds::default(),
            None,
        )
    }

    #[test]
    fn record_error_codes_are_classed() {
        for code in
            ["ProvisionedThroughputExceededException", "InternalFailure"]
        {
            assert_eq!(record_error(code), RecordError::Resend, "{code}");
        }
        for code in
            ["KMSAccessDeniedException", "KMSNotFoundException", "Other"]
        {
            assert_eq!(record_error(code), RecordError::Fatal, "{code}");
        }
    }

    #[test]
    fn kinesis_needs_exactly_one_stream_field() {
        assert!(build("id: k\nstream_name: s\n").is_ok());
        assert!(
            build("id: k\nstream_arn: arn:aws:kinesis:us-east-1:1:stream/s\n")
                .is_ok()
        );
        let both = build(
            "id: k\nstream_name: s\nstream_arn: arn:aws:kinesis:us-east-1:1:stream/s\n",
        );
        assert!(both.is_err());
        assert!(build("id: k\n").is_err());
        let group = build("id: k\nstream_name: s\nmessage_group: g\n");
        assert!(group.err().unwrap().to_string().contains("message_group"));
    }

    #[test]
    fn a_stream_arn_gives_the_region() {
        assert_eq!(
            crate::cloud::aws::region_of_target(
                "arn:aws:kinesis:eu-west-1:1:stream/s"
            )
            .as_deref(),
            Some("eu-west-1")
        );
    }
}
