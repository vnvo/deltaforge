//! The service-neutral parts of the cloud message sinks (SQS, SNS, and
//! later Kinesis and Pub/Sub): unique ids, message preparation, and
//! delivery in order per key with whole-call resend
//! (`specs/cloud-sinks-design.md`).

pub(crate) mod aws;
pub mod deliver;
pub(crate) mod ids;
pub(crate) mod prepare;
pub use prepare::{AttrKind, Shape};
pub mod sink;

use std::sync::Arc;

use anyhow::Context as _;
use deltaforge_config::EncodingCfg;
use deltaforge_core::encoding::EncodingType;
use deltaforge_core::encoding::avro::{AvroEncoder, SourceSchemaProvider};

/// The registry encoder (Avro or Protobuf) of `encoding`, if it names one
/// (as the NATS and Kafka sinks build it).
pub(crate) fn registry_encoder(
    encoding: &EncodingCfg,
    creds: &crate::ResolvedSinkCreds,
    source_schemas: Option<Arc<dyn SourceSchemaProvider>>,
    pipeline: &str,
    sink_id: &str,
) -> anyhow::Result<Option<AvroEncoder>> {
    let Some((registry, format)) = encoding.registry() else {
        return Ok(None);
    };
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
    Ok(Some(
        AvroEncoder::with_source_schemas(
            schema_registry_url,
            strategy,
            creds.schema_registry_username().or(username.as_deref()),
            creds.schema_registry_password().or(password.as_deref()),
            source_schemas,
            schema_registry_tls.as_ref(),
        )
        .context("creating the registry encoder")?
        .with_format(crate::registry_format(format))
        .with_schema_cache(
            Some(schema_cache_bytes.unwrap_or_else(
                deltaforge_core::encoding::avro_cache::default_schema_cache_bytes,
            )),
            Some((pipeline, sink_id)),
        ),
    ))
}

/// The `content-type` attribute of an encoding.
pub(crate) fn content_type(encoding: EncodingType) -> &'static str {
    match encoding {
        EncodingType::Json => "application/json",
        EncodingType::Avro => "avro/binary",
        EncodingType::Protobuf => "application/x-protobuf",
    }
}

/// The body of an SQS or SNS message. `prepare` makes it UTF-8 text; a
/// body that is not text is a fault in the sink, so the call fails.
pub(crate) fn text(
    m: &deliver::CloudMessage,
) -> Result<&str, deliver::CallError> {
    std::str::from_utf8(&m.body).map_err(|_| {
        deliver::CallError::Fatal("a message body is not UTF-8 text".into())
    })
}
