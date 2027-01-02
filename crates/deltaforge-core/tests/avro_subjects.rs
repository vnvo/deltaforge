//! The schema registry subjects of row events: several tables on one topic
//! register under one subject per table with the record-name strategies,
//! and under the topic's one subject with `topic_name`, for both the
//! DDL-derived schemas and inferred ones.

mod support;

use std::sync::Arc;

use deltaforge_core::NativeOpts;
use deltaforge_core::encoding::avro::{
    AvroEncoder, SourceSchemaProvider, SubjectStrategy,
};
use deltaforge_core::envelope::EnvelopeType;
use support::avro::{Provider, event, registry};

/// The subjects registered for one event of each of `orders` and `users`
/// on topic `cdc`.
async fn subjects(strategy: SubjectStrategy, ddl_schema: bool) -> Vec<String> {
    let (url, seen) = registry();
    let provider: Option<Arc<dyn SourceSchemaProvider>> =
        ddl_schema.then(|| Arc::new(Provider { extra: 0 }) as _);
    let encoder = AvroEncoder::with_source_schemas(
        &url, strategy, None, None, provider, None,
    )
    .unwrap();
    let envelope = EnvelopeType::Native.build();
    for table in ["orders", "users"] {
        let e = event(table, ddl_schema);
        let data = envelope.wrap(&e, NativeOpts::default()).unwrap();
        encoder.encode_event("cdc", &e, &data).await.unwrap();
    }
    seen.lock().unwrap().clone()
}

#[tokio::test]
async fn record_name_strategies_give_each_table_of_a_topic_its_subject() {
    let envelope = |t: &str| format!("deltaforge.cdc.mysql.shop.{t}.Envelope");
    assert_eq!(
        subjects(SubjectStrategy::TopicRecordName, true).await,
        [
            format!("cdc-{}-v2", envelope("orders")),
            format!("cdc-{}-v2", envelope("users"))
        ]
    );
    assert_eq!(
        subjects(SubjectStrategy::RecordName, true).await,
        [
            format!("{}-v2", envelope("orders")),
            format!("{}-v2", envelope("users"))
        ]
    );
    // Inferred schemas are named per table too.
    let value = |t: &str| format!("deltaforge.mysql.shop.{t}.Value");
    assert_eq!(
        subjects(SubjectStrategy::TopicRecordName, false).await,
        [
            format!("cdc-{}-v2", value("orders")),
            format!("cdc-{}-v2", value("users"))
        ]
    );
}

#[tokio::test]
async fn topic_name_keeps_one_subject_per_topic() {
    assert_eq!(
        subjects(SubjectStrategy::TopicName, true).await,
        ["cdc-value-v2", "cdc-value-v2"]
    );
}

/// A DDL-derived schema (Path A) takes the sink's envelope: Debezium and
/// CloudEvents rows encode in Avro and Protobuf as native ones do, and the
/// Avro record reads back with the row where the envelope puts it.
#[tokio::test]
async fn ddl_schemas_take_the_debezium_and_cloudevents_envelopes() {
    use deltaforge_core::encoding::avro::{EnvelopeShape, Format};
    use support::avro::registry_with_schemas;
    for (envelope, shape, row_at, record) in [
        (
            EnvelopeType::Debezium,
            EnvelopeShape::Debezium,
            "payload",
            "DebeziumEnvelope",
        ),
        (
            EnvelopeType::CloudEvents {
                type_prefix: "com.acme".into(),
            },
            EnvelopeShape::CloudEvents,
            "data",
            "CloudEvent",
        ),
    ] {
        for format in [Format::Avro, Format::Protobuf] {
            let (url, seen, schemas) = registry_with_schemas();
            let encoder = AvroEncoder::with_source_schemas(
                &url,
                SubjectStrategy::RecordName,
                None,
                None,
                Some(Arc::new(Provider { extra: 2 }) as _),
                None,
            )
            .unwrap()
            .with_format(format)
            .with_envelope(shape);
            let e = event("orders", true);
            let wrapper = envelope.build();
            let data = wrapper.wrap(&e, NativeOpts::default()).unwrap();
            let bytes = encoder
                .encode_event("cdc", &e, &data)
                .await
                .unwrap_or_else(|err| panic!("{shape:?} {format:?}: {err}"));
            let subject = seen.lock().unwrap()[0].clone();
            assert!(subject.contains(record), "{subject}");
            if format == Format::Avro {
                let schema =
                    apache_avro::Schema::parse_str(&schemas.lock().unwrap()[0])
                        .unwrap();
                let value = apache_avro::from_avro_datum(
                    &schema,
                    &mut &bytes[5..],
                    None,
                )
                .unwrap();
                let json: serde_json::Value =
                    apache_avro::from_value(&value).unwrap();
                let after = &json[row_at]["after"];
                assert_eq!(after["id"], serde_json::json!(1), "{json}");
            }
        }
    }
}

/// An inferred Protobuf schema takes a first event whose array is empty or
/// holds only nulls, and widens when a later event has typed items.
#[tokio::test]
async fn protobuf_inference_takes_empty_and_null_only_arrays() {
    use deltaforge_core::canonical::{CanonicalValue, Document};
    use deltaforge_core::encoding::avro::Format;
    for first in [serde_json::json!([]), serde_json::json!([null, null])] {
        let (url, _) = registry();
        let encoder = AvroEncoder::with_source_schemas(
            &url,
            SubjectStrategy::TopicName,
            None,
            None,
            None,
            None,
        )
        .unwrap()
        .with_format(Format::Protobuf);
        let envelope = EnvelopeType::Native.build();
        for tags in [first.clone(), serde_json::json!(["a", null])] {
            let mut e = event("orders", false);
            e.after.as_mut().unwrap().set(
                "tags",
                CanonicalValue::Document(Document::new(tags.clone())),
            );
            let data = envelope.wrap(&e, NativeOpts::default()).unwrap();
            encoder
                .encode_event("cdc", &e, &data)
                .await
                .unwrap_or_else(|err| panic!("{first} then {tags}: {err}"));
        }
    }
}
