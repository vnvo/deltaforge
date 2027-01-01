//! Typed JSON (schema sensing slice 3): a JSON column with a promoted
//! document schema is written as its record; a document that does not fit,
//! as its text; an event before the promotion, as before.

#[allow(dead_code)]
mod support;

use std::sync::Arc;

use apache_avro::types::Value as AvroValue;
use deltaforge_core::NativeOpts;
use deltaforge_core::canonical::{
    CanonicalRow, CanonicalValue, DbValue, IntWidth, JsonText,
};
use deltaforge_core::doc_schema::{DocSchema, DocumentSchemas, PromotedDoc};
use deltaforge_core::encoding::avro::{
    AvroEncoder, EnvelopeSchemaLookup, SchemaIdentity, SourceSchemaProvider,
    SubjectStrategy,
};
use deltaforge_core::encoding::avro_schema::{
    build_envelope_schema, build_value_schema,
};
use deltaforge_core::encoding::avro_types::{
    ColumnDesc, TypeConversionOpts, mysql_column_to_avro,
};
use deltaforge_core::envelope::EnvelopeType;
use serde_json::json;
use support::avro::{event, registry_with_schemas};

/// `shop.orders` with `id` and a nullable JSON column `attrs`, whose
/// document version 1 applies from commit version 100.
struct Orders {
    doc: Arc<PromotedDoc>,
}

impl DocumentSchemas for Orders {
    fn for_table(
        &self,
        table: &str,
        commit_version: u64,
    ) -> Vec<(String, Arc<PromotedDoc>)> {
        if table == "shop.orders" && commit_version >= 100 {
            vec![("attrs".into(), Arc::clone(&self.doc))]
        } else {
            Vec::new()
        }
    }
}

impl SourceSchemaProvider for Orders {
    fn get_envelope_schema(
        &self,
        connector: &str,
        db: &str,
        _: &str,
        table: &str,
        _: &SchemaIdentity,
    ) -> EnvelopeSchemaLookup {
        let col = |name: &str, t: &str, nullable| {
            mysql_column_to_avro(
                &ColumnDesc {
                    name: name.into(),
                    data_type: t.into(),
                    column_type: t.into(),
                    nullable,
                    precision: None,
                    scale: None,
                    unsigned: false,
                    is_array: false,
                    element_type: None,
                },
                &TypeConversionOpts::default(),
            )
        };
        let value = build_value_schema(
            connector,
            db,
            table,
            vec![col("id", "int", false), col("attrs", "json", true)],
        );
        let (json, schema) =
            build_envelope_schema(connector, db, table, value).unwrap();
        EnvelopeSchemaLookup::Found(json, Arc::new(schema))
    }

    fn mapping_id(&self) -> &str {
        "typed"
    }

    fn document_schemas(&self) -> Option<&dyn DocumentSchemas> {
        Some(self)
    }
}

fn provider() -> Arc<Orders> {
    let schema: DocSchema = serde_json::from_value(json!({
        "type": "object",
        "fields": {
            "size": {"type": "integer", "required": true},
            "tags": {"type": "array", "items": {"type": "string"}}
        }
    }))
    .unwrap();
    Arc::new(Orders {
        doc: Arc::new(PromotedDoc {
            sequence: 1,
            fingerprint: schema.fingerprint(),
            schema,
        }),
    })
}

fn order(attrs: &str, commit_version: u64) -> deltaforge_core::Event {
    let mut e = event("orders", true);
    e.after = Some(
        CanonicalRow::new(vec![
            (
                "id".into(),
                CanonicalValue::Db(DbValue::int(1, IntWidth::W32).unwrap()),
            ),
            (
                "attrs".into(),
                CanonicalValue::Db(DbValue::Json(
                    JsonText::new(attrs.into()).unwrap(),
                )),
            ),
        ])
        .unwrap(),
    );
    e.source.position.commit_version = Some(commit_version);
    e
}

/// The `after.attrs` union branch of an Avro datum written with `schema`.
fn attrs_of(bytes: &[u8], schema: &str) -> AvroValue {
    let schema = apache_avro::Schema::parse_str(schema).unwrap();
    let mut datum = &bytes[5..];
    let v = apache_avro::from_avro_datum(&schema, &mut datum, None).unwrap();
    let AvroValue::Record(fields) = v else {
        panic!()
    };
    let (_, after) = fields.iter().find(|(n, _)| n == "after").unwrap();
    let AvroValue::Union(_, after) = after else {
        panic!()
    };
    let AvroValue::Record(cols) = after.as_ref() else {
        panic!()
    };
    cols.iter().find(|(n, _)| n == "attrs").unwrap().1.clone()
}

#[tokio::test]
async fn a_promoted_json_column_is_written_typed_and_a_misfit_as_text() {
    let (url, _, schemas) = registry_with_schemas();
    let p = provider();
    let encoder = AvroEncoder::with_source_schemas(
        &url,
        SubjectStrategy::TopicName,
        None,
        None,
        Some(p as Arc<dyn SourceSchemaProvider>),
        None,
    )
    .unwrap();
    let envelope = EnvelopeType::Native.build();
    let encode = |e: deltaforge_core::Event| {
        let encoder = &encoder;
        let envelope = &envelope;
        async move {
            let data = envelope.wrap(&e, NativeOpts::default()).unwrap();
            encoder.encode_event("cdc", &e, &data).await.unwrap()
        }
    };

    let fits = encode(order(r#"{"size": 3, "tags": ["a"]}"#, 150)).await;
    let typed_schema = schemas.lock().unwrap().last().unwrap().clone();
    match attrs_of(&fits, &typed_schema) {
        AvroValue::Union(1, rec) => {
            let AvroValue::Record(f) = *rec else { panic!() };
            assert_eq!(f[0], ("size".into(), AvroValue::Long(3)));
        }
        other => panic!("expected the record branch, got {other:?}"),
    }

    let misfit = encode(order(r#"{"size": "x"}"#, 151)).await;
    assert_eq!(schemas.lock().unwrap().len(), 1, "the same typed schema");
    assert_eq!(
        attrs_of(&misfit, &typed_schema),
        AvroValue::Union(
            2,
            Box::new(AvroValue::String(r#"{"size": "x"}"#.into()))
        )
    );

    // Before the promotion: the plain schema, the text.
    let before = encode(order(r#"{"size": 3}"#, 50)).await;
    let plain_schema = schemas.lock().unwrap().last().unwrap().clone();
    assert_ne!(plain_schema, typed_schema);
    assert_eq!(
        attrs_of(&before, &plain_schema),
        AvroValue::Union(
            1,
            Box::new(AvroValue::String(r#"{"size": 3}"#.into()))
        )
    );
}

/// Protobuf schemas come from the same typed Avro schema: the column is a
/// `oneof` of its message and its text, and both kinds of document encode.
#[tokio::test]
async fn protobuf_writes_the_typed_column_as_a_oneof() {
    let (url, _, schemas) = registry_with_schemas();
    let encoder = AvroEncoder::with_source_schemas(
        &url,
        SubjectStrategy::TopicName,
        None,
        None,
        Some(provider() as Arc<dyn SourceSchemaProvider>),
        None,
    )
    .unwrap()
    .with_format(deltaforge_core::encoding::avro::Format::Protobuf);
    let envelope = EnvelopeType::Native.build();
    for attrs in [r#"{"size": 3, "tags": ["a"]}"#, r#"{"size": "x"}"#] {
        let e = order(attrs, 150);
        let data = envelope.wrap(&e, NativeOpts::default()).unwrap();
        encoder.encode_event("cdc", &e, &data).await.unwrap();
    }
    let text = schemas.lock().unwrap().last().unwrap().clone();
    assert!(text.contains("oneof attrs"), "{text}");
    assert!(text.contains("message Doc_attrs"), "{text}");
}
