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
    /// More promoted JSON columns (each also a column of the table).
    more: Vec<(String, Arc<PromotedDoc>)>,
}

impl DocumentSchemas for Orders {
    fn for_table(
        &self,
        table: &str,
        commit_version: u64,
    ) -> Vec<(String, Arc<PromotedDoc>)> {
        if table == "shop.orders" && commit_version >= 100 {
            let mut v = vec![("attrs".to_string(), Arc::clone(&self.doc))];
            v.extend(self.more.iter().cloned());
            v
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
            std::iter::once(col("id", "int", false))
                .chain(std::iter::once(col("attrs", "json", true)))
                .chain(self.more.iter().map(|(c, _)| col(c, "json", true)))
                .collect(),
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

fn promoted(v: serde_json::Value) -> Arc<PromotedDoc> {
    let schema: DocSchema = serde_json::from_value(v).unwrap();
    Arc::new(PromotedDoc {
        sequence: 1,
        fingerprint: schema.fingerprint(),
        schema,
    })
}

fn provider() -> Arc<Orders> {
    provider_with(
        json!({
            "type": "object",
            "fields": {
                "size": {"type": "integer", "required": true},
                "tags": {"type": "array", "items": {"type": "string"}}
            }
        }),
        Vec::new(),
    )
}

fn provider_with(
    attrs: serde_json::Value,
    more: Vec<(String, Arc<PromotedDoc>)>,
) -> Arc<Orders> {
    Arc::new(Orders {
        doc: promoted(attrs),
        more,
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

/// Encode `attrs` documents with `p` in `format`, returning the bytes and
/// the last registered schema.
async fn encode_all(
    p: Arc<Orders>,
    format: deltaforge_core::encoding::avro::Format,
    docs: &[&str],
) -> (Vec<Vec<u8>>, String) {
    let (url, _, schemas) = registry_with_schemas();
    let encoder = AvroEncoder::with_source_schemas(
        &url,
        SubjectStrategy::TopicName,
        None,
        None,
        Some(p as Arc<dyn SourceSchemaProvider>),
        None,
    )
    .unwrap()
    .with_format(format);
    let envelope = EnvelopeType::Native.build();
    let mut out = Vec::new();
    for d in docs {
        let e = order(d, 150);
        let data = envelope.wrap(&e, NativeOpts::default()).unwrap();
        out.push(
            encoder
                .encode_event("cdc", &e, &data)
                .await
                .unwrap()
                .to_vec(),
        );
    }
    let schema = schemas.lock().unwrap().last().unwrap().clone();
    (out, schema)
}

const FORMATS: [deltaforge_core::encoding::avro::Format; 2] = [
    deltaforge_core::encoding::avro::Format::Avro,
    deltaforge_core::encoding::avro::Format::Protobuf,
];

/// A `json` node keeps its JSON text: a string and a number of the same
/// digits are different output.
#[tokio::test]
async fn a_json_node_keeps_its_type() {
    for format in FORMATS {
        let p = provider_with(
            json!({"type": "object", "fields": {"a": {"type": "json", "required": true}}}),
            Vec::new(),
        );
        let (bytes, _) =
            encode_all(p, format, &[r#"{"a":"1"}"#, r#"{"a":1}"#]).await;
        assert_ne!(bytes[0], bytes[1], "{format:?}");
    }
}

/// An integer past 64 bits is never approximated, also in a `json` node:
/// the document keeps its exact text.
#[tokio::test]
async fn an_integer_past_64_bits_keeps_its_text() {
    for format in FORMATS {
        let p = provider_with(
            json!({"type": "object", "fields": {"a": {"type": "json", "required": true}}}),
            Vec::new(),
        );
        let (bytes, _) = encode_all(
            p,
            format,
            &[
                r#"{"a":18446744073709551616}"#,
                r#"{"a":18446744073709551617}"#,
            ],
        )
        .await;
        assert_ne!(bytes[0], bytes[1], "{format:?}");
    }
}

/// A `number` never writes an integer a double cannot hold: 2^53 + 1 is
/// its text, not 2^53.
#[tokio::test]
async fn a_number_never_changes_a_large_integer() {
    for format in FORMATS {
        let p = provider_with(
            json!({"type": "object", "fields": {"n": {"type": "number", "required": true}}}),
            Vec::new(),
        );
        let (bytes, _) = encode_all(
            p,
            format,
            &[r#"{"n":9007199254740992}"#, r#"{"n":9007199254740993}"#],
        )
        .await;
        assert_ne!(bytes[0], bytes[1], "{format:?}");
    }
}

/// A decimal past double precision is never rounded, in a `json` node, a
/// `number` field or an array item: two documents that differ only past
/// the seventeenth digit give different output.
#[tokio::test]
async fn a_decimal_past_double_precision_keeps_its_text() {
    let shapes = [
        json!({"type": "object", "fields": {"a": {"type": "json", "required": true}}}),
        json!({"type": "object", "fields": {"a": {"type": "number", "required": true}}}),
        json!({"type": "object", "fields": {"a": {"type": "array",
            "items": {"type": "number"}, "required": true}}}),
    ];
    let pairs = [
        ("0.12345678901234567891", "0.12345678901234567892"),
        ("9007199254740993.0", "9007199254740992.0"),
        ("1e-400", "0.0"),
        // Both are the shortest form of their double: they differ only if
        // the JSON parser rounds as the exactness check does.
        ("0.10000000000000003", "0.10000000000000005"),
        ("1.7976931348623157e308", "1.7976931348623155e308"),
    ];
    for format in FORMATS {
        for shape in &shapes {
            let array = shape["fields"]["a"]["type"] == "array";
            for (x, y) in pairs {
                let doc = |n: &str| {
                    if array {
                        format!(r#"{{"a":[{n}]}}"#)
                    } else {
                        format!(r#"{{"a":{n}}}"#)
                    }
                };
                let p = provider_with(shape.clone(), Vec::new());
                let (bytes, _) =
                    encode_all(p, format, &[&doc(x), &doc(y)]).await;
                assert_ne!(bytes[0], bytes[1], "{format:?} {shape} {x} {y}");
            }
        }
    }
}

/// Columns `attrs` and `attrs_1` with nested documents: valid Avro and
/// Protobuf schemas (no shared record name), and both encode.
#[tokio::test]
async fn similar_column_names_never_share_a_record() {
    let nested = json!({"type": "object", "fields": {
        "o": {"type": "object", "fields": {"x": {"type": "integer"}}}}});
    for format in FORMATS {
        let p = provider_with(
            nested.clone(),
            vec![("attrs_1".into(), promoted(nested.clone()))],
        );
        let (_, schema) = encode_all(p, format, &[r#"{"o":{"x":1}}"#]).await;
        if format == deltaforge_core::encoding::avro::Format::Avro {
            apache_avro::Schema::parse_str(&schema).expect("valid Avro");
        }
    }
}

/// A promoted top-level array is typed, not text.
#[tokio::test]
async fn a_promoted_top_level_array_is_typed() {
    let p = provider_with(
        json!({"type": "array", "items": {"type": "string"}}),
        Vec::new(),
    );
    let (bytes, schema) = encode_all(
        p,
        deltaforge_core::encoding::avro::Format::Avro,
        &[r#"["a","b"]"#],
    )
    .await;
    match attrs_of(&bytes[0], &schema) {
        AvroValue::Union(1, v) => assert!(matches!(*v, AvroValue::Array(_))),
        other => panic!("expected the typed array, got {other:?}"),
    }
    // Protobuf: the array in its wrapper message, encoded.
    let p = provider_with(
        json!({"type": "array", "items": {"type": "string"}}),
        Vec::new(),
    );
    let (_, text) = encode_all(
        p,
        deltaforge_core::encoding::avro::Format::Protobuf,
        &[r#"["a","b"]"#],
    )
    .await;
    assert!(text.contains("oneof attrs"), "{text}");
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
    assert!(text.contains("message Doc"), "{text}");
}
