//! CDC envelope → Arrow `Schema` builder.
//!
//! Parallel to `avro_schema.rs`, but produces an Arrow schema suitable for
//! Parquet output. The key shape difference from the Avro envelope is that
//! Arrow columns are **flat** rather than nested:
//!
//! ```text
//! Avro envelope (nested records):
//!   { op, ts_ms, source: { db, table, position: {...} }, before: {...}, after: {...} }
//!
//! Arrow envelope (flat columns):
//!   op, op_ts, source_db, source_table, source_position,
//!   before_<col1>, before_<col2>, ..., after_<col1>, after_<col2>, ...
//! ```
//!
//! Flat columns trade nesting for usability — every analytics engine (Athena,
//! Trino, DuckDB, Spark, BigQuery external tables) handles flat columns out of
//! the box. Nested struct columns work in most but not all engines, and
//! complicate predicate pushdown. Phase 2 may add an opt-in nested variant.
//!
//! The user-data columns are derived from source DDL via `mysql_column_to_arrow`
//! or `postgres_column_to_arrow` in `arrow_types`.

use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, TimeUnit};

use super::arrow_types::{mysql_column_to_arrow, postgres_column_to_arrow};
use super::avro_types::{ColumnDesc, TypeConversionOpts};

/// Envelope columns shared by every CDC event regardless of connector.
fn envelope_meta_fields() -> Vec<Field> {
    vec![
        Field::new("op", DataType::Utf8, false),
        Field::new(
            "op_ts",
            DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
            false,
        ),
        Field::new("source_db", DataType::Utf8, true),
        Field::new("source_schema", DataType::Utf8, true),
        Field::new("source_table", DataType::Utf8, false),
        // Position is connector-specific and serialized as a stable string
        // (e.g. "binlog:file=mysql-bin.000123,pos=4567" or "lsn:0/16B41E0").
        // This keeps the column type stable across MySQL / PG sources in the
        // same lake table.
        Field::new("source_position", DataType::Utf8, true),
        Field::new("source_snapshot", DataType::Boolean, true),
        Field::new("event_id", DataType::Utf8, true),
        Field::new("schema_version", DataType::Utf8, true),
        Field::new("tx_id", DataType::Utf8, true),
    ]
}

/// Connector dispatch for column → Arrow field.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Connector {
    Mysql,
    /// MariaDB: the MySQL type mapping, its own connector name.
    Mariadb,
    Postgres,
}

fn column_to_arrow_field(
    connector: Connector,
    col: &ColumnDesc,
    opts: &TypeConversionOpts,
) -> Field {
    match connector {
        Connector::Mysql | Connector::Mariadb => {
            mysql_column_to_arrow(col, opts)
        }
        Connector::Postgres => postgres_column_to_arrow(col, opts),
    }
}

/// Build a full Arrow envelope schema for a given table.
///
/// For each source column, two flat columns are emitted: `before_<name>` and
/// `after_<name>`. Both are always nullable in the envelope: DELETE events
/// have a null `after.*`, INSERT events have a null `before.*`, and even a
/// non-nullable source column can be `before_*` null on insert.
///
/// Two more columns carry each row image's processor-added document
/// extensions, `before_extensions` and `after_extensions` (canonical JSON
/// objects, null when a row has none): a stable part of every schema, so
/// added fields never change it. A table with a column named `extensions`
/// would collide with them and is refused.
pub fn build_envelope_arrow_schema(
    connector: Connector,
    columns: &[ColumnDesc],
    opts: &TypeConversionOpts,
) -> Result<Schema, String> {
    if columns.iter().any(|c| c.name == EXTENSIONS) {
        return Err(format!(
            "column `{EXTENSIONS}` collides with the extension columns \
             before_{EXTENSIONS}/after_{EXTENSIONS}"
        ));
    }
    let mut fields = envelope_meta_fields();
    for image in ["before", "after"] {
        fields.push(Field::new(
            format!("{image}_{EXTENSIONS}"),
            DataType::Utf8,
            true,
        ));
    }

    for col in columns {
        let f = column_to_arrow_field(connector, col, opts);
        // Force nullable=true on envelope projection regardless of source
        // nullability (see doc comment above).
        fields.push(
            Field::new(
                format!("before_{}", col.name),
                f.data_type().clone(),
                true,
            )
            .with_metadata(field_metadata(connector, col)),
        );
        fields.push(
            Field::new(
                format!("after_{}", col.name),
                f.data_type().clone(),
                true,
            )
            .with_metadata(field_metadata(connector, col)),
        );
    }

    Ok(Schema::new(fields))
}

/// The prefix of the typed document columns: `typed_before_<column>` and
/// `typed_after_<column>`. No user column (`before_*`, `after_*`) or
/// envelope column starts with it, so the names never collide.
pub const TYPED_PREFIX: &str = "typed_";

/// Field metadata of a typed document column: the document schema
/// (canonical JSON), its promoted version's sequence and fingerprint.
pub const DOCUMENT_SCHEMA_KEY: &str = "deltaforge.document_schema";
/// See [`DOCUMENT_SCHEMA_KEY`].
pub const DOCUMENT_SEQUENCE_KEY: &str = "deltaforge.document_sequence";
/// See [`DOCUMENT_SCHEMA_KEY`].
pub const DOCUMENT_FINGERPRINT_KEY: &str = "deltaforge.document_fingerprint";

/// The name of the typed column of JSON column `column` in row image
/// `image` (`before` or `after`).
pub fn typed_column(image: &str, column: &str) -> String {
    format!("{TYPED_PREFIX}{image}_{column}")
}

/// The Arrow type of a promoted document, or `None` when it is text anyway
/// (a string, `json`, or an object whose field names are not field names),
/// as in Avro. Every level is nullable (a field may be absent or null).
pub fn document_arrow_type(
    doc: &crate::doc_schema::DocSchema,
) -> Option<DataType> {
    match document_base(doc) {
        DataType::Utf8 => None,
        t => Some(t),
    }
}

fn document_base(doc: &crate::doc_schema::DocSchema) -> DataType {
    use crate::doc_schema::{DocKind, is_field_name};
    match &doc.kind {
        // A struct needs a field (Parquet): an empty object is text.
        DocKind::Object { fields }
            if !fields.is_empty()
                && fields.keys().all(|f| is_field_name(f)) =>
        {
            DataType::Struct(
                fields
                    .iter()
                    .map(|(f, fd)| {
                        Field::new(f, document_base(&fd.schema), true)
                    })
                    .collect(),
            )
        }
        DocKind::Array { items } => DataType::List(Arc::new(Field::new(
            "item",
            document_base(items),
            true,
        ))),
        DocKind::Boolean => DataType::Boolean,
        DocKind::Integer => DataType::Int64,
        DocKind::Number => DataType::Float64,
        DocKind::Object { .. } | DocKind::String | DocKind::Json => {
            DataType::Utf8
        }
    }
}

/// `schema` with the typed columns of `docs` appended (name order, before
/// then after): for each document whose column is a text column of the
/// schema and that has a typed form. The text columns are unchanged: they
/// keep every document's JSON text. `schema` itself when none applies.
pub fn with_typed_documents(
    schema: &Schema,
    docs: &[(String, Arc<crate::doc_schema::PromotedDoc>)],
) -> Schema {
    let mut fields: Vec<Field> =
        schema.fields().iter().map(|f| f.as_ref().clone()).collect();
    let before = fields.len();
    for (column, doc) in docs {
        let is_text = |image: &str| {
            schema
                .field_with_name(&format!("{image}_{column}"))
                .is_ok_and(|f| f.data_type() == &DataType::Utf8)
        };
        let Some(dt) = document_arrow_type(&doc.schema) else {
            continue;
        };
        if !(is_text("before") && is_text("after")) {
            continue;
        }
        let meta: std::collections::HashMap<String, String> = [
            (DOCUMENT_SCHEMA_KEY.to_string(), doc.schema.canonical()),
            (DOCUMENT_SEQUENCE_KEY.to_string(), doc.sequence.to_string()),
            (
                DOCUMENT_FINGERPRINT_KEY.to_string(),
                doc.fingerprint.clone(),
            ),
        ]
        .into_iter()
        .collect();
        for image in ["before", "after"] {
            fields.push(
                Field::new(typed_column(image, column), dt.clone(), true)
                    .with_metadata(meta.clone()),
            );
        }
    }
    if fields.len() == before {
        return schema.clone();
    }
    Schema::new_with_metadata(fields, schema.metadata().clone())
}

/// The suffix of the extension columns (`before_extensions`,
/// `after_extensions`).
pub const EXTENSIONS: &str = "extensions";

/// Per-field Arrow metadata used to retain source-side type info for
/// downstream consumers (e.g. recovery, schema evolution, debugging).
fn field_metadata(
    connector: Connector,
    col: &ColumnDesc,
) -> std::collections::HashMap<String, String> {
    let mut m = std::collections::HashMap::new();
    m.insert(
        "deltaforge.connector".to_string(),
        match connector {
            Connector::Mysql => "mysql".to_string(),
            Connector::Mariadb => "mariadb".to_string(),
            Connector::Postgres => "postgres".to_string(),
        },
    );
    m.insert(
        "deltaforge.source_type".to_string(),
        col.column_type.clone(),
    );
    if col.unsigned {
        m.insert("deltaforge.unsigned".to_string(), "true".to_string());
    }
    if col.is_array {
        m.insert("deltaforge.is_array".to_string(), "true".to_string());
    }
    m
}

/// Convenience: shared `Arc<Schema>` since multiple writers/readers will share
/// the same schema for the lifetime of a partition.
pub fn build_envelope_arrow_schema_arc(
    connector: Connector,
    columns: &[ColumnDesc],
    opts: &TypeConversionOpts,
) -> Result<Arc<Schema>, String> {
    build_envelope_arrow_schema(connector, columns, opts).map(Arc::new)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn col(
        name: &str,
        data_type: &str,
        column_type: &str,
        nullable: bool,
    ) -> ColumnDesc {
        ColumnDesc {
            name: name.to_string(),
            data_type: data_type.to_string(),
            column_type: column_type.to_string(),
            nullable,
            precision: None,
            scale: None,
            unsigned: false,
            is_array: false,
            element_type: None,
        }
    }

    #[test]
    fn envelope_meta_columns_present() {
        let schema = build_envelope_arrow_schema(
            Connector::Mysql,
            &[col("id", "bigint", "bigint", false)],
            &TypeConversionOpts::default(),
        )
        .unwrap();
        let names: Vec<&str> =
            schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert!(names.contains(&"op"));
        assert!(names.contains(&"op_ts"));
        assert!(names.contains(&"source_db"));
        assert!(names.contains(&"source_table"));
        assert!(names.contains(&"source_position"));
        assert!(names.contains(&"event_id"));
        assert!(names.contains(&"before_id"));
        assert!(names.contains(&"after_id"));
    }

    #[test]
    fn user_columns_emit_before_and_after() {
        let cols = vec![
            col("id", "bigint", "bigint", false),
            col("email", "varchar", "varchar(255)", true),
            col("created_at", "timestamp", "timestamp", false),
        ];
        let schema = build_envelope_arrow_schema(
            Connector::Mysql,
            &cols,
            &TypeConversionOpts::default(),
        )
        .unwrap();

        // 10 envelope meta + 2 * 3 user = 16
        assert_eq!(schema.fields().len(), 12 + 2 * cols.len());

        let before_id = schema.field_with_name("before_id").unwrap();
        let after_id = schema.field_with_name("after_id").unwrap();
        assert_eq!(before_id.data_type(), &DataType::Int64);
        assert_eq!(after_id.data_type(), &DataType::Int64);
        // before/after always nullable, even for non-nullable source columns.
        assert!(before_id.is_nullable());
        assert!(after_id.is_nullable());
    }

    #[test]
    fn decimal_columns_use_native_decimal128() {
        let mut c = col("price", "decimal", "decimal(12,2)", true);
        c.precision = Some(12);
        c.scale = Some(2);
        let schema = build_envelope_arrow_schema(
            Connector::Mysql,
            &[c],
            &TypeConversionOpts::default(),
        )
        .unwrap();
        let before = schema.field_with_name("before_price").unwrap();
        assert_eq!(before.data_type(), &DataType::Decimal128(12, 2));
        let after = schema.field_with_name("after_price").unwrap();
        assert_eq!(after.data_type(), &DataType::Decimal128(12, 2));
    }

    #[test]
    fn postgres_array_columns_become_list() {
        let mut c = col("tags", "_text", "_text", true);
        c.is_array = true;
        c.element_type = Some("text".to_string());
        let schema = build_envelope_arrow_schema(
            Connector::Postgres,
            &[c],
            &TypeConversionOpts::default(),
        )
        .unwrap();
        let f = schema.field_with_name("after_tags").unwrap();
        match f.data_type() {
            DataType::List(item) => {
                assert_eq!(item.data_type(), &DataType::Utf8);
            }
            other => panic!("expected List, got {other:?}"),
        }
    }

    #[test]
    fn metadata_records_source_type_and_connector() {
        let c = col("status", "enum", "enum('active','disabled')", false);
        let schema = build_envelope_arrow_schema(
            Connector::Mysql,
            &[c],
            &TypeConversionOpts::default(),
        )
        .unwrap();
        let before = schema.field_with_name("before_status").unwrap();
        let md = before.metadata();
        assert_eq!(
            md.get("deltaforge.connector").map(String::as_str),
            Some("mysql")
        );
        assert_eq!(
            md.get("deltaforge.source_type").map(String::as_str),
            Some("enum('active','disabled')")
        );
    }

    #[test]
    fn empty_table_only_emits_meta_and_extension_columns() {
        let schema = build_envelope_arrow_schema(
            Connector::Postgres,
            &[],
            &TypeConversionOpts::default(),
        )
        .unwrap();
        // 10 envelope meta columns + before/after extensions.
        assert_eq!(schema.fields().len(), 12);
    }

    #[test]
    fn extension_columns_are_stable_and_a_colliding_column_is_refused() {
        let schema = build_envelope_arrow_schema(
            Connector::Mysql,
            &[col("id", "bigint", "bigint", false)],
            &TypeConversionOpts::default(),
        )
        .unwrap();
        for f in ["before_extensions", "after_extensions"] {
            assert_eq!(
                schema.field_with_name(f).unwrap().data_type(),
                &DataType::Utf8
            );
        }
        assert!(
            build_envelope_arrow_schema(
                Connector::Mysql,
                &[col("extensions", "json", "json", true)],
                &TypeConversionOpts::default(),
            )
            .is_err()
        );
    }

    fn promoted(v: serde_json::Value) -> Arc<crate::doc_schema::PromotedDoc> {
        let schema: crate::doc_schema::DocSchema =
            serde_json::from_value(v).unwrap();
        Arc::new(crate::doc_schema::PromotedDoc {
            sequence: 3,
            fingerprint: schema.fingerprint(),
            schema,
        })
    }

    /// The typed form follows Avro's: text kinds (string, json, objects
    /// whose names are not field names, empty objects) have none; every
    /// level is nullable.
    #[test]
    fn document_types_map_to_arrow() {
        use serde_json::json;
        let t = |v| document_arrow_type(&promoted(v).schema);
        assert_eq!(t(json!({"type": "string"})), None);
        assert_eq!(t(json!({"type": "json"})), None);
        assert_eq!(t(json!({"type": "object", "fields": {}})), None);
        assert_eq!(
            t(
                json!({"type": "object", "fields": {"a-b": {"type": "integer"}}})
            ),
            None
        );
        assert_eq!(t(json!({"type": "integer"})), Some(DataType::Int64));
        assert_eq!(t(json!({"type": "number"})), Some(DataType::Float64));
        assert_eq!(t(json!({"type": "boolean"})), Some(DataType::Boolean));
        let nested = t(json!({"type": "object", "fields": {
            "a": {"type": "array", "items": {"type": "object", "fields": {"b": {"type": "json"}}}},
            "c": {"type": "object", "fields": {"d e": {"type": "integer"}}}
        }}))
        .unwrap();
        let DataType::Struct(fields) = nested else {
            panic!()
        };
        assert_eq!(fields.len(), 2);
        assert!(fields.iter().all(|f| f.is_nullable()));
        assert_eq!(
            fields[1].data_type(),
            &DataType::Utf8,
            "non-name object is text"
        );
    }

    /// Typed columns are added for text columns only, in name order, with
    /// the document's metadata; generated names never meet a user or
    /// envelope column, whatever the column names.
    #[test]
    fn typed_columns_are_added_without_collisions() {
        use serde_json::json;
        let names = [
            "a",
            "a_b",
            "b",
            "typed_after_a",
            "after_a",
            "extensions_x",
            "op",
            "x",
        ];
        let mut cols: Vec<ColumnDesc> =
            names.iter().map(|n| col(n, "json", "json", true)).collect();
        cols.push(col("n", "bigint", "bigint", true));
        let base = build_envelope_arrow_schema(
            Connector::Mysql,
            &cols,
            &TypeConversionOpts::default(),
        )
        .unwrap();
        let doc = promoted(
            json!({"type": "object", "fields": {"k": {"type": "integer"}}}),
        );
        let mut docs: Vec<(String, Arc<crate::doc_schema::PromotedDoc>)> =
            names
                .iter()
                .map(|n| (n.to_string(), Arc::clone(&doc)))
                .collect();
        docs.push(("n".into(), Arc::clone(&doc)));
        docs.push(("missing".into(), Arc::clone(&doc)));
        docs.push(("text".into(), promoted(json!({"type": "json"}))));
        let typed = with_typed_documents(&base, &docs);
        let all: Vec<&str> =
            typed.fields().iter().map(|f| f.name().as_str()).collect();
        let unique: std::collections::BTreeSet<&str> =
            all.iter().copied().collect();
        assert_eq!(unique.len(), all.len(), "{all:?}");
        let added = &all[base.fields().len()..];
        assert_eq!(added.len(), 2 * names.len(), "{added:?}");
        assert!(
            !added
                .iter()
                .any(|n| n.ends_with("_n") || n.contains("missing"))
        );
        let f = typed.field_with_name("typed_after_a_b").unwrap();
        assert_eq!(f.metadata()[DOCUMENT_SEQUENCE_KEY], "3");
        assert_eq!(f.metadata()[DOCUMENT_FINGERPRINT_KEY], doc.fingerprint);
        // Nothing applies: the same schema.
        assert_eq!(with_typed_documents(&base, &[]), base);
    }
}
