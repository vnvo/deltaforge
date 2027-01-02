//! CDC envelope Avro schema construction.
//!
//! Defines the exact Avro record structure for DeltaForge CDC events:
//!
//! ```text
//! Envelope (top-level)
//! ├── before: ["null", Value]       ← row record from DDL
//! ├── after:  ["null", Value]       ← same record type, reused by name
//! ├── source: Source                ← common metadata
//! │   └── position: ["null", <ConnectorPosition>]
//! ├── op: string
//! ├── ts_ms: long
//! ├── event_id: ["null", string]
//! ├── schema_version: ["null", string]
//! └── transaction: ["null", Transaction]
//! ```
//!
//! The `Value` record is supplied externally (from DDL type conversion or
//! JSON inference). Everything else is a fixed DeltaForge-defined shape.

use apache_avro::Schema as AvroSchema;
use serde_json::json;

use super::EncodingError;

// =============================================================================
// Connector position schemas
// =============================================================================

/// MySQL binlog position schema JSON.
fn mysql_position_schema() -> serde_json::Value {
    json!({
        "type": "record",
        "name": "Position",
        "namespace": "deltaforge.cdc.mysql",
        "doc": "MySQL binlog position.",
        "fields": [
            // A MySQL server_id is unsigned 32-bit: wider than an Avro int.
            {"name": "server_id", "type": ["null", "long"], "default": null},
            {"name": "file", "type": ["null", "string"], "default": null},
            {"name": "pos", "type": ["null", "long"], "default": null},
            {"name": "gtid", "type": ["null", "string"], "default": null},
            {"name": "row", "type": ["null", "int"], "default": null}
        ]
    })
}

/// MariaDB binlog position schema JSON (`gtid` is `domain-server-seq`).
fn mariadb_position_schema() -> serde_json::Value {
    json!({
        "type": "record",
        "name": "Position",
        "namespace": "deltaforge.cdc.mariadb",
        "doc": "MariaDB binlog position.",
        "fields": [
            {"name": "server_id", "type": ["null", "long"], "default": null},
            {"name": "file", "type": ["null", "string"], "default": null},
            {"name": "pos", "type": ["null", "long"], "default": null},
            {"name": "gtid", "type": ["null", "string"], "default": null},
            {"name": "row", "type": ["null", "int"], "default": null}
        ]
    })
}

/// PostgreSQL WAL position schema JSON.
fn postgres_position_schema() -> serde_json::Value {
    json!({
        "type": "record",
        "name": "Position",
        "namespace": "deltaforge.cdc.postgres",
        "doc": "PostgreSQL WAL position.",
        "fields": [
            {"name": "lsn", "type": ["null", "string"], "default": null},
            {"name": "tx_id", "type": ["null", "long"], "default": null},
            {"name": "xmin", "type": ["null", "long"], "default": null}
        ]
    })
}

/// Get the position schema for a connector type.
fn position_schema_for(connector: &str) -> serde_json::Value {
    match connector {
        "mysql" => mysql_position_schema(),
        "mariadb" => mariadb_position_schema(),
        "postgresql" | "postgres" => postgres_position_schema(),
        _ => {
            // Generic fallback: just a sequence string
            json!({
                "type": "record",
                "name": "Position",
                "namespace": "deltaforge.cdc.generic",
                "doc": "Generic source position.",
                "fields": [
                    {"name": "sequence", "type": ["null", "string"], "default": null}
                ]
            })
        }
    }
}

/// The `source.position` value of an event of `connector`: the fields of
/// [`position_schema_for`] by their schema names, from the event's source
/// position. The JSON rendering flattens the position into `source` (and
/// names PostgreSQL's transaction id `txId`); the Avro `Source` record holds
/// it as its own record.
pub(crate) fn position_value(
    connector: &str,
    p: &crate::SourcePosition,
) -> serde_json::Value {
    match connector {
        "mysql" | "mariadb" => json!({
            "server_id": p.server_id,
            "file": p.file,
            "pos": p.pos,
            "gtid": p.gtid,
            "row": p.row,
        }),
        "postgresql" | "postgres" => json!({
            "lsn": p.lsn,
            "tx_id": p.tx_id,
            "xmin": p.xmin,
        }),
        _ => json!({ "sequence": p.sequence }),
    }
}

// =============================================================================
// Source metadata schema
// =============================================================================

/// Build the Source metadata record schema for a given connector.
fn source_schema(connector: &str) -> serde_json::Value {
    json!({
        "type": "record",
        "name": "Source",
        "namespace": "deltaforge.cdc",
        "doc": "CDC source metadata.",
        "fields": [
            {"name": "version", "type": "string"},
            {"name": "connector", "type": "string"},
            {"name": "name", "type": "string"},
            {"name": "ts_ms", "type": "long"},
            {"name": "db", "type": "string"},
            {"name": "schema", "type": ["null", "string"], "default": null},
            {"name": "table", "type": "string"},
            {"name": "snapshot", "type": ["null", "string"], "default": null},
            {"name": "position", "type": ["null", position_schema_for(connector)], "default": null}
        ]
    })
}

// =============================================================================
// Transaction schema
// =============================================================================

fn transaction_schema() -> serde_json::Value {
    json!({
        "type": "record",
        "name": "Transaction",
        "namespace": "deltaforge.cdc",
        "doc": "Transaction metadata.",
        "fields": [
            {"name": "id", "type": "string"},
            {"name": "total_order", "type": ["null", "long"], "default": null},
            {"name": "data_collection_order", "type": ["null", "long"], "default": null}
        ]
    })
}

// =============================================================================
// Full CDC envelope schema
// =============================================================================

/// Build the complete CDC envelope Avro schema.
///
/// # Arguments
///
/// * `connector` - Source connector type ("mysql", "postgresql", etc.)
/// * `db` - Database name
/// * `table` - Table name
/// * `value_schema` - The row `Value` record as a JSON schema object.
///   This is either derived from source DDL (Path A) or inferred from
///   JSON (Path C fallback). It must be a record type with namespace
///   `deltaforge.{connector}.{db}.{table}` and name `Value`.
///
/// # Returns
///
/// A parsed `AvroSchema` for the full CDC envelope, or an error if the
/// schema JSON is invalid.
pub fn build_envelope_schema(
    connector: &str,
    db: &str,
    table: &str,
    value_schema: serde_json::Value,
) -> Result<(String, AvroSchema), EncodingError> {
    let envelope_ns = format!("deltaforge.cdc.{connector}.{db}.{table}");

    // Build separate Value records for before and after to avoid Ref nodes.
    // Ref nodes are hard to handle during JSON→Avro conversion because
    // they don't carry the full record schema. Inlining both copies means
    // the parser sees two independent records (with different namespaces
    // to avoid name collision).
    // Named types inside them (BIT `fixed`, ENUM `enum`) take the record's
    // namespace: one namespace per copy, so each is defined once (a
    // registry refuses a redefined name).
    let value_ns = value_schema["namespace"]
        .as_str()
        .map(str::to_string)
        .unwrap_or_else(|| envelope_ns.clone());
    let mut before_value = value_schema.clone();
    before_value["name"] = json!("BeforeValue");
    before_value["namespace"] = json!(format!("{value_ns}.before"));

    let mut after_value = value_schema;
    after_value["name"] = json!("AfterValue");
    after_value["namespace"] = json!(format!("{value_ns}.after"));

    let envelope_json = json!({
        "type": "record",
        "name": "Envelope",
        "namespace": envelope_ns,
        "doc": format!("CDC envelope for {connector}.{db}.{table}. Schema source: DDL (authoritative)."),
        "fields": [
            {
                "name": "before",
                "type": ["null", before_value],
                "default": null
            },
            {
                "name": "after",
                "type": ["null", after_value],
                "default": null
            },
            // Processor-added document extensions of each row image, as
            // canonical JSON text by name: a stable slot of every row
            // schema, so added fields never register a new schema.
            {
                "name": "before_extensions",
                "type": ["null", {"type": "map", "values": "string"}],
                "default": null
            },
            {
                "name": "after_extensions",
                "type": ["null", {"type": "map", "values": "string"}],
                "default": null
            },
            {
                "name": "source",
                "type": source_schema(connector)
            },
            {
                "name": "op",
                "type": "string"
            },
            {
                "name": "ts_ms",
                "type": "long"
            },
            {
                "name": "event_id",
                "type": ["null", "string"],
                "default": null
            },
            {
                "name": "schema_version",
                "type": ["null", "string"],
                "default": null
            },
            {
                "name": "transaction",
                "type": ["null", transaction_schema()],
                "default": null
            }
        ]
    });

    let schema_str = serde_json::to_string(&envelope_json).map_err(|e| {
        EncodingError::Avro(format!("failed to serialize envelope schema: {e}"))
    })?;

    let schema = AvroSchema::parse_str(&schema_str).map_err(|e| {
        EncodingError::Avro(format!(
            "invalid envelope schema for {connector}.{db}.{table}: {e}"
        ))
    })?;

    Ok((schema_str, schema))
}

/// The native envelope schema `native` (from [`build_envelope_schema`],
/// possibly with typed JSON columns) in the shape of the sink's envelope:
/// Debezium's `{"schema": null, "payload": <native>}`, or the CloudEvents
/// attributes with `data` holding the row images (and their extension
/// slots), `op`, `type_mapping` and `unchanged_columns`. The record is
/// named after the shape, so its subject under a record-name strategy is
/// its own.
pub fn shaped_envelope(
    native: &str,
    shape: super::avro::EnvelopeShape,
) -> Result<String, EncodingError> {
    use super::avro::EnvelopeShape;
    let v: serde_json::Value = serde_json::from_str(native)
        .map_err(|e| EncodingError::Avro(format!("envelope schema: {e}")))?;
    let ns = v["namespace"].clone();
    let field = |name: &str| -> Result<serde_json::Value, EncodingError> {
        v["fields"]
            .as_array()
            .and_then(|f| f.iter().find(|f| f["name"] == name))
            .cloned()
            .ok_or_else(|| {
                EncodingError::Avro(format!("envelope schema has no {name}"))
            })
    };
    let shaped = match shape {
        EnvelopeShape::Native => return Ok(native.to_string()),
        EnvelopeShape::Debezium => json!({
            "type": "record",
            "name": "DebeziumEnvelope",
            "namespace": ns,
            "fields": [
                {"name": "schema", "type": "null", "default": null},
                {"name": "payload", "type": v}
            ]
        }),
        EnvelopeShape::CloudEvents => {
            let string = |name: &str| json!({"name": name, "type": "string"});
            let data = json!({
                "type": "record",
                "name": "Data",
                "namespace": ns,
                "fields": [
                    field("before")?,
                    field("after")?,
                    field("before_extensions")?,
                    field("after_extensions")?,
                    string("op"),
                    string("type_mapping"),
                    {"name": "unchanged_columns",
                     "type": {"type": "array", "items": "string"},
                     "default": []}
                ]
            });
            json!({
                "type": "record",
                "name": "CloudEvent",
                "namespace": ns,
                "fields": [
                    string("specversion"),
                    string("id"),
                    string("source"),
                    string("type"),
                    string("time"),
                    string("datacontenttype"),
                    {"name": "subject", "type": ["null", "string"], "default": null},
                    {"name": "data", "type": data}
                ]
            })
        }
    };
    serde_json::to_string(&shaped)
        .map_err(|e| EncodingError::Avro(format!("envelope schema: {e}")))
}

/// Version of the DDL event record (the `-v2` in its subject). Bump it, and
/// the subject suffix with it, whenever the record changes incompatibly.
pub const DDL_MAPPING_VERSION: u32 = 2;

/// The record schema of a DDL event: its source metadata, operation,
/// timestamp, event ID and transaction, the record's mapping version, and
/// the complete DDL payload.
///
/// The payload record covers MySQL format-2 payloads (`ddl_format`, `scope`,
/// ordered `objects`, `database`, `session_database`, and either `sql` or
/// the redacted `operation` / `redacted` / `note`) and PostgreSQL TRUNCATE
/// payloads (`sql`, `cascade`, `restart_identity`), with the payload's own
/// field names. A null and an empty string stay distinct. The payload and
/// its objects are strict (`deltaforge.strict`): a key the record does not
/// define fails the conversion, never dropped.
pub fn build_ddl_schema(
    connector: &str,
) -> Result<(String, AvroSchema), EncodingError> {
    let nullable = |name: &str, ty: serde_json::Value| json!({"name": name, "type": ["null", ty], "default": null});
    let object = json!({
        "type": "record",
        "name": "DdlObject",
        "namespace": "deltaforge.ddl",
        "deltaforge.strict": true,
        "fields": [
            {"name": "kind", "type": "string"},
            {"name": "database", "type": "string"},
            {"name": "name", "type": "string"}
        ]
    });
    let payload = json!({
        "type": "record",
        "name": "DdlPayload",
        "namespace": "deltaforge.ddl",
        "deltaforge.strict": true,
        "fields": [
            nullable("ddl_format", json!("long")),
            nullable("scope", json!("string")),
            nullable("objects", json!({"type": "array", "items": object})),
            nullable("database", json!("string")),
            nullable("session_database", json!("string")),
            nullable("sql", json!("string")),
            nullable("operation", json!("string")),
            nullable("redacted", json!("boolean")),
            nullable("note", json!("string")),
            nullable("cascade", json!("boolean")),
            nullable("restart_identity", json!("boolean"))
        ]
    });
    let record = json!({
        "type": "record",
        "name": "DdlEvent",
        "namespace": "deltaforge.ddl",
        "doc": format!("DeltaForge DDL event ({connector}), mapping version {DDL_MAPPING_VERSION}."),
        "fields": [
            {"name": "mapping_version", "type": "int"},
            {"name": "ddl", "type": payload},
            {"name": "source", "type": source_schema(connector)},
            {"name": "op", "type": "string"},
            {"name": "ts_ms", "type": "long"},
            nullable("event_id", json!("string")),
            nullable("tenant_id", json!("string")),
            nullable("transaction", transaction_schema())
        ]
    });
    let schema_str = serde_json::to_string(&record).map_err(|e| {
        EncodingError::Avro(format!("failed to serialize DDL schema: {e}"))
    })?;
    let schema = AvroSchema::parse_str(&schema_str).map_err(|e| {
        EncodingError::Avro(format!("invalid DDL schema for {connector}: {e}"))
    })?;
    Ok((schema_str, schema))
}

/// Build a simple `Value` record schema from field definitions.
///
/// This is the Path C fallback — used when no source DDL is available.
/// Path A (DDL-derived) builds the Value record directly from column types.
///
/// # Arguments
///
/// * `connector` - Source connector type
/// * `db` - Database name
/// * `table` - Table name
/// * `fields` - Avro field definitions as JSON array elements
pub fn build_value_schema(
    connector: &str,
    db: &str,
    table: &str,
    fields: Vec<serde_json::Value>,
) -> serde_json::Value {
    json!({
        "type": "record",
        "name": "Value",
        "namespace": format!("deltaforge.{connector}.{db}.{table}"),
        "fields": fields
    })
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    /// Every named type (record, fixed, enum) of `v` by full name, as a
    /// registry resolves names: an unqualified name takes the enclosing
    /// namespace.
    fn named_types(v: &serde_json::Value, ns: &str, out: &mut Vec<String>) {
        match v {
            serde_json::Value::Object(o) => {
                let mut ns = ns.to_string();
                if let (Some(t), Some(name)) = (
                    o.get("type").and_then(|t| t.as_str()),
                    o.get("name").and_then(|n| n.as_str()),
                ) && matches!(t, "record" | "fixed" | "enum")
                {
                    if let Some(n) = o.get("namespace").and_then(|n| n.as_str())
                    {
                        ns = n.to_string();
                    }
                    out.push(if name.contains('.') {
                        name.to_string()
                    } else {
                        format!("{ns}.{name}")
                    });
                }
                for x in o.values() {
                    named_types(x, &ns, out);
                }
            }
            serde_json::Value::Array(a) => {
                for x in a {
                    named_types(x, ns, out);
                }
            }
            _ => {}
        }
    }

    /// Both row images hold the same columns; a named column type (BIT's
    /// `fixed`, an ENUM's `enum`) is still defined once per full name, as a
    /// schema registry requires ("can't redefine").
    #[test]
    fn named_column_types_are_defined_once() {
        let value = build_value_schema(
            "mysql",
            "db",
            "t",
            vec![
                json!({"name": "b8", "type": ["null", {"type": "fixed", "name": "b8_bits", "size": 1}], "default": null}),
                json!({"name": "e", "type": ["null", {"type": "enum", "name": "e_enum", "symbols": ["a", "b"]}], "default": null}),
            ],
        );
        let (text, _) =
            build_envelope_schema("mysql", "db", "t", value).unwrap();
        let mut names = Vec::new();
        named_types(&serde_json::from_str(&text).unwrap(), "", &mut names);
        let mut sorted = names.clone();
        sorted.sort();
        sorted.dedup();
        assert_eq!(sorted.len(), names.len(), "{names:?}");
        assert!(
            names.iter().any(|n| n.ends_with(".before.b8_bits")),
            "{names:?}"
        );
        assert!(
            names.iter().any(|n| n.ends_with(".after.b8_bits")),
            "{names:?}"
        );
    }

    #[test]
    fn build_mysql_envelope_schema_parses() {
        let value = build_value_schema(
            "mysql",
            "shop",
            "orders",
            vec![
                json!({"name": "id", "type": "long"}),
                json!({"name": "name", "type": ["null", "string"], "default": null}),
                json!({"name": "total", "type": {"type": "bytes", "logicalType": "decimal", "precision": 10, "scale": 2}}),
            ],
        );

        let (schema_str, schema) =
            build_envelope_schema("mysql", "shop", "orders", value)
                .expect("should build valid schema");

        // Should parse as a Record
        assert!(
            matches!(schema, AvroSchema::Record(_)),
            "envelope should be a Record"
        );

        // Schema string should be valid JSON
        let _: serde_json::Value =
            serde_json::from_str(&schema_str).expect("should be valid JSON");
    }

    #[test]
    fn build_postgres_envelope_schema_parses() {
        let value = build_value_schema(
            "postgresql",
            "mydb",
            "users",
            vec![
                json!({"name": "id", "type": "int"}),
                json!({"name": "email", "type": ["null", "string"], "default": null}),
            ],
        );

        let (_schema_str, schema) =
            build_envelope_schema("postgresql", "mydb", "users", value)
                .expect("should build valid schema");

        assert!(matches!(schema, AvroSchema::Record(_)));
    }

    #[test]
    fn envelope_has_expected_fields() {
        let value = build_value_schema(
            "mysql",
            "test",
            "t1",
            vec![json!({"name": "id", "type": "long"})],
        );

        let (schema_str, _schema) =
            build_envelope_schema("mysql", "test", "t1", value).unwrap();

        let parsed: serde_json::Value =
            serde_json::from_str(&schema_str).unwrap();
        let fields = parsed["fields"].as_array().unwrap();
        let field_names: Vec<&str> =
            fields.iter().map(|f| f["name"].as_str().unwrap()).collect();

        assert_eq!(
            field_names,
            vec![
                "before",
                "after",
                "before_extensions",
                "after_extensions",
                "source",
                "op",
                "ts_ms",
                "event_id",
                "schema_version",
                "transaction"
            ]
        );
    }

    #[test]
    fn source_has_nested_position() {
        let value = build_value_schema(
            "mysql",
            "test",
            "t1",
            vec![json!({"name": "id", "type": "long"})],
        );

        let (schema_str, _) =
            build_envelope_schema("mysql", "test", "t1", value).unwrap();

        let parsed: serde_json::Value =
            serde_json::from_str(&schema_str).unwrap();

        // Find the source field
        let source_field = parsed["fields"]
            .as_array()
            .unwrap()
            .iter()
            .find(|f| f["name"] == "source")
            .unwrap();

        // Source should be a record with a position field
        let source_fields = source_field["type"]["fields"].as_array().unwrap();
        let field_names: Vec<&str> = source_fields
            .iter()
            .map(|f| f["name"].as_str().unwrap())
            .collect();

        assert!(
            field_names.contains(&"position"),
            "source should have position field"
        );
        assert!(
            field_names.contains(&"connector"),
            "source should have connector field"
        );
        assert!(field_names.contains(&"db"), "source should have db field");
    }

    #[test]
    fn mysql_position_has_binlog_fields() {
        let pos = mysql_position_schema();
        let fields = pos["fields"].as_array().unwrap();
        let names: Vec<&str> =
            fields.iter().map(|f| f["name"].as_str().unwrap()).collect();

        assert!(names.contains(&"file"));
        assert!(names.contains(&"pos"));
        assert!(names.contains(&"gtid"));
        assert!(names.contains(&"server_id"));
    }

    #[test]
    fn postgres_position_has_wal_fields() {
        let pos = postgres_position_schema();
        let fields = pos["fields"].as_array().unwrap();
        let names: Vec<&str> =
            fields.iter().map(|f| f["name"].as_str().unwrap()).collect();

        assert!(names.contains(&"lsn"));
        assert!(names.contains(&"tx_id"));
    }

    #[test]
    fn before_and_after_have_separate_value_records() {
        let value = build_value_schema(
            "mysql",
            "shop",
            "items",
            vec![json!({"name": "id", "type": "long"})],
        );

        let (schema_str, _) =
            build_envelope_schema("mysql", "shop", "items", value).unwrap();
        let parsed: serde_json::Value =
            serde_json::from_str(&schema_str).unwrap();
        let fields = parsed["fields"].as_array().unwrap();

        // `before` should inline the BeforeValue record
        let before_type = &fields[0]["type"];
        assert_eq!(before_type[0], "null");
        assert_eq!(before_type[1]["name"], "BeforeValue");

        // `after` should inline the AfterValue record (no Ref)
        let after_type = &fields[1]["type"];
        assert_eq!(after_type[0], "null");
        assert_eq!(after_type[1]["name"], "AfterValue");
        assert!(
            after_type[1]["fields"].is_array(),
            "after should reference Value by name: {:?}",
            after_type[1]
        );
    }

    #[test]
    fn envelope_namespace_includes_connector_and_table() {
        let value = build_value_schema(
            "mysql",
            "shop",
            "orders",
            vec![json!({"name": "id", "type": "long"})],
        );

        let (schema_str, _) =
            build_envelope_schema("mysql", "shop", "orders", value).unwrap();
        let parsed: serde_json::Value =
            serde_json::from_str(&schema_str).unwrap();

        assert_eq!(
            parsed["namespace"].as_str().unwrap(),
            "deltaforge.cdc.mysql.shop.orders"
        );
        assert_eq!(parsed["name"].as_str().unwrap(), "Envelope");
    }

    #[test]
    fn unknown_connector_uses_generic_position() {
        let value = build_value_schema(
            "unknown_db",
            "test",
            "col",
            vec![json!({"name": "id", "type": "string"})],
        );

        // Should not fail — uses generic position
        let result = build_envelope_schema("unknown_db", "test", "col", value);
        assert!(result.is_ok());
    }
}
