# Envelopes and Encodings

DeltaForge supports configurable **envelope formats** and **wire encodings** for sink output. This allows you to match the output format expected by your downstream consumers without forcing code changes on them.

## Overview

Every CDC event flows through two stages before being written to a sink:

```
Event -> Envelope (structure) -> Encoding (bytes) -> Sink
```

- **Envelope**: Controls the JSON structure of the output (what fields exist, how they're nested)
- **Encoding**: Controls the wire format (JSON bytes, Avro or Protobuf binary with Schema Registry)

## Envelope Formats

### Native (default)

The native envelope serializes events directly with minimal overhead. This is DeltaForge's own format, optimized for efficiency and practical use cases.

>[!NOTE] 
> The native envelope format may evolve over time as we adapt to user needs and optimize for the lowest possible overhead. If you need a stable, standardized format, consider using `debezium` or `cloudevents` envelopes which follow their respective established specifications.

```yaml
sinks:
  - type: kafka
    config:
      id: events-kafka
      brokers: localhost:9092
      topic: events
      envelope:
        type: native
```

**Output:**

```json
{
  "before": null,
  "after": {"id": 1, "name": "Alice", "email": "alice@example.com"},
  "source": {
    "version": "0.1.0",
    "connector": "mysql",
    "name": "orders-db",
    "ts_ms": 1700000000000,
    "db": "shop",
    "table": "customers",
    "server_id": 1,
    "file": "mysql-bin.000003",
    "pos": 12345
  },
  "op": "c",
  "ts_ms": 1700000000000
}
```

**Debezium consumers with `schemas.enable=false`:** this is the shape they read. Kafka Connect's `JsonConverter` with `schemas.enable=false` emits the change object itself (`before`, `after`, `source`, `op`, `ts_ms`), with no `schema`/`payload` wrapper, so use the native envelope (not `debezium`) for these consumers. Check two differences:

- The `source` block carries DeltaForge's fields, not every field a Debezium connector writes there.
- Message keys. On the Kafka, SQS, SNS, Kinesis and Pub/Sub sinks, the default key is the table and the row's primary key values as text: `db.table|v1|v2`. In the table and each value, `\` and `|` are escaped with `\`; a string value that reads as JSON (`"7"`, `true`, `null`) is written as its JSON text (`"7"` with its quotes), so different keys never get the same text. Each value comes from the after image, else the before image, so the insert, the updates and the delete of a row get the same key. A table without a primary key, a DDL event, a TRUNCATE and an event built by a processor use the table name. An update that changes the primary key values moves the row to a new key. A key template such as `key: "${after.id}"` has no value for a delete (`after: null`): Kafka then sends an empty key, and SQS, SNS, Kinesis and Pub/Sub use the default key. Either way the delete gets a key different from the row's earlier events; use the default key when deletes must keep the row's key.

**When to use:**
- Maximum performance with lowest overhead
- Consumers of Debezium output with `schemas.enable=false`
- Custom consumers that parse the payload directly
- When format stability is less important than efficiency
- Internal systems where you control both producer and consumer

### Debezium

The Debezium envelope wraps the event in a `{"schema": null, "payload": ...}` structure, with the payload following the [Debezium event format specification](https://debezium.io/documentation/reference/stable/connectors/mysql.html#mysql-events).

This is **not** the output of `JsonConverter` with `schemas.enable=false`: that emits the payload object unwrapped, which is the [native envelope](#native-default)'s shape. Structurally, the wrapper matches schemas-enabled Connect output (`schemas.enable=true`), except that `schema` is always `null` rather than the full schema, so consumers that need the per-message schema cannot use it.
```yaml
sinks:
  - type: kafka
    config:
      id: events-kafka
      brokers: localhost:9092
      topic: events
      envelope:
        type: debezium
```

**Output:**
```json
{
  "schema": null,
  "payload": {
    "before": null,
    "after": {"id": 1, "name": "Alice", "email": "alice@example.com"},
    "source": {
      "version": "0.1.0",
      "connector": "mysql",
      "name": "orders-db",
      "ts_ms": 1700000000000,
      "db": "shop",
      "table": "customers"
    },
    "op": "c",
    "ts_ms": 1700000000000
  }
}
```

**When to use:**
- Tools that specifically parse the `payload` wrapper and accept `schema: null`
- When you need a stable, documented format (the native envelope may evolve)

> **Note:** When using Avro encoding with Schema Registry, schema handling is at the encoding layer — schema IDs are embedded in the [Confluent wire format](https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html#wire-format).

### CloudEvents

The CloudEvents envelope restructures events to the [CloudEvents 1.0 specification](https://cloudevents.io/), a CNCF project that defines a vendor-neutral format for event data. This format strictly follows the CloudEvents spec and is guaranteed to remain compliant.

```yaml
sinks:
  - type: kafka
    config:
      id: events-kafka
      brokers: localhost:9092
      topic: events
      envelope:
        type: cloudevents
        type_prefix: "com.example.cdc"
```

**Output:**

```json
{
  "specversion": "1.0",
  "id": "550e8400-e29b-41d4-a716-446655440000",
  "source": "deltaforge/orders-db/shop.customers",
  "type": "com.example.cdc.created",
  "time": "2024-01-15T10:30:00.000Z",
  "datacontenttype": "application/json",
  "subject": "shop.customers",
  "data": {
    "before": null,
    "after": {"id": 1, "name": "Alice", "email": "alice@example.com"},
    "op": "c"
  }
}
```

The `type` field is constructed from your `type_prefix` plus the operation:
- `com.example.cdc.created` (INSERT)
- `com.example.cdc.updated` (UPDATE)
- `com.example.cdc.deleted` (DELETE)
- `com.example.cdc.snapshot` (READ/snapshot)
- `com.example.cdc.truncated` (TRUNCATE)

**When to use:**
- AWS EventBridge, Azure Event Grid, or other CloudEvents-native platforms
- Serverless architectures (Lambda, Cloud Functions)
- Event-driven microservices using CloudEvents SDKs
- Standardized event routing based on `type` field
- When you need a vendor-neutral, CNCF-backed standard format

## Wire Encodings

### JSON (default)

Standard UTF-8 JSON encoding. Human-readable and widely supported.

```yaml
sinks:
  - type: kafka
    config:
      id: events-kafka
      brokers: localhost:9092
      topic: events
      encoding: json
```

**Content-Type:** `application/json`

**When to use:**
- Development and debugging
- Consumers that expect JSON
- When human readability matters
- Most use cases (good default)

### Avro (with Schema Registry)

Avro encoding produces compact binary payloads using the [Confluent wire format](https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html#wire-format):

```
[0x00][4-byte schema ID (big-endian)][Avro binary payload]
```

This format is natively understood by Kafka Connect, ksqlDB, Apache Flink, and any Confluent-compatible consumer.

```yaml
sinks:
  - type: kafka
    config:
      id: events-kafka
      brokers: localhost:9092
      topic: events
      encoding:
        type: avro
        schema_registry_url: "http://schema-registry:8081"
        subject_strategy: topic_name   # default
```

**Content-Type:** `application/avro`

#### Configuration

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `schema_registry_url` | string | — | Confluent-compatible Schema Registry URL |
| `subject_strategy` | string | `topic_name` | Subject naming strategy (see below) |
| `username` | string | — | Basic auth username for Schema Registry |
| `password` | string | — | Basic auth password for Schema Registry |
| `schema_registry_tls` | map | none | TLS settings of the Schema Registry connection: `ca_file`, `cert_file`, `key_file`, `insecure_skip_verify`. The URL scheme selects TLS. A TLS failure stops the sink. See [TLS](configuration.md#tls). |
| `unsigned_bigint_mode` | string | `string` | How to map MySQL `BIGINT UNSIGNED` (`string` or `long`) |
| `enum_mode` | string | `string` | How to map ENUM types (`string` or `enum`) |
| `naive_timestamp_mode` | string | `string` | How to map naive timestamps (`string` or `timestamp`) |
| `schema_cache_bytes` | integer | 1/6 of the memory limit | Byte bound of the sink's Avro schema cache: each table schema in use is prepared once and kept. A DDL-derived table schema is kept compiled, about 6 KB for a 12-column table; an inferred schema keeps its parsed form and an encoder, about 300 KB for 12 columns (about 90 bytes per byte of schema JSON). 16 MiB to 64 GiB. Absent: a sixth of the process's cgroup memory limit, 64 MiB to 4 GiB (1 GiB without a limit), applied to each Avro sink. Past the bound the schemas used least recently are evicted and prepared again on their next event, without registering again while their ID stays cached (an ID cache takes 1/4 of the bound; the pipeline's cache of built schema JSON takes 1/8 of the first Avro sink's bound besides). Exported as `deltaforge_avro_schema_cache_bytes`, `deltaforge_avro_schema_cache_limit_bytes` and `deltaforge_avro_schema_cache_evictions_total` (`pipeline`, `sink` labels); evictions log a warning at most every 5 minutes. |

**First registration.** A table's first event (or the first under a new schema version) registers its schema with the Schema Registry. Before a batch is encoded, every Avro sink resolves the schemas the batch needs and has not cached, several at a time: tables with their own subjects (`record_name`, `topic_record_name`) register concurrently; tables sharing a subject (`topic_name`) register one after another, in event order, since registration order decides a subject's versions and compatibility checks. The batch is then encoded in order as before: the same bytes, and a registration that failed fails its event exactly as without this step. Requests in flight to one registry are capped per process, across every Avro sink of every pipeline, by `--max-avro-registry-requests` (default 16, 1 to 64); a request waits for its turn inside DeltaForge before it is sent, so its 10 s timeout runs from the send. Measured on one host with a local single-node registry: about 470 first registrations per second one at a time, about 1,170 from 4 at once (the registry's own limit). Against a registry 5 ms away, 16 at once reach about 2,000 per second; 20 ms away, about 750. Several DeltaForge processes sharing a registry add their requests: a registry that completes about 1,170 per second keeps each waiting request under its timeout while about `processes x 16 / 1,170` stays below 10 seconds.

#### Subject naming strategies

| Strategy | Subject pattern | Use case |
|----------|----------------|----------|
| `topic_name` | `{topic}-value` | One schema per Kafka topic (default, most common) |
| `record_name` | `{record_name}` | One schema per record type, shared across topics |
| `topic_record_name` | `{topic}-{record_name}` | Per-topic, per-record schema |

Each subject carries the type-mapping suffix (`-v2`). A row event's record name is its table's: `deltaforge.cdc.<connector>.<database>.<table>.Envelope` for a DDL-derived schema, `deltaforge.<connector>.<database>.<table>.Value` for an inferred one. `topic_name` puts every table of a topic under the topic's one subject, which the registry's default `BACKWARD` compatibility rejects at the second table with another schema; when several tables share a topic, use `record_name` or `topic_record_name`.

#### Schema source

When source DDL is available (MySQL `INFORMATION_SCHEMA`, PostgreSQL `pg_catalog`), DeltaForge derives precise Avro schemas from the actual column types and nullability. This is the recommended path for production.

When DDL is not available (e.g., processor-created synthetic events), DeltaForge falls back to inferring the Avro schema from the JSON event structure. This is less precise (no distinction between `int`/`bigint`, all fields nullable).

Schema IDs are cached per subject — only the first event per table triggers a Schema Registry HTTP call.

#### Type conversion policies

DeltaForge defaults to **safe** type mappings that prioritize correctness over convenience:

| Source type | Default Avro type | Why | Override |
|-------------|-------------------|-----|----------|
| MySQL `BIGINT UNSIGNED` | `string` (exact decimal) | Values ≥ 2^63 do not fit Avro `long`: encoding fails explicitly | `unsigned_bigint_mode: long` |
| MySQL/PG `ENUM` | `string` | Avro enum symbol changes break compatibility | `enum_mode: enum` |
| MySQL `DATETIME` | `string` (ISO-8601) | Not a UTC instant — Avro `timestamp-millis` is semantically wrong | `naive_timestamp_mode: timestamp` |
| PG `timestamp` (no tz) | `string` (ISO-8601) | Same as above — naive local time, not an instant | `naive_timestamp_mode: timestamp` |
| MySQL `TIMESTAMP` | `timestamp-millis` | Stored as UTC — safe to use logical type | — |
| PG `timestamptz` | `timestamp-micros` | Stored as UTC — safe to use logical type | — |
| `DECIMAL(p,s)` | `string` (exact decimal text) | Every digit kept; no Avro `decimal` encoding yet | — |
| PG `numeric` (no precision) | `string` | Unbounded precision can't be expressed in Avro `decimal` | — |

**Full type mapping tables** for MySQL and PostgreSQL are documented in the [Avro Schema Registry RFC](https://github.com/deltaforge/deltaforge/blob/main/docs/specs/avro-schema-registry.md).

#### Schema evolution

When the source table schema changes (column added/removed/altered), DeltaForge derives a new Avro schema and registers it as a new version. The Schema Registry's compatibility rules control acceptance:

- **Default:** `BACKWARD` — new schema can read old data (consumers can upgrade first)
- DeltaForge respects existing subject compatibility settings in the SR

#### Schema Registry failure handling

| Condition | Behavior |
|-----------|----------|
| SR unavailable, schema cached | Continue encoding with the cached schema ID (succeeds; no failure metric fires) |
| SR unavailable, no cache | Fail the batch — cannot encode without a schema ID |
| SR rejects new schema (compatibility) | Try encoding with cached schema; if encoding fails → DLQ |

#### Typed JSON columns

A JSON or JSONB column is a `string` (its JSON text). Once its document schema is
[promoted](schemasensing.md#promoted-schemas), the column is the union
`["null", <typed>, "string"]` from the promotion on: a document that fits its
promoted version is the `Doc_<column>` record (nested records, arrays, `long`,
`double`, `boolean`, `string`); a document that does not fit is the `string`
branch with its original text, counted by
`deltaforge_sensing_documents_unfit_total`. A column's records are named `Doc`,
`Doc_1`, ... in the namespace `<row image namespace>.<column>`. A `json` node is
its JSON text (a string keeps its quotes, so `"1"` and `1` differ). A `number` is a
double: an integer beyond 2^53 does not fit it and the document is written as
text. A document with a number that a 64-bit integer or a double cannot hold
exactly (an integer beyond 64 bits, a decimal with more significant digits than a
double keeps, such as `0.12345678901234567891`) is also written as its text, in
every field type, `json` nodes included: the output never rounds a number. An optional field that may also be `null` is null in both cases (absent, or
`null` in the document): promote it as `required` or not `nullable` to keep the
difference. The record name stays the same across
versions, so the registry's compatibility rules apply field by field (an added
optional field registers; a retyped field is refused by the registry). Events
committed before the promotion keep the `string` column, also when replayed.

#### When to use

- Kafka Connect sinks expecting Avro (JDBC Sink, S3 Sink, Elasticsearch Sink)
- ksqlDB streams and tables
- Apache Flink CDC consumers
- When you need compact binary payloads (~40-60% smaller than JSON)
- When you want schema evolution enforcement via Schema Registry compatibility rules
- Production pipelines where schema governance matters

### Protobuf (with Schema Registry)

Protobuf encoding writes the [Confluent Protobuf wire format](https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html#wire-format) and registers its schemas with schema type `PROTOBUF`:

```
[0x00][4-byte schema ID (big-endian)][0x00 (message indexes: the first message)][Protobuf payload]
```

Consumers read it with a Confluent-compatible Protobuf deserializer (for example `KafkaProtobufDeserializer`), or with the schema that the registry returns for the record's schema ID.

```yaml
sinks:
  - type: kafka
    config:
      id: events-protobuf
      brokers: localhost:9092
      topic: events
      encoding:
        type: protobuf
        schema_registry_url: "http://schema-registry:8081"
```

**Content-Type:** `application/x-protobuf`

The Kafka, Redis, NATS, HTTP, SQS, SNS, Kinesis and Pub/Sub sinks take `protobuf` (SQS and SNS carry it as base64 text; Kinesis and Pub/Sub as bytes). It has the same settings as `avro` (see the [Avro configuration table](#configuration)): subject strategies, registry authentication and TLS, the type conversion policies and `schema_cache_bytes`. The registry request cap and the first-registration behavior are the same.

#### Schema

DeltaForge makes the Protobuf schema (proto3) from the same envelope schema that the Avro encoding uses: DDL-derived when the source has the table's schema, inferred from the event when it does not. One `.proto` file per table version:

- The envelope is the first message of the file (message index `[0]`). Each Avro record is a message, each Avro field a field.
- A DDL-derived schema takes the sink's envelope, in Avro and Protobuf: with `debezium` the record has `schema` (always null) and `payload` (the native record); with `cloudevents` it has the CloudEvents attributes and `data` with the row images, `op`, `type_mapping` and `unchanged_columns`.
- An array whose items were only ever null (an inferred `[]` or `[null, null]`) is a repeated empty message; a later item type adds its `value` field.
- The package is the Avro namespace, for example `deltaforge.cdc.mysql.shop.orders`.
- A nullable column is an `optional` field: a null value is an absent field, apart from a zero value or an empty string.

| Avro type in the envelope schema | Protobuf type |
|---|---|
| `int`, `long` | `int64` (a column changed from `INT` to `BIGINT` keeps its field number) |
| `float`, `double` | `double` |
| `boolean` | `bool` |
| `string` | `string` |
| `string` of a MySQL or MariaDB `BIGINT UNSIGNED` column (`unsigned_bigint_mode: string`) | `uint64` (exact) |
| `bytes`, `fixed` | `bytes` |
| `timestamp-millis`, `timestamp-micros` (UTC instants: MySQL `TIMESTAMP`) | `google.protobuf.Timestamp` (years 0001 to 9999; a value outside fails the event, `sink_conversion_failed`) |
| PostgreSQL `timestamptz` (4713 BC to 294276 AD) | `string`: the ISO-8601 UTC instant (`2026-01-02T03:04:05.123456Z`; a year outside 0000 to 9999 with a sign and at least five digits) |
| `date`, `time-*`, `local-timestamp-*`, `uuid` | `string` (ISO-8601; a UUID in its hyphenated form) |
| `enum` (`enum_mode: enum`) | `enum` (values `<Enum>_<symbol>`) |
| record | message |
| array | `repeated` (wrapped in a message when the array, or an item, can be null) |
| map | `map<string, T>` (wrapped in a message when the map, or a value, can be null) |
| union of two or more non-null types | `oneof`, one member `<field>_<type>` per type |

`naive_timestamp_mode` has no effect on Protobuf: a naive date and time is always an ISO-8601 string. Decimals are strings, as in the Avro schema.

#### Field numbers

Protobuf finds a field by its number, not by its name. A column keeps its field number in every later schema version of its table:

- The numbers come from the subject's registered schemas. A restart, a second process or a cache eviction finds the same numbers. DeltaForge keeps no state of its own for them.
- A column keeps the number that its name has, with the same type, in the latest version.
- A dropped column's number and name are `reserved`. A column that comes back gets its earlier number back, from an older version, when that number is free and the type is the same.
- A column whose Protobuf type changes gets a new number, and the old number is reserved.
- A new column gets the next free number (numbers 19000 to 19999 are skipped).
- An enum value keeps its number in every later version: a new symbol gets the next free number wherever the source adds it, and a dropped symbol stays in the enum, so a record written earlier reads back as the symbol it was written as.

DeltaForge reads back only the schemas it wrote. If the subject's latest schema has another form, the event fails: DeltaForge cannot keep the field numbers.

#### Inferred schemas

Events without a source schema (for example events that a processor makes) get a schema inferred from the event, as with Avro. The schema only widens:

- A restart continues from the latest registered schema. It does not register a narrower schema.
- A field that gets a second type becomes a `oneof`. The member of the earlier type keeps the field's number, so records written before decode with the new schema.
- A field that was only null so far has no Protobuf field until it gets a value.

#### DDL events

A DDL event is its own record (message `DdlEvent`) under the topic's DDL subject, as with Avro.

#### Requirements and limits

- Protobuf sinks need complete row images, as Avro sinks do (MySQL `binlog_row_image = FULL`; see [Data Types](types.md#typed-sinks)).
- The HTTP sink's `batch_mode` needs `encoding: json`.
- The registry's compatibility rules decide if a new version is accepted. The schemas that DeltaForge writes keep the default `BACKWARD` compatibility: adding, dropping or widening a column registers.
- A JSON column with a promoted document schema (see [Typed JSON columns](#typed-json-columns)) is a `oneof` of its typed message and its text; the text member keeps the column's field number.

#### When to use

- Consumers that read Protobuf with a Schema Registry
- When you need compact binary payloads and generated classes in your consumers' languages
- When unsigned 64-bit values must stay numbers (`uint64`)

## Configuration Examples

### Kafka with CloudEvents

```yaml
sinks:
  - type: kafka
    config:
      id: orders-kafka
      brokers: ${KAFKA_BROKERS}
      topic: order-events
      envelope:
        type: cloudevents
        type_prefix: "com.acme.orders"
      encoding: json
      required: true
```

### Redis with Debezium envelope

```yaml
sinks:
  - type: redis
    config:
      id: orders-redis
      uri: ${REDIS_URI}
      stream: orders
      envelope:
        type: debezium
      encoding: json
```

### NATS with native envelope

```yaml
sinks:
  - type: nats
    config:
      id: orders-nats
      url: ${NATS_URL}
      subject: orders.events
      stream: ORDERS
      envelope:
        type: native
      encoding: json
```

### Kafka with Avro encoding

```yaml
sinks:
  - type: kafka
    config:
      id: events-avro
      brokers: ${KAFKA_BROKERS}
      topic: cdc-events
      envelope:
        type: debezium
      encoding:
        type: avro
        schema_registry_url: "http://schema-registry:8081"
        subject_strategy: topic_name
      required: true
```

### Multi-sink with different formats

Different consumers may expect different formats. Configure each sink independently:

```yaml
sinks:
  # Kafka Connect expects Debezium format
  - type: kafka
    config:
      id: connect-sink
      brokers: ${KAFKA_BROKERS}
      topic: connect-events
      envelope:
        type: debezium
      required: true

  # Lambda expects CloudEvents
  - type: kafka
    config:
      id: lambda-sink
      brokers: ${KAFKA_BROKERS}
      topic: lambda-events
      envelope:
        type: cloudevents
        type_prefix: "com.acme.cdc"
      required: false

  # Analytics wants raw events
  - type: redis
    config:
      id: analytics-redis
      uri: ${REDIS_URI}
      stream: analytics
      envelope:
        type: native
```

## Operation Mapping

DeltaForge uses Debezium-compatible operation codes:

| Operation | Code | Description |
|-----------|------|-------------|
| Create/Insert | `c` | New row inserted |
| Update | `u` | Existing row modified |
| Delete | `d` | Row deleted |
| Read | `r` | Snapshot read (initial load) |
| Truncate | `t` | Table truncated |

These codes appear in the `op` field regardless of envelope format.

## Performance Considerations

| Envelope | Overhead | Format Stability | Use Case |
|----------|----------|------------------|----------|
| Native | Baseline (minimal) | May evolve | High-throughput, internal systems |
| Debezium | ~14 bytes | Stable (follows Debezium spec) | Kafka Connect, Debezium ecosystem |
| CloudEvents | ~150-200 bytes | Stable (follows CNCF spec) | Serverless, event-driven architectures |

| Encoding | Size vs JSON | CPU cost | Schema governance |
|----------|-------------|----------|-------------------|
| JSON | Baseline | Lowest | None |
| Avro | ~40-60% smaller | Moderate (schema lookup + binary encoding) | Schema Registry enforced |
| Protobuf | Similar to Avro | Moderate (schema lookup + binary encoding) | Schema Registry enforced |

The native envelope is recommended for maximum throughput when you control both ends of the pipeline. For interoperability with external systems or when format stability is critical, use `debezium` or `cloudevents`.

## Defaults

If not specified, sinks use:
- **Envelope**: `native`
- **Encoding**: `json`

The native envelope provides the lowest overhead for high-throughput scenarios. If you need format stability guarantees, use `debezium` or `cloudevents` which adhere to their respective established specifications.

For Kafka pipelines where schema governance and compact payloads matter, use `avro` encoding with the Debezium envelope — this is the standard pattern for production Kafka Connect integration.