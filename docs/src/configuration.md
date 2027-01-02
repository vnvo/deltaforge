# Configuration

Pipelines are defined as YAML documents that map directly to the `PipelineSpec` type. Environment variables are expanded before parsing using `${VAR}` syntax, so secrets and connection strings can be injected at runtime. Unknown variables (e.g. `${source.table}`) pass through for use as [routing templates](routing.md).

For credentials, prefer references (env, file, Kubernetes projected volume, or Vault KV) over inline values and `${ENV}` expansion. See [Secrets & Credentials](secrets.md).

## Document structure

```yaml
apiVersion: deltaforge/v1
kind: Pipeline
metadata:
  name: <pipeline-name>
  tenant: <tenant-id>
spec:
  source: { ... }
  processors: [ ... ]
  sinks: [ ... ]
  batch: { ... }
  commit_policy: { ... }
  schema_sensing: { ... }
```

## Metadata

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `name` | string | Yes | Unique pipeline identifier. Used in API routes and metrics. |
| `tenant` | string | Yes | Business-oriented tenant label for multi-tenancy. |
| `labels` | map | No | Arbitrary key/value labels. `GET /pipelines?label=k=v` filters on these. |
| `annotations` | map | No | Arbitrary key/value annotations (non-identifying metadata). |

## Spec fields

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `source` | object | Yes | Database source configuration. See [Sources](#sources). |
| `processors` | array | No | Ordered list of processors. See [Processors](#processors). |
| `sinks` | array | Yes (at least one) | One or more sinks that receive each batch. See [Sinks](#sinks). |
| `sharding` | object | No | Optional hint for downstream distribution. |
| `connection_policy` | object | No | How the runtime establishes upstream connections. |
| `batch` | object | No | Commit unit thresholds. See [Batching](#batching). |
| `commit_policy` | object | No | How sink acknowledgements gate checkpoints. See [Commit policy](#commit-policy). |
| `sink_batch_deadline_secs` | int | No | Outer per-batch delivery deadline across all sinks (unset = no outer deadline). |
| `schema_sensing` | object | No | Automatic schema inference from event payloads. See [Schema sensing](#schema-sensing). |
| `journal` | object | No | Event journal (DLQ). See [Dead Letter Queue](dlq.md). |
| `metrics` | object | No | Per-table metric detail (off by default). See [Metrics](#metrics). |

---

## Sources

### <img src="https://cdn.jsdelivr.net/gh/devicons/devicon/icons/mysql/mysql-original.svg" width="24" height="24" style="vertical-align: middle;"> MySQL

Captures row-level changes via binlog replication. See [MySQL source documentation](sources/mysql.md) for prerequisites and detailed configuration.

<table>
<tr>
<td>

```yaml
source:
  type: mysql
  config:
    id: orders-mysql
    dsn: ${MYSQL_DSN}
    tables:
      - shop.orders
      - shop.order_items
    outbox:
      tables: ["shop.outbox"]
    snapshot:
      mode: initial
    on_schema_drift: adapt
```

</td>
<td>

| Field | Type | Description |
|-------|------|-------------|
| `id` | string | Unique identifier for checkpoints and metrics |
| `dsn` | string | MySQL connection string with replication privileges |
| `tables` | array | Table patterns to capture; omit for all tables |
| `outbox.tables` | array | Table patterns to tag as outbox events. Must also appear in `tables`. Supports globs: `shop.outbox`, `*.outbox`, `shop.outbox_%`. |
| `snapshot.mode` | string | `never` (default), `initial` - run once if no checkpoint exists, `always` - re-snapshot on every restart |
| `snapshot.max_parallel_tables` | int | Tables snapshotted concurrently (default: `8`) |
| `snapshot.discovery_page_size` | int | Tables read per catalog query while discovering the tables a snapshot copies (default: `1000`, allowed `1`-`10000`) |
| `snapshot.strategy` | string | `online` (default): tables read in key-ordered chunks while the binlog streams, resumed at the last chunk after a restart (needs `binlog_row_image = FULL`); `point_in_time`: consistent snapshots opened at one anchor; after a restart the tables every sink received whole are kept and the rest copied again. See [Initial Snapshots](snapshots.md#strategies) |
| `snapshot.chunk_size` | int | Rows per chunk (default: `10000`; `point_in_time` chunks integer-PK tables only) |
| `snapshot.max_window_keys` | int | Online: the most changed keys recorded while one chunk waits for the stream; past it the chunk is read again (default: `100000`) |
| `snapshot.max_snapshot_connections` | int | This source's share of the process-wide snapshot connection cap (default: `max_parallel_tables x max_parallel_chunks + 2`; the process cap is `--max-snapshot-connections`, default `64`) |
| `snapshot.max_anchor_age_secs` | int | How long a snapshot generation may hold its anchor before it blocks (default: `86400`) |
| `snapshot.max_plan_bytes` / `snapshot.max_plan_items` | int | Bounds of a generation's durable table plan; discovery blocks before sealing at either (default: 256 MiB / `1000000`). See [Initial Snapshots](snapshots.md#bounds-and-blocking) |
| `on_schema_drift` | string | `adapt` (default) - reload schema and continue after failover drift; `halt` — stop and require operator intervention. See [Failover Handling](failover.md). |
| `type_mapping` | string | `v2` (default) or the deprecated `v1`, stamped on every event. See [Data Types](types.md). |
| `decode_workers` | int | Threads that decode row images off the source task, results kept in binlog order (default: the available cores minus two, at most `4`; `0` decodes on the source task; at most `64`). See [MySQL](sources/mysql.md#configuration). |
| `selection_cache_bytes` | int | Byte bound of the MySQL selection cache (default a quarter of the memory limit, 256 MiB to 8 GiB, or 1 GiB without a limit; 16 MiB to 10 GiB). See [MySQL](sources/mysql.md#configuration). |

</td>
</tr>
</table>

**Table patterns** (the initial snapshot and CDC select exactly the same tables):
- `db.table` - exact match
- `db.prefix%` or `db.prefix*` - tables matching the prefix (a wildcard counts only as the last character; `_` is literal)
- `db.%` or `db.*` - all tables in database
- `table` (no qualifier) - that table in every database/schema

### <img src="https://cdn.jsdelivr.net/gh/devicons/devicon/icons/mariadb/mariadb-original.svg" width="24" height="24" style="vertical-align: middle;"> MariaDB

Captures row-level changes from the MariaDB binlog with MariaDB GTIDs. See [MariaDB source documentation](sources/mariadb.md) for prerequisites, what is not available yet, and detailed configuration.

```yaml
source:
  type: mariadb
  config:
    id: orders-mariadb
    dsn: ${MARIADB_DSN}
    tables:
      - shop.orders
    snapshot:
      mode: initial
```

| Field | Type | Description |
|-------|------|-------------|
| `id` | string | Source id (checkpoint key). |
| `dsn` | string | `mysql://user:password@host:port/` with the MySQL DSN options. Exactly one of `dsn` or `dsn_secret`. |
| `dsn_secret` | secret reference | A secret that holds the whole DSN. |
| `credentials` | object | `username` and `password` secret references for a `dsn` without credentials. |
| `tables` | list | Table patterns, as for MySQL. |
| `table_options` | map | Per table: `identity_columns`, `assume_unique`. |
| `snapshot` | object | Initial load settings, as for MySQL. |

Other MySQL options are refused as unknown fields.

### <img src="https://cdn.jsdelivr.net/gh/devicons/devicon/icons/postgresql/postgresql-original.svg" width="24" height="24" style="vertical-align: middle;"> PostgreSQL

Captures row-level changes via logical replication. See [PostgreSQL source documentation](sources/postgres.md) for prerequisites and detailed configuration.

<table>
<tr>
<td>

```yaml
source:
  type: postgres
  config:
    id: users-postgres
    dsn: ${POSTGRES_DSN}
    slot: deltaforge_users
    publication: users_pub
    tables:
      - public.users
      - public.sessions
    start_position: earliest
    outbox:
      prefixes: ["outbox", "order_outbox_%"]
    snapshot:
      mode: initial
    on_schema_drift: adapt
```

</td>
<td>

| Field | Type | Description |
|-------|------|-------------|
| `id` | string | Unique identifier |
| `dsn` | string | PostgreSQL connection string |
| `slot` | string | Replication slot name |
| `publication` | string | Publication name |
| `tables` | array | Table patterns to capture |
| `start_position` | string | `earliest`, `latest`, or `lsn` |
| `outbox.prefixes` | array | `pg_logical_emit_message` prefixes to tag as outbox events. Supports globs: `outbox`, `outbox_%`, `*`. |
| `snapshot.mode` | string | `never` (default), `initial` - run once if no checkpoint exists, `always` - re-snapshot on every restart |
| `snapshot.max_parallel_tables` | int | Tables snapshotted concurrently (default: `8`) |
| `snapshot.discovery_page_size` | int | Tables read per catalog query while discovering the tables a snapshot copies (default: `1000`, allowed `1`-`10000`) |
| `snapshot.strategy` | string | `online` (default): tables read in key-ordered chunks while the stream runs, resumed at the last chunk after a restart; `point_in_time`: one exported snapshot; after a restart the tables every sink received whole are kept and the rest copied again. See [Initial Snapshots](snapshots.md#strategies) |
| `snapshot.chunk_size` | int | Rows per chunk (default: `10000`) |
| `snapshot.max_window_keys` | int | Online: the most changed keys recorded while one chunk waits for the stream; past it the chunk is read again (default: `100000`) |
| `snapshot.signal_table` | string | Table whose inserted rows ask for a table job (`schema.table` on PostgreSQL, `database.table` on MySQL); never delivered (default: `public.deltaforge_signal`; set it on MySQL). See [On-demand table snapshots](snapshots.md#on-demand-table-snapshots) |
| `snapshot.signal_message_prefix` | string | PostgreSQL: prefix of logical decoding messages that ask for a table job; never delivered (default: `deltaforge_signal`) |
| `snapshot.max_snapshot_connections` | int | This source's share of the process-wide snapshot connection cap (default: `max_parallel_tables x max_parallel_chunks + 2`; the process cap is `--max-snapshot-connections`, default `64`) |
| `snapshot.max_anchor_age_secs` | int | How long a snapshot generation may hold its anchor before it blocks (default: `86400`) |
| `snapshot.max_plan_bytes` / `snapshot.max_plan_items` | int | Bounds of a generation's durable table plan; discovery blocks before sealing at either (default: 256 MiB / `1000000`). See [Initial Snapshots](snapshots.md#bounds-and-blocking) |
| `on_schema_drift` | string | `adapt` (default) — reload schema and continue after failover drift; `halt` — stop and require operator intervention. See [Failover Handling](failover.md). |
| `type_mapping` | string | `v2` only (the default); `v1` is refused. See [Data Types](types.md). |

</td>
</tr>
</table>

> **Note:** The source-level `outbox` field only tags matching events with the `__outbox` sentinel. Routing and transformation are handled by the [`outbox` processor](#outbox).

---

## Processors

Processors transform events between source and sinks. They run in order and can filter, enrich, or modify events.

### JavaScript

<table>
<tr>
<td>

```yaml
processors:
  - type: javascript
    id: transform
    inline: |
      function processBatch(events) {
        return events.map(e => {
          e.tags = ["processed"];
          return e;
        });
      }
    limits:
      mem_mb: 64
      timeout_ms: 500
```

</td>
<td>

| Field | Type | Description |
|-------|------|-------------|
| `id` | string | Processor identifier |
| `inline` | string | JavaScript code |
| `limits.mem_mb` | int | Heap cap per call, in MiB (default 64) |
| `limits.timeout_ms` | int | Wall time per batch, in ms (default 5000) |

</td>
</tr>
</table>

---

### Flatten

```yaml
processors:
  - type: flatten
    id: flat
    separator: "__"
    max_depth: 3
    on_collision: last
    empty_object: preserve
    lists: preserve
    empty_list: drop
```

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `id` | string | `"flatten"` | Processor identifier |
| `separator` | string | `"__"` | Separator between path segments |
| `max_depth` | int | unlimited | Stop recursing at this depth; objects at the boundary kept as-is |
| `on_collision` | string | `last` | Key collision policy: `last`, `first`, or `error` |
| `empty_object` | string | `preserve` | Empty object policy: `preserve`, `drop`, or `null` |
| `lists` | string | `preserve` | Array policy: `preserve` or `index` |
| `empty_list` | string | `preserve` | Empty array policy: `preserve`, `drop`, or `null` |

---

### Filter
 
```yaml
processors:
  - type: filter
    id: only-active-orders
    ops: [create, update]
    tables:
      include: ["shop.orders"]
      exclude: ["*.tmp"]
    fields:
      - path: status
        op: eq
        value: "active"
      - path: total
        op: gte
        value: 100
    match: all
```
 
| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `id` | string | `"filter"` | Processor identifier |
| `ops` | list | `[]` | Op types to keep. Empty = all. `create`, `update`, `delete`, `read`, `truncate` |
| `tables.include` | list | `[]` | Table glob patterns to include. Empty = all |
| `tables.exclude` | list | `[]` | Table glob patterns to exclude. Takes priority over include |
| `fields` | list | `[]` | Field predicates against `event.after`. See [Filter operators](processors.md#field-operators) |
| `match` | string | `all` | `all` - every predicate must match; `any` - at least one |
 
---

### Outbox

Transforms raw outbox events into routed, sink-ready events. Requires the source to have `outbox` configured so events are tagged before reaching this processor. See [Outbox pattern documentation](outbox.md) for full details.

```yaml
processors:
  - type: outbox
    id: outbox
    topic: "${aggregate_type}.${event_type}"
    default_topic: "events.unrouted"
    raw_payload: true
    columns:
      payload: data
    additional_headers:
      x-trace-id: trace_id
```

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `id` | string | `"outbox"` | Processor identifier |
| `tables` | array | `[]` | Filter: only process outbox events matching these patterns. Empty = all outbox events. |
| `topic` | string | — | Topic template resolved against the raw payload using `${field}` placeholders |
| `default_topic` | string | — | Fallback topic when template resolution fails and no `topic` column exists |
| `key` | string | — | Key template resolved against raw payload. Default: `aggregate_id` value. |
| `raw_payload` | bool | `false` | Deliver the extracted payload as-is to sinks, bypassing envelope wrapping |
| `strict` | bool | `false` | Fail the batch if required fields are missing rather than silently falling back |
| `columns.payload` | string | `payload` | Column containing the event payload |
| `columns.aggregate_type` | string | `aggregate_type` | Column for aggregate type |
| `columns.aggregate_id` | string | `aggregate_id` | Column for aggregate ID |
| `columns.event_type` | string | `event_type` | Column for event type |
| `columns.topic` | string | `topic` | Column for pre-computed topic override |
| `columns.event_id` | string | `id` | Column extracted as `df-event-id` header |
| `additional_headers` | map | `{}` | Forward extra payload fields as routing headers: `header-name: column-name` |

---


## Sinks

Sinks deliver events to downstream systems. Each sink supports configurable [envelope formats and wire encodings](envelopes.md) to match consumer expectations. See the [Sinks documentation](sinks/README.md) for detailed information on multi-sink patterns, commit policies, and failure handling.

### Envelope and encoding

The Kafka, Redis, NATS, and HTTP sinks support these serialization options.
(The S3 sink uses `format`/`compression` instead — see [S3](sinks/s3.md).)

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `envelope` | object | `native` | Output structure format. See [Envelopes](envelopes.md). |
| `encoding` | string | `json` | Wire encoding format |
| `json_wide_integers` | string | `string` | Native JSON only: 64-bit integers as exact decimal strings (`string`) or JSON numbers (`number`). Under `number`, JavaScript, `jq` and every parser that reads numbers as doubles silently round values above 2^53, and an unsigned value above 2^63-1 is a conversion failure. See [Data Types](types.md). |

**Envelope types:**
- `native` - Direct Debezium payload structure (default, most efficient)
- `debezium` - Full `{"payload": ...}` wrapper
- `cloudevents` - CloudEvents 1.0 specification (requires `type_prefix`)

```yaml
# Native (default)
envelope:
  type: native

# Debezium wrapper
envelope:
  type: debezium

# CloudEvents
envelope:
  type: cloudevents
  type_prefix: "com.example.cdc"
```

### <img src="https://cdn.jsdelivr.net/gh/devicons/devicon/icons/apachekafka/apachekafka-original.svg" width="24" height="24" style="vertical-align: middle;"> Kafka

See [Kafka sink documentation](sinks/kafka.md) for detailed configuration options and best practices.

<table>
<tr>
<td>

```yaml
sinks:
  - type: kafka
    config:
      id: orders-kafka
      brokers: ${KAFKA_BROKERS}
      topic: orders
      envelope:
        type: debezium
      encoding: json
      required: true
      exactly_once: false
      send_timeout_secs: 30
      client_conf:
        security.protocol: SASL_SSL
```

</td>
<td>

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `id` | string | - | Sink identifier |
| `brokers` | string | - | Kafka broker addresses |
| `topic` | string | - | Target topic or [template](routing.md) |
| `key` | string | - | Message key [template](routing.md) |
| `envelope` | object | `native` | Output format |
| `encoding` | string | `json` | Wire encoding |
| `required` | bool | `true` | Gates checkpoints |
| `exactly_once` | bool | `false` | Exactly-once delivery for `read_committed` consumers (needs `batch.respect_source_tx: true`) |
| `progress_topic` | string | `deltaforge.progress` | Compacted topic holding an exactly-once sink's committed position |
| `transaction_timeout_ms` | int | `60000` | `transaction.timeout.ms` of an exactly-once sink (only with `exactly_once: true`). A split transaction is one Kafka transaction: set it above the time the largest transaction takes to deliver (rows / throughput), up to the broker's `transaction.max.timeout.ms` (default 900000; a higher value logs a warning at start) |
| `send_timeout_secs` | int | `30` | Send timeout |
| `client_conf` | map | - | librdkafka overrides |

</td>
</tr>
</table>

**CloudEvents example:**

```yaml
sinks:
  - type: kafka
    config:
      id: events-kafka
      brokers: ${KAFKA_BROKERS}
      topic: events
      envelope:
        type: cloudevents
        type_prefix: "com.acme.cdc"
      encoding: json
```

### <img src="https://cdn.jsdelivr.net/gh/devicons/devicon/icons/redis/redis-original.svg" width="24" height="24" style="vertical-align: middle;"> Redis

See [Redis sink documentation](sinks/redis.md) for detailed configuration options and best practices.

<table>
<tr>
<td>

```yaml
sinks:
  - type: redis
    config:
      id: orders-redis
      uri: ${REDIS_URI}
      stream: orders
      envelope:
        type: native
      encoding: json
      required: true
```

</td>
<td>

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `id` | string | - | Sink identifier |
| `uri` | string | - | Redis connection URI |
| `stream` | string | - | Redis stream key or [template](routing.md) |
| `key` | string | - | Entry key [template](routing.md) |
| `envelope` | object | `native` | Output format |
| `encoding` | string | `json` | Wire encoding |
| `required` | bool | `true` | Gates checkpoints |
| `send_timeout_secs` | int | `5` | XADD timeout |
| `batch_timeout_secs` | int | `30` | Pipeline timeout |
| `connect_timeout_secs` | int | `10` | Connection timeout |

</td>
</tr>
</table>

### Amazon SQS and SNS

See [SQS](sinks/sqs.md) and [SNS](sinks/sns.md): `queue_url` or `topic_arn` (`${path}` templates), `region`, `endpoint`, `role_arn`, the `*_ref` credentials, `key`, `message_group`, `envelope`, `encoding`, `max_in_flight`, `max_message_bytes`, `send_timeout_secs`.

### Google Cloud Pub/Sub

See [Pub/Sub](sinks/pubsub.md): `project`, `topic` (`${path}` template), `endpoint`, `credentials_json_ref`, `ordering` (default true), `key` (default: the table and primary key), `envelope`, `encoding`, `max_in_flight`, `max_message_bytes`, `send_timeout_secs`.

### Amazon Kinesis

See [Kinesis](sinks/kinesis.md): `stream_name` or `stream_arn` (`${path}` templates), `region`, `endpoint`, `role_arn`, the `*_ref` credentials, `key` (default: the table and primary key), `envelope`, `encoding`, `max_in_flight`, `max_message_bytes`, `send_timeout_secs`.

### <img src="https://cdn.jsdelivr.net/gh/devicons/devicon/icons/nats/nats-original.svg" width="24" height="24" style="vertical-align: middle;"> NATS

See [NATS sink documentation](sinks/nats.md) for detailed configuration options and best practices.

<table>
<tr>
<td>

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
      required: true
      send_timeout_secs: 5
      batch_timeout_secs: 30
```

</td>
<td>

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `id` | string | - | Sink identifier |
| `url` | string | - | NATS server URL |
| `subject` | string | - | Subject or [template](routing.md) |
| `key` | string | - | Message key [template](routing.md) |
| `stream` | string | - | JetStream stream name |
| `envelope` | object | `native` | Output format |
| `encoding` | string | `json` | Wire encoding |
| `required` | bool | `true` | Gates checkpoints |
| `send_timeout_secs` | int | `5` | Publish timeout |
| `batch_timeout_secs` | int | `30` | Batch timeout |
| `connect_timeout_secs` | int | `10` | Connection timeout |
| `credentials_file` | string | - | NATS credentials file |
| `username` | string | - | Auth username |
| `password` | string | - | Auth password |
| `token` | string | - | Auth token |

</td>
</tr>
</table>

### HTTP / Webhook

See [HTTP sink documentation](sinks/http.md) for full configuration. POST/PUT events to any URL with custom headers, URL templates, and batch mode.

```yaml
sinks:
  - type: http
    config:
      id: orders-webhook
      url: "https://example.com/hooks/{source.table}"
      method: POST
```

### S3 / Object storage

See [S3 sink documentation](sinks/s3.md) for full configuration. Writes Parquet or JSON Lines to any S3-compatible store, Hive-partitioned by table + date. Uses `format`/`compression` (not `envelope`/`encoding`).

```yaml
sinks:
  - type: s3
    config:
      id: lake
      bucket: my-lake
      prefix: cdc
      endpoint: "http://localhost:9000"
      region: us-east-1
      format: parquet
      compression: snappy
      required: true
```

---

## TLS

This section applies to the HTTP, ClickHouse, Elasticsearch, Redis, NATS and
S3 sinks, the Schema Registry and Vault. For the sources, the state store and
Kafka, see their own pages. For OTLP export, see
[Observability](observability.md).

The URL scheme selects TLS:

| Client | TLS | Plaintext |
|---|---|---|
| HTTP, ClickHouse, Elasticsearch, Schema Registry, Vault | `https://` | `http://` |
| Redis | `rediss://` or `valkeys://` | `redis://` or `valkey://` |
| NATS | `tls://` | `nats://` |
| S3 | `https://` endpoint, or no endpoint (AWS) | `http://` endpoint |

A `tls` block sets how TLS works. It does not turn TLS on or off.

```yaml
tls:
  ca_file: /etc/deltaforge/tls/ca.pem        # trust only these CAs
  cert_file: /etc/deltaforge/tls/client.pem  # client certificate (with key_file)
  key_file: /etc/deltaforge/tls/client.key
  insecure_skip_verify: false                # for tests only
```

| Field | Default | Description |
|---|---|---|
| `ca_file` | none | PEM file with the CA certificates to trust. When you set it, DeltaForge trusts only these CAs. |
| `cert_file` | none | PEM file with the client certificate chain. Set it together with `key_file`. |
| `key_file` | none | PEM file with the client private key. Set it together with `cert_file`. |
| `insecure_skip_verify` | `false` | Do not verify the server certificate. Use it for tests only. |

Trusted CAs without `ca_file`:

1. The public CA list that is built into DeltaForge.
2. The system CA store. DeltaForge reads `SSL_CERT_FILE` and `SSL_CERT_DIR` when they are set.
3. The process CA file, when you set `--tls-ca-file` (or `DELTAFORGE_TLS_CA_FILE`).

Use `--tls-ca-file` for a company CA. Then you set the CA one time, and every
connection without its own CA setting trusts it. This includes the sources and
the state store. Kafka gets one PEM bundle with the system CAs and the process
CA file.

DeltaForge reads the certificate files at startup and again at each new
connection. Thus a replaced file applies to the next connection, without a
restart. Clients that keep their connections open check their files every
30 seconds:

| Client | When a file changed |
| --- | --- |
| HTTP sink, ClickHouse, Elasticsearch, Schema Registry, Vault, S3, OTLP over HTTP | A new client with the new files; requests in flight finish on the old client |
| NATS | A new NATS client at the next send |
| PostgreSQL state store | A pooled connection made before the change is replaced when it is next taken |
| Kafka (`ssl.ca.location`, `ssl.certificate.location`, `ssl.key.location`, `ssl.keystore.location`) | A new producer between batches; an exactly-once producer starts its transactions again under the same `transactional.id` |
| OTLP over gRPC | Not reloaded: restart DeltaForge after a change |

Kafka gets the process CA file (`--tls-ca-file`) as PEM text, not as a file
path: restart DeltaForge after a change to that file.

A changed file that cannot be loaded is logged as an error, and the client
keeps the last good files.

To check the TLS settings before you deploy, run `deltaforge preflight`. It
does the TLS handshake with every sink, Schema Registry and Vault endpoint, and
reports the TLS version, the certificate expiry or the failure. See
[connection check](deployment-support.md#connection-check).

Rules:

- A `tls` block with a plaintext URL stops the pipeline at startup.
- A NATS URL list with `tls://` and `nats://` URLs together stops the pipeline at startup.
- The Redis URL fragment `#insecure` stops the pipeline at startup. Use `tls.insecure_skip_verify`.
- `cert_file` without `key_file`, or `key_file` without `cert_file`, stops the pipeline at startup.
- A missing or bad certificate file stops the pipeline at startup.
- An unknown field in the `tls` block stops the pipeline at startup. The old `tls.enabled` field is removed.
- A TLS failure (untrusted certificate, wrong host name, refused client certificate) stops the sink at once with the cause. DeltaForge does not retry it.

Warnings:

- When `insecure_skip_verify` is `true`, DeltaForge logs a warning at each start. The gauge `deltaforge_tls_verify_disabled{component}` is `1`.
- For a plaintext URL to a host that is not loopback, DeltaForge logs a warning.

A NATS server can ask for TLS on a `nats://` URL. Then DeltaForge uses TLS with
the trusted CAs above. Use `tls://` to make TLS necessary.

### Certificate expiry metric

The gauge `deltaforge_tls_certificate_expiry_timestamp_seconds{component, role, source}`
gives the expiry time (notAfter) of a certificate, as a Unix time in seconds.

| `role` | Certificate | `source` | Read |
| --- | --- | --- | --- |
| `client` | The first certificate of a client certificate file (`tls.cert_file`, `sslcert`, Kafka `ssl.certificate.location`) | The file path | When the component loads the file: at startup and at each new connection |
| `ca` | The certificate that expires first in a CA file DeltaForge loads (`tls.ca_file`, `sslrootcert`, Kafka `ssl.ca.location`, `--tls-ca-file`, the API client CA file) | The file path | Same |
| `server` | The first certificate of the API or metrics listener certificate file | The file path | At startup and at each reload of the file |
| `peer` | The certificate the server sent at the last verified handshake | The server name | At each handshake |

`component` is the sink (`sink <id>`), `schema registry`, `vault`, `otlp`,
`state store`, `postgres`, `mysql`, `api`, `metrics`, or `process` for the
`--tls-ca-file`. The public and system CAs are not reported.

Kafka uses its own TLS library, so its `peer` certificate is not reported. Use
`deltaforge preflight` to see it ([connection check](deployment-support.md#connection-check)).

Alert when a certificate expires in less than 14 days:

```promql
deltaforge_tls_certificate_expiry_timestamp_seconds - time() < 14 * 86400
```

## Batching

<table>
<tr>
<td>

```yaml
batch:
  max_events: 500
  max_bytes: 1048576
  max_ms: 1000
  respect_source_tx: true
  max_inflight: 2
```

</td>
<td>

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `max_events` | int | `2000` | Flush after this many events |
| `max_bytes` | int | `16777216` | Flush after the decoded memory of the batch reaches this limit (16 MiB) |
| `max_ms` | int | `50` | Flush after time (ms) |
| `respect_source_tx` | bool | `true` | Never split source transactions (except by `oversized_tx: split`) |
| `max_inflight` | int | `1` | Max concurrent batches |
| `max_tx_events` | int | `10000` (`split`), `250000` (`fail`) | Events of one source transaction before `oversized_tx` applies |
| `max_tx_bytes` | int | 16 MiB (`split`), 128 MiB (`fail`) | Decoded memory of one source transaction before `oversized_tx` applies (see [Capacity envelope](capacity-envelope.md#memory-of-a-held-transaction)) |
| `oversized_tx` | `split` \| `fail` | `split`; `fail` with an optional exactly-once Kafka sink, durable_v2 S3 or replay capture | A transaction above the caps: `split` delivers it in pieces of at most the batch size (`max_events`, `max_bytes`) (see [Guarantees](guarantees.md#large-transactions)); `fail` stops the pipeline |
| `source_queue_events` | int | `8192` | Items the queue between the source and the coordinator holds (1 to 4294967295) |
| `source_queue_bytes` | int | 2 x `max_bytes` (32 MiB) | Decoded memory the queue between the source and the coordinator holds (1 to 4294967295; see [Capacity envelope](capacity-envelope.md)) |

</td>
</tr>
</table>

---

## Commit policy

<table>
<tr>
<td>

```yaml
commit_policy:
  mode: required

# For quorum mode:
commit_policy:
  mode: quorum
  quorum: 2
```

</td>
<td>

| Mode | Description |
|------|-------------|
| `all` | Every sink must acknowledge before checkpoint |
| `required` | Only `required: true` sinks must acknowledge (default) |
| `quorum` | Checkpoint after `quorum` sinks acknowledge |

</td>
</tr>
</table>

---

## Schema sensing

Schema sensing automatically infers and tracks schema from event payloads. See the [Schema Sensing documentation](schemasensing.md) for detailed information on how it works, the memory bound, and API endpoints.

> **Performance tip**: Schema sensing can be CPU-intensive, especially with deep JSON inspection. Consider your throughput requirements when configuring:
> - Set `enabled: false` if you don't need runtime schema inference
> - Limit `deep_inspect.max_depth` to avoid traversing deeply nested structures
> - Increase `sampling.sample_rate` to analyze fewer events (e.g., 1 in 100 instead of 1 in 10)
> - Reduce `sampling.warmup_events` if you're confident in schema stability

<table>
<tr>
<td>

```yaml
schema_sensing:
  enabled: true
  deep_inspect:
    enabled: true
    max_depth: 3
    max_sample_size: 500
  sampling:
    warmup_events: 50
    sample_rate: 5
    structure_cache: true
    structure_cache_size: 50
  high_cardinality:
    enabled: true
    min_events: 100
    stable_threshold: 0.5
    min_dynamic_fields: 5
```

</td>
<td>

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `enabled` | bool | `false` | Enable schema sensing |
| `max_keys` | int | `1000` | Most sensed document keys per pipeline; the least recently used is removed past it |
| `promotion.mode` | string | `operator` | Who promotes a candidate schema: `operator` (API only) or `auto` (also the pipeline, once stable) |
| `promotion.stable_events` | int | `10000` | `auto`: sensed events without a change before promotion |
| `promotion.stable_secs` | int | `3600` | `auto`: seconds without a change before promotion |
| `contracts` | list | `[]` | `{key: "<namespace.table>:<column>", enforce: dlq \| fail}`: enforce the key's promoted version (see [Data Contracts](schemasensing.md#data-contracts)) |
| `changes.min_interval_secs` | int | `60` | At most one candidate change record per key per interval |
| `changes.retain` | int | `10000` | Change records kept for the API |
| `changes.url` | string | none | POST each change record (JSON), best effort |
| `changes.kafka` | object | none | `{brokers, topic, client_conf}`: produce each change record, best effort |
| `deep_inspect.enabled` | bool | `true` | Inspect nested JSON |
| `deep_inspect.max_depth` | int | `10` | Max nesting depth |
| `deep_inspect.max_sample_size` | int | `1000` | Max events for deep analysis |
| `sampling.warmup_events` | int | `1000` | Events of the pipeline to fully analyze first |
| `sampling.sample_rate` | int | `10` | After warmup, analyze 1 event in N |
| `sampling.structure_cache` | bool | `true` | Cache structure fingerprints |
| `sampling.structure_cache_size` | int | `100` | Max cached structures |
| `high_cardinality.enabled` | bool | `true` | Detect dynamic map keys |
| `high_cardinality.min_events` | int | `100` | Events before classification |
| `high_cardinality.stable_threshold` | float | `0.5` | Frequency for stable fields |
| `high_cardinality.min_dynamic_fields` | int | `5` | Min unique fields for map |

</td>
</tr>
</table>

---

## Metrics

By default no metric carries a `table` label, so a pipeline's series count does not depend on how many tables it captures. Per-table detail is opt-in:

```yaml
metrics:
  per_table:
    enabled: true
    max_tables: 100      # tables with their own series (1-10,000)
    lag_idle_secs: 300   # per-table lag disappears after this long without events (10-86,400)
```

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `per_table.enabled` | bool | `false` | Add `table` and `table_scope` labels to the per-table metrics (see [Observability](observability.md#metric-cardinality-and-per-table-detail)). |
| `per_table.max_tables` | int | `100` | The first `max_tables` distinct tables keep their own series for the life of the DeltaForge process (across restarts and delete/recreate of the pipeline); every other table shares one overflow series. Fixed once the pipeline has started with per-table detail: changing it is refused (before anything stops) until DeltaForge restarts. |
| `per_table.lag_idle_secs` | int | `300` | A table's `deltaforge_source_table_lag_seconds` series is removed after this many seconds without an event for it. |

Out-of-range values are rejected when the pipeline is created and by preflight.

## Complete examples

### MySQL to Kafka with Debezium envelope

```yaml
apiVersion: deltaforge/v1
kind: Pipeline
metadata:
  name: orders-mysql-to-kafka
  tenant: acme

spec:
  source:
    type: mysql
    config:
      id: orders-mysql
      dsn: ${MYSQL_DSN}
      tables:
        - shop.orders

  processors:
    - type: javascript
      id: transform
      inline: |
        function processBatch(events) {
          return events.map(event => {
            event.tags = (event.tags || []).concat(["normalized"]);
            return event;
          });
        }
      limits:
        mem_mb: 64
        timeout_ms: 500

  sinks:
    - type: kafka
      config:
        id: orders-kafka
        brokers: ${KAFKA_BROKERS}
        topic: orders
        envelope:
          type: debezium
        encoding: json
        required: true
        exactly_once: false
        client_conf:
          message.timeout.ms: "5000"

  batch:
    max_events: 500
    max_bytes: 1048576
    max_ms: 1000
    respect_source_tx: true
    max_inflight: 2

  commit_policy:
    mode: required
```

### PostgreSQL to Kafka with CloudEvents

```yaml
apiVersion: deltaforge/v1
kind: Pipeline
metadata:
  name: users-postgres-to-kafka
  tenant: acme

spec:
  source:
    type: postgres
    config:
      id: users-postgres
      dsn: ${POSTGRES_DSN}
      slot: deltaforge_users
      publication: users_pub
      tables:
        - public.users
        - public.user_sessions
      start_position: earliest

  sinks:
    - type: kafka
      config:
        id: users-kafka
        brokers: ${KAFKA_BROKERS}
        topic: user-events
        envelope:
          type: cloudevents
          type_prefix: "com.acme.users"
        encoding: json
        required: true

  batch:
    max_events: 500
    max_ms: 1000
    respect_source_tx: true

  commit_policy:
    mode: required
```

### Multi-sink with different formats

```yaml
apiVersion: deltaforge/v1
kind: Pipeline
metadata:
  name: orders-multi-sink
  tenant: acme

spec:
  source:
    type: mysql
    config:
      id: orders-mysql
      dsn: ${MYSQL_DSN}
      tables:
        - shop.orders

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

    # Redis cache uses native format
    - type: redis
      config:
        id: cache-redis
        uri: ${REDIS_URI}
        stream: orders-cache
        envelope:
          type: native
        required: false

  batch:
    max_events: 500
    max_ms: 1000
    respect_source_tx: true

  commit_policy:
    mode: required
```

### MySQL to NATS

```yaml
apiVersion: deltaforge/v1
kind: Pipeline
metadata:
  name: orders-mysql-to-nats
  tenant: acme

spec:
  source:
    type: mysql
    config:
      id: orders-mysql
      dsn: ${MYSQL_DSN}
      tables:
        - shop.orders
        - shop.order_items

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
        required: true

  batch:
    max_events: 500
    max_ms: 1000
    respect_source_tx: true

  commit_policy:
    mode: required
```