<p align="center">
  <img src="assets/deltaforge-blc.png" width="150" alt="DeltaForge">
</p>
<p align="center">
  <a href="https://github.com/vnvo/deltaforge/actions/workflows/ci.yml">
    <img src="https://github.com/vnvo/deltaforge/actions/workflows/ci.yml/badge.svg" alt="CI">
  </a>
  <a href="https://github.com/vnvo/deltaforge/releases">
    <img src="https://img.shields.io/github/v/release/vnvo/deltaforge" alt="Release">
  </a>
  <a href="https://vnvo.github.io/deltaforge">
    <img src="https://img.shields.io/badge/docs-online-blue.svg" alt="Docs">
  </a>
  <a href="https://github.com/vnvo/deltaforge/pkgs/container/deltaforge">
    <img src="https://img.shields.io/badge/ghcr.io-deltaforge-blue?logo=docker" alt="GHCR">
  </a>
  <a href="https://hub.docker.com/r/vnvohub/deltaforge">
    <img src="https://img.shields.io/docker/pulls/vnvohub/deltaforge?logo=docker" alt="Docker Pulls">
  </a>
  <img src="https://img.shields.io/badge/arch-amd64%20%7C%20arm64-green" alt="Arch">
  <a href="https://coveralls.io/github/vnvo/deltaforge?branch=main">
    <img src="https://coveralls.io/repos/github/vnvo/deltaforge/badge.svg?branch=main" alt="Coverage Status">
  </a>
  <img src="https://img.shields.io/badge/rustc-1.93+-orange.svg" alt="MSRV">
  <img src="https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg" alt="License">
</p>

> A versatile, high-performance Change Data Capture (CDC) engine built in Rust.

> ⚠️ **Status:** Active development. APIs, configuration, and semantics may change.

DeltaForge streams database changes into downstream systems like Kafka, Redis, NATS, and S3 object storage - giving you full control over routing, transformation, and delivery. Built-in schema discovery automatically infers and tracks the shape of your data as it flows through, including deep inspection of nested JSON structures.

> DeltaForge is _not_ a DAG based stream processor. It is a focused CDC engine meant to replace tools like Debezium when you need a lighter, cloud-native, and more customizable runtime.

## Quick Start

Get DeltaForge running in under 3 minutes:

<table>
<tr>
<td width="50%" valign="top">

### Minimal Pipeline Config
```yaml
# pipeline.yaml
apiVersion: deltaforge/v1
kind: Pipeline
metadata:
  name: my-first-pipeline
  tenant: demo

spec:
  source:
    type: mysql
    config:
      id: mysql-src
      dsn: ${MYSQL_DSN}
      tables: [mydb.users]

  processors: []

  sinks:
    - type: kafka
      config:
        id: kafka-sink
        brokers: ${KAFKA_BROKERS}
        topic: users.cdc
```

</td>
<td width="50%" valign="top">

### Run it with Docker
```bash
docker run --rm \
  -e MYSQL_DSN="mysql://user:pass@host:3306/mydb" \
  -e KAFKA_BROKERS="kafka:9092" \
  -v $(pwd)/pipeline.yaml:/etc/deltaforge/pipeline.yaml:ro \
  ghcr.io/vnvo/deltaforge:latest \
  --config /etc/deltaforge/pipeline.yaml
```

### Deploy on Kubernetes

```bash
helm install deltaforge ./deploy/helm/deltaforge \
  --set secrets.create=true \
  --set secrets.data.MYSQL_USER=cdc_user \
  --set secrets.data.MYSQL_PASSWORD=s3cret
```

See the [Helm chart README](deploy/helm/deltaforge/README.md) for full configuration.

That's it! DeltaForge streams changes from `mydb.users` to Kafka.

**Want Debezium-compatible output?**
```yaml
sinks:
  - type: kafka
    config:
      id: kafka-sink
      brokers: ${KAFKA_BROKERS}
      topic: users.cdc
      envelope:
        type: debezium
```

Output: `{"schema":null,"payload":{...}}`

📘 [Full docs](https://vnvo.github.io/deltaforge) · [Configuration reference](#configuration-schema)

</td>
</tr>
</table>

## The Tech

| Built with | Sources | Processors | Sinks | Encodings | Output Formats |
|:---:|:---:|:---:|:---:|:---:|:---:|
| Rust | MySQL · MariaDB · PostgreSQL | JavaScript · Outbox · Flatten · Filter | Kafka · Redis · NATS · HTTP · S3 · ClickHouse · Elasticsearch | JSON · Avro | Native · Debezium · CloudEvents |

## Features

- **Sources**
  - MySQL binlog CDC with GTID support
  - MariaDB binlog CDC with MariaDB GTIDs (10.11, 11.4, 11.8)
  - PostgreSQL logical replication via pgoutput
  - Initial snapshot/backfill for existing tables (MySQL, MariaDB and PostgreSQL)
    - resumes at table granularity after interruption, with binlog/WAL retention validation and background guards
  - Automatic failover handling: server identity detection, checkpoint reachability verification, schema drift reconciliation, and configurable halt-on-drift policy
- **Schema Registry**
  - Source-owned schema types (source native semantics)
  - Schema change detection and versioning
  - SHA-256 fingerprinting for stable change detection

- **Schema Sensing**
  - Automatic schema inference from JSON event payloads
  - Deep inspection for nested JSON structures
  - High-cardinality key detection (session IDs, trace IDs, dynamic maps)
  - Configurable sampling with warmup and cache optimization
  - Drift detection comparing DB schema vs observed data
  - JSON Schema export for downstream consumers

- **Checkpoints**
  - Per-sink independent checkpoints — fastest sink never waits for slowest
  - Pluggable backends (File, SQLite with versioning, in-memory)
  - Configurable commit policies (all, required, quorum)
  - Transaction boundary preservation (`respect_source_tx: true` by default)

- **Dead Letter Queue**
  - Poison events (serialization/routing failures) routed to DLQ instead of blocking pipeline
  - REST API: inspect, filter by sink/error, ack, purge
  - Overflow policies: drop_oldest, reject, block
  - Built on existing storage backend — no additional infrastructure

- **Processors**
  - JavaScript processor on QuickJS, with enforced time and memory limits:
    - Run user defined functions (UDFs) in JS to transform batches of events
  - Outbox processor:
    - Transactional outbox pattern with routing and raw payload delivery support
  - Flatten processor:
    - Native Rust processor that collapses nested JSON into top-level `parent__child` keys
  - Filter processor:
    - Native Rust processor for dropping events by op type, table pattern, or field predicates (eq, ne, gt, in, regex, changed, and more)

- **Sinks**
  - Kafka producer sink (via `rdkafka`) - transactional atomic-batch delivery via the transactional producer (`read_committed` consumers never see a partial batch); at-least-once across restart, so dedup on event `id` for exactly-once end to end
  - Redis stream sink — idempotency keys for consumer-side dedup
  - NATS JetStream sink (via `async_nats`) — server-side dedup via `Nats-Msg-Id`
  - Amazon SQS and SNS sinks: standard or FIFO (order per group, deduplication by the event id)
  - Amazon Kinesis sink: order per partition key (default: the table and primary key)
  - Google Cloud Pub/Sub sink: order per ordering key (default: the table and primary key)
  - Azure Event Hubs through the Kafka sink (its Kafka endpoint)
  - HTTP/Webhook sink — POST/PUT to any URL with custom headers, URL templates, batch mode
  - S3 / object-storage sink — Parquet or JSON Lines to any S3-compatible store (AWS S3, MinIO); Hive-partitioned by table + UTC date, atomic multipart-complete visibility, size/count/age file rolling, DDL-derived typed columns (native Decimal128, List/Map), per-row DLQ
  - ClickHouse sink — HTTP + RowBinary; change-log (`MergeTree`) or current-state upsert (`ReplacingMergeTree`) selected by target engine; auto table creation from source DDL; per-row DLQ
  - Elasticsearch sink — HTTP `_bulk`; current-state mirror upserted by primary key with `version_type=external` (idempotent, order-correct replay); deletes remove docs; per-table index templating; explicit index mapping generated from source DDL (decimals → `scaled_float`, dates → `date`); basic / API-key auth + TLS; per-row DLQ
  - Dynamic routing: per-event topic/stream/subject/URL via templates or JavaScript
  - Configurable envelope formats: Native, Debezium, CloudEvents
  - JSON and Avro wire encoding (Avro with Confluent Schema Registry, DDL-derived type-accurate schemas)

### Event Output Formats

DeltaForge supports multiple envelope formats for ecosystem compatibility:

| Format | Output | Use Case |
|--------|--------|----------|
| `native` | `{"op":"c","after":{...},"source":{...}}` | Lowest overhead; the shape Debezium consumers read with `schemas.enable=false` |
| `debezium` | `{"schema":null,"payload":{...}}` | Consumers that parse the `payload` wrapper (`schema` is always `null`) |
| `cloudevents` | `{"specversion":"1.0","type":"...","data":{...}}` | CNCF-standard, event-driven systems |

🔄 **Debezium Compatibility**: with `JsonConverter` and `schemas.enable=false` (the common Kafka configuration), Debezium emits the change object unwrapped (`before`, `after`, `source`, `op`, `ts_ms`). That is the shape of DeltaForge's **native** envelope, the default. The `debezium` envelope's `{"schema": null, "payload": ...}` wrapper is not that format: it matches schemas-enabled output structurally, without the schema.

> 💡 **Migrating from Debezium?** If your consumers use `schemas.enable=false`, keep the native envelope (do not configure `debezium`) and check the `source` fields they read (DeltaForge's `source` block differs from a Debezium connector's). Message keys differ: the default key is the text `db.table|<primary key values>` (the same for inserts, updates and deletes), not a structured key ([details](docs/src/envelopes.md#native-default)). For consumers expecting Avro with Schema Registry, configure `encoding: { type: avro, schema_registry_url: "http://sr:8081" }`: DeltaForge produces the standard Confluent wire format.

See [Envelope Formats](docs/src/envelopes.md) for detailed examples and wire format specifications.

## Documentation

- 📘 Online docs: <https://vnvo.github.io/deltaforge>
- 🔒 [Guarantees & Correctness](docs/src/guarantees.md) — delivery tiers, ordering model, transaction boundaries, failure isolation, retry behavior
- ⎈ [Helm Chart](deploy/helm/deltaforge/README.md) — Kubernetes deployment with StatefulSet, PVC, ServiceMonitor
- 🛠 Local: `mdbook serve docs` (browse at <http://localhost:3000>)

## Local development helper

Use the bundled `dev.sh` CLI to spin up the dependency stack and run common workflows consistently:

```bash
./dev.sh up     # start Postgres, MySQL, Kafka, Redis, NATS from docker-compose.dev.yml
./dev.sh ps     # view container status
./dev.sh check  # fmt --check + clippy + tests (matches CI)
```

Enable the pre-push hook once per clone to run the CI lint checks (`cargo fmt --check`
+ `cargo clippy -D warnings`) before every push, so lint failures are caught locally:

```bash
git config core.hooksPath .githooks   # run once; git push --no-verify to skip
```

See the [Development guide](docs/src/development.md) for the full layout and additional info.

## Container image

Pre-built multi-arch images (amd64/arm64) are available:
```bash
# From GitHub Container Registry
docker pull ghcr.io/vnvo/deltaforge:latest

# From Docker Hub
docker pull vnvohub/deltaforge:latest

# Debug variant (includes shell)
docker pull ghcr.io/vnvo/deltaforge:latest-debug
```

Or build locally:
```bash
docker build -t deltaforge:local .
```

Run it by mounting your pipeline specs (environment variables are expanded inside the YAML) and exposing the API and metrics ports:

```bash
docker run --rm \
  -p 8080:8080 -p 9000:9000 \
  -v $(pwd)/examples/dev.yaml:/etc/deltaforge/pipelines.yaml:ro \
  -v deltaforge-data:/data \
  deltaforge:local \
  --config /etc/deltaforge/pipelines.yaml
```

or with env variables to be expanded inside the provided config:
```bash
# pull the container
docker pull ghcr.io/vnvo/deltaforge:latest

# run it
docker run --rm \
  -p 8080:8080 -p 9000:9000 \
  -e MYSQL_DSN="mysql://user:pass@host:3306/db" \
  -e KAFKA_BROKERS="kafka:9092" \
  -v $(pwd)/pipeline.yaml:/etc/deltaforge/pipeline.yaml:ro \
  -v deltaforge-data:/data \
  ghcr.io/vnvo/deltaforge:latest \
  --config /etc/deltaforge/pipeline.yaml
```

The container persists state to a SQLite database at `./data/deltaforge.db` by default — override with `--storage-backend` / `--storage-path`. In the published (`scratch`-based) image the working directory is `/`, so that path resolves to `/data/deltaforge.db`; mount a volume at `/data` to persist state across restarts. The control-plane API listens on `0.0.0.0:8080` and metrics on `:9000`.

> **Note:** the published production image currently runs as **root**. Run it with a read-only root filesystem and a dropped capability set, or use your orchestrator's `runAsUser`, until the non-root image variant lands.


## Architecture Highlights

### Delivery Guarantees

All sinks are **at-least-once**. Kafka `exactly_once: true` adds **transactional atomic-batch delivery** (a `read_committed` consumer sees a whole batch or none of it); across a restart a committed batch can be replayed as a new transaction, so consumers dedup on event `id` to reach exactly-once end to end. NATS adds server-side dedup (`Nats-Msg-Id`), Redis adds consumer-side dedup (`idempotency_key`). Checkpoints are saved only after sink acknowledgement, never before.

Each sink maintains its own independent checkpoint, so a fast sink is not held back by a slow one while the pipeline runs. On restart the source replays from the minimum checkpoint across all sinks; sinks that were ahead are re-delivered those events and must dedup (recovery is not selective per sink).

```
Source → Processor → Sinks (deliver concurrently) → Policy check → Per-sink checkpoints
```

Transaction boundaries are preserved: all rows from one database transaction appear in the same batch (`respect_source_tx: true` by default). A batch is the unit of delivery accounting - a sink's checkpoint advances only if the whole batch succeeds. Consumer-visible atomicity of that batch holds only for a transactional sink (Kafka `exactly_once: true`) and only within one delivery; DeltaForge does not provide atomic commit across heterogeneous sinks.

📘 Full details: [Guarantees & Correctness](docs/src/guarantees.md)

### Schema-Checkpoint Correlation

The schema registry tracks schema versions with sequence numbers and optional checkpoint correlation. During replay, events are interpreted with the schema that was active when they were produced - even if the table structure has since changed.

### Source-Owned Schemas

Unlike tools that normalize all databases to a universal type system, DeltaForge lets each source define its own schema semantics. MySQL schemas capture MySQL types (`bigint(20) unsigned`, `json`), PostgreSQL schemas preserve arrays and custom types. No lossy normalization, no universal type maintenance burden.


## API

The REST API exposes JSON endpoints for liveness, readiness, and pipeline lifecycle
management. Routes key pipelines by the `metadata.name` field from their specs and
return `PipeInfo` payloads that include the pipeline name, status, and full
configuration.

### Health

- `GET /health` - lightweight liveness probe returning `ok`.
- `GET /ready` - readiness view returning `{"status":"ready","pipelines":[...]}`
  with the current pipeline states.

### Pipeline management

- `GET /pipelines` - list all pipelines with their current status and config.
- `POST /pipelines` - create a new pipeline from a full `PipelineSpec` document.
- `GET /pipelines/{name}` - get a single pipeline by name.
- `PATCH /pipelines/{name}` - apply a partial JSON patch to an existing pipeline
  (e.g., adjust batch or connection settings) and restart it with the merged spec.
- `DELETE /pipelines/{name}` - permanently delete a pipeline.
- `POST /pipelines/{name}/pause` - pause ingestion and processing for the pipeline.
- `POST /pipelines/{name}/resume` - resume a paused pipeline.
- `POST /pipelines/{name}/stop` - stop a running pipeline.

### Schema endpoints

- `GET /pipelines/{name}/schemas` - list DB schemas for the pipeline.
- `GET /pipelines/{name}/sensing/schemas` - list inferred schemas (from sensing).
- `GET /pipelines/{name}/sensing/schemas/{table}` - get inferred schema details.
- `GET /pipelines/{name}/sensing/schemas/{table}/json-schema` - export as JSON Schema.
- `GET /pipelines/{name}/sensing/schemas/{table}/classifications` - get dynamic map classifications.
- `GET /pipelines/{name}/drift` - get drift detection results.
- `GET /pipelines/{name}/sensing/stats` - get schema sensing cache statistics.


## Configuration schema

Pipelines are defined as YAML documents that map directly to the internal `PipelineSpec` type. 
Environment variables are expanded before parsing, so secrets and URLs can be injected at runtime.

<table>
<tr>
<td width="50%" valign="top">

### Full Example

```yaml
metadata:
  name: orders-mysql-to-kafka
  tenant: acme

spec:
  sharding:
    mode: hash
    count: 4
    key: customer_id

  source:
    type: mysql
    config:
      id: orders-mysql
      dsn: ${MYSQL_DSN}
      tables:
        - shop.orders
        - shop.outbox
      outbox:
        tables: ["shop.outbox"]
      snapshot:
        mode: initial

  processors:
    - type: javascript
      id: my-custom-transform
      inline: |
        function processBatch(events) {
          return events;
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
    - type: redis
      config:
        id: orders-redis
        uri: ${REDIS_URI}
        stream: orders
        envelope:
          type: native
        encoding: json
  
  batch:
    max_events: 500
    max_bytes: 1048576
    max_ms: 1000
    respect_source_tx: true

  commit_policy:
    mode: quorum
    quorum: 2

  schema_sensing:
    enabled: true
    deep_inspect:
      enabled: true
      max_depth: 3
    sampling:
      warmup_events: 50
      sample_rate: 5
    high_cardinality:
      enabled: true
      min_events: 100
```

</td>
<td width="50%" valign="top">

### Key fields

| Field | Description |
|-------|-------------|
| **`metadata`** | |
| `name` | Pipeline identifier (used in API routes and metrics) |
| `tenant` | Business-oriented tenant label |
| **`spec.source`** | Database source - [MySQL](docs/src/sources/mysql.md), [PostgreSQL](docs/src/sources/postgres.md), etc. |
| `type` | `mysql`, `postgres`, etc. |
| `config.id` | Unique identifier for checkpoints |
| `config.dsn` | Connection string (supports `${ENV_VAR}`) |
| `config.tables` | Table patterns to capture |
| `config.outbox` | Tag outbox tables/prefixes with `__outbox` sentinel for the outbox processor |
| `config.snapshot` | Initial load: `mode` (`never`/`initial`/`always`), `chunk_size`, `max_parallel_tables` |
| `config.on_schema_drift` | `adapt` (default) — continue after failover schema drift; `halt` — stop for operator intervention |
| **`spec.processors`** | Optional transforms - see [Processors](docs/src/configuration.md#processors) |
| `type` | `javascript`, `outbox`, `flatten`, `filter` |
| `inline` | JavaScript code for batch processing |
| `limits` | CPU, memory, and timeout limits |
| **`spec.sinks`** | One or more sinks - see [Sinks](docs/src/sinks/README.md) |
| `type` | `kafka`, `redis`, `nats`, `http`, `s3`, `clickhouse`, `elasticsearch`, `postgres`, `mysql`, `sqs`, `sns`, `kinesis` or `pubsub` |
| `config.envelope` | Output format: `native`, `debezium`, or `cloudevents` - see [Envelopes](docs/src/envelopes.md) |
| `config.encoding` | Wire encoding: `json` (default) or `avro` (with Schema Registry) - see [Envelopes](docs/src/envelopes.md) |
| `config.required` | Whether sink must ack for checkpoint (`true` default) |
| **`spec.batch`** | Commit unit thresholds - see [Batching](docs/src/configuration.md#batching) |
| `max_events` | Flush after N events (default: 500) |
| `max_bytes` | Flush after size limit (default: 1MB) |
| `max_ms` | Flush after time (default: 1000ms) |
| `respect_source_tx` | Keep source transactions intact (`true` default) |
| **`spec.commit_policy`** | Checkpoint gating - see [Commit policy](docs/src/configuration.md#commit-policy) |
| `mode` | `all`, `required` (default), or `quorum` |
| `quorum` | Number of sinks for quorum mode |
| **`spec.schema_sensing`** | Runtime schema inference - see [Schema sensing](docs/src/schemasensing.md) |
| `enabled` | Enable schema sensing (`false` default) |
| `deep_inspect` | Nested JSON inspection settings |
| `sampling` | Sampling rate and warmup config |
| `high_cardinality` | Dynamic key detection settings |

📘 Full reference: [Configuration docs](docs/src/configuration.md)

View actual examples: [Example Configurations](docs/src/examples/README.md)

</td>
</tr>
</table>

## Roadmap

- [x] Outbox pattern support
- [x] Flatten processor
- [x] Filter processor
- [x] Persistent schema registry (SQLite, then PostgreSQL)
- [x] Snapshot/backfill (initial load for existing tables)
- [x] HTTP/Webhook sink
- [x] Dead letter queue with per-event routing
- [x] Per-sink independent checkpoints
- [x] Transactional atomic-batch delivery (Kafka transactions; at-least-once across restart)
- [x] Avro encoding with Confluent Schema Registry
- [x] Helm chart for Kubernetes deployment
- [x] S3/Parquet/JSON Lines sink
- [x] ClickHouse sink (change-log + current-state upsert, auto table creation)
- [ ] Event replay from DLQ journal
- [ ] Kubernetes operator (PipelineTemplate + PipelinePool)


## License

Licensed under either of

- **MIT License** (see [`LICENSE-MIT`](./LICENSE-MIT))
- **Apache License, Version 2.0** (see [`LICENSE-APACHE`](./LICENSE-APACHE))

at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted
for inclusion in this project by you shall be dual licensed as above, without
additional terms or conditions.