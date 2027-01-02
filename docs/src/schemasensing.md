# Schema Sensing

Schema sensing automatically infers and tracks schema structure from JSON event payloads. This complements the schema registry by discovering schema from data rather than database metadata.

## When to Use Schema Sensing

Schema sensing is useful when:

- **Source doesn't provide schema**: Some sources emit JSON without metadata
- **JSON columns**: Database JSON/JSONB columns have dynamic structure
- **Schema evolution tracking**: Detect when payload structure changes over time
- **Downstream integration**: Generate JSON Schema for consumers
- **Dynamic map keys**: Session IDs, trace IDs, or other high-cardinality keys in JSON

## How It Works

```
┌──────────────┐     ┌─────────────────┐     ┌──────────────────┐
│    Event     │────▶│  Schema Sensor  │────▶│  Inferred Schema │
│   Payload    │     │   (sampling)    │     │   + Fingerprint  │
└──────────────┘     └─────────────────┘     └──────────────────┘
                              │
                              ▼
                     ┌─────────────────┐
                     │ Structure Cache │
                     │ + HC Classifier │
                     └─────────────────┘
```

1. **Observation**: Events flow through the sensor during batch processing
2. **Sampling**: One decision per event, before any work. An event that is not sampled is not read (configurable rate)
3. **Deep inspection**: Nested JSON structures are recursively analyzed
4. **High-cardinality detection**: Dynamic map keys are classified and normalized
5. **Fingerprinting**: Schema changes are detected via SHA-256 fingerprints
6. **Caching**: Repeated structures skip full analysis for performance

## High-Cardinality Key Handling

JSON payloads often contain dynamic keys like session IDs, trace IDs, or user-generated identifiers:

```json
{
  "id": 1,
  "sessions": {
    "sess_abc123": {"user_id": 42, "started_at": 1700000000},
    "sess_xyz789": {"user_id": 43, "started_at": 1700000001}
  }
}
```

Without special handling, each unique key (`sess_abc123`, `sess_xyz789`) triggers a "schema evolution" event, causing:
- 0% cache hit rate
- Constant false evolution alerts
- Unbounded schema growth

### How It Works

DeltaForge uses probabilistic data structures (HyperLogLog, SpaceSaving) to classify fields:

| Classification | Description | Example |
|----------------|-------------|---------|
| **Stable fields** | Appear in most events | `id`, `type`, `timestamp` |
| **Dynamic fields** | Unique per event, high cardinality | `sess_*`, `trace_*`, `uuid_*` |

When dynamic fields are detected, the schema sensor:
1. **Normalizes keys**: Replaces `sess_abc123` with `<dynamic>` placeholder
2. **Uses adaptive hashing**: Structure cache ignores dynamic key names
3. **Produces stable fingerprints**: Same schema despite different keys

### Results

| Scenario | Without HC | With HC |
|----------|------------|---------|
| Nested dynamic keys | 100% evolution rate | <1% evolution rate |
| Top-level dynamic keys | 0% cache hits | >99% cache hits |
| Stable structs | Baseline | ~20% overhead during warmup, then ~0% |

## Configuration

<table>
<tr>
<td width="50%" valign="top">

### Example

```yaml
spec:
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
      confidence_threshold: 0.7
      reevaluate_interval: 10000
```

</td>
<td width="50%" valign="top">

### Options

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `enabled` | bool | `false` | Enable schema sensing |
| `promotion.mode` | string | `operator` | `operator` or `auto` (see [Promoted Schemas](#promoted-schemas)) |
| `max_keys` | int | `1000` | Most sensed document keys (`table:column`) per pipeline. Past it, the least recently used key is removed |
| **deep_inspect** |
| `enabled` | bool | `true` | Inspect nested JSON |
| `max_depth` | int | `10` | Max nesting depth |
| `max_sample_size` | int | `1000` | Max events for deep analysis |
| **sampling** |
| `warmup_events` | int | `1000` | Events of the pipeline analyzed before sampling starts |
| `sample_rate` | int | `10` | After warmup, analyze 1 event in N |
| `structure_cache` | bool | `true` | Cache structure hashes |
| `structure_cache_size` | int | `100` | Max cached per table |
| **high_cardinality** |
| `enabled` | bool | `true` | Detect dynamic map keys |
| `min_events` | int | `100` | Events before classification |
| `stable_threshold` | float | `0.5` | Frequency for stable fields |
| `min_dynamic_fields` | int | `5` | Min unique for map detection |
| `confidence_threshold` | float | `0.7` | Required confidence |
| `reevaluate_interval` | int | `10000` | Re-check interval (0=never) |

</td>
</tr>
</table>

## Inferred Types

Schema sensing infers these JSON types:

| Type | Description |
|------|-------------|
| `null` | JSON null value |
| `boolean` | true/false |
| `integer` | Whole numbers |
| `number` | Floating point numbers |
| `string` | Text values |
| `array` | JSON arrays (element types tracked) |
| `object` | Nested objects (fields recursively analyzed) |

For fields with varying types across events, all observed types are recorded.

## Schema Evolution

When schema structure changes, the sensor:

1. **Detects change**: Fingerprint differs from previous version
2. **Increments sequence**: The sequence counts the evolutions seen since this process started. It starts again after a restart or a takeover
3. **Logs evolution**: Emits a `debug` log with old/new fingerprints
4. **Updates cache**: New structure becomes current

Evolution events are available via the REST API and can trigger alerts.

## Stabilization

After observing enough events, a schema "stabilizes":

- Warmup phase completes
- Structure stops changing
- Sampling rate takes effect
- Cache hit rate increases

Stabilized schemas have `stabilized: true` in API responses.

## API Access

### List Inferred Schemas

```bash
curl http://localhost:8080/pipelines/my-pipeline/sensing/schemas
```

### Get Schema Details

```bash
curl http://localhost:8080/pipelines/my-pipeline/sensing/schemas/orders
```

### Export as JSON Schema

```bash
curl http://localhost:8080/pipelines/my-pipeline/sensing/schemas/orders/json-schema
```

### Cache Statistics

```bash
curl http://localhost:8080/pipelines/my-pipeline/sensing/stats
```

### Dynamic Map Classifications

```bash
curl http://localhost:8080/pipelines/my-pipeline/sensing/schemas/orders/classifications
```

Response:
```json
{
  "table": "orders",
  "paths": {
    "": {"stable_fields": ["id", "type", "timestamp"], "has_dynamic_fields": false},
    "sessions": {"stable_fields": [], "has_dynamic_fields": true, "unique_keys": 1523},
    "metadata": {"stable_fields": ["version"], "has_dynamic_fields": true, "unique_keys": 42}
  }
}
```

## Promoted Schemas

A candidate schema is what the sensor has seen so far: every document shape of
a key merged (a field seen in some documents only is optional). It changes as
documents change, and it never changes output. A **promoted** schema is a
version of a candidate that is stored in the state store, with a sequence per
document key (1, 2, 3, ...) that stays after a restart or a takeover. Later
releases write typed output from promoted versions; a promoted version never
changes once stored.

### The promoted subset

A promoted schema uses a closed subset that maps to Avro, Protobuf and Arrow:

| `type` | Meaning |
|--------|---------|
| `object` | Named `fields`; each field `required` (present in every document) or optional |
| `array` | `items` of one type |
| `string`, `boolean` | |
| `integer` | A 64-bit signed integer |
| `number` | A double |
| `json` | The value kept as JSON text |

Each type can be `nullable`; null fits only a nullable type (`json` too). What the subset cannot say (a field with two
types other than null, a map with dynamic keys, a value deeper than
`deep_inspect.max_depth`) is `json`: said explicitly, nothing lost. Example:

```json
{"type": "object", "fields": {
  "id": {"type": "integer", "required": true},
  "tags": {"type": "array", "items": {"type": "string"}},
  "note": {"type": "string", "nullable": true}
}}
```

### Promotion

- **By an operator** (the default): `POST /pipelines/{name}/sensing/schemas/{table}/{column}/promote`,
  optionally with an edited schema. See the [API reference](apireference.md#promote-a-document-schema).
- **Automatically**, with `promotion.mode: auto`: a candidate that did not change
  for `stable_events` sensed events and `stable_secs` seconds is promoted. Only
  events whose structure the candidate already holds count; a stabilized key
  still inspects every new structure.

```yaml
schema_sensing:
  enabled: true
  promotion:
    mode: auto            # operator (default) or auto
    stable_events: 10000
    stable_secs: 3600
```

### Typed output

From a promotion on, the JSON column (or JSONB) is written typed by the Avro and
Protobuf encodings: a document that fits its promoted version as a nested record
or message, a document that does not fit as its original text (counted by
`deltaforge_sensing_documents_unfit_total`). See
[Typed JSON columns](envelopes.md#typed-json-columns). The native JSON encoding is
unchanged (the document is JSON already). In S3 Parquet files the text column is
unchanged and typed columns are added beside it (see
[S3 sink](sinks/s3.md#typed-json-columns)). Untyped document columns (MongoDB
documents, processor extensions) keep their text for now.

Sensing reads the content of JSON and JSONB columns (on sampled events), as well
as untyped document columns and processor extensions.

Each version records `from_version`: the first event commit version it applies
to (the last one the pipeline sensed + 1). An event uses the last version whose
`from_version` is at or below its own commit version, so a replay uses the same
version as the first delivery. A version starts past every commit version the
sinks acknowledged (their stored checkpoints) and every one sensed: after a restart
or a takeover from a slower sink's checkpoint, the events sent again keep their
version. After a restart, a promotion waits until the pipeline has sensed an event
(`409` before). Deleting the pipeline
removes its promoted schemas. The counter
`deltaforge_sensing_promotions_total{pipeline,by}` counts promotions.

## Data Contracts

A contract enforces the promoted version of a document key. A document that does
not fit the version for its event's commit version is not delivered:

```yaml
schema_sensing:
  enabled: true
  contracts:
    - key: "shop.orders:attrs"   # <namespace.table>:<column>, as the API names keys
      enforce: dlq               # dlq | fail
```

- `dlq`: the event goes to the pipeline DLQ (sink `contract`, error
  `document_contract_violated: <key> (version <n>) at <path>: expected <type>,
  found <type>`) and to no sink. The rest of the batch is delivered. Without a DLQ,
  or when the DLQ does not keep the entry, the batch stops as with `fail`: an event
  is never dropped.
- `fail`: the batch stops before any sink receives it, with incident
  `document_contract_violated` (evidence: `document_key`, `document_path`,
  `expected_type`, `observed_type`). The checkpoint stays before the batch.
- The check runs after processors (on what the sinks would receive), on the after
  image (a delete is not checked). An event without a commit version (made by a
  processor), or a key without a promoted version yet, is not checked. A number a
  64-bit integer or a double cannot hold exactly does not fit.
- The key's name is a column, or a processor-added extension when the event has
  no column of that name (schema sensing keys both the same way). A null or
  absent document is checked as JSON null. A value that is not a document (for
  example a `TEXT` value after a column type change) does not fit: the error names
  its type, never its text. A PostgreSQL value the source did not send (unchanged
  TOAST) is not checked.
- When one event breaks a `fail` contract and a `dlq` contract, `fail` applies,
  whatever the column order.
- A replay makes the same decision: `dlq` leaves the event out (live delivery put
  it in the DLQ), `fail` fails the replay job.
- Contracts need `enabled: true`. Counter:
  `deltaforge_sensing_contract_violations_total{pipeline,enforce}`.

## Schema Change Records

A new candidate, a changed candidate and a promotion each make a record: the key,
the kind (`candidate_new`, `candidate_changed`, `promoted`), the old and new
fingerprints, the promoted sequence, and the paths that changed
(`diff: {added, removed, retyped}`, paths such as `$.a.b` and `$.items[]`).

```yaml
schema_sensing:
  changes:
    min_interval_secs: 60   # at most one candidate record per key per interval
    retain: 10000           # records kept for the API
    url: "https://hooks.example/schema"      # optional: POST each record (JSON)
    kafka:                                   # optional: produce each record
      brokers: "kafka:9092"
      topic: "schema-changes"                # the record key is the document key
```

- A candidate change within `min_interval_secs` of the key's last record waits: the
  next record's diff is against the last published schema, so no change is hidden
  (`deltaforge_sensing_changes_suppressed_total`). Promotions always make a record.
- `GET /pipelines/{name}/sensing/changes?since=<seq>&limit=<n>` lists the kept
  records, oldest first.
- Publishing is best effort: 3 attempts per record; a record that is not published
  stays in the store (`deltaforge_sensing_change_publish_failures_total`).
  Deleting the pipeline removes its records.

## Memory Bound

The sensor keeps state for each document key (`table:column`). `max_keys`
sets the most keys that one pipeline keeps. When a new key comes and the
sensor has `max_keys` keys, the sensor removes the key that it used least
recently, with all of its state. If that key comes back, the sensor senses
it again from the start.

The counter `deltaforge_sensing_keys_overflowed_total{pipeline}` counts
the removed keys. If it increases continuously, increase `max_keys` or
limit the sensed tables with `tables.include`.

The sensor keeps its state in memory only. A restart or a takeover starts
it again from empty.

## Performance Considerations

### Sampling Tradeoffs

| Setting | Effect |
|---------|--------|
| Higher `warmup_events` | Better initial accuracy, slower stabilization |
| Higher `sample_rate` | Lower CPU usage, slower evolution detection |
| Larger `structure_cache_size` | More memory, better hit rate |

### Recommended Settings

**High-throughput pipelines** (>10k events/sec):
```yaml
sampling:
  warmup_events: 100
  sample_rate: 10
  structure_cache: true
  structure_cache_size: 100
high_cardinality:
  enabled: true
  min_events: 200
```

**Schema evolution monitoring**:
```yaml
sampling:
  warmup_events: 25
  sample_rate: 2
  structure_cache: true
high_cardinality:
  enabled: true
  min_events: 50
```

**Payloads with dynamic keys** (session stores, feature flags):
```yaml
sampling:
  structure_cache: true
  structure_cache_size: 50
high_cardinality:
  enabled: true
  min_events: 100
  min_dynamic_fields: 3
  stable_threshold: 0.5
```

**Development/debugging**:
```yaml
sampling:
  warmup_events: 10
  sample_rate: 1  # Analyze every event
high_cardinality:
  enabled: true
  min_events: 20  # Faster classification
```

## Example: JSON Column Sensing

For tables with JSON columns, sensing reveals the internal structure:

```yaml
# Database schema shows: metadata JSON
# Sensing reveals:
fields:
  - name: "metadata.user_agent"
    types: ["string"]
    nullable: false
  - name: "metadata.ip_address"
    types: ["string"]
    nullable: true
  - name: "metadata.tags"
    types: ["array"]
    array_element_types: ["string"]
```

This enables downstream consumers to understand JSON column structure without manual documentation.

## Metrics

Schema sensing emits these Prometheus metrics:

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `deltaforge_schema_events_total` | Counter | `pipeline` | Total events observed |
| `deltaforge_schema_sensing_cache_hits_total` | Counter | `pipeline` | Structure cache hits |
| `deltaforge_schema_sensing_cache_misses_total` | Counter | `pipeline` | Structure cache misses |
| `deltaforge_schema_evolutions_total` | Counter | `pipeline` | Schema evolutions detected |
| `deltaforge_schema_tables_total` | Gauge | `pipeline` | Tables with detected schemas |
| `deltaforge_schema_dynamic_maps_total` | Gauge | `pipeline` | Paths classified as dynamic maps |
| `deltaforge_schema_sensing_seconds` | Histogram | `pipeline` | Per-event sensing latency |

With [per-table detail](observability.md#metric-cardinality-and-per-table-detail) enabled, the counters and the histogram also carry `table` and `table_scope` (bounded by `metrics.per_table.max_tables`).

### Example Queries

```promql
# Cache hit rate per pipeline
sum(rate(deltaforge_schema_sensing_cache_hits_total[5m])) by (pipeline)
/
sum(rate(deltaforge_schema_events_total[5m])) by (pipeline)

# Schema evolution rate (should be near zero after warmup)
sum(rate(deltaforge_schema_evolutions_total[5m])) by (pipeline)

# P99 sensing latency
histogram_quantile(0.99, rate(deltaforge_schema_sensing_seconds_bucket[5m]))
```