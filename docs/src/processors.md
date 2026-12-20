# Processors

Processors can transform, modify or take extra action per event batch between the source and sinks. They run in the order listed in `spec.processors`, and each receives the output of the previous one. A processor can modify events, filter them out, or add routing metadata.

## Available Processors

| Processor | Description |
|-----------|-------------|
| [`javascript`](#javascript) | Custom transformations using V8-powered JavaScript |
| [`outbox`](#outbox) | Transactional outbox pattern - extracts payload, resolves topic, sets routing headers |
| [`flatten`](#flatten) | Flatten nested JSON objects into conmbined keys |
| [`filter`](#filter) | Drop events by op type, table pattern, or field value |
| [`transaction`](#transaction) | One grouped event per source transaction, with the transaction's rows of the listed tables |


## JavaScript

Run arbitrary JavaScript against each event batch. Uses the V8 engine via `deno_core` for near-native speed.

```yaml
processors:
  - type: javascript
    id: enrich
    inline: |
      function processBatch(events) {
        return events.map(e => {
          e.tags = ["processed"];
          return e;
        });
      }
    limits:
      cpu_ms: 50
      mem_mb: 128
      timeout_ms: 500
```

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `id` | string | *(required)* | Processor identifier |
| `inline` | string | *(required)* | JavaScript source code |
| `limits.cpu_ms` | int | – | ⚠️ Accepted by the parser but **not yet enforced** |
| `limits.mem_mb` | int | – | ⚠️ Accepted by the parser but **not yet enforced** |
| `limits.timeout_ms` | int | – | ⚠️ Accepted by the parser but **not yet enforced** |

> ⚠️ **`limits` are not currently enforced.** The fields deserialize but the JS runtime applies only a fixed ~5s reply timeout per batch — there is no CPU-time or heap limiting yet.

### Performance

JavaScript processing adds a fixed overhead per batch plus linear scaling per event. Benchmarks show ~70K+ events/sec throughput with typical transforms — roughly 61× slower than native Rust processors, but sufficient for most workloads. If you need higher throughput, keep transform logic simple or move heavy processing downstream.

### Tips

- Return an empty array to drop all events in a batch.
- Return multiple copies of an event to fan out.
- 64-bit integers (BIGINT, bigint) reach scripts as exact decimal strings, so no value passes through a JavaScript number.
- `transactions(events)` returns the batch grouped by source transaction, in source order: `[{id, split, events}]`. With `batch.respect_source_tx` on (the default) a batch holds whole transactions only, except a transaction above the transaction cap with `oversized_tx: split`: its group holds a piece of it and has `split` `true`. An event outside a transaction (a snapshot row) is a group of its own with `id` `null`.
- A batch can be processed again after a restart (it is delivered again from the last checkpoint), and which transactions share a batch can differ then. For the same output on every run, build each output only from its own transaction's events, and do not use the current time or random values.

### Values and types

Scripts see each event's native JSON rendering (see [Data Types](types.md)).
Column types stay outside the script, from the event's schema version, and
each returned row is typed again:

- a value the script left as it was comes back exactly as it was;
- a changed value of a table column (including one that was NULL or a
  PostgreSQL unchanged TOAST value) must be a valid value of the column's
  declared type (ENUM and SET values must be declared labels), or the batch
  fails;
- a removed field is removed;
- a field the table does not have becomes a document extension: native JSON
  shows it in the row; typed sinks carry it in their extension slot
  (`after_extensions`, ClickHouse `_extensions`), never as a column.

If the event's schema version cannot be resolved, a changed or added value
fails the batch rather than losing its type.

## Transaction

Groups the rows of one source transaction into one event. Use it to publish
one message per business transaction, for example an order and its items
written in one transaction, instead of one message per row.

```yaml
processors:
  - type: transaction
    id: orders_tx
    tables: ["shop.orders", "shop.order_items"]
    topic: orders.placed
    key: shop.orders.id
```

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `id` | string | *(required)* | Processor identifier |
| `tables` | array | *(required)* | The tables whose rows are grouped (`namespace.table` patterns) |
| `keep_rows` | bool | `true` | Whether the grouped row events also pass on. Rows of other tables always pass on |
| `topic` | string | – | The grouped event's topic (`routing.topic`); without it the sink's topic |
| `key` | string | – | `<namespace>.<table>.<column>`: the grouped event's key is that column's value in the transaction's first row of that table. No such row, or `NULL`: no key |
| `max_rows` | int | `10000` | Most rows in one grouped event |
| `max_bytes` | int | `1048576` | Most bytes of rendered rows in one grouped event |

For each source transaction with rows of `tables`, one grouped event follows
the transaction's last event and ends the transaction (`tx_end`):

```json
{"op": "c",
 "after": {
   "transaction": {"id": "<GTID or xid>", "rows": 3},
   "tables": {
     "shop.orders": [{"op": "c", "before": null, "after": {"id": 7, "total": 30}}],
     "shop.order_items": [
       {"op": "c", "before": null, "after": {"id": 1, "order_id": 7}},
       {"op": "c", "before": null, "after": {"id": 2, "order_id": 7}}]}}}
```

- Rows are in source order within each table, with their images as row
  events carry them. A column the source did not send is listed in the row's
  `unchanged_columns` and has no value.
- Snapshot rows have no transaction and are never grouped.
- The grouped event's `event_id` is derived from the transaction's first
  grouped row. A transaction that is delivered again after a restart gives
  the same grouped event with the same id, so consumers can deduplicate.

**Large transactions.** When a transaction's grouped rows pass `max_rows` or
`max_bytes`, it gets no grouped event. All its rows pass on as row events
(also with `keep_rows: false`), and a marker event takes the grouped event's
place: `{"transaction": {...}, "oversized": true, "tables": {"shop.orders": 1,
"shop.order_items": 4000}}` (row counts). The pipeline does not stop. The
counter `deltaforge_transaction_groups_oversized_total` counts these, and a
warning is logged at most once a minute (`deltaforge_transaction_groups_total`
counts grouped events). If you change `max_rows` or `max_bytes`, a
transaction delivered again after a restart can come out in the other form.

A transaction above the pipeline's transaction cap (`batch.oversized_tx:
split`, see [Guarantees](guarantees.md#large-transactions)) arrives in
several batches, its events marked `transaction.split`. The processor keeps
no state across batches, so it gives such a transaction no grouped event and
no marker: its rows pass on (also with `keep_rows: false`) and the oversized
counter counts each piece.

**Requirements**, checked at start:

- `batch.respect_source_tx` must be on (the default): a batch then holds
  whole transactions.
- No sink of the pipeline may write typed rows (Avro encoding, Parquet files,
  ClickHouse): a grouped event is a document, not a row of a table. Use a
  JSON sink.

## Outbox

The outbox processor transforms events captured by the [outbox pattern](outbox.md) into routed, sink-ready events. It extracts business fields from the raw outbox payload, resolves the destination topic, and passes through all non-outbox events unchanged.

```yaml
processors:
  - type: outbox
    topic: "${aggregate_type}.${event_type}"
    default_topic: "events.unrouted"
```

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `id` | string | `"outbox"` | Processor identifier |
| `tables` | array | `[]` | Only process outbox events matching these patterns. Empty = all. |
| `topic` | string | — | Topic template with `${field}` placeholders (resolved against raw payload columns) |
| `default_topic` | string | — | Fallback when template resolution fails |
| `columns` | object | *(defaults below)* | Field name mappings |
| `additional_headers` | map | `{}` | Forward extra payload fields as routing headers. Key = header name, value = column name. |
| `raw_payload` | bool | `false` | Deliver payload as-is, bypassing envelope wrapping |

### Column Defaults

| Key | Default | Description |
|-----|---------|-------------|
| `payload` | `"payload"` | Field containing the event body |
| `aggregate_type` | `"aggregate_type"` | Domain aggregate type |
| `aggregate_id` | `"aggregate_id"` | Aggregate identifier |
| `event_type` | `"event_type"` | Domain event type |
| `topic` | `"topic"` | Optional explicit topic override in payload |

See the [Outbox Pattern](outbox.md) guide for source configuration, complete examples, and multi-outbox routing.


## Flatten

Flattens nested JSON objects in event payloads into top-level keys joined by a configurable separator. Works on every object-valued field present on the event without assuming any particular envelope structure - CDC `before`/`after`, outbox business payloads, or any custom fields introduced by upstream processors are all handled uniformly.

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

**Input:**
```json
{
  "after": {
    "order_id": "abc",
    "customer": {
      "id": 1,
      "address": { "city": "Berlin", "zip": "10115" }
    },
    "tags": ["vip"],
    "meta": {}
  }
}
```

**Output** (with defaults — `separator: "__"`, `empty_object: preserve`, `lists: preserve`):
```json
{
  "after": {
    "order_id": "abc",
    "customer__id": 1,
    "customer__address__city": "Berlin",
    "customer__address__zip": "10115",
    "tags": ["vip"],
    "meta": {}
  }
}
```

### Configuration

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `id` | string | `"flatten"` | Processor identifier |
| `separator` | string | `"__"` | Separator inserted between path segments |
| `max_depth` | int | unlimited | Stop recursing at this depth; objects at the boundary are kept as opaque leaves |
| `on_collision` | string | `last` | What to do when two paths produce the same key. `last`, `first`, or `error` |
| `empty_object` | string | `preserve` | How to handle `{}` values. `preserve`, `drop`, or `null` |
| `lists` | string | `preserve` | How to handle array values. `preserve` (keep as-is) or `index` (expand to `field__0`, `field__1`, …) |
| `empty_list` | string | `preserve` | How to handle `[]` values. `preserve`, `drop`, or `null` |

### max_depth in practice

`max_depth` counts nesting levels from the top of the payload object. Objects at the boundary are treated as opaque leaves rather than expanded further, still subject to `empty_object` policy.

```
# max_depth: 2

depth 0: customer               -> object, recurse
depth 1: customer__address      -> object, recurse
depth 2: customer__address__geo -> STOP, kept as leaf {"lat": 52.5, "lng": 13.4}
```

Without `max_depth`, a deeply nested or recursive payload could produce a large number of keys. Setting a limit is recommended for payloads with variable or unknown nesting depth.

### Collision policy

A collision occurs when two input paths produce the same flattened key - typically when a payload already contains a pre-flattened key (e.g. `"a__b": 1`) alongside a nested object (`"a": {"b": 2}`).

- `last` - the last path to write a key wins (default, never fails)
- `first` - the first path to write a key wins, subsequent writes are ignored
- `error` - the batch fails immediately, useful in strict pipelines where collisions indicate a schema problem

### What flattens

Flatten expands JSON documents: outbox payload fields and values a processor
added (document extensions, which flatten into extensions). A table's own
columns, a JSON column included, are typed values and are never expanded.

### Working with outbox payloads

After the [`outbox`](#outbox) processor runs, `event.after` holds the extracted business payload - there is no `before`. The flatten processor handles this naturally since it operates on whatever fields are present:

```yaml
processors:
  - type: outbox
    topic: "${aggregate_type}.${event_type}"
  - type: flatten
    id: flat
    separator: "."
    empty_list: drop
```

### Envelope interaction

The flatten processor runs on the raw `Event` struct **before** sink delivery. Envelope wrapping happens inside the sink, after all processors have run. This means the envelope always wraps already-flattened data, no special configuration needed.

```
Source → [flatten processor] → Sink (envelope → bytes)
```

All envelope formats work as expected:

```json
// Native
{ "before": null, "after": { "customer__id": 1, "customer__address__city": "Berlin" }, "op": "c" }

// Debezium
{ "payload": { "before": null, "after": { "customer__id": 1, "customer__address__city": "Berlin" }, "op": "c" } }

// CloudEvents
{ "specversion": "1.0", ..., "data": { "before": null, "after": { "customer__id": 1, "customer__address__city": "Berlin" } } }
```

**Outbox + `raw_payload: true`**

When the outbox processor is configured with `raw_payload: true`, the sink delivers `event.after` directly, bypassing the envelope entirely. If the flatten processor runs after outbox, the raw payload delivered to the sink is the flattened object — which is the intended behavior for analytics sinks that can't handle nested JSON.

```yaml
processors:
  - type: outbox
    topic: "${aggregate_type}.${event_type}"
    raw_payload: true       # sink delivers event.after directly, no envelope
  - type: flatten
    id: flat
    separator: "__"
    empty_list: drop
```

The flatten processor runs second, so by the time the sink delivers the raw payload it is already flat.

### Analytics sink example

When sending to column-oriented sinks (ClickHouse, BigQuery, S3 Parquet) that don't handle nested JSON:

```yaml
processors:
  - type: flatten
    id: flat
    separator: "__"
    lists: index          # expand arrays to indexed columns
    empty_object: drop    # remove sparse marker objects
    empty_list: drop      # remove empty arrays
```

## Filter
 
Drops events that do not pass configured criteria. Each criterion is independent — omit any of them to skip that check entirely. An event must pass all configured checks to be forwarded.
 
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
| `ops` | list | `[]` (all) | Operation types to keep: `create`, `update`, `delete`, `read`, `truncate` |
| `tables.include` | list | `[]` (all) | Table patterns to include. Uses AllowList glob syntax: `db.table`, `shop.*`, `*.orders` |
| `tables.exclude` | list | `[]` (none) | Table patterns to exclude. Applied after include; takes priority |
| `fields` | list | `[]` (skip) | Predicates evaluated against `event.after` |
| `match` | string | `all` | How to combine multiple field predicates: `all` (every predicate must pass) or `any` (at least one must pass) |
 
### Field operators
 
The `path` field is a dot-separated path into `event.after`, e.g. `"status"` or `"order.total"`.
 
| Op | `value` | Description |
|----|---------|-------------|
| `eq` | scalar | Field equals value |
| `ne` | scalar | Field does not equal value |
| `exists` | — | Field is present and non-null |
| `not_exists` | — | Field is absent or null |
| `gt` / `gte` | number or string | Greater than / greater than or equal |
| `lt` / `lte` | number or string | Less than / less than or equal |
| `in` | array | Field value is one of the items in the array |
| `not_in` | array | Field value is not in the array |
| `contains` | scalar | String field contains the substring, or array field contains the element |
| `changed` | — | Field value differs between `event.before` and `event.after`. Creates and Deletes always pass (no pair to compare) |
| `regex` | string | String field matches the regex pattern. Compiled once at startup; invalid patterns fail pipeline initialization |
 
### Notes
 
**Numeric equality** — integers compare exactly at any width (BIGINT included, though native JSON renders it as a string); an integer and a float compare by value, so `42` and `42.0` are equal. A path can descend into a JSON column (`payload.status`). A predicate on a PostgreSQL column whose value an update did not send (unchanged TOAST) fails the batch; `changed` treats it as unchanged.
 
**`not_in` with a missing field** — if the field is absent from the event, the event passes. Absence is not membership in any set.
 
**`regex` on non-string fields** — silently does not match. Use `exists` first if the field may be absent or non-string.
 
**`changed` and the before image** — the predicate reads `event.before`, which is only populated for `update` operations from sources configured with full row images. Verify your source has `REPLICA IDENTITY FULL` (PostgreSQL) or `binlog_row_image = FULL` (MySQL) before using `changed` in production.
 
### Performance
 
The filter processor is pure Rust with no serialization overhead. Op and table checks are O(1) to O(patterns). Field predicate evaluation reads `event.after` directly. Regex patterns are compiled once at construction time. Put a filter early in the processor chain to reduce the batch size before heavier processors (JavaScript, flatten) run.
 
### Examples
 
Drop deletes and snapshot reads:
```yaml
- type: filter
  id: no-deletes
  ops: [create, update]
```
 
Alert stream - pass if status is failed OR retry count exhausted:
```yaml
- type: filter
  id: alert-worthy
  match: any
  fields:
    - path: status
      op: eq
      value: "failed"
    - path: retry_count
      op: gte
      value: 3
```
 
Filter before enrichment to avoid paying JavaScript overhead on the full stream:
```yaml
processors:
  - type: filter
    id: low-stock
    ops: [create, update]
    tables:
      include: ["inventory.products"]
    fields:
      - path: stock_qty
        op: lt
        value: 10
  - type: javascript
    id: enrich
    inline: |
      function processBatch(events) {
        return events.map(e => {
          e.after.alert_level = e.after.stock_qty === 0 ? "critical" : "warning";
          return e;
        });
      }
```
 
Only forward rows where a status column actually changed value (suppresses no-op updates):
```yaml
- type: filter
  id: real-status-changes
  ops: [update]
  fields:
    - path: status
      op: changed
```


## Processor Chain

Processors execute in order. Events flow through each processor sequentially:

```
Source → [Processor 1] → [Processor 2] → ... → Sinks
```

Each processor receives a `Vec<Event>` and returns a `Vec<Event>`. This means processors can:

- **Transform**: Modify event fields in place
- **Filter**: Return a subset of events (drop unwanted ones)
- **Fan-out**: Return more events than received
- **Route**: Set `event.routing.topic` to override sink defaults
- **Enrich**: Add headers via `event.routing.headers`

Non-outbox events always pass through the outbox processor untouched, so it is safe to combine it with JavaScript processors in any order.

## Adding Custom Processors

The processor interface is a simple trait:

```rust
#[async_trait]
pub trait Processor: Send + Sync {
    fn id(&self) -> &str;
    async fn process(&self, events: Vec<Event>) -> Result<Vec<Event>>;
}
```

To add a new processor:

1. Implement the `Processor` trait in `crates/processors`
2. Add a config variant to `ProcessorCfg` in `deltaforge-config`
3. Register the build step in `build_processors()`