# Processors

Processors can transform, modify or take extra action per event batch between the source and sinks. They run in the order listed in `spec.processors`, and each receives the output of the previous one. A processor can modify events, filter them out, or add routing metadata.

## Available Processors

| Processor | Description |
|-----------|-------------|
| [`javascript`](#javascript) | Custom transformations in JavaScript (QuickJS) |
| [`wasm`](#wasm) | Custom transformations in a WASM component, in any language that builds one |
| [`outbox`](#outbox) | Transactional outbox pattern - extracts payload, resolves topic, sets routing headers |
| [`flatten`](#flatten) | Flatten nested JSON objects into conmbined keys |
| [`filter`](#filter) | Drop events by op type, table pattern, or field value |
| [`transaction`](#transaction) | One grouped event per source transaction, with the transaction's rows of the listed tables |


## JavaScript

Run JavaScript against each event batch. The engine is QuickJS
(QuickJS-NG, ECMAScript 2023), embedded in DeltaForge.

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
      mem_mb: 64
      timeout_ms: 500
```

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `id` | string | *(required)* | Processor identifier |
| `inline` | string | *(required)* | JavaScript source code |
| `limits.mem_mb` | int | 64 | The cap of the script's heap per call, in MiB |
| `limits.timeout_ms` | int | 5000 | Wall time per batch (one deadline for all its calls) |

Both limits are enforced. `0` is refused (it does not mean "unlimited"),
and so is any other field (there is no `cpu_ms`: `timeout_ms` bounds a
call). The script is evaluated when the pipeline starts: a syntax error or
a missing `processBatch` function fails the start.

### No state, the same output for the same call

- Each call runs in a new QuickJS runtime: the script is evaluated again,
  and no global stays from one batch to the next.
- `Date.now()` and `new Date()` give the `ts_ms` of the first event of the
  call, and time does not move during the call. `performance.now()` is 0.
- `Math.random()` comes from a ChaCha20 stream with a seed from the
  processor and the input event ids. It is predictable: do not use it for
  secrets, salts or tokens.
- `console.log`, `info`, `debug`, `warn` and `error` go to the log (at most
  100 lines per call). There is no access to files, the network or timers.
- Thus the output of a call depends only on its input. It does not make the
  result for one event stable when that event is in another batch: batches
  close by `max_events`, `max_bytes` or `max_ms`, so after a restart or a
  replay an event can share a call with other events, and then its
  `Date.now()` value and random seed change. For the same result per event
  in every case, use only the event's own fields (for example `ts_ms`
  instead of `Date.now()`).
- Methods that use local time (for example `getHours()`) depend on the time
  zone of the host. Use the UTC methods.
- A batch goes to the script in chunks, as for the [`wasm`](#chunks)
  processor (at most `mem_mb / 4` bytes of input JSON per call).

### Failures

A failed call fails the batch, and the pipeline stops with incident
`processor_failed` (evidence: `processor_id` and the class as
`reason_class`). The error text is in the log only.

| Class | Cause |
|-------|-------|
| `err` | The script threw, or returned a value that is not an array, an object or `null` |
| `memory` | The script needed more than `mem_mb`, or one event is larger than a chunk |
| `timeout` | The batch took longer than `timeout_ms` |

### Performance

Each call costs a fixed time (a new runtime and the script evaluated
again: about 0.2 ms on the test host) plus a time per event. Measured on
one core, events of 4 columns:

| Script | 1 event per batch | 100 per batch | 1000 per batch |
|--------|-------------------|---------------|----------------|
| pass-through | 4,600 events/s | 49,500 events/s | 62,000 events/s |
| mask a field | 4,600 | 49,500 | 61,600 |
| filter | 4,700 | 51,600 | 64,300 |
| string work and a count per table | 4,300 | 47,200 | 57,600 |

Small batches occur at low rates, where the fixed time is small in total.
For higher throughput, keep the script simple, or use a [`wasm`](#wasm)
processor with a compiled guest.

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

## WASM

Run a WASM component on each batch. Write the processor in any language
that builds a WASM component (for example Rust, JavaScript with `jco`,
Python with `componentize-py`, Go with TinyGo). The runtime is wasmtime. The
processor has the JavaScript processor's event contract.

```yaml
processors:
  - type: wasm
    id: mask-pii
    module: /etc/deltaforge/processors/mask_pii.wasm
    sha256: 9f2c4b1e0a7d3f6c8e5b2a9d4c7f1e3b6a8d0c2e4f6a8b0d2c4e6f8a0b2c4e41
    limits:
      fuel: 1000000000
      fuel_per_kib: 1000000
      mem_mb: 64
      timeout_ms: 5000
```

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `id` | string | *(required)* | Processor identifier |
| `module` | path | *(required)* | The component file |
| `sha256` | string | *(required)* | The SHA-256 of the component file (64 hex digits) |
| `limits.fuel` | int | 1000000000 | Base fuel per call: approximate WASM instructions (10^9 is about 0.25 s of a compiled guest) |
| `limits.fuel_per_kib` | int | 1000000 | Fuel added per KiB of the call's input JSON (see "Fuel"); `0` gives only the base |
| `limits.mem_mb` | int | 64 | The cap of the guest's linear memory, in MiB (4096 at most) |
| `limits.timeout_ms` | int | 5000 | Wall time per batch (see "Timeout") |

All limits are enforced. For `fuel`, `mem_mb` and `timeout_ms`, `0` is not
"unlimited": the config is refused. `fuel_per_kib: 0` gives each call only
the base `fuel`.

### Fuel

Each guest call gets `fuel + fuel_per_kib × KiB of its input JSON`. A
larger chunk (a larger batch or `mem_mb`) gets more fuel, and the same
batch gets the same fuel on every replay, so a fuel failure is the same
on every node.

- The defaults give a full 16 MiB chunk about 1.7 × 10^10 fuel, about
  4.5 s of work of a compiled guest on the benchmark host.
- A guest with a language runtime (a JavaScript component) uses much more
  fuel per byte than a compiled guest: raise `fuel_per_kib` for it.
  Measure your guest with `cargo bench -p processors --bench
  wasm_processor_bench` before you set it.
- When a call runs out, the batch fails with class `fuel`, and the error
  gives the fuel the call had.

### Timeout

`timeout_ms` is the longest real time the processor can hold one batch.
One deadline starts when the processor begins its work on the batch, and
every guest call of the batch (each chunk, and each half after a `memory`
cut) must end before it. A call gets only the time that is left. When the
deadline passes, the batch fails with class `timeout`: nothing of it is
delivered, the checkpoint does not move, and the pipeline stops.

- The time includes the host's JSON work between the calls.
- The precision is about 10 ms.
- `fuel` and `mem_mb` apply to each call; only the timeout applies to the
  whole batch.
- The timeout is a safety net for real time (a slow or loaded host).
  `fuel` is the limit that gives the same result on every replay.
- The default of 5000 ms is the same as the JavaScript processor's reply
  wait. Set it above the time your largest batch takes: a
  larger `batch.max_bytes` or a slower guest needs more.

Examples: `examples/wasm.yaml`, `examples/wasm/rust-mask` (Rust) and
`examples/wasm/js-mask` (JavaScript).

### The component file

DeltaForge reads the file once when the pipeline starts, checks its hash and
compiles it. The pipeline does not start when:

- the file is missing;
- its SHA-256 is not `sha256` (the error gives both hashes);
- it is a core module, not a component;
- it imports an interface other than `deltaforge:processor/host` and WASI.

Every node that can run the pipeline (the HA standby too) must have the same
file at the path. Then a restart or a takeover runs the same bytes, and the
ids of events that the processor creates stay the same.

### The contract

The contract is the WIT file `crates/processors/wit/processor.wit`:

```wit
package deltaforge:processor@0.1.0;

interface host {
    enum level { debug, info, warn, error }
    /// A log line from the guest (rate limited by the host).
    log: func(level: level, message: string);
}

interface process {
    /// One batch: a JSON array of events in, a JSON array of events out.
    /// An error fails the batch with its text.
    process-batch: func(batch: string) -> result<string, string>;
}

world processor {
    import host;
    export process;
}
```

The input is a JSON array of events, the same objects that `processBatch`
gets in the JavaScript processor (see [Values and types](#values-and-types)):
each event's native rendering, with 64-bit integers as decimal strings. The
output is a JSON array of events. Returned rows are typed again as in the
JavaScript processor. Reserved fields:

| Field | In the input | In the output |
|-------|--------------|---------------|
| `__df_id` | The event's stable id | Keep it: the output is a changed copy of that input event. Each input id can be kept by one output only. |
| `__df_parent` | - | Set it to an input's `__df_id`: the output is a new event derived from that input, with a stable id of its own. |
| `__routing` | The event's routing, when it has routing | Sets the output's routing (`topic`, `key`, `headers`). |

An output without `__df_id` or `__df_parent` fails the batch. The JavaScript
helpers `route()` and `derive()` only write these fields; a guest writes them
directly.

### No state, the same output on a replay

- Each call runs in a new instance. No guest state stays from one batch to
  the next.
- The guest has no access to files, the network, the environment or
  arguments. Its stdin is empty. Its stdout and stderr go to the log.
- The clocks and random values come from the batch, so a replay of the same
  batch gives the same output: the wall clock is the `ts_ms` of the first
  event of the call and does not move; the monotonic clock starts at 0 and
  moves only with the fuel used (1 ns per unit); random values come from a
  ChaCha20 stream with a seed from the processor and the input ids. Do not
  use them for secrets, salts or tokens: they are predictable.
- A sleep in the guest returns at once. Guest time is fuel time, so the
  guest cannot wait in real time.

### Chunks

The guest holds its input, the parsed events and its output at the same
time. Thus DeltaForge sends a batch to the guest in chunks of at most
`mem_mb / 4` bytes of input JSON (16 MiB for `mem_mb: 64`). The batch is
still the commit unit; only the guest sees parts of it.

- Events stay in batch order. A source transaction stays in one chunk when
  it fits in one chunk; a larger transaction is split between events.
- Each chunk is a call of its own, in a new instance, with its own limits.
  The outputs are joined in order.
- `__df_parent` must name an event of the same chunk.
- The chunks depend only on the batch and `mem_mb`, so a replay makes the
  same chunks.
- One event larger than a chunk fails the batch with class `memory`. The
  error gives the `mem_mb` that the event needs.
- A chunk of more than one event that fails with class `memory` is cut in
  two halves (by event count), and each half is a call of its own. This
  continues until the calls succeed or one event fails alone. The cuts
  depend only on the batch and the guest, so a replay makes the same calls.

Thus a guest does not see a whole batch, and does not see a whole
transaction when the transaction is larger than a chunk or its chunk is
cut after a `memory` failure. A guest that must see whole transactions
needs a `mem_mb` of at least 4 times `batch.max_tx_bytes`, and must stay
below 4 times its input at peak.

Memory:

- `mem_mb` includes the guest's own memory before any input: about 1 MiB for
  a small Rust guest, and much more for a guest with a language runtime (a
  JavaScript or Python component).
- A guest that stays below 4 times its input at peak processes a full
  chunk in one call. A guest that keeps its input while it writes the
  output, or that writes a larger output (for example two events for each
  input event), can go above that. Then each full chunk fails once and is
  cut in halves: the batch succeeds, but with more calls. Free the input
  after parsing it, and reserve the output buffer from the input size (see
  `examples/wasm/rust-mask`).

### Failures

A failed call fails the batch. The coordinator does not save the checkpoint
and the pipeline stops with incident `processor_failed` (evidence:
`processor_id` and the class below as `reason_class`), as for the
JavaScript processor. The error text, `wasm processor <id>: <class>:
<detail>`, is in the log only.

| Class | Cause |
|-------|-------|
| `err` | `process-batch` returned `err(text)` |
| `trap` | The guest trapped (for example a panic) |
| `fuel` | The guest used all its fuel |
| `memory` | The guest needed more than `mem_mb`, or one event is larger than a chunk |
| `timeout` | The batch took longer than `timeout_ms` |
| `host` | The host refused the call without a guest fault, for example because all 256 instance slots of the process are in use |

An output that is not a JSON array, a broken lineage, or a value that does
not parse as its column's type also fails the batch. The error keeps the
first 8 KiB of a guest's error text.

One DeltaForge process runs at most 256 WASM calls at the same time (all
pipelines together). A call past that fails with class `host`.

Metrics:

- `deltaforge_processor_failures_total{pipeline, processor, class}`: failed
  calls by class.
- `deltaforge_processor_chunks_total{pipeline, processor}`: calls. More
  calls than batches means that batches are split.
- `deltaforge_processor_chunk_splits_total{pipeline, processor}`: chunks
  cut in halves after a `memory` failure. A value that is not 0 means the
  guest uses more than 4 times its input; each cut costs one failed call.

### Costs

Measured with `cargo bench -p processors --bench wasm_processor_bench` on
one core of an Intel Core Ultra 9 285HX, with row events of 4 columns
(about 100 bytes of row data). Your guest and your rows give other numbers;
measure with your own guest before you set the limits.

| Guest | Events per second (1000 per batch) | One call of 1 event | Fuel per event (mask) |
|-------|------------------------------------|---------------------|-----------------------|
| Rust (`wasm32-wasip2`) | 55,000 to 77,000 | 0.03 to 0.04 ms | about 70,000 |
| JavaScript (`jco`, componentize-js 0.25.0) | about 13,000 | about 0.45 ms | about 1,500,000 |

- Each call starts a new instance; "one call of 1 event" is mostly that
  cost. Larger batches spread it.
- A call's fuel grows with its input (see "Fuel"). The fuel per event
  above, divided by the JSON size of your events in KiB, gives the
  `fuel_per_kib` a guest needs; add a margin. A JavaScript guest needs a
  much larger `fuel_per_kib` than the default.
- `mem_mb`: a Rust guest uses about 1 MiB before any input. The JavaScript
  guest ran with the default 64 MiB on batches of 1000 events.

### Logs

`log` lines from the guest, and its stdout and stderr lines, go to the
DeltaForge log with the processor id. The log keeps 100 lines per call (each
cut at 8 KiB), then writes one line with the number of lines it dropped.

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
- The key (`key`) comes from the after image, or from the before image when
  the after image does not carry the column (a MySQL `MINIMAL` row image).
- A JSON column is a nested document. A JSON number that a 64-bit integer
  or a double cannot hold exactly, or JSON the parser cannot load (a number
  such as `1e400`, nesting deeper than 128 levels), fails the batch
  (`processor_failed`): the value is never rounded.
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
| `raw_payload` | bool | `false` | Deliver payload as-is, bypassing envelope wrapping. The payload is JSON: the HTTP, SQS, SNS and Pub/Sub sinks label it `application/json` also with an Avro or Protobuf encoding (HTTP: unless `headers` set a content type). |

A JSON payload or column whose number a 64-bit integer or a double cannot
hold exactly, or that the parser cannot load (`1e400`, nesting deeper than
128 levels), fails the batch (`processor_failed`): the value is never
rounded. On the SQS, SNS and Pub/Sub sinks, the `df-event-id` header (the
`event_id` column) is the message's `df-event-id` attribute; the
deduplication id stays the event's own.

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
 
**Numeric equality**: integers compare exactly at any width (BIGINT included, though native JSON renders it as a string); an integer and a float compare by value, so `42` and `42.0` are equal. A path can descend into a JSON column (`payload.status`). A predicate on a PostgreSQL column whose value an update did not send (unchanged TOAST) fails the batch; `changed` treats it as unchanged. `changed` compares JSON columns exactly at the path: two decimals that round to the same double are different values, while key order, spacing and `42` against `42.0` are not a change.
 
**`not_in` with a missing field** — if the field is absent from the event, the event passes. Absence is not membership in any set.
 
**`regex` on non-string fields** — silently does not match. Use `exists` first if the field may be absent or non-string.
 
**`changed` and the before image**: the predicate reads `event.before`, which is only populated for `update` operations from sources configured with full row images. Verify your source has `REPLICA IDENTITY FULL` (PostgreSQL) or `binlog_row_image = FULL` (MySQL) before using `changed` in production. A column the before image does not send (MySQL `binlog_row_image = MINIMAL`) has an unknown old value: `changed` passes every update that sends the column, also one that sets it to NULL.
 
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