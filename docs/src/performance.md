# Performance Tuning

This guide covers throughput optimization for DeltaForge CDC pipelines, based on profiling and backlog-drain benchmarking.

> **Note:** These results and recommendations are a starting point. Every deployment has unique requirements — hardware, network topology, database workload patterns, event sizes, and downstream consumer capacity all affect real-world throughput. Profile your own workload and iterate.

## Development-machine measurements

These are observations from tuning runs, not a supported or comparable throughput figure: single runs on Docker containers on a developer machine (not dedicated infrastructure, contention not controlled), draining a 1-10M row backlog to a single-node Kafka broker. DeltaForge publishes no headline throughput number ([Capacity Envelope](capacity-envelope.md#throughput)); comparative numbers will come only from runs that follow the [benchmark design](https://github.com/vnvo/deltaforge/blob/main/docs/design/benchmarks.md), published with their method and environment. Use the figures below to see the relative effect of the settings, and measure your own workload.

> **Historical figures (beta.9, March 2026).** The raw output behind the tables in this section was not retained, so these figures cannot be checked or reproduced from evidence, and the retained drain logs of that period do not reach them. They are kept for the relative effect of the settings only; do not cite them as throughput. The settings shown also predate current constraints: with `respect_source_tx = true` (the default), `max_inflight` must be 1.

### With tuned batching (recommended)

`batch.max_events=16000`, `batch.max_bytes=16MB`, `batch.max_inflight=4`, `linger.ms=0`

| Source | Mode | Avg (events/s) | Peak (events/s) |
|--------|------|----------------|-----------------|
| MySQL | at-least-once | **151K** | **159K** |
| MySQL | transactional | **134K** | **143K** |
| Postgres | at-least-once | **57K** | **64K** |
| Postgres | transactional | **53K** | **55K** |

Transactional-producer overhead is **~7-11%** when batch sizes are properly tuned.

### Why `max_bytes` matters

These results show the impact of a small `max_bytes` (3MB) with `max_events=8000`:

| Source | Mode | Avg (events/s) | Peak (events/s) |
|--------|------|----------------|-----------------|
| MySQL | at-least-once | **110K** | **122K** |
| MySQL | transactional | **48K** | **57K** |

A 3MB byte limit caps batches at ~6,000 events regardless of `max_events`, making transaction commits proportionally expensive. The default `max_bytes` is 16 MiB: in the measurement below (narrow rows) it capped batches at about 16,000 events.

Your numbers will differ based on hardware, network latency, event size, and Kafka/database configuration.

## Key Tuning Parameters

### Batch Size (`batch.max_events` + `batch.max_bytes`)

The single most impactful setting. Larger batches amortize per-batch overhead (Kafka produce, transaction commit, checkpoint write, metrics recording) across more events.

**Important:** `max_events` and `max_bytes` both cap batch size: whichever triggers first wins. If you set `max_bytes` too low, it will silently cap your batches regardless of `max_events`. With the default (16 MiB), narrow rows cap at about 16,000 events per batch; wider rows at fewer.

Recommended for high-throughput drain/catch-up:

```yaml
spec:
  batch:
    max_events: 32000
    max_bytes: 33554432   # 32 MiB
    max_ms: 100
    max_inflight: 4
```

The defaults (`max_events=2000`, `max_bytes=16MB`, `max_ms=50`) suit
steady state and small transactions. Larger batches help a catch-up with
large transactions. Measured on one host (MySQL to Kafka, 500 rows per
transaction, 3,000,000 rows, median of 3 runs):

| `max_events` | `max_bytes` | Rows/s | Peak memory |
|---|---|---|---|
| 2,000 (default) | 16 MiB | 183,000 | 197 MiB |
| 16,000 | 16 MiB | 321,000 | 284 MiB |
| 16,000 | 32 MiB | 335,000 | 350 MiB |
| 32,000 | 32 MiB | 377,000 | 433 MiB |
| 32,000 | 64 MiB | 387,000 | 504 MiB |

Above 16,000 events at 16 MiB the byte cap decides the batch size: raise
`max_bytes` with `max_events`. A larger `max_bytes` also raises the source
queue (`source_queue_bytes`, 2 x `max_bytes` by default) and each batch's
memory.

With one row per transaction, larger batches do not help: on the same host
(1,000,000 rows), 16,000 events drained about 15% slower than 2,000
(153,000 against 177,000 rows/s) and used more memory. Measure your own
workload before you change `max_events`.

### Kafka Linger (`linger.ms`)

Controls how long rdkafka waits before sending a produce request. **This is the most common throughput bottleneck when left at high values.**

- `linger.ms=20`: each small batch waits 20ms before sending, capping throughput
- `linger.ms=5` (sink built-in default): good balance for steady-state
- `linger.ms=0`: maximum throughput for drain/catch-up/high-intensity workloads

The internal coordinator enqueues entire batches (hundreds to thousands of messages) in a tight loop, so rdkafka batches naturally without needing linger time. Higher linger values only add idle wait per produce.

Override via `client_conf` in the sink config:

```yaml
sinks:
  - type: kafka
    config:
      client_conf:
        linger.ms: "0"
```

### Batch Pipelining (`batch.max_inflight`)

Controls how many batches can be queued between the accumulation loop and the delivery task. Higher values overlap batch building with Kafka delivery.

- `max_inflight=1`: sequential delivery (default)
- `max_inflight=4`: recommended for high-throughput workloads (adjust per need)

The delivery task processes batches in FIFO order, so checkpoint and event delivery ordering is always preserved regardless of the inflight setting. 
This config essentially allows the read from source to continue without waiting for processing in other parts of the pipline.

```yaml
spec:
  batch:
    max_events: 4000
    max_ms: 100
    max_inflight: 4
```

### Schema Sensing

Disable schema sensing during drain/catch-up for maximum throughput:

```yaml
spec:
  schema_sensing:
    enabled: false
```

Re-enable for steady-state operation when schema tracking is needed. Be mindful, schema sensing is a CPU-intensive task.

## Source-Specific Tuning

### MySQL

MySQL binlog is inherently efficient because `WriteRowsEvent` batches multiple rows into a single event.

**MySQL server settings that affect CDC throughput:**

- **`binlog-row-image=FULL`** — required for CDC but sends all columns per row. If your use case allows it, `MINIMAL` reduces binlog event size significantly (only changed columns are sent).
- **`binlog_transaction_dependency_tracking=WRITESET`** — enables parallel replication metadata. While DeltaForge reads sequentially, this can reduce replication lag on replicas feeding DeltaForge.
- **`max_allowed_packet`** — increase if you have large blob/text columns. The default (64MB) is usually sufficient.
- **`binlog_expire_logs_seconds`** — set high enough that DeltaForge can recover from outages without losing its checkpoint position. 7 days is a safe starting point.

**DeltaForge settings for MySQL:**

- **`tables`** — be specific. Subscribing to `*.*` forces DeltaForge to process table map events for every table, even those it discards.
- **`decode_workers`** - row images are decoded on worker threads and put back in binlog order before they leave the source. The default (cores minus two, at most four) suits most hosts; `0` keeps decoding on the source task, which uses less CPU and memory at a lower drain rate. With many rows per transaction, expect more memory while draining a backlog: more decoded rows wait for the sink, within the existing source channel and batch limits.
- **`snapshot.chunk_size`** — for initial snapshots of large tables, increase chunk size (default 10,000) to reduce round trips.

### PostgreSQL

Postgres logical replication (pgoutput) sends one WAL message per row change, making it more per-message intensive than MySQL binlog.

**PostgreSQL server settings that affect CDC throughput:**

- **`wal_level=logical`** — required. No throughput impact vs. `replica`.
- **`max_wal_senders`** — ensure enough slots for DeltaForge plus any replicas. Default (10) is usually sufficient.
- **`wal_sender_timeout`** — increase from the default (60s) if DeltaForge pauses processing for extended periods (e.g., during pipeline restarts). `300s` is a safer value.
- **`wal_keep_size`** — set large enough to cover outage windows. If DeltaForge disconnects and WAL is recycled, the replication slot becomes invalid and requires re-snapshot.
- **Replica identity** — `ALTER TABLE ... REPLICA IDENTITY FULL` sends full row images for updates/deletes. `DEFAULT` (primary key only) reduces WAL message size but limits the `before` image in CDC events.
- **Publication scope** — create publications with explicit table lists (`FOR TABLE ...`) rather than `FOR ALL TABLES` to reduce WAL decoding overhead on the server.

**DeltaForge settings for PostgreSQL:**

- **Batch writes in transactions** — if your writer can group inserts into `BEGIN; INSERT ...; INSERT ...; COMMIT`, the server sends fewer BEGIN/COMMIT WAL messages, reducing per-event overhead.
- **`tables`** — use specific patterns. Broad patterns force schema loading and filtering for unneeded tables.

The throughput gap between Postgres and MySQL is primarily due to protocol-level differences (one WAL message per row vs. batched rows), not code inefficiency.

## Transactional-Producer Overhead

Enabling `exactly_once: true` on sinks adds per-batch transaction overhead:

### Kafka Transactional Producer

Each batch is wrapped in `begin_transaction()` / `commit_transaction()`. The transaction commit adds a constant ~1-3ms per batch (broker-side two-phase commit), so larger batches amortize the cost better.

**Measured overhead** (Docker containers, single developer machine, 1-10M row drain):

| Source | at-least-once | transactional | Overhead |
|--------|--------------|-------------|----------|
| MySQL | 151K events/s | 134K events/s | ~11% |
| Postgres | 57K events/s | 53K events/s | ~7% |

These numbers use tuned batch settings (`max_events=16000, max_bytes=16MB`). With a small `max_bytes` (e.g. 3MB), batches are capped at ~6K events regardless of `max_events`, making the transaction commit disproportionately expensive. The default `max_bytes` (16MB) is sufficient for most workloads.

Key considerations:

- **`transaction.timeout.ms`** (set to 60s by DeltaForge): if a batch takes longer than this to deliver, the broker aborts the transaction. Increase for very large batches or high-latency networks.
- **`transactional.id`** must be unique per pipeline-sink pair. DeltaForge sets this automatically to `deltaforge-{pipeline_id}-{sink_id}`.
- **Producer fencing**: if two producers share the same `transactional.id`, the broker fences (kills) the older one. This is detected as a `Fatal` error and stops the pipeline. Ensure only one instance of each pipeline runs at a time.

### NATS JetStream

Deduplication uses the `Nats-Msg-Id` header (server-side). No client-side transaction overhead, but the server maintains a dedup window. Configure `duplicate_window` on the stream to match your replay window (default 2 minutes).

### Redis Streams

Idempotency keys are embedded in the XADD payload. No transaction overhead on the Redis side — deduplication is the consumer's responsibility. This is a Tier 2 guarantee (at-least-once with idempotency keys for consumer-side dedup).

### Per-Sink Checkpoints

Each sink maintains its own checkpoint, committed independently after successful delivery. The source replays from the minimum checkpoint across all sinks. This means:

- **Faster sinks are not held back** by slower ones — they advance their own checkpoints independently.
- **Adding a new sink** lowers the minimum checkpoint to that sink's earliest position, so on the next restart the source replays from there and all existing sinks are re-delivered those events too (they dedup); the new sink is not backfilled in isolation.
- **Checkpoint storage overhead** scales linearly with the number of sinks (one key per sink per source).

## Profiling

Profile a backlog drain (see below) with `perf` against the release test binary:

```bash
THROUGHPUT_ROWS=1000000 perf record -F 99 -g --call-graph dwarf -o perf.data -- \
  cargo test --release -p runner --test mysql_throughput_e2e -- --include-ignored --nocapture
perf script -i perf.data | inferno-collapse-perf | inferno-flamegraph > drain.svg
```

Key areas to watch in flamegraphs:

| Area | What it means |
|------|---------------|
| `serialize_event` / `format_escaped_str` | JSON serialization — consider smaller batches if dominant |
| `recv` / `[unknown]` kernel stacks | I/O wait for source data — protocol-bound |
| `_rjem_je_*` | jemalloc allocation pressure — large batches increase this |
| `rd_kafka_*` / `LZ4_compress` | Kafka produce and compression overhead |
| `check_and_split` | Coordinator batch accumulation |
| `epoll_wait` / `park_timeout` | Idle time — pipeline is I/O bound, not CPU bound |

## Running the Drain Benchmark

The backlog drain benchmark measures catch-up throughput: how fast DeltaForge replays a pre-built backlog. The suites provision their own containers (testcontainers) and run the production pipeline; always run them in release:

```bash
# PostgreSQL
THROUGHPUT_ROWS=1000000 cargo test --release -p runner --test throughput_e2e -- --include-ignored --nocapture

# MySQL
THROUGHPUT_ROWS=1000000 cargo test --release -p runner --test mysql_throughput_e2e -- --include-ignored --nocapture
```

Each run reports the backlog write rate, drain throughput (wall-clock and steady-state) and peak RSS, and asserts every row is delivered. Results vary with background load on a shared machine: take the median of several runs.

## Avro Encoding Performance

Avro encoding trades slightly higher producer CPU for significantly smaller payloads.

### Expected impact

| Metric | JSON (baseline) | Avro | Notes |
|--------|-----------------|------|-------|
| Payload size | Baseline | ~40-60% smaller | No field names, binary encoding |
| Producer CPU | Baseline | ~10-20% higher | Schema lookup + Avro binary encoding |
| Kafka broker disk/network | Baseline | ~40-60% less | Significant at scale |
| First-event latency | Instant | +5-50ms | One-time Schema Registry call per table |
| Steady-state latency | Baseline | Comparable | Schema cached after first event |

The system-level throughput (events/sec end-to-end) usually stays the same or improves because the bottleneck is typically network/disk I/O, not producer CPU. Smaller payloads reduce broker-side pressure.

### Avro-specific flamegraph areas

| Area | What it means |
|------|---------------|
| `encode_event` / `encode_with_schema` | Avro encoding path — schema lookup + binary encoding |
| `register_schema` | Schema Registry HTTP call (only on first event per table or DDL change) |
| `json_to_avro` / `to_avro_datum` | JSON → Avro value conversion + binary serialization |
| `resolve` (in avro module) | Schema cache lookup — should be near-instant |
