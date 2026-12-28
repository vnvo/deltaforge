# Capacity & Resource Envelope

This page states DeltaForge's resource behaviour so operators can size a deployment conservatively. It is a description of how the engine behaves today, not a set of guaranteed maximums.

**Every bound below is tagged with how we know it:**

- **[measured]** - observed in a test/benchmark run (environment-dependent; not a guarantee).
- **[code-derived]** - a constant or algorithm in the source; exact, but a mechanism, not a tested ceiling.
- **[external]** - enforced by the source/sink database, not by DeltaForge.
- **[operator]** - a configuration default the operator can change.
- **[unknown]** - not yet benchmarked; treat with caution.

> These are not product ceilings. Where a number is **[code-derived]** or **[operator]** it describes a default or a mechanism, not a validated limit. Do not quote them as maximums. Run the [preflight command](deployment-support.md#deployment-preflight) and a disposable soak in your environment before committing to any number.

## At-a-glance conservative starting guidance

| Dimension | Conservative starting guidance | Basis |
|---|---|---|
| Pipelines (source units) per instance | Unvalidated starting point: a small number (single digits); single instance only. Not a supported ceiling either way. | [unknown] scale; single-owner is [code-derived] |
| Tables per source | Tens to low hundreds; watch snapshot cost. A CDC start neither enumerates the catalog nor loads schemas up front, the schema registry's cache is bounded, and each source's resident schemas are capped (a compact per-table record still grows with the tables used; see [Schema registry at scale](#schema-registry-at-scale)); an initial snapshot's work still grows with the catalog, linearly (see [Initial Snapshots](snapshots.md#scale)) | registry [measured] to 1M tables; CDC restart [measured] flat from 20 to 1,000 matched tables; initial snapshot [measured] near-linear from 1,000 to 10,000 tables, beyond that [unknown] |
| Memory | Provision for channel-depth × event-size + in-flight batch bytes + the schema cache budget (default 64 MiB); **no aggregate cap exists** | [code-derived] / [unknown] |
| Throughput | Benchmark per environment; do not assume a headline number | [measured] dev-only / [unknown] |

Everything else is detailed below.

## Memory and backpressure

DeltaForge has **no aggregate (pipeline-wide or process-wide) memory or byte budget** [code-derived - confirmed absent]. Resident memory is bounded only indirectly by the levers below, so you must provision headroom rather than rely on a cap.

- **Source→coordinator queue: 8,192 items and 32 MiB of decoded memory** by default [operator]: `batch.source_queue_events` and `batch.source_queue_bytes`. When `source_queue_bytes` is not set, it is two batches at `batch.max_bytes` (32 MiB at the default 16 MiB; at most 4,294,967,295 bytes). A backlog that the source reads faster than the sinks write fills the queue to one of the two bounds: the item bound limits narrow rows, the byte bound (the decoded memory of the events, as the batch settings count it) limits wide rows. An event larger than the byte bound passes alone, once the queue holds no other event bytes. This is the primary backpressure lever. A smaller queue holds less memory, but a queue smaller than one batch can slow the drain.
- **PostgreSQL replication client buffer: 1,024 messages** [code-derived]. Before the source decodes a change, the replication client holds up to 1,024 received messages. The byte caps do not count them and they have no byte bound: their memory is about 1,024 times the message size of a row (about 4 MiB for rows with 2 KB of text, about 100 MiB for 100 KB rows). MySQL and MariaDB sources have no such buffer.
- **In-flight batch bytes**: bounded per batch by `batch.max_bytes` (default **16 MiB** [operator]) and per source transaction by `batch.max_tx_bytes` (default **16 MiB** with `oversized_tx: split`, **128 MiB** with `fail` [operator], only when `respect_source_tx = true`), and by `batch.max_tx_events` (default **10,000** with `split`, **250,000** with `fail`). The byte settings count the decoded memory of the events: see [Memory of a held transaction](#memory-of-a-held-transaction).
- **Schema cache**: only the latest version of tables in use is cached, process-wide, bounded by `--schema-cache-max-bytes` (default **64 MiB**, a conservative estimate of resident bytes) and `--schema-cache-max-entries` (default **50,000**) [operator]. Older versions and unused tables stay in the state store and are read on demand. See [Schema registry at scale](#schema-registry-at-scale).
- **Guidance**: budget ≈ the memory of a full source queue plus one held transaction at the caps (measured below) per active pipeline + the schema cache budget, with generous headroom. There is no backstop if you under-provision. Actual RSS under load is **[unknown]** pending a soak in your environment.

## Transaction and batch size

`BatchConfig` defaults [operator], all overridable:

| Setting | Default | Meaning |
|---|---|---|
| `max_events` | 16,000 | events per batch |
| `max_bytes` | 16 MiB | decoded memory per batch |
| `max_ms` | 50 ms | batch flush interval |
| `min_flush_interval_ms` | 40 ms | minimum time between flushes of a drained input |
| `respect_source_tx` | true | align batches to source transactions |
| `max_inflight` | 1 | batch depth (see [Concurrency](#concurrency-and-in-flight)) |
| `max_tx_events` | 10,000 (`split`), 250,000 (`fail`) | events in one source transaction |
| `max_tx_bytes` | 16 MiB (`split`), 128 MiB (`fail`) | decoded memory of one source transaction |
| `oversized_tx` | `split` (`fail` with an optional exactly-once Kafka sink, durable_v2 S3 or replay capture) | behaviour when a transaction exceeds the caps |
| `source_queue_events` | 8,192 | items in the source-to-coordinator queue |
| `source_queue_bytes` | 2 x `max_bytes` (32 MiB) | decoded memory in the source-to-coordinator queue |

A single source transaction larger than `max_tx_events`/`max_tx_bytes` is delivered in pieces by default (`oversized_tx: split`). The coordinator holds a transaction until it reaches a cap, so the caps set the peak memory of a pipeline. A pipeline that needs whole transactions per batch (an optional exactly-once Kafka sink, durable_v2 S3, replay capture) uses `fail`: there a larger transaction stops the pipeline.

### Memory of a held transaction

The byte caps count the decoded memory of each event: the event struct and every string, list and map it owns (column names, values, the source position). Data that the rows of one source event share (the checkpoint) and the heap allocator's own overhead are not counted. A narrow row (two integer columns) counts about 1.4 KB, a row with 2 KB of text about 3.4 KB. Events that a processor makes are not counted.

Measured peak memory of one pipeline (Kafka JSON sink, release build) holding one transaction below the caps, above the idle process:

| Rows | Policy, caps | MySQL | PostgreSQL |
|---|---|---|---|
| 85,000 narrow | `fail`, 250,000 / 128 MiB | 231 MB | 218 MB |
| 37,000 wide (2 KB text) | `fail`, 250,000 / 128 MiB | 186 MB | 188 MB |
| 9,900 narrow | `split`, 10,000 / 16 MiB (held whole) | 43 MB | 29 MB |
| 4,500 wide | `split`, 10,000 / 16 MiB (held whole) | 41 MB | 52 MB |
| 300,000 narrow | `split`, 10,000 / 16 MiB (in pieces) | 109 MB | 106 MB |
| 100,000 wide | `split`, 10,000 / 16 MiB (in pieces) | 135 MB | 189 MB |

A held transaction takes about 1.5 to 4 times its counted bytes, so `max_tx_bytes` sets its memory for narrow and wide rows. Before the caps counted decoded memory, a narrow transaction at the `fail` event cap (249,000 rows) took 686 MB (MySQL) and 625 MB (PostgreSQL).

With replay capture on, a held event counts twice (the capture keeps a copy until the commit). The real cost is higher: a transaction near the `fail` cap with replay capture took 572 to 692 MB, about 5 times the cap. Size memory for that number when replay capture is on. A captured commit unit larger than the replay `max_envelope_bytes` (default 8 MiB) stops the pipeline (cause `oversized_replay_envelope`, see [Envelope size limit](replay.md#envelope-size-limit)), so a large transaction with replay capture also needs a larger `max_envelope_bytes`.

A transaction delivered in pieces, or any backlog that the source reads faster than the sinks write, also fills the source-to-coordinator queue (8,192 items / 32 MiB by default, see above). The last two rows include it: 30 whole transactions of 9,900 rows read as one backlog reached 97 MB (MySQL) and 113 MB (PostgreSQL). With the earlier queue of 32,768 items and no byte bound the last two rows were 162 to 246 MB, and a backlog at 500 rows per transaction peaked at 215 MB (MySQL) and 328 MB (PostgreSQL) instead of 163 and 200 MB, at the same drain rate.

## Concurrency and in-flight

- `max_inflight` default **1** [operator]. It bounds **pipeline batch depth**, not concurrent sink delivery: delivery is processed FIFO by a single delivery task to preserve checkpoint ordering, so raising it does **not** parallelize sinks [code-derived]. With `respect_source_tx = true` (the default), `max_inflight` **must** be 1 (startup fails otherwise) [code-derived]. So the effective default is single-in-flight.
- Snapshot parallelism [operator]: `discovery_page_size` **1,000** (catalog rows per discovery query), `max_parallel_tables` **8**, `chunk_size` **10,000** rows, `intra_table_parallel` **false**, `max_parallel_chunks` **4** (only when intra-table parallel), `anchor_timeout_secs` **10**. Effective table concurrency is `min(max_parallel_tables, table_count)`.

## Queue and DLQ bytes

- DLQ (when `journal.enabled = true`, default **off**): `max_entries` **10,000** [operator], `max_age_secs` **7 days** [operator], `overflow_policy` **DropOldest** [operator] (`Reject`/`Block` also available). The `Block` policy waits at most **60 s** before failing closed [code-derived]. Journal `max_event_bytes` default **256 KB** [operator].
- Replay stream (default off): `max_entries`/`max_bytes` default **0 = unbounded** [operator]; `max_envelope_bytes` **8 MiB** [operator]; `retention_secs` 24 h.
- Secret material cap: **1 MiB** per secret [code-derived].

## Source-log retention

Retention windows are **[external]** (enforced by the source DB); preflight only estimates risk.

- **PostgreSQL**: one replication slot retains WAL. `max_slot_wal_keep_size` governs the cap. Preflight estimates snapshot WAL as ≈ **2× data bytes** and warns at **≥50%** / flags HIGH risk at **≥80%** of `max_slot_wal_keep_size` [code-derived heuristic]. `wal_status = lost/unreserved` is reported. Set `max_slot_wal_keep_size` generously or the slot can be invalidated mid-snapshot.
- **MySQL**: `binlog_expire_logs_seconds` (fallback `expire_logs_days`) governs binlog retention. Preflight estimates snapshot duration and warns at **≥50%** / HIGH at **≥80%** of the retention window [code-derived heuristic]; post-snapshot it fails closed if the captured binlog file was purged during the snapshot.
- Snapshot throughput estimate used by both: **20 MB/s per worker** [code-derived heuristic, not measured].
- During a snapshot, retention the anchor needs (the PostgreSQL slot, the MySQL anchor binlog file) and the anchor's age (`snapshot.max_anchor_age_secs`, default 24 h) are checked continuously: a warning incident at 80%, and at the limit the generation stops and **blocks** before anything is lost (`snapshot_anchor_unavailable`) [code-derived, tested]. See [Bounds and blocking](snapshots.md#bounds-and-blocking).

## Database connections

Per **pipeline** [code-derived; scales with snapshot config]:

- **Snapshot connection cap** [operator]: every snapshot connection, across all pipelines of the process, is taken from one pool of `--max-snapshot-connections` (default **64**); each source's share is `snapshot.max_snapshot_connections` (default `max_parallel_tables x max_parallel_chunks + 2`). A snapshot that cannot get its 3 base connections queues holding nothing (`deltaforge_snapshot_queued`). See [Connection limits](snapshots.md#connection-limits).
- **Schema Registry requests** [operator]: Avro sinks send at most `--max-avro-registry-requests` (default **16**) requests at once to one registry, across all pipelines of the process; the first registration of many tables runs that many at once (see [Avro first registration](envelopes.md)).
- **PostgreSQL** - snapshot: `1` anchor + `min(max_parallel_tables, tables)` workers (up to 8) + up to `×max_parallel_chunks` per worker if `intra_table_parallel` (worst case with defaults + intra-table ≈ **~41**), within the source's share. Steady CDC: **1** replication connection (= 1 walsender) + occasional short-lived control connections. No source-side connection pool - each is an individual connection.
- **MySQL** - snapshot: `1` lock connection + `min(max_parallel_tables, tables)` workers + `1` binlog-position guard, within the source's share. Steady CDC: **1** binlog stream (+ one per proof scan in flight; proof scans have no separate cap) + the source's control-plane pool of at most `proofs.control_connections` (default **4**, range 2-16, at most one kept idle), within the process budget `--max-mysql-control-connections` (default **32**, minimum 6, a command-line flag only; 4 reserved for cancellations) [code-derived, tested]. At most 4 schema captures hold metadata locks at a time across the process. Cancelling a capture opens a short-lived extra connection to run `KILL`. The `deltaforge preflight` command opens its own connections outside this budget. See [Control-plane connections](sources/mysql.md#control-plane-connections).
- **Storage backend (PostgreSQL)**: one connection pool per backend instance (shared across pipelines), `max_size` = deadpool default **≈ CPU × 4** [library-default], plus one background TTL-sweep task.

Size `max_connections` on the source and on the PostgreSQL storage DB for the snapshot peak, not steady state: at most `--max-snapshot-connections` snapshot connections across the process.

## PostgreSQL slots and walsenders

- **One replication slot and one walsender per PostgreSQL source** [code-derived]. Provision `max_replication_slots` and `max_wal_senders` ≥ number of PG source pipelines on that server, with headroom for other consumers.

## Checkpoint-store and schema-registry load

- **Checkpoint writes: one `put_raw` per checkpointed sink per committed batch, with no coalescing** [code-derived]:

  ```
  checkpoint writes/sec = committed batches/sec × checkpointed sinks
  ```

  This is workload-dependent and has **no configured QPS ceiling**. `max_ms = 50` is a time-based *flush ceiling*, not a rate cap: batches also flush on `max_events`, `max_bytes`, and when the input drains (at most once per `min_flush_interval_ms` while nothing is in flight), so committed-batches/sec can be much higher than `1000/max_ms` under load. Size the checkpoint/storage backend for the actual committed-batch rate × checkpointed sinks across all pipelines. Reads are change-driven (the source is notified on commit), not polled.
- **Checkpoint reads are scoped to the source** [code-derived, measured]: a source reads its per-sink checkpoints by key prefix, answered by the store as a bounded key range (PostgreSQL: a partial index on the checkpoint namespace). Cost does not grow with the number of other sources or pipelines sharing the store.
- **Schema registry startup reads one record** [measured]: no namespace scan and no history replay; each table's latest schema is read on first use and cached within the budget above. See below.

## Schema registry at scale

Measured with the dense-catalog harness (`crates/scale-harness`, `registry-scale`; see its README to reproduce) at commit `664838a`, on a developer machine, single runs, SQLite state store. The numbers are indicative, not guarantees; the shape (what does and does not grow) is the point. The raw output of these runs, and of the CDC-restart, migration and snapshot measurements below, was not retained, so they rest on the reported figures alone.

Synthetic registries: *N* tables per source × 2 sources with the same table names (colliding across sources), 2-3 versions each, generated through the normal registration path. 100 active tables are looked up.

| | 100K tables × 3 versions | 1M tables × 2 versions |
|---|---|---|
| Registry startup | 1 key read, 0.04 ms | 1 key read, 0.04 ms |
| First lookup of a table (cold) | 1 read; p50 31 µs, p99 230 µs | 1 read; p50 21 µs, p99 35 µs |
| Repeat lookup (cached) | no store access; p50 3 µs | no store access; p50 2 µs |
| Working set 4× the cache budget | stays within budget, evicts | stays within budget, evicts |
| 64 concurrent first lookups of one table | 1 store read | 1 store read |
| Reads of another source's records | 0 | 0 |
| Time to first CDC event after a restart (PostgreSQL / MySQL) | 34 ms / 21 ms | 45 ms / 21 ms |

- **PostgreSQL state store** (100K tables × 2 versions × 2 sources, local container): the same operation counts as SQLite - startup 1 key read (1.4 ms), a cold lookup 1 read (p50 205 µs, p99 816 µs, network round trips), cached lookups no store access, 1 read for 64 concurrent first lookups, 0 reads of other sources. Migration of 10K tables: ~56-60 s at 1 version and ~185 s at 5 versions per table (vs ~4 s / ~14 s on SQLite); memory the same ~2.4-2.5 KB per mapped table. Registrations ran at ~250/s against ~3,600/s on SQLite.
- **Time to first CDC event**: the source's own registry holds *N* synthetic tables (they are not in the source database); a row committed while the pipeline was stopped is timed from source start until the sink receives it. The storage calls in that window are identical at 100K and 1M tables (PostgreSQL: 12 key reads, 8 prefix-scoped checkpoint listings, 1 write, 1 schema read; MySQL: 5, 1, 1, 1) with no registry scan. This isolates the registry.
- **CDC restart against a large live catalog** [measured]: the source's table pattern matches 20 or 1,000 real tables in the database (only one of them changes). A CDC-only restart does the same work at both sizes, measured up to the arrival of the first event: the same storage operations, calls and returned and written bytes per primitive (PostgreSQL 11 key reads, 3 latest-version reads; MySQL 9 key reads; the timer-driven rereads of the sink checkpoints for WAL feedback are not counted), no registry enumeration, and the same number of statements on the server (PostgreSQL 9, MySQL 27); no catalog enumeration and no schema load for tables without changes. Both runs create the same 1,000 tables; only how many the pattern matches differs. Reproduce with `cargo test -p scale-harness --test live_ttfce -- --include-ignored` or `registry-scale --live postgres,mysql --live-catalog-tables N`.
- **Per-source schema cache** [code-derived]: the resident (heavyweight) table schemas are capped at 4,096 tables or about 64 MiB of serialized schema per source, whichever is reached first, with least-recently-used eviction. The limit is fixed (not an operator setting). An evicted table is rebuilt from durable history as exactly the version it resolved to, so the source keeps a compact record per table resolved in the current lineage generation (table key, version, sequence, fingerprint). That record is not bounded: it grows with the distinct tables used since the source started (or last changed lineage), and the 64 MiB does not include it or the cache's key and map overhead. Bounding or paging these records is a later capacity improvement.
- **MySQL schema selection caches** [code-derived, measured]: each MySQL source caches validated timelines, shared barrier streams (once each), row-schema selections and read-ahead versions within a quarter of the process's memory limit (its cgroup's) of estimated memory by default, 256 MiB to 8 GiB, or 1 GiB without a limit (the source's `selection_cache_bytes`, 16 MiB to 10 GiB; the bound in force is exported as `deltaforge_mysql_selection_cache_limit_bytes`), with no fixed number of tables, evicted least recently used first (`deltaforge_mysql_selection_cache_evictions_total{pipeline,source}`); the estimate (the maps' buckets and the index by database and table that barriers use included) and the timelines held are exported as `deltaforge_mysql_selection_cache_bytes` and `deltaforge_mysql_selection_cache_timelines`, under the same labels. The estimate covers the memory the entries allocate (jemalloc's allocated bytes at their size classes): measured at 0.78 to 0.99 of it for mixtures of up to 70,000 tables with selections, versions and shared barrier streams, also after eviction and invalidation. It does not count pages the allocator keeps after entries are freed: after eviction the process's RSS can stay near its peak until jemalloc returns them. **Correction:** this page earlier stated a bound of 4,096 tables and 256 MiB whose bytes covered resident memory (measured at 0.66 to 0.75 for timelines alone). That estimate counted a selected schema or read-ahead version by its encoded size, far below what it allocates: at 40,000 tables with 12-column schemas it counted 208 MB of the 876 MB they allocated (4.2 times more). The earlier claim held only for timelines. How many tables fit depends on their schemas: about 27 KB for a 12-column table with its selection and version, a few KB for a narrow one. A load in flight adds at most one statement's read (64 MiB of stored records and one record) and one read of the table needed now (the same limit). An evicted entry is rebuilt from the durable registry and activation records, never from the live catalog, in batches of up to 256 tables. When the active tables do not fit, the cache evicts on almost every new table and the drain slows: measured on a 200,000-table catalog of 100 shared definitions (about 2.7 KB per active table), 80,000 active tables fit the default with no eviction, while 160,000 held about 119,000 and evicted 1.4M entries over a 2M-change backlog, draining about 2.5 times slower. On a 1,000,000-table catalog of the same kind in a 6 GiB container, 256 MiB held about 112,000 tables: with 160,000 to 640,000 active tables the part of a 2M-change drain after activation took 80 to 116 s, against 15 to 23 s with a bound that held them all (512 MiB to 2 GiB); with bounds of 512 MiB to 3 GiB the process peaked at the bound plus 0.4 to 1.3 GiB; the default at that limit is 1.5 GiB, about 550,000 such tables. Each source takes its own bound: several sources in one process can each take a quarter of the limit, so set `selection_cache_bytes` when they share one. The source then logs a warning at most every 5 minutes; raise `selection_cache_bytes` to the active tables' size. See [Activation histories](sources/mysql.md#activation-histories).
- **MySQL binlog table maps** [code-derived, tested]: a MySQL source holds the table maps of the open transaction only, in its binlog parser and in its dispatching state, each released at the transaction's end (an XID, `COMMIT`, `ROLLBACK`, a DDL, or a compressed transaction; GTIDs on or off) and when the stream is reopened. MySQL can give a table a new table id each time it reopens it after evicting it from its table cache, so this keeps memory independent of how often table ids change. Exported per source as `deltaforge_mysql_table_maps{pipeline,source,map}` (the maps held now; `map` is `parser` or `source`) and `deltaforge_mysql_table_maps_installed_total{pipeline,source,map}` (table maps installed: a transaction that maps a table installs it again, so this is not a count of distinct table ids). v0.1.0-rc.1 kept every table map it received (see its known defect in [Supported Deployment Envelope](deployment-support.md)).
- **Pre-upgrade schema history migration** (`deltaforge schema-migrate`) [measured]: memory grows with the number of **mapped tables**, not with history length: about 2.4-2.8 KB per mapped table (10K tables: ~39 MiB peak; 100K tables: ~243 MiB peak), unchanged between 1 and 5 versions per table and between page sizes. Time: 100K tables took ~36 s at 1 version and ~135 s at 5 versions per table. For very large catalogs, split the migration with `--tenant` / `--source` or several mapping files.

## Metric cardinality

- **Default: independent of the table count** [measured]. No metric carries a table label unless the pipeline enables `metrics.per_table`; a live test records identical series sets for pipelines over 10 and 1,000 tables (apart from batch flush causes, a closed set that varies with timing). See [Observability](observability.md#metric-cardinality-and-per-table-detail).
- **Opt-in per-table detail** [code-derived, measured]: at most `max_tables + 1` table values (default 100, up to 10,000) per metric and remaining label set; the per-table lag holds at most `max_tables + 1` series per pipeline and drops a table's series after `lag_idle_secs` without events. The histogram (`deltaforge_schema_sensing_seconds`) multiplies this by its buckets. Budget Prometheus accordingly before raising `max_tables`.

## Table and source-unit counts

- **No coded limit on tables per source or pipelines per instance** [confirmed absent]. Practical limits come from: initial snapshot time (linear in the tables and rows copied; the durable plan is bounded by `snapshot.max_plan_bytes` / `max_plan_items`), and connection/slot math above. A CDC start does no per-table work (see below). The schema registry is no longer one of them ([measured] to 1M tables per source).
- **MySQL source servers with large catalogs** [measured, one MySQL 8.4 server, 200,000 tables in 2,000 databases, default table caches]: activating tables opens each one on the server (the capture's metadata lock and shape read), and with the default `table_open_cache` (4,000) and `table_definition_cache` (2,000) nearly every open misses. The server's memory then grew from 1.2 GiB to 6.3 GiB over the first 160,000-table activation after a restart and by about 0.5 GiB per later activation, and was not released; at its 10 GiB container limit, lock statements stalled for 5 to 16 seconds and the server was then killed for running out of memory. DeltaForge failed closed (retried the capture, stopped the pipeline with an incident, kept its checkpoint before the unproven window). Give a source server with a large catalog memory headroom well beyond its buffer pool, and watch its memory while large active sets are activated.
- **PostgreSQL sources with large catalogs** [measured, one PostgreSQL 17 server, 600,000 tables, changes reaching 1,500 new tables per second, SQLite state store]: lag builds only while the source admits tables it has not seen before; afterwards it is 0. Two things outside DeltaForge set that lag:
  - *State-store page cache.* Admitting new tables reads and writes the state store heavily, and its pages live in the operating system's page cache, outside the process memory limit. On a host under memory pressure the kernel evicted those pages, and DeltaForge re-read 6.8 to 7.7 GB from disk per run while staying far below its own memory limit; lag varied widely between otherwise identical runs. Protecting 4 GiB of the process's memory (cgroup v2 `memory.low`, for example Docker `--memory-reservation 4g`) cut the re-reads to 0.2 to 0.5 GB and gave lag p99 of 2 s in three of three runs with [`activation_capture_concurrency: 1`](sources/postgres.md#capturing-the-next-window-ahead) (18 s with `0`). Give DeltaForge memory headroom or protection beyond its process size when a large catalog is activated. The counters `deltaforge_cgroup_file_refaults_total` and `deltaforge_process_disk_read_bytes_total` and a warning show when the store is read again from disk (see [SQLite page cache](storage.md#sqlite-page-cache)).
  - *Source analyze waves.* When autovacuum analyzes many tables at once (typically soon after many tables are created or first written), each analyzed table invalidates catalog caches, and in PostgreSQL 17 every such invalidation makes the walsender scan its whole relation map. Measured at 40,000 tables, this took 52% of the walsender's CPU, and with autovacuum off decoding ran 3.9 times faster; in one 600,000-table run, a wave of 139,000 analyzed tables coincided with about four times the usual walsender CPU and much higher lag. This applies to every logical-replication reader, not only DeltaForge. After creating many tables, run `ANALYZE` on them before their traffic starts, and check `pg_stat_user_tables.autoanalyze_count` when lag rises during activation.
- **Single-instance requirement**: run exactly one DeltaForge process against a given state store (see [Supported Deployment Envelope](deployment-support.md#topology-single-owner-per-source)) [code-derived containment].
- **Conservative starting configuration (unvalidated, not a supported limit)**: a small number of pipelines (single digits) and tens-to-low-hundreds of tables per source is a reasonable place to start, and grow only after a soak in your environment. We have not measured enough to claim either that larger configurations are unsupported or that this range is universally safe - both directions are **[unknown]** pending benchmark.

## Throughput

Throughput is environment-dependent and is **[measured] only on a developer machine** (single runs, heavy desktop contention observed), so no headline number is published as a guarantee. The figures in [Performance Tuning](performance.md) are such development-machine observations, useful for the relative effect of settings only; comparative benchmarks are defined in the [benchmark design](https://github.com/vnvo/deltaforge/blob/main/docs/design/benchmarks.md) and run after rc.1. Treat sustained throughput as **[unknown]** for your environment until you run a soak. Backpressure bounds queued item count and batch/transaction payloads where their byte limits are enabled, but it does not provide a process-wide memory bound.

## Known scaling caveats (pending benchmark)

These are **[unknown]** and should be validated before scaling up:

- Aggregate/RSS memory under sustained load (no coded cap).
- Initial snapshot time for sources capturing many tables: discovery reads the catalog in keyset pages (`discovery_page_size`, one query per page) and each table's schema is resolved once, from the schema registry when known or the source catalog otherwise (a CDC restart does neither; see above).
- Initial snapshots of large catalogs [measured to 10,000 tables]: snapshot state is a durable, paged plan with constant-size boundaries and no progress rewrites; resident queue state is bounded by `discovery_page_size` and `max_parallel_tables`. From 1,000 to 10,000 tables, boundary bytes grew 10x and wall time 10.5x (PostgreSQL) and 12.2x (MySQL). Total process memory still grows with the tables captured, through the schema caches (MySQL peak RSS growth 17.9 MiB at 1K, 48.4 MiB at 10K). Figures, environment and scope in [Initial Snapshots](snapshots.md#scale). **Qualification beyond 10,000 tables per source (up to 400,000 per source, and fleets of 50 to 120 million tables) is a milestone after rc.1, not a current support claim.**
- MySQL control-plane pool sizing (`proofs.control_connections`, `--max-mysql-control-connections`) under many concurrent pipelines.
