<p align="center">
  <img src="https://cdn.jsdelivr.net/gh/devicons/devicon/icons/postgresql/postgresql-original.svg" alt="PostgreSQL" width="80" height="80">
</p>

# PostgreSQL source

DeltaForge captures row-level changes from PostgreSQL using logical replication with the pgoutput plugin.

## Prerequisites

### PostgreSQL Server Configuration

Enable logical replication in `postgresql.conf`:

```ini
# Required settings
wal_level = logical
max_replication_slots = 10    # At least 1 per DeltaForge pipeline
max_wal_senders = 10          # At least 1 per DeltaForge pipeline
```

Restart PostgreSQL after changing these settings.

### User Privileges

Create a replication user with the required privileges:

```sql
-- Create user with replication capability
CREATE ROLE deltaforge WITH LOGIN REPLICATION PASSWORD 'your_password';

-- Grant connect access
GRANT CONNECT ON DATABASE your_database TO deltaforge;

-- Grant schema usage and table access for schema introspection
GRANT USAGE ON SCHEMA public TO deltaforge;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO deltaforge;

-- The replication SLOT is auto-created on first run using the REPLICATION
-- attribute granted above. The PUBLICATION is NOT auto-created — create it
-- yourself (see "Replication Slot and Publication" below).
```

The same role reads the catalog for capture-time annotations and checks.
Each such read first proves, in its own snapshot, that it reaches the node
and the live walsender serving the stream: it reads `pg_replication_slots`,
`pg_stat_activity` (the walsender's row; visible to the same role, otherwise
grant `pg_read_all_stats`) and `pg_control_system()`. A capture takes the
table's `ACCESS SHARE` lock (granted by `SELECT` on the table) for a few
milliseconds: inserts, updates and deletes are not blocked, DDL on that table
waits until the capture ends.

**Unsupported:** a tracked table with a stored generated column
(`GENERATED ALWAYS AS ... STORED`) is refused (`pg_table_unsupported`)
before any of its rows, by the snapshot and by the stream: pgoutput does
not publish generated columns.
Exclude the table or drop the generation.

### pg_hba.conf

Ensure your `pg_hba.conf` allows replication connections:

```
# TYPE  DATABASE        USER            ADDRESS                 METHOD
host    replication     deltaforge      0.0.0.0/0               scram-sha-256
host    your_database   deltaforge      0.0.0.0/0               scram-sha-256
```

### Replication Slot and Publication

DeltaForge creates the replication **slot** on first run and records durable
**ownership** of it (bound to the server's `system_identifier`, the database, the
slot name, and the plugin). The **publication** is never created by DeltaForge:
create it, then register it.

```sql
CREATE PUBLICATION my_pub FOR TABLE public.orders, public.order_items;
```

### The publication contract

A publication DeltaForge streams from is **immutable while it is registered**.
Registration is a superuser step, done before the source's first start:

```bash
deltaforge pg-publication --dsn-file superuser.dsn register --publication my_pub
# review the database-wide impact printed, then repeat with --confirm
```

Registering a publication:

- requires an explicit `FOR TABLE` list of ordinary tables, with all four
  publish operations, no row filter, no column list, no
  `publish_via_partition_root` and no `publish_generated_columns`. `FOR ALL
  TABLES`, `TABLES IN SCHEMA` and partitioned tables are refused: their
  membership changes without publication DDL;
- transfers the publication to the NOLOGIN role
  `deltaforge_publication_owner` and records its canonical digest and the WAL
  position of the registration;
- installs enforcement for the **whole database**. While any publication of
  the database is registered, every `ALTER PUBLICATION` and `DROP PUBLICATION`
  is refused for every role, superusers included, and any drop that would
  remove a registered publication's table (`DROP TABLE`, `DROP SCHEMA ...
  CASCADE`, `DROP OWNED`, ...) is refused inside its transaction. The database
  enforces this while DeltaForge is stopped.

At startup and on every reconnect, before it snapshots, decodes, emits or
advances a checkpoint, the source verifies that enforcement is intact, the
publication is registered and its live digest equals the registration it
accepted, and that it does not stream from WAL older than the registration.
Otherwise it stops with `pg_publication_changed` or
`pg_publication_enforcement`.

**Changing a publication** (membership, options, a table drop) is a
database-wide maintenance procedure:

1. stop every DeltaForge PostgreSQL source using the database;
2. for each, record how it continues:
   `deltaforge recover apply <pipeline> pg-publication-maintenance --arg mode=resnapshot`
   (then the `resnapshot` operation) or `--arg mode=abandon` (the backlog
   before the new registration is skipped and never delivered; the applied
   plan is the audit record);
3. `deltaforge pg-publication ... unregister --publication <each>`;
4. `deltaforge pg-publication ... uninstall` (refused while any registration
   remains, naming them);
5. apply the change;
6. register the publications again (new digests);
7. restart the sources.

**Outside the guarantee:** a superuser can disable or drop the enforcement
triggers. The source detects it at its next startup or reconnect and stops,
but changes made between the tampering and that check are not guaranteed to
have been captured completely.

### Replica Identity

For complete before-images on UPDATE and DELETE operations, set tables to `REPLICA IDENTITY FULL`:

```sql
ALTER TABLE public.orders REPLICA IDENTITY FULL;
ALTER TABLE public.order_items REPLICA IDENTITY FULL;
```

Without this setting:
- **FULL**: Complete row data in before-images
- **DEFAULT** (primary key): Only primary key columns in before-images
- **NOTHING**: No before-images at all

DeltaForge warns at startup if tables don't have `REPLICA IDENTITY FULL`.

### Unchanged TOAST values

PostgreSQL stores large values out of line (TOAST). When an UPDATE leaves
such a value unchanged, PostgreSQL does not send it in the new row.

- **Under `REPLICA IDENTITY FULL`** PostgreSQL sends the complete old row,
  including those values (verified on PostgreSQL 14 through 18). DeltaForge
  fills each unchanged value from the old row, exactly. The event's `after`
  is complete.
- **Otherwise** the value is not available. Sinks that accept partial rows
  (native JSON: Kafka, Redis, NATS, HTTP, S3 JSON Lines) leave it out of
  `after` and list it in `unchanged_columns`.

**Sinks that need complete rows** (Avro encoding on any sink, S3 Parquet,
ClickHouse, Elasticsearch) cannot represent a missing value. A pipeline with
at least one of them requires `REPLICA IDENTITY FULL` on every captured table
that has a TOAST-capable column (any variable-length type stored with a
strategy other than `PLAIN`, domains and arrays included, read from the
catalog).

- **At start:** a bulk check over the publication's tables, before anything is
  snapshotted or streamed, refuses the pipeline with `pg_table_unsupported`
  (class `toast_without_full_identity`). The source log names every such
  table with its TOAST-capable columns and the statement that fixes it, for
  example `ALTER TABLE "public"."docs" REPLICA IDENTITY FULL;`. The refusal
  contains table and column names only, never row values, and the checkpoint
  does not move.
- **While running:** the check is repeated whenever PostgreSQL announces a
  table's definition (stream start, after DDL, after reconnect or failover),
  so changing a table's identity away from `FULL` stops the source before
  that table's next row.

A pipeline whose sinks all accept partial rows does not require `FULL`; one
sink that needs complete rows is enough to require it.
`deltaforge_pg_unchanged_toast_total{pipeline,source,outcome}` counts values
filled from the old row (`reconstructed`) and values left unavailable
(`unavailable`).

**WAL cost of `FULL`.** Under `FULL`, every UPDATE and DELETE writes the
complete old row to the WAL, and the old row includes its out-of-line values
even when the UPDATE leaves them unchanged. The cost grows with row width:

| Workload (PostgreSQL 17, one 1,000-10,000 row UPDATE, steady state) | WAL with `DEFAULT` | WAL with `FULL` |
|---|---|---|
| Narrow rows (`int`, `int`, short `text`), one column changed | 227 B/row | 251 B/row (+10%) |
| Rows with 16 KiB of out-of-line `text`/`jsonb`, a small column changed | 253 B/row | 16.3 KiB/row (about 66x) |

More WAL also means more WAL decoded and sent to the source, and more
retained for the slot while the source is behind. For wide, frequently
updated tables, weigh this against delivering those tables only to sinks
that accept partial rows.

## Configuration

Set `spec.source.type` to `postgres` and provide a config object:

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `id` | string | Yes | — | Unique identifier for checkpoints and metrics |
| `dsn` | string | Yes | — | PostgreSQL connection string |
| `slot` | string | Yes | — | Replication slot name |
| `publication` | string | Yes | — | Publication name |
| `tables` | array | Yes | — | Table patterns to capture |
| `start_position` | string/object | No | — | ⚠️ Parsed but not yet implemented — a new slot always starts at its consistent point (the current WAL LSN when it is created) |
| `max_message_bytes` | integer | No | 1 GiB | Largest replication message accepted, 1 to 1073741824 bytes (see [Message size limit](#message-size-limit)) |
| `max_stream_relations` | integer | No | 100000 | Distinct tables one replication stream may carry before the source starts a new one; `0` never recycles (see [Walsender memory bound](#walsender-memory-bound)) |
| `activation_capture_concurrency` | integer | No | 0 | Activation windows captured ahead of the one being admitted: `0` or `1` (see [Capturing the next window ahead](#capturing-the-next-window-ahead)) |
| `idle_checkpoint_secs` | integer | No | 10 | While the captured tables are idle, record the server's replication position as a checkpoint at most once per this many seconds, so the slot releases WAL written elsewhere; `0` never does (see [Idle captured tables](#idle-captured-tables)) |

### Message size limit

PostgreSQL sends each row change as one replication message, so a single wide row (or a large `pg_logical_emit_message()` payload) must fit under `max_message_bytes`. A larger message is refused before any of it is buffered, and the source stops fail-closed with the incident `pg_message_too_large`:

- the session that received it is abandoned and the source does not reconnect: a reconnect with the same limit would meet the same message again;
- the checkpoint stays before the message's transaction, so nothing of it is acknowledged or delivered partially;
- the evidence is the message's size (`message_bytes`), the limit (`message_limit`) and the source, never the payload.

Raise `max_message_bytes` above the reported size and restart the pipeline: it resumes from the held checkpoint and delivers the whole transaction. The limit bounds one message, not a transaction or total memory.

### Walsender memory bound

PostgreSQL's walsender keeps decoding state for every table its stream has carried, about 9 KB per table, until the stream ends. A long-lived stream over many active tables therefore grows without limit (about 0.9 GB at 100,000 tables, 5 GB at 600,000). On a memory-limited server the out-of-memory killer may pick the walsender, and PostgreSQL then restarts every backend.

`max_stream_relations` bounds it. When the stream has carried that many distinct tables, the source ends it at the next transaction boundary and starts a new one at the end of the last delivered transaction. Nothing is delivered twice and no transaction is split. The new walsender starts empty; each table that changes again is sent and proven again as on any reconnect (batched, about 0.1 ms per table measured), plus about 1 to 2 s for the reconnect itself. The catalog session the source uses for proofs is reopened at the same time.

- Each recycle logs `stream recycled` and counts in `deltaforge_pg_stream_recycles_total`.
- With more active tables than the bound, the stream recycles every time the bound is reached. Raise it if the server has the memory; lower it on a tight server.
- The count covers the tables the stream sends. Tables changed on the server but outside the publication add to the walsender's memory too and are not counted.

### Capturing the next window ahead

Tables the source sees for the first time are admitted in activation windows of up to 200 tables: one locked catalog capture of the window's tables (a read-only transaction holding `ACCESS SHARE` on them), then one state-store write. Windows are admitted one after another, so during a burst of new tables the source spends its time alternating between the capture on PostgreSQL and the write to its own store.

With `activation_capture_concurrency: 1`, while a window's state-store write runs, the source forms the next window from events it has already received and starts that window's capture on a second catalog connection. Decisions, writes, delivery order and checkpoints are unchanged: the next window is decided only after the current one is written, and it uses the early capture only if that capture was proven against the same replication stream, at or past the window's position, and read every table the window decides. Otherwise the early capture is discarded and the window captures as it would without it.

- Up to two capture transactions are open on the server at once, each holding `ACCESS SHARE` locks on up to 200 tables: plan `max_locks_per_transaction` for twice the window's tables. A DDL statement that needs `ACCESS EXCLUSIVE` on one of them waits for that capture to finish, as it does with one.
- The source opens one more connection to the server.
- `deltaforge_pg_activation_captures_ahead_total{outcome}` counts each early capture: `used`, or not used (`stream_changed`, `not_covered`, `failed`, `unused`).
- Leave it at `0` on a server with little spare CPU: the catalog reads of two windows can run at once.

### DSN Formats

DeltaForge accepts both URL-style and key=value DSN formats:

```yaml
# URL style
dsn: "postgres://user:pass@localhost:5432/mydb"

# Key=value style
dsn: "host=localhost port=5432 user=deltaforge password=pass dbname=mydb"
```

### TLS

Every connection the source opens (the replication stream, catalog and
snapshot reads, health checks) uses TLS as the DSN's libpq settings say, and
**`verify-full` is the default**: without settings, the server must present a
certificate trusted by the public (Mozilla) roots and valid for the DSN's
host.

| `sslmode` | Encrypted | Server certificate |
|---|---|---|
| `verify-full` (default) | yes | chain and host name verified |
| `verify-ca` | yes | chain verified, host name not |
| `require` | yes | not verified |
| `disable` | no | none |

- `sslrootcert`: a PEM file of the CAs to trust. Without it, DeltaForge trusts the public CAs, the system CA store and the `--tls-ca-file` file ([TLS](../configuration.md#tls)).
  (for a private CA or a managed service's CA bundle).
- `sslcert` and `sslkey`: a client certificate and its key (PEM), for
  `cert` authentication in `pg_hba.conf`. Both or neither.
- `prefer` and `allow` are refused: they fall back to plaintext without an
  error. A setting is either applied or the source does not start.
- A host given as an IP address is verified against the certificate's IP
  addresses.
- Certificate files are read at every connect, so a replaced file is used by
  the next connection.
- A TLS failure (untrusted or expired certificate, wrong host name,
  unreadable file) stops the source with the reason; it is a configuration
  problem and is not retried.

```yaml
# A private CA, with a client certificate
dsn: "host=db.internal dbname=shop user=deltaforge sslrootcert=/etc/deltaforge/tls/ca.pem sslcert=/etc/deltaforge/tls/df.pem sslkey=/etc/deltaforge/tls/df.key"

# The URL form
dsn: "postgres://deltaforge@db.internal/shop?sslmode=verify-full&sslrootcert=/etc/deltaforge/tls/ca.pem"

# A local development database without TLS
dsn: "postgres://deltaforge:pass@localhost:5432/shop?sslmode=disable"
```

### Table Patterns

The `tables` field supports flexible pattern matching:

```yaml
tables:
  - public.orders          # exact match: schema "public", table "orders"
  - public.order_%         # prefix: tables starting with "order_" (same as public.order_*)
  - myschema.*             # wildcard: all tables in "myschema"
  - %.audit_log            # cross-schema: "audit_log" table in any schema
  - orders                 # table "orders" in every schema
```

A wildcard (`*` or `%`) only counts as the last character of a part (a prefix match); `_` and any other character are literal. A pattern without a qualifier matches that table name in every database/schema. The initial snapshot copies exactly the tables these patterns capture during CDC.

System schemas (`pg_catalog`, `information_schema`, `pg_toast`) are always excluded.

### Start Position

> ⚠️ **Not yet implemented.** `start_position` is accepted by the config parser but currently ignored — a new slot always starts from its consistent point (the current WAL position when it is created). The forms below are aspirational.

Intended to control where replication begins when no checkpoint exists:

```yaml
# Start from the earliest available position (slot's restart_lsn)
start_position: earliest

# Start from current WAL position (skip existing data)
start_position: latest

# Start from a specific LSN
start_position:
  lsn: "0/16B6C50"
```

### Example

```yaml
source:
  type: postgres
  config:
    id: orders-postgres
    dsn: ${POSTGRES_DSN}
    slot: deltaforge_orders
    publication: orders_pub
    tables:
      - public.orders
      - public.order_items
```

## Resume Behavior

DeltaForge checkpoints progress using PostgreSQL's LSN (Log Sequence Number):

1. **With checkpoint**: Resumes from the stored LSN
2. **Without checkpoint**: Uses the slot's `confirmed_flush_lsn` or `restart_lsn`
3. **New slot**: Starts from the slot's consistent point (the LSN its creation returns): changes committed after it are captured.

The pipeline reports `running` only once the slot exists, the start position is persisted for every sink and the stream is open, with that position as `capture_start`. A retry or restart before then starts from the slot again, never from a newer position.

Checkpoints are stored using the `id` field as the key.

## Snapshot (Initial Load)

Two strategies ([Initial Snapshots](../snapshots.md#strategies)): `online`
(the default) reads each table in chunks while logical replication runs;
`point_in_time` reads every table in one exported snapshot before logical replication
starts.

### Online (default)

The slot is created and the stream starts at its consistent point at once.
Up to `max_parallel_tables` tables are read at once, each on its own reader
connection, in primary-key order, `chunk_size` rows per chunk, each chunk in
its own `REPEATABLE READ READ ONLY` transaction: the transaction's snapshot
(`pg_current_snapshot()`), the rows after the last key, then the WAL position
after the read. A reader beyond the first starts only while a connection of
the source's share (`max_snapshot_connections`) is free. No lock, no write
and no exported snapshot is held on the source.

The source holds a chunk until the stream reaches that WAL position at a
transaction boundary, then emits its rows as `Op::Read` events, without every
row whose key a transaction not visible to the chunk's snapshot changed (that
transaction's own events carry the newer state). Changes the chunk already
shows are delivered before its rows; later ones after them. So a consumer
applying events in order never sees a row go back to an older state. A chunk
whose table was truncated or changed in schema by such a transaction, or that
saw more changed keys than `max_window_keys`, is read again. So is a chunk
whose table was rewritten (a table-rewriting `ALTER TABLE` or a `TRUNCATE`)
while it waited for the table: PostgreSQL shows the rewritten table empty to a
snapshot taken before the rewrite committed, so the reader compares the table's
file under the snapshot with its live one and reads with a later snapshot when
they differ.

Every checkpoint carries the snapshot's progress (the table and the last key
emitted), so the slot's WAL is released as the sinks commit, and a restart
resumes at the last emitted chunk. Rows are compared by the key columns' text,
which a NULL key cannot give: a table whose identity columns hold a NULL needs
`strategy: point_in_time`.

### Point in time

DeltaForge performs a consistent initial snapshot using PostgreSQL's exported
snapshot mechanism before starting logical replication.

#### How it works

DeltaForge anchors CDC at the replication slot's **consistent point** `C` - the
LSN `pg_create_logical_replication_slot` returns when the slot is created - rather
than a separately sampled `pg_current_wal_lsn()`. A coordinator connection then
exports an MVCC snapshot for worker mutual consistency, and discovers and plans
the tables in that same snapshot, so each table is read exactly as it was planned;
worker connections import it into their own `REPEATABLE READ` transactions, so all
workers see one consistent DB state with no locks held on the source. Tables with a single
integer primary key are read in key order, `chunk_size` rows at a time, each
chunk starting after the last key of the one before, so the cost follows the
rows, not how far apart the keys are; others fall back to ctid page-range
chunking.

Anchoring at `C` (which precedes the snapshot read) closes the snapshot-to-CDC
seam: **no committed row is lost**. The trade-off is a **bounded at-least-once
overlap** - a change committed between `C` and the snapshot export is present in
both the snapshot and the CDC stream from `C`, so it is delivered more than once.
This is at-least-once, **not** exactly-once (see [Snapshot events](#snapshot-events)).

> **Correctness note.** Earlier versions sampled `pg_current_wal_lsn()` decoupled
> from the exported snapshot, which admitted a (small) window where a row could be
> absent from both the snapshot and the CDC stream. The slot-consistent-point
> anchor removes that window, trading the loss risk for the bounded overlap above.

**A table rewritten during the copy.** A table-rewriting `ALTER TABLE` (a column
type change, for example) or a `TRUNCATE` on a table not yet copied makes
PostgreSQL show that table empty to the exported snapshot, and logical replication
does not carry the rewritten rows. Before reading a table, each worker checks that
it was not rewritten after the export; if it was, the generation stops before any
of its rows is read, and the next start reads it in a new view, keeping the tables
every sink already received whole.

### Configuration
```yaml
source:
  type: postgres
  config:
    id: orders-postgres
    dsn: ${POSTGRES_DSN}
    slot: deltaforge_orders
    publication: orders_pub
    tables:
      - public.orders
    snapshot:
      mode: initial           # initial | always | never (default: never)
      strategy: online        # online | point_in_time (default: online)
      chunk_size: 10000       # rows per chunk
      max_parallel_tables: 8  # tables snapshotted concurrently
```

| Field | Default | Description |
|-------|---------|-------------|
| `mode` | `never` | `initial`: run once if no checkpoint exists; `always`: re-snapshot on every restart; `never`: skip |
| `strategy` | `online` | `online`: tables read in key-ordered chunks while the stream runs, resumed at the last chunk after a restart; `point_in_time`: one exported snapshot; after a restart the tables every sink received whole are kept and the rest copied again |
| `chunk_size` | `10000` | Rows per chunk (point_in_time: integer PK tables only; others use ctid chunking) |
| `max_window_keys` | `100000` | Online: the most changed keys recorded while one chunk waits for the stream; past it the chunk is read again |
| `signal_table` | `public.deltaforge_signal` | Table whose inserted rows ask for a table job (never delivered); see [On-demand table snapshots](#on-demand-table-snapshots) |
| `signal_message_prefix` | `deltaforge_signal` | Prefix of logical decoding messages that ask for a table job (never delivered) |
| `max_parallel_tables` | `8` | Tables snapshotted concurrently (online: one reader connection each) |
| `discovery_page_size` | `1000` | Tables read per catalog query during discovery; also the most plan entries held in memory |
| `max_snapshot_connections` | `max_parallel_tables x max_parallel_chunks + 2` | This source's share of the process-wide snapshot connection cap (`--max-snapshot-connections`, default 64) |
| `max_anchor_age_secs` | `86400` | Point in time: how long a generation may hold its anchor; blocks at the limit |
| `max_plan_bytes` / `max_plan_items` | 256 MiB / `1000000` | Bounds of the durable plan; blocks before sealing at either limit |

### Snapshot events

Snapshot rows are emitted as `Op::Read` events (Debezium `op: "r"`),
distinguishable from live CDC `Op::Create` events. The slot's consistent point
`C` is the CDC resume position, so **no rows are missed**. Rows committed in
`(C, snapshot-export]` are delivered by both the snapshot (as `Op::Read`) and the
CDC stream (as their change op) - the **bounded at-least-once overlap**. The two
copies carry distinct event identities:

- **Current-state / idempotent sinks** (Elasticsearch, ClickHouse `upsert`, with
  `version_source: source_position`) converge to the correct current state - the
  duplicate is absorbed by last-writer-wins.
- **Append-only sinks** (Kafka, Redis, HTTP, ClickHouse `changelog`, legacy S3)
  receive the overlapping rows twice, by design.

This is at-least-once delivery; DeltaForge does not claim exactly-once for the
snapshot-to-CDC boundary.

### Legacy-anchor warning and metric

A pipeline whose initial snapshot was completed under the older (pre-hardening)
anchor is flagged so you can decide to re-snapshot:

- a structured `WARN` at startup, and
- the gauge `deltaforge_snapshot_unsafe_anchor{pipeline,source}` held at `1`.

Re-snapshotting under this version records the safe anchor and resets the gauge to
`0`. See [Upgrade guidance](#upgrade-guidance).

### On-demand table snapshots

A table job copies some captured tables again while the source streams ([Initial Snapshots](../snapshots.md#on-demand-table-snapshots)). Besides the REST API, a job is asked for on the source itself, in two ways with one payload (`id`: the request id, acted on once; `kind`: `snapshot` or `cancel_snapshot`; `data`: `{"tables": ["schema.table", ...]}`, or `{"request": "<id>"}` to cancel):

- **A signal table** (`snapshot.signal_table`, default `public.deltaforge_signal`). DeltaForge never creates it: create it and make it a member of the source's publication **before the publication is registered** (on a registered publication, adding it is the publication maintenance procedure). Its rows are acted on and never delivered to sinks.

  ```sql
  CREATE TABLE public.deltaforge_signal (id text PRIMARY KEY, kind text NOT NULL, data jsonb);
  INSERT INTO public.deltaforge_signal VALUES
    ('rebuild-1', 'snapshot', '{"tables": ["public.orders"]}');
  ```

- **A logical decoding message** with the prefix `snapshot.signal_message_prefix` (default `deltaforge_signal`): no table and no publication change.

  ```sql
  SELECT pg_logical_emit_message(true, 'deltaforge_signal',
    '{"id": "rebuild-2", "kind": "snapshot", "data": {"tables": ["public.orders"]}}');
  ```

A malformed signal is logged and ignored. A table the source does not capture fails the job (`failed`, with the reason).

### Resume after interruption

An online snapshot **resumes** on the next restart in the same generation: the
stream at the lowest sink's position, every table that sink's copy was in after
the last chunk it committed there ([Restarts](../snapshots.md#restarts)).

A point-in-time snapshot runs again on the next restart as a new
[snapshot generation](../snapshots.md#generations), which keeps the tables every
sink received whole and copies the rest; a table is never resumed mid-copy
([Restarts](../snapshots.md#restarts)). When the sinks already hold a position (rows of the interrupted snapshot,
or a stream position before `snapshot.mode: always`), DeltaForge **keeps** its
inactive slot, which has not confirmed past that position, and anchors the new
generation there: the read view is exported now, and the stream continues from the
sinks' position, so a row they hold that the source deleted since is deleted at
them too. The slot must be provably owned and inactive; a slot dropped, lost, or
confirmed past that position blocks the generation (`snapshot_anchor_unavailable`,
see [Restarts](../snapshots.md#restarts)). A generation no sink holds a position
for creates the slot (or, when it exists, drops and recreates it) at a fresh `C`.

A snapshot counts as complete only once its terminal barrier is committed by the
sinks the commit policy requires; a restart after that completes it without
copying. Completion, lagging sinks, bounds and blocking are described in
[Initial Snapshots](../snapshots.md).

### WAL slot retention safety

DeltaForge validates replication slot health before starting a snapshot and
monitors it throughout. This prevents the slot from being invalidated during
a long snapshot, which would make the captured LSN unreachable for CDC resume.

**Preflight checks (before any rows are read):**
- Fails hard if the slot does not exist or is already invalidated
- Fails hard if `wal_status=lost`
- Warns if `wal_status=unreserved` (WAL retention no longer guaranteed)
- Estimates WAL generated during snapshot (~2× data size) against
  `max_slot_wal_keep_size`; warns at ≥50%, HIGH RISK at ≥80%

**During snapshot:**
- Background task polls `pg_replication_slots` every 30s
- Cancels immediately on slot invalidation or disappearance
- Warns but continues on `wal_status=unreserved`

**After all tables complete:**
- Synchronous final check before the generation records its rows as produced:
  a snapshot whose slot is lost, invalidated or missing never completes, and
  blocks with `snapshot_anchor_unavailable` (see
  [Bounds and blocking](../snapshots.md#bounds-and-blocking))

If you see WAL retention risk warnings:
```sql
ALTER SYSTEM SET max_slot_wal_keep_size = '10GB';
SELECT pg_reload_conf();
```

## Upgrade guidance

The slot-consistent-point anchor and durable slot ownership change how existing
slots are handled when a snapshot runs. **Steady-state CDC resume from a
checkpoint is unaffected** - the notes below apply only when a snapshot runs.

- **Existing slots created before this version** have no ownership record. A
  re-snapshot on such a slot (`mode: always`, or `mode: initial` after clearing
  the checkpoint) cannot prove ownership and **fails closed** with remediation:
  drop the slot manually (`SELECT pg_drop_replication_slot('<slot>')`) so
  DeltaForge recreates it with ownership, then restart. New pipelines and
  first-run snapshots are unaffected.
- **Ownership ambiguity / foreign slots.** If the slot exists but DeltaForge
  cannot prove exclusive ownership (missing, partial, or mismatched record - e.g.
  a different server `system_identifier` after a restore/failover) or the slot is
  **active**, it **fails closed** and never drops the slot. Remediation: confirm
  no other consumer uses it, drop it, and restart; or set `snapshot.mode = never`
  to stream from the current position without an initial load.
- **Interrupted snapshots.** An owned, inactive slot left by a snapshot that was
  interrupted is kept, and the snapshot runs again (keeping the tables every sink
  received whole) with its stream from the sinks' position (see [Resume after interruption](#resume-after-interruption));
  when no sink holds a position yet, the slot is re-anchored (dropped and
  recreated for a fresh consistent point).
- **Safe re-snapshotting.** To take a fresh, correctly-anchored snapshot, stop the
  pipeline and apply the [`resnapshot` recovery operation](../recovery.md#resnapshot),
  then resume. Checkpoints are kept; a slot this source
  owns is re-anchored, and a lost one is recreated only under the operation's
  explicit authorization. A completed, safely-anchored snapshot resets
  `deltaforge_snapshot_unsafe_anchor` to `0`.

## Type Handling

DeltaForge preserves PostgreSQL's native type semantics:

| PostgreSQL Type | JSON Representation |
|-----------------|---------------------|
| `boolean` | `true` / `false` |
| `integer`, `bigint` | JSON number |
| `real`, `double precision` | JSON number |
| `numeric` | JSON string (preserves precision) |
| `text`, `varchar` | JSON string |
| `json`, `jsonb` | Parsed JSON object/array |
| `bytea` | `{"_base64": "..."}` |
| `uuid` | JSON string |
| `timestamp`, `date`, `time` | ISO 8601 string |
| Arrays (`int[]`, `text[]`, etc.) | JSON array |
| TOAST unchanged | filled from the old row under `REPLICA IDENTITY FULL`; otherwise left out of `after` and listed in `unchanged_columns` (see [Unchanged TOAST values](#unchanged-toast-values)) |

## Event Format

Each captured row change produces an event with:

- `op`: `insert`, `update`, `delete`, or `truncate`
- `before`: Previous row state (updates and deletes, requires appropriate replica identity)
- `after`: New row state (inserts and updates)
- `table`: Fully qualified table name (`schema.table`)
- `tx_id`: PostgreSQL transaction ID (xid)
- `checkpoint`: LSN position for resume
- `schema_version`: Schema fingerprint
- `schema_sequence`: Monotonic sequence for schema correlation

## WAL Management

Logical replication slots prevent WAL segments from being recycled until the consumer confirms receipt. To avoid disk space issues:

1. **Monitor slot lag**: Check `pg_replication_slots.restart_lsn` vs `pg_current_wal_lsn()`
2. **Set retention limits**: Configure `max_slot_wal_keep_size` (PostgreSQL 13+)
3. **Handle stale slots**: Drop unused slots with `pg_drop_replication_slot('slot_name')`

```sql
-- Check slot status and lag
SELECT slot_name, 
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) as lag
FROM pg_replication_slots;
```

### Idle captured tables

The slot releases WAL up to the position the source has durably checkpointed. A checkpoint normally follows a captured transaction, and since PostgreSQL 15 a transaction that touches no captured table sends the source nothing. Without more, a source whose tables are quiet while other tables, or other databases on the same server, keep writing would hold all of that WAL.

While the captured tables are idle, the source therefore turns the server's keepalive position into a checkpoint at most once per `idle_checkpoint_secs` (default 10). It does so only between transactions, with nothing received and still undelivered: every transaction committed before that position has already been sent. The checkpoint is delivered behind everything before it and saved like a commit, so the slot advances only past what is durable, and a restart resumes from the same position. A captured transaction still open at that point is sent again in full when it commits.

- Each idle checkpoint is one checkpoint-store write and an empty batch to every sink (a sink that records batches, such as S3, records an empty one).
- `deltaforge_pg_idle_checkpoints_total` counts them.
- With `idle_checkpoint_secs: 0`, the slot advances only with captured traffic.

## Troubleshooting

### Connection Issues

If you see authentication errors:
```sql
-- Verify user has replication privilege
SELECT rolname, rolreplication FROM pg_roles WHERE rolname = 'deltaforge';

-- Check pg_hba.conf allows replication connections
-- Ensure the line type includes "replication" database
```

### Missing Before-Images

If UPDATE/DELETE events have incomplete `before` data:
```sql
-- Check current replica identity
SELECT relname, relreplident 
FROM pg_class 
WHERE relname = 'your_table';
-- d = default, n = nothing, f = full, i = index

-- Set to FULL for complete before-images
ALTER TABLE your_table REPLICA IDENTITY FULL;
```

### Slot/Publication Not Found

```sql
-- List existing publications
SELECT * FROM pg_publication;

-- List existing slots
SELECT * FROM pg_replication_slots;

-- Create if missing
CREATE PUBLICATION my_pub FOR TABLE public.orders;
SELECT pg_create_logical_replication_slot('my_slot', 'pgoutput');
```

### WAL Disk Usage Growing

```sql
-- Check slot lag
SELECT slot_name, 
       active,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) as lag
FROM pg_replication_slots;

-- If slot is inactive and not needed, drop it
SELECT pg_drop_replication_slot('unused_slot');
```

### Logical Replication Not Enabled

```sql
-- Check wal_level
SHOW wal_level;  -- Should be 'logical'

-- If not, update postgresql.conf and restart PostgreSQL
-- wal_level = logical
```