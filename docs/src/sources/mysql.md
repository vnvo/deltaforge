<p align="center">
  <img src="https://cdn.jsdelivr.net/gh/devicons/devicon/icons/mysql/mysql-original.svg" alt="MySQL" width="80" height="80">
</p>

# MySQL source

DeltaForge tails the MySQL binlog to capture row-level changes with automatic checkpointing and schema tracking.

## Prerequisites

### MySQL Server Version

**MySQL 8.0.19 or later is required**; only MySQL 8.4 is validated (see [Deployment support](../deployment-support.md)). The source reads table definitions with `VALUES ROW` derived tables, added in 8.0.19, so it refuses an older server, and MariaDB, with an `Incompatible` error naming the reported version. The version is the first thing a run reads (before any MySQL-only query) and the first preflight check; it is checked again with `log_replica_updates` below each time a binlog stream opens.

### MySQL Server Configuration

Ensure your MySQL server has binary logging enabled with row-based format:

```sql
-- Required server settings (my.cnf or SET GLOBAL)
log_bin = ON
binlog_format = ROW
gtid_mode = ON                    -- required
enforce_gtid_consistency = ON     -- required with gtid_mode = ON
log_replica_updates = ON          -- required (the default); see below
binlog_row_image = FULL  -- Recommended: complete update and delete images
binlog_row_metadata = FULL  -- Recommended: decodes rows across unobserved schema changes
```

**`log_replica_updates = ON` is required on every source, primary or replica** (`log_slave_updates` before MySQL 8.0.26; the default since 8.0). With it OFF, transactions the server applies through replication - from a channel configured now or at any later time - change its tables and advance its executed GTID set without reaching the binlog DeltaForge reads, so changes would be missed and a schema change could go unseen. DeltaForge refuses such a server before it writes anything durable, reads any table or runs a snapshot, and checks again each time a binlog stream opens (startup, every reconnect, credential rotation) before reading from it, and before a failover candidate is reconciled. The setting is read-only: changing it requires a server restart, which ends the stream, so the reconnect afterwards is checked. Changing it on a running server is otherwise not possible and not supported. The check fails closed when the setting cannot be read.

**`gtid_mode = ON` is required on every source.** DeltaForge captures table definitions without taking any lock on the server, and proves which transactions such a read could see from the server's executed GTID set (see [Schema Tracking](#schema-tracking)); a server without GTIDs has no such record. DeltaForge refuses a server whose `gtid_mode` is not `ON` before it writes anything durable or reads any table, and checks again each time a binlog stream opens. To enable it on a running server, follow MySQL's online procedure (`gtid_mode` steps through `OFF_PERMISSIVE` and `ON_PERMISSIVE` on every server of the topology, with `enforce_gtid_consistency = ON`). `enforce_gtid_consistency` refuses a transaction that mixes transactional and non-transactional (for example MyISAM) tables, so applications that do so must change first.

**Partial row images.** With `binlog_row_image = MINIMAL` or `NOBLOB` (global or per session), MySQL logs only some columns of an update or a delete. DeltaForge emits the columns MySQL logged: a before image leaves out the others (under `MINIMAL` it holds only the key), and an after image leaves them out and lists them in `unchanged_columns`, as for an unchanged PostgreSQL TOAST value. A column that is not logged is never written as `null`. Avro and Parquet sinks need complete rows, so they refuse such an update or delete (`sink_conversion_failed`). Inserts are always complete. DeltaForge logs a warning at startup when the global setting is not `FULL`. For `binlog_row_metadata`, see [Schema Tracking](#schema-tracking).

**Partial JSON updates.** With `binlog_row_value_options = PARTIAL_JSON`, MySQL logs a JSON column that `JSON_SET`, `JSON_REPLACE` or `JSON_REMOVE` changed as a list of changes to its old value. DeltaForge applies the changes to the old value from the before image and emits the complete new document, with the same text as a full image. This needs the old value in the before image (`binlog_row_image = FULL`, or `NOBLOB` when MySQL logs the JSON column): when the before image does not hold it (`MINIMAL`), the source stops at that row (`source_decode_failed`) and emits nothing for it.

**Initial-snapshot requirements.** When a snapshot runs (`snapshot.mode` = `initial` or `always`), DeltaForge fails closed at preflight unless: `binlog_format = ROW`, and every snapshotted table uses the **InnoDB** storage engine (see [Snapshot](#snapshot-initial-load)). No `RELOAD` privilege is needed. These are checked only when a snapshot actually runs; a CDC-only pipeline (`snapshot.mode = never`) is never rejected for them.

### User Privileges

Create a dedicated replication user with the required grants:

```sql
-- Create the user with the server's default authentication plugin
-- (caching_sha2_password on MySQL 8.x)
CREATE USER 'deltaforge'@'%' IDENTIFIED BY 'your_password';

-- Replication privileges (required)
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'deltaforge'@'%';

-- The capture boundary of a first start without a checkpoint and without a
-- snapshot: the binlog position and GTID set, read together
GRANT BACKUP_ADMIN ON *.* TO 'deltaforge'@'%';
GRANT SELECT ON performance_schema.log_status TO 'deltaforge'@'%';

-- Schema introspection (required for table discovery)
GRANT SELECT, SHOW VIEW ON your_database.* TO 'deltaforge'@'%';

FLUSH PRIVILEGES;
```

For capturing all databases, grant `SELECT` on `*.*` instead. No `RELOAD` is needed: neither the snapshot nor the change stream takes a lock on the server.

## Configuration

Set `spec.source.type` to `mysql` and provide a config object:

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `id` | string | Yes | Unique identifier used for checkpoints, server_id derivation, and metrics |
| `dsn` | string | Yes | MySQL connection string with replication privileges |
| `tables` | array | Yes | Table patterns to capture. The key is required, but an empty list `[]` captures all user tables. |
| `proofs` | object | No | Bounds of the schema proofs: see [Schema proof bounds](#schema-proof-bounds). |
| `decode_workers` | integer | No | Threads that decode row images off the source task. Absent: the available cores (the container's CPU quota counts) minus two, at most four. `0` decodes on the source task. At most 64. Events leave the source in binlog order whatever the value. |
| `selection_cache_bytes` | integer | No | Byte bound of the source's selection cache: the validated timelines and selected schemas of its active tables. Absent: a quarter of the process's memory limit (its cgroup's), 256 MiB to 8 GiB, or 1 GiB without a limit; the bound in force is logged at start and exported as `deltaforge_mysql_selection_cache_limit_bytes`. 16 MiB to 10 GiB (about 1M active tables of distinct definitions at about 9.5 KB each; tables sharing a definition take about 2.7 KB). Size it to the active tables: when they do not fit, the cache evicts, every miss reloads a table from the state store on the source's path, and the source logs a warning (at most every 5 minutes). See [Capacity envelope](../capacity-envelope.md). |

### TLS

Every connection the source opens (the replication session, catalog,
snapshot and control connections, health checks) uses TLS as the DSN's
settings say, and **`VERIFY_IDENTITY` is the default**: without settings, the
server must present a certificate trusted by the public (Mozilla) roots and
valid for the DSN's host.

| `ssl-mode` | Encrypted | Server certificate |
|---|---|---|
| `VERIFY_IDENTITY` (default) | yes | chain and host name verified |
| `REQUIRED` | yes | not verified |
| `DISABLED` | no | none |

- `ssl-ca`: a PEM file of the CAs to trust. Without it, DeltaForge trusts the public CAs, the system CA store and the `--tls-ca-file` file ([TLS](../configuration.md#tls)).
- `ssl-cert` and `ssl-key`: a client certificate and its key (PEM), for
  accounts created `REQUIRE X509` (or `SUBJECT`/`ISSUER`). The key must be an
  RSA key (PKCS#1 or PKCS#8). Both or neither.
- `PREFERRED` is refused: it falls back to plaintext without an error.
  `VERIFY_CA` is not supported yet (the MySQL driver would check the host
  name anyway): use `VERIFY_IDENTITY` with a certificate valid for the host,
  or `REQUIRED`. The driver's own parameters (`require_ssl`, `verify_ca`,
  `verify_identity`, `built_in_roots`) are refused.
- A host given as an IP address is verified against the certificate's IP
  addresses.
- Certificate files are read when a connection is made, so a replaced file
  is used by the next connection.
- A TLS failure (untrusted or expired certificate, wrong host name, a server
  without TLS) stops the source with the reason; it is a configuration
  problem and is not retried. The replication session authenticates only
  after the TLS handshake, so credentials never cross the network in clear.

```yaml
# A private CA, with a client certificate
dsn: "mysql://deltaforge:pw@db.internal:3306/?ssl-ca=/etc/deltaforge/tls/ca.pem&ssl-cert=/etc/deltaforge/tls/df.pem&ssl-key=/etc/deltaforge/tls/df.key"

# A local development server without TLS
dsn: "mysql://deltaforge:pw@localhost:3306/?ssl-mode=DISABLED"
```

### Table Patterns

The `tables` field takes table patterns; the initial snapshot and CDC select exactly the same tables:

```yaml
tables:
  - shop.orders          # exact match: database "shop", table "orders"
  - shop.order_%         # prefix: tables starting with "order_" in "shop" (same as shop.order_*)
  - analytics.*          # wildcard: all tables in "analytics" database
  - %.audit_log          # cross-database: "audit_log" table in any database
  # use an empty list [] to capture all user tables (excludes system schemas)
```

A wildcard (`*` or `%`) only counts as the last character of a part (a prefix match); `_` and any other character are literal. A pattern without a qualifier matches that table name in every database/schema. The initial snapshot copies exactly the tables these patterns capture during CDC.

System schemas (`mysql`, `information_schema`, `performance_schema`, `sys`) are always excluded.

### Example

```yaml
source:
  type: mysql
  config:
    id: orders-mysql
    dsn: ${MYSQL_DSN}
    tables:
      - shop.orders
      - shop.order_items
```

### Schema proof bounds

`proofs` bounds the work that proves the schema version of a table's first
rows (see [Rows are decoded with the definition in effect when they were
written](#rows-are-decoded-with-the-definition-in-effect-when-they-were-written)).
Every field is optional. A value outside its range is refused when the
configuration is loaded:

| Field | Default | Range | Description |
|-------|---------|-------|-------------|
| `activation_window_ms` | `50` | 1 to 1,000 | How long after its first event was received an activation window reads ahead to batch the first rows of newly active tables. The window holds the stream's dispatch meanwhile. |
| `activation_window_events` | `10000` | 1 to 100,000 | At most this many events buffered by a window. |
| `activation_window_bytes` | `16777216` | 65,536 to 268,435,456 | At most this many bytes of events buffered by a window. |
| `capture_wait_secs` | `30` | 1 to 300 | How long a schema capture may wait in all, on each of its attempts: for a capture slot, a control connection and, after its reads, for transactions still committing to be executed. Captures take no lock on the server. The earlier name `capture_lock_wait_secs` is still accepted. |
| `max_seek_ms` | `10000` | 100 to 600,000 | A proof scan with no known start offset fails closed when the server sends no transaction within this bound. |
| `control_connections` | `4` | 2 to 16 | The source's control-plane pool: at most this many SQL connections at once for schema captures, catalog reads, position queries and health checks. |
| `activation_capture_concurrency` | `2` | 1 to 4, below `control_connections` | At most this many activation windows collected ahead of the one being decided, each captured on its own connection. Absent with `control_connections` of 2, it is 1. Held events are bounded by `activation_window_events` and `activation_window_bytes` for each of them. |

```yaml
source:
  type: mysql
  config:
    id: orders-mysql
    dsn: ${MYSQL_DSN}
    tables: ["shop.*"]
    proofs:
      activation_window_ms: 50
      max_seek_ms: 10000
```

### Activation histories

A table's schema version at its rows is chosen from its activation
timeline: the records of its own stream and the barriers that apply to it
(its lineage's and its database's), kept in the state store.

- **Cached and bounded:** a source caches its tables' timelines, the
  schemas it selected for their rows and the versions it read ahead
  within 256 MiB of estimated memory, with no fixed number of tables: as
  many as fit. The estimate counts what they hold in memory (records,
  barrier streams once each, schemas with their decoders, versions' JSON,
  keys and the maps' buckets) and covers the memory they allocate (not
  pages the allocator keeps after they are freed). A table with a
  12-column schema, its selection and its version takes about 27 KB; a
  narrow table a few KB. Admission evicts the least recently used entries
  first; an evicted table is read again exactly from the store.
- **Read in batches:** a table the cache does not hold is read with the
  other uncached tables the stream is about to reach (the events an
  activation window read ahead or holds, or a short read-ahead within the
  window's bounds), at most 256 tables per statement and as many as half
  the cache holds at the tables' average size, each barrier stream once.
  A load reads and admits one statement's tables before it reads the
  next, admits at most half the cache (its first table may take all of
  it), and never evicts what it admitted. A table that does not fit is
  still served, and read again when it is next needed. Known tables
  returning after eviction cost a few store calls per batch, not per
  table.
- **Barriers:** a barrier invalidates only the cached timelines and
  selections of the tables it applies to: a database barrier, that
  database's; a lineage barrier, every table's.
- **The per-timeline limit:** a timeline is never loaded whole beyond
  100,000 records or 64 MiB (stored bytes), its barrier streams included.
  A table over the limit stops the source with a `mysql_timeline_too_large`
  incident before any of its rows is dispatched; the checkpoint stays
  before them. It needs an operator: the timeline does not shrink by
  itself. Before upgrading, this read-only query on the state store
  (PostgreSQL or SQLite) lists the activation and barrier streams that are
  large, as records and approximate bytes:

  ```sql
  SELECT ns, key, COUNT(*) AS records,
         SUM(LENGTH(val) + COALESCE(LENGTH(capture_id), 0)
             + COALESCE(LENGTH(content_hash), 0) + 32) AS bytes
  FROM df_log
  WHERE ns IN ('schemas.v1.activation', 'schemas.v1.activation.barrier')
  GROUP BY ns, key
  HAVING COUNT(*) > 10000 OR SUM(LENGTH(val)) > 8388608
  ORDER BY bytes DESC;
  ```

  A table's timeline is its activation stream (`key` is the table's key)
  plus its lineage's and its database's barrier streams (keys that prefix
  it).

### Control-plane connections

Every SQL connection a MySQL source opens besides its binlog stream and its
snapshot copy (schema captures, catalog reads, position and identity
queries, health checks) comes from the source's pool of
`proofs.control_connections`, within one budget for the whole process,
`--max-mysql-control-connections` (default `32`, of which `4` are reserved
for cancelling captures):

- A connection holds its permits from before it opens until it has closed.
- A returned connection is kept as the source's one idle connection for at
  most 10 s; any other closes. When the process budget is full, every idle
  connection closes at once to make room.
- Waits are first come, first served. A capture waits at most its
  `capture_wait_secs`; a position query or a health check at most 5 s,
  one health check at a time per source; a catalog read at most 30 s.
- An activation window's, a failover drift check's or a DDL's forward
  proof capture that gets no connection within its wait stops the source
  with a `mysql_control_plane_saturated` incident and is retried by the
  restart: without it, rows could not be decoded, drift decided, or the
  rows after the DDL proven. A forward proof stops before its DDL is
  emitted or checkpointed; the restart replays the DDL and proves it.
- A snapshot baseline that gets no connection keeps its existing safe
  deferral, as for any failed capture: it only proves early what the
  table's lazy proof proves at its next rows, so the table is proven there
  before any of those rows is delivered. Each deferral is logged and
  counted in `deltaforge_mysql_control_saturation_deferrals_total{kind}`
  (`kind="baseline"`); it never raises an incident.
- Cancelling a capture never waits for a pool: it draws on the reserve.
- After a credential rotation or a failover, connections opened before it
  are never reused: the idle one closes at once, the others when returned.

`deltaforge_mysql_connections{source, kind}` reports a source's open
connections by kind (`replication`, `control`, `cancellation`,
`snapshot_copy`). `deltaforge_mysql_control_permit_wait_seconds{class}`,
`deltaforge_mysql_control_permit_timeouts_total{class, scope}` and
`deltaforge_mysql_control_idle_evictions_total` report the waits.

### A DDL's forward proof

When the stream reads a DDL on a tracked table, the source proves the
table's new shape (a capture of it and a scan of the binlog since the DDL)
before the DDL event is emitted. A proof that fails for a transient reason
is retried in place, with the stream paused at the DDL:

- **Retried:** a capture that ran out of its budget (busy capture slots,
  or transactions still committing on the server after its reads), a
  server lock wait timeout or deadlock, and connection failures (refused,
  reset, timed out, closed, server shutting down).
- **Bounds:** at most 4 attempts within 120 s from the first, with 1, 4 and
  16 s between them. A capture starts only with at least 1 s left, and
  waits at most 30 s or the time left. Each attempt captures
  and scans afresh; a table proven in one attempt is committed then and not
  captured again.
- **Exhausted:** the source stops before the DDL is emitted or
  checkpointed, with a `mysql_forward_proof_unavailable` incident. A
  restart replays the DDL and proves it again; tables proven earlier are
  recognized by their recorded binding. While the proof retries, the same
  incident is open as `auto_retry`; it is resolved when the proof
  succeeds.
- **Not retried:** an authentication or authorization failure stops the
  source the same way at once (operator action). A connection to another
  server stops it as a lineage error, and a saturated control plane as
  `mysql_control_plane_saturated`, as before. A refusal on the evidence (a
  DDL on the table in the scanned interval, a purged binlog, a scan bound)
  leaves the DDL pending as before; the table's next rows are then proven
  by its lazy proof, which can still succeed.
- **Deadline:** no capture, scan, store batch or repair of the proof starts
  after its deadline. Store work already in progress is not cut: planning
  reads, a repair, a batch (including the resolution of an unacknowledged
  commit), and binding or freshness reads, so the proof can end after the
  deadline by as long as those take. A capture or scan cut at the deadline
  is ended on the server. A stop during the last batch keeps what it
  committed and still stops the source before the DDL.

`deltaforge_mysql_forward_proof_retries_total{class}` counts retried
failures (`capture_wait`, `lock_wait_timeout`, `deadlock`, `transport`,
`read`, `not_reached`, `deadline`), and
`deltaforge_mysql_forward_proof_outcomes_total{outcome}` the ends of proofs
that retried (`recovered`, `ended_deferred`, `exhausted`, `cancelled`,
`ended_by_terminal`).

## Resume Behavior

DeltaForge automatically checkpoints progress and resumes from the last position on restart. The resume strategy follows this priority:

1. **GTID**: Preferred if the MySQL server has GTID enabled. Provides the most reliable resume across binlog rotations and failovers.
2. **File:position**: Used when GTID is not available. Resumes from the exact binlog file and byte offset.
3. **Capture boundary**: On first run with no checkpoint and no snapshot, the source reads the binlog position and executed GTID set together in one `performance_schema.log_status` query (MySQL documents them as consistent with each other) and persists it before the stream opens. The pipeline reports `running` only after that, with the position as `capture_start`: changes committed after it are captured, earlier ones are not (no historical replay). Every retry and restart resumes from it, never from a newer tail. Reading it needs `BACKUP_ADMIN` and `SELECT` on `performance_schema.log_status` (both, only for this first start; a start with a checkpoint or a snapshot does not read it); without them the start fails closed with a permission error naming both grants, with no fallback:

```sql
GRANT BACKUP_ADMIN ON *.* TO 'deltaforge'@'%';
GRANT SELECT ON performance_schema.log_status TO 'deltaforge'@'%';
```

`performance_schema.log_status` exists from MySQL 8.0.14. The requirement is validated on MySQL 8.4 only; other versions and managed services (where `BACKUP_ADMIN` may not be grantable) are not yet qualified.

Checkpoints are stored using the `id` field as the key.

### GTID sets are exact

A GTID checkpoint holds exactly the transactions DeltaForge has seen or resumed past, gaps included. Gaps in a server's executed set are normal:

- **Group Replication and InnoDB Cluster** members assign GTIDs of the group's UUID from their own blocks (`group_replication_gtid_assignment_block_size`, 1,000,000 by default). A group whose members both write has an executed set such as `group:1-3:1000001`, and the gap fills as the first member commits more.
- **An explicitly assigned GTID** (`SET gtid_next`) leaves the numbers below it free for later transactions.

A checkpoint that claimed such a gap would make the server skip the transactions that fill it on resume. Earlier versions stored `group:1-3:1000001` as `group:1-1000001`; on a group, every row the first member committed after a restart was then lost. Such checkpoints are refused (see [MySQL GTID state from earlier versions](../checkpoints.md#mysql-gtid-state-from-earlier-versions)).

## Snapshot (Initial Load)

Two strategies ([Initial Snapshots](../snapshots.md#strategies)): `online`
(the default) reads each table in chunks while the binlog streams;
`point_in_time` reads every table in consistent snapshots opened at one
anchor before the binlog streams.

### Online (default)

The anchor is the server's executed GTID set, read without any lock, and the
binlog stream starts there at once. Up to `max_parallel_tables` tables are
read at once, each on its own reader connection, in primary-key order,
`chunk_size` rows per chunk. For each chunk the reader reads the executed set
`L`, then the rows after the last key in a short `START TRANSACTION WITH
CONSISTENT SNAPSHOT, READ ONLY`, then the chunk's end `H`: the GTIDs owned
and executed after the read (waiting, without a lock, for owned ones to be
executed). A reader beyond the first starts only while a connection of the
source's share (`max_snapshot_connections`) is free. No lock, no write and
no DDL is run on the source.

The source holds a chunk until the stream has passed `H` at a transaction
boundary, then emits its rows as `Op::Read` events, without every row whose
key a transaction outside `L` changed (that transaction's own events carry
the newer state; with full row images its last event carries the whole row).
Changes the chunk already shows are delivered before its rows; later ones
after them. So a consumer applying events in order never sees a row go back
to an older state. A chunk whose table was changed by a statement without row
events (DDL, `TRUNCATE`) outside `L`, or that saw more changed keys than
`max_window_keys`, is read again; so is a chunk whose table's columns changed
around its read.

Every checkpoint carries the snapshot's progress (the table and the last key
emitted), so a restart resumes at the last emitted chunk. Keys are compared
by their exact values, decoded as the binlog's are (a `FLOAT` or `DOUBLE`
key by its stored bits, `-0` equal to `0`), and the cursor is bound back as
binary parameters. A composite key is read with `a > ? OR (a = ? AND b > ?)`,
which every supported version reads as a key range. A key column holding a
NULL (possible only with `identity_columns`) needs `strategy:
point_in_time`.

**Requirements (checked when an online generation starts or resumes, fail
closed with a `snapshot_requirement_unmet` incident naming the setting):**
`gtid_mode = ON` (required on every source anyway) and `binlog_row_image =
FULL`. Choose `strategy: point_in_time` where the row image cannot be FULL.

### Point in time

DeltaForge takes the snapshot's anchor **without any lock on the server**:

1. It reads the server status (D0), re-reads the planned tables and their
   definitions from the catalog, and reads the status again (E0). E0 is the
   anchor: the stream continues from its GTID set.
2. It opens a bounded pool of `REPEATABLE READ` `START TRANSACTION WITH
   CONSISTENT SNAPSHOT` workers at once (bounded by `max_parallel_tables`).
   Every worker's view holds every transaction in E0: a GTID enters the
   executed set only after the transaction is committed.
3. One scan of the binlog over (D0, E0] proves that no statement changed the
   tables the plan depends on while the catalog was read: a table the
   patterns match created, dropped, renamed or altered, a statement on a
   database they can match, or one no table can be attributed to. If one
   did, the workers are closed and the anchor is taken again; after at least
   three attempts and 30 s it stops with a `mysql_snapshot_anchor_refused`
   incident, before any row.

Workers then read in parallel, each reading its tables under its single
snapshot and committing once.

**A bounded overlap, never a loss.** A transaction committed after E0, while
the workers open (milliseconds), may already be in a worker's view: its rows
are then in the snapshot and its changes in the stream again, at later
positions. Current-state sinks converge by source position; append-only sinks
receive those changes twice. A transaction no view holds is after E0 and is
streamed. This is the same at-least-once overlap as the PostgreSQL anchor.

A DDL of a planned table after the anchor makes its worker's read fail
(`Table definition has changed`, or the table is gone); the generation is
lost and runs again at the next start, reading the changed table again. No row
of the changed table is published.

**After an interrupted snapshot, or with `snapshot.mode: always`,** the sinks
already hold a position (with either strategy; an online snapshot's chunks are
then read once the stream has passed them). The workers still open at E0, but the anchor recorded
for the generation, where its stream continues, is the lowest position the sinks
hold (for a sink inside the interrupted snapshot, that snapshot's anchor). Every
transaction after it is streamed after the copy, so a row the sinks hold that the
source deleted since is deleted at them too; changes between that position and
E0 arrive in the copy and again in the stream. The server must still have them:
the position's binlog file present and `gtid_purged` within its GTID set, on the
same server. Otherwise the generation is blocked before any row
(`snapshot_anchor_unavailable`, class `sinks_position_purged`; see
[Restarts](../snapshots.md#restarts)).

Opening the workers is bounded by `snapshot.anchor_timeout_secs` (default
10 s; `lock_timeout_secs` is the earlier name, still accepted).

**Requirements (fail closed at preflight when a snapshot runs):** `gtid_mode =
ON`, `binlog_format = ROW`, and all snapshotted tables **InnoDB**. No `RELOAD`
privilege: the snapshot runs on managed MySQL (RDS, Aurora and similar) as
on any server.

**Long copies hold back purge.** A worker keeps its read view for its whole
bucket of tables, so InnoDB keeps the old row versions every other write
creates meanwhile. Measured on MySQL 8.4 copying a 20,000,000-row table
(298 s) while another table took about 20,000 row updates per second: the
history list grew from about 370 to 27,743, and an index scan of the updated
table went from 14 ms to 146 ms (p50) until the copy ended; it recovered
within two minutes. Snapshot large tables when the server can afford it.

### Additional privileges
```sql
-- Required for snapshot: SELECT (introspection and reads).
GRANT SELECT ON your_database.* TO 'deltaforge'@'%';
```

### Configuration
```yaml
source:
  type: mysql
  config:
    id: orders-mysql
    dsn: ${MYSQL_DSN}
    tables:
      - shop.orders
    snapshot:
      mode: initial           # initial | always | never (default: never)
      strategy: online        # online | point_in_time
      max_parallel_tables: 8  # tables snapshotted concurrently
      chunk_size: 10000       # rows per chunk
      anchor_timeout_secs: 10 # point_in_time: bound on opening the workers' snapshots
```

| Field | Default | Description |
|-------|---------|-------------|
| `mode` | `never` | `initial`: run once if no checkpoint exists; `always`: re-snapshot on every restart; `never`: skip |
| `strategy` | `online` | How the snapshot meets the change stream: `online` (chunks read while the binlog streams, resumable) or `point_in_time` (one anchor the stream continues from) |
| `max_parallel_tables` | `8` | Tables snapshotted concurrently (`point_in_time`: also the worker connections opened at the anchor) |
| `anchor_timeout_secs` | `10` | `point_in_time`: upper bound on opening the workers' consistent snapshots at the anchor; the snapshot fails closed if exceeded. `lock_timeout_secs` is the earlier name, still accepted |
| `chunk_size` | `10000` | Rows per chunk (`online`: every table, in key order; `point_in_time`: range chunks of integer single-column PK tables, a full scan of others) |
| `max_window_keys` | `100000` | `online`: the most changed keys recorded while one chunk waits for the stream; past it the chunk is read again |
| `discovery_page_size` | `1000` | Tables read per catalog query during discovery; also the most plan entries held in memory |
| `max_snapshot_connections` | `max_parallel_tables x max_parallel_chunks + 2` | This source's share of the process-wide snapshot connection cap (`--max-snapshot-connections`, default 64) |
| `max_anchor_age_secs` | `86400` | How long a generation may hold its anchor; blocks at the limit |
| `max_plan_bytes` / `max_plan_items` | 256 MiB / `1000000` | Bounds of the durable plan; blocks before sealing at either limit |
| `signal_table` | `public.deltaforge_signal` | `database.table` whose inserted rows ask for a table job (never delivered); see [On-demand table snapshots](#on-demand-table-snapshots) |

### Snapshot events

Snapshot rows are emitted as `Op::Read` events (Debezium `op: "r"`), distinguishable
from live CDC `Op::Create` events. The binlog position captured at snapshot time becomes
the CDC resume point, so no rows are missed. Tables copied again after a
restart deliver their rows again (at-least-once).

### Resume after interruption

**Online:** a restart resumes the same generation where its sinks stand (the
stream at the lowest sink's position, each table at its last emitted chunk);
rows and changes after that position are delivered again (at-least-once).

**Point in time:** an interrupted snapshot runs again on the next restart, as a
new [snapshot generation](../snapshots.md#generations) in new read views: it
keeps the tables every sink received whole and copies the rest, and a table is
never resumed mid-copy ([Restarts](../snapshots.md#restarts)). Losing any
worker's consistent-snapshot connection loses the generation's read view and
replaces it the same way.

A snapshot counts as complete only once its terminal barrier is committed by the
sinks the commit policy requires; a restart after that completes it without
copying. Completion, lagging sinks, bounds and blocking are described in
[Initial Snapshots](../snapshots.md).

### On-demand table snapshots

A table job copies some captured tables again while the source streams ([Initial Snapshots](../snapshots.md#on-demand-table-snapshots)), read like an online snapshot (it needs `gtid_mode = ON` and `binlog_row_image = FULL`). Besides the REST API, a job is asked for by a row inserted into the **signal table** (`snapshot.signal_table`, as `database.table`). DeltaForge never creates it and never writes to it: create it on the source, grant the source's user `SELECT` on it, and set `signal_table`. Its rows are acted on once (by `id`) and never delivered to sinks, even when the source's patterns match it. `kind` is `snapshot` (`data`: `{"tables": ["database.table", ...]}`) or `cancel_snapshot` (`data`: `{"request": "<id>"}`).

```sql
CREATE TABLE ops.deltaforge_signal (id VARCHAR(64) PRIMARY KEY, kind VARCHAR(32) NOT NULL, data JSON);
INSERT INTO ops.deltaforge_signal VALUES
  ('rebuild-1', 'snapshot', '{"tables": ["shop.orders"]}');
```

A malformed signal is logged and ignored. A table the source does not capture fails the job (`failed`, with the reason).

### Binlog retention safety

DeltaForge validates binlog retention before starting a snapshot and monitors
it throughout. This prevents the silent failure mode where a long snapshot
completes successfully but CDC startup then fails because the captured binlog
position was purged.

**Preflight checks (before any rows are read):**
- Fails hard if `log_bin=0` or `binlog_format != ROW`
- Estimates snapshot duration from table sizes and `max_parallel_tables`
- Warns at ≥50% of `binlog_expire_logs_seconds` usage; HIGH RISK at ≥80%

**During snapshot:**
- Background task polls `SHOW BINARY LOGS` every 30s
- Cancels the snapshot immediately if the captured file is purged

**After all tables complete:**
- Synchronous final check before the generation records its rows as produced:
  a snapshot whose anchor binlog file was purged never completes, and blocks
  with `snapshot_anchor_unavailable` (see
  [Bounds and blocking](../snapshots.md#bounds-and-blocking))

If you see retention risk warnings, the recommended actions are:
1. Increase `binlog_expire_logs_seconds` to cover the estimated snapshot duration
2. Use a read replica as the snapshot source to avoid load on the primary

## Server ID Handling

MySQL replication requires each replica to have a unique `server_id`. DeltaForge derives this automatically from the source `id` using a CRC32 hash:

```
server_id = 1 + (CRC32(id) % 4,000,000,000)
```

When running multiple DeltaForge instances against the same MySQL server, ensure each has a unique `id` to avoid server_id conflicts.

## Schema Tracking

DeltaForge has a built-in schema registry to track table schemas, per source. For MySQL source:

- Schemas are loaded when a table is first used, not at startup: startup work does not grow with the number of matched tables (only an initial snapshot reads the tables it copies)
- Each schema is fingerprinted using SHA-256 for change detection
- Events carry `schema_version` (the fingerprint of the version the row was decoded with) and `schema_sequence` (that version's registry sequence)
- Schema-to-checkpoint correlation enables reliable replay

A DDL forgets the cached shapes of the tables it affects; their new versions are registered only by a positional proof (below), never reloaded from the live catalog. See [Schema Registry: DDL Handling](../schemaregistry.md#ddl-handling).

### DDL events

Each DDL statement emits one event (`source.table = "_ddl"`, operation `r`). Its payload (format 2) identifies what the statement acts on:

```json
{
  "ddl_format": 2,
  "scope": "tables",
  "objects": [
    {"kind": "table", "database": "shop", "name": "orders"},
    {"kind": "table", "database": "archive", "name": "orders"}
  ],
  "database": null,
  "session_database": "shop",
  "sql": "RENAME TABLE shop.orders TO archive.orders"
}
```

- **`scope`:** what the statement does to base-table shapes:
  - `tables`: it may change the listed tables;
  - `same_shape`: TRUNCATE;
  - `database`: a database barrier;
  - `lineage`: unattributable;
  - `none`: no base table changes (views, account statements).
- **`objects`:** `{kind, database, name}` for each table, view or barrier database, in statement order. A rename lists source then target. The list is empty when the statement cannot be attributed. Under `lower_case_table_names = 2` table statements are applied as lineage barriers but keep their objects.
- **`database` and `source.db`:** name the one database every object belongs to. A cross-database statement or one without objects has `database: null` and `source.db: ""`.
- **`session_database`:** the connection's active database when the statement ran (`null` when none). It is context only, never the attribution.
- **Account statements** (`CREATE USER`, `ALTER USER`, `SET PASSWORD`) are `scope: none` with no objects. Their SQL is never emitted (`operation`, `redacted: true` instead).
- **No DDL event, as before:** plain `GRANT` and `REVOKE`.


### Rows are decoded with the definition in effect when they were written

Binlog row events carry values by column position, not by name. DeltaForge decodes each rows event with the schema version proven for its position in the binlog, never simply with the table's current definition, so replaying retained binlog across a DDL (after a restart from an older checkpoint, or while catching up) puts every value under the right column. A version is proven by:

- the table's definition captured when its first rows without other proof arrive, and proven unchanged between those rows and the capture (no DDL of the table and no unattributable statement in between);
- a DDL's resulting definition, captured right after the source reads the DDL and proven unchanged since;
- with `binlog_row_metadata = FULL` and neither of the above: the single recorded definition that exactly matches the row's binlog metadata (column names, types, signedness, charsets, primary key), recorded durably before the row is emitted.

Capturing a definition never requires the server to be idle, and takes no lock on it: it never holds back a DDL, the writes queued behind a DDL, or any other session, and never opens the table. The source reads the binlog position and executed GTID set first, then, in one read-only `REPEATABLE READ` snapshot, the table's definition (several INFORMATION_SCHEMA queries, which read the data dictionary as non-locking reads), then the end position. MySQL adds a transaction's GTID to the executed set only after it commits, so every DDL up to the first position is visible to the reads. The stream can deliver a transaction just before its GTID is executed, so a capture for a position the stream just reached (a DDL's forward proof, a table's first rows) first waits, server-side and without a lock, until that position is executed. A DDL can be visible before its GTID is in the executed set, so the end is read as the GTIDs still owned by committing transactions, then the status, and, if any of those GTIDs are not executed yet, a server-side wait for them (`WAIT_FOR_EXECUTED_GTID_SET`, no lock) and the status again: every transaction the reads could see is before the end. The source then proves from the binlog that nothing between the two positions could have changed that table: a DDL of the table or its database, or an unattributable statement. Such a statement, issued while the capture runs, proceeds at once and is found there. Right after its snapshot opens, the capture also reads every GTID executed or owned at that moment: a statement outside that set cannot be visible to the reads, so the definition read is the table's definition from its rows until that statement, and the table is admitted until it (the statement's own proof follows when the stream reads it). Otherwise the table is refused; the definition is never assumed. A table missing from the reads is told apart with one `SELECT 1 FROM t LIMIT 0` outside any transaction: MySQL refuses a table the account has no privilege on before it opens it (an authorization failure, as before), and an absent one holds a metadata lock on its name for that one statement. Ordinary writes, to any table, and DDL of other tables do not matter, so a busy server proves tables as readily as a quiet one. A binlog that cannot be read (purged, unknown events, scan limits) or a capture that runs out of its budget (`capture_wait_secs`) stops the proof instead. The capture needs `SELECT` on the table. Table and database names are compared as `lower_case_table_names` defines: exactly with `0`, case-insensitively with `1`, and with `2` (names stored as written, compared case-insensitively) every DDL counts as relevant.

When no version can be proven, the source **stops** with a schema error naming the table, emits nothing for those rows and does not advance its checkpoint. Under the default `binlog_row_metadata = MINIMAL` this happens when:

- retained rows predate a DDL the source never observed (for example, a checkpoint restored from before a schema change made by an earlier deployment);
- a statement DeltaForge cannot attribute to specific tables was executed (versioned comments such as `/*!50100 ALTER TABLE ... */`, several statements in one event, `ALTER DATABASE` or `DROP DATABASE` of a tracked database, among others): every table it may affect stays unproven until later proof for that table exists - usually its next rows, once the source captures the table's definition and proves nothing changed it since them, or a later DDL of the table that the source proves - or a re-snapshot;
- a table's first rows (or its first rows after an unattributable statement) are followed, before the source reads them, by a DDL of that table or another unattributable statement: the definition those rows were written under can no longer be captured (this needs the source to lag behind the database);
- two DDLs of one table both happen before the source reads the first, with rows written between them (the definition between the two was never captured; with `binlog_row_metadata = FULL` those rows proceed only if that definition was already recorded and is the single exact match).

Re-snapshot is the immediate remediation that always works.

**Many newly active tables at once.** When rows of a table without proof
arrive, the source first reads ahead (an activation window, at most
`proofs.activation_window_ms`, without advancing its position or emitting
anything) and collects every other table whose first rows follow. A
statement that can change a schema, or an idle stream, closes the window
early. One read-only snapshot then captures all of these tables: it
reads every definition between the same two binlog positions, as a
single capture does, and takes no lock. Meanwhile the source keeps reading the stream, holding what
arrives for the next window without emitting it, so tables first touched
during an admission are not held for a second full window. Up to
`proofs.activation_capture_concurrency` next windows (default 2) are
collected from those held events, one after another, and each one's
capture and proof scan start, on its own connection, while the current
window is still being admitted. Each is decided and written only after
every window before it commits, in stream order: tables it captured that
turn out to be proven already are dropped, and any table it should have
captured but did not stops the source (an internal error, never repaired
by guessing). A window collected ahead is discarded unused, with every
window after it, when an earlier window's decisions leave one of its rows
undecided. No window is collected ahead past a statement that can change
a schema. One binlog
scan proves them all, and each table is admitted or
refused exactly as it would be on its own. The admitted tables' schema
versions and proofs are then written in one state-store transaction: all of
them or none. A failover drift check runs for every table of the window
first, so a drift incident stops the whole window with nothing of it
written. If the store cannot commit the window (after a few retries of the
whole transaction), the source stops; it never falls back to admitting the
tables one by one. If the capture does not complete within
`proofs.capture_wait_secs` on three attempts, the source stops with a
`mysql_capture_contention` incident: nothing of the window is emitted, the
checkpoint stays before it, and a restart retries. There is no fallback to
one capture per table.

A window also closes once its tables fill one state-store transaction's
read budget (about 600 tables for a source with a single lineage), so it
captures only tables it can admit. A capture reads definitions from the
data dictionary and opens no table, so it does not depend on
`table_open_cache` or `table_definition_cache`, and does not evict the
workload's open tables.

Windows collected ahead let several captures run at once: at most
`activation_capture_concurrency` + 1 read-only capture snapshots, each
reading about 600 tables' definitions. They never wait for each other or
for anything else on the server. Each concurrent capture costs dictionary
reads on the server: lower the setting to 1 (one window ahead) on a server
with little spare CPU. The source exports
`deltaforge_mysql_activation_captures_in_flight`, and
`deltaforge_mysql_activation_speculation_abandoned_total` (by `reason`)
with `deltaforge_mysql_activation_speculation_abandoned_seconds` for the
captures discarded unused.

**Proof scans start where their interval starts.** A proof scan normally
opens the binlog at a position the source observed in its own stream,
either the transaction of the rows or the end of the last scan, and checks
the first events the server sends before trusting it. Without such a
position, for example a snapshot baseline, the server seeks from the start
of the binlog file. That seek is bounded by `proofs.max_seek_ms`: a seek
that exceeds it stops the proof rather than wait, and the position the scan
then observes positions the next proof at the same boundary. GTID
membership still decides what a proof contains, so the start position
never changes a proof, only how long it takes.

**Recommended:** set `binlog_row_metadata = FULL` on the server. It removes the first two cases whenever the row's definition is still recorded, at a small cost in binlog size.

Schema versions record per-column detail (character octet length, collation, fractional-seconds precision, primary-key prefix). After upgrading from a release that did not, the first capture of each table may register one new version even without a DDL; events then carry that version's `schema_version` and `schema_sequence`.

## Timeouts and Heartbeats

| Behavior | Value | Description |
|----------|-------|-------------|
| Heartbeat interval | 15s | Server sends heartbeat if no events |
| Read timeout | 90s | Maximum wait for next binlog event |
| Inactivity timeout | 60s | Triggers reconnect if no data received |
| Connect timeout | 30s | Maximum time to establish connection |

These values are currently fixed. Reconnection uses exponential backoff with jitter.

## Event Format

Each captured row change produces an event with:

- `op`: `insert`, `update`, or `delete`
- `before`: Previous row state (updates and deletes only, requires `binlog_row_image = FULL`)
- `after`: New row state (inserts and updates only)
- `table`: Fully qualified table name (`database.table`)
- `tx_id`: GTID if available
- `checkpoint`: Binlog position for resume
- `schema_version`: Schema fingerprint
- `schema_sequence`: Monotonic sequence for schema correlation

## Troubleshooting

### Connection Issues

DeltaForge authenticates with the server's default plugin (`caching_sha2_password` on MySQL 8.x); no particular plugin is required. MySQL 8.4 disables `mysql_native_password` by default, so a user created `IDENTIFIED WITH mysql_native_password` fails to log in with an error mentioning that plugin. Move the user to the server's default plugin:
```sql
ALTER USER 'deltaforge'@'%' IDENTIFIED BY 'password';
```

### Missing Before-Images

If UPDATE/DELETE events have incomplete `before` data:
```sql
SET GLOBAL binlog_row_image = 'FULL';
```

### Binlog Not Enabled

Check binary logging status:
```sql
SHOW VARIABLES LIKE 'log_bin';
SHOW VARIABLES LIKE 'binlog_format';
SHOW BINARY LOG STATUS;  -- or SHOW MASTER STATUS on older versions
```

### Privilege Issues

Verify grants for your user:
```sql
SHOW GRANTS FOR 'deltaforge'@'%';
```

Required grants include `REPLICATION SLAVE` and `REPLICATION CLIENT`, plus `BACKUP_ADMIN` and `SELECT` on `performance_schema.log_status` for a first start without a checkpoint and without a snapshot.