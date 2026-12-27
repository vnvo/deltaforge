# MariaDB source

The `mariadb` source captures row changes from the MariaDB binlog with
MariaDB GTIDs. It is a separate source type: the `mysql` source refuses a
MariaDB server, and the `mariadb` source refuses a MySQL server.

## Prerequisites

### Server version

**MariaDB 10.11 or later is required.** The source refuses an older server,
and a server that is not MariaDB, with an `Incompatible` error that names
the reported version. MariaDB 10.11, 11.4 and 11.8 are tested: every
MariaDB live suite runs on each of them. Preflight gives a warning for a
version that is not on a tested release line.

### Server configuration

```ini
# Required (the source refuses the server without them)
log_bin            = mysql-bin
binlog_format      = ROW
binlog_row_image   = FULL
log_slave_updates  = ON

# Recommended
binlog_row_metadata = FULL
```

- **`binlog_row_image = FULL` is required.** The source needs complete
  before and after images.
- **`log_slave_updates = ON` is required on every server, primary or
  replica.** The MariaDB default is OFF. With it OFF, transactions that the
  server applies through replication (from a channel configured now or at
  any later time) change its tables and its schema without reaching its
  binlog, so changes and schema changes would be missed. Changing the
  setting needs a server restart.
- **`binlog_row_metadata = FULL` is recommended.** When the source reads a
  backlog (after a restart or a pause) that holds a DDL of a captured
  table, FULL table maps let it select the recorded table version and
  continue. Without FULL, the source stops at such a DDL (fail closed).
  Preflight gives a warning when it is not FULL.

MariaDB always writes GTIDs; there is no setting to turn on.

The source checks the version and these settings at startup, and again
before every reconnect of its binlog stream and of its DDL reader, before
it reads an event. A reconnect can reach another server (a failover behind
the same address), so the new server must pass the same checks. A check
that fails stops the source. Preflight reports the same settings.

### User privileges

```sql
CREATE USER 'deltaforge'@'%' IDENTIFIED BY 'your_password';

-- The binlog stream and the server's binlog state
GRANT REPLICATION SLAVE, BINLOG MONITOR ON *.* TO 'deltaforge'@'%';

-- Table reads (snapshot) and schema capture
GRANT SELECT ON your_database.* TO 'deltaforge'@'%';

-- Only for snapshot.strategy point_in_time: the anchor's commit block
GRANT RELOAD ON *.* TO 'deltaforge'@'%';
```

The first two grants are enough for the online snapshot and the stream;
`point_in_time` also needs `RELOAD` (a live test runs with only these
grants). Without `RELOAD`, a `point_in_time` snapshot stops at once with
an authentication error that names the privilege.

### Authentication

The source authenticates with a password: `mysql_native_password` or
`ed25519` accounts. Both the SQL connection and the binlog dumps support
`ed25519`, with and without TLS. The server needs the plugin installed:

```sql
INSTALL SONAME 'auth_ed25519';
CREATE USER 'deltaforge'@'%' IDENTIFIED VIA ed25519 USING PASSWORD('your_password');
```

A connection to an account with another plugin (for example PARSEC,
`unix_socket` or GSSAPI) fails with an error that names the plugin.

### Connections

While it streams, each MariaDB source holds three connections to the
server: one SQL connection for catalog reads and two binlog dumps. One dump
is the binlog stream. The other is the DDL reader, which reads the same
binlog for schema changes. The MySQL source holds one binlog dump. The two
dumps use two replica server ids, derived from the source id: the stream
uses the first and the DDL reader the next one. Include both dumps in
`max_connections` and in replication monitoring (`SHOW PROCESSLIST` shows
both as `Binlog Dump`). A snapshot or a table job opens more connections
for its reads while it runs.

## Configuration

```yaml
source:
  type: mariadb
  config:
    id: orders-mariadb
    dsn: ${MARIADB_DSN}       # mysql://user:password@host:3306/
    tables:
      - shop.orders
      - shop.order_items
    table_options:
      shop.events:
        identity_columns: [tenant_id, event_id]
        assume_unique: true
    snapshot:
      mode: initial
```

| Field | Type | Description |
|-------|------|-------------|
| `id` | string | Source id. The checkpoint key. |
| `dsn` | string | `mysql://user:password@host:port/` with the MySQL DSN options. Exactly one of `dsn` or `dsn_secret`. |
| `dsn_secret` | secret reference | A secret that holds the whole DSN. See [Secrets](../secrets.md). |
| `credentials` | object | `username` and `password` secret references for a `dsn` without credentials. |
| `rotation` | object | Controlled credential rotation, as for the [MySQL source](mysql.md): see [Credential rotation](#credential-rotation). |
| `tables` | list | Table patterns, as for the [MySQL source](mysql.md#table-patterns). |
| `table_options` | map | Per table (`db.table`): `identity_columns` and `assume_unique`, as for the MySQL source. A keyless table is copied by its identity columns. |
| `snapshot` | object | The initial load. See [Snapshots](../snapshots.md). |
| `outbox` | object | `tables`: outbox table patterns, as for the MySQL source. See [Outbox](../outbox.md). |
| `decode_workers` | integer | Threads that decode row images off the source task, as for the [MySQL source](mysql.md). Absent: the available cores minus two, at most four. `0` decodes on the source task. At most 64. Events leave the source in binlog order whatever the value. |
| `selection_cache_bytes` | integer | Byte bound of the source's schema cache: the proven schemas of its active tables. Absent: a quarter of the process's memory limit, 256 MiB to 8 GiB, or 1 GiB without a limit. 16 MiB to 10 GiB. When the active tables do not fit, the least recently used schemas leave, and a table's schema is proven again (a catalog read on the server) at its next rows; the source logs a warning, at most every 5 minutes. Metrics: `deltaforge_mariadb_schema_cache_bytes`, `deltaforge_mariadb_schema_cache_limit_bytes` and `deltaforge_mariadb_schema_cache_evictions_total`. |
| `proofs` | object | Bounds of the schema proofs: see [Schema proof bounds](#schema-proof-bounds). |
| `on_schema_drift` | string | `adapt` (default) or `halt`: what a table's changed schema after a failover does. See [Schema drift after a failover](#schema-drift-after-a-failover). |

The MySQL option `type_mapping` and the MySQL `proofs` fields are refused
as unknown fields. The type mapping is fixed
at v2.

**TLS** is set in the DSN as for the MySQL source (`ssl-mode`,
`VERIFY_IDENTITY` by default). Every connection uses it, the binlog
connections too.

## Credential rotation

With `rotation` set, the source follows its file-backed (or Vault-backed)
credentials without a restart, with the same settings as the MySQL source
(`trigger`, `poll_interval_ms`, `debounce_ms`, `max_secret_bytes`,
`apply_timeout_ms`; see [Secrets](../secrets.md)). A new credential set is
applied in two stages:

1. **Check.** Beside the stream, the new credentials connect and the server
   must pass the checks of a reconnect: a supported MariaDB, the required
   binlog settings, and every domain of the committed position in its GTID
   state. A connection failure is tried again; another server or position
   refuses the candidate.
2. **Switch,** between two transactions, with every item before it sent:
   the same check again, then the binlog stream closes and a new one opens
   at the committed position, which must deliver its first event. If it
   cannot (for example, a user without the replication grants), the old
   credentials open the stream again and the candidate is refused.

Once switched, the catalog connection and the DDL reader reopen with the
new credentials, and every later connection (online copy and table job
readers, snapshot guards) takes them. A point-in-time copy that is running
keeps the consistent-snapshot connections it opened at its start: they
cannot reopen without losing the snapshot. The old credentials can be
revoked once the switch is done. Nothing is lost or sent twice.

As for the other sources, live credential rotation is outside the supported
deployment envelope: see [Deployment support](../deployment-support.md).

## Positions and resume

A checkpoint holds the MariaDB GTID position of the last whole transaction:
one `domain-server-sequence` GTID per replication domain (for example
`0-7-1204,5-7-33`). More than one domain (multi-source replication) is
supported. Positions inside a transaction are never checkpointed.

A restart resumes after the committed position. Before the stream opens,
the source makes sure that every domain of the position is in the server's
GTID state: MariaDB accepts a domain it never had and would send it from
its start, so a position of another server is refused (a `Lineage` error).
A GTID of a known domain that is not in the server's binlog is refused by
the server.

The checkpoint is bound to the pipeline's topology id, recorded when the
source first runs. A checkpoint of another topology is refused, never
adopted.

## Failover

A position is valid on every server of the replication topology that has
the same GTID history (`log_slave_updates = ON` on each). The source
continues on a replica:

- after a restart with the replica's DSN, or
- after a failover behind the same address (a VIP or a DNS change): the
  stream and the DDL reader reconnect, and the new server is checked first.

Nothing is missed and nothing is sent again, and each row keeps its event
id: the id is made from the transaction's GTID and the row's ordinal, not
from a binlog file position.

### Schema drift after a failover

The source records the server it reads from: `@@server_id` and
`@@hostname`. When the source starts, reconnects, or applies a credential
rotation, and reaches another server, that is a failover. The source then
proves the schema of each table again on the new server, and compares it
with the table's last registered schema. Each table is compared once, at
its first use on the new server: its first rows, its snapshot plan, its
table job, or a new shape that an online copy proves.

- The same schema: the table continues.
- Another schema, with `on_schema_drift: halt`: the source stops before it
  registers or emits anything of the table, with the incident
  `schema_drift_blocked`, which names the table and the changed columns.
  Apply the missing migrations on the server, or restart with
  `on_schema_drift: adapt`. Each run checks the table again until it is
  accepted; the incident is then resolved.
- Another schema, with `on_schema_drift: adapt` (the default): the source
  logs a warning and continues with the new schema.
- A changed primary key stops the source with every policy.

The comparison cannot tell a schema change outside the binlog from a DDL
that ran after the table's last registered schema (on the old server, or
on the new server before the table's first use). With `halt`, such a DDL
also stops the source, as with the MySQL source.

A changed `@@hostname` (for example, a container that is created again
with a new default hostname) also counts as a failover. The only effect is
one more schema comparison per table.

## Galera clusters

A Galera node is a supported source. The source reads the binlog of one
node. After a failover to another node of the same cluster (a restart with
the node's DSN, or a failover behind the same address), it continues at the
committed position, as on a replica: nothing is missed or sent again, and
each row keeps its event id.

```ini
# Required on every node (with the settings of "Server configuration")
wsrep_gtid_mode       = ON
wsrep_gtid_domain_id  = 100   # the same value on every node
gtid_domain_id        = 11    # a different value on each node, not the
                              # wsrep_gtid_domain_id (not needed with
                              # DISALLOW_LOCAL_GTID)

# Recommended
wsrep_mode            = DISALLOW_LOCAL_GTID
```

- **`wsrep_gtid_mode = ON` is required.** Without it, each node writes its
  own GTIDs for the same write set, so a position of one node is not valid
  on another. The source refuses a Galera node (`wsrep_on = ON`) without it,
  at startup and before every reconnect.
- **A different `gtid_domain_id` on each node is required** (unless
  `wsrep_mode = DISALLOW_LOCAL_GTID`). Both settings default to 0. When a
  node's `gtid_domain_id` equals `wsrep_gtid_domain_id`, a node-local
  transaction takes a GTID of the cluster domain that only this node has,
  and the positions of the nodes no longer match: the source refuses such a
  node. When two nodes share a `gtid_domain_id`, the same node-local GTID
  can be another transaction on each: a failover between them with
  node-local GTIDs in the position is refused.
- **One cluster.** The source records the server it reads from with the
  cluster's history (`wsrep_cluster_state_uuid`, which a new bootstrap
  changes) and domain (`wsrep_gtid_domain_id`). A restart or a reconnect on
  a node of another cluster, or between a Galera node and a server that is
  not one, stops the source before any event: it is another topology. A
  refused server is not recorded.
- **`server_id`.** The nodes give a write set the same GTID also when their
  `server_id` values are different (a live test checks this), so the source
  sets no rule for it.
- **Node-local transactions.** DDL in RSU mode and DML with
  `wsrep_on = OFF` stay on one node. Their GTIDs use that node's
  `gtid_domain_id`, a domain that the other nodes do not have. The source
  captures them from its node, and its position then holds that domain. A
  failover to a node that does not have the domain is then refused: the
  source stops with an error that names the domain and
  `DISALLOW_LOCAL_GTID`. Point the source back to the node that wrote them. With `wsrep_mode = DISALLOW_LOCAL_GTID` the
  server refuses node-local transactions, so this cannot occur. Without it,
  the source logs a warning at startup.
- **Snapshot.** The `online` snapshot takes no lock and is the
  recommendation for a loaded cluster. `point_in_time` also works: its
  commit block stops commits on the source's node for a moment. Write sets
  from the other nodes then wait on that node, and if the block lasts long
  enough, Galera flow control stops writes on the whole cluster for that
  moment. In the live test (three nodes, a writer on another node), the
  writer's longest commit during the snapshot was 5 to 15 ms (two runs). `point_in_time`
  needs every connection on one node: through an address that spreads
  connections over nodes (a load-balancing proxy), the snapshot is
  refused before it reads a row. Use a node's own address, or `online`.

## Snapshot

Both strategies of the MySQL source are available:

- **Online** (the default): chunked copy while the stream runs. No lock.
- **Point in time**: the source blocks commits for a few milliseconds
  (`BACKUP STAGE BLOCK_COMMIT`; reads and other statements continue) while
  the copy workers open their consistent snapshots. The anchor is the
  binlog position at that moment, so every snapshot is at exactly the
  anchor. This needs the `RELOAD` privilege. If commits cannot be blocked
  within 5 s (another backup or a long commit holds them), the attempt is
  repeated; after three such attempts the source stops with a
  [`mariadb_snapshot_anchor_refused`](../apireference.md) incident
  (`commit_block_timeout`). A statement in the binlog between the position
  read before the plan check and the anchor that can change the plan also
  refuses the attempt; after three attempts and 30 s the source stops with
  the same incident (`snapshot_plan_ddl`).

A MariaDB consistent snapshot's reported binlog position
(`binlog_snapshot_file`, `binlog_snapshot_position`) can be another
session's: the server keeps these status values in one buffer for all
sessions, and `SHOW STATUS` calls that run at the same time (for example a
monitoring tool's) overwrite each other's. So an online copy (and a table job) on MariaDB does not use that position to
decide which rows to leave out: a chunk leaves out every row the stream
changed during the 10 s before the chunk was asked for, and every row the
stream changes while the chunk is read. Those rows reach the sinks as
their own change events, with the full row. Thus:

- The copy reads its first chunk 10 s after it starts.
- Under heavy writes, more rows come from change events and fewer from the
  copy. The sinks end with the same rows.
- If the stream changes more than 262,144 rows within 10 s, the copy asks
  for no chunk for the next 10 s.

On-demand table jobs (REST) are available, as for the MySQL source. The
[`resnapshot` recovery operation](../recovery.md#resnapshot) replaces a
blocked generation (for example after the server purged the sinks'
binlog position), as for the MySQL source.

## Schema tracking

The source records each table's schema versions from the binlog and a
catalog read proven against it. The schema API serves the recorded
versions. A schema reload is refused (`400`): the stream records versions
itself.

### Schema proof bounds

A proof reads the table's catalog entry (no lock, no open transaction) and
waits for the source's DDL reader to pass that read, so that no DDL between
the rows and the read can go unseen. `proofs` bounds that work. Every field
is optional; a value outside its range is refused when the configuration is
loaded. A change of these values is accepted at the next start.

| Field | Default | Range | Description |
|-------|---------|-------|-------------|
| `capture_wait_secs` | `60` | 1 to 300 | How long a proof, and a snapshot's reads, wait for the DDL reader to pass a catalog read. Past it the source stops (fail closed). |
| `capture_attempts` | `5` | 1 to 20 | Catalog reads before one that the server answers with warnings is refused. |
| `capture_pause_ms` | `100` | 10 to 5,000 | The pause between those reads. |

## Types

| MariaDB type | Event value | Avro / Arrow |
|--------------|-------------|--------------|
| `uuid` | text (`123e4567-...`) | string / Utf8 |
| `inet4`, `inet6` | text (`192.0.2.1`, `2001:db8::1`) | string / Utf8 |
| JSON (`longtext` with a `json_valid` check) | the JSON document | json |

Other types are as for the [MySQL source](mysql.md) and
[Types](../types.md). A live test checks that every type keeps the same
value in a snapshot and in the stream, in each sink, as for MySQL. These
differences come from the server:

- **Zero dates.** The MariaDB default `sql_mode` has no `NO_ZERO_DATE`, so
  the server stores `'0000-00-00'`. As for MySQL zero dates, native JSON
  carries the value as written, and Avro and Parquet sinks refuse it
  (`sink_conversion_failed`).
- **Partial row images.** The global `binlog_row_image` must be `FULL`, but
  a session can set `MINIMAL` or `NOBLOB`. Such an update or delete is
  handled as for the [MySQL source](mysql.md) (partial row images). Under
  `NOBLOB`, MariaDB also leaves out a JSON column that the statement does
  not set, because MariaDB stores JSON as `longtext`.
- **Partial JSON updates** do not occur: they are a MySQL feature.

## Exactly-once and durable sinks

Each commit carries a durable watermark: the topology id and the GTID
position of the commit (an online copy's and a table job's positions carry
their own marks). Exactly-once Kafka (`exactly_once: true`) and
`durable_v2` S3 sinks order batches by it, domain by domain: after a
restart that replays from an older position, they skip what they already
hold. Positions of another topology are never ordered.

## Event format

`source.connector` is `mariadb`. `source.position` holds `server_id`,
`file`, `pos` (of the transaction's GTID event), `gtid` and `row`.

## Not available yet

- Dynamic Vault database credentials (also not available for the MySQL
  source).
