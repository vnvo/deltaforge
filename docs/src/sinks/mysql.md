# MySQL sink

The `mysql` sink keeps each target table equal to its source table in a
MySQL or MariaDB database. Each batch commits in one target transaction
together with the sink's progress row, so every source change is applied
exactly once and a source transaction is never visible half applied.

Sources: MySQL, MariaDB, PostgreSQL and MongoDB (see
[MongoDB source](../sources/mongodb.md#database-sinks)). Target: MySQL 8.0.19 or later
(tested with MySQL 8.4); MariaDB 10.6 or later (tested with 10.6 and 11.4;
the upsert form is chosen from the server).

## Configuration

```yaml
sinks:
  - type: mysql
    config:
      id: replica
      dsn: "mysql://deltaforge@replica.internal:3306/?ssl-mode=VERIFY_IDENTITY"
      table: "${schema}.${table}"
```

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `id` | string | *(required)* | Sink identifier |
| `dsn` | string | | Connection URL. TLS follows its settings (`ssl-mode`, `ssl-ca`), as for the MySQL source |
| `dsn_secret` | secret reference | | The whole URL from a secret. Set exactly one of `dsn` and `dsn_secret` |
| `credentials` | `{username, password}` secret references | | Credentials for a `dsn` without them (not with `dsn_secret`) |
| `table` | string | `${schema}.${table}` | The target table, `database.table`. `${db}`, `${schema}` and `${table}` are the source's names; `${schema}` is the source schema of a PostgreSQL source and the database of a MySQL source. Must contain `${table}` |
| `create_tables` | bool | `true` | Create a missing target table (and its database) |
| `progress_table` | string | `deltaforge.deltaforge_progress` | The table of the progress rows, as `database.table`; created when missing |
| `send_timeout_secs` | int | 30 | Lock wait limit of a batch transaction; the batch is retried after twice this time |
| `keyless_full_row` | list | `[]` | Source tables without a primary key that the sink takes anyway (patterns); see [Tables without a primary key](#tables-without-a-primary-key) |

`required: false` and `oversized_tx: split` are refused, and the pipeline
needs transaction-aligned batching (the default).

Privileges of the sink's user: `CREATE` (databases and tables, or
`create_tables: false` and existing tables), `ALTER` (the table comment),
`SELECT`, `INSERT`, `UPDATE`, `DELETE` on the target tables and the progress
table.

## How changes are applied

- An insert and a snapshot row are an upsert by the primary key (MySQL
  `INSERT ... AS new ON DUPLICATE KEY UPDATE`, MariaDB `... VALUES()`); an
  update is an upsert of the new row; a delete deletes by key; an update
  that changes the key deletes the old row and inserts the new one.
- A value the source did not send (a PostgreSQL unchanged TOAST value) is
  left out of the update; the row must then exist in the target.
- A truncate deletes the target table's rows inside the batch transaction
  (`TRUNCATE` would commit by itself). A table the sink does not own is
  refused (`sink_destination_conflict`).
- Tables the sink creates use a binary collation without padding
  (`utf8mb4_0900_bin`; MariaDB `utf8mb4_nopad_bin`), so text keys compare as
  the source's values do (`A`, `a` and `a ` are three rows). An existing table
  is refused (class `key_collation`) when a text key column, or the table's
  default collation (which an added or retyped column takes), is another
  collation; this is checked again at every schema change, for example when
  a text column becomes part of the key.
- Changes apply in source order, as multi-row statements in which no key
  repeats.
- The session is strict (`STRICT_ALL_TABLES`) and in UTC: a value the column
  cannot hold stops the pipeline (`sink_conversion_failed`); it is never cut
  or changed. MySQL zero dates are kept.
- A unique index that the operator adds to a target table must not cover
  rows the source keeps apart: an upsert matches any unique index.

## Types

A MySQL or MariaDB source's declared column types are used as they are
(`decimal(10,2)`, `enum('a','b')`, `varchar(64)`): the target table has the
source's types. A PostgreSQL source's types are mapped:

| PostgreSQL | MySQL |
|------------|-------|
| `smallint`, `integer`, `bigint` | `SMALLINT`, `INT`, `BIGINT` |
| `numeric(p,s)` | `DECIMAL(p,s)` (`DECIMAL(65,30)` when p is over 65 or not given; a value that does not fit is refused) |
| `real`, `double precision` | `FLOAT`, `DOUBLE` (`NaN` and infinities are refused) |
| `boolean` | `TINYINT(1)` |
| `text`, `varchar(n)` | `LONGTEXT`, `VARCHAR(n)` (a key column: `VARCHAR(768)` at most) |
| `bytea` | `LONGBLOB` |
| `json`, `jsonb` | `JSON` |
| `date` | `DATE` (`infinity` and years outside 0 to 9999 are refused) |
| `time(p)` | `TIME(p)` |
| `timestamp(p)` | `DATETIME(p)` |
| `timestamptz(p)` | `DATETIME(p)` holding UTC |
| `uuid` | `CHAR(36)` |
| arrays | `JSON` (an array) |
| other types | `LONGTEXT` (the source's text) |

## Exactly once and fencing

As for the [PostgreSQL sink](postgres.md#exactly-once-and-fencing): the sink
claims its progress row at start (the fence goes up by one), and each batch
transaction ends with an update of the row that holds only while the fence
is still the claimed one. A restart skips what the target committed; after
a takeover, the old server's next commit fails and writes nothing (its
transaction is rolled back at once). A failed batch commits nothing. An
initial snapshot moves the committed position into its generation at its
start, as for the PostgreSQL sink.

## Target tables

A missing table is created (InnoDB, `utf8mb4`) with the source's columns and
primary key, and marked as the sink's own by its comment
(`deltaforge:<pipeline>/<sink>`, with `%` and `/` in a name written as
`%25` and `%2F`). An existing table is taken when it carries
this marker, or has no comment and no rows. A table with another owner's
marker, or rows and no marker, stops the pipeline
(`sink_destination_conflict`).

## Schema changes

Before the first row of a new source schema version, the sink compares the
version with the target table and changes the table:

| Source change | Target change |
|---------------|---------------|
| A column added | `ADD COLUMN`. On a table with rows, existing rows get the source column's default when it is a constant (a number or a string) or none (NULL); any other default, or one the sink cannot read, stops the pipeline |
| A column dropped | `DROP COLUMN` |
| A type widened (a wider integer, a longer `varchar` or `varbinary`, a larger `text` or `blob` type, more `decimal` digits, `float` to `double`, more fractional seconds, a longer `bit`, `enum` or `set` labels added at the end) | `MODIFY COLUMN` |
| The primary key changed | The primary key is replaced (MySQL refuses it when the rows break the new key) |

A MongoDB source's key columns keep their types: a change of a key column's
type (for example integer `_id` values, then a string `_id`) is never
widened, because in the target the new keys could merge with existing ones.
It stops the pipeline with incident `target_schema_change` (class
`key_type_changed`).

MySQL commits DDL at once, so a schema change cannot be in the transaction
of the rows. When a table's version changes in the middle of a batch, the
sink cuts the batch at the end of the last source transaction before the
change: it commits the rows before the cut with that transaction's
position, changes the table, then commits the remaining rows with the
batch's position. A restart after the cut goes on from the cut. When the
change is in the same source transaction as rows of the old version, the
batch cannot be cut there: the sink changes the table only when the change
keeps those rows exact (a nullable column added without a default, or a
widening), and otherwise stops the pipeline (`target_schema_change`, class
`change_inside_transaction`).

A change that cannot be made exactly stops the pipeline with incident
`target_schema_change`, before any row of the new version: columns that
disappear and appear in one version of a table with rows (it can be a
rename), a column added with a default such as `CURRENT_TIMESTAMP` on a
table with rows, or a type change that is not a widening. Change the
target table as the source changed it (for example `ALTER TABLE ...
RENAME COLUMN`), then resume: the sink compares the table again and goes
on.

## Resync a table

As for the [PostgreSQL sink](postgres.md#resync-a-table): a table job that
names the sink makes a target table that differs from its source exact
again, while the pipeline keeps running:

```http
POST /pipelines/{name}/sources/{source}/snapshots
{"tables": ["shop.orders"], "resync": ["replica"]}
```

The job's rows are upserted; the key of every row the job and the stream
write during the job is recorded in a key table next to the target
(`<table>__df_resync`, comment `deltaforge-resync:<pipeline>/<sink>`), in
the same transaction as the rows. A table of that name without this comment
is never used or dropped: the resync is refused. When every
row was copied, one transaction deletes the target rows whose key was not
recorded and empties the key table. The key table is created before the
first transaction that needs it and dropped after the last one (MySQL
commits DDL at once; a key table left by a stop is empty and is used
again). A cancelled job deletes nothing. A table without a primary key
cannot be resynced.

## Tables without a primary key

As for the PostgreSQL sink: listed in `keyless_full_row`, an update or
delete changes exactly one row whose old values all match (`<=>`, `LIMIT
1`); the old row must be complete; a missing row stops the pipeline.

## Metrics

| Metric | Labels | Meaning |
|--------|--------|---------|
| `deltaforge_sink_mysql_rows_total` | `pipeline`, `sink` | Row changes committed |
| `deltaforge_sink_exactly_once_skipped_batches_total` | `pipeline`, `sink` | Batches skipped because the target had committed them |
