# MySQL sink

The `mysql` sink keeps each target table equal to its source table in a
MySQL or MariaDB database. Each batch commits in one target transaction
together with the sink's progress row, so every source change is applied
exactly once and a source transaction is never visible half applied.

Sources: MySQL, MariaDB and PostgreSQL. Target: MySQL 8.0.19 or later
(tested with MySQL 8.4); MariaDB 10.6 or later (the upsert form is chosen
from the server).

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
  (`TRUNCATE` would commit by itself).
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
transaction is rolled back at once). A failed batch commits nothing.

## Target tables

A missing table is created (InnoDB, `utf8mb4`) with the source's columns and
primary key, and marked as the sink's own by its comment
(`deltaforge:<pipeline>/<sink>`). An existing table is taken when it carries
this marker, or has no comment and no rows. A table with another owner's
marker, or rows and no marker, stops the pipeline
(`sink_destination_conflict`). A table whose columns or key differ from the
source version stops the pipeline (`target_schema_change`): change the
target table to match, then resume.

## Tables without a primary key

As for the PostgreSQL sink: listed in `keyless_full_row`, an update or
delete changes exactly one row whose old values all match (`<=>`, `LIMIT
1`); the old row must be complete; a missing row stops the pipeline.

## Metrics

| Metric | Labels | Meaning |
|--------|--------|---------|
| `deltaforge_sink_mysql_rows_total` | `pipeline`, `sink` | Row changes committed |
| `deltaforge_sink_exactly_once_skipped_batches_total` | `pipeline`, `sink` | Batches skipped because the target had committed them |
