# PostgreSQL sink

The `postgres` sink keeps each target table equal to its source table. Each
batch commits in one target transaction together with the sink's progress
row, so every source change is applied exactly once and a source
transaction is never visible half applied in the target.

Sources: MySQL, MariaDB, PostgreSQL and MongoDB (see
[MongoDB source](../sources/mongodb.md#database-sinks)). Target: PostgreSQL (tested with
PostgreSQL 17).

## Configuration

```yaml
sinks:
  - type: postgres
    config:
      id: replica
      dsn: "host=replica.internal dbname=mirror user=deltaforge sslmode=verify-full"
      table: "${schema}.${table}"
```

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `id` | string | *(required)* | Sink identifier |
| `dsn` | string | | Connection string (libpq or URL form). TLS follows its settings (`sslmode`, `sslrootcert`); the default is `verify-full` |
| `dsn_secret` | secret reference | | The whole connection string from a secret. Set exactly one of `dsn` and `dsn_secret` |
| `credentials` | `{username, password}` secret references | | Credentials for a `dsn` without them (not with `dsn_secret`) |
| `table` | string | `${schema}.${table}` | The target table of a source table. `${db}`, `${schema}` and `${table}` are the source's names; `${schema}` is the source schema of a PostgreSQL source and the database of a MySQL or MariaDB source. Must contain `${table}` |
| `create_tables` | bool | `true` | Create a missing target table (and its schema) from the source table |
| `progress_table` | string | `public.deltaforge_progress` | The table of the progress rows, as `schema.table`; created when missing |
| `send_timeout_secs` | int | 30 | Statement timeout of a batch transaction |
| `keyless_full_row` | list | `[]` | Source tables without a primary key that the sink takes anyway (patterns such as `shop.audit_*`); see [Tables without a primary key](#tables-without-a-primary-key) |
| `zero_dates` | `fail` \| `null` | `fail` | A MySQL zero date or date-time (`0000-00-00`), which PostgreSQL cannot hold: `fail` stops the pipeline (`sink_conversion_failed`), `null` writes NULL |

`required: false` and `oversized_tx: split` are refused: an optional sink
could fall behind for good, and a transaction in pieces cannot commit
atomically. The pipeline needs transaction-aligned batching (the default,
`batch.respect_source_tx: true`).

Permissions of the sink's user: `CREATE` on the target schemas (or
`create_tables: false` and existing tables), and `INSERT`, `UPDATE`,
`DELETE`, `TRUNCATE` on the target tables and the progress table.

## How changes are applied

- An insert and a snapshot row are an upsert by the source primary key
  (`INSERT ... ON CONFLICT ... DO UPDATE`); an update is an upsert of the
  new row; a delete deletes the row by its key.
- An update that changes the key deletes the old row and inserts the new
  one.
- A value the source did not send (a PostgreSQL unchanged TOAST value, a
  MySQL partial row image) is left out of the update: the target row keeps
  its value. Such an update needs the row in the target; if the row is
  missing, the batch fails (the target differs from the source).
- A truncate empties the target table.
- Changes apply in source order. Consecutive changes of one table become
  one multi-row statement, but a key never repeats inside one statement,
  and nothing is merged or skipped: a unique index or a foreign key in the
  target sees only states that the source had.
- Every value goes to PostgreSQL as text with an explicit cast, so it is
  stored exactly or the statement fails. A value the target cannot hold (a
  MySQL zero date `0000-00-00`) fails the batch; it is never changed to
  NULL.

Tables without a primary key are refused unless listed in
`keyless_full_row` (see [Tables without a primary key](#tables-without-a-primary-key)).
For a PostgreSQL source the key comes from the replica identity: with `REPLICA IDENTITY DEFAULT` it is the
primary key, with `USING INDEX` the index's columns, with `FULL` the
primary key from the catalog.

## Tables without a primary key

A source table without a primary key is taken only when `keyless_full_row`
lists it. Its target table has no primary key either.

- An insert and a snapshot row are inserted (multi-row).
- An update or a delete changes exactly one row whose values all match the
  old row (`IS NOT DISTINCT FROM`, so NULLs match). When the table holds
  equal rows, any one of them is changed: equal rows are interchangeable,
  so the table stays equal to the source.
- The old row must be complete: PostgreSQL `REPLICA IDENTITY FULL`, MySQL
  `binlog_row_image=FULL`. An update or delete with an incomplete old row
  stops the pipeline.
- An update or delete of a row the target does not have stops the
  pipeline (the target differs from the source).
- Each update and delete reads the table to find its row, so it is slow on
  large tables; add an index on columns that identify rows to help it.
- A keyless table cannot be resynced: the sweep needs a key.

## Exactly once and fencing

At start the sink claims its progress row in the target (one row per
pipeline and sink): the row's fence goes up by one, and the row's position
is the sink's committed position. Each batch transaction ends with an
update of the progress row that holds only while the fence is still the
claimed one.

- A restart replays the source from the committed position and skips any
  batch at or before it: nothing is applied twice, also after a crash
  between the target commit and DeltaForge's own state write.
- After a takeover (a standby server, or a second start against the same
  target), the old server's next commit fails and writes nothing.
- A pipeline whose sink committed progress before and now finds no
  progress row (the table was dropped, or `dsn` points at another
  database) refuses to start rather than apply changes again.
- An initial snapshot (a source `snapshot` block with mode `initial` or
  `always`) moves the committed position into the snapshot's generation at
  its start, in a transaction that writes only the progress row, so its
  rows and the changes after it order after the earlier position across a
  restart.

## Target tables

With `create_tables: true` the sink creates a missing table with the
source columns and primary key, and marks it as its own (the table comment
`deltaforge:<pipeline>/<sink>`, with `%` and `/` in a name written as
`%25` and `%2F`). An existing table is taken when it carries
this sink's marker, or when it has no comment and no rows (then the marker
is set). A table with another owner's marker, or with rows and no marker,
is refused: set its comment to the marker to give it to the sink.

## Schema changes

Before the first row of a new source schema version, the sink compares the
version with the target table's catalog and changes the table in the same
transaction as the rows, at the position of the change in the batch:

| Source change | Target change |
|---------------|---------------|
| A column added | `ADD COLUMN`. On a table with rows, existing rows get the source column's default when it is a constant (a number, a string, `true`, `false`) or none (NULL); any other default, or one the sink cannot read, stops the pipeline |
| A column dropped | `DROP COLUMN` |
| A type widened (a wider integer, `real` to `double precision`, more fractional digits, a longer bit string, an integer, `numeric`, `uuid`, `date` or `boolean` to `text`) | `ALTER COLUMN ... TYPE` |
| The primary key changed | The primary key is replaced (PostgreSQL refuses it when the rows break the new key) |

A MongoDB source's key columns keep their types: a change of a key column's
type (for example integer `_id` values, then a string `_id`) is never
widened, because in the target the new keys could merge with existing ones.
It stops the pipeline with incident `target_schema_change` (class
`key_type_changed`).

A change that cannot be made exactly stops the pipeline with incident
`target_schema_change`, before any row of the batch: columns that
disappear and appear in one version of a table with rows (it can be a
rename), a column added with a default such as `CURRENT_TIMESTAMP` on a
table with rows, or a type change that is not a widening. Change the
target table as the source changed it (for example `ALTER TABLE ...
RENAME COLUMN`), then resume: the sink compares the table again and goes
on.

| Source type | Target type |
|-------------|-------------|
| TINYINT, SMALLINT, YEAR | `smallint` (unsigned SMALLINT: `integer`) |
| MEDIUMINT, INT | `integer` (unsigned INT: `bigint`) |
| BIGINT | `bigint` (unsigned: `numeric(20,0)`) |
| DECIMAL, NUMERIC | `numeric` |
| FLOAT, DOUBLE | `real`, `double precision` |
| BOOLEAN | `boolean` |
| CHAR, VARCHAR, TEXT | `text` |
| BINARY, BLOB, BYTEA | `bytea` |
| BIT(n) | `bit varying(n)` |
| ENUM, SET | `text` |
| JSON, JSONB | `jsonb` |
| DATE | `date` |
| MySQL TIME | `interval` (it holds up to 838 hours) |
| PostgreSQL TIME | `time(p)` |
| DATETIME, TIMESTAMP WITHOUT TIME ZONE | `timestamp(p)` |
| TIMESTAMP, TIMESTAMPTZ | `timestamptz(p)` |
| UUID | `uuid` |
| arrays | the element type with `[]` |
| other types | `text` (the source's text) |

## Failures and recovery

A failed batch commits nothing in the target. After the cause is fixed,
`resume` applies the same batch again, exactly once.

| Failure | What to do |
|---------|------------|
| `target_schema_change` | Change the target table as the source changed it, then resume |
| `sink_conversion_failed` (a value the target cannot hold) | Set `zero_dates: null` for zero dates, or change the value with a processor, then resume |
| `sink_destination_conflict` (a table the sink does not own) | Give the table to the sink (its comment) or change `table`, then resume |
| A constraint violation (an extra unique key or foreign key in the target, a row changed by hand) | Remove the constraint or fix the row, then resume |
| An update of a row the target does not have | The target differs from the source: [resync the table](#resync-a-table), then resume |
| Processor-added fields | The target table has no column for them: remove them with a processor |
| Another server claimed the progress row | None: the new server writes; this one stops |
| A lost connection | Retried automatically |

## Resync a table

A target table that differs from its source table (a row changed or
deleted by hand, a table taken over with rows) is made exact again while
the pipeline keeps running, with a table job that names the sink:

```http
POST /pipelines/{name}/sources/{source}/snapshots
{"tables": ["public.orders"], "resync": ["replica"]}
```

- The job copies the table again (online, chunk by chunk, while the stream
  continues); the sink upserts its rows into the existing table, so
  missing rows come back and wrong values are corrected. Readers always
  see the whole table.
- The sink records the key of every row the job and the stream write to
  the table during the job, in a key table next to it
  (`<table>__df_resync`, the key columns only, comment
  `deltaforge-resync:<pipeline>/<sink>`), in the same transaction as
  the rows. A table of that name without this comment is never used or
  dropped: the resync is refused. A restart continues where the job stood.
- When every row was copied, in one transaction, the sink deletes the
  target rows whose key it did not record (rows only the target had) and
  drops the key table.
- A cancelled job deletes nothing and drops the key table: the corrected
  rows stay, and so do rows only the target had.

The key table needs disk for the keys only (for example 8 bytes per row of
a `bigint` key, plus its index).

## Metrics

| Metric | Labels | Meaning |
|--------|--------|---------|
| `deltaforge_sink_postgres_rows_total` | `pipeline`, `sink` | Row changes committed |
| `deltaforge_sink_exactly_once_skipped_batches_total` | `pipeline`, `sink` | Batches skipped because the target had committed them |
