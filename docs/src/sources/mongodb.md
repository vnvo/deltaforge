# MongoDB source

The `mongodb` source captures document changes from a MongoDB replica set
or sharded cluster with one change stream. Each selected collection is a table: an event has
the document's key columns and the whole document as one JSON value.

## Prerequisites

### Server version and topology

**MongoDB 7.0 or later, as a replica set or a sharded cluster, is
required.** The source refuses an older server and a standalone server (it
has no change streams) with an `Incompatible` error. For a sharded cluster,
give the source the address of `mongos`: the address of a shard or of the
config server is refused, because its stream has part of the changes only
(see
[Sharded clusters](#sharded-clusters)). MongoDB 7.0, 8.0 and 9.0 are tested
as replica sets, and 8.0 as a sharded cluster. Time series collections are not supported
(MongoDB has no change streams for them).

### Pre- and post-images

**Each selected collection needs `changeStreamPreAndPostImages` on.** An
update event from the server holds only the changed fields; the source
takes the whole document after the change from the post-image, which the
server stores only for collections with this setting:

```javascript
db.runCommand({collMod: "orders", changeStreamPreAndPostImages: {enabled: true}})
```

Preflight refuses a selected collection without it. A change without its
post-image stops the pipeline (`mongodb_image_missing`): the source never
sends a document that is not the state after the change.

### Oplog

The source resumes from its position in the oplog. **Size the oplog above
the longest time the source can be stopped** (`rs.printReplicationInfo()`
shows the window). Preflight warns below one hour. A position that left the
oplog stops the pipeline (`mongodb_history_lost`).

### User privileges

| Action | On | Why |
|--------|----|-----|
| `find`, `changeStream`, `listCollections` | each selected database | the change stream and the preflight |
| `replSetGetConfig` | the cluster | the replica set id, the source's lineage (a replica set) |
| `serverStatus` | the cluster | a replica set that is a shard of a sharded cluster is refused |
| `find` on `config.version` and `config.collections` | the cluster | the cluster id, the source's lineage, and the shard keys (a sharded cluster) |
| `find` on `local.oplog.rs` (optional) | the cluster | the oplog window metric and preflight warning |

The built-in `read` role (on each selected database) and `clusterMonitor`
give these actions.

## Configuration

```yaml
source:
  type: mongodb
  config:
    id: mongo-src
    uri: "mongodb://user:pw@db1:27017,db2:27017/?replicaSet=rs0"
    collections: [shop.orders, "crm.*"]
    before_images: off
    json_mode: relaxed
    snapshot:
      mode: initial
```

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `id` | string | | The source id (the checkpoint key) |
| `uri` | string | | The connection string. Exactly one of `uri` and `uri_secret` |
| `uri_secret` | secret reference | | A secret that holds the whole connection string |
| `collections` | list | | `db.collection` or `db.*`. The `admin`, `local` and `config` databases cannot be selected. A collection name can hold dots: the database is the part before the first dot |
| `before_images` | `off`, `when_available`, `required` | `off` | The before image of an update or delete. `off`: the key only. `when_available`: the pre-image when the server has it, else the key only. `required`: the pre-image; a missing one stops the pipeline |
| `json_mode` | `relaxed`, `canonical` | `relaxed` | The Extended JSON form of the document (see Values) |
| `snapshot` | object | no snapshot | The initial copy of the collections (see Snapshots) |

When every pattern names one database, the stream watches that database;
else it watches the deployment. The server sends only the changes of the
selected collections.

## Events

| Change | Event |
|--------|-------|
| insert | create; after = the document |
| update, replace | update; after = the post-image; before = the pre-image (see `before_images`) or the key only |
| delete | delete; before = the pre-image (see `before_images`) or the key only |
| drop of a selected collection, rename out of the selection, drop of its database | truncate of the table |
| rename into the selection | stops the pipeline (`mongodb_collection_renamed`): the source cannot know the documents of the renamed collection |
| index and collection options changes | no event |

`source.db` is the database and `source.table` the collection. A row has
the `documentKey` fields as key columns (`_id`), and `document`: the whole
document. A before image that is the key only has `document` as a value the
source did not send.

### Values

Key columns are typed: a 32- or 64-bit integer as an integer, a UUID binary
as uuid, any other value as its canonical Extended JSON text, and a string
as text: itself, or its JSON string text (with quotes) when it reads as
JSON or is a lowercase hyphenated UUID (the text a UUID key has in a Kafka
key or an Elasticsearch id). An ObjectId is `{"$oid":"<24 hex digits>"}`, the boolean `true` is
`true`, and the strings `{"$oid":"..."}` and `true` are `"{\"$oid\":...}"`
and `"true"`, so two different key values never have the same text. A
string such as `user-1` stays `user-1`. A key that is not valid BSON stops
the pipeline.

`document` is JSON:

- `relaxed` (default): numbers as JSON numbers, dates as ISO-8601 for the
  years 1970 to 9999. Values are exact; the BSON number type (int32, int64,
  double) is not in the JSON.
- `canonical`: every value keeps its BSON type
  (`{"$numberLong": "5"}`, `{"$numberDouble": "1.5"}`).

Decimal128, binary, ObjectId, regular expressions and timestamps are the
same in both forms (`$numberDecimal`, `$binary`, `$oid`, ...).

## Snapshots

The source copies the documents that are in its collections when it
starts, while its change stream runs. **The copy is online only**: each
collection is read in chunks in `_id` order, each chunk in one short
snapshot read. The source holds no long read, takes no lock and writes
nothing.

```yaml
    snapshot:
      mode: initial          # initial | always | never
      chunk_size: 1000
      max_parallel_tables: 2
```

| Mode | Copy |
|------|------|
| `initial` | At the first start (no checkpoint). A copy stopped part way continues at the next start where its sinks are. |
| `always` | At every start. |
| `never` | No copy: the source sends the changes after its start. |

Without a `snapshot` block, the mode is `never`. A `snapshot` block without
`mode` gives `initial`.

Each document arrives once as a `read` event with the row shape of the
stream (`_id` and `document`), with `source.snapshot` = `"true"`. A change
during the copy arrives as its own event; a document that a change touched
after its chunk's read time comes from that change, never from the chunk.
So a consumer never sees a document go back to an older state.

The chunk read is at a cluster time the stream already received. MongoDB
keeps the history of a snapshot read for `minSnapshotHistoryWindowInSeconds`
(300 s by default; the source reads the setting at start, or uses 300 s). A
chunk is read only while the stream is less than four fifths of that window
behind: a stream further behind holds the copy until it catches up.

The settings `chunk_size`, `max_parallel_tables`, `max_window_keys`,
`discovery_page_size`, `max_plan_items` and `max_plan_bytes` apply as for
the other sources. `strategy: point_in_time`, `signal_table` and
`intra_table_parallel` are refused: one point-in-time read of a large
collection fails when it lasts longer than the history window.

A collection dropped during its copy ends its copy, and the drop arrives as
a truncate. The recovery operation `resnapshot` takes the collections again.

## Table jobs

A table job copies some collections again while the stream runs, with the
same online copy as the snapshot. Ask for one through the REST API
(`POST /pipelines/{name}/sources/{source}/snapshots`, see the
[API reference](../apireference.md#table-snapshots)) with
`tables: ["db.collection", ...]`; each collection must be one the source
captures. A MongoDB source has no signal collection: jobs come from the API
only.

- Jobs run one at a time, never while the source's own snapshot is
  unfinished. A job stopped part way continues at its sinks' progress after
  a restart.
- A collection that does not exist copies nothing.
- A job with `resync` makes the named database sinks delete, at its end,
  the rows the job and the stream did not write.
- Cancel a job with `POST .../snapshots/{id}/cancel` (see the API
  reference): the copy stops after its current chunks; the stream goes on.

## Transactions

The changes of a multi-document transaction are one source transaction
(the same `lsid` and `txnNumber`); a write outside a transaction is a
transaction of one change. On a sharded cluster see
[Sharded clusters](#sharded-clusters). MongoDB sends no end-of-transaction marker: a
transaction ends at the next change that is not part of it, or when the
stream reports that it has nothing more.

A large event (over 16 MB with its images) is split by the server and put
together again by the source.

## Positions and resume

The checkpoint holds the replica set id (or the cluster id of a sharded
cluster), the change's cluster time and its
place among the changes of that cluster time, and the server's resume token.
A restart resumes after the last committed transaction; a transaction that
was not committed is sent again from its start. A failover inside the
replica set keeps the position. A checkpoint of another replica set or
cluster stops the pipeline (`mongodb_lineage_changed`).

While no selected collection changes, the source moves its committed
position forward every 10 seconds, so a long quiet time does not take the
resume position out of the oplog.

The source does no write and takes no lock on the server.

## Sharded clusters

Point the source at `mongos`. The source opens one change stream through
it; `mongos` merges the changes of all shards in cluster time order.

- **Lineage.** The source's lineage is the cluster id (`config.version`).
- **Key columns.** The key columns of a sharded collection are its shard
  key fields, then `_id`, as the server gives them in each change. Copied
  rows have the same key columns (the shard key is read from
  `config.collections`). A shard key field inside a sub-document is not
  supported: the copy of such a collection stops, and so does the stream at its first change (its key is never lost). A change of a document's
  shard key value arrives as an update whose before row has the old key and
  whose after row has the new key (or, when the document moves to another
  shard, as a delete of the old key and an insert of the new key).
- **Unique `_id`.** MongoDB keeps `_id` unique on each shard only. The copy
  is ordered by `_id`, so two documents with one `_id` on different shards
  stop it (`mongodb_duplicate_id`) before a row of that chunk is sent.
- **Transactions.** Writes on different shards can have one cluster time,
  and the part of a transaction on each shard has that shard's commit time.
  A change joins the open source transaction when it has the cluster time
  of the change before it, or the `lsid` and `txnNumber` of a change already
  in it. A transaction over several shards with another write between its
  parts in the stream arrives as more than one source transaction; each
  part is whole, and each change is sent once.
- **Oplog.** The oplog of each shard is not visible through `mongos`:
  preflight warns, the oplog window metric is not set, and you check the
  window on each shard (`rs.printReplicationInfo()`). Size each shard's
  oplog above the longest time the source can be stopped.
- **Copies.** A copy reads each chunk at one cluster time through `mongos`.
  The source cannot read `minSnapshotHistoryWindowInSeconds` through
  `mongos` and uses 300 seconds: keep the value at 300 or more on each
  shard.

## Database sinks

The [PostgreSQL](../sinks/postgres.md) and [MySQL](../sinks/mysql.md) sinks
keep one target table per collection: the key columns are the primary key,
and `document` holds the whole document (`jsonb` in PostgreSQL, `JSON` in
MySQL).

The source records a schema version for each key shape of a collection
(the names and types of its key columns), and every row carries it:

| Key value | Column type |
|-----------|-------------|
| int32 or int64 | 64-bit integer (`bigint`, `BIGINT`) |
| string, or any other type as its canonical Extended JSON (an ObjectId is `{"$oid": "..."}`) | text (`text`; `VARCHAR(768)` as a MySQL key) |
| UUID binary (subtype 4) | `uuid` (`CHAR(36)` in MySQL) |

- **Keep one key type per collection.** A key of another type is a new
  schema version that the database sinks refuse (`target_schema_change`,
  class `key_type_changed`): in the target, integer 5 and string `"5"`
  would be one row. The pipeline stops, and no row is lost or merged.
  Kafka, S3 and HTTP sinks take both versions.
- **A shard key refine or reshard** adds or removes key columns. On a
  target table with rows the sink cannot know the rows' new key and stops
  the pipeline (`target_schema_change`, class `key_changed`) before it
  changes the table: resync the collection (a table job with `resync`).
  A document without a shard key field has a key without that column, and
  so is the same change.
- An update that changes a shard key value is applied as a delete of the
  old key and an insert of the new key.

## Exactly-once and durable sinks

The source's positions are ordered, so exactly-once sinks (the Kafka sink
with `exactly_once`, and the database sinks) skip what they committed before
a restart.

## Incidents

Every resume of the source meets the change that stopped it again. The
recovery operation `resnapshot` (see the
[API reference](../apireference.md)) gets past it: its generation starts the
stream at the current position and copies the collections again. It needs a
`snapshot` block with mode `initial` or `always`.

| Reason | What to do |
|--------|------------|
| `mongodb_image_missing` | Turn on `changeStreamPreAndPostImages` for the collection, then run `resnapshot` |
| `mongodb_history_lost` | Run `resnapshot`, and size the oplog above the longest stop |
| `mongodb_collection_renamed` | Run `resnapshot` |
| `mongodb_lineage_changed` | Point the source at the original deployment, or start under a new source id |
| `mongodb_duplicate_id` | Make each `_id` unique across the shards, then run `resnapshot` |

## Metrics

| Metric | Labels | Meaning |
|--------|--------|---------|
| `deltaforge_source_mongodb_lag_seconds` | `pipeline`, `source` | Wall clock minus the cluster time of the last change |
| `deltaforge_source_mongodb_oplog_window_seconds` | `pipeline`, `source` | The time between the first and last oplog entries (when the source can read the oplog) |
| `deltaforge_source_mongodb_split_events_total` | `pipeline`, `source` | Large events put together from fragments |
| `deltaforge_source_mongodb_resumes_total` | `pipeline`, `source`, `cause` | Stream reopens (`stream_error`, `invalidated`, `closed`) |

## Not available yet

- Typed columns from documents.
