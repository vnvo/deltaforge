# REST API Reference

DeltaForge exposes a REST API for health checks, pipeline management, schema
inspection, and schema sensing. All endpoints return JSON.

## Base URL

Default: `http://127.0.0.1:8080` (loopback only).

Configure with `--api-addr`. An address that is not loopback needs a token
file (see [Authentication](#authentication)):
```bash
deltaforge --config pipelines.yaml --api-addr 0.0.0.0:8080 \
  --api-token-file /etc/deltaforge/api-tokens
```

## Authentication

Set `--api-token-file` (or `DELTAFORGE_API_TOKEN_FILE`) to require a bearer
token on every route except `/health` and `/ready`.

The token file has one token per line. Blank lines and lines that start
with `#` are ignored:

```text
# role   token (at least 32 bytes)
admin    7c5e0c2f6b1d4e8a9f3b2a1c0d9e8f7a6b5c4d3e
read     2f9a8b7c6d5e4f3a2b1c0d9e8f7a6b5c4d3e2f1a
```

| Role | Allowed |
|---|---|
| `read` | `GET` and `HEAD` on every route |
| `admin` | every method on every route |

Send the token in the `Authorization` header:

```bash
curl -H "Authorization: Bearer $TOKEN" http://127.0.0.1:8080/pipelines
```

Rules:

- The file must give no access to others. When you own it, use mode `600`. When root owns it, group read is also allowed (mode `640` or less), as for a Kubernetes Secret mounted with `fsGroup`. A symlink is followed and the checks apply to the target file.
- A missing or unknown token gets `401` with `WWW-Authenticate: Bearer`. A `read` token on another method gets `403`.
- DeltaForge reads the file again when it changes, so you can add or remove a token without a restart. A changed file that is not valid is ignored with an error in the log, and the last valid tokens stay in use.
- DeltaForge keeps only hashes of the tokens.
- Each write request is logged with the role of its token.

Without a token file, DeltaForge refuses to start when `--api-addr` is not a
loopback address. To accept that risk, set `--api-insecure`: DeltaForge then
logs a warning at each start and sets the gauge `deltaforge_api_insecure` to
`1`.

## TLS

| Flag | Description |
|---|---|
| `--api-tls-cert`, `--api-tls-key` | PEM certificate chain and key: the API serves HTTPS. |
| `--api-tls-client-ca` | PEM CA certificates: the API requires a client certificate signed by one of them (mutual TLS), in addition to the token. |

DeltaForge reads the certificate files at startup and again when they
change. A new connection uses the new files.

`/metrics` is not on the API port. It is on the metrics listener
(`--metrics-addr`), see [Observability](observability.md#metrics-endpoint-address-and-exposure).

---

## Health Endpoints

### Liveness Probe

```http
GET /health
```

Liveness only: returns `200` while the process and its API are running, and reports how many pipelines have failed. A failed pipeline is a readiness concern (see below), not a reason to restart the process - a pipeline that stopped fail-closed would fail again after every restart.

**Response:** `200 OK`
```json
{"status": "healthy", "pipelines": 3, "failed_pipelines": 1}
```

### Readiness Probe

```http
GET /ready
```

Use for Kubernetes readiness probes. Returns `503` while any pipeline has failed, carries a blocking incident that is open or only acknowledged (acknowledging an incident does not clear it), has a pending recovery operation, or is `starting`, and names them (`starting_pipelines` lists the starting ones). Paused and stopped pipelines are operator intent and do not hold readiness back. A pipeline whose initial snapshot runs is `starting` until its snapshot generation completes, so `/ready` stays `503` for that whole time: in Kubernetes the pod is out of the Service's endpoints while it snapshots. Liveness (`/health`) stays `200`, so the pod is not restarted.

The API serves before the configured pipelines (`--config`) are created, so `/health` answers while a pipeline start waits, for example on a sink that cannot reach its broker. Until every configured pipeline is created, `/ready` returns `503` with `starting_up: true` and lists the pipelines still to create in `pipelines_to_create`.

A [standby server](deployment-support.md#standby-servers-ha) (`--standby`) that waits for the store gate returns `503` with the gate holder, and every route other than `/health` and `/ready` returns `503` with the code `standby`:

```json
{"status": "standby", "holder": {"host": "deltaforge-0", "pid": 1, "epoch": 4, "since_ms": 1797536624371}}
```

<a id="ha-mode"></a>With `--standby`, the API creates, changes, deletes, pauses, resumes and stops pipelines as with one server. The state store saves each change, so a takeover keeps it (see [saved pipelines](#saved-pipelines)).

**Response:** `503 Service Unavailable`
```json
{
  "status": "not_ready",
  "failed_pipelines": ["orders-cdc"],
  "starting_pipelines": [],
  "blocked_pipelines": [
    {
      "name": "orders-cdc",
      "status": "failed",
      "primary_incident": "3f9c...",
      "durability_pending": false,
      "store_unavailable": false,
      "blocking_incidents": [
        {"incident_id": "3f9c...", "reason_code": "unclassified_failure", "status": {"state": "acknowledged"}, "durable": true}
      ],
      "overflow_blocking": 0
    }
  ]
}
```

**Response:** `200 OK`
```json
{
  "status": "ready",
  "pipelines": [
    {
      "name": "orders-cdc",
      "status": "running",
      "spec": { ... }
    }
  ]
}
```

---

## Pipeline Management

### List Pipelines

```http
GET /pipelines
GET /pipelines?label=env:prod
GET /pipelines?label=env:prod&label=team:platform
```

Returns all pipelines with current status. Filter by labels with AND logic. Key-only filter (`?label=env`) matches any value.

**Response:** `200 OK`
```json
[
  {
    "name": "orders-cdc",
    "status": "running",
    "spec": {
      "metadata": { "name": "orders-cdc", "tenant": "acme" },
      "spec": { ... }
    }
  }
]
```

### Get Pipeline

```http
GET /pipelines/{name}
```

Returns a single pipeline by name with operational status.

`status` is `starting`, `running`, `paused`, `stopping`, `stopped`, `deleting` or `failed`. A stop returns at once and the pipeline is `stopping` until its tasks have ended, its last checkpoint commit included; from `stopped` on, its checkpoints no longer move. A started pipeline is `starting` until its current run's capture boundary is fixed and durable, then `running`, and `capture_start` names that boundary: changes to the configured tables committed after it are captured. It says nothing about delivery latency, tables excluded by configuration, or delivery while paused. Its `origin` is `first_start` (no checkpoint, no snapshot: the server's position when it was read), `resume` (the committed resume position), `snapshot` (a snapshot generation's anchor, once the generation is durably completed) or `maintenance` (a PostgreSQL resume moved by a recorded publication maintenance decision). A restart reports `starting` again until its run publishes its boundary. See [design](../design/startup-capture-boundary.md).

```json
"capture_start": {"source": "mysql", "origin": "first_start", "lineage": "…",
                  "server_uuid": "…", "file": "mysql-bin.000007", "pos": 685,
                  "gtid_set": "…:1-721031"}
"capture_start": {"source": "postgres", "origin": "resume", "lineage": "…",
                  "system_identifier": 7412…, "slot": "df_slot", "lsn": "0/16B3780"}
```

**Response:** `200 OK`
```json
{
  "name": "orders-cdc",
  "status": "running",
  "spec": { ... },
  "ops": {
    "uptime_seconds": 3600.5,
    "dlq_entries": 0,
    "sink_errors": {},
    "checkpoints": [
      {"sink_id": "kafka-primary", "position": {"file": "mysql-bin.000005", "pos": 12345}, "age_seconds": 0.3}
    ]
  }
}
```

**Errors:**
- `404 Not Found` - Pipeline doesn't exist

### Saved pipelines

The server saves each pipeline that the API creates or changes in the state store (`pipelines.v1`), with its run state (running, paused or stopped). It also saves the run state of the pipelines from the config file (`--config`), but not their spec: the config file holds it. At each start, and on a standby that takes over, the server starts the config file's pipelines and then the saved pipelines, each in its saved run state. A paused pipeline is registered paused without starting: it makes no connection to its source or sinks (no replication slot is created) until it is resumed, and a resume starts it, so a source or sink problem shows then. A stopped pipeline is registered without starting.

- A change is saved before it is applied. If the state store cannot save it, the call fails and nothing changes.
- A saved pipeline that cannot start (for example, a secret that does not resolve) stays stopped. Its `restore_error` field says why. Resume it after the cause is fixed, or delete it.
- A pipeline from the config file cannot be deleted through the API (`409 config_managed`): the next start would bring it back. Remove it from the config file.

<a id="overlays"></a>**Patches of a config file pipeline (overlays).** A patch of a pipeline from the config file is saved as an overlay: the difference from the config file spec to the patched spec. The config file's own values (and its inline secrets) do not go to the state store. At each start the server applies the overlay to the config file spec. `GET /pipelines/{name}` shows the overlay as `overlay.fields` (the fields it sets, never the values), `overlay.base_digest` (the config file spec it was made on) and `overlay.file_digest` (the config file spec of this server). A patch back to the config file values removes the overlay. A change that a patch cannot express on the config file spec (a list that gets shorter) returns `409 overlay_unrepresentable`: change the config file instead.

<a id="holds"></a>**Held pipelines.** In these cases a pipeline from the config file does not start. It is registered stopped with a `hold` (`code`, `message`), and `/ready` returns `503` until an operator acts. Resume, pause and patch return `409` with the hold code. The other pipelines start normally.

| `hold.code` | Cause | Action |
|---|---|---|
| `config_drift` | The config file spec changed under an overlay (`base_digest` is not `file_digest`). Secret values are not part of the digest, so a rotated password is not a change. | `POST /pipelines/{name}/rebase` applies the overlay to the new config file spec. `POST /pipelines/{name}/reset` removes the overlay. |
| `config_overlay_invalid` | The overlay does not apply to the config file spec. | `POST /pipelines/{name}/reset`. |
| `config_name_conflict` | The config file has the name of a pipeline that the API saved. Neither starts. | `POST /pipelines/{name}/reset` deletes the saved API pipeline and runs the config file spec. To keep the saved one, remove the name from the config file and restart. |

`reset` and `rebase` save the change first, then run the result in the saved run state (a paused pipeline stays paused). Both run the retained-state check of a patch first: a spec that the retained state does not accept returns `409` (for example `RETAINED_STATE_INCOMPATIBLE`) and nothing changes. `reset` of a pipeline with no overlay and no hold changes nothing. Both return `409` for a pipeline that the API made, and `rebase` returns `409` when there is no overlay.

**Secrets in a saved spec.** The state store does not keep a secret in clear text by default. A create or patch whose spec holds a secret inline (a password in a DSN or URI, `password`, `token`, an inline Kafka `sasl.password`, an S3 key) returns `400` with the code `INLINE_SECRET`. The message names each field and how to override. Give those fields as [secret references](secrets.md) instead, or add `?unsafe_store_secrets=true` to the request to save them in clear text in the state store. Each such call logs a warning with the field names (never the values), the saved record lists the fields, and the gauge `deltaforge_pipelines_with_stored_secrets` counts these pipelines. The API answers still redact the values.

### Create Pipeline

```http
POST /pipelines[?unsafe_store_secrets=true]
Content-Type: application/json
```

Creates a new pipeline from a full spec, saves it, and starts it (see [saved pipelines](#saved-pipelines)).

**Request:**
```json
{
  "metadata": {
    "name": "orders-cdc",
    "tenant": "acme"
  },
  "spec": {
    "source": {
      "type": "mysql",
      "config": {
        "id": "mysql-1",
        "dsn": "mysql://user@host/db",
        "credentials": {
          "password": { "provider": "env", "location": "MYSQL_PASSWORD" }
        },
        "tables": ["shop.orders"]
      }
    },
    "processors": [],
    "sinks": [
      {
        "type": "kafka",
        "config": {
          "id": "kafka-1",
          "brokers": "localhost:9092",
          "topic": "orders"
        }
      }
    ]
  }
}
```

**Response:** `200 OK`
```json
{
  "name": "orders-cdc",
  "status": "running",
  "spec": { ... }
}
```

**Errors:**
- `409 Conflict` - Pipeline already exists
- `400 Bad Request` with code `INLINE_SECRET` - The spec holds a secret inline (see [saved pipelines](#saved-pipelines))

### Update Pipeline

```http
PATCH /pipelines/{name}[?unsafe_store_secrets=true]
Content-Type: application/json
```

The merged spec of a pipeline that the API created is saved before the pipeline restarts. The same rule for inline secrets applies as for a create.

Applies a partial update to an existing pipeline. The spec is merged, the
pipeline is restarted from its last saved checkpoint, and the new config takes
effect immediately. Only the fields present in the request body are changed —
omitted fields retain their current values.

If the pipeline is currently **stopped**, PATCH applies the new config and
restarts it from the saved checkpoint. This is the recommended way to tune
throughput settings before resuming after a planned stop.

**Request:**
```json
{
  "spec": {
    "batch": {
      "max_events": 1000,
      "max_ms": 500
    }
  }
}
```

**Response:** `200 OK`
```json
{
  "name": "orders-cdc",
  "status": "running",
  "spec": { ... }
}
```

**Errors:**
- `404 Not Found` - Pipeline doesn't exist
- `400 Bad Request` - Invalid field value or name mismatch in patch
- `400 Bad Request` with code `INLINE_SECRET` - The merged spec holds a secret inline
- `409 Conflict` with code `overlay_unrepresentable` - The pipeline comes from the config file, and the change cannot be saved as an [overlay](#overlays)
- `409 Conflict` with the hold code - The pipeline is [held](#holds)

### Pause Pipeline

```http
POST /pipelines/{name}/pause
```

Suspends event processing while keeping the source connection alive. No new
events are consumed from the binlog/WAL. Resume restarts processing from
exactly where it paused — no events are missed.

**Response:** `200 OK`
```json
{
  "name": "orders-cdc",
  "status": "paused",
  "spec": { ... }
}
```

### Resume Pipeline

```http
POST /pipelines/{name}/resume
```

Resumes a paused or stopped pipeline.

- **From paused**: restarts event processing immediately; the source connection was kept alive. A pipeline restored paused after a restart or takeover has no connection yet: the resume starts it like a stopped pipeline.
- **From stopped** — reconnects to the source and replays from the last saved checkpoint; any events written to the binlog/WAL while stopped are replayed in order.
- **From failed**: restarts it like a stopped pipeline. A resume never acknowledges or resolves its incidents: an `unclassified_failure` is resolved (`pipeline_recovered`) only once the restarted pipeline has reached verified running (the source finished its startup checks and opened its stream while the coordinator runs and nothing has failed).

**Response:** `200 OK`
```json
{
  "name": "orders-cdc",
  "status": "running",
  "spec": { ... }
}
```

### Stop Pipeline

```http
POST /pipelines/{name}/stop
```

Gracefully stops a pipeline: flushes in-flight events, saves the binlog/WAL
checkpoint, and disconnects from the source. The pipeline remains in the
registry and can be resumed with `POST /pipelines/{name}/resume` or by
issuing a `PATCH` with updated config.

Use stop (rather than delete) when you intend to restart the pipeline later —
for example, before a planned maintenance window or when tuning config for a
backlog drain.

**Response:** `200 OK`
```json
{
  "name": "orders-cdc",
  "status": "stopped",
  "spec": { ... }
}
```

### Delete Pipeline

```http
DELETE /pipelines/{name}
```

Permanently removes a pipeline from the runtime. Use `stop` first if you may
want to restart the pipeline later. Delete stops the source and then removes,
in order, exactly these records:

1. the pipeline's replay incarnation;
2. every per-sink checkpoint of its source id (`{source_id}::sink::*`);
3. its sinks' destination ownership records;
4. the source-id claim.

Each step fails closed: if one fails, the delete fails, the source id stays
locked, and the delete can be retried.

**Delete removes nothing else.** Other retained records of the source id or the
pipeline name may remain in the state store or on the source server and may be
read again by a later pipeline with the same source id (or name):

- **Identity:** the source's recorded server identity (failover identity) and,
  for PostgreSQL, its continuity record (system identifier, database, timeline).
- **Lineage:** the source lineage record and the schema history recorded under
  it; for MySQL, its activation records and barriers.
- **Continuity:** a checkpoint in the older aggregate format (`{source_id}`,
  without `::sink::`), and for PostgreSQL the replication slot with its
  confirmed position, its slot ownership record and the publication (Delete
  drops neither the slot nor the publication).
- **Snapshot:** the snapshot generation record and its plan; a completed
  generation can make a later pipeline stream without snapshotting, from the
  retained position.
- **By pipeline name:** DLQ entries, incident records and their recovery state.

So Delete does **not** guarantee that a later pipeline with the same source id
starts fresh. To start fresh, use a new source id (see
[Restarts and recreating a pipeline](#restarts-and-recreating-a-pipeline)).

Delete works only on a pipeline that is registered in the running server. See
[Restarts and recreating a pipeline](#restarts-and-recreating-a-pipeline) for a
pipeline that is no longer registered after a restart.

**Response:** `204 No Content`

**Errors:**
- `404 Not Found` - Pipeline doesn't exist

### Restarts and recreating a pipeline

**Pipelines created through the API are not restored when the server
restarts.** Only pipelines from the `--config` file are created at startup.
Their retained state stays in the state store: the per-sink checkpoints, the
source-id claim, the destination ownership records and the schema history.

**Recreating is the restart mechanism.** Creating a pipeline again with the
same name and the same source id resumes from the retained checkpoints, as an
ordinary restart would. It does **not** start fresh, does **not** snapshot, and
does **not** backfill tables newly selected by the spec: they are captured only
from the resume position on.

- **The retained state is adopted only by a compatible spec.** The first start
  of a source id records a binding: the spec fields its retained state depends
  on (tenant, name, source selection and contract, processing, delivery policy,
  sink ids, destinations and contracts), without credentials. Every later
  create and PATCH is compared with it before anything is claimed, stopped or
  written. A difference is refused with `409 RETAINED_STATE_INCOMPATIBLE`,
  naming each differing field with its recorded and new value. Operational
  settings (batching, timeouts, journal limits, metrics, snapshot knobs,
  source tuning such as proof bounds, decode workers and cache bounds,
  labels) and credentials may change. A source id that holds retained state
  but no binding (written before this release, or a PostgreSQL slot or S3
  durable HEAD left by earlier use) is refused with `409
  RETAINED_STATE_UNBOUND` until it is adopted (below). When whether retained
  state exists cannot be determined (the state store, the source server or the
  bucket cannot be read), the start is refused with `503
  RETAINED_STATE_UNDETERMINED`.
- **PATCH cannot change `source.id`** (`400`): a new source id is a new source
  lifecycle; create a new pipeline.
- **Unclassified endpoint parameters are rejected** (`400`): query parameters
  of HTTP, Elasticsearch, NATS and S3 endpoints, HTTP headers other than
  `Authorization`, `Proxy-Authorization`, `Cookie`, `Content-Type` and
  `Content-Encoding`, Kafka `client_conf` keys outside the built-in lists,
  unclassified Redis and ClickHouse URL parameters, and a header or
  `client_conf` key supplied through `secret_refs` unless it is a credential.
  Any of these could select a tenant or destination, so none is left out of
  the comparison.
- **A different pipeline name with the same source id is refused** (`409
  Conflict`) while the claim is held.
- **A client that exits without `DELETE`** (crash, `SIGKILL`) leaves the
  claim, the checkpoints and the ownership records in place. They are adopted by
  the next create with the same name, source id and a compatible spec,
  including after a server restart.
- **The binding outlives DELETE while retained state remains.** DELETE removes
  it only when none of the state listed under
  [Delete Pipeline](#delete-pipeline) remains (and no PostgreSQL slot or S3
  durable HEAD is found); otherwise a later create with the same source id must
  match it, or use a new source id.

**Adopting retained state written before bindings existed** (once per source
id, with the server stopped):

```bash
deltaforge state-binding adopt --spec pipeline.yaml            # dry run
deltaforge state-binding adopt --spec pipeline.yaml --apply --expect-proof <digest>
```

The dry run lists the retained state found, what it verified against the spec
(sink ids against checkpoint keys, the pipeline name against the claim, the
tenant against the lineage record, the snapshot generation against the table
patterns, the PostgreSQL slot owner against the slot, database and pipeline),
refuses any mismatch, and prints the binding and a proof digest. The apply
writes the binding only if the store still produces that proof, and audits
it.

**To start fresh:**

- Use a **new source id**. No checkpoint, snapshot or continuity record is
  retained for it, so the pipeline starts as a first start and snapshots
  according to `snapshot.mode`. For PostgreSQL, also use a new `slot` name: the
  slot is named in the config, not derived from the source id, and an existing
  slot is reused from its confirmed position. With those source prerequisites
  met, this is the only supported way to start the source fresh.
- **A new source id does not clear external destinations.** Data already
  delivered stays in Kafka topics and other destinations. A ClickHouse or
  Elasticsearch sink writes only to a table or index it created, so a fresh
  pipeline pointed at one created by an earlier pipeline is refused; point it
  at a new table or index, or
  clear the old one yourself (see
  [ClickHouse](sinks/clickhouse.md#destination-ownership-and-fencing) and
  [Elasticsearch](sinks/elasticsearch.md#destination-ownership-and-fencing)).
- `DELETE` followed by a create with the same source id is **not** a fresh
  start: Delete removes only the records listed under
  [Delete Pipeline](#delete-pipeline), and the retained identity, lineage,
  continuity and snapshot records may still be read. After a server restart the
  pipeline is not registered, so `DELETE` returns `404`; recreating it in order
  to delete it resumes it from its retained checkpoints.
- To copy a source's data again while keeping its checkpoints, use the
  [`resnapshot` recovery operation](recovery.md#resnapshot).

---

## Schema Management

### List Database Schemas

```http
GET /pipelines/{name}/schemas
```

Returns all tracked database schemas for a pipeline. These are the schemas
loaded directly from the source database.

**Response:** `200 OK`
```json
[
  {
    "database": "shop",
    "table": "orders",
    "column_count": 5,
    "primary_key": ["id"],
    "fingerprint": "sha256:a1b2c3d4e5f6...",
    "registry_version": 2
  },
  {
    "database": "shop",
    "table": "customers",
    "column_count": 8,
    "primary_key": ["id"],
    "fingerprint": "sha256:f6e5d4c3b2a1...",
    "registry_version": 1
  }
]
```

### Get Schema Details

```http
GET /pipelines/{name}/schemas/{db}/{table}
```

Returns detailed schema information including all columns.

**Response:** `200 OK`
```json
{
  "database": "shop",
  "table": "orders",
  "columns": [
    {
      "name": "id",
      "column_type": "bigint(20) unsigned",
      "data_type": "bigint",
      "nullable": false,
      "ordinal_position": 1,
      "default_value": null,
      "extra": "auto_increment",
      "is_primary_key": true
    },
    {
      "name": "customer_id",
      "column_type": "bigint(20)",
      "data_type": "bigint",
      "nullable": false,
      "ordinal_position": 2,
      "default_value": null,
      "extra": null,
      "is_primary_key": false
    }
  ],
  "primary_key": ["id"],
  "fingerprint": "sha256:a1b2c3d4..."
}
```

---

## Schema Sensing

Schema sensing automatically infers schema structure from JSON event payloads.
This is useful for sources that don't provide schema metadata or for detecting
schema evolution in JSON columns.

### List Inferred Schemas

```http
GET /pipelines/{name}/sensing/schemas
```

Returns all schemas inferred via sensing for a pipeline.

**Response:** `200 OK`
```json
[
  {
    "table": "orders",
    "fingerprint": "sha256:abc123...",
    "sequence": 3,
    "event_count": 1500,
    "stabilized": true,
    "first_seen": "2025-01-15T10:30:00Z",
    "last_seen": "2025-01-15T14:22:00Z"
  }
]
```

| Field | Description |
|-------|-------------|
| `table` | Table name (or `table:column` for JSON column sensing) |
| `fingerprint` | SHA-256 content hash of current schema |
| `sequence` | Counts the evolutions seen since this process started. It starts again after a restart or a takeover |
| `event_count` | Total events observed |
| `stabilized` | Whether schema has stopped sampling (structure stable) |
| `first_seen` | First observation timestamp |
| `last_seen` | Most recent observation timestamp |

### Get Inferred Schema Details

```http
GET /pipelines/{name}/sensing/schemas/{table}
```

Returns detailed inferred schema including all fields.

**Response:** `200 OK`
```json
{
  "table": "orders",
  "fingerprint": "sha256:abc123...",
  "sequence": 3,
  "event_count": 1500,
  "stabilized": true,
  "fields": [
    {
      "name": "id",
      "types": ["integer"],
      "nullable": false,
      "optional": false
    },
    {
      "name": "metadata",
      "types": ["object"],
      "nullable": true,
      "optional": false,
      "nested_field_count": 5
    },
    {
      "name": "tags",
      "types": ["array"],
      "nullable": false,
      "optional": true,
      "array_element_types": ["string"]
    }
  ],
  "first_seen": "2025-01-15T10:30:00Z",
  "last_seen": "2025-01-15T14:22:00Z"
}
```

### Export JSON Schema

```http
GET /pipelines/{name}/sensing/schemas/{table}/json-schema
```

Exports the inferred schema as a standard JSON Schema document.

**Response:** `200 OK`
```json
{
  "$schema": "http://json-schema.org/draft-07/schema#",
  "title": "orders",
  "type": "object",
  "properties": {
    "id": { "type": "integer" },
    "metadata": { "type": ["object", "null"] },
    "tags": {
      "type": "array",
      "items": { "type": "string" }
    }
  },
  "required": ["id", "metadata"]
}
```

### Get Sensing Cache Statistics

```http
GET /pipelines/{name}/sensing/stats
```

Returns cache performance statistics for schema sensing.

**Response:** `200 OK`
```json
{
  "tables": [
    {
      "table": "orders",
      "cached_structures": 3,
      "max_cache_size": 100,
      "cache_hits": 1450,
      "cache_misses": 50
    }
  ],
  "total_cache_hits": 1450,
  "total_cache_misses": 50,
  "hit_rate": 0.9667
}
```

### Promote a Document Schema

```http
POST /pipelines/{name}/sensing/schemas/{table}/{column}/promote
```

Promotes the candidate schema of the document key `{table}:{column}` (for
example `shop.orders` and `payload`) to its next promoted version. The body is
optional: `{"schema": {...}}` promotes that schema (the
[promoted subset](schemasensing.md#promoted-schemas)) instead of the candidate.

**Response:** `200 OK`
```json
{
  "key": "shop.orders:payload",
  "sequence": 2,
  "fingerprint": "5d41...",
  "schema": {"type": "object", "fields": {"id": {"type": "integer", "required": true}}},
  "from_version": 1767225600123457,
  "promoted_at_ms": 1767225601000,
  "by": "operator"
}
```

The same schema as the latest version is not stored again: the latest version is
returned.

**Errors:**
- `400 Bad Request` - the body or its schema is invalid
- `404 Not Found` - no candidate for the key (and no schema given), or sensing is off
- `409 Conflict` - no event was sensed since the pipeline started (try again once events flow)

### List Promoted Schemas

```http
GET /pipelines/{name}/sensing/promoted
```

Returns every document key with its latest promoted version (the objects above).

### Get the Versions of a Document Key

```http
GET /pipelines/{name}/sensing/schemas/{table}/{column}/versions
```

Returns every promoted version of the key, oldest first.

### List Schema Change Records

```http
GET /pipelines/{name}/sensing/changes?since=0&limit=100
```

Returns the kept change records after `since` (exclusive; default 0), at most
`limit` (default 100, at most 1000), oldest first:

```json
[{"seq": 12, "at_ms": 1798900000000, "key": "shop.orders:attrs",
  "kind": "promoted", "old_fingerprint": null, "new_fingerprint": "9f2c...",
  "sequence": 1, "diff": {"added": ["$", "$.size"], "removed": [], "retyped": []}}]
```

---

## Dead Letter Queue

See the [DLQ page](dlq.md) for full documentation.

### Peek DLQ Entries

```http
GET /pipelines/{name}/journal/dlq?limit=50&sink_id=kafka-primary&error_kind=serialization
```

Returns DLQ entries (oldest first). All query params are optional. `sink_id` and `error_kind` search the whole queue; `limit` applies to the matching entries.

### DLQ Count

```http
GET /pipelines/{name}/journal/dlq/count
```

**Response:** `200 OK`
```json
{"count": 42}
```

### Acknowledge DLQ Entries

```http
POST /pipelines/{name}/journal/dlq/ack
Content-Type: application/json

{"up_to_seq": 42}
```

Permanently removes entries from the head up to the given sequence number.

**Response:** `200 OK`
```json
{"acked": 12}
```

### Purge DLQ

```http
DELETE /pipelines/{name}/journal/dlq
```

**Response:** `200 OK`
```json
{"purged": 42}
```

---

## Table Snapshots

A table job copies some of a source's tables again while the pipeline keeps streaming (see [On-demand table snapshots](snapshots.md#on-demand-table-snapshots)).

### Queue a Table Job

```
POST /pipelines/{name}/sources/{source}/snapshots
```

```json
{ "tables": ["public.orders", "public.customers"], "request_id": "rebuild-2026-12-06" }
```

Answers `202 Accepted` with the job record. Each table is `schema.table` (PostgreSQL), `database.table` (MySQL, MariaDB) or `database.collection` (MongoDB) and must be captured by the source (its `tables` patterns, or `collections` for MongoDB); otherwise `400`. `request_id` is optional: a request repeated with the same id answers the job it created instead of queuing another.

`resync` (optional) names sinks that resync their target tables with the job: `{"tables": ["public.orders"], "resync": ["replica"]}`. Each must be a `postgres` or `mysql` sink of the pipeline (otherwise `400`). The sink upserts the job's rows into the existing target table, records the key of every row the job and the stream write to it during the job, and, when every row was copied, deletes the target rows whose key it did not record (see [PostgreSQL sink](sinks/postgres.md#resync-a-table) and [MySQL sink](sinks/mysql.md#resync-a-table)). A cancelled job deletes nothing. A signal asks for the same with `resync` in its `data`.

### List Table Jobs

```
GET /pipelines/{name}/sources/{source}/snapshots
```

The source's jobs in number order (the last 100 finished jobs are kept).

### Get a Table Job

```
GET /pipelines/{name}/sources/{source}/snapshots/{id}
```

A job's `state`: `queued`, `running`, `copied` (every row emitted, waiting for the sinks), `done`, `cancelled` or `failed` (`error` says why); `rows`; `origin` (`rest`, `signal_table`, `signal_message`).

### Cancel a Table Job

```
POST /pipelines/{name}/sources/{source}/snapshots/{id}/cancel
```

A queued job is cancelled at once; a running one stops after its current chunks (rows already emitted stay emitted). A finished job answers `409`.

## Checkpoint Inspection

### Get Checkpoints

```http
GET /pipelines/{name}/checkpoints
```

Returns per-sink checkpoint positions and ages.

**Response:** `200 OK`
```json
[
  {"sink_id": "kafka-primary", "position": {"file": "mysql-bin.000005", "pos": 12345}, "age_seconds": 0.3},
  {"sink_id": "redis-cache", "position": {"file": "mysql-bin.000005", "pos": 11000}, "age_seconds": 2.1}
]
```

---

## Incidents

A pipeline that stops (or cannot do something safely) records an **incident**: a structured description with a stable `reason_code`, `retryability`, `safety_state` (`halted_safe`, `halted_uncertain`, `running_degraded`), allow-listed `evidence`, `recommended_actions` and an `explanation` generated from them. Incidents never contain error text, DSNs, SQL or row values. The same condition is the same incident across retries and restarts (its `occurrences` grow); a later independent occurrence is a new one.

Lifecycle: `open` -> `acknowledged` -> `resolved`. Acknowledging means an operator has seen it; the incident stays open, keeps blocking the pipeline and readiness, and is resolved only by a verified check (or a future recovery operation). Every transition is recorded in an audit log, including `reclassified`: the same condition raised again with another retryability or safety state (an automatic retry that exhausted its budget now needs an operator) updates the incident rather than opening a new one. A pipeline keeps at most 63 open incidents individually; beyond that one `incident_overflow` incident counts the rest by reason code (blocking ones first).

Reason codes:

| `reason_code` | Raised when | Safety | Resolved by |
|---|---|---|---|
| `pg_different_cluster` | A PostgreSQL source reaches another cluster (or a replaced database); refused before anything is recorded or streamed | `halted_safe` | `lineage_verified`: a later start verifies the source's own server |
| `pg_continuity_unproven` | A PostgreSQL resume position cannot be shown to continue on the server, checked before every `START_REPLICATION` on the session that then streams (see [promotion continuity](failover.md#postgresql-promotion-continuity)). Classes: `slot_missing`, `slot_invalidated`, `wal_lost`, `slot_beyond_checkpoint`, `slot_not_persistent_logical`, `unknown_slot_position`, `timeline_not_descended`, `switch_before_checkpoint`, `switch_before_read_position`, `checkpoint_chain_mismatch` (the checkpoint belongs to another continuity chain, to a transition the record never proved, carries a partial stamp, or predates a recorded transition without being the position it was proven at; evidence carries both chain ids and transitions; recommended: inspect, re-snapshot), `slot_not_synced`, `failover_unsupported_version`, `timeline_unrecorded`, `server_in_recovery` (retried for up to 2 min as `auto_retry`, then `operator_action`; route the source to the writable primary), `wal_behind_checkpoint`, or unknown (`unknown_unreachable`: retried for up to 2 min, during which the incident is open as `auto_retry`, then the same incident becomes `operator_action` when the source stops, or is resolved as `operation_cancelled` when the pipeline is stopped on purpose; `unknown_query_failed`: a server error answer, `operator_action` at once). Evidence includes the recorded and live timelines, the switch point, the slot positions, the WAL flush and read positions; replication never opens | `halted_safe` | `position_verified`: a later start verifies the position |
| `pg_failover_slot_unavailable` | A PostgreSQL 17+ replication slot is not a failover slot: the source keeps streaming on the current primary, but a promotion would stop it (`slot_not_synced`). Recommended action `enable_failover_slot` | `running_degraded` | `failover_slot_verified`: a later stream proves the slot is a failover slot |
| `pg_catalog_visibility_unproven` | A PostgreSQL catalog read could not be proven to reach the node and live walsender of the stream (the slot held by the stream's own session, its nonce, its database) at or past the commit position of the transaction being decoded, within 30 seconds; classes include `server_in_recovery`, `slot_not_held_by_stream`, `walsender_nonce_mismatch`, `behind_target`, `catalog_unreachable`. Nothing read from that session is used. Not raised when the failure is the stream's own end (`catalog_unreachable` or `slot_not_held_by_stream` after the walsender stopped, for example a server restart or a killed walsender, and no other session holds the slot): the source reconnects instead, as soon as the stream's end is seen rather than after the 30 seconds, and counts it in `deltaforge_pg_dead_stream_reconnects_total` | `halted_safe` | a later start whose catalog reads are proven |
| `pg_annotation_unavailable` | A capture-time catalog annotation of a PostgreSQL table could not be recorded. Rows and event schemas are unaffected | `running_degraded` | `annotation_recorded`: a later annotation of that table is recorded |
| `pg_table_unsupported` | A tracked PostgreSQL table uses an unsupported feature, for example a stored generated column (`stored_generated_column`), or a pipeline whose sinks need complete rows captures a table with TOAST-capable columns without `REPLICA IDENTITY FULL` (`toast_without_full_identity`, checked before streaming and again at each Relation message; evidence: the first table and `blocking_count`, the number of tables; the source log names each table with its `ALTER TABLE ... REPLICA IDENTITY FULL` statement); the source stops before that table's next row | `halted_safe` | a later start after the table is excluded or changed |
| `pg_publication_changed` | The source's publication is not registered, changed since the registration the source accepted (`changed`), was re-registered without a maintenance decision (`reregistered`), awaits a re-snapshot (`resnapshot_pending`), or the stream would start before the registration (`retained_wal`); the source stops before streaming | `halted_safe` | the publication maintenance procedure (`pg-publication-maintenance`) |
| `pg_message_too_large` | A PostgreSQL replication message is larger than the source's `max_message_bytes`. The session is abandoned without a reconnect and the checkpoint stays before the message's transaction. Evidence: `message_bytes`, `message_limit`, `source_id` (never the payload) | `halted_safe` | `pipeline_recovered`: restart with a raised `max_message_bytes` |
| `mongodb_history_lost` | A MongoDB source's resume position is no longer in the oplog (server error `ChangeStreamHistoryLost`). Nothing was emitted past the checkpoint, but the changes after it are gone from the server. Evidence: `source_id`, `reason_class` | `halted_safe` | `pipeline_recovered`: run `resnapshot` (the stream starts at the current position and the collections are copied again), and size the oplog above the longest stop |
| `mongodb_image_missing` | A MongoDB change has no post-image (or no required pre-image): the collection's `changeStreamPreAndPostImages` is off, or the image expired. No event of it was emitted. Evidence: `source_id`, `table` (when known), `reason_class` | `halted_safe` | `pipeline_recovered`: turn on `changeStreamPreAndPostImages` for the collection, then run `resnapshot` (the stream starts at the current position and the collections are copied again) |
| `mongodb_collection_renamed` | A MongoDB collection was renamed into the selected collections: the source cannot know its documents. Evidence: `source_id`, `table`, `reason_class` | `halted_safe` | `pipeline_recovered`: run `resnapshot` (the stream starts at the current position and the collections are copied again) |
| `mongodb_lineage_changed` | A MongoDB source reached another replica set or sharded cluster than its checkpoint's. Nothing was emitted. Evidence: `source_id`, `reason_class` | `halted_safe` | `pipeline_recovered`: point the source at the original deployment, or start under a new source id |
| `mongodb_duplicate_id` | Two documents of a sharded MongoDB collection have the same `_id` on different shards; the copy cannot tell them apart, and no row of the chunk was emitted. Evidence: `source_id`, `table`, `reason_class` | `halted_safe` | `pipeline_recovered`: make each `_id` unique across the shards, then run `resnapshot` |
| `pg_publication_enforcement` | The database's publication enforcement is missing or was tampered with; changes between the tampering and this check are outside the guarantee | `halted_safe` | restore enforcement through the maintenance procedure |
| `mysql_gtid_position_unavailable` | The MySQL resume position is not available: `purged`, `not_executed`, `binlog_missing`, or unknown (as above) | `halted_safe` | `position_verified` |
| `mysql_capture_contention` | A MySQL schema capture could not complete within its attempts: an activation window's within `proofs.capture_wait_secs` on three attempts, or a row's own capture while schema changes of its table kept landing inside every attempt for 30 s. Captures take no lock on the server. Classes: `capture_wait` (no capture slot, or transactions still committing on the server after the reads), `relevant_ddl`, and `lock_wait_timeout` or `deadlock` should the server return one. Evidence: the first `table`, `blocking_count` (the number of tables), `attempts`, `checkpoint_position`. Nothing of the window was emitted and the checkpoint stays before it; retried automatically by a restart | `halted_safe` | `pipeline_recovered`: the restarted pipeline reaches verified running |
| `state_item_too_large` | A new state item (a registry entry or an activation record) is larger than the store's 16 MiB item limit; the store refused it before writing anything of its batch. Evidence: `table`, `state_bytes`, `state_limit`, `key_digest` (a SHA-256 of the item's namespace and key), `checkpoint_position`. Nothing of the window was emitted and the checkpoint stays before it; an operator must act | `halted_safe` | `pipeline_recovered`: the restarted pipeline reaches verified running |
| `mysql_table_state_too_large` | A MySQL table's state from capture through commit (its schema, history and writes) is larger than the 64 MiB per-table limit, so no activation window can admit it. Evidence: `table`, `state_bytes`, `state_limit`, `checkpoint_position`. Raised when the table is reached as a window's table; nothing of the window was emitted and the checkpoint stays before it; an operator must act | `halted_safe` | `pipeline_recovered`: the restarted pipeline reaches verified running |
| `mysql_control_plane_saturated` | A MySQL schema capture (an activation window's, a failover drift check's, or a DDL's forward proof) got no control-plane connection within its wait: the process budget (`--max-mysql-control-connections`) or the source's pool (`proofs.control_connections`) stayed full. Class: the bound that stayed full, `runner` or `source`. Evidence: the first `table`, `blocking_count` (the number of tables), `checkpoint_position`. Nothing that needed the capture was emitted or recorded and the checkpoint stays before it; retried automatically by a restart | `halted_safe` | `pipeline_recovered`: the restarted pipeline reaches verified running |
| `mysql_timeline_too_large` | A MySQL table's activation timeline (its records and the barriers that apply to it) holds more than 100,000 records or 64 MiB, so it is never loaded whole and the table's rows cannot be decoded. Evidence: `table`, `key_digest` (of the table's activation stream key), `state_limit`, and `read_items`/`state_bytes` when the timeline was read whole. Nothing of the table's rows was emitted and the checkpoint stays before them; an operator must act | `halted_safe` | `pipeline_recovered`: the restarted pipeline reaches verified running |
| `mysql_forward_proof_unavailable` | A MySQL DDL's forward proof (the capture of a tracked table's new shape and the scan since the DDL) could not be completed. While a transient failure is retried in place (capture budget exhausted, deadlock, connection failure; at most 4 attempts within 120 s) the incident is open as `auto_retry`; when the retries are exhausted, or at once for an authentication or authorization failure, the source stops on it as operator action. Class: the last failure (`capture_wait`, `lock_wait_timeout`, `deadlock`, `transport`, `read`, `not_reached`, `deadline`, `authentication`, `authorization`). Evidence: the first `table`, `blocking_count` (tables not proven), `attempts`, `checkpoint_position`. Nothing after the DDL was emitted and the checkpoint stays before it; a restart replays the DDL and proves it again. A retry that ends otherwise is withdrawn as `operation_cancelled`, its class naming why (`ended_deferred`, `ended_cancelled`, `ended_by_lineage`, `ended_by_mysql_control_plane_saturated`, `ended_by_store`) | `halted_safe` | `forward_proof_bound` when a retry proves every table; otherwise `pipeline_recovered`: the restarted pipeline reaches verified running |
| `mysql_snapshot_anchor_refused` | A MySQL snapshot's anchor was refused on every attempt for at least 30 s and three attempts: each time, a statement that can change the snapshot's plan (a table the patterns match created, dropped, renamed or altered, a statement on a database they can match, or one no table can be attributed to) ran between the anchor's two status reads, so the live re-read of the plan may have missed it. Class: `snapshot_plan_ddl`. Evidence: `attempts`, `schema_change` (the last such statement), `checkpoint_position` (the last attempt's anchor). No row was read and no lock was taken on the source; a restart takes the anchor again | `halted_safe` | `pipeline_recovered`: the restarted pipeline reaches verified running |
| `mariadb_snapshot_anchor_refused` | A MariaDB point-in-time snapshot's anchor was refused on every attempt. Class `commit_block_timeout`: commits could not be blocked within 5 s (`BACKUP STAGE BLOCK_COMMIT`; another backup or a long commit held them) on three attempts. Class `snapshot_plan_ddl`: for at least 30 s and three attempts, a statement that can change the snapshot's plan (a table the patterns match created, dropped, renamed or altered, a statement on a database they can match, or one no table can be attributed to) is in the binlog between the GTID position read before the plan check and the anchor (the binlog position under the commit block), so the live re-read of the plan may have missed it. Evidence: `attempts`, `reason_class`, `schema_change` (what refused the last attempt), `checkpoint_position` (a GTID position). No row was read; a restart takes the anchor again. | `halted_safe` | `pipeline_recovered`: the restarted pipeline reaches verified running |
| `mysql_table_registry_too_large` | A MySQL table's registration needs more reads than one plan allows (16,384; for example thousands of lineages), so no activation window can admit it. Evidence: `table`, `read_items`, `state_limit`, `checkpoint_position`. Nothing of the window was emitted and the checkpoint stays before it; an operator must act | `halted_safe` | `pipeline_recovered`: the restarted pipeline reaches verified running |
| `snapshot_requirement_unmet` | A snapshot strategy needs a source setting the server does not have: MySQL `online` needs `gtid_mode = ON` and `binlog_row_image = FULL`. Evidence: `reason_class` (the strategy), `setting`, `setting_value` (what the server has), `required_value`. Checked when an online generation starts or resumes, before any row is read | `halted_safe` | `pipeline_recovered`: the restarted pipeline reaches verified running |
| `schema_drift_blocked` | `on_schema_drift = halt` stopped at a schema change of a table | `halted_safe` | `schema_accepted`: that table is accepted at its first use in a later run (unchanged schema, or an adapt reload) |
| `sink_ack_uncertain` | An S3 durable publish whose HEAD update response was lost and HEAD could not be reread (a Kafka transaction commit whose outcome stays unknown stops the pipeline as `unclassified_failure` until an operator recovery path exists) | `halted_uncertain` | Only a read of exactly that boundary, never a later batch: at the start of a later run the sink rereads the HEAD object the incident names (`object_key`, `expected_generation` = epoch, seq and entry the update was conditioned on, `content_identity`) and resolves it as `sink_boundary_committed` (HEAD's chain holds the proposed entry at the proposed seq) or `sink_boundary_absent` (the complete, integrity-checked chain back to the conditioned generation holds another entry there, or HEAD is still at that generation). A truncated, compacted, corrupt or unreadable history leaves it open |
| `source_decode_failed` | A source value cannot be decoded exactly by its column's declared type (undecodable bytes for the column's character set, a MySQL ENUM index 0 or one beyond the definition, a SET bit outside the definition, a PostgreSQL value that does not parse under the pinned session, an unchanged TOAST value outside an update). Evidence: `table`, `column`, `source_type`, never the value. The source stops before the transaction: with transaction-aligned batching (the default) none of its events is delivered, and the checkpoint stays before it | `halted_safe` | `pipeline_recovered`: the restarted pipeline reaches verified running |
| `sink_conversion_failed` | A sink cannot represent an event's value exactly in its encoding (for example an Avro field), or the event has a column its schema version does not define. Evidence: `column`, `source_type`, `target_type`, never the value. With a DLQ that durably acknowledges the event, it is dead-lettered and the checkpoint advances past it; otherwise the pipeline stops before it | `halted_safe` | `pipeline_recovered`: the restarted pipeline reaches verified running |
| `document_contract_violated` | A document does not fit the promoted version its data contract enforces (`enforce: fail`, or `dlq` without a DLQ that kept the entry). Evidence: `document_key`, `document_path`, `expected_type`, `observed_type` (never the value). Nothing of the batch was delivered; the checkpoint stays before it. Retryability `operator_action` | `halted_safe` | `pipeline_recovered`: the restarted pipeline reaches verified running |
| `processor_failed` | A processor failed on a batch. Evidence: `processor_id`, `reason_class` (for a `wasm` processor its failure class: `err`, `trap`, `fuel`, `memory`, `timeout`, `host`; otherwise `error`). The error text is in the log only. Nothing of the batch was delivered; the checkpoint stays before it. Retryability `operator_action` | `halted_safe` | `pipeline_recovered`: the restarted pipeline reaches verified running |
| `split_transaction_failed` | A source transaction delivered in pieces (`oversized_tx: split`) could not be delivered: an exactly-once Kafka sink could not commit it as one Kafka transaction, or a piece passed `sink_batch_deadline_secs` (any sink). Evidence: `transaction_id`, `pieces` (delivered so far), `reason_class` (`timeout`: open longer than `transaction_timeout_ms`, or the deadline; `fenced`: another producer took the transactional id; `delivery`; `abort`), `attempts` (automatic restarts so far). Nothing of the transaction is visible to `read_committed` consumers; the checkpoint stays before it. Unless `fenced`, the pipeline restarts automatically (5 s, 30 s, 120 s; at most 3 times for one transaction); retryability is `operator_action` when no restart follows | `halted_safe` | `pipeline_recovered`: the restarted pipeline reaches verified running |
| `sink_schema_rejected` | A sink's Schema Registry rejected a schema as incompatible with the subject's registered versions (HTTP 409). Evidence: `subject`. Never dead-lettered; the checkpoint does not pass the event. (A registry outage is retried, not an incident of its own) | `halted_safe` | `pipeline_recovered`: the restarted pipeline reaches verified running |
| `sink_destination_conflict` | A ClickHouse table, Elasticsearch index or PostgreSQL target table the sink is about to write is not provably its own, or this writer no longer holds its fence. Classes: `marker_missing`, `marker_malformed`, `marker_unsupported_version`, `owned_by_other`, `bound_to_another_relation`, `destination_identity_mismatch`, `encoding_mismatch`, `fenced` (a server-enforced rejection: another claimer rotated the fence), `fence_malformed`, `alias_not_supported`, `destination_missing`, `unrecorded_destination`, `server_changed`, `unsupported_topology`, `fencing_unenforced`. Evidence: `sink_id`, `destination`, `relation`, `reason_class`, `bound_relation` and an `owner` digest where relevant; never row data or credentials. Never dead-lettered; the checkpoint does not advance | `halted_safe` | `pipeline_recovered`: the restarted pipeline reaches verified running |
| `target_schema_change` | A database sink's target table differs from the source table's schema version in a way the sink cannot change exactly. Classes: `possible_rename` (columns disappeared and appeared in one version of a table with rows), `unknown_default` (a column added with a default whose value in the existing rows is not known), `type_change_not_exact` (a type change that is not a widening), `change_failed` (the target database refused the change, for example a new key that the rows break), `change_inside_transaction` (MySQL target: a change that is not exact for the old rows of the same source transaction). Evidence: `sink_id`, `table`, `reason_class`, `schema_change` (the columns); never row data. No row of the new version was written; the checkpoint does not advance past the change (a MySQL target can commit the rows of the batch before the change). Change the target table as the source changed it, then resume: the sink checks the table again | `halted_safe` | `pipeline_recovered`: the restarted pipeline reaches verified running |
| `unclassified_failure` | Any other failure of a source, sink or the coordinator (cause code only) | `halted_uncertain` | `pipeline_recovered`: the restarted pipeline reaches verified running |
| `incident_overflow` | More than 63 open incidents; counts the rest by reason | | |

Conditions resolved by a verified start (`unclassified_failure`, `pg_different_cluster`, the two position reasons) are bound to a recovery generation: the same failure before the restarted pipeline reaches verified running updates the same incident; after a genuine recovery it is a new one.

Status (`GET /pipelines/{name}`, `GET /pipelines`, `/ready`) carries an `incidents` summary: `primary` (the blocking incident of a failed pipeline), `primary_final`, `blocking`, `overflow_blocking`, `durability_pending` (an incident is known but its durable write is still being retried - it is not yet auditable) and `store_unavailable`.

### List Incidents

```http
GET /pipelines/{name}/incidents
```

Every incident of the pipeline (open, acknowledged, recently resolved, and any not yet durable), with the primary incident.

### Get Incident

```http
GET /pipelines/{name}/incidents/{id}
```

**Response:** `200 OK`
```json
{
  "incident_id": "3f9c...",
  "reason_code": "unclassified_failure",
  "component": {"kind": "source", "id": "mysql"},
  "retryability": "auto_retry",
  "safety_state": "halted_uncertain",
  "cause_code": "source_connect",
  "explanation": "source mysql failed (source_connect). The pipeline stopped; this failure is not classified yet, see the logs for details.",
  "evidence": {},
  "recommended_actions": ["inspect_logs"],
  "status": {"state": "open"},
  "blocking": true,
  "occurrences": 2,
  "durable": true,
  "audit_pending": false
}
```

### Acknowledge Incident

```http
POST /pipelines/{name}/incidents/{id}/acknowledge
Content-Type: application/json

{"asserted_actor": "alice", "reason": "investigating the source outage"}
```

Moves an open incident to `acknowledged` and records the actor, the request's peer address (`origin`) and the reason in the audit log. The API has no authenticated identity yet: `asserted_actor` is recorded as caller-supplied (`actor_verified: false`). It does not change the pipeline, its source, sinks or checkpoints, and does not resolve the incident.

**Responses:** `200 OK` with the incident; `400` when a field is empty; `404` for an unknown incident; `409` when it is already resolved, or not durable yet (retry once it is).

---

## System Endpoints

### Log Level

```http
GET /log-level
```

Returns the current `RUST_LOG` value.

**Response:** `200 OK`
```json
{"level": "deltaforge=info,sources=info,sinks=info,warn"}
```

### Validate Config

```http
POST /validate
Content-Type: application/json
```

Dry-run validation of a pipeline config without creating it.

**Response:** `200 OK` — config is valid
```json
{"valid": true, "pipeline": "orders-cdc", "source_type": "mysql", "sink_count": 2}
```

**Response:** `400 Bad Request` — config has errors
```json
{"valid": false, "error": "spec: missing field `processors` at line 7 column 3"}
```

---

## Error Responses

All error responses return structured JSON:

```json
{
  "code": "PIPELINE_NOT_FOUND",
  "message": "pipeline orders-cdc not found"
}
```

| Status Code | Code | Meaning |
|-------------|------|---------|
| `400 Bad Request` | `PIPELINE_NAME_MISMATCH` | Invalid request body or name mismatch |
| `404 Not Found` | `PIPELINE_NOT_FOUND` | Resource doesn't exist |
| `409 Conflict` | `PIPELINE_ALREADY_EXISTS` | Resource already exists |
| `409 Conflict` | `RETAINED_STATE_INCOMPATIBLE` | The spec differs from the binding of the source's retained state |
| `409 Conflict` | `RETAINED_STATE_UNBOUND` | The source id holds retained state with no binding; adopt it first |
| `503 Service Unavailable` | `RETAINED_STATE_UNDETERMINED` | Whether retained state exists cannot be determined; retry once the store, source and sinks are reachable |
| `500 Internal Server Error` | `INTERNAL_ERROR` | Unexpected server error |