# Supported Deployment Envelope

This page defines the **bounded support envelope for the current DeltaForge release**: the configurations DeltaForge is validated for, what operators must provide, and what is explicitly out of scope. Anything not listed here as supported should be treated as unvalidated - test it in a disposable environment first, and talk to us before relying on it.

The delivery and correctness guarantees referenced below are defined in [Guarantees & Correctness](guarantees.md). Read that page together with this one. The release gate that decides each item's status is the [Release Checklist](https://github.com/vnvo/deltaforge/blob/main/docs/ops/release-checklist.md).

## Release scope at a glance

### Demonstrated behavior

Shown by the release's tests and gates (see the Release Checklist for the evidence):

- PostgreSQL 17 and MySQL 8.4 sources: CDC, initial snapshots, restarts and failover handling, all failing closed when a position, identity or schema cannot be proven.
- MySQL rows decoded only with the schema version proven for their position, including across DDL when that version is provable; a MySQL activation window never admits a table its capture does not contain.
- At-least-once delivery with checkpoints persisted only after the commit policy is satisfied; required sinks hold the checkpoint on failure.
- One server per state store, enforced by the store gate; serialized pipeline lifecycle.
- The SQLite state store, including survival of `SIGKILL`.
- The Kafka sink against Confluent Platform 7.5 and 7.7 without TLS, and against Apache Kafka 3.9 with TLS, a client certificate, SCRAM and OAUTHBEARER. The other sinks as covered by their suites in the release-tier gate.

### Known defect in v0.1.0-rc.1: MySQL table-ID churn

A MySQL source keeps every binlog table map it receives and never releases it, including the table maps of tables its filters exclude. MySQL can give a table a new table ID each time it evicts the table's definition and later reopens it, for example when the tables receiving writes outnumber what the server's table caches (`table_definition_cache`, `table_open_cache`) hold. Under sustained churn, DeltaForge's memory grows until the process is OOM-killed. In testing, 40,000 tables receiving writes reached a 6 GiB container limit in 13 minutes.

- This can occur within the documented 40,000-table catalog size. Exposure depends on how often MySQL evicts and reopens table definitions, not on catalog size; exceeding a configured cache size does not by itself imply a particular churn rate.
- Table filters do not remove the exposure: table maps of excluded tables are retained too.
- The growth rate depends on the change rate, how often table IDs change, and the tables' column definitions.
- Raising `table_definition_cache` and `table_open_cache` above the number of tables receiving writes is an untested mitigation, not a supported remedy.
- Sign of exposure: MySQL's `Opened_table_definitions` keeps rising while DeltaForge's memory grows.
- Workloads that can cause sustained table-ID churn should not use this release candidate until a fix is released.

### Accepted limitations

Known boundaries with an operator control, detailed below and in [Known limitations](#known-limitations):

- At-least-once delivery: consumers dedup on the event `id`.
- No automatic restart: a pipeline that stops fail-closed stays stopped until an operator restarts it.
- The REST API needs a token on an address that is not loopback; TLS on the API and metrics is optional, and the metrics endpoint needs no token by default ([Network and TLS](#network-and-tls)).
- Preflight does not cover every startup requirement ([Deployment preflight](#deployment-preflight)).
- MySQL replay across an unprovable DDL stops fail-closed.
- SQLite backup needs the WAL-safe procedure.
- Capacity guidance is a starting point, not a tested ceiling ([Capacity & Resource Envelope](capacity-envelope.md)).

### Retained-state compatibility

Recreating a pipeline with the same name and source id resumes from the state
retained for that source. Since this release that state is adopted only by a
spec compatible with the one that wrote it (Release Checklist C10): the first
start records a binding, and a later create or PATCH that differs in a
recorded field is refused before anything is claimed or written. See
[Restarts and recreating a pipeline](apireference.md#restarts-and-recreating-a-pipeline).

- **Upgrade step:** a source id with retained state from an earlier release
  is refused (`RETAINED_STATE_UNBOUND`) until it is adopted once with
  `deltaforge state-binding adopt`.
- **A pre-created PostgreSQL slot** (made by an operator before the first
  start) is retained state: that first start is refused until the slot is
  adopted or removed.
- **Selection changes refuse in both directions:** adding or removing a table
  pattern, sink or processor needs a new source id.
- **A refused `--config` pipeline stops server startup** with the refusal, as
  any start error of a configured pipeline does.

### Unqualified deployments

**Not suitable** for this release: any deployment that requires single sign-on (OIDC) on the REST API.

Not validated for this release. They may work, but they are outside the supported envelope until qualified; validate them in a disposable environment first:

- Source versions other than PostgreSQL 17, MySQL 8.4 and MariaDB 10.11, 11.4 and 11.8 (MySQL 8.0.19 or later is accepted by the code; the `mysql` source refuses MariaDB), and managed database services.
- MariaDB Galera clusters other than the one the Galera live suite runs (three nodes, MariaDB 11.4), and MariaDB catalogs larger than the MariaDB test suites use (the MySQL qualification run does not apply to MariaDB).
- MySQL catalogs, active sets and fleets larger than the MySQL qualification run (one server, 40,000 tables, one pipeline); more than a few pipelines per instance.
- The PostgreSQL state store (beta). Its qualification is deferred: the release's qualification runs use the SQLite state store and do not cover it.
- Live credential rotation and dynamic Vault database credentials.
- Sink versions other than those the release-tier gate runs.

## Build and freeze

- Pin your deployment to a specific release commit or tag rather than tracking `main`, so your environment does not drift.
- Toolchain: built with the Rust **stable** toolchain, edition **2024**. Single static binary; no JVM, no runtime GC.
- Report issues against the exact commit/tag so we can reproduce them.

## Supported versions

| Component | Validated version | Notes |
|-----------|------------------------|-------|
| PostgreSQL (source) | **17** | Logical replication (`wal_level = logical`). There is no hard server-version gate in code; other recent majors likely work but are not part of the validated envelope. Validate before relying on a different major. |
| MySQL (source) | **8.4** | Native binlog CDC. **Minimum MySQL 8.0.19**: the source refuses an older server, and MariaDB (use the `mariadb` source type), before it reads anything (its schema capture uses `VALUES ROW`, added in 8.0.19). The minimum is what the source's statements need; only 8.4 is validated. |
| MariaDB (source) | **10.11, 11.4, 11.8** | A separate `mariadb` source type: binlog CDC with MariaDB GTIDs. **Minimum MariaDB 10.11**: the source refuses an older server, and MySQL, before it reads anything. Every MariaDB live suite runs on each of the three versions. See [MariaDB](sources/mariadb.md). |
| Kafka (sink) | Tested on **Confluent Platform 7.5 and 7.7** (`cp-kafka`) | The transactional producer (`exactly_once: true`) needs a broker with transaction support (the Kafka 2.5+ protocol floor). Other broker versions and distributions are untested - validate during onboarding. |

Other sinks (Redis, NATS, HTTP, S3-compatible object storage, ClickHouse, Elasticsearch, SQS, SNS, Kinesis, Pub/Sub; Azure Event Hubs through the Kafka sink) are supported as documented on their per-sink pages; run your target versions through a disposable pipeline during onboarding.

## Topology: single owner per source

Run **one DeltaForge instance per source (per replication slot / binlog reader)**. The store gate stops a second server on the same state store, but nothing stops two instances with *different* state stores from reading the same source; single ownership of a source is enforced at the slot and producer level, not globally.

**Single-instance requirement.** For the supported single-instance deployment, run exactly **one** DeltaForge process against a given checkpoint/state store. Within one process, lifecycle operations (start, stop, delete, patch, resume) are serialized and a durable per-source-id claim rejects a second pipeline that reuses an active source id, so two pipelines can never share a source id and corrupt each other's checkpoints (checkpoints are keyed by source id). Across processes, the [store gate](#store-gate) makes a second server against the same state store refuse to start. Deploy DeltaForge as a single instance (the Helm chart's StatefulSet with `replicaCount: 1`), and do not point a second process at the same state store, except a [standby server](#standby-servers-ha) (`--standby`, or the chart's `ha.enabled`).

- **PostgreSQL**: the replication slot has durable, DeltaForge-recorded ownership. DeltaForge only drops or recreates a slot it can prove it owns, whose lineage matches, and that is inactive; a foreign, ambiguously owned, or active slot **fails closed** with remediation rather than being taken over. A slot created outside DeltaForge (no ownership record) fails closed on re-snapshot - drop it and let DeltaForge recreate it, or run `snapshot.mode = never`.
- **Kafka**: with `exactly_once: true`, a second producer using the same `transactional.id` fences the first. Fencing is a fatal error that stops the pipeline. This is a safety net, not a substitute for running a single instance.
- **MySQL**: each instance derives its replication `server_id` from the source `id`; give each source a unique `id` to avoid `server_id` collisions on the same MySQL server.
- **Failover**: for planned HA, use GTID (MySQL) and a slot-aware HA tool (for example Patroni `permanent_slots`) so the replication position survives a primary change. See [Failover Handling](failover.md).

## Deployment preflight

Before deploying a pipeline, validate its config against the live source:

```
deltaforge preflight <config-file-or-dir>      # human-readable report
deltaforge preflight <config-file-or-dir> --json   # machine-readable report
```

Preflight resolves the config's secrets and source DSN exactly as startup does, connects to the source, and runs the source checks plus local config validation. It exits non-zero (fail closed) if any check fails, so it is safe to gate a deploy on it in CI/CD.

- **PostgreSQL**: `wal_level = logical`; the publication exists and has tables; WAL-retention capacity vs estimated snapshot size. **Slot validation is mode-aware**: DeltaForge creates and owns the replication slot in every supported mode, so an absent slot on a fresh deployment is reported as informational, not a failure. An *existing* slot is checked under the same ownership rules as startup - a slot that is invalidated, WAL-lost, currently active (another consumer), or **foreign** (no matching ownership record for this server/database) fails closed.
- **MySQL**: `log_bin` on, `binlog_format = ROW`, `gtid_mode = ON`, captured tables on InnoDB, binlog retention window. No `RELOAD` privilege: nothing DeltaForge does takes a lock on the server.
- **Both**: connectivity to the source and to every sink ([connection check](#connection-check)); **source and sink credential references** are resolved (a missing/invalid secret or an inline+reference conflict fails here); commit-policy validity vs sink count; at least one sink configured; and **source ids are unique** across the supplied config(s).

Wildcard table patterns are reported as not validated per-table (server-level checks still run). The slot-ownership check requires pointing preflight at the deployment's storage backend (the same `--storage-*` flags the server uses).

### Connection check

Preflight connects to every sink endpoint, to the Schema Registry of each sink that uses one, and to Vault. It uses the TLS settings that the component uses when it runs (the `tls` block, `--tls-ca-file`, the Kafka `client_conf`). It writes no data:

| Endpoint | What preflight does |
| --- | --- |
| HTTP, ClickHouse, Elasticsearch, S3, SQS, SNS, Kinesis, Pub/Sub, Schema Registry, Vault | TCP connect and TLS handshake (TCP connect only for `http://`) |
| Redis | TCP connect and TLS handshake for `rediss://` |
| NATS | TCP connect, the server's `INFO` line, then the TLS handshake for `tls://` |
| Kafka | A metadata request with the producer's connection and security settings (TLS, SASL) |

For each endpoint, the report gives the TLS version (or `plaintext`), and the expiry of the server certificate and of the client certificate. In the JSON report these are the `endpoints` of each pipeline (`transport`, `peer_not_after`, `client_not_after` as Unix times).

A failure has a class: `unreachable`, `timeout`, `untrusted_ca`, `host_name`, `expired`, `not_yet_valid`, `client_certificate` (the server refused the client certificate, or it needs one), `authentication` (Kafka SASL), `handshake` (another TLS failure) or `config` (a bad file or URL).

- A failure of a required sink, its Schema Registry or Vault is an error. Preflight fails.
- A failure of an optional sink (`required: false`) is a warning.
- A certificate that expires in less than 14 days, or that has expired, is a warning.

When preflight runs as the deploy gate (the Helm chart's initContainer), a required sink that is down stops the pod in `Init` until the sink is available again. The pipeline cannot deliver to that sink anyway.

**Startup checks that preflight does not run.** The source checks these when it starts (and MySQL again on every reconnect) and refuses to run if one fails; preflight does not report them:

- MySQL version 8.0.19 or later, and not MariaDB.
- MySQL `log_replica_updates = ON` (or `log_slave_updates`), on every MySQL source, primary or replica.
- MariaDB 10.11 or later, `log_bin` on, `binlog_format = ROW`, `binlog_row_image = FULL` and `log_slave_updates = ON`, on every MariaDB source, primary or replica (checked again on every reconnect).
- PostgreSQL publication registration (`deltaforge pg-publication register`; see [Required privileges](#postgresql)).

## Store gate

> **Breaking change on upgrade.** Earlier releases let several processes share one PostgreSQL-backed state store. That topology now refuses to start; give each process its own store. Upgrade by stopping the old version cleanly before starting the new one; if the old process crashed instead, release its gate with `deltaforge store-gate break` as described below.

The state store carries one durable **store gate**. A DeltaForge server acquires it at startup, before it reads any schema history, and holds it until it shuts down cleanly; `deltaforge schema-migrate --apply` holds it while it writes. Only one holder can exist, so a second server, or a migration apply while a server runs, refuses to start with an error that names the holder (role, owner id, host, pid, since).

- **Clean shutdown** (`SIGTERM`/`SIGINT`) stops the API, stops every pipeline and waits for its tasks, then releases the gate. This also holds for a signal that arrives while the server is still starting: the signal handlers are installed before the gate is acquired, and startup stops at the next step. Give the process enough time to do this (the Helm chart's `terminationGracePeriodSeconds` is 30).
- **A crash needs no operator.** After an OOM kill, a `SIGKILL` (including one sent after the grace period), a panic or a host loss, the next start proves the previous server gone and takes the gate over by itself, then resumes from the durable checkpoints. How it proves that depends on the store:
  - **SQLite on a local disk** (the default): the server holds an exclusive lock on a file next to the database (`<path>.gate`) for its whole life. The operating system releases it when the process dies, however it dies, so the next start takes over at once. A paused or hung server keeps the lock, so nothing takes over from a server that is only slow.
  - **PostgreSQL**, and **SQLite on a network filesystem** (NFS, SMB/CIFS, FUSE, 9p, CephFS and similar, where a file lock cannot be trusted; the server logs a warning at start): the server holds a lease on the gate. The lease time is `--gate-ttl` (or `DELTAFORGE_GATE_TTL`), in seconds: 15 by default, 5 at least. The server renews the lease every fifth of it (3 seconds by default). A new start that sees no renewal for the holder's lease time takes over, so a restart after a crash waits up to that time (15 seconds by default). A server that cannot confirm a renewal within four fifths of its lease time (12 seconds by default) stops itself (exit status 75), before anyone can take over. A shorter lease gives a faster takeover, but a store that answers slowly then stops the server sooner. Every state write also checks, inside the store and atomically with it, that its server still holds the gate, so a server that was paused or cut off cannot write state after another one has taken over: those writes fail, and the server exits with status 75 when it notices.
- **A second server is refused**, whichever store: while the first runs, or is paused, the second exits with an error naming the holder. A [standby server](#standby-servers-ha) (`--standby`) waits instead. During a rolling restart the new process waits for the old one to stop, up to twice the longer of the two lease times (30 seconds by default).
- **Manual override.** `deltaforge store-gate break` stays for a holder the product cannot judge: a gate recorded by an earlier release, or one held by a server on the local disk of a store that this server reaches through a network filesystem. The start error says when that is the case.

  ```
  deltaforge store-gate status            # who holds it (add --json for scripts)
  deltaforge store-gate break --owner <owner-id>
  ```

  Before breaking, confirm that the recorded process (host and pid) is no longer running. `break` releases the gate only if that owner still holds it, so a stale or mistyped owner id changes nothing. Pass the same `--storage-backend`/`--storage-path`/`--storage-dsn` flags the server uses.
- **A migration's gate cannot be broken.** A schema migration that failed or crashed may have written part of its plan, and a server must never read partially migrated history, so `store-gate break` refuses it. Finish the migration instead (see below); the error message prints the exact command.

## Standby servers (HA)

A standby server takes over the pipelines when the active server stops, without an operator and without a restart of the standby. Start two or more servers with `--standby` (or `DELTAFORGE_STANDBY=true`) on the same PostgreSQL state store and with the same `--config`. The first one to acquire the [store gate](#store-gate) is the active server and runs every pipeline. The others are standby servers: they wait for the gate with no time limit.

- **While it waits**, a standby server serves its API and metrics:
  - `/health` returns `200`, so a liveness probe passes and the standby is not restarted.
  - `/ready` returns `503` with `"status": "standby"` and the gate holder (host, pid, epoch, since), so a load balancer that uses `/ready` sends no traffic to it.
  - `/ready?standby=ok` returns `200` with the same body. Use it for a readiness probe that must pass on a standby, as in Kubernetes (see below). After a takeover it is the normal `/ready`.
  - Every other API route returns `503` with the code `standby`. The standby has no pipeline.
  - The gauge `deltaforge_standby` is `1`. It changes to `0` when the server takes over.
  - The counter `deltaforge_standby_takeovers_total` is `0`. It changes to `1` when the server takes the gate over from another server. It stays `0` on a server that found the gate free. The sum over all servers counts the takeovers.
- **Takeover**: a standby acquires the gate, then creates the configured pipelines, which resume from the durable checkpoints.
  - After a clean shutdown of the active server (`SIGTERM`, a rolling update), the gate is released and a standby takes over at its next look (every tenth of the lease time: 1.5 seconds by default).
  - After a crash or a host loss, a standby takes over when it has seen no lease renewal for the lease time (`--gate-ttl`, 15 seconds by default).
  - An active server that was paused or cut off from the store stops itself before a takeover can happen, and the store refuses its late state writes (see [store gate](#store-gate)). The [guarantees](guarantees.md) for a takeover apply: at-least-once sinks can get duplicates; an exactly-once Kafka sink is fenced.
  - A PostgreSQL source can resume only when the old server's replication connection has closed. After a crash, it closes at once. After a host loss, PostgreSQL closes it after `wal_sender_timeout` (60 seconds by default) or by TCP keepalive. An active server that was paused keeps the connection until it wakes up and stops. Until then, the new active server keeps trying to open the slot.
- **Pipeline changes that a takeover keeps.** The state store saves the pipelines that the API creates, changes, pauses, resumes, stops or deletes, and the run state of the config file's pipelines (see [saved pipelines](apireference.md#saved-pipelines)). The standby that takes over starts them in the same state. A patch of a pipeline from the config file is saved as an [overlay](apireference.md#overlays). Give every server the same config file: a server whose config file spec is not the one an overlay was made on holds that pipeline (`config_drift`, `/ready` `503`) until it is rebased or reset.
- **A store that cannot be shared is refused.** `--standby` with SQLite on a local disk stops at startup: the lock file keeps that store to one host.
- **A standby waits for a schema migration.** A standby that finds the gate held by a schema migration keeps waiting until the migration releases it. An ordinary start exits with an error.
- **Preflight of a standby**: `deltaforge preflight --standby` accepts a replication slot that the config owns and that is active, because the active server reads it. It reports a warning. Without `--standby`, an active slot is an error.

### Standby servers in Kubernetes

Set `ha.enabled: true` in the Helm chart, with `storage.backend: postgres` and `replicaCount: 2` or more. See the chart README for the values. The chart:

- starts every pod with `--standby`, and runs preflight with `--standby`;
- uses `/ready?standby=ok` for the readiness probe. A standby pod is then ready, so a rolling update and a node drain do not wait for it to become active. The active pod is ready only when its pipelines are ready, as without HA;
- starts the server with `--k8s-label-active-pod`. When a server takes the gate, it removes the label `deltaforge.io/role=active` from the other pods of the release, then puts it on its own pod. It checks the labels again every 30 seconds. The chart gives the service account a Role to get, list and patch pods in its namespace;
- sends API calls only to the pod with that label (the Service selector), and serves the metrics of every pod from the Service `<fullname>-metrics`;
- spreads the pods over nodes (`ha.antiAffinity`: `soft` or `hard`), and keeps the PodDisruptionBudget with `maxUnavailable: 1`.

The label only routes API calls. The store gate decides which server runs the pipelines. If the label cannot be set (for example, the Kubernetes API is not available), the server logs a warning and tries again; its pipelines run.

A rolling update replaces the pods one at a time. When it replaces the active pod, a standby takes over after the clean shutdown. A rolling update can cause two takeovers.

### Takeover times

Measured on a three-node k3d cluster (Kubernetes 1.31) with the Helm chart and its defaults: `ha.enabled`, two pods on two nodes, lease time 15 seconds, readiness probe every 5 seconds. One PostgreSQL pipeline streamed to Redis while a writer committed about 40 rows per second, one row per transaction.

| Event | Store gate taken over | Rows stopped | API not ready |
|---|---|---|---|
| Clean shutdown (pod deleted) | about 1 s | 0.7-0.8 s | 1.2-1.3 s |
| Rolling update (`helm upgrade`, 33 s in total, two takeovers) | about 1 s each | 0.7 s each | 1.3 s each |
| Node drain (`kubectl drain`, 1-2 s) | about 1 s | 0.6-0.7 s | 1.2-1.3 s |
| Process crash (`SIGKILL`) | 12.9-15.3 s | 12.7-15.5 s | 13.3-15.3 s |
| Host loss (the active node cut off from the network) | 15.6 s | 63.3 s | 65.8 s |

- **Rows stopped**: the longest time with no new event at the sink. **API not ready**: the time with no `200` from `/ready` through the chart's Service.
- After a crash or a host loss, the time is the lease time (15 seconds) or less, plus the pipeline start.
- After a host loss, a PostgreSQL source also waits for the old replication connection to close. In this test, PostgreSQL closed it after `wal_sender_timeout` (60 seconds), and the stream started 3.5 seconds later. A lower `wal_sender_timeout` gives a faster takeover. A MySQL source does not wait for this.
- The data was complete after all events: every row was delivered, with 9 duplicates in 123,590 rows (at-least-once).
- The e2e tests measure the same steps with `--gate-ttl 5` on one host: a process crash is taken over in 4.4 seconds, and the pipeline is ready 5.8 seconds (MySQL) and 6.4-6.9 seconds (PostgreSQL) after the crash.

## Migrating pre-upgrade schema history

Schema history written by earlier releases is kept but not used automatically: a table's history is only trusted once it is tied to the source's verified lineage (PostgreSQL system identifier and database OID; MySQL server UUID). `deltaforge schema-migrate` adopts it into the lineage-scoped history for tables you list explicitly. It never deletes the old records.

1. Start the pipeline once on the new release so it records the source lineage, then stop the server. `deltaforge schema-migrate` needs the lineage hash of each source; the dry run prints the recorded one.
2. Write a mapping file that lists each table (no wildcards):

   ```yaml
   mappings:
     - tenant: acme
       source_id: orders-pg
       lineage_hash: <recorded lineage hash>
       tables:
         - { db: public, table: orders }
         - { db: public, table: order_items }
   ```

3. Dry run (the default; read-only, safe while the server runs):

   ```
   deltaforge schema-migrate --mapping mapping.yaml [--tenant T] [--source S] [--json]
   ```

   It classifies every table as `migrate`, `already migrated`, `ambiguous` or `rejected` (with the reason: lineage missing or different from the asserted hash, empty or corrupt history, a version that conflicts with existing history, or a marker from a different migration), and prints a **proof** digest over everything it would adopt.
4. With the server stopped, apply exactly that plan:

   ```
   deltaforge schema-migrate --mapping mapping.yaml --apply --expect-proof <proof>
   ```

   The apply recomputes the plan under the store gate and refuses if the proof differs, so anything that changed since the review stops it (nothing is written and the gate is released). Tables already migrated by a *different* reviewed proof are reported as rejected, with that migration's details, rather than counted as done.
5. **If the apply fails or is interrupted**, the store gate stays held (role `migration`, recording the proof) and the server cannot start, because part of the plan may already be written. After confirming the failed process is no longer running and fixing the cause, finish the same plan:

   ```
   deltaforge schema-migrate --mapping mapping.yaml --apply --expect-proof <proof> --resume-owner <owner-id>
   ```

   The owner id is in the error message and in `deltaforge store-gate status`. The resume takes the gate over in one step (it is never unlocked in between), accepts only the recorded owner and the same proof, treats the work already done as progress, and releases the gate once the migration completes.

## Required privileges

### PostgreSQL

- A role with `LOGIN REPLICATION`.
- `GRANT CONNECT ON DATABASE <db>`.
- `GRANT USAGE ON SCHEMA <schema>` and `GRANT SELECT` on the tables to be captured (snapshot reads and schema introspection).
- `pg_hba.conf` must permit both regular and `replication` connections for the role/host.
- The **publication is not auto-created** - create it before starting the pipeline. The replication slot is created by DeltaForge.
- **The publication must be registered** with `deltaforge pg-publication register`, run by a superuser. Registration installs event triggers that refuse, in that database, every `ALTER PUBLICATION` and `DROP PUBLICATION` and any drop of a registered publication's tables, so changing a publication becomes a maintenance procedure with every source stopped. The source refuses to start (and to reconnect) on a publication that is not registered, has changed since registration, or whose triggers were disabled. See [PostgreSQL source](sources/postgres.md).
- `REPLICA IDENTITY FULL` is **required** on every captured table with a TOAST-capable column when a sink needs complete rows (Avro on any sink, S3 Parquet, ClickHouse, Elasticsearch): the source refuses to start otherwise. For other pipelines it is recommended, for complete before-images.

### MySQL

- `REPLICATION SLAVE, REPLICATION CLIENT ON *.*` (always).
- `BACKUP_ADMIN ON *.*` and `SELECT ON performance_schema.log_status` for a first start without a checkpoint and without a snapshot: the capture boundary (binlog position and GTID set) is read there in one consistent query. Without them that start fails closed. Validated on MySQL 8.4; managed services are not yet qualified for these grants.
- `SELECT, SHOW VIEW` on the captured database(s) for reads and introspection.
- Server settings enforced fail-closed at snapshot preflight: `gtid_mode = ON`, `binlog_format = ROW`, and captured tables on InnoDB (MySQL itself requires `enforce_gtid_consistency = ON` before `gtid_mode = ON`). `binlog_row_image = FULL` is recommended (a warning otherwise).
- Server settings enforced fail-closed at every start and reconnect: MySQL 8.0.19 or later (not MariaDB), `gtid_mode = ON` and `log_replica_updates = ON`.
- `binlog_row_metadata = FULL` is recommended: under `MINIMAL`, more DDL situations stop the source fail-closed (see [Known limitations](#known-limitations)).
- GTID mode is required on every MySQL source, with or without a snapshot: DeltaForge reads table definitions without locking them and needs the executed GTID set to know what such a read could see. A server with GTIDs off is refused at start, before anything is read or written.
- Managed MySQL (for example RDS/Aurora) needs nothing extra for a snapshot: its anchor takes no lock and needs no `RELOAD`.

### MariaDB

- `REPLICATION SLAVE, BINLOG MONITOR ON *.*` and `SELECT` on the captured database(s). These are enough for both snapshot strategies and the stream; no lock is taken and no `RELOAD` is needed. See [MariaDB](sources/mariadb.md#user-privileges).

### Sinks

Sink credentials and auth modes are documented per sink (see [Sinks](sinks/README.md)). Where a sink is configured to auto-create its target object (for example ClickHouse tables or Elasticsearch indices/templates), the sink user needs the corresponding create privilege on the target system; otherwise disable auto-create and provision the target yourself.

## Supported credential modes

DeltaForge resolves credentials from typed secret references and never stores resolved secrets in serialized config. See [Secrets & Credentials](secrets.md).

- **Secret providers**: `env`, `file`, and `vault` (Vault KV v2). Kubernetes is not a separate provider - inject secrets as env (`secretKeyRef`) or as files (projected volume) and reference them with the `env` or `file` provider.
- **Vault**: static KV references are supported (the runner must be built with the `vault` feature; a Vault reference fails closed at startup otherwise). The repository's `Dockerfile` builds without it. **Dynamic Vault database credentials (lease-driven reconnect) are not live in the current release** - the lease lifecycle exists but does not yet drive a DSN swap.
- **Rotation: treat credential rotation as restart-required.** Change the secret, then restart the affected pipeline or the runner for it to take effect. An opt-in live-reconnect path for file-backed *source* database credentials exists in the code (MySQL requires GTID mode; MariaDB always writes GTIDs), but it is **outside the supported deployment envelope** - validate it in a disposable environment before considering it. Environment-variable credentials are process-immutable and never rotate live; sink credentials are restart-required.

## Network and TLS

Source connections (PostgreSQL and MySQL), the PostgreSQL state store and Kafka use TLS, verified by default. The other sinks use TLS when the URL selects it. The REST API listens on loopback by default and needs a bearer token on any other address; TLS on the API and metrics listeners is available.

- **PostgreSQL connections are encrypted and verified by default.** Every PostgreSQL source connection, the replication stream included, and the PostgreSQL state store use TLS with `sslmode=verify-full` unless the DSN says otherwise; `prefer` and `allow` are refused. See [PostgreSQL TLS](sources/postgres.md#tls).
- **A company CA**: set `--tls-ca-file` (or `DELTAFORGE_TLS_CA_FILE`) one time. Every connection without its own CA setting then trusts it, together with the public CAs and the system CA store. See [TLS](configuration.md#tls).
- **MySQL connections are encrypted and verified by default.** Every MySQL source connection, the replication session included, uses TLS with `ssl-mode=VERIFY_IDENTITY` unless the DSN says otherwise; `PREFERRED` is refused and `VERIFY_CA` is not supported yet. See [MySQL TLS](sources/mysql.md#tls).
- **REST API: loopback by default, a token elsewhere.** The default `--api-addr` is `127.0.0.1:8080`. On any other address, set `--api-token-file` with `admin` and `read` tokens; without it, startup fails unless `--api-insecure` is set. Add `--api-tls-cert` and `--api-tls-key` for HTTPS, and `--api-tls-client-ca` for mutual TLS. The Helm chart needs a token Secret (`api.tokenSecret`) and has values for both listeners' TLS. See [API authentication](apireference.md#authentication) and [Deployment](deployment.md#api-authentication-and-tls).
- **Metrics endpoint** defaults to `0.0.0.0:9000` and needs no token unless `--metrics-require-token` is set. `--metrics-tls-cert` and `--metrics-tls-key` add HTTPS. `/metrics` is served only on this listener. See [Observability](observability.md#metrics-endpoint-address-and-exposure).
- **Recovery admin listener**: `deltaforge recover` uses a separate listener (`--admin-addr`, default `127.0.0.1:9091`, loopback only) that starts only when `--admin-token-file` is given and requires that bearer token.
- **Sink TLS in this build:**
  - **Kafka: TLS with verification by default.** The default `security.protocol` is `ssl`. DeltaForge uses plaintext only when you set `plaintext` or `sasl_plaintext`. SASL `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512` and `OAUTHBEARER` (with OIDC) are available. Kerberos (`GSSAPI`) is not available. A TLS or SASL failure stops the sink with the cause. See [Kafka TLS and authentication](sinks/kafka.md#tls-and-authentication).
  - **Redis**: `rediss://` selects TLS, verified by default. The `tls` block sets a CA file and a client certificate. A TLS failure stops the sink with the cause. See [Redis TLS](sinks/redis.md#tls).
  - **HTTP, ClickHouse and Elasticsearch, the Schema Registry and Vault**: `https://` selects TLS, verified by default. The `tls` block sets a CA file and a client certificate. A TLS failure stops the sink with the cause. See [TLS](configuration.md#tls).
  - **S3**: an `https://` endpoint (or AWS) uses TLS, verified by default. The `tls` block sets a CA file and a client certificate. A TLS failure stops the sink with the cause. See [TLS](configuration.md#tls).
  - **OTLP export**: an `https://` endpoint uses TLS, verified by default. The standard `OTEL_EXPORTER_OTLP_CERTIFICATE`, `..._CLIENT_CERTIFICATE` and `..._CLIENT_KEY` variables set a CA file and a client certificate. See [Observability](observability.md).
  - **NATS**: `tls://` selects TLS, verified by default. The `tls` block sets a CA file and a client certificate. A TLS failure stops the sink with the cause. Credentials-file, user and password, or token authentication. See [NATS TLS](sinks/nats.md#tls).

## State and backup requirements

DeltaForge keeps all runtime state (checkpoints, schema registry, snapshot progress, DLQ/journal) in one storage backend. See [Storage](storage.md) and [Checkpoints](checkpoints.md).

- **Backends**: `sqlite` (default; single-instance production) and `postgres` (a shared storage backend, **beta** - not yet given the same crash/recovery validation as SQLite). An unrecognized `--storage-backend` value falls back to `sqlite`, so check the flag's spelling. One state store serves exactly one DeltaForge server at a time (enforced by the [store gate](#store-gate)); the PostgreSQL backend does **not** make source processing highly available. Use with caution. `memory` is for testing only and is lost on restart.
- **Back up the state store regularly.** For SQLite the store is the `deltaforge.db` file (default under `./data/`), which holds both checkpoints and schema history; losing it means losing resume position and schema lineage. The store runs in **WAL mode**, so do not copy `deltaforge.db` on its own while DeltaForge is running - committed data may still be in the `-wal` file, and a bare file copy can be inconsistent. Use one of:
  - SQLite's online-backup API or `VACUUM INTO 'backup.db'` against the live database;
  - stop DeltaForge cleanly, checkpoint the WAL (`PRAGMA wal_checkpoint(TRUNCATE)`), then copy the file;
  - a storage-level consistent snapshot that captures the database together with its `-wal` and `-shm` files.

  For the PostgreSQL backend, back up that database with your normal PostgreSQL backup tooling (`pg_dump` or a consistent base backup).
- **Durability**: the SQLite store runs in WAL mode with `synchronous = NORMAL` and survives `SIGKILL` without a graceful shutdown; a checkpoint is persisted only after the sink acknowledges delivery and the commit policy is satisfied (the basis of at-least-once).
- Restoring from a backup rewinds to that backup's position; expect at-least-once re-delivery (duplicates) of everything after the backup point, which consumers dedup on the event `id`.

## Known limitations

These are documented in full on [Guarantees & Correctness](guarantees.md); the summary:

- **v0.1.0-rc.1: unbounded memory growth under MySQL table-ID churn.** Workloads that can cause sustained table-ID churn should not use this release candidate; see [Known defect in v0.1.0-rc.1](#known-defect-in-v010-rc1-mysql-table-id-churn).
- **Delivery is at-least-once, except Kafka with `exactly_once: true`**, which is exactly-once end to end for `read_committed` consumers (see [Guarantees](guarantees.md#what-kafka-exactly-once-guarantees-exactly_once-true)). Consumers of every other sink dedup on the event `id`.
- **Snapshot to CDC has a bounded at-least-once overlap** - rows committed between the anchor and the snapshot export are delivered by both the snapshot and CDC. Current-state sinks converge; append-only sinks see duplicates.
- **No cross-table global ordering.** Per-primary-key ordering within a table is guaranteed; different tables may interleave.
- **No stateful stream processing** (no joins/aggregations/windowing). Do that downstream (Flink, ksqlDB, Kafka Streams).
- **Optional sinks (`required: false`) have no in-session retry.** A failed optional sink is re-delivered only on the next restart via source replay; a chronic optional-sink outage accumulates a growing replay gap.
- **S3 sink is at-least-once at file granularity** and requires an `AbortIncompleteMultipartUpload` bucket lifecycle policy in production to reclaim orphaned multiparts.
- **DLQ must be enabled** (`journal.enabled: true`) to isolate poison events; without it a single unprocessable event blocks the pipeline.
- **PostgreSQL `start_position` is not implemented** - a newly created slot always starts at its consistent point (the current WAL position when it is created).
- **Changing a pipeline's sink set via `PATCH` is disabled.** Adding or removing a sink changes the per-sink checkpoint keys, which is not crash-safe; a `PATCH` that alters the sink set is rejected. Patches that leave the sink set unchanged are allowed. To change sinks, delete and recreate the pipeline.
- **API-created pipelines are not restored on restart.** Recreating the same name and source id resumes from the retained checkpoints (no fresh start, no snapshot, no backfill of newly selected tables), and only a spec compatible with the recorded binding may do so (see [Retained-state compatibility](#retained-state-compatibility)). To start fresh, use a new source id. See [Restarts and recreating a pipeline](apireference.md#restarts-and-recreating-a-pipeline).
- **Endpoint parameters must be classified.** HTTP, Elasticsearch, NATS and S3 endpoint query parameters, HTTP headers other than the built-in ones, and Kafka `client_conf` keys outside the built-in lists are rejected; so is a non-credential header or key supplied through `secret_refs`.
- **Deleting a pipeline is fail-closed.** Delete stops the source, cleans up its checkpoints, and only then releases the source-id claim; if checkpoint cleanup fails, the delete fails and the source id stays locked (safe: it blocks reuse rather than exposing stale checkpoints). Retry the delete once the store is reachable. Delete removes only the replay incarnation, the per-sink checkpoints, the destination ownership records and the claim; retained identity, lineage, continuity and snapshot records may remain, so Delete is not a fresh start. To start fresh, use a new source id (see [Delete Pipeline](apireference.md#delete-pipeline)).
- Cross-primary position safety at failover depends on GTID (MySQL) and slot-aware HA (PostgreSQL); see [Failover Handling](failover.md).
- **MySQL replays binlog rows across a DDL only when the schema in effect can be proven.** Rows are decoded with the version proven for their position. When none can be proven (retained rows older than a DDL the source never observed, a statement that cannot be attributed to tables such as a versioned-comment DDL, or two DDLs of one table before the source reads the first), the source stops fail-closed (no event, no checkpoint advance). The immediate remediation is a **re-snapshot** with the [`resnapshot` recovery operation](recovery.md#resnapshot) (a restart with snapshot mode `always` streams from the sinks' position and stops again); after an unattributable statement, the table's next rows (once its definition is captured and proven unchanged since them) or a later proven DDL of the table also restore proof. Moving the source position past the DDL intentionally abandons all retained changes in between, for every captured table, and requires an operator assessment of that loss. Set `binlog_row_metadata=FULL` to remove most of these stops. See [Guarantees](guarantees.md#mysql-replay-across-a-schema-change).

## Out of scope

Not part of the supported deployment envelope (do not rely on these):

- More than one active server on one state store at a time: the [store gate](#store-gate) allows one server per store to run pipelines. Use [standby servers](#standby-servers-ha) for a fast takeover.
- Kafka Kerberos (`GSSAPI`).
- Single sign-on (OIDC) on the REST API.
- Live/dynamic credential rotation as a supported contract (treat rotation as restart-required; dynamic Vault DB credentials are not live).
- End-to-end exactly-once delivery to sinks other than Kafka, deterministic snapshot+replay rebuild, and any feature marked planned on the [Roadmap](roadmap.md).
