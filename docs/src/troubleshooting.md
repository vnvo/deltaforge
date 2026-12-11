# Troubleshooting

Common issues and quick checks when running DeltaForge.

- 🩺 **Health-first**: start with `/health` and `/ready` to pinpoint failing components.

## Runner fails to start
- Confirm the config path passed to `--config` exists and is readable.
- Validate YAML syntax and that required fields like `metadata.name` and `spec.source` are present.
- Ensure environment variables referenced in the spec are set (`dsn`, `brokers`, `uri`, etc.).

## Pipelines remain unready
- Check the `/ready` endpoint for per-pipeline status and error messages.
- Verify upstream credentials allow replication (MySQL binlog). Other engines are experimental unless explicitly documented.
- Inspect sink connectivity; a required sink that cannot connect will block checkpoints.

## Slow throughput
- Increase `batch.max_events` or `batch.max_bytes` to reduce flush frequency.
- Adjust `max_inflight` to allow more concurrent batches if sinks can handle parallelism.
- Reduce processor work or add guardrails (`limits`) to prevent slow JavaScript from stalling the pipeline.

## Snapshot copied again or a sink reported incomplete
- `snapshot_replaced`: a generation was replaced (restart, lost read view, policy change, or the one-time upgrade recopy); the tables not yet received whole by every sink are copied again (every table after a policy change or the upgrade recopy), and sinks receive duplicates.
- `sink_snapshot_incomplete`: a sink missed part of a completed snapshot. It continues with changes but needs a fresh baseline. See [Completion and lagging sinks](snapshots.md#completion-and-lagging-sinks).
- A snapshot that never starts may be queued for connections: check `deltaforge_snapshot_queued`.

## Checkpoints not advancing
- Review the commit policy: `mode: all` or `required` sinks that are unavailable will block progress.
- Look for sink-specific errors (for example, Kafka broker unreachability or Redis backpressure).
- Pause and resume the pipeline to force a clean restart after addressing the underlying issue.

## `/health` returns 503

A `503` means at least one pipeline has entered a permanently failed state — it will not recover on its own. Common causes:

| Cause | Log message | Resolution |
|-------|-------------|------------|
| Failover to a server with no GTID overlap | `position lost after failover` | Re-snapshot from the new primary |
| `RESET BINARY LOGS AND GTIDS` run on same server | `checkpoint GTID set no longer reachable` | Apply the [`resnapshot` recovery operation](recovery.md#resnapshot) for the incident; never delete checkpoints by hand |
| Unrecoverable source error | `run task ended with error` | Check source logs; fix the root cause and restart |
| Snapshot generation blocked | incident `snapshot_anchor_unavailable` or `snapshot_bound_exceeded` | Fix the cause (retention, anchor age, plan bounds or tables), then apply the [`resnapshot` recovery operation](recovery.md#resnapshot); a restart alone stops again. See [Bounds and blocking](snapshots.md#bounds-and-blocking) |
| PostgreSQL source stops with `timeline_unrecorded` | incident `pg_continuity_unproven` | Apply [`pg-adopt-timeline`](recovery.md#pg-adopt-timeline) on the primary, or [`resnapshot`](recovery.md#resnapshot) |
| Pipeline will not start: `recovery_pending` | status `recovery_pending` | Run `deltaforge recover diagnose`, then re-apply the pending operation with its own proof. See [Pending and diverged operations](recovery.md#pending-and-diverged-operations) |
| Snapshot state unusable | incident `snapshot_state_invalid` | Stored snapshot state is corrupt or of an unknown format and was left untouched; do not downgrade past it. See [Initial Snapshots](snapshots.md#upgrading-from-an-earlier-release-one-time-recopy) |

Use `GET /pipelines` to see which pipeline has `"status": "failed"` and check its logs for the specific error. After fixing the root cause, restart the DeltaForge process (or the container) to reset pipeline state.

## Avro encoding issues

### Schema Registry connection failed

```
WARN Schema Registry unavailable — using cached schema
```

DeltaForge is encoding with a previously cached schema ID. Events are still flowing, but new schema registrations (e.g., after DDL changes) will fail until the SR recovers. Check:
- Schema Registry connectivity: `curl http://<sr-url>/subjects`
- Network/firewall between DeltaForge and the SR
- Monitor `deltaforge_avro_encode_failure_total{reason="sr_unavailable"}` — if increasing, the SR is unreachable and there's no cached schema to fall back to

### Schema registration rejected (compatibility failure)

```
WARN DDL change for {table} produced incompatible Avro schema — encoding with previous version
```

The source table DDL changed and the new Avro schema was rejected by the Schema Registry's compatibility rules. DeltaForge attempts to encode with the previous schema version:
- If encoding succeeds: events continue flowing (the old schema still covers the new data)
- If encoding fails: events are routed to DLQ with `schema_mismatch` error

**Resolution:** Either relax the SR subject compatibility mode (e.g., `NONE` or `FORWARD`) or handle the DLQ entries after updating consumer schemas.

### Events routed to DLQ with `schema_mismatch`

A DDL change produced events that can't be encoded under the cached schema. This happens when a non-backward-compatible change is made (e.g., column type change, NOT NULL added to existing column).

**Resolution:**
1. Check `deltaforge_avro_encode_failure_total{reason="schema_mismatch"}`
2. Identify the DDL change from source DB logs
3. Update the SR subject compatibility if needed
4. Restart the pipeline to clear the schema cache and re-register

### BIGINT UNSIGNED overflow warning

```
WARN BIGINT UNSIGNED column {col} mapped to long — values >= 2^63 will fail encoding
```

Only appears when `unsigned_bigint_mode: long` is configured. Values through 2^63 - 1 (`i64::MAX`) encode exactly. A value ≥ 2^63 does not fit an Avro `long`: encoding fails explicitly (`<value> does not fit an Avro long`) and the event is never written wrapped, zeroed or as a floating-point number. Without the event journal's DLQ the pipeline halts with an incident; the failure is DLQ-eligible when the journal is enabled. The default `unsigned_bigint_mode: string` encodes every value, through 2^64 - 1, as its exact decimal string.

### Using inferred schema instead of DDL

```
DEBUG no DDL schema available — falling back to JSON inference (Path C)
```

DeltaForge couldn't look up the source table schema and is using a less precise JSON-inferred schema. This happens when:
- The schema loader hasn't cached the table schema yet (first events at startup)
- The table doesn't match the configured table patterns
- The source type doesn't support schema loading

Check `deltaforge_avro_encode_total{path="inferred"}` — if this counter is growing while `path="ddl"` is not, investigate why DDL lookup is failing.
