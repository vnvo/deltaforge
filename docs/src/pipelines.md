# Pipelines

Each pipeline is created from a single `PipelineSpec`. The runtime spawns the source, processors, and sinks defined in the spec and coordinates them with batching and checkpointing.

- 🔄 **Live control**: pause, resume, or stop pipelines through the REST API without redeploying.
- 📦 **Coordinated delivery**: batching and commit policy keep sinks consistent even when multiple outputs are configured.

## Lifecycle controls

The REST API addresses pipelines by `metadata.name` and returns `PipeInfo` records containing the live spec and status.

- `GET /health` - liveness probe.
- `GET /ready` - readiness with pipeline states.
- `GET /pipelines` - list pipelines.
- `POST /pipelines` - create from a full spec.
- `PATCH /pipelines/{name}` - merge a partial spec (for example, adjust batch thresholds) and restart the pipeline.
- `POST /pipelines/{name}/pause` - pause ingestion and coordination.
- `POST /pipelines/{name}/resume` - resume a paused pipeline.
- `POST /pipelines/{name}/stop` - stop a running pipeline.

Pausing halts both source ingestion and the coordinator. Resuming re-enables both ends so buffered events can drain cleanly.

The state store saves the pipelines that the API creates or changes, and the run state of every pipeline, so a restart or a takeover starts them in the same state. A patch of a pipeline from the config file is saved as an [overlay](apireference.md#overlays) on the config file spec. A spec with a secret inline is refused unless the request accepts clear text (see [saved pipelines](apireference.md#saved-pipelines)).

## Processors

Processors run in the declared order for each batch. The built-in processor type is JavaScript, powered by `deno_core`.

- `type: javascript`
  - `id`: processor label.
  - `inline`: JS source. Export a `processBatch(events)` function that returns the transformed batch.
  - `limits` (optional): resource guardrails (`cpu_ms`, `mem_mb`, `timeout_ms`).

## Batching

The coordinator builds batches using soft thresholds:

- `max_events`: flush after this many events.
- `max_bytes`: flush after the decoded memory of the batch reaches this limit.
- `max_ms`: flush after this much time has elapsed since the batch started.
- `min_flush_interval_ms` (default 40): when the input drains and no batch is being delivered, a batch of whole transactions is delivered at once, but no sooner than this long after the previous such delivery. A quiet source's transaction goes immediately; a steady trickle is batched over this window; under load, batches fill to the limits above.
- `respect_source_tx`: when true, never split a single source transaction across batches.
- `max_inflight`: cap the number of batches being processed concurrently.

## Commit policy

When multiple sinks are configured, checkpoints can wait for different acknowledgement rules:

- `all`: every sink must acknowledge.
- `required` (default): only sinks marked `required: true` must acknowledge; others are best-effort.
- `quorum`: checkpoint after at least `quorum` sinks acknowledge.
