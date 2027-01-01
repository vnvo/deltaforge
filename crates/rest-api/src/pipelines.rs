use async_trait::async_trait;
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::StatusCode,
    routing::{get, post},
};
use serde_json::Value;
use std::sync::Arc;

use crate::{PipelineAPIError, errors::pipeline_error};
use deltaforge_config::PipelineSpec;
use serde::{Deserialize, Serialize};

#[derive(Clone)]
pub struct AppState {
    pub controller: Arc<dyn PipelineController>,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct PipeInfo {
    pub name: String,
    /// `starting`, `running`, `paused`, `stopped`, `deleting` or `failed`.
    /// `running` means the current run's capture boundary is published
    /// (`capture_start`); `starting` that it is not yet.
    pub status: String,
    /// Where the current run captures from, once published: changes to the
    /// configured tables committed after it are captured. Not a promise of
    /// delivery latency, of tables excluded by configuration, or of delivery
    /// while paused (`docs/design/startup-capture-boundary.md`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capture_start: Option<deltaforge_core::CaptureStart>,
    /// Serialized through the sanitized view so no public response exposes an inline
    /// DSN password; secret references are preserved. Deserialization (rarely used;
    /// input uses `PipelineSpec` directly) reads the field normally.
    #[serde(serialize_with = "deltaforge_config::serialize_sanitized_spec")]
    pub spec: PipelineSpec,
    /// Operational status - populated by the controller, optional for backward compat.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ops: Option<PipelineOpsStatus>,
    /// Incident status - populated by the controller.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub incidents: Option<PipelineIncidents>,
    /// The pipeline's recovery operation, when one is pending or its record
    /// cannot be read - populated by the controller.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recovery: Option<PipelineRecovery>,
    /// Why a saved pipeline could not start at the last server start: it
    /// stays stopped until it is resumed or deleted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restore_error: Option<String>,
    /// The saved API patch of a config-file pipeline, when it has one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub overlay: Option<PipelineOverlay>,
    /// Why the pipeline is held stopped until an operator acts
    /// (`config_drift`, `config_overlay_invalid`, `config_name_conflict`).
    /// A held pipeline keeps `/ready` at 503.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hold: Option<PipelineHold>,
}

/// The saved API patch (overlay) of a config-file pipeline.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PipelineOverlay {
    /// The spec fields the overlay sets (paths, never values).
    pub fields: Vec<String>,
    /// The digest of the config file spec the overlay was made on.
    pub base_digest: String,
    /// The digest of the config file spec this server loaded.
    pub file_digest: String,
}

/// A pipeline held stopped until an operator acts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PipelineHold {
    pub code: String,
    pub message: String,
}

/// Options of a pipeline create or patch, from the query string.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
pub struct SaveOptions {
    /// Save secrets that the spec holds inline in clear text in the state
    /// store (`?unsafe_store_secrets=true`). Without it such a spec is
    /// refused with `INLINE_SECRET`.
    #[serde(default)]
    pub unsafe_store_secrets: bool,
}

/// A recovery operation that holds the pipeline stopped
/// (`docs/design/recovery-cli.md`): it never starts until the operation is
/// completed by an explicit re-apply.
#[derive(Clone, Serialize, Deserialize, Default, Debug, PartialEq, Eq)]
pub struct PipelineRecovery {
    /// `recovery_pending`, or `recovery_record_unreadable`.
    pub state: String,
    pub operation: Option<String>,
    pub proof: Option<String>,
    pub step: Option<u32>,
    pub steps: Option<u32>,
    /// The operation stopped on a step that found an unexpected state.
    pub diverged: bool,
}

/// A pipeline's incident status. Incident views hold codes, allow-listed
/// evidence and generated explanations only - never error text.
#[derive(Clone, Serialize, Deserialize, Default, Debug)]
pub struct PipelineIncidents {
    /// The primary blocking incident of a failed pipeline.
    pub primary: Option<String>,
    /// Whether the primary is fixed (both task exits known, or the grace
    /// period passed).
    pub primary_final: bool,
    /// Some incident is known only in memory: its durable write is still
    /// being retried, so it is not yet auditable.
    pub durability_pending: bool,
    /// The durable incident store could not be read for this response.
    pub store_unavailable: bool,
    /// Open or acknowledged blocking incidents (an acknowledgement does not
    /// clear one).
    pub blocking: Vec<Value>,
    /// Blocking incidents counted on the overflow incident instead of being
    /// recorded individually.
    pub overflow_blocking: u64,
}

impl PipelineIncidents {
    /// Whether these incidents make the instance not ready.
    pub fn blocks_readiness(&self) -> bool {
        !self.blocking.is_empty() || self.overflow_blocking > 0
    }
}

/// `POST /pipelines/{name}/incidents/{id}/acknowledge`. Both fields are
/// required. `asserted_actor` is recorded as caller-supplied: the API has no
/// authenticated identity.
#[derive(Clone, Serialize, Deserialize, Debug)]
pub struct AcknowledgeRequest {
    pub asserted_actor: String,
    pub reason: String,
}

/// Operational status fields - everything an operator needs in one response.
#[derive(Clone, Serialize, Deserialize, Default)]
pub struct PipelineOpsStatus {
    /// Replication lag in seconds (source event time vs wall clock).
    pub lag_seconds: Option<f64>,
    /// DLQ entry count (0 if journal not enabled).
    pub dlq_entries: u64,
    /// Last error per sink (empty if all healthy).
    pub sink_errors: std::collections::HashMap<String, String>,
    /// Pipeline uptime in seconds since last start/restart.
    pub uptime_seconds: Option<f64>,
    /// Per-sink checkpoint positions.
    pub checkpoints: Vec<CheckpointInfo>,
}

#[async_trait]
pub trait PipelineController: Send + Sync {
    /// List all pipelines.
    async fn list(&self) -> Vec<PipeInfo>;

    /// Get a single pipeline by name.
    async fn get(&self, name: &str) -> Result<PipeInfo, PipelineAPIError>;

    /// Create a new pipeline from spec, and save it in the state store.
    async fn create(
        &self,
        spec: PipelineSpec,
        opts: SaveOptions,
    ) -> Result<PipeInfo, PipelineAPIError>;

    /// Patch pipeline configuration (a JSON merge patch), and save it.
    async fn patch(
        &self,
        name: &str,
        patch: Value,
        opts: SaveOptions,
    ) -> Result<PipeInfo, PipelineAPIError>;

    /// Pause a running pipeline.
    async fn pause(&self, name: &str) -> Result<PipeInfo, PipelineAPIError>;

    /// Resume a paused pipeline.
    async fn resume(&self, name: &str) -> Result<PipeInfo, PipelineAPIError>;

    /// Stop a pipeline (can be restarted).
    async fn stop(&self, name: &str) -> Result<PipeInfo, PipelineAPIError>;

    /// Delete a pipeline permanently.
    async fn delete(&self, name: &str) -> Result<(), PipelineAPIError>;

    /// Remove the saved overlay of a config-file pipeline (or, on a name
    /// conflict, the saved API pipeline): it runs the config file spec.
    async fn reset(&self, name: &str) -> Result<PipeInfo, PipelineAPIError> {
        Err(PipelineAPIError::Conflict(format!(
            "pipeline '{name}': reset is not supported by this controller"
        )))
    }

    /// Apply the saved overlay of a config-file pipeline on the config
    /// file spec that this server loaded.
    async fn rebase(&self, name: &str) -> Result<PipeInfo, PipelineAPIError> {
        Err(PipelineAPIError::Conflict(format!(
            "pipeline '{name}': rebase is not supported by this controller"
        )))
    }

    // ── Incident endpoints ─────────────────────────────────────────────

    /// Every incident of a pipeline (open, acknowledged, recently resolved,
    /// and any not yet durable).
    async fn incidents(&self, name: &str) -> Result<Value, PipelineAPIError> {
        Err(PipelineAPIError::NotFound(name.to_string()))
    }

    /// One incident of a pipeline.
    async fn incident(
        &self,
        name: &str,
        id: &str,
    ) -> Result<Value, PipelineAPIError> {
        let _ = id;
        Err(PipelineAPIError::NotFound(name.to_string()))
    }

    /// Open -> Acknowledged. Never resolves or clears the incident.
    async fn acknowledge_incident(
        &self,
        name: &str,
        id: &str,
        req: AcknowledgeRequest,
        origin: Option<String>,
    ) -> Result<Value, PipelineAPIError> {
        let _ = (id, req, origin);
        Err(PipelineAPIError::NotFound(name.to_string()))
    }

    // ── DLQ endpoints ──────────────────────────────────────────────────

    /// Peek DLQ entries for a pipeline. Returns JSON values.
    async fn dlq_peek(
        &self,
        name: &str,
        limit: usize,
    ) -> Result<Vec<Value>, PipelineAPIError> {
        let _ = (name, limit);
        Err(PipelineAPIError::Failed(anyhow::anyhow!(
            "DLQ not enabled for this pipeline"
        )))
    }

    /// Count of DLQ entries.
    async fn dlq_count(&self, name: &str) -> Result<u64, PipelineAPIError> {
        let _ = name;
        Err(PipelineAPIError::Failed(anyhow::anyhow!(
            "DLQ not enabled for this pipeline"
        )))
    }

    /// Acknowledge DLQ entries up to a sequence number.
    async fn dlq_ack(
        &self,
        name: &str,
        up_to_seq: u64,
    ) -> Result<usize, PipelineAPIError> {
        let _ = (name, up_to_seq);
        Err(PipelineAPIError::Failed(anyhow::anyhow!(
            "DLQ not enabled for this pipeline"
        )))
    }

    /// Purge all DLQ entries.
    async fn dlq_purge(&self, name: &str) -> Result<usize, PipelineAPIError> {
        let _ = name;
        Err(PipelineAPIError::Failed(anyhow::anyhow!(
            "DLQ not enabled for this pipeline"
        )))
    }

    // ── Event replay endpoints ─────────────────────────────────────────

    /// Start (or dry-run) a replay job for a pipeline. Returns the new job id.
    async fn replay_start(
        &self,
        name: &str,
        req: ReplayStartRequest,
    ) -> Result<ReplayStartResponse, PipelineAPIError> {
        let _ = (name, req);
        Err(PipelineAPIError::Failed(anyhow::anyhow!(
            "replay is not enabled for this pipeline"
        )))
    }

    /// The current (or most recent) replay job for a pipeline, if any.
    async fn replay_status(
        &self,
        name: &str,
    ) -> Result<Option<ReplayJobStatus>, PipelineAPIError> {
        let _ = name;
        Err(PipelineAPIError::Failed(anyhow::anyhow!(
            "replay is not enabled for this pipeline"
        )))
    }

    /// Cancel the active replay job for a pipeline (idempotent when none is active).
    async fn replay_cancel(&self, name: &str) -> Result<(), PipelineAPIError> {
        let _ = name;
        Err(PipelineAPIError::Failed(anyhow::anyhow!(
            "replay is not enabled for this pipeline"
        )))
    }

    // ── Table jobs (on-demand snapshots) ───────────────────────────────

    /// Queue a table job on `source` of pipeline `name`: its tables copied
    /// again while the source streams. A `request_id` seen before answers
    /// its job.
    async fn snapshot_job_create(
        &self,
        name: &str,
        source: &str,
        req: SnapshotJobRequest,
    ) -> Result<Value, PipelineAPIError> {
        let _ = (name, source, req);
        Err(PipelineAPIError::Failed(anyhow::anyhow!(
            "table jobs are not enabled for this pipeline"
        )))
    }

    /// The source's table jobs, newest last.
    async fn snapshot_jobs(
        &self,
        name: &str,
        source: &str,
    ) -> Result<Value, PipelineAPIError> {
        let _ = (name, source);
        Err(PipelineAPIError::Failed(anyhow::anyhow!(
            "table jobs are not enabled for this pipeline"
        )))
    }

    /// One table job.
    async fn snapshot_job(
        &self,
        name: &str,
        source: &str,
        id: u64,
    ) -> Result<Value, PipelineAPIError> {
        let _ = (name, source, id);
        Err(PipelineAPIError::Failed(anyhow::anyhow!(
            "table jobs are not enabled for this pipeline"
        )))
    }

    /// Cancel a table job (a running one stops after its current chunks).
    async fn snapshot_job_cancel(
        &self,
        name: &str,
        source: &str,
        id: u64,
    ) -> Result<Value, PipelineAPIError> {
        let _ = (name, source, id);
        Err(PipelineAPIError::Failed(anyhow::anyhow!(
            "table jobs are not enabled for this pipeline"
        )))
    }

    // ── Checkpoint inspection ──────────────────────────────────────────

    /// Get per-sink checkpoint positions for a pipeline.
    async fn checkpoints(
        &self,
        name: &str,
    ) -> Result<Vec<CheckpointInfo>, PipelineAPIError> {
        let _ = name;
        Ok(vec![])
    }
}

/// Request body for `POST /pipelines/{name}/journal/replay`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ReplayStartRequest {
    /// Existing live sinks to pause and replay the range to.
    pub selected_sinks: Vec<String>,
    /// New sinks to backfill (not supported yet; must be empty).
    #[serde(default)]
    pub staged_sinks: Vec<String>,
    /// Lower bound of the range (log_since semantics: envelopes with seq > from_seq).
    pub from_seq: u64,
    /// Optional inclusive upper bound of the historical range.
    #[serde(default)]
    pub through_seq: Option<u64>,
    /// Encoder schema policy: "current" (default), "at_capture_seq", or "pinned:<seq>".
    #[serde(default)]
    pub encoder_schema_policy: Option<String>,
    /// Dry-run delivers nothing; reports the range/targets only.
    #[serde(default)]
    pub dry_run: bool,
    /// Accept deliberate duplicates in exactly-once sinks: the replay is
    /// written under its own transactional id and never moves the sink's
    /// committed position. Without it such a replay is refused.
    #[serde(default)]
    pub allow_duplicates: bool,
}

/// Response body for a started replay job.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ReplayStartResponse {
    pub job_id: String,
}

/// A replay job's durable status.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ReplayJobStatus {
    pub job_id: String,
    pub phase: String,
    pub cursor: u64,
    pub from_seq: u64,
    pub through_seq: Option<u64>,
    pub selected_sinks: Vec<String>,
    pub staged_sinks: Vec<String>,
    pub dry_run: bool,
    /// The job delivers deliberate duplicates to exactly-once sinks.
    #[serde(default)]
    pub allow_duplicates: bool,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    pub error: Option<String>,
}

/// Per-sink checkpoint position returned by the inspection API.
#[derive(Clone, Serialize, Deserialize)]
pub struct CheckpointInfo {
    pub sink_id: String,
    pub position: Value,
    pub age_seconds: f64,
}

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/pipelines", get(list_pipelines).post(create_pipeline))
        .route(
            "/pipelines/{name}",
            get(get_pipeline)
                .patch(patch_pipeline)
                .delete(delete_pipeline),
        )
        .route("/pipelines/{name}/pause", post(pause_pipeline))
        .route("/pipelines/{name}/resume", post(resume_pipeline))
        .route("/pipelines/{name}/stop", post(stop_pipeline))
        .route("/pipelines/{name}/reset", post(reset_pipeline))
        .route("/pipelines/{name}/rebase", post(rebase_pipeline))
        // DLQ endpoints
        .route(
            "/pipelines/{name}/journal/dlq",
            get(handle_dlq_peek).delete(handle_dlq_purge),
        )
        .route("/pipelines/{name}/journal/dlq/count", get(handle_dlq_count))
        .route("/pipelines/{name}/journal/dlq/ack", post(handle_dlq_ack))
        // Replay endpoints
        .route(
            "/pipelines/{name}/journal/replay",
            post(handle_replay_start).get(handle_replay_status),
        )
        .route(
            "/pipelines/{name}/journal/replay/cancel",
            post(handle_replay_cancel),
        )
        // Table jobs (on-demand snapshots)
        .route(
            "/pipelines/{name}/sources/{source}/snapshots",
            post(handle_snapshot_job_create).get(handle_snapshot_jobs),
        )
        .route(
            "/pipelines/{name}/sources/{source}/snapshots/{id}",
            get(handle_snapshot_job),
        )
        .route(
            "/pipelines/{name}/sources/{source}/snapshots/{id}/cancel",
            post(handle_snapshot_job_cancel),
        )
        // Checkpoint inspection
        .route("/pipelines/{name}/checkpoints", get(handle_checkpoints))
        // Incidents
        .route("/pipelines/{name}/incidents", get(handle_incidents))
        .route("/pipelines/{name}/incidents/{id}", get(handle_incident))
        .route(
            "/pipelines/{name}/incidents/{id}/acknowledge",
            post(handle_acknowledge_incident),
        )
        .with_state(state)
}

use crate::errors::ApiResult;

#[derive(Deserialize, Default)]
struct ListPipelinesParams {
    /// Filter by label: `?label=env:prod` or `?label=team:platform`.
    /// Multiple labels: `?label=env:prod&label=team:platform` (AND logic).
    #[serde(default)]
    label: Vec<String>,
}

async fn list_pipelines(
    State(st): State<AppState>,
    Query(params): Query<ListPipelinesParams>,
) -> Json<Vec<PipeInfo>> {
    let mut pipelines = st.controller.list().await;

    // Filter by labels (AND logic - all specified labels must match).
    if !params.label.is_empty() {
        pipelines.retain(|p| {
            let meta_labels = &p.spec.metadata.labels;
            params.label.iter().all(|filter| {
                if let Some((key, value)) = filter.split_once(':') {
                    meta_labels.get(key).map(|v| v == value).unwrap_or(false)
                } else {
                    // Key-only filter: label exists regardless of value
                    meta_labels.contains_key(filter)
                }
            })
        });
    }

    Json(pipelines)
}

async fn get_pipeline(
    State(st): State<AppState>,
    Path(name): Path<String>,
) -> ApiResult<PipeInfo> {
    st.controller
        .get(&name)
        .await
        .map(Json)
        .map_err(pipeline_error)
}

async fn create_pipeline(
    State(st): State<AppState>,
    Query(opts): Query<SaveOptions>,
    Json(spec): Json<PipelineSpec>,
) -> ApiResult<PipeInfo> {
    st.controller
        .create(spec, opts)
        .await
        .map(Json)
        .map_err(pipeline_error)
}

async fn patch_pipeline(
    State(st): State<AppState>,
    Path(name): Path<String>,
    Query(opts): Query<SaveOptions>,
    Json(patch): Json<Value>,
) -> ApiResult<PipeInfo> {
    st.controller
        .patch(&name, patch, opts)
        .await
        .map(Json)
        .map_err(pipeline_error)
}

async fn pause_pipeline(
    State(st): State<AppState>,
    Path(name): Path<String>,
) -> ApiResult<PipeInfo> {
    st.controller
        .pause(&name)
        .await
        .map(Json)
        .map_err(pipeline_error)
}

async fn resume_pipeline(
    State(st): State<AppState>,
    Path(name): Path<String>,
) -> ApiResult<PipeInfo> {
    st.controller
        .resume(&name)
        .await
        .map(Json)
        .map_err(pipeline_error)
}

async fn stop_pipeline(
    State(st): State<AppState>,
    Path(name): Path<String>,
) -> ApiResult<PipeInfo> {
    st.controller
        .stop(&name)
        .await
        .map(Json)
        .map_err(pipeline_error)
}

async fn reset_pipeline(
    State(st): State<AppState>,
    Path(name): Path<String>,
) -> ApiResult<PipeInfo> {
    st.controller
        .reset(&name)
        .await
        .map(Json)
        .map_err(pipeline_error)
}

async fn rebase_pipeline(
    State(st): State<AppState>,
    Path(name): Path<String>,
) -> ApiResult<PipeInfo> {
    st.controller
        .rebase(&name)
        .await
        .map(Json)
        .map_err(pipeline_error)
}

async fn delete_pipeline(
    State(st): State<AppState>,
    Path(name): Path<String>,
) -> Result<StatusCode, (StatusCode, Json<crate::errors::ApiError>)> {
    // delete returns StatusCode directly, not wrapped in ApiResult
    st.controller
        .delete(&name)
        .await
        .map(|_| StatusCode::NO_CONTENT)
        .map_err(pipeline_error)
}

// ── DLQ handlers ─────────────────────────────────────────────────────────────

#[derive(Deserialize)]
struct DlqPeekParams {
    #[serde(default = "default_dlq_limit")]
    limit: usize,
    sink_id: Option<String>,
    error_kind: Option<String>,
}

fn default_dlq_limit() -> usize {
    50
}

async fn handle_dlq_peek(
    State(st): State<AppState>,
    Path(name): Path<String>,
    Query(params): Query<DlqPeekParams>,
) -> ApiResult<Vec<Value>> {
    let limit = params.limit.min(1000);
    // A filter applies to the whole queue, not to its first `limit`
    // entries: a match deeper in the queue is still found.
    let filtered = params.sink_id.is_some() || params.error_kind.is_some();
    let scan = if filtered {
        let count = st
            .controller
            .dlq_count(&name)
            .await
            .map_err(pipeline_error)?;
        usize::try_from(count).unwrap_or(usize::MAX)
    } else {
        limit
    };
    let mut entries = st
        .controller
        .dlq_peek(&name, scan)
        .await
        .map_err(pipeline_error)?;

    // Server-side filtering by sink_id and error_kind.
    if let Some(ref sink_id) = params.sink_id {
        entries.retain(|e| {
            e.get("meta")
                .and_then(|m| m.get("sink_id"))
                .and_then(|v| v.as_str())
                .map(|s| s == sink_id)
                .unwrap_or(false)
        });
    }
    if let Some(ref error_kind) = params.error_kind {
        entries.retain(|e| {
            e.get("meta")
                .and_then(|m| m.get("error_kind"))
                .and_then(|v| v.as_str())
                .map(|s| s == error_kind)
                .unwrap_or(false)
        });
    }
    entries.truncate(limit);

    Ok(Json(entries))
}

#[derive(Serialize)]
struct DlqCountResponse {
    count: u64,
}

async fn handle_dlq_count(
    State(st): State<AppState>,
    Path(name): Path<String>,
) -> ApiResult<DlqCountResponse> {
    let count = st
        .controller
        .dlq_count(&name)
        .await
        .map_err(pipeline_error)?;
    Ok(Json(DlqCountResponse { count }))
}

#[derive(Deserialize)]
struct DlqAckRequest {
    up_to_seq: u64,
}

#[derive(Serialize)]
struct DlqAckResponse {
    acked: usize,
}

async fn handle_dlq_ack(
    State(st): State<AppState>,
    Path(name): Path<String>,
    Json(body): Json<DlqAckRequest>,
) -> ApiResult<DlqAckResponse> {
    let acked = st
        .controller
        .dlq_ack(&name, body.up_to_seq)
        .await
        .map_err(pipeline_error)?;
    Ok(Json(DlqAckResponse { acked }))
}

#[derive(Serialize)]
struct DlqPurgeResponse {
    purged: usize,
}

async fn handle_dlq_purge(
    State(st): State<AppState>,
    Path(name): Path<String>,
) -> ApiResult<DlqPurgeResponse> {
    let purged = st
        .controller
        .dlq_purge(&name)
        .await
        .map_err(pipeline_error)?;
    Ok(Json(DlqPurgeResponse { purged }))
}

// ── Checkpoint inspection handler ────────────────────────────────────────────

async fn handle_incidents(
    State(st): State<AppState>,
    Path(name): Path<String>,
) -> ApiResult<Value> {
    st.controller
        .incidents(&name)
        .await
        .map(Json)
        .map_err(pipeline_error)
}

async fn handle_incident(
    State(st): State<AppState>,
    Path((name, id)): Path<(String, String)>,
) -> ApiResult<Value> {
    st.controller
        .incident(&name, &id)
        .await
        .map(Json)
        .map_err(pipeline_error)
}

async fn handle_acknowledge_incident(
    State(st): State<AppState>,
    Path((name, id)): Path<(String, String)>,
    peer: Option<
        axum::Extension<axum::extract::ConnectInfo<std::net::SocketAddr>>,
    >,
    Json(req): Json<AcknowledgeRequest>,
) -> ApiResult<Value> {
    if req.asserted_actor.trim().is_empty() || req.reason.trim().is_empty() {
        return Err(pipeline_error(PipelineAPIError::BadRequest(
            "asserted_actor and reason are required".into(),
        )));
    }
    // The connection's peer address, when the server records it; never a
    // client-supplied header.
    let origin = peer.map(|axum::Extension(info)| info.0.ip().to_string());
    st.controller
        .acknowledge_incident(&name, &id, req, origin)
        .await
        .map(Json)
        .map_err(pipeline_error)
}

async fn handle_checkpoints(
    State(st): State<AppState>,
    Path(name): Path<String>,
) -> ApiResult<Vec<CheckpointInfo>> {
    st.controller
        .checkpoints(&name)
        .await
        .map(Json)
        .map_err(pipeline_error)
}

// ── Replay handlers ────────────────────────────────────────────────────────────

async fn handle_replay_start(
    State(st): State<AppState>,
    Path(name): Path<String>,
    Json(body): Json<ReplayStartRequest>,
) -> ApiResult<ReplayStartResponse> {
    st.controller
        .replay_start(&name, body)
        .await
        .map(Json)
        .map_err(pipeline_error)
}

async fn handle_replay_status(
    State(st): State<AppState>,
    Path(name): Path<String>,
) -> ApiResult<Option<ReplayJobStatus>> {
    st.controller
        .replay_status(&name)
        .await
        .map(Json)
        .map_err(pipeline_error)
}

/// A table job request: the tables (`schema.table`), an optional request
/// id (a retried request with the same id answers its job) and the sinks
/// that resync their target tables.
#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
pub struct SnapshotJobRequest {
    pub tables: Vec<String>,
    #[serde(default)]
    pub request_id: Option<String>,
    /// Sinks that resync their target tables with this job (sinks that
    /// support it: `postgres`).
    #[serde(default)]
    pub resync: Vec<String>,
}

async fn handle_snapshot_job_create(
    State(st): State<AppState>,
    Path((name, source)): Path<(String, String)>,
    Json(body): Json<SnapshotJobRequest>,
) -> Result<
    (StatusCode, Json<Value>),
    (StatusCode, Json<crate::errors::ApiError>),
> {
    st.controller
        .snapshot_job_create(&name, &source, body)
        .await
        .map(|v| (StatusCode::ACCEPTED, Json(v)))
        .map_err(pipeline_error)
}

async fn handle_snapshot_jobs(
    State(st): State<AppState>,
    Path((name, source)): Path<(String, String)>,
) -> ApiResult<Value> {
    st.controller
        .snapshot_jobs(&name, &source)
        .await
        .map(Json)
        .map_err(pipeline_error)
}

async fn handle_snapshot_job(
    State(st): State<AppState>,
    Path((name, source, id)): Path<(String, String, u64)>,
) -> ApiResult<Value> {
    st.controller
        .snapshot_job(&name, &source, id)
        .await
        .map(Json)
        .map_err(pipeline_error)
}

async fn handle_snapshot_job_cancel(
    State(st): State<AppState>,
    Path((name, source, id)): Path<(String, String, u64)>,
) -> ApiResult<Value> {
    st.controller
        .snapshot_job_cancel(&name, &source, id)
        .await
        .map(Json)
        .map_err(pipeline_error)
}

async fn handle_replay_cancel(
    State(st): State<AppState>,
    Path(name): Path<String>,
) -> Result<StatusCode, (StatusCode, Json<crate::errors::ApiError>)> {
    st.controller
        .replay_cancel(&name)
        .await
        .map(|_| StatusCode::NO_CONTENT)
        .map_err(pipeline_error)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        body::{Body, to_bytes},
        http::{Method, Request},
    };
    use deltaforge_config::{
        BatchConfig, Metadata, MysqlSrcCfg, RedisSinkCfg, SinkCfg, SnapshotCfg,
        SourceCfg, Spec,
    };
    use tower::ServiceExt;

    fn sample_pipe_info() -> PipeInfo {
        PipeInfo {
            name: "demo".to_string(),
            status: "running".to_string(),
            capture_start: None,
            spec: deltaforge_config::PipelineSpec {
                metadata: Metadata {
                    name: "demo".to_string(),
                    tenant: "acme".to_string(),
                    labels: Default::default(),
                    annotations: Default::default(),
                },
                spec: Spec {
                    metrics: Default::default(),
                    sharding: None,
                    source: SourceCfg::Mysql(MysqlSrcCfg {
                        id: "mysql".to_string(),
                        dsn: Some("mysql://root:root@localhost/db".to_string()),
                        dsn_secret: None,
                        credentials: None,
                        tables: vec![],
                        table_options: Default::default(),
                        outbox: None,
                        snapshot: SnapshotCfg::default(),
                        on_schema_drift:
                            deltaforge_config::OnSchemaDrift::Adapt,
                        rotation: None,
                        type_mapping: Default::default(),
                        proofs: Default::default(),
                        decode_workers: None,
                        selection_cache_bytes: None,
                    }),
                    processors: vec![],
                    sinks: vec![SinkCfg::Redis(RedisSinkCfg {
                        tls: None,
                        id: "redis".to_string(),
                        uri: "redis://localhost".to_string(),
                        uri_secret: None,
                        credentials: None,
                        stream: "events".to_string(),
                        key: None,
                        required: Some(true),
                        send_timeout_secs: Some(3),
                        batch_timeout_secs: Some(3),
                        connect_timeout_secs: Some(3),
                        envelope: deltaforge_config::EnvelopeCfg::Debezium,
                        encoding: deltaforge_config::EncodingCfg::Json,
                        filter: None,
                        json_wide_integers: Default::default(),
                    })],
                    connection_policy: None,
                    batch: Some(BatchConfig::default()),
                    commit_policy: None,
                    sink_batch_deadline_secs: None,
                    schema_sensing: Default::default(),
                    journal: None,
                    secrets: None,
                },
            },
            ops: None,
            incidents: None,
            recovery: None,
            restore_error: None,
            overlay: None,
            hold: None,
        }
    }

    #[derive(Clone)]
    struct MockController {
        info: PipeInfo,
    }

    #[async_trait]
    impl PipelineController for MockController {
        async fn list(&self) -> Vec<PipeInfo> {
            vec![self.info.clone()]
        }

        async fn get(&self, name: &str) -> Result<PipeInfo, PipelineAPIError> {
            if name == self.info.name {
                Ok(self.info.clone())
            } else {
                Err(PipelineAPIError::NotFound(name.to_string()))
            }
        }

        async fn create(
            &self,
            _spec: PipelineSpec,
            _opts: crate::pipelines::SaveOptions,
        ) -> Result<PipeInfo, PipelineAPIError> {
            Ok(self.info.clone())
        }

        async fn patch(
            &self,
            _name: &str,
            _patch: Value,
            _opts: crate::pipelines::SaveOptions,
        ) -> Result<PipeInfo, PipelineAPIError> {
            Ok(self.info.clone())
        }

        async fn pause(
            &self,
            _name: &str,
        ) -> Result<PipeInfo, PipelineAPIError> {
            Ok(self.info.clone())
        }

        async fn resume(
            &self,
            _name: &str,
        ) -> Result<PipeInfo, PipelineAPIError> {
            Ok(self.info.clone())
        }

        async fn stop(
            &self,
            _name: &str,
        ) -> Result<PipeInfo, PipelineAPIError> {
            Ok(self.info.clone())
        }

        async fn delete(&self, name: &str) -> Result<(), PipelineAPIError> {
            if name == self.info.name {
                Ok(())
            } else {
                Err(PipelineAPIError::NotFound(name.to_string()))
            }
        }
    }

    #[tokio::test]
    async fn test_list_pipelines() {
        let app = router(AppState {
            controller: Arc::new(MockController {
                info: sample_pipe_info(),
            }),
        });

        let resp = app
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/pipelines")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(StatusCode::OK, resp.status());
        let body = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        let pipelines: Vec<PipeInfo> = serde_json::from_slice(&body).unwrap();
        assert_eq!(pipelines.len(), 1);
        assert_eq!(pipelines[0].name, "demo");
    }

    #[tokio::test]
    async fn test_get_pipeline_found() {
        let app = router(AppState {
            controller: Arc::new(MockController {
                info: sample_pipe_info(),
            }),
        });

        let resp = app
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/pipelines/demo")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(StatusCode::OK, resp.status());
        let body = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        let pipeline: PipeInfo = serde_json::from_slice(&body).unwrap();
        assert_eq!(pipeline.name, "demo");
        assert_eq!(pipeline.status, "running");
    }

    #[tokio::test]
    async fn test_get_pipeline_not_found() {
        let app = router(AppState {
            controller: Arc::new(MockController {
                info: sample_pipe_info(),
            }),
        });

        let resp = app
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/pipelines/nonexistent")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(StatusCode::NOT_FOUND, resp.status());
    }

    #[tokio::test]
    async fn test_delete_pipeline_success() {
        let app = router(AppState {
            controller: Arc::new(MockController {
                info: sample_pipe_info(),
            }),
        });

        let resp = app
            .oneshot(
                Request::builder()
                    .method(Method::DELETE)
                    .uri("/pipelines/demo")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(StatusCode::NO_CONTENT, resp.status());
    }

    #[tokio::test]
    async fn test_delete_pipeline_not_found() {
        let app = router(AppState {
            controller: Arc::new(MockController {
                info: sample_pipe_info(),
            }),
        });

        let resp = app
            .oneshot(
                Request::builder()
                    .method(Method::DELETE)
                    .uri("/pipelines/nonexistent")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(StatusCode::NOT_FOUND, resp.status());
    }

    /// A controller with working replay endpoints, recording the last start request.
    #[derive(Clone, Default)]
    struct ReplayMock {
        last_from_seq: Arc<std::sync::Mutex<Option<u64>>>,
        has_job: bool,
        /// When set, replay_start returns this error instead of succeeding.
        start_err: Option<&'static str>,
    }

    #[async_trait]
    impl PipelineController for ReplayMock {
        async fn list(&self) -> Vec<PipeInfo> {
            vec![]
        }
        async fn get(&self, name: &str) -> Result<PipeInfo, PipelineAPIError> {
            Err(PipelineAPIError::NotFound(name.to_string()))
        }
        async fn create(
            &self,
            _spec: deltaforge_config::PipelineSpec,
            _opts: crate::pipelines::SaveOptions,
        ) -> Result<PipeInfo, PipelineAPIError> {
            Err(PipelineAPIError::Failed(anyhow::anyhow!("no")))
        }
        async fn patch(
            &self,
            name: &str,
            _p: Value,
            _opts: crate::pipelines::SaveOptions,
        ) -> Result<PipeInfo, PipelineAPIError> {
            Err(PipelineAPIError::NotFound(name.to_string()))
        }
        async fn pause(
            &self,
            name: &str,
        ) -> Result<PipeInfo, PipelineAPIError> {
            Err(PipelineAPIError::NotFound(name.to_string()))
        }
        async fn resume(
            &self,
            name: &str,
        ) -> Result<PipeInfo, PipelineAPIError> {
            Err(PipelineAPIError::NotFound(name.to_string()))
        }
        async fn stop(&self, name: &str) -> Result<PipeInfo, PipelineAPIError> {
            Err(PipelineAPIError::NotFound(name.to_string()))
        }
        async fn delete(&self, _name: &str) -> Result<(), PipelineAPIError> {
            Ok(())
        }

        async fn replay_start(
            &self,
            _name: &str,
            req: ReplayStartRequest,
        ) -> Result<ReplayStartResponse, PipelineAPIError> {
            *self.last_from_seq.lock().unwrap() = Some(req.from_seq);
            match self.start_err {
                Some("conflict") => Err(PipelineAPIError::Conflict(
                    "already active".to_string(),
                )),
                Some("bad") => Err(PipelineAPIError::BadRequest(
                    "invalid range".to_string(),
                )),
                _ => Ok(ReplayStartResponse {
                    job_id: "job-xyz".to_string(),
                }),
            }
        }
        async fn replay_status(
            &self,
            _name: &str,
        ) -> Result<Option<ReplayJobStatus>, PipelineAPIError> {
            Ok(self.has_job.then(|| ReplayJobStatus {
                job_id: "job-xyz".into(),
                phase: "running".into(),
                cursor: 5,
                from_seq: 0,
                through_seq: None,
                selected_sinks: vec!["kafka".into()],
                staged_sinks: vec![],
                dry_run: false,
                allow_duplicates: false,
                created_at_ms: 1,
                updated_at_ms: 2,
                error: None,
            }))
        }
        async fn replay_cancel(
            &self,
            _name: &str,
        ) -> Result<(), PipelineAPIError> {
            Ok(())
        }
        async fn dlq_peek(
            &self,
            _name: &str,
            limit: usize,
        ) -> Result<Vec<Value>, PipelineAPIError> {
            Ok(["a", "a", "b"]
                .iter()
                .enumerate()
                .map(|(i, s)| serde_json::json!({"seq": i, "meta": {"sink_id": s}}))
                .take(limit)
                .collect())
        }
        async fn dlq_count(
            &self,
            _name: &str,
        ) -> Result<u64, PipelineAPIError> {
            Ok(3)
        }
        async fn snapshot_job_create(
            &self,
            name: &str,
            source: &str,
            req: SnapshotJobRequest,
        ) -> Result<Value, PipelineAPIError> {
            Ok(serde_json::json!({
                "pipeline": name, "source": source, "id": 1,
                "tables": req.tables, "request_id": req.request_id,
            }))
        }
        async fn snapshot_job(
            &self,
            _name: &str,
            _source: &str,
            id: u64,
        ) -> Result<Value, PipelineAPIError> {
            Ok(serde_json::json!({ "id": id }))
        }
        async fn snapshot_job_cancel(
            &self,
            _name: &str,
            _source: &str,
            id: u64,
        ) -> Result<Value, PipelineAPIError> {
            Err(PipelineAPIError::Conflict(format!("job {id} is finished")))
        }
    }

    #[tokio::test]
    async fn table_job_routes_reach_the_controller() {
        let app = router(AppState {
            controller: Arc::new(ReplayMock::default()),
        });
        let call = |method: Method, uri: &str, body: Option<Value>| {
            let app = app.clone();
            let req = Request::builder()
                .method(method)
                .uri(uri)
                .header("content-type", "application/json")
                .body(match body {
                    Some(b) => Body::from(b.to_string()),
                    None => Body::empty(),
                })
                .unwrap();
            async move {
                let resp = app.oneshot(req).await.unwrap();
                let status = resp.status();
                let bytes =
                    to_bytes(resp.into_body(), usize::MAX).await.unwrap();
                (status, serde_json::from_slice::<Value>(&bytes).ok())
            }
        };
        let (status, body) = call(
            Method::POST,
            "/pipelines/demo/sources/pg/snapshots",
            Some(
                serde_json::json!({"tables": ["public.t"], "request_id": "r1"}),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED);
        let body = body.unwrap();
        assert_eq!(body["source"], "pg");
        assert_eq!(body["tables"][0], "public.t");
        assert_eq!(body["request_id"], "r1");
        let (status, body) =
            call(Method::GET, "/pipelines/demo/sources/pg/snapshots/3", None)
                .await;
        assert_eq!(
            (status, body.unwrap()["id"].clone()),
            (StatusCode::OK, 3.into())
        );
        let (status, _) = call(
            Method::POST,
            "/pipelines/demo/sources/pg/snapshots/9/cancel",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT);
        // Without an implementation the endpoints refuse.
        let (status, _) =
            call(Method::GET, "/pipelines/demo/sources/pg/snapshots", None)
                .await;
        assert!(status.is_server_error() || status.is_client_error());
    }

    /// A filtered peek finds a match past the first `limit` entries.
    #[tokio::test]
    async fn a_dlq_filter_searches_the_whole_queue() {
        let app = router(AppState {
            controller: Arc::new(ReplayMock::default()),
        });
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/pipelines/demo/journal/dlq?limit=1&sink_id=b")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(StatusCode::OK, resp.status());
        let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        let out: Vec<Value> = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(out[0]["seq"], 2);
    }

    #[tokio::test]
    async fn replay_start_returns_job_id() {
        let mock = ReplayMock::default();
        let app = router(AppState {
            controller: Arc::new(mock.clone()),
        });
        let body = serde_json::json!({
            "selected_sinks": ["kafka"],
            "from_seq": 42
        });
        let resp = app
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/pipelines/demo/journal/replay")
                    .header("content-type", "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(StatusCode::OK, resp.status());
        let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        let out: ReplayStartResponse = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(out.job_id, "job-xyz");
        assert_eq!(*mock.last_from_seq.lock().unwrap(), Some(42));
    }

    #[tokio::test]
    async fn replay_status_reports_job_or_null() {
        // No active job -> null.
        let app = router(AppState {
            controller: Arc::new(ReplayMock::default()),
        });
        let resp = app
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/pipelines/demo/journal/replay")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(StatusCode::OK, resp.status());
        let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        let out: Option<ReplayJobStatus> =
            serde_json::from_slice(&bytes).unwrap();
        assert!(out.is_none());

        // Active job -> populated status.
        let app = router(AppState {
            controller: Arc::new(ReplayMock {
                has_job: true,
                ..Default::default()
            }),
        });
        let resp = app
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/pipelines/demo/journal/replay")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        let out: Option<ReplayJobStatus> =
            serde_json::from_slice(&bytes).unwrap();
        assert_eq!(out.unwrap().phase, "running");
    }

    #[tokio::test]
    async fn replay_cancel_returns_no_content() {
        let app = router(AppState {
            controller: Arc::new(ReplayMock::default()),
        });
        let resp = app
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/pipelines/demo/journal/replay/cancel")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(StatusCode::NO_CONTENT, resp.status());
    }

    #[tokio::test]
    async fn replay_start_maps_client_errors_to_status_codes() {
        for (flag, want) in [
            ("conflict", StatusCode::CONFLICT),
            ("bad", StatusCode::BAD_REQUEST),
        ] {
            let app = router(AppState {
                controller: Arc::new(ReplayMock {
                    start_err: Some(flag),
                    ..Default::default()
                }),
            });
            let body = serde_json::json!({ "selected_sinks": ["kafka"], "from_seq": 0 });
            let resp = app
                .oneshot(
                    Request::builder()
                        .method(Method::POST)
                        .uri("/pipelines/demo/journal/replay")
                        .header("content-type", "application/json")
                        .body(Body::from(body.to_string()))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(want, resp.status(), "flag {flag}");
        }
    }

    #[tokio::test]
    async fn replay_start_defaults_to_error_without_impl() {
        // MockController does not override replay_start -> trait default errors -> 500.
        let app = router(AppState {
            controller: Arc::new(MockController {
                info: sample_pipe_info(),
            }),
        });
        let body =
            serde_json::json!({ "selected_sinks": ["kafka"], "from_seq": 0 });
        let resp = app
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/pipelines/demo/journal/replay")
                    .header("content-type", "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(StatusCode::INTERNAL_SERVER_ERROR, resp.status());
    }
}
