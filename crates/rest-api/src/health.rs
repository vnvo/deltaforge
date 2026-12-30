use axum::{
    Json, Router, extract::State, http::StatusCode, response::IntoResponse,
    routing::get,
};
use serde::Serialize;

use crate::pipelines::{AppState, PipeInfo};

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/health", get(healthz))
        .route("/ready", get(readyz))
        .route("/log-level", get(get_log_level))
        .route("/validate", axum::routing::post(validate_config))
        .with_state(state)
}

async fn healthz(State(st): State<AppState>) -> impl IntoResponse {
    // Liveness only: 200 while the process/API event loop is alive. A failed
    // pipeline is a *readiness* concern, not liveness - returning 503 here would
    // make Kubernetes restart the whole process for an intentionally fail-closed
    // pipeline (e.g. schema drift under Halt), looping forever. Use /ready to
    // gate traffic and surface failed pipelines.
    let pipelines = st.controller.list().await;
    let failed = pipelines.iter().filter(|p| p.status == "failed").count();
    let body = serde_json::json!({
        "status": "healthy",
        "pipelines": pipelines.len(),
        "failed_pipelines": failed,
    });
    (StatusCode::OK, Json(body)).into_response()
}

#[derive(Serialize)]
struct ReadyStatus {
    status: &'static str,
    pipelines: Vec<PipeInfo>,
}

async fn readyz(State(st): State<AppState>) -> impl IntoResponse {
    // Readiness reflects pipeline health: a failed pipeline makes the instance
    // not-ready (503) and names the offender, so Kubernetes removes it from Service
    // endpoints. Otherwise 200 with the current pipeline states.
    // A pipeline also keeps the instance not-ready while it has a blocking
    // incident that is open or only acknowledged: an acknowledgement means an
    // operator has seen it, not that it is safe; while a recovery is pending;
    // and while it is `starting` (its capture boundary is not yet published,
    // so changes committed now may not be captured). Paused and stopped
    // pipelines are operator intent and do not hold readiness back. A held
    // pipeline (config drift, a name conflict) is not: an operator must act.
    let pipelines = st.controller.list().await;
    let failed: Vec<_> = pipelines
        .iter()
        .filter(|p| p.status == "failed")
        .map(|p| p.name.clone())
        .collect();
    let starting: Vec<_> = pipelines
        .iter()
        .filter(|p| p.status == "starting")
        .map(|p| p.name.clone())
        .collect();
    let blocked: Vec<_> = pipelines
        .iter()
        .filter(|p| {
            p.status == "failed"
                || p.status == "starting"
                || p.incidents.as_ref().is_some_and(|i| i.blocks_readiness())
                || p.recovery.is_some()
                || p.hold.is_some()
        })
        .map(|p| {
            let i = p.incidents.clone().unwrap_or_default();
            serde_json::json!({
                "name": p.name,
                "status": p.status,
                "primary_incident": i.primary,
                "durability_pending": i.durability_pending,
                "store_unavailable": i.store_unavailable,
                "blocking_incidents": i.blocking.iter().map(|b| serde_json::json!({
                    "incident_id": b.get("incident_id"),
                    "reason_code": b.get("reason_code"),
                    "status": b.get("status"),
                    "durable": b.get("durable"),
                })).collect::<Vec<_>>(),
                "overflow_blocking": i.overflow_blocking,
                "recovery": p.recovery,
                "hold": p.hold,
            })
        })
        .collect();

    if !blocked.is_empty() {
        let body = serde_json::json!({
            "status": "not_ready",
            "failed_pipelines": failed,
            "starting_pipelines": starting,
            "blocked_pipelines": blocked,
        });
        return (StatusCode::SERVICE_UNAVAILABLE, Json(body)).into_response();
    }
    Json(ReadyStatus {
        status: "ready",
        pipelines,
    })
    .into_response()
}

// ── Log level ────────────────────────────────────────────────────────────────

#[derive(Serialize)]
struct LogLevelResponse {
    level: String,
}

async fn get_log_level() -> Json<LogLevelResponse> {
    let level =
        std::env::var("RUST_LOG").unwrap_or_else(|_| "info".to_string());
    Json(LogLevelResponse { level })
}

// ── Config validation ────────────────────────────────────────────────────────

/// Validate a pipeline config without creating it. Accepts JSON body.
/// Returns {"valid": true, ...} or {"valid": false, "error": "..."}.
async fn validate_config(
    Json(body): Json<serde_json::Value>,
) -> impl IntoResponse {
    match serde_json::from_value::<deltaforge_config::PipelineSpec>(body) {
        Ok(spec) => {
            let name = &spec.metadata.name;
            let source_type = match &spec.spec.source {
                deltaforge_config::SourceCfg::Mysql(_) => "mysql",
                deltaforge_config::SourceCfg::Mariadb(_) => "mariadb",
                deltaforge_config::SourceCfg::Postgres(_) => "postgres",
                deltaforge_config::SourceCfg::Mongodb(_) => "mongodb",
            };
            let sink_count = spec.spec.sinks.len();

            (
                StatusCode::OK,
                Json(serde_json::json!({
                    "valid": true,
                    "pipeline": name,
                    "source_type": source_type,
                    "sink_count": sink_count,
                })),
            )
                .into_response()
        }
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "valid": false,
                "error": e.to_string(),
            })),
        )
            .into_response(),
    }
}
