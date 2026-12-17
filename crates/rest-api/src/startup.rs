//! Readiness while the server creates its configured pipelines.
//!
//! The API serves before the configured pipelines are created, so `/health`
//! answers while a pipeline start waits (for example on a sink that cannot
//! reach its broker). Until every configured pipeline is created, `/ready`
//! is 503 and names the pipelines still to create.

use std::sync::Arc;

use axum::extract::{Request, State};
use axum::http::StatusCode;
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use parking_lot::Mutex;

/// The configured pipelines not yet created. Empty when startup is done.
#[derive(Clone, Default)]
pub struct Startup(Arc<Mutex<Vec<String>>>);

impl Startup {
    /// Startup that still has to create `pipelines` (in this order).
    pub fn new(pipelines: Vec<String>) -> Self {
        Self(Arc::new(Mutex::new(pipelines)))
    }

    /// `name` is created.
    pub fn created(&self, name: &str) {
        self.0.lock().retain(|p| p != name);
    }

    /// The pipelines still to create.
    pub fn pending(&self) -> Vec<String> {
        self.0.lock().clone()
    }
}

async fn hold_ready(
    State(startup): State<Startup>,
    req: Request,
    next: Next,
) -> Response {
    if req.uri().path() == "/ready" {
        let pending = startup.pending();
        if !pending.is_empty() {
            let body = serde_json::json!({
                "status": "not_ready",
                "starting_up": true,
                "pipelines_to_create": pending,
            });
            return (StatusCode::SERVICE_UNAVAILABLE, axum::Json(body))
                .into_response();
        }
    }
    next.run(req).await
}

/// The router with `/ready` held at 503 until `startup` has no pipeline
/// left to create.
pub fn hold_ready_until_started(
    router: axum::Router,
    startup: Startup,
) -> axum::Router {
    router.layer(axum::middleware::from_fn_with_state(startup, hold_ready))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::routing::get;
    use tower::ServiceExt as _;

    async fn status(app: &axum::Router, uri: &str) -> u16 {
        app.clone()
            .oneshot(
                axum::http::Request::builder()
                    .uri(uri)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap()
            .status()
            .as_u16()
    }

    #[tokio::test]
    async fn ready_waits_for_every_configured_pipeline() {
        let startup = Startup::new(vec!["a".into(), "b".into()]);
        let app = hold_ready_until_started(
            axum::Router::new()
                .route("/health", get(|| async { "ok" }))
                .route("/ready", get(|| async { "ok" })),
            startup.clone(),
        );
        assert_eq!(status(&app, "/health").await, 200);
        assert_eq!(status(&app, "/ready").await, 503);
        startup.created("a");
        assert_eq!(startup.pending(), vec!["b".to_string()]);
        assert_eq!(status(&app, "/ready").await, 503);
        startup.created("b");
        assert_eq!(status(&app, "/ready").await, 200);
    }
}
