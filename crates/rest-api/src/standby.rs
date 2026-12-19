//! Standby mode (`--standby`) and HA mode answers.
//!
//! A standby server serves the API while it waits for the store gate. Until
//! it holds the gate it has no pipeline: `/health` is 200, `/ready` is 503
//! with the holder it waits for, and every other route is 503 `standby`.
//! `/ready?standby=ok` is 200 on a waiting standby: a Kubernetes readiness
//! probe uses it, so that a rollout or a node drain does not wait for a
//! standby to become active. After a takeover it is the normal `/ready`.
//! When it takes the gate over, [`Standby::activate`] puts the full router
//! behind the same listener.
//!
//! In HA mode the pipelines come only from the config file, which every
//! server reads: a pipeline made, changed, deleted, paused, resumed or
//! stopped through the API would be lost on a takeover, so
//! [`refuse_pipeline_changes`] refuses those calls with 409
//! `config_managed`.

use std::sync::{Arc, OnceLock};

use axum::Router;
use axum::extract::Request;
use axum::http::{Method, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use parking_lot::Mutex;
use serde::Serialize;
use tower::ServiceExt as _;

/// The store gate holder a standby waits for (no secrets: the gate record
/// holds none).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Holder {
    pub host: String,
    pub pid: u32,
    pub epoch: u64,
    /// When the holder acquired the gate (Unix milliseconds).
    pub since_ms: i64,
}

/// The API of a standby server: standby answers until [`Self::activate`].
#[derive(Clone, Default)]
pub struct Standby {
    active: Arc<OnceLock<Router>>,
    holder: Arc<Mutex<Option<Holder>>>,
}

impl Standby {
    pub fn new() -> Self {
        Self::default()
    }

    /// The holder seen at the last read of the gate (`None`: free).
    pub fn set_holder(&self, holder: Option<Holder>) {
        *self.holder.lock() = holder;
    }

    /// Serve `app` from now on. Only the first call has an effect.
    pub fn activate(&self, app: Router) {
        let _ = self.active.set(app);
    }

    /// The router to serve: standby answers, then the activated router.
    pub fn router(&self) -> Router {
        let me = self.clone();
        Router::new().fallback(move |req: Request| {
            let me = me.clone();
            async move { me.answer(req).await }
        })
    }

    async fn answer(&self, req: Request) -> Response {
        if let Some(app) = self.active.get() {
            return match app.clone().oneshot(req).await {
                Ok(resp) => resp,
                Err(never) => match never {},
            };
        }
        match req.uri().path() {
            "/health" => (
                StatusCode::OK,
                axum::Json(serde_json::json!({
                    "status": "healthy",
                    "standby": true,
                    "pipelines": 0,
                    "failed_pipelines": 0,
                })),
            )
                .into_response(),
            "/ready" => (
                if standby_ok(req.uri().query()) {
                    StatusCode::OK
                } else {
                    StatusCode::SERVICE_UNAVAILABLE
                },
                axum::Json(serde_json::json!({
                    "status": "standby",
                    "holder": *self.holder.lock(),
                })),
            )
                .into_response(),
            _ => (
                StatusCode::SERVICE_UNAVAILABLE,
                axum::Json(crate::errors::ApiError {
                    code: "standby",
                    message: "this server is a standby: it runs no pipeline \
                              until it takes the store gate over; send the \
                              request to the active server"
                        .into(),
                }),
            )
                .into_response(),
        }
    }
}

/// Whether the query of a `/ready` call accepts a waiting standby as ready.
fn standby_ok(query: Option<&str>) -> bool {
    query.is_some_and(|q| q.split('&').any(|p| p == "standby=ok"))
}

/// Whether `method path` makes, changes, deletes, pauses, resumes or stops
/// a pipeline.
fn changes_a_pipeline(method: &Method, path: &str) -> bool {
    let parts: Vec<&str> = path.trim_end_matches('/').split('/').collect();
    match parts.as_slice() {
        ["", "pipelines"] => method == Method::POST,
        ["", "pipelines", _] => {
            method == Method::PATCH || method == Method::DELETE
        }
        ["", "pipelines", _, "pause" | "resume" | "stop"] => {
            method == Method::POST
        }
        _ => false,
    }
}

async fn refuse_changes(req: Request, next: Next) -> Response {
    if changes_a_pipeline(req.method(), req.uri().path()) {
        return (
            StatusCode::CONFLICT,
            axum::Json(crate::errors::ApiError {
                code: "config_managed",
                message: "in HA mode (--standby) pipelines come from the \
                          config file only: a pipeline made, changed, \
                          deleted, paused, resumed or stopped through the \
                          API would be lost on a takeover. Change the \
                          config file of every server instead."
                    .into(),
            }),
        )
            .into_response();
    }
    next.run(req).await
}

/// `router` with the pipeline changes of HA mode refused (409
/// `config_managed`).
pub fn refuse_pipeline_changes(router: Router) -> Router {
    router.layer(axum::middleware::from_fn(refuse_changes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::routing::get;

    async fn call(app: &Router, method: &str, uri: &str) -> (u16, String) {
        let resp = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method(method)
                    .uri(uri)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = resp.status().as_u16();
        let body = axum::body::to_bytes(resp.into_body(), 1 << 20)
            .await
            .unwrap();
        (status, String::from_utf8(body.to_vec()).unwrap())
    }

    fn holder() -> Holder {
        Holder {
            host: "node-a".into(),
            pid: 7,
            epoch: 3,
            since_ms: 1_000,
        }
    }

    #[tokio::test]
    async fn a_standby_is_alive_not_ready_and_names_its_holder() {
        let s = Standby::new();
        let app = s.router();
        assert_eq!(call(&app, "GET", "/health").await.0, 200);
        let (status, body) = call(&app, "GET", "/ready").await;
        assert_eq!(status, 503);
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["status"], "standby");
        assert!(v["holder"].is_null());
        s.set_holder(Some(holder()));
        let (_, body) = call(&app, "GET", "/ready").await;
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["holder"]["host"], "node-a");
        assert_eq!(v["holder"]["pid"], 7);
        assert_eq!(v["holder"]["epoch"], 3);
    }

    #[tokio::test]
    async fn a_standby_is_ready_only_when_the_probe_accepts_a_standby() {
        let s = Standby::new();
        let app = s.router();
        s.set_holder(Some(holder()));
        let (status, body) = call(&app, "GET", "/ready?standby=ok").await;
        assert_eq!(status, 200);
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["status"], "standby");
        assert_eq!(v["holder"]["host"], "node-a");
        assert_eq!(call(&app, "GET", "/ready?x=1&standby=ok").await.0, 200);
        for uri in ["/ready?standby=no", "/ready?standby=okay", "/ready?x=1"] {
            assert_eq!(call(&app, "GET", uri).await.0, 503, "{uri}");
        }
        assert_eq!(call(&app, "GET", "/pipelines?standby=ok").await.0, 503);
        // After a takeover the query changes nothing: the normal /ready.
        s.activate(Router::new().route(
            "/ready",
            get(|| async { (StatusCode::SERVICE_UNAVAILABLE, "starting") }),
        ));
        assert_eq!(call(&app, "GET", "/ready?standby=ok").await.0, 503);
    }

    #[tokio::test]
    async fn a_standby_answers_every_other_route_with_standby() {
        let app = Standby::new().router();
        for (method, uri) in [
            ("GET", "/pipelines"),
            ("POST", "/pipelines"),
            ("GET", "/pipelines/p/checkpoints"),
            ("POST", "/validate"),
        ] {
            let (status, body) = call(&app, method, uri).await;
            assert_eq!(status, 503, "{method} {uri}");
            assert!(body.contains("\"code\":\"standby\""), "{body}");
        }
    }

    #[tokio::test]
    async fn an_activated_standby_serves_the_full_router() {
        let s = Standby::new();
        let app = s.router();
        s.activate(
            Router::new()
                .route("/ready", get(|| async { "ready" }))
                .route("/pipelines", get(|| async { "[]" })),
        );
        assert_eq!(call(&app, "GET", "/ready").await, (200, "ready".into()));
        assert_eq!(call(&app, "GET", "/pipelines").await, (200, "[]".into()));
        assert_eq!(call(&app, "GET", "/nothing").await.0, 404);
    }

    #[tokio::test]
    async fn ha_mode_refuses_every_pipeline_change() {
        let ok = || async { "ok" };
        let app = refuse_pipeline_changes(
            Router::new()
                .route("/pipelines", get(ok).post(ok))
                .route("/pipelines/{name}", get(ok).patch(ok).delete(ok))
                .route("/pipelines/{name}/{action}", axum::routing::post(ok))
                .route("/pipelines/{name}/journal/dlq", get(ok).delete(ok)),
        );
        for (method, uri) in [
            ("POST", "/pipelines"),
            ("POST", "/pipelines/"),
            ("PATCH", "/pipelines/p"),
            ("DELETE", "/pipelines/p"),
            ("POST", "/pipelines/p/pause"),
            ("POST", "/pipelines/p/resume"),
            ("POST", "/pipelines/p/stop"),
        ] {
            let (status, body) = call(&app, method, uri).await;
            assert_eq!(status, 409, "{method} {uri}");
            assert!(body.contains("\"code\":\"config_managed\""), "{body}");
        }
        for (method, uri) in [
            ("GET", "/pipelines"),
            ("GET", "/pipelines/p"),
            ("DELETE", "/pipelines/p/journal/dlq"),
            ("POST", "/pipelines/p/acknowledge"),
        ] {
            assert_eq!(call(&app, method, uri).await.0, 200, "{method} {uri}");
        }
    }
}
