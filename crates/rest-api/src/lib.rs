use axum::Router;
pub mod auth;
mod errors;
mod health;
pub mod listener;
pub mod pipelines;
pub mod recovery;
mod reload;
mod schemas;
mod sensing;
pub mod standby;
pub mod startup;

pub use errors::{PipelineAPIError, pipeline_error};
pub use pipelines::{
    AppState, PipeInfo, PipelineController, PipelineRecovery, ReplayJobStatus,
    ReplayStartRequest, ReplayStartResponse,
};
pub use schemas::{
    ColumnInfo, ReloadResult, SchemaController, SchemaDetail, SchemaInfo,
    SchemaState, SchemaVersionInfo, TableReloadStatus,
};
pub use sensing::{
    CacheStats, ColumnDrift, DriftInfo, InferredField, InferredSchemaDetail,
    InferredSchemaInfo, SensingController, SensingState, TableCacheStats,
};

/// Build core router with health and pipeline management routes.
pub fn router(state: AppState) -> Router {
    let health_state = state.clone();
    let health = health::router(health_state);
    let pipeline_mgmt = pipelines::router(state);

    health.merge(pipeline_mgmt)
}

/// Build router with DB schema management routes.
pub fn router_with_schemas(
    app_state: AppState,
    schema_state: SchemaState,
) -> Router {
    router(app_state).merge(schemas::router(schema_state))
}

/// Build router with schema sensing and drift detection routes.
pub fn router_with_sensing(
    app_state: AppState,
    sensing_state: SensingState,
) -> Router {
    router(app_state).merge(sensing::router(sensing_state))
}

/// Build full router with all features.
pub fn router_full(
    app_state: AppState,
    schema_state: SchemaState,
    sensing_state: SensingState,
) -> Router {
    router(app_state)
        .merge(schemas::router(schema_state))
        .merge(sensing::router(sensing_state))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        body::{Body, to_bytes},
        http::{Method, Request, StatusCode},
    };
    use deltaforge_config::{
        BatchConfig, Metadata, MysqlSrcCfg, RedisSinkCfg, SinkCfg, SnapshotCfg,
        SourceCfg, Spec,
    };
    use serde_json::json;
    use std::sync::Arc;
    use tower::ServiceExt;

    #[derive(Clone)]
    struct HappyController {
        info: PipeInfo,
    }

    #[async_trait::async_trait]
    impl PipelineController for HappyController {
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
            _spec: deltaforge_config::PipelineSpec,
            _opts: crate::pipelines::SaveOptions,
        ) -> Result<PipeInfo, PipelineAPIError> {
            Ok(self.info.clone())
        }

        async fn patch(
            &self,
            _name: &str,
            _patch: serde_json::Value,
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

    #[derive(Clone)]
    struct ErrorController;

    #[async_trait::async_trait]
    impl PipelineController for ErrorController {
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
            Err(PipelineAPIError::AlreadyExists("demo".to_string()))
        }

        async fn patch(
            &self,
            _name: &str,
            _patch: serde_json::Value,
            _opts: crate::pipelines::SaveOptions,
        ) -> Result<PipeInfo, PipelineAPIError> {
            Err(PipelineAPIError::NotFound("missing".to_string()))
        }

        async fn pause(
            &self,
            _name: &str,
        ) -> Result<PipeInfo, PipelineAPIError> {
            Err(PipelineAPIError::Failed(anyhow::anyhow!("pause failed")))
        }

        async fn resume(
            &self,
            _name: &str,
        ) -> Result<PipeInfo, PipelineAPIError> {
            Err(PipelineAPIError::NameMismatch {
                expected: "demo".to_string(),
                found: "other".to_string(),
            })
        }

        async fn stop(
            &self,
            _name: &str,
        ) -> Result<PipeInfo, PipelineAPIError> {
            Err(PipelineAPIError::Failed(anyhow::anyhow!("stop failed")))
        }

        async fn delete(&self, name: &str) -> Result<(), PipelineAPIError> {
            Err(PipelineAPIError::NotFound(name.to_string()))
        }
    }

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

    fn sample_spec_json() -> Body {
        let spec = sample_pipe_info().spec;
        Body::from(serde_json::to_vec(&spec).expect("spec serialization"))
    }

    #[test]
    fn pipe_info_serialization_redacts_inline_source_password() {
        // Every public pipeline response is a PipeInfo, whose `spec` serializes
        // through the sanitized view; so no response can expose an inline password.
        let mut info = sample_pipe_info();
        if let SourceCfg::Mysql(c) = &mut info.spec.spec.source {
            c.dsn =
                Some("mysql://root:S3NT1NEL-restpw@localhost/db".to_string());
        }
        let json = serde_json::to_string(&info).unwrap();
        assert!(!json.contains("S3NT1NEL-restpw"), "leaked: {json}");
        assert!(json.contains("localhost"), "host must survive: {json}");
    }

    #[tokio::test]
    async fn health_routes_expose_pipeline_state() {
        let controller = HappyController {
            info: sample_pipe_info(),
        };
        let app = router(AppState {
            controller: Arc::new(controller),
        });

        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/health")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(StatusCode::OK, resp.status());
        let body = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["status"], "healthy");

        let ready = app
            .oneshot(
                Request::builder()
                    .uri("/ready")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(StatusCode::OK, ready.status());
        let payload: serde_json::Value = serde_json::from_slice(
            &to_bytes(ready.into_body(), usize::MAX)
                .await
                .expect("to bytes"),
        )
        .expect("ready payload");

        assert_eq!(payload["status"], json!("ready"));
        assert_eq!(payload["pipelines"][0]["name"], json!("demo"));
    }

    #[tokio::test]
    async fn a_pipeline_held_by_a_recovery_is_not_ready() {
        let mut info = sample_pipe_info();
        info.status = "stopped".to_string();
        info.recovery = Some(PipelineRecovery {
            state: "recovery_pending".into(),
            operation: Some("resnapshot".into()),
            proof: Some("abc".into()),
            step: Some(1),
            steps: Some(2),
            diverged: false,
        });
        let app = router(AppState {
            controller: Arc::new(HappyController { info }),
        });
        let ready = app
            .oneshot(
                Request::builder()
                    .uri("/ready")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(StatusCode::SERVICE_UNAVAILABLE, ready.status());
        let payload: serde_json::Value = serde_json::from_slice(
            &to_bytes(ready.into_body(), usize::MAX).await.unwrap(),
        )
        .unwrap();
        assert_eq!(
            payload["blocked_pipelines"][0]["recovery"]["state"],
            json!("recovery_pending")
        );
    }

    #[tokio::test]
    async fn a_held_config_pipeline_is_not_ready_and_names_its_hold() {
        let mut info = sample_pipe_info();
        info.status = "stopped".to_string();
        info.hold = Some(crate::pipelines::PipelineHold {
            code: "config_drift".into(),
            message: "the config file spec changed".into(),
        });
        let app = router(AppState {
            controller: Arc::new(HappyController { info }),
        });
        let ready = app
            .oneshot(
                Request::builder()
                    .uri("/ready")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(StatusCode::SERVICE_UNAVAILABLE, ready.status());
        let payload: serde_json::Value = serde_json::from_slice(
            &to_bytes(ready.into_body(), usize::MAX).await.unwrap(),
        )
        .unwrap();
        assert_eq!(
            payload["blocked_pipelines"][0]["hold"]["code"],
            json!("config_drift")
        );
    }

    #[tokio::test]
    async fn failed_pipeline_makes_ready_503_but_health_stays_200() {
        // A failed pipeline is a readiness concern, not a liveness one:
        //  - /health (liveness) MUST stay 200 so Kubernetes does not restart the
        //    whole process for an intentionally fail-closed pipeline (e.g. schema
        //    drift under Halt), which would loop forever.
        //  - /ready (readiness) returns 503 and names the failed pipeline so
        //    Kubernetes drains it from the Service.
        let mut info = sample_pipe_info();
        info.status = "failed".to_string();
        let app = router(AppState {
            controller: Arc::new(HappyController { info }),
        });

        // /health stays 200 (liveness) but reports the failed count.
        let health = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/health")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            StatusCode::OK,
            health.status(),
            "/health must stay 200 (liveness) even when a pipeline is failed"
        );
        let hbody: serde_json::Value = serde_json::from_slice(
            &to_bytes(health.into_body(), usize::MAX).await.unwrap(),
        )
        .unwrap();
        assert_eq!(hbody["status"], json!("healthy"));
        assert_eq!(hbody["failed_pipelines"], json!(1));

        // /ready returns 503 and names the offender.
        let ready = app
            .oneshot(
                Request::builder()
                    .uri("/ready")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            StatusCode::SERVICE_UNAVAILABLE,
            ready.status(),
            "/ready must return 503 when a pipeline is failed"
        );
        let payload: serde_json::Value = serde_json::from_slice(
            &to_bytes(ready.into_body(), usize::MAX).await.unwrap(),
        )
        .unwrap();
        assert_eq!(
            payload["failed_pipelines"],
            json!(["demo"]),
            "/ready must name the failed pipeline"
        );
    }

    /// An acknowledged blocking incident still blocks: a running pipeline
    /// that carries one keeps the instance not ready, and /ready names it.
    #[tokio::test]
    async fn an_acknowledged_blocking_incident_keeps_ready_503() {
        let mut info = sample_pipe_info();
        info.incidents = Some(crate::pipelines::PipelineIncidents {
            blocking: vec![json!({
                "incident_id": "abc",
                "reason_code": "pg_different_cluster",
                "status": {"state": "acknowledged"},
                "durable": true,
            })],
            ..Default::default()
        });
        let app = router(AppState {
            controller: Arc::new(HappyController { info }),
        });
        let ready = app
            .oneshot(
                Request::builder()
                    .uri("/ready")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(StatusCode::SERVICE_UNAVAILABLE, ready.status());
        let payload: serde_json::Value = serde_json::from_slice(
            &to_bytes(ready.into_body(), usize::MAX).await.unwrap(),
        )
        .unwrap();
        let blocked = &payload["blocked_pipelines"][0];
        assert_eq!(blocked["name"], json!("demo"));
        assert_eq!(blocked["status"], json!("running"));
        assert_eq!(
            blocked["blocking_incidents"][0]["incident_id"],
            json!("abc")
        );
    }

    /// One acknowledgement the endpoint passed to the controller: incident
    /// id, request, origin.
    type SeenAck =
        (String, crate::pipelines::AcknowledgeRequest, Option<String>);

    /// Records what the acknowledgement endpoint passes to the controller.
    #[derive(Clone, Default)]
    struct AckController {
        seen: Arc<parking_lot::Mutex<Vec<SeenAck>>>,
    }

    #[async_trait::async_trait]
    impl PipelineController for AckController {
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
            unimplemented!()
        }
        async fn patch(
            &self,
            _name: &str,
            _patch: serde_json::Value,
            _opts: crate::pipelines::SaveOptions,
        ) -> Result<PipeInfo, PipelineAPIError> {
            unimplemented!()
        }
        async fn pause(&self, _: &str) -> Result<PipeInfo, PipelineAPIError> {
            unimplemented!()
        }
        async fn resume(&self, _: &str) -> Result<PipeInfo, PipelineAPIError> {
            unimplemented!()
        }
        async fn stop(&self, _: &str) -> Result<PipeInfo, PipelineAPIError> {
            unimplemented!()
        }
        async fn delete(&self, _: &str) -> Result<(), PipelineAPIError> {
            unimplemented!()
        }
        async fn acknowledge_incident(
            &self,
            _name: &str,
            id: &str,
            req: crate::pipelines::AcknowledgeRequest,
            origin: Option<String>,
        ) -> Result<serde_json::Value, PipelineAPIError> {
            self.seen.lock().push((id.to_string(), req, origin));
            Ok(json!({"incident_id": id, "status": {"state": "acknowledged"}}))
        }
    }

    #[tokio::test]
    async fn acknowledgement_requires_fields_and_ignores_client_origin_headers()
    {
        let controller = AckController::default();
        let app = router(AppState {
            controller: Arc::new(controller.clone()),
        });
        let post = |body: serde_json::Value| {
            Request::builder()
                .method("POST")
                .uri("/pipelines/demo/incidents/abc/acknowledge")
                .header("content-type", "application/json")
                .header("x-forwarded-for", "203.0.113.9")
                .body(Body::from(body.to_string()))
                .unwrap()
        };
        let empty = app
            .clone()
            .oneshot(post(json!({"asserted_actor": "alice", "reason": " "})))
            .await
            .unwrap();
        assert_eq!(StatusCode::BAD_REQUEST, empty.status());
        assert!(controller.seen.lock().is_empty());

        let ok = app
            .oneshot(post(json!({"asserted_actor": "alice", "reason": "seen"})))
            .await
            .unwrap();
        assert_eq!(StatusCode::OK, ok.status());
        let seen = controller.seen.lock();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].0, "abc");
        assert_eq!(seen[0].1.asserted_actor, "alice");
        assert_eq!(
            seen[0].2, None,
            "the origin comes from the connection, never a client header"
        );
    }

    #[tokio::test]
    async fn ready_returns_200_when_all_pipelines_healthy() {
        let app = router(AppState {
            controller: Arc::new(HappyController {
                info: sample_pipe_info(),
            }),
        });
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/ready")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(StatusCode::OK, resp.status());
    }

    /// A starting pipeline (capture boundary not yet published) holds
    /// readiness back and is named; paused and stopped ones do not.
    #[tokio::test]
    async fn ready_returns_503_while_a_pipeline_is_starting() {
        let ready = |status: &str| {
            let mut info = sample_pipe_info();
            info.status = status.to_string();
            router(AppState {
                controller: Arc::new(HappyController { info }),
            })
            .oneshot(
                Request::builder()
                    .uri("/ready")
                    .body(Body::empty())
                    .unwrap(),
            )
        };
        let resp = ready("starting").await.unwrap();
        assert_eq!(StatusCode::SERVICE_UNAVAILABLE, resp.status());
        let body = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v["starting_pipelines"], json!(["demo"]));
        assert_eq!(v["blocked_pipelines"][0]["status"], "starting");
        for status in ["paused", "stopped", "running"] {
            assert_eq!(
                StatusCode::OK,
                ready(status).await.unwrap().status(),
                "{status}"
            );
        }
    }

    #[tokio::test]
    async fn pipeline_routes_surface_errors() {
        let controller = ErrorController;
        let app = router(AppState {
            controller: Arc::new(controller),
        });

        // Test create conflict
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/pipelines")
                    .header("content-type", "application/json")
                    .body(sample_spec_json())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(StatusCode::CONFLICT, resp.status());
        let body = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        let body_text = String::from_utf8(body.to_vec()).unwrap();
        assert!(body_text.contains("already exists"));

        // Test patch not found
        let patch = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::PATCH)
                    .uri("/pipelines/missing")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({"spec": {"batch": {"max_events": 5}}})
                            .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(StatusCode::NOT_FOUND, patch.status());

        // Test get not found
        let get_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/pipelines/missing")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(StatusCode::NOT_FOUND, get_resp.status());

        // Test delete not found
        let delete_resp = app
            .oneshot(
                Request::builder()
                    .method(Method::DELETE)
                    .uri("/pipelines/missing")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(StatusCode::NOT_FOUND, delete_resp.status());
    }
}
