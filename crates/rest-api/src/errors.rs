use axum::Json;
use axum::http::StatusCode;
use serde::Serialize;
use tracing::error;

#[derive(Debug)]
pub enum PipelineAPIError {
    NotFound(String),
    AlreadyExists(String),
    NameMismatch {
        expected: String,
        found: String,
    },
    /// A malformed or invalid client request (maps to 400).
    BadRequest(String),
    /// A conflict with current state, e.g. an already-active replay job (maps to 409).
    Conflict(String),
    /// The pipeline's source has not yet verified its server identity, so its
    /// schema registry scope does not exist yet (maps to 503, retryable). The
    /// message names the pipeline and the action to take.
    SchemaLineageNotEstablished(String),
    /// Retained state refuses the start or change (maps to 409): `code` is
    /// `RETAINED_STATE_INCOMPATIBLE` or `RETAINED_STATE_UNBOUND`.
    RetainedState {
        code: &'static str,
        message: String,
    },
    /// Whether retained state exists cannot be determined (maps to 503,
    /// retryable).
    RetainedStateUndetermined(String),
    /// The spec holds secrets inline, and the state store would save them
    /// in clear text (maps to 400 `INLINE_SECRET`). `fields` are paths.
    InlineSecret {
        fields: Vec<String>,
    },
    /// The change applies to a pipeline from the config file and cannot be
    /// saved in this mode (maps to 409 `config_managed`).
    ConfigManaged(String),
    /// A config pipeline and its saved overlay do not fit together (maps to
    /// 409 with `code`: `config_drift`, `config_overlay_invalid`,
    /// `config_name_conflict`, `overlay_unrepresentable`).
    ConfigOverlay {
        code: &'static str,
        message: String,
    },
    Failed(anyhow::Error),
}

/// The query parameter that accepts saving inline secrets in clear text.
pub const UNSAFE_STORE_SECRETS: &str = "unsafe_store_secrets";

/// Structured error response - parseable by automation and CLIs.
#[derive(Serialize)]
pub struct ApiError {
    pub code: &'static str,
    pub message: String,
}

/// Standard API result type used across all endpoint modules.
pub type ApiResult<T> = Result<Json<T>, (StatusCode, Json<ApiError>)>;

impl std::fmt::Display for PipelineAPIError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PipelineAPIError::NotFound(name) => {
                write!(f, "pipeline {name} not found")
            }
            PipelineAPIError::AlreadyExists(name) => {
                write!(f, "pipeline {name} already exists")
            }
            PipelineAPIError::NameMismatch { expected, found } => {
                write!(
                    f,
                    "pipeline name mismatch: expected {expected}, got {found}"
                )
            }
            PipelineAPIError::BadRequest(msg) => write!(f, "{msg}"),
            PipelineAPIError::Conflict(msg) => write!(f, "{msg}"),
            PipelineAPIError::SchemaLineageNotEstablished(msg) => {
                write!(f, "{msg}")
            }
            PipelineAPIError::RetainedState { message, .. } => {
                write!(f, "{message}")
            }
            PipelineAPIError::RetainedStateUndetermined(msg) => {
                write!(f, "{msg}")
            }
            PipelineAPIError::InlineSecret { fields } => write!(
                f,
                "the spec holds secrets inline at: {}. The state store saves \
                 the pipelines of the API, and it does not save a secret in \
                 clear text. Give each of these fields as a secret reference \
                 (provider env, file or vault), or pass \
                 ?{UNSAFE_STORE_SECRETS}=true to save them in clear text in \
                 the state store",
                fields.join(", ")
            ),
            PipelineAPIError::ConfigManaged(msg) => write!(f, "{msg}"),
            PipelineAPIError::ConfigOverlay { message, .. } => {
                write!(f, "{message}")
            }
            PipelineAPIError::Failed(e) => std::fmt::Display::fmt(e, f),
        }
    }
}

impl std::error::Error for PipelineAPIError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            PipelineAPIError::Failed(err) => Some(err.root_cause()),
            _ => None,
        }
    }
}

impl From<anyhow::Error> for PipelineAPIError {
    fn from(value: anyhow::Error) -> Self {
        PipelineAPIError::Failed(value)
    }
}

pub fn pipeline_error(err: PipelineAPIError) -> (StatusCode, Json<ApiError>) {
    error!(error=?err, "pipeline lifecycle operation failed");
    let (status, code) = match &err {
        PipelineAPIError::NotFound(_) => {
            (StatusCode::NOT_FOUND, "PIPELINE_NOT_FOUND")
        }
        PipelineAPIError::AlreadyExists(_) => {
            (StatusCode::CONFLICT, "PIPELINE_ALREADY_EXISTS")
        }
        PipelineAPIError::NameMismatch { .. } => {
            (StatusCode::BAD_REQUEST, "PIPELINE_NAME_MISMATCH")
        }
        PipelineAPIError::BadRequest(_) => {
            (StatusCode::BAD_REQUEST, "BAD_REQUEST")
        }
        PipelineAPIError::Conflict(_) => (StatusCode::CONFLICT, "CONFLICT"),
        PipelineAPIError::SchemaLineageNotEstablished(_) => (
            StatusCode::SERVICE_UNAVAILABLE,
            "SCHEMA_LINEAGE_NOT_ESTABLISHED",
        ),
        PipelineAPIError::RetainedState { code, .. } => {
            (StatusCode::CONFLICT, *code)
        }
        PipelineAPIError::RetainedStateUndetermined(_) => (
            StatusCode::SERVICE_UNAVAILABLE,
            "RETAINED_STATE_UNDETERMINED",
        ),
        PipelineAPIError::InlineSecret { .. } => {
            (StatusCode::BAD_REQUEST, "INLINE_SECRET")
        }
        PipelineAPIError::ConfigManaged(_) => {
            (StatusCode::CONFLICT, "config_managed")
        }
        PipelineAPIError::ConfigOverlay { code, .. } => {
            (StatusCode::CONFLICT, *code)
        }
        PipelineAPIError::Failed(_) => {
            (StatusCode::INTERNAL_SERVER_ERROR, "INTERNAL_ERROR")
        }
    };

    (
        status,
        Json(ApiError {
            code,
            message: err.to_string(),
        }),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_config_overlay_error_is_a_409_with_its_own_code() {
        let (status, body) = pipeline_error(PipelineAPIError::ConfigOverlay {
            code: "config_drift",
            message: "reset or rebase".into(),
        });
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(body.0.code, "config_drift");
        assert_eq!(body.0.message, "reset or rebase");
    }

    #[test]
    fn lineage_not_established_is_a_typed_retryable_503() {
        let (status, body) =
            pipeline_error(PipelineAPIError::SchemaLineageNotEstablished(
                "pipeline p: retry once the source is running".into(),
            ));
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body.0.code, "SCHEMA_LINEAGE_NOT_ESTABLISHED");
        assert!(body.0.message.contains("retry once the source is running"));
    }

    #[test]
    fn an_inline_secret_is_a_400_that_names_the_fields_and_the_override() {
        let (status, body) = pipeline_error(PipelineAPIError::InlineSecret {
            fields: vec![
                "spec.source.config.dsn".into(),
                "spec.sinks.0.config.password".into(),
            ],
        });
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body.0.code, "INLINE_SECRET");
        let m = &body.0.message;
        assert!(m.contains("spec.source.config.dsn"), "{m}");
        assert!(m.contains("spec.sinks.0.config.password"), "{m}");
        assert!(m.contains("?unsafe_store_secrets=true"), "{m}");
        assert!(m.contains("clear text"), "{m}");
    }
}
