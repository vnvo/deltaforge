//! PostgreSQL source error types and loop control.

use common::RetryOutcome;
use deltaforge_core::SourceError;
use thiserror::Error;
use tracing::{error, warn};

// =============================================================================
// PostgresSourceError - for helper functions (NOT the event loop)
// =============================================================================

#[derive(Debug, Error)]
pub enum PostgresSourceError {
    #[error("invalid postgres dsn: {0}")]
    InvalidDsn(String),

    #[error("replication connection failed: {0}")]
    ReplicationConnect(String),

    #[error("auth failed: {0}")]
    Auth(String),

    #[error("checkpoint error: {0}")]
    Checkpoint(String),

    #[error("LSN parse error: {0}")]
    LsnParse(String),

    #[error("schema resolution failed for {schema}.{table}: {details}")]
    Schema {
        schema: String,
        table: String,
        details: String,
    },

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("database error: {0}")]
    Database(String),
}

pub type PostgresSourceResult<T> = Result<T, PostgresSourceError>;

impl From<PostgresSourceError> for SourceError {
    fn from(e: PostgresSourceError) -> Self {
        match e {
            PostgresSourceError::InvalidDsn(msg) => SourceError::Incompatible {
                details: msg.into(),
            },
            PostgresSourceError::ReplicationConnect(msg) => {
                SourceError::Connect {
                    details: msg.into(),
                }
            }
            PostgresSourceError::Auth(msg) => SourceError::Auth {
                details: msg.into(),
            },
            PostgresSourceError::Checkpoint(msg) => SourceError::Checkpoint {
                details: msg.into(),
            },
            PostgresSourceError::LsnParse(msg) => SourceError::Incompatible {
                details: format!("LSN: {msg}").into(),
            },
            PostgresSourceError::Schema {
                schema,
                table,
                details,
            } => SourceError::Schema {
                details: format!("{schema}.{table}: {details}").into(),
            },
            PostgresSourceError::Io(e) => SourceError::Io(e),
            PostgresSourceError::Database(msg) => {
                SourceError::Other(anyhow::anyhow!("{msg}"))
            }
        }
    }
}

impl From<tokio_postgres::Error> for PostgresSourceError {
    fn from(e: tokio_postgres::Error) -> Self {
        PostgresSourceError::Database(e.to_string())
    }
}

// =============================================================================
// LoopControl - for event loop control flow
// =============================================================================

/// An in-stream pgoutput Relation message changed a tracked table's definition
/// (column added/removed/renamed or a type change). Carried by
/// [`LoopControl::SchemaDrift`] and handled per `on_schema_drift`: Adapt reloads
/// the schema and continues; Halt fails closed before any row decoded under the
/// changed schema is emitted.
#[derive(Debug, Clone)]
pub struct SchemaDrift {
    pub schema: String,
    pub table: String,
    /// Human-readable description of the detected change (old vs new columns).
    pub detail: String,
}

#[derive(Debug)]
pub enum LoopControl {
    Reconnect,
    /// Recovery reload (schema-not-loaded / transient catalog error). Always
    /// reloads regardless of `on_schema_drift`; distinct from [`Self::SchemaDrift`].
    ReloadSchema {
        schema: Option<String>,
        table: Option<String>,
    },
    /// A tracked table's definition changed mid-stream. Handled per the
    /// configured `on_schema_drift` policy.
    SchemaDrift(SchemaDrift),
    Stop,
    Fail(SourceError),
}

impl LoopControl {
    /// Classify RetryOutcome from watchdog/retry_async.
    pub fn from_replication_outcome<E: std::fmt::Display>(
        outcome: RetryOutcome<E>,
    ) -> Self {
        match outcome {
            RetryOutcome::Cancelled => Self::Stop,
            RetryOutcome::Timeout { .. } => Self::Reconnect,
            RetryOutcome::Failed(e)
            | RetryOutcome::Exhausted { last_error: e, .. } => {
                Self::from_error_message(&e.to_string())
            }
        }
    }

    /// Classify a failed replication read. A message over the configured
    /// limit fails closed with `pg_message_too_large` and never reconnects:
    /// the same limit would meet the same message again. `read_position` is
    /// the stream's read position before it. Everything else is classified
    /// as before.
    pub fn from_replication_read(
        outcome: RetryOutcome<pgwire_replication::PgWireError>,
        source_id: &str,
        read_position: &str,
    ) -> Self {
        match outcome {
            RetryOutcome::Failed(
                pgwire_replication::PgWireError::MessageTooLarge {
                    payload_bytes,
                    limit_bytes,
                },
            ) => {
                error!(
                    source_id,
                    payload_bytes,
                    limit_bytes,
                    "replication message over max_message_bytes; stopping \
                     without reconnecting"
                );
                Self::Fail(crate::incident_drafts::message_too_large(
                    source_id,
                    read_position,
                    payload_bytes,
                    limit_bytes,
                ))
            }
            other => Self::from_replication_outcome(other),
        }
    }

    /// Classify PgWireError (main event loop errors).
    #[allow(dead_code)]
    pub fn from_pgwire_error(err: pgwire_replication::PgWireError) -> Self {
        use pgwire_replication::PgWireError::*;

        match err {
            Io(ref err)
                if err.kind() == std::io::ErrorKind::PermissionDenied =>
            {
                error!(error = %err, kind = ?err.kind(), "permission denied");
                Self::Fail(SourceError::Auth {
                    details: format!("{err}").into(),
                })
            }
            Io(ref err)
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::ConnectionRefused
                        | std::io::ErrorKind::ConnectionReset
                        | std::io::ErrorKind::ConnectionAborted
                        | std::io::ErrorKind::BrokenPipe
                        | std::io::ErrorKind::TimedOut
                        | std::io::ErrorKind::UnexpectedEof
                ) =>
            {
                warn!(error = %err, kind = ?err.kind(), "IO error, will reconnect");
                Self::Reconnect
            }
            Io(err) => {
                warn!(error = %err, kind = ?err.kind(), "IO error, will reconnect");
                Self::Reconnect
            }

            Auth(msg) => {
                error!(error = %msg, "authentication failed");
                Self::Fail(SourceError::Auth {
                    details: msg.into(),
                })
            }

            Tls(msg) => {
                error!(error = %msg, "TLS error");
                Self::Fail(SourceError::Incompatible {
                    details: format!("TLS: {msg}").into(),
                })
            }

            Server(ref msg) => Self::classify_server_error(msg),

            Protocol(ref msg) if is_schema_error(msg) => {
                warn!(error = %msg, "schema error, will reload");
                Self::ReloadSchema {
                    schema: None,
                    table: None,
                }
            }
            Protocol(msg) => {
                warn!(error = %msg, "protocol error, will reconnect");
                Self::Reconnect
            }
            // Non-transient: a reconnect with the same limit would meet the
            // same message again.
            err @ MessageTooLarge { .. } => {
                error!(error = %err, "replication message over the limit");
                Self::Fail(SourceError::Incompatible {
                    details: err.to_string().into(),
                })
            }

            Task(msg) => {
                warn!(error = %msg, "task error, will reconnect");
                Self::Reconnect
            }

            Internal(msg) => {
                error!(error = %msg, "internal error");
                Self::Fail(SourceError::Other(anyhow::anyhow!(
                    "pgwire: {}",
                    msg
                )))
            }
            // PgWireError is non-exhaustive: an error this code does not
            // know fails closed.
            err => {
                error!(error = %err, "unclassified replication error");
                Self::Fail(SourceError::Other(anyhow::anyhow!("pgwire: {err}")))
            }
        }
    }

    /// Classify tokio_postgres errors (control plane queries).
    pub fn from_tokio_postgres_error(err: &tokio_postgres::Error) -> Self {
        // A TLS failure (refused setting, certificate, verification) is a
        // configuration or identity problem: a retry meets it again.
        if pg_tls::is_tls_error(err) {
            let msg = pg_tls::describe(err);
            error!(error = %msg, "TLS error");
            return Self::Fail(SourceError::Incompatible {
                details: format!("TLS: {msg}").into(),
            });
        }
        if let Some(db_err) = err.as_db_error() {
            let code = db_err.code().code();
            if code.starts_with("28") {
                return Self::Fail(SourceError::Auth {
                    details: err.to_string().into(),
                });
            }
            if code.starts_with("42") {
                return Self::ReloadSchema {
                    schema: None,
                    table: None,
                };
            }
            if code.starts_with("08")
                || code.starts_with("53")
                || code.starts_with("57")
            {
                return Self::Reconnect;
            }
        }
        Self::from_error_message(&err.to_string())
    }

    fn classify_server_error(msg: &str) -> Self {
        let lower = msg.to_lowercase();

        // Auth errors (28xxx)
        if lower.contains("28p01")
            || lower.contains("28000")
            || lower.contains("password authentication failed")
            || lower.contains("no pg_hba.conf entry")
        {
            error!(error = %msg, "auth failed");
            return Self::Fail(SourceError::Auth {
                details: msg.to_string().into(),
            });
        }

        // Schema errors (42xxx)
        if lower.contains("42p01")
            || lower.contains("42703")
            || lower.contains("42704")
            || is_schema_error(&lower)
        {
            warn!(error = %msg, "schema error, will reload");
            return Self::ReloadSchema {
                schema: None,
                table: None,
            };
        }

        // Slot errors
        if lower.contains("replication slot") {
            if lower.contains("does not exist") {
                error!(error = %msg, "slot not found");
                return Self::Fail(SourceError::Checkpoint {
                    details: msg.to_string().into(),
                });
            }
            if lower.contains("already active") {
                warn!(error = %msg, "slot in use, will retry");
                return Self::Reconnect;
            }
        }

        // WAL removed
        if lower.contains("requested wal segment") && lower.contains("removed")
        {
            error!(error = %msg, "WAL removed");
            return Self::Fail(SourceError::Checkpoint {
                details: msg.to_string().into(),
            });
        }

        // Admin shutdown (57P01) - this is retryable
        if lower.contains("57p01")
            || lower.contains("terminating connection")
            || lower.contains("administrator command")
        {
            warn!(error = %msg, "connection terminated by admin, will reconnect");
            return Self::Reconnect;
        }

        warn!(error = %msg, "server error, will reconnect");
        Self::Reconnect
    }

    fn from_error_message(msg: &str) -> Self {
        let lower = msg.to_lowercase();

        // Invalid DSN/connection string is a config error, not retryable
        if lower.contains("invalid connection string")
            || lower.contains("invalid dsn")
        {
            error!(error = %msg, "invalid connection string - check DSN format");
            return Self::Fail(SourceError::Incompatible {
                details: msg.to_string().into(),
            });
        }

        if is_auth_error(&lower) {
            return Self::Fail(SourceError::Auth {
                details: msg.to_string().into(),
            });
        }
        if is_connection_error(&lower) {
            return Self::Reconnect;
        }
        if is_schema_error(&lower) {
            return Self::ReloadSchema {
                schema: None,
                table: None,
            };
        }
        Self::Fail(SourceError::Other(anyhow::anyhow!("{}", msg)))
    }

    pub fn is_retryable(&self) -> bool {
        matches!(self, Self::Reconnect | Self::ReloadSchema { .. })
    }
}

fn is_auth_error(s: &str) -> bool {
    s.contains("password authentication failed")
        || s.contains("permission denied")
        || s.contains("no pg_hba.conf entry")
        || s.contains("insufficient privilege")
}

fn is_connection_error(s: &str) -> bool {
    s.contains("connection reset")
        || s.contains("connection refused")
        || s.contains("broken pipe")
        || s.contains("connection closed")
        || s.contains("timed out")
        || s.contains("unexpected eof")
        // tokio::io::AsyncReadExt::read_exact returns "early eof" on EOF
        // (io::ErrorKind::UnexpectedEof). Happens when the remote side closes
        // the TCP connection gracefully (FIN) mid-message — e.g. Toxiproxy
        // closing a proxied connection. std::io::Read::read_exact uses
        // "failed to fill whole buffer" instead, so cover both.
        || s.contains("early eof")
        || s.contains("failed to fill whole buffer")
        // pgwire-replication's own UnexpectedEof when the peer closes between
        // or inside messages ("EOF while reading backend message header" /
        // "... payload"), e.g. a proxy or load balancer dropping the stream.
        || s.contains("eof while reading backend message")
        || s.contains("terminating connection")
        || s.contains("administrator command")
        || s.contains("57p01")
}

fn is_schema_error(s: &str) -> bool {
    (s.contains("relation") || s.contains("column") || s.contains("type"))
        && s.contains("does not exist")
}

#[cfg(test)]
mod tests {
    use super::*;

    // ── Pure string classifiers. Each case matches exactly ONE clause so a
    //    `||`→`&&` mutation on any clause flips that case to false. ──────────

    #[test]
    fn is_auth_error_matches_each_signal() {
        for s in [
            "password authentication failed",
            "permission denied",
            "no pg_hba.conf entry for host",
            "insufficient privilege",
        ] {
            assert!(is_auth_error(s), "should be auth: {s}");
        }
        assert!(!is_auth_error("connection reset"));
    }

    #[test]
    fn is_connection_error_matches_each_signal() {
        for s in [
            "connection reset by peer",
            "connection refused",
            "broken pipe",
            "connection closed",
            "operation timed out",
            "unexpected eof",
            "early eof",
            "failed to fill whole buffer",
            // Kept as separate single-clause strings so a `||`→`&&` mutation
            // on either clause is caught (a combined string would mask it).
            "terminating connection",
            "administrator command",
            "57p01",
        ] {
            assert!(is_connection_error(s), "should be connection: {s}");
        }
        assert!(!is_connection_error("syntax error"));
    }

    #[test]
    fn is_schema_error_requires_object_and_absence() {
        // Each object kind, paired with "does not exist".
        assert!(is_schema_error("relation \"x\" does not exist"));
        assert!(is_schema_error("column \"y\" does not exist"));
        assert!(is_schema_error("type \"z\" does not exist"));
        // Object word WITHOUT "does not exist" must NOT classify (pins the
        // `&&`; a `&&`→`||` mutation would wrongly match).
        assert!(!is_schema_error("relation \"x\" already exists"));
        // "does not exist" without an object word must NOT classify.
        assert!(!is_schema_error("database does not exist"));
    }

    // ── classify_server_error — returns LoopControl. ────────────────────────

    #[test]
    fn classify_server_error_auth_signals() {
        for s in [
            "28P01",
            "28000",
            "password authentication failed",
            "no pg_hba.conf entry",
        ] {
            assert!(
                matches!(
                    LoopControl::classify_server_error(s),
                    LoopControl::Fail(SourceError::Auth { .. })
                ),
                "expected Auth for: {s}"
            );
        }
    }

    #[test]
    fn classify_server_error_schema_signals() {
        for s in ["42P01", "42703", "42704", "relation foo does not exist"] {
            assert!(
                matches!(
                    LoopControl::classify_server_error(s),
                    LoopControl::ReloadSchema { .. }
                ),
                "expected ReloadSchema for: {s}"
            );
        }
    }

    #[test]
    fn classify_server_error_slot_and_wal() {
        assert!(matches!(
            LoopControl::classify_server_error(
                "replication slot \"s\" does not exist"
            ),
            LoopControl::Fail(SourceError::Checkpoint { .. })
        ));
        assert!(matches!(
            LoopControl::classify_server_error(
                "replication slot \"s\" is already active"
            ),
            LoopControl::Reconnect
        ));
        assert!(matches!(
            LoopControl::classify_server_error(
                "requested WAL segment 00A has already been removed"
            ),
            LoopControl::Fail(SourceError::Checkpoint { .. })
        ));
        // "requested wal segment" WITHOUT "removed" must fall through to
        // Reconnect — pins the `&&` against a `||` mutation.
        assert!(matches!(
            LoopControl::classify_server_error(
                "requested WAL segment 00A is available"
            ),
            LoopControl::Reconnect
        ));
    }

    #[test]
    fn classify_server_error_admin_shutdown_and_default() {
        for s in ["57P01", "terminating connection", "administrator command"] {
            assert!(
                matches!(
                    LoopControl::classify_server_error(s),
                    LoopControl::Reconnect
                ),
                "expected Reconnect for: {s}"
            );
        }
        // Unknown server error defaults to Reconnect.
        assert!(matches!(
            LoopControl::classify_server_error("some novel error"),
            LoopControl::Reconnect
        ));
    }

    // ── from_error_message ──────────────────────────────────────────────────

    #[test]
    fn from_error_message_classifies_by_signal() {
        assert!(matches!(
            LoopControl::from_error_message("invalid dsn"),
            LoopControl::Fail(SourceError::Incompatible { .. })
        ));
        assert!(matches!(
            LoopControl::from_error_message("invalid connection string"),
            LoopControl::Fail(SourceError::Incompatible { .. })
        ));
        assert!(matches!(
            LoopControl::from_error_message("permission denied"),
            LoopControl::Fail(SourceError::Auth { .. })
        ));
        assert!(matches!(
            LoopControl::from_error_message("connection refused"),
            LoopControl::Reconnect
        ));
        for eof in [
            "io error: EOF while reading backend message header",
            "io error: EOF while reading backend message payload",
        ] {
            assert!(matches!(
                LoopControl::from_error_message(eof),
                LoopControl::Reconnect
            ));
        }
        assert!(matches!(
            LoopControl::from_error_message("relation x does not exist"),
            LoopControl::ReloadSchema { .. }
        ));
        assert!(matches!(
            LoopControl::from_error_message("something unclassifiable"),
            LoopControl::Fail(SourceError::Other(_))
        ));
    }

    #[test]
    fn is_retryable_only_for_transient_controls() {
        assert!(LoopControl::Reconnect.is_retryable());
        assert!(
            LoopControl::ReloadSchema {
                schema: None,
                table: None
            }
            .is_retryable()
        );
        assert!(!LoopControl::Stop.is_retryable());
        assert!(
            !LoopControl::Fail(SourceError::Auth {
                details: "x".into()
            })
            .is_retryable()
        );
    }

    fn too_large() -> RetryOutcome<pgwire_replication::PgWireError> {
        RetryOutcome::Failed(pgwire_replication::PgWireError::MessageTooLarge {
            payload_bytes: 2048,
            limit_bytes: 1024,
        })
    }

    #[test]
    fn an_oversized_message_fails_closed_without_reconnecting() {
        let control =
            LoopControl::from_replication_read(too_large(), "pg1", "0/16B3748");
        assert!(!control.is_retryable(), "no reconnect");
        let LoopControl::Fail(err) = control else {
            panic!("expected Fail");
        };
        let draft = err.draft().expect("an incident");
        assert_eq!(
            draft.reason_code,
            deltaforge_core::incident::ReasonCode::PgMessageTooLarge
        );
        assert_eq!(
            draft.retryability,
            deltaforge_core::incident::Retryability::OperatorAction
        );
        // Evidence is the sizes and the source only: no payload, no position.
        let ev = serde_json::to_value(&draft.evidence).unwrap();
        let mut keys: Vec<&str> = ev
            .as_object()
            .expect("evidence object")
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        assert_eq!(keys, ["message_bytes", "message_limit", "source_id"]);
        use deltaforge_core::incident::{EvidenceKey as K, EvidenceValue as V};
        assert_eq!(
            draft.evidence.get(K::MessageBytes),
            Some(&V::Count { value: 2048 })
        );
        assert_eq!(
            draft.evidence.get(K::MessageLimit),
            Some(&V::Count { value: 1024 })
        );
        assert_eq!(draft.evidence.text_of(K::SourceId), Some("pg1"));
    }

    #[test]
    fn other_read_failures_keep_their_classification() {
        let reset = RetryOutcome::Failed(pgwire_replication::PgWireError::Io(
            std::sync::Arc::new(std::io::Error::new(
                std::io::ErrorKind::ConnectionReset,
                "connection reset by peer",
            )),
        ));
        assert!(matches!(
            LoopControl::from_replication_read(reset, "pg1", "0/1"),
            LoopControl::Reconnect
        ));
    }

    #[test]
    fn the_pgwire_mapping_fails_closed_on_an_oversized_message() {
        let RetryOutcome::Failed(err) = too_large() else {
            unreachable!()
        };
        assert!(matches!(
            LoopControl::from_pgwire_error(err),
            LoopControl::Fail(_)
        ));
    }
}
