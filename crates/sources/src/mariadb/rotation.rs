//! MariaDB controlled credential rotation, on the source-agnostic
//! [`crate::rotation_manager`] (watcher, coordinator, alarms, metrics) and
//! the two-stage apply of [`crate::rotation`], as for the MySQL source.
//!
//! - **Stage A** ([`preflight`]): the new DSN must reach a server that
//!   passes the checks of a reconnect ([`super::server::connect_checked`]):
//!   a supported MariaDB, the required binlog settings, and every domain of
//!   the source's committed position in the server's GTID state. That is
//!   the same server identity a failover reconnect proves (MariaDB has no
//!   server uuid). A connection failure is retried; a refused server or
//!   position is terminal.
//! - **Stage B** (the run loop, between transactions, with nothing held):
//!   the same check again, then the old binlog stream is closed (its socket
//!   shut down in both directions), and the new one opens at the committed
//!   position and must deliver its first event. If it cannot, the old
//!   credentials reopen the stream. Once applied, the source's DSN is
//!   replaced, the catalog connection and the DDL reader's dump reopen with
//!   it, and every later connection takes it.

use std::sync::Arc;
use std::time::SystemTime;

use deltaforge_config::MariadbSrcCfg;
use deltaforge_core::{SourceError, SourceResult};
use mysql_async::Conn;
use mysql_binlog_connector_rust::binlog_stream::BinlogStream;
use mysql_binlog_connector_rust::event::event_data::EventData;
use mysql_binlog_connector_rust::event::event_header::EventHeader;
use secrets::SecretResolver;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

use super::gtid_position::MariadbGtidPosition;
use super::server::ServerProfile;
use crate::credentials::{ProtectedDsn, SharedDsn};
use crate::mysql::mysql_rotation::{CONFIRM_TIMEOUT, confirm_first_event};
use crate::rotation::{DbKind, RotationReject, apply_two_stage};
use crate::rotation_manager::{
    ApplyStep, ReadyPreflight, RotationManager, RotationSpec, fail_closed,
};

/// Build the rotation spec from the source's config (fail closed; see
/// [`crate::rotation_manager::build_spec`]). A MariaDB DSN is a `mysql://`
/// URL, so the credentials compose as for MySQL.
pub async fn build_spec(
    cfg: &MariadbSrcCfg,
    resolver: Arc<dyn SecretResolver>,
) -> SourceResult<Option<Arc<RotationSpec>>> {
    crate::rotation_manager::build_spec(
        cfg.dsn.as_deref(),
        cfg.dsn_secret.as_ref(),
        cfg.credentials.as_ref(),
        cfg.rotation.as_ref(),
        DbKind::Mysql,
        resolver,
    )
    .await
}

/// The reject a failed check of a new DSN is.
fn reject_of(e: &SourceError) -> RotationReject {
    match e {
        // Unreachable, refused credentials, a timeout: retried.
        SourceError::Connect { .. } => RotationReject::PreflightFailed,
        // A domain of the position the server never had: another topology.
        SourceError::Lineage { .. } => RotationReject::PositionIncompatible,
        // Not a supported MariaDB, or its binlog settings are refused.
        _ => RotationReject::IdentityMismatch,
    }
}

/// Stage A (and the Stage-B recheck): `dsn` reaches a server that passes
/// the checks of a reconnect at `position`. The connection is returned
/// (the caller closes it or keeps it as the catalog connection).
pub(crate) async fn preflight(
    dsn: &str,
    position: &MariadbGtidPosition,
    lower_case_table_names: u8,
    profile: &ServerProfile,
) -> Result<Conn, RotationReject> {
    let opts = crate::mysql::connect_opts(dsn)
        .map_err(|_| RotationReject::PreflightFailed)?;
    super::server::connect_checked(
        opts,
        position,
        lower_case_table_names,
        profile,
    )
    .await
    .map_err(|e| reject_of(&e))
}

/// What a Stage B leaves the run loop.
pub(crate) struct Applied {
    /// The live stream (the new one, or the old credentials' recovery).
    pub stream: BinlogStream,
    /// The new stream's first event, to be read next, exactly once.
    pub first: Option<(EventHeader, EventData)>,
    /// The new catalog connection, once applied.
    pub catalog: Option<Conn>,
}

/// The run loop's rotation runtime.
pub(crate) struct MariadbRotation {
    mgr: RotationManager,
    server_id: u64,
}

impl MariadbRotation {
    pub(crate) fn spawn(
        spec: &Arc<RotationSpec>,
        initial_dsn: ProtectedDsn,
        source_id: String,
        pipeline: String,
        server_id: u64,
        parent_cancel: &CancellationToken,
    ) -> SourceResult<Self> {
        Ok(Self {
            mgr: RotationManager::spawn(
                spec,
                initial_dsn,
                source_id,
                pipeline,
                parent_cancel,
            )?,
            server_id,
        })
    }

    /// Stage A for the latest eligible candidate, against the committed
    /// position, beside the stream.
    pub(crate) fn drive_preflight(
        &mut self,
        position: &MariadbGtidPosition,
        lower_case_table_names: u8,
        profile: ServerProfile,
    ) {
        let position = position.clone();
        self.mgr.drive_preflight(|candidate| {
            let dsn = candidate.dsn.clone();
            tokio::spawn(async move {
                let conn = preflight(
                    dsn.expose(),
                    &position,
                    lower_case_table_names,
                    &profile,
                )
                .await?;
                let _ = conn.disconnect().await;
                Ok(())
            })
        });
    }

    /// A candidate published or a preflight finished (cancel-safe).
    pub(crate) async fn wait_activity(&mut self) {
        self.mgr.wait_activity().await
    }

    /// Whether a finished preflight waits for Stage B.
    pub(crate) fn has_ready(&self) -> bool {
        self.mgr.has_ready()
    }

    /// Stage B, at a transaction boundary with nothing held: `stream` is
    /// the live stream, `position` the committed position (the new stream
    /// resumes there). A fatal outcome (the old stream's close not
    /// confirmed, or no stream at all) is an error: the source stops
    /// without moving its checkpoint.
    pub(crate) async fn apply(
        &mut self,
        dsn: &SharedDsn,
        stream: BinlogStream,
        position: &MariadbGtidPosition,
        lower_case_table_names: u8,
        profile: ServerProfile,
    ) -> SourceResult<Applied> {
        let Some(ready) = self.mgr.take_ready() else {
            return Ok(Applied {
                stream,
                first: None,
                catalog: None,
            });
        };
        let ReadyPreflight {
            generation,
            candidate,
            result,
        } = ready;
        if let Err(reject) = result {
            self.mgr.record_preflight_failure(generation, reject);
            return Ok(Applied {
                stream,
                first: None,
                catalog: None,
            });
        }
        let holder = Arc::new(Mutex::new(Some(stream)));
        let first = Arc::new(Mutex::new(None));
        let catalog = Arc::new(Mutex::new(None));
        let new_dsn = candidate.dsn.clone();
        let old_dsn = dsn.current();
        let server_id = self.server_id;

        let recheck = {
            let cand = candidate.clone();
            let new_dsn = new_dsn.clone();
            let position = position.clone();
            let catalog = Arc::clone(&catalog);
            move || async move {
                if cand.is_expired(SystemTime::now()) {
                    return Err(RotationReject::Expired);
                }
                let conn = preflight(
                    new_dsn.expose(),
                    &position,
                    lower_case_table_names,
                    &profile,
                )
                .await?;
                *catalog.lock().await = Some(conn);
                Ok(())
            }
        };
        // The old stream's socket is shut down in both directions before
        // the new one opens: no local reader of the old stream survives.
        let close_old = {
            let holder = Arc::clone(&holder);
            move || async move {
                let old = holder.lock().await.take();
                if let Some(mut s) = old {
                    s.close()
                        .await
                        .map_err(|_| RotationReject::ReplacementOpenFailed)?;
                }
                Ok::<(), RotationReject>(())
            }
        };
        let open_new = {
            let holder = Arc::clone(&holder);
            let first = Arc::clone(&first);
            let new_dsn = new_dsn.clone();
            let position = position.clone();
            move || async move {
                let mut s = super::session::open_dump(
                    new_dsn.expose(),
                    server_id,
                    &position,
                    std::time::Duration::from_secs(10),
                )
                .await
                .map_err(|_| RotationReject::ReplacementOpenFailed)?;
                // The server accepted the dump only once it sends an event:
                // a user without the replication grants is refused at the
                // first read.
                match confirm_first_event(s.read(), CONFIRM_TIMEOUT).await {
                    Ok(ev) => *first.lock().await = Some(ev),
                    Err(reject) => {
                        let _ = s.close().await;
                        return Err(reject);
                    }
                }
                *holder.lock().await = Some(s);
                Ok::<(), RotationReject>(())
            }
        };
        let open_old = {
            let holder = Arc::clone(&holder);
            let old_dsn = old_dsn.clone();
            let position = position.clone();
            move || async move {
                let s = super::session::open_dump(
                    old_dsn.expose(),
                    server_id,
                    &position,
                    std::time::Duration::from_secs(10),
                )
                .await
                .map_err(|_| RotationReject::ReplacementOpenFailed)?;
                *holder.lock().await = Some(s);
                Ok::<(), RotationReject>(())
            }
        };
        let outcome = apply_two_stage(
            self.mgr.apply_timeout(),
            recheck,
            close_old,
            open_new,
            open_old,
        )
        .await;
        let applied = matches!(
            self.mgr.finish_apply(generation, outcome)?,
            ApplyStep::Applied
        );
        let stream = holder
            .lock()
            .await
            .take()
            .ok_or_else(|| fail_closed("rotation left no binlog stream"))?;
        let mut catalog = catalog.lock().await.take();
        let first = if applied {
            // Every later connection of the source takes the new DSN.
            dsn.replace(new_dsn);
            first.lock().await.take()
        } else {
            if let Some(c) = catalog.take() {
                let _ = c.disconnect().await;
            }
            None
        };
        Ok(Applied {
            stream,
            first,
            catalog,
        })
    }

    pub(crate) async fn shutdown(self) {
        self.mgr.shutdown().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_refused_server_or_position_is_terminal_and_a_connect_failure_is_retried()
     {
        assert_eq!(
            reject_of(&SourceError::Connect {
                details: "refused".into()
            }),
            RotationReject::PreflightFailed
        );
        assert_eq!(
            reject_of(&SourceError::Lineage {
                details: "domain 9 unknown".into()
            }),
            RotationReject::PositionIncompatible
        );
        assert_eq!(
            reject_of(&SourceError::Incompatible {
                details: "log_slave_updates is OFF".into()
            }),
            RotationReject::IdentityMismatch
        );
    }
}
