//! `on_schema_drift` for the MariaDB source: a table's schema on a new
//! server against its schema before the failover.
//!
//! A MariaDB topology keeps one lineage on every server (the GTID domains),
//! so a failover does not change the lineage. The source records the server
//! it reads from instead: `@@server_id` (unique in a replication topology;
//! MariaDB has no server uuid) and `@@hostname` (a server restored from a
//! backup or a clone keeps the id). Another server at startup or at a
//! reconnect is a failover, recorded durably as a numbered transition.
//!
//! After a failover, each table is checked lazily, at its first use on the
//! new server (its first rows in the stream, its snapshot plan, its table
//! job, or a shape an online copy proved): the shape proven on the new
//! server against the table's latest registered version.
//!
//! - no registered version: a new table, nothing to compare;
//! - the same fingerprint: unchanged;
//! - another shape: changed. A primary-key change stops the source under
//!   every policy. `halt` stops before anything of the table is registered
//!   or emitted (the `schema_drift_blocked` incident); `adapt` continues
//!   with the new shape.
//!
//! A changed shape is not separated from a DDL after the table's last
//! registered version (on the old server, or on the new one before the
//! table's first use): the stream registers a shape only at rows, and a
//! snapshot plan records no binlog position. So `halt` also stops at such
//! a DDL (the MySQL source stops too: there the comparison is unprovable).
//!
//! A completed check is recorded per table and transition (a durable
//! marker), so it is not repeated in a later run; a halt records nothing,
//! so the next run checks again, and the table's incident is resolved when
//! it is accepted.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use deltaforge_core::{SourceError, SourceResult};
use mysql_async::Conn;
use mysql_async::prelude::Queryable;
use serde::{Deserialize, Serialize};
use storage::ArcStorageBackend;
use storage::DurableSchemaRegistry;
use storage::adapters::SchemaKey;
use tracing::{info, warn};

use crate::incident_drafts::{DriftResolver, schema_drift_blocked};
use crate::mysql::MySqlTableSchema;
use crate::registry_scope::SharedRegistryScope;

/// The source's servers, one record per transition.
pub(crate) const SERVER_NS: &str = "mariadb.v1.failover.server";
/// Completed per-table checks.
pub(crate) const MARKER_NS: &str = "mariadb.v1.failover.drift";
const FORMAT_VERSION: u32 = 1;

/// The server a connection reaches.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ServerIdentity {
    pub server_id: u64,
    pub hostname: String,
    /// The Galera node's profile (none for a server that is not one, and
    /// in records written before Galera support: those servers were not
    /// Galera nodes).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub galera: Option<super::server::GaleraProfile>,
}

impl ServerIdentity {
    /// The server's profile as the reconnect checks compare it.
    pub(crate) fn profile(&self) -> super::server::ServerProfile {
        super::server::ServerProfile {
            galera: self.galera.clone(),
        }
    }
}

impl std::fmt::Display for ServerIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "server_id {} on {}", self.server_id, self.hostname)?;
        if let Some(g) = &self.galera {
            write!(
                f,
                " (Galera node {} of cluster {})",
                g.node, g.cluster_uuid
            )?;
        }
        Ok(())
    }
}

/// The identity of the server `conn` reaches, whose profile is `profile`.
pub(crate) async fn identity(
    conn: &mut Conn,
    profile: &super::server::ServerProfile,
) -> SourceResult<ServerIdentity> {
    let row: Option<(u64, String)> = conn
        .query_first("SELECT @@server_id, @@hostname")
        .await
        .map_err(|e| SourceError::Connect {
            details: e.to_string().into(),
        })?;
    let (server_id, hostname) = row.ok_or_else(|| SourceError::Connect {
        details: "the server returned no server_id".into(),
    })?;
    Ok(ServerIdentity {
        server_id,
        hostname,
        galera: profile.galera.clone(),
    })
}

/// One transition: the server the source reads from from now on.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct ServerRecord {
    format_version: u32,
    /// 0 for the first server the source records, then one more per
    /// failover.
    transition: u64,
    /// The server before (none for the first record: nothing to compare).
    previous: Option<ServerIdentity>,
    current: ServerIdentity,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Outcome {
    NewTable,
    Unchanged,
    Adapted,
}

/// A completed check of one table after one transition. Deterministic
/// bytes (no timestamp): a repeated append of the same check is a no-op.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Marker {
    format_version: u32,
    transition: u64,
    previous_schema_version: Option<i32>,
    previous_schema_hash: Option<String>,
    current_schema_hash: String,
    outcome: Outcome,
}

/// The decision for a shape, before anything is written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Decision {
    Outcome(Outcome),
    /// The primary key changed: a stop under every policy.
    KeyChanged(String),
    /// Another shape under `halt`.
    Blocked(String),
}

/// What changed from `previous` to `current`, in words (no values).
pub(crate) fn describe(
    previous: &MySqlTableSchema,
    current: &MySqlTableSchema,
) -> String {
    let names = |s: &MySqlTableSchema| -> Vec<String> {
        s.columns.iter().map(|c| c.name.clone()).collect()
    };
    let (before, after) = (names(previous), names(current));
    let added: Vec<&str> = after
        .iter()
        .filter(|n| !before.contains(n))
        .map(String::as_str)
        .collect();
    let removed: Vec<&str> = before
        .iter()
        .filter(|n| !after.contains(n))
        .map(String::as_str)
        .collect();
    let changed: Vec<&str> = current
        .columns
        .iter()
        .filter(|c| {
            previous
                .columns
                .iter()
                .any(|p| p.name == c.name && *p != **c)
        })
        .map(|c| c.name.as_str())
        .collect();
    let mut parts = Vec::new();
    if !added.is_empty() {
        parts.push(format!("columns added: {}", added.join(", ")));
    }
    if !removed.is_empty() {
        parts.push(format!("columns removed: {}", removed.join(", ")));
    }
    if !changed.is_empty() {
        parts.push(format!("columns changed: {}", changed.join(", ")));
    }
    if previous.primary_key != current.primary_key {
        parts.push(format!(
            "primary key ({}) -> ({})",
            previous.primary_key.join(", "),
            current.primary_key.join(", ")
        ));
    }
    if parts.is_empty() {
        parts.push(if before != after {
            "column order changed".to_string()
        } else {
            "table options changed".to_string()
        });
    }
    parts.join("; ")
}

/// The decision for `current` against the latest registered shape
/// (`previous`, its hash, and the hash of `current`).
pub(crate) fn decide(
    previous: Option<(&MySqlTableSchema, &str)>,
    current: &MySqlTableSchema,
    current_hash: &str,
    halt: bool,
) -> Decision {
    let Some((previous, previous_hash)) = previous else {
        return Decision::Outcome(Outcome::NewTable);
    };
    if previous_hash == current_hash {
        return Decision::Outcome(Outcome::Unchanged);
    }
    let change = describe(previous, current);
    if previous.primary_key != current.primary_key {
        Decision::KeyChanged(change)
    } else if halt {
        Decision::Blocked(change)
    } else {
        Decision::Outcome(Outcome::Adapted)
    }
}

struct State {
    record: ServerRecord,
    /// Tables checked (or found checked) after the current transition in
    /// this run.
    checked: HashSet<(String, String)>,
}

/// The source's failover drift checks, shared by the stream, the snapshot
/// paths and the table jobs of one run.
pub(crate) struct Drift {
    backend: ArcStorageBackend,
    registry: Arc<DurableSchemaRegistry>,
    scope: SharedRegistryScope,
    /// The server record stream.
    stream: String,
    source_id: String,
    halt: bool,
    state: Mutex<State>,
    resolver: tokio::sync::Mutex<DriftResolver>,
}

pub(crate) struct DriftCfg<'a> {
    pub backend: ArcStorageBackend,
    pub registry: Arc<DurableSchemaRegistry>,
    pub scope: SharedRegistryScope,
    pub tenant: &'a str,
    pub pipeline: &'a str,
    pub source_id: &'a str,
    pub lineage: &'a str,
    pub halt: bool,
}

fn storage_error(what: &str, e: anyhow::Error) -> SourceError {
    SourceError::Other(e.context(what.to_string()))
}

impl Drift {
    /// The checks of a run whose first connection reaches `current`: a
    /// server other than the recorded one is a failover. `guard` checks the
    /// recorded server against `current` before the failover is recorded:
    /// a refused server never becomes the recorded one.
    pub(crate) async fn open(
        cfg: DriftCfg<'_>,
        current: ServerIdentity,
        guard: impl FnOnce(&ServerIdentity) -> SourceResult<()>,
    ) -> SourceResult<Arc<Self>> {
        let stream = format!(
            "{}servers",
            SchemaKey::source_prefix(cfg.tenant, cfg.source_id, cfg.lineage)
        );
        let latest = latest_record(&cfg.backend, &stream).await?;
        let drift = Self {
            backend: cfg.backend.clone(),
            registry: cfg.registry,
            scope: cfg.scope,
            stream,
            source_id: cfg.source_id.to_string(),
            halt: cfg.halt,
            state: Mutex::new(State {
                record: ServerRecord {
                    format_version: FORMAT_VERSION,
                    transition: 0,
                    previous: None,
                    current: current.clone(),
                },
                checked: HashSet::new(),
            }),
            resolver: tokio::sync::Mutex::new(DriftResolver::new(
                cfg.backend,
                cfg.pipeline,
                cfg.source_id,
            )),
        };
        match latest {
            None => {
                let first = ServerRecord {
                    format_version: FORMAT_VERSION,
                    transition: 0,
                    previous: None,
                    current,
                };
                drift.append(&first).await?;
                drift.state.lock().expect("drift state").record = first;
            }
            Some(r) if r.current == current => {
                drift.state.lock().expect("drift state").record = r;
            }
            Some(r) => {
                guard(&r.current)?;
                drift.transition(r, current, None).await?;
            }
        }
        Ok(Arc::new(drift))
    }

    /// A reconnect reached `current` at `position`: true when it is another
    /// server (a failover; every schema the stream holds must be proven
    /// again on it).
    pub(crate) async fn observe(
        &self,
        current: ServerIdentity,
        position: &impl std::fmt::Display,
    ) -> SourceResult<bool> {
        let record = self.state.lock().expect("drift state").record.clone();
        if record.current == current {
            return Ok(false);
        }
        self.transition(record, current, Some(position.to_string()))
            .await?;
        Ok(true)
    }

    async fn transition(
        &self,
        from: ServerRecord,
        current: ServerIdentity,
        position: Option<String>,
    ) -> SourceResult<()> {
        let next = ServerRecord {
            format_version: FORMAT_VERSION,
            transition: from.transition + 1,
            previous: Some(from.current.clone()),
            current,
        };
        self.append(&next).await?;
        warn!(
            source_id = %self.source_id,
            previous = %from.current,
            current = %next.current,
            transition = next.transition,
            position = position.as_deref().unwrap_or("at startup"),
            halt = self.halt,
            "mariadb source reads from another server (a failover): each table's \
             schema is checked at its first use against its schema before"
        );
        let mut st = self.state.lock().expect("drift state");
        st.record = next;
        st.checked.clear();
        Ok(())
    }

    async fn append(&self, record: &ServerRecord) -> SourceResult<()> {
        let bytes = serde_json::to_vec(record)
            .map_err(|e| SourceError::Other(e.into()))?;
        self.backend
            .log_append_if_absent(
                SERVER_NS,
                &self.stream,
                &record.transition.to_string(),
                &bytes,
            )
            .await
            .map_err(|e| storage_error("record the source's server", e))?;
        Ok(())
    }

    /// Check `db`.`table`'s shape `current` (proven on the server the
    /// source reads from) before it is registered. Ok: register it and go
    /// on; an error stops the source.
    pub(crate) async fn check(
        &self,
        db: &str,
        table: &str,
        current: &MySqlTableSchema,
    ) -> SourceResult<()> {
        let name = (db.to_string(), table.to_string());
        let transition = {
            let st = self.state.lock().expect("drift state");
            if st.record.previous.is_none() || st.checked.contains(&name) {
                return Ok(());
            }
            st.record.transition
        };
        let key = self.scope.current()?.key(db, table);
        if self.completed(&key, transition).await? {
            self.state.lock().expect("drift state").checked.insert(name);
            return Ok(());
        }
        let latest = self
            .registry
            .get_latest(&key)
            .await
            .map_err(|e| storage_error("read the registered schema", e))?;
        let previous = match &latest {
            Some(v) => Some((
                serde_json::from_value::<MySqlTableSchema>(
                    v.schema_json.clone(),
                )
                .map_err(|e| SourceError::Schema {
                    details: format!(
                        "registered schema {} of {db}.{table} is unreadable: {e}",
                        v.version
                    )
                    .into(),
                })?,
                v.hash.clone(),
            )),
            None => None,
        };
        let current_hash =
            schema_registry::SourceSchema::fingerprint(current).to_string();
        let qualified = format!("{db}.{table}");
        let outcome = match decide(
            previous.as_ref().map(|(s, h)| (s, h.as_str())),
            current,
            &current_hash,
            self.halt,
        ) {
            Decision::Outcome(o) => o,
            Decision::KeyChanged(change) => {
                return Err(SourceError::Schema {
                    details: format!(
                        "table {qualified} after a failover: its primary key \
                         changed ({change}). The source stops under every \
                         on_schema_drift policy: row identities would change. \
                         Restore the key on the server, or snapshot the table \
                         again."
                    )
                    .into(),
                });
            }
            Decision::Blocked(change) => {
                let cause = SourceError::Schema {
                    details: format!(
                        "table {qualified} after a failover: its schema \
                         differs from the schema before ({change}) and \
                         on_schema_drift=halt. Nothing was registered or \
                         emitted. Check the server's schema (apply missing \
                         migrations), or restart with on_schema_drift=adapt."
                    )
                    .into(),
                };
                return Err(schema_drift_blocked(
                    &self.source_id,
                    &qualified,
                    &change,
                    cause,
                ));
            }
        };
        if outcome == Outcome::Adapted
            && let Some((previous, _)) = &previous
        {
            warn!(
                source_id = %self.source_id,
                table = %qualified,
                change = %describe(previous, current),
                "schema changed across a failover; on_schema_drift=adapt continues \
                 with the new schema"
            );
        }
        let marker = Marker {
            format_version: FORMAT_VERSION,
            transition,
            previous_schema_version: latest.as_ref().map(|v| v.version),
            previous_schema_hash: latest.as_ref().map(|v| v.hash.clone()),
            current_schema_hash: current_hash,
            outcome,
        };
        let bytes = serde_json::to_vec(&marker)
            .map_err(|e| SourceError::Other(e.into()))?;
        self.backend
            .log_append_if_absent(
                MARKER_NS,
                &key.backend_key(),
                &marker_id(transition),
                &bytes,
            )
            .await
            .map_err(|e| storage_error("record a failover drift check", e))?;
        info!(source_id = %self.source_id, table = %qualified, ?outcome, transition, "failover drift check");
        self.state.lock().expect("drift state").checked.insert(name);
        self.resolver.lock().await.accepted(&qualified).await;
        Ok(())
    }

    /// Whether the table's check for `transition` is recorded. Several
    /// markers for one transition, or an unreadable one, fail closed.
    async fn completed(
        &self,
        key: &SchemaKey,
        transition: u64,
    ) -> SourceResult<bool> {
        let mut found = 0;
        for (_, bytes) in self
            .backend
            .log_list(MARKER_NS, &key.backend_key())
            .await
            .map_err(|e| storage_error("read failover drift checks", e))?
        {
            let m: Marker = serde_json::from_slice(&bytes).map_err(|e| {
                SourceError::Schema {
                    details: format!(
                        "failover drift check of {} is unreadable: {e}",
                        key.backend_key()
                    )
                    .into(),
                }
            })?;
            if m.format_version != FORMAT_VERSION {
                return Err(SourceError::Schema {
                    details: format!(
                        "failover drift check of {} has format {}",
                        key.backend_key(),
                        m.format_version
                    )
                    .into(),
                });
            }
            if m.transition == transition {
                found += 1;
            }
        }
        match found {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(SourceError::Schema {
                details: format!(
                    "several failover drift checks of {} for one failover",
                    key.backend_key()
                )
                .into(),
            }),
        }
    }
}

fn marker_id(transition: u64) -> String {
    format!("t{transition}")
}

/// The latest server record; an unreadable one or another format fails.
async fn latest_record(
    backend: &ArcStorageBackend,
    stream: &str,
) -> SourceResult<Option<ServerRecord>> {
    let Some((_, bytes)) = backend
        .log_latest(SERVER_NS, stream)
        .await
        .map_err(|e| storage_error("read the source's server record", e))?
    else {
        return Ok(None);
    };
    let r: ServerRecord =
        serde_json::from_slice(&bytes).map_err(|e| SourceError::Schema {
            details: format!("the source's server record is unreadable: {e}")
                .into(),
        })?;
    if r.format_version != FORMAT_VERSION {
        return Err(SourceError::Schema {
            details: format!(
                "the source's server record has format {}",
                r.format_version
            )
            .into(),
        });
    }
    Ok(Some(r))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mysql::MySqlColumn;

    fn shape(cols: &[(&str, &str)], pk: &[&str]) -> MySqlTableSchema {
        MySqlTableSchema::new(
            cols.iter()
                .enumerate()
                .map(|(i, (n, t))| {
                    MySqlColumn::new(*n, *t, *t, true, i as u32 + 1)
                })
                .collect(),
        )
        .with_primary_key(pk.iter().map(|s| s.to_string()).collect())
    }

    fn hash(s: &MySqlTableSchema) -> String {
        schema_registry::SourceSchema::fingerprint(s).to_string()
    }

    #[test]
    fn a_table_with_no_registered_schema_is_new() {
        let s = shape(&[("id", "int")], &["id"]);
        assert_eq!(
            decide(None, &s, &hash(&s), true),
            Decision::Outcome(Outcome::NewTable)
        );
    }

    #[test]
    fn the_same_shape_passes_under_halt() {
        let s = shape(&[("id", "int"), ("v", "text")], &["id"]);
        let h = hash(&s);
        assert_eq!(
            decide(Some((&s, &h)), &s, &h, true),
            Decision::Outcome(Outcome::Unchanged)
        );
    }

    #[test]
    fn another_shape_is_blocked_under_halt_and_adapted_otherwise() {
        let before = shape(&[("id", "int"), ("v", "text")], &["id"]);
        let after =
            shape(&[("id", "int"), ("v", "text"), ("w", "int")], &["id"]);
        let (hb, ha) = (hash(&before), hash(&after));
        assert_eq!(
            decide(Some((&before, &hb)), &after, &ha, true),
            Decision::Blocked("columns added: w".into())
        );
        assert_eq!(
            decide(Some((&before, &hb)), &after, &ha, false),
            Decision::Outcome(Outcome::Adapted)
        );
    }

    #[test]
    fn a_primary_key_change_stops_under_every_policy() {
        let before = shape(&[("id", "int"), ("v", "text")], &["id"]);
        let after = shape(&[("id", "int"), ("v", "text")], &["id", "v"]);
        let (hb, ha) = (hash(&before), hash(&after));
        for halt in [true, false] {
            assert_eq!(
                decide(Some((&before, &hb)), &after, &ha, halt),
                Decision::KeyChanged("primary key (id) -> (id, v)".into())
            );
        }
    }

    #[test]
    fn a_change_is_described_by_column_names_only() {
        let before =
            shape(&[("id", "int"), ("old", "text"), ("v", "int")], &["id"]);
        let after =
            shape(&[("id", "int"), ("v", "bigint"), ("new", "text")], &["id"]);
        assert_eq!(
            describe(&before, &after),
            "columns added: new; columns removed: old; columns changed: v"
        );
    }
}
