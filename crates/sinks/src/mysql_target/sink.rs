//! The MySQL / MariaDB sink: one target transaction per batch, with the
//! progress row and its fence (see [`super::progress`]). Table creation and
//! the catalog check run before the transaction (DDL commits by itself).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use deltaforge_config::MysqlSinkCfg;
use deltaforge_core::canonical::Engine;
use deltaforge_core::canonical::schema::SchemaRef;
use deltaforge_core::incident::{
    ActionCode, CauseCode, Component, EvidenceKey as K, ReasonCode,
    Retryability, SafetyState,
};
use deltaforge_core::{
    BatchResult, CheckpointComparator, CheckpointOrder, Event, IncidentDraft,
    Op, Sink, SinkBatchContext, SinkError, SinkResult,
};
use metrics::counter;
use mysql_async::prelude::Queryable;
use mysql_async::{Conn, Opts, TxOpts};
use tracing::{debug, info};

use super::sql::{self, Flavor, quote_ident};
use super::{ddl, progress, types};
use crate::kafka_progress::ProgressRecord;
use crate::postgres::apply::{self, TableDef, ValueRefused};
use crate::postgres::ddl::{Existing, Mismatch, marker, target_name};
use crate::postgres::sink::PgTableResolver;
use crate::postgres::steps;

fn fatal(details: String) -> SinkError {
    SinkError::Fatal {
        details: details.into(),
    }
}

/// A database error: anything the server refused (a constraint, a value
/// that does not fit, a missing privilege) stops the pipeline; a lost
/// connection is retried.
fn db_error(sink: &str, what: &str, e: mysql_async::Error) -> SinkError {
    match &e {
        mysql_async::Error::Server(s) => fatal(format!(
            "mysql sink {sink}: {what}: {} (error {}, SQLSTATE {})",
            s.message, s.code, s.state
        )),
        _ => SinkError::Connect {
            details: format!("mysql sink {sink}: {what}: {e}").into(),
        },
    }
}

struct State {
    conn: Option<Conn>,
    flavor: Flavor,
    fence: i64,
    committed: Option<Vec<u8>>,
    defs: HashMap<SchemaRef, Arc<TableDef>>,
    verified: HashSet<(String, Arc<TableDef>)>,
}

/// A `type: mysql` sink.
pub struct MySqlSink {
    id: String,
    pipeline: String,
    cfg: MysqlSinkCfg,
    opts: Opts,
    progress_table: String,
    marker: String,
    resolver: PgTableResolver,
    comparator: Arc<dyn CheckpointComparator>,
    state: tokio::sync::Mutex<State>,
}

/// Opens a connection and sets the session: strict (a value that does not
/// fit is refused, never cut), zero dates allowed (a MySQL to MySQL copy
/// keeps them), UTC; returns the server's flavor.
async fn open(opts: &Opts) -> mysql_async::Result<(Conn, Flavor)> {
    let mut conn = Conn::new(opts.clone()).await?;
    conn.query_drop(
        "SET SESSION sql_mode = 'STRICT_ALL_TABLES,NO_ENGINE_SUBSTITUTION', \
         SESSION time_zone = '+00:00'",
    )
    .await?;
    let version: String = conn
        .query_first("SELECT VERSION()")
        .await?
        .unwrap_or_default();
    let flavor = if version.to_ascii_lowercase().contains("mariadb") {
        Flavor::Mariadb
    } else {
        Flavor::Mysql
    };
    Ok((conn, flavor))
}

impl MySqlSink {
    /// Connects (`opts` must count found rows), creates the progress table
    /// when missing and claims the progress row.
    pub async fn start(
        cfg: &MysqlSinkCfg,
        pipeline: &str,
        opts: Opts,
        resolver: PgTableResolver,
        comparator: Arc<dyn CheckpointComparator>,
    ) -> anyhow::Result<(Arc<Self>, Option<ProgressRecord>)> {
        cfg.validate().map_err(|e| anyhow::anyhow!(e))?;
        anyhow::ensure!(
            opts.client_found_rows(),
            "mysql sink {}: the connection must count found rows",
            cfg.id
        );
        let (table, db) = progress::qualified(&cfg.progress_table)
            .map_err(|e| anyhow::anyhow!("mysql sink {}: {e}", cfg.id))?;
        let (mut conn, flavor) = open(&opts).await.map_err(|e| {
            anyhow::anyhow!("mysql sink {}: connect: {e}", cfg.id)
        })?;
        let (fence, checkpoint, watermark) =
            progress::claim(&mut conn, &table, &db, pipeline, &cfg.id)
                .await
                .map_err(|e| {
                    anyhow::anyhow!(
                        "mysql sink {}: claim the progress row: {e}",
                        cfg.id
                    )
                })?;
        info!(sink = %cfg.id, fence, ?flavor, "mysql sink claimed its progress row");
        let record = match (&checkpoint, &watermark) {
            (Some(cp), Some(wm)) => Some(ProgressRecord {
                pipeline: pipeline.to_string(),
                sink: cfg.id.clone(),
                checkpoint: cp.clone(),
                watermark: wm.clone(),
                transactional_id: format!("fence:{fence}"),
            }),
            _ => None,
        };
        let sink = Arc::new(Self {
            id: cfg.id.clone(),
            pipeline: pipeline.to_string(),
            cfg: cfg.clone(),
            opts,
            progress_table: table,
            marker: marker(pipeline, &cfg.id),
            resolver,
            comparator,
            state: tokio::sync::Mutex::new(State {
                conn: Some(conn),
                flavor,
                fence,
                committed: watermark,
                defs: HashMap::new(),
                verified: HashSet::new(),
            }),
        });
        Ok((sink, record))
    }

    fn order(&self, proposed: &[u8], reference: &[u8]) -> CheckpointOrder {
        match self.comparator.order(proposed, reference) {
            CheckpointOrder::Incomparable
                if self.comparator.start_follows(Some(reference), proposed) =>
            {
                CheckpointOrder::After
            }
            other => other,
        }
    }

    async fn table_def(
        &self,
        state: &mut State,
        event: &Event,
    ) -> SinkResult<Arc<TableDef>> {
        let reference = match SchemaRef::of(event) {
            Some(r) => r,
            None if event.op == Op::Read => SchemaRef {
                connector: event.source.connector.clone(),
                database: event.source.db.clone(),
                namespace: event.source.schema_namespace().to_string(),
                table: event.source.table.clone(),
                fingerprint: String::new(),
                sequence: None,
            },
            None => {
                return Err(fatal(format!(
                    "mysql sink {}: an event of {}.{} has no schema version",
                    self.id, event.source.db, event.source.table
                )));
            }
        };
        if let Some(d) = state.defs.get(&reference) {
            return Ok(Arc::clone(d));
        }
        let table = (self.resolver)(reference.clone()).await.map_err(|e| {
            SinkError::Backpressure {
                details: format!(
                    "mysql sink {}: the source schema of {}.{} cannot be read now: {e:#}",
                    self.id, reference.namespace, reference.table
                )
                .into(),
            }
        })?;
        let full_row = table.primary_key.is_empty();
        if full_row
            && (self.cfg.keyless_full_row.is_empty()
                || !common::AllowList::new(&self.cfg.keyless_full_row)
                    .matches(&reference.namespace, &reference.table))
        {
            return Err(fatal(format!(
                "mysql sink {}: table {}.{} has no primary key; list it in \
                 keyless_full_row to take it",
                self.id, reference.namespace, reference.table
            )));
        }
        let engine = if reference.connector.starts_with("postgres") {
            Engine::Postgres
        } else {
            Engine::Mysql
        };
        let (db, name) = target_name(&self.cfg.table, &event.source)
            .map_err(|e| fatal(format!("mysql sink {}: {e}", self.id)))?;
        let mut columns = Vec::new();
        for (col, t) in table.types.columns() {
            let declared = table.declared.get(col).map(String::as_str);
            let key = table.primary_key.contains(col);
            let ty =
                types::mysql_type(t, declared, engine, key).map_err(|e| {
                    fatal(format!(
                        "mysql sink {}: {}.{} column {col}: {e}",
                        self.id, reference.namespace, reference.table
                    ))
                })?;
            columns.push((col.to_string(), ty));
        }
        let def = Arc::new(TableDef {
            target: format!("{}.{}", quote_ident(&db), quote_ident(&name)),
            columns,
            key: table.primary_key.clone(),
            full_row,
            defaults: table.defaults.clone(),
        });
        if !reference.fingerprint.is_empty() {
            if state.defs.len() >= 4096 {
                state.defs.clear();
            }
            state.defs.insert(reference, Arc::clone(&def));
        }
        Ok(def)
    }

    /// Creates the target table, or checks the existing one (outside the
    /// batch transaction).
    async fn ensure_table(
        &self,
        conn: &mut Conn,
        def: &TableDef,
        event: &Event,
    ) -> SinkResult<()> {
        let (db, name) = target_name(&self.cfg.table, &event.source)
            .map_err(|e| fatal(format!("mysql sink {}: {e}", self.id)))?;
        let rows: Vec<(String, String, i64)> = conn
            .exec(ddl::COLUMNS_SQL, (&db, &name))
            .await
            .map_err(|e| db_error(&self.id, "read the target catalog", e))?;
        if rows.is_empty() {
            if !self.cfg.create_tables {
                return Err(fatal(format!(
                    "mysql sink {}: target table {} does not exist and create_tables is off",
                    self.id, def.target
                )));
            }
            for sql in ddl::create_table_sql(def, &db, &self.marker) {
                conn.query_drop(sql).await.map_err(|e| {
                    db_error(&self.id, "create the target table", e)
                })?;
            }
            info!(sink = %self.id, table = %def.target, "created the target table");
            return Ok(());
        }
        let comment: Option<String> = conn
            .exec_first(ddl::COMMENT_SQL, (&db, &name))
            .await
            .map_err(|e| db_error(&self.id, "read the target catalog", e))?;
        let existing = Existing {
            columns: rows
                .iter()
                .map(|(n, t, _)| (n.clone(), t.clone()))
                .collect(),
            key: rows
                .iter()
                .filter(|(_, _, k)| *k != 0)
                .map(|(n, _, _)| n.clone())
                .collect(),
            comment: comment.filter(|c| !c.is_empty()),
        };
        let has_rows =
            if existing.comment.as_deref() == Some(self.marker.as_str()) {
                true
            } else {
                conn.query_first::<u8, _>(format!(
                    "SELECT 1 FROM {} LIMIT 1",
                    def.target
                ))
                .await
                .map_err(|e| db_error(&self.id, "read the target table", e))?
                .is_some()
            };
        match ddl::compare(def, &existing, &self.marker, has_rows) {
            Ok(()) => {
                if existing.comment.is_none() {
                    conn.query_drop(format!(
                        "ALTER TABLE {} COMMENT = {}",
                        def.target,
                        ddl::quote_literal(&self.marker)
                    ))
                    .await
                    .map_err(|e| db_error(&self.id, "mark the target table", e))?;
                }
                Ok(())
            }
            Err(Mismatch::NotOwned { comment }) => Err(self.conflict_incident(
                def,
                event,
                if comment.is_none() { "unrecorded_destination" } else { "owned_by_other" },
                format!(
                    "mysql sink {}: target table {} is not owned by this sink \
                     (comment {comment:?}); set its comment to {:?} to give it to this sink",
                    self.id, def.target, self.marker
                ),
            )),
            Err(Mismatch::Differs {
                missing,
                extra,
                retyped,
                key_changed,
            }) => {
                let mut columns = missing.clone();
                columns.extend(extra.iter().cloned());
                columns.extend(retyped.iter().map(|(c, _, _)| c.clone()));
                Err(self.schema_incident(
                    def,
                    "change_not_applied",
                    &columns,
                    format!(
                        "mysql sink {}: target table {} differs from the source \
                         version (missing {missing:?}, extra {extra:?}, retyped \
                         {retyped:?}, key changed {key_changed}); change the target \
                         table to match, then resume",
                        self.id, def.target
                    ),
                ))
            }
            Err(Mismatch::Refused { message, .. }) => Err(fatal(message)),
        }
    }

    fn plain(target: &str) -> String {
        target.replace('`', "")
    }

    fn schema_incident(
        &self,
        def: &TableDef,
        class: &str,
        columns: &[String],
        message: String,
    ) -> SinkError {
        let draft = IncidentDraft::new(
            ReasonCode::TargetSchemaChange,
            Component::Sink {
                id: self.id.clone(),
            },
            Retryability::OperatorAction,
            SafetyState::HaltedSafe,
            CauseCode::SinkFatal,
        )
        .discriminate("table", Self::plain(&def.target))
        .discriminate("class", class.to_string())
        .with_evidence(|e| {
            e.text(K::SinkId, &self.id)
                .text(K::Table, &Self::plain(&def.target))
                .text(K::ReasonClass, class)
                .text(K::SchemaChange, &columns.join(","));
        })
        .with_actions(&[ActionCode::ReviewSchemaChange]);
        SinkError::incident(draft, fatal(message))
    }

    fn conflict_incident(
        &self,
        def: &TableDef,
        event: &Event,
        class: &str,
        message: String,
    ) -> SinkError {
        let relation = format!(
            "{}.{}",
            event.source.schema_namespace(),
            event.source.table
        );
        let draft = IncidentDraft::new(
            ReasonCode::SinkDestinationConflict,
            Component::Sink {
                id: self.id.clone(),
            },
            Retryability::OperatorAction,
            SafetyState::HaltedSafe,
            CauseCode::SinkFatal,
        )
        .discriminate("destination", Self::plain(&def.target))
        .discriminate("class", class.to_string())
        .with_evidence(|e| {
            e.text(K::SinkId, &self.id)
                .text(K::Destination, &Self::plain(&def.target))
                .text(K::Relation, &relation)
                .text(K::ReasonClass, class);
        })
        .with_actions(&[ActionCode::VerifySinkState]);
        SinkError::incident(draft, fatal(message))
    }

    fn conversion_incident(&self, r: &ValueRefused) -> SinkError {
        let draft = IncidentDraft::new(
            ReasonCode::SinkConversionFailed,
            Component::Sink {
                id: self.id.clone(),
            },
            Retryability::OperatorAction,
            SafetyState::HaltedSafe,
            CauseCode::SinkSerialization,
        )
        .discriminate("column", r.column.clone())
        .discriminate("target_type", r.target_type.clone())
        .with_evidence(|e| {
            e.text(K::SinkId, &self.id)
                .text(
                    K::Column,
                    &format!("{}.{}", Self::plain(&r.table), r.column),
                )
                .text(K::SourceType, "canonical")
                .text(K::TargetType, &r.target_type);
        });
        SinkError::incident(
            draft,
            SinkError::Serialization {
                details: format!("mysql sink {}: {r}", self.id).into(),
            },
        )
    }

    async fn apply(
        &self,
        events: &[Event],
        ctx: &SinkBatchContext,
        watermark: &[u8],
    ) -> SinkResult<()> {
        let mut guard = self.state.lock().await;
        let state = &mut *guard;
        if let Some(prev) = state.committed.clone() {
            match self.order(watermark, &prev) {
                CheckpointOrder::After => {}
                CheckpointOrder::Before | CheckpointOrder::Equal => {
                    counter!(
                        "deltaforge_sink_exactly_once_skipped_batches_total",
                        "pipeline" => self.pipeline.clone(),
                        "sink" => self.id.clone(),
                    )
                    .increment(1);
                    debug!("batch already committed; skipped");
                    return Ok(());
                }
                CheckpointOrder::Incomparable => {
                    return Err(fatal(format!(
                        "mysql sink {}: the batch's source position cannot be \
                         ordered against the committed one",
                        self.id
                    )));
                }
            }
        }
        let mut defs_of = Vec::with_capacity(events.len());
        for e in events {
            defs_of.push(if steps::needs_def(e) {
                Some(self.table_def(state, e).await?)
            } else {
                None
            });
        }
        let (defs, steps, first_event, truncates) = steps::build_steps(
            "mysql",
            &self.id,
            &self.cfg.table,
            quote_ident,
            events,
            &defs_of,
        )?;
        let runs = apply::runs(
            &defs.iter().map(|d| (**d).clone()).collect::<Vec<_>>(),
            &steps,
        )
        .map_err(|e| self.conversion_incident(&e))?;
        if state.conn.is_none() {
            let (conn, flavor) =
                open(&self.opts).await.map_err(|e| SinkError::Connect {
                    details: format!("mysql sink {}: connect: {e}", self.id)
                        .into(),
                })?;
            state.conn = Some(conn);
            state.flavor = flavor;
            state.verified.clear();
        }
        let flavor = state.flavor;
        let fence = state.fence;
        let conn = state.conn.as_mut().expect("connected");
        // Tables are checked (and created) before the transaction: DDL
        // commits by itself. Truncated tables that do not exist are skipped.
        let mut checked = Vec::new();
        let mut absent = HashSet::new();
        for (t, def) in defs.iter().enumerate() {
            if let Some((_, db, name)) =
                truncates.iter().find(|(d, _, _)| *d == t)
            {
                let rows: Vec<(String, String, i64)> =
                    conn.exec(ddl::COLUMNS_SQL, (db, name)).await.map_err(
                        |e| db_error(&self.id, "read the target catalog", e),
                    )?;
                if rows.is_empty() {
                    absent.insert(t);
                }
                continue;
            }
            let key = (def.target.clone(), Arc::clone(def));
            if !state.verified.contains(&key) {
                self.ensure_table(conn, def, &events[first_event[t]])
                    .await?;
                checked.push(key);
            }
        }
        // A failed transaction drops the connection: the server rolls it
        // back at once (a dropped transaction would keep its locks until the
        // connection is used again).
        let written = self
            .write(
                conn, &defs, &steps, runs, &absent, flavor, fence, ctx,
                watermark,
            )
            .await;
        if let Err(e) = written {
            state.conn = None;
            return Err(e);
        }
        state.verified.extend(checked);
        state.committed = Some(watermark.to_vec());
        counter!(
            "deltaforge_sink_mysql_rows_total",
            "pipeline" => self.pipeline.clone(),
            "sink" => self.id.clone(),
        )
        .increment(steps.len() as u64);
        Ok(())
    }
    /// The batch transaction: the runs, then the fenced progress update,
    /// then the commit.
    #[allow(clippy::too_many_arguments)]
    async fn write(
        &self,
        conn: &mut Conn,
        defs: &[Arc<TableDef>],
        steps: &[apply::Step<'_>],
        runs: Vec<std::ops::Range<usize>>,
        absent: &HashSet<usize>,
        flavor: Flavor,
        fence: i64,
        ctx: &SinkBatchContext,
        watermark: &[u8],
    ) -> SinkResult<()> {
        let mut tx = conn
            .start_transaction(TxOpts::default())
            .await
            .map_err(|e| db_error(&self.id, "begin", e))?;
        tx.query_drop(format!(
            "SET SESSION innodb_lock_wait_timeout = {}",
            self.cfg.send_timeout_secs
        ))
        .await
        .map_err(|e| db_error(&self.id, "set the timeout", e))?;
        for run in runs {
            let t = steps[run.start].table;
            if absent.contains(&t) {
                continue;
            }
            let def = &defs[t];
            for st in sql::statements(def, &steps[run.clone()], flavor)
                .map_err(|e| self.conversion_incident(&e))?
            {
                let n = if st.sql.starts_with("SELECT") {
                    tx.exec::<u8, _, _>(&st.sql, st.params)
                        .await
                        .map(|r| r.len() as u64)
                } else {
                    tx.exec_drop(&st.sql, st.params)
                        .await
                        .map(|()| tx.affected_rows())
                }
                .map_err(|e| {
                    db_error(&self.id, &format!("write {}", def.target), e)
                })?;
                if let Some(want) = st.expect_rows
                    && n != want
                {
                    return Err(fatal(format!(
                        "mysql sink {}: {} rows of {} that the batch changes are \
                         missing in the target; the target differs from the source",
                        self.id,
                        want.saturating_sub(n),
                        def.target
                    )));
                }
            }
        }
        let held = progress::commit(
            &mut tx,
            &self.progress_table,
            &self.pipeline,
            &self.id,
            fence,
            ctx.checkpoint.as_bytes(),
            watermark,
        )
        .await
        .map_err(|e| db_error(&self.id, "write the progress row", e))?;
        if !held {
            return Err(fatal(format!(
                "mysql sink {}: another server claimed the target's progress \
                 row (fence {fence} is stale); this server stops",
                self.id
            )));
        }
        tx.commit()
            .await
            .map_err(|e| db_error(&self.id, "commit", e))?;
        Ok(())
    }
}

#[async_trait]
impl Sink for MySqlSink {
    fn id(&self) -> &str {
        &self.id
    }

    async fn send(&self, _event: &Event) -> SinkResult<()> {
        Err(fatal(format!(
            "mysql sink {}: writes only whole batches with their context",
            self.id
        )))
    }

    async fn send_batch(&self, _events: &[Event]) -> SinkResult<BatchResult> {
        Err(fatal(format!(
            "mysql sink {}: writes only whole batches with their context",
            self.id
        )))
    }

    async fn send_batch_with_context(
        &self,
        events: &[Event],
        ctx: &SinkBatchContext,
    ) -> SinkResult<BatchResult> {
        if ctx.piece.is_some() {
            return Err(fatal(format!(
                "mysql sink {}: a transaction in pieces cannot commit atomically",
                self.id
            )));
        }
        let watermark = ctx.durable_watermark.as_deref().ok_or_else(|| {
            fatal(format!(
                "mysql sink {} needs the source's durable position, and this batch has none",
                self.id
            ))
        })?;
        let timeout =
            Duration::from_secs(self.cfg.send_timeout_secs.saturating_mul(2));
        match tokio::time::timeout(timeout, self.apply(events, ctx, watermark))
            .await
        {
            Ok(r) => r.map(|()| BatchResult::ok()),
            Err(_) => {
                // The transaction may still run: drop the connection so the
                // server rolls it back, and retry the batch.
                self.state.lock().await.conn = None;
                Err(SinkError::Backpressure {
                    details: format!(
                        "mysql sink {}: the batch took longer than {}s",
                        self.id,
                        timeout.as_secs()
                    )
                    .into(),
                })
            }
        }
    }
}
