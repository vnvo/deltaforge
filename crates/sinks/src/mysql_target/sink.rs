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
use tracing::{debug, info, warn};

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
    /// The source of the last event of a resync job batch (names the
    /// target tables of a resync that saw no row).
    last_source: Option<deltaforge_core::SourceInfo>,
}

/// The resync work of one segment: key inserts and the sweep run in its
/// transaction; the key tables are dropped after the commit (DDL commits
/// by itself; a key table left by a crash is empty).
#[derive(Default)]
struct Resync {
    keys: Vec<sql::Statement>,
    /// SQL, target table, and whether it deletes target rows (logged).
    sweep: Vec<(String, String, bool)>,
    drops: Vec<String>,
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
                last_source: None,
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
            fixed_key_types: reference.connector == "mongodb",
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
        flavor: Flavor,
        def: &TableDef,
        event: &Event,
        need_anywhere: bool,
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
            for sql in ddl::create_table_sql(def, &db, &self.marker, flavor) {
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
        // A text key under a collation that is not exact (case or accent
        // insensitive, padded) merges distinct source keys: refused, also
        // when a schema change makes a text column part of the key or adds
        // or retypes one (it takes the table default). After the ownership
        // check, which comes first.
        if !matches!(
            ddl::compare(def, &existing, &self.marker, has_rows),
            Err(Mismatch::NotOwned { .. })
        ) {
            let collations: Vec<(String, String)> =
                conn.exec(ddl::COLLATIONS_SQL, (&db, &name)).await.map_err(
                    |e| db_error(&self.id, "read the target catalog", e),
                )?;
            let table: Option<String> = conn
                .exec_first(ddl::TABLE_COLLATION_SQL, (&db, &name))
                .await
                .map_err(|e| {
                    db_error(&self.id, "read the target catalog", e)
                })?;
            if let Some((col, c)) =
                ddl::key_collation_problem(def, &collations, table.as_deref())
            {
                return Err(self.conflict_incident(
                    def,
                    event,
                    "key_collation",
                    format!(
                        "mysql sink {}: key column {col} of target table {} has \
                         collation {c}, which merges keys that differ in case, \
                         accents or trailing spaces; use {} (or another binary \
                         collation without padding) for the key columns and the \
                         table default",
                        self.id,
                        def.target,
                        ddl::exact_collation_of(flavor)
                    ),
                ));
            }
        }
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
            Err(Mismatch::Differs { .. }) => {
                // The real row count (the marker check above may have
                // assumed rows).
                let rows = conn
                    .query_first::<u8, _>(format!("SELECT 1 FROM {} LIMIT 1", def.target))
                    .await
                    .map_err(|e| db_error(&self.id, "read the target table", e))?
                    .is_some();
                let (plan, anywhere) = ddl::plan_changes(def, &existing, rows).map_err(|r| {
                    self.schema_incident(
                        def,
                        r.class,
                        &r.columns,
                        format!(
                            "mysql sink {}: target table {}: {}; {}",
                            self.id, def.target, r.change, r.action
                        ),
                    )
                })?;
                if need_anywhere && !anywhere {
                    return Err(self.schema_incident(
                        def,
                        "change_inside_transaction",
                        &[],
                        format!(
                            "mysql sink {}: target table {}: the schema changes inside \
                             a source transaction that also has rows of the old \
                             version, and the change is not exact before them (only \
                             a new nullable column or a widening is); change the \
                             target table as the source did, then resume",
                            self.id, def.target
                        ),
                    ));
                }
                for sql in &plan {
                    conn.query_drop(sql).await.map_err(|e| {
                        let m = format!("{sql}: {e}");
                        self.schema_incident(def, "change_failed", &[], m)
                    })?;
                    info!(sink = %self.id, table = %def.target, statement = %sql, "applied a schema change");
                }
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
        // A table whose schema version changes in the middle of the batch:
        // the batch is cut at the last source transaction boundary before
        // the change (rows before it commit with that boundary's position,
        // then the DDL runs, then the rest). With no boundary before the
        // change, the change must be exact before the old rows too.
        let (segments, anywhere) = segments(events, &defs_of);
        let job = ctx
            .job
            .as_ref()
            .filter(|j| j.resync.iter().any(|s| s == &self.id));
        let mut written_rows = 0u64;
        for (n, seg) in segments.iter().enumerate() {
            let last = n + 1 == segments.len();
            let (checkpoint, wm): (Vec<u8>, Vec<u8>) = if last {
                (ctx.checkpoint.as_bytes().to_vec(), watermark.to_vec())
            } else {
                let b = events[seg.end - 1]
                    .boundary
                    .as_ref()
                    .expect("a cut ends at a boundary");
                (
                    b.checkpoint.as_bytes().to_vec(),
                    b.durable_watermark
                        .as_ref()
                        .expect("a cut boundary has its watermark")
                        .to_vec(),
                )
            };
            // A retry after a later segment failed: the segments already
            // committed are not written again.
            if let Some(prev) = &state.committed
                && !matches!(self.order(&wm, prev), CheckpointOrder::After)
            {
                continue;
            }
            written_rows += self
                .segment(
                    state,
                    &events[seg.clone()],
                    &defs_of[seg.clone()],
                    &anywhere,
                    job,
                    last,
                    &checkpoint,
                    &wm,
                )
                .await?;
            state.committed = Some(wm);
        }
        counter!(
            "deltaforge_sink_mysql_rows_total",
            "pipeline" => self.pipeline.clone(),
            "sink" => self.id.clone(),
        )
        .increment(written_rows);
        Ok(())
    }

    /// One segment of a batch: its tables checked or changed (before the
    /// transaction: DDL commits by itself), then its transaction with the
    /// progress row at `checkpoint` / `watermark`. Returns its row count.
    /// Creates (before the transaction) the key table of each table of
    /// resync job `job` that the segment writes, and returns the
    /// statements that record the keys of the written rows.
    #[allow(clippy::too_many_arguments)]
    async fn resync_keys(
        &self,
        conn: &mut Conn,
        flavor: Flavor,
        job: &deltaforge_core::BatchJob,
        defs: &[Arc<TableDef>],
        steps: &[apply::Step<'_>],
        first_event: &[usize],
        events: &[Event],
    ) -> SinkResult<Vec<sql::Statement>> {
        let mut out = Vec::new();
        for (t, def) in defs.iter().enumerate() {
            if def.key.is_empty() && !def.full_row {
                continue; // a truncate's definition
            }
            let e = &events[first_event[t]];
            let relation =
                format!("{}.{}", e.source.schema_namespace(), e.source.table);
            if !job.tables.iter().any(|x| x == &relation) {
                continue;
            }
            if def.full_row {
                return Err(fatal(format!(
                    "mysql sink {}: table {} has no primary key and cannot be \
                     resynced (the sweep needs a key)",
                    self.id, def.target
                )));
            }
            let rows: Vec<&deltaforge_core::canonical::CanonicalRow> = steps
                .iter()
                .filter(|s| {
                    s.table == t
                        && matches!(
                            s.kind,
                            apply::Kind::Upsert | apply::Kind::Update
                        )
                })
                .filter_map(|s| s.row)
                .collect();
            if rows.is_empty() {
                continue;
            }
            let (db, name) = target_name(&self.cfg.table, &e.source)
                .map_err(|e| fatal(format!("mysql sink {}: {e}", self.id)))?;
            let (kdb, kname) = ddl::resync_table(&db, &name);
            let keys = format!("{}.{}", quote_ident(&kdb), quote_ident(&kname));
            if !self.owned_key_table(conn, &kdb, &kname, &keys).await? {
                conn.query_drop(ddl::create_key_table_sql(
                    def,
                    &keys,
                    &self.marker,
                    flavor,
                ))
                .await
                .map_err(|e| {
                    db_error(&self.id, "create the resync key table", e)
                })?;
                // `IF NOT EXISTS`: a table made meanwhile by another owner
                // is found here (never written).
                self.owned_key_table(conn, &kdb, &kname, &keys).await?;
                info!(sink = %self.id, table = %def.target, "resync started for the table");
            }
            out.extend(
                sql::key_inserts(def, &keys, &rows)
                    .map_err(|e| self.conversion_incident(&e))?,
            );
        }
        Ok(out)
    }

    /// Whether the resync key table `kdb`.`kname` (quoted: `keys`) exists.
    /// A table of that name without this sink's resync marker is another
    /// owner's: it is never written, swept with or dropped (the resync is
    /// refused).
    async fn owned_key_table(
        &self,
        conn: &mut Conn,
        kdb: &str,
        kname: &str,
        keys: &str,
    ) -> SinkResult<bool> {
        let comment: Option<String> = conn
            .exec_first(ddl::COMMENT_SQL, (kdb, kname))
            .await
            .map_err(|e| db_error(&self.id, "find the resync key table", e))?;
        match comment {
            None => Ok(false),
            Some(c)
                if crate::postgres::ddl::is_resync_marker(
                    Some(&c),
                    &self.marker,
                ) =>
            {
                Ok(true)
            }
            Some(_) => Err(fatal(format!(
                "mysql sink {}: table {keys} exists and is not this sink's \
                 resync key table; its resync is refused (rename or drop that \
                 table)",
                self.id
            ))),
        }
    }

    /// At resync job `job`'s done mark, for its table `table`: unless the
    /// copy was cancelled, the sweep deletes the target rows whose key was
    /// not recorded (all rows when nothing was recorded: the source table
    /// is empty) and empties the key table, in the transaction; the key
    /// table is dropped after the commit.
    async fn finish_resync(
        &self,
        conn: &mut Conn,
        job: &deltaforge_core::BatchJob,
        table: &str,
        last: Option<&deltaforge_core::SourceInfo>,
        resync: &mut Resync,
    ) -> SinkResult<()> {
        let Some((ns, rel)) = table.split_once('.') else {
            return Ok(());
        };
        let mut source =
            last.cloned()
                .unwrap_or_else(|| deltaforge_core::SourceInfo {
                    version: String::new(),
                    connector: String::new(),
                    name: String::new(),
                    ts_ms: 0,
                    db: ns.to_string(),
                    schema: None,
                    table: String::new(),
                    snapshot: None,
                    position: Default::default(),
                });
        if source.schema.is_some() {
            source.schema = Some(ns.to_string());
        } else {
            source.db = ns.to_string();
        }
        source.table = rel.to_string();
        let (db, name) = target_name(&self.cfg.table, &source)
            .map_err(|e| fatal(format!("mysql sink {}: {e}", self.id)))?;
        let target = format!("{}.{}", quote_ident(&db), quote_ident(&name));
        let (kdb, kname) = ddl::resync_table(&db, &name);
        let keys = format!("{}.{}", quote_ident(&kdb), quote_ident(&kname));
        let rows: Vec<(String, String, i64)> = conn
            .exec(ddl::COLUMNS_SQL, (&db, &name))
            .await
            .map_err(|e| db_error(&self.id, "read the target catalog", e))?;
        let has_keys = self.owned_key_table(conn, &kdb, &kname, &keys).await?;
        if has_keys {
            resync.drops.push(format!("DROP TABLE IF EXISTS {keys}"));
        }
        if job.cancelled || rows.is_empty() {
            if has_keys {
                resync.sweep.push((
                    format!("DELETE FROM {keys}"),
                    target.clone(),
                    false,
                ));
            }
            info!(sink = %self.id, table = %target, cancelled = job.cancelled, "resync ended without a sweep");
            return Ok(());
        }
        let comment: Option<String> = conn
            .exec_first(ddl::COMMENT_SQL, (&db, &name))
            .await
            .map_err(|e| db_error(&self.id, "read the target catalog", e))?;
        if comment.as_deref() != Some(self.marker.as_str()) {
            return Err(fatal(format!(
                "mysql sink {}: target table {target} is not owned by this \
                 sink; its resync is refused",
                self.id
            )));
        }
        let key: Vec<String> = rows
            .iter()
            .filter(|(_, _, k)| *k != 0)
            .map(|(n, _, _)| quote_ident(n))
            .collect();
        if key.is_empty() {
            // Never sweep a table without a key: that would delete rows by
            // guess (or all of them).
            return Err(fatal(format!(
                "mysql sink {}: target table {target} has no primary key and \
                 cannot be resynced (the sweep needs a key)",
                self.id
            )));
        }
        if has_keys {
            let on: Vec<String> = key
                .iter()
                .map(|k| format!("k.{k} = {target}.{k}"))
                .collect();
            resync.sweep.push((
                format!(
                    "DELETE FROM {target} WHERE NOT EXISTS \
                     (SELECT 1 FROM {keys} k WHERE {})",
                    on.join(" AND ")
                ),
                target.clone(),
                true,
            ));
            resync.sweep.push((
                format!("DELETE FROM {keys}"),
                target.clone(),
                false,
            ));
        } else {
            resync.sweep.push((
                format!("DELETE FROM {target}"),
                target.clone(),
                true,
            ));
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn segment(
        &self,
        state: &mut State,
        events: &[Event],
        defs_of: &[Option<Arc<TableDef>>],
        anywhere: &HashSet<String>,
        job: Option<&deltaforge_core::BatchJob>,
        last: bool,
        checkpoint: &[u8],
        watermark: &[u8],
    ) -> SinkResult<u64> {
        let (defs, steps, first_event, truncates) = steps::build_steps(
            "mysql",
            &self.id,
            &self.cfg.table,
            quote_ident,
            events,
            defs_of,
        )?;
        let runs = apply::runs(
            &defs.iter().map(|d| (**d).clone()).collect::<Vec<_>>(),
            &steps,
        )
        .map_err(|e| self.conversion_incident(&e))?;
        let flavor = state.flavor;
        let fence = state.fence;
        let conn = state.conn.as_mut().expect("connected");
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
                    continue;
                }
                // A table the sink does not own is never emptied.
                let comment: Option<String> = conn
                    .exec_first(ddl::COMMENT_SQL, (db, name))
                    .await
                    .map_err(|e| {
                        db_error(&self.id, "read the target catalog", e)
                    })?;
                let comment = comment.filter(|c| !c.is_empty());
                if comment.as_deref() != Some(self.marker.as_str()) {
                    return Err(self.conflict_incident(
                        def,
                        &events[first_event[t]],
                        if comment.is_none() {
                            "unrecorded_destination"
                        } else {
                            "owned_by_other"
                        },
                        format!(
                            "mysql sink {}: target table {} is not owned by \
                             this sink; a truncate is refused",
                            self.id, def.target
                        ),
                    ));
                }
                continue;
            }
            let key = (def.target.clone(), Arc::clone(def));
            if !state.verified.contains(&key) {
                let need_anywhere = anywhere.contains(&def.target);
                self.ensure_table(
                    conn,
                    flavor,
                    def,
                    &events[first_event[t]],
                    need_anywhere,
                )
                .await?;
                checked.push(key);
            }
        }
        let mut resync = Resync::default();
        if let Some(job) = job {
            if let Some(e) = events.first() {
                state.last_source = Some(e.source.clone());
            }
            resync.keys = self
                .resync_keys(
                    conn,
                    flavor,
                    job,
                    &defs,
                    &steps,
                    &first_event,
                    events,
                )
                .await?;
            if last && job.done {
                for table in job.tables.iter() {
                    self.finish_resync(
                        conn,
                        job,
                        table,
                        state.last_source.as_ref(),
                        &mut resync,
                    )
                    .await?;
                }
            }
        }
        // A failed transaction drops the connection: the server rolls it
        // back at once (a dropped transaction would keep its locks until the
        // connection is used again).
        let written = self
            .write(
                conn, &defs, &steps, runs, &absent, &resync, flavor, fence,
                checkpoint, watermark,
            )
            .await;
        if let Err(e) = written {
            state.conn = None;
            return Err(e);
        }
        for drop in &resync.drops {
            if let Err(e) = conn.query_drop(drop).await {
                warn!(sink = %self.id, error = %e, "could not drop an empty resync key table");
            }
        }
        state.verified.extend(checked);
        Ok(steps.len() as u64)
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
        resync: &Resync,
        flavor: Flavor,
        fence: i64,
        checkpoint: &[u8],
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
        for st in &resync.keys {
            tx.exec_drop(&st.sql, st.params.clone())
                .await
                .map_err(|e| db_error(&self.id, "record resync keys", e))?;
        }
        for (sql, target, deletes_rows) in &resync.sweep {
            tx.query_drop(sql).await.map_err(|e| {
                db_error(&self.id, "sweep the resynced table", e)
            })?;
            if *deletes_rows {
                info!(sink = %self.id, table = %target, deleted = tx.affected_rows(), "resync sweep: rows only the target had were deleted");
            }
        }
        let held = progress::commit(
            &mut tx,
            &self.progress_table,
            &self.pipeline,
            &self.id,
            fence,
            checkpoint,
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

/// The segments of a batch (ranges of events) and the targets whose change
/// has no transaction boundary before it in its segment (their change must
/// be exact before old rows too). A segment ends after the last event with
/// a durable boundary before a table's next schema version; the last
/// segment ends with the batch.
fn segments(
    events: &[Event],
    defs_of: &[Option<Arc<TableDef>>],
) -> (Vec<std::ops::Range<usize>>, HashSet<String>) {
    let shape = |d: &TableDef| (d.columns.clone(), d.key.clone());
    let mut out = Vec::new();
    let mut anywhere = HashSet::new();
    let mut start = 0;
    // The last definition of each target in the current segment.
    let mut seen: HashMap<String, Arc<TableDef>> = HashMap::new();
    for (i, def) in defs_of.iter().enumerate() {
        let Some(def) = def else { continue };
        let differs = |seen: &HashMap<String, Arc<TableDef>>| {
            seen.get(&def.target)
                .is_some_and(|prev| shape(prev) != shape(def))
        };
        if differs(&seen) {
            let cut = (start..i).rev().find(|&b| {
                events[b]
                    .boundary
                    .as_ref()
                    .is_some_and(|bd| bd.durable_watermark.is_some())
            });
            if let Some(b) = cut {
                out.push(start..b + 1);
                start = b + 1;
                seen.clear();
                for d in defs_of[start..i].iter().flatten() {
                    seen.insert(d.target.clone(), Arc::clone(d));
                }
            }
            // Old rows of the table remain before the change in this
            // segment (in the same source transaction).
            if differs(&seen) {
                anywhere.insert(def.target.clone());
            }
        }
        seen.insert(def.target.clone(), Arc::clone(def));
    }
    out.push(start..events.len());
    (out, anywhere)
}

#[async_trait]
impl Sink for MySqlSink {
    /// Each batch commits the sink's progress row with its rows.
    fn writes_progress(&self) -> bool {
        true
    }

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

    /// Every batch commits its rows and its progress row in one target
    /// transaction, so nothing is buffered at a barrier. A snapshot
    /// generation's start moves the committed position into the generation
    /// (a transaction that writes only the progress row), so later batches
    /// order after it across a restart.
    async fn barrier(
        &self,
        kind: &deltaforge_core::BarrierKind,
        ctx: &SinkBatchContext,
    ) -> SinkResult<()> {
        use deltaforge_core::{BarrierKind, StartDecision};
        let BarrierKind::GenerationStart(_) = kind else {
            return Ok(());
        };
        let start = ctx.durable_watermark.as_deref().ok_or_else(|| {
            fatal(format!(
                "mysql sink {}: a generation start barrier without a durable \
                 position",
                self.id
            ))
        })?;
        let mut guard = self.state.lock().await;
        let state = &mut *guard;
        let recorded = match self
            .comparator
            .generation_start(state.committed.as_deref(), start)
        {
            (StartDecision::Already, _) => return Ok(()),
            (StartDecision::Move, Some(recorded)) => recorded,
            _ => {
                return Err(fatal(format!(
                    "mysql sink {}: the snapshot generation cannot start from \
                     the committed position",
                    self.id
                )));
            }
        };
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
        let fence = state.fence;
        let conn = state.conn.as_mut().expect("connected");
        let mut tx = conn
            .start_transaction(TxOpts::default())
            .await
            .map_err(|e| db_error(&self.id, "begin", e))?;
        let held = progress::commit(
            &mut tx,
            &self.progress_table,
            &self.pipeline,
            &self.id,
            fence,
            ctx.checkpoint.as_bytes(),
            &recorded,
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
        state.committed = Some(recorded);
        Ok(())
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

#[cfg(test)]
mod tests {
    use super::*;
    use deltaforge_core::{CheckpointMeta, SourceBoundary, SourceInfo};

    fn ev(boundary: Option<&str>) -> Event {
        let mut e = Event::new_row(
            deltaforge_core::EventId::mysql_row_server(1, "f", 1, 0),
            SourceInfo {
                version: "1".into(),
                connector: "mysql".into(),
                name: "p".into(),
                ts_ms: 0,
                db: "d".into(),
                schema: None,
                table: "t".into(),
                snapshot: None,
                position: Default::default(),
            },
            Op::Create,
            None,
            None,
            deltaforge_core::TypeMapping::V2,
            0,
            0,
        );
        e.boundary = boundary.map(|w| SourceBoundary {
            checkpoint: CheckpointMeta::from_slice(b"cp"),
            durable_watermark: Some(Arc::from(w.as_bytes())),
        });
        e
    }

    fn def(cols: &[&str]) -> Arc<TableDef> {
        Arc::new(TableDef {
            target: "`d`.`t`".into(),
            columns: cols
                .iter()
                .map(|c| (c.to_string(), "int".into()))
                .collect(),
            key: vec!["id".into()],
            full_row: false,
            defaults: Default::default(),
            fixed_key_types: false,
        })
    }

    #[test]
    fn a_version_change_cuts_the_batch_at_the_last_boundary_before_it() {
        let (v1, v2) = (def(&["id"]), def(&["id", "n"]));
        let events = [ev(None), ev(Some("5")), ev(None), ev(None)];
        let defs = [
            Some(v1.clone()),
            Some(v1.clone()),
            Some(v2.clone()),
            Some(v2),
        ];
        let (segs, anywhere) = segments(&events, &defs);
        assert_eq!(segs, vec![0..2, 2..4]);
        assert!(anywhere.is_empty());
    }

    #[test]
    fn a_change_without_a_boundary_before_it_must_be_exact_anywhere() {
        let (v1, v2) = (def(&["id"]), def(&["id", "n"]));
        // Old rows after the last boundary, in the transaction of the change.
        let events = [ev(Some("5")), ev(None), ev(None)];
        let defs = [Some(v1.clone()), Some(v1), Some(v2)];
        let (segs, anywhere) = segments(&events, &defs);
        assert_eq!(segs, vec![0..1, 1..3]);
        assert!(anywhere.contains("`d`.`t`"));
        // One version: one segment.
        let v = def(&["id"]);
        let (segs, _) =
            segments(&events, &[Some(v.clone()), Some(v.clone()), Some(v)]);
        assert_eq!(segs, vec![0..3]);
    }
}
