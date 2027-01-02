//! The PostgreSQL sink: one target transaction per batch, with the
//! progress row and its fence (see [`super::progress`]).

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use deltaforge_config::PostgresSinkCfg;
use deltaforge_core::canonical::Engine;
use deltaforge_core::canonical::schema::{ColumnTypes, SchemaRef};
use deltaforge_core::{
    BatchResult, CheckpointComparator, CheckpointOrder, Event, Op, Sink,
    SinkBatchContext, SinkError, SinkResult,
};
use futures::future::BoxFuture;
use metrics::counter;
use tokio_postgres::Client;
use tracing::{debug, info};
use zeroize::Zeroizing;

use super::apply::{self, Kind, Step, TableDef};
use super::ddl::{self, Mismatch};
use super::progress::{self, Fenced};
#[cfg(test)]
use super::steps::truncated_source;
use super::steps::{self, Steps, is_truncate_ddl};
use super::types::pg_type;
use crate::kafka_progress::ProgressRecord;
use crate::secret_resolve::ResolvedSinkCreds;
use deltaforge_core::IncidentDraft;
use deltaforge_core::incident::{
    ActionCode, CauseCode, Component, EvidenceKey as K, ReasonCode,
    Retryability, SafetyState,
};

/// A source table at one schema version: its declared types and primary
/// key.
#[derive(Debug, Clone)]
pub struct TableAtVersion {
    pub types: Arc<ColumnTypes>,
    pub primary_key: Vec<String>,
    /// The source's default expression of each column, from its catalog
    /// (empty when unknown): a column added to a table with rows gets a
    /// constant default exactly, and any other default stops the pipeline.
    pub defaults: std::collections::BTreeMap<String, Option<String>>,
    /// The source's declared type text of each column (MySQL `column_type`,
    /// PostgreSQL `data_type`; empty when unknown): a MySQL target keeps a
    /// MySQL source's types as declared.
    pub declared: std::collections::BTreeMap<String, String>,
}

/// Resolves an event's schema reference to its table at that version.
/// Built by the runner from the source's schema loader.
pub type PgTableResolver = Arc<
    dyn Fn(SchemaRef) -> BoxFuture<'static, anyhow::Result<TableAtVersion>>
        + Send
        + Sync,
>;

/// Table definitions and verified targets kept at most.
const CACHE: usize = 4096;

struct Bounded<K, V> {
    map: HashMap<K, V>,
    order: VecDeque<K>,
}

impl<K: std::hash::Hash + Eq + Clone, V: Clone> Bounded<K, V> {
    fn new() -> Self {
        Self {
            map: HashMap::new(),
            order: VecDeque::new(),
        }
    }

    fn get(&self, k: &K) -> Option<V> {
        self.map.get(k).cloned()
    }

    fn insert(&mut self, k: K, v: V) {
        if self.map.insert(k.clone(), v).is_none() {
            self.order.push_back(k);
            while self.order.len() > CACHE {
                if let Some(old) = self.order.pop_front() {
                    self.map.remove(&old);
                }
            }
        }
    }
}

struct State {
    client: Option<Client>,
    fence: i64,
    /// The committed durable watermark (`None`: nothing committed).
    committed: Option<Vec<u8>>,
    defs: Bounded<SchemaRef, Arc<TableDef>>,
    /// Targets checked against a definition in this connection.
    verified: Bounded<(String, Arc<TableDef>), ()>,
    /// The source of the last event seen (its database and connector name
    /// target tables of a resync that saw no row).
    last_source: Option<deltaforge_core::SourceInfo>,
}

/// A `type: postgres` sink.
pub struct PostgresSink {
    id: String,
    pipeline: String,
    cfg: PostgresSinkCfg,
    dsn: Zeroizing<String>,
    progress_table: String,
    marker: String,
    resolver: PgTableResolver,
    comparator: Arc<dyn CheckpointComparator>,
    state: tokio::sync::Mutex<State>,
}

fn fatal(details: String) -> SinkError {
    SinkError::Fatal {
        details: details.into(),
    }
}

/// A database error's message (the server's text when it has one).
fn db_message(e: &tokio_postgres::Error) -> String {
    e.as_db_error()
        .map(|d| format!("{} (SQLSTATE {})", d.message(), d.code().code()))
        .unwrap_or_else(|| e.to_string())
}

/// A database error: a lost connection is retryable; anything the server
/// refused (constraint, type, permission) stops the pipeline.
fn db_error(sink: &str, what: &str, e: tokio_postgres::Error) -> SinkError {
    match e.as_db_error() {
        Some(d) => fatal(format!(
            "postgres sink {sink}: {what}: {} (SQLSTATE {}{}{})",
            d.message(),
            d.code().code(),
            d.table()
                .map(|t| format!(", table {t}"))
                .unwrap_or_default(),
            d.constraint()
                .map(|c| format!(", constraint {c}"))
                .unwrap_or_default(),
        )),
        None => SinkError::Connect {
            details: format!("postgres sink {sink}: {what}: {e}").into(),
        },
    }
}

impl PostgresSink {
    /// Connects, creates the progress table when missing and claims the
    /// progress row. Returns the sink and its committed progress (`None`:
    /// it never committed).
    pub async fn start(
        cfg: &PostgresSinkCfg,
        pipeline: &str,
        creds: &ResolvedSinkCreds,
        resolver: PgTableResolver,
        comparator: Arc<dyn CheckpointComparator>,
    ) -> anyhow::Result<(Arc<Self>, Option<ProgressRecord>)> {
        cfg.validate().map_err(|e| anyhow::anyhow!(e))?;
        let dsn = super::final_dsn(cfg, creds)?;
        let progress_table = progress::qualified(&cfg.progress_table)
            .map_err(|e| anyhow::anyhow!("postgres sink {}: {e}", cfg.id))?;
        let client = super::connect(&dsn).await?;
        let claim =
            progress::claim(&client, &progress_table, pipeline, &cfg.id)
                .await
                .map_err(|e| {
                    anyhow::anyhow!(
                        "postgres sink {}: claim the progress row: {e}",
                        cfg.id
                    )
                })?;
        info!(sink = %cfg.id, fence = claim.fence, "postgres sink claimed its progress row");
        let record = match (&claim.checkpoint, &claim.watermark) {
            (Some(cp), Some(wm)) => Some(ProgressRecord {
                pipeline: pipeline.to_string(),
                sink: cfg.id.clone(),
                checkpoint: cp.clone(),
                watermark: wm.clone(),
                transactional_id: format!("fence:{}", claim.fence),
            }),
            _ => None,
        };
        let sink = Arc::new(Self {
            id: cfg.id.clone(),
            pipeline: pipeline.to_string(),
            cfg: cfg.clone(),
            dsn,
            progress_table,
            marker: ddl::marker(pipeline, &cfg.id),
            resolver,
            comparator,
            state: tokio::sync::Mutex::new(State {
                client: Some(client),
                fence: claim.fence,
                committed: claim.watermark,
                defs: Bounded::new(),
                verified: Bounded::new(),
                last_source: None,
            }),
        });
        Ok((sink, record))
    }

    /// The order of `proposed` against `reference`; a generation start
    /// bound to exactly `reference` follows it.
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

    /// The table definition of an event's schema version.
    async fn table_def(
        &self,
        state: &mut State,
        event: &Event,
    ) -> SinkResult<Arc<TableDef>> {
        // A snapshot row without a version is read with the table's current
        // catalog schema: an empty fingerprint asks the resolver for it.
        let reference = match SchemaRef::of(event) {
            Some(r) => r,
            None if event.op == Op::Read
                || event.op == Op::Truncate
                || is_truncate_ddl(event) =>
            {
                SchemaRef {
                    connector: event.source.connector.clone(),
                    database: event.source.db.clone(),
                    namespace: event.source.schema_namespace().to_string(),
                    table: event.source.table.clone(),
                    fingerprint: String::new(),
                    sequence: None,
                }
            }
            None => {
                return Err(fatal(format!(
                    "postgres sink {}: an event of {}.{} ({:?}) has no schema \
                     version",
                    self.id, event.source.db, event.source.table, event.op
                )));
            }
        };
        if let Some(d) = state.defs.get(&reference) {
            return Ok(d);
        }
        let table = (self.resolver)(reference.clone()).await.map_err(|e| {
            SinkError::Backpressure {
                details: format!(
                    "postgres sink {}: the source schema of {}.{} cannot be \
                     read now: {e:#}",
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
                "postgres sink {}: table {}.{} has no primary key; list it in \
                 keyless_full_row to take it (an update or delete then \
                 changes one row whose old values all match)",
                self.id, reference.namespace, reference.table
            )));
        }
        let engine = if reference.connector.starts_with("postgres") {
            Engine::Postgres
        } else {
            Engine::Mysql
        };
        let (schema, name) = ddl::target_name(&self.cfg.table, &event.source)
            .map_err(|e| {
            fatal(format!("postgres sink {}: {e}", self.id))
        })?;
        let mut columns = Vec::new();
        for (col, t) in table.types.columns() {
            let ty = pg_type(t, engine).map_err(|e| {
                fatal(format!(
                    "postgres sink {}: {}.{} column {col}: {e}",
                    self.id, reference.namespace, reference.table
                ))
            })?;
            columns.push((col.to_string(), ty));
        }
        let def = Arc::new(TableDef {
            target: format!(
                "{}.{}",
                apply::quote_ident(&schema),
                apply::quote_ident(&name)
            ),
            columns,
            key: table.primary_key.clone(),
            full_row,
            defaults: table.defaults.clone(),
            fixed_key_types: reference.connector == "mongodb",
        });
        if !reference.fingerprint.is_empty() {
            state.defs.insert(reference, Arc::clone(&def));
        }
        Ok(def)
    }

    /// Creates the target table, or checks the existing one, inside the
    /// batch transaction.
    async fn ensure_table(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        def: &TableDef,
        event: &Event,
    ) -> SinkResult<()> {
        let (schema, name) = ddl::target_name(&self.cfg.table, &event.source)
            .map_err(|e| {
            fatal(format!("postgres sink {}: {e}", self.id))
        })?;
        let rows = tx
            .query(ddl::EXISTING_SQL, &[&schema, &name])
            .await
            .map_err(|e| db_error(&self.id, "read the target catalog", e))?;
        if rows.is_empty() {
            if !self.cfg.create_tables {
                return Err(fatal(format!(
                    "postgres sink {}: target table {} does not exist and \
                     create_tables is off",
                    self.id, def.target
                )));
            }
            tx.batch_execute(&ddl::create_table_sql(
                def,
                &schema,
                &self.marker,
            ))
            .await
            .map_err(|e| db_error(&self.id, "create the target table", e))?;
            info!(sink = %self.id, table = %def.target, "created the target table");
            return Ok(());
        }
        let existing = ddl::Existing {
            columns: rows
                .iter()
                .map(|r| (r.get::<_, String>(0), r.get::<_, String>(1)))
                .collect(),
            key: rows
                .iter()
                .filter(|r| r.get::<_, bool>(2))
                .map(|r| r.get::<_, String>(0))
                .collect(),
            comment: rows[0].get::<_, Option<String>>(3),
        };
        let has_rows = if existing.comment.as_deref()
            == Some(self.marker.as_str())
        {
            true
        } else {
            tx.query_opt(&format!("SELECT 1 FROM {} LIMIT 1", def.target), &[])
                .await
                .map_err(|e| db_error(&self.id, "read the target table", e))?
                .is_some()
        };
        let compared =
            match ddl::compare(def, &existing, &self.marker, has_rows) {
                Err(Mismatch::Differs { .. }) => {
                    self.apply_schema_change(tx, def, &existing, &schema, &name)
                        .await
                }
                other => other,
            };
        match compared {
            Ok(()) => {
                if existing.comment.is_none() {
                    tx.batch_execute(&format!(
                        "COMMENT ON TABLE {} IS {}",
                        def.target,
                        ddl::quote_literal(&self.marker)
                    ))
                    .await
                    .map_err(|e| {
                        db_error(&self.id, "mark the target table", e)
                    })?;
                }
                Ok(())
            }
            Err(Mismatch::Refused {
                class,
                columns,
                message,
            }) => Err(self.schema_incident(def, class, &columns, message)),
            Err(Mismatch::NotOwned { comment }) => Err(self.conflict_incident(
                def,
                event,
                if comment.is_none() {
                    "unrecorded_destination"
                } else {
                    "owned_by_other"
                },
                format!(
                "postgres sink {}: target table {} is not owned by this sink \
                 (comment {comment:?}{}); set its comment to {:?} to give it \
                 to this sink",
                self.id,
                def.target,
                if comment.is_none() {
                    ", and it has rows"
                } else {
                    ""
                },
                    self.marker
                ),
            )),
            Err(Mismatch::Differs { .. }) => unreachable!("applied or refused"),
        }
    }

    /// Changes an owned target table into the source version inside the
    /// batch transaction, or stops with the change and what to do.
    async fn apply_schema_change(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        def: &TableDef,
        existing: &ddl::Existing,
        schema: &str,
        name: &str,
    ) -> Result<(), Mismatch> {
        let rows = tx
            .query_opt(&format!("SELECT 1 FROM {} LIMIT 1", def.target), &[])
            .await
            .map_err(|e| {
                self.schema_error(def, &format!("read the table: {e}"))
            })?
            .is_some();
        let key_constraint: Option<String> = tx
            .query_opt(ddl::KEY_CONSTRAINT_SQL, &[&schema, &name])
            .await
            .map_err(|e| self.schema_error(def, &format!("read its key: {e}")))?
            .map(|r| r.get(0));
        let plan = ddl::plan_changes(
            def,
            existing,
            rows,
            &def.defaults,
            key_constraint.as_deref(),
        )
        .map_err(|r| Mismatch::Refused {
            class: r.class,
            columns: r.columns,
            message: format!(
                "postgres sink {}: target table {}: {}; {}",
                self.id, def.target, r.change, r.action
            ),
        })?;
        for sql in &plan {
            tx.batch_execute(sql).await.map_err(|e| {
                self.schema_error(def, &format!("{sql}: {}", db_message(&e)))
            })?;
            info!(sink = %self.id, table = %def.target, statement = %sql, "applied a schema change");
        }
        Ok(())
    }

    fn schema_error(&self, def: &TableDef, why: &str) -> Mismatch {
        Mismatch::Refused {
            class: "change_failed",
            columns: Vec::new(),
            message: format!(
                "postgres sink {}: target table {}: {why}",
                self.id, def.target
            ),
        }
    }

    /// The `target_schema_change` incident.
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
        .discriminate("table", plain(&def.target))
        .discriminate("class", class.to_string())
        .with_evidence(|e| {
            e.text(K::SinkId, &self.id)
                .text(K::Table, &plain(&def.target))
                .text(K::ReasonClass, class)
                .text(K::SchemaChange, &columns.join(","));
        })
        .with_actions(&[ActionCode::ReviewSchemaChange]);
        SinkError::incident(draft, fatal(message))
    }

    /// The `sink_destination_conflict` incident of a target table this
    /// sink does not own.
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
        .discriminate("destination", plain(&def.target))
        .discriminate("class", class.to_string())
        .with_evidence(|e| {
            e.text(K::SinkId, &self.id)
                .text(K::Destination, &plain(&def.target))
                .text(K::Relation, &relation)
                .text(K::ReasonClass, class);
        })
        .with_actions(&[ActionCode::VerifySinkState]);
        SinkError::incident(draft, fatal(message))
    }

    /// The `sink_conversion_failed` incident of a value the target cannot
    /// hold (the value itself is never shown).
    fn conversion_incident(&self, r: &apply::ValueRefused) -> SinkError {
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
                .text(K::Column, &format!("{}.{}", plain(&r.table), r.column))
                .text(K::SourceType, "canonical")
                .text(K::TargetType, &r.target_type);
        });
        SinkError::incident(
            draft,
            SinkError::Serialization {
                details: format!("postgres sink {}: {r}", self.id).into(),
            },
        )
    }

    /// Records, in the batch transaction, the key of every row the batch
    /// writes to a table of resync job `job`.
    async fn record_resync_keys(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        job: &deltaforge_core::BatchJob,
        defs: &[Arc<TableDef>],
        steps: &[Step<'_>],
        first_event: &[usize],
        events: &[Event],
    ) -> SinkResult<()> {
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
                    "postgres sink {}: table {} has no primary key and cannot \
                     be resynced (the sweep needs a key)",
                    self.id, def.target
                )));
            }
            let rows: Vec<&deltaforge_core::canonical::CanonicalRow> = steps
                .iter()
                .filter(|s| {
                    s.table == t
                        && matches!(s.kind, Kind::Upsert | Kind::Update)
                })
                .filter_map(|s| s.row)
                .collect();
            if rows.is_empty() {
                continue;
            }
            let keys = self.key_table(tx, def, &e.source).await?;
            let per = (apply::MAX_PARAMS / def.key.len()).max(1);
            for chunk in rows.chunks(per) {
                let st = apply::key_insert(def, &keys, chunk)
                    .map_err(|e| self.conversion_incident(&e))?;
                let params: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> =
                    st.params
                        .iter()
                        .map(|p| {
                            p as &(dyn tokio_postgres::types::ToSql + Sync)
                        })
                        .collect();
                tx.execute(&st.sql, &params)
                    .await
                    .map_err(|e| db_error(&self.id, "record resync keys", e))?;
            }
        }
        Ok(())
    }

    /// Whether the resync key table `keys` exists. A table of that name
    /// without this sink's resync marker is another owner's: it is never
    /// written, swept with or dropped (the resync is refused).
    async fn owned_key_table(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        keys: &str,
    ) -> SinkResult<bool> {
        let row = tx
            .query_one(
                "SELECT to_regclass($1)::text, \
                 obj_description(to_regclass($1), 'pg_class')",
                &[&keys],
            )
            .await
            .map_err(|e| db_error(&self.id, "find the resync key table", e))?;
        let exists: Option<String> = row.get(0);
        let comment: Option<String> = row.get(1);
        if exists.is_none() {
            return Ok(false);
        }
        if !ddl::is_resync_marker(comment.as_deref(), &self.marker) {
            return Err(fatal(format!(
                "postgres sink {}: table {keys} exists and is not this sink's \
                 resync key table; its resync is refused (rename or drop that \
                 table)",
                self.id
            )));
        }
        Ok(true)
    }

    /// The key table of a resync of `def`'s target table, created on first
    /// use (the target's key columns and types, primary key, marker).
    async fn key_table(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        def: &TableDef,
        source: &deltaforge_core::SourceInfo,
    ) -> SinkResult<String> {
        let (schema, name) = ddl::target_name(&self.cfg.table, source)
            .map_err(|e| fatal(format!("postgres sink {}: {e}", self.id)))?;
        let keys = ddl::resync_table(&schema, &name);
        if !self.owned_key_table(tx, &keys).await? {
            let cols: Vec<String> =
                def.key.iter().map(|k| apply::quote_ident(k)).collect();
            tx.batch_execute(&format!(
                "CREATE TABLE {keys} AS SELECT {cols} FROM {target} WITH NO DATA; \
                 ALTER TABLE {keys} ADD PRIMARY KEY ({cols}); \
                 COMMENT ON TABLE {keys} IS {marker}",
                cols = cols.join(", "),
                target = def.target,
                marker = ddl::quote_literal(&ddl::resync_marker(&self.marker)),
            ))
            .await
            .map_err(|e| db_error(&self.id, "create the resync key table", e))?;
            info!(sink = %self.id, table = %def.target, "resync started for the table");
        }
        Ok(keys)
    }

    /// At resync job `job`'s done mark, for its table `table`: unless the
    /// copy was cancelled, delete the target rows whose key was not
    /// recorded (all rows when nothing was recorded: the source table is
    /// empty); then drop the key table.
    async fn finish_resync(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        job: &deltaforge_core::BatchJob,
        table: &str,
        last: Option<&deltaforge_core::SourceInfo>,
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
        let (schema, name) = ddl::target_name(&self.cfg.table, &source)
            .map_err(|e| fatal(format!("postgres sink {}: {e}", self.id)))?;
        let target = format!(
            "{}.{}",
            apply::quote_ident(&schema),
            apply::quote_ident(&name)
        );
        let keys = ddl::resync_table(&schema, &name);
        let rows = tx
            .query(ddl::EXISTING_SQL, &[&schema, &name])
            .await
            .map_err(|e| db_error(&self.id, "read the target catalog", e))?;
        let has_keys = self.owned_key_table(tx, &keys).await?.then_some(());
        if job.cancelled || rows.is_empty() {
            if has_keys.is_some() {
                tx.batch_execute(&format!("DROP TABLE {keys}"))
                    .await
                    .map_err(|e| {
                        db_error(&self.id, "drop the resync key table", e)
                    })?;
            }
            info!(sink = %self.id, table = %target, cancelled = job.cancelled, "resync ended without a sweep");
            return Ok(());
        }
        let comment: Option<String> = rows[0].get(3);
        if comment.as_deref() != Some(self.marker.as_str()) {
            return Err(fatal(format!(
                "postgres sink {}: target table {target} is not owned by this \
                 sink; its resync is refused",
                self.id
            )));
        }
        let key: Vec<String> = rows
            .iter()
            .filter(|r| r.get::<_, bool>(2))
            .map(|r| apply::quote_ident(&r.get::<_, String>(0)))
            .collect();
        if key.is_empty() {
            // Never sweep a table without a key: that would delete rows by
            // guess (or all of them).
            return Err(fatal(format!(
                "postgres sink {}: target table {target} has no primary key and \
                 cannot be resynced (the sweep needs a key)",
                self.id
            )));
        }
        let deleted = if has_keys.is_some() {
            let on: Vec<String> =
                key.iter().map(|k| format!("k.{k} = t.{k}")).collect();
            let n = tx
                .execute(
                    &format!(
                        "DELETE FROM {target} t WHERE NOT EXISTS \
                         (SELECT 1 FROM {keys} k WHERE {})",
                        on.join(" AND ")
                    ),
                    &[],
                )
                .await
                .map_err(|e| {
                    db_error(&self.id, "sweep the resynced table", e)
                })?;
            tx.batch_execute(&format!("DROP TABLE {keys}"))
                .await
                .map_err(|e| {
                    db_error(&self.id, "drop the resync key table", e)
                })?;
            n
        } else {
            tx.execute(&format!("DELETE FROM {target}"), &[])
                .await
                .map_err(|e| {
                    db_error(&self.id, "sweep the resynced table", e)
                })?
        };
        info!(sink = %self.id, table = %target, deleted, "resync finished: rows only the target had were deleted");
        Ok(())
    }

    /// The steps of a batch, in order: each event's table definition,
    /// then the shared step builder.
    async fn steps<'a>(
        &self,
        state: &mut State,
        events: &'a [Event],
    ) -> SinkResult<Steps<'a>> {
        let mut defs_of = Vec::with_capacity(events.len());
        for e in events {
            defs_of.push(if steps::needs_def(e) {
                Some(self.table_def(state, e).await?)
            } else {
                None
            });
        }
        steps::build_steps(
            "postgres",
            &self.id,
            &self.cfg.table,
            apply::quote_ident,
            events,
            &defs_of,
        )
    }

    async fn client(&self, state: &mut State) -> SinkResult<()> {
        if state.client.as_ref().is_some_and(|c| !c.is_closed()) {
            return Ok(());
        }
        state.verified = Bounded::new();
        let client = super::connect(&self.dsn).await.map_err(|e| {
            SinkError::Connect {
                details: format!("postgres sink {}: {e:#}", self.id).into(),
            }
        })?;
        state.client = Some(client);
        Ok(())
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
                        "postgres sink {}: the batch's source position cannot \
                         be ordered against the committed one",
                        self.id
                    )));
                }
            }
        }
        let (defs, steps, first_event, truncates) =
            self.steps(state, events).await?;
        let opts = super::types::ValueOpts {
            zero_dates_null: self.cfg.zero_dates
                == deltaforge_config::PgZeroDates::Null,
        };
        let runs = apply::runs(
            &defs.iter().map(|d| (**d).clone()).collect::<Vec<_>>(),
            &steps,
        )
        .map_err(|e| self.conversion_incident(&e))?;
        self.client(state).await?;
        let fence = state.fence;
        let client = state.client.as_mut().expect("connected");
        let tx = client
            .transaction()
            .await
            .map_err(|e| db_error(&self.id, "begin", e))?;
        tx.batch_execute(&format!(
            "SET LOCAL statement_timeout = {}",
            self.cfg.send_timeout_secs * 1000
        ))
        .await
        .map_err(|e| db_error(&self.id, "set the timeout", e))?;
        // Each table version is checked (and changed) right before its
        // first run, in source order: a version that changes the table in
        // the middle of a batch changes it after the earlier rows.
        let mut checked = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for run in runs {
            let t = steps[run.start].table;
            let def = &defs[t];
            if let Some((_, schema, name)) =
                truncates.iter().find(|(d, _, _)| *d == t)
            {
                // A table the target does not have needs no truncate; one
                // the sink does not own is refused.
                let rows = tx
                    .query(ddl::EXISTING_SQL, &[schema, name])
                    .await
                    .map_err(|e| {
                    db_error(&self.id, "read the target catalog", e)
                })?;
                let Some(first) = rows.first() else {
                    continue;
                };
                let comment: Option<String> = first.get(3);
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
                            "postgres sink {}: target table {} is not owned \
                             by this sink; a truncate is refused",
                            self.id, def.target
                        ),
                    ));
                }
                tx.batch_execute(&format!("TRUNCATE TABLE {}", def.target))
                    .await
                    .map_err(|e| {
                        db_error(
                            &self.id,
                            &format!("truncate {}", def.target),
                            e,
                        )
                    })?;
                continue;
            }
            if seen.insert(t) {
                let key = (def.target.clone(), Arc::clone(def));
                if state.verified.get(&key).is_none() {
                    self.ensure_table(&tx, def, &events[first_event[t]])
                        .await?;
                    checked.push(key);
                }
            }
            let st = apply::statement(def, &steps[run.clone()], opts)
                .map_err(|e| self.conversion_incident(&e))?;
            let params: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = st
                .params
                .iter()
                .map(|p| p as &(dyn tokio_postgres::types::ToSql + Sync))
                .collect();
            let n = if st.sql.starts_with("SELECT") {
                tx.query(&st.sql, &params).await.map(|r| r.len() as u64)
            } else {
                tx.execute(&st.sql, &params).await
            }
            .map_err(|e| {
                db_error(&self.id, &format!("write {}", def.target), e)
            })?;
            if let Some(want) = st.expect_rows
                && n != want
            {
                return Err(fatal(format!(
                    "postgres sink {}: {} rows of {} that the batch changes \
                     are missing in the target (an update that leaves values \
                     out, or a change of a keyless table, needs the row); the \
                     target differs from the source",
                    self.id,
                    want - n,
                    def.target
                )));
            }
        }
        if let Some(job) = ctx
            .job
            .as_ref()
            .filter(|j| j.resync.iter().any(|s| s == &self.id))
        {
            if let Some(e) = events.first() {
                state.last_source = Some(e.source.clone());
            }
            self.record_resync_keys(
                &tx,
                job,
                &defs,
                &steps,
                &first_event,
                events,
            )
            .await?;
            if job.done {
                for table in job.tables.iter() {
                    self.finish_resync(
                        &tx,
                        job,
                        table,
                        state.last_source.as_ref(),
                    )
                    .await?;
                }
            }
        }
        match progress::commit(
            &tx,
            &self.progress_table,
            &self.pipeline,
            &self.id,
            fence,
            ctx.checkpoint.as_bytes(),
            Some(watermark),
        )
        .await
        .map_err(|e| db_error(&self.id, "write the progress row", e))?
        {
            Ok(()) => {}
            Err(Fenced) => {
                return Err(fatal(format!(
                    "postgres sink {}: another server claimed the target's \
                     progress row (fence {fence} is stale); this server stops",
                    self.id
                )));
            }
        }
        tx.commit()
            .await
            .map_err(|e| db_error(&self.id, "commit", e))?;
        for key in checked {
            state.verified.insert(key, ());
        }
        state.committed = Some(watermark.to_vec());
        counter!(
            "deltaforge_sink_postgres_rows_total",
            "pipeline" => self.pipeline.clone(),
            "sink" => self.id.clone(),
        )
        .increment(steps.len() as u64);
        Ok(())
    }
}

/// A quoted `"schema"."table"` as `schema.table` for incident evidence.
fn plain(quoted: &str) -> String {
    quoted
        .replace("\"\"", "\u{0}")
        .replace('"', "")
        .replace('\u{0}', "\"")
}

#[async_trait]
impl Sink for PostgresSink {
    /// Each batch commits the sink's progress row with its rows.
    fn writes_progress(&self) -> bool {
        true
    }

    fn id(&self) -> &str {
        &self.id
    }

    async fn send(&self, _event: &Event) -> SinkResult<()> {
        Err(fatal(format!(
            "postgres sink {}: writes only whole batches with their context",
            self.id
        )))
    }

    async fn send_batch(&self, _events: &[Event]) -> SinkResult<BatchResult> {
        Err(fatal(format!(
            "postgres sink {}: writes only whole batches with their context",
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
                "postgres sink {}: a generation start barrier without a \
                 durable position",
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
                    "postgres sink {}: the snapshot generation cannot start \
                     from the committed position",
                    self.id
                )));
            }
        };
        self.client(state).await?;
        let fence = state.fence;
        let client = state.client.as_mut().expect("connected");
        let tx = client
            .transaction()
            .await
            .map_err(|e| db_error(&self.id, "begin", e))?;
        match progress::commit(
            &tx,
            &self.progress_table,
            &self.pipeline,
            &self.id,
            fence,
            ctx.checkpoint.as_bytes(),
            Some(&recorded),
        )
        .await
        .map_err(|e| db_error(&self.id, "write the progress row", e))?
        {
            Ok(()) => {}
            Err(Fenced) => {
                return Err(fatal(format!(
                    "postgres sink {}: another server claimed the target's \
                     progress row (fence {fence} is stale); this server stops",
                    self.id
                )));
            }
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
                "postgres sink {}: a transaction in pieces cannot commit \
                 atomically (oversized_tx: split is refused)",
                self.id
            )));
        }
        let watermark = ctx.durable_watermark.as_deref().ok_or_else(|| {
            fatal(format!(
                "postgres sink {} needs the source's durable position, and \
                 this batch has none",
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
                // The transaction may still run; drop the connection so it
                // rolls back, and retry the batch.
                self.state.lock().await.client = None;
                Err(SinkError::Backpressure {
                    details: format!(
                        "postgres sink {}: the batch took longer than {}s",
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

    fn ddl_event(table: &str, schema: Option<&str>, sql: &str) -> Event {
        let mut e = Event::new_ddl(
            deltaforge_core::EventId::mysql_row_server(1, "f", 1, 0),
            deltaforge_core::SourceInfo {
                version: "1".into(),
                connector: "mysql".into(),
                name: "p".into(),
                ts_ms: 0,
                db: "shop".into(),
                schema: schema.map(str::to_string),
                table: table.into(),
                snapshot: None,
                position: Default::default(),
            },
            serde_json::json!({ "sql": sql }),
            deltaforge_core::TypeMapping::V2,
            0,
            0,
        );
        e.op = Op::Read;
        e
    }

    /// A MySQL truncate names its table only in the statement.
    #[test]
    fn the_truncated_table_comes_from_the_statement() {
        let e = ddl_event("_ddl", None, "TRUNCATE TABLE `shop`.`items`");
        let s = truncated_source(&e).unwrap();
        assert_eq!((s.db.as_str(), s.table.as_str()), ("shop", "items"));
        let e = ddl_event("_ddl", None, "truncate items");
        assert_eq!(truncated_source(&e).unwrap().table, "items");
        assert!(is_truncate_ddl(&e));
        // A PostgreSQL truncate names the table on the event.
        let e = ddl_event("orders", Some("public"), "TRUNCATE");
        assert_eq!(truncated_source(&e).unwrap().table, "orders");
        assert!(!is_truncate_ddl(&ddl_event(
            "t",
            None,
            "ALTER TABLE t ADD x int"
        )));
    }

    /// Quoted names with spaces, dots, quotes and keywords are read whole;
    /// a statement that cannot be read exactly is refused, never guessed.
    #[test]
    fn a_truncate_never_names_another_table() {
        let ok = [
            (
                "TRUNCATE TABLE `shop`.`orders archive`",
                "shop",
                "orders archive",
            ),
            (
                "TRUNCATE `shop`.`orders archive`;",
                "shop",
                "orders archive",
            ),
            ("truncate table `sh.op`.`a.b`", "sh.op", "a.b"),
            ("TRUNCATE TABLE `a``b`.`c``d`", "a`b", "c`d"),
            ("TRUNCATE TABLE \"s p\".\"o\"\"x\"", "s p", "o\"x"),
            ("TRUNCATE TABLE `table`", "", "table"),
            ("TRUNCATE table_x", "", "table_x"),
            ("  TRUNCATE\n TABLE\t`shop` . `x`", "", ""),
        ];
        for (sql, db, table) in ok {
            let e = ddl_event("_ddl", None, sql);
            match truncated_source(&e) {
                Ok(s) if table.is_empty() => panic!("{sql}: read as {s:?}"),
                Ok(s) => {
                    assert_eq!(s.table, table, "{sql}");
                    if !db.is_empty() {
                        assert_eq!(s.db, db, "{sql}");
                    }
                }
                Err(_) => assert!(table.is_empty(), "{sql} refused"),
            }
        }
        for bad in [
            "TRUNCATE TABLE `orders",
            "TRUNCATE TABLE `shop`.`orders` x",
            "TRUNCATE TABLE a, b",
            "TRUNCATE TABLE ``",
            "TRUNCATE TABLE shop.",
        ] {
            assert!(
                truncated_source(&ddl_event("_ddl", None, bad)).is_err(),
                "{bad}"
            );
        }
    }

    /// A truncate after comments is a truncate: by the source's scope, and
    /// by its text without one; a versioned comment is code.
    #[test]
    fn a_commented_truncate_is_a_truncate() {
        for sql in [
            "/* maintenance */ TRUNCATE TABLE shop.orders",
            "-- x\nTRUNCATE shop.orders",
            "# x\n /* a */ /* b */ truncate table `shop`.`orders`",
        ] {
            let e = ddl_event("_ddl", None, sql);
            assert!(is_truncate_ddl(&e), "{sql}");
            let s = truncated_source(&e).unwrap();
            assert_eq!(
                (s.db.as_str(), s.table.as_str()),
                ("shop", "orders"),
                "{sql}"
            );
        }
        let mut e = ddl_event("_ddl", None, "/*!50000 TRUNCATE shop.orders */");
        assert!(!is_truncate_ddl(&e), "no scope: not read as text");
        e.ddl = Some(serde_json::json!({
            "sql": "/*!50000 TRUNCATE shop.orders */",
            "scope": "same_shape",
            "objects": [{"kind": "table", "database": "shop", "name": "orders"}],
        }));
        assert!(is_truncate_ddl(&e));
        assert_eq!(truncated_source(&e).unwrap().table, "orders");
        for sql in ["/* TRUNCATE x */ ALTER TABLE t ADD c INT", "--TRUNCATE x"]
        {
            assert!(!is_truncate_ddl(&ddl_event("_ddl", None, sql)), "{sql}");
        }
    }

    /// The source's attributed objects name the table exactly, whatever
    /// the statement text; several tables are refused.
    #[test]
    fn attributed_objects_name_the_truncated_table() {
        let mut e =
            ddl_event("_ddl", None, "TRUNCATE TABLE `shop`.`orders archive`");
        e.ddl = Some(serde_json::json!({
            "sql": "TRUNCATE TABLE `shop`.`orders archive`",
            "objects": [{"kind": "table", "database": "shop", "name": "orders archive"}],
        }));
        let s = truncated_source(&e).unwrap();
        assert_eq!(
            (s.db.as_str(), s.table.as_str()),
            ("shop", "orders archive")
        );
        e.ddl = Some(serde_json::json!({
            "sql": "TRUNCATE x",
            "objects": [
                {"kind": "table", "database": "a", "name": "x"},
                {"kind": "table", "database": "b", "name": "x"},
            ],
        }));
        assert!(truncated_source(&e).is_err());
    }
}
