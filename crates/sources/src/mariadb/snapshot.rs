//! The MariaDB point-in-time snapshot (docs/specs/mariadb-design.md,
//! section 11): the anchor from the workers' consistent snapshots, the plan
//! checks, the copy's schemas with a proof per table, the sinks' floor and
//! the generation's guard. No lock is taken on the source.
//!
//! After `START TRANSACTION WITH CONSISTENT SNAPSHOT` a MariaDB session
//! reports its snapshot's binlog coordinate (`binlog_snapshot_file`,
//! `binlog_snapshot_position`): every transaction before it is visible,
//! none after. Its GTID position is `BINLOG_GTID_POS(file, pos)`. The anchor
//! is the lowest of the workers' positions: everything before it is in
//! every worker's view, and the stream from it carries everything else (a
//! transaction after it may be in a later worker's view too: a bounded
//! overlap, at least once).
//!
//! A DDL committed after a worker's snapshot does not always fail its
//! reads: an `ALTER ... ALGORITHM=INSTANT` is read in its new shape. So
//! each table's copy is proven: no DDL that may change the table is in the
//! binlog between the anchor attempt's start and the end of its copy.

use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, anyhow, bail};
use deltaforge_core::{CheckpointOrder, SourceError, SourceResult};
use mysql_async::prelude::Queryable;
use mysql_async::{Conn, Opts, Row};
use storage::DurableSchemaRegistry;
use tokio_util::sync::CancellationToken;
use tracing::{error, warn};

use super::catalog::{TableRead, binlog_position, read_table};
use super::ddl_index::Verdict;
use super::ddl_reader::DdlReader;
use super::gtid_position::MariadbGtidPosition;
use crate::mysql::mysql_schema_loader::LoadedSchema;
use crate::mysql::mysql_snapshot::{
    ANCHOR_ATTEMPTS, ANCHOR_REFUSED_FOR, CopyConn, CopySchemas, PlanCheck,
    SNAPSHOT_SESSION, effect_moves_plan, mysql_schema_signature,
};
use crate::mysql::{MyPlannedTable, MySqlTableSchema};
use crate::registry_scope::SharedRegistryScope;
use crate::snapshot_queue::QueueStore;

fn sql(context: &'static str) -> impl Fn(mysql_async::Error) -> SourceError {
    move |e| SourceError::Other(anyhow!("{context}: {e}"))
}

/// Whether every transaction of `a` is in `b`'s history.
fn within(a: &MariadbGtidPosition, b: &MariadbGtidPosition) -> bool {
    matches!(
        a.compare(b),
        CheckpointOrder::Before | CheckpointOrder::Equal
    )
}

/// The GTID position of the open consistent snapshot on `conn`.
pub(crate) async fn snapshot_position(
    conn: &mut Conn,
) -> SourceResult<MariadbGtidPosition> {
    let rows: Vec<(String, String)> = conn
        .query("SHOW SESSION STATUS LIKE 'binlog_snapshot_%'")
        .await
        .map_err(sql("read the snapshot's binlog coordinate"))?;
    let value = |name: &str| {
        rows.iter()
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.clone())
    };
    let (Some(file), Some(pos)) = (
        value("binlog_snapshot_file"),
        value("binlog_snapshot_position").and_then(|p| p.parse::<u64>().ok()),
    ) else {
        return Err(SourceError::Other(anyhow!(
            "the server reports no binlog coordinate for the snapshot: {rows:?}"
        )));
    };
    let gtid: Option<Option<String>> = conn
        .exec_first("SELECT BINLOG_GTID_POS(?, ?)", (file.as_str(), pos))
        .await
        .map_err(sql("read the snapshot's GTID position"))?;
    let Some(Some(text)) = gtid else {
        return Err(SourceError::Other(anyhow!(
            "no GTID position at the snapshot's binlog coordinate {file}:{pos}"
        )));
    };
    MariadbGtidPosition::parse(&text).map_err(|e| {
        SourceError::Other(anyhow!(
            "the snapshot's GTID position {text:?}: {e}"
        ))
    })
}

/// Open `n` snapshot workers at once: each `REPEATABLE READ`, its session
/// pinned, its consistent snapshot started; with its snapshot's position.
async fn open_workers(
    opts: &Opts,
    source: &str,
    n: usize,
) -> SourceResult<Vec<(CopyConn, MariadbGtidPosition)>> {
    let mut opening = tokio::task::JoinSet::new();
    for _ in 0..n {
        let (opts, source) = (opts.clone(), source.to_string());
        opening.spawn(async move {
            let mut c = CopyConn::new(
                Conn::new(opts).await.map_err(|e| SourceError::Connect {
                    details: format!("connect a snapshot worker: {e}").into(),
                })?,
                &source,
            );
            for statement in [
                "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ",
                // Values as stored: TIMESTAMP in UTC, text as the column's
                // own bytes (decoded by its character set, as the binlog's).
                SNAPSHOT_SESSION,
                "START TRANSACTION WITH CONSISTENT SNAPSHOT",
            ] {
                c.query_drop(statement)
                    .await
                    .map_err(sql("open a snapshot worker"))?;
            }
            let at = snapshot_position(&mut c).await?;
            Ok::<_, SourceError>((c, at))
        });
    }
    let mut workers = Vec::with_capacity(n);
    while let Some(joined) = opening.join_next().await {
        workers.push(joined.map_err(|e| {
            SourceError::Other(anyhow!("snapshot worker task: {e}"))
        })??);
    }
    Ok(workers)
}

/// The lowest of positions of one binlog history; `None` when two are not
/// ordered (not one history).
fn lowest<'a>(
    mut positions: impl Iterator<Item = &'a MariadbGtidPosition>,
) -> Option<MariadbGtidPosition> {
    let first = positions.next()?.clone();
    positions.try_fold(first, |low, p| match low.compare(p) {
        CheckpointOrder::Before | CheckpointOrder::Equal => Some(low),
        CheckpointOrder::After => Some(p.clone()),
        CheckpointOrder::Incomparable => None,
    })
}

/// An anchor: the workers (each in its consistent snapshot), the anchor
/// (their lowest position) and the position `d0` read before the plan was
/// verified.
pub(crate) struct Anchored {
    pub workers: Vec<CopyConn>,
    pub anchor: MariadbGtidPosition,
    pub d0: MariadbGtidPosition,
}

/// What an anchor attempt needs.
pub(crate) struct AnchorCtx<'a> {
    pub source: &'a str,
    /// The source's DSN (a test seam is armed by it).
    pub dsn: &'a str,
    pub opts: &'a Opts,
    /// The control connection (no transaction, no locks).
    pub conn: &'a mut Conn,
    /// Reads the binlog from at or before the first attempt's `d0`.
    pub reader: &'a DdlReader,
    pub patterns: &'a [String],
    pub lower_case_table_names: u8,
    pub workers: usize,
    /// For the workers to open.
    pub timeout: Duration,
    /// For the reader to reach the anchor.
    pub reader_wait: Duration,
}

/// Establish a generation's anchor without any lock (module docs):
///
/// 1. `d0` = `@@gtid_binlog_pos`.
/// 2. The plan verified live against the catalog ([`verify_plan`]).
/// 3. The workers' consistent snapshots; the anchor is their lowest
///    position (at or after `d0`).
/// 4. The reader reads to the anchor: a statement in (`d0`, anchor] that
///    can change the planned set or a planned table's shape refuses the
///    attempt (the verification may have missed it). The workers are
///    closed and the anchor taken again, at least [`ANCHOR_ATTEMPTS`]
///    times and for [`ANCHOR_REFUSED_FOR`], then the source stops with a
///    `mariadb_snapshot_anchor_refused` incident.
pub(crate) async fn acquire_anchor<'a>(
    ctx: AnchorCtx<'_>,
    mut check: impl FnMut() -> PlanCheck<'a>,
) -> SourceResult<Anchored> {
    let allow = common::AllowList::new(ctx.patterns);
    let first = Instant::now();
    let mut attempt = 0u32;
    loop {
        attempt += 1;
        let d0 = binlog_position(ctx.conn).await?;
        verify_plan(ctx.conn, &mut check()).await?;
        crate::snapshot_probe::after_plan_verified_on(ctx.dsn).await;
        let opened = tokio::time::timeout(
            ctx.timeout,
            open_workers(ctx.opts, ctx.source, ctx.workers),
        )
        .await
        .map_err(|_| {
            SourceError::Other(anyhow!(
                "the snapshot workers' connections did not open within {:?}; \
                 increase snapshot.anchor_timeout_secs or retry when the \
                 source accepts connections faster",
                ctx.timeout
            ))
        })??;
        let anchor = lowest(opened.iter().map(|(_, p)| p))
            .filter(|a| within(&d0, a))
            .ok_or_else(|| SourceError::Lineage {
                details: format!(
                    "the snapshot workers' positions are not one binlog \
                     history after {d0}: {:?}",
                    opened
                        .iter()
                        .map(|(_, p)| p.to_string())
                        .collect::<Vec<_>>()
                )
                .into(),
            })?;
        ctx.reader
            .wait_covering(&anchor, ctx.reader_wait)
            .await
            .map_err(|e| SourceError::Other(anyhow!("snapshot anchor: {e}")))?;
        let moved = ctx
            .reader
            .first_in(&d0, &anchor, |e| {
                effect_moves_plan(e, &allow, ctx.lower_case_table_names)
            })
            .map_err(|()| {
                SourceError::Other(anyhow!(
                    "snapshot anchor: the DDL reader does not cover {d0} to \
                     {anchor}"
                ))
            })?;
        let Some((gtid, moved)) = moved else {
            return Ok(Anchored {
                workers: opened.into_iter().map(|(c, _)| c).collect(),
                anchor,
                d0,
            });
        };
        drop(opened);
        let moved = format!("{moved} (GTID {gtid})");
        warn!(source_id = %ctx.source, attempt, %moved, "a statement that can change the snapshot plan ran while the anchor was taken; taking it again");
        if attempt >= ANCHOR_ATTEMPTS && first.elapsed() >= ANCHOR_REFUSED_FOR {
            return Err(
                crate::incident_drafts::mariadb_snapshot_anchor_refused(
                    ctx.source,
                    attempt,
                    &moved,
                    &anchor.to_string(),
                ),
            );
        }
        tokio::time::sleep(
            Duration::from_millis(100 * u64::from(attempt))
                .min(Duration::from_secs(2)),
        )
        .await;
    }
}

fn catalog_moved(detail: String) -> SourceError {
    SourceError::Schema {
        details: format!(
            "the tables the snapshot's patterns match changed between \
             discovery and the snapshot anchor ({detail}); no row was read - \
             restart to plan the snapshot again"
        )
        .into(),
    }
}

/// Re-read the catalog with the same paged discovery and require exactly
/// the planned tables, in order, and each planned table's schema as
/// planned (its signature). The anchor proves from the binlog that nothing
/// this read could have missed changed after `d0`.
async fn verify_plan(
    conn: &mut Conn,
    check: &mut PlanCheck<'_>,
) -> SourceResult<()> {
    let mut discovery = crate::snapshot_discovery::Discovery::for_verification(
        check.patterns,
        check.page_size,
    );
    while !discovery.is_done() {
        let rows = crate::mysql::mysql_schema_loader::discovery_page(
            conn,
            check.patterns,
            discovery.after(),
            discovery.page_size(),
        )
        .await?;
        for (db, table) in discovery.accept(rows)? {
            let planned =
                check.expected.next().await.map_err(SourceError::Other)?;
            match planned {
                Some(p) if p.qualifier == db && p.table == table => {
                    let same = match read_table(conn, &db, &table).await? {
                        TableRead::Found(s) => {
                            mysql_schema_signature(&s) == p.signature
                        }
                        TableRead::Missing | TableRead::Invalid { .. } => false,
                    };
                    if !same {
                        return Err(catalog_moved(format!(
                            "the schema of {} changed",
                            p.key()
                        )));
                    }
                }
                Some(p) => {
                    return Err(catalog_moved(format!(
                        "{db}.{table} is where the plan has {}",
                        p.key()
                    )));
                }
                None => {
                    return Err(catalog_moved(format!("{db}.{table} is new")));
                }
            }
        }
    }
    if let Some(p) = check.expected.next().await.map_err(SourceError::Other)? {
        return Err(catalog_moved(format!("{} is gone", p.key())));
    }
    Ok(())
}

/// The copy's schemas: each planned table's registered version (no catalog
/// read), and the proof after its copy.
pub(crate) struct MariadbCopySchemas {
    pub registry: Arc<DurableSchemaRegistry>,
    pub scope: SharedRegistryScope,
    pub reader: Arc<DdlReader>,
    /// The source's DSN: a connection opened before a credential rotation
    /// is replaced at its next use.
    pub dsn: crate::credentials::SharedDsn,
    /// The anchor attempt's start: the plan was verified after it.
    pub d0: MariadbGtidPosition,
    pub reader_wait: Duration,
    /// For the position reads after each table, with the DSN it was opened
    /// with.
    pub conn:
        tokio::sync::Mutex<Option<(crate::credentials::ProtectedDsn, Conn)>>,
}

#[async_trait::async_trait]
impl CopySchemas for MariadbCopySchemas {
    fn connector(&self) -> &'static str {
        "mariadb"
    }

    async fn load(
        &self,
        table: &MyPlannedTable,
    ) -> anyhow::Result<Arc<LoadedSchema>> {
        let key = self.scope.current()?.key(&table.qualifier, &table.table);
        let version = i32::try_from(table.schema_version)
            .map_err(|_| anyhow!("schema version {}", table.schema_version))?;
        let stored =
            self.registry.get_version(&key, version).await?.ok_or_else(
                || anyhow!("schema version {version} is not registered"),
            )?;
        let schema: MySqlTableSchema =
            serde_json::from_value(stored.schema_json)
                .context("the registered schema")?;
        if mysql_schema_signature(&schema) != table.signature {
            bail!(
                "the registered schema version {version} is not the planned one"
            );
        }
        let fingerprint = schema_registry::SourceSchema::fingerprint(&schema);
        Ok(Arc::new(LoadedSchema::new(
            schema,
            stored.version,
            fingerprint.into(),
            stored.sequence,
        )))
    }

    async fn copied(&self, table: &MyPlannedTable) -> anyhow::Result<()> {
        let end = {
            let mut conn = self.conn.lock().await;
            let now = self.dsn.current();
            if !conn.as_ref().is_some_and(|(with, _)| with.same_dsn(&now)) {
                let opts = crate::mysql::connect_opts(now.expose())
                    .map_err(|e| anyhow!(e))?;
                *conn = Some((now, Conn::new(opts).await?));
            }
            binlog_position(&mut conn.as_mut().expect("opened above").1).await?
        };
        self.reader
            .wait_covering(&end, self.reader_wait)
            .await
            .map_err(|e| anyhow!("prove the copy: {e}"))?;
        match self.reader.verdict(
            &table.qualifier,
            &table.table,
            &self.d0,
            &end,
        ) {
            Verdict::Proven => Ok(()),
            Verdict::Changed(ddl) => bail!(
                "DDL {ddl} may have changed {} while it was copied: its rows \
                 may have another shape (the next start replaces the \
                 generation)",
                table.key()
            ),
            Verdict::Behind => bail!(
                "prove the copy: the DDL reader does not cover {} to {end}",
                self.d0
            ),
        }
    }
}

/// The GTID state at the start of the server's oldest binlog: transactions
/// up to it are purged.
pub(crate) async fn purged_through(
    conn: &mut Conn,
) -> SourceResult<MariadbGtidPosition> {
    let rows: Vec<Row> = conn
        .query("SHOW BINARY LOGS")
        .await
        .map_err(sql("list the binary logs"))?;
    let oldest: String = rows
        .into_iter()
        .next()
        .and_then(|mut r| r.take(0))
        .ok_or_else(|| {
            SourceError::Other(anyhow!("the server has no binary log"))
        })?;
    let gtid: Option<Option<String>> = conn
        .exec_first("SELECT BINLOG_GTID_POS(?, 4)", (oldest.as_str(),))
        .await
        .map_err(sql("read the oldest binlog's GTID state"))?;
    let Some(Some(text)) = gtid else {
        return Err(SourceError::Other(anyhow!(
            "no GTID state at the start of {oldest}"
        )));
    };
    MariadbGtidPosition::parse(&text)
        .map_err(|e| SourceError::Other(anyhow!("GTID state of {oldest}: {e}")))
}

/// Whether a stream from `start` needs a transaction the server purged:
/// a domain the oldest binlog's start state has and `start` has not, or
/// has at a lower sequence number.
pub(crate) fn purged(
    start: &MariadbGtidPosition,
    purged: &MariadbGtidPosition,
) -> bool {
    purged.gtids().any(|p| {
        start
            .get(p.domain_id)
            .is_none_or(|s| s.sequence < p.sequence)
    })
}

/// Why a generation cannot start its stream at its sinks' `floor` on a
/// server whose snapshot anchor is `anchor`: `None` when it can.
pub(crate) fn floor_refusal(
    floor: &MariadbGtidPosition,
    anchor: &MariadbGtidPosition,
    purged_state: &MariadbGtidPosition,
) -> Option<&'static str> {
    if !within(floor, anchor) {
        return Some("sinks_position_incomparable");
    }
    purged(floor, purged_state).then_some("sinks_position_purged")
}

/// The bounds a running generation is held to (design section 9): the
/// anchor age, the binlog retention against it, and the stream start still
/// in the binlog. Approaching a limit raises a warning; reaching one blocks
/// the generation (`snapshot_anchor_unavailable`) and stops the copy.
pub(crate) struct Guard {
    /// The source's DSN, taken at each check.
    pub dsn: crate::credentials::SharedDsn,
    pub start: MariadbGtidPosition,
    pub source_id: String,
    pub generation: u64,
    pub run: String,
    pub version: Arc<std::sync::atomic::AtomicU64>,
    pub anchored_at_ms: i64,
    pub max_anchor_age: Duration,
    pub retention: Option<Duration>,
    pub queue: QueueStore,
    pub incidents: storage::adapters::incidents::IncidentStore,
    pub cancel: CancellationToken,
    /// Why it stopped the copy.
    pub stopped: Arc<std::sync::Mutex<Option<String>>>,
}

/// Run the guard until the copy ends (the task is aborted) or a bound
/// stops it.
pub(crate) fn spawn_guard(g: Guard) -> tokio::task::JoinHandle<()> {
    use crate::snapshot_driver::{
        GuardFinding, anchor_age_finding, incidents as drafts,
        retention_finding,
    };
    use deltaforge_core::incident::ReasonCode;
    let every = (g.max_anchor_age / 10).clamp(
        Duration::from_millis(200),
        crate::mysql::mysql_snapshot::POSITION_GUARD_INTERVAL,
    );
    tokio::spawn(async move {
        let mut warned: std::collections::BTreeSet<&'static str> =
            Default::default();
        loop {
            tokio::select! {
                _ = g.cancel.cancelled() => return,
                _ = tokio::time::sleep(every) => {}
            }
            let age = Duration::from_millis(
                u64::try_from(
                    chrono::Utc::now().timestamp_millis() - g.anchored_at_ms,
                )
                .unwrap_or(0),
            );
            // A failed check is retried: only a read proves a purge.
            let opts = match super::opts_now(&g.dsn) {
                Ok(o) => o,
                Err(e) => {
                    warn!(error = %e, "snapshot guard: the DSN does not parse, retrying");
                    continue;
                }
            };
            let binlog = match Conn::new(opts).await {
                Ok(mut c) => match purged_through(&mut c).await {
                    Ok(p) if purged(&g.start, &p) => {
                        GuardFinding::Block("binlog_purged")
                    }
                    Ok(_) => GuardFinding::Ok,
                    Err(e) => {
                        warn!(error = %e, "snapshot guard: binlog check failed, retrying");
                        GuardFinding::Ok
                    }
                },
                Err(e) => {
                    warn!(error = %e, "snapshot guard: connect error, retrying");
                    GuardFinding::Ok
                }
            };
            for finding in [
                anchor_age_finding(age, g.max_anchor_age),
                retention_finding(age, g.retention),
                binlog,
            ] {
                match finding {
                    GuardFinding::Ok => {}
                    GuardFinding::Warn(class) => {
                        if warned.insert(class) {
                            warn!(source_id = %g.source_id, class, "snapshot generation approaching a bound");
                            let _ = g
                                .incidents
                                .raise(
                                    &drafts::bound_warning(
                                        &g.source_id,
                                        g.generation,
                                        class,
                                    ),
                                    1,
                                )
                                .await;
                        }
                    }
                    GuardFinding::Block(class) => {
                        error!(source_id = %g.source_id, class, "snapshot generation reached a bound: blocked");
                        let draft = drafts::blocked(
                            ReasonCode::SnapshotAnchorUnavailable,
                            &g.source_id,
                            g.generation,
                            class,
                        );
                        if let Err(e) =
                            crate::snapshot_driver::block_generation(
                                &g.queue,
                                &g.incidents,
                                g.generation,
                                Some(&g.run),
                                g.version
                                    .load(std::sync::atomic::Ordering::SeqCst),
                                &draft,
                            )
                            .await
                        {
                            warn!(source_id = %g.source_id, error = %e, "could not record the block; the next start detects it again");
                        }
                        *g.stopped.lock().expect("not poisoned") = Some(
                            format!("snapshot_anchor_unavailable ({class})"),
                        );
                        g.cancel.cancel();
                        return;
                    }
                }
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p(t: &str) -> MariadbGtidPosition {
        MariadbGtidPosition::parse(t).unwrap()
    }

    #[test]
    fn the_anchor_is_the_lowest_worker_position_of_one_history() {
        let ws = [p("0-7-9,1-7-3"), p("0-7-7,1-7-3"), p("0-7-8,1-7-3")];
        assert_eq!(lowest(ws.iter()), Some(p("0-7-7,1-7-3")));
        assert_eq!(lowest([p("0-7-5")].iter()), Some(p("0-7-5")));
        // Not one history: neither is in the other's.
        assert_eq!(lowest([p("0-7-9,1-7-1"), p("0-7-7,1-7-3")].iter()), None);
        assert_eq!(lowest(std::iter::empty()), None);
    }

    #[test]
    fn a_start_before_the_oldest_binlog_needs_purged_transactions() {
        let oldest = p("0-7-10,1-7-4");
        assert!(!purged(&p("0-7-10,1-7-4"), &oldest));
        assert!(!purged(&p("0-7-12,1-7-9,2-7-1"), &oldest));
        assert!(purged(&p("0-7-9,1-7-4"), &oldest));
        assert!(purged(&p("0-7-10"), &oldest), "domain 1 was purged");
        assert!(!purged(&p(""), &p("")), "nothing purged yet");
    }

    #[test]
    fn a_floor_must_be_in_the_anchor_history_and_not_purged() {
        let anchor = p("0-7-20,1-7-5");
        assert_eq!(
            floor_refusal(&p("0-7-15,1-7-5"), &anchor, &p("0-7-3")),
            None
        );
        assert_eq!(
            floor_refusal(&p("0-7-21,1-7-5"), &anchor, &p("")),
            Some("sinks_position_incomparable")
        );
        assert_eq!(
            floor_refusal(&p("0-7-15,1-7-5"), &anchor, &p("0-7-16")),
            Some("sinks_position_purged")
        );
    }
}
