//! The workload driver (design section 4.3).
//!
//! Per server, `writers_per_server` connections write transactions of
//! `rows_per_txn` operations at the configured rate, on tables chosen from
//! the active set. Every committed operation is appended to a ledger.
//!
//! Correctness of the expectations, by construction:
//! - **One writer per table**: a table belongs to the writer `hash(table) %
//!   writers`, so a row's operations commit in version order and the
//!   stream's order can be checked against versions.
//! - **Versions** come from one increasing sequence per server.
//! - **Deletes are stamped**: the row is first updated to the delete's
//!   version in the same transaction, so the delete's before image carries a
//!   version the ledger knows without tracking every row (the extra update is
//!   counted as a stamp, not as part of the operation mix).
//! - **Row ids are namespaced per run** (`run_tag << 40`), so a reused fixture
//!   never collides with rows of earlier runs.
//!
//! DDL migrations and onboarding write probe rows whose new column must
//! arrive with the expected value ([`crate::verify::Probes`]).

use std::collections::hash_map::DefaultHasher;
use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use chrono::Utc;
use mysql_async::prelude::Queryable;
use mysql_async::{Conn, Opts, OptsBuilder};

use crate::topology::Dialect;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use serde::Serialize;
use tokio::sync::watch;

use crate::activeset::ActiveSet;
use crate::config::{OpMix, RunConfig, Server};
use crate::ledger::{Op, Record, Writer};
use crate::topology::{self, Naming, RowKey, TableRef, Template};
use crate::verify::Probes;

/// Live rate control for one server (hot-cluster scenarios change it).
#[derive(Debug)]
pub struct Rate {
    bits: AtomicU64,
}

impl Rate {
    pub fn new(per_sec: f64) -> Arc<Rate> {
        Arc::new(Rate {
            bits: AtomicU64::new(per_sec.to_bits()),
        })
    }

    pub fn set(&self, per_sec: f64) {
        self.bits.store(per_sec.to_bits(), Ordering::Relaxed);
    }

    pub fn get(&self) -> f64 {
        f64::from_bits(self.bits.load(Ordering::Relaxed))
    }
}

/// The rate at `elapsed`: the average, with deterministic bursts at peak
/// for `peak_fraction` of every minute.
pub fn scheduled_rate(
    avg: f64,
    peak: f64,
    peak_fraction: f64,
    elapsed: Duration,
) -> f64 {
    let in_minute = elapsed.as_secs_f64() % 60.0;
    if in_minute < peak_fraction * 60.0 {
        peak
    } else {
        avg
    }
}

/// Counters for one server.
#[derive(Debug, Default)]
pub struct Counters {
    pub ops: AtomicU64,
    pub inserts: AtomicU64,
    pub updates: AtomicU64,
    pub deletes: AtomicU64,
    pub stamps: AtomicU64,
    pub txns: AtomicU64,
    pub errors: AtomicU64,
    pub ddl_statements: AtomicU64,
    pub probes: AtomicU64,
    /// Failed transactions whose outcome was read back from MySQL.
    pub reconciled_committed: AtomicU64,
    pub reconciled_rolled_back: AtomicU64,
    /// Failed transactions whose outcome could not be determined.
    pub uncertain_txns: AtomicU64,
    pub uncertain_ops: AtomicU64,
    /// Tables no longer written because of an uncertain transaction.
    pub retired_tables: AtomicU64,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct CountersSnapshot {
    pub ops: u64,
    pub inserts: u64,
    pub updates: u64,
    pub deletes: u64,
    pub delete_stamps: u64,
    pub txns: u64,
    pub errors: u64,
    pub ddl_statements: u64,
    pub probes: u64,
    pub reconciled_committed: u64,
    pub reconciled_rolled_back: u64,
    pub uncertain_txns: u64,
    pub uncertain_ops: u64,
    pub retired_tables: u64,
}

impl Counters {
    pub fn snapshot(&self) -> CountersSnapshot {
        let g = |a: &AtomicU64| a.load(Ordering::Relaxed);
        CountersSnapshot {
            ops: g(&self.ops),
            inserts: g(&self.inserts),
            updates: g(&self.updates),
            deletes: g(&self.deletes),
            delete_stamps: g(&self.stamps),
            txns: g(&self.txns),
            errors: g(&self.errors),
            ddl_statements: g(&self.ddl_statements),
            probes: g(&self.probes),
            reconciled_committed: g(&self.reconciled_committed),
            reconciled_rolled_back: g(&self.reconciled_rolled_back),
            uncertain_txns: g(&self.uncertain_txns),
            uncertain_ops: g(&self.uncertain_ops),
            retired_tables: g(&self.retired_tables),
        }
    }
}

/// Changes the writers of a run may still write (`run.backlog_changes`),
/// shared by every writer of every server.
#[derive(Debug)]
pub struct ChangeBudget {
    left: AtomicU64,
}

impl ChangeBudget {
    pub fn new(total: u64) -> ChangeBudget {
        ChangeBudget {
            left: AtomicU64::new(total),
        }
    }

    /// Up to `want` changes for one transaction; 0 once the budget is spent.
    pub fn take(&self, want: u32) -> u32 {
        let mut granted = 0;
        self.left
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                granted = left.min(u64::from(want)) as u32;
                Some(left - u64::from(granted))
            })
            .ok();
        granted
    }

    pub fn exhausted(&self) -> bool {
        self.left.load(Ordering::Relaxed) == 0
    }
}

/// Shared by the writers and DDL tasks of one server.
pub struct ServerCtx {
    pub index: u16,
    pub server: Server,
    pub opts: Opts,
    /// The servers' engine, and on PostgreSQL the writers' connection string.
    pub dialect: Dialect,
    pub pg_dsn: String,
    pub naming: Naming,
    pub templates: Arc<Vec<Template>>,
    /// Where onboarded databases put their tables, as the fixture does.
    pub layout: crate::config::TablespaceLayout,
    /// The run's change budget, if it has one (shared by all servers).
    pub budget: Option<Arc<ChangeBudget>>,
    pub active: Arc<ActiveSet>,
    pub rate: Arc<Rate>,
    pub seq: Arc<AtomicU64>,
    pub counters: Arc<Counters>,
    pub probes: Probes,
    pub run_tag: u64,
    /// The configured workload so far (operations x 1000), integrated over
    /// the peak schedule and any rate change ([`target_integrator`]).
    pub target_milli_ops: Arc<AtomicU64>,
}

impl ServerCtx {
    pub fn new(
        cfg: &RunConfig,
        index: u16,
        server: &Server,
        probes: Probes,
        run_tag: u64,
    ) -> ServerCtx {
        let t = &cfg.topology;
        let opts = Opts::from(
            OptsBuilder::default()
                .ip_or_hostname(server.host.clone())
                .tcp_port(server.port)
                .user(Some(t.admin_user.clone()))
                .pass(Some(t.admin_password.clone())),
        );
        let templates: Arc<Vec<Template>> = Arc::new(
            (0..t.tables_per_database.value)
                .map(|i| Template::generate(t.seed, i as u16))
                .collect(),
        );
        ServerCtx {
            index,
            server: server.clone(),
            opts,
            dialect: t.dialect,
            pg_dsn: format!(
                "host={} port={} user={} password={} dbname={} sslmode=disable",
                server.host,
                server.port,
                t.admin_user,
                t.admin_password,
                t.postgres_database
            ),
            naming: Naming {
                database_prefix: t.database_prefix.clone(),
            },
            templates,
            layout: t.tablespace,
            budget: None,
            active: Arc::new(ActiveSet::new(
                index,
                t.databases_per_server.value,
                t.tables_per_database.value,
                &cfg.traffic.active_set.value,
                cfg.traffic.zipf_exponent.value,
                t.seed,
            )),
            rate: Rate::new(cfg.traffic.changes_per_sec_avg.value),
            seq: Arc::new(AtomicU64::new(1)),
            counters: Arc::new(Counters::default()),
            probes,
            run_tag,
            target_milli_ops: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Operations the configuration asked for so far.
    pub fn target_ops(&self) -> f64 {
        self.target_milli_ops.load(Ordering::Relaxed) as f64 / 1_000.0
    }

    fn next_version(&self) -> u64 {
        self.seq.fetch_add(1, Ordering::Relaxed)
    }
}

fn owner(table: &TableRef, writers: u32) -> u32 {
    let mut h = DefaultHasher::new();
    table.hash(&mut h);
    (h.finish() % u64::from(writers.max(1))) as u32
}

/// Whether `writer_index` owns a table of `window`'s active set that is not
/// poisoned. A writer that owns none has nothing to write until the window
/// or its poisoned tables change.
fn owns_active(
    active: &ActiveSet,
    window: u64,
    writer_index: u32,
    writers: u32,
    poisoned: &HashSet<TableRef>,
) -> bool {
    (0..active.size())
        .map(|r| active.table_at(window, r))
        .any(|t| owner(&t, writers) == writer_index && !poisoned.contains(&t))
}

/// Draws between checks for stop while looking for an owned table. A writer
/// that owns one finds it long before this; it bounds the loop if one is
/// improbable.
const PICK_ATTEMPTS: u32 = 1 << 16;

/// How often a writer that owns no active table looks again (a moving set
/// changes its tables), unless stop comes first.
const IDLE_RECHECK: Duration = Duration::from_secs(1);

/// A table of `window`'s set owned by `writer_index` and not poisoned, drawn
/// as the unbounded loop drew it; `None` if stop is signalled while looking.
/// After every [`PICK_ATTEMPTS`] misses it checks stop and yields.
async fn pick_owned(
    active: &ActiveSet,
    window: u64,
    writer_index: u32,
    writers: u32,
    poisoned: &HashSet<TableRef>,
    rng: &mut impl Rng,
    stop: &watch::Receiver<bool>,
) -> Option<TableRef> {
    let mut misses = 0u32;
    loop {
        let t = active.pick_in(window, rng);
        if owner(&t, writers) == writer_index && !poisoned.contains(&t) {
            return Some(t);
        }
        misses += 1;
        if misses == PICK_ATTEMPTS {
            if *stop.borrow() {
                return None;
            }
            misses = 0;
            tokio::task::yield_now().await;
        }
    }
}

/// One writer's activation sweep: the active set's ranks in order, keeping
/// the tables this writer owns and has not poisoned.
#[derive(Debug, Default)]
struct Sweep {
    next_rank: u64,
}

impl Sweep {
    /// The next table of the sweep, or `None` once it has covered the set.
    fn next_owned(
        &mut self,
        active: &ActiveSet,
        window: u64,
        writer_index: u32,
        writers: u32,
        poisoned: &HashSet<TableRef>,
    ) -> Option<TableRef> {
        while self.next_rank < active.size() {
            let t = active.table_at(window, self.next_rank);
            self.next_rank += 1;
            if owner(&t, writers) == writer_index && !poisoned.contains(&t) {
                return Some(t);
            }
        }
        None
    }
}

/// The table a writer changes next: its sweep's next table while it has
/// one, otherwise a draw ([`pick_owned`]). `None` on stop.
#[allow(clippy::too_many_arguments)]
async fn next_table(
    sweep: &mut Option<Sweep>,
    active: &ActiveSet,
    window: u64,
    writer_index: u32,
    writers: u32,
    poisoned: &HashSet<TableRef>,
    rng: &mut impl Rng,
    stop: &watch::Receiver<bool>,
) -> Option<TableRef> {
    if let Some(s) = sweep {
        match s.next_owned(active, window, writer_index, writers, poisoned) {
            Some(t) => return Some(t),
            None => *sweep = None,
        }
    }
    pick_owned(active, window, writer_index, writers, poisoned, rng, stop).await
}

fn now_micros() -> i64 {
    Utc::now().timestamp_micros()
}

fn sql_time(micros: i64) -> String {
    chrono::DateTime::from_timestamp_micros(micros)
        .expect("valid time")
        .format("%Y-%m-%d %H:%M:%S%.6f")
        .to_string()
}

/// The values of one written row.
#[derive(Clone, Copy)]
struct RowWrite<'a> {
    id: u64,
    version: u64,
    at: i64,
    payload: &'a str,
    /// A migrated column and its probe value.
    extra: Option<(&'a str, i64)>,
}

/// The INSERT of a full row of template `t` (MySQL).
fn insert_sql(
    db: &str,
    table: &str,
    t: &Template,
    row: &RowWrite<'_>,
) -> String {
    insert_sql_for(Dialect::Mysql, db, table, t, row)
}

/// The INSERT of a full row of template `t` in dialect `d`.
fn insert_sql_for(
    d: Dialect,
    db: &str,
    table: &str,
    t: &Template,
    row: &RowWrite<'_>,
) -> String {
    let RowWrite {
        id,
        version,
        at,
        payload,
        extra,
    } = *row;
    let mut cols = ["id", "version", "committed_at", "payload"]
        .into_iter()
        .map(|c| d.ident(c))
        .collect::<Vec<_>>();
    let mut vals = vec![
        id.to_string(),
        version.to_string(),
        format!("'{}'", sql_time(at)),
        format!("'{payload}'"),
    ];
    for (c, k) in &t.columns {
        cols.push(d.ident(c));
        vals.push(k.literal(version));
    }
    if let Some((c, v)) = extra {
        cols.push(d.ident(c));
        vals.push(v.to_string());
    }
    format!(
        "INSERT INTO {} ({}) VALUES ({})",
        d.quote(db, table),
        cols.join(", "),
        vals.join(", ")
    )
}

/// The version stamp of an update (and of the update before a delete).
fn stamp_sql(
    d: Dialect,
    db: &str,
    table: &str,
    id: u64,
    version: u64,
    at: i64,
) -> String {
    format!(
        "UPDATE {} SET {} = {version}, {} = '{}' WHERE {} = {id}",
        d.quote(db, table),
        d.ident("version"),
        d.ident("committed_at"),
        sql_time(at),
        d.ident("id")
    )
}

fn delete_sql(d: Dialect, db: &str, table: &str, id: u64) -> String {
    format!(
        "DELETE FROM {} WHERE {} = {id}",
        d.quote(db, table),
        d.ident("id")
    )
}

/// The read-back of a row's version (reconciliation).
fn version_sql(d: Dialect, db: &str, table: &str, id: u64) -> String {
    format!(
        "SELECT {} FROM {} WHERE {} = {id}",
        d.ident("version"),
        d.quote(db, table),
        d.ident("id")
    )
}

/// One transaction of `statements`, as one round trip.
fn transaction(d: Dialect, statements: &[String]) -> String {
    let begin = match d {
        Dialect::Mysql => "START TRANSACTION",
        Dialect::Postgres => "BEGIN",
    };
    format!("{begin}; {}; COMMIT", statements.join("; "))
}

/// A writer's connection: MySQL or PostgreSQL.
pub enum DbConn {
    Mysql(Conn),
    Postgres(tokio_postgres::Client),
}

impl DbConn {
    pub async fn connect(ctx: &ServerCtx) -> Result<DbConn> {
        match ctx.dialect {
            Dialect::Mysql => {
                Ok(DbConn::Mysql(Conn::new(ctx.opts.clone()).await?))
            }
            Dialect::Postgres => {
                let (c, conn) =
                    tokio_postgres::connect(&ctx.pg_dsn, tokio_postgres::NoTls)
                        .await?;
                tokio::spawn(conn);
                Ok(DbConn::Postgres(c))
            }
        }
    }

    fn dialect(&self) -> Dialect {
        match self {
            DbConn::Mysql(_) => Dialect::Mysql,
            DbConn::Postgres(_) => Dialect::Postgres,
        }
    }

    /// Run `statements` as one transaction in one round trip.
    async fn transaction(&mut self, statements: &[String]) -> Result<()> {
        let sql = transaction(self.dialect(), statements);
        match self {
            DbConn::Mysql(c) => c.query_drop(sql).await?,
            DbConn::Postgres(c) => c.batch_execute(&sql).await?,
        }
        Ok(())
    }

    async fn rollback(&mut self) {
        match self {
            DbConn::Mysql(c) => {
                c.query_drop("ROLLBACK").await.ok();
            }
            DbConn::Postgres(c) => {
                c.batch_execute("ROLLBACK").await.ok();
            }
        }
    }

    /// The row's version, `None` when the row does not exist.
    async fn version(
        &mut self,
        db: &str,
        table: &str,
        id: u64,
    ) -> Result<Option<u64>> {
        let q = version_sql(self.dialect(), db, table, id);
        Ok(match self {
            DbConn::Mysql(c) => c.query_first::<u64, _>(q).await?,
            DbConn::Postgres(c) => c
                .query_opt(&q, &[])
                .await?
                .map(|r| r.get::<_, i64>(0) as u64),
        })
    }

    async fn close(self) {
        if let DbConn::Mysql(c) = self {
            c.disconnect().await.ok();
        }
    }
}

/// Rows of this run in one table: ids `[lo, hi)` below the run's id base.
#[derive(Debug, Clone, Copy, Default)]
struct RowRange {
    lo: u64,
    hi: u64,
}

/// One writer of one server.
pub async fn writer(
    ctx: Arc<ServerCtx>,
    cfg: Arc<RunConfig>,
    writer_index: u32,
    ledger: PathBuf,
    mut stop: watch::Receiver<bool>,
) -> Result<u64> {
    let writers = cfg.traffic.writers_per_server.max(1);
    let mix: OpMix = cfg.traffic.op_mix.value;
    let rows_per_txn = cfg.traffic.rows_per_txn.value.max(1);
    let payload = "x".repeat(cfg.traffic.row_bytes.value.min(4096) as usize);
    let (avg, peak, peak_fraction) = (
        cfg.traffic.changes_per_sec_avg.value,
        cfg.traffic.changes_per_sec_peak.value,
        cfg.traffic.peak_fraction.value,
    );
    let base = ctx.run_tag << 40;
    let mut rng = StdRng::seed_from_u64(
        cfg.topology.seed
            ^ ((u64::from(ctx.index)) << 20)
            ^ u64::from(writer_index),
    );
    let mut rows: HashMap<TableRef, RowRange> = HashMap::new();
    // Tables of a transaction whose outcome is unknown: their row ranges
    // may be off, so they are not written again in this run.
    let mut poisoned: HashSet<TableRef> = HashSet::new();
    let mut out = Writer::create(&ledger)?;
    let mut uncertain = Writer::create(&ledger.with_extension("uncertain"))?;
    let mut conn = DbConn::connect(&ctx)
        .await
        .with_context(|| format!("writer connection to {}", ctx.server.name))?;
    let dialect = ctx.dialect;
    let started = Instant::now();
    let mut next_at = Instant::now();
    // Whether this writer owns an active table, by window and poisoned count.
    let mut owns: Option<(u64, usize, bool)> = None;
    let mut sweep = (cfg.traffic.activation
        == crate::config::Activation::Sweep)
        .then(Sweep::default);
    'run: loop {
        if *stop.borrow() {
            break;
        }
        // Pace: this writer's share of the server's scheduled rate.
        let scale = ctx.rate.get() / avg.max(f64::MIN_POSITIVE);
        let rate = scheduled_rate(avg, peak, peak_fraction, started.elapsed())
            * scale
            / f64::from(writers);
        let interval =
            Duration::from_secs_f64(f64::from(rows_per_txn) / rate.max(0.001));
        next_at += interval;
        let now = Instant::now();
        if next_at > now {
            tokio::select! {
                _ = tokio::time::sleep(next_at - now) => {}
                _ = stop.changed() => break,
            }
        } else if now - next_at > Duration::from_secs(1) {
            next_at = now; // do not accumulate unbounded catch-up
        }

        // One window per transaction. A writer that owns none of its tables
        // waits for stop (or the next window) instead of drawing.
        let window = ctx.active.window(started.elapsed().as_secs());
        let has = match owns {
            Some((w, p, has)) if (w, p) == (window, poisoned.len()) => has,
            _ => {
                let has = owns_active(
                    &ctx.active,
                    window,
                    writer_index,
                    writers,
                    &poisoned,
                );
                owns = Some((window, poisoned.len(), has));
                has
            }
        };
        if !has {
            tokio::select! {
                _ = tokio::time::sleep(IDLE_RECHECK) => {}
                _ = stop.changed() => break,
            }
            next_at = Instant::now();
            continue;
        }

        // With a change budget, the run stops writing once it is spent; the
        // last transaction may be shorter.
        let rows_now = match &ctx.budget {
            Some(b) => match b.take(rows_per_txn) {
                0 => break 'run,
                n => n,
            },
            None => rows_per_txn,
        };
        let mut sql = Vec::new();
        let mut records = Vec::new();
        let mut kinds = Vec::new();
        let mut planned: Vec<Planned> = Vec::new();
        for _ in 0..rows_now {
            // Nothing of this transaction has run yet: on stop, its plan is
            // dropped.
            let Some(table) = next_table(
                &mut sweep,
                &ctx.active,
                window,
                writer_index,
                writers,
                &poisoned,
                &mut rng,
                &stop,
            )
            .await
            else {
                break 'run;
            };
            let range = rows.entry(table).or_default();
            let db = ctx.naming.database(table.db);
            let tname = ctx.naming.table(table.table);
            let template = &ctx.templates[table.table as usize];
            let roll: f64 = rng.random();
            let op = if range.lo == range.hi || roll < mix.insert {
                Op::Insert
            } else if roll < mix.insert + mix.update {
                Op::Update
            } else {
                Op::Delete
            };
            let version = ctx.next_version();
            let at = now_micros();
            let (id, statements) = match op {
                Op::Insert => {
                    let id = base + range.hi;
                    range.hi += 1;
                    (
                        id,
                        vec![insert_sql_for(
                            dialect,
                            &db,
                            &tname,
                            template,
                            &RowWrite {
                                id,
                                version,
                                at,
                                payload: &payload,
                                extra: None,
                            },
                        )],
                    )
                }
                Op::Update => {
                    let id = base + rng.random_range(range.lo..range.hi);
                    (id, vec![stamp_sql(dialect, &db, &tname, id, version, at)])
                }
                Op::Delete => {
                    let id = base + range.lo;
                    range.lo += 1;
                    (
                        id,
                        vec![
                            stamp_sql(dialect, &db, &tname, id, version, at),
                            delete_sql(dialect, &db, &tname, id),
                        ],
                    )
                }
            };
            sql.extend(statements);
            planned.push(Planned {
                db: db.clone(),
                table: tname.clone(),
                row: RowKey { table, id },
                version,
                op,
            });
            let row = RowKey { table, id };
            if op == Op::Delete {
                // The stamp (an update) and the delete share the version.
                records.push(Record {
                    row,
                    version,
                    op: Op::Update,
                    at_micros: at,
                    partition: -1,
                    offset: -1,
                });
            }
            records.push(Record {
                row,
                version,
                op,
                at_micros: at,
                partition: -1,
                offset: -1,
            });
            kinds.push(op);
        }
        match conn.transaction(&sql).await {
            Ok(()) => {
                for r in &records {
                    out.append(r)?;
                }
                let c = &ctx.counters;
                c.txns.fetch_add(1, Ordering::Relaxed);
                for op in kinds {
                    c.ops.fetch_add(1, Ordering::Relaxed);
                    match op {
                        Op::Insert => c.inserts.fetch_add(1, Ordering::Relaxed),
                        Op::Update => c.updates.fetch_add(1, Ordering::Relaxed),
                        Op::Delete => {
                            c.stamps.fetch_add(1, Ordering::Relaxed);
                            c.deletes.fetch_add(1, Ordering::Relaxed)
                        }
                    };
                }
            }
            Err(e) => {
                // A lost reply leaves the commit unknown: read the rows
                // back (this writer is their only writer) to learn it.
                let c = &ctx.counters;
                c.errors.fetch_add(1, Ordering::Relaxed);
                tracing_like_warn(&ctx.server.name, &e.to_string());
                match reconcile(&ctx, &mut conn, &planned, &mut stop).await {
                    Some(true) => {
                        for r in &records {
                            out.append(r)?;
                        }
                        c.reconciled_committed.fetch_add(1, Ordering::Relaxed);
                        c.txns.fetch_add(1, Ordering::Relaxed);
                        for op in kinds {
                            c.ops.fetch_add(1, Ordering::Relaxed);
                            match op {
                                Op::Insert => {
                                    c.inserts.fetch_add(1, Ordering::Relaxed)
                                }
                                Op::Update => {
                                    c.updates.fetch_add(1, Ordering::Relaxed)
                                }
                                Op::Delete => {
                                    c.stamps.fetch_add(1, Ordering::Relaxed);
                                    c.deletes.fetch_add(1, Ordering::Relaxed)
                                }
                            };
                        }
                    }
                    Some(false) => {
                        // Not committed: undo the row-range changes.
                        for p in planned.iter().rev() {
                            if let Some(range) = rows.get_mut(&p.row.table) {
                                match p.op {
                                    Op::Insert => range.hi -= 1,
                                    Op::Delete => range.lo -= 1,
                                    Op::Update => {}
                                }
                            }
                        }
                        c.reconciled_rolled_back
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    None => {
                        // Undeterminable (the run stopped first, or the
                        // rows contradict each other): expected neither way,
                        // and the tables are retired.
                        c.uncertain_txns.fetch_add(1, Ordering::Relaxed);
                        c.uncertain_ops
                            .fetch_add(planned.len() as u64, Ordering::Relaxed);
                        for r in &records {
                            uncertain.append(r)?;
                            if poisoned.insert(r.row.table) {
                                c.retired_tables
                                    .fetch_add(1, Ordering::Relaxed);
                            }
                        }
                    }
                }
            }
        }
    }
    conn.close().await;
    uncertain.finish()?;
    out.finish()
}

/// One operation of a transaction, for reconciliation.
#[derive(Debug, Clone)]
struct Planned {
    db: String,
    table: String,
    row: RowKey,
    version: u64,
    op: Op,
}

/// What a row should look like if the transaction committed: present at
/// the version of its last operation, or absent after a delete. A row the
/// transaction both created and deleted looks the same either way and is
/// left out (`None`).
fn committed_states(
    planned: &[Planned],
) -> Vec<(&Planned, Option<Option<u64>>)> {
    let mut last: HashMap<RowKey, (usize, bool)> = HashMap::new();
    for (i, p) in planned.iter().enumerate() {
        let created = last.get(&p.row).map_or(p.op == Op::Insert, |(_, c)| *c);
        last.insert(p.row, (i, created));
    }
    let mut out: Vec<_> = last
        .into_values()
        .map(|(i, created)| {
            let p = &planned[i];
            let expect = match p.op {
                Op::Delete if created => None, // ambiguous
                Op::Delete => Some(None),
                _ => Some(Some(p.version)),
            };
            (p, expect)
        })
        .collect();
    out.sort_by_key(|(p, _)| (p.row, p.version));
    out
}

/// Decide from the rows read back: `Some(true)` committed, `Some(false)`
/// not committed, `None` when nothing decides or the rows disagree.
fn decide(states: &[(Option<Option<u64>>, Option<u64>)]) -> Option<bool> {
    let mut verdicts = states
        .iter()
        .filter_map(|(expect, actual)| expect.map(|e| e == *actual));
    let first = verdicts.next()?;
    verdicts.all(|v| v == first).then_some(first)
}

/// Learn a failed transaction's outcome by reading its rows back, retrying
/// the connection until it succeeds or the run stops.
async fn reconcile(
    ctx: &ServerCtx,
    conn: &mut DbConn,
    planned: &[Planned],
    stop: &mut watch::Receiver<bool>,
) -> Option<bool> {
    conn.rollback().await;
    let expectations = committed_states(planned);
    loop {
        let mut states = Vec::with_capacity(expectations.len());
        let mut failed = false;
        for (p, expect) in &expectations {
            match conn.version(&p.db, &p.table, p.row.id).await {
                Ok(actual) => states.push((*expect, actual)),
                Err(_) => {
                    failed = true;
                    break;
                }
            }
        }
        if !failed {
            return decide(&states);
        }
        if *stop.borrow() {
            return None;
        }
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(500)) => {}
            _ = stop.changed() => return None,
        }
        if let Ok(c) = DbConn::connect(ctx).await {
            *conn = c;
        }
    }
}

/// Integrate the configured workload of one server (the peak schedule
/// times any rate change) into `ctx.target_milli_ops` until stopped.
pub async fn target_integrator(
    ctx: Arc<ServerCtx>,
    cfg: Arc<RunConfig>,
    mut stop: watch::Receiver<bool>,
) {
    let (avg, peak, pf) = (
        cfg.traffic.changes_per_sec_avg.value,
        cfg.traffic.changes_per_sec_peak.value,
        cfg.traffic.peak_fraction.value,
    );
    let started = Instant::now();
    let mut last = started;
    loop {
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(100)) => {}
            _ = stop.changed() => break,
        }
        let now = Instant::now();
        let scale = ctx.rate.get() / avg.max(f64::MIN_POSITIVE);
        let rate = scheduled_rate(avg, peak, pf, now - started) * scale;
        let add = rate * (now - last).as_secs_f64() * 1_000.0;
        ctx.target_milli_ops
            .fetch_add(add as u64, Ordering::Relaxed);
        last = now;
    }
}

fn tracing_like_warn(server: &str, error: &str) {
    eprintln!("  driver {server}: transaction failed: {error}");
}

/// Apply one migration statement to every customer database of the server
/// (in rollout order), writing a probe row after each `ALTER TABLE`.
pub async fn migration(
    ctx: Arc<ServerCtx>,
    cfg: Arc<RunConfig>,
    generation: u32,
    ledger: &Path,
    mut stop: watch::Receiver<bool>,
) -> Result<u64> {
    let ddl = &cfg.ddl;
    let statements = ddl.migration_statements.as_ref().map_or(0, |p| p.value);
    let pace = ddl
        .migration_pace
        .as_ref()
        .map_or(1.0, |p| p.value)
        .max(0.001);
    let (group, gap) = match ddl.migration_rollout.as_ref().map(|p| &p.value) {
        Some(crate::config::Rollout::Staged {
            group_size,
            gap_secs,
        }) => (*group_size, Duration::from_secs(*gap_secs)),
        _ => (u32::MAX, Duration::ZERO),
    };
    let databases = cfg.topology.databases_per_server.value;
    let tables = cfg.topology.tables_per_database.value as u16;
    let mut out = Writer::create(ledger)?;
    let mut conn = Conn::new(ctx.opts.clone()).await?;
    // Probe ids live in their own range of the run's id space.
    let mut probe_id = (ctx.run_tag << 40) | (1 << 39);
    let mut done = 0u64;
    for s in 0..statements {
        let column = topology::migration_column(generation, s);
        let t = topology::migration_table(s, tables);
        for db in 0..databases {
            if *stop.borrow() {
                conn.disconnect().await.ok();
                out.finish()?;
                return Ok(done);
            }
            if db > 0 && db % group == 0 && !gap.is_zero() {
                tokio::select! {
                    _ = tokio::time::sleep(gap) => {}
                    _ = stop.changed() => {}
                }
            }
            let dbn = ctx.naming.database(db);
            let tname = ctx.naming.table(t);
            conn.query_drop(topology::migration_sql(&dbn, &tname, &column))
                .await
                .with_context(|| format!("migrate {dbn}.{tname}"))?;
            ctx.counters.ddl_statements.fetch_add(1, Ordering::Relaxed);
            let version = ctx.next_version();
            let at = now_micros();
            let value = (version % 1_000_000_000) as i64;
            probe_id += 1;
            let row = RowKey {
                table: TableRef {
                    server: ctx.index,
                    db,
                    table: t,
                },
                id: probe_id,
            };
            ctx.probes.expect(row, version, column.clone(), value);
            conn.query_drop(insert_sql(
                &dbn,
                &tname,
                &ctx.templates[t as usize],
                &RowWrite {
                    id: probe_id,
                    version,
                    at,
                    payload: "probe",
                    extra: Some((&column, value)),
                },
            ))
            .await?;
            out.append(&Record {
                row,
                version,
                op: Op::Insert,
                at_micros: at,
                partition: -1,
                offset: -1,
            })?;
            ctx.counters.probes.fetch_add(1, Ordering::Relaxed);
            done += 1;
            tokio::time::sleep(Duration::from_secs_f64(1.0 / pace)).await;
        }
    }
    conn.disconnect().await.ok();
    out.finish()?;
    Ok(done)
}

/// First database index of onboarded customers: beyond any fixture, so
/// offboarding (which drops only databases onboarded in this run) never
/// touches the reusable fixture.
pub const ONBOARD_BASE: u32 = 90_000;

#[derive(Debug, Clone, Default, Serialize)]
pub struct LifecycleReport {
    pub onboarded: u32,
    pub offboarded: u32,
    pub rows_written: u64,
}

/// Onboard and offboard customers at the configured rates until stopped:
/// onboarding creates a database with every template table and writes one
/// row per table; offboarding drops the oldest database onboarded in this
/// run.
pub async fn lifecycle(
    ctx: Arc<ServerCtx>,
    cfg: Arc<RunConfig>,
    ledger: &Path,
    mut stop: watch::Receiver<bool>,
) -> Result<LifecycleReport> {
    let rate = |p: &Option<crate::config::Param<f64>>| {
        p.as_ref().map_or(0.0, |p| p.value)
    };
    let (on, off) = (
        rate(&cfg.lifecycle.onboard_per_hour),
        rate(&cfg.lifecycle.offboard_per_hour),
    );
    let mut report = LifecycleReport::default();
    if on <= 0.0 && off <= 0.0 {
        return Ok(report);
    }
    let mut out = Writer::create(ledger)?;
    let mut conn = Conn::new(ctx.opts.clone()).await?;
    let every = |per_hour: f64| {
        (per_hour > 0.0).then(|| Duration::from_secs_f64(3_600.0 / per_hour))
    };
    let (on_every, off_every) = (every(on), every(off));
    let started = Instant::now();
    let (mut next_on, mut next_off) = (on_every, off_every);
    let mut live: std::collections::VecDeque<u32> = Default::default();
    let mut next_index = ONBOARD_BASE + (ctx.run_tag as u32 % 1_000) * 9;
    let id_base = (ctx.run_tag << 40) | (1 << 38);
    loop {
        let due = [next_on, next_off].into_iter().flatten().min();
        let Some(due) = due else { break };
        let wait = due.saturating_sub(started.elapsed());
        tokio::select! {
            _ = tokio::time::sleep(wait) => {}
            _ = stop.changed() => break,
        }
        if *stop.borrow() {
            break;
        }
        if next_on == Some(due) {
            let db = next_index;
            next_index += 1;
            let name = ctx.naming.database(db);
            let ts =
                crate::fixture::create_database(&mut conn, &name, ctx.layout)
                    .await?;
            for t in ctx.templates.iter() {
                let tname = ctx.naming.table(t.index);
                conn.query_drop(t.create_sql(&name, &tname, ts.as_deref()))
                    .await?;
                let version = ctx.next_version();
                let at = now_micros();
                let id = id_base + u64::from(t.index);
                conn.query_drop(insert_sql(
                    &name,
                    &tname,
                    t,
                    &RowWrite {
                        id,
                        version,
                        at,
                        payload: "onboard",
                        extra: None,
                    },
                ))
                .await?;
                out.append(&Record {
                    row: RowKey {
                        table: TableRef {
                            server: ctx.index,
                            db,
                            table: t.index,
                        },
                        id,
                    },
                    version,
                    op: Op::Insert,
                    at_micros: at,
                    partition: -1,
                    offset: -1,
                })?;
                report.rows_written += 1;
            }
            live.push_back(db);
            report.onboarded += 1;
            next_on = on_every.map(|e| due + e);
        }
        if next_off == Some(due) {
            if let Some(db) = live.pop_front() {
                crate::fixture::drop_database(
                    &mut conn,
                    &ctx.naming.database(db),
                    ctx.layout,
                )
                .await?;
                report.offboarded += 1;
            }
            next_off = off_every.map(|e| due + e);
        }
    }
    conn.disconnect().await.ok();
    out.finish()?;
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ActiveSetPattern;

    /// G3's A1: 4 active tables among 40,000, 8 writers.
    fn a1() -> ActiveSet {
        ActiveSet::new(
            0,
            200,
            200,
            &ActiveSetPattern::Fixed { fraction: 0.0001 },
            1.0,
            1,
        )
    }

    #[test]
    fn with_fewer_active_tables_than_writers_some_writers_own_none() {
        let set = a1();
        assert_eq!(set.size(), 4);
        let none = HashSet::new();
        let owning: Vec<u32> = (0..8)
            .filter(|&w| owns_active(&set, 0, w, 8, &none))
            .collect();
        assert!(!owning.is_empty() && owning.len() <= 4, "{owning:?}");
        // Poisoning every table a writer owns leaves it nothing.
        let w = owning[0];
        let poisoned: HashSet<TableRef> = (0..set.size())
            .map(|r| set.table_at(0, r))
            .filter(|t| owner(t, 8) == w)
            .collect();
        assert!(!owns_active(&set, 0, w, 8, &poisoned));
    }

    /// A change budget shared by concurrent writers grants exactly its total,
    /// the last grant cut to what is left, then nothing.
    #[test]
    fn a_change_budget_grants_exactly_its_total() {
        let b = Arc::new(ChangeBudget::new(10_001));
        let granted: u64 = (0..8)
            .map(|_| {
                let b = b.clone();
                std::thread::spawn(move || {
                    let mut n = 0u64;
                    loop {
                        match b.take(7) {
                            0 => return n,
                            g => {
                                assert!(g <= 7);
                                n += u64::from(g);
                            }
                        }
                    }
                })
            })
            .map(|h| h.join().unwrap())
            .sum();
        assert_eq!(granted, 10_001);
        assert!(b.exhausted());
        assert_eq!(b.take(1), 0);
    }

    /// The activation sweep: across the writers, every active table exactly
    /// once, each by its owner, poisoned tables skipped.
    #[test]
    fn a_sweep_visits_every_active_table_once_across_writers() {
        let set = ActiveSet::new(
            0,
            20,
            50,
            &ActiveSetPattern::Fixed { fraction: 0.5 },
            1.0,
            7,
        );
        let poisoned: HashSet<TableRef> =
            HashSet::from([set.table_at(0, 3), set.table_at(0, 400)]);
        let mut seen = HashSet::new();
        for w in 0..3 {
            let mut sweep = Sweep::default();
            while let Some(t) = sweep.next_owned(&set, 0, w, 3, &poisoned) {
                assert_eq!(owner(&t, 3), w, "only the owner writes a table");
                assert!(seen.insert(t), "{t:?} twice");
            }
            assert_eq!(sweep.next_owned(&set, 0, w, 3, &poisoned), None);
        }
        let all: HashSet<TableRef> =
            (0..set.size()).map(|r| set.table_at(0, r)).collect();
        assert_eq!(all.len(), 500);
        assert_eq!(seen, &all - &poisoned);
    }

    /// With a sweep, a writer first gets its sweep's tables in order, then
    /// draws exactly as a writer without one.
    #[tokio::test]
    async fn after_its_sweep_a_writer_draws_as_without_one() {
        let set = a1();
        let none = HashSet::new();
        let (_tx, stop) = watch::channel(false);
        for w in (0..8).filter(|&w| owns_active(&set, 0, w, 8, &none)) {
            let mut expected = Sweep::default();
            let swept: Vec<TableRef> = std::iter::from_fn(|| {
                expected.next_owned(&set, 0, w, 8, &none)
            })
            .collect();
            assert!(!swept.is_empty());
            let (mut a, mut b) =
                (StdRng::seed_from_u64(9), StdRng::seed_from_u64(9));
            let mut sweep = Some(Sweep::default());
            for t in &swept {
                let got =
                    next_table(&mut sweep, &set, 0, w, 8, &none, &mut a, &stop)
                        .await;
                assert_eq!(got, Some(*t));
            }
            for _ in 0..100 {
                let got =
                    next_table(&mut sweep, &set, 0, w, 8, &none, &mut a, &stop)
                        .await;
                let plain =
                    pick_owned(&set, 0, w, 8, &none, &mut b, &stop).await;
                assert_eq!(got, plain);
            }
            let mut off = None;
            let (mut c, mut d) =
                (StdRng::seed_from_u64(5), StdRng::seed_from_u64(5));
            assert_eq!(
                next_table(&mut off, &set, 0, w, 8, &none, &mut c, &stop).await,
                pick_owned(&set, 0, w, 8, &none, &mut d, &stop).await,
                "no sweep: as before"
            );
        }
    }

    /// A writer that owns tables draws exactly what the unbounded loop drew.
    #[tokio::test]
    async fn an_owning_writer_draws_as_before() {
        let set = a1();
        let none = HashSet::new();
        let (_tx, stop) = watch::channel(false);
        for w in (0..8).filter(|&w| owns_active(&set, 0, w, 8, &none)) {
            let (mut a, mut b) =
                (StdRng::seed_from_u64(9), StdRng::seed_from_u64(9));
            for _ in 0..1_000 {
                let before = loop {
                    let t = set.pick(0, &mut a);
                    if owner(&t, 8) == w {
                        break t;
                    }
                };
                let now = pick_owned(&set, 0, w, 8, &none, &mut b, &stop).await;
                assert_eq!(now, Some(before));
            }
        }
    }

    /// A writer that owns nothing gives up its thread between attempts and
    /// returns as soon as stop is signalled, even on one thread.
    #[tokio::test(flavor = "current_thread")]
    async fn a_writer_that_owns_nothing_returns_on_stop() {
        let set = a1();
        let none = HashSet::new();
        let empty = (0..8)
            .find(|&w| !owns_active(&set, 0, w, 8, &none))
            .unwrap();
        let (tx, stop) = watch::channel(false);
        let picking = tokio::spawn(async move {
            let mut rng = StdRng::seed_from_u64(9);
            pick_owned(&set, 0, empty, 8, &HashSet::new(), &mut rng, &stop)
                .await
        });
        tokio::task::yield_now().await;
        tx.send(true).unwrap();
        let r = tokio::time::timeout(Duration::from_secs(10), picking)
            .await
            .expect("returns promptly once stopped")
            .unwrap();
        assert_eq!(r, None);
    }

    #[test]
    fn the_schedule_bursts_to_peak_for_its_fraction_of_each_minute() {
        let r = |s| scheduled_rate(100.0, 1_000.0, 0.1, Duration::from_secs(s));
        assert_eq!(r(0), 1_000.0);
        assert_eq!(r(5), 1_000.0);
        assert_eq!(r(6), 100.0);
        assert_eq!(r(65), 1_000.0);
        assert_eq!(scheduled_rate(100.0, 1_000.0, 0.0, Duration::ZERO), 100.0);
    }

    #[test]
    fn every_table_has_exactly_one_writer() {
        let mut counts = [0u32; 4];
        for db in 0..100 {
            for table in 0..50 {
                let t = TableRef {
                    server: 0,
                    db,
                    table,
                };
                let w = owner(&t, 4);
                assert_eq!(w, owner(&t, 4), "stable");
                counts[w as usize] += 1;
            }
        }
        assert!(counts.iter().all(|&c| c > 1_000), "spread: {counts:?}");
    }

    #[test]
    fn inserts_carry_every_template_column() {
        let t = Template::generate(1, 3);
        let sql = insert_sql(
            "cust_00001",
            "t003",
            &t,
            &RowWrite {
                id: 5,
                version: 9,
                at: 0,
                payload: "p",
                extra: Some(("m0001_00", 42)),
            },
        );
        assert!(sql.starts_with("INSERT INTO `cust_00001`.`t003`"));
        assert_eq!(sql.matches('`').count() / 2, 2 + 4 + t.columns.len() + 1);
        assert!(sql.contains("`m0001_00`") && sql.ends_with("42)"));
        assert!(sql.contains("'1970-01-01 00:00:00.000000'"));
    }

    /// The PostgreSQL statements of each operation: the same columns and
    /// values as MySQL's, with PostgreSQL quoting.
    #[test]
    fn postgres_statements_quote_for_postgres() {
        let t = Template::generate(1, 3);
        let row = RowWrite {
            id: 5,
            version: 9,
            at: 0,
            payload: "p",
            extra: None,
        };
        let pg =
            insert_sql_for(Dialect::Postgres, "cust_00001", "t003", &t, &row);
        let my = insert_sql("cust_00001", "t003", &t, &row);
        assert!(pg.starts_with(
            "INSERT INTO \"cust_00001\".\"t003\" (\"id\", \"version\""
        ));
        assert!(!pg.contains('`'));
        assert_eq!(
            pg,
            my.replace('`', "\""),
            "the same statement, quoted differently"
        );
        assert_eq!(
            stamp_sql(Dialect::Postgres, "cust_00001", "t003", 5, 9, 0),
            "UPDATE \"cust_00001\".\"t003\" SET \"version\" = 9, \"committed_at\" = \
             '1970-01-01 00:00:00.000000' WHERE \"id\" = 5"
        );
        assert_eq!(
            delete_sql(Dialect::Postgres, "cust_00001", "t003", 5),
            "DELETE FROM \"cust_00001\".\"t003\" WHERE \"id\" = 5"
        );
        assert_eq!(
            version_sql(Dialect::Postgres, "cust_00001", "t003", 5),
            "SELECT \"version\" FROM \"cust_00001\".\"t003\" WHERE \"id\" = 5"
        );
        assert_eq!(
            stamp_sql(Dialect::Mysql, "d", "t", 1, 2, 0),
            "UPDATE `d`.`t` SET `version` = 2, `committed_at` = '1970-01-01 00:00:00.000000' WHERE `id` = 1"
        );
        assert_eq!(
            transaction(Dialect::Postgres, &["A".into(), "B".into()]),
            "BEGIN; A; B; COMMIT"
        );
        assert_eq!(
            transaction(Dialect::Mysql, &["A".into()]),
            "START TRANSACTION; A; COMMIT"
        );
    }

    #[test]
    fn rate_control_scales_the_schedule() {
        let r = Rate::new(100.0);
        r.set(1_000.0);
        assert_eq!(r.get(), 1_000.0);
    }

    fn planned(id: u64, version: u64, op: Op) -> Planned {
        Planned {
            db: "d".into(),
            table: "t".into(),
            row: RowKey {
                table: TableRef {
                    server: 0,
                    db: 0,
                    table: 0,
                },
                id,
            },
            version,
            op,
        }
    }

    #[test]
    fn reconciliation_follows_each_rows_last_operation() {
        // Insert row 1 (v5), then update it (v6) in the same transaction.
        let p = [
            planned(1, 5, Op::Insert),
            planned(1, 6, Op::Update),
            planned(2, 7, Op::Delete),
        ];
        let states = committed_states(&p);
        assert_eq!(states.len(), 2);
        let expect: Vec<_> = states.iter().map(|(_, e)| *e).collect();
        assert_eq!(expect, vec![Some(Some(6)), Some(None)]);
        // Committed: row 1 at v6, row 2 gone.
        assert_eq!(
            decide(&[(expect[0], Some(6)), (expect[1], None)]),
            Some(true)
        );
        // Rolled back: row 1 absent, row 2 still present at its old version.
        assert_eq!(
            decide(&[(expect[0], None), (expect[1], Some(3))]),
            Some(false)
        );
        // Contradictory rows decide nothing.
        assert_eq!(decide(&[(expect[0], Some(6)), (expect[1], Some(3))]), None);
    }

    #[test]
    fn a_row_created_and_deleted_in_the_transaction_decides_nothing() {
        let p = [planned(1, 5, Op::Insert), planned(1, 5, Op::Delete)];
        let states = committed_states(&p);
        assert_eq!(states[0].1, None);
        assert_eq!(
            decide(&[(None, None)]),
            None,
            "only ambiguous rows: undeterminable"
        );
    }
}
