//! Online snapshot copies, MySQL side (the engine-neutral driver is
//! [`crate::online_snapshot`]).
//!
//! A chunk is read on its lane's own connection: the executed GTID set `L`,
//! then a short `START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY`
//! reading `key > last key ORDER BY key LIMIT chunk_size`, then `H`, the
//! capture end (`mysql_binlog_scan::read_capture_end`: the owned GTIDs and
//! the executed set, waiting without a lock for owned ones to execute). No
//! lock, no write and no DDL on the source.
//!
//! The replication loop records, per transaction (by its GTID) it
//! dispatches, the keys that transaction changed in a table with an open
//! window: the key columns of every row image, decoded by the same decoder
//! the snapshot rows are (so equal stored values give equal keys). A chunk
//! is emitted once the stream stands at a transaction boundary whose
//! executed set contains `H`, without the rows whose keys a transaction
//! outside `L` changed:
//!
//! - a GTID enters the executed set only after its engine commit, so every
//!   transaction in `L` is visible to the chunk, and its own events, all
//!   dispatched before the chunk is emitted, carry the same state or an
//!   older one, which the chunk rows follow;
//! - a transaction outside `L` dispatched before the emit has its keys
//!   dropped from the chunk: its events carry the newer state, and with
//!   full row images (`binlog_row_image = FULL`, required) its last event
//!   carries the whole row;
//! - a transaction outside `H` was not visible to the chunk: its events
//!   follow the chunk rows.
//!
//! A statement that may change the table without row events (DDL, a
//! TRUNCATE) makes the chunk unusable when it is outside `L`, as do too many
//! recorded keys and a reconnect: the chunk is read again. The table's
//! columns are compared before and after each read with the schema the rows
//! are decoded with; a difference loads the schema again and reads again.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, anyhow, bail};
use deltaforge_core::canonical::{
    DateTimeValue, DateValue, DbValue, Decimal, TimestampValue,
};
use deltaforge_core::{CanonicalValue, CheckpointMeta, SourceItem};
use mysql_async::Value;
use mysql_async::prelude::Queryable;
use mysql_binlog_connector_rust::column::column_value::ColumnValue;
use tokio::sync::mpsc;
use tracing::debug;

use super::mysql_ddl_attribution::{BarrierScopeOf, DdlEffect, same_name};
use super::mysql_decode::{ColumnKind, Raw, TableDecoder};
use super::mysql_decode_pool::Images;
use super::mysql_errors::LoopControl;
use super::mysql_helpers::{checkpoint_lineage, make_checkpoint_meta};
use super::mysql_schema_loader::LoadedSchema;
use super::mysql_snapshot::{CopyConn, RowShape, SNAPSHOT_SESSION};
use super::{MySqlCheckpoint, MySqlSchemaLoader, RunCtx};
use crate::durable_checkpoint::{DurableWatermark, WmPos};
use crate::gtid_set::GtidSet;
use crate::online_snapshot::{self, Engine, Key, Mark};
use crate::snapshot_generation::PersistedLineage;
use crate::snapshot_position::{ChunkCursor, PROGRESS_FORMAT, Progress};
use crate::snapshot_queue::PlanItem;

/// The MySQL online copy.
pub(crate) type ChunkDriver = online_snapshot::ChunkDriver<My>;
pub(crate) type ChunkResult = online_snapshot::ChunkResult<My>;
pub(crate) type ChunkedStart = online_snapshot::ChunkedStart<My>;
pub(crate) type Owner = online_snapshot::Owner<My>;
type ChunkRequest = online_snapshot::ChunkRequest<My>;
type ChunkRead = online_snapshot::ChunkRead<My>;

// ============================================================================
// Keys
// ============================================================================

/// A decoded key value as the window and the cursor hold it (`None`: NULL).
/// Snapshot rows and binlog rows decode a stored value to the same
/// canonical value, so they give the same text.
pub(crate) fn key_text(v: &CanonicalValue) -> Result<Option<String>, String> {
    let db = match v {
        CanonicalValue::Null => return Ok(None),
        CanonicalValue::Db(db) => db,
        // MariaDB INET4/INET6: the server's own text, which it reads back.
        CanonicalValue::Opaque(o) => return Ok(Some(o.text.clone())),
        _ => return Err("not a database value".into()),
    };
    Ok(Some(match db {
        DbValue::Int { value, .. } => value.to_string(),
        DbValue::UInt { value, .. } => value.to_string(),
        DbValue::Year(y) => y.to_string(),
        DbValue::Decimal(Decimal::Finite(text)) => text.clone(),
        DbValue::Float32(f) => float_text(f64::from(*f)),
        DbValue::Float64(f) => float_text(*f),
        DbValue::Text(s) => s.clone(),
        DbValue::Binary(b) => hex::encode(b),
        DbValue::Uuid(u) => deltaforge_core::canonical::render::uuid_text(u),
        DbValue::Enum(e) => e.index.to_string(),
        DbValue::Date(DateValue::Civil(d)) => {
            format!("{:04}-{:02}-{:02}", d.year(), d.month(), d.day())
        }
        DbValue::DateTime(DateTimeValue::Civil {
            date,
            micros_of_day,
            ..
        }) => format!(
            "{:04}-{:02}-{:02}T{micros_of_day}",
            date.year(),
            date.month(),
            date.day()
        ),
        DbValue::Timestamp(TimestampValue::Instant { micros, .. }) => {
            micros.to_string()
        }
        DbValue::Timestamp(TimestampValue::Zero { .. }) => "zero".into(),
        DbValue::Time(t) => t.micros().to_string(),
        other => {
            let variant = format!("{other:?}");
            let variant = variant.split(['(', ' ', '{']).next().unwrap_or("");
            return Err(format!(
                "a {variant} key cannot order an online snapshot"
            ));
        }
    }))
}

/// The exact value of a float key: the shortest text that parses back to
/// the same double, `-0.0` as `0.0` (the database compares them equal).
fn float_text(f: f64) -> String {
    if f == 0.0 {
        "0".into()
    } else {
        format!("{f:?}")
    }
}

/// A key column as the reader binds it.
#[derive(Debug, Clone)]
pub(crate) struct KeyCol {
    name: String,
    kind: ColumnKind,
    /// DECIMAL's declared precision and scale.
    precision: Option<i64>,
    scale: Option<i64>,
}

pub(crate) fn quote(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

/// The placeholder expression and the binary parameter that compare
/// `col`'s values with the key value `text` exactly.
fn bind(col: &KeyCol, text: &str) -> anyhow::Result<(String, Value)> {
    let bad = || anyhow!("unreadable cursor value for key column {}", col.name);
    let plain = |v: Value| Ok(("?".to_string(), v));
    match &col.kind {
        ColumnKind::Int {
            unsigned: false, ..
        } => plain(Value::Int(text.parse().map_err(|_| bad())?)),
        ColumnKind::Int { unsigned: true, .. } | ColumnKind::Year => {
            plain(Value::UInt(text.parse().map_err(|_| bad())?))
        }
        ColumnKind::Decimal => {
            // Compared as decimals: a string parameter would compare as a
            // double.
            let p = col.precision.unwrap_or(65).clamp(1, 65);
            let s = col.scale.unwrap_or(30).clamp(0, 30).min(p);
            Ok((
                format!("CAST(? AS DECIMAL({p},{s}))"),
                Value::Bytes(text.as_bytes().to_vec()),
            ))
        }
        ColumnKind::Float => {
            let f: f64 = text.parse().map_err(|_| bad())?;
            plain(Value::Float(f as f32))
        }
        ColumnKind::Double => {
            plain(Value::Double(text.parse().map_err(|_| bad())?))
        }
        ColumnKind::Text { .. } => {
            plain(Value::Bytes(text.as_bytes().to_vec()))
        }
        ColumnKind::Binary { .. } => {
            plain(Value::Bytes(hex::decode(text).map_err(|_| bad())?))
        }
        // MariaDB UUID and INET: the text, which the server converts to the
        // column's type (its order, as `ORDER BY` uses).
        ColumnKind::Uuid | ColumnKind::Inet { .. } => {
            plain(Value::Bytes(text.as_bytes().to_vec()))
        }
        ColumnKind::Enum { .. } => {
            plain(Value::UInt(text.parse().map_err(|_| bad())?))
        }
        ColumnKind::Date => {
            let (y, m, d) = civil(text).ok_or_else(bad)?;
            plain(Value::Date(y, m, d, 0, 0, 0, 0))
        }
        ColumnKind::DateTime { .. } => {
            let (date, micros) = text.split_once('T').ok_or_else(bad)?;
            let (y, m, d) = civil(date).ok_or_else(bad)?;
            let micros: i64 = micros.parse().map_err(|_| bad())?;
            let (h, mi, s, us) = clock(micros);
            plain(Value::Date(y, m, d, h, mi, s, us))
        }
        ColumnKind::Timestamp { .. } => {
            if text == "zero" {
                return plain(Value::Date(0, 0, 0, 0, 0, 0, 0));
            }
            // The reader's session zone is UTC.
            let micros: i64 = text.parse().map_err(|_| bad())?;
            let day =
                micros.div_euclid(deltaforge_core::canonical::MICROS_PER_DAY);
            let of_day =
                micros.rem_euclid(deltaforge_core::canonical::MICROS_PER_DAY);
            let date =
                deltaforge_core::canonical::CivilDate::from_days_since_epoch(
                    day,
                )
                .map_err(|_| bad())?;
            let (h, mi, s, us) = clock(of_day);
            plain(Value::Date(
                u16::try_from(date.year()).map_err(|_| bad())?,
                date.month(),
                date.day(),
                h,
                mi,
                s,
                us,
            ))
        }
        ColumnKind::Time { .. } => {
            let micros: i64 = text.parse().map_err(|_| bad())?;
            let negative = micros < 0;
            let abs = micros.unsigned_abs();
            let us = (abs % 1_000_000) as u32;
            let secs = abs / 1_000_000;
            let hours = secs / 3600;
            plain(Value::Time(
                negative,
                u32::try_from(hours / 24).map_err(|_| bad())?,
                (hours % 24) as u8,
                (secs / 60 % 60) as u8,
                (secs % 60) as u8,
                us,
            ))
        }
        ColumnKind::Bit { .. } | ColumnKind::Set { .. } | ColumnKind::Json => {
            bail!(
                "key column {} cannot order an online snapshot (use strategy \
                 point_in_time)",
                col.name
            )
        }
    }
}

fn civil(text: &str) -> Option<(u16, u8, u8)> {
    let mut parts = text.splitn(3, '-');
    Some((
        parts.next()?.parse().ok()?,
        parts.next()?.parse().ok()?,
        parts.next()?.parse().ok()?,
    ))
}

fn clock(micros: i64) -> (u8, u8, u8, u32) {
    let us = (micros % 1_000_000) as u32;
    let secs = micros / 1_000_000;
    (
        (secs / 3600) as u8,
        (secs / 60 % 60) as u8,
        (secs % 60) as u8,
        us,
    )
}

/// The rows after `after` in key order: `a > ? OR (a = ? AND b > ?) ...`
/// (the expanded form: every supported version reads it as a key range).
fn keyset(
    cols: &[KeyCol],
    after: &Key,
) -> anyhow::Result<(String, Vec<Value>)> {
    if after.len() != cols.len() {
        bail!(
            "the cursor has {} key values, the table {} key columns",
            after.len(),
            cols.len()
        );
    }
    let mut ors = Vec::with_capacity(cols.len());
    let mut params = Vec::new();
    for i in 0..cols.len() {
        let mut ands = Vec::with_capacity(i + 1);
        for (j, col) in cols.iter().enumerate().take(i + 1) {
            let text = after[j].as_deref().ok_or_else(|| {
                anyhow!(
                    "a NULL key column cannot order the online snapshot (use \
                     strategy point_in_time)"
                )
            })?;
            let (expr, v) = bind(col, text)?;
            let op = if j == i { ">" } else { "=" };
            ands.push(format!("{} {op} {expr}", quote(&col.name)));
            params.push(v);
        }
        ors.push(format!("({})", ands.join(" AND ")));
    }
    Ok((ors.join(" OR "), params))
}

/// The key columns `identity` of a loaded table, as the reader binds them.
pub(crate) fn key_cols(
    loaded: &LoadedSchema,
    identity: &[String],
    db: &str,
    table: &str,
) -> anyhow::Result<Vec<KeyCol>> {
    let mut keys = Vec::with_capacity(identity.len());
    for name in identity {
        let decoder = loaded
            .decoder
            .columns
            .iter()
            .find(|c| c.name == *name)
            .ok_or_else(|| {
            anyhow!("key column {name:?} of {db}.{table} is gone")
        })?;
        let column = loaded.schema.column(name);
        keys.push(KeyCol {
            name: name.clone(),
            kind: decoder.kind.clone().map_err(|e| {
                anyhow!("key column {name:?} of {db}.{table}: {e}")
            })?,
            precision: column.and_then(|c| c.numeric_precision),
            scale: column.and_then(|c| c.numeric_scale),
        });
    }
    Ok(keys)
}

/// The statement and parameters reading the `limit` rows after `after` in
/// key order.
pub(crate) fn chunk_sql(
    shape: &RowShape,
    keys: &[KeyCol],
    after: Option<&Key>,
    limit: usize,
) -> anyhow::Result<(String, Vec<Value>)> {
    let (filter, params) = match after {
        None => (String::new(), Vec::new()),
        Some(after) => {
            let (f, p) = keyset(keys, after)?;
            (format!("WHERE {f}"), p)
        }
    };
    let order = keys
        .iter()
        .map(|k| quote(&k.name))
        .collect::<Vec<_>>()
        .join(", ");
    Ok((
        format!(
            "SELECT {} FROM {}.{} {filter} ORDER BY {order} LIMIT {limit}",
            shape.select_list()?,
            quote(&shape.db),
            quote(&shape.table),
        ),
        params,
    ))
}

/// The key of each snapshot row, in order.
pub(crate) fn row_keys(
    events: &[deltaforge_core::Event],
    keys: &[KeyCol],
    db: &str,
    table: &str,
) -> anyhow::Result<Vec<Key>> {
    events
        .iter()
        .map(|ev| {
            let row = ev.after.as_ref().ok_or_else(|| {
                anyhow!("a snapshot row of {db}.{table} without its values")
            })?;
            keys.iter()
                .map(|k| {
                    let v = row.get(&k.name).ok_or_else(|| {
                        anyhow!("key column {} missing from a row", k.name)
                    })?;
                    key_text(v).map_err(|e| anyhow!("{db}.{table}: {e}"))
                })
                .collect()
        })
        .collect()
}

// ============================================================================
// The reader
// ============================================================================

/// The table's columns as the catalog has them now (`name:type:collation
/// id`, in order; empty: the table is gone).
const FINGERPRINT_SQL: &str = "SELECT COALESCE(GROUP_CONCAT(CONCAT_WS(':', \
     c.COLUMN_NAME, c.COLUMN_TYPE, IFNULL(co.ID, '')) ORDER BY \
     c.ORDINAL_POSITION SEPARATOR ','), '') FROM INFORMATION_SCHEMA.COLUMNS c \
     LEFT JOIN INFORMATION_SCHEMA.COLLATIONS co ON co.COLLATION_NAME = \
     c.COLLATION_NAME WHERE c.TABLE_SCHEMA = ? AND c.TABLE_NAME = ?";

/// [`FINGERPRINT_SQL`]'s text for a loaded schema.
fn fingerprint_of(schema: &super::MySqlTableSchema) -> String {
    let mut cols: Vec<&super::MySqlColumn> = schema.columns.iter().collect();
    cols.sort_by_key(|c| c.ordinal_position);
    cols.iter()
        .map(|c| {
            format!(
                "{}:{}:{}",
                c.name,
                c.column_type,
                c.collation_id.map(|i| i.to_string()).unwrap_or_default()
            )
        })
        .collect::<Vec<_>>()
        .join(",")
}

/// How one table is read, while its columns stay the same.
struct TableRead {
    db: String,
    table: String,
    fingerprint: String,
    shape: RowShape,
    keys: Vec<KeyCol>,
}

/// What a lane's reader task needs.
#[derive(Clone)]
pub(crate) struct Reader {
    pub dsn: crate::credentials::SharedDsn,
    /// Every reader connection must be this server.
    pub expected_uuid: String,
    pub lineage_hash: String,
    pub loader: MySqlSchemaLoader,
    pub source_id: String,
    pub pipeline: String,
    pub tenant: String,
    pub generation: u64,
    pub lineage: PersistedLineage,
    pub type_mapping: deltaforge_core::TypeMapping,
    /// How long `H` waits for owned GTIDs to execute.
    pub capture_wait: Duration,
}

/// A server error a changed table definition gives a read in a snapshot
/// opened before the change (`ER_TABLE_DEF_CHANGED`).
fn table_def_changed(e: &mysql_async::Error) -> bool {
    matches!(e, mysql_async::Error::Server(s) if s.code == 1412)
}

impl Reader {
    /// Answer requests until the driver goes away.
    pub(crate) async fn run(
        self,
        mut requests: mpsc::Receiver<ChunkRequest>,
        results: mpsc::Sender<ChunkResult>,
    ) {
        let mut conn: Option<CopyConn> = None;
        let mut table: Option<TableRead> = None;
        while let Some(req) = requests.recv().await {
            let outcome = self.read(&mut conn, &mut table, &req).await;
            if outcome.is_err() {
                // A fresh connection next time.
                conn = None;
            }
            if results
                .send(ChunkResult {
                    id: req.id,
                    outcome,
                })
                .await
                .is_err()
            {
                return;
            }
        }
    }

    async fn connect(&self) -> anyhow::Result<CopyConn> {
        let opts = super::mysql_tls::opts(self.dsn.current().expose())
            .map_err(anyhow::Error::msg)
            .context("the source DSN")?;
        let mut c = CopyConn::new(
            mysql_async::Conn::new(opts)
                .await
                .context("connect the chunk reader")?,
            &self.source_id,
        );
        super::mysql_session::verify_connection(&mut c, &self.expected_uuid)
            .await
            .map_err(|e| {
                anyhow::Error::new(e.into_source_error(&self.expected_uuid))
            })?;
        // Values are read as stored (TIMESTAMP in UTC, text as the column's
        // bytes), as the binlog carries them.
        for q in [
            "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ",
            SNAPSHOT_SESSION,
            "SET SESSION group_concat_max_len = 16777216",
        ] {
            c.query_drop(q)
                .await
                .with_context(|| format!("set up the chunk reader: {q}"))?;
        }
        Ok(c)
    }

    async fn fingerprint(
        c: &mut CopyConn,
        db: &str,
        table: &str,
    ) -> anyhow::Result<String> {
        let raw: Option<Vec<u8>> = c
            .exec_first(FINGERPRINT_SQL, (db, table))
            .await
            .context("read the table's columns")?;
        String::from_utf8(raw.unwrap_or_default())
            .context("the table's columns are not UTF-8")
    }

    /// Load `item`'s table as it is now, with the columns read live before
    /// it was loaded (`None`: gone).
    async fn load(
        &self,
        c: &mut CopyConn,
        item: &PlanItem,
    ) -> anyhow::Result<Option<(TableRead, String)>> {
        let (db, table) = (&item.qualifier, &item.table);
        let live = Self::fingerprint(c, db, table).await?;
        if live.is_empty() {
            return Ok(None);
        }
        // Preparation registered the table's schema: read it from there,
        // not from the catalog again.
        self.loader
            .warm_from_registry(&[(db.clone(), table.clone())])
            .await
            .map_err(|e| anyhow!("load the schema of {db}.{table}: {e}"))?;
        let mut loaded: Arc<LoadedSchema> = self
            .loader
            .load_schema(db, table)
            .await
            .map_err(|e| anyhow!("load the schema of {db}.{table}: {e}"))?;
        if fingerprint_of(&loaded.schema) != live {
            loaded =
                self.loader.reload_schema(db, table).await.map_err(|e| {
                    anyhow!("load the schema of {db}.{table}: {e}")
                })?;
        }
        let identity: Vec<String> =
            serde_json::from_value(item.identity.clone())
                .context("the plan item's identity columns")?;
        let keys = key_cols(&loaded, &identity, db, table)?;
        let read = TableRead {
            db: db.clone(),
            table: table.clone(),
            fingerprint: fingerprint_of(&loaded.schema),
            shape: RowShape {
                source_id: self.source_id.clone(),
                db: db.clone(),
                table: table.clone(),
                pipeline: self.pipeline.clone(),
                tenant: self.tenant.clone(),
                generation: self.generation,
                lineage: self.lineage.clone(),
                identity,
                version: Some((
                    loaded.fingerprint.to_string(),
                    loaded.sequence,
                )),
                loaded: Some(loaded),
                type_mapping: self.type_mapping,
                connector: "mysql",
            },
            keys,
        };
        Ok(Some((read, live)))
    }

    /// The executed set now.
    async fn executed(&self, c: &mut CopyConn) -> anyhow::Result<GtidSet> {
        let at = super::mysql_binlog_scan::read_server_status(
            c,
            true,
            &self.lineage_hash,
        )
        .await
        .map_err(|e| anyhow!("read the executed GTID set: {e}"))?;
        set_of(&at)
    }

    /// The executed set once `seen` is in it, waiting without a lock for
    /// it to execute (within the capture wait; past it the chunk is read
    /// again).
    async fn executed_after(
        &self,
        c: &mut CopyConn,
        seen: &GtidSet,
    ) -> anyhow::Result<GtidSet> {
        let now = self.executed(c).await?;
        if seen.is_subset(&now) {
            return Ok(now);
        }
        // The set as a literal (its canonical text is hex digits, digits,
        // `:`, `-` and `,` only).
        let sql = format!(
            "SELECT WAIT_FOR_EXECUTED_GTID_SET('{}', {:.3})",
            seen.text(),
            self.capture_wait.as_secs_f64().max(0.1)
        );
        let timed_out: Option<u8> = c
            .query_first(&sql)
            .await
            .context("wait for the stream's transactions to execute")?;
        if timed_out != Some(0) {
            bail!(
                "transactions the stream dispatched were not executed within \
                 {:?}",
                self.capture_wait
            );
        }
        self.executed(c).await
    }

    /// Every transaction a read just made could see (`H`).
    async fn capture_end(&self, c: &mut CopyConn) -> anyhow::Result<GtidSet> {
        let mut trace = super::mysql_binlog_scan::CaptureTrace::default();
        let end = super::mysql_binlog_scan::read_capture_end(
            c,
            &self.lineage_hash,
            self.capture_wait,
            &mut trace,
        )
        .await
        .map_err(|e| anyhow!("read the chunk's capture end: {e}"))?;
        set_of(&end)
    }

    async fn read(
        &self,
        conn: &mut Option<CopyConn>,
        table: &mut Option<TableRead>,
        req: &ChunkRequest,
    ) -> anyhow::Result<ChunkRead> {
        if conn.is_none() {
            *conn = Some(self.connect().await?);
        }
        let c = conn.as_mut().expect("connected");
        let (db, name) = (&req.item.qualifier, &req.item.table);
        for _ in 0..5 {
            let current = table
                .as_ref()
                .is_some_and(|t| t.db == *db && t.table == *name);
            // The columns read just before a load serve as `before`.
            let mut live = None;
            if !current {
                match self.load(c, &req.item).await? {
                    Some((t, l)) => {
                        *table = Some(t);
                        live = Some(l);
                    }
                    // Dropped: nothing more to read.
                    None => return self.gone(c).await,
                }
            }
            let t = table.as_ref().expect("loaded");
            let before = match live {
                Some(l) => l,
                None => Self::fingerprint(c, db, name).await?,
            };
            if before.is_empty() {
                return self.gone(c).await;
            }
            if before != t.fingerprint {
                *table = None;
                continue;
            }
            // Everything the stream dispatched before the window opened is
            // executed (so committed, visible to the snapshot) before `L`
            // is read: the window does not record those changes. The
            // binlog carries a transaction before its engine commit (a
            // semi-synchronous source commits only after a replica's ack).
            let l = self.executed_after(c, &req.seen).await?;
            let (sql, params) =
                chunk_sql(&t.shape, &t.keys, req.after.as_ref(), req.limit)?;
            c.query_drop(
                "START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY",
            )
            .await
            .context("open the chunk's snapshot")?;
            let rows: Vec<mysql_async::Row> = match c.exec(&sql, params).await {
                Ok(rows) => rows,
                Err(e) => {
                    let _ = c.query_drop("ROLLBACK").await;
                    if table_def_changed(&e) {
                        *table = None;
                        continue;
                    }
                    return Err(anyhow::Error::new(e)).with_context(|| {
                        format!("read a chunk of {db}.{name}")
                    });
                }
            };
            c.query_drop("COMMIT")
                .await
                .context("end the chunk's snapshot")?;
            let h = self.capture_end(c).await?;
            let after = Self::fingerprint(c, db, name).await?;
            if after != before {
                *table = None;
                continue;
            }
            let n = rows.len();
            let events = t.shape.rows_to_events(rows)?;
            let keys = row_keys(&events, &t.keys, db, name)?;
            return Ok(ChunkRead {
                end: n < req.limit,
                last: keys.last().cloned(),
                rows: events,
                keys,
                view: l,
                h,
            });
        }
        bail!("the columns of {db}.{name} keep changing while it is read")
    }

    /// A dropped table: an empty last chunk, at the current position.
    async fn gone(&self, c: &mut CopyConn) -> anyhow::Result<ChunkRead> {
        let l = self.executed(c).await?;
        let h = self.capture_end(c).await?;
        Ok(ChunkRead {
            rows: Vec::new(),
            keys: Vec::new(),
            view: l,
            h,
            last: None,
            end: true,
        })
    }
}

/// Where a table job continues, from its sinks' stored positions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum JobResume {
    /// Every sink holds the job's done mark: its rows are all out.
    Copied,
    /// Copy at `cursor` (the lowest sink's), numbering chunks above `seq`
    /// (every sink's highest), emitting none before the stream holds `hold`
    /// (every sink's executed set).
    At {
        cursor: ChunkCursor,
        seq: u64,
        hold: GtidSet,
    },
}

/// [`JobResume`] of job `id` from each sink's stored checkpoint (`None`: a
/// sink without one).
pub(crate) fn job_resume(
    id: u64,
    stored: &[Option<Vec<u8>>],
) -> anyhow::Result<JobResume> {
    let mut seq = 0;
    let mut hold = GtidSet::new();
    let mut low: Option<&[u8]> = None;
    for raw in stored.iter().flatten() {
        let cp: MySqlCheckpoint =
            serde_json::from_slice(raw).context("a sink's stored position")?;
        hold.union(&set_of(&cp)?);
        if let Some(m) = super::job_mark(raw)
            .context("a sink's job mark")?
            .filter(|m| m.id == id)
        {
            seq = seq.max(m.seq);
        }
        match low {
            None => low = Some(raw),
            Some(l) => match super::compare_mysql_checkpoints(raw, l) {
                deltaforge_core::CheckpointOrder::Before => low = Some(raw),
                deltaforge_core::CheckpointOrder::Incomparable => bail!(
                    "the sinks' stored positions are not ordered: the job \
                     cannot resume"
                ),
                _ => {}
            },
        }
    }
    let mine = match low {
        Some(l) => super::job_mark(l)?.filter(|m| m.id == id),
        None => None,
    };
    Ok(match mine {
        Some(m) if m.done => JobResume::Copied,
        Some(m) => JobResume::At {
            cursor: m.cursor,
            seq,
            hold,
        },
        // The lowest sink is before the job: its copy starts over.
        None => JobResume::At {
            cursor: ChunkCursor::default(),
            seq,
            hold,
        },
    })
}

fn set_of(cp: &MySqlCheckpoint) -> anyhow::Result<GtidSet> {
    let text = cp
        .gtid_set
        .as_deref()
        .ok_or_else(|| anyhow!("the server reports no GTID set"))?;
    GtidSet::parse(text).ok_or_else(|| anyhow!("unparseable GTID set"))
}

// ============================================================================
// The engine
// ============================================================================

/// MySQL as an online snapshot engine: transactions by GTID, a chunk's view
/// the executed set read before it (`L`), positions executed sets.
pub(crate) struct My;

/// A generation's anchor: where its stream started.
#[derive(Clone)]
pub(crate) struct MyOnlineAnchor {
    cp: MySqlCheckpoint,
    /// The anchor's GTID set, as canonical text.
    set: String,
}

impl MyOnlineAnchor {
    pub(crate) fn new(cp: MySqlCheckpoint) -> anyhow::Result<Self> {
        let set = cp
            .gtid_set
            .as_deref()
            .and_then(GtidSet::parse)
            .ok_or_else(|| anyhow!("an online anchor needs its GTID set"))?
            .text();
        Ok(Self { cp, set })
    }
}

impl Engine for My {
    const SOURCE: &'static str = "mysql";
    type Tx = String;
    type View = GtidSet;
    type Pos = GtidSet;
    type Anchor = MyOnlineAnchor;
    type Reader = Reader;
    type Seen = GtidSet;

    fn visible(view: &GtidSet, tx: &String) -> bool {
        view.contains(tx)
    }

    fn passed(pos: &GtidSet, bound: &GtidSet) -> bool {
        bound.is_subset(pos)
    }

    fn spawn_reader(
        reader: Reader,
        requests: mpsc::Receiver<ChunkRequest>,
        results: mpsc::Sender<ChunkResult>,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(reader.run(requests, results))
    }

    fn members(
        mark: Mark<'_, Self>,
        seq: u64,
        cursor: ChunkCursor,
        done: bool,
    ) -> Arc<str> {
        match mark {
            Mark::Generation {
                chain,
                generation,
                anchor,
            } => Arc::from(
                Progress {
                    format: PROGRESS_FORMAT,
                    snapshot_chain: chain.to_string(),
                    generation,
                    anchor: anchor.cp.clone(),
                    seq,
                    cursor,
                }
                .members(),
            ),
            Mark::Job { id, cancelled } => Arc::from(format!(
                ",\"snapshot_job\":{}",
                serde_json::to_string(&crate::snapshot_jobs::JobMark {
                    id,
                    seq,
                    done,
                    cancelled: done && cancelled,
                    cursor,
                })
                .expect("a job mark serializes")
            )),
        }
    }

    fn watermark(
        lineage: &PersistedLineage,
        mark: Mark<'_, Self>,
        pos: &GtidSet,
        seq: u64,
        completed: bool,
    ) -> Option<Arc<[u8]>> {
        let pos = match mark {
            Mark::Generation {
                chain,
                generation,
                anchor,
            } => WmPos::MysqlSnapshotProgress {
                snapshot_chain: chain.to_string(),
                generation,
                anchor: anchor.set.clone(),
                gtid_set: pos.text(),
                seq,
                completed,
            },
            Mark::Job { id, .. } => WmPos::MysqlJob {
                gtid_set: pos.text(),
                job: id,
                seq,
                done: completed,
            },
        };
        Some(Arc::from(
            DurableWatermark::new(lineage.clone(), pos).to_bytes(),
        ))
    }
}

/// The replication loop as the copy's stream.
struct MyStream<'a>(&'a mut RunCtx);

impl online_snapshot::Stream<My> for MyStream<'_> {
    /// At a boundary: the last transaction's version (a chunk row at it
    /// holds a state no older than that transaction's); the current time
    /// when the stream has given none yet.
    fn commit_version(&mut self, _pos: &GtidSet) -> u64 {
        match self.0.version_clock.last() {
            Some(v) => v,
            None => self.0.version_clock.next(super::anchor_version(None)),
        }
    }

    fn source_id(&self) -> &str {
        &self.0.source_id
    }

    fn pipeline(&self) -> &str {
        &self.0.pipeline
    }

    fn at_tx_boundary(&self) -> bool {
        !self.0.transaction_open()
    }

    fn position(&self) -> GtidSet {
        self.0.last_gtid.clone().unwrap_or_default()
    }

    fn seen(&self) -> GtidSet {
        self.0.executed_through_current().unwrap_or_default()
    }

    fn received(&mut self, _pos: &GtidSet) {
        // The stream's position is what it dispatched: nothing to move.
    }

    fn set_progress(&mut self, members: Option<Arc<str>>) {
        self.0
            .checkpoint_memo
            .set_members(members.unwrap_or_else(|| Arc::from("")));
    }

    fn checkpoint_at(&self, pos: &GtidSet) -> CheckpointMeta {
        super::mysql_helpers::with_members(
            make_checkpoint_meta(
                &self.0.last_file,
                self.0.last_pos,
                &Some(pos.text()),
                checkpoint_lineage(&self.0.registry_scope),
                self.0.version_clock.last(),
            ),
            self.0.checkpoint_memo.members(),
        )
    }

    fn completing(
        &self,
        pos: &GtidSet,
        generation: u64,
        chain: &str,
    ) -> CheckpointMeta {
        let cp = MySqlCheckpoint {
            file: self.0.last_file.clone(),
            pos: self.0.last_pos,
            gtid_set: Some(pos.text()),
            lineage: checkpoint_lineage(&self.0.registry_scope),
            snapshot_completed: Some(generation),
            snapshot_chain: Some(chain.to_string()),
            commit_version: self.0.version_clock.last(),
        };
        CheckpointMeta::from_vec(
            deltaforge_core::json_out::to_vec(&cp)
                .expect("a checkpoint always serializes"),
        )
    }

    fn send(
        &mut self,
        item: SourceItem,
    ) -> impl std::future::Future<Output = Result<(), ()>> + Send {
        let ctx = &mut *self.0;
        async move {
            if super::mysql_event::emit(&ctx.tx, &mut ctx.outbox, item).await {
                Ok(())
            } else {
                Err(())
            }
        }
    }
}

// ============================================================================
// The stream's records
// ============================================================================

/// The key of one row image (`None`: a key column missing from the image or
/// not decodable).
fn image_key(
    decoder: &TableDecoder,
    ordinals: &[usize],
    included: &[bool],
    values: &[ColumnValue],
) -> Option<Key> {
    ordinals
        .iter()
        .map(|&i| {
            if !*included.get(i)? {
                return None;
            }
            let at = included[..i].iter().filter(|b| **b).count();
            let v = decoder
                .columns
                .get(i)?
                .decode(Raw::from_binlog(values.get(at)?))
                .ok()?;
            key_text(&v).ok()
        })
        .collect()
}

/// A rows event the stream dispatched: record its keys (before and after
/// images) in the open window of its table.
pub(crate) fn note_rows(
    ctx: &mut RunCtx,
    db: &str,
    table: &str,
    decoder: &TableDecoder,
    images: &Images,
) {
    let tx = ctx.current_gtid.clone();
    let Some(d) = ctx.chunked.as_mut() else {
        return;
    };
    if let Some(window) = d.window_on(db, table) {
        note_images(window, tx, decoder, images);
    }
}

/// Record the keys of a rows event's images (before and after) in the
/// window of its table, as changed by transaction `tx`.
pub(crate) fn note_images<E: Engine>(
    window: &mut online_snapshot::Window<E>,
    tx: Option<E::Tx>,
    decoder: &TableDecoder,
    images: &Images,
) {
    match image_keys(decoder, window.key_cols(), images) {
        Some(keys) => {
            for key in keys {
                window.note(tx.clone(), key);
            }
        }
        None => window.note(tx, None),
    }
}

/// The keys (`key_cols`) of a rows event's images, before and after, in
/// order (`None` in the list: an image without a decodable key; `None`:
/// a key column the table does not have).
pub(crate) fn image_keys(
    decoder: &TableDecoder,
    key_cols: &[String],
    images: &Images,
) -> Option<Vec<Option<Key>>> {
    let ordinals: Vec<usize> = key_cols
        .iter()
        .map(|k| decoder.columns.iter().position(|c| c.name == *k))
        .collect::<Option<_>>()?;
    let key = |included: &[bool], values: &[ColumnValue]| {
        image_key(decoder, &ordinals, included, values)
    };
    Some(match images {
        Images::Insert { included, rows }
        | Images::Delete { included, rows } => {
            rows.iter().map(|r| key(included, r)).collect()
        }
        Images::Update {
            before,
            after,
            rows,
        } => rows
            .iter()
            .flat_map(|(b, a)| [key(before, b), key(after, a)])
            .collect(),
    })
}

/// A statement the stream dispatched that may change tables without row
/// events (DDL, TRUNCATE): every open window it may touch records it.
pub(crate) fn note_statement(ctx: &mut RunCtx, effect: &DdlEffect) {
    let lctn = ctx.lower_case_table_names;
    let tx = ctx.current_gtid.clone();
    let Some(d) = ctx.chunked.as_mut() else {
        return;
    };
    note_statement_in(d.windows(), effect, lctn, tx, &ctx.source_id);
}

/// A statement of transaction `tx` that may change tables without row
/// events: every window it may touch records it.
pub(crate) fn note_statement_in<'a, E: Engine>(
    windows: impl Iterator<Item = &'a mut online_snapshot::Window<E>>,
    effect: &DdlEffect,
    lctn: u8,
    tx: Option<E::Tx>,
    source_id: &str,
) {
    for w in windows {
        let hit = match effect {
            DdlEffect::None => false,
            DdlEffect::Tables(ts) | DdlEffect::SameShape(ts) => {
                ts.iter().any(|t| {
                    same_name(&t.db, w.schema(), lctn)
                        && same_name(&t.table, w.table(), lctn)
                })
            }
            DdlEffect::Barrier(BarrierScopeOf::Database(db)) => {
                same_name(db, w.schema(), lctn)
            }
            DdlEffect::Barrier(BarrierScopeOf::Lineage) => true,
        };
        if hit {
            debug!(
                source_id = %source_id,
                table = %format!("{}.{}", w.schema(), w.table()),
                "a statement in the chunk's window"
            );
            w.note(tx.clone(), None);
        }
    }
}

/// The next reader result, if a copy runs (never otherwise).
pub(crate) async fn recv(
    rx: &mut Option<mpsc::Receiver<ChunkResult>>,
) -> Option<ChunkResult> {
    online_snapshot::recv(rx).await
}

/// A reader result, then a step.
pub(crate) async fn on_result(
    ctx: &mut RunCtx,
    result: ChunkResult,
) -> Result<(), LoopControl> {
    if let Some(d) = ctx.chunked.as_mut() {
        online_snapshot::accept(d, &ctx.source_id, result)
            .map_err(LoopControl::Fail)?;
    }
    step(ctx).await
}

/// Drive the copy ([`online_snapshot::drive`]).
pub(crate) async fn step(ctx: &mut RunCtx) -> Result<(), LoopControl> {
    let Some(mut d) = ctx.chunked.take() else {
        return Ok(());
    };
    let r = online_snapshot::drive(&mut d, &mut MyStream(ctx)).await;
    if !d.is_done() {
        ctx.chunked = Some(d);
    } else {
        ctx.checkpoint_memo.set_members(Arc::from(""));
    }
    r.map_err(LoopControl::Fail)
}

#[cfg(test)]
mod tests {
    use super::*;
    use deltaforge_core::canonical::{
        CivilDate, IntWidth, Precision, TimeValue,
    };

    fn db(v: DbValue) -> CanonicalValue {
        CanonicalValue::Db(v)
    }

    fn col(kind: ColumnKind) -> KeyCol {
        KeyCol {
            name: "k".into(),
            kind,
            precision: Some(10),
            scale: Some(2),
        }
    }

    fn job_at(through: u64, mark: Option<(u64, u64, bool, &str)>) -> Vec<u8> {
        let mut v = serde_json::json!({
            "file": "bin.000001",
            "pos": 4,
            "gtid_set": format!("3e11fa47-71ca-11e1-9e33-c80aa9429562:1-{through}"),
            "gtid_format": super::super::GTID_FORMAT,
        });
        if let Some((id, seq, done, issued)) = mark {
            v["snapshot_job"] = serde_json::json!({
                "id": id, "seq": seq, "done": done,
                "cursor": {"issued": issued, "lanes": []}
            });
        }
        serde_json::to_vec(&v).unwrap()
    }

    /// A job resumes at its lowest sink's cursor, numbering chunks above
    /// every sink's and holding until the stream has every sink's set.
    #[test]
    fn a_job_resumes_at_its_lowest_sink_numbering_above_every_sink() {
        let low = job_at(10, Some((3, 4, false, "a")));
        let high = job_at(20, Some((3, 9, false, "b")));
        match job_resume(3, &[Some(high.clone()), Some(low), None]).unwrap() {
            JobResume::At { cursor, seq, hold } => {
                assert_eq!(cursor.issued.as_deref(), Some("a"));
                assert_eq!(seq, 9);
                assert_eq!(
                    hold.text(),
                    "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-20"
                );
            }
            other => panic!("{other:?}"),
        }
        // A sink before the job: the copy starts over, numbered above.
        match job_resume(3, &[Some(high.clone()), Some(job_at(5, None))])
            .unwrap()
        {
            JobResume::At { cursor, seq, .. } => {
                assert_eq!(cursor, ChunkCursor::default());
                assert_eq!(seq, 9);
            }
            other => panic!("{other:?}"),
        }
        // Another job's marks do not count.
        match job_resume(4, &[Some(high)]).unwrap() {
            JobResume::At { cursor, seq, .. } => {
                assert_eq!(cursor, ChunkCursor::default());
                assert_eq!(seq, 0);
            }
            other => panic!("{other:?}"),
        }
        let done = job_at(30, Some((3, 9, true, "b")));
        assert_eq!(job_resume(3, &[Some(done)]).unwrap(), JobResume::Copied);
    }

    #[test]
    fn float_keys_are_their_exact_values() {
        let t = |v| key_text(&db(v)).unwrap().unwrap();
        assert_eq!(t(DbValue::Float64(-0.0)), t(DbValue::Float64(0.0)));
        let x = 0.1f64.next_up();
        assert_ne!(t(DbValue::Float64(x)), t(DbValue::Float64(0.1)));
        let (_, v) =
            bind(&col(ColumnKind::Double), &t(DbValue::Float64(x))).unwrap();
        assert_eq!(v, Value::Double(x));
        let f = 0.1f32;
        let (_, v) =
            bind(&col(ColumnKind::Float), &t(DbValue::Float32(f))).unwrap();
        assert_eq!(v, Value::Float(f));
    }

    #[test]
    fn keys_bind_back_to_their_values() {
        let t = |v| key_text(&db(v)).unwrap().unwrap();
        let date = CivilDate::new(2024, 2, 29).unwrap();
        let p = Precision::fixed(6).unwrap();
        let cases = [
            (
                ColumnKind::Int {
                    width: IntWidth::W64,
                    unsigned: false,
                },
                t(DbValue::int(-7, IntWidth::W64).unwrap()),
                Value::Int(-7),
            ),
            (
                ColumnKind::DateTime { precision: p },
                t(DbValue::DateTime(
                    DateTimeValue::civil(date, 3_723_000_004, p).unwrap(),
                )),
                Value::Date(2024, 2, 29, 1, 2, 3, 4),
            ),
            (
                ColumnKind::Timestamp { precision: p },
                t(DbValue::Timestamp(
                    TimestampValue::instant(86_400_000_001, p).unwrap(),
                )),
                Value::Date(1970, 1, 2, 0, 0, 0, 1),
            ),
            (
                ColumnKind::Time { precision: p },
                t(DbValue::Time(
                    TimeValue::mysql(-(26 * 3_600_000_000 + 5), p).unwrap(),
                )),
                Value::Time(true, 1, 2, 0, 0, 5),
            ),
            (
                ColumnKind::Binary { fixed: None },
                t(DbValue::Binary(vec![0, 255])),
                Value::Bytes(vec![0, 255]),
            ),
        ];
        for (kind, text, want) in cases {
            let (expr, v) = bind(&col(kind), &text).unwrap();
            assert_eq!((expr.as_str(), v), ("?", want), "{text}");
        }
        let (expr, v) = bind(&col(ColumnKind::Decimal), "-12.50").unwrap();
        assert_eq!(expr, "CAST(? AS DECIMAL(10,2))");
        assert_eq!(v, Value::Bytes(b"-12.50".to_vec()));
    }

    #[test]
    fn a_composite_cursor_expands_to_key_ranges() {
        let int = ColumnKind::Int {
            width: IntWidth::W32,
            unsigned: false,
        };
        let cols = [
            KeyCol {
                name: "a".into(),
                ..col(int.clone())
            },
            KeyCol {
                name: "b".into(),
                ..col(int)
            },
        ];
        let (sql, params) =
            keyset(&cols, &vec![Some("1".to_string()), Some("2".to_string())])
                .unwrap();
        assert_eq!(sql, "(`a` > ?) OR (`a` = ? AND `b` > ?)");
        assert_eq!(params, [Value::Int(1), Value::Int(1), Value::Int(2)]);
        assert!(keyset(&cols, &vec![None, Some("2".into())]).is_err());
    }

    #[test]
    fn a_binlog_image_key_skips_absent_columns() {
        use super::super::MySqlColumn;
        let column = |name: &str, ordinal| MySqlColumn {
            name: name.into(),
            column_type: "int".into(),
            data_type: "int".into(),
            nullable: false,
            ordinal_position: ordinal,
            default_value: None,
            extra: None,
            comment: None,
            char_max_length: None,
            numeric_precision: None,
            numeric_scale: None,
            char_octet_length: None,
            collation_id: None,
            datetime_precision: None,
            primary_key_prefix: None,
            charset_name: None,
            json_check: false,
        };
        let decoder =
            TableDecoder::new(&super::super::MySqlTableSchema::new(vec![
                column("a", 1),
                column("b", 2),
                column("k", 3),
            ]));
        let full = [true, true, true];
        let values = [
            ColumnValue::Long(1),
            ColumnValue::Long(2),
            ColumnValue::Long(3),
        ];
        assert_eq!(
            image_key(&decoder, &[2, 0], &full, &values),
            Some(vec![Some("3".into()), Some("1".into())])
        );
        // A minimal image without the key: no key.
        let partial = [true, true, false];
        assert_eq!(image_key(&decoder, &[2], &partial, &values[..2]), None);
    }
}
