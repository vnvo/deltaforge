//! The `transaction` processor: one grouped event per source transaction.
//!
//! With `batch.respect_source_tx` (required, checked at start) a batch holds
//! whole source transactions. For each transaction with rows of the
//! configured tables, one grouped event follows the transaction's last
//! event: its rows grouped by table, in source order, each image as the
//! path view of its row (the values a row event carries). The grouped event
//! is the transaction's last event (`tx_end`); its id is derived from the
//! transaction's first grouped row, so a transaction read again after a
//! restart gives the same event and id, whatever batch it lands in.
//!
//! A transaction whose grouped rows pass `max_rows` or `max_bytes` gets no
//! grouped event: its rows pass on (also with `keep_rows: false`) and a
//! small marker event (`oversized: true`, row counts per table) takes the
//! grouped event's place. The document is built row by row and stops at the
//! bound.
//!
//! Snapshot rows (no transaction) are never grouped.

use std::sync::Mutex;
use std::time::{Duration, Instant};

use anyhow::{Result, bail};
use async_trait::async_trait;
use common::AllowList;
use deltaforge_config::TransactionProcessorCfg;
use deltaforge_core::canonical::Document;
use deltaforge_core::canonical::view::{exact_row_view, exact_value_view};
use deltaforge_core::{
    BatchContext, CanonicalRow, CanonicalValue, Event, EventId, EventRouting,
    Op, Processor,
};
use metrics::counter;
use serde_json::{Map, Value, json};
use tracing::warn;

/// Bump when a code change alters this processor's output for identical
/// config.
const TRANSACTION_IMPL_VERSION: u32 = 1;
/// The shortest interval between two oversized warnings.
const WARN_EVERY: Duration = Duration::from_secs(60);

pub struct TransactionProcessor {
    id: String,
    pipeline: String,
    cfg: TransactionProcessorCfg,
    tables: AllowList,
    /// `(namespace, table, column)` of the key.
    key: Option<(String, String, String)>,
    digest: String,
    last_warning: Mutex<Option<Instant>>,
}

impl TransactionProcessor {
    pub fn new(cfg: TransactionProcessorCfg, pipeline: String) -> Result<Self> {
        if cfg.tables.is_empty() {
            bail!("transaction processor {}: `tables` is empty", cfg.id);
        }
        if cfg.max_rows == 0 || cfg.max_bytes == 0 {
            bail!(
                "transaction processor {}: `max_rows` and `max_bytes` must be \
                 above 0",
                cfg.id
            );
        }
        let tables = AllowList::new(&cfg.tables);
        let key = match &cfg.key {
            None => None,
            Some(k) => {
                let mut parts = k.splitn(3, '.');
                let (Some(ns), Some(table), Some(column)) =
                    (parts.next(), parts.next(), parts.next())
                else {
                    bail!(
                        "transaction processor {}: `key` {k:?} is not \
                         <namespace>.<table>.<column>",
                        cfg.id
                    );
                };
                if !tables.matches(ns, table) {
                    bail!(
                        "transaction processor {}: `key` table {ns}.{table} \
                         is not in `tables`",
                        cfg.id
                    );
                }
                Some((ns.to_string(), table.to_string(), column.to_string()))
            }
        };
        let digest = crate::digest::builtin_digest(
            "transaction",
            TRANSACTION_IMPL_VERSION,
            &cfg,
        );
        Ok(Self {
            id: cfg.id.clone(),
            pipeline,
            cfg,
            tables,
            key,
            digest,
            last_warning: Mutex::new(None),
        })
    }
}

#[async_trait]
impl Processor for TransactionProcessor {
    fn id(&self) -> &str {
        &self.id
    }

    fn identity_digest(&self) -> &str {
        &self.digest
    }

    async fn process(
        &self,
        events: Vec<Event>,
        _ctx: &BatchContext,
    ) -> Result<Vec<Event>> {
        let mut out = Vec::with_capacity(events.len() + 1);
        let mut events = events.into_iter().peekable();
        while let Some(first) = events.next() {
            let Some(id) = first.transaction.as_ref().map(|t| t.id.clone())
            else {
                // A snapshot row (or any event outside a transaction).
                out.push(first);
                continue;
            };
            // The transaction's events are contiguous in the batch.
            let mut group = vec![first];
            while let Some(next) = events
                .next_if(|e| e.transaction.as_ref().is_some_and(|t| t.id == id))
            {
                group.push(next);
            }
            self.transaction(&id, group, &mut out)?;
        }
        Ok(out)
    }
}

/// A grouped event under construction, or the counts once a bound passed.
struct Grouping {
    /// `namespace.table` -> row entries, in first-appearance order.
    tables: Map<String, Value>,
    /// `namespace.table` -> grouped row count (always kept, for the marker).
    counts: Map<String, Value>,
    rows: usize,
    bytes: usize,
    oversized: bool,
    key: Option<String>,
}

/// The row entry of an event: its op and both images as exact views (a
/// JSON number a document would round, or JSON the parser cannot load, is
/// an error); the columns the source did not send are listed, never
/// rendered.
fn row_entry(e: &Event) -> Result<Value, String> {
    let op = match e.op {
        Op::Create => "c",
        Op::Update => "u",
        Op::Delete => "d",
        Op::Read => "r",
        Op::Truncate => "t",
    };
    let image = |r: &Option<CanonicalRow>| -> Result<Value, String> {
        Ok(match r {
            Some(row) => Value::Object(exact_row_view(row, e.type_mapping)?),
            None => Value::Null,
        })
    };
    let mut m = Map::new();
    m.insert("op".into(), json!(op));
    m.insert("before".into(), image(&e.before)?);
    m.insert("after".into(), image(&e.after)?);
    let unchanged: Vec<&str> = e
        .after
        .iter()
        .flat_map(|r| r.iter())
        .filter(|(_, v)| matches!(v, CanonicalValue::Unchanged))
        .map(|(n, _)| n)
        .collect();
    if !unchanged.is_empty() {
        m.insert("unchanged_columns".into(), json!(unchanged));
    }
    Ok(Value::Object(m))
}

/// The key column's value of `e`: from the after image (its column, else
/// its extension of that name, as a script processor adds one), else (a
/// column the after image does not carry or left unchanged, as under a
/// MySQL MINIMAL row image) from the before image the same way.
fn key_value(e: &Event, column: &str) -> Result<Option<Value>, String> {
    for image in [e.after.as_ref(), e.before.as_ref()].into_iter().flatten() {
        if let Some(v) = image.get(column)
            && let Some(v) = exact_value_view(v, e.type_mapping)?
        {
            return Ok(Some(v));
        }
        if let Some(d) = image.extensions().get(column) {
            return Ok(Some(d.value().clone()));
        }
    }
    Ok(None)
}

/// A scalar as a key string; NULL, objects and arrays give none.
fn key_text(v: &Value) -> Option<String> {
    match v {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

impl TransactionProcessor {
    /// Whether `e` is a row change of a grouped table.
    fn grouped(&self, e: &Event) -> bool {
        matches!(e.op, Op::Create | Op::Update | Op::Delete)
            && (e.before.is_some() || e.after.is_some())
            && self.tables.matches(e.source.namespace(), &e.source.table)
    }

    fn group(&self, group: &[Event]) -> Result<Grouping, String> {
        let mut g = Grouping {
            tables: Map::new(),
            counts: Map::new(),
            rows: 0,
            bytes: 0,
            oversized: false,
            key: None,
        };
        let mut key_seen = false;
        for e in group.iter().filter(|e| self.grouped(e)) {
            let table = e.source.full_table_name();
            g.rows += 1;
            let n = g.counts.get(&table).and_then(Value::as_u64).unwrap_or(0);
            g.counts.insert(table.clone(), json!(n + 1));
            if let Some((ns, t, column)) = &self.key
                && !key_seen
                && e.source.namespace() == ns
                && &e.source.table == t
            {
                key_seen = true;
                g.key = key_value(e, column)?.as_ref().and_then(key_text);
            }
            if g.oversized {
                continue;
            }
            let entry = row_entry(e)?;
            g.bytes += serde_json::to_vec(&entry).map(|v| v.len()).unwrap_or(0);
            if g.rows > self.cfg.max_rows || g.bytes > self.cfg.max_bytes {
                // Stop building: the marker needs only the counts.
                g.oversized = true;
                g.tables = Map::new();
                continue;
            }
            match g.tables.get_mut(&table) {
                Some(Value::Array(rows)) => rows.push(entry),
                _ => {
                    g.tables.insert(table, Value::Array(vec![entry]));
                }
            }
        }
        Ok(g)
    }

    /// One transaction's events into `out`, with its grouped event (or
    /// marker) last.
    fn transaction(
        &self,
        id: &str,
        group: Vec<Event>,
        out: &mut Vec<Event>,
    ) -> Result<()> {
        let Some(first) = group.iter().position(|e| self.grouped(e)) else {
            out.extend(group);
            return Ok(());
        };
        if group[first].transaction.as_ref().is_some_and(|t| t.split) {
            // A piece of a transaction above the pipeline's transaction cap
            // (`oversized_tx: split`): the other pieces are in other
            // batches, so nothing is grouped. Its rows pass on, marked.
            self.warn_split(id);
            counter!("deltaforge_transaction_groups_oversized_total",
                "pipeline" => self.pipeline.clone(), "processor" => self.id.clone())
            .increment(1);
            out.extend(group);
            return Ok(());
        }
        let g = self.group(&group).map_err(|why| {
            anyhow::anyhow!(
                "transaction processor {}: transaction {id}: {why}",
                self.id
            )
        })?;
        let parent = group[first].clone();
        let last = group.last().expect("a group has an event");
        let (ts_ms, received_at_ms, tx_end) = (
            last.ts_ms,
            last.received_at_ms,
            group.iter().any(|e| e.tx_end),
        );
        let keep = self.cfg.keep_rows || g.oversized;
        for mut e in group {
            if keep || !self.grouped(&e) {
                // The grouped event ends the transaction.
                e.tx_end = false;
                out.push(e);
            }
        }
        let transaction = json!({"id": id, "rows": g.rows});
        let columns = if g.oversized {
            self.warn_oversized(id, g.rows, g.bytes);
            counter!("deltaforge_transaction_groups_oversized_total",
                "pipeline" => self.pipeline.clone(), "processor" => self.id.clone())
            .increment(1);
            vec![
                ("transaction", transaction),
                ("oversized", json!(true)),
                ("tables", Value::Object(g.counts)),
            ]
        } else {
            counter!("deltaforge_transaction_groups_total",
                "pipeline" => self.pipeline.clone(), "processor" => self.id.clone())
            .increment(1);
            vec![
                ("transaction", transaction),
                ("tables", Value::Object(g.tables)),
            ]
        };
        let row = CanonicalRow::new(
            columns
                .into_iter()
                .map(|(k, v)| {
                    (k.to_string(), CanonicalValue::Document(Document::new(v)))
                })
                .collect(),
        )
        .expect("distinct column names");
        let routing = EventRouting {
            topic: self.cfg.topic.clone(),
            key: g.key,
            ..Default::default()
        };
        out.push(Event {
            before: None,
            after: Some(row),
            op: Op::Create,
            ts_ms,
            event_id: parent
                .event_id
                .map(|p| EventId::synthetic(&p, &self.digest, 0)),
            // A document, not a row of the parent's table.
            schema_version: None,
            schema_sequence: None,
            ddl: None,
            tags: None,
            synthetic: Some(self.id.clone()),
            routing: Some(routing),
            tx_end,
            boundary: None,
            size_bytes: g.bytes,
            received_at_ms,
            ..parent
        });
        Ok(())
    }

    fn warn_oversized(&self, id: &str, rows: usize, bytes: usize) {
        let mut last = self.last_warning.lock().expect("not poisoned");
        if last.is_none_or(|w| w.elapsed() >= WARN_EVERY) {
            *last = Some(Instant::now());
            warn!(
                pipeline = %self.pipeline,
                processor = %self.id,
                transaction = %id,
                rows,
                bytes_at_stop = bytes,
                max_rows = self.cfg.max_rows,
                max_bytes = self.cfg.max_bytes,
                "a transaction's grouped rows pass the bound: its rows pass \
                 on as row events with an oversized marker instead of a \
                 grouped event"
            );
        }
    }

    fn warn_split(&self, id: &str) {
        let mut last = self.last_warning.lock().expect("not poisoned");
        if last.is_none_or(|w| w.elapsed() >= WARN_EVERY) {
            *last = Some(Instant::now());
            warn!(
                pipeline = %self.pipeline,
                processor = %self.id,
                transaction = %id,
                "a transaction above the pipeline's transaction cap is \
                 delivered in pieces (oversized_tx: split): its rows pass on \
                 as row events, with no grouped event"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use deltaforge_core::canonical::fixture;
    use deltaforge_core::{SourceInfo, Transaction, TypeMapping};

    fn cfg() -> TransactionProcessorCfg {
        TransactionProcessorCfg {
            id: "tx".into(),
            tables: vec!["shop.orders".into(), "shop.items".into()],
            keep_rows: true,
            topic: Some("orders.placed".into()),
            key: Some("shop.orders.id".into()),
            max_rows: 10_000,
            max_bytes: 1024 * 1024,
        }
    }

    fn proc(cfg: TransactionProcessorCfg) -> TransactionProcessor {
        TransactionProcessor::new(cfg, "p".into()).unwrap()
    }

    /// A row event of `table` at source position `pos` in transaction `tx`
    /// (`None`: a snapshot row).
    fn ev(
        tx: Option<&str>,
        pos: u64,
        table: &str,
        op: Op,
        after: Value,
    ) -> Event {
        let mut e = Event::new_row(
            EventId::mysql_row_server(1, "f", pos, 0),
            SourceInfo {
                version: "t".into(),
                connector: "mysql".into(),
                name: "p".into(),
                ts_ms: pos as i64,
                db: "shop".into(),
                schema: None,
                table: table.into(),
                snapshot: None,
                position: Default::default(),
            },
            op,
            (op != Op::Create && op != Op::Read)
                .then(|| fixture::row(json!({"id": 0}))),
            (op != Op::Delete).then(|| fixture::row(after)),
            TypeMapping::V2,
            pos as i64,
            10,
        );
        e.transaction = tx.map(|id| Transaction {
            id: id.into(),
            total_order: None,
            data_collection_order: None,
            split: false,
        });
        e.tx_end = false;
        e
    }

    /// Transaction `tx`'s events, the last one marked `tx_end`.
    fn tx(id: &str, mut evs: Vec<Event>) -> Vec<Event> {
        if let Some(l) = evs.last_mut() {
            l.tx_end = true;
        }
        for e in &mut evs {
            e.transaction = Some(Transaction {
                id: id.into(),
                total_order: None,
                data_collection_order: None,
                split: false,
            });
        }
        evs
    }

    async fn run(p: &TransactionProcessor, events: Vec<Event>) -> Vec<Event> {
        let ctx = BatchContext::from_batch(&events);
        p.process(events, &ctx).await.unwrap()
    }

    fn after(e: &Event, col: &str) -> Value {
        match e.after.as_ref().and_then(|r| r.get(col)) {
            Some(CanonicalValue::Document(d)) => d.value().clone(),
            other => panic!("{col}: {other:?}"),
        }
    }

    fn order_tx(id: &str, base: u64) -> Vec<Event> {
        tx(
            id,
            vec![
                ev(
                    None,
                    base,
                    "orders",
                    Op::Create,
                    json!({"id": 7, "total": 30}),
                ),
                ev(
                    None,
                    base + 1,
                    "items",
                    Op::Create,
                    json!({"id": 1, "order_id": 7}),
                ),
                ev(None, base + 2, "audit", Op::Create, json!({"id": 9})),
                ev(
                    None,
                    base + 3,
                    "items",
                    Op::Create,
                    json!({"id": 2, "order_id": 7}),
                ),
            ],
        )
    }

    #[tokio::test]
    async fn each_transaction_gets_one_grouped_event_after_its_last_event() {
        let p = proc(cfg());
        let mut input = order_tx("t1", 10);
        input.extend(order_tx("t2", 20));
        let out = run(&p, input).await;
        // 4 rows + 1 grouped event per transaction.
        assert_eq!(out.len(), 10);
        for (g, rows) in [(4usize, "t1"), (9, "t2")] {
            let grouped = &out[g];
            assert_eq!(grouped.transaction.as_ref().unwrap().id, rows);
            assert!(grouped.tx_end, "the grouped event ends the transaction");
            assert!(!out[g - 1].tx_end, "tx_end moved to the grouped event");
            assert_eq!(
                after(grouped, "transaction"),
                json!({"id": rows, "rows": 3})
            );
            let tables = after(grouped, "tables");
            assert_eq!(
                tables,
                json!({
                    "shop.orders": [
                        {"op": "c", "before": null, "after": {"id": 7, "total": 30}}],
                    "shop.items": [
                        {"op": "c", "before": null, "after": {"id": 1, "order_id": 7}},
                        {"op": "c", "before": null, "after": {"id": 2, "order_id": 7}}],
                })
            );
            let r = grouped.routing.as_ref().unwrap();
            assert_eq!(r.topic.as_deref(), Some("orders.placed"));
            assert_eq!(r.key.as_deref(), Some("7"));
            assert_eq!(grouped.op, Op::Create);
            assert!(grouped.schema_version.is_none());
        }
        // The non-grouped table's row passes on in place.
        assert_eq!(out[2].source.table, "audit");
    }

    #[tokio::test]
    async fn a_split_transaction_piece_passes_on_ungrouped() {
        // keep_rows: false must not drop rows of a piece: nothing groups
        // them, so dropping would lose them.
        let p = proc(TransactionProcessorCfg {
            keep_rows: false,
            ..cfg()
        });
        let piece = |end: bool| {
            let mut evs = order_tx("big", 10);
            for e in &mut evs {
                e.transaction.as_mut().unwrap().split = true;
            }
            evs.last_mut().unwrap().tx_end = end;
            evs
        };
        let mut input = piece(false);
        input.extend(order_tx("t2", 20));
        let out = run(&p, input).await;
        // The piece's 4 rows unchanged, then t2's rows and grouped event.
        assert_eq!(out.len(), 4 + 2, "{out:?}");
        assert!(out[..4].iter().all(|e| e.routing.is_none() && !e.tx_end));
        assert_eq!(out[5].transaction.as_ref().unwrap().id, "t2");
        // The last piece keeps its tx_end on its own last row.
        let out = run(&p, piece(true)).await;
        assert_eq!(out.len(), 4);
        assert!(out[3].tx_end && out[3].synthetic.is_none());
    }

    #[tokio::test]
    async fn keep_rows_false_drops_only_the_grouped_rows() {
        let p = proc(TransactionProcessorCfg {
            keep_rows: false,
            ..cfg()
        });
        let out = run(&p, order_tx("t1", 10)).await;
        let tables: Vec<&str> =
            out.iter().map(|e| e.source.table.as_str()).collect();
        assert_eq!(tables, ["audit", "orders"]);
        assert!(!out[0].tx_end);
        assert!(out[1].tx_end && out[1].routing.is_some());
    }

    #[tokio::test]
    async fn the_grouped_event_does_not_depend_on_the_batch_it_lands_in() {
        let p = proc(cfg());
        let alone = run(&p, order_tx("t2", 20)).await;
        let mut both = order_tx("t1", 10);
        both.extend(order_tx("t2", 20));
        let together = run(&p, both).await;
        let g1 = alone.last().unwrap();
        let g2 = together.last().unwrap();
        assert!(g1.event_id.is_some());
        assert_eq!(g1.event_id, g2.event_id);
        assert_eq!(g1.after, g2.after);
        // Another transaction gets another id.
        assert_ne!(together[4].event_id, g2.event_id);
    }

    #[tokio::test]
    async fn snapshot_rows_and_transactions_without_grouped_rows_pass_unchanged()
     {
        let p = proc(cfg());
        let mut input = vec![ev(None, 1, "orders", Op::Read, json!({"id": 1}))];
        input.extend(tx(
            "t1",
            vec![ev(None, 2, "audit", Op::Create, json!({"id": 2}))],
        ));
        let out = run(&p, input.clone()).await;
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].event_id, input[0].event_id);
        assert!(out[1].tx_end);
    }

    #[tokio::test]
    async fn a_missing_or_null_key_gives_no_key() {
        let p = proc(cfg());
        let no_order = tx(
            "t1",
            vec![ev(None, 1, "items", Op::Create, json!({"id": 1}))],
        );
        let out = run(&p, no_order).await;
        assert!(out.last().unwrap().routing.as_ref().unwrap().key.is_none());
        let null_id = tx(
            "t2",
            vec![ev(None, 2, "orders", Op::Create, json!({"id": null}))],
        );
        let out = run(&p, null_id).await;
        assert!(out.last().unwrap().routing.as_ref().unwrap().key.is_none());
    }

    #[tokio::test]
    async fn an_oversized_transaction_passes_its_rows_and_a_marker() {
        let p = proc(TransactionProcessorCfg {
            keep_rows: false,
            max_rows: 2,
            ..cfg()
        });
        let out = run(&p, order_tx("t1", 10)).await;
        // Every row passes on (keep_rows is overridden), then the marker.
        let tables: Vec<&str> =
            out.iter().map(|e| e.source.table.as_str()).collect();
        assert_eq!(tables, ["orders", "items", "audit", "items", "orders"]);
        let marker = out.last().unwrap();
        assert!(marker.tx_end);
        assert_eq!(after(marker, "oversized"), json!(true));
        assert_eq!(
            after(marker, "tables"),
            json!({"shop.orders": 1, "shop.items": 2})
        );
        assert_eq!(
            after(marker, "transaction"),
            json!({"id": "t1", "rows": 3})
        );
        // The byte bound too.
        let p = proc(TransactionProcessorCfg {
            max_bytes: 40,
            ..cfg()
        });
        let out = run(&p, order_tx("t1", 10)).await;
        assert_eq!(after(out.last().unwrap(), "oversized"), json!(true));
    }

    #[tokio::test]
    async fn updates_and_deletes_carry_their_images() {
        let p = proc(cfg());
        let input = tx(
            "t1",
            vec![
                ev(
                    None,
                    1,
                    "orders",
                    Op::Update,
                    json!({"id": 7, "total": 31}),
                ),
                ev(None, 2, "items", Op::Delete, json!({})),
            ],
        );
        let out = run(&p, input).await;
        assert_eq!(
            after(out.last().unwrap(), "tables"),
            json!({
                "shop.orders": [
                    {"op": "u", "before": {"id": 0}, "after": {"id": 7, "total": 31}}],
                "shop.items": [{"op": "d", "before": {"id": 0}, "after": null}],
            })
        );
    }

    /// Under a MySQL MINIMAL row image the key column is only in the
    /// before image: the grouped event keeps that key.
    #[tokio::test]
    async fn the_key_comes_from_the_before_image_when_after_lacks_it() {
        let p = proc(cfg());
        let mut upd =
            ev(Some("t1"), 1, "orders", Op::Update, json!({"total": 5}));
        upd.before = Some(fixture::row(json!({"id": 42})));
        let out = run(&p, tx("t1", vec![upd])).await;
        let grouped = out.last().unwrap();
        assert_eq!(
            grouped.routing.as_ref().and_then(|r| r.key.as_deref()),
            Some("42")
        );
    }

    /// A key a script processor added as an extension of the after image
    /// is the grouped event's key.
    #[tokio::test]
    async fn the_key_comes_from_an_extension() {
        use deltaforge_core::canonical::Document;
        let p = proc(cfg());
        let mut e =
            ev(Some("t1"), 1, "orders", Op::Create, json!({"total": 5}));
        e.after
            .as_mut()
            .unwrap()
            .set_extension("id", Document::new(json!(77)))
            .unwrap();
        let out = run(&p, tx("t1", vec![e])).await;
        assert_eq!(
            out.last()
                .unwrap()
                .routing
                .as_ref()
                .and_then(|r| r.key.as_deref()),
            Some("77")
        );
    }

    /// A JSON column whose numbers a document would round, or that the
    /// parser cannot load (1e400, 130 nested arrays), fails the batch with
    /// the column named: never rounded, never a panic.
    #[tokio::test]
    async fn an_inexact_or_unloadable_json_column_fails_the_batch() {
        use deltaforge_core::canonical::{CanonicalValue, DbValue, JsonText};
        let p = proc(cfg());
        let deep = format!("{}{}", "[".repeat(130), "]".repeat(130));
        for text in [
            "0.1000000000000000055511151231257827".to_string(),
            "1000000000000000.3".to_string(),
            "1e400".to_string(),
            deep,
        ] {
            let mut e =
                ev(Some("t1"), 1, "orders", Op::Create, json!({"id": 1}));
            e.after.as_mut().unwrap().set(
                "attrs",
                CanonicalValue::Db(DbValue::Json(JsonText::new(text).unwrap())),
            );
            let events = tx("t1", vec![e]);
            let ctx = BatchContext::from_batch(&events);
            let err = p.process(events, &ctx).await.unwrap_err().to_string();
            assert!(err.contains("column attrs"), "{err}");
        }
    }

    #[test]
    fn a_bad_config_is_refused() {
        for bad in [
            TransactionProcessorCfg {
                tables: vec![],
                ..cfg()
            },
            TransactionProcessorCfg {
                key: Some("orders.id".into()),
                ..cfg()
            },
            TransactionProcessorCfg {
                key: Some("shop.audit.id".into()),
                ..cfg()
            },
            TransactionProcessorCfg {
                max_bytes: 0,
                ..cfg()
            },
        ] {
            assert!(
                TransactionProcessor::new(bad.clone(), "p".into()).is_err(),
                "{bad:?}"
            );
        }
    }
}
