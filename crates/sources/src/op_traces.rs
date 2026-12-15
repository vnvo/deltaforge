//! The long operations a source records for trace export
//! ([`deltaforge_core::op_trace`]): their names and common attributes.

use std::time::SystemTime;

use deltaforge_core::op_trace::{self, LongOp};

/// Snapshot strategies, as the `deltaforge.snapshot.strategy` attribute.
pub(crate) const POINT_IN_TIME: &str = "point_in_time";
pub(crate) const ONLINE: &str = "online";

/// Start recording the snapshot of `table` (`schema.table`).
pub(crate) fn snapshot_table(
    pipeline: &str,
    source: &'static str,
    table: &str,
    strategy: &'static str,
) -> LongOp {
    let op = LongOp::start(op_trace::SNAPSHOT_TABLE);
    if op.is_on() {
        op.attr("deltaforge.pipeline", pipeline);
        op.attr("deltaforge.source", source);
        op.attr("deltaforge.table", table);
        op.attr("deltaforge.snapshot.strategy", strategy);
    }
    op
}

/// Record one chunk of `rows` rows of a snapshot table, read from
/// `started` (from [`LongOp::now`]) and published now.
pub(crate) fn chunk(op: &LongOp, started: Option<SystemTime>, rows: usize) {
    op.child(op_trace::SNAPSHOT_CHUNK, started, || {
        vec![("deltaforge.rows", rows.into())]
    });
}

/// Start recording a schema load from the source catalog (`tables` read
/// together).
pub(crate) fn schema_load(
    pipeline: &str,
    source: &'static str,
    tables: usize,
) -> LongOp {
    let op = LongOp::start(op_trace::SCHEMA_LOAD);
    if op.is_on() {
        op.attr("deltaforge.pipeline", pipeline);
        op.attr("deltaforge.source", source);
        op.attr("deltaforge.tables", tables);
    }
    op
}

/// Start recording a catalog activation window.
pub(crate) fn activation(pipeline: &str, source: &'static str) -> LongOp {
    let op = LongOp::start(op_trace::CATALOG_ACTIVATION);
    if op.is_on() {
        op.attr("deltaforge.pipeline", pipeline);
        op.attr("deltaforge.source", source);
    }
    op
}
