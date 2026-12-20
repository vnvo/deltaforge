//! The `transaction` processor: one grouped event per source transaction.

use serde::{Deserialize, Serialize};

/// Default bound of one grouped event's rows.
pub const DEFAULT_TRANSACTION_MAX_ROWS: usize = 10_000;
/// Default bound of one grouped event's rendered rows (1 MiB, the Kafka
/// default message size).
pub const DEFAULT_TRANSACTION_MAX_BYTES: usize = 1024 * 1024;

/// The `transaction` processor's config (see `docs/src/processors.md`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TransactionProcessorCfg {
    /// Processor identifier.
    pub id: String,
    /// The tables whose rows are grouped (`namespace.table` patterns, as
    /// source table selections; at least one).
    pub tables: Vec<String>,
    /// Whether the grouped row events also pass on (default true).
    #[serde(default = "default_keep_rows")]
    pub keep_rows: bool,
    /// The grouped event's topic (`routing.topic`).
    #[serde(default)]
    pub topic: Option<String>,
    /// The grouped event's key: `<namespace>.<table>.<column>`, the column's
    /// value in the transaction's first row of that table. No such row, or
    /// NULL: no key.
    #[serde(default)]
    pub key: Option<String>,
    /// Most rows in one grouped event (default 10,000).
    #[serde(default = "default_max_rows")]
    pub max_rows: usize,
    /// Most rendered bytes of rows in one grouped event (default 1 MiB).
    #[serde(default = "default_max_bytes")]
    pub max_bytes: usize,
}

fn default_keep_rows() -> bool {
    true
}

fn default_max_rows() -> usize {
    DEFAULT_TRANSACTION_MAX_ROWS
}

fn default_max_bytes() -> usize {
    DEFAULT_TRANSACTION_MAX_BYTES
}
