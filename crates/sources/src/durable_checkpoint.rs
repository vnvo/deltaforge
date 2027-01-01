//! Source-aware durable watermarks and their ordering (P0.4).
//!
//! The durable S3 sink stores a watermark per published batch and must order a
//! proposed watermark against HEAD's using **structured source semantics**, never
//! a lexical comparison of bytes. Because a `Before`/`Equal` result lets the sink
//! skip a write, a false ordering would be silent data loss - so anything that
//! cannot be *proven* ordered returns [`CheckpointOrder::Incomparable`] and the
//! caller fails closed.
//!
//! A watermark always carries the source **lineage** alongside the position: a
//! reused `source_id` is not enough, since a rebuilt PostgreSQL cluster can reuse
//! an LSN and a rebuilt MySQL source can reuse binlog coordinates. Different
//! lineage is always `Incomparable`.

use std::collections::BTreeMap;

use deltaforge_core::{CheckpointComparator, CheckpointOrder};
use serde::{Deserialize, Serialize};

use crate::gtid_set::GtidSet;
use crate::snapshot_generation::PersistedLineage;

/// A typed, order-preserving snapshot scan cursor. The kind is carried so two
/// watermarks whose cursor domains differ (a schema/PK-type change) are
/// `Incomparable` rather than silently mis-ordered. Never mix kinds within a
/// table.
///
/// Ordering: the derived `Ord` sorts by variant, then by the inner value. Within
/// one kind that is the correct numeric order (including negative signed PKs);
/// across kinds it is deterministic but meaningless, and callers must treat a
/// kind mismatch as `Incomparable` (see [`vector_order`]) rather than trusting
/// the cross-variant order. `u64`->`i64` casts are never used for ordering.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize,
)]
pub enum SnapshotCursor {
    /// Signed integer PK (e.g. MySQL `BIGINT`, PG `bigint`): ordered as `i64`,
    /// so negative keys sort correctly.
    Signed(i64),
    /// Unsigned integer PK (e.g. MySQL `BIGINT UNSIGNED`) or a row-count cursor.
    Unsigned(u64),
    /// PostgreSQL `ctid` block number: a SCAN frontier only, never row identity.
    CtidBlock(u64),
}

/// The domain of a [`SnapshotCursor`], independent of its value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CursorKind {
    Signed,
    Unsigned,
    CtidBlock,
}

impl CursorKind {
    /// The lowest cursor of this kind - a fresh frontier starts here, and the
    /// first chunk of a table abuts it (everything below the first scanned key is
    /// vacuously durable).
    pub fn min(self) -> SnapshotCursor {
        match self {
            CursorKind::Signed => SnapshotCursor::Signed(i64::MIN),
            CursorKind::Unsigned => SnapshotCursor::Unsigned(0),
            CursorKind::CtidBlock => SnapshotCursor::CtidBlock(0),
        }
    }

    /// The highest cursor of this kind - a fully-scanned (done) table's frontier
    /// when restoring from a table-level source checkpoint that records only
    /// completion, not a per-table cursor.
    pub fn max(self) -> SnapshotCursor {
        match self {
            CursorKind::Signed => SnapshotCursor::Signed(i64::MAX),
            CursorKind::Unsigned => SnapshotCursor::Unsigned(u64::MAX),
            CursorKind::CtidBlock => SnapshotCursor::CtidBlock(u64::MAX),
        }
    }
}

impl SnapshotCursor {
    pub fn kind(&self) -> CursorKind {
        match self {
            SnapshotCursor::Signed(_) => CursorKind::Signed,
            SnapshotCursor::Unsigned(_) => CursorKind::Unsigned,
            SnapshotCursor::CtidBlock(_) => CursorKind::CtidBlock,
        }
    }
}

/// Canonical durable-watermark version. Unknown versions are `Incomparable`.
pub const WATERMARK_VERSION: u16 = 1;

/// The version of the snapshot-chain watermarks ([`WmPos::SnapshotSeq`],
/// [`WmPos::SnapshotGenerationAdopted`]): a release that only knows version 1
/// refuses them (fails closed) instead of misreading them.
pub const WATERMARK_VERSION_SNAPSHOT_CHAIN: u16 = 2;

/// The version of MySQL GTID watermarks ([`WmPos::MysqlGtid`]): exact GTID
/// sets (`crate::mysql::GTID_FORMAT`). An earlier MySQL GTID watermark may
/// claim transactions the server had not executed, so it is refused
/// (`Incomparable`, the sink fails closed) rather than trusted.
pub const WATERMARK_VERSION_MYSQL_GTID: u16 = 3;

/// The version of online-snapshot watermarks ([`WmPos::PgSnapshotProgress`]):
/// a release that does not know them refuses them.
pub const WATERMARK_VERSION_CHUNKED: u16 = 4;

/// The version of table-job watermarks ([`WmPos::PgJob`]): a release that
/// does not know them refuses them.
pub const WATERMARK_VERSION_PG_JOB: u16 = 5;

/// The version of MySQL online-snapshot watermarks
/// ([`WmPos::MysqlSnapshotProgress`]): a release that does not know them
/// refuses them.
pub const WATERMARK_VERSION_MYSQL_CHUNKED: u16 = 6;

/// The version of MySQL table-job watermarks ([`WmPos::MysqlJob`]): a
/// release that does not know them refuses them.
pub const WATERMARK_VERSION_MYSQL_JOB: u16 = 7;

/// The version of MariaDB stream watermarks ([`WmPos::MariadbGtid`]): a
/// release that does not know them refuses them.
pub const WATERMARK_VERSION_MARIADB_GTID: u16 = 8;

/// The version of MariaDB online-snapshot watermarks
/// ([`WmPos::MariadbSnapshotProgress`]).
pub const WATERMARK_VERSION_MARIADB_CHUNKED: u16 = 9;

/// The version of MariaDB table-job watermarks ([`WmPos::MariadbJob`]).
pub const WATERMARK_VERSION_MARIADB_JOB: u16 = 10;

/// The version of MongoDB stream watermarks ([`WmPos::MongodbStream`]): a
/// release that does not know them refuses them.
pub const WATERMARK_VERSION_MONGODB_STREAM: u16 = 11;

/// The version of MongoDB online snapshot watermarks
/// ([`WmPos::MongodbSnapshotProgress`]).
pub const WATERMARK_VERSION_MONGODB_CHUNKED: u16 = 12;

/// The version of MongoDB table-job watermarks ([`WmPos::MongodbJob`]).
pub const WATERMARK_VERSION_MONGODB_JOB: u16 = 13;

/// A durable watermark: source lineage plus a source-specific position.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DurableWatermark {
    pub version: u16,
    pub lineage: PersistedLineage,
    pub pos: WmPos,
}

/// Source-specific position within a lineage.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum WmPos {
    /// PostgreSQL logical replication position. Only commit-boundary positions
    /// are comparable.
    PgLsn {
        lsn: u64,
        commit_boundary: bool,
        tx_id: Option<u32>,
    },
    /// MySQL GTID set (raw string; compared by set inclusion, not lexically).
    MysqlGtid { gtid_set: String },
    /// MySQL non-GTID binlog coordinate. `file_base` is the filename prefix
    /// (e.g. `"mysql-bin"`); it must match for two coordinates to be comparable,
    /// so a differently-named binlog on a reused server id is Incomparable. The
    /// numeric index (never the lexical filename) plus position gives the order.
    MysqlBinlog {
        file_base: String,
        file_index: u64,
        pos: u64,
    },
    /// Snapshot progress: a per-table cursor vector (a partial order), a
    /// generation, and `completed` - the explicit, durable completion marker that
    /// is the ONLY thing permitting a snapshot->CDC transition (see [`order`]).
    Snapshot {
        generation: u64,
        completed: bool,
        table_cursors: BTreeMap<String, SnapshotCursor>,
    },
    /// Snapshot progress of one generation of a snapshot chain: `seq` is the
    /// publish order within the generation. A generation is published by one
    /// process run only (a restart replaces it with the next generation of
    /// the chain), so this run-local order never repeats or resets within a
    /// generation, and generations of one chain order by number. `completed`
    /// marks the terminal barrier.
    SnapshotSeq {
        snapshot_chain: String,
        generation: u64,
        seq: u64,
        completed: bool,
    },
    /// A position of an online PostgreSQL snapshot generation (its chunks
    /// read while the stream runs): the stream position `lsn` (a commit or
    /// keepalive boundary) and `seq`, the order of the chunks emitted at one
    /// stream position. `anchor` is the generation's stream start;
    /// `completed` marks its terminal.
    PgSnapshotProgress {
        snapshot_chain: String,
        generation: u64,
        anchor: u64,
        lsn: u64,
        seq: u64,
        completed: bool,
    },
    /// A position of an online MySQL snapshot generation: the stream's
    /// executed GTID set `gtid_set` (a transaction boundary) and `seq`, the
    /// order of the chunks emitted at one set. `anchor` is the generation's
    /// stream start (a GTID set); `completed` marks its terminal.
    MysqlSnapshotProgress {
        snapshot_chain: String,
        generation: u64,
        anchor: String,
        gtid_set: String,
        seq: u64,
        completed: bool,
    },
    /// A PostgreSQL stream position emitted while a table job copies tables
    /// again (or at that position once its last chunk is out): `job` is the
    /// job's number, `seq` its publish order, `done` its last mark. At one
    /// stream position: an unmarked position, then by job, seq and done.
    PgJob {
        lsn: u64,
        job: u64,
        seq: u64,
        done: bool,
    },
    /// A MySQL stream position (executed GTID set, a transaction boundary)
    /// emitted while a table job copies tables again, as [`WmPos::PgJob`].
    MysqlJob {
        gtid_set: String,
        job: u64,
        seq: u64,
        done: bool,
    },
    /// A MariaDB stream position: the GTID position after a whole
    /// transaction (one `domain-server-seq` per domain, compared per domain,
    /// never lexically).
    MariadbGtid { position: String },
    /// A MongoDB stream position after a whole transaction: the change's
    /// `clusterTime` and its place among the changes of that time.
    MongodbStream { cluster_time: (u32, u32), seq: u32 },
    /// A position of an online MariaDB snapshot generation, as
    /// [`WmPos::MysqlSnapshotProgress`] with GTID positions: the stream
    /// position `position` and `seq`, the order of the chunks emitted at one
    /// position. `anchor` is the generation's stream start.
    MariadbSnapshotProgress {
        snapshot_chain: String,
        generation: u64,
        anchor: String,
        position: String,
        seq: u64,
        completed: bool,
    },
    /// A MariaDB stream position emitted while a table job copies tables
    /// again, as [`WmPos::MysqlJob`].
    MariadbJob {
        position: String,
        job: u64,
        seq: u64,
        done: bool,
    },
    /// A position of an online MongoDB snapshot generation: the stream
    /// position `(cluster_time, seq_in_time)` and `seq`, the order of the
    /// chunks emitted at one position. The anchor is the generation's
    /// stream start.
    MongodbSnapshotProgress {
        snapshot_chain: String,
        generation: u64,
        anchor_cluster_time: (u32, u32),
        anchor_seq: u32,
        cluster_time: (u32, u32),
        seq_in_time: u32,
        seq: u64,
        completed: bool,
    },
    /// A MongoDB stream position emitted while a table job copies
    /// collections again.
    MongodbJob {
        cluster_time: (u32, u32),
        seq_in_time: u32,
        job: u64,
        seq: u64,
        done: bool,
    },
    /// A sink's own start of `generation` of a snapshot chain (the
    /// generation start barrier): it orders before every position of that
    /// generation and later ones of the chain. `replaced_digest` identifies
    /// the exact state it replaced (see [`generation_start`]).
    SnapshotGenerationAdopted {
        snapshot_chain: String,
        generation: u64,
        replaced_digest: String,
        /// The legacy generations the start accepted states of, so a reader
        /// can re-check the move from the start alone.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        legacy_through: Option<u64>,
    },
}
// NOTE: there is deliberately no "standalone sequence" variant (the snapshot
// `seq` above is bound to one generation of one chain, published by one run). DDL, logical
// messages and synthetic events inherit their real source/parent CDC coordinate
// (PgLsn/MysqlGtid/MysqlBinlog); order is never manufactured from a sink- or
// process-local counter that would reset on restart. An event with no durable
// source ordering has no DurableWatermark and cannot be published to the durable
// sink (fail closed at construction), rather than being given a fake order.

impl DurableWatermark {
    pub fn new(lineage: PersistedLineage, pos: WmPos) -> Self {
        Self {
            version: version_of(&pos),
            lineage,
            pos,
        }
    }

    /// PostgreSQL CDC commit watermark: the frozen cluster `system_identifier`
    /// and the COMMIT record's `end_lsn` (never a row/message LSN).
    pub fn pg_commit(
        system_identifier: u64,
        end_lsn: u64,
        tx_id: Option<u32>,
    ) -> Self {
        Self::new(
            PersistedLineage::Postgres { system_identifier },
            WmPos::PgLsn {
                lsn: end_lsn,
                commit_boundary: true,
                tx_id,
            },
        )
    }

    /// MySQL GTID CDC commit watermark: the frozen source lineage and the exact
    /// normalized accumulated GTID set represented by the commit checkpoint.
    pub fn mysql_gtid_commit(
        lineage: PersistedLineage,
        accumulated_gtid_set: String,
    ) -> Self {
        Self::new(
            lineage,
            WmPos::MysqlGtid {
                gtid_set: accumulated_gtid_set,
            },
        )
    }

    /// MySQL non-GTID CDC commit watermark: frozen server lineage plus the
    /// commit-record binlog file base + numeric index + position.
    pub fn mysql_binlog_commit(
        lineage: PersistedLineage,
        file: &str,
        pos: u64,
    ) -> Option<Self> {
        let (file_base, file_index) = binlog_file_parts(file)?;
        Some(Self::new(
            lineage,
            WmPos::MysqlBinlog {
                file_base,
                file_index,
                pos,
            },
        ))
    }

    /// Serialize for storage in HEAD.
    pub fn to_bytes(&self) -> Vec<u8> {
        deltaforge_core::json_out::to_vec(self).expect("watermark serializes")
    }

    /// Parse, returning `None` on any malformed / unknown-version / missing-field
    /// input (including old formats without lineage) so the comparator can fail
    /// closed.
    pub fn parse(raw: &[u8]) -> Option<Self> {
        let w: DurableWatermark = serde_json::from_slice(raw).ok()?;
        if w.version != version_of(&w.pos) {
            return None;
        }
        Some(w)
    }
}

/// MySQL GTID commit watermarks of one lineage. Every commit writes the
/// same document with only the GTID set changed: it is written once with
/// the set open ([`crate::json_template`]) and filled per commit, with the
/// bytes [`DurableWatermark::to_bytes`] writes.
#[derive(Debug, Default)]
pub(crate) struct GtidCommitWatermarks(
    std::sync::OnceLock<(
        PersistedLineage,
        Option<crate::json_template::JsonTemplate>,
    )>,
);

impl GtidCommitWatermarks {
    /// `DurableWatermark::mysql_gtid_commit(lineage, gtid_set).to_bytes()`.
    pub(crate) fn bytes(
        &self,
        lineage: &PersistedLineage,
        gtid_set: &str,
    ) -> Vec<u8> {
        use crate::json_template::{Fill, JsonTemplate, MARK_STR, Open};
        let (kept, doc) = self.0.get_or_init(|| {
            let marked = DurableWatermark::mysql_gtid_commit(
                lineage.clone(),
                MARK_STR.to_string(),
            );
            let doc =
                JsonTemplate::cut(&marked.to_bytes(), &[Open::Str("gtid_set")]);
            (lineage.clone(), doc)
        });
        if kept == lineage
            && let Some(bytes) =
                doc.as_ref().and_then(|d| d.fill(&[Fill::Str(gtid_set)]))
        {
            return bytes;
        }
        DurableWatermark::mysql_gtid_commit(
            lineage.clone(),
            gtid_set.to_string(),
        )
        .to_bytes()
    }
}

/// The version a watermark of this position kind carries.
fn version_of(pos: &WmPos) -> u16 {
    match pos {
        WmPos::SnapshotSeq { .. } | WmPos::SnapshotGenerationAdopted { .. } => {
            WATERMARK_VERSION_SNAPSHOT_CHAIN
        }
        WmPos::MysqlGtid { .. } => WATERMARK_VERSION_MYSQL_GTID,
        WmPos::PgSnapshotProgress { .. } => WATERMARK_VERSION_CHUNKED,
        WmPos::PgJob { .. } => WATERMARK_VERSION_PG_JOB,
        WmPos::MysqlSnapshotProgress { .. } => WATERMARK_VERSION_MYSQL_CHUNKED,
        WmPos::MysqlJob { .. } => WATERMARK_VERSION_MYSQL_JOB,
        WmPos::MariadbGtid { .. } => WATERMARK_VERSION_MARIADB_GTID,
        WmPos::MongodbStream { .. } => WATERMARK_VERSION_MONGODB_STREAM,
        WmPos::MariadbSnapshotProgress { .. } => {
            WATERMARK_VERSION_MARIADB_CHUNKED
        }
        WmPos::MariadbJob { .. } => WATERMARK_VERSION_MARIADB_JOB,
        WmPos::MongodbSnapshotProgress { .. } => {
            WATERMARK_VERSION_MONGODB_CHUNKED
        }
        WmPos::MongodbJob { .. } => WATERMARK_VERSION_MONGODB_JOB,
        _ => WATERMARK_VERSION,
    }
}

/// Parse a PostgreSQL LSN string (`"HH/LL"`, hex/hex) to a u64.
pub fn parse_lsn(s: &str) -> Option<u64> {
    let (hi, lo) = s.split_once('/')?;
    let hi = u64::from_str_radix(hi.trim(), 16).ok()?;
    let lo = u64::from_str_radix(lo.trim(), 16).ok()?;
    Some((hi << 32) | lo)
}

/// Split a binlog filename (`"mysql-bin.000009"`) into its base prefix
/// (`"mysql-bin"`) and numeric index (`9`). Requires a `<base>.<digits>` shape;
/// never assumes filenames sort lexically. Returns `None` on any other shape.
pub fn binlog_file_parts(file: &str) -> Option<(String, u64)> {
    let (base, suffix) = file.rsplit_once('.')?;
    if base.is_empty() {
        return None;
    }
    let index = suffix.parse::<u64>().ok()?;
    Some((base.to_string(), index))
}

// ── GTID set inclusion ──────────────────────────────────────────────────────
// The set itself is `crate::gtid_set::GtidSet`, the one exact representation.

fn order_from_subset(a_in_b: bool, b_in_a: bool) -> CheckpointOrder {
    match (a_in_b, b_in_a) {
        (true, true) => CheckpointOrder::Equal,
        (true, false) => CheckpointOrder::Before,
        (false, true) => CheckpointOrder::After,
        (false, false) => CheckpointOrder::Incomparable,
    }
}

fn cmp_scalar(a: u64, b: u64) -> CheckpointOrder {
    use std::cmp::Ordering::*;
    match a.cmp(&b) {
        Less => CheckpointOrder::Before,
        Equal => CheckpointOrder::Equal,
        Greater => CheckpointOrder::After,
    }
}

/// Order two parsed watermarks. Fail-closed: any doubt is `Incomparable`.
pub fn order(a: &DurableWatermark, b: &DurableWatermark) -> CheckpointOrder {
    // Lineage must match (validates PG system_identifier, MySQL server UUID /
    // server id). Different lineage is never ordered.
    if !a.lineage.stable_matches(&b.lineage) {
        return CheckpointOrder::Incomparable;
    }
    order_positions(&a.pos, &b.pos)
}

/// The position of a MySQL source checkpoint `{file, pos, gtid_set}`: its GTID
/// set when it carries one (GTID mode), else its binlog coordinate. `None` when
/// the binlog filename has no `<base>.<index>` shape.
pub fn mysql_checkpoint_position(
    file: &str,
    pos: u64,
    gtid_set: Option<&str>,
) -> Option<WmPos> {
    match gtid_set {
        Some(g) => Some(WmPos::MysqlGtid {
            gtid_set: g.to_string(),
        }),
        None => {
            let (file_base, file_index) = binlog_file_parts(file)?;
            Some(WmPos::MysqlBinlog {
                file_base,
                file_index,
                pos,
            })
        }
    }
}

/// How many GTID set texts [`parsed_gtid_set`] keeps parsed, per thread.
const PARSED_GTID_SETS: usize = 256;

/// `GtidSet::parse(text)`, remembered: selection compares the same few
/// positions again and again (a pure function of the text).
fn parsed_gtid_set(text: &str) -> Option<std::rc::Rc<GtidSet>> {
    thread_local! {
        static PARSED: std::cell::RefCell<
            lru::LruCache<String, Option<std::rc::Rc<GtidSet>>>,
        > = std::cell::RefCell::new(lru::LruCache::new(
            std::num::NonZeroUsize::new(PARSED_GTID_SETS).expect("nonzero"),
        ));
    }
    PARSED.with(|p| {
        let mut p = p.borrow_mut();
        if let Some(set) = p.get(text) {
            return set.clone();
        }
        let set = GtidSet::parse(text).map(std::rc::Rc::new);
        p.put(text.to_string(), set.clone());
        set
    })
}

/// Two GTID sets ordered by inclusion; a set that did not parse orders
/// against nothing.
fn order_gtid_sets(
    a: Option<&GtidSet>,
    b: Option<&GtidSet>,
) -> CheckpointOrder {
    match (a, b) {
        (Some(a), Some(b)) => order_from_subset(a.is_subset(b), b.is_subset(a)),
        _ => CheckpointOrder::Incomparable,
    }
}

/// A position with its GTID set already in hand, so ordering against it
/// never parses its text: what a stream evaluates every row of a
/// transaction at.
#[derive(Debug, Clone, PartialEq)]
pub struct ParsedPos {
    pos: WmPos,
    /// The set of a `MysqlGtid` position (`None` when its text does not
    /// parse, or for any other kind).
    gtid: Option<std::sync::Arc<GtidSet>>,
}

impl ParsedPos {
    /// `pos`, parsed once.
    pub fn new(pos: WmPos) -> Self {
        let gtid = match &pos {
            WmPos::MysqlGtid { gtid_set } => {
                GtidSet::parse(gtid_set).map(std::sync::Arc::new)
            }
            _ => None,
        };
        Self { pos, gtid }
    }

    /// The GTID position of `set`, as its canonical text: the text parses
    /// back to the same transactions, so it orders exactly as the set.
    pub fn gtid(set: GtidSet) -> Self {
        Self {
            pos: WmPos::MysqlGtid {
                gtid_set: set.text(),
            },
            gtid: Some(std::sync::Arc::new(set)),
        }
    }

    pub fn pos(&self) -> &WmPos {
        &self.pos
    }
}

/// The GTID set of a stored position, parsed on first use and kept with
/// it: selection orders the same records against every row, so their text
/// is parsed once rather than looked up again for each row. It holds the
/// text it parsed, and a use with any other text parses that text instead,
/// so a set can never answer for a position it was not parsed from.
#[derive(Default)]
pub struct GtidMemo(
    std::sync::OnceLock<(String, Option<std::sync::Arc<GtidSet>>)>,
);

impl GtidMemo {
    /// `f` of the set `text` parses to (`None` when it does not parse).
    fn with<R>(&self, text: &str, f: impl FnOnce(Option<&GtidSet>) -> R) -> R {
        let (kept, set) = self.0.get_or_init(|| {
            (
                text.to_string(),
                GtidSet::parse(text).map(std::sync::Arc::new),
            )
        });
        if kept == text {
            f(set.as_deref())
        } else {
            f(parsed_gtid_set(text).as_deref())
        }
    }
}

impl Clone for GtidMemo {
    fn clone(&self) -> Self {
        let memo = GtidMemo::default();
        if let Some(kept) = self.0.get() {
            let _ = memo.0.set(kept.clone());
        }
        memo
    }
}

/// A memo is a function of its position's text: it never makes two
/// positions differ.
impl PartialEq for GtidMemo {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl Eq for GtidMemo {}

impl std::fmt::Debug for GtidMemo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("GtidMemo")
    }
}

/// [`order_against`] of a stored position `a`, its GTID set kept in `memo`.
pub fn order_kept_against(
    a: &WmPos,
    memo: &GtidMemo,
    b: &ParsedPos,
) -> CheckpointOrder {
    match (a, &b.pos) {
        (WmPos::MysqlGtid { gtid_set }, WmPos::MysqlGtid { .. }) => {
            memo.with(gtid_set, |a| order_gtid_sets(a, b.gtid.as_deref()))
        }
        _ => order_positions(a, &b.pos),
    }
}

/// [`order_positions`] of two stored positions, their GTID sets kept in
/// their memos.
pub fn order_kept(
    a: &WmPos,
    a_memo: &GtidMemo,
    b: &WmPos,
    b_memo: &GtidMemo,
) -> CheckpointOrder {
    match (a, b) {
        (
            WmPos::MysqlGtid { gtid_set: ga },
            WmPos::MysqlGtid { gtid_set: gb },
        ) => a_memo.with(ga, |a| b_memo.with(gb, |b| order_gtid_sets(a, b))),
        _ => order_positions(a, b),
    }
}

/// [`order_positions`] of `a` against a position already parsed.
pub fn order_against(a: &WmPos, b: &ParsedPos) -> CheckpointOrder {
    match (a, &b.pos) {
        (WmPos::MysqlGtid { gtid_set }, WmPos::MysqlGtid { .. }) => {
            order_gtid_sets(
                parsed_gtid_set(gtid_set).as_deref(),
                b.gtid.as_deref(),
            )
        }
        _ => order_positions(a, &b.pos),
    }
}

/// Order two positions known to belong to the SAME lineage (the caller has
/// established that; [`order`] checks it for watermarks). The single position
/// comparator shared by durable watermarks, MySQL checkpoint selection and
/// schema activation selection. Fail-closed: any doubt, including positions of
/// different kinds (GTID set vs binlog coordinate), is `Incomparable`.
pub fn order_positions(a: &WmPos, b: &WmPos) -> CheckpointOrder {
    if let (Some(ka), Some(kb)) = (job_key(a), job_key(b))
        && (matches!(a, WmPos::PgJob { .. })
            || matches!(b, WmPos::PgJob { .. }))
    {
        return cmp_key(ka, kb);
    }
    if let (Some((sa, ka)), Some((sb, kb))) = (my_job_key(a), my_job_key(b))
        && (matches!(a, WmPos::MysqlJob { .. })
            || matches!(b, WmPos::MysqlJob { .. }))
    {
        return match order_gtid_sets(
            parsed_gtid_set(sa).as_deref(),
            parsed_gtid_set(sb).as_deref(),
        ) {
            CheckpointOrder::Equal => cmp_key(ka, kb),
            other => other,
        };
    }
    if let (Some((sa, ka)), Some((sb, kb))) = (mdb_job_key(a), mdb_job_key(b))
        && (matches!(a, WmPos::MariadbJob { .. })
            || matches!(b, WmPos::MariadbJob { .. }))
    {
        return match order_mariadb(sa, sb) {
            CheckpointOrder::Equal => cmp_key(ka, kb),
            other => other,
        };
    }
    if let (Some((pa, ka)), Some((pb, kb))) = (mg_job_key(a), mg_job_key(b))
        && (matches!(a, WmPos::MongodbJob { .. })
            || matches!(b, WmPos::MongodbJob { .. }))
    {
        return match cmp_key(pa, pb) {
            CheckpointOrder::Equal => cmp_key(ka, kb),
            other => other,
        };
    }
    match (a, b) {
        (
            WmPos::PgLsn {
                lsn: la,
                commit_boundary: ca,
                tx_id: ta,
            },
            WmPos::PgLsn {
                lsn: lb,
                commit_boundary: cb,
                tx_id: tb,
            },
        ) => {
            // Only commit-boundary checkpoints are comparable.
            if !ca || !cb {
                return CheckpointOrder::Incomparable;
            }
            match la.cmp(lb) {
                std::cmp::Ordering::Equal => {
                    // Same LSN with conflicting transaction metadata is a
                    // contradiction: fail closed.
                    if ta == tb {
                        CheckpointOrder::Equal
                    } else {
                        CheckpointOrder::Incomparable
                    }
                }
                std::cmp::Ordering::Less => CheckpointOrder::Before,
                std::cmp::Ordering::Greater => CheckpointOrder::After,
            }
        }
        (
            WmPos::MysqlGtid { gtid_set: ga },
            WmPos::MysqlGtid { gtid_set: gb },
        ) => order_gtid_sets(
            parsed_gtid_set(ga).as_deref(),
            parsed_gtid_set(gb).as_deref(),
        ),
        (
            WmPos::MysqlBinlog {
                file_base: ba,
                file_index: fa,
                pos: pa,
            },
            WmPos::MysqlBinlog {
                file_base: bb,
                file_index: fb,
                pos: pb,
            },
        ) => {
            // Same lineage already checked; also require the same filename base
            // (a differently-named binlog on a reused server id is not the same
            // coordinate space). Then compare (index, pos) numerically.
            if ba != bb {
                return CheckpointOrder::Incomparable;
            }
            match fa.cmp(fb) {
                std::cmp::Ordering::Equal => cmp_scalar(*pa, *pb),
                std::cmp::Ordering::Less => CheckpointOrder::Before,
                std::cmp::Ordering::Greater => CheckpointOrder::After,
            }
        }
        (
            WmPos::Snapshot {
                generation: ga,
                completed: ca,
                table_cursors: ta,
            },
            WmPos::Snapshot {
                generation: gb,
                completed: cb,
                table_cursors: tb,
            },
        ) => snapshot_order(*ga, *ca, ta, *gb, *cb, tb),
        (
            WmPos::SnapshotSeq {
                snapshot_chain: ca,
                generation: ga,
                seq: sa,
                completed: da,
            },
            WmPos::SnapshotSeq {
                snapshot_chain: cb,
                generation: gb,
                seq: sb,
                completed: db,
            },
        ) => {
            if ca != cb {
                return CheckpointOrder::Incomparable;
            }
            match ga.cmp(gb) {
                std::cmp::Ordering::Less => CheckpointOrder::Before,
                std::cmp::Ordering::Greater => CheckpointOrder::After,
                std::cmp::Ordering::Equal => match sa.cmp(sb) {
                    std::cmp::Ordering::Equal if da == db => {
                        CheckpointOrder::Equal
                    }
                    std::cmp::Ordering::Equal => CheckpointOrder::Incomparable,
                    std::cmp::Ordering::Less => CheckpointOrder::Before,
                    std::cmp::Ordering::Greater => CheckpointOrder::After,
                },
            }
        }
        (
            WmPos::SnapshotGenerationAdopted {
                snapshot_chain: ca,
                generation: ga,
                ..
            },
            WmPos::SnapshotGenerationAdopted {
                snapshot_chain: cb,
                generation: gb,
                ..
            },
        ) => {
            if ca == cb {
                cmp_scalar(*ga, *gb)
            } else {
                CheckpointOrder::Incomparable
            }
        }
        (
            WmPos::SnapshotGenerationAdopted {
                snapshot_chain: ca,
                generation: start,
                ..
            },
            WmPos::SnapshotSeq {
                snapshot_chain: cb,
                generation: g,
                ..
            },
        ) => start_vs_generation(ca, *start, cb, *g),
        (
            WmPos::SnapshotSeq {
                snapshot_chain: ca,
                generation: g,
                ..
            },
            WmPos::SnapshotGenerationAdopted {
                snapshot_chain: cb,
                generation: start,
                ..
            },
        ) => flip(start_vs_generation(cb, *start, ca, *g)),
        (
            WmPos::PgSnapshotProgress {
                snapshot_chain: ca,
                generation: ga,
                anchor: aa,
                lsn: la,
                seq: sa,
                completed: da,
            },
            WmPos::PgSnapshotProgress {
                snapshot_chain: cb,
                generation: gb,
                anchor: ab,
                lsn: lb,
                seq: sb,
                completed: db,
            },
        ) => {
            if ca != cb {
                return CheckpointOrder::Incomparable;
            }
            match ga.cmp(gb) {
                std::cmp::Ordering::Less => CheckpointOrder::Before,
                std::cmp::Ordering::Greater => CheckpointOrder::After,
                // One generation has one anchor.
                std::cmp::Ordering::Equal if aa != ab => {
                    CheckpointOrder::Incomparable
                }
                std::cmp::Ordering::Equal => match (la, sa).cmp(&(lb, sb)) {
                    std::cmp::Ordering::Equal if da == db => {
                        CheckpointOrder::Equal
                    }
                    std::cmp::Ordering::Equal => CheckpointOrder::Incomparable,
                    std::cmp::Ordering::Less => CheckpointOrder::Before,
                    std::cmp::Ordering::Greater => CheckpointOrder::After,
                },
            }
        }
        (
            WmPos::SnapshotGenerationAdopted {
                snapshot_chain: ca,
                generation: start,
                ..
            },
            WmPos::PgSnapshotProgress {
                snapshot_chain: cb,
                generation: g,
                ..
            },
        ) => start_vs_generation(ca, *start, cb, *g),
        (
            WmPos::PgSnapshotProgress {
                snapshot_chain: ca,
                generation: g,
                ..
            },
            WmPos::SnapshotGenerationAdopted {
                snapshot_chain: cb,
                generation: start,
                ..
            },
        ) => flip(start_vs_generation(cb, *start, ca, *g)),
        // Generations of one chain, whichever strategy copied them.
        (
            WmPos::PgSnapshotProgress {
                snapshot_chain: ca,
                generation: ga,
                ..
            },
            WmPos::SnapshotSeq {
                snapshot_chain: cb,
                generation: gb,
                ..
            },
        ) => chain_generations(ca, *ga, cb, *gb),
        (
            WmPos::SnapshotSeq {
                snapshot_chain: ca,
                generation: ga,
                ..
            },
            WmPos::PgSnapshotProgress {
                snapshot_chain: cb,
                generation: gb,
                ..
            },
        ) => chain_generations(ca, *ga, cb, *gb),
        // Every position between an online generation's anchor and its
        // terminal is a progress position: a CDC position strictly after
        // the anchor (incomplete) or after the terminal (completed) follows.
        (
            WmPos::PgSnapshotProgress {
                anchor,
                lsn,
                completed,
                ..
            },
            WmPos::PgLsn {
                lsn: x,
                commit_boundary: true,
                ..
            },
        ) => progress_vs_cdc(*anchor, *lsn, *completed, *x),
        (
            WmPos::PgLsn {
                lsn: x,
                commit_boundary: true,
                ..
            },
            WmPos::PgSnapshotProgress {
                anchor,
                lsn,
                completed,
                ..
            },
        ) => flip(progress_vs_cdc(*anchor, *lsn, *completed, *x)),
        (
            WmPos::MysqlSnapshotProgress {
                snapshot_chain: ca,
                generation: ga,
                anchor: aa,
                gtid_set: xa,
                seq: sa,
                completed: da,
            },
            WmPos::MysqlSnapshotProgress {
                snapshot_chain: cb,
                generation: gb,
                anchor: ab,
                gtid_set: xb,
                seq: sb,
                completed: db,
            },
        ) => {
            if ca != cb {
                return CheckpointOrder::Incomparable;
            }
            match ga.cmp(gb) {
                std::cmp::Ordering::Less => CheckpointOrder::Before,
                std::cmp::Ordering::Greater => CheckpointOrder::After,
                // One generation has one anchor.
                std::cmp::Ordering::Equal if aa != ab => {
                    CheckpointOrder::Incomparable
                }
                std::cmp::Ordering::Equal => match order_gtid_sets(
                    parsed_gtid_set(xa).as_deref(),
                    parsed_gtid_set(xb).as_deref(),
                ) {
                    CheckpointOrder::Equal => match sa.cmp(sb) {
                        std::cmp::Ordering::Equal if da == db => {
                            CheckpointOrder::Equal
                        }
                        std::cmp::Ordering::Equal => {
                            CheckpointOrder::Incomparable
                        }
                        std::cmp::Ordering::Less => CheckpointOrder::Before,
                        std::cmp::Ordering::Greater => CheckpointOrder::After,
                    },
                    other => other,
                },
            }
        }
        (
            WmPos::SnapshotGenerationAdopted {
                snapshot_chain: ca,
                generation: start,
                ..
            },
            WmPos::MysqlSnapshotProgress {
                snapshot_chain: cb,
                generation: g,
                ..
            },
        ) => start_vs_generation(ca, *start, cb, *g),
        (
            WmPos::MysqlSnapshotProgress {
                snapshot_chain: ca,
                generation: g,
                ..
            },
            WmPos::SnapshotGenerationAdopted {
                snapshot_chain: cb,
                generation: start,
                ..
            },
        ) => flip(start_vs_generation(cb, *start, ca, *g)),
        (
            WmPos::MysqlSnapshotProgress {
                snapshot_chain: ca,
                generation: ga,
                ..
            },
            WmPos::SnapshotSeq {
                snapshot_chain: cb,
                generation: gb,
                ..
            },
        ) => chain_generations(ca, *ga, cb, *gb),
        (
            WmPos::SnapshotSeq {
                snapshot_chain: ca,
                generation: ga,
                ..
            },
            WmPos::MysqlSnapshotProgress {
                snapshot_chain: cb,
                generation: gb,
                ..
            },
        ) => chain_generations(ca, *ga, cb, *gb),
        (
            WmPos::MysqlSnapshotProgress {
                gtid_set,
                completed,
                ..
            },
            WmPos::MysqlGtid { gtid_set: x },
        ) => gtid_progress_vs_cdc(gtid_set, *completed, x),
        (
            WmPos::MysqlGtid { gtid_set: x },
            WmPos::MysqlSnapshotProgress {
                gtid_set,
                completed,
                ..
            },
        ) => flip(gtid_progress_vs_cdc(gtid_set, *completed, x)),
        // A completed generation's terminal precedes every table job at or
        // after its stream position (jobs run only after it completed).
        (
            WmPos::PgSnapshotProgress { lsn, completed, .. },
            WmPos::PgJob { lsn: x, .. },
        ) => progress_vs_job(*lsn, *completed, *x),
        (
            WmPos::PgJob { lsn: x, .. },
            WmPos::PgSnapshotProgress { lsn, completed, .. },
        ) => flip(progress_vs_job(*lsn, *completed, *x)),
        (
            WmPos::MysqlSnapshotProgress {
                gtid_set,
                completed,
                ..
            },
            WmPos::MysqlJob { gtid_set: x, .. },
        ) => gtid_progress_vs_job(gtid_set, *completed, x),
        (
            WmPos::MysqlJob { gtid_set: x, .. },
            WmPos::MysqlSnapshotProgress {
                gtid_set,
                completed,
                ..
            },
        ) => flip(gtid_progress_vs_job(gtid_set, *completed, x)),
        // A completed chain generation precedes CDC of its lineage; an
        // incomplete one is never ordered against CDC.
        (
            WmPos::MariadbGtid { position: pa },
            WmPos::MariadbGtid { position: pb },
        ) => order_mariadb(pa, pb),
        (
            WmPos::MongodbStream {
                cluster_time: ta,
                seq: sa,
            },
            WmPos::MongodbStream {
                cluster_time: tb,
                seq: sb,
            },
        ) => match (ta, sa).cmp(&(tb, sb)) {
            std::cmp::Ordering::Less => CheckpointOrder::Before,
            std::cmp::Ordering::Equal => CheckpointOrder::Equal,
            std::cmp::Ordering::Greater => CheckpointOrder::After,
        },
        (
            WmPos::MariadbSnapshotProgress {
                snapshot_chain: ca,
                generation: ga,
                anchor: aa,
                position: xa,
                seq: sa,
                completed: da,
            },
            WmPos::MariadbSnapshotProgress {
                snapshot_chain: cb,
                generation: gb,
                anchor: ab,
                position: xb,
                seq: sb,
                completed: db,
            },
        ) => {
            if ca != cb {
                return CheckpointOrder::Incomparable;
            }
            match ga.cmp(gb) {
                std::cmp::Ordering::Less => CheckpointOrder::Before,
                std::cmp::Ordering::Greater => CheckpointOrder::After,
                // One generation has one anchor.
                std::cmp::Ordering::Equal if aa != ab => {
                    CheckpointOrder::Incomparable
                }
                std::cmp::Ordering::Equal => match order_mariadb(xa, xb) {
                    CheckpointOrder::Equal => match sa.cmp(sb) {
                        std::cmp::Ordering::Equal if da == db => {
                            CheckpointOrder::Equal
                        }
                        std::cmp::Ordering::Equal => {
                            CheckpointOrder::Incomparable
                        }
                        std::cmp::Ordering::Less => CheckpointOrder::Before,
                        std::cmp::Ordering::Greater => CheckpointOrder::After,
                    },
                    other => other,
                },
            }
        }
        (
            WmPos::SnapshotGenerationAdopted {
                snapshot_chain: ca,
                generation: start,
                ..
            },
            WmPos::MariadbSnapshotProgress {
                snapshot_chain: cb,
                generation: g,
                ..
            },
        ) => start_vs_generation(ca, *start, cb, *g),
        (
            WmPos::MariadbSnapshotProgress {
                snapshot_chain: ca,
                generation: g,
                ..
            },
            WmPos::SnapshotGenerationAdopted {
                snapshot_chain: cb,
                generation: start,
                ..
            },
        ) => flip(start_vs_generation(cb, *start, ca, *g)),
        (
            WmPos::MariadbSnapshotProgress {
                snapshot_chain: ca,
                generation: ga,
                ..
            },
            WmPos::SnapshotSeq {
                snapshot_chain: cb,
                generation: gb,
                ..
            },
        ) => chain_generations(ca, *ga, cb, *gb),
        (
            WmPos::SnapshotSeq {
                snapshot_chain: ca,
                generation: ga,
                ..
            },
            WmPos::MariadbSnapshotProgress {
                snapshot_chain: cb,
                generation: gb,
                ..
            },
        ) => chain_generations(ca, *ga, cb, *gb),
        (
            WmPos::MariadbSnapshotProgress {
                position,
                completed,
                ..
            },
            WmPos::MariadbGtid { position: x },
        ) => mariadb_progress_vs_cdc(position, *completed, x),
        (
            WmPos::MariadbGtid { position: x },
            WmPos::MariadbSnapshotProgress {
                position,
                completed,
                ..
            },
        ) => flip(mariadb_progress_vs_cdc(position, *completed, x)),
        (
            WmPos::MariadbSnapshotProgress {
                position,
                completed,
                ..
            },
            WmPos::MariadbJob { position: x, .. },
        ) => mariadb_progress_vs_job(position, *completed, x),
        (
            WmPos::MariadbJob { position: x, .. },
            WmPos::MariadbSnapshotProgress {
                position,
                completed,
                ..
            },
        ) => flip(mariadb_progress_vs_job(position, *completed, x)),
        (
            WmPos::MongodbSnapshotProgress {
                snapshot_chain: ca,
                generation: ga,
                anchor_cluster_time: ta,
                anchor_seq: na,
                cluster_time: xa,
                seq_in_time: ia,
                seq: sa,
                completed: da,
            },
            WmPos::MongodbSnapshotProgress {
                snapshot_chain: cb,
                generation: gb,
                anchor_cluster_time: tb,
                anchor_seq: nb,
                cluster_time: xb,
                seq_in_time: ib,
                seq: sb,
                completed: db,
            },
        ) => {
            if ca != cb {
                return CheckpointOrder::Incomparable;
            }
            match ga.cmp(gb) {
                std::cmp::Ordering::Less => CheckpointOrder::Before,
                std::cmp::Ordering::Greater => CheckpointOrder::After,
                // One generation has one anchor.
                std::cmp::Ordering::Equal if (ta, na) != (tb, nb) => {
                    CheckpointOrder::Incomparable
                }
                std::cmp::Ordering::Equal => {
                    match cmp_key((xa, ia), (xb, ib)) {
                        CheckpointOrder::Equal => match sa.cmp(sb) {
                            std::cmp::Ordering::Equal if da == db => {
                                CheckpointOrder::Equal
                            }
                            std::cmp::Ordering::Equal => {
                                CheckpointOrder::Incomparable
                            }
                            std::cmp::Ordering::Less => CheckpointOrder::Before,
                            std::cmp::Ordering::Greater => {
                                CheckpointOrder::After
                            }
                        },
                        other => other,
                    }
                }
            }
        }
        (
            WmPos::SnapshotGenerationAdopted {
                snapshot_chain: ca,
                generation: start,
                ..
            },
            WmPos::MongodbSnapshotProgress {
                snapshot_chain: cb,
                generation: g,
                ..
            },
        ) => start_vs_generation(ca, *start, cb, *g),
        (
            WmPos::MongodbSnapshotProgress {
                snapshot_chain: ca,
                generation: g,
                ..
            },
            WmPos::SnapshotGenerationAdopted {
                snapshot_chain: cb,
                generation: start,
                ..
            },
        ) => flip(start_vs_generation(cb, *start, ca, *g)),
        (
            WmPos::MongodbSnapshotProgress {
                snapshot_chain: ca,
                generation: ga,
                ..
            },
            WmPos::SnapshotSeq {
                snapshot_chain: cb,
                generation: gb,
                ..
            },
        ) => chain_generations(ca, *ga, cb, *gb),
        (
            WmPos::SnapshotSeq {
                snapshot_chain: ca,
                generation: ga,
                ..
            },
            WmPos::MongodbSnapshotProgress {
                snapshot_chain: cb,
                generation: gb,
                ..
            },
        ) => chain_generations(ca, *ga, cb, *gb),
        (
            WmPos::MongodbSnapshotProgress {
                cluster_time,
                seq_in_time,
                completed,
                ..
            },
            WmPos::MongodbStream {
                cluster_time: t,
                seq: s,
            },
        ) => mg_progress_vs_cdc(
            (*cluster_time, *seq_in_time),
            *completed,
            (*t, *s),
        ),
        (
            WmPos::MongodbStream {
                cluster_time: t,
                seq: s,
            },
            WmPos::MongodbSnapshotProgress {
                cluster_time,
                seq_in_time,
                completed,
                ..
            },
        ) => flip(mg_progress_vs_cdc(
            (*cluster_time, *seq_in_time),
            *completed,
            (*t, *s),
        )),
        (
            WmPos::MongodbSnapshotProgress {
                cluster_time,
                seq_in_time,
                completed,
                ..
            },
            WmPos::MongodbJob {
                cluster_time: t,
                seq_in_time: s,
                ..
            },
        ) => mg_progress_vs_job(
            (*cluster_time, *seq_in_time),
            *completed,
            (*t, *s),
        ),
        (
            WmPos::MongodbJob {
                cluster_time: t,
                seq_in_time: s,
                ..
            },
            WmPos::MongodbSnapshotProgress {
                cluster_time,
                seq_in_time,
                completed,
                ..
            },
        ) => flip(mg_progress_vs_job(
            (*cluster_time, *seq_in_time),
            *completed,
            (*t, *s),
        )),
        (WmPos::SnapshotSeq { completed, .. }, cdc) if is_cdc(cdc) => {
            if *completed {
                CheckpointOrder::Before
            } else {
                CheckpointOrder::Incomparable
            }
        }
        (cdc, WmPos::SnapshotSeq { completed, .. }) if is_cdc(cdc) => {
            if *completed {
                CheckpointOrder::After
            } else {
                CheckpointOrder::Incomparable
            }
        }
        // The ONLY permitted cross-variant transition: a COMPLETED snapshot of
        // lineage L precedes CDC of lineage L. The `completed` flag is the
        // explicit durable completion marker; an incomplete snapshot or a
        // row-cursor snapshot is never ordered against CDC. (Lineage was already
        // checked above.)
        (WmPos::Snapshot { completed, .. }, cdc) if is_cdc(cdc) => {
            if *completed {
                CheckpointOrder::Before
            } else {
                CheckpointOrder::Incomparable
            }
        }
        (cdc, WmPos::Snapshot { completed, .. }) if is_cdc(cdc) => {
            if *completed {
                CheckpointOrder::After
            } else {
                CheckpointOrder::Incomparable
            }
        }
        // Any other cross-variant pairing cannot be ordered.
        _ => CheckpointOrder::Incomparable,
    }
}

/// Positions of generations `ga` and `gb` of chains `ca` and `cb` copied by
/// different strategies: ordered by generation within one chain; one
/// generation has one strategy.
fn chain_generations(ca: &str, ga: u64, cb: &str, gb: u64) -> CheckpointOrder {
    if ca != cb {
        return CheckpointOrder::Incomparable;
    }
    match ga.cmp(&gb) {
        std::cmp::Ordering::Less => CheckpointOrder::Before,
        std::cmp::Ordering::Greater => CheckpointOrder::After,
        std::cmp::Ordering::Equal => CheckpointOrder::Incomparable,
    }
}

/// An online generation's position (at `lsn`, anchored at `anchor`)
/// against the CDC commit position `x`.
fn progress_vs_cdc(
    anchor: u64,
    lsn: u64,
    completed: bool,
    x: u64,
) -> CheckpointOrder {
    let after = if completed { lsn } else { anchor.max(lsn) };
    if x > after {
        CheckpointOrder::Before
    } else if completed && x < lsn {
        CheckpointOrder::After
    } else {
        CheckpointOrder::Incomparable
    }
}

/// An online MySQL generation's position at `set` against the CDC position
/// `x`. Its stream starts at its anchor, so `set` contains the anchor: a
/// CDC position strictly containing `set` follows it; a completed
/// generation's terminal follows CDC positions strictly inside `set`.
fn gtid_progress_vs_cdc(
    set: &str,
    completed: bool,
    x: &str,
) -> CheckpointOrder {
    match order_gtid_sets(
        parsed_gtid_set(set).as_deref(),
        parsed_gtid_set(x).as_deref(),
    ) {
        CheckpointOrder::Before => CheckpointOrder::Before,
        CheckpointOrder::After if completed => CheckpointOrder::After,
        _ => CheckpointOrder::Incomparable,
    }
}

/// A generation start of `start` in chain `sc` against a position of
/// generation `g` in chain `c`.
fn start_vs_generation(
    sc: &str,
    start: u64,
    c: &str,
    g: u64,
) -> CheckpointOrder {
    if sc != c {
        CheckpointOrder::Incomparable
    } else if g >= start {
        CheckpointOrder::Before
    } else {
        CheckpointOrder::After
    }
}

fn flip(o: CheckpointOrder) -> CheckpointOrder {
    match o {
        CheckpointOrder::Before => CheckpointOrder::After,
        CheckpointOrder::After => CheckpointOrder::Before,
        other => other,
    }
}

pub use deltaforge_core::StartDecision;

/// The digest a generation start records of the durable state it replaced
/// (`empty` for none).
pub fn watermark_digest(prev: Option<&[u8]>) -> String {
    use sha2::{Digest, Sha256};
    match prev {
        None => "empty".to_string(),
        Some(b) => hex::encode(Sha256::digest(b)),
    }
}

/// The generation start barrier's local check on a sink's durable watermark
/// (design section 5.4): `prev` is the exact state the sink holds (`None`:
/// empty). Accepted previous states: empty; a legacy (chain-less) snapshot
/// of `lineage` up to `legacy_through`; any position of chain `chain` below
/// `generation`; a CDC position of `lineage`.
pub fn generation_start(
    prev: Option<&DurableWatermark>,
    lineage: &PersistedLineage,
    chain: &str,
    generation: u64,
    legacy_through: Option<u64>,
) -> StartDecision {
    use StartDecision::*;
    let Some(prev) = prev else {
        return Move;
    };
    if !prev.lineage.stable_matches(lineage) {
        return Refuse;
    }
    // A later generation of the chain means the caller's control state is
    // stale, rewound or corrupt: never acknowledged.
    let in_chain = |c: &str, g: u64| {
        if c != chain {
            Refuse
        } else {
            match g.cmp(&generation) {
                std::cmp::Ordering::Less => Move,
                std::cmp::Ordering::Equal => Already,
                std::cmp::Ordering::Greater => Refuse,
            }
        }
    };
    match &prev.pos {
        WmPos::SnapshotSeq {
            snapshot_chain,
            generation: g,
            ..
        }
        | WmPos::PgSnapshotProgress {
            snapshot_chain,
            generation: g,
            ..
        }
        | WmPos::MysqlSnapshotProgress {
            snapshot_chain,
            generation: g,
            ..
        }
        | WmPos::MariadbSnapshotProgress {
            snapshot_chain,
            generation: g,
            ..
        }
        | WmPos::MongodbSnapshotProgress {
            snapshot_chain,
            generation: g,
            ..
        }
        | WmPos::SnapshotGenerationAdopted {
            snapshot_chain,
            generation: g,
            ..
        } => in_chain(snapshot_chain, *g),
        WmPos::Snapshot { generation: g, .. } => {
            if legacy_through.is_some_and(|k| *g <= k) {
                Move
            } else {
                Refuse
            }
        }
        cdc if is_cdc(cdc) => Move,
        _ => Refuse,
    }
}

/// The order key of a PostgreSQL stream position at a commit boundary or
/// of a table job (an unmarked position before every job mark at its LSN).
fn job_key(p: &WmPos) -> Option<(u64, u64, u64, bool)> {
    match p {
        WmPos::PgLsn {
            lsn,
            commit_boundary: true,
            ..
        } => Some((*lsn, 0, 0, false)),
        WmPos::PgJob {
            lsn,
            job,
            seq,
            done,
        } => Some((*lsn, *job, *seq, *done)),
        _ => None,
    }
}

/// The executed set and order key of a MySQL GTID stream position or of a
/// table job's (an unmarked position before every job mark at its set).
fn my_job_key(p: &WmPos) -> Option<(&str, (u64, u64, bool))> {
    match p {
        WmPos::MysqlGtid { gtid_set } => Some((gtid_set, (0, 0, false))),
        WmPos::MysqlJob {
            gtid_set,
            job,
            seq,
            done,
        } => Some((gtid_set, (*job, *seq, *done))),
        _ => None,
    }
}

/// [`progress_vs_job`] of a MySQL online generation's position at `set`
/// and a table job's at `x`.
fn gtid_progress_vs_job(
    set: &str,
    completed: bool,
    x: &str,
) -> CheckpointOrder {
    match order_gtid_sets(
        parsed_gtid_set(set).as_deref(),
        parsed_gtid_set(x).as_deref(),
    ) {
        CheckpointOrder::Before | CheckpointOrder::Equal if completed => {
            CheckpointOrder::Before
        }
        _ => CheckpointOrder::Incomparable,
    }
}

/// Two MariaDB GTID positions, compared per domain
/// ([`crate::mariadb::gtid_position::MariadbGtidPosition::compare`]); an
/// unparsable one is `Incomparable`.
fn order_mariadb(a: &str, b: &str) -> CheckpointOrder {
    use crate::mariadb::gtid_position::MariadbGtidPosition;
    match (MariadbGtidPosition::parse(a), MariadbGtidPosition::parse(b)) {
        (Ok(a), Ok(b)) => a.compare(&b),
        _ => CheckpointOrder::Incomparable,
    }
}

/// The position and order key of a MariaDB stream position or of a table
/// job's (an unmarked position before every job mark at its position).
fn mdb_job_key(p: &WmPos) -> Option<(&str, (u64, u64, bool))> {
    match p {
        WmPos::MariadbGtid { position } => Some((position, (0, 0, false))),
        WmPos::MariadbJob {
            position,
            job,
            seq,
            done,
        } => Some((position, (*job, *seq, *done))),
        _ => None,
    }
}

/// A MongoDB stream position `(cluster_time, seq)`.
type MgPos = ((u32, u32), u32);

/// The position and order key of a MongoDB stream position or of a table
/// job's (an unmarked position before every job mark at its position).
fn mg_job_key(p: &WmPos) -> Option<(MgPos, (u64, u64, bool))> {
    match p {
        WmPos::MongodbStream { cluster_time, seq } => {
            Some(((*cluster_time, *seq), (0, 0, false)))
        }
        WmPos::MongodbJob {
            cluster_time,
            seq_in_time,
            job,
            seq,
            done,
        } => Some(((*cluster_time, *seq_in_time), (*job, *seq, *done))),
        _ => None,
    }
}

/// [`mariadb_progress_vs_cdc`] for a MongoDB online generation's position.
fn mg_progress_vs_cdc(
    position: MgPos,
    completed: bool,
    x: MgPos,
) -> CheckpointOrder {
    match cmp_key(position, x) {
        CheckpointOrder::Before => CheckpointOrder::Before,
        CheckpointOrder::After if completed => CheckpointOrder::After,
        _ => CheckpointOrder::Incomparable,
    }
}

/// [`mariadb_progress_vs_job`] for a MongoDB online generation's position.
fn mg_progress_vs_job(
    position: MgPos,
    completed: bool,
    x: MgPos,
) -> CheckpointOrder {
    match cmp_key(position, x) {
        CheckpointOrder::Before | CheckpointOrder::Equal if completed => {
            CheckpointOrder::Before
        }
        _ => CheckpointOrder::Incomparable,
    }
}

/// [`gtid_progress_vs_cdc`] for a MariaDB online generation's position.
fn mariadb_progress_vs_cdc(
    position: &str,
    completed: bool,
    x: &str,
) -> CheckpointOrder {
    match order_mariadb(position, x) {
        CheckpointOrder::Before => CheckpointOrder::Before,
        CheckpointOrder::After if completed => CheckpointOrder::After,
        _ => CheckpointOrder::Incomparable,
    }
}

/// [`gtid_progress_vs_job`] for a MariaDB online generation's position.
fn mariadb_progress_vs_job(
    position: &str,
    completed: bool,
    x: &str,
) -> CheckpointOrder {
    match order_mariadb(position, x) {
        CheckpointOrder::Before | CheckpointOrder::Equal if completed => {
            CheckpointOrder::Before
        }
        _ => CheckpointOrder::Incomparable,
    }
}

fn cmp_key<K: Ord>(a: K, b: K) -> CheckpointOrder {
    match a.cmp(&b) {
        std::cmp::Ordering::Less => CheckpointOrder::Before,
        std::cmp::Ordering::Equal => CheckpointOrder::Equal,
        std::cmp::Ordering::Greater => CheckpointOrder::After,
    }
}

/// An online generation's position at `lsn` against a table job's at `x`:
/// a completed generation's terminal precedes jobs at or after it; nothing
/// else is ordered (no job runs while a generation does).
fn progress_vs_job(lsn: u64, completed: bool, x: u64) -> CheckpointOrder {
    if completed && x >= lsn {
        CheckpointOrder::Before
    } else {
        CheckpointOrder::Incomparable
    }
}

fn is_cdc(p: &WmPos) -> bool {
    matches!(
        p,
        WmPos::PgLsn { .. }
            | WmPos::PgJob { .. }
            | WmPos::MysqlJob { .. }
            | WmPos::MysqlGtid { .. }
            | WmPos::MysqlBinlog { .. }
            | WmPos::MariadbGtid { .. }
            | WmPos::MariadbJob { .. }
            | WmPos::MongodbStream { .. }
            | WmPos::MongodbJob { .. }
    )
}

/// Snapshot ordering. Within one generation the cursors form a partial order
/// (component-wise over the union of tables; a missing table is cursor 0):
/// all `<=` is Before/Equal, all `>=` is After, mixed is Incomparable. Across
/// generations, a higher generation only supersedes a **completed** lower one.
fn snapshot_order(
    ga: u64,
    ca: bool,
    ta: &BTreeMap<String, SnapshotCursor>,
    gb: u64,
    cb: bool,
    tb: &BTreeMap<String, SnapshotCursor>,
) -> CheckpointOrder {
    if ga == gb {
        return vector_order(ta, tb);
    }
    // Different generations: only ordered when the earlier one has completed.
    let (earlier_completed, dir) = if ga < gb {
        (ca, CheckpointOrder::Before)
    } else {
        (cb, CheckpointOrder::After)
    };
    if earlier_completed {
        dir
    } else {
        CheckpointOrder::Incomparable
    }
}

/// Component-wise dominance over table cursors.
///
/// The two vectors MUST describe the same table set. A missing component is
/// **not** treated as zero: a `SnapshotVector` is always built over the full
/// target table set (absent tables are explicit zeros), so differing key sets
/// mean a lifecycle change (tables added/removed) and are Incomparable rather
/// than risking a false Before that would let the sink skip a write.
fn vector_order(
    a: &BTreeMap<String, SnapshotCursor>,
    b: &BTreeMap<String, SnapshotCursor>,
) -> CheckpointOrder {
    if a.len() != b.len() || !a.keys().eq(b.keys()) {
        return CheckpointOrder::Incomparable;
    }
    let mut any_less = false;
    let mut any_greater = false;
    for (k, va) in a {
        let vb = b.get(k).expect("key sets equal");
        // A cursor-kind change for a table (schema/PK-type change) makes the two
        // vectors incomparable - never order across cursor domains.
        if va.kind() != vb.kind() {
            return CheckpointOrder::Incomparable;
        }
        match va.cmp(vb) {
            std::cmp::Ordering::Less => any_less = true,
            std::cmp::Ordering::Greater => any_greater = true,
            std::cmp::Ordering::Equal => {}
        }
    }
    match (any_less, any_greater) {
        (false, false) => CheckpointOrder::Equal,
        (true, false) => CheckpointOrder::Before,
        (false, true) => CheckpointOrder::After,
        (true, true) => CheckpointOrder::Incomparable,
    }
}

/// Owns and advances a snapshot's per-table cursor vector.
///
/// Ownership: the durable sink holds one `SnapshotVector` per active snapshot
/// generation. It is initialized with the **full target table set** (all cursors
/// at 0) so there are never "missing" components; per-table progress is merged
/// monotonically (max), so parallel-table updates join into a single monotonic
/// vector. Each emitted batch takes the **complete** current vector as its
/// proposed watermark (never inferred from just the last event), which therefore
/// dominates every position the batch delivered. On restart the vector is rebuilt
/// from HEAD's watermark via [`SnapshotVector::from_watermark`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotVector {
    generation: u64,
    completed: bool,
    cursors: BTreeMap<String, SnapshotCursor>,
}

impl SnapshotVector {
    /// Start a generation over `tables`, each cursor at its kind's minimum, so the
    /// key set (and every cursor kind) is fixed from the first batch.
    pub fn new(generation: u64, tables: &[(String, CursorKind)]) -> Self {
        Self {
            generation,
            completed: false,
            cursors: tables.iter().map(|(t, k)| (t.clone(), k.min())).collect(),
        }
    }

    /// Merge per-table progress monotonically. A cursor never moves backward;
    /// an unknown table, or one whose cursor kind changed, is ignored (the target
    /// set and each kind are fixed at construction).
    pub fn observe(&mut self, table: &str, cursor: SnapshotCursor) {
        if let Some(c) = self.cursors.get_mut(table) {
            if c.kind() == cursor.kind() && cursor > *c {
                *c = cursor;
            }
        }
    }

    /// Mark the generation durably complete (permits the snapshot->CDC order).
    pub fn mark_completed(&mut self) {
        self.completed = true;
    }

    pub fn completed(&self) -> bool {
        self.completed
    }

    /// The complete current position, for use as a batch's proposed watermark.
    pub fn to_pos(&self) -> WmPos {
        WmPos::Snapshot {
            generation: self.generation,
            completed: self.completed,
            table_cursors: self.cursors.clone(),
        }
    }

    /// The full watermark (position + lineage) for a batch.
    pub fn watermark(&self, lineage: PersistedLineage) -> DurableWatermark {
        DurableWatermark::new(lineage, self.to_pos())
    }

    /// Rebuild from a stored watermark (restart survival).
    pub fn from_watermark(w: &DurableWatermark) -> Option<Self> {
        match &w.pos {
            WmPos::Snapshot {
                generation,
                completed,
                table_cursors,
            } => Some(Self {
                generation: *generation,
                completed: *completed,
                cursors: table_cursors.clone(),
            }),
            _ => None,
        }
    }
}

/// The canonical identity of a watermark (see
/// [`CheckpointComparator::identity`]): the parsed watermark, its GTID set
/// canonicalized, serialized as key-sorted compact JSON. Never the raw bytes
/// or a debug rendering.
pub fn watermark_identity(
    raw: &[u8],
) -> Option<deltaforge_core::WatermarkIdentity> {
    let mut w = DurableWatermark::parse(raw)?;
    match &mut w.pos {
        WmPos::MysqlGtid { gtid_set } => {
            *gtid_set = GtidSet::parse(gtid_set)?.to_string();
        }
        WmPos::MysqlSnapshotProgress {
            anchor, gtid_set, ..
        } => {
            *anchor = GtidSet::parse(anchor)?.to_string();
            *gtid_set = GtidSet::parse(gtid_set)?.to_string();
        }
        WmPos::MysqlJob { gtid_set, .. } => {
            *gtid_set = GtidSet::parse(gtid_set)?.to_string();
        }
        WmPos::MariadbGtid { position }
        | WmPos::MariadbJob { position, .. } => {
            *position = mariadb_canonical(position)?;
        }
        WmPos::MariadbSnapshotProgress {
            anchor, position, ..
        } => {
            *anchor = mariadb_canonical(anchor)?;
            *position = mariadb_canonical(position)?;
        }
        // Numbers only: already canonical.
        WmPos::MongodbStream { .. }
        | WmPos::MongodbSnapshotProgress { .. }
        | WmPos::MongodbJob { .. } => {}
        _ => {}
    }
    let (kind, summary) = match &w.pos {
        WmPos::PgLsn { lsn, tx_id, .. } => (
            "pg_lsn",
            format!("lsn {:X}/{:X} tx {tx_id:?}", lsn >> 32, lsn & 0xffff_ffff),
        ),
        WmPos::MysqlGtid { gtid_set } => {
            ("mysql_gtid", format!("gtid_set {gtid_set}"))
        }
        WmPos::MysqlBinlog {
            file_base,
            file_index,
            pos,
        } => (
            "mysql_binlog",
            format!("{file_base}.{file_index:06} pos {pos}"),
        ),
        WmPos::Snapshot {
            generation,
            completed,
            ..
        } => (
            "snapshot",
            format!("generation {generation} completed {completed}"),
        ),
        WmPos::SnapshotSeq {
            snapshot_chain,
            generation,
            seq,
            completed,
        } => (
            "snapshot_seq",
            format!(
                "chain {snapshot_chain} generation {generation} seq {seq} completed {completed}"
            ),
        ),
        WmPos::SnapshotGenerationAdopted {
            snapshot_chain,
            generation,
            ..
        } => (
            "snapshot_generation_adopted",
            format!("chain {snapshot_chain} generation {generation}"),
        ),
        WmPos::MysqlSnapshotProgress {
            snapshot_chain,
            generation,
            gtid_set,
            seq,
            completed,
            ..
        } => (
            "mysql_snapshot_progress",
            format!(
                "chain {snapshot_chain} generation {generation} gtid_set \
                 {gtid_set} seq {seq} completed {completed}"
            ),
        ),
        WmPos::MysqlJob {
            gtid_set,
            job,
            seq,
            done,
        } => (
            "mysql_job",
            format!("job {job} gtid_set {gtid_set} seq {seq} done {done}"),
        ),
        WmPos::MariadbGtid { position } => {
            ("mariadb_gtid", format!("position {position}"))
        }
        WmPos::MongodbStream { cluster_time, seq } => (
            "mongodb_stream",
            format!(
                "cluster_time {}.{} seq {seq}",
                cluster_time.0, cluster_time.1
            ),
        ),
        WmPos::MongodbSnapshotProgress {
            snapshot_chain,
            generation,
            cluster_time,
            seq_in_time,
            seq,
            completed,
            ..
        } => (
            "mongodb_snapshot_progress",
            format!(
                "chain {snapshot_chain} generation {generation} cluster_time \
                 {}.{} seq_in_time {seq_in_time} seq {seq} completed {completed}",
                cluster_time.0, cluster_time.1
            ),
        ),
        WmPos::MongodbJob {
            cluster_time,
            seq_in_time,
            job,
            seq,
            done,
        } => (
            "mongodb_job",
            format!(
                "job {job} cluster_time {}.{} seq_in_time {seq_in_time} seq \
                 {seq} done {done}",
                cluster_time.0, cluster_time.1
            ),
        ),
        WmPos::MariadbSnapshotProgress {
            snapshot_chain,
            generation,
            position,
            seq,
            completed,
            ..
        } => (
            "mariadb_snapshot_progress",
            format!(
                "chain {snapshot_chain} generation {generation} position \
                 {position} seq {seq} completed {completed}"
            ),
        ),
        WmPos::MariadbJob {
            position,
            job,
            seq,
            done,
        } => (
            "mariadb_job",
            format!("job {job} position {position} seq {seq} done {done}"),
        ),
        WmPos::PgJob {
            lsn,
            job,
            seq,
            done,
        } => (
            "pg_job",
            format!(
                "job {job} lsn {:X}/{:X} seq {seq} done {done}",
                lsn >> 32,
                lsn & 0xffff_ffff
            ),
        ),
        WmPos::PgSnapshotProgress {
            snapshot_chain,
            generation,
            lsn,
            seq,
            completed,
            ..
        } => (
            "pg_snapshot_progress",
            format!(
                "chain {snapshot_chain} generation {generation} lsn {:X}/{:X} \
                 seq {seq} completed {completed}",
                lsn >> 32,
                lsn & 0xffff_ffff
            ),
        ),
    };
    let canonical = deltaforge_core::canonical_json::canonical_json_bytes(
        &serde_json::to_value(&w).ok()?,
    );
    Some(deltaforge_core::WatermarkIdentity {
        kind,
        canonical,
        summary,
    })
}

/// A MariaDB GTID position's canonical text (domains in order).
fn mariadb_canonical(text: &str) -> Option<String> {
    crate::mariadb::gtid_position::MariadbGtidPosition::parse(text)
        .ok()
        .map(|p| p.to_string())
}

/// [`CheckpointComparator`] over serialized [`DurableWatermark`] bytes. Unparseable
/// input on either side is `Incomparable` (fail closed).
pub struct SourceCheckpointComparator;

impl CheckpointComparator for SourceCheckpointComparator {
    fn identity(
        &self,
        raw: &[u8],
    ) -> Option<deltaforge_core::WatermarkIdentity> {
        watermark_identity(raw)
    }

    fn order(&self, proposed: &[u8], reference: &[u8]) -> CheckpointOrder {
        match (
            DurableWatermark::parse(proposed),
            DurableWatermark::parse(reference),
        ) {
            (Some(a), Some(b)) => order(&a, &b),
            _ => CheckpointOrder::Incomparable,
        }
    }

    fn generation_start(
        &self,
        prev: Option<&[u8]>,
        start: &[u8],
    ) -> (StartDecision, Option<Vec<u8>>) {
        let Some(template) = DurableWatermark::parse(start) else {
            return (StartDecision::Refuse, None);
        };
        let WmPos::SnapshotGenerationAdopted {
            snapshot_chain,
            generation,
            legacy_through,
            ..
        } = &template.pos
        else {
            return (StartDecision::Refuse, None);
        };
        let prev_wm = match prev {
            None => None,
            Some(raw) => match DurableWatermark::parse(raw) {
                Some(w) => Some(w),
                None => return (StartDecision::Refuse, None),
            },
        };
        match generation_start(
            prev_wm.as_ref(),
            &template.lineage,
            snapshot_chain,
            *generation,
            *legacy_through,
        ) {
            StartDecision::Move => {
                let recorded = DurableWatermark::new(
                    template.lineage.clone(),
                    WmPos::SnapshotGenerationAdopted {
                        snapshot_chain: snapshot_chain.clone(),
                        generation: *generation,
                        replaced_digest: watermark_digest(prev),
                        legacy_through: *legacy_through,
                    },
                );
                (StartDecision::Move, Some(recorded.to_bytes()))
            }
            other => (other, None),
        }
    }

    fn start_follows(&self, prev: Option<&[u8]>, next: &[u8]) -> bool {
        let Some(next) = DurableWatermark::parse(next) else {
            return false;
        };
        let WmPos::SnapshotGenerationAdopted {
            snapshot_chain,
            generation,
            replaced_digest,
            legacy_through,
        } = &next.pos
        else {
            return false;
        };
        let prev_wm = match prev {
            None => None,
            Some(raw) => match DurableWatermark::parse(raw) {
                Some(w) => Some(w),
                None => return false,
            },
        };
        *replaced_digest == watermark_digest(prev)
            && generation_start(
                prev_wm.as_ref(),
                &next.lineage,
                snapshot_chain,
                *generation,
                *legacy_through,
            ) == StartDecision::Move
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mysql::MySqlCheckpoint;
    use crate::postgres::PostgresCheckpoint;

    // ── canonical identity (bounded S3 keys) ──────────────────────────────

    const U1: &str = "3e11fa47-71ca-11e1-9e33-c80aa9429562";
    const U2: &str = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee";

    fn gtid_raw(set: &str) -> Vec<u8> {
        DurableWatermark::mysql_gtid_commit(
            PersistedLineage::MysqlGtid {
                source_uuid: [7; 16],
            },
            set.to_string(),
        )
        .to_bytes()
    }

    fn id(raw: &[u8]) -> deltaforge_core::WatermarkIdentity {
        watermark_identity(raw).expect("an identity")
    }

    /// One logical GTID set, however written, has one identity: UUID case
    /// and order, interval splitting and whitespace do not change it.
    #[test]
    fn a_logical_gtid_set_has_one_identity() {
        let canonical = id(&gtid_raw(&format!("{U1}:1-5:7,{U2}:1-3")));
        for written in [
            format!("{U2}:1-3,{U1}:1-5:7"),
            format!("{}:1-2:3-5:7,{U2}:1:2-3", U1.to_uppercase()),
            format!(" {U1}:1-5:7 , {U2}:1-3 "),
            format!("{U1}:1-3,{U2}:1-3,{U1}:4-5:7"),
        ] {
            assert_eq!(id(&gtid_raw(&written)), canonical, "{written}");
        }
        assert_eq!(canonical.kind, "mysql_gtid");
        // The encoding of the watermark itself does not matter either.
        let raw = gtid_raw(&format!("{U1}:1-5:7,{U2}:1-3"));
        let mut v: serde_json::Value = serde_json::from_slice(&raw).unwrap();
        let reordered = {
            let obj = v.as_object_mut().unwrap();
            let mut out = serde_json::Map::new();
            for k in ["pos", "lineage", "version"] {
                out.insert(k.to_string(), obj.remove(k).unwrap());
            }
            serde_json::to_vec_pretty(&serde_json::Value::Object(out)).unwrap()
        };
        assert_ne!(reordered, raw);
        assert_eq!(id(&reordered), canonical);
    }

    /// Different positions have different identities, across GTID sets,
    /// lineages, binlog coordinates and LSNs, and across position types.
    #[test]
    fn different_positions_have_different_identities() {
        let mysql = |n: u32| {
            DurableWatermark::mysql_binlog_commit(
                PersistedLineage::MysqlServer {
                    server_id: 1,
                    file: "mysql-bin.000001".into(),
                },
                &format!("mysql-bin.{n:06}"),
                4,
            )
            .unwrap()
            .to_bytes()
        };
        let pos = |p: u64| {
            DurableWatermark::mysql_binlog_commit(
                PersistedLineage::MysqlServer {
                    server_id: 1,
                    file: "mysql-bin.000001".into(),
                },
                "mysql-bin.000001",
                p,
            )
            .unwrap()
            .to_bytes()
        };
        let pg =
            |lsn: u64| DurableWatermark::pg_commit(42, lsn, None).to_bytes();
        let other_lineage = DurableWatermark::mysql_gtid_commit(
            PersistedLineage::MysqlGtid {
                source_uuid: [8; 16],
            },
            format!("{U1}:1-5"),
        )
        .to_bytes();
        let all = [
            gtid_raw(&format!("{U1}:1-5")),
            gtid_raw(&format!("{U1}:1-6")),
            gtid_raw(&format!("{U1}:1-5,{U2}:1")),
            other_lineage,
            mysql(1),
            mysql(2),
            pos(5),
            pos(6),
            pg(0x1_0000_0000),
            pg(0x1_0000_0001),
            DurableWatermark::pg_commit(43, 0x1_0000_0000, None).to_bytes(),
        ];
        let ids: Vec<_> = all.iter().map(|w| id(w)).collect();
        for (i, a) in ids.iter().enumerate() {
            for b in &ids[i + 1..] {
                assert_ne!(a, b);
            }
        }
        let kinds: Vec<&str> = ids.iter().map(|i| i.kind).collect();
        assert_eq!(&kinds[..4], ["mysql_gtid"; 4]);
        assert_eq!(&kinds[4..8], ["mysql_binlog"; 4]);
        assert_eq!(&kinds[8..], ["pg_lsn"; 3]);
    }

    /// Anything that is not a parseable watermark has no identity (the sink
    /// refuses to publish it).
    #[test]
    fn unparseable_watermarks_have_no_identity() {
        assert!(watermark_identity(b"not json").is_none());
        assert!(watermark_identity(b"{}").is_none());
        assert!(watermark_identity(&gtid_raw("not-a-gtid-set:x")).is_none());
        let mut v: serde_json::Value =
            serde_json::from_slice(&gtid_raw(&format!("{U1}:1"))).unwrap();
        v["version"] = 99.into();
        assert!(watermark_identity(&serde_json::to_vec(&v).unwrap()).is_none());
    }

    fn pg_lineage(id: u64) -> PersistedLineage {
        PersistedLineage::Postgres {
            system_identifier: id,
        }
    }
    fn gtid_lineage(uuid: [u8; 16]) -> PersistedLineage {
        PersistedLineage::MysqlGtid { source_uuid: uuid }
    }
    fn server_lineage(id: u32) -> PersistedLineage {
        PersistedLineage::MysqlServer {
            server_id: id,
            file: "mysql-bin.000001".into(),
        }
    }

    fn ord(a: &DurableWatermark, b: &DurableWatermark) -> CheckpointOrder {
        // Exercise the full serialize -> parse -> compare path (real HEAD bytes).
        SourceCheckpointComparator.order(&a.to_bytes(), &b.to_bytes())
    }

    // ── PostgreSQL, from real PostgresCheckpoint serialization ──────────────

    fn pg_wm(
        sysid: u64,
        lsn: &str,
        tx: Option<u32>,
        commit: bool,
    ) -> DurableWatermark {
        // Prove we can build from the production checkpoint format.
        let cp = PostgresCheckpoint {
            lsn: lsn.to_string(),
            tx_id: tx,
            timeline: None,
            chain: None,
            transition: None,
            ..Default::default()
        };
        let raw = serde_json::to_vec(&cp).unwrap();
        let parsed: PostgresCheckpoint = serde_json::from_slice(&raw).unwrap();
        DurableWatermark::new(
            pg_lineage(sysid),
            WmPos::PgLsn {
                lsn: parse_lsn(&parsed.lsn).unwrap(),
                commit_boundary: commit,
                tx_id: parsed.tx_id,
            },
        )
    }

    #[test]
    fn pg_same_lineage_before_equal_after() {
        let a = pg_wm(1, "0/100", Some(5), true);
        let b = pg_wm(1, "0/200", Some(6), true);
        assert_eq!(ord(&a, &b), CheckpointOrder::Before);
        assert_eq!(ord(&b, &a), CheckpointOrder::After);
        assert_eq!(ord(&a, &a), CheckpointOrder::Equal);
    }

    #[test]
    fn pg_different_system_identifier_is_incomparable() {
        let a = pg_wm(1, "0/200", Some(5), true);
        let b = pg_wm(2, "0/100", Some(5), true);
        assert_eq!(ord(&a, &b), CheckpointOrder::Incomparable);
    }

    #[test]
    fn pg_same_lsn_conflicting_tx_is_incomparable() {
        let a = pg_wm(1, "0/100", Some(5), true);
        let b = pg_wm(1, "0/100", Some(6), true);
        assert_eq!(ord(&a, &b), CheckpointOrder::Incomparable);
    }

    #[test]
    fn pg_non_commit_boundary_is_incomparable() {
        let a = pg_wm(1, "0/100", Some(5), false);
        let b = pg_wm(1, "0/200", Some(6), true);
        assert_eq!(ord(&a, &b), CheckpointOrder::Incomparable);
    }

    #[test]
    fn pg_lsn_parses_high_and_low_words() {
        assert_eq!(parse_lsn("1/0"), Some(1u64 << 32));
        assert_eq!(parse_lsn("0/16B2C50"), Some(0x16B2C50));
        assert!(parse_lsn("garbage").is_none());
    }

    // ── MySQL GTID, from real MySqlCheckpoint serialization ─────────────────

    fn gtid_wm(uuid: [u8; 16], set: &str) -> DurableWatermark {
        let cp = MySqlCheckpoint {
            file: "mysql-bin.000001".into(),
            pos: 0,
            gtid_set: Some(set.to_string()),
            lineage: None,
            snapshot_completed: None,
            snapshot_chain: None,
            commit_version: None,
        };
        let raw = serde_json::to_vec(&cp).unwrap();
        let parsed: MySqlCheckpoint = serde_json::from_slice(&raw).unwrap();
        DurableWatermark::new(
            gtid_lineage(uuid),
            WmPos::MysqlGtid {
                gtid_set: parsed.gtid_set.unwrap(),
            },
        )
    }

    #[test]
    fn mysql_gtid_subset_superset_divergent() {
        let u = [1u8; 16];
        let uuid = "3E11FA47-71CA-11E1-9E33-C80AA9429562";
        let sub = gtid_wm(u, &format!("{uuid}:1-5"));
        let sup = gtid_wm(u, &format!("{uuid}:1-10"));
        assert_eq!(ord(&sub, &sup), CheckpointOrder::Before);
        assert_eq!(ord(&sup, &sub), CheckpointOrder::After);
        assert_eq!(ord(&sub, &sub), CheckpointOrder::Equal);

        // Divergent: neither is a subset of the other.
        let d1 = gtid_wm(u, &format!("{uuid}:1-5"));
        let d2 = gtid_wm(u, &format!("{uuid}:3-8"));
        // 1-5 vs 3-8: 1,2 not in d2; 6,7,8 not in d1 -> divergent.
        assert_eq!(ord(&d1, &d2), CheckpointOrder::Incomparable);
    }

    #[test]
    fn mysql_gtid_multi_source_inclusion() {
        let u = [2u8; 16];
        let a = "AAAAAAAA-0000-0000-0000-000000000000";
        let b = "BBBBBBBB-0000-0000-0000-000000000000";
        let small = gtid_wm(u, &format!("{a}:1-5,{b}:1-2"));
        let big = gtid_wm(u, &format!("{a}:1-5,{b}:1-4"));
        assert_eq!(ord(&small, &big), CheckpointOrder::Before);
    }

    #[test]
    fn mysql_gtid_contiguous_intervals_merge() {
        // "1-5:6-10" must be treated as 1-10.
        let m = GtidSet::parse("u:1-5:6-10").unwrap();
        assert_eq!(m.to_string(), "u:1-10");
    }

    // ── MySQL non-GTID binlog ───────────────────────────────────────────────

    fn binlog_wm(server: u32, file: &str, pos: u64) -> DurableWatermark {
        let (base, index) = binlog_file_parts(file).unwrap();
        DurableWatermark::new(
            server_lineage(server),
            WmPos::MysqlBinlog {
                file_base: base,
                file_index: index,
                pos,
            },
        )
    }

    #[test]
    fn binlog_rotation_9_to_10_is_after_not_lexical() {
        let f9 = binlog_wm(1, "mysql-bin.000009", 900);
        let f10 = binlog_wm(1, "mysql-bin.000010", 4);
        // Lexically "000009" > "000010" is false, but numerically 9 < 10, and a
        // later file outranks a higher position in an earlier file.
        assert_eq!(ord(&f9, &f10), CheckpointOrder::Before);
        assert_eq!(ord(&f10, &f9), CheckpointOrder::After);
    }

    #[test]
    fn binlog_same_file_compares_position() {
        let a = binlog_wm(1, "mysql-bin.000004", 100);
        let b = binlog_wm(1, "mysql-bin.000004", 200);
        assert_eq!(ord(&a, &b), CheckpointOrder::Before);
    }

    #[test]
    fn binlog_different_server_lineage_is_incomparable() {
        let a = binlog_wm(1, "mysql-bin.000010", 4);
        let b = binlog_wm(2, "mysql-bin.000001", 4);
        assert_eq!(ord(&a, &b), CheckpointOrder::Incomparable);
    }

    // ── Snapshot (vector) ───────────────────────────────────────────────────

    fn snap(
        generation: u64,
        completed: bool,
        cursors: &[(&str, u64)],
    ) -> DurableWatermark {
        snap_typed(
            generation,
            completed,
            &cursors
                .iter()
                .map(|(t, c)| (*t, SnapshotCursor::Unsigned(*c)))
                .collect::<Vec<_>>(),
        )
    }

    fn snap_typed(
        generation: u64,
        completed: bool,
        cursors: &[(&str, SnapshotCursor)],
    ) -> DurableWatermark {
        DurableWatermark::new(
            pg_lineage(1),
            WmPos::Snapshot {
                generation,
                completed,
                table_cursors: cursors
                    .iter()
                    .map(|(t, c)| (t.to_string(), *c))
                    .collect(),
            },
        )
    }

    #[test]
    fn snapshot_single_table_progress_orders() {
        let a = snap(1, false, &[("orders", 100)]);
        let b = snap(1, false, &[("orders", 200)]);
        assert_eq!(ord(&a, &b), CheckpointOrder::Before);
    }

    #[test]
    fn snapshot_parallel_tables_advancing_together_orders() {
        let a = snap(1, false, &[("orders", 100), ("users", 50)]);
        let b = snap(1, false, &[("orders", 200), ("users", 80)]);
        assert_eq!(ord(&a, &b), CheckpointOrder::Before);
    }

    #[test]
    fn snapshot_concurrent_cursors_are_incomparable() {
        // orders ahead in a, users ahead in b -> neither before nor after.
        let a = snap(1, false, &[("orders", 200), ("users", 50)]);
        let b = snap(1, false, &[("orders", 100), ("users", 80)]);
        assert_eq!(ord(&a, &b), CheckpointOrder::Incomparable);
    }

    #[test]
    fn snapshot_higher_generation_supersedes_only_when_prior_completed() {
        let g1_done = snap(1, true, &[("orders", 500)]);
        let g2 = snap(2, false, &[("orders", 10)]);
        assert_eq!(ord(&g1_done, &g2), CheckpointOrder::Before);
        assert_eq!(ord(&g2, &g1_done), CheckpointOrder::After);

        // Prior generation NOT completed -> not ordered.
        let g1_partial = snap(1, false, &[("orders", 500)]);
        assert_eq!(ord(&g1_partial, &g2), CheckpointOrder::Incomparable);
    }

    #[test]
    fn snapshot_completed_precedes_cdc_same_lineage() {
        let done = snap(1, true, &[("orders", 500)]);
        let cdc = pg_wm(1, "0/300", Some(9), true);
        assert_eq!(ord(&done, &cdc), CheckpointOrder::Before);
        assert_eq!(ord(&cdc, &done), CheckpointOrder::After);

        // Incomplete snapshot is not ordered against CDC.
        let partial = snap(1, false, &[("orders", 500)]);
        assert_eq!(ord(&partial, &cdc), CheckpointOrder::Incomparable);
    }

    // ── Malformed / version / lineage / cross-variant fail-closed ───────────

    #[test]
    fn malformed_or_unknown_version_is_incomparable() {
        let good = pg_wm(1, "0/100", Some(1), true);
        // Not JSON at all.
        assert_eq!(
            SourceCheckpointComparator.order(b"not json", &good.to_bytes()),
            CheckpointOrder::Incomparable
        );
        // Unknown version.
        let mut bumped = good.clone();
        bumped.version = 999;
        assert_eq!(
            SourceCheckpointComparator
                .order(&serde_json::to_vec(&bumped).unwrap(), &good.to_bytes()),
            CheckpointOrder::Incomparable
        );
    }

    #[test]
    fn old_format_without_lineage_is_incomparable() {
        // A legacy watermark that is just the raw source checkpoint (no lineage,
        // no version) must not parse as a DurableWatermark.
        let legacy = serde_json::to_vec(&PostgresCheckpoint {
            lsn: "0/100".into(),
            tx_id: Some(1),
            timeline: None,
            chain: None,
            transition: None,
            ..Default::default()
        })
        .unwrap();
        let good = pg_wm(1, "0/200", Some(2), true);
        assert_eq!(
            SourceCheckpointComparator.order(&legacy, &good.to_bytes()),
            CheckpointOrder::Incomparable
        );
    }

    #[test]
    fn cross_variant_pg_vs_incomplete_snapshot_is_incomparable() {
        // A CDC position and an INCOMPLETE snapshot of the same lineage are not
        // ordered (only a completed snapshot precedes CDC).
        let cdc = DurableWatermark::new(
            pg_lineage(1),
            WmPos::PgLsn {
                lsn: 10,
                commit_boundary: true,
                tx_id: None,
            },
        );
        let partial = snap(1, false, &[("orders", 10)]);
        assert_eq!(ord(&cdc, &partial), CheckpointOrder::Incomparable);
        assert_eq!(ord(&partial, &cdc), CheckpointOrder::Incomparable);
    }

    #[test]
    fn binlog_different_file_base_is_incomparable() {
        // Same server id, same index, but a differently-named binlog: not the
        // same coordinate space.
        let (b1, i1) = binlog_file_parts("mysql-bin.000009").unwrap();
        let (b2, i2) = binlog_file_parts("binlog.000009").unwrap();
        let a = DurableWatermark::new(
            server_lineage(1),
            WmPos::MysqlBinlog {
                file_base: b1,
                file_index: i1,
                pos: 4,
            },
        );
        let b = DurableWatermark::new(
            server_lineage(1),
            WmPos::MysqlBinlog {
                file_base: b2,
                file_index: i2,
                pos: 4,
            },
        );
        assert_eq!(ord(&a, &b), CheckpointOrder::Incomparable);
    }

    // ── SnapshotVector construction / restart / dominance ───────────────────

    fn ucursor(v: u64) -> SnapshotCursor {
        SnapshotCursor::Unsigned(v)
    }
    fn utables(names: &[&str]) -> Vec<(String, CursorKind)> {
        names
            .iter()
            .map(|t| (t.to_string(), CursorKind::Unsigned))
            .collect()
    }

    #[test]
    fn snapshot_vector_merges_progress_monotonically() {
        let mut v = SnapshotVector::new(1, &utables(&["orders", "users"]));
        v.observe("orders", ucursor(100));
        v.observe("users", ucursor(50));
        // A late/out-of-order lower cursor must NOT move it backward.
        v.observe("orders", ucursor(30));
        v.observe("orders", ucursor(150));
        // Unknown table is ignored (fixed target set).
        v.observe("audit", ucursor(999));
        match v.to_pos() {
            WmPos::Snapshot { table_cursors, .. } => {
                assert_eq!(table_cursors.get("orders"), Some(&ucursor(150)));
                assert_eq!(table_cursors.get("users"), Some(&ucursor(50)));
                assert!(!table_cursors.contains_key("audit"));
            }
            _ => panic!("expected snapshot"),
        }
    }

    #[test]
    fn snapshot_vector_merges_signed_cursors_including_negatives() {
        // Signed PK cursors: a negative value is below a positive one, and the
        // monotonic merge keeps the greater (never a u64-cast reordering).
        let mut v = SnapshotVector::new(
            1,
            &[("orders".to_string(), CursorKind::Signed)],
        );
        v.observe("orders", SnapshotCursor::Signed(-100));
        v.observe("orders", SnapshotCursor::Signed(-5));
        // A lower (more negative) cursor must not move it backward.
        v.observe("orders", SnapshotCursor::Signed(-50));
        // A different-kind observation for the table is ignored (no domain mix).
        v.observe("orders", SnapshotCursor::Unsigned(1_000_000));
        match v.to_pos() {
            WmPos::Snapshot { table_cursors, .. } => {
                assert_eq!(
                    table_cursors.get("orders"),
                    Some(&SnapshotCursor::Signed(-5))
                );
            }
            _ => panic!("expected snapshot"),
        }
    }

    #[test]
    fn snapshot_vector_batches_are_ordered_and_dominate() {
        let mut v = SnapshotVector::new(1, &utables(&["orders", "users"]));
        v.observe("orders", ucursor(100));
        v.observe("users", ucursor(40));
        let earlier = v.watermark(pg_lineage(1));
        // Parallel-table updates join into one monotonic vector.
        v.observe("users", ucursor(90));
        v.observe("orders", ucursor(250));
        let later = v.watermark(pg_lineage(1));

        assert_eq!(ord(&earlier, &later), CheckpointOrder::Before);
        assert_eq!(ord(&later, &earlier), CheckpointOrder::After);
        // A dominated (earlier) batch's components are all <= the later vector.
        if let (
            WmPos::Snapshot {
                table_cursors: e, ..
            },
            WmPos::Snapshot {
                table_cursors: l, ..
            },
        ) = (earlier.pos, later.pos)
        {
            for (t, ec) in &e {
                assert!(ec <= l.get(t).unwrap());
            }
        }
    }

    #[test]
    fn snapshot_vector_survives_restart_via_head() {
        let mut v = SnapshotVector::new(3, &utables(&["orders", "users"]));
        v.observe("orders", ucursor(100));
        v.observe("users", ucursor(200));
        v.mark_completed();
        let stored = v.watermark(pg_lineage(1)).to_bytes();

        // Restart: rebuild from the stored watermark bytes.
        let parsed = DurableWatermark::parse(&stored).unwrap();
        let restored = SnapshotVector::from_watermark(&parsed).unwrap();
        assert_eq!(restored, v);
        assert!(restored.completed());
        // Same position compares Equal to the original.
        assert_eq!(
            ord(
                &restored.watermark(pg_lineage(1)),
                &v.watermark(pg_lineage(1))
            ),
            CheckpointOrder::Equal
        );
    }

    #[test]
    fn snapshot_vectors_over_different_table_sets_are_incomparable() {
        // A lifecycle change (table set differs) must not be forced into an
        // order by defaulting missing components to zero.
        let a = snap(1, false, &[("orders", 100)]);
        let b = snap(1, false, &[("orders", 100), ("users", 0)]);
        assert_eq!(ord(&a, &b), CheckpointOrder::Incomparable);
    }

    #[test]
    fn s3_head_ahead_source_replay_is_skippable_per_sink() {
        // Ownership boundary: the source replays from its OWN progress (re-emitting
        // a lower cursor); each sink recovers its own HEAD independently and its
        // comparator decides skip-vs-apply. The SAME source replay is Before one
        // sink's ahead HEAD (that sink skips - no regression, no duplicate durable
        // write) and After a behind sink's HEAD (that sink applies it). The source
        // is never fast-forwarded to any sink's HEAD.
        let replay = snap(1, false, &[("orders", 100)]);
        let s3_ahead = snap(1, false, &[("orders", 500)]);
        let other_behind = snap(1, false, &[("orders", 50)]);
        assert_eq!(ord(&replay, &s3_ahead), CheckpointOrder::Before);
        assert_eq!(ord(&replay, &other_behind), CheckpointOrder::After);
        // Equal HEAD is also skippable (Before/Equal both let the sink skip).
        let s3_equal = snap(1, false, &[("orders", 100)]);
        assert_eq!(ord(&replay, &s3_equal), CheckpointOrder::Equal);
    }

    #[test]
    fn snapshot_signed_cursors_order_negatives_correctly() {
        use SnapshotCursor::Signed;
        // -100 precedes -5 precedes 10: signed order, never a u64 cast.
        let a = snap_typed(1, false, &[("orders", Signed(-100))]);
        let b = snap_typed(1, false, &[("orders", Signed(-5))]);
        let c = snap_typed(1, false, &[("orders", Signed(10))]);
        assert_eq!(ord(&a, &b), CheckpointOrder::Before);
        assert_eq!(ord(&b, &c), CheckpointOrder::Before);
        assert_eq!(ord(&c, &a), CheckpointOrder::After);
        assert_eq!(ord(&a, &a), CheckpointOrder::Equal);
    }

    #[test]
    fn snapshot_cursor_kind_mismatch_is_incomparable() {
        // Same table, same numeric value, different cursor domain (a schema /
        // PK-type change) must never be ordered.
        let signed =
            snap_typed(1, false, &[("orders", SnapshotCursor::Signed(5))]);
        let unsigned =
            snap_typed(1, false, &[("orders", SnapshotCursor::Unsigned(5))]);
        assert_eq!(ord(&signed, &unsigned), CheckpointOrder::Incomparable);
        let ctid =
            snap_typed(1, false, &[("orders", SnapshotCursor::CtidBlock(5))]);
        assert_eq!(ord(&unsigned, &ctid), CheckpointOrder::Incomparable);
    }

    // ── CDC commit-watermark constructors ───────────────────────────────────

    #[test]
    fn pg_commit_watermark_uses_end_lsn_and_orders() {
        let earlier = DurableWatermark::pg_commit(42, 0x100, Some(5));
        let later = DurableWatermark::pg_commit(42, 0x200, Some(6));
        // Both are commit-boundary; earlier end_lsn precedes later.
        assert_eq!(ord(&earlier, &later), CheckpointOrder::Before);
        match earlier.pos {
            WmPos::PgLsn {
                lsn,
                commit_boundary,
                tx_id,
            } => {
                assert_eq!(lsn, 0x100);
                assert!(commit_boundary);
                assert_eq!(tx_id, Some(5));
            }
            _ => panic!("expected PgLsn"),
        }
    }

    #[test]
    fn mysql_gtid_commit_watermark_uses_accumulated_set() {
        let uuid = "3E11FA47-71CA-11E1-9E33-C80AA9429562";
        let small = DurableWatermark::mysql_gtid_commit(
            gtid_lineage([1; 16]),
            format!("{uuid}:1-5"),
        );
        let big = DurableWatermark::mysql_gtid_commit(
            gtid_lineage([1; 16]),
            format!("{uuid}:1-9"),
        );
        assert_eq!(ord(&small, &big), CheckpointOrder::Before);
        match small.pos {
            WmPos::MysqlGtid { gtid_set } => {
                assert_eq!(gtid_set, format!("{uuid}:1-5"));
            }
            _ => panic!("expected MysqlGtid"),
        }
    }

    #[test]
    fn mysql_binlog_commit_watermark_rotation_orders_numerically() {
        let f9 = DurableWatermark::mysql_binlog_commit(
            server_lineage(1),
            "mysql-bin.000009",
            900,
        )
        .unwrap();
        let f10 = DurableWatermark::mysql_binlog_commit(
            server_lineage(1),
            "mysql-bin.000010",
            4,
        )
        .unwrap();
        assert_eq!(ord(&f9, &f10), CheckpointOrder::Before);
        // A malformed filename yields no watermark (fail closed upstream).
        assert!(
            DurableWatermark::mysql_binlog_commit(
                server_lineage(1),
                "nodot",
                1
            )
            .is_none()
        );
    }
}

#[cfg(test)]
mod snapshot_chain_watermark_tests {
    use super::*;

    fn lineage() -> PersistedLineage {
        PersistedLineage::Postgres {
            system_identifier: 7,
        }
    }

    fn seq(chain: &str, generation: u64, seq: u64, completed: bool) -> WmPos {
        WmPos::SnapshotSeq {
            snapshot_chain: chain.into(),
            generation,
            seq,
            completed,
        }
    }

    fn start(chain: &str, generation: u64) -> WmPos {
        WmPos::SnapshotGenerationAdopted {
            snapshot_chain: chain.into(),
            generation,
            replaced_digest: "d".into(),
            legacy_through: None,
        }
    }

    fn cdc(lsn: u64) -> WmPos {
        WmPos::PgLsn {
            lsn,
            commit_boundary: true,
            tx_id: None,
        }
    }

    use CheckpointOrder::*;

    fn progress(g: u64, lsn: u64, seq: u64, completed: bool) -> WmPos {
        WmPos::PgSnapshotProgress {
            snapshot_chain: "c".into(),
            generation: g,
            anchor: 10,
            lsn,
            seq,
            completed,
        }
    }

    /// Both directions, checking antisymmetry.
    fn o(a: &WmPos, b: &WmPos) -> CheckpointOrder {
        let ab = order_positions(a, b);
        assert_eq!(order_positions(b, a), flip(ab), "antisymmetric");
        ab
    }

    #[test]
    fn chunked_progress_orders_by_stream_position_then_seq() {
        let x = progress(4, 20, 3, false);
        assert_eq!(o(&x, &progress(4, 20, 3, false)), Equal);
        assert_eq!(o(&x, &progress(4, 20, 4, false)), Before);
        assert_eq!(o(&x, &progress(4, 21, 3, false)), Before);
        assert_eq!(o(&x, &progress(4, 19, 9, false)), After);
        assert_eq!(o(&x, &progress(4, 20, 3, true)), Incomparable);
        assert_eq!(o(&x, &progress(4, 30, 4, true)), Before);
        assert_eq!(o(&x, &progress(5, 1, 0, false)), Before);
        // Another anchor of one generation, another chain.
        let other_anchor = WmPos::PgSnapshotProgress {
            snapshot_chain: "c".into(),
            generation: 4,
            anchor: 11,
            lsn: 20,
            seq: 3,
            completed: false,
        };
        assert_eq!(o(&x, &other_anchor), Incomparable);
        let other_chain = WmPos::PgSnapshotProgress {
            snapshot_chain: "d".into(),
            generation: 4,
            anchor: 10,
            lsn: 20,
            seq: 3,
            completed: false,
        };
        assert_eq!(o(&x, &other_chain), Incomparable);
    }

    #[test]
    fn chunked_progress_follows_its_start_and_precedes_cdc_after_it() {
        let x = progress(4, 20, 3, false);
        assert_eq!(o(&start("c", 4), &x), Before);
        assert_eq!(o(&start("c", 5), &x), After);
        assert_eq!(o(&start("d", 4), &x), Incomparable);
        assert_eq!(o(&seq("c", 3, 9, true), &x), Before);
        assert_eq!(o(&seq("c", 5, 0, false), &x), After);
        assert_eq!(o(&seq("c", 4, 0, false), &x), Incomparable);
        // Incomplete: CDC strictly after both the anchor and the position.
        assert_eq!(o(&x, &cdc(21)), Before);
        assert_eq!(o(&x, &cdc(20)), Incomparable);
        assert_eq!(o(&x, &cdc(5)), Incomparable);
        // The terminal: CDC after it follows, CDC before it precedes.
        let t = progress(4, 30, 4, true);
        assert_eq!(o(&t, &cdc(31)), Before);
        assert_eq!(o(&t, &cdc(30)), Incomparable);
        assert_eq!(o(&t, &cdc(25)), After);
        // A sink in progress of a generation is in it.
        let w = |pos: WmPos| DurableWatermark::new(lineage(), pos);
        assert_eq!(
            generation_start(Some(&w(x.clone())), &lineage(), "c", 4, None),
            StartDecision::Already
        );
        assert_eq!(
            generation_start(Some(&w(x)), &lineage(), "c", 5, None),
            StartDecision::Move
        );
    }

    fn job(lsn: u64, id: u64, seq: u64, done: bool) -> WmPos {
        WmPos::PgJob {
            lsn,
            job: id,
            seq,
            done,
        }
    }

    /// A table job's positions at one stream position: after an unmarked
    /// one, in publish order, its done mark last, a later job after it; a
    /// completed generation's terminal before them.
    #[test]
    fn job_watermarks_order_at_one_stream_position() {
        let o = order_positions;
        let chain = [
            cdc(10),
            job(10, 1, 1, false),
            job(10, 1, 2, false),
            job(10, 1, 2, true),
            job(10, 2, 1, false),
            cdc(11),
        ];
        for w in chain.windows(2) {
            assert_eq!(o(&w[0], &w[1]), Before, "{:?} {:?}", w[0], w[1]);
            assert_eq!(o(&w[1], &w[0]), After);
        }
        assert_eq!(o(&job(10, 1, 2, false), &job(10, 1, 2, false)), Equal);
        assert_eq!(o(&progress(4, 10, 9, true), &job(10, 1, 1, false)), Before);
        assert_eq!(o(&job(10, 1, 1, false), &progress(4, 10, 9, true)), After);
        assert_eq!(
            o(&progress(4, 10, 9, false), &job(12, 1, 1, false)),
            Incomparable
        );
        let w = DurableWatermark::new(lineage(), job(10, 1, 1, false));
        assert_eq!(w.version, WATERMARK_VERSION_PG_JOB);
        assert_eq!(DurableWatermark::parse(&w.to_bytes()), Some(w));
    }

    #[test]
    fn a_chunked_watermark_round_trips_with_its_own_version() {
        let w = DurableWatermark::new(lineage(), progress(4, 20, 3, false));
        assert_eq!(w.version, WATERMARK_VERSION_CHUNKED);
        let raw = w.to_bytes();
        assert_eq!(DurableWatermark::parse(&raw), Some(w));
        let identity = watermark_identity(&raw).unwrap();
        assert_eq!(identity.kind, "pg_snapshot_progress");
        let mut v: serde_json::Value = serde_json::from_slice(&raw).unwrap();
        v["version"] = serde_json::json!(1);
        assert_eq!(
            DurableWatermark::parse(&serde_json::to_vec(&v).unwrap()),
            None
        );
    }

    const U: &str = "3e11fa47-71ca-11e1-9e33-c80aa9429562";

    fn my_progress(g: u64, set: &str, seq: u64, completed: bool) -> WmPos {
        WmPos::MysqlSnapshotProgress {
            snapshot_chain: "c".into(),
            generation: g,
            anchor: format!("{U}:1-10"),
            gtid_set: format!("{U}:{set}"),
            seq,
            completed,
        }
    }

    fn my_cdc(set: &str) -> WmPos {
        WmPos::MysqlGtid {
            gtid_set: format!("{U}:{set}"),
        }
    }

    fn my_job(set: &str, id: u64, seq: u64, done: bool) -> WmPos {
        WmPos::MysqlJob {
            gtid_set: format!("{U}:{set}"),
            job: id,
            seq,
            done,
        }
    }

    /// A MySQL table job's positions at one executed set: after an unmarked
    /// one, in publish order, its done mark last, a later job after it; a
    /// larger set after all of them; a completed generation's terminal
    /// before them.
    #[test]
    fn mysql_job_watermarks_order_at_one_executed_set() {
        let chain = [
            my_cdc("1-10"),
            my_job("1-10", 1, 1, false),
            my_job("1-10", 1, 2, false),
            my_job("1-10", 1, 2, true),
            my_job("1-10", 2, 1, false),
            my_cdc("1-11"),
            my_job("1-12", 2, 1, false),
        ];
        for w in chain.windows(2) {
            assert_eq!(o(&w[0], &w[1]), Before, "{:?} {:?}", w[0], w[1]);
        }
        assert_eq!(
            o(&my_job("1-10", 1, 2, false), &my_job("1-10", 1, 2, false)),
            Equal
        );
        assert_eq!(
            o(
                &my_progress(4, "1-10", 9, true),
                &my_job("1-10", 1, 1, false)
            ),
            Before
        );
        assert_eq!(
            o(
                &my_progress(4, "1-10", 9, false),
                &my_job("1-12", 1, 1, false)
            ),
            Incomparable
        );
        let w = DurableWatermark::new(lineage(), my_job("1-10", 1, 1, false));
        assert_eq!(w.version, WATERMARK_VERSION_MYSQL_JOB);
        assert_eq!(DurableWatermark::parse(&w.to_bytes()), Some(w.clone()));
        assert_eq!(
            watermark_identity(&w.to_bytes()).unwrap().kind,
            "mysql_job"
        );
    }

    #[test]
    fn mysql_progress_orders_by_set_then_seq() {
        let x = my_progress(4, "1-20", 3, false);
        assert_eq!(o(&x, &my_progress(4, "1-20", 3, false)), Equal);
        assert_eq!(o(&x, &my_progress(4, "1-20", 4, false)), Before);
        assert_eq!(o(&x, &my_progress(4, "1-21", 0, false)), Before);
        assert_eq!(o(&x, &my_progress(4, "1-19", 9, false)), After);
        assert_eq!(o(&x, &my_progress(4, "1-20", 3, true)), Incomparable);
        assert_eq!(o(&x, &my_progress(5, "1-11", 0, false)), Before);
        // Sets neither containing the other: no order, whatever the seq.
        assert_eq!(
            o(
                &my_progress(4, "1-18:20", 9, false),
                &my_progress(4, "1-19", 0, false)
            ),
            Incomparable
        );
        let other_anchor = WmPos::MysqlSnapshotProgress {
            snapshot_chain: "c".into(),
            generation: 4,
            anchor: format!("{U}:1-11"),
            gtid_set: format!("{U}:1-20"),
            seq: 3,
            completed: false,
        };
        assert_eq!(o(&x, &other_anchor), Incomparable);
    }

    #[test]
    fn mysql_progress_follows_its_start_and_precedes_cdc_after_it() {
        let x = my_progress(4, "1-20", 3, false);
        assert_eq!(o(&start("c", 4), &x), Before);
        assert_eq!(o(&start("c", 5), &x), After);
        assert_eq!(o(&seq("c", 3, 9, true), &x), Before);
        assert_eq!(o(&seq("c", 4, 0, false), &x), Incomparable);
        assert_eq!(o(&x, &my_cdc("1-21")), Before);
        assert_eq!(o(&x, &my_cdc("1-20")), Incomparable);
        assert_eq!(o(&x, &my_cdc("1-5")), Incomparable);
        let t = my_progress(4, "1-30", 4, true);
        assert_eq!(o(&t, &my_cdc("1-31")), Before);
        assert_eq!(o(&t, &my_cdc("1-30")), Incomparable);
        assert_eq!(o(&t, &my_cdc("1-25")), After);
        // Another kind of position never orders against it.
        assert_eq!(o(&x, &progress(4, 20, 3, false)), Incomparable);
        let w = |pos: WmPos| DurableWatermark::new(lineage(), pos);
        assert_eq!(
            generation_start(Some(&w(x.clone())), &lineage(), "c", 4, None),
            StartDecision::Already
        );
        let raw = w(x.clone()).to_bytes();
        let parsed = DurableWatermark::parse(&raw).unwrap();
        assert_eq!(parsed.version, WATERMARK_VERSION_MYSQL_CHUNKED);
        assert_eq!(parsed.pos, x);
        assert_eq!(
            watermark_identity(&raw).unwrap().kind,
            "mysql_snapshot_progress"
        );
    }

    #[test]
    fn a_chain_orders_its_generations_and_their_publish_order() {
        assert_eq!(
            order_positions(&seq("c", 2, 5, false), &seq("c", 2, 9, false)),
            Before
        );
        assert_eq!(
            order_positions(&seq("c", 2, 9, false), &seq("c", 3, 0, false)),
            Before
        );
        assert_eq!(
            order_positions(&seq("c", 3, 0, false), &seq("c", 2, 99, true)),
            After
        );
        assert_eq!(
            order_positions(&seq("c", 2, 5, false), &seq("c", 2, 5, false)),
            Equal
        );
        // One sequence of one generation is either terminal or not.
        assert_eq!(
            order_positions(&seq("c", 2, 5, false), &seq("c", 2, 5, true)),
            Incomparable
        );
        // Different chains never order, whatever the generations.
        assert_eq!(
            order_positions(&seq("c", 2, 5, false), &seq("d", 3, 0, false)),
            Incomparable
        );
    }

    #[test]
    fn a_generation_start_precedes_its_generation_and_later_ones() {
        assert_eq!(
            order_positions(&start("c", 4), &seq("c", 4, 0, false)),
            Before
        );
        assert_eq!(
            order_positions(&start("c", 4), &seq("c", 5, 0, false)),
            Before
        );
        assert_eq!(
            order_positions(&seq("c", 3, 9, true), &start("c", 4)),
            Before
        );
        assert_eq!(order_positions(&start("c", 4), &start("c", 5)), Before);
        assert_eq!(order_positions(&start("c", 4), &start("c", 4)), Equal);
        assert_eq!(
            order_positions(&start("c", 4), &seq("d", 5, 0, false)),
            Incomparable
        );
        assert_eq!(
            order_positions(&start("c", 4), &start("d", 4)),
            Incomparable
        );
        // Never ordered against CDC or legacy: entering is a checked move.
        assert_eq!(order_positions(&start("c", 4), &cdc(10)), Incomparable);
    }

    #[test]
    fn legacy_snapshot_watermarks_never_order_against_a_chain() {
        let legacy = WmPos::Snapshot {
            generation: 3,
            completed: false,
            table_cursors: BTreeMap::new(),
        };
        for chain in [seq("c", 4, 0, false), start("c", 4)] {
            assert_eq!(order_positions(&legacy, &chain), Incomparable);
            assert_eq!(order_positions(&chain, &legacy), Incomparable);
        }
    }

    #[test]
    fn only_a_completed_chain_generation_precedes_cdc() {
        assert_eq!(order_positions(&seq("c", 2, 7, true), &cdc(10)), Before);
        assert_eq!(order_positions(&cdc(10), &seq("c", 2, 7, true)), After);
        assert_eq!(
            order_positions(&seq("c", 2, 7, false), &cdc(10)),
            Incomparable
        );
    }

    fn wm(pos: WmPos) -> DurableWatermark {
        DurableWatermark::new(lineage(), pos)
    }

    fn decide(
        prev: Option<WmPos>,
        generation: u64,
        legacy_through: Option<u64>,
    ) -> StartDecision {
        generation_start(
            prev.map(wm).as_ref(),
            &lineage(),
            "c",
            generation,
            legacy_through,
        )
    }

    use StartDecision::*;

    /// Completed `g`, then CDC, then a re-snapshot `g+1`: the HEAD moves from
    /// its CDC watermark into `g+1`, whose rows then order after it.
    #[test]
    fn a_resnapshot_after_cdc_starts_from_the_cdc_watermark() {
        assert_eq!(decide(Some(cdc(500)), 4, None), Move);
        assert_eq!(
            order_positions(&start("c", 4), &seq("c", 4, 0, false)),
            Before
        );
    }

    #[test]
    fn a_generation_starts_from_older_generations_of_its_chain_or_empty() {
        assert_eq!(decide(None, 4, None), Move);
        assert_eq!(decide(Some(seq("c", 3, 9, false)), 4, None), Move);
        assert_eq!(decide(Some(seq("c", 3, 9, true)), 4, None), Move);
        // A partial start of 3 (a crash), then 3 replaced by 4.
        assert_eq!(decide(Some(start("c", 3)), 4, None), Move);
        // Already in it: acknowledged without a move.
        assert_eq!(decide(Some(start("c", 4)), 4, None), Already);
        assert_eq!(decide(Some(seq("c", 4, 2, false)), 4, None), Already);
    }

    /// A sink already in a later generation than the one starting: the
    /// caller's control state went backwards; refused, never acknowledged.
    #[test]
    fn a_generation_never_starts_behind_a_sink() {
        assert_eq!(decide(Some(seq("c", 5, 0, false)), 4, None), Refuse);
        assert_eq!(decide(Some(seq("c", 5, 9, true)), 4, None), Refuse);
        assert_eq!(decide(Some(start("c", 5)), 4, None), Refuse);
    }

    #[test]
    fn a_generation_never_starts_from_another_chain_lineage_or_unadopted_legacy()
     {
        assert_eq!(decide(Some(seq("d", 3, 9, true)), 4, None), Refuse);
        assert_eq!(decide(Some(start("d", 3)), 4, None), Refuse);
        // CDC of a foreign lineage.
        let foreign = DurableWatermark::pg_commit(8, 500, None);
        assert_eq!(
            generation_start(Some(&foreign), &lineage(), "c", 4, None),
            Refuse
        );
        // Legacy snapshots: only those the chain adopted.
        let legacy = |g| WmPos::Snapshot {
            generation: g,
            completed: false,
            table_cursors: BTreeMap::new(),
        };
        assert_eq!(decide(Some(legacy(3)), 4, Some(3)), Move);
        assert_eq!(decide(Some(legacy(3)), 4, None), Refuse);
        assert_eq!(decide(Some(legacy(5)), 6, Some(3)), Refuse);
    }

    /// A start entry follows only the exact state its digest names, and only
    /// where the start check would move from it.
    #[test]
    fn a_start_follows_exactly_the_state_it_replaced() {
        let cmp = SourceCheckpointComparator;
        let template =
            DurableWatermark::new(lineage(), start("c", 4)).to_bytes();
        let prev = DurableWatermark::new(lineage(), cdc(500)).to_bytes();
        let (decision, recorded) = cmp.generation_start(Some(&prev), &template);
        assert_eq!(decision, Move);
        let recorded = recorded.unwrap();
        assert!(cmp.start_follows(Some(&prev), &recorded));
        // Another predecessor (even an equally valid one) is not the one it
        // replaced.
        let other = DurableWatermark::new(lineage(), cdc(501)).to_bytes();
        assert!(!cmp.start_follows(Some(&other), &recorded));
        assert!(!cmp.start_follows(None, &recorded));
        // From empty.
        let (_, from_empty) = cmp.generation_start(None, &template);
        assert!(cmp.start_follows(None, &from_empty.unwrap()));
        // A predecessor it could not have started from.
        let later =
            DurableWatermark::new(lineage(), seq("c", 5, 0, false)).to_bytes();
        assert_eq!(cmp.generation_start(Some(&later), &template).0, Refuse);
    }

    #[test]
    fn a_watermark_carries_the_version_of_its_kind() {
        let w = DurableWatermark::new(lineage(), seq("c", 1, 0, false));
        assert_eq!(w.version, WATERMARK_VERSION_SNAPSHOT_CHAIN);
        assert_eq!(DurableWatermark::parse(&w.to_bytes()), Some(w.clone()));
        // A chain position claiming version 1, or a version-1 kind claiming
        // version 2: refused.
        let mut v1 = w.clone();
        v1.version = WATERMARK_VERSION;
        assert_eq!(DurableWatermark::parse(&v1.to_bytes()), None);
        let mut cdc = DurableWatermark::pg_commit(7, 10, None);
        cdc.version = WATERMARK_VERSION_SNAPSHOT_CHAIN;
        assert_eq!(DurableWatermark::parse(&cdc.to_bytes()), None);
    }

    #[test]
    fn a_mysql_gtid_watermark_from_before_exact_sets_is_refused() {
        let w = DurableWatermark::mysql_gtid_commit(
            PersistedLineage::MysqlGtid {
                source_uuid: [7u8; 16],
            },
            "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-8:13".into(),
        );
        assert_eq!(w.version, WATERMARK_VERSION_MYSQL_GTID);
        assert_eq!(DurableWatermark::parse(&w.to_bytes()), Some(w.clone()));
        // Written by an earlier version (1): its set may over-claim.
        let mut old = w.clone();
        old.version = WATERMARK_VERSION;
        assert_eq!(DurableWatermark::parse(&old.to_bytes()), None);
        let cmp = SourceCheckpointComparator;
        assert_eq!(
            cmp.order(&old.to_bytes(), &w.to_bytes()),
            CheckpointOrder::Incomparable
        );
        // Other kinds keep version 1.
        assert_eq!(
            DurableWatermark::pg_commit(7, 10, None).version,
            WATERMARK_VERSION
        );
    }

    #[test]
    fn remembered_gtid_set_parse_is_the_parse() {
        let u = "3e11fa47-71ca-11e1-9e33-c80aa9429562";
        let w = "4e11fa47-71ca-11e1-9e33-c80aa9429562";
        let texts = [
            format!("{u}:1-5"),
            format!("{u}:1-5"),
            format!("{u}:1-7"),
            format!("{u}:1-5,{w}:1-2"),
            format!("{w}:1-2,{u}:1-5"),
            String::new(),
            "not a gtid set".to_string(),
            "not a gtid set".to_string(),
            format!("{u}:1-5:7-9"),
        ];
        // Through the memo twice (a miss, then hits): each answer is the
        // parse's, and the ordering every pair gets is the parsed one.
        for _ in 0..2 {
            for a in &texts {
                assert_eq!(
                    parsed_gtid_set(a).as_deref(),
                    GtidSet::parse(a).as_ref(),
                    "{a}"
                );
                for b in &texts {
                    let direct = match (GtidSet::parse(a), GtidSet::parse(b)) {
                        (Some(sa), Some(sb)) => order_from_subset(
                            sa.is_subset(&sb),
                            sb.is_subset(&sa),
                        ),
                        _ => CheckpointOrder::Incomparable,
                    };
                    let pa = WmPos::MysqlGtid {
                        gtid_set: a.clone(),
                    };
                    let pb = WmPos::MysqlGtid {
                        gtid_set: b.clone(),
                    };
                    assert_eq!(order_positions(&pa, &pb), direct, "{a} vs {b}");
                }
            }
        }
    }
}

#[cfg(test)]
mod parsed_position_tests {
    use super::*;

    fn text(s: &str) -> WmPos {
        WmPos::MysqlGtid { gtid_set: s.into() }
    }

    /// A row position built from the set the stream holds orders every
    /// record exactly as the same position written as text and parsed.
    #[test]
    fn a_held_set_orders_as_its_text() {
        let sets = [
            "",
            "a:1-5",
            "a:1-4",
            "a:1-5:7",
            "a:1-7",
            "a:1-5,b:1-3",
            "b:1-3",
            "a:2-5",
        ];
        let records = sets
            .iter()
            .map(|s| text(s))
            .chain([
                text("not a set"),
                WmPos::MysqlBinlog {
                    file_base: "bin".into(),
                    file_index: 1,
                    pos: 4,
                },
            ])
            .collect::<Vec<_>>();
        for row in sets {
            let held = ParsedPos::gtid(GtidSet::parse(row).unwrap());
            assert_eq!(
                held.pos(),
                &text(&GtidSet::parse(row).unwrap().to_string())
            );
            for r in &records {
                assert_eq!(
                    order_against(r, &held),
                    order_positions(r, &text(row)),
                    "{r:?} against {row:?}"
                );
            }
        }
    }

    /// A position given as text is parsed once, and orders as the text.
    #[test]
    fn a_parsed_position_orders_as_its_text() {
        let positions = [
            text("a:1-5"),
            text("a:1-3"),
            text("garbage"),
            WmPos::MysqlBinlog {
                file_base: "bin".into(),
                file_index: 2,
                pos: 9,
            },
            WmPos::MysqlBinlog {
                file_base: "bin".into(),
                file_index: 2,
                pos: 4,
            },
        ];
        for a in &positions {
            for b in &positions {
                assert_eq!(
                    order_against(a, &ParsedPos::new(b.clone())),
                    order_positions(a, b),
                    "{a:?} against {b:?}"
                );
            }
        }
    }

    /// A stored position orders through its kept set exactly as its text,
    /// on first use and every use after; a memo first used for another
    /// position's text never answers for it.
    /// The commit watermark filled from the kept document is the one
    /// written whole, and a different lineage is written whole.
    #[test]
    fn gtid_commit_watermarks_are_written_as_whole_ones() {
        let a = PersistedLineage::MysqlGtid {
            source_uuid: [7; 16],
        };
        let b = PersistedLineage::MysqlGtid {
            source_uuid: [9; 16],
        };
        let w = GtidCommitWatermarks::default();
        for (lineage, set) in [
            (&a, "37b3bf36-d624-11f1-a18e-0242ac110003:1-5"),
            (&a, "x\"\\\u{1}"),
            (&b, "37b3bf36-d624-11f1-a18e-0242ac110003:1-6"),
        ] {
            assert_eq!(
                w.bytes(lineage, set),
                DurableWatermark::mysql_gtid_commit(
                    lineage.clone(),
                    set.to_string()
                )
                .to_bytes()
            );
        }
    }

    #[test]
    fn a_kept_set_orders_as_its_text() {
        let positions = [
            text("a:1-5"),
            text("a:1-3"),
            text("a:1-5,b:1-2"),
            text("garbage"),
            WmPos::MysqlBinlog {
                file_base: "bin".into(),
                file_index: 2,
                pos: 9,
            },
        ];
        let memos: Vec<GtidMemo> =
            positions.iter().map(|_| GtidMemo::default()).collect();
        for _ in 0..2 {
            for (a, am) in positions.iter().zip(&memos) {
                for (b, bm) in positions.iter().zip(&memos) {
                    let row = ParsedPos::new(b.clone());
                    assert_eq!(
                        order_kept_against(a, am, &row),
                        order_positions(a, b),
                        "{a:?} against {b:?}"
                    );
                    assert_eq!(
                        order_kept(a, am, b, bm),
                        order_positions(a, b),
                        "{a:?} and {b:?}"
                    );
                }
            }
        }
        let wide = GtidMemo::default();
        let row = ParsedPos::new(text("a:1-4"));
        assert_eq!(
            order_kept_against(&text("a:1-5"), &wide, &row),
            CheckpointOrder::After
        );
        assert_eq!(
            order_kept_against(&text("a:1-3"), &wide, &row),
            CheckpointOrder::Before,
            "the memo kept a:1-5 and must not answer for a:1-3"
        );
        assert_eq!(wide.clone(), GtidMemo::default());
    }
}

#[cfg(test)]
mod mariadb_watermark_tests {
    use super::*;
    use CheckpointOrder::*;

    fn lineage() -> PersistedLineage {
        PersistedLineage::Mariadb {
            topology: [3u8; 16],
        }
    }

    fn o(a: &WmPos, b: &WmPos) -> CheckpointOrder {
        order(
            &DurableWatermark::new(lineage(), a.clone()),
            &DurableWatermark::new(lineage(), b.clone()),
        )
    }

    fn cdc(p: &str) -> WmPos {
        WmPos::MariadbGtid { position: p.into() }
    }

    fn job(p: &str, job: u64, seq: u64, done: bool) -> WmPos {
        WmPos::MariadbJob {
            position: p.into(),
            job,
            seq,
            done,
        }
    }

    fn progress(g: u64, p: &str, seq: u64, completed: bool) -> WmPos {
        WmPos::MariadbSnapshotProgress {
            snapshot_chain: "c".into(),
            generation: g,
            anchor: "0-7-10".into(),
            position: p.into(),
            seq,
            completed,
        }
    }

    fn start(g: u64) -> WmPos {
        WmPos::SnapshotGenerationAdopted {
            snapshot_chain: "c".into(),
            generation: g,
            replaced_digest: "d".into(),
            legacy_through: None,
        }
    }

    fn seq(g: u64, completed: bool) -> WmPos {
        WmPos::SnapshotSeq {
            snapshot_chain: "c".into(),
            generation: g,
            seq: 9,
            completed,
        }
    }

    /// Stream positions order per domain: a later sequence or a new domain
    /// follows; another server's sequence in a domain is another history.
    #[test]
    fn stream_positions_order_per_domain() {
        assert_eq!(o(&cdc("0-7-10"), &cdc("0-7-11")), Before);
        assert_eq!(o(&cdc("0-7-11"), &cdc("0-7-10")), After);
        assert_eq!(o(&cdc("0-7-10"), &cdc("0-7-10")), Equal);
        assert_eq!(o(&cdc("0-7-10"), &cdc("0-7-10,5-7-1")), Before);
        // After a failover the new primary continues the domain.
        assert_eq!(o(&cdc("0-7-10"), &cdc("0-8-11")), Before);
        assert_eq!(o(&cdc("0-7-10"), &cdc("0-8-10")), Incomparable);
        assert_eq!(o(&cdc("0-7-10,5-7-3"), &cdc("0-7-11,5-7-2")), Incomparable);
        assert_eq!(o(&cdc("0-7-10"), &cdc("not a position")), Incomparable);
        // Another lineage never orders.
        let other = DurableWatermark::new(
            PersistedLineage::Mariadb {
                topology: [4u8; 16],
            },
            cdc("0-7-11"),
        );
        assert_eq!(
            order(&DurableWatermark::new(lineage(), cdc("0-7-10")), &other),
            Incomparable
        );
        // Another engine's position never orders.
        assert_eq!(
            order_positions(
                &cdc("0-7-10"),
                &WmPos::MysqlGtid {
                    gtid_set: "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-10"
                        .into()
                }
            ),
            Incomparable
        );
    }

    #[test]
    fn job_watermarks_order_at_one_position() {
        let chain = [
            cdc("0-7-10"),
            job("0-7-10", 1, 1, false),
            job("0-7-10", 1, 2, false),
            job("0-7-10", 1, 2, true),
            job("0-7-10", 2, 1, false),
            cdc("0-7-11"),
            job("0-7-12", 2, 1, false),
        ];
        for w in chain.windows(2) {
            assert_eq!(o(&w[0], &w[1]), Before, "{:?} {:?}", w[0], w[1]);
        }
        assert_eq!(
            o(&progress(4, "0-7-10", 9, true), &job("0-7-10", 1, 1, false)),
            Before
        );
        assert_eq!(
            o(
                &progress(4, "0-7-10", 9, false),
                &job("0-7-12", 1, 1, false)
            ),
            Incomparable
        );
    }

    #[test]
    fn progress_orders_by_position_then_seq() {
        let x = progress(4, "0-7-20", 3, false);
        assert_eq!(o(&x, &progress(4, "0-7-20", 3, false)), Equal);
        assert_eq!(o(&x, &progress(4, "0-7-20", 4, false)), Before);
        assert_eq!(o(&x, &progress(4, "0-7-21", 0, false)), Before);
        assert_eq!(o(&x, &progress(4, "0-7-19", 9, false)), After);
        assert_eq!(o(&x, &progress(4, "0-7-20", 3, true)), Incomparable);
        assert_eq!(o(&x, &progress(5, "0-7-11", 0, false)), Before);
        assert_eq!(
            o(
                &progress(4, "0-7-20,5-7-3", 9, false),
                &progress(4, "0-7-21,5-7-2", 0, false)
            ),
            Incomparable
        );
        let other_anchor = WmPos::MariadbSnapshotProgress {
            snapshot_chain: "c".into(),
            generation: 4,
            anchor: "0-7-11".into(),
            position: "0-7-20".into(),
            seq: 3,
            completed: false,
        };
        assert_eq!(o(&x, &other_anchor), Incomparable);
    }

    #[test]
    fn progress_follows_its_start_and_precedes_the_stream_after_it() {
        let x = progress(4, "0-7-20", 3, false);
        assert_eq!(o(&start(4), &x), Before);
        assert_eq!(o(&start(5), &x), After);
        assert_eq!(o(&seq(3, true), &x), Before);
        assert_eq!(o(&seq(4, false), &x), Incomparable);
        assert_eq!(o(&x, &cdc("0-7-21")), Before);
        assert_eq!(o(&x, &cdc("0-7-20")), Incomparable);
        assert_eq!(o(&x, &cdc("0-7-5")), Incomparable);
        let t = progress(4, "0-7-30", 4, true);
        assert_eq!(o(&t, &cdc("0-7-31")), Before);
        assert_eq!(o(&t, &cdc("0-7-25")), After);
        // A completed point-in-time snapshot precedes the stream.
        assert_eq!(o(&seq(4, true), &cdc("0-7-1")), Before);
        assert_eq!(o(&seq(4, false), &cdc("0-7-1")), Incomparable);
    }

    #[test]
    fn a_generation_starts_over_mariadb_positions() {
        let w = |pos: WmPos| DurableWatermark::new(lineage(), pos);
        for (prev, want) in [
            (cdc("0-7-9"), StartDecision::Move),
            (job("0-7-9", 1, 1, true), StartDecision::Move),
            (progress(3, "0-7-9", 1, true), StartDecision::Move),
            (progress(4, "0-7-9", 1, false), StartDecision::Already),
            (progress(5, "0-7-9", 1, false), StartDecision::Refuse),
        ] {
            assert_eq!(
                generation_start(
                    Some(&w(prev.clone())),
                    &lineage(),
                    "c",
                    4,
                    None
                ),
                want,
                "{prev:?}"
            );
        }
        let other = DurableWatermark::new(
            PersistedLineage::Mariadb {
                topology: [4u8; 16],
            },
            cdc("0-7-9"),
        );
        assert_eq!(
            generation_start(Some(&other), &lineage(), "c", 4, None),
            StartDecision::Refuse
        );
    }

    #[test]
    fn each_kind_has_its_version_identity_and_canonical_text() {
        for (pos, version, kind) in [
            (
                cdc("5-7-1,0-7-10"),
                WATERMARK_VERSION_MARIADB_GTID,
                "mariadb_gtid",
            ),
            (
                progress(4, "5-7-1,0-7-10", 3, false),
                WATERMARK_VERSION_MARIADB_CHUNKED,
                "mariadb_snapshot_progress",
            ),
            (
                job("5-7-1,0-7-10", 1, 1, false),
                WATERMARK_VERSION_MARIADB_JOB,
                "mariadb_job",
            ),
        ] {
            let w = DurableWatermark::new(lineage(), pos);
            assert_eq!(w.version, version);
            let raw = w.to_bytes();
            assert_eq!(DurableWatermark::parse(&raw), Some(w.clone()));
            let mut old = w.clone();
            old.version = WATERMARK_VERSION;
            assert_eq!(DurableWatermark::parse(&old.to_bytes()), None);
            let id = watermark_identity(&raw).unwrap();
            assert_eq!(id.kind, kind);
            // The same position in another domain order has one identity.
            assert!(id.summary.contains("0-7-10,5-7-1"), "{}", id.summary);
        }
        let bad = DurableWatermark::new(lineage(), cdc("x"));
        assert!(watermark_identity(&bad.to_bytes()).is_none());
    }
}

#[cfg(test)]
mod mongodb_watermark_tests {
    use super::*;
    use CheckpointOrder::*;

    fn lineage() -> PersistedLineage {
        PersistedLineage::Mongodb {
            replica_set: [5u8; 12],
        }
    }

    fn o(a: &WmPos, b: &WmPos) -> CheckpointOrder {
        order(
            &DurableWatermark::new(lineage(), a.clone()),
            &DurableWatermark::new(lineage(), b.clone()),
        )
    }

    fn cdc(t: u32, s: u32) -> WmPos {
        WmPos::MongodbStream {
            cluster_time: (t, 1),
            seq: s,
        }
    }

    fn job(t: u32, s: u32, job: u64, seq: u64, done: bool) -> WmPos {
        WmPos::MongodbJob {
            cluster_time: (t, 1),
            seq_in_time: s,
            job,
            seq,
            done,
        }
    }

    fn progress(g: u64, t: u32, s: u32, seq: u64, completed: bool) -> WmPos {
        WmPos::MongodbSnapshotProgress {
            snapshot_chain: "c".into(),
            generation: g,
            anchor_cluster_time: (5, 1),
            anchor_seq: u32::MAX,
            cluster_time: (t, 1),
            seq_in_time: s,
            seq,
            completed,
        }
    }

    #[test]
    fn mongodb_progress_orders_by_generation_cursor_and_against_the_stream() {
        // One generation: by stream position, then by chunk order.
        assert_eq!(
            o(&progress(1, 10, 0, 3, false), &progress(1, 11, 0, 0, false)),
            Before
        );
        assert_eq!(
            o(&progress(1, 10, 0, 3, false), &progress(1, 10, 0, 4, false)),
            Before
        );
        assert_eq!(
            o(&progress(1, 10, 0, 3, false), &progress(1, 10, 0, 3, false)),
            Equal
        );
        // A later generation comes after.
        assert_eq!(
            o(&progress(2, 1, 0, 0, false), &progress(1, 99, 0, 9, false)),
            After
        );
        // Another anchor for one generation: refused.
        let mut other = progress(1, 10, 0, 3, false);
        if let WmPos::MongodbSnapshotProgress { anchor_seq, .. } = &mut other {
            *anchor_seq = 0;
        }
        assert_eq!(o(&other, &progress(1, 10, 0, 3, false)), Incomparable);
        // Against the stream: before a later stream position; after an
        // earlier one only once completed.
        assert_eq!(o(&progress(1, 10, 0, 3, false), &cdc(11, 0)), Before);
        assert_eq!(o(&progress(1, 10, 0, 3, false), &cdc(9, 0)), Incomparable);
        assert_eq!(o(&progress(1, 10, 0, 3, true), &cdc(9, 0)), After);
        assert_eq!(o(&cdc(9, 0), &progress(1, 10, 0, 3, true)), Before);
        // A completed generation precedes a job at or after it.
        assert_eq!(
            o(&progress(1, 10, 0, 3, true), &job(10, 0, 1, 0, false)),
            Before
        );
        assert_eq!(
            o(&progress(1, 10, 0, 3, false), &job(10, 0, 1, 0, false)),
            Incomparable
        );
    }

    #[test]
    fn a_mongodb_job_mark_orders_after_the_unmarked_position() {
        assert_eq!(o(&cdc(10, 2), &job(10, 2, 1, 0, false)), Before);
        assert_eq!(
            o(&job(10, 2, 1, 0, false), &job(10, 2, 1, 1, false)),
            Before
        );
        assert_eq!(
            o(&job(10, 2, 1, 1, false), &job(10, 2, 1, 1, true)),
            Before
        );
        assert_eq!(o(&job(10, 2, 1, 1, true), &cdc(10, 3)), Before);
        assert_eq!(o(&job(10, 3, 1, 0, false), &cdc(10, 2)), After);
    }

    #[test]
    fn mongodb_watermark_versions_are_their_own() {
        for (pos, version, kind) in [
            (
                cdc(10, 2),
                WATERMARK_VERSION_MONGODB_STREAM,
                "mongodb_stream",
            ),
            (
                progress(1, 10, 0, 3, false),
                WATERMARK_VERSION_MONGODB_CHUNKED,
                "mongodb_snapshot_progress",
            ),
            (
                job(10, 2, 1, 0, false),
                WATERMARK_VERSION_MONGODB_JOB,
                "mongodb_job",
            ),
        ] {
            let w = DurableWatermark::new(lineage(), pos);
            assert_eq!(w.version, version);
            let raw = w.to_bytes();
            assert_eq!(DurableWatermark::parse(&raw), Some(w.clone()));
            assert_eq!(watermark_identity(&raw).unwrap().kind, kind);
        }
        assert_eq!(
            (
                WATERMARK_VERSION_MONGODB_STREAM,
                WATERMARK_VERSION_MONGODB_CHUNKED,
                WATERMARK_VERSION_MONGODB_JOB
            ),
            (11, 12, 13)
        );
    }
}
