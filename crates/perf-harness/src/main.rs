//! Canonical-value performance comparison: an A/B of two DeltaForge release
//! binaries (`runner`) on identical, deterministic fixtures
//! (`docs/design/canonical-performance.md`).
//!
//! Every run starts a fresh process of one binary with its own state store
//! and measures it from outside, so the two versions need nothing in common
//! but the pipeline configuration format:
//!
//! - throughput: rows over the time from the start of delivery (resume of a
//!   paused pipeline with a backlog, for CDC; pipeline creation, for a
//!   snapshot) to the last row reaching the sink;
//! - latency (Kafka): commit-to-arrival of single-row transactions at a
//!   steady rate;
//! - process CPU (`/proc/<pid>/stat`), peak resident memory (sampled
//!   `VmRSS`), allocation requests (jemalloc's exit statistics of a build
//!   with `tikv-jemallocator/stats`, minus an idle run's),
//!   output bytes (Kafka payloads and keys, S3 data objects) and database CPU
//!   (its container's cgroup) over the delivery window.
//!
//! Runs alternate the versions within every repetition, so drift on the
//! shared machine affects both alike. Results go to `<out>/runs.jsonl`
//! (one line per run) and `<out>/summary.md` (medians per cell).

#![recursion_limit = "256"]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use clap::Parser;
use debezium::Js;
use gate_ownership::GateOwned;
use mysql_async::prelude::Queryable;
use rdkafka::ClientConfig;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::Message;
use serde_json::{Value, json};
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};

mod debezium;
mod extras;
mod layout;
mod scale;
mod threads;

const NETWORK: &str = "df-perf-net";
/// MySQL's name on the harness network (Kafka Connect reaches it there).
const MYSQL_NAME: &str = "df-perf-mysql";
const KAFKA_NAME: &str = "df-perf-kafka";
const KAFKA_INTERNAL_PORT: u16 = 29092;
const KAFKA_HOST_PORT: u16 = 9397;
const PW: &str = "pw";
const BUCKET: &str = "perf";
/// The S3 server's name on the harness network (port 9000).
const S3_NAME: &str = "df-perf-s3";
const API: &str = "127.0.0.1:18080";
const METRICS: &str = "127.0.0.1:19000";
/// Rows per INSERT statement (and so per source transaction).
const ROWS_PER_STATEMENT: usize = 500;

const MYSQL_IMAGE: (&str, &str) = (
    "mysql",
    "8.4@sha256:c36050afdca850f23cef85703f84c7531a5ae155a11b5ee1c60acb09937c4084",
);
const POSTGRES_IMAGE: (&str, &str) = (
    "postgres",
    "17@sha256:a426e44bac0b759c95894d68e1a0ac03ecc20b619f498a91aae373bf06d8508d",
);
const KAFKA_IMAGE: (&str, &str) = (
    "confluentinc/cp-kafka",
    "7.5.0@sha256:fbbb6fa11b258a88b83f54d4f0bddfcffbf2279f99d66a843486e3da7bdfbf41",
);
const SCHEMA_REGISTRY_IMAGE: (&str, &str) = (
    "confluentinc/cp-schema-registry",
    "7.5.0@sha256:e51684b472a2481f065f44616d3d8ad2182029a7011f949a612d35b54566a1f6",
);
const SCHEMA_REGISTRY_NAME: &str = "df-perf-sr";

#[derive(Parser, Debug)]
struct Args {
    /// `label=path` of a DeltaForge release binary, or `label=debezium`;
    /// exactly two (or two `--layout`).
    #[arg(long = "binary")]
    binaries: Vec<String>,
    /// `label=dir` of a version's seeded links (`layout-links.sh`); exactly
    /// two, compared seed by seed and aggregated over every seed.
    #[arg(long = "layout")]
    layouts: Vec<String>,
    /// Output directory.
    #[arg(long)]
    out: PathBuf,
    /// Repetitions of every cell (versions alternate within each).
    #[arg(long, default_value_t = 3)]
    reps: usize,
    /// Only cells whose id contains one of these.
    #[arg(long)]
    filter: Vec<String>,
    /// Scale every cell's row count (a smoke run uses e.g. 0.05).
    #[arg(long, default_value_t = 1.0)]
    scale: f64,
    /// List the cells and exit.
    #[arg(long)]
    list: bool,
    /// DeltaForge's state store: `sqlite` (default) or `postgres` (a
    /// separate container, with its reads counted by pg_stat_statements).
    #[arg(long, default_value = "sqlite")]
    state_store: String,
    /// Batch settings (a JSON object) added to every DeltaForge pipeline,
    /// e.g. `{"min_flush_interval_ms": 10}`.
    #[arg(long)]
    df_batch: Option<String>,
    /// Sink settings (a JSON object) added to the DeltaForge sink of the
    /// system labelled LABEL, as `LABEL=JSON`, e.g.
    /// `two='{"encode_workers": 2}'` (repeatable; the same binary may run
    /// under two labels).
    #[arg(long = "df-sink")]
    df_sink: Vec<String>,
    /// Read DeltaForge's batch, checkpoint and Kafka request counters over
    /// each run's window (adds 5.5 s per run: librdkafka's statistics
    /// interval).
    #[arg(long)]
    delivery_stats: bool,
    /// Run every cell once for every system before the measured
    /// repetitions, unrecorded (a JIT-compiled system is measured warm).
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    warmup: bool,
    /// The Debezium profile (`defaults` or `tuned`) of a `debezium` system
    /// (`--binary label=debezium`).
    #[arg(long, default_value = "defaults")]
    debezium_profile: String,
    /// The Kafka Connect worker's offset-commit interval, ms
    /// (`offset.flush.interval.ms`; the image's default is 60,000). A
    /// shorter one bounds what a crash replays, at the cost of more offset
    /// writes.
    #[arg(long)]
    debezium_offset_flush_ms: Option<u64>,
    /// The per-instance scaling study instead of the cell matrix: the
    /// fixtures' table counts (`results/scale-study-design.md`).
    #[arg(long, value_delimiter = ',')]
    scale_tables: Vec<usize>,
    /// Scaling study: the active fractions, percent.
    #[arg(long, value_delimiter = ',', default_value = "1,20,50,100")]
    scale_active: Vec<u32>,
    /// Scaling study: the workloads (`steady`, `burst`, `capacity`).
    #[arg(long, value_delimiter = ',', default_value = "steady,burst")]
    scale_workload: Vec<String>,
    /// Scaling study: the binary log's starting offsets (MiB into a fresh
    /// file); 0 is DeltaForge's fresh-file best case.
    #[arg(long, value_delimiter = ',', default_value = "0")]
    scale_binlog_mib: Vec<u64>,
    /// Scaling study: what pads the binary log up to the starting offset:
    /// `large` (8 MiB rows) or `small` (single-row transactions).
    #[arg(long, default_value = "large")]
    scale_binlog_pad: String,
    /// Scaling study: the catch-up phase (a 15 s stop 30 s into the load).
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    scale_catchup: bool,
    /// Scaling study: rotate the active sets (not at 100% active).
    #[arg(long)]
    scale_rotate: bool,
    /// Scaling study: seconds of load per run (a rotating run may run
    /// longer, a capacity sweep runs its steps).
    #[arg(long, default_value_t = 120)]
    scale_seconds: u64,
    /// Scaling study: run only these points of the grid (ids as in
    /// `scale-summary.md`, e.g. `t100-a20-burst-o0`); every id must be a
    /// point of the grid.
    #[arg(long, value_delimiter = ',')]
    scale_points: Vec<String>,
    /// Scaling study: run each DeltaForge run once per selection-cache table
    /// bound given here, interleaved within each repetition (the order
    /// alternates), on a measurement build (`perf-phases`) that must report
    /// the bound before the run measures
    /// (`docs/design/selection-cache-diagnosis.md`).
    #[arg(long, value_delimiter = ',')]
    scale_cache_tables: Vec<usize>,
    /// Scaling study: run the DeltaForge binaries as these arms,
    /// `NAME=BINARY[:tables=N][:bytes=N]` (repeated): each arm once per
    /// repetition, interleaved (the order alternates), on its `--binary`
    /// with only its own selection-cache bounds, which the measurement
    /// build must report before the run measures. Every DeltaForge binary
    /// must run through an arm; not with `--scale-cache-tables`.
    #[arg(long)]
    scale_arm: Vec<String>,
    /// Count the DeltaForge runner's user-space instructions and cycles
    /// with `perf stat` for 30 s from 15 s into each scale run's load
    /// (hybrid CPUs: the scaled per-core-type counts are summed).
    #[arg(long)]
    perf_counters: bool,
    /// After the last row arrives, watch the PostgreSQL slot's
    /// confirmed_flush_lsn to measure WAL-feedback staleness.
    #[arg(long)]
    feedback_probe: bool,
    /// Where the Debezium worker's added plugins (the Avro converter,
    /// GraalJS) are downloaded and verified.
    #[arg(long, default_value = "target/perf-cache")]
    cache: PathBuf,
}

// ---------------------------------------------------------------------------
// The matrix
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Engine {
    Mysql,
    Postgres,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    /// Backlog drain: N rows written while the pipeline is paused.
    Cdc,
    /// Initial snapshot of N preloaded rows.
    Snapshot,
    /// Single-row transactions at a steady rate (Kafka sinks).
    Latency,
    /// Catch-up after the pipeline was down: stopped (DeltaForge's pipeline
    /// `stop`, Kafka Connect's connector `stop`) while N rows are written,
    /// then resumed from its checkpoint.
    Catchup,
    /// Catch-up after the process was down: the DeltaForge process or the
    /// Kafka Connect worker container stopped while N rows are written,
    /// then started again (DeltaForge's pipeline created again on the same
    /// state store; Kafka Connect's connectors from their stored
    /// configuration and offsets).
    Restart,
    /// Recovery from a crash: while N rows are delivered, the DeltaForge
    /// process is killed (SIGKILL) or the Kafka Connect worker container
    /// killed (`docker kill`) once half have arrived, and started again at
    /// once; measured until every row has arrived (JSON: by distinct id),
    /// with the duplicates the replay delivered.
    Crash,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Sink {
    Json,
    Avro,
    Parquet,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Shape {
    Narrow,
    Wide,
    Binary,
    Temporal,
    NullHeavy,
    /// `id` and n INT columns (row-width sweep).
    Ints(usize),
}

#[derive(Clone, Debug)]
struct Cell {
    engine: Engine,
    mode: Mode,
    sink: Sink,
    shape: Shape,
    batch: Option<usize>,
    js: Js,
    rows: usize,
    /// Latency cells: how the transactions are written.
    load: Load,
    /// Tables the rows are spread over (a snapshot copies them in
    /// parallel); 1: one table `t`.
    tables: usize,
    /// DeltaForge's parallel chunk readers within one table (a snapshot's
    /// `intra_table_parallel`, `max_parallel_chunks`).
    intra: Option<usize>,
}

/// A latency cell's write pattern: `rate` transactions per second of
/// `tx_rows` rows each, on one connection; with `burst`, groups of
/// `burst.0` transactions separated by `burst.1` ms of idle.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Load {
    rate: u32,
    tx_rows: usize,
    burst: Option<(usize, u64)>,
    /// DDL during streaming: an `ALTER TABLE ... ADD COLUMN` after every
    /// this many transactions.
    ddl_every: Option<usize>,
}

impl Load {
    const DEFAULT: Load = Load {
        rate: 200,
        tx_rows: 1,
        burst: None,
        ddl_every: None,
    };
}

impl Cell {
    fn id(&self) -> String {
        let shape = match self.shape {
            Shape::Narrow => "narrow".to_string(),
            Shape::Wide => "wide".into(),
            Shape::Binary => "binary".into(),
            Shape::Temporal => "temporal".into(),
            Shape::NullHeavy => "nullheavy".into(),
            Shape::Ints(n) => format!("ints{n}"),
        };
        let mut id = format!(
            "{}-{}-{}-{shape}",
            match self.engine {
                Engine::Mysql => "my",
                Engine::Postgres => "pg",
            },
            match self.mode {
                Mode::Cdc => "cdc",
                Mode::Snapshot => "snap",
                Mode::Latency => "lat",
                Mode::Catchup => "catchup",
                Mode::Restart => "restart",
                Mode::Crash => "crash",
            },
            match self.sink {
                Sink::Json => "json",
                Sink::Avro => "avro",
                Sink::Parquet => "parquet",
            },
        );
        if let Some(b) = self.batch {
            id.push_str(&format!("-b{b}"));
        }
        match self.js {
            Js::Off => {}
            Js::Tag => id.push_str("-js"),
            Js::Route => id.push_str("-jsroute"),
        }
        if self.tables > 1 {
            id.push_str(&format!("-t{}", self.tables));
        }
        if let Some(n) = self.intra {
            id.push_str(&format!("-intra{n}"));
        }
        if self.load != Load::DEFAULT {
            let l = self.load;
            if l.rate != Load::DEFAULT.rate {
                id.push_str(&format!("-r{}", l.rate));
            }
            if l.tx_rows != 1 {
                id.push_str(&format!("-tx{}", l.tx_rows));
            }
            if let Some((n, idle)) = l.burst {
                id.push_str(&format!("-burst{n}x{idle}ms"));
            }
            if let Some(n) = l.ddl_every {
                id.push_str(&format!("-ddl{n}"));
            }
        }
        id
    }
}

/// Whether a cell compares the same thing in both systems. DeltaForge
/// against DeltaForge always does; against Debezium a cell is `direct` when
/// both run the same workload to equivalent output (their envelopes differ
/// in bytes, which is reported), and `architectural` when the systems do
/// the work in different ways, with the reason.
fn comparison(cell: &Cell, debezium: bool) -> (&'static str, &'static str) {
    if debezium && cell.intra.is_some() {
        (
            "architectural",
            "DeltaForge reads the one table with parallel chunk readers \
             (intra_table_parallel); Debezium reads a table on one thread \
             (its snapshot threads parallelize across tables only)",
        )
    } else if debezium && cell.sink == Sink::Parquet {
        (
            "architectural",
            "DeltaForge writes Parquet to S3 directly (its durable S3 sink, an \
             object per 2,000-row batch); Debezium writes Avro to Kafka, and \
             Confluent's S3 sink connector writes that topic to S3 as Parquet \
             (2,000 rows per object, a partial one every second). Columns \
             differ: DeltaForge's flat envelope, Debezium's nested one",
        )
    } else if debezium && cell.js == Js::Tag {
        (
            "architectural",
            "DeltaForge runs a JavaScript batch processor that adds a field to \
             every row; Debezium evaluates a JavaScript condition per record \
             (its scripting Filter transformation, GraalJS interpreted on its \
             image's OpenJDK) and adds nothing",
        )
    } else {
        ("direct", "")
    }
}

fn rows_for(shape: Shape) -> usize {
    match shape {
        Shape::Narrow => 200_000,
        Shape::Temporal => 100_000,
        Shape::Wide | Shape::Binary | Shape::NullHeavy | Shape::Ints(_) => {
            50_000
        }
    }
}

fn matrix() -> Vec<Cell> {
    let mut cells = Vec::new();
    let shapes = [
        Shape::Narrow,
        Shape::Wide,
        Shape::Binary,
        Shape::Temporal,
        Shape::NullHeavy,
    ];
    for engine in [Engine::Mysql, Engine::Postgres] {
        for mode in [Mode::Cdc, Mode::Snapshot] {
            for sink in [Sink::Json, Sink::Avro, Sink::Parquet] {
                for shape in shapes {
                    cells.push(Cell {
                        engine,
                        mode,
                        sink,
                        shape,
                        batch: None,
                        js: Js::Off,
                        rows: rows_for(shape),
                        load: Load::DEFAULT,
                        tables: 1,
                        intra: None,
                    });
                }
            }
        }
        // Batch sizes (CDC, JSON).
        for shape in [Shape::Narrow, Shape::Wide] {
            for batch in [256, 4096] {
                cells.push(Cell {
                    engine,
                    mode: Mode::Cdc,
                    sink: Sink::Json,
                    shape,
                    batch: Some(batch),
                    js: Js::Off,
                    rows: rows_for(shape),
                    load: Load::DEFAULT,
                    tables: 1,
                    intra: None,
                });
            }
        }
        // Row-width sweep (CDC, JSON and Avro).
        for sink in [Sink::Json, Sink::Avro] {
            for n in [10, 50, 200] {
                cells.push(Cell {
                    engine,
                    mode: Mode::Cdc,
                    sink,
                    shape: Shape::Ints(n),
                    batch: None,
                    js: Js::Off,
                    rows: rows_for(Shape::Ints(n)),
                    load: Load::DEFAULT,
                    tables: 1,
                    intra: None,
                });
            }
        }
        // JavaScript (CDC, JSON).
        for shape in [Shape::Narrow, Shape::Wide] {
            cells.push(Cell {
                engine,
                mode: Mode::Cdc,
                sink: Sink::Json,
                shape,
                batch: None,
                js: Js::Tag,
                rows: 50_000,
                load: Load::DEFAULT,
                tables: 1,
                intra: None,
            });
        }
        // JavaScript filtering and routing (CDC, JSON): half the rows kept,
        // routed to two topics.
        cells.push(Cell {
            engine,
            mode: Mode::Cdc,
            sink: Sink::Json,
            shape: Shape::Narrow,
            batch: None,
            js: Js::Route,
            rows: 50_000,
            load: Load::DEFAULT,
            tables: 1,
            intra: None,
        });
        // Catch-up after the pipeline, and after the process, was down
        // (MySQL to Kafka JSON).
        if engine == Engine::Mysql {
            for mode in [Mode::Catchup, Mode::Restart, Mode::Crash] {
                cells.push(Cell {
                    engine,
                    mode,
                    sink: Sink::Json,
                    shape: Shape::Narrow,
                    batch: None,
                    js: Js::Off,
                    rows: rows_for(Shape::Narrow),
                    load: Load::DEFAULT,
                    tables: 1,
                    intra: None,
                });
            }
        }
        // Parallel snapshots: 8 tables copied in parallel, and one table
        // read by DeltaForge's parallel chunk readers (MySQL to Kafka JSON).
        if engine == Engine::Mysql {
            for (tables, intra) in [(8, None), (1, Some(4))] {
                cells.push(Cell {
                    engine,
                    mode: Mode::Snapshot,
                    sink: Sink::Json,
                    shape: Shape::Narrow,
                    batch: None,
                    js: Js::Off,
                    rows: 400_000,
                    load: Load::DEFAULT,
                    tables,
                    intra,
                });
            }
        }
        // Latency (Kafka sinks).
        for sink in [Sink::Json, Sink::Avro] {
            cells.push(Cell {
                engine,
                mode: Mode::Latency,
                sink,
                shape: Shape::Narrow,
                batch: None,
                js: Js::Off,
                rows: 2_000,
                load: Load::DEFAULT,
                tables: 1,
                intra: None,
            });
        }
        // Latency at 50 transactions/s (Avro), and with JavaScript (JSON).
        for (sink, js, rate, rows) in [
            (Sink::Avro, Js::Off, 50, 1_000),
            (Sink::Json, Js::Tag, 200, 2_000),
            (Sink::Json, Js::Route, 200, 2_000),
        ] {
            cells.push(Cell {
                engine,
                mode: Mode::Latency,
                sink,
                shape: Shape::Narrow,
                batch: None,
                js,
                rows,
                load: Load {
                    rate,
                    ..Load::DEFAULT
                },
                tables: 1,
                intra: None,
            });
        }
        // DDL during streaming: a column added every 1,000 transactions at
        // 200 transactions/s (JSON and Avro).
        for sink in [Sink::Json, Sink::Avro] {
            cells.push(Cell {
                engine,
                mode: Mode::Latency,
                sink,
                shape: Shape::Narrow,
                batch: None,
                js: Js::Off,
                rows: 3_000,
                load: Load {
                    ddl_every: Some(1_000),
                    ..Load::DEFAULT
                },
                tables: 1,
                intra: None,
            });
        }
        // Latency across rates, transaction sizes and bursts (JSON).
        for (rows, load) in [
            (
                30,
                Load {
                    rate: 1,
                    ..Load::DEFAULT
                },
            ),
            (
                1_000,
                Load {
                    rate: 50,
                    ..Load::DEFAULT
                },
            ),
            (
                5_000,
                Load {
                    rate: 1_000,
                    ..Load::DEFAULT
                },
            ),
            (
                20_000,
                Load {
                    tx_rows: 10,
                    ..Load::DEFAULT
                },
            ),
            (
                1_000,
                Load {
                    rate: 1_000,
                    burst: Some((200, 2_000)),
                    ..Load::DEFAULT
                },
            ),
        ] {
            cells.push(Cell {
                engine,
                mode: Mode::Latency,
                sink: Sink::Json,
                shape: Shape::Narrow,
                batch: None,
                js: Js::Off,
                rows,
                load,
                tables: 1,
                intra: None,
            });
        }
    }
    cells
}

// ---------------------------------------------------------------------------
// Fixtures: deterministic rows
// ---------------------------------------------------------------------------

#[derive(Clone, Copy)]
enum Col {
    Int,
    BigInt,
    Varchar,
    Decimal,
    Double,
    Date,
    Time,
    DateTime,
    Timestamp,
    Bytes,
}

fn columns(shape: Shape) -> Vec<Col> {
    use Col::*;
    let cycle = |kinds: &[Col], n: usize| -> Vec<Col> {
        (0..n).map(|i| kinds[i % kinds.len()]).collect()
    };
    match shape {
        Shape::Narrow => vec![Int, Varchar, Decimal, Timestamp],
        Shape::Wide | Shape::NullHeavy => {
            cycle(&[Int, BigInt, Varchar, Decimal, Double, Date, DateTime], 60)
        }
        Shape::Binary => vec![Bytes; 4],
        Shape::Temporal => cycle(&[Date, Time, DateTime, Timestamp], 20),
        Shape::Ints(n) => vec![Int; n],
    }
}

fn sql_type(engine: Engine, c: Col) -> &'static str {
    match (engine, c) {
        (_, Col::Int) => "INT",
        (_, Col::BigInt) => "BIGINT",
        (_, Col::Varchar) => "VARCHAR(64)",
        (_, Col::Decimal) => "DECIMAL(12,3)",
        (Engine::Mysql, Col::Double) => "DOUBLE",
        (Engine::Postgres, Col::Double) => "DOUBLE PRECISION",
        (_, Col::Date) => "DATE",
        (Engine::Mysql, Col::Time) => "TIME(6)",
        (Engine::Postgres, Col::Time) => "TIME(6)",
        (Engine::Mysql, Col::DateTime) => "DATETIME(6)",
        (Engine::Postgres, Col::DateTime) => "TIMESTAMP(6)",
        (Engine::Mysql, Col::Timestamp) => "TIMESTAMP(6) NULL",
        (Engine::Postgres, Col::Timestamp) => "TIMESTAMPTZ(6)",
        (Engine::Mysql, Col::Bytes) => "BLOB",
        (Engine::Postgres, Col::Bytes) => "BYTEA",
    }
}

/// A deterministic 64-bit value for (row, column).
fn mix(row: usize, col: usize) -> u64 {
    let mut x = (row as u64)
        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
        .wrapping_add((col as u64 + 1).wrapping_mul(0xC2B2_AE3D_27D4_EB4F));
    x ^= x >> 33;
    x = x.wrapping_mul(0xFF51_AFD7_ED55_8CCD);
    x ^= x >> 33;
    x
}

fn literal(
    engine: Engine,
    shape: Shape,
    c: Col,
    row: usize,
    col: usize,
) -> String {
    let r = mix(row, col);
    if shape == Shape::NullHeavy && !r.is_multiple_of(10) {
        return "NULL".into();
    }
    let day = r % 20_000; // days after 1970-01-01
    let (y, m, d) = civil(day as i64);
    let micros = r % 86_400_000_000;
    let clock = format!(
        "{:02}:{:02}:{:02}.{:06}",
        micros / 3_600_000_000,
        micros / 60_000_000 % 60,
        micros / 1_000_000 % 60,
        micros % 1_000_000
    );
    match c {
        Col::Int => format!("{}", (r % 2_000_000_000) as i64 - 1_000_000_000),
        Col::BigInt => format!("{}", r as i64),
        Col::Varchar => format!("'v{:x}'", r % 0xFFFF_FFFF_FFFF),
        Col::Decimal => format!("{}.{:03}", r % 1_000_000_000, r % 1000),
        Col::Double => format!("{:.6}", (r % 1_000_000) as f64 / 7.0),
        Col::Date => format!("'{y:04}-{m:02}-{d:02}'"),
        Col::Time => format!("'{clock}'"),
        Col::DateTime => format!("'{y:04}-{m:02}-{d:02} {clock}'"),
        Col::Timestamp => match engine {
            Engine::Mysql => format!("'{y:04}-{m:02}-{d:02} {clock}'"),
            Engine::Postgres => format!("'{y:04}-{m:02}-{d:02} {clock}+00'"),
        },
        Col::Bytes => {
            let hex: String = (0..32)
                .map(|i| format!("{:016x}", mix(row, col * 100 + i)))
                .collect::<String>()[..512]
                .to_string(); // 256 bytes
            match engine {
                Engine::Mysql => format!("X'{hex}'"),
                Engine::Postgres => format!("'\\x{hex}'::bytea"),
            }
        }
    }
}

/// Days since 1970-01-01 as (year, month, day), keeping years >= 1970.
fn civil(z: i64) -> (i64, i64, i64) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    (y, m, d)
}

/// The tables of a cell in `ns`: `t`, or `t0..t{n-1}`.
fn table_names(ns: &str, tables: usize) -> Vec<String> {
    if tables <= 1 {
        vec![format!("{ns}.t")]
    } else {
        (0..tables).map(|k| format!("{ns}.t{k}")).collect()
    }
}

fn create_table(engine: Engine, table: &str, shape: Shape) -> String {
    let cols: Vec<String> = columns(shape)
        .iter()
        .enumerate()
        .map(|(i, c)| format!("c{i} {}", sql_type(engine, *c)))
        .collect();
    format!(
        "CREATE TABLE {table} (id BIGINT PRIMARY KEY, {})",
        cols.join(", ")
    )
}

/// INSERT statements into `table` of rows `from..to` (ids `from + 1..`),
/// `ROWS_PER_STATEMENT` per statement.
fn inserts(
    engine: Engine,
    table: &str,
    shape: Shape,
    from: usize,
    to: usize,
) -> Vec<String> {
    let cols = columns(shape);
    let names: Vec<String> = (0..cols.len()).map(|i| format!("c{i}")).collect();
    let mut out = Vec::new();
    let mut start = from;
    while start < to {
        let end = (start + ROWS_PER_STATEMENT).min(to);
        let rows: Vec<String> = (start..end)
            .map(|row| {
                let vals: Vec<String> = cols
                    .iter()
                    .enumerate()
                    .map(|(i, c)| literal(engine, shape, *c, row, i))
                    .collect();
                format!("({}, {})", row + 1, vals.join(", "))
            })
            .collect();
        out.push(format!(
            "INSERT INTO {table} (id, {}) VALUES {}",
            names.join(", "),
            rows.join(", ")
        ));
        start = end;
    }
    out
}

// ---------------------------------------------------------------------------
// Infrastructure
// ---------------------------------------------------------------------------

struct Infra {
    _kafka: ContainerAsync<GenericImage>,
    sr: ContainerAsync<GenericImage>,
    mysql: ContainerAsync<GenericImage>,
    pg: ContainerAsync<GenericImage>,
    /// DeltaForge's PostgreSQL state store, when used.
    state: Option<ContainerAsync<GenericImage>>,
    s3: &'static s3_test_server::S3Server,
}

impl Infra {
    async fn start(state_pg: bool) -> Result<Infra> {
        std::process::Command::new("docker")
            .args(["rm", "-f", KAFKA_NAME])
            .output()
            .ok();
        let kafka = GenericImage::new(KAFKA_IMAGE.0, KAFKA_IMAGE.1)
            .with_wait_for(WaitFor::Duration {
                length: Duration::from_secs(15),
            })
            .with_container_name(KAFKA_NAME)
            .with_network(NETWORK)
            .with_env_var("KAFKA_NODE_ID", "1")
            .with_env_var("KAFKA_PROCESS_ROLES", "broker,controller")
            .with_env_var("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:29093")
            .with_env_var(
                "KAFKA_LISTENERS",
                format!(
                    "PLAINTEXT://0.0.0.0:{KAFKA_INTERNAL_PORT},CONTROLLER://0.0.0.0:29093,EXTERNAL://0.0.0.0:{KAFKA_HOST_PORT}"
                ),
            )
            .with_env_var(
                "KAFKA_ADVERTISED_LISTENERS",
                format!(
                    "PLAINTEXT://{KAFKA_NAME}:{KAFKA_INTERNAL_PORT},EXTERNAL://localhost:{KAFKA_HOST_PORT}"
                ),
            )
            .with_env_var(
                "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP",
                "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT,EXTERNAL:PLAINTEXT",
            )
            .with_env_var("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER")
            .with_env_var("KAFKA_INTER_BROKER_LISTENER_NAME", "PLAINTEXT")
            .with_env_var("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1")
            .with_env_var("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
            .with_env_var("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1")
            .with_env_var("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
            .with_env_var("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "true")
            .with_env_var("CLUSTER_ID", "MkU3OEVBNTcwNTJENDM2Qg")
            .with_mapped_port(KAFKA_HOST_PORT, KAFKA_HOST_PORT.tcp())
            .gate_owned()
            .start()
            .await
            .context("start kafka")?;
        std::process::Command::new("docker")
            .args(["rm", "-f", SCHEMA_REGISTRY_NAME])
            .output()
            .ok();
        let sr =
            GenericImage::new(SCHEMA_REGISTRY_IMAGE.0, SCHEMA_REGISTRY_IMAGE.1)
                .with_exposed_port(8081.tcp())
                .with_wait_for(WaitFor::Duration {
                    length: Duration::from_secs(5),
                })
                .with_network(NETWORK)
                .with_env_var("SCHEMA_REGISTRY_HOST_NAME", "schema-registry")
                .with_env_var(
                    "SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS",
                    format!("PLAINTEXT://{KAFKA_NAME}:{KAFKA_INTERNAL_PORT}"),
                )
                .with_env_var(
                    "SCHEMA_REGISTRY_LISTENERS",
                    "http://0.0.0.0:8081",
                )
                .with_container_name(SCHEMA_REGISTRY_NAME)
                .gate_owned()
                .start()
                .await
                .context("start schema registry")?;
        std::process::Command::new("docker")
            .args(["rm", "-f", MYSQL_NAME])
            .output()
            .ok();
        let mysql = GenericImage::new(MYSQL_IMAGE.0, MYSQL_IMAGE.1)
            .with_wait_for(WaitFor::message_on_stderr(
                "ready for connections. Version: '8.4",
            ))
            .with_env_var("MYSQL_ROOT_PASSWORD", PW)
            .with_container_name(MYSQL_NAME)
            .with_network(NETWORK)
            .with_cmd(vec![
                "--server-id=60",
                "--log-bin=mysql-bin",
                "--binlog-format=ROW",
                "--binlog-row-image=FULL",
                "--gtid-mode=ON",
                "--enforce-gtid-consistency=ON",
                "--max-allowed-packet=256M",
            ])
            .gate_owned()
            .start()
            .await
            .context("start mysql")?;
        let pg = GenericImage::new(POSTGRES_IMAGE.0, POSTGRES_IMAGE.1)
            .with_wait_for(WaitFor::message_on_stderr(
                "database system is ready to accept connections",
            ))
            .with_env_var("POSTGRES_PASSWORD", PW)
            .with_cmd([
                "postgres",
                "-c",
                "wal_level=logical",
                "-c",
                "max_replication_slots=64",
                "-c",
                "max_wal_senders=64",
            ])
            .gate_owned()
            .start()
            .await
            .context("start postgres")?;
        let state = if state_pg {
            let c = GenericImage::new(POSTGRES_IMAGE.0, POSTGRES_IMAGE.1)
                .with_wait_for(WaitFor::message_on_stderr(
                    "database system is ready to accept connections",
                ))
                .with_env_var("POSTGRES_PASSWORD", PW)
                .with_cmd([
                    "postgres",
                    "-c",
                    "shared_preload_libraries=pg_stat_statements",
                    "-c",
                    "pg_stat_statements.max=10000",
                    "-c",
                    "max_connections=300",
                ])
                .gate_owned()
                .start()
                .await
                .context("start state postgres")?;
            Some(c)
        } else {
            None
        };
        let s3 = s3_test_server::shared().await;
        s3.create_bucket(BUCKET).await.context("bucket")?;
        // On the harness network too, for Kafka Connect's S3 sink.
        let joined = std::process::Command::new("docker")
            .args(["network", "connect", "--alias", S3_NAME, NETWORK, s3.id()])
            .output()
            .context("docker network connect")?;
        if !joined.status.success()
            && !String::from_utf8_lossy(&joined.stderr)
                .contains("already exists")
        {
            bail!(
                "attach the S3 server to {NETWORK}: {}",
                String::from_utf8_lossy(&joined.stderr)
            );
        }
        let infra = Infra {
            _kafka: kafka,
            sr,
            mysql,
            pg,
            state,
            s3,
        };
        if infra.state.is_some() {
            infra
                .state_exec(
                    "postgres",
                    "CREATE EXTENSION IF NOT EXISTS pg_stat_statements",
                )
                .await?;
        }
        let deadline = Instant::now() + Duration::from_secs(180);
        loop {
            let sr_ok =
                reqwest::get(format!("{}/subjects", infra.sr_url().await))
                    .await
                    .is_ok_and(|r| r.status().is_success());
            let my_ok = mysql_async::Conn::new(
                sources::mysql::connect_opts(&infra.mysql_dsn().await).unwrap(),
            )
            .await
            .is_ok();
            let pg_ok = tokio_postgres::connect(
                &infra.pg_dsn().await,
                tokio_postgres::NoTls,
            )
            .await
            .is_ok();
            if sr_ok && my_ok && pg_ok {
                break;
            }
            if Instant::now() > deadline {
                bail!("infrastructure never ready");
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        Ok(infra)
    }

    async fn sr_url(&self) -> String {
        format!(
            "http://127.0.0.1:{}",
            self.sr.get_host_port_ipv4(8081).await.unwrap()
        )
    }

    async fn mysql_dsn(&self) -> String {
        let port = self.mysql.get_host_port_ipv4(3306).await.unwrap();
        format!("mysql://root:{PW}@127.0.0.1:{port}/?ssl-mode=DISABLED")
    }

    async fn pg_dsn(&self) -> String {
        let port = self.pg.get_host_port_ipv4(5432).await.unwrap();
        format!(
            "host=127.0.0.1 port={port} user=postgres password={PW} dbname=postgres sslmode=disable"
        )
    }

    async fn state_dsn(&self, db: &str) -> Option<String> {
        let c = self.state.as_ref()?;
        let port = c.get_host_port_ipv4(5432).await.ok()?;
        Some(format!(
            "host=127.0.0.1 port={port} user=postgres password={PW} dbname={db} sslmode=disable"
        ))
    }

    async fn state_client(&self, db: &str) -> Result<tokio_postgres::Client> {
        let dsn = self
            .state_dsn(db)
            .await
            .ok_or_else(|| anyhow!("no state store"))?;
        let (c, conn) =
            tokio_postgres::connect(&dsn, tokio_postgres::NoTls).await?;
        tokio::spawn(conn);
        Ok(c)
    }

    async fn state_exec(&self, db: &str, stmt: &str) -> Result<()> {
        self.state_client(db).await?.batch_execute(stmt).await?;
        Ok(())
    }

    /// Reads of the key-value table in `db` so far (pg_stat_statements).
    async fn state_reads(&self, db: &str) -> Option<u64> {
        let c = self.state_client("postgres").await.ok()?;
        let row = c
            .query_one(
                "SELECT coalesce(sum(s.calls), 0)::bigint FROM pg_stat_statements s \
                 JOIN pg_database d ON d.oid = s.dbid \
                 WHERE d.datname = $1 AND s.query ILIKE 'select%df_kv%'",
                &[&db],
            )
            .await
            .ok()?;
        Some(row.get::<_, i64>(0) as u64)
    }

    /// The source's current WAL insert position, as a number.
    async fn wal_insert_lsn(&self) -> Option<u64> {
        let (c, conn) = tokio_postgres::connect(
            &self.pg_dsn().await,
            tokio_postgres::NoTls,
        )
        .await
        .ok()?;
        tokio::spawn(conn);
        let row = c
            .query_one("SELECT pg_current_wal_insert_lsn()::text", &[])
            .await
            .ok()?;
        parse_lsn(&row.get::<_, String>(0))
    }

    /// The source slot's confirmed_flush_lsn, as a number.
    async fn confirmed_flush(&self, slot: &str) -> Option<u64> {
        let (c, conn) = tokio_postgres::connect(
            &self.pg_dsn().await,
            tokio_postgres::NoTls,
        )
        .await
        .ok()?;
        tokio::spawn(conn);
        let row = c
            .query_opt(
                "SELECT confirmed_flush_lsn::text FROM pg_replication_slots \
                 WHERE slot_name = $1",
                &[&slot],
            )
            .await
            .ok()??;
        let text: Option<String> = row.get(0);
        parse_lsn(&text?)
    }

    /// Remove this run's containers and their anonymous volumes.
    fn cleanup(&self) {
        let state = self.state.as_ref().map(|c| c.id());
        for id in [
            Some(self._kafka.id()),
            Some(self.sr.id()),
            Some(self.mysql.id()),
            Some(self.pg.id()),
            state,
        ]
        .into_iter()
        .flatten()
        {
            std::process::Command::new("docker")
                .args(["rm", "-f", "-v", id])
                .output()
                .ok();
        }
        s3_test_server::remove_shared();
    }

    fn container_id(&self, engine: Engine) -> String {
        match engine {
            Engine::Mysql => self.mysql.id().to_string(),
            Engine::Postgres => self.pg.id().to_string(),
        }
    }

    /// The database container's cumulative CPU (cgroup v2), microseconds.
    fn db_cpu_usec(&self, engine: Engine) -> Option<u64> {
        let id = self.container_id(engine);
        let stat = std::fs::read_to_string(format!(
            "/sys/fs/cgroup/system.slice/docker-{id}.scope/cpu.stat"
        ))
        .ok()?;
        stat.lines()
            .find_map(|l| l.strip_prefix("usage_usec "))
            .and_then(|v| v.trim().parse().ok())
    }

    async fn exec(&self, engine: Engine, stmts: &[String]) -> Result<()> {
        match engine {
            Engine::Mysql => {
                let mut c = mysql_async::Conn::new(
                    sources::mysql::connect_opts(&self.mysql_dsn().await)
                        .unwrap(),
                )
                .await?;
                c.query_drop("SET SESSION time_zone = '+00:00'").await?;
                for s in stmts {
                    c.query_drop(s).await.with_context(|| truncate(s))?;
                }
                c.disconnect().await?;
            }
            Engine::Postgres => {
                let (c, conn) = tokio_postgres::connect(
                    &self.pg_dsn().await,
                    tokio_postgres::NoTls,
                )
                .await?;
                tokio::spawn(conn);
                for s in stmts {
                    c.batch_execute(s).await.with_context(|| truncate(s))?;
                }
            }
        }
        Ok(())
    }
}

/// One open connection.
enum Sql {
    Mysql(mysql_async::Conn),
    Postgres(tokio_postgres::Client),
}

impl Sql {
    async fn open(infra: &Infra, engine: Engine) -> Result<Sql> {
        Ok(match engine {
            Engine::Mysql => {
                let mut c = mysql_async::Conn::new(
                    sources::mysql::connect_opts(&infra.mysql_dsn().await)
                        .unwrap(),
                )
                .await?;
                c.query_drop("SET SESSION time_zone = '+00:00'").await?;
                Sql::Mysql(c)
            }
            Engine::Postgres => {
                let (c, conn) = tokio_postgres::connect(
                    &infra.pg_dsn().await,
                    tokio_postgres::NoTls,
                )
                .await?;
                tokio::spawn(conn);
                Sql::Postgres(c)
            }
        })
    }

    async fn exec(&mut self, stmt: &str) -> Result<()> {
        match self {
            Sql::Mysql(c) => c.query_drop(stmt).await?,
            Sql::Postgres(c) => c.batch_execute(stmt).await?,
        }
        Ok(())
    }
}

fn truncate(s: &str) -> String {
    s.chars().take(200).collect()
}

// ---------------------------------------------------------------------------
// The process under test
// ---------------------------------------------------------------------------

/// A system under test: a DeltaForge release binary, or Debezium on Kafka
/// Connect (`--binary label=debezium`).
#[derive(Clone, Debug)]
enum System {
    DeltaForge(PathBuf),
    Debezium(debezium::Profile),
}

/// The running system of one run: a DeltaForge process of its own, or
/// the invocation's shared (warmed-up) Kafka Connect worker.
enum Sut<'a> {
    Df(Box<Process>),
    Dbz(&'a debezium::Connect),
}

impl Sut<'_> {
    fn cpu_secs(&self) -> f64 {
        match self {
            Sut::Df(p) => p.cpu_secs(),
            Sut::Dbz(c) => {
                let (user, sys) = c.cpu_split();
                user + sys
            }
        }
    }

    fn sys_secs(&self) -> f64 {
        match self {
            Sut::Df(p) => p.sys_secs(),
            Sut::Dbz(c) => c.cpu_split().1,
        }
    }

    /// Process kernel counters (DeltaForge only; zeros for a container).
    fn kernel_counts(&self) -> [u64; 5] {
        match self {
            Sut::Df(p) => p.kernel_counts(),
            Sut::Dbz(_) => [0; 5],
        }
    }

    fn rss_kib(&self) -> u64 {
        match self {
            Sut::Df(p) => p.rss_kib(),
            Sut::Dbz(c) => c.rss_kib(),
        }
    }

    async fn stop(self) -> Option<u64> {
        match self {
            Sut::Df(p) => p.stop().await,
            // The shared worker outlives the run.
            Sut::Dbz(_) => None,
        }
    }
}

struct Process {
    /// What it was launched with (a restart launches the same).
    binary: PathBuf,
    dir: PathBuf,
    state_dsn: Option<String>,
    /// Extra environment (a measurement build's settings).
    env: Vec<(String, String)>,
    /// The running launch (none while down).
    child: tokio::sync::Mutex<Option<tokio::process::Child>>,
    /// The runner's own process: the one listening on the API address (the
    /// started command itself, or a process it runs, e.g. under a wrapper).
    pid: AtomicU32,
    /// The executable that process runs.
    exe: std::sync::Mutex<PathBuf>,
    /// The latest launch's standard error.
    stderr: std::sync::Mutex<PathBuf>,
    launches: AtomicU32,
}

/// Refuse to start a runner while anything answers on the API address or
/// holds the API or metrics port: a leftover runner would serve the run.
async fn ports_free() -> Result<()> {
    if reqwest::get(format!("http://{API}/health")).await.is_ok() {
        bail!("something answers on {API} before the run (a leftover runner?)");
    }
    for addr in [API, METRICS] {
        std::net::TcpListener::bind(addr).with_context(|| {
            format!("{addr} is in use before the run (a leftover runner?)")
        })?;
    }
    Ok(())
}

/// The process listening on TCP `port` (IPv4 or IPv6), from `/proc`.
fn listener_pid(port: u16) -> Option<u32> {
    let inodes: Vec<String> = ["/proc/net/tcp", "/proc/net/tcp6"]
        .iter()
        .filter_map(|f| std::fs::read_to_string(f).ok())
        .flat_map(|t| {
            t.lines()
                .skip(1)
                .filter_map(|l| {
                    let f: Vec<&str> = l.split_whitespace().collect();
                    let local_port = f.get(1)?.rsplit_once(':')?.1;
                    let inode = f.get(9)?;
                    (u16::from_str_radix(local_port, 16).ok()? == port
                        && *f.get(3)? == "0A")
                        .then(|| format!("socket:[{inode}]"))
                })
                .collect::<Vec<_>>()
        })
        .collect();
    std::fs::read_dir("/proc").ok()?.flatten().find_map(|e| {
        let pid: u32 = e.file_name().to_str()?.parse().ok()?;
        std::fs::read_dir(e.path().join("fd"))
            .ok()?
            .flatten()
            .find_map(|fd| {
                let target = std::fs::read_link(fd.path()).ok()?;
                inodes
                    .iter()
                    .any(|i| target.as_os_str() == i.as_str())
                    .then_some(pid)
            })
    })
}

/// Whether `pid` is `ancestor` or runs under it.
fn descends_from(mut pid: u32, ancestor: u32) -> bool {
    while pid > 1 {
        if pid == ancestor {
            return true;
        }
        let Some(ppid) = std::fs::read_to_string(format!("/proc/{pid}/stat"))
            .ok()
            .and_then(|s| {
                s.rsplit_once(')')?
                    .1
                    .split_whitespace()
                    .nth(1)?
                    .parse()
                    .ok()
            })
        else {
            return false;
        };
        pid = ppid;
    }
    false
}

/// A `/proc/<pid>/status` field in KiB.
fn status_kib(status: &str, field: &str) -> Option<u64> {
    status.lines().find_map(|l| {
        let v = l.strip_prefix(field)?.strip_prefix(':')?;
        v.trim().trim_end_matches("kB").trim().parse().ok()
    })
}

/// The SHA-256 of a file, as `sha256sum` prints it.
fn sha256(path: &Path) -> Option<String> {
    let out = std::process::Command::new("sha256sum")
        .arg(path)
        .output()
        .ok()?;
    String::from_utf8(out.stdout)
        .ok()?
        .split_whitespace()
        .next()
        .map(str::to_string)
}

/// The prefix of measurement builds' settings (`DELTAFORGE_PERF_*`): a
/// runner gets only those its run sets, never the harness's own.
const PERF_ENV_PREFIX: &str = "DELTAFORGE_PERF_";

/// A runner's command on `dir`'s state store (or `state_dsn`): its
/// addresses and log level, every inherited measurement setting (of the
/// variable names `inherited`) removed, then the run's own (`env`) set.
fn runner_command(
    binary: &Path,
    dir: &Path,
    state_dsn: Option<&str>,
    env: &[(String, String)],
    inherited: impl IntoIterator<Item = String>,
) -> tokio::process::Command {
    let mut cmd = tokio::process::Command::new(binary);
    cmd.args(["--api-addr", API, "--metrics-addr", METRICS]);
    match state_dsn {
        Some(dsn) => {
            cmd.args(["--storage-backend", "postgres", "--storage-dsn", dsn])
        }
        None => cmd.arg("--storage-path").arg(dir.join("state.db")),
    };
    for name in inherited {
        if name.starts_with(PERF_ENV_PREFIX) {
            cmd.env_remove(name);
        }
    }
    cmd
        // `PERF_RUST_LOG` (diagnostics, e.g. the proof trace) or warnings.
        .env(
            "RUST_LOG",
            std::env::var("PERF_RUST_LOG")
                .ok()
                .or_else(|| RUNNER_LOG.get().cloned())
                .unwrap_or_else(|| "warn".into()),
        )
        .env("_RJEM_MALLOC_CONF", "stats_print:true")
        .envs(env.iter().map(|(k, v)| (k, v)));
    cmd
}

/// Launch a runner's command (its `binary`, in `dir`) and wait until it
/// serves its API; the API must be served by the process just started (or
/// one it runs). Its standard error goes to `stderr`.
async fn launch(
    mut cmd: tokio::process::Command,
    binary: &Path,
    dir: &Path,
    stderr: &Path,
) -> Result<(tokio::process::Child, u32, PathBuf)> {
    std::fs::create_dir_all(dir)?;
    ports_free().await?;
    let mut child = cmd
        .stdout(std::fs::File::create(stderr.with_extension("out"))?)
        .stderr(std::fs::File::create(stderr)?)
        .kill_on_drop(true)
        .spawn()
        .with_context(|| format!("start {}", binary.display()))?;
    let child_pid = child.id().ok_or_else(|| anyhow!("no pid"))?;
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if let Some(status) = child.try_wait()? {
            bail!(
                "{} exited before becoming healthy: {status}",
                binary.display()
            );
        }
        if reqwest::get(format!("http://{API}/health"))
            .await
            .is_ok_and(|r| r.status().is_success())
        {
            break;
        }
        if Instant::now() > deadline {
            bail!("{} never became healthy", binary.display());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let api_port: u16 = API
        .rsplit_once(':')
        .and_then(|(_, p)| p.parse().ok())
        .unwrap_or(0);
    let pid = listener_pid(api_port)
        .ok_or_else(|| anyhow!("no process found listening on {API}"))?;
    if !descends_from(pid, child_pid) {
        bail!(
            "{API} is served by pid {pid}, not by the started runner ({child_pid})"
        );
    }
    let exe = std::fs::read_link(format!("/proc/{pid}/exe"))?;
    Ok((child, pid, exe))
}

impl Process {
    async fn start(
        binary: &Path,
        dir: &Path,
        state_dsn: Option<&str>,
    ) -> Result<Process> {
        Self::start_with_env(binary, dir, state_dsn, Vec::new()).await
    }

    /// [`Self::start`] with extra environment, kept for every relaunch.
    async fn start_with_env(
        binary: &Path,
        dir: &Path,
        state_dsn: Option<&str>,
        env: Vec<(String, String)>,
    ) -> Result<Process> {
        let p = Self::unlaunched(binary, dir, state_dsn, env);
        p.up().await?;
        Ok(p)
    }

    /// A runner not launched yet: [`Self::up`] launches it.
    fn unlaunched(
        binary: &Path,
        dir: &Path,
        state_dsn: Option<&str>,
        env: Vec<(String, String)>,
    ) -> Process {
        Process {
            binary: binary.to_path_buf(),
            dir: dir.to_path_buf(),
            state_dsn: state_dsn.map(str::to_string),
            env,
            child: tokio::sync::Mutex::new(None),
            pid: AtomicU32::new(0),
            exe: std::sync::Mutex::new(PathBuf::new()),
            stderr: std::sync::Mutex::new(dir.join("stderr.log")),
            launches: AtomicU32::new(0),
        }
    }

    /// Launch `n`'s command (the first is 1) and its standard error: every
    /// launch runs the same binary on the same state store with the same
    /// environment ([`runner_command`], the harness's own measurement
    /// settings, named in `inherited`, removed).
    fn command(
        &self,
        n: u32,
        inherited: impl IntoIterator<Item = String>,
    ) -> (tokio::process::Command, PathBuf) {
        let stderr = match n {
            1 => self.dir.join("stderr.log"),
            n => self.dir.join(format!("stderr-{n}.log")),
        };
        let cmd = runner_command(
            &self.binary,
            &self.dir,
            self.state_dsn.as_deref(),
            &self.env,
            inherited,
        );
        (cmd, stderr)
    }

    fn pid(&self) -> u32 {
        self.pid.load(Ordering::SeqCst)
    }

    fn exe(&self) -> PathBuf {
        self.exe.lock().unwrap().clone()
    }

    fn stderr(&self) -> PathBuf {
        self.stderr.lock().unwrap().clone()
    }

    /// Stop the runner (SIGTERM, then SIGKILL after 30 s) and wait for it.
    async fn down(&self) {
        let pid = self.pid().to_string();
        std::process::Command::new("kill")
            .args(["-TERM", &pid])
            .output()
            .ok();
        let mut guard = self.child.lock().await;
        if let Some(child) = guard.as_mut()
            && tokio::time::timeout(Duration::from_secs(30), child.wait())
                .await
                .is_err()
        {
            std::process::Command::new("kill")
                .args(["-KILL", &pid])
                .output()
                .ok();
            child.kill().await.ok();
        }
        *guard = None;
    }

    /// Kill the runner at once (SIGKILL: no shutdown, no final commit) and
    /// wait for it.
    async fn kill(&self) {
        std::process::Command::new("kill")
            .args(["-KILL", &self.pid().to_string()])
            .output()
            .ok();
        let mut guard = self.child.lock().await;
        if let Some(child) = guard.as_mut() {
            child.kill().await.ok();
        }
        *guard = None;
    }

    /// The operator step after a crash: the server's store gate is held by
    /// design until it is broken for an owner that is no longer running
    /// (`store-gate status`, then `store-gate break --owner`). Refuses while
    /// the recorded process is alive. Returns the owner it released.
    fn break_gate(&self) -> Result<String> {
        let gate = |args: &[&str]| -> Result<String> {
            let mut cmd = std::process::Command::new(&self.binary);
            cmd.arg("store-gate").args(args);
            match &self.state_dsn {
                Some(dsn) => cmd.args([
                    "--storage-backend",
                    "postgres",
                    "--storage-dsn",
                    dsn,
                ]),
                None => {
                    cmd.arg("--storage-path").arg(self.dir.join("state.db"))
                }
            };
            let out = cmd.output().context("store-gate")?;
            let text = format!(
                "{}{}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            );
            if !out.status.success() {
                bail!("store-gate {}: {text}", args[0]);
            }
            Ok(text)
        };
        let status = gate(&["status"])?;
        let field = |name: &str| {
            status
                .split(name)
                .nth(1)
                .and_then(|r| r.split([',', ')']).next())
                .map(str::trim)
                .map(str::to_string)
        };
        let owner = field("owner ")
            .ok_or_else(|| anyhow!("no gate owner in: {status}"))?;
        let pid =
            field("pid ").ok_or_else(|| anyhow!("no gate pid in: {status}"))?;
        if Path::new(&format!("/proc/{pid}")).exists() {
            bail!("the gate's owner (pid {pid}) is still running");
        }
        gate(&["break", "--owner", &owner])?;
        Ok(owner)
    }

    /// Launch the runner: first, or again as it was first launched (the
    /// same binary, state store and environment), with the same checks.
    async fn up(&self) -> Result<()> {
        let n = self.launches.fetch_add(1, Ordering::SeqCst) + 1;
        let (cmd, stderr) = self.command(
            n,
            std::env::vars_os().filter_map(|(k, _)| k.into_string().ok()),
        );
        let (child, pid, exe) =
            launch(cmd, &self.binary, &self.dir, &stderr).await?;
        *self.child.lock().await = Some(child);
        self.pid.store(pid, Ordering::SeqCst);
        *self.exe.lock().unwrap() = exe;
        *self.stderr.lock().unwrap() = stderr;
        Ok(())
    }

    /// utime + stime, seconds.
    fn cpu_secs(&self) -> f64 {
        let (user, sys) = self.cpu_split();
        user + sys
    }

    /// Kernel counters: read and write system calls (`/proc/<pid>/io`
    /// `syscr`, `syscw`), the main thread's voluntary and involuntary
    /// context switches, and the process's minor page faults.
    fn kernel_counts(&self) -> [u64; 5] {
        let read = |file: &str| {
            std::fs::read_to_string(format!("/proc/{}/{file}", self.pid()))
                .unwrap_or_default()
        };
        let field = |text: &str, name: &str| {
            text.lines()
                .find_map(|l| l.strip_prefix(name))
                .and_then(|v| v.trim().parse().ok())
                .unwrap_or(0)
        };
        let (io, status, stat) = (read("io"), read("status"), read("stat"));
        // minflt = field 10 (1-based); after the command name, field 3 is
        // the first.
        let minflt = stat
            .rsplit_once(')')
            .and_then(|(_, r)| r.split_whitespace().nth(7))
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);
        [
            field(&io, "syscr:"),
            field(&io, "syscw:"),
            field(&status, "voluntary_ctxt_switches:"),
            field(&status, "nonvoluntary_ctxt_switches:"),
            minflt,
        ]
    }

    /// stime (system time), seconds.
    fn sys_secs(&self) -> f64 {
        self.cpu_split().1
    }

    /// (utime, stime), seconds.
    fn cpu_split(&self) -> (f64, f64) {
        let Ok(stat) =
            std::fs::read_to_string(format!("/proc/{}/stat", self.pid()))
        else {
            return (0.0, 0.0);
        };
        // Fields after the parenthesized command name.
        let rest = stat.rsplit_once(')').map(|(_, r)| r).unwrap_or("");
        let f: Vec<&str> = rest.split_whitespace().collect();
        let ticks = |i: usize| {
            f.get(i).and_then(|v| v.parse::<f64>().ok()).unwrap_or(0.0)
        };
        // utime = field 14, stime = 15 (1-based); `rest` starts at field 3.
        (ticks(11) / 100.0, ticks(12) / 100.0)
    }

    fn rss_kib(&self) -> u64 {
        self.status_kib("VmRSS")
    }

    /// Its anonymous resident memory (`RssAnon`): the heap the allocator
    /// holds, freed pages it keeps included, and the threads' stacks;
    /// not the mapped binary and files.
    fn rss_anon_kib(&self) -> u64 {
        self.status_kib("RssAnon")
    }

    fn status_kib(&self, field: &str) -> u64 {
        std::fs::read_to_string(format!("/proc/{}/status", self.pid()))
            .ok()
            .and_then(|s| status_kib(&s, field))
            .unwrap_or(0)
    }

    /// Stop with SIGTERM; jemalloc's total allocation count from its exit
    /// statistics.
    async fn stop(self) -> Option<u64> {
        let stderr = self.stderr();
        let pid = self.pid().to_string();
        std::process::Command::new("kill")
            .args(["-TERM", &pid])
            .output()
            .ok();
        let mut child = self.child.into_inner()?;
        if tokio::time::timeout(Duration::from_secs(30), child.wait())
            .await
            .is_err()
        {
            // The runner itself too, when it runs under a wrapper.
            std::process::Command::new("kill")
                .args(["-KILL", &pid])
                .output()
                .ok();
            child.kill().await.ok();
            return None;
        }
        alloc_requests(&std::fs::read_to_string(stderr).ok()?)
    }
}

/// The merged arenas' total allocation requests (`nrequests`) from
/// jemalloc's `stats_print`. `nmalloc` counts only the allocations that
/// reached an arena (thread-cache fills), not every request.
fn alloc_requests(stats: &str) -> Option<u64> {
    let merged = &stats[stats.find("Merged arenas stats")?..];
    let header = merged.lines().find(|l| l.contains("nrequests"))?;
    // The header's columns, in the order of the `total:` line's values.
    let column = header.split_whitespace().position(|c| c == "nrequests")?;
    merged
        .lines()
        .find(|l| l.trim_start().starts_with("total:"))
        .and_then(|l| l.split_whitespace().nth(column + 1))
        .and_then(|v| v.parse().ok())
}

async fn api(
    method: reqwest::Method,
    path: &str,
    body: Option<&Value>,
) -> Result<Value> {
    let c = reqwest::Client::new();
    let mut req = c.request(method, format!("http://{API}{path}"));
    if let Some(b) = body {
        req = req.json(b);
    }
    let resp = req.send().await?;
    let status = resp.status();
    let text = resp.text().await?;
    if !status.is_success() {
        bail!("{path}: {status}: {text}");
    }
    Ok(serde_json::from_str(&text).unwrap_or(Value::Null))
}

/// DeltaForge's delivery counters: batches delivered, the events in them,
/// checkpoints committed and Kafka requests sent (librdkafka's broker
/// statistics, refreshed every 5 s).
async fn delivery_counters() -> Option<[f64; 4]> {
    let text = reqwest::get(format!("http://{METRICS}/metrics"))
        .await
        .ok()?
        .text()
        .await
        .ok()?;
    let sum = |name: &str| -> f64 {
        text.lines()
            .filter(|l| {
                l.strip_prefix(name).is_some_and(|rest| {
                    rest.starts_with('{') || rest.starts_with(' ')
                })
            })
            .filter_map(|l| l.rsplit(' ').next()?.parse::<f64>().ok())
            .sum()
    };
    Some([
        sum("deltaforge_batch_events_count"),
        sum("deltaforge_batch_events_sum"),
        sum("deltaforge_checkpoints_total"),
        sum("deltaforge_kafka_requests_total"),
    ])
}

async fn wait_status(name: &str, want: &str) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let v = api(reqwest::Method::GET, &format!("/pipelines/{name}"), None)
            .await?;
        let st = v["status"].as_str().unwrap_or_default().to_string();
        if st == want {
            return Ok(());
        }
        if st == "failed" {
            bail!("{name} failed: {v}");
        }
        if Instant::now() > deadline {
            bail!("{name} never reached {want} (status {st})");
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

// ---------------------------------------------------------------------------
// Sinks: counting what arrives
// ---------------------------------------------------------------------------

/// Arrivals at a Kafka topic: count, bytes and each arrival instant.
#[derive(Default)]
struct Arrivals {
    count: AtomicU64,
    bytes: AtomicU64,
    times: std::sync::Mutex<Vec<Instant>>,
    /// The row ids seen (`after.id`, or `before.id` for a delete), and how
    /// many messages repeated one: delivery is counted per message, so
    /// distinct ids show a missing or duplicated row.
    ids: std::sync::Mutex<std::collections::HashSet<i64>>,
    duplicates: AtomicU64,
    /// Each id's first arrival (a routed cell's latency pairs by id: its
    /// rows are filtered and spread over two topics).
    at_id: std::sync::Mutex<std::collections::HashMap<i64, Instant>>,
    /// A routed cell (`Js::Route`): rows that arrived although filtered out,
    /// or on the wrong topic.
    misrouted: AtomicU64,
    /// The last message's payload.
    last: std::sync::Mutex<Option<Vec<u8>>>,
}

/// The row id of a JSON change event (a number, or a decimal string for a
/// 64-bit integer rendered exactly).
fn row_id(payload: &[u8]) -> Option<i64> {
    let v: Value = serde_json::from_slice(payload).ok()?;
    let image = if v["after"].is_object() {
        &v["after"]
    } else {
        &v["before"]
    };
    match &image["id"] {
        Value::Number(n) => n.as_i64(),
        Value::String(s) => s.parse().ok(),
        _ => None,
    }
}

/// Kafka's bootstrap address on the harness network.
fn bootstrap_internal() -> String {
    format!("{KAFKA_NAME}:{KAFKA_INTERNAL_PORT}")
}

fn brokers() -> String {
    format!("localhost:{KAFKA_HOST_PORT}")
}

async fn create_topic(topic: &str) -> Result<()> {
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .create()?;
    admin
        .create_topics(
            &[NewTopic::new(topic, 1, TopicReplication::Fixed(1))],
            &AdminOptions::new(),
        )
        .await?;
    Ok(())
}

/// Whether a record is a row change: a JSON record with a row id, or a
/// Confluent-framed Avro record whose schema is not a DeltaForge DDL event
/// schema (its subjects, from the registry at `sr`, cached per id). A DDL
/// record (DeltaForge publishes them; Debezium here does not) is not a row.
async fn is_row(
    payload: &[u8],
    sr: Option<&str>,
    cache: &mut BTreeMap<u32, bool>,
) -> bool {
    match (payload.first(), sr) {
        (Some(b'{'), _) => row_id(payload).is_some(),
        (Some(0), Some(sr)) if payload.len() >= 5 => {
            let id = u32::from_be_bytes([
                payload[1], payload[2], payload[3], payload[4],
            ]);
            if let Some(known) = cache.get(&id) {
                return *known;
            }
            let subjects: Vec<String> =
                match reqwest::get(format!("{sr}/schemas/ids/{id}/subjects"))
                    .await
                {
                    Ok(r) => r.json().await.unwrap_or_default(),
                    Err(_) => Vec::new(),
                };
            let row =
                !subjects.iter().any(|s| s.contains("deltaforge.DdlEvent"));
            cache.insert(id, row);
            row
        }
        _ => true,
    }
}

/// A routed cell's rule (`Js::Route`): ids up to `rows` pass when even, and
/// every passed id goes to `topics[0]` when `id % 4 == 0`, else `topics[1]`.
#[derive(Clone)]
struct Route {
    topics: [String; 2],
    rows: i64,
}

impl Route {
    fn holds(&self, id: i64, topic: &str) -> bool {
        (id % 2 == 0 || id > self.rows)
            && topic == self.topics[usize::from(id % 4 != 0)]
    }
}

fn consume(
    topics: &[String],
    arrivals: Arc<Arrivals>,
    sr: Option<String>,
    route: Option<Route>,
) -> Result<tokio::task::JoinHandle<()>> {
    let topic = topics.join(",");
    let c: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .set("group.id", format!("perf-{topic}"))
        .set("auto.offset.reset", "earliest")
        .set("enable.auto.commit", "false")
        .set("fetch.wait.max.ms", "10")
        .create()?;
    c.subscribe(&topics.iter().map(String::as_str).collect::<Vec<_>>())?;
    Ok(tokio::spawn(async move {
        let mut kinds = BTreeMap::new();
        loop {
            match c.recv().await {
                Ok(m) => {
                    let now = Instant::now();
                    let n = m.payload().map_or(0, <[u8]>::len)
                        + m.key().map_or(0, <[u8]>::len);
                    arrivals.bytes.fetch_add(n as u64, Ordering::Relaxed);
                    // Only row changes count as arrivals.
                    let Some(payload) = m.payload() else { continue };
                    if !is_row(payload, sr.as_deref(), &mut kinds).await {
                        continue;
                    }
                    if let Some(id) = m.payload().and_then(row_id) {
                        if !arrivals.ids.lock().unwrap().insert(id) {
                            arrivals.duplicates.fetch_add(1, Ordering::Relaxed);
                        }
                        arrivals.at_id.lock().unwrap().entry(id).or_insert(now);
                        if let Some(r) = &route
                            && !r.holds(id, m.topic())
                        {
                            arrivals.misrouted.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    arrivals.times.lock().unwrap().push(now);
                    *arrivals.last.lock().unwrap() =
                        m.payload().map(<[u8]>::to_vec);
                    arrivals.count.fetch_add(1, Ordering::Release);
                }
                Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
            }
        }
    }))
}

/// Rows and bytes of the Parquet data objects under `prefix`.
async fn parquet_rows(
    store: &Arc<dyn object_store::ObjectStore>,
    prefix: &str,
    seen: &mut BTreeMap<String, (u64, u64)>,
) -> Result<(u64, u64)> {
    use futures::TryStreamExt;
    let listed: Vec<object_store::ObjectMeta> = store
        .list(Some(&object_store::path::Path::from(prefix)))
        .try_collect()
        .await
        .unwrap_or_default();
    for o in listed {
        let key = o.location.to_string();
        if !key.ends_with(".parquet") || seen.contains_key(&key) {
            continue;
        }
        let reader = parquet::arrow::async_reader::ParquetObjectReader::new(
            Arc::clone(store),
            o.location.clone(),
        )
        .with_file_size(o.size);
        let Ok(builder) =
            parquet::arrow::ParquetRecordBatchStreamBuilder::new(reader).await
        else {
            continue;
        };
        let rows = builder.metadata().file_metadata().num_rows() as u64;
        seen.insert(key, (rows, o.size));
    }
    Ok(seen
        .values()
        .fold((0, 0), |(r, b), (r2, b2)| (r + r2, b + b2)))
}

// ---------------------------------------------------------------------------
// A run
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
fn pipeline_spec(
    infra_dsn: &str,
    sr: &str,
    s3_endpoint: &str,
    cell: &Cell,
    name: &str,
    ns: &str,
    topic: &str,
    prefix: &str,
    sink_extra: Option<&Value>,
    rows: usize,
) -> Value {
    // A snapshot chunk that a batch cuts mid-chunk reaches the durable S3
    // sink without a boundary, which it refuses (a defect of both
    // versions): Parquet snapshots use chunks that divide the batch limit
    // (2000) and a 1 s timer (far longer than reading a 1000-row chunk, and
    // short enough not to hold barriers), so every batch ends at a chunk
    // boundary.
    let snapshot = if cell.mode != Mode::Snapshot {
        json!({"mode": "never"})
    } else if cell.sink == Sink::Parquet {
        json!({"mode": "initial", "chunk_size": 1000})
    } else if let Some(n) = cell.intra {
        json!({"mode": "initial", "intra_table_parallel": true, "max_parallel_chunks": n})
    } else {
        json!({"mode": "initial"})
    };
    let tables = table_names(ns, cell.tables);
    let source = match cell.engine {
        Engine::Mysql => json!({
            "type": "mysql",
            "config": {
                "id": name,
                "dsn": format!("{infra_dsn}"),
                "tables": tables,
                "snapshot": snapshot,
            }
        }),
        Engine::Postgres => json!({
            "type": "postgres",
            "config": {
                "id": name,
                "dsn": infra_dsn,
                "slot": name.replace('-', "_"),
                "publication": format!("pub_{ns}"),
                "tables": tables,
                "snapshot": snapshot,
            }
        }),
    };
    let sink = match cell.sink {
        Sink::Json => json!({"type": "kafka", "config": {
            "id": "kafka", "brokers": brokers(),
            "client_conf": {"security.protocol": "plaintext"}, "topic": topic,
            "envelope": {"type": "native"}, "encoding": "json", "required": true}}),
        Sink::Avro => json!({"type": "kafka", "config": {
            "id": "kafka", "brokers": brokers(),
            "client_conf": {"security.protocol": "plaintext"}, "topic": topic,
            "envelope": {"type": "native"}, "required": true,
            "encoding": {"type": "avro", "schema_registry_url": sr}}}),
        Sink::Parquet => json!({"type": "s3", "config": {
            "id": "s3", "bucket": BUCKET, "prefix": prefix, "region": "us-east-1",
            "endpoint": s3_endpoint, "access_key_id": s3_test_server::ACCESS_KEY,
            "secret_access_key": s3_test_server::SECRET_KEY, "format": "parquet",
            "required": true}}),
    };
    let processors = match cell.js {
        Js::Off => json!([]),
        Js::Tag => json!([{"type": "javascript", "id": "js", "inline":
            "function processBatch(events) { return events.map(e => { if (e.after) { e.after.tagged = true; } return e; }); }"}]),
        // Debezium's Filter and ContentBasedRouter do the same per record.
        Js::Route => {
            let [a, b] = debezium::route_topics(topic);
            json!([{"type": "javascript", "id": "js", "inline": format!(
                "function processBatch(events) {{ const out = []; for (const e of events) {{ \
                 if (!e.after) continue; const id = Number(e.after.id); \
                 if (id % 2 !== 0 && id <= {rows}) continue; \
                 e.route({{topic: id % 4 === 0 ? '{a}' : '{b}'}}); out.push(e); }} return out; }}"
            )}])
        }
    };
    let mut sink = sink;
    if let Some(Value::Object(extra)) = sink_extra {
        for (k, v) in extra {
            sink["config"][k] = v.clone();
        }
    }
    let mut spec = json!({
        "source": source,
        "processors": processors,
        "sinks": [sink],
    });
    if let Some(b) = cell.batch {
        spec["batch"] = json!({"max_events": b});
    }
    if cell.mode == Mode::Snapshot && cell.sink == Sink::Parquet {
        spec["batch"] = json!({"max_ms": 1000});
    }
    if let Some(Value::Object(extra)) = DF_BATCH.get() {
        if !spec["batch"].is_object() {
            spec["batch"] = json!({});
        }
        for (k, v) in extra {
            spec["batch"][k] = v.clone();
        }
    }
    json!({
        "apiVersion": "deltaforge/v1",
        "kind": "Pipeline",
        "metadata": {"name": name, "tenant": "perf"},
        "spec": spec,
    })
}

/// The runners' log filter when `PERF_RUST_LOG` is not set (the scaling
/// study adds the proof trace).
static RUNNER_LOG: std::sync::OnceLock<String> = std::sync::OnceLock::new();

/// Batch settings added to every DeltaForge pipeline (`--df-batch`).
static DF_BATCH: std::sync::OnceLock<Value> = std::sync::OnceLock::new();
/// `--df-sink` settings by system label.
static DF_SINK: std::sync::OnceLock<BTreeMap<String, Value>> =
    std::sync::OnceLock::new();

#[derive(Debug, Default, Clone)]
struct Measured {
    ok: bool,
    error: Option<String>,
    rows: u64,
    secs: f64,
    rows_per_sec: f64,
    cpu_secs: f64,
    /// The system (kernel) part of `cpu_secs`.
    sys_secs: f64,
    /// DeltaForge's batches, events in them, checkpoint commits and Kafka
    /// requests in the window (`--delivery-stats`).
    delivery: Option<[f64; 4]>,
    /// Distinct row ids that arrived (JSON sinks), and duplicated messages.
    distinct_rows: Option<u64>,
    duplicates: Option<u64>,
    /// Read and write system calls, the main thread's voluntary and
    /// involuntary context switches, and minor page faults in the window.
    kernel: [u64; 5],
    rss_peak_mib: f64,
    db_cpu_secs: Option<f64>,
    out_bytes: u64,
    allocs: Option<u64>,
    lat_p50_ms: Option<f64>,
    lat_p95_ms: Option<f64>,
    lat_p99_ms: Option<f64>,
    lat_max_ms: Option<f64>,
    /// Seconds from the start of delivery to the first measured row
    /// (a catch-up's time to resume).
    first_row_s: Option<f64>,
    /// DDL during streaming: the statements run, the worst latency of the
    /// rows committed within 2 s after one, and whether the last row
    /// (JSON) carries every column added.
    ddls: Option<usize>,
    /// A crash: seconds from the kill until the restarted system serves
    /// again, and until the first row it delivers.
    restart_s: Option<f64>,
    recovery_s: Option<f64>,
    /// The operator step a crash needed before the restart: DeltaForge's
    /// store gate broken for this owner (Debezium needs none).
    gate_broken: Option<String>,
    /// Parquet: the data objects the measured rows were written in, and
    /// seconds until all but the last object's 2,000 rows were visible.
    objects: Option<u64>,
    bulk_s: Option<f64>,
    after_ddl_max_ms: Option<f64>,
    ddl_columns_ok: Option<bool>,
    /// State-store key-value reads in the measured window (PostgreSQL state
    /// store only).
    kv_reads: Option<u64>,
    /// `deltaforge_wal_feedback_reads_total` in the window (when exported).
    feedback_reads: Option<u64>,
    feedback_staleness_s: Option<f64>,
    /// The process that ran the pipeline (DeltaForge), and the executable
    /// it ran with its SHA-256 (DeltaForge), or the worker image (Debezium).
    pid: Option<u32>,
    binary: Option<String>,
    binary_sha256: Option<String>,
    /// Per thread group over the window (see `threads`).
    threads: Option<Value>,
    /// An instrumented runner's own attribution (its `ATTR {json}` line).
    attribution: Option<Value>,
}

impl Measured {
    fn json(&self) -> Value {
        json!({
            "ok": self.ok, "error": self.error, "rows": self.rows, "secs": self.secs,
            "rows_per_sec": self.rows_per_sec, "cpu_secs": self.cpu_secs,
            "sys_secs": self.sys_secs,
            "distinct_rows": self.distinct_rows, "duplicates": self.duplicates,
            "batches": self.delivery.map(|d| d[0]),
            "batch_events": self.delivery.map(|d| d[1]),
            "checkpoints": self.delivery.map(|d| d[2]),
            "kafka_requests": self.delivery.map(|d| d[3]), "syscr": self.kernel[0],
            "syscw": self.kernel[1], "vcsw": self.kernel[2],
            "ivcsw": self.kernel[3], "minflt": self.kernel[4],
            "rss_peak_mib": self.rss_peak_mib, "db_cpu_secs": self.db_cpu_secs,
            "out_bytes": self.out_bytes, "allocs": self.allocs,
            "lat_p50_ms": self.lat_p50_ms, "lat_p95_ms": self.lat_p95_ms,
            "lat_p99_ms": self.lat_p99_ms, "lat_max_ms": self.lat_max_ms,
            "first_row_s": self.first_row_s,
            "ddls": self.ddls, "after_ddl_max_ms": self.after_ddl_max_ms,
            "restart_s": self.restart_s, "recovery_s": self.recovery_s, "gate_broken": self.gate_broken, "objects": self.objects, "bulk_s": self.bulk_s,
            "ddl_columns_ok": self.ddl_columns_ok,
            "kv_reads": self.kv_reads, "feedback_reads": self.feedback_reads,
            "feedback_staleness_s": self.feedback_staleness_s,
            "pid": self.pid, "binary": self.binary,
            "binary_sha256": self.binary_sha256,
            "threads": self.threads, "attribution": self.attribution,
            // Rates over the window (the delivery counters' window adds
            // only an idle tail).
            "cpu_cores": (self.secs > 0.0).then(|| self.cpu_secs / self.secs),
            "batches_per_sec": self.delivery.map(|d| d[0] / self.secs),
            "checkpoints_per_sec": self.delivery.map(|d| d[2] / self.secs),
            "kafka_requests_per_sec": self.delivery.map(|d| d[3] / self.secs),
        })
    }
}

fn parse_lsn(text: &str) -> Option<u64> {
    let (hi, lo) = text.split_once('/')?;
    Some(
        (u64::from_str_radix(hi, 16).ok()? << 32)
            | u64::from_str_radix(lo, 16).ok()?,
    )
}

/// `deltaforge_wal_feedback_reads_total` summed over its series; `None` when
/// the binary does not export it.
async fn feedback_reads() -> Option<u64> {
    let text = reqwest::get(format!("http://{METRICS}/metrics"))
        .await
        .ok()?
        .text()
        .await
        .ok()?;
    let mut found = None;
    for line in text.lines() {
        if line.starts_with("deltaforge_wal_feedback_reads_total")
            && let Some(v) = line.rsplit(' ').next()
            && let Ok(v) = v.parse::<f64>()
        {
            *found.get_or_insert(0u64) += v as u64;
        }
    }
    found
}

#[allow(clippy::too_many_arguments)]
async fn run_once(
    infra: &Infra,
    store: &Arc<dyn object_store::ObjectStore>,
    system: &System,
    connect: Option<&debezium::Connect>,
    idle_allocs: Option<u64>,
    cell: &Cell,
    rows: usize,
    tag: &str,
    dir: &Path,
    args_probe: bool,
    args_delivery: bool,
    sink_extra: Option<&Value>,
) -> Measured {
    match run_inner(
        infra,
        store,
        system,
        connect,
        idle_allocs,
        cell,
        rows,
        tag,
        dir,
        args_probe,
        args_delivery,
        sink_extra,
    )
    .await
    {
        Ok(m) => m,
        Err(e) => Measured {
            ok: false,
            error: Some(format!("{e:#}")),
            ..Default::default()
        },
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_inner(
    infra: &Infra,
    store: &Arc<dyn object_store::ObjectStore>,
    system: &System,
    connect: Option<&debezium::Connect>,
    idle_allocs: Option<u64>,
    cell: &Cell,
    rows: usize,
    tag: &str,
    dir: &Path,
    args_probe: bool,
    args_delivery: bool,
    sink_extra: Option<&Value>,
) -> Result<Measured> {
    let engine = cell.engine;
    let ns = format!("p_{}", tag.replace('-', "_"));
    let name = format!("p-{tag}");
    let dbz = matches!(system, System::Debezium(_));
    let profile = match system {
        System::Debezium(p) => *p,
        System::DeltaForge(_) => debezium::Profile::Defaults,
    };
    if dbz && engine != Engine::Mysql {
        bail!("not measured for Debezium: only MySQL cells");
    }
    // Debezium writes each table to a topic of its own; DeltaForge all to one.
    // A routed cell's rows go to its two topics in both.
    let route = (cell.js == Js::Route).then(|| Route {
        topics: debezium::route_topics(&format!("perf-{tag}")),
        rows: rows as i64,
    });
    let topics: Vec<String> = if let Some(r) = &route {
        r.topics.to_vec()
    } else if dbz {
        table_names(&ns, cell.tables)
            .iter()
            .map(|t| debezium::topic(&format!("perf-{tag}"), t))
            .collect()
    } else {
        vec![format!("perf-{tag}")]
    };
    // DeltaForge's sink topic (a routed cell routes every row elsewhere).
    let topic = if route.is_some() {
        format!("perf-{tag}")
    } else {
        topics[0].clone()
    };
    let prefix = format!("perf/{tag}");

    // Fixture.
    let mut setup = match engine {
        Engine::Mysql => vec![
            format!("DROP DATABASE IF EXISTS {ns}"),
            format!("CREATE DATABASE {ns}"),
        ],
        Engine::Postgres => vec![format!("CREATE SCHEMA {ns}")],
    };
    let tables = table_names(&ns, cell.tables);
    let main_table = tables[0].clone();
    for t in &tables {
        setup.push(create_table(engine, t, cell.shape));
        if engine == Engine::Postgres {
            setup.push(format!("ALTER TABLE {t} REPLICA IDENTITY FULL"));
        }
    }
    if engine == Engine::Postgres {
        setup.push(format!(
            "CREATE PUBLICATION pub_{ns} FOR TABLE {}",
            tables.join(", ")
        ));
    }
    infra.exec(engine, &setup).await?;
    if engine == Engine::Postgres {
        let (c, conn) = tokio_postgres::connect(
            &infra.pg_dsn().await,
            tokio_postgres::NoTls,
        )
        .await?;
        tokio::spawn(conn);
        sources::postgres::postgres_publication::register(
            &c,
            &[format!("pub_{ns}")],
        )
        .await
        .context("register publication")?;
    }
    if cell.mode == Mode::Snapshot {
        // Each table its own disjoint range of rows (and so of ids).
        let per = rows.div_ceil(tables.len());
        for (k, t) in tables.iter().enumerate() {
            let (from, to) = (k * per, ((k + 1) * per).min(rows));
            infra
                .exec(engine, &inserts(engine, t, cell.shape, from, to))
                .await?;
        }
    }

    // Sink observation.
    let arrivals = Arc::new(Arrivals::default());
    // Debezium's Parquet path writes the connector's topic first.
    if dbz && cell.sink == Sink::Parquet {
        for t in &topics {
            create_topic(t).await?;
        }
    }
    let consumer = if cell.sink == Sink::Parquet {
        None
    } else {
        for t in &topics {
            create_topic(t).await?;
        }
        let sr = infra.sr_url().await;
        Some(consume(
            &topics,
            Arc::clone(&arrivals),
            Some(sr),
            route.clone(),
        )?)
    };

    let dsn = match engine {
        Engine::Mysql => infra.mysql_dsn().await,
        Engine::Postgres => infra.pg_dsn().await,
    };
    let spec = pipeline_spec(
        &dsn,
        &infra.sr_url().await,
        &infra.s3.endpoint,
        cell,
        &name,
        &ns,
        &topic,
        &prefix,
        sink_extra,
        rows,
    );
    // The run's exact configuration, beside its results.
    std::fs::create_dir_all(dir).ok();
    std::fs::write(
        dir.join("pipeline.json"),
        serde_json::to_vec_pretty(&spec)?,
    )?;

    let state_db = format!("st_{ns}");
    let state_dsn = if infra.state.is_some() {
        infra
            .state_exec("postgres", &format!("CREATE DATABASE {state_db}"))
            .await?;
        infra.state_dsn(&state_db).await
    } else {
        None
    };
    let slot = name.replace('-', "_");
    let process = match system {
        System::DeltaForge(binary) => Sut::Df(Box::new(
            Process::start(binary, dir, state_dsn.as_deref()).await?,
        )),
        System::Debezium(_) => {
            Sut::Dbz(connect.ok_or_else(|| anyhow!("no Kafka Connect worker"))?)
        }
    };
    // A MySQL server id of its own per Debezium run (the fixture is 60).
    static SERVER_IDS: std::sync::atomic::AtomicU32 =
        std::sync::atomic::AtomicU32::new(10_000);
    let connector = dbz.then(|| {
        debezium::mysql_connector(
            &name,
            tag,
            MYSQL_NAME,
            PW,
            &bootstrap_internal(),
            SERVER_IDS.fetch_add(1, Ordering::Relaxed),
            &ns,
            &table_names(&ns, cell.tables),
            &format!("perf-{tag}"),
            cell.mode == Mode::Snapshot,
            // Parquet goes through Kafka as Avro (`s3_sink`).
            match cell.sink {
                Sink::Avro | Sink::Parquet => debezium::Format::Avro(format!(
                    "http://{SCHEMA_REGISTRY_NAME}:8081"
                )),
                Sink::Json => debezium::Format::Json,
            },
            cell.js,
            rows,
            profile,
        )
    });
    // Debezium to Parquet: its topic, written to S3 by the S3 sink connector
    // as DeltaForge's durable S3 sink writes it (one object per 2,000-row
    // batch).
    let s3_sink = (dbz && cell.sink == Sink::Parquet).then(|| {
        debezium::s3_sink(
            &format!("{name}-s3"),
            &topics,
            &format!("http://{S3_NAME}:9000"),
            BUCKET,
            &prefix,
            s3_test_server::ACCESS_KEY,
            s3_test_server::SECRET_KEY,
            &format!("http://{SCHEMA_REGISTRY_NAME}:8081"),
            2_000,
        )
    });
    if let Some(c) = &connector {
        std::fs::create_dir_all(dir).ok();
        std::fs::write(
            dir.join("connector.json"),
            serde_json::to_string_pretty(c).unwrap_or_default(),
        )
        .ok();
    }
    if let Some(c) = &s3_sink {
        std::fs::write(
            dir.join("s3-sink-connector.json"),
            serde_json::to_string_pretty(c).unwrap_or_default(),
        )
        .ok();
    }
    // Create, pause, resume, check and delete the pipeline (a DeltaForge
    // pipeline, or the Debezium connector).
    let create = || async {
        match &process {
            Sut::Df(_) => api(
                reqwest::Method::POST,
                "/pipelines?unsafe_store_secrets=true",
                Some(&spec),
            )
            .await
            .map(|_| ()),
            Sut::Dbz(c) => {
                if let Some(sink) = &s3_sink {
                    c.create(sink).await?;
                }
                c.create(connector.as_ref().expect("a Debezium run")).await
            }
        }
    };
    let control = |action: &'static str| {
        let name = name.clone();
        let process = &process;
        async move {
            match process {
                Sut::Df(_) => api(
                    reqwest::Method::POST,
                    &format!("/pipelines/{name}/{action}"),
                    None,
                )
                .await
                .map(|_| ()),
                Sut::Dbz(c) if action == "pause" => c.pause(&name).await,
                Sut::Dbz(c) if action == "stop" => {
                    c.stop_connector(&name).await
                }
                Sut::Dbz(c) => c.resume(&name).await,
            }
        }
    };
    let mut parquet_seen = BTreeMap::new();
    // Parquet objects already there before the measured rows.
    let mut objects0 = 0usize;
    let delivered = |seen: &mut BTreeMap<String, (u64, u64)>| {
        let arrivals = Arc::clone(&arrivals);
        let prefix = prefix.clone();
        let store = Arc::clone(store);
        let sink = cell.sink;
        let mut local = std::mem::take(seen);
        async move {
            let r = if sink == Sink::Parquet {
                parquet_rows(&store, &prefix, &mut local).await
            } else {
                Ok((
                    arrivals.count.load(Ordering::Acquire),
                    arrivals.bytes.load(Ordering::Relaxed),
                ))
            };
            (r, local)
        }
    };

    let result = async {
        // Marker rows (CDC and latency) bring streaming up before the
        // measurement; ids are above the fixture's.
        let mut markers = 0u64;
        // Rows already delivered before the measured ones.
        let mut base = 0u64;
        let t0;
        let mut commits: Vec<Instant> = Vec::new();
        // DDL during streaming: how many, and when each completed.
        let mut ddls = 0usize;
        let mut ddl_at: Vec<Instant> = Vec::new();
        // The WAL position just before the last measured transaction: the
        // feedback covers that transaction once confirmed_flush passes it.
        let mut last_tx_lsn: Option<u64> = None;
        let window_start = || async {
            // Debezium's counters first: their reader runs in the worker's
            // cgroup, before its CPU is read.
            let dbz = match (&process, args_delivery) {
                (Sut::Dbz(c), true) => c
                    .counters()
                    .map(|[req, commits]| [f64::NAN, f64::NAN, commits, req]),
                _ => None,
            };
            (
                (
                    process.cpu_secs(),
                    process.sys_secs(),
                    process.kernel_counts(),
                ),
                infra.db_cpu_usec(engine),
                infra.state_reads(&state_db).await,
                feedback_reads().await,
                match (&process, args_delivery) {
                    (Sut::Df(_), true) => delivery_counters().await,
                    _ => dbz,
                },
            )
        };
        let (cpu0, db0, reads0, fb0, dc0);
        // The process tree whose threads are attributed.
        let root_pid = match &process {
            Sut::Df(p) => Some(p.pid()),
            Sut::Dbz(c) => c.pid(),
        };
        let threads0;
        if cell.mode == Mode::Snapshot {
            (cpu0, db0, reads0, fb0, dc0) = window_start().await;
            threads0 = root_pid.map(threads::Snapshot::take);
            t0 = Instant::now();
            create().await?;
        } else {
            create().await?;
            match &process {
                Sut::Df(_) => wait_status(&name, "running").await?,
                Sut::Dbz(c) => c.wait(&name, "RUNNING").await?,
            }
            let deadline = Instant::now() + Duration::from_secs(120);
            loop {
                markers += 1;
                let marker = rows as u64 + markers;
                let one = inserts(
                    engine,
                    &main_table,
                    cell.shape,
                    marker as usize - 1,
                    marker as usize,
                );
                infra.exec(engine, &one).await?;
                let wait = Instant::now() + Duration::from_secs(5);
                let mut seen = false;
                while Instant::now() < wait {
                    let (r, local) = delivered(&mut parquet_seen).await;
                    parquet_seen = local;
                    if r?.0 >= 1 {
                        seen = true;
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                if seen {
                    break;
                }
                if Instant::now() > deadline {
                    bail!("streaming never started");
                }
            }
            // A marker written before the source started streaming is never
            // delivered: the baseline is what has arrived once the source is
            // quiet, not the number of markers written.
            match cell.mode {
                Mode::Cdc => control("pause").await?,
                // A crash of a running system: each has a durable position
                // first (DeltaForge checkpoints the marker; Debezium's worker
                // commits offsets on its flush interval).
                Mode::Crash => {
                    if let Sut::Dbz(c) = &process {
                        c.committed(&name).await?;
                    }
                    control("pause").await?
                }
                Mode::Catchup => {
                    control("stop").await?;
                    if !dbz {
                        wait_status(&name, "stopped").await?;
                    }
                }
                Mode::Restart => match &process {
                    Sut::Df(p) => p.down().await,
                    Sut::Dbz(c) => c.down().await?,
                },
                Mode::Snapshot | Mode::Latency => {}
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
            let (r, local) = delivered(&mut parquet_seen).await;
            parquet_seen = local;
            base = r?.0;
            objects0 = parquet_seen.len();
            if matches!(
                cell.mode,
                Mode::Cdc | Mode::Catchup | Mode::Restart | Mode::Crash
            ) {
                let mut stmts =
                    inserts(engine, &main_table, cell.shape, 0, rows);
                let last = stmts.pop().expect("at least one insert");
                infra.exec(engine, &stmts).await?;
                if engine == Engine::Postgres {
                    last_tx_lsn = infra.wal_insert_lsn().await;
                }
                infra.exec(engine, &[last]).await?;
                (cpu0, db0, reads0, fb0, dc0) = window_start().await;
                threads0 = root_pid.map(threads::Snapshot::take);
                t0 = Instant::now();
                match (cell.mode, &process) {
                    (Mode::Restart, Sut::Df(p)) => {
                        p.up().await?;
                        create().await?;
                    }
                    (Mode::Restart, Sut::Dbz(c)) => c.up().await?,
                    _ => control("resume").await?,
                }
            } else {
                // Latency: transactions of `tx_rows` rows at `rate` per
                // second, on one connection (in bursts with idle between
                // them, for a bursty load).
                let load = cell.load;
                let mut sql = Sql::open(infra, engine).await?;
                (cpu0, db0, reads0, fb0, dc0) = window_start().await;
                threads0 = root_pid.map(threads::Snapshot::take);
                t0 = Instant::now();
                let mut tick = tokio::time::interval(Duration::from_micros(
                    1_000_000 / u64::from(load.rate.max(1)),
                ));
                tick.set_missed_tick_behavior(
                    tokio::time::MissedTickBehavior::Delay,
                );
                let mut row = 0;
                let mut txs = 0;
                while row < rows {
                    if let Some(n) = load.ddl_every
                        && txs > 0
                        && txs % n == 0
                    {
                        ddls += 1;
                        let stmt = match engine {
                            Engine::Mysql => format!(
                                "ALTER TABLE {main_table} ADD COLUMN x{ddls} INT DEFAULT {ddls}"
                            ),
                            Engine::Postgres => format!(
                                "ALTER TABLE {main_table} ADD COLUMN x{ddls} INT DEFAULT {ddls}"
                            ),
                        };
                        sql.exec(&stmt).await?;
                        ddl_at.push(Instant::now());
                        tick.reset();
                    }
                    if let Some((n, idle)) = load.burst
                        && txs > 0
                        && txs % n == 0
                    {
                        tokio::time::sleep(Duration::from_millis(idle)).await;
                        tick.reset();
                    }
                    tick.tick().await;
                    let end = (row + load.tx_rows).min(rows);
                    if end == rows && engine == Engine::Postgres {
                        last_tx_lsn = infra.wal_insert_lsn().await;
                    }
                    let one =
                        inserts(engine, &main_table, cell.shape, row, end);
                    sql.exec(&one[0]).await?;
                    let at = Instant::now();
                    commits.extend(std::iter::repeat_n(at, end - row));
                    row = end;
                    txs += 1;
                }
            }
        }
        // A routed cell delivers the even ids only.
        let want = if route.is_some() { rows as u64 / 2 } else { rows as u64 } + base;
        // A crash: when, and the distinct rows already there before the
        // backlog (the replay repeats rows; completion is by distinct id).
        let mut crashed_at: Option<Instant> = None;
        // When the restarted system serves again (DeltaForge healthy with the
        // pipeline created; Kafka Connect answering).
        let mut restarted_at: Option<Instant> = None;
        // Parquet: when every row but the last object's (2,000) was visible.
        // A sink that lands its last partial object only on a later commit
        // shows it as the gap to the full window.
        let mut bulk_at: Option<Instant> = None;
        // DeltaForge after a crash: the store gate's owner released by the
        // operator step (counted in the recovery time).
        let mut gate_broken: Option<String> = None;
        // A crash replaces the process, whose counters start again: the
        // killed one's CPU and kernel counts up to the kill are carried.
        let mut carried: Option<(f64, f64, [u64; 5])> = None;
        let base_ids = arrivals.ids.lock().unwrap().len() as u64;
        let mut rss_peak = 0u64;
        let deadline = Instant::now() + Duration::from_secs(1800);
        // A run that stops delivering fails rather than waiting out the
        // deadline (e.g. a worker out of memory).
        let (mut last_got, mut last_progress) = (0u64, Instant::now());
        let (got, bytes) = loop {
            rss_peak = rss_peak.max(process.rss_kib());
            let (r, local) = delivered(&mut parquet_seen).await;
            parquet_seen = local;
            let (got, bytes) = r?;
            if cell.sink == Sink::Parquet
                && bulk_at.is_none()
                && got >= want.saturating_sub(2_000)
            {
                bulk_at = Some(Instant::now());
            }
            if cell.mode == Mode::Crash {
                let distinct = arrivals.ids.lock().unwrap().len() as u64;
                if crashed_at.is_some() && distinct >= base_ids + rows as u64 {
                    break (got, bytes);
                }
                if crashed_at.is_none() && got >= base + rows as u64 / 2 {
                    let k = process.kernel_counts();
                    carried = Some((
                        process.cpu_secs() - cpu0.0,
                        process.sys_secs() - cpu0.1,
                        std::array::from_fn(|i| k[i].saturating_sub(cpu0.2[i])),
                    ));
                    crashed_at = Some(Instant::now());
                    match &process {
                        Sut::Df(p) => {
                            p.kill().await;
                            gate_broken = Some(p.break_gate()?);
                            p.up().await?;
                            create().await?;
                        }
                        Sut::Dbz(c) => {
                            c.crash()?;
                            c.up().await?;
                        }
                    }
                    restarted_at = Some(Instant::now());
                }
            } else if got >= want {
                break (got, bytes);
            }
            if got > last_got {
                (last_got, last_progress) = (got, Instant::now());
            } else if last_progress.elapsed() > Duration::from_secs(120) {
                bail!("stalled: no row for 120 s ({got} of {want} arrived)");
            }
            match &process {
                Sut::Df(_) => {
                    if let Ok(v) = api(
                        reqwest::Method::GET,
                        &format!("/pipelines/{name}"),
                        None,
                    )
                    .await
                        && v["status"] == "failed"
                    {
                        bail!("pipeline failed: {}", v);
                    }
                }
                Sut::Dbz(c) => {
                    if let Some(why) = c.failure(&name).await {
                        bail!("connector failed: {why}");
                    }
                    if s3_sink.is_some()
                        && let Some(why) = c.failure(&format!("{name}-s3")).await
                    {
                        bail!("S3 sink connector failed: {why}");
                    }
                }
            }
            if Instant::now() > deadline {
                bail!("only {got} of {want} rows arrived");
            }
            tokio::time::sleep(Duration::from_millis(
                if cell.sink == Sink::Parquet { 250 } else { 20 },
            ))
            .await;
        };
        let misrouted = arrivals.misrouted.load(Ordering::Relaxed);
        if misrouted > 0 {
            bail!("{misrouted} rows arrived although filtered out, or on the wrong topic");
        }
        // The window ends at the last row's arrival (Kafka) or its listing.
        let t_end = if cell.sink == Sink::Parquet {
            Instant::now()
        } else if cell.mode == Mode::Crash {
            arrivals.times.lock().unwrap().last().copied().unwrap_or_else(Instant::now)
        } else {
            let times = arrivals.times.lock().unwrap();
            times
                .get(want as usize - 1)
                .copied()
                .unwrap_or_else(Instant::now)
        };
        let secs = t_end.duration_since(t0).as_secs_f64();
        // From the kill to the first row delivered after the restarted
        // system serves again (rows arriving earlier were produced before
        // the kill).
        let restart_s = crashed_at
            .zip(restarted_at)
            .map(|(at, up)| up.duration_since(at).as_secs_f64());
        let recovery_s = crashed_at.zip(restarted_at).and_then(|(at, up)| {
            let times = arrivals.times.lock().unwrap();
            times
                .iter()
                .find(|t| **t > up)
                .map(|t| t.saturating_duration_since(at).as_secs_f64())
        });
        let first_row_s = (cell.sink != Sink::Parquet)
            .then(|| {
                let times = arrivals.times.lock().unwrap();
                times
                    .get(base as usize)
                    .map(|t| t.saturating_duration_since(t0).as_secs_f64())
            })
            .flatten();
        let (cpu, sys) = match carried {
            Some((c, s, _)) => (c + process.cpu_secs(), s + process.sys_secs()),
            None => (process.cpu_secs() - cpu0.0, process.sys_secs() - cpu0.1),
        };
        // The process tree now (a restart replaced it).
        let root_pid = match &process {
            Sut::Df(p) => Some(p.pid()),
            Sut::Dbz(c) => c.pid(),
        };
        // Per-thread counters are not compared across a crash's restart.
        let threads = match (root_pid, &threads0) {
            _ if carried.is_some() => None,
            (Some(pid), Some(t0)) => {
                Some(threads::Snapshot::take(pid).since(t0))
            }
            _ => None,
        };
        let k1 = process.kernel_counts();
        let kernel: [u64; 5] = match carried {
            Some((_, _, k0)) => std::array::from_fn(|i| k0[i] + k1[i]),
            None => std::array::from_fn(|i| k1[i].saturating_sub(cpu0.2[i])),
        };
        let kv_reads = match (reads0, infra.state_reads(&state_db).await) {
            (Some(a), Some(b)) => Some(b.saturating_sub(a)),
            _ => None,
        };
        let fb_reads = match (fb0, feedback_reads().await) {
            (Some(a), Some(b)) => Some(b.saturating_sub(a)),
            _ => None,
        };
        // WAL-feedback staleness: from the last row's arrival until the
        // slot's confirmed_flush_lsn passes the WAL position just before the
        // last transaction (so the feedback covers it). 40 s is reported
        // when it never does within that bound.
        let staleness = match (args_probe, last_tx_lsn) {
            (true, Some(target)) => {
                let stop = Instant::now() + Duration::from_secs(40);
                let mut at = None;
                while Instant::now() < stop {
                    if infra
                        .confirmed_flush(&slot)
                        .await
                        .is_some_and(|l| l > target)
                    {
                        at = Some(
                            Instant::now()
                                .saturating_duration_since(t_end)
                                .as_secs_f64(),
                        );
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                Some(at.unwrap_or(40.0))
            }
            _ => None,
        };
        // librdkafka refreshes its statistics every 5 s. Debezium's are
        // read after its CPU (above). Debezium has no batch counters (NaN).
        // A crash restarts the counters with the process: none for its run.
        let delivery = match (dc0.filter(|_| carried.is_none()), &process) {
            (Some(a), Sut::Df(_)) => {
                tokio::time::sleep(Duration::from_millis(5_500)).await;
                delivery_counters()
                    .await
                    .map(|b| std::array::from_fn(|i| b[i] - a[i]))
            }
            (Some(a), Sut::Dbz(c)) => c.counters().map(|[req, commits]| {
                [f64::NAN, f64::NAN, commits - a[2], req - a[3]]
            }),
            _ => None,
        };
        let db = match (db0, infra.db_cpu_usec(engine)) {
            (Some(a), Some(b)) => Some((b - a) as f64 / 1e6),
            _ => None,
        };
        let mut after_ddl_max_ms = None;
        let (p50, p95, p99, pmax) = if cell.mode == Mode::Latency {
            let times = arrivals.times.lock().unwrap();
            let at_id = arrivals.at_id.lock().unwrap();
            // Commit `i` wrote the row of id `i + 1`.
            let mut lat: Vec<f64> = commits
                .iter()
                .enumerate()
                .filter_map(|(i, c)| {
                    if route.is_some() {
                        at_id.get(&(i as i64 + 1))
                    } else {
                        times.get(base as usize + i)
                    }
                    .map(|a| a.saturating_duration_since(*c).as_secs_f64() * 1e3)
                })
                .collect();
            // The worst latency of the rows committed within 2 s after a DDL.
            after_ddl_max_ms = commits
                .iter()
                .enumerate()
                .filter(|(_, c)| {
                    ddl_at.iter().any(|d| {
                        **c >= *d && c.saturating_duration_since(*d) < Duration::from_secs(2)
                    })
                })
                .filter_map(|(i, c)| {
                    times
                        .get(base as usize + i)
                        .map(|a| a.saturating_duration_since(*c).as_secs_f64() * 1e3)
                })
                .reduce(f64::max);
            lat.sort_by(f64::total_cmp);
            let q = |p: f64| {
                lat.get(((lat.len() as f64 - 1.0) * p) as usize).copied()
            };
            (q(0.5), q(0.95), q(0.99), lat.last().copied())
        } else {
            (None, None, None, None)
        };
        // After DDL, the last row (JSON) carries every column added.
        let ddl_columns_ok = (ddls > 0 && cell.sink == Sink::Json).then(|| {
            arrivals
                .last
                .lock()
                .unwrap()
                .as_deref()
                .and_then(|p| serde_json::from_slice::<Value>(p).ok())
                .is_some_and(|v| {
                    (1..=ddls).all(|k| v["after"].get(format!("x{k}")).is_some())
                })
        });
        Ok::<_, anyhow::Error>(Measured {
            ok: true,
            error: None,
            rows: got - base,
            secs,
            rows_per_sec: rows as f64 / secs,
            cpu_secs: cpu,
            sys_secs: sys,
            delivery,
            distinct_rows: (cell.sink == Sink::Json)
                .then(|| arrivals.ids.lock().unwrap().len() as u64),
            duplicates: (cell.sink == Sink::Json)
                .then(|| arrivals.duplicates.load(Ordering::Relaxed)),
            kernel,
            rss_peak_mib: rss_peak as f64 / 1024.0,
            db_cpu_secs: db,
            out_bytes: bytes,
            allocs: None,
            lat_p50_ms: p50,
            lat_p95_ms: p95,
            lat_p99_ms: p99,
            lat_max_ms: pmax,
            first_row_s,
            ddls: (ddls > 0).then_some(ddls),
            restart_s,
            recovery_s,
            gate_broken,
            bulk_s: bulk_at.map(|at| at.duration_since(t0).as_secs_f64()),
            objects: (cell.sink == Sink::Parquet)
                .then(|| parquet_seen.len().saturating_sub(objects0) as u64),
            after_ddl_max_ms,
            ddl_columns_ok,
            kv_reads,
            feedback_reads: fb_reads,
            feedback_staleness_s: staleness,
            pid: None,
            binary: None,
            binary_sha256: None,
            threads,
            attribution: None,
        })
    }
    .await;
    let identity = match &process {
        Sut::Df(p) => (
            Some(p.pid()),
            Some(p.exe().display().to_string()),
            sha256(&p.exe()),
        ),
        Sut::Dbz(_) => (
            None,
            Some(format!(
                "{}:{}",
                debezium::CONNECT_IMAGE.0,
                debezium::CONNECT_IMAGE.1
            )),
            None,
        ),
    };

    match &process {
        Sut::Df(_) => {
            api(reqwest::Method::DELETE, &format!("/pipelines/{name}"), None)
                .await
                .ok();
        }
        Sut::Dbz(c) => {
            c.delete(&name).await;
            if s3_sink.is_some() {
                c.delete(&format!("{name}-s3")).await;
            }
        }
    }
    let attr_log = match &process {
        Sut::Df(p) => Some(p.stderr()),
        Sut::Dbz(_) => None,
    };
    let allocs = process.stop().await;
    let attribution = attr_log
        .and_then(|f| std::fs::read_to_string(f).ok())
        .and_then(|t| {
            t.lines()
                .rev()
                .find_map(|l| l.strip_prefix("ATTR "))
                .and_then(|j| serde_json::from_str::<Value>(j).ok())
        });
    if let Some(c) = consumer {
        c.abort();
    }
    if engine == Engine::Postgres {
        let slot = name.replace('-', "_");
        infra
            .exec(
                engine,
                &[format!(
                    "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots \
                     WHERE slot_name = '{slot}' AND NOT active"
                )],
            )
            .await
            .ok();
    }
    let mut used = topics.clone();
    if !used.contains(&topic) {
        used.push(topic.clone());
    }
    teardown(infra, store, engine, &ns, &used, &prefix).await;
    if infra.state.is_some() {
        infra
            .state_exec(
                "postgres",
                &format!("DROP DATABASE IF EXISTS {state_db} WITH (FORCE)"),
            )
            .await
            .ok();
    }
    let mut m = result?;
    (m.pid, m.binary, m.binary_sha256) = identity;
    m.attribution = attribution;
    m.allocs = match (allocs, idle_allocs) {
        (Some(a), Some(i)) => Some(a.saturating_sub(i)),
        (a, _) => a,
    };
    Ok(m)
}

/// Free a run's data: its topics, its S3 objects, its database or schema
/// (and its publication), and MySQL's binary logs. Best effort.
async fn teardown(
    infra: &Infra,
    store: &Arc<dyn object_store::ObjectStore>,
    engine: Engine,
    ns: &str,
    topics: &[String],
    prefix: &str,
) {
    use futures::TryStreamExt;
    if let Ok(admin) = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .create::<AdminClient<DefaultClientContext>>()
    {
        let topics: Vec<&str> = topics.iter().map(String::as_str).collect();
        admin
            .delete_topics(&topics, &AdminOptions::new())
            .await
            .ok();
    }
    let keys: Vec<object_store::path::Path> = store
        .list(Some(&object_store::path::Path::from(prefix)))
        .map_ok(|o| o.location)
        .try_collect()
        .await
        .unwrap_or_default();
    for k in keys {
        object_store::ObjectStoreExt::delete(store.as_ref(), &k)
            .await
            .ok();
    }
    match engine {
        Engine::Mysql => {
            infra
                .exec(
                    engine,
                    &[
                        format!("DROP DATABASE IF EXISTS {ns}"),
                        "PURGE BINARY LOGS BEFORE NOW()".to_string(),
                    ],
                )
                .await
                .ok();
        }
        Engine::Postgres => {
            if let Ok((c, conn)) = tokio_postgres::connect(
                &infra.pg_dsn().await,
                tokio_postgres::NoTls,
            )
            .await
            {
                tokio::spawn(conn);
                let publication = format!("pub_{ns}");
                sources::postgres::postgres_publication::unregister(
                    &c,
                    std::slice::from_ref(&publication),
                )
                .await
                .ok();
                c.batch_execute(&format!(
                    "DROP PUBLICATION IF EXISTS {publication}; DROP SCHEMA IF EXISTS {ns} CASCADE"
                ))
                .await
                .ok();
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Main
// ---------------------------------------------------------------------------

fn median(mut v: Vec<f64>) -> Option<f64> {
    if v.is_empty() {
        return None;
    }
    v.sort_by(f64::total_cmp);
    Some(v[v.len() / 2])
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let cells: Vec<Cell> = matrix()
        .into_iter()
        .filter(|c| {
            args.filter.is_empty()
                || args.filter.iter().any(|f| match f.strip_prefix('=') {
                    Some(exact) => c.id() == exact,
                    None => c.id().contains(f.as_str()),
                })
        })
        .collect();
    if args.list {
        for c in &cells {
            println!("{} rows={}", c.id(), c.rows);
        }
        return Ok(());
    }
    // One invocation at a time on this machine: two would share the named
    // containers and the runner's ports. Held until exit.
    let lock = std::fs::File::create(
        std::env::temp_dir().join("canonical-perf.lock"),
    )?;
    if lock.try_lock().is_err() {
        bail!("another canonical-perf invocation is running on this machine");
    }
    let profile = debezium::Profile::parse(&args.debezium_profile)?;
    if let Some(b) = &args.df_batch {
        let v: Value = serde_json::from_str(b).context("--df-batch")?;
        if !v.is_object() {
            bail!("--df-batch must be a JSON object");
        }
        DF_BATCH.set(v).ok();
    }
    let mut df_sink = BTreeMap::new();
    for item in &args.df_sink {
        let (label, json) = item
            .split_once('=')
            .ok_or_else(|| anyhow!("--df-sink must be LABEL=JSON"))?;
        let v: Value = serde_json::from_str(json).context("--df-sink")?;
        if !v.is_object() {
            bail!("--df-sink must be LABEL=<a JSON object>");
        }
        df_sink.insert(label.to_string(), v);
    }
    DF_SINK.set(df_sink).ok();
    let binaries: Vec<(String, System)> = args
        .binaries
        .iter()
        .map(|b| {
            let (l, p) = b
                .split_once('=')
                .ok_or_else(|| anyhow!("--binary label=path"))?;
            let system = if p == "debezium" {
                System::Debezium(profile)
            } else {
                System::DeltaForge(PathBuf::from(p))
            };
            Ok((l.to_string(), system))
        })
        .collect::<Result<_>>()?;
    let layouts: Vec<(String, layout::Manifest)> = args
        .layouts
        .iter()
        .map(|l| {
            let (label, dir) = l
                .split_once('=')
                .ok_or_else(|| anyhow!("--layout label=dir"))?;
            Ok((label.to_string(), layout::load(Path::new(dir))?))
        })
        .collect::<Result<_>>()?;
    match (binaries.len(), layouts.len()) {
        (2, 0) | (0, 2) => {}
        // The scaling study may run one system alone (stage 2's
        // PostgreSQL-store arm runs DeltaForge only).
        (1, 0) if !args.scale_tables.is_empty() => {}
        _ => bail!(
            "exactly two --binary, or exactly two --layout (the scaling study also takes one --binary)"
        ),
    }
    std::fs::create_dir_all(&args.out)?;
    std::fs::write(
        args.out.join("invocation.json"),
        serde_json::to_vec_pretty(&invocation(&args, &layouts))?,
    )?;
    let infra = Infra::start(args.state_store == "postgres").await?;
    // An interrupt (Ctrl-C, SIGTERM) ends the work like a failure: its
    // runner and worker are dropped (and so stopped and removed), then the
    // infrastructure is removed with its volumes below.
    let interrupted = async {
        let mut term = tokio::signal::unix::signal(
            tokio::signal::unix::SignalKind::terminate(),
        )
        .expect("SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    };
    let work = async {
        if !args.scale_tables.is_empty() {
            // The proofs' trace (per-proof seek) for every DeltaForge run.
            RUNNER_LOG
                .set("warn,deltaforge::proof_trace=info".into())
                .ok();
            scale::PERF_COUNTERS.set(args.perf_counters).ok();
            let plan = scale::Plan {
                tables: args.scale_tables.clone(),
                active: args.scale_active.clone(),
                workloads: args
                    .scale_workload
                    .iter()
                    .map(|w| scale::Workload::parse(w))
                    .collect::<Result<_>>()?,
                rotate: args.scale_rotate,
                binlog_mib: args.scale_binlog_mib.clone(),
                pad: scale::Pad::parse(&args.scale_binlog_pad)?,
                reps: args.reps,
                seconds: args.scale_seconds,
                warmup: args.warmup,
                catchup: args.scale_catchup,
                only: args.scale_points.clone(),
                cache_tables: args.scale_cache_tables.clone(),
                arms: args
                    .scale_arm
                    .iter()
                    .map(|a| scale::Arm::parse(a))
                    .collect::<Result<_>>()?,
            };
            scale::study(
                &plan,
                &binaries,
                &infra,
                &args.out,
                &args.cache,
                args.debezium_offset_flush_ms,
            )
            .await
        } else if layouts.is_empty() {
            measure(&args, &binaries, &infra, &args.out).await
        } else {
            // Seed by seed, the same workload order for each; then over all.
            let ((la, ma), (lb, mb)) = (&layouts[0], &layouts[1]);
            let seeds = layout::seeds(ma, mb)?;
            let mut outcome = Ok(());
            for (i, seed) in seeds.iter().enumerate() {
                let pair = [
                    (la.clone(), System::DeltaForge(ma.links[i].1.clone())),
                    (lb.clone(), System::DeltaForge(mb.links[i].1.clone())),
                ];
                eprintln!("layout seed {seed} ({}/{})", i + 1, seeds.len());
                outcome = measure(
                    &args,
                    &pair,
                    &infra,
                    &args.out.join(format!("seed-{seed}")),
                )
                .await;
                if outcome.is_err() {
                    break;
                }
            }
            outcome.and_then(|_| {
                layout::aggregate(
                    &args.out,
                    (la, &ma.rev),
                    (lb, &mb.rev),
                    &seeds,
                )?;
                eprintln!(
                    "layout summary: {}",
                    args.out.join("layout-summary.md").display()
                );
                Ok(())
            })
        }
    };
    let outcome = tokio::select! {
        r = work => r,
        _ = interrupted => Err(anyhow!("interrupted")),
    };
    // Let dropped containers finish their removal.
    tokio::time::sleep(Duration::from_secs(2)).await;
    infra.cleanup();
    outcome
}

/// What an invocation ran: its arguments, the pinned images and artifacts,
/// the harness's own revision, the host, and each layout's links.
fn invocation(args: &Args, layouts: &[(String, layout::Manifest)]) -> Value {
    let cmd = |c: &str, a: &[&str]| {
        std::process::Command::new(c)
            .args(a)
            .output()
            .ok()
            .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
    };
    let cpu = std::fs::read_to_string("/proc/cpuinfo").ok().and_then(|t| {
        t.lines()
            .find_map(|l| l.strip_prefix("model name"))
            .map(|v| v.trim_start_matches([' ', '\t', ':']).to_string())
    });
    json!({
        "args": format!("{args:?}"),
        // The harness that ran, by its executable; the revision and
        // cleanliness of the directory it ran in (its fixtures' checkout).
        "harness_executable_sha256": std::env::current_exe().ok().and_then(|e| sha256(&e)),
        "working_dir_rev": cmd("git", &["rev-parse", "HEAD"]),
        "working_dir_clean": cmd("git", &["status", "--porcelain"]).map(|s| s.is_empty()),
        "images": {
            "mysql": format!("{}:{}", MYSQL_IMAGE.0, MYSQL_IMAGE.1),
            "postgres": format!("{}:{}", POSTGRES_IMAGE.0, POSTGRES_IMAGE.1),
            "kafka": format!("{}:{}", KAFKA_IMAGE.0, KAFKA_IMAGE.1),
            "schema_registry": format!("{}:{}", SCHEMA_REGISTRY_IMAGE.0, SCHEMA_REGISTRY_IMAGE.1),
            "kafka_connect_debezium": format!("{}:{}", debezium::CONNECT_IMAGE.0, debezium::CONNECT_IMAGE.1),
        },
        "debezium_artifacts": extras::pins(),
        "host": {"cpu": cpu, "kernel": cmd("uname", &["-r"]), "cpus": cmd("nproc", &[])},
        "perf_rust_log": std::env::var("PERF_RUST_LOG").ok(),
        "layouts": layouts.iter().map(|(label, m)| json!({
            "label": label, "rev": m.rev,
            "links": m.links.iter().map(|(s, p, h)| json!({"seed": s, "path": p, "sha256": h})).collect::<Vec<_>>(),
        })).collect::<Vec<_>>(),
    })
}

async fn measure(
    args: &Args,
    binaries: &[(String, System)],
    infra: &Infra,
    out: &Path,
) -> Result<()> {
    std::fs::create_dir_all(out)?;
    let cells: Vec<Cell> = matrix()
        .into_iter()
        .filter(|c| {
            args.filter.is_empty()
                || args.filter.iter().any(|f| match f.strip_prefix('=') {
                    Some(exact) => c.id() == exact,
                    None => c.id().contains(f.as_str()),
                })
        })
        .collect();
    let store: Arc<dyn object_store::ObjectStore> = Arc::new(
        object_store::aws::AmazonS3Builder::new()
            .with_bucket_name(BUCKET)
            .with_region("us-east-1")
            .with_endpoint(&infra.s3.endpoint)
            .with_access_key_id(s3_test_server::ACCESS_KEY)
            .with_secret_access_key(s3_test_server::SECRET_KEY)
            .with_allow_http(true)
            .build()?,
    );

    // Idle allocation baselines.
    let mut idle = BTreeMap::new();
    for (label, system) in binaries {
        let System::DeltaForge(bin) = system else {
            idle.insert(label.clone(), None);
            continue;
        };
        let dir = out.join(format!("idle-{label}"));
        let p = Process::start(bin, &dir, None).await?;
        tokio::time::sleep(Duration::from_secs(3)).await;
        idle.insert(label.clone(), p.stop().await);
    }

    // One Kafka Connect worker for the invocation, warmed up: each run
    // registers a connector of its own on it.
    let profile = binaries.iter().find_map(|(_, s)| match s {
        System::Debezium(p) => Some(*p),
        _ => None,
    });
    let extras = match profile {
        Some(_) => Some(extras::prepare(&args.cache)?),
        None => None,
    };
    let start_worker = |generation: u32| {
        let extras = extras.clone();
        async move {
            match (profile, extras) {
                (Some(profile), Some(extras)) => Ok::<_, anyhow::Error>(Some(
                    debezium::Connect::start(
                        NETWORK,
                        &bootstrap_internal(),
                        // A replacement worker has internal topics of its
                        // own: it never restarts the failed run's connector.
                        &if generation == 0 {
                            "shared".to_string()
                        } else {
                            format!("shared-{generation}")
                        },
                        profile,
                        args.debezium_offset_flush_ms,
                        &extras,
                    )
                    .await?,
                )),
                _ => Ok(None),
            }
        }
    };
    let mut generation = 0u32;
    let mut connect = start_worker(generation).await?;
    // After a failed Debezium run the worker is replaced before the next run
    // (whatever the failure: a worker out of memory may still answer while
    // it takes CPU from the runs after it). Its log is kept.
    macro_rules! replace_worker_after {
        ($m:expr, $system:expr) => {
            if let (false, System::Debezium(_)) = ($m.ok, $system)
                && let Some(c) = connect.take()
            {
                eprintln!(
                    "a Debezium run failed: replacing the Kafka Connect worker"
                );
                c.stop(&out.join(format!("connect-{generation}.log"))).await;
                generation += 1;
                connect = start_worker(generation).await?;
            }
        };
    }
    // Warm-up: one unrecorded run of every cell for every system, so a JIT
    // compiled system is measured warm.
    if args.warmup {
        for cell in &cells {
            for (label, system) in binaries {
                let rows = ((cell.rows as f64 * args.scale) as usize).max(100);
                let tag = format!("{}-{}-warmup", cell.id(), label);
                let m = run_once(
                    infra,
                    &store,
                    system,
                    connect.as_ref(),
                    idle[label],
                    cell,
                    rows,
                    &tag,
                    &out.join("warmup").join(&tag),
                    false,
                    false,
                    DF_SINK.get().and_then(|m| m.get(label.as_str())),
                )
                .await;
                replace_worker_after!(m, system);
                eprintln!(
                    "{} {label} warm-up: {}",
                    cell.id(),
                    if m.ok {
                        format!("{:.0} rows/s", m.rows_per_sec)
                    } else {
                        format!("FAILED {}", m.error.unwrap_or_default())
                    }
                );
            }
        }
    }

    let mut log = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(out.join("runs.jsonl"))?;
    let mut results: BTreeMap<(String, String), Vec<Measured>> =
        BTreeMap::new();
    let mut seq = 0usize;
    for rep in 0..args.reps {
        for cell in &cells {
            let order: Vec<&(String, System)> = if rep % 2 == 0 {
                binaries.iter().collect()
            } else {
                binaries.iter().rev().collect()
            };
            for (label, bin) in order {
                seq += 1;
                let rows = ((cell.rows as f64 * args.scale) as usize).max(100);
                let tag = format!("{}-{}-r{rep}-{seq}", cell.id(), label);
                let dir = out.join("runs").join(&tag);
                let m = run_once(
                    infra,
                    &store,
                    bin,
                    connect.as_ref(),
                    idle[label],
                    cell,
                    rows,
                    &tag,
                    &dir,
                    args.feedback_probe,
                    args.delivery_stats,
                    DF_SINK.get().and_then(|m| m.get(label.as_str())),
                )
                .await;
                let worker =
                    matches!(bin, System::Debezium(_)).then_some(generation);
                replace_worker_after!(m, bin);
                let line = json!({"cell": cell.id(), "version": label, "rep": rep, "rows_target": rows, "worker": worker, "result": m.json()});
                use std::io::Write;
                writeln!(log, "{line}")?;
                eprintln!(
                    "{} {label} rep {rep}: {}",
                    cell.id(),
                    if m.ok {
                        format!(
                            "{:.0} rows/s, cpu {:.1}s, rss {:.0} MiB",
                            m.rows_per_sec, m.cpu_secs, m.rss_peak_mib
                        )
                    } else {
                        format!(
                            "FAILED {}",
                            m.error.clone().unwrap_or_default()
                        )
                    }
                );
                results
                    .entry((cell.id(), label.clone()))
                    .or_default()
                    .push(m);
                // Free the run's directory but its logs.
                std::fs::remove_file(dir.join("state.db")).ok();
            }
        }
    }

    // Summary: medians per cell and version, and B/A ratios.
    let (a, b) = (&binaries[0].0, &binaries[1].0);
    let debezium = binaries
        .iter()
        .any(|(_, s)| matches!(s, System::Debezium(_)));
    let mut md = format!(
        "| cell | comparison | {a} rows/s | {b} rows/s | {b}/{a} | cpu s/100k {a} | {b} | rss MiB {a} | {b} | allocs/row {a} | {b} | bytes/row {a} | {b} | db cpu s {a} | {b} | p50/p99 ms {a} | {b} | failures | sys s/100k {a} | {b} |\n|{}\n",
        "---|".repeat(21)
    );
    for cell in &cells {
        let get = |l: &str| {
            results
                .get(&(cell.id(), l.to_string()))
                .cloned()
                .unwrap_or_default()
        };
        let (ra, rb) = (get(a), get(b));
        let ok = |v: &Vec<Measured>| {
            v.iter().filter(|m| m.ok).cloned().collect::<Vec<_>>()
        };
        let (oa, ob) = (ok(&ra), ok(&rb));
        let med = |v: &Vec<Measured>, f: &dyn Fn(&Measured) -> Option<f64>| {
            median(v.iter().filter_map(f).collect())
        };
        let thr = |v: &Vec<Measured>| med(v, &|m| Some(m.rows_per_sec));
        let cpu = |v: &Vec<Measured>| {
            med(v, &|m| Some(m.cpu_secs / m.rows as f64 * 1e5))
        };
        let sys = |v: &Vec<Measured>| {
            med(v, &|m| Some(m.sys_secs / m.rows as f64 * 1e5))
        };
        let rss = |v: &Vec<Measured>| med(v, &|m| Some(m.rss_peak_mib));
        let alloc = |v: &Vec<Measured>| {
            med(v, &|m| m.allocs.map(|x| x as f64 / m.rows as f64))
        };
        let bytes = |v: &Vec<Measured>| {
            med(v, &|m| Some(m.out_bytes as f64 / m.rows as f64))
        };
        let db = |v: &Vec<Measured>| med(v, &|m| m.db_cpu_secs);
        let lat = |v: &Vec<Measured>| match (
            med(v, &|m| m.lat_p50_ms),
            med(v, &|m| m.lat_p99_ms),
        ) {
            (Some(p), Some(q)) => format!("{p:.0}/{q:.0}"),
            _ => "-".into(),
        };
        let f = |x: Option<f64>, d: usize| {
            x.map(|x| format!("{x:.d$}")).unwrap_or("-".into())
        };
        let ratio = match (thr(&oa), thr(&ob)) {
            (Some(x), Some(y)) => format!("{:.2}", y / x),
            _ => "-".into(),
        };
        let failures = ra.len() - oa.len() + rb.len() - ob.len();
        md.push_str(&format!(
            "| {} | {} | {} | {} | {ratio} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {failures} | {} | {} |\n",
            cell.id(),
            comparison(cell, debezium).0,
            f(thr(&oa), 0), f(thr(&ob), 0),
            f(cpu(&oa), 2), f(cpu(&ob), 2),
            f(rss(&oa), 0), f(rss(&ob), 0),
            f(alloc(&oa), 1), f(alloc(&ob), 1),
            f(bytes(&oa), 0), f(bytes(&ob), 0),
            f(db(&oa), 1), f(db(&ob), 1),
            lat(&oa), lat(&ob),
            f(sys(&oa), 2), f(sys(&ob), 2),
        ));
    }
    // Why each architectural comparison is one.
    let notes: Vec<String> = cells
        .iter()
        .filter(|c| comparison(c, debezium).0 == "architectural")
        .map(|c| format!("- `{}`: {}\n", c.id(), comparison(c, debezium).1))
        .collect();
    if !notes.is_empty() {
        md.push_str("\nArchitectural comparisons (not like for like):\n\n");
        md.push_str(&notes.concat());
    }
    md.push_str(
        "\nRaw results: `runs.jsonl` (one line per run), each run's output \
         under `runs/<cell>-<label>-r<rep>-<seq>/` (its pipeline spec or \
         connector configuration, logs); the invocation in \
         `invocation.json`.\n",
    );
    std::fs::write(out.join("summary.md"), md)?;
    if let Some(c) = connect {
        c.stop(&out.join("connect.log")).await;
    }

    // WAL feedback: state-store reads per million rows and staleness.
    let mut fb = format!(
        "| cell | version | runs | rows/s | kv reads per 1M rows | feedback reads per 1M rows | staleness s (median, max) |\n|{}\n",
        "---|".repeat(7)
    );
    for cell in &cells {
        for (label, _) in binaries {
            let v: Vec<Measured> = results
                .get(&(cell.id(), label.clone()))
                .cloned()
                .unwrap_or_default()
                .into_iter()
                .filter(|m| m.ok)
                .collect();
            let per_m = |x: Option<u64>, m: &Measured| {
                x.map(|x| x as f64 * 1e6 / m.rows as f64)
            };
            let f = |x: Option<f64>, d: usize| {
                x.map(|x| format!("{x:.d$}")).unwrap_or("-".into())
            };
            let stale: Vec<f64> =
                v.iter().filter_map(|m| m.feedback_staleness_s).collect();
            let max = stale.iter().copied().fold(None, |a: Option<f64>, x| {
                Some(a.map_or(x, |a| a.max(x)))
            });
            fb.push_str(&format!(
                "| {} | {label} | {} | {} | {} | {} | {}, {} |\n",
                cell.id(),
                v.len(),
                f(median(v.iter().map(|m| m.rows_per_sec).collect()), 0),
                f(
                    median(
                        v.iter().filter_map(|m| per_m(m.kv_reads, m)).collect()
                    ),
                    0
                ),
                f(
                    median(
                        v.iter()
                            .filter_map(|m| per_m(m.feedback_reads, m))
                            .collect()
                    ),
                    0
                ),
                f(median(stale.clone()), 2),
                f(max, 2),
            ));
        }
    }
    std::fs::write(out.join("feedback.md"), fb)?;
    eprintln!("summary: {}", out.join("summary.md").display());
    Ok(())
}

#[cfg(test)]
mod tests {
    /// The environment a command sets (`Some`) and removes (`None`).
    fn envs(
        cmd: &tokio::process::Command,
    ) -> std::collections::BTreeMap<String, Option<String>> {
        cmd.as_std()
            .get_envs()
            .map(|(k, v)| {
                (
                    k.to_string_lossy().into_owned(),
                    v.map(|v| v.to_string_lossy().into_owned()),
                )
            })
            .collect()
    }

    /// Status fields are read by their exact name.
    #[test]
    fn status_fields_parse_in_kib() {
        let status =
            "VmRSS:\t  2048 kB\nRssAnon:\t  1536 kB\nRssFile:\t 512 kB\n";
        assert_eq!(super::status_kib(status, "VmRSS"), Some(2048));
        assert_eq!(super::status_kib(status, "RssAnon"), Some(1536));
        assert_eq!(super::status_kib(status, "Rss"), None);
    }

    /// A runner never inherits the harness's measurement settings: every
    /// inherited `DELTAFORGE_PERF_*` variable is removed and only the run's
    /// own are set; other variables are left alone.
    #[test]
    fn a_runner_gets_only_its_runs_measurement_settings() {
        let dir = std::path::Path::new("/nonexistent");
        let cmd = super::runner_command(
            std::path::Path::new("runner"),
            dir,
            None,
            &[(
                "DELTAFORGE_PERF_SELECTION_CACHE_BYTES".into(),
                "67108864".into(),
            )],
            [
                "DELTAFORGE_PERF_SELECTION_CACHE_TABLES".to_string(),
                "DELTAFORGE_PERF_SELECTION_CACHE_BYTES".to_string(),
                "HOME".to_string(),
            ],
        );
        let e = envs(&cmd);
        assert_eq!(
            e.get("DELTAFORGE_PERF_SELECTION_CACHE_TABLES"),
            Some(&None),
            "an inherited setting is removed"
        );
        assert_eq!(
            e.get("DELTAFORGE_PERF_SELECTION_CACHE_BYTES"),
            Some(&Some("67108864".into())),
            "the run's own setting is set"
        );
        assert!(!e.contains_key("HOME"), "other variables are inherited");
    }

    /// A relaunch launches what the first launch did: the same binary,
    /// arguments and environment, with its own standard error.
    #[test]
    fn a_relaunch_keeps_the_runs_settings() {
        let p = super::Process::unlaunched(
            std::path::Path::new("runner"),
            std::path::Path::new("/nonexistent"),
            Some("postgres://state"),
            vec![(
                "DELTAFORGE_PERF_SELECTION_CACHE_TABLES".into(),
                "32768".into(),
            )],
        );
        let inherited =
            || ["DELTAFORGE_PERF_SELECTION_CACHE_BYTES".to_string()];
        let (first, e1) = p.command(1, inherited());
        let (again, e2) = p.command(2, inherited());
        assert_eq!(envs(&first), envs(&again));
        assert_eq!(
            envs(&again).get("DELTAFORGE_PERF_SELECTION_CACHE_TABLES"),
            Some(&Some("32768".into()))
        );
        let args = |c: &tokio::process::Command| {
            c.as_std()
                .get_args()
                .map(|a| a.to_owned())
                .collect::<Vec<_>>()
        };
        assert_eq!(args(&first), args(&again));
        assert_eq!(first.as_std().get_program(), again.as_std().get_program());
        assert_ne!(e1, e2, "each launch has its own standard error");
    }

    #[test]
    fn scale_points_parse_as_a_comma_separated_list() {
        use clap::Parser;
        let a = super::Args::try_parse_from([
            "canonical-perf",
            "--out",
            "o",
            "--scale-tables",
            "100,1000",
            "--scale-points",
            "t100-a1-steady-o0,t1000-a50-steady-o0",
        ])
        .unwrap();
        assert_eq!(
            a.scale_points,
            ["t100-a1-steady-o0", "t1000-a50-steady-o0"]
        );
        let none = super::Args::try_parse_from([
            "canonical-perf",
            "--out",
            "o",
            "--scale-tables",
            "100",
        ])
        .unwrap();
        assert!(none.scale_points.is_empty());
        assert!(none.scale_cache_tables.is_empty());
        let caches = super::Args::try_parse_from([
            "canonical-perf",
            "--out",
            "o",
            "--scale-tables",
            "10000",
            "--scale-cache-tables",
            "4096,8192",
        ])
        .unwrap();
        assert_eq!(caches.scale_cache_tables, [4096, 8192]);
        let arms = super::Args::try_parse_from([
            "canonical-perf",
            "--out",
            "o",
            "--scale-tables",
            "40000",
            "--scale-arm",
            "B-L=base:tables=32768",
            "--scale-arm",
            "F-64=fix:bytes=67108864",
        ])
        .unwrap();
        assert_eq!(
            arms.scale_arm,
            ["B-L=base:tables=32768", "F-64=fix:bytes=67108864"]
        );
        assert!(none.scale_arm.is_empty());
    }

    #[test]
    fn a_routed_row_must_be_kept_and_on_its_topic() {
        let r = super::Route {
            topics: ["t.a".into(), "t.b".into()],
            rows: 100,
        };
        assert!(r.holds(4, "t.a") && r.holds(6, "t.b"));
        assert!(!r.holds(4, "t.b") && !r.holds(6, "t.a"), "wrong topic");
        assert!(!r.holds(7, "t.b"), "an odd id is filtered out");
        assert!(r.holds(101, "t.b") && r.holds(104, "t.a"), "markers pass");
    }

    #[test]
    fn a_row_id_is_read_from_either_image_as_a_number_or_exact_text() {
        assert_eq!(super::row_id(br#"{"after":{"id":7}}"#), Some(7));
        assert_eq!(
            super::row_id(br#"{"after":{"id":"9007199254740993"}}"#),
            Some(9007199254740993)
        );
        assert_eq!(
            super::row_id(br#"{"before":{"id":3},"after":null}"#),
            Some(3)
        );
        assert_eq!(super::row_id(b"not json"), None);
    }

    #[test]
    fn allocations_are_the_merged_request_count() {
        let stats = "Merged arenas stats:\n\
            assigned threads: 2\n\
            \x20                allocated  nmalloc (#/sec) ndalloc (#/sec) nrequests (#/sec)\n\
            small:              1191776  5110527  730075  5107728  729675  9767705  1395386\n\
            total:              1757024  5112312  730330  5109503  729929  9772547  1396078\n";
        assert_eq!(super::alloc_requests(stats), Some(9_772_547));
        assert_eq!(super::alloc_requests("no stats"), None);
    }
}
