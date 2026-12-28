//! Script processor engines on the same batches and scripts: the
//! JavaScript processor (V8), the `wasm` processor with a Rust guest and
//! with a JavaScript guest (`jco`), and QuickJS (viability check only,
//! `tests/support/quickjs.rs`).
//!
//! For each engine, script (pass-through, mask, filter, and for V8 and
//! QuickJS a heavier script) and batch size (1, 100, 1000 events) it
//! prints one JSON line: events per second and the p50 and p99 batch time.
//! Then the fuel that the mask guests use for 1000 events, and the resident
//! memory of one engine with the script loaded.
//!
//! Run: `cargo bench -p processors --bench wasm_processor_bench`
//! The JavaScript guests are built from `benches/js-guests` and found
//! through `DF_BENCH_JS_GUESTS` (skipped without it). `DF_BENCH_SECS` is
//! the time per case (default 3).

// `run_on_quickjs` is for the viability test only.
#[allow(dead_code)]
#[path = "../tests/support/quickjs.rs"]
mod quickjs;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use deltaforge_config::WasmLimits;
use deltaforge_core::canonical::schema::{
    ColumnType, ColumnTypes, ResolvedSchemas, SchemaRef,
};
use deltaforge_core::canonical::{IntWidth, fixture};
use deltaforge_core::{
    BatchContext, Event, EventId, Op, Processor, SourceInfo, SourcePosition,
    TypeMapping,
};
use processors::{JsProcessor, WasmProcessor};
use serde_json::json;
use sha2::{Digest, Sha256};
use tokio::runtime::Runtime;

const USERS_V1: &str = "users-v1";
const SIZES: [usize; 3] = [1, 100, 1000];

const PASSTHROUGH: &str = "function processBatch(events) { return events; }";
const MASK: &str = r#"function processBatch(events) {
    for (const e of events) { if (e.after) e.after.email = "***"; }
    return events;
}"#;
const FILTER: &str = r#"function processBatch(events) { return events.filter(e => e.op !== "d"); }"#;
/// Per event: lower-case and trim two string fields, a key from three
/// fields, a count of events per table.
const HEAVY: &str = r#"function processBatch(events) {
    const counts = {};
    for (const e of events) {
        const a = e.after;
        if (a) {
            a.email = String(a.email).trim().toLowerCase();
            a.name = String(a.name).trim().toLowerCase();
            route(e, { key: e.source.db + "." + e.source.table + ":" + a.id });
        }
        counts[e.source.table] = (counts[e.source.table] || 0) + 1;
    }
    return events;
}"#;

fn schema() -> Arc<ColumnTypes> {
    Arc::new(ColumnTypes::new(
        USERS_V1.into(),
        Some(1),
        vec![
            (
                "id".into(),
                ColumnType::Int {
                    width: IntWidth::W32,
                    unsigned: false,
                },
            ),
            ("email".into(), ColumnType::Text),
            ("name".into(), ColumnType::Text),
            ("note".into(), ColumnType::Text),
        ],
    ))
}

/// `n` row events of about 200 bytes of JSON each; every tenth a delete.
fn batch(n: usize) -> Vec<Event> {
    (0..n)
        .map(|i| {
            let row = fixture::row(json!({
                "id": i,
                "email": format!("  User{i}@Example.COM "),
                "name": format!(" Name {i} "),
                "note": "x".repeat(40),
            }));
            let op = if i % 10 == 9 { Op::Delete } else { Op::Update };
            let (before, after) = match op {
                Op::Delete => (Some(row), None),
                _ => (Some(row.clone()), Some(row)),
            };
            let mut ev = Event::new_row(
                EventId::mysql_row_server(1, "b", 1, i as u32),
                SourceInfo {
                    version: "1".into(),
                    connector: "mysql".into(),
                    name: "db".into(),
                    ts_ms: 1_700_000_000_000,
                    db: "shop".into(),
                    schema: None,
                    table: "users".into(),
                    snapshot: None,
                    position: SourcePosition::default(),
                },
                op,
                before,
                after,
                TypeMapping::V2,
                1_700_000_000_000,
                200,
            );
            ev.schema_version = Some(USERS_V1.into());
            ev.schema_sequence = Some(1);
            ev
        })
        .collect()
}

fn ctx(events: &[Event]) -> BatchContext {
    let versions: Vec<_> = events
        .iter()
        .filter_map(SchemaRef::of)
        .map(|r| (r, schema()))
        .collect();
    BatchContext::from_batch(events)
        .with_schemas(Arc::new(ResolvedSchemas::from_versions(versions)))
}

enum Engine {
    Proc(Box<dyn Processor>),
    Quick(quickjs::QuickJs),
}

impl Engine {
    fn run(&self, rt: &Runtime, events: Vec<Event>) -> usize {
        let c = ctx(&events);
        let out = match self {
            Engine::Proc(p) => rt.block_on(p.process(events, &c)),
            Engine::Quick(q) => q.process(events, &c),
        };
        out.unwrap_or_else(|e| panic!("{e:#}")).len()
    }
}

fn wasm(path: &Path, limits: WasmLimits) -> WasmProcessor {
    let hash = hex::encode(Sha256::digest(std::fs::read(path).unwrap()));
    WasmProcessor::new("bench".into(), "bench".into(), path, &hash, limits)
        .unwrap_or_else(|e| panic!("{}: {e:#}", path.display()))
}

fn rust_guest(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(format!("{name}.wasm"))
}

fn js_guest(name: &str) -> Option<PathBuf> {
    std::env::var_os("DF_BENCH_JS_GUESTS")
        .map(|d| PathBuf::from(d).join(format!("{name}.wasm")))
}

fn script(name: &str) -> &'static str {
    match name {
        "passthrough" => PASSTHROUGH,
        "mask" => MASK,
        "filter" => FILTER,
        _ => HEAVY,
    }
}

fn engine(kind: &str, name: &str) -> Option<Engine> {
    let limits = WasmLimits::default();
    Some(match kind {
        "v8" => Engine::Proc(Box::new(
            JsProcessor::new("bench".into(), script(name).into(), None)
                .unwrap(),
        )),
        "quickjs" => Engine::Quick(
            quickjs::QuickJs::new(
                script(name),
                quickjs::Limits {
                    memory: None,
                    timeout: None,
                },
            )
            .unwrap(),
        ),
        "wasm-rust" if name != "heavy" => {
            Engine::Proc(Box::new(wasm(&rust_guest(name), limits)))
        }
        // A JavaScript guest needs much more fuel than the default (see
        // the `fuel` lines).
        "wasm-js" if name != "heavy" => Engine::Proc(Box::new(wasm(
            &js_guest(name)?,
            WasmLimits {
                fuel: Some(1_000_000_000_000),
                timeout_ms: Some(60_000),
                ..Default::default()
            },
        ))),
        _ => return None,
    })
}

fn quantile(sorted: &[Duration], q: f64) -> f64 {
    let i = ((sorted.len() as f64 - 1.0) * q).round() as usize;
    sorted[i].as_secs_f64() * 1e3
}

fn measure(rt: &Runtime, kind: &str, name: &str, size: usize, secs: f64) {
    let Some(engine) = engine(kind, name) else {
        return;
    };
    let input = batch(size);
    // Warm up: compile, JIT, caches.
    for _ in 0..3 {
        engine.run(rt, input.clone());
    }
    let mut times = Vec::new();
    let mut out = 0;
    let start = Instant::now();
    while times.len() < 20
        || (start.elapsed().as_secs_f64() < secs && times.len() < 100_000)
    {
        let events = input.clone();
        let t = Instant::now();
        out = engine.run(rt, events);
        times.push(t.elapsed());
    }
    let total: f64 = times.iter().map(Duration::as_secs_f64).sum();
    times.sort();
    println!(
        "{}",
        json!({
            "kind": "throughput",
            "engine": kind,
            "script": name,
            "batch": size,
            "out": out,
            "batches": times.len(),
            "events_per_s": (size * times.len()) as f64 / total,
            "p50_ms": quantile(&times, 0.5),
            "p99_ms": quantile(&times, 0.99),
        })
    );
}

/// The least fuel with which the mask guest at `path` processes 1000
/// events (to 1 %), by bisection.
fn mask_fuel(rt: &Runtime, path: &Path) -> u64 {
    let input = batch(1000);
    let ok = |fuel: u64| {
        let p = wasm(
            path,
            WasmLimits {
                fuel: Some(fuel),
                // All the fuel of the call in `fuel`: the measured value.
                fuel_per_kib: Some(0),
                timeout_ms: Some(60_000),
                ..Default::default()
            },
        );
        let c = ctx(&input);
        rt.block_on(p.process(input.clone(), &c)).is_ok()
    };
    let (mut lo, mut hi) = (1_000u64, 1_000_000_000u64);
    while !ok(hi) {
        lo = hi;
        hi *= 4;
    }
    while hi - lo > hi / 100 {
        let mid = lo + (hi - lo) / 2;
        if ok(mid) { hi = mid } else { lo = mid }
    }
    hi
}

/// Resident set size of this process in bytes.
fn rss() -> u64 {
    let statm = std::fs::read_to_string("/proc/self/statm").unwrap();
    let pages: u64 = statm.split_whitespace().nth(1).unwrap().parse().unwrap();
    pages * 4096
}

fn memory(rt: &Runtime, kind: &str) {
    let before = rss();
    let e = engine(kind, "heavy").unwrap();
    e.run(rt, batch(1));
    let after = rss();
    println!(
        "{}",
        json!({
            "kind": "memory",
            "engine": kind,
            "rss_bytes": after.saturating_sub(before),
        })
    );
    drop(e);
}

fn main() {
    // `cargo bench` passes `--bench`; `cargo test --benches` runs a smoke
    // pass with no timing.
    let smoke = !std::env::args().any(|a| a == "--bench");
    let secs: f64 = std::env::var("DF_BENCH_SECS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(if smoke { 0.0 } else { 3.0 });
    let rt = Runtime::new().unwrap();
    // Memory first, while the process holds no other engine.
    if !smoke {
        for kind in ["quickjs", "v8"] {
            memory(&rt, kind);
        }
    }
    for kind in ["v8", "wasm-rust", "wasm-js", "quickjs"] {
        for name in ["passthrough", "mask", "filter", "heavy"] {
            for size in SIZES {
                if smoke && size > 100 {
                    continue;
                }
                measure(&rt, kind, name, size, secs);
            }
        }
    }
    if smoke {
        return;
    }
    let mut guests = vec![("wasm-rust", rust_guest("mask"))];
    if let Some(p) = js_guest("mask") {
        guests.push(("wasm-js", p));
    }
    for (kind, path) in guests {
        println!(
            "{}",
            json!({
                "kind": "fuel",
                "engine": kind,
                "script": "mask",
                "batch": 1000,
                "fuel": mask_fuel(&rt, &path),
            })
        );
    }
}
