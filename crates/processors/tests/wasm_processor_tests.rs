//! `wasm` processor tests, with the guests of `tests/fixtures` (see
//! `tests/wasm_fixtures.rs` for what each guest does).

use deltaforge_config::WasmLimits;
use deltaforge_core::canonical::IntWidth;
use deltaforge_core::canonical::fixture;
use deltaforge_core::canonical::schema::{
    ColumnType, ColumnTypes, ResolvedSchemas, SchemaRef,
};
use deltaforge_core::{
    BatchContext, Event, EventId, NativeOpts, Op, Processor, SourceInfo,
    SourcePosition, TypeMapping,
};
use processors::WasmProcessor;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

fn fixture_path(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(name)
}

fn hash_of(name: &str) -> String {
    hex::encode(Sha256::digest(std::fs::read(fixture_path(name)).unwrap()))
}

fn wasm_with(name: &str, limits: WasmLimits) -> WasmProcessor {
    WasmProcessor::new(
        "p".into(),
        "pipe".into(),
        &fixture_path(name),
        &hash_of(name),
        limits,
    )
    .unwrap_or_else(|e| panic!("{name}: {e:#}"))
}

fn wasm(name: &str) -> WasmProcessor {
    wasm_with(name, WasmLimits::default())
}

static NEXT: AtomicU64 = AtomicU64::new(1);

fn event(op: Op, row: Value) -> Event {
    let (before, after) = match op {
        Op::Delete => (Some(fixture::row(row)), None),
        Op::Update => {
            (Some(fixture::row(row.clone())), Some(fixture::row(row)))
        }
        _ => (None, Some(fixture::row(row))),
    };
    let mut ev = Event::new_row(
        EventId::mysql_row_server(
            1,
            "f",
            NEXT.fetch_add(1, Ordering::Relaxed),
            0,
        ),
        SourceInfo {
            version: "1".into(),
            connector: "mysql".into(),
            name: "db".into(),
            ts_ms: 1_700_000_000_123,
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
        64,
    );
    ev.schema_version = Some(USERS_V1.into());
    ev.schema_sequence = Some(1);
    ev
}

/// The schema version every test event names: `id` and `email`.
const USERS_V1: &str = "users-v1";

fn users_v1() -> Arc<ColumnTypes> {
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
        ],
    ))
}

fn batch() -> Vec<Event> {
    vec![
        event(Op::Create, json!({"id": 1, "email": "a@x"})),
        event(Op::Update, json!({"id": 2, "email": "b@x"})),
        event(Op::Delete, json!({"id": 3, "email": "c@x"})),
    ]
}

async fn run(
    p: &WasmProcessor,
    events: Vec<Event>,
) -> anyhow::Result<Vec<Event>> {
    let versions: Vec<_> = events
        .iter()
        .filter_map(SchemaRef::of)
        .map(|r| (r, users_v1()))
        .collect();
    let ctx = BatchContext::from_batch(&events)
        .with_schemas(Arc::new(ResolvedSchemas::from_versions(versions)));
    p.process(events, &ctx).await
}

fn after(ev: &Event) -> Value {
    ev.native_value(NativeOpts::default()).unwrap()["after"].clone()
}

fn err_text(r: anyhow::Result<Vec<Event>>) -> String {
    format!("{:#}", r.expect_err("the batch must fail"))
}

#[tokio::test]
async fn passthrough_returns_the_batch() {
    let input = batch();
    let ids: Vec<_> = input.iter().map(|e| e.event_id).collect();
    let out = run(&wasm("passthrough.wasm"), input.clone()).await.unwrap();
    assert_eq!(out.len(), 3);
    for (o, i) in out.iter().zip(&input) {
        assert_eq!(
            o.native_value(NativeOpts::default()).unwrap(),
            i.native_value(NativeOpts::default()).unwrap()
        );
    }
    assert_eq!(out.iter().map(|e| e.event_id).collect::<Vec<_>>(), ids);
}

#[tokio::test]
async fn mask_changes_one_column() {
    let out = run(&wasm("mask.wasm"), batch()).await.unwrap();
    assert_eq!(after(&out[0]), json!({"id": 1, "email": "***"}));
    assert_eq!(after(&out[1]), json!({"id": 2, "email": "***"}));
    assert_eq!(after(&out[2]), Value::Null);
}

#[tokio::test]
async fn filter_drops_deletes() {
    let out = run(&wasm("filter.wasm"), batch()).await.unwrap();
    assert_eq!(
        out.iter().map(|e| e.op).collect::<Vec<_>>(),
        vec![Op::Create, Op::Update]
    );
}

#[tokio::test]
async fn an_empty_batch_does_not_call_the_guest() {
    let p = wasm("spin.wasm");
    let started = Instant::now();
    assert!(run(&p, vec![]).await.unwrap().is_empty());
    assert!(started.elapsed() < Duration::from_secs(1));
}

#[tokio::test]
async fn err_fails_the_batch_with_its_text() {
    let e = err_text(run(&wasm("err.wasm"), batch()).await);
    assert!(e.contains("wasm processor p: err: bad batch"), "{e}");
}

#[tokio::test]
async fn a_trap_fails_with_trap() {
    let e = err_text(run(&wasm("trap.wasm"), batch()).await);
    assert!(e.contains("wasm processor p: trap:"), "{e}");
}

#[tokio::test]
async fn a_spin_fails_with_fuel() {
    let limits = WasmLimits {
        fuel: Some(10_000_000),
        ..Default::default()
    };
    let e = err_text(run(&wasm_with("spin.wasm", limits), batch()).await);
    assert!(e.contains("wasm processor p: fuel:"), "{e}");
}

#[tokio::test]
async fn a_spin_with_the_default_fuel_fails_with_fuel() {
    let e = err_text(run(&wasm("spin.wasm"), batch()).await);
    assert!(e.contains("wasm processor p: fuel:"), "{e}");
}

#[tokio::test]
async fn a_spin_fails_with_timeout() {
    let limits = WasmLimits {
        fuel: Some(u64::MAX / 2),
        timeout_ms: Some(200),
        ..Default::default()
    };
    let p = wasm_with("spin.wasm", limits);
    let started = Instant::now();
    let e = err_text(run(&p, batch()).await);
    assert!(e.contains("wasm processor p: timeout:"), "{e}");
    let elapsed = started.elapsed();
    assert!(elapsed < Duration::from_secs(2), "{elapsed:?}");
}

/// The failure class reaches the incident through the error chain.
#[tokio::test]
async fn a_failure_carries_its_class() {
    let e = run(
        &wasm_with(
            "spin.wasm",
            WasmLimits {
                fuel: Some(1_000_000),
                ..Default::default()
            },
        ),
        batch(),
    )
    .await
    .unwrap_err();
    let failure = deltaforge_core::ProcessorFailure::of("p", &e);
    assert_eq!(failure.class, "fuel", "{e:#}");
}

#[tokio::test]
async fn a_guest_past_its_memory_cap_fails_with_memory() {
    let limits = WasmLimits {
        mem_mb: Some(16),
        ..Default::default()
    };
    let e = err_text(run(&wasm_with("alloc.wasm", limits), batch()).await);
    assert!(e.contains("wasm processor p: memory:"), "{e}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn timeouts_are_per_processor() {
    let spin = wasm_with(
        "spin.wasm",
        WasmLimits {
            fuel: Some(u64::MAX / 2),
            timeout_ms: Some(200),
            ..Default::default()
        },
    );
    let pass = wasm("passthrough.wasm");
    let (s, p) = tokio::join!(run(&spin, batch()), async {
        // Start inside the spin's call.
        tokio::time::sleep(Duration::from_millis(50)).await;
        run(&pass, batch()).await
    });
    assert!(err_text(s).contains("timeout"));
    assert_eq!(p.unwrap().len(), 3);
}

#[tokio::test]
async fn no_state_survives_a_batch() {
    let p = wasm("state.wasm");
    for _ in 0..2 {
        let out = run(&p, batch()).await.unwrap();
        assert_eq!(after(&out[0])["n"], json!(1));
    }
}

#[test]
fn another_file_at_the_path_is_refused() {
    let e = WasmProcessor::new(
        "p".into(),
        "pipe".into(),
        &fixture_path("passthrough.wasm"),
        &hash_of("mask.wasm"),
        WasmLimits::default(),
    )
    .err()
    .expect("refused");
    let e = format!("{e:#}");
    assert!(e.contains(&hash_of("mask.wasm")), "{e}");
    assert!(e.contains(&hash_of("passthrough.wasm")), "{e}");
}

#[test]
fn a_core_module_is_refused() {
    let e = WasmProcessor::new(
        "p".into(),
        "pipe".into(),
        &fixture_path("core.wasm"),
        &hash_of("core.wasm"),
        WasmLimits::default(),
    )
    .err()
    .expect("refused");
    assert!(format!("{e:#}").contains("not a component"), "{e:#}");
}

#[test]
fn an_extra_import_is_refused() {
    let e = WasmProcessor::new(
        "p".into(),
        "pipe".into(),
        &fixture_path("extra_import.wasm"),
        &hash_of("extra_import.wasm"),
        WasmLimits::default(),
    )
    .err()
    .expect("refused");
    assert!(format!("{e:#}").contains("test:extra/thing"), "{e:#}");
}

#[test]
fn a_missing_file_is_refused_with_its_path() {
    let e = WasmProcessor::new(
        "p".into(),
        "pipe".into(),
        &fixture_path("missing.wasm"),
        &hash_of("mask.wasm"),
        WasmLimits::default(),
    )
    .err()
    .expect("refused");
    assert!(format!("{e:#}").contains("missing.wasm"), "{e:#}");
}

#[test]
fn zero_limits_are_refused() {
    let limits = WasmLimits {
        mem_mb: Some(0),
        ..Default::default()
    };
    let e = WasmProcessor::new(
        "p".into(),
        "pipe".into(),
        &fixture_path("mask.wasm"),
        &hash_of("mask.wasm"),
        limits,
    )
    .err()
    .expect("refused");
    assert!(format!("{e:#}").contains("mem_mb"), "{e:#}");
}

#[test]
fn digest_changes_with_bytes_fuel_and_memory_not_timeout() {
    let digest = |name: &str, limits: WasmLimits| {
        wasm_with(name, limits).identity_digest().to_string()
    };
    let base = digest("mask.wasm", WasmLimits::default());
    assert!(base.starts_with("wasm:"), "{base}");
    assert_eq!(base, digest("mask.wasm", WasmLimits::default()));
    assert_ne!(base, digest("filter.wasm", WasmLimits::default()));
    let with = |l: WasmLimits| digest("mask.wasm", l);
    assert_ne!(
        base,
        with(WasmLimits {
            fuel: Some(7),
            ..Default::default()
        })
    );
    assert_ne!(
        base,
        with(WasmLimits {
            mem_mb: Some(65),
            ..Default::default()
        })
    );
    assert_ne!(
        base,
        with(WasmLimits {
            fuel_per_kib: Some(7),
            ..Default::default()
        })
    );
    assert_eq!(
        base,
        with(WasmLimits {
            timeout_ms: Some(1),
            ..Default::default()
        })
    );
    // The value of the design: sha256("wasm" || bytes || fuel LE || mem_mb
    // LE || fuel_per_kib LE).
    let mut h = Sha256::new();
    h.update(b"wasm");
    h.update(std::fs::read(fixture_path("mask.wasm")).unwrap());
    h.update(1_000_000_000u64.to_le_bytes());
    h.update(64u64.to_le_bytes());
    h.update(1_000_000u64.to_le_bytes());
    assert_eq!(base, format!("wasm:{}", hex::encode(h.finalize())));
}

fn text(v: &Value) -> String {
    v.as_str()
        .unwrap_or_else(|| panic!("not a string: {v}"))
        .to_string()
}

#[tokio::test]
async fn the_same_batch_gives_the_same_bytes() {
    let p = wasm("clock.wasm");
    let input = batch();
    let first = run(&p, input.clone()).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let second = run(&p, input.clone()).await.unwrap();
    let rendered = |out: &[Event]| -> Vec<Value> {
        out.iter()
            .map(|e| e.native_value(NativeOpts::default()).unwrap())
            .collect()
    };
    assert_eq!(rendered(&first), rendered(&second));
    let a = after(&first[0]);
    // The wall clock is the first event's time.
    assert_eq!(text(&a["wall_ms"]), input[0].ts_ms.to_string());
    // The monotonic clock moves by fuel used: a 10,000-step loop is far
    // below a second, and it is not 0.
    let mono: u64 = text(&a["mono_ns"]).parse().unwrap();
    assert!(mono > 0 && mono < 100_000_000, "{mono}");
}

#[tokio::test]
async fn a_different_batch_gives_another_seed() {
    let p = wasm("clock.wasm");
    let one = run(&p, batch()).await.unwrap();
    let two = run(&p, batch()).await.unwrap();
    assert_ne!(
        text(&after(&one[0])["random"]),
        text(&after(&two[0])["random"])
    );
}

#[tokio::test]
async fn a_guest_cannot_read_files_or_the_environment() {
    let out = run(&wasm("fs.wasm"), batch()).await.unwrap();
    let a = after(&out[0]);
    assert!(text(&a["file"]).starts_with("error:"), "{a}");
    assert_eq!(a["home"], Value::Null);
    assert_eq!(text(&a["vars"]), "0");
}

/// Log lines of processor `plog`, from every thread of this test binary.
static CAPTURED: std::sync::Mutex<Vec<String>> =
    std::sync::Mutex::new(Vec::new());

struct Capture;

impl std::io::Write for Capture {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let line = String::from_utf8_lossy(buf).to_string();
        if line.contains("plog") {
            CAPTURED.lock().unwrap().push(line);
        }
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn guest_logs_are_rate_limited() {
    let _ = tracing_subscriber::fmt()
        .with_writer(|| Capture)
        .with_ansi(false)
        .with_max_level(tracing::Level::DEBUG)
        .try_init();
    let p = WasmProcessor::new(
        "plog".into(),
        "pipe".into(),
        &fixture_path("log.wasm"),
        &hash_of("log.wasm"),
        WasmLimits::default(),
    )
    .unwrap();
    assert_eq!(run(&p, batch()).await.unwrap().len(), 3);
    let lines = CAPTURED.lock().unwrap().clone();
    let kept = lines.iter().filter(|l| l.contains("guest: line ")).count();
    let dropped: Vec<_> = lines
        .iter()
        .filter(|l| l.contains("lines dropped"))
        .collect();
    assert!((100..=1000).contains(&kept), "{kept}");
    assert_eq!(dropped.len(), 1, "{dropped:?}");
    // 10,000 log lines and one stdout line: the rest is counted.
    assert!(
        dropped[0].contains(&format!("{} log lines dropped", 10_001 - kept)),
        "{}",
        dropped[0]
    );
}

/// The total of counter `name` of processor `id`, from the global recorder
/// of this test binary. A snapshot resets the recorder's counters, so every
/// snapshot is added into one shared total.
fn counter_of(name: &str, id: &str) -> u64 {
    use std::collections::HashMap;
    static SNAPSHOTTER: std::sync::OnceLock<
        metrics_util::debugging::Snapshotter,
    > = std::sync::OnceLock::new();
    static TOTALS: std::sync::Mutex<Option<HashMap<(String, String), u64>>> =
        std::sync::Mutex::new(None);
    let s = SNAPSHOTTER.get_or_init(|| {
        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let s = recorder.snapshotter();
        recorder.install().expect("install the recorder");
        s
    });
    let mut totals = TOTALS.lock().unwrap();
    let totals = totals.get_or_insert_with(HashMap::new);
    for (key, _, _, value) in s.snapshot().into_vec() {
        let metrics_util::debugging::DebugValue::Counter(n) = value else {
            continue;
        };
        let processor = key
            .key()
            .labels()
            .find(|l| l.key() == "processor")
            .map(|l| l.value().to_string())
            .unwrap_or_default();
        *totals
            .entry((key.key().name().to_string(), processor))
            .or_default() += n;
    }
    totals
        .get(&(name.to_string(), id.to_string()))
        .copied()
        .unwrap_or(0)
}

/// `n` creates with a 10 KiB note each (about `n` * 10 KiB of JSON).
fn wide_batch(n: usize, tx: Option<&str>) -> Vec<Event> {
    (0..n)
        .map(|i| {
            let mut e = event(
                Op::Create,
                json!({"id": i, "email": "x@y", "note": "n".repeat(10 * 1024)}),
            );
            e.transaction = tx.map(|t| deltaforge_core::Transaction {
                id: t.into(),
                total_order: None,
                data_collection_order: None,
                split: false,
            });
            e
        })
        .collect()
}

#[tokio::test]
async fn a_batch_past_one_chunk_is_processed_in_chunks() {
    counter_of("deltaforge_processor_chunks_total", "pchunk");
    let p = WasmProcessor::new(
        "pchunk".into(),
        "pipe".into(),
        &fixture_path("mask.wasm"),
        &hash_of("mask.wasm"),
        WasmLimits {
            mem_mb: Some(8),
            ..Default::default()
        },
    )
    .unwrap();
    let input = wide_batch(450, Some("t1"));
    let ids: Vec<_> = input.iter().map(|e| e.event_id).collect();
    let out = run(&p, input).await.unwrap();
    assert_eq!(out.len(), 450);
    assert_eq!(out.iter().map(|e| e.event_id).collect::<Vec<_>>(), ids);
    for (i, e) in out.iter().enumerate() {
        assert_eq!(after(e)["email"], json!("***"));
        assert_eq!(after(e)["id"], json!(i));
    }
    // About 4.5 MiB of JSON in chunks of 2 MiB.
    let chunks = counter_of("deltaforge_processor_chunks_total", "pchunk");
    assert_eq!(chunks, 3);
}

#[tokio::test]
async fn a_chunk_that_fails_with_memory_is_halved() {
    // About 4.5 MiB of JSON with mem_mb 16: chunks of 4 MiB and 0.5 MiB.
    // The guest holds 6 times its input: the full chunk fails with memory,
    // its halves of 2 MiB fit. The halves give the same output.
    counter_of("deltaforge_processor_chunks_total", "phalf");
    counter_of("deltaforge_processor_chunk_splits_total", "phalf");
    let p = WasmProcessor::new(
        "phalf".into(),
        "pipe".into(),
        &fixture_path("greedy.wasm"),
        &hash_of("greedy.wasm"),
        WasmLimits {
            mem_mb: Some(16),
            ..Default::default()
        },
    )
    .unwrap();
    let input = wide_batch(450, None);
    let ids: Vec<_> = input.iter().map(|e| e.event_id).collect();
    let out = run(&p, input).await.unwrap();
    assert_eq!(out.iter().map(|e| e.event_id).collect::<Vec<_>>(), ids);
    assert_eq!(
        counter_of("deltaforge_processor_chunk_splits_total", "phalf"),
        1
    );
    // The failed call, its two halves and the last chunk.
    assert_eq!(counter_of("deltaforge_processor_chunks_total", "phalf"), 4);
}

/// The fuel of a call grows with its input (`fuel_per_kib`): the same
/// chunk that fails with only the base fuel succeeds with fuel per KiB.
#[tokio::test]
async fn the_fuel_of_a_call_grows_with_its_input() {
    let slow = |fuel_per_kib| {
        wasm_with(
            "slow.wasm",
            WasmLimits {
                fuel: Some(1_000_000),
                fuel_per_kib: Some(fuel_per_kib),
                mem_mb: Some(8),
                timeout_ms: Some(60_000),
            },
        )
    };
    // One chunk of about 1.9 MiB; the guest makes 64 passes over it.
    let e = err_text(run(&slow(0), wide_batch(190, None)).await);
    assert!(e.contains("wasm processor p: fuel:"), "{e}");
    let out = run(&slow(10_000_000), wide_batch(190, None)).await.unwrap();
    assert_eq!(out.len(), 190);
}

/// `timeout_ms` is one deadline for the whole batch, not one per call. The
/// smallest timeout with which one chunk passes (t1) is found by bisection,
/// so it is the time the deadline covers for one chunk. A batch of 5 such
/// chunks needs about 5 x t1 and fails with a timeout of 2 x t1; with one
/// deadline per call it would pass.
#[tokio::test]
async fn the_timeout_covers_the_whole_batch() {
    let slow = |timeout_ms| {
        wasm_with(
            "slow.wasm",
            WasmLimits {
                fuel: Some(1_000_000_000_000),
                mem_mb: Some(8),
                timeout_ms: Some(timeout_ms),
                ..Default::default()
            },
        )
    };
    // One chunk of about 1.9 MiB (mem_mb 8).
    let passes =
        |t| async move { run(&slow(t), wide_batch(190, None)).await.is_ok() };
    let (mut lo, mut hi) = (1u64, 60_000u64);
    assert!(passes(hi).await, "one chunk passes with 60 s");
    while hi - lo > (hi / 10).max(10) {
        let mid = lo + (hi - lo) / 2;
        if passes(mid).await {
            hi = mid
        } else {
            lo = mid
        }
    }
    // 5 such chunks, with a timeout of 2 chunks.
    let e = err_text(run(&slow(hi * 2), wide_batch(950, None)).await);
    assert!(e.contains("wasm processor p: timeout:"), "{e}");
}

#[tokio::test]
async fn derive_keeps_parents_across_chunks() {
    // Four transactions of about 2.2 MiB of JSON: two do not fit in one
    // 4 MiB chunk, so each is a chunk of its own, about half full (the
    // output is twice the input).
    let input: Vec<Event> = ["t0", "t1", "t2", "t3"]
        .into_iter()
        .flat_map(|t| wide_batch(220, Some(t)))
        .collect();
    counter_of("deltaforge_processor_chunks_total", "pderive");
    let p = WasmProcessor::new(
        "pderive".into(),
        "pipe".into(),
        &fixture_path("derive.wasm"),
        &hash_of("derive.wasm"),
        WasmLimits {
            mem_mb: Some(16),
            ..Default::default()
        },
    )
    .unwrap();
    let out = run(&p, input.clone()).await.unwrap();
    assert_eq!(out.len(), 1760);
    assert_eq!(
        counter_of("deltaforge_processor_chunks_total", "pderive"),
        4
    );
    for (pair, original) in out.chunks(2).zip(&input) {
        assert_eq!(pair[0].event_id, original.event_id);
        let derived = &pair[1];
        assert!(derived.event_id.is_some());
        assert_ne!(derived.event_id, original.event_id);
        assert_eq!(
            derived.routing.as_ref().and_then(|r| r.topic.as_deref()),
            Some("audit")
        );
        assert_eq!(after(derived)["id"], after(original)["id"]);
    }
}

#[tokio::test]
async fn an_oversized_event_fails_with_memory_and_the_needed_mem_mb() {
    let p = wasm_with(
        "passthrough.wasm",
        WasmLimits {
            mem_mb: Some(8),
            ..Default::default()
        },
    );
    let mut input = batch();
    input.push(event(
        Op::Create,
        json!({"id": 9, "email": "x", "note": "n".repeat(3 << 20)}),
    ));
    let e = err_text(run(&p, input).await);
    assert!(e.contains("wasm processor p: memory:"), "{e}");
    assert!(e.contains("event 3"), "{e}");
    // 3 MiB of JSON needs 4 times that, rounded up.
    assert!(e.contains("mem_mb of at least 13"), "{e}");
}

#[tokio::test]
async fn a_guest_sleep_does_not_wait() {
    // Guest time is fuel time: a sleep must not hold the call in real time,
    // where neither fuel nor the deadline can end it.
    let p = wasm_with(
        "sleep.wasm",
        WasmLimits {
            timeout_ms: Some(300),
            ..Default::default()
        },
    );
    let r = tokio::time::timeout(Duration::from_secs(10), run(&p, batch()))
        .await
        .expect("the call must not wait for the guest's sleep");
    assert_eq!(r.unwrap().len(), 3);
}

#[tokio::test]
async fn a_long_error_text_is_cut() {
    let e = err_text(run(&wasm("bigerr.wasm"), batch()).await);
    assert!(e.contains("wasm processor p: err: eee"), "{}", &e[..80]);
    assert!(e.len() < 10 * 1024, "{}", e.len());
    assert!(e.contains("1048576 bytes"), "{}", &e[e.len() - 80..]);
}
