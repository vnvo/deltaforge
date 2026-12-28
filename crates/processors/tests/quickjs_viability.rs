//! QuickJS viability check (not a product path): can QuickJS run the
//! JavaScript processor's scripts, and does it enforce time and memory
//! limits? `#[ignore]`d; run by hand:
//!
//! `cargo test -p processors --test quickjs_viability -- --ignored --nocapture --test-threads=1`

#[path = "support/quickjs.rs"]
mod quickjs;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use deltaforge_core::canonical::schema::{
    ColumnType, ColumnTypes, ResolvedSchemas, SchemaRef,
};
use deltaforge_core::canonical::{IntWidth, fixture};
use deltaforge_core::{
    BatchContext, Event, EventId, EventRouting, NativeOpts, Op, Processor,
    SourceInfo, SourcePosition, Transaction, TypeMapping,
};
use processors::JsProcessor;
use quickjs::{Limits, QuickJs, run_on_quickjs};
use regex::Regex;
use serde_json::{Value, json};

const USERS_V1: &str = "users-v1";

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// Every JavaScript processor script in the repository: raw and plain
/// string literals with `processBatch` in the processor tests and
/// benchmarks, `javascript` processors in the examples, and `javascript`
/// or YAML blocks in the docs. `(where, script)`.
fn scripts() -> Vec<(String, String)> {
    let mut out = Vec::new();
    let raw = Regex::new(r##"(?s)r#"(.*?)"#"##).unwrap();
    let plain =
        Regex::new(r#""((?:[^"\\\n]|\\.)*processBatch(?:[^"\\\n]|\\.)*)""#)
            .unwrap();
    for f in [
        "crates/processors/tests/js_processor_tests.rs",
        "crates/processors/tests/script_contract_tests.rs",
        "crates/processors/benches/js_processor_bench.rs",
    ] {
        let src = std::fs::read_to_string(root().join(f)).expect(f);
        for c in raw.captures_iter(&src) {
            if c[1].contains("processBatch") {
                out.push((f.to_string(), c[1].to_string()));
            }
        }
        for c in plain.captures_iter(&src) {
            let s: String = serde_json::from_str(&format!("\"{}\"", &c[1]))
                .unwrap_or_else(|_| c[1].to_string());
            out.push((f.to_string(), s));
        }
    }
    let mut yaml_docs = Vec::new();
    let block = Regex::new(r"(?s)```(\w*)\n(.*?)```").unwrap();
    for dir in ["examples", "docs/src"] {
        walk(&root().join(dir), &mut |p| {
            let rel = p.strip_prefix(root()).unwrap().display().to_string();
            let text = std::fs::read_to_string(p).unwrap_or_default();
            match p.extension().and_then(|e| e.to_str()) {
                Some("yaml" | "yml") => yaml_docs.push((rel, text)),
                Some("md") => {
                    for c in block.captures_iter(&text) {
                        match &c[1] {
                            "javascript" | "js"
                                if c[2].contains("processBatch") =>
                            {
                                out.push((rel.clone(), c[2].to_string()))
                            }
                            "yaml" | "yml" => {
                                yaml_docs.push((rel.clone(), c[2].to_string()))
                            }
                            _ => {}
                        }
                    }
                }
                _ => {}
            }
        });
    }
    for (rel, text) in yaml_docs {
        // After a parse error the document iterator can repeat the error
        // without end: stop at the first one.
        for doc in serde_yaml::Deserializer::from_str(&text) {
            use serde::Deserialize;
            match Value::deserialize(doc) {
                Ok(v) => inline_scripts(&v, &rel, &mut out),
                Err(_) => break,
            }
        }
    }
    out.retain(|(_, s)| s.contains("processBatch"));
    out.dedup_by(|a, b| a.1 == b.1);
    out
}

fn walk(dir: &Path, f: &mut dyn FnMut(&Path)) {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return;
    };
    let mut entries: Vec<_> =
        rd.filter_map(Result::ok).map(|e| e.path()).collect();
    entries.sort();
    for p in entries {
        if p.is_dir() {
            walk(&p, f);
        } else {
            f(&p);
        }
    }
}

fn inline_scripts(v: &Value, rel: &str, out: &mut Vec<(String, String)>) {
    match v {
        Value::Object(m) => {
            if m.get("type").and_then(Value::as_str) == Some("javascript") {
                if let Some(s) = m.get("inline").and_then(Value::as_str) {
                    out.push((rel.to_string(), s.to_string()));
                }
            }
            m.values().for_each(|x| inline_scripts(x, rel, out));
        }
        Value::Array(a) => a.iter().for_each(|x| inline_scripts(x, rel, out)),
        _ => {}
    }
}

fn schema() -> Arc<ColumnTypes> {
    let int = ColumnType::Int {
        width: IntWidth::W32,
        unsigned: false,
    };
    Arc::new(ColumnTypes::new(
        USERS_V1.into(),
        Some(1),
        vec![
            ("id".into(), int.clone()),
            ("email".into(), ColumnType::Text),
            ("sku".into(), ColumnType::Text),
            ("qty".into(), int),
        ],
    ))
}

/// A batch with each op, one routed event and one transaction.
fn batch() -> Vec<Event> {
    [Op::Create, Op::Update, Op::Delete, Op::Create]
        .into_iter()
        .enumerate()
        .map(|(i, op)| {
            let row = fixture::row(json!({
                "id": i, "email": format!("u{i}@x"), "sku": format!("SKU-{i}"), "qty": i * 3
            }));
            let (before, after) = match op {
                Op::Delete => (Some(row), None),
                Op::Update => (Some(row.clone()), Some(row)),
                _ => (None, Some(row)),
            };
            let mut ev = Event::new_row(
                EventId::mysql_row_server(1, "q", 1, i as u32),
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
                64,
            );
            ev.schema_version = Some(USERS_V1.into());
            ev.schema_sequence = Some(1);
            if i == 0 {
                ev.routing = Some(EventRouting {
                    topic: Some("orig".into()),
                    ..Default::default()
                });
            }
            if i < 2 {
                ev.transaction = Some(Transaction {
                    id: "tx1".into(),
                    total_order: None,
                    data_collection_order: None,
                    split: false,
                });
            }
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

/// The outputs as compared: the rendering without the id (derived ids
/// depend on the processor digest) and the routing.
fn shown(out: &[Event]) -> Vec<Value> {
    out.iter()
        .map(|e| {
            let mut v = e.native_value(NativeOpts::default()).unwrap();
            v.as_object_mut().unwrap().remove("event_id");
            json!({"event": v, "routing": e.routing})
        })
        .collect()
}

/// Each script on V8 (the JavaScript processor) and on QuickJS with the
/// same batch. "same" when both give the same outputs or both fail.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "QuickJS viability check, run by hand"]
async fn the_existing_scripts_run_on_quickjs() {
    let all = scripts();
    assert!(all.len() > 10, "found {} scripts", all.len());
    let (mut same, mut differ) = (0, 0);
    println!("| # | Source | V8 | QuickJS | Result |");
    println!("|---|--------|----|---------|--------|");
    let mut skipped = 0;
    for (n, (from, script)) in all.iter().enumerate() {
        // The limit tests' endless loops: V8 does not stop them (its worker
        // thread runs on), so they are not compared here; the QuickJS
        // interrupt is checked by its own test.
        if script.contains("while (true)") || script.contains("while(true)") {
            println!("| {n} | {from} | - | - | skipped (endless loop) |");
            skipped += 1;
            continue;
        }
        let input = batch();
        let v8 = match JsProcessor::new("v8".into(), script.clone(), None) {
            Ok(p) => p.process(input.clone(), &ctx(&input)).await,
            Err(e) => Err(e),
        };
        let qjs = QuickJs::new(
            script,
            Limits {
                memory: None,
                timeout: Some(Duration::from_secs(5)),
            },
        )
        .and_then(|q| q.process(input.clone(), &ctx(&input)));
        let cell = |r: &anyhow::Result<Vec<Event>>| match r {
            Ok(o) => format!("ok ({} out)", o.len()),
            Err(e) => {
                let t = format!("{e:#}").replace(['\n', '|'], " ");
                format!("err: {}", t.chars().take(100).collect::<String>())
            }
        };
        let result = match (&v8, &qjs) {
            (Ok(a), Ok(b)) if shown(a) == shown(b) => "same",
            (Err(_), Err(_)) => "same (both fail)",
            _ => "DIFFERENT",
        };
        if result == "DIFFERENT" {
            differ += 1;
        } else {
            same += 1;
        }
        println!(
            "| {n} | {from} | {} | {} | {result} |",
            cell(&v8),
            cell(&qjs)
        );
    }
    println!(
        "\nscripts: {}, same: {same}, different: {differ}, skipped: {skipped}",
        all.len()
    );
}

#[test]
#[ignore = "QuickJS viability check, run by hand"]
fn a_looping_script_is_stopped_by_the_interrupt_handler() {
    let limit = Duration::from_millis(100);
    let q = QuickJs::new(
        "function processBatch(events) { while (true) {} }",
        Limits {
            memory: None,
            timeout: Some(limit),
        },
    )
    .unwrap();
    let t = Instant::now();
    let e = q.run_json("[]").unwrap_err();
    let took = t.elapsed();
    println!("loop stopped after {took:?}: {e}");
    assert!(e.starts_with("interrupted"), "{e}");
    assert!(took < limit * 2, "{took:?}");
    // A fresh engine runs a script on the same thread after an interrupt.
    let q2 = run_on_quickjs("function processBatch(e) { return e; }", "[{}]");
    assert_eq!(q2.unwrap(), "[{}]");
}

#[test]
#[ignore = "QuickJS viability check, run by hand"]
fn an_allocating_script_is_stopped_by_the_memory_limit() {
    let q = QuickJs::new(
        // Allocates without bound on an empty batch only.
        r#"function processBatch(events) {
            const held = [];
            while (events.length === 0) held.push("x".repeat(1 << 16) + held.length);
            return events;
        }"#,
        Limits {
            memory: Some(64 << 20),
            timeout: Some(Duration::from_secs(30)),
        },
    )
    .unwrap();
    let t = Instant::now();
    let e = q.run_json("[]").unwrap_err();
    println!("allocation stopped after {:?}: {e}", t.elapsed());
    assert!(
        !e.starts_with("interrupted"),
        "the memory limit, not the timeout: {e}"
    );
    // The memory failure is an error, not an abort: the same engine runs
    // the next call (its garbage is collected).
    assert_eq!(q.run_json("[{}]").unwrap(), "[{}]");
}
