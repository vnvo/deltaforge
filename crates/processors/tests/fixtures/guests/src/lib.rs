//! Test guests for the `wasm` processor. Each feature builds one guest; the
//! behavior of each guest is in its name (see the fixture table in
//! `crates/processors/tests/wasm_fixtures.rs`).
#![allow(dead_code, unused_imports)]

#[cfg(not(feature = "extra_import"))]
wit_bindgen::generate!({
    path: "../../../wit",
    world: "deltaforge:processor/processor@0.1.0",
});

#[cfg(feature = "extra_import")]
wit_bindgen::generate!({
    inline: "
        package test:extra;
        interface thing { ping: func(); }
        world extra {
            import thing;
            include deltaforge:processor/processor@0.1.0;
        }
    ",
    path: "../../../wit",
    world: "test:extra/extra",
    generate_all,
});

use exports::deltaforge::processor::process::Guest;
use serde_json::{Value, json};

struct G;

// The guests stay within 4 times their input at peak (the chunk size is
// `mem_mb / 4`): each parses the input, drops it, and writes its output
// into a buffer sized from the input.

fn events(batch: String) -> Result<(Vec<Value>, usize), String> {
    let len = batch.len();
    let events = serde_json::from_str(&batch).map_err(|e| e.to_string())?;
    drop(batch);
    Ok((events, len))
}

fn render(events: &[Value], capacity: usize) -> Result<String, String> {
    let mut out = Vec::with_capacity(capacity + 64);
    serde_json::to_writer(&mut out, events).map_err(|e| e.to_string())?;
    String::from_utf8(out).map_err(|e| e.to_string())
}

impl Guest for G {
    #[allow(unused_variables, unreachable_code)]
    fn process_batch(batch: String) -> Result<String, String> {
        #[cfg(feature = "passthrough")]
        return Ok(batch);

        #[cfg(feature = "mask")]
        {
            let (mut events, len) = events(batch)?;
            for e in &mut events {
                if let Some(after) = e.get_mut("after").and_then(Value::as_object_mut) {
                    after.insert("email".into(), json!("***"));
                }
            }
            return render(&events, len);
        }

        #[cfg(feature = "filter")]
        {
            let (events, len) = events(batch)?;
            let events: Vec<Value> =
                events.into_iter().filter(|e| e["op"] != "d").collect();
            return render(&events, len);
        }

        #[cfg(feature = "derive")]
        {
            let (events, len) = events(batch)?;
            // Each derived copy also gains `__df_parent` and `__routing`.
            let mut out = Vec::with_capacity(2 * len + len / 8 + 1024);
            out.push(b'[');
            for (i, mut e) in events.into_iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                serde_json::to_writer(&mut out, &e).map_err(|e| e.to_string())?;
                let obj = e.as_object_mut().ok_or("not an object")?;
                let id = obj.remove("__df_id").ok_or("no __df_id")?;
                obj.insert("__df_parent".into(), id);
                obj.insert("__routing".into(), json!({"topic": "audit"}));
                out.push(b',');
                serde_json::to_writer(&mut out, &e).map_err(|e| e.to_string())?;
            }
            out.push(b']');
            return String::from_utf8(out).map_err(|e| e.to_string());
        }

        #[cfg(feature = "dup")]
        {
            let (events, len) = events(batch)?;
            let first = events.first().ok_or("empty batch")?.clone();
            return render(&[first.clone(), first], len);
        }

        #[cfg(feature = "err")]
        return Err("bad batch".into());

        #[cfg(feature = "trap")]
        panic!("trap guest");

        #[cfg(feature = "spin")]
        {
            let mut n = 0u64;
            loop {
                n = std::hint::black_box(n.wrapping_add(1));
            }
        }

        #[cfg(feature = "alloc")]
        {
            let mut held: Vec<Vec<u8>> = Vec::new();
            loop {
                held.push(std::hint::black_box(vec![1u8; 1 << 20]));
            }
        }

        #[cfg(feature = "greedy")]
        {
            // Holds 5 copies of its input (past 4 times): a full chunk fails
            // with memory, a half chunk fits.
            let copies: Vec<String> = (0..5).map(|_| batch.clone()).collect();
            std::hint::black_box(&copies);
            return Ok(batch);
        }

        #[cfg(feature = "slow")]
        {
            // Work in proportion to the input: 64 passes over its bytes.
            let mut sum = 0u64;
            for _ in 0..64 {
                for b in batch.bytes() {
                    sum = sum.wrapping_mul(31).wrapping_add(u64::from(b));
                }
            }
            std::hint::black_box(sum);
            return Ok(batch);
        }

        #[cfg(feature = "state")]
        {
            use std::sync::atomic::{AtomicU64, Ordering};
            static CALLS: AtomicU64 = AtomicU64::new(0);
            let n = CALLS.fetch_add(1, Ordering::SeqCst) + 1;
            let (mut events, len) = events(batch)?;
            for e in &mut events {
                if let Some(after) = e.get_mut("after").and_then(Value::as_object_mut) {
                    after.insert("n".into(), json!(n));
                }
            }
            return render(&events, len);
        }

        #[cfg(feature = "clock")]
        {
            let wall = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_err(|e| e.to_string())?
                .as_millis() as u64;
            let start = std::time::Instant::now();
            let mut n = 0u64;
            for i in 0..10_000u64 {
                n = std::hint::black_box(n.wrapping_add(i));
            }
            let mono_ns = start.elapsed().as_nanos() as u64;
            let mut bytes = [0u8; 8];
            getrandom::fill(&mut bytes).map_err(|e| e.to_string())?;
            let (mut events, len) = events(batch)?;
            for e in &mut events {
                if let Some(after) = e.get_mut("after").and_then(Value::as_object_mut) {
                    after.insert("wall_ms".into(), json!(wall.to_string()));
                    after.insert("mono_ns".into(), json!(mono_ns.to_string()));
                    after.insert("random".into(), json!(format!("{bytes:02x?}")));
                }
            }
            return render(&events, len);
        }

        #[cfg(feature = "fs")]
        {
            let file = match std::fs::read_to_string("/etc/hostname") {
                Ok(text) => format!("read: {text}"),
                Err(e) => format!("error: {e}"),
            };
            let env = std::env::var("HOME").ok();
            let vars = std::env::vars().count();
            let (mut events, len) = events(batch)?;
            for e in &mut events {
                if let Some(after) = e.get_mut("after").and_then(Value::as_object_mut) {
                    after.insert("file".into(), json!(file));
                    after.insert("home".into(), json!(env));
                    after.insert("vars".into(), json!(vars.to_string()));
                }
            }
            return render(&events, len);
        }

        #[cfg(feature = "log")]
        {
            use deltaforge::processor::host::{Level, log};
            for i in 0..10_000 {
                log(Level::Info, &format!("line {i}"));
            }
            println!("stdout line");
            return Ok(batch);
        }

        #[cfg(feature = "sleep")]
        {
            std::thread::sleep(std::time::Duration::from_secs(86_400));
            return Ok(batch);
        }

        #[cfg(feature = "bigerr")]
        return Err("e".repeat(1 << 20));

        #[cfg(feature = "extra_import")]
        {
            test::extra::thing::ping();
            return Ok(batch);
        }

        Err("no guest feature".into())
    }
}

export!(G);
