//! A JavaScript processor on QuickJS (`rquickjs`), for the viability check
//! only (not a product path). It loads the JavaScript processor's preamble
//! (`src/js_preamble.js`, the file `js.rs` loads) and the script, and runs
//! `processBatch` on the batch JSON of the `wasm` processor
//! (`processors::script_io`): the same rendering and output checks, another
//! engine.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Result, anyhow};
use deltaforge_core::{BatchContext, Event};
use processors::script_io;
use rquickjs::{CatchResultExt, Context, Function, Runtime};

pub const PREAMBLE: &str = include_str!("../../src/js_preamble.js");

/// Calls `processBatch` on a JSON array and returns the output JSON array.
/// A `null` or `undefined` result is the (mutated) input, a single event
/// is an array of one, as in the JavaScript processor.
const RUN: &str = r#"
function __df_run(input) {
    const events = JSON.parse(input);
    __df_setup(events, events.map((e) => e.__routing || null));
    let out = processBatch(events);
    if (out === null || out === undefined) out = events;
    if (!Array.isArray(out)) out = [out];
    return JSON.stringify(out);
}
"#;

/// Limits of one engine: memory in bytes and time per call.
#[derive(Clone, Copy)]
pub struct Limits {
    pub memory: Option<usize>,
    pub timeout: Option<Duration>,
}

pub struct QuickJs {
    // The context holds the runtime.
    ctx: Context,
    deadline: Arc<std::sync::Mutex<Option<Instant>>>,
    interrupted: Arc<AtomicBool>,
    timeout: Option<Duration>,
}

impl QuickJs {
    pub fn new(script: &str, limits: Limits) -> Result<Self> {
        let rt = Runtime::new()?;
        if let Some(bytes) = limits.memory {
            rt.set_memory_limit(bytes);
        }
        let deadline: Arc<std::sync::Mutex<Option<Instant>>> = Arc::default();
        let interrupted = Arc::new(AtomicBool::new(false));
        {
            let deadline = deadline.clone();
            let interrupted = interrupted.clone();
            rt.set_interrupt_handler(Some(Box::new(move || {
                let past = deadline
                    .lock()
                    .unwrap()
                    .is_some_and(|d| Instant::now() >= d);
                if past {
                    interrupted.store(true, Ordering::Relaxed);
                }
                past
            })));
        }
        let ctx = Context::full(&rt)?;
        ctx.with(|c| -> Result<()> {
            for (name, src) in
                [("preamble", PREAMBLE), ("script", script), ("run", RUN)]
            {
                c.eval::<(), _>(src)
                    .catch(&c)
                    .map_err(|e| anyhow!("{name}: {e}"))?;
            }
            let f: rquickjs::Value<'_> = c.globals().get("processBatch")?;
            if !f.is_function() {
                return Err(anyhow!("global 'processBatch' is not a function"));
            }
            Ok(())
        })?;
        Ok(Self {
            ctx,
            deadline,
            interrupted,
            timeout: limits.timeout,
        })
    }

    /// `processBatch` on the JSON array `input`; the error text of a
    /// thrown exception, an interrupt or a memory failure.
    pub fn run_json(&self, input: &str) -> Result<String, String> {
        *self.deadline.lock().unwrap() =
            self.timeout.map(|t| Instant::now() + t);
        self.interrupted.store(false, Ordering::Relaxed);
        let out = self.ctx.with(|c| {
            let run: Function<'_> =
                c.globals().get("__df_run").map_err(|e| e.to_string())?;
            run.call::<_, String>((input,))
                .catch(&c)
                .map_err(|e| e.to_string())
        });
        *self.deadline.lock().unwrap() = None;
        if self.interrupted.load(Ordering::Relaxed) {
            return Err(format!(
                "interrupted: {}",
                out.err().unwrap_or_default()
            ));
        }
        out
    }

    /// The batch through `processBatch` with the boundary of the `wasm`
    /// processor.
    pub fn process(
        &self,
        events: Vec<Event>,
        ctx: &BatchContext,
    ) -> Result<Vec<Event>> {
        let batch = script_io::render(events, ctx)?;
        let out = self
            .run_json(&batch.input)
            .map_err(|e| anyhow!("quickjs: {e}"))?;
        batch.finish(&out, "quickjs:check")
    }
}

/// `processBatch` of `script` on `batch_json` in a fresh engine without
/// limits.
pub fn run_on_quickjs(
    script: &str,
    batch_json: &str,
) -> Result<String, String> {
    let engine = QuickJs::new(
        script,
        Limits {
            memory: None,
            timeout: None,
        },
    )
    .map_err(|e| format!("{e:#}"))?;
    engine.run_json(batch_json)
}
