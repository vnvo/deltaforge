//! The `javascript` processor on QuickJS (QuickJS-NG through `rquickjs`).
//!
//! # Values at the JavaScript boundary
//!
//! The script gets the batch JSON of the `wasm` processor (see
//! [`crate::script_boundary`]): each event's native rendering for its own
//! mapping version, every 64-bit integer as its exact decimal string
//! (JavaScript numbers are doubles). Column types never enter the script:
//! each output's rows are re-typed against the input event it retains or
//! derives from. An unchanged value comes back exactly; a changed value
//! parses exactly as its column's type or fails the batch; a new column is
//! an untyped document.
//!
//! # One runtime per call
//!
//! Each call (each chunk of a batch, see [`crate::script_run`]) runs in a
//! new QuickJS runtime with a heap cap (`mem_mb`) and an interrupt at the
//! batch deadline (`timeout_ms`). No global stays from one batch to the
//! next. `Date` gives the first event's `ts_ms` and does not move,
//! `Math.random` comes from a ChaCha20 stream seeded by the processor and
//! the input ids, and `console` goes to the log: the output of a call
//! depends only on its input.

use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context as _, Result, anyhow};
use async_trait::async_trait;
use deltaforge_config::JsLimits;
use deltaforge_core::{BatchContext, Event, Processor};
use rand_chacha::ChaCha20Rng;
use rand_chacha::rand_core::{Rng, SeedableRng};
use rquickjs::{CatchResultExt, Context, Function, Runtime};

use crate::script_boundary;
use crate::script_run::{Failure, ScriptRun, timed_out};
use crate::wasm::Level;
use crate::wasm::host::{GuestLog, MAX_ERR_TEXT, SharedLog, clip};

/// JavaScript preamble evaluated before the user script.
///
/// Provides `ev.route({topic, key, headers})` for per-event routing
/// control, `route(ev, opts)` for new events, `derive(parent, output)` and
/// `transactions(events)`.
const JS_PREAMBLE: &str = include_str!("js_preamble.js");

/// The engine in the identity digest: a processor on another engine has
/// another identity.
const ENGINE_TAG: &str = "quickjs-ng/1";

/// The QuickJS stack cap. Below the 2 MiB stack of a blocking task thread,
/// so a deep recursion is a script error, not a crash.
const MAX_STACK: usize = 1 << 20;

/// The host objects of a call: the fixed clock, the seeded random stream
/// and `console`. Called with the first event's `ts_ms`, a random function
/// and a log function `(level, text)`.
const HOST_JS: &str = r#"
(function (ts, rnd, log) {
    const D = Date;
    function Date_(...a) {
        if (!new.target) return new D(ts).toString();
        return a.length === 0 ? new D(ts) : new D(...a);
    }
    Object.setPrototypeOf(Date_, D);
    Date_.prototype = D.prototype;
    Object.defineProperty(Date_, "now", {
        value: () => ts, writable: true, configurable: true,
    });
    Object.defineProperty(D.prototype, "constructor", {
        value: Date_, writable: true, configurable: true,
    });
    globalThis.Date = Date_;
    Math.random = rnd;
    // The monotonic clock does not move either.
    Object.defineProperty(globalThis, "performance", {
        value: Object.freeze({ now: () => 0, timeOrigin: ts }),
        writable: true, configurable: true,
    });
    const text = (a) => {
        if (typeof a === "string") return a;
        try { const j = JSON.stringify(a); return j === undefined ? String(a) : j; }
        catch (_) { return String(a); }
    };
    const out = (level) => (...args) => log(level, args.map(text).join(" "));
    globalThis.console = {
        debug: out(0), log: out(1), info: out(1), warn: out(2), error: out(3),
    };
})
"#;

/// Calls `processBatch` on a JSON array and returns the output JSON array.
/// A `null` or `undefined` result is the (mutated) input, a single event
/// is an array of one.
const RUN_JS: &str = r#"
function __df_run(input) {
    const events = JSON.parse(input);
    __df_setup(events, events.map((e) => e.__routing || null));
    let out = processBatch(events);
    if (out === null || out === undefined) out = events;
    else if (!Array.isArray(out)) {
        if (typeof out !== "object") {
            throw new TypeError("processBatch returned unsupported type: " +
                typeof out + " (expected array, object, or null)");
        }
        out = [out];
    }
    return JSON.stringify(out);
}
"#;

struct Inner {
    id: Arc<str>,
    pipeline: String,
    digest: String,
    script: String,
    mem_mb: u64,
    timeout_ms: u64,
}

/// A `type: javascript` processor.
pub struct JsProcessor {
    inner: Arc<Inner>,
}

impl JsProcessor {
    /// A processor outside a pipeline (tests, benchmarks).
    pub fn new(
        id: String,
        inline: String,
        limits: Option<JsLimits>,
    ) -> Result<Self> {
        Self::for_pipeline(id, String::new(), inline, limits)
    }

    /// Checks the limits and the script: it must evaluate and define a
    /// `processBatch` function.
    pub fn for_pipeline(
        id: String,
        pipeline: String,
        inline: String,
        limits: Option<JsLimits>,
    ) -> Result<Self> {
        let limits = limits.unwrap_or_default();
        limits
            .validate()
            .map_err(|e| anyhow!(e))
            .with_context(|| format!("javascript processor {id}"))?;
        let digest = crate::digest::js_digest(
            &inline,
            &serde_json::json!({
                "engine": ENGINE_TAG,
                "mem_mb": limits.mem_mb(),
            }),
        );
        let inner = Inner {
            id: id.into(),
            pipeline,
            digest,
            script: inline,
            mem_mb: limits.mem_mb(),
            timeout_ms: limits.timeout_ms(),
        };
        inner.check().map_err(|(_, e)| {
            anyhow!("javascript processor {}: {e}", inner.id)
        })?;
        Ok(Self {
            inner: Arc::new(inner),
        })
    }
}

impl Inner {
    /// Evaluates the script once, without input.
    fn check(&self) -> Result<String, (Failure, String)> {
        let deadline = Instant::now() + Duration::from_millis(self.timeout_ms);
        self.with_engine(0, [0; 32], deadline, |c| {
            let f: rquickjs::Value<'_> =
                c.globals().get("processBatch").map_err(|e| e.to_string())?;
            if !f.is_function() {
                return Err("global 'processBatch' is not a function".into());
            }
            Ok(String::new())
        })
    }

    /// One call of `processBatch` on `input` (a JSON array).
    fn call(
        &self,
        input: &str,
        first_ts_ms: i64,
        seed: [u8; 32],
        deadline: Instant,
    ) -> Result<String, (Failure, String)> {
        self.with_engine(first_ts_ms, seed, deadline, |c| {
            let run: Function<'_> =
                c.globals().get("__df_run").map_err(|e| e.to_string())?;
            run.call::<_, String>((input,))
                .catch(c)
                .map_err(|e| e.to_string())
        })
    }

    /// A new runtime and context with the host objects, the preamble and
    /// the script, then `f`. The runtime has the heap cap and the
    /// interrupt at `deadline`; a failure is classed `timeout` when the
    /// interrupt fired, `memory` when an allocation was refused, otherwise
    /// `err`.
    fn with_engine(
        &self,
        first_ts_ms: i64,
        seed: [u8; 32],
        deadline: Instant,
        f: impl for<'js> FnOnce(&rquickjs::Ctx<'js>) -> Result<String, String>,
    ) -> Result<String, (Failure, String)> {
        if Instant::now() >= deadline {
            return Err((Failure::Timeout, timed_out(self.timeout_ms)));
        }
        let host =
            |e: rquickjs::Error| (Failure::Host, format!("quickjs: {e}"));
        let rt = Runtime::new().map_err(host)?;
        rt.set_memory_limit((self.mem_mb << 20) as usize);
        rt.set_max_stack_size(MAX_STACK);
        let interrupted = Arc::new(AtomicBool::new(false));
        {
            let interrupted = interrupted.clone();
            rt.set_interrupt_handler(Some(Box::new(move || {
                let past = Instant::now() >= deadline;
                if past {
                    interrupted.store(true, Ordering::Relaxed);
                }
                past
            })));
        }
        let log = GuestLog::shared(self.id.clone());
        let result = {
            let ctx = Context::full(&rt).map_err(host)?;
            ctx.with(|c| -> Result<String, String> {
                install_host(&c, first_ts_ms, seed, &log)?;
                for (name, src) in [
                    ("preamble", JS_PREAMBLE),
                    ("script", self.script.as_str()),
                    ("run", RUN_JS),
                ] {
                    c.eval::<(), _>(src)
                        .catch(&c)
                        .map_err(|e| format!("{name}: {e}"))?;
                }
                f(&c)
            })
        };
        result.map_err(|text| {
            let text = clip(&text, MAX_ERR_TEXT).into_owned();
            if interrupted.load(Ordering::Relaxed) {
                (
                    Failure::Timeout,
                    format!("{}: {text}", timed_out(self.timeout_ms)),
                )
            } else if text.contains("out of memory") {
                (
                    Failure::Memory,
                    format!(
                        "the script needed more than mem_mb {} MiB: {text}",
                        self.mem_mb
                    ),
                )
            } else {
                (Failure::Err, text)
            }
        })
    }
}

/// The fixed clock, the seeded `Math.random` and `console` of one call.
fn install_host(
    c: &rquickjs::Ctx<'_>,
    first_ts_ms: i64,
    seed: [u8; 32],
    log: &SharedLog,
) -> Result<(), String> {
    let rng = Rc::new(RefCell::new(ChaCha20Rng::from_seed(seed)));
    let rnd = Function::new(c.clone(), move || -> f64 {
        // 53 random bits: a double in [0, 1).
        (rng.borrow_mut().next_u64() >> 11) as f64 / (1u64 << 53) as f64
    })
    .map_err(|e| e.to_string())?;
    let log = log.clone();
    let log_fn = Function::new(c.clone(), move |level: i32, text: String| {
        let level = match level {
            0 => Level::Debug,
            1 => Level::Info,
            2 => Level::Warn,
            _ => Level::Error,
        };
        if let Ok(mut log) = log.lock() {
            log.line(level, &text);
        }
    })
    .map_err(|e| e.to_string())?;
    let setup: Function<'_> =
        c.eval(HOST_JS).catch(c).map_err(|e| format!("host: {e}"))?;
    setup
        .call::<_, ()>((first_ts_ms as f64, rnd, log_fn))
        .catch(c)
        .map_err(|e| format!("host: {e}"))
}

#[async_trait]
impl Processor for JsProcessor {
    fn id(&self) -> &str {
        &self.inner.id
    }

    fn identity_digest(&self) -> &str {
        &self.inner.digest
    }

    async fn process(
        &self,
        events: Vec<Event>,
        ctx: &BatchContext,
    ) -> Result<Vec<Event>> {
        if events.is_empty() {
            return Ok(Vec::new());
        }
        let batch = script_boundary::resolve_schemas(events, ctx);
        let inner = self.inner.clone();
        tokio::task::spawn_blocking(move || {
            let prepared = script_boundary::prepare(batch)?;
            let run = ScriptRun {
                kind: "javascript",
                id: &inner.id,
                pipeline: &inner.pipeline,
                digest: &inner.digest,
                mem_mb: inner.mem_mb,
                timeout_ms: inner.timeout_ms,
            };
            run.process_prepared(prepared, &|input, ts, seed, deadline| {
                inner.call(input, ts, seed, deadline)
            })
        })
        .await
        .context("javascript processor task failed")?
    }
}

#[cfg(test)]
mod tests {
    /// A document (a column and an extension, objects nested in arrays at
    /// several levels) renders the same bytes live, in the stored durable
    /// form and after replay, here where `serde_json` keeps insertion order.
    #[test]
    fn documents_render_identically_live_stored_and_replayed() {
        use deltaforge_core::canonical::{
            CanonicalRow, CanonicalValue, Document,
        };
        let doc = || {
            Document::new(
                serde_json::from_str(
                    r#"{"z":[{"y":{"b":[{"d":1,"c":2}],"a":0}}],"a":[[{"q":1,"p":2}]]}"#,
                )
                .unwrap(),
            )
        };
        let row = CanonicalRow::with_extensions(
            vec![
                (
                    "id".into(),
                    CanonicalValue::Db(
                        deltaforge_core::canonical::DbValue::int(
                            7,
                            deltaforge_core::canonical::IntWidth::W64,
                        )
                        .unwrap(),
                    ),
                ),
                ("payload".into(), CanonicalValue::Document(doc())),
            ],
            [("added".to_string(), doc())],
        )
        .unwrap();
        let live = deltaforge_core::Event::new_row(
            deltaforge_core::EventId::mysql_row_server(1, "t", 1, 1),
            deltaforge_core::SourceInfo {
                version: "1".into(),
                connector: "mysql".into(),
                name: "p".into(),
                ts_ms: 0,
                db: "d".into(),
                schema: None,
                table: "t".into(),
                snapshot: None,
                position: Default::default(),
            },
            deltaforge_core::Op::Create,
            None,
            Some(row),
            deltaforge_core::TypeMapping::V2,
            0,
            0,
        );
        let stored = serde_json::to_vec(&live.to_durable()).unwrap();
        let replayed = deltaforge_core::Event::from_durable(
            serde_json::from_slice(&stored).unwrap(),
        )
        .unwrap();
        let render = |e: &deltaforge_core::Event| {
            serde_json::to_vec(&e.native(Default::default()).unwrap()).unwrap()
        };
        assert_eq!(render(&live), render(&replayed));
        let expected = r#"{"a":[[{"p":2,"q":1}]],"z":[{"y":{"a":0,"b":[{"c":2,"d":1}]}}]}"#;
        let live_json = String::from_utf8(render(&live)).unwrap();
        assert!(live_json.contains(expected), "{live_json}");
        assert_eq!(
            serde_json::to_vec(&replayed.to_durable()).unwrap(),
            stored,
            "the stored form is a fixed point"
        );
    }

    /// Without V8's crate, this crate turns `preserve_order` on itself:
    /// JSON maps keep insertion order, as production builds always had.
    #[test]
    fn json_maps_keep_insertion_order() {
        let v: serde_json::Value =
            serde_json::from_str(r#"{"z":1,"a":2,"m":3}"#).unwrap();
        assert_eq!(v.to_string(), r#"{"z":1,"a":2,"m":3}"#);
    }

    /// This crate turns on `serde_json`'s `preserve_order` (production
    /// builds have it); a document still has one key order (sorted), so it
    /// renders the same live and after the durable round trip.
    #[test]
    fn documents_have_one_key_order_whatever_the_insertion() {
        let inserted: serde_json::Value = serde_json::from_str(
            r#"{"z":1,"a":{"y":[{"q":1,"b":2}],"b":true}}"#,
        )
        .unwrap();
        let d = deltaforge_core::canonical::Document::new(inserted);
        assert_eq!(
            serde_json::to_string(d.value()).unwrap(),
            r#"{"a":{"b":true,"y":[{"b":2,"q":1}]},"z":1}"#
        );
    }
}
