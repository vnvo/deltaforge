//! JavaScript processor using Deno runtime.
//!
//! # Values at the JavaScript boundary
//!
//! Scripts see each event's native rendering for its own mapping version,
//! with every 64-bit integer as its exact decimal string (JavaScript numbers
//! are doubles). Column types never enter the script: each output's rows are
//! re-typed against the input event it retains or derives from (see
//! [`crate::js_boundary`]). An unchanged value comes back exactly; a changed
//! value parses exactly as its column's type or fails the batch; a new
//! column is an untyped document.

use std::thread;

use anyhow::{Context, Result, anyhow, bail};
use async_trait::async_trait;
use deltaforge_core::{BatchContext, Event, EventId, Processor};

use crate::js_boundary::{Authority, JsInput, SchemaCtx};
use crate::script_boundary::{self, finalize_output, value_type_name};
use deno_core::{JsRuntime, RuntimeOptions, extension};
use deno_core::{serde_v8, v8};
use serde_json::Value;
use tokio::sync::{mpsc, oneshot};
use tracing::{debug, error, info};

extension!(df_ext, ops = [op_log],);

#[deno_core::op2(fast)]
fn op_log(#[string] msg: &str) {
    println!("[js] {msg}");
}

/// JavaScript preamble injected before user script.
///
/// Provides `ev.route({topic, key, headers})` for per-event routing control.
/// - `ev.route(opts)`: set routing on an existing event (method on each input event)
/// - `route(ev, opts)`: global function for cloned/injected events that lack .route()
///
/// Routing is stored as `ev.__routing` and extracted by Rust after processBatch returns.
/// The `__df_setup` function is called by Rust before each processBatch invocation.
const JS_PREAMBLE: &str = r#"
function route(ev, opts) { ev.__routing = opts; }
// Declare explicit lineage for a newly-created (derived) event. `parent` is an
// input event (or its id string); `output` is the new event object. The Rust
// bridge reads `__df_parent`, mints a stable synthetic id, and strips it.
function derive(parent, output) {
    output.__df_parent =
        (parent && typeof parent === 'object') ? parent.__df_id : parent;
    return output;
}
// The batch grouped by source transaction, in source order:
// [{id, split, events}]. A batch holds whole transactions when
// batch.respect_source_tx is on (the default), except a transaction above
// the transaction cap with oversized_tx: split: its groups have split true
// and hold only a piece of it. An event outside a transaction (a snapshot
// row) is a group of its own with id null.
function transactions(events) {
    const out = [];
    for (const ev of events) {
        const id = ev.transaction ? ev.transaction.id : null;
        const split = !!(ev.transaction && ev.transaction.split);
        const last = out[out.length - 1];
        if (id !== null && last && last.id === id) last.events.push(ev);
        else out.push({ id, split, events: [ev] });
    }
    return out;
}
function __df_setup(events, existingRouting) {
    for (let i = 0; i < events.length; i++) {
        const ev = events[i];
        if (existingRouting[i]) ev.__routing = existingRouting[i];
        ev.route = (opts) => { ev.__routing = opts; };
    }
}
"#;

/// A batch, each event with its schema context, and where to reply.
type JsJob = (Vec<(Event, SchemaCtx)>, oneshot::Sender<Result<Vec<Event>>>);

pub struct JsProcessor {
    id: String,
    tx: mpsc::Sender<JsJob>,
    worker_handle: Option<std::thread::JoinHandle<()>>,
    /// Stable identity digest over the exact source bytes + canonical limits.
    digest: String,
}

impl JsProcessor {
    /// Create a new JS processor.
    ///
    /// `inline` is full JS source that must define a global function:
    /// ```javascript
    /// function processBatch(events) {
    ///     // Process events and return array, single event, or null (use mutated input)
    ///     return events;
    /// }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns error if:
    /// - JS syntax is invalid
    /// - `processBatch` function is not defined
    /// - Thread spawn fails
    pub fn new(
        id: String,
        inline: String,
        limits: Option<deltaforge_config::Limits>,
    ) -> Result<Self> {
        // Identity digest over the EXACT source bytes + canonical limits.
        let digest = crate::digest::js_digest(&inline, &limits);

        // Channel to send jobs to JS thread
        let (tx, mut rx) = mpsc::channel::<JsJob>(1024);

        // Clone things needed in the thread
        let id_clone = id.clone();
        let script = inline.clone();
        let digest_clone = digest.clone();

        let worker_handle = thread::Builder::new()
            .name(format!("df-js-{}", id_clone))
            .spawn(move || {
                if let Err(e) =
                    js_worker_thread(id_clone, script, digest_clone, &mut rx)
                {
                    error!(error=?e, "js worker thread crashed");
                }
            })
            .context("spawn js processor thread")?;

        // Give thread time to initialize and validate script
        std::thread::sleep(std::time::Duration::from_millis(10));

        Ok(Self {
            id,
            tx,
            worker_handle: Some(worker_handle),
            digest,
        })
    }

    pub fn is_alive(&self) -> bool {
        self.worker_handle
            .as_ref()
            .map(|h| !h.is_finished())
            .unwrap_or(false)
    }
}

fn js_worker_thread(
    id: String,
    script: String,
    digest: String,
    rx: &mut mpsc::Receiver<JsJob>,
) -> Result<()> {
    let ext = df_ext::init();
    let mut rt = JsRuntime::new(RuntimeOptions {
        extensions: vec![ext],
        ..Default::default()
    });

    // Execute routing preamble, then user script
    rt.execute_script("df_preamble.js", JS_PREAMBLE.to_string())
        .context("failed to execute JS preamble")?;

    // Execute user provided script once
    rt.execute_script("df_processor.js", script.clone())
        .context("failed to execute JS processor script")?;

    // Sanity-check presence of processBatch
    {
        let scope = &mut rt.handle_scope();
        let ctx = scope.get_current_context();
        let global = ctx.global(scope);
        let key = v8::String::new(scope, "processBatch")
            .ok_or_else(|| anyhow!("failed to allocate v8 string"))?;
        let val = global
            .get(scope, key.into())
            .ok_or_else(|| anyhow!("global 'processBatch' not found"))?;
        if !val.is_function() {
            bail!("global 'processBatch' is not a function");
        }
    }

    info!(processor_id=%id, "JS processor runtime initialized");

    // Main loop: handle jobs
    while let Some((events, reply_tx)) = rx.blocking_recv() {
        let start = std::time::Instant::now();
        let input_len = events.len();
        let res = process_batch_in_runtime(&mut rt, &id, &digest, events);
        if let Err(ref e) = res {
            error!(processor_id=%id, error=%e, "JS batch processing failed");
        }

        match &res {
            Ok(out) => {
                debug!(
                    processor_id=%id,
                    events_count=input_len,
                    out_count=out.len(),
                    elapsed_us=start.elapsed().as_micros(),
                    "JS batch processed"
                );
            }
            Err(e) => {
                error!(
                    processor_id=%id,
                    error=%e,
                    elapsed_us=start.elapsed().as_micros(),
                    "JS processing failure"
                );
            }
        }

        let _ = reply_tx.send(res);
    }

    info!(processor_id=%id, "JS processor worker exiting");
    Ok(())
}

/// Runs one batch inside the JsRuntime (single-threaded).
///
/// Flow:
/// 1. Render each event for the script (see [`crate::js_boundary`])
/// 2. Collect existing routing (it is not part of the rendering)
/// 3. Call __df_setup(events, existingRouting) to inject .route() methods
/// 4. Call processBatch(events)
/// 5. Re-type each output's rows against its input and schema context,
///    and reattach its `__routing`
fn process_batch_in_runtime(
    rt: &mut JsRuntime,
    id: &str,
    digest: &str,
    batch: Vec<(Event, SchemaCtx)>,
) -> Result<Vec<Event>> {
    debug!(processor_id=%id, in_len=batch.len(), "JS processing batch");
    let script_boundary::Prepared {
        events,
        typed,
        input_ids,
        routing: existing_routing,
    } = script_boundary::prepare(batch)?;

    let scope = &mut rt.handle_scope();
    let ctx = scope.get_current_context();
    let global = ctx.global(scope);

    // --- Call __df_setup(events, existingRouting) ---
    // Each input as the script sees it, written straight into V8; with its
    // stable id as `__df_id`, so scripts can pass it to derive() and so
    // retained ids are visible.
    let inputs: Vec<JsInput<'_>> = events
        .iter()
        .zip(&typed)
        .map(|(event, authority)| JsInput { event, authority })
        .collect();
    let arg = serde_v8::to_v8(scope, &inputs)
        .context("failed to convert events to v8")?;
    drop(inputs);
    let mut authorities: std::collections::HashMap<EventId, Authority> =
        std::collections::HashMap::with_capacity(typed.len());
    for (ev, authority) in events.iter().zip(typed) {
        if let Some(pid) = ev.event_id {
            authorities.insert(pid, authority);
        }
    }

    let routing_arg = serde_v8::to_v8(scope, Value::Array(existing_routing))
        .context("failed to convert routing to v8")?;

    {
        let setup_name = v8::String::new(scope, "__df_setup")
            .ok_or_else(|| anyhow!("failed to allocate v8 string"))?;
        let setup_val = global
            .get(scope, setup_name.into())
            .ok_or_else(|| anyhow!("__df_setup not found"))?;
        let setup_func = v8::Local::<v8::Function>::try_from(setup_val)
            .ok()
            .ok_or_else(|| anyhow!("__df_setup is not a function"))?;

        let mut try_catch = v8::TryCatch::new(scope);
        let setup_res =
            setup_func.call(&mut try_catch, global.into(), &[arg, routing_arg]);
        if setup_res.is_none() {
            let exc = try_catch.exception().unwrap();
            let msg = v8::Exception::create_message(&mut try_catch, exc)
                .get(&mut try_catch)
                .to_rust_string_lossy(&mut try_catch);
            bail!("__df_setup failed: {msg}");
        }
    }

    // --- Call processBatch(events) ---
    // `arg` is the same v8 value, now mutated by __df_setup (has .route() methods)
    let name = v8::String::new(scope, "processBatch")
        .ok_or_else(|| anyhow!("failed to allocate v8 string"))?;
    let val = global
        .get(scope, name.into())
        .ok_or_else(|| anyhow!("global 'processBatch' not found"))?;
    let func = v8::Local::<v8::Function>::try_from(val)
        .ok()
        .ok_or_else(|| anyhow!("'processBatch' is not a function"))?;

    let mut try_catch = v8::TryCatch::new(scope);
    let call_res = func.call(&mut try_catch, global.into(), &[arg]);

    if call_res.is_none() {
        let exc = try_catch.exception().unwrap();
        let msg = v8::Exception::create_message(&mut try_catch, exc)
            .get(&mut try_catch)
            .to_rust_string_lossy(&mut try_catch);
        error!(processor_id=%id, msg=%msg, "JS exception");
        bail!("JS processor threw: {msg}");
    }

    let result = call_res.unwrap();

    // undefined / null -> use mutated input array
    if result.is_null_or_undefined() {
        let mutated_val: Value = serde_v8::from_v8(&mut try_catch, arg)
            .context("failed to read mutated JS events arg")?;
        return finalize_output(mutated_val, &input_ids, &authorities, digest);
    }

    // Interpret return value
    let ret_json: Value = serde_v8::from_v8(&mut try_catch, result)
        .context("failed to convert JS return value to JSON")?;

    match ret_json {
        Value::Array(_) => {
            finalize_output(ret_json, &input_ids, &authorities, digest)
        }
        Value::Object(_) => finalize_output(
            Value::Array(vec![ret_json]),
            &input_ids,
            &authorities,
            digest,
        ),
        other => {
            bail!(
                "JS processor returned unsupported type: {} (expected array, object, or null)",
                value_type_name(&other)
            );
        }
    }
}

#[async_trait]
impl Processor for JsProcessor {
    fn id(&self) -> &str {
        &self.id
    }

    fn identity_digest(&self) -> &str {
        &self.digest
    }

    async fn process(
        &self,
        events: Vec<Event>,
        ctx: &BatchContext,
    ) -> Result<Vec<Event>> {
        if !self.is_alive() {
            bail!("JS processor worker has crashed");
        }

        let batch = script_boundary::resolve_schemas(events, ctx);

        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send((batch, reply_tx))
            .await
            .context("send batch to JS worker failed")?;

        tokio::time::timeout(std::time::Duration::from_secs(5), reply_rx)
            .await
            .context("JS processor timed out after 5s")?
            .context("JS worker dropped reply channel")?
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

    /// This crate's JavaScript engine makes `serde_json` keep insertion
    /// order; a document still has one key order (sorted), so it renders the
    /// same live and after the durable round trip.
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
