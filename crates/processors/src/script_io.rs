//! Not a public API. The JSON boundary of the script processors, for the
//! benchmarks and the QuickJS viability check: they render a batch and
//! check an output with the same code as the `wasm` processor, and change
//! only the engine.

use anyhow::{Context, Result};
use deltaforge_core::{BatchContext, Event};
use serde_json::Value;

use crate::script_boundary::{self, Prepared};

/// A batch rendered as the JSON array a script processor gets.
pub struct ScriptBatch {
    prepared: Prepared,
    /// The input JSON array (`__df_id` and `__routing` included).
    pub input: String,
}

/// Renders `events` as the `wasm` processor does (one chunk).
pub fn render(events: Vec<Event>, ctx: &BatchContext) -> Result<ScriptBatch> {
    let prepared = script_boundary::prepare(script_boundary::resolve_schemas(
        events, ctx,
    ))?;
    let input =
        script_boundary::input_json(&prepared, 0..prepared.events.len())?;
    Ok(ScriptBatch { prepared, input })
}

impl ScriptBatch {
    /// The events of a script's `output` JSON array, checked and re-typed
    /// against this batch as the `wasm` processor does.
    pub fn finish(self, output: &str, digest: &str) -> Result<Vec<Event>> {
        let value: Value =
            serde_json::from_str(output).context("the output is not JSON")?;
        let authorities = script_boundary::authorities(&self.prepared);
        script_boundary::finalize_output(
            value,
            &self.prepared.input_ids,
            &authorities,
            digest,
        )
    }
}
