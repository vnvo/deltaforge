//! A `wasm` processor that replaces `after.email` with "***".

wit_bindgen::generate!({
    path: "../../../crates/processors/wit",
    world: "deltaforge:processor/processor@0.1.0",
});

use deltaforge::processor::host::{Level, log};
use exports::deltaforge::processor::process::Guest;
use serde_json::{Value, json};

struct Mask;

impl Guest for Mask {
    fn process_batch(batch: String) -> Result<String, String> {
        let capacity = batch.len();
        let mut events: Vec<Value> =
            serde_json::from_str(&batch).map_err(|e| e.to_string())?;
        // Free the input before the output is written: the guest then needs
        // about 3 times the input, below the 4 times a chunk allows.
        drop(batch);
        let mut masked = 0;
        for event in &mut events {
            if let Some(after) = event.get_mut("after").and_then(Value::as_object_mut) {
                if after.contains_key("email") {
                    after.insert("email".into(), json!("***"));
                    masked += 1;
                }
            }
        }
        log(Level::Debug, &format!("masked {masked} events"));
        let mut out = Vec::with_capacity(capacity + 64);
        serde_json::to_writer(&mut out, &events).map_err(|e| e.to_string())?;
        String::from_utf8(out).map_err(|e| e.to_string())
    }
}

export!(Mask);
