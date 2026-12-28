//! The JSON boundary shared by the script processors (JavaScript and
//! WASM): each input event with its schema context and its rendering for
//! the script, and each output re-typed against the input it retains or
//! derives from, with its lineage and routing.

use std::collections::HashSet;
use std::ops::Range;
use std::sync::Arc;

use anyhow::{Context, Result, anyhow, bail};
use deltaforge_core::canonical::schema::SchemaRef;
use deltaforge_core::{
    BatchContext, Event, EventId, EventRouting, Op, SourceInfo, Transaction,
};
use serde::Deserialize;
use serde_json::Value;

use crate::js_boundary::{Authority, JsInput, SchemaCtx, from_js_row, to_js};

/// Reserved field carrying an input event's stable id (injected by the
/// bridge, stripped before the output becomes a Rust `Event`).
pub(crate) const DF_ID: &str = "__df_id";
/// Reserved field naming the parent's id of a derived output.
pub(crate) const DF_PARENT: &str = "__df_parent";
/// Reserved field carrying an event's routing.
pub(crate) const DF_ROUTING: &str = "__routing";

/// Each event of a batch with its schema context: the batch's schema
/// versions were resolved and validated before any processor ran; each
/// event's types are looked up once per distinct version and shared.
pub(crate) fn resolve_schemas(
    events: Vec<Event>,
    ctx: &BatchContext,
) -> Vec<(Event, SchemaCtx)> {
    // The batch's schema versions were resolved and validated before
    // any processor ran; each event's types are looked up once per
    // distinct version and shared.
    let mut resolved: std::collections::HashMap<SchemaRef, SchemaCtx> =
        std::collections::HashMap::new();
    let mut batch = Vec::with_capacity(events.len());
    // Consecutive events usually name one version: the last reference is
    // compared in place instead of being built and looked up again.
    let mut last: Option<(SchemaRef, SchemaCtx)> = None;
    for ev in events {
        let schema = match &last {
            Some((r, s)) if r.is_of(&ev) => s.clone(),
            _ => match SchemaRef::of(&ev) {
                None => SchemaCtx::NoReference,
                Some(r) => {
                    let s = match resolved.get(&r) {
                        Some(s) => s.clone(),
                        None => {
                            let s = match ctx.schemas.as_ref().map(|s| s.get(&r)) {
                                None => SchemaCtx::Missing(
                                    "the pipeline provides no schema context".into(),
                                ),
                                Some(None) => SchemaCtx::Missing(
                                    "the batch did not resolve the event's schema version".into(),
                                ),
                                Some(Some(types)) => SchemaCtx::Resolved(Arc::clone(types)),
                            };
                            resolved.insert(r.clone(), s.clone());
                            s
                        }
                    };
                    last = Some((r, s.clone()));
                    s
                }
            },
        };
        batch.push((ev, schema));
    }
    batch
}

/// A batch ready for a script: the events, each one's typed rows and
/// rendering, the input ids (the only valid parents and retained ids), and
/// each event's routing as JSON (null when none).
pub(crate) struct Prepared {
    pub events: Vec<Event>,
    pub typed: Vec<Authority>,
    pub input_ids: HashSet<EventId>,
    pub routing: Vec<Value>,
}

pub(crate) fn prepare(batch: Vec<(Event, SchemaCtx)>) -> Result<Prepared> {
    let (events, schemas): (Vec<Event>, Vec<SchemaCtx>) =
        batch.into_iter().unzip();
    // Routing is not part of the rendering.
    let routing: Vec<Value> = events
        .iter()
        .map(|e| {
            e.routing
                .as_ref()
                .and_then(|r| serde_json::to_value(r).ok())
                .unwrap_or(Value::Null)
        })
        .collect();
    let input_ids: HashSet<EventId> =
        events.iter().filter_map(|e| e.event_id).collect();
    let typed: Vec<Authority> = events
        .iter()
        .zip(schemas)
        .map(|(ev, schema)| to_js(ev, schema))
        .collect::<Result<_>>()?;
    Ok(Prepared {
        events,
        typed,
        input_ids,
        routing,
    })
}

/// Each input's typed rows by its id: the authority an output that retains
/// or derives from that input is re-typed against.
pub(crate) fn authorities(
    p: &Prepared,
) -> std::collections::HashMap<EventId, Authority> {
    p.events
        .iter()
        .zip(&p.typed)
        .filter_map(|(ev, authority)| {
            ev.event_id.map(|id| (id, authority.clone()))
        })
        .collect()
}

/// Append input `i` of `p` to `out` as the script sees it: its rendering
/// with `__df_id`, and `__routing` when the event has routing.
fn render_input(p: &Prepared, i: usize, out: &mut Vec<u8>) -> Result<()> {
    let input = JsInput {
        event: &p.events[i],
        authority: &p.typed[i],
    };
    serde_json::to_writer(&mut *out, &input)
        .context("render an event for the script")?;
    let routing = &p.routing[i];
    if !routing.is_null() {
        // The rendering is a non-empty object: its closing brace becomes
        // the routing member's.
        debug_assert_eq!(out.last(), Some(&b'}'));
        out.pop();
        out.extend_from_slice(b",\"");
        out.extend_from_slice(DF_ROUTING.as_bytes());
        out.extend_from_slice(b"\":");
        serde_json::to_writer(&mut *out, routing)
            .context("render an event's routing for the script")?;
        out.push(b'}');
    }
    Ok(())
}

/// The events `range` of `p` as one JSON array, as a guest receives them.
pub(crate) fn input_json(p: &Prepared, range: Range<usize>) -> Result<String> {
    let mut out = Vec::with_capacity(256 * range.len());
    out.push(b'[');
    for (n, i) in range.enumerate() {
        if n > 0 {
            out.push(b',');
        }
        render_input(p, i, &mut out)?;
    }
    out.push(b']');
    String::from_utf8(out).context("the script input is not UTF-8")
}

/// The byte length of each input's rendering in [`input_json`].
pub(crate) fn input_sizes(p: &Prepared) -> Result<Vec<usize>> {
    let mut buf = Vec::new();
    (0..p.events.len())
        .map(|i| {
            buf.clear();
            render_input(p, i, &mut buf).map(|()| buf.len())
        })
        .collect()
}

/// Resolve explicit lineage on each output, deserialize, and stamp the
/// provisional stable id. Fails closed on missing / cross-batch / duplicate
/// parentage.
pub(crate) fn finalize_output(
    mut val: Value,
    input_ids: &std::collections::HashSet<EventId>,
    authorities: &std::collections::HashMap<EventId, Authority>,
    digest: &str,
) -> Result<Vec<Event>> {
    let lineage = resolve_output_lineage(&mut val, input_ids, digest)?;
    let routings = extract_routing(&mut val);
    let Value::Array(outputs) = val else {
        bail!("script processor output must be an array of events");
    };
    let mut events = Vec::with_capacity(outputs.len());
    for (i, out) in outputs.into_iter().enumerate() {
        let (id, authority) = lineage.get(i).copied().unwrap_or((None, None));
        let mut event =
            event_from_js(out, authority.and_then(|a| authorities.get(&a)))?;
        event.event_id = id;
        if let Some(Some(routing)) = routings.get(i) {
            event.routing = Some(routing.clone());
        }
        events.push(event);
    }
    Ok(events)
}

/// The metadata of an event a script returned (its rows are re-typed
/// separately).
#[derive(Deserialize)]
struct JsEventMeta {
    source: SourceInfo,
    op: Op,
    ts_ms: i64,
    #[serde(default)]
    transaction: Option<Transaction>,
    #[serde(default)]
    tenant_id: Option<String>,
    #[serde(default)]
    schema_version: Option<String>,
    #[serde(default)]
    schema_sequence: Option<u64>,
    #[serde(default)]
    ddl: Option<Value>,
    #[serde(default)]
    trace_id: Option<String>,
    #[serde(default)]
    tags: Option<Vec<String>>,
    #[serde(default)]
    synthetic: Option<String>,
    #[serde(default)]
    tx_end: bool,
}

/// An event from a script's output object, its rows re-typed against
/// `authority` (the input it retains or derives from).
pub(crate) fn event_from_js(
    out: Value,
    authority: Option<&Authority>,
) -> Result<Event> {
    let Value::Object(mut obj) = out else {
        bail!("script processor output must be objects");
    };
    normalize_event_fields(&mut obj);
    let row =
        |v: Option<Value>| -> Result<Option<serde_json::Map<String, Value>>> {
            match v {
                None | Some(Value::Null) => Ok(None),
                Some(Value::Object(m)) => Ok(Some(m)),
                Some(_) => bail!("a row image must be an object or null"),
            }
        };
    let before = row(obj.remove("before"))?;
    let after = row(obj.remove("after"))?;
    obj.remove("unchanged_columns");
    obj.remove("event_id");
    // The mapping version is the input's: a script cannot change how values
    // are typed.
    if let Some(Value::Object(src)) = obj.get_mut("source") {
        src.remove("type_mapping");
    }
    let meta: JsEventMeta = serde_json::from_value(Value::Object(obj))
        .context("failed to decode event metadata from JS")?;
    let mapping = authority
        .map(|a| a.mapping)
        .unwrap_or(deltaforge_core::TypeMapping::V2);
    // An output without an input (an id-less legacy batch) names no schema.
    let no_schema = SchemaCtx::NoReference;
    let schema = authority.map_or(&no_schema, |a| &a.schema);
    let before = before
        .map(|m| {
            from_js_row(
                "before",
                authority.and_then(|a| a.before.as_ref()),
                schema,
                m,
                mapping,
            )
        })
        .transpose()?;
    let after = after
        .map(|m| {
            from_js_row(
                "after",
                authority.and_then(|a| a.after.as_ref()),
                schema,
                m,
                mapping,
            )
        })
        .transpose()?;
    Ok(Event {
        before,
        after,
        source: meta.source,
        op: meta.op,
        ts_ms: meta.ts_ms,
        transaction: meta.transaction,
        type_mapping: mapping,
        event_id: None,
        tenant_id: meta.tenant_id,
        schema_version: meta.schema_version,
        schema_sequence: meta.schema_sequence,
        ddl: meta.ddl,
        trace_id: meta.trace_id,
        tags: meta.tags,
        synthetic: meta.synthetic,
        routing: None,
        tx_end: meta.tx_end,
        boundary: None,
        size_bytes: 0,
        received_at_ms: 0,
    })
}

/// For each output object: strip the reserved lineage fields and compute its
/// provisional [`EventId`]. A `__df_parent` marks a derived (synthetic) output;
/// otherwise the output must retain an input's `__df_id` (a 1:1 transform).
/// Missing lineage, an unknown/cross-batch parent, or a parent id retained by
/// more than one output are all errors - never guessed.
#[allow(clippy::type_complexity)]
pub(crate) fn resolve_output_lineage(
    val: &mut Value,
    input_ids: &std::collections::HashSet<EventId>,
    digest: &str,
) -> Result<Vec<(Option<EventId>, Option<EventId>)>> {
    let arr = match val {
        Value::Array(a) => a,
        _ => return Ok(vec![]),
    };
    // The lineage contract binds only when the input batch actually carries
    // stable ids. Real source events always do (post cutover, unconditionally);
    // an entirely id-less batch predates identity and is passed through as-is.
    if input_ids.is_empty() {
        for out in arr.iter_mut() {
            if let Value::Object(obj) = out {
                obj.remove(DF_PARENT);
                obj.remove(DF_ID);
            }
        }
        return Ok(vec![(None, None); arr.len()]);
    }
    let mut ids = Vec::with_capacity(arr.len());
    let mut retained: std::collections::HashSet<EventId> =
        std::collections::HashSet::new();
    let mut ordinals: std::collections::HashMap<EventId, u32> =
        std::collections::HashMap::new();

    for out in arr.iter_mut() {
        let obj = match out {
            Value::Object(o) => o,
            _ => bail!("script processor output must be objects"),
        };
        let parent = obj.remove(DF_PARENT);
        let retained_id = obj.remove(DF_ID);

        let id = match parent {
            // Derived output: mint a synthetic id from the declared parent.
            Some(p) => {
                let ps = p.as_str().ok_or_else(|| {
                    anyhow!("derive() parent id must be a string")
                })?;
                let parent_id: EventId = ps.parse().map_err(|e| {
                    anyhow!("invalid derive() parent id {ps:?}: {e}")
                })?;
                if !input_ids.contains(&parent_id) {
                    bail!(
                        "derive() parent {ps} is not an input event of this batch"
                    );
                }
                let ord = ordinals.entry(parent_id).or_insert(0);
                let id = EventId::synthetic(&parent_id, digest, *ord);
                *ord += 1;
                (id, parent_id)
            }
            // 1:1 transform: the output must retain exactly one input id.
            None => {
                let rs = retained_id
                    .as_ref()
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| {
                        anyhow!(
                            "script processor produced a new event without lineage; \
                             use derive(parent, output) to create derived events"
                        )
                    })?;
                let rid: EventId = rs.parse().map_err(|e| {
                    anyhow!("invalid retained event id {rs:?}: {e}")
                })?;
                if !input_ids.contains(&rid) {
                    bail!(
                        "retained event id {rs} is not an input event of this batch"
                    );
                }
                if !retained.insert(rid) {
                    bail!(
                        "event id {rs} is retained by more than one output; \
                         fan-out must derive() its additional outputs"
                    );
                }
                (rid, rid)
            }
        };
        ids.push((Some(id.0), Some(id.1)));
    }
    Ok(ids)
}

/// Extract and remove `__routing` from each event JSON object.
///
/// Also removes the `route` function property (non-serializable, but serde_v8
/// may produce a null or object for it).
pub(crate) fn extract_routing(val: &mut Value) -> Vec<Option<EventRouting>> {
    let mut routings = Vec::new();

    if let Value::Array(arr) = val {
        for event_json in arr.iter_mut() {
            if let Value::Object(obj) = event_json {
                // Remove __routing and the .route function stub
                let routing = obj.remove(DF_ROUTING).and_then(|v| {
                    serde_json::from_value::<EventRouting>(v).ok()
                });
                obj.remove("route");
                routings.push(routing);
            } else {
                routings.push(None);
            }
        }
    }

    routings
}

/// Normalize numeric fields in Event struct (not payloads).
///
/// Converts whole-number floats back to integers for known Event fields.
/// Leaves `before` and `after` payloads untouched.
pub(crate) fn normalize_event_fields(obj: &mut serde_json::Map<String, Value>) {
    // Top-level Event fields that should be i64
    for key in ["ts_ms", "size_bytes"] {
        if let Some(val) = obj.get_mut(key) {
            normalize_to_i64(val);
        }
    }

    // Nested source.ts_ms
    if let Some(Value::Object(source)) = obj.get_mut("source") {
        if let Some(val) = source.get_mut("ts_ms") {
            normalize_to_i64(val);
        }
        // source.position fields if any are numeric
        if let Some(Value::Object(pos)) = source.get_mut("position") {
            for val in pos.values_mut() {
                normalize_to_i64(val);
            }
        }
    }

    // transaction.total_order, transaction.data_collection_order
    if let Some(Value::Object(tx)) = obj.get_mut("transaction") {
        for key in ["total_order", "data_collection_order"] {
            if let Some(val) = tx.get_mut(key) {
                normalize_to_i64(val);
            }
        }
    }

    // Note: `before` and `after` are intentionally NOT normalized
    // to preserve user data schema
}

/// Convert a whole-number float to i64.
pub(crate) fn normalize_to_i64(val: &mut Value) {
    if let Value::Number(n) = val {
        if let Some(f) = n.as_f64() {
            if f.fract() == 0.0 && f.abs() <= 9_007_199_254_740_991.0 {
                *val = Value::Number(serde_json::Number::from(f as i64));
            }
        }
    }
}

pub(crate) fn value_type_name(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use deltaforge_core::TypeMapping;
    use deltaforge_core::canonical::{
        CanonicalValue, DbValue, IntWidth, fixture,
    };
    use deltaforge_core::{EventRouting as Routing, SourcePosition};
    use serde_json::json;

    /// Two events: one with a wide integer and an unchanged TOAST column,
    /// one with routing.
    fn batch() -> Vec<(Event, SchemaCtx)> {
        let source = SourceInfo {
            version: "v".into(),
            connector: "postgresql".into(),
            name: "src".into(),
            ts_ms: 5,
            db: "db".into(),
            schema: Some("public".into()),
            table: "t".into(),
            snapshot: None,
            position: SourcePosition::default(),
        };
        let mut before = fixture::row(json!({"id": 1, "name": "a"}));
        before.set(
            "big",
            CanonicalValue::Db(DbValue::int(i64::MAX, IntWidth::W64).unwrap()),
        );
        let mut after = before.clone();
        after.set("doc", CanonicalValue::Unchanged);
        let wide = Event::new_row(
            EventId::mysql_row_server(1, "f", 9, 0),
            source.clone(),
            Op::Update,
            Some(before),
            Some(after),
            TypeMapping::V2,
            7,
            64,
        );
        let mut routed = Event::new_row(
            EventId::mysql_row_server(1, "f", 9, 1),
            source,
            Op::Create,
            None,
            Some(fixture::row(json!({"id": 2, "name": "b"}))),
            TypeMapping::V2,
            7,
            64,
        );
        routed.routing = Some(Routing {
            topic: Some("custom".into()),
            ..Default::default()
        });
        vec![
            (wide, SchemaCtx::NoReference),
            (routed, SchemaCtx::NoReference),
        ]
    }

    #[test]
    fn input_json_matches_the_script_view() {
        let p = prepare(batch()).unwrap();
        let got: Value =
            serde_json::from_str(&input_json(&p, 0..p.events.len()).unwrap())
                .unwrap();
        let want: Vec<Value> = p
            .events
            .iter()
            .zip(&p.typed)
            .zip(&p.routing)
            .map(|((event, authority), routing)| {
                let mut v =
                    serde_json::to_value(JsInput { event, authority }).unwrap();
                if !routing.is_null() {
                    v.as_object_mut()
                        .unwrap()
                        .insert(DF_ROUTING.into(), routing.clone());
                }
                v
            })
            .collect();
        assert_eq!(got, Value::Array(want));
        assert_eq!(got[0]["after"]["big"], json!(i64::MAX.to_string()));
        assert_eq!(got[0]["unchanged_columns"], json!(["doc"]));
        assert!(got[0].get(DF_ROUTING).is_none());
        assert_eq!(got[1][DF_ROUTING]["topic"], json!("custom"));
        // A range renders only its events.
        let one: Value =
            serde_json::from_str(&input_json(&p, 1..2).unwrap()).unwrap();
        assert_eq!(one, Value::Array(vec![got[1].clone()]));
    }

    #[test]
    fn input_sizes_sum_to_the_rendering() {
        let p = prepare(batch()).unwrap();
        let n = p.events.len();
        let sizes = input_sizes(&p).unwrap();
        assert_eq!(sizes.len(), n);
        assert_eq!(
            sizes.iter().sum::<usize>() + (n - 1) + 2,
            input_json(&p, 0..n).unwrap().len()
        );
    }

    #[test]
    fn normalize_to_i64_converts_only_whole_in_range_numbers() {
        // Whole-number float → i64.
        let mut whole = json!(42.0);
        assert!(whole.is_f64());
        normalize_to_i64(&mut whole);
        assert!(whole.is_i64(), "whole float must become i64");
        assert_eq!(whole.as_i64(), Some(42));

        // Fractional float must be left untouched: it pins the `&&` (a `||`
        // mutation would truncate 1.5 to 1).
        let mut frac = json!(1.5);
        normalize_to_i64(&mut frac);
        assert!(frac.is_f64(), "fractional float must stay f64");
        assert_eq!(frac.as_f64(), Some(1.5));
    }
}
