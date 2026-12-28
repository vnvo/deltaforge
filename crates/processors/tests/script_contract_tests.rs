//! One contract, two engines: each case runs the same batch through a
//! JavaScript script and the WASM guest with the same behavior, and
//! compares the outputs (rows, routing, retained ids). Derived ids depend on
//! the processor digest, so they differ between the engines by design: each
//! must be present and must not be an input id.

use deltaforge_config::WasmLimits;
use deltaforge_core::canonical::schema::{
    ColumnType, ColumnTypes, ResolvedSchemas, SchemaRef,
};
use deltaforge_core::canonical::{DbValue, IntWidth, fixture};
use deltaforge_core::{
    BatchContext, CanonicalValue, Event, EventId, EventRouting, NativeOpts, Op,
    Processor, SourceInfo, SourcePosition, TypeMapping,
};
use processors::{JsProcessor, WasmProcessor};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

const USERS_V1: &str = "users-v1";

fn schema(email: ColumnType) -> Arc<ColumnTypes> {
    let int = |width| ColumnType::Int {
        width,
        unsigned: false,
    };
    Arc::new(ColumnTypes::new(
        USERS_V1.into(),
        Some(1),
        vec![
            ("id".into(), int(IntWidth::W32)),
            ("email".into(), email),
            ("big".into(), int(IntWidth::W64)),
        ],
    ))
}

static NEXT: AtomicU64 = AtomicU64::new(1);

fn event(op: Op, id: i64, routed: bool, int_email: bool) -> Event {
    let email = if int_email {
        json!(id * 100)
    } else {
        json!(format!("{id}@x"))
    };
    let row = || {
        let mut r = fixture::row(json!({"id": id, "email": email}));
        r.set(
            "big",
            CanonicalValue::Db(
                DbValue::int(i64::MAX - id, IntWidth::W64).unwrap(),
            ),
        );
        r
    };
    let (before, after) = match op {
        Op::Delete => (Some(row()), None),
        Op::Update => (Some(row()), Some(row())),
        _ => (None, Some(row())),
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
    if routed {
        ev.routing = Some(EventRouting {
            topic: Some("orig".into()),
            ..Default::default()
        });
    }
    ev
}

fn batch(int_email: bool) -> Vec<Event> {
    vec![
        event(Op::Create, 1, true, int_email),
        event(Op::Update, 2, false, int_email),
        event(Op::Delete, 3, true, int_email),
    ]
}

fn fixture_path(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(name)
}

fn wasm(name: &str) -> WasmProcessor {
    let path = fixture_path(name);
    let hash = hex::encode(Sha256::digest(std::fs::read(&path).unwrap()));
    WasmProcessor::new(
        "w".into(),
        "pipe".into(),
        &path,
        &hash,
        WasmLimits::default(),
    )
    .unwrap()
}

fn js(script: &str) -> JsProcessor {
    JsProcessor::new("j".into(), script.into(), None).unwrap()
}

async fn run(
    p: &dyn Processor,
    events: Vec<Event>,
    email: ColumnType,
) -> anyhow::Result<Vec<Event>> {
    let versions: Vec<_> = events
        .iter()
        .filter_map(SchemaRef::of)
        .map(|r| (r, schema(email.clone())))
        .collect();
    let ctx = BatchContext::from_batch(&events)
        .with_schemas(Arc::new(ResolvedSchemas::from_versions(versions)));
    p.process(events, &ctx).await
}

/// Runs `script` and `guest` on one batch; both succeed with the same
/// outputs, or both fail.
async fn same(
    script: &str,
    guest: &str,
    email: ColumnType,
) -> Option<Vec<Event>> {
    let input = batch(matches!(email, ColumnType::Int { .. }));
    let inputs: HashSet<EventId> =
        input.iter().filter_map(|e| e.event_id).collect();
    let j = run(&js(script), input.clone(), email.clone()).await;
    let w = run(&wasm(guest), input, email).await;
    let (j, w) = match (j, w) {
        (Err(_), Err(_)) => return None,
        (j, w) => (
            j.unwrap_or_else(|e| panic!("{guest}: JS failed: {e:#}")),
            w.unwrap_or_else(|e| panic!("{guest}: WASM failed: {e:#}")),
        ),
    };
    assert_eq!(j.len(), w.len(), "{guest}: output count");
    // The rendering without the id (ids are compared below).
    let rendering = |e: &Event| {
        let mut v = e.native_value(NativeOpts::default()).unwrap();
        v.as_object_mut().unwrap().remove("event_id");
        v
    };
    for (a, b) in j.iter().zip(&w) {
        assert_eq!(rendering(a), rendering(b), "{guest}: rendering");
        assert_eq!(
            serde_json::to_value(&a.routing).unwrap(),
            serde_json::to_value(&b.routing).unwrap(),
            "{guest}: routing"
        );
        match a.event_id {
            Some(id) if inputs.contains(&id) => {
                assert_eq!(a.event_id, b.event_id, "{guest}: retained id")
            }
            _ => {
                for id in [a.event_id, b.event_id] {
                    let id =
                        id.unwrap_or_else(|| panic!("{guest}: no derived id"));
                    assert!(
                        !inputs.contains(&id),
                        "{guest}: derived id is an input id"
                    );
                }
            }
        }
    }
    Some(w)
}

fn text() -> ColumnType {
    ColumnType::Text
}

fn after(e: &Event) -> Value {
    e.native_value(NativeOpts::default()).unwrap()["after"].clone()
}

#[tokio::test]
async fn passthrough() {
    let out = same(
        "function processBatch(events) { return events; }",
        "passthrough.wasm",
        text(),
    )
    .await
    .expect("both succeed");
    assert_eq!(out.len(), 3);
}

#[tokio::test]
async fn mask() {
    let out = same(
        r#"function processBatch(events) {
            for (const e of events) { if (e.after) e.after.email = "***"; }
            return events;
        }"#,
        "mask.wasm",
        text(),
    )
    .await
    .expect("both succeed");
    assert_eq!(after(&out[0])["email"], json!("***"));
}

#[tokio::test]
async fn filter() {
    let out = same(
        r#"function processBatch(events) { return events.filter(e => e.op !== "d"); }"#,
        "filter.wasm",
        text(),
    )
    .await
    .expect("both succeed");
    assert_eq!(out.len(), 2);
}

#[tokio::test]
async fn derive_with_routing() {
    let out = same(
        r#"function processBatch(events) {
            const out = [];
            for (const e of events) {
                out.push(e);
                const c = JSON.parse(JSON.stringify(e));
                delete c.__df_id;
                c.__df_parent = e.__df_id;
                c.__routing = { topic: "audit" };
                out.push(c);
            }
            return out;
        }"#,
        "derive.wasm",
        text(),
    )
    .await
    .expect("both succeed");
    assert_eq!(out.len(), 6);
    // The input routing stays on the retained events.
    assert_eq!(
        out[0].routing.as_ref().unwrap().topic.as_deref(),
        Some("orig")
    );
    assert_eq!(
        out[1].routing.as_ref().unwrap().topic.as_deref(),
        Some("audit")
    );
}

#[tokio::test]
async fn wide_integers_round_trip() {
    let out = same(
        "function processBatch(events) { return events; }",
        "passthrough.wasm",
        text(),
    )
    .await
    .expect("both succeed");
    assert_eq!(after(&out[0])["big"], json!((i64::MAX - 1).to_string()));
}

#[tokio::test]
async fn unparseable_value_fails() {
    // `email` is an integer column here: "***" does not parse as one.
    let int = ColumnType::Int {
        width: IntWidth::W32,
        unsigned: false,
    };
    assert!(
        same(
            r#"function processBatch(events) {
                for (const e of events) { if (e.after) e.after.email = "***"; }
                return events;
            }"#,
            "mask.wasm",
            int,
        )
        .await
        .is_none()
    );
}

#[tokio::test]
async fn duplicate_retained_id_fails() {
    assert!(
        same(
            "function processBatch(events) { return [events[0], events[0]]; }",
            "dup.wasm",
            text(),
        )
        .await
        .is_none()
    );
}
