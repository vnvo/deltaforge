//! Live PostgreSQL sink tests against a PostgreSQL 17 target.
//!
//! Requires Docker; pulls `postgres:17`. Run:
//!   cargo test -p sinks --test postgres_sink_tests -- --ignored

use std::sync::Arc;
use std::time::Duration;

use deltaforge_config::PostgresSinkCfg;
use deltaforge_core::canonical::schema::{ColumnType, ColumnTypes, SchemaRef};
use deltaforge_core::canonical::{
    CanonicalRow, CanonicalValue, IntWidth, fixture,
};
use deltaforge_core::{
    CheckpointComparator, CheckpointMeta, CheckpointOrder, Event, Op, Sink,
    SinkBatchContext, SinkError, SourceInfo, SourcePosition, TypeMapping,
};
use gate_ownership::GateOwned;
use serde_json::json;
use sinks::ResolvedSinkCreds;
use sinks::postgres::{PgTableResolver, PostgresSink, TableAtVersion};
use testcontainers::{
    GenericImage, ImageExt,
    core::{IntoContainerPort, WaitFor},
    runners::AsyncRunner,
};
use tokio_postgres::NoTls;

/// Orders positions as decimal integers.
struct Seq;

impl CheckpointComparator for Seq {
    fn order(&self, proposed: &[u8], reference: &[u8]) -> CheckpointOrder {
        let n =
            |b: &[u8]| std::str::from_utf8(b).unwrap().parse::<u64>().unwrap();
        match n(proposed).cmp(&n(reference)) {
            std::cmp::Ordering::Less => CheckpointOrder::Before,
            std::cmp::Ordering::Equal => CheckpointOrder::Equal,
            std::cmp::Ordering::Greater => CheckpointOrder::After,
        }
    }
}

/// `users`: `id` bigint key, `email` text (unique in some tests), `note`.
fn resolver() -> PgTableResolver {
    Arc::new(|r: SchemaRef| {
        Box::pin(async move {
            Ok(TableAtVersion {
                types: Arc::new(ColumnTypes::new(
                    r.fingerprint.as_str().into(),
                    r.sequence,
                    vec![
                        (
                            "id".into(),
                            ColumnType::Int {
                                width: IntWidth::W64,
                                unsigned: false,
                            },
                        ),
                        ("email".into(), ColumnType::Text),
                        ("note".into(), ColumnType::Text),
                    ],
                )),
                primary_key: vec!["id".into()],
            })
        })
    })
}

fn row(id: i64, email: &str, note: &str) -> CanonicalRow {
    fixture::row(json!({ "id": id, "email": email, "note": note }))
}

fn event(
    op: Op,
    before: Option<CanonicalRow>,
    after: Option<CanonicalRow>,
) -> Event {
    Event {
        before,
        after,
        source: SourceInfo {
            version: "1".into(),
            connector: "postgres".into(),
            name: "t".into(),
            ts_ms: 1,
            db: "app".into(),
            schema: Some("public".into()),
            table: "users".into(),
            snapshot: None,
            position: SourcePosition::default(),
        },
        op,
        ts_ms: 1,
        transaction: None,
        type_mapping: TypeMapping::V2,
        event_id: None,
        tenant_id: None,
        schema_version: Some("v1".into()),
        schema_sequence: Some(1),
        ddl: None,
        trace_id: None,
        tags: None,
        synthetic: None,
        routing: None,
        tx_end: false,
        boundary: None,
        size_bytes: 0,
        received_at_ms: 0,
    }
}

fn ins(id: i64, email: &str) -> Event {
    event(Op::Create, None, Some(row(id, email, "n")))
}

fn upd(id: i64, old: &str, new: &str) -> Event {
    event(Op::Update, Some(row(id, old, "n")), Some(row(id, new, "n")))
}

fn ctx(position: u64) -> SinkBatchContext {
    SinkBatchContext {
        checkpoint: CheckpointMeta::from_slice(
            format!("cp-{position}").as_bytes(),
        ),
        durable_watermark: Some(position.to_string().into_bytes()),
        batch_id: None,
        piece: None,
    }
}

async fn start_pg() -> (testcontainers::ContainerAsync<GenericImage>, String) {
    let container = GenericImage::new("postgres", "17")
        .with_wait_for(WaitFor::message_on_stderr(
            "database system is ready to accept connections",
        ))
        .with_mapped_port(0, 5432.tcp())
        .with_env_var("POSTGRES_PASSWORD", "pg")
        .gate_owned()
        .start()
        .await
        .expect("start postgres");
    let port = container.get_host_port_ipv4(5432).await.unwrap();
    let dsn = format!(
        "host=127.0.0.1 port={port} user=postgres password=pg dbname=postgres sslmode=disable"
    );
    // The image restarts once after init: wait for a stable connection.
    for _ in 0..60 {
        if let Ok((c, conn)) = tokio_postgres::connect(&dsn, NoTls).await {
            tokio::spawn(conn);
            if c.simple_query("SELECT 1").await.is_ok() {
                tokio::time::sleep(Duration::from_millis(500)).await;
                if tokio_postgres::connect(&dsn, NoTls).await.is_ok() {
                    break;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    (container, dsn)
}

fn cfg(dsn: &str, id: &str) -> PostgresSinkCfg {
    PostgresSinkCfg {
        id: id.into(),
        dsn: Some(dsn.into()),
        dsn_secret: None,
        credentials: None,
        table: "mirror.${table}".into(),
        create_tables: true,
        progress_table: "public.deltaforge_progress".into(),
        send_timeout_secs: 30,
        required: None,
    }
}

async fn sink(dsn: &str, id: &str) -> (Arc<PostgresSink>, Option<Vec<u8>>) {
    let (s, record) = PostgresSink::start(
        &cfg(dsn, id),
        "p",
        &ResolvedSinkCreds::default(),
        resolver(),
        Arc::new(Seq),
    )
    .await
    .expect("start sink");
    (s, record.map(|r| r.watermark))
}

async fn client(dsn: &str) -> tokio_postgres::Client {
    let (c, conn) = tokio_postgres::connect(dsn, NoTls).await.unwrap();
    tokio::spawn(conn);
    c
}

async fn rows(dsn: &str) -> Vec<(i64, String, String)> {
    client(dsn)
        .await
        .query("SELECT id, email, note FROM mirror.users ORDER BY id", &[])
        .await
        .unwrap()
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2)))
        .collect()
}

fn owned(rows: &[(i64, &str, &str)]) -> Vec<(i64, String, String)> {
    rows.iter()
        .map(|(i, e, n)| (*i, e.to_string(), n.to_string()))
        .collect()
}

#[tokio::test]
#[ignore]
async fn the_target_follows_inserts_updates_and_deletes() {
    let (_c, dsn) = start_pg().await;
    let (s, committed) = sink(&dsn, "a").await;
    assert_eq!(committed, None);
    s.send_batch_with_context(
        &[ins(1, "a@x"), ins(2, "b@x"), ins(3, "c@x")],
        &ctx(1),
    )
    .await
    .unwrap();
    s.send_batch_with_context(
        &[
            upd(2, "b@x", "b2@x"),
            event(Op::Delete, Some(row(3, "c@x", "n")), None),
        ],
        &ctx(2),
    )
    .await
    .unwrap();
    assert_eq!(
        rows(&dsn).await,
        owned(&[(1, "a@x", "n"), (2, "b2@x", "n")])
    );
    // The table carries the sink's ownership marker.
    let comment: Option<String> = client(&dsn)
        .await
        .query_one(
            "SELECT obj_description('mirror.users'::regclass, 'pg_class')",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(comment.as_deref(), Some("deltaforge:p/a"));
}

/// A restart reads the committed position from the target and skips a
/// batch at or before it: nothing is applied twice.
#[tokio::test]
#[ignore]
async fn a_restart_skips_what_the_target_committed() {
    let (_c, dsn) = start_pg().await;
    let (s, _) = sink(&dsn, "a").await;
    s.send_batch_with_context(&[ins(1, "a@x")], &ctx(5))
        .await
        .unwrap();
    drop(s);
    let (s, committed) = sink(&dsn, "a").await;
    assert_eq!(committed, Some(b"5".to_vec()));
    // The replayed batch (an update that would change the row) is skipped.
    s.send_batch_with_context(&[upd(1, "a@x", "replayed@x")], &ctx(5))
        .await
        .unwrap();
    assert_eq!(rows(&dsn).await, owned(&[(1, "a@x", "n")]));
    s.send_batch_with_context(&[upd(1, "a@x", "next@x")], &ctx(6))
        .await
        .unwrap();
    assert_eq!(rows(&dsn).await, owned(&[(1, "next@x", "n")]));
}

/// A unique email moves from row 1 to row 2 in one batch: applied in
/// source order, the unique index never sees two rows with it.
#[tokio::test]
#[ignore]
async fn a_moved_unique_value_is_applied_in_source_order() {
    let (_c, dsn) = start_pg().await;
    let (s, _) = sink(&dsn, "a").await;
    s.send_batch_with_context(&[ins(1, "shared@x"), ins(2, "b@x")], &ctx(1))
        .await
        .unwrap();
    client(&dsn)
        .await
        .batch_execute(
            "CREATE UNIQUE INDEX users_email ON mirror.users (email)",
        )
        .await
        .unwrap();
    s.send_batch_with_context(
        &[upd(1, "shared@x", "a@x"), upd(2, "b@x", "shared@x")],
        &ctx(2),
    )
    .await
    .unwrap();
    assert_eq!(
        rows(&dsn).await,
        owned(&[(1, "a@x", "n"), (2, "shared@x", "n")])
    );
}

/// An update with an unchanged value keeps the target's value; one whose
/// row is missing fails, and nothing of its batch is written.
#[tokio::test]
#[ignore]
async fn an_unchanged_value_is_kept_and_a_missing_row_fails_closed() {
    let (_c, dsn) = start_pg().await;
    let (s, _) = sink(&dsn, "a").await;
    s.send_batch_with_context(&[ins(1, "a@x")], &ctx(1))
        .await
        .unwrap();
    let mut after = row(1, "a2@x", "n");
    after.set("note", CanonicalValue::Unchanged);
    s.send_batch_with_context(&[event(Op::Update, None, Some(after))], &ctx(2))
        .await
        .unwrap();
    assert_eq!(rows(&dsn).await, owned(&[(1, "a2@x", "n")]));
    let mut missing = row(9, "z@x", "n");
    missing.set("note", CanonicalValue::Unchanged);
    let err = s
        .send_batch_with_context(
            &[ins(2, "b@x"), event(Op::Update, None, Some(missing))],
            &ctx(3),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, SinkError::Fatal { .. }), "{err}");
    assert!(err.to_string().contains("missing"), "{err}");
    assert_eq!(rows(&dsn).await, owned(&[(1, "a2@x", "n")]));
}

#[tokio::test]
#[ignore]
async fn a_key_change_moves_the_row() {
    let (_c, dsn) = start_pg().await;
    let (s, _) = sink(&dsn, "a").await;
    s.send_batch_with_context(&[ins(1, "a@x")], &ctx(1))
        .await
        .unwrap();
    s.send_batch_with_context(
        &[event(
            Op::Update,
            Some(row(1, "a@x", "n")),
            Some(row(7, "a@x", "n")),
        )],
        &ctx(2),
    )
    .await
    .unwrap();
    assert_eq!(rows(&dsn).await, owned(&[(7, "a@x", "n")]));
}

/// A second server claims the progress row: the first one's next batch
/// fails and writes nothing.
#[tokio::test]
#[ignore]
async fn a_takeover_fences_the_old_server() {
    let (_c, dsn) = start_pg().await;
    let (old, _) = sink(&dsn, "a").await;
    old.send_batch_with_context(&[ins(1, "a@x")], &ctx(1))
        .await
        .unwrap();
    let (new, committed) = sink(&dsn, "a").await;
    assert_eq!(committed, Some(b"1".to_vec()));
    let err = old
        .send_batch_with_context(&[ins(2, "b@x")], &ctx(2))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("another server"), "{err}");
    assert_eq!(rows(&dsn).await, owned(&[(1, "a@x", "n")]));
    new.send_batch_with_context(&[ins(2, "b@x")], &ctx(2))
        .await
        .unwrap();
    assert_eq!(rows(&dsn).await, owned(&[(1, "a@x", "n"), (2, "b@x", "n")]));
}

/// A table of another owner, or one that differs from the source version,
/// is refused before any row is written.
#[tokio::test]
#[ignore]
async fn a_foreign_or_different_table_is_refused() {
    let (_c, dsn) = start_pg().await;
    let c = client(&dsn).await;
    c.batch_execute(
        "CREATE SCHEMA mirror; CREATE TABLE mirror.users (id bigint PRIMARY KEY, \
         email text, note text); INSERT INTO mirror.users VALUES (1, 'x', 'y')",
    )
    .await
    .unwrap();
    let (s, _) = sink(&dsn, "a").await;
    let err = s
        .send_batch_with_context(&[ins(2, "b@x")], &ctx(1))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("not owned"), "{err}");
    // Given to the sink, but with another column type.
    c.batch_execute(
        "TRUNCATE mirror.users; COMMENT ON TABLE mirror.users IS 'deltaforge:p/a'; \
         ALTER TABLE mirror.users ALTER COLUMN note TYPE integer USING 0",
    )
    .await
    .unwrap();
    let err = s
        .send_batch_with_context(&[ins(2, "b@x")], &ctx(1))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("differs"), "{err}");
    let n: i64 = c
        .query_one("SELECT count(*) FROM mirror.users", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(n, 0);
}

/// A schema change event carries no row and is skipped; a truncate (a
/// PostgreSQL source sends it as a DDL event without a schema version)
/// empties the target table.
#[tokio::test]
#[ignore]
async fn a_truncate_empties_the_table_and_other_ddl_is_skipped() {
    let (_c, dsn) = start_pg().await;
    let (s, _) = sink(&dsn, "a").await;
    s.send_batch_with_context(&[ins(1, "a@x"), ins(2, "b@x")], &ctx(1))
        .await
        .unwrap();
    let mut alter = event(Op::Read, None, None);
    alter.ddl = Some(json!({ "sql": "ALTER TABLE users ADD COLUMN x int" }));
    s.send_batch_with_context(&[alter], &ctx(2)).await.unwrap();
    assert_eq!(rows(&dsn).await.len(), 2);
    let mut truncate = event(Op::Read, None, None);
    truncate.ddl = Some(json!({ "sql": "TRUNCATE" }));
    truncate.schema_version = None;
    truncate.schema_sequence = None;
    s.send_batch_with_context(&[truncate], &ctx(3))
        .await
        .unwrap();
    assert!(rows(&dsn).await.is_empty());
}
