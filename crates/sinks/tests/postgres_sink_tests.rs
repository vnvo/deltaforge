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
use deltaforge_core::incident::ReasonCode;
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

fn reason(e: &SinkError) -> Option<ReasonCode> {
    e.draft().map(|d| d.reason_code)
}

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

/// `users` by version: `v1` is `id`, `email`, `note`; `v2` adds `age`
/// (default 7); `v3` drops `note`; `v4` makes `age` a bigint; `v5`
/// renames `email` to `mail`.
fn versioned_resolver() -> PgTableResolver {
    Arc::new(|r: SchemaRef| {
        Box::pin(async move {
            let int = |w| ColumnType::Int {
                width: w,
                unsigned: false,
            };
            let mut cols = vec![
                ("id".to_string(), int(IntWidth::W64)),
                ("email".to_string(), ColumnType::Text),
                ("note".to_string(), ColumnType::Text),
            ];
            let mut defaults = std::collections::BTreeMap::new();
            match r.fingerprint.as_str() {
                "v1" | "" => {}
                "v2" => cols.push(("age".into(), int(IntWidth::W32))),
                "v3" => {
                    cols.remove(2);
                    cols.push(("age".into(), int(IntWidth::W32)));
                }
                "v4" => {
                    cols.remove(2);
                    cols.push(("age".into(), int(IntWidth::W64)));
                }
                "v6" => {
                    cols.push(("born".into(), ColumnType::Date));
                }
                "v5" => {
                    cols[1].0 = "mail".into();
                    cols.remove(2);
                    cols.push(("age".into(), int(IntWidth::W64)));
                }
                other => panic!("no version {other}"),
            }
            defaults.insert("age".to_string(), Some("7".to_string()));
            Ok(TableAtVersion {
                types: Arc::new(ColumnTypes::new(
                    r.fingerprint.as_str().into(),
                    r.sequence,
                    cols,
                )),
                primary_key: vec!["id".into()],
                defaults,
                declared: Default::default(),
            })
        })
    })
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
                defaults: Default::default(),
                declared: Default::default(),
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
        job: None,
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
        zero_dates: Default::default(),
        keyless_full_row: vec![],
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
    assert!(err.to_string().contains("mirror.users"), "{err}");
    assert_eq!(reason(&err), Some(ReasonCode::SinkDestinationConflict));
    // Given to the sink, but with another column type.
    c.batch_execute(
        "TRUNCATE mirror.users; COMMENT ON TABLE mirror.users IS 'deltaforge:p/a'; \
         ALTER TABLE mirror.users ALTER COLUMN note TYPE double precision USING 0",
    )
    .await
    .unwrap();
    let err = s
        .send_batch_with_context(&[ins(2, "b@x")], &ctx(1))
        .await
        .unwrap_err();
    assert_eq!(reason(&err), Some(ReasonCode::TargetSchemaChange));
    assert!(format!("{err:?}").contains("can change values"), "{err:?}");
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

fn at(mut e: Event, version: &str, row: serde_json::Value) -> Event {
    e.schema_version = Some(version.into());
    e.after = Some(fixture::row(row));
    e
}

/// Schema changes are applied in the batch transaction: a column added to
/// a table with rows (existing rows get the constant default), a dropped
/// column, a widened type, and a new version in the middle of a batch. A
/// drop and an add in one version (it can be a rename) stops the pipeline.
#[tokio::test]
#[ignore]
async fn exact_schema_changes_are_applied_and_others_stop() {
    let (_c, dsn) = start_pg().await;
    let (s, _) = PostgresSink::start(
        &cfg(&dsn, "a"),
        "p",
        &ResolvedSinkCreds::default(),
        versioned_resolver(),
        Arc::new(Seq),
    )
    .await
    .unwrap();
    s.send_batch_with_context(&[ins(1, "a@x")], &ctx(1))
        .await
        .unwrap();
    // v2 in the middle of a batch: the column is added before the row of v2.
    let e = event(Op::Create, None, None);
    s.send_batch_with_context(
        &[
            ins(2, "b@x"),
            at(
                e.clone(),
                "v2",
                json!({"id": 3, "email": "c@x", "note": "n", "age": 30}),
            ),
        ],
        &ctx(2),
    )
    .await
    .unwrap();
    let c = client(&dsn).await;
    let ages: Vec<(i64, Option<i32>)> = c
        .query("SELECT id, age FROM mirror.users ORDER BY id", &[])
        .await
        .unwrap()
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect();
    assert_eq!(ages, vec![(1, Some(7)), (2, Some(7)), (3, Some(30))]);
    // v3 drops `note`; v4 widens `age` to bigint.
    s.send_batch_with_context(
        &[at(
            e.clone(),
            "v3",
            json!({"id": 4, "email": "d@x", "age": 1}),
        )],
        &ctx(3),
    )
    .await
    .unwrap();
    s.send_batch_with_context(
        &[at(
            e.clone(),
            "v4",
            json!({"id": 5, "email": "e@x", "age": 9_000_000_000i64}),
        )],
        &ctx(4),
    )
    .await
    .unwrap();
    let cols: Vec<(String, String)> = c
        .query(
            "SELECT column_name::text, data_type::text FROM information_schema.columns \
             WHERE table_schema = 'mirror' AND table_name = 'users' ORDER BY ordinal_position",
            &[],
        )
        .await
        .unwrap()
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect();
    assert_eq!(
        cols,
        vec![
            ("id".into(), "bigint".into()),
            ("email".into(), "text".into()),
            ("age".into(), "bigint".into()),
        ]
    );
    // v5 renames `email` (a drop and an add): refused, nothing written.
    let err = s
        .send_batch_with_context(
            &[at(e, "v5", json!({"id": 6, "mail": "f@x", "age": 1}))],
            &ctx(5),
        )
        .await
        .unwrap_err();
    assert!(format!("{err:?}").contains("rename"), "{err:?}");
    assert_eq!(reason(&err), Some(ReasonCode::TargetSchemaChange));
    let n: i64 = c
        .query_one("SELECT count(*) FROM mirror.users", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(n, 5);
    // The operator renames the column; the resume applies the batch.
    c.batch_execute("ALTER TABLE mirror.users RENAME COLUMN email TO mail")
        .await
        .unwrap();
    let e = event(Op::Create, None, None);
    s.send_batch_with_context(
        &[at(e, "v5", json!({"id": 6, "mail": "f@x", "age": 1}))],
        &ctx(5),
    )
    .await
    .unwrap();
    let n: i64 = c
        .query_one("SELECT count(*) FROM mirror.users", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(n, 6);
}

/// A MySQL zero date: `zero_dates: fail` (the default) stops with
/// `sink_conversion_failed` and writes nothing; `null` writes NULL.
#[tokio::test]
#[ignore]
async fn a_zero_date_fails_or_is_null_by_the_option() {
    use deltaforge_core::canonical::{CivilDate, DateValue, DbValue};
    let (_c, dsn) = start_pg().await;
    let zero = || {
        let mut row = row(1, "a@x", "n");
        row.set(
            "born",
            CanonicalValue::Db(DbValue::Date(DateValue::Civil(
                CivilDate::mysql(2024, 0, 0).unwrap(),
            ))),
        );
        let mut e = event(Op::Create, None, Some(row));
        e.schema_version = Some("v6".into());
        e
    };
    let (s, _) = PostgresSink::start(
        &cfg(&dsn, "a"),
        "p",
        &ResolvedSinkCreds::default(),
        versioned_resolver(),
        Arc::new(Seq),
    )
    .await
    .unwrap();
    let err = s
        .send_batch_with_context(&[zero()], &ctx(1))
        .await
        .unwrap_err();
    assert_eq!(reason(&err), Some(ReasonCode::SinkConversionFailed));
    assert!(format!("{err:?}").contains("mirror.users.born"), "{err:?}");
    drop(s);
    let mut c = cfg(&dsn, "a");
    c.zero_dates = deltaforge_config::PgZeroDates::Null;
    let (s, _) = PostgresSink::start(
        &c,
        "p",
        &ResolvedSinkCreds::default(),
        versioned_resolver(),
        Arc::new(Seq),
    )
    .await
    .unwrap();
    s.send_batch_with_context(&[zero()], &ctx(1)).await.unwrap();
    let born: Option<String> = client(&dsn)
        .await
        .query_one("SELECT born::text FROM mirror.users WHERE id = 1", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(born, None);
}

fn job_ctx(
    position: u64,
    id: u64,
    done: bool,
    cancelled: bool,
) -> SinkBatchContext {
    let mut c = ctx(position);
    c.job = Some(deltaforge_core::BatchJob {
        id,
        done,
        cancelled,
        tables: vec!["public.users".to_string()].into(),
        resync: vec!["a".to_string()].into(),
    });
    c
}

fn read(id: i64, email: &str) -> Event {
    event(Op::Read, None, Some(row(id, email, "n")))
}

async fn key_table_exists(dsn: &str) -> bool {
    client(dsn)
        .await
        .query_one(
            "SELECT to_regclass('mirror.users__df_resync') IS NOT NULL",
            &[],
        )
        .await
        .unwrap()
        .get(0)
}

/// A drifted target (a wrong value, a missing row, an extra row) is exact
/// after a resync job; a row the stream writes during the job is kept; a
/// restart in the middle of the job changes nothing.
#[tokio::test]
#[ignore]
async fn a_resync_makes_a_drifted_table_exact() {
    let (_c, dsn) = start_pg().await;
    let (s, _) = sink(&dsn, "a").await;
    s.send_batch_with_context(
        &[ins(1, "a@x"), ins(2, "b@x"), ins(3, "c@x")],
        &ctx(1),
    )
    .await
    .unwrap();
    client(&dsn)
        .await
        .batch_execute(
            "UPDATE mirror.users SET email = 'wrong' WHERE id = 2;
             DELETE FROM mirror.users WHERE id = 3;
             INSERT INTO mirror.users VALUES (9, 'extra', 'n')",
        )
        .await
        .unwrap();
    // Job 7: the copy of rows 1 and 2, a stream insert, then a restart.
    s.send_batch_with_context(
        &[read(1, "a@x"), read(2, "b@x")],
        &job_ctx(2, 7, false, false),
    )
    .await
    .unwrap();
    assert!(key_table_exists(&dsn).await);
    s.send_batch_with_context(&[ins(4, "d@x")], &job_ctx(3, 7, false, false))
        .await
        .unwrap();
    drop(s);
    let (s, _) = sink(&dsn, "a").await;
    s.send_batch_with_context(&[read(3, "c@x")], &job_ctx(4, 7, false, false))
        .await
        .unwrap();
    // Extra row 9 is still there until the done mark.
    assert_eq!(rows(&dsn).await.len(), 5);
    s.send_batch_with_context(&[], &job_ctx(5, 7, true, false))
        .await
        .unwrap();
    assert_eq!(
        rows(&dsn).await,
        owned(&[
            (1, "a@x", "n"),
            (2, "b@x", "n"),
            (3, "c@x", "n"),
            (4, "d@x", "n")
        ])
    );
    assert!(!key_table_exists(&dsn).await);
}

/// A table with the key table's name but without this sink's resync
/// marker (another sink's, or the user's) is never written, swept with or
/// dropped: each resync step is refused and both tables stay as they were.
#[tokio::test]
#[ignore]
async fn a_foreign_table_with_the_key_table_name_is_never_used() {
    let (_c, dsn) = start_pg().await;
    let (s, _) = sink(&dsn, "a").await;
    s.send_batch_with_context(&[ins(1, "a@x"), ins(2, "b@x")], &ctx(1))
        .await
        .unwrap();
    drop(s);
    let c = client(&dsn).await;
    c.batch_execute(
        "CREATE TABLE mirror.users__df_resync (id bigint PRIMARY KEY);
         INSERT INTO mirror.users__df_resync VALUES (42)",
    )
    .await
    .unwrap();
    for comment in [
        "NULL",
        "'deltaforge-resync:p/b'",
        "'deltaforge:p/a'",
        "'deltaforge:p/a resync'",
    ] {
        c.batch_execute(&format!(
            "COMMENT ON TABLE mirror.users__df_resync IS {comment}"
        ))
        .await
        .unwrap();
        for (n, (batch, job)) in [
            (vec![], job_ctx(2, 7, true, true)),
            (vec![], job_ctx(2, 8, true, false)),
            (vec![read(1, "a@x")], job_ctx(2, 9, false, false)),
        ]
        .into_iter()
        .enumerate()
        {
            let (s, _) = sink(&dsn, "a").await;
            let err =
                s.send_batch_with_context(&batch, &job).await.unwrap_err();
            assert!(
                err.to_string().contains("not this sink's resync key table"),
                "{comment} step {n}: {err}"
            );
        }
        assert!(key_table_exists(&dsn).await, "{comment}");
        let kept: Vec<i64> = c
            .query("SELECT id FROM mirror.users__df_resync", &[])
            .await
            .unwrap()
            .iter()
            .map(|r| r.get(0))
            .collect();
        assert_eq!(kept, vec![42], "{comment}");
        assert_eq!(rows(&dsn).await.len(), 2, "{comment}");
    }
}

/// A cancelled job (its done mark says so) sweeps nothing: rows the job
/// did not copy stay; the key table is dropped.
#[tokio::test]
#[ignore]
async fn a_cancelled_resync_deletes_nothing() {
    let (_c, dsn) = start_pg().await;
    let (s, _) = sink(&dsn, "a").await;
    s.send_batch_with_context(&[ins(1, "a@x"), ins(2, "b@x")], &ctx(1))
        .await
        .unwrap();
    s.send_batch_with_context(&[read(1, "a@x")], &job_ctx(2, 7, false, false))
        .await
        .unwrap();
    s.send_batch_with_context(&[], &job_ctx(3, 7, true, true))
        .await
        .unwrap();
    assert_eq!(rows(&dsn).await.len(), 2);
    assert!(!key_table_exists(&dsn).await);
}

/// A job that copied no row (the source table is empty) empties the
/// target table at its done mark; a sink not named in the job ignores it.
#[tokio::test]
#[ignore]
async fn a_resync_of_an_empty_source_table_empties_the_target() {
    let (_c, dsn) = start_pg().await;
    let (s, _) = sink(&dsn, "a").await;
    s.send_batch_with_context(&[ins(1, "a@x")], &ctx(1))
        .await
        .unwrap();
    let mut other = job_ctx(2, 7, true, false);
    other.job.as_mut().unwrap().resync =
        vec!["someone-else".to_string()].into();
    s.send_batch_with_context(&[], &other).await.unwrap();
    assert_eq!(rows(&dsn).await.len(), 1);
    s.send_batch_with_context(&[], &job_ctx(3, 8, true, false))
        .await
        .unwrap();
    assert!(rows(&dsn).await.is_empty());
}

/// `users` without a primary key.
fn keyless_resolver() -> PgTableResolver {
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
                primary_key: vec![],
                defaults: Default::default(),
                declared: Default::default(),
            })
        })
    })
}

async fn keyless_sink(dsn: &str, listed: bool) -> Arc<PostgresSink> {
    let mut c = cfg(dsn, "a");
    if listed {
        c.keyless_full_row = vec!["public.users".into()];
    }
    PostgresSink::start(
        &c,
        "p",
        &ResolvedSinkCreds::default(),
        keyless_resolver(),
        Arc::new(Seq),
    )
    .await
    .unwrap()
    .0
}

fn del(id: i64, email: &str) -> Event {
    event(Op::Delete, Some(row(id, email, "n")), None)
}

/// A keyless table is refused unless listed; listed, an update or delete
/// changes exactly one row whose old values all match (one of two equal
/// rows), and a change of a row the target does not have fails, writing
/// nothing.
#[tokio::test]
#[ignore]
async fn a_listed_keyless_table_changes_one_matching_row() {
    let (_c, dsn) = start_pg().await;
    let s = keyless_sink(&dsn, false).await;
    let err = s
        .send_batch_with_context(&[ins(1, "a@x")], &ctx(1))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("keyless_full_row"), "{err}");
    drop(s);
    let s = keyless_sink(&dsn, true).await;
    // Two equal rows and a third.
    s.send_batch_with_context(
        &[ins(1, "a@x"), ins(1, "a@x"), ins(2, "b@x")],
        &ctx(1),
    )
    .await
    .unwrap();
    assert_eq!(
        rows(&dsn).await,
        owned(&[(1, "a@x", "n"), (1, "a@x", "n"), (2, "b@x", "n")])
    );
    // One of the two equal rows changes; one is deleted later.
    s.send_batch_with_context(&[upd(1, "a@x", "a2@x")], &ctx(2))
        .await
        .unwrap();
    s.send_batch_with_context(&[del(1, "a@x")], &ctx(3))
        .await
        .unwrap();
    assert_eq!(
        rows(&dsn).await,
        owned(&[(1, "a2@x", "n"), (2, "b@x", "n")])
    );
    // A row the target does not have: the batch fails, nothing is written.
    let err = s
        .send_batch_with_context(&[ins(3, "c@x"), del(9, "z@x")], &ctx(4))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("missing"), "{err}");
    assert_eq!(rows(&dsn).await.len(), 2);
    // An update without a complete old row is refused.
    let mut partial = row(2, "b@x", "n");
    partial.set("note", CanonicalValue::Unchanged);
    let err = s
        .send_batch_with_context(
            &[event(Op::Update, Some(partial), Some(row(2, "b2@x", "n")))],
            &ctx(4),
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("REPLICA IDENTITY FULL"), "{err}");
    // A keyless table is never resynced (no key for the sweep).
    let mut job = job_ctx(5, 7, true, false);
    job.job.as_mut().unwrap().resync = vec!["a".to_string()].into();
    let err = s.send_batch_with_context(&[], &job).await.unwrap_err();
    assert!(err.to_string().contains("cannot be resynced"), "{err}");
    assert_eq!(rows(&dsn).await.len(), 2);
}
