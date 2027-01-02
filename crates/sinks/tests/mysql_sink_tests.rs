//! Live MySQL sink tests against a MySQL 8.4 target.
//!
//! Requires Docker; pulls `mysql:8.4`. Run:
//!   cargo test -p sinks --test mysql_sink_tests -- --ignored

use std::sync::Arc;
use std::time::Duration;

use deltaforge_config::MysqlSinkCfg;
use deltaforge_core::canonical::schema::{ColumnType, ColumnTypes, SchemaRef};
use deltaforge_core::canonical::{
    CanonicalRow, CanonicalValue, CivilDate, DateValue, DbValue, IntWidth,
    Precision, TimestampValue, fixture,
};
use deltaforge_core::incident::ReasonCode;
use deltaforge_core::{
    CheckpointComparator, CheckpointMeta, CheckpointOrder, Event, Op, Sink,
    SinkBatchContext, SinkError, SourceInfo, SourcePosition, TypeMapping,
};
use gate_ownership::GateOwned;
use mysql_async::prelude::Queryable;
use serde_json::json;
use sinks::ResolvedSinkCreds;
use sinks::mysql_target::{MySqlSink, Opts, OptsBuilder};
use sinks::postgres::{PgTableResolver, TableAtVersion};
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{GenericImage, ImageExt};

const PW: &str = "pw";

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

fn reason(e: &SinkError) -> Option<ReasonCode> {
    e.draft().map(|d| d.reason_code)
}

/// `users` of a MySQL source: `id` bigint key, `email` varchar(64),
/// `born` date; `key: false` gives the same table without a key.
fn resolver(key: bool) -> PgTableResolver {
    Arc::new(move |r: SchemaRef| {
        Box::pin(async move {
            let declared =
                [("id", "bigint"), ("email", "varchar(64)"), ("born", "date")]
                    .into_iter()
                    .map(|(a, b)| (a.to_string(), b.to_string()))
                    .collect();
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
                        ("born".into(), ColumnType::Date),
                    ],
                )),
                primary_key: if key { vec!["id".into()] } else { vec![] },
                defaults: Default::default(),
                declared,
            })
        })
    })
}

/// `users` of a MySQL source by version: `v1` is `id`, `email`, `born`;
/// `v2` adds `age int` (default 7); `v3` drops `born`; `v4` widens `age`
/// to `bigint`; `v5` renames `email` to `mail`; `v6` adds `nick` without
/// a default.
fn versioned_resolver() -> PgTableResolver {
    Arc::new(|r: SchemaRef| {
        Box::pin(async move {
            let int = |w| ColumnType::Int {
                width: w,
                unsigned: false,
            };
            let mut cols: Vec<(String, ColumnType, &str)> = vec![
                ("id".into(), int(IntWidth::W64), "bigint"),
                ("email".into(), ColumnType::Text, "varchar(64)"),
                ("born".into(), ColumnType::Date, "date"),
            ];
            let age = |w| {
                (
                    "age".to_string(),
                    int(w),
                    if w == IntWidth::W64 { "bigint" } else { "int" },
                )
            };
            // `k<n>`: version `v<n>` of a table without a primary key.
            let keyless = r.fingerprint.as_str().starts_with('k');
            let v = r.fingerprint.as_str().replacen('k', "v", 1);
            match v.as_str() {
                "v1" | "" => {}
                "v2" => cols.push(age(IntWidth::W32)),
                "v3" => {
                    cols.remove(2);
                    cols.push(age(IntWidth::W32));
                }
                "v4" => {
                    cols.remove(2);
                    cols.push(age(IntWidth::W64));
                }
                "v5" => {
                    cols[1].0 = "mail".into();
                    cols.remove(2);
                    cols.push(age(IntWidth::W64));
                }
                "v6" => {
                    cols.push(("nick".into(), ColumnType::Text, "varchar(20)"))
                }
                other => panic!("no version {other}"),
            }
            let mut defaults = std::collections::BTreeMap::new();
            defaults.insert("age".to_string(), Some("7".to_string()));
            defaults.insert("nick".to_string(), None);
            Ok(TableAtVersion {
                declared: cols
                    .iter()
                    .map(|(n, _, d)| (n.clone(), d.to_string()))
                    .collect(),
                types: Arc::new(ColumnTypes::new(
                    r.fingerprint.as_str().into(),
                    r.sequence,
                    cols.into_iter().map(|(n, t, _)| (n, t)).collect(),
                )),
                primary_key: if keyless { vec![] } else { vec!["id".into()] },
                defaults,
            })
        })
    })
}

fn at(version: &str, row: serde_json::Value, boundary: Option<u64>) -> Event {
    let mut e = event(Op::Create, None, Some(fixture::row(row)));
    e.schema_version = Some(version.into());
    e.boundary = boundary.map(|w| deltaforge_core::SourceBoundary {
        checkpoint: CheckpointMeta::from_slice(format!("cp-{w}").as_bytes()),
        durable_watermark: Some(Arc::from(
            w.to_string().into_bytes().as_slice(),
        )),
    });
    e
}

/// `items` of a PostgreSQL source: `id` uuid key, `at` timestamptz(6),
/// `v` double precision.
fn pg_resolver() -> PgTableResolver {
    Arc::new(|r: SchemaRef| {
        Box::pin(async move {
            Ok(TableAtVersion {
                types: Arc::new(ColumnTypes::new(
                    r.fingerprint.as_str().into(),
                    r.sequence,
                    vec![
                        ("id".into(), ColumnType::Uuid),
                        (
                            "at".into(),
                            ColumnType::Timestamp {
                                precision: Precision::Fixed(6),
                            },
                        ),
                        ("v".into(), ColumnType::Float64),
                    ],
                )),
                primary_key: vec!["id".into()],
                defaults: Default::default(),
                declared: Default::default(),
            })
        })
    })
}

fn row(id: i64, email: &str) -> CanonicalRow {
    fixture::row(json!({ "id": id, "email": email, "born": null }))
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
            connector: "mysql".into(),
            name: "t".into(),
            ts_ms: 1,
            db: "app".into(),
            schema: None,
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
    event(Op::Create, None, Some(row(id, email)))
}

fn upd(id: i64, old: &str, new: &str) -> Event {
    event(Op::Update, Some(row(id, old)), Some(row(id, new)))
}

fn del(id: i64, email: &str) -> Event {
    event(Op::Delete, Some(row(id, email)), None)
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

async fn start_mysql() -> (testcontainers::ContainerAsync<GenericImage>, String)
{
    let c = GenericImage::new("mysql", "8.4")
        .with_wait_for(WaitFor::message_on_stderr(
            "port: 3306  MySQL Community Server",
        ))
        .with_mapped_port(0, 3306.tcp())
        .with_env_var("MYSQL_ROOT_PASSWORD", PW)
        .gate_owned()
        .start()
        .await
        .expect("start mysql");
    let port = c.get_host_port_ipv4(3306).await.unwrap();
    let url = format!("mysql://root:{PW}@127.0.0.1:{port}/");
    for _ in 0..60 {
        if mysql_async::Conn::new(Opts::from_url(&url).unwrap())
            .await
            .is_ok()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    (c, url)
}

fn opts(url: &str) -> Opts {
    OptsBuilder::from_opts(Opts::from_url(url).unwrap())
        .client_found_rows(true)
        .into()
}

fn cfg(url: &str) -> MysqlSinkCfg {
    MysqlSinkCfg {
        id: "a".into(),
        dsn: Some(url.into()),
        dsn_secret: None,
        credentials: None,
        table: "mirror.${table}".into(),
        create_tables: true,
        progress_table: "deltaforge.deltaforge_progress".into(),
        send_timeout_secs: 30,
        keyless_full_row: vec![],
        required: None,
    }
}

async fn sink_with(
    url: &str,
    c: MysqlSinkCfg,
    r: PgTableResolver,
) -> (Arc<MySqlSink>, Option<Vec<u8>>) {
    let _ = &ResolvedSinkCreds::default();
    let (s, rec) = MySqlSink::start(&c, "p", opts(url), r, Arc::new(Seq))
        .await
        .expect("start sink");
    (s, rec.map(|r| r.watermark))
}

async fn sink(url: &str) -> (Arc<MySqlSink>, Option<Vec<u8>>) {
    sink_with(url, cfg(url), resolver(true)).await
}

async fn conn(url: &str) -> mysql_async::Conn {
    mysql_async::Conn::new(Opts::from_url(url).unwrap())
        .await
        .unwrap()
}

async fn rows(url: &str) -> Vec<(i64, String)> {
    conn(url)
        .await
        .query("SELECT id, email FROM mirror.users ORDER BY id, email")
        .await
        .unwrap_or_default()
}

fn owned(r: &[(i64, &str)]) -> Vec<(i64, String)> {
    r.iter().map(|(i, e)| (*i, e.to_string())).collect()
}

#[tokio::test]
#[ignore]
async fn the_target_follows_changes_and_keeps_source_types() {
    let (_c, url) = start_mysql().await;
    case_the_target_follows_changes_and_keeps_source_types(&url).await;
}

async fn case_the_target_follows_changes_and_keeps_source_types(url: &str) {
    let url = url.to_string();
    let (s, committed) = sink(&url).await;
    assert_eq!(committed, None);
    s.send_batch_with_context(
        &[ins(1, "a@x"), ins(2, "b@x"), ins(3, "c@x")],
        &ctx(1),
    )
    .await
    .unwrap();
    s.send_batch_with_context(&[upd(2, "b@x", "b2@x"), del(3, "c@x")], &ctx(2))
        .await
        .unwrap();
    assert_eq!(rows(&url).await, owned(&[(1, "a@x"), (2, "b2@x")]));
    let mut c = conn(&url).await;
    let (comment, email_type): (String, String) = c
        .query_first(
            "SELECT t.TABLE_COMMENT, c.COLUMN_TYPE FROM information_schema.TABLES t \
             JOIN information_schema.COLUMNS c USING (TABLE_SCHEMA, TABLE_NAME) \
             WHERE t.TABLE_SCHEMA = 'mirror' AND t.TABLE_NAME = 'users' AND c.COLUMN_NAME = 'email'",
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(comment, "deltaforge:p/a");
    // A MySQL source's declared type is kept.
    assert_eq!(email_type, "varchar(64)");
}

#[tokio::test]
#[ignore]
async fn a_restart_skips_what_the_target_committed_and_a_takeover_fences() {
    let (_c, url) = start_mysql().await;
    case_a_restart_skips_what_the_target_committed_and_a_takeover_fences(&url)
        .await;
}

async fn case_a_restart_skips_what_the_target_committed_and_a_takeover_fences(
    url: &str,
) {
    let url = url.to_string();
    let (s, _) = sink(&url).await;
    s.send_batch_with_context(&[ins(1, "a@x")], &ctx(5))
        .await
        .unwrap();
    let (new, committed) = sink(&url).await;
    assert_eq!(committed, Some(b"5".to_vec()));
    // The old server was taken over: its next commit fails, writing nothing.
    let err = s
        .send_batch_with_context(&[ins(2, "b@x")], &ctx(6))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("another server"), "{err}");
    // The replayed batch is skipped; the next one applies.
    new.send_batch_with_context(&[upd(1, "a@x", "replayed@x")], &ctx(5))
        .await
        .unwrap();
    assert_eq!(rows(&url).await, owned(&[(1, "a@x")]));
    new.send_batch_with_context(
        &[upd(1, "a@x", "next@x"), ins(2, "b@x")],
        &ctx(6),
    )
    .await
    .unwrap();
    assert_eq!(rows(&url).await, owned(&[(1, "next@x"), (2, "b@x")]));
}

#[tokio::test]
#[ignore]
async fn a_moved_unique_value_and_a_key_change_keep_the_source_order() {
    let (_c, url) = start_mysql().await;
    case_a_moved_unique_value_and_a_key_change_keep_the_source_order(&url)
        .await;
}

async fn case_a_moved_unique_value_and_a_key_change_keep_the_source_order(
    url: &str,
) {
    let url = url.to_string();
    let (s, _) = sink(&url).await;
    s.send_batch_with_context(&[ins(1, "shared@x"), ins(2, "b@x")], &ctx(1))
        .await
        .unwrap();
    conn(&url)
        .await
        .query_drop("CREATE UNIQUE INDEX users_email ON mirror.users (email)")
        .await
        .unwrap();
    s.send_batch_with_context(
        &[upd(1, "shared@x", "a@x"), upd(2, "b@x", "shared@x")],
        &ctx(2),
    )
    .await
    .unwrap();
    assert_eq!(rows(&url).await, owned(&[(1, "a@x"), (2, "shared@x")]));
    s.send_batch_with_context(
        &[event(Op::Update, Some(row(1, "a@x")), Some(row(7, "a@x")))],
        &ctx(3),
    )
    .await
    .unwrap();
    assert_eq!(rows(&url).await, owned(&[(2, "shared@x"), (7, "a@x")]));
    // A truncate stays inside the transaction and empties the table.
    let mut t = event(Op::Truncate, None, None);
    t.schema_version = None;
    s.send_batch_with_context(&[t], &ctx(4)).await.unwrap();
    assert!(rows(&url).await.is_empty());
}

#[tokio::test]
#[ignore]
async fn a_foreign_or_different_table_is_refused() {
    let (_c, url) = start_mysql().await;
    case_a_foreign_or_different_table_is_refused(&url).await;
}

async fn case_a_foreign_or_different_table_is_refused(url: &str) {
    let url = url.to_string();
    let mut c = conn(&url).await;
    c.query_drop("CREATE DATABASE mirror").await.unwrap();
    c.query_drop(
        "CREATE TABLE mirror.users (id BIGINT PRIMARY KEY, email VARCHAR(64), born DATE)",
    )
    .await
    .unwrap();
    c.query_drop("INSERT INTO mirror.users VALUES (1, 'x', NULL)")
        .await
        .unwrap();
    let (s, _) = sink(&url).await;
    let err = s
        .send_batch_with_context(&[ins(2, "b@x")], &ctx(1))
        .await
        .unwrap_err();
    assert_eq!(reason(&err), Some(ReasonCode::SinkDestinationConflict));
    // A truncate never empties a table the sink does not own.
    let mut t = event(Op::Truncate, None, None);
    t.schema_version = None;
    let err = s.send_batch_with_context(&[t], &ctx(1)).await.unwrap_err();
    assert_eq!(reason(&err), Some(ReasonCode::SinkDestinationConflict));
    let n: Option<i64> = c
        .query_first("SELECT COUNT(*) FROM mirror.users")
        .await
        .unwrap();
    assert_eq!(n, Some(1), "the foreign row is kept");
    c.query_drop("DELETE FROM mirror.users").await.unwrap();
    c.query_drop("ALTER TABLE mirror.users COMMENT = 'deltaforge:p/a', MODIFY email TEXT")
        .await
        .unwrap();
    let err = s
        .send_batch_with_context(&[ins(2, "b@x")], &ctx(1))
        .await
        .unwrap_err();
    assert_eq!(reason(&err), Some(ReasonCode::TargetSchemaChange));
    let n: Option<i64> = c
        .query_first("SELECT COUNT(*) FROM mirror.users")
        .await
        .unwrap();
    assert_eq!(n, Some(0));
}

#[tokio::test]
#[ignore]
async fn a_listed_keyless_table_changes_one_matching_row() {
    let (_c, url) = start_mysql().await;
    case_a_listed_keyless_table_changes_one_matching_row(&url).await;
}

async fn case_a_listed_keyless_table_changes_one_matching_row(url: &str) {
    let url = url.to_string();
    let (s, _) = sink_with(&url, cfg(&url), resolver(false)).await;
    let err = s
        .send_batch_with_context(&[ins(1, "a@x")], &ctx(1))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("keyless_full_row"), "{err}");
    drop(s);
    let mut c = cfg(&url);
    c.keyless_full_row = vec!["app.users".into()];
    let (s, _) = sink_with(&url, c, resolver(false)).await;
    s.send_batch_with_context(
        &[ins(1, "a@x"), ins(1, "a@x"), ins(2, "b@x")],
        &ctx(1),
    )
    .await
    .unwrap();
    s.send_batch_with_context(&[upd(1, "a@x", "a2@x")], &ctx(2))
        .await
        .unwrap();
    s.send_batch_with_context(&[del(1, "a@x")], &ctx(3))
        .await
        .unwrap();
    assert_eq!(rows(&url).await, owned(&[(1, "a2@x"), (2, "b@x")]));
    let err = s
        .send_batch_with_context(&[del(9, "z@x")], &ctx(4))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("missing"), "{err}");
}

/// A MySQL zero date is kept; PostgreSQL values arrive as decided (uuid as
/// CHAR(36), timestamptz as its UTC DATETIME); NaN is refused.
#[tokio::test]
#[ignore]
async fn values_are_kept_exactly_or_refused() {
    let (_c, url) = start_mysql().await;
    let (s, _) = sink(&url).await;
    let mut zero = row(1, "a@x");
    zero.set(
        "born",
        CanonicalValue::Db(DbValue::Date(DateValue::Civil(
            CivilDate::mysql(2024, 0, 0).unwrap(),
        ))),
    );
    s.send_batch_with_context(&[event(Op::Create, None, Some(zero))], &ctx(1))
        .await
        .unwrap();
    let born: Option<String> = conn(&url)
        .await
        .query_first("SELECT CAST(born AS CHAR) FROM mirror.users WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(born.as_deref(), Some("2024-00-00"));

    let (s, _) = sink_with(
        &url,
        {
            let mut c = cfg(&url);
            c.id = "b".into();
            c
        },
        pg_resolver(),
    )
    .await;
    let item = |v: f64| {
        let row = CanonicalRow::new(vec![
            ("id".into(), CanonicalValue::Db(DbValue::Uuid([0x11; 16]))),
            (
                "at".into(),
                CanonicalValue::Db(DbValue::Timestamp(
                    TimestampValue::Instant {
                        micros: 1_767_323_045_123_456,
                        precision: Precision::Fixed(6),
                    },
                )),
            ),
            ("v".into(), CanonicalValue::Db(DbValue::Float64(v))),
        ])
        .unwrap();
        let mut e = event(Op::Create, None, Some(row));
        e.source.connector = "postgresql".into();
        e.source.table = "items".into();
        e
    };
    s.send_batch_with_context(&[item(0.5)], &ctx(1))
        .await
        .unwrap();
    let got: Option<(String, String)> = conn(&url)
        .await
        .query_first("SELECT id, CAST(at AS CHAR) FROM mirror.items")
        .await
        .unwrap();
    assert_eq!(
        got,
        Some((
            "11111111-1111-1111-1111-111111111111".into(),
            "2026-01-02 03:04:05.123456".into()
        ))
    );
    let err = s
        .send_batch_with_context(&[item(f64::NAN)], &ctx(2))
        .await
        .unwrap_err();
    assert_eq!(reason(&err), Some(ReasonCode::SinkConversionFailed));
}

/// Schema changes on MySQL: a column added in the middle of a batch is
/// added after the rows of the old version (the batch is cut at the
/// transaction boundary before the change: those rows get the default
/// like the source's rows did); a dropped column and a widening are
/// applied; a possible rename stops until the operator changes the table;
/// a change with a default inside one source transaction with old rows
/// stops.
#[tokio::test]
#[ignore]
async fn exact_schema_changes_are_applied_and_others_stop() {
    let (_c, url) = start_mysql().await;
    case_exact_schema_changes_are_applied_and_others_stop(&url).await;
}

async fn case_exact_schema_changes_are_applied_and_others_stop(url: &str) {
    let url = url.to_string();
    let (s, _) = sink_with(&url, cfg(&url), versioned_resolver()).await;
    s.send_batch_with_context(
        &[at("v1", json!({"id": 1, "email": "a", "born": null}), None)],
        &ctx(1),
    )
    .await
    .unwrap();
    // Row 2 (v1, its transaction ends at position 5), then row 3 of v2.
    s.send_batch_with_context(
        &[
            at("v1", json!({"id": 2, "email": "b", "born": null}), Some(5)),
            at(
                "v2",
                json!({"id": 3, "email": "c", "born": null, "age": 30}),
                None,
            ),
        ],
        &ctx(9),
    )
    .await
    .unwrap();
    let ages: Vec<(i64, Option<i64>)> = conn(&url)
        .await
        .query("SELECT id, age FROM mirror.users ORDER BY id")
        .await
        .unwrap();
    assert_eq!(ages, vec![(1, Some(7)), (2, Some(7)), (3, Some(30))]);
    let wm: Option<Vec<u8>> = conn(&url)
        .await
        .query_first("SELECT watermark FROM deltaforge.deltaforge_progress WHERE sink = 'a'")
        .await
        .unwrap();
    assert_eq!(wm.as_deref(), Some(b"9".as_slice()));
    // v3 drops `born`; v4 widens `age`.
    s.send_batch_with_context(
        &[at("v3", json!({"id": 4, "email": "d", "age": 1}), None)],
        &ctx(10),
    )
    .await
    .unwrap();
    s.send_batch_with_context(
        &[at(
            "v4",
            json!({"id": 5, "email": "e", "age": 9_000_000_000i64}),
            None,
        )],
        &ctx(11),
    )
    .await
    .unwrap();
    let cols: Vec<(String, String)> = conn(&url)
        .await
        .query(
            "SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS \
             WHERE TABLE_SCHEMA = 'mirror' AND TABLE_NAME = 'users' ORDER BY ORDINAL_POSITION",
        )
        .await
        .unwrap();
    // MariaDB shows the display width of an integer type (`bigint(20)`).
    let cols: Vec<(String, String)> = cols
        .into_iter()
        .map(|(n, ty)| (n, ty.replace("bigint(20)", "bigint")))
        .collect();
    assert_eq!(
        cols,
        vec![
            ("id".into(), "bigint".into()),
            ("email".into(), "varchar(64)".into()),
            ("age".into(), "bigint".into()),
        ]
    );
    // v5 renames `email`: refused; the operator renames; the resume applies.
    let v5 = || at("v5", json!({"id": 6, "mail": "f", "age": 1}), None);
    let err = s
        .send_batch_with_context(&[v5()], &ctx(12))
        .await
        .unwrap_err();
    assert_eq!(reason(&err), Some(ReasonCode::TargetSchemaChange));
    conn(&url)
        .await
        .query_drop("ALTER TABLE mirror.users RENAME COLUMN email TO mail")
        .await
        .unwrap();
    s.send_batch_with_context(&[v5()], &ctx(12)).await.unwrap();
    let n: Option<i64> = conn(&url)
        .await
        .query_first("SELECT COUNT(*) FROM mirror.users")
        .await
        .unwrap();
    assert_eq!(n, Some(6));
}

/// A change inside one source transaction that also has rows of the old
/// version: a new nullable column without a default is exact there; a
/// column with a default is refused.
#[tokio::test]
#[ignore]
async fn a_change_inside_a_transaction_is_applied_only_when_exact() {
    let (_c, url) = start_mysql().await;
    case_a_change_inside_a_transaction_is_applied_only_when_exact(&url).await;
}

async fn case_a_change_inside_a_transaction_is_applied_only_when_exact(
    url: &str,
) {
    let url = url.to_string();
    let (s, _) = sink_with(&url, cfg(&url), versioned_resolver()).await;
    s.send_batch_with_context(
        &[at("v1", json!({"id": 1, "email": "a", "born": null}), None)],
        &ctx(1),
    )
    .await
    .unwrap();
    let err = s
        .send_batch_with_context(
            &[
                at("v1", json!({"id": 2, "email": "b", "born": null}), None),
                at(
                    "v2",
                    json!({"id": 3, "email": "c", "born": null, "age": 30}),
                    None,
                ),
            ],
            &ctx(2),
        )
        .await
        .unwrap_err();
    assert_eq!(reason(&err), Some(ReasonCode::TargetSchemaChange));
    let n: Option<i64> = conn(&url)
        .await
        .query_first("SELECT COUNT(*) FROM mirror.users")
        .await
        .unwrap();
    assert_eq!(n, Some(1));
    let (s, _) = sink_with(
        &url,
        {
            let mut c = cfg(&url);
            c.table = "other.${table}".into();
            c
        },
        versioned_resolver(),
    )
    .await;
    s.send_batch_with_context(
        &[at("v1", json!({"id": 1, "email": "a", "born": null}), None)],
        &ctx(3),
    )
    .await
    .unwrap();
    s.send_batch_with_context(
        &[
            at("v1", json!({"id": 2, "email": "b", "born": null}), None),
            at(
                "v6",
                json!({"id": 3, "email": "c", "born": null, "nick": "z"}),
                None,
            ),
        ],
        &ctx(4),
    )
    .await
    .unwrap();
    let nicks: Vec<(i64, Option<String>)> = conn(&url)
        .await
        .query("SELECT id, nick FROM other.users ORDER BY id")
        .await
        .unwrap();
    assert_eq!(nicks, vec![(1, None), (2, None), (3, Some("z".into()))]);
}

/// A batch cut in two whose second part fails: the retry does not write the
/// committed first part again (a table without a key would get its rows
/// twice).
#[tokio::test]
#[ignore]
async fn a_retry_after_a_cut_skips_the_committed_part() {
    let (_c, url) = start_mysql().await;
    case_a_retry_after_a_cut_skips_the_committed_part(&url).await;
}

async fn case_a_retry_after_a_cut_skips_the_committed_part(url: &str) {
    let url = url.to_string();
    let mut c = cfg(&url);
    c.keyless_full_row = vec!["app.users".into()];
    let (s, _) = sink_with(&url, c, versioned_resolver()).await;
    let batch = [
        at("k1", json!({"id": 1, "email": "a", "born": null}), Some(5)),
        at("k5", json!({"id": 2, "mail": "b", "age": 1}), None),
    ];
    let err = s
        .send_batch_with_context(&batch, &ctx(9))
        .await
        .unwrap_err();
    assert_eq!(reason(&err), Some(ReasonCode::TargetSchemaChange));
    conn(&url)
        .await
        .query_drop(
            "ALTER TABLE mirror.users RENAME COLUMN email TO mail, \
             DROP COLUMN born, ADD COLUMN age bigint",
        )
        .await
        .unwrap();
    s.send_batch_with_context(&batch, &ctx(9)).await.unwrap();
    let ids: Vec<i64> = conn(&url)
        .await
        .query("SELECT id FROM mirror.users ORDER BY id")
        .await
        .unwrap();
    assert_eq!(ids, vec![1, 2]);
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
        tables: vec!["app.users".to_string()].into(),
        resync: vec!["a".to_string()].into(),
    });
    c
}

fn read(id: i64, email: &str) -> Event {
    event(Op::Read, None, Some(row(id, email)))
}

async fn key_table_exists(url: &str) -> bool {
    let n: Option<i64> = conn(url)
        .await
        .query_first(
            "SELECT COUNT(*) FROM information_schema.TABLES \
             WHERE TABLE_SCHEMA = 'mirror' AND TABLE_NAME = 'users__df_resync'",
        )
        .await
        .unwrap();
    n == Some(1)
}

/// A target that drifted (a changed row, a missing row, an extra row) is
/// exact after a resync job; a row the stream writes during the job is
/// kept; the copy goes on after a restart.
#[tokio::test]
#[ignore]
async fn a_resync_makes_a_drifted_table_exact() {
    let (_c, url) = start_mysql().await;
    case_a_resync_makes_a_drifted_table_exact(&url).await;
}

async fn case_a_resync_makes_a_drifted_table_exact(url: &str) {
    let (s, _) = sink(url).await;
    s.send_batch_with_context(
        &[ins(1, "a@x"), ins(2, "b@x"), ins(3, "c@x")],
        &ctx(1),
    )
    .await
    .unwrap();
    let mut c = conn(url).await;
    c.query_drop("UPDATE mirror.users SET email = 'wrong' WHERE id = 2")
        .await
        .unwrap();
    c.query_drop("DELETE FROM mirror.users WHERE id = 3")
        .await
        .unwrap();
    c.query_drop("INSERT INTO mirror.users VALUES (9, 'extra', NULL)")
        .await
        .unwrap();
    s.send_batch_with_context(
        &[read(1, "a@x"), read(2, "b@x")],
        &job_ctx(2, 7, false, false),
    )
    .await
    .unwrap();
    assert!(key_table_exists(url).await);
    s.send_batch_with_context(&[ins(4, "d@x")], &job_ctx(3, 7, false, false))
        .await
        .unwrap();
    drop(s);
    let (s, _) = sink(url).await;
    s.send_batch_with_context(&[read(3, "c@x")], &job_ctx(4, 7, false, false))
        .await
        .unwrap();
    assert_eq!(rows(url).await.len(), 5);
    s.send_batch_with_context(&[], &job_ctx(5, 7, true, false))
        .await
        .unwrap();
    assert_eq!(
        rows(url).await,
        owned(&[(1, "a@x"), (2, "b@x"), (3, "c@x"), (4, "d@x")])
    );
    assert!(!key_table_exists(url).await);
}

/// A table with the key table's name but without this sink's resync
/// marker (another sink's, or the user's) is never written, swept with or
/// dropped: each resync step is refused and both tables stay as they were.
#[tokio::test]
#[ignore]
async fn a_foreign_table_with_the_key_table_name_is_never_used() {
    let (_c, url) = start_mysql().await;
    case_a_foreign_table_with_the_key_table_name_is_never_used(&url).await;
}

async fn case_a_foreign_table_with_the_key_table_name_is_never_used(url: &str) {
    let (s, _) = sink(url).await;
    s.send_batch_with_context(&[ins(1, "a@x"), ins(2, "b@x")], &ctx(1))
        .await
        .unwrap();
    drop(s);
    let mut c = conn(url).await;
    c.query_drop(
        "CREATE TABLE mirror.users__df_resync (id BIGINT PRIMARY KEY)",
    )
    .await
    .unwrap();
    c.query_drop("INSERT INTO mirror.users__df_resync VALUES (42)")
        .await
        .unwrap();
    for comment in [
        "",
        "deltaforge-resync:p/b",
        "deltaforge:p/a",
        "deltaforge:p/a resync",
    ] {
        c.query_drop(format!(
            "ALTER TABLE mirror.users__df_resync COMMENT = '{comment}'"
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
            let (s, _) = sink(url).await;
            let err =
                s.send_batch_with_context(&batch, &job).await.unwrap_err();
            assert!(
                err.to_string().contains("not this sink's resync key table"),
                "{comment:?} step {n}: {err}"
            );
        }
        assert!(key_table_exists(url).await, "{comment:?}");
        let kept: Vec<i64> = c
            .query("SELECT id FROM mirror.users__df_resync")
            .await
            .unwrap();
        assert_eq!(kept, vec![42], "{comment:?}");
        assert_eq!(rows(url).await.len(), 2, "{comment:?}");
    }
}

/// A cancelled job sweeps nothing; the key table is dropped.
#[tokio::test]
#[ignore]
async fn a_cancelled_resync_deletes_nothing() {
    let (_c, url) = start_mysql().await;
    case_a_cancelled_resync_deletes_nothing(&url).await;
}

async fn case_a_cancelled_resync_deletes_nothing(url: &str) {
    let (s, _) = sink(url).await;
    s.send_batch_with_context(&[ins(1, "a@x"), ins(2, "b@x")], &ctx(1))
        .await
        .unwrap();
    s.send_batch_with_context(&[read(1, "a@x")], &job_ctx(2, 7, false, false))
        .await
        .unwrap();
    s.send_batch_with_context(&[], &job_ctx(3, 7, true, true))
        .await
        .unwrap();
    assert_eq!(rows(url).await.len(), 2);
    assert!(!key_table_exists(url).await);
}

/// A job that copied no row empties the target table at its done mark; a
/// sink not named in the job ignores it; a keyless table is never
/// resynced.
#[tokio::test]
#[ignore]
async fn a_resync_of_an_empty_source_table_empties_the_target() {
    let (_c, url) = start_mysql().await;
    case_a_resync_of_an_empty_source_table_empties_the_target(&url).await;
}

async fn case_a_resync_of_an_empty_source_table_empties_the_target(url: &str) {
    let (s, _) = sink(url).await;
    s.send_batch_with_context(&[ins(1, "a@x")], &ctx(1))
        .await
        .unwrap();
    let mut other = job_ctx(2, 7, true, false);
    other.job.as_mut().unwrap().resync =
        vec!["someone-else".to_string()].into();
    s.send_batch_with_context(&[], &other).await.unwrap();
    assert_eq!(rows(url).await.len(), 1);
    s.send_batch_with_context(&[], &job_ctx(3, 8, true, false))
        .await
        .unwrap();
    assert!(rows(url).await.is_empty());
    drop(s);
    let mut c = cfg(url);
    c.keyless_full_row = vec!["app.users".into()];
    c.table = "other.${table}".into();
    let (s, _) = sink_with(url, c, resolver(false)).await;
    let err = s
        .send_batch_with_context(
            &[read(1, "a@x")],
            &job_ctx(4, 9, false, false),
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("cannot be resynced"), "{err}");
}

/// Drops what a case wrote, for the next case on the same server.
async fn reset(url: &str) {
    let mut c = conn(url).await;
    for db in ["mirror", "other", "deltaforge"] {
        c.query_drop(format!("DROP DATABASE IF EXISTS {db}"))
            .await
            .unwrap();
    }
}

async fn start_mariadb(
    tag: &str,
) -> (testcontainers::ContainerAsync<GenericImage>, String) {
    let c = GenericImage::new("mariadb", tag)
        // The init script first runs a temporary server without TCP
        // (`port: 0`) that logs the same readiness line.
        .with_wait_for(WaitFor::message_on_stderr(
            "port: 3306  mariadb.org binary distribution",
        ))
        .with_mapped_port(0, 3306.tcp())
        .with_env_var("MARIADB_ROOT_PASSWORD", PW)
        .gate_owned()
        .start()
        .await
        .expect("start mariadb");
    let port = c.get_host_port_ipv4(3306).await.unwrap();
    (c, format!("mysql://root:{PW}@127.0.0.1:{port}/"))
}

/// The cases on MariaDB (the upsert with `VALUES()`, its catalog): the
/// oldest supported release and a current one.
async fn mariadb_cases(tag: &str) {
    let (_c, url) = start_mariadb(tag).await;
    macro_rules! case {
        ($f:ident) => {
            reset(&url).await;
            eprintln!("mariadb {tag}: {}", stringify!($f));
            $f(&url).await;
        };
    }
    case!(case_the_target_follows_changes_and_keeps_source_types);
    case!(case_a_restart_skips_what_the_target_committed_and_a_takeover_fences);
    case!(case_a_moved_unique_value_and_a_key_change_keep_the_source_order);
    case!(case_a_foreign_or_different_table_is_refused);
    case!(case_a_listed_keyless_table_changes_one_matching_row);
    case!(case_exact_schema_changes_are_applied_and_others_stop);
    case!(case_a_change_inside_a_transaction_is_applied_only_when_exact);
    case!(case_a_retry_after_a_cut_skips_the_committed_part);
    case!(case_a_resync_makes_a_drifted_table_exact);
    case!(case_a_cancelled_resync_deletes_nothing);
    case!(case_a_resync_of_an_empty_source_table_empties_the_target);
    case!(case_a_foreign_table_with_the_key_table_name_is_never_used);
}

#[tokio::test]
#[ignore]
async fn the_cases_pass_on_mariadb_10_6() {
    mariadb_cases("10.6").await;
}

#[tokio::test]
#[ignore]
async fn the_cases_pass_on_mariadb_11_4() {
    mariadb_cases("11.4").await;
}
