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
