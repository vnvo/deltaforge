//! MySQL and PostgreSQL sources into a MySQL target through a real pipeline
//! (PipelineManager, MySQL 8.4 and PostgreSQL 17 containers).
//!
//! Run with:
//! ```bash
//! cargo test -p runner --test mysql_sink_e2e -- --include-ignored
//! ```

use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use gate_ownership::GateOwned;
use mysql_async::prelude::Queryable;
use rest_api::PipelineController;
use runner::pipeline_manager::PipelineManager;
use storage::{ArcStorageBackend, MemoryStorageBackend};
use testcontainers::{
    ContainerAsync, GenericImage, ImageExt, core::WaitFor, runners::AsyncRunner,
};
use tokio::time::sleep;
use tokio_postgres::NoTls;

const PW: &str = "pw";

async fn start_mysql() -> (ContainerAsync<GenericImage>, String) {
    let c = GenericImage::new("mysql", "8.4")
        .with_wait_for(WaitFor::message_on_stderr(
            "port: 3306  MySQL Community Server",
        ))
        .with_env_var("MYSQL_ROOT_PASSWORD", PW)
        .with_cmd(vec![
            "--server-id=81",
            "--log-bin=mysql-bin",
            "--binlog-format=ROW",
            "--binlog-row-image=FULL",
            // A schema change needs the column names in the binlog.
            "--binlog-row-metadata=FULL",
            "--gtid-mode=ON",
            "--enforce-gtid-consistency=ON",
        ])
        .gate_owned()
        .start()
        .await
        .expect("start mysql");
    let port = c.get_host_port_ipv4(3306).await.unwrap();
    (
        c,
        format!("mysql://root:{PW}@127.0.0.1:{port}/?ssl-mode=DISABLED"),
    )
}

async fn my(dsn: &str) -> mysql_async::Conn {
    mysql_async::Conn::new(sources::mysql::connect_opts(dsn).unwrap())
        .await
        .unwrap()
}

async fn exec(dsn: &str, stmts: &[&str]) {
    let mut c = my(dsn).await;
    for s in stmts {
        c.query_drop(*s)
            .await
            .unwrap_or_else(|e| panic!("{s}: {e}"));
    }
}

async fn manager() -> PipelineManager {
    let backend: ArcStorageBackend = Arc::new(MemoryStorageBackend::new());
    PipelineManager::with_backend(backend).await.unwrap()
}

async fn until_running(mgr: &PipelineManager, name: &str) {
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let info = PipelineController::get(mgr, name).await.unwrap();
        assert_ne!(info.status, "failed", "{:?}", info.incidents);
        if info.status == "running" {
            return;
        }
        assert!(Instant::now() < deadline, "not running: {}", info.status);
        sleep(Duration::from_millis(200)).await;
    }
}

type Rows = Vec<Vec<Option<String>>>;

async fn query(dsn: &str, sql: &str) -> Rows {
    let mut c = my(dsn).await;
    let rows: Vec<mysql_async::Row> = c.query(sql).await.unwrap_or_default();
    rows.into_iter()
        .map(|r| {
            (0..r.len())
                .map(|i| r.get::<Option<String>, _>(i).flatten())
                .collect()
        })
        .collect()
}

/// Wait until `sql` on the target gives `want` (or, with `same`, what
/// `sql` gives on the source tables).
async fn until(
    mgr: &PipelineManager,
    name: &str,
    dsn: &str,
    sql: &str,
    want: impl Fn() -> Rows,
) {
    let deadline = Instant::now() + Duration::from_secs(90);
    loop {
        let (got, want) = (query(dsn, sql).await, want());
        if got == want {
            return;
        }
        if Instant::now() >= deadline {
            let info = PipelineController::get(mgr, name).await.unwrap();
            panic!(
                "target {got:?}, want {want:?}; pipeline {} incidents {}",
                info.status,
                serde_json::to_string(&info.incidents).unwrap_or_default()
            );
        }
        sleep(Duration::from_millis(200)).await;
    }
}

fn spec(
    name: &str,
    source: &str,
    mysql_dsn: &str,
) -> deltaforge_config::PipelineSpec {
    let yaml = format!(
        r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata:
  name: {name}
  tenant: acme
spec:
  source:
{source}
  processors: []
  sinks:
    - type: mysql
      config:
        id: replica
        dsn: "{mysql_dsn}"
        table: "mirror.${{table}}"
  batch:
    max_events: 100
    max_ms: 50
"#
    );
    serde_yaml::from_str(&yaml).expect("pipeline spec")
}

const MY_COLS: &str = "CAST(id AS CHAR), CAST(price AS CHAR), kind, tags, CAST(doc AS CHAR), \
     CAST(at AS CHAR), CAST(born AS CHAR), note";

/// MySQL to MySQL: the target table has the source's types and equals the
/// source table after inserts, updates, deletes, a key change, a zero date
/// and a truncate.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires docker"]
async fn a_mysql_table_follows_into_mysql() -> Result<()> {
    let (_c, dsn) = start_mysql().await;
    exec(
        &dsn,
        &[
            "CREATE DATABASE shop",
            "CREATE TABLE shop.items (id INT UNSIGNED PRIMARY KEY, price DECIMAL(10,2), \
             kind ENUM('a','b'), tags SET('x','y'), doc JSON, at DATETIME(3), born DATE, note TEXT)",
        ],
    )
    .await;
    let source = format!(
        "    type: mysql\n    config:\n      id: my-src\n      dsn: \"{dsn}\"\n      tables: [shop.items]"
    );
    let mgr = manager().await;
    mgr.start_pipeline(spec("mm", &source, &dsn)).await?;
    until_running(&mgr, "mm").await;
    exec(
        &dsn,
        &[
            "SET SESSION sql_mode = ''",
            "INSERT INTO shop.items VALUES (1, 12.34, 'b', 'x,y', '{\"k\": 1}', \
             '2026-01-02 03:04:05.123', '2024-00-00', 'one'), \
             (2, -0.50, 'a', '', 'null', NULL, NULL, NULL), (3, 1, NULL, NULL, NULL, NULL, NULL, 'gone')",
            "UPDATE shop.items SET note = 'two' WHERE id = 2",
            "DELETE FROM shop.items WHERE id = 3",
            "UPDATE shop.items SET id = 7 WHERE id = 2",
        ],
    )
    .await;
    let src = query(
        &dsn,
        &format!("SELECT {MY_COLS} FROM shop.items ORDER BY id"),
    )
    .await;
    assert_eq!(src.len(), 2);
    until(
        &mgr,
        "mm",
        &dsn,
        &format!("SELECT {MY_COLS} FROM mirror.items ORDER BY id"),
        || src.clone(),
    )
    .await;
    let types = query(
        &dsn,
        "SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS \
         WHERE TABLE_SCHEMA = 'mirror' AND TABLE_NAME = 'items' AND COLUMN_NAME IN ('price', 'kind') \
         ORDER BY COLUMN_NAME",
    )
    .await;
    assert_eq!(
        types,
        vec![
            vec![Some("kind".into()), Some("enum('a','b')".into())],
            vec![Some("price".into()), Some("decimal(10,2)".into())],
        ]
    );
    exec(&dsn, &["TRUNCATE TABLE shop.items"]).await;
    until(&mgr, "mm", &dsn, "SELECT id FROM mirror.items", Vec::new).await;
    mgr.delete("mm").await?;
    Ok(())
}

/// PostgreSQL to MySQL: the decided mappings (uuid as CHAR(36),
/// timestamptz as its UTC DATETIME, numeric with its precision, an array as
/// JSON) carry the values exactly.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires docker"]
async fn a_postgres_table_follows_into_mysql() -> Result<()> {
    let (_my, my_dsn) = start_mysql().await;
    let pg = GenericImage::new("postgres", "17")
        .with_wait_for(WaitFor::message_on_stderr("database system is ready"))
        .with_env_var("POSTGRES_PASSWORD", PW)
        .with_cmd(["postgres", "-c", "wal_level=logical"])
        .gate_owned()
        .start()
        .await
        .expect("start postgres");
    let port = pg.get_host_port_ipv4(5432).await.unwrap();
    sleep(Duration::from_secs(3)).await;
    let pg_dsn = format!(
        "host=127.0.0.1 port={port} user=postgres password={PW} dbname=postgres sslmode=disable"
    );
    let (c, conn) = tokio_postgres::connect(&pg_dsn, NoTls).await?;
    tokio::spawn(conn);
    c.batch_execute(
        "CREATE TABLE items (id uuid PRIMARY KEY, at timestamptz(6), price numeric(10,2), \
         ok boolean, doc jsonb, note text, nums int[]);
         ALTER TABLE items REPLICA IDENTITY FULL;
         CREATE TABLE codes (k text PRIMARY KEY);
         ALTER TABLE codes REPLICA IDENTITY FULL;
         CREATE PUBLICATION mpub FOR TABLE items, codes;",
    )
    .await?;
    sources::postgres::postgres_publication::register(
        &c,
        &["mpub".to_string()],
    )
    .await?;
    let source = format!(
        "    type: postgres\n    config:\n      id: pg-src\n      dsn: \"{pg_dsn}\"\n      slot: mslot\n      publication: mpub\n      tables: [public.items, public.codes]"
    );
    let mgr = manager().await;
    mgr.start_pipeline(spec("pm", &source, &my_dsn)).await?;
    until_running(&mgr, "pm").await;
    c.batch_execute(
        "INSERT INTO items VALUES ('11111111-1111-1111-1111-111111111111', \
         '2026-01-02 03:04:05.123456+02', 12.30, true, '{\"b\": 1, \"a\": [2]}', 'x', '{1,2,3}')",
    )
    .await?;
    let want = vec![vec![
        Some("11111111-1111-1111-1111-111111111111".to_string()),
        Some("2026-01-02 01:04:05.123456".to_string()),
        Some("12.30".to_string()),
        Some("1".to_string()),
        Some("{\"a\": [2], \"b\": 1}".to_string()),
        Some("x".to_string()),
        Some("[1, 2, 3]".to_string()),
    ]];
    until(
        &mgr,
        "pm",
        &my_dsn,
        "SELECT id, CAST(at AS CHAR), CAST(price AS CHAR), CAST(ok AS CHAR), CAST(doc AS CHAR), \
         note, CAST(nums AS CHAR) FROM mirror.items",
        || want.clone(),
    )
    .await;
    c.batch_execute("DELETE FROM items").await?;
    until(&mgr, "pm", &my_dsn, "SELECT id FROM mirror.items", Vec::new).await;
    // Text keys that differ in case or trailing spaces stay different rows.
    c.batch_execute("INSERT INTO codes VALUES ('A'), ('a'), ('a ')")
        .await?;
    until(
        &mgr,
        "pm",
        &my_dsn,
        "SELECT HEX(k) FROM mirror.codes ORDER BY k",
        || {
            ["41", "61", "6120"]
                .iter()
                .map(|h| vec![Some(h.to_string())])
                .collect()
        },
    )
    .await;
    mgr.delete("pm").await?;
    Ok(())
}

/// MySQL to MySQL through a schema change and a resync: a column added to
/// the source table (with a default) is added to the target, old rows get
/// the default; a target drifted by hand (a wrong value, a missing row, an
/// extra row) is exact again after a table job with `resync`, while the
/// pipeline keeps streaming; the key table is dropped.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires docker"]
async fn a_schema_change_and_a_resync_keep_the_target_exact() -> Result<()> {
    let (_c, dsn) = start_mysql().await;
    exec(
        &dsn,
        &[
            "CREATE DATABASE shop",
            "CREATE TABLE shop.items (id INT PRIMARY KEY, name VARCHAR(20))",
        ],
    )
    .await;
    let source = format!(
        "    type: mysql\n    config:\n      id: my-src\n      dsn: \"{dsn}\"\n      tables: [shop.items]"
    );
    let mgr = manager().await;
    mgr.start_pipeline(spec("rs", &source, &dsn)).await?;
    until_running(&mgr, "rs").await;
    exec(
        &dsn,
        &["INSERT INTO shop.items VALUES (1, 'a'), (2, 'b'), (3, 'c')"],
    )
    .await;
    // The source proves the table's schema at its first rows; the change
    // comes after that.
    until(
        &mgr,
        "rs",
        &dsn,
        "SELECT CAST(id AS CHAR) FROM mirror.items ORDER BY id",
        || (1..=3).map(|i| vec![Some(i.to_string())]).collect(),
    )
    .await;
    exec(
        &dsn,
        &[
            "ALTER TABLE shop.items ADD COLUMN qty INT NOT NULL DEFAULT 5",
            "INSERT INTO shop.items VALUES (4, 'd', 9)",
        ],
    )
    .await;
    let cols = "SELECT CAST(id AS CHAR), name, CAST(qty AS CHAR) FROM";
    let src = query(&dsn, &format!("{cols} shop.items ORDER BY id")).await;
    assert_eq!(src.len(), 4);
    let target = format!("{cols} mirror.items ORDER BY id");
    until(&mgr, "rs", &dsn, &target, || src.clone()).await;
    exec(
        &dsn,
        &[
            "UPDATE mirror.items SET name = 'wrong' WHERE id = 2",
            "DELETE FROM mirror.items WHERE id = 3",
            "INSERT INTO mirror.items VALUES (9, 'extra', 1)",
        ],
    )
    .await;
    PipelineController::snapshot_job_create(
        &mgr,
        "rs",
        "my-src",
        rest_api::pipelines::SnapshotJobRequest {
            tables: vec!["shop.items".into()],
            request_id: None,
            resync: vec!["replica".into()],
        },
    )
    .await?;
    // The stream keeps going during the job.
    exec(&dsn, &["INSERT INTO shop.items VALUES (5, 'e', 1)"]).await;
    let src = query(&dsn, &format!("{cols} shop.items ORDER BY id")).await;
    until(&mgr, "rs", &dsn, &target, || src.clone()).await;
    until(
        &mgr,
        "rs",
        &dsn,
        "SELECT TABLE_NAME FROM information_schema.TABLES \
         WHERE TABLE_SCHEMA = 'mirror' AND TABLE_NAME = 'items__df_resync'",
        Vec::new,
    )
    .await;
    mgr.delete("rs").await?;
    Ok(())
}
