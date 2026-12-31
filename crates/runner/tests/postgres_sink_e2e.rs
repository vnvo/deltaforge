//! A PostgreSQL source to a PostgreSQL target through a real pipeline
//! (PipelineManager, one PostgreSQL 17 container holding the source and the
//! target database).
//!
//! - Inserts, updates, deletes and a truncate at the source make the target
//!   table equal to the source table.
//! - After a stop and a resume, no row write is applied twice (a trigger in
//!   the target counts every write) and new changes continue.
//!
//! Run with:
//! ```bash
//! cargo test -p runner --test postgres_sink_e2e -- --include-ignored
//! ```

use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use gate_ownership::GateOwned;
use rest_api::PipelineController;
use runner::pipeline_manager::PipelineManager;
use storage::{ArcStorageBackend, MemoryStorageBackend};
use testcontainers::{
    ContainerAsync, GenericImage, ImageExt, core::WaitFor, runners::AsyncRunner,
};
use tokio::time::sleep;
use tokio_postgres::NoTls;

const PASS: &str = "pg";

async fn client(port: u16, db: &str) -> tokio_postgres::Client {
    let dsn = format!(
        "host=127.0.0.1 port={port} user=postgres password={PASS} dbname={db} sslmode=disable"
    );
    let (c, conn) = tokio_postgres::connect(&dsn, NoTls).await.unwrap();
    tokio::spawn(async move {
        conn.await.ok();
    });
    c
}

async fn start_postgres() -> (ContainerAsync<GenericImage>, u16) {
    let c = GenericImage::new("postgres", "17")
        .with_wait_for(WaitFor::message_on_stderr("database system is ready"))
        .with_env_var("POSTGRES_PASSWORD", PASS)
        .with_cmd(["postgres", "-c", "wal_level=logical"])
        .gate_owned()
        .start()
        .await
        .expect("start postgres");
    let port = c.get_host_port_ipv4(5432).await.expect("pg port");
    sleep(Duration::from_secs(3)).await;
    let admin = client(port, "postgres").await;
    for db in ["shop", "mirror"] {
        admin
            .execute(&format!("CREATE DATABASE {db}"), &[])
            .await
            .unwrap();
    }
    let src = client(port, "shop").await;
    src.batch_execute(
        "CREATE TABLE orders (id INT PRIMARY KEY, sku TEXT, qty BIGINT, at TIMESTAMPTZ);
         ALTER TABLE orders REPLICA IDENTITY FULL;
         CREATE PUBLICATION mirror_pub FOR TABLE orders;",
    )
    .await
    .unwrap();
    sources::postgres::postgres_publication::register(
        &src,
        &["mirror_pub".to_string()],
    )
    .await
    .unwrap();
    (c, port)
}

fn spec(port: u16) -> deltaforge_config::PipelineSpec {
    let yaml = format!(
        r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata:
  name: mirror
  tenant: acme
spec:
  source:
    type: postgres
    config:
      id: pg-src
      dsn: "host=127.0.0.1 port={port} user=postgres password={PASS} dbname=shop sslmode=disable"
      slot: mirror_slot
      publication: mirror_pub
      tables: [public.orders]
  processors: []
  sinks:
    - type: postgres
      config:
        id: replica
        dsn: "host=127.0.0.1 port={port} user=postgres password={PASS} dbname=mirror sslmode=disable"
        table: "${{schema}}.${{table}}"
  batch:
    max_events: 100
    max_ms: 50
"#
    );
    serde_yaml::from_str(&yaml).expect("pipeline spec")
}

async fn manager() -> PipelineManager {
    let backend: ArcStorageBackend = Arc::new(MemoryStorageBackend::new());
    PipelineManager::with_backend(backend).await.unwrap()
}

async fn until_running(mgr: &PipelineManager) {
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let info = PipelineController::get(mgr, "mirror").await.unwrap();
        assert_ne!(info.status, "failed", "{:?}", info.incidents);
        if info.status == "running" {
            return;
        }
        assert!(Instant::now() < deadline, "not running: {}", info.status);
        sleep(Duration::from_millis(200)).await;
    }
}

type Row = (i32, Option<String>, Option<i64>, Option<String>);

async fn table(c: &tokio_postgres::Client) -> Vec<Row> {
    c.query(
        "SELECT id, sku, qty, to_char(at AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.US') \
         FROM public.orders ORDER BY id",
        &[],
    )
    .await
    .map(|rows| rows.iter().map(|r| (r.get(0), r.get(1), r.get(2), r.get(3))).collect())
    .unwrap_or_default()
}

/// Wait until the target table equals the source table.
async fn until_equal(
    mgr: &PipelineManager,
    src: &tokio_postgres::Client,
    dst: &tokio_postgres::Client,
) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let (s, d) = (table(src).await, table(dst).await);
        if s == d {
            return;
        }
        if Instant::now() >= deadline {
            let info = PipelineController::get(mgr, "mirror").await.unwrap();
            panic!(
                "source {s:?} target {d:?}; pipeline {} ops {:?} incidents {:?}",
                info.status,
                serde_json::to_string(&info.ops).unwrap_or_default(),
                serde_json::to_string(&info.incidents).unwrap_or_default()
            );
        }
        sleep(Duration::from_millis(200)).await;
    }
}

/// Row writes counted by the target's trigger.
async fn writes(c: &tokio_postgres::Client) -> i64 {
    c.query_one("SELECT n FROM writes", &[])
        .await
        .unwrap()
        .get(0)
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires docker"]
async fn the_target_table_follows_the_source_exactly_once() -> Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("warn,sinks=info")
        .with_test_writer()
        .try_init();
    let (_pg, port) = start_postgres().await;
    let src = client(port, "shop").await;
    let dst = client(port, "mirror").await;
    let mgr = manager().await;
    mgr.start_pipeline(spec(port)).await?;
    until_running(&mgr).await;

    src.batch_execute(
        "INSERT INTO orders VALUES (1, 'a', 10, '2026-01-02 03:04:05.123456+00'),
                                   (2, 'b', 9007199254740993, NULL),
                                   (3, 'c', NULL, now());
         BEGIN; UPDATE orders SET sku = 'b2' WHERE id = 2;
                DELETE FROM orders WHERE id = 3; COMMIT;
         UPDATE orders SET id = 7 WHERE id = 1;",
    )
    .await?;
    until_equal(&mgr, &src, &dst).await;

    // Count every row write in the target from here on.
    dst.batch_execute(
        "CREATE TABLE writes (n bigint NOT NULL);
         INSERT INTO writes VALUES (0);
         CREATE FUNCTION count_write() RETURNS trigger AS $$
           BEGIN UPDATE writes SET n = n + 1; RETURN NULL; END $$ LANGUAGE plpgsql;
         CREATE TRIGGER count_write AFTER INSERT OR UPDATE OR DELETE ON public.orders
           FOR EACH ROW EXECUTE FUNCTION count_write();",
    )
    .await?;
    src.batch_execute("INSERT INTO orders VALUES (10, 'x', 1, NULL)")
        .await?;
    until_equal(&mgr, &src, &dst).await;
    assert_eq!(writes(&dst).await, 1);

    // A stop and a resume apply nothing twice.
    PipelineController::stop(&mgr, "mirror").await?;
    sleep(Duration::from_secs(1)).await;
    PipelineController::resume(&mgr, "mirror").await?;
    until_running(&mgr).await;
    src.batch_execute("UPDATE orders SET qty = 2 WHERE id = 10")
        .await?;
    until_equal(&mgr, &src, &dst).await;
    assert_eq!(writes(&dst).await, 2, "one write per source change");

    // A truncate empties the target table.
    src.batch_execute("TRUNCATE orders").await?;
    until_equal(&mgr, &src, &dst).await;

    // The progress row holds the committed position.
    let progress: i64 = dst
        .query_one(
            "SELECT count(*) FROM public.deltaforge_progress \
             WHERE pipeline = 'mirror' AND sink = 'replica' AND checkpoint IS NOT NULL",
            &[],
        )
        .await?
        .get(0);
    assert_eq!(progress, 1);
    mgr.delete("mirror").await?;
    Ok(())
}

async fn start_mysql() -> (ContainerAsync<GenericImage>, String) {
    let c = GenericImage::new("mysql", "8.4")
        // The init script first runs a temporary server without TCP that
        // logs the same readiness line; only the real server listens on 3306.
        .with_wait_for(WaitFor::message_on_stderr(
            "port: 3306  MySQL Community Server",
        ))
        .with_env_var("MYSQL_ROOT_PASSWORD", PASS)
        .with_cmd(vec![
            "--server-id=71",
            "--log-bin=mysql-bin",
            "--binlog-format=ROW",
            "--binlog-row-image=FULL",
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
        format!("mysql://root:{PASS}@127.0.0.1:{port}/?ssl-mode=DISABLED"),
    )
}

async fn mysql(dsn: &str, stmts: &[&str]) {
    use mysql_async::prelude::Queryable;
    let mut c =
        mysql_async::Conn::new(sources::mysql::connect_opts(dsn).unwrap())
            .await
            .unwrap();
    for s in stmts {
        c.query_drop(*s)
            .await
            .unwrap_or_else(|e| panic!("{s}: {e}"));
    }
    c.disconnect().await.ok();
}

fn mysql_spec(
    mysql_dsn: &str,
    pg_port: u16,
) -> deltaforge_config::PipelineSpec {
    let yaml = format!(
        r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata:
  name: mysql-mirror
  tenant: acme
spec:
  source:
    type: mysql
    config:
      id: my-src
      dsn: "{mysql_dsn}"
      tables: [shop.items]
  processors: []
  sinks:
    - type: postgres
      config:
        id: replica
        dsn: "host=127.0.0.1 port={pg_port} user=postgres password={PASS} dbname=mirror sslmode=disable"
        table: "${{schema}}.${{table}}"
  batch:
    max_events: 100
    max_ms: 50
"#
    );
    serde_yaml::from_str(&yaml).expect("pipeline spec")
}

async fn until_rows(
    mgr: &PipelineManager,
    pipeline: &str,
    dst: &tokio_postgres::Client,
    sql: &str,
    want: &[Vec<Option<String>>],
) {
    let deadline = Instant::now() + Duration::from_secs(90);
    loop {
        let got: Vec<Vec<Option<String>>> = dst
            .query(sql, &[])
            .await
            .map(|rows| {
                rows.iter()
                    .map(|r| {
                        (0..r.len())
                            .map(|i| r.get::<_, Option<String>>(i))
                            .collect()
                    })
                    .collect()
            })
            .unwrap_or_default();
        if got == want {
            return;
        }
        if Instant::now() >= deadline {
            let info = PipelineController::get(mgr, pipeline).await.unwrap();
            panic!(
                "target {got:?}, want {want:?}; pipeline {} incidents {}",
                info.status,
                serde_json::to_string(&info.incidents).unwrap_or_default()
            );
        }
        sleep(Duration::from_millis(200)).await;
    }
}

fn row(cols: &[Option<&str>]) -> Vec<Option<String>> {
    cols.iter().map(|c| c.map(str::to_string)).collect()
}

/// A MySQL table into PostgreSQL: MySQL types map to target types that hold
/// them exactly; inserts, updates, deletes, a key change, an added column
/// with a constant default (existing rows get it) and a truncate.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires docker"]
async fn a_mysql_table_follows_into_postgres() -> Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("warn,sinks=info")
        .with_test_writer()
        .try_init();
    let (_my, my_dsn) = start_mysql().await;
    let (_pg, pg_port) = start_postgres().await;
    mysql(
        &my_dsn,
        &[
            "CREATE DATABASE shop",
            "CREATE TABLE shop.items (
                id INT UNSIGNED PRIMARY KEY,
                big BIGINT UNSIGNED,
                dur TIME,
                yr YEAR,
                kind ENUM('a','b'),
                tags SET('x','y','z'),
                doc JSON,
                raw VARBINARY(8),
                at DATETIME(3),
                ts TIMESTAMP(6) NULL,
                price DECIMAL(10,2),
                note TEXT)",
        ],
    )
    .await;
    let mgr = manager().await;
    mgr.start_pipeline(mysql_spec(&my_dsn, pg_port)).await?;
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let info = PipelineController::get(&mgr, "mysql-mirror").await.unwrap();
        assert_ne!(info.status, "failed", "{:?}", info.incidents);
        if info.status == "running" {
            break;
        }
        assert!(Instant::now() < deadline, "not running: {}", info.status);
        sleep(Duration::from_millis(200)).await;
    }
    mysql(
        &my_dsn,
        &[
            "INSERT INTO shop.items VALUES
               (1, 18446744073709551615, '-838:59:59', 2024, 'b', 'x,z',
                '{\"k\": [1, 2]}', X'00ff', '2026-01-02 03:04:05.123',
                '2026-01-02 03:04:05.123456', 12.34, 'one'),
               (2, 0, '12:00:00', 1999, 'a', '', 'null', X'', NULL, NULL, -0.50, NULL),
               (3, 1, '00:00:01', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 'gone')",
            "UPDATE shop.items SET note = 'two' WHERE id = 2",
            "DELETE FROM shop.items WHERE id = 3",
            "UPDATE shop.items SET id = 7 WHERE id = 2",
        ],
    )
    .await;
    let dst = client(pg_port, "mirror").await;
    let q = "SELECT id::text, big::text, dur::text, yr::text, kind, tags, doc::text, \
             encode(raw, 'hex'), to_char(at, 'YYYY-MM-DD HH24:MI:SS.MS'), \
             to_char(ts AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.US'), price::text, note \
             FROM shop.items ORDER BY id";
    until_rows(
        &mgr,
        "mysql-mirror",
        &dst,
        q,
        &[
            row(&[
                Some("1"),
                Some("18446744073709551615"),
                Some("-838:59:59"),
                Some("2024"),
                Some("b"),
                Some("x,z"),
                Some("{\"k\": [1, 2]}"),
                Some("00ff"),
                Some("2026-01-02 03:04:05.123"),
                Some("2026-01-02 03:04:05.123456"),
                Some("12.34"),
                Some("one"),
            ]),
            row(&[
                Some("7"),
                Some("0"),
                Some("12:00:00"),
                Some("1999"),
                Some("a"),
                Some(""),
                Some("null"),
                Some(""),
                None,
                None,
                Some("-0.50"),
                Some("two"),
            ]),
        ],
    )
    .await;

    // An added column with a constant default: existing rows get it.
    mysql(
        &my_dsn,
        &[
            "ALTER TABLE shop.items ADD COLUMN qty INT NOT NULL DEFAULT 5",
            "INSERT INTO shop.items (id, qty) VALUES (9, 1)",
        ],
    )
    .await;
    until_rows(
        &mgr,
        "mysql-mirror",
        &dst,
        "SELECT id::text, qty::text FROM shop.items ORDER BY id",
        &[
            row(&[Some("1"), Some("5")]),
            row(&[Some("7"), Some("5")]),
            row(&[Some("9"), Some("1")]),
        ],
    )
    .await;

    mysql(&my_dsn, &["TRUNCATE TABLE shop.items"]).await;
    until_rows(
        &mgr,
        "mysql-mirror",
        &dst,
        "SELECT id::text FROM shop.items",
        &[],
    )
    .await;
    mgr.delete("mysql-mirror").await?;
    Ok(())
}

/// A target table drifted by hand (a wrong value, a missing row, an extra
/// row) is exact again after a table job with `resync`, while the pipeline
/// keeps streaming; a resync naming a sink the pipeline does not have is
/// refused.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires docker"]
async fn a_resync_job_makes_a_drifted_target_exact() -> Result<()> {
    let (_pg, port) = start_postgres().await;
    let src = client(port, "shop").await;
    let dst = client(port, "mirror").await;
    let mgr = manager().await;
    mgr.start_pipeline(spec(port)).await?;
    until_running(&mgr).await;
    src.batch_execute(
        "INSERT INTO orders VALUES (1, 'a', 1, NULL), (2, 'b', 2, NULL), (3, 'c', 3, NULL)",
    )
    .await?;
    until_equal(&mgr, &src, &dst).await;
    dst.batch_execute(
        "UPDATE public.orders SET sku = 'wrong' WHERE id = 2;
         DELETE FROM public.orders WHERE id = 3;
         INSERT INTO public.orders VALUES (9, 'extra', 9, NULL)",
    )
    .await?;
    let refused = PipelineController::snapshot_job_create(
        &mgr,
        "mirror",
        "pg-src",
        rest_api::pipelines::SnapshotJobRequest {
            tables: vec!["public.orders".into()],
            request_id: None,
            resync: vec!["nope".into()],
        },
    )
    .await;
    assert!(
        matches!(refused, Err(rest_api::PipelineAPIError::BadRequest(_))),
        "{refused:?}"
    );
    PipelineController::snapshot_job_create(
        &mgr,
        "mirror",
        "pg-src",
        rest_api::pipelines::SnapshotJobRequest {
            tables: vec!["public.orders".into()],
            request_id: None,
            resync: vec!["replica".into()],
        },
    )
    .await?;
    // The stream keeps going during the job.
    src.batch_execute("INSERT INTO orders VALUES (4, 'd', 4, NULL)")
        .await?;
    until_equal(&mgr, &src, &dst).await;
    let leftover: bool = dst
        .query_one(
            "SELECT to_regclass('public.orders__df_resync') IS NOT NULL",
            &[],
        )
        .await?
        .get(0);
    assert!(!leftover, "the key table is dropped");
    mgr.delete("mirror").await?;
    Ok(())
}

/// Rows that exist before the start are copied by an initial snapshot (a
/// generation start barrier reaches the sink), then changes stream.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires docker"]
async fn an_initial_snapshot_follows_into_the_target() -> Result<()> {
    let (_pg, port) = start_postgres().await;
    let src = client(port, "shop").await;
    let dst = client(port, "mirror").await;
    src.batch_execute(
        "INSERT INTO orders VALUES (1, 'a', 1, NULL), (2, 'b', 2, NULL), (3, 'c', 3, NULL)",
    )
    .await?;
    let mut s = spec(port);
    if let deltaforge_config::SourceCfg::Postgres(c) = &mut s.spec.source {
        c.snapshot = deltaforge_config::SnapshotCfg {
            mode: deltaforge_config::SnapshotMode::Initial,
            ..Default::default()
        };
    }
    let mgr = manager().await;
    mgr.start_pipeline(s).await?;
    until_running(&mgr).await;
    until_equal(&mgr, &src, &dst).await;
    src.batch_execute("INSERT INTO orders VALUES (4, 'd', 4, NULL)")
        .await?;
    until_equal(&mgr, &src, &dst).await;
    mgr.delete("mirror").await?;
    Ok(())
}
