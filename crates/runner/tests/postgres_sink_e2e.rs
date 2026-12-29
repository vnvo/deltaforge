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
