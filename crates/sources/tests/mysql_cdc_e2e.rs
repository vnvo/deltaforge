//! End-to-end integration tests for MySQL CDC source.
//!
//! These tests require Docker and pull `mysql:8.4`.
//!
//! Run with:
//! ```bash
//! cargo test -p sources --test mysql_cdc_e2e -- --include-ignored --nocapture --test-threads=1
//! ```

use anyhow::Result;
use checkpoints::{CheckpointStore, CheckpointStoreExt, MemCheckpointStore};
use common::AllowList;
use ctor::dtor;
use deltaforge_config::SnapshotCfg;
use deltaforge_core::{
    BatchContext, Event, Op, Source, SourceHandle, SourceItem,
};
use mysql_async::prelude::Queryable;
use schema_registry::SourceSchema;
use sources::MySqlCheckpoint;
use sources::SourceSchemaLoader;
use sources::mysql::{MySqlSchemaLoader, MySqlSource, mysql_row_event_id};
use std::sync::Arc;
use std::time::Instant;
use tokio::{
    sync::mpsc,
    time::{Duration, sleep, timeout},
};
use tracing::{debug, info, warn};

mod test_common;
use test_common::{MYSQL_CDC_USER, make_registry, mysql_drop_db, mysql_setup};

use crate::test_common::make_storage_backend;

#[dtor]
fn cleanup() {
    // Force container cleanup on process exit
    if let Some(container) = test_common::MYSQL_CONTAINER.get() {
        std::process::Command::new("docker")
            .args(["rm", "-f", container.0.id()])
            .output()
            .ok();
    }
}

/// Collect events until condition is met or timeout.
async fn collect_events_until<F>(
    rx: &mut mpsc::Receiver<SourceItem>,
    timeout_duration: Duration,
    mut condition: F,
) -> Vec<Event>
where
    F: FnMut(&[Event]) -> bool,
{
    let deadline = Instant::now() + timeout_duration;
    let mut events = Vec::new();

    while Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(Instant::now());
        match timeout(remaining, rx.recv()).await {
            Ok(Some(SourceItem::Event(e))) => {
                debug!(op = ?e.op, table = %e.source.full_table_name(), "received event");
                events.push(*e);
                if condition(&events) {
                    break;
                }
            }
            Ok(Some(SourceItem::TxBegin { .. })) => continue,
            Ok(Some(SourceItem::TxCommit { .. })) => continue,
            Ok(Some(SourceItem::Boundary { .. })) => continue,
            Ok(Some(SourceItem::Barrier { .. })) => continue,
            Ok(Some(SourceItem::TxAbort { .. })) => continue,
            Ok(None) | Err(_) => break,
        }
    }

    events
}

/// Helper to check if event has a specific id.
fn event_has_id(e: &Event, id: i64) -> bool {
    e.after
        .as_ref()
        .map(test_common::row_view)
        .and_then(|v| v.get("id").cloned())
        .and_then(|v| v.as_i64())
        == Some(id)
        || e.before
            .as_ref()
            .map(test_common::row_view)
            .and_then(|v| v.get("id").cloned())
            .and_then(|v| v.as_i64())
            == Some(id)
}

/// Wait for source to be ready and verify it's running.
async fn wait_for_source_ready(
    handle: &SourceHandle,
    timeout: Duration,
) -> Result<()> {
    let deadline = Instant::now() + timeout;

    while Instant::now() < deadline {
        if handle.join.is_finished() {
            // Task died - this is a problem
            return Err(anyhow::anyhow!(
                "Source task died before becoming ready"
            ));
        }

        // Could also check for specific ready signal here
        sleep(Duration::from_millis(200)).await;
    }

    Ok(())
}

// =============================================================================
// Test Helpers
// =============================================================================

/// Build a MySqlSource with constant defaults (tenant=acme, pipeline=test,
/// fresh InMemoryRegistry). `id` is also used as the checkpoint key suffix.
async fn make_source(
    id: &str,
    dsn: &str,
    tables: Vec<String>,
    outbox_tables: AllowList,
) -> MySqlSource {
    let shared_store = make_storage_backend().await;
    MySqlSource {
        id: id.into(),
        dsn: dsn.to_string().into(),
        tables,
        tenant: "acme".into(),
        pipeline: "test".to_string(),
        registry: test_common::registry_on(&shared_store).await,
        registry_scope: sources::registry_scope::SharedRegistryScope::default(),
        outbox_tables,
        snapshot_cfg: SnapshotCfg::default(),
        backend: shared_store.clone(),
        on_schema_drift: deltaforge_config::OnSchemaDrift::Adapt,
        table_options: Default::default(),
        rotation: None,
        snapshot_cohort: Default::default(),
        proofs: Default::default(),
        type_mapping: deltaforge_core::TypeMapping::V2,
        decode_workers: None,
        selection_cache_bytes: None,
    }
}

/// Start a source with a fresh checkpoint store, wait for ready, then warm up
/// for 3 seconds. Returns (rx, handle).
async fn start_source(
    src: MySqlSource,
) -> Result<(mpsc::Receiver<SourceItem>, SourceHandle)> {
    let ckpt_store: Arc<dyn CheckpointStore> =
        Arc::new(MemCheckpointStore::new()?);
    let (tx, rx) = test_common::acked_channel(&src, &ckpt_store, &src.id, 128);
    let handle = src.run(tx, ckpt_store).await;
    wait_for_source_ready(&handle, Duration::from_secs(10)).await?;
    sleep(Duration::from_secs(3)).await;
    Ok((rx, handle))
}

// =============================================================================
// Tests
// =============================================================================

/// Concurrent first uses of one table share one live load (single-flight),
/// and a reload refreshes only the tables in use, never enumerating the
/// catalog.
#[tokio::test]
#[ignore = "requires docker"]
async fn mysql_loader_loads_once_and_reloads_only_tables_in_use() -> Result<()>
{
    let (db_name, pool, dsn) = mysql_setup("singleflight").await?;
    let mut conn = pool.get_conn().await?;
    for t in ["used", "idle_a", "idle_b"] {
        conn.query_drop(format!(
            "CREATE TABLE {db_name}.{t} (id INT PRIMARY KEY)"
        ))
        .await?;
    }
    let scope = sources::registry_scope::SharedRegistryScope::new("test");
    sources::mysql::establish_registry_scope(
        &dsn,
        &make_storage_backend().await,
        &scope,
        "acme",
        "test",
    )
    .await?;
    let loader = MySqlSchemaLoader::new(
        &dsn,
        make_registry().await,
        "acme",
        "acme",
        scope,
    );

    let loads: Vec<_> = (0..16)
        .map(|_| {
            let (loader, db) = (loader.clone(), db_name.clone());
            tokio::spawn(async move { loader.load_schema(&db, "used").await })
        })
        .collect();
    let mut versions = std::collections::BTreeSet::new();
    for load in loads {
        versions.insert(load.await??.registry_version);
    }
    assert_eq!(versions.len(), 1);
    assert_eq!(loader.live_fetch_count(), 1, "one load for 16 first uses");

    let reloaded = loader.reload_all(&[format!("{db_name}.*")]).await?;
    assert_eq!(reloaded, [(db_name.clone(), "used".to_string())]);
    assert_eq!(loader.live_fetch_count(), 2, "only the table in use");

    mysql_drop_db(&pool, &db_name).await;
    Ok(())
}

/// With a cache smaller than the working set, an evicted table comes back
/// as exactly the version it resolved to (rebuilt from durable history, no
/// live read), even after the live table changed; only an explicit reload
/// resolves it again.
#[tokio::test]
#[ignore = "requires docker"]
async fn mysql_evicted_schema_is_rebuilt_exactly() -> Result<()> {
    let (db_name, pool, dsn) = mysql_setup("evict").await?;
    let mut conn = pool.get_conn().await?;
    for t in ["a", "b"] {
        conn.query_drop(format!(
            "CREATE TABLE {db_name}.{t} (id INT PRIMARY KEY)"
        ))
        .await?;
    }
    let scope = sources::registry_scope::SharedRegistryScope::new("test");
    sources::mysql::establish_registry_scope(
        &dsn,
        &make_storage_backend().await,
        &scope,
        "acme",
        "test",
    )
    .await?;
    let loader = MySqlSchemaLoader::new(
        &dsn,
        make_registry().await,
        "acme",
        "acme",
        scope,
    )
    .with_cache_budget(sources::registry_scope::CacheBudget {
        max_entries: 1,
        max_bytes: usize::MAX,
    });

    let first = loader.load_schema(&db_name, "a").await?;
    loader.load_schema(&db_name, "b").await?;
    assert_eq!(loader.cache_usage().await.2, 1, "a was evicted");
    conn.query_drop(format!("ALTER TABLE {db_name}.a ADD COLUMN note TEXT"))
        .await?;

    let fetches = loader.live_fetch_count();
    let again = loader.load_schema(&db_name, "a").await?;
    assert_eq!(loader.live_fetch_count(), fetches, "no live read");
    assert_eq!(
        (again.registry_version, again.sequence, &again.fingerprint),
        (first.registry_version, first.sequence, &first.fingerprint)
    );
    assert_eq!(again.schema.columns.len(), 1);

    loader.reload_all(&[]).await?;
    let fresh = loader.load_schema(&db_name, "a").await?;
    assert_eq!(
        fresh.schema.columns.len(),
        2,
        "the reload resolved it again"
    );

    mysql_drop_db(&pool, &db_name).await;
    Ok(())
}

/// A snapshot expands its table patterns to exactly the tables CDC captures
/// (the row allow-list): a trailing `*` or `%` is a prefix, `_` is literal,
/// and a pattern without a database spans every database.
#[tokio::test]
#[ignore = "requires docker"]
async fn mysql_snapshot_patterns_match_cdc_filtering() -> Result<()> {
    let (db, pool, dsn) = mysql_setup("patterns").await?;
    let (other_db, _) = test_common::mysql_create_db("patterns_2").await?;
    let mut conn = pool.get_conn().await?;
    for q in [
        format!("CREATE TABLE {db}.order_a (id INT PRIMARY KEY)"),
        format!("CREATE TABLE {db}.order_b (id INT PRIMARY KEY)"),
        format!("CREATE TABLE {db}.orderxb (id INT PRIMARY KEY)"),
        format!("CREATE TABLE {db}.other (id INT PRIMARY KEY)"),
        format!("CREATE TABLE {other_db}.order_a (id INT PRIMARY KEY)"),
    ] {
        conn.query_drop(q).await?;
    }
    let scope = sources::registry_scope::SharedRegistryScope::new("test");
    sources::mysql::establish_registry_scope(
        &dsn,
        &make_storage_backend().await,
        &scope,
        "acme",
        "test",
    )
    .await?;
    let loader = MySqlSchemaLoader::new(
        &dsn,
        make_registry().await,
        "acme",
        "acme",
        scope,
    );
    let catalog = loader.expand_patterns(&[]).await?;
    for (pattern, expected) in [
        (
            format!("{db}.order_*"),
            vec![(db.clone(), "order_a"), (db.clone(), "order_b")],
        ),
        (
            format!("{db}.order_%"),
            vec![(db.clone(), "order_a"), (db.clone(), "order_b")],
        ),
        (
            "order_a".to_string(),
            vec![(db.clone(), "order_a"), (other_db.clone(), "order_a")],
        ),
    ] {
        let mut got = loader
            .expand_patterns(std::slice::from_ref(&pattern))
            .await?;
        got.sort();
        let cdc = common::AllowList::new(std::slice::from_ref(&pattern));
        let mut captured: Vec<_> = catalog
            .iter()
            .filter(|(d, t)| cdc.matches(d, t))
            .cloned()
            .collect();
        captured.sort();
        assert_eq!(got, captured, "{pattern}: snapshot differs from CDC");
        let mut expected: Vec<(String, String)> = expected
            .into_iter()
            .map(|(d, t)| (d, t.to_string()))
            .collect();
        expected.sort();
        assert_eq!(got, expected, "{pattern}");
    }

    mysql_drop_db(&pool, &other_db).await;
    mysql_drop_db(&pool, &db).await;
    Ok(())
}

/// Test schema loader: pattern expansion, column loading, fingerprinting, DDL detection.
#[tokio::test]
#[ignore = "requires docker"]
async fn mysql_schema_loader() -> Result<()> {
    let (db_name, pool, dsn) = mysql_setup("schema_loader").await?;
    let mut conn = pool.get_conn().await?;
    conn.query_drop(format!("USE {}", db_name)).await?;
    conn.query_drop(
        r#"CREATE TABLE orders (
            id INT PRIMARY KEY,
            sku VARCHAR(64),
            amount DECIMAL(12,2),
            payload JSON,
            blobz BLOB
        )"#,
    )
    .await?;

    let registry = make_registry().await;
    let scope = sources::registry_scope::SharedRegistryScope::new("test");
    sources::mysql::establish_registry_scope(
        &dsn,
        &make_storage_backend().await,
        &scope,
        "acme",
        "test",
    )
    .await?;
    let orders_key = scope.current()?.key(&db_name, "orders");
    let schema_loader = MySqlSchemaLoader::new(
        &dsn,
        registry.clone(),
        "acme",
        "acme",
        scope.clone(),
    );

    // Test: expand exact pattern
    {
        let tables = schema_loader
            .expand_patterns(&[format!("{}.orders", db_name)])
            .await?;
        assert_eq!(tables.len(), 1);
        assert_eq!(tables[0], (db_name.clone(), "orders".to_string()));
        info!("✓ expand_patterns exact match");
    }

    // Test: load schema and verify columns
    {
        let loaded = schema_loader.load_schema(&db_name, "orders").await?;
        let schema = &loaded.schema;

        assert_eq!(schema.columns.len(), 5);
        assert_eq!(
            schema.column_names(),
            vec!["id", "sku", "amount", "payload", "blobz"]
        );
        assert_eq!(schema.primary_key, vec!["id".to_string()]);

        let id_col = schema.column("id").expect("id column");
        assert_eq!(id_col.data_type, "int");
        assert!(!id_col.nullable);

        let sku_col = schema.column("sku").expect("sku column");
        assert_eq!(sku_col.data_type, "varchar");
        assert!(sku_col.nullable);
        assert_eq!(sku_col.char_max_length, Some(64));

        // DECIMAL(12,2): the loader reads NUMERIC_PRECISION/NUMERIC_SCALE from
        // INFORMATION_SCHEMA on demand - no snapshot required. Downstream sinks
        // (e.g. ClickHouse) rely on these being populated so they map to an
        // exact Decimal(p,s) rather than falling back to a default scale.
        let amount_col = schema.column("amount").expect("amount column");
        assert_eq!(amount_col.data_type, "decimal");
        assert_eq!(amount_col.numeric_precision, Some(12));
        assert_eq!(amount_col.numeric_scale, Some(2));

        info!("✓ load_schema returns correct columns");
    }

    // Test: fingerprint stability
    {
        let loaded1 = schema_loader.load_schema(&db_name, "orders").await?;
        let loaded2 = schema_loader.load_schema(&db_name, "orders").await?;
        assert_eq!(loaded1.fingerprint, loaded2.fingerprint);
        assert!(!loaded1.fingerprint.is_empty());
        info!("✓ fingerprint is stable");
    }

    // Test: schema registered in registry
    {
        let versions =
            test_common::registry_history(&registry, &orders_key).await;
        assert!(!versions.is_empty());
        assert_eq!(versions[0].version, 1);
        info!("✓ schema registered in registry");
    }

    // Test: wildcard pattern expansion
    {
        conn.query_drop(
            r#"CREATE TABLE order_items (
                id INT PRIMARY KEY,
                order_id INT,
                product VARCHAR(128)
            )"#,
        )
        .await?;

        let tables = schema_loader
            .expand_patterns(&[format!("{}.order%", db_name)])
            .await?;

        assert!(tables.len() >= 2);
        assert!(tables.iter().any(|(db, t)| db == &db_name && t == "orders"));
        assert!(
            tables
                .iter()
                .any(|(db, t)| db == &db_name && t == "order_items")
        );
        info!("✓ wildcard pattern expansion");
    }

    // Test: schema reload detects DDL
    {
        let fp_before = schema_loader
            .load_schema(&db_name, "orders")
            .await?
            .fingerprint
            .clone();

        conn.query_drop("ALTER TABLE orders ADD COLUMN notes TEXT")
            .await?;

        let reloaded = schema_loader.reload_schema(&db_name, "orders").await?;

        assert_ne!(fp_before, reloaded.fingerprint);
        assert_eq!(reloaded.schema.columns.len(), 6);
        assert!(reloaded.schema.column("notes").is_some());

        let versions =
            test_common::registry_history(&registry, &orders_key).await;
        assert!(versions.len() >= 2);
        info!("✓ reload detects DDL changes");
    }

    // Test: cache behavior
    {
        let cached = schema_loader.list_cached().await;
        assert!(!cached.is_empty());
        assert!(
            cached
                .iter()
                .any(|e| e.database == db_name && e.table == "orders")
        );
        info!("✓ schema caching works");
    }

    mysql_drop_db(&pool, &db_name).await;
    Ok(())
}

/// Test basic CDC events: INSERT, UPDATE, DELETE with payload verification.
#[tokio::test]
#[ignore = "requires docker"]
async fn mysql_cdc_basic_events() -> Result<()> {
    let (db_name, pool, dsn) = mysql_setup("cdc_basic").await?;
    let mut conn = pool.get_conn().await?;
    conn.query_drop(format!("USE {}", db_name)).await?;
    conn.query_drop(
        r#"CREATE TABLE orders (
            id INT PRIMARY KEY,
            sku VARCHAR(64),
            payload JSON,
            blobz BLOB
        )"#,
    )
    .await?;

    let backend = make_storage_backend().await;
    let registry = test_common::registry_on(&backend).await;
    let src = MySqlSource {
        id: "cdc-basic".into(),
        dsn: dsn.clone().into(),
        tables: vec![format!("{}.orders", db_name)],
        tenant: "acme".into(),
        pipeline: "test".to_string(),
        registry: registry.clone(),
        registry_scope: sources::registry_scope::SharedRegistryScope::default(),
        outbox_tables: AllowList::default(),
        snapshot_cfg: SnapshotCfg::default(),
        backend,
        on_schema_drift: deltaforge_config::OnSchemaDrift::Adapt,
        table_options: Default::default(),
        rotation: None,
        snapshot_cohort: Default::default(),
        proofs: Default::default(),
        type_mapping: deltaforge_core::TypeMapping::V2,
        decode_workers: None,
        selection_cache_bytes: None,
    };
    let (mut rx, handle) = start_source(src).await?;

    // Perform DML
    conn.query_drop(
        r#"INSERT INTO orders (id, sku, payload, blobz) 
           VALUES (1, 'sku-1', '{"a":1}', X'DEADBEEF')"#,
    )
    .await?;

    conn.query_drop("UPDATE orders SET sku = 'sku-1b' WHERE id = 1")
        .await?;

    conn.query_drop("DELETE FROM orders WHERE id = 1").await?;

    // Collect events
    let events =
        collect_events_until(&mut rx, Duration::from_secs(15), |evts| {
            let has_insert = evts.iter().any(|e| e.op == Op::Create);
            let has_update = evts.iter().any(|e| e.op == Op::Update);
            let has_delete = evts.iter().any(|e| e.op == Op::Delete);
            has_insert && has_update && has_delete
        })
        .await;

    // Verify all operation types received
    assert!(
        events.iter().any(|e| e.op == Op::Create),
        "missing INSERT event"
    );
    assert!(
        events.iter().any(|e| e.op == Op::Update),
        "missing UPDATE event"
    );
    assert!(
        events.iter().any(|e| e.op == Op::Delete),
        "missing DELETE event"
    );

    // Filter to id=1 events
    let by_id: Vec<&Event> =
        events.iter().filter(|e| event_has_id(e, 1)).collect();
    assert_eq!(by_id.len(), 3, "expected 3 events for id=1");

    // Verify order: INSERT -> UPDATE -> DELETE
    let ops: Vec<Op> = by_id.iter().map(|e| e.op).collect();
    assert_eq!(ops, vec![Op::Create, Op::Update, Op::Delete]);

    // Verify INSERT payload
    let ins = by_id.iter().find(|e| e.op == Op::Create).unwrap();
    let after = test_common::row_view(
        ins.after.as_ref().expect("INSERT must have after"),
    );
    assert_eq!(after["id"], 1);
    assert_eq!(after["sku"], "sku-1");
    assert_eq!(after["payload"]["a"], 1);
    assert!(
        after["blobz"]["_base64"].is_string(),
        "BLOB should be base64 encoded"
    );
    info!("✓ INSERT payload correct");

    // Verify UPDATE payload
    let upd = by_id.iter().find(|e| e.op == Op::Update).unwrap();
    let upd_before = test_common::row_view(
        upd.before.as_ref().expect("UPDATE must have before"),
    );
    let upd_after = test_common::row_view(
        upd.after.as_ref().expect("UPDATE must have after"),
    );
    assert_eq!(upd_before["sku"], "sku-1");
    assert_eq!(upd_after["sku"], "sku-1b");
    info!("✓ UPDATE payload correct");

    // Verify DELETE payload
    let del = by_id.iter().find(|e| e.op == Op::Delete).unwrap();
    assert!(del.before.is_some(), "DELETE must have before");
    assert!(del.after.is_none(), "DELETE must not have after");
    assert_eq!(test_common::row_view(del.before.as_ref().unwrap())["id"], 1);
    info!("✓ DELETE payload correct");

    // Verify metadata on all events
    for e in &by_id {
        assert_eq!(e.source.full_table_name(), format!("{}.orders", db_name));
        assert_eq!(e.source.db, db_name);
        assert!(e.schema_version.is_some(), "missing schema_version");
        assert!(e.schema_sequence.is_some(), "missing schema_sequence");
        assert!(e.checkpoint().is_some(), "missing checkpoint");
        // Every checkpoint carries the verified server lineage (the schema
        // registry scope's lineage hash), so positions from different servers
        // are never ordered against each other.
        let cp: MySqlCheckpoint =
            serde_json::from_slice(e.checkpoint().unwrap().as_bytes())?;
        let lineage = cp.lineage.expect("checkpoint without lineage");
        assert_eq!(lineage.len(), 32, "lineage hash: {lineage}");
    }
    info!("✓ event metadata correct");

    // The source's sessions, its replication session among them, are
    // encrypted (the helper DSN verifies the server against the test CA).
    let ssl = |encrypted: bool, dump_only: bool| {
        format!(
            "SELECT COUNT(*) FROM performance_schema.threads t \
             JOIN performance_schema.status_by_thread s \
             ON s.THREAD_ID = t.THREAD_ID AND s.VARIABLE_NAME = 'Ssl_cipher' \
             WHERE t.PROCESSLIST_USER = '{MYSQL_CDC_USER}' \
             AND s.VARIABLE_VALUE {} '' {}",
            if encrypted { "<>" } else { "=" },
            if dump_only {
                "AND t.PROCESSLIST_COMMAND LIKE 'Binlog Dump%'"
            } else {
                ""
            }
        )
    };
    let plain: Option<u64> = conn.query_first(ssl(false, false)).await?;
    assert_eq!(plain, Some(0), "a plaintext source session");
    let dumps: Option<u64> = conn.query_first(ssl(true, true)).await?;
    assert!(
        dumps.unwrap_or(0) > 0,
        "the replication session is not encrypted"
    );

    handle.stop();
    let _ = handle.join().await;

    mysql_drop_db(&pool, &db_name).await;
    Ok(())
}

/// Test schema reload when DDL occurs during CDC streaming.
#[tokio::test]
#[ignore = "requires docker"]
async fn mysql_cdc_schema_reload_on_ddl() -> Result<()> {
    let (db_name, pool, dsn) = mysql_setup("schema_ddl").await?;
    let mut conn = pool.get_conn().await?;
    conn.query_drop(format!("USE {}", db_name)).await?;
    conn.query_drop(
        r#"CREATE TABLE orders (
            id INT PRIMARY KEY,
            sku VARCHAR(64)
        )"#,
    )
    .await?;

    let registry = make_registry().await;
    let scope = sources::registry_scope::SharedRegistryScope::new("schema-ddl");
    let src = MySqlSource {
        id: "schema-ddl".into(),
        dsn: dsn.clone().into(),
        tables: vec![format!("{}.orders", db_name)],
        tenant: "acme".into(),
        pipeline: "test".to_string(),
        registry: registry.clone(),
        registry_scope: scope.clone(),
        outbox_tables: AllowList::default(),
        snapshot_cfg: SnapshotCfg::default(),
        backend: registry.backend().clone(),
        on_schema_drift: deltaforge_config::OnSchemaDrift::Adapt,
        table_options: Default::default(),
        rotation: None,
        snapshot_cohort: Default::default(),
        proofs: Default::default(),
        type_mapping: deltaforge_core::TypeMapping::V2,
        decode_workers: None,
        selection_cache_bytes: None,
    };
    let (mut rx, handle) = start_source(src).await?;

    // Insert with original schema (2 columns)
    conn.query_drop("INSERT INTO orders (id, sku) VALUES (100, 'pre-ddl')")
        .await?;

    let events =
        collect_events_until(&mut rx, Duration::from_secs(10), |evts| {
            evts.iter().any(|e| event_has_id(e, 100))
        })
        .await;

    let pre_ddl = events
        .iter()
        .find(|e| event_has_id(e, 100))
        .expect("pre-DDL event");
    let schema_v1 = pre_ddl.schema_version.clone().expect("schema_version");
    info!("pre-DDL schema: {}", schema_v1);

    // ALTER TABLE - add column
    conn.query_drop(
        "ALTER TABLE orders ADD COLUMN status VARCHAR(32) DEFAULT 'pending'",
    )
    .await?;
    info!("executed ALTER TABLE");

    // Insert with new schema (3 columns)
    conn.query_drop("INSERT INTO orders (id, sku, status) VALUES (101, 'post-ddl', 'active')")
        .await?;

    let events =
        collect_events_until(&mut rx, Duration::from_secs(15), |evts| {
            evts.iter().any(|e| event_has_id(e, 101))
        })
        .await;

    let post_ddl = events
        .iter()
        .find(|e| event_has_id(e, 101))
        .expect("post-DDL event");

    // Verify new column present
    let after = test_common::row_view(post_ddl.after.as_ref().unwrap());
    assert!(
        after.get("status").is_some(),
        "post-DDL event should have 'status' column"
    );
    assert_eq!(after["status"], "active");

    // Verify schema version changed
    let schema_v2 = post_ddl.schema_version.clone().expect("schema_version");
    assert_ne!(
        schema_v1, schema_v2,
        "schema version should change after DDL"
    );
    info!("✓ schema version changed: {} -> {}", schema_v1, schema_v2);

    // Verify registry has multiple versions
    let versions = test_common::registry_history(
        &registry,
        &scope.current()?.key(&db_name, "orders"),
    )
    .await;
    assert!(
        versions.len() >= 2,
        "registry should have at least 2 schema versions"
    );
    info!("✓ registry has {} versions", versions.len());

    handle.stop();
    let _ = handle.join().await;

    mysql_drop_db(&pool, &db_name).await;
    Ok(())
}

/// Test checkpoint persistence across source restarts.
#[tokio::test]
#[ignore = "requires docker"]
async fn mysql_cdc_checkpoint_resume() -> Result<()> {
    let (db_name, pool, dsn) = mysql_setup("checkpoint").await?;
    let mut conn = pool.get_conn().await?;
    conn.query_drop(format!("USE {}", db_name)).await?;
    conn.query_drop(
        r#"CREATE TABLE orders (
            id INT PRIMARY KEY,
            sku VARCHAR(64)
        )"#,
    )
    .await?;

    // Shared checkpoint store across restarts
    let ckpt_store: Arc<dyn CheckpointStore> =
        Arc::new(MemCheckpointStore::new()?);

    // First run
    info!("--- First run ---");
    {
        let src = make_source(
            "ckpt-test",
            &dsn,
            vec![format!("{}.orders", db_name)],
            AllowList::default(),
        )
        .await;

        let (tx, mut rx) =
            test_common::acked_channel(&src, &ckpt_store, &src.id, 128);
        let handle = src.run(tx, ckpt_store.clone()).await;
        sleep(Duration::from_secs(3)).await;

        conn.query_drop(
            "INSERT INTO orders (id, sku) VALUES (300, 'first-run')",
        )
        .await?;

        let events =
            collect_events_until(&mut rx, Duration::from_secs(10), |evts| {
                evts.iter().any(|e| event_has_id(e, 300))
            })
            .await;

        assert!(
            events.iter().any(|e| event_has_id(e, 300)),
            "first run should receive event"
        );
        info!("✓ first run received event for id=300");

        handle.stop();
        let _ = handle.join().await;
    }

    // Insert while source is down
    conn.query_drop("INSERT INTO orders (id, sku) VALUES (301, 'while-down')")
        .await?;
    info!("inserted id=301 while source was down");
    sleep(Duration::from_millis(500)).await;

    // Second run - should resume from checkpoint
    info!("--- Second run ---");
    {
        let src = make_source(
            "ckpt-test",
            &dsn,
            vec![format!("{}.orders", db_name)],
            AllowList::default(),
        )
        .await;

        let (tx, mut rx) =
            test_common::acked_channel(&src, &ckpt_store, &src.id, 128);
        let handle = src.run(tx, ckpt_store.clone()).await;

        let events =
            collect_events_until(&mut rx, Duration::from_secs(15), |evts| {
                evts.iter().any(|e| event_has_id(e, 301))
            })
            .await;

        assert!(
            events.iter().any(|e| event_has_id(e, 301)),
            "second run should receive event inserted while down"
        );
        info!("✓ second run received missed event for id=301");

        let count_300 = events.iter().filter(|e| event_has_id(e, 300)).count();
        if count_300 > 0 {
            warn!("received {} duplicate events for id=300", count_300);
        }

        handle.stop();
        let _ = handle.join().await;
    }

    mysql_drop_db(&pool, &db_name).await;
    Ok(())
}

/// The executed set's last transaction number of the server's own UUID.
async fn last_own_gno(conn: &mut mysql_async::Conn) -> Result<(String, u64)> {
    let (uuid, set): (String, String) = conn
        .query_first("SELECT @@GLOBAL.server_uuid, @@GLOBAL.gtid_executed")
        .await?
        .expect("server uuid and executed set");
    let set = set.replace('\n', "");
    let entry = set
        .split(',')
        .find(|e| e.trim().starts_with(&uuid))
        .expect("the server's own transactions");
    let last = entry
        .rsplit(':')
        .next()
        .and_then(|iv| iv.rsplit('-').next())
        .and_then(|n| n.trim().parse().ok())
        .expect("a transaction number");
    Ok((uuid, last))
}

/// A gap in the server's executed set that fills while the source is
/// down: with an explicit GTID, the server's set becomes `u:1-N:N+5`; then
/// four rows committed while the source is stopped take `N+1..N+4`. The
/// stored checkpoint must keep the gap, and after a restart every row of
/// the gap is delivered exactly once. (Before exact GTID sets the
/// checkpoint claimed `u:1-N+5`, and the server skipped the four rows.)
#[tokio::test]
#[ignore = "requires docker"]
async fn mysql_cdc_rows_filling_a_gtid_gap_are_delivered_after_a_restart()
-> Result<()> {
    let (db_name, pool, dsn) = mysql_setup("gtid_gap").await?;
    let mut conn = pool.get_conn().await?;
    conn.query_drop(format!("USE {db_name}")).await?;
    conn.query_drop(
        "CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(64))",
    )
    .await?;
    let tables = vec![format!("{db_name}.orders")];
    let ckpt_store: Arc<dyn CheckpointStore> =
        Arc::new(MemCheckpointStore::new()?);
    let key = "gtid-gap";

    // First run: a normal row, then a row with an explicit GTID past a gap.
    let (uuid, n) = {
        let src =
            make_source(key, &dsn, tables.clone(), AllowList::default()).await;
        let (tx, mut rx) =
            test_common::acked_channel(&src, &ckpt_store, key, 128);
        let handle = src.run(tx, ckpt_store.clone()).await;
        wait_for_source_ready(&handle, Duration::from_secs(10)).await?;
        sleep(Duration::from_secs(3)).await;
        conn.query_drop("INSERT INTO orders VALUES (1, 'normal')")
            .await?;
        let (uuid, n) = last_own_gno(&mut conn).await?;
        conn.query_drop(format!("SET gtid_next = '{uuid}:{}'", n + 5))
            .await?;
        conn.query_drop("INSERT INTO orders VALUES (2, 'past-the-gap')")
            .await?;
        conn.query_drop("SET gtid_next = 'AUTOMATIC'").await?;
        let events =
            collect_events_until(&mut rx, Duration::from_secs(15), |evts| {
                evts.iter().any(|e| event_has_id(e, 2))
            })
            .await;
        assert!(events.iter().any(|e| event_has_id(e, 2)), "row 2 delivered");
        // Let the acknowledged checkpoint of row 2 land.
        sleep(Duration::from_secs(2)).await;
        handle.stop();
        let _ = handle.join().await;
        (uuid, n)
    };

    // The stored checkpoint is exact: it holds N+5, and not N+1..N+4.
    let raw = ckpt_store.get_raw(key).await?.expect("a stored checkpoint");
    let cp: MySqlCheckpoint = serde_json::from_slice(&raw)?;
    let stored =
        sources::gtid_set::GtidSet::parse(cp.gtid_set.as_deref().unwrap())
            .expect("a parseable set");
    assert!(stored.contains(&format!("{uuid}:{}", n + 5)), "{stored}");
    for g in n + 1..=n + 4 {
        assert!(
            !stored.contains(&format!("{uuid}:{g}")),
            "the checkpoint claims {uuid}:{g}, never executed: {stored}"
        );
    }

    // While the source is down, four rows fill the gap (N+1..N+4).
    for id in 3..=6 {
        conn.query_drop(format!(
            "INSERT INTO orders VALUES ({id}, 'in-the-gap')"
        ))
        .await?;
    }
    let (_, after) = last_own_gno(&mut conn).await?;
    assert_eq!(after, n + 5, "the four rows took the gap's numbers");

    // Second run: every row of the gap, exactly once, then a new row.
    let src = make_source(key, &dsn, tables, AllowList::default()).await;
    let (tx, mut rx) = test_common::acked_channel(&src, &ckpt_store, key, 128);
    let handle = src.run(tx, ckpt_store.clone()).await;
    wait_for_source_ready(&handle, Duration::from_secs(10)).await?;
    sleep(Duration::from_secs(3)).await;
    conn.query_drop("INSERT INTO orders VALUES (7, 'after-restart')")
        .await?;
    let events =
        collect_events_until(&mut rx, Duration::from_secs(20), |evts| {
            evts.iter().any(|e| event_has_id(e, 7))
        })
        .await;
    handle.stop();
    let _ = handle.join().await;
    for id in 3..=6 {
        let got = events.iter().filter(|e| event_has_id(e, id)).count();
        assert_eq!(got, 1, "row {id} (in the gap) delivered {got} times");
    }
    assert!(
        events.iter().any(|e| event_has_id(e, 7)),
        "the stream is live"
    );
    mysql_drop_db(&pool, &db_name).await;
    Ok(())
}

/// A compressed transaction (`binlog_transaction_compression = ON`) is
/// delivered like any other: every row, then its commit boundary at the
/// position after the transaction. Resuming from that boundary neither
/// repeats its rows nor skips the next ones.
#[tokio::test]
#[ignore = "requires docker"]
async fn mysql_cdc_compressed_transaction() -> Result<()> {
    let (db_name, pool, dsn) = mysql_setup("compressed").await?;
    let mut conn = pool.get_conn().await?;
    conn.query_drop(format!("USE {}", db_name)).await?;
    conn.query_drop(
        "CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(64))",
    )
    .await?;
    let tables = vec![format!("{}.orders", db_name)];
    let ckpt_store: Arc<dyn CheckpointStore> =
        Arc::new(MemCheckpointStore::new()?);

    let src =
        make_source("compressed", &dsn, tables.clone(), AllowList::default())
            .await;
    let (tx, mut rx) =
        test_common::acked_channel(&src, &ckpt_store, &src.id, 128);
    let handle = src.run(tx, ckpt_store.clone()).await;
    wait_for_source_ready(&handle, Duration::from_secs(10)).await?;
    sleep(Duration::from_secs(3)).await;

    for stmt in [
        "SET SESSION binlog_transaction_compression = ON",
        "BEGIN",
        "INSERT INTO orders VALUES (1, 'a'), (2, 'b')",
        "UPDATE orders SET sku = 'b2' WHERE id = 2",
        "COMMIT",
    ] {
        conn.query_drop(stmt).await?;
    }
    let status: mysql_async::Row = conn
        .query_first("SHOW BINARY LOG STATUS")
        .await?
        .expect("binary log status");
    let (file, pos, gtid_set): (String, u64, String) = (
        status.get("File").unwrap(),
        status.get("Position").unwrap(),
        status.get("Executed_Gtid_Set").unwrap(),
    );

    // The rows, then the transaction's commit boundary.
    let mut rows = Vec::new();
    let mut commit = None;
    let deadline = Instant::now() + Duration::from_secs(15);
    while commit.is_none() && Instant::now() < deadline {
        let left = deadline.saturating_duration_since(Instant::now());
        match timeout(left, rx.recv()).await {
            Ok(Some(SourceItem::Event(e))) => rows.push(*e),
            Ok(Some(SourceItem::TxCommit { boundary, .. }))
                if !rows.is_empty() =>
            {
                let deltaforge_core::CheckpointMeta::Opaque(bytes) =
                    boundary.checkpoint;
                commit =
                    Some(serde_json::from_slice::<MySqlCheckpoint>(&bytes)?);
            }
            Ok(Some(_)) => {}
            Ok(None) | Err(_) => break,
        }
    }
    handle.stop();
    let _ = handle.join().await;
    let ops: Vec<(Op, i64)> = rows
        .iter()
        .map(|e| {
            let id = test_common::row_view(e.after.as_ref().unwrap())["id"]
                .as_i64()
                .unwrap();
            (e.op, id)
        })
        .collect();
    assert_eq!(ops, [(Op::Create, 1), (Op::Create, 2), (Op::Update, 2)]);
    assert_eq!(
        test_common::row_view(rows[2].after.as_ref().unwrap())["sku"],
        "b2"
    );
    let commit = commit.expect("the compressed transaction's commit boundary");
    assert_eq!((commit.file.as_str(), commit.pos), (file.as_str(), pos));
    assert_eq!(
        commit.gtid_set.as_deref(),
        Some(gtid_set.replace('\n', "").as_str())
    );

    // Resume from that boundary: nothing repeated, the next row delivered.
    ckpt_store.put("compressed", commit).await?;
    let src =
        make_source("compressed", &dsn, tables, AllowList::default()).await;
    let (tx, mut rx) =
        test_common::acked_channel(&src, &ckpt_store, &src.id, 128);
    let handle = src.run(tx, ckpt_store.clone()).await;
    wait_for_source_ready(&handle, Duration::from_secs(10)).await?;
    sleep(Duration::from_secs(3)).await;
    conn.query_drop("INSERT INTO orders VALUES (3, 'c')")
        .await?;
    let events =
        collect_events_until(&mut rx, Duration::from_secs(15), |evts| {
            evts.iter().any(|e| event_has_id(e, 3))
        })
        .await;
    handle.stop();
    let _ = handle.join().await;
    mysql_drop_db(&pool, &db_name).await;
    let ids: Vec<i64> = events
        .iter()
        .filter_map(|e| {
            e.after
                .as_ref()
                .and_then(|a| test_common::row_view(a)["id"].as_i64())
        })
        .collect();
    assert_eq!(ids, [3], "resume repeats or skips rows");
    Ok(())
}

/// Test reconnection after forced disconnect.
#[tokio::test]
#[ignore = "requires docker"]
async fn mysql_cdc_reconnect_after_disconnect() -> Result<()> {
    let (db_name, pool, dsn) = mysql_setup("reconnect").await?;
    let mut conn = pool.get_conn().await?;
    conn.query_drop(format!("USE {}", db_name)).await?;
    conn.query_drop(
        r#"CREATE TABLE orders (
            id INT PRIMARY KEY,
            sku VARCHAR(64)
        )"#,
    )
    .await?;

    let src = make_source(
        "reconnect",
        &dsn,
        vec![format!("{}.orders", db_name)],
        AllowList::default(),
    )
    .await;
    let (mut rx, handle) = start_source(src).await?;

    // Insert before disconnect
    conn.query_drop(
        "INSERT INTO orders (id, sku) VALUES (200, 'before-disconnect')",
    )
    .await?;

    let events =
        collect_events_until(&mut rx, Duration::from_secs(10), |evts| {
            evts.iter().any(|e| event_has_id(e, 200))
        })
        .await;

    assert!(
        events.iter().any(|e| event_has_id(e, 200)),
        "should receive event before disconnect"
    );
    info!("✓ received event before disconnect");

    // Kill CDC user's connection
    let kill_result: Option<(u64,)> = conn
        .query_first(format!(
            "SELECT id FROM information_schema.processlist WHERE user = '{}' LIMIT 1",
            MYSQL_CDC_USER
        ))
        .await?;

    if let Some((pid,)) = kill_result {
        conn.query_drop(format!("KILL {}", pid)).await.ok();
        info!("killed CDC connection pid={}", pid);
    } else {
        warn!("no CDC connection found to kill");
    }

    sleep(Duration::from_secs(3)).await;

    // Insert after reconnect
    conn.query_drop(
        "INSERT INTO orders (id, sku) VALUES (201, 'after-reconnect')",
    )
    .await?;

    let events =
        collect_events_until(&mut rx, Duration::from_secs(20), |evts| {
            evts.iter().any(|e| event_has_id(e, 201))
        })
        .await;

    assert!(
        events.iter().any(|e| event_has_id(e, 201)),
        "should receive event after reconnect"
    );
    info!("✓ received event after reconnect");

    handle.stop();
    let _ = handle.join().await;

    mysql_drop_db(&pool, &db_name).await;
    Ok(())
}

/// Test that events for non-matching tables are filtered out.
#[tokio::test]
#[ignore = "requires docker"]
async fn mysql_cdc_table_filtering() -> Result<()> {
    let (db_name, pool, dsn) = mysql_setup("filtering").await?;
    let mut conn = pool.get_conn().await?;
    conn.query_drop(format!("USE {}", db_name)).await?;
    conn.query_drop(
        "CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(64))",
    )
    .await?;
    conn.query_drop(
        "CREATE TABLE audit_log (id INT PRIMARY KEY, msg VARCHAR(256))",
    )
    .await?;

    // Only subscribe to orders, not audit_log
    let src = make_source(
        "filtering",
        &dsn,
        vec![format!("{}.orders", db_name)],
        AllowList::default(),
    )
    .await;
    let (mut rx, handle) = start_source(src).await?;

    // Insert into both tables
    conn.query_drop(
        "INSERT INTO audit_log (id, msg) VALUES (1, 'should be filtered')",
    )
    .await?;
    conn.query_drop(
        "INSERT INTO orders (id, sku) VALUES (1, 'should be captured')",
    )
    .await?;

    let events =
        collect_events_until(&mut rx, Duration::from_secs(10), |evts| {
            evts.iter().any(|e| {
                e.source.full_table_name() == format!("{}.orders", db_name)
            })
        })
        .await;

    // Should only have orders events
    // No audit_log events should be captured
    assert!(
        events
            .iter()
            .all(|e| !e.source.full_table_name().contains("audit_log")),
        "audit_log should be filtered out"
    );

    // Orders events should be captured
    assert!(
        events
            .iter()
            .filter(|e| e.ddl.is_none())
            .all(
                |e| e.source.full_table_name() == format!("{}.orders", db_name)
            ),
        "only orders table should be captured"
    );

    info!("✓ table filtering works");

    handle.stop();
    let _ = handle.join().await;

    mysql_drop_db(&pool, &db_name).await;
    Ok(())
}

// =============================================================================
// OUTBOX PATTERN TESTS
// =============================================================================

/// Test outbox capture via MySQL table matching.
/// Verifies:
/// - Matching table -> source.schema = "__outbox"
/// - Non-matching table -> normal CDC event (no sentinel)
/// - Outbox JSON payload arrives in event.after
#[tokio::test]
#[ignore = "requires docker"]
async fn mysql_cdc_outbox_capture() -> Result<()> {
    let (db_name, pool, dsn) = mysql_setup("outbox").await?;
    let mut conn = pool.get_conn().await?;
    conn.query_drop(format!("USE {}", db_name)).await?;
    conn.query_drop(
        r#"CREATE TABLE outbox (
            id INT AUTO_INCREMENT PRIMARY KEY,
            aggregate_type VARCHAR(64),
            aggregate_id VARCHAR(64),
            event_type VARCHAR(64),
            payload JSON
        )"#,
    )
    .await?;
    conn.query_drop(
        "CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(64))",
    )
    .await?;

    let src = make_source(
        "outbox",
        &dsn,
        vec![format!("{}.outbox", db_name), format!("{}.orders", db_name)],
        AllowList::new(&[format!("{}.outbox", db_name)]),
    )
    .await;
    let (mut rx, handle) = start_source(src).await?;

    // Insert outbox event
    conn.query_drop(
        r#"INSERT INTO outbox (aggregate_type, aggregate_id, event_type, payload)
           VALUES ('Order', '42', 'OrderCreated', '{"total": 99.99}')"#,
    )
    .await?;

    // Insert normal table row
    conn.query_drop("INSERT INTO orders (id, sku) VALUES (1, 'sku-1')")
        .await?;

    let events =
        collect_events_until(&mut rx, Duration::from_secs(15), |evts| {
            let has_outbox = evts.iter().any(|e| e.source.table == "outbox");
            let has_order = evts.iter().any(|e| e.source.table == "orders");
            has_outbox && has_order
        })
        .await;

    // --- Outbox event ---
    let outbox_ev = events
        .iter()
        .find(|e| e.source.table == "outbox")
        .expect("should have outbox event");
    assert_eq!(
        outbox_ev.source.schema.as_deref(),
        Some("__outbox"),
        "matching table should be tagged __outbox"
    );
    assert_eq!(outbox_ev.op, Op::Create);
    let after = test_common::row_view(
        outbox_ev.after.as_ref().expect("should have payload"),
    );
    assert_eq!(after["aggregate_type"], "Order");
    assert_eq!(after["aggregate_id"], "42");
    assert_eq!(after["event_type"], "OrderCreated");
    info!("✓ outbox event captured with __outbox sentinel");

    // --- Normal table event ---
    let order_ev = events
        .iter()
        .find(|e| e.source.table == "orders")
        .expect("should have orders event");
    assert_ne!(
        order_ev.source.schema.as_deref(),
        Some("__outbox"),
        "non-outbox table should not be tagged"
    );
    assert_eq!(
        test_common::row_view(order_ev.after.as_ref().unwrap())["sku"],
        "sku-1"
    );
    info!("✓ normal table CDC coexists with outbox capture");

    handle.stop();
    let _ = handle.join().await;
    mysql_drop_db(&pool, &db_name).await;
    Ok(())
}

/// Test outbox with wildcard table patterns.
/// `*.outbox` should match outbox tables across databases.
#[tokio::test]
#[ignore = "requires docker"]
async fn mysql_cdc_outbox_wildcard_tables() -> Result<()> {
    let (db_name, pool, dsn) = mysql_setup("outbox_wild").await?;
    let mut conn = pool.get_conn().await?;
    conn.query_drop(format!("USE {}", db_name)).await?;
    conn.query_drop(
        r#"CREATE TABLE outbox (
            id INT AUTO_INCREMENT PRIMARY KEY,
            aggregate_type VARCHAR(64),
            event_type VARCHAR(64),
            payload JSON
        )"#,
    )
    .await?;
    conn.query_drop(
        "CREATE TABLE audit_log (id INT PRIMARY KEY, msg VARCHAR(256))",
    )
    .await?;

    let src = make_source(
        "outbox_wild",
        &dsn,
        vec![
            format!("{}.outbox", db_name),
            format!("{}.audit_log", db_name),
        ],
        AllowList::new(&["*.outbox".to_string()]),
    )
    .await;
    let (mut rx, handle) = start_source(src).await?;

    conn.query_drop(
        r#"INSERT INTO outbox (aggregate_type, event_type, payload)
           VALUES ('Order', 'Created', '{"id": 1}')"#,
    )
    .await?;
    conn.query_drop("INSERT INTO audit_log (id, msg) VALUES (1, 'login')")
        .await?;

    let events =
        collect_events_until(&mut rx, Duration::from_secs(15), |evts| {
            let has_outbox = evts.iter().any(|e| e.source.table == "outbox");
            let has_audit = evts.iter().any(|e| e.source.table == "audit_log");
            has_outbox && has_audit
        })
        .await;

    let outbox_ev = events.iter().find(|e| e.source.table == "outbox").unwrap();
    let audit_ev = events
        .iter()
        .find(|e| e.source.table == "audit_log")
        .unwrap();

    assert_eq!(outbox_ev.source.schema.as_deref(), Some("__outbox"));
    assert_ne!(audit_ev.source.schema.as_deref(), Some("__outbox"));
    info!("✓ wildcard *.outbox matches outbox but not audit_log");

    handle.stop();
    let _ = handle.join().await;
    mysql_drop_db(&pool, &db_name).await;
    Ok(())
}

/// Test full outbox pipeline: source capture → OutboxProcessor → transformed event.
#[tokio::test]
#[ignore = "requires docker"]
async fn mysql_cdc_outbox_full_pipeline() -> Result<()> {
    use deltaforge_config::{
        OUTBOX_SCHEMA_SENTINEL, OutboxColumns, OutboxProcessorCfg,
    };
    use deltaforge_core::Processor;
    use processors::OutboxProcessor;
    use std::collections::HashMap;

    let (db_name, pool, dsn) = mysql_setup("outbox_pipe").await?;
    let mut conn = pool.get_conn().await?;
    conn.query_drop(format!("USE {}", db_name)).await?;
    conn.query_drop(
        r#"CREATE TABLE outbox (
            id INT AUTO_INCREMENT PRIMARY KEY,
            aggregate_type VARCHAR(64),
            aggregate_id VARCHAR(64),
            event_type VARCHAR(64),
            payload JSON
        )"#,
    )
    .await?;
    conn.query_drop(
        "CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(64))",
    )
    .await?;

    let src = make_source(
        "outbox_pipe",
        &dsn,
        vec![format!("{}.outbox", db_name), format!("{}.orders", db_name)],
        AllowList::new(&[format!("{}.outbox", db_name)]),
    )
    .await;
    let (mut rx, handle) = start_source(src).await?;

    conn.query_drop(
        r#"INSERT INTO outbox (aggregate_type, aggregate_id, event_type, payload)
           VALUES ('Order', '42', 'OrderCreated', '{"order_id": 42, "total": 99.99}')"#,
    )
    .await?;
    conn.query_drop("INSERT INTO orders (id, sku) VALUES (1, 'sku-1')")
        .await?;

    let raw_events =
        collect_events_until(&mut rx, Duration::from_secs(15), |evts| {
            let has_outbox = evts.iter().any(|e| {
                e.source.schema.as_deref() == Some(OUTBOX_SCHEMA_SENTINEL)
            });
            let has_table = evts.iter().any(|e| e.source.table == "orders");
            has_outbox && has_table
        })
        .await;
    assert!(raw_events.len() >= 2, "should have outbox + table events");
    let raw_events_clone = raw_events.clone();

    // Run through processor
    let proc = OutboxProcessor::new(
        OutboxProcessorCfg {
            id: "outbox".into(),
            tables: vec![],
            columns: OutboxColumns::default(),
            topic: Some("${aggregate_type}.${event_type}".into()),
            default_topic: Some("events.unrouted".into()),
            key: None,
            additional_headers: HashMap::new(),
            raw_payload: false,
            strict: false,
        },
        String::new(),
    )?;

    let ctx = BatchContext::from_batch(&raw_events);
    let processed = proc.process(raw_events, &ctx).await?;

    // Outbox event should be transformed
    let outbox_ev = processed
        .iter()
        .find(|e| {
            e.routing.as_ref().and_then(|r| r.topic.as_deref())
                == Some("Order.OrderCreated")
        })
        .expect("should have routed outbox event");
    assert!(
        outbox_ev.source.schema.is_none(),
        "sentinel should be cleared"
    );
    let after = test_common::row_view(outbox_ev.after.as_ref().unwrap());
    assert_eq!(after["order_id"], 42);
    assert_eq!(after["total"], 99.99);
    let headers = outbox_ev
        .routing
        .as_ref()
        .unwrap()
        .headers
        .as_ref()
        .unwrap();
    assert_eq!(headers.get("df-aggregate-type").unwrap(), "Order");
    assert_eq!(headers.get("df-aggregate-id").unwrap(), "42");
    assert_eq!(headers.get("df-event-type").unwrap(), "OrderCreated");
    assert_eq!(headers.get("df-source-kind").unwrap(), "outbox");
    assert_eq!(
        outbox_ev.routing.as_ref().unwrap().key.as_deref(),
        Some("42"),
        "routing key should default to aggregate_id"
    );
    info!(
        "✓ outbox event transformed: topic, payload, headers, key, provenance"
    );

    // Normal table event should pass through unchanged
    let table_ev = processed
        .iter()
        .find(|e| e.source.table == "orders")
        .expect("table event should pass through");
    assert!(
        table_ev.routing.is_none(),
        "table event should have no routing"
    );
    assert_eq!(
        test_common::row_view(table_ev.after.as_ref().unwrap())["sku"],
        "sku-1"
    );
    info!("✓ normal table event passes through processor unchanged");

    // --- raw_payload mode: re-process cloned raw events ---
    let raw_proc = OutboxProcessor::new(
        OutboxProcessorCfg {
            id: "outbox-raw".into(),
            tables: vec![],
            columns: OutboxColumns::default(),
            topic: Some("${aggregate_type}.${event_type}".into()),
            default_topic: Some("events.unrouted".into()),
            key: None,
            additional_headers: HashMap::new(),
            raw_payload: true,
            strict: false,
        },
        String::new(),
    )?;

    let ctx = BatchContext::from_batch(&raw_events_clone);
    let raw_processed = raw_proc.process(raw_events_clone, &ctx).await?;

    let raw_outbox_ev = raw_processed
        .iter()
        .find(|e| {
            e.routing.as_ref().and_then(|r| r.topic.as_deref())
                == Some("Order.OrderCreated")
        })
        .expect("should have routed outbox event in raw mode");
    assert!(
        raw_outbox_ev.routing.as_ref().unwrap().raw_payload,
        "raw_payload flag should be set on outbox event"
    );
    assert_eq!(
        test_common::row_view(raw_outbox_ev.after.as_ref().unwrap())["order_id"],
        42,
        "payload should still be extracted"
    );

    let raw_table_ev = raw_processed
        .iter()
        .find(|e| e.source.table == "orders")
        .expect("table event should pass through in raw mode");
    assert!(
        raw_table_ev.routing.as_ref().is_none_or(|r| !r.raw_payload),
        "raw_payload flag should NOT be set on table event"
    );
    info!("✓ raw_payload flag set on outbox, not on table event");

    handle.stop();
    let _ = handle.join().await;
    mysql_drop_db(&pool, &db_name).await;
    Ok(())
}

/// Seed a source at `checkpoint`, stream the events, and return the provisional
/// stable EventIds (as strings) for each event in order.
async fn replay_stable_ids(
    dsn: &str,
    db: &str,
    checkpoint: MySqlCheckpoint,
    want: usize,
) -> Result<Vec<String>> {
    let store: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let src = make_source(
        "replay",
        dsn,
        vec![format!("{db}.t")],
        AllowList::default(),
    )
    .await;
    // Resume from the pre-write checkpoint so each run re-reads the same events.
    store.put(&src.id, checkpoint).await?;

    let (tx, mut rx) = test_common::acked_channel(&src, &store, &src.id, 128);
    let handle = src.run(tx, store).await;
    wait_for_source_ready(&handle, Duration::from_secs(10)).await?;
    let events =
        collect_events_until(&mut rx, Duration::from_secs(15), |evs| {
            evs.len() >= want
        })
        .await;
    handle.cancel.cancel();

    events
        .iter()
        .map(|e| {
            mysql_row_event_id(&e.source)
                .map(|id| id.to_string())
                .map_err(|err| anyhow::anyhow!(err))
        })
        .collect()
}

/// Provisional stable EventIds must be identical when the same binlog events are
/// re-read from the same prior checkpoint, and must not collide across multiple
/// rows events in one transaction (identical row ordinals, different positions).
#[tokio::test]
#[ignore = "requires docker"]
async fn stable_event_ids_are_replay_stable() -> Result<()> {
    let (db_name, pool, dsn) = mysql_setup("stable_ids").await?;
    let mut conn = pool.get_conn().await?;
    conn.query_drop(format!("USE {}", db_name)).await?;
    conn.query_drop("CREATE TABLE t (id INT PRIMARY KEY, v VARCHAR(32))")
        .await?;

    // Capture the binlog coordinates + executed GTID set BEFORE the writes
    // (MySQL 8.4: SHOW BINARY LOG STATUS).
    let status: mysql_async::Row = conn
        .query_first("SHOW BINARY LOG STATUS")
        .await?
        .expect("binary log status");
    let checkpoint = MySqlCheckpoint {
        lineage: None,
        file: status.get("File").unwrap(),
        pos: status.get("Position").unwrap(),
        gtid_set: status
            .get::<String, _>("Executed_Gtid_Set")
            .filter(|s| !s.is_empty()),
        snapshot_completed: None,
        snapshot_chain: None,
        commit_version: None,
    };

    // One transaction, three rows events (insert 2 / update 1 / delete 1) → one
    // GTID, three distinct end_log_pos.
    conn.query_drop("BEGIN").await?;
    conn.query_drop("INSERT INTO t VALUES (1,'a'),(2,'b')")
        .await?;
    conn.query_drop("UPDATE t SET v='x' WHERE id=1").await?;
    conn.query_drop("DELETE FROM t WHERE id=2").await?;
    conn.query_drop("COMMIT").await?;

    let ids_a =
        replay_stable_ids(&dsn, &db_name, checkpoint.clone(), 4).await?;
    let ids_b = replay_stable_ids(&dsn, &db_name, checkpoint, 4).await?;

    assert_eq!(
        ids_a.len(),
        4,
        "insert(2)+update(1)+delete(1), got {ids_a:?}"
    );
    assert_eq!(
        ids_a, ids_b,
        "ids must be identical across reconnect/replay"
    );

    let unique: std::collections::HashSet<_> = ids_a.iter().collect();
    assert_eq!(
        unique.len(),
        4,
        "no collision across rows events despite reset ordinals: {ids_a:?}"
    );
    for id in &ids_a {
        assert!(id.starts_with("dfid:v1:myrow:"), "GTID form expected: {id}");
    }

    mysql_drop_db(&pool, &db_name).await;
    Ok(())
}

// ============================================================================
// Final stable-ID acceptance: DDL + derived-event identity across replay
// ============================================================================

/// Replay the source from `checkpoint` and return the first DDL event's id.
async fn replay_ddl_id(
    dsn: &str,
    db: &str,
    checkpoint: MySqlCheckpoint,
) -> Result<String> {
    let store: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let src = make_source(
        "replay-ddl",
        dsn,
        vec![format!("{db}.t")],
        AllowList::default(),
    )
    .await;
    store.put(&src.id, checkpoint).await?;
    let (tx, mut rx) = test_common::acked_channel(&src, &store, &src.id, 128);
    let handle = src.run(tx, store).await;
    wait_for_source_ready(&handle, Duration::from_secs(10)).await?;
    let events =
        collect_events_until(&mut rx, Duration::from_secs(15), |evs| {
            evs.iter().any(|e| e.ddl.is_some())
        })
        .await;
    handle.cancel.cancel();
    let ddl = events
        .iter()
        .find(|e| e.ddl.is_some())
        .ok_or_else(|| anyhow::anyhow!("no DDL event observed"))?;
    ddl.event_id
        .map(|id| id.to_string())
        .ok_or_else(|| anyhow::anyhow!("DDL event missing event_id"))
}

/// A DDL event's stable id must be identical when the same binlog is re-read.
#[tokio::test]
#[ignore = "requires docker"]
async fn ddl_event_ids_are_replay_stable() -> Result<()> {
    let (db_name, pool, dsn) = mysql_setup("ddl_stable").await?;
    let mut conn = pool.get_conn().await?;
    conn.query_drop(format!("USE {}", db_name)).await?;
    conn.query_drop("CREATE TABLE t (id INT PRIMARY KEY, v VARCHAR(32))")
        .await?;

    // Checkpoint BEFORE the DDL so each run re-reads the same ALTER event.
    let status: mysql_async::Row = conn
        .query_first("SHOW BINARY LOG STATUS")
        .await?
        .expect("binary log status");
    let checkpoint = MySqlCheckpoint {
        lineage: None,
        file: status.get("File").unwrap(),
        pos: status.get("Position").unwrap(),
        gtid_set: status
            .get::<String, _>("Executed_Gtid_Set")
            .filter(|s| !s.is_empty()),
        snapshot_completed: None,
        snapshot_chain: None,
        commit_version: None,
    };

    conn.query_drop("ALTER TABLE t ADD COLUMN c INT").await?;

    let a = replay_ddl_id(&dsn, &db_name, checkpoint.clone()).await?;
    let b = replay_ddl_id(&dsn, &db_name, checkpoint).await?;
    assert_eq!(a, b, "DDL id must be identical across reconnect/replay");
    assert!(a.starts_with("dfid:v1:ddl:"), "ddl-class id expected: {a}");

    mysql_drop_db(&pool, &db_name).await;
    Ok(())
}

/// Replay source rows from `checkpoint`, run them through a JS processor that
/// derives one extra event per input, and return the derived (synthetic) ids.
async fn replay_derived_ids(
    dsn: &str,
    db: &str,
    checkpoint: MySqlCheckpoint,
    want_rows: usize,
) -> Result<Vec<String>> {
    use deltaforge_core::{EventClass, Processor};
    use processors::JsProcessor;

    let store: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let src = make_source(
        "replay-derived",
        dsn,
        vec![format!("{db}.t")],
        AllowList::default(),
    )
    .await;
    store.put(&src.id, checkpoint).await?;
    let (tx, mut rx) = test_common::acked_channel(&src, &store, &src.id, 128);
    let handle = src.run(tx, store).await;
    wait_for_source_ready(&handle, Duration::from_secs(10)).await?;
    let events =
        collect_events_until(&mut rx, Duration::from_secs(15), |evs| {
            evs.len() >= want_rows
        })
        .await;
    handle.cancel.cancel();

    // Compose source → processor: derive one extra event per input row.
    let js = r#"function processBatch(e){
        const out = [];
        for (const x of e) { out.push(x); out.push(derive(x, { ...x })); }
        return out;
    }"#;
    let proc = JsProcessor::new("derive".into(), js.into(), None)?;
    let ctx = BatchContext::from_batch(&events);
    let out = proc.process(events, &ctx).await?;

    Ok(out
        .iter()
        .filter(|e| {
            e.event_id
                .map(|id| id.class() == EventClass::Syn)
                .unwrap_or(false)
        })
        .map(|e| e.event_id.unwrap().to_string())
        .collect())
}

/// Pipeline composition: a derived event's id must be identical across replay -
/// stable parent id ∘ constant processor digest ∘ deterministic ordinal.
#[tokio::test]
#[ignore = "requires docker"]
async fn derived_event_ids_are_replay_stable() -> Result<()> {
    let (db_name, pool, dsn) = mysql_setup("derived_stable").await?;
    let mut conn = pool.get_conn().await?;
    conn.query_drop(format!("USE {}", db_name)).await?;
    conn.query_drop("CREATE TABLE t (id INT PRIMARY KEY, v VARCHAR(32))")
        .await?;

    let status: mysql_async::Row = conn
        .query_first("SHOW BINARY LOG STATUS")
        .await?
        .expect("binary log status");
    let checkpoint = MySqlCheckpoint {
        lineage: None,
        file: status.get("File").unwrap(),
        pos: status.get("Position").unwrap(),
        gtid_set: status
            .get::<String, _>("Executed_Gtid_Set")
            .filter(|s| !s.is_empty()),
        snapshot_completed: None,
        snapshot_chain: None,
        commit_version: None,
    };

    conn.query_drop("INSERT INTO t VALUES (1,'a'),(2,'b')")
        .await?;

    let a = replay_derived_ids(&dsn, &db_name, checkpoint.clone(), 2).await?;
    let b = replay_derived_ids(&dsn, &db_name, checkpoint, 2).await?;
    assert_eq!(a.len(), 2, "one derived event per input row, got {a:?}");
    assert_eq!(
        a, b,
        "derived ids must be identical across reconnect/replay"
    );
    let unique: std::collections::HashSet<_> = a.iter().collect();
    assert_eq!(unique.len(), 2, "derived ids must be distinct: {a:?}");
    for id in &a {
        assert!(id.starts_with("dfid:v1:syn:"), "synthetic id: {id}");
    }

    mysql_drop_db(&pool, &db_name).await;
    Ok(())
}

/// The shared container's readiness wait: what it retries, and that it is
/// bounded (no Docker; paused time).
mod readiness {
    use super::test_common::{
        AttemptClass, NotReady, mysql_attempt_class, until_ready,
    };
    use mysql_async::{DriverError, Error, IoError, ServerError};
    use std::io::ErrorKind;
    use std::sync::atomic::{AtomicU32, Ordering};
    use tokio::time::{Duration, Instant};

    fn io(kind: ErrorKind) -> Error {
        Error::Io(IoError::Io(kind.into()))
    }

    fn server(code: u16) -> Error {
        Error::Server(ServerError {
            code,
            message: "m".into(),
            state: "HY000".into(),
        })
    }

    #[test]
    fn startup_errors_are_transient_and_misconfiguration_is_not() {
        for e in [
            io(ErrorKind::ConnectionRefused),
            io(ErrorKind::ConnectionReset),
            io(ErrorKind::UnexpectedEof),
            Error::Driver(DriverError::ConnectionClosed),
            server(1040),
            server(1053),
        ] {
            assert_eq!(mysql_attempt_class(&e), AttemptClass::Transient, "{e}");
        }
        let url: Error =
            mysql_async::Opts::from_url("nonsense").unwrap_err().into();
        for e in [server(1045), server(1049), url] {
            assert_eq!(mysql_attempt_class(&e), AttemptClass::Fatal, "{e}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn transient_errors_retry_until_success() {
        let n = AtomicU32::new(0);
        until_ready(
            Duration::from_secs(10),
            Duration::from_millis(500),
            || {
                let i = n.fetch_add(1, Ordering::SeqCst);
                async move {
                    if i < 2 {
                        Err(io(ErrorKind::ConnectionRefused))
                    } else {
                        Ok(())
                    }
                }
            },
        )
        .await
        .unwrap();
        assert_eq!(n.load(Ordering::SeqCst), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn a_non_transient_error_stops_at_once() {
        let n = AtomicU32::new(0);
        let r = until_ready(
            Duration::from_secs(10),
            Duration::from_millis(500),
            || {
                n.fetch_add(1, Ordering::SeqCst);
                async { Err(server(1045)) }
            },
        )
        .await;
        assert!(matches!(r, Err(NotReady::Fatal(_))), "{r:?}");
        assert_eq!(n.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn the_deadline_bounds_retries_and_reports_the_last_error() {
        let t0 = Instant::now();
        let r = until_ready(
            Duration::from_secs(10),
            Duration::from_millis(500),
            || async { Err(io(ErrorKind::ConnectionRefused)) },
        )
        .await;
        assert_eq!(t0.elapsed(), Duration::from_secs(10));
        match r {
            Err(NotReady::Deadline {
                attempts,
                last: Some(e),
            }) => {
                assert_eq!(attempts, 20);
                assert!(e.to_string().contains("refused"), "{e}");
            }
            other => panic!("{other:?}"),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_deadline_abandons_a_hung_attempt() {
        let t0 = Instant::now();
        let r = until_ready(
            Duration::from_secs(10),
            Duration::from_millis(500),
            std::future::pending::<Result<(), Error>>,
        )
        .await;
        assert_eq!(t0.elapsed(), Duration::from_secs(10));
        assert!(
            matches!(
                r,
                Err(NotReady::Deadline {
                    attempts: 1,
                    last: None
                })
            ),
            "{r:?}"
        );
    }
}

/// The sink checkpoints cannot be initialized at the start position: the
/// source stops before it streams and emits nothing.
#[tokio::test]
#[ignore = "requires docker"]
async fn startup_fails_closed_without_sink_checkpoints() -> Result<()> {
    let (db, pool, dsn) = mysql_setup("init_closed").await?;
    let mut conn = pool.get_conn().await?;
    conn.query_drop(format!("CREATE TABLE {db}.t (id INT PRIMARY KEY)"))
        .await?;
    let shared_store = make_storage_backend().await;
    let src = MySqlSource {
        id: "init-closed".into(),
        dsn: dsn.into(),
        tables: vec![format!("{db}.t")],
        tenant: "acme".into(),
        pipeline: "test".to_string(),
        registry: test_common::registry_on(&shared_store).await,
        registry_scope: sources::registry_scope::SharedRegistryScope::default(),
        outbox_tables: AllowList::default(),
        snapshot_cfg: SnapshotCfg {
            mode: deltaforge_config::SnapshotMode::Never,
            ..Default::default()
        },
        backend: shared_store.clone(),
        on_schema_drift: deltaforge_config::OnSchemaDrift::Adapt,
        table_options: Default::default(),
        rotation: None,
        snapshot_cohort: Default::default(),
        proofs: Default::default(),
        type_mapping: deltaforge_core::TypeMapping::V2,
        decode_workers: None,
        selection_cache_bytes: None,
    };
    let ckpt = test_common::unwritable_sink_checkpoints(
        Arc::new(src.clone()),
        "init-closed",
    );
    let (tx, mut rx) = tokio::sync::mpsc::channel(16);
    let handle = src.run(tx, ckpt).await;
    conn.query_drop(format!("INSERT INTO {db}.t VALUES (1)"))
        .await?;
    test_common::assert_fails_closed_without_sink_checkpoints(handle, &mut rx)
        .await;
    mysql_drop_db(&pool, &db).await;
    Ok(())
}

/// The loader reads the run's shared DSN: once a rotation has replaced it
/// and the old credentials are revoked (password changed, every session of
/// them ended), a named-table reload connects with the new credentials.
#[tokio::test]
#[ignore = "requires docker"]
async fn mysql_loader_reloads_on_the_replaced_dsn() -> Result<()> {
    let (db_name, pool, _dsn) = mysql_setup("ldr_rot").await?;
    let user = format!(
        "ldr_{}",
        db_name.len()
            + db_name.bytes().map(u64::from).sum::<u64>() as usize % 100_000
    );
    let port = test_common::mysql_port().await;
    let user_dsn = |pw: &str| {
        format!(
            "mysql://{user}:{pw}@127.0.0.1:{port}/{db_name}?ssl-mode=DISABLED"
        )
    };
    let root_dsn = test_common::mysql_root_dsn().await;
    let mut root = mysql_async::Conn::new(
        sources::mysql::connect_opts(&root_dsn).unwrap(),
    )
    .await?;
    root.query_drop(format!("CREATE TABLE {db_name}.t (id INT PRIMARY KEY)"))
        .await?;
    root.query_drop(format!("DROP USER IF EXISTS '{user}'@'%'"))
        .await?;
    root.query_drop(format!(
        "CREATE USER '{user}'@'%' IDENTIFIED BY 'pw-before'"
    ))
    .await?;
    root.query_drop(format!("GRANT SELECT ON *.* TO '{user}'@'%'"))
        .await?;
    let scope = sources::registry_scope::SharedRegistryScope::new("test");
    sources::mysql::establish_registry_scope(
        &root_dsn,
        &make_storage_backend().await,
        &scope,
        "acme",
        "test",
    )
    .await?;
    let shared = sources::credentials::SharedDsn::from(user_dsn("pw-before"));
    let loader = MySqlSchemaLoader::new(
        shared.clone(),
        make_registry().await,
        "acme",
        "acme",
        scope,
    );
    loader.load_schema(&db_name, "t").await?;

    // Rotate: the old password stops working and its sessions end.
    root.query_drop(format!(
        "ALTER USER '{user}'@'%' IDENTIFIED BY 'pw-after'"
    ))
    .await?;
    let ids: Vec<u64> = root
        .exec(
            "SELECT ID FROM information_schema.PROCESSLIST WHERE USER = ?",
            (user.as_str(),),
        )
        .await?;
    for id in ids {
        root.query_drop(format!("KILL {id}")).await.ok();
    }
    shared.replace(user_dsn("pw-after").into());

    let fetches = loader.live_fetch_count();
    loader.reload_schema(&db_name, "t").await?;
    assert_eq!(
        loader.live_fetch_count(),
        fetches + 1,
        "the reload read the live catalog"
    );

    root.query_drop(format!("DROP USER '{user}'@'%'")).await?;
    root.disconnect().await.ok();
    mysql_drop_db(&pool, &db_name).await;
    Ok(())
}

/// A server certificate the source does not trust stops it at once with a
/// TLS error: a configuration or identity problem, never retried.
#[tokio::test]
#[ignore = "requires docker"]
async fn mysql_untrusted_server_certificate_stops_the_source() -> Result<()> {
    let (db_name, pool, dsn) = mysql_setup("tls_untrusted").await?;
    let mut conn = pool.get_conn().await?;
    conn.query_drop(format!("USE {db_name}")).await?;
    conn.query_drop("CREATE TABLE t (id INT PRIMARY KEY)")
        .await?;

    // Another CA than the one that signed the server's certificate.
    let other = {
        use rcgen::{BasicConstraints, CertificateParams, IsCa, KeyPair};
        let mut p = CertificateParams::new(Vec::<String>::new())?;
        p.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let ca = p.self_signed(&KeyPair::generate()?)?;
        let path = std::env::temp_dir()
            .join(format!("df-mysql-other-ca-{}.pem", std::process::id()));
        std::fs::write(&path, ca.pem())?;
        path.display().to_string()
    };
    let bad = dsn.replace(&test_common::test_tls().ca_file, &other);
    let src = make_source(
        "tls-untrusted",
        &bad,
        vec![format!("{db_name}.t")],
        AllowList::default(),
    )
    .await;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let (tx, _rx) = test_common::acked_channel(&src, &ckpt, &src.id, 128);
    let handle = src.run(tx, ckpt).await;
    let result = tokio::time::timeout(Duration::from_secs(60), handle.join)
        .await
        .expect("a TLS failure stops the source, it is not retried")
        .expect("the source task ends");
    let err = result.expect_err("the source fails");
    let text = format!("{err}");
    assert!(text.contains("TLS") || text.contains("tls"), "{text}");
    assert!(text.contains("UnknownIssuer"), "names the reason: {text}");

    mysql_drop_db(&pool, &db_name).await;
    Ok(())
}
