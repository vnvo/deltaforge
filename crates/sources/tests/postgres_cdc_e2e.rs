//! PostgreSQL CDC e2e tests. Run with:
//! `cargo test -p sources --test postgres_cdc_e2e -- --include-ignored --nocapture --test-threads=1`
//!

use anyhow::Result;
use checkpoints::{CheckpointStore, MemCheckpointStore};
use common::AllowList;
use ctor::dtor;
use deltaforge_core::{
    BatchContext, CanonicalValue, Event, Op, Source, SourceHandle, SourceItem,
};

use sources::postgres::{PostgresSource, pg_row_event_id};
use std::sync::Arc;
use std::time::Instant;
use tokio::{
    sync::mpsc,
    time::{Duration, sleep, timeout},
};
use tracing::info;

mod test_common;
use test_common::{
    PG_CDC_USER, PG_CONTAINER, init_test_tracing, make_registry, pg_admin_dsn,
    pg_cdc_dsn, pg_drop_db, pg_get_container, pg_port, pg_setup,
};

use crate::test_common::make_storage_backend;

#[dtor]
fn cleanup() {
    if let Some(c) = PG_CONTAINER.get() {
        std::process::Command::new("docker")
            .args(["rm", "-f", c.0.id()])
            .output()
            .ok();
    }
}

/// Drop a replication slot if it exists, so that a snapshot source creates
/// its own owned slot on the next run. A stopped source can keep the slot
/// active for a short time after `join` returns (the server ends the
/// walsender later), and PostgreSQL refuses to drop an active slot. So this
/// waits until the slot is inactive, then drops it, and panics if the slot
/// is still there: a slot left behind makes the next run fail closed.
async fn drop_repl_slot(client: &tokio_postgres::Client, slot: &str) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let active = client
            .query_opt(
                "SELECT active FROM pg_replication_slots WHERE slot_name = $1",
                &[&slot],
            )
            .await
            .unwrap_or_else(|e| panic!("read slot {slot}: {e:?}"));
        match active {
            None => return,
            Some(row) if !row.get::<_, bool>(0) => break,
            Some(_) if Instant::now() < deadline => {
                sleep(Duration::from_millis(100)).await;
            }
            Some(_) => panic!("slot {slot} is still active after 30 s"),
        }
    }
    client
        .batch_execute(&format!(
            "SELECT pg_drop_replication_slot('{slot}') WHERE EXISTS \
             (SELECT 1 FROM pg_replication_slots WHERE slot_name='{slot}')"
        ))
        .await
        .unwrap_or_else(|e| panic!("drop slot {slot}: {e:?}"));
}

/// Create only the publication (and clear any stale slot). Snapshot-mode sources
/// establish the replication slot themselves via `prepare_snapshot_slot_anchor`
/// to record durable ownership and anchor at the slot's consistent point;
/// pre-creating the slot would fail closed ("cannot prove exclusive ownership").
/// CDC-only tests that stream from a pre-existing slot use `create_pub_slot`.
async fn create_publication_only(
    client: &tokio_postgres::Client,
    pub_name: &str,
    slot: &str,
    tables: &[&str],
) -> Result<()> {
    drop_repl_slot(client, slot).await;
    sources::postgres::postgres_publication::fixtures::recreate_registered(
        client, pub_name, tables,
    )
    .await?;
    Ok(())
}

/// Create the publication and pre-create the replication slot. For CDC-only
/// (`snapshot.mode = never`) tests that stream from an operator-provisioned slot.
/// Snapshot-mode tests must use [`create_publication_only`] instead.
async fn create_pub_slot(
    client: &tokio_postgres::Client,
    pub_name: &str,
    slot: &str,
    tables: &[&str],
) -> Result<()> {
    create_publication_only(client, pub_name, slot, tables).await?;
    client
        .batch_execute(&format!(
            "SELECT pg_create_logical_replication_slot('{slot}', 'pgoutput')"
        ))
        .await?;
    Ok(())
}

async fn cleanup_repl(
    client: &tokio_postgres::Client,
    pub_name: &str,
    slot: &str,
) {
    sources::postgres::postgres_publication::fixtures::release_all(client)
        .await
        .ok();
    client
        .execute(&format!("DROP PUBLICATION IF EXISTS {pub_name}"), &[])
        .await
        .ok();
    client.batch_execute(&format!("SELECT pg_drop_replication_slot('{slot}') WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name='{slot}')")).await.ok();
}

async fn wait_ready(handle: &SourceHandle, dur: Duration) -> Result<()> {
    let deadline = Instant::now() + dur;
    while Instant::now() < deadline {
        if handle.join.is_finished() {
            return Err(anyhow::anyhow!(
                "Source task died before becoming ready"
            ));
        }
        sleep(Duration::from_millis(100)).await;
    }
    Ok(())
}

async fn collect_until<F>(
    rx: &mut mpsc::Receiver<SourceItem>,
    dur: Duration,
    pred: F,
) -> Vec<Event>
where
    F: Fn(&[Event]) -> bool,
{
    let mut events = Vec::new();
    let deadline = Instant::now() + dur;
    while Instant::now() < deadline {
        match timeout(Duration::from_millis(100), rx.recv()).await {
            Ok(Some(SourceItem::Event(e))) => {
                events.push(*e);
                if pred(&events) {
                    return events;
                }
            }
            _ => continue,
        }
    }
    events
}

/// Receive the next data event, skipping transaction-commit markers.
async fn next_event(
    rx: &mut mpsc::Receiver<SourceItem>,
    dur: Duration,
) -> Option<Event> {
    let deadline = Instant::now() + dur;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        match timeout(remaining, rx.recv()).await {
            Ok(Some(SourceItem::Event(e))) => return Some(*e),
            Ok(Some(SourceItem::TxBegin { .. })) => continue,
            Ok(Some(SourceItem::TxCommit { .. })) => continue,
            // Row-less progress (idle checkpoints) between transactions.
            Ok(Some(SourceItem::Boundary { .. })) => continue,
            _ => return None,
        }
    }
}

fn has_id(e: &Event, id: i32) -> bool {
    e.after
        .as_ref()
        .map(test_common::row_view)
        .and_then(|v| v.get("id").cloned())
        .and_then(|v| v.as_i64())
        .map(|v| v == id as i64)
        .unwrap_or(false)
        || e.before
            .as_ref()
            .map(test_common::row_view)
            .and_then(|v| v.get("id").cloned())
            .and_then(|v| v.as_i64())
            .map(|v| v == id as i64)
            .unwrap_or(false)
}

// =============================================================================
// DEBEZIUM-COMPATIBLE ENVELOPE HELPERS
// =============================================================================

/// Helper to check if event is a create/insert operation.
/// Debezium uses Op::Create ('c') for insert operations.
fn is_create_op(e: &Event) -> bool {
    matches!(e.op, Op::Create)
}

/// Helper to verify Debezium-compatible source info envelope.
/// Validates the required fields in the source block.
fn verify_source_envelope(e: &Event, expected_connector: &str) {
    // Verify source info fields (Debezium-compatible envelope)
    assert_eq!(
        e.source.connector, expected_connector,
        "connector should be {}",
        expected_connector
    );
    assert!(
        !e.source.name.is_empty(),
        "source name (pipeline) should not be empty"
    );
    assert!(e.source.ts_ms > 0, "source timestamp should be positive");
    assert!(
        !e.source.table.is_empty(),
        "source table should not be empty"
    );

    // Position should have LSN for PostgreSQL
    if let Some(ref lsn) = e.source.position.lsn {
        assert!(!lsn.is_empty(), "LSN should not be empty when present");
    }
}

/// Helper to verify transaction metadata when present.
fn verify_transaction_if_present(e: &Event) {
    if let Some(ref tx) = e.transaction {
        assert!(
            !tx.id.is_empty(),
            "transaction id should not be empty when transaction is present"
        );
    }
}

/// Verify complete event structure including envelope and optional transaction.
fn verify_event_envelope(e: &Event, expected_connector: &str) {
    verify_source_envelope(e, expected_connector);
    verify_transaction_if_present(e);
}

// =============================================================================
// TEST HELPERS
// =============================================================================

/// Build a PostgresSource with constant defaults (tenant=acme, pipeline=test,
/// fresh InMemoryRegistry). `checkpoint_key` is derived as `pg-{id}`.
async fn make_source(
    id: &str,
    db: &str,
    slot: &str,
    publication: &str,
    tables: Vec<String>,
    outbox_prefixes: AllowList,
) -> PostgresSource {
    PostgresSource {
        max_message_size: None,
        activation_capture_concurrency: 0,
        max_stream_relations: deltaforge_config::DEFAULT_MAX_STREAM_RELATIONS,
        idle_checkpoint_secs: deltaforge_config::DEFAULT_IDLE_CHECKPOINT_SECS,
        id: id.into(),
        dsn: pg_cdc_dsn(db).await.into(),
        slot: slot.into(),
        publication: publication.into(),
        tables,
        tenant: "acme".into(),
        pipeline: "test".into(),
        registry: make_registry().await,
        registry_scope: sources::registry_scope::SharedRegistryScope::default(),
        outbox_prefixes,
        snapshot_cfg: deltaforge_config::SnapshotCfg::default(),
        backend: make_storage_backend().await,
        on_schema_drift: deltaforge_config::OnSchemaDrift::Adapt,
        table_options: Default::default(),
        rotation: None,
        snapshot_cohort: Default::default(),
        type_mapping: deltaforge_core::TypeMapping::V2,
    }
}

/// Start a source with a fresh checkpoint store, wait for ready, warm up 2s.
/// Returns (rx, handle).
async fn start_source(
    src: PostgresSource,
) -> Result<(mpsc::Receiver<SourceItem>, SourceHandle)> {
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let (tx, rx) = test_common::acked_channel(&src, &ckpt, &src.id, 128);
    let handle = src.run(tx, ckpt).await;
    wait_ready(&handle, Duration::from_secs(10)).await?;
    sleep(Duration::from_secs(2)).await;
    Ok((rx, handle))
}

/// Build a CDC-only source (no snapshot) with an explicit drift policy, sharing a
/// registry + backend across runs so the persisted schema survives restarts (as a
/// durable registry does in production - the basis for startup drift detection).
async fn configured_source(
    id: &str,
    db: &str,
    slot: &str,
    publication: &str,
    drift: deltaforge_config::OnSchemaDrift,
    registry: Arc<storage::DurableSchemaRegistry>,
    backend: storage::ArcStorageBackend,
) -> PostgresSource {
    configured_source_over(
        id,
        db,
        slot,
        publication,
        vec!["public.orders".into()],
        drift,
        registry,
        backend,
    )
    .await
}

/// [`configured_source`] over `tables` instead of `public.orders`.
#[allow(clippy::too_many_arguments)]
async fn configured_source_over(
    id: &str,
    db: &str,
    slot: &str,
    publication: &str,
    tables: Vec<String>,
    drift: deltaforge_config::OnSchemaDrift,
    registry: Arc<storage::DurableSchemaRegistry>,
    backend: storage::ArcStorageBackend,
) -> PostgresSource {
    let mut src =
        make_source(id, db, slot, publication, tables, AllowList::default())
            .await;
    src.on_schema_drift = drift;
    src.snapshot_cfg = deltaforge_config::SnapshotCfg {
        mode: deltaforge_config::SnapshotMode::Never,
        ..Default::default()
    };
    src.registry = registry;
    src.backend = backend;
    src
}

/// A registry + its backing store, shared across a test's runs.
async fn shared_registry() -> (
    Arc<storage::DurableSchemaRegistry>,
    storage::ArcStorageBackend,
) {
    let backend = make_storage_backend().await;
    let registry = storage::DurableSchemaRegistry::new(backend.clone())
        .await
        .expect("registry");
    (registry, backend)
}

/// Every registered version of `schema.table` under source `id` and the
/// connected database's lineage.
async fn registered_versions(
    client: &tokio_postgres::Client,
    registry: &storage::DurableSchemaRegistry,
    id: &str,
    schema: &str,
    table: &str,
) -> Result<Vec<schema_registry::SchemaVersion>> {
    let row = client
        .query_one(
            "SELECT system_identifier, (SELECT oid::int8 FROM pg_database \
             WHERE datname = current_database()) FROM pg_control_system()",
            &[],
        )
        .await?;
    let lineage = storage::adapters::LineageDescriptor::Postgres {
        system_identifier: row.get::<_, i64>(0) as u64,
        database_oid: row.get::<_, i64>(1) as u64,
    };
    let key = storage::adapters::SchemaKey::new(
        "acme",
        id,
        lineage.lineage_hash().as_str(),
        schema,
        table,
    );
    Ok(registry.history_page(&key, None, 1000).await?.versions)
}

/// Drain every `SourceItem` available within `dur` (stops early when the channel
/// closes, e.g. after the source task ends).
async fn drain_items(
    rx: &mut mpsc::Receiver<SourceItem>,
    dur: Duration,
) -> Vec<SourceItem> {
    let mut items = Vec::new();
    let deadline = Instant::now() + dur;
    while Instant::now() < deadline {
        match timeout(Duration::from_millis(100), rx.recv()).await {
            Ok(Some(item)) => items.push(item),
            Ok(None) => break,
            Err(_) => continue,
        }
    }
    items
}

// =============================================================================
// TESTS
// =============================================================================

/// Concurrent first uses of one table share one live load (single-flight),
/// and a reload refreshes only the tables in use: it never enumerates the
/// catalog (with no configured patterns, PostgreSQL previously reloaded every
/// base table).
#[tokio::test]
#[ignore = "requires docker"]
async fn postgres_loader_loads_once_and_reloads_only_tables_in_use()
-> Result<()> {
    let (db, client) = pg_setup("singleflight").await?;
    for t in ["used", "idle_a", "idle_b"] {
        client
            .execute(&format!("CREATE TABLE {t} (id INT PRIMARY KEY)"), &[])
            .await?;
    }
    let (loader, _scope) = test_common::pg_scoped_loader(
        &pg_admin_dsn(&db).await,
        make_registry().await,
        "acme",
    )
    .await?;

    let loads: Vec<_> = (0..16)
        .map(|_| {
            let loader = loader.clone();
            tokio::spawn(
                async move { loader.load_schema("public", "used").await },
            )
        })
        .collect();
    let mut versions = std::collections::BTreeSet::new();
    for load in loads {
        versions.insert(load.await??.registry_version);
    }
    assert_eq!(versions.len(), 1);
    assert_eq!(loader.live_fetch_count(), 1, "one load for 16 first uses");

    let reloaded = loader.reload_all(&[]).await?;
    assert_eq!(reloaded, [("public".to_string(), "used".to_string())]);
    assert_eq!(loader.live_fetch_count(), 2, "only the table in use");

    pg_drop_db(&db).await;
    Ok(())
}

/// With a cache smaller than the working set, an evicted table comes back
/// as exactly the version it resolved to (rebuilt from durable history, no
/// live read), even after the live table changed; only an explicit reload
/// resolves it again (and covers evicted tables in use).
#[tokio::test]
#[ignore = "requires docker"]
async fn postgres_evicted_schema_is_rebuilt_exactly() -> Result<()> {
    let (db, client) = pg_setup("evict").await?;
    for t in ["a", "b"] {
        client
            .execute(&format!("CREATE TABLE {t} (id INT PRIMARY KEY)"), &[])
            .await?;
    }
    let (loader, _scope) = test_common::pg_scoped_loader(
        &pg_admin_dsn(&db).await,
        make_registry().await,
        "acme",
    )
    .await?;
    let loader =
        loader.with_cache_budget(sources::registry_scope::CacheBudget {
            max_entries: 1,
            max_bytes: usize::MAX,
        });

    let first = loader.load_schema("public", "a").await?;
    loader.load_schema("public", "b").await?;
    assert_eq!(loader.cache_usage().await.2, 1, "a was evicted");
    client
        .execute("ALTER TABLE a ADD COLUMN note TEXT", &[])
        .await?;

    let fetches = loader.live_fetch_count();
    let again = loader.load_schema("public", "a").await?;
    assert_eq!(loader.live_fetch_count(), fetches, "no live read");
    assert_eq!(
        (again.registry_version, again.sequence, &again.fingerprint),
        (first.registry_version, first.sequence, &first.fingerprint)
    );
    assert_eq!(again.schema.columns.len(), 1);

    let mut reloaded = loader.reload_all(&[]).await?;
    reloaded.sort();
    assert_eq!(
        reloaded,
        [("public".into(), "a".into()), ("public".into(), "b".into())]
    );
    let fresh = loader.load_schema("public", "a").await?;
    assert_eq!(
        fresh.schema.columns.len(),
        2,
        "the reload resolved it again"
    );
    assert_ne!(fresh.registry_version, first.registry_version);

    pg_drop_db(&db).await;
    Ok(())
}

/// A snapshot expands its table patterns to exactly the tables CDC captures
/// (the row allow-list): a trailing `*` or `%` is a prefix, `_` is literal,
/// and a pattern without a schema spans every schema.
#[tokio::test]
#[ignore = "requires docker"]
async fn postgres_snapshot_patterns_match_cdc_filtering() -> Result<()> {
    let (db, client) = pg_setup("patterns").await?;
    client
        .batch_execute(
            "CREATE TABLE order_a (id INT PRIMARY KEY);
             CREATE TABLE order_b (id INT PRIMARY KEY);
             CREATE TABLE orderxb (id INT PRIMARY KEY);
             CREATE TABLE other (id INT PRIMARY KEY);
             CREATE SCHEMA s2;
             CREATE TABLE s2.order_a (id INT PRIMARY KEY);",
        )
        .await?;
    let (loader, _scope) = test_common::pg_scoped_loader(
        &pg_admin_dsn(&db).await,
        make_registry().await,
        "acme",
    )
    .await?;
    let catalog = loader.expand_patterns(&[]).await?;
    for (pattern, expected) in [
        (
            "public.order_*",
            vec![("public", "order_a"), ("public", "order_b")],
        ),
        (
            "public.order_%",
            vec![("public", "order_a"), ("public", "order_b")],
        ),
        ("order_a", vec![("public", "order_a"), ("s2", "order_a")]),
    ] {
        let mut got = loader.expand_patterns(&[pattern.to_string()]).await?;
        got.sort();
        let cdc = common::AllowList::new(&[pattern.to_string()]);
        let mut captured: Vec<_> = catalog
            .iter()
            .filter(|(s, t)| cdc.matches(s, t))
            .cloned()
            .collect();
        captured.sort();
        assert_eq!(got, captured, "{pattern}: snapshot differs from CDC");
        let expected: Vec<(String, String)> = expected
            .into_iter()
            .map(|(s, t)| (s.to_string(), t.to_string()))
            .collect();
        assert_eq!(got, expected, "{pattern}");
    }

    pg_drop_db(&db).await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires docker"]
async fn postgres_schema_loader() -> Result<()> {
    let (db, client) = pg_setup("schema").await?;

    client.execute("CREATE TABLE orders (id SERIAL PRIMARY KEY, sku VARCHAR(64) NOT NULL, price NUMERIC(10,2))", &[]).await?;
    client.execute("CREATE TABLE order_items (id SERIAL PRIMARY KEY, order_id INT, product VARCHAR(128))", &[]).await?;

    let registry = make_registry().await;
    let (loader, _scope) = test_common::pg_scoped_loader(
        &pg_admin_dsn(&db).await,
        registry.clone(),
        "acme",
    )
    .await?;

    // Single table load
    let loaded = loader.load_schema("public", "orders").await?;
    assert_eq!(loaded.schema.columns.len(), 3);
    assert!(!loaded.schema.column("sku").unwrap().nullable);
    assert!(loaded.schema.column("price").unwrap().nullable);
    info!("✓ schema load + nullable detection");

    // Wildcard expansion (use glob `*` — `%` is treated as literal)
    let tables = loader.preload(&["public.order*".to_string()]).await?;
    assert!(tables.len() >= 2);
    info!("✓ wildcard expansion");

    // DDL detection
    let fp1 = loader.load_schema("public", "orders").await?.fingerprint;
    client
        .execute("ALTER TABLE orders ADD COLUMN notes TEXT", &[])
        .await?;
    let fp2 = loader.reload_schema("public", "orders").await?.fingerprint;
    assert_ne!(fp1, fp2);
    info!("✓ DDL detection");

    pg_drop_db(&db).await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires docker"]
async fn postgres_cdc_basic_events() -> Result<()> {
    let (db, client) = pg_setup("basic").await?;

    client.execute("CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(64), payload JSONB)", &[]).await?;
    client
        .execute("ALTER TABLE orders REPLICA IDENTITY FULL", &[])
        .await?;
    client
        .execute(&format!("GRANT SELECT ON orders TO {PG_CDC_USER}"), &[])
        .await?;
    create_pub_slot(&client, "pub_basic", "slot_basic", &["orders"]).await?;

    let src = make_source(
        "basic",
        &db,
        "slot_basic",
        "pub_basic",
        vec!["public.orders".into()],
        AllowList::default(),
    )
    .await;
    let (mut rx, handle) = start_source(src).await?;

    client
        .execute("INSERT INTO orders VALUES (1, 'sku-1', '{\"a\":1}')", &[])
        .await?;
    client
        .execute("UPDATE orders SET sku='sku-1b' WHERE id=1", &[])
        .await?;
    client.execute("DELETE FROM orders WHERE id=1", &[]).await?;

    let events = collect_until(&mut rx, Duration::from_secs(15), |e| {
        e.iter().filter(|x| has_id(x, 1)).count() >= 3
    })
    .await;
    let by_id: Vec<_> = events.iter().filter(|e| has_id(e, 1)).collect();

    // Debezium uses Op::Create ('c') for inserts
    assert!(
        by_id.iter().any(|e| is_create_op(e)),
        "should have CREATE event"
    );
    assert!(
        by_id.iter().any(|e| matches!(e.op, Op::Update)),
        "should have UPDATE event"
    );
    assert!(
        by_id.iter().any(|e| matches!(e.op, Op::Delete)),
        "should have DELETE event"
    );
    info!("✓ CREATE/UPDATE/DELETE verified");

    // Verify Debezium-compatible envelope on all events
    for e in &by_id {
        verify_event_envelope(e, "postgresql");
    }
    info!("✓ Debezium-compatible envelope verified");

    // Verify CREATE event structure
    if let Some(create_ev) = by_id.iter().find(|e| is_create_op(e)) {
        assert!(create_ev.before.is_none(), "CREATE should not have before");
        assert!(create_ev.after.is_some(), "CREATE should have after");
        let after = test_common::row_view(create_ev.after.as_ref().unwrap());
        assert_eq!(after["id"], 1);
        assert_eq!(after["sku"], "sku-1");
        info!("✓ CREATE event payload verified");
    }

    // Verify UPDATE event structure
    if let Some(update_ev) = by_id.iter().find(|e| matches!(e.op, Op::Update)) {
        assert!(update_ev.before.is_some(), "UPDATE should have before");
        assert!(update_ev.after.is_some(), "UPDATE should have after");
        let before = test_common::row_view(update_ev.before.as_ref().unwrap());
        let after = test_common::row_view(update_ev.after.as_ref().unwrap());
        assert_eq!(before["sku"], "sku-1");
        assert_eq!(after["sku"], "sku-1b");
        info!("✓ UPDATE event payload verified");
    }

    // Verify DELETE event structure
    if let Some(delete_ev) = by_id.iter().find(|e| matches!(e.op, Op::Delete)) {
        assert!(delete_ev.before.is_some(), "DELETE should have before");
        assert!(delete_ev.after.is_none(), "DELETE should not have after");
        info!("✓ DELETE event payload verified");
    }

    // The source's sessions, its replication stream among them, are
    // encrypted (the helper DSN is verify-full against the test CA).
    let plain: i64 = client
        .query_one(
            "SELECT count(*) FROM pg_stat_activity a JOIN pg_stat_ssl s \
             USING (pid) WHERE a.usename = $1 AND NOT s.ssl",
            &[&PG_CDC_USER],
        )
        .await?
        .get(0);
    assert_eq!(plain, 0, "a plaintext source session");
    let streams: i64 = client
        .query_one(
            "SELECT count(*) FROM pg_stat_replication r JOIN pg_stat_ssl s \
             USING (pid) WHERE r.usename = $1 AND s.ssl",
            &[&PG_CDC_USER],
        )
        .await?
        .get(0);
    assert!(streams > 0, "the replication stream is not encrypted");

    handle.stop();
    handle.join().await.ok();
    cleanup_repl(&client, "pub_basic", "slot_basic").await;
    pg_drop_db(&db).await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires docker"]
async fn postgres_cdc_schema_evolution() -> Result<()> {
    let (db, client) = pg_setup("evo").await?;

    client
        .execute(
            "CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(64))",
            &[],
        )
        .await?;
    client
        .execute("ALTER TABLE orders REPLICA IDENTITY FULL", &[])
        .await?;
    client
        .execute(&format!("GRANT SELECT ON orders TO {PG_CDC_USER}"), &[])
        .await?;
    create_pub_slot(&client, "pub_evo", "slot_evo", &["orders"]).await?;

    let src = make_source(
        "evo",
        &db,
        "slot_evo",
        "pub_evo",
        vec!["public.orders".into()],
        AllowList::default(),
    )
    .await;
    let (mut rx, handle) = start_source(src).await?;

    client
        .execute("INSERT INTO orders VALUES (100, 'pre-ddl')", &[])
        .await?;
    let events = collect_until(&mut rx, Duration::from_secs(10), |e| {
        e.iter().any(|x| has_id(x, 100))
    })
    .await;
    let v1 = events
        .iter()
        .find(|e| has_id(e, 100))
        .unwrap()
        .schema_version
        .clone();

    client
        .execute("ALTER TABLE orders ADD COLUMN status VARCHAR(32)", &[])
        .await?;
    client
        .execute("INSERT INTO orders VALUES (101, 'post-ddl', 'active')", &[])
        .await?;

    let events = collect_until(&mut rx, Duration::from_secs(15), |e| {
        e.iter().any(|x| has_id(x, 101))
    })
    .await;
    let post = events.iter().find(|e| has_id(e, 101)).unwrap();
    assert!(post.after.as_ref().unwrap().get("status").is_some());
    assert_ne!(v1, post.schema_version);
    info!("✓ schema evolution detected");

    // Verify envelope on schema-evolved event
    verify_event_envelope(post, "postgresql");
    info!("✓ envelope intact after schema evolution");

    handle.stop();
    handle.join().await.ok();
    cleanup_repl(&client, "pub_evo", "slot_evo").await;
    pg_drop_db(&db).await;
    Ok(())
}

/// on_schema_drift = Adapt: an in-stream Relation change is absorbed - the schema
/// reloads, the first event under the changed relation is delivered correctly,
/// and the checkpoint advances past the drift as normal.
#[tokio::test]
#[ignore = "requires docker"]
async fn pg_schema_drift_adapt_delivers_post_drift_and_advances_checkpoint()
-> Result<()> {
    use deltaforge_config::OnSchemaDrift;

    let (db, client) = pg_setup("adapt").await?;
    client
        .execute(
            "CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(64))",
            &[],
        )
        .await?;
    client
        .execute("ALTER TABLE orders REPLICA IDENTITY FULL", &[])
        .await?;
    client
        .execute(&format!("GRANT SELECT ON orders TO {PG_CDC_USER}"), &[])
        .await?;
    create_pub_slot(&client, "pub_adapt", "slot_adapt", &["orders"]).await?;

    let (registry, backend) = shared_registry().await;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);

    // Run 1: deliver a pre-drift row, then stop so a committed boundary persists.
    {
        let src = configured_source(
            "adapt",
            &db,
            "slot_adapt",
            "pub_adapt",
            OnSchemaDrift::Adapt,
            registry.clone(),
            backend.clone(),
        )
        .await;
        let (tx, mut rx) =
            test_common::acked_channel(&src, &ckpt, &src.id, 128);
        let h = src.run(tx, ckpt.clone()).await;
        wait_ready(&h, Duration::from_secs(3)).await?;
        client
            .execute("INSERT INTO orders VALUES (200, 'pre')", &[])
            .await?;
        let ev = collect_until(&mut rx, Duration::from_secs(10), |e| {
            e.iter().any(|x| has_id(x, 200))
        })
        .await;
        assert!(ev.iter().any(|e| has_id(e, 200)), "pre-drift row delivered");
        h.stop();
        h.join().await.ok();
    }
    let cp0 = ckpt.get_raw("adapt").await?.expect("pre-drift checkpoint");

    // Drift + a row under the changed schema.
    client
        .execute("ALTER TABLE orders ADD COLUMN status VARCHAR(32)", &[])
        .await?;
    client
        .execute("INSERT INTO orders VALUES (201, 'post', 'active')", &[])
        .await?;

    // Run 2: Adapt resumes, reloads, delivers 201 under the new schema, advances.
    {
        let src = configured_source(
            "adapt",
            &db,
            "slot_adapt",
            "pub_adapt",
            OnSchemaDrift::Adapt,
            registry.clone(),
            backend.clone(),
        )
        .await;
        let (tx, mut rx) =
            test_common::acked_channel(&src, &ckpt, &src.id, 128);
        let h = src.run(tx, ckpt.clone()).await;
        wait_ready(&h, Duration::from_secs(3)).await?;
        let ev = collect_until(&mut rx, Duration::from_secs(15), |e| {
            e.iter().any(|x| has_id(x, 201))
        })
        .await;
        let post = ev
            .iter()
            .find(|e| has_id(e, 201))
            .expect("post-drift row delivered under adapt");
        assert!(
            post.after.as_ref().unwrap().get("status").is_some(),
            "post-drift row decoded under the changed schema (new column present)"
        );
        h.stop();
        h.join().await.ok();
    }
    let cp1 = ckpt.get_raw("adapt").await?.expect("post-drift checkpoint");
    assert_ne!(cp0, cp1, "checkpoint advanced past the drift under adapt");
    info!("✓ adapt: post-drift row delivered and checkpoint advanced");

    cleanup_repl(&client, "pub_adapt", "slot_adapt").await;
    pg_drop_db(&db).await;
    Ok(())
}

/// on_schema_drift = Halt: an in-stream Relation change fails the source closed
/// before any row under the changed schema is emitted, does not deliver the open
/// transaction, does not advance the checkpoint, and fails AGAIN on unchanged
/// restart (never silently skips the drift).
#[tokio::test]
#[ignore = "requires docker"]
async fn pg_schema_drift_halt_fails_closed_and_does_not_skip() -> Result<()> {
    use deltaforge_config::OnSchemaDrift;

    let (db, client) = pg_setup("halt").await?;
    client
        .execute(
            "CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(64))",
            &[],
        )
        .await?;
    client
        .execute("ALTER TABLE orders REPLICA IDENTITY FULL", &[])
        .await?;
    client
        .execute(&format!("GRANT SELECT ON orders TO {PG_CDC_USER}"), &[])
        .await?;
    create_pub_slot(&client, "pub_halt", "slot_halt", &["orders"]).await?;

    let (registry, backend) = shared_registry().await;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);

    // Run 1: deliver a pre-drift row, then stop -> committed pre-drift boundary.
    {
        let src = configured_source(
            "halt",
            &db,
            "slot_halt",
            "pub_halt",
            OnSchemaDrift::Halt,
            registry.clone(),
            backend.clone(),
        )
        .await;
        let (tx, mut rx) =
            test_common::acked_channel(&src, &ckpt, &src.id, 128);
        let h = src.run(tx, ckpt.clone()).await;
        wait_ready(&h, Duration::from_secs(3)).await?;
        client
            .execute("INSERT INTO orders VALUES (300, 'pre')", &[])
            .await?;
        let ev = collect_until(&mut rx, Duration::from_secs(10), |e| {
            e.iter().any(|x| has_id(x, 300))
        })
        .await;
        assert!(ev.iter().any(|e| has_id(e, 300)), "pre-drift row delivered");
        h.stop();
        h.join().await.ok();
    }
    let cp0 = ckpt.get_raw("halt").await?.expect("pre-drift checkpoint");
    let _ = cp0;
    // Everything before this position is pre-drift.
    let before_drift = current_wal_lsn(&client).await;

    // Drift + a row under the changed schema (committed while streaming is down).
    client
        .execute("ALTER TABLE orders ADD COLUMN status VARCHAR(32)", &[])
        .await?;
    client
        .execute("INSERT INTO orders VALUES (301, 'post', 'active')", &[])
        .await?;

    // One Halt restart attempt: resumes from cp0, the startup drift check detects
    // the change against the persisted schema and fails closed before streaming.
    let attempt = || async {
        let src = configured_source(
            "halt",
            &db,
            "slot_halt",
            "pub_halt",
            OnSchemaDrift::Halt,
            registry.clone(),
            backend.clone(),
        )
        .await;
        let (tx, mut rx) =
            test_common::acked_channel(&src, &ckpt, &src.id, 128);
        let h = src.run(tx, ckpt.clone()).await;
        // The source must die (never become ready) once it hits the drift.
        let ready = wait_ready(&h, Duration::from_secs(10)).await;
        let items = drain_items(&mut rx, Duration::from_secs(2)).await;
        // stop() is a no-op on the already-failed task; it only guards the test
        // from hanging on join() if a regression left the source alive.
        h.stop();
        let joined = h.join().await;
        (ready, items, joined)
    };

    // Run 2: fails closed.
    let (ready, items, joined) = attempt().await;
    assert!(
        ready.is_err(),
        "source must not become ready when it hits a Halt drift"
    );
    let err = format!("{:?}", joined.expect_err("run must fail closed"));
    assert!(
        err.contains("orders") && err.contains("on_schema_drift=adapt"),
        "typed, actionable error names the table and remediation: {err}"
    );
    // The safety boundary (Round 43): replaying the pre-drift row 300 is
    // allowed (at-least-once) and must use the old schema; row 301 and the
    // drift transaction's commit are never emitted; the durable checkpoint
    // never passes the last pre-drift transaction.
    assert_only_pre_drift(&items, before_drift);
    assert!(
        checkpoint_lsn(&ckpt, "halt").await <= before_drift,
        "checkpoint must not pass the drift"
    );
    info!("✓ halt: failed closed, no post-drift delivery, checkpoint held");

    // Run 3: unchanged restart fails AGAIN (does not skip the drift).
    let (ready3, items3, joined3) = attempt().await;
    assert!(ready3.is_err(), "second Halt restart must also fail closed");
    assert!(
        joined3.is_err(),
        "unchanged restart under Halt fails again rather than skipping the drift"
    );
    assert_only_pre_drift(&items3, before_drift);
    assert!(
        checkpoint_lsn(&ckpt, "halt").await <= before_drift,
        "checkpoint still not past the drift"
    );
    info!("✓ halt: unchanged restart fails again without skipping");

    cleanup_repl(&client, "pub_halt", "slot_halt").await;
    pg_drop_db(&db).await;
    Ok(())
}

/// `X/Y` as a number.
fn parse_lsn(lsn: &str) -> u64 {
    let (hi, lo) = lsn.split_once('/').expect("an LSN");
    (u64::from_str_radix(hi, 16).unwrap() << 32)
        | u64::from_str_radix(lo, 16).unwrap()
}

async fn current_wal_lsn(client: &tokio_postgres::Client) -> u64 {
    let row = client
        .query_one("SELECT pg_current_wal_lsn()::text", &[])
        .await
        .unwrap();
    parse_lsn(row.get::<_, &str>(0))
}

async fn checkpoint_lsn(ckpt: &Arc<dyn CheckpointStore>, id: &str) -> u64 {
    let cp: sources::postgres::PostgresCheckpoint =
        serde_json::from_slice(&ckpt.get_raw(id).await.unwrap().unwrap())
            .unwrap();
    parse_lsn(&cp.lsn)
}

/// Only rows written before the drift (row 300), decoded with the old schema,
/// and only commits before it, were delivered: nothing of row 301 or of the
/// drift transaction.
fn assert_only_pre_drift(items: &[SourceItem], before_drift: u64) {
    for item in items {
        match item {
            SourceItem::Event(e) => {
                assert!(has_id(e, 300), "only the pre-drift row: {e:?}");
                let after =
                    test_common::row_view(e.after.as_ref().expect("an insert"));
                assert!(
                    after.get("status").is_none(),
                    "decoded with the old schema: {after}"
                );
            }
            SourceItem::TxCommit { boundary, .. } => {
                let deltaforge_core::CheckpointMeta::Opaque(bytes) =
                    &boundary.checkpoint;
                let cp: sources::postgres::PostgresCheckpoint =
                    serde_json::from_slice(bytes).unwrap();
                assert!(
                    parse_lsn(&cp.lsn) <= before_drift,
                    "a commit after the drift was emitted: {}",
                    cp.lsn
                );
            }
            _ => {}
        }
    }
}

/// The first Relation of a table after a restart is checked against its
/// durable schema even though no loader cache holds it (no startup preload):
/// with nothing to replay, the drifted Relation comes first and halt stops
/// before row 301, with nothing emitted and the checkpoint not past the drift.
#[tokio::test]
#[ignore = "requires docker"]
async fn pg_first_resolution_drift_is_caught_with_a_cold_cache() -> Result<()> {
    use deltaforge_config::OnSchemaDrift;

    let (db, client) = pg_setup("coldcache").await?;
    client
        .execute(
            "CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(64))",
            &[],
        )
        .await?;
    client
        .execute("ALTER TABLE orders REPLICA IDENTITY FULL", &[])
        .await?;
    client
        .execute(&format!("GRANT SELECT ON orders TO {PG_CDC_USER}"), &[])
        .await?;
    create_pub_slot(&client, "pub_cold", "slot_cold", &["orders"]).await?;
    let (registry, backend) = shared_registry().await;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let source = || {
        configured_source(
            "cold",
            &db,
            "slot_cold",
            "pub_cold",
            OnSchemaDrift::Halt,
            registry.clone(),
            backend.clone(),
        )
    };

    // Run 1: the table's schema is registered by its first row.
    {
        let src_run = source().await;
        let (tx, mut rx) =
            test_common::acked_channel(&src_run, &ckpt, &src_run.id, 128);
        let h = src_run.run(tx, ckpt.clone()).await;
        wait_ready(&h, Duration::from_secs(3)).await?;
        client
            .execute("INSERT INTO orders VALUES (300, 'pre')", &[])
            .await?;
        let ev = collect_until(&mut rx, Duration::from_secs(10), |e| {
            e.iter().any(|x| has_id(x, 300))
        })
        .await;
        assert!(ev.iter().any(|e| has_id(e, 300)));
        h.stop();
        h.join().await.ok();
    }
    // Commit a position past row 300: nothing pre-drift is replayed.
    let before_drift = current_wal_lsn(&client).await;
    let row = client
        .query_one("SELECT pg_current_wal_lsn()::text", &[])
        .await?;
    ckpt.put_raw(
        "cold",
        &serde_json::to_vec(&sources::postgres::PostgresCheckpoint {
            lsn: row.get::<_, String>(0),
            tx_id: None,
            timeline: None,
            chain: None,
            transition: None,
            ..Default::default()
        })?,
    )
    .await?;
    client
        .execute("ALTER TABLE orders ADD COLUMN status VARCHAR(32)", &[])
        .await?;
    client
        .execute("INSERT INTO orders VALUES (301, 'post', 'active')", &[])
        .await?;

    // Run 2: cold loader cache; the drifted Relation is the table's first.
    let src_run = source().await;
    let (tx, mut rx) =
        test_common::acked_channel(&src_run, &ckpt, &src_run.id, 128);
    let h = src_run.run(tx, ckpt.clone()).await;
    let ready = wait_ready(&h, Duration::from_secs(10)).await;
    let items = drain_items(&mut rx, Duration::from_secs(2)).await;
    h.stop();
    let joined = h.join().await;
    assert!(ready.is_err(), "must not become ready under a halt drift");
    let err = format!("{:?}", joined.expect_err("fails closed"));
    assert!(
        err.contains("orders") && err.contains("on_schema_drift=adapt"),
        "{err}"
    );
    assert!(
        !items.iter().any(|i| matches!(i, SourceItem::Event(_))),
        "nothing emitted: {items:?}"
    );
    assert!(checkpoint_lsn(&ckpt, "cold").await <= before_drift);

    cleanup_repl(&client, "pub_cold", "slot_cold").await;
    pg_drop_db(&db).await;
    Ok(())
}

/// Dropped-table retained-WAL recovery. Sequence: consume + register the schema,
/// stop, write more rows into the table, DROP it (its earlier changes stay in the
/// retained WAL), then restart from the prior checkpoint.
///
/// The retained rows must be delivered by decoding them against the durable historical
/// schema (whose ordered (name, type_oid) signature matches the pgoutput Relation), the
/// checkpoint must advance after delivery, and the source must continue - not enter a
/// "table not found" restart loop.
#[tokio::test]
#[ignore = "requires docker"]
async fn pg_dropped_table_retained_wal_recovers_via_durable_schema()
-> Result<()> {
    use deltaforge_config::OnSchemaDrift;

    let (db, client) = pg_setup("dropwal").await?;
    client
        .execute(
            "CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(64))",
            &[],
        )
        .await?;
    client
        .execute("ALTER TABLE orders REPLICA IDENTITY FULL", &[])
        .await?;
    client
        .execute(&format!("GRANT SELECT ON orders TO {PG_CDC_USER}"), &[])
        .await?;
    // FOR ALL TABLES so a DROP cannot remove the table from the publication and
    // suppress decoding of its retained changes.
    create_pub_slot(&client, "pub_dropwal", "slot_dropwal", &[]).await?;

    let (registry, backend) = shared_registry().await;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);

    // Run 1: deliver one row so the schema is registered durably, then stop at a
    // committed boundary.
    {
        let src = configured_source(
            "dropwal",
            &db,
            "slot_dropwal",
            "pub_dropwal",
            OnSchemaDrift::Adapt,
            registry.clone(),
            backend.clone(),
        )
        .await;
        let (tx, mut rx) =
            test_common::acked_channel(&src, &ckpt, &src.id, 128);
        let h = src.run(tx, ckpt.clone()).await;
        wait_ready(&h, Duration::from_secs(3)).await?;
        client
            .execute("INSERT INTO orders VALUES (1, 'a')", &[])
            .await?;
        let ev = collect_until(&mut rx, Duration::from_secs(10), |e| {
            e.iter().any(|x| has_id(x, 1))
        })
        .await;
        assert!(ev.iter().any(|e| has_id(e, 1)), "row 1 delivered in run 1");
        h.stop();
        h.join().await.ok();
    }
    let cp0 = ckpt.get_raw("dropwal").await?.expect("run 1 checkpoint");

    // While the source is down: write two more rows (retained in the WAL) and DROP
    // the table. The two inserts precede the drop, so they remain decodable from the
    // historic catalog snapshot.
    client
        .execute("INSERT INTO orders VALUES (2, 'b')", &[])
        .await?;
    client
        .execute("INSERT INTO orders VALUES (3, 'c')", &[])
        .await?;
    // The publication contract refuses dropping a published table.
    let refused = client.execute("DROP TABLE orders", &[]).await.unwrap_err();
    assert!(
        refused
            .as_db_error()
            .is_some_and(|d| d.message().starts_with("deltaforge:")),
        "{refused:?}"
    );

    // Run 2: resume from cp0: the retained rows are delivered.
    let src = configured_source(
        "dropwal",
        &db,
        "slot_dropwal",
        "pub_dropwal",
        OnSchemaDrift::Adapt,
        registry.clone(),
        backend.clone(),
    )
    .await;
    let (tx, mut rx) = test_common::acked_channel(&src, &ckpt, &src.id, 128);
    let h = src.run(tx, ckpt.clone()).await;
    let ready = wait_ready(&h, Duration::from_secs(10)).await;
    let items = drain_items(&mut rx, Duration::from_secs(5)).await;
    let events: Vec<&Event> = items
        .iter()
        .filter_map(|i| match i {
            SourceItem::Event(e) => Some(&**e),
            _ => None,
        })
        .collect();
    // The source persists its checkpoint at teardown (only on a clean, non-erroring
    // run), so read it after stop+join.
    h.stop();
    let _ = h.join().await;
    let cp_after = ckpt.get_raw("dropwal").await?;

    assert!(
        ready.is_ok(),
        "source must not die on a dropped table with retained WAL"
    );
    assert!(
        events.iter().any(|e| has_id(e, 2)),
        "retained row 2 must be delivered from the durable schema; got {} events",
        events.len()
    );
    assert!(
        events.iter().any(|e| has_id(e, 3)),
        "retained row 3 must be delivered from the durable schema"
    );
    assert!(
        cp_after.as_deref() != Some(cp0.as_slice()),
        "checkpoint must advance past the retained rows after delivery"
    );

    cleanup_repl(&client, "pub_dropwal", "slot_dropwal").await;
    pg_drop_db(&db).await;
    Ok(())
}

/// A table altered while the source was down, written under the new shape,
/// then dropped. The resumed session's Relation proves the shape the retained
/// rows were written under, so no stored schema is needed to decode them; the
/// content differs from the table's last binding, which is drift and follows
/// the policy. Halt stops before the row without advancing the checkpoint;
/// Adapt delivers it under the Relation's three-column event schema.
#[tokio::test]
#[ignore = "requires docker"]
async fn pg_dropped_table_altered_while_down_is_drift() -> Result<()> {
    use deltaforge_config::OnSchemaDrift;

    let (db, client) = pg_setup("dropmis").await?;
    client
        .execute(
            "CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(64))",
            &[],
        )
        .await?;
    client
        .execute("ALTER TABLE orders REPLICA IDENTITY FULL", &[])
        .await?;
    client
        .execute(&format!("GRANT SELECT ON orders TO {PG_CDC_USER}"), &[])
        .await?;
    create_pub_slot(&client, "pub_dropmis", "slot_dropmis", &[]).await?;

    let (registry, backend) = shared_registry().await;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);

    // Run 1: register the [id, sku] schema, commit a boundary, stop.
    {
        let src = configured_source(
            "dropmis",
            &db,
            "slot_dropmis",
            "pub_dropmis",
            OnSchemaDrift::Adapt,
            registry.clone(),
            backend.clone(),
        )
        .await;
        let (tx, mut rx) =
            test_common::acked_channel(&src, &ckpt, &src.id, 128);
        let h = src.run(tx, ckpt.clone()).await;
        wait_ready(&h, Duration::from_secs(3)).await?;
        client
            .execute("INSERT INTO orders VALUES (1, 'a')", &[])
            .await?;
        let ev = collect_until(&mut rx, Duration::from_secs(10), |e| {
            e.iter().any(|x| has_id(x, 1))
        })
        .await;
        assert!(ev.iter().any(|e| has_id(e, 1)), "row 1 delivered in run 1");
        h.stop();
        h.join().await.ok();
    }
    let cp0 = ckpt.get_raw("dropmis").await?.expect("run 1 checkpoint");

    // While down: alter the schema, write a row under it, then drop the table. The
    // retained Relation now has three columns; the durable schema still has two.
    client
        .execute("ALTER TABLE orders ADD COLUMN status VARCHAR(32)", &[])
        .await?;
    client
        .execute("INSERT INTO orders VALUES (2, 'b', 'active')", &[])
        .await?;
    // The publication contract refuses dropping a published table.
    let refused = client.execute("DROP TABLE orders", &[]).await.unwrap_err();
    assert!(
        refused
            .as_db_error()
            .is_some_and(|d| d.message().starts_with("deltaforge:")),
        "{refused:?}"
    );

    // Run 2 under Halt: stops before row 2, checkpoint unchanged.
    {
        let src = configured_source(
            "dropmis",
            &db,
            "slot_dropmis",
            "pub_dropmis",
            OnSchemaDrift::Halt,
            registry.clone(),
            backend.clone(),
        )
        .await;
        let (tx, mut rx) =
            test_common::acked_channel(&src, &ckpt, &src.id, 128);
        let h = src.run(tx, ckpt.clone()).await;
        let items = drain_items(&mut rx, Duration::from_secs(5)).await;
        h.stop();
        let err = h.join().await.expect_err("halt must stop on the drift");
        assert!(
            format!("{err:#}").contains("on_schema_drift=halt"),
            "a drift halt: {err:#}"
        );
        assert!(
            !items
                .iter()
                .any(|i| matches!(i, SourceItem::Event(e) if has_id(e, 2))),
            "row 2 must not be delivered under halt"
        );
        assert_eq!(
            ckpt.get_raw("dropmis").await?.as_deref(),
            Some(cp0.as_slice()),
            "checkpoint must not advance under halt"
        );
    }

    // Run 3 under Adapt: row 2 is delivered with the Relation's shape, and
    // stamped with a pg_event_v2 version of three columns.
    let src = configured_source(
        "dropmis",
        &db,
        "slot_dropmis",
        "pub_dropmis",
        OnSchemaDrift::Adapt,
        registry.clone(),
        backend.clone(),
    )
    .await;
    let (tx, mut rx) = test_common::acked_channel(&src, &ckpt, &src.id, 128);
    let h = src.run(tx, ckpt.clone()).await;
    let events = collect_until(&mut rx, Duration::from_secs(15), |e| {
        e.iter().any(|x| has_id(x, 2))
    })
    .await;
    h.stop();
    h.join().await.ok();
    let row2 = events
        .iter()
        .find(|e| has_id(e, 2))
        .expect("row 2 delivered under adapt");
    assert_eq!(
        test_common::row_view(row2.after.as_ref().unwrap())["status"],
        "active"
    );
    let fingerprint = row2.schema_version.clone().expect("stamped");
    let found =
        registered_versions(&client, &registry, "dropmis", "public", "orders")
            .await?
            .into_iter()
            .find(|v| v.hash == fingerprint)
            .expect("the stamped version is registered");
    assert_eq!(found.schema_json["format"], "pg_event_v2");
    assert_eq!(found.schema_json["columns"].as_array().unwrap().len(), 3);
    assert_eq!(row2.schema_sequence, Some(found.sequence));

    cleanup_repl(&client, "pub_dropmis", "slot_dropmis").await;
    pg_drop_db(&db).await;
    Ok(())
}

/// Drop + recreate the table under the SAME name with the SAME column signature but a
/// different OID and different PK/replica metadata. The retained WAL for the ORIGINAL
/// relation must be decoded with the ORIGINAL schema (found by version history), never
/// with the recreated live table's schema.
#[tokio::test]
#[ignore = "requires docker"]
async fn pg_dropped_table_recreated_uses_historical_not_recreated() -> Result<()>
{
    use deltaforge_config::OnSchemaDrift;

    let (db, client) = pg_setup("droprecr").await?;
    client
        .execute(
            "CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(64))",
            &[],
        )
        .await?;
    client
        .execute("ALTER TABLE orders REPLICA IDENTITY FULL", &[])
        .await?;
    client
        .execute(&format!("GRANT SELECT ON orders TO {PG_CDC_USER}"), &[])
        .await?;
    create_pub_slot(&client, "pub_droprecr", "slot_droprecr", &[]).await?;

    let (registry, backend) = shared_registry().await;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);

    // Run 1: register the original schema and capture its fingerprint.
    let original_fp;
    {
        let src = configured_source(
            "droprecr",
            &db,
            "slot_droprecr",
            "pub_droprecr",
            OnSchemaDrift::Adapt,
            registry.clone(),
            backend.clone(),
        )
        .await;
        let (tx, mut rx) =
            test_common::acked_channel(&src, &ckpt, &src.id, 128);
        let h = src.run(tx, ckpt.clone()).await;
        wait_ready(&h, Duration::from_secs(3)).await?;
        client
            .execute("INSERT INTO orders VALUES (1, 'a')", &[])
            .await?;
        let ev = collect_until(&mut rx, Duration::from_secs(10), |e| {
            e.iter().any(|x| has_id(x, 1))
        })
        .await;
        let row1 = ev.iter().find(|e| has_id(e, 1)).expect("row 1");
        original_fp = row1
            .schema_version
            .clone()
            .expect("row 1 has a schema version");
        h.stop();
        h.join().await.ok();
    }

    // While down: write retained rows under the ORIGINAL relation, then drop and recreate
    // it under the same name with the same columns but a different PK and replica identity
    // (and therefore a different OID).
    client
        .execute("INSERT INTO orders VALUES (2, 'b')", &[])
        .await?;
    client
        .execute("INSERT INTO orders VALUES (3, 'c')", &[])
        .await?;
    // The publication contract refuses dropping a published table.
    let refused = client.execute("DROP TABLE orders", &[]).await.unwrap_err();
    assert!(
        refused
            .as_db_error()
            .is_some_and(|d| d.message().starts_with("deltaforge:")),
        "{refused:?}"
    );
    // So the same name cannot be recreated either.
    assert!(
        client
            .execute(
                "CREATE TABLE orders (id INT, sku VARCHAR(64), PRIMARY KEY (id, sku))",
                &[],
            )
            .await
            .is_err()
    );

    // Run 2: the retained rows must be decoded with the ORIGINAL schema (via history),
    // not the recreated live table's schema.
    let src = configured_source(
        "droprecr",
        &db,
        "slot_droprecr",
        "pub_droprecr",
        OnSchemaDrift::Adapt,
        registry.clone(),
        backend.clone(),
    )
    .await;
    let (tx, mut rx) = test_common::acked_channel(&src, &ckpt, &src.id, 128);
    let h = src.run(tx, ckpt.clone()).await;
    let ready = wait_ready(&h, Duration::from_secs(10)).await;
    let items = drain_items(&mut rx, Duration::from_secs(5)).await;
    let events: Vec<&Event> = items
        .iter()
        .filter_map(|i| match i {
            SourceItem::Event(e) => Some(&**e),
            _ => None,
        })
        .collect();
    h.stop();
    let _ = h.join().await;

    assert!(ready.is_ok(), "source must not die recovering retained WAL");
    for want in [2, 3] {
        let ev = events
            .iter()
            .find(|e| has_id(e, want))
            .unwrap_or_else(|| panic!("retained row {want} must be delivered"));
        assert_eq!(
            ev.schema_version.as_deref(),
            Some(original_fp.as_str()),
            "retained row {want} must be decoded with the ORIGINAL schema \
             (fingerprint {original_fp}), never the recreated table's schema"
        );
    }

    cleanup_repl(&client, "pub_droprecr", "slot_droprecr").await;
    pg_drop_db(&db).await;
    Ok(())
}

/// on_schema_drift = Halt, drift detected in-stream (an ALTER while the source is
/// actively streaming): the source fails closed at the Relation message, before
/// any row under the changed schema is emitted, and advances no checkpoint.
#[tokio::test]
#[ignore = "requires docker"]
async fn pg_schema_drift_halt_instream_fails_before_post_drift_row()
-> Result<()> {
    use deltaforge_config::OnSchemaDrift;

    let (db, client) = pg_setup("haltis").await?;
    client
        .execute(
            "CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(64))",
            &[],
        )
        .await?;
    client
        .execute("ALTER TABLE orders REPLICA IDENTITY FULL", &[])
        .await?;
    client
        .execute(&format!("GRANT SELECT ON orders TO {PG_CDC_USER}"), &[])
        .await?;
    create_pub_slot(&client, "pub_haltis", "slot_haltis", &["orders"]).await?;

    let (registry, backend) = shared_registry().await;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let src = configured_source(
        "haltis",
        &db,
        "slot_haltis",
        "pub_haltis",
        OnSchemaDrift::Halt,
        registry.clone(),
        backend.clone(),
    )
    .await;
    let (tx, mut rx) = test_common::acked_channel(&src, &ckpt, &src.id, 128);
    let h = src.run(tx, ckpt.clone()).await;
    wait_ready(&h, Duration::from_secs(3)).await?;

    // Map the table with its original schema by streaming one pre-drift row.
    client
        .execute("INSERT INTO orders VALUES (400, 'pre')", &[])
        .await?;
    let pre = collect_until(&mut rx, Duration::from_secs(10), |e| {
        e.iter().any(|x| has_id(x, 400))
    })
    .await;
    assert!(pre.iter().any(|e| has_id(e, 400)), "pre-drift row streamed");

    // ALTER while streaming, then a row under the new schema: the next Relation
    // message carries the changed definition -> in-stream drift -> Halt.
    client
        .execute("ALTER TABLE orders ADD COLUMN status VARCHAR(32)", &[])
        .await?;
    client
        .execute("INSERT INTO orders VALUES (401, 'post', 'active')", &[])
        .await?;

    let ready_after = wait_ready(&h, Duration::from_secs(10)).await;
    assert!(
        ready_after.is_err(),
        "source must fail closed on the in-stream drift"
    );
    let items = drain_items(&mut rx, Duration::from_secs(2)).await;
    h.stop();
    let joined = h.join().await;

    let err = format!("{:?}", joined.expect_err("run must fail closed"));
    assert!(
        err.contains("orders") && err.contains("on_schema_drift=adapt"),
        "typed, actionable error names the table and remediation: {err}"
    );
    assert!(
        !items
            .iter()
            .any(|i| matches!(i, SourceItem::Event(e) if has_id(e, 401))),
        "no post-drift row (401) delivered"
    );
    assert!(
        !items.iter().any(|i| matches!(
            i,
            SourceItem::Event(e)
                if e.after.as_ref().map(|a| a.get("status").is_some()).unwrap_or(false)
        )),
        "no row decoded under the changed schema was delivered"
    );
    assert!(
        ckpt.get_raw("haltis").await?.is_none(),
        "no checkpoint advanced past the last committed pre-drift transaction"
    );
    info!(
        "✓ halt (in-stream): failed before any post-drift row, no checkpoint advance"
    );

    cleanup_repl(&client, "pub_haltis", "slot_haltis").await;
    pg_drop_db(&db).await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires docker"]
async fn postgres_cdc_checkpoint_resume() -> Result<()> {
    let (db, client) = pg_setup("ckpt").await?;

    client
        .execute(
            "CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(64))",
            &[],
        )
        .await?;
    client
        .execute("ALTER TABLE orders REPLICA IDENTITY FULL", &[])
        .await?;
    client
        .execute(&format!("GRANT SELECT ON orders TO {PG_CDC_USER}"), &[])
        .await?;
    create_pub_slot(&client, "pub_ckpt", "slot_ckpt", &["orders"]).await?;

    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    // One state store across the restart, as in production (the continuity
    // record lives beside the checkpoint it stamps).
    let backend = make_storage_backend().await;

    // First run
    {
        let src = make_source(
            "ckpt",
            &db,
            "slot_ckpt",
            "pub_ckpt",
            vec!["public.orders".into()],
            AllowList::default(),
        )
        .await;
        let src = PostgresSource {
            max_message_size: None,
            activation_capture_concurrency: 0,
            max_stream_relations:
                deltaforge_config::DEFAULT_MAX_STREAM_RELATIONS,
            idle_checkpoint_secs:
                deltaforge_config::DEFAULT_IDLE_CHECKPOINT_SECS,
            backend: backend.clone(),
            ..src
        };
        let (tx, mut rx) =
            test_common::acked_channel(&src, &ckpt, &src.id, 128);
        let handle = src.run(tx, ckpt.clone()).await;
        wait_ready(&handle, Duration::from_secs(10)).await?;
        sleep(Duration::from_secs(2)).await;

        client
            .execute("INSERT INTO orders VALUES (300, 'first-run')", &[])
            .await?;
        let events = collect_until(&mut rx, Duration::from_secs(10), |e| {
            e.iter().any(|x| has_id(x, 300))
        })
        .await;
        assert!(events.iter().any(|e| has_id(e, 300)));
        info!("✓ first run ok");

        handle.stop();
        handle.join().await.ok();
    }

    client
        .execute("INSERT INTO orders VALUES (301, 'while-down')", &[])
        .await?;

    // Second run
    {
        let src = make_source(
            "ckpt",
            &db,
            "slot_ckpt",
            "pub_ckpt",
            vec!["public.orders".into()],
            AllowList::default(),
        )
        .await;
        let src = PostgresSource {
            max_message_size: None,
            activation_capture_concurrency: 0,
            max_stream_relations:
                deltaforge_config::DEFAULT_MAX_STREAM_RELATIONS,
            idle_checkpoint_secs:
                deltaforge_config::DEFAULT_IDLE_CHECKPOINT_SECS,
            backend: backend.clone(),
            ..src
        };
        let (tx, mut rx) =
            test_common::acked_channel(&src, &ckpt, &src.id, 128);
        let handle = src.run(tx, ckpt.clone()).await;
        wait_ready(&handle, Duration::from_secs(10)).await?;

        let events = collect_until(&mut rx, Duration::from_secs(15), |e| {
            e.iter().any(|x| has_id(x, 301))
        })
        .await;
        assert!(events.iter().any(|e| has_id(e, 301)));
        info!("✓ checkpoint resume ok");

        handle.stop();
        handle.join().await.ok();
    }

    cleanup_repl(&client, "pub_ckpt", "slot_ckpt").await;
    pg_drop_db(&db).await;
    Ok(())
}

/// Live two-sink restart through the PRODUCTION `PerSinkCheckpointProxy`: with two
/// per-sink checkpoints at divergent LSNs, the source resumes from the SLOWER
/// sink's LSN and re-delivers the events the faster sink already saw. The second
/// case proves a corrupt per-sink checkpoint fails the restart closed - the
/// source never begins replication.
#[tokio::test]
#[ignore = "requires docker"]
async fn pg_two_sink_restart_resumes_from_slowest_sink() -> Result<()> {
    use deltaforge_config::{SnapshotCfg, SnapshotMode};
    use runner::pipeline_manager::PerSinkCheckpointProxy;

    let (db, client) = pg_setup("twosink").await?;
    client
        .execute(
            "CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(64))",
            &[],
        )
        .await?;
    client
        .execute("ALTER TABLE orders REPLICA IDENTITY FULL", &[])
        .await?;
    client
        .execute(&format!("GRANT SELECT ON orders TO {PG_CDC_USER}"), &[])
        .await?;
    create_pub_slot(&client, "pub_twosink", "slot_twosink", &["orders"])
        .await?;

    // Insert rows WITHOUT running the source, so the freshly-created slot retains
    // all WAL from its creation point and never advances past our anchors.
    // Capture the exact WAL LSN after each commit as the per-sink positions.
    async fn wal_lsn(client: &tokio_postgres::Client) -> Result<String> {
        let row = client
            .query_one("SELECT pg_current_wal_lsn()::text", &[])
            .await?;
        Ok(row.get::<_, String>(0))
    }
    client
        .execute("INSERT INTO orders VALUES (700, 'a')", &[])
        .await?;
    let cp_slow = wal_lsn(&client).await?; // after 700, before 701
    client
        .execute("INSERT INTO orders VALUES (701, 'b')", &[])
        .await?;
    let cp_fast = wal_lsn(&client).await?; // after 701, before 702
    client
        .execute("INSERT INTO orders VALUES (702, 'c')", &[])
        .await?;

    let sid = "twosink";
    let cp_bytes = |lsn: &str| {
        serde_json::to_vec(&sources::postgres::PostgresCheckpoint {
            lsn: lsn.to_string(),
            tx_id: None,
            timeline: None,
            chain: None,
            transition: None,
            ..Default::default()
        })
        .unwrap()
    };
    let build_src = || async {
        let mut src = make_source(
            sid,
            &db,
            "slot_twosink",
            "pub_twosink",
            vec!["public.orders".into()],
            AllowList::default(),
        )
        .await;
        // CDC-only: with an initial snapshot the pre-existing rows would arrive
        // via the snapshot regardless of checkpoint, defeating the test.
        src.snapshot_cfg = SnapshotCfg {
            mode: SnapshotMode::Never,
            ..Default::default()
        };
        Arc::new(src) as Arc<dyn Source>
    };

    // --- Divergent two-sink resume: min(slow, fast) = slow, so 701 and 702 replay.
    {
        let store: Arc<dyn CheckpointStore> =
            Arc::new(MemCheckpointStore::new()?);
        store
            .put_raw(&format!("{sid}::sink::slow"), &cp_bytes(&cp_slow))
            .await?;
        store
            .put_raw(&format!("{sid}::sink::fast"), &cp_bytes(&cp_fast))
            .await?;

        let src = build_src().await;
        let proxy: Arc<dyn CheckpointStore> = Arc::new(
            PerSinkCheckpointProxy::for_source(store, sid.to_string(), &src),
        );
        let (tx, mut rx) = mpsc::channel(128);
        let handle = src.run_queue(tx.into(), proxy).await;
        wait_ready(&handle, Duration::from_secs(5)).await?;

        let events = collect_until(&mut rx, Duration::from_secs(15), |e| {
            e.iter().any(|x| has_id(x, 702))
        })
        .await;
        assert!(
            events.iter().any(|e| has_id(e, 701)),
            "resumed from the SLOWER sink: 701 (already seen by the fast sink) must replay"
        );
        assert!(
            events.iter().any(|e| has_id(e, 702)),
            "new row 702 must be delivered"
        );
        assert!(
            !events.iter().any(|e| has_id(e, 700)),
            "700 precedes both checkpoints and must not replay"
        );
        handle.stop();
        handle.join().await.ok();
        info!("✓ two-sink restart rewinds to the slowest sink");
    }

    // --- Corrupt per-sink checkpoint: the restart must fail closed.
    {
        let store: Arc<dyn CheckpointStore> =
            Arc::new(MemCheckpointStore::new()?);
        store
            .put_raw(&format!("{sid}::sink::good"), &cp_bytes(&cp_slow))
            .await?;
        store
            .put_raw(&format!("{sid}::sink::bad"), b"{corrupt")
            .await?;

        let src = build_src().await;
        let proxy: Arc<dyn CheckpointStore> = Arc::new(
            PerSinkCheckpointProxy::for_source(store, sid.to_string(), &src),
        );
        let (tx, mut rx) = mpsc::channel(128);
        let handle = src.run_queue(tx.into(), proxy).await;

        // The source must fail closed reading its resume position: it dies before
        // becoming ready, its task returns an error, and it delivers nothing.
        assert!(
            wait_ready(&handle, Duration::from_secs(5)).await.is_err(),
            "source must not become ready with a corrupt per-sink checkpoint"
        );
        assert!(
            handle.join().await.is_err(),
            "source run must fail closed on the incomparable checkpoint"
        );
        assert!(
            collect_until(&mut rx, Duration::from_secs(1), |_| false)
                .await
                .is_empty(),
            "no events delivered when the resume position cannot be computed"
        );
        info!("✓ corrupt per-sink checkpoint fails the restart closed");
    }

    cleanup_repl(&client, "pub_twosink", "slot_twosink").await;
    pg_drop_db(&db).await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires docker"]
async fn postgres_cdc_table_filtering() -> Result<()> {
    let (db, client) = pg_setup("filter").await?;

    client
        .execute(
            "CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(64))",
            &[],
        )
        .await?;
    client
        .execute("CREATE TABLE audit_log (id INT PRIMARY KEY, msg TEXT)", &[])
        .await?;
    client
        .execute("ALTER TABLE orders REPLICA IDENTITY FULL", &[])
        .await?;
    client
        .execute("ALTER TABLE audit_log REPLICA IDENTITY FULL", &[])
        .await?;
    client
        .execute(
            &format!("GRANT SELECT ON orders, audit_log TO {PG_CDC_USER}"),
            &[],
        )
        .await?;
    create_pub_slot(
        &client,
        "pub_filter",
        "slot_filter",
        &["orders", "audit_log"],
    )
    .await?;

    let src = make_source(
        "filter",
        &db,
        "slot_filter",
        "pub_filter",
        vec!["public.orders".into()],
        AllowList::default(),
    )
    .await; // Only orders
    let (mut rx, handle) = start_source(src).await?;

    client
        .execute("INSERT INTO audit_log VALUES (1, 'filtered')", &[])
        .await?;
    client
        .execute("INSERT INTO orders VALUES (1, 'captured')", &[])
        .await?;

    let events = collect_until(&mut rx, Duration::from_secs(10), |e| {
        e.iter().any(|x| x.source.table.contains("orders"))
    })
    .await;
    assert!(events.iter().all(|e| e.source.table.contains("orders")));
    assert!(!events.iter().any(|e| e.source.table.contains("audit_log")));
    info!("✓ table filtering ok");

    handle.stop();
    handle.join().await.ok();
    cleanup_repl(&client, "pub_filter", "slot_filter").await;
    pg_drop_db(&db).await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires docker"]
async fn postgres_cdc_reconnect() -> Result<()> {
    let (db, client) = pg_setup("reconn").await?;

    client
        .execute(
            "CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(64))",
            &[],
        )
        .await?;
    client
        .execute("ALTER TABLE orders REPLICA IDENTITY FULL", &[])
        .await?;
    client
        .execute(&format!("GRANT SELECT ON orders TO {PG_CDC_USER}"), &[])
        .await?;
    create_pub_slot(&client, "pub_reconn", "slot_reconn", &["orders"]).await?;

    let src = make_source(
        "reconn",
        &db,
        "slot_reconn",
        "pub_reconn",
        vec!["public.orders".into()],
        AllowList::default(),
    )
    .await;
    let (mut rx, handle) = start_source(src).await?;

    client
        .execute("INSERT INTO orders VALUES (200, 'before')", &[])
        .await?;
    let events = collect_until(&mut rx, Duration::from_secs(10), |e| {
        e.iter().any(|x| has_id(x, 200))
    })
    .await;
    assert!(events.iter().any(|e| has_id(e, 200)));

    // Kill connection
    client.execute(&format!("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename='{PG_CDC_USER}' LIMIT 1"), &[]).await.ok();
    sleep(Duration::from_secs(5)).await;

    client
        .execute("INSERT INTO orders VALUES (201, 'after')", &[])
        .await?;
    let events = collect_until(&mut rx, Duration::from_secs(20), |e| {
        e.iter().any(|x| has_id(x, 201))
    })
    .await;
    assert!(events.iter().any(|e| has_id(e, 201)));
    info!("✓ reconnect ok");

    handle.stop();
    handle.join().await.ok();
    cleanup_repl(&client, "pub_reconn", "slot_reconn").await;
    pg_drop_db(&db).await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires docker"]
async fn postgres_cdc_extended_types() -> Result<()> {
    let (db, client) = pg_setup("types").await?;

    client.execute("CREATE TABLE complex (id SERIAL PRIMARY KEY, uuid_col UUID, tags TEXT[], metadata JSONB, amount NUMERIC(15,4))", &[]).await?;
    client
        .execute("ALTER TABLE complex REPLICA IDENTITY FULL", &[])
        .await?;
    client
        .execute(&format!("GRANT SELECT ON complex TO {PG_CDC_USER}"), &[])
        .await?;
    create_pub_slot(&client, "pub_types", "slot_types", &["complex"]).await?;

    let src = make_source(
        "types",
        &db,
        "slot_types",
        "pub_types",
        vec!["public.complex".into()],
        AllowList::default(),
    )
    .await;
    let (mut rx, handle) = start_source(src).await?;

    client.execute("INSERT INTO complex (uuid_col, tags, metadata, amount) VALUES ('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', ARRAY['a','b'], '{\"k\":1}', 123.4567)", &[]).await?;

    // Use is_create_op for Debezium-compatible check
    let events = collect_until(&mut rx, Duration::from_secs(10), |e| {
        e.iter().any(is_create_op)
    })
    .await;
    let ins = events.iter().find(|e| is_create_op(e)).unwrap();
    let after = test_common::row_view(ins.after.as_ref().unwrap());
    assert!(after.get("uuid_col").is_some());
    assert!(after.get("tags").is_some());
    assert!(after.get("metadata").is_some());
    assert!(after.get("amount").is_some());
    info!("✓ extended types ok");

    // Verify envelope for extended types
    verify_event_envelope(ins, "postgresql");
    info!("✓ envelope verified for extended types");

    handle.stop();
    handle.join().await.ok();
    cleanup_repl(&client, "pub_types", "slot_types").await;
    pg_drop_db(&db).await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires docker"]
async fn postgres_cdc_pause_resume() -> Result<()> {
    let (db, client) = pg_setup("pause").await?;

    client
        .execute(
            "CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(64))",
            &[],
        )
        .await?;
    client
        .execute("ALTER TABLE orders REPLICA IDENTITY FULL", &[])
        .await?;
    client
        .execute(&format!("GRANT SELECT ON orders TO {PG_CDC_USER}"), &[])
        .await?;
    create_pub_slot(&client, "pub_pause", "slot_pause", &["orders"]).await?;

    let src = make_source(
        "pause",
        &db,
        "slot_pause",
        "pub_pause",
        vec!["public.orders".into()],
        AllowList::default(),
    )
    .await;
    let (mut rx, handle) = start_source(src).await?;

    client
        .execute("INSERT INTO orders VALUES (1, 'before')", &[])
        .await?;
    let events = collect_until(&mut rx, Duration::from_secs(10), |e| {
        e.iter().any(|x| has_id(x, 1))
    })
    .await;
    assert!(events.iter().any(|e| has_id(e, 1)));

    // `collect_until` stops at the row event, leaving the transaction's
    // TxBegin/TxCommit markers queued. Consume through the transaction boundary
    // so a trailing marker is not mistaken for data emitted while paused.
    while let Ok(Some(_)) = timeout(Duration::from_millis(500), rx.recv()).await
    {
    }

    handle.pause();
    sleep(Duration::from_secs(1)).await;

    client
        .execute("INSERT INTO orders VALUES (2, 'paused')", &[])
        .await?;
    assert!(
        timeout(Duration::from_millis(500), rx.recv())
            .await
            .is_err()
    );

    handle.resume();
    let events = collect_until(&mut rx, Duration::from_secs(10), |e| {
        e.iter().any(|x| has_id(x, 2))
    })
    .await;
    assert!(events.iter().any(|e| has_id(e, 2)));
    info!("✓ pause/resume ok");

    handle.stop();
    handle.join().await.ok();
    cleanup_repl(&client, "pub_pause", "slot_pause").await;
    pg_drop_db(&db).await;
    Ok(())
}

// =============================================================================
// ERROR HANDLING TESTS
// =============================================================================

/// Test error handling: authentication failure should produce Auth error.
#[tokio::test]
#[ignore = "requires docker"]
async fn postgres_cdc_auth_failure() -> Result<()> {
    let (db, client) = pg_setup("auth_fail").await?;

    client
        .execute("CREATE TABLE orders (id INT PRIMARY KEY)", &[])
        .await?;
    client
        .execute(&format!("GRANT SELECT ON orders TO {PG_CDC_USER}"), &[])
        .await?;
    create_pub_slot(&client, "pub_auth", "slot_auth", &["orders"]).await?;

    // Use wrong password
    let bad_dsn = format!(
        "postgres://{}:WRONG_PASSWORD@127.0.0.1:{}/{db}?sslmode=disable",
        PG_CDC_USER,
        pg_port().await
    );

    let mut src = make_source(
        "auth-fail",
        &db,
        "slot_auth",
        "pub_auth",
        vec!["public.orders".into()],
        AllowList::default(),
    )
    .await;
    src.dsn = bad_dsn.into();
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let (tx, _rx) = test_common::acked_channel(&src, &ckpt, &src.id, 128);
    let handle = src.run(tx, ckpt).await;

    // Wait for task to fail - auth errors should cause quick exit, not infinite retry
    let result = timeout(Duration::from_secs(15), handle.join()).await;

    match result {
        Ok(Ok(())) => {
            info!("✓ auth failure caused source to exit");
        }
        Ok(Err(e)) => {
            info!("✓ auth failure caused panic: {}", e);
        }
        Err(_) => {
            panic!(
                "timeout - source should exit on auth failure, not retry forever"
            );
        }
    }

    cleanup_repl(&client, "pub_auth", "slot_auth").await;
    pg_drop_db(&db).await;
    Ok(())
}

/// A server certificate the source does not trust stops it at once with a
/// TLS error: a configuration or identity problem, never retried.
#[tokio::test]
#[ignore = "requires docker"]
async fn postgres_cdc_untrusted_server_certificate_stops_the_source()
-> Result<()> {
    let (db, client) = pg_setup("tls_untrusted").await?;
    client
        .execute("CREATE TABLE orders (id INT PRIMARY KEY)", &[])
        .await?;
    client
        .execute(&format!("GRANT SELECT ON orders TO {PG_CDC_USER}"), &[])
        .await?;
    create_pub_slot(&client, "pub_tls", "slot_tls", &["orders"]).await?;

    // Another CA than the one that signed the server's certificate.
    let other = {
        use rcgen::{BasicConstraints, CertificateParams, IsCa, KeyPair};
        let mut p = CertificateParams::new(Vec::<String>::new())?;
        p.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let ca = p.self_signed(&KeyPair::generate()?)?;
        let path = std::env::temp_dir()
            .join(format!("df-other-ca-{}.pem", std::process::id()));
        std::fs::write(&path, ca.pem())?;
        path.display().to_string()
    };
    let mut src = make_source(
        "tls-untrusted",
        &db,
        "slot_tls",
        "pub_tls",
        vec!["public.orders".into()],
        AllowList::default(),
    )
    .await;
    src.dsn = pg_cdc_dsn(&db)
        .await
        .replace(&test_common::test_tls().ca_file, &other)
        .into();
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let (tx, _rx) = test_common::acked_channel(&src, &ckpt, &src.id, 128);
    let handle = src.run(tx, ckpt).await;

    let result = timeout(Duration::from_secs(30), handle.join)
        .await
        .expect("a TLS failure stops the source, it is not retried")
        .expect("the source task ends");
    match result {
        Err(deltaforge_core::SourceError::Incompatible { details }) => {
            assert!(details.contains("TLS"), "{details}");
            assert!(
                details.to_lowercase().contains("unknown"),
                "names the untrusted issuer: {details}"
            );
        }
        other => panic!("expected a TLS incompatibility, got {other:?}"),
    }

    cleanup_repl(&client, "pub_tls", "slot_tls").await;
    pg_drop_db(&db).await;
    Ok(())
}

/// A server CA given only as the process CA file (`--tls-ca-file`, no
/// `sslrootcert`) is trusted by the replication stream too, as by every
/// other PostgreSQL connection. The only test of this binary that sets the
/// process CA file (set once per process); every other DSN here has its
/// own `sslrootcert`.
#[tokio::test]
#[ignore = "requires docker"]
async fn postgres_cdc_streams_with_the_process_ca_file_only() -> Result<()> {
    let (db, client) = pg_setup("tls_process_ca").await?;
    client
        .execute("CREATE TABLE orders (id INT PRIMARY KEY)", &[])
        .await?;
    client
        .execute(&format!("GRANT SELECT ON orders TO {PG_CDC_USER}"), &[])
        .await?;
    create_pub_slot(&client, "pub_pca", "slot_pca", &["orders"]).await?;

    let ca = &test_common::test_tls().ca_file;
    df_tls::set_default_ca_file(ca).map_err(|e| anyhow::anyhow!(e))?;
    let mut src = make_source(
        "tls-process-ca",
        &db,
        "slot_pca",
        "pub_pca",
        vec!["public.orders".into()],
        AllowList::default(),
    )
    .await;
    let dsn = pg_cdc_dsn(&db)
        .await
        .replace(&format!(" sslrootcert={ca}"), "");
    assert!(!dsn.contains("sslrootcert") && dsn.contains("verify-full"));
    src.dsn = dsn.into();
    let (mut rx, handle) = start_source(src).await?;

    client.execute("INSERT INTO orders VALUES (1)", &[]).await?;
    let events = collect_until(&mut rx, Duration::from_secs(30), |e| {
        e.iter().any(|x| has_id(x, 1))
    })
    .await;
    assert!(
        events.iter().any(|e| has_id(e, 1)),
        "the stream delivers the insert"
    );

    handle.stop();
    handle.join().await.ok();
    cleanup_repl(&client, "pub_pca", "slot_pca").await;
    pg_drop_db(&db).await;
    Ok(())
}

/// Test that missing slot is auto-created by ensure_slot_and_publication.
#[tokio::test]
#[ignore = "requires docker"]
async fn postgres_cdc_slot_auto_created() -> Result<()> {
    let (db, client) = pg_setup("slot_auto").await?;

    client
        .execute("CREATE TABLE orders (id INT PRIMARY KEY, name TEXT)", &[])
        .await?;
    client
        .execute("ALTER TABLE orders REPLICA IDENTITY FULL", &[])
        .await?;
    client
        .execute(&format!("GRANT SELECT ON orders TO {PG_CDC_USER}"), &[])
        .await?;

    // Create publication but NO slot - slot should be auto-created
    sources::postgres::postgres_publication::fixtures::recreate_registered(
        &client,
        "pub_auto",
        &["orders"],
    )
    .await?;
    client.execute("SELECT 1", &[]).await?;

    // Verify slot doesn't exist yet
    let slot_exists: bool = client
        .query_one("SELECT EXISTS(SELECT 1 FROM pg_replication_slots WHERE slot_name = 'auto_slot')", &[])
        .await?
        .get(0);
    assert!(!slot_exists, "slot should not exist before source starts");

    let src = make_source(
        "slot-auto",
        &db,
        "auto_slot",
        "pub_auto",
        vec!["public.orders".into()],
        AllowList::default(),
    )
    .await;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let (tx, mut rx) = test_common::acked_channel(&src, &ckpt, &src.id, 128);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;

    sleep(Duration::from_secs(2)).await;

    let slot_exists: bool = client
        .query_one("SELECT EXISTS(SELECT 1 FROM pg_replication_slots WHERE slot_name = 'auto_slot')", &[])
        .await?
        .get(0);
    assert!(slot_exists, "slot should be auto-created by source");
    info!("✓ slot auto-created");

    client
        .execute("INSERT INTO orders (id, name) VALUES (1, 'test')", &[])
        .await?;

    let event = next_event(&mut rx, Duration::from_secs(10))
        .await
        .expect("should receive create event");
    // Debezium uses Op::Create for inserts
    assert!(is_create_op(&event), "should be CREATE op");
    info!("✓ captured create event after slot auto-creation");

    // Verify envelope
    verify_event_envelope(&event, "postgresql");
    info!("✓ envelope verified");

    handle.stop();
    let _ = timeout(Duration::from_secs(5), handle.join()).await;

    // The slot the stream path created is provably this pipeline's: a
    // restart's preflight accepts it instead of calling it foreign.
    let verdict =
        sources::postgres::postgres_slot_owner::preflight_classify_slot(
            &ckpt,
            &pg_cdc_dsn(&db).await,
            &src.id,
            &src.pipeline,
            "auto_slot",
        )
        .await?;
    assert_eq!(
        verdict,
        sources::postgres::postgres_slot_owner::SlotPreflight::OwnedInactive
    );

    client
        .batch_execute("SELECT pg_drop_replication_slot('auto_slot')")
        .await
        .ok();
    sources::postgres::postgres_publication::fixtures::release_all(&client)
        .await?;
    client
        .execute("DROP PUBLICATION IF EXISTS pub_auto", &[])
        .await?;
    pg_drop_db(&db).await;
    Ok(())
}

/// Test that missing publication causes retry loop, and source recovers when admin creates it.
#[tokio::test]
#[ignore = "requires docker"]
async fn postgres_cdc_publication_missing_then_created() -> Result<()> {
    let (db, client) = pg_setup("pub_missing").await?;

    client
        .execute("CREATE TABLE orders (id INT PRIMARY KEY, name TEXT)", &[])
        .await?;
    client
        .execute("ALTER TABLE orders REPLICA IDENTITY FULL", &[])
        .await?;
    client
        .execute(&format!("GRANT SELECT ON orders TO {PG_CDC_USER}"), &[])
        .await?;

    sources::postgres::postgres_publication::fixtures::release_all(&client)
        .await?;
    client
        .execute("DROP PUBLICATION IF EXISTS missing_pub", &[])
        .await?;
    client.batch_execute("SELECT pg_drop_replication_slot('slot_missing_pub') WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name='slot_missing_pub')").await.ok();

    let pub_exists: bool = client
        .query_one("SELECT EXISTS(SELECT 1 FROM pg_publication WHERE pubname = 'missing_pub')", &[])
        .await?
        .get(0);
    assert!(!pub_exists, "publication should not exist before test");

    let src = make_source(
        "pub-missing",
        &db,
        "slot_missing_pub",
        "missing_pub",
        vec!["public.orders".into()],
        AllowList::default(),
    )
    .await;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let (tx, mut rx) = test_common::acked_channel(&src, &ckpt, &src.id, 128);
    // A separate superuser session on another database: reads statistics
    // and slot state without adding sessions to the test database.
    let (admin, admin_conn) =
        df_tls::connect(&pg_admin_dsn("postgres").await).await?;
    tokio::spawn(async move {
        admin_conn.await.ok();
    });
    let sessions_before = db_sessions(&admin, &db).await?;

    let handle = src.run(tx, ckpt).await;

    // The source retries its startup check while the publication is missing:
    // wait (bounded) for two attempts, each a session on the test database.
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let n = db_sessions(&admin, &db).await?;
        if n >= sessions_before + 2 {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the source made {} startup attempt(s) in 30 s, expected 2",
            n - sessions_before
        );
        sleep(Duration::from_millis(100)).await;
    }
    let pub_exists: bool = client
        .query_one("SELECT EXISTS(SELECT 1 FROM pg_publication WHERE pubname = 'missing_pub')", &[])
        .await?
        .get(0);
    assert!(
        !pub_exists,
        "publication should NOT be auto-created by source"
    );
    info!("✓ verified source does not auto-create publication");

    // Hold a transaction with an xid open so the source's slot creation has
    // to wait for it to reach a consistent point. While it waits the slot is
    // already `active`: the readiness condition this test used to rely on,
    // under which a row is written but never decoded.
    let (blocker, blocker_conn) =
        df_tls::connect(&pg_admin_dsn(&db).await).await?;
    tokio::spawn(async move {
        blocker_conn.await.ok();
    });
    blocker
        .batch_execute("BEGIN; SELECT pg_current_xact_id();")
        .await?;

    // The admin creates and registers it; the source creates its slot
    // after the registration (a slot from before it would be retained WAL).
    sources::postgres::postgres_publication::fixtures::recreate_registered(
        &client,
        "missing_pub",
        &["orders"],
    )
    .await?;
    info!("✓ admin created publication");

    // The old readiness condition: the slot exists and is active.
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    loop {
        let active: bool = admin
            .query_one(
                "SELECT coalesce(bool_or(active), false) FROM pg_replication_slots \
                 WHERE slot_name = 'slot_missing_pub'",
                &[],
            )
            .await?
            .get(0);
        if active {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the source never began creating its slot: {}",
            slot_diagnostics(&admin, "slot_missing_pub").await
        );
        sleep(Duration::from_millis(50)).await;
    }
    // Written under the old condition, while the slot is still being
    // created: it commits before the consistent point and is never decoded.
    const EARLY_ID: i32 = 1;
    client
        .execute(
            "INSERT INTO orders (id, name) VALUES ($1, 'early')",
            &[&EARLY_ID],
        )
        .await?;
    blocker.batch_execute("COMMIT").await?;

    // Readiness: a probe row delivered through the stream.
    let mut seen: Vec<i64> = Vec::new();
    let mut ready = false;
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    let mut probe = 1000;
    while !ready {
        assert!(
            std::time::Instant::now() < deadline,
            "no probe row was delivered within 60 s (delivered ids {seen:?}): {}",
            slot_diagnostics(&admin, "slot_missing_pub").await
        );
        probe += 1;
        client
            .execute(
                "INSERT INTO orders (id, name) VALUES ($1, 'probe')",
                &[&probe],
            )
            .await?;
        while let Some(ev) = next_event(&mut rx, Duration::from_secs(2)).await {
            let id = ev
                .after
                .as_ref()
                .map(test_common::row_view)
                .and_then(|v| v.get("id").and_then(|v| v.as_i64()));
            seen.extend(id);
            if id.is_some_and(|id| id > 1000) {
                ready = true;
                break;
            }
        }
    }
    info!(
        probes = probe - 1000,
        "✓ the source streams: a probe row was delivered"
    );

    // The row under test.
    client
        .execute("INSERT INTO orders (id, name) VALUES (2, 'test')", &[])
        .await?;
    let event = loop {
        let Some(ev) = next_event(&mut rx, Duration::from_secs(15)).await
        else {
            panic!(
                "the row written after readiness was not delivered (delivered ids \
                 {seen:?}): {}",
                slot_diagnostics(&admin, "slot_missing_pub").await
            );
        };
        if has_id(&ev, 2) {
            break ev;
        }
        seen.extend(
            ev.after
                .as_ref()
                .map(test_common::row_view)
                .and_then(|v| v.get("id").and_then(|v| v.as_i64())),
        );
    };
    assert!(is_create_op(&event), "should be CREATE op");
    info!("✓ captured create event after admin created publication");
    assert!(
        !seen.contains(&(EARLY_ID as i64)),
        "the row written while the slot was still being created was delivered \
         (delivered ids {seen:?}): the injected delay did not take effect"
    );

    verify_event_envelope(&event, "postgresql");

    handle.stop();
    let _ = timeout(Duration::from_secs(5), handle.join()).await;

    client
        .batch_execute("SELECT pg_drop_replication_slot('slot_missing_pub')")
        .await
        .ok();
    sources::postgres::postgres_publication::fixtures::release_all(&client)
        .await?;
    client
        .execute("DROP PUBLICATION IF EXISTS missing_pub", &[])
        .await?;
    pg_drop_db(&db).await;
    Ok(())
}

/// A delivery acknowledged while the stream is idle reaches the slot's
/// confirmed_flush_lsn within about a status interval (plus the source's
/// checkpoint reread), not at the replication client's next idle wakeup.
#[tokio::test]
#[ignore = "requires docker"]
async fn pg_idle_acknowledgement_reaches_the_slot_promptly() -> Result<()> {
    let (db, client) = pg_setup("idle_ack").await?;
    client
        .batch_execute(&format!(
            "CREATE TABLE orders (id INT PRIMARY KEY, name TEXT); \
             ALTER TABLE orders REPLICA IDENTITY FULL; \
             GRANT SELECT ON orders TO {PG_CDC_USER};"
        ))
        .await?;
    sources::postgres::postgres_publication::fixtures::recreate_registered(
        &client,
        "idle_ack_pub",
        &["orders"],
    )
    .await?;
    let (admin, admin_conn) =
        df_tls::connect(&pg_admin_dsn("postgres").await).await?;
    tokio::spawn(async move {
        admin_conn.await.ok();
    });

    let src = make_source(
        "idle-ack",
        &db,
        "slot_idle_ack",
        "idle_ack_pub",
        vec!["public.orders".into()],
        AllowList::default(),
    )
    .await;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let (tx, mut rx) = test_common::acked_channel(&src, &ckpt, &src.id, 128);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;

    // Readiness: a probe row delivered through the stream.
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    let mut probe = 1000;
    'ready: loop {
        assert!(
            std::time::Instant::now() < deadline,
            "no probe row was delivered within 60 s: {}",
            slot_diagnostics(&admin, "slot_idle_ack").await
        );
        probe += 1;
        client
            .execute(
                "INSERT INTO orders (id, name) VALUES ($1, 'probe')",
                &[&probe],
            )
            .await?;
        while let Some(ev) = next_event(&mut rx, Duration::from_secs(2)).await {
            if has_id(&ev, probe) {
                break 'ready;
            }
        }
    }

    // One row, then the stream stays idle.
    let before_row =
        query_lsn(&admin, "SELECT pg_current_wal_insert_lsn()::text")
            .await?
            .expect("wal position");
    client
        .execute("INSERT INTO orders (id, name) VALUES (2, 'row')", &[])
        .await?;
    let mut saw_row = false;
    let commit = loop {
        let item = timeout(Duration::from_secs(15), rx.recv())
            .await
            .ok()
            .flatten()
            .unwrap_or_else(|| panic!("the row's commit was not delivered"));
        match item {
            SourceItem::Event(e) if has_id(&e, 2) => saw_row = true,
            SourceItem::TxCommit { boundary, .. } if saw_row => {
                break boundary.checkpoint;
            }
            _ => {}
        }
    };

    // The delivery is acknowledged: its commit checkpoint is durable.
    ckpt.put_raw(&src.id, commit.as_bytes()).await?;
    let acked = std::time::Instant::now();
    let slot_lsn = "SELECT confirmed_flush_lsn::text FROM pg_replication_slots \
                    WHERE slot_name = 'slot_idle_ack'";
    loop {
        if query_lsn(&admin, slot_lsn)
            .await?
            .is_some_and(|l| l > before_row)
        {
            break;
        }
        assert!(
            acked.elapsed() < Duration::from_millis(2500),
            "confirmed_flush_lsn did not pass the acknowledged row within 2.5 s: {}",
            slot_diagnostics(&admin, "slot_idle_ack").await
        );
        sleep(Duration::from_millis(20)).await;
    }
    let delay = acked.elapsed();
    let retained: i64 = admin
        .query_one(
            "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)::bigint \
             FROM pg_replication_slots WHERE slot_name = 'slot_idle_ack'",
            &[],
        )
        .await?
        .get(0);
    info!(
        ?delay,
        retained_wal_bytes = retained,
        "✓ idle acknowledgement reached the slot"
    );

    handle.stop();
    let _ = timeout(Duration::from_secs(5), handle.join()).await;
    client
        .batch_execute("SELECT pg_drop_replication_slot('slot_idle_ack')")
        .await
        .ok();
    sources::postgres::postgres_publication::fixtures::release_all(&client)
        .await?;
    pg_drop_db(&db).await;
    Ok(())
}

/// While the captured tables are idle, WAL written elsewhere (an unpublished
/// table in the same database and a table in another database) must not stay
/// retained by the slot: confirmed_flush_lsn keeps up with the server. A
/// captured transaction left open across that period, and a captured row
/// written later, are both delivered after a restart, the open one complete.
#[tokio::test]
#[ignore = "requires docker"]
async fn pg_idle_captured_tables_do_not_retain_other_wal() -> Result<()> {
    let (db, client) = pg_setup("idle_wal").await?;
    client
        .batch_execute(&format!(
            "CREATE TABLE orders (id INT PRIMARY KEY, name TEXT); \
             ALTER TABLE orders REPLICA IDENTITY FULL; \
             GRANT SELECT ON orders TO {PG_CDC_USER}; \
             CREATE TABLE noise (id BIGSERIAL PRIMARY KEY, pad TEXT);"
        ))
        .await?;
    sources::postgres::postgres_publication::fixtures::recreate_registered(
        &client,
        "idle_wal_pub",
        &["orders"],
    )
    .await?;
    let (admin, admin_conn) =
        df_tls::connect(&pg_admin_dsn("postgres").await).await?;
    tokio::spawn(async move {
        admin_conn.await.ok();
    });
    admin
        .batch_execute(
            "DROP TABLE IF EXISTS df_idle_wal_noise; \
             CREATE TABLE df_idle_wal_noise (id BIGSERIAL PRIMARY KEY, pad TEXT);",
        )
        .await?;

    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let src = make_source(
        "idle-wal",
        &db,
        "slot_idle_wal",
        "idle_wal_pub",
        vec!["public.orders".into()],
        AllowList::default(),
    )
    .await;
    let (tx, mut rx) = test_common::acked_channel(&src, &ckpt, &src.id, 128);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;

    // Readiness: a probe row delivered and its commit acknowledged.
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    let mut probe = 1000;
    let commit = 'ready: loop {
        assert!(
            std::time::Instant::now() < deadline,
            "no probe row was delivered within 60 s: {}",
            slot_diagnostics(&admin, "slot_idle_wal").await
        );
        probe += 1;
        client
            .execute(
                "INSERT INTO orders (id, name) VALUES ($1, 'probe')",
                &[&probe],
            )
            .await?;
        let mut saw_probe = false;
        while let Ok(Some(item)) =
            timeout(Duration::from_secs(2), rx.recv()).await
        {
            match item {
                SourceItem::Event(e) if has_id(&e, probe) => saw_probe = true,
                SourceItem::TxCommit { boundary, .. } if saw_probe => {
                    break 'ready boundary.checkpoint;
                }
                _ => {}
            }
        }
    };
    ckpt.put_raw(&src.id, commit.as_bytes()).await?;

    // A captured transaction opened now stays open across the idle period.
    let (open_tx, open_conn) =
        df_tls::connect(&pg_admin_dsn(&db).await).await?;
    tokio::spawn(async move {
        open_conn.await.ok();
    });
    open_tx
        .batch_execute(
            "BEGIN; INSERT INTO orders (id, name) VALUES (3, 'open'); \
             INSERT INTO orders (id, name) VALUES (4, 'open');",
        )
        .await?;

    // Captured tables stay idle; about 100 MB of WAL is written elsewhere.
    for _ in 0..4 {
        client
            .batch_execute(
                "INSERT INTO noise (pad) \
                 SELECT repeat(md5(g::text), 6) FROM generate_series(1, 60000) g",
            )
            .await?;
        admin
            .batch_execute(
                "INSERT INTO df_idle_wal_noise (pad) \
                 SELECT repeat(md5(g::text), 6) FROM generate_series(1, 60000) g",
            )
            .await?;
    }
    let noise_end =
        query_lsn(&admin, "SELECT pg_current_wal_insert_lsn()::text")
            .await?
            .expect("wal position");

    let slot_lsn = "SELECT confirmed_flush_lsn::text FROM pg_replication_slots \
                    WHERE slot_name = 'slot_idle_wal'";
    // The sink acknowledges whatever the source hands over: row-less idle
    // boundaries carry the checkpoint that releases the WAL.
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut idle_boundaries = 0;
    loop {
        while let Ok(item) = rx.try_recv() {
            match item {
                SourceItem::Boundary { boundary } => {
                    idle_boundaries += 1;
                    ckpt.put_raw(&src.id, boundary.checkpoint.as_bytes())
                        .await?;
                }
                SourceItem::Event(e) => {
                    panic!("no captured row was written, got {e:?}")
                }
                _ => {}
            }
        }
        if query_lsn(&admin, slot_lsn)
            .await?
            .is_some_and(|l| l >= noise_end)
        {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "confirmed_flush_lsn stayed behind WAL written outside the captured \
             tables for 30 s while they were idle ({idle_boundaries} idle \
             boundaries): {}",
            slot_diagnostics(&admin, "slot_idle_wal").await
        );
        sleep(Duration::from_millis(200)).await;
    }

    // Restart on the same checkpoint store: a captured row written after the
    // idle period is delivered.
    handle.stop();
    let _ = timeout(Duration::from_secs(5), handle.join()).await;
    drop(rx);
    open_tx.batch_execute("COMMIT").await?;
    client
        .execute("INSERT INTO orders (id, name) VALUES (2, 'after')", &[])
        .await?;
    // The same state store, as a restarted process has.
    let mut src2 = make_source(
        "idle-wal",
        &db,
        "slot_idle_wal",
        "idle_wal_pub",
        vec!["public.orders".into()],
        AllowList::default(),
    )
    .await;
    src2.registry = Arc::clone(&src.registry);
    src2.backend = src.backend.clone();
    let (tx2, mut rx2) =
        test_common::acked_channel(&src2, &ckpt, &src2.id, 128);
    let handle2 = src2.run(tx2, Arc::clone(&ckpt)).await;
    let mut delivered = Vec::new();
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    while std::time::Instant::now() < deadline && !delivered.contains(&2) {
        if let Some(ev) = next_event(&mut rx2, Duration::from_secs(2)).await {
            delivered
                .extend([2, 3, 4].into_iter().filter(|&id| has_id(&ev, id)));
        }
    }
    assert_eq!(
        delivered,
        vec![3, 4, 2],
        "after the restart the transaction open across the idle period and \
         the row written later were not each delivered once, in commit \
         order: {}",
        slot_diagnostics(&admin, "slot_idle_wal").await
    );
    info!("✓ idle captured tables did not retain other WAL");

    handle2.stop();
    let _ = timeout(Duration::from_secs(5), handle2.join()).await;
    client
        .batch_execute("SELECT pg_drop_replication_slot('slot_idle_wal')")
        .await
        .ok();
    sources::postgres::postgres_publication::fixtures::release_all(&client)
        .await?;
    admin
        .batch_execute("DROP TABLE IF EXISTS df_idle_wal_noise")
        .await
        .ok();
    pg_drop_db(&db).await;
    Ok(())
}

// ── Unchanged TOAST ───────────────────────────────────────────────────────

/// A table whose large columns are stored out of line (EXTERNAL), a domain
/// among them, and one row of large values. `identity`: REPLICA IDENTITY.
async fn toast_table(
    client: &tokio_postgres::Client,
    identity: &str,
) -> Result<()> {
    client
        .batch_execute(&format!(
            "CREATE DOMAIN note_text AS text;
             CREATE TABLE toasty (
                 id int PRIMARY KEY, small int, body text, doc jsonb, blob bytea,
                 nums int[], note note_text, gone text);
             ALTER TABLE toasty ALTER body SET STORAGE EXTERNAL,
                 ALTER doc SET STORAGE EXTERNAL, ALTER blob SET STORAGE EXTERNAL,
                 ALTER nums SET STORAGE EXTERNAL, ALTER note SET STORAGE EXTERNAL;
             ALTER TABLE toasty REPLICA IDENTITY {identity};
             GRANT SELECT ON toasty TO {PG_CDC_USER};
             INSERT INTO toasty SELECT 1, 0,
                 (SELECT string_agg(md5(g::text), '') FROM generate_series(1, 4000) g),
                 jsonb_build_object('k', (SELECT string_agg(md5(g::text), '') FROM generate_series(1, 4000) g)),
                 (SELECT decode(string_agg(md5(g::text), ''), 'hex') FROM generate_series(1, 4000) g),
                 (SELECT array_agg(g) FROM generate_series(1, 20000) g),
                 (SELECT string_agg(md5((g + 7)::text), '') FROM generate_series(1, 4000) g),
                 NULL;"
        ))
        .await?;
    sources::postgres::postgres_publication::fixtures::recreate_registered(
        client,
        "toast_pub",
        &["toasty"],
    )
    .await?;
    Ok(())
}

const TOASTED: [&str; 5] = ["body", "doc", "blob", "nums", "note"];

/// A TOAST source; `complete`: a sink of the pipeline needs complete rows.
async fn toast_source(db: &str, slot: &str, complete: bool) -> PostgresSource {
    let src = make_source(
        slot,
        db,
        slot,
        "toast_pub",
        vec!["public.toasty".into()],
        AllowList::default(),
    )
    .await;
    // Initial snapshot (SnapshotCfg::default() is `never`): the existing
    // row arrives from the snapshot, then the stream continues.
    let mut src = src;
    src.snapshot_cfg = deltaforge_config::SnapshotCfg {
        mode: SnapshotMode::Initial,
        ..Default::default()
    };
    src.set_complete_rows_required(complete);
    src
}

/// The next row event of `toasty` with `op`, skipping everything else
/// (barriers and boundaries of a snapshot generation included).
async fn next_toasty(
    rx: &mut mpsc::Receiver<SourceItem>,
    op: Op,
) -> Option<Event> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        match tokio::time::timeout_at(deadline, rx.recv()).await {
            Ok(Some(SourceItem::Event(ev)))
                if ev.source.table == "toasty" && ev.op == op =>
            {
                return Some(*ev);
            }
            Ok(Some(_)) => continue,
            _ => return None,
        }
    }
}

fn value<'a>(
    row: &'a Option<deltaforge_core::CanonicalRow>,
    col: &str,
) -> &'a CanonicalValue {
    row.as_ref()
        .unwrap()
        .get(col)
        .unwrap_or_else(|| panic!("no column {col}"))
}

#[tokio::test]
#[ignore = "requires docker"]
async fn pg_full_identity_reconstructs_unchanged_toast_values() -> Result<()> {
    let (db, client) = pg_setup("toast_full").await?;
    toast_table(&client, "FULL").await?;
    // One state store across the restart, as a deployment keeps it.
    let backend = make_storage_backend().await;
    let registry =
        storage::DurableSchemaRegistry::new(Arc::clone(&backend)).await?;
    let mut src = toast_source(&db, "slot_toast_full", true).await;
    src.backend = Arc::clone(&backend);
    src.registry = Arc::clone(&registry);
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let (tx, mut rx) = test_common::acked_channel(&src, &ckpt, &src.id, 128);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;

    // Snapshot to CDC: the row arrives whole from the snapshot ...
    let snap = next_toasty(&mut rx, Op::Read).await.expect("snapshot row");
    let body: String = client
        .query_one("SELECT body FROM toasty", &[])
        .await?
        .get(0);
    let snap_view = test_common::row_view(snap.after.as_ref().unwrap());
    assert_eq!(snap_view["body"], serde_json::Value::String(body.clone()));

    // ... and an update leaving every large value unchanged is delivered whole:
    // each value the old row's, SQL NULL still NULL, the changed column new.
    client
        .execute("UPDATE toasty SET small = 1 WHERE id = 1", &[])
        .await?;
    let u = next_toasty(&mut rx, Op::Update).await.expect("update");
    for col in TOASTED {
        assert!(
            !matches!(value(&u.after, col), CanonicalValue::Unchanged),
            "{col} left unavailable"
        );
        assert_eq!(value(&u.after, col), value(&u.before, col), "{col}");
    }
    let view = test_common::row_view(u.after.as_ref().unwrap());
    assert_eq!(view["body"], serde_json::Value::String(body.clone()));
    assert_eq!(view["small"], serde_json::json!(1));
    assert_eq!(view["gone"], serde_json::Value::Null);

    // A changed large value is the new one, the others still the old row's.
    client
        .execute("UPDATE toasty SET body = body || 'x' WHERE id = 1", &[])
        .await?;
    let c = next_toasty(&mut rx, Op::Update)
        .await
        .expect("changed update");
    let view = test_common::row_view(c.after.as_ref().unwrap());
    assert_eq!(view["body"], serde_json::Value::String(format!("{body}x")));
    assert_eq!(value(&c.after, "doc"), value(&c.before, "doc"));

    // Restart: a new session (Relation messages again) still reconstructs.
    // The restarted source may re-snapshot; an update it streams after that
    // is the one checked, written until one arrives (bounded).
    handle.stop();
    let _ = timeout(Duration::from_secs(10), handle.join()).await;
    let mut src = toast_source(&db, "slot_toast_full", true).await;
    src.backend = Arc::clone(&backend);
    src.registry = Arc::clone(&registry);
    let (tx, mut rx) = test_common::acked_channel(&src, &ckpt, &src.id, 128);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    let mut restarted = None;
    for small in 10.. {
        assert!(
            std::time::Instant::now() < deadline,
            "no update streamed after the restart"
        );
        client
            .execute("UPDATE toasty SET small = $1 WHERE id = 1", &[&small])
            .await?;
        let got = timeout(Duration::from_secs(3), async {
            loop {
                let ev = next_toasty(&mut rx, Op::Update).await?;
                if test_common::row_view(ev.after.as_ref().unwrap())["small"]
                    == serde_json::json!(small)
                {
                    return Some(ev);
                }
            }
        })
        .await;
        match got {
            Ok(Some(ev)) => {
                restarted = Some(ev);
                break;
            }
            // The source ended: stop writing at once and report why.
            Ok(None) => {
                let ended =
                    timeout(Duration::from_secs(5), handle.join()).await;
                panic!("the restarted source ended: {ended:?}");
            }
            Err(_) => {}
        }
    }
    let r = restarted.expect("an update after the restart");
    for col in TOASTED {
        assert_eq!(
            value(&r.after, col),
            value(&r.before, col),
            "{col} after restart"
        );
    }

    handle.stop();
    let _ = timeout(Duration::from_secs(10), handle.join()).await;
    pg_drop_db(&db).await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires docker"]
async fn pg_partial_row_pipeline_keeps_unchanged_toast_unavailable()
-> Result<()> {
    let (db, client) = pg_setup("toast_partial").await?;
    toast_table(&client, "DEFAULT").await?;
    // Sinks that accept partial rows: no FULL needed, the value stays unsent.
    let src = toast_source(&db, "slot_toast_partial", false).await;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let (tx, mut rx) = test_common::acked_channel(&src, &ckpt, &src.id, 128);
    let handle = src.run(tx, ckpt).await;
    next_toasty(&mut rx, Op::Read).await.expect("snapshot row");
    client
        .execute("UPDATE toasty SET small = 1 WHERE id = 1", &[])
        .await?;
    let u = next_toasty(&mut rx, Op::Update).await.expect("update");
    for col in TOASTED {
        assert!(
            matches!(value(&u.after, col), CanonicalValue::Unchanged),
            "{col}"
        );
    }
    handle.stop();
    let _ = timeout(Duration::from_secs(10), handle.join()).await;
    pg_drop_db(&db).await;
    Ok(())
}

/// A pipeline that needs complete rows refuses, before streaming, every
/// captured table with a TOAST-capable column and no FULL identity: the
/// error names each one with its exact statement, no row value appears, the
/// checkpoint stays, and a pipeline whose sinks accept partial rows runs.
#[tokio::test]
#[ignore = "requires docker"]
async fn pg_complete_rows_refuse_a_table_without_full_identity_at_start()
-> Result<()> {
    use deltaforge_core::incident::{
        EvidenceKey as K, EvidenceValue as V, ReasonCode,
    };
    let (db, client) = pg_setup("toast_refuse").await?;
    toast_table(&client, "FULL").await?;
    client
        .batch_execute(&format!(
            "CREATE TABLE \"Mixed Docs\" (id int PRIMARY KEY, body text);
             ALTER TABLE \"Mixed Docs\" REPLICA IDENTITY FULL;
             INSERT INTO \"Mixed Docs\" VALUES (1, 'secret-mixed-docs-value');
             CREATE TABLE plain (id int PRIMARY KEY, n int);
             INSERT INTO plain VALUES (1, 424242);
             GRANT SELECT ON \"Mixed Docs\", plain TO {PG_CDC_USER};"
        ))
        .await?;
    sources::postgres::postgres_publication::fixtures::recreate_registered(
        &client,
        "toast_pub",
        &["toasty", "\"Mixed Docs\"", "plain"],
    )
    .await?;
    // One state store across the runs (the continuity record of run 1).
    let (registry, backend) = shared_registry().await;
    let source = |complete: bool| {
        let db = db.clone();
        let (registry, backend) = (registry.clone(), backend.clone());
        async move {
            let mut src = make_source(
                "slot_toast_refuse",
                &db,
                "slot_toast_refuse",
                "toast_pub",
                vec![
                    "public.toasty".into(),
                    "public.Mixed Docs".into(),
                    "public.plain".into(),
                ],
                AllowList::default(),
            )
            .await;
            src.registry = registry;
            src.backend = backend;
            src.set_complete_rows_required(complete);
            src
        }
    };
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);

    // Run 1, every table FULL: streams; a graceful stop records the
    // checkpoint.
    {
        let src = source(true).await;
        let (tx, mut rx) =
            test_common::acked_channel(&src, &ckpt, &src.id, 128);
        let handle = src.run(tx, ckpt.clone()).await;
        wait_ready(&handle, Duration::from_secs(3)).await?;
        client
            .execute("UPDATE plain SET n = n + 1 WHERE id = 1", &[])
            .await?;
        let ev = collect_until(&mut rx, Duration::from_secs(15), |e| {
            e.iter().any(|x| x.source.table == "plain")
        })
        .await;
        assert!(
            ev.iter().any(|x| x.source.table == "plain"),
            "run 1 streams"
        );
        handle.stop();
        handle.join().await.ok();
    }
    let cp0 = ckpt
        .get_raw("slot_toast_refuse")
        .await?
        .expect("run 1 checkpoint");

    client
        .batch_execute(
            "ALTER TABLE toasty REPLICA IDENTITY DEFAULT;
             ALTER TABLE \"Mixed Docs\" REPLICA IDENTITY NOTHING;",
        )
        .await?;

    // Run 2, a sink needs complete rows: refused at start.
    let src = source(true).await;
    let (tx, mut rx) = test_common::acked_channel(&src, &ckpt, &src.id, 128);
    let handle = src.run(tx, ckpt.clone()).await;
    let ended = timeout(Duration::from_secs(30), handle.join())
        .await
        .expect("the source stops at start")
        .expect_err("refused");
    let err = ended
        .downcast_ref::<deltaforge_core::SourceError>()
        .unwrap_or_else(|| panic!("a source error: {ended:#}"));
    let text = err.root().to_string();
    for statement in [
        r#"ALTER TABLE "public"."Mixed Docs" REPLICA IDENTITY FULL;"#,
        r#"ALTER TABLE "public"."toasty" REPLICA IDENTITY FULL;"#,
    ] {
        assert!(text.contains(statement), "{statement} missing: {text}");
    }
    assert!(text.contains("2 table(s)"), "{text}");
    assert!(!text.contains("plain"), "no TOAST-capable column: {text}");
    // Names only: no row value of any table.
    let everything = format!("{ended:?} {text} {err}");
    for value in ["c4ca4238", "secret-mixed-docs-value", "424242", "424243"] {
        assert!(!everything.contains(value), "row value {value} exposed");
    }
    let draft = err.draft().expect("an incident");
    assert_eq!(draft.reason_code, ReasonCode::PgTableUnsupported);
    assert_eq!(
        draft.evidence.get(K::BlockingCount),
        Some(&V::Count { value: 2 })
    );
    // A name outside identifier characters is evidence as its digest.
    assert!(draft.evidence.holds(K::Table, "public.Mixed Docs"));
    assert!(
        next_event(&mut rx, Duration::from_millis(200))
            .await
            .is_none(),
        "nothing delivered"
    );
    assert_eq!(
        ckpt.get_raw("slot_toast_refuse").await?.as_deref(),
        Some(cp0.as_slice()),
        "the checkpoint stays"
    );

    // Run 3, every sink accepts partial rows: no refusal.
    let src = source(false).await;
    let (tx, mut rx) = test_common::acked_channel(&src, &ckpt, &src.id, 128);
    let handle = src.run(tx, ckpt.clone()).await;
    wait_ready(&handle, Duration::from_secs(3)).await?;
    client
        .execute("UPDATE plain SET n = n + 1 WHERE id = 1", &[])
        .await?;
    let ev = collect_until(&mut rx, Duration::from_secs(15), |e| {
        e.iter().any(|x| x.source.table == "plain")
    })
    .await;
    assert!(
        ev.iter().any(|x| x.source.table == "plain"),
        "a partial-row pipeline streams"
    );
    assert!(!handle.join.is_finished(), "a partial-row pipeline runs");
    handle.stop();
    handle.join().await.ok();
    pg_drop_db(&db).await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires docker"]
async fn pg_identity_change_stops_before_the_next_incomplete_row() -> Result<()>
{
    let (db, client) = pg_setup("toast_change").await?;
    toast_table(&client, "FULL").await?;
    let src = toast_source(&db, "slot_toast_change", true).await;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let (tx, mut rx) = test_common::acked_channel(&src, &ckpt, &src.id, 128);
    let handle = src.run(tx, ckpt).await;
    next_toasty(&mut rx, Op::Read).await.expect("snapshot row");
    client
        .execute("UPDATE toasty SET small = 1 WHERE id = 1", &[])
        .await?;
    next_toasty(&mut rx, Op::Update)
        .await
        .expect("update under FULL");

    // The identity drops to DEFAULT: the next update's Relation message is
    // revalidated and the source stops before its row.
    client
        .batch_execute(
            "ALTER TABLE toasty REPLICA IDENTITY DEFAULT;
             UPDATE toasty SET small = 2 WHERE id = 1",
        )
        .await?;
    let ended = timeout(Duration::from_secs(30), handle.join())
        .await
        .expect("the source stops");
    let err = format!("{:?}", ended.expect_err("refused"));
    assert!(err.contains("REPLICA IDENTITY FULL"), "{err}");
    while let Some(ev) = next_event(&mut rx, Duration::from_millis(500)).await {
        assert!(
            !(ev.source.table == "toasty"
                && test_common::row_view(ev.after.as_ref().unwrap())["small"]
                    == serde_json::json!(2)),
            "the incomplete row was delivered"
        );
    }
    pg_drop_db(&db).await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires docker"]
async fn pg_reconnect_revalidates_complete_rows() -> Result<()> {
    let (db, client) = pg_setup("toast_reconnect").await?;
    toast_table(&client, "FULL").await?;
    let src = toast_source(&db, "slot_toast_reconnect", true).await;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let (tx, mut rx) = test_common::acked_channel(&src, &ckpt, &src.id, 128);
    let handle = src.run(tx, ckpt).await;
    next_toasty(&mut rx, Op::Read).await.expect("snapshot row");
    client
        .execute("UPDATE toasty SET small = 1 WHERE id = 1", &[])
        .await?;
    next_toasty(&mut rx, Op::Update)
        .await
        .expect("update under FULL");

    // The stream drops; while it is down the identity drops to DEFAULT and
    // a row is updated. The reconnected session's Relation message is
    // revalidated: the source stops before that row.
    let (admin, admin_conn) =
        df_tls::connect(&pg_admin_dsn("postgres").await).await?;
    tokio::spawn(async move {
        admin_conn.await.ok();
    });
    admin
        .batch_execute(
            "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots \
             WHERE slot_name = 'slot_toast_reconnect' AND active_pid IS NOT NULL",
        )
        .await?;
    client
        .batch_execute(
            "ALTER TABLE toasty REPLICA IDENTITY DEFAULT;
             UPDATE toasty SET small = 2 WHERE id = 1",
        )
        .await?;
    let ended = timeout(Duration::from_secs(60), handle.join())
        .await
        .expect("the source stops after reconnecting");
    let err = format!("{:?}", ended.expect_err("refused"));
    assert!(err.contains("REPLICA IDENTITY FULL"), "{err}");
    while let Some(ev) = next_event(&mut rx, Duration::from_millis(500)).await {
        assert!(
            !(ev.source.table == "toasty"
                && test_common::row_view(ev.after.as_ref().unwrap())["small"]
                    == serde_json::json!(2)),
            "the incomplete row was delivered"
        );
    }
    pg_drop_db(&db).await;
    Ok(())
}

/// After the stream drops and reconnects, a table kept at FULL is still
/// reconstructed: an update made while the stream was down arrives with
/// every unchanged TOAST value whole.
#[tokio::test]
#[ignore = "requires docker"]
async fn pg_full_identity_reconstructs_after_a_reconnect() -> Result<()> {
    let (db, client) = pg_setup("toast_reconn_full").await?;
    toast_table(&client, "FULL").await?;
    let src = toast_source(&db, "slot_toast_reconn_full", true).await;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let (tx, mut rx) = test_common::acked_channel(&src, &ckpt, &src.id, 128);
    let handle = src.run(tx, ckpt).await;
    next_toasty(&mut rx, Op::Read).await.expect("snapshot row");
    let body: String = client
        .query_one("SELECT body FROM toasty", &[])
        .await?
        .get(0);

    let (admin, admin_conn) =
        df_tls::connect(&pg_admin_dsn("postgres").await).await?;
    tokio::spawn(async move {
        admin_conn.await.ok();
    });
    admin
        .batch_execute(
            "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots \
             WHERE slot_name = 'slot_toast_reconn_full' AND active_pid IS NOT NULL",
        )
        .await?;
    client
        .execute("UPDATE toasty SET small = 7 WHERE id = 1", &[])
        .await?;

    let u = next_toasty(&mut rx, Op::Update)
        .await
        .expect("the update arrives after the reconnect");
    for col in TOASTED {
        assert!(
            !matches!(value(&u.after, col), CanonicalValue::Unchanged),
            "{col} left unavailable after the reconnect"
        );
        assert_eq!(value(&u.after, col), value(&u.before, col), "{col}");
    }
    let view = test_common::row_view(u.after.as_ref().unwrap());
    assert_eq!(view["body"], serde_json::Value::String(body));
    assert_eq!(view["small"], serde_json::json!(7));
    assert!(!handle.join.is_finished(), "the source keeps running");
    handle.stop();
    let _ = timeout(Duration::from_secs(10), handle.join()).await;
    pg_drop_db(&db).await;
    Ok(())
}

/// A query returning one LSN as text, as a number (`None` for NULL).
async fn query_lsn(
    admin: &tokio_postgres::Client,
    sql: &str,
) -> Result<Option<u64>> {
    let text: Option<String> = admin.query_one(sql, &[]).await?.get(0);
    Ok(text.and_then(|t| {
        let (hi, lo) = t.split_once('/')?;
        Some(
            (u64::from_str_radix(hi, 16).ok()? << 32)
                | u64::from_str_radix(lo, 16).ok()?,
        )
    }))
}

/// Sessions ever established to `db` (fresh statistics snapshot).
async fn db_sessions(admin: &tokio_postgres::Client, db: &str) -> Result<i64> {
    admin
        .batch_execute("SELECT pg_stat_clear_snapshot()")
        .await?;
    Ok(admin
        .query_one(
            "SELECT sessions FROM pg_stat_database WHERE datname = $1",
            &[&db],
        )
        .await?
        .get(0))
}

/// A slot's state and the walsender holding it, for a bounded wait's
/// failure message.
async fn slot_diagnostics(
    admin: &tokio_postgres::Client,
    slot: &str,
) -> String {
    let rows = admin
        .query(
            "SELECT s.active, s.active_pid, s.confirmed_flush_lsn::text, \
             r.state, r.sent_lsn::text \
             FROM pg_replication_slots s \
             LEFT JOIN pg_stat_replication r ON r.pid = s.active_pid \
             WHERE s.slot_name = $1",
            &[&slot],
        )
        .await;
    match rows {
        Ok(rows) if rows.is_empty() => format!("slot {slot} does not exist"),
        Ok(rows) => rows
            .iter()
            .map(|r| {
                format!(
                    "slot={slot} active={} pid={:?} confirmed_flush={:?} \
                     walsender_state={:?} sent={:?}",
                    r.get::<_, bool>(0),
                    r.get::<_, Option<i32>>(1),
                    r.get::<_, Option<String>>(2),
                    r.get::<_, Option<String>>(3),
                    r.get::<_, Option<String>>(4),
                )
            })
            .collect::<Vec<_>>()
            .join("; "),
        Err(e) => format!("slot diagnostics unavailable: {e}"),
    }
}

/// Test error handling: invalid DSN format.
#[tokio::test]
#[ignore = "requires docker"]
async fn postgres_cdc_invalid_dsn() -> Result<()> {
    init_test_tracing();
    let _ = pg_get_container().await;

    let mut src = make_source(
        "bad-dsn",
        "invalid",
        "any_slot",
        "any_pub",
        vec!["public.orders".into()],
        AllowList::default(),
    )
    .await;
    src.dsn = "not-a-valid-dsn-at-all".into();
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let (tx, _rx) = test_common::acked_channel(&src, &ckpt, &src.id, 128);
    let handle = src.run(tx, ckpt).await;

    let result = timeout(Duration::from_secs(10), handle.join()).await;

    match result {
        Ok(Ok(())) => info!("✓ source exited due to invalid DSN"),
        Ok(Err(e)) => info!("✓ source panicked due to invalid DSN: {}", e),
        Err(_) => panic!("timeout - source should exit quickly on invalid DSN"),
    }

    Ok(())
}

/// Test error handling: connection refused (wrong port).
#[tokio::test]
#[ignore = "requires docker"]
async fn postgres_cdc_connection_refused() -> Result<()> {
    init_test_tracing();
    let _ = pg_get_container().await;

    let bad_dsn = format!(
        "postgres://{}:{}@127.0.0.1:59999/testdb?sslmode=disable",
        PG_CDC_USER,
        test_common::PG_CDC_PASS
    );

    let mut src = make_source(
        "conn-refused",
        "invalid",
        "any_slot",
        "any_pub",
        vec!["public.orders".into()],
        AllowList::default(),
    )
    .await;
    src.dsn = bad_dsn.into();
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let (tx, _rx) = test_common::acked_channel(&src, &ckpt, &src.id, 128);
    let handle = src.run(tx, ckpt).await;

    let result = timeout(Duration::from_secs(10), handle.join()).await;

    match result {
        Ok(Ok(())) => info!("✓ source exited due to connection failure"),
        Ok(Err(e)) => {
            info!("✓ source panicked due to connection failure: {}", e)
        }
        Err(_) => info!(
            "✓ source in reconnect loop (expected for transient connection errors)"
        ),
    }

    Ok(())
}

/// Test replica identity modes (DEFAULT vs FULL).
#[tokio::test]
#[ignore = "requires docker"]
async fn postgres_cdc_replica_identity_modes() -> Result<()> {
    let (db, client) = pg_setup("replica_id").await?;

    client
        .execute(
            "CREATE TABLE ri_default (id INT PRIMARY KEY, data TEXT)",
            &[],
        )
        .await?;

    client
        .execute("CREATE TABLE ri_full (id INT PRIMARY KEY, data TEXT)", &[])
        .await?;
    client
        .execute("ALTER TABLE ri_full REPLICA IDENTITY FULL", &[])
        .await?;

    client
        .execute(
            &format!("GRANT SELECT ON ri_default, ri_full TO {PG_CDC_USER}"),
            &[],
        )
        .await?;
    create_pub_slot(&client, "pub_ri", "slot_ri", &["ri_default", "ri_full"])
        .await?;

    let registry = make_registry().await;
    let (loader, _scope) = test_common::pg_scoped_loader(
        &pg_admin_dsn(&db).await,
        registry.clone(),
        "acme",
    )
    .await?;

    let default_schema = loader.load_schema("public", "ri_default").await?;
    assert_eq!(
        default_schema.schema.replica_identity,
        Some("default".to_string())
    );
    info!("✓ DEFAULT replica identity captured");

    let full_schema = loader.load_schema("public", "ri_full").await?;
    assert_eq!(
        full_schema.schema.replica_identity,
        Some("full".to_string())
    );
    info!("✓ FULL replica identity captured");

    let src = make_source(
        "ri",
        &db,
        "slot_ri",
        "pub_ri",
        vec!["public.ri_default".into(), "public.ri_full".into()],
        AllowList::default(),
    )
    .await;
    let (mut rx, handle) = start_source(src).await?;

    client
        .execute(
            "INSERT INTO ri_default (id, data) VALUES (1, 'original')",
            &[],
        )
        .await?;
    client
        .execute("INSERT INTO ri_full (id, data) VALUES (1, 'original')", &[])
        .await?;
    client
        .execute("UPDATE ri_default SET data = 'modified' WHERE id = 1", &[])
        .await?;
    client
        .execute("UPDATE ri_full SET data = 'modified' WHERE id = 1", &[])
        .await?;

    let events =
        collect_until(&mut rx, Duration::from_secs(10), |e| e.len() >= 4).await;

    // Verify envelope on all events
    for e in &events {
        verify_event_envelope(e, "postgresql");
    }
    info!("✓ envelope verified for all replica identity events");

    let full_update = events
        .iter()
        .find(|e| e.op == Op::Update && e.source.table.contains("ri_full"));
    if let Some(upd) = full_update {
        let before = test_common::row_view(
            upd.before.as_ref().expect("FULL should have before"),
        );
        assert_eq!(before["id"], 1);
        assert_eq!(before["data"], "original");
        info!("✓ ri_full UPDATE has full before image");
    }

    let default_update = events
        .iter()
        .find(|e| e.op == Op::Update && e.source.table.contains("ri_default"));
    if let Some(upd) = default_update {
        let before = upd.before.as_ref();
        info!("ri_default UPDATE before: {:?}", before);
    }

    handle.stop();
    handle.join().await.ok();
    cleanup_repl(&client, "pub_ri", "slot_ri").await;
    pg_drop_db(&db).await;
    Ok(())
}

/// Test graceful shutdown during active streaming.
#[tokio::test]
#[ignore = "requires docker"]
async fn postgres_cdc_graceful_shutdown() -> Result<()> {
    let (db, client) = pg_setup("shutdown").await?;

    client
        .execute(
            "CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(64))",
            &[],
        )
        .await?;
    client
        .execute("ALTER TABLE orders REPLICA IDENTITY FULL", &[])
        .await?;
    client
        .execute(&format!("GRANT SELECT ON orders TO {PG_CDC_USER}"), &[])
        .await?;
    create_pub_slot(&client, "pub_shutdown", "slot_shutdown", &["orders"])
        .await?;

    let src = make_source(
        "shutdown",
        &db,
        "slot_shutdown",
        "pub_shutdown",
        vec!["public.orders".into()],
        AllowList::default(),
    )
    .await;
    let (mut rx, handle) = start_source(src).await?;

    client
        .execute("INSERT INTO orders VALUES (1, 'test')", &[])
        .await?;
    let events = collect_until(&mut rx, Duration::from_secs(10), |e| {
        e.iter().any(|x| has_id(x, 1))
    })
    .await;
    assert!(events.iter().any(|e| has_id(e, 1)));

    let start = Instant::now();
    handle.stop();

    let join_result = timeout(Duration::from_secs(15), handle.join()).await;
    let elapsed = start.elapsed();

    match join_result {
        Ok(Ok(())) => info!("✓ graceful shutdown completed in {:?}", elapsed),
        Ok(Err(e)) => {
            info!("✓ shutdown with join error: {} in {:?}", e, elapsed)
        }
        Err(_) => panic!("shutdown took too long (>5s)"),
    }

    cleanup_repl(&client, "pub_shutdown", "slot_shutdown").await;
    pg_drop_db(&db).await;
    Ok(())
}

/// Test multiple tables in single publication.
#[tokio::test]
#[ignore = "requires docker"]
async fn postgres_cdc_multi_table() -> Result<()> {
    let (db, client) = pg_setup("multi").await?;

    client
        .execute(
            "CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(64))",
            &[],
        )
        .await?;
    client
        .execute(
            "CREATE TABLE customers (id INT PRIMARY KEY, name VARCHAR(128))",
            &[],
        )
        .await?;
    client
        .execute(
            "CREATE TABLE products (id INT PRIMARY KEY, title VARCHAR(256))",
            &[],
        )
        .await?;

    for tbl in &["orders", "customers", "products"] {
        client
            .execute(&format!("ALTER TABLE {} REPLICA IDENTITY FULL", tbl), &[])
            .await?;
        client
            .execute(
                &format!("GRANT SELECT ON {} TO {}", tbl, PG_CDC_USER),
                &[],
            )
            .await?;
    }

    create_pub_slot(
        &client,
        "pub_multi",
        "slot_multi",
        &["orders", "customers", "products"],
    )
    .await?;

    let src = make_source(
        "multi",
        &db,
        "slot_multi",
        "pub_multi",
        vec![
            "public.orders".into(),
            "public.customers".into(),
            "public.products".into(),
        ],
        AllowList::default(),
    )
    .await;
    let (mut rx, handle) = start_source(src).await?;

    client
        .execute("INSERT INTO orders VALUES (1, 'SKU-001')", &[])
        .await?;
    client
        .execute("INSERT INTO customers VALUES (1, 'Alice')", &[])
        .await?;
    client
        .execute("INSERT INTO products VALUES (1, 'Widget')", &[])
        .await?;

    let events = collect_until(&mut rx, Duration::from_secs(15), |e| {
        let has_orders = e.iter().any(|x| x.source.table.contains("orders"));
        let has_customers =
            e.iter().any(|x| x.source.table.contains("customers"));
        let has_products =
            e.iter().any(|x| x.source.table.contains("products"));
        has_orders && has_customers && has_products
    })
    .await;

    assert!(
        events.iter().any(|e| e.source.table.contains("orders")),
        "missing orders event"
    );
    assert!(
        events.iter().any(|e| e.source.table.contains("customers")),
        "missing customers event"
    );
    assert!(
        events.iter().any(|e| e.source.table.contains("products")),
        "missing products event"
    );
    info!("✓ multi-table CDC works");

    // Verify envelope on all events from different tables
    for e in &events {
        verify_event_envelope(e, "postgresql");
    }
    info!("✓ envelope verified for multi-table events");

    handle.stop();
    handle.join().await.ok();
    cleanup_repl(&client, "pub_multi", "slot_multi").await;
    pg_drop_db(&db).await;
    Ok(())
}

/// Test handling of NULL values in various column types.
#[tokio::test]
#[ignore = "requires docker"]
async fn postgres_cdc_null_handling() -> Result<()> {
    let (db, client) = pg_setup("nulls").await?;

    client
        .execute(
            "CREATE TABLE nullable_test (
            id INT PRIMARY KEY,
            text_col TEXT,
            int_col INT,
            json_col JSONB,
            array_col TEXT[]
        )",
            &[],
        )
        .await?;
    client
        .execute("ALTER TABLE nullable_test REPLICA IDENTITY FULL", &[])
        .await?;
    client
        .execute(
            &format!("GRANT SELECT ON nullable_test TO {PG_CDC_USER}"),
            &[],
        )
        .await?;
    create_pub_slot(&client, "pub_null", "slot_null", &["nullable_test"])
        .await?;

    let src = make_source(
        "nulls",
        &db,
        "slot_null",
        "pub_null",
        vec!["public.nullable_test".into()],
        AllowList::default(),
    )
    .await;
    let (mut rx, handle) = start_source(src).await?;

    client
        .execute("INSERT INTO nullable_test (id) VALUES (1)", &[])
        .await?;

    client.execute(
        "INSERT INTO nullable_test VALUES (2, 'text', 42, '{\"k\":1}', ARRAY['a','b'])",
        &[]
    ).await?;

    client
        .execute("UPDATE nullable_test SET text_col = NULL WHERE id = 2", &[])
        .await?;

    let events =
        collect_until(&mut rx, Duration::from_secs(10), |e| e.len() >= 3).await;

    // Verify NULL handling in INSERT (using is_create_op for Debezium compatibility)
    let null_insert = events.iter().find(|e| is_create_op(e) && has_id(e, 1));
    if let Some(ins) = null_insert {
        let after = test_common::row_view(ins.after.as_ref().unwrap());
        assert!(after["text_col"].is_null());
        assert!(after["int_col"].is_null());
        info!("✓ NULL values in CREATE handled correctly");

        verify_event_envelope(ins, "postgresql");
    }

    let null_update =
        events.iter().find(|e| e.op == Op::Update && has_id(e, 2));
    if let Some(upd) = null_update {
        let after = test_common::row_view(upd.after.as_ref().unwrap());
        assert!(after["text_col"].is_null());
        info!("✓ NULL values in UPDATE handled correctly");

        verify_event_envelope(upd, "postgresql");
    }

    handle.stop();
    handle.join().await.ok();
    cleanup_repl(&client, "pub_null", "slot_null").await;
    pg_drop_db(&db).await;
    Ok(())
}

// =============================================================================
// OUTBOX PATTERN TESTS
// =============================================================================

/// Test outbox capture via pg_logical_emit_message().
/// Verifies:
/// - Matching prefix -> source.schema = "__outbox"
/// - Non-matching prefix -> source.schema = "__wal_message"
/// - JSON payload arrives in event.after
/// - source.table set to the message prefix
#[tokio::test]
#[ignore = "requires docker"]
async fn postgres_cdc_outbox_capture() -> Result<()> {
    let (db, client) = pg_setup("outbox").await?;

    // Need a table + publication for the replication slot to work,
    // but outbox events come from WAL messages, not table changes.
    client
        .execute(
            "CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(64))",
            &[],
        )
        .await?;
    client
        .execute("ALTER TABLE orders REPLICA IDENTITY FULL", &[])
        .await?;
    client
        .execute(&format!("GRANT SELECT ON orders TO {PG_CDC_USER}"), &[])
        .await?;
    create_pub_slot(&client, "pub_outbox", "slot_outbox", &["orders"]).await?;

    let src = make_source(
        "outbox",
        &db,
        "slot_outbox",
        "pub_outbox",
        vec!["public.orders".into()],
        AllowList::new(&["outbox".to_string()]),
    )
    .await;
    let (mut rx, handle) = start_source(src).await?;

    // Emit outbox message (transactional = true)
    client
        .execute(
            "SELECT pg_logical_emit_message(true, 'outbox', '{\"aggregate_type\":\"Order\",\"aggregate_id\":\"42\",\"event_type\":\"OrderCreated\",\"payload\":{\"total\":99.99}}')",
            &[],
        )
        .await?;

    // Emit non-outbox message
    client
        .execute(
            "SELECT pg_logical_emit_message(true, 'audit', '{\"action\":\"login\"}')",
            &[],
        )
        .await?;

    // Also insert a normal table row to verify coexistence
    client
        .execute("INSERT INTO orders VALUES (1, 'sku-1')", &[])
        .await?;

    let events = collect_until(&mut rx, Duration::from_secs(15), |e| {
        let has_outbox = e.iter().any(|x| x.source.table == "outbox");
        let has_audit = e.iter().any(|x| x.source.table == "audit");
        let has_order = e.iter().any(|x| x.source.table == "orders");
        has_outbox && has_audit && has_order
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
        "matching prefix should be tagged __outbox"
    );
    assert_eq!(outbox_ev.op, Op::Create);
    let after = test_common::row_view(
        outbox_ev.after.as_ref().expect("should have payload"),
    );
    assert_eq!(after["aggregate_type"], "Order");
    assert_eq!(after["aggregate_id"], "42");
    assert_eq!(after["event_type"], "OrderCreated");
    assert_eq!(after["payload"]["total"], 99.99);
    info!("✓ outbox event captured with __outbox sentinel and full payload");

    // --- Non-matching WAL message ---
    let audit_ev = events
        .iter()
        .find(|e| e.source.table == "audit")
        .expect("should have audit event");
    assert_eq!(
        audit_ev.source.schema.as_deref(),
        Some("__wal_message"),
        "non-matching prefix should be tagged __wal_message"
    );
    // A non-outbox message is its content bytes, exactly as sent.
    assert_eq!(
        audit_ev.after.as_ref().unwrap().get("content"),
        Some(&deltaforge_core::CanonicalValue::Bytes(
            br#"{"action":"login"}"#.to_vec()
        ))
    );
    info!("✓ non-matching WAL message tagged __wal_message");

    // --- Normal table event coexists ---
    let order_ev = events
        .iter()
        .find(|e| e.source.table == "orders")
        .expect("should have table event");
    assert_eq!(order_ev.source.schema.as_deref(), Some("public"));
    assert!(is_create_op(order_ev));
    info!("✓ normal table CDC coexists with outbox capture");

    handle.stop();
    handle.join().await.ok();
    cleanup_repl(&client, "pub_outbox", "slot_outbox").await;
    pg_drop_db(&db).await;
    Ok(())
}

/// Test outbox with glob prefix patterns (multi-outbox).
/// Verifies that `outbox_%` matches `outbox_orders` and `outbox_payments`
/// but not `audit`.
#[tokio::test]
#[ignore = "requires docker"]
async fn postgres_cdc_outbox_glob_prefix() -> Result<()> {
    let (db, client) = pg_setup("outbox_glob").await?;

    client
        .execute("CREATE TABLE stub (id INT PRIMARY KEY)", &[])
        .await?;
    client
        .execute(&format!("GRANT SELECT ON stub TO {PG_CDC_USER}"), &[])
        .await?;
    create_pub_slot(&client, "pub_obglob", "slot_obglob", &["stub"]).await?;

    let src = make_source(
        "obglob",
        &db,
        "slot_obglob",
        "pub_obglob",
        vec!["public.stub".into()],
        AllowList::new(&["outbox_%".to_string()]),
    )
    .await;
    let (mut rx, handle) = start_source(src).await?;

    client
        .execute(
            "SELECT pg_logical_emit_message(true, 'outbox_orders', '{\"event_type\":\"OrderCreated\"}')",
            &[],
        )
        .await?;
    client
        .execute(
            "SELECT pg_logical_emit_message(true, 'outbox_payments', '{\"event_type\":\"PaymentReceived\"}')",
            &[],
        )
        .await?;
    client
        .execute(
            "SELECT pg_logical_emit_message(true, 'audit', '{\"action\":\"login\"}')",
            &[],
        )
        .await?;

    let events = collect_until(&mut rx, Duration::from_secs(15), |e| {
        e.iter().filter(|x| x.source.schema.is_some()).count() >= 3
    })
    .await;

    let outbox_orders =
        events.iter().find(|e| e.source.table == "outbox_orders");
    let outbox_payments =
        events.iter().find(|e| e.source.table == "outbox_payments");
    let audit = events.iter().find(|e| e.source.table == "audit");

    assert_eq!(
        outbox_orders.unwrap().source.schema.as_deref(),
        Some("__outbox"),
    );
    assert_eq!(
        outbox_payments.unwrap().source.schema.as_deref(),
        Some("__outbox"),
    );
    assert_eq!(
        audit.unwrap().source.schema.as_deref(),
        Some("__wal_message"),
    );
    info!(
        "✓ glob prefix outbox_%  matches outbox_orders and outbox_payments, not audit"
    );

    handle.stop();
    handle.join().await.ok();
    cleanup_repl(&client, "pub_obglob", "slot_obglob").await;
    pg_drop_db(&db).await;
    Ok(())
}

/// Test full outbox pipeline: source capture → OutboxProcessor → transformed event.
/// This wires the processor in-process to verify the complete data flow.
#[tokio::test]
#[ignore = "requires docker"]
async fn postgres_cdc_outbox_full_pipeline() -> Result<()> {
    use deltaforge_config::{
        OUTBOX_SCHEMA_SENTINEL, OutboxColumns, OutboxProcessorCfg,
    };
    use deltaforge_core::Processor;
    use processors::OutboxProcessor;
    use std::collections::HashMap;

    let (db, client) = pg_setup("outbox_pipe").await?;

    client
        .execute(
            "CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(64))",
            &[],
        )
        .await?;
    client
        .execute("ALTER TABLE orders REPLICA IDENTITY FULL", &[])
        .await?;
    client
        .execute(&format!("GRANT SELECT ON orders TO {PG_CDC_USER}"), &[])
        .await?;
    create_pub_slot(&client, "pub_obpipe", "slot_obpipe", &["orders"]).await?;

    let src = make_source(
        "obpipe",
        &db,
        "slot_obpipe",
        "pub_obpipe",
        vec!["public.orders".into()],
        AllowList::new(&["outbox".to_string()]),
    )
    .await;
    let (mut rx, handle) = start_source(src).await?;

    // Emit outbox message + normal insert
    client
        .execute(
            "SELECT pg_logical_emit_message(true, 'outbox', '{\"aggregate_type\":\"Order\",\"aggregate_id\":\"42\",\"event_type\":\"OrderCreated\",\"payload\":{\"order_id\":42,\"total\":99.99}}')",
            &[],
        )
        .await?;
    client
        .execute("INSERT INTO orders VALUES (1, 'sku-1')", &[])
        .await?;

    let raw_events = collect_until(&mut rx, Duration::from_secs(15), |e| {
        let has_outbox = e.iter().any(|x| {
            x.source.schema.as_deref() == Some(OUTBOX_SCHEMA_SENTINEL)
        });
        let has_table = e.iter().any(|x| x.source.table == "orders");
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
    assert_eq!(
        test_common::row_view(outbox_ev.after.as_ref().unwrap())["order_id"],
        42
    );
    assert_eq!(
        test_common::row_view(outbox_ev.after.as_ref().unwrap())["total"],
        99.99
    );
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
    // Key defaults to aggregate_id when no key template configured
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
        .find(|e| {
            e.source.table == "orders"
                && e.source.schema.as_deref() == Some("public")
        })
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
        .find(|e| {
            e.source.table == "orders"
                && e.source.schema.as_deref() == Some("public")
        })
        .expect("table event should pass through in raw mode");
    assert!(
        raw_table_ev.routing.as_ref().is_none_or(|r| !r.raw_payload),
        "raw_payload flag should NOT be set on table event"
    );
    info!("✓ raw_payload flag set on outbox, not on table event");

    handle.stop();
    handle.join().await.ok();
    cleanup_repl(&client, "pub_obpipe", "slot_obpipe").await;
    pg_drop_db(&db).await;
    Ok(())
}

/// Run a source once on `slot`/`pub_name`, collect `want` events, and return the
/// provisional pgrow ids + per-event change ordinals.
async fn pg_run_once(
    db: &str,
    slot: &str,
    pub_name: &str,
    system_identifier: u64,
    want: usize,
) -> Result<(Vec<String>, Vec<u32>)> {
    let src = make_source(
        "replay",
        db,
        slot,
        pub_name,
        vec!["public.t1".into(), "public.t2".into()], // 'ignored' excluded
        AllowList::default(),
    )
    .await;
    let (mut rx, handle) = start_source(src).await?;
    let events =
        collect_until(&mut rx, Duration::from_secs(20), |e| e.len() >= want)
            .await;
    handle.cancel.cancel();

    let ids = events
        .iter()
        .map(|e| {
            pg_row_event_id(&e.source, system_identifier)
                .map(|id| id.to_string())
                .map_err(|err| anyhow::anyhow!(err))
        })
        .collect::<Result<Vec<_>>>()?;
    let ordinals = events
        .iter()
        .map(|e| e.source.position.change_ordinal.unwrap_or(u32::MAX))
        .collect();
    Ok((ids, ordinals))
}

/// Provisional pgrow ids must be replay-stable across an independent re-decode
/// of the same WAL, must not collide across relations, and a filtered relation's
/// change must still consume an ordinal so later events are not renumbered.
#[tokio::test]
#[ignore = "requires docker"]
async fn stable_event_ids_are_replay_stable() -> Result<()> {
    let (db, client) = pg_setup("stable_ids").await?;
    client
        .batch_execute(
            "CREATE TABLE t1 (id INT PRIMARY KEY, v TEXT);
             CREATE TABLE t2 (id INT PRIMARY KEY, v TEXT);
             CREATE TABLE ignored (id INT PRIMARY KEY);
             ALTER TABLE t1 REPLICA IDENTITY FULL;
             ALTER TABLE t2 REPLICA IDENTITY FULL;",
        )
        .await?;
    client
        .batch_execute(&format!(
            "GRANT SELECT ON t1, t2, ignored TO {PG_CDC_USER};"
        ))
        .await?;

    // Cluster lineage (constant per cluster) — same for both replay runs.
    let sysid: u64 = client
        .query_one(
            "SELECT system_identifier::text FROM pg_control_system()",
            &[],
        )
        .await?
        .get::<_, String>(0)
        .parse()?;

    // Two independent slots created BEFORE the writes → each re-decodes the same
    // WAL once (clean replay without slot-advancement concerns).
    create_pub_slot(&client, "pub_a", "slot_a", &["t1", "t2", "ignored"])
        .await?;
    create_pub_slot(&client, "pub_b", "slot_b", &["t1", "t2", "ignored"])
        .await?;

    // One transaction, mixed ops across two relations, with a filtered relation
    // interleaved (ordinal 1) between kept changes.
    client
        .batch_execute(
            "BEGIN;
             INSERT INTO t1 VALUES (1,'a');       -- ordinal 0 (kept)
             INSERT INTO ignored VALUES (1);      -- ordinal 1 (filtered)
             UPDATE t1 SET v='b' WHERE id=1;      -- ordinal 2 (kept)
             INSERT INTO t2 VALUES (10,'x');      -- ordinal 3 (kept)
             DELETE FROM t1 WHERE id=1;           -- ordinal 4 (kept)
             COMMIT;",
        )
        .await?;

    let (ids_a, ordinals_a) =
        pg_run_once(&db, "slot_a", "pub_a", sysid, 4).await?;
    let (ids_b, _) = pg_run_once(&db, "slot_b", "pub_b", sysid, 4).await?;

    assert_eq!(ids_a.len(), 4, "t1 ins/upd/del + t2 ins, got {ids_a:?}");
    assert_eq!(ids_a, ids_b, "ids must be identical across replay");

    let unique: std::collections::HashSet<_> = ids_a.iter().collect();
    assert_eq!(unique.len(), 4, "no collision across relations: {ids_a:?}");
    for id in &ids_a {
        assert!(id.starts_with("dfid:v1:pgrow:"), "pgrow form: {id}");
    }

    // The filtered `ignored` insert consumed ordinal 1, so the kept events keep
    // ordinals 0,2,3,4 — filtering did not renumber later events.
    assert_eq!(
        ordinals_a,
        vec![0, 2, 3, 4],
        "filtered change must not renumber"
    );

    cleanup_repl(&client, "pub_a", "slot_a").await;
    cleanup_repl(&client, "pub_b", "slot_b").await;
    pg_drop_db(&db).await;
    Ok(())
}

// ============================================================================
// Stable snapshot identity (dfid:v1) — native binary extraction end-to-end
// ============================================================================

use deltaforge_config::SnapshotMode;
use deltaforge_core::{EventClass, EventId};
use storage::ArcStorageBackend;

#[allow(clippy::too_many_arguments)]
async fn make_snap_source(
    id: &str,
    db: &str,
    slot: &str,
    publication: &str,
    tables: Vec<String>,
    snapshot_cfg: deltaforge_config::SnapshotCfg,
    backend: ArcStorageBackend,
    table_options: std::collections::BTreeMap<
        String,
        deltaforge_config::TableOptions,
    >,
) -> PostgresSource {
    PostgresSource {
        max_message_size: None,
        activation_capture_concurrency: 0,
        max_stream_relations: deltaforge_config::DEFAULT_MAX_STREAM_RELATIONS,
        idle_checkpoint_secs: deltaforge_config::DEFAULT_IDLE_CHECKPOINT_SECS,
        id: id.into(),
        dsn: pg_cdc_dsn(db).await.into(),
        slot: slot.into(),
        publication: publication.into(),
        tables,
        tenant: "acme".into(),
        pipeline: "test".into(),
        registry: make_registry().await,
        registry_scope: sources::registry_scope::SharedRegistryScope::default(),
        outbox_prefixes: AllowList::default(),
        snapshot_cfg,
        backend,
        on_schema_drift: deltaforge_config::OnSchemaDrift::Adapt,
        table_options,
        rotation: None,
        snapshot_cohort: Default::default(),
        type_mapping: deltaforge_core::TypeMapping::V2,
    }
}

fn snap_reads(events: &[Event]) -> Vec<&Event> {
    events.iter().filter(|e| matches!(e.op, Op::Read)).collect()
}

fn snap_ids(events: &[Event]) -> Vec<EventId> {
    snap_reads(events)
        .iter()
        .filter_map(|e| e.event_id)
        .collect()
}

/// A UUID primary key (scanned via ctid) yields stable `snap` ids from the raw
/// 16 UUID bytes, each stamped with the allocated generation.
#[tokio::test]
#[ignore = "requires docker"]
async fn pg_uuid_pk_snapshot_ids_are_stable() -> Result<()> {
    let (db, client) = pg_setup("pg_snap_uuid").await?;
    client
        .batch_execute(
            "CREATE TABLE items (id uuid PRIMARY KEY, name text); \
             INSERT INTO items VALUES \
               ('11111111-1111-1111-1111-111111111111','a'), \
               ('22222222-2222-2222-2222-222222222222','b'), \
               ('33333333-3333-3333-3333-333333333333','c');",
        )
        .await?;
    client
        .execute(&format!("GRANT SELECT ON items TO {PG_CDC_USER}"), &[])
        .await?;
    create_publication_only(
        &client,
        "pub_snap_uuid",
        "slot_snap_uuid",
        &["items"],
    )
    .await?;

    let src = make_snap_source(
        "pg-snap-uuid",
        &db,
        "slot_snap_uuid",
        "pub_snap_uuid",
        vec!["public.items".into()],
        deltaforge_config::SnapshotCfg {
            mode: SnapshotMode::Initial,
            ..Default::default()
        },
        make_storage_backend().await,
        Default::default(),
    )
    .await;

    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let (tx, mut rx) = test_common::acked_channel(&src, &ckpt, &src.id, 128);
    let handle = src.run(tx, ckpt).await;
    let events = collect_until(&mut rx, Duration::from_secs(30), |e| {
        e.iter().filter(|x| matches!(x.op, Op::Read)).count() >= 3
    })
    .await;

    let reads = snap_reads(&events);
    assert_eq!(reads.len(), 3);
    for e in &reads {
        assert_eq!(e.source.position.snapshot_generation, Some(1));
        let id = e.event_id.expect("snapshot row carries a provisional id");
        assert_eq!(id.class(), EventClass::Snap);
    }
    let ids = snap_ids(&events);
    let unique: std::collections::HashSet<_> = ids.iter().collect();
    assert_eq!(unique.len(), 3, "UUID identities must be unique");

    handle.stop();
    handle.join().await.ok();
    pg_drop_db(&db).await;
    Ok(())
}

/// An explicit re-snapshot allocates a new generation → different ids.
#[tokio::test]
#[ignore = "requires docker"]
async fn pg_resnapshot_allocates_new_generation() -> Result<()> {
    let (db, client) = pg_setup("pg_snap_resnap").await?;
    client
        .batch_execute(
            "CREATE TABLE orders (id int PRIMARY KEY, sku text); \
             INSERT INTO orders VALUES (1,'a'),(2,'b'),(3,'c');",
        )
        .await?;
    client
        .execute(&format!("GRANT SELECT ON orders TO {PG_CDC_USER}"), &[])
        .await?;
    create_publication_only(
        &client,
        "pub_snap_resnap",
        "slot_snap_resnap",
        &["orders"],
    )
    .await?;

    let backend = make_storage_backend().await;
    let run = |mode| {
        let backend = backend.clone();
        let db = db.clone();
        async move {
            let src = make_snap_source(
                "pg-snap-resnap",
                &db,
                "slot_snap_resnap",
                "pub_snap_resnap",
                vec!["public.orders".into()],
                deltaforge_config::SnapshotCfg {
                    mode,
                    ..Default::default()
                },
                backend,
                Default::default(),
            )
            .await;
            let ckpt: Arc<dyn CheckpointStore> =
                Arc::new(MemCheckpointStore::new().unwrap());
            let (tx, mut rx) =
                test_common::acked_channel(&src, &ckpt, &src.id, 128);
            let handle = src.run(tx, ckpt).await;
            let events = collect_until(&mut rx, Duration::from_secs(30), |e| {
                e.iter().filter(|x| matches!(x.op, Op::Read)).count() >= 3
            })
            .await;
            handle.stop();
            handle.join().await.ok();
            events
        }
    };

    let first = run(SnapshotMode::Initial).await;
    // Each run uses a fresh checkpoint store (so slot ownership does not carry
    // over); drop the inactive slot the first run created so the re-snapshot
    // establishes its own owned slot. The generation still bumps to 2 because it
    // is durable in the shared backend and the second run uses `Always`.
    drop_repl_slot(&client, "slot_snap_resnap").await;
    let second = run(SnapshotMode::Always).await;

    let first_reads = snap_reads(&first);
    let second_reads = snap_reads(&second);
    assert!(!first_reads.is_empty(), "initial snapshot emitted no rows");
    assert!(!second_reads.is_empty(), "resnapshot emitted no rows");
    assert_eq!(first_reads[0].source.position.snapshot_generation, Some(1));
    assert_eq!(
        second_reads[0].source.position.snapshot_generation,
        Some(2),
        "resnapshot must bump the generation"
    );

    let a: std::collections::HashSet<_> =
        snap_ids(&first).into_iter().collect();
    let b: std::collections::HashSet<_> =
        snap_ids(&second).into_iter().collect();
    assert!(a.is_disjoint(&b), "a new generation changes every id");

    pg_drop_db(&db).await;
    Ok(())
}

/// A keyless table is rejected before any snapshot row is emitted.
#[tokio::test]
#[ignore = "requires docker"]
async fn pg_keyless_table_rejected_before_rows() -> Result<()> {
    let (db, client) = pg_setup("pg_snap_keyless").await?;
    client
        .batch_execute(
            "CREATE TABLE logs (msg text, lvl text); \
             INSERT INTO logs VALUES ('boot','info');",
        )
        .await?;
    client
        .execute(&format!("GRANT SELECT ON logs TO {PG_CDC_USER}"), &[])
        .await?;
    create_publication_only(
        &client,
        "pub_snap_keyless",
        "slot_snap_keyless",
        &["logs"],
    )
    .await?;

    let src = make_snap_source(
        "pg-snap-keyless",
        &db,
        "slot_snap_keyless",
        "pub_snap_keyless",
        vec!["public.logs".into()],
        deltaforge_config::SnapshotCfg {
            mode: SnapshotMode::Initial,
            ..Default::default()
        },
        make_storage_backend().await,
        Default::default(),
    )
    .await;

    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let (tx, mut rx) = test_common::acked_channel(&src, &ckpt, &src.id, 128);
    let handle = src.run(tx, ckpt).await;
    let events =
        collect_until(&mut rx, Duration::from_secs(8), |_| false).await;
    assert_eq!(
        snap_reads(&events).len(),
        0,
        "keyless table must emit no snapshot rows"
    );

    handle.stop();
    handle.join().await.ok();
    pg_drop_db(&db).await;
    Ok(())
}

/// Restart after an interrupted snapshot re-anchors the owned inactive slot
/// and replaces the generation: the next generation of the same chain
/// re-scans every row (a generation is never resumed in another read view),
/// and its rows carry ids of that generation - deterministic from the
/// primary key plus the generation, so every row's id is the same function
/// of the new generation.
#[tokio::test]
#[ignore = "requires docker"]
async fn pg_interrupted_snapshot_is_replaced_by_the_next_generation()
-> Result<()> {
    let (db, client) = pg_setup("pg_snap_resume").await?;
    client
        .batch_execute(
            "CREATE TABLE orders (id int PRIMARY KEY, sku text); \
             INSERT INTO orders SELECT g, 'sku-'||g FROM generate_series(1,40) g;",
        )
        .await?;
    client
        .execute(&format!("GRANT SELECT ON orders TO {PG_CDC_USER}"), &[])
        .await?;
    create_publication_only(
        &client,
        "pub_snap_resume",
        "slot_snap_resume",
        &["orders"],
    )
    .await?;

    // Shared backend (generation) AND checkpoint store (slot ownership + progress)
    // so the second run re-anchors the slot the first run created and owns, rather
    // than failing closed on an unowned slot.
    let backend = make_storage_backend().await;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let cfg = || deltaforge_config::SnapshotCfg {
        mode: SnapshotMode::Initial,
        // A point-in-time generation lives and dies with its read view.
        strategy: deltaforge_config::SnapshotStrategy::PointInTime,
        chunk_size: 5,
        ..Default::default()
    };

    // Run 1: interrupt after only a few rows (snapshot left incomplete).
    let src1 = make_snap_source(
        "pg-snap-resume",
        &db,
        "slot_snap_resume",
        "pub_snap_resume",
        vec!["public.orders".into()],
        cfg(),
        backend.clone(),
        Default::default(),
    )
    .await;
    let (tx1, mut rx1) =
        test_common::acked_channel(&src1, &ckpt, &src1.id, 128);
    let h1 = src1.run(tx1, ckpt.clone()).await;
    let partial = collect_until(&mut rx1, Duration::from_secs(30), |e| {
        e.iter().filter(|x| matches!(x.op, Op::Read)).count() >= 3
    })
    .await;
    h1.stop();
    h1.join().await.ok();
    let before: std::collections::HashMap<_, _> = snap_reads(&partial)
        .iter()
        .filter_map(|e| {
            let id = test_common::row_view(e.after.as_ref()?)["id"].as_i64()?;
            Some((id, e.event_id?))
        })
        .collect();
    assert!(!before.is_empty(), "run 1 emitted no snapshot rows");

    // Run 2: resume to completion on the same backend + checkpoint store.
    let src2 = make_snap_source(
        "pg-snap-resume",
        &db,
        "slot_snap_resume",
        "pub_snap_resume",
        vec!["public.orders".into()],
        cfg(),
        backend.clone(),
        Default::default(),
    )
    .await;
    let (tx2, mut rx2) =
        test_common::acked_channel(&src2, &ckpt, &src2.id, 256);
    let h2 = src2.run(tx2, ckpt.clone()).await;
    let full = collect_until(&mut rx2, Duration::from_secs(45), |e| {
        e.iter().filter(|x| matches!(x.op, Op::Read)).count() >= 40
    })
    .await;
    h2.stop();
    h2.join().await.ok();

    // The interrupted generation was 1; the replacing one is 2 and copies
    // every row again.
    for e in snap_reads(&partial) {
        assert_eq!(e.source.position.snapshot_generation, Some(1));
    }
    let replaced = snap_reads(&full);
    assert_eq!(replaced.len(), 40, "every row again");
    for e in &replaced {
        assert_eq!(e.source.position.snapshot_generation, Some(2));
    }
    // A row's id is bound to its generation: the replacing generation's
    // ids are all new.
    for e in &replaced {
        if let (Some(id), Some(new_id)) = (
            e.after
                .as_ref()
                .map(test_common::row_view)
                .and_then(|v| v.get("id").cloned())
                .and_then(|v| v.as_i64()),
            e.event_id,
        ) && let Some(old_id) = before.get(&id)
        {
            assert_ne!(*old_id, new_id, "row {id}: a new generation's id");
        }
    }

    pg_drop_db(&db).await;
    Ok(())
}

/// Temporal identities come from the binary wire form, so DateStyle / TimeZone
/// session settings do not change the ids.
#[tokio::test]
#[ignore = "requires docker"]
async fn pg_temporal_ids_are_datestyle_timezone_invariant() -> Result<()> {
    let (db, client) = pg_setup("pg_snap_temporal").await?;
    client
        .batch_execute(
            "CREATE TABLE ev (ts timestamptz PRIMARY KEY, v text); \
             INSERT INTO ev VALUES \
               ('2021-03-04 05:06:07.123456+00','a'), \
               ('2022-07-08 09:10:11.222222+00','b');",
        )
        .await?;
    client
        .execute(&format!("GRANT SELECT ON ev TO {PG_CDC_USER}"), &[])
        .await?;
    create_publication_only(
        &client,
        "pub_snap_temporal",
        "slot_snap_temporal",
        &["ev"],
    )
    .await?;

    // Both runs use Initial with a fresh checkpoint store and state store, so
    // each re-scans as generation 1 and establishes its own owned slot. The slot is dropped between runs so the second
    // run creates a fresh owned slot instead of failing closed on an unowned one.
    // The only variable across the two runs is the session DateStyle/TimeZone.
    let run = || {
        let db = db.clone();
        async move {
            // A fresh state store per run: each run is generation 1 of
            // its own chain, so the ids are comparable.
            let backend = make_storage_backend().await;
            let src = make_snap_source(
                "pg-snap-temporal",
                &db,
                "slot_snap_temporal",
                "pub_snap_temporal",
                vec!["public.ev".into()],
                deltaforge_config::SnapshotCfg {
                    mode: SnapshotMode::Initial,
                    ..Default::default()
                },
                backend,
                Default::default(),
            )
            .await;
            let ckpt: Arc<dyn CheckpointStore> =
                Arc::new(MemCheckpointStore::new().unwrap());
            let (tx, mut rx) =
                test_common::acked_channel(&src, &ckpt, &src.id, 128);
            let handle = src.run(tx, ckpt).await;
            let events = collect_until(&mut rx, Duration::from_secs(30), |e| {
                e.iter().filter(|x| matches!(x.op, Op::Read)).count() >= 2
            })
            .await;
            handle.stop();
            handle.join().await.ok();
            snap_ids(&events)
                .into_iter()
                .collect::<std::collections::HashSet<_>>()
        }
    };

    client
        .batch_execute(&format!(
            "ALTER DATABASE {db} SET timezone='UTC'; \
             ALTER DATABASE {db} SET datestyle='ISO, MDY';"
        ))
        .await?;
    let ids_utc = run().await;

    drop_repl_slot(&client, "slot_snap_temporal").await;
    client
        .batch_execute(&format!(
            "ALTER DATABASE {db} SET timezone='America/New_York'; \
             ALTER DATABASE {db} SET datestyle='German, DMY';"
        ))
        .await?;
    let ids_other = run().await;

    assert_eq!(ids_utc.len(), 2, "expected 2 temporal ids");
    // Same generation + timezone/datestyle-independent binary ⇒ identical ids.
    assert_eq!(
        ids_utc, ids_other,
        "temporal ids must not depend on DateStyle/TimeZone"
    );

    pg_drop_db(&db).await;
    Ok(())
}

/// The intra-table parallel PK path and the sequential PK path produce
/// identical ids for the same rows (they share one extraction function).
#[tokio::test]
#[ignore = "requires docker"]
async fn pg_parallel_and_sequential_pk_produce_identical_ids() -> Result<()> {
    let (db, client) = pg_setup("pg_snap_parallel").await?;
    client
        .batch_execute(
            "CREATE TABLE orders (id int PRIMARY KEY, sku text); \
             INSERT INTO orders SELECT g, 'sku-'||g FROM generate_series(1,50) g;",
        )
        .await?;
    client
        .execute(&format!("GRANT SELECT ON orders TO {PG_CDC_USER}"), &[])
        .await?;
    create_publication_only(
        &client,
        "pub_snap_parallel",
        "slot_snap_parallel",
        &["orders"],
    )
    .await?;

    let run = |mode, parallel| {
        let db = db.clone();
        async move {
            // A fresh state store per run: each run is generation 1 of
            // its own chain, so the ids are comparable.
            let backend = make_storage_backend().await;
            let src = make_snap_source(
                "pg-snap-parallel",
                &db,
                "slot_snap_parallel",
                "pub_snap_parallel",
                vec!["public.orders".into()],
                deltaforge_config::SnapshotCfg {
                    mode,
                    chunk_size: 5,
                    intra_table_parallel: parallel,
                    ..Default::default()
                },
                backend,
                Default::default(),
            )
            .await;
            let ckpt: Arc<dyn CheckpointStore> =
                Arc::new(MemCheckpointStore::new().unwrap());
            let (tx, mut rx) =
                test_common::acked_channel(&src, &ckpt, &src.id, 256);
            let handle = src.run(tx, ckpt).await;
            let events = collect_until(&mut rx, Duration::from_secs(45), |e| {
                e.iter().filter(|x| matches!(x.op, Op::Read)).count() >= 50
            })
            .await;
            handle.stop();
            handle.join().await.ok();
            // Map id → provisional event id.
            snap_reads(&events)
                .iter()
                .filter_map(|e| {
                    let k = test_common::row_view(e.after.as_ref()?)["id"]
                        .as_i64()?;
                    Some((k, e.event_id?))
                })
                .collect::<std::collections::HashMap<_, _>>()
        }
    };

    // Fresh checkpoint and state stores each run (so each re-scans the whole
    // table as generation 1 and establishes its own owned slot). The slot is dropped between runs so the second run creates a
    // fresh owned slot instead of failing closed on an unowned one. The only
    // difference between the runs is the scan path.
    let sequential = run(SnapshotMode::Initial, false).await;
    drop_repl_slot(&client, "slot_snap_parallel").await;
    let parallel = run(SnapshotMode::Initial, true).await;

    assert_eq!(sequential.len(), 50);
    assert_eq!(parallel.len(), 50);
    assert_eq!(
        sequential, parallel,
        "parallel and sequential PK scans must yield identical ids"
    );

    pg_drop_db(&db).await;
    Ok(())
}

/// Enum and domain identity columns extract end-to-end (enum via label+type,
/// domain resolved to its base type).
#[tokio::test]
#[ignore = "requires docker"]
async fn pg_enum_and_domain_identities_work() -> Result<()> {
    let (db, client) = pg_setup("pg_snap_enumdom").await?;
    client
        .batch_execute(
            "CREATE TYPE mood AS ENUM('happy','sad','ok'); \
             CREATE TABLE em (m mood PRIMARY KEY, v text); \
             INSERT INTO em VALUES ('happy','a'),('sad','b'),('ok','c'); \
             CREATE DOMAIN uid AS uuid; \
             CREATE TABLE dm (id uid PRIMARY KEY, v text); \
             INSERT INTO dm VALUES \
               ('11111111-1111-1111-1111-111111111111','x'), \
               ('22222222-2222-2222-2222-222222222222','y');",
        )
        .await?;
    client
        .execute(&format!("GRANT SELECT ON em, dm TO {PG_CDC_USER}"), &[])
        .await?;
    create_publication_only(
        &client,
        "pub_snap_enumdom",
        "slot_snap_enumdom",
        &["em", "dm"],
    )
    .await?;

    let src = make_snap_source(
        "pg-snap-enumdom",
        &db,
        "slot_snap_enumdom",
        "pub_snap_enumdom",
        vec!["public.em".into(), "public.dm".into()],
        deltaforge_config::SnapshotCfg {
            mode: SnapshotMode::Initial,
            ..Default::default()
        },
        make_storage_backend().await,
        Default::default(),
    )
    .await;

    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let (tx, mut rx) = test_common::acked_channel(&src, &ckpt, &src.id, 128);
    let handle = src.run(tx, ckpt).await;
    let events = collect_until(&mut rx, Duration::from_secs(30), |e| {
        e.iter().filter(|x| matches!(x.op, Op::Read)).count() >= 5
    })
    .await;
    handle.stop();
    handle.join().await.ok();

    let reads = snap_reads(&events);
    assert_eq!(reads.len(), 5, "3 enum rows + 2 domain rows");
    for e in &reads {
        let id = e
            .event_id
            .expect("enum/domain row carries a provisional id");
        assert_eq!(id.class(), EventClass::Snap);
    }
    let ids = snap_ids(&events);
    let unique: std::collections::HashSet<_> = ids.iter().collect();
    assert_eq!(unique.len(), 5, "enum + domain ids must be unique");

    pg_drop_db(&db).await;
    Ok(())
}

// ============================================================================
// Final stable-ID acceptance: logical-message identity across replay
// ============================================================================

/// Replay from an independent slot and return the first logical-message event's
/// stable id.
async fn pg_replay_message_id(
    db: &str,
    slot: &str,
    pub_name: &str,
) -> Result<String> {
    let src = make_source(
        "replay-msg",
        db,
        slot,
        pub_name,
        vec!["public.t".into()],
        AllowList::default(),
    )
    .await;
    let (mut rx, handle) = start_source(src).await?;
    let events = collect_until(&mut rx, Duration::from_secs(20), |e| {
        e.iter()
            .any(|x| x.source.schema.as_deref() == Some("__wal_message"))
    })
    .await;
    handle.cancel.cancel();
    let msg = events
        .iter()
        .find(|e| e.source.schema.as_deref() == Some("__wal_message"))
        .ok_or_else(|| anyhow::anyhow!("no logical-message event observed"))?;
    msg.event_id
        .map(|id| id.to_string())
        .ok_or_else(|| anyhow::anyhow!("message event missing event_id"))
}

/// A logical message's stable id must be identical when the same WAL is
/// re-decoded from an independent slot.
#[tokio::test]
#[ignore = "requires docker"]
async fn logical_message_ids_are_replay_stable() -> Result<()> {
    let (db, client) = pg_setup("msg_stable").await?;
    client
        .batch_execute("CREATE TABLE t (id INT PRIMARY KEY);")
        .await?;

    // Two independent slots created BEFORE the message → each re-decodes it once.
    create_pub_slot(&client, "pub_a", "slot_a", &["t"]).await?;
    create_pub_slot(&client, "pub_b", "slot_b", &["t"]).await?;

    // A transactional logical message (prefix 'audit' → __wal_message).
    client
        .batch_execute(
            "SELECT pg_logical_emit_message(true, 'audit', '{\"k\":1}');",
        )
        .await?;

    let a = pg_replay_message_id(&db, "slot_a", "pub_a").await?;
    let b = pg_replay_message_id(&db, "slot_b", "pub_b").await?;
    assert_eq!(a, b, "message id must be identical across reconnect/replay");
    assert!(a.starts_with("dfid:v1:msg:"), "msg-class id expected: {a}");

    cleanup_repl(&client, "pub_a", "slot_a").await;
    cleanup_repl(&client, "pub_b", "slot_b").await;
    pg_drop_db(&db).await;
    Ok(())
}

/// The Relation-proven event schema (`pg_event_v2`) and its Relation
/// bindings (design `docs/design/postgres-catalog-capture.md`).
mod event_schema_identity {
    /// The tests of this module read and set process-wide probe state
    /// (catalog probe counters, activation windows on or off, stream hooks):
    /// they run one at a time.
    static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    use super::*;
    use deltaforge_config::OnSchemaDrift;
    use schema_registry::SourceSchema;
    use serde_json::Value;
    use storage::adapters::SchemaKey;
    use storage::adapters::test_util::FaultBackend;

    const BINDING_NS: &str = "schemas.v1.pg.relation_binding";

    struct Es {
        id: String,
        db: String,
        client: tokio_postgres::Client,
        registry: Arc<storage::DurableSchemaRegistry>,
        backend: storage::ArcStorageBackend,
        ckpt: Arc<dyn CheckpointStore>,
        /// The source's table patterns (`public.orders` unless a test asks).
        tables: Vec<String>,
        /// The source's `activation_capture_concurrency` (0 unless a test
        /// asks).
        capture_ahead: usize,
    }

    impl Es {
        /// A database with `orders` created by `ddl`, a FOR ALL TABLES
        /// publication and a slot.
        async fn new(id: &str, ddl: &[&str]) -> Result<Self> {
            Self::over(id, ddl, make_storage_backend().await).await
        }

        async fn over(
            id: &str,
            ddl: &[&str],
            backend: storage::ArcStorageBackend,
        ) -> Result<Self> {
            let (db, client) = pg_setup(id).await?;
            for s in ddl {
                client.batch_execute(s).await?;
            }
            client
                .batch_execute(&format!(
                    "GRANT SELECT ON ALL TABLES IN SCHEMA public TO {PG_CDC_USER}"
                ))
                .await?;
            create_pub_slot(
                &client,
                &format!("pub_{id}"),
                &format!("slot_{id}"),
                &[],
            )
            .await?;
            Ok(Self {
                id: id.into(),
                db,
                client,
                registry: storage::DurableSchemaRegistry::new(backend.clone())
                    .await?,
                backend,
                ckpt: Arc::new(MemCheckpointStore::new()?),
                tables: vec!["public.orders".into()],
                capture_ahead: 0,
            })
        }

        /// Capture `tables` instead of `public.orders`.
        fn with_tables(mut self, tables: &[&str]) -> Self {
            self.tables = tables.iter().map(|t| t.to_string()).collect();
            self
        }

        fn with_capture_ahead(mut self, windows: usize) -> Self {
            self.capture_ahead = windows;
            self
        }

        /// Drop the slot, the publication and the database (slots are a
        /// server-wide limited resource shared by every test).
        async fn done(self) {
            cleanup_repl(
                &self.client,
                &format!("pub_{}", self.id),
                &format!("slot_{}", self.id),
            )
            .await;
            pg_drop_db(&self.db).await;
        }

        async fn sql(&self, stmts: &[&str]) -> Result<()> {
            for s in stmts {
                self.client
                    .batch_execute(s)
                    .await
                    .map_err(|e| anyhow::anyhow!("{s}: {e:?}"))?;
            }
            Ok(())
        }

        /// Run the source under `policy`, execute `writes` once it streams,
        /// and collect until row `until` arrives or the source stops.
        async fn run(
            &self,
            policy: OnSchemaDrift,
            writes: &[&str],
            until: i32,
        ) -> (Vec<Event>, std::result::Result<(), anyhow::Error>) {
            self.run_on(
                self.registry.clone(),
                self.backend.clone(),
                self.ckpt.clone(),
                policy,
                writes,
                until,
            )
            .await
        }

        async fn run_on(
            &self,
            registry: Arc<storage::DurableSchemaRegistry>,
            backend: storage::ArcStorageBackend,
            ckpt: Arc<dyn CheckpointStore>,
            policy: OnSchemaDrift,
            writes: &[&str],
            until: i32,
        ) -> (Vec<Event>, std::result::Result<(), anyhow::Error>) {
            let mut src = configured_source_over(
                &self.id,
                &self.db,
                &format!("slot_{}", self.id),
                &format!("pub_{}", self.id),
                self.tables.clone(),
                policy,
                registry,
                backend,
            )
            .await;
            src.activation_capture_concurrency = self.capture_ahead;
            let (tx, mut rx) =
                test_common::acked_channel(&src, &ckpt, &src.id, 128);
            let h = src.run(tx, ckpt.clone()).await;
            sleep(Duration::from_secs(3)).await;
            self.sql(writes).await.unwrap();
            let events = collect_until(&mut rx, Duration::from_secs(12), |e| {
                e.iter().any(|x| has_id(x, until))
            })
            .await;
            let items = drain_items(&mut rx, Duration::from_millis(500)).await;
            let mut events = events;
            events.extend(items.into_iter().filter_map(|i| match i {
                SourceItem::Event(e) => Some(*e),
                _ => None,
            }));
            h.stop();
            let ended = h.join().await.map(|_| ());
            (events, ended)
        }

        async fn key(&self) -> Result<SchemaKey> {
            schema_key(&self.client, &self.id, "public", "orders").await
        }

        async fn bindings(&self) -> Result<Vec<Value>> {
            Ok(self
                .backend
                .log_list(BINDING_NS, &self.key().await?.backend_key())
                .await?
                .into_iter()
                .map(|(_, b)| serde_json::from_slice(&b).unwrap())
                .collect())
        }

        async fn versions(
            &self,
        ) -> Result<Vec<schema_registry::SchemaVersion>> {
            Ok(self
                .registry
                .history_page(&self.key().await?, None, 1000)
                .await?
                .versions)
        }

        async fn oid(&self) -> Result<u32> {
            Ok(self
                .client
                .query_one("SELECT 'public.orders'::regclass::oid", &[])
                .await?
                .get(0))
        }
    }

    fn row(events: &[Event], id: i32) -> &Event {
        events
            .iter()
            .find(|e| has_id(e, id))
            .unwrap_or_else(|| panic!("row {id} not delivered"))
    }

    fn halted(ended: &std::result::Result<(), anyhow::Error>) {
        let msg = format!("{:#}", ended.as_ref().expect_err("must halt"));
        assert!(msg.contains("on_schema_drift=halt"), "{msg}");
    }

    const ORDERS: &str =
        "CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(64))";

    /// S1, T6: the same content under two OIDs (dropped and recreated while
    /// stopped) has one public fingerprint and two bindings, and is not
    /// drift: Halt streams on.
    #[tokio::test]
    #[ignore = "requires docker"]
    async fn identical_content_under_two_oids_shares_a_fingerprint()
    -> Result<()> {
        let _serial = SERIAL.lock().await;
        let es = Es::new("esoids", &[ORDERS]).await?;
        let (ev, _) = es
            .run(
                OnSchemaDrift::Halt,
                &["INSERT INTO orders VALUES (1, 'a')"],
                1,
            )
            .await;
        let f1 = row(&ev, 1).schema_version.clone().unwrap();
        let oid1 = es.oid().await?;
        // A published table is recreated only through maintenance: the
        // source is stopped (run returned), a decision is recorded, the
        // registration is released, the change applied and re-registered.
        sources::postgres::postgres_publication::fixtures::decide_for(
            &es.backend,
            "acme",
            &es.id,
            &format!("pub_{}", es.id),
            "abandon",
        )
        .await?;
        sources::postgres::postgres_publication::fixtures::release_all(
            &es.client,
        )
        .await?;
        es.sql(&["DROP TABLE orders", ORDERS]).await?;
        es.sql(&[&format!("GRANT SELECT ON orders TO {PG_CDC_USER}")])
            .await?;
        sources::postgres::postgres_publication::fixtures::recreate_registered(
            &es.client,
            &format!("pub_{}", es.id),
            &["orders"],
        )
        .await?;
        let (ev, ended) = es
            .run(
                OnSchemaDrift::Halt,
                &["INSERT INTO orders VALUES (2, 'b')"],
                2,
            )
            .await;
        assert!(ended.is_ok(), "no drift: {ended:?}");
        assert_eq!(row(&ev, 2).schema_version.clone().unwrap(), f1);
        let oid2 = es.oid().await?;
        assert_ne!(oid1, oid2);
        let b = es.bindings().await?;
        let oids: Vec<u64> =
            b.iter().map(|x| x["oid"].as_u64().unwrap()).collect();
        assert_eq!(oids, [oid1 as u64, oid2 as u64]);
        assert_eq!(b[0]["fingerprint"], b[1]["fingerprint"]);
        assert_ne!(b[0]["digest"], b[1]["digest"]);
        assert_eq!(es.versions().await?.len(), 1, "one content version");
        es.done().await;
        Ok(())
    }

    /// S2, retained WAL: rows of the old relation keep their own binding
    /// after the table is recreated with another shape; no live catalog is
    /// consulted for them.
    #[tokio::test]
    #[ignore = "requires docker"]
    async fn retained_rows_bind_to_their_own_relation() -> Result<()> {
        let _serial = SERIAL.lock().await;
        let es = Es::new("esretain", &[ORDERS]).await?;
        let (ev, _) = es
            .run(
                OnSchemaDrift::Adapt,
                &["INSERT INTO orders VALUES (1, 'a')"],
                1,
            )
            .await;
        let f_old = row(&ev, 1).schema_version.clone().unwrap();
        let oid_old = es.oid().await?;
        es.sql(&["INSERT INTO orders VALUES (2, 'b')"]).await?;
        // The publication contract refuses dropping (and so recreating) a
        // published table; the retained row keeps its own binding and a
        // shape change is an ALTER, which is drift.
        assert!(es.sql(&["DROP TABLE orders"]).await.is_err());
        es.sql(&[
            "ALTER TABLE orders ADD COLUMN note TEXT",
            "INSERT INTO orders VALUES (3, 'c', 'n')",
        ])
        .await?;
        let (ev, _) = es.run(OnSchemaDrift::Adapt, &[], 3).await;
        assert_eq!(row(&ev, 2).schema_version.clone().unwrap(), f_old);
        assert_eq!(row(&ev, 2).after.as_ref().unwrap().len(), 2);
        assert_ne!(row(&ev, 3).schema_version.clone().unwrap(), f_old);
        assert_eq!(
            test_common::row_view(row(&ev, 3).after.as_ref().unwrap())["note"],
            "n"
        );
        let b = es.bindings().await?;
        assert_eq!(b.len(), 2);
        assert_eq!(b[0]["oid"].as_u64().unwrap(), oid_old as u64);
        assert_eq!(b[1]["oid"].as_u64().unwrap(), oid_old as u64);
        assert_ne!(b[0]["digest"], b[1]["digest"]);
        es.done().await;
        Ok(())
    }

    /// T6: an in-stream typmod change is drift. Halt stops before the next
    /// row; Adapt stamps it with the new typmod.
    #[tokio::test]
    #[ignore = "requires docker"]
    async fn a_typmod_change_in_stream_is_drift() -> Result<()> {
        let _serial = SERIAL.lock().await;
        let fault = Arc::new(FaultBackend::wrap(make_storage_backend().await));
        let backend: storage::ArcStorageBackend = fault.clone();
        let es = Es::over("estypmod", &[ORDERS], backend).await?;
        let (ev, ended) = es
            .run(
                OnSchemaDrift::Halt,
                &[
                    "INSERT INTO orders VALUES (1, 'a')",
                    "ALTER TABLE orders ALTER COLUMN sku TYPE VARCHAR(128)",
                    "INSERT INTO orders VALUES (2, 'b')",
                ],
                2,
            )
            .await;
        halted(&ended);
        assert!(!ev.iter().any(|e| has_id(e, 2)));
        let f1 = row(&ev, 1).schema_version.clone().unwrap();

        // Adapt with the binding store failing: the changed row is never
        // emitted before its binding is durable.
        fault.fail_writes_to.lock().unwrap().push(BINDING_NS.into());
        let (ev, ended) = es.run(OnSchemaDrift::Adapt, &[], 2).await;
        assert!(ended.is_err(), "no binding, no row");
        assert!(!ev.iter().any(|e| has_id(e, 2)));
        assert_eq!(es.bindings().await?.len(), 1, "only the old binding");

        // Adapt with a working store: the row arrives with the new binding
        // already durable, stamped with the new typmod's version.
        fault.fail_writes_to.lock().unwrap().clear();
        let (ev, ended) = es.run(OnSchemaDrift::Adapt, &[], 2).await;
        assert!(ended.is_ok(), "{ended:?}");
        let f2 = row(&ev, 2).schema_version.clone().unwrap();
        assert_ne!(f1, f2);
        let b = es.bindings().await?;
        assert_eq!(b.len(), 2);
        assert_eq!(b[1]["fingerprint"], f2.as_str());
        let v = es
            .versions()
            .await?
            .into_iter()
            .find(|v| v.hash == f2)
            .unwrap();
        assert_eq!(v.schema_json["columns"][1]["typmod"], 132);
        es.done().await;
        Ok(())
    }

    /// T6: a key-flag change (replica identity DEFAULT to FULL) in-stream
    /// is drift.
    #[tokio::test]
    #[ignore = "requires docker"]
    async fn a_key_flag_change_in_stream_is_drift() -> Result<()> {
        let _serial = SERIAL.lock().await;
        let es = Es::new("eskey", &[ORDERS]).await?;
        let (ev, ended) = es
            .run(
                OnSchemaDrift::Halt,
                &[
                    "INSERT INTO orders VALUES (1, 'a')",
                    "ALTER TABLE orders REPLICA IDENTITY FULL",
                    "INSERT INTO orders VALUES (2, 'b')",
                ],
                2,
            )
            .await;
        assert!(ev.iter().any(|e| has_id(e, 1)));
        assert!(!ev.iter().any(|e| has_id(e, 2)));
        halted(&ended);
        es.done().await;
        Ok(())
    }

    /// T6: a replica identity change while stopped is drift on the first
    /// Relation of the next run.
    #[tokio::test]
    #[ignore = "requires docker"]
    async fn a_replica_identity_change_while_stopped_is_drift() -> Result<()> {
        let _serial = SERIAL.lock().await;
        let es = Es::new("esident", &[ORDERS]).await?;
        let _ = es
            .run(
                OnSchemaDrift::Halt,
                &["INSERT INTO orders VALUES (1, 'a')"],
                1,
            )
            .await;
        es.sql(&[
            "ALTER TABLE orders REPLICA IDENTITY FULL",
            "INSERT INTO orders VALUES (2, 'b')",
        ])
        .await?;
        let (ev, ended) = es.run(OnSchemaDrift::Halt, &[], 2).await;
        assert!(!ev.iter().any(|e| has_id(e, 2)));
        halted(&ended);
        es.done().await;
        Ok(())
    }

    /// S8: renaming a user-defined type changes no content and is not drift.
    #[tokio::test]
    #[ignore = "requires docker"]
    async fn a_user_type_rename_is_not_drift() -> Result<()> {
        let _serial = SERIAL.lock().await;
        let es = Es::new(
            "esenum",
            &[
                "CREATE TYPE mood AS ENUM ('ok', 'sad')",
                "CREATE TABLE orders (id INT PRIMARY KEY, m mood)",
            ],
        )
        .await?;
        let (ev, ended) = es
            .run(
                OnSchemaDrift::Halt,
                &[
                    "INSERT INTO orders VALUES (1, 'ok')",
                    "ALTER TYPE mood RENAME TO feeling",
                    "INSERT INTO orders VALUES (2, 'sad')",
                ],
                2,
            )
            .await;
        assert!(ended.is_ok(), "{ended:?}");
        assert_eq!(row(&ev, 1).schema_version, row(&ev, 2).schema_version);
        es.done().await;
        Ok(())
    }

    /// Activation windows off while it lives, on again when dropped (a
    /// failed assertion included).
    struct WindowsOff;

    impl WindowsOff {
        fn new() -> Self {
            sources::catalog_probe::set_activation_windows(false);
            Self
        }
    }

    impl Drop for WindowsOff {
        fn drop(&mut self) {
            sources::catalog_probe::set_activation_windows(true);
        }
    }

    /// P8: a crash between registering the version and appending its binding
    /// (the per-table path) converges on the next run: the same version, one
    /// binding, the row delivered.
    #[tokio::test]
    #[ignore = "requires docker"]
    async fn the_binding_state_machine_converges_after_a_crash() -> Result<()> {
        let _serial = SERIAL.lock().await;
        let _off = WindowsOff::new();
        let fault = Arc::new(FaultBackend::wrap(make_storage_backend().await));
        let backend: storage::ArcStorageBackend = fault.clone();
        let es = Es::over("escrash", &[ORDERS], backend).await?;
        fault.fail_writes_to.lock().unwrap().push(BINDING_NS.into());
        let (ev, ended) = es
            .run(
                OnSchemaDrift::Halt,
                &["INSERT INTO orders VALUES (1, 'a')"],
                1,
            )
            .await;
        assert!(ended.is_err(), "the failed binding append stops the source");
        assert!(
            !ev.iter().any(|e| has_id(e, 1)),
            "no row before its binding"
        );
        assert_eq!(es.versions().await?.len(), 1, "R happened");
        assert!(es.bindings().await?.is_empty(), "B did not");
        fault.fail_writes_to.lock().unwrap().clear();
        let (ev, ended) = es.run(OnSchemaDrift::Halt, &[], 1).await;
        assert!(ended.is_ok(), "{ended:?}");
        let f = row(&ev, 1).schema_version.clone().unwrap();
        assert_eq!(es.versions().await?.len(), 1, "R is idempotent");
        let b = es.bindings().await?;
        assert_eq!(b.len(), 1);
        assert_eq!(b[0]["fingerprint"], f.as_str());

        es.done().await;
        Ok(())
    }

    /// In an activation window the version and the binding commit together:
    /// a failed binding write leaves neither, nothing is delivered, and the
    /// next run converges on one version and one binding.
    #[tokio::test]
    #[ignore = "requires docker"]
    async fn a_failed_window_commit_writes_nothing_and_converges() -> Result<()>
    {
        let _serial = SERIAL.lock().await;
        let fault = Arc::new(FaultBackend::wrap(make_storage_backend().await));
        let backend: storage::ArcStorageBackend = fault.clone();
        let es = Es::over("eswincrash", &[ORDERS], backend).await?;
        fault.fail_writes_to.lock().unwrap().push(BINDING_NS.into());
        let (ev, ended) = es
            .run(
                OnSchemaDrift::Halt,
                &["INSERT INTO orders VALUES (1, 'a')"],
                1,
            )
            .await;
        assert!(ended.is_err(), "the failed window stops the source");
        assert!(!ev.iter().any(|e| has_id(e, 1)), "nothing delivered");
        assert!(
            es.versions().await?.is_empty(),
            "no version without its binding"
        );
        assert!(es.bindings().await?.is_empty());
        fault.fail_writes_to.lock().unwrap().clear();
        let (ev, ended) = es.run(OnSchemaDrift::Halt, &[], 1).await;
        assert!(ended.is_ok(), "{ended:?}");
        let f = row(&ev, 1).schema_version.clone().unwrap();
        assert_eq!(es.versions().await?.len(), 1);
        let b = es.bindings().await?;
        assert_eq!(b.len(), 1);
        assert_eq!(b[0]["fingerprint"], f.as_str());
        es.done().await;
        Ok(())
    }

    /// P8: a stored binding under the same digest with other bytes is
    /// corruption: the source fails closed and never overwrites it.
    #[tokio::test]
    #[ignore = "requires docker"]
    async fn a_conflicting_binding_fails_closed() -> Result<()> {
        let _serial = SERIAL.lock().await;
        let es = Es::new("esconflict", &[ORDERS]).await?;
        let _ = es
            .run(
                OnSchemaDrift::Halt,
                &["INSERT INTO orders VALUES (1, 'a')"],
                1,
            )
            .await;
        let mut forged = es.bindings().await?.remove(0);
        let digest = forged["digest"].as_str().unwrap().to_string();
        forged["schema_version"] = 99.into();
        let other = make_storage_backend().await;
        other
            .log_append_if_absent(
                BINDING_NS,
                &es.key().await?.backend_key(),
                &digest,
                &serde_json::to_vec(&forged)?,
            )
            .await?;
        let registry =
            storage::DurableSchemaRegistry::new(other.clone()).await?;
        let ckpt: Arc<dyn CheckpointStore> =
            Arc::new(MemCheckpointStore::new()?);
        let (ev, ended) = es
            .run_on(
                registry,
                other.clone(),
                ckpt,
                OnSchemaDrift::Halt,
                &["INSERT INTO orders VALUES (2, 'b')"],
                2,
            )
            .await;
        let msg = format!("{:#}", ended.expect_err("conflict fails closed"));
        assert!(msg.contains("conflicts"), "{msg}");
        assert!(!ev.iter().any(|e| has_id(e, 2)));
        es.done().await;
        Ok(())
    }

    /// S3, P12: a table with only legacy (catalog-capture) history upgrades
    /// once: no drift for an unchanged table, one `pg_event_v2` version
    /// registered next to the untouched legacy one, nothing new on restart.
    #[tokio::test]
    #[ignore = "requires docker"]
    async fn legacy_history_upgrades_once() -> Result<()> {
        let _serial = SERIAL.lock().await;
        let es = Es::new("eslegacy", &[ORDERS]).await?;
        let oid = es.oid().await?;
        let legacy = serde_json::json!({
            "columns": [
                {"name": "id", "data_type": "integer", "type_oid": 23,
                 "nullable": false, "ordinal_position": 1},
                {"name": "sku", "data_type": "character varying",
                 "type_oid": 1043, "nullable": true, "ordinal_position": 2},
            ],
            "primary_key": ["id"],
            "replica_identity": "default",
            "oid": oid,
            "schema_name": "public",
        });
        let legacy_fp = serde_json::from_value::<
            sources::postgres::postgres_table_schema::PostgresTableSchema,
        >(legacy.clone())?
        .fingerprint();
        let key = es.key().await?;
        es.registry
            .register_with_checkpoint(&key, &legacy_fp, &legacy, None)
            .await?;
        let (ev, ended) = es
            .run(
                OnSchemaDrift::Halt,
                &["INSERT INTO orders VALUES (1, 'a')"],
                1,
            )
            .await;
        assert!(ended.is_ok(), "no drift: {ended:?}");
        let f = row(&ev, 1).schema_version.clone().unwrap();
        assert_ne!(f, legacy_fp);
        let v = es.versions().await?;
        assert_eq!(v.len(), 2);
        assert_eq!(v[0].hash, legacy_fp, "the legacy version is untouched");
        assert_eq!(v[0].schema_json, legacy);
        assert_eq!(v[1].schema_json["format"], "pg_event_v2");
        let (_, ended) = es
            .run(
                OnSchemaDrift::Halt,
                &["INSERT INTO orders VALUES (2, 'b')"],
                2,
            )
            .await;
        assert!(ended.is_ok());
        assert_eq!(es.versions().await?.len(), 2, "not registered again");
        es.done().await;
        Ok(())
    }

    const ANNOTATION_NS: &str = "schemas.v1.pg.catalog_annotation";

    impl Es {
        /// Like `run`, but each phase's writes start only after the
        /// previous phase's row arrived.
        async fn run_phases(
            &self,
            policy: OnSchemaDrift,
            phases: &[(&[&str], i32)],
        ) -> (Vec<Event>, std::result::Result<(), anyhow::Error>) {
            let src = configured_source_over(
                &self.id,
                &self.db,
                &format!("slot_{}", self.id),
                &format!("pub_{}", self.id),
                self.tables.clone(),
                policy,
                self.registry.clone(),
                self.backend.clone(),
            )
            .await;
            let (tx, mut rx) =
                test_common::acked_channel(&src, &self.ckpt, &src.id, 128);
            let h = src.run(tx, self.ckpt.clone()).await;
            sleep(Duration::from_secs(3)).await;
            let mut events = Vec::new();
            for (writes, until) in phases {
                self.sql(writes).await.unwrap();
                events.extend(
                    collect_until(&mut rx, Duration::from_secs(12), |e| {
                        e.iter().any(|x| has_id(x, *until))
                    })
                    .await,
                );
            }
            events.extend(
                drain_items(&mut rx, Duration::from_millis(500))
                    .await
                    .into_iter()
                    .filter_map(|i| match i {
                        SourceItem::Event(e) => Some(*e),
                        _ => None,
                    }),
            );
            h.stop();
            let ended = h.join().await.map(|_| ());
            (events, ended)
        }

        async fn annotations(&self) -> Result<Vec<Value>> {
            Ok(self
                .backend
                .log_list(ANNOTATION_NS, &self.key().await?.backend_key())
                .await?
                .into_iter()
                .map(|(_, b)| serde_json::from_slice(&b).unwrap())
                .collect())
        }

        async fn incidents(
            &self,
            reason: deltaforge_core::incident::ReasonCode,
        ) -> Result<Vec<storage::adapters::incidents::IncidentRecord>> {
            Ok(storage::adapters::incidents::IncidentStore::new(
                self.backend.clone(),
                "test",
            )
            .list()
            .await?
            .into_iter()
            .filter(|r| r.reason_code == reason)
            .collect())
        }
    }

    /// P9: one annotation per catalog content, never one per restart; it is
    /// labelled capture-time with the position read under the proof.
    #[tokio::test]
    #[ignore = "requires docker"]
    async fn annotations_are_capture_time_and_deduplicated() -> Result<()> {
        let _serial = SERIAL.lock().await;
        let es = Es::new("esann", &[ORDERS]).await?;
        let _ = es
            .run(
                OnSchemaDrift::Halt,
                &["INSERT INTO orders VALUES (1, 'a')"],
                1,
            )
            .await;
        let _ = es
            .run(
                OnSchemaDrift::Halt,
                &["INSERT INTO orders VALUES (2, 'b')"],
                2,
            )
            .await;
        let a = es.annotations().await?;
        assert_eq!(a.len(), 1, "no new annotation for a restart: {a:?}");
        assert_eq!(a[0]["provenance"], "catalog_at_capture");
        assert!(a[0]["captured_lsn"].as_str().unwrap().contains('/'));
        assert_eq!(a[0]["attributes"]["primary_key"][0], "id");
        // A catalog-only change (NOT NULL) adds one annotation and no new
        // event schema version.
        let (ev, _) = es
            .run(
                OnSchemaDrift::Halt,
                &[
                    "ALTER TABLE orders ALTER COLUMN sku SET NOT NULL",
                    "INSERT INTO orders VALUES (3, 'c')",
                ],
                3,
            )
            .await;
        assert!(ev.iter().any(|e| has_id(e, 3)), "not drift");
        let a = es.annotations().await?;
        assert_eq!(a.len(), 2);
        assert_eq!(a[1]["attributes"]["columns"][1]["not_null"], true);
        assert_eq!(es.versions().await?.len(), 1, "content unchanged");
        es.done().await;
        Ok(())
    }

    /// P9: an annotation write failure never blocks rows; it raises the
    /// running-degraded incident, resolved once a later write succeeds.
    #[tokio::test]
    #[ignore = "requires docker"]
    async fn an_annotation_failure_is_degraded_then_resolved() -> Result<()> {
        let _serial = SERIAL.lock().await;
        use deltaforge_core::incident::{ReasonCode, SafetyState};
        let fault = Arc::new(FaultBackend::wrap(make_storage_backend().await));
        let backend: storage::ArcStorageBackend = fault.clone();
        let es = Es::over("esannfail", &[ORDERS], backend).await?;
        fault
            .fail_writes_to
            .lock()
            .unwrap()
            .push(ANNOTATION_NS.into());
        let (ev, ended) = es
            .run(
                OnSchemaDrift::Halt,
                &["INSERT INTO orders VALUES (1, 'a')"],
                1,
            )
            .await;
        assert!(ended.is_ok(), "{ended:?}");
        assert!(ev.iter().any(|e| has_id(e, 1)), "rows unaffected");
        let open = es.incidents(ReasonCode::PgAnnotationUnavailable).await?;
        assert_eq!(open.len(), 1);
        assert_eq!(open[0].safety_state, SafetyState::RunningDegraded);
        assert!(!open[0].status.is_resolved());
        fault.fail_writes_to.lock().unwrap().clear();
        let _ = es
            .run(
                OnSchemaDrift::Halt,
                &["INSERT INTO orders VALUES (2, 'b')"],
                2,
            )
            .await;
        let after = es.incidents(ReasonCode::PgAnnotationUnavailable).await?;
        assert!(after.iter().all(|r| r.status.is_resolved()), "{after:?}");
        assert_eq!(es.annotations().await?.len(), 1);
        es.done().await;
        Ok(())
    }

    /// A first sight is captured without a stamp (the stamp only decides
    /// whether to capture, and a table not seen this run always is), in its
    /// activation window's batch, and the run looks its annotation incidents
    /// up once, not per table.
    #[tokio::test]
    #[ignore = "requires docker"]
    async fn a_first_sight_captures_without_a_stamp() -> Result<()> {
        let _serial = SERIAL.lock().await;
        let es = Es::new(
            "esfirst",
            &[
                ORDERS,
                "CREATE TABLE items (id INT PRIMARY KEY, sku VARCHAR(64))",
                "CREATE TABLE notes (id INT PRIMARY KEY, sku VARCHAR(64))",
            ],
        )
        .await?
        .with_tables(&["public.*"]);
        sources::catalog_probe::reset();
        let (ev, ended) = es
            .run(
                OnSchemaDrift::Halt,
                &[
                    "INSERT INTO orders VALUES (1, 'a')",
                    "INSERT INTO items VALUES (2, 'b')",
                    "INSERT INTO notes VALUES (3, 'c')",
                ],
                3,
            )
            .await;
        assert!(ended.is_ok(), "{ended:?}");
        for id in 1..=3 {
            assert!(ev.iter().any(|e| has_id(e, id)), "row {id}");
        }
        assert_eq!(
            sources::catalog_probe::counts(),
            (0, 0),
            "(stamps, single captures) of three first sights"
        );
        assert_eq!(
            sources::catalog_probe::batch_captures().1,
            3,
            "every first sight in a window's batched capture"
        );
        assert_eq!(
            sources::catalog_probe::incident_lookups(),
            1,
            "one incident lookup for the run, none per table"
        );
        es.done().await;
        Ok(())
    }

    /// P10: steady DML costs no catalog work: one stamp per Relation and one
    /// locked capture; stats-only re-sends (ANALYZE, VACUUM) cost a stamp,
    /// never a capture.
    #[tokio::test]
    #[ignore = "requires docker"]
    async fn steady_dml_causes_no_catalog_captures() -> Result<()> {
        let _serial = SERIAL.lock().await;
        let es = Es::new("essteady", &[ORDERS]).await?;
        sources::catalog_probe::reset();
        let mut writes: Vec<String> = (1..=300)
            .map(|i| format!("INSERT INTO orders VALUES ({i}, 'x')"))
            .collect();
        writes.push("ANALYZE orders".into());
        writes.push("VACUUM orders".into());
        writes.push("INSERT INTO orders VALUES (1000, 'y')".into());
        let w: Vec<&str> = writes.iter().map(String::as_str).collect();
        let (ev, ended) = es.run(OnSchemaDrift::Halt, &w, 1000).await;
        assert!(ended.is_ok(), "{ended:?}");
        assert!(ev.iter().any(|e| has_id(e, 1000)));
        let (stamps, captures) = sources::catalog_probe::counts();
        assert_eq!(
            captures + sources::catalog_probe::batch_captures().1,
            1,
            "one locked capture (its first sight's window) for 301 transactions"
        );
        assert!(
            (0..=2).contains(&stamps),
            "one stamp per re-sent Relation (stats re-sends; the first sight \
             captures without one): {stamps}"
        );
        es.done().await;
        Ok(())
    }

    /// P11 (generated column): added after startup, the table is refused
    /// before its next row; nothing after it is emitted.
    #[tokio::test]
    #[ignore = "requires docker"]
    async fn a_generated_column_added_mid_stream_is_refused() -> Result<()> {
        let _serial = SERIAL.lock().await;
        use deltaforge_core::incident::ReasonCode;
        let es = Es::new("esgen", &[ORDERS]).await?;
        let (ev, ended) = es
            .run_phases(
                OnSchemaDrift::Adapt,
                &[
                    (&["INSERT INTO orders VALUES (1, 'a')"], 1),
                    (
                        &[
                            "ALTER TABLE orders ADD COLUMN twice INT \
                             GENERATED ALWAYS AS (id * 2) STORED",
                            "INSERT INTO orders VALUES (2, 'b')",
                        ],
                        2,
                    ),
                ],
            )
            .await;
        assert!(ev.iter().any(|e| has_id(e, 1)));
        assert!(!ev.iter().any(|e| has_id(e, 2)), "refused before row 2");
        let msg = format!("{:#}", ended.expect_err("refused"));
        assert!(msg.contains("generated"), "{msg}");
        let _ = ReasonCode::PgTableUnsupported;
        es.done().await;
        Ok(())
    }

    async fn schema_key(
        client: &tokio_postgres::Client,
        id: &str,
        schema: &str,
        table: &str,
    ) -> Result<SchemaKey> {
        let row = client
            .query_one(
                "SELECT system_identifier, (SELECT oid::int8 FROM pg_database \
                 WHERE datname = current_database()) FROM pg_control_system()",
                &[],
            )
            .await?;
        let lineage = storage::adapters::LineageDescriptor::Postgres {
            system_identifier: row.get::<_, i64>(0) as u64,
            database_oid: row.get::<_, i64>(1) as u64,
        };
        Ok(SchemaKey::new(
            "acme",
            id,
            lineage.lineage_hash().as_str(),
            schema,
            table,
        ))
    }

    impl Es {
        async fn key_of(&self, table: &str) -> Result<SchemaKey> {
            schema_key(&self.client, &self.id, "public", table).await
        }

        async fn stream_of(&self, ns: &str, table: &str) -> Result<Vec<Value>> {
            Ok(self
                .backend
                .log_list(ns, &self.key_of(table).await?.backend_key())
                .await?
                .into_iter()
                .map(|(_, b)| serde_json::from_slice(&b).unwrap())
                .collect())
        }

        /// A table's durable records without what differs between two
        /// databases or two runs (OIDs and the digests over them, capture
        /// positions and times): versions, bindings, annotations.
        async fn records_of(&self, table: &str) -> Result<Value> {
            let versions: Vec<Value> = self
                .registry
                .history_page(&self.key_of(table).await?, None, 1000)
                .await?
                .versions
                .into_iter()
                .map(|v| serde_json::json!([v.version, v.hash, v.schema_json]))
                .collect();
            let strip = |mut v: Value, keys: &[&str]| {
                for k in keys {
                    v.as_object_mut().unwrap().remove(*k);
                }
                v
            };
            let bindings: Vec<Value> = self
                .stream_of(BINDING_NS, table)
                .await?
                .into_iter()
                .map(|b| strip(b, &["oid", "digest"]))
                .collect();
            let annotations: Vec<Value> = self
                .stream_of(ANNOTATION_NS, table)
                .await?
                .into_iter()
                .map(|a| {
                    strip(a, &["binding_digest", "captured_lsn", "captured_at"])
                })
                .collect();
            Ok(serde_json::json!({
                "versions": versions,
                "bindings": bindings,
                "annotations": annotations,
            }))
        }
    }

    fn tables_ddl(n: usize) -> Vec<String> {
        (1..=n)
            .map(|i| {
                format!(
                    "CREATE TABLE w{i} (id INT PRIMARY KEY, sku VARCHAR(64))"
                )
            })
            .collect()
    }

    fn ids(events: &[Event]) -> Vec<i64> {
        events
            .iter()
            .filter_map(|e| e.after.as_ref())
            .filter_map(|a| {
                test_common::row_view(a).get("id").and_then(|v| v.as_i64())
            })
            .collect()
    }

    /// A burst of first sights is one activation window: one batched
    /// capture for every table, no capture or stamp of its own, and every
    /// row delivered in order with its version and binding durable.
    #[tokio::test]
    #[ignore = "requires docker"]
    async fn first_sights_share_one_window() -> Result<()> {
        let _serial = SERIAL.lock().await;
        // The source runs on this test's thread (current-thread runtime),
        // so a thread-local recorder sees the window's metrics.
        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _metrics = metrics::set_default_local_recorder(&recorder);
        test_common::record_ops();
        let since = std::time::SystemTime::now();
        let ddl = tables_ddl(20);
        let ddl: Vec<&str> = ddl.iter().map(String::as_str).collect();
        let es = Es::new("eswin", &ddl).await?.with_tables(&["public.w*"]);
        let txn = format!(
            "BEGIN; {} COMMIT",
            (1..=20)
                .map(|i| format!("INSERT INTO w{i} VALUES ({i}, 'x');"))
                .collect::<String>()
        );
        sources::catalog_probe::reset();
        let (ev, ended) = es.run(OnSchemaDrift::Halt, &[&txn], 20).await;
        assert!(ended.is_ok(), "{ended:?}");
        assert_eq!(ids(&ev), (1..=20).collect::<Vec<i64>>(), "in order");
        assert!(ev.iter().all(|e| e.schema_version.is_some()));
        assert_eq!(sources::catalog_probe::windows(), (1, 20));
        assert_eq!(sources::catalog_probe::batch_captures(), (1, 20));
        assert_eq!(sources::catalog_probe::counts(), (0, 0));
        let m = window_metrics(&snapshotter, "eswin");
        assert_eq!(m.windows, 1, "one window counted");
        assert_eq!(m.tables, (1, 20.0), "its 20 tables recorded");
        assert_eq!(m.seconds_count, 1, "its time recorded");
        for phase in WINDOW_PHASES {
            assert_eq!(
                m.phases.get(phase).copied(),
                Some(1),
                "phase {phase} timed once: {:?}",
                m.phases
            );
        }
        // The window is one trace, its phases its children in order.
        let traced = test_common::ops(
            deltaforge_core::op_trace::CATALOG_ACTIVATION,
            since,
        );
        assert_eq!(traced.len(), 1, "{traced:#?}");
        let f = &traced[0];
        assert_eq!(f.root.error, None);
        let names: Vec<_> = f.children.iter().map(|c| c.name).collect();
        assert_eq!(names, WINDOW_PHASES, "{f:#?}");
        for pair in f.children.windows(2) {
            assert!(pair[0].end <= pair[1].start, "{f:#?}");
        }
        assert_eq!(
            test_common::op_attr(&f.root, "deltaforge.tables"),
            Some(&deltaforge_core::op_trace::Value::Int(20))
        );
        for i in [1, 20] {
            let t = format!("w{i}");
            assert_eq!(es.stream_of(BINDING_NS, &t).await?.len(), 1, "{t}");
            assert_eq!(es.stream_of(ANNOTATION_NS, &t).await?.len(), 1, "{t}");
        }
        es.done().await;
        Ok(())
    }

    /// A burst larger than one window is admitted in two windows; with one
    /// window captured ahead, the second window's capture is taken during
    /// the first's admission and used, and the source delivers and writes
    /// exactly what it does without it.
    #[tokio::test]
    #[ignore = "requires docker"]
    async fn the_next_window_is_captured_ahead() -> Result<()> {
        let _serial = SERIAL.lock().await;
        let ddl = tables_ddl(260);
        let ddl: Vec<&str> = ddl.iter().map(String::as_str).collect();
        let txn = format!(
            "BEGIN; {} COMMIT",
            (1..=260)
                .map(|i| format!("INSERT INTO w{i} VALUES ({i}, 'x');"))
                .collect::<String>()
        );
        let mut outcome = Vec::new();
        for (name, ahead) in [("esahead0", 0), ("esahead1", 1)] {
            let es = Es::new(name, &ddl)
                .await?
                .with_tables(&["public.w*"])
                .with_capture_ahead(ahead);
            sources::catalog_probe::reset();
            let (ev, ended) = es.run(OnSchemaDrift::Halt, &[&txn], 260).await;
            assert!(ended.is_ok(), "{name}: {ended:?}");
            assert_eq!(ids(&ev), (1..=260).collect::<Vec<i64>>(), "{name}");
            assert_eq!(sources::catalog_probe::windows(), (2, 260), "{name}");
            assert_eq!(
                sources::catalog_probe::batch_captures(),
                (2, 260),
                "{name}: one capture per window"
            );
            assert_eq!(
                sources::catalog_probe::captures_ahead(),
                if ahead == 1 { (1, 0) } else { (0, 0) },
                "{name}: (used, not used)"
            );
            let events: Vec<Value> = ev
                .iter()
                .map(|e| {
                    serde_json::json!([
                        e.source.table,
                        e.after.as_ref().map(test_common::row_view),
                        e.schema_version,
                    ])
                })
                .collect();
            let mut records = Vec::new();
            for t in ["w1", "w200", "w201", "w260"] {
                records.push(es.records_of(t).await?);
            }
            outcome.push((events, records));
            es.done().await;
        }
        assert_eq!(outcome[0].0, outcome[1].0, "events");
        assert_eq!(outcome[0].1, outcome[1].1, "records");
        Ok(())
    }

    /// The window decides and writes exactly what the per-table path does
    /// for the same stream: same versions, bindings and annotations, same
    /// events. Then a restart (every table a first sight again, with its
    /// records present) writes nothing new either way.
    #[tokio::test]
    #[ignore = "requires docker"]
    async fn a_window_writes_what_tables_write_one_at_a_time() -> Result<()> {
        let _serial = SERIAL.lock().await;
        let ddl = tables_ddl(5);
        let ddl: Vec<&str> = ddl.iter().map(String::as_str).collect();
        let writes: Vec<String> = (1..=5)
            .map(|i| format!("INSERT INTO w{i} VALUES ({i}, 'x')"))
            .chain(["UPDATE w2 SET sku = 'y' WHERE id = 2".to_string()])
            .collect();
        let writes: Vec<&str> = writes.iter().map(String::as_str).collect();
        let again = ["INSERT INTO w3 VALUES (30, 'z')"];
        let mut outcome = Vec::new();
        for (name, on) in [("eswinoff", false), ("eswinon", true)] {
            let es = Es::new(name, &ddl).await?.with_tables(&["public.w*"]);
            let off = (!on).then(WindowsOff::new);
            sources::catalog_probe::reset();
            let (ev, ended) = es.run(OnSchemaDrift::Halt, &writes, 5).await;
            let (ev2, ended2) = es.run(OnSchemaDrift::Halt, &again, 30).await;
            drop(off);
            assert!(ended.is_ok() && ended2.is_ok(), "{ended:?} {ended2:?}");
            let windows = sources::catalog_probe::windows().0;
            assert_eq!(windows > 0, on, "windows {windows}");
            let events: Vec<Value> = ev
                .iter()
                .chain(&ev2)
                .map(|e| {
                    serde_json::json!([
                        e.source.table,
                        e.after.as_ref().map(test_common::row_view),
                        e.schema_version,
                    ])
                })
                .collect();
            let mut records = Vec::new();
            for i in 1..=5 {
                records.push(es.records_of(&format!("w{i}")).await?);
            }
            outcome.push((events, records));
            es.done().await;
        }
        assert_eq!(outcome[0].0, outcome[1].0, "events");
        assert_eq!(outcome[0].1, outcome[1].1, "records");
        Ok(())
    }

    /// A window spans transactions and keeps them in order around a known
    /// table's rows: the known table is not part of it, the new ones are.
    #[tokio::test]
    #[ignore = "requires docker"]
    async fn a_window_spans_transactions_in_order() -> Result<()> {
        let _serial = SERIAL.lock().await;
        let mut ddl = tables_ddl(2);
        ddl.push(ORDERS.to_string());
        let ddl: Vec<&str> = ddl.iter().map(String::as_str).collect();
        let es = Es::new("eswintx", &ddl).await?.with_tables(&["public.*"]);
        sources::catalog_probe::reset();
        let (ev, ended) = es
            .run_phases(
                OnSchemaDrift::Halt,
                &[
                    (&["INSERT INTO orders VALUES (100, 'a')"], 100),
                    (
                        &[
                            "BEGIN; INSERT INTO w1 VALUES (1, 'x'); COMMIT; \
                             BEGIN; INSERT INTO orders VALUES (101, 'b'); COMMIT; \
                             BEGIN; INSERT INTO w2 VALUES (2, 'x'); COMMIT",
                        ],
                        2,
                    ),
                ],
            )
            .await;
        assert!(ended.is_ok(), "{ended:?}");
        assert_eq!(ids(&ev), [100, 1, 101, 2]);
        // `orders` alone, then `w1` and `w2` together when both transactions
        // arrive within one window's time bound (`WINDOW_MS`); under load the
        // `w2` transaction can arrive later and get a window of its own.
        // Either way each table is admitted once and the order holds.
        let (windows, tables) = sources::catalog_probe::windows();
        assert_eq!(tables, 3, "each table admitted once");
        assert!((2..=3).contains(&windows), "{windows} windows");
        es.done().await;
        Ok(())
    }

    /// How a test ends the stream or the server while a first sight's
    /// catalog capture is held.
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Fault {
        /// The database refuses connections and DeltaForge's sessions on it
        /// end (a server restart, as the source sees it), for longer than
        /// the proof bound.
        Unreachable,
        /// Only the walsender ends; the server stays up.
        WalsenderKilled,
        /// Only the catalog session ends and the database refuses new ones,
        /// for longer than the proof bound; the stream stays up.
        CatalogOnly,
        /// The walsender ends and another consumer takes the slot.
        SlotTaken,
    }

    /// Longer than the catalog proof's bound (30 s outside unit tests).
    const PAST_PROOF_WAIT: Duration = Duration::from_secs(35);

    impl Es {
        async fn end_backends(&self, backend_type: &str) -> Result<()> {
            self.client
                .execute(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
                     WHERE datname = $1 AND usename = $2 AND backend_type = $3",
                    &[&self.db, &PG_CDC_USER, &backend_type],
                )
                .await?;
            Ok(())
        }

        /// From another database: a session cannot refuse its own.
        async fn allow_connections(&self, allow: bool) -> Result<()> {
            let (other, conn) =
                df_tls::connect(&pg_admin_dsn("postgres").await).await?;
            tokio::spawn(conn);
            other
                .batch_execute(&format!(
                    "ALTER DATABASE {} WITH ALLOW_CONNECTIONS {allow}",
                    self.db
                ))
                .await?;
            Ok(())
        }

        async fn slot_free(&self) -> Result<bool> {
            Ok(self
                .client
                .query_one(
                    "SELECT active_pid IS NULL FROM pg_replication_slots \
                     WHERE slot_name = $1",
                    &[&format!("slot_{}", self.id)],
                )
                .await?
                .get(0))
        }

        /// Run the source, write row 1 (a first sight), apply `fault` while
        /// the first sight's catalog capture is held, release it, and
        /// collect for `collect` (until row 1 arrives). Returns the events,
        /// how the source ended, and the streams it opened.
        async fn run_through(
            &self,
            fault: Fault,
            collect: Duration,
        ) -> (Vec<Event>, std::result::Result<(), anyhow::Error>, u64) {
            let src = configured_source_over(
                &self.id,
                &self.db,
                &format!("slot_{}", self.id),
                &format!("pub_{}", self.id),
                self.tables.clone(),
                OnSchemaDrift::Halt,
                self.registry.clone(),
                self.backend.clone(),
            )
            .await;
            let (tx, mut rx) =
                test_common::acked_channel(&src, &self.ckpt, &src.id, 128);
            sources::stream_probe::reset_streams_opened();
            let (reached, release) =
                sources::stream_probe::hold_in_catalog_capture();
            let h = src.run(tx, self.ckpt.clone()).await;
            sleep(Duration::from_secs(3)).await;
            self.sql(&["INSERT INTO orders VALUES (1, 'a')"])
                .await
                .unwrap();
            timeout(Duration::from_secs(20), reached.notified())
                .await
                .expect("the first sight's capture is reached");
            let mut taker = None;
            match fault {
                Fault::Unreachable => {
                    self.allow_connections(false).await.unwrap();
                    self.end_backends("walsender").await.unwrap();
                    self.end_backends("client backend").await.unwrap();
                }
                Fault::WalsenderKilled => {
                    self.end_backends("walsender").await.unwrap();
                }
                Fault::CatalogOnly => {
                    self.allow_connections(false).await.unwrap();
                    self.end_backends("client backend").await.unwrap();
                }
                Fault::SlotTaken => {
                    self.end_backends("walsender").await.unwrap();
                    let deadline = Instant::now() + Duration::from_secs(10);
                    while !self.slot_free().await.unwrap() {
                        assert!(Instant::now() < deadline, "the slot is freed");
                        sleep(Duration::from_millis(100)).await;
                    }
                    let cfg = pgwire_replication::ReplicationConfig::new(
                        "127.0.0.1",
                        PG_CDC_USER,
                        test_common::PG_CDC_PASS,
                        &self.db,
                        format!("slot_{}", self.id),
                        format!("pub_{}", self.id),
                    )
                    .with_port(pg_port().await)
                    .with_tls(pgwire_replication::TlsConfig::disabled());
                    let other =
                        pgwire_replication::ReplicationClient::connect(cfg)
                            .await
                            .expect("another consumer streams");
                    let deadline = Instant::now() + Duration::from_secs(10);
                    while self.slot_free().await.unwrap() {
                        assert!(
                            Instant::now() < deadline,
                            "the other consumer holds the slot"
                        );
                        sleep(Duration::from_millis(100)).await;
                    }
                    taker = Some(other);
                }
            }
            release.notify_one();
            if matches!(fault, Fault::Unreachable | Fault::CatalogOnly) {
                sleep(PAST_PROOF_WAIT).await;
                self.allow_connections(true).await.unwrap();
            }
            let mut events = collect_until(&mut rx, collect, |e| {
                e.iter().any(|x| has_id(x, 1))
            })
            .await;
            events.extend(
                drain_items(&mut rx, Duration::from_millis(500))
                    .await
                    .into_iter()
                    .filter_map(|i| match i {
                        SourceItem::Event(e) => Some(*e),
                        _ => None,
                    }),
            );
            let opened = sources::stream_probe::streams_opened();
            h.stop();
            let ended = h.join().await.map(|_| ());
            if let Some(mut other) = taker {
                let _ = other.shutdown().await;
            }
            (events, ended, opened)
        }
    }

    /// The stream's own end (the server restarting, the walsender killed)
    /// while a first sight's capture is in flight is not a catalog
    /// incident: the source reconnects and delivers the row.
    async fn a_dead_stream_during_first_sight_reconnects(
        id: &str,
        fault: Fault,
    ) -> Result<()> {
        let es = Es::new(id, &[ORDERS]).await?;
        let (ev, ended, opened) =
            es.run_through(fault, Duration::from_secs(120)).await;
        es.allow_connections(true).await?;
        assert!(ended.is_ok(), "{fault:?}: {ended:?}");
        assert!(ev.iter().any(|e| has_id(e, 1)), "{fault:?}: row delivered");
        assert!(opened >= 2, "{fault:?}: reconnected ({opened} streams)");
        es.done().await;
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires docker"]
    async fn a_server_restart_during_a_window_capture_reconnects() -> Result<()>
    {
        let _serial = SERIAL.lock().await;
        a_dead_stream_during_first_sight_reconnects(
            "esdeadsrvw",
            Fault::Unreachable,
        )
        .await
    }

    #[tokio::test]
    #[ignore = "requires docker"]
    async fn a_server_restart_during_a_table_capture_reconnects() -> Result<()>
    {
        let _serial = SERIAL.lock().await;
        let _off = WindowsOff::new();
        a_dead_stream_during_first_sight_reconnects(
            "esdeadsrvt",
            Fault::Unreachable,
        )
        .await
    }

    #[tokio::test]
    #[ignore = "requires docker"]
    async fn a_killed_walsender_during_a_window_capture_reconnects()
    -> Result<()> {
        let _serial = SERIAL.lock().await;
        a_dead_stream_during_first_sight_reconnects(
            "esdeadwsw",
            Fault::WalsenderKilled,
        )
        .await
    }

    #[tokio::test]
    #[ignore = "requires docker"]
    async fn a_killed_walsender_during_a_table_capture_reconnects() -> Result<()>
    {
        let _serial = SERIAL.lock().await;
        let _off = WindowsOff::new();
        a_dead_stream_during_first_sight_reconnects(
            "esdeadwst",
            Fault::WalsenderKilled,
        )
        .await
    }

    /// A killed walsender ends the in-flight proof's wait at once: the row
    /// arrives well inside the proof's routing wait (30 s), which cannot
    /// succeed for a stream that has ended.
    async fn a_killed_walsender_reconnects_without_the_proof_wait(
        id: &str,
    ) -> Result<()> {
        let es = Es::new(id, &[ORDERS]).await?;
        let (ev, ended, opened) = es
            .run_through(Fault::WalsenderKilled, Duration::from_secs(15))
            .await;
        assert!(ended.is_ok(), "{ended:?}");
        assert!(
            ev.iter().any(|e| has_id(e, 1)),
            "row delivered within 15 s of the walsender's end"
        );
        assert!(opened >= 2, "reconnected ({opened} streams)");
        es.done().await;
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires docker"]
    async fn a_killed_walsender_during_a_window_capture_reconnects_promptly()
    -> Result<()> {
        let _serial = SERIAL.lock().await;
        a_killed_walsender_reconnects_without_the_proof_wait("esdeadwswp").await
    }

    #[tokio::test]
    #[ignore = "requires docker"]
    async fn a_killed_walsender_during_a_table_capture_reconnects_promptly()
    -> Result<()> {
        let _serial = SERIAL.lock().await;
        let _off = WindowsOff::new();
        a_killed_walsender_reconnects_without_the_proof_wait("esdeadwstp").await
    }

    /// With the stream alive, a catalog that cannot be reached stays the
    /// incident: the endpoint does not reach the stream's node.
    #[tokio::test]
    #[ignore = "requires docker"]
    async fn an_unreachable_catalog_on_a_live_stream_fails_closed() -> Result<()>
    {
        let _serial = SERIAL.lock().await;
        let es = Es::new("esdeadcat", &[ORDERS]).await?;
        let (ev, ended, _) = es
            .run_through(Fault::CatalogOnly, Duration::from_secs(5))
            .await;
        es.allow_connections(true).await?;
        let msg = format!("{:#}", ended.expect_err("fails closed"));
        assert!(msg.contains("catalog_unreachable"), "{msg}");
        assert!(!ev.iter().any(|e| has_id(e, 1)));
        es.done().await;
        Ok(())
    }

    /// A slot another consumer took after the stream ended stays the
    /// incident: retrying could never stream.
    #[tokio::test]
    #[ignore = "requires docker"]
    async fn a_slot_taken_by_another_consumer_fails_closed() -> Result<()> {
        let _serial = SERIAL.lock().await;
        let es = Es::new("esdeadtaken", &[ORDERS]).await?;
        let (ev, ended, _) = es
            .run_through(Fault::SlotTaken, Duration::from_secs(45))
            .await;
        let msg = format!("{:#}", ended.expect_err("fails closed"));
        assert!(msg.contains("slot_not_held_by_stream"), "{msg}");
        assert!(!ev.iter().any(|e| has_id(e, 1)));
        es.done().await;
        Ok(())
    }

    impl Es {
        /// Run the source; `first`'s writes until row `first_until`; end
        /// the walsender and wait for the next stream; run `between`; reset
        /// the catalog counters; then `second`'s writes until row
        /// `second_until`.
        async fn run_across_reconnect(
            &self,
            first: (&[&str], i32),
            between: &[&str],
            second: (&[&str], i32),
        ) -> (Vec<Event>, std::result::Result<(), anyhow::Error>) {
            let src = configured_source_over(
                &self.id,
                &self.db,
                &format!("slot_{}", self.id),
                &format!("pub_{}", self.id),
                self.tables.clone(),
                OnSchemaDrift::Halt,
                self.registry.clone(),
                self.backend.clone(),
            )
            .await;
            let (tx, mut rx) =
                test_common::acked_channel(&src, &self.ckpt, &src.id, 128);
            sources::stream_probe::reset_streams_opened();
            let h = src.run(tx, self.ckpt.clone()).await;
            sleep(Duration::from_secs(3)).await;
            self.sql(first.0).await.unwrap();
            let mut events =
                collect_until(&mut rx, Duration::from_secs(12), |e| {
                    e.iter().any(|x| has_id(x, first.1))
                })
                .await;
            let opened = sources::stream_probe::streams_opened();
            self.end_backends("walsender").await.unwrap();
            let deadline = Instant::now() + Duration::from_secs(30);
            while sources::stream_probe::streams_opened() <= opened
                || self.slot_free().await.unwrap()
            {
                assert!(Instant::now() < deadline, "the source reconnects");
                sleep(Duration::from_millis(100)).await;
            }
            self.sql(between).await.unwrap();
            sources::catalog_probe::reset();
            self.sql(second.0).await.unwrap();
            events.extend(
                collect_until(&mut rx, Duration::from_secs(12), |e| {
                    e.iter().any(|x| has_id(x, second.1))
                })
                .await,
            );
            events.extend(
                drain_items(&mut rx, Duration::from_millis(500))
                    .await
                    .into_iter()
                    .filter_map(|i| match i {
                        SourceItem::Event(e) => Some(*e),
                        _ => None,
                    }),
            );
            h.stop();
            let ended = h.join().await.map(|_| ());
            (events, ended)
        }
    }

    /// Across a reconnect with windows `on` and off: the events, every
    /// table's records, and the catalog counters of the second phase
    /// (`(stamps, captures)`, `(batched stamps, tables)`).
    async fn across_reconnect(
        id: &str,
        on: bool,
        between: &[&str],
        second: &[&str],
        second_until: i32,
    ) -> Result<(Value, Vec<Value>, (u64, u64), (u64, u64))> {
        let ddl = tables_ddl(5);
        let ddl: Vec<&str> = ddl.iter().map(String::as_str).collect();
        let first: Vec<String> = (1..=5)
            .map(|i| format!("INSERT INTO w{i} VALUES ({i}, 'x')"))
            .collect();
        let first: Vec<&str> = first.iter().map(String::as_str).collect();
        let es = Es::new(id, &ddl).await?.with_tables(&["public.w*"]);
        let off = (!on).then(WindowsOff::new);
        let (ev, ended) = es
            .run_across_reconnect((&first, 5), between, (second, second_until))
            .await;
        let counts = sources::catalog_probe::counts();
        let batched = sources::catalog_probe::batch_stamps();
        drop(off);
        assert!(ended.is_ok(), "{ended:?}");
        let mut events: Vec<Value> = ev
            .iter()
            .map(|e| {
                serde_json::json!([
                    e.source.table,
                    e.after.as_ref().map(test_common::row_view),
                    e.schema_version,
                ])
            })
            .collect();
        // At-least-once across the reconnect: compare each row once.
        events.sort_by_key(|v| v.to_string());
        events.dedup();
        let mut records = Vec::new();
        for i in 1..=5 {
            records.push(es.records_of(&format!("w{i}")).await?);
        }
        es.done().await;
        Ok((Value::Array(events), records, counts, batched))
    }

    /// After a reconnect the new stream re-sends the Relations of tables
    /// this run already knows: the window proves them in one batched read,
    /// not one stamp each, and writes what the per-table path writes.
    #[tokio::test]
    #[ignore = "requires docker"]
    async fn a_reconnect_re_proves_known_tables_in_one_batch() -> Result<()> {
        let _serial = SERIAL.lock().await;
        let second: Vec<String> = (1..=5)
            .map(|i| format!("INSERT INTO w{i} VALUES ({}, 'y')", 10 + i))
            .collect();
        let second: Vec<&str> = second.iter().map(String::as_str).collect();
        let (ev_off, rec_off, counts_off, batched_off) =
            across_reconnect("esreprooff", false, &[], &second, 15).await?;
        let (ev_on, rec_on, counts_on, batched_on) =
            across_reconnect("esreproon", true, &[], &second, 15).await?;
        assert_eq!(counts_off, (5, 0), "per table: one stamp each");
        assert_eq!(batched_off, (0, 0));
        assert_eq!(counts_on, (0, 0), "no single stamp");
        assert_eq!(batched_on.1, 5, "every re-sent table batched");
        assert_eq!(ev_on, ev_off, "events");
        assert_eq!(rec_on, rec_off, "records");
        Ok(())
    }

    /// A table whose catalog changed across the reconnect (a default, not
    /// part of its Relation) is captured again; the others are not.
    #[tokio::test]
    #[ignore = "requires docker"]
    async fn a_table_changed_across_a_reconnect_is_captured_again() -> Result<()>
    {
        let _serial = SERIAL.lock().await;
        let between = ["ALTER TABLE w1 ALTER COLUMN sku SET DEFAULT 'q'"];
        let second = [
            "INSERT INTO w1 VALUES (11, 'y')",
            "INSERT INTO w2 VALUES (12, 'y')",
            "INSERT INTO w3 VALUES (13, 'y')",
        ];
        let (ev_off, rec_off, counts_off, _) =
            across_reconnect("esrechgoff", false, &between, &second, 13)
                .await?;
        let (ev_on, rec_on, counts_on, batched_on) =
            across_reconnect("esrechgon", true, &between, &second, 13).await?;
        assert_eq!(counts_off, (3, 1));
        assert_eq!(counts_on, (1, 1), "the changed table alone, per table");
        assert_eq!(batched_on.1, 3);
        assert_eq!(ev_on, ev_off, "events");
        assert_eq!(rec_on, rec_off, "records");
        let annotations = rec_on[0]["annotations"].as_array().unwrap().len();
        assert_eq!(annotations, 2, "w1 annotated again: {}", rec_on[0]);
        Ok(())
    }
}

/// The sink checkpoints cannot be initialized at the start position: the
/// source stops before it reads a message and emits nothing.
#[tokio::test]
#[ignore = "requires docker"]
async fn pg_startup_fails_closed_without_sink_checkpoints() -> Result<()> {
    let (db, client) = pg_setup("init_closed").await?;
    client
        .execute("CREATE TABLE t (id INT PRIMARY KEY)", &[])
        .await?;
    client
        .execute(&format!("GRANT SELECT ON t TO {PG_CDC_USER}"), &[])
        .await?;
    create_pub_slot(&client, "pub_init", "slot_init", &["t"]).await?;
    let mut src = make_source(
        "init-closed",
        &db,
        "slot_init",
        "pub_init",
        vec!["public.t".into()],
        AllowList::default(),
    )
    .await;
    src.snapshot_cfg.mode = deltaforge_config::SnapshotMode::Never;
    let ckpt = test_common::unwritable_sink_checkpoints(
        Arc::new(src.clone()),
        "init-closed",
    );
    let (tx, mut rx) = mpsc::channel(16);
    let handle = src.run(tx, ckpt).await;
    client.execute("INSERT INTO t VALUES (1)", &[]).await?;
    test_common::assert_fails_closed_without_sink_checkpoints(handle, &mut rx)
        .await;
    cleanup_repl(&client, "pub_init", "slot_init").await;
    pg_drop_db(&db).await;
    Ok(())
}

/// The slot's holder: `Some(pid)` while a session holds it.
async fn slot_holder(
    client: &tokio_postgres::Client,
    slot: &str,
) -> Result<Option<i32>> {
    Ok(client
        .query_one(
            "SELECT active_pid FROM pg_replication_slots WHERE slot_name = $1",
            &[&slot],
        )
        .await?
        .get(0))
}

/// The message limit of the oversized-message test, and its oversized value.
const MSG_LIMIT: usize = 64 * 1024;
const MSG_BIG: usize = 200_000;

/// How a source stopped by a message over its limit must look: stopped by
/// itself with `pg_message_too_large` (the sizes and the source only), the
/// checkpoint unchanged, the refused row never delivered, the session that
/// received it gone (when it was seen holding the slot), and no session
/// reconnecting.
async fn assert_refused_without_reconnect(
    client: &tokio_postgres::Client,
    h: SourceHandle,
    rx: &mut mpsc::Receiver<SourceItem>,
    ckpt: &Arc<dyn CheckpointStore>,
    cp0: &[u8],
    session: Option<i32>,
) -> Result<()> {
    use deltaforge_core::incident::{
        EvidenceKey as K, EvidenceValue as V, ReasonCode,
    };
    // The catalog proof of a Relation buffered before the message may run
    // its retry window first.
    let err = timeout(Duration::from_secs(60), h.join())
        .await
        .expect("the source stops on the oversized message")
        .expect_err("fail-closed");
    let draft = err
        .downcast_ref::<deltaforge_core::SourceError>()
        .and_then(|e| e.draft())
        .unwrap_or_else(|| panic!("an incident: {err:#}"));
    assert_eq!(draft.reason_code, ReasonCode::PgMessageTooLarge);
    let bytes = match draft.evidence.get(K::MessageBytes) {
        Some(&V::Count { value }) => value,
        other => panic!("message_bytes: {other:?}"),
    };
    assert!(
        bytes > MSG_BIG as u64,
        "the refused message's size: {bytes}"
    );
    assert_eq!(
        draft.evidence.get(K::MessageLimit),
        Some(&V::Count {
            value: MSG_LIMIT as u64
        })
    );
    assert_eq!(draft.evidence.text_of(K::SourceId), Some("msglimit"));
    let evidence = serde_json::to_string(&draft.evidence)?;
    assert!(
        !evidence.contains("xxxx") && evidence.len() < 512,
        "no payload in the evidence: {evidence}"
    );

    // No checkpoint advancement.
    assert_eq!(
        ckpt.get_raw("msglimit").await?.as_deref(),
        Some(cp0),
        "the checkpoint stays before the refused transaction"
    );
    let items = drain_items(rx, Duration::from_millis(500)).await;
    assert!(
        !items
            .iter()
            .any(|i| matches!(i, SourceItem::Event(e) if has_id(e, 3))),
        "the refused row is never delivered"
    );

    // The session that received it ended (its connection is never read
    // again), and no session reconnects: the slot stays free.
    let deadline = Instant::now() + Duration::from_secs(10);
    while let Some(session) = session {
        let alive: i64 = client
            .query_one(
                "SELECT count(*) FROM pg_stat_activity WHERE pid = $1",
                &[&session],
            )
            .await?
            .get(0);
        if alive == 0 {
            break;
        }
        anyhow::ensure!(
            Instant::now() < deadline,
            "the poisoned session {session} is still connected"
        );
        sleep(Duration::from_millis(100)).await;
    }
    for _ in 0..30 {
        assert_eq!(
            slot_holder(client, "slot_msglimit").await?,
            None,
            "no reconnect after the oversized message"
        );
        sleep(Duration::from_millis(100)).await;
    }
    Ok(())
}

/// The phases an admitted activation window times.
const WINDOW_PHASES: [&str; 6] = [
    "read",
    "state_read",
    "capture",
    "plan",
    "commit",
    "annotate",
];

/// Activation-window metrics of one source, from a thread-local recorder.
#[derive(Debug, Default)]
struct WindowMetrics {
    windows: u64,
    /// Observations and sum of the window table histogram.
    tables: (usize, f64),
    seconds_count: usize,
    /// Observations per phase.
    phases: std::collections::BTreeMap<String, usize>,
}

fn window_metrics(
    snapshotter: &metrics_util::debugging::Snapshotter,
    source: &str,
) -> WindowMetrics {
    use metrics_util::debugging::DebugValue;
    let mut m = WindowMetrics::default();
    for (key, _, _, value) in snapshotter.snapshot().into_vec() {
        let k = key.key();
        if !k
            .labels()
            .any(|l| l.key() == "source" && l.value() == source)
        {
            continue;
        }
        match (k.name(), value) {
            (
                "deltaforge_pg_activation_windows_total",
                DebugValue::Counter(n),
            ) => m.windows += n,
            (
                "deltaforge_pg_activation_window_tables",
                DebugValue::Histogram(v),
            ) => {
                m.tables.0 += v.len();
                m.tables.1 += v.iter().map(|x| x.into_inner()).sum::<f64>();
            }
            (
                "deltaforge_pg_activation_window_seconds",
                DebugValue::Histogram(v),
            ) => m.seconds_count += v.len(),
            (
                "deltaforge_pg_activation_window_phase_seconds",
                DebugValue::Histogram(v),
            ) => {
                if let Some(p) = k.labels().find(|l| l.key() == "phase") {
                    *m.phases.entry(p.value().to_string()).or_default() +=
                        v.len();
                }
            }
            _ => {}
        }
    }
    m
}

/// `deltaforge_source_reconnects_total` of source `msglimit`, as recorded by
/// the test's thread-local recorder.
fn msglimit_reconnects(
    snapshotter: &metrics_util::debugging::Snapshotter,
) -> u64 {
    use metrics_util::debugging::DebugValue;
    snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .filter(|(key, ..)| {
            key.key().name() == "deltaforge_source_reconnects_total"
                && key
                    .key()
                    .labels()
                    .any(|l| l.key() == "source" && l.value() == "msglimit")
        })
        .map(|(.., value)| match value {
            DebugValue::Counter(n) => n,
            _ => 0,
        })
        .sum()
}

/// The session holding `slot`, waited for.
async fn wait_slot_holder(
    client: &tokio_postgres::Client,
    slot: &str,
) -> Result<i32> {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Some(pid) = slot_holder(client, slot).await? {
            return Ok(pid);
        }
        anyhow::ensure!(Instant::now() < deadline, "no session holds {slot}");
        sleep(Duration::from_millis(100)).await;
    }
}

/// A replication message over `max_message_bytes` stops the source
/// fail-closed, with the checkpoint held, the session abandoned and no
/// reconnect, both when the oversized message is read directly and when a
/// Relation buffered before it is processed after the session closed. A
/// restart with the same limit stops the same way; a restart with a raised
/// limit resumes from the held checkpoint and delivers the whole transaction.
#[tokio::test]
#[ignore = "requires docker"]
async fn pg_message_over_the_limit_fails_closed_and_resumes_with_a_raised_limit()
-> Result<()> {
    use deltaforge_config::OnSchemaDrift;

    const LIMIT: usize = MSG_LIMIT;
    const BIG: usize = MSG_BIG;
    // The source's tasks run on this test's thread (current-thread runtime),
    // so a thread-local recorder sees every reconnect it schedules.
    let recorder = metrics_util::debugging::DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _metrics = metrics::set_default_local_recorder(&recorder);
    let (db, client) = pg_setup("msglimit").await?;
    client
        .execute("CREATE TABLE orders (id INT PRIMARY KEY, sku TEXT)", &[])
        .await?;
    client
        .execute(&format!("GRANT SELECT ON orders TO {PG_CDC_USER}"), &[])
        .await?;
    create_pub_slot(&client, "pub_msglimit", "slot_msglimit", &[]).await?;

    let (registry, backend) = shared_registry().await;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let source = |limit: usize| {
        let (registry, backend) = (registry.clone(), backend.clone());
        let db = db.clone();
        async move {
            let mut src = configured_source(
                "msglimit",
                &db,
                "slot_msglimit",
                "pub_msglimit",
                OnSchemaDrift::Adapt,
                registry,
                backend,
            )
            .await;
            src.max_message_size = Some(limit);
            src
        }
    };

    // Run 1: row 1, then a graceful stop records the checkpoint.
    {
        let src = source(LIMIT).await;
        let (tx, mut rx) =
            test_common::acked_channel(&src, &ckpt, &src.id, 128);
        let h = src.run(tx, ckpt.clone()).await;
        wait_ready(&h, Duration::from_secs(3)).await?;
        client
            .execute("INSERT INTO orders VALUES (1, 'small')", &[])
            .await?;
        let ev = collect_until(&mut rx, Duration::from_secs(10), |e| {
            e.iter().any(|x| has_id(x, 1))
        })
        .await;
        assert!(ev.iter().any(|e| has_id(e, 1)), "row 1 delivered");
        h.stop();
        h.join().await.ok();
    }
    let cp0 = ckpt.get_raw("msglimit").await?.expect("run 1 checkpoint");

    // Run 2: the table's Relation is processed on a live stream (row 10),
    // then the oversized message is read directly.
    {
        let src = source(LIMIT).await;
        let (tx, mut rx) =
            test_common::acked_channel(&src, &ckpt, &src.id, 128);
        let h = src.run(tx, ckpt.clone()).await;
        let session = Some(wait_slot_holder(&client, "slot_msglimit").await?);
        client
            .execute("INSERT INTO orders VALUES (10, 'warm')", &[])
            .await?;
        let ev = collect_until(&mut rx, Duration::from_secs(10), |e| {
            e.iter().any(|x| has_id(x, 10))
        })
        .await;
        assert!(ev.iter().any(|e| has_id(e, 10)), "row 10 delivered");
        client
            .batch_execute(&format!(
                "BEGIN; \
                 INSERT INTO orders VALUES (2, 'before'); \
                 INSERT INTO orders VALUES (3, repeat('x', {BIG})); \
                 INSERT INTO orders VALUES (4, 'after'); \
                 COMMIT;"
            ))
            .await?;
        assert_refused_without_reconnect(
            &client, h, &mut rx, &ckpt, &cp0, session,
        )
        .await?;
        assert_eq!(
            msglimit_reconnects(&snapshotter),
            0,
            "no reconnect is attempted for the oversized message"
        );
    }

    // Run 3, the same limit: the new session's Relation precedes the
    // retained oversized message and is processed after the session closed.
    // It stops the same way, without a loop.
    {
        let src = source(LIMIT).await;
        let (tx, mut rx) =
            test_common::acked_channel(&src, &ckpt, &src.id, 128);
        let h = src.run(tx, ckpt.clone()).await;
        // The session closes on the retained message at once: there is no
        // holder to observe, only that none returns.
        assert_refused_without_reconnect(
            &client, h, &mut rx, &ckpt, &cp0, None,
        )
        .await?;
        assert_eq!(
            msglimit_reconnects(&snapshotter),
            0,
            "no reconnect is attempted for the oversized message"
        );
    }

    // Run 4: an operator restart with a raised limit resumes from the held
    // checkpoint and delivers the whole transaction.
    let src = source(1024 * 1024).await;
    let (tx, mut rx) = test_common::acked_channel(&src, &ckpt, &src.id, 128);
    let h = src.run(tx, ckpt.clone()).await;
    let events = collect_until(&mut rx, Duration::from_secs(20), |e| {
        [2, 3, 4].iter().all(|id| e.iter().any(|x| has_id(x, *id)))
    })
    .await;
    for id in [2, 3, 4] {
        assert!(
            events.iter().any(|e| has_id(e, id)),
            "row {id} delivered after the restart"
        );
    }
    let row3 = events.iter().find(|e| has_id(e, 3)).unwrap();
    assert_eq!(
        test_common::row_view(row3.after.as_ref().unwrap())["sku"]
            .as_str()
            .map(str::len),
        Some(BIG),
        "the large value is delivered whole"
    );
    h.stop();
    h.join().await.ok();
    assert_ne!(
        ckpt.get_raw("msglimit").await?.as_deref(),
        Some(cp0.as_slice()),
        "the checkpoint advances past the delivered transaction"
    );

    cleanup_repl(&client, "pub_msglimit", "slot_msglimit").await;
    pg_drop_db(&db).await;
    Ok(())
}

/// `deltaforge_pg_stream_recycles_total` of source `source`, as recorded by
/// the test's thread-local recorder.
fn stream_recycles(
    snapshotter: &metrics_util::debugging::Snapshotter,
    source: &str,
) -> u64 {
    use metrics_util::debugging::DebugValue;
    snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .filter(|(key, ..)| {
            key.key().name() == "deltaforge_pg_stream_recycles_total"
                && key
                    .key()
                    .labels()
                    .any(|l| l.key() == "source" && l.value() == source)
        })
        .map(|(.., value)| match value {
            DebugValue::Counter(n) => n,
            _ => 0,
        })
        .sum()
}

/// Every item until `events` data events arrived, then 2 s more (so a
/// duplicate or a late abort would show).
async fn items_until(
    rx: &mut mpsc::Receiver<SourceItem>,
    events: usize,
) -> Vec<SourceItem> {
    let mut items = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut seen = 0;
    while seen < events && Instant::now() < deadline {
        if let Ok(Some(item)) =
            timeout(Duration::from_millis(100), rx.recv()).await
        {
            seen += matches!(item, SourceItem::Event(_)) as usize;
            items.push(item);
        }
    }
    let quiet = Instant::now() + Duration::from_secs(2);
    while Instant::now() < quiet {
        if let Ok(Some(item)) =
            timeout(Duration::from_millis(100), rx.recv()).await
        {
            items.push(item);
        }
    }
    items
}

/// The ids of `items`' data events, sorted (duplicates kept).
fn event_ids(items: &[SourceItem]) -> Vec<i32> {
    let mut ids: Vec<i32> = items
        .iter()
        .filter_map(|i| match i {
            SourceItem::Event(e) => e.after.as_ref().and_then(|a| {
                test_common::row_view(a)
                    .get("id")
                    .and_then(|v| v.as_i64())
                    .map(|v| v as i32)
            }),
            _ => None,
        })
        .collect();
    ids.sort_unstable();
    ids
}

/// One table per entry of `tables` (`rc_t<i>`), each in the publication,
/// and a CDC-only source over them with `max_stream_relations` = `bound`.
async fn recycle_fixture(
    tag: &str,
    tables: usize,
    bound: usize,
) -> Result<(String, tokio_postgres::Client, PostgresSource)> {
    let (db, client) = pg_setup(tag).await?;
    let names: Vec<String> = (0..tables).map(|i| format!("rc_t{i}")).collect();
    for t in &names {
        client
            .batch_execute(&format!(
                "CREATE TABLE {t} (id INT PRIMARY KEY, v TEXT); \
                 GRANT SELECT ON {t} TO {PG_CDC_USER};"
            ))
            .await?;
    }
    let refs: Vec<&str> = names.iter().map(String::as_str).collect();
    create_pub_slot(
        &client,
        &format!("pub_{tag}"),
        &format!("slot_{tag}"),
        &refs,
    )
    .await?;
    let (registry, backend) = shared_registry().await;
    let mut src = configured_source_over(
        tag,
        &db,
        &format!("slot_{tag}"),
        &format!("pub_{tag}"),
        names.iter().map(|t| format!("public.{t}")).collect(),
        deltaforge_config::OnSchemaDrift::Adapt,
        registry,
        backend,
    )
    .await;
    src.max_stream_relations = bound;
    Ok((db, client, src))
}

/// With a bound of 3, seven single-table transactions over seven tables,
/// each delivered before the next is written, recycle the stream twice
/// (after the third and the sixth relation), on a new walsender each time,
/// and every row is delivered exactly once. With no bound (0) the same
/// writes never recycle and keep one walsender. Written in one burst, an
/// activation window reads the transactions ahead and the recycle waits for
/// its queue: fewer recycles, every row still exactly once.
#[tokio::test]
#[ignore = "requires docker"]
async fn pg_stream_recycles_at_the_relation_bound() -> Result<()> {
    let recorder = metrics_util::debugging::DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _metrics = metrics::set_default_local_recorder(&recorder);
    for (tag, bound, paced) in [
        ("rcbound", 3, true),
        ("rcoff", 0, true),
        ("rcburst", 3, false),
    ] {
        let (db, client, src) = recycle_fixture(tag, 7, bound).await?;
        let (mut rx, handle) = start_source(src).await?;
        let slot = format!("slot_{tag}");
        let first = wait_slot_holder(&client, &slot).await?;
        let mut items = Vec::new();
        for i in 0..7 {
            client
                .execute(
                    &format!("INSERT INTO rc_t{i} VALUES ({}, 'x')", i + 1),
                    &[],
                )
                .await?;
            if paced {
                items.extend(items_until(&mut rx, 1).await);
            }
        }
        if !paced {
            items = items_until(&mut rx, 7).await;
        }
        assert_eq!(event_ids(&items), (1..=7).collect::<Vec<_>>(), "{tag}");
        assert!(
            !items
                .iter()
                .any(|i| matches!(i, SourceItem::TxAbort { .. })),
            "{tag}: a recycle never cuts a transaction"
        );
        let recycles = stream_recycles(&snapshotter, tag);
        match (bound, paced) {
            (0, _) => assert_eq!(recycles, 0, "{tag}"),
            (_, true) => assert_eq!(recycles, 2, "{tag}"),
            (_, false) => {
                assert!((1..=2).contains(&recycles), "{tag}: {recycles}")
            }
        }
        let last = wait_slot_holder(&client, &slot).await?;
        assert_eq!(
            first != last,
            recycles > 0,
            "{tag}: walsender {first} -> {last}"
        );
        handle.stop();
        handle.join().await.ok();
        cleanup_repl(&client, &format!("pub_{tag}"), &slot).await;
        pg_drop_db(&db).await;
    }
    Ok(())
}

/// A transaction over five tables with a bound of 3 is delivered whole on
/// one stream; the recycle comes after its commit, and the next transaction
/// arrives on the new stream.
#[tokio::test]
#[ignore = "requires docker"]
async fn pg_stream_recycle_waits_for_the_transaction_boundary() -> Result<()> {
    let recorder = metrics_util::debugging::DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _metrics = metrics::set_default_local_recorder(&recorder);
    let tag = "rctx";
    let (db, client, src) = recycle_fixture(tag, 5, 3).await?;
    let (mut rx, handle) = start_source(src).await?;
    let slot = format!("slot_{tag}");
    let first = wait_slot_holder(&client, &slot).await?;
    client
        .batch_execute(
            "BEGIN; \
             INSERT INTO rc_t0 VALUES (1, 'x'); INSERT INTO rc_t1 VALUES (2, 'x'); \
             INSERT INTO rc_t2 VALUES (3, 'x'); INSERT INTO rc_t3 VALUES (4, 'x'); \
             INSERT INTO rc_t4 VALUES (5, 'x'); COMMIT;",
        )
        .await?;
    let items = items_until(&mut rx, 5).await;
    assert_eq!(event_ids(&items), vec![1, 2, 3, 4, 5]);
    let kinds: Vec<&str> = items
        .iter()
        .filter_map(|i| match i {
            SourceItem::TxBegin { .. } => Some("begin"),
            SourceItem::TxCommit { .. } => Some("commit"),
            SourceItem::TxAbort { .. } => Some("abort"),
            _ => None,
        })
        .collect();
    assert_eq!(kinds, vec!["begin", "commit"], "one whole transaction");
    assert_eq!(stream_recycles(&snapshotter, tag), 1);
    client
        .execute("INSERT INTO rc_t0 VALUES (6, 'x')", &[])
        .await?;
    let items = items_until(&mut rx, 1).await;
    assert_eq!(event_ids(&items), vec![6]);
    assert_ne!(
        first,
        wait_slot_holder(&client, &slot).await?,
        "new walsender"
    );
    handle.stop();
    handle.join().await.ok();
    cleanup_repl(&client, &format!("pub_{tag}"), &slot).await;
    pg_drop_db(&db).await;
    Ok(())
}

/// The slot of a source whose captured tables get no writes still moves
/// forward while other WAL is written: in the same database (a table that
/// is not captured) and in another database of the same cluster. Idle
/// checkpoints confirm the server position, so the slot releases that WAL:
/// `confirmed_flush_lsn` passes the end of the other writes and the WAL that
/// `restart_lsn` retains stays bounded.
#[tokio::test]
#[ignore = "requires docker"]
async fn pg_slot_advances_while_the_captured_tables_are_idle() -> Result<()> {
    /// WAL written outside the captured tables, in each database.
    const OTHER_WAL_ROWS: i32 = 40_000;
    /// The largest WAL the slot may retain after the other writes.
    const RETAINED_BOUND: i64 = 16 * 1024 * 1024;

    let (db, client) = pg_setup("idle_slot").await?;
    client
        .batch_execute(&format!(
            "CREATE TABLE orders (id INT PRIMARY KEY, name TEXT); \
             ALTER TABLE orders REPLICA IDENTITY FULL; \
             GRANT SELECT ON orders TO {PG_CDC_USER}; \
             CREATE TABLE audit (id INT PRIMARY KEY, body TEXT);"
        ))
        .await?;
    sources::postgres::postgres_publication::fixtures::recreate_registered(
        &client,
        "idle_slot_pub",
        &["orders"],
    )
    .await?;
    let (other_db, other) = pg_setup("idle_slot_other").await?;
    other
        .batch_execute("CREATE TABLE busy (id INT PRIMARY KEY, body TEXT)")
        .await?;
    let (admin, admin_conn) =
        df_tls::connect(&pg_admin_dsn("postgres").await).await?;
    tokio::spawn(async move {
        admin_conn.await.ok();
    });

    let src = make_source(
        "idle-slot",
        &db,
        "slot_idle_slot",
        "idle_slot_pub",
        vec!["public.orders".into()],
        AllowList::default(),
    )
    .await;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let (tx, mut rx) = test_common::acked_channel(&src, &ckpt, &src.id, 128);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;

    // Readiness: a probe row delivered through the stream.
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut probe = 1000;
    'ready: loop {
        assert!(
            Instant::now() < deadline,
            "no probe row was delivered within 60 s: {}",
            slot_diagnostics(&admin, "slot_idle_slot").await
        );
        probe += 1;
        client
            .execute(
                "INSERT INTO orders (id, name) VALUES ($1, 'probe')",
                &[&probe],
            )
            .await?;
        while let Some(ev) = next_event(&mut rx, Duration::from_secs(2)).await {
            if has_id(&ev, probe) {
                break 'ready;
            }
        }
    }

    // The coordinator's part: persist every delivered position, as a sink
    // acknowledgement does. A captured row here is a test failure.
    let source_id = src.id.clone();
    let store = Arc::clone(&ckpt);
    let captured = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen = Arc::clone(&captured);
    let drain = tokio::spawn(async move {
        while let Some(item) = rx.recv().await {
            let checkpoint = match item {
                SourceItem::Boundary { boundary } => boundary.checkpoint,
                SourceItem::TxCommit { boundary, .. } => boundary.checkpoint,
                SourceItem::Event(_) => {
                    seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    continue;
                }
                _ => continue,
            };
            if store
                .put_raw(&source_id, checkpoint.as_bytes())
                .await
                .is_err()
            {
                return;
            }
        }
    });

    let slot = |column: &str| {
        format!(
            "SELECT {column}::text FROM pg_replication_slots \
             WHERE slot_name = 'slot_idle_slot'"
        )
    };
    let start_restart = query_lsn(&admin, &slot("restart_lsn"))
        .await?
        .expect("restart_lsn");

    // Other WAL only: the captured table gets no writes.
    let fill = format!(
        "SELECT g, repeat('x', 1000) FROM generate_series(1, {OTHER_WAL_ROWS}) g"
    );
    client
        .batch_execute(&format!("INSERT INTO audit {fill}"))
        .await?;
    other
        .batch_execute(&format!("INSERT INTO busy {fill}"))
        .await?;
    let end_of_writes = query_lsn(&admin, "SELECT pg_current_wal_lsn()::text")
        .await?
        .expect("wal position");
    let written = end_of_writes - start_restart;
    assert!(
        written > 2 * RETAINED_BOUND as u64,
        "the other writes made only {written} bytes of WAL"
    );

    // Within a few idle-checkpoint intervals, the slot confirms past the
    // other writes, and its restart position follows. A CHECKPOINT logs the
    // running transactions that let restart_lsn move.
    let deadline = Instant::now() + Duration::from_secs(90);
    loop {
        admin.batch_execute("CHECKPOINT").await?;
        let confirmed = query_lsn(&admin, &slot("confirmed_flush_lsn")).await?;
        let retained: i64 = admin
            .query_one(
                "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint \
                 FROM pg_replication_slots WHERE slot_name = 'slot_idle_slot'",
                &[],
            )
            .await?
            .get(0);
        if confirmed.is_some_and(|c| c >= end_of_writes)
            && retained < RETAINED_BOUND
        {
            info!(
                written_wal_bytes = written,
                retained_wal_bytes = retained,
                "✓ the slot moved forward while the captured tables were idle"
            );
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the slot did not move past the other writes within 90 s \
             (retained {retained} bytes of {written}): {}",
            slot_diagnostics(&admin, "slot_idle_slot").await
        );
        sleep(Duration::from_secs(2)).await;
    }
    assert_eq!(
        captured.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "rows of tables that are not captured were delivered"
    );

    handle.stop();
    let _ = timeout(Duration::from_secs(5), handle.join()).await;
    drain.abort();
    admin
        .batch_execute("SELECT pg_drop_replication_slot('slot_idle_slot')")
        .await
        .ok();
    pg_drop_db(&other_db).await;
    pg_drop_db(&db).await;
    Ok(())
}
