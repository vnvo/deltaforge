//! PostgreSQL snapshot integration tests.
//!
//! Run with:
//! cargo test -p sources --test postgres_snapshot_e2e -- --include-ignored --nocapture --test-threads=1

use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use checkpoints::{CheckpointStore, MemCheckpointStore};
use deltaforge_config::{SnapshotCfg, SnapshotMode, SnapshotStrategy};
use deltaforge_core::{Event, Op, Source, SourceItem};

mod test_common;
use test_common::{
    TEST_SINK, acked_channel, committing_channel, pg_admin_dsn, pg_drop_db,
    pg_setup, snapshot_state,
};

use ctor::dtor;

use sources::postgres::PostgresSource;
use sources::postgres::postgres_snapshot::progress_key;
use sources::snapshot_generation::PersistedLineage;
use sources::snapshot_queue::{QueueStore, Stored};

#[dtor]
fn cleanup() {
    if let Some((c, _)) = test_common::PG_CONTAINER.get() {
        std::process::Command::new("docker")
            .args(["rm", "-f", c.id()])
            .output()
            .ok();
    }
}

// ============================================================================
// Helpers
// ============================================================================

/// The point-in-time strategy (one read view at the slot's consistent point): the
/// tests below that do not name a strategy test it.
fn initial_cfg() -> SnapshotCfg {
    SnapshotCfg {
        mode: SnapshotMode::Initial,
        strategy: SnapshotStrategy::PointInTime,
        ..Default::default()
    }
}

/// A source over every table of `db` matching `tables`, publishing all of
/// them (the publication is created here).
async fn pg_source(
    db: &str,
    client: &tokio_postgres::Client,
    id: &str,
    tables: &[&str],
    cfg: SnapshotCfg,
    backend: storage::ArcStorageBackend,
) -> Result<PostgresSource> {
    sources::postgres::postgres_publication::fixtures::recreate_registered(
        client,
        &format!("pub_{id}"),
        &[],
    )
    .await?;
    Ok(PostgresSource {
        max_message_size: None,
        activation_capture_concurrency: 0,
        max_stream_relations: deltaforge_config::DEFAULT_MAX_STREAM_RELATIONS,
        idle_checkpoint_secs: deltaforge_config::DEFAULT_IDLE_CHECKPOINT_SECS,
        id: id.into(),
        dsn: pg_admin_dsn(db).await.into(),
        slot: format!("slot_{id}"),
        publication: format!("pub_{id}"),
        tables: tables.iter().map(|t| t.to_string()).collect(),
        tenant: "acme".into(),
        pipeline: "test".into(),
        registry: test_common::make_registry().await,
        registry_scope: sources::registry_scope::SharedRegistryScope::default(),
        backend,
        outbox_prefixes: common::AllowList::default(),
        snapshot_cfg: cfg,
        on_schema_drift: deltaforge_config::OnSchemaDrift::Adapt,
        table_options: Default::default(),
        rotation: None,
        snapshot_cohort: Default::default(),
        type_mapping: deltaforge_core::TypeMapping::V2,
    })
}

/// One run of `src`: snapshot rows until `want` arrived (or the source
/// ends), then, when `complete`, until the generation is completed; then
/// stop. Returns the rows and the run's error (a stop is none).
async fn run_until(
    src: &PostgresSource,
    ckpt: &Arc<dyn CheckpointStore>,
    want: usize,
    complete: bool,
) -> Result<(Vec<Event>, Option<String>)> {
    let (tx, mut rx) = acked_channel(src, ckpt, &src.id, 4096);
    let handle = src.run(tx, Arc::clone(ckpt)).await;
    let mut reads = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
    while reads.len() < want {
        match tokio::time::timeout_at(deadline, rx.recv()).await {
            Ok(Some(SourceItem::Event(ev))) if ev.op == Op::Read => {
                reads.push(*ev)
            }
            Ok(Some(_)) => continue,
            _ => break,
        }
    }
    if complete {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        while snapshot_state(&src.backend, &src.id).await.map(|s| s.0)
            != Some("completed".into())
            && tokio::time::Instant::now() < deadline
            && !handle.join.is_finished()
        {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    handle.stop();
    // Stopping a running source ends it with `Cancelled`: not a failure.
    let err = handle
        .join()
        .await
        .err()
        .map(|e| format!("{e:#}"))
        .filter(|e| e != "operation cancelled");
    Ok((reads, err))
}

async fn drop_slot(client: &tokio_postgres::Client, src: &PostgresSource) {
    client
        .execute("SELECT pg_drop_replication_slot($1)", &[&src.slot])
        .await
        .ok();
}

fn ids(events: &[Event]) -> std::collections::HashSet<i64> {
    events
        .iter()
        .filter_map(|e| {
            let v = test_common::row_view(e.after.as_ref()?).get("id")?.clone();
            v.as_i64()
                .or_else(|| v.as_str().and_then(|x| x.parse().ok()))
        })
        .collect()
}

// ============================================================================
// Tests
// ============================================================================

/// Basic integer PK table — all rows arrive as Op::Read with correct
/// payloads, and the generation completes once the sink acknowledged its
/// terminal barrier: the sink's checkpoint is the completing position at
/// exactly the recorded anchor and its continuity stamp.
#[tokio::test]
#[ignore = "requires docker"]
async fn pg_snapshot_captures_all_rows_integer_pk() -> Result<()> {
    let _probe = PROBED_RUN.read().await;
    let (db, client) = pg_setup("snap_basic").await?;

    client
        .execute(
            "CREATE TABLE orders (id BIGSERIAL PRIMARY KEY, sku TEXT NOT NULL, qty INT)",
            &[],
        )
        .await?;

    for i in 1..=500i64 {
        client
            .execute(
                "INSERT INTO orders (sku, qty) VALUES ($1, $2)",
                &[&format!("sku-{i}"), &(i as i32)],
            )
            .await?;
    }

    let backend = test_common::make_storage_backend().await;
    let src = pg_source(
        &db,
        &client,
        "snap_basic",
        &["public.orders"],
        initial_cfg(),
        backend.clone(),
    )
    .await?;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let (events, err) = run_until(&src, &ckpt, 500, true).await?;
    assert!(err.is_none(), "{err:?}");
    assert_eq!(events.len(), 500);

    let first = &events[0];
    assert!(first.before.is_none());
    let after = first.after.as_ref().unwrap();
    assert!(after.get("id").is_some());
    assert!(after.get("sku").is_some());
    assert_eq!(first.source.snapshot.as_deref(), Some("true"));
    assert!(
        events
            .iter()
            .all(|e| e.source.position.snapshot_generation == Some(1))
    );
    // Every row names the registered schema version it was read with.
    let version = (first.schema_version.clone(), first.schema_sequence);
    assert!(version.0.is_some() && version.1.is_some(), "{version:?}");
    assert!(
        events
            .iter()
            .all(|e| (e.schema_version.clone(), e.schema_sequence) == version)
    );

    // Completed over the frozen cohort, with the acknowledging sink.
    let Some(Stored::Current { control, .. }) =
        QueueStore::new(backend, &src.id).read().await?
    else {
        panic!("a control record");
    };
    assert_eq!(
        serde_json::to_value(control.state)?,
        serde_json::json!("completed")
    );
    let completion = control.completion.clone().expect("completion");
    assert_eq!(completion.acks, [TEST_SINK]);
    let anchor = match control.anchor.clone().expect("anchor") {
        sources::snapshot_queue::EngineAnchor::Postgres {
            lsn,
            timeline,
            chain,
            transition,
        } => {
            assert!(
                timeline.is_some() && chain.is_some() && transition.is_some(),
                "the anchor carries its continuity stamp"
            );
            (lsn, timeline, chain, transition)
        }
        other => panic!("{other:?}"),
    };
    let sink: serde_json::Value = serde_json::from_slice(
        &ckpt
            .get_raw(&format!("{}::sink::{TEST_SINK}", src.id))
            .await?
            .expect("the sink's checkpoint"),
    )?;
    assert_eq!(sink["lsn"], anchor.0.as_str());
    assert_eq!(sink["timeline"], serde_json::json!(anchor.1));
    assert_eq!(sink["chain"], serde_json::json!(anchor.2));
    assert_eq!(sink["transition"], serde_json::json!(anchor.3));
    assert_eq!(sink["snapshot_completed"], 1);
    assert_eq!(sink["snapshot_chain"], control.snapshot_chain.as_str());

    drop_slot(&client, &src).await;
    pg_drop_db(&db).await;
    Ok(())
}

/// Multiple tables snapshotted concurrently — all rows from all tables received.
#[tokio::test]
#[ignore = "requires docker"]
async fn pg_snapshot_parallel_tables() -> Result<()> {
    let _probe = PROBED_RUN.read().await;
    let (db, client) = pg_setup("snap_parallel").await?;

    for table in ["users", "products", "orders"] {
        client
            .execute(
                &format!(
                    "CREATE TABLE {table} (id BIGSERIAL PRIMARY KEY, name TEXT)"
                ),
                &[],
            )
            .await?;
        for i in 1..=100i64 {
            client
                .execute(
                    &format!("INSERT INTO {table} (name) VALUES ($1)"),
                    &[&format!("{table}-{i}")],
                )
                .await?;
        }
    }

    let src = pg_source(
        &db,
        &client,
        "snap_parallel",
        &["public.*"],
        SnapshotCfg {
            max_parallel_tables: 3,
            ..initial_cfg()
        },
        test_common::make_storage_backend().await,
    )
    .await?;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let (events, err) = run_until(&src, &ckpt, 300, true).await?;
    assert!(err.is_none(), "{err:?}");
    assert_eq!(events.len(), 300, "100 rows × 3 tables");

    drop_slot(&client, &src).await;
    pg_drop_db(&db).await;
    Ok(())
}

/// Sessions opened on `db` so far (every backend that ended is counted).
async fn sessions(client: &tokio_postgres::Client, db: &str) -> Result<i64> {
    tokio::time::sleep(Duration::from_millis(1500)).await;
    client
        .batch_execute("SELECT pg_stat_clear_snapshot()")
        .await?;
    Ok(client
        .query_one(
            "SELECT sessions FROM pg_stat_database WHERE datname = $1",
            &[&db],
        )
        .await?
        .get(0))
}

/// The copy reads each table on a connection its worker keeps: the number
/// of connections opened is bounded by the workers, not by the tables (one
/// per table runs out of client ports at tens of thousands of tables).
#[tokio::test]
#[ignore = "requires docker"]
async fn pg_snapshot_connections_do_not_grow_with_the_tables() -> Result<()> {
    let _probe = PROBED_RUN.read().await;
    let (db, client) = pg_setup("snap_conns").await?;
    const TABLES: usize = 80;
    let mut ddl = String::new();
    for t in 0..TABLES {
        ddl.push_str(&format!(
            "CREATE TABLE t{t} (id BIGINT PRIMARY KEY, v TEXT); \
             INSERT INTO t{t} SELECT g, 'v' FROM generate_series(1, 5) g;"
        ));
    }
    client.batch_execute(&ddl).await?;

    let src = pg_source(
        &db,
        &client,
        "snap_conns",
        &["public.*"],
        SnapshotCfg {
            max_parallel_tables: 2,
            ..initial_cfg()
        },
        test_common::make_storage_backend().await,
    )
    .await?;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let before = sessions(&client, &db).await?;
    let (events, err) = run_until(&src, &ckpt, TABLES * 5, true).await?;
    assert!(err.is_none(), "{err:?}");
    assert_eq!(events.len(), TABLES * 5);
    let opened = sessions(&client, &db).await? - before;
    assert!(
        opened < 30,
        "{opened} sessions opened to copy {TABLES} tables on 2 workers"
    );

    drop_slot(&client, &src).await;
    pg_drop_db(&db).await;
    Ok(())
}

/// A table is read by its rows, not by the span of its keys: keys far apart,
/// down to the smallest and up to the largest of their type, are each read
/// once, in chunks of two rows, by one reader and by parallel readers.
#[tokio::test]
#[ignore = "requires docker"]
async fn pg_snapshot_reads_sparse_keys_by_rows() -> Result<()> {
    let _probe = PROBED_RUN.read().await;
    let (db, client) = pg_setup("snap_sparse").await?;
    let wide: Vec<i64> =
        vec![i64::MIN, -1, 0, 1, 1_000_000_000_000_000_000, i64::MAX];
    let narrow: Vec<i64> = vec![i32::MIN as i64, 0, i32::MAX as i64];
    // Enough rows for the parallel readers (more than four chunks), spread
    // over the whole key space.
    let spread: Vec<i64> = (-10..10i64)
        .map(|k| k * (i64::MAX / 10))
        .chain([i64::MIN, i64::MAX])
        .collect();
    for (table, ty, keys) in [
        ("wide", "BIGINT", &wide),
        ("narrow", "INTEGER", &narrow),
        ("spread", "BIGINT", &spread),
    ] {
        client
            .execute(
                &format!("CREATE TABLE {table} (id {ty} PRIMARY KEY, v TEXT)"),
                &[],
            )
            .await?;
        for k in keys {
            client
                .execute(&format!("INSERT INTO {table} VALUES ({k}, 'x')"), &[])
                .await?;
        }
    }
    client.execute("ANALYZE", &[]).await?;
    let total = wide.len() + narrow.len() + spread.len();

    for (id, parallel) in [("sparse_seq", false), ("sparse_par", true)] {
        let src = pg_source(
            &db,
            &client,
            id,
            &["public.*"],
            SnapshotCfg {
                chunk_size: 2,
                intra_table_parallel: parallel,
                max_parallel_chunks: 4,
                ..initial_cfg()
            },
            test_common::make_storage_backend().await,
        )
        .await?;
        let ckpt: Arc<dyn CheckpointStore> =
            Arc::new(MemCheckpointStore::new()?);
        let (events, err) = run_until(&src, &ckpt, total, true).await?;
        assert!(err.is_none(), "{id}: {err:?}");
        assert_eq!(events.len(), total, "{id}: every row once");
        for (table, keys) in
            [("wide", &wide), ("narrow", &narrow), ("spread", &spread)]
        {
            let of_table: Vec<Event> = events
                .iter()
                .filter(|e| e.source.table == table)
                .cloned()
                .collect();
            assert_eq!(
                ids(&of_table),
                keys.iter().copied().collect(),
                "{id}: {table}"
            );
        }
        drop_slot(&client, &src).await;
    }

    pg_drop_db(&db).await;
    Ok(())
}

/// A generation lives and dies with its read view: an interrupted
/// generation is never resumed. The next start replaces it with the next
/// generation of the same chain, which copies every table again.
#[tokio::test]
#[ignore = "requires docker"]
async fn an_interrupted_generation_is_replaced_and_copied_in_full() -> Result<()>
{
    let _probe = PROBED_RUN.read().await;
    let (db, client) = pg_setup("snap_replace").await?;

    for table in ["t1", "t2"] {
        client
            .execute(
                &format!(
                    "CREATE TABLE {table} (id BIGSERIAL PRIMARY KEY, v INT)"
                ),
                &[],
            )
            .await?;
        for i in 1..=50i64 {
            client
                .execute(
                    &format!("INSERT INTO {table} (v) VALUES ($1)"),
                    &[&(i as i32)],
                )
                .await?;
        }
    }

    let backend = test_common::make_storage_backend().await;
    let cfg = SnapshotCfg {
        max_parallel_tables: 1,
        chunk_size: 10,
        ..initial_cfg()
    };
    let src = pg_source(
        &db,
        &client,
        "snap_replace",
        &["public.t*"],
        cfg,
        backend.clone(),
    )
    .await?;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);

    // Interrupted after some rows of generation 1.
    let (first, err) = run_until(&src, &ckpt, 20, false).await?;
    assert!(err.is_none(), "{err:?}");
    assert!(first.len() >= 20);
    let interrupted = snapshot_state(&backend, &src.id).await;
    assert_ne!(
        interrupted.as_ref().map(|s| s.0.as_str()),
        Some("completed"),
        "{interrupted:?}"
    );

    // The next start: generation 2, every row again, then completed.
    let (second, err) = run_until(&src, &ckpt, 100, true).await?;
    assert!(err.is_none(), "{err:?}");
    assert_eq!(second.len(), 100, "both tables in full");
    assert!(
        second
            .iter()
            .all(|e| e.source.position.snapshot_generation == Some(2)),
        "the replacing generation"
    );
    assert_eq!(
        snapshot_state(&backend, &src.id).await,
        Some(("completed".into(), 2))
    );

    drop_slot(&client, &src).await;
    pg_drop_db(&db).await;
    Ok(())
}

/// The key of a row event (`after`, else `before` for a delete).
fn row_id(e: &Event) -> Option<i64> {
    let v = test_common::row_view(e.after.as_ref().or(e.before.as_ref())?)
        .get("id")?
        .clone();
    v.as_i64()
        .or_else(|| v.as_str().and_then(|x| x.parse().ok()))
}

/// Apply `events` in order to `held`, the keys a sink holds.
fn apply(held: &mut std::collections::BTreeSet<i64>, events: &[Event]) {
    for e in events {
        let Some(id) = row_id(e) else { continue };
        match e.op {
            Op::Delete => {
                held.remove(&id);
            }
            Op::Truncate => {}
            _ => {
                held.insert(id);
            }
        }
    }
}

fn deleted(events: &[Event], id: i64) -> Option<usize> {
    events
        .iter()
        .position(|e| e.op == Op::Delete && row_id(e) == Some(id))
}

/// One run of `src` until `until` holds over its events (or `wait`
/// passed), its sink committing only barriers (`acked`) or every
/// boundary; returns the events and the run's error (a stop is none).
async fn run_collect(
    src: &PostgresSource,
    ckpt: &Arc<dyn CheckpointStore>,
    acked: bool,
    wait: Duration,
    until: impl Fn(&[Event]) -> bool,
) -> (Vec<Event>, Option<String>) {
    let (tx, mut rx) = if acked {
        acked_channel(src, ckpt, &src.id, 4096)
    } else {
        committing_channel(src, ckpt, &src.id, 4096)
    };
    let handle = src.run(tx, Arc::clone(ckpt)).await;
    let mut events = Vec::new();
    let deadline = tokio::time::Instant::now() + wait;
    while !until(&events) {
        match tokio::time::timeout_at(deadline, rx.recv()).await {
            Ok(Some(SourceItem::Event(ev))) => events.push(*ev),
            Ok(Some(_)) => continue,
            _ => break,
        }
    }
    handle.stop();
    let err = handle
        .join()
        .await
        .err()
        .map(|e| format!("{e:#}"))
        .filter(|e| e != "operation cancelled");
    (events, err)
}

async fn source_ids(client: &tokio_postgres::Client) -> Vec<i64> {
    client
        .query("SELECT id FROM t ORDER BY id", &[])
        .await
        .unwrap()
        .iter()
        .map(|r| r.get::<_, i64>(0))
        .collect()
}

async fn floor_table(client: &tokio_postgres::Client, rows: i64) -> Result<()> {
    client
        .execute("CREATE TABLE t (id BIGINT PRIMARY KEY, v INT)", &[])
        .await?;
    for i in 1..=rows {
        client
            .execute("INSERT INTO t VALUES ($1, 0)", &[&i])
            .await?;
    }
    Ok(())
}

/// An interrupted point-in-time generation's replacement keeps the slot and
/// starts its stream where its sinks are (the interrupted generation's
/// anchor): a row the sinks took from the first copy and the source deleted
/// after the interruption is not in the new copy, and its delete arrives
/// after it. The sinks end with exactly the source's rows.
#[tokio::test]
#[ignore = "requires docker"]
async fn pg_a_replaced_generation_delivers_deletes_since_the_sinks_position()
-> Result<()> {
    let _probe = PROBED_RUN.read().await;
    let (db, client) = pg_setup("snap_floor").await?;
    floor_table(&client, 6).await?;
    let backend = test_common::make_storage_backend().await;
    let cfg = SnapshotCfg {
        max_parallel_tables: 1,
        chunk_size: 1,
        ..initial_cfg()
    };
    let src =
        pg_source(&db, &client, "snap_floor", &["public.t"], cfg, backend)
            .await?;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let mut held = std::collections::BTreeSet::new();

    let (first, err) =
        run_collect(&src, &ckpt, true, Duration::from_secs(60), |e| {
            e.iter().filter(|x| x.op == Op::Read).count() >= 3
        })
        .await;
    assert!(err.is_none(), "{err:?}");
    apply(&mut held, &first);
    let first_rows: Vec<i64> = held.iter().copied().collect();
    assert!(first_rows.len() >= 3, "{first_rows:?}");
    assert_ne!(
        snapshot_state(&src.backend, &src.id).await.map(|s| s.0),
        Some("completed".into())
    );

    let gone = first_rows[..2].to_vec();
    for id in &gone {
        client.execute("DELETE FROM t WHERE id = $1", &[id]).await?;
    }
    client.execute("INSERT INTO t VALUES (99, 1)", &[]).await?;

    let (second, err) =
        run_collect(&src, &ckpt, true, Duration::from_secs(90), |e| {
            gone.iter().all(|id| deleted(e, *id).is_some())
        })
        .await;
    assert!(err.is_none(), "{err:?}");
    let last_read = second.iter().rposition(|e| e.op == Op::Read);
    for id in &gone {
        let at = deleted(&second, *id);
        assert!(at.is_some(), "the delete of {id} arrives");
        assert!(at > last_read, "after the copy");
    }
    apply(&mut held, &second);
    assert_eq!(
        held.into_iter().collect::<Vec<_>>(),
        source_ids(&client).await,
        "the sink ends with the source's rows"
    );
    drop_slot(&client, &src).await;
    pg_drop_db(&db).await;
    Ok(())
}

/// When a run's collection stops.
type Until = Box<dyn Fn(&[Event]) -> bool>;

/// The reads of `table` in `events`, by generation.
fn reads_of(events: &[Event], table: &str) -> Vec<Option<u64>> {
    events
        .iter()
        .filter(|e| e.op == Op::Read && e.source.table == table)
        .map(|e| e.source.position.snapshot_generation)
        .collect()
}

/// An interrupted point-in-time generation's replacement carries the tables
/// its sinks received whole and reads only the rest, a table a worker was
/// in included; a second interruption carries what both generations
/// delivered. Changes made while stopped, to a carried table too, arrive by
/// the stream from the sinks' position, and the sink ends with exactly the
/// source's rows. The sink commits every boundary as the test reads it
/// (channels of one: the source runs at most a few rows ahead), so each
/// interruption falls inside the table the test stops in.
#[tokio::test]
#[ignore = "requires docker"]
async fn pg_a_replacement_carries_the_tables_the_sinks_hold_whole() -> Result<()>
{
    let _probe = PROBED_RUN.read().await;
    const ROWS: usize = 20;
    let (db, client) = pg_setup("snap_carry").await?;
    for t in ["a", "b", "c"] {
        client
            .batch_execute(&format!(
                "CREATE TABLE {t} (id BIGINT PRIMARY KEY, v INT);
                 INSERT INTO {t} SELECT i, 0 FROM generate_series(1, {ROWS}) i;"
            ))
            .await?;
    }
    let backend = test_common::make_storage_backend().await;
    let cfg = SnapshotCfg {
        max_parallel_tables: 1,
        chunk_size: 1,
        ..initial_cfg()
    };
    let src = pg_source(
        &db,
        &client,
        "snap_carry",
        &["public.a", "public.b", "public.c"],
        cfg,
        backend.clone(),
    )
    .await?;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let run = |until: Until| {
        let (src, ckpt) = (src.clone(), Arc::clone(&ckpt));
        async move {
            let (tx, mut rx) = committing_channel(&src, &ckpt, &src.id, 1);
            let handle = src.run(tx, Arc::clone(&ckpt)).await;
            let mut events = Vec::new();
            let deadline =
                tokio::time::Instant::now() + Duration::from_secs(90);
            while !until(&events) {
                match tokio::time::timeout_at(deadline, rx.recv()).await {
                    Ok(Some(SourceItem::Event(ev))) => events.push(*ev),
                    Ok(Some(_)) => continue,
                    _ => break,
                }
            }
            handle.stop();
            let err = handle
                .join()
                .await
                .err()
                .map(|e| format!("{e:#}"))
                .filter(|e| e != "operation cancelled");
            assert!(err.is_none(), "{err:?}");
            events
        }
    };
    let first_of = |table: &'static str| -> Until {
        Box::new(move |e: &[Event]| !reads_of(e, table).is_empty())
    };
    let key = |e: &Event| Some((e.source.table.clone(), row_id(e)?));
    let mut held = std::collections::BTreeSet::new();
    let mut apply_rows = |events: &[Event]| {
        for e in events {
            let Some(k) = key(e) else { continue };
            match e.op {
                Op::Delete => {
                    held.remove(&k);
                }
                Op::Truncate => {}
                _ => {
                    held.insert(k);
                }
            }
        }
    };

    // Generation 1 stops in `b`: the sink holds `a` whole.
    let events = run(first_of("b")).await;
    assert_eq!(reads_of(&events, "a"), [Some(1); ROWS]);
    apply_rows(&events);

    // While stopped, the source changes the table the sink holds.
    client
        .batch_execute(
            "DELETE FROM a WHERE id = 1; INSERT INTO a VALUES (99, 1);",
        )
        .await?;

    // Generation 2 carries `a`, copies `b` again whole, stops in `c`.
    let events = run(first_of("c")).await;
    assert!(reads_of(&events, "a").is_empty(), "a is carried");
    assert_eq!(reads_of(&events, "b"), [Some(2); ROWS]);
    apply_rows(&events);

    // Generation 3 carries `a` (carried by 2) and `b` (copied by 2).
    let events = run(Box::new(|e: &[Event]| {
        let seen = |op: Op, id| {
            e.iter().any(|x| {
                x.op == op && x.source.table == "a" && row_id(x) == Some(id)
            })
        };
        seen(Op::Delete, 1) && seen(Op::Create, 99)
    }))
    .await;
    assert!(reads_of(&events, "a").is_empty(), "a is carried again");
    assert!(reads_of(&events, "b").is_empty(), "b is carried");
    assert_eq!(reads_of(&events, "c"), [Some(3); ROWS]);
    apply_rows(&events);

    let mut source = std::collections::BTreeSet::new();
    for t in ["a", "b", "c"] {
        for r in client
            .query(&format!("SELECT id FROM {t} ORDER BY id"), &[])
            .await?
        {
            source.insert((t.to_string(), r.get::<_, i64>(0)));
        }
    }
    assert_eq!(held, source, "the sink ends with the source's rows");
    let queue = QueueStore::new(backend.clone(), &src.id);
    let Some(Stored::Current { control, .. }) = queue.read().await? else {
        panic!("a control record");
    };
    assert_eq!(control.generation, 3);
    assert_eq!(control.carry.map(|c| c.from), Some(2));
    assert!(!queue.has_items(1).await?, "only the current plan is kept");
    assert!(!queue.has_items(2).await?, "only the current plan is kept");
    drop_slot(&client, &src).await;
    pg_drop_db(&db).await;
    Ok(())
}

/// A table rewritten after the read view was exported (a table-rewriting
/// `ALTER TABLE`; PostgreSQL shows a rewritten table empty to an older
/// snapshot, and the stream never carries the rewrite's rows) stops the
/// generation before any row of it is read: the snapshot never completes
/// with the table empty. The next start reads it in a new view.
#[tokio::test]
#[ignore = "requires docker"]
async fn pg_a_table_rewritten_after_the_view_stops_the_generation() -> Result<()>
{
    let _probe = PROBED_RUN.write().await;
    const ROWS: usize = 5;
    let (db, client) = pg_setup("snap_rewrite").await?;
    for t in ["a", "b"] {
        client
            .batch_execute(&format!(
                "CREATE TABLE {t} (id BIGINT PRIMARY KEY, v INT);
                 INSERT INTO {t} SELECT i, i FROM generate_series(1, {ROWS}) i;"
            ))
            .await?;
    }
    let backend = test_common::make_storage_backend().await;
    let cfg = SnapshotCfg {
        max_parallel_tables: 1,
        chunk_size: 1,
        ..initial_cfg()
    };
    let src = pg_source(
        &db,
        &client,
        "snap_rewrite",
        &["public.a", "public.b"],
        cfg,
        backend.clone(),
    )
    .await?;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);

    // Generation 1: `b` is rewritten while the copy is in `a`.
    sources::snapshot_probe::reset();
    let (reached, release) = sources::snapshot_probe::hold_during_copy();
    let (tx, mut rx) = committing_channel(&src, &ckpt, &src.id, 4096);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;
    reached.notified().await;
    client
        .batch_execute("ALTER TABLE b ALTER COLUMN v TYPE BIGINT")
        .await?;
    release.notify_one();
    let mut events = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while let Ok(Some(item)) =
        tokio::time::timeout_at(deadline, rx.recv()).await
    {
        if let SourceItem::Event(ev) = item {
            events.push(*ev);
        }
    }
    handle.stop();
    let err = handle
        .join()
        .await
        .err()
        .map(|e| format!("{e:#}"))
        .filter(|e| e != "operation cancelled")
        .expect("the generation stops");
    assert!(
        err.contains("public.b") && err.contains("rewritten"),
        "{err}"
    );
    assert!(reads_of(&events, "b").is_empty(), "no row of b");
    assert_ne!(
        snapshot_state(&backend, "snap_rewrite")
            .await
            .map(|(state, _)| state)
            .as_deref(),
        Some("completed")
    );

    // The next start reads `b` whole in a new view.
    let (tx, mut rx) = committing_channel(&src, &ckpt, &src.id, 4096);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;
    let mut events = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while reads_of(&events, "b").len() < ROWS {
        match tokio::time::timeout_at(deadline, rx.recv()).await {
            Ok(Some(SourceItem::Event(ev))) => events.push(*ev),
            Ok(Some(_)) => continue,
            _ => break,
        }
    }
    handle.stop();
    let _ = handle.join().await;
    assert_eq!(reads_of(&events, "b"), [Some(2); ROWS]);
    drop_slot(&client, &src).await;
    pg_drop_db(&db).await;
    Ok(())
}

/// Mode `always` re-snapshots from where the sinks are: a delete made while
/// the pipeline was down arrives after the new copy.
#[tokio::test]
#[ignore = "requires docker"]
async fn pg_mode_always_delivers_deletes_made_while_stopped() -> Result<()> {
    let _probe = PROBED_RUN.read().await;
    let (db, client) = pg_setup("snap_floor_always").await?;
    floor_table(&client, 3).await?;
    let backend = test_common::make_storage_backend().await;
    let cfg = SnapshotCfg {
        mode: SnapshotMode::Always,
        ..initial_cfg()
    };
    let src = pg_source(
        &db,
        &client,
        "snap_floor_always",
        &["public.t"],
        cfg,
        backend,
    )
    .await?;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let mut held = std::collections::BTreeSet::new();

    // First run: the copy, then a streamed insert.
    let (writer_client, conn) = tokio_postgres::connect(
        &pg_admin_dsn(&db).await,
        tokio_postgres::NoTls,
    )
    .await?;
    tokio::spawn(conn);
    let writer = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(5)).await;
        writer_client
            .execute("INSERT INTO t VALUES (4, 1)", &[])
            .await
            .unwrap();
    });
    let (first, err) =
        run_collect(&src, &ckpt, false, Duration::from_secs(60), |e| {
            e.iter().any(|x| x.op == Op::Create && row_id(x) == Some(4))
        })
        .await;
    writer.await?;
    assert!(err.is_none(), "{err:?}");
    apply(&mut held, &first);
    assert_eq!(held.len(), 4, "{held:?}");

    // Stopped: rows deleted.
    client
        .execute("DELETE FROM t WHERE id IN (1, 4)", &[])
        .await?;

    let (second, err) =
        run_collect(&src, &ckpt, false, Duration::from_secs(90), |e| {
            [1, 4].iter().all(|id| deleted(e, *id).is_some())
        })
        .await;
    assert!(err.is_none(), "{err:?}");
    assert!(second.iter().any(|e| e.op == Op::Read), "re-snapshot");
    apply(&mut held, &second);
    assert_eq!(
        held.into_iter().collect::<Vec<_>>(),
        source_ids(&client).await,
        "the sink ends with the source's rows"
    );
    drop_slot(&client, &src).await;
    pg_drop_db(&db).await;
    Ok(())
}

/// The same with the online strategy: its replacement under mode `always`
/// keeps the slot and streams from the sinks' position.
#[tokio::test]
#[ignore = "requires docker"]
async fn pg_online_mode_always_delivers_deletes_made_while_stopped()
-> Result<()> {
    let _probe = PROBED_RUN.read().await;
    let (db, client) = pg_setup("snap_floor_online").await?;
    floor_table(&client, 6).await?;
    let backend = test_common::make_storage_backend().await;
    let cfg = SnapshotCfg {
        mode: SnapshotMode::Always,
        strategy: SnapshotStrategy::Online,
        chunk_size: 2,
        ..Default::default()
    };
    let src = pg_source(
        &db,
        &client,
        "snap_floor_online",
        &["public.t"],
        cfg,
        backend,
    )
    .await?;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let (first, err) = run_until(&src, &ckpt, 6, true).await?;
    assert!(err.is_none(), "{err:?}");
    assert_eq!(
        snapshot_state(&src.backend, &src.id).await,
        Some(("completed".into(), 1))
    );
    let mut held = std::collections::BTreeSet::new();
    apply(&mut held, &first);

    client
        .execute("DELETE FROM t WHERE id IN (2, 5)", &[])
        .await?;
    let (second, err) =
        run_collect(&src, &ckpt, true, Duration::from_secs(90), |e| {
            [2, 5].iter().all(|id| deleted(e, *id).is_some())
                && e.iter().filter(|x| x.op == Op::Read).count() >= 4
        })
        .await;
    assert!(err.is_none(), "{err:?}");
    apply(&mut held, &second);
    assert_eq!(
        held.into_iter().collect::<Vec<_>>(),
        source_ids(&client).await,
        "the sink ends with the source's rows"
    );
    drop_slot(&client, &src).await;
    pg_drop_db(&db).await;
    Ok(())
}

/// A replacement whose slot is gone cannot stream from its sinks'
/// position: blocked with `snapshot_anchor_unavailable` before any row
/// (a new slot would start after deletes the sinks never received).
#[tokio::test]
#[ignore = "requires docker"]
async fn pg_a_lost_slot_blocks_a_replacement_that_holds_the_sinks_position()
-> Result<()> {
    use deltaforge_core::incident::ReasonCode;
    let _probe = PROBED_RUN.read().await;
    let (db, client) = pg_setup("snap_floor_lost").await?;
    floor_table(&client, 6).await?;
    let backend = test_common::make_storage_backend().await;
    let cfg = SnapshotCfg {
        max_parallel_tables: 1,
        chunk_size: 1,
        ..initial_cfg()
    };
    let src = pg_source(
        &db,
        &client,
        "snap_floor_lost",
        &["public.t"],
        cfg,
        backend.clone(),
    )
    .await?;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let (_, err) =
        run_collect(&src, &ckpt, true, Duration::from_secs(60), |e| {
            e.iter().filter(|x| x.op == Op::Read).count() >= 3
        })
        .await;
    assert!(err.is_none(), "{err:?}");
    drop_slot(&client, &src).await;
    client.execute("DELETE FROM t WHERE id = 1", &[]).await?;

    let (refused, err) =
        run_collect(&src, &ckpt, true, Duration::from_secs(20), |_| false)
            .await;
    assert!(refused.iter().all(|e| e.op != Op::Read), "no row");
    assert!(err.is_some(), "the source stops");
    let Some(Stored::Current { control, .. }) =
        QueueStore::new(backend.clone(), &src.id).read().await?
    else {
        panic!("a control record");
    };
    assert_eq!(control.generation, 2);
    assert_eq!(
        control.blocked.as_ref().map(|b| b.reason.as_str()),
        Some("snapshot_anchor_unavailable")
    );
    let incidents =
        storage::adapters::incidents::IncidentStore::new(backend, "test");
    assert!(
        incidents
            .list()
            .await?
            .iter()
            .any(|r| r.reason_code == ReasonCode::SnapshotAnchorUnavailable)
    );
    pg_drop_db(&db).await;
    Ok(())
}

/// ctid fallback: UUID PK - all rows still captured.
#[tokio::test]
#[ignore = "requires docker"]
async fn pg_snapshot_ctid_fallback_for_uuid_pk() -> Result<()> {
    let _probe = PROBED_RUN.read().await;
    let (db, client) = pg_setup("snap_ctid").await?;

    client
        .execute(
            "CREATE TABLE events (id UUID DEFAULT gen_random_uuid() PRIMARY KEY, payload TEXT)",
            &[],
        )
        .await?;
    for i in 1..=200i64 {
        client
            .execute(
                "INSERT INTO events (payload) VALUES ($1)",
                &[&format!("p-{i}")],
            )
            .await?;
    }

    let src = pg_source(
        &db,
        &client,
        "snap_ctid",
        &["public.events"],
        initial_cfg(),
        test_common::make_storage_backend().await,
    )
    .await?;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let (events, err) = run_until(&src, &ckpt, 200, true).await?;
    assert!(err.is_none(), "{err:?}");
    assert_eq!(events.len(), 200);

    drop_slot(&client, &src).await;
    pg_drop_db(&db).await;
    Ok(())
}

/// After a completed generation a restart streams: no row is copied again,
/// and a change made since arrives through the stream.
#[tokio::test]
#[ignore = "requires docker"]
async fn a_restart_after_completion_streams_without_copying() -> Result<()> {
    let _probe = PROBED_RUN.read().await;
    let (db, client) = pg_setup("snap_restart").await?;
    client
        .execute("CREATE TABLE t (id BIGSERIAL PRIMARY KEY, v INT)", &[])
        .await?;
    for _ in 1..=10i64 {
        client.execute("INSERT INTO t (v) VALUES (1)", &[]).await?;
    }

    let backend = test_common::make_storage_backend().await;
    let src = pg_source(
        &db,
        &client,
        "snap_restart",
        &["public.t"],
        initial_cfg(),
        backend.clone(),
    )
    .await?;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let (events, err) = run_until(&src, &ckpt, 10, true).await?;
    assert!(err.is_none(), "{err:?}");
    assert_eq!(events.len(), 10);
    assert_eq!(
        snapshot_state(&backend, &src.id).await,
        Some(("completed".into(), 1))
    );

    let (tx, mut rx) = acked_channel(&src, &ckpt, &src.id, 256);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;
    tokio::time::timeout(Duration::from_secs(30), handle.ready.wait())
        .await
        .expect("streaming");
    client.execute("INSERT INTO t (v) VALUES (2)", &[]).await?;
    let mut changes = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while changes.is_empty() {
        match tokio::time::timeout_at(deadline, rx.recv()).await {
            Ok(Some(SourceItem::Event(ev))) => {
                assert_ne!(ev.op, Op::Read, "no row is copied again");
                changes.push(*ev);
            }
            Ok(Some(_)) => continue,
            _ => break,
        }
    }
    handle.stop();
    let _ = handle.join().await;
    assert_eq!(changes.len(), 1);
    assert_eq!(changes[0].op, Op::Create);
    assert_eq!(
        snapshot_state(&backend, &src.id).await,
        Some(("completed".into(), 1)),
        "no new generation"
    );

    drop_slot(&client, &src).await;
    pg_drop_db(&db).await;
    Ok(())
}

/// A crash at the earliest point a generation can complete - right after the
/// sink acknowledged its terminal barrier, before this process recorded
/// anything more: the restart completes it without copying again and
/// streams on.
#[tokio::test]
#[ignore = "requires docker"]
async fn a_crash_after_the_terminal_acknowledgement_completes_without_copying()
-> Result<()> {
    use sources::snapshot_probe;
    let _probe = PROBED_RUN.write().await;
    let (db, client) = pg_setup("snap_term").await?;
    client
        .execute("CREATE TABLE t (id BIGSERIAL PRIMARY KEY, v INT)", &[])
        .await?;
    for _ in 1..=5i64 {
        client.execute("INSERT INTO t (v) VALUES (1)", &[]).await?;
    }
    let backend = test_common::make_storage_backend().await;
    let src = pg_source(
        &db,
        &client,
        "snap_term",
        &["public.t"],
        initial_cfg(),
        backend.clone(),
    )
    .await?;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let (reached, _release) = snapshot_probe::hold_after_terminal();
    let (tx, _rx) = acked_channel(&src, &ckpt, &src.id, 256);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;
    tokio::time::timeout(Duration::from_secs(120), reached.notified())
        .await
        .expect("the terminal barrier is sent");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while !ckpt
        .get_raw(&format!("{}::sink::{TEST_SINK}", src.id))
        .await?
        .and_then(|b| serde_json::from_slice::<serde_json::Value>(&b).ok())
        .is_some_and(|v| v.get("snapshot_completed").is_some())
    {
        assert!(tokio::time::Instant::now() < deadline, "never acknowledged");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    handle.join.abort();
    let _ = handle.join.await;
    assert_eq!(
        snapshot_state(&backend, &src.id).await,
        Some(("rows_produced".into(), 1))
    );

    let (tx, mut rx) = acked_channel(&src, &ckpt, &src.id, 256);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;
    tokio::time::timeout(Duration::from_secs(60), handle.ready.wait())
        .await
        .expect("streaming");
    client.execute("INSERT INTO t (v) VALUES (2)", &[]).await?;
    let mut events = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while !events.iter().any(|e: &Event| e.op == Op::Create) {
        match tokio::time::timeout_at(deadline, rx.recv()).await {
            Ok(Some(SourceItem::Event(ev))) => events.push(*ev),
            Ok(Some(_)) => continue,
            _ => break,
        }
    }
    handle.stop();
    let _ = handle.join().await;
    assert!(
        events.iter().all(|e| e.op != Op::Read),
        "nothing copied again"
    );
    assert!(events.iter().any(|e| e.op == Op::Create), "streams");
    assert_eq!(
        snapshot_state(&backend, &src.id).await,
        Some(("completed".into(), 1))
    );
    drop_slot(&client, &src).await;
    pg_drop_db(&db).await;
    Ok(())
}

/// PG-A-lite seam: the generation anchors at the slot's consistent point C,
/// so no pre-anchor row is lost, and rows committed in (C, snapshot-export]
/// appear in BOTH the snapshot and the stream from C - a bounded
/// at-least-once overlap (NOT exactly-once).
#[tokio::test]
#[ignore = "requires docker"]
async fn pg_snapshot_anchor_zero_loss_bounded_overlap() -> Result<()> {
    use sources::snapshot_probe;
    let _probe = PROBED_RUN.write().await;
    let (db, client) = pg_setup("snap_anchor").await?;
    client
        .execute("CREATE TABLE orders (id BIGINT PRIMARY KEY, tag TEXT)", &[])
        .await?;

    // Baseline: committed BEFORE the anchor.
    for i in 1..=50i64 {
        client
            .execute("INSERT INTO orders (id, tag) VALUES ($1, 'base')", &[&i])
            .await?;
    }

    let backend = test_common::make_storage_backend().await;
    let src = pg_source(
        &db,
        &client,
        "snap_anchor",
        &["public.orders"],
        initial_cfg(),
        backend.clone(),
    )
    .await?;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    snapshot_probe::reset();
    let (reached, release) = snapshot_probe::hold_before_anchor();
    let (tx, mut rx) = acked_channel(&src, &ckpt, &src.id, 4096);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;
    // The slot anchor C is taken; the read view is not exported yet.
    reached.notified().await;
    for i in 1000..=1049i64 {
        client
            .execute(
                "INSERT INTO orders (id, tag) VALUES ($1, 'during')",
                &[&i],
            )
            .await?;
    }
    release.notify_one();
    let mut s_events = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while s_events.len() < 100 {
        match tokio::time::timeout_at(deadline, rx.recv()).await {
            Ok(Some(SourceItem::Event(ev))) if ev.op == Op::Read => {
                s_events.push(*ev)
            }
            Ok(Some(_)) => continue,
            _ => break,
        }
    }
    handle.stop();
    let _ = handle.join().await;
    let s = ids(&s_events);

    let a: std::collections::HashSet<i64> = client
        .query("SELECT id FROM orders", &[])
        .await?
        .iter()
        .map(|r| r.get::<_, i64>(0))
        .collect();

    // 1. No pre-anchor loss: every baseline id is in the snapshot.
    for i in 1..=50i64 {
        assert!(s.contains(&i), "baseline id {i} lost from snapshot");
    }
    // 2. No loss overall: anything committed but absent from the snapshot must have
    //    been committed after the anchor C (id >= 1000), so CDC from C delivers it.
    let missing: Vec<i64> = a.difference(&s).copied().collect();
    assert!(
        missing.iter().all(|id| *id >= 1000),
        "pre-anchor rows lost (missing from snapshot, not after C): {missing:?}"
    );
    // 3. Bounded at-least-once overlap: post-anchor rows that also appear in the
    //    snapshot. They are duplicated across snapshot + CDC - explicitly NOT
    //    exactly-once.
    let overlap = (1000..=1049i64).filter(|id| s.contains(id)).count();
    assert_eq!(
        overlap, 50,
        "expected all 50 post-anchor rows to overlap into the snapshot; got {overlap}"
    );
    eprintln!(
        "PG-A-lite: 50 baseline rows preserved (zero loss); measured at-least-once \
         overlap = {overlap} rows committed in (C, snapshot] present in both \
         snapshot and CDC range."
    );

    drop_slot(&client, &src).await;
    pg_drop_db(&db).await;
    Ok(())
}

// ============================================================================
// Paged discovery and preparation: structural shape
// ============================================================================

/// One snapshot start over `n` tables matching `public.pgt*` (plus tables
/// it does not match), with discovery pages of 10 and 3 parallel tables;
/// returns its structural shape.
async fn snapshot_shape(
    n: usize,
) -> Result<sources::snapshot_probe::SnapshotShape> {
    let run = snapshot_with_ddl(n, None).await?;
    let (shape, reads) = (run.shape, run.reads);
    assert_eq!(reads, n, "every matched table's row was snapshotted");
    Ok(shape)
}

/// Like [`snapshot_shape`], optionally running `ddl` (an admin statement)
/// after the first discovery page; returns the shape, the rows read and
/// the run's outcome.
async fn snapshot_with_ddl(
    n: usize,
    ddl: Option<(Hold, &str)>,
) -> Result<SnapRun> {
    snapshot_with_setup(n, "", ddl).await
}

/// The snapshot probe is process-global: a probed run holds this
/// exclusively, every other snapshot test shared, so no other run's
/// operations reach the probe while it counts.
static PROBED_RUN: tokio::sync::RwLock<()> = tokio::sync::RwLock::const_new(());

/// [`snapshot_with_ddl`] after running `setup` once the tables exist.
async fn snapshot_with_setup(
    n: usize,
    setup: &str,
    ddl: Option<(Hold, &str)>,
) -> Result<SnapRun> {
    use sources::snapshot_probe;
    let _probe = PROBED_RUN.write().await;
    let (db, client) = pg_setup(&format!("shape{n}")).await?;
    for i in 0..n {
        client
            .batch_execute(&format!(
                "CREATE TABLE pgt_{i:03} (id INT PRIMARY KEY); \
                 INSERT INTO pgt_{i:03} VALUES (1);"
            ))
            .await?;
    }
    client
        .batch_execute(
            "CREATE TABLE other_a (id INT PRIMARY KEY); \
             CREATE TABLE zz_other (id INT PRIMARY KEY);",
        )
        .await?;
    client.batch_execute(setup).await?;
    sources::postgres::postgres_publication::fixtures::recreate_registered(
        &client,
        "pub_shape",
        &[],
    )
    .await?;
    let slot = format!("slot_shape{n}");
    let src = PostgresSource {
        max_message_size: None,
        activation_capture_concurrency: 0,
        max_stream_relations: deltaforge_config::DEFAULT_MAX_STREAM_RELATIONS,
        idle_checkpoint_secs: deltaforge_config::DEFAULT_IDLE_CHECKPOINT_SECS,
        id: format!("shape{n}"),
        dsn: pg_admin_dsn(&db).await.into(),
        slot: slot.clone(),
        publication: "pub_shape".into(),
        tables: vec!["public.pgt*".into()],
        tenant: "acme".into(),
        pipeline: "test".into(),
        registry: test_common::make_registry().await,
        registry_scope: sources::registry_scope::SharedRegistryScope::default(),
        backend: test_common::make_storage_backend().await,
        outbox_prefixes: common::AllowList::default(),
        snapshot_cfg: SnapshotCfg {
            max_parallel_tables: 3,
            discovery_page_size: 10,
            ..initial_cfg()
        },
        on_schema_drift: deltaforge_config::OnSchemaDrift::Adapt,
        table_options: Default::default(),
        rotation: None,
        snapshot_cohort: Default::default(),
        type_mapping: deltaforge_core::TypeMapping::V2,
    };
    let chkpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let backend = src.backend.clone();
    let (tx, mut rx) = acked_channel(&src, &chkpt, &src.id, 4096);
    snapshot_probe::reset();
    let hold = ddl.map(|(when, _)| match when {
        Hold::FirstPage => snapshot_probe::hold_after_discovery_page(),
        Hold::BeforeAnchor => snapshot_probe::hold_before_anchor(),
        Hold::AfterView => snapshot_probe::hold_after_view(),
    });
    let handle = deltaforge_core::Source::run(&src, tx, chkpt.clone()).await;
    // The hold is always released, whatever the DDL's outcome.
    let mut ddl_err = None;
    if let (Some((reached, release)), Some((_, ddl))) = (&hold, ddl) {
        reached.notified().await;
        ddl_err = client.batch_execute(ddl).await.err().map(|e| {
            e.as_db_error()
                .map(|d| d.message().to_string())
                .unwrap_or_else(|| e.to_string())
        });
        release.notify_one();
    }
    let (mut reads, mut columns) = (0, std::collections::BTreeSet::new());
    let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
    while reads < n {
        match tokio::time::timeout_at(deadline, rx.recv()).await {
            Ok(Some(SourceItem::Event(ev))) if ev.op == Op::Read => {
                reads += 1;
                if let Some(row) = ev.after.as_ref()
                    && let serde_json::Value::Object(view) =
                        test_common::row_view(row)
                {
                    columns.extend(view.keys().cloned());
                }
            }
            Ok(Some(_)) => continue,
            _ => break,
        }
    }
    let shape = snapshot_probe::shape();
    handle.stop();
    // Stopping a running source ends it with `Cancelled`: not a failure.
    let err = handle
        .join()
        .await
        .err()
        .map(|e| format!("{e:#}"))
        .filter(|e| e != "operation cancelled");
    let generation_status = snapshot_state(&backend, &format!("shape{n}"))
        .await
        .map(|(state, _)| state);
    let finished = matches!(
        generation_status.as_deref(),
        Some("rows_produced" | "completed")
    );
    client
        .execute("SELECT pg_drop_replication_slot($1)", &[&slot])
        .await
        .ok();
    pg_drop_db(&db).await;
    Ok(SnapRun {
        shape,
        reads,
        columns,
        err,
        finished,
        ddl_err,
    })
}

/// Where a test changes the catalog during a snapshot start.
#[derive(Clone, Copy)]
enum Hold {
    /// After the first discovery page, before its tables are prepared.
    FirstPage,
    /// After the slot anchor, right before the read view is exported
    /// (discovery runs in that view).
    BeforeAnchor,
    /// Right after the read view is exported, before discovery.
    AfterView,
}

struct SnapRun {
    shape: sources::snapshot_probe::SnapshotShape,
    reads: usize,
    /// The columns of every read row.
    columns: std::collections::BTreeSet<String>,
    err: Option<String>,
    /// Every row was produced (the control record is `rows_produced` or
    /// `completed`).
    finished: bool,
    /// The held DDL's error, if it was refused.
    ddl_err: Option<String>,
}

/// Discovery reads the catalog in pages and each table is prepared once:
/// catalog queries are `floor(selected rows / page size) + 1`, every matched
/// table is discovered and prepared exactly once, a page never exceeds the
/// page size, workers make no live catalog schema fetch, and at most
/// `max_parallel_tables` table tasks are alive. Doubling the tables changes
/// only the per-page and per-table counters.
#[tokio::test]
#[ignore = "requires docker"]
async fn discovery_is_paged_and_each_table_prepared_once() -> Result<()> {
    let s25 = snapshot_shape(25).await?;
    let s50 = snapshot_shape(50).await?;
    for (n, s) in [(25u64, s25), (50, s50)] {
        assert_eq!(s.discovery_queries, n / 10 + 1, "pages for {n}: {s:?}");
        assert_eq!(s.discovered_tables, n, "{s:?}");
        assert_eq!(s.prepared_tables, n, "{s:?}");
        assert_eq!(s.max_discovery_page, 10, "{s:?}");
        assert_eq!(s.worker_live_fetches, 0, "{s:?}");
        assert_eq!(s.max_table_tasks, 3, "{s:?}");
    }
    // Fixed operations: identical, once each. PostgreSQL plans in the
    // exported row snapshot itself, so there is no verification pass.
    assert_eq!(s25.fixed, s50.fixed);
    assert_eq!(s25.fixed, [1, 1, 1, 1, 1, 0, 0], "{s25:?}");
    assert_eq!((s25.verification_queries, s50.verification_queries), (0, 0));
    assert_eq!(s25.registry_reads, 25, "one registry read per table");
    // O(1) boundaries: no per-table frontier is held.
    assert_eq!(s25.frontier_tables, 0);
    // Doubling: only the per-page and per-table counters move.
    assert_eq!(s50.discovery_queries - s25.discovery_queries, 3);
    assert_eq!(s50.prepared_tables, 2 * s25.prepared_tables);
    assert_eq!(
        (
            s25.max_discovery_page,
            s25.worker_live_fetches,
            s25.max_table_tasks
        ),
        (
            s50.max_discovery_page,
            s50.worker_live_fetches,
            s50.max_table_tasks
        )
    );
    Ok(())
}

/// Interrupted legacy progress under a wildcard pattern is recognized: the
/// check compares the tables the patterns expand to (not the pattern
/// strings) with the completed tables.
#[tokio::test]
#[ignore = "requires docker"]
async fn wildcard_legacy_progress_ambiguity_is_detected() -> Result<()> {
    let _probe = PROBED_RUN.read().await;
    use deltaforge_core::Source;
    let (db, client) = pg_setup("ambig").await?;
    client
        .batch_execute(
            "CREATE TABLE amb_a (id INT PRIMARY KEY); \
             CREATE TABLE amb_b (id INT PRIMARY KEY);",
        )
        .await?;
    let src = PostgresSource {
        max_message_size: None,
        activation_capture_concurrency: 0,
        max_stream_relations: deltaforge_config::DEFAULT_MAX_STREAM_RELATIONS,
        idle_checkpoint_secs: deltaforge_config::DEFAULT_IDLE_CHECKPOINT_SECS,
        id: "ambig".into(),
        dsn: pg_admin_dsn(&db).await.into(),
        slot: "slot_ambig".into(),
        publication: "pub_ambig".into(),
        tables: vec!["public.amb*".into()],
        tenant: "acme".into(),
        pipeline: "test".into(),
        registry: test_common::make_registry().await,
        registry_scope: sources::registry_scope::SharedRegistryScope::default(),
        backend: test_common::make_storage_backend().await,
        outbox_prefixes: common::AllowList::default(),
        snapshot_cfg: initial_cfg(),
        on_schema_drift: deltaforge_config::OnSchemaDrift::Adapt,
        table_options: Default::default(),
        rotation: None,
        snapshot_cohort: Default::default(),
        type_mapping: deltaforge_core::TypeMapping::V2,
    };
    let store = MemCheckpointStore::new()?;
    let put = |done: &[&str], finished: bool| {
        serde_json::to_vec(&serde_json::json!({
            "start_lsn": "0/1", "done_tables": done, "finished": finished
        }))
        .unwrap()
    };
    store
        .put_raw(&progress_key("ambig"), &put(&["public.amb_a"], false))
        .await?;
    assert!(
        src.check_durable_snapshot_startup(&store).await.is_err(),
        "one of the expanded tables done, one pending"
    );
    for (done, finished) in [
        (&["public.amb_a", "public.amb_b"][..], false),
        (&["public.amb_a"][..], true),
        (&[][..], false),
    ] {
        store
            .put_raw(&progress_key("ambig"), &put(done, finished))
            .await?;
        assert!(
            src.check_durable_snapshot_startup(&store).await.is_ok(),
            "{done:?} finished={finished}"
        );
    }
    pg_drop_db(&db).await;
    Ok(())
}

/// Discovery and preparation run in the read view the rows are read from,
/// so the plan is always the view's catalog:
/// - a table created after the first page (sorting into a later page) is
///   not discovered, so exactly the tables that existed together are copied;
/// - a published table cannot be dropped mid-discovery;
/// - a table altered after the view is exported (after the first page, or
///   before discovery starts): the plan is the view's pre-change table, its
///   rows are read as planned, and the snapshot completes; a table altered
///   right before the view is exported is planned with the change.
#[tokio::test]
#[ignore = "requires docker"]
async fn discovery_runs_in_the_read_view() -> Result<()> {
    let run = snapshot_with_ddl(
        25,
        Some((
            Hold::FirstPage,
            "CREATE TABLE pgt_999 (id INT PRIMARY KEY); INSERT INTO pgt_999 VALUES (1);",
        )),
    )
    .await?;
    assert_eq!(run.shape.discovered_tables, 25, "{:?}", run.shape);
    assert_eq!(
        run.reads, 25,
        "the table created mid-discovery is not copied"
    );
    assert!(run.err.is_none() && run.finished);

    // A published table cannot be dropped mid-discovery: the publication
    // contract refuses it, and the snapshot copies every table.
    let run =
        snapshot_with_ddl(25, Some((Hold::FirstPage, "DROP TABLE pgt_020")))
            .await?;
    let refused = run.ddl_err.expect("the drop is refused");
    assert!(refused.starts_with("deltaforge:"), "{refused}");
    assert_eq!(run.reads, 25);
    assert!(run.err.is_none() && run.finished);

    for (when, planned) in [
        (Hold::FirstPage, false),
        (Hold::AfterView, false),
        (Hold::BeforeAnchor, true),
    ] {
        let ddl = "ALTER TABLE pgt_005 ADD COLUMN extra TEXT";
        let run = snapshot_with_ddl(25, Some((when, ddl))).await?;
        assert!(run.ddl_err.is_none(), "{:?}", run.ddl_err);
        assert!(run.err.is_none(), "{:?}", run.err);
        assert_eq!(run.reads, 25);
        assert!(run.finished);
        assert_eq!(run.columns.contains("extra"), planned, "{:?}", run.columns);
    }
    Ok(())
}

/// The state an earlier release leaves after a completed snapshot of
/// generation 3: its owned slot (the anchor is the slot's consistent
/// point), its progress record (`anchor_version`), a pre-queue control
/// record, and a sink checkpoint strictly past the anchor. Returns the
/// source and its stores.
async fn legacy_completed(
    db: &str,
    client: &tokio_postgres::Client,
    id: &str,
    anchor_version: u32,
) -> Result<(PostgresSource, Arc<dyn CheckpointStore>)> {
    use checkpoints::SnapshotStateStore;
    client
        .batch_execute(
            "CREATE TABLE up_a (id INT PRIMARY KEY); \
             INSERT INTO up_a VALUES (1), (2);",
        )
        .await?;
    let backend = test_common::make_storage_backend().await;
    let src =
        pg_source(db, client, id, &["public.up_*"], initial_cfg(), backend)
            .await?;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let anchor =
        sources::postgres::postgres_slot_owner::prepare_snapshot_slot_anchor(
            &pg_admin_dsn(db).await,
            &src.slot,
            &src.pipeline,
            id,
            &ckpt,
            &src.backend,
            3,
        )
        .await
        .map_err(|e| anyhow::anyhow!("{e}"))?;
    let progress = serde_json::json!({
        "start_lsn": anchor.to_string(),
        "done_tables": ["public.up_a"],
        "finished": true,
        "anchor_version": anchor_version,
    });
    ckpt.put_raw(&progress_key(id), &serde_json::to_vec(&progress)?)
        .await?;
    let sysid: i64 = client
        .query_one("SELECT system_identifier FROM pg_control_system()", &[])
        .await?
        .get(0);
    let legacy = serde_json::json!({
        "generation": 3,
        "lineage": PersistedLineage::Postgres { system_identifier: sysid as u64 },
        "status": "completed",
        "config_fingerprint": "a-format-2-fingerprint",
        "fingerprint_format": 2,
    });
    storage::adapters::BackendCheckpointStore::new(src.backend.clone())
        .compare_and_swap(
            &format!("snapshot_generation:{id}"),
            None,
            &serde_json::to_vec(&legacy)?,
        )
        .await?;
    // The sink committed past the anchor: a change after it.
    client.execute("INSERT INTO up_a VALUES (3)", &[]).await?;
    let after: String = client
        .query_one("SELECT pg_current_wal_lsn()::text", &[])
        .await?
        .get(0);
    ckpt.put_raw(
        &format!("{id}::sink::{TEST_SINK}"),
        format!(r#"{{"lsn":"{after}","tx_id":null}}"#).as_bytes(),
    )
    .await?;
    Ok((src, ckpt))
}

/// Upgrade: a snapshot an earlier release took under the pre-hardening
/// anchor (anchor version 0) is never proven, even though it looks
/// completed and its sink committed past the anchor: rows committed at the
/// snapshot-to-stream seam may be missing. It is copied once more, as the
/// next generation (generation 4) of a new chain.
#[tokio::test]
#[ignore = "requires docker"]
async fn a_version_0_legacy_snapshot_is_copied_once_more() -> Result<()> {
    let _probe = PROBED_RUN.read().await;
    let (db, client) = pg_setup("legacy_v0").await?;
    let (src, ckpt) = legacy_completed(&db, &client, "legacy_v0", 0).await?;
    let (reads, err) = run_until(&src, &ckpt, 3, true).await?;
    assert!(err.is_none(), "{err:?}");
    assert_eq!(reads.len(), 3, "every row copied again");
    assert!(
        reads
            .iter()
            .all(|e| e.source.position.snapshot_generation == Some(4)),
        "the next generation"
    );
    assert_eq!(
        snapshot_state(&src.backend, &src.id).await,
        Some(("completed".into(), 4))
    );
    assert!(
        ckpt.get_raw(&progress_key(&src.id)).await?.is_none(),
        "the legacy progress is retired"
    );
    drop_slot(&client, &src).await;
    pg_drop_db(&db).await;
    Ok(())
}

/// Upgrade: the same state under the hardened anchor (anchor version 1),
/// with the sink checkpoint proving completion over the policy, is upgraded
/// in place to a completed generation 3 of a new chain: nothing is copied
/// again and the stream continues from the anchor.
#[tokio::test]
#[ignore = "requires docker"]
async fn a_proven_hardened_legacy_snapshot_is_upgraded_in_place() -> Result<()>
{
    let _probe = PROBED_RUN.read().await;
    let (db, client) = pg_setup("legacy_v1").await?;
    let (src, ckpt) = legacy_completed(&db, &client, "legacy_v1", 1).await?;
    let (tx, mut rx) = acked_channel(&src, &ckpt, &src.id, 256);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;
    tokio::time::timeout(Duration::from_secs(60), handle.ready.wait())
        .await
        .expect("streaming");
    client.execute("INSERT INTO up_a VALUES (4)", &[]).await?;
    let mut events = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while !events
        .iter()
        .any(|e: &Event| ids(std::slice::from_ref(e)).contains(&4))
    {
        match tokio::time::timeout_at(deadline, rx.recv()).await {
            Ok(Some(SourceItem::Event(ev))) => events.push(*ev),
            Ok(Some(_)) => continue,
            _ => break,
        }
    }
    handle.stop();
    let _ = handle.join().await;
    assert!(
        events.iter().all(|e| e.op != Op::Read),
        "nothing copied again: {events:?}"
    );
    assert!(ids(&events).contains(&4), "the stream continues");
    let Some(Stored::Current { control, .. }) =
        QueueStore::new(src.backend.clone(), &src.id).read().await?
    else {
        panic!("upgraded")
    };
    assert_eq!(
        serde_json::to_value(control.state)?,
        serde_json::json!("completed")
    );
    assert_eq!((control.generation, control.legacy_through), (3, Some(3)));
    assert!(
        ckpt.get_raw(&progress_key(&src.id)).await?.is_none(),
        "the legacy progress is retired"
    );
    drop_slot(&client, &src).await;
    pg_drop_db(&db).await;
    Ok(())
}

/// Each table's snapshot is one trace, at either strategy: the table, and
/// each chunk read as its child; the catalog read of its schema is a trace
/// of its own.
#[tokio::test]
#[ignore = "requires docker"]
async fn pg_snapshot_tables_are_traced() -> Result<()> {
    let _probe = PROBED_RUN.read().await;
    test_common::record_ops();
    for (id, cfg, strategy) in [
        (
            "snap_traced_pit",
            SnapshotCfg {
                chunk_size: 100,
                ..initial_cfg()
            },
            "point_in_time",
        ),
        ("snap_traced_online", chunked_cfg(100), "online"),
    ] {
        let since = std::time::SystemTime::now();
        let (db, client) = pg_setup(id).await?;
        client
            .batch_execute(
                "CREATE TABLE traced (id BIGINT PRIMARY KEY, v INT);
                 INSERT INTO traced SELECT g, g FROM generate_series(1, 250) g",
            )
            .await?;
        let backend = test_common::make_storage_backend().await;
        let src = pg_source(&db, &client, id, &["public.traced"], cfg, backend)
            .await?;
        let ckpt: Arc<dyn CheckpointStore> =
            Arc::new(MemCheckpointStore::new()?);
        let (events, err) = run_until(&src, &ckpt, 250, true).await?;
        assert!(err.is_none(), "{err:?}");
        assert_eq!(events.len(), 250);

        let tables =
            test_common::ops(deltaforge_core::op_trace::SNAPSHOT_TABLE, since);
        test_common::assert_table_trace(
            &tables,
            "public.traced",
            strategy,
            250,
            100,
        );
        let loads =
            test_common::ops(deltaforge_core::op_trace::SCHEMA_LOAD, since);
        assert!(
            loads.iter().any(|f| f.root.error.is_none()),
            "{strategy}: {loads:#?}"
        );

        drop_slot(&client, &src).await;
        pg_drop_db(&db).await;
    }
    Ok(())
}

// ============================================================================
// Online strategy
// ============================================================================

fn chunked_cfg(chunk_size: usize) -> SnapshotCfg {
    SnapshotCfg {
        mode: SnapshotMode::Initial,
        strategy: SnapshotStrategy::Online,
        chunk_size,
        ..Default::default()
    }
}

/// An integer column of a row event's image.
fn int_of(
    row: Option<&deltaforge_core::CanonicalRow>,
    col: &str,
) -> Option<i64> {
    let v = test_common::row_view(row?).get(col)?.clone();
    v.as_i64()
        .or_else(|| v.as_str().and_then(|x| x.parse().ok()))
}

/// What a consumer applying the events in order holds per key, and whether
/// a key ever went back to an older state: every write gives its key a
/// larger `v` than any before, so a state never follows a newer one, and a
/// deleted key comes back only with a newer one.
#[derive(Default)]
struct Model {
    rows: std::collections::BTreeMap<i64, i64>,
    seen: std::collections::HashMap<i64, (i64, bool)>,
    regressions: Vec<String>,
    reads: usize,
}

impl Model {
    fn apply(&mut self, ev: &Event) {
        let key = int_of(ev.after.as_ref(), "id")
            .or_else(|| int_of(ev.before.as_ref(), "id"));
        let Some(id) = key else { return };
        match ev.op {
            Op::Delete => {
                self.rows.remove(&id);
                let e = self.seen.entry(id).or_insert((i64::MIN, true));
                e.1 = true;
            }
            Op::Read | Op::Create | Op::Update => {
                if ev.op == Op::Read {
                    self.reads += 1;
                }
                let v = int_of(ev.after.as_ref(), "v").expect("v");
                if let Some((max, deleted)) = self.seen.get(&id).copied()
                    && (v < max || (v == max && deleted))
                {
                    self.regressions.push(format!(
                        "{:?} of id {id} with v {v} after v {max} (deleted: \
                         {deleted})",
                        ev.op
                    ));
                }
                let e = self.seen.entry(id).or_insert((v, false));
                *e = (e.0.max(v), false);
                self.rows.insert(id, v);
            }
            _ => {}
        }
    }
}

async fn table_rows(
    client: &tokio_postgres::Client,
) -> Result<std::collections::BTreeMap<i64, i64>> {
    Ok(client
        .query("SELECT id::bigint, v::bigint FROM t", &[])
        .await?
        .iter()
        .map(|r| (r.get::<_, i64>(0), r.get::<_, i64>(1)))
        .collect())
}

/// Writes against `t` until stopped, each with a larger `v`: updates,
/// deletes, inserts and multi-row transactions.
fn spawn_writer(
    dsn: String,
    keys: i64,
    stop: Arc<std::sync::atomic::AtomicBool>,
) -> tokio::task::JoinHandle<Result<u64>> {
    spawn_writer_on(dsn, "t", keys, stop)
}

/// [`spawn_writer`] against table `table`.
fn spawn_writer_on(
    dsn: String,
    table: &'static str,
    keys: i64,
    stop: Arc<std::sync::atomic::AtomicBool>,
) -> tokio::task::JoinHandle<Result<u64>> {
    tokio::spawn(async move {
        let (client, conn) =
            tokio_postgres::connect(&dsn, tokio_postgres::NoTls).await?;
        tokio::spawn(conn);
        let mut writes = 0u64;
        let mut v = 1_000_000i64;
        let mut next_id = keys + 1;
        while !stop.load(std::sync::atomic::Ordering::SeqCst) {
            v += 1;
            let id = 1 + (rand::random::<u64>() % keys as u64) as i64;
            match rand::random::<u8>() % 10 {
                0..=5 => {
                    client
                        .execute(
                            &format!("UPDATE {table} SET v = $2 WHERE id = $1"),
                            &[&id, &v],
                        )
                        .await?;
                }
                6 => {
                    client
                        .execute(
                            &format!("DELETE FROM {table} WHERE id = $1"),
                            &[&id],
                        )
                        .await?;
                }
                7 => {
                    // Back, if deleted, with a newer state.
                    client
                        .execute(
                            &format!(
                                "INSERT INTO {table} (id, v) VALUES ($1, $2) \
                                 ON CONFLICT (id) DO UPDATE SET v = excluded.v"
                            ),
                            &[&id, &v],
                        )
                        .await?;
                }
                8 => {
                    client
                        .execute(
                            &format!(
                                "INSERT INTO {table} (id, v) VALUES ($1, $2)"
                            ),
                            &[&next_id, &v],
                        )
                        .await?;
                    next_id += 1;
                }
                _ => {
                    let other =
                        1 + (rand::random::<u64>() % keys as u64) as i64;
                    client
                        .batch_execute(&format!(
                            "BEGIN; UPDATE {table} SET v = {v} WHERE id = {id}; \
                             UPDATE {table} SET v = {} WHERE id = {other}; COMMIT",
                            v + 1
                        ))
                        .await?;
                    v += 1;
                }
            }
            writes += 1;
        }
        Ok(writes)
    })
}

/// A table copied in chunks while it is updated, deleted from and inserted
/// into: a consumer applying the events in order ends with every key at the
/// table's state, and no key ever goes back to an older state.
#[tokio::test]
#[ignore = "requires docker"]
async fn a_chunked_snapshot_never_goes_back_and_ends_at_the_source_state()
-> Result<()> {
    let _probe = PROBED_RUN.read().await;
    let (db, client) = pg_setup("snap_chunked").await?;
    client
        .batch_execute(
            "CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT NOT NULL); \
             INSERT INTO t SELECT g, 0 FROM generate_series(1, 2000) g",
        )
        .await?;
    let backend = test_common::make_storage_backend().await;
    let src = pg_source(
        &db,
        &client,
        "snap_chunked",
        &["public.t"],
        chunked_cfg(50),
        backend.clone(),
    )
    .await?;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let (tx, mut rx) = acked_channel(&src, &ckpt, &src.id, 4096);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;

    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writer = spawn_writer(pg_admin_dsn(&db).await, 2000, Arc::clone(&stop));
    let mut model = Model::default();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(180);
    let mut writer = Some(writer);
    loop {
        let item =
            tokio::time::timeout(Duration::from_millis(200), rx.recv()).await;
        let quiet = item.is_err();
        match item {
            Ok(Some(SourceItem::Event(ev))) => model.apply(&ev),
            Ok(Some(_)) | Err(_) => {}
            Ok(None) => break,
        }
        // Writes run while the first half is copied.
        if writer.is_some() && model.reads >= 1000 {
            stop.store(true, std::sync::atomic::Ordering::SeqCst);
            let writes = writer.take().unwrap().await??;
            assert!(writes > 0);
        }
        let completed =
            snapshot_state(&src.backend, &src.id).await.map(|s| s.0)
                == Some("completed".into());
        if writer.is_none()
            && completed
            && quiet
            && model.rows == table_rows(&client).await?
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the consumer never reached the table's state (completed: \
             {completed}, reads: {})",
            model.reads
        );
    }
    handle.stop();
    let _ = handle.join().await;
    assert!(model.regressions.is_empty(), "{:#?}", model.regressions);
    assert_eq!(model.rows, table_rows(&client).await?);

    drop_slot(&client, &src).await;
    pg_drop_db(&db).await;
    Ok(())
}

/// A transaction the stream received before a chunk's window opened, but not
/// yet visible when the chunk is read (its commit waits for a synchronous
/// standby: the WAL is flushed and sent, the snapshot still shows it
/// running): the chunk is read once it is visible, so its key never goes
/// back to the state before it.
#[tokio::test]
#[ignore = "requires docker"]
async fn a_received_transaction_not_yet_visible_holds_the_chunk() -> Result<()>
{
    // Synchronous replication settings apply to the whole server.
    let _probe = PROBED_RUN.write().await;
    let (db, client) = pg_setup("snap_unseen").await?;
    client
        .batch_execute(
            "CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT NOT NULL); \
             INSERT INTO t SELECT g, 0 FROM generate_series(1, 2000) g",
        )
        .await?;
    let backend = test_common::make_storage_backend().await;
    let src = pg_source(
        &db,
        &client,
        "snap_unseen",
        &["public.t"],
        chunked_cfg(50),
        backend.clone(),
    )
    .await?;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    // A small channel: the copy stops while the test does not receive.
    let (tx, mut rx) = acked_channel(&src, &ckpt, &src.id, 8);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;

    let mut model = Model::default();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
    while model.reads < 100 {
        assert!(tokio::time::Instant::now() < deadline, "no copy");
        if let Ok(Some(SourceItem::Event(ev))) =
            tokio::time::timeout(Duration::from_millis(200), rx.recv()).await
        {
            model.apply(&ev);
        }
    }

    // Commits wait for a standby that never answers; only the writer's.
    let writer_dsn = pg_admin_dsn(&db).await;
    let (admin, conn) =
        tokio_postgres::connect(&writer_dsn, tokio_postgres::NoTls).await?;
    tokio::spawn(conn);
    // ALTER SYSTEM runs outside a transaction block: one statement each.
    for sql in [
        "ALTER SYSTEM SET synchronous_commit = 'local'",
        "SELECT pg_reload_conf()",
        "ALTER SYSTEM SET synchronous_standby_names = 'nobody'",
        "SELECT pg_reload_conf()",
    ] {
        admin.batch_execute(sql).await?;
    }
    let (wc, conn) =
        tokio_postgres::connect(&writer_dsn, tokio_postgres::NoTls).await?;
    tokio::spawn(conn);
    let pid: i32 = wc.query_one("SELECT pg_backend_pid()", &[]).await?.get(0);
    let held = tokio::spawn(async move {
        wc.batch_execute(
            "SET synchronous_commit = on; UPDATE t SET v = 1 WHERE id = 1900",
        )
        .await
    });

    // The stream receives the update; the copy then reaches its key while
    // the update is still invisible.
    let mut received = None;
    loop {
        assert!(tokio::time::Instant::now() < deadline, "no update");
        if let Ok(Some(SourceItem::Event(ev))) =
            tokio::time::timeout(Duration::from_millis(200), rx.recv()).await
        {
            if ev.op == Op::Update {
                received = Some(tokio::time::Instant::now());
            }
            model.apply(&ev);
        }
        if received.is_some_and(|t| t.elapsed() > Duration::from_secs(3)) {
            break;
        }
    }
    assert!(!held.is_finished(), "the update's commit did not wait");
    // The commit is local already: cancelling its wait makes it visible.
    admin
        .execute("SELECT pg_cancel_backend($1)", &[&pid])
        .await?;
    let _ = held.await;
    for sql in [
        "ALTER SYSTEM RESET synchronous_standby_names",
        "ALTER SYSTEM RESET synchronous_commit",
        "SELECT pg_reload_conf()",
    ] {
        admin.batch_execute(sql).await?;
    }

    loop {
        let item =
            tokio::time::timeout(Duration::from_millis(200), rx.recv()).await;
        let quiet = item.is_err();
        if let Ok(Some(SourceItem::Event(ev))) = item {
            model.apply(&ev);
        }
        let completed =
            snapshot_state(&src.backend, &src.id).await.map(|s| s.0)
                == Some("completed".into());
        if !model.regressions.is_empty()
            || completed && quiet && model.rows == table_rows(&client).await?
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the consumer never reached the table's state (completed: \
             {completed}, reads: {})",
            model.reads
        );
    }
    handle.stop();
    let _ = handle.join().await;
    assert!(model.regressions.is_empty(), "{:#?}", model.regressions);
    assert_eq!(model.rows.get(&1900), Some(&1));

    drop_slot(&client, &src).await;
    pg_drop_db(&db).await;
    Ok(())
}

/// A table rewritten (a column type change) while a chunk waits for its
/// lock: the chunk's snapshot predates the rewrite, which shows the new file
/// as empty to it, so the chunk is read again with a later snapshot and
/// every row still reaches the consumer.
#[tokio::test]
#[ignore = "requires docker"]
async fn a_table_rewritten_during_an_online_copy_is_read_again() -> Result<()> {
    let _probe = PROBED_RUN.read().await;
    let (db, client) = pg_setup("snap_online_rewrite").await?;
    client
        .batch_execute(
            "CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT NOT NULL); \
             INSERT INTO t SELECT g, 0 FROM generate_series(1, 2000) g",
        )
        .await?;
    let backend = test_common::make_storage_backend().await;
    let src = pg_source(
        &db,
        &client,
        "snap_online_rewrite",
        &["public.t"],
        chunked_cfg(50),
        backend.clone(),
    )
    .await?;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    // A small channel: the copy stops while the test does not receive.
    let (tx, mut rx) = acked_channel(&src, &ckpt, &src.id, 8);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;

    let mut model = Model::default();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
    while model.reads < 100 {
        assert!(tokio::time::Instant::now() < deadline, "no copy");
        if let Ok(Some(SourceItem::Event(ev))) =
            tokio::time::timeout(Duration::from_millis(200), rx.recv()).await
        {
            model.apply(&ev);
        }
    }

    // The rewrite holds its lock until the reader waits for it.
    let (wc, conn) = tokio_postgres::connect(
        &pg_admin_dsn(&db).await,
        tokio_postgres::NoTls,
    )
    .await?;
    tokio::spawn(conn);
    wc.batch_execute("BEGIN; ALTER TABLE t ALTER COLUMN v TYPE INTEGER")
        .await?;
    loop {
        assert!(tokio::time::Instant::now() < deadline, "no chunk waited");
        if let Ok(Some(SourceItem::Event(ev))) =
            tokio::time::timeout(Duration::from_millis(100), rx.recv()).await
        {
            model.apply(&ev);
        }
        let waiting: i64 = client
            .query_one(
                "SELECT count(*) FROM pg_locks l JOIN pg_class c \
                 ON c.oid = l.relation WHERE c.relname = 't' AND NOT l.granted",
                &[],
            )
            .await?
            .get(0);
        if waiting > 0 {
            break;
        }
    }
    wc.batch_execute("COMMIT").await?;

    loop {
        let item =
            tokio::time::timeout(Duration::from_millis(200), rx.recv()).await;
        let quiet = item.is_err();
        if let Ok(Some(SourceItem::Event(ev))) = item {
            model.apply(&ev);
        }
        let completed =
            snapshot_state(&src.backend, &src.id).await.map(|s| s.0)
                == Some("completed".into());
        if completed && quiet {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the copy never completed (reads: {})",
            model.reads
        );
    }
    handle.stop();
    let _ = handle.join().await;
    assert!(model.regressions.is_empty(), "{:#?}", model.regressions);
    assert_eq!(model.rows.len(), 2000, "every row reached the consumer");
    assert_eq!(model.rows, table_rows(&client).await?);

    drop_slot(&client, &src).await;
    pg_drop_db(&db).await;
    Ok(())
}

/// An online snapshot stopped part way resumes at the sink's progress in the
/// same generation (no copy from the start), and the slot's WAL is released
/// while it runs.
#[tokio::test]
#[ignore = "requires docker"]
async fn an_interrupted_chunked_snapshot_resumes_at_its_progress() -> Result<()>
{
    let _probe = PROBED_RUN.read().await;
    let (db, client) = pg_setup("snap_chunked_resume").await?;
    client
        .batch_execute(
            "CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT NOT NULL); \
             INSERT INTO t SELECT g, 0 FROM generate_series(1, 20000) g",
        )
        .await?;
    let backend = test_common::make_storage_backend().await;
    let src = pg_source(
        &db,
        &client,
        "snap_chunked_resume",
        &["public.t"],
        chunked_cfg(20),
        backend.clone(),
    )
    .await?;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let slot_flush = || async {
        let lsn: Option<String> = client
            .query_one(
                "SELECT confirmed_flush_lsn::text FROM pg_replication_slots \
                 WHERE slot_name = $1",
                &[&src.slot],
            )
            .await
            .ok()?
            .get(0);
        lsn
    };

    // Run 1: part of the table, with commits to the table while it runs,
    // until the slot's position moved.
    let (tx, mut rx) = committing_channel(&src, &ckpt, &src.id, 4096);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;
    let mut first = Model::default();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
    let mut start_flush = None;
    let mut moved = false;
    while first.reads < 600 || !moved {
        match tokio::time::timeout_at(deadline, rx.recv()).await {
            Ok(Some(SourceItem::Event(ev))) => first.apply(&ev),
            Ok(Some(_)) => {}
            _ => panic!("run 1 ended after {} rows", first.reads),
        }
        if start_flush.is_none() {
            start_flush = slot_flush().await;
        }
        if first.reads % 100 == 0 {
            client
                .execute("UPDATE t SET v = v + 1 WHERE id = 20000", &[])
                .await?;
            if let (Some(now), Some(start)) = (slot_flush().await, &start_flush)
            {
                moved = sources::durable_checkpoint::parse_lsn(&now)
                    > sources::durable_checkpoint::parse_lsn(start);
            }
        }
        assert!(
            first.reads < 15_000,
            "the slot's WAL is not released while the snapshot runs"
        );
    }
    handle.stop();
    let _ = handle.join().await;
    // What the channel still holds was delivered (its checkpoints may be
    // committed): the consumer applies it too.
    while let Some(item) = rx.recv().await {
        if let SourceItem::Event(ev) = item {
            first.apply(&ev);
        }
    }
    assert_eq!(
        snapshot_state(&backend, &src.id).await,
        Some(("running".into(), 1))
    );

    // Run 2: the same generation, from the sink's progress.
    let (tx, mut rx) = committing_channel(&src, &ckpt, &src.id, 4096);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;
    let mut second = Model::default();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
    loop {
        match tokio::time::timeout(Duration::from_millis(200), rx.recv()).await
        {
            Ok(Some(SourceItem::Event(ev))) => second.apply(&ev),
            Ok(Some(_)) => {}
            Ok(None) => panic!("run 2 ended after {} rows", second.reads),
            Err(_) => {
                if snapshot_state(&backend, &src.id).await
                    == Some(("completed".into(), 1))
                {
                    break;
                }
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "run 2 never completed"
        );
    }
    handle.stop();
    let _ = handle.join().await;
    let copied: std::collections::BTreeSet<i64> = first
        .rows
        .keys()
        .chain(second.rows.keys())
        .copied()
        .collect();
    let want: std::collections::BTreeSet<i64> = (1..=20000).collect();
    let missing: Vec<i64> = want.difference(&copied).copied().collect();
    let extra: Vec<i64> = copied.difference(&want).copied().collect();
    assert!(
        missing.is_empty() && extra.is_empty(),
        "missing {} ({:?}..{:?}), extra {:?}; run 1 read {} (max id {:?}), \
         run 2 read {} (min id {:?})",
        missing.len(),
        missing.first(),
        missing.last(),
        extra,
        first.reads,
        first.rows.keys().last(),
        second.reads,
        second.rows.keys().next()
    );
    assert!(
        second.reads < 20000 - first.reads + 100,
        "run 2 copied {} rows: it started over",
        second.reads
    );

    drop_slot(&client, &src).await;
    pg_drop_db(&db).await;
    Ok(())
}

async fn table_rows_of(
    client: &tokio_postgres::Client,
    table: &str,
) -> Result<std::collections::BTreeMap<i64, i64>> {
    Ok(client
        .query(&format!("SELECT id::bigint, v FROM {table}"), &[])
        .await?
        .iter()
        .map(|r| (r.get::<_, i64>(0), r.get::<_, i64>(1)))
        .collect())
}

/// [`Model`] per table, and when each table's rows were read (the order
/// of the read events).
#[derive(Default)]
struct Tables {
    models: std::collections::BTreeMap<String, Model>,
    read_span: std::collections::BTreeMap<String, (usize, usize)>,
    reads: usize,
}

impl Tables {
    fn apply(&mut self, ev: &Event) {
        let table = ev.source.table.clone();
        if ev.op == Op::Read {
            self.reads += 1;
            let n = self.reads;
            let span = self.read_span.entry(table.clone()).or_insert((n, n));
            span.1 = n;
        }
        self.models.entry(table).or_default().apply(ev);
    }

    /// Whether two tables' reads interleave (copied at once).
    fn overlapped(&self) -> bool {
        let spans: Vec<(usize, usize)> =
            self.read_span.values().copied().collect();
        spans
            .iter()
            .enumerate()
            .any(|(i, a)| spans[i + 1..].iter().any(|b| a.0 < b.1 && b.0 < a.1))
    }
}

const LANE_TABLES: [&str; 4] = ["t1", "t2", "t3", "t4"];

async fn lane_tables(client: &tokio_postgres::Client, rows: i64) -> Result<()> {
    for t in LANE_TABLES {
        client
            .batch_execute(&format!(
                "CREATE TABLE {t} (id BIGINT PRIMARY KEY, v BIGINT NOT NULL); \
                 INSERT INTO {t} SELECT g, 0 FROM generate_series(1, {rows}) g"
            ))
            .await?;
    }
    Ok(())
}

/// Several tables copied at once (lanes) while each is written to: the
/// copies interleave, no key ever goes back to an older state, and the
/// consumer ends with every table's state.
#[tokio::test]
#[ignore = "requires docker"]
async fn chunked_tables_are_copied_at_once_and_never_go_back() -> Result<()> {
    let _probe = PROBED_RUN.read().await;
    let (db, client) = pg_setup("snap_chunked_lanes").await?;
    lane_tables(&client, 1000).await?;
    let backend = test_common::make_storage_backend().await;
    let src = pg_source(
        &db,
        &client,
        "snap_chunked_lanes",
        &["public.t*"],
        chunked_cfg(25),
        backend.clone(),
    )
    .await?;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let (tx, mut rx) = acked_channel(&src, &ckpt, &src.id, 4096);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;

    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let dsn = pg_admin_dsn(&db).await;
    let mut writers: Vec<_> = LANE_TABLES
        .iter()
        .map(|t| spawn_writer_on(dsn.clone(), t, 1000, Arc::clone(&stop)))
        .collect();
    let mut seen = Tables::default();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(240);
    loop {
        let item =
            tokio::time::timeout(Duration::from_millis(200), rx.recv()).await;
        let quiet = item.is_err();
        match item {
            Ok(Some(SourceItem::Event(ev))) => seen.apply(&ev),
            Ok(Some(_)) | Err(_) => {}
            Ok(None) => break,
        }
        // Writes run while the first half is copied.
        if !writers.is_empty() && seen.reads >= 2000 {
            stop.store(true, std::sync::atomic::Ordering::SeqCst);
            for w in writers.drain(..) {
                assert!(w.await?? > 0);
            }
        }
        let completed =
            snapshot_state(&src.backend, &src.id).await.map(|s| s.0)
                == Some("completed".into());
        if writers.is_empty() && completed && quiet {
            let mut at_source = true;
            for t in LANE_TABLES {
                let want = table_rows_of(&client, t).await?;
                at_source &= seen.models.get(t).map(|m| &m.rows) == Some(&want);
            }
            if at_source {
                break;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the consumer never reached the tables' state (completed: \
             {completed}, reads: {})",
            seen.reads
        );
    }
    handle.stop();
    let _ = handle.join().await;
    for (t, m) in &seen.models {
        assert!(m.regressions.is_empty(), "{t}: {:#?}", m.regressions);
    }
    assert!(
        seen.overlapped(),
        "the tables were copied one after another: {:?}",
        seen.read_span
    );

    drop_slot(&client, &src).await;
    pg_drop_db(&db).await;
    Ok(())
}

/// A copy of several tables stopped while several lanes are part way
/// through theirs resumes every lane at its progress: no row is lost and no
/// table starts over.
#[tokio::test]
#[ignore = "requires docker"]
async fn an_interrupted_copy_resumes_every_lane_at_its_progress() -> Result<()>
{
    let _probe = PROBED_RUN.read().await;
    let (db, client) = pg_setup("snap_chunked_lanes_resume").await?;
    let rows = 3000i64;
    lane_tables(&client, rows).await?;
    let backend = test_common::make_storage_backend().await;
    let src = pg_source(
        &db,
        &client,
        "snap_chunked_lanes_resume",
        &["public.t*"],
        chunked_cfg(20),
        backend.clone(),
    )
    .await?;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);

    // Run 1: until part of the copy is done.
    let (tx, mut rx) = committing_channel(&src, &ckpt, &src.id, 4096);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;
    let mut first = Tables::default();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
    while first.reads < 4000 {
        match tokio::time::timeout_at(deadline, rx.recv()).await {
            Ok(Some(SourceItem::Event(ev))) => first.apply(&ev),
            Ok(Some(_)) => {}
            _ => panic!("run 1 ended after {} rows", first.reads),
        }
    }
    handle.stop();
    let _ = handle.join().await;
    while let Some(item) = rx.recv().await {
        if let SourceItem::Event(ev) = item {
            first.apply(&ev);
        }
    }
    let part_way = first
        .models
        .values()
        .filter(|m| m.reads > 0 && (m.reads as i64) < rows)
        .count();
    assert!(
        part_way >= 2,
        "fewer than two lanes were part way when the copy stopped: {:?}",
        first
            .models
            .iter()
            .map(|(t, m)| (t, m.reads))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        snapshot_state(&backend, &src.id).await,
        Some(("running".into(), 1))
    );

    // Run 2: the same generation, from the sink's progress.
    let (tx, mut rx) = committing_channel(&src, &ckpt, &src.id, 4096);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;
    let mut second = Tables::default();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
    loop {
        match tokio::time::timeout(Duration::from_millis(200), rx.recv()).await
        {
            Ok(Some(SourceItem::Event(ev))) => second.apply(&ev),
            Ok(Some(_)) => {}
            Ok(None) => panic!("run 2 ended after {} rows", second.reads),
            Err(_) => {
                if snapshot_state(&backend, &src.id).await
                    == Some(("completed".into(), 1))
                {
                    break;
                }
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "run 2 never completed"
        );
    }
    handle.stop();
    let _ = handle.join().await;
    let want: std::collections::BTreeSet<i64> = (1..=rows).collect();
    for t in LANE_TABLES {
        let keys = |m: &Tables| -> std::collections::BTreeSet<i64> {
            m.models
                .get(t)
                .map(|m| m.rows.keys().copied().collect())
                .unwrap_or_default()
        };
        let copied: std::collections::BTreeSet<i64> =
            keys(&first).union(&keys(&second)).copied().collect();
        let missing: Vec<i64> = want.difference(&copied).copied().collect();
        assert!(
            missing.is_empty() && copied.len() == want.len(),
            "{t}: missing {} ({:?}..{:?})",
            missing.len(),
            missing.first(),
            missing.last()
        );
    }
    // Run 2 copies what run 1 did not, and at most one chunk per lane again.
    let total = rows as usize * LANE_TABLES.len();
    assert!(
        second.reads <= total - first.reads + LANE_TABLES.len() * 20,
        "run 2 copied {} rows after run 1's {}: a table started over",
        second.reads,
        first.reads
    );

    drop_slot(&client, &src).await;
    pg_drop_db(&db).await;
    Ok(())
}

/// The plan resolves a discovery page's identity column types in one query:
/// each table's own columns, domains to their base type, and a table whose
/// key type has no stable identity stops the snapshot before any row,
/// named, whatever else the page holds.
#[tokio::test]
#[ignore = "requires docker"]
async fn a_page_with_an_unusable_key_type_stops_before_any_row() -> Result<()> {
    let _probe = PROBED_RUN.read().await;
    let (db, client) = pg_setup("snap_key_types").await?;
    client
        .batch_execute(
            "CREATE DOMAIN uid AS uuid; \
             CREATE TABLE k1 (a INT, b TEXT, v INT, PRIMARY KEY (b, a)); \
             CREATE TABLE k2 (id uid PRIMARY KEY, v INT); \
             CREATE TABLE k3 (r int4range PRIMARY KEY, v INT); \
             INSERT INTO k1 VALUES (1, 'x', 0); \
             INSERT INTO k2 VALUES ('11111111-1111-1111-1111-111111111111', 0); \
             INSERT INTO k3 VALUES ('[1,2)', 0);",
        )
        .await?;
    let backend = test_common::make_storage_backend().await;
    let src = pg_source(
        &db,
        &client,
        "snap_key_types",
        &["public.k*"],
        chunked_cfg(10),
        backend.clone(),
    )
    .await?;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let (tx, mut rx) = acked_channel(&src, &ckpt, &src.id, 128);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;
    let ended = tokio::time::timeout(Duration::from_secs(60), handle.join())
        .await
        .expect("the source stops");
    let err = format!("{:#}", ended.expect_err("the snapshot is refused"));
    assert!(
        err.contains("\"r\"")
            && err.contains("unsupported for stable identity"),
        "{err}"
    );
    while let Ok(item) = rx.try_recv() {
        if let SourceItem::Event(ev) = item {
            assert_ne!(ev.op, Op::Read, "a row before the refusal");
        }
    }

    drop_slot(&client, &src).await;
    pg_drop_db(&db).await;

    // Without the range-keyed table, the page's other tables are copied:
    // the composite key in its key order, the domain as its base type.
    let (db, client) = pg_setup("snap_key_types_ok").await?;
    client
        .batch_execute(
            "CREATE DOMAIN uid AS uuid; \
             CREATE TABLE k1 (a INT, b TEXT, v INT, PRIMARY KEY (b, a)); \
             CREATE TABLE k2 (id uid PRIMARY KEY, v INT); \
             INSERT INTO k1 VALUES (1, 'x', 0); \
             INSERT INTO k2 VALUES ('11111111-1111-1111-1111-111111111111', 0);",
        )
        .await?;
    let backend = test_common::make_storage_backend().await;
    let src = pg_source(
        &db,
        &client,
        "snap_key_types_ok",
        &["public.k*"],
        chunked_cfg(10),
        backend.clone(),
    )
    .await?;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let (tx, mut rx) = acked_channel(&src, &ckpt, &src.id, 128);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;
    let mut tables = std::collections::BTreeSet::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while tables.len() < 2 {
        match tokio::time::timeout_at(deadline, rx.recv()).await {
            Ok(Some(SourceItem::Event(ev))) if ev.op == Op::Read => {
                tables.insert(ev.source.table.clone());
            }
            Ok(Some(_)) => {}
            other => panic!("copied {tables:?}, then {:?}", other.is_ok()),
        }
    }
    handle.stop();
    let _ = handle.join().await;
    assert_eq!(
        tables.into_iter().collect::<Vec<_>>(),
        vec!["k1".to_string(), "k2".to_string()]
    );

    drop_slot(&client, &src).await;
    pg_drop_db(&db).await;
    Ok(())
}

/// A table job copies a table again while it streams and is written to: no
/// key ever goes back to an older state, the consumer ends at the table's
/// state, and the job is done once the sink holds its done mark.
#[tokio::test]
#[ignore = "requires docker"]
async fn a_table_job_copies_a_table_again_while_it_streams() -> Result<()> {
    use sources::snapshot_jobs::{JobOrigin, JobState, JobStore};
    let _probe = PROBED_RUN.read().await;
    let (db, client) = pg_setup("snap_job").await?;
    client
        .batch_execute(
            "CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT NOT NULL); \
             INSERT INTO t SELECT g, 0 FROM generate_series(1, 3000) g",
        )
        .await?;
    let backend = test_common::make_storage_backend().await;
    let src = pg_source(
        &db,
        &client,
        "snap_job",
        &["public.t"],
        SnapshotCfg {
            mode: SnapshotMode::Never,
            ..chunked_cfg(40)
        },
        backend.clone(),
    )
    .await?;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let (tx, mut rx) = committing_channel(&src, &ckpt, &src.id, 4096);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;
    // The stream runs before the job is asked for.
    tokio::time::sleep(Duration::from_secs(2)).await;

    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writer = spawn_writer(pg_admin_dsn(&db).await, 3000, Arc::clone(&stop));
    let jobs = JobStore::new(backend.clone(), &src.id);
    let (job, created) = jobs
        .create("first", JobOrigin::Rest, vec!["public.t".into()])
        .await?;
    assert!(created);

    let mut model = Model::default();
    let mut writer = Some(writer);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(180);
    loop {
        let item =
            tokio::time::timeout(Duration::from_millis(200), rx.recv()).await;
        let quiet = item.is_err();
        match item {
            Ok(Some(SourceItem::Event(ev))) => model.apply(&ev),
            Ok(Some(_)) | Err(_) => {}
            Ok(None) => break,
        }
        if writer.is_some() && model.reads >= 1500 {
            stop.store(true, std::sync::atomic::Ordering::SeqCst);
            assert!(writer.take().unwrap().await?? > 0);
        }
        let state = jobs.get(job.id).await?.map(|(_, r)| r.state);
        if writer.is_none()
            && quiet
            && state == Some(JobState::Done)
            && model.rows == table_rows(&client).await?
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "job {state:?}, reads {}",
            model.reads
        );
    }
    handle.stop();
    let _ = handle.join().await;
    assert!(model.regressions.is_empty(), "{:#?}", model.regressions);
    assert!(model.reads >= 2900, "reads {}", model.reads);
    let done = jobs.get(job.id).await?.unwrap().1;
    assert!(done.rows >= 2900 && done.done_at.is_some(), "{done:?}");

    drop_slot(&client, &src).await;
    pg_drop_db(&db).await;
    Ok(())
}

/// A table job interrupted part way resumes at its sink's progress after a
/// restart: no row is lost and the copy does not start over.
#[tokio::test]
#[ignore = "requires docker"]
async fn an_interrupted_table_job_resumes_at_its_progress() -> Result<()> {
    use sources::snapshot_jobs::{JobOrigin, JobState, JobStore};
    let _probe = PROBED_RUN.read().await;
    let (db, client) = pg_setup("snap_job_resume").await?;
    client
        .batch_execute(
            "CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT NOT NULL); \
             INSERT INTO t SELECT g, 0 FROM generate_series(1, 20000) g; \
             CREATE TABLE noise (id BIGSERIAL PRIMARY KEY)",
        )
        .await?;
    let backend = test_common::make_storage_backend().await;
    let src = pg_source(
        &db,
        &client,
        "snap_job_resume",
        &["public.t"],
        SnapshotCfg {
            mode: SnapshotMode::Never,
            ..chunked_cfg(20)
        },
        backend.clone(),
    )
    .await?;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let jobs = JobStore::new(backend.clone(), &src.id);

    // Run 1: part of the job.
    let (tx, mut rx) = committing_channel(&src, &ckpt, &src.id, 4096);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let (job, _) = jobs
        .create("resume", JobOrigin::Rest, vec!["public.t".into()])
        .await?;
    let mut first = Model::default();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
    while first.reads < 600 {
        match tokio::time::timeout_at(deadline, rx.recv()).await {
            Ok(Some(SourceItem::Event(ev))) => first.apply(&ev),
            Ok(Some(_)) => {}
            _ => panic!("run 1 ended after {} rows", first.reads),
        }
    }
    handle.stop();
    let _ = handle.join().await;
    while let Some(item) = rx.recv().await {
        if let SourceItem::Event(ev) = item {
            first.apply(&ev);
        }
    }
    assert_eq!(jobs.get(job.id).await?.unwrap().1.state, JobState::Running);

    // Run 2: the same job, from the sink's progress. Writes outside the
    // captured tables move the server's WAL meanwhile, so the stream hands
    // over idle positions before the job is polled again.
    let noise = "INSERT INTO noise DEFAULT VALUES";
    client.execute(noise, &[]).await?;
    let (tx, mut rx) = committing_channel(&src, &ckpt, &src.id, 4096);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;
    let mut second = Model::default();
    let started = tokio::time::Instant::now();
    let deadline = started + Duration::from_secs(120);
    loop {
        if started.elapsed() < Duration::from_secs(4) {
            client.execute(noise, &[]).await?;
        }
        match tokio::time::timeout(Duration::from_millis(200), rx.recv()).await
        {
            Ok(Some(SourceItem::Event(ev))) => second.apply(&ev),
            Ok(Some(_)) => {}
            Ok(None) => panic!("run 2 ended after {} rows", second.reads),
            Err(_) => {
                if jobs.get(job.id).await?.unwrap().1.state == JobState::Done {
                    break;
                }
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "run 2 never finished the job"
        );
    }
    handle.stop();
    let _ = handle.join().await;
    let copied: std::collections::BTreeSet<i64> = first
        .rows
        .keys()
        .chain(second.rows.keys())
        .copied()
        .collect();
    assert_eq!(copied.len(), 20000, "rows lost");
    assert!(
        second.reads < 20000 - first.reads + 100,
        "run 2 copied {} rows after run 1's {}: the job started over",
        second.reads,
        first.reads
    );

    drop_slot(&client, &src).await;
    pg_drop_db(&db).await;
    Ok(())
}

/// A row in the signal table and a logical message with the signal prefix
/// each queue one table job (acted on once, by id), which copies the table;
/// neither the signal row nor the message is delivered.
#[tokio::test]
#[ignore = "requires docker"]
async fn signals_queue_table_jobs_and_are_never_delivered() -> Result<()> {
    use sources::snapshot_jobs::{JobOrigin, JobState, JobStore};
    let _probe = PROBED_RUN.read().await;
    let (db, client) = pg_setup("snap_signal").await?;
    client
        .batch_execute(
            "CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT NOT NULL); \
             INSERT INTO t SELECT g, 0 FROM generate_series(1, 500) g; \
             CREATE TABLE deltaforge_signal \
               (id TEXT PRIMARY KEY, kind TEXT NOT NULL, data JSONB)",
        )
        .await?;
    let backend = test_common::make_storage_backend().await;
    let src = pg_source(
        &db,
        &client,
        "snap_signal",
        &["public.t"],
        SnapshotCfg {
            mode: SnapshotMode::Never,
            ..chunked_cfg(50)
        },
        backend.clone(),
    )
    .await?;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let (tx, mut rx) = committing_channel(&src, &ckpt, &src.id, 4096);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let jobs = JobStore::new(backend.clone(), &src.id);

    let mut reads = 0usize;
    let mut leaked = Vec::new();
    let mut wait_done = async |rx: &mut tokio::sync::mpsc::Receiver<
        SourceItem,
    >,
                               request: &str,
                               origin: JobOrigin|
           -> Result<()> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(90);
        loop {
            match tokio::time::timeout(Duration::from_millis(200), rx.recv())
                .await
            {
                Ok(Some(SourceItem::Event(ev))) => {
                    if ev.op == Op::Read {
                        reads += 1;
                    } else if ev.source.table != "t" {
                        leaked.push(format!("{:?} {}", ev.op, ev.source.table));
                    }
                }
                Ok(Some(_)) | Err(_) => {}
                Ok(None) => anyhow::bail!("the source stopped"),
            }
            if let Some(job) = jobs.by_request(request).await?
                && job.state == JobState::Done
            {
                assert_eq!(job.origin, origin);
                return Ok(());
            }
            anyhow::ensure!(
                tokio::time::Instant::now() < deadline,
                "job of {request} not done"
            );
        }
    };

    client
        .execute(
            "INSERT INTO deltaforge_signal VALUES \
             ('s1', 'snapshot', '{\"tables\": [\"public.t\"]}')",
            &[],
        )
        .await?;
    wait_done(&mut rx, "s1", JobOrigin::SignalTable).await?;
    client
        .execute(
            "SELECT pg_logical_emit_message(true, 'deltaforge_signal', \
             '{\"id\": \"m1\", \"kind\": \"snapshot\", \
               \"data\": {\"tables\": [\"public.t\"]}}')",
            &[],
        )
        .await?;
    wait_done(&mut rx, "m1", JobOrigin::SignalMessage).await?;
    handle.stop();
    let _ = handle.join().await;
    assert_eq!(reads, 1000, "two copies of 500 rows");
    assert!(leaked.is_empty(), "delivered: {leaked:?}");
    assert_eq!(jobs.list(None, 10).await?.len(), 2);

    drop_slot(&client, &src).await;
    pg_drop_db(&db).await;
    Ok(())
}

/// Cancelling a running table job stops its copy after its current chunks:
/// the job ends cancelled and no further rows of it arrive.
#[tokio::test]
#[ignore = "requires docker"]
async fn a_cancelled_table_job_stops_copying() -> Result<()> {
    use sources::snapshot_jobs::{JobOrigin, JobState, JobStore};
    let _probe = PROBED_RUN.read().await;
    let (db, client) = pg_setup("snap_job_cancel").await?;
    client
        .batch_execute(
            "CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT NOT NULL); \
             INSERT INTO t SELECT g, 0 FROM generate_series(1, 50000) g",
        )
        .await?;
    let backend = test_common::make_storage_backend().await;
    let src = pg_source(
        &db,
        &client,
        "snap_job_cancel",
        &["public.t"],
        SnapshotCfg {
            mode: SnapshotMode::Never,
            ..chunked_cfg(20)
        },
        backend.clone(),
    )
    .await?;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let (tx, mut rx) = committing_channel(&src, &ckpt, &src.id, 64);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let jobs = JobStore::new(backend.clone(), &src.id);
    let (job, _) = jobs
        .create("cancel", JobOrigin::Rest, vec!["public.t".into()])
        .await?;
    let mut reads = 0usize;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while reads < 200 {
        match tokio::time::timeout_at(deadline, rx.recv()).await {
            Ok(Some(SourceItem::Event(ev))) if ev.op == Op::Read => reads += 1,
            Ok(Some(_)) => {}
            _ => panic!("the job copied {reads} rows"),
        }
    }
    jobs.cancel(job.id).await?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        match tokio::time::timeout(Duration::from_millis(200), rx.recv()).await
        {
            Ok(Some(SourceItem::Event(ev))) if ev.op == Op::Read => reads += 1,
            Ok(Some(_)) | Err(_) => {}
            Ok(None) => panic!("the source stopped"),
        }
        if jobs.get(job.id).await?.unwrap().1.state == JobState::Cancelled {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "not cancelled");
    }
    let at_cancel = reads;
    tokio::time::sleep(Duration::from_secs(3)).await;
    while let Ok(item) = rx.try_recv() {
        if let SourceItem::Event(ev) = item
            && ev.op == Op::Read
        {
            reads += 1;
        }
    }
    handle.stop();
    let _ = handle.join().await;
    assert!(reads < 50_000, "copied every row ({reads})");
    assert!(
        reads - at_cancel <= 8 * 20,
        "{} rows after cancel",
        reads - at_cancel
    );

    drop_slot(&client, &src).await;
    pg_drop_db(&db).await;
    Ok(())
}
