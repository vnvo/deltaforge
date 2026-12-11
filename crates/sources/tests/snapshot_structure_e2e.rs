//! Structural evidence for the durable snapshot queue
//! (`docs/design/snapshot-durable-queue.md`, section 15): the durable
//! operations of one complete snapshot generation, counted on the real
//! storage path, at 10, 30 and 90 tables, on both engines.
//!
//! - control writes: exactly 5 (allocate, seal, adoption done, rows
//!   produced, completed);
//! - plan writes: one create per table, and one delete per table after
//!   completion;
//! - plan reads: whole page walks over the plan, linear in pages;
//! - ownership checks: exactly one control read per publish (every chunk,
//!   plus the start and terminal barriers);
//! - other control reads: bounded by a constant (decision, adoption and
//!   completion polls);
//! - boundary bytes: constant per boundary; progress writes: none.
//!
//! Run with:
//! `cargo test -p sources --test snapshot_structure_e2e -- --include-ignored --nocapture --test-threads=1`

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use checkpoints::{CheckpointStore, MemCheckpointStore};
use deltaforge_config::{SnapshotCfg, SnapshotMode};
use deltaforge_core::{Op, Source, SourceItem};
use mysql_async::prelude::Queryable;
use scale_harness::counting::CountingBackend;
use storage::ArcStorageBackend;

mod test_common;
use test_common::{
    MYSQL_CDC_USER, acked_channel, pg_admin_dsn, pg_drop_db, pg_setup,
    snapshot_state,
};

const SIZES: [u64; 3] = [10, 30, 90];
const PAGE: usize = 10;

/// What one complete generation did.
#[derive(Debug)]
struct Counts {
    tables: u64,
    slots: BTreeMap<(&'static str, String), u64>,
    /// Every counted primitive's calls (the registry's included).
    ops: BTreeMap<&'static str, u64>,
    shape: sources::snapshot_probe::SnapshotShape,
}

impl Counts {
    fn slot(&self, primitive: &str, ns: &str) -> u64 {
        self.slots
            .iter()
            .filter(|((p, n), _)| *p == primitive && n == ns)
            .map(|(_, c)| c)
            .sum()
    }
}

/// The point-in-time strategy, whose structure these tests measure.
fn cfg() -> SnapshotCfg {
    SnapshotCfg {
        mode: SnapshotMode::Initial,
        strategy: deltaforge_config::SnapshotStrategy::PointInTime,
        discovery_page_size: PAGE,
        max_parallel_tables: 3,
        ..Default::default()
    }
}

/// Drive `src` (over `counting`) through one complete generation of
/// `tables` single-row tables; `inner` is the uncounted backend polled for
/// completion.
async fn complete<S>(
    src: &S,
    id: &str,
    tables: u64,
    counting: &CountingBackend,
    inner: &ArcStorageBackend,
) -> Result<Counts>
where
    S: Source + Clone + 'static,
{
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    sources::snapshot_probe::reset();
    counting.reset();
    let (tx, mut rx) = acked_channel(src, &ckpt, id, 8192);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;
    let mut reads = 0;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(300);
    while reads < tables {
        match tokio::time::timeout_at(deadline, rx.recv()).await {
            Ok(Some(SourceItem::Event(ev))) if ev.op == Op::Read => reads += 1,
            Ok(Some(_)) => continue,
            other => {
                anyhow::bail!("{id}: no more rows after {reads}: {other:?}")
            }
        }
    }
    loop {
        if snapshot_state(inner, id).await.map(|s| s.0)
            == Some("completed".into())
        {
            break;
        }
        anyhow::ensure!(
            tokio::time::Instant::now() < deadline,
            "{id}: never completed"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // Let the completion's plan reclamation finish.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let counts = Counts {
        tables,
        slots: counting.slot_ops(),
        ops: counting
            .ops()
            .into_iter()
            .map(|(p, s)| (p, s.calls))
            .collect(),
        shape: sources::snapshot_probe::shape(),
    };
    handle.stop();
    let _ = handle.join().await;
    Ok(counts)
}

/// The section-15 formulas, for one engine over the three sizes.
fn assert_structure(engine: &str, runs: &[Counts]) {
    let walks: Vec<u64> = runs
        .iter()
        .map(|c| c.slot("slot_list", "snapshot_plan"))
        .collect();
    for c in runs {
        let n = c.tables;
        let what = format!("{engine} n={n}");
        eprintln!(
            "{what}: control create={} cas={} get={}, plan create={} \
             delete={} list={}, owner checks={}, boundaries={} ({} bytes), \
             progress writes={}",
            c.slot("slot_create", "snapshot_state"),
            c.slot("slot_cas", "snapshot_state"),
            c.slot("slot_get", "snapshot_state"),
            c.slot("slot_create", "snapshot_plan"),
            c.slot("slot_delete", "snapshot_plan"),
            c.slot("slot_list", "snapshot_plan"),
            c.shape.owner_checks,
            c.shape.boundaries,
            c.shape.boundary_bytes,
            c.shape.progress_writes,
        );
        // Control writes: allocate, then seal, adoption, rows, completed.
        assert_eq!(c.slot("slot_create", "snapshot_state"), 1, "{what}");
        assert_eq!(c.slot("slot_cas", "snapshot_state"), 4, "{what}");
        // Plan writes: one item per table, deleted after completion.
        assert_eq!(c.slot("slot_create", "snapshot_plan"), n, "{what}");
        assert_eq!(c.slot("slot_delete", "snapshot_plan"), n, "{what}");
        assert_eq!(c.slot("slot_cas", "snapshot_plan"), 0, "{what}");
        // One ownership check per publish: every chunk and both barriers.
        assert_eq!(c.shape.owner_checks, c.shape.boundaries + 2, "{what}");
        // Every other control read is a constant (decision, adoption and
        // completion polls), independent of the table count.
        let other = c.slot("slot_get", "snapshot_state") - c.shape.owner_checks;
        assert!(other <= 40, "{what}: {other} other control reads");
        // O(1) boundaries; no progress record, no per-table frontier.
        // The invariant is a bounded, table-count-independent size (linearity
        // in table count is asserted separately below). 320 bytes holds a
        // MySQL boundary checkpoint at about 257 bytes: file, offset, the
        // exact GTID set with its `gtid_format`, lineage and the snapshot
        // marker. A point-in-time boundary adds its copy cursor: the last
        // plan key taken and one per table a worker is in (at most
        // `max_parallel_tables`, each key at most 160 bytes here). A
        // frontier or a per-table list (tens of bytes per table) would still
        // fail it.
        assert!(c.shape.boundaries >= n, "{what}");
        let lanes = cfg().max_parallel_tables as u64;
        assert!(
            c.shape.boundary_bytes / c.shape.boundaries.max(1)
                <= 320 + (lanes + 1) * 160,
            "{what}: {} bytes per boundary",
            c.shape.boundary_bytes / c.shape.boundaries.max(1)
        );
        assert_eq!(c.shape.progress_writes, 0, "{what}");
        assert_eq!(c.shape.frontier_tables, 0, "{what}");
    }
    // Plan reads are whole page walks: linear in pages (30 -> 90 tables is
    // three times the pages 10 -> 30 adds).
    assert_eq!(
        walks[2] - walks[1],
        3 * (walks[1] - walks[0]),
        "{engine}: plan page reads {walks:?}"
    );
    // Every primitive class (the registry's and the activation records'
    // among them) grows at most linearly in the table count: 30 -> 90 tables
    // adds at most three times what 10 -> 30 adds (a constant's jitter
    // aside).
    let classes: std::collections::BTreeSet<&str> =
        runs.iter().flat_map(|c| c.ops.keys().copied()).collect();
    for p in classes {
        let at = |i: usize| runs[i].ops.get(p).copied().unwrap_or(0);
        eprintln!("{engine}: {p} calls {:?}", [at(0), at(1), at(2)]);
        assert!(
            at(2).saturating_sub(at(1)) <= 3 * at(1).saturating_sub(at(0)) + 4,
            "{engine}: {p} grows faster than linearly: {:?}",
            [at(0), at(1), at(2)]
        );
    }
    // Bytes per boundary do not grow with the table count: only longer
    // names and numbers, per copy-cursor key (the last taken and one per
    // lane, which are fuller on average over a longer copy). A per-table
    // list would add thousands of bytes at 90 tables.
    let per = |c: &Counts| c.shape.boundary_bytes / c.shape.boundaries.max(1);
    let keys = cfg().max_parallel_tables as u64 + 1;
    assert!(
        per(&runs[2]) <= per(&runs[0]) + 16 * keys,
        "{engine}: bytes per boundary grew: {} -> {}",
        per(&runs[0]),
        per(&runs[2])
    );
}

/// The snapshot probe is process-global: one generation at a time.
static RUN: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[tokio::test]
#[ignore = "requires docker"]
async fn postgres_generation_operations_are_structurally_linear() -> Result<()>
{
    let _run = RUN.lock().await;
    let mut runs = Vec::new();
    for n in SIZES {
        let (db, client) = pg_setup(&format!("struct{n}")).await?;
        for i in 0..n {
            client
                .batch_execute(&format!(
                    "CREATE TABLE st_{i:03} (id INT PRIMARY KEY); \
                     INSERT INTO st_{i:03} VALUES (1);"
                ))
                .await?;
        }
        let id = format!("struct{n}");
        sources::postgres::postgres_publication::fixtures::recreate_registered(
            &client,
            &format!("pub_{id}"),
            &[],
        )
        .await?;
        let inner = test_common::make_storage_backend().await;
        let counting = Arc::new(CountingBackend::new(inner.clone()));
        let src = sources::postgres::PostgresSource {
            max_message_size: None,
            activation_capture_concurrency: 0,
            max_stream_relations:
                deltaforge_config::DEFAULT_MAX_STREAM_RELATIONS,
            idle_checkpoint_secs:
                deltaforge_config::DEFAULT_IDLE_CHECKPOINT_SECS,
            id: id.clone(),
            dsn: pg_admin_dsn(&db).await.into(),
            slot: format!("slot_{id}"),
            publication: format!("pub_{id}"),
            tables: vec!["public.st_*".into()],
            tenant: "acme".into(),
            pipeline: "test".into(),
            // One store for the registry and the activation records (and
            // the snapshot state): the authority production builds, which
            // atomic baselines require.
            registry: storage::DurableSchemaRegistry::new(
                counting.clone() as storage::ArcStorageBackend
            )
            .await?,
            registry_scope:
                sources::registry_scope::SharedRegistryScope::default(),
            backend: counting.clone(),
            outbox_prefixes: common::AllowList::default(),
            snapshot_cfg: cfg(),
            on_schema_drift: deltaforge_config::OnSchemaDrift::Adapt,
            table_options: Default::default(),
            rotation: None,
            snapshot_cohort: Default::default(),
            type_mapping: deltaforge_core::TypeMapping::V2,
        };
        runs.push(complete(&src, &id, n, &counting, &inner).await?);
        client
            .execute("SELECT pg_drop_replication_slot($1)", &[&src.slot])
            .await
            .ok();
        pg_drop_db(&db).await;
    }
    assert_structure("postgres", &runs);
    Ok(())
}

#[tokio::test]
#[ignore = "requires docker"]
async fn mysql_generation_operations_are_structurally_linear() -> Result<()> {
    let _run = RUN.lock().await;
    let mut runs = Vec::new();
    let mut opened_by_size = Vec::new();
    for n in SIZES {
        let (db, pool, _dsn) =
            test_common::mysql_setup(&format!("struct{n}")).await?;
        let mut conn = pool.get_conn().await?;
        conn.query_drop(format!("USE {db}")).await?;
        for i in 0..n {
            conn.query_drop(format!(
                "CREATE TABLE st_{i:03} (id INT PRIMARY KEY); \
                 INSERT INTO st_{i:03} VALUES (1);"
            ))
            .await?;
        }
        conn.query_drop(format!(
            "GRANT SELECT ON {db}.* TO '{MYSQL_CDC_USER}'@'%'"
        ))
        .await?;
        let id = format!("struct{n}");
        let inner = test_common::make_storage_backend().await;
        let counting = Arc::new(CountingBackend::new(inner.clone()));
        let src = sources::mysql::MySqlSource {
            id: id.clone(),
            dsn: test_common::mysql_cdc_dsn(&db).await.into(),
            tables: vec![format!("{db}.st_*")],
            tenant: "acme".into(),
            pipeline: "test".into(),
            // One store for the registry and the activation records (and
            // the snapshot state): the authority production builds, which
            // atomic baselines require.
            registry: storage::DurableSchemaRegistry::new(
                counting.clone() as storage::ArcStorageBackend
            )
            .await?,
            registry_scope:
                sources::registry_scope::SharedRegistryScope::default(),
            outbox_tables: common::AllowList::default(),
            snapshot_cfg: cfg(),
            backend: counting.clone(),
            on_schema_drift: deltaforge_config::OnSchemaDrift::Adapt,
            table_options: Default::default(),
            rotation: None,
            snapshot_cohort: Default::default(),
            proofs: Default::default(),
            type_mapping: deltaforge_core::TypeMapping::V2,
            decode_workers: None,
            selection_cache_bytes: None,
        };
        // The connections of the generation, baselines included.
        let root = test_common::mysql_root_dsn().await;
        test_common::mysql_connections_reset(&id);
        let before = test_common::mysql_server_connections(&root).await;
        runs.push(complete(&src, &id, n, &counting, &inner).await?);
        let opened =
            test_common::mysql_server_connections(&root).await - before;
        let peaks = test_common::mysql_connections(&id);
        eprintln!(
            "snapshot of {n} tables: {opened} server connections opened; \
             peaks {peaks:?}"
        );
        // Lock + max_parallel_tables workers.
        test_common::assert_mysql_connection_bounds("snapshot", &peaks, 4);
        opened_by_size.push(opened);
        test_common::mysql_drop_db(&pool, &db).await;
    }
    // Not one connection per table: 9 times the tables open at most a few
    // more connections (timing: idle expiry, reconnects).
    assert!(
        opened_by_size[2] <= opened_by_size[0] + 8,
        "connections opened by size {SIZES:?}: {opened_by_size:?}"
    );
    assert_structure("mysql", &runs);
    Ok(())
}
