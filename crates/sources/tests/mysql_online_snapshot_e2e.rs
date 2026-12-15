//! MySQL online snapshots: tables copied in key-ordered chunks while the
//! binlog streams. Run with:
//! `cargo test -p sources --test mysql_online_snapshot_e2e -- --include-ignored --nocapture --test-threads=1`

use anyhow::Result;
use checkpoints::{CheckpointStore, MemCheckpointStore};
use common::AllowList;
use ctor::dtor;
use deltaforge_config::{SnapshotCfg, SnapshotMode, SnapshotStrategy};
use deltaforge_core::{Event, Op, Source, SourceItem};
use mysql_async::Pool as MySQLPool;
use mysql_async::prelude::Queryable;
use sources::mysql::MySqlSource;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use storage::ArcStorageBackend;
use tokio::sync::mpsc;
use tokio::time::Duration;

mod test_common;
use test_common::{
    MYSQL_CONTAINER, acked_channel, committing_channel, mysql_cdc_dsn,
    mysql_drop_db, mysql_setup, snapshot_state,
};

#[dtor]
fn cleanup() {
    if let Some((c, _)) = MYSQL_CONTAINER.get() {
        std::process::Command::new("docker")
            .args(["rm", "-f", c.id()])
            .output()
            .ok();
    }
}

/// Tests that change the server's global settings take it for writing.
static SERVER: tokio::sync::RwLock<()> = tokio::sync::RwLock::const_new(());

fn online_cfg(chunk_size: usize) -> SnapshotCfg {
    SnapshotCfg {
        mode: SnapshotMode::Initial,
        strategy: SnapshotStrategy::Online,
        chunk_size,
        ..Default::default()
    }
}

async fn source(
    backend: ArcStorageBackend,
    id: &str,
    db: &str,
    tables: &[&str],
    snapshot_cfg: SnapshotCfg,
) -> MySqlSource {
    MySqlSource {
        id: id.into(),
        dsn: mysql_cdc_dsn(db).await.into(),
        tables: tables.iter().map(|t| format!("{db}.{t}")).collect(),
        tenant: "acme".into(),
        pipeline: "test".into(),
        registry: test_common::registry_on(&backend).await,
        registry_scope: sources::registry_scope::SharedRegistryScope::default(),
        outbox_tables: AllowList::default(),
        snapshot_cfg,
        backend,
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
    rows: BTreeMap<i64, i64>,
    seen: HashMap<i64, (i64, bool)>,
    regressions: Vec<String>,
    reads: usize,
}

impl Model {
    fn apply(&mut self, ev: &Event) {
        if ev.source.table != "t" {
            return;
        }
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

async fn table_rows(pool: &MySQLPool, db: &str) -> Result<BTreeMap<i64, i64>> {
    let mut conn = pool.get_conn().await?;
    let rows: Vec<(i64, i64)> =
        conn.query(format!("SELECT id, v FROM {db}.t")).await?;
    Ok(rows.into_iter().collect())
}

/// `{db}.t` rows 1..=n, each with `v` 0.
async fn seed(conn: &mut mysql_async::Conn, db: &str, n: i64) -> Result<()> {
    let mut from = 1;
    while from <= n {
        let to = (from + 999).min(n);
        let values = (from..=to)
            .map(|i| format!("({i}, 0)"))
            .collect::<Vec<_>>()
            .join(",");
        conn.query_drop(format!("INSERT INTO {db}.t VALUES {values}"))
            .await?;
        from = to + 1;
    }
    Ok(())
}

/// Writes against `{db}.t` until stopped, each with a larger `v`: updates,
/// deletes, inserts and multi-row transactions that stay open across reads.
fn spawn_writer(
    pool: MySQLPool,
    db: String,
    keys: i64,
    stop: Arc<AtomicBool>,
) -> tokio::task::JoinHandle<Result<u64>> {
    tokio::spawn(async move {
        let mut conn = pool.get_conn().await?;
        conn.query_drop(format!("USE {db}")).await?;
        let mut writes = 0u64;
        let mut v = 1_000_000i64;
        let mut next_id = keys + 1;
        while !stop.load(Ordering::SeqCst) {
            v += 1;
            let id = 1 + (rand::random::<u64>() % keys as u64) as i64;
            match rand::random::<u8>() % 10 {
                0..=5 => {
                    conn.exec_drop("UPDATE t SET v = ? WHERE id = ?", (v, id))
                        .await?;
                }
                6 => {
                    conn.exec_drop("DELETE FROM t WHERE id = ?", (id,)).await?;
                }
                7 => {
                    // Back, if deleted, with a newer state.
                    conn.exec_drop(
                        "INSERT INTO t (id, v) VALUES (?, ?) AS n \
                         ON DUPLICATE KEY UPDATE v = n.v",
                        (id, v),
                    )
                    .await?;
                }
                8 => {
                    conn.exec_drop(
                        "INSERT INTO t (id, v) VALUES (?, ?)",
                        (next_id, v),
                    )
                    .await?;
                    next_id += 1;
                }
                _ => {
                    // A transaction open across a chunk's read.
                    let other =
                        1 + (rand::random::<u64>() % keys as u64) as i64;
                    conn.query_drop(format!(
                        "BEGIN; UPDATE t SET v = {v} WHERE id = {id}; \
                         DO SLEEP(0.02); UPDATE t SET v = {} WHERE id = \
                         {other}; COMMIT",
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

/// A running writer, stopped once the consumer received `after` reads.
struct Writer {
    task: tokio::task::JoinHandle<Result<u64>>,
    stop: Arc<AtomicBool>,
    after: usize,
}

/// Read `rx` into `model` until the generation completed, the writer
/// finished and the consumer holds the table's state.
async fn run_to_source_state(
    rx: &mut mpsc::Receiver<SourceItem>,
    model: &mut Model,
    backend: &ArcStorageBackend,
    source_id: &str,
    pool: &MySQLPool,
    db: &str,
    mut writer: Option<Writer>,
) -> Result<()> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(240);
    loop {
        let item =
            tokio::time::timeout(Duration::from_millis(200), rx.recv()).await;
        let quiet = item.is_err();
        match item {
            Ok(Some(SourceItem::Event(ev))) => model.apply(&ev),
            Ok(Some(_)) | Err(_) => {}
            Ok(None) => anyhow::bail!("the source stopped"),
        }
        if writer.as_ref().is_some_and(|w| model.reads >= w.after)
            && let Some(w) = writer.take()
        {
            w.stop.store(true, Ordering::SeqCst);
            assert!(w.task.await?? > 0, "the writer wrote nothing");
        }
        let completed = snapshot_state(backend, source_id).await.map(|s| s.0)
            == Some("completed".into());
        if writer.is_none()
            && completed
            && quiet
            && model.rows == table_rows(pool, db).await?
        {
            return Ok(());
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the consumer never reached the table's state (completed: \
             {completed}, reads: {})",
            model.reads
        );
    }
}

/// A table copied in chunks while it is updated, deleted from, inserted into
/// and written by transactions open across the reads: a consumer applying
/// the events in order ends with every key at the table's state, and no key
/// ever goes back to an older state.
#[tokio::test]
#[ignore = "requires docker"]
async fn an_online_snapshot_never_goes_back_and_ends_at_the_source_state()
-> Result<()> {
    let _server = SERVER.read().await;
    let (db, pool, _) = mysql_setup("online_order").await?;
    let mut conn = pool.get_conn().await?;
    conn.query_drop(format!(
        "CREATE TABLE {db}.t (id BIGINT PRIMARY KEY, v BIGINT NOT NULL)"
    ))
    .await?;
    seed(&mut conn, &db, 2000).await?;
    let backend = test_common::make_storage_backend().await;
    let src =
        source(backend.clone(), "online-order", &db, &["t"], online_cfg(50))
            .await;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let (tx, mut rx) = acked_channel(&src, &ckpt, &src.id, 4096);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;

    let stop = Arc::new(AtomicBool::new(false));
    let writer =
        spawn_writer(pool.clone(), db.clone(), 2000, Arc::clone(&stop));
    let mut model = Model::default();
    let ran = run_to_source_state(
        &mut rx,
        &mut model,
        &backend,
        &src.id,
        &pool,
        &db,
        Some(Writer {
            task: writer,
            stop,
            after: 1000,
        }),
    )
    .await;
    handle.stop();
    let _ = handle.join().await;
    ran?;
    assert!(model.regressions.is_empty(), "{:#?}", model.regressions);
    assert_eq!(model.rows, table_rows(&pool, &db).await?);

    mysql_drop_db(&pool, &db).await;
    Ok(())
}

/// Each table's snapshot is one trace, at either strategy: the table, and
/// each chunk read as its child.
#[tokio::test]
#[ignore = "requires docker"]
async fn snapshot_tables_are_traced() -> Result<()> {
    let _server = SERVER.read().await;
    test_common::record_ops();
    for (id, strategy, cfg) in [
        (
            "traced-pit",
            "point_in_time",
            SnapshotCfg {
                strategy: SnapshotStrategy::PointInTime,
                ..online_cfg(100)
            },
        ),
        ("traced-online", "online", online_cfg(100)),
    ] {
        let since = std::time::SystemTime::now();
        let (db, pool, _) = mysql_setup(&id.replace('-', "_")).await?;
        let mut conn = pool.get_conn().await?;
        conn.query_drop(format!(
            "CREATE TABLE {db}.t (id BIGINT PRIMARY KEY, v BIGINT NOT NULL)"
        ))
        .await?;
        seed(&mut conn, &db, 250).await?;
        let backend = test_common::make_storage_backend().await;
        let src = source(backend.clone(), id, &db, &["t"], cfg).await;
        let ckpt: Arc<dyn CheckpointStore> =
            Arc::new(MemCheckpointStore::new()?);
        let (tx, mut rx) = acked_channel(&src, &ckpt, &src.id, 4096);
        let handle = src.run(tx, Arc::clone(&ckpt)).await;
        let mut model = Model::default();
        let ran = run_to_source_state(
            &mut rx, &mut model, &backend, &src.id, &pool, &db, None,
        )
        .await;
        handle.stop();
        let _ = handle.join().await;
        ran?;
        assert_eq!(model.reads, 250);

        let tables =
            test_common::ops(deltaforge_core::op_trace::SNAPSHOT_TABLE, since);
        test_common::assert_table_trace(
            &tables,
            &format!("{db}.t"),
            strategy,
            250,
            100,
        );
        mysql_drop_db(&pool, &db).await;
    }
    Ok(())
}

/// The same with a window of two keys: chunks overlapped by writes are read
/// again until one is not, and the copy still ends at the source state.
#[tokio::test]
#[ignore = "requires docker"]
async fn chunks_past_their_window_bound_are_read_again() -> Result<()> {
    let _server = SERVER.read().await;
    let (db, pool, _) = mysql_setup("online_window").await?;
    let mut conn = pool.get_conn().await?;
    conn.query_drop(format!(
        "CREATE TABLE {db}.t (id BIGINT PRIMARY KEY, v BIGINT NOT NULL)"
    ))
    .await?;
    seed(&mut conn, &db, 500).await?;
    let backend = test_common::make_storage_backend().await;
    let src = source(
        backend.clone(),
        "online-window",
        &db,
        &["t"],
        SnapshotCfg {
            max_window_keys: 2,
            ..online_cfg(25)
        },
    )
    .await;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let (tx, mut rx) = acked_channel(&src, &ckpt, &src.id, 4096);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;

    let stop = Arc::new(AtomicBool::new(false));
    let writer = spawn_writer(pool.clone(), db.clone(), 500, Arc::clone(&stop));
    let mut model = Model::default();
    let ran = run_to_source_state(
        &mut rx,
        &mut model,
        &backend,
        &src.id,
        &pool,
        &db,
        Some(Writer {
            task: writer,
            stop,
            after: 250,
        }),
    )
    .await;
    handle.stop();
    let _ = handle.join().await;
    ran?;
    assert!(model.regressions.is_empty(), "{:#?}", model.regressions);

    mysql_drop_db(&pool, &db).await;
    Ok(())
}

/// A column added to the table while it is copied: chunks read across the
/// change are read again with the new schema, and the copy ends at the
/// source state.
#[tokio::test]
#[ignore = "requires docker"]
async fn a_table_altered_while_copied_is_read_with_its_new_columns()
-> Result<()> {
    let _server = SERVER.read().await;
    let (db, pool, _) = mysql_setup("online_ddl").await?;
    let mut conn = pool.get_conn().await?;
    conn.query_drop(format!(
        "CREATE TABLE {db}.t (id BIGINT PRIMARY KEY, v BIGINT NOT NULL)"
    ))
    .await?;
    seed(&mut conn, &db, 3000).await?;
    let backend = test_common::make_storage_backend().await;
    let src =
        source(backend.clone(), "online-ddl", &db, &["t"], online_cfg(20))
            .await;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let (tx, mut rx) = acked_channel(&src, &ckpt, &src.id, 8192);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;

    let mut model = Model::default();
    let mut with_column = 0usize;
    let mut altered = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(240);
    loop {
        let item =
            tokio::time::timeout(Duration::from_millis(200), rx.recv()).await;
        let quiet = item.is_err();
        if let Ok(Some(SourceItem::Event(ev))) = &item {
            model.apply(ev);
            if ev.op == Op::Read
                && ev.after.as_ref().is_some_and(|r| {
                    test_common::row_view(r).get("c").is_some()
                })
            {
                with_column += 1;
            }
        }
        if matches!(item, Ok(None)) {
            anyhow::bail!("the source stopped");
        }
        if !altered && model.reads >= 1000 {
            conn.query_drop(format!(
                "ALTER TABLE {db}.t ADD COLUMN c INT NOT NULL DEFAULT 7"
            ))
            .await?;
            conn.query_drop(format!("UPDATE {db}.t SET v = 5 WHERE id = 2999"))
                .await?;
            altered = true;
        }
        let completed = snapshot_state(&backend, &src.id).await.map(|s| s.0)
            == Some("completed".into());
        if altered
            && completed
            && quiet
            && model.rows == table_rows(&pool, &db).await?
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "never reached the source state (reads {})",
            model.reads
        );
    }
    handle.stop();
    let _ = handle.join().await;
    assert!(model.regressions.is_empty(), "{:#?}", model.regressions);
    assert!(with_column > 0, "no row was read with the added column");

    mysql_drop_db(&pool, &db).await;
    Ok(())
}

/// An online snapshot stopped part way resumes at the sink's progress in the
/// same generation, without copying from the start.
#[tokio::test]
#[ignore = "requires docker"]
async fn an_interrupted_online_snapshot_resumes_at_its_progress() -> Result<()>
{
    let _server = SERVER.read().await;
    let (db, pool, _) = mysql_setup("online_resume").await?;
    let mut conn = pool.get_conn().await?;
    conn.query_drop(format!(
        "CREATE TABLE {db}.t (id BIGINT PRIMARY KEY, v BIGINT NOT NULL)"
    ))
    .await?;
    seed(&mut conn, &db, 20000).await?;
    conn.query_drop(format!(
        "CREATE TABLE {db}.noise (id BIGINT AUTO_INCREMENT PRIMARY KEY)"
    ))
    .await?;
    let backend = test_common::make_storage_backend().await;
    let src = source(
        backend.clone(),
        "online-resume",
        &db,
        &["t"],
        online_cfg(20),
    )
    .await;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);

    // Run 1: part of the table, with commits to it while it runs.
    let (tx, mut rx) = committing_channel(&src, &ckpt, &src.id, 4096);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;
    let mut first = Model::default();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
    while first.reads < 600 {
        match tokio::time::timeout_at(deadline, rx.recv()).await {
            Ok(Some(SourceItem::Event(ev))) => first.apply(&ev),
            Ok(Some(_)) => {}
            _ => panic!("run 1 ended after {} rows", first.reads),
        }
        if first.reads % 100 == 0 {
            conn.query_drop(format!(
                "UPDATE {db}.t SET v = v + 1 WHERE id = 20000"
            ))
            .await?;
        }
    }
    handle.stop();
    let _ = handle.join().await;
    while let Some(item) = rx.recv().await {
        if let SourceItem::Event(ev) = item {
            first.apply(&ev);
        }
    }
    assert_eq!(
        snapshot_state(&backend, &src.id).await,
        Some(("running".into(), 1))
    );

    // Run 2: the same generation, from the sink's progress, while other
    // tables are written (positions without progress must not replace it).
    conn.query_drop(format!("INSERT INTO {db}.noise VALUES ()"))
        .await?;
    let (tx, mut rx) = committing_channel(&src, &ckpt, &src.id, 4096);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;
    let mut second = Model::default();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(180);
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
                // A position after the terminal: this channel commits
                // barriers on their own, so the terminal's commit can be
                // overtaken by the last chunk's.
                conn.query_drop(format!("INSERT INTO {db}.noise VALUES ()"))
                    .await?;
            }
        }
        if second.reads < 200 {
            conn.query_drop(format!("INSERT INTO {db}.noise VALUES ()"))
                .await?;
        }
        if tokio::time::Instant::now() >= deadline {
            let raw = ckpt
                .get_raw(&format!(
                    "{}::sink::{}",
                    src.id,
                    test_common::TEST_SINK
                ))
                .await?;
            panic!(
                "run 2 never completed: state {:?}, sink {:?}",
                snapshot_state(&backend, &src.id).await,
                raw.map(|r| String::from_utf8_lossy(&r).into_owned())
            );
        }
    }
    handle.stop();
    let _ = handle.join().await;
    let copied: BTreeSet<i64> = first
        .rows
        .keys()
        .chain(second.rows.keys())
        .copied()
        .collect();
    let want: BTreeSet<i64> = (1..=20000).collect();
    let missing: Vec<i64> = want.difference(&copied).copied().collect();
    assert!(
        missing.is_empty() && copied.len() == want.len(),
        "missing {} ({:?}..{:?}); run 1 read {}, run 2 read {}",
        missing.len(),
        missing.first(),
        missing.last(),
        first.reads,
        second.reads,
    );
    assert!(
        second.reads < 20000 - first.reads + 100,
        "run 2 copied {} rows after run 1's {}: it started over",
        second.reads,
        first.reads
    );

    mysql_drop_db(&pool, &db).await;
    Ok(())
}

/// Composite keys with text (a case-insensitive collation, trailing
/// spaces), and single and double precision float keys: every row is
/// copied once, in key order, chunk after chunk, with the exact key values.
#[tokio::test]
#[ignore = "requires docker"]
async fn composite_text_and_float_keys_are_copied_exactly_once() -> Result<()> {
    let _server = SERVER.read().await;
    let (db, pool, _) = mysql_setup("online_keys").await?;
    let mut conn = pool.get_conn().await?;
    conn.query_drop(format!(
        "CREATE TABLE {db}.c (a INT NOT NULL, b VARCHAR(16) COLLATE \
         utf8mb4_general_ci NOT NULL, x INT, PRIMARY KEY (a, b))"
    ))
    .await?;
    let texts = ["a", "B", "a ", "b c", "Z", "é", "ß", "zz", "Ab"];
    for a in 0..6 {
        for (i, b) in texts.iter().enumerate() {
            // Under this collation "a" and "a " are one key: the second is
            // skipped.
            conn.exec_drop(
                format!("INSERT IGNORE INTO {db}.c VALUES (?, ?, ?)"),
                (a, *b, i as i64),
            )
            .await?;
        }
    }
    conn.query_drop(format!(
        "CREATE TABLE {db}.d (k DOUBLE PRIMARY KEY, x INT)"
    ))
    .await?;
    conn.query_drop(format!(
        "CREATE TABLE {db}.f (k FLOAT PRIMARY KEY, x INT)"
    ))
    .await?;
    let doubles = [
        -1e300,
        -2.5,
        -0.0,
        0.1,
        0.30000000000000004,
        0.3,
        1.0 / 3.0,
        5e-324,
        1e300,
    ];
    for (i, k) in doubles.iter().enumerate() {
        conn.exec_drop(
            format!("INSERT INTO {db}.d VALUES (?, ?)"),
            (*k, i as i64),
        )
        .await?;
        if (*k as f32).is_finite() {
            conn.exec_drop(
                format!("INSERT IGNORE INTO {db}.f VALUES (?, ?)"),
                (*k as f32, i as i64),
            )
            .await?;
        }
    }
    let expect = |sql: String| {
        let pool = pool.clone();
        async move {
            let mut c = pool.get_conn().await?;
            let n: Option<u64> = c.query_first(sql).await?;
            anyhow::Ok(n.unwrap_or_default() as usize)
        }
    };
    let want = [
        ("c", expect(format!("SELECT COUNT(*) FROM {db}.c")).await?),
        ("d", expect(format!("SELECT COUNT(*) FROM {db}.d")).await?),
        ("f", expect(format!("SELECT COUNT(*) FROM {db}.f")).await?),
    ];

    let backend = test_common::make_storage_backend().await;
    let src = source(
        backend.clone(),
        "online-keys",
        &db,
        &["c", "d", "f"],
        online_cfg(2),
    )
    .await;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let (tx, mut rx) = acked_channel(&src, &ckpt, &src.id, 1024);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;
    let mut reads: BTreeMap<String, Vec<serde_json::Value>> = BTreeMap::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
    loop {
        match tokio::time::timeout(Duration::from_millis(200), rx.recv()).await
        {
            // DDL events (any database on the server) are not rows.
            Ok(Some(SourceItem::Event(ev)))
                if ev.op == Op::Read && ev.ddl.is_none() =>
            {
                reads
                    .entry(ev.source.table.clone())
                    .or_default()
                    .push(test_common::row_view(ev.after.as_ref().unwrap()));
            }
            Ok(Some(_)) => {}
            Ok(None) => anyhow::bail!("the source stopped"),
            Err(_) => {
                if snapshot_state(&backend, &src.id).await
                    == Some(("completed".into(), 1))
                {
                    break;
                }
            }
        }
        assert!(tokio::time::Instant::now() < deadline, "never completed");
    }
    handle.stop();
    let _ = handle.join().await;
    for (table, n) in want {
        let rows = reads.get(table).cloned().unwrap_or_default();
        assert_eq!(rows.len(), n, "{table}: {rows:#?}");
        let distinct: BTreeSet<String> =
            rows.iter().map(|r| r.to_string()).collect();
        assert_eq!(distinct.len(), n, "{table}: a row read twice");
    }
    // The doubles are their exact values.
    let ks: BTreeSet<u64> = reads["d"]
        .iter()
        .map(|r| {
            r["k"]
                .as_f64()
                .or_else(|| r["k"].as_str().and_then(|s| s.parse().ok()))
                .unwrap()
        })
        .map(|k| if k == 0.0 { 0.0f64 } else { k }.to_bits())
        .collect();
    let want: BTreeSet<u64> = doubles
        .iter()
        .map(|k| if *k == 0.0 { 0.0f64 } else { *k }.to_bits())
        .collect();
    assert_eq!(ks, want);

    mysql_drop_db(&pool, &db).await;
    Ok(())
}

/// An online snapshot needs full row images: under another, the start is
/// refused with an incident naming the setting, before any row.
#[tokio::test]
#[ignore = "requires docker"]
async fn a_row_image_other_than_full_refuses_the_start() -> Result<()> {
    let _server = SERVER.write().await;
    let (db, pool, _) = mysql_setup("online_minimal").await?;
    let mut conn = pool.get_conn().await?;
    conn.query_drop(format!("CREATE TABLE {db}.t (id INT PRIMARY KEY)"))
        .await?;
    conn.query_drop(format!("INSERT INTO {db}.t VALUES (1)"))
        .await?;
    conn.query_drop("SET GLOBAL binlog_row_image = 'MINIMAL'")
        .await?;
    let backend = test_common::make_storage_backend().await;
    let src = source(
        backend.clone(),
        "online-minimal",
        &db,
        &["t"],
        online_cfg(10),
    )
    .await;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let (tx, mut rx) = acked_channel(&src, &ckpt, &src.id, 64);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;
    let ended = tokio::time::timeout(Duration::from_secs(60), handle.join())
        .await
        .expect("the start is refused promptly");
    conn.query_drop("SET GLOBAL binlog_row_image = 'FULL'")
        .await?;
    let ended = ended.expect_err("the start is refused");
    let err = ended
        .downcast_ref::<deltaforge_core::SourceError>()
        .expect("a source error");
    let draft = err.draft().expect("an incident");
    assert_eq!(
        draft.reason_code,
        deltaforge_core::incident::ReasonCode::SnapshotRequirementUnmet
    );
    let text = format!("{ended:#}");
    assert!(
        text.contains("needs binlog_row_image = FULL")
            && text.contains("has MINIMAL"),
        "{text}"
    );
    while let Ok(item) = rx.try_recv() {
        if let SourceItem::Event(ev) = item {
            assert!(
                ev.op != Op::Read || ev.ddl.is_some(),
                "a row before the refusal"
            );
        }
    }

    mysql_drop_db(&pool, &db).await;
    Ok(())
}

/// A source that streams without a snapshot of its own, for table jobs.
async fn job_source(
    backend: ArcStorageBackend,
    id: &str,
    db: &str,
    tables: &[&str],
    chunk_size: usize,
) -> MySqlSource {
    source(
        backend,
        id,
        db,
        tables,
        SnapshotCfg {
            mode: SnapshotMode::Never,
            signal_table: format!("{db}.deltaforge_signal"),
            ..online_cfg(chunk_size)
        },
    )
    .await
}

/// A table job copies a table again while it streams and is written to: no
/// key ever goes back to an older state, the consumer ends at the table's
/// state, and the job is done once the sink holds its done mark.
#[tokio::test]
#[ignore = "requires docker"]
async fn a_table_job_copies_a_table_again_while_it_streams() -> Result<()> {
    use sources::snapshot_jobs::{JobOrigin, JobState, JobStore};
    let _server = SERVER.read().await;
    let (db, pool, _) = mysql_setup("online_job").await?;
    let mut conn = pool.get_conn().await?;
    conn.query_drop(format!(
        "CREATE TABLE {db}.t (id BIGINT PRIMARY KEY, v BIGINT NOT NULL)"
    ))
    .await?;
    seed(&mut conn, &db, 3000).await?;
    let backend = test_common::make_storage_backend().await;
    let src = job_source(backend.clone(), "online-job", &db, &["t"], 40).await;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let (tx, mut rx) = committing_channel(&src, &ckpt, &src.id, 4096);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;
    // The stream runs before the job is asked for.
    tokio::time::sleep(Duration::from_secs(2)).await;

    let stop = Arc::new(AtomicBool::new(false));
    let writer =
        spawn_writer(pool.clone(), db.clone(), 3000, Arc::clone(&stop));
    let jobs = JobStore::new(backend.clone(), &src.id);
    let (job, created) = jobs
        .create("first", JobOrigin::Rest, vec![format!("{db}.t")])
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
            Ok(None) => anyhow::bail!("the source stopped"),
        }
        if writer.is_some() && model.reads >= 1500 {
            stop.store(true, Ordering::SeqCst);
            assert!(writer.take().unwrap().await?? > 0);
        }
        let state = jobs.get(job.id).await?.map(|(_, r)| r.state);
        if writer.is_none()
            && quiet
            && state == Some(JobState::Done)
            && model.rows == table_rows(&pool, &db).await?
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

    mysql_drop_db(&pool, &db).await;
    Ok(())
}

/// A table job interrupted part way resumes at its sink's progress after a
/// restart: no row is lost and the copy does not start over, though writes
/// to an uncaptured table move the stream meanwhile.
#[tokio::test]
#[ignore = "requires docker"]
async fn an_interrupted_table_job_resumes_at_its_progress() -> Result<()> {
    use sources::snapshot_jobs::{JobOrigin, JobState, JobStore};
    let _server = SERVER.read().await;
    let (db, pool, _) = mysql_setup("online_job_resume").await?;
    let mut conn = pool.get_conn().await?;
    conn.query_drop(format!(
        "CREATE TABLE {db}.t (id BIGINT PRIMARY KEY, v BIGINT NOT NULL); \
         CREATE TABLE {db}.noise (id BIGINT AUTO_INCREMENT PRIMARY KEY)"
    ))
    .await?;
    seed(&mut conn, &db, 20000).await?;
    let backend = test_common::make_storage_backend().await;
    let src =
        job_source(backend.clone(), "online-job-resume", &db, &["t"], 20).await;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let jobs = JobStore::new(backend.clone(), &src.id);

    // Run 1: part of the job.
    let (tx, mut rx) = committing_channel(&src, &ckpt, &src.id, 4096);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let (job, _) = jobs
        .create("resume", JobOrigin::Rest, vec![format!("{db}.t")])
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

    // Run 2: the same job, from the sink's progress.
    let noise = format!("INSERT INTO {db}.noise VALUES ()");
    conn.query_drop(&noise).await?;
    let (tx, mut rx) = committing_channel(&src, &ckpt, &src.id, 4096);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;
    let mut second = Model::default();
    let started = tokio::time::Instant::now();
    let deadline = started + Duration::from_secs(120);
    loop {
        if started.elapsed() < Duration::from_secs(4) {
            conn.query_drop(&noise).await?;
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
    let copied: BTreeSet<i64> = first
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

    mysql_drop_db(&pool, &db).await;
    Ok(())
}

/// A row in the signal table queues one table job (acted on once, by id),
/// which copies the table; the signal row is never delivered, though the
/// source's patterns capture the signal table too.
#[tokio::test]
#[ignore = "requires docker"]
async fn signal_rows_queue_table_jobs_and_are_never_delivered() -> Result<()> {
    use sources::snapshot_jobs::{JobOrigin, JobState, JobStore};
    let _server = SERVER.read().await;
    let (db, pool, _) = mysql_setup("online_signal").await?;
    let mut conn = pool.get_conn().await?;
    conn.query_drop(format!(
        "CREATE TABLE {db}.t (id BIGINT PRIMARY KEY, v BIGINT NOT NULL); \
         CREATE TABLE {db}.deltaforge_signal (id VARCHAR(64) PRIMARY KEY, \
         kind VARCHAR(32) NOT NULL, data JSON)"
    ))
    .await?;
    seed(&mut conn, &db, 500).await?;
    let backend = test_common::make_storage_backend().await;
    let src = job_source(
        backend.clone(),
        "online-signal",
        &db,
        &["t", "deltaforge_signal"],
        50,
    )
    .await;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let (tx, mut rx) = committing_channel(&src, &ckpt, &src.id, 4096);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let jobs = JobStore::new(backend.clone(), &src.id);

    let insert = |id: &str| {
        format!(
            "INSERT INTO {db}.deltaforge_signal VALUES ('{id}', 'snapshot', \
             '{{\"tables\": [\"{db}.t\"]}}')"
        )
    };
    let mut reads = 0usize;
    let mut leaked = Vec::new();
    conn.query_drop(insert("s1")).await?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(90);
    loop {
        match tokio::time::timeout(Duration::from_millis(200), rx.recv()).await
        {
            Ok(Some(SourceItem::Event(ev))) => {
                if ev.source.table == "deltaforge_signal" {
                    leaked.push(format!("{:?}", ev.op));
                } else if ev.op == Op::Read && ev.ddl.is_none() {
                    reads += 1;
                }
            }
            Ok(Some(_)) | Err(_) => {}
            Ok(None) => anyhow::bail!("the source stopped"),
        }
        if let Some(job) = jobs.by_request("s1").await?
            && job.state == JobState::Done
        {
            assert_eq!(job.origin, JobOrigin::SignalTable);
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "job of s1 not done");
    }
    handle.stop();
    let _ = handle.join().await;
    assert_eq!(reads, 500, "one copy of 500 rows");
    assert!(leaked.is_empty(), "delivered: {leaked:?}");
    assert_eq!(jobs.list(None, 10).await?.len(), 1);

    mysql_drop_db(&pool, &db).await;
    Ok(())
}

/// Cancelling a running table job stops its copy after its current chunks:
/// the job ends cancelled and no further rows of it arrive.
#[tokio::test]
#[ignore = "requires docker"]
async fn a_cancelled_table_job_stops_copying() -> Result<()> {
    use sources::snapshot_jobs::{JobOrigin, JobState, JobStore};
    let _server = SERVER.read().await;
    let (db, pool, _) = mysql_setup("online_job_cancel").await?;
    let mut conn = pool.get_conn().await?;
    conn.query_drop(format!(
        "CREATE TABLE {db}.t (id BIGINT PRIMARY KEY, v BIGINT NOT NULL)"
    ))
    .await?;
    seed(&mut conn, &db, 50000).await?;
    let backend = test_common::make_storage_backend().await;
    let src =
        job_source(backend.clone(), "online-job-cancel", &db, &["t"], 20).await;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let (tx, mut rx) = committing_channel(&src, &ckpt, &src.id, 64);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let jobs = JobStore::new(backend.clone(), &src.id);
    let (job, _) = jobs
        .create("cancel", JobOrigin::Rest, vec![format!("{db}.t")])
        .await?;
    let mut reads = 0usize;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while reads < 200 {
        match tokio::time::timeout_at(deadline, rx.recv()).await {
            Ok(Some(SourceItem::Event(ev)))
                if ev.op == Op::Read && ev.ddl.is_none() =>
            {
                reads += 1
            }
            Ok(Some(_)) => {}
            _ => panic!("the job copied {reads} rows"),
        }
    }
    jobs.cancel(job.id).await?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        match tokio::time::timeout(Duration::from_millis(200), rx.recv()).await
        {
            Ok(Some(SourceItem::Event(ev)))
                if ev.op == Op::Read && ev.ddl.is_none() =>
            {
                reads += 1
            }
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
            && ev.ddl.is_none()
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

    mysql_drop_db(&pool, &db).await;
    Ok(())
}

/// Mode `always` with the online strategy re-snapshots from where the sinks
/// are: rows deleted while the pipeline was stopped are deleted at the
/// consumer after the new copy, which ends at the table's state.
#[tokio::test]
#[ignore = "requires docker"]
async fn mode_always_delivers_deletes_made_while_stopped() -> Result<()> {
    let _server = SERVER.read().await;
    let (db, pool, _) = mysql_setup("online_always").await?;
    let mut conn = pool.get_conn().await?;
    conn.query_drop(format!(
        "CREATE TABLE {db}.t (id BIGINT PRIMARY KEY, v BIGINT NOT NULL)"
    ))
    .await?;
    seed(&mut conn, &db, 20).await?;
    let backend = test_common::make_storage_backend().await;
    let ckpt: Arc<dyn CheckpointStore> = Arc::new(MemCheckpointStore::new()?);
    let cfg = SnapshotCfg {
        mode: SnapshotMode::Always,
        ..online_cfg(5)
    };
    let mut model = Model::default();
    for round in 0..2 {
        if round == 1 {
            // Stopped: rows deleted, one changed.
            conn.query_drop(format!("DELETE FROM {db}.t WHERE id IN (1, 7)"))
                .await?;
            conn.query_drop(format!("UPDATE {db}.t SET v = 1 WHERE id = 3"))
                .await?;
        }
        let src =
            source(backend.clone(), "online-always", &db, &["t"], cfg.clone())
                .await;
        let (tx, mut rx) = acked_channel(&src, &ckpt, &src.id, 4096);
        let handle = src.run(tx, Arc::clone(&ckpt)).await;
        let ran = run_to_source_state(
            &mut rx, &mut model, &backend, &src.id, &pool, &db, None,
        )
        .await;
        handle.stop();
        let _ = handle.join().await;
        ran?;
    }
    assert_eq!(model.rows, table_rows(&pool, &db).await?);
    mysql_drop_db(&pool, &db).await;
    Ok(())
}
