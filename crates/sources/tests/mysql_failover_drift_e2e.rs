//! Lazy per-table failover drift (design spec 7.22): after a failover from
//! server A to server B, each table's schema on B is compared with its last
//! version under A at the table's first event under B's lineage - CDC rows,
//! a DDL, or a snapshot - never by enumerating tables. B is set up like a
//! promoted replica: its schema exists, its binlog holds nothing before the
//! failover position (`RESET BINARY LOGS AND GTIDS`, then `gtid_purged` =
//! A's executed set), unless a scenario adds a DDL after that.
//!
//! Run with:
//! ```bash
//! cargo test -p sources --test mysql_failover_drift_e2e -- --include-ignored --test-threads=1
//! ```

use std::sync::Arc;
use std::time::Instant;

use checkpoints::{CheckpointStore, MemCheckpointStore};
use common::AllowList;
use ctor::dtor;
use deltaforge_config::{OnSchemaDrift, SnapshotCfg, SnapshotMode};
use deltaforge_core::{Event, Op, Source, SourceItem, SourceResult};
use gate_ownership::GateOwned;
use mysql_async::prelude::Queryable;
use serde_json::Value;
use sources::MySqlSource;
use storage::adapters::test_util::FaultBackend;
use storage::adapters::{LineageDescriptor, SchemaKey};
use storage::{ArcStorageBackend, DurableSchemaRegistry, MemoryStorageBackend};
use testcontainers::{
    ContainerAsync, GenericImage, ImageExt, core::WaitFor, runners::AsyncRunner,
};
use tokio::sync::OnceCell;
use tokio::time::{Duration, sleep, timeout};

mod test_common;
use test_common::init_test_tracing;

const ROOT_PW: &str = "pw";
const TENANT: &str = "acme";
const MARKER_NS: &str = "schemas.v1.failover.drift";
const ORDERS: &str =
    "CREATE TABLE orders (id INT PRIMARY KEY, sku VARCHAR(32))";

type Server = (ContainerAsync<GenericImage>, u16);
static A: OnceCell<Server> = OnceCell::const_new();
static B: OnceCell<Server> = OnceCell::const_new();

#[dtor]
fn cleanup() {
    for cell in [&A, &B] {
        if let Some((c, _)) = cell.get() {
            std::process::Command::new("docker")
                .args(["rm", "-f", "-v", c.id()])
                .output()
                .ok();
        }
    }
}

async fn start(server_id: u32) -> Server {
    let c = GenericImage::new("mysql", "8.4")
        .with_wait_for(WaitFor::message_on_stderr(
            "ready for connections. Version: '8.4",
        ))
        .with_env_var("MYSQL_ROOT_PASSWORD", ROOT_PW)
        .with_cmd(vec![
            format!("--server-id={server_id}"),
            "--log-bin=mysql-bin".into(),
            "--binlog-format=ROW".into(),
            "--binlog-row-image=FULL".into(),
            "--binlog-checksum=NONE".into(),
            "--gtid-mode=ON".into(),
            "--enforce-gtid-consistency=ON".into(),
        ])
        .gate_owned()
        .start()
        .await
        .expect("start mysql");
    let port = c.get_host_port_ipv4(3306).await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    while mysql_async::Conn::new(
        sources::mysql::connect_opts(&dsn(port, "")).unwrap(),
    )
    .await
    .is_err()
    {
        assert!(Instant::now() < deadline, "mysql on {port} not ready");
        sleep(Duration::from_millis(500)).await;
    }
    (c, port)
}

async fn servers() -> (u16, u16) {
    let a = A.get_or_init(|| start(61)).await.1;
    let b = B.get_or_init(|| start(62)).await.1;
    (a, b)
}

fn dsn(port: u16, db: &str) -> String {
    format!("mysql://root:{ROOT_PW}@127.0.0.1:{port}/{db}?ssl-mode=DISABLED")
}

async fn sql(port: u16, stmts: &[String]) {
    let mut c = mysql_async::Conn::new(
        sources::mysql::connect_opts(&dsn(port, "")).unwrap(),
    )
    .await
    .unwrap();
    for s in stmts {
        c.query_drop(s.as_str())
            .await
            .unwrap_or_else(|e| panic!("{s}: {e}"));
    }
    c.disconnect().await.ok();
}

async fn query_one(port: u16, q: &str) -> String {
    let mut c = mysql_async::Conn::new(
        sources::mysql::connect_opts(&dsn(port, "")).unwrap(),
    )
    .await
    .unwrap();
    let v: String = c.query_first(q).await.unwrap().unwrap();
    c.disconnect().await.ok();
    v
}

struct State {
    backend: ArcStorageBackend,
    registry: Arc<DurableSchemaRegistry>,
    ckpt: Arc<dyn CheckpointStore>,
}

impl State {
    async fn new() -> Self {
        Self::on(Arc::new(MemoryStorageBackend::new())).await
    }

    /// Registry and activations in `backend` (one store, as in production).
    async fn on(backend: ArcStorageBackend) -> Self {
        Self {
            registry: DurableSchemaRegistry::new(backend.clone())
                .await
                .unwrap(),
            ckpt: Arc::new(MemCheckpointStore::new().unwrap()),
            backend,
        }
    }

    /// The table's activation records under `port`'s lineage.
    async fn activation(
        &self,
        port: u16,
        id: &str,
        db: &str,
        table: &str,
    ) -> Vec<Value> {
        let uuid = query_one(port, "SELECT @@GLOBAL.server_uuid").await;
        let hash = LineageDescriptor::mysql(&uuid).unwrap().lineage_hash();
        let key = SchemaKey::new(TENANT, id, &hash, db, table).backend_key();
        self.backend
            .log_list("schemas.v1.activation", &key)
            .await
            .unwrap()
            .into_iter()
            .map(|(_, b)| serde_json::from_slice(&b).unwrap())
            .collect()
    }

    /// The table's failover drift marker under `port`'s lineage.
    async fn marker(
        &self,
        port: u16,
        id: &str,
        db: &str,
        table: &str,
    ) -> Option<Value> {
        let uuid = query_one(port, "SELECT @@GLOBAL.server_uuid").await;
        let hash = LineageDescriptor::mysql(&uuid).unwrap().lineage_hash();
        let key = SchemaKey::new(TENANT, id, &hash, db, table).backend_key();
        self.backend
            .log_list(MARKER_NS, &key)
            .await
            .unwrap()
            .into_iter()
            .map(|(_, b)| serde_json::from_slice(&b).unwrap())
            .next()
    }
}

struct Scenario<'a> {
    id: &'a str,
    db: &'a str,
    tables: Vec<String>,
}

fn source(
    sc: &Scenario<'_>,
    port: u16,
    st: &State,
    policy: OnSchemaDrift,
    mode: SnapshotMode,
) -> MySqlSource {
    MySqlSource {
        id: sc.id.into(),
        dsn: dsn(port, sc.db).as_str().into(),
        tables: sc.tables.clone(),
        tenant: TENANT.into(),
        pipeline: "test".into(),
        registry: st.registry.clone(),
        registry_scope: sources::registry_scope::SharedRegistryScope::default(),
        backend: st.backend.clone(),
        outbox_tables: AllowList::default(),
        snapshot_cfg: SnapshotCfg {
            mode,
            ..Default::default()
        },
        on_schema_drift: policy,
        table_options: Default::default(),
        rotation: None,
        snapshot_cohort: Default::default(),
        proofs: Default::default(),
        type_mapping: deltaforge_core::TypeMapping::V2,
        decode_workers: None,
        selection_cache_bytes: None,
    }
}

fn rows(items: &[SourceItem]) -> Vec<&Event> {
    items
        .iter()
        .filter_map(|i| match i {
            SourceItem::Event(e)
                if e.ddl.is_none()
                    && matches!(
                        e.op,
                        Op::Create | Op::Update | Op::Delete | Op::Read
                    ) =>
            {
                Some(&**e)
            }
            _ => None,
        })
        .collect()
}

/// Run `src`, execute `during` once it is streaming, then collect until it
/// stops or `wait` passes; returns everything it sent and how it ended
/// (`None`: still running, then stopped).
async fn run(
    src: MySqlSource,
    st: &State,
    port: u16,
    during: &[String],
    wait: Duration,
) -> (Vec<SourceItem>, Option<SourceResult<()>>) {
    let (tx, mut rx) =
        test_common::acked_channel(&src, &st.ckpt, &src.id, 1024);
    let handle = src.run(tx, st.ckpt.clone()).await;
    let collector = tokio::spawn(async move {
        let mut items = Vec::new();
        while let Some(i) = rx.recv().await {
            items.push(i);
        }
        items
    });
    sleep(Duration::from_secs(4)).await;
    sql(port, during).await;
    let deadline = Instant::now() + wait;
    while !handle.join.is_finished() && Instant::now() < deadline {
        sleep(Duration::from_millis(200)).await;
    }
    let ended = if handle.join.is_finished() {
        Some(
            timeout(Duration::from_secs(5), handle.join)
                .await
                .expect("joined")
                .expect("task"),
        )
    } else {
        handle.stop();
        timeout(Duration::from_secs(30), handle.join).await.ok();
        None
    };
    let items = collector.await.unwrap();
    (items, ended)
}

/// Run 1 on A: the table's schema (id, sku) is registered under A's
/// lineage and a committed position recorded.
async fn on_a(sc: &Scenario<'_>, st: &State, a: u16) {
    sql(
        a,
        &[
            format!("DROP DATABASE IF EXISTS {}", sc.db),
            format!("CREATE DATABASE {}", sc.db),
            format!("USE {}", sc.db),
            ORDERS.to_string(),
        ],
    )
    .await;
    let src = source(sc, a, st, OnSchemaDrift::Adapt, SnapshotMode::Never);
    let (items, _) = run(
        src,
        st,
        a,
        &[format!("INSERT INTO {}.orders VALUES (1, 'on-a')", sc.db)],
        Duration::from_secs(4),
    )
    .await;
    assert_eq!(rows(&items).len(), 1, "run 1 on A");
}

/// B as a promoted replica of A: the scenario's schema (with `drift`
/// applied when given) and `rows` exist; B's binlog holds nothing before the
/// failover position.
async fn promote_b(
    sc: &Scenario<'_>,
    a: u16,
    b: u16,
    drift: Option<&str>,
    rows: &[&str],
) {
    let mut s = vec![
        format!("DROP DATABASE IF EXISTS {}", sc.db),
        format!("CREATE DATABASE {}", sc.db),
        format!("USE {}", sc.db),
        ORDERS.to_string(),
    ];
    if let Some(d) = drift {
        s.push(d.to_string());
    }
    for r in rows {
        s.push(r.to_string());
    }
    sql(b, &s).await;
    let executed = query_one(a, "SELECT @@GLOBAL.gtid_executed").await;
    sql(
        b,
        &[
            "RESET BINARY LOGS AND GTIDS".to_string(),
            format!("SET GLOBAL gtid_purged = '{executed}'"),
        ],
    )
    .await;
}

fn halted(ended: &Option<SourceResult<()>>, needle: &str) {
    let msg = match ended {
        // The typed cause keeps the detailed message (the incident's own
        // display is its sanitized explanation).
        Some(Err(e)) => e.root().to_string(),
        other => panic!("the source must stop: {other:?}"),
    };
    assert!(
        msg.contains(needle) && msg.contains("on_schema_drift=halt"),
        "unexpected error: {msg}"
    );
}

const STATUS: &str = "ALTER TABLE orders ADD COLUMN status VARCHAR(32)";

/// Proven drift under halt: B's table gained a column before the failover
/// position. The first rows under B stop the source before anything is
/// registered or emitted, the committed checkpoint does not move, and a
/// restart stops again (no completion is recorded).
#[tokio::test]
#[ignore = "requires docker"]
async fn proven_drift_halts_before_any_row() {
    init_test_tracing();
    let (a, b) = servers().await;
    let sc = Scenario {
        id: "fd_halt",
        db: "fd_halt",
        tables: vec!["fd_halt.orders".into()],
    };
    let st = State::new().await;
    on_a(&sc, &st, a).await;
    promote_b(&sc, a, b, Some(STATUS), &[]).await;
    let committed: sources::MySqlCheckpoint =
        serde_json::from_slice(&st.ckpt.get_raw(sc.id).await.unwrap().unwrap())
            .unwrap();
    let insert = [format!(
        "INSERT INTO {}.orders VALUES (2, 'on-b', 'x')",
        sc.db
    )];
    for attempt in 0..2 {
        let src = source(&sc, b, &st, OnSchemaDrift::Halt, SnapshotMode::Never);
        let during: &[String] = if attempt == 0 { &insert } else { &[] };
        let (items, ended) =
            run(src, &st, b, during, Duration::from_secs(20)).await;
        halted(&ended, "schema drift since the failover");
        assert!(rows(&items).is_empty(), "no row under halt");
        // The position does not move (startup re-attributes the carried
        // checkpoint to B's lineage; its coordinates stay).
        let now: sources::MySqlCheckpoint = serde_json::from_slice(
            &st.ckpt.get_raw(sc.id).await.unwrap().unwrap(),
        )
        .unwrap();
        assert_eq!(
            (&now.file, now.pos, &now.gtid_set),
            (&committed.file, committed.pos, &committed.gtid_set)
        );
        assert!(st.marker(b, sc.id, sc.db, "orders").await.is_none());
    }
}

/// Proven drift under adapt, for a table matched by a wildcard: the rows
/// decode with B's shape and the outcome is recorded with both hashes.
#[tokio::test]
#[ignore = "requires docker"]
async fn proven_drift_adapts_wildcard_tables() {
    init_test_tracing();
    let (a, b) = servers().await;
    let sc = Scenario {
        id: "fd_adapt",
        db: "fd_adapt",
        tables: vec!["fd_adapt.*".into()],
    };
    let st = State::new().await;
    on_a(&sc, &st, a).await;
    promote_b(&sc, a, b, Some(STATUS), &[]).await;
    let src = source(&sc, b, &st, OnSchemaDrift::Adapt, SnapshotMode::Never);
    let (items, ended) = run(
        src,
        &st,
        b,
        &[format!(
            "INSERT INTO {}.orders VALUES (2, 'on-b', 'x')",
            sc.db
        )],
        Duration::from_secs(6),
    )
    .await;
    assert!(ended.is_none(), "still streaming: {ended:?}");
    let got = rows(&items);
    assert_eq!(got.len(), 1);
    assert_eq!(
        test_common::row_view(got[0].after.as_ref().unwrap())["status"],
        "x"
    );
    let m = st
        .marker(b, sc.id, sc.db, "orders")
        .await
        .expect("recorded");
    assert_eq!(m["outcome"], "adapted", "{m}");
    assert!(m["previous_schema_hash"].is_string(), "{m}");
    assert!(m["current_schema_hash"].is_string(), "{m}");
    assert_ne!(m["previous_schema_hash"], m["current_schema_hash"], "{m}");

    // The check completed: a restart under halt streams on.
    let src = source(&sc, b, &st, OnSchemaDrift::Halt, SnapshotMode::Never);
    let (items, ended) = run(
        src,
        &st,
        b,
        &[format!(
            "INSERT INTO {}.orders VALUES (3, 'on-b', 'y')",
            sc.db
        )],
        Duration::from_secs(6),
    )
    .await;
    assert!(ended.is_none(), "still streaming: {ended:?}");
    assert_eq!(rows(&items).len(), 1);
}

/// No drift under halt: streaming continues, recorded as unchanged.
#[tokio::test]
#[ignore = "requires docker"]
async fn no_drift_continues_under_halt() {
    init_test_tracing();
    let (a, b) = servers().await;
    let sc = Scenario {
        id: "fd_same",
        db: "fd_same",
        tables: vec!["fd_same.orders".into()],
    };
    let st = State::new().await;
    on_a(&sc, &st, a).await;
    promote_b(&sc, a, b, None, &[]).await;
    let src = source(&sc, b, &st, OnSchemaDrift::Halt, SnapshotMode::Never);
    let (items, ended) = run(
        src,
        &st,
        b,
        &[format!("INSERT INTO {}.orders VALUES (2, 'on-b')", sc.db)],
        Duration::from_secs(6),
    )
    .await;
    assert!(ended.is_none(), "still streaming: {ended:?}");
    assert_eq!(rows(&items).len(), 1);
    let m = st
        .marker(b, sc.id, sc.db, "orders")
        .await
        .expect("recorded");
    assert_eq!(m["outcome"], "unchanged", "{m}");
}

/// The table's first event under B is a DDL (executed on B after the
/// failover position): its shape at the failover position cannot be
/// proven. Halt stops before anything is recorded; adapt records it as
/// adapted-unprovable and continues through normal DDL proof.
#[tokio::test]
#[ignore = "requires docker"]
async fn a_first_event_ddl_is_unprovable() {
    init_test_tracing();
    let (a, b) = servers().await;
    for (policy, id) in [
        (OnSchemaDrift::Halt, "fd_ddl_halt"),
        (OnSchemaDrift::Adapt, "fd_ddl_adapt"),
    ] {
        let sc = Scenario {
            id,
            db: id,
            tables: vec![format!("{id}.orders")],
        };
        let st = State::new().await;
        on_a(&sc, &st, a).await;
        promote_b(&sc, a, b, None, &[]).await;
        sql(
            b,
            &[format!(
                "ALTER TABLE {id}.orders ADD COLUMN status VARCHAR(32)"
            )],
        )
        .await;
        let src = source(&sc, b, &st, policy.clone(), SnapshotMode::Never);
        let (items, ended) = run(
            src,
            &st,
            b,
            &[format!("INSERT INTO {id}.orders VALUES (2, 'on-b', 'x')")],
            Duration::from_secs(8),
        )
        .await;
        if policy == OnSchemaDrift::Halt {
            halted(&ended, "cannot be proven");
            assert!(rows(&items).is_empty());
            assert!(st.marker(b, id, id, "orders").await.is_none());
            // Stopped before the DDL's records were written.
            assert!(
                st.activation(b, id, id, "orders").await.is_empty(),
                "no activation record under B"
            );
        } else {
            assert!(ended.is_none(), "still streaming: {ended:?}");
            let got = rows(&items);
            assert_eq!(got.len(), 1);
            assert_eq!(
                test_common::row_view(got[0].after.as_ref().unwrap())["status"],
                "x"
            );
            let m = st.marker(b, id, id, "orders").await.expect("recorded");
            assert_eq!(m["outcome"], "adapted_unprovable", "{m}");
            assert!(m["current_schema_hash"].is_null(), "{m}");
        }
    }
}

/// A snapshot after the failover: the shape at the failover position is
/// proven by a complete scan from it. Halt stops before any snapshot row;
/// adapt records the drift, then the snapshot copies B's rows.
#[tokio::test]
#[ignore = "requires docker"]
async fn a_snapshot_after_failover_applies_the_policy_first() {
    init_test_tracing();
    let (a, b) = servers().await;
    for (policy, id) in [
        (OnSchemaDrift::Halt, "fd_snap_halt"),
        (OnSchemaDrift::Adapt, "fd_snap_adapt"),
    ] {
        let sc = Scenario {
            id,
            db: id,
            tables: vec![format!("{id}.orders")],
        };
        let st = State::new().await;
        on_a(&sc, &st, a).await;
        promote_b(
            &sc,
            a,
            b,
            Some(STATUS),
            &["INSERT INTO orders VALUES (5, 'on-b', 'x')"],
        )
        .await;
        let src = source(&sc, b, &st, policy.clone(), SnapshotMode::Always);
        let records = test_common::TraceRecords::default();
        let guard = records.install();
        let (items, ended) =
            run(src, &st, b, &[], Duration::from_secs(8)).await;
        drop(guard);
        // The proof from the failover position was served by the source's
        // shared proof scanner.
        let served = records.of("request", "failover_drift");
        assert!(served.iter().any(|r| r["served"] != "failed"), "{served:?}");
        if policy == OnSchemaDrift::Halt {
            halted(&ended, "schema drift since the failover");
            assert!(rows(&items).is_empty(), "no snapshot row under halt");
        } else {
            assert!(ended.is_none(), "still streaming: {ended:?}");
            let got = rows(&items);
            assert_eq!(got.len(), 1, "the snapshot row");
            let m = st.marker(b, id, id, "orders").await.expect("recorded");
            assert_eq!(m["outcome"], "adapted", "{m}");
        }
    }
}

/// An unattributable statement on B after the failover position (here a
/// versioned-comment DDL that also changes the table) precedes the table's
/// first rows: the shape at the failover position cannot be proven from
/// the rows on, and halt stops before any row.
#[tokio::test]
#[ignore = "requires docker"]
async fn a_barrier_after_the_failover_position_is_unprovable() {
    init_test_tracing();
    let (a, b) = servers().await;
    let sc = Scenario {
        id: "fd_barrier",
        db: "fd_barrier",
        tables: vec!["fd_barrier.orders".into()],
    };
    let st = State::new().await;
    on_a(&sc, &st, a).await;
    promote_b(&sc, a, b, None, &[]).await;
    sql(
        b,
        &[format!(
            // A double-quoted token may be an ANSI_QUOTES identifier: a
            // lineage barrier.
            "ALTER TABLE {}.orders ADD COLUMN status VARCHAR(32) COMMENT \"s\"",
            sc.db
        )],
    )
    .await;
    let src = source(&sc, b, &st, OnSchemaDrift::Halt, SnapshotMode::Never);
    let (items, ended) = run(
        src,
        &st,
        b,
        &[format!(
            "INSERT INTO {}.orders VALUES (2, 'on-b', 'x')",
            sc.db
        )],
        Duration::from_secs(20),
    )
    .await;
    halted(&ended, "cannot be proven");
    assert!(rows(&items).is_empty());
}

/// The drift proof on a busy promoted server: writes to other tables never
/// stop B's position, and the capture is still proven (adapt records the
/// drift, halt streams on with none).
#[tokio::test]
#[ignore = "requires docker"]
async fn drift_is_proven_on_a_busy_server() {
    init_test_tracing();
    let (a, b) = servers().await;
    for (id, drift, policy, outcome) in [
        (
            "fd_busy_adapt",
            Some(STATUS),
            OnSchemaDrift::Adapt,
            "adapted",
        ),
        ("fd_busy_same", None, OnSchemaDrift::Halt, "unchanged"),
    ] {
        let table = format!("{id}.orders");
        let sc = Scenario {
            id,
            db: id,
            tables: vec![table],
        };
        let st = State::new().await;
        on_a(&sc, &st, a).await;
        promote_b(&sc, a, b, drift, &[]).await;
        let busy = test_common::Busy::start(&dsn(b, ""), sc.db).await;
        let insert = if drift.is_some() {
            format!("INSERT INTO {}.orders VALUES (2, 'on-b', 'x')", sc.db)
        } else {
            format!("INSERT INTO {}.orders VALUES (2, 'on-b')", sc.db)
        };
        let src = source(&sc, b, &st, policy, SnapshotMode::Never);
        let (items, ended) =
            run(src, &st, b, &[insert], Duration::from_secs(6)).await;
        assert!(busy.finish().await > 100, "the server was not busy");
        assert!(ended.is_none(), "{id}: still streaming: {ended:?}");
        assert_eq!(rows(&items).len(), 1, "{id}");
        let m = st
            .marker(b, sc.id, sc.db, "orders")
            .await
            .expect("recorded");
        assert_eq!(m["outcome"], outcome, "{id}: {m}");
    }
}

/// Drift is checked for every table of an activation window at its close:
/// a later table's drift stops the whole window. `orders` (unchanged on B)
/// is touched first and `items` (a column added on B) after it, in one
/// transaction, so both are in one window. Under halt the source stops on
/// `items`, and nothing of `orders` becomes visible: no row, no schema
/// version and no activation record under B's lineage.
#[tokio::test]
#[ignore = "requires docker"]
async fn a_later_tables_drift_stops_the_whole_window() {
    init_test_tracing();
    let (a, b) = servers().await;
    let db = "fd_window";
    let sc = Scenario {
        id: "fd_window",
        db,
        tables: vec![format!("{db}.orders"), format!("{db}.items")],
    };
    const ITEMS: &str = "CREATE TABLE items (id INT PRIMARY KEY, n INT)";
    let st = State::new().await;
    // Run 1 on A: both tables' schemas registered under A's lineage.
    sql(
        a,
        &[
            format!("DROP DATABASE IF EXISTS {db}"),
            format!("CREATE DATABASE {db}"),
            format!("USE {db}"),
            ORDERS.to_string(),
            ITEMS.to_string(),
        ],
    )
    .await;
    let src = source(&sc, a, &st, OnSchemaDrift::Adapt, SnapshotMode::Never);
    let (items, _) = run(
        src,
        &st,
        a,
        &[
            format!("INSERT INTO {db}.orders VALUES (1, 'on-a')"),
            format!("INSERT INTO {db}.items VALUES (1, 1)"),
        ],
        Duration::from_secs(4),
    )
    .await;
    assert_eq!(rows(&items).len(), 2, "run 1 on A");
    // B: `items` drifted before the failover position, `orders` did not.
    sql(
        b,
        &[
            format!("DROP DATABASE IF EXISTS {db}"),
            format!("CREATE DATABASE {db}"),
            format!("USE {db}"),
            ORDERS.to_string(),
            ITEMS.to_string(),
            "ALTER TABLE items ADD COLUMN extra INT".to_string(),
        ],
    )
    .await;
    let executed = query_one(a, "SELECT @@GLOBAL.gtid_executed").await;
    sql(
        b,
        &[
            "RESET BINARY LOGS AND GTIDS".to_string(),
            format!("SET GLOBAL gtid_purged = '{executed}'"),
        ],
    )
    .await;
    let src = source(&sc, b, &st, OnSchemaDrift::Halt, SnapshotMode::Never);
    let (items, ended) = run(
        src,
        &st,
        b,
        &[
            "BEGIN".to_string(),
            format!("INSERT INTO {db}.orders VALUES (2, 'on-b')"),
            format!("INSERT INTO {db}.items VALUES (2, 2, 2)"),
            "COMMIT".to_string(),
        ],
        Duration::from_secs(20),
    )
    .await;
    halted(&ended, "schema drift since the failover");
    assert!(rows(&items).is_empty(), "no row of the window: {items:?}");
    assert!(
        st.activation(b, sc.id, db, "orders").await.is_empty(),
        "no activation record of the earlier table"
    );
    assert!(
        st.marker(b, sc.id, db, "orders").await.is_none(),
        "no drift outcome of the earlier table"
    );
    let uuid = query_one(b, "SELECT @@GLOBAL.server_uuid").await;
    let hash = LineageDescriptor::mysql(&uuid).unwrap().lineage_hash();
    let key = SchemaKey::new(TENANT, sc.id, &hash, db, "orders");
    assert!(
        st.registry.get_latest(&key).await.unwrap().is_none(),
        "no schema version of the earlier table under B's lineage"
    );
}

/// The scenario of the window tests: run 1 on A admits `orders` and
/// `items`; on B `items` drifted before the failover position and
/// `orders` did not; B continues A's history. Returns the state, the
/// scenario, the checkpoint run 1 committed and B's lineage hash.
async fn drifted_on_b(
    db: &'static str,
    faults: &Arc<FaultBackend>,
) -> (State, Scenario<'static>, sources::MySqlCheckpoint, String) {
    const ITEMS: &str = "CREATE TABLE items (id INT PRIMARY KEY, n INT)";
    let (a, b) = servers().await;
    let sc = Scenario {
        id: db,
        db,
        tables: vec![format!("{db}.orders"), format!("{db}.items")],
    };
    let st = State::on(faults.clone()).await;
    sql(
        a,
        &[
            format!("DROP DATABASE IF EXISTS {db}"),
            format!("CREATE DATABASE {db}"),
            format!("USE {db}"),
            ORDERS.to_string(),
            ITEMS.to_string(),
        ],
    )
    .await;
    let src = source(&sc, a, &st, OnSchemaDrift::Adapt, SnapshotMode::Never);
    let (items, _) = run(
        src,
        &st,
        a,
        &[
            format!("INSERT INTO {db}.orders VALUES (1, 'on-a')"),
            format!("INSERT INTO {db}.items VALUES (1, 1)"),
        ],
        Duration::from_secs(4),
    )
    .await;
    assert_eq!(rows(&items).len(), 2, "run 1 on A");
    sql(
        b,
        &[
            format!("DROP DATABASE IF EXISTS {db}"),
            format!("CREATE DATABASE {db}"),
            format!("USE {db}"),
            ORDERS.to_string(),
            ITEMS.to_string(),
            "ALTER TABLE items ADD COLUMN extra INT".to_string(),
            // Untracked: a write to it moves the stream past F.
            "CREATE TABLE untracked (id INT PRIMARY KEY)".to_string(),
        ],
    )
    .await;
    let executed = query_one(a, "SELECT @@GLOBAL.gtid_executed").await;
    sql(
        b,
        &[
            "RESET BINARY LOGS AND GTIDS".to_string(),
            format!("SET GLOBAL gtid_purged = '{executed}'"),
        ],
    )
    .await;
    let committed: sources::MySqlCheckpoint =
        serde_json::from_slice(&st.ckpt.get_raw(sc.id).await.unwrap().unwrap())
            .unwrap();
    let uuid = query_one(b, "SELECT @@GLOBAL.server_uuid").await;
    let hash = LineageDescriptor::mysql(&uuid).unwrap().lineage_hash();
    (st, sc, committed, hash)
}

/// A failover reaching many tables at once: run 2 on B first touches 40
/// tables, each with its failover drift check. The source's connections
/// stay within their bounds, and the connections the server sees opened are
/// not one per table (`docs/design/mysql-mass-invalidation.md`, section 5).
#[tokio::test]
#[ignore = "requires docker"]
async fn a_failover_over_many_tables_stays_within_the_connection_bounds() {
    init_test_tracing();
    const N: usize = 40;
    let (a, b) = servers().await;
    let db = "fd_many";
    let sc = Scenario {
        id: db,
        db,
        tables: vec![format!("{db}.*")],
    };
    let st = State::new().await;
    let schema: Vec<String> = (0..N)
        .map(|i| format!("CREATE TABLE t{i:03} (id INT PRIMARY KEY, n INT)"))
        .collect();
    let mut on_a = vec![
        format!("DROP DATABASE IF EXISTS {db}"),
        format!("CREATE DATABASE {db}"),
        format!("USE {db}"),
    ];
    on_a.extend(schema.iter().cloned());
    sql(a, &on_a).await;
    let first: Vec<String> = (0..N)
        .map(|i| format!("INSERT INTO {db}.t{i:03} VALUES (1, 1)"))
        .collect();
    let src = source(&sc, a, &st, OnSchemaDrift::Adapt, SnapshotMode::Never);
    let (items, _) = run(src, &st, a, &first, Duration::from_secs(6)).await;
    assert_eq!(rows(&items).len(), N, "run 1 on A");
    let mut on_b = vec![
        format!("DROP DATABASE IF EXISTS {db}"),
        format!("CREATE DATABASE {db}"),
        format!("USE {db}"),
    ];
    on_b.extend(schema.iter().cloned());
    sql(b, &on_b).await;
    let executed = query_one(a, "SELECT @@GLOBAL.gtid_executed").await;
    sql(
        b,
        &[
            "RESET BINARY LOGS AND GTIDS".to_string(),
            format!("SET GLOBAL gtid_purged = '{executed}'"),
        ],
    )
    .await;
    let mut burst = vec!["BEGIN".to_string()];
    burst.extend(
        (0..N).map(|i| format!("INSERT INTO {db}.t{i:03} VALUES (2, 2)")),
    );
    burst.push("COMMIT".to_string());
    test_common::mysql_connections_reset(db);
    let root = dsn(b, "");
    let before = test_common::mysql_server_connections(&root).await;
    let src = source(&sc, b, &st, OnSchemaDrift::Halt, SnapshotMode::Never);
    let (items, ended) = run(src, &st, b, &burst, Duration::from_secs(8)).await;
    let opened = test_common::mysql_server_connections(&root).await - before;
    let peaks = test_common::mysql_connections(db);
    eprintln!(
        "failover over {N} tables: {opened} server connections opened; \
         peaks {peaks:?}"
    );
    assert!(ended.is_none(), "still streaming: {ended:?}");
    assert_eq!(rows(&items).len(), N, "run 2 on B");
    for i in 0..N {
        let m = st
            .marker(b, sc.id, db, &format!("t{i:03}"))
            .await
            .expect("recorded");
        assert_eq!(m["outcome"], "unchanged", "t{i:03}: {m}");
    }
    test_common::assert_mysql_connection_bounds("failover", &peaks, 0);
    // The run's own startup and status reads, never one per table.
    assert!(opened <= 24, "{opened} connections for {N} tables");
}

/// The window's two rows on B (one transaction).
fn window_rows(db: &str) -> Vec<String> {
    vec![
        // After a write to an untracked table: the window's E is past the
        // failover position F.
        format!("INSERT INTO {db}.untracked VALUES (1)"),
        "BEGIN".to_string(),
        format!("INSERT INTO {db}.orders VALUES (2, 'on-b')"),
        format!("INSERT INTO {db}.items VALUES (2, 2, 2)"),
        "COMMIT".to_string(),
    ]
}

/// Drift outcomes commit in the window's atomic batch: when the batch
/// fails, nothing of it survives - no drift marker, no live-shape
/// registration, no activation record, no row, and the checkpoint does not
/// move. The restart reassesses every table and records each outcome once
/// (unchanged, adapted), admitting the window from scratch.
#[tokio::test]
#[ignore = "requires docker"]
async fn a_failed_window_writes_no_drift_outcome_and_the_restart_records_once()
{
    init_test_tracing();
    let (_, b) = servers().await;
    let db = "fd_reuse";
    let faults = Arc::new(FaultBackend::new());
    let (st, sc, committed, hash) = drifted_on_b(db, &faults).await;
    let latest = |table: &'static str| {
        let key = SchemaKey::new(TENANT, sc.id, &hash, db, table);
        let registry = st.registry.clone();
        async move {
            registry
                .get_latest(&key)
                .await
                .unwrap()
                .map(|v| (v.version, v.hash))
        }
    };

    // Run 2 on B: the window's atomic batch fails (every activation write
    // does), and its drift outcomes with it.
    faults
        .fail_writes_to
        .lock()
        .unwrap()
        .push("schemas.v1.activation".into());
    let src = source(&sc, b, &st, OnSchemaDrift::Adapt, SnapshotMode::Never);
    let (items, _) =
        run(src, &st, b, &window_rows(db), Duration::from_secs(15)).await;
    assert!(rows(&items).is_empty(), "no row admitted: {items:?}");
    for table in ["orders", "items"] {
        assert!(
            st.activation(b, sc.id, db, table).await.is_empty(),
            "no activation record of {table}"
        );
        assert!(
            st.marker(b, sc.id, db, table).await.is_none(),
            "no drift marker of {table}"
        );
        assert_eq!(latest(table).await, None, "no registration of {table}");
    }
    let now: sources::MySqlCheckpoint =
        serde_json::from_slice(&st.ckpt.get_raw(sc.id).await.unwrap().unwrap())
            .unwrap();
    assert_eq!(
        (&now.file, now.pos, &now.gtid_set),
        (&committed.file, committed.pos, &committed.gtid_set),
        "the checkpoint does not move"
    );

    // Run 3 on B, the store healthy: every table reassessed, each outcome
    // recorded once, the window admitted once.
    faults.fail_writes_to.lock().unwrap().clear();
    let src = source(&sc, b, &st, OnSchemaDrift::Adapt, SnapshotMode::Never);
    let (items, _) = run(src, &st, b, &[], Duration::from_secs(10)).await;
    let got: Vec<_> = rows(&items)
        .iter()
        .map(|e| {
            test_common::row_view(e.after.as_ref().unwrap())["id"]
                .as_i64()
                .unwrap()
        })
        .collect();
    assert_eq!(got, vec![2, 2], "both rows of the window, once: {items:?}");
    for (table, outcome) in [("orders", "unchanged"), ("items", "adapted")] {
        let key = SchemaKey::new(TENANT, sc.id, &hash, db, table);
        let all = st
            .backend
            .log_list(MARKER_NS, &key.backend_key())
            .await
            .unwrap();
        assert_eq!(all.len(), 1, "one outcome of {table}");
        assert_eq!(
            serde_json::from_slice::<Value>(&all[0].1).unwrap()["outcome"],
            outcome
        );
        assert_eq!(
            st.activation(b, sc.id, db, table).await.len(),
            1,
            "{table} admitted once"
        );
        assert!(latest(table).await.is_some(), "{table}'s live shape");
    }
    // The live shape is drift's registration: checkpoint F (the failover
    // position, run 1's committed checkpoint), not the window's E.
    let key = SchemaKey::new(TENANT, sc.id, &hash, db, "items");
    let registered = st.registry.get_latest(&key).await.unwrap().unwrap();
    let at: Option<sources::MySqlCheckpoint> =
        serde_json::from_slice(registered.checkpoint.as_deref().unwrap())
            .unwrap();
    // The anchor records F as a GTID position (no file, no offset); the
    // window's E is a position on B, with B's file and offset, even where
    // the two GTID sets agree.
    assert_eq!(
        at.map(|c| (c.file, c.pos, c.gtid_set)),
        Some((String::new(), 0, committed.gtid_set.clone())),
        "items' registration carries F"
    );
    // Each marker names exactly its table's registration.
    for table in ["orders", "items"] {
        let key = SchemaKey::new(TENANT, sc.id, &hash, db, table);
        let marker = st.marker(b, sc.id, db, table).await.unwrap();
        let latest = st.registry.get_latest(&key).await.unwrap().unwrap();
        assert_eq!(
            (
                marker["current_schema_version"].as_i64(),
                marker["current_schema_hash"].as_str()
            ),
            (Some(latest.version as i64), Some(latest.hash.as_str())),
            "{table}'s marker names its registration"
        );
    }
}

/// A window batch whose acknowledgement is lost after it committed
/// resolves through its marker to the original complete outcome: both
/// rows once, each table's drift marker and registration once with its
/// outcome; a restart writes nothing more.
#[tokio::test]
#[ignore = "requires docker"]
async fn an_ambiguous_window_commit_resolves_to_the_original_drift_outcome() {
    init_test_tracing();
    let (_, b) = servers().await;
    let db = "fd_ack";
    let faults = Arc::new(FaultBackend::new());
    let (st, sc, _, hash) = drifted_on_b(db, &faults).await;
    *faults.lose_ack_for.lock().unwrap() = Some(MARKER_NS.into());
    let src = source(&sc, b, &st, OnSchemaDrift::Adapt, SnapshotMode::Never);
    let (items, _) =
        run(src, &st, b, &window_rows(db), Duration::from_secs(15)).await;
    assert!(
        faults.lose_ack_for.lock().unwrap().is_none(),
        "the window batch lost its ack"
    );
    assert_eq!(rows(&items).len(), 2, "both rows once: {items:?}");
    let outcome = |table: &'static str| {
        let key = SchemaKey::new(TENANT, sc.id, &hash, db, table);
        let backend = st.backend.clone();
        async move {
            backend
                .log_list(MARKER_NS, &key.backend_key())
                .await
                .unwrap()
                .into_iter()
                .map(|(_, b)| b)
                .collect::<Vec<_>>()
        }
    };
    let first = (outcome("orders").await, outcome("items").await);
    assert_eq!((first.0.len(), first.1.len()), (1, 1), "one marker each");
    assert_eq!(
        serde_json::from_slice::<Value>(&first.0[0]).unwrap()["outcome"],
        "unchanged"
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&first.1[0]).unwrap()["outcome"],
        "adapted"
    );
    let src = source(&sc, b, &st, OnSchemaDrift::Adapt, SnapshotMode::Never);
    let (items, _) = run(src, &st, b, &[], Duration::from_secs(8)).await;
    assert!(rows(&items).is_empty(), "nothing again: {items:?}");
    assert_eq!((outcome("orders").await, outcome("items").await), first);
    for table in ["orders", "items"] {
        assert_eq!(
            st.activation(b, sc.id, db, table).await.len(),
            1,
            "{table}"
        );
    }
}
