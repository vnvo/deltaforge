//! Process-level checks of the store gate through the real `deltaforge` binary
//! on a PostgreSQL store: a crashed server's lease runs out and the next start
//! takes over; a server paused past its lease is taken over and stops when it
//! resumes. `#[ignore]`d and gated on `DELTAFORGE_IT_PG_DSN`.
#![cfg(unix)]

use std::path::Path;
use std::process::{Child, Command};
use std::time::{Duration, Instant};

use storage::ArcStorageBackend;
use storage::adapters::store_gate::{self, GateRole, GateState};

fn bin() -> Command {
    Command::new(env!("CARGO_BIN_EXE_runner"))
}

async fn wait_for_server_gate(b: &ArcStorageBackend, pid: u32) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if let GateState::Held(h) = store_gate::status(b).await.unwrap()
            && h.role == GateRole::Server
            && h.pid == pid
        {
            return;
        }
        assert!(Instant::now() < deadline, "server never acquired the gate");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn wait_exit(child: &mut Child) -> std::process::ExitStatus {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        assert!(Instant::now() < deadline, "server did not exit");
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn signal(child: &Child, sig: &str) {
    let ok = Command::new("kill")
        .args([sig, &child.id().to_string()])
        .status()
        .unwrap()
        .success();
    assert!(ok, "kill {sig}");
}

/// A fresh PostgreSQL store database for one test; returns its DSN and a
/// guard that drops it.
async fn pg_store(tag: &str) -> (String, PgDb) {
    use tokio_postgres::NoTls;
    let dsn = std::env::var("DELTAFORGE_IT_PG_DSN")
        .expect("DELTAFORGE_IT_PG_DSN must be set to run this test");
    let db = format!("gate_cli_{tag}_{}", uuid::Uuid::new_v4().simple());
    let (admin, conn) = tokio_postgres::connect(&dsn, NoTls).await.unwrap();
    tokio::spawn(conn);
    admin
        .batch_execute(&format!("CREATE DATABASE {db}"))
        .await
        .unwrap();
    (format!("{dsn} dbname={db}"), PgDb { admin, db })
}

struct PgDb {
    admin: tokio_postgres::Client,
    db: String,
}

impl PgDb {
    async fn drop_db(self) {
        let _ = self
            .admin
            .batch_execute(&format!("DROP DATABASE {} WITH (FORCE)", self.db))
            .await;
    }
}

/// A server on the PostgreSQL store `dsn`, logging to `log`.
fn start_pg_server(dsn: &str, log: &Path) -> Child {
    start_pg_server_with(dsn, log, &[])
}

/// [`start_pg_server`] with extra arguments.
fn start_pg_server_with(dsn: &str, log: &Path, extra: &[&str]) -> Child {
    bin()
        .args(extra)
        .args([
            "--api-addr",
            "127.0.0.1:0",
            "--metrics-addr",
            "127.0.0.1:0",
            "--storage-backend",
            "postgres",
            "--storage-dsn",
            dsn,
        ])
        .stdout(log_file(log))
        .stderr(log_file(log))
        .spawn()
        .expect("spawn server")
}

/// Wait until the gate holder's acquisition is complete: its epoch is the
/// store's (published right after the record is won).
async fn wait_for_epoch_published(b: &ArcStorageBackend) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if let GateState::Held(h) = store_gate::status(b).await.unwrap()
            && let Some((_, epoch)) =
                b.slot_get("store_gate", "epoch").await.unwrap()
            && epoch == h.epoch.to_string().into_bytes()
        {
            return;
        }
        assert!(Instant::now() < deadline, "the epoch was never published");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// PostgreSQL: a crashed server's lease runs out and the next start takes
/// over by itself, within the lease time of its first look.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (DELTAFORGE_IT_PG_DSN)"]
async fn pg_a_crashed_server_is_taken_over_after_its_lease() {
    let (dsn, db) = pg_store("crash").await;
    let b: ArcStorageBackend = storage::PostgresStorageBackend::connect(&dsn)
        .await
        .unwrap();

    let dir = tempfile::tempdir().unwrap();
    let mut first = start_pg_server(&dsn, &dir.path().join("first.log"));
    wait_for_server_gate(&b, first.id()).await;
    signal(&first, "-KILL");
    wait_exit(&mut first);
    let GateState::Held(crashed) = store_gate::status(&b).await.unwrap() else {
        panic!("a crashed server leaves its record");
    };
    assert_eq!(crashed.liveness, Some(store_gate::Liveness::Lease));

    let started = Instant::now();
    let mut next = start_pg_server(&dsn, &dir.path().join("next.log"));
    wait_for_server_gate(&b, next.id()).await;
    let took = started.elapsed();
    assert!(took >= store_gate::DEFAULT_TTL, "took over after {took:?}");
    assert!(
        took < store_gate::DEFAULT_TTL * 3,
        "took over after {took:?}"
    );
    signal(&next, "-TERM");
    assert!(wait_exit(&mut next).success());
    assert_eq!(store_gate::status(&b).await.unwrap(), GateState::Unlocked);
    drop(b);
    db.drop_db().await;
}

/// PostgreSQL: a server paused past its lease is taken over; when it
/// resumes it learns it at once and exits with the gate-lost status, and
/// the new server keeps the gate.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (DELTAFORGE_IT_PG_DSN)"]
async fn pg_a_paused_server_taken_over_stops_when_it_resumes() {
    let (dsn, db) = pg_store("pause").await;
    let b: ArcStorageBackend = storage::PostgresStorageBackend::connect(&dsn)
        .await
        .unwrap();

    let dir = tempfile::tempdir().unwrap();
    let paused_log = dir.path().join("paused.log");
    let mut paused = start_pg_server(&dsn, &paused_log);
    wait_for_server_gate(&b, paused.id()).await;
    wait_for_epoch_published(&b).await;
    signal(&paused, "-STOP");
    let mut next = start_pg_server(&dsn, &dir.path().join("next.log"));
    wait_for_server_gate(&b, next.id()).await;

    signal(&paused, "-CONT");
    let status = wait_exit(&mut paused);
    assert_eq!(
        status.code(),
        Some(runner::EXIT_STORE_GATE_LOST),
        "{}",
        std::fs::read_to_string(&paused_log).unwrap()
    );
    let GateState::Held(h) = store_gate::status(&b).await.unwrap() else {
        panic!("the new server holds the gate");
    };
    assert_eq!(h.pid, next.id());

    signal(&next, "-TERM");
    assert!(wait_exit(&mut next).success());
    drop(b);
    db.drop_db().await;
}

/// PostgreSQL: `--gate-ttl` sets the lease the server records, and a
/// crashed holder is taken over after that lease, also by a start that
/// uses the default lease.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (DELTAFORGE_IT_PG_DSN)"]
async fn pg_gate_ttl_sets_the_lease_and_the_takeover_time() {
    let (dsn, db) = pg_store("ttl").await;
    let b: ArcStorageBackend = storage::PostgresStorageBackend::connect(&dsn)
        .await
        .unwrap();

    let dir = tempfile::tempdir().unwrap();
    let mut first = start_pg_server_with(
        &dsn,
        &dir.path().join("first.log"),
        &["--gate-ttl", "5"],
    );
    wait_for_server_gate(&b, first.id()).await;
    let GateState::Held(h) = store_gate::status(&b).await.unwrap() else {
        panic!("the server holds the gate");
    };
    assert_eq!(h.ttl_ms, Some(5_000));
    signal(&first, "-KILL");
    wait_exit(&mut first);

    let started = Instant::now();
    let mut next = start_pg_server(&dsn, &dir.path().join("next.log"));
    wait_for_server_gate(&b, next.id()).await;
    let took = started.elapsed();
    assert!(took >= Duration::from_secs(5), "took over after {took:?}");
    assert!(
        took < store_gate::DEFAULT_TTL,
        "took over after {took:?}: the default lease, not the holder's"
    );
    signal(&next, "-TERM");
    assert!(wait_exit(&mut next).success());
    drop(b);
    db.drop_db().await;
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// A `--standby` server on the PostgreSQL store `dsn`, with known API and
/// metrics addresses.
struct Ha {
    child: Child,
    api: String,
    metrics: String,
    log: std::path::PathBuf,
}

/// The server's log file: stdout (the log) and stderr (the banner) both
/// append to it, so a failure shows what the server did.
fn log_file(path: &Path) -> std::fs::File {
    std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .unwrap()
}

impl Ha {
    fn start(dsn: &str, dir: &Path, name: &str, extra: &[&str]) -> Self {
        let (api, metrics) = (free_port(), free_port());
        let log = dir.join(format!("{name}.log"));
        let child = bin()
            .args(extra)
            .args([
                "--standby",
                "--api-addr",
                &format!("127.0.0.1:{api}"),
                "--metrics-addr",
                &format!("127.0.0.1:{metrics}"),
                "--storage-backend",
                "postgres",
                "--storage-dsn",
                dsn,
            ])
            .stdout(log_file(&log))
            .stderr(log_file(&log))
            .spawn()
            .expect("spawn server");
        Self {
            child,
            api: format!("http://127.0.0.1:{api}"),
            metrics: format!("http://127.0.0.1:{metrics}/metrics"),
            log,
        }
    }

    fn log(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    /// `GET path` on the API: status and JSON body.
    async fn get(&self, path: &str) -> (u16, serde_json::Value) {
        let r = http()
            .get(format!("{}{path}", self.api))
            .send()
            .await
            .unwrap();
        (r.status().as_u16(), r.json().await.unwrap_or_default())
    }

    /// Wait until the API answers `/health`.
    async fn wait_for_api(&self) {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if let Ok(r) =
                http().get(format!("{}/health", self.api)).send().await
                && r.status() == 200
            {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "the API never answered:\n{}",
                self.log()
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// The value of the `deltaforge_standby` gauge.
    async fn standby_gauge(&self) -> Option<f64> {
        self.metric("deltaforge_standby").await
    }

    /// The value of the metric `name` (no labels).
    async fn metric(&self, name: &str) -> Option<f64> {
        let text = http()
            .get(&self.metrics)
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        text.lines()
            .find_map(|l| l.strip_prefix(&format!("{name} ")))
            .map(|v| v.trim().parse().unwrap())
    }
}

fn http() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap()
}

/// PostgreSQL: a standby serves the API while another server runs (alive,
/// not ready, naming the holder, no pipeline routes; ready for a probe that
/// accepts a standby), and takes over after the active server crashes,
/// within its lease time plus a poll, which counts one takeover. In HA mode
/// the API refuses pipeline changes.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (DELTAFORGE_IT_PG_DSN)"]
async fn pg_a_standby_serves_and_takes_over_after_a_crash() {
    let (dsn, db) = pg_store("standby").await;
    let b: ArcStorageBackend = storage::PostgresStorageBackend::connect(&dsn)
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let ttl = ["--gate-ttl", "5"];

    let mut active = Ha::start(&dsn, dir.path(), "active", &ttl);
    wait_for_server_gate(&b, active.child.id()).await;
    active.wait_for_api().await;
    let mut standby = Ha::start(&dsn, dir.path(), "standby", &ttl);
    standby.wait_for_api().await;

    // The holder shows from the standby's first read of the gate, which
    // can come just after its API starts.
    let deadline = Instant::now() + Duration::from_secs(10);
    let body = loop {
        let (status, body) = standby.get("/ready").await;
        assert_eq!(status, 503, "{body}");
        assert_eq!(body["status"], "standby");
        if !body["holder"].is_null() {
            break body;
        }
        assert!(Instant::now() < deadline, "no holder:\n{}", standby.log());
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert_eq!(body["holder"]["pid"], active.child.id());
    let (status, body) = standby.get("/pipelines").await;
    assert_eq!(status, 503, "{body}");
    assert_eq!(body["code"], "standby");
    assert_eq!(standby.standby_gauge().await, Some(1.0));
    let takeovers = "deltaforge_standby_takeovers_total";
    assert_eq!(standby.metric(takeovers).await, Some(0.0));
    let (status, body) = standby.get("/ready?standby=ok").await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["status"], "standby");
    // The first server took a free gate: not a takeover.
    assert_eq!(active.metric(takeovers).await, Some(0.0));

    // The active server is ready.
    assert_eq!(active.get("/ready").await.0, 200);

    signal(&active.child, "-KILL");
    wait_exit(&mut active.child);
    let started = Instant::now();
    wait_for_server_gate(&b, standby.child.id()).await;
    let took = started.elapsed();
    assert!(
        took < Duration::from_secs(5 + 5),
        "took over after {took:?}"
    );

    let deadline = Instant::now() + Duration::from_secs(30);
    while standby.get("/ready").await.0 != 200 {
        assert!(Instant::now() < deadline, "never ready:\n{}", standby.log());
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(standby.standby_gauge().await, Some(0.0));
    assert_eq!(standby.metric(takeovers).await, Some(1.0));

    signal(&standby.child, "-TERM");
    assert!(wait_exit(&mut standby.child).success(), "{}", standby.log());
    assert_eq!(store_gate::status(&b).await.unwrap(), GateState::Unlocked);
    drop(b);
    db.drop_db().await;
}

/// PostgreSQL: a clean shutdown of the active server releases the gate,
/// and the standby takes over at once, without waiting out the lease.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (DELTAFORGE_IT_PG_DSN)"]
async fn pg_a_standby_takes_over_at_once_on_a_clean_shutdown() {
    let (dsn, db) = pg_store("standby_term").await;
    let b: ArcStorageBackend = storage::PostgresStorageBackend::connect(&dsn)
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();

    let mut active = start_pg_server(&dsn, &dir.path().join("active.log"));
    wait_for_server_gate(&b, active.id()).await;
    let mut standby = Ha::start(&dsn, dir.path(), "standby", &[]);
    standby.wait_for_api().await;
    assert_eq!(standby.get("/ready").await.0, 503);

    signal(&active, "-TERM");
    assert!(wait_exit(&mut active).success());
    let started = Instant::now();
    wait_for_server_gate(&b, standby.child.id()).await;
    let took = started.elapsed();
    assert!(
        took < store_gate::DEFAULT_TTL / 3,
        "took over after {took:?}: a released gate needs no lease wait"
    );

    signal(&standby.child, "-TERM");
    assert!(wait_exit(&mut standby.child).success(), "{}", standby.log());
    drop(b);
    db.drop_db().await;
}

/// PostgreSQL: an active server paused past its lease is taken over by the
/// standby; when it resumes it exits with the gate-lost status, and the
/// standby keeps the gate.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (DELTAFORGE_IT_PG_DSN)"]
async fn pg_a_paused_active_is_taken_over_by_a_standby() {
    let (dsn, db) = pg_store("standby_pause").await;
    let b: ArcStorageBackend = storage::PostgresStorageBackend::connect(&dsn)
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let ttl = ["--gate-ttl", "5"];

    let mut paused = Ha::start(&dsn, dir.path(), "paused", &ttl);
    wait_for_server_gate(&b, paused.child.id()).await;
    wait_for_epoch_published(&b).await;
    let mut standby = Ha::start(&dsn, dir.path(), "standby", &ttl);
    standby.wait_for_api().await;
    signal(&paused.child, "-STOP");
    wait_for_server_gate(&b, standby.child.id()).await;

    signal(&paused.child, "-CONT");
    let status = wait_exit(&mut paused.child);
    assert_eq!(
        status.code(),
        Some(runner::EXIT_STORE_GATE_LOST),
        "{}",
        paused.log()
    );
    let GateState::Held(h) = store_gate::status(&b).await.unwrap() else {
        panic!("the standby holds the gate");
    };
    assert_eq!(h.pid, standby.child.id());

    signal(&standby.child, "-TERM");
    assert!(wait_exit(&mut standby.child).success(), "{}", standby.log());
    drop(b);
    db.drop_db().await;
}

/// PostgreSQL: a shutdown ends a standby's wait at once; it exits cleanly
/// and leaves the active server's gate alone.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (DELTAFORGE_IT_PG_DSN)"]
async fn pg_a_waiting_standby_stops_on_a_shutdown() {
    let (dsn, db) = pg_store("standby_stop").await;
    let b: ArcStorageBackend = storage::PostgresStorageBackend::connect(&dsn)
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();

    let mut active = start_pg_server(&dsn, &dir.path().join("active.log"));
    wait_for_server_gate(&b, active.id()).await;
    let mut standby = Ha::start(&dsn, dir.path(), "standby", &[]);
    standby.wait_for_api().await;

    let started = Instant::now();
    signal(&standby.child, "-TERM");
    assert!(wait_exit(&mut standby.child).success(), "{}", standby.log());
    assert!(started.elapsed() < Duration::from_secs(5));
    let GateState::Held(h) = store_gate::status(&b).await.unwrap() else {
        panic!("the active server keeps the gate");
    };
    assert_eq!(h.pid, active.id());

    signal(&active, "-TERM");
    assert!(wait_exit(&mut active).success());
    drop(b);
    db.drop_db().await;
}

/// A PostgreSQL source on the test server (database `db`, publication
/// `pub_saved`) with its password inline in the DSN, and a Redis sink on a
/// closed local port: no row is written, so the sink is never used.
fn saved_spec(name: &str, dsn: &str, slot: &str) -> serde_json::Value {
    serde_json::json!({
        "apiVersion": "deltaforge/v1",
        "kind": "Pipeline",
        "metadata": { "name": name, "tenant": "t" },
        "spec": {
            "source": { "type": "postgres", "config": {
                "id": format!("{name}-src"), "dsn": dsn,
                "publication": "pub_saved", "slot": slot,
                "tables": ["public.t"], "snapshot": { "mode": "never" } } },
            "processors": [],
            "sinks": [{ "type": "redis", "config": {
                "id": "r", "uri": "redis://127.0.0.1:1", "stream": "s" } }]
        }
    })
}

/// A source database with table `public.t` and publication `pub_saved`:
/// its DSN (with the password) and the database to drop.
async fn saved_source(tag: &str) -> (String, PgDb) {
    let (dsn, db) = pg_store(tag).await;
    let (c, conn) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
        .await
        .unwrap();
    tokio::spawn(conn);
    c.batch_execute(
        "CREATE TABLE t (id int PRIMARY KEY); \
         CREATE PUBLICATION pub_saved FOR TABLE t;",
    )
    .await
    .unwrap();
    (dsn, db)
}

/// The status of pipeline `name` on `server`, once it answers.
async fn pipeline_status(server: &Ha, name: &str) -> (u16, String) {
    let (status, body) = server.get(&format!("/pipelines/{name}")).await;
    (
        status,
        body["status"].as_str().unwrap_or_default().to_string(),
    )
}

/// PostgreSQL, HA mode: a pipeline made and paused through the API on the
/// active server is saved in the store, and the standby that takes over
/// has it, still paused. A spec with an inline secret is refused unless
/// the caller accepts clear text.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (DELTAFORGE_IT_PG_DSN)"]
async fn pg_saved_pipelines_survive_a_takeover() {
    let (dsn, db) = pg_store("saved").await;
    let b: ArcStorageBackend = storage::PostgresStorageBackend::connect(&dsn)
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let ttl = ["--gate-ttl", "5"];
    let mut active = Ha::start(&dsn, dir.path(), "active", &ttl);
    wait_for_server_gate(&b, active.child.id()).await;
    active.wait_for_api().await;
    let mut standby = Ha::start(&dsn, dir.path(), "standby", &ttl);
    standby.wait_for_api().await;

    let post = |path: String, body: Option<serde_json::Value>| async move {
        let mut req = http().post(path);
        if let Some(body) = body {
            req = req.json(&body);
        }
        let r = req.send().await.unwrap();
        (
            r.status().as_u16(),
            r.json::<serde_json::Value>().await.unwrap_or_default(),
        )
    };

    // An inline password is refused, and the answer names the override.
    let (src_dsn, src_db) = saved_source("savedsrc").await;
    let slot = format!("saved_{}", uuid::Uuid::new_v4().simple());
    let spec = saved_spec("p", &src_dsn, &slot);
    let (status, body) =
        post(format!("{}/pipelines", active.api), Some(spec.clone())).await;
    assert_eq!(status, 400, "{body}");
    assert_eq!(body["code"], "INLINE_SECRET");
    let message = body["message"].as_str().unwrap();
    assert!(message.contains("?unsafe_store_secrets=true"), "{message}");
    assert!(message.contains("spec.source.config.dsn"), "{message}");
    assert!(b.kv_get("pipelines.v1", "p").await.unwrap().is_none());

    // With the override it is created, saved and paused.
    let (status, body) = post(
        format!("{}/pipelines?unsafe_store_secrets=true", active.api),
        Some(spec),
    )
    .await;
    assert_eq!(status, 200, "{body}\n{}", active.log());
    let saved: serde_json::Value = serde_json::from_slice(
        &b.kv_get("pipelines.v1", "p").await.unwrap().unwrap(),
    )
    .unwrap();
    assert_eq!(saved["inline_secrets"][0], "spec.source.config.dsn");
    let (status, body) =
        post(format!("{}/pipelines/p/pause", active.api), None).await;
    assert_eq!(status, 200, "{body}\n{}", active.log());
    assert_eq!(body["status"], "paused", "{}", active.log());

    signal(&active.child, "-KILL");
    wait_exit(&mut active.child);
    wait_for_server_gate(&b, standby.child.id()).await;
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let (code, body) = standby.get("/pipelines/p").await;
        if code == 200 {
            assert_eq!(body["status"], "paused", "{body}\n{}", standby.log());
            break;
        }
        assert!(Instant::now() < deadline, "no pipeline:\n{}", standby.log());
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // Restored paused, it connects nothing: its source (which cannot
    // decode logically here) does not run, so it is still paused after the
    // source's 5 s retry wait.
    tokio::time::sleep(Duration::from_secs(7)).await;
    let (_, body) = standby.get("/pipelines/p").await;
    assert_eq!(body["status"], "paused", "{body}\n{}", standby.log());
    // A resume starts it.
    let (status, body) =
        post(format!("{}/pipelines/p/resume", standby.api), None).await;
    assert_eq!(status, 200, "{body}\n{}", standby.log());
    assert_ne!(body["status"], "paused", "{body}\n{}", standby.log());

    // An API pipeline can be deleted in HA mode, and stays deleted.
    let r = http()
        .delete(format!("{}/pipelines/p", standby.api))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status().as_u16(), 204, "{}", standby.log());
    assert_eq!(pipeline_status(&standby, "p").await.0, 404);
    let saved = b.kv_get("pipelines.v1", "p").await.unwrap();
    assert!(saved.is_none(), "the saved record is removed");

    signal(&standby.child, "-TERM");
    assert!(wait_exit(&mut standby.child).success(), "{}", standby.log());
    drop(b);
    db.drop_db().await;
    // The slot outlives the pipeline (delete keeps the source's slot).
    let _ = src_db
        .admin
        .execute("SELECT pg_drop_replication_slot($1)", &[&slot])
        .await;
    src_db.drop_db().await;
}

/// One server (no `--standby`) on the SQLite store `db`.
fn start_single(db: &Path, dir: &Path, name: &str, extra: &[&str]) -> Ha {
    let (api, metrics) = (free_port(), free_port());
    let log = dir.join(format!("{name}.log"));
    let child = bin()
        .args(extra)
        .args([
            "--api-addr",
            &format!("127.0.0.1:{api}"),
            "--metrics-addr",
            &format!("127.0.0.1:{metrics}"),
            "--storage-backend",
            "sqlite",
            "--storage-path",
            db.to_str().unwrap(),
        ])
        .stdout(log_file(&log))
        .stderr(log_file(&log))
        .spawn()
        .expect("spawn server");
    Ha {
        child,
        api: format!("http://127.0.0.1:{api}"),
        metrics: format!("http://127.0.0.1:{metrics}/metrics"),
        log,
    }
}

/// One server on a SQLite store: a pipeline made and stopped through the
/// API is there again, still stopped, after a restart. (The PostgreSQL
/// server is only the pipeline's source.)
#[tokio::test]
#[ignore = "requires a live PostgreSQL (DELTAFORGE_IT_PG_DSN)"]
async fn sqlite_saved_pipelines_survive_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let store = dir.path().join("df.db");
    let (src_dsn, src_db) = saved_source("restartsrc").await;
    let slot = format!("saved_{}", uuid::Uuid::new_v4().simple());

    let mut first = start_single(&store, dir.path(), "first", &[]);
    first.wait_for_api().await;
    let r = http()
        .post(format!("{}/pipelines?unsafe_store_secrets=true", first.api))
        .json(&saved_spec("p", &src_dsn, &slot))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status().as_u16(), 200, "{}", first.log());
    let r = http()
        .post(format!("{}/pipelines/p/stop", first.api))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status().as_u16(), 200, "{}", first.log());
    signal(&first.child, "-TERM");
    assert!(wait_exit(&mut first.child).success(), "{}", first.log());

    let mut second = start_single(&store, dir.path(), "second", &[]);
    second.wait_for_api().await;
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let (code, status) = pipeline_status(&second, "p").await;
        if code == 200 {
            assert_eq!(status, "stopped", "{}", second.log());
            break;
        }
        assert!(Instant::now() < deadline, "no pipeline:\n{}", second.log());
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    signal(&second.child, "-TERM");
    assert!(wait_exit(&mut second.child).success(), "{}", second.log());
    let _ = src_db
        .admin
        .execute("SELECT pg_drop_replication_slot($1)", &[&slot])
        .await;
    src_db.drop_db().await;
}

/// Write pipeline `name` of [`saved_spec`] as a config file, with `tenant`
/// (part of the retained-state binding) and label `env` (not part of it).
fn write_config(
    path: &Path,
    name: &str,
    dsn: &str,
    slot: &str,
    tenant: &str,
    env: &str,
) {
    let mut spec = saved_spec(name, dsn, slot);
    spec["metadata"]["tenant"] = serde_json::json!(tenant);
    spec["metadata"]["labels"] = serde_json::json!({ "env": env });
    std::fs::write(path, serde_json::to_string_pretty(&spec).unwrap()).unwrap();
}

/// `GET /pipelines/{name}` once the API answers and the pipeline is
/// registered.
async fn wait_pipeline(server: &Ha, name: &str) -> serde_json::Value {
    server.wait_for_api().await;
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let (code, body) = server.get(&format!("/pipelines/{name}")).await;
        if code == 200 {
            return body;
        }
        assert!(Instant::now() < deadline, "no pipeline:\n{}", server.log());
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn send(req: reqwest::RequestBuilder) -> (u16, serde_json::Value) {
    let r = req.send().await.unwrap();
    (
        r.status().as_u16(),
        r.json::<serde_json::Value>().await.unwrap_or_default(),
    )
}

fn stop_server(server: &mut Ha) {
    signal(&server.child, "-TERM");
    assert!(wait_exit(&mut server.child).success(), "{}", server.log());
}

/// One server on a SQLite store: an API patch of a config-file pipeline
/// is saved as an overlay and is there after a restart. When the file
/// changes under it, the pipeline is held (`config_drift`, `/ready` 503)
/// until it is rebased. A config pipeline cannot be deleted.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (DELTAFORGE_IT_PG_DSN)"]
async fn sqlite_a_config_patch_is_kept_and_a_file_change_holds_it() {
    let dir = tempfile::tempdir().unwrap();
    let store = dir.path().join("df.db");
    let cfg = dir.path().join("pipelines.yaml");
    let (src_dsn, src_db) = saved_source("overlaysrc").await;
    let slot = format!("overlay_{}", uuid::Uuid::new_v4().simple());
    write_config(&cfg, "c", &src_dsn, &slot, "t1", "a");
    let with_cfg = ["--config", cfg.to_str().unwrap()];

    let mut first = start_single(&store, dir.path(), "first", &with_cfg);
    wait_pipeline(&first, "c").await;
    let (code, body) = send(
        http()
            .patch(format!("{}/pipelines/c", first.api))
            .json(&serde_json::json!({"spec": {"batch": {"max_events": 77}}})),
    )
    .await;
    assert_eq!(code, 200, "{body}\n{}", first.log());
    let got = wait_pipeline(&first, "c").await;
    // The file has no batch section, so the overlay holds the whole batch
    // section of the effective spec (with its defaults).
    let fields = got["overlay"]["fields"].as_array().unwrap();
    assert!(fields.contains(&"spec.batch.max_events".into()), "{got}");
    let (code, body) =
        send(http().delete(format!("{}/pipelines/c", first.api))).await;
    assert_eq!(code, 409, "{body}");
    assert_eq!(body["code"], "config_managed");
    stop_server(&mut first);

    // Same file: the patch is applied.
    let mut second = start_single(&store, dir.path(), "second", &with_cfg);
    let got = wait_pipeline(&second, "c").await;
    assert_eq!(got["spec"]["spec"]["batch"]["max_events"], 77, "{got}");
    assert!(got.get("hold").is_none(), "{got}");
    stop_server(&mut second);

    // The file changes a bound field: the pipeline is held, and a rebase
    // is refused by the binding check with nothing changed.
    write_config(&cfg, "c", &src_dsn, &slot, "t2", "a");
    let mut third = start_single(&store, dir.path(), "third", &with_cfg);
    let got = wait_pipeline(&third, "c").await;
    assert_eq!(got["hold"]["code"], "config_drift", "{got}");
    assert_eq!(got["status"], "stopped");
    let (code, ready) = third.get("/ready").await;
    assert_eq!(code, 503, "{ready}");
    let (code, body) =
        send(http().post(format!("{}/pipelines/c/resume", third.api))).await;
    assert_eq!((code, body["code"].as_str()), (409, Some("config_drift")));
    let (code, body) =
        send(http().post(format!("{}/pipelines/c/rebase", third.api))).await;
    assert_eq!(code, 409, "{body}");
    assert_eq!(body["code"], "RETAINED_STATE_INCOMPATIBLE");
    let got = wait_pipeline(&third, "c").await;
    assert_eq!(got["hold"]["code"], "config_drift", "still held: {got}");
    stop_server(&mut third);

    // The file changes a field outside the binding: rebase applies the
    // saved patch on the new file spec.
    write_config(&cfg, "c", &src_dsn, &slot, "t1", "b");
    let mut fourth = start_single(&store, dir.path(), "fourth", &with_cfg);
    let got = wait_pipeline(&fourth, "c").await;
    assert_eq!(got["hold"]["code"], "config_drift", "{got}");
    let (code, body) =
        send(http().post(format!("{}/pipelines/c/rebase", fourth.api))).await;
    assert_eq!(code, 200, "{body}\n{}", fourth.log());
    let got = wait_pipeline(&fourth, "c").await;
    assert!(got.get("hold").is_none(), "{got}");
    assert_eq!(got["spec"]["spec"]["batch"]["max_events"], 77);
    assert_eq!(got["spec"]["metadata"]["labels"]["env"], "b");
    let (code, ready) = fourth.get("/ready").await;
    assert_ne!(
        ready["blocked_pipelines"][0]["hold"]["code"], "config_drift",
        "{code} {ready}"
    );
    stop_server(&mut fourth);

    let _ = src_db
        .admin
        .execute("SELECT pg_drop_replication_slot($1)", &[&slot])
        .await;
    src_db.drop_db().await;
}

/// PostgreSQL, HA mode: an API patch of a config-file pipeline on the
/// active server is kept by the standby that takes over.
#[tokio::test]
#[ignore = "requires a live PostgreSQL (DELTAFORGE_IT_PG_DSN)"]
async fn pg_a_config_patch_survives_a_takeover() {
    let (dsn, db) = pg_store("overlayha").await;
    let b: ArcStorageBackend = storage::PostgresStorageBackend::connect(&dsn)
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let cfg = dir.path().join("pipelines.yaml");
    let (src_dsn, src_db) = saved_source("overlayhasrc").await;
    let slot = format!("overlay_{}", uuid::Uuid::new_v4().simple());
    write_config(&cfg, "c", &src_dsn, &slot, "t1", "a");
    let args = ["--gate-ttl", "5", "--config", cfg.to_str().unwrap()];
    let mut active = Ha::start(&dsn, dir.path(), "active", &args);
    wait_for_server_gate(&b, active.child.id()).await;
    wait_pipeline(&active, "c").await;
    let mut standby = Ha::start(&dsn, dir.path(), "standby", &args);
    standby.wait_for_api().await;

    let (code, body) = send(
        http()
            .patch(format!("{}/pipelines/c", active.api))
            .json(&serde_json::json!({"spec": {"batch": {"max_events": 77}}})),
    )
    .await;
    assert_eq!(code, 200, "{body}\n{}", active.log());

    signal(&active.child, "-KILL");
    wait_exit(&mut active.child);
    wait_for_server_gate(&b, standby.child.id()).await;
    let got = wait_pipeline(&standby, "c").await;
    assert_eq!(got["spec"]["spec"]["batch"]["max_events"], 77, "{got}");
    assert!(got.get("hold").is_none(), "{got}");

    stop_server(&mut standby);
    drop(b);
    db.drop_db().await;
    // The slot outlives the servers: wait for the killed server's
    // replication connection to go, then drop it.
    let deadline = Instant::now() + Duration::from_secs(30);
    while src_db
        .admin
        .execute("SELECT pg_drop_replication_slot($1)", &[&slot])
        .await
        .is_err()
        && Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    src_db.drop_db().await;
}
