//! MariaDB controlled credential rotation on a live MariaDB 11.4.
//!
//! The source's credentials come from projected files. The rotation
//! changes the user (`df` to `df2`), so the server's process list shows
//! which credentials every connection uses:
//!
//! - after the rotation no connection of the old user is left (binlog
//!   stream, DDL reader, catalog), the old user can be dropped, and rows
//!   written all through the rotation arrive exactly once, in order;
//! - a candidate without the replication grants is refused: the old
//!   credentials keep the stream, nothing is lost, and a valid candidate
//!   published after it applies.
//!
//! ```bash
//! cargo test -p sources --test mariadb_rotation_e2e -- --include-ignored --test-threads=1
//! ```

use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use checkpoints::{CheckpointStore, MemCheckpointStore};
use deltaforge_config::{
    CredentialRotationCfg, MariadbSrcCfg, RotationTriggerCfg,
    SourceCredentialsCfg,
};
use deltaforge_core::canonical::{CanonicalValue, DbValue};
use deltaforge_core::{Source, SourceHandle, SourceItem};
use gate_ownership::GateOwned;
use mysql_async::prelude::Queryable;
use secrets::{
    FileMode, FilePolicy, FileResolver, SecretProvider, SecretReference,
    SecretResolver,
};
use sources::credentials::resolve_mariadb_credentials;
use sources::mariadb::source::MariadbSource;
use storage::{ArcStorageBackend, MemoryStorageBackend};
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};
use tokio::sync::mpsc::Receiver;
use tokio::time::timeout;

mod test_common;

const LIMIT: usize = 1 << 20;
static UNIQ: AtomicU64 = AtomicU64::new(0);

/// A Kubernetes-projected-Secret-like layout under a unique temp root.
struct Projected {
    root: PathBuf,
    version: u64,
}

impl Projected {
    fn new(user: &str, password: &str) -> Self {
        let n = UNIQ.fetch_add(1, Ordering::Relaxed);
        let root = std::env::temp_dir()
            .join(format!("df-mdbrot-{}-{n}", std::process::id()));
        std::fs::create_dir_all(&root).unwrap();
        let mut p = Projected { root, version: 0 };
        p.publish(user, password);
        p
    }

    fn publish(&mut self, user: &str, password: &str) {
        use std::io::Write;
        self.version += 1;
        let data = self.root.join(format!("..{:04}", self.version));
        std::fs::create_dir_all(&data).unwrap();
        for (name, value) in [("username", user), ("password", password)] {
            let mut f = std::fs::File::create(data.join(name)).unwrap();
            f.write_all(value.as_bytes()).unwrap();
            f.sync_all().unwrap();
        }
        let link = self.root.join("..data");
        let _ = std::fs::remove_file(&link);
        symlink(&data, &link).unwrap();
        for name in ["username", "password"] {
            let key = self.root.join(name);
            let _ = std::fs::remove_file(&key);
            symlink(self.root.join("..data").join(name), &key).unwrap();
        }
    }

    fn key(&self, name: &str) -> SecretReference {
        SecretReference::new(
            SecretProvider::File,
            self.root.join(name).to_str().unwrap(),
        )
    }
}

impl Drop for Projected {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn file_resolver(root: &Path) -> Arc<dyn SecretResolver> {
    Arc::new(FileResolver::new(FilePolicy {
        max_size: LIMIT,
        mode: FileMode::ProjectedVolume {
            trusted_root: root.to_path_buf(),
        },
        trim_trailing_newline: false,
    }))
}

struct Server {
    _c: ContainerAsync<GenericImage>,
    port: u16,
}

impl Server {
    async fn start() -> Self {
        let c = GenericImage::new("mariadb", test_common::mariadb_tag())
            // The init script first runs a temporary server without TCP
            // (`port: 0`) that logs the same readiness line.
            .with_wait_for(WaitFor::message_on_stderr(
                "port: 3306  mariadb.org binary distribution",
            ))
            .with_exposed_port(IntoContainerPort::tcp(3306))
            .with_env_var("MARIADB_ROOT_PASSWORD", "pw")
            .with_cmd([
                "--log-bin=mysql-bin",
                "--binlog-format=ROW",
                "--log-slave-updates",
                "--server-id=7",
            ])
            .gate_owned()
            .start()
            .await
            .expect("start mariadb");
        let port = c.get_host_port_ipv4(3306).await.unwrap();
        let s = Self { _c: c, port };
        let mut ddl = vec![
            "CREATE DATABASE db".to_string(),
            "CREATE TABLE db.t (id BIGINT PRIMARY KEY, v VARCHAR(32))".into(),
        ];
        for (user, grants) in [
            ("df", true),
            ("df2", true),
            // Can connect and read, but has no replication grants.
            ("nogrant", false),
        ] {
            ddl.push(format!(
                "CREATE USER '{user}'@'%' IDENTIFIED BY 'pw-{user}'"
            ));
            ddl.push(format!("GRANT SELECT ON db.* TO '{user}'@'%'"));
            if grants {
                ddl.push(format!(
                    "GRANT REPLICATION SLAVE, BINLOG MONITOR ON *.* TO '{user}'@'%'"
                ));
            }
        }
        s.root(&ddl).await;
        s
    }

    fn root_dsn(&self) -> String {
        format!("mysql://root:pw@127.0.0.1:{}/?ssl-mode=DISABLED", self.port)
    }

    async fn root(&self, statements: &[String]) {
        let opts = sources::mysql::connect_opts(&self.root_dsn()).unwrap();
        let mut c = mysql_async::Conn::new(opts).await.unwrap();
        for s in statements {
            c.query_drop(s.as_str())
                .await
                .unwrap_or_else(|e| panic!("{s}: {e}"));
        }
        c.disconnect().await.unwrap();
    }

    /// The connections of `user` (their command, e.g. `Binlog Dump`).
    async fn sessions_of(&self, user: &str) -> Vec<String> {
        let opts = sources::mysql::connect_opts(&self.root_dsn()).unwrap();
        let mut c = mysql_async::Conn::new(opts).await.unwrap();
        let rows: Vec<String> = c
            .exec(
                "SELECT COMMAND FROM information_schema.PROCESSLIST WHERE USER = ?",
                (user,),
            )
            .await
            .unwrap();
        c.disconnect().await.unwrap();
        rows
    }

    /// Wait until `ready(sessions of user)` holds.
    async fn wait_sessions(
        &self,
        user: &str,
        what: &str,
        ready: impl Fn(&[String]) -> bool,
    ) {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let s = self.sessions_of(user).await;
            if ready(&s) {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "{what}: sessions of {user}: {s:?}"
            );
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }
}

fn cfg(s: &Server, proj: &Projected) -> MariadbSrcCfg {
    MariadbSrcCfg {
        id: "maria-rot".into(),
        dsn: Some(format!("mysql://127.0.0.1:{}/?ssl-mode=DISABLED", s.port)),
        dsn_secret: None,
        credentials: Some(SourceCredentialsCfg {
            username: Some(proj.key("username")),
            password: Some(proj.key("password")),
        }),
        tables: vec!["db.t".into()],
        table_options: Default::default(),
        snapshot: Default::default(),
        outbox: None,
        decode_workers: None,
        selection_cache_bytes: None,
        proofs: Default::default(),
        rotation: Some(CredentialRotationCfg {
            trigger: RotationTriggerCfg::File {
                trusted_root: proj.root.clone(),
            },
            poll_interval_ms: 200,
            debounce_ms: 200,
            max_secret_bytes: LIMIT,
            apply_timeout_ms: 30_000,
        }),
        on_schema_drift: Default::default(),
    }
}

struct Run {
    handle: SourceHandle,
    rx: Receiver<SourceItem>,
}

/// Start the source through the production credential and rotation paths.
async fn start(s: &Server, proj: &Projected) -> Run {
    let cfg = cfg(s, proj);
    let resolver = file_resolver(&proj.root);
    let dsn = resolve_mariadb_credentials(&cfg, resolver.as_ref())
        .await
        .expect("resolve the credentials")
        .build_dsn()
        .expect("build the dsn");
    let rotation = sources::mariadb::rotation::build_spec(&cfg, resolver)
        .await
        .expect("build the rotation spec");
    assert!(rotation.is_some());
    let backend: ArcStorageBackend = Arc::new(MemoryStorageBackend::new());
    let src = MariadbSource {
        on_schema_drift: Default::default(),
        id: cfg.id.clone(),
        dsn: dsn.into(),
        tables: cfg.tables.clone(),
        tenant: "acme".into(),
        pipeline: "rot".into(),
        registry: test_common::registry_on(&backend).await,
        registry_scope: Default::default(),
        backend: Arc::clone(&backend),
        type_mapping: deltaforge_core::TypeMapping::V2,
        server_id: 9400,
        limits: Default::default(),
        snapshot_cfg: Default::default(),
        snapshot_cohort: Default::default(),
        table_options: Default::default(),
        outbox_tables: Default::default(),
        decode_workers: None,
        selection_cache_bytes: None,
        rotation,
    };
    let ckpt: Arc<dyn CheckpointStore> =
        Arc::new(MemCheckpointStore::new().unwrap());
    let (tx, rx) = test_common::committing_channel(&src, &ckpt, &src.id, 1024);
    let handle = src.run(tx, Arc::clone(&ckpt)).await;
    timeout(Duration::from_secs(60), handle.ready.wait())
        .await
        .expect("the source is ready");
    Run { handle, rx }
}

/// The ids of inserted rows, until `until` has arrived.
async fn ids_until(rx: &mut Receiver<SourceItem>, until: i64) -> Vec<i64> {
    let mut ids = Vec::new();
    loop {
        let item = timeout(Duration::from_secs(60), rx.recv())
            .await
            .unwrap_or_else(|_| {
                panic!("row {until} did not arrive; got {ids:?}")
            })
            .expect("the source runs");
        let SourceItem::Event(e) = item else { continue };
        let Some(after) = e.after.as_ref() else {
            continue;
        };
        if let Some(CanonicalValue::Db(DbValue::Int { value, .. })) =
            after.get("id")
        {
            ids.push(*value);
            if *value == until {
                return ids;
            }
        }
    }
}

/// Drain `rx` (as the coordinator does) into the ids of inserted rows.
fn collector(
    mut rx: Receiver<SourceItem>,
) -> (Arc<std::sync::Mutex<Vec<i64>>>, tokio::task::JoinHandle<()>) {
    let ids = Arc::new(std::sync::Mutex::new(Vec::new()));
    let out = Arc::clone(&ids);
    let task = tokio::spawn(async move {
        while let Some(item) = rx.recv().await {
            let SourceItem::Event(e) = item else { continue };
            let Some(after) = e.after.as_ref() else {
                continue;
            };
            if let Some(CanonicalValue::Db(DbValue::Int { value, .. })) =
                after.get("id")
            {
                out.lock().unwrap().push(*value);
            }
        }
    });
    (ids, task)
}

/// Wait until the collected ids hold `last`.
async fn wait_for_id(ids: &std::sync::Mutex<Vec<i64>>, last: i64) -> Vec<i64> {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let now = ids.lock().unwrap().clone();
        if now.contains(&last) {
            return now;
        }
        assert!(Instant::now() < deadline, "row {last} did not arrive");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Insert rows `range` one transaction each, `pause` apart.
fn writer(
    root_dsn: String,
    range: std::ops::Range<i64>,
    pause: Duration,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let opts = sources::mysql::connect_opts(&root_dsn).unwrap();
        let mut c = mysql_async::Conn::new(opts).await.unwrap();
        for i in range {
            c.query_drop(format!("INSERT INTO db.t VALUES ({i}, 'v{i}')"))
                .await
                .unwrap();
            tokio::time::sleep(pause).await;
        }
        c.disconnect().await.unwrap();
    })
}

/// Insert rows from 0, one transaction each and without a pause, until
/// `stop` is set; the last id written.
fn busy_writer(
    root_dsn: String,
    stop: Arc<std::sync::atomic::AtomicBool>,
) -> tokio::task::JoinHandle<i64> {
    tokio::spawn(async move {
        let opts = sources::mysql::connect_opts(&root_dsn).unwrap();
        let mut c = mysql_async::Conn::new(opts).await.unwrap();
        let mut i = 0i64;
        while !stop.load(Ordering::SeqCst) {
            c.query_drop(format!("INSERT INTO db.t VALUES ({i}, 'v{i}')"))
                .await
                .unwrap();
            i += 1;
        }
        c.disconnect().await.unwrap();
        i - 1
    })
}

/// A rotation to another user leaves no connection of the old one, and rows
/// written all through it arrive exactly once, in order.
#[tokio::test]
#[ignore = "requires docker"]
async fn a_rotation_moves_every_connection_and_loses_nothing() {
    let s = Server::start().await;
    let mut proj = Projected::new("df", "pw-df");
    let run = start(&s, &proj).await;
    let (ids, collect) = collector(run.rx);
    // The stream and the DDL reader dump with the first credentials.
    s.wait_sessions("df", "before", |c| {
        c.iter().filter(|x| x.starts_with("Binlog Dump")).count() == 2
    })
    .await;

    // Rows written without a pause before, during and after the rotation:
    // the switch must happen while they flow.
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let w = busy_writer(s.root_dsn(), Arc::clone(&stop));
    tokio::time::sleep(Duration::from_millis(1500)).await;
    proj.publish("df2", "pw-df2");
    s.wait_sessions("df2", "during the writes", |c| {
        c.iter().filter(|x| x.starts_with("Binlog Dump")).count() == 2
    })
    .await;
    assert!(!w.is_finished());
    tokio::time::sleep(Duration::from_millis(500)).await;
    stop.store(true, Ordering::SeqCst);
    let last = w.await.unwrap();
    let got = wait_for_id(&ids, last).await;
    assert_eq!(
        got,
        (0..=last).collect::<Vec<_>>(),
        "every row once, in order"
    );

    // Every connection moved: none of the old user is left.
    s.wait_sessions("df", "after", |c| c.is_empty()).await;

    // The old user can go; the stream goes on.
    s.root(&["DROP USER 'df'@'%'".into()]).await;
    s.root(&["INSERT INTO db.t VALUES (1000000, 'after-drop')".into()])
        .await;
    let got = wait_for_id(&ids, 1_000_000).await;
    assert_eq!(
        got.len() as i64,
        last + 2,
        "only the new row after the drop"
    );

    run.handle.stop();
    timeout(Duration::from_secs(30), run.handle.join)
        .await
        .expect("the source stops")
        .expect("the task ends")
        .expect("a clean stop");
    collect.abort();
}

/// A candidate without the replication grants is refused: the old
/// credentials keep the stream and nothing is lost; a valid candidate
/// published after it applies.
#[tokio::test]
#[ignore = "requires docker"]
async fn a_candidate_without_replication_grants_keeps_the_old_credentials() {
    let s = Server::start().await;
    let mut proj = Projected::new("df", "pw-df");
    let mut run = start(&s, &proj).await;
    s.wait_sessions("df", "before", |c| {
        c.iter().filter(|x| x.starts_with("Binlog Dump")).count() == 2
    })
    .await;

    let w = writer(s.root_dsn(), 0..150, Duration::from_millis(20));
    tokio::time::sleep(Duration::from_millis(1000)).await;
    proj.publish("nogrant", "pw-nogrant");
    w.await.unwrap();
    assert_eq!(
        ids_until(&mut run.rx, 149).await,
        (0..150).collect::<Vec<_>>()
    );
    // Still the old user's two dumps; the refused one holds none.
    tokio::time::sleep(Duration::from_secs(3)).await;
    s.wait_sessions("df", "refused", |c| {
        c.iter().filter(|x| x.starts_with("Binlog Dump")).count() == 2
    })
    .await;
    s.wait_sessions("nogrant", "refused", |c| {
        !c.iter().any(|x| x.starts_with("Binlog Dump"))
    })
    .await;

    proj.publish("df2", "pw-df2");
    s.wait_sessions("df2", "valid", |c| {
        c.iter().filter(|x| x.starts_with("Binlog Dump")).count() == 2
    })
    .await;
    s.root(&["INSERT INTO db.t VALUES (500, 'valid')".into()])
        .await;
    assert_eq!(ids_until(&mut run.rx, 500).await, vec![500]);

    run.handle.stop();
    let _ = timeout(Duration::from_secs(30), run.handle.join).await;
}
