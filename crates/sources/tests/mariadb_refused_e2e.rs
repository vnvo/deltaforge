//! A MariaDB server is refused by the MySQL source and by its preflight with
//! the documented `Incompatible` error that names MariaDB, before any
//! MySQL-only query (`@@server_uuid`) and before any stream opens.

use std::sync::Arc;
use std::time::Duration;

use checkpoints::{CheckpointStore, MemCheckpointStore};
use common::AllowList;
use deltaforge_config::SnapshotCfg;
use deltaforge_core::Source;
use gate_ownership::GateOwned;
use sources::mysql::MySqlSource;
use sources::stream_probe::{reset_streams_opened, streams_opened};
use storage::{ArcStorageBackend, MemoryStorageBackend};
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};
use tokio::time::timeout;

mod test_common;

async fn mariadb() -> (ContainerAsync<GenericImage>, String) {
    let c = GenericImage::new("mariadb", "11.4")
        // The init script first runs a temporary server without TCP
        // (`port: 0`) that logs the same readiness line.
        .with_wait_for(WaitFor::message_on_stderr(
            "port: 3306  mariadb.org binary distribution",
        ))
        .with_exposed_port(3306.tcp())
        .with_env_var("MARIADB_ROOT_PASSWORD", "pw")
        .with_cmd([
            "--log-bin=mysql-bin",
            "--binlog-format=ROW",
            "--server-id=7",
        ])
        .gate_owned()
        .start()
        .await
        .expect("start mariadb");
    let port = c.get_host_port_ipv4(3306).await.unwrap();
    (
        c,
        format!("mysql://root:pw@127.0.0.1:{port}/?ssl-mode=DISABLED"),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn the_source_refuses_mariadb_as_incompatible() {
    let (_c, dsn) = mariadb().await;
    let backend: ArcStorageBackend = Arc::new(MemoryStorageBackend::new());
    let src = MySqlSource {
        id: "mariadb".into(),
        dsn: dsn.into(),
        tables: vec!["db.t".into()],
        tenant: "acme".into(),
        pipeline: "test".into(),
        registry: test_common::registry_on(&backend).await,
        registry_scope: sources::registry_scope::SharedRegistryScope::default(),
        backend,
        outbox_tables: AllowList::default(),
        snapshot_cfg: SnapshotCfg::default(),
        on_schema_drift: deltaforge_config::OnSchemaDrift::Adapt,
        table_options: Default::default(),
        rotation: None,
        snapshot_cohort: Default::default(),
        proofs: Default::default(),
        type_mapping: deltaforge_core::TypeMapping::V2,
        decode_workers: None,
        selection_cache_bytes: None,
    };
    reset_streams_opened();
    let ckpt: Arc<dyn CheckpointStore> =
        Arc::new(MemCheckpointStore::new().unwrap());
    let (tx, _rx) = test_common::acked_channel(&src, &ckpt, &src.id, 64);
    let handle = src.run(tx, ckpt).await;

    let result = timeout(Duration::from_secs(60), handle.join)
        .await
        .expect("MariaDB stops the source, it is not retried")
        .expect("the source task ends");
    match result {
        Err(deltaforge_core::SourceError::Incompatible { details }) => {
            assert!(details.contains("MariaDB"), "{details}");
            assert!(details.contains("11.4"), "names the version: {details}");
        }
        other => panic!("expected MariaDB to be incompatible, got {other:?}"),
    }
    assert_eq!(streams_opened(), 0, "no binlog stream opens");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn the_preflight_refuses_mariadb() {
    let (_c, dsn) = mariadb().await;
    let report = sources::mysql::mysql_health::run_preflight(
        &dsn,
        &[] as &[(&str, &str)],
        1,
    )
    .await
    .expect("the preflight reports");
    assert_eq!(
        report.hard_errors.len(),
        1,
        "only the refusal, no MySQL-only checks: {:?}",
        report.hard_errors
    );
    assert!(
        report.hard_errors[0].contains("MariaDB"),
        "{:?}",
        report.hard_errors
    );
}
