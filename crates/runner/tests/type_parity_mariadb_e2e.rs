//! Type parity, part: MariaDB values. The suite description and how to run it
//! are in `type_parity_mysql_e2e.rs`; the shared code is in
//! `type_parity/common.rs`.
// Each part uses a part of the shared code.
#![allow(dead_code, unused_imports)]

const KAFKA_HOST_PORT: u16 = 9412;

include!("type_parity/common.rs");

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "live: MariaDB, Kafka, Schema Registry and RustFS"]
async fn mariadb_values_keep_parity_across_snapshot_cdc_and_sinks() {
    let out = out_dir();
    mysql_env(&out, Engine::Mariadb).await;
    // Run names keep MariaDB topics and S3 prefixes apart from MySQL's.
    assert_parity(
        Engine::Mariadb,
        &[
            "mdb_MINIMAL_initial",
            "mdb_FULL_initial",
            "mdb_MINIMAL_never",
            "mdb_FULL_never",
        ],
    )
    .await;
}
