//! Type parity, part: PostgreSQL values. The suite description and how to run it
//! are in `type_parity_mysql_e2e.rs`; the shared code is in
//! `type_parity/common.rs`.
// Each part uses a part of the shared code.
#![allow(dead_code, unused_imports)]

const KAFKA_HOST_PORT: u16 = 9413;

include!("type_parity/common.rs");

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "live: PostgreSQL, Kafka, Schema Registry and RustFS"]
async fn postgres_values_keep_parity_across_snapshot_cdc_and_sinks() {
    let out = out_dir();
    pg_env(&out).await;
    assert_parity(Engine::Postgres, &["pg_initial", "pg_never"]).await;
}
