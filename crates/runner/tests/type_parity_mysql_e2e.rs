//! Type parity: every value a source table holds reaches each sink
//! identically whether the snapshot or CDC read it.
//!
//! Each probed table runs through three real pipelines per run, built by the
//! pipeline manager from a live source: Kafka JSON (native envelope), Kafka
//! Avro and Kafka Protobuf (Schema Registry, DDL-derived schemas) and S3
//! Parquet (RustFS, durable sink). One pipeline per (sink, table), so a refusal hides nothing
//! else. MySQL and MariaDB run under `binlog_row_metadata` MINIMAL and
//! FULL, every source under snapshot modes `initial` and `never`. MariaDB
//! probes the MySQL tables it has and its own types (`UUID`, `INET4`,
//! `INET6`). Rows are inserted
//! (ids 1.., read by the snapshot), inserted again by CDC (ids 101..),
//! updated to the next row's values and deleted. Per sink and table:
//!
//! - a snapshot row's after image equals the CDC insert of the same values;
//! - an update's before image equals the row it changed and its after image
//!   the insert of the values it set; a delete's before image equals the
//!   update's after image;
//! - CDC output is identical across row-metadata settings and snapshot
//!   modes;
//! - no event is missing, duplicated or unexpected, and nothing is refused.
//!
//! Tables of values that must be refused assert the refusal instead:
//!
//! - a MySQL ENUM index 0 and a PostgreSQL array whose lower bound is not 1
//!   stop the source (`source_decode_failed`) with no event for the row;
//! - MySQL zero dates, PostgreSQL infinities and `24:00:00` keep parity in
//!   native JSON and are refused by Avro, Protobuf and Parquet
//!   (`sink_conversion_failed`);
//! - a PostgreSQL update that leaves a TOASTed value unchanged omits it from
//!   native JSON (listed in `unchanged_columns`) and is refused by Avro and
//!   Parquet.
//!
//! Raw output goes to `$TYPE_PROBE_OUT` (default `target/type-probe/<ts>`)
//! for `scripts/type-probe-report.py`: `env.json`, `schema-<run>.json`,
//! `records-<run>.jsonl` (one line per sink record), `sql-<run>.jsonl` and
//! `pipelines-<run>.json` (final status and incidents).
//!
//! ```bash
//! cargo test -p runner --test type_parity_mysql_e2e -- --include-ignored --nocapture --test-threads=1
//! ```
//!
//! The suite is split into one file per part (`type_parity_*_e2e.rs`) with
//! the shared code in `type_parity/common.rs`, so the parts run in parallel.
// Each part uses a part of the shared code.
#![allow(dead_code, unused_imports)]

const KAFKA_HOST_PORT: u16 = 9411;

include!("type_parity/common.rs");

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "live: MySQL, Kafka, Schema Registry and RustFS"]
async fn mysql_values_keep_parity_across_snapshot_cdc_and_sinks() {
    let out = out_dir();
    mysql_env(&out, Engine::Mysql).await;
    assert_parity(
        Engine::Mysql,
        &[
            "MINIMAL_initial",
            "FULL_initial",
            "MINIMAL_never",
            "FULL_never",
        ],
    )
    .await;
}
