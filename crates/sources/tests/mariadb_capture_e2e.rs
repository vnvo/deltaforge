//! The MariaDB schema capture protocol on a live MariaDB 11.4
//! (docs/specs/mariadb-design.md, section 9): a catalog read between two
//! binlog positions, proven by the read-ahead DDL reader to hold no DDL of
//! the table between the rows' position and the capture's end.

mod test_common;

use std::time::Duration;

use gate_ownership::GateOwned;
use mysql_async::prelude::Queryable;
use sources::mariadb::catalog::{binlog_position, capture};
use sources::mariadb::ddl_reader::{DdlReader, ReaderTarget};
use sources::mariadb::gtid_position::MariadbGtidPosition;
use sources::mariadb::prover::{Proof, ProofLimits, prove};
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};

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
            .with_exposed_port(3306.tcp())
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
        Self { _c: c, port }
    }

    async fn conn(&self) -> mysql_async::Conn {
        let opts = mysql_async::Opts::from_url(&format!(
            "mysql://root:pw@127.0.0.1:{}/",
            self.port
        ))
        .unwrap();
        mysql_async::Conn::new(opts).await.unwrap()
    }

    /// Run `statements` on one session; the server's position after them.
    async fn run(&self, statements: &[&str]) -> MariadbGtidPosition {
        let mut c = self.conn().await;
        for s in statements {
            c.query_drop(*s).await.unwrap();
        }
        let pos = binlog_position(&mut c).await.unwrap();
        c.disconnect().await.unwrap();
        pos
    }

    fn reader(&self, start: &MariadbGtidPosition) -> DdlReader {
        DdlReader::spawn(
            ReaderTarget {
                // MariaDB 11.4 serves a self-signed certificate.
                url: format!(
                    "mysql://root:pw@127.0.0.1:{}/?ssl-mode=DISABLED",
                    self.port
                )
                .into(),
                server_id: 9002,
                // Not a Galera node.
                profile: Default::default(),
            },
            start.clone(),
            0,
        )
    }

    async fn prove(
        &self,
        reader: &DdlReader,
        table: &str,
        q: &MariadbGtidPosition,
    ) -> Proof {
        let mut c = self.conn().await;
        prove(reader, &mut c, "db", table, q, ProofLimits::default())
            .await
            .unwrap()
    }
}

fn columns(p: &Proof) -> Vec<String> {
    let captured = match p {
        Proof::Proven(c) | Proof::Changed { captured: c, .. } => c,
    };
    captured
        .schema
        .as_ref()
        .map(|s| s.columns.iter().map(|c| c.name.clone()).collect())
        .unwrap_or_default()
}

fn changed_by(p: &Proof) -> Option<String> {
    match p {
        Proof::Changed { ddl, .. } => Some(ddl.to_string()),
        Proof::Proven(_) => None,
    }
}

const SETUP: [&str; 3] = [
    "CREATE DATABASE db",
    "CREATE TABLE db.t(id INT PRIMARY KEY)",
    "CREATE TABLE db.u(id INT PRIMARY KEY)",
];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn a_shape_after_the_tables_last_ddl_is_proven() {
    let s = Server::start().await;
    s.run(&SETUP).await;
    let q = s.run(&["ALTER TABLE db.t ADD COLUMN c VARCHAR(10)"]).await;
    s.run(&["INSERT INTO db.t VALUES (1, 'one')"]).await;
    let reader = s.reader(&q);
    let proof = s.prove(&reader, "t", &q).await;
    assert_eq!(changed_by(&proof), None);
    assert_eq!(columns(&proof), ["id", "c"]);
    let Proof::Proven(c) = proof else {
        unreachable!()
    };
    let schema = c.schema.unwrap();
    assert_eq!(schema.primary_key, ["id"]);
    // The column's collation as the server reports it (the default differs
    // by release line: uca1400, id 2304, from 11.x; general_ci, id 45, on
    // 10.11), and its character set by name.
    let text = &schema.columns[1];
    let mut info = s.conn().await;
    let column = "(SELECT COLLATION_NAME FROM information_schema.COLUMNS \
                  WHERE TABLE_SCHEMA = 'db' AND TABLE_NAME = 't' \
                  AND COLUMN_NAME = 'c')";
    // 11.x names full collations in the applicability table (its
    // COLLATIONS table lists charset-free names); 10.11 has no such column.
    let id: Option<i64> = match info
        .query_first(format!(
            "SELECT ID FROM \
             information_schema.COLLATION_CHARACTER_SET_APPLICABILITY \
             WHERE FULL_COLLATION_NAME = {column}"
        ))
        .await
    {
        Ok(id) => id,
        Err(_) => info
            .query_first(format!(
                "SELECT ID FROM information_schema.COLLATIONS \
                 WHERE COLLATION_NAME = {column}"
            ))
            .await
            .unwrap(),
    };
    info.disconnect().await.unwrap();
    assert!(id.is_some());
    assert_eq!(text.collation_id, id);
    assert_eq!(text.charset_name.as_deref(), Some("utf8mb4"));
    assert_eq!(schema.columns[0].charset_name, None);

    // Rows at a position the server has not reached are another history.
    let ahead = MariadbGtidPosition::parse("0-7-99").unwrap();
    let mut conn = s.conn().await;
    let err = prove(
        &reader,
        &mut conn,
        "db",
        "t",
        &ahead,
        ProofLimits::default(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(err, deltaforge_core::SourceError::Lineage { .. }),
        "{err}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn ddl_after_the_rows_is_found_and_other_tables_do_not_matter() {
    let s = Server::start().await;
    let q = s.run(&SETUP).await;
    s.run(&["INSERT INTO db.t VALUES (1)", "INSERT INTO db.u VALUES (1)"])
        .await;
    let after = s
        .run(&[
            "ALTER TABLE db.u ADD COLUMN c INT",
            "ALTER TABLE db.t ADD COLUMN d INT",
        ])
        .await;
    assert_eq!(after.to_string(), "0-7-7");
    let reader = s.reader(&q);
    // db.t changed after its rows: the catalog has only the later shape.
    let t = s.prove(&reader, "t", &q).await;
    assert_eq!(changed_by(&t).as_deref(), Some("0-7-7"));
    assert_eq!(columns(&t), ["id", "d"]);
    // db.u's rows after its ALTER: db.t's ALTER does not matter.
    let u_rows = MariadbGtidPosition::parse("0-7-6").unwrap();
    assert_eq!(changed_by(&s.prove(&reader, "u", &u_rows).await), None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn compressed_unattributable_and_other_domain_ddl_are_found() {
    let s = Server::start().await;
    let q = s.run(&SETUP).await;
    let reader = s.reader(&q);

    let compressed = s
        .run(&[
            "SET GLOBAL log_bin_compress=ON",
            "SET GLOBAL log_bin_compress_min_len=10",
        ])
        .await;
    // A new session sees the global setting.
    let after = s
        .run(&["ALTER TABLE db.t ADD COLUMN c INT COMMENT 'a comment long enough to compress'"])
        .await;
    assert_eq!(compressed.to_string(), "0-7-3");
    assert_eq!(
        changed_by(&s.prove(&reader, "t", &q).await).as_deref(),
        Some("0-7-4")
    );

    // A MariaDB executable comment is part of the statement: db.u only.
    let mid = after.clone();
    s.run(&["/*M!100100 ALTER TABLE db.u ADD COLUMN c INT */"])
        .await;
    assert_eq!(changed_by(&s.prove(&reader, "t", &mid).await), None);
    assert_eq!(
        changed_by(&s.prove(&reader, "u", &mid).await).as_deref(),
        Some("0-7-5")
    );

    // A statement the classifier cannot attribute: every table.
    let before_seq = s.run(&[]).await;
    s.run(&["CREATE SEQUENCE db.s"]).await;
    assert_eq!(
        changed_by(&s.prove(&reader, "t", &before_seq).await).as_deref(),
        Some("0-7-6")
    );

    // Another domain.
    let before5 = s.run(&[]).await;
    s.run(&[
        "SET SESSION gtid_domain_id=5",
        "ALTER TABLE db.t ADD COLUMN e INT",
    ])
    .await;
    assert_eq!(
        changed_by(&s.prove(&reader, "t", &before5).await).as_deref(),
        Some("5-7-1")
    );
    assert_eq!(
        columns(&s.prove(&reader, "t", &before5).await),
        ["id", "c", "e"]
    );
}

/// Evidence for the lock argument: while ALTERs add columns one at a time
/// (the only transactions, on domain 0), every capture's column count lies
/// between the ALTERs its start position holds and those its end holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[ignore = "requires docker"]
async fn concurrent_ddl_is_never_seen_outside_the_capture_interval() {
    let s = Server::start().await;
    let base = s.run(&SETUP).await.get(0).unwrap().sequence;
    const ALTERS: u64 = 80;
    let mut ddl = s.conn().await;
    let writer = tokio::spawn(async move {
        for i in 1..=ALTERS {
            ddl.query_drop(format!("ALTER TABLE db.t ADD COLUMN c{i} INT"))
                .await
                .unwrap();
        }
    });
    let mut c = s.conn().await;
    let mut captures = 0;
    let mut inside = 0;
    while !writer.is_finished() || captures == 0 {
        let cap = capture(&mut c, "db", "t", 3, Duration::from_millis(10))
            .await
            .unwrap();
        let added = cap.schema.unwrap().columns.len() as u64 - 1;
        let lo = cap.before.get(0).unwrap().sequence - base;
        let hi = cap.after.get(0).unwrap().sequence - base;
        assert!(
            lo <= added && added <= hi,
            "{added} columns added, positions hold {lo}..={hi} ALTERs"
        );
        captures += 1;
        inside += usize::from(lo < hi);
    }
    writer.await.unwrap();
    assert!(captures > 10, "{captures} captures");
    eprintln!("{captures} captures, {inside} with a DDL inside the interval");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn the_reader_resumes_after_its_connection_is_killed() {
    let s = Server::start().await;
    let q = s.run(&SETUP).await;
    let reader = s.reader(&q);
    let first = s.run(&["INSERT INTO db.t VALUES (1)"]).await;
    reader
        .wait_covering(&first, Duration::from_secs(30))
        .await
        .unwrap();

    let mut c = s.conn().await;
    let ids: Vec<u64> = c
        .query("SELECT ID FROM information_schema.PROCESSLIST WHERE COMMAND = 'Binlog Dump'")
        .await
        .unwrap();
    assert_eq!(ids.len(), 1, "one dump connection");
    c.query_drop(format!("KILL {}", ids[0])).await.unwrap();

    s.run(&["ALTER TABLE db.t ADD COLUMN c INT"]).await;
    let proof = s.prove(&reader, "t", &first).await;
    assert_eq!(changed_by(&proof).as_deref(), Some("0-7-5"));
    assert!(reader.stopped().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn a_reader_at_a_position_the_server_refuses_stops() {
    let s = Server::start().await;
    let end = s.run(&SETUP).await;
    // Another server's history in a domain the server has.
    let reader = s.reader(&MariadbGtidPosition::parse("0-99-2").unwrap());
    let err = reader
        .wait_covering(&end, Duration::from_secs(60))
        .await
        .unwrap_err();
    assert!(err.contains("not in the master's binlog"), "{err}");
    let mut c = s.conn().await;
    let proof =
        prove(&reader, &mut c, "db", "t", &end, ProofLimits::default()).await;
    assert!(proof.is_err(), "never proven by a stopped reader");
}

/// A session holding locks gets the table skipped with a warning (1684)
/// while a DDL holds it: the read is invalid and the capture refuses it. A
/// session with no locks waits for the DDL and reads the result.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[ignore = "requires docker"]
async fn a_read_the_server_skips_is_never_taken_as_the_table() {
    use sources::mariadb::catalog::{TableRead, read_table};
    let s = Server::start().await;
    s.run(&SETUP).await;
    let mut ddl = s.conn().await;
    let slow = tokio::spawn(async move {
        // Holds the new table's exclusive lock for the whole statement.
        ddl.query_drop("CREATE TABLE db.slow AS SELECT SLEEP(4) AS s")
            .await
            .unwrap();
    });
    tokio::time::sleep(Duration::from_millis(800)).await;

    let mut locked = s.conn().await;
    locked.query_drop("LOCK TABLES db.u READ").await.unwrap();
    let read = read_table(&mut locked, "db", "slow").await.unwrap();
    assert!(
        matches!(read, TableRead::Invalid { warnings } if warnings > 0),
        "{read:?}"
    );
    let refused =
        capture(&mut locked, "db", "slow", 3, Duration::from_millis(50)).await;
    assert!(refused.is_err(), "{refused:?}");
    locked.query_drop("UNLOCK TABLES").await.unwrap();

    let mut clean = s.conn().await;
    let cap = capture(&mut clean, "db", "slow", 3, Duration::from_millis(50))
        .await
        .unwrap();
    assert!(slow.is_finished(), "the read waited for the DDL");
    let names: Vec<String> = cap
        .schema
        .unwrap()
        .columns
        .into_iter()
        .map(|c| c.name)
        .collect();
    assert_eq!(names, ["s"]);
    slow.await.unwrap();
}
