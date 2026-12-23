//! The binlog client's MariaDB GTID dump on a live MariaDB 11.4 with a
//! compressed binlog: the stream starts after a GTID position, carries
//! MariaDB GTID events and decodes compressed rows; the server refuses a
//! GTID of a domain it has that is not in its binlog. What the server does
//! not refuse (a domain it never had, sequence numbers out of order) is
//! recorded here: the source must check it.

mod test_common;

use std::time::Duration;

use gate_ownership::GateOwned;
use mysql_async::prelude::Queryable;
use mysql_binlog_connector_rust::binlog_client::{BinlogClient, StartPosition};
use mysql_binlog_connector_rust::binlog_stream::BinlogStream;
use mysql_binlog_connector_rust::column::column_value::ColumnValue;
use mysql_binlog_connector_rust::event::event_data::EventData;
use sources::mariadb::gtid_position::MariadbGtidPosition;
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};
use tokio::time::timeout;

async fn mariadb() -> (ContainerAsync<GenericImage>, u16) {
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
            "--log-bin-compress=ON",
            "--log-bin-compress-min-len=10",
        ])
        .gate_owned()
        .start()
        .await
        .expect("start mariadb");
    let port = c.get_host_port_ipv4(3306).await.unwrap();
    (c, port)
}

async fn sql(port: u16, statements: &[&str]) -> String {
    let opts = mysql_async::Opts::from_url(&format!(
        "mysql://root:pw@127.0.0.1:{port}/"
    ))
    .unwrap();
    let mut conn = mysql_async::Conn::new(opts).await.unwrap();
    for s in statements {
        conn.query_drop(*s).await.unwrap();
    }
    let pos: Option<String> =
        conn.query_first("SELECT @@gtid_binlog_pos").await.unwrap();
    conn.disconnect().await.unwrap();
    pos.unwrap_or_default()
}

async fn dump(port: u16, position: &str) -> Result<BinlogStream, String> {
    let mut client = BinlogClient::new(
        &format!("mysql://root:pw@127.0.0.1:{port}"),
        9001,
        StartPosition::MariadbGtid(position.to_string()),
    );
    // A refused position comes back as the dump's first packet, so the
    // first read fails, not the connect.
    client.connect().await.map_err(|e| e.to_string())
}

/// The GTIDs and the text values of the rows the stream sends, until it
/// has sent `gtids` whole transactions (to their commit).
async fn read(
    stream: &mut BinlogStream,
    gtids: usize,
) -> Result<(Vec<String>, Vec<String>), String> {
    let mut seen = Vec::new();
    let mut values = Vec::new();
    let mut commits = 0;
    while commits < gtids {
        let (_, data) = timeout(Duration::from_secs(30), stream.read())
            .await
            .map_err(|_| "no event in 30 s".to_string())?
            .map_err(|e| e.to_string())?;
        match data {
            EventData::MariadbGtid(g) => seen.push(g.gtid.to_string()),
            EventData::Xid(_) => commits += 1,
            EventData::WriteRows(w) => {
                for r in w.rows {
                    if let ColumnValue::String(b) = &r.column_values[1] {
                        values.push(String::from_utf8(b.clone()).unwrap());
                    }
                }
            }
            _ => {}
        }
    }
    Ok((seen, values))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn the_dump_starts_after_a_gtid_position() {
    let (_c, port) = mariadb().await;
    let after_first = sql(
        port,
        &[
            "CREATE DATABASE db",
            "CREATE TABLE db.t(id INT PRIMARY KEY, s VARCHAR(200))",
            "INSERT INTO db.t VALUES (1, REPEAT('before the position ', 4))",
        ],
    )
    .await;
    assert_eq!(after_first, "0-7-3");
    let end = sql(
        port,
        &[
            "SET SESSION gtid_domain_id=5",
            "INSERT INTO db.t VALUES (2, REPEAT('second domain ', 6))",
            "SET SESSION gtid_domain_id=0",
            "INSERT INTO db.t VALUES (3, REPEAT('after the position ', 4))",
        ],
    )
    .await;
    assert_eq!(
        MariadbGtidPosition::parse(&end).unwrap().to_string(),
        "0-7-4,5-7-1"
    );

    let mut stream = dump(port, &after_first).await.expect("the dump opens");
    let (gtids, values) = read(&mut stream, 2).await.expect("the stream");
    // Domain 5 is not in the position: it is sent from its start.
    assert_eq!(gtids, ["5-7-1", "0-7-4"]);
    assert_eq!(
        values,
        ["second domain ".repeat(6), "after the position ".repeat(4)],
        "compressed rows, nothing from before the position"
    );

    let mut position = MariadbGtidPosition::parse(&after_first).unwrap();
    for g in &gtids {
        let one = MariadbGtidPosition::parse(g).unwrap();
        position.apply(one.gtids().next().unwrap()).unwrap();
    }
    assert_eq!(position.to_string(), "0-7-4,5-7-1", "the server's position");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn a_position_not_in_the_binlog_is_refused() {
    let (_c, port) = mariadb().await;
    sql(
        port,
        &[
            "CREATE DATABASE db",
            "CREATE DATABASE db2",
            "CREATE DATABASE db3",
        ],
    )
    .await;
    // Another server's history, and a position the server has not reached.
    for position in ["0-99-2", "0-7-999"] {
        let refused = match dump(port, position).await {
            Err(e) => e,
            Ok(mut stream) => match read(&mut stream, 1).await {
                Err(e) => e,
                Ok(r) => panic!("{position} was streamed: {r:?}"),
            },
        };
        assert!(refused.contains("GTID"), "{position}: {refused}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn the_server_accepts_a_domain_it_never_had() {
    let (_c, port) = mariadb().await;
    sql(
        port,
        &[
            "CREATE DATABASE db",
            "CREATE TABLE db.t(id INT PRIMARY KEY, s VARCHAR(200))",
            "INSERT INTO db.t VALUES (1, 'one')",
        ],
    )
    .await;
    let mut stream = dump(port, "9-7-5").await.expect("the dump opens");
    let (gtids, _) = read(&mut stream, 1).await.expect("not refused");
    assert_eq!(gtids, ["0-7-1", "0-7-2", "0-7-3"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn an_out_of_order_history_is_sent_and_the_position_refuses_it() {
    let (_c, port) = mariadb().await;
    // The server is not in strict mode, so a session can write a sequence
    // number lower than the domain's last one into the binlog.
    let pos = sql(
        port,
        &[
            "CREATE DATABASE db",
            "CREATE TABLE db.t(id INT PRIMARY KEY, s VARCHAR(200))",
            "INSERT INTO db.t VALUES (1, 'one')",
            "INSERT INTO db.t VALUES (2, 'two')",
            "SET SESSION server_id=8",
            "SET SESSION gtid_seq_no=2",
            "INSERT INTO db.t VALUES (3, 'out of order')",
        ],
    )
    .await;
    assert_eq!(pos, "0-8-2", "the binlog holds 0-7-4 then 0-8-2");
    let mut stream = dump(port, "0-7-3").await.expect("the dump opens");
    let (gtids, _) = read(&mut stream, 2).await.expect("the server sends it");
    assert_eq!(gtids, ["0-7-4", "0-8-2"]);

    let mut position = MariadbGtidPosition::parse("0-7-3").unwrap();
    let gtid = |t: &str| MariadbGtidPosition::parse(t).unwrap().get(0).unwrap();
    position.apply(gtid(&gtids[0])).unwrap();
    let refused = position.apply(gtid(&gtids[1])).unwrap_err();
    assert!(refused.contains("does not follow 0-7-4"), "{refused}");
}

/// The server runs the release line the suite is configured for
/// (`DF_IMAGE_TAG`): a gate variant `<file>@<tag>` really tests that line.
/// The version is printed for the gate log (the gate runs this suite with
/// `--nocapture`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires docker"]
async fn the_server_runs_the_configured_release_line() {
    let (_c, port) = mariadb().await;
    let opts = mysql_async::Opts::from_url(&format!(
        "mysql://root:pw@127.0.0.1:{port}/"
    ))
    .unwrap();
    let mut conn = mysql_async::Conn::new(opts).await.unwrap();
    let version: String =
        conn.query_first("SELECT VERSION()").await.unwrap().unwrap();
    conn.disconnect().await.unwrap();
    println!("MariaDB server version: {version}");
    let tag = test_common::mariadb_tag();
    assert!(
        version.starts_with(&format!("{tag}.")),
        "tag {tag}, server {version}"
    );
}
