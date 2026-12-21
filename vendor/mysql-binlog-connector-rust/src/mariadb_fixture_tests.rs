//! DeltaForge patch: MariaDB events, parsed from binlog files written by
//! MariaDB 11.4 (`tests/fixtures`, see DELTAFORGE-PATCH.md).

use std::io::Cursor;

use crate::binlog_error::BinlogError;
use crate::binlog_parser::BinlogParser;
use crate::column::column_value::ColumnValue;
use crate::event::event_data::EventData;
use crate::event::event_header::EventHeader;
use crate::event::mariadb_event::{MariadbGtid, MariadbGtidEvent};

const EVENTS: &[u8] = include_bytes!("../tests/fixtures/mariadb-11.4.binlog");
const GTID_LIST: &[u8] = include_bytes!("../tests/fixtures/mariadb-11.4-gtid-list.binlog");

fn parse_all(bytes: &[u8]) -> Vec<(EventHeader, EventData)> {
    let bytes = bytes.to_vec();
    let mut cursor = Cursor::new(&bytes);
    let mut parser = BinlogParser::new(0);
    parser.check_magic(&mut cursor).unwrap();
    let mut out = Vec::new();
    while (cursor.position() as usize) < bytes.len() {
        out.push(parser.next(&mut cursor).unwrap());
    }
    out
}

fn gtid(domain_id: u32, server_id: u32, sequence: u64) -> MariadbGtid {
    MariadbGtid {
        domain_id,
        server_id,
        sequence,
    }
}

fn gtids(events: &[(EventHeader, EventData)]) -> Vec<(MariadbGtid, bool)> {
    events
        .iter()
        .filter_map(|(_, d)| match d {
            EventData::MariadbGtid(g) => Some((g.gtid, g.standalone())),
            _ => None,
        })
        .collect()
}

fn text(v: &ColumnValue) -> String {
    match v {
        ColumnValue::String(b) | ColumnValue::Blob(b) => String::from_utf8(b.clone()).unwrap(),
        other => panic!("not text: {other:?}"),
    }
}

#[test]
fn every_event_of_a_mariadb_binlog_is_parsed() {
    let events = parse_all(EVENTS);
    let kinds: Vec<u8> = events.iter().map(|(h, _)| h.event_type).collect();
    assert_eq!(
        kinds,
        [
            15, 163, 161, 161, // format, GTID list, two checkpoints
            162, 2, 162, 2, // CREATE DATABASE, CREATE TABLE
            162, 160, 19, 23, 16, // insert
            162, 160, 19, 24, 16, // update
            162, 160, 19, 25, 16, // delete
            162, 165, // compressed CREATE TABLE
            162, 160, 19, 166, 16, // compressed insert
            162, 160, 19, 167, 16, // compressed update
            162, 160, 19, 168, 16, // compressed delete
            4,
        ]
    );
    assert!(
        events
            .iter()
            .all(|(_, d)| !matches!(d, EventData::NotSupported)),
        "no MariaDB event is left unparsed"
    );
}

#[test]
fn a_mariadb_gtid_event_gives_the_domain_server_and_sequence() {
    let events = parse_all(EVENTS);
    // DDL is standalone (no BEGIN); a row transaction is not.
    assert_eq!(
        gtids(&events),
        [
            (gtid(0, 7, 1), true),
            (gtid(0, 7, 2), true),
            (gtid(0, 7, 3), false),
            (gtid(0, 7, 4), false),
            (gtid(0, 7, 5), false),
            (gtid(5, 7, 1), true),
            (gtid(5, 7, 2), false),
            (gtid(5, 7, 3), false),
            (gtid(5, 7, 4), false),
        ]
    );
    assert_eq!(gtid(5, 7, 4).to_string(), "5-7-4");
}

#[test]
fn a_gtid_list_event_gives_one_gtid_per_domain() {
    let events = parse_all(GTID_LIST);
    let list = events
        .iter()
        .find_map(|(_, d)| match d {
            EventData::MariadbGtidList(l) => Some(l.gtids.clone()),
            _ => None,
        })
        .expect("a GTID list event");
    // In the order the server wrote them.
    assert_eq!(list, [gtid(5, 7, 4), gtid(0, 7, 5)]);
    // The first file's list is empty.
    let first = parse_all(EVENTS);
    assert!(matches!(&first[1].1, EventData::MariadbGtidList(l) if l.gtids.is_empty()));
}

#[test]
fn checkpoint_and_annotate_events_carry_their_text() {
    let events = parse_all(EVENTS);
    let checkpoints: Vec<String> = events
        .iter()
        .filter_map(|(_, d)| match d {
            EventData::BinlogCheckpoint(c) => Some(c.file.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(checkpoints, ["mysql-bin.000002", "mysql-bin.000003"]);
    let first_annotate = events.iter().find_map(|(_, d)| match d {
        EventData::AnnotateRows(a) => Some(a.query.clone()),
        _ => None,
    });
    assert_eq!(
        first_annotate.as_deref(),
        Some("INSERT INTO db.t VALUES (1,'plain one'),(2,'plain two')")
    );
}

#[test]
fn a_compressed_query_is_uncompressed() {
    let events = parse_all(EVENTS);
    let (_, data) = events.iter().find(|(h, _)| h.event_type == 165).unwrap();
    let EventData::Query(q) = data else {
        panic!("{data:?}")
    };
    assert_eq!(q.schema, "");
    assert_eq!(
        q.query,
        "CREATE TABLE db.c(id INT PRIMARY KEY, s VARCHAR(200)) \
         COMMENT='a compressed query event of some length'"
    );
}

#[test]
fn compressed_rows_decode_as_plain_rows_do() {
    let events = parse_all(EVENTS);
    let of = |t: u8| &events.iter().find(|(h, _)| h.event_type == t).unwrap().1;

    let EventData::WriteRows(w) = of(166) else {
        panic!()
    };
    assert_eq!(w.rows.len(), 2);
    assert_eq!(w.rows[0].column_values[0], ColumnValue::Long(10));
    assert_eq!(
        text(&w.rows[0].column_values[1]),
        "compressed row ".repeat(10)
    );
    assert_eq!(
        text(&w.rows[1].column_values[1]),
        "second compressed row ".repeat(5)
    );

    let EventData::UpdateRows(u) = of(167) else {
        panic!()
    };
    assert_eq!(u.rows.len(), 1);
    assert_eq!(
        text(&u.rows[0].0.column_values[1]),
        "compressed row ".repeat(10)
    );
    assert_eq!(
        text(&u.rows[0].1.column_values[1]),
        "updated compressed ".repeat(8)
    );

    let EventData::DeleteRows(d) = of(168) else {
        panic!()
    };
    assert_eq!(d.rows[0].column_values[0], ColumnValue::Long(11));

    // The plain update of the first domain, for comparison.
    let EventData::UpdateRows(p) = of(24) else {
        panic!()
    };
    assert_eq!(text(&p.rows[0].1.column_values[1]), "plain updated");
}

#[test]
fn a_skip_rows_parser_skips_compressed_rows_too() {
    let bytes = EVENTS.to_vec();
    let mut cursor = Cursor::new(&bytes);
    let mut parser = BinlogParser::new(0);
    parser.skip_rows = true;
    parser.check_magic(&mut cursor).unwrap();
    while (cursor.position() as usize) < bytes.len() {
        let (h, d) = parser.next(&mut cursor).unwrap();
        if (166..=168).contains(&h.event_type) || h.event_type == 19 {
            assert!(matches!(d, EventData::Skipped), "{d:?}");
        }
    }
}

#[test]
fn a_gtid_event_with_a_commit_id_is_parsed() {
    // seq 9, domain 3, flags FL_GROUP_COMMIT_ID | FL_TRANSACTIONAL, commit id 77.
    let mut body = Vec::new();
    body.extend_from_slice(&9u64.to_le_bytes());
    body.extend_from_slice(&3u32.to_le_bytes());
    body.push(0x02 | 0x04);
    body.extend_from_slice(&77u64.to_le_bytes());
    let e = MariadbGtidEvent::parse(&mut Cursor::new(&body), 12).unwrap();
    assert_eq!(e.gtid, gtid(3, 12, 9));
    assert_eq!(e.commit_id, Some(77));
    assert!(!e.standalone());
}

#[test]
fn an_unknown_compression_header_is_refused() {
    use crate::event::mariadb_event::uncompress;
    // Algorithm bits set (not zlib).
    assert!(matches!(
        uncompress(&[0x80 | 0x10 | 1, 5, 0, 0]),
        Err(BinlogError::UnexpectedData(_))
    ));
    // Length of more than 4 bytes.
    assert!(matches!(
        uncompress(&[0x80 | 5, 0, 0, 0, 0, 1]),
        Err(BinlogError::UnexpectedData(_))
    ));
    // A declared length the data does not have.
    let mut z = vec![0x80 | 1, 50];
    z.extend_from_slice(&zlib(b"short"));
    assert!(matches!(
        uncompress(&z),
        Err(BinlogError::UnexpectedData(_))
    ));
}

fn zlib(data: &[u8]) -> Vec<u8> {
    use std::io::Write;
    let mut e = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
    e.write_all(data).unwrap();
    e.finish().unwrap()
}
