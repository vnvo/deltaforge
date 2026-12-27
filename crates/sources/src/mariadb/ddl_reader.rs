//! The read-ahead DDL reader: a second binlog dump (rows not parsed) that
//! fills a [`DdlIndex`] with every transaction and the tables its DDL may
//! change (docs/specs/mariadb-design.md, section 9).

use std::sync::{Arc, Mutex};
use std::time::Duration;

use mysql_binlog_connector_rust::event::event_data::EventData;
use mysql_binlog_connector_rust::event::mariadb_event::MariadbGtid;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use super::ddl_index::{DdlIndex, Verdict};
use super::gtid_position::MariadbGtidPosition;
use crate::mysql::mysql_ddl_attribution::{
    DdlEffect, classify_mariadb, parse_server_version,
};
use deltaforge_core::CheckpointOrder;

/// Event types with no effect on the framing or on a table's shape:
/// STOP (3), INTVAR (5), RAND (13), USER_VAR (14).
const HARMLESS_UNPARSED: [u8; 4] = [3, 5, 13, 14];

/// One transaction (event group) read whole.
pub(crate) type Group = (MariadbGtid, Vec<DdlEffect>);

#[derive(Debug)]
struct Open {
    gtid: MariadbGtid,
    standalone: bool,
    effects: Vec<DdlEffect>,
}

/// Cuts a MariaDB binlog stream into transactions: a GTID event starts
/// one; it ends with its one statement (standalone), with XID, XA PREPARE,
/// or a COMMIT / ROLLBACK statement. Anything it cannot frame is an error.
#[derive(Debug, Default)]
pub(crate) struct Framer {
    server_version: Option<u32>,
    open: Option<Open>,
}

impl Framer {
    fn close(&mut self) -> Result<Option<Group>, String> {
        match self.open.take() {
            Some(o) => Ok(Some((o.gtid, o.effects))),
            None => Err("a transaction end without a GTID".into()),
        }
    }

    /// The next event; the transaction it ends, if any.
    pub(crate) fn event(
        &mut self,
        event_type: u8,
        data: &EventData,
    ) -> Result<Option<Group>, String> {
        match data {
            EventData::FormatDescription(fde) => {
                self.server_version = parse_server_version(&fde.server_version);
                Ok(None)
            }
            EventData::MariadbGtid(g) => {
                if let Some(open) = &self.open {
                    return Err(format!(
                        "GTID {} inside the open transaction {}",
                        g.gtid, open.gtid
                    ));
                }
                self.open = Some(Open {
                    gtid: g.gtid,
                    standalone: g.standalone(),
                    effects: Vec::new(),
                });
                Ok(None)
            }
            EventData::Query(q) => {
                let Some(open) = self.open.as_mut() else {
                    return Err(format!(
                        "a statement outside a transaction: {:.80}",
                        q.query
                    ));
                };
                let upper = q.query.trim().to_ascii_uppercase();
                let ends =
                    open.standalone || upper == "COMMIT" || upper == "ROLLBACK";
                open.effects.push(classify_mariadb(
                    &q.query,
                    Some(&q.schema),
                    self.server_version,
                ));
                if ends { self.close() } else { Ok(None) }
            }
            EventData::Xid(_) | EventData::XaPrepare(_) => self.close(),
            EventData::Skipped
            | EventData::AnnotateRows(_)
            | EventData::Rotate(_)
            | EventData::HeartBeat
            | EventData::MariadbGtidList(_)
            | EventData::BinlogCheckpoint(_)
            | EventData::RowsQuery(_) => Ok(None),
            EventData::NotSupported
                if HARMLESS_UNPARSED.contains(&event_type) =>
            {
                Ok(None)
            }
            other => Err(format!(
                "binlog event type {event_type} is not expected here ({})",
                match other {
                    EventData::NotSupported => "not parsed",
                    _ => "not a MariaDB DDL reader event",
                }
            )),
        }
    }
}

pub use super::server::{GaleraProfile, ServerProfile};

/// Where the reader connects (the binlog dump of a MariaDB server).
#[derive(Debug, Clone)]
pub struct ReaderTarget {
    /// The source's DSN (`mysql://user:password@host:port/?ssl-mode=...`):
    /// the dump uses its TLS settings.
    pub url: crate::credentials::SharedDsn,
    /// The replica server id of the dump (unique on the server).
    pub server_id: u64,
    /// The server profile of the stream's start: every dump's server must
    /// match it ([`super::server::same_cluster`]).
    pub profile: ServerProfile,
}

/// Dump connections that fail in a row before the reader stops.
const MAX_FAILURES: u32 = 5;

struct Shared {
    index: Mutex<DdlIndex>,
    stopped: Mutex<Option<String>>,
    /// Asked to reopen its dump with the DSN now (a credential rotation).
    renew: tokio::sync::Notify,
}

/// A running DDL reader and its index. Dropping it stops the reader.
pub struct DdlReader {
    shared: Arc<Shared>,
    progress: watch::Receiver<u64>,
    cancel: CancellationToken,
}

impl Drop for DdlReader {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

fn within(a: &MariadbGtidPosition, b: &MariadbGtidPosition) -> bool {
    matches!(
        a.compare(b),
        CheckpointOrder::Before | CheckpointOrder::Equal
    )
}

impl DdlReader {
    /// Start reading the binlog after `start`.
    pub fn spawn(
        target: ReaderTarget,
        start: MariadbGtidPosition,
        lower_case_table_names: u8,
    ) -> Self {
        let shared = Arc::new(Shared {
            index: Mutex::new(DdlIndex::new(start, lower_case_table_names)),
            stopped: Mutex::new(None),
            renew: tokio::sync::Notify::new(),
        });
        let (tx, progress) = watch::channel(0);
        let cancel = CancellationToken::new();
        let task_shared = Arc::clone(&shared);
        let task_cancel = cancel.clone();
        tokio::spawn(async move {
            let result =
                read_loop(&target, &task_shared, &tx, &task_cancel).await;
            *task_shared.stopped.lock().unwrap() = Some(match result {
                Ok(()) => "the DDL reader was stopped".into(),
                Err(e) => format!("the DDL reader stopped: {e}"),
            });
            tx.send_modify(|n| *n += 1);
        });
        Self {
            shared,
            progress,
            cancel,
        }
    }

    /// Reopen the dump with the DSN now: it resumes after the last whole
    /// transaction read, so nothing is lost or read twice. A credential
    /// rotation asks for it once the new credentials are applied, so no
    /// connection of the old ones stays in use.
    pub fn renew(&self) {
        self.shared.renew.notify_one();
    }

    /// The position read up to.
    pub fn frontier(&self) -> MariadbGtidPosition {
        self.shared.index.lock().unwrap().frontier().clone()
    }

    /// Why the reader stopped, once it has.
    pub fn stopped(&self) -> Option<String> {
        self.shared.stopped.lock().unwrap().clone()
    }

    /// Wait (at most `timeout`) until the index has read `a`.
    pub async fn wait_covering(
        &self,
        a: &MariadbGtidPosition,
        timeout: Duration,
    ) -> Result<(), String> {
        let deadline = tokio::time::Instant::now() + timeout;
        let mut progress = self.progress.clone();
        loop {
            if within(a, &self.frontier()) {
                return Ok(());
            }
            if let Some(why) = self.stopped() {
                return Err(why);
            }
            match tokio::time::timeout_at(deadline, progress.changed()).await {
                Ok(Ok(())) => {}
                Ok(Err(_)) => {
                    return Err(self
                        .stopped()
                        .unwrap_or_else(|| "the DDL reader ended".into()));
                }
                Err(_) => {
                    return Err(format!(
                        "the DDL reader did not reach {a} in {timeout:?} (at {})",
                        self.frontier()
                    ));
                }
            }
        }
    }

    /// See [`DdlIndex::verdict`].
    pub fn verdict(
        &self,
        db: &str,
        table: &str,
        q: &MariadbGtidPosition,
        a: &MariadbGtidPosition,
    ) -> Verdict {
        self.shared.index.lock().unwrap().verdict(db, table, q, a)
    }

    /// See [`DdlIndex::first_in`].
    pub(crate) fn first_in(
        &self,
        q: &MariadbGtidPosition,
        a: &MariadbGtidPosition,
        hits: impl Fn(&DdlEffect) -> Option<String>,
    ) -> Result<Option<(MariadbGtid, String)>, ()> {
        self.shared.index.lock().unwrap().first_in(q, a, hits)
    }

    /// See [`DdlIndex::trim`].
    pub fn trim(&self, committed: &MariadbGtidPosition) {
        self.shared.index.lock().unwrap().trim(committed)
    }
}

async fn read_loop(
    target: &ReaderTarget,
    shared: &Shared,
    progress: &watch::Sender<u64>,
    cancel: &CancellationToken,
) -> Result<(), String> {
    let mut failures = 0u32;
    let mut last_error = String::new();
    loop {
        if failures > 0 {
            if failures >= MAX_FAILURES {
                return Err(format!(
                    "{failures} dump connections failed: {last_error}"
                ));
            }
            let pause = Duration::from_millis(200 << failures.min(5));
            tokio::select! {
                _ = tokio::time::sleep(pause) => {}
                _ = cancel.cancelled() => return Ok(()),
            }
        }
        // A reconnect resumes after the last whole transaction read.
        let (start, lower_case) = {
            let index = shared.index.lock().unwrap();
            (index.frontier().clone(), index.lower_case_table_names())
        };
        // Every dump may reach another server (a failover behind the same
        // address): the server is checked before any event is read. A
        // refusal stops the reader; a connection failure is retried.
        let dsn = target.url.current();
        let opts = crate::mysql::connect_opts(dsn.expose())?;
        let checked = tokio::select! {
            r = super::server::connect_checked(opts, &start, lower_case, &target.profile) => r,
            _ = cancel.cancelled() => return Ok(()),
        };
        match checked {
            Ok(conn) => {
                let _ = conn.disconnect().await;
            }
            Err(deltaforge_core::SourceError::Connect { details }) => {
                failures += 1;
                last_error = details.to_string();
                continue;
            }
            Err(e) => return Err(e.to_string()),
        }
        let mut stream = tokio::select! {
            r = super::session::open_dump(
                dsn.expose(),
                target.server_id,
                &start,
                Duration::from_secs(10),
            ) => match r {
                Ok(s) => s,
                Err(e) => {
                    failures += 1;
                    last_error = e;
                    continue;
                }
            },
            _ = cancel.cancelled() => return Ok(()),
        };
        stream.parser.skip_rows = true;
        let mut framer = Framer::default();
        loop {
            let read = tokio::select! {
                r = stream.read() => r,
                _ = shared.renew.notified() => {
                    // Not a failure: the next dump opens at once.
                    let _ = stream.close().await;
                    break;
                }
                _ = cancel.cancelled() => return Ok(()),
            };
            match read {
                Ok((header, data)) => {
                    if let Some((gtid, effects)) =
                        framer.event(header.event_type, &data)?
                    {
                        shared.index.lock().unwrap().record(gtid, effects)?;
                        failures = 0;
                        progress.send_modify(|n| *n += 1);
                    }
                }
                Err(e) => {
                    failures += 1;
                    last_error = e.to_string();
                    break;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    use mysql_binlog_connector_rust::binlog_parser::BinlogParser;

    const FIXTURE: &[u8] = include_bytes!(
        "../../../../vendor/mysql-binlog-connector-rust/tests/fixtures/mariadb-11.4.binlog"
    );

    fn groups() -> Result<Vec<Group>, String> {
        let bytes = FIXTURE.to_vec();
        let mut cursor = Cursor::new(&bytes);
        let mut parser = BinlogParser::new(0);
        parser.skip_rows = true;
        parser.check_magic(&mut cursor).unwrap();
        let mut framer = Framer::default();
        let mut out = Vec::new();
        while (cursor.position() as usize) < bytes.len() {
            let (h, d) = parser.next(&mut cursor).unwrap();
            if let Some(g) = framer.event(h.event_type, &d)? {
                out.push(g);
            }
        }
        Ok(out)
    }

    #[test]
    fn a_mariadb_binlog_is_cut_into_its_transactions() {
        let groups = groups().unwrap();
        let gtids: Vec<String> =
            groups.iter().map(|(g, _)| g.to_string()).collect();
        assert_eq!(
            gtids,
            [
                "0-7-1", "0-7-2", "0-7-3", "0-7-4", "0-7-5", "5-7-1", "5-7-2",
                "5-7-3", "5-7-4"
            ]
        );
        let tables = |e: &[DdlEffect]| match e {
            [DdlEffect::Tables(ts)] => ts
                .iter()
                .map(|t| format!("{}.{}", t.db, t.table))
                .collect::<Vec<_>>(),
            _ => Vec::new(),
        };
        // CREATE TABLE db.t, and the compressed CREATE TABLE db.c.
        assert_eq!(tables(&groups[1].1), ["db.t"]);
        assert_eq!(tables(&groups[5].1), ["db.c"]);
        // Row transactions carry no statement.
        assert!(groups[2].1.is_empty());
    }

    #[test]
    fn what_cannot_be_framed_is_refused() {
        let mut f = Framer::default();
        assert!(
            f.event(
                16,
                &EventData::Xid(
                    mysql_binlog_connector_rust::event::xid_event::XidEvent {
                        xid: 1
                    }
                )
            )
            .is_err()
        );
        let gtid = |seq| {
            EventData::MariadbGtid(
                mysql_binlog_connector_rust::event::mariadb_event::MariadbGtidEvent {
                    gtid: MariadbGtid {
                        domain_id: 0,
                        server_id: 7,
                        sequence: seq,
                    },
                    flags: 0,
                    commit_id: None,
                },
            )
        };
        assert_eq!(f.event(162, &gtid(1)).unwrap(), None);
        assert!(
            f.event(162, &gtid(2)).is_err(),
            "a GTID inside a transaction"
        );
        let mut f = Framer::default();
        f.event(162, &gtid(1)).unwrap();
        assert!(
            f.event(164, &EventData::NotSupported).is_err(),
            "START_ENCRYPTION"
        );
        assert_eq!(
            f.event(5, &EventData::NotSupported).unwrap(),
            None,
            "INTVAR"
        );
    }
}
