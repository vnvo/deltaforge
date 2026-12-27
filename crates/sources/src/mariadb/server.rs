//! The checks a MariaDB server must pass before any event is read from it:
//! at startup, and again before every reconnect of the stream and of the DDL
//! reader, because a reconnect can reach another server (a failover behind
//! the same address).

use std::collections::HashSet;

use deltaforge_core::{SourceError, SourceResult};
use mysql_async::Conn;
use mysql_async::prelude::Queryable;

use super::gtid_position::MariadbGtidPosition;
use crate::mysql::mysql_ddl_attribution::parse_server_version;

/// The oldest MariaDB release line the source supports (10.11 LTS).
pub(crate) const MIN_VERSION: u32 = 10_11_00;

fn sql_error(e: mysql_async::Error) -> SourceError {
    SourceError::Connect {
        details: e.to_string().into(),
    }
}

fn incompatible(details: String) -> SourceError {
    SourceError::Incompatible {
        details: details.into(),
    }
}

/// What the checks found on a server, compared on every reconnect and
/// recorded with the source's server ([`super::drift`]).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ServerProfile {
    /// The server is a Galera node (`wsrep_on=ON`).
    pub galera: Option<GaleraProfile>,
}

/// A Galera node's settings that decide its GTIDs.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct GaleraProfile {
    /// `wsrep_cluster_state_uuid`: the cluster's history (a new bootstrap
    /// gives a new one).
    pub cluster_uuid: String,
    /// `wsrep_gtid_domain_id`: the domain of the cluster's write sets.
    pub gtid_domain_id: u32,
    /// `gtid_domain_id`: the domain of this node's node-local transactions.
    pub local_domain: u32,
    /// `wsrep_node_name`: the node.
    pub node: String,
    /// `wsrep_mode` has `DISALLOW_LOCAL_GTID`: no node-local GTIDs.
    pub disallow_local_gtid: bool,
}

/// The server settings a Galera profile is made from.
pub(crate) struct GaleraSettings<'a> {
    pub wsrep_on: bool,
    pub wsrep_gtid_mode: bool,
    pub wsrep_gtid_domain_id: u32,
    pub gtid_domain_id: u32,
    pub wsrep_mode: &'a str,
    pub cluster_uuid: &'a str,
    pub node: &'a str,
}

/// The Galera profile of a server from its settings. A Galera node must
/// have `wsrep_gtid_mode=ON`: without it, every node writes its own GTIDs
/// for the same write set, so a position of one node means nothing on
/// another. Node-local transactions (DDL in RSU mode, DML with
/// `wsrep_on=OFF`) must not take GTIDs of the cluster domain: such a GTID
/// exists on one node only, and the next write set takes the same sequence
/// number on the other nodes.
pub(crate) fn galera_profile(
    s: &GaleraSettings<'_>,
) -> SourceResult<Option<GaleraProfile>> {
    if !s.wsrep_on {
        return Ok(None);
    }
    if !s.wsrep_gtid_mode {
        return Err(incompatible(
            "the server is a Galera node with wsrep_gtid_mode=OFF: the nodes \
             write different GTIDs for the same write set, so a position \
             cannot continue on another node. Set wsrep_gtid_mode=ON and the \
             same wsrep_gtid_domain_id on every node, then restart them."
                .to_string(),
        ));
    }
    let disallow_local_gtid = s
        .wsrep_mode
        .split(',')
        .any(|f| f.trim().eq_ignore_ascii_case("DISALLOW_LOCAL_GTID"));
    if !disallow_local_gtid && s.gtid_domain_id == s.wsrep_gtid_domain_id {
        return Err(incompatible(format!(
            "the Galera node has gtid_domain_id={} equal to \
             wsrep_gtid_domain_id: a node-local transaction (DDL in RSU mode, \
             DML with wsrep_on=OFF) takes a GTID of the cluster domain that \
             only this node has, so positions of the nodes no longer match. \
             Set a different gtid_domain_id on each node (not \
             wsrep_gtid_domain_id), or set wsrep_mode=DISALLOW_LOCAL_GTID.",
            s.gtid_domain_id
        )));
    }
    Ok(Some(GaleraProfile {
        cluster_uuid: s.cluster_uuid.to_string(),
        gtid_domain_id: s.wsrep_gtid_domain_id,
        local_domain: s.gtid_domain_id,
        node: s.node.to_string(),
        disallow_local_gtid,
    }))
}

/// A server of the same kind and cluster as `started`: both Galera nodes of
/// the same cluster (history and domain), or both not Galera. Anything else
/// is another topology.
pub(crate) fn same_cluster(
    started: &ServerProfile,
    now: &ServerProfile,
) -> SourceResult<()> {
    let refuse = |details: String| {
        Err(SourceError::Lineage {
            details: details.into(),
        })
    };
    match (&started.galera, &now.galera) {
        (None, None) => Ok(()),
        (Some(a), Some(b))
            if a.cluster_uuid == b.cluster_uuid
                && a.gtid_domain_id == b.gtid_domain_id =>
        {
            Ok(())
        }
        (Some(a), Some(b)) => refuse(format!(
            "the server is a Galera node of cluster {} (domain {}), the \
             stream was on cluster {} (domain {}): another cluster",
            b.cluster_uuid, b.gtid_domain_id, a.cluster_uuid, a.gtid_domain_id
        )),
        (Some(_), None) => refuse(
            "the stream was on a Galera node and the server is not a Galera \
             node: another topology"
                .to_string(),
        ),
        (None, Some(_)) => refuse(
            "the server is a Galera node and the stream was on a server that \
             is not: another topology"
                .to_string(),
        ),
    }
}

/// A position with node-local GTIDs of node `started` continues on another
/// node `now` of the cluster only if `now` uses another local domain: with
/// the same one, the same GTID is another transaction there.
pub(crate) fn check_local_domain(
    started: &ServerProfile,
    now: &ServerProfile,
    position: &MariadbGtidPosition,
) -> SourceResult<()> {
    let (Some(a), Some(b)) = (&started.galera, &now.galera) else {
        return Ok(());
    };
    if a.node == b.node
        || a.local_domain != b.local_domain
        || !position.gtids().any(|g| g.domain_id == a.local_domain)
    {
        return Ok(());
    }
    Err(SourceError::Lineage {
        details: format!(
            "the resume position {position} has node-local GTIDs of node {} in \
             domain {}, and node {} uses the same gtid_domain_id for its own \
             node-local transactions: the same GTID is another transaction \
             there. Set a different gtid_domain_id on each node, or \
             wsrep_mode=DISALLOW_LOCAL_GTID, and point the source back to node {}.",
            a.node, a.local_domain, b.node, a.node
        )
        .into(),
    })
}

/// The server's Galera settings (a server without the wsrep variables is
/// not a Galera node).
pub(crate) async fn read_profile(
    conn: &mut Conn,
) -> SourceResult<ServerProfile> {
    let mut rows: Vec<(String, String)> = conn
        .query(
            "SHOW GLOBAL VARIABLES WHERE Variable_name IN \
             ('wsrep_on', 'wsrep_gtid_mode', 'wsrep_gtid_domain_id', \
             'wsrep_mode', 'gtid_domain_id', 'wsrep_node_name')",
        )
        .await
        .map_err(sql_error)?;
    let status: Vec<(String, String)> = conn
        .query("SHOW GLOBAL STATUS LIKE 'wsrep_cluster_state_uuid'")
        .await
        .map_err(sql_error)?;
    rows.extend(status);
    let get = |name: &str| {
        rows.iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
            .unwrap_or("")
    };
    let on = |name: &str| get(name).eq_ignore_ascii_case("ON");
    let domain = |name: &str| -> SourceResult<u32> {
        match get(name) {
            "" => Ok(0),
            v => v.parse().map_err(|_| {
                incompatible(format!("the server reports {name}={v:?}"))
            }),
        }
    };
    Ok(ServerProfile {
        galera: galera_profile(&GaleraSettings {
            wsrep_on: on("wsrep_on"),
            wsrep_gtid_mode: on("wsrep_gtid_mode"),
            wsrep_gtid_domain_id: domain("wsrep_gtid_domain_id")?,
            gtid_domain_id: domain("gtid_domain_id")?,
            wsrep_mode: get("wsrep_mode"),
            cluster_uuid: get("wsrep_cluster_state_uuid"),
            node: get("wsrep_node_name"),
        })?,
    })
}

/// MariaDB 10.11 or later, with a row-based full-image binlog that holds
/// every transaction the server applies: `log_slave_updates` must be ON on
/// every server, primary or replica. With it OFF, transactions applied
/// through any replication channel (configured now or later) change the
/// data and the schema without reaching the binlog, so changes and DDL would
/// be missed. The settings are read-only (a restart changes them, which
/// ends every session).
pub(crate) async fn check_server(
    conn: &mut Conn,
) -> SourceResult<ServerProfile> {
    let version: String = conn
        .query_first("SELECT VERSION()")
        .await
        .map_err(sql_error)?
        .unwrap_or_default();
    if !version.contains("MariaDB") {
        return Err(incompatible(format!(
            "the MariaDB source needs a MariaDB server, not {version}"
        )));
    }
    match parse_server_version(&version) {
        Some(v) if v >= MIN_VERSION => {}
        _ => {
            return Err(incompatible(format!(
                "MariaDB {version} is older than 10.11"
            )));
        }
    }
    let row: Option<(i64, String, String)> = conn
        .query_first("SELECT @@log_bin, @@binlog_format, @@binlog_row_image")
        .await
        .map_err(sql_error)?;
    match row {
        Some((1, format, image)) if format == "ROW" && image == "FULL" => {}
        other => {
            return Err(incompatible(format!(
                "the MariaDB source needs log_bin=ON, binlog_format=ROW and \
                 binlog_row_image=FULL; the server has {other:?}"
            )));
        }
    }
    let updates: Option<i64> = conn
        .query_first("SELECT @@GLOBAL.log_slave_updates")
        .await
        .map_err(sql_error)?;
    match updates {
        Some(1) => read_profile(conn).await,
        other => Err(incompatible(format!(
            "log_slave_updates is {other:?}, it must be ON (1): with it OFF, \
             transactions this server applies through replication are not in \
             its binlog, so changes and schema changes would be missed. \
             Enable log_slave_updates and restart the server."
        ))),
    }
}

/// Every domain of `position` must be in the server's GTID state: the
/// server accepts a domain it never had (and would send it from its start),
/// so another server's position would pass unseen. A GTID of a known domain
/// that is not in the binlog is refused by the server when the dump opens.
pub(crate) async fn check_position(
    conn: &mut Conn,
    position: &MariadbGtidPosition,
    profile: &ServerProfile,
) -> SourceResult<()> {
    let state: Option<String> = conn
        .query_first("SELECT @@gtid_binlog_state")
        .await
        .map_err(sql_error)?;
    let domains: HashSet<u32> = state
        .unwrap_or_default()
        .split(',')
        .filter_map(|g| g.trim().split('-').next()?.parse().ok())
        .collect();
    let missing: Vec<String> = position
        .gtids()
        .filter(|g| !domains.contains(&g.domain_id))
        .map(|g| g.to_string())
        .collect();
    if missing.is_empty() {
        Ok(())
    } else if let Some(g) = &profile.galera {
        Err(SourceError::Lineage {
            details: format!(
                "the resume position {position} has domains this Galera node \
                 has never had ({}): node-local transactions of another node \
                 (DDL in RSU mode or DML with wsrep_on=OFF, outside the cluster \
                 domain {}). They are not on this node, so the stream cannot \
                 continue here. Set wsrep_mode=DISALLOW_LOCAL_GTID on every node \
                 to refuse node-local transactions.",
                missing.join(", "),
                g.gtid_domain_id
            )
            .into(),
        })
    } else {
        Err(SourceError::Lineage {
            details: format!(
                "the resume position {position} has domains the server has never had \
                 ({}): another server's history",
                missing.join(", ")
            )
            .into(),
        })
    }
}

/// A connection to the server `opts` reaches now, checked to continue a
/// stream at `position`: the server checks, the same kind and cluster as
/// `started` (the server the stream was on), no node-local domain shared
/// with it, the same `lower_case_table_names` (table names are matched by
/// it), and the position's domains. A connection failure is a `Connect` error (the
/// caller retries); every other error is a refusal.
pub(crate) async fn connect_checked(
    opts: mysql_async::Opts,
    position: &MariadbGtidPosition,
    lower_case_table_names: u8,
    started: &ServerProfile,
) -> SourceResult<Conn> {
    let mut conn = Conn::new(opts).await.map_err(sql_error)?;
    let profile = check_server(&mut conn).await?;
    same_cluster(started, &profile)?;
    check_local_domain(started, &profile, position)?;
    let lc: Option<u8> = conn
        .query_first("SELECT @@lower_case_table_names")
        .await
        .map_err(sql_error)?;
    if lc.unwrap_or(0) != lower_case_table_names {
        return Err(incompatible(format!(
            "the server has lower_case_table_names={}, the stream started with \
             {lower_case_table_names}",
            lc.unwrap_or(0)
        )));
    }
    check_position(&mut conn, position, &profile).await?;
    Ok(conn)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn settings() -> GaleraSettings<'static> {
        GaleraSettings {
            wsrep_on: true,
            wsrep_gtid_mode: true,
            wsrep_gtid_domain_id: 100,
            gtid_domain_id: 11,
            wsrep_mode: "",
            cluster_uuid: "c0ffee00-0000-0000-0000-000000000001",
            node: "n1",
        }
    }

    fn node(name: &str, local: u32) -> ServerProfile {
        ServerProfile {
            galera: galera_profile(&GaleraSettings {
                node: Box::leak(name.to_string().into_boxed_str()),
                gtid_domain_id: local,
                ..settings()
            })
            .unwrap(),
        }
    }

    fn galera(domain: u32) -> ServerProfile {
        ServerProfile {
            galera: galera_profile(&GaleraSettings {
                wsrep_gtid_domain_id: domain,
                ..settings()
            })
            .unwrap(),
        }
    }

    fn pos(text: &str) -> MariadbGtidPosition {
        MariadbGtidPosition::parse(text).unwrap()
    }

    #[test]
    fn a_non_galera_server_has_no_galera_profile() {
        let s = GaleraSettings {
            wsrep_on: false,
            wsrep_gtid_mode: false,
            ..settings()
        };
        assert_eq!(galera_profile(&s).unwrap(), None);
    }

    #[test]
    fn a_galera_node_without_wsrep_gtid_mode_is_refused() {
        let s = GaleraSettings {
            wsrep_gtid_mode: false,
            ..settings()
        };
        match galera_profile(&s) {
            Err(SourceError::Incompatible { details }) => {
                assert!(details.contains("wsrep_gtid_mode=ON"), "{details}")
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn disallow_local_gtid_is_read_from_a_flag_list() {
        for (mode, want) in [
            ("strict_replication,DISALLOW_LOCAL_GTID", true),
            ("disallow_local_gtid", true),
            ("", false),
            ("STRICT_REPLICATION", false),
        ] {
            let s = GaleraSettings {
                wsrep_mode: mode,
                ..settings()
            };
            let p = galera_profile(&s).unwrap().unwrap();
            assert_eq!(p.disallow_local_gtid, want, "{mode}");
            assert_eq!(p.gtid_domain_id, 100);
        }
    }

    /// Both domains at their default (0): a node-local transaction takes a
    /// GTID of the cluster domain that only this node has.
    #[test]
    fn a_local_domain_equal_to_the_cluster_domain_is_refused() {
        let s = GaleraSettings {
            gtid_domain_id: 100,
            ..settings()
        };
        match galera_profile(&s) {
            Err(SourceError::Incompatible { details }) => {
                assert!(details.contains("gtid_domain_id"), "{details}");
                assert!(details.contains("DISALLOW_LOCAL_GTID"), "{details}");
            }
            other => panic!("{other:?}"),
        }
        // No node-local GTIDs at all: nothing to collide.
        let s = GaleraSettings {
            gtid_domain_id: 100,
            wsrep_mode: "DISALLOW_LOCAL_GTID",
            ..settings()
        };
        assert!(galera_profile(&s).unwrap().is_some());
    }

    #[test]
    fn another_cluster_domain_is_another_topology() {
        assert!(matches!(
            same_cluster(&galera(100), &galera(200)),
            Err(SourceError::Lineage { .. })
        ));
    }

    /// The same domain, another cluster (bootstrapped on its own).
    #[test]
    fn another_cluster_uuid_is_another_cluster() {
        let other = ServerProfile {
            galera: galera_profile(&GaleraSettings {
                cluster_uuid: "c0ffee00-0000-0000-0000-000000000002",
                ..settings()
            })
            .unwrap(),
        };
        match same_cluster(&galera(100), &other) {
            Err(SourceError::Lineage { details }) => {
                assert!(details.contains("cluster"), "{details}")
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn galera_and_non_galera_do_not_mix() {
        let plain = ServerProfile { galera: None };
        for (a, b) in [(&plain, &galera(100)), (&galera(100), &plain)] {
            assert!(matches!(
                same_cluster(a, b),
                Err(SourceError::Lineage { .. })
            ));
        }
    }

    #[test]
    fn the_same_cluster_passes() {
        let mut other_node = node("n2", 12);
        other_node.galera.as_mut().unwrap().disallow_local_gtid = true;
        same_cluster(&node("n1", 11), &other_node).unwrap();
        same_cluster(
            &ServerProfile { galera: None },
            &ServerProfile { galera: None },
        )
        .unwrap();
    }

    /// Node 1's node-local GTID 11-1-1 is in the position; node 2 uses the
    /// same local domain for its own node-local transactions, so 11-1-1
    /// there is another transaction.
    #[test]
    fn a_shared_local_domain_on_another_node_is_refused() {
        let p = pos("11-1-1,100-1-9");
        match check_local_domain(&node("n1", 11), &node("n2", 11), &p) {
            Err(SourceError::Lineage { details }) => {
                assert!(details.contains("11"), "{details}");
                assert!(details.contains("gtid_domain_id"), "{details}");
            }
            other => panic!("{other:?}"),
        }
        // The same node again, another local domain, or no local GTID in
        // the position: nothing collides.
        check_local_domain(&node("n1", 11), &node("n1", 11), &p).unwrap();
        check_local_domain(&node("n1", 11), &node("n2", 12), &p).unwrap();
        check_local_domain(&node("n1", 11), &node("n2", 11), &pos("100-1-9"))
            .unwrap();
        let plain = ServerProfile { galera: None };
        check_local_domain(&plain, &plain, &p).unwrap();
    }
}
