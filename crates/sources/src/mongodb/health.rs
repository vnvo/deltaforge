//! Preflight of a MongoDB source: the server (7.0+, a replica set or a
//! sharded cluster), the
//! privileges, the images of each selected collection and the oplog window.

use deltaforge_config::{BeforeImages, MongodbSrcCfg};
use mongodb::Client;
use mongodb::bson::{Document, doc};

use super::selection::Selection;
use super::source::{Topology, check_server};

/// The oplog window below which the preflight warns.
const MIN_WINDOW_SECS: i64 = 3600;

/// What the preflight found.
#[derive(Debug, Default)]
pub struct Report {
    pub hard_errors: Vec<String>,
    pub warnings: Vec<String>,
}

/// The oplog window: the time between its first and last entries.
pub async fn oplog_window_secs(client: &Client) -> Option<i64> {
    let oplog = client.database("local").collection::<Document>("oplog.rs");
    let ts = |d: Option<Document>| {
        d.and_then(|d| d.get_timestamp("ts").ok())
            .map(|t| i64::from(t.time))
    };
    let first = ts(oplog
        .find_one(doc! {})
        .sort(doc! {"$natural": 1})
        .await
        .ok()?)?;
    let last = ts(oplog
        .find_one(doc! {})
        .sort(doc! {"$natural": -1})
        .await
        .ok()?)?;
    Some(last - first)
}

/// The preflight warning about the oplog window (`window`: the window read
/// from a replica set). The oplog of a sharded cluster is not visible
/// through `mongos`.
pub(crate) fn window_warning(
    topology: Topology,
    window: Option<i64>,
) -> Option<String> {
    match (topology, window) {
        (Topology::Sharded, _) => Some(
            "mongodb: the oplog window of a sharded cluster is not visible through \
             mongos; check it on each shard (rs.printReplicationInfo()) and size each \
             oplog above the longest expected stop"
                .into(),
        ),
        (Topology::ReplicaSet, Some(w)) if w < MIN_WINDOW_SECS => Some(format!(
            "mongodb: the oplog holds {w} s of changes; a source stopped longer than that \
             cannot resume (size the oplog above the longest expected stop)"
        )),
        (Topology::ReplicaSet, Some(_)) => None,
        (Topology::ReplicaSet, None) => Some(
            "mongodb: cannot read the oplog window (local.oplog.rs); check it with \
             rs.printReplicationInfo()"
                .into(),
        ),
    }
}

/// The collection specifications of `db`.
async fn list(
    client: &Client,
    db: &str,
) -> mongodb::error::Result<Vec<mongodb::results::CollectionSpecification>> {
    let mut cursor = client.database(db).list_collections().await?;
    let mut out = Vec::new();
    while cursor.advance().await? {
        out.push(cursor.deserialize_current()?);
    }
    Ok(out)
}

/// The checks of `cfg` against the server at `uri`.
pub async fn run_preflight(uri: &str, cfg: &MongodbSrcCfg) -> Report {
    let mut r = Report::default();
    let client = match Client::with_uri_str(uri).await {
        Ok(c) => c,
        Err(e) => {
            r.hard_errors.push(format!("mongodb: connect: {e}"));
            return r;
        }
    };
    let server = match check_server(&client).await {
        Ok(s) => s,
        Err(e) => {
            r.hard_errors.push(format!("mongodb: {e}"));
            return r;
        }
    };
    let sel = match Selection::new(&cfg.collections) {
        Ok(s) => s,
        Err(e) => {
            r.hard_errors.push(format!("mongodb: {e}"));
            return r;
        }
    };
    let mut dbs: Vec<String> = cfg
        .collections
        .iter()
        .filter_map(|p| p.split_once('.').map(|(d, _)| d.to_string()))
        .collect();
    dbs.sort();
    dbs.dedup();
    for db in dbs {
        let specs = match list(&client, &db).await {
            Ok(v) => v,
            Err(e) => {
                r.hard_errors.push(format!(
                    "mongodb: listCollections on {db} (the source needs find, changeStream \
                     and listCollections): {e}"
                ));
                continue;
            }
        };
        for s in specs {
            if !sel.matches(&db, &s.name) {
                continue;
            }
            let on = s
                .options
                .change_stream_pre_and_post_images
                .as_ref()
                .is_some_and(|o| o.enabled);
            if !on {
                r.hard_errors.push(format!(
                    "mongodb: collection {db}.{} has changeStreamPreAndPostImages off; the \
                     source needs post-images of updates{} (collMod with \
                     changeStreamPreAndPostImages: {{enabled: true}})",
                    s.name,
                    if cfg.before_images == BeforeImages::Required {
                        " and pre-images"
                    } else {
                        ""
                    }
                ));
            }
        }
        // The change stream privilege.
        let opened = client
            .database(&db)
            .watch()
            .max_await_time(std::time::Duration::from_millis(1))
            .await;
        if let Err(e) = opened {
            r.hard_errors.push(format!(
                "mongodb: cannot open a change stream on {db} (the changeStream privilege): {e}"
            ));
        }
    }
    let window = match server.topology {
        Topology::ReplicaSet => oplog_window_secs(&client).await,
        Topology::Sharded => None,
    };
    r.warnings.extend(window_warning(server.topology, window));
    r
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_window_warning_follows_the_topology() {
        let w = window_warning(Topology::Sharded, None).unwrap();
        assert!(w.contains("each shard"), "{w}");
        assert!(window_warning(Topology::ReplicaSet, Some(7200)).is_none());
        assert!(
            window_warning(Topology::ReplicaSet, Some(60))
                .unwrap()
                .contains("60 s")
        );
        assert!(
            window_warning(Topology::ReplicaSet, None)
                .unwrap()
                .contains("rs.printReplicationInfo")
        );
    }
}
