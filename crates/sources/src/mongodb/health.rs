//! Preflight of a MongoDB source: the server (7.0+, a replica set), the
//! privileges, the images of each selected collection and the oplog window.

use deltaforge_config::{BeforeImages, MongodbSrcCfg};
use mongodb::Client;
use mongodb::bson::{Document, doc};

use super::selection::Selection;
use super::source::check_server;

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
    if let Err(e) = check_server(&client).await {
        r.hard_errors.push(format!("mongodb: {e}"));
        return r;
    }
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
    match oplog_window_secs(&client).await {
        Some(w) if w < MIN_WINDOW_SECS => r.warnings.push(format!(
            "mongodb: the oplog holds {w} s of changes; a source stopped longer than that \
             cannot resume (size the oplog above the longest expected stop)"
        )),
        Some(_) => {}
        None => r.warnings.push(
            "mongodb: cannot read the oplog window (local.oplog.rs); check it with \
             rs.printReplicationInfo()"
                .into(),
        ),
    }
    r
}
