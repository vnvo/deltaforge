//! PostgreSQL fixtures: the MySQL fixture's shape on one PostgreSQL
//! database (`topology.postgres_database`), a schema per customer database.
//!
//! Resumable like the MySQL build: `harness_meta.fixture` in that database
//! records the spec and whether the build completed. On top of the tables a
//! server's fixture holds its publication (`FOR TABLE` every fixture table,
//! built in chunks) and its registration (the product's immutable-publication
//! contract, `postgres_publication::register`). A registered publication
//! cannot change, so a PostgreSQL fixture never grows: a different fixture
//! needs another server or a dropped one.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Instant;

use anyhow::{Context, Result, bail};
use tokio_postgres::{Client, NoTls};

use crate::config::{RunConfig, Server};
use crate::deltaforge::publication_name;
use crate::fixture::{FixtureReport, FixtureSpec};
use crate::topology::{Naming, Template};

/// Tables per publication statement.
const PUBLICATION_CHUNK: usize = 1_000;

/// The fixture id on PostgreSQL: the MySQL id plus `:pg`.
pub fn pg_id(spec: &FixtureSpec) -> String {
    format!("{}:pg", spec.id())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Decision {
    Reuse,
    Build,
}

fn decide(
    held: Option<(String, bool)>,
    want: &FixtureSpec,
) -> Result<Decision> {
    match held {
        None => Ok(Decision::Build),
        Some((id, complete)) if id == pg_id(want) => Ok(if complete {
            Decision::Reuse
        } else {
            Decision::Build
        }),
        Some((id, _)) => bail!(
            "holds fixture {id}, not {}: a registered publication cannot change, \
             so use another server or drop the database",
            pg_id(want)
        ),
    }
}

/// The statements that make `publication` hold `missing` as well: a
/// `CREATE PUBLICATION ... FOR TABLE` with the first chunk when it does not
/// exist, then `ALTER PUBLICATION ... ADD TABLE` per chunk.
fn publication_statements(
    publication: &str,
    exists: bool,
    missing: &[String],
    chunk: usize,
) -> Vec<String> {
    missing
        .chunks(chunk.max(1))
        .enumerate()
        .map(|(i, c)| {
            if i == 0 && !exists {
                format!(
                    "CREATE PUBLICATION \"{publication}\" FOR TABLE {}",
                    c.join(", ")
                )
            } else {
                format!(
                    "ALTER PUBLICATION \"{publication}\" ADD TABLE {}",
                    c.join(", ")
                )
            }
        })
        .collect()
}

fn dsn(cfg: &RunConfig, server: &Server, database: &str) -> String {
    format!(
        "host={} port={} user={} password={} dbname={database} sslmode=disable",
        server.host,
        server.port,
        cfg.topology.admin_user,
        cfg.topology.admin_password
    )
}

/// A client to `server`'s fixture database as the harness admin.
pub async fn admin_client(cfg: &RunConfig, server: &Server) -> Result<Client> {
    connect(&dsn(cfg, server, &cfg.topology.postgres_database)).await
}

async fn connect(dsn: &str) -> Result<Client> {
    let (client, conn) = tokio_postgres::connect(dsn, NoTls)
        .await
        .context("connect to PostgreSQL")?;
    tokio::spawn(conn);
    Ok(client)
}

/// Create the fixture database when it does not exist (connected to
/// `postgres`: `CREATE DATABASE` cannot run inside the database).
async fn ensure_database(cfg: &RunConfig, server: &Server) -> Result<()> {
    let db = &cfg.topology.postgres_database;
    let c = connect(&dsn(cfg, server, "postgres")).await?;
    let exists = c
        .query_opt("SELECT 1 FROM pg_database WHERE datname = $1", &[db])
        .await?
        .is_some();
    if !exists {
        c.batch_execute(&format!("CREATE DATABASE \"{db}\""))
            .await
            .with_context(|| format!("create database {db}"))?;
    }
    Ok(())
}

/// Build (or resume, or reuse) the fixture on `server`: schemas, tables,
/// the CDC role's grants, the publication and its registration.
pub async fn build(
    cfg: &RunConfig,
    server: &Server,
    concurrency: usize,
    progress: bool,
) -> Result<FixtureReport> {
    let spec = FixtureSpec::of(cfg);
    ensure_database(cfg, server).await?;
    let admin = admin_client(cfg, server).await?;
    admin
        .batch_execute(
            "CREATE SCHEMA IF NOT EXISTS harness_meta; \
             CREATE TABLE IF NOT EXISTS harness_meta.fixture (id INT PRIMARY KEY, \
             spec TEXT NOT NULL, complete BOOL NOT NULL, build_secs FLOAT8 NOT NULL)",
        )
        .await?;
    let held = admin
        .query_opt("SELECT spec, complete, build_secs FROM harness_meta.fixture WHERE id = 1", &[])
        .await?
        .map(|r| (r.get::<_, String>(0), r.get::<_, bool>(1), r.get::<_, f64>(2)));
    let decision =
        decide(held.as_ref().map(|(s, c, _)| (s.clone(), *c)), &spec)
            .with_context(|| format!("server {}", server.name))?;
    if decision == Decision::Reuse {
        return Ok(FixtureReport {
            server: server.name.clone(),
            spec: pg_id(&spec),
            reused: true,
            grown_from: None,
            tables: count_tables(&admin, &spec.prefix).await?,
            build_secs: held.map_or(0.0, |(_, _, s)| s),
        });
    }
    admin
        .execute(
            "INSERT INTO harness_meta.fixture VALUES (1, $1, FALSE, 0) \
             ON CONFLICT (id) DO UPDATE SET spec = EXCLUDED.spec, complete = FALSE",
            &[&pg_id(&spec)],
        )
        .await?;
    ensure_cdc_role(cfg, &admin).await?;

    let started = Instant::now();
    let naming = Naming {
        database_prefix: spec.prefix.clone(),
    };
    let templates: Arc<Vec<Template>> = Arc::new(
        (0..spec.tables)
            .map(|t| Template::generate(spec.seed, t as u16))
            .collect(),
    );
    let next = Arc::new(AtomicU32::new(0));
    let cdc = cfg.deltaforge.cdc_user.clone();
    let mut workers = Vec::new();
    for _ in 0..concurrency.max(1) {
        let (next, templates, naming, cdc) =
            (next.clone(), templates.clone(), naming.clone(), cdc.clone());
        let c = admin_client(cfg, server).await?;
        let schemas = spec.databases;
        workers.push(tokio::spawn(async move {
            loop {
                let s = next.fetch_add(1, Ordering::Relaxed);
                if s >= schemas {
                    return Ok::<_, anyhow::Error>(());
                }
                let name = naming.database(s);
                c.batch_execute(&format!("CREATE SCHEMA IF NOT EXISTS \"{name}\""))
                    .await?;
                for t in templates.iter() {
                    // One implicit transaction per table: a schema's 500
                    // tables in one would need thousands of lock slots.
                    c.batch_execute(
                        &t.create_sql_postgres(&name, &naming.table(t.index)).join("; "),
                    )
                    .await
                    .with_context(|| format!("create {name}.t{:03}", t.index))?;
                }
                c.batch_execute(&format!(
                    "GRANT USAGE ON SCHEMA \"{name}\" TO \"{cdc}\"; \
                     GRANT SELECT ON ALL TABLES IN SCHEMA \"{name}\" TO \"{cdc}\""
                ))
                .await
                .with_context(|| format!("grant {name} to {cdc}"))?;
                if progress && s % 100 == 0 {
                    eprintln!("  fixture: schema {s}/{schemas}");
                }
            }
        }));
    }
    for w in workers {
        w.await??;
    }
    let tables = count_tables(&admin, &spec.prefix).await?;
    let want = u64::from(spec.databases) * u64::from(spec.tables);
    if tables < want {
        bail!(
            "fixture on {}: {tables} tables, expected {want}",
            server.name
        );
    }
    let publication = publication_name(server);
    publish_and_register(&admin, &publication, &spec.prefix, progress)
        .await
        .with_context(|| format!("publication {publication}"))?;
    let build_secs = started.elapsed().as_secs_f64();
    admin
        .execute(
            "UPDATE harness_meta.fixture SET complete = TRUE, build_secs = $1 WHERE id = 1",
            &[&build_secs],
        )
        .await?;
    Ok(FixtureReport {
        server: server.name.clone(),
        spec: pg_id(&spec),
        reused: false,
        grown_from: None,
        tables,
        build_secs,
    })
}

/// Make the publication hold every fixture table, then register it (once).
async fn publish_and_register(
    admin: &Client,
    publication: &str,
    prefix: &str,
    progress: bool,
) -> Result<()> {
    use sources::postgres::postgres_publication as p;
    if p::registrations(admin)
        .await?
        .iter()
        .any(|r| r.pubname == publication)
    {
        return Ok(());
    }
    let like = format!("{}%", prefix.replace('_', "\\_"));
    let exists = admin
        .query_opt(
            "SELECT 1 FROM pg_publication WHERE pubname = $1",
            &[&publication],
        )
        .await?
        .is_some();
    let missing: Vec<String> = admin
        .query(
            "SELECT format('%I.%I', n.nspname, c.relname) FROM pg_class c \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE c.relkind = 'r' AND n.nspname LIKE $1 \
             AND NOT EXISTS (SELECT 1 FROM pg_publication_rel pr JOIN pg_publication pb \
               ON pb.oid = pr.prpubid WHERE pb.pubname = $2 AND pr.prrelid = c.oid) \
             ORDER BY 1",
            &[&like, &publication],
        )
        .await?
        .iter()
        .map(|r| r.get(0))
        .collect();
    let stmts = publication_statements(
        publication,
        exists,
        &missing,
        PUBLICATION_CHUNK,
    );
    for (i, s) in stmts.iter().enumerate() {
        admin.batch_execute(s).await?;
        if progress && i % 100 == 0 {
            eprintln!("  publication: statement {i}/{}", stmts.len());
        }
    }
    p::register(admin, &[publication.to_string()])
        .await
        .context("register")?;
    Ok(())
}

/// The CDC role DeltaForge connects as (idempotent): login and replication.
pub async fn ensure_cdc_role(cfg: &RunConfig, admin: &Client) -> Result<()> {
    let (u, pw) = (&cfg.deltaforge.cdc_user, &cfg.deltaforge.cdc_password);
    if u == &cfg.topology.admin_user {
        return Ok(());
    }
    let exists = admin
        .query_opt("SELECT 1 FROM pg_roles WHERE rolname = $1", &[u])
        .await?
        .is_some();
    let verb = if exists { "ALTER" } else { "CREATE" };
    admin
        .batch_execute(&format!(
            "{verb} ROLE \"{u}\" LOGIN REPLICATION PASSWORD '{}'; \
             GRANT CONNECT ON DATABASE \"{}\" TO \"{u}\"",
            pw.replace('\'', "''"),
            cfg.topology.postgres_database
        ))
        .await
        .context("the CDC role")?;
    Ok(())
}

pub async fn count_tables(c: &Client, prefix: &str) -> Result<u64> {
    let like = format!("{}%", prefix.replace('_', "\\_"));
    let n: i64 = c
        .query_one(
            "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE c.relkind = 'r' AND n.nspname LIKE $1",
            &[&like],
        )
        .await?
        .get(0);
    Ok(n as u64)
}

/// Server settings that matter at this scale, recorded with every run.
pub const SETTINGS: [&str; 12] = [
    "server_version",
    "wal_level",
    "max_replication_slots",
    "max_wal_senders",
    "max_slot_wal_keep_size",
    "max_wal_size",
    "wal_sender_timeout",
    "logical_decoding_work_mem",
    "max_locks_per_transaction",
    "max_connections",
    "shared_buffers",
    "work_mem",
];

pub async fn settings(
    c: &Client,
) -> Result<std::collections::BTreeMap<String, String>> {
    let rows = c
        .query(
            "SELECT name, setting FROM pg_settings WHERE name = ANY($1)",
            &[&SETTINGS.to_vec()],
        )
        .await?;
    let mut out: std::collections::BTreeMap<String, String> =
        rows.iter().map(|r| (r.get(0), r.get(1))).collect();
    let v: String = c.query_one("SHOW server_version", &[]).await?.get(0);
    out.insert("server_version".into(), v);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::tests::EXAMPLE;

    #[test]
    fn a_postgres_fixture_id_is_marked_and_never_grows() {
        let cfg: RunConfig = serde_yaml::from_str(EXAMPLE).unwrap();
        let spec = FixtureSpec::of(&cfg);
        assert_eq!(pg_id(&spec), "2000x200:cust_:1:v1:pg");
        assert_eq!(decide(None, &spec).unwrap(), Decision::Build);
        assert_eq!(
            decide(Some((pg_id(&spec), false)), &spec).unwrap(),
            Decision::Build,
            "an interrupted build resumes"
        );
        assert_eq!(
            decide(Some((pg_id(&spec), true)), &spec).unwrap(),
            Decision::Reuse
        );
        let smaller = FixtureSpec {
            tables: 100,
            ..spec.clone()
        };
        let e = decide(Some((pg_id(&smaller), true)), &spec).unwrap_err();
        assert!(e.to_string().contains("cannot change"), "{e}");
        let e = decide(Some((spec.id(), true)), &spec).unwrap_err();
        assert!(
            e.to_string().contains("holds fixture"),
            "a MySQL id is not this fixture"
        );
    }

    #[test]
    fn the_publication_is_created_once_then_extended_in_chunks() {
        let t: Vec<String> =
            (0..5).map(|i| format!("\"s\".\"t{i}\"")).collect();
        assert_eq!(
            publication_statements("p", false, &t, 2),
            vec![
                "CREATE PUBLICATION \"p\" FOR TABLE \"s\".\"t0\", \"s\".\"t1\"",
                "ALTER PUBLICATION \"p\" ADD TABLE \"s\".\"t2\", \"s\".\"t3\"",
                "ALTER PUBLICATION \"p\" ADD TABLE \"s\".\"t4\"",
            ]
        );
        assert_eq!(
            publication_statements("p", true, &t[..1], 2),
            vec!["ALTER PUBLICATION \"p\" ADD TABLE \"s\".\"t0\""],
            "a resumed build only adds"
        );
        assert!(publication_statements("p", true, &[], 2).is_empty());
    }
}
