//! The shipped Grafana dashboards (deploy/grafana/dashboards) must only query
//! metrics the code emits, and must query each histogram the way the recorder
//! exports it.

use std::collections::{BTreeSet, HashSet};
use std::fs;
use std::path::{Path, PathBuf};

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn dashboards() -> Vec<(String, serde_json::Value)> {
    let dir = repo_root().join("deploy/grafana/dashboards");
    let mut out: Vec<_> = fs::read_dir(&dir)
        .unwrap_or_else(|e| panic!("read {}: {e}", dir.display()))
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|x| x == "json"))
        .map(|p| {
            let body = fs::read_to_string(&p).unwrap();
            let json = serde_json::from_str(&body)
                .unwrap_or_else(|e| panic!("{}: {e}", p.display()));
            (p.file_name().unwrap().to_string_lossy().into_owned(), json)
        })
        .collect();
    out.sort_by(|a, b| a.0.cmp(&b.0));
    assert!(out.len() >= 5, "expected the shipped dashboards in {dir:?}");
    out
}

fn panels(v: &serde_json::Value, out: &mut Vec<serde_json::Value>) {
    for p in v["panels"].as_array().into_iter().flatten() {
        out.push(p.clone());
        panels(p, out);
    }
}

fn exprs(dash: &serde_json::Value) -> Vec<String> {
    let mut ps = Vec::new();
    panels(dash, &mut ps);
    let mut out: Vec<String> = ps
        .iter()
        .flat_map(|p| p["targets"].as_array().cloned().unwrap_or_default())
        .filter_map(|t| t["expr"].as_str().map(str::to_owned))
        .collect();
    for v in dash["templating"]["list"].as_array().into_iter().flatten() {
        if let Some(q) = v["query"].as_str() {
            out.push(q.to_owned());
        }
    }
    out
}

/// `deltaforge_*` identifiers in a PromQL expression, with whether each one
/// is followed by a `quantile` matcher.
fn metric_refs(expr: &str) -> Vec<(String, bool)> {
    let mut out = Vec::new();
    let mut rest = expr;
    while let Some(i) = rest.find("deltaforge_") {
        let tail = &rest[i..];
        let end = tail
            .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
            .unwrap_or(tail.len());
        let name = &tail[..end];
        let after = &tail[end..];
        let quantile = after.starts_with('{')
            && after[..after.find('}').unwrap_or(after.len())]
                .contains("quantile=");
        out.push((name.to_owned(), quantile));
        rest = &tail[end..];
    }
    out
}

/// Every `"deltaforge_..."` string literal in the crates that emit metrics.
fn emitted_names() -> HashSet<String> {
    fn walk(dir: &Path, out: &mut HashSet<String>) {
        for e in fs::read_dir(dir).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                walk(&p, out);
            } else if p.extension().is_some_and(|x| x == "rs") {
                let src = fs::read_to_string(&p).unwrap();
                for (i, _) in src.match_indices("\"deltaforge_") {
                    let lit = &src[i + 1..];
                    if let Some(end) = lit.find('"') {
                        out.insert(lit[..end].to_owned());
                    }
                }
            }
        }
    }
    let mut out = HashSet::new();
    for e in fs::read_dir(repo_root().join("crates")).unwrap() {
        let krate = e.unwrap().path();
        let name = krate.file_name().unwrap().to_string_lossy().into_owned();
        // Harnesses read metric names; they do not emit them.
        if name.contains("harness") || name == "chaos" {
            continue;
        }
        let src = krate.join("src");
        if src.is_dir() {
            walk(&src, &mut out);
        }
    }
    out
}

fn family(name: &str, emitted: &HashSet<String>) -> Option<String> {
    if emitted.contains(name) {
        return Some(name.to_owned());
    }
    ["_bucket", "_sum", "_count"]
        .iter()
        .filter_map(|s| name.strip_suffix(s))
        .find(|b| emitted.contains(*b))
        .map(str::to_owned)
}

#[test]
fn dashboards_query_only_emitted_metrics() {
    let emitted = emitted_names();
    let mut missing = BTreeSet::new();
    for (file, dash) in dashboards() {
        for expr in exprs(&dash) {
            for (name, _) in metric_refs(&expr) {
                if family(&name, &emitted).is_none() {
                    missing.insert(format!("{file}: {name}"));
                }
            }
        }
    }
    assert!(
        missing.is_empty(),
        "dashboards query metrics no code emits: {missing:#?}"
    );
}

#[test]
fn dashboards_query_histograms_as_exported() {
    let emitted = emitted_names();
    let mut wrong = BTreeSet::new();
    for (file, dash) in dashboards() {
        for expr in exprs(&dash) {
            for (name, quantile) in metric_refs(&expr) {
                let Some(base) = family(&name, &emitted) else {
                    continue;
                };
                let bucketed = o11y::df_metrics::has_buckets(&base);
                if name.ends_with("_bucket") && !bucketed {
                    wrong.insert(format!(
                        "{file}: {name} is a summary, use quantile"
                    ));
                }
                if quantile && bucketed {
                    wrong.insert(format!(
                        "{file}: {name} has buckets, use histogram_quantile"
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn dashboards_are_portable_and_well_formed() {
    let mut uids = HashSet::new();
    for (file, dash) in dashboards() {
        let uid = dash["uid"].as_str().expect("uid");
        assert!(uids.insert(uid.to_owned()), "{file}: duplicate uid {uid}");
        let mut ps = Vec::new();
        panels(&dash, &mut ps);
        let mut ids = HashSet::new();
        for p in &ps {
            let id = p["id"].as_i64().expect("panel id");
            assert!(ids.insert(id), "{file}: duplicate panel id {id}");
            for ds in std::iter::once(&p["datasource"]).chain(
                p["targets"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(|t| &t["datasource"]),
            ) {
                if !ds.is_null() {
                    assert_eq!(
                        ds["uid"], "${datasource}",
                        "{file}: panel {id} must use the datasource variable"
                    );
                }
            }
        }
    }
}

/// Labels with one value per pipeline, source or table: a panel that keeps one
/// of them draws a series per entity, unbounded on a large fleet.
const ENTITY_LABELS: &[&str] = &["pipeline", "source", "table"];

/// Whether `expr` can return a series per pipeline, source or table: it is
/// not under topk/bottomk and either has no aggregation at all or groups by
/// one of the entity labels.
fn unbounded(expr: &str) -> bool {
    let e = expr.trim();
    if e.starts_with("topk(") || e.starts_with("bottomk(") {
        return false;
    }
    let aggregated = ["sum", "max", "min", "avg", "count"].iter().any(|op| {
        e.match_indices(op).any(|(i, _)| {
            let before = e[..i].chars().next_back();
            let after = e[i + op.len()..].trim_start();
            !before.is_some_and(|c| c.is_alphanumeric() || c == '_')
                && (after.starts_with('(') || after.starts_with("by"))
        })
    });
    let groups_by_entity = e.split("by(").skip(1).any(|rest| {
        rest.split(')')
            .next()
            .unwrap_or("")
            .split(',')
            .any(|l| ENTITY_LABELS.contains(&l.trim()))
    });
    !aggregated || groups_by_entity
}

/// Time series panels stay readable on a fleet of thousands of pipelines:
/// each one shows a fleet aggregate or the top 10, never a series per
/// pipeline, source or table.
#[test]
fn time_series_panels_are_bounded_on_a_large_fleet() {
    assert!(unbounded(
        r#"deltaforge_source_lag_seconds{pipeline=~"$pipeline"}"#
    ));
    assert!(unbounded("sum by(pipeline)(rate(deltaforge_x_total[5m]))"));
    assert!(!unbounded(
        "topk(10, sum by(pipeline)(rate(deltaforge_x_total[5m])))"
    ));
    assert!(!unbounded("sum by(op)(rate(deltaforge_x_total[5m]))"));
    for (file, dash) in dashboards() {
        let mut ps = Vec::new();
        panels(&dash, &mut ps);
        for p in ps.iter().filter(|p| p["type"] == "timeseries") {
            for t in p["targets"].as_array().into_iter().flatten() {
                let expr = t["expr"].as_str().unwrap_or("");
                assert!(
                    !unbounded(expr),
                    "{file}: panel {:?} draws a series per entity: {expr}",
                    p["title"]
                );
            }
        }
    }
}

/// "All" never expands to a list of every value, except the pipeline variable,
/// which is narrowed by the tenant variable so a tenant filter applies.
#[test]
fn variables_scale_to_a_large_fleet() {
    for (file, dash) in dashboards() {
        let vars = dash["templating"]["list"].as_array().expect("templating");
        let by_name = |n: &str| vars.iter().find(|v| v["name"] == n);
        let pipeline = by_name("pipeline").expect("pipeline variable");
        assert!(by_name("tenant").is_some(), "{file}: tenant variable");
        assert!(
            pipeline["query"].as_str().unwrap_or("").contains("$tenant"),
            "{file}: the pipeline variable must be narrowed by tenant"
        );
        for v in vars
            .iter()
            .filter(|v| v["type"] == "query" && v["name"] != "pipeline")
        {
            assert_eq!(
                v["allValue"], ".*",
                "{file}: variable {} needs allValue",
                v["name"]
            );
        }
    }
}
