//! Config regression: the Helm chart must keep `/health` as the liveness probe and
//! `/ready` as the readiness probe. `/health` returns 200 while the process is alive;
//! `/ready` returns 503 while a pipeline is failed, blocked or starting (removal from
//! Service endpoints, never a restart), so a chart edit that repoints, drops or adds a
//! probe would silently break failure surfacing or restart a snapshotting pod.
//! The chart writes the check itself (`deltaforge.probeCheck`: HTTP or HTTPS GET of
//! the path, a TCP connection with mutual TLS); values.yaml holds only the timings.
//! In HA mode the readiness probe accepts a waiting standby
//! (`/ready?standby=ok`): a rollout or a node drain must not wait for a
//! standby to become active.
//! Hermetic: reads the chart files, no cluster.

use std::path::PathBuf;

fn chart_file(name: &str) -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../deploy/helm/deltaforge")
        .join(name);
    std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("read {}: {e}", path.display()))
}

/// The text of the pipeline container's `<name>:` block in the StatefulSet
/// template: the lines after the key that are indented deeper than it.
fn probe_block(name: &str) -> String {
    let text = chart_file("templates/statefulset.yaml");
    let key = format!("          {name}:");
    let mut lines = text.lines().skip_while(|l| *l != key);
    assert!(lines.next().is_some(), "the StatefulSet has no {name}");
    lines
        .take_while(|l| l.starts_with("            "))
        .collect::<Vec<_>>()
        .join("\n")
}

fn checked_path(block: &str) -> Option<&'static str> {
    ["/health", "/ready"]
        .into_iter()
        .find(|p| block.contains(&format!("\"path\" \"{p}\"")))
}

#[test]
fn helm_liveness_probe_targets_health() {
    assert_eq!(
        checked_path(&probe_block("livenessProbe")),
        Some("/health"),
        "liveness probe must check /health"
    );
}

#[test]
fn helm_readiness_probe_targets_ready() {
    assert_eq!(
        checked_path(&probe_block("readinessProbe")),
        Some("/ready"),
        "readiness probe must check /ready"
    );
}

/// Readiness may stay false for a whole initial snapshot (a starting
/// pipeline): no probe may turn that into a restart. Only liveness restarts a
/// pod, and it must not use `/ready`; a startup probe on `/ready` would kill
/// a pod that is snapshotting.
#[test]
fn helm_no_restarting_probe_targets_ready() {
    assert!(
        !probe_block("livenessProbe").contains("/ready"),
        "liveness probe must not check /ready"
    );
    assert!(
        !chart_file("templates/statefulset.yaml").contains("startupProbe"),
        "a startup probe must not be added without a test of its path"
    );
}

/// The check comes from the chart: a check in values.yaml would be a
/// second handler on the probe (refused by Kubernetes) or would replace the
/// path that the tests above guard.
#[test]
fn helm_values_hold_only_probe_timings() {
    let v: serde_yaml::Value =
        serde_yaml::from_str(&chart_file("values.yaml")).unwrap();
    for probe in ["liveness", "readiness"] {
        for handler in ["httpGet", "tcpSocket", "exec", "grpc"] {
            assert!(
                v["probes"][probe][handler].is_null(),
                "values.yaml probes.{probe}.{handler}: the chart sets the check"
            );
        }
    }
    let helper = chart_file("templates/_helpers.tpl");
    assert!(
        helper.contains("path: {{ .path }}"),
        "deltaforge.probeCheck must GET the path it is given"
    );
}

/// HA mode: the readiness probe passes on a waiting standby, else the
/// rollout of a StatefulSet would wait for ever for an updated standby and
/// a node drain could never evict the active pod under the
/// PodDisruptionBudget. Liveness stays the plain `/health`.
#[test]
fn helm_ha_readiness_probe_accepts_a_standby() {
    assert!(
        probe_block("readinessProbe")
            .contains("\"standbyOk\" .Values.ha.enabled"),
        "the readiness probe must accept a standby in HA mode"
    );
    assert!(
        !probe_block("livenessProbe").contains("standbyOk"),
        "liveness must not depend on HA mode"
    );
    let helper = chart_file("templates/_helpers.tpl");
    assert!(
        helper.contains(
            "path: {{ .path }}{{ if .standbyOk }}?standby=ok{{ end }}"
        ),
        "deltaforge.probeCheck must add ?standby=ok for standbyOk"
    );
}
