//! Per-sink replay gate (Event Replay, Slice 3 checkpoint c).
//!
//! While a replay job holds a live sink paused, or a staged sink is being backfilled before
//! it joins the live set, that sink must be excluded from the coordinator's LIVE delivery
//! and from its commit-policy evaluation. The coordinator consults this shared gate on each
//! batch; the replay controller flips membership. Pause state is DERIVED from the active
//! job (the controller installs and removes it), never persisted per sink, so a crash
//! cannot strand a pause: on restart the startup barrier reinstalls the gate from the
//! durable job before the source starts.

use std::collections::HashSet;

use parking_lot::RwLock;

/// Shared set of sink ids currently excluded from live delivery for an active replay job.
#[derive(Debug, Default)]
pub struct ReplaySinkGate {
    excluded: RwLock<HashSet<String>>,
    /// Sinks that rejoined live delivery after a failed or cancelled job
    /// without the live events the job journaled: their checkpoint is held
    /// until the pipeline restarts, and the restart delivers the gap again
    /// (the source resumes from the lowest sink checkpoint).
    held: RwLock<HashSet<String>>,
    /// Exactly-once sinks: their position is their progress record, which
    /// every live transaction moves, so a held checkpoint cannot hold them.
    /// After a failed or cancelled job they stay out of live delivery until
    /// the pipeline restarts.
    exactly_once: HashSet<String>,
    /// Sinks out of live delivery until the pipeline restarts, which no
    /// replay job may select: an exactly-once (progress-writing) sink after
    /// a failed or cancelled job, or one the coordinator parked after a
    /// failed batch. The changes they missed are not all in one replay
    /// range, and a replay would move their progress past them.
    stranded: RwLock<HashSet<String>>,
}

impl ReplaySinkGate {
    pub fn new() -> Self {
        Self::default()
    }

    /// A gate whose `exactly_once` sinks stay excluded after a failed or
    /// cancelled job.
    pub fn with_exactly_once(exactly_once: Vec<String>) -> Self {
        Self {
            exactly_once: exactly_once.into_iter().collect(),
            ..Self::default()
        }
    }

    /// Whether `sink_id` is currently excluded from live delivery.
    pub fn is_excluded(&self, sink_id: &str) -> bool {
        self.excluded.read().contains(sink_id)
    }

    /// Whether any sink is excluded (a fast path so the coordinator can skip filtering when
    /// no replay job is active).
    pub fn any_excluded(&self) -> bool {
        !self.excluded.read().is_empty()
    }

    /// Add `sink_ids` to the excluded set (pause a live sink, or hold a staged sink out of
    /// the live set).
    pub fn exclude<I, S>(&self, sink_ids: I)
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let mut g = self.excluded.write();
        for id in sink_ids {
            g.insert(id.into());
        }
    }

    /// Remove `sink_ids` from the excluded set (a sink rejoins the live set at handoff).
    pub fn include<I, S>(&self, sink_ids: I)
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let mut g = self.excluded.write();
        for id in sink_ids {
            g.remove(id.as_ref());
        }
    }

    /// Return `sink_ids` to live delivery with their checkpoint held (a
    /// failed or cancelled job: the journaled live events did not reach
    /// them).
    pub fn include_held<I, S>(&self, sink_ids: I)
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let mut g = self.excluded.write();
        let mut h = self.held.write();
        for id in sink_ids {
            // Only a sink the job held out of live delivery missed events: a
            // sink already live (a finished job) or never paused (a dry run)
            // is not held.
            if self.exactly_once.contains(id.as_ref()) {
                if g.contains(id.as_ref()) {
                    self.stranded.write().insert(id.as_ref().to_string());
                }
                continue;
            }
            if g.remove(id.as_ref()) {
                h.insert(id.as_ref().to_string());
            }
        }
    }

    /// Mark `sink_id` out of live delivery until the pipeline restarts (the
    /// coordinator parked it after a failed batch).
    pub fn strand(&self, sink_id: &str) {
        self.stranded.write().insert(sink_id.to_string());
    }

    /// Whether `sink_id` is out of live delivery until the pipeline
    /// restarts, so no replay job may select it.
    pub fn is_stranded(&self, sink_id: &str) -> bool {
        self.stranded.read().contains(sink_id)
    }

    /// Whether `sink_id`'s checkpoint is held until the pipeline restarts.
    pub fn is_held(&self, sink_id: &str) -> bool {
        self.held.read().contains(sink_id)
    }

    /// A snapshot of the excluded ids (for diagnostics/tests).
    pub fn excluded_ids(&self) -> Vec<String> {
        let mut v: Vec<String> = self.excluded.read().iter().cloned().collect();
        v.sort();
        v
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_exactly_once_sink_stays_excluded_after_a_failed_job() {
        let gate = ReplaySinkGate::with_exactly_once(vec!["eos".into()]);
        gate.exclude(["eos", "kafka"]);
        gate.include_held(["eos", "kafka"]);
        assert!(gate.is_excluded("eos"));
        assert!(!gate.is_excluded("kafka"));
        assert!(gate.is_held("kafka"));
        assert!(gate.is_stranded("eos"), "no later job may select it");
        assert!(!gate.is_stranded("kafka"));
        // An exactly-once sink the job never excluded is not stranded.
        let gate = ReplaySinkGate::with_exactly_once(vec!["eos".into()]);
        gate.include_held(["eos"]);
        assert!(!gate.is_stranded("eos"));
    }

    #[test]
    fn only_an_excluded_sink_is_held() {
        let gate = ReplaySinkGate::new();
        gate.exclude(["kafka".to_string()]);
        gate.include_held(["kafka", "s3"]);
        assert!(gate.is_held("kafka"), "paused by the job: held");
        assert!(
            !gate.is_held("s3"),
            "never paused (dry run, finished job): not held"
        );
        assert!(!gate.any_excluded());
    }

    #[test]
    fn exclude_include_roundtrip() {
        let gate = ReplaySinkGate::new();
        assert!(!gate.any_excluded());
        gate.exclude(["kafka".to_string(), "s3".to_string()]);
        assert!(gate.any_excluded());
        assert!(gate.is_excluded("kafka"));
        assert!(gate.is_excluded("s3"));
        assert!(!gate.is_excluded("redis"));
        assert_eq!(gate.excluded_ids(), vec!["kafka", "s3"]);

        gate.include(["kafka"]);
        assert!(!gate.is_excluded("kafka"));
        assert!(gate.is_excluded("s3"));
        gate.include(["s3"]);
        assert!(!gate.any_excluded());
    }
}
