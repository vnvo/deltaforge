//! Signs that a SQLite state store loses its pages to memory pressure.
//!
//! Activating many tables reads and writes the store heavily. Its pages
//! beyond the store's own cache live in the operating system's page cache,
//! which host-level reclaim can take: the store is then read again from
//! disk and every store operation slows. This samples, every
//! [`SAMPLE_EVERY`]:
//!
//! - `deltaforge_process_disk_read_bytes_total`: bytes this process read
//!   from storage devices (`read_bytes` of `/proc/self/io`);
//! - `deltaforge_cgroup_file_refaults_total`: file pages of this process's
//!   cgroup read again soon after they were evicted (cgroup v2
//!   `memory.stat` `workingset_refault_file`), when readable;
//!
//! and logs a warning, at most every [`WARN_EVERY`], when the refaults stay
//! above [`REFAULTS_PER_SEC`] over a minute.

use std::time::{Duration, Instant};

/// How often the counters are read.
pub const SAMPLE_EVERY: Duration = Duration::from_secs(15);
/// The window the refault rate is judged over.
const WINDOW: Duration = Duration::from_secs(60);
/// The refault rate that is a warning: in the measured bad runs the rate
/// rose to about 7,000/s; protected runs stayed below 100/s.
pub const REFAULTS_PER_SEC: f64 = 1_000.0;
/// The shortest interval between two warnings.
pub const WARN_EVERY: Duration = Duration::from_secs(300);

pub const METRIC_READ_BYTES: &str = "deltaforge_process_disk_read_bytes_total";
pub const METRIC_REFAULTS: &str = "deltaforge_cgroup_file_refaults_total";

/// `read_bytes` of a `/proc/<pid>/io` text.
fn parse_read_bytes(io: &str) -> Option<u64> {
    io.lines()
        .find_map(|l| l.strip_prefix("read_bytes:"))
        .and_then(|v| v.trim().parse().ok())
}

/// `workingset_refault_file` of a cgroup v2 `memory.stat` text.
fn parse_refaults(stat: &str) -> Option<u64> {
    stat.lines()
        .find_map(|l| l.strip_prefix("workingset_refault_file "))
        .and_then(|v| v.trim().parse().ok())
}

/// The cgroup v2 path of a `/proc/self/cgroup` text (`0::<path>`).
fn cgroup_v2_path(text: &str) -> Option<&str> {
    text.lines().find_map(|l| l.strip_prefix("0::"))
}

fn read_refaults() -> Option<u64> {
    let cg = std::fs::read_to_string("/proc/self/cgroup").ok()?;
    let path = cgroup_v2_path(&cg)?.trim();
    let file =
        format!("/sys/fs/cgroup{}/memory.stat", path.trim_end_matches('/'));
    parse_refaults(&std::fs::read_to_string(file).ok()?)
}

fn read_disk_bytes() -> Option<u64> {
    parse_read_bytes(&std::fs::read_to_string("/proc/self/io").ok()?)
}

/// Judges the refault rate over [`WINDOW`] and rate-limits the warning.
#[derive(Debug, Default)]
struct Judge {
    samples: std::collections::VecDeque<(Instant, u64)>,
    last_warning: Option<Instant>,
}

impl Judge {
    /// Add a sample; `Some(rate)` when a warning is due now.
    fn sample(&mut self, at: Instant, refaults: u64) -> Option<f64> {
        self.samples.push_back((at, refaults));
        while let Some(&(t, _)) = self.samples.front() {
            if at.duration_since(t) > WINDOW {
                self.samples.pop_front();
            } else {
                break;
            }
        }
        let &(t0, r0) = self.samples.front()?;
        let span = at.duration_since(t0);
        if span < WINDOW - SAMPLE_EVERY {
            return None;
        }
        let rate = refaults.saturating_sub(r0) as f64 / span.as_secs_f64();
        let quiet = self
            .last_warning
            .is_none_or(|w| at.duration_since(w) >= WARN_EVERY);
        if rate >= REFAULTS_PER_SEC && quiet {
            self.last_warning = Some(at);
            Some(rate)
        } else {
            None
        }
    }
}

/// Sample the counters until the runtime stops.
pub fn spawn(cache_bytes: u64) {
    tokio::spawn(async move {
        let mut judge = Judge::default();
        let mut tick = tokio::time::interval(SAMPLE_EVERY);
        loop {
            tick.tick().await;
            if let Some(b) = read_disk_bytes() {
                metrics::counter!(METRIC_READ_BYTES).absolute(b);
            }
            let Some(r) = read_refaults() else { continue };
            metrics::counter!(METRIC_REFAULTS).absolute(r);
            if let Some(rate) = judge.sample(Instant::now(), r) {
                tracing::warn!(
                    refaults_per_sec = rate as u64,
                    store_cache_mib = cache_bytes >> 20,
                    "file pages are read again from disk soon after they \
                     were evicted: the state store may be losing its page \
                     cache to memory pressure, which slows every store \
                     operation. Give DeltaForge memory headroom or \
                     protection (cgroup memory.low, for example Docker \
                     --memory-reservation), or raise --storage-cache-bytes"
                );
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_counters_parse_from_their_kernel_files() {
        let io = "rchar: 10\nwchar: 2\nread_bytes: 4096\nwrite_bytes: 0\n";
        assert_eq!(parse_read_bytes(io), Some(4096));
        let stat =
            "anon 1\nworkingset_refault_anon 3\nworkingset_refault_file 77\n";
        assert_eq!(parse_refaults(stat), Some(77));
        assert_eq!(parse_refaults("anon 1\n"), None);
        assert_eq!(cgroup_v2_path("0::/docker/abc\n"), Some("/docker/abc"));
        assert_eq!(cgroup_v2_path("1:memory:/x\n"), None);
    }

    #[test]
    fn a_sustained_refault_rate_warns_once_per_interval() {
        let t0 = Instant::now();
        let mut j = Judge::default();
        let at = |s: u64| t0 + Duration::from_secs(s);
        // Low rate (50/s): never a warning.
        let mut r = 0;
        for s in (0..=120).step_by(15) {
            assert_eq!(j.sample(at(s), r), None, "at {s}");
            r += 50 * 15;
        }
        // High rate (5,000/s): a warning once the window holds it.
        let mut warned = Vec::new();
        for s in (135..=600).step_by(15) {
            r += 5_000 * 15;
            if j.sample(at(s), r).is_some() {
                warned.push(s);
            }
        }
        assert!(!warned.is_empty(), "the high rate must warn");
        let first = warned[0];
        assert!(first <= 135 + 60, "warned late: {first}");
        for w in warned.windows(2) {
            assert!(w[1] - w[0] >= WARN_EVERY.as_secs(), "{warned:?}");
        }
    }

    #[test]
    fn a_short_spike_does_not_warn() {
        let t0 = Instant::now();
        let mut j = Judge::default();
        let at = |s: u64| t0 + Duration::from_secs(s);
        let mut r = 0;
        for s in (0..=300).step_by(15) {
            // One 15 s sample at 2,000/s inside a quiet minute.
            r += if s == 150 { 2_000 * 15 } else { 10 * 15 };
            assert_eq!(j.sample(at(s), r), None, "at {s}");
        }
    }
}
