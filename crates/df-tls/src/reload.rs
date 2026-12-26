//! A value loaded from files and loaded again when one of them changes:
//! the API tokens and listener certificates (checked every second), and the
//! TLS clients of DeltaForge (checked every [`CLIENT_CHECK_EVERY`]).

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use std::sync::Mutex;

/// The default time between two checks of the files.
const CHECK_EVERY: Duration = Duration::from_secs(1);

/// The time between two checks of a TLS client's certificate files.
pub const CLIENT_CHECK_EVERY: Duration = Duration::from_secs(30);

type Loader<T> = dyn Fn() -> Result<T, String> + Send + Sync;

/// A value from `paths`, loaded again when the modification time or the
/// length of one of them changes (checked at most once per interval, one
/// second by default). A load that fails keeps the last good value and logs
/// the error.
pub struct Reloading<T> {
    what: String,
    paths: Vec<PathBuf>,
    every: Duration,
    load: Box<Loader<T>>,
    state: Mutex<State<T>>,
}

struct State<T> {
    value: Arc<T>,
    stamps: Vec<Option<(SystemTime, u64)>>,
    checked: Instant,
}

impl<T> Reloading<T> {
    /// Load the value now: a failure here is a startup error.
    pub fn new(
        what: impl Into<String>,
        paths: Vec<PathBuf>,
        load: impl Fn() -> Result<T, String> + Send + Sync + 'static,
    ) -> Result<Self, String> {
        Self::every(what, paths, CHECK_EVERY, load)
    }

    /// [`Reloading::new`], its files checked at most once per `every`.
    pub fn every(
        what: impl Into<String>,
        paths: Vec<PathBuf>,
        every: Duration,
        load: impl Fn() -> Result<T, String> + Send + Sync + 'static,
    ) -> Result<Self, String> {
        let stamps = stamps(&paths);
        let value = Arc::new(load()?);
        Ok(Self {
            what: what.into(),
            paths,
            every,
            load: Box::new(load),
            state: Mutex::new(State {
                value,
                stamps,
                checked: Instant::now(),
            }),
        })
    }

    /// The current value, loaded again first when a file changed.
    pub fn current(&self) -> Arc<T> {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        if state.checked.elapsed() < self.every {
            return state.value.clone();
        }
        state.checked = Instant::now();
        let now = stamps(&self.paths);
        if now != state.stamps {
            match (self.load)() {
                Ok(value) => {
                    state.value = Arc::new(value);
                    state.stamps = now;
                    tracing::info!(
                        what = %self.what,
                        "loaded again after a change"
                    );
                }
                Err(e) => {
                    // Keep the last good value; try again at the next check.
                    tracing::error!(
                        what = %self.what,
                        error = %e,
                        "a changed file could not be loaded; the last good value stays in use"
                    );
                }
            }
        }
        state.value.clone()
    }

    #[cfg(test)]
    fn expire_check(&self) {
        let mut state = self.state.lock().unwrap();
        state.checked = Instant::now() - self.every;
    }
}

impl<T> std::fmt::Debug for Reloading<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Reloading")
            .field("what", &self.what)
            .field("paths", &self.paths)
            .field("every", &self.every)
            .finish_non_exhaustive()
    }
}

/// An HTTP client of `component` for `url` that is built again when a
/// file of its `tls` block changes (checked every [`CLIENT_CHECK_EVERY`]):
/// `build` makes the client from the rustls config of
/// [`crate::http_client_config`]. The first build happens now, so a bad
/// file is a startup error.
pub fn http_client<T>(
    component: &str,
    url: &str,
    tls: Option<&crate::TlsCfg>,
    build: impl Fn(rustls::ClientConfig) -> Result<T, String>
    + Send
    + Sync
    + 'static,
) -> Result<Reloading<T>, String> {
    let (name, url, tls) =
        (component.to_string(), url.to_string(), tls.cloned());
    let files = tls.clone().unwrap_or_default().files();
    Reloading::every(component, files, CLIENT_CHECK_EVERY, move || {
        let config = crate::http_client_config(&name, &url, tls.as_ref())
            .map_err(|e| e.to_string())?;
        build(config)
    })
}

/// When a set of files last changed, for a client that keeps its
/// connections (a pool, a NATS client): a connection made before the
/// change is replaced. The files are checked at most once per interval.
pub struct FileWatch {
    paths: Vec<PathBuf>,
    every: Duration,
    state: Mutex<WatchState>,
}

struct WatchState {
    stamps: Vec<Option<(SystemTime, u64)>>,
    checked: Instant,
    changed: Option<Instant>,
}

impl FileWatch {
    /// Watch `paths` from now, checked at most once per `every`.
    pub fn new(paths: Vec<PathBuf>, every: Duration) -> Self {
        let stamps = stamps(&paths);
        Self {
            paths,
            every,
            state: Mutex::new(WatchState {
                stamps,
                checked: Instant::now(),
                changed: None,
            }),
        }
    }

    /// Whether a file changed after `since` (a connection made at `since`
    /// uses old files). Checks the files first when a check is due.
    pub fn changed_since(&self, since: Instant) -> bool {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        if !self.paths.is_empty() && state.checked.elapsed() >= self.every {
            state.checked = Instant::now();
            let now = stamps(&self.paths);
            if now != state.stamps {
                state.stamps = now;
                state.changed = Some(Instant::now());
                tracing::info!(
                    files = ?self.paths,
                    "a certificate file changed; new connections use it"
                );
            }
        }
        state.changed.is_some_and(|at| at > since)
    }

    #[cfg(test)]
    fn expire_check(&self) {
        let mut state = self.state.lock().unwrap();
        state.checked = Instant::now() - self.every;
    }
}

fn stamps(paths: &[PathBuf]) -> Vec<Option<(SystemTime, u64)>> {
    paths
        .iter()
        .map(|p| {
            std::fs::metadata(p)
                .ok()
                .and_then(|m| Some((m.modified().ok()?, m.len())))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_change_loads_again_and_a_bad_change_keeps_the_last_value() {
        let dir = tempfile_dir();
        let path = dir.join("v.txt");
        std::fs::write(&path, "1").unwrap();
        let p = path.clone();
        let r = Reloading::new("test value", vec![path.clone()], move || {
            let text =
                std::fs::read_to_string(&p).map_err(|e| e.to_string())?;
            text.trim().parse::<u32>().map_err(|e| e.to_string())
        })
        .unwrap();
        assert_eq!(*r.current(), 1);

        std::fs::write(&path, "22").unwrap();
        // Not checked again within a second.
        assert_eq!(*r.current(), 1);
        r.expire_check();
        assert_eq!(*r.current(), 22);

        std::fs::write(&path, "bad").unwrap();
        r.expire_check();
        assert_eq!(*r.current(), 22);

        std::fs::write(&path, "333").unwrap();
        r.expire_check();
        assert_eq!(*r.current(), 333);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_failed_first_load_is_an_error() {
        let r =
            Reloading::new("test value", vec![], || -> Result<u32, String> {
                Err("no".into())
            });
        assert!(r.is_err());
    }

    fn tempfile_dir() -> PathBuf {
        let d = std::env::temp_dir().join(format!(
            "df-reload-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    #[test]
    fn a_watch_marks_what_was_made_before_a_change() {
        let dir = tempfile_dir().join("watch");
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("cert.pem");
        std::fs::write(&path, "a").unwrap();
        let w = FileWatch::new(vec![path.clone()], Duration::from_secs(30));
        let before = Instant::now();
        assert!(!w.changed_since(before));

        std::fs::write(&path, "bb").unwrap();
        // Not checked again within the interval.
        assert!(!w.changed_since(before));
        w.expire_check();
        assert!(w.changed_since(before), "made before the change");
        let after = Instant::now();
        assert!(!w.changed_since(after), "made after the change");
        let _ = std::fs::remove_dir_all(dir);
    }
}
