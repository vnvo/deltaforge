//! A value loaded from files and loaded again when one of them changes.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use parking_lot::Mutex;

/// The longest time between two checks of the files.
const CHECK_EVERY: Duration = Duration::from_secs(1);

type Loader<T> = dyn Fn() -> Result<T, String> + Send + Sync;

/// A value from `paths`, loaded again when the modification time or the
/// length of one of them changes (checked at most once per second). A load
/// that fails keeps the last good value and logs the error.
pub struct Reloading<T> {
    what: &'static str,
    paths: Vec<PathBuf>,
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
        what: &'static str,
        paths: Vec<PathBuf>,
        load: impl Fn() -> Result<T, String> + Send + Sync + 'static,
    ) -> Result<Self, String> {
        let stamps = stamps(&paths);
        let value = Arc::new(load()?);
        Ok(Self {
            what,
            paths,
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
        let mut state = self.state.lock();
        if state.checked.elapsed() < CHECK_EVERY {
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
                        what = self.what,
                        "loaded again after a change"
                    );
                }
                Err(e) => {
                    // Keep the last good value; try again at the next check.
                    tracing::error!(
                        what = self.what,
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
        self.state.lock().checked = Instant::now() - CHECK_EVERY;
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
}
