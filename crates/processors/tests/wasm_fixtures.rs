//! The test guests of the `wasm` processor are checked-in bytes built by
//! `scripts/build-wasm-fixtures.sh`. This test checks that each file has
//! its recorded hash, that every file is listed, and that the guest sources
//! did not change after the build.
//!
//! | Fixture | Behavior |
//! | --- | --- |
//! | `passthrough.wasm` | returns the input unchanged |
//! | `mask.wasm` | sets `after.email` to `"***"` |
//! | `filter.wasm` | drops events whose `op` is `"d"` |
//! | `derive.wasm` | for each input, adds a copy with `__df_parent` = its `__df_id` and `__routing.topic` = `"audit"` |
//! | `dup.wasm` | returns the first input twice |
//! | `err.wasm` | returns `err("bad batch")` |
//! | `trap.wasm` | panics (a trap) |
//! | `spin.wasm` | loops forever |
//! | `alloc.wasm` | grows its memory without bound |
//! | `state.wasm` | writes a per-instance call counter into `after.n` |
//! | `clock.wasm` | writes the wall clock, the monotonic time of a loop and 8 random bytes into `after` |
//! | `fs.wasm` | tries to read `/etc/hostname` and the environment, writes what it got into `after` |
//! | `log.wasm` | logs 10,000 lines and one stdout line, returns the input |
//! | `sleep.wasm` | sleeps for a day, then returns the input |
//! | `bigerr.wasm` | returns an error text of 1 MiB |
//! | `greedy.wasm` | holds 5 copies of its input, then returns it |
//! | `slow.wasm` | makes 64 passes over its input, then returns it |
//! | `extra_import.wasm` | imports an interface outside the `processor` world |
//! | `core.wasm` | a core module, not a component |

use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures")
}

fn sha256(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

/// The hash of the guest sources, as `scripts/build-wasm-fixtures.sh`
/// computes it.
fn source_hash() -> String {
    let mut all = Vec::new();
    for f in [
        "crates/processors/wit/processor.wit",
        "crates/processors/tests/fixtures/guests/Cargo.toml",
        "crates/processors/tests/fixtures/guests/Cargo.lock",
        "crates/processors/tests/fixtures/guests/src/lib.rs",
    ] {
        all.extend(std::fs::read(root().join(f)).expect(f));
    }
    sha256(&all)[..16].to_string()
}

#[test]
fn fixture_bytes_match_their_hashes() {
    let list = std::fs::read_to_string(fixtures().join("fixtures.sha256"))
        .expect("fixtures.sha256");
    let src = format!("src:{}", source_hash());
    let mut listed = BTreeSet::new();
    for line in list.lines() {
        let parts: Vec<&str> = line.split("  ").collect();
        let [hash, file, source] = parts[..] else {
            panic!("bad line: {line:?}");
        };
        let bytes = std::fs::read(fixtures().join(file)).expect(file);
        assert_eq!(sha256(&bytes), hash, "{file}: bytes changed");
        assert_eq!(
            source, src,
            "{file}: the guest sources changed after the build; run scripts/build-wasm-fixtures.sh"
        );
        listed.insert(file.to_string());
    }
    let on_disk: BTreeSet<String> = std::fs::read_dir(fixtures())
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|f| f.ends_with(".wasm"))
        .collect();
    assert_eq!(listed, on_disk, "every .wasm fixture is listed");
    assert_eq!(listed.len(), 19);
}
