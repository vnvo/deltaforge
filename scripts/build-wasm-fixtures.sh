#!/usr/bin/env bash
# Rebuilds the test guests of the `wasm` processor and rewrites
# crates/processors/tests/fixtures/fixtures.sha256.
#
# Each guest is the crate in crates/processors/tests/fixtures/guests built
# with one feature for wasm32-wasip2 (Rust builds a component for that
# target). core.wasm is the smallest core module (not a component).
#
# Each line of fixtures.sha256: "<sha256>  <file>  src:<hash>", where <hash>
# is the sha256 of the guest sources and the WIT file at build time.
# crates/processors/tests/wasm_fixtures.rs checks both hashes.
#
# Needs: the toolchain of rust-toolchain.toml with the wasm32-wasip2 target
# (rustup target add wasm32-wasip2).
set -euo pipefail
ROOT=$(git rev-parse --show-toplevel)
FIX="$ROOT/crates/processors/tests/fixtures"
GUESTS="$FIX/guests"
GUEST_LIST="passthrough mask filter derive dup err trap spin alloc state clock fs log extra_import sleep bigerr greedy slow"
T=$(mktemp -d)
trap 'rm -rf -- "$T"' EXIT

src_hash() {
	(cd "$ROOT" && cat crates/processors/wit/processor.wit \
		crates/processors/tests/fixtures/guests/Cargo.toml \
		crates/processors/tests/fixtures/guests/Cargo.lock \
		crates/processors/tests/fixtures/guests/src/lib.rs) | sha256sum | cut -c1-16
}

cd "$GUESTS"
# Build paths are not in the bytes, so a rebuild on another host gives the
# same files.
export RUSTFLAGS="--remap-path-prefix=$(rustc --print sysroot)=/rustc --remap-path-prefix=$HOME/.cargo/registry/src=/registry --remap-path-prefix=$GUESTS=/guests"
for g in $GUEST_LIST; do
	CARGO_TARGET_DIR="$T/target" cargo build --locked --quiet --release \
		--target wasm32-wasip2 --features "$g"
	cp "$T/target/wasm32-wasip2/release/deltaforge_test_guests.wasm" "$FIX/$g.wasm"
done
# Magic and version 1: a core module with no sections.
printf '\0asm\1\0\0\0' >"$FIX/core.wasm"

SRC=$(src_hash)
cd "$FIX"
: >fixtures.sha256
for f in $(ls *.wasm | sort); do
	echo "$(sha256sum "$f" | cut -d' ' -f1)  $f  src:$SRC" >>fixtures.sha256
done
cat fixtures.sha256
