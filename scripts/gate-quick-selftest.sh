#!/usr/bin/env bash
# Regression for the quick tier's handling of the suite manifest
# (scripts/gate.sh): a change that only adds `workspace` entries (or comments)
# stays quick; any other manifest change runs the core gate. And of a
# Cargo.lock change: an added package selects nothing; a changed package
# selects the rules of its workspace dependents (`cargo tree -i`, a stub
# here), and runs the core gate when one has no rule or cargo tree fails.
# Runs the real
# selection (GATE_QUICK_LIST=1) of this tree's gate.sh in a throwaway worktree
# at HEAD. No Docker, no build.
set -u
ROOT=$(git rev-parse --show-toplevel)
W=$(mktemp -d)
fails=0
cleanup() { git -C "$ROOT" worktree remove --force "$W" >/dev/null 2>&1; rm -rf -- "$W"; }
trap cleanup EXIT
git -C "$ROOT" worktree add --detach "$W" HEAD >/dev/null 2>&1 || { echo "worktree add failed"; exit 1; }
cd "$W" || exit 1
[ "$(pwd -P)" = "$(cd "$W" && pwd -P)" ] || exit 1

# Each case: description, expected tier, then a command that edits the tree.
case_tier() {
  local what=$1 want=$2
  shift 2
  git checkout -q -- . && git clean -qfd
  cp "$ROOT/scripts/gate.sh" scripts/gate.sh
  "$@"
  local got
  LIST=$(GATE_QUICK_BASE=HEAD GATE_QUICK_LIST=1 PATH="$STUB:$PATH" scripts/gate.sh --quick 2>/dev/null)
  got=$(awk '$1 == "tier" {print $2}' <<< "$LIST")
  if [ "$got" = "$want" ]; then echo "ok    $what"; else echo "FAIL  $what (tier '$got', want $want)"; fails=1; fi
}
# A stub `cargo` whose `tree` prints $STUB_TREE (one dependent per line,
# as cargo tree does) and exits $STUB_RC.
STUB=$(mktemp -d)
trap 'cleanup; rm -rf -- "$STUB"' EXIT
cat > "$STUB/cargo" <<'EOF'
#!/usr/bin/env bash
[ "${1:-}" = tree ] || exit 101
printf '%b' "${STUB_TREE:-}"
exit "${STUB_RC:-0}"
EOF
chmod +x "$STUB/cargo"
added_pkg() {
  printf '\n[[package]]\nname = "selftest-added"\nversion = "1.0.0"\nsource = "registry+https://github.com/rust-lang/crates.io-index"\nchecksum = "00"\n' >> Cargo.lock
}
changed_pkg() { perl -0pi -e 's/(name = "memchr"\nversion = ")[^"]+/${1}9.9.9/' Cargo.lock; }
selects() { # description, suite
  if grep -qxF "$2" <<< "$LIST"; then echo "ok    $1"; else echo "FAIL  $1 ($2 not selected)"; fails=1; fi
}
not_selects() { # description, suite
  if grep -qxF "$2" <<< "$LIST"; then echo "FAIL  $1 ($2 selected)"; fails=1; else echo "ok    $1"; fi
}
probe() { mkdir -p crates/o11y/tests && echo '#[test] fn probe() {}' > crates/o11y/tests/selftest_probe.rs; }
add_line() { echo "$1" >> scripts/gate-suites.txt; }

case_tier "a new workspace test stays quick" quick \
  eval 'probe; add_line "workspace  o11y/selftest_probe"'
case_tier "an added comment stays quick" quick \
  add_line "# a comment"
case_tier "a new parallel suite runs the core gate" core \
  eval 'probe; add_line "parallel   o11y/selftest_probe  -p o11y --test selftest_probe"'
case_tier "reclassifying an entry runs the core gate" core \
  sed -i 's#^workspace  deltaforge-core/avro_golden$#excluded   deltaforge-core/avro_golden  self-test#' scripts/gate-suites.txt

# The `wasm` processor's own files select its live suite, not every
# pipeline suite; shared processor code keeps them all.
case_tier "a WASM processor change stays quick" quick \
  eval 'echo "// self-test" >> crates/processors/src/wasm.rs'
selects "a WASM processor change selects the WASM live suite" runner/wasm_processor_e2e
not_selects "a WASM processor change does not select the type parity suite" runner/type_parity_mysql_e2e
case_tier "a JavaScript processor change stays quick" quick \
  eval 'echo "// self-test" >> crates/processors/src/js.rs'
selects "a JavaScript processor change selects the pipeline suites" runner/type_parity_mysql_e2e
case_tier "a new processor file runs the core gate" core \
  eval 'echo "// self-test" > crates/processors/src/selftest_new.rs'

export STUB_TREE STUB_RC
# cargo tree would name a dependent: an added package must not ask it.
STUB_TREE="sinks v0.1.0 ($W/crates/sinks)\n" STUB_RC=0
case_tier "a lock that only adds a package stays quick" quick added_pkg
[ "$(grep -vc '^tier' <<< "$LIST")" = 0 ] && echo "ok    an added package selects no suite" ||
  { echo "FAIL  an added package selects no suite"; fails=1; }
STUB_TREE="memchr v9.9.9\nsinks v0.1.0 ($W/crates/sinks)\nrunner v0.1.0 ($W/crates/runner) (*)\n"
case_tier "a changed package stays quick" quick changed_pkg
selects "a changed package selects its dependents' suites" sinks/kafka_tls_e2e
selects "a dependent marked (*) is selected too" runner/preflight_e2e
STUB_TREE="selftest v0.1.0 ($W/selftest-norule)\n"
case_tier "a dependent without a rule runs the core gate" core changed_pkg
STUB_TREE="" STUB_RC=101
case_tier "a failed cargo tree runs the core gate" core changed_pkg
STUB_RC=0

[ $fails -eq 0 ] && echo "gate quick self-test ok" || { echo "gate quick self-test FAILED"; exit 1; }
