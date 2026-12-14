#!/usr/bin/env bash
# Regression for the quick tier's handling of the suite manifest
# (scripts/gate.sh): a change that only adds `workspace` entries (or comments)
# stays quick; any other manifest change runs the core gate. Runs the real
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
  got=$(GATE_QUICK_BASE=HEAD GATE_QUICK_LIST=1 scripts/gate.sh --quick 2>/dev/null | awk '$1 == "tier" {print $2}')
  if [ "$got" = "$want" ]; then echo "ok    $what"; else echo "FAIL  $what (tier '$got', want $want)"; fails=1; fi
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

[ $fails -eq 0 ] && echo "gate quick self-test ok" || { echo "gate quick self-test FAILED"; exit 1; }
