#!/usr/bin/env bash
# Exact-tree gate. The suites it runs are defined in scripts/gate-suites.txt.
#
#   scripts/gate.sh [label]             core merge gate
#   scripts/gate.sh --release [label]   core gate plus the release-tier suites
#                                       (service-backed sinks, S3 canary) and
#                                       the release images
#                                       (scripts/release-images.sh)
#   scripts/gate.sh --quick [label]     fmt, clippy and workspace tests, then
#                                       only the suites the changed files can
#                                       affect (scripts/gate-quick.txt); the
#                                       core gate when a file has no rule.
#                                       Enough to merge an ordinary PR; not
#                                       for releases.
#                                       GATE_QUICK_LIST=1 prints the selection
#                                       and runs nothing; GATE_QUICK_BASE
#                                       overrides the merge base
#   scripts/gate.sh --check             only check the manifest: every
#                                       integration test file classified once,
#                                       no stale entry, a reason on every
#                                       exclusion, no ignored test in a suite
#                                       left to the workspace step
#
# Steps: manifest check; fmt; clippy -D warnings (also with the `vault`
# feature); workspace tests; each vendored crate of scripts/vendor-crates.txt
# built, linted and tested on its own (pre-existing rustfmt/clippy findings
# in untouched upstream files of a `warn` crate are listed, not failing); with --release, the release images (both
# Dockerfiles built from the committed tree and smoke-tested); every test
# binary built once; then the
# `serial-pg` and `serial` suites one at a time in one lane while the
# `parallel` suites (and, with --release, the `release` suites) run
# GATE_PARALLEL (default 3) at a time. Needs Docker.
#
# Prints one line per step (exit code, passed / failed counts) and the hash
# of the working tree (tracked and untracked files) before and after: a gate
# result is valid only when they match. The hash is computed in a temporary
# Git index; the repository's index is never modified.
#
# One gate runs at a time on a host: a gate holds the lock file
# GATE_LOCK (default /tmp/deltaforge-gate.lock) for its whole run, and a
# second gate waits for it (GATE_LOCK_WAIT=<seconds> bounds the wait; 0
# fails at once). --check and GATE_QUICK_LIST=1 take no lock.
#
# Results go to $GATE_DIR/<label> (default target/gate/<label>); the label is
# a plain name, and an existing directory there is replaced only if a gate
# wrote it. The gate stops if less than GATE_MIN_FREE_GB (default 4) is free
# on the build disk, and a suite is not started (it fails) below that.
#
# Disk: a gate builds each tree once, so it builds without incremental
# compilation (CARGO_INCREMENTAL=0; the next incremental build of the
# workspace crates recompiles them once). A suite that passes has its test
# binary deleted after its run; a failing suite keeps it. No other build
# output is deleted.
#
# Containers: every container of a run - the PostgreSQL the gate starts for
# the `serial-pg` suites and every test container (started through
# `gate_ownership::GateOwned`) - carries the run's labels
# `deltaforge.gate.run=<run id>` and `deltaforge.gate.owner=<host>:<boot
# id>:<pid>:<start time>` of the gate process. On every exit - success,
# failure, a shell error, INT/TERM/HUP - the gate stops and waits for every
# process it started, then removes exactly its own run's containers with
# their anonymous volumes, and volumes carrying its run label (a SIGKILLed
# gate cannot: the next gate reaps its run as stale). At start it also removes the resources of earlier
# runs whose owner is provably gone (same host; another boot, or no process
# with that pid and start time); a run of another host, of a live owner, or
# without a readable owner is never touched. A test container created during
# the run without the labels fails the gate (`unowned-containers`); it is
# reported, not removed. Linux only (/proc).
#
# For testing the gate itself (scripts/gate-selftest.sh): GATE_MANIFEST
# overrides the manifest, GATE_ONLY_SUITES=1 skips the static checks and the
# workspace tests, and GATE_SELFTEST_BLOCK=<file> first runs a step that
# blocks until interrupted.
set -u
ROOT=$(git rev-parse --show-toplevel)
cd "$ROOT"
MANIFEST=${GATE_MANIFEST:-$ROOT/scripts/gate-suites.txt}
VENDOR_MANIFEST=${GATE_VENDOR_MANIFEST:-$ROOT/scripts/vendor-crates.txt}

die() {
  echo "gate: $*" >&2
  exit 2
}

# Every crates/<crate>/tests/<name>.rs listed exactly once; no stale entries;
# every exclusion gives a reason; a `workspace` suite has no ignored test (the
# workspace step would silently skip it). An image-tag variant
# `<crate>/<name>@<tag>` (the same file, run with DF_IMAGE_TAG=<tag>) is an
# extra entry of a listed file, each variant once.
check_manifest() {
  local ok=0 f name listed variants
  listed=$(grep -Ev '^\s*(#|$)' "$MANIFEST" | awk '{print $2}' | grep -Ev '/lib(-[a-z0-9-]+)?$' | grep -v '@' | sort)
  variants=$(grep -Ev '^\s*(#|$)' "$MANIFEST" | awk '{print $2}' | grep '@' | sort)
  for name in $(uniq -d <<<"$variants"); do
    echo "manifest: $name is listed more than once"
    ok=1
  done
  for name in $variants; do
    grep -qx "${name%@*}" <<<"$listed" ||
      { echo "manifest: variant $name has no base entry ${name%@*}"; ok=1; }
    [[ ${name#*@} =~ ^[A-Za-z0-9._-]+$ ]] ||
      { echo "manifest: variant $name has a malformed tag"; ok=1; }
  done
  for f in crates/*/tests/*.rs; do
    name="$(basename "$(dirname "$(dirname "$f")")")/$(basename "$f" .rs)"
    case $(grep -cx "$name" <<<"$listed") in
      1) ;;
      0) echo "manifest: $name is not classified in $MANIFEST"; ok=1 ;;
      *) echo "manifest: $name is listed more than once"; ok=1 ;;
    esac
  done
  for name in $listed; do
    [ -f "crates/${name%%/*}/tests/${name#*/}.rs" ] ||
      { echo "manifest: $name has no test file"; ok=1; }
  done
  while read -r name; do
    echo "manifest: excluded $name gives no reason"
    ok=1
  done < <(grep -E '^excluded[[:space:]]' "$MANIFEST" | awk 'NF < 3 {print $2}')
  while read -r lane name; do
    echo "manifest: $name has unknown lane $lane"
    ok=1
  done < <(grep -Ev '^\s*(#|$)' "$MANIFEST" |
    awk '$1 !~ /^(serial-pg|serial|parallel|release|workspace|excluded)$/ {print $1, $2}')
  while read -r name; do
    if grep -q '#\[ignore' "crates/${name%%/*}/tests/${name#*/}.rs" 2>/dev/null; then
      echo "manifest: $name has ignored tests; classify it as a gated lane, not workspace"
      ok=1
    fi
  done < <(grep -E '^workspace[[:space:]]' "$MANIFEST" | awk '{print $2}')
  check_vendor_manifest || ok=1
  return $ok
}

# Every vendored crate the workspace patches in is listed in the vendor
# manifest; every listed crate has a manifest and a known level; every extra
# command belongs to a listed crate; every `patched` file exists in a `warn`
# crate, and every source file a `warn` crate's DELTAFORGE-PATCH.md names is
# listed as `patched`.
check_vendor_manifest() {
  local ok=0 dir kind level listed warn f
  listed=$(awk '$1 == "crate" {print $2}' "$VENDOR_MANIFEST" | sort)
  warn=$(awk '$1 == "crate" && ($3 == "warn" || $3 == "lib") {print $2}' "$VENDOR_MANIFEST")
  for dir in $(sed -n '/^\[patch\./,/^\[/p' Cargo.toml |
    grep -o 'path *= *"vendor/[^"]*"' | sed 's/.*"\(.*\)"/\1/'); do
    grep -qx "$dir" <<<"$listed" ||
      { echo "vendor: patched crate $dir is not listed in $VENDOR_MANIFEST"; ok=1; }
  done
  while read -r kind dir level; do
    case $kind in
      crate)
        [ -f "$dir/Cargo.toml" ] || { echo "vendor: $dir has no Cargo.toml"; ok=1; }
        case $level in
          strict | warn | lib) ;;
          *) echo "vendor: $dir has unknown level '$level'"; ok=1 ;;
        esac
        ;;
      extra)
        grep -qx "$dir" <<<"$listed" ||
          { echo "vendor: extra command for unlisted crate $dir"; ok=1; }
        ;;
      patched)
        grep -qx "$dir" <<<"$warn" ||
          { echo "vendor: patched file for $dir, which is not a warn or lib crate"; ok=1; }
        [ -f "$dir/$level" ] || { echo "vendor: patched file $dir/$level does not exist"; ok=1; }
        ;;
      *) echo "vendor: unknown entry '$kind'"; ok=1 ;;
    esac
  done < <(grep -Ev '^\s*(#|$)' "$VENDOR_MANIFEST")
  for dir in $warn; do
    for f in $(grep -o '`src/[^`]*\.rs`' "$dir/DELTAFORGE-PATCH.md" 2>/dev/null | tr -d '`' | sort -u); do
      awk -v d="$dir" -v f="$f" '$1 == "patched" && $2 == d && $3 == f {found = 1} END {exit !found}' \
        "$VENDOR_MANIFEST" ||
        { echo "vendor: $dir/$f is named in its DELTAFORGE-PATCH.md but not listed as patched"; ok=1; }
    done
  done
  return $ok
}

if [ "${1:-}" = "--check" ]; then
  check_manifest && echo "manifest: every integration test file is classified"
  exit $?
fi
check_manifest || exit 2

TIER=core
if [ "${1:-}" = "--release" ]; then
  TIER=release
  shift
elif [ "${1:-}" = "--quick" ]; then
  TIER=quick
  shift
fi

# The quick tier's suite selection: an extended regular expression over the
# manifest names, built from the files changed against the merge base with
# origin/main (committed or not) and the rules of scripts/gate-quick.txt.
# A file without a rule falls back to the core tier.
QUICK_RE=""
QUICK_VENDOR=0
if [ "$TIER" = quick ]; then
  QUICK_RULES=${GATE_QUICK_RULES:-$ROOT/scripts/gate-quick.txt}
  base=${GATE_QUICK_BASE:-$(git merge-base HEAD origin/main)} || die "no merge base with origin/main"
  parts=()
  # quick_match FILE: add the suites of FILE's rules to `parts`; fails
  # when FILE has no rule.
  quick_match() {
    local f=$1 matched=0 pre suites name
    case $f in
      vendor/*) QUICK_VENDOR=1; matched=1 ;;
    esac
    # A manifest change that only adds `workspace` entries (or comments and
    # blank lines) selects nothing: the workspace step runs those tests
    # anyway. Any other manifest change can move a suite, so it has no rule.
    if [ "$f" = scripts/gate-suites.txt ] &&
      ! git diff -U0 "$base" -- "$f" | grep -E '^[-+]' | grep -Ev '^(\+\+\+|---) ' |
        grep -Evq '^\+(workspace[[:space:]]|[[:space:]]*(#|$))'; then
      matched=1
    fi
    if [[ $f =~ ^crates/([^/]+)/tests/([^/]+)\.rs$ ]]; then
      name="${BASH_REMATCH[1]}/${BASH_REMATCH[2]}"
      if grep -Eq "^(serial-pg|serial|parallel)[[:space:]]+$name[[:space:]]" "$MANIFEST"; then
        parts+=("^$name\$")
        matched=1
      elif [[ $name != *common* ]] &&
        grep -Eq "^(workspace|excluded|release)[[:space:]]+$name([[:space:]]|$)" "$MANIFEST"; then
        matched=1
      fi
    fi
    while read -r pre suites; do
      if [[ $f =~ $pre ]]; then
        matched=1
        [ "$suites" = - ] || parts+=("$suites")
      fi
    done < <(grep -Ev '^\s*(#|$)' "$QUICK_RULES")
    [ "$matched" = 1 ]
  }
  # lock_packages REV: one line per registry or git package of Cargo.lock
  # at REV (the working tree when REV is empty): name, version, source and
  # checksum. Workspace crates have no source; their own Cargo.toml rules
  # cover them.
  lock_packages() {
    { if [ -n "$1" ]; then git show "$1:Cargo.lock"; else cat Cargo.lock; fi; } |
      awk '/^\[\[package\]\]/ { if (src != "") print n, v, src, sum; n = v = src = sum = "" }
           /^name = /     { n = $3 }
           /^version = /  { v = $3 }
           /^source = /   { src = $3 }
           /^checksum = / { sum = $3 }
           END { if (src != "") print n, v, src, sum }' | tr -d '"' | sort -u
  }
  # quick_lock: the suites of a Cargo.lock change. A package that is only
  # added needs none: the Cargo.toml that added it has its own rule. A
  # package that changed (another version, source or checksum of a name the
  # base has) selects the rules of every workspace crate that depends on it
  # (`cargo tree -i`), as if that crate's Cargo.toml changed. A removed
  # package left through another change (a Cargo.toml, or a package that
  # changed). Fails when the lock cannot be read or a dependent has no rule.
  quick_lock() {
    local old new pkg crates c
    old=$(lock_packages "$base") && new=$(lock_packages "") || return 1
    [ -n "$new" ] || return 1
    local old_names
    old_names=$(awk '{print $1}' <<< "$old" | sort -u)
    while read -r pkg; do
      [ -n "$pkg" ] || continue
      set -- $pkg
      grep -qxF -- "$1" <<< "$old_names" || continue
      crates=$(cargo tree --offline --workspace --target all -i "$1@$2" -e normal,build,dev \
        --prefix none 2>/dev/null) || return 1
      while read -r c; do
        quick_match "$c" || {
          echo "gate: quick: $c (depends on $1 $2) has no rule in $QUICK_RULES" >&2
          return 1
        }
      done < <(sed -n "s#^[^ ]* v[^ ]* (\\($ROOT\\)/\\([^)]*\\))\\( (\\*)\\)\\?\$#\\2/Cargo.toml#p" <<< "$crates" | sort -u)
    done < <(comm -13 <(echo "$old") <(echo "$new"))
  }
  while read -r f; do
    [ -n "$f" ] || continue
    if [ "$f" = Cargo.lock ]; then
      quick_lock && continue
      echo "gate: quick: the Cargo.lock change has no rule; running the core gate" >&2
      TIER=core
      break
    fi
    if ! quick_match "$f"; then
      echo "gate: quick: $f has no rule in $QUICK_RULES; running the core gate" >&2
      TIER=core
      break
    fi
  done < <({ git diff --name-only "$base"; git ls-files --others --exclude-standard; } | sort -u)
  if [ "$TIER" = quick ]; then
    if [ ${#parts[@]} -eq 0 ]; then
      QUICK_RE='^$'
    else
      QUICK_RE=$(IFS='|'; echo "${parts[*]}")
    fi
  fi
  # GATE_QUICK_LIST=1: print the tier and the selected suites, run nothing.
  if [ "${GATE_QUICK_LIST:-}" = 1 ]; then
    echo "tier $TIER"
    if [ "$TIER" = quick ]; then
      awk '$1 ~ /^(serial-pg|serial|parallel)$/ {print $2}' "$MANIFEST" |
        while read -r n; do [[ $n =~ $QUICK_RE ]] && echo "$n"; done
    fi
    exit 0
  fi
fi
LABEL=${1:-$TIER}
[[ $LABEL =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]] ||
  die "invalid label '$LABEL' (letters, digits, '.', '_' and '-'; no path)"
BASE=$(realpath -m -- "${GATE_DIR:-$ROOT/target/gate}")
case "$BASE" in
  / | "$HOME" | "$ROOT") die "refusing gate directory $BASE" ;;
esac
OUT="$BASE/$LABEL"
[ "$(dirname -- "$OUT")" = "$BASE" ] || die "output $OUT is not inside $BASE"

# One gate at a time on a host: suites use fixed ports and measure timing,
# so two gates interfere. The lock is held on fd 9 for the whole run (the
# kernel releases it when the gate exits, also after SIGKILL); a second gate
# waits for it. GATE_LOCK names the lock file (default
# /tmp/deltaforge-gate.lock); GATE_LOCK_WAIT=<seconds> bounds the wait (0:
# fail at once; unset: wait).
LOCK=${GATE_LOCK:-/tmp/deltaforge-gate.lock}
exec 9>>"$LOCK" || die "cannot open the gate lock $LOCK"
if ! flock -n 9; then
  echo "gate: another gate holds $LOCK ($(cat -- "$LOCK.holder" 2>/dev/null || echo "holder unknown")); waiting" >&2
  if [ -n "${GATE_LOCK_WAIT:-}" ]; then
    flock -w "$GATE_LOCK_WAIT" 9 ||
      die "another gate still holds $LOCK after ${GATE_LOCK_WAIT} s"
  else
    flock 9 || die "cannot take the gate lock $LOCK"
  fi
fi
echo "pid $$, label $LABEL, tree $ROOT, since $(date -u +%Y-%m-%dT%H:%M:%SZ)" > "$LOCK.holder"

min_free=${GATE_MIN_FREE_GB:-4}
free_gb=$(df --output=avail -BG -- "$ROOT" | tail -1 | tr -dc 0-9)
[ "$free_gb" -ge "$min_free" ] ||
  die "only ${free_gb} GB free on the build disk (need ${min_free}); free space (for example \`cargo clean\`) or set GATE_MIN_FREE_GB, then rerun"
export min_free ROOT MANIFEST
export CARGO_INCREMENTAL=0

if [ -e "$OUT" ]; then
  [ -f "$OUT/.gate-output" ] ||
    die "$OUT exists and was not written by the gate; refusing to replace it"
  rm -rf -- "$OUT"
fi
mkdir -p -- "$OUT" && touch -- "$OUT/.gate-output"
export OUT

# Hash of the working tree (tracked and untracked, respecting .gitignore),
# built in a throwaway index so the repository's index is never touched.
tree_hash() {
  local idx
  idx=$(mktemp)
  cp -- "$(git rev-parse --git-path index)" "$idx" 2>/dev/null || rm -f -- "$idx"
  GIT_INDEX_FILE=$idx git add -A >/dev/null 2>&1 && GIT_INDEX_FILE=$idx git write-tree
  rm -f -- "$idx"
}

# ---- container ownership (see the header)
RUN_LABEL=deltaforge.gate.run
OWNER_LABEL=deltaforge.gate.owner
[ -r /proc/$$/stat ] && [ -r /proc/sys/kernel/random/boot_id ] ||
  die "needs /proc to identify the owner of its containers (Linux)"
HOST=$(hostname)
BOOT=$(cat /proc/sys/kernel/random/boot_id)
# Field 22 of /proc/<pid>/stat (start time), counted after the `(comm)` field.
start_time() { sed 's/.*) //' "/proc/$1/stat" 2>/dev/null | awk '{print $20}'; }
RUN_ID="deltaforge-gate-$$-$(date +%s)"
OWNER="$HOST:$BOOT:$$:$(start_time $$)"
export RUN_ID
export DELTAFORGE_GATE_RUN=$RUN_ID DELTAFORGE_GATE_OWNER=$OWNER
echo "$RUN_ID" > "$OUT/run-id"

reap_run() { # run id
  docker ps -aq --filter "label=$RUN_LABEL=$1" | xargs -r docker rm -f -v >/dev/null 2>&1
  docker volume ls -q --filter "label=$RUN_LABEL=$1" | xargs -r docker volume rm -f >/dev/null 2>&1
}
# Whether the owner of a run is provably gone. Anything this gate cannot
# prove - another host, a malformed or missing owner - counts as alive.
owner_gone() { # host:boot:pid:start
  local host boot pid st
  IFS=: read -r host boot pid st <<<"$1"
  [ "$host" = "$HOST" ] && [[ $pid =~ ^[0-9]+$ && $st =~ ^[0-9]+$ ]] && [ -n "$boot" ] || return 1
  [ "$boot" != "$BOOT" ] && return 0
  [ "$(start_time "$pid")" != "$st" ]
}
reap_stale() {
  local run owner
  {
    docker ps -a --filter "label=$RUN_LABEL" \
      --format "{{.Label \"$RUN_LABEL\"}} {{.Label \"$OWNER_LABEL\"}}"
    docker volume ls --filter "label=$RUN_LABEL" \
      --format "{{.Label \"$RUN_LABEL\"}} {{.Label \"$OWNER_LABEL\"}}"
  } 2>/dev/null | sort -u | while read -r run owner; do
    [ "$run" != "$RUN_ID" ] && [ -n "$owner" ] && owner_gone "$owner" || continue
    echo "gate: removing the containers of stale run $run (owner $owner)" >&2
    reap_run "$run"
  done
}
cleanup() {
  reap_run "$RUN_ID"
  [ -z "${VENDOR_TMP:-}" ] || rm -rf -- "$VENDOR_TMP"
}
# Stop every descendant (TERM, then KILL after GATE_STOP_SECS, default 30)
# and wait for it, so no suite creates a container after the cleanup.
descendants() { # (excluding the subshell listing them)
  local p
  for p in $(pgrep -P "$1"); do
    [ "$p" = "$BASHPID" ] && continue
    descendants "$p"
    echo "$p"
  done
}
stop_children() {
  local ps i
  ps=$(descendants $$)
  [ -n "$ps" ] || return 0
  kill -TERM $ps 2>/dev/null
  for i in $(seq "${GATE_STOP_SECS:-30}"); do
    ps=$(descendants $$)
    [ -n "$ps" ] || break
    sleep 1
  done
  ps=$(descendants $$)
  [ -n "$ps" ] && kill -KILL $ps 2>/dev/null
  wait 2>/dev/null
}
# Every exit - success, failure, a shell error, INT/TERM/HUP - runs one
# handler: stop and wait for every descendant, then remove this run's
# resources, then exit with the status the gate was leaving with (130 when
# interrupted). Signals are ignored while it runs, so it runs once. SIGKILL
# cannot be handled: its containers are reaped as stale by the next gate.
finish() { # status
  trap '' INT TERM HUP
  trap - EXIT
  stop_children
  cleanup
  exit "$1"
}
trap 'finish $?' EXIT
trap 'echo "gate: interrupted" >&2; finish 130' INT TERM HUP
reap_stale

echo "tier $TIER" > "$OUT/summary"
echo "tree before $(tree_hash)" | tee -a "$OUT/summary"
start=$(date +%s)
started_at=$(date -u +%Y-%m-%dT%H:%M:%S)
# Each summary line ends with the step's start (seconds after the gate's
# start) and its duration, so the longest path can be read from it.
export GATE_START=$start

summ() { # name exit-code log [step-start]
  local c t0=${4:-$(date +%s)}
  c=$(grep "^test result" "$3" 2>/dev/null | awk '{p+=$4; f+=$6} END {printf "%d passed, %d failed", p, f}')
  echo "$1 rc=$2 ($c) [+$((t0 - GATE_START)) s, $(($(date +%s) - t0)) s]" >> "$OUT/summary"
}
run() { # name log cmd... (in the background, so a signal is handled at once)
  local name=$1 log=$2 t0 rc
  shift 2
  t0=$(date +%s)
  "$@" > "$log" 2>&1 &
  wait $!
  rc=$?
  summ "$name" "$rc" "$log" "$t0"
}
# One manifest suite: name, then cargo test arguments.
suite() {
  local name=$1
  shift
  local args=("$@")
  case " ${args[*]} " in
    *" -- "*) ;;
    *) args+=(-- --include-ignored --test-threads=1) ;;
  esac
  local log free tag=
  log="$OUT/$(tr / _ <<<"$name").log"
  # `<crate>/<file>@<tag>`: the same test file on another image tag.
  case $name in *@*) tag=${name#*@} ;; esac
  free=$(df --output=avail -BG -- "$ROOT" | tail -1 | tr -dc 0-9)
  if [ "$free" -lt "$min_free" ]; then
    echo "$name rc=1 (not started: ${free} GB free, need ${min_free})" >> "$OUT/summary"
    return
  fi
  if [ -n "$tag" ]; then
    run "$name" "$log" env DF_IMAGE_TAG="$tag" cargo test "${args[@]}"
  else
    run "$name" "$log" cargo test "${args[@]}"
  fi
  # A passed suite's test binary is not needed again: delete it (only a
  # file under this tree's target/, named on the log's `Running` line),
  # unless another entry (an image-tag variant) runs the same file.
  if grep -q "^$name rc=0 " "$OUT/summary" &&
    [ "$(grep -Ev '^\s*(#|$)' "$MANIFEST" | awk '{print $2}' | grep -cE "^${name%@*}(@|$)")" -eq 1 ]; then
    sed -n 's/^ *Running [^ ]* (\(target\/[^)]*\))$/\1/p' "$log" | sort -u |
      while read -r bin; do
        [ -f "$ROOT/$bin" ] && rm -f -- "$ROOT/$bin"
      done
  fi
}
export -f run summ suite

lane() {
  grep -E "^$1[[:space:]]" "$MANIFEST" | awk '{$1=""; print substr($0, 2)}' |
    if [ -n "$QUICK_RE" ]; then
      while read -r name rest; do
        [[ $name =~ $QUICK_RE ]] && echo "$name $rest"
      done
    else
      cat
    fi
}

# Each crate of the vendor manifest, from a copy in a gate-owned temporary
# directory outside the workspace (so it builds against its own manifest),
# with the workspace Cargo.lock and rust-toolchain.toml; every command under
# a hard timeout (GATE_VENDOR_TIMEOUT seconds, default 1800). The directory
# is removed afterwards, and by `cleanup` on any exit.
VENDOR_TMP=""
vendor_step() { # name step target dir cmd...
  local name=$1 step=$2 target=$3 dir=$4
  shift 4
  run "vendor/$name/$step" "$OUT/vendor_${name}_$step.log" \
    timeout "${GATE_VENDOR_TIMEOUT:-1800}" env -C "$dir" CARGO_TARGET_DIR="$target" "$@"
}
vendor_crates() {
  local kind dir level name copy target xdir xname xcmd
  VENDOR_TMP=$(mktemp -d "${TMPDIR:-/tmp}/deltaforge-vendor-gate.XXXXXX")
  while read -r kind dir level; do
    [ "$kind" = crate ] || continue
    name=$(basename "$dir")
    copy="$VENDOR_TMP/$name"
    target="$ROOT/target/vendor-gate/$name"
    # The repo's lock file and toolchain: outside the repo rustup would
    # pick the machine's default toolchain, and another clippy finds
    # other lints.
    cp -a -- "$dir" "$copy" && cp -- Cargo.lock "$copy/Cargo.lock" &&
      cp -- rust-toolchain.toml "$copy/rust-toolchain.toml"
    if [ "$level" = strict ]; then
      vendor_step "$name" fmt "$target" "$copy" cargo fmt -- --check
      vendor_step "$name" clippy "$target" "$copy" cargo clippy --all-targets -- -D warnings
    elif [ "$level" = lib ]; then
      # The library only: the crate's own tests need what the gate cannot
      # build (see the manifest); the workspace tests cover the patch.
      vendor_step "$name" check "$target" "$copy" cargo check
      vendor_step "$name" lint "$target" "$copy" env VENDOR_LINT_LIB=1 \
        "$ROOT/scripts/vendor-lint.sh" "$OUT/vendor_${name}_findings.txt" \
        $(awk -v d="$dir" '$1 == "patched" && $2 == d {print $3}' "$VENDOR_MANIFEST")
      [ ! -s "$OUT/vendor_${name}_findings.txt" ] ||
        echo "vendor/$name/upstream-findings (not failing): $(cat "$OUT/vendor_${name}_findings.txt")" \
          >> "$OUT/summary"
    else
      vendor_step "$name" check "$target" "$copy" cargo check --all-targets
      vendor_step "$name" lint "$target" "$copy" "$ROOT/scripts/vendor-lint.sh" \
        "$OUT/vendor_${name}_findings.txt" \
        $(awk -v d="$dir" '$1 == "patched" && $2 == d {print $3}' "$VENDOR_MANIFEST")
      [ ! -s "$OUT/vendor_${name}_findings.txt" ] ||
        echo "vendor/$name/upstream-findings (not failing): $(cat "$OUT/vendor_${name}_findings.txt")" \
          >> "$OUT/summary"
    fi
    [ "$level" = lib ] || vendor_step "$name" test "$target" "$copy" cargo test
    while read -r xname xcmd; do
      vendor_step "$name" "$xname" "$target-$xname" "$copy" bash -c "$xcmd"
    done < <(awk -v d="$dir" '$1 == "extra" && $2 == d {$1 = ""; $2 = ""; print substr($0, 3)}' \
      "$VENDOR_MANIFEST")
  done < <(grep -Ev '^\s*(#|$)' "$VENDOR_MANIFEST")
  rm -rf -- "$VENDOR_TMP"
  VENDOR_TMP=""
}

# Self-test only: a step that blocks until interrupted (its pid in the file).
if [ -n "${GATE_SELFTEST_BLOCK:-}" ]; then
  run selftest-block "$OUT/selftest-block.log" \
    bash -c 'echo $$ > "$GATE_SELFTEST_BLOCK"; exec sleep 600'
fi

# ---- static checks and workspace tests
if [ "${GATE_ONLY_SUITES:-}" != 1 ]; then
  run fmt "$OUT/fmt.log" cargo fmt --all -- --check
  run clippy "$OUT/clippy.log" cargo clippy --workspace --all-targets -- -D warnings
  run clippy-vault "$OUT/clippy-vault.log" \
    cargo clippy -p sources -p runner -p secrets --features vault --all-targets -- -D warnings
  run workspace "$OUT/workspace.log" cargo test --workspace --no-fail-fast
  if [ "$TIER" != quick ] || [ "$QUICK_VENDOR" = 1 ]; then
    vendor_crates
  fi
  if [ "$TIER" = release ]; then
    run release-images "$OUT/release-images.log" "$ROOT/scripts/release-images.sh"
  fi
fi

# ---- build every gated test binary once
# The suites run concurrently: `parallel`, plus `release` in the release tier.
# The concurrent suites, longest first by the previous run of this gate on
# this host (its summary), so a long suite does not start last; a suite
# without a previous time starts first.
LAST_SUMMARY=$(ls -t "$BASE"/*/summary 2>/dev/null | grep -vxF "$OUT/summary" | head -1)
longest_first() {
  awk -v last="$LAST_SUMMARY" '
    BEGIN {
      if (last != "")
        while ((getline l < last) > 0)
          if (l ~ /^[^ ]+ rc=[0-9]+ .*\[\+[0-9]+ s, [0-9]+ s\]$/) {
            split(l, f, " ")
            d = l
            sub(/.*, /, "", d)
            sub(/ s\]$/, "", d)
            t[f[1]] = d
          }
    }
    { printf "%d\t%s\n", ($1 in t ? t[$1] : 999999), $0 }' |
    sort -t "$(printf '\t')" -k1,1nr -s | cut -f2-
}
concurrent() {
  {
    lane parallel
    if [ "$TIER" = release ]; then lane release; fi
  } | longest_first
}
lane serial-pg >  "$OUT/suites"
lane serial    >> "$OUT/suites"
concurrent     >> "$OUT/suites"
if [ "$TIER" = quick ]; then
  echo "quick: $(wc -l < "$OUT/suites") suites selected (enough to merge an ordinary PR; releases need the core and release gates)" >> "$OUT/summary"
fi
# Build the suites' test binaries before the lanes start: one cargo run per
# set of package and feature arguments, with all its test targets, so cargo
# builds them in parallel (one cargo run per suite built them one by one).
# A build failure is not fatal here: the suite builds and fails on its own.
build_suites() {
  local -A groups=()
  local args rest sel
  while read -r _ args; do
    rest="" sel=""
    set -- ${args%% -- *}
    while [ $# -gt 0 ]; do
      case $1 in
        --test | --bench | --example) sel+="$1 $2"$'\n'; shift 2 ;;
        --lib | --bins | --tests) sel+="$1"$'\n'; shift ;;
        *) rest+=" $1"; shift ;;
      esac
    done
    groups["$rest"]+="$sel"
  done < "$OUT/suites"
  for rest in "${!groups[@]}"; do
    # shellcheck disable=SC2046 # word splitting of the targets is wanted
    cargo test $rest $(sort -u <<<"${groups[$rest]}") --no-run >> "$OUT/build.log" 2>&1 &
    wait $!
  done
}
build_suites

# PostgreSQL for the `serial-pg` suites: this run's own container, on a free
# local port.
serial_lane() {
  local pg="$RUN_ID-pg" port
  if [ -n "$(lane serial-pg)" ]; then
    if docker run -d --name "$pg" --label "$RUN_LABEL=$RUN_ID" --label "$OWNER_LABEL=$OWNER" \
      -e POSTGRES_PASSWORD=pg -p 127.0.0.1::5432 postgres:17 >/dev/null 2>"$OUT/postgres.log"; then
      port=$(docker port "$pg" 5432/tcp | head -1 | sed 's/.*://')
      for _ in $(seq 60); do
        docker exec "$pg" pg_isready -U postgres >/dev/null 2>&1 && break
        sleep 1
      done
      sleep 2
      while read -r name args; do
        DELTAFORGE_IT_PG_DSN="host=127.0.0.1 port=$port user=postgres password=pg dbname=postgres sslmode=disable" \
          suite "$name" $args
      done < <(lane serial-pg)
      docker rm -f -v "$pg" >/dev/null 2>&1
    else
      summ postgres 1 "$OUT/postgres.log"
    fi
  fi
  while read -r name args; do suite "$name" $args; done < <(lane serial)
}

serial_lane &
serial_pid=$!
concurrent | xargs -r -P "${GATE_PARALLEL:-3}" -L 1 bash -c 'suite "$@"' _ &
concurrent_pid=$!
wait $serial_pid
wait $concurrent_pid

# A test container of this run without the ownership labels: a start site
# that bypasses `GateOwned`. Reported (never removed: it may be another run's).
unowned=$(docker ps -a --filter label=org.testcontainers.managed-by=testcontainers \
  --format "{{.ID}} {{.Label \"$RUN_LABEL\"}}" 2>/dev/null | awk 'NF == 1 {print $1}' |
  while read -r id; do
    created=$(docker inspect -f '{{.Created}}' "$id" 2>/dev/null)
    [[ ${created:0:19} > "$started_at" || ${created:0:19} == "$started_at" ]] && echo "$id"
  done | tr '\n' ' ')
if [ -n "$unowned" ]; then
  echo "unowned-containers rc=1 (test containers without the gate labels: $unowned)" >> "$OUT/summary"
fi

echo "tree after $(tree_hash)" >> "$OUT/summary"
echo "elapsed $(( ($(date +%s) - start) / 60 )) min" >> "$OUT/summary"
echo "suites ok: $(grep -c 'rc=0' "$OUT/summary")" >> "$OUT/summary"
grep -v "rc=0" "$OUT/summary" | grep "rc=" | sed 's/^/FAILED /' >> "$OUT/summary"
grep -E "^excluded" "$MANIFEST" | awk '{print "not gated: " $2}' >> "$OUT/summary"
if [ "$TIER" = core ]; then
  grep -E "^release" "$MANIFEST" | awk '{print "release tier only: " $2}' >> "$OUT/summary"
fi
if [ "$TIER" = quick ]; then
  echo "quick: suites not selected are not run" >> "$OUT/summary"
fi
cat "$OUT/summary"
! grep -q "^FAILED" "$OUT/summary"
