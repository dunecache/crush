#!/usr/bin/env bash
# bench-build.sh compares build metrics between two Crush checkouts:
# dependency-graph package counts, cold `go build ./...` time, dialog
# test-binary compile+link time, and binary sizes.
#
# In CI this runs on pull requests (ubuntu-latest) with the base ref
# checked out next to the PR head; see .github/workflows/build.yml.
# The step is informational: timings vary between runners, so the
# workflow marks it continue-on-error and never gates on the numbers.
# Package counts and sizes are exact; times are a single run each.
#
# Environment:
#   BENCH_BASE_DIR        checkout to compare against (required)
#   BENCH_HEAD_DIR        checkout to measure (default: $PWD)
#   BENCH_BASE_SHA        label for the base column (default: git short sha)
#   BENCH_HEAD_SHA        label for the head column (default: git short sha)
#   BENCH_OUT             markdown output path (default: $PWD/benchmark-results.md)
#   BENCH_SKIP_TIMED_BUILDS=1   counts only; skip timed builds (local smoke)
set -euo pipefail

BASE_DIR="${BENCH_BASE_DIR:?BENCH_BASE_DIR is required}"
HEAD_DIR="${BENCH_HEAD_DIR:-$PWD}"
OUT="${BENCH_OUT:-$PWD/benchmark-results.md}"
SKIP_BUILDS="${BENCH_SKIP_TIMED_BUILDS:-0}"

WORK="$(mktemp -d)"
CACHE="${RUNNER_TEMP:-${TMPDIR:-/tmp}}/crush-bench-gocache"
cleanup() { rm -rf "$WORK" "$CACHE"; }
trap cleanup EXIT
export GOCACHE="$CACHE"

fail() { echo "bench-build: $*" >&2; exit 1; }

[ -d "$BASE_DIR" ] || fail "BENCH_BASE_DIR not a directory: $BASE_DIR"
[ -d "$HEAD_DIR" ] || fail "BENCH_HEAD_DIR not a directory: $HEAD_DIR"
base_abs="$(cd "$BASE_DIR" && pwd -P)"
head_abs="$(cd "$HEAD_DIR" && pwd -P)"
[ "$base_abs" != "$head_abs" ] || fail "base and head directories must differ"

short_sha() { git -C "$1" rev-parse --short HEAD 2>/dev/null || echo "?"; }
BASE_SHA="${BENCH_BASE_SHA:-$(short_sha "$BASE_DIR")}"
HEAD_SHA="${BENCH_HEAD_SHA:-$(short_sha "$HEAD_DIR")}"

# run_timed LABEL LOGFILE CMD... — runs CMD with output to LOGFILE, prints
# elapsed seconds (one decimal) on stdout, fails loudly on error.
run_timed() {
  local _label="$1" _log="$2"
  shift 2
  local _start _end _rc=0
  _start="$(date +%s.%N)"
  "$@" >"$_log" 2>&1 || _rc=$?
  _end="$(date +%s.%N)"
  if [ "$_rc" -ne 0 ]; then
    echo "bench-build: $_label failed (exit $_rc): $*" >&2
    tail -n 50 "$_log" >&2 || true
    exit 1
  fi
  awk -v a="$_start" -v b="$_end" 'BEGIN { printf "%.1f", b - a }'
}

count_pkgs() {
  # count_pkgs DIR 'go list args...' — prints the package count.
  local _dir="$1"
  shift
  local _tmp _err _n
  _tmp="$(mktemp "$WORK/list.XXXXXX")"
  _err="$(mktemp "$WORK/listerr.XXXXXX")"
  if ! (cd "$_dir" && go list "$@" >"$_tmp" 2>"$_err"); then
    echo "bench-build: go list failed in $_dir:" >&2
    cat "$_err" >&2
    exit 1
  fi
  _n="$(wc -l <"$_tmp")"
  _n="${_n//[[:space:]]/}"
  echo "$_n"
}

file_size() {
  # file_size PATH — prints bytes, GNU stat with portable fallback.
  stat -c%s "$1" 2>/dev/null || wc -c <"$1" | tr -d '[:space:]'
}

fmt_secs() {
  case "$1" in
    skipped | "") echo "skipped" ;;
    *) echo "${1}s" ;;
  esac

}

fmt_bytes() {
  case "$1" in
    skipped | "" | 0) echo "skipped" ;;
    *)
      awk -v b="$1" 'BEGIN {
        if (b >= 1073741824) printf "%.1f GiB", b / 1073741824
        else if (b >= 1048576) printf "%.1f MiB", b / 1048576
        else if (b >= 1024) printf "%.1f KiB", b / 1024
        else printf "%d B", b
      }'
      ;;
  esac
}

fmt_int() {
  # fmt_int N — thousands separators, or "skipped" for empty/skipped.
  case "$1" in
    skipped | "") echo "skipped" ;;
    *) awk -v n="$1" 'BEGIN { s = sprintf("%d", n); out = ""; while (length(s) > 3) { out = "," substr(s, length(s) - 2) out; s = substr(s, 1, length(s) - 3) } print s out }' ;;
  esac
}

pct_change() {
  # pct_change BASE HEAD — "-26.6%" / "+2.0%", or "-" when not computable.
  if [ -z "${1:-}" ] || [ "${1:-}" = "skipped" ] || [ -z "${2:-}" ] || [ "${2:-}" = "skipped" ]; then
    echo "-"
    return
  fi
  awk -v b="$1" -v h="$2" 'BEGIN {
    if (b == 0) { print "-"; exit }
    d = (h - b) / b * 100
    sign = (d < 0) ? "-" : "+"
    if (d < 0) d = -d
    printf "%s%.1f%%", sign, d
  }'
}

measure() {
  # measure PREFIX DIR — sets PREFIX_PKG_ALL, PREFIX_PKG_BIN,
  # PREFIX_PKG_DIALOG, PREFIX_BUILD_SECS, PREFIX_DIALOG_SECS,
  # PREFIX_DIALOG_SIZE, PREFIX_BIN_SIZE.
  local _prefix="$1" _dir="$2"
  local _log="$WORK/${_prefix}.log"

  # Warm the shared module cache untimed so downloads never land inside
  # a timed build. GOCACHE is wiped below for a genuinely cold compile.
  (cd "$_dir" && go mod download) >"$_log" 2>&1 || {
    echo "bench-build: go mod download failed in $_dir:" >&2
    tail -n 50 "$_log" >&2
    exit 1
  }

  printf -v "${_prefix}_PKG_ALL" '%s' "$(count_pkgs "$_dir" -deps ./...)"
  printf -v "${_prefix}_PKG_BIN" '%s' "$(count_pkgs "$_dir" -deps .)"
  printf -v "${_prefix}_PKG_DIALOG" '%s' "$(count_pkgs "$_dir" -deps -test ./internal/ui/dialog)"

  if [ "$SKIP_BUILDS" = "1" ]; then
    printf -v "${_prefix}_BUILD_SECS" '%s' "skipped"
    printf -v "${_prefix}_DIALOG_SECS" '%s' "skipped"
    printf -v "${_prefix}_DIALOG_SIZE" '%s' "skipped"
    printf -v "${_prefix}_BIN_SIZE" '%s' "skipped"
    return
  fi

  if [ -z "$CACHE" ] || [ "$CACHE" = "/" ]; then
    fail "refusing to wipe GOCACHE=$CACHE"
  fi
  rm -rf "$CACHE"
  mkdir -p "$CACHE"

  local _secs
  _secs="$(cd "$_dir" && run_timed cold-build "$_log" go build ./...)"
  printf -v "${_prefix}_BUILD_SECS" '%s' "$_secs"

  # Same (now warm) cache: this isolates the extra test-only packages
  # plus the link step, identically for both refs.
  _secs="$(cd "$_dir" && run_timed dialog-test "$_log" go test -c -o "$WORK/${_prefix}-dialog.test" ./internal/ui/dialog)"
  printf -v "${_prefix}_DIALOG_SECS" '%s' "$_secs"
  printf -v "${_prefix}_DIALOG_SIZE" '%s' "$(file_size "$WORK/${_prefix}-dialog.test")"

  (cd "$_dir" && go build -o "$WORK/${_prefix}-crush" .) >"$_log" 2>&1 || {
    echo "bench-build: go build . failed in $_dir:" >&2
    tail -n 50 "$_log" >&2
    exit 1
  }
  printf -v "${_prefix}_BIN_SIZE" '%s' "$(file_size "$WORK/${_prefix}-crush")"
}

measure BASE "$BASE_DIR"
measure HEAD "$HEAD_DIR"

{
  echo "### Build benchmark"
  echo
  echo "base \`${BASE_SHA:0:12}\` → head \`${HEAD_SHA:0:12}\` · $(go version | awk '{print $3}') · $(nproc 2>/dev/null || echo '?') cores · $(uname -m)"
  echo
  echo "| Measure | base | head | Change |"
  echo "| --- | ---: | ---: | ---: |"
  echo "| Packages (\`go list -deps ./...\`) | $(fmt_int "$BASE_PKG_ALL") | $(fmt_int "$HEAD_PKG_ALL") | $(pct_change "$BASE_PKG_ALL" "$HEAD_PKG_ALL") |"
  echo "| Packages, binary deps (\`go list -deps .\`) | $(fmt_int "$BASE_PKG_BIN") | $(fmt_int "$HEAD_PKG_BIN") | $(pct_change "$BASE_PKG_BIN" "$HEAD_PKG_BIN") |"
  echo "| Packages, dialog test deps | $(fmt_int "$BASE_PKG_DIALOG") | $(fmt_int "$HEAD_PKG_DIALOG") | $(pct_change "$BASE_PKG_DIALOG" "$HEAD_PKG_DIALOG") |"
  echo "| Cold build (\`go build ./...\`, empty GOCACHE) | $(fmt_secs "$BASE_BUILD_SECS") | $(fmt_secs "$HEAD_BUILD_SECS") | $(pct_change "$BASE_BUILD_SECS" "$HEAD_BUILD_SECS") |"
  echo "| Dialog test compile+link (cache warm from ./...) | $(fmt_secs "$BASE_DIALOG_SECS") | $(fmt_secs "$HEAD_DIALOG_SECS") | $(pct_change "$BASE_DIALOG_SECS" "$HEAD_DIALOG_SECS") |"
  echo "| Dialog test binary size | $(fmt_bytes "$BASE_DIALOG_SIZE") | $(fmt_bytes "$HEAD_DIALOG_SIZE") | $(pct_change "$BASE_DIALOG_SIZE" "$HEAD_DIALOG_SIZE") |"
  echo "| Crush binary size (\`go build .\`) | $(fmt_bytes "$BASE_BIN_SIZE") | $(fmt_bytes "$HEAD_BIN_SIZE") | $(pct_change "$BASE_BIN_SIZE" "$HEAD_BIN_SIZE") |"
  echo
  echo "Single run per configuration — treat timings as indicative, package counts and sizes as exact. Module cache pre-warmed with \`go mod download\` so downloads are excluded from timings."
} | tee "$OUT"

if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
  tee -a "$GITHUB_STEP_SUMMARY" <"$OUT" >/dev/null
fi
