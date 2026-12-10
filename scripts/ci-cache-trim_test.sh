#!/usr/bin/env bash
# Tests for scripts/ci-cache-trim.sh (#2182): a saved Go cache keeps only the
# files the job used or wrote.
set -euo pipefail

here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
trim=$here/ci-cache-trim.sh
D=$(mktemp -d)
trap 'rm -rf "$D"' EXIT

fails=0
pass() { echo "ok   $1"; }
fail() {
  echo "FAIL $1" >&2
  fails=$((fails + 1))
}

now=$(date +%s)
start=$((now - 120))
setup() {
  rm -rf "$D/c"
  mkdir -p "$D/c/gobuild/ab" "$D/c/golangci/cd"
  # Restored from last night's save and never touched: older than START.
  : >"$D/c/gobuild/ab/stale-a"
  : >"$D/c/golangci/cd/stale-d"
  touch -d "@$((now - 86400))" "$D/c/gobuild/ab/stale-a" "$D/c/golangci/cd/stale-d"
  # Restored and used: Go set its mtime to now.
  : >"$D/c/gobuild/ab/used-a"
  touch -d "@$((now - 86400))" "$D/c/gobuild/ab/used-a"
  touch "$D/c/gobuild/ab/used-a"
  # Written by this job.
  : >"$D/c/golangci/cd/new-d"
}

setup
if out=$(sh "$trim" "$start" "$D/c/gobuild" "$D/c/golangci" 2>&1) &&
  [ ! -e "$D/c/gobuild/ab/stale-a" ] && [ ! -e "$D/c/golangci/cd/stale-d" ] &&
  [ -e "$D/c/gobuild/ab/used-a" ] && [ -e "$D/c/golangci/cd/new-d" ]; then
  pass "files left before START are deleted, used and new ones kept"
else
  fail "trim kept a stale file or deleted a used one: $out"
fi

setup
if out=$(sh "$trim" "$start" "$D/c/missing" "$D/c/gobuild" 2>&1) &&
  [ ! -e "$D/c/gobuild/ab/stale-a" ] && [ -e "$D/c/golangci/cd/stale-d" ] &&
  printf '%s' "$out" | grep -q 'missing is not a directory, skipped'; then
  pass "a missing directory is skipped, the others trimmed, nothing else touched"
else
  fail "missing directory: $out"
fi

setup
for bad in "" "12x" "-5" "$((now + 3600))"; do
  rc=0
  sh "$trim" "$bad" "$D/c/gobuild" >/dev/null 2>&1 || rc=$?
  if [ "$rc" = 2 ] && [ -e "$D/c/gobuild/ab/stale-a" ]; then
    pass "START '$bad' is refused with exit 2 and deletes nothing"
  else
    fail "START '$bad' exited $rc or deleted a file"
  fi
done

rc=0
sh "$trim" "$start" >/dev/null 2>&1 || rc=$?
if [ "$rc" = 2 ]; then pass "no directory is a usage error"; else fail "no directory exited $rc"; fi

if [ "$fails" -ne 0 ]; then
  echo "ci-cache-trim_test: $fails failed" >&2
  exit 1
fi
echo "ci-cache-trim_test: all passed"
