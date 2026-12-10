#!/usr/bin/env bash
# Self-test for scripts/ci-cache-trim.sh (#2182): a file the job wrote or
# read is kept, a file older than the window is deleted, a missing directory
# or an undeletable file never fails the job, and the sizes reach the step
# summary.
set -uo pipefail

here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
SH=$here/ci-cache-trim.sh
fail=0
ok() { echo "ok   $1"; }
bad() { echo "FAIL $1"; fail=1; }

tmp=$(mktemp -d)
cleanup() { chmod -R u+w "$tmp" 2>/dev/null; rm -rf "$tmp"; }
trap cleanup EXIT

# run ARGS...: runs the script with a stub sudo that refuses, so no test
# ever deletes as root; out, err and rc hold the result.
nosudo=$tmp/nosudo
mkdir -p "$nosudo"
printf '#!/bin/sh\nexit 1\n' >"$nosudo/sudo"
chmod +x "$nosudo/sudo"
run() {
  out=$(PATH="$nosudo:$PATH" "$@" 2>"$tmp/err")
  rc=$?
  err=$(<"$tmp/err")
}

# --- the window ----------------------------------------------------------------
c=$tmp/rt/ci-cache
mkdir -p "$c/gobuild/0a" "$c/golangci/1b"
echo old >"$c/gobuild/0a/old-a"
echo old >"$c/golangci/1b/old-d"
echo used >"$c/gobuild/0a/used-a"
echo new >"$c/gobuild/0a/new-d"
echo edge >"$c/gobuild/0a/edge-a"
touch -d '-2 days' "$c/gobuild/0a/old-a" "$c/golangci/1b/old-d"
touch -d '-30 minutes' "$c/gobuild/0a/used-a"
touch -d '-6 hours' "$c/gobuild/0a/edge-a"
summary=$tmp/summary
run env GITHUB_STEP_SUMMARY="$summary" bash "$SH" "$c" go-lint
if [ "$rc" = 0 ]; then ok "trim: exit 0"; else bad "trim: exit $rc: $err"; fi
if [ ! -e "$c/gobuild/0a/old-a" ] && [ ! -e "$c/golangci/1b/old-d" ]; then
  ok "trim: files untouched for two days deleted, in both caches"
else
  bad "trim: a two-day-old file survived"
fi
if [ -e "$c/gobuild/0a/used-a" ] && [ -e "$c/gobuild/0a/new-d" ] && [ -e "$c/gobuild/0a/edge-a" ]; then
  ok "trim: files written or read inside the job limit plus an hour kept"
else
  bad "trim: a file inside the window was deleted"
fi
if [ -d "$c/gobuild/0a" ] && [ -d "$c/golangci/1b" ]; then
  ok "trim: directories kept"
else
  bad "trim: a cache directory was deleted"
fi
case $out in
  "ci-cache-trim: go-lint: "*" GB restored and built, "*" GB saved"*) ok "trim: prints the class and both sizes" ;;
  *) bad "trim: printed '$out'" ;;
esac
case $(<"$summary") in
  "Go cache go-lint: "*" GB saved"*) ok "trim: sizes in the step summary" ;;
  *) bad "trim: step summary is '$(<"$summary")'" ;;
esac

# --- a narrower window ----------------------------------------------------------
run env CI_CACHE_TRIM_MINUTES=60 bash "$SH" "$c"
if [ "$rc" = 0 ] && [ ! -e "$c/gobuild/0a/edge-a" ] && [ -e "$c/gobuild/0a/used-a" ]; then
  ok "CI_CACHE_TRIM_MINUTES=60: a six-hour-old file deleted, a half-hour-old one kept"
else
  bad "CI_CACHE_TRIM_MINUTES=60: rc $rc"
fi
case $out in
  "ci-cache-trim: ci-cache: "*) ok "no class: the directory's name" ;;
  *) bad "no class: printed '$out'" ;;
esac

# --- refusals and misses ----------------------------------------------------------
run bash "$SH"
if [ "$rc" = 2 ]; then ok "no directory argument: exit 2"; else bad "no directory argument: exit $rc"; fi
run env CI_CACHE_TRIM_MINUTES=6h bash "$SH" "$c"
if [ "$rc" = 2 ] && [ -e "$c/gobuild/0a/used-a" ]; then
  ok "CI_CACHE_TRIM_MINUTES not a number: exit 2, nothing deleted"
else
  bad "CI_CACHE_TRIM_MINUTES=6h: exit $rc"
fi
run bash "$SH" "$tmp/absent" go-build
if [ "$rc" = 0 ] && [[ $out == *"::notice::"* ]]; then
  ok "missing directory: a notice, exit 0"
else
  bad "missing directory: exit $rc, '$out'"
fi

# --- a file the runner's user cannot delete ---------------------------------------
if [ "$(id -u)" != 0 ]; then
  locked=$tmp/locked
  mkdir -p "$locked/0c"
  echo old >"$locked/0c/old-a"
  touch -d '-2 days' "$locked/0c/old-a"
  chmod a-w "$locked/0c"
  run bash "$SH" "$locked" go-coverage
  if [ "$rc" = 0 ] && [ -e "$locked/0c/old-a" ] && [[ $out == *"::warning::"* ]]; then
    ok "undeletable file, sudo refused: a warning, exit 0, the file kept"
  else
    bad "undeletable file: exit $rc, '$out'"
  fi
  chmod u+w "$locked/0c"
fi

if [ "$fail" != 0 ]; then
  echo "ci-cache-trim_test: FAIL"
  exit 1
fi
echo "ci-cache-trim_test: ok"
