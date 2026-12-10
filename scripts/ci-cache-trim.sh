#!/usr/bin/env bash
# CUSTOMIZE (go-qrdb, #2182): trims a hosted runner's restored Go caches to
# what this job used, just before actions/cache/save writes them.
#
# usage: scripts/ci-cache-trim.sh DIR [CLASS]
#
# The Go build cache, and golangci-lint's (a copy of cmd/go's), touch a
# cache file's mtime when a run reads it and the mtime is over an hour old.
# A restored entry keeps the mtime of the nightly that saved it (tar keeps
# mtimes), a day before tonight's (ci.yml has one schedule a day). So a file
# older than the hosted job limit (6 h) plus that hour was neither written
# nor read by this job, and is deleted: the saved entry is this job's
# working set, not every package an earlier night built (Go's own trim keeps
# an unused entry 5 days, so without this each nightly entry carried up to
# five nights of stale objects and grew past the 10 GB repository limit).
#
# The stages write as their own uid (scripts/in-toolchain-image.sh), so where
# the runner's user cannot delete a file the delete is retried as root with
# sudo, which a hosted runner grants; ci.yml runs this only on a hosted
# runner, before a save. A failure only warns: the save is then larger, never
# missing. It prints the size before and after, and adds it to the step
# summary, so each class's size is in the nightly run.
set -uo pipefail

dir=${1:-}
class=${2:-${dir##*/}}
if [ -z "$dir" ]; then
  echo "usage: ci-cache-trim.sh DIR [CLASS]" >&2
  exit 2
fi
minutes=${CI_CACHE_TRIM_MINUTES:-420}
case $minutes in
  '' | *[!0-9]*)
    echo "ci-cache-trim: CI_CACHE_TRIM_MINUTES must be a whole number of minutes: $minutes" >&2
    exit 2
    ;;
esac
if [ ! -d "$dir" ]; then
  echo "::notice::ci-cache-trim: $class: no $dir to trim"
  exit 0
fi

# kib DIR: its size in KiB, or empty when du prints none.
kib() {
  local out
  out=$(du -sk -- "$1" 2>/dev/null)
  printf '%s' "${out%%[[:space:]]*}"
}
# gb KIB: KiB as GB with two decimals (1 GB = 10^9 bytes, as the cache API counts).
gb() {
  local h=$(($1 * 1024 / 10000000))
  printf '%d.%02d' $((h / 100)) $((h % 100))
}

before=$(kib "$dir")
if ! find "$dir" -type f -mmin "+$minutes" -delete 2>/dev/null; then
  if ! command -v sudo >/dev/null 2>&1 || ! sudo -n find "$dir" -type f -mmin "+$minutes" -delete; then
    echo "::warning::ci-cache-trim: $class: could not delete every file older than $minutes minutes under $dir; the saved entry keeps them"
  fi
fi
after=$(kib "$dir")

for n in "$before" "$after"; do
  case $n in
    '' | *[!0-9]*)
      echo "::warning::ci-cache-trim: $class: du could not measure $dir"
      exit 0
      ;;
  esac
done
line="$class: $(gb "$before") GB restored and built, $(gb "$after") GB saved (files unused for $minutes minutes deleted)"
echo "ci-cache-trim: $line"
if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
  echo "Go cache $line" >>"$GITHUB_STEP_SUMMARY"
fi
exit 0
