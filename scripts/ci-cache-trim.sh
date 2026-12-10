#!/bin/sh
# ci-cache-trim.sh START DIR...: delete every regular file under each DIR that
# was last modified before START (seconds since the epoch, taken before the
# job restored the cache), so a saved Actions cache holds only what this job
# used or wrote (#2182, ruling 1906: the cache classes under the 10 GB limit).
#
# Go's build cache and golangci-lint's cache mark an entry they use by setting
# its mtime to now (when the mark is over an hour old), and a restored entry
# keeps the mtime it was saved with, so an entry left before START was neither
# used nor written by this job. Runs in the toolchain image as the stages'
# uid, which owns the files; POSIX sh and find, BusyBox included.
set -eu

if [ "$#" -lt 2 ]; then
  echo "usage: ci-cache-trim.sh START DIR..." >&2
  exit 2
fi
start=$1
shift
case $start in
  '' | *[!0-9]*)
    echo "ci-cache-trim: START must be whole seconds since the epoch: $start" >&2
    exit 2
    ;;
esac
now=$(date +%s)
if [ "$start" -gt "$now" ]; then
  echo "ci-cache-trim: START $start is after now ($now)" >&2
  exit 2
fi
# A file older than mins minutes was last modified before START: mins*60 is
# more than now - START.
mins=$(((now - start) / 60 + 1))

for dir in "$@"; do
  if [ ! -d "$dir" ]; then
    echo "ci-cache-trim: $dir is not a directory, skipped" >&2
    continue
  fi
  before=$(du -sk "$dir" 2>/dev/null | cut -f1) || before=?
  find "$dir" -type f -mmin "+$mins" -exec rm -f {} +
  after=$(du -sk "$dir" 2>/dev/null | cut -f1) || after=?
  echo "ci-cache-trim: $dir ${before} KiB -> ${after} KiB"
done
