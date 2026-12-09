#!/usr/bin/env bash
# ci-sweep-volumes.sh removes the Docker volumes go-qrdb CI runs leave
# behind on a self-hosted runner when a job's teardown never ran (runner
# killed, SIGKILL) or failed:
#
#   qrdb-ci-<run>-<attempt>-<leg|soak[-i]>_<vol>    integration compose projects
#   go-qrdb-ci-tc-<run>-<n>-mcast                 scripts/in-toolchain-image.sh
#
# Only dangling volumes with one of those names, created more than
# SWEEP_MIN_AGE ago (default 3h, past the 120-minute job limit, so a live
# run's volumes are never touched), are removed. The go-qrdb-ci-cache-*
# caches, anonymous volumes and other projects' volumes never match.
#
# With --own the current run's project ("$IT_PROJECT"_*) is removed as
# well, whatever its age. A volume still in use is kept and named. The
# sweep prints one line per removed or kept volume and exits 0: a sweep
# never fails a job. Only a CI_DOCKER_TIMEOUT that is not a positive whole
# number of seconds exits 2, before any docker call.
#
#   usage: scripts/ci-sweep-volumes.sh [--own]
set -u

own=0
for a in "$@"; do
  case "$a" in
  --own) own=1 ;;
  *) echo "ci-sweep-volumes: unknown argument: $a (ignored)" >&2 ;;
  esac
done

# age_seconds converts SWEEP_MIN_AGE (<n>[smhd], bare n = seconds).
age_seconds() {
  local v=$1 n unit
  if [[ $v =~ ^([0-9]+)([smhd]?)$ ]]; then
    n=${BASH_REMATCH[1]}
    unit=${BASH_REMATCH[2]}
  else
    echo "ci-sweep-volumes: bad SWEEP_MIN_AGE=$v, using 3h" >&2
    n=3
    unit=h
  fi
  case "$unit" in
  m) echo $((n * 60)) ;;
  h) echo $((n * 3600)) ;;
  d) echo $((n * 86400)) ;;
  *) echo "$n" ;;
  esac
}

min_age=$(age_seconds "${SWEEP_MIN_AGE:-3h}")
now=$(date +%s)
own_project=
if [ "$own" = 1 ] && [ -n "${IT_PROJECT:-}" ]; then
  own_project=$IT_PROJECT
fi

# The soak job runs each iteration as project "$IT_PROJECT-<i>".
# Integration legs are named by their feature (integration-features, one
# feature per job), cluster or standalone; older runs named numbered shards.
stale_re='^(qrdb-ci-[0-9]+-[0-9]+-([0-9]+|[a-z][a-z0-9-]*)_[a-z0-9-]+|go-qrdb-ci-tc-[0-9]+-[0-9]+-mcast)$'

# is_own <name>: the volume belongs to "$IT_PROJECT" or "$IT_PROJECT-<i>".
is_own() {
  [ -n "$own_project" ] || return 1
  local rest
  case "$1" in
  "$own_project"_*) return 0 ;;
  "$own_project"-*) rest=${1#"$own_project"-} ;;
  *) return 1 ;;
  esac
  [[ $rest =~ ^[0-9]+_ ]]
}

# Every docker call runs under timeout (handbook reaper v6): one that does
# not answer within CI_DOCKER_TIMEOUT seconds (default 30) is sent SIGTERM,
# then SIGKILL 5 s later, so a daemon under IO pressure cannot hold the
# job's teardown until the job timeout.
docker_timeout=${CI_DOCKER_TIMEOUT:-30}
if ! [[ $docker_timeout =~ ^[1-9][0-9]*$ ]]; then
  echo "ci-sweep-volumes: CI_DOCKER_TIMEOUT='$docker_timeout' is not a positive whole number of seconds" >&2
  exit 2
fi
dk() { timeout -k 5 "$docker_timeout" docker "$@"; }

# timed_out <rc>: the docker call was cut off by timeout (124, or 137 when
# it ignored SIGTERM and was killed).
timed_out() { [ "$1" = 124 ] || [ "$1" = 137 ]; }

# remove <name> <why>: one rm, one line either way.
remove() {
  local err rc=0
  err=$(dk volume rm "$1" 2>&1 >/dev/null) || rc=$?
  if [ "$rc" = 0 ]; then
    echo "ci-sweep-volumes: removed $1 ($2)"
  elif timed_out "$rc"; then
    echo "ci-sweep-volumes: kept $1: docker did not answer volume rm within ${docker_timeout}s"
  else
    echo "ci-sweep-volumes: kept $1: ${err//$'\n'/ }"
  fi
}

rc=0
list=$(dk volume ls -q -f dangling=true 2>&1) || rc=$?
if [ "$rc" != 0 ]; then
  if timed_out "$rc"; then
    list="docker did not answer volume ls within ${docker_timeout}s"
  fi
  echo "ci-sweep-volumes: cannot list volumes: ${list//$'\n'/ }"
  exit 0
fi

while read -r name; do
  [ -n "$name" ] || continue
  if is_own "$name"; then
    remove "$name" "this run"
    continue
  fi
  [[ $name =~ $stale_re ]] || continue
  rc=0
  created=$(dk volume inspect -f '{{.CreatedAt}}' "$name" 2>/dev/null) || rc=$?
  if [ "$rc" != 0 ]; then
    if timed_out "$rc"; then
      echo "ci-sweep-volumes: kept $name: docker did not answer volume inspect within ${docker_timeout}s"
    fi
    continue
  fi
  created_s=$(date -d "$created" +%s 2>/dev/null) || continue
  if [ $((now - created_s)) -ge "$min_age" ]; then
    remove "$name" "stale"
  fi
done <<< "$list"
exit 0
