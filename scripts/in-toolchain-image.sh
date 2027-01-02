#!/usr/bin/env bash
# in-toolchain-template: v10. Run a command in the toolchain image against a copy of the checkout.
set -euo pipefail

if [ "$#" -lt 2 ]; then
  echo "usage: $0 <image> <command...>" >&2
  exit 2
fi
image=$1
shift
# #1597 (security): scripts/ci-image.sh load verified an image ID and recorded
# it for its tag in the job's own directory. The tag is shared by every commit
# with the same build inputs, so on a shared daemon another job can load other
# bytes under it after the check: every docker create and run below uses the
# recorded ID, never the tag. A tag with no record (a local run) runs as given.
ids=${CI_IMAGE_IDS:-${RUNNER_TEMP:+$RUNNER_TEMP/ci-image-ids}}
if [ -n "$ids" ] && [ -s "$ids/${image//[^A-Za-z0-9._-]/_}" ]; then
  verified=$(<"$ids/${image//[^A-Za-z0-9._-]/_}")
  case $verified in
    sha256:*) ;;
    *) echo "in-toolchain-image: $ids records '$verified' for $image, not an image ID" >&2; exit 2 ;;
  esac
  echo "==> $image runs as $verified, the ID scripts/ci-image.sh load verified" >&2
  image=$verified
fi
network=${IN_IMAGE_NETWORK:-none}
case $network in
  none | bridge) ;;
  *) echo "IN_IMAGE_NETWORK must be none or bridge: $network" >&2; exit 2 ;;
esac

uid=${IN_IMAGE_UID:-10001}
case $uid in
  "" | 0 | *[!0-9]*) echo "IN_IMAGE_UID must be a non-root numeric uid: $uid" >&2; exit 2 ;;
esac
prefix=${CI_STACK_PREFIX:-$(basename "$PWD")-ci-}
name="${prefix}tc-$$-${RANDOM}"
cache=${CI_CACHE:-on}
case $cache in
  on | off) ;;
  *) echo "CI_CACHE must be on or off: $cache" >&2; exit 2 ;;
esac
cache_dir=${CI_CACHE_DIR:-}
case $cache_dir in
  "" | /*) ;;
  *) echo "CI_CACHE_DIR must be an absolute path: $cache_dir" >&2; exit 2 ;;
esac
# ci-template v1.85.0 (the cache trust split): CI_CACHE_CLASS is `main` (a
# push or a schedule on main), `mq` (a merge_group run) or `pr` (everything
# else). The named-volume caches are one set per class, so a pull request
# stage never writes a volume a main or merge queue stage reads; a
# CI_CACHE_DIR cache is scoped by scripts/ci-cache-dir.sh the same way.
class=${CI_CACHE_CLASS:-pr}
case $class in
  pr | mq | main) ;;
  *) echo "CI_CACHE_CLASS must be pr, mq or main: $class" >&2; exit 2 ;;
esac
cpus=${IN_IMAGE_CPUS:-}
if [ -z "$cpus" ]; then
  quota=max period=100000
  if [ -r /sys/fs/cgroup/cpu.max ]; then read -r quota period < /sys/fs/cgroup/cpu.max; fi
  case $quota in
    max | "" | *[!0-9]*) cpus=$(nproc) ;;
    *) cpus=$(((quota + period - 1) / period)) ;;
  esac
fi
require_cpu_count() {
  if ! [[ $2 =~ ^[1-9][0-9]{0,5}$ ]]; then
    echo "$1 must be a positive integer from 1 to 999999: $2" >&2
    exit 2
  fi
}
require_cpu_count IN_IMAGE_CPUS "$cpus"
# A runner with no CPU quota would otherwise give one stage every core.
cpus_max=${IN_IMAGE_CPUS_MAX:-8}
require_cpu_count IN_IMAGE_CPUS_MAX "$cpus_max"
if [ "$cpus" -gt "$cpus_max" ]; then cpus=$cpus_max; fi
memory=${IN_IMAGE_MEMORY:-}
if [ -z "$memory" ]; then
  limit=max
  if [ -r /sys/fs/cgroup/memory.max ]; then read -r limit < /sys/fs/cgroup/memory.max; fi
  case $limit in
    max | "" | *[!0-9]*)
      # No cgroup bound: the host's memory less 2 GiB for the runner and the
      # daemon (a hosted runner VM), 8g when /proc/meminfo cannot say.
      total=$(awk '/^MemTotal:/ { print int($2 / 1024); exit }' /proc/meminfo 2>/dev/null || true)
      case $total in
        "" | *[!0-9]*) memory=8g ;;
        *) if [ "$total" -gt 4096 ]; then memory="$((total - 2048))m"; else memory=8g; fi ;;
      esac ;;
    *) memory=$limit ;;
  esac
fi
if ! [[ $memory =~ ^[1-9][0-9]*[mg]?$ ]]; then
  echo "IN_IMAGE_MEMORY must be a size in bytes, m or g, e.g. 16g: $memory" >&2
  exit 2
fi
scratch=${IN_IMAGE_SCRATCH:-/var/tmp}
case $scratch in
  /*) ;;
  *) echo "IN_IMAGE_SCRATCH must be an absolute path: $scratch" >&2; exit 2 ;;
esac
copy_out=${IN_IMAGE_COPY_OUT:-}
case /$copy_out/ in
  //) ;;
  /[/.]* | *//* | */../* | */./*) echo "IN_IMAGE_COPY_OUT must be a relative path inside the checkout: $copy_out" >&2; exit 2 ;;
esac
# The host's CI slice bounds all stages together; set it empty for no parent.
cgroup_parent=${CI_CGROUP_PARENT-ci.slice}
cgroup_parent_re='^/?[A-Za-z0-9_][A-Za-z0-9_.@:-]*(/[A-Za-z0-9_][A-Za-z0-9_.@:-]*)*$'
if [ -n "$cgroup_parent" ] && ! [[ $cgroup_parent =~ $cgroup_parent_re ]]; then
  echo "CI_CGROUP_PARENT must be a cgroup name or path such as ci.slice or /ci/builds, or empty: $cgroup_parent" >&2
  exit 2
fi
# CUSTOMIZE (go-qrdb) begin: the multicast configurator and the job label.
netns="$name-netns"
mcast="$name-mcast" # CUSTOMIZE (go-qrdb): the configurator's marker volume
job="${GITHUB_RUN_ID:-local}-${GITHUB_JOB:-local}"
# The stage's wait for the multicast route: the configurator's `docker run`
# on an image the daemon holds, never the stage's own run time.
mwait=${MULTICAST_WAIT:-60}
case $mwait in
  "" | 0 | *[!0-9]*) echo "MULTICAST_WAIT must be a positive integer: $mwait" >&2; exit 2 ;;
esac
# The stage's wait for the configurator to start, so a stage whose launcher
# died before the configurator ran does not wait forever. 240 s: in the run
# #1275 records (70401) a loaded shared daemon started no container for over a
# minute, so each of the configurator's two runs (one retry) is allowed two
# minutes to start: 2 x 120 s.
# The copy of the checkout into the stage's container, before it starts. A
# shared daemon can accept the copy and never finish it: without a bound the
# stage never starts and its job ends with no word from its tool. A copy cut
# off here is tried once more, in a new container.
cwait=${IN_IMAGE_COPY_WAIT:-240}
case $cwait in
  "" | 0 | *[!0-9]*) echo "IN_IMAGE_COPY_WAIT must be a positive integer: $cwait" >&2; exit 2 ;;
esac
tries=2 # the configurator's run and its one retry (below)
swait=${MULTICAST_START_WAIT:-240}
case $swait in
  "" | 0 | *[!0-9]*) echo "MULTICAST_START_WAIT must be a positive integer: $swait" >&2; exit 2 ;;
esac
# CUSTOMIZE (go-qrdb) end.
# The daemon refuses --cpus above its own CPU count, and the job container can
# see more CPUs than the daemon that runs the stage (a pooled runner host), so
# the bound is capped at the daemon's NCPU when the daemon reports one. Asked
# only after every input is validated, so a refused input makes no docker call.
#
# CUSTOMIZE (go-qrdb): an image not on the daemon is first pulled from the CI
# image registry the runner names in CI_IMAGE_REGISTRY (#1609,
# scripts/image-registry.sh), by the digest recorded in CI_IMAGE_DIGEST_DIR only.
# No record, a mismatch, a miss or a hung registry falls through to the run as
# before; unset, there is no extra docker call.
if [ -n "${CI_IMAGE_REGISTRY:-}" ] && ! docker image inspect "$image" >/dev/null 2>&1; then
  # shellcheck source=scripts/image-registry.sh
  . "$(dirname "${BASH_SOURCE[0]}")/image-registry.sh"
  ci_registry_pull "$image" || true
fi
if ! daemon_cpus=$(docker info --format '{{.NCPU}}' 2>/dev/null); then daemon_cpus=; fi
case $daemon_cpus in
  "" | 0 | *[!0-9]*) ;;
  *) if [ "$cpus" -gt "$daemon_cpus" ]; then cpus=$daemon_cpus; fi ;;
esac
args=(
  --label "qrdb.ci.job=$job" # CUSTOMIZE (go-qrdb)
  --cpus "$cpus"
  --env GOMAXPROCS="$cpus"
  --env GOFLAGS="-p=$cpus"
  --init
  --cap-drop ALL
  --security-opt no-new-privileges:true
  --pids-limit 16384
  --memory "$memory"
  --memory-swap "$memory"
  --ulimit memlock=67108864:67108864
  --ulimit core=1048576:1048576
  --ulimit nofile=65536:65536
  # CUSTOMIZE (go-qrdb): no tmpfs on /tmp, a 2 GiB /dev/shm, and the network
  # chosen below (see the header).
  --shm-size 2g
  # Go's build and link scratch on its own volume (v4, above).
  -v "$scratch"
  --env TMPDIR="$scratch"
  --env GOTMPDIR="$scratch"
  --user "$uid:$uid"
  --workdir /src
  --env HOME=/tmp
  --env CI="${CI:-}"
)
if [ -n "$cgroup_parent" ]; then
  args+=(--cgroup-parent "$cgroup_parent")
fi
cmd="$*"
modcache=/home/dev/gomodcache # CUSTOMIZE (go-qrdb): the CI_CACHE=off copy (below)
# The cache sources, by mount point: the CI_CACHE_DIR subdirectories or the
# named volumes (v2, above). The chown helper below mounts the same sources.
cache_mounts=()
if [ "$cache" = on ]; then
  if [ -n "$cache_dir" ]; then
    mkdir -p "$cache_dir/gobuild" "$cache_dir/golangci"
    cache_mounts=("$cache_dir/gobuild:/cache/gobuild" "$cache_dir/golangci:/cache/golangci")
  else
    cache_mounts=("${prefix}cache-${class}-gobuild:/cache/gobuild" "${prefix}cache-${class}-golangci:/cache/golangci")
    if [ "$network" = bridge ]; then
      cache_mounts+=("${prefix}cache-${class}-gomod:/cache/gomod")
      modcache=/cache/gomod
    fi
  fi
  for m in "${cache_mounts[@]}"; do args+=(-v "$m"); done
  args+=(--env GOCACHE=/cache/gobuild --env GOLANGCI_LINT_CACHE=/cache/golangci)
fi
if [ "$network" = bridge ]; then
  # CUSTOMIZE (go-qrdb) begin: the baked module cache is read-only to the run's
  # user, and a networked stage writes to its cache: deps-check records the
  # newer versions it finds, govulncheck and trivy fetch what they scan. With
  # the named-volume cache that is the gomod volume, kept across runs;
  # otherwise the run takes a writable copy of the baked cache on the
  # container's own layer, so nothing baked is downloaded twice.
  args+=(--network bridge --env "GOPROXY=${DEVCACHE_GOPROXY:+$DEVCACHE_GOPROXY|}https://proxy.golang.org" --env "GOMODCACHE=$modcache")
  if [ "$modcache" = /home/dev/gomodcache ]; then cmd="cp -a /gomodcache/. $modcache/ && $cmd"; fi
  # CUSTOMIZE (go-qrdb) end.
  # ci-template v1.36: the Trivy database repositories the runner sets (the
  # dev-cache ghcr mirror on the LAN first, the public ones after) travel
  # with the stage, so `make security` and `trivy image` fetch the vulnerability
  # and Java databases from the LAN instead of the internet.
  for v in GOPRIVATE GIT_CONFIG_COUNT GIT_CONFIG_KEY_0 GIT_CONFIG_VALUE_0 \
    TRIVY_DB_REPOSITORY TRIVY_JAVA_DB_REPOSITORY TRIVY_INSECURE; do
    if [ -n "${!v:-}" ]; then args+=(--env "$v"); fi
  done
else
  # CUSTOMIZE (go-qrdb) begin: the stage's own namespace, which the
  # configurator below makes multicast-capable once the stage has started.
  # The marker volume is created with the stage, labelled, so a sweep of a
  # long-lived daemon can tell one a killed launcher left.
  args+=(--network none --mount "type=volume,src=$mcast,dst=/run/qrdb-mcast,readonly,volume-label=qrdb.ci.multicast-marker=1")
  # The gate below, in the stage: n is the configurator attempt it waits for
  # and s its phase, `start` (on MULTICAST_START_WAIT) or `route` (on
  # MULTICAST_WAIT); i counts 0.1 s ticks in the phase (see the header).
  # shellcheck disable=SC2016 # expands in the stage, not here
  gate='m=/run/qrdb-mcast; n=1; s=start; i=0; mready() { for r in "$m"/ready.*; do [ -e "$r" ] && return 0; done; return 1; };'
  gate="$gate"' until mready && ip route show dev lo | grep -q "^224\.0\.0\.0/4"; do'
  gate="$gate"' if [ $n -lt '"$tries"' ] && [ -e "$m/started.$((n + 1))" ]; then n=$((n + 1)); s=route; i=0;'
  gate="$gate"' elif [ $s = start ] && [ -e "$m/started.$n" ]; then s=route; i=0; fi; i=$((i + 1));'
  gate="$gate"' if [ $s = start ] && [ $i -gt '"$((swait * 10))"' ]; then'
  gate="$gate"' echo "in-toolchain-image: the configurator did not start within '"$swait"' s (attempt $n)" >&2; exit 1; fi;'
  gate="$gate"' if [ $s = route ] && [ $i -gt '"$((mwait * 10))"' ]; then if [ $n -ge '"$tries"' ]; then'
  gate="$gate"' echo "in-toolchain-image: no multicast route '"$mwait"' s after the configurator started (attempt $n)" >&2; exit 1; fi;'
  gate="$gate"' n=$((n + 1)); s=start; i=0; fi;'
  cmd="$gate sleep 0.1; done; $cmd"
  # CUSTOMIZE (go-qrdb) end.
fi

stale= # a container whose source copy was cut off
# shellcheck disable=SC2329 # invoked by the EXIT trap below
cleanup() {
  # Bounded: a daemon that does not answer must not hold the job here.
  timeout --foreground -k 10 120 docker rm -f -v "$name" "$netns" ${stale:+"$stale"} >/dev/null 2>&1 || true
  if [ "$network" = none ]; then docker volume rm "$mcast" >/dev/null 2>&1 || true; fi
}
# A signalled script cleans up too: bash runs no EXIT trap on a signal it does
# not trap, and the stage is a sibling on the host's daemon that would run on.
trap cleanup EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

# The scratch directory is checked in the container first (v4), so a missing
# or unwritable one fails the stage here by name, not later as ENOSPC or EACCES.
# shellcheck disable=SC2016 # expands in the container, not here
guard='[ -d "$TMPDIR" ] && [ -w "$TMPDIR" ] || { echo "in-toolchain-image: scratch directory $TMPDIR is missing or not writable" >&2; exit 2; }'
create_stage() { docker create --name "$name" "${args[@]}" "$image" sh -c "$guard; $cmd" >/dev/null; }
create_stage
# DS-3998 (ruling 108): the cache goes to the run's uid only after the create,
# while the stage's container holds the volumes, so a volume removed between a
# chown and the create cannot come back root-owned (run 68164, job 317602:
# "mkdir /cache/gomod/cache: permission denied"). Every entry not already the
# run's is given to it: a CI_CACHE_DIR cache comes back from actions/cache
# owned by the runner's user, and the stage writes into it.
#
# #1597 (reliability): a CI_CACHE_DIR generation is shared by concurrent
# stages, and a stage's Go DiskCache.Trim can delete an entry between find's
# directory read and its ownership lookup. So the walk runs once per
# generation, under the generation's lock: it writes .owner-ready, and a later
# stage skips it while the marker is there and every mounted directory is
# already the run's (a cache restored by actions/cache comes back the runner's,
# and is walked again). A walk that does run tolerates entries that vanish
# under it ("No such file or directory") and fails on any other error.
owner_walk() {
  local m err rc=0
  helper=(docker run --rm --network none --cap-drop ALL --cap-add CHOWN
    --security-opt no-new-privileges:true --user 0:0)
  for m in "${cache_mounts[@]}"; do helper+=(-v "${m%%:*}:/c/${m##*/}"); done
  err=$(mktemp)
  "${helper[@]}" "$image" find /c -mindepth 1 ! -user "$uid" -exec chown -h "$uid:$uid" {} + >/dev/null 2>"$err" || rc=$?
  if [ "$rc" != 0 ] && { [ ! -s "$err" ] || grep -v 'No such file or directory' "$err" >/dev/null; }; then
    cat "$err" >&2
    rm -f "$err"
    echo "in-toolchain-image: the cache ownership walk failed ($rc)" >&2
    return "$rc"
  fi
  rm -f "$err"
}
owner_ready() {
  local m
  [ -f "$cache_dir/.owner-ready" ] || return 1
  for m in "${cache_mounts[@]}"; do
    [ "$(stat -c %u "${m%%:*}")" = "$uid" ] || return 1
  done
}
owner_prepare() {
  owner_ready && return 0
  owner_walk || return
  : >"$cache_dir/.owner-ready"
}
if [ "${#cache_mounts[@]}" -gt 0 ]; then
  if [ -z "$cache_dir" ]; then
    owner_walk
  elif command -v flock >/dev/null 2>&1; then
    (
      exec 8>>"$cache_dir/.owner-lock"
      flock 8
      owner_prepare
    )
  else
    owner_prepare
  fi
fi
# copy_source returns 124 when the copy ran into its bound (137 when it had to
# be killed). --foreground keeps both ends in the script's process group, so a
# signal to the group reaches them.
copy_source() {
  timeout --foreground -k 10 "$cwait" tar -C "$PWD" --owner="$uid" --group="$uid" --numeric-owner -cf - . |
    timeout --foreground -k 10 "$cwait" docker cp -a - "$name:/src"
}
copy_rc=0
copy_source || copy_rc=$?
if [ "$copy_rc" = 124 ] || [ "$copy_rc" = 137 ]; then
  echo "in-toolchain-image: the source copy did not finish within $cwait s; trying once more in a new container" >&2
  # The new container is created before the old one goes, so the cache volumes
  # stay held and keep the owner the walk above gave them.
  stale=$name
  name="${prefix}tc-$$-${RANDOM}"
  create_stage
  timeout --foreground -k 10 60 docker rm -f -v "$stale" >/dev/null 2>&1 || true
  copy_rc=0
  copy_source || copy_rc=$?
  if [ "$copy_rc" = 124 ] || [ "$copy_rc" = 137 ]; then
    echo "in-toolchain-image: the source copy did not finish within $cwait s twice; the stage was not started" >&2
  fi
fi
if [ "$copy_rc" != 0 ]; then exit "$copy_rc"; fi
docker start "$name" >/dev/null
# CUSTOMIZE (go-qrdb) begin: the multicast configurator. It joins the stage's
# namespace, root in it for the two `ip` commands with NET_ADMIN its only
# capability, and exits; --rm has the daemon remove it on that exit, so it
# outlives nothing, whatever kills this script. The stage never holds
# NET_ADMIN. It writes the stage's markers (see the header) on the marker
# volume, numbered by attempt (configure <n>); `ip route replace` makes the
# one retry safe after a run that got as far as the route.
configure() {
  docker run --rm --name "$netns" --label "qrdb.ci.job=$job" \
    --network "container:$name" --read-only --cap-drop ALL --cap-add NET_ADMIN \
    --security-opt no-new-privileges:true --pids-limit 16 --user 0:0 \
    -v "$mcast:/m" "$image" \
    sh -c "touch /m/started.$1 && ip link set lo multicast on && ip route replace 224.0.0.0/4 dev lo && touch /m/ready.$1" >/dev/null
}
if [ "$network" = none ] && ! configure 1; then
  echo "in-toolchain-image: the multicast configurator failed; retrying once" >&2
  docker rm -f "$netns" >/dev/null 2>&1 || true
  configure 2
fi
# CUSTOMIZE (go-qrdb) end.
# The stage's output from its start, its exit status after. The stream runs
# in the background so a signal reaches the traps at once: bash runs a trap
# only after a foreground command returns.
docker logs -f "$name" &
wait "$!" || true
code=$(docker wait "$name")
# The stage's product, copied out whatever its status, before the cleanup
# removes the container. A stage that wrote none says so here and its own
# status says why; the caller's next step finds the file missing.
if [ -n "$copy_out" ]; then
  mkdir -p "$(dirname "$PWD/$copy_out")"
  docker cp "$name:/src/$copy_out" "$PWD/$copy_out" >/dev/null 2>&1 ||
    echo "in-toolchain-image: the stage left no $copy_out" >&2
fi
exit "$code"
