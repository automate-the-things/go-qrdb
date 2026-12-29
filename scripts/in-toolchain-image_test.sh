#!/usr/bin/env bash
# Tests for scripts/in-toolchain-image.sh (#1264): no container it starts can
# outlive its stage. A stub `docker` on PATH records every call; `docker rm`
# ends a running `docker logs -f`, as the daemon does when it removes the
# container, and STUB_BLOCK makes the stub stop at the configurator or the
# log stream and say so on a FIFO, so a test signals the script there without
# guessing at timing. `docker info` answers STUB_NCPU (exit STUB_NCPU_RC), the
# daemon CPU count the stage's CPU bound is capped at.
#
#   usage: scripts/in-toolchain-image_test.sh   (also: make test-in-toolchain-image)
set -eu

here=$(cd "$(dirname "$0")" && pwd)
pass=0
fail=0
ok() { pass=$((pass + 1)); printf 'ok   %s\n' "$1"; }
bad() { fail=$((fail + 1)); printf 'FAIL %s\n' "$1"; }

D=$(mktemp -d)
trap 'rm -rf "$D"' EXIT
# The registry's outage marker goes to the job's temporary directory: here
# the stub's state, so reset clears it between cases.
export RUNNER_TEMP="$D/state"
mkdir -p "$D/bin" "$D/src"
echo x > "$D/src/file"

cat > "$D/bin/docker" <<'STUB'
#!/usr/bin/env bash
set -eu
s=$STUB_STATE
printf '%s\n' "$*" >> "$s/calls"
case $1 in
  create) printf '%s' "${*: -1}" > "$s/stage-cmd" ;;
  cp)
    # A copy out of the stage (<name>:/src/<path> <dest>) writes <dest>,
    # unless STUB_NO_PRODUCT says the stage left nothing there.
    case $2 in
      *:/src/*) if [ -n "${STUB_NO_PRODUCT:-}" ]; then exit 1; fi; echo product > "$3" ;;
      # The source copy: STUB_COPY_HANGS=n, the first n of them never finish.
      *)
        echo copy >> "$s/copies"
        if [ "$(grep -c copy "$s/copies")" -le "${STUB_COPY_HANGS:-0}" ]; then exec sleep 30; fi
        cat > /dev/null
        exit "${STUB_COPY_RC:-0}" ;;
    esac ;;
  info) printf '%s\n' "${STUB_NCPU:-}"; exit "${STUB_NCPU_RC:-0}" ;;
  start) ;;
  run)
    case " $* " in
      *" --name "*)
        echo configured >> "$s/events"
        if [ "${STUB_BLOCK:-}" = config ]; then echo config > "$s/sync"; sleep 0.3; fi
        # STUB_CONFIG_FAILS=n: the first n configurator runs fail as a run
        # whose stage has exited does.
        if [ "$(grep -c configured "$s/events")" -le "${STUB_CONFIG_FAILS:-0}" ]; then exit 125; fi ;;
      *" --cap-add CHOWN "*)
        # The ownership walk: STUB_HELPER_ERR fails it with that message;
        # STUB_HELPER_WALK walks the mounted host directories for real, with
        # an ownership lookup on every entry, as the helper's find does.
        if [ -n "${STUB_HELPER_ERR:-}" ]; then echo "$STUB_HELPER_ERR" >&2; exit 1; fi
        if [ -n "${STUB_HELPER_WALK:-}" ]; then
          srcs=()
          prev=
          for a in "$@"; do
            if [ "$prev" = -v ]; then srcs+=("${a%%:*}"); fi
            prev=$a
          done
          LC_ALL=C find "${srcs[@]}" -mindepth 1 ! -user 65534 -exec stat -c %u {} + >/dev/null
        fi ;;
    esac ;;
  volume) [ "$2" = rm ] && echo "volume:$3" >> "$s/removed" ;;
  logs)
    if [ "${STUB_BLOCK:-}" = logs ]; then
      echo $$ > "$s/logs-pid"
      echo logs > "$s/sync"
      exec sleep 30
    fi
    echo "stage output" ;;
  wait) echo "${STUB_EXIT:-0}" ;;
  rm)
    shift
    for c in "$@"; do case $c in -*) ;; *) echo "$c" >> "$s/removed" ;; esac; done
    if [ -f "$s/logs-pid" ]; then kill "$(cat "$s/logs-pid")" 2>/dev/null || true; fi ;;
  # The registry path (#1609): no image is on the stub's daemon until a pull.
  # STUB_PULL=hit pulls the digest asked for (STUB_PULL_SERVES: another one),
  # whose repo digest `image inspect` then reports; hang stalls, anything
  # else is a miss.
  image)
    case $* in
      *RepoDigests*) [ -f "$s/pulled" ] || exit 1; cat "$s/pulled" ;;
      *) exit 1 ;;
    esac ;;
  pull)
    case ${STUB_PULL:-miss} in
      hit)
        d=${STUB_PULL_SERVES:-${2#*@}}
        printf '%s@%s\n' "${2%@*}" "$d" > "$s/pulled"
        echo "Digest: $d" ;;
      hang) exec sleep 30 ;;
      *) echo 'manifest unknown' >&2; exit 1 ;;
    esac ;;
  tag) ;;
  *) exit 1 ;;
esac
STUB
chmod +x "$D/bin/docker"

reset() {
  rm -rf "$D/state"
  mkdir -p "$D/state"
  mkfifo "$D/state/sync"
}
# run [env...]: the script in the foreground, its status in $rc.
run() {
  rc=0
  (cd "$D/src" && env PATH="$D/bin:$PATH" STUB_STATE="$D/state" CI_CACHE=off CI_IMAGE_IDS="$D/no-ids" \
    IN_IMAGE_CPUS=2 CI_STACK_PREFIX=p- GITHUB_RUN_ID=77 GITHUB_JOB=image "$@" \
    "$here/in-toolchain-image.sh" "${img:-img}" make test) > "$D/out" 2>&1 || rc=$?
}
# signalled <block> <signal>: the script stopped at <block> and sent <signal>;
# its status in $rc. Job control keeps SIGINT deliverable to a background job.
signalled() {
  set -m
  (cd "$D/src" && exec env PATH="$D/bin:$PATH" STUB_STATE="$D/state" CI_CACHE=off CI_IMAGE_IDS="$D/no-ids" \
    IN_IMAGE_CPUS=2 CI_STACK_PREFIX=p- STUB_BLOCK="$1" \
    "$here/in-toolchain-image.sh" img make test) > "$D/out" 2>&1 &
  pid=$!
  set +m
  read -r _ < "$D/state/sync"
  kill -s "$2" "$pid"
  rc=0
  wait "$pid" || rc=$?
}
called() { grep -q -- "$1" "$D/state/calls"; }
removed() { grep -qx -- "$1" "$D/state/removed" 2>/dev/null; }
# both_removed: the stage and its configurator are both removed.
both_removed() {
  local stage
  stage=$(grep -m1 '^create ' "$D/state/calls" | grep -o -- '--name p-tc-[0-9]*-[0-9]*' | cut -d' ' -f2)
  [ -n "$stage" ] && removed "$stage" && removed "$stage-netns"
}

# 1. No container sleeps: the configurator is a one-shot --rm run that joins
# the stage's namespace after the stage has started, and nothing starts a
# holder of its own.
reset
run
if [ "$rc" = 0 ] && called '^run --rm --name p-tc-[0-9]*-[0-9]*-netns ' &&
  called ' --network container:p-tc-' && ! called 'sleep infinity' &&
  ! called '^run -d' && [ "$(grep -n '^start ' "$D/state/calls" | cut -d: -f1)" -lt \
  "$(grep -n -- '-netns ' "$D/state/calls" | cut -d: -f1)" ]; then
  ok "the configurator is a one-shot --rm run after the stage starts"
else bad "the configurator is a one-shot --rm run after the stage starts"; cat "$D/state/calls"; fi

# 2. Both containers carry the job label.
if [ "$(grep -c -- '--label qrdb.ci.job=77-image ' "$D/state/calls")" = 2 ] &&
  called '^create .*--network none '; then
  ok "the stage and the configurator carry qrdb.ci.job"
else bad "the stage and the configurator carry qrdb.ci.job"; cat "$D/state/calls"; fi

# 3. A normal exit removes both, and the stage's status is the script's.
reset
run STUB_EXIT=7
if [ "$rc" = 7 ] && both_removed && grep -q 'stage output' "$D/out"; then
  ok "a normal exit removes both and returns the stage's status"
else bad "a normal exit removes both and returns the stage's status (rc=$rc)"; cat "$D/out"; fi

# 4-6. Each signal on the log stream removes both, at once, with 128+n.
for t in HUP:129 INT:130 TERM:143; do
  reset
  signalled logs "${t%%:*}"
  if [ "$rc" = "${t##*:}" ] && both_removed; then
    ok "SIG${t%%:*} during the stage removes both"
  else bad "SIG${t%%:*} during the stage removes both (rc=$rc)"; cat "$D/out"; fi
done

# 7. A signal while the configurator runs removes both too.
reset
signalled config TERM
if [ "$rc" = 143 ] && both_removed; then
  ok "SIGTERM during the configurator removes both"
else bad "SIGTERM during the configurator removes both (rc=$rc)"; cat "$D/out"; fi

# A source copy the daemon never finishes is cut off and tried once more in a
# new container; the stage runs there, and both containers are removed.
stages() { grep '^create ' "$D/state/calls" | grep -o -- '--name p-tc-[0-9]*-[0-9]*' | cut -d' ' -f2; }
reset
start=$SECONDS
run STUB_COPY_HANGS=1 IN_IMAGE_COPY_WAIT=1 STUB_EXIT=7
first=$(stages | sed -n 1p)
second=$(stages | sed -n 2p)
if [ "$rc" = 7 ] && [ $((SECONDS - start)) -lt 20 ] && [ -n "$second" ] && [ "$first" != "$second" ] &&
  [ "$(stages | wc -l)" = 2 ] && called "^start $second$" && ! called "^start $first$" &&
  called " --network container:$second " && removed "$first" && removed "$second" && removed "$first-netns" &&
  grep -q 'the source copy did not finish within 1 s; trying once more' "$D/out" && grep -q 'stage output' "$D/out"; then
  ok "a hung source copy is tried once more in a new container"
else bad "a hung source copy is tried once more in a new container (rc=$rc)"; cat "$D/out" "$D/state/calls"; fi

# A copy that hangs both times fails by name; no stage starts, none is left.
reset
start=$SECONDS
run STUB_COPY_HANGS=9 IN_IMAGE_COPY_WAIT=1
first=$(stages | sed -n 1p)
second=$(stages | sed -n 2p)
if [ "$rc" = 124 ] && [ $((SECONDS - start)) -lt 20 ] && [ "$(stages | wc -l)" = 2 ] && ! called '^start ' &&
  removed "$first" && removed "$second" && grep -q 'within 1 s twice; the stage was not started' "$D/out"; then
  ok "a source copy that hangs twice fails by name"
else bad "a source copy that hangs twice fails by name (rc=$rc)"; cat "$D/out" "$D/state/calls"; fi

# A copy the daemon refuses is a failure at once, not tried again.
reset
run STUB_COPY_RC=3
if [ "$rc" = 3 ] && [ "$(stages | wc -l)" = 1 ] && ! called '^start ' && both_removed; then
  ok "a refused source copy fails at once"
else bad "a refused source copy fails at once (rc=$rc)"; cat "$D/out"; fi

# The copy's bound is validated before any docker call.
for v in 0 2m; do
  reset
  run IN_IMAGE_COPY_WAIT="$v"
  if [ "$rc" = 2 ] && [ ! -e "$D/state/calls" ] && grep -q 'IN_IMAGE_COPY_WAIT must be a positive integer' "$D/out"; then
    ok "IN_IMAGE_COPY_WAIT=$v is refused"
  else bad "IN_IMAGE_COPY_WAIT=$v is refused (rc=$rc)"; cat "$D/out"; fi
done

# 8. A bridge stage has its own network: no configurator, no multicast wait.
reset
run IN_IMAGE_NETWORK=bridge
if [ "$rc" = 0 ] && ! called '^run ' && ! grep -q 'ip route' "$D/state/stage-cmd"; then
  ok "a bridge stage starts no configurator"
else bad "a bridge stage starts no configurator"; cat "$D/state/calls"; fi

# 9-10. The stage's command waits for the configurator's markers and the
# route, then runs; without them it gives up MULTICAST_WAIT seconds after the
# configurator started. The gate runs here with the marker directory in $D/m
# and an `ip` that shows the route while $D/route exists. The replay sets the
# scratch directory the stage's guard checks, as the stage's container does,
# so it does not depend on the caller's TMPDIR.
mkdir -p "$D/ipbin" "$D/scratch"
printf '#!/bin/sh\n[ -e "%s/route" ] && echo "224.0.0.0/4 scope link"\nexit 0\n' "$D" > "$D/ipbin/ip"
chmod +x "$D/ipbin/ip"
reset
run MULTICAST_WAIT=1
gate=$(cat "$D/state/stage-cmd")
gate=${gate//\/run\/qrdb-mcast/$D/m}
gate=${gate%make test}
# markers <files...>: the marker directory holds exactly <files>.
markers() { rm -rf "$D/m" "$D/route"; mkdir -p "$D/m"; for f in "$@"; do : > "$D/$f"; done; }
markers m/started.1 m/ready.1 route
if (PATH="$D/ipbin:$PATH" TMPDIR="$D/scratch" sh -c "${gate}echo ran") | grep -qx ran; then
  ok "the stage runs once the configurator is ready and the route is there"
else bad "the stage runs once the configurator is ready and the route is there"; echo "$gate"; fi
# The retry has started too, so its MULTICAST_WAIT is the last bound.
markers m/started.1 m/started.2
grc=0
(PATH="$D/ipbin:$PATH" TMPDIR="$D/scratch" sh -c "${gate}echo ran") > "$D/gate" 2>&1 || grc=$?
if [ "$grc" = 1 ] && grep -q 'no multicast route 1 s after the configurator started' "$D/gate" &&
  ! grep -q ran "$D/gate"; then
  ok "the stage gives up without the route"
else bad "the stage gives up without the route (rc=$grc)"; cat "$D/gate"; fi

# 12. The route alone is not the signal: until the configurator writes
# `ready`, the stage waits, and gives up on the same bound (#1275).
markers m/started.1 m/started.2 route
grc=0
(PATH="$D/ipbin:$PATH" TMPDIR="$D/scratch" sh -c "${gate}echo ran") > "$D/gate" 2>&1 || grc=$?
if [ "$grc" = 1 ] && ! grep -q ran "$D/gate"; then
  ok "the stage waits for the ready marker, not only the route"
else bad "the stage waits for the ready marker, not only the route (rc=$grc)"; cat "$D/gate"; fi

# 13. The clock starts when the configurator does: a configurator that starts
# 2 s into the stage, past a 1 s MULTICAST_WAIT, still lets the stage run.
markers
(sleep 2; : > "$D/m/started.1"; : > "$D/route"; : > "$D/m/ready.1") &
helper=$!
if (PATH="$D/ipbin:$PATH" TMPDIR="$D/scratch" sh -c "${gate}echo ran") 2>&1 | grep -qx ran; then
  ok "the clock starts when the configurator starts"
else bad "the clock starts when the configurator starts"; fi
wait "$helper"

# 14. The configurator mounts the marker volume the stage mounts read-only and
# creates labelled, writes `started.1` first and `ready.1` after the route.
stage=$(grep -m1 '^create ' "$D/state/calls" | grep -o -- '--name p-tc-[0-9]*-[0-9]*' | cut -d' ' -f2)
if called "^create .*--mount type=volume,src=$stage-mcast,dst=/run/qrdb-mcast,readonly,volume-label=qrdb.ci.multicast-marker=1 " &&
  called "^run --rm --name $stage-netns .*-v $stage-mcast:/m img sh -c touch /m/started.1 && ip link .*ip route replace 224.0.0.0/4 dev lo && touch /m/ready.1$" &&
  removed "volume:$stage-mcast"; then
  ok "the configurator writes the markers on the stage's marker volume, removed after"
else bad "the configurator writes the markers on the stage's marker volume, removed after"; cat "$D/state/calls"; fi

# 15. A failed configurator is retried once, and the stage then runs.
reset
run STUB_CONFIG_FAILS=1
if [ "$rc" = 0 ] && [ "$(grep -c configured "$D/state/events")" = 2 ] &&
  grep -q 'multicast configurator failed; retrying once' "$D/out" &&
  called 'touch /m/started.1 .*touch /m/ready.1$' && called 'touch /m/started.2 .*touch /m/ready.2$'; then
  ok "a failed configurator is retried once"
else bad "a failed configurator is retried once (rc=$rc)"; cat "$D/out"; fi

# 16. A second failure fails the script, and both containers and the marker
# volume are removed.
reset
run STUB_CONFIG_FAILS=2
if [ "$rc" = 125 ] && [ "$(grep -c configured "$D/state/events")" = 2 ] && both_removed &&
  grep -q '^volume:p-tc-.*-mcast$' "$D/state/removed"; then
  ok "a configurator failing twice fails the script and removes everything"
else bad "a configurator failing twice fails the script and removes everything (rc=$rc)"; cat "$D/out"; fi

# 17. A bridge stage has no marker volume to remove.
reset
run IN_IMAGE_NETWORK=bridge
if ! called 'mcast'; then
  ok "a bridge stage has no marker volume"
else bad "a bridge stage has no marker volume"; cat "$D/state/calls"; fi

# 11. MULTICAST_WAIT is a positive integer.
reset
run MULTICAST_WAIT=0
if [ "$rc" = 2 ] && grep -q 'MULTICAST_WAIT must be' "$D/out"; then
  ok "a bad MULTICAST_WAIT is refused"
else bad "a bad MULTICAST_WAIT is refused (rc=$rc)"; cat "$D/out"; fi

# 18. A configurator that never starts (its launcher died first) ends the
# stage MULTICAST_START_WAIT seconds after the stage started, not never.
reset
run MULTICAST_START_WAIT=1
sgate=$(cat "$D/state/stage-cmd")
sgate=${sgate//\/run\/qrdb-mcast/$D/m}
sgate=${sgate%make test}
markers
grc=0
(PATH="$D/ipbin:$PATH" TMPDIR="$D/scratch" sh -c "${sgate}echo ran") > "$D/gate" 2>&1 || grc=$?
if [ "$grc" = 1 ] && grep -q 'in-toolchain-image: the configurator did not start within 1 s' "$D/gate" &&
  ! grep -q ran "$D/gate"; then
  ok "the stage gives up when the configurator never starts"
else bad "the stage gives up when the configurator never starts (rc=$grc)"; cat "$D/gate"; fi

# 19. `started` then `ready`, within the start bound, still runs the stage.
markers
(sleep 0.3; : > "$D/m/started.1"; : > "$D/route"; : > "$D/m/ready.1") &
helper=$!
if (PATH="$D/ipbin:$PATH" TMPDIR="$D/scratch" sh -c "${sgate}echo ran") 2>&1 | grep -qx ran; then
  ok "a configurator starting within MULTICAST_START_WAIT lets the stage run"
else bad "a configurator starting within MULTICAST_START_WAIT lets the stage run"; fi
wait "$helper"

# 21. A first attempt that wrote `started.1` and then failed does not hold the
# retry to its route clock: the stage waits MULTICAST_START_WAIT afresh for
# `started.2`, so a retry the daemon starts past the first attempt's
# MULTICAST_WAIT still lets the stage run (#1275, Codex review 8934).
reset
run MULTICAST_START_WAIT=3 MULTICAST_WAIT=1
rgate=$(cat "$D/state/stage-cmd")
rgate=${rgate//\/run\/qrdb-mcast/$D/m}
rgate=${rgate%make test}
markers m/started.1
(sleep 2; : > "$D/m/started.2"; : > "$D/route"; : > "$D/m/ready.2") &
helper=$!
if (PATH="$D/ipbin:$PATH" TMPDIR="$D/scratch" sh -c "${rgate}echo ran") 2>&1 | grep -qx ran; then
  ok "a retry started past the first attempt's MULTICAST_WAIT lets the stage run"
else bad "a retry started past the first attempt's MULTICAST_WAIT lets the stage run"; fi
wait "$helper"

# 20. MULTICAST_START_WAIT is a positive integer.
reset
run MULTICAST_START_WAIT=4m
if [ "$rc" = 2 ] && grep -q 'MULTICAST_START_WAIT must be a positive integer: 4m' "$D/out"; then
  ok "a bad MULTICAST_START_WAIT is refused"
else bad "a bad MULTICAST_START_WAIT is refused (rc=$rc)"; cat "$D/out"; fi

# 12-13. The stage's command checks its scratch directory before anything else
# runs: an unset or missing TMPDIR fails it by name with status 2.
reset
run
gate=$(cat "$D/state/stage-cmd")
# scratch_refused <what> <env argv...>: the stage's command, replayed under env
# with <env argv>, exits 2 naming the scratch directory and runs nothing.
scratch_refused() {
  local what=$1 grc=0
  shift
  (PATH="$D/ipbin:$PATH" ROUTE=1 env "$@" sh -c "${gate%make test}echo ran") > "$D/gate" 2>&1 || grc=$?
  if [ "$grc" = 2 ] && grep -q 'scratch directory .* is missing or not writable' "$D/gate" && ! grep -q ran "$D/gate"; then
    ok "a scratch directory that is $what fails the stage"
  else bad "a scratch directory that is $what fails the stage (rc=$grc)"; cat "$D/gate"; fi
}
scratch_refused unset -u TMPDIR
scratch_refused missing TMPDIR="$D/no-such-dir"

# 22. CI_CACHE_DIR bind-mounts its gobuild and golangci directories, creates
# them, mounts no module cache, and gives the cache to the run's uid with a
# CHOWN-only helper after the stage's create; a bridge stage then takes the
# copy of the baked module cache.
reset
rm -rf "$D/cache"
run CI_CACHE=on CI_CACHE_DIR="$D/cache" IN_IMAGE_NETWORK=bridge
create=$(grep -n '^create ' "$D/state/calls" | cut -d: -f1)
chown=$(grep -n '^run --rm --network none --cap-drop ALL --cap-add CHOWN ' "$D/state/calls" | cut -d: -f1)
if [ "$rc" = 0 ] && [ -d "$D/cache/gobuild" ] && [ -d "$D/cache/golangci" ] &&
  called "^create .*-v $D/cache/gobuild:/cache/gobuild .*-v $D/cache/golangci:/cache/golangci " &&
  ! called 'cache-gomod' && ! called '/cache/gomod' &&
  [ -n "$chown" ] && [ "$create" -lt "$chown" ] &&
  called "-v $D/cache/gobuild:/c/gobuild -v $D/cache/golangci:/c/golangci img find /c -mindepth 1 ! -user 10001 -exec chown -h 10001:10001 {} +$" &&
  grep -q 'cp -a /gomodcache/. /home/dev/gomodcache/ && ' "$D/state/stage-cmd"; then
  ok "CI_CACHE_DIR bind-mounts the cache, chowned after the create, with no module cache"
else bad "CI_CACHE_DIR bind-mounts the cache, chowned after the create, with no module cache (rc=$rc)"; cat "$D/state/calls"; fi

# 23. Without CI_CACHE_DIR the caches are the named volumes, one set per
# prefix and trust class (ci-template v1.85.0; `pr` when CI_CACHE_CLASS is
# unset), and a bridge stage writes the gomod volume.
reset
run CI_CACHE=on IN_IMAGE_NETWORK=bridge
if [ "$rc" = 0 ] && called '^create .*-v p-cache-pr-gobuild:/cache/gobuild .*-v p-cache-pr-golangci:/cache/golangci .*-v p-cache-pr-gomod:/cache/gomod ' &&
  called '^create .*--env GOMODCACHE=/cache/gomod ' && ! grep -q 'cp -a /gomodcache' "$D/state/stage-cmd" &&
  called '-v p-cache-pr-gomod:/c/gomod img find /c '; then
  ok "the named-volume cache keeps the gomod volume for a bridge stage"
else bad "the named-volume cache keeps the gomod volume for a bridge stage (rc=$rc)"; cat "$D/state/calls"; fi

# 23a. A main stage mounts main's volumes and no other class's; an unknown
# class is refused before anything runs (ci-template v1.85.0).
reset
run CI_CACHE=on CI_CACHE_CLASS=main
if [ "$rc" = 0 ] && called '^create .*-v p-cache-main-gobuild:/cache/gobuild .*-v p-cache-main-golangci:/cache/golangci ' &&
  ! called 'p-cache-pr-' && ! called 'p-cache-mq-'; then
  ok "a main stage mounts main's named volumes alone"
else bad "a main stage mounts main's named volumes alone (rc=$rc)"; cat "$D/state/calls"; fi
reset
run CI_CACHE=on CI_CACHE_CLASS=release
if [ "$rc" = 2 ] && grep -q 'CI_CACHE_CLASS must be pr, mq or main: release' "$D/out" && [ ! -s "$D/state/calls" ]; then
  ok "an unknown CI_CACHE_CLASS is refused"
else bad "an unknown CI_CACHE_CLASS is refused (rc=$rc)"; cat "$D/out"; fi

# 24. A relative CI_CACHE_DIR is refused before anything runs.
reset
run CI_CACHE=on CI_CACHE_DIR=cache
if [ "$rc" = 2 ] && grep -q 'CI_CACHE_DIR must be an absolute path: cache' "$D/out" && [ ! -s "$D/state/calls" ]; then
  ok "a relative CI_CACHE_DIR is refused"
else bad "a relative CI_CACHE_DIR is refused (rc=$rc)"; cat "$D/out"; fi

# 25. The stage runs in ci.slice unless CI_CGROUP_PARENT names another parent;
# set empty, there is none.
reset
run
if called '^create .*--cgroup-parent ci.slice '; then
  ok "the cgroup parent is ci.slice by default"
else bad "the cgroup parent is ci.slice by default"; cat "$D/state/calls"; fi
reset
run CI_CGROUP_PARENT=/ci/builds
if called '^create .*--cgroup-parent /ci/builds '; then
  ok "CI_CGROUP_PARENT names the cgroup parent"
else bad "CI_CGROUP_PARENT names the cgroup parent"; cat "$D/state/calls"; fi
reset
run CI_CGROUP_PARENT=
if [ "$rc" = 0 ] && called '^create ' && ! grep -q -- '--cgroup-parent' "$D/state/calls"; then
  ok "an empty CI_CGROUP_PARENT passes no --cgroup-parent"
else bad "an empty CI_CGROUP_PARENT passes no --cgroup-parent"; cat "$D/state/calls"; fi
for bad_parent in -x ../ci ci//builds ci/ 'a b'; do
  reset
  run CI_CGROUP_PARENT="$bad_parent"
  if [ "$rc" = 2 ] && grep -q 'CI_CGROUP_PARENT must be a cgroup name or path' "$D/out" && [ ! -s "$D/state/calls" ]; then
    ok "CI_CGROUP_PARENT refuses '$bad_parent'"
  else bad "CI_CGROUP_PARENT refuses '$bad_parent' (rc=$rc)"; cat "$D/out"; fi
done

# 26. --memory and --memory-swap are one size, the swap-free bound, whatever
# the host offers: a cgroup limit, or MemTotal less 2 GiB, or 8g.
reset
run
mem=$(grep -m1 '^create ' "$D/state/calls" | grep -o -- '--memory [0-9]*[mg]\{0,1\} ' | cut -d' ' -f2)
if [ -n "$mem" ] && called "^create .*--memory $mem --memory-swap $mem "; then
  ok "the stage's memory bound is derived and swap-free ($mem)"
else bad "the stage's memory bound is derived and swap-free"; cat "$D/state/calls"; fi

# 27. IN_IMAGE_COPY_OUT copies the named product out of the stage after it
# exits, whatever its status, and the stage's status is still the script's.
reset
rm -rf "$D/src/coverage"
run IN_IMAGE_COPY_OUT=coverage/leg-x.out STUB_EXIT=3
if [ "$rc" = 3 ] && [ "$(cat "$D/src/coverage/leg-x.out" 2>/dev/null)" = product ] &&
  called '^cp p-tc-[0-9]*-[0-9]*:/src/coverage/leg-x.out '; then
  ok "IN_IMAGE_COPY_OUT copies the product out after a failing stage"
else bad "IN_IMAGE_COPY_OUT copies the product out after a failing stage (rc=$rc)"; cat "$D/out" "$D/state/calls"; fi
rm -rf "$D/src/coverage"

# 28. A stage that left no product says so, and keeps its own status.
reset
run IN_IMAGE_COPY_OUT=coverage/leg-x.out STUB_NO_PRODUCT=1
if [ "$rc" = 0 ] && grep -q 'the stage left no coverage/leg-x.out' "$D/out" && [ ! -e "$D/src/coverage/leg-x.out" ]; then
  ok "a missing product is reported"
else bad "a missing product is reported (rc=$rc)"; cat "$D/out"; fi
rm -rf "$D/src/coverage"

# 29. A copy-out path that is absolute or leaves the checkout is refused
# before anything runs.
for bad_path in /etc/passwd ../x coverage/../../x ./x a//b; do
  reset
  run IN_IMAGE_COPY_OUT="$bad_path"
  if [ "$rc" = 2 ] && grep -q "IN_IMAGE_COPY_OUT must be a relative path inside the checkout: $bad_path" "$D/out" &&
    [ ! -s "$D/state/calls" ]; then
    ok "IN_IMAGE_COPY_OUT refuses $bad_path"
  else bad "IN_IMAGE_COPY_OUT refuses $bad_path (rc=$rc)"; cat "$D/out"; fi
done

# 30. The daemon's NCPU caps the stage's CPU bound: a positive integer below
# it lowers --cpus, GOMAXPROCS and GOFLAGS=-p together; empty, 0, malformed or
# failed output leaves the bound as it was.
# cpus_are <case> <want> <env...>: the stage's three CPU values are all <want>.
cpus_are() {
  local what=$1 want=$2
  shift 2
  reset
  run "$@"
  if [ "$rc" = 0 ] && called '^info --format {{.NCPU}}$' &&
    called "^create .*--cpus $want " && called "^create .*--env GOMAXPROCS=$want " &&
    called "^create .*--env GOFLAGS=-p=$want "; then
    ok "CPU bound $want: $what"
  else bad "CPU bound $want: $what (rc=$rc)"; cat "$D/out" "$D/state/calls"; fi
}
cpus_are "host 128, daemon 80" 80 IN_IMAGE_CPUS_MAX=128 IN_IMAGE_CPUS=128 STUB_NCPU=80
cpus_are "requested 4, daemon 80" 4 IN_IMAGE_CPUS=4 STUB_NCPU=80
cpus_are "daemon equal to the bound" 16 IN_IMAGE_CPUS_MAX=128 IN_IMAGE_CPUS=16 STUB_NCPU=16
cpus_are "daemon output empty" 128 IN_IMAGE_CPUS_MAX=128 IN_IMAGE_CPUS=128 STUB_NCPU=
cpus_are "daemon output 0" 128 IN_IMAGE_CPUS_MAX=128 IN_IMAGE_CPUS=128 STUB_NCPU=0
cpus_are "daemon output malformed" 128 IN_IMAGE_CPUS_MAX=128 IN_IMAGE_CPUS=128 STUB_NCPU=abc
cpus_are "docker info fails with no output" 128 IN_IMAGE_CPUS_MAX=128 IN_IMAGE_CPUS=128 STUB_NCPU= STUB_NCPU_RC=1
# An unreachable daemon: the CLI still renders the template (NCPU 0) and exits 1.
cpus_are "docker info fails printing 0" 128 IN_IMAGE_CPUS_MAX=128 IN_IMAGE_CPUS=128 STUB_NCPU=0 STUB_NCPU_RC=1
# A failed lookup that still prints a positive count must not cap: only a zero exit counts.
cpus_are "docker info fails printing 80" 128 IN_IMAGE_CPUS_MAX=128 IN_IMAGE_CPUS=128 STUB_NCPU=80 STUB_NCPU_RC=1

# 30a. IN_IMAGE_CPUS_MAX (default 8) caps the bound before the daemon's NCPU does.
cpus_are "requested 128, default cap" 8 IN_IMAGE_CPUS=128 STUB_NCPU=80
cpus_are "requested 8, default cap" 8 IN_IMAGE_CPUS=8 STUB_NCPU=80
cpus_are "requested 5, cap 3" 3 IN_IMAGE_CPUS=5 IN_IMAGE_CPUS_MAX=3 STUB_NCPU=80
cpus_are "daemon 2 below the cap" 2 IN_IMAGE_CPUS=128 STUB_NCPU=2
for bad_cpus in 0 -1 08 x 1000000; do
  for var in IN_IMAGE_CPUS IN_IMAGE_CPUS_MAX; do
    reset
    run "$var=$bad_cpus"
    if [ "$rc" = 2 ] && grep -q "^$var must be a positive integer from 1 to 999999: $bad_cpus" "$D/out" && [ ! -s "$D/state/calls" ]; then
      ok "$var refuses $bad_cpus"
    else bad "$var refuses $bad_cpus (rc=$rc)"; cat "$D/out"; fi
  done
done

# 31. #1597: the ID scripts/ci-image.sh load verified, not the shared tag,
# reaches every docker create and run: the stage, the configurator and the
# ownership helper.
hex=0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef
rm -rf "$D/ids" "$D/cache"
mkdir -p "$D/ids"
printf 'sha256:%s\n' "$hex" > "$D/ids/img"
reset
run CI_IMAGE_IDS="$D/ids" CI_CACHE=on CI_CACHE_DIR="$D/cache"
if [ "$rc" = 0 ] && called "^create .* sha256:$hex sh -c " &&
  called "^run --rm --name p-tc-[0-9]*-[0-9]*-netns .* sha256:$hex sh -c " &&
  called "^run --rm --network none --cap-drop ALL --cap-add CHOWN .* sha256:$hex find /c " &&
  ! called ' img ' && grep -q "img runs as sha256:$hex" "$D/out"; then
  ok "the verified image ID, not the tag, reaches docker create and run"
else bad "the verified image ID, not the tag, reaches docker create and run (rc=$rc)"; cat "$D/out" "$D/state/calls"; fi

# 32. A record that is not an image ID is refused before anything runs.
printf 'img\n' > "$D/ids/img"
reset
run CI_IMAGE_IDS="$D/ids"
if [ "$rc" = 2 ] && grep -q "records 'img' for img, not an image ID" "$D/out" && [ ! -s "$D/state/calls" ]; then
  ok "a malformed image ID record is refused"
else bad "a malformed image ID record is refused (rc=$rc)"; cat "$D/out"; fi
rm -rf "$D/ids"

# 33. The ownership walk tolerates entries that vanish under it, and fails on
# any other error.
reset
rm -rf "$D/cache"
run CI_CACHE=on CI_CACHE_DIR="$D/cache" STUB_HELPER_ERR="find: /c/gobuild/ab/x-d: No such file or directory"
if [ "$rc" = 0 ] && called '^create '; then
  ok "the ownership walk tolerates vanished entries"
else bad "the ownership walk tolerates vanished entries (rc=$rc)"; cat "$D/out"; fi
reset
rm -rf "$D/cache"
run CI_CACHE=on CI_CACHE_DIR="$D/cache" STUB_HELPER_ERR="chown: /c/gobuild/x: Operation not permitted"
if [ "$rc" != 0 ] && grep -q 'Operation not permitted' "$D/out" && grep -q 'the cache ownership walk failed' "$D/out" &&
  [ ! -e "$D/cache/.owner-ready" ]; then
  ok "the ownership walk fails on any other error"
else bad "the ownership walk fails on any other error (rc=$rc)"; cat "$D/out"; fi

# 34. The walk runs once per generation: it writes .owner-ready, and a later
# stage skips it while every mounted directory is the run's; a directory that
# is not (a restored cache) is walked again.
if [ "$(id -u)" = 0 ]; then owner=10001; else owner=$(id -u); fi
reset
rm -rf "$D/cache"
run CI_CACHE=on CI_CACHE_DIR="$D/cache" IN_IMAGE_UID="$owner"
if [ "$(id -u)" = 0 ]; then chown "$owner" "$D/cache/gobuild" "$D/cache/golangci"; fi
first=$(grep -c -- '--cap-add CHOWN ' "$D/state/calls")
reset
run CI_CACHE=on CI_CACHE_DIR="$D/cache" IN_IMAGE_UID="$owner"
if [ "$first" = 1 ] && [ -e "$D/cache/.owner-ready" ] && [ "$rc" = 0 ] && ! called '--cap-add CHOWN '; then
  ok "a prepared generation skips the ownership walk"
else bad "a prepared generation skips the ownership walk (rc=$rc first=$first)"; cat "$D/state/calls"; fi
reset
run CI_CACHE=on CI_CACHE_DIR="$D/cache" IN_IMAGE_UID=4242
if [ "$rc" = 0 ] && called '--cap-add CHOWN '; then
  ok "a generation not the run's is walked again"
else bad "a generation not the run's is walked again (rc=$rc)"; cat "$D/state/calls"; fi

# 35. A stage launch walks the generation while a concurrent stage's trim
# deletes entries from it, and still starts its command.
rm -rf "$D/cache"
mkdir -p "$D/cache/gobuild" "$D/cache/golangci"
for i in $(seq 1 40); do mkdir -p "$D/cache/gobuild/$i"; for j in $(seq 1 50); do : > "$D/cache/gobuild/$i/$j-d"; done; done
: > "$D/trim-run"
(
  while [ -e "$D/trim-run" ]; do
    for i in $(seq 1 40); do rm -f "$D/cache/gobuild/$i/"*-d; for j in 1 2 3 4 5 6 7 8; do : > "$D/cache/gobuild/$i/$j-d"; done; done
  done
) &
trim=$!
races=0
for _ in 1 2 3 4 5; do
  reset
  rm -f "$D/cache/.owner-ready"
  run CI_CACHE=on CI_CACHE_DIR="$D/cache" STUB_HELPER_WALK=1
  [ "$rc" = 0 ] && called '^start ' || races=$((races + 1))
done
rm -f "$D/trim-run"
wait "$trim"
if [ "$races" = 0 ]; then
  ok "a stage launch survives a concurrent trim of its generation"
else bad "a stage launch survives a concurrent trim of its generation ($races of 5 failed)"; cat "$D/out"; fi

# The CI image registry (#1609): an image not on the daemon is pulled from
# CI_IMAGE_REGISTRY before the stage starts, by the digest its record in
# CI_IMAGE_DIGEST_DIR names, never by tag alone. The registry is a fake value.
reg=registry.test:5000
tcimg=qrdb-toolchain:0123456789abcdef
dig="sha256:$(printf 'd%.0s' $(seq 64))"
rec="$D/records"
rm -rf "$rec"
mkdir -p "$rec"
printf '%s\n' "$dig" > "$rec/qrdb-toolchain_0123456789abcdef"

# Unset: today's path, no image, pull or tag call.
reset
img=$tcimg run
if [ "$rc" = 0 ] && ! called '^image ' && ! called '^pull ' && ! called '^tag ' && ! grep -q 'pulled ' "$D/out"; then
  ok "registry: unset makes no registry call"
else bad "registry: unset makes no registry call (rc=$rc)"; cat "$D/out"; fi

# Hit with a record: pulled by digest, checked, tagged to the local name, one
# line, then the stage runs.
reset
img=$tcimg run CI_IMAGE_REGISTRY="$reg" CI_IMAGE_DIGEST_DIR="$rec" STUB_PULL=hit
if [ "$rc" = 0 ] && called "^pull $reg/qrdb-toolchain@$dig$" && ! called "^pull $reg/$tcimg$" &&
  called "^tag $reg/qrdb-toolchain@$dig $tcimg$" &&
  [ "$(grep -c "^pulled $reg/qrdb-toolchain@$dig$" "$D/out")" = 1 ] && called '^create ' && ! called '^push '; then
  ok "registry: a hit with a record pulls the image by digest before the stage"
else bad "registry: a hit with a record pulls the image by digest before the stage (rc=$rc)"; cat "$D/out"; fi

# Hit without a record: the tag is never trusted; no pull, the stage runs.
reset
img=$tcimg run CI_IMAGE_REGISTRY="$reg" CI_IMAGE_DIGEST_DIR="$D/no-records" STUB_PULL=hit
if [ "$rc" = 0 ] && ! called '^pull ' && ! called '^tag ' && called '^create ' && ! grep -q 'pulled ' "$D/out"; then
  ok "registry: a hit without a record is not pulled"
else bad "registry: a hit without a record is not pulled (rc=$rc)"; cat "$D/out"; fi

# Digest mismatch: the registry serves another digest; it is not tagged, one
# line says so, and the stage runs.
reset
img=$tcimg run CI_IMAGE_REGISTRY="$reg" CI_IMAGE_DIGEST_DIR="$rec" STUB_PULL=hit \
  STUB_PULL_SERVES="sha256:$(printf 'e%.0s' $(seq 64))"
if [ "$rc" = 0 ] && ! called '^tag ' && called '^create ' && ! grep -q '^pulled ' "$D/out" &&
  [ "$(grep -c 'does not match its record' "$D/out")" = 1 ]; then
  ok "registry: a digest mismatch is a miss"
else bad "registry: a digest mismatch is a miss (rc=$rc)"; cat "$D/out"; fi

# Miss: the pull fails silently and the stage runs as without a registry.
reset
img=$tcimg run CI_IMAGE_REGISTRY="$reg" CI_IMAGE_DIGEST_DIR="$rec" STUB_PULL=miss
if [ "$rc" = 0 ] && called "^pull $reg/qrdb-toolchain@$dig$" && ! called '^tag ' && called '^create ' &&
  ! grep -q 'pulled \|manifest unknown' "$D/out"; then
  ok "registry: a miss falls back to today's path"
else bad "registry: a miss falls back to today's path (rc=$rc)"; cat "$D/out"; fi

# Unreachable: a hung registry is cut off by the timeout and the stage runs.
reset
start=$SECONDS
img=$tcimg run CI_IMAGE_REGISTRY="$reg" CI_IMAGE_DIGEST_DIR="$rec" STUB_PULL=hang CI_IMAGE_REGISTRY_TIMEOUT=1
if [ "$rc" = 0 ] && [ $((SECONDS - start)) -lt 20 ] && ! called '^tag ' && called '^create '; then
  ok "registry: a hung registry times out and the stage runs"
else bad "registry: a hung registry times out and the stage runs (rc=$rc)"; cat "$D/out"; fi

# The hung pull spent the job's outage budget: a later call in the same job
# skips the registry at once, never calling docker pull, and the stage runs.
start=$SECONDS
img=$tcimg run CI_IMAGE_REGISTRY="$reg" CI_IMAGE_DIGEST_DIR="$rec" STUB_PULL=hang CI_IMAGE_REGISTRY_TIMEOUT=5
if [ "$rc" = 0 ] && [ $((SECONDS - start)) -lt 5 ] && [ "$(grep -c '^pull ' "$D/state/calls")" = 1 ] &&
  grep -q "registry unavailable, skipped $reg/" "$D/out"; then
  ok "registry: after a timeout the job's later pulls skip the registry"
else bad "registry: after a timeout the job's later pulls skip the registry (rc=$rc)"; cat "$D/out"; fi

printf '\n%d passed, %d failed\n' "$pass" "$fail"
[ "$fail" -eq 0 ]
