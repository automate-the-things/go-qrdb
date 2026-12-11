#!/bin/sh
#
# Copyright 2026 Jeremy Hahn
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# check-compose-targets.sh: every compose `target:` names a stage in the Dockerfile that service builds.

set -eu

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$ROOT"

# The integration compose files require the run's image names (the Makefile's
# INT_IMAGE and INT_GPU_IMAGE, exported as these) and refuse to render without
# them. `config` builds and runs nothing, so any name renders the same stage
# graph; make supplies the real ones, and these cover a run by hand.
: "${QRDB_INT_IMAGE:=go-qrdb-int:check-compose-targets}"
: "${QRDB_INT_GPU_IMAGE:=go-qrdb-int-gpu:check-compose-targets}"
export QRDB_INT_IMAGE QRDB_INT_GPU_IMAGE

# Every compose file, and the overlays each one is legitimately combined with.
# Overlays are checked in combination because the defect is IN the merge: each
# file alone is consistent, and only the join produces the impossible pairing.
# build/docker/devcontainer/compose.yaml is checked alone, the same as any set
# with no legitimate overlay. Its developer services name stages of the
# Dockerfile beside it: devcontainer, client-build, e2e and benchmark
# `target: dev-deps` (go-qrdb#294 -- see that file for why), devcontainer-gpu
# `target: gpu`. Its CI services (integration, toolchain) build no image of
# their own and name no target.
#
# There is no Dockerfile.gpu any more (go-qrdb#1654): the CUDA image is the
# `gpu` stage of build/docker/devcontainer/Dockerfile, and the GPU overlay
# names `target: gpu` on both services it redirects there. The base file
# builds nothing since #2181 (its services run the integration image make
# tags per run), so the overlay's targets are the only ones in that set and
# none is inherited onto a stage it is not meant for (the #327 defect).
#
# test/integration/api/docker-compose.yml is therefore not listed alone any
# more: with no `build:` it names no target, and an entry that checks nothing
# fails the discovery floor below. It is still rendered under the GPU overlay
# above. check-compose-targets_test.sh case S4 requires it back here the
# moment it builds an image again.
COMPOSE_SETS="
build/docker/devcontainer/compose.yaml
test/integration/api/docker-compose.yml:test/integration/api/docker-compose.gpu.yml
"

fail=0
pairs_checked=0
sets_checked=0

# stages_of DOCKERFILE — prints every named build stage, one per line.
# `FROM x AS name` in any case; buildx matches stage names case-insensitively,
# so the comparison below lowercases both sides.
stages_of() {
    sed -n 's/^[[:space:]]*[Ff][Rr][Oo][Mm][[:space:]].*[[:space:]][Aa][Ss][[:space:]]\{1,\}\([A-Za-z0-9._-]\{1,\}\).*$/\1/p' "$1" \
        | tr '[:upper:]' '[:lower:]'
}

# Ask once whether docker compose works at all (#1609). A runner whose docker
# has no compose plugin, or whose daemon is unreachable, otherwise fails every
# set with "config failed", which blames the compose files for a host fault
# and names no cause. This stays a FAILURE: a scanner that cannot ask compose
# has checked nothing.
if ! compose_err=$(docker compose version 2>&1 >/dev/null); then
    first=$(printf '%s\n' "$compose_err" | sed -n '/[^[:space:]]/{p;q;}')
    echo "FAIL: docker compose is not usable on this host: ${first:-it printed no error}" >&2
    exit 1
fi

# compose's stderr for the set being rendered: shown under its FAIL line, so a
# red run names the cause instead of discarding it.
compose_stderr=$(mktemp)
trap 'rm -f "$compose_stderr"' EXIT

for set in $COMPOSE_SETS; do
    [ -n "$set" ] || continue
    sets_checked=$((sets_checked + 1))

    args=""
    dir=""
    for f in $(echo "$set" | tr ':' ' '); do
        if [ ! -f "$f" ]; then
            echo "FAIL: compose file does not exist: $f" >&2
            echo "      (this list is in $0 and has gone stale)" >&2
            fail=1
            continue 2
        fi
        [ -n "$dir" ] || dir=$(dirname "$f")
        args="$args -f $(basename "$f")"
    done

    # `docker compose config` is what resolves the merge, so it is what gets
    # asked. Parsing the compose files by hand would re-implement the very
    # merge semantics that produced the defect, and would agree with itself
    # rather than with compose.
    #
    # --format json, NOT the default YAML: PyYAML is absent from the CI runner
    # image, and a scanner that needs a pip install to run is a scanner that
    # gets switched off. json is in the standard library everywhere.
    rendered=$( (cd "$dir" && docker compose $args config --format json 2>"$compose_stderr") ) || {
        echo "FAIL: docker compose config failed for [$set]" >&2
        if [ -s "$compose_stderr" ]; then
            sed -n '1,20s/^/      /p' "$compose_stderr" >&2
        else
            echo "      (docker compose printed nothing on stderr)" >&2
        fi
        fail=1
        continue
    }
    if [ -z "$rendered" ]; then
        echo "FAIL: docker compose config produced nothing for [$set]" >&2
        fail=1
        continue
    fi

    # service<TAB>dockerfile<TAB>target, one line per service that names a target.
    pairs=$(printf '%s\n' "$rendered" | python3 -c '
import json, sys
doc = json.load(sys.stdin)
for name, svc in sorted((doc.get("services") or {}).items()):
    build = svc.get("build")
    if not isinstance(build, dict):
        continue
    target = build.get("target")
    if not target:
        continue
    print("%s\t%s\t%s" % (name, build.get("dockerfile") or "Dockerfile", target))
') || {
        echo "FAIL: could not parse the rendered config for [$set]" >&2
        fail=1
        continue
    }

    if [ -z "$pairs" ]; then
        echo "FAIL: no service in [$set] names a build target." >&2
        echo "      Either the compose files stopped using \`target:\` -- in which" >&2
        echo "      case delete this entry -- or the render is not what it was." >&2
        echo "      A scanner that checks nothing must not report success." >&2
        fail=1
        continue
    fi

    pairs_checked=$((pairs_checked + $(printf '%s\n' "$pairs" | wc -l)))

    while read -r service dockerfile target; do
        [ -n "$service" ] || continue

        # compose reports the dockerfile relative to the build context, and
        # every context in this repository is the repository root.
        path="$dockerfile"
        [ -f "$path" ] || path="$ROOT/$dockerfile"
        if [ ! -f "$path" ]; then
            echo "FAIL: $service names $dockerfile, which does not exist" >&2
            fail=1
            continue
        fi

        want=$(printf '%s' "$target" | tr '[:upper:]' '[:lower:]')
        found=$(stages_of "$path")
        if [ -z "$found" ]; then
            echo "FAIL: $dockerfile declares no named stage at all," >&2
            echo "      but $service asks for target \"$target\"." >&2
            fail=1
            continue
        fi
        if ! printf '%s\n' "$found" | grep -qx "$want"; then
            echo "FAIL: $service builds $dockerfile with target \"$target\"," >&2
            echo "      which is not a stage in that file." >&2
            echo "      Stages present: $(printf '%s ' $found)" >&2
            echo "      buildx reports this as:" >&2
            echo "        target stage \"$target\" could not be found" >&2
            fail=1
            continue
        fi
    done <<EOF
$pairs
EOF
done

if [ "$sets_checked" -eq 0 ]; then
    echo "FAIL: no compose sets were checked; the list in $0 is empty." >&2
    exit 1
fi

if [ "$fail" -ne 0 ]; then
    exit 1
fi

echo "ok  every compose build target resolves to a real stage ($sets_checked compose sets)"
