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
# build-webui_test.sh — the guard for the default build embedding the web UI
# (#1790).
#
# Every case is a dry run (`make -n`) from the repository root, so nothing is
# built: `make build` builds the frontend, stages it into
# cmd/qrdbd/webui_dist and builds qrdbd with the qrdbd_webui tag, while
# build-headless, build-server, lint and test stay headless. The rule database
# (`make -p`) shows the frontend build is a prerequisite of what reads its
# output, so `make -j` cannot race it. Last, the qrdbd_webui handler tests run
# against the staged bundle (a stub index.html when none is staged).

set -eu

ROOT=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
MAKE=${MAKE:-make}

pass=0
fail=0

ok()   { pass=$((pass + 1)); printf 'ok   %s\n' "$1"; }
bad()  { fail=$((fail + 1)); printf 'FAIL %s\n' "$1" >&2; }

D=$(mktemp -d)
trap 'rm -rf "$D"' EXIT

# dry TARGET — the commands `make -n TARGET` would run, in $D/TARGET.
dry() {
    if ! (cd "$ROOT" && "$MAKE" -n --no-print-directory "$1") > "$D/$1" 2>&1; then
        bad "make -n $1 failed: $(tail -n 5 "$D/$1")"
        return 1
    fi
}

# dry_as NAME ARGS... — `make -n ARGS...` into $D/NAME.
dry_as() {
    name=$1
    shift
    if ! (cd "$ROOT" && "$MAKE" -n --no-print-directory "$@") > "$D/$name" 2>&1; then
        bad "make -n $* failed: $(tail -n 5 "$D/$name")"
        return 1
    fi
}

# qrdbd_build FILE — the go build lines of FILE that build ./cmd/qrdbd.
qrdbd_build() {
    grep -E 'go[^ ]* build .*\./cmd/qrdbd( |$)' "$1" || true
}

# ---------------------------------------------------------------------------
# 1. make build builds the frontend, stages it and embeds it in qrdbd.
# ---------------------------------------------------------------------------
if dry build; then
    if grep -q 'npm run build' "$D/build"; then
        ok "make build builds the frontend"
    else
        bad "make build does not run npm run build"
    fi
    if grep -qF 'cp -r cmd/qrdb/frontend/dist cmd/qrdbd/webui_dist' "$D/build"; then
        ok "make build stages the bundle into cmd/qrdbd/webui_dist"
    else
        bad "make build does not stage cmd/qrdb/frontend/dist into cmd/qrdbd/webui_dist"
    fi
    if qrdbd_build "$D/build" | grep -q -- '-tags "[^"]*qrdbd_webui'; then
        ok "make build builds qrdbd with the qrdbd_webui tag"
    else
        bad "make build does not build qrdbd with the qrdbd_webui tag: $(qrdbd_build "$D/build")"
    fi
fi

# ---------------------------------------------------------------------------
# 1b. A caller's GO_BUILD_TAGS does not drop qrdbd_webui from make build.
# ---------------------------------------------------------------------------
if dry_as build-tags GO_BUILD_TAGS=codec_json build; then
    line=$(qrdbd_build "$D/build-tags")
    if printf '%s\n' "$line" | grep -q -- '-tags "[^"]*codec_json[^"]*qrdbd_webui'; then
        ok "make GO_BUILD_TAGS=codec_json build keeps codec_json and adds qrdbd_webui"
    else
        bad "make GO_BUILD_TAGS=codec_json build: $line"
    fi
fi

# ---------------------------------------------------------------------------
# 1c. Under make -j, nothing reads the frontend bundle before it is built:
#     build-frontend is a prerequisite of each reader, not an earlier sibling.
# ---------------------------------------------------------------------------
if dry_as build-db -p build; then
    for reader in _stage-webui build-client _build-client; do
        if grep -qE "^$reader:.* build-frontend( |\$)" "$D/build-db"; then
            ok "$reader has build-frontend as a prerequisite"
        else
            bad "$reader does not have build-frontend as a prerequisite"
        fi
    done
    if grep -qE '^build-server-webui:.* _stage-webui( |$)' "$D/build-db"; then
        ok "build-server-webui has _stage-webui as a prerequisite"
    else
        bad "build-server-webui does not have _stage-webui as a prerequisite"
    fi
fi

# ---------------------------------------------------------------------------
# 2. build-headless and build-server build a headless qrdbd, no frontend.
# ---------------------------------------------------------------------------
for target in build-headless build-server; do
    dry "$target" || continue
    if [ -z "$(qrdbd_build "$D/$target")" ]; then
        bad "make $target does not build qrdbd"
    elif grep -q 'qrdbd_webui' "$D/$target"; then
        bad "make $target uses the qrdbd_webui tag"
    else
        ok "make $target builds a headless qrdbd"
    fi
    if grep -q 'npm run build' "$D/$target"; then
        bad "make $target builds the frontend"
    else
        ok "make $target does not build the frontend"
    fi
    if grep -qE 'client-build|webkit2_41' "$D/$target"; then
        bad "make $target builds the desktop client"
    else
        ok "make $target does not build the desktop client"
    fi
done

# ---------------------------------------------------------------------------
# 3. lint and test gain no frontend dependency.
# ---------------------------------------------------------------------------
for target in lint test; do
    dry "$target" || continue
    if grep -q 'npm run build' "$D/$target"; then
        bad "make $target builds the frontend"
    else
        ok "make $target does not build the frontend"
    fi
    if grep -q 'webui_dist' "$D/$target"; then
        bad "make $target touches webui_dist"
    else
        ok "make $target does not touch webui_dist"
    fi
done

# ---------------------------------------------------------------------------
# 4. The qrdbd_webui handler tests: the embedded handler serves index.html at
#    the root and never answers an API path with the SPA page. go:embed needs
#    cmd/qrdbd/webui_dist; a stub index.html stands in when none is staged.
# ---------------------------------------------------------------------------
DIST="$ROOT/cmd/qrdbd/webui_dist"
stub=0
if [ ! -f "$DIST/index.html" ]; then
    if [ -e "$DIST" ]; then
        bad "cmd/qrdbd/webui_dist exists without index.html; run make build"
    else
        mkdir -p "$DIST"
        printf '<!doctype html><html><body>stub</body></html>\n' > "$DIST/index.html"
        stub=1
        trap 'rm -rf "$D"; rm -rf "$DIST"' EXIT
    fi
fi
if [ -f "$DIST/index.html" ]; then
    if (cd "$ROOT" && ${GO:-go} test -count=1 -tags "${WEBUI_TEST_TAGS:-qrdbd_webui}" \
        -run '^TestWebUIHandler_' ./cmd/qrdbd) > "$D/go-test" 2>&1; then
        ok "the qrdbd_webui handler tests pass"
    else
        bad "the qrdbd_webui handler tests fail: $(tail -n 20 "$D/go-test")"
    fi
fi
if [ "$stub" -eq 1 ]; then
    rm -rf "$DIST"
fi

printf '\n%d passed, %d failed\n' "$pass" "$fail"
[ "$fail" -eq 0 ]
