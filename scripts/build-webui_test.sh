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
# built: `make build` builds the frontend in the devcontainer, stages it into
# cmd/qrdbd/webui_dist and builds qrdbd with the qrdbd_webui tag, and runs no
# host npm; build-server-webui alone builds the frontend on the host and runs
# no Docker; build-headless (every feature tag, no UI tag), build-server, lint
# and test stay headless in the default profile, and build-server follows a
# caller's WITH_QRDBD_WEBUI=1. The rule database (`make -p`) shows the frontend
# build is a prerequisite of what reads its output, so `make -j` cannot race
# it. Last, the qrdbd_webui handler tests run in an isolated copy of the
# committed tree with a stub bundle staged there: the checkout's
# cmd/qrdbd/webui_dist is never created, read or removed.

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

# cli_build FILE — the go build lines of FILE that build ./cmd/qrdb.
cli_build() {
    grep -E 'go[^ ]* build .*\./cmd/qrdb( |$)' "$1" || true
}

# host_npm FILE — the lines of FILE that run npm on the host.
host_npm() {
    grep -E '^(cd [^ ]*frontend && )?npm' "$1" || true
}

# ---------------------------------------------------------------------------
# 1. make build builds the frontend, stages it and embeds it in qrdbd.
# ---------------------------------------------------------------------------
if dry build; then
    if grep -qF 'client-build make build-frontend' "$D/build"; then
        ok "make build builds the frontend in the devcontainer"
    else
        bad "make build does not build the frontend in the devcontainer"
    fi
    if [ "$(grep -cF 'client-build make build-frontend' "$D/build")" -eq 1 ]; then
        ok "make build builds the frontend once"
    else
        bad "make build builds the frontend more than once"
    fi
    if [ -z "$(host_npm "$D/build")" ]; then
        ok "make build runs no host npm"
    else
        bad "make build runs host npm: $(host_npm "$D/build")"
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
#     the frontend build is a prerequisite of each reader, not an earlier
#     sibling. On the host that is build-frontend-devcontainer; in the
#     devcontainer (_build-client) build-frontend.
# ---------------------------------------------------------------------------
if dry_as build-db -p build; then
    for pair in _stage-webui-shared:build-frontend-devcontainer build-client:build-frontend-devcontainer \
        _build-client:build-frontend _stage-webui:build-frontend; do
        reader=${pair%%:*}
        prereq=${pair#*:}
        if grep -qE "^$reader:.* $prereq( |\$)" "$D/build-db"; then
            ok "$reader has $prereq as a prerequisite"
        else
            bad "$reader does not have $prereq as a prerequisite"
        fi
    done
    for pair in build:_build-server-webui-shared _build-server-webui-shared:_stage-webui-shared \
        build-server-webui:_stage-webui; do
        reader=${pair%%:*}
        prereq=${pair#*:}
        if grep -qE "^$reader:.* $prereq( |\$)" "$D/build-db"; then
            ok "$reader has $prereq as a prerequisite"
        else
            bad "$reader does not have $prereq as a prerequisite"
        fi
    done
fi

# ---------------------------------------------------------------------------
# 1e. build-server-webui, the standalone web UI server build, needs Go and
#     Node only: it builds the frontend on the host and runs no Docker, so it
#     works in the devcontainer, which has no Docker socket.
# ---------------------------------------------------------------------------
if dry build-server-webui; then
    if grep -q 'docker' "$D/build-server-webui"; then
        bad "make build-server-webui runs docker: $(grep 'docker' "$D/build-server-webui")"
    else
        ok "make build-server-webui runs no docker"
    fi
    if grep -qF 'cd cmd/qrdb/frontend && npm run build' "$D/build-server-webui"; then
        ok "make build-server-webui builds the frontend on the host"
    else
        bad "make build-server-webui does not build the frontend on the host"
    fi
    if grep -qF 'cp -r cmd/qrdb/frontend/dist cmd/qrdbd/webui_dist' "$D/build-server-webui"; then
        ok "make build-server-webui stages the bundle into cmd/qrdbd/webui_dist"
    else
        bad "make build-server-webui does not stage the bundle"
    fi
    if qrdbd_build "$D/build-server-webui" | grep -q -- '-tags "[^"]*qrdbd_webui'; then
        ok "make build-server-webui builds qrdbd with the qrdbd_webui tag"
    else
        bad "make build-server-webui: $(qrdbd_build "$D/build-server-webui")"
    fi
fi

# ---------------------------------------------------------------------------
# 1d. build-client needs no host Node toolchain: its frontend build and its
#     compile both run in the devcontainer.
# ---------------------------------------------------------------------------
if dry build-client; then
    if [ -z "$(host_npm "$D/build-client")" ]; then
        ok "make build-client runs no host npm"
    else
        bad "make build-client runs host npm: $(host_npm "$D/build-client")"
    fi
    if grep -qF 'client-build make build-frontend' "$D/build-client"; then
        ok "make build-client builds the frontend in the devcontainer"
    else
        bad "make build-client does not build the frontend in the devcontainer"
    fi
fi

# ---------------------------------------------------------------------------
# 2. build-headless and build-server build a headless qrdbd, no frontend, in
#    the default profile. The profile is pinned on the command line (no
#    WITH_QRDBD_WEBUI, no caller tag set): `make test-build-webui
#    WITH_QRDBD_WEBUI=1` passes it to this make through MAKEFLAGS, and
#    build-server then rightly embeds the UI (2d).
# ---------------------------------------------------------------------------
for target in build-headless build-server; do
    dry_as "$target" "$target" WITH_QRDBD_WEBUI=0 GO_BUILD_TAGS= || continue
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
# 2b. build-headless keeps every feature tag of the build and drops only the
#     UI tags, for qrdbd and for the production CLI (bin/qrdb), whatever the
#     caller's GO_BUILD_TAGS or WITH_QRDBD_WEBUI ask for.
# ---------------------------------------------------------------------------
# The default profile is pinned on the command line (SQL on, no caller tag
# set), so the assertion holds whatever the caller's own WITH_QRDB_SQL or
# GO_BUILD_TAGS: `make test-build-webui WITH_QRDB_SQL=0` passes those to this
# make through MAKEFLAGS, and a command-line value here overrides them.
if dry_as headless-default build-headless WITH_QRDB_SQL=1 GO_BUILD_TAGS=; then
    for build in qrdbd_build cli_build; do
        line=$("$build" "$D/headless-default")
        if printf '%s\n' "$line" | grep -q -- '-tags "[^"]*qrdb_sql'; then
            ok "make build-headless ($build) keeps the default feature tags"
        else
            bad "make build-headless ($build) drops the default feature tags: $line"
        fi
    done
    line=$(cli_build "$D/headless-default")
    if printf '%s\n' "$line" | grep -qE -- '-o bin/qrdb ' && ! printf '%s\n' "$line" | grep -qE 'desktop|webkit2_41|production'; then
        ok "make build-headless builds the headless production CLI bin/qrdb"
    else
        bad "make build-headless does not build a headless bin/qrdb: $line"
    fi
    if grep -q 'qrdb-cli' "$D/headless-default"; then
        bad "make build-headless builds the e2e fixture CLI"
    else
        ok "make build-headless does not build the e2e fixture CLI"
    fi
fi
# WITH_QRDB_FTS is re-added on top of GO_BUILD_TAGS, so each dry run below
# pins it off: `make test-build-webui WITH_QRDB_FTS=1` passes it to this make
# through MAKEFLAGS, and the exact tag sets asserted here are its absence.
for args in "GO_BUILD_TAGS=codec_json qrdbd_webui" "GO_BUILD_TAGS=codec_json,raft,qrdbd_webui" "WITH_QRDBD_WEBUI=1"; do
    dry_as headless-tags build-headless WITH_QRDB_FTS=0 "$args" || continue
    if grep -q 'qrdbd_webui' "$D/headless-tags"; then
        bad "make build-headless $args keeps qrdbd_webui"
    elif [ -z "$(qrdbd_build "$D/headless-tags")" ] || [ -z "$(cli_build "$D/headless-tags")" ]; then
        bad "make build-headless $args does not build qrdbd and qrdb"
    else
        ok "make build-headless $args drops qrdbd_webui"
    fi
    case $args in
        GO_BUILD_TAGS=*,*)
            # Go takes a comma-separated tag list too; the Makefile splits it
            # into words before it filters, so qrdbd_webui goes and the rest
            # of the caller's tags stay.
            if qrdbd_build "$D/headless-tags" | grep -q -- '-tags "codec_json raft"'; then
                ok "make build-headless keeps the rest of a comma-separated GO_BUILD_TAGS"
            else
                bad "make build-headless $args: $(qrdbd_build "$D/headless-tags")"
            fi
            ;;
        GO_BUILD_TAGS=*)
            if qrdbd_build "$D/headless-tags" | grep -q -- '-tags "codec_json"'; then
                ok "make build-headless keeps the rest of a caller's GO_BUILD_TAGS"
            else
                bad "make build-headless $args: $(qrdbd_build "$D/headless-tags")"
            fi
            ;;
    esac
done

# ---------------------------------------------------------------------------
# 2c. An explicit GO_BUILD_TAGS replaces WITH_QRDBD_WEBUI: build-server with
#     a headless tag set stays headless (no bundle is staged for it), and
#     build-server-webui still adds qrdbd_webui to that tag set.
# ---------------------------------------------------------------------------
if dry_as server-explicit build-server WITH_QRDB_FTS=0 WITH_QRDBD_WEBUI=1 "GO_BUILD_TAGS=codec_json raft"; then
    if qrdbd_build "$D/server-explicit" | grep -q -- '-tags "codec_json raft"'; then
        ok "make build-server WITH_QRDBD_WEBUI=1 GO_BUILD_TAGS='codec_json raft' builds qrdbd headless"
    else
        bad "make build-server WITH_QRDBD_WEBUI=1 GO_BUILD_TAGS='codec_json raft': $(qrdbd_build "$D/server-explicit")"
    fi
fi
if dry_as server-webui-explicit build-server-webui WITH_QRDB_FTS=0 "GO_BUILD_TAGS=codec_json raft"; then
    if qrdbd_build "$D/server-webui-explicit" | grep -q -- '-tags "codec_json raft qrdbd_webui"'; then
        ok "make build-server-webui GO_BUILD_TAGS='codec_json raft' adds qrdbd_webui"
    else
        bad "make build-server-webui GO_BUILD_TAGS='codec_json raft': $(qrdbd_build "$D/server-webui-explicit")"
    fi
fi

# ---------------------------------------------------------------------------
# 2d. A caller's WITH_QRDBD_WEBUI=1 is a supported profile: build-server
#     builds qrdbd with qrdbd_webui and still builds no frontend (it embeds
#     the bundle already staged).
# ---------------------------------------------------------------------------
if dry_as server-with-webui build-server WITH_QRDBD_WEBUI=1 GO_BUILD_TAGS=; then
    if qrdbd_build "$D/server-with-webui" | grep -q -- '-tags "[^"]*qrdbd_webui'; then
        ok "make build-server WITH_QRDBD_WEBUI=1 builds qrdbd with qrdbd_webui"
    else
        bad "make build-server WITH_QRDBD_WEBUI=1: $(qrdbd_build "$D/server-with-webui")"
    fi
    if grep -qE 'npm run build|client-build' "$D/server-with-webui"; then
        bad "make build-server WITH_QRDBD_WEBUI=1 builds the frontend"
    else
        ok "make build-server WITH_QRDBD_WEBUI=1 builds no frontend"
    fi
fi

# ---------------------------------------------------------------------------
# 3. lint and test gain no frontend dependency: no host frontend build, no
#    devcontainer frontend build, no staged bundle and no qrdbd_webui tag.
# ---------------------------------------------------------------------------
# The default profile is pinned as in 2, so a caller's WITH_QRDBD_WEBUI=1 does
# not turn these into assertions about another configuration.
for target in lint test; do
    dry_as "$target" "$target" WITH_QRDBD_WEBUI=0 GO_BUILD_TAGS= || continue
    if grep -q 'npm run build' "$D/$target"; then
        bad "make $target builds the frontend"
    else
        ok "make $target does not build the frontend"
    fi
    if grep -qE 'client-build make build-frontend|build-frontend-devcontainer|docker compose' "$D/$target"; then
        bad "make $target builds the frontend in the devcontainer"
    else
        ok "make $target does not build the frontend in the devcontainer"
    fi
    if grep -q 'qrdbd_webui' "$D/$target"; then
        bad "make $target uses the qrdbd_webui tag"
    else
        ok "make $target does not use the qrdbd_webui tag"
    fi
    if grep -q 'webui_dist' "$D/$target"; then
        bad "make $target touches webui_dist"
    else
        ok "make $target does not touch webui_dist"
    fi
done

# ---------------------------------------------------------------------------
# 4. The qrdbd_webui handler tests: the embedded handler serves index.html at
#    the root and never answers an API path with the SPA page, and a daemon
#    started through runStart with authentication on serves / and an embedded
#    asset to a request with no client credential. go:embed needs
#    cmd/qrdbd/webui_dist, so the tests run in an isolated copy of the
#    committed tree under $D with a stub bundle staged there; the checkout's
#    cmd/qrdbd/webui_dist (a real bundle make build staged, or none) is never
#    created or removed.
# ---------------------------------------------------------------------------
SRC="$D/src"
mkdir -p "$SRC"
if ! git -C "$ROOT" archive --format=tar HEAD | tar -x -C "$SRC"; then
    bad "could not copy the committed tree into $SRC"
else
    rm -rf "$SRC/cmd/qrdbd/webui_dist"
    mkdir -p "$SRC/cmd/qrdbd/webui_dist"
    printf '<!doctype html><html><body>stub</body></html>\n' > "$SRC/cmd/qrdbd/webui_dist/index.html"
    mkdir -p "$SRC/cmd/qrdbd/webui_dist/assets"
    printf 'console.log("stub");\n' > "$SRC/cmd/qrdbd/webui_dist/assets/stub.js"
    if (cd "$SRC" && ${GO:-go} test -count=1 -tags "${WEBUI_TEST_TAGS:-qrdbd_webui}" \
        -run '^TestWebUIHandler_' ./cmd/qrdbd) > "$D/go-test" 2>&1; then
        ok "the qrdbd_webui handler tests pass"
    else
        bad "the qrdbd_webui handler tests fail: $(tail -n 20 "$D/go-test")"
    fi
fi

printf '\n%d passed, %d failed\n' "$pass" "$fail"
[ "$fail" -eq 0 ]
