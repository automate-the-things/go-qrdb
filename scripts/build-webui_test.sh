#!/bin/sh
#
# Copyright (c) 2026 Jeremy Hahn
# Copyright (c) 2026 Automate The Things, LLC
#
# This file is part of go-qrdb.
#
# go-qrdb is dual-licensed:
#
# 1. GNU Affero General Public License v3.0 (AGPL-3.0)
#    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
#
# 2. Commercial License
#    Contact licensing@automatethethings.com for commercial licensing options.
#
#
# build-webui_test.sh — the guard for the build targets after the web UI and
# desktop front end moved to https://github.com/automate-the-things/qrdb-console
# (#2351; the embedding itself is #1790).
#
# Most cases are dry runs (`make -n`) from the repository root, so nothing is
# built: `make build` is the headless build (qrdbd and qrdb, no UI tag, no npm,
# no docker compose), build-headless, build-server, lint and test stay
# headless, and build-server-webui builds qrdbd with webui around a staged
# bundle. build-server-webui with an empty bundle directory runs for real and
# must stop at once with one line naming the console repository. Last, the
# tests of the three packages that hold console code run with the webui tag and
# a stub bundle in an isolated copy of the committed tree, so the checkout's
# cmd/qrdbd/webui_dist is never created, read or removed. That a webui build with nothing staged does not compile is
# TestWebUITag_BuildNeedsABundle (test/buildgates).

set -eu

ROOT=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
MAKE=${MAKE:-make}
CONSOLE_URL=https://github.com/automate-the-things/qrdb-console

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

# webui_tag FILE — whether FILE names the webui build tag: webui as a word of
# a tag list, not a part of webui_dist or of a target's name.
webui_tag() {
    grep -qE '(^|[[:space:]",=])webui([[:space:]",]|$)' "$1"
}

# npm_lines FILE — the lines of FILE that run npm.
npm_lines() {
    grep -E '(^|&& |cd [^ ]* && )npm' "$1" || true
}

# ---------------------------------------------------------------------------
# 1. make build is the headless build: qrdbd and qrdb, no UI tag, no npm, no
#    docker compose and no bundle staging.
# ---------------------------------------------------------------------------
if dry build; then
    if [ -n "$(qrdbd_build "$D/build")" ] && [ -n "$(cli_build "$D/build")" ]; then
        ok "make build builds qrdbd and qrdb"
    else
        bad "make build does not build both qrdbd and qrdb"
    fi
    if webui_tag "$D/build" || grep -qE 'desktop|webkit2_41' "$D/build"; then
        bad "make build uses a UI tag"
    else
        ok "make build uses no UI tag"
    fi
    if [ -z "$(npm_lines "$D/build")" ]; then
        ok "make build runs no npm"
    else
        bad "make build runs npm: $(npm_lines "$D/build")"
    fi
    if grep -qE 'docker compose|webui_dist' "$D/build"; then
        bad "make build runs docker compose or touches webui_dist"
    else
        ok "make build runs no docker compose and touches no webui_dist"
    fi
fi

# ---------------------------------------------------------------------------
# 1b. build-server-webui with an empty bundle directory stops at once with one
#     line naming the console repository, and compiles nothing.
# ---------------------------------------------------------------------------
mkdir -p "$D/empty"
rc=0
(cd "$ROOT" && "$MAKE" --no-print-directory build-server-webui WEBUI_DIST="$D/empty") > "$D/webui-empty" 2>&1 || rc=$?
if [ "$rc" -eq 0 ]; then
    bad "make build-server-webui with an empty bundle directory succeeded"
elif [ "$(grep -cF "$CONSOLE_URL" "$D/webui-empty")" -ne 1 ]; then
    bad "make build-server-webui with no bundle does not print one line naming $CONSOLE_URL: $(cat "$D/webui-empty")"
elif grep -qE 'go[^ ]* build ' "$D/webui-empty"; then
    bad "make build-server-webui with no bundle ran go build"
else
    ok "make build-server-webui with no bundle stops with the console repository line"
fi

# ---------------------------------------------------------------------------
# 1c. With a staged bundle build-server-webui builds qrdbd with webui,
#     keeping a caller's GO_BUILD_TAGS.
# ---------------------------------------------------------------------------
mkdir -p "$D/stub"
printf '<!doctype html><html><body>stub</body></html>\n' > "$D/stub/index.html"
if dry_as webui-tags build-server-webui WEBUI_DIST="$D/stub" GO_BUILD_TAGS=codec_json; then
    line=$(qrdbd_build "$D/webui-tags")
    if printf '%s\n' "$line" | grep -q -- '-tags "[^"]*codec_json[^"]* webui"'; then
        ok "make GO_BUILD_TAGS=codec_json build-server-webui keeps codec_json and adds webui"
    else
        bad "make GO_BUILD_TAGS=codec_json build-server-webui: $line"
    fi
    if [ -z "$(npm_lines "$D/webui-tags")" ] && ! grep -q 'docker compose' "$D/webui-tags"; then
        ok "make build-server-webui builds no front end"
    else
        bad "make build-server-webui builds a front end"
    fi
fi

# ---------------------------------------------------------------------------
# 2. build-headless and build-server build a headless qrdbd, no front end. The profile is pinned on the
#    command line (no WITH_WEBUI, no caller tag set), so a caller's
#    WITH_WEBUI=1 reaching this make through MAKEFLAGS does not change it.
# ---------------------------------------------------------------------------
for target in build-headless build-server; do
    dry_as "$target" "$target" WITH_WEBUI=0 GO_BUILD_TAGS= || continue
    if [ -z "$(qrdbd_build "$D/$target")" ]; then
        bad "make $target does not build qrdbd"
    elif webui_tag "$D/$target"; then
        bad "make $target uses the webui tag"
    else
        ok "make $target builds a headless qrdbd"
    fi
    if [ -z "$(npm_lines "$D/$target")" ]; then
        ok "make $target runs no npm"
    else
        bad "make $target runs npm"
    fi
    if grep -qE 'docker compose|webkit2_41' "$D/$target"; then
        bad "make $target builds the desktop client"
    else
        ok "make $target does not build the desktop client"
    fi
done

# ---------------------------------------------------------------------------
# 2b. build-headless keeps every feature tag of the build and drops only the
#     UI tags, for qrdbd and for the production CLI (bin/qrdb), whatever the
#     caller's GO_BUILD_TAGS or WITH_WEBUI ask for.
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
for args in "GO_BUILD_TAGS=codec_json webui" "GO_BUILD_TAGS=codec_json,raft,webui" "WITH_WEBUI=1"; do
    dry_as headless-tags build-headless WITH_QRDB_FTS=0 "$args" || continue
    if webui_tag "$D/headless-tags"; then
        bad "make build-headless $args keeps webui"
    elif [ -z "$(qrdbd_build "$D/headless-tags")" ] || [ -z "$(cli_build "$D/headless-tags")" ]; then
        bad "make build-headless $args does not build qrdbd and qrdb"
    else
        ok "make build-headless $args drops webui"
    fi
    case $args in
        GO_BUILD_TAGS=*,*)
            # Go takes a comma-separated tag list too; the Makefile splits it
            # into words before it filters, so webui goes and the rest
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
# 2c. An explicit GO_BUILD_TAGS replaces WITH_WEBUI: build-server with
#     a headless tag set stays headless (no bundle is staged for it), and
#     build-server-webui still adds webui to it.
# ---------------------------------------------------------------------------
if dry_as server-explicit build-server WITH_QRDB_FTS=0 WITH_WEBUI=1 "GO_BUILD_TAGS=codec_json raft"; then
    if qrdbd_build "$D/server-explicit" | grep -q -- '-tags "codec_json raft"'; then
        ok "make build-server WITH_WEBUI=1 GO_BUILD_TAGS='codec_json raft' builds qrdbd headless"
    else
        bad "make build-server WITH_WEBUI=1 GO_BUILD_TAGS='codec_json raft': $(qrdbd_build "$D/server-explicit")"
    fi
fi
if dry_as server-webui-explicit build-server-webui WEBUI_DIST="$D/stub" WITH_QRDB_FTS=0 "GO_BUILD_TAGS=codec_json raft"; then
    if qrdbd_build "$D/server-webui-explicit" | grep -q -- '-tags "codec_json raft webui"'; then
        ok "make build-server-webui GO_BUILD_TAGS='codec_json raft' adds webui"
    else
        bad "make build-server-webui GO_BUILD_TAGS='codec_json raft': $(qrdbd_build "$D/server-webui-explicit")"
    fi
fi

# ---------------------------------------------------------------------------
# 2d. A caller's WITH_WEBUI=1 is a supported profile: build-server
#     builds qrdbd with webui and still builds no frontend (it embeds
#     the bundle already staged).
# ---------------------------------------------------------------------------
if dry_as server-with-webui build-server WITH_WEBUI=1 GO_BUILD_TAGS=; then
    if qrdbd_build "$D/server-with-webui" | grep -q -- '-tags "[^"]* webui"'; then
        ok "make build-server WITH_WEBUI=1 builds qrdbd with webui"
    else
        bad "make build-server WITH_WEBUI=1: $(qrdbd_build "$D/server-with-webui")"
    fi
    if grep -qE 'npm run build|client-build' "$D/server-with-webui"; then
        bad "make build-server WITH_WEBUI=1 builds the frontend"
    else
        ok "make build-server WITH_WEBUI=1 builds no frontend"
    fi
fi

# ---------------------------------------------------------------------------
# 3. lint and test gain no front-end dependency: no npm, no docker compose,
#    no staged bundle and no webui tag.
# ---------------------------------------------------------------------------
# The default profile is pinned as in 2, so a caller's WITH_WEBUI=1 does
# not turn these into assertions about another configuration.
for target in lint test; do
    dry_as "$target" "$target" WITH_WEBUI=0 GO_BUILD_TAGS= || continue
    if [ -z "$(npm_lines "$D/$target")" ]; then
        ok "make $target runs no npm"
    else
        bad "make $target runs npm: $(npm_lines "$D/$target")"
    fi
    if grep -q 'docker compose' "$D/$target"; then
        bad "make $target runs docker compose"
    else
        ok "make $target runs no docker compose"
    fi
    if webui_tag "$D/$target"; then
        bad "make $target uses the webui tag"
    else
        ok "make $target does not use the webui tag"
    fi
    if grep -q 'webui_dist' "$D/$target"; then
        bad "make $target touches webui_dist"
    else
        ok "make $target does not touch webui_dist"
    fi
done

# ---------------------------------------------------------------------------
# 4. The console's tests, in the three packages that hold its code. Only a
#    webui build compiles that code, so no other target runs them.
#    pkg/api/rest: the handler and the public bootstrap routes. pkg/server: the
#    option that hands the bundle over. cmd/qrdbd: the embedded handler serves
#    index.html at the root and never answers an API path with the SPA page,
#    and a daemon started through runStart with authentication on serves / and
#    an embedded asset to a request with no client credential. go:embed needs
#    cmd/qrdbd/webui_dist, so they run in an isolated copy of the committed
#    tree under $D with a stub bundle staged.
# ---------------------------------------------------------------------------
SRC="$D/src"
mkdir -p "$SRC"
if ! git -C "$ROOT" archive --format=tar HEAD | tar -x -C "$SRC"; then
    bad "could not copy the committed tree into $SRC"
else
    rm -rf "$SRC/cmd/qrdbd/webui_dist"
    mkdir -p "$SRC/cmd/qrdbd/webui_dist"
    cp "$D/stub/index.html" "$SRC/cmd/qrdbd/webui_dist/index.html"
    mkdir -p "$SRC/cmd/qrdbd/webui_dist/assets"
    printf 'console.log("stub");\n' > "$SRC/cmd/qrdbd/webui_dist/assets/stub.js"
    # Without the variable: the feature tags of the default build and webui.
    tags=${WEBUI_TEST_TAGS:-"$(cd "$ROOT" && "$MAKE" -s --no-print-directory print-build-tags) webui"}

    # webui_tests PACKAGE PATTERN: the tests of PACKAGE that PATTERN names pass
    # in the copy, and there is at least one: go test passes a pattern that
    # names none.
    webui_tests() {
        if ! (cd "$SRC" && ${GO:-go} test -count=1 -tags "$tags" -run "$2" "$1") > "$D/go-test" 2>&1; then
            bad "the console tests of $1 fail with webui: $(tail -n 20 "$D/go-test")"
        elif grep -qE 'no tests to run|no test files' "$D/go-test"; then
            bad "$1 has no console test in a webui build"
        else
            ok "the console tests of $1 pass with a staged bundle"
        fi
    }
    webui_tests ./pkg/api/rest 'WebUI|SPAHandler|APIRootSegments'
    webui_tests ./pkg/server '^Test(WithBundledWebUI|RESTBootstrapOptions)'
    webui_tests ./cmd/qrdbd '^Test(WebUIHandler_|ConsoleServerOptions_|Console_)'
fi

printf '\n%d passed, %d failed\n' "$pass" "$fail"
[ "$fail" -eq 0 ]
