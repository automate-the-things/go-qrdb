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
# headless, and build-server-webui stages the pinned console bundle
# (scripts/stage-console.sh, tested in stage-console_test.sh) before it builds
# qrdbd with webui. What needs a real run happens in an isolated copy of the
# committed tree, so the checkout's cmd/qrdbd/webui_dist is never created,
# read or removed: a webui build of the server with nothing to stage must stop at once
# and compile nothing, whatever lies in webui_dist, and the webui handler tests
# run with a stub bundle. That a webui build with nothing staged does not
# compile is TestWebUITag_BuildNeedsABundle (test/buildgates).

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
    grep -E "go[^ ]* build .*\./cmd/qrdbd([ ']|\$)" "$1" || true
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
# 1b. A webui build of the server with nothing to stage stops at once with the staging
#     script's one line and compiles nothing, although a bundle of unknown
#     origin lies in webui_dist/. It runs in a copy of the committed tree,
#     which section 4 uses too.
# ---------------------------------------------------------------------------
SRC="$D/src"
mkdir -p "$SRC"
if ! git -C "$ROOT" archive --format=tar HEAD | tar -x -C "$SRC"; then
    bad "could not copy the committed tree into $SRC"
fi
# The compiler is a stub that succeeds, so a build that is wrongly let through
# is seen at once and compiles nothing.
printf '#!/bin/sh\nprintf "%%s\\n" "$*" >> "%s"\n' "$D/stub-go-calls" > "$D/stub-go"
chmod +x "$D/stub-go"
# not_staged NAME TARGET ARGS... — make TARGET ARGS... in the copy is refused.
not_staged() {
    name=$1
    target=$2
    shift 2
    mkdir -p "$SRC/cmd/qrdbd/webui_dist"
    printf 'unknown origin\n' > "$SRC/cmd/qrdbd/webui_dist/index.html"
    rc=0
    : > "$D/stub-go-calls"
    (cd "$SRC" && "$MAKE" --no-print-directory "$target" GO="$D/stub-go" "$@") > "$D/not-staged" 2>&1 || rc=$?
    if [ "$rc" -eq 0 ]; then
        bad "make $target with $name succeeded"
    elif [ "$(grep -c '^stage-console: ' "$D/not-staged")" -ne 1 ]; then
        bad "make $target with $name does not print one stage-console line: $(cat "$D/not-staged")"
    elif grep -q '^build ' "$D/stub-go-calls"; then
        bad "make $target with $name ran go build"
    elif [ -e "$SRC/cmd/qrdbd/webui_dist/index.html" ]; then
        bad "make $target with $name leaves the bundle of unknown origin"
    else
        ok "make $target with $name stops with one line and compiles nothing"
    fi
}
not_staged "no bundle fetched" build-server-webui
not_staged "a CONSOLE_VERSION of the caller's" build-server-webui CONSOLE_VERSION=1.2.3
not_staged "WITH_WEBUI=1" build-server WITH_WEBUI=1 GO_BUILD_TAGS=
not_staged "GO_BUILD_TAGS=codec_json,raft,webui" build-server GO_BUILD_TAGS=codec_json,raft,webui
not_staged "WITH_WEBUI=1" release-cross PLATFORM=linux/amd64 WITH_WEBUI=1 GO_BUILD_TAGS=

# ---------------------------------------------------------------------------
# 1b2. Every target that builds qrdbd with the caller's tags stages the pinned
#      bundle before its first compile when webui is one of them, whichever
#      way it was asked for, and stages nothing for a headless build. The
#      staging command runs the compiles itself, under its lock.
# ---------------------------------------------------------------------------
# stage_lines FILE — the lines of FILE that stage the bundle or compile a server.
stage_lines() {
    grep -oE 'stage-console\.sh stage -- |go[^ ]* build .*' "$1" || true
}
# unlocked_build FILE — the go build lines of FILE that the staging command does not run.
unlocked_build() {
    grep -E 'go[^ ]* build ' "$1" | grep -vE 'stage-console\.sh stage -- [^ ]+ -c .*go[^ ]* build ' || true
}
for target in build-server release-cross release-artifacts; do
    for args in "WITH_WEBUI=1 GO_BUILD_TAGS=" "GO_BUILD_TAGS=codec_json webui" "GO_BUILD_TAGS=codec_json,raft,webui" "BUILD_TAGS=codec_json,webui"; do
        case $args in
        WITH_WEBUI=1*) dry_as staged "$target" PLATFORM=linux/amd64 WITH_WEBUI=1 GO_BUILD_TAGS= || continue ;;
        *) dry_as staged "$target" PLATFORM=linux/amd64 "$args" || continue ;;
        esac
        steps=$(stage_lines "$D/staged")
        if [ "$(printf '%s\n' "$steps" | grep -c '^stage-console')" -eq 1 ] &&
            printf '%s\n' "$steps" | head -n 1 | grep -q '^stage-console' &&
            printf '%s\n' "$steps" | grep -q '^go.*webui' &&
            [ -z "$(unlocked_build "$D/staged")" ]; then
            ok "make $target $args stages the pinned bundle and compiles under its lock"
        else
            bad "make $target $args does not stage once, then compile with webui under the lock: $steps"
        fi
    done
    dry_as headless "$target" PLATFORM=linux/amd64 WITH_WEBUI=0 GO_BUILD_TAGS= || continue
    if grep -q 'stage-console' "$D/headless" || ! grep -qE 'go[^ ]* build ' "$D/headless"; then
        bad "make $target without webui stages a bundle or compiles nothing"
    else
        ok "make $target without webui stages nothing"
    fi
done

# ---------------------------------------------------------------------------
# 1b3. The release build's tag set, as Go itself reads the -tags value of each
#      of its compiles: every word of BUILD_TAGS and gms_pure_go, whether
#      BUILD_TAGS is separated by commas or by spaces.
# ---------------------------------------------------------------------------
for target in release-cross release-artifacts; do
    for tags in "codec_json,raft,webui" "codec_json raft webui"; do
        dry_as release-tags "$target" PLATFORM=linux/amd64 WITH_QRDB_FTS=0 GO_BUILD_TAGS= "BUILD_TAGS=$tags" || continue
        grep -oE 'go[^ ]* build .*' "$D/release-tags" | grep -oE -- '-tags "[^"]*"' | cut -d '"' -f 2 | sort -u > "$D/tag-values"
        if [ "$(wc -l < "$D/tag-values")" -ne 1 ]; then
            bad "make $target BUILD_TAGS='$tags' does not compile with one tag set: $(cat "$D/tag-values")"
            continue
        fi
        read=$(cd "$ROOT" && ${GO:-go} list -e -tags "$(cat "$D/tag-values")" -f '{{range context.BuildTags}}[{{.}}]{{end}}' ./cmd/qrdbd 2>&1) || true
        if [ "$read" = "[codec_json][raft][webui][gms_pure_go]" ]; then
            ok "make $target BUILD_TAGS='$tags' compiles with each of the tags"
        else
            bad "make $target BUILD_TAGS='$tags': go reads the tags $read"
        fi
    done
done

# ---------------------------------------------------------------------------
# 1c. build-server-webui stages the pinned bundle, then builds qrdbd with
#     webui, keeping a caller's GO_BUILD_TAGS, and builds no front end.
# ---------------------------------------------------------------------------
if dry_as webui-tags build-server-webui GO_BUILD_TAGS=codec_json; then
    steps=$(stage_lines "$D/webui-tags")
    if [ "$(printf '%s\n' "$steps" | wc -l)" -eq 2 ] && printf '%s\n' "$steps" | head -n 1 | grep -q '^stage-console' &&
        [ -z "$(unlocked_build "$D/webui-tags")" ]; then
        ok "make build-server-webui stages the pinned bundle and compiles under its lock"
    else
        bad "make build-server-webui does not stage, then compile under the lock: $steps"
    fi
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
if dry_as server-webui-explicit build-server-webui WITH_QRDB_FTS=0 "GO_BUILD_TAGS=codec_json raft"; then
    if qrdbd_build "$D/server-webui-explicit" | grep -q -- '-tags "codec_json raft webui"'; then
        ok "make build-server-webui GO_BUILD_TAGS='codec_json raft' adds webui"
    else
        bad "make build-server-webui GO_BUILD_TAGS='codec_json raft': $(qrdbd_build "$D/server-webui-explicit")"
    fi
fi

# ---------------------------------------------------------------------------
# 2d. A caller's WITH_WEBUI=1 is a supported profile: build-server
#     builds qrdbd with webui and still builds no frontend (it embeds
#     the pinned bundle, which 1b2 checks it stages).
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
# 4. The webui handler tests: the embedded handler serves index.html at the
#    root and never answers an API path with the SPA page. go:embed needs
#    cmd/qrdbd/webui_dist, so they run in an isolated copy of the committed
#    tree under $D with a stub bundle staged; there a daemon started through
#    runStart with authentication on serves / and an embedded asset to a
#    request with no client credential.
# ---------------------------------------------------------------------------
rm -rf "${SRC:?}/cmd/qrdbd/webui_dist"
mkdir -p "$SRC/cmd/qrdbd/webui_dist/assets"
printf '<!doctype html><html><body>stub</body></html>\n' > "$SRC/cmd/qrdbd/webui_dist/index.html"
printf 'console.log("stub");\n' > "$SRC/cmd/qrdbd/webui_dist/assets/stub.js"
if (cd "$SRC" && ${GO:-go} test -count=1 -tags "${WEBUI_TEST_TAGS:-webui}" \
    -run '^TestWebUIHandler_' ./cmd/qrdbd) > "$D/go-test" 2>&1; then
    ok "the webui handler tests pass with a staged bundle"
else
    bad "the webui handler tests fail: $(tail -n 20 "$D/go-test")"
fi

printf '\n%d passed, %d failed\n' "$pass" "$fail"
[ "$fail" -eq 0 ]
