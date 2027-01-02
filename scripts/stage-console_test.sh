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
# stage-console_test.sh: tests for scripts/stage-console.sh.
#
# Each case runs a copy of the script in a small tree of its own, with a pin
# file, stub oras and cosign and an archive built here, so the checkout's
# cmd/qrdbd/webui_dist and pin file are never touched and nothing is fetched.
# Before each case a stale file lies in webui_dist/, so "empty afterwards" is
# something the script did. scripts/require-tool.sh is a stub too, but where a
# case says otherwise: require-tool_test.sh tests how it reads a version.

set -eu

ROOT=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
D=$(mktemp -d)
trap 'rm -rf "${D:?}"' EXIT

VERSION=1.2.3
TOP="qrdb-console-$VERSION"
ARTIFACT=ghcr.io/automate-the-things/qrdb-console
ISSUER=https://token.actions.githubusercontent.com
WORKFLOW=https://github.com/automate-the-things/qrdb-console/.github/workflows/release.yml
ZERO=0000000000000000000000000000000000000000000000000000000000000000

MAKE=$(command -v "${MAKE:-make}")
T="$D/tree"          # the tree under test
DIST="$T/cmd/qrdbd/webui_dist"
PINS="$T/scripts/console-pins.sh"
KEPT="$T/bin/console/$TOP.tar.gz"
REG="$D/registry"    # what the stubs answer with
CALLS="$D/calls"     # one line per stub call

pass=0
fail=0
ok() { pass=$((pass + 1)); printf 'ok   %s\n' "$1"; }
bad() { fail=$((fail + 1)); printf 'FAIL %s\n' "$1" >&2; }

sum() { sha256sum <"$1" | cut -c1-64; }

# ---------------------------------------------------------------------------
# The stubs. cosign runs with an environment of its own, so the directory is
# written into each stub and not read from a variable.
# ---------------------------------------------------------------------------
mkdir -p "$D/stubs"
cat >"$D/stubs/oras" <<EOF
#!/bin/sh
D='$D'
EOF
cat >>"$D/stubs/oras" <<'EOF'
[ "$*" != version ] || { cat "$D/oras.version"; exit 0; }
printf 'oras %s\n' "$*" >>"$D/calls"
[ ! -e "$D/registry/oras-fails" ] || { printf 'first line\nError: registry is down\n' >&2; exit 1; }
out=
prev=
for arg; do
	[ "$prev" != --output ] || out=$arg
	prev=$arg
done
case $1 in
resolve) cat "$D/registry/tag" ;;
manifest) cp "$D/registry/manifest.json" "$out" ;;
pull)
	for f in "$D/registry/files"/*; do
		[ ! -e "$f" ] || cp "$f" "$out/"
	done
	;;
*) exit 64 ;;
esac
EOF
cat >"$D/stubs/cosign" <<EOF
#!/bin/sh
D='$D'
EOF
cat >>"$D/stubs/cosign" <<'EOF'
[ "$*" != version ] || { cat "$D/cosign.version"; exit 0; }
printf 'cosign %s\n' "$*" >>"$D/calls"
env >"$D/cosign.env"
[ "$*" = "$(cat "$D/registry/signed")" ] || { printf 'Error: no matching signatures\n\n' >&2; exit 1; }
echo '[{"critical":{}}]'
EOF
cat >"$D/require-tool" <<EOF
#!/bin/sh
D='$D'
EOF
cat >>"$D/require-tool" <<'EOF'
printf 'require-tool %s\n' "$*" >>"$D/calls"
if [ -e "$D/registry/wrong-$1" ]; then
	printf 'FAIL: %s is version 0.0.1, not the pinned %s.\nIt said:\n  0.0.1\n' "$1" "$2" >&2
	exit 1
fi
EOF
chmod +x "$D/stubs/oras" "$D/stubs/cosign" "$D/require-tool"

# ---------------------------------------------------------------------------
# Building a release and its pin.
# ---------------------------------------------------------------------------

# bundle DIR: a console's files in DIR/$TOP.
bundle() {
	mkdir -p "$1/$TOP/assets"
	printf '<!doctype html><title>console</title>\n' >"$1/$TOP/index.html"
	printf 'console.log("stub");\n' >"$1/$TOP/assets/index.js"
}

# publish ARCHIVE [VERSION]: the registry holds ARCHIVE as a signed release.
publish() {
	v=${2:-$VERSION}
	rm -rf "${REG:?}"
	mkdir -p "$REG/files"
	cp "$1" "$REG/files/qrdb-console-$v.tar.gz"
	printf '{"schemaVersion":2,"layers":[{"digest": "sha256:%s"}]}\n' "$(sum "$1")" >"$REG/manifest.json"
	digest="sha256:$(sum "$REG/manifest.json")"
	echo "$digest" >"$REG/tag"
	echo "verify --certificate-identity $WORKFLOW@refs/tags/v$v --certificate-oidc-issuer $ISSUER $ARTIFACT@$digest" >"$REG/signed"
}

# pin VERSION DIGEST SHA256 SIGNER: the tree's pin file, from the real one.
pin() {
	sed -e "s|^CONSOLE_VERSION=.*|CONSOLE_VERSION=$1|" \
		-e "s|^CONSOLE_DIGEST=.*|CONSOLE_DIGEST=$2|" \
		-e "s|^CONSOLE_BUNDLE_SHA256=.*|CONSOLE_BUNDLE_SHA256=$3|" \
		-e "s|^CONSOLE_SIGNER=.*|CONSOLE_SIGNER=$4|" \
		"$ROOT/scripts/console-pins.sh" >"${PINS:?}"
}

# tree ARCHIVE: a fresh tree that pins ARCHIVE, a registry that holds it, and
# a stale console in webui_dist/.
tree() {
	rm -rf "${T:?}"
	mkdir -p "$T/scripts" "$T/test/integration" "$DIST/assets"
	cp "$ROOT/scripts/stage-console.sh" "$ROOT/scripts/tool-pins.sh" "$T/scripts/"
	cp "$D/require-tool" "$T/scripts/require-tool.sh"
	cp "$ROOT/Makefile" "$T/"
	cp "$ROOT/test/integration/features.mk" "$T/test/integration/"
	echo stale >"$DIST/index.html"
	echo stale >"$DIST/assets/old.js"
	publish "$1"
	pin "$VERSION" "$(cat "$REG/tag")" "$(sum "$1")" "$WORKFLOW@refs/tags/v$VERSION"
	: >"$CALLS"
}

# keep ARCHIVE: ARCHIVE lies in bin/console/ as a fetch leaves it.
keep() {
	mkdir -p "$T/bin/console"
	cp "$1" "$KEPT"
}

run() {
	rc=0
	PATH="$D/stubs:$PATH" "$T/scripts/stage-console.sh" "$@" >"$D/out" 2>&1 || rc=$?
}

# make_fetch PATH: make fetch-console in the tree, with PATH. No case may
# install a tool, which require-tool.sh does on github.com alone.
make_fetch() {
	rc=0
	(cd "$T" && PATH="$1" GITHUB_SERVER_URL=https://forge.example "$MAKE" --no-print-directory fetch-console) >"$D/out" 2>&1 || rc=$?
}

dist_files() { find "$DIST" -mindepth 1 2>/dev/null; }

# refused LABEL PATTERN: the last run failed with one line that matches
# PATTERN, left webui_dist/ empty and left no working directory behind.
refused() {
	if [ "$rc" -eq 0 ]; then
		bad "$1: accepted"
	elif [ "$(wc -l <"$D/out")" -ne 1 ] || ! grep -qE "^stage-console: .*$2" "$D/out"; then
		bad "$1: want one line matching '$2', got: $(cat "$D/out")"
	elif [ -n "$(dist_files)" ]; then
		bad "$1: webui_dist/ holds $(dist_files)"
	elif [ -n "$(find "$T" -name '.console.*')" ]; then
		bad "$1: a working directory is left in bin/"
	else
		ok "$1 is refused with one line and leaves webui_dist/ empty"
	fi
}

accepted() {
	if [ "$rc" -eq 0 ]; then ok "$1"; else bad "$1: $(cat "$D/out")"; fi
}

called() { grep -q "^$1" "$CALLS"; }

bundle "$D/good"
GOOD="$D/good.tar.gz"
tar -czf "$GOOD" -C "$D/good" "$TOP"

# ---------------------------------------------------------------------------
# 1. A pinned, signed archive is fetched by digest and staged.
# ---------------------------------------------------------------------------
tree "$GOOD"
run fetch
accepted "fetch takes the pinned, signed archive"
if [ -f "$KEPT" ] && cmp -s "$KEPT" "$GOOD"; then
	ok "fetch keeps the archive in bin/console/"
else
	bad "fetch does not keep the archive in bin/console/"
fi
digest=$(cat "$REG/tag")
if [ "$(grep -c '^oras ' "$CALLS")" -eq 2 ] && ! grep '^oras ' "$CALLS" | grep -qv " $ARTIFACT@$digest\$"; then
	ok "fetch asks oras by the pinned digest and never by a tag"
else
	bad "fetch asks oras otherwise: $(cat "$CALLS")"
fi
if grep -qxF "cosign $(cat "$REG/signed")" "$CALLS"; then
	ok "fetch asks cosign for the pinned signer, issuer and digest"
else
	bad "fetch asks cosign otherwise: $(cat "$CALLS")"
fi

: >"$CALLS"
run stage
accepted "stage takes the fetched archive"
if diff -r "$D/good/$TOP" "$DIST" >"$D/diff" 2>&1; then
	ok "stage unpacks the bundle without its top directory and nothing stale is left"
else
	bad "webui_dist/ is not the bundle: $(cat "$D/diff")"
fi
if [ -s "$CALLS" ]; then bad "stage calls a tool: $(cat "$CALLS")"; else ok "stage calls neither oras nor cosign"; fi
if [ -z "$(find "$T/bin" -name '.console.*')" ]; then ok "stage leaves no working directory"; else bad "stage leaves a working directory"; fi

# ---------------------------------------------------------------------------
# 2. The caller's environment changes nothing: not the pin, and not cosign.
# ---------------------------------------------------------------------------
tree "$GOOD"
export COSIGN_INSECURE_IGNORE_TLOG=true SIGSTORE_ROOT_FILE=/nonexistent CONSOLE_VERSION=9.9.9 CONSOLE_SIGNER=nobody
run fetch
accepted "fetch reads the pin file and not CONSOLE_* variables"
if grep -qE '^(COSIGN_|SIGSTORE_|CONSOLE_)' "$D/cosign.env" || grep -qxF "HOME=${HOME:-}" "$D/cosign.env"; then
	bad "cosign runs with the caller's settings: $(cat "$D/cosign.env")"
else
	ok "cosign runs without the caller's COSIGN_ and SIGSTORE_ variables and home directory"
fi
# A line missing from the pin file is missing, whatever the environment holds.
sed -i '/^CONSOLE_VERSION=/d' "$PINS"
run fetch
refused "fetch with no CONSOLE_VERSION line and one in the environment" "CONSOLE_VERSION '' "
unset COSIGN_INSECURE_IGNORE_TLOG SIGSTORE_ROOT_FILE CONSOLE_VERSION CONSOLE_SIGNER

# ---------------------------------------------------------------------------
# 3. What fetch refuses.
# ---------------------------------------------------------------------------
tree "$GOOD"
keep "$GOOD"
pin "$VERSION" "$(cat "$REG/tag")" "$ZERO" "$WORKFLOW@refs/tags/v$VERSION"
run fetch
refused "fetch of an archive with another SHA-256" "SHA-256 .* not the pinned $ZERO"
if called cosign; then bad "the signature is checked before the archive's SHA-256"; else ok "the archive's SHA-256 is checked before the signature"; fi
if [ -e "$KEPT" ]; then bad "a refused fetch leaves an archive in bin/console/"; else ok "a refused fetch leaves no archive in bin/console/"; fi

tree "$GOOD"
echo "another signature" >"$REG/signed"
run fetch
refused "fetch of an artifact with a refused signature" "no valid signature of .*: Error: no matching signatures"
if [ -e "$KEPT" ]; then bad "an unsigned archive is kept"; else ok "an unsigned archive is not kept"; fi

tree "$GOOD"
echo '{"schemaVersion":2,"layers":[]}' >"$REG/manifest.json"
run fetch
refused "fetch of an artifact that comes under another digest" "digest is sha256:.*, not the $(cat "$REG/tag") asked for"
if called 'oras pull'; then bad "an artifact under another digest is pulled"; else ok "an artifact under another digest is not pulled"; fi

# The pinned bytes, in an artifact whose signed manifest does not list them.
tree "$GOOD"
printf '{"layers":[{"digest":"sha256:%s"}]}\n' "$ZERO" >"$REG/manifest.json"
pin "$VERSION" "sha256:$(sum "$REG/manifest.json")" "$(sum "$GOOD")" "$WORKFLOW@refs/tags/v$VERSION"
run fetch
refused "fetch of an archive the manifest does not list" "does not list the archive"

tree "$GOOD"
mv "$REG/files/$TOP.tar.gz" "$REG/files/other.tar.gz"
run fetch
refused "fetch of an artifact without the archive" "holds no file $TOP.tar.gz"

tree "$GOOD"
: >"$REG/oras-fails"
run fetch
refused "fetch from a registry that is down" "Error: registry is down"

# ---------------------------------------------------------------------------
# 3b. make fetch-console with a release pinned: the tools are asked for at
#     their pinned versions before either runs, and one that is missing or has
#     another version leaves nothing staged and nothing kept.
# ---------------------------------------------------------------------------
tree "$GOOD"
export ORAS_VERSION=v9.9.9 COSIGN_VERSION=v9.9.9
make_fetch "$D/stubs:$PATH"
unset ORAS_VERSION COSIGN_VERSION
accepted "make fetch-console takes the pinned, signed archive"
oras_pin=$(sed -n 's/^ORAS_VERSION=//p' "$ROOT/scripts/tool-pins.sh")
cosign_pin=$(sed -n 's/^COSIGN_VERSION=//p' "$ROOT/scripts/tool-pins.sh")
cat >"$D/tools.want" <<EOF
require-tool oras $oras_pin oras.land/oras/cmd/oras
require-tool cosign $cosign_pin github.com/sigstore/cosign/v3/cmd/cosign
EOF
if head -n 2 "$CALLS" | cmp -s - "$D/tools.want"; then
	ok "make fetch-console requires oras and cosign at their pinned versions before it runs them"
else
	bad "make fetch-console asks for the tools otherwise: $(cat "$CALLS")"
fi

# make_refused LABEL PATTERN: the last make_fetch failed with one line of the
# script that matches PATTERN and left nothing staged, kept or behind.
make_refused() {
	if [ "$rc" -eq 0 ]; then
		bad "$1: accepted"
	elif [ -n "$(dist_files)" ]; then
		bad "$1: webui_dist/ holds $(dist_files)"
	elif [ "$(grep -c '^stage-console: ' "$D/out")" -ne 1 ] || ! grep -qE "^stage-console: .*$2" "$D/out"; then
		bad "$1: want one stage-console line matching '$2', got: $(cat "$D/out")"
	elif [ -e "$KEPT" ] || [ -n "$(find "$T" -name '.console.*')" ]; then
		bad "$1: an archive or a working directory is left in bin/"
	elif called oras || called cosign; then
		bad "$1: a tool runs: $(cat "$CALLS")"
	else
		ok "$1 is refused with one line and leaves nothing staged or kept"
	fi
}
for tool in oras cosign; do
	tree "$GOOD"
	keep "$GOOD"
	: >"$REG/wrong-$tool"
	make_fetch "$D/stubs:$PATH"
	make_refused "make fetch-console with another version of $tool" "$tool is version 0.0.1, not the pinned v"
done
# The real require-tool.sh, with tools that report the pinned versions as a
# `go install` build of each does, and then with neither tool on PATH.
printf 'Version:    %s+unreleased\nGo version: go1.27.5\n' "${oras_pin#v}" >"$D/oras.version"
printf 'cosign: A tool\n\nGitVersion:    %s\nGoVersion:     go1.27.5\n' "$cosign_pin" >"$D/cosign.version"
tree "$GOOD"
cp "$ROOT/scripts/require-tool.sh" "$T/scripts/"
make_fetch "$D/stubs:/usr/bin:/bin"
accepted "make fetch-console takes oras and cosign as go install builds them at their pins"
printf 'GitVersion:    v0.0.1\n' >"$D/cosign.version"
tree "$GOOD"
keep "$GOOD"
cp "$ROOT/scripts/require-tool.sh" "$T/scripts/"
make_fetch "$D/stubs:/usr/bin:/bin"
make_refused "make fetch-console with a cosign that reports another version" "cosign is version v0.0.1, not the pinned v"
tree "$GOOD"
keep "$GOOD"
cp "$ROOT/scripts/require-tool.sh" "$T/scripts/"
make_fetch /usr/bin:/bin
make_refused "make fetch-console without oras" "oras is not installed"

# ---------------------------------------------------------------------------
# 4. A pin file that pins nothing, or half a release.
# ---------------------------------------------------------------------------
for command in fetch stage; do
	tree "$GOOD"
	keep "$GOOD"
	pin none none none none
	run "$command"
	refused "$command with CONSOLE_VERSION=none" "CONSOLE_VERSION is none"
	if [ -s "$CALLS" ]; then bad "$command with none calls a tool"; else ok "$command with none calls no tool"; fi

	digest=$(cat "$REG/tag")
	signer="$WORKFLOW@refs/tags/v$VERSION"
	tree "$GOOD"
	pin "$VERSION" none "$(sum "$GOOD")" "$signer"
	run "$command"
	refused "$command with a version and no digest" "CONSOLE_DIGEST 'none'"
	tree "$GOOD"
	pin "$VERSION" "$digest" none "$signer"
	run "$command"
	refused "$command with a version and no checksum" "CONSOLE_BUNDLE_SHA256 'none'"
	tree "$GOOD"
	pin "$VERSION" "$digest" "$(sum "$GOOD")" "$WORKFLOW@refs/tags/v1.2.2"
	run "$command"
	refused "$command with the signer of another release" "CONSOLE_SIGNER "
	tree "$GOOD"
	pin latest "$digest" "$(sum "$GOOD")" "$WORKFLOW@refs/tags/vlatest"
	run "$command"
	refused "$command with a version that is a word" "CONSOLE_VERSION 'latest'"
	tree "$GOOD"
	sed -i "s|^CONSOLE_ARTIFACT=.*|CONSOLE_ARTIFACT=$ARTIFACT:v$VERSION|" "$PINS"
	run "$command"
	refused "$command with a tag in the artifact's name" "without a tag"
done

# ---------------------------------------------------------------------------
# 5. What stage refuses. Each archive is the pinned one, so only its entries
#    can stop it.
# ---------------------------------------------------------------------------
tree "$GOOD"
run stage
refused "stage with nothing fetched" "run make fetch-console"

tree "$GOOD"
printf 'x' | cat "$GOOD" - >"$D/changed.tar.gz"
keep "$D/changed.tar.gz"
run stage
refused "stage of an archive changed after the fetch" "SHA-256 .* not the pinned"

# The archive in bin/console/ becomes another one as soon as its checksum was
# taken: what is unpacked is what was checked.
mkdir -p "$D/swap"
bundle "$D/other"
printf 'console.log("other");\n' >"$D/other/$TOP/assets/index.js"
tar -czf "$D/other.tar.gz" -C "$D/other" "$TOP"
cat >"$D/swap/sha256sum" <<EOF
#!/bin/sh
'$(command -v sha256sum)' "\$@"
cp '$D/other.tar.gz' '$KEPT'
EOF
chmod +x "$D/swap/sha256sum"
tree "$GOOD"
keep "$GOOD"
rc=0
PATH="$D/swap:$PATH" "$T/scripts/stage-console.sh" stage >"$D/out" 2>&1 || rc=$?
accepted "stage takes an archive that is replaced after its checksum was taken"
if ! cmp -s "$KEPT" "$D/other.tar.gz"; then
	bad "the archive in bin/console/ was not replaced: the case shows nothing"
elif diff -r "$D/good/$TOP" "$DIST" >"$D/diff" 2>&1; then
	ok "stage unpacks the bytes it checked"
else
	bad "stage unpacks other bytes than it checked: $(cat "$D/diff")"
fi

# GNU tar takes options from TAR_OPTIONS: none of the caller's reaches it.
tree "$GOOD"
keep "$GOOD"
export TAR_OPTIONS="--exclude=assets"
run stage
unset TAR_OPTIONS
accepted "stage takes the archive with TAR_OPTIONS in the environment"
if diff -r "$D/good/$TOP" "$DIST" >"$D/diff" 2>&1; then
	ok "stage unpacks every file whatever TAR_OPTIONS says"
else
	bad "TAR_OPTIONS changes what stage unpacks: $(cat "$D/diff")"
fi

# entry_refused LABEL PATTERN ARCHIVE
entry_refused() {
	tree "$3"
	keep "$3"
	run stage
	refused "stage of $1" "$2"
}

printf 'secret\n' >"$D/outside"

bundle "$D/symlink"
ln -s "$D/outside" "$D/symlink/$TOP/assets/link.js"
tar -czf "$D/symlink.tar.gz" -C "$D/symlink" "$TOP"
entry_refused "an archive with a symbolic link" "a link or a special file: l" "$D/symlink.tar.gz"

bundle "$D/hardlink"
ln "$D/hardlink/$TOP/index.html" "$D/hardlink/$TOP/other.html"
tar -czf "$D/hardlink.tar.gz" -C "$D/hardlink" "$TOP"
entry_refused "an archive with a hard link" "a link or a special file: h" "$D/hardlink.tar.gz"

bundle "$D/fifo"
mkfifo "$D/fifo/$TOP/pipe"
tar -czf "$D/fifo.tar.gz" -C "$D/fifo" "$TOP"
entry_refused "an archive with a named pipe" "a link or a special file: p" "$D/fifo.tar.gz"

tar -P -czf "$D/absolute.tar.gz" -C "$D/good" "$TOP" "$D/outside"
entry_refused "an archive with an absolute path" "an absolute path: $D/outside" "$D/absolute.tar.gz"

tar -P -czf "$D/dotdot.tar.gz" --transform "s|^outside\$|$TOP/../../escaped|" -C "$D/good" "$TOP" -C "$D" outside
entry_refused "an archive with a path that climbs out" "leaves its top directory: $TOP/../../escaped" "$D/dotdot.tar.gz"

tar -czf "$D/beside.tar.gz" -C "$D/good" "$TOP" -C "$D" outside
entry_refused "an archive with a path beside its top directory" "outside its top directory $TOP/: outside" "$D/beside.tar.gz"

tar -czf "$D/flat.tar.gz" -C "$D/good/$TOP" .
entry_refused "an archive without a top directory" "outside its top directory $TOP/: ./" "$D/flat.tar.gz"

bundle "$D/noindex"
rm "$D/noindex/$TOP/index.html"
tar -czf "$D/noindex.tar.gz" -C "$D/noindex" "$TOP"
entry_refused "an archive without index.html" "holds no $TOP/index.html" "$D/noindex.tar.gz"

echo "not an archive" >"$D/text.tar.gz"
entry_refused "a file that is no archive" "not a readable archive" "$D/text.tar.gz"

if [ -z "$(find "$D" -name escaped)" ] && [ "$(cat "$D/outside")" = secret ]; then
	ok "no refused archive wrote outside the working directory"
else
	bad "a refused archive wrote outside the working directory"
fi

# ---------------------------------------------------------------------------
# 6. bump pins a release: all six values, or none.
# ---------------------------------------------------------------------------
NEXT=2.0.0-rc.1
NEXT_TOP="qrdb-console-$NEXT"
mkdir "$D/next"
cp -r "$D/good/$TOP" "$D/next/$NEXT_TOP"
tar -czf "$D/next.tar.gz" -C "$D/next" "$NEXT_TOP"

# next_tree: a tree that pins nothing and a registry with release NEXT.
next_tree() {
	tree "$GOOD"
	pin none none none none
	publish "$D/next.tar.gz" "$NEXT"
	cp "$PINS" "$D/pins.before"
}

next_tree
run bump "v$NEXT"
accepted "bump takes a signed release"
digest=$(cat "$REG/tag")
cat >"$D/pins.want" <<EOF
CONSOLE_VERSION=$NEXT
CONSOLE_ARTIFACT=$ARTIFACT
CONSOLE_DIGEST=$digest
CONSOLE_BUNDLE_SHA256=$(sum "$D/next.tar.gz")
CONSOLE_SIGNER=$WORKFLOW@refs/tags/v$NEXT
CONSOLE_SIGNER_ISSUER=$ISSUER
EOF
grep -v '^#' "$PINS" | grep -v '^$' >"$D/pins.got"
if cmp -s "$D/pins.want" "$D/pins.got"; then
	ok "bump writes the six values"
else
	bad "bump writes: $(cat "$D/pins.got")"
fi
grep '^#' "$D/pins.before" >"$D/comments.before"
if grep '^#' "$PINS" | cmp -s - "$D/comments.before"; then ok "bump keeps the pin file's comments"; else bad "bump changes the pin file's comments"; fi
if [ "$(grep -c ":v$NEXT" "$CALLS")" -eq 1 ] && grep -qxF "oras resolve $ARTIFACT:v$NEXT" "$CALLS"; then
	ok "bump reads the tag once, for its digest, and pulls by the digest"
else
	bad "bump asks: $(cat "$CALLS")"
fi
run fetch
accepted "fetch takes what bump pinned"
run stage
accepted "stage takes what bump pinned"

# bump_refused LABEL PATTERN [VERSION]
bump_refused() {
	run bump "${3-$NEXT}"
	if [ "$rc" -eq 0 ]; then
		bad "bump $1: accepted"
	elif [ "$(wc -l <"$D/out")" -ne 1 ] || ! grep -qE "^stage-console: .*$2" "$D/out"; then
		bad "bump $1: want one line matching '$2', got: $(cat "$D/out")"
	elif ! cmp -s "$PINS" "$D/pins.before"; then
		bad "bump $1 changes the pin file"
	else
		ok "bump $1 is refused with one line and changes no pin"
	fi
}

next_tree
echo "another signature" >"$REG/signed"
bump_refused "to a release with a refused signature" "no valid signature"
next_tree
echo '{"layers":[]}' >"$REG/manifest.json"
bump_refused "to a release that comes under another digest" "asked for"
next_tree
printf 'x' >>"$REG/files/$NEXT_TOP.tar.gz"
bump_refused "to a release whose manifest does not list the archive" "does not list the archive"
next_tree
: >"$REG/oras-fails"
bump_refused "with a registry that is down" "Error: registry is down"
next_tree
echo latest >"$REG/tag"
bump_refused "to a tag with no digest" "names no sha256: digest"
next_tree
sed -i '/^CONSOLE_SIGNER_ISSUER=/p' "$PINS"
cp "$PINS" "$D/pins.before"
bump_refused "of a pin file with a value twice" "one line for CONSOLE_SIGNER_ISSUER"
for tool in oras cosign; do
	next_tree
	: >"$REG/wrong-$tool"
	bump_refused "with another version of $tool" "$tool is version 0.0.1, not the pinned v"
	if called oras || called cosign; then
		bad "bump with another version of $tool runs a tool: $(cat "$CALLS")"
	else
		ok "bump with another version of $tool runs neither tool"
	fi
done
for version in none latest 1.2 '' '1.2.3|x' '1.2.3
CONSOLE_SIGNER=x'; do
	next_tree
	run bump "$version"
	if [ "$rc" -ne 0 ] && cmp -s "$PINS" "$D/pins.before" && [ ! -s "$CALLS" ]; then
		ok "bump to '$(printf '%s' "$version" | tr '\n' ' ')' is refused before any call"
	else
		bad "bump to '$version': rc=$rc $(cat "$D/out")"
	fi
done

# ---------------------------------------------------------------------------
# 7. Two runs in one checkout. The first is a make target that embeds the
#    console, and its compiler is a stub: it waits until the second run has
#    ended or says that it waits, and then copies webui_dist/, which is what a
#    compile would embed.
# ---------------------------------------------------------------------------
cat >"$D/stubs/stub-go" <<EOF
#!/bin/sh
D='$D'
EOF
cat >>"$D/stubs/stub-go" <<'EOF'
[ "$1" = build ] || exit 0
: >"$D/compiling"
n=0
until [ -e "$D/second.done" ] || grep -q '^waiting for ' "$D/second.out" 2>/dev/null || [ "$n" -ge 300 ]; do
	sleep 0.1
	n=$((n + 1))
done
mkdir -p "$D/embedded"
cp -r cmd/qrdbd/webui_dist "$D/embedded/$$"
while [ "$1" != -o ]; do shift; done
mkdir -p "$(dirname "$2")"
echo binary >"$2"
EOF
chmod +x "$D/stubs/stub-go"

# wait_for FILE: FILE is there, after 30 seconds at most.
wait_for() {
	n=0
	while [ ! -e "$1" ] && [ "$n" -lt 300 ]; do
		sleep 0.1
		n=$((n + 1))
	done
	[ -e "$1" ]
}

# start_first TARGET ARG...: a fresh tree with the archive kept, and make
# TARGET in it, in the background, up to its first compile.
start_first() {
	tree "$GOOD"
	keep "$GOOD"
	printf '#!/bin/sh\n' >"$T/scripts/check-release-artifacts.sh"
	chmod +x "$T/scripts/check-release-artifacts.sh"
	rm -rf "${D:?}/embedded" "${D:?}/compiling" "${D:?}/second.done" "${D:?}/second.out"
	(cd "$T" && PATH="$D/stubs:$PATH" "$MAKE" --no-print-directory GO=stub-go "$@") >"$D/first.out" 2>&1 &
	first=$!
	wait_for "$D/compiling" || bad "make $1 compiles nothing: $(cat "$D/first.out")"
}

# first_embeds LABEL COMPILES: the first run succeeds, and each of its COMPILES
# compiles found the whole bundle.
first_embeds() {
	rc=0
	wait "$first" || rc=$?
	differ=
	compiles=0
	for embedded in "$D/embedded"/*; do
		[ -d "$embedded" ] || continue
		compiles=$((compiles + 1))
		diff -r "$D/good/$TOP" "$embedded" >"$D/diff" 2>&1 || differ=$(cat "$D/diff")
	done
	if [ "$rc" -eq 0 ] && [ "$compiles" -eq "$2" ] && [ -z "$differ" ]; then
		ok "$1 embeds the bundle it staged"
	else
		bad "$1: rc=$rc, $compiles compiles, $differ $(cat "$D/first.out")"
	fi
}

# second COMMAND...: runs COMMAND in the tree and leaves its status in rc.
second() {
	rc=0
	(cd "$T" && PATH="$D/stubs:$PATH" "$@") >"$D/second.out" 2>&1 || rc=$?
	: >"$D/second.done"
}

# during LABEL COMPILES TARGET ARG...: a fetch while make TARGET compiles.
during() {
	label=$1
	compiles_want=$2
	shift 2
	start_first "$@"
	second "$MAKE" --no-print-directory fetch-console
	second_rc=$rc
	first_embeds "$label, with a fetch at the same time," "$compiles_want"
	if [ "$second_rc" -eq 0 ] && [ -z "$(dist_files)" ] && cmp -s "$KEPT" "$GOOD"; then
		ok "the fetch during $label does its work afterwards"
	else
		bad "the fetch during $label: rc=$second_rc $(cat "$D/second.out")"
	fi
}
during "make build-server-webui" 1 build-server-webui GO_BUILD_TAGS=
during "make build-server WITH_WEBUI=1" 1 build-server WITH_WEBUI=1 GO_BUILD_TAGS=
during "make release-cross WITH_WEBUI=1" 4 release-cross PLATFORM=linux/amd64 WITH_WEBUI=1 GO_BUILD_TAGS=
during "make release-artifacts WITH_WEBUI=1" 8 release-artifacts WITH_WEBUI=1 GO_BUILD_TAGS= "RELEASE_PLATFORMS=linux/amd64 linux/arm64"

# A second build that is refused: it empties webui_dist/, but only once the
# first has ended.
start_first build-server-webui GO_BUILD_TAGS=
rm "${KEPT:?}"
second "$MAKE" --no-print-directory GO=stub-go build-server-webui GO_BUILD_TAGS=
second_rc=$rc
first_embeds "make build-server-webui, with a refused build at the same time," 1
if [ "$second_rc" -ne 0 ] && grep -q '^stage-console: .*run make fetch-console' "$D/second.out" && [ -z "$(dist_files)" ]; then
	ok "the refused build leaves webui_dist/ empty afterwards"
else
	bad "the refused build: rc=$second_rc $(cat "$D/second.out")"
fi

# A run that is ended while it waits has no lock, so it changes nothing.
start_first build-server-webui GO_BUILD_TAGS=
"$T/scripts/stage-console.sh" stage >"$D/stopped.out" 2>&1 &
stopped=$!
n=0
until grep -q '^waiting for ' "$D/stopped.out" || [ "$n" -ge 300 ]; do
	sleep 0.1
	n=$((n + 1))
done
kill -TERM "$stopped" || bad "a second run of stage does not wait: $(cat "$D/stopped.out")"
: >"$D/second.done"
first_embeds "make build-server-webui, with a run that is stopped as it waits," 1
rc=0
wait "$stopped" || rc=$?
if [ "$rc" -eq 143 ] && diff -r "$D/good/$TOP" "$DIST" >"$D/diff" 2>&1; then
	ok "a run that is stopped as it waits leaves webui_dist/ as it is"
else
	bad "a run that is stopped as it waits: rc=$rc $(cat "$D/stopped.out" "$D/diff")"
fi

# The command of stage: its status is the script's, and a failed compile is no
# refusal. No working directory is left while it runs.
tree "$GOOD"
keep "$GOOD"
run stage -- sh -c "ls -A '$T/bin'; exit 7"
if [ "$rc" -eq 7 ] && [ -f "$DIST/index.html" ] && ! grep -q '^\.console' "$D/out"; then
	ok "stage runs a command after the staging and exits with its status"
else
	bad "stage with a command: rc=$rc $(cat "$D/out")"
fi

# Without flock two runs cannot be kept apart: no run is let through.
mkdir "$D/noflock"
for tool in cat cp cut dirname grep head mkdir mktemp mv rm rmdir sh sha256sum tail tar; do
	ln -s "$(command -v "$tool")" "$D/noflock/$tool"
done
for command in fetch stage; do
	tree "$GOOD"
	keep "$GOOD"
	rc=0
	PATH="$D/noflock" "$T/scripts/stage-console.sh" "$command" >"$D/out" 2>&1 || rc=$?
	refused "$command without flock" "flock\(1\) is not installed"
done

# ---------------------------------------------------------------------------
# 8. No other command and no flag.
# ---------------------------------------------------------------------------
tree "$GOOD"
# usage_refused ARG...: stage-console.sh prints its usage for these arguments
# and calls nothing.
usage_refused() {
	run "$@"
	if [ "$rc" -eq 2 ] && [ ! -s "$CALLS" ]; then
		ok "'stage-console.sh $*' prints the usage"
	else
		bad "'stage-console.sh $*': rc=$rc $(cat "$D/out")"
	fi
}
usage_refused
usage_refused unstage
usage_refused stage --force
usage_refused stage --
usage_refused stage true
usage_refused fetch 1.2.3
usage_refused bump

printf '\n%d passed, %d failed\n' "$pass" "$fail"
[ "$fail" -eq 0 ]
