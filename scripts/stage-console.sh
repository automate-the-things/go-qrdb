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
# stage-console.sh: bring the console bundle that scripts/console-pins.sh pins
# into cmd/qrdbd/webui_dist/, where a webui build embeds it.
#
#   fetch            require oras and cosign at their pinned versions, pull the
#                    pinned artifact by digest, check the digest, the archive's
#                    checksum and the signature, and keep the archive in
#                    bin/console/
#   stage            copy the kept archive, check the copy's checksum again and
#                    unpack it into cmd/qrdbd/webui_dist/; runs neither tool and
#                    needs no network
#   stage -- <command> [<argument>...]
#                    stage, then run the command, a compile of cmd/qrdbd, before
#                    another fetch or stage can touch what it embeds
#   bump <version>   check a release as fetch does and pin it
#
# A refusal is one line on stderr. After a refused fetch or stage
# cmd/qrdbd/webui_dist/ is empty, so the compile that would follow fails too.
# No variable or flag skips a check or names another bundle: the pin file is
# the only input, beside scripts/tool-pins.sh for the two tools.
#
# fetch and stage hold one lock of the checkout, flock(1) on cmd/qrdbd/, from
# before they empty webui_dist/ until they end, and stage until its command
# ends. One that finds the lock taken says so and waits.

set -eu
LC_ALL=C
export LC_ALL
# GNU tar reads options from TAR_OPTIONS, and one of them can leave files out.
unset TAR_OPTIONS

ROOT=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
PINS="$ROOT/scripts/console-pins.sh"
DIST="$ROOT/cmd/qrdbd/webui_dist"
KEPT="$ROOT/bin/console"
# The workflow of qrdb-console that signs a release, at the release's tag.
SIGNER_WORKFLOW=https://github.com/automate-the-things/qrdb-console/.github/workflows/release.yml

WORK=
EMPTY_ON_FAILURE=

refuse() {
	printf 'stage-console: %s\n' "$*" >&2
	exit 1
}

usage() {
	echo "usage: stage-console.sh fetch | stage [-- <command>...] | bump <version>" >&2
	exit 2
}

empty_dist() {
	rm -rf "${DIST:?}"
	mkdir -p "${DIST:?}"
}

# take_lock waits for the checkout's lock and then lets a failure empty
# webui_dist/. Descriptor 9 holds the lock: it ends with the last process that
# has it open. The directory is locked itself, so there is no lock file that a
# make clean could remove under its holder. Without flock no run gets past
# this, so webui_dist/ is emptied as by any other refusal.
take_lock() {
	command -v flock >/dev/null 2>&1 || {
		EMPTY_ON_FAILURE=1
		refuse "flock(1) is not installed: two builds of this checkout could not be kept apart"
	}
	exec 9<"$ROOT/cmd/qrdbd"
	flock -n 9 2>/dev/null || {
		echo "waiting for another fetch or webui build of this checkout to end" >&2
		flock 9 2>/dev/null || refuse "flock(1) cannot lock cmd/qrdbd/"
	}
	EMPTY_ON_FAILURE=1
}

cleanup() {
	rc=$?
	[ -z "$WORK" ] || rm -rf "${WORK:?}"
	if [ "$rc" -ne 0 ] && [ -n "$EMPTY_ON_FAILURE" ]; then
		empty_dist
	fi
	exit "$rc"
}
trap cleanup EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

# matches VALUE REGEX: VALUE is one line of plain characters and all of it
# matches REGEX.
matches() {
	case $1 in
	'' | *[!0-9A-Za-z.:/@_-]*) return 1 ;;
	esac
	printf '%s\n' "$1" | grep -qxE -- "$2"
}

is_version() { matches "$1" '[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z]+([.-][0-9A-Za-z]+)*)?'; }
is_digest() { matches "$1" 'sha256:[0-9a-f]{64}'; }

sum_of() { sha256sum <"$1" | cut -c1-64; }

# load_pins reads the pin file. The names are unset first, so a value missing
# from the file is missing and never the environment's.
load_pins() {
	unset CONSOLE_VERSION CONSOLE_ARTIFACT CONSOLE_DIGEST \
		CONSOLE_BUNDLE_SHA256 CONSOLE_SIGNER CONSOLE_SIGNER_ISSUER
	# shellcheck source=scripts/console-pins.sh
	. "$PINS"
	matches "${CONSOLE_ARTIFACT:-}" '[a-z0-9.-]+(/[a-z0-9._-]+)+' ||
		refuse "CONSOLE_ARTIFACT '${CONSOLE_ARTIFACT:-}' in scripts/console-pins.sh is not a repository without a tag"
	matches "${CONSOLE_SIGNER_ISSUER:-}" 'https://[0-9A-Za-z./_-]+' ||
		refuse "CONSOLE_SIGNER_ISSUER '${CONSOLE_SIGNER_ISSUER:-}' in scripts/console-pins.sh is not an https URL"
}

# require_release refuses a pin file that pins no release, or half of one.
require_release() {
	[ "${CONSOLE_VERSION:-}" != none ] ||
		refuse "no console release is pinned: CONSOLE_VERSION is none in scripts/console-pins.sh"
	is_version "${CONSOLE_VERSION:-}" ||
		refuse "CONSOLE_VERSION '${CONSOLE_VERSION:-}' in scripts/console-pins.sh is not a version"
	is_digest "${CONSOLE_DIGEST:-}" ||
		refuse "CONSOLE_DIGEST '${CONSOLE_DIGEST:-}' in scripts/console-pins.sh is not a sha256: digest"
	is_digest "sha256:${CONSOLE_BUNDLE_SHA256:-}" ||
		refuse "CONSOLE_BUNDLE_SHA256 '${CONSOLE_BUNDLE_SHA256:-}' in scripts/console-pins.sh is not a SHA-256"
	[ "${CONSOLE_SIGNER:-}" = "$SIGNER_WORKFLOW@refs/tags/v$CONSOLE_VERSION" ] ||
		refuse "CONSOLE_SIGNER '${CONSOLE_SIGNER:-}' in scripts/console-pins.sh is not $SIGNER_WORKFLOW@refs/tags/v$CONSOLE_VERSION"
}

make_work() {
	mkdir -p "$ROOT/bin"
	WORK=$(mktemp -d "$ROOT/bin/.console.XXXXXX")
}

# require_pinned_tool BINARY PIN MODULE: scripts/require-tool.sh finds BINARY at
# exactly PIN; its first FAIL line is the refusal's one line.
require_pinned_tool() {
	"$ROOT/scripts/require-tool.sh" "$1" "$2" "$3" </dev/null >"$WORK/log" 2>&1 || {
		grep '^FAIL: ' "$WORK/log" >"$WORK/refusal" || last_line "$WORK/log" >"$WORK/refusal"
		refuse "$1 is not there at the pinned version '$2': $(head -n 1 "$WORK/refusal")"
	}
}

# require_pinned_tools requires oras and cosign at the versions of
# scripts/tool-pins.sh, whatever the environment names.
require_pinned_tools() {
	unset ORAS_VERSION COSIGN_VERSION
	# shellcheck source=scripts/tool-pins.sh
	. "$ROOT/scripts/tool-pins.sh"
	require_pinned_tool oras "${ORAS_VERSION:-}" oras.land/oras/cmd/oras
	require_pinned_tool cosign "${COSIGN_VERSION:-}" github.com/sigstore/cosign/v3/cmd/cosign
}

# last_line prints the last line of a tool's output, for a refusal's one line.
last_line() { grep -v '^[[:space:]]*$' "$1" | tail -n 1; }

# pull gets the artifact of CONSOLE_DIGEST into $WORK/artifact, by digest, and
# leaves its archive's checksum in GOT_SHA256. The digest is computed here from
# the manifest's bytes, and the manifest must list the archive, so the archive
# is the one the signed digest covers whatever the tool reports.
pull() {
	ref="$CONSOLE_ARTIFACT@$CONSOLE_DIGEST"
	archive="qrdb-console-$CONSOLE_VERSION.tar.gz"
	mkdir "$WORK/artifact"
	oras manifest fetch --output "$WORK/manifest.json" "$ref" </dev/null >"$WORK/log" 2>&1 ||
		refuse "oras cannot fetch the manifest of $ref: $(last_line "$WORK/log")"
	[ -f "$WORK/manifest.json" ] || refuse "oras wrote no manifest for $ref"
	got="sha256:$(sum_of "$WORK/manifest.json")"
	[ "$got" = "$CONSOLE_DIGEST" ] ||
		refuse "the artifact's digest is $got, not the $CONSOLE_DIGEST asked for"
	oras pull --output "$WORK/artifact" "$ref" </dev/null >"$WORK/log" 2>&1 ||
		refuse "oras cannot pull $ref: $(last_line "$WORK/log")"
	if [ ! -f "$WORK/artifact/$archive" ] || [ -L "$WORK/artifact/$archive" ]; then
		refuse "the artifact $ref holds no file $archive"
	fi
	GOT_SHA256=$(sum_of "$WORK/artifact/$archive")
}

# check_archive_sum compares the checksum GOT_SHA256 with the pin.
check_archive_sum() {
	[ "$GOT_SHA256" = "$CONSOLE_BUNDLE_SHA256" ] ||
		refuse "the SHA-256 of qrdb-console-$CONSOLE_VERSION.tar.gz is $GOT_SHA256, not the pinned $CONSOLE_BUNDLE_SHA256"
}

check_manifest_lists_archive() {
	grep -qE "\"digest\"[[:space:]]*:[[:space:]]*\"sha256:$GOT_SHA256\"" "$WORK/manifest.json" ||
		refuse "the manifest $CONSOLE_DIGEST does not list the archive with SHA-256 $GOT_SHA256"
}

# verify_signature requires the signature of CONSOLE_SIGNER over the digest.
# cosign reads its flags and its root of trust from COSIGN_* and SIGSTORE_*
# variables and from the home directory too, so it runs with an environment of
# its own and an empty home: nothing of the caller's can turn a check off.
verify_signature() {
	mkdir "$WORK/home"
	env -i PATH="$PATH" HOME="$WORK/home" TMPDIR="$WORK" \
		DOCKER_CONFIG="${DOCKER_CONFIG:-${HOME:-/}/.docker}" \
		HTTPS_PROXY="${HTTPS_PROXY:-${https_proxy:-}}" \
		NO_PROXY="${NO_PROXY:-${no_proxy:-}}" \
		cosign verify \
		--certificate-identity "$CONSOLE_SIGNER" \
		--certificate-oidc-issuer "$CONSOLE_SIGNER_ISSUER" \
		"$CONSOLE_ARTIFACT@$CONSOLE_DIGEST" </dev/null >"$WORK/log" 2>&1 ||
		refuse "$CONSOLE_ARTIFACT@$CONSOLE_DIGEST has no valid signature of $CONSOLE_SIGNER: $(last_line "$WORK/log")"
}

# check_entries refuses an archive with an entry that is not a plain file or a
# directory below qrdb-console-<version>/. It reads the listing: nothing is
# unpacked yet.
check_entries() {
	top="qrdb-console-$CONSOLE_VERSION"
	if ! tar -tvzf "$1" >"$WORK/entries" 2>"$WORK/log" || ! tar -tzf "$1" >"$WORK/names" 2>"$WORK/log"; then
		refuse "$(basename "$1") is not a readable archive: $(last_line "$WORK/log")"
	fi
	while IFS= read -r entry; do
		case $entry in
		[!d-]* | *' -> '* | *' link to '*)
			refuse "the archive holds a link or a special file: $entry" ;;
		esac
	done <"$WORK/entries"
	while IFS= read -r name; do
		case $name in
		/*) refuse "the archive holds an absolute path: $name" ;;
		.. | ../* | */.. | */../*) refuse "the archive holds a path that leaves its top directory: $name" ;;
		"$top" | "$top"/*) ;;
		*) refuse "the archive holds a path outside its top directory $top/: $name" ;;
		esac
	done <"$WORK/names"
	[ ! -s "$WORK/log" ] || refuse "tar warns about the archive: $(last_line "$WORK/log")"
}

fetch() {
	take_lock
	empty_dist
	rm -rf "${KEPT:?}"
	load_pins
	require_release
	make_work
	require_pinned_tools
	pull
	check_archive_sum
	check_manifest_lists_archive
	verify_signature
	mkdir -p "$KEPT"
	mv "$WORK/artifact/$archive" "${KEPT:?}/$archive"
	echo "fetched $archive ($CONSOLE_DIGEST), signed by $CONSOLE_SIGNER"
}

# stage [COMMAND ARGUMENT...]
stage() {
	take_lock
	empty_dist
	load_pins
	require_release
	archive="$KEPT/qrdb-console-$CONSOLE_VERSION.tar.gz"
	[ -f "$archive" ] || refuse "bin/console/$(basename "$archive") is not there: run make fetch-console"
	make_work
	# The checksum, the listing and the unpacking read one private copy, so a
	# change in bin/console/ cannot come between them.
	copy="$WORK/$(basename "$archive")"
	cp "$archive" "$copy" 2>"$WORK/log" ||
		refuse "bin/console/$(basename "$archive") cannot be read: $(last_line "$WORK/log")"
	GOT_SHA256=$(sum_of "$copy")
	check_archive_sum
	check_entries "$copy"
	mkdir "$WORK/tree"
	tar -xzf "$copy" -C "$WORK/tree" --no-same-owner --no-same-permissions </dev/null >"$WORK/log" 2>&1 ||
		refuse "the archive does not unpack: $(last_line "$WORK/log")"
	[ -f "$WORK/tree/$top/index.html" ] || refuse "the archive holds no $top/index.html"
	rmdir "${DIST:?}"
	mv "$WORK/tree/$top" "${DIST:?}"
	echo "staged qrdb-console $CONSOLE_VERSION in cmd/qrdbd/webui_dist/"
	[ $# -gt 0 ] || return 0
	# The command replaces this script and keeps descriptor 9, so the lock is
	# held for exactly as long as it runs. No trap runs after it.
	rm -rf "${WORK:?}"
	WORK=
	EMPTY_ON_FAILURE=
	exec "$@"
}

# bump pins the release v<version>. The release's tag is read once, for its
# digest; everything after that asks by the digest.
bump() {
	version=${1#v}
	is_version "$version" || refuse "'$1' is not a version"
	load_pins
	make_work
	require_pinned_tools
	CONSOLE_VERSION=$version
	CONSOLE_SIGNER="$SIGNER_WORKFLOW@refs/tags/v$version"
	CONSOLE_DIGEST=$(oras resolve "$CONSOLE_ARTIFACT:v$version" </dev/null 2>"$WORK/log") ||
		refuse "oras cannot read the digest of $CONSOLE_ARTIFACT:v$version: $(last_line "$WORK/log")"
	is_digest "$CONSOLE_DIGEST" || refuse "oras names no sha256: digest for $CONSOLE_ARTIFACT:v$version"
	pull
	CONSOLE_BUNDLE_SHA256=$GOT_SHA256
	check_manifest_lists_archive
	verify_signature
	require_release
	for name in CONSOLE_VERSION CONSOLE_ARTIFACT CONSOLE_DIGEST CONSOLE_BUNDLE_SHA256 CONSOLE_SIGNER CONSOLE_SIGNER_ISSUER; do
		[ "$(grep -c "^$name=" "$PINS")" = 1 ] || refuse "scripts/console-pins.sh does not have one line for $name"
	done
	sed -e "s|^CONSOLE_VERSION=.*|CONSOLE_VERSION=$CONSOLE_VERSION|" \
		-e "s|^CONSOLE_ARTIFACT=.*|CONSOLE_ARTIFACT=$CONSOLE_ARTIFACT|" \
		-e "s|^CONSOLE_DIGEST=.*|CONSOLE_DIGEST=$CONSOLE_DIGEST|" \
		-e "s|^CONSOLE_BUNDLE_SHA256=.*|CONSOLE_BUNDLE_SHA256=$CONSOLE_BUNDLE_SHA256|" \
		-e "s|^CONSOLE_SIGNER=.*|CONSOLE_SIGNER=$CONSOLE_SIGNER|" \
		-e "s|^CONSOLE_SIGNER_ISSUER=.*|CONSOLE_SIGNER_ISSUER=$CONSOLE_SIGNER_ISSUER|" \
		"$PINS" >"${WORK:?}/pins"
	mv "$WORK/pins" "${PINS:?}"
	echo "pinned qrdb-console $CONSOLE_VERSION ($CONSOLE_DIGEST)"
}

case ${1:-} in
fetch)
	[ $# -eq 1 ] || usage
	fetch
	;;
stage)
	shift
	if [ $# -gt 0 ]; then
		[ "$1" = -- ] && [ $# -gt 1 ] || usage
		shift
	fi
	stage "$@"
	;;
bump)
	[ $# -eq 2 ] || usage
	bump "$2"
	;;
*) usage ;;
esac
