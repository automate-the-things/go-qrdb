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
# check-proto-breaking.sh: fail a breaking protobuf change that does not raise
# capabilities.WireVersion (#1778).
#
# Usage:
#   check-proto-breaking.sh [<base-rev>]
#       Compare the working tree's .proto files with those at <base-rev>
#       (default $PROTO_BREAKING_BASE, else HEAD^1). CI checks out with
#       fetch-depth: 2, so HEAD^1 is the commit the change lands on.
#   check-proto-breaking.sh --dirs <base-dir> <current-dir>
#       Compare two staged trees, each holding public/ and internal/ proto
#       roots and a wire_version.go. The fixtures under
#       test/buildgates/testdata/protobreaking use this form.
#
# Every tracked .proto outside a testdata directory is checked. Files under
# sdk/go/proto stage into the public/ module, so their import paths stay
# qrdb/v1/...; every other file stages into internal/ at its repository path,
# as `make proto` imports it with -I .
#
# buf breaking runs with the FILE rules. A finding passes only when the
# WireVersion constant in pkg/capabilities/wire_version.go rose between the two
# trees; a base without that file counts as wire version 0. A lowered
# WireVersion fails with or without a finding.
#
# buf is pinned by BUF_VERSION in scripts/tool-pins.sh and baked into the CI
# toolchain image. A missing buf is a failure, never a skip. BUF overrides the
# binary (the tests use it).

set -eu

WIRE_FILE=pkg/capabilities/wire_version.go
PUBLIC_ROOT=sdk/go/proto
BUF="${BUF:-buf}"

die() {
	echo "check-proto-breaking: FAIL: $*" >&2
	exit 1
}

command -v "$BUF" >/dev/null 2>&1 || die "buf is not installed (looked for '${BUF}').
It is pinned by BUF_VERSION in scripts/tool-pins.sh and baked into the CI
toolchain image; run this gate in that image."

WORK=$(mktemp -d)
trap 'rm -rf "${WORK}"' EXIT INT TERM
mkdir -p "${WORK}/base" "${WORK}/current"

# wire_version_of <file> <absent-value>: the WireVersion constant in <file>.
wire_version_of() {
	if [ ! -f "$1" ]; then
		[ -n "$2" ] || die "$1 does not exist"
		echo "$2"
		return
	fi
	v=$(sed -n 's/^const WireVersion uint32 = \([0-9][0-9]*\)[[:space:]]*$/\1/p' "$1" | head -1)
	[ -n "$v" ] || die "no 'const WireVersion uint32 = N' line in $1"
	echo "$v"
}

# dest_of <side-dir> <repo-path>: where a repository .proto stages.
dest_of() {
	case "$2" in
	"${PUBLIC_ROOT}"/*) echo "$1/public/${2#"${PUBLIC_ROOT}"/}" ;;
	*) echo "$1/internal/$2" ;;
	esac
}

# is_checked <repo-path>: a .proto outside every testdata directory.
is_checked() {
	case "$1" in
	*.proto) ;;
	*) return 1 ;;
	esac
	case "/$1" in
	*/testdata/*) return 1 ;;
	esac
	return 0
}

if [ "${1:-}" = "--dirs" ]; then
	[ $# -eq 3 ] || die "usage: check-proto-breaking.sh --dirs <base-dir> <current-dir>"
	for side in base current; do
		if [ "$side" = base ]; then src=$2; else src=$3; fi
		[ -d "$src" ] || die "$src is not a directory"
		for m in public internal; do
			if [ -d "${src}/${m}" ]; then
				cp -R "${src}/${m}" "${WORK}/${side}/${m}"
			fi
		done
	done
	base_label=$2
	base_wv=$(wire_version_of "$2/wire_version.go" 0)
	cur_wv=$(wire_version_of "$3/wire_version.go" "")
else
	[ $# -le 1 ] || die "usage: check-proto-breaking.sh [<base-rev>]"
	top=$(git rev-parse --show-toplevel 2>/dev/null) || die "not inside a git work tree"
	cd "$top"
	base=${1:-${PROTO_BREAKING_BASE:-HEAD^1}}
	git rev-parse --verify --quiet "${base}^{commit}" >/dev/null ||
		die "base '${base}' is not a commit in this clone. CI's lint-gates checkout
needs fetch-depth: 2 for HEAD^1; locally, pass PROTO_BREAKING_BASE=origin/main."
	base_label="${base} ($(git rev-parse --short "${base}^{commit}"))"

	git ls-tree -r --name-only "${base}^{commit}" >"${WORK}/base.list"
	while IFS= read -r f; do
		is_checked "$f" || continue
		d=$(dest_of "${WORK}/base" "$f")
		mkdir -p "$(dirname "$d")"
		git show "${base}^{commit}:${f}" >"$d"
	done <"${WORK}/base.list"

	git ls-files --cached --others --exclude-standard >"${WORK}/current.list"
	while IFS= read -r f; do
		is_checked "$f" || continue
		[ -f "$f" ] || continue # deleted in the working tree
		d=$(dest_of "${WORK}/current" "$f")
		mkdir -p "$(dirname "$d")"
		cp "$f" "$d"
	done <"${WORK}/current.list"

	if git cat-file -e "${base}^{commit}:${WIRE_FILE}" 2>/dev/null; then
		git show "${base}^{commit}:${WIRE_FILE}" >"${WORK}/base.wire"
	fi
	base_wv=$(wire_version_of "${WORK}/base.wire" 0)
	cur_wv=$(wire_version_of "${WIRE_FILE}" "")
fi

if [ "$cur_wv" -lt "$base_wv" ]; then
	die "WireVersion fell from ${base_wv} to ${cur_wv}. It is monotonic; it only rises."
fi

# has_proto <side-dir>
has_proto() {
	[ -n "$(find "$1" -name '*.proto' -type f | head -1)" ]
}

if ! has_proto "${WORK}/base"; then
	echo "check-proto-breaking: ok: ${base_label} has no .proto files, so nothing can break"
	exit 0
fi
# Every base file gone is the widest break there is; an empty module stands in
# for the current tree so buf reports each deleted file.
if ! has_proto "${WORK}/current"; then
	mkdir -p "${WORK}/current/internal"
fi

for side in base current; do
	{
		echo "version: v2"
		echo "modules:"
		for m in public internal; do
			if [ -d "${WORK}/${side}/${m}" ]; then
				echo "  - path: ${m}"
			fi
		done
		echo "breaking:"
		echo "  use:"
		echo "    - FILE"
	} >"${WORK}/${side}/buf.yaml"
done

set +e
out=$(cd "${WORK}" && "$BUF" breaking current --against base 2>&1)
rc=$?
set -e

case "$rc" in
0)
	if [ -n "$out" ]; then printf '%s\n' "$out"; fi
	echo "check-proto-breaking: ok: no breaking protobuf change against ${base_label} (WireVersion ${base_wv} -> ${cur_wv})"
	;;
100)
	printf '%s\n' "$out"
	if [ "$cur_wv" -gt "$base_wv" ]; then
		echo "check-proto-breaking: ok: breaking protobuf change against ${base_label}, and WireVersion rose ${base_wv} -> ${cur_wv}"
	else
		die "breaking protobuf change against ${base_label} without a WireVersion bump (still ${cur_wv}).
Make the change additive, or raise WireVersion in ${WIRE_FILE} by one in the
same change and record the break in CHANGELOG.md."
	fi
	;;
*)
	printf '%s\n' "$out" >&2
	die "buf breaking exited ${rc}: it did not complete a comparison"
	;;
esac
