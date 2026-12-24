#!/usr/bin/env bash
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
# repro-compare.sh proves two builds of one commit gave the same release
# assets (docs/release/architecture.md "Reproducible builds").
#
#   facts <dir>
#       Run by the job that built <dir>, from its checkout: write <dir>.facts,
#       the four things about the builder no asset may hold, one per line as
#       <name>=<value>: checkout (the current directory), home ($HOME), user
#       and host.
#   compare <dir-a> <dir-b>
#       Fail when the two directories hold different file names, when a file's
#       SHA-256 differs, or when a file holds a fact of the build it came from
#       (<dir-a>.facts, <dir-b>.facts).
#   compare-image <archive-a> <archive-b>
#       Fail when two OCI archives (make docker-build-release) do not hold the
#       same image: one line for every layer that differs, naming its position
#       and the instruction that made it, and one for the config. The facts
#       are not looked for: the image's build runs in BuildKit's container,
#       at the same path, as the same user and host name, for every builder.
#
# A fact can also be an ordinary word of the program (a user named "agent").
# The word is the program's, not the builder's, when the other build had
# another value for that fact and its copy of the file holds the word too. A
# value both builds share cannot be told apart and fails, so the two builds
# run in different paths, under different users, on different hosts.
#
# Every finding is one line on stderr naming the file; all files are checked
# before the script exits 1. A directory that is missing or empty, or facts
# that are missing or incomplete, are refused with exit 2. Success is one
# "OK: N files" line on stdout.
#
# Regression test: scripts/repro-compare_test.sh
# (make test-repro-compare, in LINT_GATES).

set -euo pipefail
export LC_ALL=C

me=repro-compare
fact_names="checkout home user host"

refuse() {
	echo "$me: $*" >&2
	exit 2
}

usage="usage: repro-compare.sh facts <dir> | compare <dir-a> <dir-b> | compare-image <archive-a> <archive-b>"

facts() {
	local dir=${1%/} user host
	[ -d "$dir" ] || refuse "$dir is not a directory"
	user=$(id -un) || refuse "id -un cannot name the user"
	host=$(uname -n) || refuse "uname -n cannot name the host"
	printf '%s=%s\n' checkout "$PWD" home "${HOME:?HOME is not set}" user "$user" host "$host" >"$dir.facts"
	echo "$me: wrote $dir.facts"
}

# fact <dir> <name> prints the one non-empty value <dir>.facts gives <name>.
fact() {
	local file="$1.facts" value
	[ -f "$file" ] || refuse "$file is missing; the job that built $1 writes it with: repro-compare.sh facts $1"
	value=$(sed -n "s/^$2=//p" "$file")
	[ -n "$value" ] || refuse "$file has no $2"
	[ "$(wc -l <<<"$value")" -eq 1 ] || refuse "$file has more than one $2"
	printf '%s\n' "$value"
}

# holds <file> <value> is whether the file's bytes contain the value; a read
# error ends the script rather than counting as "does not hold".
holds() {
	local rc=0
	grep -qaF -- "$2" "$1" || rc=$?
	[ "$rc" -le 1 ] || refuse "cannot read $1"
	return "$rc"
}

findings=0
finding() {
	printf '%s: %s: %s\n' "$me" "$1" "$2" >&2
	findings=$((findings + 1))
}

# list <dir> prints the path of everything below it but directories, sorted.
list() {
	(cd "$1" && find . -mindepth 1 ! -type d | sed 's|^\./||' | sort)
}

# leaks <file> <dir> <other dir> <name> <value> <other value> reports the fact
# when <dir>'s copy holds it and the program itself does not account for it.
leaks() {
	holds "$2/$1" "$5" || return 0
	if [ "$5" != "$6" ] && [ -f "$3/$1" ] && holds "$3/$1" "$5"; then
		return 0
	fi
	finding "$1" "the copy in $2 holds its builder's $4, '$5'"
}

compare() {
	local a=${1%/} b=${2%/} d n f sum_a sum_b count=0
	local -A fa fb
	for d in "$a" "$b"; do
		[ -d "$d" ] || refuse "$d is not a directory"
	done
	[ ! "$a" -ef "$b" ] || refuse "$a and $b are the same directory"
	for n in $fact_names; do
		fa[$n]=$(fact "$a" "$n")
		fb[$n]=$(fact "$b" "$n")
	done
	local list_a list_b
	list_a=$(list "$a")
	list_b=$(list "$b")
	[ -n "$list_a" ] || refuse "$a holds no file"
	[ -n "$list_b" ] || refuse "$b holds no file"

	while IFS= read -r f; do
		count=$((count + 1))
		for d in "$a" "$b"; do
			if [ ! -e "$d/$f" ] && [ ! -L "$d/$f" ]; then
				finding "$f" "missing from $d"
			elif [ -L "$d/$f" ] || [ ! -f "$d/$f" ]; then
				finding "$f" "not a regular file in $d"
				continue 2
			fi
		done
		if [ -f "$a/$f" ] && [ -f "$b/$f" ]; then
			sum_a=$(sha256sum <"$a/$f")
			sum_b=$(sha256sum <"$b/$f")
			[ "$sum_a" = "$sum_b" ] ||
				finding "$f" "differs: sha256 ${sum_a%% *} in $a, ${sum_b%% *} in $b"
		fi
		for n in $fact_names; do
			[ ! -f "$a/$f" ] || leaks "$f" "$a" "$b" "$n" "${fa[$n]}" "${fb[$n]}"
			[ ! -f "$b/$f" ] || leaks "$f" "$b" "$a" "$n" "${fb[$n]}" "${fa[$n]}"
		done
	done < <(printf '%s\n%s\n' "$list_a" "$list_b" | sort -u)

	if [ "$findings" -ne 0 ]; then
		echo "$me: FAILED: $findings findings between $a and $b" >&2
		exit 1
	fi
	echo "$me: OK: $count files are identical in $a and $b, and none holds its builder's checkout, home, user or host"
}

# blob <dir> <digest> prints the path of the blob, whose bytes must have the
# digest: equal digests then mean equal bytes.
blob() {
	local hex=${2#sha256:} sum
	[[ "$2" == sha256:* && "$hex" =~ ^[0-9a-f]{64}$ ]] || refuse "$1: '$2' is not a sha256 digest"
	[ -f "$1/blobs/sha256/$hex" ] || refuse "$1 has no blob $2"
	sum=$(sha256sum <"$1/blobs/sha256/$hex")
	[ "${sum%% *}" = "$hex" ] || refuse "$1: blob $2 does not have its digest"
	printf '%s\n' "$1/blobs/sha256/$hex"
}

# image <archive> <dir> unpacks the archive into <dir> and writes there
# image.manifest and image.config, the digests of its one image, and
# image.layers, a line "<digest> <instruction>" for each layer.
image() {
	local manifest config digest made
	[ -f "$1" ] || refuse "$1 is not a file"
	mkdir "$2"
	tar -xf "$1" -C "$2" 2>/dev/null || refuse "$1 is not a tar archive"
	jq -er 'if (.manifests | length) == 1 then .manifests[0].digest else error("") end' \
		"$2/index.json" >"$2/image.manifest" 2>/dev/null || refuse "$1 is not an OCI archive of one image"
	manifest=$(blob "$2" "$(cat "$2/image.manifest")")
	jq -er .config.digest "$manifest" >"$2/image.config" || refuse "$1: its manifest names no config"
	config=$(blob "$2" "$(cat "$2/image.config")")
	jq -r '.layers[].digest' "$manifest" >"$2/digests" || refuse "$1: its manifest names no layers"
	[ -s "$2/digests" ] || refuse "$1: its manifest names no layers"
	jq -r '.history[]? | select(.empty_layer | not) | .created_by // "" | gsub("\\s+"; " ")' \
		"$config" >"$2/made" || refuse "$1: its config cannot be read"
	while IFS= read -r digest <&3; do
		blob "$2" "$digest" >/dev/null
		IFS= read -r made <&4 || made=""
		printf '%s %s\n' "$digest" "${made:-unknown instruction}"
	done 3<"$2/digests" 4<"$2/made" >"$2/image.layers"
}

compare_image() {
	local a=$1 b=$2 dir n i la lb
	dir=$(mktemp -d)
	# shellcheck disable=SC2064 # the directory is this call's
	trap "rm -rf '$dir'" EXIT
	image "$a" "$dir/a"
	image "$b" "$dir/b"
	if cmp -s "$dir/a/image.manifest" "$dir/b/image.manifest"; then
		echo "$me: OK: $a and $b hold the same image, $(cat "$dir/a/image.manifest")"
		return 0
	fi
	local -a layers_a layers_b
	mapfile -t layers_a <"$dir/a/image.layers"
	mapfile -t layers_b <"$dir/b/image.layers"
	n=${#layers_a[@]}
	[ "$n" -ge "${#layers_b[@]}" ] || n=${#layers_b[@]}
	for ((i = 0; i < n; i++)); do
		la=${layers_a[i]:-} lb=${layers_b[i]:-}
		if [ -z "$la" ]; then
			finding "layer $((i + 1)) (${lb#* })" "missing from $a"
		elif [ -z "$lb" ]; then
			finding "layer $((i + 1)) (${la#* })" "missing from $b"
		elif [ "${la%% *}" != "${lb%% *}" ]; then
			finding "layer $((i + 1)) (${la#* })" "differs: ${la%% *} in $a, ${lb%% *} in $b"
		fi
	done
	cmp -s "$dir/a/image.config" "$dir/b/image.config" ||
		finding "config" "differs: $(cat "$dir/a/image.config") in $a, $(cat "$dir/b/image.config") in $b"
	[ "$findings" -ne 0 ] ||
		finding "manifest" "differs: $(cat "$dir/a/image.manifest") in $a, $(cat "$dir/b/image.manifest") in $b"
	echo "$me: FAILED: $findings findings between $a and $b" >&2
	exit 1
}

case "${1:-}" in
facts)
	[ "$#" -eq 2 ] || refuse "$usage"
	facts "$2"
	;;
compare)
	[ "$#" -eq 3 ] || refuse "$usage"
	compare "$2" "$3"
	;;
compare-image)
	[ "$#" -eq 3 ] || refuse "$usage"
	compare_image "$2" "$3"
	;;
*) refuse "$usage" ;;
esac
