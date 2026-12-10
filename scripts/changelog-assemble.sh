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
# changelog-assemble.sh DIR VERSION: the release cut. Moves every
# changelog.d fragment, and every entry still under CHANGELOG.md's
# [Unreleased] section, into a new `## [VERSION] - <UTC date>` section below
# [Unreleased], grouped by Section in Keep a Changelog order (Added, Changed,
# Deprecated, Removed, Fixed, Security); writes VERSION; deletes the
# fragments; and runs check-version-reconciled.sh on the result.
#
# Within a Section, the [Unreleased] entries come first, then the fragments in
# number order. An [Unreleased] subsection that is not one of the six (the
# file has carried `### Dependencies` and `### Changed — BREAKING`) keeps its
# heading and follows the six, in the order it first appears. Nothing is
# written until every input has been read and checked: a malformed fragment,
# [Unreleased] text outside a subsection, a VERSION that already has a
# section, or a release with no entry at all is refused with the tree
# untouched.
#
# VERSION may carry a leading v (v0.59.0-alpha), as make release-alpha takes
# it; VERSION and the heading are written without it. CHANGELOG_DATE=YYYY-MM-DD
# overrides the UTC date (the tests pin it).
#
# Usage: changelog-assemble.sh DIR VERSION

set -eu
# Fragment order (sort) and globbing are bytewise, whatever the caller's locale.
export LC_ALL=C

SCRIPT_DIR=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
SECTIONS='Added Changed Deprecated Removed Fixed Security'

if [ "$#" -ne 2 ]; then
	echo "usage: changelog-assemble.sh DIR VERSION"
	exit 2
fi
cd "$1"
V="${2#v}"

if ! printf '%s\n' "${V}" | grep -Eq '^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-(alpha|beta|rc))?$'; then
	echo "BADVERSION  '$2' is not X.Y.Z with an optional -alpha, -beta or -rc (no leading zeroes)"
	exit 1
fi
DATE="${CHANGELOG_DATE:-$(date -u +%Y-%m-%d)}"
case "${DATE}" in
[0-9][0-9][0-9][0-9]-[0-1][0-9]-[0-3][0-9]) ;;
*)
	echo "BADDATE  CHANGELOG_DATE '${DATE}' is not YYYY-MM-DD"
	exit 1
	;;
esac
if [ ! -f CHANGELOG.md ]; then
	echo "MISSING  CHANGELOG.md"
	exit 1
fi

# The fragments must pass the same check every pull request runs.
if ! CHECK_OUT=$("${SCRIPT_DIR}/check-changelog-fragments.sh" . 2>&1); then
	printf '%s\n' "${CHECK_OUT}"
	echo "REFUSED  fix the fragments above first; nothing was written"
	exit 1
fi

if grep -Fq "## [${V}]" CHANGELOG.md; then
	echo "EXISTS   CHANGELOG.md already has a ## [${V}] section; nothing was written"
	exit 1
fi

HEADINGS=$(grep -n '^## \[' CHANGELOG.md || true)
U=""
E=""
for h in $(printf '%s\n' "${HEADINGS}" | cut -d: -f1); do
	if [ -z "${U}" ]; then
		case "$(sed -n "${h}p" CHANGELOG.md)" in
		'## [Unreleased]'*) U="${h}" ;;
		*)
			echo "NOUNRELEASED  CHANGELOG.md's first ## section (line ${h}) is not [Unreleased]; nothing was written"
			exit 1
			;;
		esac
		continue
	fi
	E="${h}"
	break
done
if [ -z "${U}" ]; then
	echo "NOUNRELEASED  CHANGELOG.md has no ## [Unreleased] section; nothing was written"
	exit 1
fi

WORK=$(mktemp -d)
# An interrupt exits (and the EXIT trap cleans up): a trap that only cleaned
# up would let the run go on to truncate CHANGELOG.md from the removed WORK.
trap 'rm -rf "${WORK}"' EXIT
trap 'exit 130' INT TERM

head -n "${U}" CHANGELOG.md > "${WORK}/pre"
if [ -n "${E}" ]; then
	sed -n "$((U + 1)),$((E - 1))p" CHANGELOG.md > "${WORK}/unreleased"
	tail -n "+${E}" CHANGELOG.md > "${WORK}/post"
else
	tail -n "+$((U + 1))" CHANGELOG.md > "${WORK}/unreleased"
	: > "${WORK}/post"
fi

# trim: stdin without its leading and trailing blank lines.
trim() {
	started=0
	pending=0
	while IFS= read -r l || [ -n "${l}" ]; do
		case "${l}" in
		*[![:space:]]*) ;;
		*)
			[ "${started}" -eq 0 ] || pending=$((pending + 1))
			continue
			;;
		esac
		while [ "${pending}" -gt 0 ]; do
			echo
			pending=$((pending - 1))
		done
		started=1
		printf '%s\n' "${l}"
	done
}

# is_section S: S is one of the six Sections.
is_section() {
	case " ${SECTIONS} " in
	*" $1 "*) return 0 ;;
	esac
	return 1
}

# The [Unreleased] entries, one chunk file per ### subsection.
mkdir "${WORK}/chunks"
: > "${WORK}/extra"
CHUNK=0
CUR=""
N="${U}"
while IFS= read -r l || [ -n "${l}" ]; do
	N=$((N + 1))
	case "${l}" in
	'### '*)
		s="${l#'### '}"
		s="${s%"${s##*[![:space:]]}"}"
		if ! is_section "${s}"; then
			# Another heading (Dependencies, "Changed — BREAKING"): kept by
			# name, after the six, in the order it first appears.
			k=$(grep -Fxn -- "${s}" "${WORK}/extra" | cut -d: -f1 || true)
			if [ -z "${k}" ]; then
				printf '%s\n' "${s}" >> "${WORK}/extra"
				k=$(wc -l < "${WORK}/extra" | tr -d ' ')
			fi
			s="x${k}"
		fi
		CHUNK=$((CHUNK + 1))
		CUR="${WORK}/chunks/$(printf '%04d' "${CHUNK}")-${s}"
		: > "${CUR}"
		continue
		;;
	esac
	if [ -z "${CUR}" ]; then
		case "${l}" in
		*[![:space:]]*)
			echo "TEXT     CHANGELOG.md line ${N}: [Unreleased] text outside a ### subsection; nothing was written"
			exit 1
			;;
		esac
		continue
	fi
	printf '%s\n' "${l}" >> "${CUR}"
done < "${WORK}/unreleased"

# The fragments, in number order.
FRAGMENTS=$(for f in changelog.d/*.md; do
	[ -f "${f}" ] || continue
	[ "${f}" = changelog.d/README.md ] && continue
	printf '%s\n' "${f#changelog.d/}"
done | sort -t- -k1,1n -k2)

# The new release section.
OUT="${WORK}/section"
: > "${OUT}"
ENTRIES=0
for s in ${SECTIONS}; do
	: > "${WORK}/body"
	for c in "${WORK}/chunks"/*-"${s}"; do
		[ -f "${c}" ] || continue
		trim < "${c}" >> "${WORK}/body"
	done
	for f in ${FRAGMENTS}; do
		[ "$(head -n 1 "changelog.d/${f}")" = "${s}:" ] || continue
		tail -n +2 "changelog.d/${f}" | trim >> "${WORK}/body"
	done
	[ -s "${WORK}/body" ] || continue
	ENTRIES=$((ENTRIES + 1))
	printf '\n### %s\n\n' "${s}" >> "${OUT}"
	cat "${WORK}/body" >> "${OUT}"
done
k=0
while IFS= read -r s; do
	k=$((k + 1))
	: > "${WORK}/body"
	for c in "${WORK}/chunks"/*-"x${k}"; do
		[ -f "${c}" ] || continue
		trim < "${c}" >> "${WORK}/body"
	done
	[ -s "${WORK}/body" ] || continue
	ENTRIES=$((ENTRIES + 1))
	printf '\n### %s\n\n' "${s}" >> "${OUT}"
	cat "${WORK}/body" >> "${OUT}"
done < "${WORK}/extra"
if [ "${ENTRIES}" -eq 0 ]; then
	echo "NOTHING  no changelog.d fragment and no [Unreleased] entry: a release with no notes is refused; nothing was written"
	exit 1
fi

{
	cat "${WORK}/pre"
	printf '\n## [%s] - %s\n' "${V}" "${DATE}"
	cat "${OUT}"
	if [ -s "${WORK}/post" ]; then
		echo
		cat "${WORK}/post"
	fi
} > "${WORK}/CHANGELOG.md"

# Every input is read and checked: write.
cat "${WORK}/CHANGELOG.md" > CHANGELOG.md
printf '%s\n' "${V}" > VERSION
COUNT=0
for f in ${FRAGMENTS}; do
	rm -f "changelog.d/${f}"
	COUNT=$((COUNT + 1))
done

echo "changelog-assemble: ${COUNT} fragment(s) and the [Unreleased] entries are now ## [${V}] - ${DATE}; VERSION is ${V}"
"${SCRIPT_DIR}/check-version-reconciled.sh" .
