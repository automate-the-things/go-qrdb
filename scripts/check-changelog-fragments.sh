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
# check-changelog-fragments.sh [DIR] [BASE]: every changelog.d fragment is
# well formed and, with BASE, the change BASE...HEAD adds no line to
# CHANGELOG.md's [Unreleased] section.
#
# A fragment is changelog.d/<number>-<slug>.md whose first line is
# `<Section>:` (Added, Changed, Deprecated, Removed, Fixed or Security) and
# whose entry is one or more Markdown list items (changelog.d/README.md).
# scripts/changelog-assemble.sh moves the fragments into CHANGELOG.md at the
# release cut, and a change that deletes fragments is that cut, so it may add
# to [Unreleased]'s neighbourhood; no other change may.
#
# Usage: check-changelog-fragments.sh [DIR] [BASE]

set -eu

cd "${1:-.}"
BASE="${2:-}"
FAILED=0
CR=$(printf '\r')

if [ ! -d changelog.d ]; then
	echo "MISSING  changelog.d/ — the changelog fragment directory (changelog.d/README.md gives the rule)"
	exit 1
fi

# check_fragment FILE: one line per defect, and FAILED=1 on any.
check_fragment() {
	f="$1"
	name="${f##*/}"
	if ! printf '%s\n' "${name}" | grep -Eq '^[1-9][0-9]*-[a-z0-9]+(-[a-z0-9]+)*\.md$'; then
		echo "BADNAME  ${f}: name a fragment <issue-or-PR number>-<short-slug>.md, lower-case letters, digits and hyphens"
		FAILED=1
	fi
	if [ ! -f "${f}" ]; then
		echo "NOTFILE  ${f} is not a regular file"
		FAILED=1
		return 0
	fi
	first=$(head -n 1 "${f}")
	case "${first}" in
	*"${CR}"*)
		echo "BADLINE  ${f}: CRLF line endings; write the fragment with LF"
		FAILED=1
		return 0
		;;
	Added: | Changed: | Deprecated: | Removed: | Fixed: | Security:) ;;
	*)
		echo "BADSECTION  ${f}: the first line is '${first}', want one of Added:, Changed:, Deprecated:, Removed:, Fixed:, Security:"
		FAILED=1
		;;
	esac
	entry=$(tail -n +2 "${f}" | grep -v -m 1 '^[[:space:]]*$' || true)
	case "${entry}" in
	'- '*) ;;
	'')
		echo "EMPTY    ${f}: no entry after the Section line"
		FAILED=1
		;;
	*)
		echo "NOTLIST  ${f}: the entry must start with a Markdown list item ('- '), found '${entry}'"
		FAILED=1
		;;
	esac
}

COUNT=0
for f in changelog.d/* changelog.d/.[!.]*; do
	[ -e "${f}" ] || continue
	[ "${f}" = changelog.d/README.md ] && continue
	COUNT=$((COUNT + 1))
	check_fragment "${f}"
done

# unreleased_range: "START END" of HEAD's CHANGELOG.md [Unreleased] section,
# END being the next release heading's line (or one past the last line).
# Prints nothing when HEAD has no [Unreleased] heading.
unreleased_range() {
	git show HEAD:CHANGELOG.md 2>/dev/null | grep -n '^## \[' | {
		start=""
		while IFS= read -r l; do
			n="${l%%:*}"
			if [ -z "${start}" ]; then
				case "${l#*:}" in
				'## [Unreleased]'*) start="${n}" ;;
				esac
				continue
			fi
			echo "${start} ${n}"
			exit 0
		done
		[ -z "${start}" ] || echo "${start} 999999999"
	}
}

# added_lines: the new-file line numbers a -U0 diff on stdin adds.
added_lines() {
	while IFS= read -r l; do
		case "${l}" in
		'@@ '*)
			h="${l#*+}"
			h="${h%% *}"
			c="${h%%,*}"
			case "${h}" in
			*,*) d="${h#*,}" ;;
			*) d=1 ;;
			esac
			i=0
			while [ "${i}" -lt "${d}" ]; do
				echo $((c + i))
				i=$((i + 1))
			done
			;;
		esac
	done
}

if [ -n "${BASE}" ]; then
	if ! git rev-parse -q --verify "${BASE}^{commit}" >/dev/null; then
		echo "BADBASE  ${BASE} does not name a commit"
		exit 1
	fi
	if ! git merge-base "${BASE}" HEAD >/dev/null 2>&1; then
		echo "NOBASE   ${BASE} and HEAD share no history; the [Unreleased] check needs their merge base"
		exit 1
	fi
	DELETED=$(git diff -M --diff-filter=D --name-only "${BASE}...HEAD" -- changelog.d | grep -v '^changelog.d/README.md$' || true)
	RANGE=$(unreleased_range)
	if [ -n "${DELETED}" ]; then
		echo "skipped  [Unreleased] check — ${BASE}...HEAD deletes changelog.d fragments, so it is a release cut"
	elif [ -z "${RANGE}" ]; then
		echo "skipped  [Unreleased] check — CHANGELOG.md at HEAD has no [Unreleased] section"
	else
		START="${RANGE% *}"
		END="${RANGE#* }"
		ADDED=$(git diff -U0 --no-color "${BASE}...HEAD" -- CHANGELOG.md | added_lines | while IFS= read -r n; do
			if [ "${n}" -gt "${START}" ] && [ "${n}" -lt "${END}" ]; then
				echo "${n}"
			fi
		done)
		if [ -n "${ADDED}" ]; then
			echo "UNRELEASED  ${BASE}...HEAD adds line(s) $(echo ${ADDED}) to CHANGELOG.md's [Unreleased] section: add a changelog.d fragment instead (changelog.d/README.md)"
			FAILED=1
		else
			echo "ok       ${BASE}...HEAD adds no line to CHANGELOG.md's [Unreleased] section"
		fi
	fi
else
	echo "skipped  [Unreleased] check — no BASE given"
fi

if [ "${FAILED}" -ne 0 ]; then
	echo "changelog fragments: FAIL (changelog.d/README.md gives the rule)"
	exit 1
fi
echo "changelog fragments: ${COUNT} fragment(s) well formed"
