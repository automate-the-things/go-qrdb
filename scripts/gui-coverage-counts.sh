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
# gui-coverage-counts.sh [FILE]: the row counts of the UI coverage matrix's
# Operations table (default docs/gui/coverage-matrix.md), computed from the
# table rather than stored beside it.
#
# A row's status is read from the start of its gap cell:
#   *verified*  checked by hand
#   REST only   proved on the REST transport only
#   not in UI   no UI control reaches the method
#   gap none    reached and proved, no gap left
# and any other gap cell, an empty one or a free note, is a row found by
# name match only. The statuses always add up to the operations count.
#
# The matrix stores no count: a stored `Rows: <n> ...` line is refused, since
# every row pull request would edit it and conflict with every other one.
#
# Usage: gui-coverage-counts.sh [FILE]

set -eu
# Matching and sorting are bytewise, whatever the caller's locale.
export LC_ALL=C

FILE="${1:-docs/gui/coverage-matrix.md}"

if [ ! -f "${FILE}" ]; then
	echo "MISSING  ${FILE}"
	exit 1
fi

# trim S: S without leading and trailing blanks and tabs.
trim() {
	s="$1"
	s="${s#"${s%%[! 	]*}"}"
	s="${s%"${s##*[! 	]}"}"
	printf '%s' "${s}"
}

OPS=0
VERIFIED=0
NAME_MATCH=0
REST_ONLY=0
NOT_IN_UI=0
GAP_NONE=0
NAME_MATCH_LIST=""
REST_ONLY_LIST=""
NOT_IN_UI_LIST=""
GAP_NONE_LIST=""
STORED=""
IN_OPS=0
IN_TABLE=0
N=0

# add LIST ITEM: LIST, ITEM appended with a comma.
add() {
	if [ -z "$1" ]; then printf '%s' "$2"; else printf '%s, %s' "$1" "$2"; fi
}

while IFS= read -r line || [ -n "${line}" ]; do
	N=$((N + 1))
	case "${line}" in
	'Rows: '[0-9]*) STORED="${STORED} ${N}" ;;
	esac
	case "${line}" in
	'## '*)
		IN_TABLE=0
		if [ "${line}" = '## Operations' ]; then IN_OPS=1; else IN_OPS=0; fi
		continue
		;;
	esac
	[ "${IN_OPS}" -eq 1 ] || continue
	case "${line}" in
	'|'*) ;;
	*)
		IN_TABLE=0
		continue
		;;
	esac
	case "${line}" in
	'| area |'*)
		IN_TABLE=1
		continue
		;;
	'|---'* | '| ---'*) continue ;;
	esac
	[ "${IN_TABLE}" -eq 1 ] || continue

	body=$(trim "${line}")
	body="${body%|}"
	gap=$(trim "${body##*|}")
	rest="${line#|*|}"
	method=$(trim "${rest%%|*}")
	OPS=$((OPS + 1))
	case "${gap}" in
	'*verified*'*) VERIFIED=$((VERIFIED + 1)) ;;
	'REST only'*)
		REST_ONLY=$((REST_ONLY + 1))
		REST_ONLY_LIST=$(add "${REST_ONLY_LIST}" "${method}")
		;;
	'not in UI'*)
		NOT_IN_UI=$((NOT_IN_UI + 1))
		NOT_IN_UI_LIST=$(add "${NOT_IN_UI_LIST}" "${method}")
		;;
	'gap none'*)
		GAP_NONE=$((GAP_NONE + 1))
		GAP_NONE_LIST=$(add "${GAP_NONE_LIST}" "${method}")
		;;
	*)
		NAME_MATCH=$((NAME_MATCH + 1))
		NAME_MATCH_LIST=$(add "${NAME_MATCH_LIST}" "${method}")
		;;
	esac
done < "${FILE}"

if [ -n "${STORED}" ]; then
	echo "STORED   ${FILE} line(s)${STORED} store a 'Rows: <n> ...' count; delete it, make gui-coverage-counts computes the counts"
	exit 1
fi
if [ "${OPS}" -eq 0 ]; then
	echo "EMPTY    ${FILE} has no '## Operations' table with a '| area |' header, or the table has no rows"
	exit 1
fi

echo "Rows: ${OPS} operations, ${VERIFIED} *verified*, ${NAME_MATCH} by name match only, ${REST_ONLY} REST only, ${NOT_IN_UI} not in UI, ${GAP_NONE} gap none"
[ -z "${NAME_MATCH_LIST}" ] || echo "by name match only: ${NAME_MATCH_LIST}"
[ -z "${REST_ONLY_LIST}" ] || echo "REST only: ${REST_ONLY_LIST}"
[ -z "${NOT_IN_UI_LIST}" ] || echo "not in UI: ${NOT_IN_UI_LIST}"
[ -z "${GAP_NONE_LIST}" ] || echo "gap none: ${GAP_NONE_LIST}"
