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
# gui-coverage-counts_test.sh: scripts/gui-coverage-counts.sh on throwaway
# matrices, asserting both the exit status and the output, and on this
# repository's own matrix, whose statuses must add up to its operations.
#
# Usage: gui-coverage-counts_test.sh    (no arguments; needs a temp dir)

set -eu

SCRIPT_DIR=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
COUNTS="${SCRIPT_DIR}/gui-coverage-counts.sh"
REPO_MATRIX="${SCRIPT_DIR}/../docs/gui/coverage-matrix.md"

WORK=$(mktemp -d)
trap 'rm -rf "${WORK}"' EXIT INT TERM

FAILURES=0

# assert NAME EXPECTED_STATUS EXPECTED_SUBSTRING FILE
assert() {
	NAME="$1"
	WANT_STATUS="$2"
	WANT_TEXT="$3"

	set +e
	OUTPUT=$("${COUNTS}" "$4" 2>&1)
	GOT_STATUS=$?
	set -e

	if [ "${GOT_STATUS}" -ne "${WANT_STATUS}" ]; then
		echo "FAIL ${NAME}: exit ${GOT_STATUS}, want ${WANT_STATUS}"
		echo "${OUTPUT}" | sed 's/^/     /'
		FAILURES=$((FAILURES + 1))
		return
	fi
	case "${OUTPUT}" in
	*"${WANT_TEXT}"*) echo "ok   ${NAME}" ;;
	*)
		echo "FAIL ${NAME}: output does not mention '${WANT_TEXT}'"
		echo "${OUTPUT}" | sed 's/^/     /'
		FAILURES=$((FAILURES + 1))
		;;
	esac
}

# matrix NAME BODY: a file holding BODY.
matrix() {
	printf '%s\n' "$2" > "${WORK}/$1.md"
	echo "${WORK}/$1.md"
}

OPS_TABLE='# UI coverage matrix

## Operations

Intro.

| area | SDK method | UI reach (files under src/) | Playwright specs | gap |
|---|---|---|---|---|
| Admin | `addMember` | a.svelte | a.spec.ts | *verified* |
| Admin | `drain` | a.svelte | a.spec.ts | *verified* (confirm step; the call is REST only) |
| Admin | `health` | a.svelte | a.spec.ts |  |
| Admin | `peers` | a.svelte | a.spec.ts | |
| KV | `get` (`consistency` option) | k.svelte | k.spec.ts | follower reads not offered: a note |
| Admin | `approveJoinRequest` | j.svelte | sdk rest-contract.test.ts | REST only: no desktop binding |
| Database | `seal` | d.svelte | d.spec.ts; SDK wire: a | b | REST only: no desktop binding |
| Database | `updateEtcd` | d.svelte | d.spec.ts | gap none |
| UserAuthFactor | `get` | not in UI: the sheet opens from the list | sdk c.test.ts | not in UI |

## No API

| area | feature | why | gap |
|---|---|---|---|
| SQL | privileges | no route | no API |

## Shell

| surface | behaviour | UI | Playwright spec | gap |
|---|---|---|---|---|
| rail | groups | Rail.svelte | shell.spec.ts | *verified* |'

M=$(matrix good "${OPS_TABLE}")
assert "counts every status" 0 \
	"Rows: 9 operations, 2 *verified*, 3 by name match only, 2 REST only, 1 not in UI, 1 gap none" "${M}"
assert "a *verified* note is verified, not REST only" 0 "REST only: \`approveJoinRequest\`, \`seal\`" "${M}"
assert "empty gaps and free notes are name match" 0 \
	"by name match only: \`health\`, \`peers\`, \`get\` (\`consistency\` option)" "${M}"
assert "names the not-in-UI and gap-none rows" 0 "not in UI: \`get\`" "${M}"
assert "names the gap-none rows" 0 "gap none: \`updateEtcd\`" "${M}"

M=$(matrix stored "$(printf '%s\n\nRows: 9 operations, 2 *verified*.\n' "${OPS_TABLE}")")
assert "a stored Rows line is refused" 1 "STORED" "${M}"
assert "the refusal names the line" 1 "line(s) 31 store a 'Rows: <n> ...' count" "${M}"

M=$(matrix prose "$(printf '%s\n\nRows: the operations are rows of the table.\n' "${OPS_TABLE}")")
assert "prose that starts with Rows: is not a stored count" 0 "Rows: 9 operations" "${M}"

M=$(matrix no-ops '# UI coverage matrix

## Shell

| surface | behaviour | UI | Playwright spec | gap |
|---|---|---|---|---|
| rail | groups | Rail.svelte | shell.spec.ts | *verified* |')
assert "no Operations table is refused" 1 "EMPTY" "${M}"

M=$(matrix header-only '## Operations

| area | SDK method | UI reach (files under src/) | Playwright specs | gap |
|---|---|---|---|---|')
assert "an Operations table with no rows is refused" 1 "EMPTY" "${M}"

assert "a missing matrix is refused" 1 "MISSING" "${WORK}/no-such-file.md"

M=$(matrix no-trailing-newline "$(printf '%s' "${OPS_TABLE}" | sed '/^## No API$/,$d')")
printf '%s' "$(cat "${M}")" > "${M}.tmp" && mv "${M}.tmp" "${M}"
assert "a last row with no newline counts" 0 "Rows: 9 operations" "${M}"

# This repository's matrix: no stored count, and the statuses add up.
set +e
OUTPUT=$("${COUNTS}" "${REPO_MATRIX}" 2>&1)
GOT_STATUS=$?
set -e
SUM=$(printf '%s\n' "${OUTPUT}" | sed -n 's/^Rows: [0-9]* operations, \([0-9]*\) [*]verified[*], \([0-9]*\) by name match only, \([0-9]*\) REST only, \([0-9]*\) not in UI, \([0-9]*\) gap none$/\1 + \2 + \3 + \4 + \5/p')
TOTAL=$(printf '%s\n' "${OUTPUT}" | sed -n 's/^Rows: \([0-9]*\) operations,.*/\1/p')
if [ "${GOT_STATUS}" -eq 0 ] && [ -n "${SUM}" ] && [ -n "${TOTAL}" ] && [ "$((${SUM}))" -eq "${TOTAL}" ] && [ "${TOTAL}" -gt 0 ]; then
	echo "ok   the repository matrix's statuses add up to its ${TOTAL} operations"
else
	echo "FAIL the repository matrix: exit ${GOT_STATUS}, statuses '${SUM}', operations '${TOTAL}'"
	echo "${OUTPUT}" | sed 's/^/     /'
	FAILURES=$((FAILURES + 1))
fi

if [ "${FAILURES}" -ne 0 ]; then
	echo "${FAILURES} case(s) failed"
	exit 1
fi
echo "all cases passed"
