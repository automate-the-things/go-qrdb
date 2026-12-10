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
# check-changelog-fragments_test.sh: each rejecting and accepting branch of
# scripts/check-changelog-fragments.sh, on throwaway trees and git
# repositories, asserting both the exit status and the diagnostic.
#
# Usage: check-changelog-fragments_test.sh    (no arguments; needs a temp dir)

set -eu

SCRIPT_DIR=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
CHECK="${SCRIPT_DIR}/check-changelog-fragments.sh"

WORK=$(mktemp -d)
trap 'rm -rf "${WORK}"' EXIT INT TERM

FAILURES=0

# assert NAME EXPECTED_STATUS EXPECTED_SUBSTRING DIR [BASE]
assert() {
	NAME="$1"
	WANT_STATUS="$2"
	WANT_TEXT="$3"
	DIR="$4"
	BASE="${5:-}"

	set +e
	OUTPUT=$("${CHECK}" "${DIR}" ${BASE:+"${BASE}"} 2>&1)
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

# tree NAME: a directory holding changelog.d/README.md.
tree() {
	DIR="${WORK}/$1"
	mkdir -p "${DIR}/changelog.d"
	printf '# changelog.d\n' > "${DIR}/changelog.d/README.md"
	echo "${DIR}"
}

GOOD_ENTRY='Fixed:

- **A thing is fixed (#12).** It works now.
  A continuation line.'

# --- fragment shape ---

D=$(tree good)
printf '%s\n' "${GOOD_ENTRY}" > "${D}/changelog.d/12-thing-fixed.md"
printf 'Security:\n- one\n- two\n' > "${D}/changelog.d/2092-a-b-c.md"
assert "well-formed fragments pass" 0 "2 fragment(s) well formed" "${D}"
assert "no BASE announces the skipped [Unreleased] check" 0 "skipped  [Unreleased] check — no BASE given" "${D}"

D=$(tree only-readme)
assert "README.md alone is no fragment" 0 "0 fragment(s) well formed" "${D}"

D=$(tree missing-dir)
rm -rf "${D}/changelog.d"
assert "a missing changelog.d is refused" 1 "MISSING  changelog.d/" "${D}"

for bad in 12.md thing.md 12-Thing.md 12_thing.md 012-thing.md 12-thing.txt 12--thing.md 12-thing-.md; do
	D=$(tree "badname-${bad}")
	printf '%s\n' "${GOOD_ENTRY}" > "${D}/changelog.d/${bad}"
	assert "bad name ${bad} is refused" 1 "BADNAME  changelog.d/${bad}" "${D}"
done

D=$(tree hidden)
printf '%s\n' "${GOOD_ENTRY}" > "${D}/changelog.d/.12-thing.md"
assert "a hidden file is no silent fragment" 1 "BADNAME  changelog.d/.12-thing.md" "${D}"

D=$(tree subdir)
mkdir -p "${D}/changelog.d/12-thing.md"
assert "a directory is no fragment" 1 "NOTFILE  changelog.d/12-thing.md" "${D}"

for bad in 'Fix:' 'fixed:' 'Fixed' '### Fixed' 'Fixed: ' ' Fixed:' 'Breaking:' ''; do
	D=$(tree "badsection-$(printf '%s' "${bad}" | tr -c 'a-zA-Z' '_')")
	printf '%s\n- entry\n' "${bad}" > "${D}/changelog.d/12-thing.md"
	assert "Section line '${bad}' is refused" 1 "BADSECTION  changelog.d/12-thing.md" "${D}"
done

for s in Added Changed Deprecated Removed Fixed Security; do
	D=$(tree "section-${s}")
	printf '%s:\n- entry\n' "${s}" > "${D}/changelog.d/12-thing.md"
	assert "Section ${s} is accepted" 0 "1 fragment(s) well formed" "${D}"
done

D=$(tree crlf)
printf 'Fixed:\r\n- entry\r\n' > "${D}/changelog.d/12-thing.md"
assert "CRLF is refused" 1 "CRLF line endings" "${D}"

D=$(tree empty-entry)
printf 'Fixed:\n\n  \n' > "${D}/changelog.d/12-thing.md"
assert "a Section line with no entry is refused" 1 "EMPTY    changelog.d/12-thing.md" "${D}"

D=$(tree not-list)
printf 'Fixed:\n\nA thing is fixed.\n' > "${D}/changelog.d/12-thing.md"
assert "an entry that is not a list item is refused" 1 "NOTLIST  changelog.d/12-thing.md" "${D}"

D=$(tree one-bad-of-two)
printf '%s\n' "${GOOD_ENTRY}" > "${D}/changelog.d/12-thing.md"
printf 'Fixed:\n- entry\n' > "${D}/changelog.d/13-Other.md"
assert "one bad fragment among good ones fails the check" 1 "BADNAME  changelog.d/13-Other.md" "${D}"

# --- the [Unreleased] check against BASE ---

BASE_CHANGELOG='# Changelog

Header text.

## [Unreleased]

### Fixed

- an old entry

## [0.2.0-alpha] - 2026-01-02

### Added

- released entry'

# repo NAME: a git repository at BASE (tagged `base`) holding BASE_CHANGELOG.
repo() {
	DIR=$(tree "$1")
	git init -q "${DIR}"
	git -C "${DIR}" config user.name changelog-fragments-test
	git -C "${DIR}" config user.email changelog-fragments-test@example.invalid
	git -C "${DIR}" config commit.gpgsign false
	git -C "${DIR}" config tag.gpgsign false
	printf '%s\n' "${BASE_CHANGELOG}" > "${DIR}/CHANGELOG.md"
	printf 'Added:\n- pending entry\n' > "${DIR}/changelog.d/10-pending.md"
	git -C "${DIR}" add -A
	git -C "${DIR}" commit -q -m base
	git -C "${DIR}" tag base
	echo "${DIR}"
}

# commit DIR: commit everything in DIR.
commit() {
	git -C "$1" add -A
	git -C "$1" commit -q -m change
}

D=$(repo fragment-only)
printf 'Fixed:\n- new entry\n' > "${D}/changelog.d/11-new.md"
commit "${D}"
assert "a change that adds a fragment passes" 0 "2 fragment(s) well formed" "${D}" base

D=$(repo add-unreleased)
printf '%s\n' "${BASE_CHANGELOG}" | sed 's/^- an old entry$/- an old entry\n- a new entry/' > "${D}/CHANGELOG.md"
commit "${D}"
assert "a change that adds to [Unreleased] is refused" 1 "add a changelog.d fragment instead" "${D}" base
assert "the refusal names the added line" 1 "adds line(s) 10 to CHANGELOG.md's [Unreleased] section" "${D}" base

D=$(repo add-unreleased-heading)
printf '%s\n' "${BASE_CHANGELOG}" | sed 's/^## \[0.2.0-alpha\]/### Security\n\n- sneaky\n\n&/' > "${D}/CHANGELOG.md"
commit "${D}"
assert "a new subsection at the end of [Unreleased] is refused" 1 "UNRELEASED" "${D}" base

D=$(repo edit-header)
printf '%s\n' "${BASE_CHANGELOG}" | sed 's/^Header text\.$/Header text.\nFragments live in changelog.d\//' > "${D}/CHANGELOG.md"
commit "${D}"
assert "a change to the header passes" 0 "1 fragment(s) well formed" "${D}" base

D=$(repo edit-released)
printf '%s\n' "${BASE_CHANGELOG}" | sed 's/^- released entry$/- released entry\n- a late correction/' > "${D}/CHANGELOG.md"
commit "${D}"
assert "a change to a released section passes" 0 "1 fragment(s) well formed" "${D}" base

D=$(repo delete-unreleased-line)
printf '%s\n' "${BASE_CHANGELOG}" | sed '/^- an old entry$/d' > "${D}/CHANGELOG.md"
commit "${D}"
assert "a change that only deletes from [Unreleased] passes" 0 "1 fragment(s) well formed" "${D}" base

D=$(repo release-cut)
printf '%s\n' "${BASE_CHANGELOG}" | sed 's/^## \[Unreleased\]$/## [Unreleased]\n\n## [0.3.0-alpha] - 2026-02-03\n\n### Added\n\n- pending entry/' > "${D}/CHANGELOG.md"
rm "${D}/changelog.d/10-pending.md"
commit "${D}"
assert "a release cut adds no line to [Unreleased], so it passes" 0 "ok       base...HEAD adds no line to CHANGELOG.md's [Unreleased] section" "${D}" base

D=$(repo delete-and-add-unreleased)
git -C "${D}" rm -q changelog.d/10-pending.md
printf '%s\n' "${BASE_CHANGELOG}" | sed 's/^- an old entry$/- an old entry\n- a new entry/' > "${D}/CHANGELOG.md"
commit "${D}"
assert "a change that deletes a fragment and adds to [Unreleased] is refused" 1 "UNRELEASED" "${D}" base

D=$(repo blank-line-only)
printf '%s\n' "${BASE_CHANGELOG}" | sed 's/^- an old entry$/- an old entry\n/' > "${D}/CHANGELOG.md"
commit "${D}"
assert "a blank line added to [Unreleased] passes" 0 "adds no line to CHANGELOG.md's [Unreleased] section" "${D}" base

D=$(repo rename-and-add-unreleased)
git -C "${D}" mv changelog.d/10-pending.md changelog.d/10-pending-renamed.md
printf '%s\n' "${BASE_CHANGELOG}" | sed 's/^- an old entry$/- an old entry\n- a new entry/' > "${D}/CHANGELOG.md"
commit "${D}"
assert "a change that renames a fragment and adds to [Unreleased] is refused" 1 "UNRELEASED" "${D}" base

D=$(repo readme-delete-and-add-unreleased)
rm "${D}/changelog.d/README.md"
mkdir -p "${D}/changelog.d"
printf '%s\n' "${BASE_CHANGELOG}" | sed 's/^- an old entry$/- an old entry\n- a new entry/' > "${D}/CHANGELOG.md"
git -C "${D}" rm -q --cached changelog.d/README.md
commit "${D}"
assert "a change that deletes README.md and adds to [Unreleased] is refused" 1 "UNRELEASED" "${D}" base

D=$(repo merged-main)
git -C "${D}" checkout -q -b feature
printf 'Fixed:\n- feature entry\n' > "${D}/changelog.d/11-feature.md"
commit "${D}"
git -C "${D}" checkout -q -
printf '%s\n' "${BASE_CHANGELOG}" | sed 's/^- an old entry$/- an old entry\n- landed on main before fragments/' > "${D}/CHANGELOG.md"
commit "${D}"
MAIN=$(git -C "${D}" rev-parse HEAD)
git -C "${D}" checkout -q feature
git -C "${D}" merge -q --no-edit "${MAIN}" >/dev/null
assert "main's [Unreleased] lines merged into a branch are not the branch's" 0 "2 fragment(s) well formed" "${D}" "${MAIN}"

D=$(repo merge-commit)
git -C "${D}" checkout -q -b feature
printf '%s\n' "${BASE_CHANGELOG}" | sed 's/^- an old entry$/- an old entry\n- a direct entry/' > "${D}/CHANGELOG.md"
commit "${D}"
git -C "${D}" checkout -q -
git -C "${D}" merge -q --no-ff --no-edit feature >/dev/null
assert "a merge commit's [Unreleased] line is refused against HEAD^1" 1 "UNRELEASED" "${D}" 'HEAD^1'

D=$(tree symlink)
printf '%s\n' "${GOOD_ENTRY}" > "${WORK}/outside-fragment.md"
ln -s "${WORK}/outside-fragment.md" "${D}/changelog.d/14-link.md"
assert "a symlinked fragment is refused" 1 "SYMLINK  changelog.d/14-link.md: a fragment must be a regular file, not a symlink" "${D}"

D=$(tree dangling-symlink)
ln -s "${WORK}/no-such-fragment.md" "${D}/changelog.d/14-link.md"
assert "a dangling symlinked fragment is refused" 1 "SYMLINK  changelog.d/14-link.md" "${D}"

D=$(repo bad-base)
assert "a BASE that is no commit is refused" 1 "BADBASE  no-such-ref" "${D}" no-such-ref

if [ "${FAILURES}" -ne 0 ]; then
	echo "${FAILURES} case(s) failed"
	exit 1
fi
echo "all cases passed"
