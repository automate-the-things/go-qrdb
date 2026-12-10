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
# changelog-assemble_test.sh: scripts/changelog-assemble.sh on throwaway
# trees, asserting the exit status, the diagnostic, the CHANGELOG.md and
# VERSION it writes, and that a refused run leaves the tree untouched.
#
# Usage: changelog-assemble_test.sh    (no arguments; needs a temp dir)

set -eu

SCRIPT_DIR=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
ASSEMBLE="${SCRIPT_DIR}/changelog-assemble.sh"

WORK=$(mktemp -d)
trap 'rm -rf "${WORK}"' EXIT INT TERM

FAILURES=0
export CHANGELOG_DATE=2026-03-04

fail() {
	echo "FAIL $1"
	FAILURES=$((FAILURES + 1))
}

# assert NAME EXPECTED_STATUS EXPECTED_SUBSTRING DIR VERSION
assert() {
	NAME="$1"
	WANT_STATUS="$2"
	WANT_TEXT="$3"

	set +e
	OUTPUT=$("${ASSEMBLE}" "$4" "$5" 2>&1)
	GOT_STATUS=$?
	set -e

	if [ "${GOT_STATUS}" -ne "${WANT_STATUS}" ]; then
		fail "${NAME}: exit ${GOT_STATUS}, want ${WANT_STATUS}"
		echo "${OUTPUT}" | sed 's/^/     /'
		return
	fi
	case "${OUTPUT}" in
	*"${WANT_TEXT}"*) echo "ok   ${NAME}" ;;
	*)
		fail "${NAME}: output does not mention '${WANT_TEXT}'"
		echo "${OUTPUT}" | sed 's/^/     /'
		;;
	esac
}

# same NAME FILE WANT: FILE holds exactly WANT and a final newline.
same() {
	printf '%s\n' "$3" > "${WORK}/want"
	if cmp -s "${WORK}/want" "$2"; then
		echo "ok   $1"
	else
		fail "$1: ${2##*/} differs from the expected text"
		diff -u "${WORK}/want" "$2" | sed 's/^/     /' || true
	fi
}

# tree NAME CHANGELOG [VERSION]: a directory holding CHANGELOG.md, VERSION
# (default 0.2.0-alpha) and changelog.d/README.md.
tree() {
	DIR="${WORK}/$1"
	mkdir -p "${DIR}/changelog.d"
	printf '# changelog.d\n' > "${DIR}/changelog.d/README.md"
	printf '%s\n' "$2" > "${DIR}/CHANGELOG.md"
	printf '%s\n' "${3:-0.2.0-alpha}" > "${DIR}/VERSION"
	echo "${DIR}"
}

# fragment DIR FILE TEXT: changelog.d/FILE holding TEXT.
fragment() {
	printf '%s\n' "$3" > "$1/changelog.d/$2"
}

# snapshot DIR: copy DIR aside for untouched.
snapshot() {
	rm -rf "$1.orig"
	cp -R "$1" "$1.orig"
}

# untouched NAME DIR: DIR equals its snapshot, byte for byte.
untouched() {
	if diff -r "$2.orig" "$2" >/dev/null; then
		echo "ok   $1"
	else
		fail "$1: the tree changed"
		diff -r "$2.orig" "$2" | sed 's/^/     /' || true
	fi
}

CHANGELOG='# Changelog

Header text.

## [Unreleased]

### Fixed

- old fixed entry

### Added

- old added entry
  with a continuation line

### Dependencies

- bumped a module

### Fixed

- second old fixed entry

## [0.2.0-alpha] - 2026-01-02

### Added

- released entry'

# --- a release cut ---

D=$(tree cut "${CHANGELOG}")
fragment "${D}" 20-twenty.md 'Added:

- fragment twenty'
fragment "${D}" 3-three.md 'Fixed:
- fragment three

- fragment three, second item'
fragment "${D}" 100-hundred.md 'Added:
- fragment hundred'
fragment "${D}" 9-nine.md 'Security:
- fragment nine'
assert "a release cut passes check-version-reconciled" 0 \
	"VERSION and the newest CHANGELOG heading both name 0.3.0-alpha" "${D}" v0.3.0-alpha
same "the section groups by Section, [Unreleased] first, fragments in number order" "${D}/CHANGELOG.md" '# Changelog

Header text.

## [Unreleased]

## [0.3.0-alpha] - 2026-03-04

### Added

- old added entry
  with a continuation line
- fragment twenty
- fragment hundred

### Fixed

- old fixed entry
- second old fixed entry
- fragment three

- fragment three, second item

### Security

- fragment nine

### Dependencies

- bumped a module

## [0.2.0-alpha] - 2026-01-02

### Added

- released entry'
same "VERSION is written without the v" "${D}/VERSION" '0.3.0-alpha'
LEFT=$(ls -A "${D}/changelog.d")
if [ "${LEFT}" = README.md ]; then
	echo "ok   the fragments are deleted and README.md is kept"
else
	fail "changelog.d holds '${LEFT}' after the cut, want README.md alone"
fi
if "${SCRIPT_DIR}/check-changelog-fragments.sh" "${D}" >/dev/null 2>&1; then
	echo "ok   the cut tree passes check-changelog-fragments"
else
	fail "the cut tree fails check-changelog-fragments"
fi

D=$(tree fragments-only '# Changelog

## [Unreleased]

## [0.2.0-alpha] - 2026-01-02

- released entry')
fragment "${D}" 7-seven.md 'Removed:
- fragment seven'
assert "fragments alone make a release" 0 "1 fragment(s) and the [Unreleased] entries are now ## [1.0.0] - 2026-03-04" "${D}" 1.0.0
same "an empty [Unreleased] stays as its heading" "${D}/CHANGELOG.md" '# Changelog

## [Unreleased]

## [1.0.0] - 2026-03-04

### Removed

- fragment seven

## [0.2.0-alpha] - 2026-01-02

- released entry'

D=$(tree first-release '# Changelog

## [Unreleased]

### Changed

- the first change')
assert "a first release, with no earlier section, is cut" 0 "both name 0.1.0-rc" "${D}" 0.1.0-rc
same "the first release ends the file" "${D}/CHANGELOG.md" '# Changelog

## [Unreleased]

## [0.1.0-rc] - 2026-03-04

### Changed

- the first change'

D=$(tree bytewise '# Changelog

## [Unreleased]

## [0.2.0-alpha] - 2026-01-02

- released entry')
fragment "${D}" 20-ab.md 'Fixed:
- fragment ab'
fragment "${D}" 20-a-b.md 'Fixed:
- fragment a-b'
set +e
OUTPUT=$(env LC_ALL=en_US.UTF-8 LANG=en_US.UTF-8 "${ASSEMBLE}" "${D}" 0.4.0-alpha 2>&1)
GOT_STATUS=$?
set -e
if [ "${GOT_STATUS}" -eq 0 ]; then
	echo "ok   a cut under en_US.UTF-8 passes"
else
	fail "a cut under en_US.UTF-8: exit ${GOT_STATUS}, want 0"
	echo "${OUTPUT}" | sed 's/^/     /'
fi
same "fragments with one number sort bytewise" "${D}/CHANGELOG.md" '# Changelog

## [Unreleased]

## [0.4.0-alpha] - 2026-03-04

### Fixed

- fragment a-b
- fragment ab

## [0.2.0-alpha] - 2026-01-02

- released entry'

# --- refusals leave the tree untouched ---

set +e
OUTPUT=$("${ASSEMBLE}" 2>&1)
GOT_STATUS=$?
set -e
case "${GOT_STATUS}:${OUTPUT}" in
2:*"usage: changelog-assemble.sh DIR VERSION"*) echo "ok   no arguments is a usage error" ;;
*) fail "no arguments: exit ${GOT_STATUS}, want 2 and the usage line" ;;
esac

for bad in 0.3 0.3.0.1 01.3.0 0.3.0-gamma 0.3.0-alpha.1 vv0.3.0 release; do
	D=$(tree "badversion-${bad}" "${CHANGELOG}")
	fragment "${D}" 3-three.md 'Fixed:
- fragment three'
	snapshot "${D}"
	assert "version '${bad}' is refused" 1 "BADVERSION  '${bad}'" "${D}" "${bad}"
	untouched "version '${bad}' leaves the tree untouched" "${D}"
done

D=$(tree baddate "${CHANGELOG}")
snapshot "${D}"
CHANGELOG_DATE=2026-3-4
assert "a malformed CHANGELOG_DATE is refused" 1 "BADDATE" "${D}" 0.3.0-alpha
CHANGELOG_DATE=2026-03-04
untouched "a malformed date leaves the tree untouched" "${D}"

D=$(tree missing "${CHANGELOG}")
rm "${D}/CHANGELOG.md"
assert "a missing CHANGELOG.md is refused" 1 "MISSING  CHANGELOG.md" "${D}" 0.3.0-alpha

D=$(tree bad-fragment "${CHANGELOG}")
fragment "${D}" 3-three.md 'Fixed:
- fragment three'
fragment "${D}" 4-Four.md 'Fixed:
- fragment four'
snapshot "${D}"
assert "a malformed fragment refuses the cut" 1 "REFUSED" "${D}" 0.3.0-alpha
assert "the refusal names the fragment" 1 "BADNAME  changelog.d/4-Four.md" "${D}" 0.3.0-alpha
untouched "a malformed fragment leaves the tree untouched" "${D}"

D=$(tree symlink "${CHANGELOG}")
fragment "${D}" 3-three.md 'Fixed:
- fragment three'
printf 'Fixed:\n- fragment outside\n' > "${WORK}/outside-fragment.md"
ln -s "${WORK}/outside-fragment.md" "${D}/changelog.d/14-link.md"
snapshot "${D}"
assert "a symlinked fragment is refused and nothing is written" 1 "SYMLINK  changelog.d/14-link.md" "${D}" 0.3.0-alpha
untouched "a symlinked fragment leaves the tree untouched" "${D}"
if [ -L "${D}/changelog.d/14-link.md" ] && [ "$(readlink "${D}/changelog.d/14-link.md")" = "${WORK}/outside-fragment.md" ]; then
	echo "ok   the symlinked fragment is kept"
else
	fail "the symlinked fragment changed"
fi

D=$(tree exists "${CHANGELOG}")
fragment "${D}" 3-three.md 'Fixed:
- fragment three'
snapshot "${D}"
assert "a version that already has a section is refused" 1 "EXISTS   CHANGELOG.md already has a ## [0.2.0-alpha] section" "${D}" v0.2.0-alpha
untouched "an existing version leaves the tree untouched" "${D}"

D=$(tree unreleased-second '# Changelog

## [0.2.0-alpha] - 2026-01-02

- released entry

## [Unreleased]

### Fixed

- misplaced')
snapshot "${D}"
assert "[Unreleased] that is not the first section is refused" 1 "NOUNRELEASED  CHANGELOG.md's first ## section (line 3)" "${D}" 0.3.0-alpha
untouched "a misplaced [Unreleased] leaves the tree untouched" "${D}"

D=$(tree no-unreleased '# Changelog

Nothing yet.')
fragment "${D}" 3-three.md 'Fixed:
- fragment three'
snapshot "${D}"
assert "a CHANGELOG.md with no [Unreleased] is refused" 1 "NOUNRELEASED  CHANGELOG.md has no ## [Unreleased] section" "${D}" 0.3.0-alpha
untouched "no [Unreleased] leaves the tree untouched" "${D}"

D=$(tree text '# Changelog

## [Unreleased]

- an entry under no subsection

## [0.2.0-alpha] - 2026-01-02

- released entry')
snapshot "${D}"
assert "[Unreleased] text outside a subsection is refused" 1 "TEXT     CHANGELOG.md line 5" "${D}" 0.3.0-alpha
untouched "stray [Unreleased] text leaves the tree untouched" "${D}"

D=$(tree nothing '# Changelog

## [Unreleased]

### Fixed

## [0.2.0-alpha] - 2026-01-02

- released entry')
snapshot "${D}"
assert "a release with no entry is refused" 1 "NOTHING" "${D}" 0.3.0-alpha
untouched "an empty release leaves the tree untouched" "${D}"

# --- an interrupted cut exits and leaves the tree untouched ---

# A sort on PATH that holds the cut, after its temp directory exists, until the
# test has sent the signal. A background job ignores SIGINT in a shell without
# job control, so the case sends SIGTERM, which the same trap handles.
REAL_SORT=$(command -v sort)
mkdir -p "${WORK}/bin" "${WORK}/tmp"
printf '#!/bin/sh\n: > "%s/held"\nwhile [ ! -e "%s/release" ]; do sleep 0.1; done\nexec "%s" "$@"\n' \
	"${WORK}" "${WORK}" "${REAL_SORT}" > "${WORK}/bin/sort"
chmod +x "${WORK}/bin/sort"
D=$(tree interrupted "${CHANGELOG}")
fragment "${D}" 3-three.md 'Fixed:
- fragment three'
snapshot "${D}"
env PATH="${WORK}/bin:${PATH}" TMPDIR="${WORK}/tmp" "${ASSEMBLE}" "${D}" 0.3.0-alpha > "${WORK}/interrupted.out" 2>&1 &
PID=$!
N=0
while [ ! -e "${WORK}/held" ] && [ "${N}" -lt 300 ]; do
	sleep 0.1
	N=$((N + 1))
done
kill -TERM "${PID}"
: > "${WORK}/release"
set +e
wait "${PID}"
GOT_STATUS=$?
set -e
if [ "${GOT_STATUS}" -eq 130 ]; then
	echo "ok   a SIGTERM during the cut exits 130"
else
	fail "a SIGTERM during the cut: exit ${GOT_STATUS}, want 130"
	sed 's/^/     /' "${WORK}/interrupted.out"
fi
untouched "an interrupted cut leaves the tree untouched" "${D}"
if [ -z "$(ls -A "${WORK}/tmp")" ]; then
	echo "ok   an interrupted cut removes its temp directory"
else
	fail "an interrupted cut left $(ls -A "${WORK}/tmp") in its temp directory"
fi

if [ "${FAILURES}" -ne 0 ]; then
	echo "${FAILURES} case(s) failed"
	exit 1
fi
echo "all cases passed"
