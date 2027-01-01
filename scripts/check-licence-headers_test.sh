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
# check-licence-headers_test.sh: each branch of check-licence-headers.sh, on a
# throwaway repository, asserting the exit status and the diagnostic.
#
# Usage: check-licence-headers_test.sh    (no arguments; needs a temp dir)

set -eu

SCRIPT_DIR=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
CHECK="${SCRIPT_DIR}/check-licence-headers.sh"

WORK=$(mktemp -d)
trap 'rm -rf "${WORK:?}"' EXIT INT TERM
unset LICENCE_HEADER_BASE

FAILURES=0
OLD='Licensed under the Apache License, Version 2.0 (the "License");'

REPO="${WORK}/repo"
git init -q "${REPO}"
cd "${REPO}"
git config user.name test
git config user.email test@example.invalid
git config commit.gpgsign false
mkdir -p pkg sdk/go/proto/google/api internal/webtransport
printf '// Copyright\n//\n// %s\n\npackage pkg\n' "${OLD}" >pkg/kept.go
printf 'package pkg\n' >pkg/plain.go
git add -A
git commit -qm base
BASE=$(git rev-parse HEAD)

# assert NAME WANT_STATUS WANT_TEXT [BASE]: run the check, then drop the change.
assert() {
	set +e
	OUTPUT=$("${CHECK}" ${4:+"$4"} 2>&1)
	GOT=$?
	set -e
	case "${GOT}:${OUTPUT}" in
	"$2:"*"$3"*) echo "ok   $1" ;;
	*)
		echo "FAIL $1: exit ${GOT}, want $2 and '$3'"
		echo "${OUTPUT}" | sed 's/^/     /'
		FAILURES=$((FAILURES + 1))
		;;
	esac
	git reset -q --hard "${BASE}"
}

# add PATH FORMAT: commit one new file; the format's %s is the old notice.
add() {
	# shellcheck disable=SC2059
	printf "$2" "${OLD}" >"$1"
	git add -A
	git commit -qm change
}

add pkg/new.go '// Copyright\n//\n// %s\n\npackage pkg\n'
assert "a new Go file with the old header" 1 "pkg/new.go:3:"
add pkg/new.go '/*\n * Copyright\n *\n * %s\n */\npackage pkg\n'
assert "the old header in a block comment" 1 "pkg/new.go:4:"
add pkg/new.sh '#!/bin/sh\n#\n# %s\n'
assert "the old header in a shell script" 1 "pkg/new.sh:3:"
add pkg/new.go '// SPDX-License-Identifier: Apache-2.0\npackage pkg\n'
assert "the SPDX tag" 1 "pkg/new.go:1:"
add pkg/plain.go '// %s\n\npackage pkg\n'
assert "the old header added to an existing file" 1 "pkg/plain.go:1:"
add "pkg/a b.go" '// %s\npackage pkg\n'
assert "a path with a space" 1 "pkg/a b.go:1:"

add pkg/new.go '// This file is part of go-qrdb.\npackage pkg\n'
assert "the new header" 0 "no added Apache header"
add pkg/new.go 'package pkg\n\nconst notice = "%s"\n'
assert "the licence named in a string" 0 "no added Apache header"
printf '\nvar x int\n' >>pkg/kept.go
git commit -qam change
assert "a change to a file that has the old header" 0 "no added Apache header"
add sdk/go/proto/google/api/new.proto '// %s\n'
assert "a third-party proto" 0 "no added Apache header"
add internal/webtransport/new.go '// %s\n'
assert "a third-party package" 0 "no added Apache header"

add pkg/new.go '// %s\npackage pkg\n'
git commit -q --allow-empty -m second
assert "the base argument reaches past the last commit" 1 "pkg/new.go:1:" "${BASE}"
add pkg/new.go '// %s\npackage pkg\n'
git commit -q --allow-empty -m second
LICENCE_HEADER_BASE="${BASE}"
export LICENCE_HEADER_BASE
assert "the base from the environment" 1 "pkg/new.go:1:"
unset LICENCE_HEADER_BASE

assert "no parent commit" 2 "fetch-depth: 2"
assert "an unknown base" 2 "is not a commit" no-such-rev

if [ "${FAILURES}" -ne 0 ]; then
	echo "${FAILURES} failure(s)"
	exit 1
fi
echo "all cases passed"
