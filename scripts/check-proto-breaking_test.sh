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
# Regression tests for check-proto-breaking.sh (#1778).
#
# The repository's own run passes on every ordinary change, so it exercises
# only the accepting branch. These cases drive each branch:
#
#   * buf absent: a failure, never a skip.
#   * a stand-in buf that reports a chosen exit status, which pins the
#     WireVersion decision without a real buf: a finding fails unless the
#     wire version rose, a lowered wire version fails, a buf error fails.
#   * git mode in a throwaway repository: what stages where, and a base that
#     is not a commit.
#   * the real buf on the seeded fixtures in
#     test/buildgates/testdata/protobreaking: additive passes, break fails,
#     break with a raised wire version passes. Without buf these are skipped
#     locally and fail under CI, where the toolchain image has buf.
#
# Usage: check-proto-breaking_test.sh [--absent-only]

set -eu

SCRIPT_DIR=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
CHECK="${SCRIPT_DIR}/check-proto-breaking.sh"
FIXTURES="${SCRIPT_DIR}/../test/buildgates/testdata/protobreaking"

WORK=$(mktemp -d)
trap 'rm -rf "${WORK}"' EXIT INT TERM

PASSED=0
FAILURES=0

# expect <accept|reject> <name> <want-substring> <cmd...>
expect() {
	want=$1
	name=$2
	text=$3
	shift 3
	set +e
	output=$("$@" 2>&1)
	status=$?
	set -e
	verdict=ok
	if [ "$want" = accept ] && [ "$status" -ne 0 ]; then verdict=bad; fi
	if [ "$want" = reject ] && [ "$status" -eq 0 ]; then verdict=bad; fi
	case "$output" in
	*"$text"*) ;;
	*) verdict=bad ;;
	esac
	if [ "$verdict" = ok ]; then
		printf '  PASS  %-66s (%s)\n' "$name" "$want"
		PASSED=$((PASSED + 1))
	else
		printf '  FAIL  %-66s (want %s, exit %s)\n' "$name" "$want" "$status"
		printf '%s\n' "$output" | sed 's/^/        /'
		FAILURES=$((FAILURES + 1))
	fi
}

finish() {
	echo ""
	echo "passed ${PASSED}, failed ${FAILURES}"
	[ "$FAILURES" -eq 0 ]
	exit $?
}

# ---------------------------------------------------------------------------
# buf absent.
# ---------------------------------------------------------------------------

expect reject "buf absent fails, never skips" "buf is not installed" \
	env BUF="${WORK}/no-such-dir/buf" "$CHECK" --dirs "${FIXTURES}/base" "${FIXTURES}/additive"

if [ "${1:-}" = "--absent-only" ]; then
	finish
fi

# ---------------------------------------------------------------------------
# A stand-in buf: lists what was staged, then exits FAKE_BUF_RC.
# ---------------------------------------------------------------------------

mkdir -p "${WORK}/bin"
cat >"${WORK}/bin/buf" <<-'EOF'
	#!/bin/sh
	find current base -name '*.proto' -type f | sort
	cat current/buf.yaml
	echo "fake: finding"
	exit "${FAKE_BUF_RC:-0}"
EOF
chmod +x "${WORK}/bin/buf"
FAKE="${WORK}/bin/buf"

# side <name> <wire-version|none>: a copy of base/ with the given wire version.
side() {
	d="${WORK}/sides/$1"
	rm -rf "$d"
	mkdir -p "$d"
	cp -R "${FIXTURES}/base/." "$d/"
	if [ "$2" = none ]; then
		rm -f "$d/wire_version.go"
	else
		printf 'package capabilities\n\nconst WireVersion uint32 = %s\n' "$2" >"$d/wire_version.go"
	fi
	echo "$d"
}

B1=$(side b1 1)
C1=$(side c1 1)
C2=$(side c2 2)
B2=$(side b2 2)
BN=$(side bnone none)
CN=$(side cnone none)

expect accept "no finding passes" "no breaking protobuf change" \
	env BUF="$FAKE" FAKE_BUF_RC=0 "$CHECK" --dirs "$B1" "$C1"
expect accept "both modules staged in buf.yaml" "- path: internal" \
	env BUF="$FAKE" FAKE_BUF_RC=0 "$CHECK" --dirs "$B1" "$C1"
expect reject "a finding at the same wire version fails" "without a WireVersion bump" \
	env BUF="$FAKE" FAKE_BUF_RC=100 "$CHECK" --dirs "$B1" "$C1"
expect reject "the failure prints buf's findings" "fake: finding" \
	env BUF="$FAKE" FAKE_BUF_RC=100 "$CHECK" --dirs "$B1" "$C1"
expect accept "a finding with the wire version raised passes" "WireVersion rose 1 -> 2" \
	env BUF="$FAKE" FAKE_BUF_RC=100 "$CHECK" --dirs "$B1" "$C2"
expect reject "a lowered wire version fails without a finding" "WireVersion fell from 2 to 1" \
	env BUF="$FAKE" FAKE_BUF_RC=0 "$CHECK" --dirs "$B2" "$C1"
expect accept "a base without wire_version.go counts as 0" "WireVersion rose 0 -> 1" \
	env BUF="$FAKE" FAKE_BUF_RC=100 "$CHECK" --dirs "$BN" "$C1"
expect reject "a current tree without wire_version.go fails" "wire_version.go does not exist" \
	env BUF="$FAKE" FAKE_BUF_RC=0 "$CHECK" --dirs "$B1" "$CN"
expect reject "a buf error is not a pass" "buf breaking exited 1" \
	env BUF="$FAKE" FAKE_BUF_RC=1 "$CHECK" --dirs "$B1" "$C1"

sed -i 's/^const WireVersion.*/const WireVersion = 1/' "${C1}/wire_version.go"
expect reject "an unparsable wire version line fails" "no 'const WireVersion uint32 = N' line" \
	env BUF="$FAKE" FAKE_BUF_RC=0 "$CHECK" --dirs "$B1" "$C1"

# ---------------------------------------------------------------------------
# Git mode, in a throwaway repository.
# ---------------------------------------------------------------------------

REPO="${WORK}/repo"
mkdir -p "${REPO}/sdk/go/proto/qrdb/v1" "${REPO}/pkg/api/v1" "${REPO}/pkg/capabilities" "${REPO}/x/testdata"
printf 'syntax = "proto3";\npackage qrdb.v1;\n' >"${REPO}/sdk/go/proto/qrdb/v1/pub.proto"
printf 'syntax = "proto3";\npackage api.v1;\n' >"${REPO}/pkg/api/v1/api.proto"
printf 'syntax = "proto3";\npackage skip.v1;\n' >"${REPO}/x/testdata/skip.proto"
(
	cd "$REPO"
	git init -q
	git config user.email t@example.test
	git config user.name t
	git config commit.gpgsign false
	git add -A
	git commit -q -m base
	printf 'package capabilities\n\nconst WireVersion uint32 = 1\n' >pkg/capabilities/wire_version.go
	printf 'syntax = "proto3";\npackage api.v1;\n' >pkg/api/v1/new.proto
)

in_repo() {
	(cd "$REPO" && "$@")
}

expect accept "git mode stages the public root without its prefix" "current/public/qrdb/v1/pub.proto" \
	in_repo env BUF="$FAKE" "$CHECK" HEAD
expect accept "git mode stages other files at their repository path" "base/internal/pkg/api/v1/api.proto" \
	in_repo env BUF="$FAKE" "$CHECK" HEAD
expect accept "git mode stages an untracked new file" "current/internal/pkg/api/v1/new.proto" \
	in_repo env BUF="$FAKE" "$CHECK" HEAD
expect accept "git mode reads a base without wire_version.go as 0" "WireVersion 0 -> 1" \
	in_repo env BUF="$FAKE" "$CHECK" HEAD
expect accept "PROTO_BREAKING_BASE names the base" "HEAD (" \
	in_repo env BUF="$FAKE" PROTO_BREAKING_BASE=HEAD "$CHECK"
expect reject "a base that is not a commit fails" "is not a commit in this clone" \
	in_repo env BUF="$FAKE" "$CHECK" HEAD^1

set +e
skipped=$(in_repo env BUF="$FAKE" "$CHECK" HEAD 2>&1)
set -e
case "$skipped" in
*skip.proto*)
	printf '  FAIL  %-66s (reject)\n' "git mode leaves testdata .proto files out"
	FAILURES=$((FAILURES + 1))
	;;
*)
	printf '  PASS  %-66s (reject)\n' "git mode leaves testdata .proto files out"
	PASSED=$((PASSED + 1))
	;;
esac

# ---------------------------------------------------------------------------
# The real buf on the seeded fixtures.
# ---------------------------------------------------------------------------

if command -v buf >/dev/null 2>&1; then
	expect accept "buf: an additive change passes" "no breaking protobuf change" \
		"$CHECK" --dirs "${FIXTURES}/base" "${FIXTURES}/additive"
	expect reject "buf: the seeded breaks fail" "without a WireVersion bump" \
		"$CHECK" --dirs "${FIXTURES}/base" "${FIXTURES}/break"
	expect reject "buf: the renumbered field is reported" "revision" \
		"$CHECK" --dirs "${FIXTURES}/base" "${FIXTURES}/break"
	RAISED="${WORK}/raised"
	mkdir -p "$RAISED"
	cp -R "${FIXTURES}/break/." "$RAISED/"
	printf 'package capabilities\n\nconst WireVersion uint32 = 2\n' >"${RAISED}/wire_version.go"
	expect accept "buf: the seeded breaks with the wire version raised pass" "WireVersion rose 1 -> 2" \
		"$CHECK" --dirs "${FIXTURES}/base" "$RAISED"
elif [ -n "${CI:-}" ]; then
	printf '  FAIL  %-66s\n' "buf is not on PATH under CI; the toolchain image must carry it"
	FAILURES=$((FAILURES + 1))
else
	echo "  SKIP  the real-buf fixture cases: buf is not on PATH (they run in CI's toolchain image)"
fi

finish
