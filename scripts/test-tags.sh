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
# test-tags.sh: run go test over the command surface under every reduced-protocol tag set.
#
# usage: test-tags.sh <TAG_SETS> <PACKAGES> [<NARROW_AT> <NARROW_PACKAGES>]
#
# With NARROW_AT, the set at that 1-based position in TAG_SETS runs over
# NARROW_PACKAGES instead of PACKAGES: the Makefile names the full rung by its
# position, whose other packages the coverage legs already test under that same
# set. The position, not the tag string, picks it: a reduced rung whose tags
# happen to equal the full rung's (etcd off under WITH_QRDB_ETCD=0) still runs
# over PACKAGES.
set -eu

ROOT="${TEST_TAGS_ROOT:-.}"

# Overridable for the same reason GOVET is overridable in vet-modules.sh: a
# toolchain override or CI wrapper must reach the actual test invocation,
# not a hardcoded `go test`.
GOTEST="${GOTEST:-go test}"
GOLIST="${GOLIST:-go list}"

# MIN_PACKAGES is the discovery floor. ./cmd/qrdbd, ./cmd/qrdb and
# pkg/service exist under every combination this script is ever called
# with -- none of the three is itself behind a build tag -- so a count
# below this is discovery silently matching nothing, the same hazard
# vet-modules.sh's packages_under names, not a measurement of a clean run.
MIN_PACKAGES=3
# NARROW_MIN_PACKAGES is the floor for NARROW_PACKAGES, ./cmd/qrdbd alone.
NARROW_MIN_PACKAGES=1

die() { printf '%s\n' "$@" >&2; exit 1; }

# packages_under <tags> <packages> counts the packages <packages> matches under <tags>.
packages_under() {
	_out=$(cd "$ROOT" && $GOLIST -tags "$1" $2 2>/dev/null) || { printf '?\n'; return 0; }
	printf '%s\n' "$_out" | grep -c . || true
}

[ $# -eq 2 ] || [ $# -eq 4 ] || die "usage: test-tags.sh <TAG_SETS> <PACKAGES> [<NARROW_AT> <NARROW_PACKAGES>]"
TAG_SETS="$1"
PACKAGES="$2"
NARROW_AT="${3:-}"
NARROW_PACKAGES="${4:-}"
[ -n "$TAG_SETS" ] || die "test-tags: TAG_SETS is empty; make must pass it"
[ -n "$PACKAGES" ] || die "test-tags: PACKAGES is empty; make must pass it"
NARROW_SET=
if [ $# -eq 4 ]; then
	[ -n "$NARROW_AT" ] || die "test-tags: NARROW_AT is empty; make must pass it"
	[ -n "$NARROW_PACKAGES" ] || die "test-tags: NARROW_PACKAGES is empty; make must pass it"
	case "$NARROW_AT" in
	*[!0-9]*|0*) die "test-tags: NARROW_AT '$NARROW_AT' is not a position (1, 2, ...)" ;;
	esac
	i=0
	for t in $TAG_SETS; do
		i=$((i + 1))
		[ "$i" -eq "$NARROW_AT" ] && NARROW_SET=$t
	done
	[ -n "$NARROW_SET" ] || die "test-tags: NARROW_AT $NARROW_AT is past the $i set(s) of TAG_SETS"
fi

echo "test-tags: declared combinations:"
printf '  %s\n' $TAG_SETS

rc=0
n=0
for t in $TAG_SETS; do
	n=$((n + 1))
	over=$PACKAGES
	min=$MIN_PACKAGES
	if [ "$n" = "$NARROW_AT" ]; then
		over=$NARROW_PACKAGES
		min=$NARROW_MIN_PACKAGES
	fi
	pkgs=$(packages_under "$t" "$over")
	if [ "$pkgs" = "?" ]; then
		rc=1
		echo "    DISCOVERY FAILED under [$t] -- go list itself errored, not a measurement of zero"
		continue
	fi
	if [ "$pkgs" -lt "$min" ]; then
		rc=1
		echo "    MATCHED $pkgs PACKAGE(S) under [$t], want at least $min -- discovery silently shrank"
		continue
	fi
	echo "==> [$pkgs packages] $GOTEST -tags \"$t\" $over"
	(cd "$ROOT" && $GOTEST -tags "$t" $over) || { rc=1; echo "    FAILED under [$t]"; }
done

[ $rc -eq 0 ] || die "test-tags: at least one tag combination failed its tests, or matched too few packages"
if [ -n "$NARROW_SET" ]; then
	echo "test-tags: clean — $n combinations run over $PACKAGES, set $NARROW_AT [$NARROW_SET] over $NARROW_PACKAGES alone"
else
	echo "test-tags: clean — $n combinations run over $PACKAGES"
fi
