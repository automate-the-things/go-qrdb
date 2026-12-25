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
# Regression tests for scripts/repro-compare.sh: identical directories pass;
# a changed byte, a missing file, an extra file and a file holding its
# builder's checkout path, home, user or host name each fail naming the file;
# every differing file is named, not only the first; and what cannot be
# compared (no facts, incomplete facts, an empty or missing directory) is
# refused.
#
# Usage: repro-compare_test.sh             (no network, no go toolchain needed)
#        repro-compare_test.sh put-back    (needs go; make test-repro-put-back)
#
# put-back runs the one case that takes real builds: qrdbd built twice with
# the commit's time passes, and built twice with BUILD_DATE put back to the
# clock fails naming the binary. Each binary runs (on linux/amd64) and must
# print the date it was built with: HEAD's, read here without the Makefile, or
# the clock's. A build that fails, go missing included,
# fails the case.

set -euo pipefail

SCRIPT_DIR=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
COMPARE="$SCRIPT_DIR/repro-compare.sh"

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT INT TERM
cd "$work"

pass=0
fail=0

ok() {
	printf '  PASS  %s\n' "$1"
	pass=$((pass + 1))
}

bad() {
	printf '  FAIL  %s: %s\n' "$1" "$2"
	sed 's/^/          /' out
	fail=$((fail + 1))
}

# setup writes two identical builds, a and b, by two different builders. Both
# hold "agent", which is a's user and a word of the program.
setup() {
	rm -rf a b a.facts b.facts
	mkdir -p a/sub
	printf '\177ELF\0User-agent\0code\n' >a/qrdbd-1-linux-amd64
	printf '\177ELF\0other\n' >a/qrdb-1-linux-amd64
	echo sdk >a/sub/sdk.tgz
	cp -R a b
	printf '%s\n' checkout=/work/one/go-qrdb home=/home/agent user=agent host=runner-one >a.facts
	printf '%s\n' checkout=/srv/two/src home=/var/lib/two user=zelda host=runner-two >b.facts
}

# expect <label> <rc> <line>... compares a and b and asserts the exit status
# and that the output is exactly the lines, in order.
expect() {
	local label="$1" want_rc="$2" rc=0
	shift 2
	"$COMPARE" compare a b >out 2>&1 || rc=$?
	printf '%s\n' "$@" >want
	if [ "$rc" -ne "$want_rc" ]; then
		bad "$label" "exited $rc, want $want_rc"
	elif ! diff -u want out >delta.txt; then
		cat delta.txt >>out
		bad "$label" "output differs (diff -u want got)"
	else
		ok "$label"
	fi
}

sum() { sha256sum <"$1" | cut -d' ' -f1; }

q=qrdbd-1-linux-amd64
c=qrdb-1-linux-amd64
failed1="repro-compare: FAILED: 1 findings between a and b"
okline="repro-compare: OK: 3 files are identical in a and b, and none holds its builder's checkout, home, user or host"

# finish prints the totals and ends the script.
finish() {
	echo
	echo "repro-compare_test.sh: ${pass} passed, ${fail} failed"
	[ "$fail" -eq 0 ] || exit 1
	exit 0
}

# build <dir> [BUILD_DATE=<time>] builds qrdbd for linux/amd64 into <dir>, as
# a release does, at version 1: <dir>/$q. The caller's SOURCE_DATE_EPOCH is
# dropped, so the default stamp is what is tested.
build() {
	local dir="$1"
	shift
	rm -rf "$dir"
	mkdir "$dir"
	env -u SOURCE_DATE_EPOCH "${MAKE:-make}" --no-print-directory -C "$SCRIPT_DIR/.." repro-server \
		PLATFORM=linux/amd64 RELEASE_DIR="$work/$dir" BUILD_VERSION=1 "$@" >out 2>&1 && return
	bad "build $dir $*" "make repro-server failed"
	finish
}

# expect_built <dir> <date> asserts that <dir>/$q prints <date>, and no other,
# as its build date.
expect_built() {
	local label="the binary in $1 prints the build date $2" rc=0
	"$1/$q" version >out 2>&1 || rc=$?
	if [ "$rc" -ne 0 ]; then
		bad "$label" "version exited $rc"
	elif [ "$(grep '^  built:' out)" != "  built:  $2" ]; then
		bad "$label" "want the one built line '  built:  $2'"
	else
		ok "$label"
	fi
}

# put_back proves the comparison catches the clock stamp. Each pair is built
# from one checkout with one toolchain, so BUILD_DATE is all that can differ;
# the clock's two readings are fixed, so the case never waits for a second.
put_back() {
	local head
	head=$(TZ=UTC git -C "$SCRIPT_DIR/.." show -s --no-show-signature \
		--date=format-local:%Y-%m-%dT%H:%M:%SZ --format=%cd HEAD)
	setup
	build a
	build b
	expect_built a "$head"
	expect_built b "$head"
	expect "two builds stamped with the commit's time pass" 0 "${okline/3 files/1 files}"

	build a BUILD_DATE=2026-01-02T03:04:05Z
	build b BUILD_DATE=2026-01-02T03:04:06Z
	expect_built a 2026-01-02T03:04:05Z
	expect_built b 2026-01-02T03:04:06Z
	expect "two builds stamped from the clock fail naming the binary" 1 \
		"repro-compare: $q: differs: sha256 $(sum "a/$q") in a, $(sum "b/$q") in b" "$failed1"
}

case "${1:-}" in
'') ;;
put-back)
	put_back
	finish
	;;
*)
	echo "usage: repro-compare_test.sh [put-back]" >&2
	exit 2
	;;
esac

setup
expect "identical builds pass, a user name that is a program word included" 0 "$okline"

setup
printf X >>"b/$q"
expect "a changed byte fails naming the file" 1 \
	"repro-compare: $q: differs: sha256 $(sum "a/$q") in a, $(sum "b/$q") in b" "$failed1"

setup
printf X >>"b/$q"
printf X >>"b/$c"
printf X >>b/sub/sdk.tgz
expect "every differing file is named, not only the first" 1 \
	"repro-compare: $c: differs: sha256 $(sum "a/$c") in a, $(sum "b/$c") in b" \
	"repro-compare: $q: differs: sha256 $(sum "a/$q") in a, $(sum "b/$q") in b" \
	"repro-compare: sub/sdk.tgz: differs: sha256 $(sum a/sub/sdk.tgz) in a, $(sum b/sub/sdk.tgz) in b" \
	"repro-compare: FAILED: 3 findings between a and b"

setup
rm "b/$c"
expect "a file missing from the second build fails naming it" 1 \
	"repro-compare: $c: missing from b" "$failed1"

setup
echo extra >b/extra
expect "an extra file in the second build fails naming it" 1 \
	"repro-compare: extra: missing from a" "$failed1"

setup
ln -sf "$work/a/$c" "b/$c"
expect "a symbolic link in place of a file fails naming it" 1 \
	"repro-compare: $c: not a regular file in b" "$failed1"

# Each fact of each builder, held by that builder's copy alone.
while read -r d name value; do
	setup
	printf '\0%s\0' "$value" >>"$d/$c"
	expect "$d's copy holding its builder's $name fails naming the file" 1 \
		"repro-compare: $c: differs: sha256 $(sum "a/$c") in a, $(sum "b/$c") in b" \
		"repro-compare: $c: the copy in $d holds its builder's $name, '$value'" \
		"repro-compare: FAILED: 2 findings between a and b"
done <<'EOF'
a checkout /work/one/go-qrdb
a user agent
a host runner-one
b checkout /srv/two/src
b home /var/lib/two
b user zelda
b host runner-two
EOF

# Identical bytes, but both builders share the value the file holds.
setup
printf '\0/work/one/go-qrdb\0' >>"a/$c"
cp "a/$c" "b/$c"
printf '%s\n' checkout=/work/one/go-qrdb home=/var/lib/two user=zelda host=runner-two >b.facts
expect "identical files holding a checkout path both builds share fail" 1 \
	"repro-compare: $c: the copy in a holds its builder's checkout, '/work/one/go-qrdb'" \
	"repro-compare: $c: the copy in b holds its builder's checkout, '/work/one/go-qrdb'" \
	"repro-compare: FAILED: 2 findings between a and b"

setup
rm b.facts
expect "a build without facts is refused" 2 \
	"repro-compare: b.facts is missing; the job that built b writes it with: repro-compare.sh facts b"

setup
printf '%s\n' checkout=/srv/two/src home=/var/lib/two user= host=runner-two >b.facts
expect "an empty fact is refused" 2 "repro-compare: b.facts has no user"

setup
echo user=second >>a.facts
expect "a fact given twice is refused" 2 "repro-compare: a.facts has more than one user"

setup
rm -r a b
mkdir a b
expect "two empty directories are refused" 2 "repro-compare: a holds no file"

setup
rm -r b
expect "a missing directory is refused" 2 "repro-compare: b is not a directory"

setup
rm -r b
ln -s a b
expect "a directory compared with itself is refused" 2 "repro-compare: a and b are the same directory"

setup
HOME=/home/fixture "$COMPARE" facts a/ >out
printf '%s\n' "checkout=$work" home=/home/fixture "user=$(id -un)" "host=$(uname -n)" >want
label="facts writes the builder's checkout, home, user and host beside the directory"
if diff -u want a.facts >>out; then ok "$label"; else bad "$label" "a.facts differs (diff -u want got)"; fi

finish
