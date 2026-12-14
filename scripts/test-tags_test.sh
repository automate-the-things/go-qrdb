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
# Tests for test-tags.sh: every set runs over PACKAGES, the narrowed set runs
# over NARROW_PACKAGES alone, and the discovery floors and argument checks
# refuse instead of passing a run that tested nothing.
#
# GOTEST and GOLIST are stubs: the stub go list prints one package per
# pattern it is given, and the stub go test logs its tags and packages.
set -u

SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
UNDER_TEST="${TEST_TAGS_SH:-$SCRIPT_DIR/test-tags.sh}"
pass=0; fail=0

ok()  { pass=$((pass+1)); printf '  ok    %s\n' "$1"; }
bad() { fail=$((fail+1)); printf '  FAIL  %s\n     %s\n' "$1" "$2"; }

TMP=$(mktemp -d); trap 'rm -rf "$TMP"' EXIT INT TERM
LOG="$TMP/gotest.log"

# golist -tags <tags> <pattern>...: one line per pattern.
cat > "$TMP/golist" <<'EOF'
#!/bin/sh
shift 2
printf '%s\n' "$@"
EOF
# gotest -tags <tags> <pattern>...: log "<tags>|<patterns>", fail under tags "bad".
cat > "$TMP/gotest" <<EOF
#!/bin/sh
t=\$2; shift 2
printf '%s|%s\n' "\$t" "\$*" >> "$LOG"
[ "\$t" != bad ]
EOF
chmod +x "$TMP/golist" "$TMP/gotest"

PKGS="./a ./b ./c"

run() {
	: > "$LOG"
	TEST_TAGS_ROOT="$TMP" GOTEST="$TMP/gotest" GOLIST="$TMP/golist" "$UNDER_TEST" "$@" 2>&1
}

# expect <name> <want-log> -- <args>: the run passes and go test ran exactly <want-log>.
expect() {
	_name=$1; _want=$2; shift 3
	out=$(run "$@"); rc=$?
	got=$(cat "$LOG")
	if [ "$rc" -eq 0 ] && [ "$got" = "$_want" ]; then
		ok "$_name"
	else
		bad "$_name" "rc=$rc ran [$got] want [$_want] out=$out"
	fi
}

# refuse <name> <want-text> -- <args>: the run fails and says <want-text>.
refuse() {
	_name=$1; _want=$2; shift 3
	out=$(run "$@"); rc=$?
	case "$rc:$out" in
	0:*) bad "$_name" "accepted it: $out" ;;
	*"$_want"*) ok "$_name" ;;
	*) bad "$_name" "rc=$rc out=$out" ;;
	esac
}

expect "every set runs over PACKAGES" "full|./a ./b ./c
noetcd|./a ./b ./c" -- "full noetcd" "$PKGS"

expect "the set at NARROW_AT runs over NARROW_PACKAGES alone, the others over PACKAGES" "full|./a
noetcd|./a ./b ./c" -- "full noetcd" "$PKGS" 1 ./a

# WITH_QRDB_ETCD=0 makes the etcd-off rung's tags equal the full rung's: only
# the position picks, so the equal reduced rung still runs every package.
expect "a reduced rung with the full rung's tags still runs over PACKAGES" "full|./a
full|./a ./b ./c" -- "full full" "$PKGS" 1 ./a

expect "NARROW_AT picks a later position alone" "full|./a ./b ./c
full|./a" -- "full full" "$PKGS" 2 ./a

refuse "a failing set fails the run" "FAILED under [bad]" -- "full bad" "$PKGS" 1 ./a
refuse "PACKAGES matching under 3 packages is refused" "want at least 3" -- "full noetcd" "./a ./b" 1 ./a
refuse "an empty NARROW_PACKAGES is refused" "NARROW_PACKAGES is empty" -- "full noetcd" "$PKGS" 1 ""
refuse "an empty NARROW_AT is refused" "NARROW_AT is empty" -- "full noetcd" "$PKGS" "" ./a
refuse "a NARROW_AT that is a tag set, not a position, is refused" "is not a position" -- "full noetcd" "$PKGS" full ./a
refuse "NARROW_AT 0 is refused" "is not a position" -- "full noetcd" "$PKGS" 0 ./a
refuse "a NARROW_AT past the sets is refused" "is past the 2 set(s)" -- "nopgsql nosql" "$PKGS" 3 ./a
refuse "three arguments are refused" "usage:" -- "full noetcd" "$PKGS" 1
refuse "an empty TAG_SETS is refused" "TAG_SETS is empty" -- "" "$PKGS"

# recipe <args>: the test-tags.sh line `make -n test-tags <args>` runs.
recipe() {
	make -s --no-print-directory -n -C "$SCRIPT_DIR/.." test-tags "$@" 2>&1 | grep 'test-tags.sh'
}

# check <name> <glob> <args>: the recipe under <args> matches <glob>.
check() {
	_name=$1; _glob=$2; shift 2
	got=$(recipe "$@")
	got=${got% }	# make leaves the space before empty narrowing arguments
	case "$got" in
	$_glob) ok "$_name" ;;
	*) bad "$_name" "recipe: $got" ;;
	esac
}

# The make target narrows only under TEST_TAGS_NARROW=1 (ci.yml, off
# pull_request), and only in the full rung's leg, by position.
check "make test-tags narrows the full rung by position under TEST_TAGS_NARROW=1" \
	'*test-tags.sh "x,y '*'" '*' "1" "./cmd/qrdbd/..."' TEST_TAGS_LEG=1 TEST_TAGS_NARROW=1 GO_BUILD_TAGS="x y"
check "make test-tags narrows every-leg runs by position under TEST_TAGS_NARROW=1" \
	'*test-tags.sh "x,y '*'" '*' "1" "./cmd/qrdbd/..."' TEST_TAGS_LEG= TEST_TAGS_NARROW=1 GO_BUILD_TAGS="x y"
check "make test-tags runs every package under the full rung by default" \
	'*test-tags.sh "x,y '*'" "./cmd/qrdbd/... ./cmd/qrdb/... ./pkg/service"' TEST_TAGS_LEG=1 GO_BUILD_TAGS="x y"
check "make test-tags runs every package under the full rung with TEST_TAGS_NARROW=0" \
	'*test-tags.sh "x,y '*'" "./cmd/qrdbd/... ./cmd/qrdb/... ./pkg/service"' TEST_TAGS_LEG=1 TEST_TAGS_NARROW=0 GO_BUILD_TAGS="x y"
check "make test-tags does not narrow a leg without the full rung" \
	'*test-tags.sh "'*'" "./cmd/qrdbd/... ./cmd/qrdb/... ./pkg/service"' TEST_TAGS_LEG=2 TEST_TAGS_NARROW=1

printf '\ntest-tags_test: %d passed, %d failed\n' "$pass" "$fail"
[ "$fail" -eq 0 ]
