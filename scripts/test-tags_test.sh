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

expect "the narrowed set runs over NARROW_PACKAGES alone, the others over PACKAGES" "full|./a
noetcd|./a ./b ./c" -- "full noetcd" "$PKGS" full ./a

expect "a leg without the narrowed set runs every set over PACKAGES" "nopgsql|./a ./b ./c
nosql|./a ./b ./c" -- "nopgsql nosql" "$PKGS" full ./a

refuse "a failing set fails the run" "FAILED under [bad]" -- "full bad" "$PKGS" full ./a
refuse "PACKAGES matching under 3 packages is refused" "want at least 3" -- "full noetcd" "./a ./b" full ./a
refuse "an empty NARROW_PACKAGES is refused" "NARROW_PACKAGES is empty" -- "full noetcd" "$PKGS" full ""
refuse "an empty NARROW_SET is refused" "NARROW_SET is empty" -- "full noetcd" "$PKGS" "" ./a
refuse "three arguments are refused" "usage:" -- "full noetcd" "$PKGS" full
refuse "an empty TAG_SETS is refused" "TAG_SETS is empty" -- "" "$PKGS"

# The make target passes the Makefile's full rung: under GO_BUILD_TAGS=x,y the
# recipe hands test-tags.sh set x,y and TEST_TAGS_FULL_PKGS.
recipe=$(make -s --no-print-directory -n -C "$SCRIPT_DIR/.." test-tags TEST_TAGS_LEG=1 GO_BUILD_TAGS="x y" 2>&1)
full_pkgs=$(make -s --no-print-directory -C "$SCRIPT_DIR/.." print-test-tags-full 2>&1)
case "$recipe" in
*'test-tags.sh "x,y '*'" '*' "x,y" "./cmd/qrdbd/..."'*)
	case "$full_pkgs" in
	*"pkgs ./cmd/qrdbd/..."*) ok "make test-tags narrows the full rung to TEST_TAGS_FULL_PKGS" ;;
	*) bad "make test-tags narrows the full rung to TEST_TAGS_FULL_PKGS" "print-test-tags-full: $full_pkgs" ;;
	esac ;;
*) bad "make test-tags narrows the full rung to TEST_TAGS_FULL_PKGS" "recipe: $recipe" ;;
esac

printf '\ntest-tags_test: %d passed, %d failed\n' "$pass" "$fail"
[ "$fail" -eq 0 ]
