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
# check-root-require-version_test.sh: check-root-require-version.sh against
# throwaway module trees -- a current require passes, a stale one (block or
# single-line form) fails, a module without the root require is skipped, and
# a missing version or module set fails.

set -eu

SCRIPT_DIR=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
CHECK="${SCRIPT_DIR}/check-root-require-version.sh"

WORK=$(mktemp -d)
trap 'rm -rf "${WORK}"' EXIT

FAILURES=0

# fixture DIR BLOCK_VERSION SINGLE_VERSION: a root module with two nested
# modules requiring it (block and single-line form) and one that does not.
fixture() {
	mkdir -p "$1/sdk/a" "$1/sdk/b" "$1/sdk/c"
	printf 'module example.com/root\n\ngo 1.22\n' >"$1/go.mod"
	printf 'module example.com/root/sdk/a\n\ngo 1.22\n\nrequire (\n\texample.com/dep v1.2.3\n\texample.com/root %s\n)\n\nreplace example.com/root => ../..\n' "$2" >"$1/sdk/a/go.mod"
	printf 'module example.com/root/sdk/b\n\ngo 1.22\n\nrequire example.com/root %s\n\nreplace example.com/root => ../..\n' "$3" >"$1/sdk/b/go.mod"
	printf 'module example.com/root/sdk/c\n\ngo 1.22\n\nrequire example.com/rootless v1.0.0\n' >"$1/sdk/c/go.mod"
}

# expect NAME WANT_RC WANT_TEXT DIR VERSION
expect() {
	name=$1 want_rc=$2 want_text=$3
	shift 3
	rc=0
	out=$("${CHECK}" "$@" 2>&1) || rc=$?
	if [ "${rc}" -ne "${want_rc}" ]; then
		echo "FAIL ${name}: exit ${rc}, want ${want_rc}"
		printf '%s\n' "${out}"
		FAILURES=$((FAILURES + 1))
		return
	fi
	case "${out}" in
	*"${want_text}"*) echo "ok   ${name}" ;;
	*)
		echo "FAIL ${name}: output lacks \"${want_text}\""
		printf '%s\n' "${out}"
		FAILURES=$((FAILURES + 1))
		;;
	esac
}

fixture "${WORK}/current" v1.1.0-alpha v1.1.0-alpha
expect "every root require is the release" 0 "current  sdk/b requires example.com/root v1.1.0-alpha" v1.1.0-alpha "${WORK}/current"
expect "a module without the root require is skipped" 0 "no root   sdk/c" v1.1.0-alpha "${WORK}/current"
expect "the previous release's require is stale" 1 "STALE    sdk/a requires example.com/root v1.1.0-alpha, not the release v1.2.0-alpha" v1.2.0-alpha "${WORK}/current"

fixture "${WORK}/block" v1.0.0-alpha v1.1.0-alpha
expect "a stale block-form require fails" 1 "STALE    sdk/a requires example.com/root v1.0.0-alpha" v1.1.0-alpha "${WORK}/block"

fixture "${WORK}/single" v1.1.0-alpha v1.0.0-alpha
expect "a stale single-line require fails" 1 "STALE    sdk/b requires example.com/root v1.0.0-alpha" v1.1.0-alpha "${WORK}/single"

mkdir -p "${WORK}/nosdk"
printf 'module example.com/root\n\ngo 1.22\n' >"${WORK}/nosdk/go.mod"
expect "no module set fails closed" 1 "could not determine the lockstep module set" v1.1.0-alpha "${WORK}/nosdk"

expect "no version is a usage error" 2 "usage:" ""

if [ "${FAILURES}" -ne 0 ]; then
	echo "${FAILURES} case(s) failed"
	exit 1
fi
echo "check-root-require-version: all cases pass"
