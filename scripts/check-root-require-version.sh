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
# check-root-require-version.sh VERSION [DIR]: every lockstep module that
# requires the root module requires it at VERSION, the release being cut.
#
# Inside this repository a nested module builds against the root through its
# `replace => ../..`, so a stale require builds and tests green here. A
# consumer outside it gets no replace: it resolves the root at the required
# version, and a nested module released at VERSION that uses root API newer
# than its require does not compile there (go-qrdb#2331). A module that does
# not require the root has nothing to check.

set -eu

SCRIPT_DIR=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)

VERSION=${1:-}
if [ -z "${VERSION}" ]; then
	echo "usage: check-root-require-version.sh VERSION [DIR]"
	exit 2
fi

cd "${2:-.}"

# go.mod is read as text, not through `go mod edit`, so the check needs no Go
# toolchain on the releasing host.
ROOT=""
if [ -f go.mod ]; then
	ROOT=$(awk '$1 == "module" { print $2; exit }' go.mod) || ROOT=""
fi
if [ -z "${ROOT}" ]; then
	echo "could not read the root module path from go.mod"
	exit 1
fi

# NO PIPE: a failing discovery must fail this check, not arrive as an empty
# module list and a green audit.
MODULES=$("${SCRIPT_DIR}/lockstep-modules.sh" .) || {
	echo "could not determine the lockstep module set"
	exit 1
}

FAILED=0
for MODULE in ${MODULES}; do
	if [ ! -f "${MODULE}/go.mod" ]; then
		echo "MISSING  ${MODULE}/go.mod"
		FAILED=1
		continue
	fi
	# One requirement per line, single or block form: "require ROOT VERSION",
	# or "ROOT VERSION" inside require ( ... ).
	FOUND=$(awk -v root="${ROOT}" '
		$1 == "require" && $2 == "(" { inblock = 1; next }
		inblock && $1 == ")" { inblock = 0; next }
		inblock && $1 == root { print $2 }
		!inblock && $1 == "require" && $2 == root { print $3 }
	' "${MODULE}/go.mod") || {
		echo "could not read ${MODULE}/go.mod"
		FAILED=1
		continue
	}
	if [ -z "${FOUND}" ]; then
		echo "no root   ${MODULE} — does not require ${ROOT}"
		continue
	fi
	if [ "${FOUND}" != "${VERSION}" ]; then
		echo "STALE    ${MODULE} requires ${ROOT} ${FOUND}, not the release ${VERSION}"
		FAILED=1
		continue
	fi
	echo "current  ${MODULE} requires ${ROOT} ${VERSION}"
done

if [ "${FAILED}" -ne 0 ]; then
	echo "set each nested module's root require to the release before tagging:"
	echo "  go mod edit -require=${ROOT}@${VERSION} <module>/go.mod"
	exit 1
fi
