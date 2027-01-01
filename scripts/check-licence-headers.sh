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
# check-licence-headers.sh: fail a change that adds the header of the licence
# go-qrdb had before it was dual-licensed (LICENSE, NOTICE).
#
# Usage: check-licence-headers.sh [<base-rev>]
#     Read the lines the working tree adds to <base-rev> (default
#     $LICENCE_HEADER_BASE, else HEAD^1). CI checks out with fetch-depth: 2,
#     so HEAD^1 is the commit the change lands on. Locally pass the main
#     branch: LICENCE_HEADER_BASE=origin/main make check-licence-headers.
#
# An added comment line that grants Apache 2.0, as the licence notice or as an
# SPDX tag, is a finding. Text in a string is not: the SBOM tool and its tests
# name that licence as data. Third-party files keep their own header: the
# paths in THIRD_PARTY below.
#
# A base that cannot be read is a failure, never a pass.

set -eu

die() {
	echo "check-licence-headers: $*" >&2
	exit 2
}

[ $# -le 1 ] || die "usage: check-licence-headers.sh [<base-rev>]"

# Files that are not ours, as git pathspecs.
THIRD_PARTY=':(exclude)sdk/go/proto/google/api :(exclude)internal/webtransport'

cd "$(git rev-parse --show-toplevel)" || die "not in a git clone"
base=${1:-${LICENCE_HEADER_BASE:-HEAD^1}}
git rev-parse --verify --quiet "${base}^{commit}" >/dev/null ||
	die "base '${base}' is not a commit in this clone. CI's lint-gates checkout needs fetch-depth: 2 for HEAD^1; locally, pass LICENCE_HEADER_BASE=origin/main."

work=$(mktemp -d)
trap 'rm -rf "${work:?}"' EXIT INT TERM

# THIRD_PARTY is a word list.
# shellcheck disable=SC2086
git -c core.quotePath=false diff --no-color --no-ext-diff --no-textconv --no-renames \
	--src-prefix=a/ --dst-prefix=b/ --unified=0 "${base}" -- . ${THIRD_PARTY} \
	>"${work}/diff" || die "git diff against '${base}' failed"

awk '
	/^diff --git / { inhunk = 0; next }
	!inhunk && /^\+\+\+ / { file = substr($0, 7); sub(/\t$/, "", file); next }
	/^@@ / { inhunk = 1; split($3, at, ","); line = substr(at[1], 2) + 0; next }
	inhunk && /^\+/ {
		text = substr($0, 2)
		if (text ~ /^[ \t]*(\/\/|\/\*|\*|#|--|;|<!--)[ \t*]*(Licensed under the Apache License|SPDX-License-Identifier:[ \t]*Apache-2\.0)/)
			print file ":" line ": " text
		line++
	}
' "${work}/diff" >"${work}/found"

if [ -s "${work}/found" ]; then
	cat "${work}/found" >&2
	echo "check-licence-headers: the lines above bring back the Apache header. go-qrdb is dual-licensed (AGPL-3.0 or commercial): copy the header of scripts/check-licence-headers.sh." >&2
	exit 1
fi
echo "check-licence-headers: no added Apache header against ${base}"
