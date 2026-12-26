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
# Fails unless a trivy binary reports exactly the pinned version.

set -eu

if [ "$#" -ne 2 ]; then
	echo "usage: check-trivy-version.sh <trivy-binary> <pin>" >&2
	exit 2
fi
bin="$1"
pin="$2"

if ! report="$("$bin" --version 2>&1)"; then
	echo "ERROR: '$bin --version' failed:" >&2
	printf '%s\n' "$report" >&2
	exit 1
fi

got=""
count=0
nl='
'
IFS_SAVE="$IFS"
IFS="$nl"
set -f # split on newlines only, never glob the report
for line in $report; do
	case "$line" in
	"Version: "*)
		got="${line#Version: }"
		count=$((count + 1))
		;;
	esac
done
IFS="$IFS_SAVE"

if [ "$count" -ne 1 ]; then
	echo "ERROR: '$bin --version' printed ${count} 'Version: ' lines, want 1:" >&2
	printf '%s\n' "$report" >&2
	exit 1
fi
if [ "$got" != "${pin#v}" ]; then
	echo "ERROR: trivy reports version '${got}', want exactly '${pin#v}'" >&2
	exit 1
fi
echo "ok: trivy ${got}"
