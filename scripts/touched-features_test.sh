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
# touched-features_test.sh — the suite behind `make test-touched-features`.
# Each case feeds paths to `scripts/touched-features.sh --files` on stdin and
# compares the printed lines, against the live features.mk table:
#
#   lock file           a test/integration file one feature maps, whose
#                       helpers no other file names, prints that feature
#                       (distributed-locks)
#   shared file         a file two features map prints both (api-server,
#                       capabilities), plus auth-factors, one of
#                       whose files calls a helper it declares
#   helper caller       batch_import_cli_test.go (key-value) declares
#                       runQRDBStdin, which tx_cli_test.go (transactions)
#                       calls: both print
#   helper in unmapped  admin_cluster_cli_test.go declares a cluster helper
#   file                an unmapped helper file names: ALL
#   unmapped test file  a test/integration file no feature maps prints ALL
#   shared + docs       a docs-only path beside it adds nothing
#   docs only           docs/ and *.md paths print nothing
#   Makefile            prints ALL (it holds the dispatch)
#   package             a Go package path prints ALL (the table maps no
#                       package, and ruling 1171 forbids a second list)
#   features.mk         the table itself prints ALL
#   workflow            .github prints ALL
#   empty               no paths print nothing
#   bad args            one non-flag argument exits 2

set -u

here=$(cd "$(dirname "$0")" && pwd)
script="$here/touched-features.sh"
fails=0
nl='
'

check() {
	name=$1
	input=$2
	want=$3
	got=$(printf '%s' "$input" | "$script" --files 2>&1)
	rc=$?
	if [ "$rc" -eq 0 ] && [ "$got" = "$want" ]; then
		echo "PASS: $name"
	else
		echo "FAIL: $name: rc=$rc want [$want] got [$got]"
		fails=$((fails + 1))
	fi
}

check "lock file" "test/integration/lock_cli_test.go$nl" "distributed-locks"
check "shared file" "test/integration/cli_multiprotocol_test.go$nl" "api-server${nl}auth-factors${nl}capabilities"
check "shared + docs" "test/integration/cli_multiprotocol_test.go${nl}docs/watch/architecture.md$nl" "api-server${nl}auth-factors${nl}capabilities"
check "helper caller" "test/integration/batch_import_cli_test.go$nl" "key-value${nl}transactions"
check "helper in unmapped file" "test/integration/admin_cluster_cli_test.go$nl" "ALL"
check "unmapped test file" "test/integration/no_such_cli_test.go$nl" "ALL"
check "docs only" "docs/watch/architecture.md${nl}README.md$nl" ""
check "Makefile" "Makefile$nl" "ALL"
check "package" "pkg/lease/lease.go$nl" "ALL"
check "features.mk" "test/integration/features.mk$nl" "ALL"
check "workflow" ".github/workflows/ci.yml$nl" "ALL"
check "empty" "" ""

"$script" a </dev/null >/dev/null 2>&1
rc=$?
if [ "$rc" -eq 2 ]; then
	echo "PASS: bad args"
else
	echo "FAIL: bad args: rc=$rc want 2"
	fails=$((fails + 1))
fi

if [ "$fails" -ne 0 ]; then
	echo "touched-features_test.sh: $fails case(s) failed"
	exit 1
fi
