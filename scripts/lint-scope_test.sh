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
# lint-scope_test.sh — the suite behind `make test-lint-scope` (#2540). Each
# scope case feeds paths to `scripts/lint-scope.sh --files` on stdin, against
# the live tree ($GO overrides `go`), with the scope `make lint LINT_BASE=`
# uses (LINT_TAGS, sdk/go the one nested module):
#
#   one package     pkg/ratelimit/token_bucket.go prints ./pkg/ratelimit and
#                   its importer ./pkg/clientlimit, not ./pkg/lease, not ALL
#   go.mod          prints ALL (so do go.sum, go.work, .golangci.yml, Makefile)
#   docs only       docs/leases/user.md prints nothing
#   nested change   sdk/go/sqlitevfs/api.go prints ./sdk/go/... and the root
#                   importer ./cmd/qrdb
#   nested, no      sdk/go/credentials/credentials.go prints ./sdk/go/... and
#   root importer   no root package
#   nested package  sdk/go/nosuchpkg/x.go, a .go path with no .go file left
#   deleted         beside it, prints ALL; a deleted non-Go or testdata file does not
#   go fails        a go whose every command fails prints ALL
#   lint none       --lint HEAD HEAD runs no golangci-lint
#   lint ALL        --lint with a tip that is not HEAD runs the full lint (./...)
#                   of the root module and of sdk/go
#   vet none        --vet HEAD HEAD runs no vet
#   vet ALL         --vet with a tip that is not HEAD runs the full sweep
#   bad args        no arguments, or --lint without a tip, exit 2

set -u

here=$(cd "$(dirname "$0")" && pwd)
script="$here/lint-scope.sh"
root=$(cd "$here/.." && pwd)
physroot=$(cd "$root" && pwd -P)
fails=0

pass() { echo "PASS: $1"; }
fail() {
	echo "FAIL: $1"
	fails=$((fails + 1))
}

has() { printf '%s\n' "$1" | grep -qxF "$2"; }

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

lint_tags=$(make -s --no-print-directory -C "$here/.." print-build-tags | tr ' ' ',')

scope() {
	printf '%s\n' "$@" | SCOPE_TAG_SETS="$lint_tags" SCOPE_NESTED=sdk/go "$script" --files 2>/dev/null
}

got=$(scope pkg/ratelimit/token_bucket.go)
rc=$?
if [ "$rc" -eq 0 ] && has "$got" ./pkg/ratelimit && has "$got" ./pkg/clientlimit && ! has "$got" ./pkg/lease && ! has "$got" ALL; then
	pass "one package"
else
	fail "one package: rc=$rc got [$got]"
fi

for p in go.mod go.sum go.work .golangci.yml Makefile; do
	got=$(scope pkg/ratelimit/token_bucket.go "$p")
	rc=$?
	if [ "$rc" -eq 0 ] && [ "$got" = ALL ]; then pass "$p is ALL"; else fail "$p is ALL: rc=$rc got [$got]"; fi
done

got=$(scope docs/leases/user.md)
rc=$?
if [ "$rc" -eq 0 ] && [ -z "$got" ]; then pass "docs only"; else fail "docs only: rc=$rc got [$got]"; fi

got=$(scope sdk/go/sqlitevfs/api.go)
rc=$?
if [ "$rc" -eq 0 ] && has "$got" ./sdk/go/... && has "$got" ./cmd/qrdb; then
	pass "nested change"
else
	fail "nested change: rc=$rc got [$got]"
fi

got=$(scope sdk/go/credentials/credentials.go)
rc=$?
if [ "$rc" -eq 0 ] && [ "$got" = ./sdk/go/... ]; then
	pass "nested change, no root importer"
else
	fail "nested change, no root importer: rc=$rc got [$got]"
fi

# No .go file is left at the path: the package was deleted, and a root package
# may still import it.
got=$(scope sdk/go/nosuchpkg/x.go)
rc=$?
if [ "$rc" -eq 0 ] && [ "$got" = ALL ]; then pass "nested package deleted"; else fail "nested package deleted: rc=$rc got [$got]"; fi

# A deleted file that is no Go file, or that is a testdata fixture of a package
# still there, deletes no package.
got=$(scope sdk/go/nosuchpkg/x.txt sdk/go/credentials/testdata/gone.go)
rc=$?
if [ "$rc" -eq 0 ] && [ "$got" = ./sdk/go/... ]; then
	pass "nested deletion of no package"
else
	fail "nested deletion of no package: rc=$rc got [$got]"
fi

mkdir -p "$tmp/bin"
printf '#!/bin/sh\nexit 1\n' >"$tmp/bin/badgo"
chmod +x "$tmp/bin/badgo"
got=$(printf 'pkg/ratelimit/token_bucket.go\n' | GO="$tmp/bin/badgo" SCOPE_TAG_SETS="$lint_tags" SCOPE_NESTED=sdk/go "$script" --files 2>/dev/null)
rc=$?
if [ "$rc" -eq 0 ] && [ "$got" = ALL ]; then pass "go fails"; else fail "go fails: rc=$rc got [$got]"; fi

# A fake golangci-lint and vet record their directory and arguments.
log="$tmp/log"
printf '#!/bin/sh\nprintf "%%s: %%s\\n" "$(pwd -P)" "$*" >>"%s"\n' "$log" >"$tmp/bin/fake"
chmod +x "$tmp/bin/fake"
# The empty tree is no commit, so it is never HEAD.
notip=4b825dc642cb6eb9a060e54bf8d69288fbee4904

: >"$log"
out=$(GOLINT="$tmp/bin/fake" LINT_TAGS="$lint_tags" "$script" --lint HEAD HEAD 2>&1)
rc=$?
if [ "$rc" -eq 0 ] && [ ! -s "$log" ]; then pass "lint none"; else fail "lint none: rc=$rc out [$out] log [$(cat "$log")]"; fi

: >"$log"
out=$(GOLINT="$tmp/bin/fake" LINT_TAGS="$lint_tags" "$script" --lint HEAD "$notip" 2>&1)
rc=$?
if [ "$rc" -eq 0 ] && has "$(cat "$log")" "$physroot: run --build-tags $lint_tags ./..." &&
	has "$(cat "$log")" "$physroot/sdk/go: run --config $root/.golangci.yml --build-tags $lint_tags ./..."; then
	pass "lint ALL"
else
	fail "lint ALL: rc=$rc out [$out] log [$(cat "$log")]"
fi

: >"$log"
out=$(GOVET="$tmp/bin/fake vet" TAG_SETS="$lint_tags" GORM_TAGS=gt "$script" --vet HEAD HEAD 2>&1)
rc=$?
if [ "$rc" -eq 0 ] && [ ! -s "$log" ]; then pass "vet none"; else fail "vet none: rc=$rc out [$out] log [$(cat "$log")]"; fi

# GOLIST answers one package per module and set, so the full sweep's
# matched-no-packages guard passes; test/clusterproof and test/etcdconformance
# each need a set that names their tag.
: >"$log"
out=$(GOVET="$tmp/bin/fake vet" GOLIST="echo example.com/p" TAG_SETS="$lint_tags x,clusterproof x,etcdconformance" GORM_TAGS=gt "$script" --vet HEAD "$notip" 2>&1)
rc=$?
if [ "$rc" -eq 0 ] && has "$(cat "$log")" "$physroot: vet -tags $lint_tags ./..." && has "$(cat "$log")" "$physroot/sdk/go/gorm/conformance: vet -tags gt ./..."; then
	pass "vet ALL"
else
	fail "vet ALL: rc=$rc out [$out] log [$(cat "$log")]"
fi

"$script" >/dev/null 2>&1
rc=$?
if [ "$rc" -eq 2 ]; then pass "no arguments"; else fail "no arguments: rc=$rc"; fi
"$script" --lint HEAD >/dev/null 2>&1
rc=$?
if [ "$rc" -eq 2 ]; then pass "lint without a tip"; else fail "lint without a tip: rc=$rc"; fi

if [ "$fails" -ne 0 ]; then
	echo "lint-scope_test.sh: $fails failed"
	exit 1
fi
echo "lint-scope_test.sh: all passed"
