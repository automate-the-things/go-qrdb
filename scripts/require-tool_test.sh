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
# Regression tests for require-tool.sh's version comparison.
#
# The pins in ci.yml match the runner image, so running the check on a healthy
# runner only ever exercises the ACCEPTING branch. Every rejecting branch —
# which is the entire reason the script exists — would otherwise ship untested.
#
# The comparison under test is the one place this can fail open. Written as a
# substring test (`case "$report" in *"$bare"*`) it accepts `v11.8.0` for a
# `v1.8.0` pin and `v12.29.0` for a `v2.29.0` pin: CI runs an unintended
# scanner version and prints `ok`, which is a check looser than the property it
# claims. So the near-misses are cases here, and `--mutate` re-loosens the
# comparison in a COPY of the script to prove they still catch it.
#
# The fakes print the REAL output formats, captured from the actual binaries
# rather than written from memory:
#
#	golangci-lint has version 2.14.0 built with go1.27.1 from (unknown, ...
#	Version: v2.29.0
#	Go: go1.27.1 / Scanner: govulncheck@v1.8.0
#	Version:    1.3.0+unreleased          (oras version)
#	GitVersion:    v3.0.2                 (cosign version)
#
# govulncheck's is the one that matters most: its output's FIRST version-shaped
# token is the GO TOOLCHAIN's, so a generic "find something version-shaped"
# extractor would pin the wrong number. There is a case below for exactly that.
#
# Usage: require-tool_test.sh [--mutate]   (no network, no Go build)

set -eu

SCRIPT_DIR=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
subject="${SCRIPT_DIR}/require-tool.sh"
mutate=""
[ "${1:-}" = "--mutate" ] && mutate=1

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT INT TERM
mkdir -p "$work/bin"
# PATH is REPLACED, not prepended. Prepending leaves a developer's real
# gosec/golangci-lint reachable, so the "tool is absent" case finds the real
# binary and reports accept. A test for absence has to be able to make the tool
# absent. `go` is needed by the subject only on the github.com branch, which
# these tests never take; the rest is coreutils.
PATH="$work/bin:/usr/bin:/bin"
export PATH
# Never the github.com branch: these tests must never reach the network.
GITHUB_SERVER_URL="https://forge.example"
export GITHUB_SERVER_URL

if [ -n "$mutate" ]; then
	# Reinstate the substring comparison the real script refuses to use.
	# shellcheck disable=SC2016  # a sed script: expansion here would be the bug
	sed -e 's|^if \[ "${got#v}" != "${pin#v}" \]; then$|if ! (case "$report" in *"${pin#v}"*) true;; *) false;; esac); then|' \
		"$subject" > "$work/subject.sh"
	chmod +x "$work/subject.sh"
	subject="$work/subject.sh"
	# shellcheck disable=SC2016  # a literal pattern, not an expansion
	if ! grep -q 'case "$report" in' "$subject"; then
		echo "MUTATION DID NOT APPLY — the line it rewrites has changed." >&2
		echo "These tests cannot claim to have been verified. Fix the mutation." >&2
		exit 1
	fi
	echo "### MUTATED: comparison loosened back to a substring test"
fi

fake() { # fake <name> <stdout...>
	name="$1"
	shift
	{
		echo '#!/bin/sh'
		echo 'cat <<'"'"'EOF'"'"''
		printf '%s\n' "$@"
		echo 'EOF'
	} > "$work/bin/$name"
	chmod +x "$work/bin/$name"
}

# fake_command <name> <stdout...> — a tool that reports its version to the
# command `version` alone and, as oras and cosign do, knows no version flag.
fake_command() {
	fake "$@"
	{
		echo '#!/bin/sh'
		echo '[ "$*" = version ] || { echo "Error: unknown flag: $1" >&2; exit 1; }'
		tail -n +2 "$work/bin/$1"
	} > "$work/command"
	chmod +x "$work/command"
	mv "$work/command" "$work/bin/$1"
}

# fake_oras <version> / fake_cosign <version> — what `go install` of the pinned
# release prints, with its version replaced by <version>.
fake_oras() {
	fake_command oras "Version:    $1" 'Go version: go1.27.5' 'OS/Arch:    linux/amd64'
}
fake_cosign() {
	fake_command cosign '  ____    ___    ____    ___    ____   _   _' \
		'cosign: A tool for Container Signing, Verification and Storage in an OCI registry.' '' \
		"GitVersion:    $1" 'GitCommit:     unknown' 'GitTreeState:  unknown' \
		'BuildDate:     unknown' 'GoVersion:     go1.27.5' 'Compiler:      gc' 'Platform:      linux/amd64'
}

pass=0
fail=0
expect() { # expect <accept|reject> <label> <bin> <pin> <module>
	want="$1"
	label="$2"
	shift 2
	if "$subject" "$@" >"$work/out" 2>&1; then
		got=accept
	else
		got=reject
	fi
	if [ "$got" = "$want" ]; then
		printf '  PASS  %-58s (%s)\n' "$label" "$got"
		pass=$((pass + 1))
	else
		printf '  FAIL  %-58s want %s, got %s\n' "$label" "$want" "$got"
		sed 's/^/          /' "$work/out"
		fail=$((fail + 1))
	fi
}

GCL=github.com/golangci/golangci-lint/v2/cmd/golangci-lint
GOSEC=github.com/securego/gosec/v2/cmd/gosec
GOVULN=golang.org/x/vuln/cmd/govulncheck
ORAS=oras.land/oras/cmd/oras
COSIGN=github.com/sigstore/cosign/v3/cmd/cosign

echo "== real output, matching pin: must ACCEPT =="
fake golangci-lint 'golangci-lint has version 2.14.0 built with go1.27.1 from (unknown, modified: ?, mod sum: "h1:ot8QffRa4LzAAEgtvNYrVs9esxQ7xoTwoAv6uhp4ngA=") on (unknown)'
expect accept "golangci-lint 2.14.0 vs pin v2.14.0" golangci-lint v2.14.0 "$GCL"
fake gosec 'Version: v2.29.0' 'Git tag: ' 'Build date: '
expect accept "gosec v2.29.0 vs pin v2.29.0" gosec v2.29.0 "$GOSEC"
fake govulncheck 'Go: go1.27.1' 'Scanner: govulncheck@v1.8.0' 'DB: https://vuln.go.dev'
expect accept "govulncheck v1.8.0 vs pin v1.8.0" govulncheck v1.8.0 "$GOVULN"
fake buf '1.75.0'
expect accept "buf 1.75.0 vs pin v1.75.0" buf v1.75.0 github.com/bufbuild/buf/cmd/buf
fake buf '11.75.0'
expect reject "buf 11.75.0 vs pin v1.75.0  (prefix digit)" buf v1.75.0 github.com/bufbuild/buf/cmd/buf
fake_oras 1.3.0+unreleased
expect accept "oras 1.3.0+unreleased vs pin v1.3.0  (go install)" oras v1.3.0 "$ORAS"
fake_oras 1.3.0
expect accept "oras 1.3.0 vs pin v1.3.0  (release binary)" oras v1.3.0 "$ORAS"
fake_cosign v3.0.2
expect accept "cosign v3.0.2 vs pin v3.0.2" cosign v3.0.2 "$COSIGN"

echo "== NEAR MISS: the substring hole. Must REJECT =="
fake govulncheck 'Go: go1.27.1' 'Scanner: govulncheck@v11.8.0' 'DB: https://vuln.go.dev'
expect reject "govulncheck v11.8.0 vs pin v1.8.0  (prefix digit)" govulncheck v1.8.0 "$GOVULN"
fake gosec 'Version: v12.29.0' 'Git tag: ' 'Build date: '
expect reject "gosec v12.29.0 vs pin v2.29.0  (prefix digit)" gosec v2.29.0 "$GOSEC"
fake golangci-lint 'golangci-lint has version 12.14.0 built with go1.27.1 from (unknown) on (unknown)'
expect reject "golangci-lint 12.14.0 vs pin v2.14.0  (prefix digit)" golangci-lint v2.14.0 "$GCL"
fake gosec 'Version: v2.29.01' 'Git tag: ' 'Build date: '
expect reject "gosec v2.29.01 vs pin v2.29.0  (suffix digit)" gosec v2.29.0 "$GOSEC"
fake gosec 'Version: v2.29.0-rc1' 'Git tag: ' 'Build date: '
expect reject "gosec v2.29.0-rc1 vs pin v2.29.0  (prerelease)" gosec v2.29.0 "$GOSEC"
for near in 11.3.0+unreleased 1.3.01+unreleased 1.3.0-rc.1+unreleased 1.3.0+unreleased.1 1.3.0+other 1.3.0+; do
	fake_oras "$near"
	expect reject "oras $near vs pin v1.3.0" oras v1.3.0 "$ORAS"
done
for near in v13.0.2 v3.0.21 v3.0.2-rc.1 v3.0.2+dirty; do
	fake_cosign "$near"
	expect reject "cosign $near vs pin v3.0.2" cosign v3.0.2 "$COSIGN"
done

echo "== THE SKEW THIS REPO ACTUALLY HAD: must REJECT =="
# ci.yml once installed an older golangci-lint unconditionally over an image
# baking the pinned one, so the job linted with the version the workflow named
# and believed it was the image's (#195). With the install gone, this is what a
# stale image looks like after a pin bump: the previous release, named, loudly,
# instead of silently substituted.
fake golangci-lint 'golangci-lint has version 2.13.2 built with go1.27.1 from (unknown, modified: ?, mod sum: "h1:bCyq3E4vo9qwzifjpzJqYndEt7Ncva80qkk8G2B4TXU=") on (unknown)'
expect reject "golangci-lint 2.13.2 vs pin v2.14.0  (the #195 substitution)" golangci-lint v2.14.0 "$GCL"

echo "== the WRONG-TOKEN trap: a generic extractor would take the Go version =="
# If the pin were ever the same shape as the toolchain version in the output, a
# loose extractor matches `go1.27.1` and reports a pass for a tool that is a
# completely different version.
fake govulncheck 'Go: go1.27.1' 'Scanner: govulncheck@v1.8.0' 'DB: https://vuln.go.dev'
expect reject "govulncheck vs pin v1.27.1  (must not match 'Go: go1.27.1')" govulncheck v1.27.1 "$GOVULN"
fake_oras 1.3.0+unreleased
expect reject "oras vs pin v1.27.5  (must not match 'Go version:')" oras v1.27.5 "$ORAS"
fake_cosign v3.0.2
expect reject "cosign vs pin v1.27.5  (must not match 'GoVersion:')" cosign v1.27.5 "$COSIGN"

echo "== unparseable / unreadable: must REJECT, never fall back to looser =="
fake gosec 'Version: dev' 'Git tag: ' 'Build date: '
expect reject "gosec 'dev' vs pin v2.29.0  (the unattributable-scan defect)" gosec v2.29.0 "$GOSEC"
fake gosec 'some format nobody documented'
expect reject "gosec output with no Version: line" gosec v2.29.0 "$GOSEC"
{
	echo '#!/bin/sh'
	echo 'exit 3'
} > "$work/bin/gosec"
chmod +x "$work/bin/gosec"
expect reject "gosec refuses to report a version at all" gosec v2.29.0 "$GOSEC"
fake_cosign devel
expect reject "cosign 'devel' vs pin v3.0.2  (built from a checkout)" cosign v3.0.2 "$COSIGN"
fake staticcheck 'staticcheck 2026.2.1'
expect reject "a tool with NO documented format is not verified by guessing" staticcheck 2026.2.1 honnef.co/go/tools/cmd/staticcheck

echo "== absent tool on a self-hosted runner: must REJECT, never install =="
rm -f "$work/bin/gosec"
expect reject "gosec absent (must not silently network-install)" gosec v2.29.0 "$GOSEC"

echo ""
echo "passed ${pass}, failed ${fail}"

if [ -n "$mutate" ]; then
	if [ "$fail" -eq 0 ]; then
		echo "MUTATION SURVIVED: loosening the comparison to a substring broke" >&2
		echo "NOTHING. These tests do not test the property they claim to." >&2
		exit 1
	fi
	echo "mutation killed by ${fail} case(s) — the near-miss tests are real."
	exit 0
fi

[ "$fail" -eq 0 ] || exit 1
