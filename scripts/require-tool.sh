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
# require-tool.sh: make a Go analysis tool available at its exact pinned version, or fail.

set -eu

bin="${1:?usage: require-tool.sh <binary> <pin> <module-path> [go-install args...]}"
pin="${2:?missing pinned version}"
module="${3:?missing module path}"
shift 3

# The image records what it baked. Read it back when present: a version skew
# between this workflow's pin and the image's is a real inconsistency, and
# surfacing it here means it is caught before a scan runs rather than inferred
# afterwards from a result nobody can reproduce.
manifest=/etc/ci-runner-tools.txt
if [ -r "$manifest" ]; then
	echo "runner image tool manifest:"
	sed 's/^/  /' "$manifest"
fi

if ! command -v "$bin" >/dev/null 2>&1; then
	case "${GITHUB_SERVER_URL:-}" in
	https://github.com)
		echo "note: ${bin} is absent; installing ${module}@${pin} (GitHub-hosted runner, no baked image)"
		go install "$@" "${module}@${pin}"
		# actions/setup-go puts GOPATH/bin on PATH, which is what made the
		# install-then-run-bare arrangement work before. Assert it rather than
		# assume it, and assert it HERE: an exported PATH does not survive this
		# script, so if the binary is not reachable now it will not be reachable
		# in the step that runs it, and that failure would arrive looking like a
		# missing tool rather than a broken PATH.
		command -v "$bin" >/dev/null 2>&1 || {
			echo "FAIL: installed ${module}@${pin} but ${bin} is still not on PATH." >&2
			echo "Expected $(go env GOPATH)/bin to be on PATH (actions/setup-go)." >&2
			exit 1
		}
		;;
	*)
		echo "FAIL: ${bin} is not installed on this runner." >&2
		echo "It is supposed to be baked into the runner image at ${pin}." >&2
		echo "Refusing to install it over the network: that is the intermittent" >&2
		echo "ENETUNREACH failure this arrangement exists to remove, and a job" >&2
		echo "that silently reinstates it hides an image defect (#179)." >&2
		echo "Ask for the runner image to be rebuilt." >&2
		exit 1
		;;
	esac
fi

# Self-report. Tools disagree on the flag, so try both spellings; oras and
# cosign have a command for it and no flag. A tool that answers none has not
# told us its version, and that is a failure.
case "$bin" in
oras | cosign) spellings=version ;;
*) spellings='--version -version' ;;
esac
report=
for spelling in $spellings; do
	if report="$("$bin" "$spelling" 2>&1)" && [ -n "$report" ]; then
		break
	fi
	report=
done
if [ -z "$report" ]; then
	echo "FAIL: ${bin} would not report a version." >&2
	echo "An unreadable version is not a matching version." >&2
	exit 1
fi

# EXTRACT THE VERSION TOKEN FROM EACH TOOL'S DOCUMENTED FORMAT, then compare it
# EXACTLY. A substring test (`case "$report" in *"$bare"*`) FAILS OPEN: a
# `v1.8.0` pin accepts a report saying `v11.8.0`, and a `v2.29.0` pin accepts
# `v12.29.0`. CI would then run an unintended scanner version and print `ok` —
# defeating the exact reproducibility assertion this check exists to make. A
# check looser than the property it claims is the same defect as no check, with
# a green tick on top. require-tool_test.sh carries those near-misses as cases
# and can re-loosen this line to prove they still fail.
#
# A GENERIC "find something version-shaped" regex is not the fix either, and
# govulncheck shows why: its output's FIRST version-shaped token is the Go
# toolchain's.
#
#	Go: go1.27.1
#	Scanner: govulncheck@v1.8.0
#
# A loose extractor pins the wrong number. So each tool is parsed by its own
# documented line, anchored at the start of it:
#
#	golangci-lint   golangci-lint has version 2.14.0 built with go1.27.1 ...
#	gosec           Version: v2.29.0
#	govulncheck     Scanner: govulncheck@v1.8.0
#	actionlint      1.7.12   (first line alone; build details follow)
#	buf             1.75.0   (the whole output, one line)
#	oras            Version:        1.3.0+unreleased
#	cosign          GitVersion:    v3.0.2
#
# oras compiles its version in and marks every build but its own release
# binaries "+unreleased" (internal/version), so that is what `go install` of a
# release prints. Only that mark is taken off: other build metadata is no match.
# cosign prints the module version `go install` recorded in the binary, and
# "devel" when it was built from a checkout.
#
# An UNRECOGNISED tool is a hard failure rather than a fallback to something
# looser. A version format nobody has read is a version that cannot be
# verified, and guessing at it is how the substring test got written.
case "$bin" in
golangci-lint)
	got="$(printf '%s\n' "$report" |
		sed -n 's/^golangci-lint has version \([^[:space:]][^[:space:]]*\).*/\1/p' |
		head -1)"
	;;
gosec)
	got="$(printf '%s\n' "$report" |
		sed -n 's/^Version:[[:space:]][[:space:]]*\([^[:space:]][^[:space:]]*\)[[:space:]]*$/\1/p' |
		head -1)"
	;;
govulncheck)
	got="$(printf '%s\n' "$report" |
		sed -n 's/^Scanner:[[:space:]][[:space:]]*govulncheck@\([^[:space:]][^[:space:]]*\).*/\1/p' |
		head -1)"
	;;
actionlint)
	# The first line is the bare version; the lines after it describe the build.
	got="$(printf '%s\n' "$report" |
		sed -n '1s/^\(v\{0,1\}[0-9][0-9.]*\)[[:space:]]*$/\1/p')"
	;;
buf)
	# One line, the bare version and nothing else.
	got="$(printf '%s\n' "$report" |
		sed -n '1s/^\(v\{0,1\}[0-9][0-9.]*\)[[:space:]]*$/\1/p')"
	;;
oras)
	got="$(printf '%s\n' "$report" |
		sed -n 's/^Version:[[:space:]][[:space:]]*\([^[:space:]+][^[:space:]+]*\)\(+unreleased\)\{0,1\}[[:space:]]*$/\1/p' |
		head -1)"
	;;
cosign)
	got="$(printf '%s\n' "$report" |
		sed -n 's/^GitVersion:[[:space:]][[:space:]]*\([^[:space:]][^[:space:]]*\)[[:space:]]*$/\1/p' |
		head -1)"
	;;
*)
	echo "FAIL: no documented version format is known for '${bin}'." >&2
	echo "Refusing to verify it by guessing at its output. Add its format to" >&2
	echo "the case statement in scripts/require-tool.sh, having read what the" >&2
	echo "tool actually prints." >&2
	exit 1
	;;
esac

if [ -z "$got" ]; then
	echo "FAIL: could not extract a version from ${bin}'s output." >&2
	echo "It said:" >&2
	printf '%s\n' "$report" | sed 's/^/  /' >&2
	echo "The expected format is the one documented in this script. A version" >&2
	echo "that could not be parsed is not a matching version — this fails" >&2
	echo "rather than falling back to a looser comparison." >&2
	exit 1
fi

# Compare exactly, with the `v` prefix optional on EITHER side: golangci-lint
# reports bare (2.14.0) while gosec and govulncheck report prefixed (v2.29.0),
# and the pins are written prefixed. Nothing else is normalised away.
if [ "${got#v}" != "${pin#v}" ]; then
	echo "FAIL: ${bin} is version ${got}, not the pinned ${pin}." >&2
	echo "It said:" >&2
	printf '%s\n' "$report" | sed 's/^/  /' >&2
	echo "Scan and lint results that cannot be attributed to a known version" >&2
	echo "are not reproducible, which is the defect this check exists for" >&2
	echo "(#195). Bump the pin in .github/workflows/ci.yml deliberately," >&2
	echo "together with the runner image, or restore the image." >&2
	exit 1
fi

echo "ok  ${bin} ${pin}  ($(command -v "$bin"))"
