#!/usr/bin/env bash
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
# check-mod-tidy.sh: every tracked module's go.mod and go.sum match its sources (go mod tidy -diff).

set -euo pipefail

GO="${GO:-go}"
# Bounds on what one module may print, so one failure cannot bury the rest.
DIFF_MAX_LINES=200
STDERR_MAX_LINES=40

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT INT TERM

# A go.mod under a testdata/ path segment is a test fixture, often untidy on
# purpose, and the go tool ignores testdata directories; so does this gate.
mapfile -t mods < <(git ls-files -- 'go.mod' '*/go.mod' \
	':(exclude,glob)testdata/**' ':(exclude,glob)**/testdata/**')
case " ${mods[*]} " in
*" go.mod "*) ;;
*)
	echo "ERROR: module discovery did not find the root go.mod (found: ${mods[*]})"
	exit 1
	;;
esac

# print_bounded <file> <max-lines> prints at most max-lines of file, indented,
# and says how many it left out.
print_bounded() {
	local file="$1" max="$2" total
	total=$(wc -l <"$file")
	head -n "$max" "$file" | sed 's/^/    /'
	if [ "$total" -gt "$max" ]; then
		echo "    ... $((total - max)) more lines not shown"
	fi
}

# tidy_diff <dir> runs the check once and prints its verdict: tidy, untidy or
# unknown. stdout and stderr are left in $work/out and $work/err.
tidy_diff() {
	if (cd "$1" && GOWORK=off $GO mod tidy -diff) >"$work/out" 2>"$work/err"; then
		echo tidy
	elif [ -s "$work/out" ]; then
		echo untidy
	else
		echo unknown
	fi
}

untidy=
unknown=
for m in "${mods[@]}"; do
	d=$(dirname "$m")
	verdict=$(tidy_diff "$d")
	if [ "$verdict" = unknown ]; then
		echo "==> $d: go mod tidy -diff could not run; retrying once"
		verdict=$(tidy_diff "$d")
		if [ "$verdict" = tidy ]; then
			echo "==> $d: tidy on the retry"
		fi
	fi
	case "$verdict" in
	untidy)
		echo "==> $d: not tidy; go mod tidy -diff wants:"
		print_bounded "$work/out" "$DIFF_MAX_LINES"
		untidy="$untidy $d"
		;;
	unknown)
		echo "==> $d: go mod tidy -diff could not run, so its tidiness is UNKNOWN:"
		{ grep -v '^go: downloading ' "$work/err" || true; } >"$work/err.filtered"
		print_bounded "$work/err.filtered" "$STDERR_MAX_LINES"
		unknown="$unknown $d"
		;;
	esac
done

if [ -n "$untidy" ]; then
	echo "ERROR: go.mod/go.sum is not tidy in:$untidy. Run 'GOWORK=off go mod tidy' in each and commit the result"
fi
if [ -n "$unknown" ]; then
	echo "ERROR: tidiness is UNKNOWN in:$unknown. 'go mod tidy -diff' could not run there (its error is above); this is not a finding that the module is untidy, so fix the cause and run the gate again"
fi
if [ -n "$untidy$unknown" ]; then
	exit 1
fi
echo "==> every module is tidy: ${mods[*]}"
