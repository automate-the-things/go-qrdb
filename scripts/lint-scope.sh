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
# lint-scope.sh: the packages a lint or vet of a lane's change covers (#2540).
#
#   lint-scope.sh <base> <tip>          print the scope of base..tip
#   lint-scope.sh --files               print the scope of the paths on stdin
#   lint-scope.sh --lint <base> <tip>   golangci-lint the scope (make lint LINT_BASE=)
#   lint-scope.sh --vet <base> <tip>    vet the scope under every declared tag
#                                       set (make vet-tags VET_BASE=)
#
# The scope is one of:
#
#   nothing   no Go package changed (a docs-only change): nothing is linted or vetted.
#   ALL       go.mod, go.sum, go.work, a .golangci config, the Makefile or one
#             of the scoping scripts changed, a whole package was deleted, or
#             the package list could not be computed: the full gate runs,
#             exactly as without a base. --lint then lints sdk/go whole too.
#   lines     ./<dir> for each root-module package scripts/touched-packages.sh
#             selects (the changed packages plus their direct importers, under
#             the default tags and each optional test tag), plus the root
#             packages that import a changed package of a nested module, plus
#             ./<module>/... for each nested module that changed or whose
#             packages import a selected package. A nested module is linted or
#             vetted whole.
#
# The tip is used as given: touched-packages.sh refuses a tip that is not
# HEAD, and that refusal is a failed package list, so the scope is ALL.
#
# Environment:
#   GO              the go command (default go)
#   SCOPE_TAG_SETS  space-separated tag sets the importer graph of the root
#                   module and sdk/go is read under (default: print-build-tags)
#   GORM_TAGS       the tag set of sdk/go/gorm/conformance
#   SCOPE_NESTED    space-separated nested module directories considered
#                   (default: every nested module)
#   --lint: GOLINT, LINT_TAGS, LINT_FLAGS
#   --vet:  GOVET, GOLIST, TAG_SETS (SUPPORTED_TAG_SETS), GORM_TAGS

set -euo pipefail

GO=${GO:-go}
here=$(cd "$(dirname "$0")" && pwd)

usage() {
	echo "usage: lint-scope.sh [--lint | --vet] <base> <tip> | lint-scope.sh --files (paths on stdin)" >&2
	exit 2
}

root=$(git rev-parse --show-toplevel)
cd "$root"

# nested_modules prints each nested module directory (testdata fixtures are
# not modules of this repository).
nested_modules() {
	git ls-files -- '*/go.mod' ':(exclude,glob)testdata/**' ':(exclude,glob)**/testdata/**' |
		while IFS= read -r m; do dirname "$m"; done
}

# owner <path>: the deepest nested module holding <path>, or nothing for the root.
owner() {
	local best="" n
	for n in "${nested[@]}"; do
		case "$1" in
		"$n"/*) [ "${#n}" -le "${#best}" ] || best=$n ;;
		esac
	done
	printf '%s' "$best"
}

# needs_all <path>: true when a change to <path> reaches every package.
needs_all() {
	case "$1" in
	go.mod | go.sum | go.work | go.work.sum | Makefile | .golangci* | */.golangci*) return 0 ;;
	scripts/lint-scope.sh | scripts/touched-packages.sh | scripts/vet-modules.sh) return 0 ;;
	esac
	return 1
}

# local_replace <module-dir>: true when the module resolves a module of this
# repository from the tree (a local-path replace). A module pinning released
# versions does not see this checkout, so its imports are not importers.
local_replace() {
	(cd "$1" && "$GO" mod edit -json) | grep -qE '"Path": "\.\.?/'
}

# list <dir> <tags>: one line per package of the module at <dir>: import path,
# then its Imports/TestImports/XTestImports. Tags "-" means no -tags flag.
fmt='{{.ImportPath}}{{"\t"}}{{join .Imports " "}} {{join .TestImports " "}} {{join .XTestImports " "}}'
list() {
	if [ "$2" = "-" ]; then
		(cd "$1" && "$GO" list -e -mod=readonly -f "$fmt" ./...)
	else
		(cd "$1" && "$GO" list -e -mod=readonly -tags "$2" -f "$fmt" ./...)
	fi
}

# scope <paths>: print the scope of the changed paths (see the header).
# Every failure prints ALL: a scope that cannot be computed runs the full gate.
scope() {
	local paths=$1 p n d tp line mod set sets ip imports i
	local docs
	docs=$(grep -E "^ *DOCS_ONLY_PATTERN: '.*' *$" .github/workflows/ci.yml | head -n 1 |
		cut -d"'" -f2) || true
	if [ -z "$docs" ]; then
		echo "lint-scope.sh: DOCS_ONLY_PATTERN not found in .github/workflows/ci.yml; scope is ALL" >&2
		echo ALL
		return 0
	fi
	mapfile -t nested < <(nested_modules)

	declare -A out=() whole=() want=()
	local nested_changed=0
	while IFS= read -r p; do
		[ -n "$p" ] || continue
		if needs_all "$p"; then
			echo ALL
			return 0
		fi
		printf '%s\n' "$p" | grep -qE "$docs" && continue
		n=$(owner "$p")
		[ -n "$n" ] || continue
		# A change inside a nested module: that module whole, and each of its
		# changed packages is looked up among the root's imports below.
		whole["$n"]=1
		case "$p" in
		*/testdata/*) d=${p%%/testdata/*} ;;
		*) d=${p%/*} ;;
		esac
		if ! compgen -G "$d/*.go" >/dev/null; then
			# A .go file whose directory holds no .go file now: the
			# package was deleted, and which root packages imported it is
			# not looked up (touched-packages.sh does the same for the root).
			if [ "$d" = "${p%/*}" ] && [ "${p%.go}" != "$p" ]; then
				echo ALL
				return 0
			fi
			continue
		fi
		if ! mod=$(cd "$n" && "$GO" list -m); then
			echo "lint-scope.sh: go list -m in $n failed; scope is ALL" >&2
			echo ALL
			return 0
		fi
		if [ "$d" = "$n" ]; then want["$mod"]=1; else want["$mod/${d#"$n"/}"]=1; fi
		nested_changed=1
	done <<<"$paths"

	if ! tp=$(printf '%s\n' "$paths" | GO="$GO" "$here/touched-packages.sh" --files); then
		echo "lint-scope.sh: touched-packages.sh failed; scope is ALL" >&2
		echo ALL
		return 0
	fi
	if [ "$tp" = ALL ]; then
		echo ALL
		return 0
	fi
	if ! mod=$("$GO" list -m); then
		echo "lint-scope.sh: go list -m failed; scope is ALL" >&2
		echo ALL
		return 0
	fi
	while IFS= read -r line; do
		[ -n "$line" ] || continue
		d=${line%% *}
		out["$d"]=1
		if [ "$d" = . ]; then want["$mod"]=1; else want["$mod/${d#./}"]=1; fi
	done <<<"$tp"

	sets=${SCOPE_TAG_SETS:-$(make -s --no-print-directory print-build-tags | tr ' ' ',')}

	# hit <imports>: true when one of <imports> is a selected package.
	hit() {
		for i in $1; do
			[ -z "${want[$i]:-}" ] || return 0
		done
		return 1
	}

	# Root packages importing a changed package of a nested module (sdk/go is
	# required with a replace, so its change reaches them).
	if [ "$nested_changed" -eq 1 ]; then
		for set in $sets; do
			if ! listing=$(list . "$set"); then
				echo "lint-scope.sh: go list under [$set] failed; scope is ALL" >&2
				echo ALL
				return 0
			fi
			while IFS=$'\t' read -r ip imports; do
				[ -n "$ip" ] || continue
				hit "$imports" || continue
				if [ "$ip" = "$mod" ]; then out["."]=1; else out["./${ip#"$mod"/}"]=1; fi
			done <<<"$listing"
		done
	fi
	# Root packages added above join the selection a nested module is checked against.
	for d in "${!out[@]}"; do
		if [ "$d" = . ]; then want["$mod"]=1; else want["$mod/${d#./}"]=1; fi
	done

	local considered
	considered=${SCOPE_NESTED-${nested[*]}}
	if [ "${#want[@]}" -gt 0 ]; then
		for n in $considered; do
			[ -z "${whole[$n]:-}" ] || continue
			[ -f "$n/go.mod" ] || continue
			local_replace "$n" || continue
			if ! sets_n=$(TAG_SETS="$sets" GORM_TAGS="${GORM_TAGS:-}" "$here/vet-modules.sh" --tags-for "./$n"); then
				echo "lint-scope.sh: no tag sets for $n; scope is ALL" >&2
				echo ALL
				return 0
			fi
			for set in $sets_n; do
				if ! listing=$(list "$n" "$set"); then
					echo "lint-scope.sh: go list in $n under [$set] failed; scope is ALL" >&2
					echo ALL
					return 0
				fi
				while IFS=$'\t' read -r ip imports; do
					[ -n "$ip" ] || continue
					if hit "$imports"; then
						whole["$n"]=1
						break
					fi
				done <<<"$listing"
				[ -z "${whole[$n]:-}" ] || break
			done
		done
	fi

	{
		for d in "${!out[@]}"; do echo "$d"; done
		for n in "${!whole[@]}"; do
			case " $considered " in *" $n "*) echo "./$n/..." ;; esac
		done
	} | sort -u
}

# diff_paths <base> <tip>: the paths base..tip changed; a rename counts both ends.
diff_paths() {
	git rev-parse --verify "$1^{commit}" >/dev/null || return 1
	git rev-parse --verify "$2^{commit}" >/dev/null || return 1
	git diff --name-only --no-renames "$1" "$2"
}

# scope_of <base> <tip>
scope_of() {
	local paths head tip
	head=$(git rev-parse HEAD)
	if ! tip=$(git rev-parse --verify "$2^{commit}" 2>/dev/null) || [ "$tip" != "$head" ]; then
		echo "lint-scope.sh: the tip $2 is not HEAD; packages are read from the work tree, so the scope is ALL" >&2
		echo ALL
		return 0
	fi
	if ! paths=$(diff_paths "$1" "$2"); then
		echo "lint-scope.sh: cannot diff $1..$2; scope is ALL" >&2
		echo ALL
		return 0
	fi
	scope "$paths"
}

# split <scope>: sets root (./dirs of the root module) and nested (./mod/... lines).
split() {
	root_dirs=() nested_dirs=()
	local l
	while IFS= read -r l; do
		[ -n "$l" ] || continue
		case "$l" in
		*/...) nested_dirs+=("$l") ;;
		*) root_dirs+=("$l") ;;
		esac
	done <<<"$1"
}

# building <tags> <dirs...>: the dirs with Go files under <tags>.
building() {
	local tags=$1
	shift
	"$GO" list -e -mod=readonly -tags "$tags" -f '{{.Dir}}{{"\t"}}{{if .Error}}{{.Error.Err}}{{end}}' "$@" |
		while IFS=$'\t' read -r dir err; do
			[ -n "$dir" ] || continue
			case "$err" in
			*"build constraints exclude all Go files"*) ;;
			*) if [ "$dir" = "$root" ]; then echo .; else echo "./${dir#"$root"/}"; fi ;;
			esac
		done
}

# lint_sdk lints the nested module sdk/go whole.
lint_sdk() {
	(cd sdk/go && "${GOLINT:-golangci-lint}" run --config "$root/.golangci.yml" --build-tags "$LINT_TAGS" ./...)
}

lint() {
	: "${LINT_TAGS:?lint-scope.sh: LINT_TAGS is empty; make must pass it}"
	local golint=${GOLINT:-golangci-lint} s dirs
	# shellcheck disable=SC2206
	local flags=(${LINT_FLAGS:-})
	s=$(SCOPE_TAG_SETS="$LINT_TAGS" SCOPE_NESTED=sdk/go scope_of "$1" "$2")
	if [ "$s" = ALL ]; then
		# ./... does not cross a module boundary, so sdk/go is linted on its own.
		echo "lint: scope $1..$2 is ALL: the full lint of the root and of sdk/go"
		"$golint" run "${flags[@]}" --build-tags "$LINT_TAGS" ./...
		lint_sdk
		return
	fi
	if [ -z "$s" ]; then
		echo "lint: $1..$2 changed no Go package; nothing to lint"
		return 0
	fi
	split "$s"
	if [ "${#root_dirs[@]}" -gt 0 ]; then
		if ! dirs=$(building "$LINT_TAGS" "${root_dirs[@]}"); then
			echo "lint: go list of the scoped packages failed" >&2
			return 1
		fi
		if [ -n "$dirs" ]; then
			# shellcheck disable=SC2086
			"$golint" run "${flags[@]}" --build-tags "$LINT_TAGS" $dirs
		else
			echo "lint: no scoped root package builds under [$LINT_TAGS]"
		fi
	fi
	if [ "${#nested_dirs[@]}" -gt 0 ]; then
		echo "lint: sdk/go is in scope: linting it whole"
		lint_sdk
	fi
}

vet() {
	: "${TAG_SETS:?lint-scope.sh: TAG_SETS is empty; make must pass it}"
	: "${GORM_TAGS:?lint-scope.sh: GORM_TAGS is empty; make must pass it}"
	local s
	s=$(SCOPE_TAG_SETS="$TAG_SETS" scope_of "$1" "$2")
	if [ "$s" = ALL ]; then
		echo "vet-tags: scope $1..$2 is ALL: the full sweep"
		"$here/vet-modules.sh" --vet "$TAG_SETS" "$GORM_TAGS"
		return
	fi
	if [ -z "$s" ]; then
		echo "vet-tags: $1..$2 changed no Go package; nothing to vet"
		return 0
	fi
	VET_MODULES_ROOT=. "$here/vet-modules.sh" --vet "$TAG_SETS" "$GORM_TAGS" "$(printf '%s\n' "$s" | tr '\n' ' ')"
}

case "${1:-}" in
--files)
	[ $# -eq 1 ] || usage
	scope "$(cat)"
	;;
--lint | --vet)
	[ $# -eq 3 ] && [ -n "$2" ] && [ -n "$3" ] || usage
	if [ "$1" = --lint ]; then lint "$2" "$3"; else vet "$2" "$3"; fi
	;;
*)
	[ $# -eq 2 ] && [ -n "$1" ] && [ -n "$2" ] || usage
	scope_of "$1" "$2"
	;;
esac
