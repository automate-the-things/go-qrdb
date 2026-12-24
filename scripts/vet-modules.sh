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
# vet-modules.sh: run go vet over every Go module in the tree with its own tag sets.
set -eu

ROOT="${VET_MODULES_ROOT:-.}"

# The vet command comes from Make, not from PATH. The inline recipe this
# replaced used $(GOVET), so hardcoding `go vet` here would silently ignore a
# toolchain override -- `make GO=go1.27.1 vet-tags`, or a CI wrapper setting
# GOVET -- and vet with a different Go than every other target in the build.
# A sweep that runs the wrong toolchain is a check reporting on something other
# than what ships, which is this script's whole subject.
GOVET="${GOVET:-go vet}"

# The package enumerator, overridable for the same reason GOVET is. It answers
# a question `go vet` cannot: HOW MANY packages a rung actually looked at.
GOLIST="${GOLIST:-go list}"

die() { printf '%s\n' "$@" >&2; exit 1; }

# discover_modules prints one module directory per line.
#
# Each stage's status is checked. A pipeline's exit status is its LAST stage's,
# so `find | sed | sort` reports success when find fails part-way — defect (6).
# vendor/, .git/ and testdata/ are skipped: the go tool ignores testdata, so a
# fixture module there is not a module of this repository.
discover_modules() {
	_raw=$(find "$ROOT" -name go.mod -not -path '*/vendor/*' -not -path '*/.git/*' -not -path '*/testdata/*' -print) || \
		die "vet-modules: module discovery FAILED while traversing the tree." \
		    "  Refusing to vet a partial list: a subset swept silently is the" \
		    "  failure this script exists to prevent."
	printf '%s\n' "$_raw" | sed 's#/go\.mod$##' | sort
}

# packages_under prints how many packages a module matches under a tag set, or
# "?" when the enumeration itself failed.
#
# WHY A COUNT IS PART OF THE RESULT. `go vet` exits 0 having looked at NOTHING
# just as readily as it exits 0 having looked at everything: a tag set that
# matches no packages prints "matched no packages" and is indistinguishable
# from clean. That hazard is named at the top of this file for MODULES, and it
# applies identically to a declared RUNG -- a rung that checks nothing is the
# failure that looks most like success, and it is exactly what the #263
# declaration would decay into if a tag were renamed underneath it.
#
# "?" and 0 are deliberately different answers. A `go list` that could not run
# -- an untidy go.mod, an unreachable module proxy -- is an ABSENCE OF
# MEASUREMENT, not a measurement of zero, and reporting it as zero would fail
# the sweep for a reason that has nothing to do with the tags.
packages_under() {
	if [ "$2" = "-" ]; then
		_out=$(cd "$1" && $GOLIST ./... 2>/dev/null) || { printf '?\n'; return 0; }
	else
		_out=$(cd "$1" && $GOLIST -tags "$2" ./... 2>/dev/null) || { printf '?\n'; return 0; }
	fi
	printf '%s\n' "$_out" | grep -c . || true
}

# tags_for prints the tag sets for a module, one per line. A lone "-" means
# "no -tags flag". An unmapped module is a hard failure.
tags_for() {
	case "$1" in
	"$ROOT"|"$ROOT"/sdk/go)
		# The two tagged modules carry the repository's own code, so they get
		# the FULL declared set — every combination in SUPPORTED_TAG_SETS,
		# verbatim and in order. This is the only place the declaration is
		# consumed for them; it is not filtered or deduplicated here.
		printf '%s\n' $TAG_SETS ;;
	"$ROOT"/sdk/go/gorm/conformance)
		printf '%s\n' "$GORM_TAGS" ;;
	"$ROOT"/test/performance/qrdb|"$ROOT"/test/performance/etcd-benchmark|"$ROOT"/test/performance/tikv)
		# These pin RELEASED go-qrdb/sdk versions with no `replace`, so vetting
		# them typechecks the benchmark code against those releases, NOT against
		# this checkout. Deliberate: they exist to benchmark released code, and
		# a replace would change what they measure. The honest reading of a
		# green run is "each module typechecks against its own declared
		# dependencies", not "the repository is consistent with itself".
		printf 'benchmark\n' ;;
	"$ROOT"/test/performance/cmd/kvcompare|"$ROOT"/test/vanguardprobe)
		# The vanguard blocker probe (#1151) carries no build tag: it is a
		# module of its own, which is what keeps it out of every qrdb build.
		printf -- '-\n' ;;
	"$ROOT"/test/clusterproof)
		# The cluster proof harness (#669) is a module of its own so that its
		# test-only linearizability checker never enters the database's module
		# graph. Every file in it is behind the clusterproof tag, so it is
		# vetted under each DECLARED rung naming that tag, verbatim and in
		# order, and under no other: the rest match no packages. A declaration
		# with no such rung is refused rather than swept as zero rungs, which
		# would report clean having vetted nothing.
		_cp=
		for _s in $TAG_SETS; do
			case ",$_s," in *,clusterproof,*) _cp="$_cp $_s" ;; esac
		done
		[ -n "$_cp" ] || die "vet-modules: no declared tag set names clusterproof" \
		    "  $1 compiles only under that tag; SUPPORTED_TAG_SETS must declare a rung for it."
		printf '%s\n' $_cp ;;
	"$ROOT"/test/etcdconformance|"$ROOT"/test/etcdconformance/storage)
		# The etcd conformance harness (#2209) follows the cluster proof
		# module's rule: every file is behind the etcdconformance tag, so each
		# declared rung naming that tag vets it, and no other does. Its
		# storage module is swept as its go.mod, the newest Kubernetes minor.
		_ec=
		for _s in $TAG_SETS; do
			case ",$_s," in *,etcdconformance,*) _ec="$_ec $_s" ;; esac
		done
		[ -n "$_ec" ] || die "vet-modules: no declared tag set names etcdconformance" \
		    "  $1 compiles only under that tag; SUPPORTED_TAG_SETS must declare a rung for it."
		printf '%s\n' $_ec ;;
	*)
		die "vet-modules: UNMAPPED MODULE $1" \
		    "  A Go module was added and nothing says which build tags vet it." \
		    "  Add it to tags_for() in scripts/vet-modules.sh. Refusing to guess:" \
		    "  the wrong tag set reports 'matched no packages' and looks clean." ;;
	esac
}

# owner_of <path> <modules>: the deepest module holding <path> (a module
# directory or a package path under one), or nothing when no module holds it.
owner_of() {
	_best=
	for _m in $2; do
		case "$1" in
		"$_m"|"$_m"/*) [ ${#_m} -le ${#_best} ] || _best=$_m ;;
		esac
	done
	printf '%s' "$_best"
}

# module_pkgs <module> <modules> <pkgs>: the packages of <pkgs> whose deepest
# module is <module>, rewritten relative to it.
module_pkgs() {
	for _p in $3; do
		[ "$(owner_of "$_p" "$2")" = "$1" ] || continue
		if [ "$_p" = "$1" ]; then printf '.\n'; else printf './%s\n' "${_p#"$1"/}"; fi
	done
}

# scoped_under <module> <tags> <pkgs>: the packages of <pkgs> that build under
# <tags>, one import path per line. A package whose files the tags exclude is
# dropped (that set does not build it); any other load error keeps the package,
# so vet reports it. Exits non-zero when the listing itself fails.
scoped_under() {
	_fmt='{{.ImportPath}}{{"\t"}}{{if .Error}}{{.Error.Err}}{{end}}'
	if [ "$2" = "-" ]; then
		_out=$(cd "$1" && $GOLIST -e -f "$_fmt" $3) || return 1
	else
		_out=$(cd "$1" && $GOLIST -e -tags "$2" -f "$_fmt" $3) || return 1
	fi
	_tab=$(printf '\t')
	printf '%s\n' "$_out" | while IFS=$_tab read -r _ip _err; do
		[ -n "$_ip" ] || continue
		case "$_err" in
		*"build constraints exclude all Go files"*) ;;
		*) printf '%s\n' "$_ip" ;;
		esac
	done
}

assert_usable() {
	[ -n "$1" ] || die "vet-modules: discovery returned NOTHING — refusing to report success." \
	                   "  This repository always has at least the root module, so an empty" \
	                   "  list means the discovery failed, not that there is nothing to vet."
	for _m in $1; do [ "$_m" = "$ROOT" ] && return 0; done
	die "vet-modules: discovery returned no ROOT module — refusing to report success." \
	    "  Discovered: [$1]" \
	    "  A list without the root means the discovery malformed its output."
}

case "${1:---vet}" in
--list)
	mods=$(discover_modules); assert_usable "$mods"; printf '%s\n' "$mods" ;;
--tags-for)
	[ $# -ge 2 ] || die "vet-modules: --tags-for needs a module"
	TAG_SETS="${TAG_SETS:-}"; GORM_TAGS="${GORM_TAGS:-}"; tags_for "$2" ;;
--vet)
	TAG_SETS="${2:-${TAG_SETS:-}}"; GORM_TAGS="${3:-${GORM_TAGS:-}}"
	[ -n "$TAG_SETS" ] || die "vet-modules: TAG_SETS is empty; make must pass it"
	[ -n "$GORM_TAGS" ] || die "vet-modules: GORM_TAGS is empty; make must pass it"
	mods=$(discover_modules); assert_usable "$mods"
	# Echo the declared set BEFORE sweeping. A green run means "these
	# combinations typecheck" and nothing wider, so a log that does not say
	# which combinations were asked about records a verdict without its
	# question (#263).
	echo "vet-modules: declared combinations for the tagged modules:"
	printf '  %s\n' $TAG_SETS
	# A 4th argument scopes the sweep (make vet-tags VET_BASE=, #2540): the
	# packages to vet, paths under VET_MODULES_ROOT ("<module>/..." for a whole
	# module). A module holding none of them is skipped; each declared set vets
	# the scoped packages it builds. Without it, every module is swept whole.
	scoped=0
	if [ $# -ge 4 ]; then
		scoped=1; SCOPE=$4
		[ -n "$(printf '%s' "$SCOPE" | tr -d ' \n\t')" ] || die "vet-modules: the package list is empty; refusing a sweep that vets nothing"
		for p in $SCOPE; do
			[ -n "$(owner_of "$p" "$mods")" ] || die "vet-modules: $p is in no module under $ROOT"
		done
		echo "vet-modules: scoped to: $SCOPE"
	fi
	rc=0; n=0
	for m in $mods; do
		sets=$(tags_for "$m")   # `set -e` aborts the sweep if this is unmapped
		if [ $scoped -eq 1 ]; then
			mp=$(module_pkgs "$m" "$mods" "$SCOPE")
			if [ -z "$mp" ]; then
				echo "==> ($m) not in scope: skipped"
				continue
			fi
			for t in $sets; do
				n=$((n + 1))
				if ! sp=$(scoped_under "$m" "$t" "$mp"); then
					rc=1; echo "==> ($m) listing the scoped packages under [$t] FAILED"
					continue
				fi
				if [ -z "$sp" ]; then
					echo "==> ($m) no scoped package builds under [$t]: skipped"
					continue
				fi
				_n=$(printf '%s\n' "$sp" | grep -c .)
				if [ "$t" = "-" ]; then
					echo "==> ($m) [$_n scoped packages] $GOVET" $sp
					(cd "$m" && $GOVET $sp) || { rc=1; echo "    FAILED in $m"; }
				else
					echo "==> ($m) [$_n scoped packages] $GOVET -tags \"$t\"" $sp
					(cd "$m" && $GOVET -tags "$t" $sp) || { rc=1; echo "    FAILED in $m under [$t]"; }
				fi
			done
			continue
		fi
		for t in $sets; do
			n=$((n + 1))
			pkgs=$(packages_under "$m" "$t")
			if [ "$t" = "-" ]; then
				echo "==> ($m) [$pkgs packages] $GOVET ./..."
				(cd "$m" && $GOVET ./...) || { rc=1; echo "    FAILED in $m"; }
			else
				echo "==> ($m) [$pkgs packages] $GOVET -tags \"$t\" ./..."
				(cd "$m" && $GOVET -tags "$t" ./...) || { rc=1; echo "    FAILED in $m under [$t]"; }
			fi
			if [ "$pkgs" = 0 ]; then
				rc=1
				echo "    MATCHED NO PACKAGES in $m under [$t] -- vet exited having looked at nothing"
			fi
		done
	done
	[ $rc -eq 0 ] || die "vet-modules: at least one module/tag combination does not typecheck, or matched no packages (#178, #221, #263)"
	echo "vet-modules: clean — $n sweeps across $(printf '%s\n' "$mods" | wc -l | tr -d ' ') modules, under the DECLARED combinations only" ;;
*)
	die "usage: vet-modules.sh [--list | --tags-for <module> | --vet <TAG_SETS> <GORM_TAGS> [<packages>]]" ;;
esac
