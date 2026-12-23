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
# release-assets.sh: the files a GitHub release of go-qrdb carries
# (handbook gui-projects.md §4, release-versioning.md §5). release.yml runs
# it through the Makefile's release-* targets; qrdb-console's
# scripts/core-pins.sh reads the server asset names it writes.
#
#   names <version> <goos/goarch>...
#       Print every asset name of a release, sorted, one per line:
#       qrdbd and qrdb, plain and -fips, per platform, each with a .sha256;
#       SHA256SUMS; go-qrdb-server-<version>-<goos>-<goarch>.tar.gz and its
#       .sha256 per platform; go-qrdb-sdk-<version>.tgz and its .sha256.
#   prerelease <tag>
#       Print true for a v<X.Y.Z>-alpha, -beta or -rc.N tag, false for
#       v<X.Y.Z>; refuse anything else.
#   server <dir> <version> <epoch> <goos/goarch>...
#       Pack <dir>/qrdbd-<version>-<goos>-<goarch> and the CLI beside it,
#       with the standalone memory configuration, LICENSE,
#       LICENSE-COMMERCIAL.md and NOTICE, into
#       <dir>/go-qrdb-server-<version>-<goos>-<goarch>.tar.gz: one top
#       directory, sorted entries, owner 0 and mtime <epoch>.
#   sums <dir> <version> <goos/goarch>...
#       Write a sha256sum-format .sha256 beside every binary, server
#       tarball and SDK tarball of the release.
#   sdk <dir> <version> <sdk directory>
#       npm ci and npm pack the TypeScript SDK (its prepack builds dist/)
#       with version <version> and the three licence files, into
#       <dir>/go-qrdb-sdk-<version>.tgz. The SDK directory is restored
#       afterwards: no version bump is committed.
#   integrity <file>
#       Print the file's npm integrity value, sha512-<base64>.
#   check <dir> <version> <goos/goarch>...
#       The files in <dir> are exactly `names`, every .sha256 verifies, and
#       each server tarball holds qrdbd and the three licence files under
#       its one top directory.
#
# Regression test: test/buildgates/release_assets_test.go.

set -eu

me=release-assets
prefix=go-qrdb
binaries="qrdbd qrdb"
licences="LICENSE LICENSE-COMMERCIAL.md NOTICE"

die() {
	echo "$me: $*" >&2
	exit 1
}

# platform_parts <goos/goarch> sets goos and goarch, or dies.
platform_parts() {
	goos=${1%%/*}
	goarch=${1#*/}
	if [ "$goos/$goarch" != "$1" ] || [ -z "$goos" ] || [ -z "$goarch" ]; then
		die "platform '$1' is not <goos>/<goarch>"
	fi
}

check_version() {
	printf '%s' "$1" | grep -Eq '^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-alpha|-beta|-rc\.[1-9][0-9]*)?$' ||
		die "'$1' is not a release version X.Y.Z[-alpha|-beta|-rc.N] (no leading v)"
}

names() {
	ver=$1
	shift
	[ "$#" -gt 0 ] || die "names: no platform given"
	{
		for p in "$@"; do
			platform_parts "$p"
			for b in $binaries; do
				for v in '' -fips; do
					echo "$b-$ver-$goos-$goarch$v"
					echo "$b-$ver-$goos-$goarch$v.sha256"
				done
			done
			echo "$prefix-server-$ver-$goos-$goarch.tar.gz"
			echo "$prefix-server-$ver-$goos-$goarch.tar.gz.sha256"
		done
		echo SHA256SUMS
		echo "$prefix-sdk-$ver.tgz"
		echo "$prefix-sdk-$ver.tgz.sha256"
	} | LC_ALL=C sort
}

prerelease() {
	tag=$1
	case "$tag" in v*) ;; *) die "tag '$tag' does not start with v" ;; esac
	check_version "${tag#v}"
	case "$tag" in
	*-alpha | *-beta | *-rc.*) echo true ;;
	*) echo false ;;
	esac
}

server() {
	dir=$1 ver=$2 epoch=$3
	shift 3
	printf '%s' "$epoch" | grep -Eq '^[0-9]+$' || die "server: epoch '$epoch' is not a Unix time"
	for p in "$@"; do
		platform_parts "$p"
		top="$prefix-server-$ver-$goos-$goarch"
		stage=$(mktemp -d)
		mkdir "$stage/$top"
		for b in $binaries; do
			src="$dir/$b-$ver-$goos-$goarch"
			[ -f "$src" ] || {
				rm -rf "$stage"
				die "server: $src is missing; run make release-artifacts first"
			}
			cp "$src" "$stage/$top/$b"
			chmod 0755 "$stage/$top/$b"
		done
		# The standalone daemon over the memory backend: no external
		# service, nothing kept between runs, which is what a GUI's e2e
		# tests start.
		cp configs/qrdb-standalone-memory.yaml "$stage/$top/qrdb.yaml"
		for l in $licences; do
			cp "$l" "$stage/$top/$l"
			chmod 0644 "$stage/$top/$l"
		done
		printf '%s\n' \
			"go-qrdb server $ver for $goos/$goarch." \
			"" \
			"Start a standalone node over the memory backend, which needs no" \
			"external service (qrdbd keeps keys in mlock'd pages; raise the" \
			"memlock limit if it refuses to start):" \
			"" \
			"  ./qrdbd start --config qrdb.yaml" \
			"" \
			"qrdb is the command-line client." >"$stage/$top/README"
		chmod 0644 "$stage/$top/qrdb.yaml" "$stage/$top/README"
		chmod 0755 "$stage/$top"
		out="$dir/$top.tar.gz"
		LC_ALL=C tar --sort=name --owner=0 --group=0 --numeric-owner \
			--mtime="@$epoch" --format=gnu -C "$stage" -cf - "$top" | gzip -n -9 >"$out"
		rm -rf "$stage"
		echo "$me: wrote $out"
	done
}

sums() {
	dir=$1 ver=$2
	shift 2
	files="$prefix-sdk-$ver.tgz"
	for p in "$@"; do
		platform_parts "$p"
		for b in $binaries; do
			files="$files $b-$ver-$goos-$goarch $b-$ver-$goos-$goarch-fips"
		done
		files="$files $prefix-server-$ver-$goos-$goarch.tar.gz"
	done
	for f in $files; do
		[ -f "$dir/$f" ] || die "sums: $dir/$f is missing"
		(cd "$dir" && sha256sum "$f" >"$f.sha256")
	done
	echo "$me: wrote a .sha256 beside each of $(echo "$files" | wc -w) assets in $dir"
}

sdk() {
	dir=$1 ver=$2 sdkdir=$3
	[ -f "$sdkdir/package.json" ] || die "sdk: $sdkdir has no package.json"
	mkdir -p "$dir"
	absdir=$(cd "$dir" && pwd)
	saved=$(mktemp)
	cp "$sdkdir/package.json" "$saved"
	# Put package.json back however this ends: the version is set for the
	# pack alone and never committed, and so are the licence files.
	trap 'cp "$saved" "$sdkdir/package.json"; rm -f "$saved"; for l in $licences; do rm -f "$sdkdir/$l"; done' EXIT
	for l in $licences; do cp "$l" "$sdkdir/$l"; done
	(
		cd "$sdkdir"
		npm ci --no-audit --no-fund
		npm pkg set version="$ver"
		npm pack --pack-destination "$absdir" >"$absdir/.npm-pack.out"
	)
	packed=$(tail -n 1 "$absdir/.npm-pack.out")
	rm -f "$absdir/.npm-pack.out"
	[ -f "$absdir/$packed" ] || die "sdk: npm pack wrote no $packed"
	mv "$absdir/$packed" "$absdir/$prefix-sdk-$ver.tgz"
	tar -tzf "$absdir/$prefix-sdk-$ver.tgz" | grep -qx 'package/dist/index.js' ||
		die "sdk: $prefix-sdk-$ver.tgz holds no package/dist/index.js; the SDK was packed unbuilt"
	for l in $licences; do
		tar -tzf "$absdir/$prefix-sdk-$ver.tgz" | grep -qxF "package/$l" ||
			die "sdk: $prefix-sdk-$ver.tgz holds no package/$l"
	done
	echo "$me: wrote $absdir/$prefix-sdk-$ver.tgz"
}

integrity() {
	[ -f "$1" ] || die "integrity: $1 is missing"
	printf 'sha512-%s\n' "$(openssl dgst -sha512 -binary "$1" | base64 | tr -d '\n')"
}

check() {
	dir=$1 ver=$2
	shift 2
	[ -d "$dir" ] || die "check: $dir is not a directory"
	findings=0
	want=$(names "$ver" "$@")
	got=$(cd "$dir" && find . -mindepth 1 -maxdepth 1 | sed 's|^\./||' | LC_ALL=C sort)
	for n in $want; do
		printf '%s\n' "$got" | grep -qxF "$n" || {
			echo "$me: $n: missing" >&2
			findings=$((findings + 1))
		}
	done
	for n in $got; do
		printf '%s\n' "$want" | grep -qxF "$n" || {
			echo "$me: $n: not a release asset" >&2
			findings=$((findings + 1))
		}
	done
	for n in $want; do
		case "$n" in *.sha256) ;; *) continue ;; esac
		[ -f "$dir/$n" ] || continue
		listed=$(sed 's/^[0-9a-f]\{64\}  //' "$dir/$n")
		[ "$listed" = "${n%.sha256}" ] || {
			echo "$me: $n names '$listed', want ${n%.sha256}" >&2
			findings=$((findings + 1))
			continue
		}
		(cd "$dir" && sha256sum -c --status "$n") || {
			echo "$me: $n: checksum does not match" >&2
			findings=$((findings + 1))
		}
	done
	for p in "$@"; do
		platform_parts "$p"
		top="$prefix-server-$ver-$goos-$goarch"
		[ -f "$dir/$top.tar.gz" ] || continue
		entries=$(tar -tzf "$dir/$top.tar.gz")
		for e in $entries; do
			case "$e" in
			"$top"/*) ;;
			*)
				echo "$me: $top.tar.gz: $e is outside the top directory $top/" >&2
				findings=$((findings + 1))
				;;
			esac
		done
		for e in qrdbd $licences; do
			printf '%s\n' "$entries" | grep -qxF "$top/$e" || {
				echo "$me: $top.tar.gz: no $top/$e" >&2
				findings=$((findings + 1))
			}
		done
	done
	if [ "$findings" -ne 0 ]; then
		die "FAILED: $findings findings in $dir"
	fi
	echo "$me: OK: $dir holds exactly the $(printf '%s\n' "$want" | wc -l) assets of $ver and every .sha256 verifies"
}

cmd=${1:-}
[ "$#" -gt 0 ] && shift
case "$cmd" in
names)
	[ "$#" -ge 2 ] || die "usage: names <version> <goos/goarch>..."
	check_version "$1"
	names "$@"
	;;
prerelease)
	[ "$#" -eq 1 ] || die "usage: prerelease <tag>"
	prerelease "$1"
	;;
server)
	[ "$#" -ge 4 ] || die "usage: server <dir> <version> <epoch> <goos/goarch>..."
	check_version "$2"
	server "$@"
	;;
sums)
	[ "$#" -ge 3 ] || die "usage: sums <dir> <version> <goos/goarch>..."
	check_version "$2"
	sums "$@"
	;;
sdk)
	[ "$#" -eq 3 ] || die "usage: sdk <dir> <version> <sdk directory>"
	check_version "$2"
	sdk "$@"
	;;
integrity)
	[ "$#" -eq 1 ] || die "usage: integrity <file>"
	integrity "$1"
	;;
check)
	[ "$#" -ge 3 ] || die "usage: check <dir> <version> <goos/goarch>..."
	check_version "$2"
	check "$@"
	;;
*)
	die "usage: release-assets.sh names|prerelease|server|sums|sdk|integrity|check ..."
	;;
esac
