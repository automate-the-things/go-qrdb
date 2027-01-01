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
# release-assets.sh: the files a GitHub release of go-qrdb carries
# (handbook gui-projects.md §4, release-versioning.md §5). release.yml runs
# it through the Makefile's release-* targets; qrdb-console's
# scripts/core-pins.sh reads the server asset names it writes.
#
#   names <version> <goos/goarch>...
#       Print every asset name of a release, sorted, one per line:
#       qrdbd and qrdb, plain and -fips, per platform, each with a .sha256;
#       SHA256SUMS; go-qrdb-server-<version>-<goos>-<goarch>.tar.gz and its
#       .sha256 per platform; go-qrdb-sdk-<version>.tgz and its .sha256; and
#       the SBOMs, each with a .sha256: <file>.cdx.json for each binary and
#       tarball, go-qrdb-module-[<directory>-]<version>.cdx.json for each Go
#       module and go-qrdb-image-<version>.cdx.json for the container image.
#   prerelease <tag>
#       Print true for a v<X.Y.Z>-alpha, -beta or -rc.N tag, false for
#       v<X.Y.Z>; refuse anything else.
#   server <dir> <version> <epoch> <goos/goarch>...
#       Pack <dir>/qrdbd-<version>-<goos>-<goarch> and the CLI beside it,
#       with the standalone memory configuration, LICENSE,
#       LICENSE-COMMERCIAL.md and NOTICE, into
#       <dir>/go-qrdb-server-<version>-<goos>-<goarch>.tar.gz: one top
#       directory, sorted entries, owner 0 and mtime <epoch>.
#   sbom <dir> <version> <epoch> <image SBOM directory> <goos/goarch>...
#       Write the CycloneDX JSON SBOM of every binary, tarball and Go module
#       into <dir>, each read from the built file or the module, and copy the
#       image's there from the directory image-sbom wrote it to.
#   image-sbom <dir> <version> <epoch> <image>
#       Write the SBOM of the built container image <image> into <dir>, read
#       from the image's own file system.
#   image-sbom-standin <dir> <version> <epoch> <assets> <goos/goarch>
#       Write a file of that name from the platform's server tarball in the
#       directory <assets>, where no image is built and nothing is published.
#   sums <dir> <version> <goos/goarch>...
#       Write a sha256sum-format .sha256 beside every binary, server
#       tarball, SDK tarball and SBOM of the release.
#   sdk <dir> <version> <sdk directory>
#       npm ci and npm pack the TypeScript SDK (its prepack builds dist/)
#       with version <version> and the three licence files, into
#       <dir>/go-qrdb-sdk-<version>.tgz. The SDK directory is restored
#       afterwards, a licence file of its own included: no version bump is
#       committed.
#   integrity <file>
#       Print the file's npm integrity value, sha512-<base64>.
#   check <dir> <version> <goos/goarch>...
#       The files in <dir> are exactly `names`, every .sha256 verifies, each
#       server tarball holds qrdbd and the three licence files under its one
#       top directory, the SDK tarball holds the built SDK and the licence
#       files, and each SBOM is a CycloneDX 1.6 document that lists components
#       and describes its own artifact: the name, the version and, for a file,
#       the checksum. Needs jq.
#
# Regression test: test/buildgates/release_assets_test.go.

set -eu

me=release-assets
prefix=go-qrdb
binaries="qrdbd qrdb"
licences="LICENSE LICENSE-COMMERCIAL.md NOTICE"
# Every Go module of the repository, as the Makefile's DEPS_CHECK_MODULES.
modules=". sdk/go sdk/go/gorm/conformance test/clusterproof test/performance/cmd/kvcompare test/performance/etcd-benchmark test/performance/qrdb test/performance/tikv test/vanguardprobe"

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

# shipped <version> <goos/goarch>... prints each binary and tarball.
shipped() {
	ver=$1
	shift
	for p in "$@"; do
		platform_parts "$p"
		for b in $binaries; do
			echo "$b-$ver-$goos-$goarch"
			echo "$b-$ver-$goos-$goarch-fips"
		done
		echo "$prefix-server-$ver-$goos-$goarch.tar.gz"
	done
	echo "$prefix-sdk-$ver.tgz"
}

# module_sbom <version> <module directory> prints the module's SBOM name.
module_sbom() {
	case "$2" in
	.) echo "$prefix-module-$1.cdx.json" ;;
	*) echo "$prefix-module-$(printf '%s' "$2" | tr / -)-$1.cdx.json" ;;
	esac
}

# summed <version> <goos/goarch>... prints each asset with a .sha256.
summed() {
	files=$(shipped "$@")
	for f in $files; do
		echo "$f"
		echo "$f.cdx.json"
	done
	for m in $modules; do
		module_sbom "$1" "$m"
	done
	echo "$prefix-image-$1.cdx.json"
}

names() {
	[ "$#" -gt 1 ] || die "names: no platform given"
	files=$(summed "$@")
	{
		for f in $files; do
			echo "$f"
			echo "$f.sha256"
		done
		echo SHA256SUMS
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

# generate <version> <epoch> <arguments>... runs the SBOM generator.
generate() {
	gver=$1 gepoch=$2
	shift 2
	printf '%s' "$gepoch" | grep -Eq '^[0-9]+$' || die "sbom: epoch '$gepoch' is not a Unix time"
	"${GO:-go}" run ./scripts/sbom generate -version "$gver" -epoch "$gepoch" "$@"
}

sbom() {
	dir=$1 ver=$2 epoch=$3 imagedir=$4
	shift 4
	files=$(shipped "$ver" "$@")
	image="$prefix-image-$ver.cdx.json"
	[ -f "$imagedir/$image" ] || die "sbom: $imagedir/$image is missing; run make sbom-image where the image was built first"
	set --
	for f in $files; do
		[ -f "$dir/$f" ] || die "sbom: $dir/$f is missing"
		case "$f" in
		*.tar.gz) kind=tarball ;;
		*.tgz) kind=npm ;;
		*) kind=binary ;;
		esac
		set -- "$@" "$kind" "$dir/$f" "$dir/$f.cdx.json"
	done
	for m in $modules; do
		set -- "$@" module "$m" "$dir/$(module_sbom "$ver" "$m")"
	done
	generate "$ver" "$epoch" -lock sdk/typescript/package-lock.json "$@"
	cp "$imagedir/$image" "$dir/$image"
}

image_sbom() {
	dir=$1 ver=$2 epoch=$3 image=$4
	mkdir -p "$dir"
	id=$(docker image inspect --format '{{.Id}}' "$image")
	fsys=$(mktemp)
	container=
	trap 'rm -f "$fsys"; [ -z "$container" ] || docker rm -f "$container" >/dev/null' EXIT
	container=$(docker create "$id")
	docker export -o "$fsys" "$container"
	generate "$ver" "$epoch" -image-id "$id" image "$fsys" "$dir/$prefix-image-$ver.cdx.json"
}

image_sbom_standin() {
	dir=$1 ver=$2 epoch=$3 assets=$4
	platform_parts "$5"
	tarball="$assets/$prefix-server-$ver-$goos-$goarch.tar.gz"
	[ -f "$tarball" ] || die "image-sbom-standin: $tarball is missing"
	mkdir -p "$dir"
	fsys=$(mktemp)
	trap 'rm -f "$fsys"' EXIT
	gzip -dc "$tarball" >"$fsys"
	generate "$ver" "$epoch" image "$fsys" "$dir/$prefix-image-$ver.cdx.json"
}

sums() {
	dir=$1 ver=$2
	shift 2
	files=$(summed "$ver" "$@")
	for f in $files; do
		[ -f "$dir/$f" ] || die "sums: $dir/$f is missing"
		(cd "$dir" && sha256sum "$f" >"$f.sha256")
	done
	echo "$me: wrote a .sha256 beside each of $(echo "$files" | wc -w) assets in $dir"
}

# sdk_restore puts back the SDK files that sdk replaced and removes those it
# added. A failed copy stops it before the saved files are removed.
sdk_restore() {
	for f in package.json $licences; do
		rm -f "$sdkdir/$f"
		if [ -e "$saved/$f" ] || [ -L "$saved/$f" ]; then
			cp -pP "$saved/$f" "$sdkdir/$f"
		fi
	done
	rm -rf "$saved"
}

sdk() {
	dir=$1 ver=$2 sdkdir=$3
	[ -f "$sdkdir/package.json" ] || die "sdk: $sdkdir has no package.json"
	mkdir -p "$dir"
	absdir=$(cd "$dir" && pwd)
	saved=$(mktemp -d)
	trap 'rm -rf "$saved"' EXIT
	for f in package.json $licences; do
		if [ -e "$sdkdir/$f" ] || [ -L "$sdkdir/$f" ]; then
			cp -pP "$sdkdir/$f" "$saved/$f"
		fi
	done
	# Put them back however this ends: the version is set for the pack alone
	# and never committed, and so are the licence files.
	trap sdk_restore EXIT
	# npm pack keeps the group and other bits of the files prepack builds and
	# of the licence files copied in, so the builder's umask would change the
	# tarball's bytes (#2783).
	(
		umask 022
		for l in $licences; do
			rm -f "$sdkdir/$l"
			cp "$l" "$sdkdir/$l"
		done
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

# sbom_subject <version> <SBOM name> prints the type, name and version of the
# artifact the SBOM must describe, as scripts/sbom writes them.
sbom_subject() {
	case "$2" in
	"$prefix-image-$1.cdx.json") echo "container $prefix $1" ;;
	*.tgz.cdx.json) echo "library ${2%.cdx.json} $1" ;;
	"$prefix-module-"*)
		for m in $modules; do
			[ "$(module_sbom "$1" "$m")" = "$2" ] || continue
			echo "library $(sed -n 's/^module //p' "$(dirname "$0")/../$m/go.mod") $1"
		done
		;;
	*) echo "application ${2%.cdx.json} $1" ;;
	esac
}

check() {
	dir=$1 ver=$2
	shift 2
	[ -d "$dir" ] || die "check: $dir is not a directory"
	command -v jq >/dev/null || die "check: jq is not installed"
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
	tgz="$prefix-sdk-$ver.tgz"
	if [ -f "$dir/$tgz" ]; then
		entries=$(tar -tzf "$dir/$tgz") || die "check: $tgz is not a gzipped tar"
		for e in dist/index.js $licences; do
			printf '%s\n' "$entries" | grep -qxF "package/$e" || {
				echo "$me: $tgz: no package/$e" >&2
				findings=$((findings + 1))
			}
		done
	fi
	for n in $want; do
		case "$n" in *.cdx.json) ;; *) continue ;; esac
		[ -f "$dir/$n" ] || continue
		jq -es 'length == 1 and (.[0] |
			.bomFormat == "CycloneDX" and .specVersion == "1.6" and
			(.metadata.component | type == "object") and
			(.components | type == "array" and length > 0 and all(.[];
				(.name | type == "string") and (.version | type == "string") and
				(.purl | type == "string" and startswith("pkg:")))))' "$dir/$n" >/dev/null 2>&1 || {
			echo "$me: $n: not a CycloneDX SBOM that lists components" >&2
			findings=$((findings + 1))
			continue
		}
		about=$(jq -r '.metadata.component | "\(.type) \(.name) \(.version)"' "$dir/$n")
		subject=$(sbom_subject "$ver" "$n")
		[ "$about" = "$subject" ] || {
			echo "$me: $n: describes '$about', want '$subject'" >&2
			findings=$((findings + 1))
		}
		f="$dir/${n%.cdx.json}"
		[ -f "$f" ] || continue # a module's or the image's, or a file reported missing above
		jq -e --arg sum "$(sha256sum "$f" | cut -c1-64)" \
			'[.metadata.component.hashes[]? | select(.alg == "SHA-256") | .content] == [$sum]' "$dir/$n" >/dev/null || {
			echo "$me: $n: does not record the checksum of ${n%.cdx.json}" >&2
			findings=$((findings + 1))
		}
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
sbom)
	[ "$#" -ge 5 ] || die "usage: sbom <dir> <version> <epoch> <image SBOM directory> <goos/goarch>..."
	check_version "$2"
	sbom "$@"
	;;
image-sbom)
	[ "$#" -eq 4 ] || die "usage: image-sbom <dir> <version> <epoch> <image>"
	check_version "$2"
	image_sbom "$@"
	;;
image-sbom-standin)
	[ "$#" -eq 5 ] || die "usage: image-sbom-standin <dir> <version> <epoch> <assets> <goos/goarch>"
	check_version "$2"
	image_sbom_standin "$@"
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
	die "usage: release-assets.sh names|prerelease|server|sbom|image-sbom|image-sbom-standin|sums|sdk|integrity|check ..."
	;;
esac
