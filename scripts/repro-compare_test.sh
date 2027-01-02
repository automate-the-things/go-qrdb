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
# Regression tests for scripts/repro-compare.sh: identical directories pass;
# a changed byte, a missing file, an extra file and a file holding its
# builder's checkout path, home, user or host name each fail naming the file;
# every differing file is named, not only the first; and what cannot be
# compared (no facts, incomplete facts, an empty or missing directory) is
# refused.
#
# Usage: repro-compare_test.sh    (no network, no go toolchain needed)

set -euo pipefail

SCRIPT_DIR=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
COMPARE="$SCRIPT_DIR/repro-compare.sh"

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT INT TERM
cd "$work"

pass=0
fail=0

ok() {
	printf '  PASS  %s\n' "$1"
	pass=$((pass + 1))
}

bad() {
	printf '  FAIL  %s: %s\n' "$1" "$2"
	sed 's/^/          /' out
	fail=$((fail + 1))
}

# setup writes two identical builds, a and b, by two different builders. Both
# hold "agent", which is a's user and a word of the program.
setup() {
	rm -rf a b a.facts b.facts
	mkdir -p a/sub
	printf '\177ELF\0User-agent\0code\n' >a/qrdbd-1-linux-amd64
	printf '\177ELF\0other\n' >a/qrdb-1-linux-amd64
	echo sdk >a/sub/sdk.tgz
	cp -R a b
	printf '%s\n' checkout=/work/one/go-qrdb home=/home/agent user=agent host=runner-one >a.facts
	printf '%s\n' checkout=/srv/two/src home=/var/lib/two user=zelda host=runner-two >b.facts
}

# expect <label> <rc> <line>... compares a and b and asserts the exit status
# and that the output is exactly the lines, in order.
expect() {
	local label="$1" want_rc="$2" rc=0
	shift 2
	"$COMPARE" compare a b >out 2>&1 || rc=$?
	printf '%s\n' "$@" >want
	if [ "$rc" -ne "$want_rc" ]; then
		bad "$label" "exited $rc, want $want_rc"
	elif ! diff -u want out >delta.txt; then
		cat delta.txt >>out
		bad "$label" "output differs (diff -u want got)"
	else
		ok "$label"
	fi
}

sum() { sha256sum <"$1" | cut -d' ' -f1; }

q=qrdbd-1-linux-amd64
c=qrdb-1-linux-amd64
failed1="repro-compare: FAILED: 1 findings between a and b"
okline="repro-compare: OK: 3 files are identical in a and b, and none holds its builder's checkout, home, user or host"

setup
expect "identical builds pass, a user name that is a program word included" 0 "$okline"

setup
printf X >>"b/$q"
expect "a changed byte fails naming the file" 1 \
	"repro-compare: $q: differs: sha256 $(sum "a/$q") in a, $(sum "b/$q") in b" "$failed1"

setup
printf X >>"b/$q"
printf X >>"b/$c"
printf X >>b/sub/sdk.tgz
expect "every differing file is named, not only the first" 1 \
	"repro-compare: $c: differs: sha256 $(sum "a/$c") in a, $(sum "b/$c") in b" \
	"repro-compare: $q: differs: sha256 $(sum "a/$q") in a, $(sum "b/$q") in b" \
	"repro-compare: sub/sdk.tgz: differs: sha256 $(sum a/sub/sdk.tgz) in a, $(sum b/sub/sdk.tgz) in b" \
	"repro-compare: FAILED: 3 findings between a and b"

setup
rm "b/$c"
expect "a file missing from the second build fails naming it" 1 \
	"repro-compare: $c: missing from b" "$failed1"

setup
echo extra >b/extra
expect "an extra file in the second build fails naming it" 1 \
	"repro-compare: extra: missing from a" "$failed1"

setup
ln -sf "$work/a/$c" "b/$c"
expect "a symbolic link in place of a file fails naming it" 1 \
	"repro-compare: $c: not a regular file in b" "$failed1"

# Each fact of each builder, held by that builder's copy alone.
while read -r d name value; do
	setup
	printf '\0%s\0' "$value" >>"$d/$c"
	expect "$d's copy holding its builder's $name fails naming the file" 1 \
		"repro-compare: $c: differs: sha256 $(sum "a/$c") in a, $(sum "b/$c") in b" \
		"repro-compare: $c: the copy in $d holds its builder's $name, '$value'" \
		"repro-compare: FAILED: 2 findings between a and b"
done <<'EOF'
a checkout /work/one/go-qrdb
a user agent
a host runner-one
b checkout /srv/two/src
b home /var/lib/two
b user zelda
b host runner-two
EOF

# Identical bytes, but both builders share the value the file holds.
setup
printf '\0/work/one/go-qrdb\0' >>"a/$c"
cp "a/$c" "b/$c"
printf '%s\n' checkout=/work/one/go-qrdb home=/var/lib/two user=zelda host=runner-two >b.facts
expect "identical files holding a checkout path both builds share fail" 1 \
	"repro-compare: $c: the copy in a holds its builder's checkout, '/work/one/go-qrdb'" \
	"repro-compare: $c: the copy in b holds its builder's checkout, '/work/one/go-qrdb'" \
	"repro-compare: FAILED: 2 findings between a and b"

setup
rm b.facts
expect "a build without facts is refused" 2 \
	"repro-compare: b.facts is missing; the job that built b writes it with: repro-compare.sh facts b"

setup
printf '%s\n' checkout=/srv/two/src home=/var/lib/two user= host=runner-two >b.facts
expect "an empty fact is refused" 2 "repro-compare: b.facts has no user"

setup
echo user=second >>a.facts
expect "a fact given twice is refused" 2 "repro-compare: a.facts has more than one user"

setup
rm -r a b
mkdir a b
expect "two empty directories are refused" 2 "repro-compare: a holds no file"

setup
rm -r b
expect "a missing directory is refused" 2 "repro-compare: b is not a directory"

setup
rm -r b
ln -s a b
expect "a directory compared with itself is refused" 2 "repro-compare: a and b are the same directory"

setup
HOME=/home/fixture "$COMPARE" facts a/ >out
printf '%s\n' "checkout=$work" home=/home/fixture "user=$(id -un)" "host=$(uname -n)" >want
label="facts writes the builder's checkout, home, user and host beside the directory"
if diff -u want a.facts >>out; then ok "$label"; else bad "$label" "a.facts differs (diff -u want got)"; fi

# add_blob <dir> puts stdin in the layout <dir> as a blob and prints its digest.
add_blob() {
	local sum
	cat >blob.tmp
	sum=$(sum blob.tmp)
	mkdir -p "$1/blobs/sha256"
	mv blob.tmp "$1/blobs/sha256/$sum"
	echo "sha256:$sum"
}

# archive <name> <created> <layer>... writes <name>.tar, an OCI archive with
# one layer per argument, made by "STEP <n>".
archive() {
	local name="$1" created="$2" layer config manifest n=0 layers='[]' history='[{"created_by":"ENV x","empty_layer":true}]'
	shift 2
	rm -rf layout "$name.tar"
	mkdir layout
	for layer in "$@"; do
		n=$((n + 1))
		layers=$(jq -c --arg d "$(printf '%s' "$layer" | add_blob layout)" '. + [{digest: $d}]' <<<"$layers")
		history=$(jq -c --arg s "STEP $n" '. + [{created_by: $s}]' <<<"$history")
	done
	config=$(jq -nc --arg c "$created" --argjson h "$history" '{created: $c, history: $h}' | add_blob layout)
	manifest=$(jq -nc --arg c "$config" --argjson l "$layers" '{config: {digest: $c}, layers: $l}' | add_blob layout)
	jq -nc --arg m "$manifest" '{manifests: [{digest: $m}]}' >layout/index.json
	tar -cf "$name.tar" -C layout .
}

# expect_image <label> <rc> <extended regex>... compares a.tar and b.tar: the
# exit status, and one output line per regex, in order.
expect_image() {
	local label="$1" want_rc="$2" rc=0 line
	shift 2
	"$COMPARE" compare-image a.tar b.tar >out 2>&1 || rc=$?
	if [ "$rc" -ne "$want_rc" ]; then
		bad "$label" "exited $rc, want $want_rc"
		return
	fi
	if [ "$(wc -l <out)" -ne "$#" ]; then
		bad "$label" "want $# lines"
		return
	fi
	while IFS= read -r line; do
		if ! [[ "$line" =~ ^repro-compare:\ $1$ ]]; then
			bad "$label" "'$line' does not match '$1'"
			return
		fi
		shift
	done <out
	ok "$label"
}

d='sha256:[0-9a-f]{64}'
archive a early base certs qrdbd
archive b early base certs qrdbd
touch -d @1 layout/index.json
tar -cf b.tar -C layout .
expect_image "archives of one image pass, the archive's own times aside" 0 "OK: a.tar and b.tar hold the same image, $d"

archive b early base "certs of another day" qrdbd
expect_image "a differing layer fails naming it and its instruction" 1 \
	"layer 2 \(STEP 2\): differs: $d in a.tar, $d in b.tar" "FAILED: 1 findings between a.tar and b.tar"

archive b early base "certs of another day" "another qrdbd"
expect_image "every differing layer is named" 1 \
	"layer 2 \(STEP 2\): differs: $d in a.tar, $d in b.tar" \
	"layer 3 \(STEP 3\): differs: $d in a.tar, $d in b.tar" "FAILED: 2 findings between a.tar and b.tar"

archive b late base certs qrdbd
expect_image "another created time fails naming the config" 1 \
	"config: differs: $d in a.tar, $d in b.tar" "FAILED: 1 findings between a.tar and b.tar"

archive b early base certs
expect_image "a missing layer fails naming it" 1 \
	"layer 3 \(STEP 3\): missing from b.tar" "config: differs: .*" "FAILED: 2 findings between a.tar and b.tar"

archive b early base certs qrdbd
printf X >>"layout/blobs/sha256/$(printf certs | sha256sum | cut -d' ' -f1)"
tar -cf b.tar -C layout .
expect_image "a layer without its digest is refused" 2 "b.tar: blob $d does not have its digest"

# A link at each path the script writes a result to, with the archives equal
# and then different: nothing outside is written, and the archive is refused.
for name in image.manifest image.config image.layers digests made; do
	archive b early base certs qrdbd
	echo untouched >outside
	ln -s "$work/outside" "layout/$name"
	tar -cf b.tar -C layout .
	expect_image "a symbolic link at $name is refused" 2 "b.tar: \./$name -> $work/outside is not a regular file"
	if [ "$(cat outside)" = untouched ]; then
		ok "the file a link at $name points to is not written"
	else
		cp outside out
		bad "the file a link at $name points to is not written" "it holds other bytes"
	fi
done

archive b early base certs qrdbd
mv layout/index.json layout/other.json
ln -s other.json layout/index.json
tar -cf b.tar -C layout .
expect_image "a symbolic link in place of the index is refused" 2 "b.tar: \./index.json -> other.json is not a regular file"

archive b early base certs qrdbd
mv layout/blobs/sha256 layout/blobs/other
ln -s other layout/blobs/sha256
tar -cf b.tar -C layout .
expect_image "a symbolic link in place of the blob directory is refused" 2 \
	"b.tar: \./blobs/sha256 -> other is not a regular file"

archive b early base certs qrdbd
tar -rf b.tar -C layout ./index.json
expect_image "an archive with two indexes is refused" 2 "b.tar holds index.json more than once"

archive b early base certs qrdbd
for name in image.manifest image.config image.layers; do echo other >"layout/$name"; done
tar -cf b.tar -C layout .
expect_image "a file named like a result changes nothing" 0 "OK: a.tar and b.tar hold the same image, $d"

archive b early base certs qrdbd
jq -c '.manifests += .manifests' layout/index.json >two.json
mv two.json layout/index.json
tar -cf b.tar -C layout .
expect_image "an archive of two images is refused" 2 "b.tar is not an OCI archive of one image"

echo text >b.tar
expect_image "a file that is no archive is refused" 2 "b.tar is not a tar archive"

rm b.tar
expect_image "a missing archive is refused" 2 "b.tar is not a file"

echo
echo "repro-compare_test.sh: ${pass} passed, ${fail} failed"
[ "$fail" -eq 0 ] || exit 1
