#!/usr/bin/env bash
# Tests for scripts/ci-image-history.sh (#2061). A stub docker on PATH serves
# the history and config of a made-up image, so no daemon is needed; an OCI
# archive is a made-up one too.
#
#   usage: bash scripts/ci-image-history_test.sh

set -eu

here=$(cd "$(dirname "$0")" && pwd)
pass=0
fail=0

ok() { pass=$((pass + 1)); printf 'ok   %s\n' "$1"; }
bad() { fail=$((fail + 1)); printf 'FAIL %s\n' "$1"; }

D=$(mktemp -d)
trap 'rm -rf "$D"' EXIT
mkdir -p "$D/bin"
cat > "$D/bin/docker" <<'STUB'
#!/usr/bin/env bash
set -eu
case "$1" in
history) cat "$STUB_STATE/history" ;;
image) cat "$STUB_STATE/config" ;;
*) echo "stub docker: unexpected $*" >&2; exit 2 ;;
esac
STUB
chmod +x "$D/bin/docker"
export PATH="$D/bin:$PATH" STUB_STATE="$D"
unset DEVCACHE_APT_PROXY DEVCACHE_NPM_REGISTRY DEVCACHE_GOPROXY GO_BUILD_PROXY GOPROXY

clean_history='RUN /bin/sh -c set -eu; proxy=""; if [ -s /run/secrets/devcache_apt ]; then proxy=$(cat /run/secrets/devcache_apt); fi; printf '"'"'Acquire { http { Proxy "%s"; }; };\n'"'"' "$proxy" > /etc/apt/apt.conf.d/01devcache # buildkit
COPY /build/bin/qrdbd /app/qrdbd # buildkit
/bin/sh -c #(nop) ADD file:0123456789abcdef in / '
clean_config='{"Env":["PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"],"Cmd":["/app/qrdbd"],"Labels":null}'

# image <history> <config> stages what the stub serves.
image() { printf '%s\n' "$1" > "$D/history"; printf '%s\n' "$2" > "$D/config"; }

# run [VAR=value]... runs the check on one image; rc and $D/err hold the result.
run() {
	rc=0
	env "$@" bash "$here/ci-image-history.sh" qrdbd:test > "$D/out" 2> "$D/err" || rc=$?
}

# A clean image passes, with the cache variables set and unset.
image "$clean_history" "$clean_config"
run
if [ "$rc" = 0 ] && [ ! -s "$D/err" ]; then ok "clean image, variables unset: passes"; else bad "clean image, variables unset: rc=$rc $(cat "$D/err")"; fi
run DEVCACHE_APT_PROXY=http://apt-cache.invalid:3142 DEVCACHE_NPM_REGISTRY=http://npm-cache.invalid:4873/
if [ "$rc" = 0 ] && [ ! -s "$D/err" ]; then ok "clean image, variables set: passes"; else bad "clean image, variables set: rc=$rc $(cat "$D/err")"; fi

# The value in a history entry (a build argument's record) fails, naming the
# entry and never the address.
image "$clean_history
RUN |1 SOME_ARG=http://apt-cache.invalid:3142 /bin/sh -c apt-get update # buildkit" "$clean_config"
run DEVCACHE_APT_PROXY=http://apt-cache.invalid:3142
if [ "$rc" = 1 ] && grep -q 'qrdbd:test: history entry 4 carries a dev cache address' "$D/err"; then ok "value in history: fails on entry 4"; else bad "value in history: rc=$rc $(cat "$D/err")"; fi
if grep -q 'apt-cache.invalid' "$D/err" "$D/out"; then bad "value in history: output names the address"; else ok "value in history: output never names the address"; fi

# The npm registry's value counts the same.
image "$clean_history
RUN /bin/sh -c npm config set registry http://npm-cache.invalid:4873/ --global" "$clean_config"
run DEVCACHE_NPM_REGISTRY=http://npm-cache.invalid:4873/
if [ "$rc" = 1 ] && grep -q 'history entry 4 carries a dev cache address' "$D/err"; then ok "npm registry in history: fails"; else bad "npm registry in history: rc=$rc $(cat "$D/err")"; fi

# The host[:port] alone in the config fails.
image "$clean_history" '{"Env":["PATH=/usr/bin","HTTP_PROXY=apt-cache.invalid:3142"],"Cmd":["/app/qrdbd"]}'
run DEVCACHE_APT_PROXY=http://apt-cache.invalid:3142
if [ "$rc" = 1 ] && grep -q 'qrdbd:test: its config (env, labels, command) carries a dev cache address' "$D/err"; then ok "host in config: fails"; else bad "host in config: rc=$rc $(cat "$D/err")"; fi
if grep -q 'apt-cache.invalid' "$D/err" "$D/out"; then bad "host in config: output names the address"; else ok "host in config: output never names the address"; fi

# The same config passes with the variable unset: the address is a hostname,
# no RFC 1918 literal.
run
if [ "$rc" = 0 ]; then ok "host in config, variable unset: passes"; else bad "host in config, variable unset: rc=$rc $(cat "$D/err")"; fi

# An apt proxy setting or a DEVCACHE_ name fails whatever the variables hold.
image "$clean_history
RUN /bin/sh -c echo 'Acquire::http::Proxy \"http://cache.invalid\";' > /etc/apt/apt.conf.d/01proxy" "$clean_config"
run
if [ "$rc" = 1 ] && grep -q 'history entry 4 carries an apt proxy setting or a DEVCACHE_ or GO_BUILD_PROXY name' "$D/err"; then ok "apt proxy setting in history: fails"; else bad "apt proxy setting in history: rc=$rc $(cat "$D/err")"; fi
image "$clean_history
RUN |1 DEVCACHE_APT_PROXY= /bin/sh -c apt-get update # buildkit" "$clean_config"
run
if [ "$rc" = 1 ] && grep -q 'history entry 4 carries an apt proxy setting or a DEVCACHE_ or GO_BUILD_PROXY name' "$D/err"; then ok "DEVCACHE_ name in history: fails"; else bad "DEVCACHE_ name in history: rc=$rc $(cat "$D/err")"; fi
image "$clean_history" '{"Env":["DEVCACHE_NPM_REGISTRY="],"Cmd":["/app/qrdbd"]}'
run
if [ "$rc" = 1 ] && grep -q 'its config (env, labels, command) carries an apt proxy setting or a DEVCACHE_ or GO_BUILD_PROXY name' "$D/err"; then ok "DEVCACHE_ name in config: fails"; else bad "DEVCACHE_ name in config: rc=$rc $(cat "$D/err")"; fi

# An RFC 1918 address still fails, as before.
image "$clean_history
RUN |1 X=http://192.168.7.9:3142 /bin/sh -c true" "$clean_config"
run
if [ "$rc" = 1 ] && grep -q 'history entry 4 carries a private address' "$D/err"; then ok "private address in history: fails"; else bad "private address in history: rc=$rc $(cat "$D/err")"; fi

# The Go build proxy (DS-11899). An image built with the goproxy secret
# records only the secret's path, so it passes with the proxy set.
secret_history="$clean_history
RUN /bin/sh -c set -eu; GOPROXY=https://proxy.golang.org; if [ -s /run/secrets/goproxy ]; then GOPROXY=\$(cat /run/secrets/goproxy); fi; export GOPROXY; go mod download # buildkit"
image "$secret_history" "$clean_config"
run GO_BUILD_PROXY='http://goproxy.invalid:3000|https://proxy.golang.org'
if [ "$rc" = 0 ] && [ ! -s "$D/err" ]; then ok "goproxy secret image, GO_BUILD_PROXY set: passes"; else bad "goproxy secret image, GO_BUILD_PROXY set: rc=$rc $(cat "$D/err")"; fi
run GOPROXY='http://goproxy.invalid:3000,direct' DEVCACHE_GOPROXY=http://goproxy.invalid:3000
if [ "$rc" = 0 ] && [ ! -s "$D/err" ]; then ok "goproxy secret image, GOPROXY set: passes"; else bad "goproxy secret image, GOPROXY set: rc=$rc $(cat "$D/err")"; fi

# A proxy recorded in the history fails, naming the entry, never the address.
image "$clean_history
RUN /bin/sh -c GOPROXY=http://goproxy.invalid:3000 go mod download # buildkit" "$clean_config"
run GO_BUILD_PROXY='http://goproxy.invalid:3000|https://proxy.golang.org'
if [ "$rc" = 1 ] && grep -q 'qrdbd:test: history entry 4 carries a dev cache address' "$D/err"; then ok "Go proxy in history, GO_BUILD_PROXY set: fails on entry 4"; else bad "Go proxy in history, GO_BUILD_PROXY set: rc=$rc $(cat "$D/err")"; fi
if grep -q 'goproxy.invalid' "$D/err" "$D/out"; then bad "Go proxy in history: output names the address"; else ok "Go proxy in history: output never names the address"; fi
run GOPROXY='https://proxy.golang.org,http://goproxy.invalid:3000,direct'
if [ "$rc" = 1 ] && grep -q 'history entry 4 carries a dev cache address' "$D/err"; then ok "Go proxy in history, GOPROXY chain set: fails"; else bad "Go proxy in history, GOPROXY chain set: rc=$rc $(cat "$D/err")"; fi

# Its host[:port] alone in the config fails.
image "$clean_history" '{"Env":["PATH=/usr/bin","GOPROXY=goproxy.invalid:3000"],"Cmd":["/app/qrdbd"]}'
run GOPROXY=http://goproxy.invalid:3000
if [ "$rc" = 1 ] && grep -q 'its config (env, labels, command) carries a dev cache address' "$D/err"; then ok "Go proxy host in config: fails"; else bad "Go proxy host in config: rc=$rc $(cat "$D/err")"; fi
if grep -q 'goproxy.invalid' "$D/err" "$D/out"; then bad "Go proxy host in config: output names the address"; else ok "Go proxy host in config: output never names the address"; fi

# The public default passes: an image that records proxy.golang.org, with the
# public chain, direct or off in the variables.
image "$clean_history
RUN |1 X=https://proxy.golang.org /bin/sh -c go mod download # buildkit" '{"Env":["PATH=/usr/bin","GOPROXY=https://proxy.golang.org,direct"],"Cmd":["/app/qrdbd"]}'
run GOPROXY='https://proxy.golang.org,direct' GO_BUILD_PROXY=https://proxy.golang.org
if [ "$rc" = 0 ] && [ ! -s "$D/err" ]; then ok "public Go proxy: passes"; else bad "public Go proxy: rc=$rc $(cat "$D/err")"; fi
run GOPROXY=off
if [ "$rc" = 0 ] && [ ! -s "$D/err" ]; then ok "public Go proxy, GOPROXY=off: passes"; else bad "public Go proxy, GOPROXY=off: rc=$rc $(cat "$D/err")"; fi

# An OCI archive is read without the daemon: the stub docker refuses every
# call of these cases.
# archive <history-json> <config-json> writes $D/image.tar with one image.
archive() {
	rm -rf "$D/oci"
	mkdir -p "$D/oci/blobs/sha256"
	printf '{"history":%s,"config":%s}' "$1" "$2" > "$D/oci/config"
	config_sum=$(sha256sum < "$D/oci/config" | cut -d' ' -f1)
	mv "$D/oci/config" "$D/oci/blobs/sha256/$config_sum"
	printf '{"config":{"digest":"sha256:%s"},"layers":[]}' "$config_sum" > "$D/oci/manifest"
	manifest_sum=$(sha256sum < "$D/oci/manifest" | cut -d' ' -f1)
	mv "$D/oci/manifest" "$D/oci/blobs/sha256/$manifest_sum"
	printf '{"manifests":[{"digest":"sha256:%s"}]}' "$manifest_sum" > "$D/oci/index.json"
	pack
}
pack() { tar -C "$D/oci" -cf "$D/image.tar" index.json blobs; }
run_archive() {
	rc=0
	env STUB_STATE="$D/none" "$@" bash "$here/ci-image-history.sh" "oci-archive:$D/image.tar" > "$D/out" 2> "$D/err" || rc=$?
}
clean_entries='{"created_by":"ADD rootfs.tar.xz / # buildkit"},{"created_by":"COPY /out/qrdbd /app/qrdbd # buildkit","comment":"buildkit.dockerfile.v0"}'

archive "[$clean_entries]" "$clean_config"
run_archive DEVCACHE_APT_PROXY=http://apt-cache.invalid:3142
if [ "$rc" = 0 ] && [ ! -s "$D/err" ]; then ok "clean archive: passes"; else bad "clean archive: rc=$rc $(cat "$D/err")"; fi

archive "[$clean_entries,{\"created_by\":\"RUN |1 X=http://192.168.7.9:3142 /bin/sh -c true\"}]" "$clean_config"
run_archive
if [ "$rc" = 1 ] && grep -q 'image.tar: history entry 1 carries a private address' "$D/err"; then ok "private address in an archive's history: fails on the newest entry"; else bad "private address in an archive's history: rc=$rc $(cat "$D/err")"; fi

archive "[$clean_entries]" '{"Env":["PATH=/usr/bin","HTTP_PROXY=apt-cache.invalid:3142"]}'
run_archive DEVCACHE_APT_PROXY=http://apt-cache.invalid:3142
if [ "$rc" = 1 ] && grep -q 'image.tar: its config (env, labels, command) carries a dev cache address' "$D/err"; then ok "host in an archive's config: fails"; else bad "host in an archive's config: rc=$rc $(cat "$D/err")"; fi

# An archive whose one image cannot be read fails, so none passes unread.
unread() {
	run_archive
	if [ "$rc" = 1 ] && grep -q "cannot read oci-archive:" "$D/err"; then ok "$1: fails"; else bad "$1: rc=$rc $(cat "$D/err")"; fi
}
archive '[]' "$clean_config"
unread "an archive without a history"
archive "[$clean_entries]" null
unread "an archive without a config"
archive "[$clean_entries]" "$clean_config"
printf '{"manifests":[{"digest":"sha256:%s"},{"digest":"sha256:%s"}]}' "$manifest_sum" "$manifest_sum" > "$D/oci/index.json"
pack
unread "an archive of two images"
archive "[$clean_entries]" "$clean_config"
rm -f "$D/oci/blobs/sha256/$config_sum"
pack
unread "an archive without its config blob"
rm -f "$D/image.tar"
unread "no archive"

# The name GO_BUILD_PROXY fails whatever the variables hold, even with the
# public default as its value.
image "$clean_history
RUN |1 GO_BUILD_PROXY=https://proxy.golang.org /bin/sh -c go mod download # buildkit" "$clean_config"
run
if [ "$rc" = 1 ] && grep -q 'history entry 4 carries an apt proxy setting or a DEVCACHE_ or GO_BUILD_PROXY name' "$D/err"; then ok "GO_BUILD_PROXY name in history: fails"; else bad "GO_BUILD_PROXY name in history: rc=$rc $(cat "$D/err")"; fi
image "$clean_history" '{"Env":["GO_BUILD_PROXY=https://proxy.golang.org"],"Cmd":["/app/qrdbd"]}'
run
if [ "$rc" = 1 ] && grep -q 'its config (env, labels, command) carries an apt proxy setting or a DEVCACHE_ or GO_BUILD_PROXY name' "$D/err"; then ok "GO_BUILD_PROXY name in config: fails"; else bad "GO_BUILD_PROXY name in config: rc=$rc $(cat "$D/err")"; fi

printf '\n%d passed, %d failed\n' "$pass" "$fail"
[ "$fail" -eq 0 ]
