#!/usr/bin/env bash
# scripts/ci-image-history.sh: fail when an image carries a private address,
# a runner-provided address or a credential (Tenant Agent rulings 888, 901;
# ci-image-history v2, ci-template v1.85.3). A build takes the runner's
# caches and proxies as BuildKit secrets, which no layer and no history entry
# keeps; a build argument's value, by contrast, is recorded in every RUN of
# the history, and an ENV in the config. Any image may one day be pushed
# beyond the LAN, and ruling 887 keeps internal addresses out of everything
# public, metadata included. For each image it reads the history (every
# entry's command and comment) and the config (env, labels, command) and
# fails on:
#   - an RFC 1918 address;
#   - v2: any runner-provided internal address or host NAME this job's
#     environment holds: exactly the entries, host:port pairs and hosts
#     scripts/ci-mask-lan.sh (beside this script) masks, so one rule decides
#     what is internal (DEVCACHE_*, GOPROXY, *_REGISTRY; an RFC 1918
#     address, an internal suffix or a single-label host), matched as a
#     whole word;
#   - v2: a credential's shape: a GitHub token, an AWS access key id, a PEM
#     private key, or a URL with a password in it.
# It names the image, the entry and the class, never the value. It runs on
# every runner kind: on a GitHub-hosted runner the variables are unset and
# the address and credential classes still apply.
#
# A dev cache named by hostname is no RFC 1918 literal (#2061), so the check
# also fails on: the value of DEVCACHE_APT_PROXY or DEVCACHE_NPM_REGISTRY,
# when set, and its host[:port]; each element of the Go proxy chain in
# GO_BUILD_PROXY, GOPROXY or DEVCACHE_GOPROXY other than the public one
# (proxy.golang.org, direct, off), and its host[:port] (DS-11899); and,
# always, an apt proxy setting (Acquire::http::Proxy), a DEVCACHE_ name or
# the name GO_BUILD_PROXY, which only a build argument or a baked setting
# leaves there.
#
#   usage: scripts/ci-image-history.sh <image>...
#
# An <image> is one the docker daemon holds, or oci-archive:<path>: the single
# image of an OCI archive (buildx's `--output type=oci`), read without a daemon.
set -euo pipefail

if [ $# -eq 0 ]; then
	echo "usage: scripts/ci-image-history.sh <image>..." >&2
	exit 2
fi

octet='(25[0-5]|2[0-4][0-9]|1[0-9][0-9]|[1-9]?[0-9])'
private="(^|[^0-9.])(10\.$octet|172\.(1[6-9]|2[0-9]|3[01])|192\.168)\.$octet\.$octet([^0-9]|\$)"
marker='Acquire::http::Proxy|DEVCACHE_|GO_BUILD_PROXY'

# The cache values and their host[:port], as fixed strings for grep -F.
cache=()
for v in "${DEVCACHE_APT_PROXY:-}" "${DEVCACHE_NPM_REGISTRY:-}"; do
	[ -n "$v" ] || continue
	hp=${v#*://}
	hp=${hp%%/*}
	hp=${hp##*@}
	cache+=(-e "$v")
	if [ -n "$hp" ]; then cache+=(-e "$hp"); fi
done
# The Go proxy chains (DS-11899): each `|` or `,` separated element of
# GO_BUILD_PROXY, GOPROXY or DEVCACHE_GOPROXY that is not the public chain
# (proxy.golang.org, direct, off), and its host[:port].
for v in "${GO_BUILD_PROXY:-}" "${GOPROXY:-}" "${DEVCACHE_GOPROXY:-}"; do
	IFS='|,' read -r -a elements <<<"$v"
	for e in ${elements[@]+"${elements[@]}"}; do
		case "$e" in '' | direct | off) continue ;; esac
		hp=${e#*://}
		hp=${hp%%/*}
		hp=${hp##*@}
		case "$hp" in proxy.golang.org | proxy.golang.org:443) continue ;; esac
		cache+=(-e "$e")
		if [ -n "$hp" ]; then cache+=(-e "$hp"); fi
	done
done

# entries <pattern-args>... prints the 1-based numbers of the history lines
# grep matches.
entries() {
	{ grep -n "$@" <<<"$history" || :; } | while IFS=: read -r entry _; do echo "$entry"; done
}

credential='(gh[pousr]_[A-Za-z0-9]{36}|github_pat_[A-Za-z0-9_]{22,}|AKIA[0-9A-Z]{16}|-----BEGIN [A-Z ]*PRIVATE KEY-----|[a-zA-Z][a-zA-Z0-9+.-]*://[^/@[:space:]:]+:[^/@[:space:]]+@)'
# The internal values of this job's environment, one per line, from the
# masking script's ::add-mask:: lines.
mask_lan=$(dirname "$0")/ci-mask-lan.sh
[ -x "$mask_lan" ] || { echo "ci-image-history: no executable $mask_lan beside it" >&2; exit 1; }
internal=$("$mask_lan" | sed -n 's/^::add-mask:://p' | sort -u)

# The line numbers of $1 that carry a runner-provided internal value.
runner_lines() {
	[ -n "$internal" ] || return 0
	{ grep -Fiwn -f <(printf '%s\n' "$internal") <<<"$1" || :; } | cut -d: -f1
}

# blob <archive> <digest> prints one blob of an OCI archive.
blob() {
	[[ $2 =~ ^sha256:[0-9a-f]{64}$ ]] && tar -xOf "$1" "blobs/sha256/${2#sha256:}"
}

# archive_config <archive> prints the config blob of the archive's one image,
# which holds the history and the config. It fails on any other archive.
archive_config() {
	local digest
	digest=$(tar -xOf "$1" index.json |
		jq -er 'if (.manifests | length) == 1 then .manifests[0].digest else empty end') &&
		digest=$(blob "$1" "$digest" | jq -er '.config.digest') &&
		blob "$1" "$digest"
}

# read_image <image> sets history, one entry a line from the newest, and
# config.
read_image() {
	local archive image_config
	case $1 in
	oci-archive:*)
		archive=${1#oci-archive:}
		image_config=$(archive_config "$archive") &&
			history=$(jq -er 'if (.history | length) > 0 then .history | reverse | .[] | "\(.created_by // "") \(.comment // "")" else empty end' <<<"$image_config") &&
			config=$(jq -ec '.config' <<<"$image_config")
		;;
	*)
		history=$(docker history --no-trunc --format '{{.CreatedBy}} {{.Comment}}' "$1") &&
			config=$(docker image inspect --format '{{json .Config}}' "$1")
		;;
	esac
}

status=0
for image in "$@"; do
	if ! read_image "$image"; then
		echo "ci-image-history: cannot read $image" >&2
		exit 1
	fi
	while read -r entry; do
		echo "ci-image-history: $image: history entry $entry carries a private address" >&2
		status=1
	done < <(entries -E "$private")
	while read -r entry; do
		echo "ci-image-history: $image: history entry $entry carries a runner-provided address" >&2
		status=1
	done < <(runner_lines "$history")
	while read -r entry; do
		echo "ci-image-history: $image: history entry $entry carries a credential" >&2
		status=1
	done < <(entries -E "$credential")
	if grep -Eq "$private" <<<"$config"; then
		echo "ci-image-history: $image: its config (env, labels, command) carries a private address" >&2
		status=1
	fi
	if [ ${#cache[@]} -gt 0 ]; then
		while read -r entry; do
			echo "ci-image-history: $image: history entry $entry carries a dev cache address" >&2
			status=1
		done < <(entries -F "${cache[@]}")
		if grep -Fq "${cache[@]}" <<<"$config"; then
			echo "ci-image-history: $image: its config (env, labels, command) carries a dev cache address" >&2
			status=1
		fi
	fi
	while read -r entry; do
		echo "ci-image-history: $image: history entry $entry carries an apt proxy setting or a DEVCACHE_ or GO_BUILD_PROXY name" >&2
		status=1
	done < <(entries -E "$marker")
	if grep -Eq "$marker" <<<"$config"; then
		echo "ci-image-history: $image: its config (env, labels, command) carries an apt proxy setting or a DEVCACHE_ or GO_BUILD_PROXY name" >&2
		status=1
	fi
	if [ -n "$(runner_lines "$config")" ]; then
		echo "ci-image-history: $image: its config (env, labels, command) carries a runner-provided address" >&2
		status=1
	fi
	if grep -Eq "$credential" <<<"$config"; then
		echo "ci-image-history: $image: its config (env, labels, command) carries a credential" >&2
		status=1
	fi
done
exit "$status"
