#!/usr/bin/env bash
# scripts/ci-image-history.sh: fail when an image carries a private address
# (Tenant Agent ruling 888). A pool build takes the LAN caches as BuildKit
# secrets, which no layer and no history entry keeps; a build argument's
# value, by contrast, is recorded in every RUN of the history. A pool-built
# image may one day be pushed beyond the LAN, and ruling 887 keeps internal
# addresses out of everything public, metadata included. For each image it
# reads the history (every entry's command and comment) and the config (env,
# labels, command) and fails on any RFC 1918 address. It names the image and
# the history entry, never the address.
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

status=0
for image in "$@"; do
	if ! history=$(docker history --no-trunc --format '{{.CreatedBy}} {{.Comment}}' "$image") ||
		! config=$(docker image inspect --format '{{json .Config}}' "$image"); then
		echo "ci-image-history: cannot read $image" >&2
		exit 1
	fi
	while read -r entry; do
		echo "ci-image-history: $image: history entry $entry carries a private address" >&2
		status=1
	done < <(entries -E "$private")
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
done
exit "$status"
