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
# cluster-cpus.sh: the cluster stage's CPU cap, bounded by the docker host.

set -eu

DOCKER=${DOCKER:-docker}

die() {
    printf 'cluster-cpus: %s\n' "$1" >&2
    exit 1
}

[ $# -eq 1 ] || die "usage: $0 CPUS"
want=$1

case $want in
    0)
        printf 'cluster-cpus: CLUSTER_CPUS=0, no CPU cap\n' >&2
        printf '0\n'
        exit 0
        ;;
    '' | *[!0-9]* | 0*) die "CLUSTER_CPUS must be a non-negative integer, got '$want'" ;;
esac

host=$("$DOCKER" info --format '{{.NCPU}}') || die "docker info failed: cannot read the docker host's CPU count"
case $host in
    '' | *[!0-9]* | 0*) die "docker info reported '$host' CPUs, not a positive integer" ;;
esac

cap=$want
if [ "$host" -lt "$want" ]; then
    cap=$host
fi
printf 'cluster-cpus: capping the cluster stage at %s CPUs (CLUSTER_CPUS=%s, docker host has %s)\n' "$cap" "$want" "$host" >&2
printf '%s\n' "$cap"
