#!/usr/bin/env bash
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

# etcd-conformance.sh: the etcd conformance cluster on one machine. It is the
# cluster proof's three nodes (scripts/cluster-proof-ci.sh) on the mvcc state
# machine, with one etcd-enabled database whose listener every node serves.
#
#   up DIR IMAGE  render a fresh run in DIR, boot it and enable the database;
#                 DIR/etcd.env then names the endpoints and the admin
#                 certificate every later leg reads
#   test-forward DIR  run the plaintext forwarder's test against that cluster
#   logs DIR      write every node's log to DIR/logs, with no credential in it
#   down DIR      remove the cluster and throw away the run's keys and PINs
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
readonly root
readonly proof=$root/scripts/cluster-proof-ci.sh
readonly nodes=192.0.2.11,192.0.2.12,192.0.2.13
readonly database=etcd-conformance
readonly etcd_port=2379

usage() {
	echo "usage: $0 up DIR IMAGE | test-forward DIR | logs DIR | down DIR" >&2
	exit 2
}

absdir() {
	mkdir -p "$1"
	(cd "$1" && pwd)
}

# up DIR IMAGE renders the run, so the admin certificate, the CA and the PINs
# are made for it alone, then boots the nodes and enables the database.
up() {
	local dir=$1 image=$2
	dir=$(absdir "$dir")
	CLUSTERPROOF_STATE_MACHINE=mvcc "$proof" render "$dir" "$image" >/dev/null
	"$proof" up "$dir"
	(cd "$root/test/etcdconformance" &&
		${GO:-go} run -tags "${ETCD_CONFORMANCE_TAGS:-codec_json,raft,etcdconformance}" ./cmd/etcdconformance up \
			-nodes "$nodes" -port "$etcd_port" -database "$database" \
			-ca "$dir/tls/ca.pem" -cert "$dir/admin.pem" -key "$dir/admin-key.pem" \
			-env "$dir/etcd.env")
}

# test-forward DIR sends an upstream client that speaks plaintext to the
# booted cluster through the harness's forwarder.
test_forward() {
	local dir
	dir=$(absdir "$1")
	set -a
	# shellcheck source=/dev/null
	. "$dir/etcd.env"
	set +a
	cd "$root/test/etcdconformance"
	${GO:-go} test -race -count=1 -v -timeout=5m \
		-tags "${ETCD_CONFORMANCE_TAGS:-codec_json,raft,etcdconformance},etcdconformance_cluster" \
		-run '^TestForward_UpstreamClientThroughForwarder$' ./forward/
}

# secret_name matches the name a log line gives a credential, with the quote
# that may close it and the separator before the value.
readonly secret_name='((token|secret|password|passwd|passphrase|pin|authorization|bearer|credential|(api|access|private|encryption|unseal|recovery)[_-]?key)[A-Za-z_-]*(\\?")?[[:space:]]*[:=][[:space:]]*)'

# logs DIR saves the node logs, then redacts them: every PIN the run made,
# every PEM block and every value logged under a secret_name, a quoted value
# up to its closing quote. A log that still names a private key is deleted,
# not kept.
logs() {
	local dir f p
	dir=$(absdir "$1")
	"$proof" logs "$dir"
	for f in "$dir"/logs/*.log; do
		[ -f "$f" ] || continue
		for p in "$dir/so.pin" "$dir/user.pin"; do
			if [ -s "$p" ]; then
				sed -i "s/$(cat "$p")/[redacted]/g" "$f"
			fi
		done
		sed -i -E \
			-e 's/-----BEGIN [A-Z0-9 ]+-----.*-----END [A-Z0-9 ]+-----/[redacted PEM]/g' \
			-e '/-----BEGIN [A-Z0-9 ]+-----/,/-----END [A-Z0-9 ]+-----/c\[redacted PEM]' \
			-e 's/'"$secret_name"'\\"[^"]*"/\1\\"[redacted]\\"/Ig' \
			-e 's/'"$secret_name"'"([^"\\]|\\.)*"/\1"[redacted]"/Ig' \
			-e 's/'"$secret_name"'((bearer|basic)[[:space:]]+)?(\\[^"]|[^[:space:]",}\\])+/\1[redacted]/Ig' \
			"$f"
		if grep -qi 'PRIVATE KEY' "$f"; then
			echo "$0: $f still names a private key; deleted" >&2
			rm -f "$f"
		fi
	done
}

# down DIR removes the cluster, then every key, certificate and PIN the run
# made: the admin certificate does not outlive the run.
down() {
	local dir=$1
	[ -d "$dir" ] || return 0
	dir=$(absdir "$dir")
	"$proof" down "$dir"
	rm -rf "$dir/tls" "$dir"/node-*/tls
	rm -f "$dir/admin.pem" "$dir/admin-key.pem" "$dir/so.pin" "$dir/user.pin" "$dir/etcd.env"
}

case ${1:-} in
up)
	[[ $# -eq 3 ]] || usage
	up "$2" "$3"
	;;
test-forward)
	[[ $# -eq 2 ]] || usage
	test_forward "$2"
	;;
logs)
	[[ $# -eq 2 ]] || usage
	logs "$2"
	;;
down)
	[[ $# -eq 2 ]] || usage
	down "$2"
	;;
*) usage ;;
esac
