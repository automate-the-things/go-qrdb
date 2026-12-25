# Deployment — CLI

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

<!--
Copyright 2026 Jeremy Hahn

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

This page covers the verbs an operator runs against an installed binary, then
the settings `qrdbd start` needs from the host.

| Command | Contacts a node | Answers |
|---|---|---|
| [`qrdbd status`](#qrdbd-status) | yes | One node's identity and the state of each shard it holds |
| [`qrdbd peers`](#qrdbd-peers) | yes | The replicas of each shard that node holds, and the leader |
| [`qrdbd version`](#qrdbd-version) | no | The daemon binary's release |
| [`qrdb version`](#qrdb-version) | no | The client binary's release |
| [`qrdbd node-identity`](#qrdbd-node-identity) | no | The Raft member identity of a node certificate |

## `qrdbd status`

Sends `GET /status` to one node's REST listener and prints the answer as text.

```bash
qrdbd status \
  --address 127.0.0.1:63002 \
  --tls-ca-file /etc/qrdb/tls/ca.pem \
  --tls-cert-file /etc/qrdb/tls/admin.pem \
  --tls-key-file /etc/qrdb/tls/admin-key.pem
```

```text
Node ID:      node-1
Raft Address: 192.0.2.10:63001
Shard Count:  1

Shard 1:
  Replica ID:   1
  Leader ID:    1
  Term:         5
  Is Leader:    true
  Health:       healthy
  Last Applied: 100
```

### Connection flags

`qrdbd status` and `qrdbd peers` take the same four flags.

| Flag | Default | Meaning |
|---|---|---|
| `--address` | `127.0.0.1:63002` | Host and port of the node's REST listener, without a scheme |
| `--tls-ca-file` | empty | PEM file with the CA that signed the server certificate. Empty uses the system trust store |
| `--tls-cert-file` | empty | PEM client certificate |
| `--tls-key-file` | empty | PEM private key of the client certificate |

The connection is always HTTPS with TLS 1.3, and the request times out after
5 seconds. Give `--tls-cert-file` and `--tls-key-file` together: with only one
of them, the command sends no client certificate. A client certificate is the
only credential these two commands can present.

When authentication is enabled on the node, the caller needs the permission
`admin:status` for `status` and `admin:peers` for `peers`.

### Output fields

| Field | Meaning |
|---|---|
| `Node ID` | The node's host identifier |
| `Raft Address` | The address its peers use for Raft |
| `Shard Count` | Number of shards loaded on this node |
| `Shard N` | One block for each shard loaded on this node |
| `Replica ID` | This node's replica in the shard |
| `Leader ID` | The replica this node sees as leader |
| `Term` | The shard's Raft term |
| `Is Leader` | `true` when this node's replica leads the shard |
| `Health` | The shard's health as the node reports it |
| `Last Applied` | The last log index this replica applied |

The output describes one node. Run the command against each node to compare
them. The JSON body of `GET /status` also carries `version`, `is_leader`,
`leader_id` and `is_draining` for the node, which this command does not print.

## `qrdbd peers`

Sends `GET /peers` to one node and prints the replicas of each shard loaded on
it, ordered by replica ID. It takes the [connection flags](#connection-flags)
above.

```bash
qrdbd peers \
  --address 127.0.0.1:63002 \
  --tls-ca-file /etc/qrdb/tls/ca.pem \
  --tls-cert-file /etc/qrdb/tls/admin.pem \
  --tls-key-file /etc/qrdb/tls/admin-key.pem
```

```text
Shard 1 (leader: replica 1):
  * replica 1  192.0.2.10:63001
    replica 2  192.0.2.11:63001
    replica 3  192.0.2.12:63001
```

`*` marks the leader. The address is the replica's Raft address, not its REST
address.

## `qrdbd version`

Prints the daemon's build information. It takes no flags, reads no
configuration and contacts no node.

```bash
qrdbd version
```

```text
QuicRaft DB v0.59.1-alpha
  commit: 1a2b3c4
  built:  2026-01-02T03:04:05Z
```

| Field | Meaning |
|---|---|
| first line | The release, which the node also announces to its peers |
| `commit` | The Git commit of the build, or `unknown` |
| `built` | The build time in UTC, or `unknown` |

The release is the one stamped at build time. A `qrdbd` built without a stamp
reports the module version that Go recorded, when that version names a release:
for example after `go install` at a released version. A build of an untagged
commit or of a modified checkout reports `vdev`.

## `qrdb version`

Prints the client's build information. It needs no server, and `--output` does
not change its format.

```bash
qrdb version
```

```text
QRDB CLI v0.59.1-alpha
  commit: 1a2b3c4
  built:  2026-01-02T03:04:05Z
```

The fields are those of `qrdbd version`. A `qrdb` built without a stamp always
reports `vdev`, also when installed with `go install` at a released version.
The command reports the client only; `qrdbd version` on the server host reports
the daemon.

## `qrdbd node-identity`

Prints the Raft member identity of a node's transport certificate. It reads
the certificate file only: it needs no private key and contacts no node, so
every node's identity can be collected before any node starts.

```bash
qrdbd node-identity --cert /etc/qrdb/tls/node.pem
```

The output is one line, `spki:` followed by the SHA-256 hash of the
certificate's public key in hexadecimal. Every other replica lists it in
`--member-identities` as `<replica-id>=<identity>`.

| Flag | Meaning |
|---|---|
| `--cert` | Path to the node's PEM certificate, the one it starts with as `--tls-cert-file`. Required |

## Exit codes

| Code | Meaning |
|---|---|
| `0` | The command printed its answer |
| `1` | It failed; the error is on standard error |

`qrdbd status` exits `0` whenever the node answers, whatever the `Health` lines
say, so a script must read the output. Common failures of `status` and `peers`:

| Error text | Cause |
|---|---|
| `rest: failed to fetch https://...` | The node is unreachable, the request timed out, or the server certificate did not verify. Check `--address` and `--tls-ca-file` |
| `rest: unexpected status 401 for https://...` | The node did not accept the caller's identity. Pass a client certificate |
| `rest: unexpected status 403 for https://...` | The caller lacks the permission |

## Host settings for `qrdbd start`

The one flag involved is `qrdbd start
--secure-memory-budget-mib` (int64 MiB, default `0` = derive from the host),
documented with its environment and YAML forms in
[../configuration/cli.md](../configuration/cli.md#secure-memory-budget).

One environment variable is read by `qrdbd start` and by the `qrdb` desktop and
CLI binary, and is deliberately not a configuration key:
`QRDB_SECURE_ALLOW_PROCESS_INSPECTION` (boolean, default unset). `true` leaves
the process readable by a debugger, with a warning logged at start (see
[user.md](user.md#attaching-a-debugger)). Leave it unset in production.

Run-time settings the host supplies:

```bash
docker run --cap-add IPC_LOCK --ulimit memlock=-1:-1 <image> start --config /etc/qrdb/qrdb.yaml
ulimit -l unlimited && <install-dir>/qrdbd start --config /etc/qrdb/qrdb.yaml
```
