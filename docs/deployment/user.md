# Deployment — User Guide

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

<!--
Copyright (c) 2026 Jeremy Hahn
Copyright (c) 2026 Automate The Things, LLC

This file is part of go-qrdb.

go-qrdb is dual-licensed:

1. GNU Affero General Public License v3.0 (AGPL-3.0)
   See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html

2. Commercial License
   Contact licensing@automatethethings.com for commercial licensing options.
-->

## Give qrdbd locked memory

`qrdbd` locks the pages that hold cluster keys, credentials and PINs so they
never reach swap. Grant it enough and an unconfigured node gets its full
64 MiB secure-memory budget; grant it less and it starts with a smaller budget
sized from what the host allows, and says so in its startup log.

### Docker

```bash
docker run --cap-add IPC_LOCK --ulimit memlock=-1:-1 \
  -v /srv/qrdb:/data <image> start --config /etc/qrdb/qrdb.yaml
```

### Docker Compose

```yaml
services:
  qrdbd:
    image: <image>
    cap_add:
      - IPC_LOCK
    ulimits:
      memlock:
        soft: -1
        hard: -1
```

### systemd

```ini
[Service]
ExecStart=<install-dir>/qrdbd start --config /etc/qrdb/qrdb.yaml
LimitMEMLOCK=infinity
# or, instead of lifting the limit, grant the capability:
# AmbientCapabilities=CAP_IPC_LOCK
```

### Kubernetes

```yaml
securityContext:
  capabilities:
    add: ["IPC_LOCK"]
```

## Check what you got

```text
level=INFO msg="secure memory budget installed" budget_bytes=67108864 source=default rlimit_memlock_source="RLIMIT_MEMLOCK not enforced (CAP_IPC_LOCK)" rlimit_memlock_bytes=8388608
```

`source=default` with 67108864 bytes is the full budget. `source="derived from
RLIMIT_MEMLOCK"` means the host limit sized it; grant one of the settings above
to lift it. `source=configured` means you set the budget yourself; the limit is
then logged as `unknown`.

## Network ports and firewall

Every socket `qrdbd` opens — port, protocol, flag and YAML key, build tag,
whether it is on by default and who must reach it — is the
[pinned port set](../cluster-verification/user.md#pinned-port-set), which a
test keeps exactly true. Every port can be moved, and every key can also be set
through its `QRDB_` environment variable (`server.host` → `QRDB_SERVER_HOST`).

**Every node must open the same set.** Every node serves every endpoint, and a
node that holds no replica of a database forwards the call to a replica's
leader over the same transport: REST to REST, gRPC to gRPC (the Unix socket
forwards over gRPC too), QUIC to QUIC and MCP to MCP. So each API port that is
enabled must be reachable from the other voters as well as from clients.

### Firewall recipe: three voters

Take voters at 192.0.2.11, 192.0.2.12 and 192.0.2.13, with clients on
198.51.100.0/24.

Peer-only rules. Allow these from the other two voters only:

- UDP 63001: Raft.
- TCP 63006: enrollment. Open it also to a new node while that node joins.
  Bound only when qrdbd manages TLS; a cluster run on `--tls-*-file`
  certificates binds neither 63006 nor 63007.
- TCP 63007: needed only when `cluster_join.enabled` is set, and only from a
  joining node.
- UDP 63777: needed only with `--discovery multicast`, on the voters' segment.

Client-facing rules. Allow these from clients **and** from the other two voters:

- TCP and UDP 63002: REST and HTTP/3. Metrics scrapers use this port too.
- TCP 63003: gRPC.
- UDP 63004 and TCP 63005: open these only if QUIC or MCP is enabled.

Client-only rules. Allow these from clients only, when the feature is on:

- TCP 3306 and TCP 5432.
- Each database's etcd `listen_addr`.

Deny everything else inbound. The Unix socket needs no rule; protect it with
file permissions.

## Attaching a debugger

`qrdbd start` makes itself unreadable to other processes before it holds any
key (see [architecture.md](architecture.md#process-inspection-hardening)), so
`gdb -p`, `dlv attach` and `strace -p` are refused, and a crash writes no core
file. To debug a node, opt out for that run only:

```bash
QRDB_SECURE_ALLOW_PROCESS_INSPECTION=true <install-dir>/qrdbd start --config /etc/qrdb/qrdb.yaml
```

```text
level=WARN msg="secure: process inspection hardening DISABLED by environment; a debugger or any process running as this user can read protected memory" env=QRDB_SECURE_ALLOW_PROCESS_INSPECTION mechanism="prctl(PR_SET_DUMPABLE, 0)"
```

Remove it afterwards. Never set it in a unit file, a compose file or an image.
The node records every start with the opt-out in its compliance audit trail
(action `disable-inspection-hardening`), and a FIPS 140-3 build refuses the
opt-out altogether. Attach the debugger after start: a node started under a
debugger that is already attached refuses to run unless the opt-out is set.

## Keep replica clocks disciplined

Lease reads (`raft.lease_read`, on by default) are linearizable only while the
clock rate drift between the replicas of a shard stays under 1 %. In a cluster
of more than one node, **run chrony on every replica**. The bound is on clock
*rate*, not on the time of day: a wall-clock step or an offset between nodes
does not matter. A VM whose clock rate wanders after live migration or a long
pause is the case to watch.

Near or after lease expiry a read falls back to the heartbeat round on its own;
nothing needs configuring for that. See [../key-value/engineering.md](../key-value/engineering.md#leaseread) for why.

## Run dedicated Raft databases across nodes

A tenant with isolation type `raft` gets one Raft group per database, with its
replicas on nodes that qrdb picks. This section sets one up on a running
cluster. How it works inside is in
[architecture.md](architecture.md#dedicated-raft-databases).

You need:

- A running cluster with at least as many healthy nodes as the replicas you
  want. To form one, see
  [../clustering/user.md](../clustering/user.md#start-a-three-node-cluster-with-static-peers).
- The same `auth.cluster_trust_domain` (default `qrdb.cluster`) on every node,
  and node certificates with the URI SAN
  `spiffe://<trust-domain>/node/<raft-address>`.
- A volume pool. A `raft` tenant is always placed on one.

### Configure every node

Put the same tenant defaults on every node. A `raft` tenant is checked against
`tenant.default_entitlements` when it is created, because it has no
entitlements of its own yet. `qrdb tenant set-entitlement` cannot help at that
point.

```yaml
auth:
  cluster_trust_domain: "qrdb.cluster"

storage:
  volume_pools:
    - name: "default"
      path: "/var/qrdb/pools/default"   # this node's own mount for the pool
      provider: "dir"

tenant:
  default_entitlements:
    allowed_isolation_modes: [prefix, volume, raft]
    allow_dedicated_raft: true
    allow_volume_storage: true
    allowed_volume_pools: [default]     # empty means no pool; the first is the default
  default_quotas:
    max_raft_groups: 10
    max_replicas_per_group: 3
    max_total_replicas: 30
    max_storage_bytes: 10737418240      # 10 GiB, reserved in the pool per tenant
```

The path may differ from node to node; the pool name may not. Creating a
tenant reserves its `max_storage_bytes` of the pool's capacity.

Then add the pool to the cluster's catalog, once:

```bash
qrdb volume-pool create default --description "Tenant volumes"
```

Without `--capacity` the pool takes the smallest size that a healthy node
reports. See [../volume-pools/](../volume-pools/) for managing pools.

If several nodes share one host, their admin ports differ. Tell each node where
its peers' admin APIs are, because it otherwise takes the peer's Raft host and
its own admin port:

```yaml
auth:
  peer_admin_urls:
    - raft_addr: "127.0.0.1:63011"
      admin_url: "https://127.0.0.1:63012"
    - raft_addr: "127.0.0.1:63021"
      admin_url: "https://127.0.0.1:63022"
```

### Create the tenant and a database

Create the tenant with `--isolation-type raft`, then initialize its barrier.
Both steps are in the multi-tenancy guide:
[Creating tenants](../multi-tenancy/user.md#creating-tenants) and
[The tenant's own barrier](../multi-tenancy/user.md#the-tenants-own-barrier).

As the tenant, create a database with three replicas:

```bash
qrdb database create payments --backend raft --replicas 3
```

Over REST:

```bash
curl -X POST https://127.0.0.1:63002/v1/databases \
  --cert acme-admin.pem --key acme-admin-key.pem --cacert ca.pem \
  -H "Content-Type: application/json" \
  -d '{"name": "payments", "backend": "raft", "replicas": 3}'
```

- `--replicas` defaults to 1.
- A count above the number of nodes in the cluster is lowered to that number.
  `--replicas 5` on three nodes gives three. Nodes that are down still count,
  so the create fails with `placement: insufficient healthy nodes` when too few
  are healthy.
- If the lowered count is above `max_replicas_per_group`, or takes the tenant past
  `max_total_replicas` or `max_raft_groups`, the create is refused.
- `"dedicatedWal": true` in the REST body asks for a Raft log encrypted under
  the tenant's own key. The CLI has no flag for it. A tenant that is not
  entitled to it, or is over its quota, is refused.

### After a node restarts

Unseal the node's own barrier first. Every node is unsealed on its own; see
[../barrier-seal/architecture.md](../barrier-seal/architecture.md#no-cluster-auto-unseal).
What happens to the tenant's replicas then depends on the tenant's barrier:

- **Self-managed** (the default): the replica stays stopped until the tenant's
  barrier is unsealed on that node. Point `--server` at the node:

  ```bash
  qrdb --transport rest --server https://127.0.0.1:63012 --ca-file ca.pem \
    tenant barrier-unseal --id acme --key <base64>
  ```

  This is needed on every node that restarted. A Shamir barrier takes shares
  through `qrdb tenant barrier-quorum submit` instead.
- **System-managed** (`--barrier-auto-unseal`): the barrier opens with the
  node's own, and the replica starts by itself.

The node serves without waiting for its tenants' replicas to start.

While one node is down or sealed the group keeps serving as long as a majority
of its voters runs. If the node led the group, the others elect a new leader and
the node rejoins as a follower. A restart moves no replica to another node.

When every node restarts, unseal each node's own barrier. A barrier with
strategy `none` is opened by its node. A node then waits for the leader of the
system shard before it serves, so a majority of the nodes has to be unsealed.

### Change the replica count

```bash
qrdb database scale payments --replicas 5
```

A new replica joins without a vote and becomes a voter once it has caught up.
Scaling down removes the newest replicas first and never the leader. A removed
replica is stopped and its data directory on that node is deleted.

New nodes get replicas of databases created after they joined. Existing
databases stay where they are until you scale or rebalance them; see
[../clustering/user.md](../clustering/user.md#moving-a-dedicated-databases-replica).

### Take a node away for good

1. Move its replicas to other nodes with `qrdb rebalance plan` and
   `qrdb rebalance execute`; see
   [../clustering/user.md](../clustering/user.md#rebalancing).
   `qrdb database scale` does not choose the node a replica leaves.
2. Put the node into drain mode with `qrdb admin drain`.
3. Remove it from the membership through another member; see
   [../clustering/user.md](../clustering/user.md#changing-membership).
4. Stop `qrdbd` with SIGTERM.

### See what runs where

```bash
qrdb database info payments    # the shard ID and the replica count
qrdb admin topology            # the shards on this node, their leader and nodes
qrdb admin replica-states      # applied index and state hash of each local replica
qrdb rebalance report          # load per node
```

`topology` and `replica-states` answer for the node you call, so ask each node.
To compare replicas, see
[../clustering/user.md](../clustering/user.md#checking-that-replicas-agree).

## Troubleshooting

- **`qrdbd: cannot derive a secure memory budget from the host's locked-memory
  limit: RLIMIT_MEMLOCK is N bytes; after the 2097152-byte headroom for locked
  memory outside the budget, less than the 1048576-byte minimum secure memory
  budget remains`** — the host limit is too small to run. Apply one of the
  settings above.
- **`qrdbd: secure memory budget N MiB rejected (see
  --secure-memory-budget-mib): ...`** — you configured a budget larger than the
  host's locked-memory limit allows. Raise the limit as above, or lower
  `server.secure_memory_budget_mib`.
- **`secure: QRDB_SECURE_ALLOW_PROCESS_INSPECTION="..." is not a boolean`** — the
  opt-out holds something other than a value Go's `strconv.ParseBool` accepts
  (`1`, `t`, `true`, `0`, `f`, `false` and their case variants). Unset it, or
  set it to `true` to debug.
- **`secure: process inspection hardening ... failed`** — the platform refused the
  mechanism (a seccomp profile that denies `prctl`, for example). `start`
  refuses to run inspectable; allow the call in the profile.
- **A monitoring agent lost `qrdbd`'s `/proc` entries** — expected: a
  non-dumpable process's `/proc/<pid>/` belongs to root. Run the agent with
  `CAP_SYS_PTRACE` or read the node's own metrics endpoint instead.
- **`secure: process is already traced by pid N`** — something attached to `qrdbd`
  before it hardened itself (a debugger, `strace`, a profiler). Detach it, or
  set the opt-out for a debugging session.
- **`secure: process inspection hardening tracer check failed: ...`** — on Linux,
  `start` could not read `TracerPid` from `/proc/self/status`. This is
  typical of a sandbox or minimal container with no `/proc` mounted. Without
  that line `qrdbd` cannot show that nothing is already attached to it, so it
  refuses to start rather than assume it is untraced. Mount procfs in the
  container (`/proc` is present by default in Docker, Kubernetes and systemd
  services), or set the opt-out for a debugging session.
- **`secure: QRDB_SECURE_ALLOW_PROCESS_INSPECTION is refused in FIPS 140-3 mode`** — a
  FIPS build does not run inspectable. Unset the variable.
- **`secure memory wipe incomplete at shutdown`** — `qrdbd` stopped but could
  not confirm that every locked page was wiped, and it exits non-zero. Report
  it with the log.
- **A dedicated database's replica does not start on one node** — ask that node
  for the tenant's barrier with `qrdb tenant barrier-status --id acme`, and
  unseal it there if it is sealed. A node that waits for a barrier logs this
  only at debug level. Other causes are logged as `placement reconciler: shard
  start failed` with the error; the node tries again every 5 seconds.
- **`placement: insufficient healthy nodes`** — fewer nodes are healthy than the
  replicas you asked for. Bring a node back, or ask for fewer.
- **Two nodes name different nodes for the same database** — the placement record
  is replicated, so this should not happen. Take the shard ID from
  `qrdb database info payments` and compare `qrdb admin topology` on the nodes
  that run the shard. Then compare `qrdb admin replica-states` on each node, and
  keep the logs of all nodes for a report.
- **`qrdb/seal: tenant barrier is sealed`** — the node you called has not opened
  this tenant's barrier. Unseal it on that node.
- **`clusterkeys: delivery failed`** — only with a hardware seal strategy: a
  node could not send the tenant's sealed key to a replica node. The create
  itself succeeds. Check that the sender reaches the other node, and that the
  other node's certificate carries the right SAN:

  ```bash
  curl --cert node1.pem --key node1-key.pem --cacert ca.pem \
    https://127.0.0.1:63012/v1/cluster/nodekey
  openssl x509 -in node2.pem -noout -ext subjectAltName
  ```

  If the nodes share a host, check `auth.peer_admin_urls` as well.
