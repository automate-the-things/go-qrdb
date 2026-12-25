# Deployment — Architecture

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

What a host must grant `qrdbd` to run as configured — locked memory, and for
lease reads a disciplined clock on every replica
([user.md](user.md#keep-replica-clocks-disciplined)) — and
what `qrdbd` takes away from the host in return: the ability of other
processes to read its memory. Ports, TLS and cluster formation are covered by
[../configuration/](../configuration/) and [../clustering/](../clustering/);
the ports a host's firewall must open are the pinned port set in
[../cluster-verification/user.md](../cluster-verification/user.md#pinned-port-set),
and a firewall recipe built on it is in
[user.md](user.md#network-ports-and-firewall).

## Problem

`qrdbd` keeps cluster keys, credentials and PINs in mlock'd pages, admitted
against a process-wide secure-memory budget
([../configuration/cli.md](../configuration/cli.md#secure-memory-budget)). The
kernel bounds how much a process may lock with `RLIMIT_MEMLOCK`, and the stock
limits are small: 8 MiB for a default Docker container or systemd service, 64
KiB on some older hosts. A fixed 64 MiB default budget cannot be satisfied
there, so an unconfigured node would fail at start on exactly the hosts most
deployments use.

## Shape chosen

Two halves: derive from the limit, and ship caps.

1. **The binary adapts to the host.** An unconfigured budget is derived from
   the discovered `RLIMIT_MEMLOCK`: the smaller of 64 MiB and the limit less
   2 MiB of headroom for locked memory outside the budget. The figure and its
   source are logged at startup. An explicitly configured budget is the
   operator's choice and is never shrunk: above the limit it fails `start`
   with an error naming the limit and how to raise it.
2. **The deployment artifacts state what the full budget needs.** The runtime
   image carries it as labels (`io.qrdb.requires.cap-add`,
   `io.qrdb.requires.ulimit`), and [user.md](user.md) gives the Docker,
   Compose, systemd and Kubernetes settings, so a deployment built from them
   gets the full 64 MiB rather than a derived fraction.

## Rejected alternatives

- **Keep the fixed 64 MiB default and document the caps.** Rejected: every
  deployment that missed the documentation failed at start, on the most common
  hosts.
- **Install the whole limit as the budget.** Rejected: the headroom is real —
  sealing, Shamir unseal shares and the static keys of the enrollment
  listeners all lock pages against the same limit outside the budget, and a
  budget equal to the limit leaves them nothing.
- **Warn and continue with whatever fits when an explicit budget is too
  large.** Rejected: an operator who asked for a figure must not silently run
  with a smaller one; it fails closed instead.
- **Set capabilities inside the image.** Not possible: capabilities and
  ulimits are granted by the runtime, not the image.

## Component boundaries

- `cmd/qrdbd` (`resolveSecureMemoryBudget`, `runStart`) owns the derivation
  and the install. The budget belongs to the binary, not to a library.
- `sdk/go/secure` re-exports go-enclave's `DiscoverLockedMemoryLimit`,
  `NewAllocatorWithinRLimit` and `SetAllocator`; go-enclave owns the discovery
  and the ceiling check.
- `Dockerfile` states the requirement as image labels. It cannot grant it.
- `build/docker/devcontainer/compose.yaml` grants `IPC_LOCK` and an unlimited
  memlock ulimit to its `devcontainer`, `devcontainer-gpu` and `benchmark`
  services. Its `toolchain` and `integration` services drop every capability
  and cap memlock at 64 MiB, so an unconfigured `qrdbd` there derives 62 MiB.
- `.devcontainer.json` adds the `IPC_LOCK` capability, which alone is enough.
- `test/integration/api/docker-compose.yml` runs its `qrdbd` services
  privileged with an unlimited memlock ulimit.

## Listeners

A host must also let `qrdbd` open its listeners; the table of ports is the
[pinned port set](../cluster-verification/user.md#pinned-port-set) and the
firewall recipe is in [user.md](user.md#network-ports-and-firewall). Each one
has a single owner in the code:

- **Raft** (UDP): `cmd/qrdbd` `buildHostConfig` hands the bind address to
  go-quicraft's host transport. A single-node cluster is built without a
  transport and opens none.
- **REST and HTTP/3, gRPC, QUIC, MCP and Unix**: `pkg/server` (`startREST`,
  `startGRPC`, `startQUIC`, `startMCP`, `startUnix`). Each network listener
  joins `server.host` with its port; Unix binds a socket path. The sealed window (`server.ServeSealedWindow`) runs the same set,
  gated to the seal APIs. HTTP/3 shares the REST port on UDP and lives in
  `pkg/api/rest`.
- **MySQL, PostgreSQL and etcd**: `pkg/server`'s `server_mysql.go`,
  `server_pgsql.go` and `server_etcd.go`. These compile only under `qrdb_mysql`,
  `qrdb_pgsql` and `qrdb_etcd`, and none of them opens in the sealed window.
  etcd binds each database's own `listen_addr`.
- **Enrollment** (P-256 AES-GCM and Noise NK on one port): `pkg/clusterenroll`,
  using go-truststrap's bootstrap server. The P-256 suite is always served; the
  Noise suite is not served in FIPS 140-3 mode. `cmd/qrdbd` starts it on the first node during TLS resolution and on
  every other member after start, wherever the node holds qrdb's self-issued
  cluster CA.
- **Member join** (Noise NK or P-256 AES-GCM):
  `lifecycle.StartClusterJoin` → `clusterenroll.StartJoinServer`, on
  `cluster_join.listen_host` and `cluster_join.listen_port`, when
  `cluster_join.enabled` is set.

## Trust boundaries

The budget bounds how much locked memory authenticated callers can drive the
process to hold; the headroom exists because some protected allocations are
not yet admitted against it (see
[../configuration/cli.md](../configuration/cli.md#locked-memory-outside-the-budget)).
Granting `IPC_LOCK` removes the kernel ceiling; the budget remains the bound
that qrdb itself enforces.

## Process inspection hardening

Locked memory keeps key material out of swap; it does not stop another process
running as the same user from reading it. ptrace, and the kernel's
`/proc/<pid>/mem` interface, read every page of a process regardless of mlock
or guard pages, and so does a core file written on a crash. So `qrdbd start`
hardens the process as the very first thing it does — before it reads its
configuration, installs the budget or creates any protected memory:

| Platform | Mechanism | Effect |
|---|---|---|
| Linux | `prctl(PR_SET_DUMPABLE, 0)` | ptrace attach and `/proc/<pid>/mem` need `CAP_SYS_PTRACE`; `/proc/<pid>/*` is owned by root; no core file |
| macOS | `ptrace(PT_DENY_ATTACH)` | no debugger can attach; a process already being traced is terminated |
| Windows and others | none exists | a documented no-op, logged as a warning |

Marking the process non-dumpable stops new attaches, but a tracer that
attached before start ran keeps its access. So on Linux, once the mechanism is
applied, start reads `TracerPid` from `/proc/self/status` and refuses to run if
it is not 0 (or if it cannot be read). On macOS `PT_DENY_ATTACH` already
terminates a traced process.

It is unconditional on Linux and macOS. The one way to leave the process
inspectable is the environment variable `QRDB_SECURE_ALLOW_PROCESS_INSPECTION`,
for attaching a debugger; honouring it skips the mechanism and the tracer
check, logs a warning at every start, and writes a
`disable-inspection-hardening` event to the node's compliance audit trail as
soon as that trail exists. A node that cannot write that event does not run.
It is an environment variable and not a configuration key on purpose: a setting
in a config file outlives the debugging session it was added for. A value that
is not a boolean fails `start` rather than being read as either answer.

In FIPS 140-3 mode (the stack's single FIPS predicate, `seal.FIPSEnabled`) the
opt-out is refused: `start` fails rather than run a validated deployment
inspectable. qrdb has no separate "production mode" setting; FIPS mode is the
only mode that forbids the opt-out.

The `qrdb` desktop and CLI binary applies the same hardening, with the same
opt-out, as the first thing it does after its logger is up and before either
the GUI or a command runs: it unseals barriers and reads passphrases, PINs and
shares too. Its warning goes to standard error, because standard output is a
command's data.

Hardening is process lifecycle, like the budget: it belongs to the binary, not
to a library. `sdk/go/secure.HardenProcess` is exported so an embedding binary
(go-xkms, go-quicbaas, or any composer of `sdk/go/node`) applies the same
posture at its own startup.

What it does not cover: root, or any process holding `CAP_SYS_PTRACE`, can
still read the process — that is the kernel's rule, and a host's Yama
`ptrace_scope` setting may restrict ptrace further but is the host's to set.
Monitoring agents that read `/proc/<pid>/` of other processes as a
non-root user lose access to `qrdbd`'s entries.

## Replica clocks and Raft timing

go-quicraft serves a lease read from the leader's lease, which runs on the
leader's monotonic clock from the time it sent a heartbeat round, for
`ElectionRTT - 2` ticks (`RTTMillisecond` each) less `MaxClockDrift` of that
span. qrdb leaves `MaxClockDrift` at its 1 % default. Each follower's heartbeat
acknowledgement promises a vote window on its own clock, and the leader counts
an acknowledgement toward the lease only when that window covers the lease. So:

- the lease is safe only while the clock rate drift between replicas stays
  under 1 %, which chrony on every replica provides; and
- the lease is fast only when every replica runs the same `ElectionRTT`,
  `RTTMillisecond` and `raft.lease_read`: a follower that promises a shorter
  window backs no lease.

A wall-clock step does not affect the lease. When the lease is out the read
falls back to the heartbeat quorum round. [user.md](user.md#keep-replica-clocks-disciplined)
states the operator requirement; [../key-value/engineering.md](../key-value/engineering.md#leaseread)
the read guarantee.

## Build and CI dev-cache passthrough

The image builds, `build/docker/devcontainer/compose.yaml` and
`.github/workflows/ci.yml` can use a local package cache named by the
`DEVCACHE_*` variables. They behave as if no cache existed when a variable is
unset or empty.

- **apt and npm.** `DEVCACHE_APT_PROXY` and `DEVCACHE_NPM_REGISTRY` reach a
  build as the BuildKit secrets `devcache_apt` and `devcache_npm`, never as
  build args: a build arg's value is recorded in the image history, while a
  secret is kept by no layer and no history entry.
  - In the `dev` stage of `build/docker/devcontainer/Dockerfile`, the first
    `apt-get` `RUN` installs `curl` and uses no proxy. Each later `apt-get`
    `RUN` writes `/etc/apt/apt.conf.d/01devcache` only when the secret is
    non-empty and a 3-second `curl` reaches it, and removes the file before
    that `RUN` ends.
  - The Node.js `RUN` sets npm's global registry under the same condition and
    leaves it set, because `npm` runs later, inside the container, for the
    TypeScript SDK.
  - The release `Dockerfile`, `test/clusterproof/fault.Dockerfile` and the
    images under `test/performance/` take `devcache_apt` too.
- **Go modules.** The `tools` and `modules` stages mount the `goproxy` secret
  in each `RUN` that fetches and export `GOPROXY` for that `RUN` alone,
  `https://proxy.golang.org` when the secret is absent or empty. The `base`
  stage sets `GOPROXY=off`.
- **Makefile.** Image builds pass each secret only when its variable is set.
  The `goproxy` secret is read from `GO_BUILD_PROXY`, else `GOPROXY`.
- **Compose.** The `devcontainer` and `benchmark` services take the apt and npm
  values as build secrets. The running containers get the `DEVCACHE_*` values
  as environment variables, and a `GOPROXY` that tries `DEVCACHE_GOPROXY`
  first and then `https://proxy.golang.org`.
- **CI.** The jobs that run Go directly on a self-hosted runner, and
  `scripts/in-toolchain-image.sh` for those that run in the toolchain image,
  set `GOPROXY` to the same chain. `test-typescript` runs on a hosted runner
  and uses no cache.

`scripts/ci-image-history.sh` runs in CI on the images it builds and in the
release workflow on the release image. It fails an image whose history or config
holds a cache or private network address, an apt proxy setting, a `DEVCACHE_`
name, a Go proxy other than the public chain (`proxy.golang.org`, `direct`,
`off`), the name `GO_BUILD_PROXY`, or a string shaped like a credential.

The `gpu` stage uses no apt or npm cache.

## Dedicated Raft databases

Each database of a tenant with `raft` isolation is its own Raft group.
[user.md](user.md#run-dedicated-raft-databases-across-nodes) has the setup;
this section says how the replicas come to run on the right nodes.

**Placement.** On create, the scheduler (`pkg/placement`) picks distinct,
healthy nodes with the least load. It names the least loaded one as leader. The
decision goes into the replicated system KV under
`__sys:placement/<tenant>/<database>`, so every node reads the same record. If
the record cannot be written, the create is undone. All founding replicas are
voters from the start.

**Starting replicas.** Each node runs a `TenantShardReconciler`
(`pkg/server/tenant_shard_reconciler.go`). It compares the placement records
with the shards that run locally, and starts or stops shards to match. It acts
when a record changes, when a tenant's barrier is unsealed, and in any case
every 5 seconds. It does not start a shard while the tenant's barrier is sealed
on the node, while the tenant or database is sealed across the cluster, or
while the tenant is moving to another volume pool. The next pass tries again.
When a replica is no longer placed on a node, the reconciler stops it and
deletes its data directory there.

**Replicas added later.** A replica added by `database scale` or by a rebalance
move joins as an observer. When it has caught up, its own node marks it ready
and the group's leader makes it a voter. A rebalance move removes the source
right after it adds the target, before that promotion.

**Data directory.** Each node resolves the volume pool's name to its own mount,
so the same database may live under different paths on different nodes.

**Barrier keys.** With the `none`, `passphrase` and `shamir` strategies every
node initializes the tenant's barrier with its own key, and no key travels
between nodes; see
[../barrier-seal/architecture.md](../barrier-seal/architecture.md#per-node-barrier-keys).
Only with a hardware strategy does the creating node send something: the
tenant's key blob, still sealed by the owner. `pkg/clusterkeys` sends it to
each replica node:

1. The sender reads the recipient's node key from
   `GET /v1/cluster/nodekey` over mTLS. It checks that the certificate comes
   from the cluster CA, is not revoked, and names that node in its URI SAN.
2. It seals the blob to that key with HPKE (DHKEM(P-256), HKDF-SHA256,
   AES-256-GCM), so only that node can open it. The envelope carries a 32-byte
   nonce and expires after 5 minutes.
3. It posts the envelope to `POST /v1/cluster/keydelivery`. The recipient
   accepts it only if the placement record puts the database on that node, and
   adds the blob to its barrier registry. The barrier stays sealed until it is
   unsealed on that node.

Delivery does not decide the create: a failure is logged for that node as
`clusterkeys: delivery failed`, and the create succeeds.

## Not in scope

No systemd unit file ships in this repository — installation layouts differ
too much to pick one — so [user.md](user.md) documents the settings a unit
needs. cgroup memory limits are not read: they cap total memory, not locked
memory, and deriving a lock budget from them would invent a number.
