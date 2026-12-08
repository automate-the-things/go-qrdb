# Deployment — Architecture

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-10-23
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
lease reads a disciplined clock with Raft timing alike on every replica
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
2. **The deployment artifacts grant the full budget.** The compose files in
   this repository run `qrdbd` with `IPC_LOCK` and an unlimited memlock
   ulimit, the runtime image documents the same run-time flags, and
   [user.md](user.md) gives the systemd settings, so a production deployment
   built from them gets the full 64 MiB rather than a derived fraction.

## Rejected alternatives

- **Keep the fixed 64 MiB default and document the caps.** Rejected: every
  deployment that missed the documentation failed at start, on the most common
  hosts.
- **Install the whole limit as the budget.** Rejected: the headroom is real —
  sealing, Shamir unseal shares and the memguard-backed Noise key all lock
  pages against the same limit outside the budget, and a budget equal to the
  limit leaves them nothing.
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
- `Dockerfile`, `build/docker/devcontainer/compose.yaml`,
  `.devcontainer.json` and `test/integration/api/docker-compose.yml`
  carry the caps.

## Listeners

A host must also let `qrdbd` open its listeners; the table of ports is the
[pinned port set](../cluster-verification/user.md#pinned-port-set) and the
firewall recipe is in [user.md](user.md#network-ports-and-firewall). Each one
has a single owner in the code:

- **Raft** (UDP): `cmd/qrdbd` `buildHostConfig` hands the bind address to
  go-quicraft's host transport. A single-node cluster is built without a
  transport and opens none.
- **REST and HTTP/3, gRPC, QUIC, MCP and Unix**: `pkg/server` (`startREST`,
  `startGRPC`, `startQUIC`, `startMCP`). Each one joins `server.host` with its
  port. The sealed window (`server.ServeSealedWindow`) runs the same set,
  gated to the seal APIs. HTTP/3 shares the REST port on UDP and lives in
  `pkg/api/rest`.
- **MySQL, PostgreSQL and etcd**: `pkg/server`'s `server_mysql.go`,
  `server_pgsql.go` and `server_etcd.go`. These compile only under `qrdb_mysql`,
  `qrdb_pgsql` and `qrdb_etcd`, and none of them opens in the sealed window.
  etcd binds each database's own `listen_addr`.
- **Noise NK enrollment**: `pkg/clusterenroll`, using go-truststrap's Noise
  server. `cmd/qrdbd` starts it on the first node during TLS resolution and on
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
states the operator requirement; [../05-consistency.md](../05-consistency.md#3-leaseread)
the read guarantee.

## Build and CI dev-cache passthrough

The `dev` stage of `build/docker/devcontainer/Dockerfile`,
`build/docker/devcontainer/compose.yaml` and
`.github/workflows/ci.yml` take the fleet's `DEVCACHE_*` variables
(`../../handbook/software/conventions/devops.md` §2a) and behave as if no cache
existed when a variable is unset, empty, or its cache does not answer:

- The Dockerfile takes `DEVCACHE_APT_PROXY` and `DEVCACHE_NPM_REGISTRY` as
  the BuildKit secrets `devcache_apt` and `devcache_npm`, never as build args:
  a build arg's value is recorded in every `RUN` of the image history, a
  secret mounted only in the `RUN` that reads it is kept by no layer and no
  history entry. Around each `apt-get` `RUN` it writes
  `/etc/apt/apt.conf.d/01devcache` only when the secret is non-empty and a
  3-second `curl` reaches it, and removes the file at the end of that same
  `RUN` — the proxy is scoped to the installs inside it, never baked into the
  image. The Node.js install `RUN` sets npm's registry under the same
  condition; unlike the apt proxy, that setting is not torn down, because the
  frontend's own `npm` runs later, at container runtime against the
  bind-mounted source, not during this image build. The other images that run
  `apt-get` (the release `Dockerfile`, the cluster proof's fault image, the
  benchmark images) take `devcache_apt` the same way.
- `compose.yaml` passes `DEVCACHE_APT_PROXY` and `DEVCACHE_NPM_REGISTRY` as
  build `secrets:` read from the environment, and the Makefile's image builds
  as `--secret id=devcache_apt,env=DEVCACHE_APT_PROXY` (and `devcache_npm`)
  when the variable is set. With the rest of the `DEVCACHE_*` set, compose
  also passes them as plain `${VAR:-}` runtime environment passthrough.
  `scripts/ci-image-history.sh`, run in CI on each image it builds, fails an
  image whose history or config holds a cache address, an apt proxy setting
  or a `DEVCACHE_` name.
- The Go module and tool downloads of the Dockerfile's `tools` and `modules`
  stages take their proxy chain the same way (DS-11899): the Makefile passes
  `GO_BUILD_PROXY`, else `GOPROXY`, as `--secret id=goproxy,env=...` when one
  is set, and each `RUN` that fetches mounts the `goproxy` secret and exports
  `GOPROXY` for that `RUN` alone, `https://proxy.golang.org` when the secret
  is absent or empty. No build arg and no `ENV` carries it, so neither the
  history nor the image config keeps the address; the `base` stage still sets
  `GOPROXY=off`. `scripts/ci-image-history.sh` fails an image that records an
  element of `GO_BUILD_PROXY`, `GOPROXY` or `DEVCACHE_GOPROXY` other than the
  public chain (`proxy.golang.org`, `direct`, `off`), its host[:port], or the
  name `GO_BUILD_PROXY`.
- In `ci.yml`, `GOPROXY`
  follows the devops.md §2a formula without its direct entry
  (`${DEVCACHE_GOPROXY}|https://proxy.golang.org` with the mirror,
  `https://proxy.golang.org` without it; dependency-resolution.md §7a) beside the
  `GOPRIVATE` line in `client-build` and `e2e`: `GOPRIVATE` already resolves
  every `github.com/jeremyhahn/*` module direct, so the cache can only ever
  accelerate the public modules it was allowed to touch.
- `ci.yml`'s `test-typescript` job — the one that runs `npm` and Playwright —
  loads the dev-cache client helper from the dev-cache repo's `v0.1.0` tag over
  `github.server_url`, and skips the step on github.com, where the route does
  not exist. The step fails OPEN: a failed fetch or an unreachable cache sets
  nothing, and the job runs uncached.

The `gpu` stage of the same Dockerfile takes none of these variables; it bakes no
frontend and no apt proxy of its own.

## Not in scope

No systemd unit file ships in this repository — installation layouts differ
too much to pick one — so [user.md](user.md) documents the settings a unit
needs. cgroup memory limits are not read: they cap total memory, not locked
memory, and deriving a lock budget from them would invent a number.
