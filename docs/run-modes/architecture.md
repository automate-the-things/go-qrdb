# Run Modes — Architecture

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

## Problem

The same engine must serve three genuinely different deployments: linked into
another process, a single standalone daemon, and a replicated Raft cluster.
Three products means three code paths and three sets of bugs. One product that
always requires consensus makes the embedded and single-node cases pay for
machinery they cannot use.

## Shape chosen

**Two run modes over one composition.** The service and transport stack above
the backend is identical in both; the mode selects what is composed underneath
and therefore which capabilities exist.

Terminology: [../GLOSSARY.md](../GLOSSARY.md).

### Standalone — no Raft

One qrdb process, no consensus layer. Services are composed over
`backend.LocalBackend` (`pkg/backend/local.go`) — a `service.Host`
implementation that applies commands directly to an engine on a local
storage backend — so the entire service/transport stack above it is
identical to raft mode.

Serves the **whole per-database data plane**, with the same API and the same
semantics as raft mode:

- KV (get/put/delete/range/scan), batch, secondary indexes
- Transactions / compare-and-swap
- **MVCC revisions and `at-revision` reads, watch (prefix, revision resume,
  cancellation), lease (grant, keep-alive, revoke, expiry) and lock**
- Collections and entity CRUD
- Database management (create/list/delete; engines kv, timeseries, vector)
- SQL (build-tag gated, `qrdb_sql`)
- Timeseries and vector (build-tag gated)

Plus the **always-on security core** (below). What stays raft-only is
cluster-shaped — membership, rebalance, shard backup/restore, IsolationRaft
tenancy — and the etcd compatibility listener. The etcd listener is refused
with a typed error whose text names the remedy, `requires mode: raft`; so is
every cluster and rebalance verb, on every transport. The daemon does not
serve the backup service in this mode. Every refusal is listed
in [engineering.md](engineering.md#standalone-what-is-and-is-not-served).

Tenants with barrier or volume isolation are served in standalone: each has a
home store of its own, encrypted under the tenant's barrier.

Every backend — memory, file, pebble and objstore — composes the MVCC engine
(`lifecycle.NewLocalEngine`), so the backend does not narrow the data plane.

### Watch, lease and lock in standalone

**Same code by construction.** The standalone engine is `engine.MVCCEngine` —
the engine raft `sm_type: mvcc` wraps in `store.MVCCStateMachine`. Standalone
applies the same commands through `backend.LocalBackend` in process instead of
through the log, so every family runs the code raft mode runs:

| Piece | Raft mode | Standalone |
|---|---|---|
| Engine | `MVCCEngine` inside `MVCCStateMachine` | `MVCCEngine` under `LocalBackend` |
| Watch hub | the node's `watch.Hub`, passed to the state machine | the node's `watch.Hub`, passed to `lifecycle.NewLocalEngine` |
| Lessor | the node's `lease.Lessor`, passed to the state machine | the node's `lease.Lessor`, passed to `lifecycle.NewLocalEngine` |
| Lease expiry | `Lessor.RunExpiry`, gated on Raft leadership | `lifecycle.StartLocalLeaseExpiry`: the same loop, always sweeping — a standalone node is the only replica |
| Revoke on expiry | `LeaseService.Revoke` → the log → apply | `LeaseService.Revoke` → `LocalBackend` → apply |
| Lock | `service.NewLockService` over the (tenant, db) lease, watch, MVCC and transaction views | identical |
| Tenancy | `restServiceRegistry` namespaced views | identical — the same registry |

**Determinism and restart.** Leases are durable in both modes: the engine
records each lease, its attached keys and the ID sequence in its own store in
the same batch as the change, and rebuilds them when it is constructed over that
store. A lease recovered after a restart expires one full granted TTL after
recovery, so a dead holder's lock is freed one TTL after the restart. See
[../leases/engineering.md](../leases/engineering.md#persistence). Expiry is
decided by one sweeper per node: in raft mode on the leader, in standalone on
the only replica — never on two clocks.

**Tenancy.** Watch, lease and lock resolve through the same per-(tenant, db)
service registry on both modes, so a standalone node enforces the same
confinement: a tenant's watch sees only its own `<tenant>/<database>/` keys, a
lease is owned by the namespace that granted it, and a lock lands in the
caller's namespace. There is no standalone-specific scoping code.

**What standalone does not get.** Replication: a standalone node's leases,
watches and locks are exactly as available as the process. Watch history
replay is bounded by the store's own revision index, as in raft mode, and a
watch does not survive a restart in either mode.

**Transactions** are served in both modes: consensus is what makes a swap linearizable across *replicas*, and
a standalone node is engine-direct, single-process and has none, so its
compare-and-swap is already linearizable. The etcd-style `Txn` endpoint is
refused on a standalone node, as part of etcd compatibility.

Transactions have no config switch: the capability report always gives
`transaction: true`, and `sdk/go/node` wires the transaction service into the
embedded client of every node.

Standalone is served by the SDK (`node://` / `sdk/go/node.NewStandaloneNode`,
and the flat `sdk/go/standalone.NewServer`) and the daemon (`mode: standalone`
in YAML or `--mode standalone`). All three roots share one canonical composition
(`lifecycle.NewLocalStorage`/`NewLocalEngine` → `backend.LocalBackend`).
The `embedded://` SQL driver does not use it: it runs a KV service directly
on a storage backend and has no relational-table catalog.

[benchmark.md](benchmark.md) measures standalone against a one-replica raft
group on the same binary, flags and disk.

### Raft — single- or multi-node

The QuicRaft consensus layer. A single-node deployment is a one-replica
group (quorum of one) with the identical write path as a cluster and a
clean scale-out path. Serves MVCC revisions
and `--at-revision` reads, watch (incl. replay), lease, lock,
transactions, etcd compatibility (`qrdb_etcd`), cluster
membership/topology, rebalance, shard backup/restore and IsolationRaft
tenancy. *(MVCC, watch, lease, lock and transactions are
served by standalone too; listed here because raft serves them on every
`sm_type` that carries them, below.)*

**Every `sm_type` starts a raft daemon.** Each one — `pebble` (the default),
`mvcc`, `memory`, `standard`, `concurrent`, `fast`, `disk`, `highperf` and
`regular` — serves KV, all-or-nothing batches, the guarded single-key verbs
and transactions, decided inside apply against the state machine's own
keyspace, so guarded batches and multi-key transactions behave the same on
all of them. What differs is what else a type carries:

| `sm_type` | Transactions and guarded batches | Revision compares, `--at-revision` | Lease | Watch, lock, index, time series |
|---|---|---|---|---|
| `mvcc` | yes | yes | yes | yes |
| `pebble` (default) | yes | refused (value and version compares only) | yes | yes |
| `memory`, `standard`, `concurrent`, `fast`, `disk`, `highperf` | yes | refused (value and version compares only) | yes, durable | no |
| `regular` | yes | refused (value and version compares only) | no — refused at start | no |

Every state machine but `regular` keeps durable leases in its own keyspace
(see [../leases/engineering.md](../leases/engineering.md)). Cluster
membership and the feature gate are lease-backed, so `qrdbd` refuses to start
on `regular` (`SMLeasesUnsupportedError`) rather than run a node that cannot
register itself.

A node's capability report names exactly what its `sm_type` serves.

`raft.sm_storage` selects the storage backend the storage-generic state
machines (`sm_type: disk` or `fast`) compose: `pebble` (default), `file`,
or `memory`. The file backend is durable: atomic temp-file+rename+fsync writes
and an all-or-nothing commit journal replayed at open (`pkg/storage/file/journal.go`), plus the
`storage.Syncer` seam. Its layout maps each key to a record named by a hash
of the key — see
[storage-engines/architecture.md](../storage-engines/architecture.md#the-file-engine-a-hashed-flat-content-addressed-layout).
Keep `sm_storage` identical across a shard's replicas. Objstore is a
snapshot/backup tier and is refused
as a hot apply path by config validation. Every other state
machine carries its own storage and rejects a non-pebble `sm_storage`.


## Trust model of an embedded node

**The embedded client is authorized like a network client.** The node builds one
`AuthMiddleware` and hands that instance to the server and to the embedded
transport (`n.Client()`). An in-process call is checked against the identity its
context carries, under the same `pkg/permission` entry that REST, gRPC, QUIC,
Unix and MCP apply to the same operation. With authentication disabled
(`auth.enabled: false`) there is no middleware, and the embedded transport admits
every call.

**The service handles are fully trusted.** `n.Services()` and
`n.AdminService()` have no authorization of their own. Every transport enforces
permissions in its own handler or middleware, in front of the same service
methods. A process that calls the handles directly is its own admission control,
as with any library call.

**A handler you add to a node listener verifies client certificates through the
node.** `n.IssuerVerifier()` returns the trust pool the node's mTLS
authenticator verifies against. `sdk.ResolveVerifiedChains(ctx, state, verifier)`
returns the chain it verified, which a connection the pool admitted does not
carry in `VerifiedChains`. See
[../identity-rbac/api.md](../identity-rbac/api.md).

## Composition of an embedded node

`cmd/qrdbd` and `sdk/go/node` are sibling composition roots over the shared
`pkg/server` core. Both wire the per-tenant infrastructure through
`server.BuildTenantInfra`. With tenant isolation on, a clustered embedded node
gets the tenant host registry, the Raft backend factory and the shard reconciler.
A standalone one gets the tenant host registry only.

- **Standalone.** Writes apply to an MVCC engine under a `LocalBackend`. No
  quicraft host is created, no shard is started, and no Raft log is written.
- **Clustered.** The node creates a `quicraft.Host`, starts the system KV shard,
  and wraps the host in a `HostAdapter`. For `raft.sm_type` empty, `pebble` or
  `mvcc` the shard carries the lessor, the watch hub and time series. Every other
  type comes from the state-machine registry without watch or time series.
- **One member.** A members map with one entry selects
  `quicraft.WithoutTransport()`, so the node opens no Raft port.

## The data directory

Each mode keeps its own stores under the data directory:

| Mode | Contents |
|---|---|
| standalone | one store per backend: `pebble/`, `file/`, `objstore/`, `objstore-lsm/`, `objstore-lsm-cache/` |
| raft | `wal/` (the Raft log) and `nodehost/` |

The memory backend opens no store. The objstore backend keeps its WAL and
MANIFEST in `objstore-lsm/` and its object cache in `objstore-lsm-cache/`. The
objects themselves are in `objstore/` when the provider is `local` and has no
`path` setting. `storage.wal_dir` moves the WAL of the pebble and objstore
backends.

### The run-mode marker

The first start records the mode in `.qrdb-run-mode`. The write is atomic and
synced. The claim is taken under the lock file `.qrdb-run-mode.lock`, which stays
in the directory.

| Situation | Outcome |
|---|---|
| no marker | the directory is fresh and records the starting mode |
| the marker names the starting mode | the start proceeds |
| the marker names the other mode | `*RunModeMismatchError`, before any store opens |
| the marker cannot be read or holds anything else | `*RunModeMarkerError` |
| the requested mode is not a run mode | `*RunModeInvalidError`, before the directory is created or read |

The error types are in `pkg/server/lifecycle`. An empty mode means `raft`. A
mismatch error names the data directory, the recorded mode and the configured
mode; a marker error names the path. A mode that is not a run mode is never
recorded, so a corrected start claims the directory as usual.

Of two first starts on the same fresh directory, one records its mode under the
lock. The other then reads that marker and is refused if its mode differs.

A directory without a marker is treated as fresh, whatever it contains. That
includes data written by an earlier build that wrote no marker. If such a
directory is started in the other mode than the one that wrote its data, that
start claims it. The node then starts without the keys written earlier, which
remain in the other mode's subdirectories.

### The Raft log of a sealed node

A sealed clustered node writes its Raft log under the system barrier, through
`database.NewRaftWAL`, the code path `qrdbd` uses:

| Posture | Raft log |
|---|---|
| seal disabled | written without encryption |
| sealed | a shared log under the system barrier, plus a log per tenant for `dedicated_wal` databases; with system protection `none` it encrypts once encryption is enabled |

The directory records its format in `<data-dir>/wal/.qrdb-wal-format`. A log is
never converted. A log written without encryption is refused under a sealed node,
and a log written under the barrier is refused with the seal disabled, both with
`*database.RaftWALFormatError`. Start the node with the seal setting the log was
written under. In a cluster of several members you can instead start one replica
from an empty log directory, and it re-syncs from its peers. A single node has
no peer to re-sync from.

## The feature model: three gates, one truth

A feature is available iff all three gates pass. Precedence is
**build tag > run mode > config** — config can only narrow, never enable
something the mode forbids or the binary lacks (those are validation
errors, not silent no-ops).

| Gate | Question | Mechanism |
|---|---|---|
| Build tag | Compiled in? | Tag-gated `init()` → `capabilities.Register` (`qrdb_sql`, `qrdb_mysql`, `qrdb_pgsql`, `qrdb_etcd`, `qrdb_fts`, `qrdb_vector`, `qrdb_ts`) |
| Run mode | Structurally possible? | `mode: standalone \| raft` (implemented in config, daemon, and SDK); raft-only features are not composed in standalone |
| Config | Operator-enabled? | Existing sections plus `enabled` on `mvcc`/`watch`/`lease` to disable even in raft mode (implemented) |

There is deliberately **no `qrdb_raft` build tag**: raft code is always
compiled and the mode selects it at runtime — a tag would bifurcate the
release matrix for no gain.

The effective profile (build tags ∩ mode ∩ config) comes from
`cfg.EffectiveCapabilities()`, narrowed on a raft node to what its `sm_type`
serves. The daemon seals it for the process with `capabilities.Seal`. An
embedded node pins it to itself, because one process may host several nodes.
`admin capabilities` reports it, including a `mode` field. A `false` can
therefore mean not-compiled, mode-gated, or config-disabled. Before sealing,
`Get` reports the compile-time profile, for library embeddings.

## The always-compiled CORE

Excluded from build tags because removing any of these either violates the
security posture or breaks a dependency of everything else:

| Core component | Why it cannot be optional |
|---|---|
| `pkg/capabilities` | The registry every feature reports through |
| KV + batch + collections (`pkg/kv`, `pkg/kvstore`, engine layer) | Baseline data plane; every feature and the IAM stores depend on it |
| Database manager (`pkg/database`, `pkg/dao`) | Nothing opens without it |
| `pkg/config`, logger, `pkg/errors`, `pkg/firstboot` | Process cannot boot or bootstrap without them |
| Storage backends memory/file/pebble (`pkg/storage`) | No storage, no database; seal + IAM ride them |
| Auth: mTLS, RBAC, IAM stores (`pkg/auth`, `pkg/user`, `pkg/role`, `pkg/permission`) | An unauthenticated binary violates the security posture |
| Seal barrier + credentials (`pkg/seal`, `pkg/credentials`) | At-rest protection is non-negotiable; IAM depends on the barrier |
| Audit (`pkg/audit`) | Compliance posture; services emit unconditionally |
| REST + gRPC transports | A server with no transport is unusable; enabled per `protocols.*` |


### Alternatives rejected

- **A `qrdb_raft` build tag.** Rejected explicitly: raft code is always compiled
  and the mode selects it at runtime. A tag would bifurcate the release matrix
  for no gain.
- **Silently degrading raft-only features in standalone.** Rejected: a watch
  that never fires or a lease that never expires is worse than an error. A
  raft-only call in standalone returns a typed error.
- **Config enabling what the mode forbids.** Rejected: precedence is
  **build tag > run mode > config**, and config can only ever narrow. Asking for
  more is a validation error, not a silent no-op.
- **Three modes (embedded, standalone, cluster) as distinct configurations.**
  Rejected as a *mode* axis: embedded is a deployment shape of the same
  standalone composition reached through `sdk/go/node`, not a third mode with
  its own semantics.

## The lean standalone embedding

The always-compiled core above is what the `qrdbd` daemon carries. It is not a
floor under an application that embeds QRDB: no part of the stack may make a
consumer compile a feature it does not use.

The requirement is stated against one embedding shape: a standalone node on
the `file` backend, composed by `sdk/go/node`, reached through the embedded
transport, with an entity DAO on top. An application of that shape compiles
none of:

- the Raft engine (go-quicraft's NodeHost package and its internals; its
  seal, Shamir and other leaf packages are allowed);
- PebbleDB;
- the network API servers (the `pkg/api` subpackages, `pkg/server/...`; the
  `pkg/api` root holds contract types and is allowed);
- clustering (`pkg/cluster/...`);
- vectors (`pkg/vector/...`) and time series (`pkg/timeseries/...`);
- Prometheus metrics, MCP, the chi and gin routers, or the object store.

`sdk/go/examples/leanstandalone` is that shape. The lean-standalone build gate
checks the requirement against the example's import graph.

**Status: not met yet.** The gate is a ratchet: a pass means that the example
gained no forbidden import, not that it has none. `leanStandaloneEdges` in
`test/buildgates/lean_standalone_test.go` lists every import edge by which the
example still reaches a forbidden package. The gate refuses any edge outside
the table. An edge that goes away must also leave the table, so the table only
shrinks.

The gate reads the example's import graph with `go list -deps` under the one
build tag `codec_json`. The test file has no build tag, so `make test` runs it
too. To run the gate alone:

```sh
make check-lean-standalone
```

The remaining edges are packaging rather than behaviour:

- The SDK root's client API names the MCP error-envelope types and the cluster
  and feature-gate types. The SDK transports carry the gRPC and QUIC wire
  types.
- `sdk/go/node` builds both modes and every backend in one package.
- `pkg/service` compiles every feature service, the admin services among
  them, with vectors, time series and Prometheus metrics, and classifies the
  go-quicraft errors a proposal or read returns.
- The engine, state-machine and store packages compile vectors or time series,
  and `pkg/database` keeps its per-database barrier log on PebbleDB.
- The PebbleDB and vector storage packages and the Raft backend are compiled
  by every node.
- The embedded transport names the object-store pool, time series and
  `pkg/api` wire types. The auth and ceremony packages name the sealed-window
  types, and the auth middleware names the chi router.
- The cluster enrolment, cluster seal and replica-forwarding packages name
  cluster types.
- The admin services compose `raftadmin.Host`, which is typed by the
  go-quicraft NodeHost.

Reaching zero is a package split, one feature at a time. Already separate:

- **The SDK root links no server.** Server, sealed-window and gRPC-registration
  names are in `sdk/go/server`; storage, engine and discovery names are in
  their own subpackages. A second gate, over `sdk/go/examples/leanroot`, keeps
  them out of the root.

- **The flat composer is its own package.** `standalone.NewServer`
  (`sdk/go/standalone`) builds a single-node server — storage backend,
  engine, seal barrier, lease sweeper, audit trail — and hands it to the
  embedded transport. The transport package holds only the transport.
- **The index package does not carry PebbleDB.** The index that works on a
  raw `*pebble.DB`, which only the Raft state machine builds, is
  `pkg/index/pebbleindex`. `pkg/index`, which the DAO imports, holds the index
  types and the storage-backed index, and does not import PebbleDB.
- **The node host is two interfaces.** `service.Host` is the data host: the
  proposals, reads, leader lookup and identity the data services use, with no
  go-quicraft engine type in its method set. `raftadmin.Host`
  (`pkg/raftadmin`) is the Raft-admin host: membership, snapshots, shard start
  and stop, leadership transfer, drain and node-host info. `service.AdminHost`
  is both, for the admin, rebalance and lifecycle consumers that drive both.
  `LocalBackend` and the Raft `HostAdapter` implement both.
- **The anonymous-request mark is its own package.** `pkg/auth` and
  `pkg/ceremony` need one thing from the sealed-window contract: whether the
  boot-time sealed-window listener admitted a request without authentication.
  That context mark is `internal/anonreq`, so neither package imports the
  per-transport verb tables in `pkg/api/sealedwindow`. `WithAnonymous` and
  `Anonymous` there set and read the same mark.

## Component boundaries

| Piece | Package | Owner |
|---|---|---|
| Mode selection and validation | `pkg/config` | go-qrdb |
| Standalone composition (`LocalBackend`) | `pkg/backend/local.go` | go-qrdb |
| Canonical composition roots | `pkg/server/lifecycle` (`NewLocalStorage`, `NewLocalEngine`) | go-qrdb |
| Capability registry and sealing | `pkg/capabilities` | go-qrdb |
| Standalone mode option (etcd refusal) | `pkg/server/standalone_gate.go` | go-qrdb |
| Standalone lease-expiry sweeper | `pkg/server/lifecycle` (`StartLocalLeaseExpiry`) | go-qrdb |
| Consensus | — | **go-quicraft** |
| SDK entry points | `sdk/go/node` (`NewStandaloneNode`, `NewClusteredNode`) | go-qrdb |

## What this feature deliberately does not do

- **No third run mode.** Embedded is a deployment shape of standalone.
- **No partial consensus.** A feature that needs the log is composed only in
  raft mode; there is no half-implementation over `LocalBackend`.
- **No runtime mode switching.** The mode is fixed at composition; changing it
  is a restart. The first start records the mode in `<data_dir>/.qrdb-run-mode`
  and a later start in the other mode is refused before any store opens, with
  an error naming both modes
  ([`run_mode.go`](../../pkg/server/lifecycle/run_mode.go), called by qrdbd,
  the SDK node constructors, `standalone.NewServer` and the qrdb embedded
  binding). The two modes keep
  separate stores and no migration exists, so the remedy is to start with the
  recorded mode or use a fresh data directory. A data directory without the
  marker is fresh and records the starting mode. A marker naming the starting
  mode is accepted only after the data directory is synced, so a claim whose
  directory sync failed cannot be lost to a power cut and let the other mode
  start.
