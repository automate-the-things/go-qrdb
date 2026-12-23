# Run Modes & Feature Model (Requirements)

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

<!--
Copyright 2026 Jeremy Hahn
Licensed under the Apache License, Version 2.0
-->

This document is the requirements statement for qrdb's run modes and feature
composition. Terminology: [GLOSSARY.md](GLOSSARY.md).

## Starting a node in each mode

`qrdbd start --mode` takes `raft` (the default) or `standalone`. Other flags
keep their defaults unless set: Raft binds `0.0.0.0:63001` (`--listen`), peers
dial `127.0.0.1:63001` (`--raft-address`), REST and admin HTTP is on `63002`
(`--admin-port`) and gRPC on `63003` (`--grpc-port`).

```bash
# Raft mode, one replica (quorum of one).
qrdbd start --data-dir ./data/node1 \
  --tls-ca-file ca.pem --tls-cert-file node1.pem --tls-key-file node1-key.pem

# Standalone mode, no consensus layer.
qrdbd start --mode standalone --data-dir ./data/solo \
  --tls-ca-file ca.pem --tls-cert-file solo.pem --tls-key-file solo-key.pem
```

Certificate generation and `qrdb init` are in
[firstboot/user.md](firstboot/user.md#walkthrough-one-node-from-your-own-certificates), and the three-node cluster commands in
[clustering/user.md](clustering/user.md#start-a-three-node-cluster-with-static-peers). A data directory keeps the mode of its first
start (see [Changing the mode of an existing data
directory](#changing-the-mode-of-an-existing-data-directory)).

## The two run modes

### Standalone — no Raft

One qrdb process, no consensus layer. Services are composed over
`backend.LocalBackend` (`pkg/backend/local.go`) — a `service.Host`
implementation that applies commands directly to an engine on a local
storage backend — so the entire service/transport stack above it is
identical to raft mode.

Serves **standard database operations**:

- KV (get/put/delete/range/scan), batch, secondary indexes
- **Transactions / compare-and-swap** (`PutIfAbsent`, `CompareAndSwap`,
  `CompareAndDelete`, and the general transaction API)
- MVCC revisions, watch, lease and lock (MVCC-capable engine)
- Collections and entity CRUD
- Database management (create/list/delete; engines kv, timeseries, vector)
- SQL (build-tag gated, `qrdb_sql`)
- Timeseries and vector (build-tag gated)

Plus the **always-on security core** (below). What needs a cluster — etcd
compatibility, cluster membership, rebalance, shard backup/restore — is
refused with a typed error whose text names the remedy: `requires mode: raft`.
[run-modes/architecture.md](run-modes/architecture.md) has the design.
[run-modes/benchmark.md](run-modes/benchmark.md) measures standalone against
a one-replica raft group on the same binary, flags and disk.

Standalone is served by the SDK (`node://` /
`sdk/go/node.NewStandaloneNode`; the flat `embedded://` driver is the
key-value-only form) and the daemon (`mode: standalone` in YAML or
`--mode standalone`). The node and daemon roots share one canonical
composition (`lifecycle.NewLocalStorage`/`NewLocalEngine` →
`backend.LocalBackend`).

### Raft — single- or multi-node

The QuicRaft consensus layer. A single-node deployment is a one-replica
group (quorum of one) with the identical write path as a cluster and a
clean scale-out path. Adds every cluster-shaped feature: etcd compatibility
(`qrdb_etcd`), cluster membership/topology, rebalance, shard backup/restore
and IsolationRaft tenancy.

`raft.sm_storage` selects the storage backend the storage-generic state
machines (`sm_type: disk` or `fast`) compose: `pebble` (default), `file`,
or `memory`. The file backend is durable: atomic temp-file+rename+fsync
writes and an all-or-nothing commit journal replayed at open (`pkg/storage/file/journal.go`), plus the
`storage.Syncer` seam. Objstore is a snapshot/backup tier and is refused
as a hot apply path with a pointed validation error. The pebble-native
state machines (`pebble`, `mvcc`) carry their own dedicated Pebble store
and reject a non-pebble `sm_storage`.

## The feature model: three gates, one truth

A feature is available iff all three gates pass. Precedence is
**build tag > run mode > config** — config can only narrow, never enable
something the mode forbids or the binary lacks (those are validation
errors, not silent no-ops).

| Gate | Question | Mechanism |
|---|---|---|
| Build tag | Compiled in? | Tag-gated `init()` → `capabilities.Register` (`qrdb_sql`, `qrdb_mysql`, `qrdb_pgsql`, `qrdb_etcd`, `qrdb_fts`, `qrdb_vector`, `qrdb_ts`) |
| Run mode | Structurally possible? | `mode: standalone \| raft` (config, daemon and SDK); raft-only features are not composed in standalone |
| Config | Operator-enabled? | Feature sections plus `enabled` on `mvcc`/`watch`/`lease`, which disables each in either mode |

There is deliberately **no `qrdb_raft` build tag**: raft code is always
compiled and the mode selects it at runtime — a tag would bifurcate the
release matrix for no gain.

`pkg/capabilities` is the single runtime truth: at boot the composition root
seals the effective profile (build tags ∩ mode ∩ config) via
`capabilities.Seal(cfg.EffectiveCapabilities())`, and
`qrdb admin capabilities` reports it faithfully, including a `mode` field. A
`false` can therefore mean not-compiled, mode-gated, or config-disabled.
Before sealing, `Get` returns the compile-time profile (raft mode, every core
feature, tag-gated features as registered) for library embeddings.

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

## Configuration

```yaml
mode: raft   # "standalone" | "raft"; absent = raft
```

- `mode: standalone` + `raft.join` or a multi-member `raft.peers` list →
  validation error: `requires mode: raft (a standalone node has no cluster to
  join)`. `mvcc`/`watch`/`lease.enabled` are valid in both modes.
  Transactions have no config gate: they are a standard database operation in
  both modes. Standalone skips the raft identity requirements (only
  `raft.data_dir` stays mandatory). Etcd is enabled per-database at runtime,
  so its mode gate lives at service composition.
- A data directory keeps the mode of its first start, recorded in
  `<data_dir>/.qrdb-run-mode`; a start in the other mode is refused before any
  store opens, naming both modes, because the modes keep separate stores and
  no migration exists: start with the recorded mode or use a fresh data
  directory. A directory without the marker is fresh and records the starting
  mode ([`run_mode.go`](../pkg/server/lifecycle/run_mode.go)).
- Enabling a wire protocol whose build tag is absent → boot-time error
  naming the tag (`Config.ValidateCapabilities`, called by composition
  roots — a separate gate so pure-config validation stays
  build-independent).
- The daemon serves `mode: standalone` natively: the cluster-shaped endpoint
  families answer REST 501 / gRPC and QUIC Unimplemented with the
  `requires mode: raft` hint on every transport, and the data-plane
  families — transactions, MVCC, watch, lease, lock — are wired in **both**
  modes.

## Transactions in both modes

The transaction / compare-and-swap family is served in **every** run mode.
Consensus is what makes a compare-and-swap linearizable across *replicas*; a
standalone node is engine-direct and single-process and has none, so it
offers the guarantee outright. The SDK node's `buildEmbeddedOpts`
(`sdk/go/node/node.go`) wires `embedded.WithTransactionService`
unconditionally.

**One engine on every backend.** `lifecycle.NewLocalEngine`
(`pkg/server/lifecycle/local.go`) composes the MVCC engine
(`engine.NewMVCCEngine`) over every local backend: memory, file, pebble and
objstore. Transactions are served on all four.

**Consumer-side fallbacks are not permitted.** A consumer must not
substitute a process-local lock or any other consistency mechanism when a
compare-and-swap is unavailable; it fails closed and reports.

## Watch, lease, lock and MVCC in both modes

A standalone node serves the MVCC, watch, lease and lock families with the
same API, semantics and errors as raft mode, on every transport: the
semantics a single process can give are raft mode's with one replica. They
are composed over the same engine, lessor and watch hub as raft mode's MVCC
state machine, and the standalone node runs the lease-expiry sweeper itself.
Leases are durable in both modes, so a lock survives a restart. Every local
backend serves these families. The normative contract is
[run-modes/](run-modes/).

## Changing the mode of an existing data directory

The mode is read at start; changing it is a restart. The two modes keep their
data in different subdirectories of the data directory:

- Standalone (`lifecycle.NewLocalStorage`, `pkg/server/lifecycle/local.go`)
  opens `pebble/` (pebble backend), `file/` (file backend) or the objstore
  backend's directories: `objstore/` (the `local` provider bucket, with no
  `path` setting), `objstore-lsm/` (its WAL and MANIFEST) and
  `objstore-lsm-cache/` (its object cache); the memory backend opens nothing.
- Raft (`buildHostConfig`, `cmd/qrdbd/start.go`) opens `wal/` and
  `nodehost/`.

No migration exists between the two layouts, so a data directory keeps the
mode of its first start. The run-mode guard (`lifecycle.ClaimRunMode`,
`pkg/server/lifecycle/run_mode.go`) runs before anything is opened in the
data directory (`cmd/qrdbd/start.go`; the SDK node constructors and the
qrdb embedded binding call it the same way in both modes):

- A start in the other mode is refused. The daemon prints a
  `RunModeMismatchError` naming the data directory, the recorded mode and the
  configured mode. A marker that cannot be read, or that records neither
  `standalone` nor `raft`, is refused with a `RunModeMarkerError` naming the
  marker path.
- An unknown `mode` (for example `--mode rafft`) is refused with a
  `RunModeInvalidError` before the data directory is created, read or
  written, so no marker records it and a corrected start claims the
  directory as usual.
- Two first starts on the same fresh directory claim it under an exclusive
  lock on `<data_dir>/.qrdb-run-mode.lock`: one records its mode, and the
  other then reads that marker and is refused if its mode differs.

The remedy for a refused start is to start in the recorded mode, or to give
the node a fresh data directory for the other mode; there is no in-place
conversion.

A data directory without a marker is treated as fresh, whatever it
contains: the first start records its mode. This includes a directory holding
data written by an earlier build that wrote no marker. If such a directory is
started in the other mode than the one that wrote its data, that start claims
it and the node starts without the keys written earlier, which remain in the
other mode's subdirectories.
