# QRDB Glossary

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

Standard terminology for qrdb. Use these terms exactly — several look
interchangeable but name different layers, and most confusion in configs and
conversation comes from mixing them. The three load-bearing distinctions:

1. **Run mode** — HOW the qrdb process is deployed (embedded / standalone /
   clustered). A topology, not a storage choice.
2. **Storage backend** — WHERE bytes physically live on one node
   (memory / file / pebble / objstore; `storage.backend` selects it for a
   standalone node).
3. **State machine (SM) type** — WHICH Raft state machine applies committed
   log entries on each replica (`raft.sm_type`: pebble / mvcc / memory /
   standard / concurrent / fast / disk / highperf / regular).

"Raft" is none of these three: it is the **replication layer**, selected by
the run mode. When a per-database `backend: raft` appears, it means
"replicate this database through consensus", not a fifth storage
technology.

**The run-mode split:**

- **Standalone** = NO Raft. The whole per-database data plane (KV, batch,
  transactions, MVCC revisions, watch, lease, lock, collections, indexes,
  database management, SQL, timeseries, vector) over any non-raft storage
  backend, plus the always-on security core (mTLS+RBAC IAM, seal barrier,
  audit).
- **Raft** (single- or multi-node) = adds what needs a cluster:
  replication, etcd compatibility, cluster membership/rebalance/shard
  operations.

---

## Run modes (deployment topology)

| Term | Definition |
|---|---|
| **Embedded** | qrdb linked as a Go library inside the host application's process. No daemon, no network transport required. Constructed via `sdk/go/node` (`NewStandaloneNode` / `NewClusteredNode`) or reached in-process through the SDK's embedded transport. |
| **`embedded://` (DSN)** | The SDK's fast in-process KV-only transport: engines wired directly, minimal stack. **No relational/SQL surface** — `CREATE TABLE` fails by design. Use for pure KV embedding. |
| **`node://` (DSN)** | The SDK's full in-process node: the complete service stack (SQL/relational catalog, tenants, seal, IAM) inside the caller's process — **raft-free**: `sdk/go/node.NewStandaloneNode` composes `backend.LocalBackend` (a `service.Host` over an engine, no consensus). `NewClusteredNode` is the raft counterpart. Required for relational/SQL work when embedding. |
| **Standalone** | One process with **no Raft**: services composed over `backend.LocalBackend` + an engine on a local storage backend. Serves the whole per-database data plane (including MVCC, watch, lease and lock) + the security core; does not serve the cluster, backup, rebalance or etcd families, and refuses a `raft` backend with an error that says "requires mode: raft". Implemented in the SDK (`node://`, `NewStandaloneNode`) and the daemon (`mode: standalone` in YAML or `--mode standalone`). |
| **Raft single-node** | One `qrdbd` daemon running a **single-replica Raft group** (quorum of one — see *Single-node Raft* below). The full feature set with a clean scale-out path; MVCC revisions need `raft.sm_type: mvcc`. This is what `configs/qrdb.yaml` describes, and `qrdbd`'s default (`mode: raft`). |
| **Raft clustered** | Three or more `qrdbd` peers forming one Raft group per shard, replicating every write through consensus. Tolerates minority failures (`2f+1` members tolerate `f` failures). |

### Single-node Raft (why a 1-peer config is valid)

Raft commits an entry when a **majority of the replica set** acknowledges
it. For a replica set of one, the majority is one: the node elects itself
leader immediately and every proposal commits with its own vote. So

```yaml
raft:
  replica_id: 1
  peers: "1=127.0.0.1:63001"   # replica set = {1}; quorum = 1
  join: false                  # bootstrap a new group (don't join an existing one)
```

is a complete, valid Raft group. You get the identical write path, log,
snapshot, and recovery semantics as a cluster — which is exactly the point:
a single-node Raft deployment **scales out later** by adding members (`join: true` on
the newcomers) without changing its storage or apply pipeline. What a
single node does NOT give you is fault tolerance: three peers are needed
only to *survive the loss of one node*, not to make Raft function.

Start it:

```bash
qrdbd start --config configs/qrdb.yaml            # Raft single-node
qrdbd start --mode standalone --config configs/qrdb.yaml   # no Raft
```

A data directory belongs to the run mode that first used it. Starting it in
the other mode is refused, and no migration exists: use a fresh data
directory to change the mode.

`--listen` (default `0.0.0.0:63001`) is the Raft bind address. The REST and
admin HTTP port is `--admin-port` (default `63002`).

---

## The storage stack (three distinct layers)

From the wire down:

```
Store engine      (KVEngine | MVCCEngine, pkg/engine) ── operation dispatch
State machine     (raft.sm_type, pkg/store)           ── applies the Raft log
Storage backend   (pkg/storage)                       ── bytes on disk/memory
```

### Storage backend — `storage.backend` (node-level)

The physical key-value store of a standalone node. A Raft node does not open
its store from `storage.backend`: the `pebble` and `mvcc` state machines write
to Pebble, and `disk` and `fast` write to `raft.sm_storage`.

| Value | Meaning |
|---|---|
| `memory` | In-process map. Nothing survives restart. Tests/ephemeral. |
| `file` | One file per key, named by a hash of the key. Low-dependency durability. |
| `pebble` | CockroachDB's Pebble LSM. **The production backend.** Encrypted at rest via the seal barrier's encfs when the barrier is enabled. |
| `objstore` | go-objstore providers (`local` and `memory` always; cloud providers such as `s3` when built with go-objstore's build tag) for object-storage-backed data. |

### State machine type — `raft.sm_type` / `--sm` (per node)

The Raft **state machine** implementation every replica runs to apply
committed entries. Deterministic across replicas by contract.

| Value | Meaning |
|---|---|
| `pebble` | `PebbleStateMachine` — the production on-disk SM (default). |
| `mvcc` | MVCC-capable SM over `MVCCEngine`. **Required for every MVCC feature** (revisions, `--at-revision` reads, watch replay, `kv restore`/PITR-lite, revision compares). |
| `memory`, `standard` | In-memory SM. Fast, volatile; tests. |
| `concurrent` | Concurrent (sharded) in-memory SM. |
| `highperf` | In-memory SM with configurable sharding, for data-plane state. |
| `regular` | `RegularStateMachine`, a serialized in-memory SM that keeps no leases. `qrdbd` refuses to start with it, because cluster membership needs leases. Use `standard`. |
| `fast` | Sharded cache SM writing through to `raft.sm_storage`. |
| `disk` | Synchronous SM over `raft.sm_storage`. |

Every type serves KV, batches, the guarded verbs and transactions.

`raft.sm_backend` further selects a variant when `sm_type` names a logical
engine: `standard`, `concurrent`, `fast`, `disk`. `raft.sm_storage`
selects the storage backend under the storage-generic SMs (`disk`/`fast`):
`pebble` (default), `file`, `memory`.

### Store engine — `pkg/engine` (internal)

The protocol-dispatch/data-operation layer the state machines wrap:
**`KVEngine`** (KV without revisions) and **`MVCCEngine`** (revisioned KV
with history, watch, transactions). The MVCC state machine
(`pkg/store/mvcc.go`) and every standalone node compose `MVCCEngine`, over
every storage backend. `KVEngine` is composed by the `qrdb` desktop
binary's local server when its `storeEngine` is `kv`
(`cmd/qrdb/bindings_server.go`), and by the SDK's `NewEmbeddedKVStore`
(`sdk/go/embedded_kvstore.go`).

A database has no engine setting. Time series, vector and SQL are
build-tag-gated surfaces over the same keyspace; SQL goes through the
relational catalog.

### Per-database backend (per database, distinct from `storage.backend`)

`database create --backend …` accepts `memory | file | pebble | objstore |
raft`. The first four choose node-local physical storage for that database.
**`raft` here selects the replicated data plane** — the database's writes go
through the (shared or dedicated) Raft group rather than a node-local
store. This is the one place "raft" appears in a backend position, and it
names replication, not a storage technology.

---

## Support matrix

**Run mode × feature set:**

| Feature | Standalone (no raft) | Raft (single or cluster) |
|---|---|---|
| KV, batch, collections, indexes, database mgmt | implemented | implemented |
| SQL, timeseries, vector (build-tag gated) | implemented | implemented |
| Auth (mTLS+RBAC IAM), seal barrier, audit | implemented, always-on core | implemented, always-on core |
| MVCC revisions, watch, lease, lock, transactions | implemented | implemented, as far as the state machine serves them (see *State machine × capability*) |
| etcd compatibility | no, requires raft | implemented (qrdb_etcd tag) |
| Cluster membership, rebalance, shard backup | no, requires raft | implemented |

**Raft mode × state machine (`raft.sm_type`)**:

| | `pebble` | `mvcc` | `disk` | `fast` | `memory`/`standard`/`concurrent`/`highperf`/`regular` |
|---|---|---|---|---|---|
| Raft single-node | implemented (default) | implemented | implemented | implemented | implemented² |
| Raft clustered (3+ nodes) | implemented | implemented | implemented | implemented | implemented, volatile¹ ² |

¹ Valid (used in tests), but a restarted replica has no local state and
must be re-fed by snapshot; never production. `raft.sm_storage` selects
the storage backend of the storage-generic SMs (`sm_type: disk`/`fast`):
pebble (default), file (durable: atomic writes + commit journal), or
memory; objstore is a snapshot/backup tier and refused as the hot apply
path.

² Except `regular`, which `qrdbd` refuses at start.

**State machine × capability:**

| Capability | `pebble` | `mvcc` | `disk`/`fast` | `memory`/`standard`/`concurrent`/`highperf`/`regular` |
|---|---|---|---|---|
| Durable across restart | implemented | implemented | implemented (`disk` from its storage; `fast` rebuilt from the Raft log and snapshots) | no |
| Transactions, batches, guarded verbs (value and version compares) | implemented | implemented | implemented | implemented |
| Revision compares | no, refused | implemented | no, refused | no, refused |
| MVCC (revisions, `--at-revision`, watch replay, PITR-lite restore) | no | implemented | no | no |
| Lease | implemented | implemented | implemented | implemented, except `regular` |
| Watch, lock, index, time series | implemented | implemented | no | no |
| SQL / relational (needs `node://` or daemon) | implemented | implemented | implemented | implemented (volatile) |
| Encryption at rest (barrier encfs) | implemented | implemented | implemented, over `pebble` and `file` `sm_storage`; `memory` persists nothing | n/a |

**Standalone × storage backend (`storage.backend`):** a standalone node opens
all four backends; production is `pebble`, `memory` is for tests, `file` for
low-dependency dev flows, `objstore` where object storage is explicitly
wanted.

---

## Replication & cluster terms

| Term | Definition |
|---|---|
| **Raft group / shard** | One consensus group with its own log and leader. The **system shard** (`shard_id: 1`) carries cluster metadata, IAM, and shared data. IsolationRaft tenants get one dedicated shard per database on the shared host. |
| **Replica** | One member of a Raft group on one node (`replica_id`). |
| **Voter / Observer / Witness** | Voter: counts toward quorum. Observer (non-voting learner): receives the log, no vote — how scale-up admits new replicas before promotion. Witness: votes but keeps no state machine. Local role must agree with the replicated membership. |
| **Quorum** | Majority of the voting set. 1 of 1, 2 of 3, 3 of 5. |
| **`join`** | `false`: bootstrap a new group from the `peers` map. `true`: join an existing group as a fresh replica (snapshot-fed). Never restart an existing replica with `join: true`. |
| **Leader forwarding** | A follower's Raft layer forwards writes and ReadIndex requests to the leader, whichever transport the client used. The REST server also proxies a write refused as not-leader to the leader's REST server. |
| **ReadIndex / lease read** | Linearizable read paths; `lease_read: true` serves reads from a valid leadership lease without a heartbeat round-trip (requires `check_quorum`). The lease runs on the leader's monotonic clock and stays linearizable while replica clock rates differ by under 1 %; near or after expiry the read takes the heartbeat round. |
| **RF (replication factor)** | Replica count for a dedicated-raft database (`--replicas`). RF=1 is a valid single-replica group, scaled up later via observer → voter promotion. |

## Tenancy & isolation

| Term | Definition |
|---|---|
| **Isolation type** (per tenant) | `prefix`: logical key-prefix isolation in the shared store. `barrier`: dedicated per-tenant seal barrier (own DEK) over pooled storage. `volume`: dedicated on-disk DataRoot + barrier, single-node host. `raft` (**IsolationRaft**): dedicated Raft group per database on the shared host, with a DataRoot from a volume pool, tenant-DEK-encrypted. |
| **Tenant barrier** | A per-tenant seal barrier: own root key/DEK, sealed/unsealed independently of the system barrier. *Self-managed*: tenant admin initializes/unseals (starts sealed). *System-managed* (`barrier_auto_unseal`): DEK wrapped by the system barrier, auto-unseals. |
| **Sealed window** | The state where a barrier (system or tenant) is sealed: data fails closed; only the seal/unseal/status bootstrap surface is reachable. |
| **Two-plane authz** | Service RBAC (control plane) and SQL privileges (data plane) are separate by design and govern disjoint resources. |

## Seal / crypto (summary)

| Term | Definition |
|---|---|
| **Barrier** | The encryption boundary: wraps storage so all data at rest is encrypted under a DEK derived from a root key. |
| **Seal strategy** | How the root key is protected: `none`, `passphrase`, `shamir` (M-of-N officer shares), or hardware strategies injected by go-xkms. |
| **Epoch** | A DEK generation. Rotating the DEK advances the epoch; a rekey, which gives the holders new shares, does not. |
| **DEK / root key** | Data-encryption key derived (HKDF) from the root key; the root key is what a strategy seals/unseals. |

---

*When a doc or config seems to contradict this glossary, the code wins —
then fix whichever document is wrong.*
