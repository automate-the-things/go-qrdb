# Key-Value Store — Architecture

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-10-26
> Conflicts with this document are defects. Fix them here first.

## Problem

Every project in the stack needs durable, consistent key storage that behaves
identically whether it is linked in-process, talked to over a socket, or spread
across a Raft cluster. Anything less means each consumer builds its own
persistence layer and the consistency story fragments.

## Shape chosen

A three-layer store, with each layer replaceable independently, behind the
transports that admit requests to it:

```
        transport handler             authenticate, resolve tenant and database,
              |                       authorize (RBAC: kv:get, kv:range, ...)
              v
        service.KVServicer            request semantics,
              |                       consistency selection, scope resolution
              v
        state machine                 raft.sm_type (--sm) in raft mode,
              |                       the MVCC engine on a standalone node
              v
        storage backend               chosen as described below
```

The state machine decides *what history is kept*; the storage backend decides
*where bytes land*. A standalone node runs the MVCC engine over the engine named
by `storage.backend` (`pebble`, `file`, `memory` or `objstore`). In raft mode
`raft.sm_type` names the state machine: `pebble`, the default, and `mvcc` carry
their own Pebble store, and `disk` and `fast` take theirs from
`raft.sm_storage` (`pebble`, `file` or `memory`). See
[engineering.md](engineering.md#configuration).

### Alternatives rejected

- **One monolithic engine with a durability flag.** Rejected: revision history
  and byte placement have genuinely different lifetimes. Compaction policy
  belongs to the state machine; fsync policy belongs to the backend. Fusing
  them would make every new backend re-implement MVCC.
- **MVCC on every shared shard.** Rejected: revision history costs storage and compaction
  work that the majority of consumers (config keys, service registries, lock
  metadata) never read. `raft.sm_type: pebble` is the default precisely because
  most callers never ask for an as-of read.
- **etcd's revision model wholesale.** Partially adopted — the revision,
  create-revision, mod-revision triple is deliberately etcd-shaped so the etcd
  compatibility surface (see [../etcd-compatibility/](../etcd-compatibility/))
  is a translation rather than an emulation. Not adopted: etcd's single global
  keyspace, because this store is multi-tenant and multi-database from the
  bottom up.

## Component boundaries

| Piece | Package | Owner |
|---|---|---|
| Permission decision (RBAC), per transport | `pkg/api/rest`, `pkg/api/grpc` (Unix too), `pkg/api/quic`, `pkg/api/mcp`, `sdk/go/transport/embedded` | go-qrdb |
| Request semantics, scope | `pkg/service` | go-qrdb |
| KV types | `pkg/kv` | go-qrdb |
| MVCC engine, revision encoding, compaction | `pkg/mvcc` | go-qrdb |
| Storage engines (file / memory / pebble / objstore) | `pkg/storage` | go-qrdb |
| Consistency levels and read routing | `pkg/consistency`, `pkg/routing` | go-qrdb |
| Write durability modes | `pkg/writemode` | go-qrdb (re-exports go-quicraft's) |
| Raft replication, log, snapshots | — | **go-quicraft**; qrdb implements its state-machine interface |
| Object-storage backends | — | **go-objstore**; reached via `pkg/storage/objstore` |
| SDK surface | `sdk/go` (`Client.KV()`, `Client.MVCC()`) | go-qrdb |

## Data flow

A write, clustered:

1. Client calls `KV().Put` on any of the six transports.
2. The transport handler resolves tenant (from the authenticated mTLS
   identity) and database (from the `X-QRDB-Database` header or its per-transport
   equivalent).
3. The transport's authorize step asks the RBAC PDP for the operation's
   permission -- `kv:put` here. A caller without it is refused with the
   transport's typed denial (403 / `PERMISSION_DENIED`) and the service is never
   reached; only then is the per-(tenant, database) servicer looked up in
   `service.Registry`. The service layer makes no permission decision.
4. The servicer encodes a proposal and submits it to go-quicraft.
5. Raft replicates it; on commit each replica applies it to its state machine.
6. The state machine writes through to the storage backend. The write mode
   (`sync`, `wal_durable`, `batched`) does not change these steps: every mode
   takes the same proposal path. See
   [engineering.md](engineering.md#write-durability--pkgwritemode).
7. When the barrier is engaged, values are encrypted with the tenant DEK before
   they reach the backend — see [../barrier-seal/](../barrier-seal/).

A read takes the same first three steps -- authorized as `kv:get`, `kv:list`
or `kv:range` by what it returns, so a caller lacking the permission gets the
typed denial and never an empty result -- then diverges on consistency level:
`Strong` and `Linearizable` (the default) use the ReadIndex
protocol, `LeaseRead` serves from the leader's local state under a valid monotonic lease
(still linearizable; the same ReadIndex call, answered without a heartbeat
round while the lease holds), `FollowerRead` waits for the replica to apply the
commit index it knows, and `Eventual` reads any replica's local state.

Embedded mode collapses steps 1–2 into a Go call -- the embedded transport
still runs step 3 against its own operation-to-permission map -- and, in
single-node configuration, steps 4–5 into a direct apply.

## Trust boundaries

- **Tenant partitioning is keyspace-level and enforced server side.** The
  tenant is taken from the authenticated identity, never from a client-supplied
  field. See [../multi-tenancy/](../multi-tenancy/).
- **Values may be barrier-encrypted at rest.** A sealed barrier fails reads and
  writes closed rather than serving ciphertext or plaintext.
- **The internal namespace is hidden from enumeration and from restore.**
  `service.IsInternalKey` is the single predicate; the reserved prefixes are
  `__sys:`, `__tbl:`, `__idx:`, `__seq:`, `__tblgen:`, `__reclaim:job/`,
  `__reclaim:index/`, `ts:`, `idx:metric:`, `idx:tag:`, `retention:` and
  `__vec:`. A bulk `List`/`Scan` is filtered
  and a restore that names one is refused outright.
- **The guard is read-side only, deliberately.** There is no write refusal on
  reserved prefixes, because every internal subsystem — RBAC, tenants,
  collections, credentials, auth factors, the relational layer — writes its own
  records through the same `KVServicer` a write guard would have to refuse. The
  write path is governed by authorization, which is where a per-principal
  decision belongs. The reasoning is recorded in full at
  `pkg/service/internal_keys.go`; do not "tighten" it into a write guard
  without re-reading it.

## The guarded write plane

Three verbs — `PutIfAbsent`, `CompareAndDelete`, `CompareAndSwap` — evaluate
their condition **inside the state machine** rather than in the caller. They
exist because the naive shape a consumer reaches for, read → decide → write, is
not a conditional write: two callers read the same value, both decide, and both
write, and the second silently discards the first. Under a distributed lock
that is two holders.

Because the condition travels with the write in one proposal, replicas cannot
diverge on it and two proposers cannot both win. That property is the entire
product, and it is why the verbs may never be emulated at a transport boundary:
a client-side `Get` followed by a `Put` returns the same booleans and arbitrates
nothing, and it does so across a network round trip that makes the window
larger, not smaller.

The transport surface is therefore a **capability sub-interface**,
`transport.GuardedKVClient`, separate from `KVClient` and detected by type
assertion. A transport gets the assertion only once its wire contract carries
the verbs; until then `client.(GuardedKVClient)` correctly reports false and a
consumer knows to look elsewhere. Answering the assertion without the atomicity
would be worse than refusing it — the consumer would build a lock on top of
something that never decided anything. Every transport the SDK ships
carries them: embedded, gRPC, unix, QUIC, REST and MCP.

### A database with its own store arbitrates too

The paragraphs above describe the Raft plane, where the condition travels with
the write in one proposal. A database with its own store — `memory`, `file` or
`pebble`, with or without a per-database barrier over it — has no proposal and
no replicas, so it arbitrates a different way: the read and the write are one
critical section on the backend, and **every** write on that backend enters the
same one, unguarded `Put`, `Delete` and `Batch` included. For a single-process
engine that is the whole of the problem, because there is no second process to
race with.

Both mechanisms deliver the same contract, which is what lets the verbs be
described once: exactly one caller is told it stored, swapped or deleted. What
differs is only what the contract has to survive — replica divergence on one
path, an interleaved local writer on the other.

The one backend that still refuses is the **remote proxy**, whose wire protocol
does not carry the verbs. It does not implement `database.AtomicBackend`, so a
guarded verb fails closed with `kvstore.ErrAtomicWriteUnsupported` rather than
reading and then writing, for the reason the transport assertion exists: a
`Get` followed by a `Put` returns the same booleans and arbitrates nothing.

A state machine with no handler for a guarded opcode **refuses and keeps
serving**. The refusal is typed all the way to the caller
(`transport.CapabilityUnsupportedError`) so a consumer can fall back to a
different verb rather than retry something that can never succeed, and the
refusal must not cost the shard its circuit breaker — an unimplemented verb
that killed the group would take every later proposal with it, including plain
`Put`. Both properties are asserted per engine, per mode and per transport by
the conformance matrix in `sdk/go/conformance`.

## MVCC compaction is per database

Compaction discards a database's revision history up to a revision. It acts on
**one database's keyspace and nothing else**, and only the tenant that owns the
database can ask for it.

The reason is the shared shard. Every prefix-isolated tenant's databases live
in one MVCC store, whose revision counter is store-global. A compaction that
discarded every key's history below a revision would destroy the time-travel history of every tenant on the store,
whoever asked for it. There is no tenant for whom that is acceptable, the
platform operator included: no one compacts another tenant's history.

So the store keeps a **compaction floor per keyspace prefix** instead of one
floor for the whole store:

```
compact(prefix "acme/app/", revision 900)
  deletes every data entry under "acme/app/" older than 900,
          except each key's newest entry at or below 900 (its state at 900)
  deletes the change-log entries of those keys at or below 900
  records floor["acme/app/"] = 900

GetAtRevision("acme/app/k", 850)  -> compacted   (floor of "acme/app/" is 900)
GetAtRevision("beta/app/k", 850)  -> served      (no floor for "beta/app/")
```

- **The prefix is the resolver's, never the caller's.** A request names no
  prefix. It resolves (tenant, database) through the service registry exactly as
  a read or write does, and the database's namespaced view supplies its own
  `<tenant>/<database>/` prefix. A raft-isolated tenant's database is its own
  shard, so its view's prefix is empty and the floor covers that shard alone.
- **A read is checked against the floors its keys fall under.** A point read
  checks the floor of every prefix of its key; a range or watch checks every
  floor whose keyspace it overlaps. On the shared shard those are the
  database's own floor, so one tenant's compaction is invisible to another's
  reads, watches and restores.
- **Revisions remain store-global.** Compacting to revision `r` means "this
  database's history before the store's revision `r`", the same number a
  `CurrentRevision` or a watch reports. Retention by revision counts the
  store's revisions, every tenant's writes included.
- **There is no store-global compaction.** The raw service refuses `Compact`
  with `service.CompactScopeRequiredError`; only a database's namespaced view
  can compact, and only its own prefix.
- **The node keyspace is the platform's.** Keys outside every database
  namespace -- the node's internal `__sys:` records and the system tenant's
  raw keyspace (the unscoped embedded client's keys) -- belong to no tenant
  database. They are compacted only by the platform's own policy, off by
  default, set by the platform-only verb `SetNodeCompaction`
  (`admin:node_compaction`, `ScopeCross`: the system tenant alone) on every
  transport and kept, like a database's, as a replicated record in the shared
  store (engineering.md "Node-keyspace compaction"). That compaction skips
  every key with a database namespace by construction.
- **Nothing compacts unless the owner asked.** Compaction runs on an explicit
  `Compact` request from the owning tenant, or on the database's own
  scheduled-compaction policy, which is off unless that tenant configured one
  (engineering.md "Scheduled compaction"). There is no node-wide retention
  setting.
- **A schedule is the database's, not a node's.** The policy and the samples
  a period policy targets from are one reserved record in the database's own
  store (`pkg/compaction`, beside the durable lease table), written only
  through the log. Every replica holds it, a snapshot or backup carries it,
  and only the leader of the database's group runs it -- so a leader change
  continues the schedule, retention clock included, and nothing about it is
  lost with a node. No node-local copy exists: not the catalog, not a file.

The commands that carry it are the Raft opcodes -- `OpMVCCCompactPrefix`
(14) and `OpCompactionState` (16) -- emitted only once the cluster feature
gate reports that every replica of the group applies them
(`featuregate.PrefixCompaction` in `pkg/cluster/featuregate`). A replica that did not would refuse the
entry while its peers applied it.

### Alternatives rejected

- **Reserve compaction to the system tenant.** Rejected:
  the system tenant compacting the shared store still destroys every tenant's
  history, which is a cross-tenant act no role may perform.
- **A revision counter per database.** Rejected: revisions are the shard's
  Raft-ordered sequence, and the etcd surface, watch cursors and restore all
  speak in it. A per-prefix floor confines compaction without inventing a
  second clock.

## What this feature deliberately does not do

- **No cluster rewind.** `kv restore` is a logical undo that writes forward
  (see engineering.md); committed Raft history is never discarded. Restoring a
  whole cluster to a point in time is [../backup-restore/](../backup-restore/)'s job.
- **No secondary indexing.** That is [../secondary-indexes/](../secondary-indexes/).
- **No cross-key atomicity beyond a single request.** Multi-key atomicity is
  [../transactions/](../transactions/).
- **No hardware key custody.** The barrier defines the seam; hardware arrives by
  composition from go-xkms through go-quicbaas.

## Companion documents

- [../01-architecture.md](../01-architecture.md) — the system architecture overview: layers, request path, state machines.
- [engineering.md](engineering.md#consistency-levels--pkgconsistency) — consistency levels, linearizable and lease reads, routing.
