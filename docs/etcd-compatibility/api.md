# etcd Compatibility — API

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

This feature is **not** one of the six qrdb transports. It is a separate,
per-database gRPC listener speaking upstream etcd's own v3 API
(`etcdserverpb`), on its own port. A client that speaks etcd speaks to it
unchanged.

## Endpoint

| Property | Value |
|---|---|
| Protocol | etcd v3 gRPC (`etcdserverpb`) |
| Scope | **one listener per database** with `etcd.enabled: true` |
| Listen address | `databases[].etcd.listen_addr`, required when enabled (no daemon default; `qrdb database create --etcd` defaults it to `localhost:2379`) |
| Backend | `raft` only; enabling etcd on any other backend is refused (`database.EtcdRequiresRaftBackendError`) |
| Advertised URLs | `databases[].etcd.advertise_client_urls`; recorded with the database, not used by the listener |
| Authentication | **mTLS only**, per RPC, through the node's authenticator chain; the caller must belong to the database's owning tenant; the system tenant is no exception (there is no cross-tenant database access) |
| Build tag | `qrdb_etcd` |

The listener refuses to start without TLS and the node's authentication
(`etcd.AuthRequiredError`), without a database catalog and service registry to
confine it (`etcd.ScopeUnavailableError`), on a standalone node
(`service.CapabilityUnsupportedError`), on a database with no transaction
service (`service.CapabilityUnsupportedError`: every put and delete takes its
answer from one transaction entry), or when the shard's state machine keeps
no MVCC revision history (`etcd.RevisionHistoryRequiredError`; set
`raft.sm_type: mvcc`).

## RPC coverage

| etcd service | RPC | Backed by | Permission |
|---|---|---|---|
| `KV` | `Range` | one `MVCCKVService.Range` read (`RangeWithConsistency` at eventual consistency, the local replica, when `serializable`); `count`, `more`, sort, limit, `keys_only`, `count_only` and the revision bounds are answered from that read, as etcd does. With a limit, only the values of the keys answered are loaded, except when sorting by value | `kv:range` |
| `KV` | `RangeStream` | — | `kv:range`; answers `UNIMPLEMENTED`, so a client pages with `Range` |
| `KV` | `Put` | a one-put `TransactionService.Execute`, whose entry answers `prev_kv`. With `ignore_value` or `ignore_lease`, the key is read first and the put is guarded by a compare that its mod revision is unchanged, tried up to 16 times. | `kv:put` |
| `KV` | `DeleteRange` | a one-delete `TransactionService.Execute`: every key of the range in one entry at one revision, with `deleted` and `prev_kvs` from that entry; a range never removes a SQLite key (it deletes the parts of the range outside the SQLite key space, and refuses a range wholly inside it) | `kv:delete` |
| `KV` | `Txn` | one `TransactionService.Execute`: the state machine evaluates every compare and applies the chosen branch at one revision. A compare on an absent key reads its version, create and mod revision as 0, and a value compare on it fails, as etcd's does. A compare with a range end holds when every key of the range satisfies it; an empty range compares as one absent key. Nested transactions, up to 31 levels, are evaluated in the same operation, and range ops with sort, limit and revision bounds are served. A compare on a lease, a range op at a past revision and a put with `ignore_value` or `ignore_lease` answer `Unimplemented` | `transaction:execute` |
| `KV` | `Compact` | `MVCCKVService.Compact` (this database only) | `mvcc:compact` |
| `Watch` | `Watch` | `WatchService.Watch` for one key, `WatchPrefix` narrowed to the range otherwise ([Watch](#watch)) | `watch:watch_prefix` |
| `Lease` | `LeaseGrant` | `LeaseService.Grant` | `lease:grant` |
| `Lease` | `LeaseRevoke` | `LeaseService.Revoke`; revoking a lease that does not exist succeeds, where etcd answers `NOT_FOUND` | `lease:revoke` |
| `Lease` | `LeaseKeepAlive` | `LeaseService.KeepAlive` | `lease:keepalive` |
| `Lease` | `LeaseTimeToLive` | `LeaseService.TimeToLive` | `lease:ttl` |
| `Lease` | `LeaseLeases` | `LeaseService.Leases` | `lease:list` |
| `Cluster` | `MemberList` | the members of the Raft group that serves the database, from `AdminService.Status`: replica ID, and the node address as name, peer URL and client URL | `admin:peers` |
| `Maintenance` | `Status` | the same group's leader, term, applied index and learner flag, from `AdminService.Status`; version `3.5.13`; size as the bytes of the database's live keys and values | `admin:status` |
| `Maintenance` | `Alarm` | — | `admin:status`; returns no alarms |
| every other RPC — `Auth.*`, member changes, `Defragment`, `Snapshot`, `Hash`, `HashKV`, `MoveLeader`, `Downgrade` | | — | **refused** with `PERMISSION_DENIED` (`etcd.MethodNotAllowedError`) before any handler runs |

A long range read pages with `Range` and `RangeRequest.limit`, continuing from
the last key returned; `more` says the limit cut the answer short and `count`
is every key in the range at the header's revision.

A key and `range_end` address the keys they do in etcd: a `range_end` of one
0x00 byte is every key from the key on.

### Transaction limits

| Limit | Answer |
|---|---|
| more than 128 compares, or 128 operations in a branch | `ErrGRPCTooManyOps` |
| a branch, its nested transactions included, that puts one key twice or puts a key it also deletes | `ErrGRPCDuplicateKey` |
| nested more than 31 levels deep | `INVALID_ARGUMENT` |
| a request message over 4 MiB, gRPC's default, on any RPC | `RESOURCE_EXHAUSTED`, before the call is served |
| larger than one Raft entry (8 MiB less 64 KiB) | `ErrGRPCRequestTooLarge` |
| a read result too large to answer | `RESOURCE_EXHAUSTED` |

### Watch

- `start_revision`, `range_end`, `prev_kv`, `filters`, `fragment` and
  `progress_notify` are honoured. A fragment is at most 1.5 MiB; a progress
  notification is sent every 10 minutes. A `ProgressRequest` is answered with
  the current revision.
- `Created` and `Canceled` responses carry the current revision. Watch IDs the
  listener assigns start at 1.
- A start revision that is compacted is created, then cancelled with
  `CompactRevision` set.
- An empty key, a `range_end` not above the key, a watch ID already in use, or
  any other refusal is answered `Created` and `Canceled` with watch ID `-1` and
  the reason.
- A client that requires a leader has its stream ended with `ErrGRPCNoLeader`
  when the group has none.
- A watch is cancelled when the store recovers from a snapshot; the client
  watches again.

### Leases

`LeaseKeepAlive` on a missing lease answers TTL 0 and keeps the stream open.
`LeaseTimeToLive` lists the attached keys when `keys` is set, answers TTL -1 for
a missing lease, and is `UNAVAILABLE` on a replica that is not the leader.

## Key namespacing

The listener is **confined to its database**. Its MVCC, transaction, watch and
lease services are resolved through the same per-(tenant, database) service
registry every other transport uses, for the tenant that owns the database. On
the shared shard that is the `<owner-tenant>/<database>/` namespace: the prefix
is added on write and stripped on read, and a range can never leave it.

```bash
# etcd enabled on database "k8s" owned by tenant "acme-corp"
etcdctl put /registry/pods/default/nginx '{"kind":"Pod",...}'
# Stored as: acme-corp/k8s//registry/pods/default/nginx
etcdctl get "" --from-key
# Returns only keys of acme-corp/k8s, prefix stripped
```

A volume- or raft-isolated tenant's database is served from the tenant's own
store exactly as on every other transport. A database that is sealed, dropped
or whose tenant barrier is sealed is refused on the next request: the listener
re-resolves the database on every RPC.

## Per-database isolation

Each etcd listener serves exactly one database, and a client can neither see nor
change another database's keys, watches or leases through it. Revisions are
those of the store serving the database — store-global on the shared shard, and
per group for a raft-isolated tenant — so they do not start at 1 per database
on the shared shard.

## Kubernetes

`kube-apiserver` as a client of this listener is the goal of the SPEC rows
etcd-txn, etcd-range-delete, etcd-watch, etcd-status and
etcd-kubernetes-conformance ([SPEC.md](../SPEC.md)). It is supported once
etcd-kubernetes-conformance passes; until then `kube-apiserver` is not a
supported client, and no test runs it against the listener.

What is tested now is the RPC mapping above: by unit tests, and by integration
tests that drive a running daemon with the upstream etcd client (`clientv3`):
KV, `Txn`, `Watch`, leases, `Compact`, `MemberList` and `Status`. Most of those
run on one node. On a three-node cluster, through one node's listener,
they cover:

- the API server's compaction cycle: several clients race a compare-and-swap on
  the version of one key, exactly one wins and calls `Compact`, and the
  compacted-revision and future-revision errors follow;
- the leader `Maintenance.Status` reports after a leadership transfer;
- KV and lease calls while the leader changes: each succeeds or answers
  `UNAVAILABLE`.

**Requirements for any etcd client:**

- The database needs `etcd.enabled: true`, a `listen_addr` and `backend: raft`.
- The node must run in mode `raft`: the etcd listener is a raft-only surface (`capabilities.Etcd`), and a standalone node's listener refuses to start (`service.CapabilityUnsupportedError`, "requires mode: raft").
- `raft.sm_type` must be `mvcc` (the etcd API needs revisions, watches, leases and transactions); on any other state machine the listener refuses to start (`etcd.RevisionHistoryRequiredError`).
- mTLS must be enabled with client certificates signed by the CA the node trusts.
- The RBAC role assigned to the client certificate must include the permission of every RPC the client calls ([RPC coverage](#rpc-coverage)), and must be issued to a user of the tenant that owns the database. Add `mvcc:compact` if the client compacts: it compacts that database's history only.

## Errors

etcd's own error semantics are preserved: a compacted revision produces etcd's
compacted-revision error, a failed `Txn` returns `succeeded: false` rather than
an error, and an authorization failure surfaces on the RPC rather than at
connection time.

| Condition | gRPC status |
|---|---|
| No client certificate, or one the authenticator chain rejects | `UNAUTHENTICATED` |
| An RPC with no permission mapping, a caller from another tenant, or a missing permission | `PERMISSION_DENIED` (`etcd: permission denied` for another tenant's caller) |
| Empty key on `Range`, `Put`, `DeleteRange` or in a `Txn` | `INVALID_ARGUMENT` (`etcdserver: key is not provided`) |
| `Put` on a state machine without MVCC revision history | `FAILED_PRECONDITION` |
| A revision already compacted, or above the current one | `OUT_OF_RANGE` (etcd's `ErrGRPCCompacted` / `ErrGRPCFutureRev`) |
| The serving group has no leader | `UNAVAILABLE` (`etcdserver: no leader`) |
| This node does not lead the group, or the leader changed during the request | `UNAVAILABLE` (`etcdserver: leader changed`) |
| The leader was lost while a write was in its log | `UNAVAILABLE` (`etcdserver: request timed out, possibly due to previous leader failure`) |
| The request timed out in the cluster | `UNAVAILABLE` (`etcdserver: request timed out`) |
| The node is stopping | `UNAVAILABLE` (`etcdserver: server stopped`) |
| The client cancelled the call | `CANCELED` (`etcdserver: request canceled`) |
| The client's deadline passed | `DEADLINE_EXCEEDED` (`etcdserver: context deadline exceeded`) |
| No disk space, or a storage quota or pool is full | `RESOURCE_EXHAUSTED` (`etcdserver: mvcc: database space exceeded`) |
| Too many proposals are waiting | `RESOURCE_EXHAUSTED` (`etcdserver: too many requests`) |
| A `Put` or `Txn` names a lease that does not exist or that this database did not grant (`ErrGRPCLeaseNotFound`) | `NOT_FOUND` (`etcdserver: requested lease not found`) |
| Database sealed, a feature the database has not activated, or another condition that clears by itself | `UNAVAILABLE` |
| Database dropped | `NOT_FOUND` |
| `Put` with an ignore flag and a value or lease (`ErrGRPCValueProvided`, `ErrGRPCLeaseProvided`), or on an absent key (`ErrGRPCKeyNotFound`) | `INVALID_ARGUMENT` |
| `Put` with an ignore flag whose key changed on each of 16 attempts | `ABORTED` |
| Put of a key in the SQLite key space or, where the store reserves it, beginning with 0x00; `DeleteRange` wholly inside the SQLite key space | `INVALID_ARGUMENT` |
| `MemberList` or `Status` when the node does not hold the serving Raft group | `UNAVAILABLE` |
| `RangeStream`, or another operation the listener does not serve ([RPC coverage](#rpc-coverage)) | `UNIMPLEMENTED` |
| Any other service error | `INTERNAL`, with the operation named |

A write answered `UNAVAILABLE`, `CANCELED` or `DEADLINE_EXCEEDED` may have been
applied: read the key before sending it again. A write answered
`RESOURCE_EXHAUSTED` was not applied.

Each call first looks its database up in the database catalog. When the leader
changes during that lookup the call answers `UNAVAILABLE`, and when the lookup
times out it answers `DEADLINE_EXCEEDED`. The message then names the catalog
read instead of etcd's text, and nothing was applied.

The qrdb transports carry no etcd RPC, so this API has no row in the
transport-parity table and no `MISSING` marks: the etcd listener is its only
surface by design.

## Versioning

etcd v3 only. There is no v2 API.
