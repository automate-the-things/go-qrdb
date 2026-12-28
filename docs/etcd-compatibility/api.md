# etcd Compatibility — API

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-10-26 at main 851fd06fc3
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
| Advertised URLs | `databases[].etcd.advertise_client_urls` |
| Authentication | **mTLS only**, per RPC, through the node's authenticator chain; the caller must belong to the database's owning tenant; the system tenant is no exception (there is no cross-tenant database access) |
| Build tag | `qrdb_etcd` |

The listener refuses to start without TLS and the node's authentication
(`etcd.AuthRequiredError`), without a database catalog and service registry to
confine it (`etcd.ScopeUnavailableError`), on a standalone node
(`service.CapabilityUnsupportedError`), on a database with no transaction
service (`service.CapabilityUnsupportedError`: every put and delete takes its
answer from one transaction entry), or when the shard's state machine keeps
no MVCC revision history (`etcd.RevisionHistoryRequiredError`; set
`raft.sm_type: mvcc`). Any database `backend` serves it.

## RPC coverage

| etcd service | RPC | Backed by | Permission |
|---|---|---|---|
| `KV` | `Range` | one `MVCCKVService.Range` read (`RangeWithConsistency` at eventual consistency, the local replica, when `serializable`); `count`, `more`, sort, limit and the revision bounds are answered from that read, as etcd does | `kv:range` |
| `KV` | `RangeStream` | — | `kv:range`; answers `UNIMPLEMENTED`, so a client pages with `Range` |
| `KV` | `Put` | a one-put `TransactionService.Execute`, whose entry answers `prev_kv` and applies `ignore_value` and `ignore_lease` | `kv:put` |
| `KV` | `DeleteRange` | a one-delete `TransactionService.Execute`: every key of the range in one entry at one revision, with `deleted` and `prev_kvs` from that entry; a range never removes a SQLite key (it deletes the parts of the range outside the SQLite key space, and refuses a range wholly inside it) | `kv:delete` |
| `KV` | `Txn` | one `TransactionService.Execute`: the state machine evaluates every compare and applies the chosen branch at one revision. A compare on an absent key reads its version, create and mod revision as 0, and a value compare on it fails, as etcd's does. A compare with a range end holds when every key of the range satisfies it, and a nested txn is evaluated in the same operation. A compare on a lease, a range op at a past revision and a put with `ignore_value` or `ignore_lease` answer `Unimplemented` | `transaction:execute` |
| `KV` | `Compact` | `MVCCKVService.Compact` (this database only) | `mvcc:compact` |
| `Watch` | `Watch` | `WatchService.Watch` / `WatchPrefix` | `watch:watch_prefix` |
| `Lease` | `LeaseGrant` | `LeaseService.Grant` | `lease:grant` |
| `Lease` | `LeaseRevoke` | `LeaseService.Revoke`; revoking a lease that does not exist succeeds, where etcd answers `NOT_FOUND` | `lease:revoke` |
| `Lease` | `LeaseKeepAlive` | `LeaseService.KeepAlive` | `lease:keepalive` |
| `Lease` | `LeaseTimeToLive` | `LeaseService.TimeToLive` | `lease:ttl` |
| `Lease` | `LeaseLeases` | `LeaseService.Leases` | `lease:list` |
| `Cluster` | `MemberList` | `AdminService.Peers` | `admin:peers` |
| `Maintenance` | `Status` | current revision | `admin:status` |
| `Maintenance` | `Alarm` | — | `admin:status`; returns no alarms |
| every other RPC — `Auth.*`, member changes, `Defragment`, `Snapshot`, `Hash`, `HashKV`, `MoveLeader`, `Downgrade` | | — | **refused** with `PERMISSION_DENIED` (`etcd.MethodNotAllowedError`) before any handler runs |

A long range read pages with `Range` and `RangeRequest.limit`, continuing from
the last key returned; `more` says the limit cut the answer short and `count`
is every key in the range at the header's revision.

## Transaction size

A `Txn` is one entry of the Raft log, so its size is limited to 8,323,072 bytes:
the 8 MiB an entry holds, less 64 KiB. A `Txn` over the limit is refused with
etcd's `request is too large` before any of it is run or written. The count is
taken over the whole request, whichever branch would run:

- every compare: its key, its range end and its value. A compare whose range end
  is one zero byte (every key from its key on) counts a range end of 65,536
  bytes, which is what the entry carries for it. A compare on a value counts
  its key and range end twice, because the entry also checks that the key exists;
- every operation of both branches: its key, its range end and its value. An open
  range end counts one byte, and a put with `prev_kv` counts its key twice;
- 64 bytes for each of these compares and operations, and for each second
  count of a key above;
- every nested `Txn`, at every depth: 64 bytes for itself, and its compares and
  operations as above.

A compare, range or delete that can match no key a client can write is not sent;
such a compare counts 64 bytes and such an operation none. The listener accepts
at most 128 compares and 128 operations a branch in each `Txn`, nested ones
included, and nests them at most 31 deep.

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
tests that drive the listener with the upstream etcd client (`clientv3`). Most
of those run on one node. On a three-node cluster, through one node's listener,
they cover:

- the API server's compaction cycle: several clients race a compare-and-swap on
  the version of one key, exactly one wins and calls `Compact`, and the
  compacted-revision and future-revision errors follow;
- the leader `Maintenance.Status` reports after a leadership transfer.

**Requirements for any etcd client:**

- The database needs only `etcd.enabled: true`. Any backend serves it: the listener resolves the database through the service registry.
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
| A `Txn` over the [transaction size limit](#transaction-size) | `INVALID_ARGUMENT` (`etcdserver: request is too large`) |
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
| A `Put` or `Txn` names a lease that does not exist | `NOT_FOUND` (`etcdserver: requested lease not found`) |
| Database sealed, a feature the database has not activated, or another condition that clears by itself | `UNAVAILABLE` |
| Database dropped | `NOT_FOUND` |
| `RangeStream` | `UNIMPLEMENTED` |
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
