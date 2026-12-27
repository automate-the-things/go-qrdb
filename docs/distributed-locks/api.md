# Distributed Locks — API

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

gRPC service `qrdb.v1.QRDBService`. The Unix socket transport serves the same
gRPC wire over a UDS, so its methods match the gRPC column.

## Capability matrix

| Capability | REST | gRPC / Unix | QUIC | MCP tool | Embedded | `scp` permission |
|---|---|---|---|---|---|---|
| Acquire (blocking) | `POST /lock/acquire` | `LockAcquire` | `lock.Acquire` | `qrdb_lock_acquire` | `Client.Lock().LockAcquire` | `locks:acquire` |
| TryLock (non-blocking) | `POST /lock/trylock` | `LockTryLock` | `lock.TryLock` | `qrdb_lock_trylock` | `Client.Lock().LockTryLock` | `locks:acquire` |
| Release | `POST /lock/release` | `LockRelease` | `lock.Release` | `qrdb_lock_release` | `Client.Lock().LockRelease` | `locks:release` |
| Extend | `POST /lock/extend` | `LockExtend` | `lock.Extend` | `qrdb_lock_extend` | `Client.Lock().LockExtend` | `locks:extend` |
| Status | `GET /lock/status` | `LockStatus` | `lock.Status` | `qrdb_lock_status` | `Client.Lock().LockStatus` | `locks:status` |
| List | `GET /lock/list` | `LockList` | `lock.List` | `qrdb_lock_list` | `Client.Lock().LockList` | `locks:list` |

`trylock` deliberately shares the `locks:acquire` permission with `acquire` —
blocking is a client-side waiting strategy, not a distinct privilege.

## Scope

**Every verb is scoped to `(tenant, database)`,** and neither dimension is
carried in the request body. The tenant comes from the authenticated identity;
the database comes from the transport's ordinary database scope:

| Transport | Database scope |
|---|---|
| REST | `X-QRDB-Database` header (defaults to `system`) |
| gRPC / Unix | `x-qrdb-database` metadata (defaults to `system`) |
| QUIC | the stream's database scope |
| MCP | the optional `database` tool argument (defaults to `system`) |
| Embedded | n/a — one store, which is the caller's own keyspace |

Two tenants using the same lock name hold two different locks, and so do one
tenant's two databases. A caller sees, lists and contends for locks in its own
scope only.

## Schemas

`LockAcquireRequest` (gRPC's `LockTryLockRequest` has the same fields):

```json
{ "key": "jobs/nightly-report", "holder_id": "worker-7", "ttl": 300, "reentrant": false }
```

`holder_id` is optional on REST, gRPC and QUIC; when empty the server generates
a UUID. The MCP tools require it. It is a reentrancy discriminator, **not an
authenticated identity**. `ttl` is in whole seconds.

`LockInfo` (returned by acquire, trylock, extend, status; the elements of list;
gRPC, Unix and QUIC wrap it as the response's `lock` field):

```json
{
  "key": "jobs/nightly-report",
  "fencing_token": 4711,
  "lease_id": 88,
  "holder_id": "worker-7",
  "reentrant": false,
  "acquire_count": 1,
  "ttl": 300,
  "acquired_at": 1755561600
}
```

`fencing_token` is the lock key's MVCC create revision (etcd's
`create_revision`) — unchanged by a reentrant re-acquisition, and strictly
increasing across successive acquisitions of the same lock. Pass it to the
protected resource and have the resource reject anything lower than the highest
it has seen. `key` is the user key, with the internal `__sys:lock/` prefix
stripped. `ttl` is the granted TTL in seconds, not the time remaining.

QUIC payloads are the same protobuf messages as gRPC.

`LockReleaseRequest` and `LockExtendRequest`: `{ "key": ..., "fencing_token": ... }`.
A release answers `{"status": "released"}` on REST, `google.protobuf.Empty` on
gRPC and Unix, and an empty payload on QUIC.

REST `GET /lock/status` takes the lock as the required `key` query parameter.

The status of a lock nobody holds is not a failure to the SDK: `LockStatus`
returns `nil, nil` on every transport. On the wire, REST answers 404 with reason
`LOCK_NOT_FOUND`; gRPC, Unix and QUIC succeed with `lock` unset; MCP returns
`null`.

`LockListResponse`: `{ "locks": [LockInfo, ...] }`. REST `GET /lock/list` takes
an optional `prefix` query parameter. The enumeration is confined to the
caller's own `(tenant, database)` scope; an empty prefix means "every lock in
this scope", never "every lock on this node".

### MCP results

The MCP tools take the request fields above as arguments, and refuse an empty
`key`, an empty `holder_id`, `ttl <= 0` and a missing or zero `fencing_token` as
tool errors. Their results differ from `LockInfo`:

| Tool | Result text |
|---|---|
| `qrdb_lock_acquire`, `qrdb_lock_trylock`, `qrdb_lock_extend` | a JSON object with the fields `Key`, `FencingToken`, `LeaseID`, `HolderID`, `Reentrant`, `AcquireCount`, `TTL`, `AcquiredAt` |
| `qrdb_lock_status` | the same object, or `null` when nobody holds the lock |
| `qrdb_lock_list` | a bare JSON array of those objects |
| `qrdb_lock_release` | `ok` |

## Status and error mapping

| Condition | REST | gRPC / Unix |
|---|---|---|
| Acquired | 200 | `OK` |
| `trylock` on a held lock (`LockHeldError`) | 409 | `ABORTED` |
| `release` lost every compare-and-swap to concurrent writes (`lock.ErrUnlockContended`); the lock is still held | 409 | `ABORTED` |
| The request's deadline passes while `acquire` waits | 504 | `DEADLINE_EXCEEDED` |
| Stale or wrong fencing token on release/extend (`NotLockHolderError`) | 403 | `PERMISSION_DENIED` |
| `release` or `extend` of a lock nobody holds (`LockNotFoundError`) | 404 | `NOT_FOUND` |
| `status` of a lock nobody holds | 404 | `OK`, `lock` unset |
| `acquire` or `trylock` with an empty `key` (`lock.ErrEmptyKey`) | 400 | `INVALID_ARGUMENT` |
| `release` or `extend` with an empty `key` (`LockNotFoundError`) | 404 | `NOT_FOUND` |
| `status` with an empty `key` | 400 | `OK`, `lock` unset |
| `ttl <= 0` (`lock.ErrInvalidTTL`); the MCP tools refuse it before the call | 400 | `INVALID_ARGUMENT` |
| Missing permission | 403 | `PERMISSION_DENIED` |
| Barrier sealed | 503 | `UNAVAILABLE` |
| Not leader, no resolver | 503 | `UNAVAILABLE` |
| Unknown tenant / unknown database | 404 | `NOT_FOUND` |
| Isolation backend not wired for the tenant | 503 | `UNAVAILABLE` |
| A database on a dedicated non-raft store | 501 | `UNIMPLEMENTED` |

Three refusals carry a machine-readable reason and metadata, from which the SDK
rebuilds the typed error:

| Reason | Error | Metadata |
|---|---|---|
| `LOCK_HELD` | `LockHeldError` | `key`, `holder_id` |
| `NOT_LOCK_HOLDER` | `NotLockHolderError` | `key`, `expected_token`, `actual_token` |
| `LOCK_NOT_FOUND` | `LockNotFoundError` | `key` |

The write timeout of the REST and MCP servers is 30 seconds, so an `acquire`
that waits longer there gets no answer. The SDK's request timeout (`WithTimeout`) also bounds the
wait on REST, gRPC, QUIC and MCP; the Unix transport applies only the caller's
context.

No failure path returns a `LockInfo`. A caller that gets a lock got the lock.

## Pagination

`LockList` returns every matching lock and is not paginated; `prefix` is the
narrowing mechanism.

## Versioning

Lock REST paths are unversioned (`/lock/...`). Nothing here is deprecated.
