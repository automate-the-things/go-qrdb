# SQLite VFS — API

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

No endpoint runs SQL. The SQLite engine runs in the client, and the page store
uses the MVCC, transaction and lock calls below. An application opens a
database with [the Go packages](usage.md) or [the CLI](cli.md), not with these
calls directly.

## Transports

| Transport | SQLite databases | Why |
|---|---|---|
| gRPC, Unix, QUIC, embedded | Yes | Keys and values are raw bytes |
| REST, MCP | No | Keys are JSON strings; the client refuses before it writes |

## Calls the page store makes

The Unix socket serves the gRPC service `qrdb.v1.QRDBService`.

| Purpose | gRPC and Unix | QUIC | Embedded | Permission |
|---|---|---|---|---|
| Pin a snapshot | `CurrentRevision` | `mvcc.CurrentRevision` | `Client.MVCC().CurrentRevision` | `mvcc:current_revision` |
| Read a page | `GetAtRevision` | `mvcc.GetAtRevision` | `Client.MVCC().GetAtRevision` | `mvcc:get_at_revision` |
| Read ahead, list pages | `Range` | `mvcc.Range` | `Client.MVCC().Range` | `mvcc:range` |
| Commit | `Transaction` | `tx.Transaction` | `Client.Transaction().ExecuteTransaction` | `transaction:execute`, and `kv:put`, `kv:get`, `kv:delete` for its operations |
| Publish a staged commit | `MovePrefix` | `mvcc.MovePrefix` | `Client.MVCC().MovePrefix` | `mvcc:move_prefix` |
| Take the writer lock | `LockTryLock` | `lock.TryLock` | `Client.Lock().LockTryLock` | `locks:acquire` |
| Keep the writer lock | `LockExtend` | `lock.Extend` | `Client.Lock().LockExtend` | `locks:extend` |
| Give up the writer lock | `LockRelease` | `lock.Release` | `Client.Lock().LockRelease` | `locks:release` |
| Restore | `RestoreToRevision` | `mvcc.RestoreToRevision` | `Client.MVCC().RestoreToRevision` | `mvcc:restore` |

Optimistic mode takes no lock.

## Move prefix

Moves every live key under one prefix to another at one revision, with extra
writes in the same commit. The page store publishes staged commits with it. It
is a general MVCC call, on every transport:

| Transport | Call |
|---|---|
| gRPC, Unix | `qrdb.v1.QRDBService/MovePrefix` |
| REST | `POST /kv/move-prefix` |
| QUIC | `mvcc.MovePrefix` |
| MCP | `qrdb_mvcc_move_prefix` |
| Embedded | `Client.MVCC().MovePrefix(ctx, *transport.MovePrefixRequest)` |
| CLI | None |

Permission: `mvcc:move_prefix`.

| Field | Type | Meaning |
|---|---|---|
| `src` | bytes | Prefix to move from |
| `dst` | bytes | Prefix to move to |
| `expected_keys` | int64 | Live keys under `src`; at least 1. Another count refuses the move |
| `ops` | list | Extra puts and single-key deletes in the same commit |
| `compares` | list | Conditions checked at apply; one that fails refuses the move |

The response is `revision`. REST and MCP carry `src` and `dst` as base64. MCP
takes `ops` and `compares` as JSON strings.

```json
{"src": "c3RhZ2Uv", "dst": "bGl2ZS8=", "expected_keys": 3}
```

A move is refused as invalid when a prefix is empty, the prefixes overlap,
`src` is all 0xff bytes, `expected_keys` is under 1, an operation is not a put
or a single-key delete, or a compare has no key.

## Restore

`RestoreToRevision` restores a prefix or a key list to an earlier revision. A
request that changes a key under `sqlite/<db>/` restores that whole database;
see [usage.md](usage.md#restore). On REST it is `POST /kv/restore`; on MCP it
is `qrdb_mvcc_restore_to_revision`.

## Writes to SQLite keys

Every other write to a key of a SQLite database is refused as an invalid
argument, on every transport: KV and MVCC puts, compare-and-swap, deletes,
batches and entity writes.

On the etcd listener, a transaction that puts or deletes a SQLite key, and a
range delete wholly inside the `sqlite/` keys, are refused as invalid. A wider
range delete leaves the SQLite keys in place.

## Entitlement and count cap

Both are tenant settings:

| | Entitlement | Count cap |
|---|---|---|
| Field | `allow_sqlite_vfs` | `max_sqlite_databases` |
| gRPC, Unix | `TenantUpdateEntitlements` | `TenantUpdateQuotas` |
| REST | `PATCH /v1/tenants/{id}/entitlements` | `POST /v1/tenants/{id}/quotas` |
| QUIC | `tenant.UpdateEntitlements` | `tenant.UpdateQuotas` |
| MCP | `qrdb_tenant_update_entitlements` | `qrdb_tenant_update_quotas` |
| Permission | `tenants:set_entitlements` | `tenants:set_quotas` |

Tenant usage reports the count as `current_sqlite_databases`.

## Errors

| Condition | gRPC, Unix, QUIC | REST |
|---|---|---|
| Plain write to a SQLite key, malformed move, meta record with a lease | `InvalidArgument` | 400 |
| Create without the entitlement | `PermissionDenied` | 403 |
| Create past the count cap, commit past the storage quota | `ResourceExhausted` | 429 |
| A compare failed at apply | `Aborted` | 409 |
| The move's key count differed | `AlreadyExists` | 409 |
| `prefix-move` is not active in the cluster | `Unavailable` | 503 |
| The Raft shard does not run `raft.sm_type: mvcc` | `Unimplemented` | 501 |

[engineering.md](engineering.md#errors) maps these to Go errors and SQLite
result codes.
