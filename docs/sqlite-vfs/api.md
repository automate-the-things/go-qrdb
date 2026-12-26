# SQLite VFS — API

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-07
> Conflicts with this document are defects. Fix them here first.

The SQLite VFS has no endpoint of its own: the page store runs in the
application and reads and commits through the server's MVCC, transaction
and lock services, so the API is the Go API below plus the one wire op it
added, the prefix move. Usage is in [user.md](user.md), the contracts in
[engineering.md](engineering.md).

## Packages

| Package | Role |
|---|---|
| `pkg/sqlitevfs` | The page store: `Store`, `Txn`, `Backend`, the writer lock, the creation gate `Admit`, the key layout and the key guard. |
| `pkg/sqlitevfs/moderncvfs` | VFS `qrdb` on `modernc.org/sqlite`: `Register`, `Unregister`, `Opener`. |
| `sdk/go/sqlitevfs` | A Backend and a writer lock over a Go SDK client (`NewBackend`, `NewWriterLock`), and re-exports of the names an application needs, so it imports only the SDK. |

## `pkg/sqlitevfs`

### Store and Txn

| Name | Contract |
|---|---|
| `NewStore(b Backend, db string, opts ...Option) (*Store, error)` | The page store of database `db` over `b`. A nil backend is `ErrNilBackend`, an invalid name `ErrInvalidDatabaseName`. |
| `Store.Begin(ctx)` / `BeginAt(ctx, rev)` | Pins a revision (the current one, or `rev`, never one ahead of the backend) and reads the meta record at it. A changed generation since this Store's last pin is `ErrSnapshotChanged` once; the next Begin succeeds. |
| `Store.Exists(ctx)` | Whether the meta record is live now. |
| `Store.CheckWriterMode()` | `ErrNoWriterMode` unless the Store has a writer lock or is optimistic. |
| `Store.RestoreToRevision(ctx, rev)` / `RestoreToRevisionFrom(ctx, rev, observed)` | Restores the database to its image at `rev` in one commit that bumps the generation; the `From` form never overwrites a commit after `observed`. |
| `Store.BumpGeneration(ctx)` | Commits the meta record with `Generation+1`. |
| `Store.ImageAt(ctx, rev)` | Every key, with its size, a restore to `rev` may write. |
| `Txn.ReadAt`, `WriteAt`, `Truncate`, `Size` | File semantics at the pinned revision plus the transaction's own writes; whole pages only once the page size is set (`ErrUnalignedIO`, `ErrPageSizeChanged`). |
| `Txn.Reserve(ctx)` | Becomes the writer (`xLock(RESERVED)`): with a writer lock, takes it without blocking (`ErrBusy`) and sweeps abandoned stages. |
| `Txn.Commit(ctx)` | One revision, or none for a commit with no net change; staged above the stage threshold. |
| `Txn.Rollback(ctx)` | Discards the buffer and releases a held writer lock. |

### Options

| Option | Default | Meaning |
|---|---|---|
| `WithWriterLock(w WriterLock)` | none | Serialized writers through `w`. |
| `WithOptimistic()` | off | No lock; a commit checks every page it read. Exclusive with `WithWriterLock` (`ErrOptimisticWithWriterLock`). |
| `WithStageThreshold(bytes)` | `DefaultStageThreshold` (4 MiB) | Dirty-page bytes above which a commit stages and publishes. |
| `WithStageChunkBytes(bytes)` | `DefaultStageChunkBytes` (2 MiB) | Page bytes per staging commit. |
| `WithOptimisticStageAge(d)` | `DefaultOptimisticStageAge` (15 min) | Age after which a writer's sweep removes an optimistic commit's stage. |
| `WithStageCleanupTimeout(d)` | `DefaultStageCleanupTimeout` (30 s) | Bound on deleting a failed staged commit's keys. |

A non-positive size or age, or a nil lock, is `ErrInvalidOption`.

### Backends and writer locks

| Name | Contract |
|---|---|
| `Backend` | `Revision`, `GetAt`, `Commit(reads, puts, deletes)`, `Publish(src, dst, expectedKeys, reads, puts, deletes)`, `Keys`. Every read check holds atomically with the write, or nothing is written (`ErrSnapshotChanged`). |
| `NewMVCCBackend(*mvcc.Store)` | Over a local MVCC store with no other writer. |
| `NewServiceBackend(ServiceKV, ServiceTxn)` | Over a scope's MVCC and transaction services; the publish is one server-side prefix move. |
| `WriterLock` | `Acquire` (never blocks, `ErrBusy`), `Check` (a lost lease is `ErrBusy`), `Release`. |
| `NewLockServiceWriter(svc, holderID, ttl)` | Over the server's lock service. |
| `NewLockerWriter(l lock.Locker, holderID, ttl)` | Over a `lock.Locker`. |

### Creation gate, key layout and key guard

| Name | Contract |
|---|---|
| `Admit(ctx, b, tenantID, db, ents, lim)` | Nil for an existing database; otherwise the `sqlite-vfs` entitlement, then the `sqlite_databases` count cap. |
| `CountDatabases(ctx, b)` | The number of live meta records under `sqlite/`. |
| `MetaKey`, `PagePrefix`, `PageKey`, `ParsePageKey`, `StageRoot`, `StagePrefix`, `StageKey`, `WriterLockKey`, `DatabaseOfKey` | The key layout of [engineering.md](engineering.md#key-layout). |
| `ValidateDatabaseName`, `ValidateCommitID`, `ValidPageSize` | Name, staging-id and page-size checks. |
| `RefuseKey`, `RefuseBatch`, `RefuseEntityKey` | `*service.SQLiteKeyError` for a write naming a SQLite key. |
| `GuardKV`, `GuardBatch`, `GuardTxn`, `GuardMVCC` / `NewGuardedMVCC` | Service wrappers that refuse plain writes to SQLite keys. `GuardTxn` refuses entity transactions only: a plain transaction passes, because a page store commits with it. `GuardedMVCC` also restores each database it touches through its page store. |

### Errors

| Error | When | SQLite result code through the VFS |
|---|---|---|
| `ErrBusy` | The writer lock is held by another writer, or this transaction's lease was lost. | `SQLITE_BUSY` (5) |
| `ErrSnapshotChanged` | The generation or change counter moved since the snapshot, or an optimistic read check failed. Nothing written. | `SQLITE_BUSY_SNAPSHOT` (517) |
| `ErrFull` | A commit, stage write or publish would pass the tenant's storage quota. Nothing written. | `SQLITE_FULL` (13) |
| `ErrNoWriterMode` | The Store has neither a writer lock nor `WithOptimistic`. | `SQLITE_CANTOPEN` at open |
| `ErrReadSetTooLarge` | The part of the commit that must travel in one request would reach the transport request cap. Nothing written. | `SQLITE_IOERR_*` of the call |
| `ErrInvalidDatabaseName`, `ErrInvalidPageNumber`, `ErrInvalidMeta`, `ErrUnalignedIO`, `ErrPageSizeChanged`, `ErrTxnDone`, `ErrNotReserved`, `ErrPublishConflict`, `ErrInvalidPublish`, `ErrInvalidCommitID`, `ErrInvalidOption`, `ErrNilBackend`, `ErrNilAdmissionChecker`, `ErrRestoreUnsupported` | As named; see the package documentation. | `SQLITE_IOERR_*` of the call |

## `pkg/sqlitevfs/moderncvfs`

| Name | Contract |
|---|---|
| `VFSName` | `"qrdb"`. |
| `DriverName` | `"qrdb-sqlite"`: the modernc driver whose connections pass each statement's context to the page store. modernc's own driver name works too, with `context.Background`. |
| `ConcurrencyParam` | `"qrdb_concurrency"`, the URI parameter an Opener reads by convention. |
| `Opener` | `func(ctx, name string, params url.Values) (*sqlitevfs.Store, error)`, called once per open of a main database file with the URI's path and every query parameter. |
| `Register(open Opener)` | Registers VFS `qrdb`; once per process, a second call is `ErrRegistered`. |
| `Unregister()` | Removes it; no connection may have a file open on it. |

URI: `file:<name>?vfs=qrdb[&param=value...]`. The binding interprets no
parameter; SQLite's own (`mode`, `cache`) keep their meaning, and an open
with `mode=ro` or `mode=rw` of a database that does not exist fails as on a
local file.

## `sdk/go/sqlitevfs`

| Name | Contract |
|---|---|
| `NewBackend(mvcc transport.MVCCClient, txn transport.TransactionClient)` | A `*sqlitevfs.ServiceBackend` over a client. Nil is `sqlitevfs.ErrNilBackend`; a REST or MCP client is `*UnsupportedTransportError` (`Transport` is `"rest"` or `"mcp"`), before any page I/O. |
| `NewWriterLock(l transport.LockClient, holderID, ttl)` | The writer lock over a client's lock service; `ttl` zero is `DefaultWriterLockTTL` (30 s), under a second is `ErrInvalidOption`. |
| `NewStore`, `WithWriterLock`, `WithOptimistic`, `WithStageThreshold`, `Register`, `ValidateDatabaseName`, `Store`, `Backend`, `Option`, `Opener`, `WriterLock`, `VFSName`, `ConcurrencyParam`, `DriverName`, `ErrInvalidOption` | Re-exports of the names above. |

The server's write refusals cross every wire as structured refusals, and the
adapters rebuild the typed errors from them, so a remote Store returns
`ErrSnapshotChanged`, `ErrPublishConflict` and `ErrFull` as an in-process one
does.

## The prefix move

The staged publish is one server-side op, `MovePrefix`: every key live under
`src` is put under `dst` with its newest value and deleted from `src`, then
`ops` (puts and deletes with no range end) are applied, all at one revision.
`compares` are checked at apply, before the source is read; `expected_keys`
must equal the live count under `src`. It is proposed only once every replica
of the group supports `prefix-move`.

| REST | gRPC / Unix (`qrdb.v1.QRDBService/`) | QUIC | MCP tool | Embedded | `scp` permission |
|---|---|---|---|---|---|
| `POST /kv/move-prefix` | `MovePrefix` | `mvcc.MovePrefix` | `qrdb_mvcc_move_prefix` | `Client.MVCC().MovePrefix` | `mvcc:move_prefix` |

The request carries `src`, `dst`, `expected_keys`, `ops` (`type`, `key`,
`value`) and `compares` (`key`, `target`, `result` and the compared field);
REST and MCP carry every byte field base64. The response is the revision of
the move.

| Condition | REST | gRPC / Unix | Refusal reason |
|---|---|---|---|
| A compare did not hold | 409 | `ABORTED` | `WRITE_GUARD_REFUSED` (metadata: the key) |
| The live count under `src` is not `expected_keys` | 409 | `ALREADY_EXISTS` | `COMMAND_CONFLICT` |
| The move would pass the tenant's storage quota | 429 | `RESOURCE_EXHAUSTED` | `QUOTA_EXCEEDED` |
| The move creates a database and the tenant lacks the `sqlite-vfs` entitlement | 403 | `PERMISSION_DENIED` | `ENTITLEMENT_DENIED` |
| The service cannot move a prefix server side | 501 | `UNIMPLEMENTED` | — |
| Not every replica supports `prefix-move` | 503 | `UNAVAILABLE` | — |
| A plain KV, MVCC, batch or import write names a `sqlite/` key | 400 | `INVALID_ARGUMENT` | — (`service.SQLiteKeyError`) |

The same four refusal reasons are what a page-store commit through the
transaction service returns for the same conditions.

## Tenant entitlement and quota

| Field | Wire | Config default |
|---|---|---|
| `allow_sqlite_vfs` | tenant entitlements (proto field 8) | `tenant.default_entitlements.allow_sqlite_vfs` |
| `max_sqlite_databases` | tenant quotas (proto field 17) | `tenant.default_quotas.max_sqlite_databases` |

Both are set on every transport through the tenant admin surface, and from
the CLI with `qrdb tenant set-entitlement --allow-sqlite-vfs` and
`qrdb tenant update-quotas --max-sqlite-databases`.
