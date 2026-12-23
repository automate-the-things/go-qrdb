# SQLite VFS — Engineering

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

Design: [architecture.md](architecture.md). Go tasks: [usage.md](usage.md).

## Packages

| Package | Holds |
|---|---|
| `pkg/sqlitevfs` | Page store, backends, writer locks, key guard, creation gate, restore |
| `pkg/sqlitevfs/moderncvfs` | VFS `qrdb` and driver `qrdb-sqlite` on `modernc.org/sqlite` |
| `sdk/go/sqlitevfs` | The page store over an SDK client |
| `pkg/server` | Wires the key guard, creation gate and restore hook into every scope |
| `cmd/qrdb` | `qrdb sqlite` |

## Exported surface: `pkg/sqlitevfs`

### Store and transaction

| Name | Purpose |
|---|---|
| `NewStore(b Backend, db string, opts ...Option) (*Store, error)` | A database's page store |
| `Store.DB`, `Optimistic`, `CheckWriterMode`, `Exists` | Name, mode and existence |
| `Store.Begin`, `BeginAt` | Start a `*Txn` at the current or a given revision |
| `Store.ImageAt` | The keys (`ImageKey`) of the database's image at a revision |
| `Store.BumpGeneration` | Raise the generation |
| `Store.RestoreToRevision`, `RestoreToRevisionFrom` | Restore the whole database |
| `Txn.ReadAt`, `WriteAt`, `Truncate`, `Size` | Page I/O |
| `Txn.Reserve`, `Commit`, `Rollback` | Take the writer lock, commit, discard |
| `Txn.Found`, `Revision`, `Generation`, `ChangeCounter` | Snapshot facts |

### Options

| Option | Default |
|---|---|
| `WithWriterLock(w WriterLock)` | none; a Store needs this or `WithOptimistic` |
| `WithOptimistic()` | off; refused together with `WithWriterLock` |
| `WithStageThreshold(bytes int)` | `DefaultStageThreshold`, 4 MiB |
| `WithStageChunkBytes(bytes int)` | `DefaultStageChunkBytes`, 2 MiB |
| `WithStageCleanupTimeout(d time.Duration)` | `DefaultStageCleanupTimeout`, 30 s |
| `WithOptimisticStageAge(age time.Duration)` | `DefaultOptimisticStageAge`, 15 min |

### Backends and locks

| Name | Purpose |
|---|---|
| `Backend` | Interface: `Revision`, `GetAt`, `Keys`, `Commit`, `Publish`; every call takes a context |
| `ReadCheck` | One key a commit requires unchanged |
| `NewMVCCBackend(*mvcc.Store)` → `*MVCCBackend` | A local store of which it is the only writer |
| `NewServiceBackend(ServiceKV, ServiceTxn)` → `*ServiceBackend` | A scope's MVCC and transaction services |
| `WriterLock` | Interface: `Acquire`, `Check`, `Release` |
| `NewLockerWriter(l lock.Locker, holderID string, ttl time.Duration)` | Writer lock over a `lock.Locker` |
| `NewLockServiceWriter(svc LockServiceLocker, holderID string, ttl time.Duration)` | Writer lock over the server's lock service, with a fencing token |
| `RestoreLockTTL` | 30 s: the lease a server-side restore takes |

### Keys and format

| Name | Value or purpose |
|---|---|
| `ValidateDatabaseName` | Accepts 1 to `MaxDatabaseNameLen` (255) bytes; refuses `/`, NUL, bytes under 0x20, `.` and `..` |
| `MetaKey`, `PagePrefix`, `PageKey`, `ParsePageKey` | Meta and page keys |
| `StageRoot`, `StagePrefix`, `StageKey`, `ValidateCommitID` | Stage keys; a commit id is 32 lowercase hex characters |
| `WriterLockKey`, `DatabaseOfKey` | Lock key; the database a key belongs to |
| `Meta` | Meta record, with `MarshalBinary` and `UnmarshalBinary` |
| `FormatVersion` | 1 |
| `MinPageSize`, `MaxPageSize`, `ValidPageSize` | 512 to 65536, powers of two |

### Server side

| Name | Purpose |
|---|---|
| `Admit(ctx, b, tenantID, db, ents, lim)` | Creation gate: entitlement, then count cap |
| `CountDatabases(ctx, b)` | Databases in a backend |
| `RefuseKey`, `RefuseRange`, `RefuseBatch`, `RefuseEntityKey` | Refuse a write to a SQLite key |
| `GuardKV`, `GuardBatch`, `GuardTxn`, `GuardMVCC` | Wrap a service with those refusals |
| `NewGuardedMVCC`, `GuardedMVCC`, `LockResolver` | The MVCC guard that also restores databases whole |

## Exported surface: `pkg/sqlitevfs/moderncvfs`

| Name | Purpose |
|---|---|
| `VFSName` | `qrdb` |
| `DriverName` | `qrdb-sqlite`, the `database/sql` driver; it passes each statement's context to the backend |
| `ConcurrencyParam` | `qrdb_concurrency` |
| `Opener` | `func(ctx context.Context, name string, params url.Values) (*sqlitevfs.Store, error)`; called once for each open of a main database file |
| `Register(open Opener) error`, `Unregister() error` | Install and remove the VFS |
| `ErrRegistered` | A second `Register` |

## Exported surface: `sdk/go/sqlitevfs`

| Name | Purpose |
|---|---|
| `NewBackend(mvcc transport.MVCCClient, txn transport.TransactionClient)` | Backend over an SDK client |
| `UnsupportedTransportError` | The client's transport is `rest` or `mcp` |
| `NewWriterLock(l transport.LockClient, holderID string, ttl time.Duration)` | Writer lock over an SDK client |
| `DefaultWriterLockTTL` | 30 s, used for a TTL of 0; a TTL under 1 s is refused |
| `NewStore`, `WithOptimistic`, `WithWriterLock`, `WithStageThreshold`, `ValidateDatabaseName`, `Register` | As in the packages above |
| `Backend`, `Store`, `Option`, `WriterLock`, `Opener`, `ErrInvalidOption`, `VFSName`, `ConcurrencyParam`, `DriverName` | Aliases |

## Errors

### Page store

| Error | Meaning | SQLite code |
|---|---|---|
| `ErrBusy` | The writer lock is held, or its lease was lost | `SQLITE_BUSY` |
| `ErrSnapshotChanged` | The database changed since the snapshot | `SQLITE_BUSY_SNAPSHOT` |
| `ErrFull` | The commit would pass a tenant quota; joined with `*quota.ExceededError` | `SQLITE_FULL` |
| `ErrNoWriterMode` | The Store has no concurrency mode | `SQLITE_CANTOPEN` |
| `ErrInvalidOption`, `ErrOptimisticWithWriterLock` | Bad option; both modes at once | Returned by `NewStore` |
| `ErrInvalidDatabaseName`, `ErrInvalidPageNumber`, `ErrInvalidCommitID` | A name that makes no valid key | — |
| `ErrInvalidMeta` | A meta record that does not decode | `SQLITE_IOERR_*` |
| `ErrUnalignedIO`, `ErrPageSizeChanged` | A write that is not whole pages; a second page size | `SQLITE_IOERR_*` |
| `ErrTxnDone`, `ErrNotReserved` | A transaction used after its end; a commit without the writer lock | `SQLITE_IOERR_*` |
| `ErrPublishConflict`, `ErrInvalidPublish` | A staged publish found another key count than expected (an optimistic commit reports `ErrSnapshotChanged` as well); a malformed publish | `SQLITE_IOERR_*` |
| `ErrReadSetTooLarge` | An optimistic commit's read set does not fit one request; nothing was written | `SQLITE_IOERR_*` |
| `ErrNilBackend`, `ErrNilAdmissionChecker` | A missing dependency | — |
| `ErrRestoreUnsupported` | The scope cannot restore a SQLite database | — |

### Server refusals

| Error | When | Class |
|---|---|---|
| `*service.SQLiteKeyError` | A plain write to a SQLite key | InvalidArgument |
| `*quota.EntitlementError` | A create without the `sqlite-vfs` entitlement | PermissionDenied |
| `*quota.ExceededError` | A create past `sqlite_databases`, or a commit past the storage quota | ResourceExhausted |
| `*service.WriteGuardRefusedError` | A compare failed at apply | Aborted |
| `*service.CommandConflictError` | A move's key count differed, or the gate met a concurrent change 8 times | AlreadyExists |
| `*service.CommandRejectedError` | A meta record written with a lease, or a nested transaction or ranged delete that reaches `sqlite/` | InvalidArgument |
| `*service.PrefixMoveInvalidError` | A malformed move | InvalidArgument |
| `*service.PrefixMoveUnsupportedError` | A service that cannot move a prefix | Unimplemented |
| `*feature.NotActiveError` | The `prefix-move` cluster feature is not active | Unavailable |
| `*service.MVCCBackendRequiredError` | A Raft shard without `raft.sm_type: mvcc` | Unimplemented |

[api.md](api.md#errors) gives the status of each class on each transport.

## Invariants

- A commit is one revision: pages, truncated-page deletes and the meta record
  land together or not at all.
- Only the page store writes keys under `sqlite/<db>/`.
- The generation of a database never goes back, including across a restore.
- A create is counted before it commits. When the outcome of a create is
  unknown, its slot stays reserved until a drop settles it.
- Two databases created in one transaction need two slots.
- Dropping a qrdb database gives back the slots of its SQLite databases.
- The rollback journal is never stored.
- Rollbacks run even when the statement's context is cancelled.

## Configuration

| Key | Default | Meaning |
|---|---|---|
| `tenant.default_entitlements.allow_sqlite_vfs` | `false` | Entitlement for tenants with none of their own |
| `tenant.default_quotas.max_sqlite_databases` | `0` | Count cap for tenants with no quotas of their own; 0 or -1 is unlimited |
| `raft.sm_type` | `pebble` | A Raft node needs `mvcc` for SQLite databases |

An operator sets one tenant's values with
[`qrdb tenant`](cli.md#tenant-settings). The page store reads no environment
variable.

## Persistence

The meta record is 28 bytes: format version, page size and page count (32-bit
each), then generation and change counter (64-bit each). Golden tests pin
the encoding. Page 1 is stored with its change counter fields
(offsets 24 and 92) zero; the VFS fills them on read.

## Tests

| Tests | Cover |
|---|---|
| `pkg/sqlitevfs`, `pkg/sqlitevfs/moderncvfs` | Unit tests of the store, guard, gate and binding |
| `sdk/go/sqlitevfs` | The client backend against an in-process standalone server |
| `TestSQLiteVFS_CLI_StandalonePerProtocol`, `TestSQLiteVFS_CLI_RaftPerProtocol` in `test/integration` (tag `integration`) | `qrdb sqlite` on every CLI transport: commits, staged commits, contention, restore, quota |

## Observability

The page store writes no logs and no metrics. The tenant's
`current_sqlite_databases` usage counts its databases.
