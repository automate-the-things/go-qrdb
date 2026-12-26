# SQLite VFS — Engineering Contract

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-07
> Conflicts with this document are defects. Fix them here first.

The design is [architecture.md](architecture.md) and the decisions behind it
[sqlite-vfs-build.md](../decisions/sqlite-vfs-build.md) (Q1 to Q5); the Go
API is [api.md](api.md). This page is what the code must keep true.

## Key layout

All keys of database `<db>` live under `sqlite/<db>/` in the tenant's MVCC
keyspace:

| Key | Holds |
|---|---|
| `sqlite/<db>/meta` | The meta record: 28 bytes, big-endian: format version (1), page size, page count (uint32 each), generation, change counter (uint64 each). |
| `sqlite/<db>/page/<pgno>` | One page; `<pgno>` is 4 big-endian bytes from 1, so a range lists pages in order. |
| `sqlite/<db>/stage/<commit-id>/page/<pgno>` | A staged page of an oversized commit; `<commit-id>` is 32 lowercase hex characters. Never read as a page. |

The writer lock is `sqlite/<db>/writer` in the **lock service**, which keeps
it under its own internal prefix: it is not a page-store key, it is never
read or written by the Store's Backend, and an MVCC restore never restores
it.

A database name is 1 to 255 bytes with no `/`, no byte below 0x20, and is not
`.` or `..`; the `/` after the name ends it, so no database's keys prefix
another's.

## Invariants

- **One commit is one revision.** A SQL transaction's dirty pages, the
  deletes of the pages it truncated away and the new meta record are applied
  at one MVCC revision, or none of them. A commit with no net change (no dirty
  page that differs from the snapshot, the same page size and count) writes
  no revision.
- **The page store is the only journal.** The VFS reports batch-atomic
  writes, has no `xShmMap` (so SQLite never enters WAL), keeps the rollback
  journal in memory and commits at `xSync`. `PRAGMA synchronous=OFF` and
  `locking_mode=EXCLUSIVE` are refused: either would let SQLite skip the
  commit point.
- **A snapshot is one revision.** `Begin` pins a revision and every read of
  the transaction is page@revision; the binding keeps a connection at
  SHARED after its own commit on that commit's revision.
- **Every commit checks the meta record it read**, atomically with the write
  (a read check), so two commits can never both apply over the same meta
  record. Outside optimistic mode a moved change counter since the snapshot is
  `ErrSnapshotChanged`.
- **Serialized mode (`WithWriterLock`).** Only the transaction that holds the
  writer lock writes. `Reserve` never blocks (`ErrBusy` at once); `Commit`
  checks the lease first (a lost lease is `ErrBusy`, nothing written), and
  sweeps of abandoned stages are fenced by the lock's token, so a writer whose
  lease expired deletes none of the next holder's stages.
- **Optimistic mode (`WithOptimistic`).** No lock. A commit carries every page
  it read, present or absent, as read checks evaluated at apply; one changed
  page, or a moved page size or count, is `ErrSnapshotChanged` and writes
  nothing. Writers on disjoint pages both commit.
- **A Store has a writer mode.** The VFS refuses to open a file over a Store
  with neither a writer lock nor `WithOptimistic` (`ErrNoWriterMode`).
- **Staging.** A commit whose dirty pages exceed the stage threshold (4 MiB by
  default), or whose request would reach the transport request cap (4 MiB,
  the smallest default of gRPC, REST and QUIC), writes its pages under
  `stage/<commit-id>/` in chunks (2 MiB by default) and then publishes them
  with one prefix move that also writes the meta record: one revision. The
  publish carries the database's drop fence and, in optimistic mode, the
  read set as compares. A stage left by a crashed writer is swept by the next
  lock holder; an optimistic commit sweeps optimistic stages older than
  15 minutes before it stages.
- **The prefix move is all or nothing.** `OpMVCCMovePrefix` checks its
  compares, then the live count under the source against `expected_keys`,
  then moves and applies its ops, in one apply. It is proposed only after
  every replica advertises `prefix-move`, and an all-0xff source prefix is
  refused.
- **Restore is one revision that bumps the generation.** A restore through
  the MVCC service that touches any key under `sqlite/<db>/` restores that
  database through `Store.RestoreToRevision`, under its writer lock: the
  target revision's pages and meta record with
  `Generation = max(now, at target) + 1`, in one commit (staged if large).
  Any transaction begun before it is `ErrSnapshotChanged`, and an open
  connection drops its page cache. A database absent at the target revision
  is removed; stage keys are deleted. A database whose lock is held, or that
  changed since the plan, is a restore conflict (an error when forced).
- **Plain writes to `sqlite/` keys are refused.** KV, MVCC single-key, batch,
  entity (entity transactions included) and import writes naming a SQLite key
  fail with `service.SQLiteKeyError`, on the server and embedded, so an
  application cannot overwrite a database's pages by accident. The guard is
  not an access boundary: plain transactions and the prefix move are the calls
  a page store commits with, so they pass, and the server cannot tell a page
  store from another caller that holds those permissions in the same scope.
  Such a caller must leave `sqlite/` keys to the page store. Reads and
  compares are allowed.
- **Creation is gated.** On the server, a commit or publish that puts a
  database's meta record while none is live passes `Admit` first: the
  tenant's `sqlite-vfs` entitlement, then the `sqlite_databases` count cap
  (the system tenant is entitled and uncapped). Each create and drop moves
  the tenant's `sqlite_databases` usage by one. A library user over an
  in-process Backend is not gated.
- **The store stays in the application.** The server holds no Store and runs
  no SQL; it gates and guards the writes a remote Store sends.

## Limits

- **The count cap is a soft bound.** `Admit` and the commit that creates the
  database are not atomic, so two creators can both pass at the cap minus
  one. The tenant's storage quota is the hard bound: a commit, stage write or
  publish past it is `ErrFull` (`SQLITE_FULL`) and leaves the database at its
  last good commit.
- **Read set size.** An optimistic commit's read checks, the meta record,
  truncated-page deletes and a publish's prefixes travel in one request;
  past the transport cap the commit is `ErrReadSetTooLarge` and writes
  nothing.
- **Transports.** A remote Store needs a binary-safe wire: gRPC, Unix, QUIC
  or embedded. REST and MCP carry transaction keys as JSON text and are
  refused by `sdk/go/sqlitevfs.NewBackend` before any page I/O.
- **Page size** is 512 to 65536 bytes, a power of two, fixed at the first
  write; every later write is one whole page.
- **WAL mode** is not supported (Q1).

## Errors

| Error | Cause | VFS result code |
|---|---|---|
| `ErrBusy` | Writer lock held elsewhere, or lease lost before commit. | `SQLITE_BUSY` |
| `ErrSnapshotChanged` | Restore (generation), another writer (change counter), or a failed optimistic read check. | `SQLITE_BUSY_SNAPSHOT` |
| `ErrFull` | Storage quota. | `SQLITE_FULL` |
| `ErrNoWriterMode` | Store with no writer mode. | `SQLITE_CANTOPEN` |
| any other | I/O, transport or validation error. | the call's `SQLITE_IOERR_*` |

Across the wire the server's refusals are structured (`WRITE_GUARD_REFUSED`,
`COMMAND_CONFLICT`, `QUOTA_EXCEEDED`, `ENTITLEMENT_DENIED`) and each SDK
transport rebuilds the typed error, so `ServiceBackend` maps them to
`ErrSnapshotChanged`, `ErrPublishConflict` and `ErrFull` on a remote client
exactly as in process. The CLI exits 5 on `SQLITE_BUSY` and 13 on
`SQLITE_FULL` ([cli.md](cli.md#exit-codes)).

## Configuration

`tenant.default_entitlements.allow_sqlite_vfs` and
`tenant.default_quotas.max_sqlite_databases` set a new tenant's defaults;
the per-tenant values are the entitlement and quota fields of
[api.md](api.md#tenant-entitlement-and-quota). The Store's own options are
code, not configuration.

## Dependencies

`modernc.org/sqlite` (and `modernc.org/libc`) is the engine; modernc's own
`vfs` package is not used. `pkg/sqlitevfs/moderncvfs/abi.go` reads and writes
SQLite's C structures through `unsafe`, so a bump of either module is its own
pull request and must pass `TestVFS_*`. `CGO_ENABLED=0 go build
./pkg/sqlitevfs/...` must keep working: tier 1 has no CGo.

## Testing

`make integration-test-sqlite-vfs` runs the feature's integration target.

| Package | Tests | Proves |
|---|---|---|
| `pkg/sqlitevfs` | `TestStore*`, `TestTxn*`, `TestOptimistic*`, `TestStoreRestoreToRevision_*`, `admission_test.go`, `keyguard_test.go`, `store_limits_test.go` | Page store, staging, both writer modes, restore, the creation gate, the key guard, the request cap. |
| `pkg/sqlitevfs/moderncvfs` | `TestVFS_*` | Stock SQLite: one revision per commit, WAL never entered, `SQLITE_BUSY`, `SQLITE_BUSY_SNAPSHOT`, `SQLITE_FULL`, `VACUUM` staged, disjoint optimistic writers. |
| `pkg/server` | `TestSQLiteVFSWiring_*`, `TestSQLiteVFSQuota_*`, `TestSQLiteVFSBinding_*`, `TestSQLiteVFSRestore_*`, `TestSQLiteAdmit*`, `TestSQLiteVFSAdmission_*` | The server path on the prefix, volume and raft isolation types. |
| `sdk/go/sqlitevfs` | `TestClientBackend_*`, `TestClientWriterLock_*` | The SDK adapters and the rebuilt typed errors. |
| `cmd/qrdb` | `TestSQLiteCmd_*` | The CLI verbs, flags and exit codes. |
| `test/integration` | `TestSQLiteVFS_CLI_StandalonePerProtocol`, `TestSQLiteVFS_CLI_RaftPerProtocol` | End to end per transport, standalone and Raft: create, multi-page blob, optimistic update, staged commit, writer contention, restore, tenant quota, and the REST and MCP refusal. |

Run the unit tests with `-tags=codec_json,raft`.
