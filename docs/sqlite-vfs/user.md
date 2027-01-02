# SQLite VFS — User Guide

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

Tier 1 of the SQLite VFS backend ([architecture](architecture.md)) runs a
stock SQLite application on qrdb's MVCC store: package
`pkg/sqlitevfs/moderncvfs` registers VFS `qrdb` on the pure-Go
`modernc.org/sqlite` driver (no CGo), and package `pkg/sqlitevfs` keeps each
database file as pages under `sqlite/<db>/` in an MVCC keyspace. This page
covers using it from Go, against a remote server through the Go SDK or
in process; [cli.md](cli.md) covers `qrdb sqlite`, [api.md](api.md) the Go
API in full and [engineering.md](engineering.md) the contracts. A runnable
example is `ExampleRegister` in `pkg/sqlitevfs/moderncvfs/example_test.go`.

## Quick start

From nothing to a first working call, with a running node (see
[../firstboot/user.md](../firstboot/user.md)):

```bash
make build                                   # writes bin/qrdbd and bin/qrdb
bin/qrdb sqlite exec app.db "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)"
bin/qrdb sqlite exec app.db "INSERT INTO t (v) VALUES ('hello')"
bin/qrdb sqlite query app.db "SELECT id, v FROM t"
```

`bin/qrdb` uses the `unix` transport by default, at
`/var/run/qrdbd/qrdbd.sock`. If the node is not listening there, name the
transport and address, for example gRPC on its default port:

```bash
bin/qrdb --transport grpc --server localhost:63003 sqlite query app.db "SELECT id, v FROM t"
```

The verbs, their flags and exit codes, and the database name rules are in
[cli.md](cli.md).

For a first Go program, read `ExampleRegister`: it builds a backend with
`sqlitevfs.NewMVCCBackend(ms)`, a Store with
`sqlitevfs.NewStore(backend, "app.db", sqlitevfs.WithOptimistic())`, registers
it with `moderncvfs.Register`, and opens
`sql.Open(moderncvfs.DriverName, "file:app.db?vfs=qrdb")`.

## Setup over the Go SDK

An application that talks to a qrdb server keeps the Store on its side and
reaches the server through a Go SDK client, on the gRPC, QUIC, Unix or
embedded transport. Package `sdk/go/sqlitevfs` is all it imports:

1. `sqlitevfs.NewBackend(client.MVCC(), client.Transaction())`: the
   Backend over the client's MVCC and transaction services.
2. `sqlitevfs.NewWriterLock(client.Lock(), holderID, ttl)`: the writer lock
   over the client's lock service, held by `holderID` with a lease of `ttl`.
3. `sqlitevfs.NewStore(backend, "app.db", sqlitevfs.WithWriterLock(w))`, or
   `sqlitevfs.WithOptimistic()` instead of the lock, then
   `sqlitevfs.Register(open)` and
   `sql.Open(sqlitevfs.DriverName, "file:app.db?vfs=qrdb")`, as in steps 2
   to 4 below.

The caller needs the permissions of `qrdb sqlite exec`, listed in
[cli.md](cli.md#permissions); creating a new database also needs the tenant's
`sqlite-vfs` entitlement (see
[Entitlement and count cap](#entitlement-and-count-cap)). The refusals and the
names the package mirrors are in [From an SDK client](#from-an-sdk-client).

## Setup in process

1. Build a `sqlitevfs.Backend`:
   - `sqlitevfs.NewMVCCBackend(store)` over a local `pkg/mvcc` store, or
   - `sqlitevfs.NewServiceBackend(kv, txn)` over a scope's MVCC and
     transaction services (an embedded server's).
2. Build one `sqlitevfs.Store` per database file with
   `sqlitevfs.NewStore(backend, "app.db", opts...)`. Pass one of the two
   concurrency options; a Store with neither is refused when SQLite opens
   the file (`sqlitevfs.ErrNoWriterMode`, so `SQLITE_CANTOPEN`):
   - `sqlitevfs.WithWriterLock(w)`: serialized writers through a lock
     (`sqlitevfs.NewLockServiceWriter` over the server's lock service), so
     a second writer gets `SQLITE_BUSY` at `BEGIN IMMEDIATE` or its first
     write;
   - `sqlitevfs.WithOptimistic()`: no lock; a commit is refused when a page it
     read changed or another commit changed the page count, so writers on
     disjoint pages of a file that keeps its size both commit.

   Further options:
   - `sqlitevfs.WithStageThreshold(n)`: the dirty bytes above which a commit
     stages its pages and publishes them in one move (default 4 MiB);
   - `sqlitevfs.WithStageChunkBytes(n)`: the most page bytes one staging
     commit writes (default 2 MiB);
   - `sqlitevfs.WithStageCleanupTimeout(d)`: how long a failed staged commit
     may spend deleting its stage (default 30 s);
   - `sqlitevfs.WithOptimisticStageAge(d)`: how long the stage of an
     optimistic commit is kept before a later writer removes it as abandoned
     (default 15 min).
3. Register a `moderncvfs.Opener` with `moderncvfs.Register(open)`. The
   binding calls it with the URI's file name and every URI parameter, and
   uses the `*sqlitevfs.Store` it returns. Registration is once per
   process; `moderncvfs.Unregister()` removes it.
4. Open the database with `sql.Open(moderncvfs.DriverName, "file:app.db?vfs=qrdb")`.

## The URI

`file:<name>?vfs=qrdb[&param=value...]`. The binding interprets no
parameter itself; it hands them all to the Opener. By convention
`qrdb_concurrency` (`moderncvfs.ConcurrencyParam`) chooses the Store's
concurrency mode, for example `qrdb_concurrency=optimistic` for
`sqlitevfs.WithOptimistic`. What values an Opener accepts is up to it.

## Journal mode

The VFS keeps SQLite's rollback journal in memory and never stores it. Each
commit is one atomic batch of pages plus the meta record. WAL mode is not
supported (decision [Q1](../decisions/sqlite-vfs-build.md#q1-wal-mode-support)):
the VFS refuses WAL files
(`pkg/sqlitevfs/moderncvfs/vfs.go`, `classify`), so leave `journal_mode` at
its default and do not set `PRAGMA journal_mode=WAL`.

The VFS also refuses:

- `PRAGMA synchronous=OFF`. `NORMAL`, `FULL` and `EXTRA` are accepted.
- `PRAGMA locking_mode=EXCLUSIVE`. An attached database in that mode fails with
  `SQLITE_IOERR_LOCK` at its next transaction.
- One transaction that writes this database and another attached one. It fails
  with `SQLITE_ERROR` and publishes nothing here.

## Result codes

| Code | Meaning | What the application does |
|---|---|---|
| `SQLITE_BUSY` | Another writer holds the writer lock (`WithWriterLock`), or the lock's lease was lost at commit. | The normal busy-retry path: retry the transaction. |
| `SQLITE_BUSY_SNAPSHOT` | The database moved under the transaction: another writer committed since its snapshot (in optimistic mode: changed a page this one read, or the page count), or a restore replaced the database (its generation changed). Nothing was written. | Roll back and run the transaction again; the next one reads the current pages. |
| `SQLITE_FULL` | The commit would pass the tenant's storage quota. Nothing was written. | Free space or raise the quota; retrying does not help. |

The extended code `SQLITE_BUSY_SNAPSHOT` is 517; `code & 0xff` is
`SQLITE_BUSY`, so a busy handler that checks the primary code covers both.

## CLI transports

`qrdb sqlite` needs a binary-safe transaction and range wire, because page
keys and values are raw bytes. It refuses the REST and MCP transports before
it writes anything: their keys are JSON strings, so they carry only UTF-8
keys. The transports it takes, with their addresses and flags, are in
[cli.md](cli.md#connection).

## Restore

A restore to a revision through a scope's MVCC service
(`RestoreToRevision`, the CLI's `qrdb kv restore`) that changes any key
under `sqlite/<db>/` restores that database through its page store
(`Store.RestoreToRevision`) in one commit that writes the target revision's pages and meta record and bumps the
generation past every generation it has had. This holds on every isolation
type (prefix, volume and raft). A transaction or connection open across the
restore gets `SQLITE_BUSY_SNAPSHOT`; the next one reads the restored pages.
A database that did not exist at the target revision is removed. A dry
run changes nothing, and a restore that touches no `sqlite/` key changes no
SQLite database. A restore that fails part way can leave the keys and
databases it had already written restored. Stage keys left by abandoned commits are deleted by the restore.
Keys outside `sqlite/` are restored by the MVCC service as before. A
database whose writer lock is held, or that a writer changes meanwhile, is
reported as a conflict and left as it is; a forced restore returns the
error instead.

## Limits

- **Reads**: page-cache-warm reads are local; a cold read over a remote backend
  is one round trip per read-ahead batch of 256 KiB. Read-heavy workloads suit it best.
- **Writes**: every commit is one proposal carrying its dirty pages. A
  one-row update writes at least one whole page plus its B-tree ancestors,
  so a hot single-row write loop is an order of magnitude slower than local
  SQLite. Batch writes into fewer, larger transactions.
- Page size is set per database at creation (`PRAGMA page_size`); larger
  pages mean fewer proposal entries and more read amplification.

## Entitlement and count cap

Creating a new database is gated by `sqlitevfs.Admit`: the tenant needs the
`sqlite-vfs` entitlement and a free slot under its SQLite-database count
cap; an existing database opens with neither. The system tenant is always
entitled and has no count cap. An operator sets them with the
commands in [cli.md](cli.md#tenant-settings). A library user calling `NewStore` over an embedded Backend is not gated. The server gates the
write that creates a database on its services of every isolation type: a
commit or staged publish that puts a database's meta record while none is
live is refused with the entitlement or quota error and writes nothing, and
each create and drop moves the tenant's `sqlite_databases` usage by one.

## From an SDK client

Package `sdk/go/sqlitevfs` opens a Store over a remote qrdb server.
`sqlitevfs.NewBackend(mvcc, txn)` takes a `transport.MVCCClient` and a
`transport.TransactionClient`; `NewWriterLock(lockClient, holderID, ttl)`
gives the lock-based writer mode. A `ttl` of 0 is `DefaultWriterLockTTL`
(30 s), and one under a second is refused. `NewStore`, `WithOptimistic`,
`WithWriterLock`, `WithStageThreshold`, `ValidateDatabaseName`, `Register`,
`VFSName`, `ConcurrencyParam`, `DriverName` and the types `Backend`, `Store`,
`Option`, `WriterLock` and `Opener` mirror the library API above. The other
options are in `pkg/sqlitevfs` only. `NewBackend`
refuses a nil client (`ErrNilBackend` of `pkg/sqlitevfs`) and the REST and MCP
transports (`*UnsupportedTransportError`), for the same binary-key reason as
the CLI. `qrdb sqlite` is built on it.
