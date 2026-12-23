# SQLite VFS Backend — Architecture

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

<!--
Copyright 2026 Jeremy Hahn

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

qrdb stores SQLite databases. The application runs the SQLite engine, with
its own schema, triggers and query plans; qrdb replaces the local database
file with pages in an MVCC keyspace.

| Page | Covers |
|---|---|
| [user.md](user.md) | Tasks with the CLI |
| [cli.md](cli.md) | `qrdb sqlite` verbs and flags |
| [usage.md](usage.md) | Opening a database from Go |
| [engineering.md](engineering.md) | Exported surface, errors, configuration, tests |
| [api.md](api.md) | Server calls on each transport |

## What is built

| Consumer | How | State |
|---|---|---|
| Go applications | `sdk/go/sqlitevfs` over an SDK client, or `pkg/sqlitevfs/moderncvfs` over a local store or an embedded server's services; pure Go on `modernc.org/sqlite` | Built |
| Operators | `qrdb sqlite exec`, `query` and `restore` | Built |
| `mattn/go-sqlite3` applications | A binding in its own Go module | Not built |
| Other languages | A loadable extension that registers the VFS | Not built |
| Unmodified binaries | An `LD_PRELOAD` shim or a FUSE mount | Not built |

A binding that needs CGo lives in its own Go module: CGo does not enter the
root module.

## Structure

```
┌────────────────────────────────────────────────────────┐
│ Client process                                         │
│   SQLite engine — parser, planner, B-tree, page cache  │
│        │  xRead / xWrite / xSync / xLock               │
│        ▼                                               │
│   VFS "qrdb"          pkg/sqlitevfs/moderncvfs         │
│        ▼                                               │
│   page store          pkg/sqlitevfs (Store, Txn)       │
│     reads:  page at the snapshot revision              │
│     writes: dirty pages, committed as one batch        │
│     lock:   writer lock, or a read set checked at commit│
└────────┬───────────────────────────────────────────────┘
         │ gRPC / Unix / QUIC / embedded
         ▼
   qrdbd — key guard, creation gate, restore hook → MVCC store
```

The page store runs in the client. The server sees transactions, ranges,
prefix moves and locks; it never parses SQL. REST and MCP are refused: their
keys are JSON strings, and page keys are raw bytes.

## Keyspace

Each database owns the keys under `sqlite/<db>/` in its qrdb database:

```
sqlite/<db>/meta                             page size, page count, format version, generation, change counter
sqlite/<db>/page/<pgno>                      one page; <pgno> is 4 big-endian bytes
sqlite/<db>/stage/<commit-id>/page/<pgno>    a staged page of a large commit, never read as a page
```

The writer lock is `sqlite/<db>/writer` in the lock service, not in the page
keyspace.

Only the page store writes these keys. Plain KV, MVCC, batch and entity
writes to them are refused, so no client can tear a page image.

## Reads

A transaction pins the current MVCC revision when SQLite takes its SHARED
lock. Every page is read at that revision, so the transaction sees one
snapshot and the server holds no state for it. After its own commit, a
connection that stays at SHARED reads at that commit's revision.

Three caches keep reads off the network:

- SQLite's page cache, kept while the change counter in page 1 is unchanged.
- Up to 64 MiB of snapshot pages for each transaction.
- Read-ahead: over the server's services, a sequential read fetches 256 KiB
  of pages in one call.

The page store serves the change counter from the meta record in serialized
mode, and a new value for each transaction in optimistic mode. A connection
that sees another generation gets a counter it was never served before, so a
restore always drops SQLite's cached pages.

## Writes

SQLite's writes stay in the transaction's buffer. At `xSync` the dirty pages
and the meta record commit as one atomic batch at one revision. A rollback
drops the buffer.

SQLite's rollback journal is held in memory by the VFS and never stored, so
there is no hot journal to recover. WAL is refused
([Q1](../decisions/sqlite-vfs-build.md#q1-wal-mode-support)). Temporary files
use the operating system's VFS.

A commit larger than the stage threshold (4 MiB by default) first writes its
pages in chunks under a stage prefix. One prefix move then publishes them,
together with the meta record and the deletes of truncated pages, at one
revision
([Q2](../decisions/sqlite-vfs-build.md#q2-checkpointvacuum-chunking)). In a
cluster the move needs the `prefix-move` cluster feature. A later writer
deletes the stage keys a crashed writer left.

A SQLite transaction that writes this database and another attached file is
refused and rolled back: the two cannot commit atomically.

## Concurrency

Each open chooses one mode
([Q3](../decisions/sqlite-vfs-build.md#q3-multi-writer-default-and-how-sqlite_busy-surfaces)).
A page store with neither mode is refused when SQLite opens the file.

- **Serialized**: the first write takes the writer lock without waiting. A
  second writer gets `SQLITE_BUSY` at once. The lock has a lease, and a commit
  whose lease was lost fails with `SQLITE_BUSY` and writes nothing. This is
  the default of `qrdb sqlite`.
- **Optimistic**: no lock. The commit carries the pages the transaction read
  and is refused with `SQLITE_BUSY_SNAPSHOT` when one of them changed.
  Writers on disjoint pages both commit.

## Durability and consistency

The client sends no write mode and no read consistency level: the server's
defaults apply to every page read and commit. `PRAGMA synchronous=OFF` is
refused, because a commit is acknowledged only when the server has accepted
it.

## Restore

Restoring a key range to an earlier revision restores each SQLite database it
touches whole, in one commit under the database's writer lock, and raises the
database's generation
([Q4](../decisions/sqlite-vfs-build.md#q4-backup-restore-and-pitr-interplay)).
A transaction open across the restore cannot commit: it gets
`SQLITE_BUSY_SNAPSHOT`. See [usage.md](usage.md#restore).

## Admission and quota

Creating a database needs the `sqlite-vfs` entitlement and a free slot under
the tenant's `sqlite_databases` cap
([Q5](../decisions/sqlite-vfs-build.md#q5-quota-and-entitlement-accounting)).
The server checks both on the write that stores a meta record while none is
live, and reserves the slot before that write commits. A refused create writes
nothing. An existing database opens with neither. The system tenant is exempt.

Pages count toward the tenant's storage quota like other keys. A commit past
it fails with `SQLITE_FULL` and writes nothing.

## Costs

- A cached read is local. A cold random read is one round trip.
- Every commit carries whole pages. A one-row update writes at least one page
  plus the B-tree pages it changes, so many small transactions are slow.
- A larger page size means fewer keys in each commit and more bytes read for
  each row.

## Non-goals

- A virtual-table gateway over qrdb's own data. It cannot host an
  application's schema.
- SQL dialect compatibility. The MySQL and PostgreSQL wire protocols cover it.
- A SQLite file on the server's disk. Only SQLite, through this VFS, reads the
  page store.
