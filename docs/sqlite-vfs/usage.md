# SQLite VFS — Using It from Go

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

A Go application opens a qrdb-backed SQLite database through `database/sql`,
with no CGo. For the full exported surface see
[engineering.md](engineering.md).

## Over an SDK client

Package `github.com/jeremyhahn/go-qrdb/sdk/go/sqlitevfs` opens databases on a
server. `client` is an SDK client connected over gRPC, Unix, QUIC or the
embedded transport. REST and MCP are refused with
`*sqlitevfs.UnsupportedTransportError`.

```go
open := func(ctx context.Context, name string, params url.Values) (*sqlitevfs.Store, error) {
	backend, err := sqlitevfs.NewBackend(client.MVCC(), client.Transaction())
	if err != nil {
		return nil, err
	}
	if params.Get(sqlitevfs.ConcurrencyParam) == "optimistic" {
		return sqlitevfs.NewStore(backend, name, sqlitevfs.WithOptimistic())
	}
	w, err := sqlitevfs.NewWriterLock(client.Lock(), "app-1", 0)
	if err != nil {
		return nil, err
	}
	return sqlitevfs.NewStore(backend, name, sqlitevfs.WithWriterLock(w))
}
if err := sqlitevfs.Register(open); err != nil {
	return err
}
db, err := sql.Open(sqlitevfs.DriverName, "file:app.db?vfs=qrdb")
```

- `Register` works once per process. A second call fails.
- Give each process its own writer-lock holder id.
- A TTL of 0 uses the 30 s default lease. A TTL under one second is refused.

## Over a local store or an embedded server

Use `pkg/sqlitevfs` for the store and `pkg/sqlitevfs/moderncvfs` for the
binding. `ExampleRegister` in `pkg/sqlitevfs/moderncvfs/example_test.go` runs.

1. Build a `sqlitevfs.Backend`:
   - `sqlitevfs.NewMVCCBackend(store)` over a `pkg/mvcc` store of which it is
     the only writer, or
   - `sqlitevfs.NewServiceBackend(kv, txn)` over a scope's MVCC and
     transaction services.
2. Build a `sqlitevfs.Store` with `sqlitevfs.NewStore(backend, name, opts...)`.
3. Register a `moderncvfs.Opener` with `moderncvfs.Register`.
4. Open the database with `sql.Open(moderncvfs.DriverName, "file:app.db?vfs=qrdb")`.

`moderncvfs.Unregister` removes the VFS. No connection may be open.

## Concurrency mode

Every Store needs exactly one mode. A Store with neither is refused when
SQLite opens the file, with `SQLITE_CANTOPEN`.

| Option | Behaviour |
|---|---|
| `WithWriterLock(w)` | One writer at a time. A second writer gets `SQLITE_BUSY` at `BEGIN IMMEDIATE` or its first write. |
| `WithOptimistic()` | No lock. A commit is refused only when a page it read has changed. |

## The URI

`file:<name>?vfs=qrdb[&param=value...]`. The binding passes every parameter
to the Opener and interprets none. `qrdb_concurrency`
(`ConcurrencyParam`) is the conventional name for the concurrency mode; the
Opener decides which values it accepts.

SQLite's own `mode` parameter works: `mode=ro` and `mode=rw` fail with
`SQLITE_CANTOPEN` when the database does not exist, and `mode=rwc`, the
default, creates it.

## Pragmas

| Pragma | Behaviour |
|---|---|
| `page_size` | Set it before the first write. The size is fixed after that. |
| `journal_mode=WAL` | Not supported. Leave the default. |
| `synchronous` | `NORMAL`, `FULL` or `EXTRA`. `OFF` is refused. |
| `locking_mode=EXCLUSIVE` | Refused. |

One transaction cannot write a qrdb database and another attached file. The
commit is refused and rolled back.

## Result codes

| Code | Meaning | What the application does |
|---|---|---|
| `SQLITE_BUSY` (5) | Another writer holds the writer lock, or this writer's lease was lost before commit. | Retry the transaction. |
| `SQLITE_BUSY_SNAPSHOT` (517) | The database changed under the transaction: another writer committed, or a restore replaced it. Nothing was written. | Roll back and run the transaction again. |
| `SQLITE_FULL` (13) | The commit would pass a tenant quota. Nothing was written. | Free space or raise the quota. Retrying does not help. |
| `SQLITE_CANTOPEN` (14) | The Opener failed, the Store has no concurrency mode, or the database does not exist and `mode` forbids creating it. | Fix the configuration. |

`517 & 0xff` is `SQLITE_BUSY`, so a handler that checks the primary code
covers both busy codes. After a failed commit the connection ignores further
writes until the transaction ends.

## Restore

A restore to a revision that changes a key under `sqlite/<db>/` restores that
database whole: `qrdb sqlite restore`, `qrdb kv restore`, or
`RestoreToRevision` on the MVCC client. It holds on every isolation type.

- One commit writes the target revision's pages and meta record and raises the
  generation.
- A transaction open across the restore gets `SQLITE_BUSY_SNAPSHOT`. The next
  one reads the restored pages.
- A database that did not exist at the target revision is removed.
- Stage keys left by abandoned commits are deleted.
- Keys outside `sqlite/` are restored first, key by key.
- A database whose writer lock is held, or that a writer changes meanwhile, is
  reported as a conflict and left as it is. A forced restore returns the error
  instead.
- A dry run changes nothing.

## Entitlement and count cap

The server checks the `sqlite-vfs` entitlement and the database count cap when
a commit creates a database; see
[engineering.md](engineering.md#configuration). A Store over a local
`pkg/mvcc` store has no server in front of it and is not checked. An
application can call `sqlitevfs.Admit` itself.
