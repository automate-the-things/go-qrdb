# SQLite VFS — CLI

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-07
> Conflicts with this document are defects. Fix them here first.

Command group: `qrdb sqlite`. It runs SQL on a SQLite database whose pages
live in the server's MVCC store under `sqlite/<db>/`, opened through VFS
`qrdb` over the connected transport. The CLI imports only the Go SDK
(`sdk/go/sqlitevfs`); the Store and the SQLite engine run in the CLI
process, and every page read and commit goes to the server.

All verbs take the root transport and authentication flags. The transport
must be `grpc`, `quic` or `unix`: `rest` and `mcp` are refused before
anything is read or written, because their transaction and range wires carry
keys as JSON text and page keys are raw bytes.

`<db>` is the database name: non-empty, at most 255 bytes, no `/`, no NUL
or other byte below 0x20, not `.` or `..`, and not `:memory:` (SQLite
reserves it for an in-memory database).

## `qrdb sqlite exec <db> <sql>`

Executes one SQL statement and prints the rows it affected
(`N rows affected`; with `--output json` or `yaml`, `rows_affected`).
Creating a database (the first write to a name with no meta record) needs
the tenant's `sqlite-vfs` entitlement and a free slot under its
SQLite-database count cap.

Flags:

| Flag | Default | Meaning |
|---|---|---|
| `--concurrency` | `lock` | `lock`: one writer holds the database's writer lock; `optimistic`: no lock, a commit checks the pages it read. |
| `--stage-threshold` | `0` | Bytes of dirty pages above which a commit is staged and published in one revision; `0` is the store's default (4 MiB). |

```bash
qrdb --transport grpc sqlite exec app.db "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)"
qrdb --transport grpc sqlite exec app.db "INSERT INTO t(v) VALUES ('a')" --concurrency optimistic
```

## `qrdb sqlite query <db> <sql>`

Runs a query and prints its rows: a table by default (a NULL as `NULL`, a
blob as `X'..'`), or `columns` and `rows` with `--output json` or `yaml`
(a blob base64-encoded). Flags as `exec`.

```bash
qrdb --transport quic sqlite query app.db "SELECT id, v FROM t" --output json
```

## `qrdb sqlite restore <db> --revision <rev>`

Returns every key of the database (`sqlite/<db>/`) to the value it held at
MVCC revision `<rev>` by proposing new writes, as `qrdb kv restore --prefix`
does: committed history is never discarded. The server restores the
database through its page store in one revision that bumps its generation,
so a connection open across the restore gets `SQLITE_BUSY_SNAPSHOT` and the
next one reads the restored pages. Needs `mvcc:restore`.

| Flag | Default | Meaning |
|---|---|---|
| `--revision` | required | Target MVCC revision. |
| `--dry-run` | `false` | Compute and print the plan without writing. |
| `--force` | `false` | Apply the plan unconditionally, overwriting keys modified since it was computed. |

Without `--force`, a key modified since the plan was computed is left
untouched and reported as a conflict, and the command exits 1.

```bash
qrdb --transport unix sqlite restore app.db --revision 1842 --dry-run
```

## Exit codes

| Code | Meaning |
|---|---|
| 0 | Success. |
| 1 | Any other error: a refused transport, an invalid name or flag, a restore that left conflicts, a permission, entitlement or count-cap refusal. |
| 5 | `SQLITE_BUSY`: another writer holds the database, its lease was lost, or (with `--concurrency optimistic`, or after a restore) the database moved under the transaction. Retry. |
| 13 | `SQLITE_FULL`: the commit would pass the tenant's storage quota; nothing was written. |

## Writer lock holder

With `--concurrency lock` the CLI holds the writer lock as
`qrdb-cli/<hostname>/<pid>` with the default 30 s lease, and keeps one
connection open per invocation, so a statement and the next share one page
cache and never contend with each other.
