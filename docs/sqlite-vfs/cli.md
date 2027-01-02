# SQLite VFS — CLI

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

`qrdb sqlite` runs SQL against SQLite databases whose pages live in the
server's MVCC store under `sqlite/<db>/`. The CLI imports only the Go SDK
(`sdk/go/sqlitevfs`); the SQLite engine runs inside the CLI, and every page
read and commit goes to the server. Every verb needs a running server.

| Verb | Purpose |
|---|---|
| `qrdb sqlite exec <db> <sql>` | Run SQL that returns no rows |
| `qrdb sqlite query <db> <sql>` | Run a query and print its rows |
| `qrdb sqlite restore <db>` | Return a database to an earlier revision |

`<db>` is a name, not a path: 1 to 255 bytes with no `/` and no control
characters, and not `.`, `..` or `:memory:`.

## Connection

| Flag | Default | Meaning |
|---|---|---|
| `--transport` | `unix` | `unix`, `grpc` or `quic`. `rest` and `mcp` are refused before anything is read or written: their wires carry keys as JSON text, and page keys are raw bytes |
| `--server` | transport default | Server address. The defaults are `/var/run/qrdbd/qrdbd.sock` for `unix`, `localhost:63003` for `grpc` and `localhost:63004` for `quic`. A bare `host:port` is read as a socket path while `--transport` is `unix`: pass `--transport grpc` or `--transport quic` with it |
| `--database` | server default | The qrdb database that holds the SQLite database |
| `--ca-file`, `--cert-file`, `--key-file` | none | TLS files |
| `--output` | `table` | `table`, `json` or `yaml` |
| `--timeout` | `10s` | Time limit of the command |

## exec

Creates the database when it does not exist. That needs the tenant's
`sqlite-vfs` entitlement and a free slot under its SQLite-database count cap
([Tenant settings](#tenant-settings)).

| Flag | Type | Default | Meaning |
|---|---|---|---|
| `--concurrency` | string | `lock` | `lock` takes the writer lock; `optimistic` checks the pages read at commit |
| `--stage-threshold` | int | `0` | Dirty bytes above which a commit is staged; 0 uses the 4 MiB default. A negative value is refused |

```
qrdb sqlite exec app.db "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)"
qrdb --transport grpc --server qrdb.example.com:63003 \
  sqlite exec app.db "INSERT INTO t (name) VALUES ('alice'), ('bob')"
```

Table output is `2 rows affected`. JSON and YAML carry `rows_affected`.

## query

Takes the same flags as `exec`.

```
qrdb sqlite query app.db "SELECT id, name FROM t"
qrdb --output json sqlite query app.db "SELECT id, name FROM t"
```

| Output | Rows | NULL | Blob |
|---|---|---|---|
| `table` | One line per row | `NULL` | `X'FF80'` |
| `json`, `yaml` | `columns`, and `rows` with cells in column order | null | Base64 |

## restore

Returns every key of the database to the value it held at the revision by
writing it again; committed history is never discarded. The server does this
in one revision, so a connection open across the restore gets
`SQLITE_BUSY_SNAPSHOT` and the next one reads the restored pages.

| Flag | Type | Default | Meaning |
|---|---|---|---|
| `--revision` | int64 | required | Revision to return to |
| `--dry-run` | bool | `false` | Print the plan and write nothing |
| `--force` | bool | `false` | Overwrite keys changed since the plan. With `--force`, a writer lock held by another client is an error; without it, the database is reported as a conflict |

```
qrdb sqlite restore app.db --revision 1042 --dry-run
qrdb sqlite restore app.db --revision 1042
```

Table output lists `ACTION`, `KEY`, `FROM-REV` and `TO-REV`, then a summary
line, then any conflicts. Without `--force`, a conflict leaves the database as
it is and the command exits 1. `qrdb kv revision` prints the current revision.

## Exit codes

| Code | Meaning |
|---|---|
| 0 | Success |
| 1 | Any other failure: a refused transport, an invalid name or flag, a restore with conflicts, or a permission, entitlement or count-cap refusal |
| 5 | The database is busy: another writer holds it, its lease was lost, or (with `--concurrency optimistic`, or after a restore) the database moved under the transaction. Run the command again |
| 13 | A tenant quota is full. Nothing was written |

## Writer lock holder

With `--concurrency lock` the CLI holds the writer lock as
`qrdb-cli/<hostname>/<pid>` with the default 30 s lease, and keeps one
connection open per invocation.

## Permissions

`exec` and `query` work with a tenant identity that holds these permissions:
`transaction:execute`, `kv:put`, `kv:get`, `kv:delete`, `mvcc:current_revision`,
`mvcc:get_at_revision`, `mvcc:range`, `mvcc:get_revision`, `mvcc:move_prefix`,
`locks:acquire`, `locks:extend`, `locks:release`, `locks:status` and
`locks:list`. `restore` needs `mvcc:restore`.

Opening a gRPC, QUIC or Unix connection needs no further permission. It runs a
health check, which needs no login.

## Tenant settings

| Command | Default | Effect |
|---|---|---|
| `qrdb tenant set-entitlement <id> --allow-sqlite-vfs` | `false` | Lets the tenant create SQLite databases |
| `qrdb tenant update-quotas <id> --max-sqlite-databases N` | `0` | Caps how many it has; 0 or -1 is unlimited |

The server configuration sets both for tenants that have no settings of their
own: `tenant.default_entitlements.allow_sqlite_vfs` (default `false`) and
`tenant.default_quotas.max_sqlite_databases` (default `0`).

Each command builds the tenant's whole set from its flags. Repeat the settings
to keep: a flag left out is sent as its default.

```
qrdb tenant set-entitlement acme --isolation-modes prefix --allow-sqlite-vfs
qrdb tenant update-quotas acme --max-sqlite-databases 5 --max-storage-bytes 1073741824
```
