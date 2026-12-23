# SQLite VFS — CLI

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

`qrdb sqlite` runs SQL against SQLite databases stored on a server. The SQLite
engine runs inside the CLI. Every verb needs a running server.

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
| `--transport` | `unix` | `unix`, `grpc` or `quic`. `rest` and `mcp` are refused |
| `--server` | detected | Server address. Without it the CLI uses `/var/run/qrdbd/qrdbd.sock` when present, else gRPC on `localhost:63003` |
| `--database` | server default | The qrdb database that holds the SQLite database |
| `--ca-file`, `--cert-file`, `--key-file` | none | TLS files |
| `--output` | `table` | `table`, `json` or `yaml` |
| `--timeout` | `10s` | Time limit of the command |

## exec

Creates the database when it does not exist.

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

| Flag | Type | Default | Meaning |
|---|---|---|---|
| `--revision` | int64 | required | Revision to return to |
| `--dry-run` | bool | `false` | Print the plan and write nothing |
| `--force` | bool | `false` | Overwrite keys changed since the plan. A held writer lock is still an error |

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
| 1 | Any other failure, including a restore with conflicts |
| 5 | The database is busy. Run the command again |
| 13 | A tenant quota is full. Nothing was written |

## Permissions

| Verb | Permissions |
|---|---|
| `exec`, `query` | `transaction:execute`, `kv:put`, `kv:get`, `kv:delete`, `mvcc:current_revision`, `mvcc:get_at_revision`, `mvcc:range`, `mvcc:move_prefix`, `locks:acquire`, `locks:extend`, `locks:release` |
| `restore` | `mvcc:restore` |

Opening a gRPC, QUIC or Unix connection also needs `admin:health`.

## Tenant settings

| Command | Default | Effect |
|---|---|---|
| `qrdb tenant set-entitlement <id> --allow-sqlite-vfs` | `false` | Lets the tenant create SQLite databases |
| `qrdb tenant update-quotas <id> --max-sqlite-databases N` | `0` | Caps how many it has; 0 or -1 is unlimited |

Each command replaces the tenant's whole set. Repeat the settings to keep: a
flag left out is stored as its default.

```
qrdb tenant set-entitlement acme --isolation-modes prefix --allow-sqlite-vfs
qrdb tenant update-quotas acme --max-sqlite-databases 5 --max-storage-bytes 1073741824
```
