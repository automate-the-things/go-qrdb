# SQLite VFS — User Guide

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

Store SQLite databases in qrdb and use them with ordinary SQLite SQL. To open
one from a Go program, see [usage.md](usage.md).

## Before you start

- A running, unsealed server that you can reach with the `qrdb` CLI over a
  Unix socket, gRPC or QUIC.
- On a clustered server, `raft.sm_type: mvcc` in the server's configuration.
  A standalone server needs nothing extra.
- For a tenant, permission to create SQLite databases. An administrator grants
  it:

  ```
  qrdb tenant set-entitlement acme --isolation-modes prefix --allow-sqlite-vfs
  ```

  This command replaces all of the tenant's entitlements, so include the ones
  it already has.

## Create a database

The first write creates it:

```
qrdb sqlite exec app.db "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)"
qrdb sqlite exec app.db "INSERT INTO t (name) VALUES ('alice'), ('bob')"
```

## Read it

```
qrdb sqlite query app.db "SELECT * FROM t"
```

Add `--output json` for scripts.

## Check it

```
qrdb sqlite query app.db "PRAGMA integrity_check"
```

A healthy database answers `ok`.

## Write from several places

One writer works at a time. A second one fails at once with exit code 5; run
it again. When writers seldom touch the same data, let them work side by side:

```
qrdb sqlite exec app.db "UPDATE t SET name = 'carol' WHERE id = 2" --concurrency optimistic
```

## Undo changes

1. Before a risky change, note the revision:

   ```
   qrdb kv revision
   ```

2. To go back, preview and then restore:

   ```
   qrdb sqlite restore app.db --revision 1042 --dry-run
   qrdb sqlite restore app.db --revision 1042
   ```

The whole database returns to that revision. The server must still keep that
revision's history.

## Limit a tenant

```
qrdb tenant update-quotas acme --max-sqlite-databases 5
```

This command replaces all of the tenant's quotas, so include the ones it
already has. Databases above a lowered cap stay usable; new ones are refused.

## Get good speed

- Put many rows in one transaction. Each commit sends whole pages, so many
  small commits are slow.
- For large values, set a larger page size before the first write from a Go
  program, with `PRAGMA page_size`.

## Troubleshooting

| Problem | Cause | Fix |
|---|---|---|
| Exit code 5, "is busy" | Another writer has the database, or it changed under you | Run the command again |
| Exit code 13 | A quota is full | Delete data or raise the quota |
| Refused for the `rest` or `mcp` transport | They cannot carry SQLite pages | Use `--transport unix`, `grpc` or `quic` |
| Permission denied on the first write | The tenant may not create SQLite databases | Grant the entitlement above |
| "requires an MVCC-backed shard" | The clustered server keeps no revision history | Set `raft.sm_type: mvcc` |
| Restore reports conflicts | A writer has the database | Wait for it to finish and restore again |
| `qrdb kv put` refuses a key that starts with `sqlite/` | Those keys belong to SQLite databases | Use `qrdb sqlite`, or another key |

All flags and exit codes: [cli.md](cli.md).
