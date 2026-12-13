# TypeScript SDK — User Guide

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-11-25
> Conflicts with this document are defects. Fix them here first.

## Prerequisites

Use Node.js with npm. The package source is `sdk/typescript`, and the QRDB
frontend already depends on it through `file:../../../sdk/typescript`.

## Browser Usage

```ts
import { getClient } from "@qrdb/sdk";

const client = await getClient();
await client.connection.connect("https://db.example.com:63002");
await client.kv.put("hello", "world");
const value = await client.kv.get("hello");
```

## Desktop Usage

```ts
import { getClient, isDesktop } from "@qrdb/sdk";

const client = await getClient();
if (isDesktop()) {
  const embedded = client.embeddedServer.isEmbedded();
}
```

## SQL Schema And Privileges

`client.sql` browses a database's schema and manages its SQL privileges on
both clients. qrdb serves no schema or privilege route: each method composes
a MySQL statement and sends it through `client.sql.query`, so it needs the
same `kv:range` permission, and every table, column and account name is
quoted by the SDK, never concatenated. `grant`, `revoke` and `revokeGrant`
need database-wide `GRANT OPTION` in the database's privilege catalog, as
over every SQL transport. The first `GRANT` or `REVOKE` of a database with no
catalog yet, which no catalog can authorize, needs `databases:update` too.

| Method | Statement |
|---|---|
| `listTables(db)` | ``SHOW FULL TABLES FROM `db` ``, base tables only: views are dropped on both clients, since the read-only REST surface cannot enumerate them |
| `describeTable(db, table)` | `SHOW COLUMNS` and `SHOW INDEX` for the table |
| `showGrants(db, grantee?)` | `SHOW GRANTS [FOR 'grantee'@'%']`, the `USAGE ON *.*` line dropped |
| `grant(db, req)` | ``GRANT <privs> ON `db`.*`` or `` `db`.`t` `` `[(cols)] TO 'grantee'@'%' [WITH GRANT OPTION]`; `GRANT OPTION` beside other privileges is sent as `WITH GRANT OPTION` |
| `revoke(db, req)` | the matching `REVOKE`, with `GRANT OPTION` when `withGrantOption` is set; `ALL PRIVILEGES` is sent as `REVOKE ALL`, and `ALL PRIVILEGES` with grant option as one `REVOKE` of the nine data privileges and `GRANT OPTION` (the parser refuses `GRANT OPTION` beside `ALL`), so the change is applied at once |
| `revokeGrant(db, line)` | replays one `showGrants` line as its `REVOKE`; a line whose target is in another database than `db` is refused |

An unknown privilege name, a blank grantee, a blank column, `ALL PRIVILEGES`
beside another privilege (other than `GRANT OPTION`) and `ALL PRIVILEGES` with
a column list, and an empty or `*` table name (omit `table` for the whole database) are refused with
`SQLGrantRequestError` before any request. `client.sql.query` itself is
unchanged: its row keys are camelCased like every other response; the six
methods read SQL column names verbatim over an internal path. Privileges need
`raft.sm_type: mvcc`. A database's first `GRANT` makes it default-deny for
every non-system session, permanently; `REVOKE` does not undo that.

```ts
const tables = await client.sql.listTables("shop");
const { columns, indexes } = await client.sql.describeTable("shop", "orders");
await client.sql.grant("shop", { grantee: "alice", table: "orders", privileges: ["SELECT"] });
for (const line of await client.sql.showGrants("shop", "alice")) {
  await client.sql.revokeGrant("shop", line);
}
```

## Build And Test

```sh
cd sdk/typescript
npm test
```

For the GUI integration path:

```sh
cd cmd/qrdb/frontend
npm run test:e2e
```

The feature target is `make integration-test-typescript-sdk`; it is intentionally
empty in the Go integration harness. Its coverage accounting row is
`test/integration/COVERAGE.md` under `typescript-sdk`.

## Troubleshooting

`ConfigError` naming "requires an https:// base URL" means a call that sends a
secret (a passphrase, PIN, share, token or barrier secret) was made on a
client connected to an `http://` URL. Connect to the `https://` endpoint; the
SDK never sends a secret in the clear and never follows a redirect with one
([api.md](api.md#secret-bearing-calls)).

`DesktopOnlyError` means the call requires Wails desktop mode. Use the desktop
app, or avoid the embedded-server and other desktop-only clients from browser
code.

`NotImplementedError` comes from the desktop client: `admin.mintJoinToken` and
the `volumePools` operations have no Wails binding. Call them from the browser
client against the REST API, or use `qrdb admin join-token` and
`qrdb volume-pool`.

`NotConnectedError` means a browser-client call ran before
`connection.connect`.
