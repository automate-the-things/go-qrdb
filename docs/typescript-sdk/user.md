# TypeScript SDK — User Guide

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

## Install

You need Node.js with npm. Download `go-qrdb-sdk-<version>.tgz` from a release
and add it to your project:

```sh
npm install ./go-qrdb-sdk-<version>.tgz
```

To use a checkout instead, build it and install the folder:

```sh
make build-sdk
npm install <path-to-go-qrdb>/sdk/typescript
```

Run the first command in the go-qrdb checkout and the second in your project.

## Connect from a browser

```ts
import { getClient } from "@qrdb/sdk";

const client = await getClient();
await client.connection.connect("https://db.example.com:63002");
await client.kv.put("hello", "world");
const value = await client.kv.get("hello");
```

If your page comes from the same origin as the server, pass an empty address:
`connect("")`. If it comes from another origin, the server must allow it
([api.md](api.md#authentication)).

## Connect from the desktop application

```ts
import { getClient, isDesktop } from "@qrdb/sdk";

const client = await getClient();
if (isDesktop()) {
  const embedded = client.embeddedServer.isEmbedded();
}
```

The desktop client uses the application's current connection. Change it with
`client.connectionManager.connect(profileId)`.

## Work in one database

```ts
const orders = client.databaseScoped("orders");
await orders.kv.put("order/1", "open");
```

The database must exist. Scope the client after you connect. SQL and collections
take the database name as an argument instead:

```ts
const result = await client.sql.query("SELECT 1", "orders");
```

## Watch keys

```ts
const handle = await client.watch.watchPrefix("order/", {});
handle.onEvent((events) => console.log(events));
await handle.cancel();
```

## Handle errors

```ts
import { KeyNotFoundError, TransportError } from "@qrdb/sdk";

try {
  await client.kv.get("missing");
} catch (err) {
  if (err instanceof KeyNotFoundError) {
    console.log("no such key");
  } else if (err instanceof TransportError) {
    console.log(err.statusCode, err.message);
  }
}
```

The desktop client reports server failures as a plain `Error` with the server's
message. All classes are listed in
[engineering.md](engineering.md#error-semantics).

## Troubleshooting

| Error | Cause | Fix |
|---|---|---|
| `NotConnectedError` | a browser call ran before `connection.connect` | connect first |
| `ConfigError`, "requires an https:// base URL" | the call sends a passphrase, PIN, share or token, and the client uses an `http://` URL | connect to the `https://` address ([api.md](api.md#secret-bearing-calls)) |
| `DesktopOnlyError` | the call works only in the desktop application | see [api.md](api.md#calls-one-client-does-not-serve) |
| `NotImplementedError` on the desktop | the call has no desktop binding | use the browser client, `qrdb admin join-request`, `qrdb admin join-token retire`, or `qrdb volume-pool move-tenant` |
| `TransportError` without a `statusCode` | the server did not answer, or the browser blocked the request | check the address, the server's certificate and its `cors.allowed_origins` |
