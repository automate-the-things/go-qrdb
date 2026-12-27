# TypeScript SDK — Architecture

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

## Problem

Browser and desktop applications need the same QRDB operations as Go callers,
without importing Go packages and without each view knowing whether it talks to
a REST server or to a desktop binding.

## Shape Chosen

The SDK is the `@qrdb/sdk` ESM package in `sdk/typescript/`. One interface,
`Client`, has two implementations:

- `RestClient` calls the REST API with `fetch()`. Browsers use it.
- `WailsClient` calls the desktop application's Go bindings over Wails IPC.

`getClient()` picks one: `WailsClient` when the Wails runtime has defined
`window.go`, `RestClient` otherwise.

| File in `sdk/typescript/src/` | Holds |
|---|---|
| `index.ts` | the package's public exports |
| `interfaces.ts` | `Client` and its service interfaces |
| `types.ts` | request and response types |
| `factory.ts` | `getClient`, `isDesktop`, `ClientConfig` |
| `rest.ts` | `RestClient` |
| `wails.ts` | `WailsClient` |
| `errors.ts` | the error classes |
| `transform.ts`, `group-wire.ts`, `role-reconcile-wire.ts`, `user-factor-wire.ts` | conversion between wire and SDK shapes |
| `metrics.ts` | `parsePrometheusText` |
| `pkcs12.ts` | PKCS#12 encoding in the browser |
| `audit.ts`, `authfactor.ts` | the standalone `AuditClient` and `AuthFactorClient` |

## Component Boundaries

- `sdk/typescript` owns the TypeScript API, the wire conversion, the typed
  errors and the contract tests.
- `pkg/api/rest` owns the REST endpoints.
- `cmd/qrdb/bindings_*.go` owns the Wails bindings.
- The [qrdb-console](https://github.com/automate-the-things/qrdb-console)
  repository owns the web and desktop user interface, which uses this package.

## Data Flow

- Browser: `RestClient` → REST API at the client's base URL.
- Desktop: `WailsClient` → Wails binding → Go SDK (`sdk/go`) → the embedded
  server or the connected remote server.

`databaseScoped(name)` returns a client for one database. `RestClient` sends the
name in the `X-QRDB-Database` header on data-plane requests; `WailsClient`
passes it to the data-plane bindings.

## Trust Boundaries

- The SDK authorizes nothing. The server it reaches authorizes every call.
- The SDK stores nothing. It passes passphrases, PINs, shares and tokens to the
  transport for one call.
- `RestClient` sends a secret only to an `https://` base URL
  ([api.md](api.md#secret-bearing-calls)).
- `certs.export` never sends the private key to a server. `RestClient` builds
  the PKCS#12 file in the browser, the desktop binding in its own process.

## Rejected Alternatives

- **Generate the client from protobuf.** The REST and Wails surfaces are not
  only the gRPC schema: they add desktop-only operations and their own wire
  shapes.
- **Let views call Wails bindings directly.** That makes a second public client
  surface, and browser and desktop behavior drift apart.

## Not In Scope

- Native gRPC, QUIC, MCP and Unix-socket clients in TypeScript.
- The user interface.
- Publishing to an npm registry. The package ships as a release asset
  ([api.md](api.md#versioning)).
