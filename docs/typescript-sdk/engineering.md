# TypeScript SDK — Engineering Contract

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

## Exported Surface

`sdk/typescript/package.json` names the package `@qrdb/sdk`. It is an ES module
with one entry point: `dist/index.js`, typed by `dist/index.d.ts`.
`@wailsapp/runtime` is an optional peer dependency.

`sdk/typescript/src/index.ts` exports:

| Export | Purpose |
|---|---|
| `getClient(config?)`, `isDesktop()`, type `ClientConfig` | choose the client for the runtime |
| `RestClient`, `WailsClient` | the two implementations of `Client` |
| `AuditClient` | reads audit events over REST, outside `Client` |
| `AuthFactorClient`, `AuthFactorError` | auth-factor calls over REST, outside `Client` |
| `parsePrometheusText` | parses a Prometheus text exposition |
| `isABACPolicyEnabled` | reports whether an ABAC policy is enabled |
| `snakeToCamelKey`, `camelToSnakeKey`, `deepSnakeToCamel`, `deepCamelToSnake` | key-case conversion |
| the error classes | see [Error Semantics](#error-semantics) |
| the service interfaces, request types and response types | types only. Not exported: `DatabaseProtocolInfo`, `TenantRefusal`, and every `volumePools` type except `VolumePoolMove` |

`Client` has these services. [api.md](api.md#services) maps each to its REST
path and Wails binding.

- **Data:** `kv`, `mvcc`, `transaction`, `batch`, `watch`, `lease`, `lock`,
  `index`, `timeSeries`, `vector`, `rag`, `vlog`, `collection`, `sql`,
  `embedding`
- **Identity:** `users`, `invitations`, `groups`, `authFactors`, `roles`,
  `abacPolicies`, `certs`, `credentials`
- **Barrier and custody:** `seal`, `ceremony`, `officers`, `dek`
- **Operations:** `connection`, `admin`, `database`, `tenants`, `volumePools`,
  `backups`, `rebalance`, `audit`, `config`
- **Desktop:** `embeddedServer`, `daemon`, `connectionManager`

`databaseScoped(name)` returns a `Client` whose data-plane calls use that
database.

## Invariants

- Both clients implement every method of `Client`. A method one of them cannot
  serve throws `DesktopOnlyError` or `NotImplementedError`.
- `timeSeries`, `vector` and `rag` are typed `| null`, but both clients always
  return a service. If the server lacks the feature, the call fails.
- `RestClient` converts response keys from snake_case to camelCase. Collection
  responses, SQL results, ABAC policies, time-series tag names, the keys in
  `kv.scan` and `index.scan` results, and metadata, attribute and filter maps
  keep their keys.
- `databaseScoped("")` and `databaseScoped("system")` both select the default
  database, `system`.
- `RestClient` scopes only `kv`, `mvcc`, `transaction`, `batch`, `watch`,
  `lease`, `lock`, `index`, `timeSeries`, `vector`, `vlog` and `rag`.
  `collection` and `sql` take the database as an argument.
- A client scoped by `RestClient` keeps the base URL and connection state it
  was created with. A later `connect` on the parent does not move it. Scoping
  to the client's own database returns the same client, not a copy.
- `RestClient` `watch` returns its handle before the server answers. If the
  server refuses the watch, neither the call nor the handle's callbacks report
  it; the `TransportError` is an unhandled promise rejection.
- `RestClient` `batch.importContent` uploads in 1 MiB chunks and aborts the
  import session if a chunk or the commit fails.

## Error Semantics

The classes in `errors.ts` extend `QRDBError`. The clients raise these:

| Error | Raised by |
|---|---|
| `TransportError` | `RestClient`, when a request fails and no row below applies. `statusCode` is the HTTP status, or undefined when there was no response; `cause` carries the server's message |
| `NotConnectedError` | `RestClient`, on a call before `connection.connect` |
| `ConfigError` | `RestClient`, for a secret-bearing call on a base URL that is not `https://` ([api.md](api.md#secret-bearing-calls)), and in `timeSeries.deleteSeries` for a tag the wire cannot carry |
| `KeyNotFoundError` | `RestClient` `kv.get`, on a 404 |
| `DesktopOnlyError` | `RestClient`, for the calls listed in [api.md](api.md#calls-one-client-does-not-serve) |
| `UnsupportedOptionError` | `RestClient` `database.create`, for `connection` or a mode other than `embedded` |
| `CertExportError` | `RestClient` `certs.export`, when the certificate or key cannot be read |
| `CertKeyMismatchError` | `RestClient` `certs.export`, when the key is not the certificate's; extends `CertExportError` |
| `ShamirSplitMissingError`, `ShamirSplitMismatchError` | `RestClient` `tenants.barrierInit`, when the server's Shamir split is absent or not the one asked for |
| `ConnectionChangedError` | `RestClient` `tenants.barrierInit`, when the client connects elsewhere during the call |
| `RAGIngestError` | `RestClient` `rag.ingestDocument`, on a 400 or 404 |
| `DocumentTooLargeError` | `RestClient` `rag.ingestDocument`, on a 413; extends `RAGIngestError` |
| `NamespaceNotFoundError` | `RestClient` `rag.query`, on a 404 |
| `RAGDocumentNotFoundError` | `RestClient` `rag.deleteDocument`, on a 404 |
| `NotImplementedError` | `RestClient` `rag`, when the server does not serve RAG; `WailsClient`, for the calls listed in [api.md](api.md#calls-one-client-does-not-serve) |

`WailsClient` turns any other binding failure into a plain `Error` with the Go
error's message. The remaining classes in `errors.ts` are exported, but neither
client raises them.

Outside `Client`, `AuthFactorClient` raises `AuthFactorError`, which extends
`Error` and carries `method`, `status` and `body`. `AuditClient` raises a plain
`Error`.

## Configuration

| Setting | Default | Meaning |
|---|---|---|
| `ClientConfig.baseUrl` | `""` (same origin) | REST base URL; ignored on the desktop |

`connection.connect(address)` replaces the base URL of a `RestClient`.
`WailsClient` ignores the address.

## Persistence

The SDK stores nothing. A client holds its base URL, database and connection
state in memory. The desktop application's Go side keeps connection profiles.

## Test Strategy

| Command | Runs |
|---|---|
| `npm test` in `sdk/typescript` | the type check of the tests, then Vitest |
| `make test-typescript` | `npm ci`, the source type check, `npm test`, the build; CI runs this target |

- `test/route-parity.test.ts` checks every `RestClient` request against the
  routes in `pkg/api/rest/server.go`.
- `test/secret-transport.test.ts` checks the rules for secret-bearing calls.
- `cmd/qrdb/wails_binding_parity_test.go` checks `wails.ts` against the Go
  bindings.

`make integration-test-typescript-sdk` runs no Go test:
`test/integration/features.mk` maps no file to this feature, and
`test/integration/COVERAGE.md` records why.

## Observability

The SDK emits no metrics, logs or audit records. The server records the calls
it serves.
