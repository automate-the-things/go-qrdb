# TypeScript SDK — API

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

## Capability Matrix

| Client | REST | Embedded, Unix socket, gRPC, QUIC, MCP |
|---|---|---|
| `RestClient` (browser) | yes, over `fetch()` | no |
| `WailsClient` (desktop) | through the Go bindings | through the Go bindings, for the transports a desktop connection supports |

The SDK has no TypeScript client for gRPC, QUIC, MCP or Unix sockets.

## Public Entry Points

- `getClient(config?: ClientConfig): Promise<Client>` returns a `WailsClient`
  in the desktop application and a `RestClient` elsewhere.
- `isDesktop(): boolean` reports whether the Wails runtime is present.
- `new RestClient(baseUrl, activeDatabase?)` and `new WailsClient(database?)`
  create a client directly.

`RestClient` needs `connection.connect(address)` before other calls, except
`invitations.redeem`. `connect` reads `/health`, where a 503 counts as connected
because a sealed server answers so, then `/status` for the server version. `connection.disconnect()` only clears
the client's state. On the desktop `connection.connect` does nothing;
`connectionManager.connect(profileId)` picks the server.

## Services

Request and response shapes are the server's, as each feature's `api.md`
documents them.

| `Client` service | REST paths | Wails binding |
|---|---|---|
| `connection` | `/health`, `/status` | — |
| `admin` | `/health`, `/status`, `/peers`, `/metrics`, `/capabilities`, `/drain`, `/snapshot`, `/membership/*`, `/admin/*`, `/v1/cluster/join-*` | `AdminBinding` |
| `kv` | `/kv`, `/kv/*` | `KVBinding` |
| `mvcc` | `/kv/range`, `/kv/revision`, `/kv/compact`, `/kv/restore` | `MVCCBinding` |
| `transaction` | `/tx` | `TransactionBinding` |
| `batch` | `/batch`, `/batch/import/*` | `BatchBinding` |
| `watch` | `/watch` (server-sent events) | `WatchBinding` |
| `lease` | `/lease/*` | `LeaseBinding` |
| `lock` | `/lock/*` | `LockBinding` |
| `index` | `/index/*` | `IndexBinding` |
| `timeSeries` | `/ts/*` | `TimeSeriesBinding` |
| `vector` | `/vector/*` | `VectorBinding` |
| `rag` | `/v1/rag/*` | `RAGBinding` |
| `vlog` | `/vlog/*` | `VlogBinding` |
| `embedding` | `/v1/embeddings`, `/v1/embeddings/batch`, `/v1/embedding/models` | `EmbeddingBinding` |
| `collection` | `/v1/collections*` | `CollectionBinding` |
| `sql` | `/sql/query` | `SQLBinding` |
| `database` | `/v1/databases*` | `DatabaseBinding` |
| `users` | `/users*` | `UserBinding` |
| `invitations` | `/users/invite`, `/invitations/redeem` | `InvitationBinding` |
| `groups` | `/groups*` | `GroupBinding` |
| `authFactors` | `/v1/users/factors*` | `AuthFactorBinding` |
| `roles` | `/roles*`, `/permissions*` | `RoleBinding` |
| `abacPolicies` | `/v1/abac/policies*` | `ABACPolicyBinding` |
| `certs` | `/certs/*` | `CertBinding` |
| `credentials` | `/v1/credentials*` | `CredentialBinding` |
| `seal` | `/v1/barrier/*` | `SealBinding` |
| `ceremony` | `/v1/ceremony/*` | `CeremonyBinding` |
| `officers` | officer, rekey and recovery paths under `/v1/barrier/`, `/v1/tenants/{id}/` and `/v1/databases/{name}/` | `OfficerBinding` |
| `tenants` | `/v1/tenants*` | `TenantBinding` |
| `dek` | `/v1/dek/*` | `TenantBinding` |
| `volumePools` | `/v1/volume-pools*` and move paths under `/v1/tenants/{id}/` | `VolumePoolBinding` |
| `backups` | `/v1/backups*` | `BackupBinding` |
| `rebalance` | `/v1/rebalance/*` | `RebalanceBinding` |
| `audit` | `/v1/audit/events`, `/v1/audit/verify`, `/v1/audit/replicated/verify` | `AuditBinding` |
| `config` | `/v1/config/initialized` | `ConfigBinding` |
| `embeddedServer` | — | `EmbeddedServerBinding` |
| `daemon` | — | `DaemonBinding` |
| `connectionManager` | — | `ConnectionManagerBinding` |

The `vlog` methods are mapped one by one in
[databases/api.md](../databases/api.md#verifiable-logs). `vlog.create` needs a
non-empty `origin`; the server refuses the call without one.

### Calls one client does not serve

`RestClient` throws `DesktopOnlyError` for:

- `embeddedServer`: `startEmbedded`, `stopEmbedded`, `restoreEmbedded`,
  `savedConfig` and `clearSavedConfig`
- every `daemon` call
- every `connectionManager` call except `isEmbeddedAvailable`
- `batch.importFile` and `batch.availableCodecs`; use `batch.importContent`
- `certs.issueCertWithLocalKey`
- `tenants.barrierInit`, when the server asks for proof of possession

`WailsClient` throws `NotImplementedError` for:

- `admin.listJoinRequests`, `approveJoinRequest`, `rejectJoinRequest` and
  `retireJoinIdentity`
- `batch.importContent`; use `batch.importFile`
- `volumePools.moveTenant`, `getMove` and `cancelMove`

On the desktop, `admin.mintJoinToken` needs an authenticated connection to a
remote server. `admin.joinTokenMintable()` reports whether it can work.

### Standalone clients

Both take `(baseUrl, headers?)` and send the headers with every request. The
headers can carry a credential, so the base URL must be `https://`, as for
[secret-bearing calls](#secret-bearing-calls).

| Call | Request |
|---|---|
| `AuditClient.query` | `GET /v1/audit/events` |
| `AuthFactorClient.challengeFactor` | `POST /v1/authfactors/{enrollment_id}/challenge` |
| `AuthFactorClient.verifyFactor` | `POST /v1/authfactors/{challenge_id}/verify` |
| `AuthFactorClient.listFactors` | `GET /v1/authfactors/list` |
| `AuthFactorClient.revokeFactor` | `DELETE /v1/authfactors/{enrollment_id}` |

`AuthFactorClient.enrollFactor` does not work: it omits the `user_id` the server
requires, and the server answers 400. Use `client.authFactors` to manage a
user's factors.

## Authentication

`RestClient` adds no credentials and has no option for them. The browser
supplies what it holds for the server, such as a TLS client certificate. On the
desktop the Go binding authenticates with the active connection's settings.

A page served from another origin needs that origin in the server's
`cors.allowed_origins`. A client scoped with `databaseScoped` also needs
`X-QRDB-Database` in `cors.allowed_headers`; the default list is
`Authorization` and `Content-Type`. `cors.allow_credentials` lets the browser
send its credentials across origins.

### Secret-bearing calls

`RestClient` refuses to send a secret unless its base URL is `https://`: the
call fails with `ConfigError` and nothing is sent. It sends the request with
`redirect: "error"`, so a redirect fails the call and the secret is never sent
again. The Go SDK's `transport.GuardBarrierSecret` is less strict: it accepts a
redirect to the same host.

| Service | Always guarded | Guarded when the secret is given |
|---|---|---|
| `seal` | `changePassphrase` | `initialize`, `initializeShamir`, `unseal`, `enableEncryption`; `seal`, `generateRecoveryKeys` and `deleteRecoveryKeys` with an SO PIN |
| `ceremony` | — | `initialize`, `signCSR` |
| `officers` | — | `startRekey` and `revokeOfficer` with an SO PIN |
| `tenants` | — | `create` with an SO PIN, `barrierInit` with a passphrase, `barrierUnseal` |
| `database` | — | `create` with a barrier secret, discovery token or multicast shared secret; `updateRaft` with either of the last two; `unseal` |
| `invitations` | — | `redeem` |
| `credentials` | — | `submit`, `store`, `rotate` |

## Versioning

`sdk/typescript/package.json` holds version `0.1.0`, and
`connection.getVersion().sdk` reports the same value.

A release carries the package as `go-qrdb-sdk-<version>.tgz`, with a `.sha256`
file beside it and its npm integrity value in the release notes.
`make release-sdk-pack` builds that file and gives the package the release's
version. The package is not published to an npm registry.
