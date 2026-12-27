# Trust Bootstrap — API

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

## Capability matrix

| Capability | REST | gRPC / Unix | QUIC | MCP | Embedded | `scp` permission |
|---|---|---|---|---|---|---|
| Fetch the CA bootstrap certificate | `GET /v1/ca/bootstrap` | MISSING | MISSING | MISSING | — | **public**, conditionally registered |
| Is the system initialized? | `GET /v1/config/initialized` | MISSING | MISSING | MISSING | — | **public** |
| `auto` / `dane` / `noise` / `spki` / `direct` client modes | **not implemented here** | — | — | — | — | n/a |

The client-side modes have no API because they have no implementation in this
repository: `qrdb bootstrap <mode>` returns `PendingBootstrapBackendError`. See
[engineering.md](engineering.md#implementation-status).

Both REST routes are unauthenticated, because a client in the bootstrap window
has no credentials to present. They are served over HTTPS and over HTTP/3 where
the REST server has it enabled. The complete list of unauthenticated routes is
in [../api-server/api.md](../api-server/api.md).

## `GET /v1/ca/bootstrap`

Takes no parameters. Serves the CA bootstrap certificate as
`application/pem-certificate-chain`: `CERTIFICATE` PEM blocks and **nothing
else**. The configured bytes are reduced to their `CERTIFICATE` blocks before
they are served, so a private key concatenated onto the certificate is dropped
rather than published.

**Registered only when exactly one source supplies the bundle**:

| Source | `pkg/api/rest` option | `pkg/server` option |
|---|---|---|
| the cluster CA certificate | `WithCABootstrap` | `WithCABootstrap` |
| a host-supplied bundle, read per request | `WithCABootstrapProvider` | `WithBootstrapCABundle` |

Configuring both is refused at `Start` with `*rest.CABootstrapConflictError`.
With neither, the route does not exist and the path answers 404.

`qrdbd` configures the cluster CA source by itself; see
[engineering.md](engineering.md#configuration).

```bash
curl -k https://db.example.com:63002/v1/ca/bootstrap -o ca-bootstrap.pem
```

**Fetching this over an unverified connection is trust-on-first-use.** Verify
the result against a value that reached you by another channel; see
[user.md](user.md#getting-a-bundle).

## `GET /v1/config/initialized`

Takes no parameters. Always registered. Reports whether the barrier has been
initialized:

```json
{"initialized": true}
```

`initialized` is `false` when the barrier has no initialization time, which
includes a server that runs without encryption, and also when the server has no
barrier service or reading the barrier status fails. The handler itself always
answers 200.

A sealed server does not reach the handler; it answers 503. While its own
barrier is sealed, ask it `GET /v1/barrier/status` instead; see
[../barrier-seal/api.md](../barrier-seal/api.md). A node held by a cluster seal
refuses that route too.

A server that is awaiting its admin credential also answers 503 on both routes,
with the code `AWAITING_ADMIN_CREDENTIAL`; see
[../firstboot/user.md](../firstboot/user.md).

The TypeScript SDK exposes this route as `config.initialized()` on its REST
client. The Go SDK has no method for either route.

## Status and error mapping

| Condition | `/v1/ca/bootstrap` | `/v1/config/initialized` |
|---|---|---|
| Served | 200 | 200 |
| No bootstrap source configured | 404, route unregistered | — |
| Host bundle provider fails or returns no certificate | 503 | — |
| Barrier not initialized, server not sealed | 200 | 200 with `false` |
| Server sealed | 503 with `Retry-After: 5` | 503 with `Retry-After: 5` |
| Server awaiting its admin credential | 503 with `Retry-After: 5` | 503 with `Retry-After: 5` |

## Versioning

Both routes are under `/v1/`. Neither is deprecated.
