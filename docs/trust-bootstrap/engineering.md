# Trust Bootstrap — Engineering Contract

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

## Implementation status

**`qrdb bootstrap` is a command-shape stub in this repository.** Every mode
subcommand is constructed by `newBootstrapModeCmd` (`cmd/qrdb/bootstrap.go`)
and its `RunE` returns:

```go
return &PendingBootstrapBackendError{Mode: mode}
```

The implementation is go-xkms's. Work on the client modes in this repository is
work on that shape, not on a protocol.

The server route `GET /v1/ca/bootstrap` is implemented here.

## Command shape

```go
// cmd/qrdb (package main)
func newBootstrapCmd() *cobra.Command
func newBootstrapModeCmd(mode, short string) *cobra.Command

type PendingBootstrapBackendError struct{ Mode string } // errors_canonical.go
```

Modes registered: `auto`, `dane`, `noise`, `spki`, `direct`. Each is
`cobra.ArbitraryArgs` with no flags of its own.

The root command's `PersistentPreRunE` connects the SDK client before `RunE`
runs, so a mode needs a reachable server to return its own error. Without one
it returns the root command's connection error.

## Exported surface

```go
// pkg/server
func WithCABootstrap(certPEM []byte) ServerOption
func WithBootstrapCABundle(bundle func(ctx context.Context) ([]byte, error)) ServerOption

// pkg/api/rest
func WithCABootstrap(certPEM []byte) ServerOption
func WithCABootstrapProvider(provider func(context.Context) ([]byte, error)) ServerOption
type CABootstrapConflictError struct{}

// pkg/clustertls, re-exported by sdk/go/clustertls
func CertificatesOnly(pemData []byte) []byte
```

`sdk/go/server` re-exports `WithBootstrapCABundle` and
`CABootstrapConflictError`. It does not re-export `WithCABootstrap`.

## Server side

| Route | Auth | Registration condition |
|---|---|---|
| `GET /v1/ca/bootstrap` | **public** | only when exactly one source is configured |

`GET /v1/config/initialized` is the other public bootstrap-window route. Both
are specified in [api.md](api.md).

## Invariants

- **Every `qrdb bootstrap <mode>` invocation fails.** When the server is
  reachable, the error is `PendingBootstrapBackendError` naming the mode, so a
  caller can distinguish "not implemented here" from a network failure.
- **The command shape is the contract.** The five mode names are shared with the
  other binaries of the stack; do not rename or drop one here.
- **One route, one owner, two possible sources.** The bundle comes from qrdb's
  cluster CA (`server.WithCABootstrap`, which `qrdbd` sets) or from the
  embedding host (`server.WithBootstrapCABundle`, read per request). The host
  supplies data, not a route. Configuring both refuses startup with
  `*rest.CABootstrapConflictError`; qrdb never picks one.
- **Only `CERTIFICATE` blocks are served**, whichever source supplies them.
- **`/v1/ca/bootstrap` does not exist unless configured.** Unconfigured, the
  path is not claimed, so a host module may register its own handler there.

## Error semantics

| Condition | Behavior | Fails closed? |
|---|---|---|
| `qrdb bootstrap <mode>`, server reachable | `PendingBootstrapBackendError{Mode}` | **yes** — no partial or insecure fallback |
| `qrdb bootstrap <mode>`, server unreachable | the root command's `ConnectError` | **yes** |
| No bootstrap source configured | route unregistered, 404 | **yes** |
| Both sources configured | `Start` returns `*rest.CABootstrapConflictError` | **yes** |
| `WithCABootstrap` given bytes that include key material | reduced to `CERTIFICATE` blocks | **yes** |
| `WithCABootstrap` given bytes with no certificate | configures nothing | **yes** |
| Host bundle function returns an error or no certificate | 503 | **yes** |
| Server sealed, or awaiting its admin credential | 503 with `Retry-After: 5` | **yes** |

## Configuration

No configuration key turns the route on or names the certificate. `qrdbd` serves
the CA certificate of its cluster TLS bundle on every node that holds a
self-issued cluster CA certificate. A node started on explicit TLS files serves
no bootstrap route (`servesAnchor`, `cmd/qrdbd/bootstrap.go`).

The client modes have no configuration here. The `bootstrap.*` keys of the
`qrdbd` configuration file belong to node enrollment; see
[../clustering/cli.md](../clustering/cli.md#trust-anchor-fetch).

## Test strategy

- **Command shape, unit**: each mode returns `PendingBootstrapBackendError` with
  the right `Mode` (`cmd/qrdb/coverage_gap_final_test.go`).
- **Command shape, integration**: `test/integration/bootstrap_cli_test.go` runs
  each mode over REST, gRPC, QUIC, MCP and Unix.
- **Route**: `pkg/api/rest/ca_bootstrap_test.go` covers the host provider, its
  failure, the unconfigured path and the two-source refusal.
  `pkg/api/rest/ca_bootstrap_nokey_test.go` asserts that the raw response body
  carries no private key, including when the key is handed in with the
  certificate.
- **Server option**: `pkg/server/ca_bootstrap_bundle_test.go`.
- **SDK node**: `sdk/go/node/ca_bootstrap_test.go` fetches the bundle over HTTPS
  and HTTP/3.

## Integration Target

Run `make integration-test-trust-bootstrap` for this feature. The per-transport
accounting row is in `test/integration/COVERAGE.md` under `trust-bootstrap`.
