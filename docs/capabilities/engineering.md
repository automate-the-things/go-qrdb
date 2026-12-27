# Capabilities — Engineering Contract

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

## Exported Surface

`pkg/capabilities` exports `ModeStandalone`, `ModeRaft`, `RaftOnlyHint`,
`WireVersion`, `Capabilities` (with the method `WarnUnencryptedAtRest`),
`Register`, `Seal`, `Sealed`, `Get`, `Has`, and `Reset`. `Reset` is for tests
only.

`sdk/go` re-exports `Capabilities` as a type alias, and
`sdk/go/transport.AdminClient` exposes `Capabilities(ctx)`, which returns
`*transport.CapabilitiesResponse` (the same fields and JSON names).

`pkg/service` exports `WithCapabilityProfile`, the `AdminServiceOption` that
gives one admin service its own profile. `pkg/config` exports
`Config.EffectiveCapabilities`; `pkg/statemachine` exports `NarrowCapabilities`,
`Registry.NarrowCapabilities` and `Descriptor.Narrow`.

## Invariants

`Register` is idempotent. `Seal` stores a copy of `UnencryptedAtRest`, and `Get`
returns a copy so callers cannot mutate the sealed profile. The daemon seals
exactly once before accepting traffic. An SDK node does not seal; it passes its
profile through `WithCapabilityProfile`, and `AdminService.Capabilities`
returns that profile in preference to `Get`.

Before `Seal`, `Get` reports mode `raft`, every core feature `true`, each
build-tagged feature by registration, and `rag` `false`.

`Has` answers only whether a feature was registered by build-tagged code. It is
not runtime truth; use `Get` or `Admin().Capabilities` for the sealed profile.

## Errors

The capability read itself has no feature-specific typed error. Transport
failures map through each transport's normal admin error path. On a raft node an
unknown state machine type stops startup while the profile is computed:
`UnknownSMError` in `cmd/qrdbd`, `ConfigError` on `raft.sm_type` in
`sdk/go/node`.

A feature that is not available refuses at that feature's operation boundary,
commonly with `service.CapabilityUnsupportedError`, which the SDK returns as
`transport.CapabilityUnsupportedError`.

## Configuration

`config.Config.EffectiveCapabilities` is the config bridge:

| Fields | `true` when |
|---|---|
| `kv`, `batch`, `index`, `transaction` | always |
| `mvcc`, `watch`, `lease` | `mvcc.enabled`, `watch.enabled`, `lease.enabled`; each is `true` when unset |
| `lock` | `transaction`, `lease` and `watch` are all `true` |
| `cluster`, `backup`, `rebalance` | `mode` is `raft` (the default when unset) |
| `etcd` | `mode` is `raft` and the build has `qrdb_etcd` |
| `timeSeries`, `vector`, `sql`, `mysql`, `postgresql`, `fts` | the build has `qrdb_ts`, `qrdb_vector`, `qrdb_sql`, `qrdb_mysql`, `qrdb_pgsql`, `qrdb_fts` |
| `rag` | the build has `qrdb_vector` and `embedding.providers` has an entry |

`Register` and `Has` name the features `timeSeries`, `vector`, `sql`, `mysql`,
`pgsql`, `etcd` and `fts`.

On a raft node, narrowing then clears each of `kv`, `batch`, `transaction`,
`mvcc`, `index`, `lease`, `watch` and `timeSeries` that the configured state
machine does not declare, and clears `lock` unless `transaction`, `lease` and
`watch` are all `true`. A standalone node is not narrowed.

The daemon computes its profile in `nodeCapabilities` (`cmd/qrdbd/start.go`),
which gives `EffectiveCapabilities` the seal, database, embedding, mvcc,
watch and lease sections the node was started with.

`WireVersion` changes only with a breaking wire-schema change, in the same
change, and only upward by one. `make check-proto-breaking`
(`scripts/check-proto-breaking.sh`, in `LINT_GATES`) lays every `.proto` outside
a `testdata` directory into a temporary root for the working tree and for the
base (`PROTO_BREAKING_BASE`, default `HEAD^1`: the base tip on a PR merge ref,
the previous main on a push) and runs `buf breaking` with the `FILE` rules. It
fails when buf reports a break and the current `WireVersion` is not greater than
the base's, and when `WireVersion` is lower than the base's. A missing `buf` fails the check; it never skips. buf is pinned as
`BUF_VERSION` in `scripts/tool-pins.sh` and installed in the toolchain image.

## Testing

Run `make test-capabilities` for the unit tests. `make
integration-test-capabilities` runs `cli_multiprotocol_test.go`: the version,
health, `admin status` and `admin peers` commands. The test that runs
`qrdb admin capabilities` over REST, gRPC, QUIC, MCP and the Unix socket,
`TestAdminCapabilities_CLI_PerProtocol`, is in `make
integration-test-clustering`; the standalone report is checked in `make
integration-test-run-modes`.

`TestNodeCapabilities_*` in `cmd/qrdbd` pins the daemon's `rag` and `lock` from a
configuration file, in both modes. `make integration-test-rag` checks `rag` over
every CLI transport, on a node with an embedding provider and on one without.

`pkg/capabilities` tests the wire version (`Get` before and after `Seal`; a
`Seal` carrying another value is overwritten) and the JSON document against
the fixture of the current wire version,
`pkg/capabilities/testdata/capabilities.v2.json`: a member of that fixture that
is renamed, removed or encoded differently fails. The server transports and the
SDK transports each test their own mapping of the report. `make test-proto-breaking` runs
`scripts/check-proto-breaking_test.sh` on the fixtures under
`test/buildgates/testdata/protobreaking/`: an additive change at the same
version passes, a break at the same version fails, a break with the version
bumped passes. Those cases need buf: without it they are skipped locally and
fail in CI.
