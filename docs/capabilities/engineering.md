# Capabilities — Engineering Contract

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-10-22
> Conflicts with this document are defects. Fix them here first.

## Exported Surface

`pkg/capabilities` exports `ModeStandalone`, `ModeRaft`, `RaftOnlyHint`,
`WireVersion`, `Capabilities`, `Register`, `Seal`, `Sealed`, `Get`, `Has`, and `Reset`.
`Reset` is for tests only.

`sdk/go` re-exports `Capabilities` as a type alias, and
`sdk/go/transport.AdminClient` exposes `Capabilities(ctx)`, which returns
`*transport.CapabilitiesResponse` (the same fields and JSON names).

`pkg/service` exports `WithCapabilityProfile`, the `AdminServiceOption` that
gives one admin service its own profile.

## Invariants

`Register` is idempotent. `Seal` stores a copy of `UnencryptedAtRest`, and `Get`
returns a copy so callers cannot mutate the sealed profile. The daemon seals
exactly once before accepting traffic. An SDK node does not seal; it passes its
profile through `WithCapabilityProfile`, and `AdminService.Capabilities`
returns that profile in preference to `Get`.

`Has` answers only whether a feature was registered by build-tagged code. It is
not runtime truth; use `Get` or `Admin().Capabilities` for the sealed profile.

## Errors

The capability read itself has no feature-specific typed error. Transport
failures map through each transport's normal admin error path. A feature that is
not available refuses at that feature's operation boundary, commonly with
`service.CapabilityUnsupportedError` for run-mode gates and for the config gates
`mvcc.enabled`, `watch.enabled` and `lease.enabled`. A config refusal names the
key that turned the service off.

## Configuration

`config.Config.EffectiveCapabilities` is the config bridge. It applies the
current mode, optional build tags and config booleans such as `mvcc.enabled`,
`watch.enabled`, and `lease.enabled`. Cluster, backup, rebalance and etcd are
raft-only. `lock` is derived: it is true only when `transaction`, `lease` and
`watch` all are. `rag` is true only in a vector build with at least one entry in
`embedding.providers`. On a raft node `statemachine.NarrowCapabilities` then
clears what the configured state machine does not serve, and derives `lock` again
from what is left.

The profile also records which of those three keys turned a service off
(`WithTurnedOff`, `TurnedOff`). The server and the embedded client read that
record from the effective profile of the node's own configuration, never from
the report of an admin service or the sealed profile, so a service config turns
off is refused and the refusal names its key.

The daemon computes its profile in `nodeCapabilities` (`cmd/qrdbd/start.go`),
which gives `EffectiveCapabilities` the seal, database, embedding, mvcc,
watch and lease sections the node was started with.

`WireVersion` changes only with a breaking wire-schema change, in the same
change, and only upward by one. `make check-proto-breaking`
(`scripts/check-proto-breaking.sh`, in `LINT_GATES`) lays every tracked
`.proto` outside `test/` into a temporary root for the head and for the base
(`PROTO_BREAKING_BASE`, default `HEAD^1`: the base tip on a PR merge ref, the
previous main on a push), runs `buf breaking` with the `FILE` rules, and fails
when buf reports a break and the head `WireVersion` is not greater than the
base's. A missing `buf` fails the check; it never skips. buf is pinned as
`BUF_VERSION` in `scripts/tool-pins.sh` and installed in the toolchain image.

## Testing

Run `make test-pkg PKG=./pkg/capabilities` for unit coverage and
`make integration-test-capabilities` for the feature target. The integration
coverage row is `test/integration/COVERAGE.md`'s
`[capabilities](../../docs/capabilities/)` row.

`TestNodeCapabilities_*` in `cmd/qrdbd` pins the daemon's `rag` and `lock` from a
configuration file, in both modes. `make integration-test-rag` checks `rag` over
every CLI transport, on a node with an embedding provider and on one without.

The wire version is tested by `pkg/capabilities` (Get before and after Seal, a
Seal carrying another value is overwritten), one test per server transport
(REST, gRPC, QUIC, MCP) and per SDK transport, and the CLI multi-protocol
integration test. `make test-proto-breaking` runs
`scripts/check-proto-breaking_test.sh` on the fixtures under
`test/buildgates/testdata/protobreaking/`: an additive change at the same
version passes, a break at the same version fails, a break with the version
bumped passes, and a missing buf fails.
