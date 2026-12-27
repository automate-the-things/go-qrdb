# Capabilities — Architecture

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

## Problem

Clients need one runtime truth for what a node can serve. A false capability can
mean the feature was not compiled, is impossible in the current run mode, or was
disabled by configuration, so callers must not infer which gate closed from the
boolean alone.

## Shape

`pkg/capabilities` owns the `Capabilities` struct and the process-local registry.
Build-tagged files register optional compile-time features with `Register`.
Composition roots compute the runtime profile with
`config.Config.EffectiveCapabilities` and, on a raft node, narrow it to what the
configured state machine serves: with `statemachine.NarrowCapabilities`, or, on
an SDK node running the MVCC store, `statemachine.Descriptor.Narrow`. The
daemon (`cmd/qrdbd`) then seals it process-wide with `capabilities.Seal` before
serving traffic. An SDK node (`sdk/go/node`), of which one process can run
several, hands its profile to its own admin service with
`service.WithCapabilityProfile` instead, so each node reports its own. After
sealing, `Get` returns the sealed profile; before sealing it returns a fallback
built from the compile-time registry alone.

The wire version is the constant `capabilities.WireVersion` in
`pkg/capabilities/wire_version.go`. `Get` sets it in both branches, `Seal`
overwrites whatever value the composition root passed, and
`AdminService.Capabilities` stamps it on a per-node profile too, so no
composition root can report another value.

`AdminService.Capabilities` fills `activeFeatures` on each report, from the
gated cluster features its host has active (`featuregate.ActiveNames`). A host
that gates nothing, such as a standalone node, lists every feature of its
build. The process-wide profile leaves the field empty.

The public report flows through `service.AdminServicer.Capabilities` (the
per-node profile when one was given, else `Get`), then the
REST, gRPC, QUIC, MCP, Unix socket and embedded transports. The CLI reaches it
only through the SDK with `qrdb admin capabilities`.

## Data Flow

Build tags register optional features during `init`. The daemon or SDK node
loads configuration, applies run-mode, config and state-machine gates, fixes the
profile as above, and exposes the same fields on every transport.

`unencryptedAtRest` is the place for data a sealed node keeps on disk outside
the barrier's encryption. `EffectiveCapabilities` sets no entry for any backend
or state machine, so a node reports none. `Capabilities.WarnUnencryptedAtRest`
logs one startup warning per entry; an entry never refuses startup.

## Trust Boundaries

The capability report is an admin read guarded by `admin:capabilities` on
authenticated transports. A role that grants `users:create` also grants
`admin:capabilities` (`internal/impliedgrant`): the Go SDK reads the report's
`activeFeatures` before it sends a pending-user TTL
(`docs/rolling-upgrades/engineering.md`), so a provisioner who may create
users can read the whole report. It discloses the node's mode, wire version,
compiled-in and configured features, the cluster's activated gated features
and any data left unencrypted at rest; it carries no tenant data. A role's
holder or an ABAC policy allowing `users:create` earns it; a delegation or
token scope of `users:create` does not carry it, and an ABAC policy that
denies `admin:capabilities` still denies it. Because the role's holder
receives it, granting such a role (create, update or assign) needs the
grantor to hold `admin:capabilities` too, and every listing
(`ListPermissions` on every transport, `ListOwnPermissions`, bindings
included) shows it.
The permissions listing and the Authorize endpoint report it as enforced.

The report does not grant access to the reported feature; each feature still
authorizes its own operations.

## Out Of Scope

No operation writes the report. Changing configuration or build tags takes a
restart, which computes a new profile. Only `activeFeatures` changes while a
node runs, as the cluster activates or withdraws a gated feature.
