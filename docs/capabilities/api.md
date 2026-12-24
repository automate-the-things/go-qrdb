# Capabilities — API

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-10-22
> Conflicts with this document are defects. Fix them here first.

## Transport Matrix

| Capability | REST | gRPC | QUIC | MCP | Unix socket | Embedded Go | Permission |
|---|---|---|---|---|---|---|---|
| Read effective profile | `GET /capabilities` | `qrdb.v1.QRDBService.Capabilities` | `admin.Capabilities` | `qrdb_capabilities` | same gRPC method over UDS | `Client.Admin().Capabilities` | `admin:capabilities` |

## Schema

The response is `capabilities.Capabilities` (`transport.CapabilitiesResponse`
in the Go SDK): `mode`, `wireVersion`, core feature booleans, optional feature
booleans, and optional `unencryptedAtRest`.

`false` is intentionally ambiguous. It may mean not compiled, not valid in the
current mode, or disabled by configuration.

### Wire version

`wireVersion` (protobuf `uint32 wire_version = 21` in `CapabilitiesResponse`,
JSON `wireVersion`, always present) is the revision of the wire protocol the
node speaks: a monotonic unsigned integer, currently `2` (raised from `1` when the MCP `qrdb_tx_execute` and `qrdb_batch_execute` tools took `key` and `range_end` as base64), the value of
`capabilities.WireVersion`. It is bumped by one only on a breaking change to a
wire schema: a `.proto` message, field or service, or the capabilities, REST or
MCP JSON. An additive change (a new field, message or method) keeps it. Every
transport returns the same value, standalone and raft.

CI enforces the bump: `make check-proto-breaking`, run by the lint-gates job,
compares every tracked `.proto` against the base of the change with
`buf breaking` (rule set `FILE`), and fails when buf reports a break while
`capabilities.WireVersion` is not greater than the base's.

The wire version is not the release version. Rolling upgrades exchange the
SemVer release between nodes at enrolment and forwarding; the wire version is
what a client or peer compares to know whether it speaks the node's schema.

## Errors

Authorization failures use the normal transport mapping for
`admin:capabilities`, which a role granting `users:create` also grants
(see the trust boundary in `architecture.md`). Service failures map through the standard admin read path:
REST returns the mapped HTTP error, gRPC/Unix return the mapped status, QUIC
returns the command error frame, and MCP wraps the failure as a
`qrdb_capabilities` tool error.
