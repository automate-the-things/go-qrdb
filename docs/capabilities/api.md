# Capabilities — API

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

## Transport Matrix

| Capability | REST | gRPC | QUIC | MCP | Unix socket | Embedded Go | Permission |
|---|---|---|---|---|---|---|---|
| Read effective profile | `GET /capabilities` | `qrdb.v1.QRDBService.Capabilities` | `admin.Capabilities` | `qrdb_capabilities` | same gRPC method over UDS | `Client.Admin().Capabilities` | `admin:capabilities` |

The gRPC method is also served as gRPC-Web when `server.grpc_web` is enabled.
The request carries no fields.

## Schema

REST and MCP return JSON with the names below; gRPC, the Unix socket and QUIC
return the protobuf `CapabilitiesResponse`, with the same fields in snake case.
The Go SDK returns `transport.CapabilitiesResponse` on every transport.

| JSON field | Type | Meaning |
|---|---|---|
| `mode` | string | run mode: `standalone` or `raft` |
| `wireVersion` | unsigned integer | see [Wire version](#wire-version) |
| `kv`, `mvcc`, `transaction`, `batch`, `watch`, `lease`, `lock`, `index` | boolean | core features |
| `cluster`, `backup`, `rebalance` | boolean | raft-only features |
| `timeSeries`, `vector`, `sql`, `mysql`, `postgresql`, `etcd`, `fts` | boolean | features that need a build tag |
| `rag` | boolean | the RAG pipeline: vector support and at least one embedding provider |
| `unencryptedAtRest` | string array, omitted when empty | where a sealed node keeps data outside the barrier's encryption |
| `activeFeatures` | string array | the gated cluster features in use; see [rolling upgrades](../rolling-upgrades/engineering.md) |

A `false` does not say why. The feature may be not compiled, not valid in the
current mode, disabled by configuration, or not served by the configured state
machine. The conditions are in [engineering.md](engineering.md#configuration).

A client sends a request field that needs a gated feature only when
`activeFeatures` lists that feature. The Go SDK does this for a pending-user
TTL (`pending-user-ttl`).

### Wire version

`wireVersion` (protobuf `uint32 wire_version = 21` in `CapabilitiesResponse`,
JSON `wireVersion`, always present) is the revision of the wire protocol the
node speaks: a monotonic unsigned integer, currently `1`, the value of
`capabilities.WireVersion`. It is bumped by one only on a breaking change to a
wire schema: a `.proto` message, field or service, or the capabilities, REST or
MCP JSON. An additive change (a new field, message or method) keeps it. Every
transport returns the same value, standalone and raft.

CI enforces the bump: `make check-proto-breaking`, run by the lint-gates job,
compares every `.proto` outside a `testdata` directory against the base of the
change with `buf breaking` (rule set `FILE`), and fails when buf reports a break
while `capabilities.WireVersion` is not greater than the base's.

The wire version is not the release version. Rolling upgrades exchange the
SemVer release between nodes, and node-to-node channels such as replica
forwarding carry wire versions of their own; `wireVersion` is what a client
compares to know whether it speaks the node's schema.

## Errors

Authorization failures use the normal transport mapping for
`admin:capabilities`, which a role granting `users:create` also grants
(see the trust boundary in `architecture.md`). Service failures map through the standard admin read path:
REST returns the mapped HTTP error, gRPC/Unix return the mapped status, QUIC
returns the command error frame, and MCP wraps the failure as a
`qrdb_capabilities` tool error.
