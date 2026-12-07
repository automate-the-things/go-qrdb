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
node speaks: a monotonic unsigned integer, currently `2`, the value of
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

#### Mixed versions at wire version 2

Nodes do not negotiate the wire version; only clients read it. Version 2
(#923) removes the `DatabaseUpdateConnection` RPC and reserves the vector
requests' `shard_id` fields.

- **A version 1 client against a version 2 node.** A `DatabaseUpdateConnection`
  call is answered as an unknown method (gRPC `Unimplemented`) or an unknown
  route. A vector request's `shard_id` is skipped by the gRPC server as an
  unknown field, and a REST vector body carrying `shardId` is refused by its
  strict decoder. The database's binding decides the vector shard either way.
- **A version 1 node with the version 2 Raft entries.** The same release
  changes `OpVectorUpdateMetadata` (a merge flag and a delete-key block after
  the timestamp) and makes `OpVectorIndexReconfigure` a patch of the
  namespace's parameters. A version 1 binary misreads or refuses the first and
  applies the second as a replace. The cluster feature `vector-metadata-merge`
  (`featuregate.VectorMetadataMerge`) holds both: until every replica of the
  group advertises it, a vector metadata update and a namespace patch are
  refused with `*feature.NotActiveError` before anything is proposed, so no
  such entry reaches a version 1 replica. Once the last replica upgrades the
  gate opens and every replica applies the same entries
  (`pkg/service/vector_metadata_mixed_version_test.go` runs this on a
  three-replica Raft group).
- **The reverse direction is not gated.** An `OpVectorUpdateMetadata` entry a
  version 1 node writes in the old layout is refused by a version 2 node's
  decoder at apply. Whether to decode it is an open owner question on #923
  (ruling 1354: no compatibility code).

The guarantees between adjacent releases belong to the `rolling-upgrades` row
of [the SPEC](../SPEC.md), which is planned.

## Errors

Authorization failures use the normal transport mapping for
`admin:capabilities`. Service failures map through the standard admin read path:
REST returns the mapped HTTP error, gRPC/Unix return the mapped status, QUIC
returns the command error frame, and MCP wraps the failure as a
`qrdb_capabilities` tool error.
