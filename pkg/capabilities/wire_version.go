package capabilities

// WireVersion is the revision of the wire protocol this build speaks, reported
// as Capabilities.WireVersion (protobuf CapabilitiesResponse.wire_version, JSON
// "wireVersion") on every transport, so a client or peer can tell which schema
// revision a node speaks.
//
// It is a monotonic integer. Bump it by one, in the same change, only on a
// breaking change to a wire schema: a .proto message, field or service, or the
// capabilities, REST or MCP JSON. An additive change (a new field, message or
// method) keeps it. make check-proto-breaking fails a breaking protobuf change
// that does not raise it.
//
// It is not the release version: rolling upgrades exchange the SemVer release
// between nodes separately.
//
// Mixed versions. Nodes do not negotiate WireVersion; it is only reported to
// clients. Version 2 (#923) removes the DatabaseUpdateConnection RPC and
// reserves the vector requests' shard_id fields:
//
//   - A version 1 client against a version 2 node: a DatabaseUpdateConnection
//     call is answered as an unknown method (gRPC Unimplemented) or an unknown
//     route; a vector request's shard_id is skipped by the gRPC server as an
//     unknown field, and a REST vector body carrying shardId is refused by its
//     strict decoder. The database's binding decides the vector shard either
//     way.
//   - A version 1 node with the version 2 Raft entries: the same release
//     adds OpVectorMergeMetadata and OpVectorIndexPatch, which a version 1
//     binary does not know. featuregate.VectorMetadataMerge holds both: until
//     every replica of the group advertises it, a metadata merge and a
//     namespace patch are refused with *feature.NotActiveError before
//     anything is proposed, so no such entry reaches a version 1 replica.
//   - A version 2 node with version 1 Raft entries: OpVectorUpdateMetadata
//     and OpVectorIndexReconfigure keep their layout and replace semantics,
//     so an entry a version 1 node wrote replays to the same state.
//
// Version-to-version guarantees belong to the rolling-upgrades SPEC row
// (docs/SPEC.md, planned).
const WireVersion uint32 = 2
