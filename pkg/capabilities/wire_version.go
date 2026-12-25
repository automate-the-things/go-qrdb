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
const WireVersion uint32 = 2
