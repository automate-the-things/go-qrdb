// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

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
const WireVersion uint32 = 1
