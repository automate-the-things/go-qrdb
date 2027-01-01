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

//go:build qrdb_upgrade_probe && qrdb_upgrade_gap

package wire

// ProtocolV5Gap is the ALPN identifier of the test-only synthetic N+2 build
// (tags qrdb_upgrade_probe and qrdb_upgrade_gap).
const ProtocolV5Gap = "qrdb-quic/5-gap"

// ProtocolV4Probe is the synthetic N+1 identifier, which N+2 keeps as its
// one previous entry.
const ProtocolV4Probe = "qrdb-quic/4-probe"

// buildProtocols is the synthetic N+2 list: it keeps N+1's identifier and
// drops ProtocolV3, so an N+2 node and an N node share no identifier and the
// handshake ends in the no_application_protocol alert.
var buildProtocols = []string{ProtocolV5Gap, ProtocolV4Probe}
