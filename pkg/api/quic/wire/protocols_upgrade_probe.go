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

//go:build qrdb_upgrade_probe && !qrdb_upgrade_gap

package wire

// ProtocolV4Probe is the ALPN identifier an upgrade-probe (N+1) build
// prefers. Its framing is exactly ProtocolV3's; only the name differs, so
// the rolling-upgrade tests prove that a mixed N / N+1 pair negotiates down
// to ProtocolV3 (the release keeps exactly the previous identifier, as
// Protocols documents) while two N+1 nodes negotiate the newer name.
const ProtocolV4Probe = "qrdb-quic/4-probe"

// buildProtocols is the synthetic N+1 list: its own identifier first, then
// the release's.
var buildProtocols = []string{ProtocolV4Probe, ProtocolV3}
