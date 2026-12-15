// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
