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

//go:build qrdb_upgrade_probe

package protocol

// OpUpgradeProbe is reserved for the rolling-upgrade matrix's synthetic
// "N+1" command. It exists only in binaries built with the test-only
// qrdb_upgrade_probe tag, which apply it (as an MVCC put); every other
// binary refuses its byte as an invalid opcode, exactly as a binary of the
// previous release refuses a command it does not know. No production opcode
// may take this value. Payload: the EncodeMVCCPut payload.
const OpUpgradeProbe byte = 0xF0
