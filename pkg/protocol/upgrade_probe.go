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

//go:build qrdb_upgrade_probe

package protocol

// OpUpgradeProbe is reserved for the rolling-upgrade matrix's synthetic
// "N+1" command. It exists only in binaries built with the test-only
// qrdb_upgrade_probe tag, which apply it (as an MVCC put); every other
// binary refuses its byte as an invalid opcode, exactly as a binary of the
// previous release refuses a command it does not know. No production opcode
// may take this value. Payload: the EncodeMVCCPut payload.
const OpUpgradeProbe byte = 0xF0
