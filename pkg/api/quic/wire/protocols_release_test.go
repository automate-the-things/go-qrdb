// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build !qrdb_upgrade_probe

package wire

import (
	"slices"
	"testing"
)

// TestProtocols_Release pins a release build's ALPN list: exactly
// ProtocolV3, handed out as a fresh copy so a caller that edits it (a
// tls.Config's NextProtos) cannot change what the next caller sees.
func TestProtocols_Release(t *testing.T) {
	got := Protocols()
	if !slices.Equal(got, []string{ProtocolV3}) {
		t.Fatalf("Protocols() = %q, want [%q]", got, ProtocolV3)
	}
	got[0] = "mutated"
	if again := Protocols(); !slices.Equal(again, []string{ProtocolV3}) {
		t.Fatalf("Protocols() after mutating a previous result = %q, want [%q]", again, ProtocolV3)
	}
}

// TestAccepts_Release: a release build accepts exactly ProtocolV3; an empty
// (un-negotiated) protocol and any other identifier are refused.
func TestAccepts_Release(t *testing.T) {
	for proto, want := range map[string]bool{
		ProtocolV3:          true,
		"":                  false,
		"qrdb-quic/2":       false,
		"qrdb-quic/4-probe": false,
		"h3":                false,
	} {
		if got := Accepts(proto); got != want {
			t.Errorf("Accepts(%q) = %v, want %v", proto, got, want)
		}
	}
}
