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
