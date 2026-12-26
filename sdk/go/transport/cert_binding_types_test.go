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

package transport

import "testing"

func TestCertBindingKindLabel(t *testing.T) {
	cases := map[int]string{
		0:  CertBindingKindSPKIThumbprint,
		1:  CertBindingKindFullCertFingerprint,
		2:  CertBindingKindPIVAttested,
		3:  "unknown(3)",
		-1: "unknown(-1)",
	}
	for ordinal, want := range cases {
		if got := CertBindingKindLabel(ordinal); got != want {
			t.Errorf("CertBindingKindLabel(%d) = %q, want %q", ordinal, got, want)
		}
	}
}

// The labels are the wire contract; renaming one silently breaks every client
// that branches on it.
func TestCertBindingKindLabels_ArePinned(t *testing.T) {
	if CertBindingKindSPKIThumbprint != "spki_thumbprint" ||
		CertBindingKindFullCertFingerprint != "full_cert_fingerprint" ||
		CertBindingKindPIVAttested != "piv_attested" {
		t.Fatal("a CertBindingKind label changed; that is a wire-contract change")
	}
}
