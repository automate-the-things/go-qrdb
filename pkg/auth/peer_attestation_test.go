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

package auth

import "testing"

// The failure class is the audit spelling a composer and an operator both
// read, so each value's spelling is pinned, and an out-of-range value is named
// rather than rendered as an empty attribute.
func TestPeerAttestationFailure_String(t *testing.T) {
	cases := map[PeerAttestationFailure]string{
		PeerAttestationFailureNone:          "none",
		PeerAttestationFailureAbsence:       "absence",
		PeerAttestationFailureCryptographic: "cryptographic",
		PeerAttestationFailure(99):          "unknown",
	}
	for f, want := range cases {
		if got := f.String(); got != want {
			t.Errorf("PeerAttestationFailure(%d).String() = %q, want %q", int(f), got, want)
		}
	}
}

func TestPeerAttestationFailure_ZeroValueIsNone(t *testing.T) {
	var verdict PeerAttestation
	if verdict.Failure != PeerAttestationFailureNone || verdict.Passed {
		t.Fatalf("zero verdict = %+v, want not passed with no failure class", verdict)
	}
}
