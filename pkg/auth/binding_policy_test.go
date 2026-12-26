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

import (
	"errors"
	"strings"
	"testing"
)

func TestParseMTLSBindingPolicy(t *testing.T) {
	cases := []struct {
		in   string
		want MTLSBindingPolicy
	}{
		{"", MTLSBindingRequired},
		{"enrolled", MTLSBindingEnrolled},
		{"  Enrolled ", MTLSBindingEnrolled},
		{"required", MTLSBindingRequired},
		{"REQUIRED", MTLSBindingRequired},
	}
	for _, tc := range cases {
		got, err := ParseMTLSBindingPolicy(tc.in)
		if err != nil || got != tc.want {
			t.Fatalf("ParseMTLSBindingPolicy(%q) = (%v, %v), want (%v, nil)", tc.in, got, err, tc.want)
		}
	}
}

// TestParseMTLSBindingPolicy_UnknownFailsRatherThanGuessing: a typo resolves to
// neither posture, because either guess is wrong for somebody.
func TestParseMTLSBindingPolicy_UnknownFailsRatherThanGuessing(t *testing.T) {
	for _, in := range []string{"require", "strict", "on", "enrolled,required"} {
		_, err := ParseMTLSBindingPolicy(in)
		var inv *InvalidMTLSBindingPolicyError
		if !errors.As(err, &inv) || inv.Value != in {
			t.Fatalf("ParseMTLSBindingPolicy(%q) err = %v, want *InvalidMTLSBindingPolicyError", in, err)
		}
		if !strings.Contains(err.Error(), `"enrolled" or "required"`) {
			t.Fatalf("error %q does not name the accepted values", err.Error())
		}
	}
}

func TestMTLSBindingPolicy_String(t *testing.T) {
	if MTLSBindingEnrolled.String() != "enrolled" || MTLSBindingRequired.String() != "required" {
		t.Fatalf("String() = %q/%q", MTLSBindingEnrolled, MTLSBindingRequired)
	}
	// The zero value is the compliant posture (go-qrdb#548): an embedder that
	// never sets this field gets "required", not the historical "enrolled".
	var zero MTLSBindingPolicy
	if zero != MTLSBindingRequired {
		t.Fatal("zero value is not MTLSBindingRequired")
	}
}
