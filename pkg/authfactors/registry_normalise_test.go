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

package authfactors

import (
	"errors"
	"testing"
)

// TestFactorRegistry_NamesAreNormalised: the registry keys a factor by the
// same normalisation the auth-factor service dispatches on, so "PIV" and
// "piv" are one factor -- a second registration is refused, and a lookup in
// either spelling finds it.
func TestFactorRegistry_NamesAreNormalised(t *testing.T) {
	r := NewFactorRegistry()
	upper := &stubFactor{name: "PIV"}
	if err := r.Register(upper); err != nil {
		t.Fatalf("Register(PIV): %v", err)
	}
	var dup *FactorAlreadyRegisteredError
	if err := r.Register(&stubFactor{name: "piv"}); !errors.As(err, &dup) {
		t.Fatalf("Register(piv) after PIV = %v, want *FactorAlreadyRegisteredError", err)
	}
	for _, name := range []string{"piv", "PIV", "Piv"} {
		got, err := r.Lookup(name)
		if err != nil || got != upper {
			t.Fatalf("Lookup(%q) = %v, %v; want the registered factor", name, got, err)
		}
	}
	r.Unregister("Piv")
	if _, err := r.Lookup("piv"); err == nil {
		t.Fatal("Unregister in another spelling left the factor registered")
	}
}

func TestNormalizeName(t *testing.T) {
	if NormalizeName("FIDO2") != NormalizeName("fido2") || NormalizeName("PIV") != "piv" {
		t.Fatal("NormalizeName does not fold case")
	}
}
