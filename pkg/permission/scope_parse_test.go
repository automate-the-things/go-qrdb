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

package permission

import (
	"errors"
	"testing"
)

func TestParseScope_RoundTrip(t *testing.T) {
	for _, s := range []Scope{ScopeSelf, ScopeCross, ScopeTenantOnly} {
		got, err := ParseScope(s.String())
		if err != nil {
			t.Fatalf("ParseScope(%q): %v", s.String(), err)
		}
		if got != s {
			t.Fatalf("ParseScope(%q) = %v, want %v", s.String(), got, s)
		}
	}
}

func TestParseScope_UnknownFailsClosed(t *testing.T) {
	var invalid *InvalidScopeError
	got, err := ParseScope("totally-bogus")
	if !errors.As(err, &invalid) {
		t.Fatalf("ParseScope(bogus) err = %v, want *InvalidScopeError", err)
	}
	if got != ScopeSelf {
		t.Fatalf("ParseScope(bogus) = %v, want ScopeSelf (fail closed)", got)
	}
}

func TestScope_Valid(t *testing.T) {
	for _, s := range []Scope{ScopeSelf, ScopeCross, ScopeTenantOnly} {
		if !s.Valid() {
			t.Fatalf("Scope(%d).Valid() = false, want true", s)
		}
	}
	if Scope(99).Valid() {
		t.Fatal("Scope(99).Valid() = true, want false")
	}
}
