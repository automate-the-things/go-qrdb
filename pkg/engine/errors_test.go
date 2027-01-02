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

package engine

import (
	"errors"
	"testing"
)

func TestUnsupportedOperationError_Error(t *testing.T) {
	err := &UnsupportedOperationError{Op: 0xab}
	if got := err.Error(); got != "engine: unsupported operation: 0xab" {
		t.Errorf("Error() = %q, want %q", got, "engine: unsupported operation: 0xab")
	}
}

func TestUnsupportedOperationError_ErrorZero(t *testing.T) {
	err := &UnsupportedOperationError{Op: 0x00}
	if got := err.Error(); got != "engine: unsupported operation: 0x00" {
		t.Errorf("Error() = %q, want %q", got, "engine: unsupported operation: 0x00")
	}
}

func TestUnsupportedOperationError_ErrorsAs(t *testing.T) {
	var target *UnsupportedOperationError
	err := error(&UnsupportedOperationError{Op: 0xff})
	if !errors.As(err, &target) {
		t.Error("errors.As should match *UnsupportedOperationError")
	}
	if target.Op != 0xff {
		t.Errorf("Op = 0x%02x, want 0xff", target.Op)
	}
}

func TestUnsupportedOperationError_ErrorsIs(t *testing.T) {
	err := error(&UnsupportedOperationError{Op: 0x42})
	var otherErr *InvalidQueryError
	if errors.As(err, &otherErr) {
		t.Error("errors.As should not match *InvalidQueryError for *UnsupportedOperationError")
	}
}

func TestInvalidQueryError_Error(t *testing.T) {
	err := &InvalidQueryError{Reason: "bad type"}
	if got := err.Error(); got != "engine: invalid query: bad type" {
		t.Errorf("Error() = %q, want %q", got, "engine: invalid query: bad type")
	}
}

func TestInvalidQueryError_ErrorEmpty(t *testing.T) {
	err := &InvalidQueryError{Reason: ""}
	if got := err.Error(); got != "engine: invalid query: " {
		t.Errorf("Error() = %q, want %q", got, "engine: invalid query: ")
	}
}

func TestInvalidQueryError_ErrorsAs(t *testing.T) {
	var target *InvalidQueryError
	err := error(&InvalidQueryError{Reason: "unsupported query type"})
	if !errors.As(err, &target) {
		t.Error("errors.As should match *InvalidQueryError")
	}
	if target.Reason != "unsupported query type" {
		t.Errorf("Reason = %q, want %q", target.Reason, "unsupported query type")
	}
}

func TestInvalidQueryError_ErrorsIs(t *testing.T) {
	err := error(&InvalidQueryError{Reason: "test"})
	var otherErr *UnsupportedOperationError
	if errors.As(err, &otherErr) {
		t.Error("errors.As should not match *UnsupportedOperationError for *InvalidQueryError")
	}
}

func TestInvalidQueryError_UnsupportedQueryType_True(t *testing.T) {
	err := &InvalidQueryError{Reason: "unsupported query type"}
	if !err.UnsupportedQueryType() {
		t.Error("UnsupportedQueryType() = false, want true for the Lookup switch fallback reason")
	}
}

func TestInvalidQueryError_UnsupportedQueryType_False(t *testing.T) {
	tests := []string{
		"",
		"index not found: idx1",
		"compound index not found: idx1",
		"lessor not configured",
		"lease not found",
		"time-series storage not configured",
	}
	for _, reason := range tests {
		err := &InvalidQueryError{Reason: reason}
		if err.UnsupportedQueryType() {
			t.Errorf("UnsupportedQueryType() = true for reason %q, want false", reason)
		}
	}
}

func TestInvalidQueryError_LessorNotConfigured(t *testing.T) {
	for reason, want := range map[string]bool{
		"lessor not configured":  true,
		"unsupported query type": false,
		"lease not found":        false,
		"":                       false,
	} {
		if got := (&InvalidQueryError{Reason: reason}).LessorNotConfigured(); got != want {
			t.Errorf("LessorNotConfigured() = %v for reason %q, want %v", got, reason, want)
		}
	}
}

func TestHexByte(t *testing.T) {
	tests := []struct {
		name string
		b    byte
		want string
	}{
		{name: "zero", b: 0x00, want: "00"},
		{name: "low", b: 0x0a, want: "0a"},
		{name: "mid", b: 0x42, want: "42"},
		{name: "high", b: 0xff, want: "ff"},
		{name: "upper_nibble", b: 0xf0, want: "f0"},
		{name: "lower_nibble", b: 0x0f, want: "0f"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := hexByte(tt.b); got != tt.want {
				t.Errorf("hexByte(0x%02x) = %q, want %q", tt.b, got, tt.want)
			}
		})
	}
}

func TestHexByte_Boundary(t *testing.T) {
	if got := hexByte(0x9a); got != "9a" {
		t.Errorf("hexByte(0x9a) = %q, want %q", got, "9a")
	}
}
