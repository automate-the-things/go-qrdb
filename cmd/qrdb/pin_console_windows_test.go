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

//go:build windows

package main

import (
	"bytes"
	"errors"
	"testing"
	"unicode/utf16"
)

// TestUTF16ToPIN checks the console PIN conversion gives the UTF-8 bytes
// a PIN file with the same characters holds, and rejects lone surrogates.
func TestUTF16ToPIN(t *testing.T) {
	cases := []struct {
		name string
		in   []uint16
		want []byte
		err  error
	}{
		{"latin", utf16.Encode([]rune("12345é")), []byte("12345\xc3\xa9"), nil},
		{"surrogate pair", utf16.Encode([]rune("pin\U0001F511")), []byte("pin\xf0\x9f\x94\x91"), nil},
		{"empty", nil, []byte{}, nil},
		{"lone high surrogate", []uint16{'1', 0xD83D}, nil, errPINInvalidUTF16},
		{"lone low surrogate", []uint16{0xDD11, '1'}, nil, errPINInvalidUTF16},
		{"high then non-surrogate", []uint16{0xD83D, '1'}, nil, errPINInvalidUTF16},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := utf16ToPIN(tc.in)
			if !errors.Is(err, tc.err) {
				t.Fatalf("utf16ToPIN(%#x) error = %v, want %v", tc.in, err, tc.err)
			}
			if tc.err != nil {
				if got != nil {
					t.Fatalf("utf16ToPIN(%#x) = %q on error, want nil", tc.in, got)
				}
				return
			}
			if !bytes.Equal(got, tc.want) {
				t.Fatalf("utf16ToPIN(%#x) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}
