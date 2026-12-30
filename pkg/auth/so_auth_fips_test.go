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
	"crypto/fips140"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal/kdf"
)

// wantFIPS folds the build-time FIPS module state into the expectation: a
// binary built with the FIPS 140-3 module active is in FIPS mode regardless
// of what the environment asks for.
func wantFIPS(intent bool) bool {
	return intent || fips140.Enabled()
}

// TestFIPSEnabled_HonoursGOFIPS140Off pins the correctness fix: the previous
// implementation tested only that GOFIPS140 was non-empty, so the explicit
// opt-out value "off" selected FIPS behaviour — the exact inverse of what the
// deployment asked for.
func TestFIPSEnabled_HonoursGOFIPS140Off(t *testing.T) {
	t.Setenv("GOFIPS140", "off")

	if got, want := fipsEnabled(), wantFIPS(false); got != want {
		t.Fatalf("fipsEnabled with GOFIPS140=off: got %v, want %v", got, want)
	}
}

// TestFIPSEnabled_GOFIPS140Values covers the remaining environmental states:
// unset is non-FIPS, and a module version or "latest" is a FIPS request.
func TestFIPSEnabled_GOFIPS140Values(t *testing.T) {
	tests := []struct {
		name   string
		value  string
		intent bool
	}{
		{name: "unset", value: "", intent: false},
		{name: "version", value: "v1.0.0", intent: true},
		{name: "latest", value: "latest", intent: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("GOFIPS140", tc.value)

			if got, want := fipsEnabled(), wantFIPS(tc.intent); got != want {
				t.Fatalf("fipsEnabled with GOFIPS140=%q: got %v, want %v", tc.value, got, want)
			}
		})
	}
}

// TestHashPIN_GOFIPS140Off_UsesArgon2id checks that the FIPS predicate
// actually drives KDF selection: GOFIPS140=off must yield an Argon2id
// record, which verifyPIN still accepts.
func TestHashPIN_GOFIPS140Off_UsesArgon2id(t *testing.T) {
	t.Setenv("GOFIPS140", "off")

	record, err := hashPIN([]byte("gofips140-off-pin"))
	if err != nil {
		t.Fatalf("hashPIN: %v", err)
	}

	want := kdf.VersionArgon2id
	if wantFIPS(false) {
		want = kdf.VersionPBKDF2SHA256
	}
	if !strings.HasPrefix(record, want+":") {
		t.Fatalf("hashPIN with GOFIPS140=off: got record %q, want KDF %q", record, want)
	}
	if err := verifyPIN([]byte("gofips140-off-pin"), record); err != nil {
		t.Fatalf("verifyPIN: %v", err)
	}
}
