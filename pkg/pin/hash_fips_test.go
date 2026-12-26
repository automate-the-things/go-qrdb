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

package pin

import (
	"crypto/fips140"
	"testing"
)

// wantAlgorithm returns the hash algorithm AutoDetectHashConfig must pick for
// a given FIPS intent; a FIPS-module build is in FIPS mode regardless of the
// environment.
func wantAlgorithm(fipsIntent bool) HashAlgorithm {
	if fipsIntent || fips140.Enabled() {
		return HashPBKDF2
	}
	return HashArgon2id
}

// TestAutoDetectHashConfig_GOFIPS140 covers the environmental signal that the
// previous implementation ignored entirely: detection consulted
// crypto/fips140.Enabled alone, so a deployment that asked for FIPS through
// GOFIPS140 silently got Argon2id — and one that asked for GOFIPS140=off must
// still get Argon2id.
func TestAutoDetectHashConfig_GOFIPS140(t *testing.T) {
	tests := []struct {
		name   string
		value  string
		intent bool
	}{
		{name: "off", value: "off", intent: false},
		{name: "unset", value: "", intent: false},
		{name: "version", value: "v1.0.0", intent: true},
		{name: "latest", value: "latest", intent: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("GOFIPS140", tc.value)

			cfg := AutoDetectHashConfig()
			if want := wantAlgorithm(tc.intent); cfg.Algorithm != want {
				t.Fatalf("AutoDetectHashConfig with GOFIPS140=%q: Algorithm = %q, want %q",
					tc.value, cfg.Algorithm, want)
			}
		})
	}
}

// TestAutoDetectHashConfig_GOFIPS140Off_RoundTrips checks that the config the
// detector returns under GOFIPS140=off is usable end to end, and that the
// record carries the algorithm needed to verify it later.
func TestAutoDetectHashConfig_GOFIPS140Off_RoundTrips(t *testing.T) {
	t.Setenv("GOFIPS140", "off")

	cfg := AutoDetectHashConfig()
	cfg.Time = 1
	cfg.Memory = 8 * 1024

	record, err := hashPINWithConfig([]byte("auto-detect-pin"), cfg)
	if err != nil {
		t.Fatalf("hashPINWithConfig: %v", err)
	}
	if record.Algorithm != string(wantAlgorithm(false)) {
		t.Fatalf("record.Algorithm = %q, want %q", record.Algorithm, wantAlgorithm(false))
	}
	ok, err := verifyPINRecord([]byte("auto-detect-pin"), record)
	if err != nil {
		t.Fatalf("verifyPINRecord: %v", err)
	}
	if !ok {
		t.Fatal("verifyPINRecord: record did not verify against the original PIN")
	}
}
