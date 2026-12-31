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

package quota

import "testing"

// TestEntitlements_AllowsBarrierMode_Default proves an empty AllowedBarrierModes
// permits the built-in software strategies and fail-closes hardware ones.
func TestEntitlements_AllowsBarrierMode_Default(t *testing.T) {
	e := &Entitlements{} // empty -> software defaults
	for _, mode := range []string{"none", "passphrase", "shamir"} {
		if !e.AllowsBarrierMode(mode) {
			t.Errorf("default AllowsBarrierMode(%q) = false, want true", mode)
		}
	}
	for _, mode := range []string{"tpm2", "pkcs11", "fido2", "cloud-kms"} {
		if e.AllowsBarrierMode(mode) {
			t.Errorf("default AllowsBarrierMode(%q) = true, want false (hardware must be granted)", mode)
		}
	}
}

// TestAllowsBarrierMode_OwnerKeyIsASoftwareDefault proves a tenant without an
// explicit list may choose owner-key, and one with a list only when it names it.
func TestAllowsBarrierMode_OwnerKeyIsASoftwareDefault(t *testing.T) {
	if e := (&Entitlements{}); !e.AllowsBarrierMode("owner-key") {
		t.Error("default AllowsBarrierMode(owner-key) = false, want true")
	}
	if e := (&Entitlements{AllowedBarrierModes: []string{"passphrase"}}); e.AllowsBarrierMode("owner-key") {
		t.Error("AllowsBarrierMode(owner-key) = true with a list that does not name it, want false")
	}
}

// TestEntitlements_AllowsBarrierMode_Explicit proves a non-empty list is the
// exact allowed set (software defaults no longer implied).
func TestEntitlements_AllowsBarrierMode_Explicit(t *testing.T) {
	e := &Entitlements{AllowedBarrierModes: []string{"passphrase", "tpm2"}}
	if !e.AllowsBarrierMode("passphrase") || !e.AllowsBarrierMode("tpm2") {
		t.Fatal("explicitly listed modes must be allowed")
	}
	if e.AllowsBarrierMode("shamir") {
		t.Error("shamir not in explicit list must be denied")
	}
	if e.AllowsBarrierMode("none") {
		t.Error("none not in explicit list must be denied")
	}
}

// TestQuotas_AllowsSystemBarrier proves the quota gates the system-barrier option:
// 0 disallows; >0 and -1 allow.
func TestQuotas_AllowsSystemBarrier(t *testing.T) {
	if (&Quotas{SystemBarrierQuota: 0}).AllowsSystemBarrier() {
		t.Error("SystemBarrierQuota=0 must disallow the system-barrier option")
	}
	if !(&Quotas{SystemBarrierQuota: 1024}).AllowsSystemBarrier() {
		t.Error("SystemBarrierQuota>0 must allow the option")
	}
	if !(&Quotas{SystemBarrierQuota: -1}).AllowsSystemBarrier() {
		t.Error("SystemBarrierQuota=-1 (unlimited) must allow the option")
	}
}

// TestQuotas_SystemBarrierBytesRemaining covers unlimited, capped, and exhausted.
func TestQuotas_SystemBarrierBytesRemaining(t *testing.T) {
	if got := (&Quotas{SystemBarrierQuota: -1}).SystemBarrierBytesRemaining(); got <= 0 {
		t.Errorf("unlimited remaining = %d, want large positive", got)
	}
	if got := (&Quotas{SystemBarrierQuota: 1000, CurrentSystemBarrierBytes: 300}).SystemBarrierBytesRemaining(); got != 700 {
		t.Errorf("remaining = %d, want 700", got)
	}
	if got := (&Quotas{SystemBarrierQuota: 1000, CurrentSystemBarrierBytes: 1500}).SystemBarrierBytesRemaining(); got != 0 {
		t.Errorf("exhausted remaining = %d, want 0", got)
	}
}
