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


package tenant

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

// TestTenantRecordCodec_CarriesTheCleanupClaim: the stored form of a tenant
// record carries the reconcile pass's cleanup claim, which TenantInfo keeps
// unexported, and decodes it back; a plain json encoding of TenantInfo (its
// API form) does not expose it.
func TestTenantRecordCodec_CarriesTheCleanupClaim(t *testing.T) {
	until := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	in := TenantInfo{ID: "acme", Name: "acme", Status: StatusProvisioning,
		cleanupClaim: &ProvisioningCleanupClaim{Holder: "pass-1", Until: until}}
	data, err := marshalTenantRecord(&in)
	if err != nil {
		t.Fatalf("marshalTenantRecord: %v", err)
	}
	var out TenantInfo
	if err := unmarshalTenantRecord(data, &out); err != nil {
		t.Fatalf("unmarshalTenantRecord: %v", err)
	}
	if out.ID != "acme" || out.Status != StatusProvisioning {
		t.Fatalf("decoded record = %+v, want the encoded fields", out)
	}
	if out.cleanupClaim == nil || out.cleanupClaim.Holder != "pass-1" || !out.cleanupClaim.Until.Equal(until) {
		t.Fatalf("decoded claim = %+v, want holder pass-1 until %v", out.cleanupClaim, until)
	}
	in.cleanupClaim = nil
	data, err = marshalTenantRecord(&in)
	if err != nil {
		t.Fatalf("marshalTenantRecord: %v", err)
	}
	out = TenantInfo{cleanupClaim: &ProvisioningCleanupClaim{Holder: "stale"}}
	if err := unmarshalTenantRecord(data, &out); err != nil {
		t.Fatalf("unmarshalTenantRecord: %v", err)
	}
	if out.cleanupClaim != nil {
		t.Fatalf("a record without a claim decoded with claim %+v", out.cleanupClaim)
	}
	api, err := json.Marshal(TenantInfo{ID: "acme", cleanupClaim: &ProvisioningCleanupClaim{Holder: "pass-1"}})
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	if strings.Contains(string(api), "cleanup_claim") {
		t.Fatalf("TenantInfo's API form exposes the cleanup claim: %s", api)
	}
}
