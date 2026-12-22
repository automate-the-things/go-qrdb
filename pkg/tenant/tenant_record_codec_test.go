// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
