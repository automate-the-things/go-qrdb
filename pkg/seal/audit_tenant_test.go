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

package seal

import (
	"encoding/json"
	"testing"
)

// TestAuditEvent_TenantIDRoundTrips asserts a tenant-scoped event's
// TenantID survives a JSON round trip, which is how this event travels from
// a per-tenant barrier component to an adapter on the tenant-queryable
// audit plane.
func TestAuditEvent_TenantIDRoundTrips(t *testing.T) {
	ev := AuditEvent{Subject: "alice", TenantID: "acme", Action: "holder-claim", Resource: "barrier", ResourceID: "root-key", Outcome: "success"}
	raw, err := json.Marshal(ev)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var out AuditEvent
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if out.TenantID != "acme" {
		t.Fatalf("TenantID = %q, want acme", out.TenantID)
	}
}

// TestAuditEvent_EmptyTenantIDOmittedFromJSON asserts a system-barrier
// event (no tenant) does not carry an explicit empty tenant_id field,
// matching every other omitempty field on this type.
func TestAuditEvent_EmptyTenantIDOmittedFromJSON(t *testing.T) {
	ev := AuditEvent{Subject: "system", Action: "unseal", Resource: "barrier", Outcome: "success"}
	raw, err := json.Marshal(ev)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var fields map[string]any
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatalf("unmarshal to map: %v", err)
	}
	if _, present := fields["tenant_id"]; present {
		t.Fatalf("tenant_id should be omitted when empty, got %v", fields)
	}
}
