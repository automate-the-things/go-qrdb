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

package transport

import (
	"encoding/json"
	"testing"
)

func TestIdentity_TenantOwnerJSONRoundTrip(t *testing.T) {
	for _, owner := range []bool{true, false} {
		data, err := json.Marshal(&Identity{Subject: "1", TenantID: "acme", TenantOwner: owner})
		if err != nil {
			t.Fatalf("Marshal: %v", err)
		}
		var fields map[string]any
		if err := json.Unmarshal(data, &fields); err != nil {
			t.Fatalf("Unmarshal map: %v", err)
		}
		if got, ok := fields["tenantOwner"]; !ok || got != owner {
			t.Fatalf("tenantOwner key = %v (present=%v), want %v in %s", got, ok, owner, data)
		}
		var back Identity
		if err := json.Unmarshal(data, &back); err != nil {
			t.Fatalf("Unmarshal: %v", err)
		}
		if back.TenantOwner != owner {
			t.Fatalf("round trip TenantOwner = %v, want %v", back.TenantOwner, owner)
		}
	}
}

// TenantOwner is a typed field, never a Metadata entry.
func TestIdentity_TenantOwnerNotInMetadata(t *testing.T) {
	data, err := json.Marshal(&Identity{Subject: "1", TenantOwner: true, Metadata: map[string]string{"k": "v"}})
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	var back Identity
	if err := json.Unmarshal(data, &back); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if _, ok := back.Metadata["tenantOwner"]; ok {
		t.Fatalf("Metadata must not carry tenantOwner: %s", data)
	}
}
