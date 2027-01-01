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

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestABACPoliciesResource(t *testing.T) {
	if got := ResourceABACPolicies.String(); got != "abac_policies" {
		t.Errorf("ResourceABACPolicies.String() = %q, want %q", got, "abac_policies")
	}
	if ResourceABACPolicies <= ResourceSQLiteDatabases {
		t.Errorf("ResourceABACPolicies = %d, want it appended after ResourceSQLiteDatabases (%d)",
			ResourceABACPolicies, ResourceSQLiteDatabases)
	}
	q := &Quotas{MaxABACPolicies: 7}
	if limit, err := q.Limit(ResourceABACPolicies); err != nil || limit != 7 {
		t.Errorf("Limit(ResourceABACPolicies) = %d, %v, want 7, nil", limit, err)
	}
}

// TestABACPoliciesHaveNoStoredUsage pins that the count of a tenant's
// policies is never read from or written to the quota record: the policy
// records are the count.
func TestABACPoliciesHaveNoStoredUsage(t *testing.T) {
	q := &Quotas{}
	var invalid *InvalidResourceError
	if _, err := q.CurrentUsage(ResourceABACPolicies); !errors.As(err, &invalid) {
		t.Errorf("CurrentUsage = %v, want *InvalidResourceError", err)
	}
	if err := q.SetCurrentUsage(ResourceABACPolicies, 1); !errors.As(err, &invalid) {
		t.Errorf("SetCurrentUsage = %v, want *InvalidResourceError", err)
	}
}

func TestABACPoliciesQuotaJSON(t *testing.T) {
	raw, err := json.Marshal(Quotas{MaxABACPolicies: 4})
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if !strings.Contains(string(raw), `"max_abac_policies":4`) {
		t.Errorf("max_abac_policies missing: %s", raw)
	}
	var back Quotas
	if err := json.Unmarshal(raw, &back); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if back.MaxABACPolicies != 4 {
		t.Errorf("round trip MaxABACPolicies = %d, want 4", back.MaxABACPolicies)
	}
}
