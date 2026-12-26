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
