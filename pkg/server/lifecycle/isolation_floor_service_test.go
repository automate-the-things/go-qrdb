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

package lifecycle

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TestApplyIsolationFloor_RealTenantService drives the start's exported entry
// point against a real tenant service: an empty tenant.isolation_policy
// leaves the stored floor alone, and a configured operator-access floor is
// written and read back before the call returns.
func TestApplyIsolationFloor_RealTenantService(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	svc, err := tenant.NewTenantService(seal.NewMemoryBackend(), newHomeRegistry(t), slog.Default())
	if err != nil {
		t.Fatalf("NewTenantService: %v", err)
	}
	before, err := svc.ClusterIsolationPolicy(ctx)
	if err != nil {
		t.Fatalf("ClusterIsolationPolicy: %v", err)
	}
	ApplyIsolationFloor(ctx, svc, "")
	if got, err := svc.ClusterIsolationPolicy(ctx); err != nil || got != before {
		t.Fatalf("floor after an empty policy = %q, %v; want %q unchanged", got, err, before)
	}
	ApplyIsolationFloor(ctx, svc, string(tenant.ClusterIsolationPolicyOperatorAccess))
	if got, err := svc.ClusterIsolationPolicy(ctx); err != nil || got != tenant.ClusterIsolationPolicyOperatorAccess {
		t.Fatalf("floor after operator-access = %q, %v; want %q", got, err, tenant.ClusterIsolationPolicyOperatorAccess)
	}
}
