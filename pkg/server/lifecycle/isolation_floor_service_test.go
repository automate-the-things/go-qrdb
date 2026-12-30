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
