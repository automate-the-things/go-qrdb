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

package tenantquota

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// recordOnlyTenants is a tenant.TenantServicer without a Quotas method: only
// GetTenant is implemented.
type recordOnlyTenants struct {
	tenant.TenantServicer
	info *tenant.TenantInfo
	err  error
}

func (r recordOnlyTenants) GetTenant(context.Context, string) (*tenant.TenantInfo, error) {
	return r.info, r.err
}

// quotaTenants is a tenant.TenantServicer that is its own quota.QuotaProvider.
type quotaTenants struct{ recordOnlyTenants }

func (quotaTenants) Quotas(context.Context, string) (*quota.Quotas, error) {
	return &quota.Quotas{MaxABACPolicies: 9}, nil
}

func TestOf(t *testing.T) {
	recorded := recordOnlyTenants{info: &tenant.TenantInfo{Quotas: &quota.Quotas{MaxABACPolicies: 3}}}
	for _, tc := range []struct {
		name string
		svc  tenant.TenantServicer
		want int64
	}{
		{"the service's own quotas", quotaTenants{recorded}, 9},
		{"the tenant record's quotas", recorded, 3},
		{"a record without quotas", recordOnlyTenants{info: &tenant.TenantInfo{}}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, err := Of(tc.svc).Quotas(t.Context(), "acme")
			if err != nil || q == nil || q.MaxABACPolicies != tc.want {
				t.Fatalf("Quotas = %+v, %v; want max_abac_policies %d", q, err, tc.want)
			}
		})
	}
	if _, err := Of(recordOnlyTenants{err: tenant.ErrTenantNotFound}).Quotas(t.Context(), "gone"); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("Quotas of a missing tenant = %v, want ErrTenantNotFound", err)
	}
}
