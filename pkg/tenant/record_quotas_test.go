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
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
)

// recordOnlyTenants is a TenantServicer without a Quotas method: only
// GetTenant is implemented.
type recordOnlyTenants struct {
	TenantServicer
	info *TenantInfo
	err  error
}

func (r recordOnlyTenants) GetTenant(context.Context, string) (*TenantInfo, error) {
	return r.info, r.err
}

// quotaTenants is a TenantServicer that is its own quota.QuotaProvider.
type quotaTenants struct{ recordOnlyTenants }

func (quotaTenants) Quotas(context.Context, string) (*quota.Quotas, error) {
	return &quota.Quotas{MaxABACPolicies: 9}, nil
}

func TestQuotasOf(t *testing.T) {
	recorded := recordOnlyTenants{info: &TenantInfo{Quotas: &quota.Quotas{MaxABACPolicies: 3}}}
	for _, tc := range []struct {
		name string
		svc  TenantServicer
		want int64
	}{
		{"the service's own quotas", quotaTenants{recorded}, 9},
		{"the tenant record's quotas", recorded, 3},
		{"a record without quotas", recordOnlyTenants{info: &TenantInfo{}}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, err := QuotasOf(tc.svc).Quotas(t.Context(), "acme")
			if err != nil || q == nil || q.MaxABACPolicies != tc.want {
				t.Fatalf("Quotas = %+v, %v; want max_abac_policies %d", q, err, tc.want)
			}
		})
	}
	if _, err := QuotasOf(recordOnlyTenants{err: ErrTenantNotFound}).Quotas(t.Context(), "gone"); !errors.Is(err, ErrTenantNotFound) {
		t.Fatalf("Quotas of a missing tenant = %v, want ErrTenantNotFound", err)
	}
}
