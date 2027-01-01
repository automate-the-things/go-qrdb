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

// Package tenantquota reads a tenant's quota limits through whichever tenant
// service the node runs.
package tenantquota

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// Of returns the quota.QuotaProvider of svc: svc itself when it is
// one, and otherwise (the seal-disabled tenant service) a provider of the
// limits on the tenant's record, or none.
func Of(svc tenant.TenantServicer) quota.QuotaProvider {
	if provider, ok := svc.(quota.QuotaProvider); ok {
		return provider
	}
	return recordQuotas{svc: svc}
}

type recordQuotas struct {
	svc tenant.TenantServicer
}

// Quotas implements quota.QuotaProvider.
func (p recordQuotas) Quotas(ctx context.Context, tenantID string) (*quota.Quotas, error) {
	info, err := p.svc.GetTenant(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	if info != nil && info.Quotas != nil {
		return info.Quotas, nil
	}
	return &quota.Quotas{}, nil
}
