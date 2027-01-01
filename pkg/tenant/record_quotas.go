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

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
)

// QuotasOf returns the quota.QuotaProvider of svc: svc itself when it is
// one, and otherwise (the seal-disabled tenant service) a provider of the
// limits on the tenant's record, or none.
func QuotasOf(svc TenantServicer) quota.QuotaProvider {
	if provider, ok := svc.(quota.QuotaProvider); ok {
		return provider
	}
	return recordQuotas{svc: svc}
}

type recordQuotas struct {
	svc TenantServicer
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
