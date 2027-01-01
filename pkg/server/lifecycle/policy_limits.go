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
	"errors"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// policyLimits reports the max_abac_policies in force for a tenant: the
// limit its administrator set, and the operator's default where that is 0
// (the system default) and for a tenant that is not registered but that
// resolver serves from its own prefix.
type policyLimits struct {
	tenants  quota.QuotaProvider
	resolver tenant.StoreResolver
	defaults *quota.Quotas // nil: no operator default
}

var _ quota.QuotaProvider = policyLimits{}

// Quotas implements quota.QuotaProvider. Only MaxABACPolicies is set. A
// tenant without a record is asked of the resolver, whose refusal (a deleted
// tenant, a lookup that failed) is returned.
func (p policyLimits) Quotas(ctx context.Context, tenantID string) (*quota.Quotas, error) {
	set, err := p.tenants.Quotas(ctx, tenantID)
	if errors.Is(err, tenant.ErrTenantNotFound) {
		set = nil
		_, err = p.resolver.Resolve(ctx, tenantID)
	}
	if err != nil {
		return nil, err
	}
	var limit int64
	if set != nil {
		limit = set.MaxABACPolicies
	}
	if limit == 0 && p.defaults != nil {
		limit = p.defaults.MaxABACPolicies
	}
	return &quota.Quotas{MaxABACPolicies: limit}, nil
}
