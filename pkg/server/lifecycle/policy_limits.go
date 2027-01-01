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

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
)

// policyLimits reports the max_abac_policies in force for a tenant: the
// limit its administrator set, and the operator's default where that is 0
// (the system default).
type policyLimits struct {
	tenants  quota.QuotaProvider
	defaults *quota.Quotas // nil: no operator default
}

var _ quota.QuotaProvider = policyLimits{}

// Quotas implements quota.QuotaProvider. Only MaxABACPolicies is set.
func (p policyLimits) Quotas(ctx context.Context, tenantID string) (*quota.Quotas, error) {
	set, err := p.tenants.Quotas(ctx, tenantID)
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
