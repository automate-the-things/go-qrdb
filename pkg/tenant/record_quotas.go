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
