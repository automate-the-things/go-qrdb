// Copyright 2025 Jeremy Hahn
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

	"github.com/jeremyhahn/go-qrdb/internal/homeservices"
)

// homeServicesHolder is the holder AttachLocalTenantHomes hands the tenant
// host registry: LocalTenantHomes, also serving each home's engines through
// the module-internal homeservices.Opener, so no exported type carries it.
type homeServicesHolder struct{ *LocalTenantHomes }

// Compile-time interface check.
var _ homeservices.Opener = homeServicesHolder{}

// OpenHomeServices implements homeservices.Opener over the tenant's
// registered barrier.
func (h homeServicesHolder) OpenHomeServices(_ context.Context, tenantID string) (*homeservices.Services, func(), error) {
	tb, err := h.registry.GetTenant(tenantID)
	if err != nil {
		return nil, nil, err
	}
	home, release, err := h.openHome(tb, true)
	if err != nil {
		return nil, nil, err
	}
	svcs := home.Services()
	return &homeservices.Services{
		KV:          svcs.KV,
		MVCC:        svcs.MVCC,
		Transaction: svcs.Transaction,
		Lease:       svcs.Lease,
		Watch:       svcs.Watch,
	}, release, nil
}
