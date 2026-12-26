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

	"github.com/jeremyhahn/go-qrdb/internal/homestorage"
)

// homeServicesHolder is the holder AttachLocalTenantHomes hands the tenant
// host registry: LocalTenantHomes, also serving each home's engines through
// the module-internal homestorage.Opener, so no exported type carries it.
type homeServicesHolder struct{ *LocalTenantHomes }

// Compile-time interface check.
var _ homestorage.Opener = homeServicesHolder{}

// OpenHomeServices implements homestorage.Opener over the tenant's
// registered barrier.
func (h homeServicesHolder) OpenHomeServices(ctx context.Context, tenantID string) (*homestorage.Services, func(), error) {
	tb, err := h.registry.GetTenant(tenantID)
	if err != nil {
		return nil, nil, err
	}
	home, release, err := h.openHome(ctx, tb, true)
	if err != nil {
		return nil, nil, err
	}
	svcs := home.Services()
	return &homestorage.Services{
		KV:          svcs.KV,
		MVCC:        svcs.MVCC,
		Transaction: svcs.Transaction,
		Lease:       svcs.Lease,
		Watch:       svcs.Watch,
	}, release, nil
}
