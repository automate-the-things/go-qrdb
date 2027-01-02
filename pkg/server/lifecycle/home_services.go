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

	"github.com/jeremyhahn/go-qrdb/internal/homecoord"
	"github.com/jeremyhahn/go-qrdb/internal/homestorage"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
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

// homeServiceSource gives the server the raw engines of each tenant's
// standalone home, for the data plane it keeps there. AttachLocalTenantHomes
// sets it on the barrier registry (homecoord.SetHomeServices), which the
// server is built with.
type homeServiceSource struct {
	homes    *LocalTenantHomes
	registry *seal.BarrierRegistry
	// gate admits each operation as it admits the home store's, so an
	// encryption migration fences and drains both; nil admits every one.
	gate tenant.HomeAdmission
}

// OpenHomeServices opens tenantID's home over its registered barrier for one
// operation and returns the home's engines, the same pointer for as long as
// the home is open, and the release the operation calls when it ends. A
// sealed tenant is refused.
func (s *homeServiceSource) OpenHomeServices(ctx context.Context, tenantID string) (*server.DatabaseServices, func(), error) {
	return s.withHome(ctx, tenantID, func(tb *seal.TenantBarrier) (*LocalTenantHome, func(), error) {
		return s.homes.openHome(ctx, tb, true)
	})
}

// PeekHomeServices is OpenHomeServices for a periodic look into tenantID's
// home: it does not count as a use of the home, which the pool therefore
// still closes when nothing else uses it, and it refuses a home that is not
// open rather than opening it.
func (s *homeServiceSource) PeekHomeServices(ctx context.Context, tenantID string) (*server.DatabaseServices, func(), error) {
	return s.withHome(ctx, tenantID, s.homes.peekHome)
}

// withHome admits one operation on tenantID's home through the gate and
// returns the engines of the home open leases, and the release of both.
func (s *homeServiceSource) withHome(ctx context.Context, tenantID string, open func(*seal.TenantBarrier) (*LocalTenantHome, func(), error)) (*server.DatabaseServices, func(), error) {
	tb, err := s.registry.GetTenant(tenantID)
	if err != nil {
		return nil, nil, err
	}
	admitted := func() {}
	if ca, ok := s.gate.(tenant.ContextHomeAdmission); ok {
		admitted, err = ca.AdmitHomeContext(ctx, tenantID)
	} else if s.gate != nil {
		admitted, err = s.gate.AdmitHome(tenantID)
	}
	if err != nil {
		return nil, nil, err
	}
	home, closeLease, err := open(tb)
	if err != nil {
		admitted()
		return nil, nil, err
	}
	return home.bundle, func() {
		closeLease()
		admitted()
	}, nil
}

// peekHome holds the home open over tb without counting as a use of it. It
// fails with homecoord.ErrHomeUnavailable when no home is open over tb.
func (l *LocalTenantHomes) peekHome(tb *seal.TenantBarrier) (*LocalTenantHome, func(), error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	h, ok := l.homes[tb.TenantID()]
	if !ok || h.barrier != tb || l.sealingOver(h.tenantID, tb.Barrier()) {
		return nil, nil, &LocalTenantHomeError{TenantID: tb.TenantID(), Err: homecoord.ErrHomeUnavailable}
	}
	release, err := h.hold(false)
	if err != nil {
		return nil, nil, err
	}
	return h, release, nil
}

// OpenHomes returns the tenants whose homes are open now.
func (s *homeServiceSource) OpenHomes() []string {
	s.homes.mu.Lock()
	defer s.homes.mu.Unlock()
	ids := make([]string, 0, len(s.homes.homes))
	for id := range s.homes.homes {
		ids = append(ids, id)
	}
	return ids
}
