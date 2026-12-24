// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package lifecycle

import (
	"context"
	"sync"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/internal/homecoord"
	"github.com/jeremyhahn/go-qrdb/internal/homevector"
	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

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
	// limits are the node's per-store limits, which each home's engines
	// enforce as the shared store's do.
	limits homeLimits
	// leased holds each tenant's HomeServices bundle by tenant ID, under
	// leasedMu: the caches built over it are keyed by its address.
	leasedMu sync.Mutex
	leased   map[string]*server.DatabaseServices
}

// homeLimits are the options of the services a tenant's databases use in its
// standalone home; set by BuildServices.
type homeLimits struct {
	kv         []service.KVServiceOption
	index      []service.IndexServiceOption
	batch      []service.BatchServiceOption
	timeSeries []service.TimeSeriesServiceOption
	vector     []service.VectorServiceOption
}

// OpenHomeServices opens tenantID's home over its registered barrier for one
// operation and returns the home's engines, the same pointer for as long as
// the home is open, and the release the operation calls when it ends. A
// sealed tenant is refused.
func (s *homeServiceSource) OpenHomeServices(ctx context.Context, tenantID string) (*server.DatabaseServices, func(), error) {
	home, release, err := s.open(ctx, tenantID)
	if err != nil {
		return nil, nil, err
	}
	return home.bundle, release, nil
}

// PeekHomeServices is OpenHomeServices for a periodic look into tenantID's
// home: it does not count as a use of the home, which the pool therefore
// still closes when nothing else uses it, and it refuses a home that is not
// open rather than opening it.
func (s *homeServiceSource) PeekHomeServices(ctx context.Context, tenantID string) (*server.DatabaseServices, func(), error) {
	home, release, err := s.visit(ctx, tenantID)
	if err != nil {
		return nil, nil, err
	}
	return home.bundle, release, nil
}

// open is OpenHomeServices returning the open home itself.
func (s *homeServiceSource) open(ctx context.Context, tenantID string) (*LocalTenantHome, func(), error) {
	tb, err := s.registry.GetTenant(tenantID)
	if err != nil {
		return nil, nil, err
	}
	return s.admit(ctx, tenantID, func() (*LocalTenantHome, func(), error) {
		return s.homes.openHome(ctx, tb, true)
	})
}

// visit is open for the node's own periodic work: it finds tenantID's home
// only while it is open, and does not count as a use of it, so the pool still
// closes a home no caller uses.
func (s *homeServiceSource) visit(ctx context.Context, tenantID string) (*LocalTenantHome, func(), error) {
	tb, err := s.registry.GetTenant(tenantID)
	if err != nil {
		return nil, nil, err
	}
	return s.admit(ctx, tenantID, func() (*LocalTenantHome, func(), error) {
		return s.homes.peekHome(tb)
	})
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
	release, err := h.enter(false)
	if err != nil {
		return nil, nil, err
	}
	return h, release, nil
}

// admit runs lease past the gate and returns its home, with a release that
// ends the lease and then the admission.
func (s *homeServiceSource) admit(ctx context.Context, tenantID string, lease func() (*LocalTenantHome, func(), error)) (*LocalTenantHome, func(), error) {
	admitted := func() {}
	var err error
	if ca, ok := s.gate.(tenant.ContextHomeAdmission); ok {
		admitted, err = ca.AdmitHomeContext(ctx, tenantID)
	} else if s.gate != nil {
		admitted, err = s.gate.AdmitHome(tenantID)
	}
	if err != nil {
		return nil, nil, err
	}
	home, closeLease, err := lease()
	if err != nil {
		admitted()
		return nil, nil, err
	}
	return home, func() {
		closeLease()
		admitted()
	}, nil
}

// HomeServices returns the engines tenantID's databases are served from: the
// home's, opened for each call and released when it ends, so a caller may
// hold them for longer than the home stays open. Every call is refused while
// the tenant is sealed. The pointer is the same for the life of the node.
func (s *homeServiceSource) HomeServices(tenantID string) (*server.DatabaseServices, error) {
	s.leasedMu.Lock()
	defer s.leasedMu.Unlock()
	if svcs, ok := s.leased[tenantID]; ok {
		return svcs, nil
	}
	if _, err := s.registry.GetTenant(tenantID); err != nil {
		return nil, err
	}
	host := &leasedHomeHost{src: s, tenantID: tenantID}
	svcs := &server.DatabaseServices{
		Name:        database.TenantHomeName,
		KV:          service.NewKVService(host, 0, s.limits.kv...),
		MVCC:        service.NewMVCCKVService(host, 0),
		Batch:       service.NewBatchService(host, 0, s.limits.batch...),
		Transaction: service.NewTransactionService(host, 0),
		Lease:       service.NewLeaseService(host, 0),
		Index:       service.NewIndexService(host, 0, s.limits.index...),
		TimeSeries:  service.NewTimeSeriesService(host, 0, s.limits.timeSeries...),
		Watch:       &leasedHomeWatch{host},
		Vector:      homevector.NewService(host.openVectors),
	}
	if s.leased == nil {
		s.leased = make(map[string]*server.DatabaseServices)
	}
	s.leased[tenantID] = svcs
	return svcs, nil
}

// SweepServices returns the engines the node's schedulers sweep in tenantID's
// home. Their calls do not count as a use of the home, and are refused once
// it is closed: they never open it.
func (s *homeServiceSource) SweepServices(tenantID string) *server.DatabaseServices {
	host := &leasedHomeHost{src: s, tenantID: tenantID, sweep: true}
	return &server.DatabaseServices{
		Name:       database.TenantHomeName,
		MVCC:       service.NewMVCCKVService(host, 0),
		TimeSeries: service.NewTimeSeriesService(host, 0, s.limits.timeSeries...),
	}
}

// leasedHomeHost is the service.Host of a tenant's standalone home. The home
// closes when the tenant seals or the home is idle, so every call opens it
// and releases it.
type leasedHomeHost struct {
	src      *homeServiceSource
	tenantID string
	// sweep is set for the node's own periodic work (homeServiceSource.visit).
	sweep bool
}

// Compile-time interface checks.
var (
	_ service.Host          = (*leasedHomeHost)(nil)
	_ service.WatchServicer = (*leasedHomeWatch)(nil)
)

// inLeasedHome runs fn over h's home, open for the call.
func inLeasedHome[T any](ctx context.Context, h *leasedHomeHost, fn func(*LocalTenantHome) (T, error)) (T, error) {
	open := h.src.open
	if h.sweep {
		open = h.src.visit
	}
	home, release, err := open(ctx, h.tenantID)
	if err != nil {
		var zero T
		return zero, err
	}
	defer release()
	return fn(home)
}

// openVectors opens h's home and its vector service for one call.
func (h *leasedHomeHost) openVectors(ctx context.Context) (service.VectorServicer, func(), error) {
	home, release, err := h.src.open(ctx, h.tenantID)
	if err != nil {
		return nil, nil, err
	}
	svc, err := home.vectors.Open()
	if err != nil {
		release()
		return nil, nil, &LocalTenantHomeError{TenantID: h.tenantID, Err: err}
	}
	return svc, release, nil
}

// ID implements service.Host.
func (h *leasedHomeHost) ID() string { return database.TenantHomeName }

// RaftAddress implements service.Host: a standalone home has none.
func (h *leasedHomeHost) RaftAddress() string { return "" }

// NodeIdentity implements service.Host: a standalone home has none.
func (h *leasedHomeHost) NodeIdentity() string { return "" }

// SyncPropose implements service.Host.
func (h *leasedHomeHost) SyncPropose(ctx context.Context, shardID uint64, cmd []byte) (sm.Result, error) {
	return inLeasedHome(ctx, h, func(home *LocalTenantHome) (sm.Result, error) { return home.host.SyncPropose(ctx, shardID, cmd) })
}

// SyncRead implements service.Host.
func (h *leasedHomeHost) SyncRead(ctx context.Context, shardID uint64, query interface{}) (interface{}, error) {
	return inLeasedHome(ctx, h, func(home *LocalTenantHome) (interface{}, error) { return home.host.SyncRead(ctx, shardID, query) })
}

// ProposeWithMode implements service.Host.
func (h *leasedHomeHost) ProposeWithMode(ctx context.Context, shardID uint64, cmd []byte, mode writemode.Mode) (sm.Result, error) {
	return inLeasedHome(ctx, h, func(home *LocalTenantHome) (sm.Result, error) {
		return home.host.ProposeWithMode(ctx, shardID, cmd, mode)
	})
}

// StaleRead implements service.Host.
func (h *leasedHomeHost) StaleRead(ctx context.Context, shardID uint64, query interface{}) (interface{}, error) {
	return inLeasedHome(ctx, h, func(home *LocalTenantHome) (interface{}, error) { return home.host.StaleRead(ctx, shardID, query) })
}

// ReadWithConsistency implements service.Host.
func (h *leasedHomeHost) ReadWithConsistency(ctx context.Context, shardID uint64, query interface{}, opts consistency.ReadOptions) (interface{}, error) {
	return inLeasedHome(ctx, h, func(home *LocalTenantHome) (interface{}, error) {
		return home.host.ReadWithConsistency(ctx, shardID, query, opts)
	})
}

// FollowerRead implements service.Host.
func (h *leasedHomeHost) FollowerRead(ctx context.Context, shardID uint64, query interface{}) (interface{}, error) {
	return inLeasedHome(ctx, h, func(home *LocalTenantHome) (interface{}, error) { return home.host.FollowerRead(ctx, shardID, query) })
}

// LeaderID implements service.Host.
func (h *leasedHomeHost) LeaderID(shardID uint64) (id uint64, known bool, err error) {
	id, err = inLeasedHome(context.Background(), h, func(home *LocalTenantHome) (uint64, error) {
		var lerr error
		id, known, lerr = home.host.LeaderID(shardID)
		return id, lerr
	})
	return id, known, err
}

// ShardInfo reports the home's store as its own leader (service.ShardLeader).
func (h *leasedHomeHost) ShardInfo(shardID uint64) (*quicraft.ShardInfo, error) {
	return inLeasedHome(context.Background(), h, func(home *LocalTenantHome) (*quicraft.ShardInfo, error) { return home.host.ShardInfo(shardID) })
}

// Close implements service.Host. LocalTenantHomes closes the home.
func (h *leasedHomeHost) Close() error { return nil }

// leasedHomeWatch is the watch service of a tenant's standalone home. A
// watch holds no lease: it ends when the home closes.
type leasedHomeWatch struct {
	host *leasedHomeHost
}

// Watch implements service.WatchServicer.
func (w *leasedHomeWatch) Watch(ctx context.Context, key string, opts ...watch.WatchOption) (watch.Watcher, error) {
	return inLeasedHome(ctx, w.host, func(home *LocalTenantHome) (watch.Watcher, error) {
		return home.services.Watch.Watch(ctx, key, opts...)
	})
}

// WatchPrefix implements service.WatchServicer.
func (w *leasedHomeWatch) WatchPrefix(ctx context.Context, prefix string, opts ...watch.WatchOption) (watch.Watcher, error) {
	return inLeasedHome(ctx, w.host, func(home *LocalTenantHome) (watch.Watcher, error) {
		return home.services.Watch.WatchPrefix(ctx, prefix, opts...)
	})
}

// WatchEntity implements service.WatchServicer.
func (w *leasedHomeWatch) WatchEntity(ctx context.Context, req *service.WatchEntityRequest) (<-chan service.WatchEntityEvent, error) {
	return inLeasedHome(ctx, w.host, func(home *LocalTenantHome) (<-chan service.WatchEntityEvent, error) {
		return home.services.Watch.WatchEntity(ctx, req)
	})
}

// WatchEntityType implements service.WatchServicer.
func (w *leasedHomeWatch) WatchEntityType(ctx context.Context, req *service.WatchEntityTypeRequest) (<-chan service.WatchEntityEvent, error) {
	return inLeasedHome(ctx, w.host, func(home *LocalTenantHome) (<-chan service.WatchEntityEvent, error) {
		return home.services.Watch.WatchEntityType(ctx, req)
	})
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
