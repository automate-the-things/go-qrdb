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

package server

import (
	"context"
	"errors"
	"log/slog"
	"path/filepath"
	"sync"
	"time"

	"github.com/cockroachdb/pebble/v2"

	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/localengine"
	"github.com/jeremyhahn/go-qrdb/pkg/localengine/homestore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// LocalHomeEnginesConfig configures a LocalHomeEngines registry.
type LocalHomeEnginesConfig struct {
	// Barriers resolves each tenant's barrier; every home is written under
	// atrest.New(tb.Barrier()). Required.
	Barriers *seal.BarrierRegistry
	// DataRoot resolves a tenant's data root; the home engine is at
	// <data root>/databases. Required unless NodeBackend is memory.
	DataRoot TenantDataRootFunc
	// NodeBackend is the node's own store backend: a memory node gets memory
	// homes, every persistent backend Pebble homes (homestore.Backend).
	NodeBackend database.BackendType
	// Cache is the node-wide block cache every home reads through. Nil gives
	// each home its own.
	Cache *pebble.Cache
	// MaxOpen caps the homes open at once (storage.tenant_homes.max_open).
	// Zero means config.DefaultTenantHomesMaxOpen.
	MaxOpen int
	// IdleClose closes a home that is not busy and had no request for this
	// long. Zero disables the idle sweep.
	IdleClose time.Duration
	// Vectors serves each home's vector service; nil leaves Vector unset.
	Vectors *TenantVectors
	// WatchHubOptions are applied to every home's watch hub (the node's
	// watch.max_watchers cap).
	WatchHubOptions []watch.HubOption
	// ImportSession, Index and TimeSeries configure every home's services.
	ImportSession qrdbconfig.ImportSessionConfig
	Index         qrdbconfig.IndexConfig
	TimeSeries    qrdbconfig.TimeSeriesConfig
	// Logger receives the registry's records. Nil uses slog.Default().
	Logger *slog.Logger
}

// LocalHomeEngines opens one raft-free home engine per tenant on a standalone
// node: a Pebble store at <data root>/databases under the tenant's barrier,
// with its own watch hub, lessor and lease-expiry sweeper, and the full
// data-plane service set over a LocalBackend. A home opens on first use,
// closes after IdleClose when it is not busy, and at the MaxOpen cap the least
// recently used home that is not busy closes to admit another. A home is busy
// while a call holds it (Acquire), a watch is open on its hub, a lease (or an
// import session, which holds one) is live, or a vector call is in flight;
// when every open home is busy the open fails with the retryable
// *localengine.HomeEnginesExhaustedError. A home on a memory node is never idle-closed or
// evicted, since closing it drops its data.
//
// Seal (CloseFenced, Close), tenant delete (Close) and shutdown (CloseAll)
// close homes. LocalHomeEngines is safe for concurrent use.
type LocalHomeEngines struct {
	cfg         LocalHomeEnginesConfig
	backendType database.BackendType
	log         *slog.Logger

	mu     sync.Mutex
	homes  map[string]*localHome
	fenced map[string]*seal.TenantBarrier
	closed bool

	moveHold MoveHold

	stopSweep chan struct{}
	sweepDone chan struct{}
}

// localHome is one tenant's open (or opening) home engine.
type localHome struct {
	ready chan struct{} // closed once the open finished; err set on failure
	err   error

	barrier    *seal.TenantBarrier
	stg        storage.Storage
	hub        *watch.Hub
	lessor     *lease.Lessor
	local      *backend.LocalBackend
	services   *DatabaseServices
	stopExpiry func()

	pins     int
	lastUsed time.Time
}

// NewLocalHomeEngines builds the registry and, with IdleClose set on a
// persistent node, starts its idle sweep. CloseAll stops the sweep.
func NewLocalHomeEngines(cfg LocalHomeEnginesConfig) (*LocalHomeEngines, error) {
	backendType, err := homestore.Backend(cfg.NodeBackend)
	if err != nil {
		return nil, err
	}
	if cfg.MaxOpen <= 0 {
		cfg.MaxOpen = defaultTenantHomesMaxOpen
	}
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	e := &LocalHomeEngines{
		cfg:         cfg,
		backendType: backendType,
		log:         log.With("component", "local_home_engines"),
		homes:       make(map[string]*localHome),
	}
	if cfg.IdleClose > 0 && !e.memory() {
		e.stopSweep = make(chan struct{})
		e.sweepDone = make(chan struct{})
		go runIdleSweep(cfg.IdleClose, e.stopSweep, e.sweepDone, func(now time.Time) { e.CloseIdle(now) })
	}
	return e, nil
}

func (e *LocalHomeEngines) memory() bool { return e.backendType == database.BackendMemory }

// SetMoveHold installs the volume-pool move hold: while it holds a tenant,
// Services and Acquire refuse with ErrTenantMoveInProgress (retryable) and
// open nothing. Attach is not held back. Nil removes the hold.
func (e *LocalHomeEngines) SetMoveHold(h MoveHold) {
	e.mu.Lock()
	e.moveHold = h
	e.mu.Unlock()
}

// Services returns tenantID's data-plane service set, opening its home if it
// is closed. The vector service in it opens the tenant's vector store on its
// first call. A sealed barrier refuses with seal.ErrSealed, an unknown tenant
// with *HomeTenantNotFoundError.
func (e *LocalHomeEngines) Services(ctx context.Context, tenantID string) (*DatabaseServices, error) {
	svcs, release, err := e.acquire(ctx, tenantID, true)
	if err != nil {
		return nil, err
	}
	release()
	return svcs, nil
}

// Acquire is Services holding the home open until release runs: a caller
// routes one request through the returned services and then releases.
func (e *LocalHomeEngines) Acquire(ctx context.Context, tenantID string) (*DatabaseServices, func(), error) {
	return e.acquire(ctx, tenantID, true)
}

// Attach opens tenantID's home, lifting a CloseFenced fence; the move hold
// does not hold it back. It is the explicit re-open after a fence.
func (e *LocalHomeEngines) Attach(ctx context.Context, tenantID string) error {
	if e.cfg.Vectors != nil {
		e.cfg.Vectors.Unfence(tenantID)
	}
	_, release, err := e.acquire(ctx, tenantID, false)
	if err != nil {
		return err
	}
	release()
	return nil
}

// Started reports whether tenantID's home is open on this node.
func (e *LocalHomeEngines) Started(tenantID string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	h, ok := e.homes[tenantID]
	if !ok {
		return false
	}
	select {
	case <-h.ready:
		return h.err == nil
	default:
		return false
	}
}

// OpenCount reports how many homes are open or opening.
func (e *LocalHomeEngines) OpenCount() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.homes)
}

func (e *LocalHomeEngines) acquire(ctx context.Context, tenantID string, honourHolds bool) (*DatabaseServices, func(), error) {
	if honourHolds {
		// A move releases the tenant's barrier while it holds the tenant:
		// the request is refused as retryable before the barrier lookup
		// would report the tenant absent.
		e.mu.Lock()
		held := e.moveHold != nil && e.moveHold.HoldsTenant(tenantID)
		e.mu.Unlock()
		if held {
			return nil, nil, &TenantHostError{TenantID: tenantID, Op: "resolve", Err: ErrTenantMoveInProgress}
		}
	}
	tb, err := tenantHomeBarrier(e.cfg.Barriers, tenantID)
	if err != nil {
		if errors.Is(err, seal.ErrSealed) {
			// A seal path that did not close the home (a tenant sealed
			// by its own barrier call) leaves it open under a sealed
			// key: close it now that a request found it so.
			if cerr := e.Close(tenantID); cerr != nil {
				e.log.Warn("tenant home close on seal", "tenant_id", tenantID, "error", cerr)
			}
		}
		return nil, nil, &TenantHostError{TenantID: tenantID, Op: "resolve", Err: err}
	}
	for {
		e.mu.Lock()
		if e.closed {
			e.mu.Unlock()
			return nil, nil, service.ErrNodeClosed
		}
		if honourHolds && e.moveHold != nil && e.moveHold.HoldsTenant(tenantID) {
			e.mu.Unlock()
			return nil, nil, &TenantHostError{TenantID: tenantID, Op: "resolve", Err: ErrTenantMoveInProgress}
		}
		if fb, fenced := e.fenced[tenantID]; fenced {
			switch {
			case fb != tb:
				// Re-registered since the fence: not the fenced tenant.
				delete(e.fenced, tenantID)
			case honourHolds:
				e.mu.Unlock()
				return nil, nil, &TenantHostError{TenantID: tenantID, Op: "resolve", Err: ErrTenantFenced}
			default:
				delete(e.fenced, tenantID)
			}
		}
		if h, ok := e.homes[tenantID]; ok {
			if h.barrier != tb {
				// The tenant was re-registered under a new barrier: the open
				// home is the old tenant's. Close it and open afresh.
				delete(e.homes, tenantID)
				e.mu.Unlock()
				if cerr := e.closeHome(tenantID, h); cerr != nil {
					e.log.Warn("tenant home close on re-register", "tenant_id", tenantID, "error", cerr)
				}
				continue
			}
			h.pins++
			e.mu.Unlock()
			select {
			case <-h.ready:
			case <-ctx.Done():
				e.release(h)
				return nil, nil, ctx.Err()
			}
			if h.err != nil {
				e.release(h)
				return nil, nil, h.err
			}
			return h.services, func() { e.release(h) }, nil
		}
		var victimID string
		var victim *localHome
		if len(e.homes) >= e.cfg.MaxOpen {
			victimID, victim = e.lruIdleLocked()
			if victim == nil {
				e.mu.Unlock()
				return nil, nil, &localengine.HomeEnginesExhaustedError{MaxOpen: e.cfg.MaxOpen}
			}
			delete(e.homes, victimID)
		}
		h := &localHome{ready: make(chan struct{}), barrier: tb, pins: 1, lastUsed: time.Now()}
		e.homes[tenantID] = h
		e.mu.Unlock()

		if victim != nil {
			// The evicted home is already out of the registry: a failed
			// close is the idle sweep's failure, not this tenant's open.
			if cerr := e.closeHome(victimID, victim); cerr != nil {
				e.log.Warn("tenant home evict close", "tenant_id", victimID, "error", cerr)
			}
		}
		h.err = e.openHome(ctx, tenantID, h)
		if h.err != nil {
			e.mu.Lock()
			if e.homes[tenantID] == h {
				delete(e.homes, tenantID)
			}
			e.mu.Unlock()
			close(h.ready)
			return nil, nil, h.err
		}
		close(h.ready)
		return h.services, func() { e.release(h) }, nil
	}
}

func (e *LocalHomeEngines) release(h *localHome) {
	e.mu.Lock()
	h.pins--
	h.lastUsed = time.Now()
	e.mu.Unlock()
}

// busyLocked reports whether h may not be closed by the idle sweep or the
// cap: a call holds it, or it has an open watch, a live lease or a vector
// call in flight. An opening home is busy.
func (e *LocalHomeEngines) busyLocked(tenantID string, h *localHome) bool {
	if h.pins > 0 {
		return true
	}
	select {
	case <-h.ready:
	default:
		return true
	}
	if h.err != nil {
		return false
	}
	if h.hub.WatchCount() > 0 || h.lessor.Count() > 0 {
		return true
	}
	return e.cfg.Vectors != nil && e.cfg.Vectors.Busy(tenantID)
}

// lruIdleLocked returns the least recently used home that is not busy, or
// nil. A memory home is never chosen.
func (e *LocalHomeEngines) lruIdleLocked() (string, *localHome) {
	if e.memory() {
		return "", nil
	}
	var (
		id   string
		best *localHome
	)
	for tid, h := range e.homes {
		if e.busyLocked(tid, h) {
			continue
		}
		if best == nil || h.lastUsed.Before(best.lastUsed) {
			id, best = tid, h
		}
	}
	return id, best
}

// openHome builds tenantID's home into h: storage, hub, lessor, engine,
// backend, services and the lease-expiry sweeper.
func (e *LocalHomeEngines) openHome(ctx context.Context, tenantID string, h *localHome) error {
	homeDir := ""
	if !e.memory() {
		root, err := resolveTenantDataRoot(ctx, e.cfg.DataRoot, tenantID)
		if err != nil {
			return err
		}
		homeDir = filepath.Join(root, "databases")
	}
	stg, err := homestore.Open(e.backendType, homeDir, atrest.New(h.barrier.Barrier()), e.cfg.Cache)
	if err != nil {
		return &TenantHostError{TenantID: tenantID, Op: "open", Err: err}
	}
	hub := watch.NewHub(e.cfg.WatchHubOptions...)
	lessor := lease.NewLessor()
	eng, err := localengine.NewEngine(e.backendType, stg, hub, lessor, TimeSeriesOption)
	if err != nil {
		hub.Close()
		lessor.Close()
		_ = stg.Close()
		return &TenantHostError{TenantID: tenantID, Op: "open", Err: err}
	}
	local := backend.NewLocalBackend(eng)
	svcs := buildDataPlaneServices(local, tenantHostShardID, hub, e.cfg.ImportSession, e.cfg.Index, e.cfg.TimeSeries)
	if e.cfg.Vectors != nil {
		svcs.Vector = e.cfg.Vectors.Service(tenantID)
	}
	h.stg, h.hub, h.lessor, h.local, h.services = stg, hub, lessor, local, svcs
	// The sweeper outlives this request: it runs until the home closes.
	h.stopExpiry = localengine.StartLeaseExpiry(context.WithoutCancel(ctx), lessor, svcs.Lease, e.log)
	e.log.Debug("tenant home opened", "tenant_id", tenantID)
	return nil
}

// closeHome closes one home: the lease sweeper, the tenant's vector store,
// the engine, then the storage beneath it.
func (e *LocalHomeEngines) closeHome(tenantID string, h *localHome) error {
	<-h.ready
	if h.err != nil {
		return nil
	}
	var errs []error
	h.stopExpiry()
	if e.cfg.Vectors != nil {
		errs = append(errs, e.cfg.Vectors.Close(tenantID))
	}
	h.hub.Close()
	h.lessor.Close()
	errs = append(errs, h.local.Close())
	errs = append(errs, h.stg.Close())
	if err := errors.Join(errs...); err != nil {
		return &TenantHostError{TenantID: tenantID, Op: "close", Err: err}
	}
	e.log.Debug("tenant home closed", "tenant_id", tenantID)
	return nil
}

// Close closes tenantID's home if it is open, whatever is in flight: tenant
// seal and delete call it. The next request reopens it if the barrier allows.
func (e *LocalHomeEngines) Close(tenantID string) error {
	e.mu.Lock()
	h, ok := e.homes[tenantID]
	if ok {
		delete(e.homes, tenantID)
	}
	e.mu.Unlock()
	if !ok {
		if e.cfg.Vectors != nil {
			return e.cfg.Vectors.Close(tenantID)
		}
		return nil
	}
	return e.closeHome(tenantID, h)
}

// CloseFenced closes tenantID's home and, while its barrier stays unsealed,
// fences it: Services refuses with ErrTenantFenced until Attach lifts the
// fence or the tenant is re-registered. A sealed or unregistered barrier is
// not fenced; it refuses the reopen itself.
func (e *LocalHomeEngines) CloseFenced(tenantID string) error {
	if tb, err := tenantHomeBarrier(e.cfg.Barriers, tenantID); err == nil {
		e.mu.Lock()
		if e.fenced == nil {
			e.fenced = make(map[string]*seal.TenantBarrier)
		}
		e.fenced[tenantID] = tb
		e.mu.Unlock()
	}
	err := e.Close(tenantID)
	// The vector store sits beside the home and shares its barrier: a
	// store-level operation owns both, so both stay closed.
	if e.cfg.Vectors != nil {
		if verr := e.cfg.Vectors.CloseFenced(tenantID); err == nil {
			err = verr
		}
	}
	return err
}

// Unfence lifts a CloseFenced fence without opening the home.
func (e *LocalHomeEngines) Unfence(tenantID string) {
	e.mu.Lock()
	delete(e.fenced, tenantID)
	e.mu.Unlock()
	if e.cfg.Vectors != nil {
		e.cfg.Vectors.Unfence(tenantID)
	}
}

// CloseIdle closes every home that is not busy and had no request since
// now - IdleClose, and returns how many it closed. Memory homes are kept.
func (e *LocalHomeEngines) CloseIdle(now time.Time) int {
	if e.memory() || e.cfg.IdleClose <= 0 {
		return 0
	}
	cutoff := now.Add(-e.cfg.IdleClose)
	e.mu.Lock()
	idle := make(map[string]*localHome)
	for id, h := range e.homes {
		if !e.busyLocked(id, h) && h.lastUsed.Before(cutoff) {
			delete(e.homes, id)
			idle[id] = h
		}
	}
	e.mu.Unlock()
	for id, h := range idle {
		if err := e.closeHome(id, h); err != nil {
			e.log.Warn("tenant home idle close", "tenant_id", id, "error", err)
		}
	}
	return len(idle)
}

// CloseAll stops the idle sweep and closes every home; later requests fail
// with service.ErrNodeClosed. It is called at shutdown and on node seal.
func (e *LocalHomeEngines) CloseAll() error {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil
	}
	e.closed = true
	all := e.homes
	e.homes = make(map[string]*localHome)
	e.mu.Unlock()
	if e.stopSweep != nil {
		close(e.stopSweep)
		<-e.sweepDone
	}
	var errs []error
	for id, h := range all {
		errs = append(errs, e.closeHome(id, h))
	}
	return errors.Join(errs...)
}

// CloseOpen closes every open home and keeps the registry serving: the node
// seal calls it, and a request after the unseal reopens its home.
func (e *LocalHomeEngines) CloseOpen() error {
	e.mu.Lock()
	all := e.homes
	e.homes = make(map[string]*localHome)
	e.mu.Unlock()
	var errs []error
	for id, h := range all {
		errs = append(errs, e.closeHome(id, h))
	}
	if e.cfg.Vectors != nil {
		errs = append(errs, e.cfg.Vectors.CloseOpen())
	}
	return errors.Join(errs...)
}
