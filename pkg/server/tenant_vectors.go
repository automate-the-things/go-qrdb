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
	"io"
	"log/slog"
	"path/filepath"
	"sync"
	"time"

	"github.com/cockroachdb/pebble/v2"

	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	"github.com/jeremyhahn/go-qrdb/pkg/localengine"
	"github.com/jeremyhahn/go-qrdb/pkg/logger"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	vectorstorage "github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
)

// TenantDataRootFunc resolves a tenant's data root on this node: the
// directory its barrier store, home engine and vector store live under.
type TenantDataRootFunc func(ctx context.Context, tenantID string) (string, error)

// TenantVectorsConfig configures a TenantVectors registry.
type TenantVectorsConfig struct {
	// Barriers resolves each tenant's barrier; every store is written under
	// atrest.New(tb.Barrier()). Required.
	Barriers *seal.BarrierRegistry
	// DataRoot resolves a tenant's data root; the store is at
	// <data root>/vector. Required unless Memory is set.
	DataRoot TenantDataRootFunc
	// Memory keeps every tenant's vectors in memory (a memory node). A memory
	// store is never idle-closed or evicted: closing it drops its data.
	Memory bool
	// Cache is the node-wide block cache every store reads through. Nil gives
	// each store its own.
	Cache *pebble.Cache
	// MaxOpen caps the stores open at once (storage.tenant_homes.max_open).
	// Zero means config.DefaultTenantHomesMaxOpen.
	MaxOpen int
	// IdleClose closes a store with no call for this long. Zero disables the
	// idle sweep (CloseIdle still closes on demand).
	IdleClose time.Duration
	// ServiceOptions are applied to every tenant's VectorService (feature
	// gates, the cluster isolation-policy reader).
	ServiceOptions []service.VectorServiceOption
	// Logger receives the registry's open and close records. Nil uses
	// slog.Default().
	Logger *slog.Logger
}

// TenantVectors opens one vector store per tenant, at <data root>/vector
// under the tenant's barrier, and one service.VectorService over it. A store
// opens on the tenant's first vector call, closes after IdleClose without a
// call, and at the MaxOpen cap the least recently used store with no call in
// flight closes to admit another; when every open store has a call in flight
// the call fails with the retryable *localengine.HomeEnginesExhaustedError. Seal, tenant
// delete and shutdown close stores through Close and CloseAll.
type TenantVectors struct {
	cfg TenantVectorsConfig
	log *slog.Logger

	mu     sync.Mutex
	stores map[string]*tenantVectorStore
	closed bool
	// fenced holds tenants whose store was closed for a store-level
	// operation (encryption migration, pool move) against the barrier
	// they were fenced under: an open under that barrier is refused until
	// Unfence, and a different barrier instance (the migrated one) drops
	// the fence.
	fenced map[string]*seal.TenantBarrier
	// moveHold names the tenants a volume-pool move holds; nil when the
	// node runs no moves.
	moveHold MoveHold

	stopSweep chan struct{}
	sweepDone chan struct{}
}

// tenantVectorStore is one tenant's open (or opening) vector store.
type tenantVectorStore struct {
	ready    chan struct{} // closed once the open finished; err set on failure
	err      error
	storage  vectorstorage.Storage
	svc      service.VectorService
	pins     int
	lastUsed time.Time
}

// NewTenantVectors builds the registry and, with IdleClose set, starts its
// idle sweep. CloseAll stops the sweep and closes every store.
func NewTenantVectors(cfg TenantVectorsConfig) *TenantVectors {
	if cfg.MaxOpen <= 0 {
		cfg.MaxOpen = defaultTenantHomesMaxOpen
	}
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	v := &TenantVectors{
		cfg:    cfg,
		log:    log.With("component", "tenant_vectors"),
		stores: make(map[string]*tenantVectorStore),
		fenced: make(map[string]*seal.TenantBarrier),
	}
	if cfg.IdleClose > 0 && !cfg.Memory {
		v.stopSweep = make(chan struct{})
		v.sweepDone = make(chan struct{})
		go runIdleSweep(cfg.IdleClose, v.stopSweep, v.sweepDone, func(now time.Time) { v.CloseIdle(now) })
	}
	return v
}

// Service returns tenantID's vector service. The store behind it opens on
// the first call through the service, so asking for it opens nothing; each
// call holds the store open while it runs.
func (v *TenantVectors) Service(tenantID string) service.VectorService {
	return &tenantVectorService{v: v, tenantID: tenantID}
}

// Open reports whether tenantID's store is open on this node, without
// opening it.
func (v *TenantVectors) Open(tenantID string) bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	_, ok := v.stores[tenantID]
	return ok
}

// OpenCount reports how many stores are open or opening.
func (v *TenantVectors) OpenCount() int {
	v.mu.Lock()
	defer v.mu.Unlock()
	return len(v.stores)
}

// Busy reports whether tenantID's store has a vector call in flight.
func (v *TenantVectors) Busy(tenantID string) bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	s, ok := v.stores[tenantID]
	return ok && s.pins > 0
}

// acquire returns tenantID's open service, opening the store if needed, and
// a release the caller runs when its call returns. While held the store is
// neither idle-closed nor evicted.
func (v *TenantVectors) acquire(ctx context.Context, tenantID string) (service.VectorService, func(), error) {
	if v.heldByMove(tenantID) {
		// A move releases the tenant's barrier while it holds the tenant:
		// the request is refused as retryable before the barrier lookup
		// would report the tenant absent.
		return nil, nil, &TenantHostError{TenantID: tenantID, Op: "resolve", Err: ErrTenantMoveInProgress}
	}
	tb, err := v.barrier(tenantID)
	if err != nil {
		return nil, nil, err
	}
	v.mu.Lock()
	if v.closed {
		v.mu.Unlock()
		return nil, nil, service.ErrNodeClosed
	}
	if fb, ok := v.fenced[tenantID]; ok {
		if fb == tb {
			v.mu.Unlock()
			return nil, nil, &TenantHostError{TenantID: tenantID, Op: "resolve", Err: ErrTenantFenced}
		}
		// The barrier was replaced (a committed migration): the fence
		// was against the old instance's store.
		delete(v.fenced, tenantID)
	}
	if s, ok := v.stores[tenantID]; ok {
		s.pins++
		v.mu.Unlock()
		select {
		case <-s.ready:
		case <-ctx.Done():
			v.release(tenantID, s)
			return nil, nil, ctx.Err()
		}
		if s.err != nil {
			v.release(tenantID, s)
			// The opener removed the failed entry; a later call retries.
			return nil, nil, s.err
		}
		return s.svc, func() { v.release(tenantID, s) }, nil
	}
	var victimID string
	var victim *tenantVectorStore
	if len(v.stores) >= v.cfg.MaxOpen {
		victimID, victim = v.lruIdleLocked()
		if victim == nil {
			v.mu.Unlock()
			return nil, nil, &localengine.HomeEnginesExhaustedError{MaxOpen: v.cfg.MaxOpen}
		}
		delete(v.stores, victimID)
	}
	s := &tenantVectorStore{ready: make(chan struct{}), pins: 1, lastUsed: time.Now()}
	v.stores[tenantID] = s
	v.mu.Unlock()

	if victim != nil {
		// The evicted store is already out of the registry: a failed close
		// is the idle sweep's failure, not this tenant's open.
		if cerr := v.closeStore(victim); cerr != nil {
			v.log.Warn("tenant vector store evict close", "tenant_id", victimID, "error", cerr)
		}
	}
	s.storage, s.svc, s.err = v.openStore(ctx, tenantID, tb)
	if s.err != nil {
		v.mu.Lock()
		if v.stores[tenantID] == s {
			delete(v.stores, tenantID)
		}
		v.mu.Unlock()
		close(s.ready)
		return nil, nil, s.err
	}
	close(s.ready)
	return s.svc, func() { v.release(tenantID, s) }, nil
}

// SetMoveHold has the stores refuse a tenant while h holds it: a volume-pool
// move closes the tenant's vector store and copies its files, and a request
// meanwhile must not reopen it on the source root. nil clears the hold.
func (v *TenantVectors) SetMoveHold(h MoveHold) {
	v.mu.Lock()
	v.moveHold = h
	v.mu.Unlock()
}

// heldByMove reports whether a move holds tenantID.
func (v *TenantVectors) heldByMove(tenantID string) bool {
	v.mu.Lock()
	h := v.moveHold
	v.mu.Unlock()
	return h != nil && h.HoldsTenant(tenantID)
}

func (v *TenantVectors) release(_ string, s *tenantVectorStore) {
	v.mu.Lock()
	s.pins--
	s.lastUsed = time.Now()
	v.mu.Unlock()
}

// lruIdleLocked returns the least recently used open store with no call in
// flight, or nil. A memory store is never chosen.
func (v *TenantVectors) lruIdleLocked() (string, *tenantVectorStore) {
	if v.cfg.Memory {
		return "", nil
	}
	var (
		id   string
		best *tenantVectorStore
	)
	for tid, s := range v.stores {
		if s.pins > 0 {
			continue
		}
		if best == nil || s.lastUsed.Before(best.lastUsed) {
			id, best = tid, s
		}
	}
	return id, best
}

// barrier returns tenantID's unsealed barrier: a sealed one refuses with
// seal.ErrSealed, an unknown tenant with *HomeTenantNotFoundError.
func (v *TenantVectors) barrier(tenantID string) (*seal.TenantBarrier, error) {
	return tenantHomeBarrier(v.cfg.Barriers, tenantID)
}

// openStore opens tenantID's store and its service.
func (v *TenantVectors) openStore(ctx context.Context, tenantID string, tb *seal.TenantBarrier) (vectorstorage.Storage, service.VectorService, error) {
	var stg vectorstorage.Storage
	if v.cfg.Memory {
		stg = vectorstorage.NewMemoryVectorStorage()
	} else {
		root, err := resolveTenantDataRoot(ctx, v.cfg.DataRoot, tenantID)
		if err != nil {
			return nil, nil, err
		}
		pvs, err := vectorstorage.NewPebbleVectorStorage(TenantVectorConfig(root, v.cfg.Cache), vectorLogger(v.log),
			vectorstorage.WithEncryptor(atrest.New(tb.Barrier())))
		if err != nil {
			return nil, nil, &VectorStoreOpenError{TenantID: tenantID, Err: err}
		}
		stg = pvs
	}
	svc, err := service.NewVectorService(stg, vectorLogger(v.log), v.cfg.ServiceOptions...)
	if err != nil {
		_ = stg.Close()
		return nil, nil, &VectorStoreOpenError{TenantID: tenantID, Err: err}
	}
	v.log.Debug("tenant vector store opened", "tenant_id", tenantID)
	return stg, svc, nil
}

// TenantVectorConfig is the vector store configuration of a tenant whose
// data root is root: the store at <root>/vector with a 4 MiB memtable and
// localengine.HomeVectorMaxOpenFiles table files, reading through cache.
func TenantVectorConfig(root string, cache *pebble.Cache) *vectorstorage.Config {
	cfg := vectorstorage.DefaultConfig(filepath.Join(root, "vector"))
	cfg.MemTableSize = localengine.HomeMemTableSize
	cfg.MaxOpenFiles = localengine.HomeVectorMaxOpenFiles
	cfg.Cache = cache
	return cfg
}

// closeStore closes one store: the service first (it cancels and waits for
// its compactions and index rebuilds), then the storage beneath it.
func (v *TenantVectors) closeStore(s *tenantVectorStore) error {
	<-s.ready
	if s.err != nil {
		return nil
	}
	var errs []error
	if c, ok := s.svc.(io.Closer); ok {
		errs = append(errs, c.Close())
	}
	errs = append(errs, s.storage.Close())
	return errors.Join(errs...)
}

// Close closes tenantID's store if it is open, whatever is in flight: seal
// and tenant delete call it. The next call reopens it if the barrier allows.
func (v *TenantVectors) Close(tenantID string) error {
	v.mu.Lock()
	s, ok := v.stores[tenantID]
	if ok {
		delete(v.stores, tenantID)
	}
	v.mu.Unlock()
	if !ok {
		return nil
	}
	return v.closeStore(s)
}

// CloseFenced closes tenantID's vector store and refuses to reopen it under
// the tenant's current barrier until Unfence: a store-level operation
// (encryption migration, pool move) owns the store's files meanwhile. A
// tenant whose barrier does not resolve has no store to fence.
func (v *TenantVectors) CloseFenced(tenantID string) error {
	if tb, err := v.barrier(tenantID); err == nil {
		v.mu.Lock()
		v.fenced[tenantID] = tb
		v.mu.Unlock()
	}
	return v.Close(tenantID)
}

// Unfence lifts a CloseFenced fence: the next call reopens the store.
func (v *TenantVectors) Unfence(tenantID string) {
	v.mu.Lock()
	delete(v.fenced, tenantID)
	v.mu.Unlock()
}

// CloseIdle closes every store with no call in flight and no call since
// now - IdleClose, and returns how many it closed. A memory store is kept.
func (v *TenantVectors) CloseIdle(now time.Time) int {
	if v.cfg.Memory || v.cfg.IdleClose <= 0 {
		return 0
	}
	cutoff := now.Add(-v.cfg.IdleClose)
	v.mu.Lock()
	var idle []*tenantVectorStore
	for id, s := range v.stores {
		if s.pins == 0 && s.lastUsed.Before(cutoff) {
			delete(v.stores, id)
			idle = append(idle, s)
		}
	}
	v.mu.Unlock()
	for _, s := range idle {
		if err := v.closeStore(s); err != nil {
			v.log.Warn("tenant vector store idle close", "error", err)
		}
	}
	return len(idle)
}

// CloseAll stops the idle sweep and closes every store; later calls fail
// with service.ErrNodeClosed. It is called at shutdown.
func (v *TenantVectors) CloseAll() error {
	v.mu.Lock()
	if v.closed {
		v.mu.Unlock()
		return nil
	}
	v.closed = true
	all := v.stores
	v.stores = make(map[string]*tenantVectorStore)
	v.mu.Unlock()
	if v.stopSweep != nil {
		close(v.stopSweep)
		<-v.sweepDone
	}
	var errs []error
	for _, s := range all {
		errs = append(errs, v.closeStore(s))
	}
	return errors.Join(errs...)
}

// tenantHomeBarrier returns tenantID's barrier from reg when it is
// registered and unsealed.
func tenantHomeBarrier(reg *seal.BarrierRegistry, tenantID string) (*seal.TenantBarrier, error) {
	if reg == nil {
		return nil, &HomeTenantNotFoundError{TenantID: tenantID}
	}
	tb, err := reg.GetTenant(tenantID)
	if err != nil {
		if errors.Is(err, seal.ErrTenantNotFound) || errors.Is(err, seal.ErrEmptyTenantID) {
			return nil, &HomeTenantNotFoundError{TenantID: tenantID}
		}
		return nil, err
	}
	if tb.IsSealed() {
		return nil, seal.ErrSealed
	}
	return tb, nil
}

// resolveTenantDataRoot resolves tenantID's data root through fn.
func resolveTenantDataRoot(ctx context.Context, fn TenantDataRootFunc, tenantID string) (string, error) {
	if fn == nil {
		return "", &HomeDataRootError{TenantID: tenantID, Err: errNoDataRootResolver}
	}
	root, err := fn(ctx, tenantID)
	if err != nil {
		return "", &HomeDataRootError{TenantID: tenantID, Err: err}
	}
	if root == "" {
		return "", &HomeDataRootError{TenantID: tenantID, Err: errEmptyDataRoot}
	}
	return root, nil
}

var (
	errNoDataRootResolver = errors.New("no data-root resolver is configured")
	errEmptyDataRoot      = errors.New("the resolver returned an empty path")
)

// runIdleSweep calls sweep every quarter of idle (at least once a second)
// until stop closes, then closes done.
func runIdleSweep(idle time.Duration, stop <-chan struct{}, done chan<- struct{}, sweep func(time.Time)) {
	defer close(done)
	every := idle / 4
	if every < time.Second {
		every = time.Second
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case now := <-t.C:
			sweep(now)
		}
	}
}

// vectorLogger adapts log to the vector packages' logger interface.
func vectorLogger(log *slog.Logger) *logger.LoggerAdapter {
	l, err := logger.NewWithHandler(log.Handler(), logger.LogConfig{Level: "warn"})
	if err != nil {
		// LogConfig{Level: "warn"} with a non-nil handler is always valid.
		panic("server: vector logger: " + err.Error())
	}
	return &logger.LoggerAdapter{Logger: l}
}

// CloseOpen closes every open store and keeps the registry serving: the node
// seal calls it, and a call after the unseal reopens its store.
func (v *TenantVectors) CloseOpen() error {
	v.mu.Lock()
	all := v.stores
	v.stores = make(map[string]*tenantVectorStore)
	v.mu.Unlock()
	var errs []error
	for _, s := range all {
		errs = append(errs, v.closeStore(s))
	}
	return errors.Join(errs...)
}
