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

package lifecycle

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/homecoord"
	"github.com/jeremyhahn/go-qrdb/internal/homevector"
	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/logger"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/objstore"
	pebbleStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// localHomesDir is the directory, under the node data directory, that holds
// the home of a tenant whose barrier was not registered through a volume
// pool and so has no data root of its own.
const localHomesDir = "tenant-homes"

// localHomeObjstorePrefix is the bucket prefix, under the node's objstore
// namespace, of each tenant's home on an objstore node.
const localHomeObjstorePrefix = "tenant-homes"

// homeVectorDir is the directory of a home's vector store, beside its engine's
// in the home's directory.
const homeVectorDir = "vector"

// LocalTenantHome is one isolated tenant's standalone home: a store whose
// files are encrypted as a whole under the tenant's barrier, the engine over
// it with indexes, transactions, leases, watch and time series, the services
// over that engine, the lessor and its expiry sweeper, and the watch hub.
// Records, index entries and index catalog all live inside it, so under a
// keyed strategy no key and no value is readable on disk. It is opened over
// one barrier while that barrier is unsealed and closed, once the operations
// running on it end, when the barrier seals.
type LocalTenantHome struct {
	tenantID string
	barrier  *seal.TenantBarrier

	stg     storage.Storage
	host    *backend.LocalBackend
	hub     *watch.Hub
	lessor  *lease.Lessor
	stopExp func()
	// cancelExp stops the lease sweeper's expiry without waiting for it
	// to exit (close's drain deadline); stopExp joins it.
	cancelExp context.CancelFunc
	services  LocalTenantHomeServices
	// bundle is services as pkg/server takes them, built once: the caches
	// built over it are keyed by its address (homeServiceSource).
	bundle *server.DatabaseServices
	store  tenant.HomeKVStore
	// vectors is the home's vector store, opened on its first use.
	vectors *homevector.Store
	// memory is set on a memory home: its records live only in this
	// process, so close returns them encrypted under the tenant's barrier
	// (sealMemory) and LocalTenantHomes restores them at the next open over
	// the same key. No plaintext record outlives the open home.
	memory bool
	// writes is a memory home's store, whose writes close fences before it
	// takes the records (fencedStorage); nil on any other home.
	writes *fencedStorage
	// gen is the generation of this open home (homegen.Opener):
	// nonzero, and different for every home any LocalTenantHomes opens.
	gen uint64
	// released is closed once release has closed the home's engine and
	// store; RetireTenantHome waits for it before it deletes the files.
	released    chan struct{}
	releaseOnce sync.Once
	releaseErr  error

	// gateMu guards inflight, closing and idle: the operations running on
	// the home (OpenHome's leases), which close waits for.
	gateMu   sync.Mutex
	inflight int
	closing  bool
	idle     chan struct{}
	// lastUsed is when the home opened or an operation on it last began or
	// ended (idleSince).
	lastUsed time.Time

	// gone is set when the pool closes the home because it is idle
	// (evictLocked), under LocalTenantHomes.mu, and closed once the home has
	// left the closing set (endClose).
	gone chan struct{}
}

// LocalTenantHomeServices are the services of one tenant's standalone home.
type LocalTenantHomeServices struct {
	KV          service.KVServicer
	MVCC        service.MVCCKVServicer
	Index       service.IndexServicer
	Transaction service.TransactionServicer
	Lease       service.LeaseServicer
	Watch       service.WatchServicer
}

// Store returns the home store: the guarded KV adapter over the home's
// services, as a raft home group's.
func (h *LocalTenantHome) Store() tenant.HomeKVStore { return h.store }

// Services returns the services of the home.
func (h *LocalTenantHome) Services() LocalTenantHomeServices { return h.services }

// lease counts one operation running on the home until the returned release
// runs; close waits for it. It fails with ErrLocalHomeClosing once close has
// begun. The caller holds LocalTenantHomes.mu, so a home it finds in the
// open set is not closing.
func (h *LocalTenantHome) lease() (func(), error) { return h.enter(true) }

// enter is lease. With used false the operation is the node's own periodic
// visit, which leaves lastUsed as it was: it would otherwise keep an idle
// home open for good.
func (h *LocalTenantHome) enter(used bool) (func(), error) {
	h.gateMu.Lock()
	defer h.gateMu.Unlock()
	if h.closing {
		return nil, &LocalTenantHomeError{TenantID: h.tenantID, Err: ErrLocalHomeClosing}
	}
	h.inflight++
	if used {
		h.lastUsed = time.Now()
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			h.gateMu.Lock()
			defer h.gateMu.Unlock()
			h.inflight--
			if used {
				h.lastUsed = time.Now()
			}
			if h.inflight == 0 && h.idle != nil {
				close(h.idle)
				h.idle = nil
			}
		})
	}, nil
}

// close fences new operations on the home (lease refuses once it runs),
// waits until those running end or deadline fires (nil waits for them),
// then closes the home (release). A memory home's records are returned
// encrypted under the barrier, which is still unsealed when close runs from
// the barrier's sealing hook: they are taken once the lease sweeper has
// stopped and the home's writes are fenced (seal), so they are one
// consistent copy and no write the copy misses reports success. On the
// deadline, close does the same at once and returns with
// ErrLocalHomeDrainTimeout; a write of an operation still running then
// fails with ErrLocalHomeClosing, and the home is released when its
// operations end.
func (h *LocalTenantHome) close(deadline <-chan time.Time) ([]byte, error) {
	h.gateMu.Lock()
	h.closing = true
	var idle chan struct{}
	if h.inflight > 0 {
		if h.idle == nil {
			h.idle = make(chan struct{})
		}
		idle = h.idle
	}
	h.gateMu.Unlock()
	if idle != nil {
		select {
		case <-idle:
		case <-deadline:
			return h.abandon(idle)
		}
	}
	// The sweeper, and the vector compactions and index rebuilds running in
	// the background, are stopped within the same deadline: a revoke or a
	// rebuild may wait on the store even when no caller holds a lease, and
	// the seal must not wait on it past the drain timeout. release reports
	// what stopping the vectors returned.
	stopped := make(chan struct{})
	go func() {
		_ = h.vectors.Stop()
		h.stopExp()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-deadline:
		return h.abandon(stopped)
	}
	if h.writes != nil {
		h.writes.fence()
	}
	sealed, serr := h.sealMemory()
	return sealed, errors.Join(serr, h.release())
}

// abandon ends a close whose drain deadline passed before wait closed (the
// operations ended, or the sweeper stopped): expiry is cancelled without
// waiting for the sweeper (a revoke it queued may wait behind a stuck
// write, and release joins it), a memory home's writes are fenced and its
// records taken now, under the still-live key, and the engine and store
// are closed once wait closes. The caller (a seal) goes on, within its
// deadline.
func (h *LocalTenantHome) abandon(wait <-chan struct{}) ([]byte, error) {
	if h.cancelExp != nil {
		h.cancelExp()
	}
	var sealed []byte
	var serr error
	if h.writes != nil {
		h.writes.fence()
		sealed, serr = h.sealMemory()
	}
	go func() {
		_ = h.vectors.Stop()
		<-wait
		_ = h.release()
	}()
	return sealed, errors.Join(&LocalTenantHomeError{TenantID: h.tenantID, Err: ErrLocalHomeDrainTimeout}, serr)
}

// release stops the lease sweeper and closes the vectors, the watch hub, the
// engine and the store, once; later calls return the first's error. No operation is
// leased on the home when it runs. It closes released when it ends.
func (h *LocalTenantHome) release() error {
	h.releaseOnce.Do(func() {
		h.stopExp()
		if h.hub != nil {
			h.hub.Close()
		}
		errs := []error{h.vectors.Close()}
		if h.host != nil {
			errs = append(errs, h.host.Close())
		}
		if h.stg != nil {
			errs = append(errs, h.stg.Close())
		}
		h.releaseErr = errors.Join(errs...)
		if h.released != nil {
			close(h.released)
		}
	})
	return h.releaseErr
}

// sealMemory returns a memory home's records encrypted under the tenant's
// barrier, for the next open to restore (LocalTenantHomes.memStore); nil
// for a home that is not a memory home, or when the records cannot be
// read or encrypted, which the error reports.
func (h *LocalTenantHome) sealMemory() ([]byte, error) {
	if !h.memory {
		return nil, nil
	}
	plain, err := encodeMemHome(h.stg)
	if err == nil {
		var sealed []byte
		sealed, err = h.barrier.Barrier().Encrypt(plain)
		clear(plain)
		if err == nil {
			return sealed, nil
		}
	}
	return nil, &LocalTenantHomeError{TenantID: h.tenantID, Err: err}
}

// LocalTenantHomes opens and closes the standalone homes of a node's
// isolated tenants (tenant.HomeOpener). A home follows the node's storage
// backend: a pebble or file node gets a Pebble home (the file backend shows
// key names in its directory, so it is not offered), an objstore node gets
// the same engine over the node's bucket under a prefix of the tenant's, and
// a memory node a memory home. A home is opened on first use once its
// barrier is unsealed, and again whenever the barrier unseals. When the
// barrier seals, opens are fenced until it unseals again and the home is
// quiesced (every operation leased through OpenHome ends, bounded by the
// barrier's seal drain timeout) and closed. A memory home's records are kept
// across that close encrypted under the barrier, so a seal and unseal, or a
// pool move that reattaches the tenant over the same key, does not erase
// them.
type LocalTenantHomes struct {
	backend    database.BackendType
	dataDir    string
	storage    qrdbconfig.StorageConfig
	maxIndexes int
	registry   *seal.BarrierRegistry
	logger     *slog.Logger
	// vectorOpts are the options of each home's vector service; set before
	// the first home opens.
	vectorOpts []service.VectorServiceOption

	mu    sync.Mutex
	homes map[string]*LocalTenantHome
	held  map[string]int
	// hooked is the barrier of each tenant whose sealing hook is set: one
	// entry per tenant, replaced when the tenant's barrier is.
	hooked map[string]*seal.StorageBarrier
	// sealing is the barrier of each tenant whose seal has begun: opens over
	// it are refused from its sealing hook until the tenant unseals
	// (openOnUnseal).
	sealing map[string]*seal.StorageBarrier
	// closing is the home of each tenant whose close runs outside mu (a
	// seal's, a replacement's, a hold's, a retire's or Close's: none waits for
	// a home's operations under mu, since an operation may need mu to end): no
	// home of the tenant is opened until that home is released.
	closing map[string]*LocalTenantHome
	// mem holds each tenant's memory home records across a close (memory
	// backend only), encrypted under the tenant's barrier.
	mem map[string][]byte
	// memVectors holds the files of each tenant's memory home vector store
	// across a close, encrypted under the tenant's barrier as mem's are.
	memVectors map[string]*homevector.Memory
	// retired is the barrier of each tenant whose home RetireTenantHome
	// reclaimed: no home is opened over it again. An open queued before the
	// retire (openInBackground, from the tenant's last unseal) that runs
	// after it would otherwise recreate the home the retire removes, racing
	// its removal, and leave an engine writing under the barrier the
	// tenant's teardown destroys next, which ends the process. A new
	// incarnation of the tenant registers a new barrier, which opens.
	retired map[string]*seal.StorageBarrier
	// reopen names each tenant an open was refused for while its home was
	// closing: once that close ends (endClose), the home is opened again if
	// the tenant's registered barrier is unsealed, so an unseal that ran
	// during a timed-out close does not leave the tenant without a lease
	// sweeper until its next request.
	reopen map[string]struct{}
	closed bool
	opens  sync.WaitGroup
	// closes counts the homes detached and not yet released (detachLocked
	// to endClose): Close waits for every one, including those a seal, a
	// hold or a retire detached before it, before it returns.
	closes sync.WaitGroup
	// pool bounds the open homes, their memory and their open files.
	pool homePool
}

// Compile-time interface check.
var _ tenant.HomeOpener = (*LocalTenantHomes)(nil)

// LocalTenantHomesConfig configures LocalTenantHomes.
type LocalTenantHomesConfig struct {
	// Backend is the node's storage backend.
	Backend database.BackendType
	// DataDir is the node data directory: a tenant without a data root of
	// its own has its home under DataDir/tenant-homes/<tenant>.
	DataDir string
	// Storage is the node's storage section: cache size, open files and the
	// objstore provider. Its WAL directory is not used, a home keeps its log
	// beside its data.
	Storage qrdbconfig.StorageConfig
	// MaxIndexes is the node's secondary-index cap (index.max_indexes),
	// enforced by each home's index service; zero or less is unlimited.
	MaxIndexes int
	// Registry holds the tenants' barriers.
	Registry *seal.BarrierRegistry
	// Logger logs the lease sweeper; nil discards.
	Logger *slog.Logger
}

// ErrLocalHomesClosed is returned by OpenHome once LocalTenantHomes is
// closed.
var ErrLocalHomesClosed = errors.New("lifecycle: local tenant homes are closed")

// LocalHomeBackendError is returned when a tenant home cannot be placed on
// the node's storage backend.
type LocalHomeBackendError struct {
	Backend database.BackendType
}

// Error implements error.
func (e *LocalHomeBackendError) Error() string {
	return "lifecycle: no tenant home on storage backend " + string(e.Backend)
}

// NewLocalTenantHomes returns the home opener of a standalone node. It
// returns ErrNilRegistry-like tenant.ErrNilRegistry when cfg has no registry.
func NewLocalTenantHomes(cfg LocalTenantHomesConfig) (*LocalTenantHomes, error) {
	if cfg.Registry == nil {
		return nil, tenant.ErrNilRegistry
	}
	switch cfg.Backend {
	case database.BackendMemory, database.BackendPebble, database.BackendFile, database.BackendObjstore:
	default:
		return nil, &LocalHomeBackendError{Backend: cfg.Backend}
	}
	stg := cfg.Storage
	stg.WALDir = ""
	limit := stg.MaxOpenHomes
	if limit <= 0 {
		limit = defaultMaxOpenHomes
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &LocalTenantHomes{
		backend:    cfg.Backend,
		dataDir:    cfg.DataDir,
		storage:    stg,
		maxIndexes: cfg.MaxIndexes,
		registry:   cfg.Registry,
		logger:     logger,
		homes:      map[string]*LocalTenantHome{},
		held:       map[string]int{},
		hooked:     map[string]*seal.StorageBarrier{},
		sealing:    map[string]*seal.StorageBarrier{},
		closing:    map[string]*LocalTenantHome{},
		mem:        map[string][]byte{},
		memVectors: map[string]*homevector.Memory{},
		retired:    map[string]*seal.StorageBarrier{},
		reopen:     map[string]struct{}{},
		pool:       homePool{limit: limit, idle: defaultHomeIdle, waiting: map[string]struct{}{}},
	}, nil
}

// HomeDir returns the directory of tenantID's home: the tenant's data root
// when its barrier was registered through a volume pool, else a directory of
// its own under the node data directory.
func (l *LocalTenantHomes) HomeDir(tenantID string) string {
	if root, _, ok := l.registry.VolumeTenantDataRoot(tenantID); ok && root != "" {
		return tenant.LocalHomeDir(root)
	}
	return filepath.Join(l.dataDir, localHomesDir, tenantID)
}

// OpenHome implements tenant.HomeOpener: it returns tb's tenant's home
// store, open over tb, and counts the caller's operation on it until the
// returned release runs; the home is not closed while one is counted.
func (l *LocalTenantHomes) OpenHome(ctx context.Context, tb *seal.TenantBarrier) (tenant.HomeKVStore, func(), error) {
	store, _, release, err := l.openHomeGeneration(ctx, tb)
	return store, release, err
}

// generationalHomes is the opener AttachLocalTenantHomes hands the tenant
// package: LocalTenantHomes, reporting each open home's generation through
// the module-internal homegen.Opener, so no exported type carries it.
type generationalHomes struct{ *LocalTenantHomes }

// OpenHomeGeneration implements homegen.Opener.
func (g generationalHomes) OpenHomeGeneration(ctx context.Context, tb *seal.TenantBarrier) (tenant.HomeKVStore, uint64, func(), error) {
	return g.openHomeGeneration(ctx, tb)
}

// openHomeGeneration is OpenHome, with the generation of the open home.
func (l *LocalTenantHomes) openHomeGeneration(ctx context.Context, tb *seal.TenantBarrier) (tenant.HomeKVStore, uint64, func(), error) {
	h, release, err := l.openHome(ctx, tb, true)
	if err != nil {
		return nil, 0, nil, err
	}
	return h.store, h.gen, release, nil
}

// openHome returns the home of tb's tenant open over tb, opening it when it
// is not open, and leases an operation on it when lease is set. A home open
// over another barrier is detached under l.mu and closed outside it
// (closeDetached), and the open tried again; so is an idle home the pool
// closes to make room, and one it is closing already is waited for until ctx
// ends.
func (l *LocalTenantHomes) openHome(ctx context.Context, tb *seal.TenantBarrier, lease bool) (*LocalTenantHome, func(), error) {
	l.mu.Lock()
	for {
		h, old, err := l.openLocked(tb)
		if old != nil {
			evicted := old.gone != nil
			l.mu.Unlock()
			if evicted {
				l.closeEvicted(old)
			} else if err := l.closeDetached(old, nil); err != nil {
				return nil, nil, &LocalTenantHomeError{TenantID: old.tenantID, Err: err}
			}
			l.mu.Lock()
			continue
		}
		if evicting := (*homeEvictingError)(nil); errors.As(err, &evicting) {
			l.mu.Unlock()
			select {
			case <-evicting.gone:
			case <-ctx.Done():
				return nil, nil, &LocalTenantHomeError{TenantID: tb.TenantID(), Err: ctx.Err()}
			}
			l.mu.Lock()
			continue
		}
		var release func()
		if err == nil && lease {
			release, err = h.lease()
		}
		l.mu.Unlock()
		if err != nil {
			return nil, nil, err
		}
		return h, release, nil
	}
}

// checkHomeIndexes is the tenant.HomeIndexCheck of the homes l opens: the
// capability answer of their adapter's RegisterEntityIndexes
// (kvStoreAdapter.checkEntityIndexes), given without opening a home. Every
// home l opens is a guarded adapter over the home engine's index service,
// so only the definitions themselves can be refused.
func (l *LocalTenantHomes) checkHomeIndexes(entityType string, indexes []kvstore.EntityIndex) error {
	return checkEntityIndexDefs(entityType, indexes)
}

// openUnleased returns the home of tb's tenant open over tb, opening it when
// it is not open or is open over another barrier (which it closes first).
// It leases no operation on the home: the home may close at any time after
// it returns. It is the background open of openOnUnseal; callers that use the
// home go through OpenHome.
func (l *LocalTenantHomes) openUnleased(tb *seal.TenantBarrier) (*LocalTenantHome, error) {
	h, _, err := l.openHome(context.Background(), tb, false)
	return h, err
}

// openLocked is one try of openHome, with l.mu held. When tb's tenant's
// home is open over another barrier, or its seal has begun, or the pool needs
// the room of an idle home, it detaches that home and returns it as old, for the caller to close outside l.mu
// before it tries again; it does not wait for the home's operations under
// l.mu, which one of them may need before it ends.
func (l *LocalTenantHomes) openLocked(tb *seal.TenantBarrier) (h, old *LocalTenantHome, err error) {
	if tb == nil || tb.Barrier() == nil {
		return nil, nil, seal.ErrSealed
	}
	if l.closed {
		return nil, nil, ErrLocalHomesClosed
	}
	id := tb.TenantID()
	if err := checkHomeTenantID(id); err != nil {
		return nil, nil, err
	}
	if l.held[id] > 0 {
		return nil, nil, &LocalTenantHomeError{TenantID: id, Err: ErrLocalHomeHeld}
	}
	b := tb.Barrier()
	// Only the tenant's registered barrier changes the homes' state: an
	// open that captured a barrier since replaced (a background open
	// queued before a replacement or a retire) is refused before it can
	// lift the retirement fence of the current incarnation or open over
	// files it no longer owns.
	if cur, gerr := l.registry.GetTenant(id); gerr != nil || cur.Barrier() != b {
		return nil, nil, &LocalTenantHomeError{TenantID: id, Err: seal.ErrSealed}
	}
	if h, ok := l.closing[id]; ok {
		if h.gone != nil {
			return nil, nil, &homeEvictingError{gone: h.gone}
		}
		l.reopen[id] = struct{}{}
		return nil, nil, &LocalTenantHomeError{TenantID: id, Err: ErrLocalHomeClosing}
	}
	if fenced, ok := l.retired[id]; ok {
		if fenced == b {
			return nil, nil, &LocalTenantHomeError{TenantID: id, Err: errLocalHomeRetired}
		}
		delete(l.retired, id)
	}
	if h, ok := l.homes[id]; ok {
		if h.barrier == tb && !l.sealingOver(id, b) {
			return h, nil, nil
		}
		l.detachLocked(h)
		return nil, h, nil
	}
	// The sealing hook is set before the open, so every seal that takes its
	// observers after this point fences the tenant and closes what opens; a
	// seal that took them already refuses the hook (OnSealingUnlessBegun), so
	// nothing opens that it would not close.
	if !l.hook(tb) || l.sealingOver(id, b) {
		return nil, nil, seal.ErrSealed
	}
	if old, err = l.makeRoomLocked(); old != nil {
		return nil, old, nil
	} else if err != nil {
		return nil, nil, &LocalTenantHomeError{TenantID: id, Err: err}
	}
	h, err = l.open(tb)
	if err != nil {
		return nil, nil, err
	}
	// A seal that took its observers before the hook was set does not call
	// it: its quiesce gate, closed once the observers ran, shows it, so the
	// new home is released (unread, so a memory home's kept records stay).
	if l.sealingOver(id, b) {
		h.gateMu.Lock()
		h.closing = true
		h.gateMu.Unlock()
		_ = h.release()
		return nil, nil, seal.ErrSealed
	}
	l.homes[id] = h
	l.armSweepLocked()
	return h, nil, nil
}

// detachLocked takes h out of the open set and marks its close begun: no
// home of its tenant opens until closeDetached has released it. The caller
// holds l.mu and closes h (closeDetached) once it has released l.mu.
func (l *LocalTenantHomes) detachLocked(h *LocalTenantHome) {
	if l.homes[h.tenantID] == h {
		delete(l.homes, h.tenantID)
	}
	l.closing[h.tenantID] = h
	l.closes.Add(1)
}

// closeDetached closes h, which detachLocked took out of the open set,
// without l.mu: it waits for h's operations until deadline (nil waits for
// them), keeps a memory home's records, and lifts h's closing mark once h
// is released, which on the deadline is when its operations end.
func (l *LocalTenantHomes) closeDetached(h *LocalTenantHome, deadline <-chan time.Time) error {
	sealed, err := h.close(deadline)
	l.mu.Lock()
	l.keepMemory(h, sealed)
	l.mu.Unlock()
	select {
	case <-h.released:
		l.endClose(h)
	default:
		go func() {
			<-h.released
			l.endClose(h)
		}()
	}
	return err
}

// endClose lifts the closing mark of h, released. When h's barrier seals,
// no block of h's outlives the close.
func (l *LocalTenantHomes) endClose(h *LocalTenantHome) {
	defer l.closes.Done()
	l.mu.Lock()
	if h.gone != nil {
		defer close(h.gone)
	}
	if l.pool.caches != nil && l.sealingOver(h.tenantID, h.barrier.Barrier()) {
		l.pool.caches.purge()
	}
	if l.closing[h.tenantID] != h {
		l.mu.Unlock()
		return
	}
	delete(l.closing, h.tenantID)
	_, retry := l.reopen[h.tenantID]
	delete(l.reopen, h.tenantID)
	retry = retry && !l.closed
	l.mu.Unlock()
	if !retry {
		return
	}
	if tb, err := l.registry.GetTenant(h.tenantID); err == nil && !tb.IsSealed() {
		l.openInBackground(context.Background(), h.tenantID)
	}
}

// sealingOver reports whether b, tenantID's barrier, is sealed or sealing:
// its seal has begun (the sealing hook fenced the tenant) or its quiesce
// gate is closed. The caller holds l.mu.
func (l *LocalTenantHomes) sealingOver(tenantID string, b *seal.StorageBarrier) bool {
	return l.sealing[tenantID] == b || b.IsSealed() || b.Quiesce().Closed()
}

// keepMemory records the encrypted records a memory home's close returned
// (sealed), for the next open; a memory home whose records could not be
// taken (sealed is nil) keeps none, so no older copy is restored over
// later changes. The caller holds l.mu.
func (l *LocalTenantHomes) keepMemory(h *LocalTenantHome, sealed []byte) {
	if !h.memory {
		return
	}
	// A retired home's records are dropped, not kept for an open that the
	// retire fence refuses.
	if fenced, ok := l.retired[h.tenantID]; sealed == nil || (ok && fenced == h.barrier.Barrier()) {
		delete(l.mem, h.tenantID)
		return
	}
	l.mem[h.tenantID] = sealed
}

// hook closes the home when tb's barrier seals, fencing opens until it
// unseals again (closeOver, liftFence). It runs once per barrier
// of a tenant: hooked keeps the tenant's latest barrier only, so it holds
// one entry per tenant. It reports false, setting nothing, when a seal of
// the barrier has already taken its observers (seal.StorageBarrier.
// OnSealingUnlessBegun): that seal would not close a home opened now. The
// caller holds l.mu.
func (l *LocalTenantHomes) hook(tb *seal.TenantBarrier) bool {
	b := tb.Barrier()
	id := tb.TenantID()
	if l.hooked[id] == b {
		return true
	}
	if !homecoord.OnSealingUnlessBegun(b, func(context.Context) error { return l.closeOver(id, b) }) {
		return false
	}
	l.hooked[id] = b
	b.OnUnsealed(func(context.Context) { l.liftFence(id, b) })
	return true
}

// liftFence lifts the fence closeOver set on tenantID's home over b, once b
// unseals again.
func (l *LocalTenantHomes) liftFence(tenantID string, b *seal.StorageBarrier) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.sealing[tenantID] == b {
		delete(l.sealing, tenantID)
	}
}

// closeOver is the sealing hook of barrier b: it fences opens of
// tenantID's home over b until the tenant unseals, then closes the home when
// it is open over b, waiting for its operations no longer than b's seal
// drain timeout.
func (l *LocalTenantHomes) closeOver(tenantID string, b *seal.StorageBarrier) error {
	l.mu.Lock()
	l.sealing[tenantID] = b
	h, ok := l.homes[tenantID]
	if !ok || h.barrier.Barrier() != b {
		// The pool may be closing the home, or have closed it and left blocks
		// of it in the shared cache: neither outlives the seal.
		prior := l.closing[tenantID]
		evicting := prior != nil && prior.gone != nil && prior.barrier.Barrier() == b
		l.mu.Unlock()
		if evicting {
			return awaitEvicted(prior, b)
		}
		l.purgeBlocks()
		return nil
	}
	l.detachLocked(h)
	l.mu.Unlock()

	// The wait is bounded as Seal's own drain is, and runs without l.mu, so
	// an operation that calls another home does not deadlock and a stuck one
	// holds up no other tenant.
	timer := time.NewTimer(max(sealDrainTimeout(b), 0))
	defer timer.Stop()
	if err := l.closeDetached(h, timer.C); err != nil {
		return &LocalTenantHomeError{TenantID: tenantID, Err: err}
	}
	return nil
}

// HoldHome implements server.LocalHomeHolder: it closes tenantID's home
// when it is open and refuses to open it, with ErrLocalHomeHeld, until the
// returned release runs. It returns the directory of the home's store to
// re-encrypt ("" when the tenant has no home), read under the lock that
// holds it so no open can create it after; a home that cannot be
// re-encrypted fails with ErrLocalHomeNotRecodable before anything is
// closed, and is neither closed nor held. An encryption migration holds
// the home while it re-encrypts the home's files.
func (l *LocalTenantHomes) HoldHome(tenantID string) (string, func(), error) {
	if err := checkHomeTenantID(tenantID); err != nil {
		return "", nil, err
	}
	l.mu.Lock()
	// A home still closing is checked under the same lock: a memory home
	// between its detach and its snapshot is in neither homes nor mem, so
	// it is refused rather than reported absent; a Pebble home's files are
	// returned only once it has released them (below).
	prior := l.closing[tenantID]
	if prior != nil && prior.memory {
		l.mu.Unlock()
		return "", nil, &LocalTenantHomeError{TenantID: tenantID, Err: ErrLocalHomeClosing}
	}
	// Refused before anything is closed: a home the migration cannot
	// re-encrypt stays open, with its lease sweeper.
	dir, err := l.recodableStoreDir(tenantID)
	if err != nil {
		l.mu.Unlock()
		return "", nil, err
	}
	// The hold is taken before the lock is released, so no open runs while
	// the home is closed below, outside the lock (closeDetached).
	h, open := l.homes[tenantID]
	if open {
		l.detachLocked(h)
	}
	l.held[tenantID]++
	var once sync.Once
	unhold := func() {
		once.Do(func() {
			l.mu.Lock()
			l.held[tenantID]--
			free := l.held[tenantID] <= 0
			if free {
				delete(l.held, tenantID)
			}
			l.mu.Unlock()
			// The migration unsealed the tenant's new barrier while the home
			// was held, so no unseal will open it: open it now, so its lease
			// sweeper runs without waiting for a request.
			if tb, gerr := l.registry.GetTenant(tenantID); free && gerr == nil && !tb.IsSealed() {
				l.openInBackground(context.Background(), tenantID)
			}
		})
	}
	l.mu.Unlock()
	unwind := func(err error) (string, func(), error) {
		l.mu.Lock()
		if l.held[tenantID]--; l.held[tenantID] <= 0 {
			delete(l.held, tenantID)
		}
		l.mu.Unlock()
		return "", nil, &LocalTenantHomeError{TenantID: tenantID, Err: err}
	}
	if open {
		if err := l.closeDetached(h, nil); err != nil {
			return unwind(err)
		}
	}
	// A close another caller began is waited for, and its failure refuses
	// the hold as a close this hold began would: the files of a home whose
	// engine or store did not close cleanly are not handed to a migration.
	if prior != nil {
		<-prior.released
		if prior.releaseErr != nil {
			return unwind(prior.releaseErr)
		}
	}
	return dir, unhold, nil
}

// recodableStoreDir returns the directory of tenantID's home store that an
// encryption migration re-encrypts file by file, or "" when the tenant has
// no home on this node. A home the migration cannot re-encrypt -- a memory
// home, whose store lives in this process, or an objstore home, whose
// tables live in the bucket -- fails with ErrLocalHomeNotRecodable, so the
// migration refuses before it swaps the barrier the home is encrypted
// under. The caller holds l.mu.
func (l *LocalTenantHomes) recodableStoreDir(tenantID string) (string, error) {
	switch l.backend {
	case database.BackendMemory:
		_, kept := l.mem[tenantID]
		if _, open := l.homes[tenantID]; kept || open {
			return "", &LocalTenantHomeError{TenantID: tenantID, Err: ErrLocalHomeNotRecodable}
		}
		return "", nil
	case database.BackendObjstore:
		exists, err := dirExists(l.HomeDir(tenantID))
		if err != nil {
			return "", &LocalTenantHomeError{TenantID: tenantID, Err: err}
		}
		if exists {
			return "", &LocalTenantHomeError{TenantID: tenantID, Err: ErrLocalHomeNotRecodable}
		}
		return "", nil
	default:
		dir := filepath.Join(l.HomeDir(tenantID), "pebble")
		exists, err := dirExists(dir)
		if err != nil {
			return "", &LocalTenantHomeError{TenantID: tenantID, Err: err}
		}
		if !exists {
			return "", nil
		}
		return dir, nil
	}
}

// dirExists reports whether dir is a directory. A path that is absent is
// not; one that cannot be read, or is not a directory, is an error, so a
// caller never takes an unreadable home for an absent one.
func dirExists(dir string) (bool, error) {
	fi, err := os.Stat(dir)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !fi.IsDir() {
		return false, &os.PathError{Op: "stat", Path: dir, Err: errors.New("not a directory")}
	}
	return true, nil
}

// checkHomeTenantID refuses a tenant ID that cannot name a directory of its
// own under the node data directory or a bucket prefix of its own: an empty
// ID, ".", "..", or one with a path separator. Tenant IDs are validated when
// a tenant is created; this is the home's own check.
func checkHomeTenantID(id string) error {
	if id == "" || id == "." || !filepath.IsLocal(id) || strings.ContainsAny(id, `/\`) {
		return &LocalTenantHomeError{TenantID: id, Err: ErrInvalidHomeTenantID}
	}
	return nil
}

// ErrLocalHomeHeld is returned by OpenHome while the tenant's home is held
// closed (HoldHome).
var ErrLocalHomeHeld = errors.New("lifecycle: tenant home is held closed")

// errLocalHomeRetired is returned by an open of a tenant's home over the
// barrier its RetireTenantHome fenced: the tenant is being deleted.
var errLocalHomeRetired = errors.New("lifecycle: tenant home is retired")

// ErrLocalHomeClosing is returned when an operation is leased on a home
// whose close has begun.
var ErrLocalHomeClosing = fmt.Errorf("lifecycle: tenant home is closing: %w", homecoord.ErrHomeUnavailable)

// ErrLocalHomeNotRecodable is returned by HoldHome when the tenant has a home
// an encryption migration cannot re-encrypt: a memory home or an objstore
// home.
var ErrLocalHomeNotRecodable = errors.New("lifecycle: tenant home cannot be re-encrypted by an encryption migration")

// ErrLocalHomeDrainTimeout is returned by a seal's close of a tenant home
// whose operations did not end within the barrier's seal drain timeout. The
// seal goes on; the home is closed once they end.
var ErrLocalHomeDrainTimeout = errors.New("lifecycle: tenant home operations did not end before the seal drain timeout")

// sealDrainTimeout is how long b's Seal waits for the work over it to end
// before its key leaves memory: BarrierConfig.SealDrainTimeout, its zero
// value resolved to seal.DefaultSealDrainTimeout; a negative value does not
// wait. A seal's close of a tenant home bounds its own wait by it, so the
// seal stays bounded.
func sealDrainTimeout(b *seal.StorageBarrier) time.Duration {
	if d := b.Config().SealDrainTimeout; d != 0 {
		return d
	}
	return seal.DefaultSealDrainTimeout
}

// ErrInvalidHomeTenantID is returned when a tenant ID cannot name a home
// directory or bucket prefix of its own.
var ErrInvalidHomeTenantID = errors.New("lifecycle: tenant ID cannot name a home")

// ErrLegacyHomeRecords is returned when a tenant's barrier backend still
// holds home records an earlier build wrote under the tenant.HomeName
// keyspace. The home they belonged to is not read by this build: opening a
// new, empty home over them would lose the tenant's users and keyring, so
// the home is refused until the node is wiped.
var ErrLegacyHomeRecords = errors.New("lifecycle: tenant barrier holds home records of an earlier build; the node must be wiped")

// openOnUnseal is the registry's unseal observer: it lifts the fence a seal
// set on tenantID's home (closeOver) and opens the home in the background
// (openInBackground).
func (l *LocalTenantHomes) openOnUnseal(ctx context.Context, tenantID string) {
	l.mu.Lock()
	if fenced, ok := l.sealing[tenantID]; ok {
		tb, err := l.registry.GetTenant(tenantID)
		if !fenced.IsSealed() || err != nil || tb.Barrier() != fenced {
			delete(l.sealing, tenantID)
		}
	}
	l.mu.Unlock()
	l.openInBackground(ctx, tenantID)
}

// openInBackground opens tenantID's home in the background, over its
// registered barrier, so its lease sweeper runs without waiting for a
// request. A failure is left to the next operation, which reports it.
func (l *LocalTenantHomes) openInBackground(ctx context.Context, tenantID string) {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return
	}
	l.opens.Add(1)
	l.mu.Unlock()
	go func() {
		defer l.opens.Done()
		tb, err := l.registry.GetTenant(tenantID)
		if err != nil {
			return
		}
		if _, err := l.openUnleased(tb); errors.As(err, new(*homePoolLimitError)) {
			l.retryOpen(tenantID)
		}
	}()
}

// Close closes every open home and drops every memory home's kept records,
// which live in this process only. Later opens fail with
// ErrLocalHomesClosed.
func (l *LocalTenantHomes) Close() error {
	l.mu.Lock()
	l.closed = true
	l.mu.Unlock()
	l.opens.Wait()
	// The homes are detached under the lock and closed outside it, so an
	// operation that needs the lock before it ends does not hold up Close.
	l.mu.Lock()
	open := make([]*LocalTenantHome, 0, len(l.homes))
	for _, h := range l.homes {
		open = append(open, h)
	}
	for _, h := range open {
		l.detachLocked(h)
	}
	l.mu.Unlock()
	var errs []error
	for _, h := range open {
		errs = append(errs, l.closeDetached(h, nil))
	}
	// Every close already running -- a seal's, a hold's, a retire's or a
	// replacement's -- is joined outside the lock, so no engine outlives
	// Close and no snapshot is published after the retained ones are
	// cleared.
	l.closes.Wait()
	l.mu.Lock()
	clear(l.mem)
	clear(l.memVectors)
	l.mu.Unlock()
	l.releaseCaches()
	return errors.Join(errs...)
}

// open builds the home of tb's tenant. The caller holds l.mu.
func (l *LocalTenantHomes) open(tb *seal.TenantBarrier) (*LocalTenantHome, error) {
	id := tb.TenantID()
	if err := refuseLegacyHomeRecords(tb); err != nil {
		return nil, err
	}
	enc := atrest.New(tb.Barrier())
	var (
		stg    storage.Storage
		err    error
		memory bool
		writes *fencedStorage
	)
	switch l.backend {
	case database.BackendMemory:
		stg, err = l.memStore(id, tb.Barrier(), enc)
		memory = true
		if err == nil {
			writes = &fencedStorage{Storage: stg, tenantID: id}
			stg = writes
		}
	case database.BackendObjstore:
		dir := l.HomeDir(id)
		if err = mkdirAllDurable(dir); err == nil {
			stg, err = openObjstoreLSM(objstoreLSMLayout{
				prefix:      l.objstorePrefix(id),
				localDir:    dir,
				providerDir: l.dataDir,
			}, enc, l.storage, pebbleStorage.WithOpenHook(l.cachesLocked()))
		}
	default:
		stg, err = newLocalStorage(database.BackendPebble, l.HomeDir(id), enc, l.storage, pebbleStorage.WithOpenHook(l.cachesLocked()))
	}
	if err != nil {
		return nil, &LocalTenantHomeError{TenantID: id, Err: err}
	}
	hub := watch.NewHub()
	lr := lease.NewLessor()
	eng, err := NewLocalEngine(l.backend, stg, hub, lr)
	if err != nil {
		hub.Close()
		_ = stg.Close()
		return nil, &LocalTenantHomeError{TenantID: id, Err: err}
	}
	host := backend.NewLocalBackend(eng)
	svcs := LocalTenantHomeServices{
		KV:          service.NewKVService(host, 0),
		MVCC:        service.NewMVCCKVService(host, 0),
		Index:       service.NewIndexService(host, 0, service.WithMaxIndexes(l.maxIndexes)),
		Transaction: service.NewTransactionService(host, 0),
		Lease:       service.NewLeaseService(host, 0),
		Watch:       service.NewWatchService(hub),
	}
	fail := func(cause error) (*LocalTenantHome, error) {
		hub.Close()
		_ = host.Close()
		_ = stg.Close()
		return nil, &LocalTenantHomeError{TenantID: id, Err: cause}
	}
	guarded, err := NewGuardedKVStoreAdapter(svcs.KV, svcs.Index, svcs.Transaction)
	if err != nil {
		return fail(err)
	}
	store, ok := guarded.(tenant.HomeKVStore)
	if !ok {
		return fail(tenant.ErrHomeStoreUnguarded)
	}
	// expCtx is cancelled on a drain deadline (close) without waiting for
	// the sweeper, whose revoke may be queued behind a stuck write; release
	// joins it.
	expCtx, cancelExp := context.WithCancel(context.Background())
	return &LocalTenantHome{
		tenantID:  id,
		barrier:   tb,
		stg:       stg,
		host:      host,
		hub:       hub,
		lessor:    lr,
		stopExp:   StartLocalLeaseExpiry(expCtx, lr, svcs.Lease, l.logger),
		cancelExp: cancelExp,
		services:  svcs,
		bundle: &server.DatabaseServices{
			Name: database.TenantHomeName, KV: svcs.KV, MVCC: svcs.MVCC, Index: svcs.Index,
			Transaction: svcs.Transaction, Lease: svcs.Lease, Watch: svcs.Watch,
		},
		store:    store,
		vectors:  l.homeVectors(id, tb.Barrier()),
		memory:   memory,
		writes:   writes,
		gen:      localHomeGen.Add(1),
		released: make(chan struct{}),
		lastUsed: time.Now(),
	}, nil
}

// homeVectors returns the vector store of tenantID's home, encrypted under
// b, for the home to open on its first use of a vector. On an objstore node
// it is in the home's local directory. The caller holds l.mu.
func (l *LocalTenantHomes) homeVectors(tenantID string, b *seal.StorageBarrier) *homevector.Store {
	cfg := homevector.Config{
		Dir:     filepath.Join(l.HomeDir(tenantID), homeVectorDir),
		Barrier: b,
		Logger:  logger.NewAdapter(newMinimalLogger(l.logger)),
		Options: l.vectorOpts,
	}
	if l.backend == database.BackendMemory {
		if l.memVectors[tenantID] == nil {
			l.memVectors[tenantID] = &homevector.Memory{}
		}
		cfg.Memory = l.memVectors[tenantID]
	} else {
		cfg.Caches = l.cachesLocked().Apply
	}
	return homevector.New(cfg)
}

// localHomeGen numbers the homes every LocalTenantHomes opens
// (LocalTenantHome.gen).
var localHomeGen atomic.Uint64

// objstorePrefix is the bucket prefix of tenantID's home on an objstore
// node: its SSTables live under "<prefix>/", which RetireTenantHome deletes.
func (l *LocalTenantHomes) objstorePrefix(tenantID string) string {
	return localHomeObjstorePrefix + "/" + tenantID
}

// memStore returns a new memory home store for tenantID holding the records
// its last close kept, decrypted under b: a pool move or a seal and unseal
// reattaches the tenant over the same key, so they come back. Records b
// cannot decrypt belong to an earlier incarnation of the tenant and are
// dropped. The caller holds l.mu.
func (l *LocalTenantHomes) memStore(tenantID string, b *seal.StorageBarrier, enc *atrest.Encryptor) (storage.Storage, error) {
	var plain []byte
	if sealed, ok := l.mem[tenantID]; ok {
		var err error
		plain, err = b.Decrypt(sealed)
		switch {
		case err != nil && b.IsSealed():
			return nil, seal.ErrSealed
		case err != nil:
			// Encrypted under a key this barrier does not hold: the records of
			// an earlier incarnation of the tenant, which is gone.
			delete(l.mem, tenantID)
			plain = nil
		}
	}
	defer clear(plain)
	stg, err := NewLocalStorage(database.BackendMemory, "", enc, l.storage)
	if err != nil {
		return nil, err
	}
	if err := restoreMemHome(stg, plain); err != nil {
		return nil, errors.Join(err, stg.Close())
	}
	return stg, nil
}

// memHomeFormat is the first byte of a memory home's encoded records.
const memHomeFormat byte = 1

// errMemHomeCorrupt is returned when a memory home's kept records do not
// decode.
var errMemHomeCorrupt = errors.New("lifecycle: memory home records are corrupt")

// encodeMemHome encodes every record of a memory home's store: the format
// byte, then each key and value, each preceded by its length (uvarint).
func encodeMemHome(stg storage.Storage) ([]byte, error) {
	keys, err := stg.List(nil)
	if err != nil {
		return nil, err
	}
	buf := []byte{memHomeFormat}
	for _, k := range keys {
		v, err := stg.Get(k)
		if err != nil {
			clear(buf)
			return nil, err
		}
		if v == nil {
			continue
		}
		buf = binary.AppendUvarint(buf, uint64(len(k)))
		buf = append(buf, k...)
		buf = binary.AppendUvarint(buf, uint64(len(v)))
		buf = append(buf, v...)
	}
	return buf, nil
}

// restoreMemHome writes the records encodeMemHome encoded (plain) into stg;
// an empty plain writes nothing.
func restoreMemHome(stg storage.Storage, plain []byte) error {
	if len(plain) == 0 {
		return nil
	}
	if plain[0] != memHomeFormat {
		return errMemHomeCorrupt
	}
	rest := plain[1:]
	field := func() ([]byte, bool) {
		n, w := binary.Uvarint(rest)
		if w <= 0 || n > uint64(len(rest)-w) {
			return nil, false
		}
		f := rest[w : w+int(n)]
		rest = rest[w+int(n):]
		return f, true
	}
	for len(rest) > 0 {
		k, ok := field()
		if !ok {
			return errMemHomeCorrupt
		}
		v, ok := field()
		if !ok {
			return errMemHomeCorrupt
		}
		if err := stg.Set(bytes.Clone(k), bytes.Clone(v)); err != nil {
			return err
		}
	}
	return nil
}

// errLegacyFound stops the scan of refuseLegacyHomeRecords at the first
// record.
var errLegacyFound = errors.New("legacy home record found")

// refuseLegacyHomeRecords fails with ErrLegacyHomeRecords when tb's backend
// holds a record under the tenant.HomeName keyspace, where earlier builds
// kept a standalone tenant's IAM records, CA material and DEK keyring. A
// backend that cannot be read fails the open too.
func refuseLegacyHomeRecords(tb *seal.TenantBarrier) error {
	id := tb.TenantID()
	kv, err := seal.NewTenantBarrierKVStore(tb)
	if err != nil {
		return &LocalTenantHomeError{TenantID: id, Err: err}
	}
	err = kv.Scan(context.Background(), tenant.HomeName+"/", func(string, []byte) error { return errLegacyFound })
	switch {
	case errors.Is(err, errLegacyFound):
		return &LocalTenantHomeError{TenantID: id, Err: ErrLegacyHomeRecords}
	case err != nil:
		return &LocalTenantHomeError{TenantID: id, Err: err}
	}
	return nil
}

// RetireTenantHome reclaims tenantID's standalone home when the tenant is
// deleted: it fences every later open of the home over the tenant's
// barrier (errLocalHomeRetired), closes the home, drops a memory home's
// kept records, deletes
// an objstore home's bucket prefix (its exact "<prefix>/" objects only) and
// removes the home's local directory. It is idempotent, so a re-issued
// delete resumes it; a provider or filesystem error is returned for that
// retry. It runs before the tenant's barrier is destroyed.
func (l *LocalTenantHomes) RetireTenantHome(ctx context.Context, tenantID string) error {
	if err := checkHomeTenantID(tenantID); err != nil {
		return err
	}
	l.mu.Lock()
	h, open := l.homes[tenantID]
	// Fenced before the lock is released, so no open that runs after this
	// -- a background open the tenant's last unseal queued -- recreates the
	// home while it is removed below or outlives the tenant's barrier. A
	// tenant the registry no longer holds needs no fence: its barrier was
	// destroyed, which sealed it, so no open succeeds over it.
	if tb, gerr := l.registry.GetTenant(tenantID); gerr == nil && tb.Barrier() != nil {
		l.retired[tenantID] = tb.Barrier()
	}
	if open {
		l.detachLocked(h)
	}
	// A close already running outside the lock (a seal's, whose drain may
	// have timed out, or a replacement's) is waited for too: the files are
	// not deleted under an engine still open on them.
	closing := l.closing[tenantID]
	l.mu.Unlock()
	var err error
	if open {
		err = l.closeDetached(h, nil)
	}
	if closing != nil {
		select {
		case <-closing.released:
		case <-ctx.Done():
			return &LocalTenantHomeError{TenantID: tenantID, Err: errors.Join(err, ctx.Err())}
		}
	}
	l.mu.Lock()
	delete(l.mem, tenantID)
	delete(l.memVectors, tenantID)
	l.mu.Unlock()
	if err != nil {
		return &LocalTenantHomeError{TenantID: tenantID, Err: err}
	}
	if l.backend == database.BackendMemory {
		return nil
	}
	if l.backend == database.BackendObjstore {
		store, err := openObjstoreStore(l.storage, l.dataDir)
		if err != nil {
			return &LocalTenantHomeError{TenantID: tenantID, Err: err}
		}
		_, err = objstore.DeletePrefix(ctx, store, l.objstorePrefix(tenantID))
		if err = errors.Join(err, objstore.CloseStore(store)); err != nil {
			return &LocalTenantHomeError{TenantID: tenantID, Err: err}
		}
	}
	if err := os.RemoveAll(l.HomeDir(tenantID)); err != nil {
		return &LocalTenantHomeError{TenantID: tenantID, Err: err}
	}
	return nil
}

// localHomeRetirer is the tenant.HomeRetirer of a node with standalone
// homes: it reclaims the tenant's home (LocalTenantHomes.RetireTenantHome),
// then retires any home-group placement through next.
type localHomeRetirer struct {
	homes *LocalTenantHomes
	next  tenant.HomeRetirer
}

// RetireTenantHome implements tenant.HomeRetirer.
func (r localHomeRetirer) RetireTenantHome(ctx context.Context, tenantID string) error {
	if err := r.homes.RetireTenantHome(ctx, tenantID); err != nil {
		return err
	}
	if r.next != nil {
		return r.next.RetireTenantHome(ctx, tenantID)
	}
	return nil
}

// LocalTenantHomeError is returned when a tenant's standalone home cannot be
// opened.
type LocalTenantHomeError struct {
	TenantID string
	Err      error
}

// Error implements error.
func (e *LocalTenantHomeError) Error() string {
	return "lifecycle: tenant " + e.TenantID + " home: " + e.Err.Error()
}

// Unwrap returns the cause.
func (e *LocalTenantHomeError) Unwrap() error { return e.Err }
