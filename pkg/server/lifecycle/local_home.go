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
	"context"
	"errors"
	"log/slog"
	"path/filepath"
	"sync"

	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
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

// LocalTenantHome is one isolated tenant's standalone home: a store whose
// files are encrypted as a whole under the tenant's barrier, the engine over
// it with indexes, transactions, leases, watch and time series, the services
// over that engine, the lessor and its expiry sweeper, and the watch hub.
// Records, index entries and index catalog all live inside it, so no key and
// no value is readable on disk. It is opened over one barrier while that
// barrier is unsealed and closed when the barrier seals.
type LocalTenantHome struct {
	tenantID string
	barrier  *seal.TenantBarrier

	stg      storage.Storage
	host     *backend.LocalBackend
	hub      *watch.Hub
	lessor   *lease.Lessor
	stopExp  func()
	services LocalTenantHomeServices
	store    tenant.HomeKVStore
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

// close stops the lease sweeper and closes the engine and the store. The
// barrier is still unsealed when it runs from the barrier's sealing hook, so
// the store flushes under the tenant's key.
func (h *LocalTenantHome) close() error {
	h.stopExp()
	var errs []error
	if h.host != nil {
		errs = append(errs, h.host.Close())
	}
	if h.stg != nil {
		errs = append(errs, h.stg.Close())
	}
	return errors.Join(errs...)
}

// LocalTenantHomes opens and closes the standalone homes of a node's
// isolated tenants (tenant.HomeOpener). A home follows the node's storage
// backend: a pebble or file node gets a Pebble home (the file backend shows
// key names in its directory, so it is not offered), an objstore node gets
// the same engine over the node's bucket under a prefix of the tenant's, and
// a memory node a memory home. A home is opened on first use once its
// barrier is unsealed, and again whenever the barrier unseals; it is
// quiesced and closed when the barrier seals.
type LocalTenantHomes struct {
	backend  database.BackendType
	dataDir  string
	storage  qrdbconfig.StorageConfig
	registry *seal.BarrierRegistry
	logger   *slog.Logger

	mu     sync.Mutex
	homes  map[string]*LocalTenantHome
	held   map[string]int
	hooked map[*seal.StorageBarrier]struct{}
	closed bool
	opens  sync.WaitGroup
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
	logger := cfg.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &LocalTenantHomes{
		backend:  cfg.Backend,
		dataDir:  cfg.DataDir,
		storage:  stg,
		registry: cfg.Registry,
		logger:   logger,
		homes:    map[string]*LocalTenantHome{},
		held:     map[string]int{},
		hooked:   map[*seal.StorageBarrier]struct{}{},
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

// LocalTenantHomes returns the opener of the node's standalone tenant homes,
// nil until AttachLocalTenantHomes has run.
func (n *Node) LocalTenantHomes() *LocalTenantHomes { return n.localHomes }

// OpenHome implements tenant.HomeOpener.
func (l *LocalTenantHomes) OpenHome(ctx context.Context, tb *seal.TenantBarrier) (tenant.HomeKVStore, error) {
	h, err := l.Open(ctx, tb)
	if err != nil {
		return nil, err
	}
	return h.store, nil
}

// checkHomeIndexes is the tenant.HomeIndexCheck of the homes l opens: the
// capability answer of their adapter's RegisterEntityIndexes
// (kvStoreAdapter.checkEntityIndexes), given without opening a home. Every
// home l opens is a guarded adapter over the home engine's index service,
// so only the definitions themselves can be refused.
func (l *LocalTenantHomes) checkHomeIndexes(entityType string, indexes []kvstore.EntityIndex) error {
	return checkEntityIndexDefs(entityType, indexes)
}

// Open returns the home of tb's tenant open over tb, opening it when it is
// not open or is open over another barrier (which it closes first).
func (l *LocalTenantHomes) Open(_ context.Context, tb *seal.TenantBarrier) (*LocalTenantHome, error) {
	if tb == nil || tb.Barrier() == nil {
		return nil, seal.ErrSealed
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil, ErrLocalHomesClosed
	}
	id := tb.TenantID()
	if l.held[id] > 0 {
		return nil, &LocalTenantHomeError{TenantID: id, Err: ErrLocalHomeHeld}
	}
	if h, ok := l.homes[id]; ok {
		if h.barrier == tb {
			return h, nil
		}
		delete(l.homes, id)
		if err := h.close(); err != nil {
			return nil, err
		}
	}
	if tb.IsSealed() {
		return nil, seal.ErrSealed
	}
	h, err := l.open(tb)
	if err != nil {
		return nil, err
	}
	l.homes[id] = h
	l.hook(tb)
	return h, nil
}

// hook closes the home when tb's barrier seals. It runs once per barrier.
// The caller holds l.mu.
func (l *LocalTenantHomes) hook(tb *seal.TenantBarrier) {
	b := tb.Barrier()
	if _, ok := l.hooked[b]; ok {
		return
	}
	l.hooked[b] = struct{}{}
	id := tb.TenantID()
	b.OnSealing(func(context.Context) error { return l.closeOver(id, b) })
}

// closeOver closes tenantID's home when it is open over barrier b.
func (l *LocalTenantHomes) closeOver(tenantID string, b *seal.StorageBarrier) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	h, ok := l.homes[tenantID]
	if !ok || h.barrier.Barrier() != b {
		return nil
	}
	delete(l.homes, tenantID)
	return h.close()
}

// HoldHome implements server.LocalHomeHolder: it closes tenantID's home
// when it is open and refuses to open it, with ErrLocalHomeHeld, until the
// returned release runs. An encryption migration holds the home while it
// re-encrypts the home's files.
func (l *LocalTenantHomes) HoldHome(tenantID string) (func(), error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if h, ok := l.homes[tenantID]; ok {
		delete(l.homes, tenantID)
		if err := h.close(); err != nil {
			return nil, &LocalTenantHomeError{TenantID: tenantID, Err: err}
		}
	}
	l.held[tenantID]++
	var once sync.Once
	return func() {
		once.Do(func() {
			l.mu.Lock()
			defer l.mu.Unlock()
			if l.held[tenantID]--; l.held[tenantID] <= 0 {
				delete(l.held, tenantID)
			}
		})
	}, nil
}

// ErrLocalHomeHeld is returned by OpenHome while the tenant's home is held
// closed (HoldHome).
var ErrLocalHomeHeld = errors.New("lifecycle: tenant home is held closed")

// openOnUnseal opens tenantID's home in the background when its barrier
// unseals, so its lease sweeper runs without waiting for a request. A
// failure is left to the next operation, which reports it.
func (l *LocalTenantHomes) openOnUnseal(ctx context.Context, tenantID string) {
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
		_, _ = l.Open(context.WithoutCancel(ctx), tb)
	}()
}

// Close closes every open home. Later opens fail with ErrLocalHomesClosed.
func (l *LocalTenantHomes) Close() error {
	l.mu.Lock()
	l.closed = true
	l.mu.Unlock()
	l.opens.Wait()
	l.mu.Lock()
	defer l.mu.Unlock()
	var errs []error
	for id, h := range l.homes {
		errs = append(errs, h.close())
		delete(l.homes, id)
	}
	return errors.Join(errs...)
}

// open builds the home of tb's tenant. The caller holds l.mu.
func (l *LocalTenantHomes) open(tb *seal.TenantBarrier) (*LocalTenantHome, error) {
	id := tb.TenantID()
	enc := atrest.New(tb.Barrier())
	var (
		stg storage.Storage
		err error
	)
	switch l.backend {
	case database.BackendMemory:
		stg, err = NewLocalStorage(database.BackendMemory, "", enc, l.storage)
	case database.BackendObjstore:
		dir := l.HomeDir(id)
		if err = mkdirAllDurable(dir); err == nil {
			stg, err = openObjstoreLSM(objstoreLSMLayout{
				prefix:      localHomeObjstorePrefix + "/" + id,
				localDir:    dir,
				providerDir: l.dataDir,
			}, enc, l.storage)
		}
	default:
		stg, err = NewLocalStorage(database.BackendPebble, l.HomeDir(id), enc, l.storage)
	}
	if err != nil {
		return nil, &LocalTenantHomeError{TenantID: id, Err: err}
	}
	hub := watch.NewHub()
	lr := lease.NewLessor()
	eng, err := NewLocalEngine(l.backend, stg, hub, lr)
	if err != nil {
		_ = stg.Close()
		return nil, &LocalTenantHomeError{TenantID: id, Err: err}
	}
	host := backend.NewLocalBackend(eng)
	svcs := LocalTenantHomeServices{
		KV:          service.NewKVService(host, 0),
		MVCC:        service.NewMVCCKVService(host, 0),
		Index:       service.NewIndexService(host, 0),
		Transaction: service.NewTransactionService(host, 0),
		Lease:       service.NewLeaseService(host, 0),
		Watch:       service.NewWatchService(hub),
	}
	guarded, err := NewGuardedKVStoreAdapter(svcs.KV, svcs.Index, svcs.Transaction)
	if err != nil {
		_ = host.Close()
		_ = stg.Close()
		return nil, &LocalTenantHomeError{TenantID: id, Err: err}
	}
	store, ok := guarded.(tenant.HomeKVStore)
	if !ok {
		_ = host.Close()
		_ = stg.Close()
		return nil, &LocalTenantHomeError{TenantID: id, Err: tenant.ErrHomeStoreUnguarded}
	}
	return &LocalTenantHome{
		tenantID: id,
		barrier:  tb,
		stg:      stg,
		host:     host,
		hub:      hub,
		lessor:   lr,
		stopExp:  StartLocalLeaseExpiry(context.Background(), lr, svcs.Lease, l.logger),
		services: svcs,
		store:    store,
	}, nil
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
