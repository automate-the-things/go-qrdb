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
	"errors"
	"sync"
	"sync/atomic"

	"github.com/jeremyhahn/go-qrdb/internal/watchrev"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// watchableKVStoreAdapter is guardedKVStoreAdapter plus the watch service of
// the same data plane, which is what lets the store satisfy
// kvstore.WatchableKVStore. It is a separate type for the reason
// guardedKVStoreAdapter is: the method exists only where a hub backs it.
type watchableKVStoreAdapter struct {
	*guardedKVStoreAdapter
	watches service.WatchServicer

	// gate refuses and ends the store's watches with the barrier the store is
	// sealed under. It is nil for a tenant's home store, whose hub is closed
	// with the home, and on a node without a barrier.
	gate *watchSealGate
}

// Compile-time interface checks.
var (
	_ kvstore.WatchableKVStore         = (*watchableKVStoreAdapter)(nil)
	_ kvstore.MultiGuardedBatchKVStore = (*watchableKVStoreAdapter)(nil)
	_ tenant.HomeKVStore               = (*watchableKVStoreAdapter)(nil)
)

// newWatchableKVStoreAdapter returns the store NewGuardedKVStoreAdapter
// builds over svc, idx and tx with the capability to be watched through
// watches. gate may be nil (watchableKVStoreAdapter.gate).
func newWatchableKVStoreAdapter(svc service.KVServicer, idx service.IndexServicer, tx service.TransactionServicer, watches service.WatchServicer, gate *watchSealGate) (*watchableKVStoreAdapter, error) {
	if tx == nil {
		return nil, ErrTransactionServiceRequired
	}
	return &watchableKVStoreAdapter{
		guardedKVStoreAdapter: &guardedKVStoreAdapter{
			kvStoreAdapter: &kvStoreAdapter{svc: svc, idx: idx},
			tx:             tx,
		},
		watches: watches,
		gate:    gate,
	}, nil
}

// WatchPrefix implements kvstore.WatchableKVStore over the data plane's own
// hub: an idle watch reads and proposes nothing.
//
// The watch is a revision stream (watchrev.Stream). A snapshot that replaces
// the store under it may carry changes the hub never published, so the
// recovery ends the watch with an error instead of leaving it open over a
// gap, and its consumer watches again from the revision after the last one it
// received.
func (a *watchableKVStoreAdapter) WatchPrefix(ctx context.Context, prefix string, startRevision int64) (watch.Watcher, error) {
	stream, err := watchrev.StreamAs[watch.WatchOption]()
	if err != nil {
		return nil, err
	}
	opts := []watch.WatchOption{stream}
	if startRevision > 0 {
		opts = append(opts, watch.WithStartRevision(startRevision))
	}
	open := func() (watch.Watcher, error) { return a.watches.WatchPrefix(ctx, prefix, opts...) }
	if a.gate == nil {
		return open()
	}
	return a.gate.open(ctx, open)
}

// watchSealGate ties the watches on the shared store to the system barrier.
// Sealing it closes neither the shared data plane nor its hub, so nothing
// else would refuse a watch on a sealed node or end one already open.
type watchSealGate struct {
	// barrier returns the system barrier that guards the node now: an
	// encryption migration replaces it and moves its observers to the new one.
	barrier func() *seal.StorageBarrier

	mu sync.Mutex
	// sealing is set from the moment a seal begins until the next unseal. The
	// barrier still reports itself unsealed while its observers run, so its
	// own state alone would admit a watch that seal has already passed over.
	sealing bool
	// seals counts the seals begun: a watch whose open one overlapped is
	// refused, even when the barrier is unsealed again by then.
	seals   uint64
	watches map[*sealableWatcher]struct{}
}

// newWatchSealGate returns the gate over the barrier infra gives the node, or
// nil when the node has none.
func newWatchSealGate(infra Infra) *watchSealGate {
	b := infra.SealBarrier
	if b == nil {
		return nil
	}
	g := &watchSealGate{
		barrier: func() *seal.StorageBarrier { return b },
		watches: make(map[*sealableWatcher]struct{}),
	}
	if reg := infra.BarrierRegistry; reg != nil && reg.SystemBarrier() == b {
		g.barrier = reg.SystemBarrier
	}
	b.OnSealing(func(context.Context) error { return g.seal() })
	b.OnUnsealed(func(context.Context) { g.unseal() })
	return g
}

// admit reports the seals begun so far, or tenant.ErrTenantSealed while the
// barrier is sealed or sealing. The caller holds g.mu.
func (g *watchSealGate) admit() (uint64, error) {
	if b := g.barrier(); g.sealing || b == nil || b.IsSealed() {
		return 0, tenant.ErrTenantSealed
	}
	return g.seals, nil
}

// open opens a watch made under ctx with fn, unless the barrier is sealed or
// a seal of it begins meanwhile, and keeps it for the next seal to end.
func (g *watchSealGate) open(ctx context.Context, fn func() (watch.Watcher, error)) (watch.Watcher, error) {
	g.mu.Lock()
	seals, err := g.admit()
	g.mu.Unlock()
	if err != nil {
		return nil, err
	}
	inner, err := fn()
	if err != nil {
		return nil, err
	}
	w := &sealableWatcher{Watcher: inner, gate: g}

	g.mu.Lock()
	now, err := g.admit()
	if err == nil && now == seals {
		g.watches[w] = struct{}{}
		g.mu.Unlock()
		// A watch may end by its context alone, and must not stay listed for
		// as long as the node runs.
		context.AfterFunc(ctx, func() { g.forget(w) })
		return w, nil
	}
	g.mu.Unlock()
	return nil, errors.Join(tenant.ErrTenantSealed, inner.Close())
}

// forget drops w from the watches the next seal ends.
func (g *watchSealGate) forget(w *sealableWatcher) {
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.watches, w)
}

// seal refuses watches from now on and ends every open one with
// tenant.ErrTenantSealed. It runs from the barrier's sealing hook.
func (g *watchSealGate) seal() error {
	g.mu.Lock()
	g.sealing = true
	g.seals++
	ending := g.watches
	g.watches = make(map[*sealableWatcher]struct{})
	g.mu.Unlock()

	var errs []error
	for w := range ending {
		w.sealed.Store(true)
		errs = append(errs, w.Watcher.Close())
	}
	return errors.Join(errs...)
}

// unseal admits watches again.
func (g *watchSealGate) unseal() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.sealing = false
}

// sealableWatcher is a watch a watchSealGate ends when its barrier seals.
type sealableWatcher struct {
	watch.Watcher
	gate *watchSealGate

	// sealed is set before the seal closes the watch, so a consumer that
	// finds the channel closed finds the reason too.
	sealed atomic.Bool
}

// Compile-time interface checks: the optional watcher capabilities are
// forwarded, availability included.
var (
	_ watch.ProgressRequester       = (*sealableWatcher)(nil)
	_ watch.ProgressAnswerer        = (*sealableWatcher)(nil)
	_ watch.CreatedRevisionReporter = (*sealableWatcher)(nil)
)

// Close ends the watch at its consumer's request.
func (w *sealableWatcher) Close() error {
	w.gate.forget(w)
	return w.Watcher.Close()
}

// Err returns why the watch ended: its own error, or tenant.ErrTenantSealed
// when a seal closed it.
func (w *sealableWatcher) Err() error {
	if err := w.Watcher.Err(); err != nil {
		return err
	}
	if w.sealed.Load() {
		return tenant.ErrTenantSealed
	}
	return nil
}

// RequestProgress forwards to the watch.
func (w *sealableWatcher) RequestProgress() { watch.RequestProgress(w.Watcher) }

// AnswersProgress reports whether the watch answers a progress request.
func (w *sealableWatcher) AnswersProgress() bool { return watch.AnswersProgress(w.Watcher) }

// CreatedRevision reports the revision the watch was registered at.
func (w *sealableWatcher) CreatedRevision() (int64, bool) { return watch.CreatedRevision(w.Watcher) }
