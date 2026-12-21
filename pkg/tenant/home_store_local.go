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
	"errors"
	"fmt"
	"path/filepath"
	"sync"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// HomeName is the name of an isolated tenant's home store. In raft mode it
// names the tenant's home group (database.TenantHomeName is this constant).
// Because it is a reserved database name, no database of the tenant can
// share it.
const HomeName = "__home"

// LocalHomeDirName is the directory, under an isolated tenant's data root,
// that holds the tenant's standalone home store (LocalHomeDir).
const LocalHomeDirName = "home"

// LocalHomeDir returns the directory of the standalone home store of a
// tenant whose data root is dataRoot.
func LocalHomeDir(dataRoot string) string {
	return filepath.Join(dataRoot, LocalHomeDirName)
}

// HomeKVStore is the method set a standalone home store serves: every
// record and index operation, atomic writes and guarded batches.
type HomeKVStore interface {
	kvstore.AtomicKVStore
	kvstore.MultiGuardedBatchKVStore
}

// GenerationalHomeOpener is an optional interface of a HomeOpener:
// OpenHomeGeneration is OpenHome that also returns the generation of the
// open home the store serves, nonzero and different for every open of any
// home, so a caller can tell a home opened anew from the one it used last
// without comparing or retaining stores.
type GenerationalHomeOpener interface {
	OpenHomeGeneration(ctx context.Context, tb *seal.TenantBarrier) (store HomeKVStore, gen uint64, release func(), err error)
}

// ErrHomeUnavailable marks a failure of a home store's availability (a home
// whose close has begun) rather than a refusal of the operation itself: the
// same operation can succeed on the home's next open.
var ErrHomeUnavailable = errors.New("tenant: home is unavailable")

// HomeOpener opens isolated tenants' standalone home stores. The composer
// that owns the data plane implements it (lifecycle.LocalTenantHomes): each
// home is the tenant's own engine over a store whose files are encrypted as a
// whole under the tenant's barrier, at the tenant's data root. The tenant
// barrier's own key-value store keeps seal material only.
type HomeOpener interface {
	// OpenHome returns the home store of tb's tenant over tb, opening it when
	// it is not open or was opened over another barrier, and counts the
	// caller's use of it until the returned release runs: the opener does
	// not close a home while a use is counted. It fails with seal.ErrSealed
	// while tb is sealed.
	OpenHome(ctx context.Context, tb *seal.TenantBarrier) (store HomeKVStore, release func(), err error)
}

// LocalHomes is the HomeStoreSource of a standalone node. An isolated
// tenant's home store is its own engine, opened by the HomeOpener over the
// barrier the registry holds for the tenant: every key and value is inside
// files encrypted under the tenant's key and none is in the system shard. It
// is the standalone half of the one HomeStore seam; raft mode attaches the
// home groups instead.
type LocalHomes struct {
	registry barrierLookup
	opener   HomeOpener

	// admission, when set, admits every operation on the stores HomeStore
	// returns; see WithHomeAdmission.
	admission HomeAdmission

	// indexCheck, when set, answers whether the opener's homes can serve
	// an index definition; see WithHomeIndexCheck.
	indexCheck HomeIndexCheck

	// handles caches the store HomeStore returns for each tenant, keyed by
	// tenant ID. The handle resolves the tenant's current barrier and open
	// home at each operation, so it survives a seal, an unseal and a
	// barrier replaced by a migration.
	handles sync.Map // map[string]homeHandle
}

// Compile-time interface check.
var _ HomeStoreSource = (*LocalHomes)(nil)

// NewLocalHomes returns the standalone home-store source over registry,
// whose homes opener opens, configured by opts. It returns ErrNilRegistry
// when registry is nil and ErrNilHomeOpener when opener is nil.
func NewLocalHomes(registry *seal.BarrierRegistry, opener HomeOpener, opts ...LocalHomesOption) (*LocalHomes, error) {
	if registry == nil {
		return nil, ErrNilRegistry
	}
	if opener == nil {
		return nil, ErrNilHomeOpener
	}
	h := &LocalHomes{registry: registry, opener: opener}
	for _, opt := range opts {
		opt(h)
	}
	return h, nil
}

// EnsureHome implements HomeStoreSource. It reports whether this node holds
// the tenant's barrier and, when the barrier is unsealed, opens the home so
// it can serve. A sealed barrier is not a failure: the home opens when the
// tenant is unsealed.
func (h *LocalHomes) EnsureHome(ctx context.Context, tenantID string) error {
	tb, err := h.registry.GetTenant(tenantID)
	if err != nil {
		return err
	}
	if tb.IsSealed() {
		return nil
	}
	_, release, err := h.opener.OpenHome(ctx, tb)
	if err != nil {
		return err
	}
	release()
	return nil
}

// HomeStore implements HomeStoreSource. It fails where this node holds no
// barrier for the tenant. The store it returns resolves the tenant's
// barrier at each operation: a sealed barrier surfaces seal.ErrSealed, and a
// barrier the registry replaced (a recycle, a restore, a migration) is
// served through the home opened over the new one.
func (h *LocalHomes) HomeStore(_ context.Context, tenantID string) (kvstore.KVStore, error) {
	tb, err := h.registry.GetTenant(tenantID)
	if err != nil {
		return nil, err
	}
	// The handle is matched on the tenant's incarnation
	// (seal.TenantBarrier.SameIncarnation): a reused id (an undone create
	// made again) gets a store of its own, and the store handed out before
	// is refused from then on (ErrHomeStoreStale), while a barrier a
	// migration installed keeps the handle, and with it the index
	// declarations made through it.
	// One handle is published per incarnation, atomically: concurrent first
	// lookups all get the store that won, so the index declarations made
	// through any of them constrain writes through all of them.
	hd := homeHandle{barrier: tb, store: &admittedHomeStore{homes: h, tenantID: tenantID, incarnation: tb}}
	for {
		cached, loaded := h.handles.LoadOrStore(tenantID, hd)
		if !loaded {
			return hd.store, nil
		}
		if c, ok := cached.(homeHandle); ok && c.barrier.SameIncarnation(tb) {
			return c.store, nil
		}
		if h.handles.CompareAndSwap(tenantID, cached, hd) {
			return hd.store, nil
		}
	}
}

// homeHandle is the store HomeStore handed out for a tenant, with the
// barrier it was handed out over.
type homeHandle struct {
	barrier *seal.TenantBarrier
	store   *admittedHomeStore
}

// ErrHomeStoreStale is returned by an operation on a home store HomeStore
// handed out for an earlier incarnation of the tenant: the tenant was
// removed and another registered under its ID, whose home the store never
// reaches.
var ErrHomeStoreStale = fmt.Errorf("%w: the home store was handed out for an earlier incarnation of the tenant", seal.ErrTenantNotFound)

// home returns tenantID's open home store over the barrier the registry
// holds for it now, opening it when needed, and the release that ends the
// caller's use of it (the opener keeps the home open until it runs). When
// bound is set, the barrier must serve bound's incarnation of the tenant,
// else it fails with ErrHomeStoreStale.
func (h *LocalHomes) home(ctx context.Context, tenantID string, bound *seal.TenantBarrier) (HomeKVStore, uint64, func(), error) {
	tb, err := h.registry.GetTenant(tenantID)
	if err != nil {
		return nil, 0, nil, err
	}
	if bound != nil && !bound.SameIncarnation(tb) {
		return nil, 0, nil, ErrHomeStoreStale
	}
	if tb.IsSealed() {
		return nil, 0, nil, seal.ErrSealed
	}
	var (
		store   HomeKVStore
		gen     uint64
		release func()
	)
	if g, ok := h.opener.(GenerationalHomeOpener); ok {
		store, gen, release, err = g.OpenHomeGeneration(ctx, tb)
	} else {
		store, release, err = h.opener.OpenHome(ctx, tb)
	}
	if err != nil {
		return nil, 0, nil, err
	}
	if release == nil {
		release = func() {}
	}
	if store == nil {
		release()
		return nil, 0, nil, ErrHomeStoreUnguarded
	}
	return store, gen, release, nil
}
