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

package tenant

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	pebblestore "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

// errTestStore stands for a store that did not answer.
var errTestStore = errors.New("test: store did not answer")

// storeHooks lets a test act around the calls a service makes to its store.
type storeHooks struct {
	// read runs before each read of a key; an error is the read's answer.
	read func(key string) error

	// before runs before each guarded batch; an error is its answer. A test
	// that sets it while a beat runs uses setBefore.
	before func(writes []kvstore.KV) error
	mu     sync.Mutex

	// after runs after each guarded batch that applied; an error is what the
	// caller sees of it.
	after func(writes []kvstore.KV) error
}

func (h *storeHooks) setBefore(before func(writes []kvstore.KV) error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.before = before
}

func (h *storeHooks) onRead(key string) error {
	if h.read == nil {
		return nil
	}
	return h.read(key)
}

func (h *storeHooks) onBatch(writes []kvstore.KV, commit func() (bool, error)) (bool, error) {
	h.mu.Lock()
	before := h.before
	h.mu.Unlock()
	if before != nil {
		if err := before(writes); err != nil {
			return false, err
		}
	}
	applied, err := commit()
	if err == nil && applied && h.after != nil {
		if err := h.after(writes); err != nil {
			return false, err
		}
	}
	return applied, err
}

// hookedBackend is a seal backend with hooks.
type hookedBackend struct {
	*seal.MemoryBackend
	*storeHooks
}

func (s hookedBackend) Get(ctx context.Context, key string) ([]byte, error) {
	if err := s.onRead(key); err != nil {
		return nil, err
	}
	return s.MemoryBackend.Get(ctx, key)
}

func (s hookedBackend) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	return s.onBatch(writes, func() (bool, error) {
		return s.MemoryBackend.PutAllIfAllUnchanged(ctx, guards, writes)
	})
}

// hookedKV is a KV store with hooks.
type hookedKV struct {
	*kvstoretest.GuardedMemoryStore
	*storeHooks
}

func (s hookedKV) Get(ctx context.Context, key string) ([]byte, error) {
	if err := s.onRead(key); err != nil {
		return nil, err
	}
	return s.GuardedMemoryStore.Get(ctx, key)
}

func (s hookedKV) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	return s.onBatch(writes, func() (bool, error) {
		return s.GuardedMemoryStore.PutAllIfAllUnchanged(ctx, guards, writes)
	})
}

// rawStore is the store below a service under test, without its hooks.
type rawStore interface {
	Get(ctx context.Context, key string) ([]byte, error)
	Put(ctx context.Context, key string, value []byte) error
	Delete(ctx context.Context, key string) error
	Scan(ctx context.Context, prefix string, fn func(key string, value []byte) error) error
}

// fenceHarness is one tenant service over a store with a guarded batch.
type fenceHarness struct {
	svc       TenantServicer
	raw       rawStore
	hooks     *storeHooks
	isolation IsolationType
}

// fenceHarnesses are the services a create with a provision fence can run
// on: the barrier-backed one with a prefix and with a raft tenant, and the
// no-seal one. The undo feature is active in each.
var fenceHarnesses = []struct {
	name string
	new  func(t *testing.T) *fenceHarness
}{
	{"standalone", func(t *testing.T) *fenceHarness {
		raw, hooks := seal.NewMemoryBackend(), &storeHooks{}
		svc := undoneService(t, hookedBackend{raw, hooks}, "node-a")
		WithUndoCleanupRoster(rosterOf("node-a"))(svc)
		return &fenceHarness{svc: svc, raw: raw, hooks: hooks, isolation: IsolationPrefix}
	}},
	{"raft", func(t *testing.T) *fenceHarness {
		svc, _ := newRaftService(t)
		raw, ok := svc.store.(*seal.MemoryBackend)
		require.True(t, ok)
		hooks := &storeHooks{}
		svc.store = hookedBackend{raw, hooks}
		WithTenantUndoGate(undoActive)(svc)
		WithNodeID("node-a")(svc)
		WithUndoCleanupRoster(rosterOf("node-a"))(svc)
		return &fenceHarness{svc: svc, raw: raw, hooks: hooks, isolation: IsolationRaft}
	}},
	{"kv", func(t *testing.T) *fenceHarness {
		raw, hooks := kvstoretest.NewGuardedMemoryStore(), &storeHooks{}
		svc := undoneKVService(t, hookedKV{raw, hooks}, "node-a", rosterOf("node-a"))
		return &fenceHarness{svc: svc, raw: raw, hooks: hooks, isolation: IsolationPrefix}
	}},
}

// eachFenceHarness runs fn against every service.
func eachFenceHarness(t *testing.T, fn func(t *testing.T, h *fenceHarness)) {
	t.Helper()
	for _, fx := range fenceHarnesses {
		t.Run(fx.name, func(t *testing.T) { fn(t, fx.new(t)) })
	}
}

// create creates "acme" with a provision fence and binder.
func (h *fenceHarness) create(ctx context.Context, binder FirstAdminBinderFunc) (*TenantInfo, error) {
	return h.svc.CreateTenant(ctx, "acme", "Acme", h.isolation, WithProvisionFence(), WithFirstAdmin(binder))
}

// undo undoes the create of id.
func (h *fenceHarness) undo(ctx context.Context, id string) error {
	return h.svc.(CreateUndoer).UndoCreateTenant(ctx, id)
}

// get returns what is stored under key, "" when it is absent.
func (h *fenceHarness) get(t *testing.T, key string) string {
	t.Helper()
	v, err := h.raw.Get(context.Background(), key)
	if isAbsent(err) {
		return ""
	}
	require.NoError(t, err)
	return string(v)
}

// put stores value under key below the service.
func (h *fenceHarness) put(t *testing.T, key, value string) {
	t.Helper()
	require.NoError(t, h.raw.Put(context.Background(), key, []byte(value)))
}

// snapshot is every key of the store with its value.
func (h *fenceHarness) snapshot(t *testing.T) map[string]string {
	t.Helper()
	all := map[string]string{}
	require.NoError(t, h.raw.Scan(context.Background(), "", func(key string, value []byte) error {
		all[key] = string(value)
		return nil
	}))
	return all
}

// status is the stored status of "acme".
func (h *fenceHarness) status(t *testing.T) Status {
	t.Helper()
	info, err := h.svc.GetTenant(context.Background(), "acme")
	require.NoError(t, err)
	return info.Status
}

// requireCleanupRefused asserts err is the *ProvisionCleanupRefusedError of
// "acme".
func requireCleanupRefused(t *testing.T, err error) {
	t.Helper()
	var refused *ProvisionCleanupRefusedError
	require.ErrorAs(t, err, &refused)
	assert.Equal(t, "acme", refused.TenantID)
}

// bindNothing is a first-admin binder with nothing to bind.
func bindNothing(context.Context, *TenantInfo) error { return nil }

// writesKey reports whether writes touch key.
func writesKey(writes []kvstore.KV, key string) bool {
	for _, w := range writes {
		if w.Key == key {
			return true
		}
	}
	return false
}

// TestProvisionFence_HeldCreateEndsSuspended pins that a fenced create that is
// also held (WithCreateSuspended) ends suspended, with its fence deleted, and
// that no write of it was ever active.
func TestProvisionFence_HeldCreateEndsSuspended(t *testing.T) {
	eachFenceHarness(t, func(t *testing.T, h *fenceHarness) {
		var statuses []Status
		h.hooks.after = func(writes []kvstore.KV) error {
			for _, w := range writes {
				if w.Key != MetadataKey("acme") {
					continue
				}
				var stored TenantInfo
				require.NoError(t, json.Unmarshal(w.Value, &stored))
				statuses = append(statuses, stored.Status)
			}
			return nil
		}
		info, err := h.svc.CreateTenant(context.Background(), "acme", "Acme", h.isolation,
			WithProvisionFence(), WithCreateSuspended(), WithFirstAdmin(FirstAdminBinderFunc(bindNothing)))
		require.NoError(t, err)
		assert.Equal(t, StatusSuspended, info.Status)
		assert.Equal(t, StatusSuspended, h.status(t))
		assert.Equal(t, []Status{StatusProvisioning, StatusSuspended}, statuses)
		assert.Empty(t, h.get(t, provisionFenceKey("acme")))
	})
}

func TestProvisionFence_CreateCommitsRecordAndFenceTogether(t *testing.T) {
	eachFenceHarness(t, func(t *testing.T, h *fenceHarness) {
		var batches [][]kvstore.KV
		h.hooks.after = func(writes []kvstore.KV) error {
			batches = append(batches, writes)
			return nil
		}
		var fences []provisionFence
		binder := func(_ context.Context, info *TenantInfo) error {
			var stored TenantInfo
			require.NoError(t, json.Unmarshal([]byte(h.get(t, MetadataKey(info.ID))), &stored))
			assert.Equal(t, StatusProvisioning, stored.Status)
			var fence provisionFence
			require.NoError(t, json.Unmarshal([]byte(h.get(t, provisionFenceKey(info.ID))), &fence))
			assert.Equal(t, provisionHolderImport, fence.Holder)
			assert.NotEmpty(t, fence.Incarnation)
			assert.NotEmpty(t, fence.Claim)
			fences = append(fences, fence)

			require.Len(t, batches, 1, "the record and the fence did not commit in one batch")
			assert.True(t, writesKey(batches[0], MetadataKey(info.ID)))
			assert.True(t, writesKey(batches[0], provisionFenceKey(info.ID)))
			return nil
		}
		info, err := h.create(context.Background(), binder)
		require.NoError(t, err)
		assert.Equal(t, StatusActive, info.Status)
		assert.Equal(t, StatusActive, h.status(t))
		assert.Empty(t, h.get(t, provisionFenceKey("acme")), "the activation left the fence")
		require.NoError(t, h.svc.(provisionGate).ProvisionCleanupRefused(context.Background(), "acme"))

		batches = nil
		_, err = h.svc.CreateTenant(context.Background(), "other", "Other", h.isolation, WithProvisionFence(), WithFirstAdmin(FirstAdminBinderFunc(binder)))
		require.NoError(t, err)
		require.Len(t, fences, 2)
		assert.NotEqual(t, fences[0].Incarnation, fences[1].Incarnation)
		assert.NotEqual(t, fences[0].Claim, fences[1].Claim)

		// An activated tenant is deleted like any other.
		require.NoError(t, h.svc.DeleteTenant(context.Background(), "acme"))
	})
}

// provisionGate is the question a caller asks before it undoes records of
// its own.
type provisionGate interface {
	ProvisionCleanupRefused(ctx context.Context, tenantID string) error
}

// A create whose commit gets no answer, or loses to a tombstone, leaves no
// fence behind that nobody holds.
func TestProvisionFence_CreateCommitFailures(t *testing.T) {
	bound := func(t *testing.T) FirstAdminBinderFunc {
		return func(context.Context, *TenantInfo) error {
			t.Error("the first admin was bound to a create that did not commit")
			return nil
		}
	}
	t.Run("store error", func(t *testing.T) {
		eachFenceHarness(t, func(t *testing.T, h *fenceHarness) {
			before := h.snapshot(t)
			h.hooks.before = func([]kvstore.KV) error { return errTestStore }
			_, err := h.create(context.Background(), bound(t))
			var storeErr *StoreError
			require.ErrorAs(t, err, &storeErr)
			assert.Equal(t, "put", storeErr.Op)
			require.ErrorIs(t, err, errTestStore)
			assert.Equal(t, before, h.snapshot(t))
		})
	})
	t.Run("tombstone committed meanwhile", func(t *testing.T) {
		eachFenceHarness(t, func(t *testing.T, h *fenceHarness) {
			data, err := json.Marshal(Tombstone{ID: "acme", DeletedAt: time.Now().UTC()})
			require.NoError(t, err)
			h.hooks.before = func([]kvstore.KV) error {
				h.put(t, tombstoneKey("acme"), string(data))
				return nil
			}
			_, err = h.create(context.Background(), bound(t))
			var deleted *TenantDeletedError
			require.ErrorAs(t, err, &deleted)
			assert.Empty(t, h.get(t, MetadataKey("acme")))
			assert.Empty(t, h.get(t, provisionFenceKey("acme")))
		})
	})
	t.Run("undone id is released and created", func(t *testing.T) {
		eachFenceHarness(t, func(t *testing.T, h *fenceHarness) {
			ctx := context.Background()
			_, err := h.svc.CreateTenant(ctx, "acme", "Acme", h.isolation, testFirstAdmin())
			require.NoError(t, err)
			require.NoError(t, h.undo(ctx, "acme"))
			_, err = h.create(ctx, bindNothing)
			require.NoError(t, err)
			assert.Equal(t, StatusActive, h.status(t))
		})
	})
}

func TestProvisionFence_ActivationComparesTheFence(t *testing.T) {
	for name, taken := range map[string]string{
		"taken by another holder": `{"incarnation":"x","holder":"cleanup","claim":"y"}`,
		"gone":                    "",
	} {
		t.Run(name, func(t *testing.T) {
			eachFenceHarness(t, func(t *testing.T, h *fenceHarness) {
				var before map[string]string
				_, err := h.create(context.Background(), func(context.Context, *TenantInfo) error {
					if taken == "" {
						require.NoError(t, h.raw.Delete(context.Background(), provisionFenceKey("acme")))
					} else {
						h.put(t, provisionFenceKey("acme"), taken)
					}
					before = h.snapshot(t)
					return nil
				})
				var superseded *ProvisionSupersededError
				require.ErrorAs(t, err, &superseded)
				assert.Equal(t, "acme", superseded.TenantID)
				var activation *TenantActivationError
				require.ErrorAs(t, err, &activation)
				requireCleanupRefused(t, err)
				assert.Equal(t, before, h.snapshot(t), "a superseded activation changed the store")
				assert.Equal(t, StatusProvisioning, h.status(t))
			})
		})
	}

	// A write of the record alone does not supersede the create: the swap is
	// taken again on what was written.
	t.Run("record changed meanwhile", func(t *testing.T) {
		eachFenceHarness(t, func(t *testing.T, h *fenceHarness) {
			_, err := h.create(context.Background(), func(context.Context, *TenantInfo) error {
				h.hooks.before = func([]kvstore.KV) error {
					h.hooks.before = nil
					var stored TenantInfo
					require.NoError(t, json.Unmarshal([]byte(h.get(t, MetadataKey("acme"))), &stored))
					stored.Name = "Renamed"
					data, err := json.Marshal(stored)
					require.NoError(t, err)
					h.put(t, MetadataKey("acme"), string(data))
					return nil
				}
				return nil
			})
			require.NoError(t, err)
			info, err := h.svc.GetTenant(context.Background(), "acme")
			require.NoError(t, err)
			assert.Equal(t, StatusActive, info.Status)
			assert.Equal(t, "Renamed", info.Name)
			assert.Empty(t, h.get(t, provisionFenceKey("acme")))
		})
	})

	t.Run("fence unreadable after a lost swap", func(t *testing.T) {
		eachFenceHarness(t, func(t *testing.T, h *fenceHarness) {
			_, err := h.create(context.Background(), func(context.Context, *TenantInfo) error {
				h.put(t, provisionFenceKey("acme"), "{}")
				h.hooks.read = func(key string) error {
					if key == provisionFenceKey("acme") {
						return errTestStore
					}
					return nil
				}
				return nil
			})
			require.ErrorIs(t, err, errTestStore)
			assert.Equal(t, StatusProvisioning, h.status(t))
		})
	})

	// The activation landed and its answer was lost. The tenant is active and
	// has no fence; the failed create must not remove it.
	t.Run("answer lost", func(t *testing.T) {
		eachFenceHarness(t, func(t *testing.T, h *fenceHarness) {
			_, err := h.create(context.Background(), func(context.Context, *TenantInfo) error {
				h.hooks.after = func([]kvstore.KV) error { return errTestStore }
				return nil
			})
			require.ErrorIs(t, err, errTestStore)
			requireCleanupRefused(t, err)
			assert.Equal(t, StatusActive, h.status(t))
			assert.Empty(t, h.get(t, provisionFenceKey("acme")))
			assert.Empty(t, h.get(t, tombstoneKey("acme")))
		})
	})
}

func TestProvisionFence_SecondCreateOfTheIdIsRefused(t *testing.T) {
	eachFenceHarness(t, func(t *testing.T, h *fenceHarness) {
		ctx := context.Background()
		second := map[string][]CreateTenantOption{
			"fenced": {WithProvisionFence(), testFirstAdmin()},
			"plain":  {testFirstAdmin()},
		}
		_, err := h.create(ctx, func(context.Context, *TenantInfo) error {
			before := h.snapshot(t)
			for name, opts := range second {
				_, err := h.svc.CreateTenant(ctx, "acme", "Second", h.isolation, opts...)
				var held *ProvisionFenceHeldError
				require.ErrorAs(t, err, &held, name)
				assert.Equal(t, "acme", held.TenantID)
				assert.NotErrorIs(t, err, ErrTenantAlreadyExists, name)
			}
			assert.Equal(t, before, h.snapshot(t), "a refused create changed the store")

			h.hooks.read = func(key string) error {
				if key == provisionFenceKey("acme") {
					return errTestStore
				}
				return nil
			}
			_, err := h.svc.CreateTenant(ctx, "acme", "Second", h.isolation, testFirstAdmin())
			require.ErrorIs(t, err, errTestStore, "an unreadable fence")
			h.hooks.read = nil
			return nil
		})
		require.NoError(t, err)

		// The activated tenant is an ordinary existing one.
		for name, opts := range second {
			_, err := h.svc.CreateTenant(ctx, "acme", "Second", h.isolation, opts...)
			require.ErrorIs(t, err, ErrTenantAlreadyExists, name)
		}
	})

	// The other create commits between this one's checks and its batch.
	t.Run("lost at the commit", func(t *testing.T) {
		eachFenceHarness(t, func(t *testing.T, h *fenceHarness) {
			var before map[string]string
			h.hooks.before = func([]kvstore.KV) error {
				h.put(t, MetadataKey("acme"), `{"id":"acme","status":"provisioning"}`)
				h.put(t, provisionFenceKey("acme"), `{"incarnation":"x","holder":"import","claim":"y"}`)
				before = h.snapshot(t)
				return nil
			}
			_, err := h.create(context.Background(), bindNothing)
			var held *ProvisionFenceHeldError
			require.ErrorAs(t, err, &held)
			assert.Equal(t, before, h.snapshot(t))
		})
	})
}

func TestProvisionFence_RefusedWithoutGuardedBatch(t *testing.T) {
	services := map[string]func(t *testing.T) (TenantServicer, rawStore){
		"standalone": func(t *testing.T) (TenantServicer, rawStore) {
			raw := seal.NewMemoryBackend()
			return undoneService(t, unfencedBackend{raw}, "node-a"), raw
		},
		"kv": func(t *testing.T) (TenantServicer, rawStore) {
			raw := kvstore.NewMemoryKVStore()
			return undoneKVService(t, raw, "node-a", rosterOf("node-a")), raw
		},
		"kv whose batch is not available": func(t *testing.T) (TenantServicer, rawStore) {
			raw := kvstoretest.NewGuardedMemoryStore()
			return undoneKVService(t, noBatchStore{raw}, "node-a", rosterOf("node-a")), raw
		},
	}
	for name, open := range services {
		t.Run(name, func(t *testing.T) {
			svc, raw := open(t)
			h := &fenceHarness{svc: svc, raw: raw, isolation: IsolationPrefix}
			before := h.snapshot(t)
			_, err := h.create(context.Background(), func(context.Context, *TenantInfo) error {
				t.Error("the first admin was bound")
				return nil
			})
			var unavailable *ProvisionFenceUnavailableError
			require.ErrorAs(t, err, &unavailable)
			assert.Equal(t, "acme", unavailable.TenantID)
			assert.Equal(t, before, h.snapshot(t), "a refused create changed the store")
		})
	}
}

// A fence ends with the activation that follows the bind, so a create that
// binds nobody cannot carry one, not even an exempt one.
func TestProvisionFence_NeedsAFirstAdminBinder(t *testing.T) {
	store := seal.NewMemoryBackend()
	_, err := newFencedCreate(store, store.Get, "acme", createTenantConfig{provisionFence: true}, testLogger())
	requireFirstAdminRequired(t, err, "acme")
}

// setUndoGate sets whether the undo feature is active; while it is not,
// UndoCreateTenant is DeleteTenant.
func setUndoGate(svc TenantServicer, gate func() error) {
	svc.(interface{ SetTenantUndoGate(func() error) }).SetTenantUndoGate(gate)
}

func TestUndoCreateTenant_RefusesFencedTenantAndRemovesNothing(t *testing.T) {
	for name, gate := range map[string]func() error{
		"undo active":     undoActive,
		"undo not active": func() error { return errors.New("test: feature not active") },
	} {
		t.Run(name, func(t *testing.T) {
			eachFenceHarness(t, func(t *testing.T, h *fenceHarness) {
				crashBeforeBind(t, h.svc, "acme", h.isolation, WithProvisionFence())
				setUndoGate(h.svc, gate)
				before := h.snapshot(t)
				require.NotEmpty(t, before[provisionFenceKey("acme")])

				requireCleanupRefused(t, h.undo(context.Background(), "acme"))
				assert.Equal(t, before, h.snapshot(t), "a refused undo changed the store")
			})
		})
	}
}

func TestDeleteTenant_RefusesFencedTenant(t *testing.T) {
	eachFenceHarness(t, func(t *testing.T, h *fenceHarness) {
		ctx := context.Background()
		crashBeforeBind(t, h.svc, "acme", h.isolation, WithProvisionFence())
		before := h.snapshot(t)

		requireCleanupRefused(t, h.svc.DeleteTenant(ctx, "acme"))
		requireCleanupRefused(t, h.svc.(provisionGate).ProvisionCleanupRefused(ctx, "acme"))
		assert.Equal(t, before, h.snapshot(t), "a refused delete changed the store")

		// A fence that cannot be read is no licence to delete.
		h.hooks.read = func(key string) error {
			if key == provisionFenceKey("acme") {
				return errTestStore
			}
			return nil
		}
		require.ErrorIs(t, h.svc.DeleteTenant(ctx, "acme"), errTestStore)
		require.ErrorIs(t, h.undo(ctx, "acme"), errTestStore)
		assert.Equal(t, before, h.snapshot(t), "a delete that could not read the fence changed the store")
	})
}

func TestCreateTenant_BindErrorLeavesFencedTenantProvisioning(t *testing.T) {
	errBind := errors.New("test: bind failed")
	for _, cancelled := range []bool{false, true} {
		name := "bind error"
		if cancelled {
			name = "bind error on a cancelled request"
		}
		t.Run(name, func(t *testing.T) {
			eachFenceHarness(t, func(t *testing.T, h *fenceHarness) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				var before map[string]string
				_, err := h.create(ctx, func(context.Context, *TenantInfo) error {
					h.put(t, "t/acme/restored", "data")
					before = h.snapshot(t)
					if cancelled {
						cancel()
					}
					return errBind
				})
				var bindErr *FirstAdminBindError
				require.ErrorAs(t, err, &bindErr)
				require.ErrorIs(t, bindErr.Cause, errBind)
				requireCleanupRefused(t, bindErr.UndoErr)
				assert.Equal(t, before, h.snapshot(t), "the failed create removed something")
				assert.Equal(t, StatusProvisioning, h.status(t))
			})
		})
	}
}

// The platform's init claim is refused after the record committed. A fenced
// create leaves the tenant as it is there too.
func TestCreateTenant_RefusedClaimLeavesFencedTenantProvisioning(t *testing.T) {
	book := &bookDouble{err: errors.New("claim refused")}
	svc, _ := newPlatformService(t, book, &platformSignerDouble{raw: []byte("signed")})
	_, err := svc.CreateTenant(context.Background(), "acme", "Acme", IsolationRaft,
		WithBarrierAutoUnseal(true), WithProvisionFence(), testFirstAdmin())
	require.ErrorIs(t, err, book.err)
	requireCleanupRefused(t, err)

	raw, ok := svc.store.(rawStore)
	require.True(t, ok)
	h := &fenceHarness{svc: svc, raw: raw}
	assert.Equal(t, StatusProvisioning, h.status(t))
	assert.NotEmpty(t, h.get(t, provisionFenceKey("acme")))
	assert.Empty(t, h.get(t, tombstoneKey("acme")))
}

// eachBeatHarness is eachFenceHarness without the raft tenant: its create
// opens a storage engine, whose goroutines do not end with a synctest bubble.
// The beat is the same code for every isolation.
func eachBeatHarness(t *testing.T, fn func(t *testing.T, h *fenceHarness)) {
	t.Helper()
	for _, fx := range fenceHarnesses {
		if fx.name == "raft" {
			continue
		}
		t.Run(fx.name, func(t *testing.T) { fn(t, fx.new(t)) })
	}
}

func TestProvisionFence_BeatAdvancesWhileTheTenantIsFilled(t *testing.T) {
	eachBeatHarness(t, func(t *testing.T, h *fenceHarness) {
		beat := func() string { return h.get(t, provisionBeatKey("acme")) }
		synctest.Test(t, func(t *testing.T) {
			_, err := h.create(context.Background(), func(context.Context, *TenantInfo) error {
				time.Sleep(ProvisionBeatInterval / 2)
				synctest.Wait()
				assert.Empty(t, beat())
				time.Sleep(ProvisionBeatInterval)
				synctest.Wait()
				assert.Equal(t, "1", beat())

				// A beat the store does not answer is skipped, not the last.
				h.hooks.setBefore(func([]kvstore.KV) error { return errTestStore })
				time.Sleep(ProvisionBeatInterval)
				synctest.Wait()
				assert.Equal(t, "1", beat())
				h.hooks.setBefore(nil)
				time.Sleep(ProvisionBeatInterval)
				synctest.Wait()
				assert.Equal(t, "3", beat())
				return nil
			})
			require.NoError(t, err)
			assert.Empty(t, beat(), "the activation left the beat")
			time.Sleep(3 * ProvisionBeatInterval)
			synctest.Wait()
			assert.Empty(t, beat(), "the beat went on after the create returned")
		})
	})

	t.Run("stops when the fence is taken", func(t *testing.T) {
		eachBeatHarness(t, func(t *testing.T, h *fenceHarness) {
			synctest.Test(t, func(t *testing.T) {
				batches := 0
				_, err := h.create(context.Background(), func(context.Context, *TenantInfo) error {
					h.put(t, provisionFenceKey("acme"), "{}")
					h.hooks.setBefore(func([]kvstore.KV) error { batches++; return nil })
					time.Sleep(4*ProvisionBeatInterval + ProvisionBeatInterval/2)
					synctest.Wait()
					assert.Equal(t, 1, batches, "beats tried after the fence was lost")
					assert.Empty(t, h.get(t, provisionBeatKey("acme")))
					return nil
				})
				var superseded *ProvisionSupersededError
				require.ErrorAs(t, err, &superseded)
			})
		})
	})
}

// lateBackend is a LateStore over a storage engine as the metadata store of
// the barrier-backed service, which reads an absent key as
// seal.ErrSecretNotFound where the engine returns nil.
type lateBackend struct{ *kvstoretest.LateStore }

func (s lateBackend) Get(ctx context.Context, key string) ([]byte, error) {
	v, err := s.LateStore.Get(ctx, key)
	if err == nil && v == nil {
		return nil, seal.ErrSecretNotFound
	}
	return v, err
}

// lateKV is a LateStore as a kvstore.KVStore that serves no index.
type lateKV struct{ *kvstoretest.LateStore }

func (s lateKV) RegisterEntityIndexes(string, []kvstore.EntityIndex) error {
	return kvstore.ErrIndexUnsupported
}

func (s lateKV) QueryIndex(context.Context, string, []byte) ([][]byte, error) {
	return nil, kvstore.ErrIndexUnsupported
}

func (s lateKV) ScanIndex(context.Context, string, []byte, []byte) (map[string][][]byte, error) {
	return nil, kvstore.ErrIndexUnsupported
}

func (s lateKV) QueryCompoundIndex(context.Context, string, [][]byte) ([][]byte, error) {
	return nil, kvstore.ErrIndexUnsupported
}

func (s lateKV) ScanCompoundIndex(context.Context, string, [][]byte, []byte, []byte) (map[string][][]byte, error) {
	return nil, kvstore.ErrIndexUnsupported
}

// An activation its caller gave up on is still on its way to the store. No
// cleanup removes the tenant meanwhile, and the activation applies when it
// arrives only if the fence is still the create's.
func TestProvisionFence_LateActivation(t *testing.T) {
	services := map[string]func(t *testing.T, late *kvstoretest.LateStore) TenantServicer{
		"standalone": func(t *testing.T, late *kvstoretest.LateStore) TenantServicer {
			return undoneService(t, lateBackend{late}, "node-a")
		},
		"kv": func(t *testing.T, late *kvstoretest.LateStore) TenantServicer {
			return undoneKVService(t, lateKV{LateStore: late}, "node-a", rosterOf("node-a"))
		},
	}
	for name, open := range services {
		for _, taken := range []bool{false, true} {
			sub := name + "/fence unchanged"
			if taken {
				sub = name + "/fence taken"
			}
			t.Run(sub, func(t *testing.T) {
				engine, err := pebblestore.New(pebblestore.DefaultConfig(t.TempDir()))
				require.NoError(t, err)
				t.Cleanup(func() { _ = engine.Close() })
				inner, ok := seal.NewStorageAdapter(engine).(*seal.StorageAdapter)
				require.True(t, ok)
				late := kvstoretest.NewLateStore(inner)
				h := &fenceHarness{svc: open(t, late), raw: inner, isolation: IsolationPrefix}

				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				_, err = h.create(ctx, func(context.Context, *TenantInfo) error {
					held := late.Hold()
					go func() {
						<-held
						cancel()
					}()
					return nil
				})
				require.ErrorIs(t, err, context.Canceled)
				requireCleanupRefused(t, err)

				requireCleanupRefused(t, h.undo(context.Background(), "acme"))
				requireCleanupRefused(t, h.svc.DeleteTenant(context.Background(), "acme"))
				assert.Equal(t, StatusProvisioning, h.status(t))

				if taken {
					h.put(t, provisionFenceKey("acme"), `{"incarnation":"x","holder":"cleanup","claim":"y"}`)
				}
				before := h.snapshot(t)
				assert.Equal(t, []kvstoretest.LateOutcome{{Applied: !taken}}, late.Release())
				if taken {
					assert.Equal(t, before, h.snapshot(t), "a superseded activation landed")
					return
				}
				assert.Equal(t, StatusActive, h.status(t))
				assert.Empty(t, h.get(t, provisionFenceKey("acme")))
			})
		}
	}
}

// takeOver takes the fence of "acme" over from the judged bytes, through the
// store the service under test uses.
func (h *fenceHarness) takeOver(t *testing.T, judged string) (string, error) {
	t.Helper()
	store, read := h.store(t)
	claim, err := takeOverProvision(context.Background(), store, read, "acme", []byte(judged))
	return string(claim), err
}

// store is the metadata store of the service under test.
func (h *fenceHarness) store(t *testing.T) (any, tombstoneReader) {
	t.Helper()
	switch svc := h.svc.(type) {
	case *TenantService:
		return svc.store, svc.store.Get
	case *kvTenantService:
		return svc.store, svc.store.Get
	}
	t.Fatalf("no metadata store in %T", h.svc)
	return nil, nil
}

// requireClaim asserts that claim is stored and is a cleanup's, of the same
// create as the fence it was taken from.
func (h *fenceHarness) requireClaim(t *testing.T, claim, taken string) {
	t.Helper()
	require.Equal(t, claim, h.get(t, provisionFenceKey("acme")))
	var before, after provisionFence
	require.NoError(t, json.Unmarshal([]byte(taken), &before))
	require.NoError(t, json.Unmarshal([]byte(claim), &after))
	assert.Equal(t, provisionHolderCleanup, after.Holder)
	assert.Equal(t, before.Incarnation, after.Incarnation)
	assert.NotEmpty(t, after.Claim)
	assert.NotEqual(t, before.Claim, after.Claim)
}

func requireProvisionSuperseded(t *testing.T, err error) {
	t.Helper()
	var superseded *ProvisionSupersededError
	require.ErrorAs(t, err, &superseded)
	assert.Equal(t, "acme", superseded.TenantID)
}

// An activation and a takeover compare the same bytes of the fence, so
// exactly one of them commits, whichever comes first.
func TestProvisionFence_ActivationAndTakeoverExclude(t *testing.T) {
	t.Run("takeover first", func(t *testing.T) {
		eachFenceHarness(t, func(t *testing.T, h *fenceHarness) {
			var before map[string]string
			_, err := h.create(context.Background(), func(context.Context, *TenantInfo) error {
				judged := h.get(t, provisionFenceKey("acme"))
				claim, err := h.takeOver(t, judged)
				require.NoError(t, err)
				h.requireClaim(t, claim, judged)
				before = h.snapshot(t)
				return nil
			})
			requireProvisionSuperseded(t, err)
			requireCleanupRefused(t, err)
			assert.Equal(t, before, h.snapshot(t), "a superseded create wrote")
			assert.Equal(t, StatusProvisioning, h.status(t))
		})
	})

	t.Run("activation first", func(t *testing.T) {
		eachFenceHarness(t, func(t *testing.T, h *fenceHarness) {
			var judged string
			_, err := h.create(context.Background(), func(context.Context, *TenantInfo) error {
				judged = h.get(t, provisionFenceKey("acme"))
				return nil
			})
			require.NoError(t, err)
			before := h.snapshot(t)
			_, err = h.takeOver(t, judged)
			requireProvisionSuperseded(t, err)
			assert.Equal(t, before, h.snapshot(t), "a takeover of a finished create wrote")
			assert.Equal(t, StatusActive, h.status(t))
		})
	})

	t.Run("at the same time", func(t *testing.T) {
		for _, fx := range fenceHarnesses {
			t.Run(fx.name, func(t *testing.T) {
				for range 10 {
					h := fx.new(t)
					var judged, claim string
					var takeErr error
					var taker sync.WaitGroup
					_, err := h.create(context.Background(), func(context.Context, *TenantInfo) error {
						judged = h.get(t, provisionFenceKey("acme"))
						// Neither batch is committed before both are at the store.
						var both sync.WaitGroup
						both.Add(2)
						var arrived atomic.Int32
						h.hooks.setBefore(func(writes []kvstore.KV) error {
							if writesKey(writes, provisionFenceKey("acme")) && arrived.Add(1) <= 2 {
								both.Done()
								both.Wait()
							}
							return nil
						})
						taker.Go(func() { claim, takeErr = h.takeOver(t, judged) })
						return nil
					})
					taker.Wait()
					if err == nil {
						requireProvisionSuperseded(t, takeErr)
						assert.Equal(t, StatusActive, h.status(t))
						assert.Empty(t, h.get(t, provisionFenceKey("acme")))
						continue
					}
					requireProvisionSuperseded(t, err)
					require.NoError(t, takeErr)
					h.requireClaim(t, claim, judged)
					assert.Equal(t, StatusProvisioning, h.status(t))
				}
			})
		}
	})
}

func TestProvisionFence_TakeoverFromStaleBytesIsRefused(t *testing.T) {
	t.Run("judged before another takeover", func(t *testing.T) {
		eachFenceHarness(t, func(t *testing.T, h *fenceHarness) {
			crashBeforeBind(t, h.svc, "acme", h.isolation, WithProvisionFence())
			imported := h.get(t, provisionFenceKey("acme"))
			first, err := h.takeOver(t, imported)
			require.NoError(t, err)
			h.requireClaim(t, first, imported)

			before := h.snapshot(t)
			_, err = h.takeOver(t, imported)
			requireProvisionSuperseded(t, err)
			assert.Equal(t, before, h.snapshot(t))

			// A cleanup takes over from another cleanup the same way.
			second, err := h.takeOver(t, first)
			require.NoError(t, err)
			h.requireClaim(t, second, first)
			_, err = h.takeOver(t, first)
			requireProvisionSuperseded(t, err)
			h.requireClaim(t, second, first)
		})
	})

	t.Run("arriving after another takeover", func(t *testing.T) {
		engine, err := pebblestore.New(pebblestore.DefaultConfig(t.TempDir()))
		require.NoError(t, err)
		t.Cleanup(func() { _ = engine.Close() })
		inner, ok := seal.NewStorageAdapter(engine).(*seal.StorageAdapter)
		require.True(t, ok)
		late := kvstoretest.NewLateStore(inner)
		h := &fenceHarness{svc: undoneService(t, lateBackend{late}, "node-a"), raw: inner, isolation: IsolationPrefix}
		crashBeforeBind(t, h.svc, "acme", h.isolation, WithProvisionFence())
		judged := h.get(t, provisionFenceKey("acme"))

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		held := late.Hold()
		go func() {
			<-held
			cancel()
		}()
		store := lateBackend{late}
		_, err = takeOverProvision(ctx, store, store.Get, "acme", []byte(judged))
		require.ErrorIs(t, err, context.Canceled)

		successor := lateBackend{kvstoretest.NewLateStore(inner)}
		claim, err := takeOverProvision(context.Background(), successor, successor.Get, "acme", []byte(judged))
		require.NoError(t, err)
		assert.Equal(t, []kvstoretest.LateOutcome{{Applied: false}}, late.Release())
		h.requireClaim(t, string(claim), judged)
	})
}

func TestProvisionFence_TakeoverComparesTheRecord(t *testing.T) {
	setup := func(t *testing.T, h *fenceHarness) string {
		crashBeforeBind(t, h.svc, "acme", h.isolation, WithProvisionFence())
		return h.get(t, provisionFenceKey("acme"))
	}

	t.Run("changed once", func(t *testing.T) {
		eachFenceHarness(t, func(t *testing.T, h *fenceHarness) {
			judged := setup(t, h)
			tries := 0
			h.hooks.before = func([]kvstore.KV) error {
				if tries++; tries == 1 {
					h.put(t, MetadataKey("acme"), h.get(t, MetadataKey("acme"))+" ")
				}
				return nil
			}
			claim, err := h.takeOver(t, judged)
			require.NoError(t, err)
			assert.Equal(t, 2, tries)
			h.requireClaim(t, claim, judged)
		})
	})

	t.Run("changed every time", func(t *testing.T) {
		eachFenceHarness(t, func(t *testing.T, h *fenceHarness) {
			judged := setup(t, h)
			h.hooks.before = func([]kvstore.KV) error {
				h.put(t, MetadataKey("acme"), h.get(t, MetadataKey("acme"))+" ")
				return nil
			}
			_, err := h.takeOver(t, judged)
			var concurrent *ConcurrentUpdateError
			require.ErrorAs(t, err, &concurrent)
			assert.Equal(t, judged, h.get(t, provisionFenceKey("acme")))
		})
	})

	t.Run("absent", func(t *testing.T) {
		eachFenceHarness(t, func(t *testing.T, h *fenceHarness) {
			judged := setup(t, h)
			require.NoError(t, h.raw.Delete(context.Background(), MetadataKey("acme")))
			claim, err := h.takeOver(t, judged)
			require.NoError(t, err)
			h.requireClaim(t, claim, judged)
			assert.Empty(t, h.get(t, MetadataKey("acme")))
		})
	})
}

func TestProvisionFence_TakeoverThatCannotCompareIsRefused(t *testing.T) {
	const fence = `{"incarnation":"i","holder":"import","claim":"1"}`
	ctx := context.Background()
	backend, kv := seal.NewMemoryBackend(), kvstoretest.NewGuardedMemoryStore()
	for name, c := range map[string]struct {
		raw   rawStore
		store any
	}{
		"no batch":            {backend, unfencedBackend{backend}},
		"batch not available": {kv, noBatchStore{kv}},
	} {
		t.Run(name, func(t *testing.T) {
			h := &fenceHarness{raw: c.raw}
			h.put(t, provisionFenceKey("acme"), fence)
			before := h.snapshot(t)
			_, err := takeOverProvision(ctx, c.store, c.raw.Get, "acme", []byte(fence))
			var unavailable *ProvisionFenceUnavailableError
			require.ErrorAs(t, err, &unavailable)
			assert.Equal(t, "acme", unavailable.TenantID)
			assert.Equal(t, before, h.snapshot(t))
		})
	}
}

func TestProvisionFence_FailedTakeoverChangesNothing(t *testing.T) {
	eachFenceHarness(t, func(t *testing.T, h *fenceHarness) {
		crashBeforeBind(t, h.svc, "acme", h.isolation, WithProvisionFence())
		judged := h.get(t, provisionFenceKey("acme"))
		before := h.snapshot(t)
		var store *StoreError

		_, err := h.takeOver(t, "not a fence")
		require.ErrorAs(t, err, &store)

		h.hooks.read = func(string) error { return errTestStore }
		_, err = h.takeOver(t, judged)
		require.ErrorIs(t, err, errTestStore)
		h.hooks.read = nil

		h.hooks.before = func([]kvstore.KV) error { return errTestStore }
		_, err = h.takeOver(t, judged)
		require.ErrorAs(t, err, &store)
		require.ErrorIs(t, err, errTestStore)
		h.hooks.before = nil
		assert.Equal(t, before, h.snapshot(t))
	})
}

// stamperFunc is a ProvisionStamper.
type stamperFunc func(ctx context.Context, tenantID string, fence []byte, held func(context.Context) error) error

func (f stamperFunc) Stamp(ctx context.Context, tenantID string, fence []byte, held func(context.Context) error) error {
	return f(ctx, tenantID, fence, held)
}

// The question whether a cleanup is refused takes the fence over for the
// cleanup that asks it with its stamper, and only for that one.
func TestProvisionCleanupRefused_ClaimsForACleanup(t *testing.T) {
	ask := func(h *fenceHarness, stamper ProvisionStamper) error {
		ctx := context.Background()
		if stamper != nil {
			ctx = context.WithValue(ctx, (*ProvisionStamper)(nil), stamper)
		}
		return h.svc.(interface {
			ProvisionCleanupRefused(ctx context.Context, tenantID string) error
		}).ProvisionCleanupRefused(ctx, "acme")
	}
	eachFenceHarness(t, func(t *testing.T, h *fenceHarness) {
		unasked := stamperFunc(func(context.Context, string, []byte, func(context.Context) error) error {
			t.Error("a tenant without a claim was stamped")
			return nil
		})
		require.NoError(t, ask(h, unasked), "no tenant")

		crashBeforeBind(t, h.svc, "acme", h.isolation, WithProvisionFence())
		imported := h.get(t, provisionFenceKey("acme"))
		before := h.snapshot(t)
		requireCleanupRefused(t, ask(h, nil))
		assert.Equal(t, before, h.snapshot(t), "a question took the fence")

		h.hooks.read = func(string) error { return errTestStore }
		require.ErrorIs(t, ask(h, unasked), errTestStore)
		h.hooks.read = nil
		h.hooks.before = func([]kvstore.KV) error { return errTestStore }
		require.ErrorIs(t, ask(h, unasked), errTestStore)
		h.hooks.before = nil
		assert.Equal(t, before, h.snapshot(t))

		var stamped string
		requireCleanupRefused(t, ask(h, stamperFunc(func(ctx context.Context, tenantID string, fence []byte, held func(context.Context) error) error {
			assert.Equal(t, "acme", tenantID)
			stamped = string(fence)
			require.NoError(t, held(ctx))
			h.hooks.read = func(string) error { return errTestStore }
			require.ErrorIs(t, held(ctx), errTestStore)
			h.hooks.read = nil
			return nil
		})))
		h.requireClaim(t, stamped, imported)
		before[provisionFenceKey("acme")] = stamped
		assert.Equal(t, before, h.snapshot(t), "a claim changed more than the fence")

		// A second cleanup takes over while the first stamps.
		requireProvisionSuperseded(t, ask(h, stamperFunc(func(ctx context.Context, _ string, fence []byte, held func(context.Context) error) error {
			_, err := h.takeOver(t, string(fence))
			require.NoError(t, err)
			return held(ctx)
		})))

		require.ErrorIs(t, ask(h, stamperFunc(func(context.Context, string, []byte, func(context.Context) error) error {
			return errTestStore
		})), errTestStore)
		assert.Equal(t, StatusProvisioning, h.status(t))
	})
}

func TestProvisionFence_ErrorsNameTheirSubject(t *testing.T) {
	for _, err := range []error{
		&ProvisionFenceHeldError{TenantID: "acme"},
		&ProvisionFenceUnavailableError{TenantID: "acme"},
		&ProvisionSupersededError{TenantID: "acme"},
		&ProvisionCleanupRefusedError{TenantID: "acme"},
		&ImportTargetNotEmptyError{TenantID: "acme", Databases: []string{"orders", "stock"}},
	} {
		assert.Contains(t, err.Error(), `"acme"`)
	}
	assert.Contains(t, (&ImportTargetNotEmptyError{TenantID: "acme", Databases: []string{"orders", "stock"}}).Error(), "orders, stock")
}
