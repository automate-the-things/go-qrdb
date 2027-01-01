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
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	pebblestore "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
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
	{"raft", newRaftFenceHarness},
	{"kv", func(t *testing.T) *fenceHarness {
		raw, hooks := kvstoretest.NewGuardedMemoryStore(), &storeHooks{}
		svc := undoneKVService(t, hookedKV{raw, hooks}, "node-a", rosterOf("node-a"))
		return &fenceHarness{svc: svc, raw: raw, hooks: hooks, isolation: IsolationPrefix}
	}},
}

// newRaftFenceHarness is the barrier-backed service with raft tenants.
func newRaftFenceHarness(t *testing.T) *fenceHarness {
	t.Helper()
	svc, _ := newRaftService(t)
	raw, ok := svc.store.(*seal.MemoryBackend)
	require.True(t, ok)
	hooks := &storeHooks{}
	svc.store = hookedBackend{raw, hooks}
	WithTenantUndoGate(undoActive)(svc)
	WithNodeID("node-a")(svc)
	WithUndoCleanupRoster(rosterOf("node-a"))(svc)
	return &fenceHarness{svc: svc, raw: raw, hooks: hooks, isolation: IsolationRaft}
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

// A held create ends suspended under a fence as it does without one: its
// record goes from provisioning to suspended in one batch, which deletes the
// fence, and no write publishes it active.
func TestProvisionFence_HeldCreateEndsSuspended(t *testing.T) {
	key := MetadataKey("acme")
	eachFenceHarness(t, func(t *testing.T, h *fenceHarness) {
		var statuses []Status
		last := ""
		h.hooks.before = func(writes []kvstore.KV) error {
			if writesKey(writes, key) {
				assert.Equal(t, last, h.get(t, key), "the record was written outside the batches")
				if len(statuses) == 1 {
					assert.NotEmpty(t, h.get(t, provisionFenceKey("acme")), "the fence was gone before the batch that ended the create")
				}
			}
			return nil
		}
		h.hooks.after = func(writes []kvstore.KV) error {
			for _, w := range writes {
				if w.Key != key {
					continue
				}
				var info TenantInfo
				require.NoError(t, json.Unmarshal(w.Value, &info))
				statuses = append(statuses, info.Status)
				last = string(w.Value)
			}
			if len(statuses) == 2 {
				assert.Empty(t, h.get(t, provisionFenceKey("acme")), "the batch that ended the create left the fence")
			}
			return nil
		}
		info, err := h.svc.CreateTenant(context.Background(), "acme", "Acme", h.isolation,
			WithProvisionFence(), WithCreateSuspended(), WithFirstAdmin(FirstAdminBinderFunc(bindNothing)))
		require.NoError(t, err)
		assert.Equal(t, []Status{StatusProvisioning, StatusSuspended}, statuses, "the statuses the create wrote")
		assert.Equal(t, last, h.get(t, key), "the record was written outside the batches")
		assert.Equal(t, StatusSuspended, info.Status)
		assert.Equal(t, StatusSuspended, h.status(t))
		assert.Empty(t, h.get(t, provisionFenceKey("acme")), "the end of the held create left the fence")
	})
}

// A caller learns that a cleanup was refused from the error of the call it
// made: the services have no method beside it that answers the same question.
func TestProvisionFence_NoSeparateCleanupQuestion(t *testing.T) {
	eachFenceHarness(t, func(t *testing.T, h *fenceHarness) {
		_, ok := h.svc.(interface {
			ProvisionCleanupRefused(ctx context.Context, tenantID string) error
		})
		assert.False(t, ok, "%T has a method ProvisionCleanupRefused", h.svc)
	})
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

	// The other create commits between this one's check of the record and its
	// barrier registration, which then finds the id taken.
	for _, isolation := range []IsolationType{IsolationBarrier, IsolationVolume, IsolationRaft} {
		t.Run("lost at the registration/"+string(isolation), func(t *testing.T) {
			ctx := context.Background()
			h := newRaftFenceHarness(t)
			h.isolation = isolation
			svc, ok := h.svc.(*TenantService)
			require.True(t, ok)
			ents := raftEntitlements()
			ents.AllowedIsolationModes = append(ents.AllowedIsolationModes, quota.IsolationModeVolume)
			ents.AllowVolumeStorage = true
			WithDefaultEntitlements(ents)(svc)
			_, err := h.create(ctx, func(context.Context, *TenantInfo) error {
				before := h.snapshot(t)
				h.hooks.read = func(key string) error {
					if key != MetadataKey("acme") {
						return nil
					}
					h.hooks.read = nil
					return seal.ErrSecretNotFound
				}
				_, err := h.svc.CreateTenant(ctx, "acme", "Second", isolation, testFirstAdmin())
				var held *ProvisionFenceHeldError
				require.ErrorAs(t, err, &held)
				assert.Equal(t, "acme", held.TenantID)
				assert.Equal(t, before, h.snapshot(t), "a refused create changed the store")
				return nil
			})
			require.NoError(t, err)
			assert.Equal(t, StatusActive, h.status(t))
		})
	}
}

// A create that names another volume pool than the tenant it lost the id to
// is refused for the fence that tenant carries, and for the pool when it
// carries none.
func TestProvisionFence_SecondCreateNamingAnotherPool(t *testing.T) {
	for _, isolation := range []IsolationType{IsolationVolume, IsolationRaft} {
		for _, fenced := range []bool{true, false} {
			name := string(isolation) + "/fenced"
			if !fenced {
				name = string(isolation) + "/not fenced"
			}
			t.Run(name, func(t *testing.T) {
				ctx := context.Background()
				h := newRaftFenceHarness(t)
				svc, ok := h.svc.(*TenantService)
				require.True(t, ok)
				ents := raftEntitlements()
				ents.AllowedIsolationModes = append(ents.AllowedIsolationModes, quota.IsolationModeVolume)
				ents.AllowVolumeStorage = true
				ents.AllowedVolumePools = append(ents.AllowedVolumePools, "other")
				WithDefaultEntitlements(ents)(svc)
				binder := FirstAdminBinderFunc(func(context.Context, *TenantInfo) error {
					before := h.snapshot(t)
					h.hooks.read = func(key string) error {
						if key != MetadataKey("acme") {
							return nil
						}
						h.hooks.read = nil
						return seal.ErrSecretNotFound
					}
					_, err := svc.CreateTenant(ctx, "acme", "Second", isolation, WithVolumePool("other"), testFirstAdmin())
					if fenced {
						var held *ProvisionFenceHeldError
						require.ErrorAs(t, err, &held)
						assert.Equal(t, "acme", held.TenantID)
					} else {
						var reserve *VolumePoolReserveError
						var assigned *volume.TenantAlreadyAssignedError
						require.ErrorAs(t, err, &reserve)
						require.ErrorAs(t, err, &assigned)
						assert.Equal(t, "other", assigned.RequestedPool)
					}
					assert.Equal(t, before, h.snapshot(t), "a refused create changed the store")
					return nil
				})
				opts := []CreateTenantOption{WithFirstAdmin(binder)}
				if fenced {
					opts = append(opts, WithProvisionFence())
				}
				_, err := svc.CreateTenant(ctx, "acme", "Acme", isolation, opts...)
				require.NoError(t, err)
				assert.Equal(t, StatusActive, h.status(t))
			})
		}
	}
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

// A fenced create keeps what its binder bound, when the binder failed and
// when the activation did.
func TestCreateTenant_FencedCreateKeepsTheFirstAdmin(t *testing.T) {
	errBind := errors.New("test: bind failed")
	for name, bindErr := range map[string]error{"bind fails": errBind, "activation fails": nil} {
		t.Run(name, func(t *testing.T) {
			eachFenceHarness(t, func(t *testing.T, h *fenceHarness) {
				want := errBind
				if bindErr == nil {
					want = errTestStore
					batches := 0
					h.hooks.before = func([]kvstore.KV) error {
						if batches++; batches > 1 {
							return errTestStore
						}
						return nil
					}
				}
				binder := &undoingBinder{bindErr: bindErr, undo: func(context.Context) {
					t.Error("a fenced create undid its first admin")
				}}
				_, err := h.svc.CreateTenant(context.Background(), "acme", "Acme", h.isolation, WithProvisionFence(), WithFirstAdmin(binder))
				require.ErrorIs(t, err, want)
				requireCleanupRefused(t, err)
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
