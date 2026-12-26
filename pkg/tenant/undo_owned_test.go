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
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

const (
	undoOwner    = "seed-1"
	undoRecord   = metadataPrefix + "acme"
	foreignOwner = "seed-2"
)

// recordHooks runs afterRead when a read of acme's record returned, with the
// number of that read, and afterTomb when a write created its tombstone.
type recordHooks struct {
	reads     int
	afterRead func(n int)
	afterTomb func()
	getErr    error
}

func (h *recordHooks) read(key string) error {
	if key != undoRecord {
		return nil
	}
	if h.getErr != nil {
		return h.getErr
	}
	h.reads++
	if h.afterRead != nil {
		h.afterRead(h.reads)
	}
	return nil
}

func (h *recordHooks) created(key string) {
	if key == tombstoneKey("acme") && h.afterTomb != nil {
		h.afterTomb()
	}
}

type hookedSealStore struct {
	*seal.MemoryBackend
	*recordHooks
}

func (s *hookedSealStore) Get(ctx context.Context, key string) ([]byte, error) {
	data, err := s.MemoryBackend.Get(ctx, key)
	if herr := s.read(key); herr != nil {
		return nil, herr
	}
	return data, err
}

// hookedKVStore has no atomic batch, as the seal-disabled node's store has
// none.
type hookedKVStore struct {
	*kvstore.MemoryKVStore
	*recordHooks
}

func (s *hookedKVStore) Get(ctx context.Context, key string) ([]byte, error) {
	data, err := s.MemoryKVStore.Get(ctx, key)
	if herr := s.read(key); herr != nil {
		return nil, herr
	}
	return data, err
}

func (s *hookedKVStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	ok, err := s.MemoryKVStore.PutIfAbsent(ctx, key, value)
	s.created(key)
	return ok, err
}

type hookedBatchStore struct {
	*kvstoretest.GuardedMemoryStore
	*recordHooks
}

func (s *hookedBatchStore) Get(ctx context.Context, key string) ([]byte, error) {
	data, err := s.GuardedMemoryStore.Get(ctx, key)
	if herr := s.read(key); herr != nil {
		return nil, herr
	}
	return data, err
}

type ownedUndoer interface {
	TenantServicer
	UndoOwnedCreate(ctx context.Context, tenantID, owner string) error
}

// ownedUndoFixture is one tenant service holding acme, created under
// undoOwner. raw is its store without the hooks.
type ownedUndoFixture struct {
	svc   ownedUndoer
	raw   undoStore
	hooks *recordHooks
	// reclaimed counts the keyspace reclamations.
	reclaimed int
}

// eachOwnedUndo runs fn over both tenant services, the seal-disabled one with
// and without the atomic batch, with the tenant-undo feature on and off.
func eachOwnedUndo(t *testing.T, fn func(t *testing.T, f *ownedUndoFixture, active bool)) {
	for _, active := range []bool{true, false} {
		for _, kind := range []string{"seal", "kv", "kv with a batch"} {
			name := kind + ", undo active"
			if !active {
				name = kind + ", undo inactive"
			}
			t.Run(name, func(t *testing.T) {
				f := newOwnedUndoFixture(t, kind, active)
				_, err := f.svc.CreateTenant(context.Background(), "acme", "Acme", IsolationPrefix,
					testFirstAdmin(), WithCreateOwner(undoOwner))
				require.NoError(t, err)
				f.hooks.reads = 0
				fn(t, f, active)
			})
		}
	}
}

func newOwnedUndoFixture(t *testing.T, kind string, active bool) *ownedUndoFixture {
	t.Helper()
	f := &ownedUndoFixture{hooks: &recordHooks{}}
	reclaimer := &hookReclaimer{during: func() { f.reclaimed++ }}
	gate := undoActive
	if !active {
		gate = func() error { return ErrTenantNotFound }
	}
	if kind == "seal" {
		inner := seal.NewMemoryBackend()
		svc := undoneService(t, &hookedSealStore{inner, f.hooks}, "node-a")
		WithTenantUndoGate(gate)(svc)
		WithUndoCleanupRoster(rosterOf("node-a"))(svc)
		svc.SetKeyspaceReclaimer(reclaimer)
		f.svc, f.raw = svc, inner
		return f
	}
	var store kvstore.KVStore
	if kind == "kv" {
		inner := kvstore.NewMemoryKVStore()
		store, f.raw = &hookedKVStore{inner, f.hooks}, inner
	} else {
		inner := kvstoretest.NewGuardedMemoryStore()
		store, f.raw = &hookedBatchStore{inner, f.hooks}, inner
	}
	svc, ok := undoneKVService(t, store, "node-a", rosterOf("node-a")).(*kvTenantService)
	require.True(t, ok)
	svc.SetTenantUndoGate(gate)
	svc.SetKeyspaceReclaimer(reclaimer)
	f.svc = svc
	return f
}

func (f *ownedUndoFixture) get(t *testing.T, key string) []byte {
	t.Helper()
	data, err := readRaw(context.Background(), f.raw, "get", key)
	require.NoError(t, err)
	return data
}

// foreignRecord is another caller's acme, created under owner.
func foreignRecord(t *testing.T, owner string) []byte {
	t.Helper()
	data, err := encodeRecord(&TenantInfo{ID: "acme", Name: "Other", IsolationType: IsolationPrefix,
		Status: StatusActive, CreatedAt: time.Now().UTC()}, owner)
	require.NoError(t, err)
	return data
}

// requireUntouched checks that acme's record is still want, that nothing
// fences its id and that nothing of it was reclaimed.
func (f *ownedUndoFixture) requireUntouched(t *testing.T, want []byte) {
	t.Helper()
	assert.True(t, bytes.Equal(want, f.get(t, undoRecord)), "the tenant's record changed")
	assert.Nil(t, f.get(t, tombstoneKey("acme")), "a tombstone stands beside the tenant")
	assert.Zero(t, f.reclaimed, "the tenant's keyspace was reclaimed")
}

func TestUndoOwnedCreate_UndoesItsOwnTenant(t *testing.T) {
	eachOwnedUndo(t, func(t *testing.T, f *ownedUndoFixture, active bool) {
		require.NoError(t, f.svc.UndoOwnedCreate(context.Background(), "acme", undoOwner))
		assert.Nil(t, f.get(t, undoRecord))
		assert.Equal(t, 1, f.reclaimed)
		assert.Equal(t, active, mustReadTombstone(t, f.raw.Get, "acme").Undone())
	})
}

func TestUndoOwnedCreate_LeavesAnotherOwnersTenant(t *testing.T) {
	for _, owner := range []string{"", foreignOwner} {
		eachOwnedUndo(t, func(t *testing.T, f *ownedUndoFixture, _ bool) {
			foreign := foreignRecord(t, owner)
			require.NoError(t, f.raw.Put(context.Background(), undoRecord, foreign))
			require.ErrorIs(t, f.svc.UndoOwnedCreate(context.Background(), "acme", undoOwner), ErrTenantNotFound)
			f.requireUntouched(t, foreign)
		})
	}
}

// Another caller's tenant committed at any point between the undo's owner
// check and its fence survives it.
func TestUndoOwnedCreate_LeavesATenantCreatedAfterTheOwnerCheck(t *testing.T) {
	replaceAfter := map[string]func(f *ownedUndoFixture, replace func()){
		"after the first read": func(f *ownedUndoFixture, replace func()) {
			f.hooks.afterRead = func(n int) {
				if n == 1 {
					replace()
				}
			}
		},
		"after the fence's read": func(f *ownedUndoFixture, replace func()) {
			f.hooks.afterRead = func(n int) {
				if n == 2 {
					replace()
				}
			}
		},
	}
	for name, arrange := range replaceAfter {
		t.Run(name, func(t *testing.T) {
			eachOwnedUndo(t, func(t *testing.T, f *ownedUndoFixture, _ bool) {
				foreign := foreignRecord(t, foreignOwner)
				replaced := false
				arrange(f, func() {
					replaced = true
					require.NoError(t, f.raw.Put(context.Background(), undoRecord, foreign))
				})
				require.ErrorIs(t, f.svc.UndoOwnedCreate(context.Background(), "acme", undoOwner), ErrTenantNotFound)
				require.True(t, replaced, "the tenant was never replaced")
				f.requireUntouched(t, foreign)
			})
		})
	}
}

// Without the batch the tombstone is written before the record is removed; a
// tenant committed between the two still survives, and its id is not fenced.
func TestUndoOwnedCreate_StepwiseWithdrawsItsTombstone(t *testing.T) {
	for _, active := range []bool{true, false} {
		f := newOwnedUndoFixture(t, "kv", active)
		ctx := context.Background()
		_, err := f.svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, testFirstAdmin(), WithCreateOwner(undoOwner))
		require.NoError(t, err)
		foreign := foreignRecord(t, "")
		replaced := false
		f.hooks.afterTomb = func() {
			replaced = true
			require.NoError(t, f.raw.Put(ctx, undoRecord, foreign))
		}
		require.ErrorIs(t, f.svc.UndoOwnedCreate(ctx, "acme", undoOwner), ErrTenantNotFound)
		require.True(t, replaced)
		f.requireUntouched(t, foreign)
	}
}

// The seed's own record rewritten during the undo is read again and undone.
func TestUndoOwnedCreate_UndoesItsTenantRewrittenMeanwhile(t *testing.T) {
	eachOwnedUndo(t, func(t *testing.T, f *ownedUndoFixture, _ bool) {
		f.hooks.afterRead = func(n int) {
			if n == 2 {
				require.NoError(t, f.raw.Put(context.Background(), undoRecord, foreignRecord(t, undoOwner)))
			}
		}
		require.NoError(t, f.svc.UndoOwnedCreate(context.Background(), "acme", undoOwner))
		assert.Nil(t, f.get(t, undoRecord))
		assert.Equal(t, 1, f.reclaimed)
	})
}

func TestUndoOwnedCreate_AbsentRecord(t *testing.T) {
	ctx := context.Background()
	t.Run("nothing fences the id", func(t *testing.T) {
		eachOwnedUndo(t, func(t *testing.T, f *ownedUndoFixture, _ bool) {
			require.NoError(t, f.raw.Delete(ctx, undoRecord))
			require.ErrorIs(t, f.svc.UndoOwnedCreate(ctx, "acme", undoOwner), ErrTenantNotFound)
			f.requireUntouched(t, nil)
		})
	})
	t.Run("removed during the undo with nothing fencing the id", func(t *testing.T) {
		eachOwnedUndo(t, func(t *testing.T, f *ownedUndoFixture, _ bool) {
			f.hooks.afterRead = func(n int) {
				if n == 1 {
					require.NoError(t, f.raw.Delete(ctx, undoRecord))
				}
			}
			require.ErrorIs(t, f.svc.UndoOwnedCreate(ctx, "acme", undoOwner), ErrTenantNotFound)
			f.requireUntouched(t, nil)
		})
	})
	t.Run("an undo that stopped after its fence is finished", func(t *testing.T) {
		eachOwnedUndo(t, func(t *testing.T, f *ownedUndoFixture, active bool) {
			mint := newTombstone
			if active {
				mint = newUndoneTombstone
			}
			require.NoError(t, putTombstone(ctx, f.raw, "acme", mint(&TenantInfo{ID: "acme"}, time.Now().UTC())))
			require.NoError(t, f.raw.Delete(ctx, undoRecord))
			require.NoError(t, f.svc.UndoOwnedCreate(ctx, "acme", undoOwner))
			assert.Equal(t, 1, f.reclaimed)
			if active {
				assert.True(t, mustReadTombstone(t, f.raw.Get, "acme").TornDown)
			}
		})
	})
}

func TestUndoOwnedCreate_FailedOwnerReadRemovesNothing(t *testing.T) {
	eachOwnedUndo(t, func(t *testing.T, f *ownedUndoFixture, _ bool) {
		before := f.get(t, undoRecord)
		f.hooks.getErr = errStoreFault
		require.ErrorIs(t, f.svc.UndoOwnedCreate(context.Background(), "acme", undoOwner), errStoreFault)
		f.requireUntouched(t, before)
	})
}

func TestUndoOwnedCreate_RefusesAnEmptyOwner(t *testing.T) {
	eachOwnedUndo(t, func(t *testing.T, f *ownedUndoFixture, _ bool) {
		unmarked := foreignRecord(t, "")
		require.NoError(t, f.raw.Put(context.Background(), undoRecord, unmarked))
		require.ErrorIs(t, f.svc.UndoOwnedCreate(context.Background(), "acme", ""), errUndoWithoutOwner)
		f.requireUntouched(t, unmarked)
	})
}

// An owned undo never turns a retirement into a reusable id, and a retirement
// that has its deletion record keeps it.
func TestUndoOwnedCreate_KeepsARetirement(t *testing.T) {
	eachOwnedUndo(t, func(t *testing.T, f *ownedUndoFixture, active bool) {
		ctx := context.Background()
		retired := newTombstone(&TenantInfo{ID: "acme"}, time.Now().UTC())
		retired.Deletion = &DeletionRecord{ID: "first"}
		require.NoError(t, putTombstone(ctx, f.raw, "acme", retired))

		err := f.svc.UndoOwnedCreate(ctx, "acme", undoOwner)
		if active {
			var deleted *TenantDeletedError
			require.ErrorAs(t, err, &deleted)
			assert.NotNil(t, f.get(t, undoRecord))
			assert.Zero(t, f.reclaimed)
		} else {
			require.NoError(t, err)
			assert.Nil(t, f.get(t, undoRecord))
			assert.Equal(t, 1, f.reclaimed)
		}
		kept := mustReadTombstone(t, f.raw.Get, "acme")
		assert.False(t, kept.Undone())
		assert.Equal(t, "first", kept.Deletion.ID)
	})
}
