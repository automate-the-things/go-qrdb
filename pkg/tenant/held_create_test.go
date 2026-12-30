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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// writeLog records what a store committed: every write and delete counts,
// and a write of the tenant record named by key adds the status it carries.
type writeLog struct {
	t        *testing.T
	key      string
	writes   int
	statuses []Status
}

func (l *writeLog) committed(key string, value []byte) {
	l.writes++
	if key != l.key {
		return
	}
	var info TenantInfo
	require.NoError(l.t, json.Unmarshal(value, &info))
	l.statuses = append(l.statuses, info.Status)
}

// recordingSealStore is a seal.MemoryBackend that logs every committed write.
type recordingSealStore struct {
	*seal.MemoryBackend
	log *writeLog
}

func (s *recordingSealStore) Put(ctx context.Context, key string, data []byte) error {
	err := s.MemoryBackend.Put(ctx, key, data)
	if err == nil {
		s.log.committed(key, data)
	}
	return err
}

func (s *recordingSealStore) PutIfAbsent(ctx context.Context, key string, data []byte) (bool, error) {
	ok, err := s.MemoryBackend.PutIfAbsent(ctx, key, data)
	if ok {
		s.log.committed(key, data)
	}
	return ok, err
}

func (s *recordingSealStore) PutIfAllAbsent(ctx context.Context, key string, data []byte, fences ...string) (bool, error) {
	ok, err := s.MemoryBackend.PutIfAllAbsent(ctx, key, data, fences...)
	if ok {
		s.log.committed(key, data)
	}
	return ok, err
}

func (s *recordingSealStore) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	ok, err := s.MemoryBackend.CompareAndSwap(ctx, key, expected, next)
	if ok {
		s.log.committed(key, next)
	}
	return ok, err
}

func (s *recordingSealStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	ok, err := s.MemoryBackend.PutAllIfAllUnchanged(ctx, guards, writes)
	if ok {
		for _, w := range writes {
			s.log.committed(w.Key, w.Value)
		}
	}
	return ok, err
}

func (s *recordingSealStore) Delete(ctx context.Context, key string) error {
	s.log.writes++
	return s.MemoryBackend.Delete(ctx, key)
}

// recordingKVStore is recordingSealStore for the no-seal service's KV store.
type recordingKVStore struct {
	*kvstore.MemoryKVStore
	log *writeLog
}

func (s *recordingKVStore) Put(ctx context.Context, key string, value []byte) error {
	err := s.MemoryKVStore.Put(ctx, key, value)
	if err == nil {
		s.log.committed(key, value)
	}
	return err
}

func (s *recordingKVStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	ok, err := s.MemoryKVStore.PutIfAbsent(ctx, key, value)
	if ok {
		s.log.committed(key, value)
	}
	return ok, err
}

func (s *recordingKVStore) PutIfAllAbsent(ctx context.Context, key string, value []byte, fences ...string) (bool, error) {
	ok, err := s.MemoryKVStore.PutIfAllAbsent(ctx, key, value, fences...)
	if ok {
		s.log.committed(key, value)
	}
	return ok, err
}

func (s *recordingKVStore) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	ok, err := s.MemoryKVStore.CompareAndSwap(ctx, key, expected, next)
	if ok {
		s.log.committed(key, next)
	}
	return ok, err
}

func (s *recordingKVStore) Delete(ctx context.Context, key string) error {
	s.log.writes++
	return s.MemoryKVStore.Delete(ctx, key)
}

// heldCreate is one tenant service whose store logs its writes. reg is nil
// for the no-seal service, which has no barrier registry.
type heldCreate struct {
	svc       TenantServicer
	isolation IsolationType
	log       *writeLog
	tombstone tombstoneReader
	reg       *seal.BarrierRegistry
}

// eachHeldCreate runs test against both CreateTenant implementations, the
// barrier-backed one with a prefix and with a raft-isolated tenant. The undo
// gate is active, so an undone create leaves an undone tombstone. The log
// follows the record of tenant "acme".
func eachHeldCreate(t *testing.T, test func(t *testing.T, c heldCreate)) {
	t.Helper()
	for name, isolation := range map[string]IsolationType{"standalone": IsolationPrefix, "raft": IsolationRaft} {
		t.Run(name, func(t *testing.T) {
			log := &writeLog{t: t, key: metadataPrefix + "acme"}
			store := &recordingSealStore{MemoryBackend: seal.NewMemoryBackend(), log: log}
			svc, reg := newTestServiceWithStore(t, store)
			WithDefaultEntitlements(raftEntitlements())(svc)
			WithTenantUndoGate(undoActive)(svc)
			test(t, heldCreate{svc: svc, isolation: isolation, log: log, tombstone: store.Get, reg: reg})
		})
	}
	t.Run("kv", func(t *testing.T) {
		log := &writeLog{t: t, key: metadataPrefix + "acme"}
		store := &recordingKVStore{MemoryKVStore: kvstore.NewMemoryKVStore(), log: log}
		svc, err := NewKVTenantService(store, testLogger())
		require.NoError(t, err)
		svc.(interface{ SetTenantUndoGate(func() error) }).SetTenantUndoGate(undoActive)
		test(t, heldCreate{svc: svc, isolation: IsolationPrefix, log: log, tombstone: store.Get})
	})
}

// TestCreateTenant_HeldCommitsSuspended pins that a held create goes from
// provisioning to suspended in one swap: no committed record is ever active,
// and an operator can then activate the tenant.
func TestCreateTenant_HeldCommitsSuspended(t *testing.T) {
	eachHeldCreate(t, func(t *testing.T, c heldCreate) {
		ctx := context.Background()
		var during Status
		binder := FirstAdminBinderFunc(func(bctx context.Context, info *TenantInfo) error {
			stored, err := c.svc.GetTenant(bctx, info.ID)
			if err != nil {
				return err
			}
			during = stored.Status
			return nil
		})

		info, err := c.svc.CreateTenant(ctx, "acme", "Acme", c.isolation, WithFirstAdmin(binder), WithCreateSuspended())
		require.NoError(t, err)
		assert.Equal(t, StatusProvisioning, during, "status between commit and bind")
		assert.Equal(t, StatusSuspended, info.Status, "status CreateTenant returned")
		stored, err := c.svc.GetTenant(ctx, "acme")
		require.NoError(t, err)
		assert.Equal(t, StatusSuspended, stored.Status, "stored status after the bind")
		assert.Equal(t, []Status{StatusProvisioning, StatusSuspended}, c.log.statuses, "statuses the create committed")

		released, err := c.svc.UpdateTenant(ctx, "acme", statusPatch(StatusActive))
		require.NoError(t, err, "activating a held tenant")
		assert.Equal(t, StatusActive, released.Status)
	})
}

// TestCreateTenant_SuspendedNeedsFirstAdmin pins that a held create without a
// binder is refused before anything is written, the internal create of a
// reserved id included: that one is exempt from naming a first admin, but not
// from the hold's need of one.
func TestCreateTenant_SuspendedNeedsFirstAdmin(t *testing.T) {
	eachHeldCreate(t, func(t *testing.T, c heldCreate) {
		for _, create := range []struct {
			id  string
			ctx context.Context
		}{
			{id: "acme", ctx: context.Background()},
			{id: "system", ctx: WithInternalCall(context.Background())},
		} {
			require.Equal(t, create.id == "system", FirstAdminExempt(create.ctx, create.id))
			before := c.log.writes

			info, err := c.svc.CreateTenant(create.ctx, create.id, "Held", c.isolation, WithCreateSuspended())
			assert.Nil(t, info)
			var needs *CreateSuspendedNeedsFirstAdminError
			require.True(t, errors.As(err, &needs), "CreateTenant(%s) = %v, want *CreateSuspendedNeedsFirstAdminError", create.id, err)
			assert.Equal(t, create.id, needs.TenantID)
			assert.Contains(t, err.Error(), create.id)

			assert.Equal(t, before, c.log.writes, "the refused create of %s wrote to the store", create.id)
			_, err = c.svc.GetTenant(context.Background(), create.id)
			assert.ErrorIs(t, err, ErrTenantNotFound)
			if c.reg != nil {
				_, err = c.reg.GetTenant(create.id)
				assert.ErrorIs(t, err, seal.ErrTenantNotFound, "the refused create of %s registered a barrier", create.id)
			}
		}
	})
}

// TestCreateTenant_HeldBinderFailureUndone pins that a held create whose
// binder fails is undone like any other: no tenant is left, and its record
// was never active or suspended.
func TestCreateTenant_HeldBinderFailureUndone(t *testing.T) {
	eachHeldCreate(t, func(t *testing.T, c heldCreate) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var calls int

		info, err := c.svc.CreateTenant(ctx, "acme", "Acme", c.isolation,
			WithFirstAdmin(failingBinder(cancel, &calls)), WithCreateSuspended())
		assert.Nil(t, info)
		requireBindError(t, err, "acme")
		assert.Equal(t, 1, calls)

		_, err = c.svc.GetTenant(context.Background(), "acme")
		assert.ErrorIs(t, err, ErrTenantNotFound, "GetTenant after an undone create")
		assert.True(t, mustReadTombstone(t, c.tombstone, "acme").Undone(), "the undone id carries no undone tombstone")
		assert.NotContains(t, c.log.statuses, StatusActive)
		assert.NotContains(t, c.log.statuses, StatusSuspended)
		if c.reg != nil {
			_, err = c.reg.GetTenant("acme")
			assert.ErrorIs(t, err, seal.ErrTenantNotFound, "registry GetTenant after an undone create")
		}
	})
}

// TestCreateSuspendedOf pins that the option is read back whatever stands
// beside it, and that a create is not held by default.
func TestCreateSuspendedOf(t *testing.T) {
	assert.False(t, CreateSuspendedOf())
	assert.False(t, CreateSuspendedOf(testFirstAdmin()))
	assert.True(t, CreateSuspendedOf(WithCreateSuspended(), testFirstAdmin()))
}
