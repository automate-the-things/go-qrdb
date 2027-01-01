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

package role

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
)

// deleter is another service over the fixture's records that may delete a
// role and whose writes run no hook.
func (f *renameFixture) deleter(t *testing.T) RoleServicer {
	t.Helper()
	svc, err := NewStore(&renameStore{memKVStore: f.kv.memKVStore, noBatch: f.kv.noBatch}, WithHolderRevoker(noHolders{}))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	return svc
}

// mark leaves the fixture's role marked for deletion, by a delete whose strip
// fails.
func (f *renameFixture) mark(t *testing.T) {
	t.Helper()
	svc, err := NewStore(&renameStore{memKVStore: f.kv.memKVStore, noBatch: f.kv.noBatch},
		WithHolderRevoker(revokerFunc(func() error { return errInjectedWrite })))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	if err := svc.DeleteRole(context.Background(), f.role.ID); !errors.Is(err, errInjectedWrite) {
		t.Fatalf("DeleteRole = %v, want the strip's failure", err)
	}
}

// dropEntries removes both index entries of the fixture's role.
func (f *renameFixture) dropEntries(t *testing.T) {
	t.Helper()
	for _, key := range []string{nameIndexKey("acme", "a"), tenantIndexKey("acme", f.role.ID)} {
		if err := f.kv.memKVStore.Delete(context.Background(), key); err != nil {
			t.Fatalf("Delete(%q): %v", key, err)
		}
	}
}

// requireGone asserts that the fixture's role left no key behind.
func (f *renameFixture) requireGone(t *testing.T) {
	t.Helper()
	for _, key := range []string{primaryKey(f.role.ID), nameIndexKey("acme", "a"), tenantIndexKey("acme", f.role.ID)} {
		if v, err := f.kv.memKVStore.Get(context.Background(), key); err != nil || v != nil {
			t.Errorf("Get(%q) = %q, %v, want no value", key, v, err)
		}
	}
}

// A repair runs after the delete has removed the index entries and before it
// removes the record.
func TestRepairIndexes_RefusesARoleBeingDeleted(t *testing.T) {
	f := newRenameFixture(t, true, WithHolderRevoker(noHolders{}))
	var repaired error
	f.kv.erase = func(key string) {
		if key == primaryKey(f.role.ID) {
			repaired = asKV(t, f.other).RepairIndexes(context.Background(), f.role)
		}
	}
	if err := f.svc.DeleteRole(context.Background(), f.role.ID); err != nil {
		t.Fatalf("DeleteRole: %v", err)
	}
	var deleting *RoleDeletingError
	if !errors.As(repaired, &deleting) {
		t.Errorf("RepairIndexes = %v, want *RoleDeletingError", repaired)
	}
	f.requireGone(t)
}

// The JSON of a record replaces invalid UTF-8 in the role's id. Its keys hold
// the id as it was given, and the role is updated, renamed and deleted by it.
func TestRole_IDThatIsNotUTF8(t *testing.T) {
	ctx := context.Background()
	const id = "ops-\xff"
	for _, noBatch := range []bool{false, true} {
		f := newRenameFixture(t, noBatch, WithHolderRevoker(noHolders{}))
		if err := f.svc.DeleteRole(ctx, f.role.ID); err != nil {
			t.Fatalf("noBatch=%t: DeleteRole of the fixture's role: %v", noBatch, err)
		}
		f.role = &Role{ID: id}
		if err := f.reuse(); err != nil {
			t.Fatalf("noBatch=%t: CreateRole: %v", noBatch, err)
		}
		f.permit(t, permission.KVPut)
		if err := f.rename(f.svc, "b"); err != nil {
			t.Errorf("noBatch=%t: rename: %v", noBatch, err)
		}
		f.requireEntries(t, map[string]bool{"a": false, "b": true})
		if err := f.svc.DeleteRole(ctx, id); err != nil {
			t.Errorf("noBatch=%t: DeleteRole: %v", noBatch, err)
		}
		f.requireEntries(t, map[string]bool{"a": false, "b": false})
		f.requireGone(t)
	}
}

// batchOnlyStore is a renameStore that offers the guarded batch and no
// conditional write of a single key.
type batchOnlyStore struct {
	kvstore.KVStore
	batch *renameStore
}

func (s *batchOnlyStore) HasGuardedBatch() bool { return true }

func (s *batchOnlyStore) PutAllIfUnchanged(ctx context.Context, guardKey string, guardValue []byte, writes []kvstore.KV) (bool, error) {
	return s.batch.PutAllIfAllUnchanged(ctx, []kvstore.Guard{{Key: guardKey, Value: guardValue}}, writes)
}

func (s *batchOnlyStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	return s.batch.PutAllIfAllUnchanged(ctx, guards, writes)
}

var _ kvstore.MultiGuardedBatchKVStore = (*batchOnlyStore)(nil)

// A rename commits after the delete has read the role and before it marks it,
// on a store whose only conditional write is the guarded batch.
func TestDeleteRole_RenamedAfterItsReadBatchOnly(t *testing.T) {
	f := newRenameFixture(t, false)
	svc, err := NewStore(&batchOnlyStore{KVStore: f.kv, batch: f.kv},
		WithHolderRevoker(noHolders{}), WithReconcilePolling(time.Millisecond, 500*time.Millisecond))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	renamed := false
	f.kv.read = func(key string) {
		if key == primaryKey(f.role.ID) && !renamed {
			renamed = true
			if err := f.rename(f.other, "b"); err != nil {
				t.Errorf("concurrent rename: %v", err)
			}
		}
	}
	if err := svc.DeleteRole(context.Background(), f.role.ID); err != nil {
		t.Errorf("DeleteRole: %v", err)
	}
	f.requireEntries(t, map[string]bool{"a": false, "b": false})
	f.requireGone(t)
}

// A record that is marked for deletion gets no entry on either kind of store.
func TestRepairIndexes_RefusesAMarkedRecord(t *testing.T) {
	for _, noBatch := range []bool{false, true} {
		f := newRenameFixture(t, noBatch)
		f.mark(t)
		f.dropEntries(t)
		var deleting *RoleDeletingError
		if err := asKV(t, f.svc).RepairIndexes(context.Background(), f.role); !errors.As(err, &deleting) {
			t.Errorf("noBatch=%t: RepairIndexes = %v, want *RoleDeletingError", noBatch, err)
		}
		if err := f.deleter(t).DeleteRole(context.Background(), f.role.ID); err != nil {
			t.Errorf("noBatch=%t: DeleteRole: %v", noBatch, err)
		}
		f.requireGone(t)
	}
}

// A delete marks the role and removes its entries while a repair that read the
// unmarked record is at its name claim, or at its tenant index write.
func TestRepairIndexes_MarkedDuringTheRepair(t *testing.T) {
	for _, at := range []int{1, 2} {
		f := newRenameFixture(t, true)
		f.dropEntries(t)
		writes := 0
		f.kv.claim = func(_ context.Context, op func() (bool, error)) (bool, error) {
			if writes++; writes == at {
				f.mark(t)
				f.dropEntries(t)
			}
			return op()
		}
		var overtaken *StoreError
		if err := asKV(t, f.svc).RepairIndexes(context.Background(), f.role); !errors.As(err, &overtaken) {
			t.Errorf("write %d: RepairIndexes = %v, want *StoreError", at, err)
		}
		if err := f.deleter(t).DeleteRole(context.Background(), f.role.ID); err != nil {
			t.Errorf("write %d: DeleteRole: %v", at, err)
		}
		f.requireGone(t)
	}
}
