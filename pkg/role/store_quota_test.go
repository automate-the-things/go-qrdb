// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package role

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
)

// memQuota is a quotaReserver over a per-tenant count. Like the node's own, it
// counts what the tenant already holds before the first limit check.
type memQuota struct {
	limit    int64
	used     map[string]int64
	releases int
}

func newMemQuota(limit int64) *memQuota {
	return &memQuota{limit: limit, used: make(map[string]int64)}
}

func (q *memQuota) Reserve(ctx context.Context, tenantID string, resource quota.Resource, held func(context.Context) (int64, error)) error {
	if _, counted := q.used[tenantID]; !counted {
		n, err := held(ctx)
		if err != nil {
			return err
		}
		q.used[tenantID] = n
	}
	if q.used[tenantID] >= q.limit {
		return &quota.ExceededError{TenantID: tenantID, Resource: resource, Current: q.used[tenantID], Limit: q.limit}
	}
	q.used[tenantID]++
	return nil
}

func (q *memQuota) Release(_ context.Context, tenantID string, _ quota.Resource) {
	q.used[tenantID]--
	q.releases++
}

func (q *memQuota) requireCount(t *testing.T, tenantID string, used int64, releases int) {
	t.Helper()
	if q.used[tenantID] != used || q.releases != releases {
		t.Fatalf("quota = %d used, %d released; want %d and %d", q.used[tenantID], q.releases, used, releases)
	}
}

// quotaFaultKV is a memKVStore whose reads, writes and conditional deletes a
// test can fail by key. A nil hook changes nothing.
type quotaFaultKV struct {
	*memKVStore
	getErr  func(key string) error
	putErr  func(key string) error
	scanErr error
	// onCompareAndDelete runs first; handled makes its answer the store's.
	onCompareAndDelete func(key string) (handled, removed bool, err error)
}

func (f *quotaFaultKV) Get(ctx context.Context, key string) ([]byte, error) {
	if f.getErr != nil {
		if err := f.getErr(key); err != nil {
			return nil, err
		}
	}
	return f.memKVStore.Get(ctx, key)
}

func (f *quotaFaultKV) Put(ctx context.Context, key string, value []byte) error {
	if f.putErr != nil {
		if err := f.putErr(key); err != nil {
			return err
		}
	}
	return f.memKVStore.Put(ctx, key, value)
}

func (f *quotaFaultKV) Scan(ctx context.Context, prefix string, fn func(string, []byte) error) error {
	if f.scanErr != nil {
		return f.scanErr
	}
	return f.memKVStore.Scan(ctx, prefix, fn)
}

func (f *quotaFaultKV) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	if f.onCompareAndDelete != nil {
		if handled, removed, err := f.onCompareAndDelete(key); handled {
			return removed, err
		}
	}
	return f.memKVStore.CompareAndDelete(ctx, key, expected)
}

// errQuotaFault is the failure the tests inject.
var errQuotaFault = errors.New("injected store failure")

// failKey fails the one key it is given.
func failKey(want string) func(string) error {
	return func(key string) error {
		if key == want {
			return errQuotaFault
		}
		return nil
	}
}

func newMeteredRoleStore(t *testing.T, kv kvstore.KVStore, q *memQuota) *kvRoleStore {
	t.Helper()
	svc, err := NewStore(kv, WithHolderRevoker(noHolders{}), WithQuota(q))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	return svc.(*kvRoleStore)
}

func customRole(name string) *CreateRoleRequest {
	return &CreateRoleRequest{ID: name + "-id", Name: name, TenantID: "acme", Permissions: []permission.Permission{permission.KVGet}}
}

func requireRoleStored(t *testing.T, kv *memKVStore, id string, want bool) {
	t.Helper()
	data, err := kv.Get(context.Background(), primaryKey(id))
	if err != nil || (data != nil) != want {
		t.Fatalf("role %s stored = %t (%v), want %t", id, data != nil, err, want)
	}
}

func TestRoleQuota_BuiltInRolesAreNotMetered(t *testing.T) {
	q := newMemQuota(1)
	kv := newMemKVStore()
	s := newMeteredRoleStore(t, kv, q)
	ctx := context.Background()
	for _, r := range BuiltInRoles("acme") {
		if _, err := s.CreateRole(ctx, &CreateRoleRequest{ID: r.ID, Name: r.Name, TenantID: "acme", Permissions: r.Permissions}); err != nil {
			t.Fatalf("CreateRole(%s): %v", r.Name, err)
		}
	}
	q.requireCount(t, "acme", 0, 0)

	if _, err := s.CreateRole(ctx, customRole("first")); err != nil {
		t.Fatalf("CreateRole at an unused limit: %v", err)
	}
	q.requireCount(t, "acme", 1, 0)

	_, err := s.CreateRole(ctx, customRole("second"))
	exceeded, ok := errors.AsType[*quota.ExceededError](err)
	if !ok || exceeded.Resource != quota.ResourceRoles || exceeded.TenantID != "acme" || exceeded.Current != 1 || exceeded.Limit != 1 {
		t.Fatalf("CreateRole over the limit = %v, want *quota.ExceededError 1 of 1", err)
	}
	// A refused reservation took nothing, so nothing is given back.
	q.requireCount(t, "acme", 1, 0)
	requireRoleStored(t, kv, "second-id", false)
}

func TestRoleQuota_CountsRolesHeldBeforeTheFirstReservation(t *testing.T) {
	kv := newMemKVStore()
	unmetered, err := NewStore(kv)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	createTestRole(t, unmetered, "older", "acme")
	createTestRole(t, unmetered, "elsewhere", "other")

	q := newMemQuota(1)
	_, err = newMeteredRoleStore(t, kv, q).CreateRole(context.Background(), customRole("newer"))
	if exceeded, ok := errors.AsType[*quota.ExceededError](err); !ok || exceeded.Current != 1 {
		t.Fatalf("CreateRole = %v, want *quota.ExceededError with the older role counted", err)
	}
}

func TestRoleQuota_CreateFailsWhenTheHeldRolesCannotBeCounted(t *testing.T) {
	builtIn := nameIndexKey("acme", BuiltInRoles("acme")[0].Name)
	for name, kv := range map[string]*quotaFaultKV{
		"built-in lookup": {memKVStore: newMemKVStore(), getErr: failKey(builtIn)},
		"tenant scan":     {memKVStore: newMemKVStore(), scanErr: errQuotaFault},
	} {
		t.Run(name, func(t *testing.T) {
			q := newMemQuota(5)
			_, err := newMeteredRoleStore(t, kv, q).CreateRole(context.Background(), customRole("ops"))
			if !errors.Is(err, errQuotaFault) {
				t.Fatalf("CreateRole = %v, want the store's failure", err)
			}
			q.requireCount(t, "acme", 0, 0)
			requireRoleStored(t, kv.memKVStore, "ops-id", false)
		})
	}
}

// The id is looked up before the reservation, so its failure takes no slot.
func TestRoleQuota_AFailedIDLookupTakesNoSlot(t *testing.T) {
	kv := &quotaFaultKV{memKVStore: newMemKVStore(), getErr: failKey(primaryKey("ops-id"))}
	q := newMemQuota(1)
	_, err := newMeteredRoleStore(t, kv, q).CreateRole(context.Background(), customRole("ops"))
	if se, ok := errors.AsType[*StoreError](err); !ok || se.Detail != "id lookup" || !errors.Is(err, errQuotaFault) {
		t.Fatalf("CreateRole = %v, want *StoreError for the id lookup", err)
	}
	q.requireCount(t, "acme", 0, 0)
	requireRoleStored(t, kv.memKVStore, "ops-id", false)
}

func TestRoleQuota_AFailedWriteGivesTheReservationBack(t *testing.T) {
	kv := &quotaFaultKV{memKVStore: newMemKVStore(), putErr: failKey(primaryKey("ops-id"))}
	q := newMemQuota(1)
	s := newMeteredRoleStore(t, kv, q)
	_, err := s.CreateRole(context.Background(), customRole("ops"))
	if se, ok := errors.AsType[*StoreError](err); !ok || se.Detail != "put primary" || !errors.Is(err, errQuotaFault) {
		t.Fatalf("CreateRole = %v, want *StoreError for the primary write", err)
	}
	q.requireCount(t, "acme", 0, 1)

	// The slot is usable again: the limit is one.
	kv.putErr = nil
	if _, err := s.CreateRole(context.Background(), customRole("ops")); err != nil {
		t.Fatalf("CreateRole after the failed one: %v", err)
	}
	q.requireCount(t, "acme", 1, 1)
}

func TestRoleQuota_DeleteFreesTheSlotOnce(t *testing.T) {
	kv := newMemKVStore()
	q := newMemQuota(1)
	s := newMeteredRoleStore(t, kv, q)
	ctx := context.Background()
	if _, err := s.CreateRole(ctx, customRole("ops")); err != nil {
		t.Fatalf("CreateRole: %v", err)
	}
	if err := s.DeleteRole(ctx, "ops-id"); err != nil {
		t.Fatalf("DeleteRole: %v", err)
	}
	q.requireCount(t, "acme", 0, 1)
	requireRoleStored(t, kv, "ops-id", false)

	if _, ok := errors.AsType[*RoleNotFoundError](s.DeleteRole(ctx, "ops-id")); !ok {
		t.Fatal("a second DeleteRole did not report the role as missing")
	}
	q.requireCount(t, "acme", 0, 1)
}

// Another delete removes the record after this one read it: that one freed the
// slot, so this one succeeds without freeing a second.
func TestRoleQuota_DeleteOfARecordAlreadyGoneFreesNothing(t *testing.T) {
	kv := &quotaFaultKV{memKVStore: newMemKVStore()}
	q := newMemQuota(1)
	s := newMeteredRoleStore(t, kv, q)
	ctx := context.Background()
	if _, err := s.CreateRole(ctx, customRole("ops")); err != nil {
		t.Fatalf("CreateRole: %v", err)
	}
	var tries int
	kv.onCompareAndDelete = func(key string) (bool, bool, error) {
		if tries++; tries > 1 {
			return true, false, errors.New("conditional delete of a record that is gone")
		}
		return true, false, kv.Delete(ctx, key)
	}
	if err := s.DeleteRole(ctx, "ops-id"); err != nil {
		t.Fatalf("DeleteRole: %v", err)
	}
	q.requireCount(t, "acme", 1, 0)
}

// The record changes between the read and the conditional delete: the delete
// reads it again and removes the new version.
func TestRoleQuota_DeleteRetriesARecordThatChanged(t *testing.T) {
	kv := &quotaFaultKV{memKVStore: newMemKVStore()}
	q := newMemQuota(1)
	s := newMeteredRoleStore(t, kv, q)
	ctx := context.Background()
	if _, err := s.CreateRole(ctx, customRole("ops")); err != nil {
		t.Fatalf("CreateRole: %v", err)
	}
	var tries int
	kv.onCompareAndDelete = func(key string) (bool, bool, error) {
		if tries++; tries == 1 {
			if err := kv.Put(ctx, key, []byte("changed")); err != nil {
				return true, false, err
			}
		}
		return false, false, nil
	}
	if err := s.DeleteRole(ctx, "ops-id"); err != nil {
		t.Fatalf("DeleteRole: %v", err)
	}
	if tries != 2 {
		t.Fatalf("conditional deletes = %d, want 2", tries)
	}
	q.requireCount(t, "acme", 0, 1)
	requireRoleStored(t, kv.memKVStore, "ops-id", false)
}

func TestRoleQuota_AFailedDeleteKeepsTheSlot(t *testing.T) {
	ctx := context.Background()
	key := primaryKey("ops-id")

	t.Run("conditional delete", func(t *testing.T) {
		kv := &quotaFaultKV{memKVStore: newMemKVStore()}
		q := newMemQuota(1)
		s := newMeteredRoleStore(t, kv, q)
		if _, err := s.CreateRole(ctx, customRole("ops")); err != nil {
			t.Fatalf("CreateRole: %v", err)
		}
		var tries int
		kv.onCompareAndDelete = func(string) (bool, bool, error) {
			// Only the first try fails, so a delete that ignored it would
			// go on to succeed.
			tries++
			return tries == 1, false, errQuotaFault
		}
		err := s.DeleteRole(ctx, "ops-id")
		if se, ok := errors.AsType[*StoreError](err); !ok || se.Detail != "primary" || !errors.Is(err, errQuotaFault) {
			t.Fatalf("DeleteRole = %v, want *StoreError for the primary", err)
		}
		q.requireCount(t, "acme", 1, 0)
		requireRoleStored(t, kv.memKVStore, "ops-id", true)
	})

	t.Run("read", func(t *testing.T) {
		kv := &quotaFaultKV{memKVStore: newMemKVStore()}
		q := newMemQuota(1)
		s := newMeteredRoleStore(t, kv, q)
		if _, err := s.CreateRole(ctx, customRole("ops")); err != nil {
			t.Fatalf("CreateRole: %v", err)
		}
		kv.getErr = failKey(key)
		if err := s.deleteMeteredPrimary(ctx, "acme", "ops-id"); !errors.Is(err, errQuotaFault) {
			t.Fatalf("deleteMeteredPrimary = %v, want the store's failure", err)
		}
		q.requireCount(t, "acme", 1, 0)
		requireRoleStored(t, kv.memKVStore, "ops-id", true)
	})

	t.Run("store without atomic operations", func(t *testing.T) {
		kv := newMemKVStore()
		stored := createTestRole(t, newMeteredRoleStore(t, kv, newMemQuota(1)), "ops", "acme")
		q := newMemQuota(1)
		s := newMeteredRoleStore(t, nonAtomicKVStore{KVStore: kv}, q)
		if err := s.DeleteRole(ctx, stored.ID); !errors.Is(err, ErrStoreNotAtomic) {
			t.Fatalf("DeleteRole = %v, want ErrStoreNotAtomic", err)
		}
		q.requireCount(t, "acme", 0, 0)
		requireRoleStored(t, kv, stored.ID, true)
	})
}
