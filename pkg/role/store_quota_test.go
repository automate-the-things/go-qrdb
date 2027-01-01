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
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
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
	onGet   func(ctx context.Context)
	getErr  func(key string) error
	putErr  func(key string) error
	scanErr error
	// onCompareAndDelete runs first; handled makes its answer the store's.
	onCompareAndDelete func(key string) (handled, removed bool, err error)
}

func (f *quotaFaultKV) Get(ctx context.Context, key string) ([]byte, error) {
	if f.onGet != nil {
		f.onGet(ctx)
	}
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
	owner := OwnerRole("acme")
	for _, r := range append(BuiltInRoles("acme"), owner) {
		if _, err := s.CreateRole(ctx, &CreateRoleRequest{ID: r.ID, Name: r.Name, TenantID: "acme", Permissions: r.Permissions}); err != nil {
			t.Fatalf("CreateRole(%s): %v", r.Name, err)
		}
	}
	if _, ok := errors.AsType[*SystemRoleImmutableError](s.DeleteRole(ctx, owner.ID)); !ok {
		t.Fatal("DeleteRole(Owner) was not refused as a system role")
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

// Owner is exempt by its canonical ID. A record from a store that did not
// reserve the name can hold it under another one, and that role counts.
func TestRoleQuota_OnlyTheCanonicalOwnerIsExempt(t *testing.T) {
	for name, tc := range map[string]struct {
		id   string
		want int64
	}{
		"canonical id": {id: OwnerRole("acme").ID, want: 0},
		"another id":   {id: "imported-owner", want: 1},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			kv := newMemKVStore()
			for key, value := range map[string]string{
				tenantIndexKey("acme", tc.id):       tc.id,
				nameIndexKey("acme", RoleNameOwner): tc.id,
			} {
				if err := kv.Put(ctx, key, []byte(value)); err != nil {
					t.Fatalf("Put: %v", err)
				}
			}
			got, err := newMeteredRoleStore(t, kv, newMemQuota(1)).countCustomRoles(ctx, "acme")
			if err != nil || got != tc.want {
				t.Fatalf("countCustomRoles = %d (%v), want %d", got, err, tc.want)
			}
		})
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
		// DeleteRole frees the slot when removed is true, whatever the error.
		if removed, err := s.deleteMeteredPrimary(ctx, "ops-id"); removed || !errors.Is(err, errQuotaFault) {
			t.Fatalf("deleteMeteredPrimary = %t, %v, want false and the store's failure", removed, err)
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

// The conditional delete commits, its answer is lost and the caller is gone:
// the record read back says the delete landed, so the slot is freed and the
// rest of the delete runs.
func TestRoleQuota_DeleteWhoseAnswerWasLostFreesTheSlot(t *testing.T) {
	kv := &quotaFaultKV{memKVStore: newMemKVStore()}
	idx, err := newLiveIdentityIndex(kv.memKVStore)
	if err != nil {
		t.Fatalf("newLiveIdentityIndex: %v", err)
	}
	q := newMemQuota(1)
	al := &fakeAuditLogger{}
	s, err := NewStore(kv, WithHolderRevoker(noHolders{}), WithQuota(q), WithIdentityIndex(idx), WithAuditLogger(al))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if _, err := s.CreateRole(ctx, customRole("ops")); err != nil {
		t.Fatalf("CreateRole: %v", err)
	}

	var readBacks int
	kv.onCompareAndDelete = func(key string) (bool, bool, error) {
		if err := kv.Delete(ctx, key); err != nil {
			t.Errorf("Delete: %v", err)
		}
		cancel()
		kv.onGet = func(rctx context.Context) {
			readBacks++
			if err := rctx.Err(); err != nil {
				t.Errorf("the read back runs under the caller's canceled context: %v", err)
			}
			if _, bounded := rctx.Deadline(); !bounded {
				t.Error("the read back has no time limit")
			}
		}
		return true, false, errQuotaFault
	}
	if err := s.DeleteRole(ctx, "ops-id"); err != nil {
		t.Fatalf("DeleteRole: %v", err)
	}
	if readBacks != 1 {
		t.Fatalf("read backs = %d, want 1", readBacks)
	}
	q.requireCount(t, "acme", 0, 1)
	requireRoleStored(t, kv.memKVStore, "ops-id", false)
	if _, held, err := idx.Lookup(context.Background(), tenant.IdentityRole, "ops-id"); err != nil || held {
		t.Fatalf("identity claim held = %t (%v), want it released", held, err)
	}
	if _, ok := al.findByAction("delete"); !ok {
		t.Fatal("no delete audit event")
	}
}

// Unless the record read back is gone, a conditional delete that failed keeps
// the slot and reports the store's failure.
func TestRoleQuota_DeleteThatMayNotHaveLandedKeepsTheSlot(t *testing.T) {
	errReadBack := errors.New("injected read back failure")
	key := primaryKey("ops-id")
	for name, tc := range map[string]struct {
		// during runs in the conditional delete, before it fails.
		during func(t *testing.T, kv *quotaFaultKV)
		want   []error
		stored string // the record afterwards, when it changed
	}{
		"unchanged": {during: func(*testing.T, *quotaFaultKV) {}, want: []error{errQuotaFault}},
		"changed": {
			during: func(t *testing.T, kv *quotaFaultKV) {
				if err := kv.Put(context.Background(), key, []byte("changed")); err != nil {
					t.Errorf("Put: %v", err)
				}
			},
			want:   []error{errQuotaFault},
			stored: "changed",
		},
		"read back fails": {
			during: func(_ *testing.T, kv *quotaFaultKV) {
				kv.getErr = func(string) error { return errReadBack }
			},
			want: []error{errQuotaFault, errReadBack},
		},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			kv := &quotaFaultKV{memKVStore: newMemKVStore()}
			q := newMemQuota(1)
			s := newMeteredRoleStore(t, kv, q)
			if _, err := s.CreateRole(ctx, customRole("ops")); err != nil {
				t.Fatalf("CreateRole: %v", err)
			}
			var tries int
			var before []byte
			kv.onCompareAndDelete = func(string) (bool, bool, error) {
				if tries++; tries == 1 {
					var err error
					if before, err = kv.memKVStore.Get(ctx, key); err != nil {
						t.Errorf("Get: %v", err)
					}
					tc.during(t, kv)
				}
				return true, false, errQuotaFault
			}
			err := s.DeleteRole(ctx, "ops-id")
			if se, ok := errors.AsType[*StoreError](err); !ok || se.Op != "delete" || se.Detail != "primary" {
				t.Fatalf("DeleteRole = %v, want *StoreError for the primary", err)
			}
			for _, want := range tc.want {
				if !errors.Is(err, want) {
					t.Errorf("DeleteRole = %v, want it to wrap %v", err, want)
				}
			}
			if tries != 1 {
				t.Errorf("conditional deletes = %d, want 1", tries)
			}
			q.requireCount(t, "acme", 1, 0)
			want := string(before)
			if tc.stored != "" {
				want = tc.stored
			}
			if got, err := kv.memKVStore.Get(ctx, key); err != nil || string(got) != want {
				t.Fatalf("stored record = %q (%v), want %q", got, err, want)
			}
		})
	}
}
