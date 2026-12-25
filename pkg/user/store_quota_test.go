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

package user

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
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

func newMeteredUserStore(t *testing.T, kv kvstore.KVStore, q *memQuota) UserServicer {
	t.Helper()
	svc, err := NewStore(kv, newTestIDGen(t), WithQuota(q))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	return svc
}

func account(username string) *CreateUserRequest {
	return &CreateUserRequest{Username: username, Email: username + "@example.com", TenantID: "acme"}
}

func TestUserQuota_RefusesACreateOverTheLimit(t *testing.T) {
	kv := newMemKVStore()
	ids := newTestIDGen(t)
	unmetered, err := NewStore(kv, ids)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	createTestUser(t, unmetered, "older", "acme")
	createTestUser(t, unmetered, "elsewhere", "other")

	q := newMemQuota(2)
	s, err := NewStore(kv, ids, WithQuota(q))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	ctx := context.Background()
	if _, err := s.CreateUser(ctx, account("alice")); err != nil {
		t.Fatalf("CreateUser under the limit: %v", err)
	}
	q.requireCount(t, "acme", 2, 0)

	_, err = s.CreateUser(ctx, account("bob"))
	exceeded, ok := errors.AsType[*quota.ExceededError](err)
	if !ok || exceeded.Resource != quota.ResourceUsers || exceeded.TenantID != "acme" || exceeded.Current != 2 || exceeded.Limit != 2 {
		t.Fatalf("CreateUser over the limit = %v, want *quota.ExceededError 2 of 2", err)
	}
	// A username that is taken is reported as that, even at the limit.
	_, err = s.CreateUser(ctx, account("alice"))
	if taken, ok := errors.AsType[*UsernameExistsError](err); !ok || taken.Username != "alice" || taken.TenantID != "acme" {
		t.Fatalf("CreateUser of a taken name at the limit = %v, want *UsernameExistsError", err)
	}
	// A refused reservation took nothing, so nothing is given back.
	q.requireCount(t, "acme", 2, 0)
	if holder, err := kv.Get(ctx, usernameIndexKey("acme", "bob")); err != nil || holder != nil {
		t.Fatalf("the refused create left a username entry: %q, %v", holder, err)
	}
}

func TestUserQuota_TheBootstrapAdminIsNeverRefused(t *testing.T) {
	q := newMemQuota(0)
	s := newMeteredUserStore(t, newMemKVStore(), q)
	if _, err := s.CreateUser(context.Background(), &CreateUserRequest{Username: "root", WithoutEmailLoginKey: true, System: true}); err != nil {
		t.Fatalf("CreateUser(System): %v", err)
	}
	q.requireCount(t, tenantid.System, 0, 0)
}

func TestUserQuota_CreateFailsWhenTheHeldAccountsCannotBeCounted(t *testing.T) {
	kv := &quotaFaultKV{memKVStore: newMemKVStore(), scanErr: errQuotaFault}
	q := newMemQuota(5)
	if _, err := newMeteredUserStore(t, kv, q).CreateUser(context.Background(), account("alice")); !errors.Is(err, errQuotaFault) {
		t.Fatalf("CreateUser = %v, want the store's failure", err)
	}
	q.requireCount(t, "acme", 0, 0)
	if keys, err := kv.List(context.Background(), ""); err != nil || len(keys) != 0 {
		t.Fatalf("the failed create wrote %v (%v)", keys, err)
	}
}

func TestUserQuota_AFailedWriteGivesTheReservationBack(t *testing.T) {
	kv := &quotaFaultKV{memKVStore: newMemKVStore()}
	kv.putErr = func(string) error { return errQuotaFault }
	q := newMemQuota(1)
	s := newMeteredUserStore(t, kv, q)
	ctx := context.Background()
	_, err := s.CreateUser(ctx, account("alice"))
	if _, ok := errors.AsType[*StoreError](err); !ok || !errors.Is(err, errQuotaFault) {
		t.Fatalf("CreateUser = %v, want *StoreError with the store's failure", err)
	}
	q.requireCount(t, "acme", 0, 1)

	// The slot is usable again: the limit is one.
	kv.putErr = nil
	if _, err := s.CreateUser(ctx, account("alice")); err != nil {
		t.Fatalf("CreateUser after the failed one: %v", err)
	}
	q.requireCount(t, "acme", 1, 1)
}

func TestUserQuota_DeleteFreesTheSlotOnce(t *testing.T) {
	kv := &quotaFaultKV{memKVStore: newMemKVStore()}
	q := newMemQuota(1)
	s := newMeteredUserStore(t, kv, q)
	ctx := context.Background()
	u, err := s.CreateUser(ctx, account("alice"))
	if err != nil {
		t.Fatalf("CreateUser: %v", err)
	}

	// A delete that loses the record to a concurrent write removed nothing.
	kv.onCompareAndDelete = func(key string) (bool, bool, error) { return key == primaryKey(u.ID), false, nil }
	if _, ok := errors.AsType[*ConcurrentUpdateError](s.DeleteUser(ctx, u.ID)); !ok {
		t.Fatal("a lost DeleteUser did not report *ConcurrentUpdateError")
	}
	q.requireCount(t, "acme", 1, 0)

	kv.onCompareAndDelete = nil
	if err := s.DeleteUser(ctx, u.ID); err != nil {
		t.Fatalf("DeleteUser: %v", err)
	}
	q.requireCount(t, "acme", 0, 1)
	if _, ok := errors.AsType[*UserNotFoundError](s.DeleteUser(ctx, u.ID)); !ok {
		t.Fatal("a second DeleteUser did not report the account as missing")
	}
	q.requireCount(t, "acme", 0, 1)
}

// The activation entries the transports call reach the store of the tenant
// that holds the account, and refuse a service that cannot activate.
func TestActivationEntries_RouteToTheTenantsStore(t *testing.T) {
	home := newMemKVStore()
	resolver := &fakeResolver{
		shared:  newMemKVStore(),
		tenants: map[string]kvstore.KVStore{"acme": home},
		sealed:  map[string]bool{},
	}
	svc, err := NewRoutingService(resolver, newTestIDGen(t))
	if err != nil {
		t.Fatalf("NewRoutingService: %v", err)
	}
	ctx := tenant.WithTenantID(context.Background(), "acme")
	thumbprint := freshThumbprint(t)
	for name, activate := range map[string]func(UserServicer, uint64) (*User, error){
		"pending": func(s UserServicer, id uint64) (*User, error) { return ActivatePendingOn(ctx, s, id) },
		"certificate": func(s UserServicer, id uint64) (*User, error) {
			return ActivateWithCertBindingOn(ctx, s, id, thumbprint, 0)
		},
	} {
		t.Run(name, func(t *testing.T) {
			req := account(name)
			req.Pending = true
			u, err := svc.CreateUser(ctx, req)
			if err != nil {
				t.Fatalf("CreateUser: %v", err)
			}
			requireLifecycle := func(want Lifecycle) {
				t.Helper()
				if got, err := svc.GetUser(ctx, u.ID); err != nil || got.Lifecycle != want {
					t.Fatalf("stored = %+v, %v; want lifecycle %s", got, err, want)
				}
			}

			if _, err := activate(foreignUserService{UserServicer: svc}, u.ID); !errors.Is(err, ErrActivationUnsupported) {
				t.Fatalf("activation through a service that cannot = %v, want ErrActivationUnsupported", err)
			}
			resolver.sealed["acme"] = true
			_, err = activate(svc, u.ID)
			resolver.sealed["acme"] = false
			if !errors.Is(err, tenant.ErrTenantSealed) {
				t.Fatalf("activation in a sealed tenant = %v, want ErrTenantSealed", err)
			}
			requireLifecycle(LifecyclePending)

			if got, err := activate(svc, u.ID); err != nil || got.Lifecycle != LifecycleActive {
				t.Fatalf("activation = %+v, %v; want active", got, err)
			}
			requireLifecycle(LifecycleActive)
		})
	}
}
