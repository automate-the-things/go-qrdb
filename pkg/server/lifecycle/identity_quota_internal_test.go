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

package lifecycle

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"

	"github.com/jeremyhahn/go-qrdb/pkg/dao"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// meteredTenants is a tenant service with one set of limits, whose record
// store can be made to fail at each step of a reservation.
type meteredTenants struct {
	tenant.TenantServicer
	limits       quota.Quotas
	usage        map[quota.Resource]int64
	countErr     error
	quotasErr    error
	incrementErr error
	releaseCtx   error
}

func (m *meteredTenants) Quotas(context.Context, string) (*quota.Quotas, error) {
	if m.quotasErr != nil {
		return nil, m.quotasErr
	}
	limits := m.limits
	return &limits, nil
}

func (m *meteredTenants) GetQuotaUsage(_ context.Context, _ string, resource quota.Resource) (int64, error) {
	return m.usage[resource], nil
}

func (m *meteredTenants) CountQuotaUsage(ctx context.Context, _ string, resource quota.Resource, count func(context.Context) (int64, error)) error {
	if m.countErr != nil {
		return m.countErr
	}
	held, err := count(ctx)
	if err != nil {
		return err
	}
	m.usage[resource] = max(m.usage[resource], held)
	return nil
}

func (m *meteredTenants) IncrementQuotaUsage(_ context.Context, tenantID string, resource quota.Resource, delta int64) (*tenant.TenantInfo, error) {
	if m.incrementErr != nil {
		return nil, m.incrementErr
	}
	m.usage[resource] += delta
	return &tenant.TenantInfo{ID: tenantID}, nil
}

func (m *meteredTenants) DecrementQuotaUsage(ctx context.Context, tenantID string, resource quota.Resource, delta int64) (*tenant.TenantInfo, error) {
	m.releaseCtx = ctx.Err()
	if m.releaseCtx != nil {
		return nil, m.releaseCtx
	}
	m.usage[resource] -= delta
	return &tenant.TenantInfo{ID: tenantID}, nil
}

func newMeteredTenants(limits quota.Quotas) *meteredTenants {
	return &meteredTenants{limits: limits, usage: map[quota.Resource]int64{}}
}

// startUntilCleanup runs releases as the work of a node that stops when the
// test ends.
func startUntilCleanup(t *testing.T) func(func(ctx context.Context)) bool {
	t.Helper()
	work := &nodeWork{}
	t.Cleanup(work.stop)
	return work.start
}

func boundQuota(t *testing.T, tenants tenant.TenantServicer) *identityQuota {
	t.Helper()
	q := &identityQuota{start: startUntilCleanup(t)}
	if err := q.bind(tenants, discardLog()); err != nil {
		t.Fatalf("bind: %v", err)
	}
	return q
}

func holds(n int64) func(context.Context) (int64, error) {
	return func(context.Context) (int64, error) { return n, nil }
}

// Without a tenant service that reports quotas, users and roles are unmetered:
// nothing is counted, refused or released.
func TestIdentityQuota_UnmeteredWithoutAQuotaProvider(t *testing.T) {
	for name, q := range map[string]*identityQuota{
		"before bind":       {},
		"no quota provider": boundQuota(t, plainTenantSvc{}),
	} {
		t.Run(name, func(t *testing.T) {
			counted := false
			err := q.Reserve(context.Background(), "acme", quota.ResourceUsers, func(context.Context) (int64, error) {
				counted = true
				return 0, nil
			})
			if err != nil || counted {
				t.Fatalf("Reserve = %v, counted %t, want no error and no count", err, counted)
			}
			// plainTenantSvc panics when any method of it is called.
			q.Release(context.Background(), "acme", quota.ResourceUsers)
		})
	}
}

func TestIdentityQuota_ReserveCountsWhatTheTenantHolds(t *testing.T) {
	tenants := newMeteredTenants(quota.Quotas{MaxUsers: 3})
	q := boundQuota(t, tenants)
	if err := q.Reserve(context.Background(), "acme", quota.ResourceUsers, holds(2)); err != nil {
		t.Fatalf("Reserve below the limit: %v", err)
	}
	if got := tenants.usage[quota.ResourceUsers]; got != 3 {
		t.Fatalf("usage = %d, want 3", got)
	}
	var exceeded *quota.ExceededError
	err := q.Reserve(context.Background(), "acme", quota.ResourceUsers, holds(3))
	if !errors.As(err, &exceeded) || exceeded.Current != 3 || exceeded.Limit != 3 {
		t.Fatalf("Reserve at the limit = %v, want a *quota.ExceededError for 3 of 3", err)
	}
	if got := tenants.usage[quota.ResourceUsers]; got != 3 {
		t.Fatalf("usage after the refusal = %d, want 3", got)
	}
}

// A create that loses the last slot between the check and the swap gets the
// same typed refusal as one the check turned away.
func TestIdentityQuota_LosingTheSwapIsTheQuotaRefusal(t *testing.T) {
	tenants := newMeteredTenants(quota.Quotas{MaxRoles: 5})
	tenants.incrementErr = &tenant.QuotaExceededError{TenantID: "acme", Resource: "roles", Current: 5, Delta: 1, Limit: 5}
	err := boundQuota(t, tenants).Reserve(context.Background(), "acme", quota.ResourceRoles, holds(4))
	var exceeded *quota.ExceededError
	if !errors.As(err, &exceeded) {
		t.Fatalf("Reserve = %v, want a *quota.ExceededError", err)
	}
	want := quota.ExceededError{TenantID: "acme", Resource: quota.ResourceRoles, Current: 5, Limit: 5}
	if *exceeded != want {
		t.Fatalf("refusal = %+v, want %+v", *exceeded, want)
	}
}

// Only a missing tenant record lets a create through. Any other failure to
// read or write the record refuses it, and takes no slot.
func TestIdentityQuota_StoreFailures(t *testing.T) {
	errStore := errors.New("store unavailable")
	for _, tc := range []struct {
		name string
		fail func(*meteredTenants, error)
	}{
		{"count", func(m *meteredTenants, err error) { m.countErr = err }},
		{"limits", func(m *meteredTenants, err error) { m.quotasErr = err }},
		{"increment", func(m *meteredTenants, err error) { m.incrementErr = err }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tenants := newMeteredTenants(quota.Quotas{MaxUsers: 5})
			q := boundQuota(t, tenants)
			tc.fail(tenants, errStore)
			if err := q.Reserve(context.Background(), "acme", quota.ResourceUsers, holds(0)); !errors.Is(err, errStore) {
				t.Fatalf("Reserve = %v, want the store failure", err)
			}
			tc.fail(tenants, tenant.ErrTenantNotFound)
			if err := q.Reserve(context.Background(), "acme", quota.ResourceUsers, holds(0)); err != nil {
				t.Fatalf("Reserve without a tenant record = %v, want nil", err)
			}
			if got := tenants.usage[quota.ResourceUsers]; got != 0 {
				t.Fatalf("usage = %d, want 0", got)
			}
		})
	}
}

func TestIdentityQuota_ReleaseOutlivesACancelledCaller(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tenants := newMeteredTenants(quota.Quotas{MaxUsers: 1})
		q := boundQuota(t, tenants)
		ctx, cancel := context.WithCancel(context.Background())
		if err := q.Reserve(ctx, "acme", quota.ResourceUsers, holds(0)); err != nil {
			t.Fatalf("Reserve: %v", err)
		}
		cancel()
		q.Release(ctx, "acme", quota.ResourceUsers)
		synctest.Wait()
		if tenants.releaseCtx != nil || tenants.usage[quota.ResourceUsers] != 0 {
			t.Fatalf("release saw context error %v and left usage %d, want nil and 0",
				tenants.releaseCtx, tenants.usage[quota.ResourceUsers])
		}
	})
}

// Stores built with IdentityQuotaOptions hold a tenant to its limits.
func TestIdentityQuotaOptions_StoresEnforceTheLimits(t *testing.T) {
	ctx := tenant.WithTenantID(context.Background(), "acme")
	userQuota, roleQuota, err := IdentityQuotaOptions(t.Context(), newMeteredTenants(quota.Quotas{MaxUsers: 1, MaxRoles: 1}), discardLog())
	if err != nil {
		t.Fatalf("IdentityQuotaOptions: %v", err)
	}
	store := kvstore.NewMemoryKVStore()
	idGen, err := dao.NewSnowflakeGenerator(1)
	if err != nil {
		t.Fatalf("NewSnowflakeGenerator: %v", err)
	}
	users, err := user.NewStore(store, idGen, userQuota)
	if err != nil {
		t.Fatalf("user.NewStore: %v", err)
	}
	roles, err := role.NewStore(store, roleQuota)
	if err != nil {
		t.Fatalf("role.NewStore: %v", err)
	}
	createUser := func(name string) error {
		_, err := users.CreateUser(ctx, &user.CreateUserRequest{Username: name, TenantID: "acme", WithoutEmailLoginKey: true})
		return err
	}
	createRole := func(name string) error {
		_, err := roles.CreateRole(ctx, &role.CreateRoleRequest{
			Name: name, TenantID: "acme", Permissions: []permission.Permission{permission.UsersRead},
		})
		return err
	}
	for resource, create := range map[quota.Resource]func(string) error{
		quota.ResourceUsers: createUser,
		quota.ResourceRoles: createRole,
	} {
		if err := create("one"); err != nil {
			t.Fatalf("first create of %s: %v", resource, err)
		}
		var exceeded *quota.ExceededError
		if err := create("two"); !errors.As(err, &exceeded) || exceeded.Resource != resource {
			t.Fatalf("create past the limit = %v, want a *quota.ExceededError for %s", err, resource)
		}
	}
}
