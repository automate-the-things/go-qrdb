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

package middleware

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// electingRoles answers its errs in turn, then from roles: a role store
// whose shard elects a leader for a while and then serves.
type electingRoles struct {
	roles role.NameResolver
	errs  []error
	calls atomic.Int32
}

func (r *electingRoles) GetRoleByName(ctx context.Context, tenantID, name string) (*role.Role, error) {
	n := int(r.calls.Add(1)) - 1
	if n < len(r.errs) {
		return nil, r.errs[n]
	}
	return r.roles.GetRoleByName(ctx, tenantID, name)
}

// roleLookupTimeout is the role store's get_by_name failing on a ReadIndex
// that met an election (go-qrdb#1851).
func roleLookupTimeout() error {
	return &role.StoreError{Op: "get_by_name", Detail: "index lookup", Err: &service.ReadError{Err: quicraft.ErrTimeout}}
}

func newSettleOwnerMiddleware(t *testing.T, tenantID string, roles role.NameResolver, budget time.Duration) *AuthMiddleware {
	t.Helper()
	m := newTestMiddleware(&mockAuthorizer{},
		WithAuthenticator(&mockAuthenticator{name: "test-authn"}),
		WithUserService(&mockUserServicer{user: &user.User{ID: 11, Username: "carol", TenantID: tenantID, Lifecycle: user.LifecycleActive}}),
		WithRoleResolver(roles),
	)
	m.lookupSettle = service.SettlePolicy{Budget: budget, Attempt: time.Second, Poll: time.Millisecond}
	return m
}

func TestTenantOwner_WaitsOutElection(t *testing.T) {
	for _, tenantID := range []string{tenantid.System, "acme"} {
		t.Run(tenantID, func(t *testing.T) {
			roles := &electingRoles{
				roles: authtest.BuiltInRoles(t, tenantid.System, "acme"),
				errs:  []error{roleLookupTimeout(), roleLookupTimeout(), &service.NotLeaderError{ShardID: 1}},
			}
			m := newSettleOwnerMiddleware(t, tenantID, roles, 5*time.Second)
			id := &auth.Identity{Subject: "carol", TenantID: tenantID, Roles: []string{role.SystemRoleID(tenantID, role.RoleNameAdmin)}}
			owner, err := m.tenantOwner(context.Background(), id)
			if err != nil {
				t.Fatalf("tenantOwner during an election: %v", err)
			}
			if !owner {
				t.Fatal("the tenant's Admin must be decided owner once a leader serves")
			}
			if calls := roles.calls.Load(); calls < 4 {
				t.Fatalf("role store calls = %d, want at least 4: three election errors then the answer", calls)
			}
		})
	}
}

func TestTenantOwner_NonTransientErrorIsFinal(t *testing.T) {
	cause := errors.New("corrupt index")
	roles := &electingRoles{roles: authtest.BuiltInRoles(t, tenantid.System, "acme"), errs: []error{cause}}
	m := newSettleOwnerMiddleware(t, "acme", roles, 5*time.Second)
	id := &auth.Identity{Subject: "carol", TenantID: "acme", Roles: []string{role.SystemRoleID("acme", role.RoleNameAdmin)}}
	if _, err := m.tenantOwner(context.Background(), id); !errors.Is(err, cause) {
		t.Fatalf("want the store's error at once, got %v", err)
	}
	if calls := roles.calls.Load(); calls != 1 {
		t.Fatalf("role store calls = %d, want 1: a non-election error is never retried", calls)
	}
}

func TestTenantOwner_ElectionOutlastsBudget(t *testing.T) {
	errs := make([]error, 1<<16)
	for i := range errs {
		errs[i] = roleLookupTimeout()
	}
	roles := &electingRoles{roles: authtest.BuiltInRoles(t, tenantid.System, "acme"), errs: errs}
	m := newSettleOwnerMiddleware(t, "acme", roles, 50*time.Millisecond)
	id := &auth.Identity{Subject: "carol", TenantID: "acme", Roles: []string{role.SystemRoleID("acme", role.RoleNameAdmin)}}
	if _, err := m.tenantOwner(context.Background(), id); !errors.Is(err, quicraft.ErrTimeout) {
		t.Fatalf("want the election's error once the budget passes, got %v", err)
	}
}
