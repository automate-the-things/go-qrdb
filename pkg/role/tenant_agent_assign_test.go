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

package role

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

// agentCtx returns a context whose principal holds roles and bindings.
func agentCtx(roles []string, bindings ...auth.RoleBinding) context.Context {
	return auth.WithIdentity(context.Background(), &auth.Identity{
		Subject:      "agent-1",
		Roles:        roles,
		RoleBindings: bindings,
	})
}

// TestValidateAssignable_TenantAgentAssignsNoBuiltIn: a principal holding the
// tenant-agent role and not Admin is refused every built-in role of its
// tenant, to another account and to itself (ruling 1876, item 436), whether
// it holds tenant-agent directly or through a binding in that tenant.
func TestValidateAssignable_TenantAgentAssignsNoBuiltIn(t *testing.T) {
	svc := newTestStore(t)
	seedBuiltIns(t, svc, "acme")
	agentID := SystemRoleID("acme", RoleNameTenantAgent)

	contexts := map[string]context.Context{
		"roles": agentCtx([]string{agentID}),
		"binding": agentCtx(nil,
			auth.RoleBinding{RoleID: agentID, TenantID: "acme"},
			auth.RoleBinding{RoleID: SystemRoleID("globex", RoleNameAdmin), TenantID: "globex"}),
	}
	// Every built-in the SPEC row names (owner ruling 1888, QR-10a).
	for _, roleName := range []string{RoleNameAdmin, RoleNameOperator, RoleNameUser, RoleNameSO, RoleNameTenantAgent} {
		builtInID := SystemRoleID("acme", roleName)
		for name, ctx := range contexts {
			for _, self := range []bool{false, true} {
				var err error
				if self {
					err = ValidateSelfAssignable(ctx, svc, nil, builtInID, "acme")
				} else {
					err = ValidateAssignable(ctx, svc, nil, builtInID, "acme")
				}
				var builtIn *TenantAgentBuiltInRoleError
				if !errors.As(err, &builtIn) {
					t.Fatalf("%s self=%v: assign built-in %s = %v, want *TenantAgentBuiltInRoleError", name, self, roleName, err)
				}
				if builtIn.RoleID != builtInID || builtIn.TenantID != "acme" || builtIn.Op != "assigned" {
					t.Errorf("%s self=%v %s: error = %+v", name, self, roleName, builtIn)
				}
				msg := err.Error()
				for _, want := range []string{builtInID, "permission denied", "cannot be assigned", "tenant acme"} {
					if !strings.Contains(msg, want) {
						t.Errorf("%s self=%v %s: message %q lacks %q", name, self, roleName, msg, want)
					}
				}
			}
		}
	}
}

// TestValidateAssignable_TenantAgentWithAdminAssignsBuiltIn: holding Admin
// beside tenant-agent lifts the refusal.
func TestValidateAssignable_TenantAgentWithAdminAssignsBuiltIn(t *testing.T) {
	svc := newTestStore(t)
	seedBuiltIns(t, svc, "acme")
	ctx := agentCtx([]string{SystemRoleID("acme", RoleNameTenantAgent), SystemRoleID("acme", RoleNameAdmin)})

	if err := ValidateAssignable(ctx, svc, nil, SystemRoleID("acme", RoleNameUser), "acme"); err != nil {
		t.Fatalf("tenant-agent+admin assigns built-in user = %v, want nil", err)
	}
}

// TestValidateAssignable_TenantAgentAssignsCustomRole: a custom role is not
// refused to the tenant-agent by the built-in rule.
func TestValidateAssignable_TenantAgentAssignsCustomRole(t *testing.T) {
	svc := newTestStore(t)
	seedBuiltIns(t, svc, "acme")
	custom := createTestRole(t, svc, "acme-readers", "acme")
	ctx := agentCtx([]string{SystemRoleID("acme", RoleNameTenantAgent)})

	if err := ValidateAssignable(ctx, svc, nil, custom.ID, "acme"); err != nil {
		t.Fatalf("tenant-agent assigns custom role = %v, want nil", err)
	}
	if err := ValidateSelfAssignable(ctx, svc, nil, custom.ID, "acme"); err != nil {
		t.Fatalf("tenant-agent self-assigns custom role = %v, want nil", err)
	}
}

// TestHoldsTenantAgentWithoutAdmin covers each answer of the predicate.
func TestHoldsTenantAgentWithoutAdmin(t *testing.T) {
	ctx := context.Background()
	agentID := SystemRoleID("acme", RoleNameTenantAgent)

	// Without the tenant-agent id the resolver is not consulted: a nil one
	// does not fail.
	if got, err := HoldsTenantAgentWithoutAdmin(ctx, nil, "acme", []string{SystemRoleID("acme", RoleNameUser)}); got || err != nil {
		t.Fatalf("no tenant-agent id = %v, %v; want false, nil", got, err)
	}

	// With the id, a missing resolver is an error the caller denies on.
	var required *ResolverRequiredError
	if _, err := HoldsTenantAgentWithoutAdmin(ctx, nil, "acme", []string{agentID}); !errors.As(err, &required) {
		t.Fatalf("nil resolver = %v, want *ResolverRequiredError", err)
	}

	// A tenant with no tenant-agent role seeded: the id grants nothing.
	empty := newTestStore(t)
	if got, err := HoldsTenantAgentWithoutAdmin(ctx, empty, "acme", []string{agentID}); got || err != nil {
		t.Fatalf("unseeded tenant = %v, %v; want false, nil", got, err)
	}

	svc := newTestStore(t)
	seedBuiltIns(t, svc, "acme")
	if got, err := HoldsTenantAgentWithoutAdmin(ctx, svc, "acme", []string{agentID}); !got || err != nil {
		t.Fatalf("tenant-agent only = %v, %v; want true, nil", got, err)
	}
	if got, err := HoldsTenantAgentWithoutAdmin(ctx, svc, "acme", []string{agentID, SystemRoleID("acme", RoleNameAdmin)}); got || err != nil {
		t.Fatalf("tenant-agent and admin = %v, %v; want false, nil", got, err)
	}
}

// TestTenantAgentScopeError_Message: the scope refusal names the role, the
// tenant and the rule.
func TestTenantAgentScopeError_Message(t *testing.T) {
	e := &TenantAgentScopeError{RoleID: "r-1", TenantID: "acme"}
	msg := e.Error()
	for _, want := range []string{"r-1", "only within a non-system tenant", "tenant acme"} {
		if !strings.Contains(msg, want) {
			t.Errorf("message %q lacks %q", msg, want)
		}
	}
}

// nameFaultServicer is the real store with one role name's by-name lookup
// failing, as an unavailable store would.
type nameFaultServicer struct {
	RoleServicer
	failName string
	err      error
}

func (s nameFaultServicer) GetRoleByName(ctx context.Context, tenantID, name string) (*Role, error) {
	if name == s.failName {
		return nil, s.err
	}
	return s.RoleServicer.GetRoleByName(ctx, tenantID, name)
}

// TestValidateAssignable_TenantAgentLookupFailureDenies: when the store
// cannot say whether the caller holds tenant-agent or Admin, the built-in
// assignment is refused with that failure, never admitted.
func TestValidateAssignable_TenantAgentLookupFailureDenies(t *testing.T) {
	store := newTestStore(t)
	seedBuiltIns(t, store, "acme")
	ctx := agentCtx([]string{SystemRoleID("acme", RoleNameTenantAgent)})
	unavailable := errors.New("role store unavailable")

	for _, name := range []string{RoleNameTenantAgent, RoleNameAdmin} {
		svc := nameFaultServicer{RoleServicer: store, failName: name, err: unavailable}
		err := ValidateAssignable(ctx, svc, nil, SystemRoleID("acme", RoleNameUser), "acme")
		if !errors.Is(err, unavailable) {
			t.Fatalf("lookup of %s fails: ValidateAssignable = %v, want %v", name, err, unavailable)
		}
		got, err := HoldsTenantAgentWithoutAdmin(ctx, svc, "acme", []string{SystemRoleID("acme", RoleNameTenantAgent)})
		if got || !errors.Is(err, unavailable) {
			t.Fatalf("lookup of %s fails: HoldsTenantAgentWithoutAdmin = %v, %v; want false, %v", name, got, err, unavailable)
		}
	}
}
