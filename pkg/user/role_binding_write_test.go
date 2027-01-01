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

package user

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// createInTenant creates a user in tenantID and returns it.
func createInTenant(t *testing.T, svc UserServicer, tenantID, username string) *User {
	t.Helper()
	u, err := svc.CreateUser(context.Background(), &CreateUserRequest{
		Username: username,
		Email:    username + "@example.com",
		TenantID: tenantID,
	})
	if err != nil {
		t.Fatalf("CreateUser(%s/%s): %v", tenantID, username, err)
	}
	return u
}

// A binding grants only when the request targets the tenant it names, and a
// non-system identity is refused every request outside its own tenant before
// a binding is consulted. A binding naming another tenant on such a user can
// therefore never grant anything: it is refused at write, not stored dead.
func TestUpdateUser_CrossTenantBindingOnTenantUserRefused(t *testing.T) {
	svc := newTestStore(t)
	ctx := context.Background()
	u := createInTenant(t, svc, "acme", "alice")

	_, err := svc.UpdateUser(ctx, &UpdateUserRequest{
		ID:           u.ID,
		RoleBindings: []RoleBinding{{RoleID: "admin", TenantID: "globex"}},
	})
	var be *RoleBindingTenantError
	if !errors.As(err, &be) {
		t.Fatalf("expected *RoleBindingTenantError, got %T: %v", err, err)
	}
	if be.UserTenantID != "acme" || be.BindingTenantID != "globex" {
		t.Errorf("error fields: got user=%q binding=%q", be.UserTenantID, be.BindingTenantID)
	}

	got, gerr := svc.GetUser(ctx, u.ID)
	if gerr != nil {
		t.Fatalf("GetUser: %v", gerr)
	}
	if len(got.RoleBindings) != 0 {
		t.Errorf("refused write was stored: %+v", got.RoleBindings)
	}
}

// The system tenant (the empty binding tenant normalizes onto it too) is not
// the tenant-A user's own tenant, so it is equally dead.
func TestUpdateUser_SystemBindingOnTenantUserRefused(t *testing.T) {
	svc := newTestStore(t)
	u := createInTenant(t, svc, "acme", "alice")

	for _, bt := range []string{"", tenantid.System} {
		_, err := svc.UpdateUser(context.Background(), &UpdateUserRequest{
			ID:           u.ID,
			RoleBindings: []RoleBinding{{RoleID: "admin", TenantID: bt}},
		})
		var be *RoleBindingTenantError
		if !errors.As(err, &be) {
			t.Fatalf("binding tenant %q: expected *RoleBindingTenantError, got %T: %v", bt, err, err)
		}
		if be.BindingTenantID != tenantid.System {
			t.Errorf("binding tenant %q: error names %q, want the normalized %q", bt, be.BindingTenantID, tenantid.System)
		}
	}
}

// A binding in the user's own tenant is redundant with RoleIDs but live, so
// it is accepted.
func TestUpdateUser_OwnTenantBindingOnTenantUserAccepted(t *testing.T) {
	svc := newTestStore(t)
	u := createInTenant(t, svc, "acme", "alice")

	got, err := svc.UpdateUser(context.Background(), &UpdateUserRequest{
		ID:           u.ID,
		RoleBindings: []RoleBinding{{RoleID: "operator", TenantID: "acme"}},
	})
	if err != nil {
		t.Fatalf("UpdateUser: %v", err)
	}
	want := []RoleBinding{{RoleID: "operator", TenantID: "acme"}}
	if !reflect.DeepEqual(got.RoleBindings, want) {
		t.Errorf("RoleBindings: got %+v, want %+v", got.RoleBindings, want)
	}
}

// A system-tenant user may act in any tenant, so a binding naming another
// tenant is exactly the cross-tenant grant bindings exist to express.
// A RoleBinding names only its holder's own tenant, the system tenant
// included, so no binding grants anything outside its holder's tenant. A
// system-tenant user's binding naming a tenant is refused at write exactly
// as a tenant user's is.
func TestUpdateUser_CrossTenantBindingOnSystemUserRefused(t *testing.T) {
	svc := newTestStore(t)
	ctx := context.Background()
	u := createInTenant(t, svc, tenantid.System, "ops")

	_, err := svc.UpdateUser(ctx, &UpdateUserRequest{
		ID:           u.ID,
		RoleBindings: []RoleBinding{{RoleID: "admin", TenantID: "acme"}},
	})
	var be *RoleBindingTenantError
	if !errors.As(err, &be) {
		t.Fatalf("expected *RoleBindingTenantError, got %T: %v", err, err)
	}
	if be.UserTenantID != tenantid.System || be.BindingTenantID != "acme" {
		t.Errorf("error fields: got user=%q binding=%q", be.UserTenantID, be.BindingTenantID)
	}

	got, gerr := svc.GetUser(ctx, u.ID)
	if gerr != nil {
		t.Fatalf("GetUser: %v", gerr)
	}
	if len(got.RoleBindings) != 0 {
		t.Errorf("refused write was stored: %+v", got.RoleBindings)
	}
}

// The read side compares a binding's TenantID with the normalized target
// tenant, so a binding stored as "" would never match anything. It is
// normalized on write, and the caller's request slice is not mutated.
func TestUpdateUser_BindingTenantNormalizedOnWrite(t *testing.T) {
	svc := newTestStore(t)
	ctx := context.Background()
	u := createInTenant(t, svc, tenantid.System, "ops")

	req := &UpdateUserRequest{
		ID:           u.ID,
		RoleBindings: []RoleBinding{{RoleID: "admin", TenantID: ""}, {RoleID: "auditor", TenantID: tenantid.System}},
	}
	if _, err := svc.UpdateUser(ctx, req); err != nil {
		t.Fatalf("UpdateUser: %v", err)
	}
	got, err := svc.GetUser(ctx, u.ID)
	if err != nil {
		t.Fatalf("GetUser: %v", err)
	}
	want := []RoleBinding{{RoleID: "admin", TenantID: tenantid.System}, {RoleID: "auditor", TenantID: tenantid.System}}
	if !reflect.DeepEqual(got.RoleBindings, want) {
		t.Errorf("stored RoleBindings: got %+v, want %+v", got.RoleBindings, want)
	}
	if req.RoleBindings[0].TenantID != "" {
		t.Errorf("request slice mutated: %+v", req.RoleBindings)
	}
}

func TestRoleBindingTenantError_Message(t *testing.T) {
	e := &RoleBindingTenantError{UserID: 7, UserTenantID: "acme", BindingTenantID: "globex"}
	want := "user: role binding in tenant globex refused for user 7 of tenant acme: a role binding may name only its holder's own tenant"
	if e.Error() != want {
		t.Errorf("Error():\n got %q\nwant %q", e.Error(), want)
	}
}
