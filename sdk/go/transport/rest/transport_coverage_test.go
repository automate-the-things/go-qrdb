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

package rest

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ===========================================================================
// User CRUD
// ===========================================================================

func TestRESTCreateUser_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodPost, "/users"), func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, &transport.User{ID: 1, Username: "alice"})
	})
	user, err := rt.CreateUser(context.Background(), &transport.CreateUserRequest{WithoutEmailLoginKey: true, Username: "alice"})
	if err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	if user.ID != 1 || user.Username != "alice" {
		t.Fatalf("unexpected: %+v", user)
	}
}

func TestRESTCreateUser_ServerError(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodPost, "/users"), func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	})
	_, err := rt.CreateUser(context.Background(), &transport.CreateUserRequest{WithoutEmailLoginKey: true})
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestRESTCreateUser_Closed(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	_, err := rt.CreateUser(context.Background(), &transport.CreateUserRequest{WithoutEmailLoginKey: true})
	var ce *transport.ClosedError
	if !errors.As(err, &ce) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

func TestRESTGetUser_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodGet, "/users/1"), func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, &transport.User{ID: 1, Username: "alice"})
	})
	user, err := rt.GetUser(context.Background(), 1)
	if err != nil {
		t.Fatalf("GetUser: %v", err)
	}
	if user.ID != 1 {
		t.Fatalf("ID = %d", user.ID)
	}
}

func TestRESTGetUser_ServerError(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodGet, "/users/1"), func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	})
	_, err := rt.GetUser(context.Background(), 1)
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestRESTGetUser_Closed(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	_, err := rt.GetUser(context.Background(), 1)
	var ce *transport.ClosedError
	if !errors.As(err, &ce) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

func TestRESTGetUser_BadJSON(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodGet, "/users/1"), func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte("{not-json"))
	})
	_, err := rt.GetUser(context.Background(), 1)
	if err == nil {
		t.Fatal("expected JSON decode error")
	}
}

func TestRESTGetUserByUsername_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(pathPrefix(http.MethodGet, "/users/by-username/"), func(w http.ResponseWriter, r *http.Request) {
		if !strings.Contains(r.URL.RawQuery, "tenantID=t1") {
			t.Errorf("expected tenantID in query, got %q", r.URL.RawQuery)
		}
		writeJSON(w, &transport.User{ID: 1, Username: "alice"})
	})
	user, err := rt.GetUserByUsername(context.Background(), "t1", "alice")
	if err != nil {
		t.Fatalf("GetUserByUsername: %v", err)
	}
	if user.Username != "alice" {
		t.Fatalf("Username = %q", user.Username)
	}
}

func TestRESTGetUserByUsername_NoTenant(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(pathPrefix(http.MethodGet, "/users/by-username/"), func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, &transport.User{ID: 1, Username: "alice"})
	})
	if _, err := rt.GetUserByUsername(context.Background(), "", "alice"); err != nil {
		t.Fatalf("GetUserByUsername: %v", err)
	}
}

func TestRESTGetUserByUsername_Closed(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	_, err := rt.GetUserByUsername(context.Background(), "t1", "alice")
	var ce *transport.ClosedError
	if !errors.As(err, &ce) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

func TestRESTUpdateUser_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodPut, "/users/1"), func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, &transport.User{ID: 1, Username: "alice2"})
	})
	user, err := rt.UpdateUser(context.Background(), &transport.UpdateUserRequest{ID: 1})
	if err != nil {
		t.Fatalf("UpdateUser: %v", err)
	}
	if user.Username != "alice2" {
		t.Fatalf("Username = %q", user.Username)
	}
}

func TestRESTUpdateUser_Closed(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	_, err := rt.UpdateUser(context.Background(), &transport.UpdateUserRequest{ID: 1})
	var ce *transport.ClosedError
	if !errors.As(err, &ce) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

func TestRESTDeleteUser_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodDelete, "/users/1"), func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	if err := rt.DeleteUser(context.Background(), 1); err != nil {
		t.Fatalf("DeleteUser: %v", err)
	}
}

func TestRESTDeleteUser_Closed(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	err := rt.DeleteUser(context.Background(), 1)
	var ce *transport.ClosedError
	if !errors.As(err, &ce) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

func TestRESTListUsers_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(pathPrefix(http.MethodGet, "/users/list"), func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, &transport.ListUsersResponse{
			Users: []*transport.User{{ID: 1}},
			Total: 1,
		})
	})
	resp, err := rt.ListUsers(context.Background(), &transport.ListUsersRequest{TenantID: "t1", Page: 1, PageSize: 10})
	if err != nil {
		t.Fatalf("ListUsers: %v", err)
	}
	if resp.Total != 1 {
		t.Fatalf("Total = %d", resp.Total)
	}
}

func TestRESTListUsers_NoParams(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(pathPrefix(http.MethodGet, "/users/list"), func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, &transport.ListUsersResponse{})
	})
	if _, err := rt.ListUsers(context.Background(), &transport.ListUsersRequest{}); err != nil {
		t.Fatalf("ListUsers: %v", err)
	}
}

func TestRESTListUsers_ServerError(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(pathPrefix(http.MethodGet, "/users/list"), func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	})
	_, err := rt.ListUsers(context.Background(), &transport.ListUsersRequest{})
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestRESTListUsers_Closed(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	_, err := rt.ListUsers(context.Background(), &transport.ListUsersRequest{})
	var ce *transport.ClosedError
	if !errors.As(err, &ce) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

func TestRESTEnableUser_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodPost, "/users/1/enable"), func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	if err := rt.EnableUser(context.Background(), 1); err != nil {
		t.Fatalf("EnableUser: %v", err)
	}
}

func TestRESTEnableUser_Closed(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	err := rt.EnableUser(context.Background(), 1)
	var ce *transport.ClosedError
	if !errors.As(err, &ce) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

func TestRESTDisableUser_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodPost, "/users/1/disable"), func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	if err := rt.DisableUser(context.Background(), 1); err != nil {
		t.Fatalf("DisableUser: %v", err)
	}
}

func TestRESTDisableUser_Closed(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	err := rt.DisableUser(context.Background(), 1)
	var ce *transport.ClosedError
	if !errors.As(err, &ce) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

func TestRESTSuspendUnsuspendUser_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodPost, "/users/1/suspend"), func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	rs.handle(exactPath(http.MethodPost, "/users/1/unsuspend"), func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	if err := rt.SuspendUser(context.Background(), 1); err != nil {
		t.Fatalf("SuspendUser: %v", err)
	}
	if err := rt.UnsuspendUser(context.Background(), 1); err != nil {
		t.Fatalf("UnsuspendUser: %v", err)
	}
}

func TestRESTSuspendUnsuspendUser_NotFound(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	notFound := func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}
	rs.handle(exactPath(http.MethodPost, "/users/7/suspend"), notFound)
	rs.handle(exactPath(http.MethodPost, "/users/7/unsuspend"), notFound)
	for name, call := range map[string]func() error{
		"SuspendUser":   func() error { return rt.SuspendUser(context.Background(), 7) },
		"UnsuspendUser": func() error { return rt.UnsuspendUser(context.Background(), 7) },
	} {
		var unf *transport.UserNotFoundError
		if err := call(); !errors.As(err, &unf) {
			t.Errorf("%s: expected UserNotFoundError, got %T: %v", name, err, err)
		}
	}
}

func TestRESTSuspendUnsuspendUser_Closed(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	var ce *transport.ClosedError
	if err := rt.SuspendUser(context.Background(), 1); !errors.As(err, &ce) {
		t.Fatalf("SuspendUser: expected ClosedError, got %T", err)
	}
	if err := rt.UnsuspendUser(context.Background(), 1); !errors.As(err, &ce) {
		t.Fatalf("UnsuspendUser: expected ClosedError, got %T", err)
	}
}

// ===========================================================================
// Role CRUD
// ===========================================================================

func TestRESTCreateRole_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodPost, "/roles"), func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, &transport.Role{ID: "r1", Name: "admin"})
	})
	role, err := rt.CreateRole(context.Background(), &transport.CreateRoleRequest{Name: "admin"})
	if err != nil {
		t.Fatalf("CreateRole: %v", err)
	}
	if role.Name != "admin" {
		t.Fatalf("Name = %q", role.Name)
	}
}

func TestRESTCreateRole_ForwardsPreAssignedID(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	const wantID = "deterministic-admin-id"
	var gotID string
	rs.handle(exactPath(http.MethodPost, "/roles"), func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			ID   string `json:"id"`
			Name string `json:"name"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatalf("decode body: %v", err)
		}
		gotID = body.ID
		writeJSON(w, &transport.Role{ID: body.ID, Name: body.Name})
	})
	role, err := rt.CreateRole(context.Background(), &transport.CreateRoleRequest{
		ID:   wantID,
		Name: "admin",
	})
	if err != nil {
		t.Fatalf("CreateRole: %v", err)
	}
	if gotID != wantID {
		t.Errorf("wire body id: got %q, want %q", gotID, wantID)
	}
	if role.ID != wantID {
		t.Errorf("returned role ID: got %q, want %q", role.ID, wantID)
	}
}

func TestRESTCreateRole_EmptyIDOmitted(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	sawIDKey := false
	rs.handle(exactPath(http.MethodPost, "/roles"), func(w http.ResponseWriter, r *http.Request) {
		var raw map[string]any
		if err := json.NewDecoder(r.Body).Decode(&raw); err != nil {
			t.Fatalf("decode body: %v", err)
		}
		_, sawIDKey = raw["id"]
		writeJSON(w, &transport.Role{ID: "generated-uuid", Name: "admin"})
	})
	role, err := rt.CreateRole(context.Background(), &transport.CreateRoleRequest{Name: "admin"})
	if err != nil {
		t.Fatalf("CreateRole: %v", err)
	}
	if sawIDKey {
		t.Error("expected id to be omitted from wire body when empty")
	}
	if role.ID != "generated-uuid" {
		t.Errorf("returned role ID: got %q, want server-generated", role.ID)
	}
}

func TestRESTCreateRole_Closed(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	_, err := rt.CreateRole(context.Background(), &transport.CreateRoleRequest{})
	var ce *transport.ClosedError
	if !errors.As(err, &ce) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

func TestRESTGetRole_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodGet, "/roles/r1"), func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, &transport.Role{ID: "r1", Name: "admin"})
	})
	role, err := rt.GetRole(context.Background(), "r1")
	if err != nil {
		t.Fatalf("GetRole: %v", err)
	}
	if role.ID != "r1" {
		t.Fatalf("ID = %q", role.ID)
	}
}

func TestRESTGetRole_NotFound(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodGet, "/roles/r1"), func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	})
	_, err := rt.GetRole(context.Background(), "r1")
	var nfe *transport.RoleNotFoundError
	if !errors.As(err, &nfe) {
		t.Fatalf("expected RoleNotFoundError, got %T", err)
	}
}

func TestRESTGetRole_ServerError(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodGet, "/roles/r1"), func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	})
	_, err := rt.GetRole(context.Background(), "r1")
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestRESTGetRole_BadJSON(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodGet, "/roles/r1"), func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("{not-json"))
	})
	_, err := rt.GetRole(context.Background(), "r1")
	if err == nil {
		t.Fatal("expected JSON decode error")
	}
}

func TestRESTGetRole_Closed(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	_, err := rt.GetRole(context.Background(), "r1")
	var ce *transport.ClosedError
	if !errors.As(err, &ce) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

func TestRESTUpdateRole_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodPut, "/roles/r1"), func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, &transport.Role{ID: "r1", Name: "admin2"})
	})
	role, err := rt.UpdateRole(context.Background(), &transport.UpdateRoleRequest{ID: "r1"})
	if err != nil {
		t.Fatalf("UpdateRole: %v", err)
	}
	if role.Name != "admin2" {
		t.Fatalf("Name = %q", role.Name)
	}
}

// roleFieldUpdates holds the three states of the descriptive role fields in an
// update: left alone, cleared and replaced.
func roleFieldUpdates() map[string]*transport.UpdateRoleRequest {
	empty, name, text := "", "Résumé", "line 1\nline 2"
	return map[string]*transport.UpdateRoleRequest{
		"left alone": {ID: "r1", Name: "n"},
		"cleared": {
			ID: "r1", Attributes: map[string]string{}, DisplayName: &empty,
			Description: &empty, Metadata: map[string]string{},
		},
		"replaced": {
			ID: "r1", Attributes: map[string]string{"Cost Center": "42"}, DisplayName: &name,
			Description: &text, Metadata: map[string]string{"managed-by": "ops"},
		},
	}
}

// describedCreate is a create that sets each descriptive field.
func describedCreate() *transport.CreateRoleRequest {
	return &transport.CreateRoleRequest{
		Name: "n", TenantID: "t1", Permissions: []string{"kv:read"},
		Attributes: map[string]string{"a": "1"}, DisplayName: "shown", Description: "why",
		Metadata: map[string]string{"m": "2"},
	}
}

// assertDescribed compares the descriptive fields of a returned role with
// those of describedCreate.
func assertDescribed(t *testing.T, call string, got *transport.Role) {
	t.Helper()
	want := describedCreate()
	if !reflect.DeepEqual(got.Attributes, want.Attributes) || !reflect.DeepEqual(got.Metadata, want.Metadata) ||
		got.DisplayName != want.DisplayName || got.Description != want.Description {
		t.Errorf("%s returned %+v, want the descriptive fields of %+v", call, got, want)
	}
}

// assertWireFields compares the descriptive fields of a request body with the
// JSON of want, by wire name. A field left alone must be null or absent.
func assertWireFields(t *testing.T, body []byte, want map[string]any) {
	t.Helper()
	var raw map[string]any
	if err := json.Unmarshal(body, &raw); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	b, err := json.Marshal(want)
	if err != nil {
		t.Fatalf("encode want: %v", err)
	}
	var norm map[string]any
	if err := json.Unmarshal(b, &norm); err != nil {
		t.Fatalf("decode want: %v", err)
	}
	for name, w := range norm {
		if !reflect.DeepEqual(raw[name], w) {
			t.Errorf("body field %s = %#v, want %#v", name, raw[name], w)
		}
	}
}

func TestRESTRoleFields(t *testing.T) {
	tr, rs, _ := newExtTransport(t)
	bodies := make(chan []byte, 1)
	answer := func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read body: %v", err)
		}
		bodies <- body
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"r1","name":"n","attributes":{"a":"1"},"display_name":"shown","description":"why","metadata":{"m":"2"}}`))
	}
	rs.handle(exactPath(http.MethodPost, "/roles"), answer)
	rs.handle(exactPath(http.MethodPut, "/roles/r1"), answer)
	ctx := context.Background()

	c := describedCreate()
	created, err := tr.CreateRole(ctx, c)
	if err != nil {
		t.Fatalf("CreateRole: %v", err)
	}
	assertDescribed(t, "CreateRole", created)
	assertWireFields(t, <-bodies, map[string]any{
		"attributes": c.Attributes, "display_name": c.DisplayName, "description": c.Description, "metadata": c.Metadata,
	})

	for name, req := range roleFieldUpdates() {
		t.Run(name, func(t *testing.T) {
			updated, err := tr.UpdateRole(ctx, req)
			if err != nil {
				t.Fatalf("UpdateRole: %v", err)
			}
			assertDescribed(t, "UpdateRole", updated)
			assertWireFields(t, <-bodies, map[string]any{
				"attributes": req.Attributes, "display_name": req.DisplayName, "description": req.Description, "metadata": req.Metadata,
			})
		})
	}
}

func TestRESTUpdateRole_Closed(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	_, err := rt.UpdateRole(context.Background(), &transport.UpdateRoleRequest{ID: "r1"})
	var ce *transport.ClosedError
	if !errors.As(err, &ce) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

func TestRESTDeleteRole_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodDelete, "/roles/r1"), func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	if err := rt.DeleteRole(context.Background(), "r1"); err != nil {
		t.Fatalf("DeleteRole: %v", err)
	}
}

func TestRESTDeleteRole_NotFound(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodDelete, "/roles/r1"), func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "not found", http.StatusNotFound)
	})
	err := rt.DeleteRole(context.Background(), "r1")
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestRESTDeleteRole_Closed(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	err := rt.DeleteRole(context.Background(), "r1")
	var ce *transport.ClosedError
	if !errors.As(err, &ce) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

func TestRESTListRoles_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(pathPrefix(http.MethodGet, "/roles/list"), func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, &transport.ListRolesResponse{Roles: []*transport.Role{{ID: "r1"}}, Total: 1})
	})
	resp, err := rt.ListRoles(context.Background(), &transport.ListRolesRequest{TenantID: "t1", Page: 1, PageSize: 10})
	if err != nil {
		t.Fatalf("ListRoles: %v", err)
	}
	if resp.Total != 1 {
		t.Fatalf("Total = %d", resp.Total)
	}
}

func TestRESTListRoles_ServerError(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(pathPrefix(http.MethodGet, "/roles/list"), func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	})
	_, err := rt.ListRoles(context.Background(), &transport.ListRolesRequest{})
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestRESTListRoles_Closed(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	_, err := rt.ListRoles(context.Background(), &transport.ListRolesRequest{})
	var ce *transport.ClosedError
	if !errors.As(err, &ce) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

func TestRESTAssignRole_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	var captured transport.AssignRoleRequest
	rs.handle(exactPath(http.MethodPost, "/roles/assign"), func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&captured)
		w.WriteHeader(http.StatusOK)
	})
	if err := rt.AssignRole(context.Background(), 1, "r1"); err != nil {
		t.Fatalf("AssignRole: %v", err)
	}
	if captured.UserID != 1 || captured.RoleID != "r1" {
		t.Fatalf("captured = %+v", captured)
	}
}

func TestRESTAssignRole_Closed(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	err := rt.AssignRole(context.Background(), 1, "r1")
	var ce *transport.ClosedError
	if !errors.As(err, &ce) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

func TestRESTUnassignRole_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodPost, "/roles/unassign"), func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	if err := rt.UnassignRole(context.Background(), 1, "r1"); err != nil {
		t.Fatalf("UnassignRole: %v", err)
	}
}

func TestRESTUnassignRole_Closed(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	err := rt.UnassignRole(context.Background(), 1, "r1")
	var ce *transport.ClosedError
	if !errors.As(err, &ce) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

func TestRESTListPermissions_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodGet, "/permissions"), func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, &transport.ListPermissionsResponse{Categories: []*transport.PermissionCategory{{Name: "kv"}}})
	})
	resp, err := rt.ListPermissions(context.Background())
	if err != nil {
		t.Fatalf("ListPermissions: %v", err)
	}
	if len(resp.Categories) != 1 {
		t.Fatalf("got %d perms", len(resp.Categories))
	}
}

func TestRESTListPermissions_ServerError(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodGet, "/permissions"), func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	})
	_, err := rt.ListPermissions(context.Background())
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestRESTListPermissions_Closed(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	_, err := rt.ListPermissions(context.Background())
	var ce *transport.ClosedError
	if !errors.As(err, &ce) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

// ===========================================================================
// Cert operations
// ===========================================================================

func TestRESTIssueCert_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodPost, "/certs/issue"), func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, &transport.EnrolledCert{Serial: "001", CertPEM: "CERT"})
	})
	enrolled, err := rt.IssueCert(context.Background(), &transport.IssueCertRequest{Username: "alice", CSRPEM: "csr"})
	if err != nil {
		t.Fatalf("IssueCert: %v", err)
	}
	if enrolled.Serial != "001" {
		t.Fatalf("Serial = %q", enrolled.Serial)
	}
}

func TestRESTIssueCert_Closed(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	_, err := rt.IssueCert(context.Background(), &transport.IssueCertRequest{})
	var ce *transport.ClosedError
	if !errors.As(err, &ce) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

func TestRESTEnrollCert_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodPost, "/certs/enroll"), func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, &transport.EnrolledCert{Thumbprint: "thumb-1", CertPEM: "CERT"})
	})
	enrolled, err := rt.EnrollCert(context.Background(), &transport.EnrollCertRequest{Username: "alice", CertPEM: "CERT"})
	if err != nil {
		t.Fatalf("EnrollCert: %v", err)
	}
	if enrolled.Thumbprint != "thumb-1" {
		t.Fatalf("Thumbprint = %q", enrolled.Thumbprint)
	}
}

func TestRESTEnrollCert_Closed(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	_, err := rt.EnrollCert(context.Background(), &transport.EnrollCertRequest{})
	var ce *transport.ClosedError
	if !errors.As(err, &ce) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

func TestRESTRevokeCert_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodPost, "/certs/revoke"), func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, map[string]any{"status": "ok", "recordFound": true})
	})
	result, err := rt.RevokeCert(context.Background(), "001")
	if err != nil {
		t.Fatalf("RevokeCert: %v", err)
	}
	if !result.RecordFound {
		t.Fatal("RecordFound should be true")
	}
}

func TestRESTRevokeCert_DenyBySerial(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodPost, "/certs/revoke"), func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, map[string]any{"status": "ok", "recordFound": false})
	})
	result, err := rt.RevokeCert(context.Background(), "peer-serial")
	if err != nil {
		t.Fatalf("RevokeCert: %v", err)
	}
	if result.RecordFound {
		t.Fatal("RecordFound should be false for a deny-by-serial revocation")
	}
}

func TestRESTRevokeCert_Closed(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	_, err := rt.RevokeCert(context.Background(), "001")
	var ce *transport.ClosedError
	if !errors.As(err, &ce) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

func TestRESTListCerts_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(pathPrefix(http.MethodGet, "/certs/list"), func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, &transport.ListCertsResponse{Certs: []*transport.CertRecord{{Serial: "001"}}})
	})
	resp, err := rt.ListCerts(context.Background(), "t1")
	if err != nil {
		t.Fatalf("ListCerts: %v", err)
	}
	if len(resp.Certs) != 1 {
		t.Fatalf("got %d certs", len(resp.Certs))
	}
}

func TestRESTListCerts_NoTenant(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(pathPrefix(http.MethodGet, "/certs/list"), func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, &transport.ListCertsResponse{})
	})
	if _, err := rt.ListCerts(context.Background(), ""); err != nil {
		t.Fatalf("ListCerts: %v", err)
	}
}

func TestRESTListCerts_ServerError(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(pathPrefix(http.MethodGet, "/certs/list"), func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	})
	_, err := rt.ListCerts(context.Background(), "t1")
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestRESTListCerts_Closed(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	_, err := rt.ListCerts(context.Background(), "t1")
	var ce *transport.ClosedError
	if !errors.As(err, &ce) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

// ===========================================================================
// AuthFactor methods
// ===========================================================================

func TestRESTEnrollFactor_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	// The real server responds 201 Created (pkg/api/rest's handleAuthFactorEnroll),
	// not 200: WriteHeader must precede writeJSON's own Write.
	rs.handle(exactPath(http.MethodPost, "/v1/authfactors/pkcs11/enroll"), func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
		writeJSON(w, &transport.EnrollFactorResponse{EnrollmentID: "enr-1"})
	})
	resp, err := rt.EnrollFactor(context.Background(), &transport.EnrollFactorRequest{FactorName: "pkcs11"})
	if err != nil {
		t.Fatalf("EnrollFactor: %v", err)
	}
	if resp.EnrollmentID != "enr-1" {
		t.Fatalf("EnrollmentID = %q", resp.EnrollmentID)
	}
}

func TestRESTEnrollFactor_Closed(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	_, err := rt.EnrollFactor(context.Background(), &transport.EnrollFactorRequest{})
	var ce *transport.ClosedError
	if !errors.As(err, &ce) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

func TestRESTChallengeFactor_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodPost, "/v1/authfactors/enr-1/challenge"), func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, &transport.ChallengeFactorResponse{ChallengeID: "ch-1"})
	})
	resp, err := rt.ChallengeFactor(context.Background(), &transport.ChallengeFactorRequest{EnrollmentID: "enr-1"})
	if err != nil {
		t.Fatalf("ChallengeFactor: %v", err)
	}
	if resp.ChallengeID != "ch-1" {
		t.Fatalf("ChallengeID = %q", resp.ChallengeID)
	}
}

func TestRESTChallengeFactor_Closed(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	_, err := rt.ChallengeFactor(context.Background(), &transport.ChallengeFactorRequest{})
	var ce *transport.ClosedError
	if !errors.As(err, &ce) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

func TestRESTVerifyFactor_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodPost, "/v1/authfactors/ch-1/verify"), func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	if err := rt.VerifyFactor(context.Background(), &transport.VerifyFactorRequest{ChallengeID: "ch-1"}); err != nil {
		t.Fatalf("VerifyFactor: %v", err)
	}
}

func TestRESTVerifyFactor_Closed(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	err := rt.VerifyFactor(context.Background(), &transport.VerifyFactorRequest{})
	var ce *transport.ClosedError
	if !errors.As(err, &ce) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

func TestRESTListFactors_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(pathPrefix(http.MethodGet, "/v1/authfactors/list"), func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, &transport.ListFactorsResponse{Total: 1})
	})
	resp, err := rt.ListFactors(context.Background(), &transport.ListFactorsRequest{Subject: "alice"})
	if err != nil {
		t.Fatalf("ListFactors: %v", err)
	}
	if resp.Total != 1 {
		t.Fatalf("Total = %d", resp.Total)
	}
}

func TestRESTListFactors_NilRequest(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(pathPrefix(http.MethodGet, "/v1/authfactors/list"), func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, &transport.ListFactorsResponse{})
	})
	if _, err := rt.ListFactors(context.Background(), nil); err != nil {
		t.Fatalf("ListFactors: %v", err)
	}
}

func TestRESTListFactors_Closed(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	_, err := rt.ListFactors(context.Background(), &transport.ListFactorsRequest{})
	var ce *transport.ClosedError
	if !errors.As(err, &ce) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

func TestRESTRevokeFactor_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	// The real server responds 204 No Content (pkg/api/rest's handleAuthFactorRevoke).
	rs.handle(pathPrefix(http.MethodDelete, "/v1/authfactors/"), func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	if err := rt.RevokeFactor(context.Background(), &transport.RevokeFactorRequest{EnrollmentID: "enr-1"}); err != nil {
		t.Fatalf("RevokeFactor: %v", err)
	}
}

func TestRESTRevokeFactor_Closed(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	err := rt.RevokeFactor(context.Background(), &transport.RevokeFactorRequest{})
	var ce *transport.ClosedError
	if !errors.As(err, &ce) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

// ===========================================================================
// Audit
// ===========================================================================

func TestRESTQueryAudit_Success(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodGet, "/v1/audit/events"), func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, &transport.AuditPage{Total: 1})
	})
	resp, err := rt.QueryAudit(context.Background(), transport.AuditFilter{})
	if err != nil {
		t.Fatalf("QueryAudit: %v", err)
	}
	if resp.Total != 1 {
		t.Fatalf("Total = %d", resp.Total)
	}
}

func TestRESTQueryAudit_Closed(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	_, err := rt.QueryAudit(context.Background(), transport.AuditFilter{})
	var ce *transport.ClosedError
	if !errors.As(err, &ce) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}

func TestRESTVerifyChain_Verified(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodGet, "/v1/audit/verify"), func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, &transport.AuditVerifyResult{Verified: true, Files: 2, Records: 10, Genesis: true})
	})
	resp, err := rt.VerifyChain(context.Background())
	if err != nil {
		t.Fatalf("VerifyChain: %v", err)
	}
	if !resp.Verified || resp.Files != 2 || resp.Records != 10 {
		t.Fatalf("resp = %+v", resp)
	}
}

// TestRESTVerifyChain_ChainBroken asserts a 200 response with
// Verified=false decodes as a successful result, not an error.
func TestRESTVerifyChain_ChainBroken(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodGet, "/v1/audit/verify"), func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, &transport.AuditVerifyResult{Verified: false, Reason: "chain broken at index 3"})
	})
	resp, err := rt.VerifyChain(context.Background())
	if err != nil {
		t.Fatalf("expected a successful result carrying the verdict, got error: %v", err)
	}
	if resp.Verified {
		t.Error("expected Verified=false")
	}
	if resp.Reason == "" {
		t.Error("expected a non-empty Reason")
	}
}

func TestRESTVerifyChain_NotImplemented(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodGet, "/v1/audit/verify"), func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "not configured", http.StatusNotImplemented)
	})
	_, err := rt.VerifyChain(context.Background())
	var nie *transport.NotImplementedError
	if !errors.As(err, &nie) {
		t.Fatalf("expected *transport.NotImplementedError, got %v", err)
	}
}

func TestRESTVerifyChain_ServerError(t *testing.T) {
	rt, rs, _ := newExtTransport(t)
	rs.handle(exactPath(http.MethodGet, "/v1/audit/verify"), func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	})
	if _, err := rt.VerifyChain(context.Background()); err == nil {
		t.Fatal("expected error")
	}
}

func TestRESTVerifyChain_Closed(t *testing.T) {
	rt, _, _ := newExtTransport(t)
	_ = rt.Close()
	_, err := rt.VerifyChain(context.Background())
	var ce *transport.ClosedError
	if !errors.As(err, &ce) {
		t.Fatalf("expected ClosedError, got %T", err)
	}
}
