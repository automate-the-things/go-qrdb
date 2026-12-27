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
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/dao"
	"github.com/jeremyhahn/go-qrdb/pkg/group"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

func newGroupTestServer(t *testing.T) (*Server, user.UserServicer) {
	t.Helper()
	gen, err := dao.NewSnowflakeGenerator(1)
	if err != nil {
		t.Fatal(err)
	}
	users, err := user.NewStore(kvstore.NewMemoryKVStore(), gen)
	if err != nil {
		t.Fatal(err)
	}
	members, err := user.NewGroupMembership(users)
	if err != nil {
		t.Fatal(err)
	}
	groups, err := group.NewStore(kvstore.NewMemoryKVStore(), group.WithMemberRevoker(members))
	if err != nil {
		t.Fatal(err)
	}
	return NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithUserService(users), WithGroupService(groups)), users
}

func doGroupRequest(t *testing.T, h http.HandlerFunc, method, path string, body any, want int) *httptest.ResponseRecorder {
	t.Helper()
	var buf bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&buf).Encode(body); err != nil {
			t.Fatal(err)
		}
	}
	req := httptest.NewRequest(method, path, &buf)
	req.Header.Set("Content-Type", "application/json")
	req = req.WithContext(tenant.WithTenantID(context.Background(), "acme"))
	rec := httptest.NewRecorder()
	h(rec, req)
	if rec.Code != want {
		t.Fatalf("%s %s = %d (%s), want %d", method, path, rec.Code, rec.Body.String(), want)
	}
	return rec
}

func TestGroupHandlers_LifecycleAndMembership(t *testing.T) {
	s, users := newGroupTestServer(t)

	var g groupResponse
	rec := doGroupRequest(t, s.handleCreateGroup, http.MethodPost, "/groups", createGroupRequest{TenantID: "acme", Name: "eng"}, http.StatusCreated)
	if err := json.Unmarshal(rec.Body.Bytes(), &g); err != nil || g.ID == "" {
		t.Fatalf("create = %+v, %v", g, err)
	}
	doGroupRequest(t, s.handleCreateGroup, http.MethodPost, "/groups", createGroupRequest{TenantID: "acme", Name: "eng"}, http.StatusConflict)
	doGroupRequest(t, s.handleGroup, http.MethodGet, "/groups/"+g.ID, nil, http.StatusOK)
	doGroupRequest(t, s.handleGetGroupByName, http.MethodGet, "/groups/by-name?tenantID=acme&name=eng", nil, http.StatusOK)
	desc := "engineering"
	doGroupRequest(t, s.handleGroup, http.MethodPut, "/groups/"+g.ID, updateGroupRequest{Description: &desc}, http.StatusOK)

	var list listGroupsResponse
	rec = doGroupRequest(t, s.handleListGroups, http.MethodGet, "/groups/list?tenantID=acme", nil, http.StatusOK)
	if err := json.Unmarshal(rec.Body.Bytes(), &list); err != nil || list.Total != 1 || list.Groups[0].Description != desc {
		t.Fatalf("list = %+v, %v", list, err)
	}

	alice, err := users.CreateUser(context.Background(), &user.CreateUserRequest{WithoutEmailLoginKey: true, Username: "alice", TenantID: "acme"})
	if err != nil {
		t.Fatal(err)
	}
	doGroupRequest(t, s.handleAddGroupMember, http.MethodPost, "/groups/members/add", groupMemberRequest{UserID: group.MemberID(alice.ID), GroupID: g.ID}, http.StatusNoContent)
	var ms listGroupMembersResponse
	rec = doGroupRequest(t, s.handleListGroupMembers, http.MethodGet, fmt.Sprintf("/groups/members?groupID=%s", g.ID), nil, http.StatusOK)
	if err := json.Unmarshal(rec.Body.Bytes(), &ms); err != nil || len(ms.Members) != 1 || ms.Members[0].UserID != alice.ID {
		t.Fatalf("members = %+v, %v", ms, err)
	}
	// userID crosses the JSON wire as a decimal string (a JavaScript client
	// would round a uint64 JSON number above 2^53-1); a JSON number is refused.
	if wantCell := fmt.Sprintf(`"userID":"%d"`, alice.ID); !bytes.Contains(rec.Body.Bytes(), []byte(wantCell)) {
		t.Fatalf("members body = %s, want %s", rec.Body.String(), wantCell)
	}
	numeric := json.RawMessage(fmt.Sprintf(`{"userID":%d,"groupID":%q}`, alice.ID, g.ID))
	doGroupRequest(t, s.handleAddGroupMember, http.MethodPost, "/groups/members/add", numeric, http.StatusBadRequest)
	doGroupRequest(t, s.handleRemoveGroupMember, http.MethodPost, "/groups/members/remove", numeric, http.StatusBadRequest)
	// A service principal's record id names no user: it joins no group.
	principal := json.RawMessage(fmt.Sprintf(`{"userID":"7d9f2c5e-3a61-4b8e-9a51-0c6f2d1e8b47","groupID":%q}`, g.ID))
	rec = doGroupRequest(t, s.handleAddGroupMember, http.MethodPost, "/groups/members/add", principal, http.StatusBadRequest)
	if !bytes.Contains(rec.Body.Bytes(), []byte("only a user account joins a group")) {
		t.Fatalf("a service principal as a member = %s, want the typed refusal", rec.Body.String())
	}
	bigReq := httptest.NewRequest(http.MethodPost, "/groups/members/add", bytes.NewBufferString(fmt.Sprintf(`{"userID":"18446744073709551557","groupID":%q}`, g.ID)))
	bigReq.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	s.handleAddGroupMember(rec, bigReq.WithContext(tenant.WithTenantID(context.Background(), "acme")))
	if rec.Code == http.StatusBadRequest {
		t.Fatalf("a decimal-string uint64 above 2^53-1 was refused as malformed: %s", rec.Body.String())
	}
	doGroupRequest(t, s.handleRemoveGroupMember, http.MethodPost, "/groups/members/remove", groupMemberRequest{UserID: group.MemberID(alice.ID), GroupID: g.ID}, http.StatusNoContent)
	doGroupRequest(t, s.handleGroup, http.MethodDelete, "/groups/"+g.ID, nil, http.StatusNoContent)
	doGroupRequest(t, s.handleGroup, http.MethodGet, "/groups/"+g.ID, nil, http.StatusNotFound)
}

func TestGroupHandlers_NotConfigured(t *testing.T) {
	s := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0")
	doGroupRequest(t, s.handleCreateGroup, http.MethodPost, "/groups", createGroupRequest{Name: "eng"}, http.StatusNotImplemented)
}
