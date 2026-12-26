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
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// TestGroupHandlers_RefusalsAndPaging drives the group handlers' refusal
// branches (missing id or name, malformed paging, malformed body, unknown
// group, unsupported method) and the paging and role-replacing update paths
// against the real group store.
func TestGroupHandlers_RefusalsAndPaging(t *testing.T) {
	s, _ := newGroupTestServer(t)

	var g groupResponse
	rec := doGroupRequest(t, s.handleCreateGroup, http.MethodPost, "/groups", createGroupRequest{TenantID: "acme", Name: "ops"}, http.StatusCreated)
	if err := json.Unmarshal(rec.Body.Bytes(), &g); err != nil || g.ID == "" {
		t.Fatalf("create = %+v, %v", g, err)
	}

	// handleGroup.
	doGroupRequest(t, s.handleGroup, http.MethodGet, "/groups/", nil, http.StatusBadRequest)
	doGroupRequest(t, s.handleGroup, http.MethodPatch, "/groups/"+g.ID, nil, http.StatusMethodNotAllowed)
	doGroupRequest(t, s.handleGroup, http.MethodGet, "/groups/no-such-group", nil, http.StatusNotFound)
	doGroupRequest(t, s.handleGroup, http.MethodPut, "/groups/"+g.ID, json.RawMessage(`"not an object"`), http.StatusBadRequest)
	noRoles := []string{}
	doGroupRequest(t, s.handleGroup, http.MethodPut, "/groups/"+g.ID, updateGroupRequest{RoleIDs: &noRoles}, http.StatusOK)
	desc := "x"
	doGroupRequest(t, s.handleGroup, http.MethodPut, "/groups/no-such-group", updateGroupRequest{Description: &desc}, http.StatusNotFound)
	doGroupRequest(t, s.handleGroup, http.MethodDelete, "/groups/no-such-group", nil, http.StatusNotFound)

	// handleListGroups.
	doGroupRequest(t, s.handleListGroups, http.MethodGet, "/groups/list?tenantID=acme&page=x", nil, http.StatusBadRequest)
	doGroupRequest(t, s.handleListGroups, http.MethodGet, "/groups/list?tenantID=acme&pageSize=x", nil, http.StatusBadRequest)
	var list listGroupsResponse
	rec = doGroupRequest(t, s.handleListGroups, http.MethodGet, "/groups/list?tenantID=acme&page=1&pageSize=10", nil, http.StatusOK)
	if err := json.Unmarshal(rec.Body.Bytes(), &list); err != nil || list.Total != 1 {
		t.Fatalf("list = %+v, %v", list, err)
	}

	// handleGetGroupByName.
	doGroupRequest(t, s.handleGetGroupByName, http.MethodGet, "/groups/by-name?tenantID=acme", nil, http.StatusBadRequest)
	doGroupRequest(t, s.handleGetGroupByName, http.MethodGet, "/groups/by-name?tenantID=acme&name=nope", nil, http.StatusNotFound)

	// handleListGroupMembers.
	doGroupRequest(t, s.handleListGroupMembers, http.MethodGet, "/groups/members", nil, http.StatusBadRequest)
	doGroupRequest(t, s.handleListGroupMembers, http.MethodGet, "/groups/members?groupID=no-such-group", nil, http.StatusNotFound)
}

// observerAdminService is the package's mockAdminService plus
// service.ObserverMemberAdder, so POST /membership/add-observer reaches the
// adder; the plain mockAdminService is the unsupported case.
type observerAdminService struct {
	*mockAdminService
	addObserverFn func(ctx context.Context, shardID, replicaID uint64, addr, identity string) error
}

func (m *observerAdminService) AddObserverMember(ctx context.Context, shardID, replicaID uint64, addr, identity string) error {
	return m.addObserverFn(ctx, shardID, replicaID, addr, identity)
}

func postAddObserver(t *testing.T, srv *Server, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/membership/add-observer", strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)
	return rec
}

func TestHandler_MembershipAddObserver_OK(t *testing.T) {
	var gotShard, gotReplica uint64
	var gotAddr string
	admin := &observerAdminService{
		mockAdminService: &mockAdminService{},
		addObserverFn: func(_ context.Context, shardID, replicaID uint64, addr, _ string) error {
			gotShard, gotReplica, gotAddr = shardID, replicaID, addr
			return nil
		},
	}
	srv := NewServer(&mockKVService{}, admin, "127.0.0.1:0")

	rec := postAddObserver(t, srv, `{"shard_id":1,"replica_id":4,"address":"10.0.0.4:63001"}`)

	assertStatus(t, rec, http.StatusOK)
	if gotShard != 1 || gotReplica != 4 || gotAddr != "10.0.0.4:63001" {
		t.Fatalf("adder got (%d, %d, %q), want (1, 4, 10.0.0.4:63001)", gotShard, gotReplica, gotAddr)
	}
}

func TestHandler_MembershipAddObserver_BadBody(t *testing.T) {
	admin := &observerAdminService{
		mockAdminService: &mockAdminService{},
		addObserverFn: func(context.Context, uint64, uint64, string, string) error {
			t.Fatal("a malformed body must not reach the adder")
			return nil
		},
	}
	srv := NewServer(&mockKVService{}, admin, "127.0.0.1:0")

	assertStatus(t, postAddObserver(t, srv, `{bad`), http.StatusBadRequest)
}

func TestHandler_MembershipAddObserver_ServiceError(t *testing.T) {
	admin := &observerAdminService{
		mockAdminService: &mockAdminService{},
		addObserverFn: func(context.Context, uint64, uint64, string, string) error {
			return errors.New("add failed")
		},
	}
	srv := NewServer(&mockKVService{}, admin, "127.0.0.1:0")

	assertStatus(t, postAddObserver(t, srv, `{"shard_id":1,"replica_id":4,"address":"10.0.0.4:63001"}`), http.StatusInternalServerError)
}

func TestHandler_MembershipAddObserver_Unsupported(t *testing.T) {
	srv := NewServer(&mockKVService{}, &mockAdminService{}, "127.0.0.1:0")

	rec := postAddObserver(t, srv, `{"shard_id":1,"replica_id":4,"address":"10.0.0.4:63001"}`)
	assertStatus(t, rec, http.StatusNotImplemented)
	if body := rec.Body.String(); !strings.Contains(body, "adding an observer") {
		t.Fatalf("refusal %q does not name adding an observer", body)
	}
}
