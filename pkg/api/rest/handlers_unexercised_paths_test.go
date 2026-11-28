package rest

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

func TestHandleVectorUpdateNamespace_Success(t *testing.T) {
	var got *service.UpdateNamespaceRequest
	srv := newVectorServer(&mockVectorService{
		updateNamespaceFn: func(_ context.Context, req *service.UpdateNamespaceRequest) (*service.UpdateNamespaceResponse, error) {
			got = req
			return &service.UpdateNamespaceResponse{Namespace: req.Namespace, RequiresRebuild: true, Timestamp: 1000, Success: true}, nil
		},
	})
	body := `{"namespace":"test-ns","dimension":8,"index_config":{"m":"16"},"metadata":{"owner":"alice"}}`
	req := httptest.NewRequest(http.MethodPost, "/vector/namespace/update", strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)
	assertStatus(t, rec, http.StatusOK)

	var resp vectorUpdateNamespaceResponse
	decodeJSON(t, rec, &resp)
	if !resp.Success || !resp.RequiresRebuild || resp.Namespace != "test-ns" || resp.Timestamp != 1000 {
		t.Fatalf("response = %+v, want success, rebuild, test-ns, 1000", resp)
	}
	if got == nil || got.Namespace != "test-ns" {
		t.Fatalf("service got %+v, want namespace test-ns", got)
	}
}

func TestHandleVectorUpdateNamespace_NilService(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0")
	req := httptest.NewRequest(http.MethodPost, "/vector/namespace/update", strings.NewReader(`{"namespace":"test-ns"}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)
	assertStatus(t, rec, http.StatusNotImplemented)
}

func TestHandleVectorUpdateNamespace_BadJSON(t *testing.T) {
	srv := newVectorServer(&mockVectorService{})
	req := httptest.NewRequest(http.MethodPost, "/vector/namespace/update", strings.NewReader("{bad"))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)
	assertStatus(t, rec, http.StatusBadRequest)
}

func TestHandleVectorUpdateNamespace_ServiceError(t *testing.T) {
	srv := newVectorServer(&mockVectorService{
		updateNamespaceFn: func(context.Context, *service.UpdateNamespaceRequest) (*service.UpdateNamespaceResponse, error) {
			return nil, &service.NamespaceNotFoundError{Namespace: "test-ns"}
		},
	})
	req := httptest.NewRequest(http.MethodPost, "/vector/namespace/update", strings.NewReader(`{"namespace":"test-ns"}`))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)
	assertStatus(t, rec, http.StatusNotFound)
}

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

	assertStatus(t, postAddObserver(t, srv, `{"shard_id":1,"replica_id":4,"address":"10.0.0.4:63001"}`), http.StatusNotImplemented)
}
