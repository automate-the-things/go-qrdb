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

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// joinRequestAdmin adds the join-request approval and join-identity retirement
// capabilities to the mock admin service, recording what each call received.
type joinRequestAdmin struct {
	mockAdminService
	pending []*service.PendingJoinRequest
	err     error

	gotID, gotNodeID, gotReason string
}

var (
	_ service.JoinRequestReviewer = (*joinRequestAdmin)(nil)
	_ service.JoinIdentityRetirer = (*joinRequestAdmin)(nil)
)

func (a *joinRequestAdmin) ListPendingJoinRequests(context.Context) ([]*service.PendingJoinRequest, error) {
	return a.pending, a.err
}

func (a *joinRequestAdmin) ApproveJoinRequest(_ context.Context, id, nodeID string) error {
	a.gotID, a.gotNodeID = id, nodeID
	return a.err
}

func (a *joinRequestAdmin) RejectJoinRequest(_ context.Context, id, reason string) error {
	a.gotID, a.gotReason = id, reason
	return a.err
}

func (a *joinRequestAdmin) RetireJoinIdentity(_ context.Context, nodeID, reason string) error {
	a.gotNodeID, a.gotReason = nodeID, reason
	return a.err
}

// callJoinRequest invokes handler on a server whose admin service is admin.
func callJoinRequest(admin service.AdminServicer, handler func(*Server) http.HandlerFunc, body string) *httptest.ResponseRecorder {
	srv := NewServer(&mockKVService{}, admin, "127.0.0.1:0")
	rec := httptest.NewRecorder()
	handler(srv)(rec, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body)))
	return rec
}

var joinRequestHandlers = map[string]func(*Server) http.HandlerFunc{
	"list":    func(s *Server) http.HandlerFunc { return s.handleListPendingJoinRequests },
	"approve": func(s *Server) http.HandlerFunc { return s.handleApproveJoinRequest },
	"reject":  func(s *Server) http.HandlerFunc { return s.handleRejectJoinRequest },
	"retire":  func(s *Server) http.HandlerFunc { return s.handleRetireJoinIdentity },
}

func TestHandler_JoinRequest_UnsupportedAdminIsNotImplemented(t *testing.T) {
	for name, h := range joinRequestHandlers {
		t.Run(name, func(t *testing.T) {
			rec := callJoinRequest(&mockAdminService{}, h, `{}`)
			if rec.Code != http.StatusNotImplemented {
				t.Fatalf("status = %d body=%q, want 501", rec.Code, rec.Body.String())
			}
		})
	}
}

func TestHandler_JoinRequest_ServiceErrorIsNotOK(t *testing.T) {
	for name, h := range joinRequestHandlers {
		t.Run(name, func(t *testing.T) {
			rec := callJoinRequest(&joinRequestAdmin{err: errors.New("boom")}, h, `{"id":"r1"}`)
			if rec.Code < http.StatusBadRequest {
				t.Fatalf("status = %d, want an error status", rec.Code)
			}
		})
	}
}

func TestHandler_JoinRequest_MalformedBodyIsBadRequest(t *testing.T) {
	for _, name := range []string{"approve", "reject", "retire"} {
		t.Run(name, func(t *testing.T) {
			rec := callJoinRequest(&joinRequestAdmin{}, joinRequestHandlers[name], `{`)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d body=%q, want 400", rec.Code, rec.Body.String())
			}
		})
	}
}

func TestHandler_ListPendingJoinRequests_RendersEachRequest(t *testing.T) {
	admin := &joinRequestAdmin{pending: []*service.PendingJoinRequest{
		{ID: "r1", NodeURI: "spiffe://db.example.com/node/a"},
		{ID: "r2", NodeURI: "spiffe://db.example.com/node/b"},
	}}
	rec := callJoinRequest(admin, joinRequestHandlers["list"], ``)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d body=%q, want 200", rec.Code, rec.Body.String())
	}
	var out listPendingJoinRequestsResponse
	if err := json.NewDecoder(rec.Body).Decode(&out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(out.Requests) != 2 || out.Requests[0].ID != "r1" || out.Requests[1].NodeURI != "spiffe://db.example.com/node/b" {
		t.Fatalf("requests = %+v", out.Requests)
	}
}

func TestHandler_ListPendingJoinRequests_EmptyIsEmptyList(t *testing.T) {
	rec := callJoinRequest(&joinRequestAdmin{}, joinRequestHandlers["list"], ``)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), `[]`) {
		t.Fatalf("body = %q, want an empty requests list", rec.Body.String())
	}
}

func TestHandler_JoinRequest_DecisionsReachTheService(t *testing.T) {
	for _, tc := range []struct {
		name, body                   string
		wantID, wantNode, wantReason string
	}{
		{"approve", `{"id":"r1","node_id":"n1"}`, "r1", "n1", ""},
		{"reject", `{"id":"r2","reason":"unknown host"}`, "r2", "", "unknown host"},
		{"retire", `{"node_id":"n3","reason":"decommissioned"}`, "", "n3", "decommissioned"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			admin := &joinRequestAdmin{}
			rec := callJoinRequest(admin, joinRequestHandlers[tc.name], tc.body)
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d body=%q, want 200", rec.Code, rec.Body.String())
			}
			if admin.gotID != tc.wantID || admin.gotNodeID != tc.wantNode || admin.gotReason != tc.wantReason {
				t.Fatalf("service got (%q,%q,%q), want (%q,%q,%q)",
					admin.gotID, admin.gotNodeID, admin.gotReason, tc.wantID, tc.wantNode, tc.wantReason)
			}
		})
	}
}
