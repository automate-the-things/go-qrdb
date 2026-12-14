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

package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// featureWithdrawAdmin is an admin double implementing
// service.FeatureWithdrawer, recording the feature it was asked to withdraw.
type featureWithdrawAdmin struct {
	mockAdminService
	called bool
	got    feature.Feature
	resp   *service.FeatureWithdrawal
	err    error
}

var _ service.FeatureWithdrawer = (*featureWithdrawAdmin)(nil)

func (a *featureWithdrawAdmin) WithdrawFeature(_ context.Context, f feature.Feature) (*service.FeatureWithdrawal, error) {
	a.called = true
	a.got = f
	return a.resp, a.err
}

func serveWithdrawFeature(t *testing.T, srv *Server, body string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	srv.server.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/admin/features/withdraw", strings.NewReader(body)))
	return rec
}

func withdrawServer(admin service.AdminServicer) *Server {
	return NewServer(&mockKVService{}, admin, "127.0.0.1:0")
}

func TestHandler_WithdrawFeature_ReturnsTheDecision(t *testing.T) {
	admin := &featureWithdrawAdmin{resp: &service.FeatureWithdrawal{
		NodeID: "node-a", Feature: "upgrade-probe", Decision: "withdrawn", WithdrawnBy: []uint64{1},
	}}
	rec := serveWithdrawFeature(t, withdrawServer(admin), `{"feature":"upgrade-probe"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d body=%q", rec.Code, rec.Body.String())
	}
	if admin.got != "upgrade-probe" {
		t.Fatalf("service asked to withdraw %q, want upgrade-probe", admin.got)
	}
	var out struct {
		NodeID      string   `json:"node_id"`
		Feature     string   `json:"feature"`
		Decision    string   `json:"decision"`
		WithdrawnBy []uint64 `json:"withdrawn_by"`
	}
	if err := json.NewDecoder(rec.Body).Decode(&out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if out.NodeID != "node-a" || out.Feature != "upgrade-probe" || out.Decision != "withdrawn" || !slices.Equal(out.WithdrawnBy, []uint64{1}) {
		t.Fatalf("body = %+v", out)
	}
}

func TestHandler_WithdrawFeature_Refusals(t *testing.T) {
	cases := []struct {
		name   string
		err    error
		status int
		reason string
	}{
		{"committed activation", &featuregate.WithdrawActivatedError{Feature: "guarded-writes"}, http.StatusConflict, featuregate.ReasonWithdrawActivated},
		{"feature not gated", &featuregate.UnknownFeatureError{Feature: "nope"}, http.StatusBadRequest, featuregate.ReasonUnknownFeature},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := serveWithdrawFeature(t, withdrawServer(&featureWithdrawAdmin{err: tc.err}), `{"feature":"x"}`)
			if rec.Code != tc.status {
				t.Fatalf("status = %d body=%q, want %d", rec.Code, rec.Body.String(), tc.status)
			}
			if body := rec.Body.String(); !strings.Contains(body, tc.reason) || !strings.Contains(body, tc.err.Error()) {
				t.Fatalf("body = %s, want the reason %s and the refusal's message", body, tc.reason)
			}
		})
	}

	malformed := &featureWithdrawAdmin{}
	if rec := serveWithdrawFeature(t, withdrawServer(malformed), `{`); rec.Code != http.StatusBadRequest {
		t.Fatalf("malformed body: status = %d, want 400", rec.Code)
	}
	if malformed.called {
		t.Fatal("a malformed body reached the service")
	}
	if rec := serveWithdrawFeature(t, withdrawServer(&mockAdminService{}), `{"feature":"x"}`); rec.Code != http.StatusNotImplemented {
		t.Fatalf("admin without the capability: status = %d, want 501", rec.Code)
	}
}

// TestHandler_WithdrawFeature_RequiresItsPermission pins the route to
// admin:feature_withdraw: a caller holding the other admin permissions is
// refused before the service is reached, and the permission alone opens it.
func TestHandler_WithdrawFeature_RequiresItsPermission(t *testing.T) {
	serve := func(authz *permAuthorizer) (*featureWithdrawAdmin, *httptest.ResponseRecorder) {
		admin := &featureWithdrawAdmin{resp: &service.FeatureWithdrawal{Decision: "withdrawn"}}
		caller := &certScopeAuthenticator{}
		caller.as("acme", "mallory")
		mw := authmw.New(authz, authmw.WithRoleResolver(authtest.BuiltInRoles(t)), authmw.WithAuthenticator(caller))
		srv := NewServer(&mockKVService{}, admin, "127.0.0.1:0", WithAuthMiddleware(mw))
		return admin, serveWithdrawFeature(t, srv, `{"feature":"upgrade-probe"}`)
	}

	admin, rec := serve(grantOnly(permission.AdminStateHash, permission.AdminStatus))
	if rec.Code != http.StatusForbidden {
		t.Fatalf("without admin:feature_withdraw: status = %d body=%q, want 403", rec.Code, rec.Body.String())
	}
	if admin.called {
		t.Fatal("a caller without admin:feature_withdraw reached the service")
	}

	admin, rec = serve(grantOnly(permission.AdminFeatureWithdraw))
	if rec.Code != http.StatusOK || !admin.called {
		t.Fatalf("with admin:feature_withdraw: status = %d body=%q called=%v, want 200 and a service call", rec.Code, rec.Body.String(), admin.called)
	}
}


// TestHandler_WithdrawFeature_IsAudited pins the audit record of a withdrawal:
// the authorization of admin:feature_withdraw lands in the audit log for a
// caller who is refused and for one who withdraws.
func TestHandler_WithdrawFeature_IsAudited(t *testing.T) {
	serve := func(authz *permAuthorizer) (*featureWithdrawAdmin, []audit.AuditEvent) {
		admin := &featureWithdrawAdmin{resp: &service.FeatureWithdrawal{Decision: "withdrawn"}}
		caller := &certScopeAuthenticator{}
		caller.as("acme", "mallory")
		ring := audit.NewRingBuffer(16)
		mw := authmw.New(authz, authmw.WithRoleResolver(authtest.BuiltInRoles(t)), authmw.WithAuthenticator(caller),
			authmw.WithAuditLogger(audit.NewDecisionLogger(ring)))
		srv := NewServer(&mockKVService{}, admin, "127.0.0.1:0", WithAuthMiddleware(mw))
		serveWithdrawFeature(t, srv, `{"feature":"upgrade-probe"}`)
		return admin, ring.Snapshot()
	}
	recorded := func(events []audit.AuditEvent, outcome string) bool {
		return slices.ContainsFunc(events, func(ev audit.AuditEvent) bool {
			return ev.Action == "auth.authorize" && ev.Resource == permission.AdminFeatureWithdraw.String() &&
				ev.Actor == "mallory" && strings.HasPrefix(ev.Outcome, outcome)
		})
	}

	admin, events := serve(grantOnly(permission.AdminFeatureWithdraw))
	if !admin.called {
		t.Fatal("a caller with admin:feature_withdraw did not reach the service")
	}
	if !recorded(events, audit.ResultSuccess) {
		t.Fatalf("withdrawal left no allowed admin:feature_withdraw audit record: %+v", events)
	}

	admin, events = serve(grantOnly(permission.AdminStatus))
	if admin.called {
		t.Fatal("a caller without admin:feature_withdraw reached the service")
	}
	if !recorded(events, audit.ResultDenied) {
		t.Fatalf("refused withdrawal left no denied admin:feature_withdraw audit record: %+v", events)
	}
}
