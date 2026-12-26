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
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
)

// descriptiveRESTServer returns a server over the REAL seal-disabled tenant
// service holding one tenant, "acme".
func descriptiveRESTServer(t *testing.T) *Server {
	t.Helper()
	svc, err := tenant.NewKVTenantService(kvstoretest.NewGuardedMemoryStore(), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.CreateTenant(context.Background(), "acme", "Acme", tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
		t.Fatal(err)
	}
	return newTenantServer(svc)
}

// restTenantCall dispatches method on /v1/tenants/acme with body and returns
// the recorder.
func restTenantCall(srv *Server, method, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, "/v1/tenants/acme", strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)
	return rec
}

// restTenantGet reads tenant "acme" back through GET.
func restTenantGet(t *testing.T, srv *Server) tenantResponse {
	t.Helper()
	rec := restTenantCall(srv, http.MethodGet, "")
	assertStatus(t, rec, http.StatusOK)
	var resp tenantResponse
	decodeJSON(t, rec, &resp)
	return resp
}

func TestHandleUpdateTenant_DescriptionAndMetadataRoundTrip(t *testing.T) {
	srv := descriptiveRESTServer(t)
	want := map[string]string{"env": "prod", "team": "storage"}

	rec := restTenantCall(srv, http.MethodPut, `{"description":"Acme production","metadata":{"env":"prod","team":"storage"}}`)
	assertStatus(t, rec, http.StatusOK)
	got := restTenantGet(t, srv)
	if got.Description != "Acme production" || !maps.Equal(got.Metadata, want) {
		t.Fatalf("get = description %q, metadata %v; want %q, %v", got.Description, got.Metadata, "Acme production", want)
	}

	// Absent fields, and a null metadata, leave the stored values unchanged.
	rec = restTenantCall(srv, http.MethodPut, `{"name":"Acme Inc","metadata":null}`)
	assertStatus(t, rec, http.StatusOK)
	got = restTenantGet(t, srv)
	if got.Description != "Acme production" || !maps.Equal(got.Metadata, want) {
		t.Fatalf("rename changed descriptive fields: %q, %v", got.Description, got.Metadata)
	}
}

func TestHandleUpdateTenant_EmptyMetadataObjectClears(t *testing.T) {
	srv := descriptiveRESTServer(t)
	assertStatus(t, restTenantCall(srv, http.MethodPut, `{"description":"to clear","metadata":{"env":"prod"}}`), http.StatusOK)

	rec := restTenantCall(srv, http.MethodPut, `{"description":"","metadata":{}}`)
	assertStatus(t, rec, http.StatusOK)
	got := restTenantGet(t, srv)
	if got.Description != "" || len(got.Metadata) != 0 {
		t.Fatalf("cleared tenant = description %q, metadata %v; want both empty", got.Description, got.Metadata)
	}
}

func TestHandleUpdateTenant_OverLimitIsBadRequest(t *testing.T) {
	srv := descriptiveRESTServer(t)
	cases := map[string]string{
		"description":    `{"description":"` + strings.Repeat("d", tenant.MaxDescriptionBytes+1) + `"}`,
		"metadata value": `{"metadata":{"k":"` + strings.Repeat("v", tenant.MaxMetadataValueBytes+1) + `"}}`,
	}
	for name, body := range cases {
		if rec := restTenantCall(srv, http.MethodPut, body); rec.Code != http.StatusBadRequest {
			t.Errorf("%s over limit: status = %d; want 400 (%s)", name, rec.Code, rec.Body.String())
		}
	}
	got := restTenantGet(t, srv)
	if got.Description != "" || len(got.Metadata) != 0 {
		t.Fatalf("refused update was stored: %q, %v", got.Description, got.Metadata)
	}
}
