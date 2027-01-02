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

//go:build !integration

package rest

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// reservedCredentialSvc is a real credential service whose hosting program
// keeps the names under "app-". It holds app-key and db.
func reservedCredentialSvc(t *testing.T) service.CredentialServicer {
	t.Helper()
	core, err := credentials.NewCredentialService(nil, nil, slog.New(slog.DiscardHandler), credentials.WithReservedPrefixes("app-"))
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"app-key", "db"} {
		if err := core.StoreCredential(context.Background(), name, []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	return service.NewCredentialService(core)
}

// TestReservedCredentialNames_REST: over REST, every credential verb refuses
// a name the hosting program keeps as a permission denial, whether or not the
// name exists, and the list leaves it out. The server checks no permission,
// so the refusal is the name's.
func TestReservedCredentialNames_REST(t *testing.T) {
	h := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0", WithCredentialService(reservedCredentialSvc(t))).Handler()
	serve := func(method, path, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}
	for _, name := range []string{"app-key", "app-unknown"} {
		path := "/v1/credentials/" + name
		for _, tc := range []struct{ method, path, body string }{
			{http.MethodPost, "/v1/credentials/submit", `{"name":"` + name + `","value":"dg=="}`},
			{http.MethodPost, "/v1/credentials/store", `{"name":"` + name + `","value":"dg=="}`},
			{http.MethodDelete, path, ""},
			{http.MethodPost, path + "/rotate", `{"new_value":"dg=="}`},
			{http.MethodPut, path + "/rotation-policy", `{"enabled":true,"interval":"1h","retain_versions":1}`},
			{http.MethodGet, path + "/rotation-policy", ""},
			{http.MethodPost, path + "/migration-resolve", `{"resolution":"discard"}`},
			{http.MethodPost, path + "/gc", ""},
			{http.MethodGet, path + "/versions", ""},
			{http.MethodGet, path + "/versions/1", ""},
			{http.MethodGet, path + "/value", ""},
			{http.MethodPost, path + "/soft-delete", ""},
			{http.MethodPost, path + "/undelete", ""},
			{http.MethodPost, path + "/destroy", ""},
			{http.MethodPut, path + "/metadata", `{"metadata":{"k":"v"}}`},
			{http.MethodGet, path + "/describe", ""},
		} {
			if rec := serve(tc.method, tc.path, tc.body); rec.Code != http.StatusForbidden {
				t.Errorf("%s %s for %q = %d %s, want 403", tc.method, tc.path, name, rec.Code, rec.Body)
			}
		}
	}
	rec := serve(http.MethodGet, "/v1/credentials", "")
	if body := rec.Body.String(); rec.Code != http.StatusOK || strings.Contains(body, "app-") || !strings.Contains(body, `"db"`) {
		t.Errorf("list = %d %s, want db and no reserved name", rec.Code, body)
	}
}
