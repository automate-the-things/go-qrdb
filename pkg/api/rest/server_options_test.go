//go:build codec_json && raft && qrdb_ts && qrdb_vector && qrdb_mysql && qrdb_pgsql && qrdb_etcd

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
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
)

// ---------------------------------------------------------------------------
// Error type Error() methods
// ---------------------------------------------------------------------------

func TestTenantNotFoundError_Error(t *testing.T) {
	err := &TenantNotFoundError{TenantID: "acme"}
	want := "service: tenant not found: acme"
	if err.Error() != want {
		t.Errorf("got %q, want %q", err.Error(), want)
	}
}

func TestDatabaseNotFoundError_Error(t *testing.T) {
	err := &DatabaseNotFoundError{TenantID: "acme", Database: "mydb"}
	want := "service: database not found: mydb (tenant: acme)"
	if err.Error() != want {
		t.Errorf("got %q, want %q", err.Error(), want)
	}
}

func TestBarrierSealedError_Error(t *testing.T) {
	err := &BarrierSealedError{TenantID: "acme"}
	want := "service: barrier sealed for tenant: acme"
	if err.Error() != want {
		t.Errorf("got %q, want %q", err.Error(), want)
	}
}

func TestValidationError_Error(t *testing.T) {
	err := &ValidationError{Field: "key"}
	want := "rest: validation error: key"
	if err.Error() != want {
		t.Errorf("got %q, want %q", err.Error(), want)
	}
}

// ---------------------------------------------------------------------------
// Server options: WithKVService, WithAdminService, WithWebUI, WithAuditLogger,
//                 WithAuthFactorService, WithCustodianService, WithSOAuthenticator,
//                 WithServiceRegistry
// ---------------------------------------------------------------------------

func TestWithKVService_Applied(t *testing.T) {
	srv := NewServer(nil, nil, ":0", WithKVService(nil))
	if srv.kvSvc != nil {
		t.Error("expected kvSvc to be nil")
	}
}

func TestWithAdminService_Applied(t *testing.T) {
	srv := NewServer(nil, nil, ":0", WithAdminService(nil))
	if srv.adminSvc != nil {
		t.Error("expected adminSvc to be nil")
	}
}

func TestWithWebUI_Applied(t *testing.T) {
	h := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	srv := NewServer(nil, nil, ":0", WithWebUI(h))
	if srv.webUI == nil {
		t.Error("expected webUI to be set")
	}
}

func TestWithAuditLogger_Applied(t *testing.T) {
	srv := NewServer(nil, nil, ":0", WithAuditLogger(nil))
	if srv.auditLogger != nil {
		t.Error("expected auditLogger to be nil")
	}
}

func TestWithAuthFactorService_Applied(t *testing.T) {
	srv := NewServer(nil, nil, ":0", WithAuthFactorService(nil))
	if srv.authFactorSvc != nil {
		t.Error("expected authFactorSvc to be nil")
	}
}

func TestWithKVService_SetsField(t *testing.T) {
	kv := &mockKVService{}
	srv := NewServer(nil, nil, ":0", WithKVService(kv))
	if srv.kvSvc != kv {
		t.Error("kvSvc not set")
	}
}

func TestWithAdminService_SetsField(t *testing.T) {
	admin := newDefaultAdminSvc()
	srv := NewServer(nil, nil, ":0", WithAdminService(admin))
	if srv.adminSvc != admin {
		t.Error("adminSvc not set")
	}
}

func TestWithSOAuthenticator_Applied(t *testing.T) {
	srv := NewServer(nil, nil, ":0", WithSOAuthenticator(nil))
	if srv.soPINVerifier != nil {
		t.Error("expected soPINVerifier to be nil")
	}
}

func TestWithServiceRegistry_Applied(t *testing.T) {
	srv := NewServer(nil, nil, ":0", WithServiceRegistry(nil))
	if srv.serviceRegistry != nil {
		t.Error("expected serviceRegistry to be nil")
	}
}

// TestWithWebUI_StaysBehindAuthenticationInBothBuilds: WithWebUI is in every
// build and is no way to a public page in either. The handler is reached only
// by a caller with a credential; one without gets 401 on the page, on an asset
// and on any other path, as it does with no handler set.
func TestWithWebUI_StaysBehindAuthenticationInBothBuilds(t *testing.T) {
	custom := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusTeapot)
	})
	resolver := authmw.WithRoleResolver(authtest.BuiltInRoles(t))
	caller := &certScopeAuthenticator{}
	caller.as("acme", "bob")
	anonymous := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0",
		WithAuthMiddleware(authmw.New(&allowAllAuthorizer{}, resolver)), WithWebUI(custom))
	known := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0",
		WithAuthMiddleware(authmw.New(&allowAllAuthorizer{}, resolver, authmw.WithAuthenticator(caller))), WithWebUI(custom))
	for _, path := range []string{"/", "/index.html", "/favicon.ico", "/assets/index.js", "/dashboard"} {
		for _, method := range []string{http.MethodGet, http.MethodHead} {
			rec := httptest.NewRecorder()
			anonymous.Handler().ServeHTTP(rec, httptest.NewRequest(method, path, nil))
			if rec.Code != http.StatusUnauthorized {
				t.Errorf("%s %s without a credential = %d, want 401", method, path, rec.Code)
			}
			rec = httptest.NewRecorder()
			known.Handler().ServeHTTP(rec, httptest.NewRequest(method, path, nil))
			if rec.Code != http.StatusTeapot {
				t.Errorf("%s %s with a credential = %d, want the handler's answer", method, path, rec.Code)
			}
		}
	}
}
