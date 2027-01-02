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

package mcp

import (
	"errors"
	"testing"
	"time"

	mcpserver "github.com/jeremyhahn/go-qrdb/pkg/api/mcp"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/enrollpolicy"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/enrollmenttest"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/sotest"
)

func TestTenantEnrollment_UndecodableAnswer(t *testing.T) {
	tr := connectToolRecorder(t, &lifecycleToolRecorder{reply: "not json"}, "qrdb_tenant_get_enrollment")
	var decErr *jsonDecodeError
	if _, err := tr.GetTenantEnrollment(t.Context(), "t1"); !errors.As(err, &decErr) {
		t.Errorf("bad JSON = %v, want a *jsonDecodeError", err)
	}
}

func TestTenantEnrollment(t *testing.T) {
	enrollmenttest.RunRemote(t, func(t *testing.T, tenants *authtest.Tenants, svc *enrollpolicy.Service, active []string) enrollmenttest.Client {
		t.Helper()
		serverTLS, clientTLS := sotest.TLSPair(t)
		admin := newMockAdminService()
		admin.activeFeatures = active
		srv := mcpserver.NewServer(newMockKVService(), admin, "127.0.0.1:0",
			mcpserver.WithTLS(serverTLS), mcpserver.WithTenantService(tenants), mcpserver.WithTenantEnrollment(svc))
		if err := srv.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(srv.Stop)
		tr, err := New(transport.WithAddress("https://"+srv.Addr()+"/mcp"), transport.WithTLSConfig(clientTLS), transport.WithTimeout(30*time.Second))
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := tr.Connect(t.Context()); err != nil {
			t.Fatalf("Connect: %v", err)
		}
		t.Cleanup(func() { _ = tr.Close() })
		return tr
	})
}
