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

// Tenant isolation on the tenant-administration surface, gRPC over the Unix
// socket. The scenarios live in grpctest, shared with the TCP transport.
//
// No build constraint: newMockKVService, mockAdminService, tempSocketPath,
// selfSignedTLSConfig and dialUnixTLS (server_test.go) are unconstrained, and
// this surface ships in every build.

package unix

import (
	"testing"

	"google.golang.org/grpc"

	"github.com/jeremyhahn/go-qrdb/pkg/api/grpc/grpctest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

func TestTenantIsolation(t *testing.T) {
	grpctest.TenantIsolation(t, func(t *testing.T, mw *authmw.AuthMiddleware, tenants tenant.TenantServicer, onboarding service.TenantOnboardingServicer) *grpc.ClientConn {
		t.Helper()
		socketPath := tempSocketPath(t)
		tlsCfg := selfSignedTLSConfig(t)
		srv := NewServer(newMockKVService(), &mockAdminService{}, socketPath,
			WithTLS(tlsCfg), WithAuthMiddleware(mw),
			WithTenantService(tenants), WithTenantBarrierService(tenants), WithTenantOnboarding(onboarding))
		if err := srv.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(srv.Stop)
		conn := dialUnixTLS(t, socketPath, tlsCfg)
		t.Cleanup(func() { _ = conn.Close() })
		return conn
	})
}
