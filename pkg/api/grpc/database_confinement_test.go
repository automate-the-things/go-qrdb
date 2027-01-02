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

// No cross-tenant database access and a database key a provider releases, over gRPC/TCP. The scenarios live in
// grpctest, shared with the Unix socket transport.

package grpc

import (
	"testing"

	"google.golang.org/grpc"

	"github.com/jeremyhahn/go-qrdb/pkg/api/grpc/grpctest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

func TestDatabaseConfinement(t *testing.T) { grpctest.DatabaseConfinement(t, startDatabaseServer) }

func TestDatabaseKeyProvider(t *testing.T) { grpctest.DatabaseKeyProvider(t, startDatabaseServer) }

// startDatabaseServer serves db over gRPC/TCP and returns a client connection to it.
func startDatabaseServer(t *testing.T, mw *authmw.AuthMiddleware, tenants tenant.TenantServicer, db service.DatabaseServicer) *grpc.ClientConn {
	t.Helper()
	tlsCfg := testServerTLSConfig(t)
	srv := NewServer(newMockKVService(), newMockAdminService(), "127.0.0.1:0",
		WithTLS(tlsCfg), WithTenantService(tenants), WithDatabaseService(db), WithAuthMiddleware(mw))
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient(srv.Addr(), grpc.WithTransportCredentials(testClientCreds(t, tlsCfg)))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}
