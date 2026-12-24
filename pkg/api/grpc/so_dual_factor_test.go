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

// The SO dual-factor gate over gRPC/TCP. The scenarios live in grpctest,
// shared with the Unix socket transport.
//
// No build constraint: newMockKVService, newMockAdminService, testServerTLSConfig
// and testClientCreds are unconstrained (see tenant_isolation_test.go).

package grpc

import (
	"testing"

	"google.golang.org/grpc"

	"github.com/jeremyhahn/go-qrdb/pkg/api/grpc/grpctest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/pin"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

func TestSODualFactor(t *testing.T) {
	grpctest.SODualFactor(t, startSOServer)
}

// TestNodeOfficerScope: a tenant's identity may not register or list the
// node barrier's Security Officers over gRPC.
func TestNodeOfficerScope(t *testing.T) {
	grpctest.NodeOfficerScope(t, startSOServer)
}

// startSOServer is the grpctest.SOStartFunc for gRPC/TCP.
func startSOServer(t *testing.T, mw *authmw.AuthMiddleware, gate *authmw.SOGate, pins pin.PINBackend, barrier service.BarrierServicer) *grpc.ClientConn {
	t.Helper()
	tlsCfg := testServerTLSConfig(t)
	srv := NewServer(newMockKVService(), newMockAdminService(), "127.0.0.1:0",
		WithTLS(tlsCfg), WithAuthMiddleware(mw), WithBarrierService(barrier), WithSOGate(gate), WithPINBackend(pins))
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
