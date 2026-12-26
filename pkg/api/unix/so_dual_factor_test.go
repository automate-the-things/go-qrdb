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

// The SO dual-factor gate over the Unix socket. The scenarios live in
// grpctest, shared with the gRPC/TCP transport.
//
// No build constraint: newMockKVService, mockAdminService, tempSocketPath,
// selfSignedTLSConfig and dialUnixTLS are unconstrained (see
// tenant_isolation_test.go).

package unix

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
// node barrier's Security Officers over the Unix socket.
func TestNodeOfficerScope(t *testing.T) {
	grpctest.NodeOfficerScope(t, startSOServer)
}

// startSOServer is the grpctest.SOStartFunc for the Unix socket.
func startSOServer(t *testing.T, mw *authmw.AuthMiddleware, gate *authmw.SOGate, pins pin.PINBackend, barrier service.BarrierServicer) *grpc.ClientConn {
	t.Helper()
	socketPath := tempSocketPath(t)
	tlsCfg := selfSignedTLSConfig(t)
	srv := NewServer(newMockKVService(), &mockAdminService{}, socketPath,
		WithTLS(tlsCfg), WithAuthMiddleware(mw), WithBarrierService(barrier), WithSOGate(gate), WithPINBackend(pins))
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(srv.Stop)
	conn := dialUnixTLS(t, socketPath, tlsCfg)
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}
