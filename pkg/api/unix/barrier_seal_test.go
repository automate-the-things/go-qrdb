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

// Sealing the node barrier over the Unix socket: the configured barrier SO PIN
// is required, and a tenant's Admin is refused. The scenarios live in
// grpctest, shared with the gRPC/TCP transport.

package unix

import (
	"testing"

	"google.golang.org/grpc"

	"github.com/jeremyhahn/go-qrdb/pkg/api/grpc/grpctest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/pin"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

func TestBarrierSeal(t *testing.T) {
	grpctest.BarrierSeal(t, func(t *testing.T, mw *authmw.AuthMiddleware, pins pin.PINBackend, barrier service.BarrierServicer) *grpc.ClientConn {
		t.Helper()
		socketPath := tempSocketPath(t)
		tlsCfg := selfSignedTLSConfig(t)
		srv := NewServer(newMockKVService(), &mockAdminService{}, socketPath,
			WithTLS(tlsCfg), WithAuthMiddleware(mw), WithBarrierService(barrier), WithPINBackend(pins))
		if err := srv.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(srv.Stop)
		conn := dialUnixTLS(t, socketPath, tlsCfg)
		t.Cleanup(func() { _ = conn.Close() })
		return conn
	})
}
