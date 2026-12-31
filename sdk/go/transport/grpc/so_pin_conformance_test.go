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

package grpc

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/tlstest"
	grpcserver "github.com/jeremyhahn/go-qrdb/pkg/api/grpc"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/sotest"
)

// TestSOPINConformance: an SO rekeys and deletes recovery keys through the
// SDK gRPC transport against the real gRPC server with the SO gate on. The
// PIN travels in the x-qrdb-so-pin metadata entry.
func TestSOPINConformance(t *testing.T) {
	sotest.Run(t, func(t *testing.T, f *sotest.Fixture) sotest.Client {
		t.Helper()
		srv := grpcserver.NewServer(newMockKVService(), newMockAdminService(), "127.0.0.1:0",
			grpcserver.WithTLS(tlstest.Rebuild(t, f.ServerTLS)), grpcserver.WithAuthMiddleware(f.MW),
			grpcserver.WithBarrierService(f.Barrier), grpcserver.WithPINBackend(f.PINs), grpcserver.WithCeremonyService(f.Ceremony), grpcserver.WithCeremonyCA(f.CA), grpcserver.WithSOGate(f.Gate))
		if err := srv.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(srv.Stop)
		tr, err := New(transport.WithAddress(srv.Addr()), transport.WithTLSConfig(f.ClientTLS), transport.WithTimeout(sotest.RequestTimeout))
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := tr.Connect(context.Background()); err != nil {
			t.Fatalf("Connect: %v", err)
		}
		t.Cleanup(func() { _ = tr.Close() })
		return tr
	})
}
