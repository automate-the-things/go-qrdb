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
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/tlstest"
	restserver "github.com/jeremyhahn/go-qrdb/pkg/api/rest"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/sotest"
)

// TestSOPINConformance: an SO rekeys and deletes recovery keys through the
// SDK REST transport against the real REST server with the SO gate on. The
// PIN travels in the X-QRDB-SO-PIN header.
func TestSOPINConformance(t *testing.T) {
	sotest.Run(t, func(t *testing.T, f *sotest.Fixture) sotest.Client {
		t.Helper()
		srv := restserver.NewServer(nil, roundTripAdminStub{}, "127.0.0.1:0",
			restserver.WithTLS(tlstest.Rebuild(t, f.ServerTLS)), restserver.WithAuthMiddleware(f.MW),
			restserver.WithRoleService(f.Roles), restserver.WithBarrierService(f.Barrier), restserver.WithPINBackend(f.PINs), restserver.WithCeremonyService(f.Ceremony), restserver.WithCeremonyCA(f.CA),
			restserver.WithSOAuthenticator(f.Verifier), restserver.WithSODualFactor())
		if err := srv.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(srv.Stop)
		tr, err := New(transport.WithAddress("https://"+srv.Addr()), transport.WithTLSConfig(f.ClientTLS), transport.WithTimeout(sotest.RequestTimeout))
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
