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
	"errors"
	"net"
	"testing"

	googlegrpc "google.golang.org/grpc"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/sotest"
)

// TestSOPIN_PlaintextConnectionNeverCarriesThePIN: over insecure credentials
// a PIN-bound RPC is refused before it is sent, and the server never sees the
// PIN.
func TestSOPIN_PlaintextConnectionNeverCarriesThePIN(t *testing.T) {
	probe := &sotest.Probe{}
	srv := googlegrpc.NewServer()
	pb.RegisterQRDBServiceServer(srv, probe)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	tr, err := New(transport.WithAddress(lis.Addr().String()), transport.WithTimeout(sotest.RequestTimeout))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := tr.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = tr.Close() })

	ctx, release := sotest.BindPIN(t, sotest.PIN)
	defer release()
	_, err = tr.BarrierRekeyStart(ctx, &transport.RekeyStartRequest{Domain: transport.DomainUnseal, Threshold: 2})
	if probe.SawPIN() {
		t.Fatal("the SO PIN crossed a plaintext gRPC connection")
	}
	var tlsErr *transport.SOPINRequiresTLSError
	if !errors.As(err, &tlsErr) {
		t.Fatalf("err = %v, want *transport.SOPINRequiresTLSError", err)
	}
	// Without a bound PIN the same plaintext connection still works.
	if _, err := tr.BarrierRekeyStart(context.Background(), &transport.RekeyStartRequest{Domain: transport.DomainUnseal, Threshold: 2}); err != nil {
		t.Fatalf("unbound rekey over plaintext: %v", err)
	}
}
