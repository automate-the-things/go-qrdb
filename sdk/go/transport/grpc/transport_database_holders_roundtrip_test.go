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
	"net"
	"testing"

	googlegrpc "google.golang.org/grpc"
	"google.golang.org/grpc/codes"

	grpcpkg "github.com/jeremyhahn/go-qrdb/pkg/api/grpc"
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/dbholdertest"
)

// TestGRPCRoundTrip_DatabaseHolders runs the database share-holder suite
// through the SDK gRPC client against the real QRDBService handlers over a
// real database service. The connection carries no client certificate, so
// its claim is refused.
func TestGRPCRoundTrip_DatabaseHolders(t *testing.T) {
	fx := dbholdertest.NewFixture(t)
	// A holder's quorum submission carries a barrier secret: it is sent only
	// over TLS. The client presents no certificate, so the claim refusals
	// below are the server's answer to a caller without the holder's.
	tt := newAnonymousTestTLS(t)
	srv := googlegrpc.NewServer(tt.serverOptions()...)
	grpcpkg.RegisterService(srv, nil, nil, grpcpkg.WithRegisterDatabaseService(fx.Service))
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	conn, err := googlegrpc.NewClient(lis.Addr().String(), tt.dialOption())
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	tr := &Transport{config: tt.config(lis.Addr().String()), conn: conn, client: pb.NewQRDBServiceClient(conn)}
	dbholdertest.Run(t, tr, fx, dbholdertest.ClaimRefusedWithStatus(int(codes.Unauthenticated)))
}
