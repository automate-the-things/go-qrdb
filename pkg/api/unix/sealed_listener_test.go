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

package unix

import (
	"context"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/sealedwindow"
)

// TestWithSealedWindowListener_RefusesOnceUnsealed pins the boot-time
// sealed-window listener's gate on the Unix socket: it has no
// authentication behind it, so once the barrier is unsealed it refuses every
// method, allowlisted ones (here Health) included, and WithSealedWindowProbe
// applied last restores the regular pass-through gate.
func TestWithSealedWindowListener_RefusesOnceUnsealed(t *testing.T) {
	socketPath := tempSocketPath(t)
	tlsCfg := selfSignedTLSConfig(t)
	probe := &fakeSealedProbe{sealed: false}
	srv := NewServer(newMockKVService(), &mockAdminService{}, socketPath,
		WithSealedWindowListener(probe),
		WithTLS(tlsCfg))
	if srv.sealedWindowListener == nil {
		t.Fatal("WithSealedWindowListener did not select the listener gate")
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer srv.Stop()

	conn := dialUnixTLS(t, socketPath, tlsCfg)
	defer func() { _ = conn.Close() }()

	_, err := pb.NewQRDBServiceClient(conn).Health(context.Background(), &emptypb.Empty{})
	st, _ := status.FromError(err)
	if st.Code() != codes.Unavailable || st.Message() != sealedwindow.ClosedMessage {
		t.Fatalf("Health on the unsealed boot listener: %v, want Unavailable %q", err, sealedwindow.ClosedMessage)
	}

	WithSealedWindowProbe(probe)(srv)
	if srv.sealedWindowListener != nil {
		t.Fatal("WithSealedWindowProbe applied last must install the regular gate")
	}
}
