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
	"fmt"
	"net"
	"testing"
	"time"

	googlegrpc "google.golang.org/grpc"

	grpcpkg "github.com/jeremyhahn/go-qrdb/pkg/api/grpc"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// systemNodeAdmin records the mints and approvals that reach the service,
// behind a capability report.
type systemNodeAdmin struct {
	capabilityReport
	service.JoinRequestReviewer
	calls []string
}

func (a *systemNodeAdmin) MintJoinToken(_ context.Context, nodeID string, _ time.Duration, systemNode bool) (string, time.Time, error) {
	a.calls = append(a.calls, fmt.Sprintf("mint %s %t", nodeID, systemNode))
	return "tok", time.Unix(1700003600, 0), nil
}

func (a *systemNodeAdmin) ApproveJoinRequest(_ context.Context, id, _ string, systemNode bool) error {
	a.calls = append(a.calls, fmt.Sprintf("approve %s %t", id, systemNode))
	return nil
}

// TestGRPCJoin_SystemNodeNeedsTheFeature: on a server whose capability report
// does not list system-node-record a token or an approval that says the node is
// the system tenant's is refused before it is sent, as an older server drops the
// mark and reports success; without the mark both are sent.
func TestGRPCJoin_SystemNodeNeedsTheFeature(t *testing.T) {
	for _, tc := range []struct {
		name   string
		active []string
		want   []string
	}{
		{name: "older server", want: []string{"mint n4 false", "approve jr-1 false"}},
		{name: "not activated", active: []string{"guarded-writes"}, want: []string{"mint n4 false", "approve jr-1 false"}},
		{name: "active", active: []string{"system-node-record"}, want: []string{"mint n4 false", "approve jr-1 false", "mint n4 true", "approve jr-1 true"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			admin := &systemNodeAdmin{capabilityReport: capabilityReport{active: tc.active}}
			srv := googlegrpc.NewServer()
			grpcpkg.RegisterService(srv, nil, admin)
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("listen: %v", err)
			}
			go func() { _ = srv.Serve(lis) }()
			t.Cleanup(srv.Stop)
			tr, cleanup := connectTenantCRUDTransport(t, lis.Addr().String())
			t.Cleanup(cleanup)
			ctx := context.Background()

			for _, systemNode := range []bool{false, true} {
				_, mintErr := tr.MintJoinToken(ctx, &transport.MintJoinTokenRequest{NodeID: "n4", SystemNode: systemNode})
				approveErr := tr.ApproveJoinRequest(ctx, "jr-1", "n4", systemNode)
				for call, err := range map[string]error{"MintJoinToken": mintErr, "ApproveJoinRequest": approveErr} {
					var unsupported *transport.CapabilityUnsupportedError
					refused := systemNode && tc.name != "active"
					if refused != errors.As(err, &unsupported) || !refused && err != nil {
						t.Fatalf("%s with system node %t = %v; want it refused %t", call, systemNode, err, refused)
					}
				}
			}
			if fmt.Sprint(admin.calls) != fmt.Sprint(tc.want) {
				t.Fatalf("the service received %q, want %q", admin.calls, tc.want)
			}
		})
	}
}
