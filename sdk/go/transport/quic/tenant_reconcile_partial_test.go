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

package quic

import (
	"context"
	"errors"
	"testing"

	"google.golang.org/protobuf/proto"

	grpcapi "github.com/jeremyhahn/go-qrdb/pkg/api/grpc"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestE2E_ReconcileDeletedTenants_PartialFailureCarriesBoth: the frame
// carries the report encoded by the server's own conversion, failures
// included, and the client returns the response AND the error.
func TestE2E_ReconcileDeletedTenants_PartialFailureCarriesBoth(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("tenant.ReconcileDeleted", func([]byte) (uint16, []byte) {
		b, _ := proto.Marshal(grpcapi.ReconcileReportToProto(&tenant.ReconcileReport{
			Inspected: 2,
			Reclaimed: []tenant.ReclaimedPath{{TenantID: "vb", Path: "/srv/vb"}},
			Failed:    []tenant.FailedReclaim{{TenantID: "va", Op: "remove", Path: "/srv/va", Error: "device busy"}},
		}))
		return wire.StatusOK, b
	})
	resp, err := tr.ReconcileDeletedTenants(context.Background())
	if resp == nil || len(resp.Reclaimed) != 1 || len(resp.Failed) != 1 || resp.Failed[0].Op != "remove" {
		t.Fatalf("resp = %+v; want vb reclaimed and va failed", resp)
	}
	var re *transport.ReconcileDeletedTenantsError
	if !errors.As(err, &re) || re.Failed[0].TenantID != "va" {
		t.Fatalf("err = %v; want *transport.ReconcileDeletedTenantsError naming va", err)
	}
}
