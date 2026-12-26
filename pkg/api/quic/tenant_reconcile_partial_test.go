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

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TestHandleTenantReconcileDeleted_PartialFailureCarriesBoth: a pass that
// failed for one id answers with the report, whose failed list names it.
func TestHandleTenantReconcileDeleted_PartialFailureCarriesBoth(t *testing.T) {
	boom := errors.New("device busy")
	report := &tenant.ReconcileReport{
		Inspected: 2,
		Reclaimed: []tenant.ReclaimedPath{{TenantID: "vb", Path: "/srv/vb"}},
		Failed:    []tenant.FailedReclaim{{TenantID: "va", Op: "remove", Path: "/srv/va", Error: boom.Error()}},
	}
	agg := &tenant.ResidueReconcileFailuresError{Errors: []*tenant.ResidueReconcileError{{TenantID: "va", Op: "remove", Path: "/srv/va", Err: boom}}}
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithTenantService(failingQUICDeletedSvc{report: report, err: agg}))
	raw, err := srv.handleTenantReconcileDeleted(context.Background(), nil)
	if err != nil {
		t.Fatalf("handleTenantReconcileDeleted = %v; want the report", err)
	}
	var resp pb.TenantReconcileDeletedResponse
	if err := proto.Unmarshal(raw, &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp.GetReclaimed()) != 1 || len(resp.GetFailed()) != 1 || resp.GetFailed()[0].GetTenantId() != "va" {
		t.Fatalf("resp = %v; want vb reclaimed and va failed", &resp)
	}
}
