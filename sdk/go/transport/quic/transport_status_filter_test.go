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
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestE2E_ListTenants_OlderServerIgnoresStatus is the rolling-upgrade case.
// The double is a base-version server: it predates the tenant.List status
// filter, drops it and answers every tenant. A filtered list must fail with
// *CapabilityUnsupportedError and no tenants; an unfiltered list still
// succeeds.
func TestE2E_ListTenants_OlderServerIgnoresStatus(t *testing.T) {
	srv, tr := startE2EServer(t)
	srv.SetResponder("tenant.List", func([]byte) (uint16, []byte) {
		b, _ := proto.Marshal(&pb.TenantListResponse{Tenants: []*pb.TenantResponse{
			{Id: "t-active", Name: "a", Status: "active"},
			{Id: "t-suspended", Name: "s", Status: "suspended"},
		}})
		return wire.StatusOK, b
	})

	resp, err := tr.ListTenants(context.Background(), &transport.ListTenantsRequest{Status: transport.TenantStatusSuspended})
	var unsupported *transport.CapabilityUnsupportedError
	if !errors.As(err, &unsupported) || resp != nil {
		t.Fatalf("ListTenants(status=suspended) on an older server = %+v, %v; want nil, CapabilityUnsupportedError", resp, err)
	}

	resp, err = tr.ListTenants(context.Background(), nil)
	if err != nil || len(resp.Tenants) != 2 {
		t.Fatalf("unfiltered ListTenants on an older server = %+v, %v; want 2 tenants", resp, err)
	}
}
