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

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/tenantconv"
)

// TenantProtectionReport reports how a tenant's store is protected.
func (t *Transport) TenantProtectionReport(ctx context.Context, tenantID string) (*transport.ProtectionReport, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	resp, err := t.client.TenantProtectionReport(ctx, &pb.TenantProtectionReportRequest{TenantId: tenantID})
	if err != nil {
		return nil, mapGRPCError("TenantProtectionReport", err)
	}
	return tenantconv.ToProtectionReport(resp), nil
}

// VolumePoolProtectionReport reports how a pool's volumes are protected on the
// answering node.
func (t *Transport) VolumePoolProtectionReport(ctx context.Context, pool string) (*transport.ProtectionReport, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	resp, err := t.client.VolumePoolProtectionReport(ctx, &pb.VolumePoolProtectionReportRequest{Pool: pool})
	if err != nil {
		return nil, mapGRPCError("VolumePoolProtectionReport", err)
	}
	return tenantconv.ToProtectionReport(resp), nil
}
