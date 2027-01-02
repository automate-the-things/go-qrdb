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

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/tenantconv"
)

// TenantProtectionReport reports how a tenant's store is protected.
func (t *Transport) TenantProtectionReport(ctx context.Context, tenantID string) (*transport.ProtectionReport, error) {
	return t.protectionReport(ctx, "TenantProtectionReport", "tenant.ProtectionReport",
		&pb.TenantProtectionReportRequest{TenantId: tenantID})
}

// VolumePoolProtectionReport reports how a pool's volumes are protected on the
// answering node.
func (t *Transport) VolumePoolProtectionReport(ctx context.Context, pool string) (*transport.ProtectionReport, error) {
	return t.protectionReport(ctx, "VolumePoolProtectionReport", "volumepool.ProtectionReport",
		&pb.VolumePoolProtectionReportRequest{Pool: pool})
}

// protectionReport sends one protection read as method; op names it in an
// error.
func (t *Transport) protectionReport(ctx context.Context, op, method string, req proto.Message) (*transport.ProtectionReport, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	payload, err := proto.Marshal(req)
	if err != nil {
		return nil, &transport.RequestError{Method: op, Err: err}
	}
	respBytes, err := t.call(ctx, method, payload)
	if err != nil {
		return nil, err
	}
	var resp pb.ProtectionReport
	if err := proto.Unmarshal(respBytes, &resp); err != nil {
		return nil, &transport.RequestError{Method: op, Err: err}
	}
	return tenantconv.ToProtectionReport(&resp), nil
}
