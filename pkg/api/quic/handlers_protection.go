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

	grpcapi "github.com/jeremyhahn/go-qrdb/pkg/api/grpc"
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/protection"
)

// handleTenantProtectionReport serves tenant.ProtectionReport: how a tenant's
// store is protected, as this node sees it. Request and answer are the
// messages of the gRPC call of the same name.
func (s *Server) handleTenantProtectionReport(ctx context.Context, payload []byte) ([]byte, error) {
	if s.protection == nil {
		return nil, &ServiceNotConfiguredError{Service: "protection report"}
	}
	var req pb.TenantProtectionReportRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}
	if req.GetTenantId() == "" {
		return nil, &InvalidArgumentError{Reason: (&missingTenantIDError{}).Error()}
	}
	if err := s.authorizeTenantBarrierSealedOp(ctx, req.GetTenantId(), permission.TenantBarrierStatus); err != nil {
		return nil, err
	}
	report, err := s.protection.TenantStore(ctx, req.GetTenantId())
	if err != nil {
		return nil, err
	}
	return marshalProtectionReport(report)
}

// handleVolumePoolProtectionReport serves volumepool.ProtectionReport: how a
// volume pool's volumes are protected on this node.
func (s *Server) handleVolumePoolProtectionReport(ctx context.Context, payload []byte) ([]byte, error) {
	if s.protection == nil || s.protection.VolumePools == nil || s.protection.VolumeProviders == nil {
		return nil, &ServiceNotConfiguredError{Service: "volume"}
	}
	var req pb.VolumePoolProtectionReportRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}
	if req.GetPool() == "" {
		return nil, &InvalidArgumentError{Reason: "pool is required"}
	}
	report, err := s.protection.VolumePool(ctx, req.GetPool())
	if err != nil {
		return nil, err
	}
	return marshalProtectionReport(report)
}

func marshalProtectionReport(report *protection.Report) ([]byte, error) {
	out, err := proto.Marshal(grpcapi.ProtectionReportToProto(report))
	if err != nil {
		return nil, &MarshalError{Err: err}
	}
	return out, nil
}
