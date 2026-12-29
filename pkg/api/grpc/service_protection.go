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

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/protection"
)

// TenantProtectionReport reports how a tenant's store is protected, as this
// node sees it. The interceptor only requires an identity, so the read answers
// while the tenant's barrier is sealed; the caller is authorized here, by the
// rule of the tenant barrier's Status.
func (s *qrdbServiceServer) TenantProtectionReport(ctx context.Context, req *pb.TenantProtectionReportRequest) (*pb.ProtectionReport, error) {
	if s.protection == nil {
		return nil, mapServiceError(&ServiceNotConfiguredError{Service: "protection report"})
	}
	if req.GetTenantId() == "" {
		return nil, status.Error(codes.InvalidArgument, "tenant_id is required")
	}
	if s.authMW != nil {
		if err := s.authMW.AuthorizeTenantBarrierSealedOp(ctx, req.GetTenantId(), permission.TenantBarrierStatus); err != nil {
			return nil, authzError(err)
		}
	}
	report, err := s.protection.TenantStore(ctx, req.GetTenantId())
	if err != nil {
		return nil, mapServiceError(err)
	}
	return ProtectionReportToProto(report), nil
}

// VolumePoolProtectionReport reports how a volume pool's volumes are protected
// on this node. Its permission is enforced from the RPC's declaration, as for
// VolumePoolGet.
func (s *qrdbServiceServer) VolumePoolProtectionReport(ctx context.Context, req *pb.VolumePoolProtectionReportRequest) (*pb.ProtectionReport, error) {
	if s.protection == nil || s.protection.VolumePools == nil || s.protection.VolumeProviders == nil {
		return nil, mapServiceError(&ServiceNotConfiguredError{Service: "volume"})
	}
	if req.GetPool() == "" {
		return nil, status.Error(codes.InvalidArgument, "pool is required")
	}
	report, err := s.protection.VolumePool(ctx, req.GetPool())
	if err != nil {
		return nil, mapServiceError(err)
	}
	return ProtectionReportToProto(report), nil
}

// ProtectionReportToProto returns the wire form of a protection report. The
// QUIC server answers with the same message.
func ProtectionReportToProto(r *protection.Report) *pb.ProtectionReport {
	out := &pb.ProtectionReport{
		Tenant:     r.Subject.Tenant,
		VolumePool: r.Subject.VolumePool,
		NodeId:     r.NodeID,
		Barrier: &pb.BarrierProtection{
			Scope:    string(r.Barrier.Scope),
			Strategy: string(r.Barrier.Strategy),
			KeyRef:   r.Barrier.KeyRef,
			Custody:  r.Barrier.Custody,
			OpenedBy: r.Barrier.OpenedBy,
		},
		Encrypted:    r.Encrypted,
		VolumeCipher: r.VolumeCipher,
	}
	if r.RaftLog != nil {
		out.RaftLog = &pb.RaftLogProtection{Encrypted: r.RaftLog.Encrypted}
	}
	if r.Credentials != nil {
		out.Credentials = &pb.CredentialProtection{
			Backend:  r.Credentials.Backend,
			Provider: r.Credentials.Provider,
			Custody:  string(r.Credentials.Custody),
		}
	}
	return out
}
