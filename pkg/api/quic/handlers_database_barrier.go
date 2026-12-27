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
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	grpcapi "github.com/jeremyhahn/go-qrdb/pkg/api/grpc"
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// handleDatabaseSeal seals the encryption barrier for a database.
func (s *Server) handleDatabaseSeal(ctx context.Context, payload []byte) ([]byte, error) {
	if s.databaseSvc == nil {
		return nil, &ServiceNotConfiguredError{Service: "database"}
	}
	var req pb.DatabaseSealRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}
	if err := s.databaseSvc.SealDatabase(ctx, req.GetName()); err != nil {
		return nil, err
	}
	out, err := proto.Marshal(&emptypb.Empty{})
	if err != nil {
		return nil, &MarshalError{Err: err}
	}
	return out, nil
}

// handleDatabaseUnseal unseals the encryption barrier for a database.
func (s *Server) handleDatabaseUnseal(ctx context.Context, payload []byte) ([]byte, error) {
	if s.databaseSvc == nil {
		return nil, &ServiceNotConfiguredError{Service: "database"}
	}
	var req pb.DatabaseUnsealRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}
	creds, err := seal.CredentialsFor(ctx, []byte(req.GetSecret()))
	if err != nil {
		return nil, err
	}
	defer seal.DestroyCredentials(creds)
	if err := s.databaseSvc.UnsealDatabase(ctx, req.GetName(), creds); err != nil {
		return nil, err
	}
	out, err := proto.Marshal(&emptypb.Empty{})
	if err != nil {
		return nil, &MarshalError{Err: err}
	}
	return out, nil
}

// databaseBarrierKeyProvider encodes how the last request to a database
// barrier's key provider ended, or nil when none was made. An outcome no
// request backs carries no attempt time.
func databaseBarrierKeyProvider(kp *tenant.BarrierKeyProviderStatus) *pb.TenantBarrierKeyProvider {
	if kp == nil {
		return nil
	}
	out := &pb.TenantBarrierKeyProvider{Outcome: kp.Outcome, Custody: kp.Custody}
	if !kp.AttemptedAt.IsZero() {
		out.AttemptedAt = kp.AttemptedAt.UTC().Format(time.RFC3339)
	}
	return out
}

// handleDatabaseBarrierStatus returns the encryption-barrier status for a database.
func (s *Server) handleDatabaseBarrierStatus(ctx context.Context, payload []byte) ([]byte, error) {
	if s.databaseSvc == nil {
		return nil, &ServiceNotConfiguredError{Service: "database"}
	}
	var req pb.DatabaseBarrierStatusRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}
	st, err := s.databaseSvc.DatabaseBarrierStatus(ctx, req.GetName())
	if err != nil {
		return nil, err
	}
	out, err := proto.Marshal(&pb.DatabaseBarrierStatusResponse{
		Sealed:            st.Sealed,
		Strategy:          string(st.Strategy),
		HardwareBacked:    st.HardwareBacked,
		InitializedAtUnix: st.InitializedAt.Unix(),
		ClusterSeal:       grpcapi.ClusterSealToProto(st.ClusterSeal),
		KeyProvider:       databaseBarrierKeyProvider(st.KeyProvider),
	})
	if err != nil {
		return nil, &MarshalError{Err: err}
	}
	return out, nil
}
