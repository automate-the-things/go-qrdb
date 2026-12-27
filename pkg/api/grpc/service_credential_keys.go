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

	"google.golang.org/protobuf/types/known/emptypb"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// credentialKeys returns the configured credential service's data-key verbs,
// mapped to a gRPC status when there are none.
func (s *qrdbServiceServer) credentialKeys() (service.CredentialKeyServicer, error) {
	if s.credentialSvc == nil {
		return nil, mapServiceError(&ServiceNotConfiguredError{Service: "credential"})
	}
	ks, err := service.CredentialKeys(s.credentialSvc)
	if err != nil {
		return nil, mapServiceError(err)
	}
	return ks, nil
}

// RewrapCredentialKey wraps the credential data key again for this member.
func (s *qrdbServiceServer) RewrapCredentialKey(ctx context.Context, _ *pb.RewrapCredentialKeyRequest) (*emptypb.Empty, error) {
	ks, err := s.credentialKeys()
	if err != nil {
		return nil, err
	}
	if err := ks.RewrapCredentialKey(ctx); err != nil {
		return nil, mapServiceError(err)
	}
	return &emptypb.Empty{}, nil
}

// CredentialKeyStatus returns the wrapper name and time of every wrapping.
func (s *qrdbServiceServer) CredentialKeyStatus(ctx context.Context, _ *pb.CredentialKeyStatusRequest) (*pb.CredentialKeyStatusResponse, error) {
	ks, err := s.credentialKeys()
	if err != nil {
		return nil, err
	}
	wrappings, err := ks.CredentialKeyStatus(ctx)
	if err != nil {
		return nil, mapServiceError(err)
	}
	resp := &pb.CredentialKeyStatusResponse{Wrappings: make([]*pb.CredentialKeyWrapping, 0, len(wrappings))}
	for _, w := range wrappings {
		resp.Wrappings = append(resp.Wrappings, &pb.CredentialKeyWrapping{
			ReplicaId:         w.ReplicaID,
			TenantId:          w.TenantID,
			Wrapper:           w.Wrapper,
			CreatedAtUnixNano: w.CreatedAt.UnixNano(),
		})
	}
	return resp, nil
}
