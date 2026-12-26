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
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// credentialLifecycle returns the configured credential service's lifecycle
// verbs, mapped to a gRPC status when there are none.
func (s *qrdbServiceServer) credentialLifecycle() (service.CredentialLifecycleServicer, error) {
	if s.credentialSvc == nil {
		return nil, mapServiceError(&ServiceNotConfiguredError{Service: "credential"})
	}
	lc, err := service.CredentialLifecycle(s.credentialSvc)
	if err != nil {
		return nil, mapServiceError(err)
	}
	return lc, nil
}

// CredentialSoftDelete marks a credential deleted and keeps its versions.
func (s *qrdbServiceServer) CredentialSoftDelete(ctx context.Context, req *pb.CredentialSoftDeleteRequest) (*emptypb.Empty, error) {
	lc, err := s.credentialLifecycle()
	if err != nil {
		return nil, err
	}
	if err := lc.CredentialSoftDelete(ctx, req.GetName()); err != nil {
		return nil, mapServiceError(err)
	}
	return &emptypb.Empty{}, nil
}

// CredentialUndelete makes a soft-deleted credential live again.
func (s *qrdbServiceServer) CredentialUndelete(ctx context.Context, req *pb.CredentialUndeleteRequest) (*emptypb.Empty, error) {
	lc, err := s.credentialLifecycle()
	if err != nil {
		return nil, err
	}
	if err := lc.CredentialUndelete(ctx, req.GetName()); err != nil {
		return nil, mapServiceError(err)
	}
	return &emptypb.Empty{}, nil
}

// CredentialDestroyVersions wipes the named versions, or every retained
// version when none is named.
func (s *qrdbServiceServer) CredentialDestroyVersions(ctx context.Context, req *pb.CredentialDestroyVersionsRequest) (*emptypb.Empty, error) {
	lc, err := s.credentialLifecycle()
	if err != nil {
		return nil, err
	}
	if err := lc.CredentialDestroyVersions(ctx, req.GetName(), req.GetVersions()...); err != nil {
		return nil, mapServiceError(err)
	}
	return &emptypb.Empty{}, nil
}

// CredentialSetMetadata replaces a credential's metadata.
func (s *qrdbServiceServer) CredentialSetMetadata(ctx context.Context, req *pb.CredentialSetMetadataRequest) (*emptypb.Empty, error) {
	lc, err := s.credentialLifecycle()
	if err != nil {
		return nil, err
	}
	if err := lc.CredentialSetMetadata(ctx, req.GetName(), req.GetMetadata()); err != nil {
		return nil, mapServiceError(err)
	}
	return &emptypb.Empty{}, nil
}

// CredentialDescribe returns a credential's state without its value.
func (s *qrdbServiceServer) CredentialDescribe(ctx context.Context, req *pb.CredentialDescribeRequest) (*pb.CredentialDescribeResponse, error) {
	lc, err := s.credentialLifecycle()
	if err != nil {
		return nil, err
	}
	info, err := lc.CredentialDescribe(ctx, req.GetName())
	if err != nil {
		return nil, mapServiceError(err)
	}
	return CredentialDescribeToProto(info), nil
}

// CredentialDescribeToProto converts a credential description to its wire
// form; a live credential carries a zero deleted_at_unix_nano.
func CredentialDescribeToProto(info *credentials.CredentialInfo) *pb.CredentialDescribeResponse {
	resp := &pb.CredentialDescribeResponse{
		Name:           info.Name,
		CurrentVersion: info.CurrentVersion,
		Destroyed:      info.Destroyed,
		Metadata:       info.Metadata,
	}
	if !info.DeletedAt.IsZero() {
		resp.DeletedAtUnixNano = info.DeletedAt.UnixNano()
	}
	return resp
}
