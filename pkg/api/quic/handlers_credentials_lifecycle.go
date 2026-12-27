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

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// credentialLifecycle returns the configured credential service's lifecycle
// verbs.
func (s *Server) credentialLifecycle() (service.CredentialLifecycleServicer, error) {
	if s.credentialSvc == nil {
		return nil, &ServiceNotConfiguredError{Service: "credential"}
	}
	return service.CredentialLifecycle(s.credentialSvc)
}

// unmarshalCredentialRequest decodes payload into req and resolves the
// lifecycle service.
func (s *Server) unmarshalCredentialRequest(payload []byte, req proto.Message) (service.CredentialLifecycleServicer, error) {
	lc, err := s.credentialLifecycle()
	if err != nil {
		return nil, err
	}
	if err := proto.Unmarshal(payload, req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}
	return lc, nil
}

func (s *Server) handleCredentialSoftDelete(ctx context.Context, payload []byte) ([]byte, error) {
	var req pb.CredentialSoftDeleteRequest
	lc, err := s.unmarshalCredentialRequest(payload, &req)
	if err != nil {
		return nil, err
	}
	return nil, lc.CredentialSoftDelete(ctx, req.GetName())
}

func (s *Server) handleCredentialUndelete(ctx context.Context, payload []byte) ([]byte, error) {
	var req pb.CredentialUndeleteRequest
	lc, err := s.unmarshalCredentialRequest(payload, &req)
	if err != nil {
		return nil, err
	}
	return nil, lc.CredentialUndelete(ctx, req.GetName())
}

func (s *Server) handleCredentialDestroyVersions(ctx context.Context, payload []byte) ([]byte, error) {
	var req pb.CredentialDestroyVersionsRequest
	lc, err := s.unmarshalCredentialRequest(payload, &req)
	if err != nil {
		return nil, err
	}
	return nil, lc.CredentialDestroyVersions(ctx, req.GetName(), req.GetVersions()...)
}

func (s *Server) handleCredentialSetMetadata(ctx context.Context, payload []byte) ([]byte, error) {
	var req pb.CredentialSetMetadataRequest
	lc, err := s.unmarshalCredentialRequest(payload, &req)
	if err != nil {
		return nil, err
	}
	return nil, lc.CredentialSetMetadata(ctx, req.GetName(), req.GetMetadata())
}

func (s *Server) handleCredentialDescribe(ctx context.Context, payload []byte) ([]byte, error) {
	var req pb.CredentialDescribeRequest
	lc, err := s.unmarshalCredentialRequest(payload, &req)
	if err != nil {
		return nil, err
	}
	info, err := lc.CredentialDescribe(ctx, req.GetName())
	if err != nil {
		return nil, err
	}
	out := &pb.CredentialDescribeResponse{
		Name:           info.Name,
		CurrentVersion: info.CurrentVersion,
		Destroyed:      info.Destroyed,
		Metadata:       info.Metadata,
	}
	if !info.DeletedAt.IsZero() {
		out.DeletedAtUnixNano = info.DeletedAt.UnixNano()
	}
	resp, err := proto.Marshal(out)
	if err != nil {
		return nil, &MarshalError{Err: err}
	}
	return resp, nil
}
