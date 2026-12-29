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

// unmarshalCredentialKeyRequest decodes payload into req and returns the
// configured credential service's data-key verbs.
func (s *Server) unmarshalCredentialKeyRequest(payload []byte, req proto.Message) (service.CredentialKeyServicer, error) {
	if s.credentialSvc == nil {
		return nil, &ServiceNotConfiguredError{Service: "credential"}
	}
	ks, err := service.CredentialKeys(s.credentialSvc)
	if err != nil {
		return nil, err
	}
	if err := proto.Unmarshal(payload, req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}
	return ks, nil
}

func (s *Server) handleRewrapCredentialKey(ctx context.Context, payload []byte) ([]byte, error) {
	ks, err := s.unmarshalCredentialKeyRequest(payload, &pb.RewrapCredentialKeyRequest{})
	if err != nil {
		return nil, err
	}
	return nil, ks.RewrapCredentialKey(ctx)
}

func (s *Server) handleCredentialKeyStatus(ctx context.Context, payload []byte) ([]byte, error) {
	ks, err := s.unmarshalCredentialKeyRequest(payload, &pb.CredentialKeyStatusRequest{})
	if err != nil {
		return nil, err
	}
	wrappings, err := ks.CredentialKeyStatus(ctx)
	if err != nil {
		return nil, err
	}
	out := &pb.CredentialKeyStatusResponse{Wrappings: make([]*pb.CredentialKeyWrapping, 0, len(wrappings))}
	for _, w := range wrappings {
		out.Wrappings = append(out.Wrappings, &pb.CredentialKeyWrapping{
			ReplicaId:         w.ReplicaID,
			TenantId:          w.TenantID,
			Wrapper:           w.Wrapper,
			CreatedAtUnixNano: w.CreatedAt.UnixNano(),
		})
	}
	resp, err := proto.Marshal(out)
	if err != nil {
		return nil, &MarshalError{Err: err}
	}
	return resp, nil
}
