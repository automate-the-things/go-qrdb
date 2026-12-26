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
	"github.com/jeremyhahn/go-qrdb/pkg/auth/abac"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/policywire"
)

// ABAC policy handlers. Frames carry the gRPC protobuf messages, converted
// by policywire so spec.enabled keeps its presence; the tenant scoping is
// service.PolicyServicer's.

// handlePolicyCreate serves "abacpolicy.Create".
func (s *Server) handlePolicyCreate(ctx context.Context, payload []byte) ([]byte, error) {
	p, err := unmarshalPolicy(payload)
	if err != nil {
		return nil, err
	}
	return marshalPolicy(s.policySvc.CreatePolicy(ctx, p))
}

// handlePolicyGet serves "abacpolicy.Get".
func (s *Server) handlePolicyGet(ctx context.Context, payload []byte) ([]byte, error) {
	var req pb.ABACPolicyRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}
	return marshalPolicy(s.policySvc.GetPolicy(ctx, req.GetTenantId(), req.GetName()))
}

// handlePolicyList serves "abacpolicy.List".
func (s *Server) handlePolicyList(ctx context.Context, payload []byte) ([]byte, error) {
	var req pb.ABACPolicyListRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}
	page, err := s.policySvc.ListPolicies(ctx, req.GetTenantId(), req.GetPageToken(), int(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	resp, err := policywire.ListToProto(page.Policies, page.NextPageToken, page.Total)
	if err != nil {
		return nil, err
	}
	return marshalReply(resp)
}

// handlePolicyUpdate serves "abacpolicy.Update".
func (s *Server) handlePolicyUpdate(ctx context.Context, payload []byte) ([]byte, error) {
	p, err := unmarshalPolicy(payload)
	if err != nil {
		return nil, err
	}
	return marshalPolicy(s.policySvc.UpdatePolicy(ctx, p))
}

// handlePolicyDelete serves "abacpolicy.Delete".
func (s *Server) handlePolicyDelete(ctx context.Context, payload []byte) ([]byte, error) {
	var req pb.ABACPolicyRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}
	if err := s.policySvc.DeletePolicy(ctx, req.GetTenantId(), req.GetName()); err != nil {
		return nil, err
	}
	return []byte{}, nil
}

// unmarshalPolicy decodes a policy frame, refusing one whose wire form does
// not convert as an invalid policy.
func unmarshalPolicy(payload []byte) (*abac.Policy, error) {
	var m pb.ABACPolicy
	if err := proto.Unmarshal(payload, &m); err != nil {
		return nil, &UnmarshalError{Err: err}
	}
	p, err := policywire.FromProto(&m)
	if err != nil {
		return nil, &service.PolicyInvalidError{Name: m.GetMetadata().GetName(), Reason: "decode", Err: err}
	}
	return p, nil
}

// marshalPolicy encodes a stored policy as a response frame.
func marshalPolicy(p *abac.Policy, err error) ([]byte, error) {
	if err != nil {
		return nil, err
	}
	m, err := policywire.ToProto(p)
	if err != nil {
		return nil, err
	}
	return marshalReply(m)
}
