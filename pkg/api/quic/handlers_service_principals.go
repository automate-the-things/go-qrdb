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
	"github.com/jeremyhahn/go-qrdb/pkg/api/principalwire"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal"
)

// Service principal handlers. Frames carry the gRPC protobuf messages; the
// store binds every verb to the caller's tenant.

// marshalServicePrincipal encodes a record as a response frame.
func marshalServicePrincipal(p *serviceprincipal.ServicePrincipal, err error) ([]byte, error) {
	if err != nil {
		return nil, err
	}
	return marshalReply(principalwire.ToProto(p))
}

// handleServicePrincipalCreate serves "serviceprincipal.Create".
func (s *Server) handleServicePrincipalCreate(ctx context.Context, payload []byte) ([]byte, error) {
	var req pb.CreateServicePrincipalRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}
	return marshalServicePrincipal(s.servicePrincipals.Create(ctx, principalwire.CreateFromProto(&req)))
}

// handleServicePrincipalGet serves "serviceprincipal.Get".
func (s *Server) handleServicePrincipalGet(ctx context.Context, payload []byte) ([]byte, error) {
	var req pb.ServicePrincipalRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}
	return marshalServicePrincipal(s.servicePrincipals.Get(ctx, req.GetId()))
}

// handleServicePrincipalList serves "serviceprincipal.List".
func (s *Server) handleServicePrincipalList(ctx context.Context, payload []byte) ([]byte, error) {
	var req pb.ListServicePrincipalsRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}
	resp, err := s.servicePrincipals.List(ctx, principalwire.ListFromProto(&req))
	if err != nil {
		return nil, err
	}
	return marshalReply(principalwire.PageToProto(resp))
}

// handleServicePrincipalDisable serves "serviceprincipal.Disable".
func (s *Server) handleServicePrincipalDisable(ctx context.Context, payload []byte) ([]byte, error) {
	var req pb.ServicePrincipalRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}
	return marshalServicePrincipal(s.servicePrincipals.Disable(ctx, req.GetId()))
}

// handleServicePrincipalDelete serves "serviceprincipal.Delete".
func (s *Server) handleServicePrincipalDelete(ctx context.Context, payload []byte) ([]byte, error) {
	var req pb.ServicePrincipalRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}
	if _, err := s.servicePrincipals.Delete(ctx, req.GetId()); err != nil {
		return nil, err
	}
	return []byte{}, nil
}

// handleServicePrincipalBindCertificate serves
// "serviceprincipal.BindCertificate".
func (s *Server) handleServicePrincipalBindCertificate(ctx context.Context, payload []byte) ([]byte, error) {
	var req pb.BindServicePrincipalCertificateRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}
	return marshalServicePrincipal(s.servicePrincipals.BindCertificate(ctx, principalwire.BindFromProto(&req)))
}

// handleServicePrincipalCreateClientCredential serves
// "serviceprincipal.CreateClientCredential". Its answer is the only one that
// carries the secret.
func (s *Server) handleServicePrincipalCreateClientCredential(ctx context.Context, payload []byte) ([]byte, error) {
	var req pb.ServicePrincipalRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}
	made, err := s.servicePrincipals.CreateClientCredential(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	return marshalReply(principalwire.ClientCredentialToProto(made))
}

// handleServicePrincipalUnbindCredential serves
// "serviceprincipal.UnbindCredential".
func (s *Server) handleServicePrincipalUnbindCredential(ctx context.Context, payload []byte) ([]byte, error) {
	var req pb.UnbindServicePrincipalCredentialRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}
	if _, err := s.servicePrincipals.Unbind(ctx, req.GetId(), req.GetCredentialId()); err != nil {
		return nil, err
	}
	return []byte{}, nil
}

// handleServicePrincipalBindRole serves "serviceprincipal.BindRole".
func (s *Server) handleServicePrincipalBindRole(ctx context.Context, payload []byte) ([]byte, error) {
	var req pb.ServicePrincipalRoleRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}
	return marshalServicePrincipal(s.servicePrincipals.BindRole(ctx, req.GetId(), req.GetRoleId(), s.authMW.ServiceRoleBinding(s.roleSvc, req.GetId())))
}

// handleServicePrincipalUnbindRole serves "serviceprincipal.UnbindRole".
func (s *Server) handleServicePrincipalUnbindRole(ctx context.Context, payload []byte) ([]byte, error) {
	var req pb.ServicePrincipalRoleRequest
	if err := proto.Unmarshal(payload, &req); err != nil {
		return nil, &UnmarshalError{Err: err}
	}
	return marshalServicePrincipal(s.servicePrincipals.UnbindRole(ctx, req.GetId(), req.GetRoleId(), s.authMW.ServiceRoleUnbinding()))
}
