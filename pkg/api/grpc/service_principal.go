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
	"github.com/jeremyhahn/go-qrdb/pkg/api/principalwire"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal"
)

// servicePrincipalsUnconfigured is the status for a server built without a
// service principal store.
func servicePrincipalsUnconfigured() error {
	return mapServiceError(&ServiceNotConfiguredError{Service: "service principal"})
}

// servicePrincipalResponse converts a record to its gRPC form.
func servicePrincipalResponse(p *serviceprincipal.ServicePrincipal, err error) (*pb.ServicePrincipal, error) {
	if err != nil {
		return nil, mapServiceError(err)
	}
	return principalwire.ToProto(p), nil
}

// CreateServicePrincipal creates an active service principal.
func (s *qrdbServiceServer) CreateServicePrincipal(ctx context.Context, req *pb.CreateServicePrincipalRequest) (*pb.ServicePrincipal, error) {
	if s.servicePrincipals == nil {
		return nil, servicePrincipalsUnconfigured()
	}
	return servicePrincipalResponse(s.servicePrincipals.Create(ctx, principalwire.CreateFromProto(req)))
}

// GetServicePrincipal returns one service principal by its identifier.
func (s *qrdbServiceServer) GetServicePrincipal(ctx context.Context, req *pb.ServicePrincipalRequest) (*pb.ServicePrincipal, error) {
	if s.servicePrincipals == nil {
		return nil, servicePrincipalsUnconfigured()
	}
	return servicePrincipalResponse(s.servicePrincipals.Get(ctx, req.GetId()))
}

// ListServicePrincipals returns one page of the tenant's service principals.
func (s *qrdbServiceServer) ListServicePrincipals(ctx context.Context, req *pb.ListServicePrincipalsRequest) (*pb.ListServicePrincipalsResponse, error) {
	if s.servicePrincipals == nil {
		return nil, servicePrincipalsUnconfigured()
	}
	resp, err := s.servicePrincipals.List(ctx, principalwire.ListFromProto(req))
	if err != nil {
		return nil, mapServiceError(err)
	}
	return principalwire.PageToProto(resp), nil
}

// DisableServicePrincipal disables a service principal.
func (s *qrdbServiceServer) DisableServicePrincipal(ctx context.Context, req *pb.ServicePrincipalRequest) (*pb.ServicePrincipal, error) {
	if s.servicePrincipals == nil {
		return nil, servicePrincipalsUnconfigured()
	}
	return servicePrincipalResponse(s.servicePrincipals.Disable(ctx, req.GetId()))
}

// DeleteServicePrincipal removes a service principal for good.
func (s *qrdbServiceServer) DeleteServicePrincipal(ctx context.Context, req *pb.ServicePrincipalRequest) (*emptypb.Empty, error) {
	if s.servicePrincipals == nil {
		return nil, servicePrincipalsUnconfigured()
	}
	if _, err := s.servicePrincipals.Delete(ctx, req.GetId()); err != nil {
		return nil, mapServiceError(err)
	}
	return &emptypb.Empty{}, nil
}

// BindServicePrincipalCertificate binds a workload certificate to a service
// principal.
func (s *qrdbServiceServer) BindServicePrincipalCertificate(ctx context.Context, req *pb.BindServicePrincipalCertificateRequest) (*pb.ServicePrincipal, error) {
	if s.servicePrincipals == nil {
		return nil, servicePrincipalsUnconfigured()
	}
	return servicePrincipalResponse(s.servicePrincipals.BindCertificate(ctx, principalwire.BindFromProto(req)))
}

// CreateServicePrincipalClientCredential creates a client credential and
// answers with its secret, which no other answer carries.
func (s *qrdbServiceServer) CreateServicePrincipalClientCredential(ctx context.Context, req *pb.ServicePrincipalRequest) (*pb.ServicePrincipalClientCredential, error) {
	if s.servicePrincipals == nil {
		return nil, servicePrincipalsUnconfigured()
	}
	made, err := s.servicePrincipals.CreateClientCredential(ctx, req.GetId())
	if err != nil {
		return nil, mapServiceError(err)
	}
	return principalwire.ClientCredentialToProto(made), nil
}

// UnbindServicePrincipalCredential removes one credential of a service
// principal.
func (s *qrdbServiceServer) UnbindServicePrincipalCredential(ctx context.Context, req *pb.UnbindServicePrincipalCredentialRequest) (*emptypb.Empty, error) {
	if s.servicePrincipals == nil {
		return nil, servicePrincipalsUnconfigured()
	}
	if _, err := s.servicePrincipals.Unbind(ctx, req.GetId(), req.GetCredentialId()); err != nil {
		return nil, mapServiceError(err)
	}
	return &emptypb.Empty{}, nil
}

// BindServicePrincipalRole gives a service principal one role of its tenant.
func (s *qrdbServiceServer) BindServicePrincipalRole(ctx context.Context, req *pb.ServicePrincipalRoleRequest) (*pb.ServicePrincipal, error) {
	if s.servicePrincipals == nil {
		return nil, servicePrincipalsUnconfigured()
	}
	return servicePrincipalResponse(s.servicePrincipals.BindRole(ctx, req.GetId(), req.GetRoleId(), s.authMW.ServiceRoleBinding(s.roleSvc, req.GetId())))
}

// UnbindServicePrincipalRole takes one role from a service principal.
func (s *qrdbServiceServer) UnbindServicePrincipalRole(ctx context.Context, req *pb.ServicePrincipalRoleRequest) (*pb.ServicePrincipal, error) {
	if s.servicePrincipals == nil {
		return nil, servicePrincipalsUnconfigured()
	}
	return servicePrincipalResponse(s.servicePrincipals.UnbindRole(ctx, req.GetId(), req.GetRoleId(), s.authMW.ServiceRoleUnbinding()))
}
