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
