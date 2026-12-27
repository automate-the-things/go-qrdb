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

	"google.golang.org/protobuf/types/known/emptypb"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/principalwire"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/principalconv"
)

// Compile-time interface assertion.
var _ transport.ServicePrincipalClient = (*Transport)(nil)

// ServicePrincipalClient implementation: the serviceprincipal.* QUIC methods,
// framed with the gRPC protobuf messages. The server handlers live in
// pkg/api/quic/handlers_service_principals.go.

// CreateServicePrincipal implements transport.ServicePrincipalClient.
func (t *Transport) CreateServicePrincipal(ctx context.Context, req *transport.CreateServicePrincipalRequest) (*transport.ServicePrincipal, error) {
	const method = "CreateServicePrincipal"
	if req == nil {
		return nil, principalconv.NilRequest(method)
	}
	var resp pb.ServicePrincipal
	if err := t.protoCall(ctx, "serviceprincipal.Create", principalwire.CreateToProto(req), &resp); err != nil {
		return nil, err
	}
	return principalconv.Decode(method, &resp)
}

// GetServicePrincipal implements transport.ServicePrincipalClient.
func (t *Transport) GetServicePrincipal(ctx context.Context, id string) (*transport.ServicePrincipal, error) {
	return t.servicePrincipal(ctx, "GetServicePrincipal", "serviceprincipal.Get", id)
}

// ListServicePrincipals implements transport.ServicePrincipalClient.
func (t *Transport) ListServicePrincipals(ctx context.Context, req *transport.ListServicePrincipalsRequest) (*transport.ListServicePrincipalsResponse, error) {
	const method = "ListServicePrincipals"
	if req == nil {
		return nil, principalconv.NilRequest(method)
	}
	var resp pb.ListServicePrincipalsResponse
	if err := t.protoCall(ctx, "serviceprincipal.List", principalwire.ListToProto(req), &resp); err != nil {
		return nil, err
	}
	return principalconv.DecodePage(method, &resp)
}

// DisableServicePrincipal implements transport.ServicePrincipalClient.
func (t *Transport) DisableServicePrincipal(ctx context.Context, id string) (*transport.ServicePrincipal, error) {
	return t.servicePrincipal(ctx, "DisableServicePrincipal", "serviceprincipal.Disable", id)
}

// DeleteServicePrincipal implements transport.ServicePrincipalClient.
func (t *Transport) DeleteServicePrincipal(ctx context.Context, id string) error {
	return t.protoCall(ctx, "serviceprincipal.Delete", &pb.ServicePrincipalRequest{Id: id}, &emptypb.Empty{})
}

// BindServicePrincipalCertificate implements transport.ServicePrincipalClient.
func (t *Transport) BindServicePrincipalCertificate(ctx context.Context, req *transport.BindServicePrincipalCertificateRequest) (*transport.ServicePrincipal, error) {
	const method = "BindServicePrincipalCertificate"
	if req == nil {
		return nil, principalconv.NilRequest(method)
	}
	var resp pb.ServicePrincipal
	if err := t.protoCall(ctx, "serviceprincipal.BindCertificate", principalwire.BindToProto(req), &resp); err != nil {
		return nil, err
	}
	return principalconv.Decode(method, &resp)
}

// CreateServicePrincipalClientCredential implements
// transport.ServicePrincipalClient.
func (t *Transport) CreateServicePrincipalClientCredential(ctx context.Context, id string) (*transport.ServicePrincipalClientCredential, error) {
	var resp pb.ServicePrincipalClientCredential
	if err := t.protoCall(ctx, "serviceprincipal.CreateClientCredential", &pb.ServicePrincipalRequest{Id: id}, &resp); err != nil {
		return nil, err
	}
	return principalconv.DecodeClientCredential("CreateServicePrincipalClientCredential", &resp)
}

// UnbindServicePrincipalCredential implements transport.ServicePrincipalClient.
func (t *Transport) UnbindServicePrincipalCredential(ctx context.Context, id, credentialID string) error {
	req := &pb.UnbindServicePrincipalCredentialRequest{Id: id, CredentialId: credentialID}
	return t.protoCall(ctx, "serviceprincipal.UnbindCredential", req, &emptypb.Empty{})
}

// servicePrincipal issues a verb that names one record and answers with it.
func (t *Transport) servicePrincipal(ctx context.Context, method, quicMethod, id string) (*transport.ServicePrincipal, error) {
	var resp pb.ServicePrincipal
	if err := t.protoCall(ctx, quicMethod, &pb.ServicePrincipalRequest{Id: id}, &resp); err != nil {
		return nil, err
	}
	return principalconv.Decode(method, &resp)
}

// BindServicePrincipalRole implements transport.ServicePrincipalClient.
func (t *Transport) BindServicePrincipalRole(ctx context.Context, id, roleID string) (*transport.ServicePrincipal, error) {
	var resp pb.ServicePrincipal
	if err := t.protoCall(ctx, "serviceprincipal.BindRole", &pb.ServicePrincipalRoleRequest{Id: id, RoleId: roleID}, &resp); err != nil {
		return nil, err
	}
	return principalconv.Decode("BindServicePrincipalRole", &resp)
}

// UnbindServicePrincipalRole implements transport.ServicePrincipalClient.
func (t *Transport) UnbindServicePrincipalRole(ctx context.Context, id, roleID string) (*transport.ServicePrincipal, error) {
	var resp pb.ServicePrincipal
	if err := t.protoCall(ctx, "serviceprincipal.UnbindRole", &pb.ServicePrincipalRoleRequest{Id: id, RoleId: roleID}, &resp); err != nil {
		return nil, err
	}
	return principalconv.Decode("UnbindServicePrincipalRole", &resp)
}
