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

// Package principalconv issues the service principal RPCs for the gRPC and
// Unix transports, which speak the same protobuf service.
package principalconv

import (
	"context"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/principalwire"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Caller issues the RPCs over a QRDBService client, mapping a gRPC status
// through MapError.
type Caller struct {
	Client   pb.QRDBServiceClient
	MapError func(method string, err error) error
}

// Create creates a service principal.
func (c Caller) Create(ctx context.Context, req *transport.CreateServicePrincipalRequest) (*transport.ServicePrincipal, error) {
	const method = "CreateServicePrincipal"
	if req == nil {
		return nil, NilRequest(method)
	}
	resp, err := c.Client.CreateServicePrincipal(ctx, principalwire.CreateToProto(req))
	return c.record(method, resp, err)
}

// Get reads one service principal.
func (c Caller) Get(ctx context.Context, id string) (*transport.ServicePrincipal, error) {
	resp, err := c.Client.GetServicePrincipal(ctx, &pb.ServicePrincipalRequest{Id: id})
	return c.record("GetServicePrincipal", resp, err)
}

// List reads one page of service principals.
func (c Caller) List(ctx context.Context, req *transport.ListServicePrincipalsRequest) (*transport.ListServicePrincipalsResponse, error) {
	const method = "ListServicePrincipals"
	if req == nil {
		return nil, NilRequest(method)
	}
	resp, err := c.Client.ListServicePrincipals(ctx, principalwire.ListToProto(req))
	if err != nil {
		return nil, c.MapError(method, err)
	}
	return DecodePage(method, resp)
}

// Disable disables a service principal.
func (c Caller) Disable(ctx context.Context, id string) (*transport.ServicePrincipal, error) {
	resp, err := c.Client.DisableServicePrincipal(ctx, &pb.ServicePrincipalRequest{Id: id})
	return c.record("DisableServicePrincipal", resp, err)
}

// Delete deletes a service principal.
func (c Caller) Delete(ctx context.Context, id string) error {
	if _, err := c.Client.DeleteServicePrincipal(ctx, &pb.ServicePrincipalRequest{Id: id}); err != nil {
		return c.MapError("DeleteServicePrincipal", err)
	}
	return nil
}

// Bind binds a workload certificate.
func (c Caller) Bind(ctx context.Context, req *transport.BindServicePrincipalCertificateRequest) (*transport.ServicePrincipal, error) {
	const method = "BindServicePrincipalCertificate"
	if req == nil {
		return nil, NilRequest(method)
	}
	resp, err := c.Client.BindServicePrincipalCertificate(ctx, principalwire.BindToProto(req))
	return c.record(method, resp, err)
}

// CreateClientCredential creates a client credential.
func (c Caller) CreateClientCredential(ctx context.Context, id string) (*transport.ServicePrincipalClientCredential, error) {
	const method = "CreateServicePrincipalClientCredential"
	resp, err := c.Client.CreateServicePrincipalClientCredential(ctx, &pb.ServicePrincipalRequest{Id: id})
	if err != nil {
		return nil, c.MapError(method, err)
	}
	return DecodeClientCredential(method, resp)
}

// Unbind removes one credential.
func (c Caller) Unbind(ctx context.Context, id, credentialID string) error {
	req := &pb.UnbindServicePrincipalCredentialRequest{Id: id, CredentialId: credentialID}
	if _, err := c.Client.UnbindServicePrincipalCredential(ctx, req); err != nil {
		return c.MapError("UnbindServicePrincipalCredential", err)
	}
	return nil
}

// BindRole binds a role.
func (c Caller) BindRole(ctx context.Context, id, roleID string) (*transport.ServicePrincipal, error) {
	resp, err := c.Client.BindServicePrincipalRole(ctx, &pb.ServicePrincipalRoleRequest{Id: id, RoleId: roleID})
	return c.record("BindServicePrincipalRole", resp, err)
}

// UnbindRole unbinds a role.
func (c Caller) UnbindRole(ctx context.Context, id, roleID string) (*transport.ServicePrincipal, error) {
	resp, err := c.Client.UnbindServicePrincipalRole(ctx, &pb.ServicePrincipalRoleRequest{Id: id, RoleId: roleID})
	return c.record("UnbindServicePrincipalRole", resp, err)
}

func (c Caller) record(method string, resp *pb.ServicePrincipal, err error) (*transport.ServicePrincipal, error) {
	if err != nil {
		return nil, c.MapError(method, err)
	}
	return Decode(method, resp)
}

// Decode converts a record reply. A reply that does not decode is a
// RequestError for method.
func Decode(method string, m *pb.ServicePrincipal) (*transport.ServicePrincipal, error) {
	p, err := principalwire.FromProto(m)
	if err != nil {
		return nil, &transport.RequestError{Method: method, Err: err}
	}
	return p, nil
}

// DecodePage converts a list reply. A reply that does not decode is a
// RequestError for method.
func DecodePage(method string, m *pb.ListServicePrincipalsResponse) (*transport.ListServicePrincipalsResponse, error) {
	page, err := principalwire.PageFromProto(m)
	if err != nil {
		return nil, &transport.RequestError{Method: method, Err: err}
	}
	return page, nil
}

// DecodeClientCredential converts a client credential reply. A reply that does
// not decode is a RequestError for method.
func DecodeClientCredential(method string, m *pb.ServicePrincipalClientCredential) (*transport.ServicePrincipalClientCredential, error) {
	made, err := principalwire.ClientCredentialFromProto(m)
	if err != nil {
		return nil, &transport.RequestError{Method: method, Err: err}
	}
	return made, nil
}

// NilRequest is the error a verb returns for a nil request.
func NilRequest(method string) error {
	return &transport.RequestError{Method: method, Err: &transport.NilRequestError{}}
}
