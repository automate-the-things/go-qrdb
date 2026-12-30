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
	"encoding/json"
	"math"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Compile-time interface assertion.
var _ transport.ServicePrincipalClient = (*Transport)(nil)

// ServicePrincipalClient implementation: the serviceprincipal.* QUIC methods,
// framed with the gRPC protobuf messages. The server handlers live in
// pkg/api/quic/handlers_service_principals.go. The conversions are this
// package's own: importing the servers' would add their package to the lean
// standalone build.

// CreateServicePrincipal implements transport.ServicePrincipalClient.
func (t *Transport) CreateServicePrincipal(ctx context.Context, req *transport.CreateServicePrincipalRequest) (*transport.ServicePrincipal, error) {
	const method = "CreateServicePrincipal"
	if req == nil {
		return nil, nilPrincipalRequest(method)
	}
	in := &pb.CreateServicePrincipalRequest{TenantId: req.TenantID, Name: req.Name}
	var resp pb.ServicePrincipal
	if err := t.protoCall(ctx, "serviceprincipal.Create", in, &resp); err != nil {
		return nil, err
	}
	return decodePrincipal[transport.ServicePrincipal](method, &resp)
}

// GetServicePrincipal implements transport.ServicePrincipalClient.
func (t *Transport) GetServicePrincipal(ctx context.Context, id string) (*transport.ServicePrincipal, error) {
	return t.servicePrincipal(ctx, "GetServicePrincipal", "serviceprincipal.Get", id)
}

// ListServicePrincipals implements transport.ServicePrincipalClient.
func (t *Transport) ListServicePrincipals(ctx context.Context, req *transport.ListServicePrincipalsRequest) (*transport.ListServicePrincipalsResponse, error) {
	const method = "ListServicePrincipals"
	if req == nil {
		return nil, nilPrincipalRequest(method)
	}
	in := &pb.ListServicePrincipalsRequest{TenantId: req.TenantID, Page: pageInt32(req.Page), PageSize: pageInt32(req.PageSize)}
	var resp pb.ListServicePrincipalsResponse
	if err := t.protoCall(ctx, "serviceprincipal.List", in, &resp); err != nil {
		return nil, err
	}
	return decodePrincipal[transport.ListServicePrincipalsResponse](method, &resp)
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
		return nil, nilPrincipalRequest(method)
	}
	in := &pb.BindServicePrincipalCertificateRequest{Id: req.ID, Name: req.Name, Issuer: req.Issuer}
	var resp pb.ServicePrincipal
	if err := t.protoCall(ctx, "serviceprincipal.BindCertificate", in, &resp); err != nil {
		return nil, err
	}
	return decodePrincipal[transport.ServicePrincipal](method, &resp)
}

// CreateServicePrincipalClientCredential implements
// transport.ServicePrincipalClient.
func (t *Transport) CreateServicePrincipalClientCredential(ctx context.Context, id string) (*transport.ServicePrincipalClientCredential, error) {
	var resp pb.ServicePrincipalClientCredential
	if err := t.protoCall(ctx, "serviceprincipal.CreateClientCredential", &pb.ServicePrincipalRequest{Id: id}, &resp); err != nil {
		return nil, err
	}
	return decodePrincipal[transport.ServicePrincipalClientCredential]("CreateServicePrincipalClientCredential", &resp)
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
	return decodePrincipal[transport.ServicePrincipal](method, &resp)
}

// decodePrincipal converts a reply to T through JSON: the reply's JSON form is
// the encoding T has on REST and MCP. A field left unset is encoded too, so an
// empty page is an empty, non-nil slice and a missing timestamp is refused. A
// reply that does not decode is a RequestError for method.
func decodePrincipal[T any](method string, m proto.Message) (*T, error) {
	data, err := protojson.MarshalOptions{EmitDefaultValues: true}.Marshal(m)
	if err != nil {
		return nil, &transport.RequestError{Method: method, Err: err}
	}
	out := new(T)
	if err := json.Unmarshal(data, out); err != nil {
		return nil, &transport.RequestError{Method: method, Err: err}
	}
	return out, nil
}

// pageInt32 narrows a page number or size to the wire's int32.
func pageInt32(n int) int32 {
	return int32(min(max(n, math.MinInt32), math.MaxInt32))
}

// nilPrincipalRequest is the error a verb returns for a nil request.
func nilPrincipalRequest(method string) error {
	return &transport.RequestError{Method: method, Err: &transport.NilRequestError{}}
}
