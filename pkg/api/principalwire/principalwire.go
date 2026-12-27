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

// Package principalwire is the one conversion between a service principal
// record (pkg/serviceprincipal) and its protobuf form, shared by the gRPC and
// QUIC servers and the SDK's gRPC, unix and QUIC transports. REST and MCP carry
// the record's own JSON encoding and need no conversion.
package principalwire

import (
	"fmt"
	"math"
	"time"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal"
)

// TimestampError reports a record timestamp that is not RFC 3339.
type TimestampError struct {
	Field string
	Value string
	Err   error
}

func (e *TimestampError) Error() string {
	return fmt.Sprintf("principalwire: %s %q is not an RFC 3339 timestamp: %v", e.Field, e.Value, e.Err)
}

func (e *TimestampError) Unwrap() error { return e.Err }

// ToProto converts a record to its protobuf form. A nil record converts to nil.
func ToProto(p *serviceprincipal.ServicePrincipal) *pb.ServicePrincipal {
	if p == nil {
		return nil
	}
	m := &pb.ServicePrincipal{
		Id:        p.ID,
		TenantId:  p.TenantID,
		Kind:      p.Kind,
		Name:      p.Name,
		State:     string(p.State),
		CreatedAt: p.CreatedAt.UTC().Format(time.RFC3339Nano),
		UpdatedAt: p.UpdatedAt.UTC().Format(time.RFC3339Nano),
	}
	for _, c := range p.Credentials {
		m.Credentials = append(m.Credentials, &pb.ServicePrincipalCredential{
			Id:        c.ID,
			Kind:      string(c.Kind),
			Name:      c.Name,
			Issuer:    c.Issuer,
			SecretRef: c.SecretRef,
			CreatedAt: c.CreatedAt.UTC().Format(time.RFC3339Nano),
		})
	}
	m.RoleIds = p.RoleIDs
	if by := p.Management; by != nil {
		m.Management = &pb.ServicePrincipalManagement{
			Creator:    &pb.ServicePrincipalCreator{Kind: string(by.Creator.Kind), TenantId: by.Creator.TenantID, Id: by.Creator.ID},
			Transports: by.Transports,
		}
	}
	return m
}

// FromProto converts a protobuf record. A nil message converts to nil.
func FromProto(m *pb.ServicePrincipal) (*serviceprincipal.ServicePrincipal, error) {
	if m == nil {
		return nil, nil
	}
	created, err := parseTime("created_at", m.GetCreatedAt())
	if err != nil {
		return nil, err
	}
	updated, err := parseTime("updated_at", m.GetUpdatedAt())
	if err != nil {
		return nil, err
	}
	p := &serviceprincipal.ServicePrincipal{
		ID:        m.GetId(),
		TenantID:  m.GetTenantId(),
		Kind:      m.GetKind(),
		Name:      m.GetName(),
		State:     serviceprincipal.State(m.GetState()),
		CreatedAt: created,
		UpdatedAt: updated,
	}
	for _, c := range m.GetCredentials() {
		bound, err := parseTime("credentials.created_at", c.GetCreatedAt())
		if err != nil {
			return nil, err
		}
		p.Credentials = append(p.Credentials, serviceprincipal.Credential{
			ID:        c.GetId(),
			Kind:      serviceprincipal.CredentialKind(c.GetKind()),
			Name:      c.GetName(),
			Issuer:    c.GetIssuer(),
			SecretRef: c.GetSecretRef(),
			CreatedAt: bound,
		})
	}
	p.RoleIDs = m.GetRoleIds()
	if by := m.GetManagement(); by != nil {
		p.Management = &serviceprincipal.Management{
			Creator: serviceprincipal.Creator{
				Kind:     serviceprincipal.CreatorKind(by.GetCreator().GetKind()),
				TenantID: by.GetCreator().GetTenantId(),
				ID:       by.GetCreator().GetId(),
			},
			Transports: by.GetTransports(),
		}
	}
	return p, nil
}

// BindToProto converts a bind request.
func BindToProto(req *serviceprincipal.BindCertificateRequest) *pb.BindServicePrincipalCertificateRequest {
	return &pb.BindServicePrincipalCertificateRequest{Id: req.ID, Name: req.Name, Issuer: req.Issuer}
}

// BindFromProto converts a protobuf bind request.
func BindFromProto(m *pb.BindServicePrincipalCertificateRequest) *serviceprincipal.BindCertificateRequest {
	return &serviceprincipal.BindCertificateRequest{ID: m.GetId(), Name: m.GetName(), Issuer: m.GetIssuer()}
}

// ClientCredentialToProto converts a client credential just created, its
// secret included.
func ClientCredentialToProto(c *serviceprincipal.ClientCredential) *pb.ServicePrincipalClientCredential {
	return &pb.ServicePrincipalClientCredential{
		ServicePrincipal: ToProto(c.ServicePrincipal),
		CredentialId:     c.CredentialID,
		ClientId:         c.ClientID,
		Secret:           c.Secret,
	}
}

// ClientCredentialFromProto converts a protobuf client credential.
func ClientCredentialFromProto(m *pb.ServicePrincipalClientCredential) (*serviceprincipal.ClientCredential, error) {
	p, err := FromProto(m.GetServicePrincipal())
	if err != nil {
		return nil, err
	}
	return &serviceprincipal.ClientCredential{
		ServicePrincipal: p,
		CredentialID:     m.GetCredentialId(),
		ClientID:         m.GetClientId(),
		Secret:           m.GetSecret(),
	}, nil
}

// CreateToProto converts a create request.
func CreateToProto(req *serviceprincipal.CreateRequest) *pb.CreateServicePrincipalRequest {
	return &pb.CreateServicePrincipalRequest{TenantId: req.TenantID, Name: req.Name, Managed: req.Managed, Transports: req.Transports}
}

// CreateFromProto converts a protobuf create request.
func CreateFromProto(m *pb.CreateServicePrincipalRequest) *serviceprincipal.CreateRequest {
	return &serviceprincipal.CreateRequest{TenantID: m.GetTenantId(), Name: m.GetName(), Managed: m.GetManaged(), Transports: m.GetTransports()}
}

// ListToProto converts a list request.
func ListToProto(req *serviceprincipal.ListRequest) *pb.ListServicePrincipalsRequest {
	return &pb.ListServicePrincipalsRequest{TenantId: req.TenantID, Page: clamp(req.Page), PageSize: clamp(req.PageSize)}
}

// ListFromProto converts a protobuf list request.
func ListFromProto(m *pb.ListServicePrincipalsRequest) *serviceprincipal.ListRequest {
	return &serviceprincipal.ListRequest{TenantID: m.GetTenantId(), Page: int(m.GetPage()), PageSize: int(m.GetPageSize())}
}

// PageToProto converts one page of records.
func PageToProto(resp *serviceprincipal.ListResponse) *pb.ListServicePrincipalsResponse {
	out := &pb.ListServicePrincipalsResponse{
		ServicePrincipals: make([]*pb.ServicePrincipal, 0, len(resp.ServicePrincipals)),
		Total:             clamp(resp.Total),
		HasMore:           resp.HasMore,
	}
	for _, p := range resp.ServicePrincipals {
		out.ServicePrincipals = append(out.ServicePrincipals, ToProto(p))
	}
	return out
}

// PageFromProto converts one protobuf page. An empty page is an empty, non-nil
// slice, as on every other transport.
func PageFromProto(m *pb.ListServicePrincipalsResponse) (*serviceprincipal.ListResponse, error) {
	out := &serviceprincipal.ListResponse{
		ServicePrincipals: make([]*serviceprincipal.ServicePrincipal, 0, len(m.GetServicePrincipals())),
		Total:             int(m.GetTotal()),
		HasMore:           m.GetHasMore(),
	}
	for _, r := range m.GetServicePrincipals() {
		p, err := FromProto(r)
		if err != nil {
			return nil, err
		}
		out.ServicePrincipals = append(out.ServicePrincipals, p)
	}
	return out, nil
}

// clamp narrows a page number, size or total to the wire's int32.
func clamp(n int) int32 {
	return int32(min(max(n, math.MinInt32), math.MaxInt32))
}

func parseTime(field, value string) (time.Time, error) {
	t, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		return time.Time{}, &TimestampError{Field: field, Value: value, Err: err}
	}
	return t.UTC(), nil
}
