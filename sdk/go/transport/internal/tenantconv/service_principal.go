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

package tenantconv

import (
	"context"
	"fmt"
	"math"
	"time"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TimestampError reports a record timestamp that is not RFC 3339.
type TimestampError struct {
	Field string
	Value string
	Err   error
}

func (e *TimestampError) Error() string {
	return fmt.Sprintf("tenantconv: %s %q is not an RFC 3339 timestamp: %v", e.Field, e.Value, e.Err)
}

func (e *TimestampError) Unwrap() error { return e.Err }

// ServicePrincipalCaller issues the service principal RPCs over a QRDBService
// client, mapping a gRPC status through MapError. The gRPC and Unix transports
// both hold one.
type ServicePrincipalCaller struct {
	Client   pb.QRDBServiceClient
	MapError func(method string, err error) error
}

// Create creates a service principal.
func (c ServicePrincipalCaller) Create(ctx context.Context, req *transport.CreateServicePrincipalRequest) (*transport.ServicePrincipal, error) {
	const method = "CreateServicePrincipal"
	if req == nil {
		return nil, NilRequest(method)
	}
	resp, err := c.Client.CreateServicePrincipal(ctx, CreateServicePrincipalToProto(req))
	return c.record(method, resp, err)
}

// Get reads one service principal.
func (c ServicePrincipalCaller) Get(ctx context.Context, id string) (*transport.ServicePrincipal, error) {
	resp, err := c.Client.GetServicePrincipal(ctx, &pb.ServicePrincipalRequest{Id: id})
	return c.record("GetServicePrincipal", resp, err)
}

// List reads one page of service principals.
func (c ServicePrincipalCaller) List(ctx context.Context, req *transport.ListServicePrincipalsRequest) (*transport.ListServicePrincipalsResponse, error) {
	const method = "ListServicePrincipals"
	if req == nil {
		return nil, NilRequest(method)
	}
	resp, err := c.Client.ListServicePrincipals(ctx, ListServicePrincipalsToProto(req))
	if err != nil {
		return nil, c.MapError(method, err)
	}
	return DecodeServicePrincipals(method, resp)
}

// Disable disables a service principal.
func (c ServicePrincipalCaller) Disable(ctx context.Context, id string) (*transport.ServicePrincipal, error) {
	resp, err := c.Client.DisableServicePrincipal(ctx, &pb.ServicePrincipalRequest{Id: id})
	return c.record("DisableServicePrincipal", resp, err)
}

// Delete deletes a service principal.
func (c ServicePrincipalCaller) Delete(ctx context.Context, id string) error {
	if _, err := c.Client.DeleteServicePrincipal(ctx, &pb.ServicePrincipalRequest{Id: id}); err != nil {
		return c.MapError("DeleteServicePrincipal", err)
	}
	return nil
}

func (c ServicePrincipalCaller) record(method string, resp *pb.ServicePrincipal, err error) (*transport.ServicePrincipal, error) {
	if err != nil {
		return nil, c.MapError(method, err)
	}
	return DecodeServicePrincipal(method, resp)
}

// DecodeServicePrincipal converts a record reply. A reply that does not decode
// is a RequestError for method.
func DecodeServicePrincipal(method string, m *pb.ServicePrincipal) (*transport.ServicePrincipal, error) {
	p, err := servicePrincipalFromProto(m)
	if err != nil {
		return nil, &transport.RequestError{Method: method, Err: err}
	}
	return p, nil
}

// DecodeServicePrincipals converts a list reply. A reply that does not decode
// is a RequestError for method.
func DecodeServicePrincipals(method string, m *pb.ListServicePrincipalsResponse) (*transport.ListServicePrincipalsResponse, error) {
	page, err := servicePrincipalsFromProto(m)
	if err != nil {
		return nil, &transport.RequestError{Method: method, Err: err}
	}
	return page, nil
}

// NilRequest is the error a verb returns for a nil request.
func NilRequest(method string) error {
	return &transport.RequestError{Method: method, Err: &transport.NilRequestError{}}
}

// CreateServicePrincipalToProto converts a create request.
func CreateServicePrincipalToProto(req *transport.CreateServicePrincipalRequest) *pb.CreateServicePrincipalRequest {
	return &pb.CreateServicePrincipalRequest{TenantId: req.TenantID, Name: req.Name}
}

// ListServicePrincipalsToProto converts a list request.
func ListServicePrincipalsToProto(req *transport.ListServicePrincipalsRequest) *pb.ListServicePrincipalsRequest {
	return &pb.ListServicePrincipalsRequest{TenantId: req.TenantID, Page: clamp(req.Page), PageSize: clamp(req.PageSize)}
}

// servicePrincipalFromProto converts a protobuf record. A nil message converts
// to nil.
func servicePrincipalFromProto(m *pb.ServicePrincipal) (*transport.ServicePrincipal, error) {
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
	return &transport.ServicePrincipal{
		ID:        m.GetId(),
		TenantID:  m.GetTenantId(),
		Kind:      m.GetKind(),
		Name:      m.GetName(),
		State:     serviceprincipal.State(m.GetState()),
		CreatedAt: created,
		UpdatedAt: updated,
	}, nil
}

// servicePrincipalsFromProto converts one protobuf page. An empty page is an
// empty, non-nil slice, as on every other transport.
func servicePrincipalsFromProto(m *pb.ListServicePrincipalsResponse) (*transport.ListServicePrincipalsResponse, error) {
	out := &transport.ListServicePrincipalsResponse{
		ServicePrincipals: make([]*transport.ServicePrincipal, 0, len(m.GetServicePrincipals())),
		Total:             int(m.GetTotal()),
		HasMore:           m.GetHasMore(),
	}
	for _, r := range m.GetServicePrincipals() {
		p, err := servicePrincipalFromProto(r)
		if err != nil {
			return nil, err
		}
		out.ServicePrincipals = append(out.ServicePrincipals, p)
	}
	return out, nil
}

// clamp narrows a page number or size to the wire's int32.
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
