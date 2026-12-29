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

// Package principalwire is the server half of the conversion between a service
// principal record (pkg/serviceprincipal) and its protobuf form, shared by the
// gRPC and QUIC servers: it decodes requests and encodes replies. The SDK's
// transports hold the client half beside their other tenant conversions, so a
// client compiles no server package for it. REST and MCP carry the record's own
// JSON encoding and need no conversion.
package principalwire

import (
	"math"
	"time"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal"
)

// ToProto converts a record to its protobuf form. A nil record converts to nil.
func ToProto(p *serviceprincipal.ServicePrincipal) *pb.ServicePrincipal {
	if p == nil {
		return nil
	}
	return &pb.ServicePrincipal{
		Id:        p.ID,
		TenantId:  p.TenantID,
		Kind:      p.Kind,
		Name:      p.Name,
		State:     string(p.State),
		CreatedAt: p.CreatedAt.UTC().Format(time.RFC3339Nano),
		UpdatedAt: p.UpdatedAt.UTC().Format(time.RFC3339Nano),
	}
}

// CreateFromProto converts a protobuf create request.
func CreateFromProto(m *pb.CreateServicePrincipalRequest) *serviceprincipal.CreateRequest {
	return &serviceprincipal.CreateRequest{TenantID: m.GetTenantId(), Name: m.GetName()}
}

// ListFromProto converts a protobuf list request.
func ListFromProto(m *pb.ListServicePrincipalsRequest) *serviceprincipal.ListRequest {
	return &serviceprincipal.ListRequest{TenantID: m.GetTenantId(), Page: int(m.GetPage()), PageSize: int(m.GetPageSize())}
}

// PageToProto converts one page of records.
func PageToProto(resp *serviceprincipal.ListResponse) *pb.ListServicePrincipalsResponse {
	out := &pb.ListServicePrincipalsResponse{
		ServicePrincipals: make([]*pb.ServicePrincipal, 0, len(resp.ServicePrincipals)),
		Total:             int32(min(max(resp.Total, 0), math.MaxInt32)),
		HasMore:           resp.HasMore,
	}
	for _, p := range resp.ServicePrincipals {
		out.ServicePrincipals = append(out.ServicePrincipals, ToProto(p))
	}
	return out
}
