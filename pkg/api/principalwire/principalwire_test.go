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

package principalwire

import (
	"math"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal"
)

func record() *serviceprincipal.ServicePrincipal {
	return &serviceprincipal.ServicePrincipal{
		ID: "id-1", TenantID: "acme", Kind: serviceprincipal.KindService, Name: "billing",
		State:     serviceprincipal.StateDisabled,
		CreatedAt: time.Date(2026, 12, 26, 1, 2, 3, 4, time.UTC),
		UpdatedAt: time.Date(2026, 12, 26, 6, 6, 7, 8, time.FixedZone("", 3600)),
	}
}

func wireRecord() *pb.ServicePrincipal {
	return &pb.ServicePrincipal{
		Id: "id-1", TenantId: "acme", Kind: serviceprincipal.KindService, Name: "billing",
		State:     string(serviceprincipal.StateDisabled),
		CreatedAt: "2026-12-26T01:02:03.000000004Z",
		UpdatedAt: "2026-12-26T05:06:07.000000008Z",
	}
}

func TestToProto(t *testing.T) {
	if got := ToProto(record()); !proto.Equal(got, wireRecord()) {
		t.Fatalf("ToProto = %v, want %v", got, wireRecord())
	}
	if ToProto(nil) != nil {
		t.Fatal("ToProto(nil) is not nil")
	}
}

func TestRequestsFromProto(t *testing.T) {
	create := CreateFromProto(&pb.CreateServicePrincipalRequest{TenantId: "acme", Name: "billing"})
	if *create != (serviceprincipal.CreateRequest{TenantID: "acme", Name: "billing"}) {
		t.Fatalf("create = %+v", create)
	}
	list := ListFromProto(&pb.ListServicePrincipalsRequest{TenantId: "acme", Page: 2, PageSize: 7})
	if *list != (serviceprincipal.ListRequest{TenantID: "acme", Page: 2, PageSize: 7}) {
		t.Fatalf("list = %+v", list)
	}
}

func TestPageToProto(t *testing.T) {
	got := PageToProto(&serviceprincipal.ListResponse{ServicePrincipals: []*serviceprincipal.ServicePrincipal{record()}, Total: 3, HasMore: true})
	want := &pb.ListServicePrincipalsResponse{ServicePrincipals: []*pb.ServicePrincipal{wireRecord()}, Total: 3, HasMore: true}
	if !proto.Equal(got, want) {
		t.Fatalf("page = %v, want %v", got, want)
	}
	// A total past the wire's range saturates and never wraps to a negative.
	if got := PageToProto(&serviceprincipal.ListResponse{Total: math.MaxInt32 + 2}).GetTotal(); got != math.MaxInt32 {
		t.Fatalf("total = %d, want %d", got, math.MaxInt32)
	}
}
