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
	"errors"
	"math"
	"reflect"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/principalwire"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

var errRPC = errors.New("unavailable")

// fakeClient answers the five RPCs with one record, or with err.
type fakeClient struct {
	pb.QRDBServiceClient
	record *pb.ServicePrincipal
	err    error
	asked  []string
}

func (f *fakeClient) answer(asked string) (*pb.ServicePrincipal, error) {
	f.asked = append(f.asked, asked)
	if f.err != nil {
		return nil, f.err
	}
	return f.record, nil
}

func (f *fakeClient) CreateServicePrincipal(_ context.Context, in *pb.CreateServicePrincipalRequest, _ ...grpc.CallOption) (*pb.ServicePrincipal, error) {
	return f.answer("create " + in.GetTenantId() + "/" + in.GetName())
}

func (f *fakeClient) GetServicePrincipal(_ context.Context, in *pb.ServicePrincipalRequest, _ ...grpc.CallOption) (*pb.ServicePrincipal, error) {
	return f.answer("get " + in.GetId())
}

func (f *fakeClient) ListServicePrincipals(_ context.Context, in *pb.ListServicePrincipalsRequest, _ ...grpc.CallOption) (*pb.ListServicePrincipalsResponse, error) {
	p, err := f.answer("list " + in.GetTenantId())
	return &pb.ListServicePrincipalsResponse{ServicePrincipals: []*pb.ServicePrincipal{p}, Total: 1}, err
}

func (f *fakeClient) DisableServicePrincipal(_ context.Context, in *pb.ServicePrincipalRequest, _ ...grpc.CallOption) (*pb.ServicePrincipal, error) {
	return f.answer("disable " + in.GetId())
}

func (f *fakeClient) DeleteServicePrincipal(_ context.Context, in *pb.ServicePrincipalRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	_, err := f.answer("delete " + in.GetId())
	return &emptypb.Empty{}, err
}

type mappedError struct {
	method string
	err    error
}

func (e *mappedError) Error() string { return e.method + ": " + e.err.Error() }
func (e *mappedError) Unwrap() error { return e.err }

func newCaller(f *fakeClient) ServicePrincipalCaller {
	return ServicePrincipalCaller{Client: f, MapError: func(method string, err error) error { return &mappedError{method: method, err: err} }}
}

// everyVerb runs the five verbs and returns their errors by method.
func everyVerb(c ServicePrincipalCaller) map[string]error {
	ctx := context.Background()
	errs := map[string]error{"DeleteServicePrincipal": c.Delete(ctx, "id-1")}
	_, errs["CreateServicePrincipal"] = c.Create(ctx, &transport.CreateServicePrincipalRequest{TenantID: "acme", Name: "billing"})
	_, errs["GetServicePrincipal"] = c.Get(ctx, "id-1")
	_, errs["ListServicePrincipals"] = c.List(ctx, &transport.ListServicePrincipalsRequest{TenantID: "acme"})
	_, errs["DisableServicePrincipal"] = c.Disable(ctx, "id-1")
	return errs
}

func TestServicePrincipalCaller_SendsWhatWasAsked(t *testing.T) {
	f := &fakeClient{record: &pb.ServicePrincipal{Id: "id-1", CreatedAt: "2026-12-27T00:00:00Z", UpdatedAt: "2026-12-27T00:00:00Z"}}
	for method, err := range everyVerb(newCaller(f)) {
		if err != nil {
			t.Errorf("%s: %v", method, err)
		}
	}
	want := []string{"delete id-1", "create acme/billing", "get id-1", "list acme", "disable id-1"}
	if len(f.asked) != len(want) {
		t.Fatalf("asked %q, want %q", f.asked, want)
	}
	for i := range want {
		if f.asked[i] != want[i] {
			t.Errorf("asked %q, want %q", f.asked[i], want[i])
		}
	}
}

func TestServicePrincipalCaller_MapsEveryRPCError(t *testing.T) {
	for method, err := range everyVerb(newCaller(&fakeClient{err: errRPC})) {
		var me *mappedError
		if !errors.As(err, &me) || me.method != method || !errors.Is(err, errRPC) {
			t.Errorf("%s = %v, want its mapped error", method, err)
		}
	}
}

func TestServicePrincipalCaller_RefusesABadReply(t *testing.T) {
	errs := everyVerb(newCaller(&fakeClient{record: &pb.ServicePrincipal{Id: "id-1", CreatedAt: "yesterday"}}))
	delete(errs, "DeleteServicePrincipal")
	for method, err := range errs {
		var re *transport.RequestError
		var te *TimestampError
		if !errors.As(err, &re) || re.Method != method || !errors.As(err, &te) {
			t.Errorf("%s = %v, want a *RequestError over a *TimestampError", method, err)
		}
	}
}

func TestServicePrincipalCaller_RefusesNilRequests(t *testing.T) {
	c := newCaller(&fakeClient{})
	_, createErr := c.Create(context.Background(), nil)
	_, listErr := c.List(context.Background(), nil)
	for op, err := range map[string]error{"create": createErr, "list": listErr} {
		var nre *transport.NilRequestError
		if !errors.As(err, &nre) {
			t.Errorf("%s(nil) = %v, want *NilRequestError", op, err)
		}
	}
}

// The round trips run the client half against the server half in
// pkg/api/principalwire, so the two cannot drift.

func servicePrincipalRecord() *serviceprincipal.ServicePrincipal {
	return &serviceprincipal.ServicePrincipal{
		ID: "id-1", TenantID: "acme", Kind: serviceprincipal.KindService, Name: "billing",
		State:     serviceprincipal.StateDisabled,
		CreatedAt: time.Date(2026, 12, 26, 1, 2, 3, 4, time.UTC),
		UpdatedAt: time.Date(2026, 12, 26, 5, 6, 7, 8, time.UTC),
	}
}

func TestServicePrincipalRecordRoundTrip(t *testing.T) {
	got, err := servicePrincipalFromProto(principalwire.ToProto(servicePrincipalRecord()))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, servicePrincipalRecord()) {
		t.Fatalf("round trip = %+v, want %+v", got, servicePrincipalRecord())
	}
	if principalwire.ToProto(nil) != nil {
		t.Fatal("ToProto(nil) is not nil")
	}
	if p, err := servicePrincipalFromProto(nil); p != nil || err != nil {
		t.Fatalf("servicePrincipalFromProto(nil) = %v, %v", p, err)
	}
}

func TestServicePrincipalRequestsRoundTrip(t *testing.T) {
	create := &serviceprincipal.CreateRequest{TenantID: "acme", Name: "billing"}
	if got := principalwire.CreateFromProto(CreateServicePrincipalToProto(create)); !reflect.DeepEqual(got, create) {
		t.Fatalf("create = %+v", got)
	}
	list := &serviceprincipal.ListRequest{TenantID: "acme", Page: 2, PageSize: 7}
	if got := principalwire.ListFromProto(ListServicePrincipalsToProto(list)); !reflect.DeepEqual(got, list) {
		t.Fatalf("list = %+v", got)
	}
	// A page past the wire's range stays past the last page, and never wraps
	// to one that exists.
	if got := ListServicePrincipalsToProto(&serviceprincipal.ListRequest{Page: math.MaxInt32 + 2}).GetPage(); got != math.MaxInt32 {
		t.Fatalf("page = %d, want %d", got, math.MaxInt32)
	}
}

func TestServicePrincipalPageRoundTrip(t *testing.T) {
	page := &serviceprincipal.ListResponse{ServicePrincipals: []*serviceprincipal.ServicePrincipal{servicePrincipalRecord()}, Total: 3, HasMore: true}
	got, err := servicePrincipalsFromProto(principalwire.PageToProto(page))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, page) {
		t.Fatalf("page = %+v, want %+v", got, page)
	}
	empty, err := servicePrincipalsFromProto(&pb.ListServicePrincipalsResponse{})
	if err != nil || empty.ServicePrincipals == nil {
		t.Fatalf("empty page = %+v, %v, want a non-nil slice", empty, err)
	}
}

func TestServicePrincipalBadTimestampIsRefused(t *testing.T) {
	for _, field := range []string{"created_at", "updated_at"} {
		m := principalwire.ToProto(servicePrincipalRecord())
		if field == "created_at" {
			m.CreatedAt = "yesterday"
		} else {
			m.UpdatedAt = ""
		}
		_, err := servicePrincipalFromProto(m)
		var bad *TimestampError
		if !errors.As(err, &bad) || bad.Field != field || bad.Unwrap() == nil || bad.Error() == "" {
			t.Fatalf("%s: %v, want a TimestampError naming it", field, err)
		}
		if _, err := servicePrincipalsFromProto(&pb.ListServicePrincipalsResponse{ServicePrincipals: []*pb.ServicePrincipal{m}}); !errors.As(err, &bad) {
			t.Fatalf("page with bad %s: %v", field, err)
		}
	}
}
