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

package principalconv

import (
	"context"
	"errors"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/principalwire"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

var errRPC = errors.New("unavailable")

// fakeClient answers the RPCs with one record, or with err.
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

func (f *fakeClient) BindServicePrincipalCertificate(_ context.Context, in *pb.BindServicePrincipalCertificateRequest, _ ...grpc.CallOption) (*pb.ServicePrincipal, error) {
	return f.answer("bind " + in.GetId() + " " + in.GetIssuer() + "/" + in.GetName())
}

func (f *fakeClient) CreateServicePrincipalClientCredential(_ context.Context, in *pb.ServicePrincipalRequest, _ ...grpc.CallOption) (*pb.ServicePrincipalClientCredential, error) {
	p, err := f.answer("client credential " + in.GetId())
	return &pb.ServicePrincipalClientCredential{ServicePrincipal: p, Secret: "s"}, err
}

func (f *fakeClient) UnbindServicePrincipalCredential(_ context.Context, in *pb.UnbindServicePrincipalCredentialRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	_, err := f.answer("unbind " + in.GetId() + " " + in.GetCredentialId())
	return &emptypb.Empty{}, err
}

func (f *fakeClient) BindServicePrincipalRole(_ context.Context, in *pb.ServicePrincipalRoleRequest, _ ...grpc.CallOption) (*pb.ServicePrincipal, error) {
	return f.answer("bind_role " + in.GetId() + " " + in.GetRoleId())
}

func (f *fakeClient) UnbindServicePrincipalRole(_ context.Context, in *pb.ServicePrincipalRoleRequest, _ ...grpc.CallOption) (*pb.ServicePrincipal, error) {
	return f.answer("unbind_role " + in.GetId() + " " + in.GetRoleId())
}

type mappedError struct {
	method string
	err    error
}

func (e *mappedError) Error() string { return e.method + ": " + e.err.Error() }
func (e *mappedError) Unwrap() error { return e.err }

func newCaller(f *fakeClient) Caller {
	return Caller{Client: f, MapError: func(method string, err error) error { return &mappedError{method: method, err: err} }}
}

// everyVerb runs every verb and returns their errors by method.
func everyVerb(c Caller) map[string]error {
	ctx := context.Background()
	errs := map[string]error{"DeleteServicePrincipal": c.Delete(ctx, "id-1")}
	_, errs["CreateServicePrincipal"] = c.Create(ctx, &transport.CreateServicePrincipalRequest{TenantID: "acme", Name: "billing"})
	_, errs["GetServicePrincipal"] = c.Get(ctx, "id-1")
	_, errs["ListServicePrincipals"] = c.List(ctx, &transport.ListServicePrincipalsRequest{TenantID: "acme"})
	_, errs["DisableServicePrincipal"] = c.Disable(ctx, "id-1")
	_, errs["BindServicePrincipalCertificate"] = c.Bind(ctx, &transport.BindServicePrincipalCertificateRequest{ID: "id-1", Name: "billing-1", Issuer: "a1"})
	_, errs["CreateServicePrincipalClientCredential"] = c.CreateClientCredential(ctx, "id-1")
	errs["UnbindServicePrincipalCredential"] = c.Unbind(ctx, "id-1", "c-1")
	_, errs["BindServicePrincipalRole"] = c.BindRole(ctx, "id-1", "r-1")
	_, errs["UnbindServicePrincipalRole"] = c.UnbindRole(ctx, "id-1", "r-1")
	return errs
}

func TestCaller_SendsWhatWasAsked(t *testing.T) {
	f := &fakeClient{record: &pb.ServicePrincipal{Id: "id-1", CreatedAt: "2026-12-27T00:00:00Z", UpdatedAt: "2026-12-27T00:00:00Z"}}
	for method, err := range everyVerb(newCaller(f)) {
		if err != nil {
			t.Errorf("%s: %v", method, err)
		}
	}
	want := []string{"delete id-1", "create acme/billing", "get id-1", "list acme", "disable id-1",
		"bind id-1 a1/billing-1", "client credential id-1", "unbind id-1 c-1", "bind_role id-1 r-1", "unbind_role id-1 r-1"}
	if len(f.asked) != len(want) {
		t.Fatalf("asked %q, want %q", f.asked, want)
	}
	for i := range want {
		if f.asked[i] != want[i] {
			t.Errorf("asked %q, want %q", f.asked[i], want[i])
		}
	}
}

func TestCaller_MapsEveryRPCError(t *testing.T) {
	for method, err := range everyVerb(newCaller(&fakeClient{err: errRPC})) {
		var me *mappedError
		if !errors.As(err, &me) || me.method != method || !errors.Is(err, errRPC) {
			t.Errorf("%s = %v, want its mapped error", method, err)
		}
	}
}

func TestCaller_RefusesABadReply(t *testing.T) {
	errs := everyVerb(newCaller(&fakeClient{record: &pb.ServicePrincipal{Id: "id-1", CreatedAt: "yesterday"}}))
	delete(errs, "DeleteServicePrincipal")
	delete(errs, "UnbindServicePrincipalCredential")
	for method, err := range errs {
		var re *transport.RequestError
		var te *principalwire.TimestampError
		if !errors.As(err, &re) || re.Method != method || !errors.As(err, &te) {
			t.Errorf("%s = %v, want a *RequestError over a *TimestampError", method, err)
		}
	}
}

func TestCaller_RefusesNilRequests(t *testing.T) {
	c := newCaller(&fakeClient{})
	_, createErr := c.Create(context.Background(), nil)
	_, listErr := c.List(context.Background(), nil)
	_, bindErr := c.Bind(context.Background(), nil)
	for op, err := range map[string]error{"create": createErr, "list": listErr, "bind": bindErr} {
		var nre *transport.NilRequestError
		if !errors.As(err, &nre) {
			t.Errorf("%s(nil) = %v, want *NilRequestError", op, err)
		}
	}
}
