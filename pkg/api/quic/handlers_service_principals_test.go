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
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/principalwire"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal/principaltest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

var principalMethods = []string{
	"serviceprincipal.Create", "serviceprincipal.Get", "serviceprincipal.List",
	"serviceprincipal.Disable", "serviceprincipal.Delete", "serviceprincipal.BindCertificate",
	"serviceprincipal.CreateClientCredential", "serviceprincipal.UnbindCredential",
	"serviceprincipal.BindRole", "serviceprincipal.UnbindRole",
}

// newPrincipalQUICServer serves two tenants, and returns the store so a test
// can seed the one dekFrame does not call as.
func newPrincipalQUICServer(t *testing.T) (*Server, serviceprincipal.Store) {
	t.Helper()
	store, err := serviceprincipal.NewRoutingStore(quicPolicyStores{
		"acme":   kvstore.NewMemoryKVStore(),
		"globex": kvstore.NewMemoryKVStore(),
	}, serviceprincipal.WithSecretStore(principaltest.NewSecrets()))
	if err != nil {
		t.Fatal(err)
	}
	return NewServer(&mockKVService{}, &mockAdminService{}, "127.0.0.1:0", WithServicePrincipals(store)), store
}

// TestHandleServicePrincipal_FramesRoundTrip drives every serviceprincipal.*
// frame.
func TestHandleServicePrincipal_FramesRoundTrip(t *testing.T) {
	s, _ := newPrincipalQUICServer(t)
	var created pb.ServicePrincipal
	if err := dekFrame(t, s, "serviceprincipal.Create", &pb.CreateServicePrincipalRequest{Name: "billing"}, &created); err != nil {
		t.Fatalf("create: %v", err)
	}
	if created.GetId() == "" || created.GetTenantId() != "acme" || created.GetKind() != "svc" || created.GetState() != "active" {
		t.Fatalf("created = %v", &created)
	}
	req := &pb.ServicePrincipalRequest{Id: created.GetId()}
	var got pb.ServicePrincipal
	if err := dekFrame(t, s, "serviceprincipal.Get", req, &got); err != nil || !proto.Equal(&got, &created) {
		t.Fatalf("get = %v, %v; want %v", &got, err, &created)
	}
	var list pb.ListServicePrincipalsResponse
	if err := dekFrame(t, s, "serviceprincipal.List", &pb.ListServicePrincipalsRequest{}, &list); err != nil || len(list.GetServicePrincipals()) != 1 || list.GetTotal() != 1 {
		t.Fatalf("list = %v, %v; want one record", &list, err)
	}
	if err := dekFrame(t, s, "serviceprincipal.Disable", req, &got); err != nil || got.GetState() != "disabled" {
		t.Fatalf("disable = %v, %v", &got, err)
	}
	if err := dekFrame(t, s, "serviceprincipal.Delete", req, &pb.ServicePrincipal{}); err != nil {
		t.Fatalf("delete: %v", err)
	}
	err := dekFrame(t, s, "serviceprincipal.Get", req, &got)
	if code, _ := mapServiceError(err); code != wire.StatusNotFound {
		t.Fatalf("get after delete: status %d, want NotFound", code)
	}
}

// TestHandleServicePrincipal_CredentialFramesRoundTrip binds a certificate,
// creates a client credential, and removes both. No later frame carries the
// secret.
func TestHandleServicePrincipal_CredentialFramesRoundTrip(t *testing.T) {
	s, _ := newPrincipalQUICServer(t)
	var created, bound, got pb.ServicePrincipal
	if err := dekFrame(t, s, "serviceprincipal.Create", &pb.CreateServicePrincipalRequest{Name: "billing"}, &created); err != nil {
		t.Fatal(err)
	}
	req := &pb.ServicePrincipalRequest{Id: created.GetId()}
	bind := &pb.BindServicePrincipalCertificateRequest{Id: created.GetId(), Name: "billing-1", Issuer: principaltest.Issuer}
	if err := dekFrame(t, s, "serviceprincipal.BindCertificate", bind, &bound); err != nil || len(bound.GetCredentials()) != 1 ||
		bound.GetCredentials()[0].GetName() != "billing-1" || bound.GetCredentials()[0].GetIssuer() != principaltest.Issuer {
		t.Fatalf("bind = %v, %v", &bound, err)
	}
	var made pb.ServicePrincipalClientCredential
	if err := dekFrame(t, s, "serviceprincipal.CreateClientCredential", req, &made); err != nil || made.GetSecret() == "" || made.GetClientId() == "" {
		t.Fatalf("create client credential: %v, want a client id and a secret", err)
	}
	if err := dekFrame(t, s, "serviceprincipal.Get", req, &got); err != nil || len(got.GetCredentials()) != 2 {
		t.Fatalf("get = %v, %v, want two credentials", &got, err)
	}
	if strings.Contains(got.String(), made.GetSecret()) {
		t.Fatal("the record carries the secret")
	}
	for _, c := range got.GetCredentials() {
		unbind := &pb.UnbindServicePrincipalCredentialRequest{Id: created.GetId(), CredentialId: c.GetId()}
		if err := dekFrame(t, s, "serviceprincipal.UnbindCredential", unbind, &pb.ServicePrincipal{}); err != nil {
			t.Fatalf("unbind %s: %v", c.GetKind(), err)
		}
	}
	var after pb.ServicePrincipal
	if err := dekFrame(t, s, "serviceprincipal.Get", req, &after); err != nil || len(after.GetCredentials()) != 0 {
		t.Fatalf("after the unbinds = %v, %v", &after, err)
	}
}

// TestHandleServicePrincipal_ErrorsMapToTheSharedStatuses pins the wire
// status of every refusal, another tenant's record included. The caller is
// tenant acme; theirs is a record of globex.
func TestHandleServicePrincipal_ErrorsMapToTheSharedStatuses(t *testing.T) {
	s, store := newPrincipalQUICServer(t)
	globex := tenant.WithTenantID(context.Background(), "globex")
	seeded, err := store.Create(globex, &serviceprincipal.CreateRequest{Name: "theirs"})
	if err != nil {
		t.Fatal(err)
	}
	var out pb.ServicePrincipal
	if err := dekFrame(t, s, "serviceprincipal.Create", &pb.CreateServicePrincipalRequest{Name: "p"}, &out); err != nil {
		t.Fatal(err)
	}
	theirBound, err := store.BindCertificate(globex, &serviceprincipal.BindCertificateRequest{ID: seeded.ID, Name: "theirs-1", Issuer: principaltest.Issuer})
	if err != nil {
		t.Fatal(err)
	}
	theirs := &pb.ServicePrincipalRequest{Id: seeded.ID}
	missing := &pb.ServicePrincipalRequest{Id: "00000000-0000-4000-8000-000000000000"}
	for _, tc := range []struct {
		name   string
		method string
		in     proto.Message
		want   uint16
	}{
		{"create taken", "serviceprincipal.Create", &pb.CreateServicePrincipalRequest{Name: "p"}, wire.StatusAlreadyExists},
		{"create unnamed", "serviceprincipal.Create", &pb.CreateServicePrincipalRequest{}, wire.StatusInvalidArgument},
		{"get missing", "serviceprincipal.Get", missing, wire.StatusNotFound},
		{"disable missing", "serviceprincipal.Disable", missing, wire.StatusNotFound},
		{"delete missing", "serviceprincipal.Delete", missing, wire.StatusNotFound},
		{"create in another tenant", "serviceprincipal.Create", &pb.CreateServicePrincipalRequest{TenantId: "globex", Name: "x"}, wire.StatusPermissionDenied},
		{"list another tenant", "serviceprincipal.List", &pb.ListServicePrincipalsRequest{TenantId: "globex"}, wire.StatusPermissionDenied},
		{"get another tenant's", "serviceprincipal.Get", theirs, wire.StatusNotFound},
		{"disable another tenant's", "serviceprincipal.Disable", theirs, wire.StatusNotFound},
		{"delete another tenant's", "serviceprincipal.Delete", theirs, wire.StatusNotFound},
		{"bind unnamed", "serviceprincipal.BindCertificate", &pb.BindServicePrincipalCertificateRequest{Id: out.GetId(), Issuer: principaltest.Issuer}, wire.StatusInvalidArgument},
		{"client credential missing", "serviceprincipal.CreateClientCredential", missing, wire.StatusNotFound},
		{"unbind missing", "serviceprincipal.UnbindCredential", &pb.UnbindServicePrincipalCredentialRequest{Id: out.GetId(), CredentialId: missing.GetId()}, wire.StatusNotFound},
		{"bind another tenant's", "serviceprincipal.BindCertificate", &pb.BindServicePrincipalCertificateRequest{Id: seeded.ID, Name: "x", Issuer: principaltest.Issuer}, wire.StatusNotFound},
		{"client credential of another tenant's", "serviceprincipal.CreateClientCredential", theirs, wire.StatusNotFound},
		{"unbind another tenant's", "serviceprincipal.UnbindCredential", &pb.UnbindServicePrincipalCredentialRequest{Id: seeded.ID, CredentialId: theirBound.Credentials[0].ID}, wire.StatusNotFound},
	} {
		err := dekFrame(t, s, tc.method, tc.in, &pb.ServicePrincipal{})
		if code, _ := mapServiceError(err); err == nil || code != tc.want {
			t.Errorf("%s: status %d (%v), want %d", tc.name, code, err, tc.want)
		}
	}
	if got, err := store.Get(globex, seeded.ID); err != nil || !got.Active() || len(got.Credentials) != 1 {
		t.Fatalf("the other tenant's record after the refusals = %+v, %v, want it active with its credential", got, err)
	}
}

// TestHandleServicePrincipal_UndecodableFramesAreInvalidArgument pins that a
// frame that is not the method's message is refused before the store is called.
func TestHandleServicePrincipal_UndecodableFramesAreInvalidArgument(t *testing.T) {
	s, _ := newPrincipalQUICServer(t)
	for _, method := range principalMethods {
		_, err := s.handlers[method](context.Background(), []byte{0xff, 0xff, 0xff})
		if code, _ := mapServiceError(err); err == nil || code != wire.StatusInvalidArgument {
			t.Errorf("%s: status %d (%v), want InvalidArgument", method, code, err)
		}
	}
}

// TestHandleServicePrincipal_AbsentWithoutTheStore pins that a server built
// without the store registers no serviceprincipal.* handler.
func TestHandleServicePrincipal_AbsentWithoutTheStore(t *testing.T) {
	s := NewServer(&mockKVService{}, &mockAdminService{}, "127.0.0.1:0")
	for _, method := range principalMethods {
		if _, ok := s.handlers[method]; ok {
			t.Errorf("%s registered without a store", method)
		}
	}
}

// TestManagedServicePrincipalFrames runs the contract of a managed principal
// over the frames.
func TestManagedServicePrincipalFrames(t *testing.T) {
	s, _ := newPrincipalQUICServer(t)
	s.roleSvc = authtest.BuiltInRoles(t, "acme")
	call := func(ctx context.Context, method string, in proto.Message) (*serviceprincipal.ServicePrincipal, error) {
		payload, err := proto.Marshal(in)
		if err != nil {
			t.Fatal(err)
		}
		reply, err := s.handlers[method](ctx, payload)
		if err != nil {
			return nil, err
		}
		var out pb.ServicePrincipal
		if err := proto.Unmarshal(reply, &out); err != nil {
			t.Fatal(err)
		}
		return principalwire.FromProto(&out)
	}
	code := func(want uint16) func(error) bool {
		return func(err error) bool { got, _ := mapServiceError(err); return got == want }
	}
	principaltest.CheckManaged(t, principaltest.ManagedVerbs{
		Create: func(ctx context.Context, req *serviceprincipal.CreateRequest) (*serviceprincipal.ServicePrincipal, error) {
			return call(ctx, "serviceprincipal.Create", principalwire.CreateToProto(req))
		},
		Bind: func(ctx context.Context, id, roleID string) (*serviceprincipal.ServicePrincipal, error) {
			return call(ctx, "serviceprincipal.BindRole", &pb.ServicePrincipalRoleRequest{Id: id, RoleId: roleID})
		},
		Unbind: func(ctx context.Context, id, roleID string) (*serviceprincipal.ServicePrincipal, error) {
			return call(ctx, "serviceprincipal.UnbindRole", &pb.ServicePrincipalRoleRequest{Id: id, RoleId: roleID})
		},
		Denied: code(wire.StatusPermissionDenied), NotFound: code(wire.StatusNotFound), Invalid: code(wire.StatusInvalidArgument),
	}, "acme", "globex", role.SystemRoleID("acme", role.RoleNameUser))
}
