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

package grpc

import (
	"context"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/principalwire"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal/principaltest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

const grpcOtherTenant = "globex"

// newPrincipalStore returns a store over two tenants, each on its own
// key-value store.
func newPrincipalStore(t *testing.T) serviceprincipal.Store {
	t.Helper()
	store, err := serviceprincipal.NewRoutingStore(grpcPolicyStores{
		grpcPolicyTenant: kvstore.NewMemoryKVStore(),
		grpcOtherTenant:  kvstore.NewMemoryKVStore(),
	}, serviceprincipal.WithSecretStore(principaltest.NewSecrets()))
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func newPrincipalServer(t *testing.T) (*qrdbServiceServer, context.Context) {
	t.Helper()
	return &qrdbServiceServer{servicePrincipals: newPrincipalStore(t)},
		tenant.WithTenantID(context.Background(), grpcPolicyTenant)
}

// TestServicePrincipalRPCsRoundTrip drives the five verbs through the gRPC
// handlers.
func TestServicePrincipalRPCsRoundTrip(t *testing.T) {
	s, ctx := newPrincipalServer(t)
	created, err := s.CreateServicePrincipal(ctx, &pb.CreateServicePrincipalRequest{Name: "billing"})
	if err != nil {
		t.Fatalf("CreateServicePrincipal: %v", err)
	}
	if created.GetId() == "" || created.GetTenantId() != grpcPolicyTenant || created.GetKind() != "svc" ||
		created.GetName() != "billing" || created.GetState() != string(serviceprincipal.StateActive) || created.GetCreatedAt() == "" {
		t.Fatalf("created = %v", created)
	}
	req := &pb.ServicePrincipalRequest{Id: created.GetId()}
	got, err := s.GetServicePrincipal(ctx, req)
	if err != nil || got.GetName() != "billing" {
		t.Fatalf("GetServicePrincipal = %v, %v", got, err)
	}
	page, err := s.ListServicePrincipals(ctx, &pb.ListServicePrincipalsRequest{})
	if err != nil || len(page.GetServicePrincipals()) != 1 || page.GetTotal() != 1 ||
		page.GetServicePrincipals()[0].GetId() != created.GetId() {
		t.Fatalf("ListServicePrincipals = %v, %v", page, err)
	}
	disabled, err := s.DisableServicePrincipal(ctx, req)
	if err != nil || disabled.GetState() != string(serviceprincipal.StateDisabled) {
		t.Fatalf("DisableServicePrincipal = %v, %v", disabled, err)
	}
	if _, err := s.DeleteServicePrincipal(ctx, req); err != nil {
		t.Fatalf("DeleteServicePrincipal: %v", err)
	}
	if _, err := s.GetServicePrincipal(ctx, req); status.Code(err) != codes.NotFound {
		t.Fatalf("GetServicePrincipal after delete: %v, want NotFound", err)
	}
}

// TestServicePrincipalCredentialRPCsRoundTrip binds a certificate, creates a
// client credential, and removes both. The secret is in the answer that made
// it and in no other.
func TestServicePrincipalCredentialRPCsRoundTrip(t *testing.T) {
	s, ctx := newPrincipalServer(t)
	created, err := s.CreateServicePrincipal(ctx, &pb.CreateServicePrincipalRequest{Name: "billing"})
	if err != nil {
		t.Fatal(err)
	}
	req := &pb.ServicePrincipalRequest{Id: created.GetId()}
	bound, err := s.BindServicePrincipalCertificate(ctx, &pb.BindServicePrincipalCertificateRequest{
		Id: created.GetId(), Name: "billing-1", Issuer: principaltest.Issuer,
	})
	if err != nil || len(bound.GetCredentials()) != 1 {
		t.Fatalf("BindServicePrincipalCertificate = %v, %v", bound, err)
	}
	if c := bound.GetCredentials()[0]; c.GetId() == "" || c.GetKind() != string(serviceprincipal.CredentialCertificate) ||
		c.GetName() != "billing-1" || c.GetIssuer() != principaltest.Issuer || c.GetCreatedAt() == "" {
		t.Fatalf("bound credential = %v", c)
	}
	made, err := s.CreateServicePrincipalClientCredential(ctx, req)
	if err != nil || made.GetSecret() == "" || made.GetClientId() == "" || made.GetCredentialId() == "" {
		t.Fatalf("CreateServicePrincipalClientCredential: %v, want a client id and a secret", err)
	}
	got, err := s.GetServicePrincipal(ctx, req)
	if err != nil || len(got.GetCredentials()) != 2 {
		t.Fatalf("GetServicePrincipal = %v, %v, want two credentials", got, err)
	}
	page, err := s.ListServicePrincipals(ctx, &pb.ListServicePrincipalsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	for name, answer := range map[string]string{
		"record of the create": made.GetServicePrincipal().String(), "get": got.String(), "list": page.String(),
	} {
		if strings.Contains(answer, made.GetSecret()) {
			t.Errorf("%s carries the secret", name)
		}
	}
	for _, c := range got.GetCredentials() {
		if _, err := s.UnbindServicePrincipalCredential(ctx, &pb.UnbindServicePrincipalCredentialRequest{Id: created.GetId(), CredentialId: c.GetId()}); err != nil {
			t.Fatalf("UnbindServicePrincipalCredential(%s): %v", c.GetKind(), err)
		}
	}
	if got, err := s.GetServicePrincipal(ctx, req); err != nil || len(got.GetCredentials()) != 0 {
		t.Fatalf("after the unbinds = %v, %v, want no credential", got, err)
	}
}

// TestServicePrincipalCredentialRPCsMapRefusals pins the status code of each
// refused credential verb, and that none of them changes a record.
func TestServicePrincipalCredentialRPCsMapRefusals(t *testing.T) {
	s, ctx := newPrincipalServer(t)
	ids := map[string]string{}
	for _, name := range []string{"billing", "audit"} {
		p, err := s.CreateServicePrincipal(ctx, &pb.CreateServicePrincipalRequest{Name: name})
		if err != nil {
			t.Fatal(err)
		}
		ids[name] = p.GetId()
	}
	bind := func(id, name, issuer string) *pb.BindServicePrincipalCertificateRequest {
		return &pb.BindServicePrincipalCertificateRequest{Id: id, Name: name, Issuer: issuer}
	}
	bound, err := s.BindServicePrincipalCertificate(ctx, bind(ids["billing"], "billing-1", principaltest.Issuer))
	if err != nil {
		t.Fatal(err)
	}
	const missing = "00000000-0000-4000-8000-000000000000"
	other := tenant.WithTenantID(context.Background(), grpcOtherTenant)
	unbind := &pb.UnbindServicePrincipalCredentialRequest{Id: ids["billing"], CredentialId: bound.GetCredentials()[0].GetId()}
	mine := &pb.ServicePrincipalRequest{Id: ids["billing"]}
	for _, tc := range []struct {
		name string
		err  error
		want codes.Code
	}{
		{"bind taken", second(s.BindServicePrincipalCertificate(ctx, bind(ids["audit"], "billing-1", principaltest.Issuer))), codes.AlreadyExists},
		{"bind unnamed", second(s.BindServicePrincipalCertificate(ctx, bind(ids["audit"], "", principaltest.Issuer))), codes.InvalidArgument},
		{"bind without an issuer", second(s.BindServicePrincipalCertificate(ctx, bind(ids["audit"], "x", ""))), codes.InvalidArgument},
		{"bind nil", second(s.BindServicePrincipalCertificate(ctx, nil)), codes.InvalidArgument},
		{"bind missing", second(s.BindServicePrincipalCertificate(ctx, bind(missing, "x", principaltest.Issuer))), codes.NotFound},
		{"client credential of a missing record", second(s.CreateServicePrincipalClientCredential(ctx, &pb.ServicePrincipalRequest{Id: missing})), codes.NotFound},
		{"unbind a missing credential", second(s.UnbindServicePrincipalCredential(ctx, &pb.UnbindServicePrincipalCredentialRequest{Id: ids["billing"], CredentialId: missing})), codes.NotFound},
		{"unbind through another record", second(s.UnbindServicePrincipalCredential(ctx, &pb.UnbindServicePrincipalCredentialRequest{Id: ids["audit"], CredentialId: unbind.GetCredentialId()})), codes.NotFound},
		{"bind from another tenant", second(s.BindServicePrincipalCertificate(other, bind(ids["billing"], "x", principaltest.Issuer))), codes.NotFound},
		{"client credential from another tenant", second(s.CreateServicePrincipalClientCredential(other, mine)), codes.NotFound},
		{"unbind from another tenant", second(s.UnbindServicePrincipalCredential(other, unbind)), codes.NotFound},
	} {
		if got := status.Code(tc.err); got != tc.want {
			t.Errorf("%s: %v, want %v", tc.name, tc.err, tc.want)
		}
	}
	for name, want := range map[string]int{"billing": 1, "audit": 0} {
		if got, err := s.GetServicePrincipal(ctx, &pb.ServicePrincipalRequest{Id: ids[name]}); err != nil || len(got.GetCredentials()) != want {
			t.Errorf("%s after the refusals = %v, %v, want %d credentials", name, got, err, want)
		}
	}
}

// TestServicePrincipalRPCsMapRefusals pins the status code of every refusal,
// another tenant's caller included, and that a refused verb changes nothing.
func TestServicePrincipalRPCsMapRefusals(t *testing.T) {
	s, ctx := newPrincipalServer(t)
	created, err := s.CreateServicePrincipal(ctx, &pb.CreateServicePrincipalRequest{Name: "billing"})
	if err != nil {
		t.Fatal(err)
	}
	other := tenant.WithTenantID(context.Background(), grpcOtherTenant)
	mine := &pb.ServicePrincipalRequest{Id: created.GetId()}
	missing := &pb.ServicePrincipalRequest{Id: "00000000-0000-4000-8000-000000000000"}
	cases := []struct {
		name string
		err  error
		want codes.Code
	}{
		{"create taken", second(s.CreateServicePrincipal(ctx, &pb.CreateServicePrincipalRequest{Name: "billing"})), codes.AlreadyExists},
		{"create nil", second(s.CreateServicePrincipal(ctx, nil)), codes.InvalidArgument},
		{"get missing", second(s.GetServicePrincipal(ctx, missing)), codes.NotFound},
		{"disable missing", second(s.DisableServicePrincipal(ctx, missing)), codes.NotFound},
		{"delete missing", second(s.DeleteServicePrincipal(ctx, missing)), codes.NotFound},
		{"create in another tenant", second(s.CreateServicePrincipal(other, &pb.CreateServicePrincipalRequest{TenantId: grpcPolicyTenant, Name: "x"})), codes.PermissionDenied},
		{"list another tenant", second(s.ListServicePrincipals(other, &pb.ListServicePrincipalsRequest{TenantId: grpcPolicyTenant})), codes.PermissionDenied},
		{"get from another tenant", second(s.GetServicePrincipal(other, mine)), codes.NotFound},
		{"disable from another tenant", second(s.DisableServicePrincipal(other, mine)), codes.NotFound},
		{"delete from another tenant", second(s.DeleteServicePrincipal(other, mine)), codes.NotFound},
	}
	for _, tc := range cases {
		if got := status.Code(tc.err); got != tc.want {
			t.Errorf("%s: %v, want %v", tc.name, tc.err, tc.want)
		}
	}
	page, err := s.ListServicePrincipals(ctx, &pb.ListServicePrincipalsRequest{})
	if err != nil || page.GetTotal() != 1 || page.GetServicePrincipals()[0].GetState() != string(serviceprincipal.StateActive) {
		t.Fatalf("after the refusals = %v, %v, want one active record", page, err)
	}
}

// TestServicePrincipalRPCsUnconfigured pins that a server built without the
// store answers every verb Unimplemented.
func TestServicePrincipalRPCsUnconfigured(t *testing.T) {
	s := &qrdbServiceServer{}
	ctx := context.Background()
	for name, err := range map[string]error{
		"create":  second(s.CreateServicePrincipal(ctx, nil)),
		"get":     second(s.GetServicePrincipal(ctx, nil)),
		"list":    second(s.ListServicePrincipals(ctx, nil)),
		"disable": second(s.DisableServicePrincipal(ctx, nil)),
		"delete":  second(s.DeleteServicePrincipal(ctx, nil)),
		"bind":    second(s.BindServicePrincipalCertificate(ctx, nil)),
		"secret":  second(s.CreateServicePrincipalClientCredential(ctx, nil)),
		"unbind":  second(s.UnbindServicePrincipalCredential(ctx, nil)),
		"role":    second(s.BindServicePrincipalRole(ctx, nil)),
		"unrole":  second(s.UnbindServicePrincipalRole(ctx, nil)),
	} {
		if status.Code(err) != codes.Unimplemented {
			t.Errorf("%s: %v, want Unimplemented", name, err)
		}
	}
}

// TestServicePrincipalOptionsAttach pins that the server option and the
// register option attach the store.
func TestServicePrincipalOptionsAttach(t *testing.T) {
	store := newPrincipalStore(t)
	srv := &Server{}
	WithServicePrincipals(store)(srv)
	reg := &qrdbServiceServer{}
	WithRegisterServicePrincipals(store)(reg)
	if srv.servicePrincipals != store || reg.servicePrincipals != store {
		t.Fatal("an option did not attach the store")
	}
}

// TestManagedServicePrincipalRPCs runs the contract of a managed principal
// over the handlers.
func TestManagedServicePrincipalRPCs(t *testing.T) {
	s, _ := newPrincipalServer(t)
	s.roleSvc = authtest.BuiltInRoles(t, grpcPolicyTenant)
	answer := func(m *pb.ServicePrincipal, err error) (*serviceprincipal.ServicePrincipal, error) {
		if err != nil {
			return nil, err
		}
		return principalwire.FromProto(m)
	}
	code := func(want codes.Code) func(error) bool {
		return func(err error) bool { return status.Code(err) == want }
	}
	principaltest.CheckManaged(t, principaltest.ManagedVerbs{
		Create: func(ctx context.Context, req *serviceprincipal.CreateRequest) (*serviceprincipal.ServicePrincipal, error) {
			return answer(s.CreateServicePrincipal(ctx, principalwire.CreateToProto(req)))
		},
		Bind: func(ctx context.Context, id, roleID string) (*serviceprincipal.ServicePrincipal, error) {
			return answer(s.BindServicePrincipalRole(ctx, &pb.ServicePrincipalRoleRequest{Id: id, RoleId: roleID}))
		},
		Unbind: func(ctx context.Context, id, roleID string) (*serviceprincipal.ServicePrincipal, error) {
			return answer(s.UnbindServicePrincipalRole(ctx, &pb.ServicePrincipalRoleRequest{Id: id, RoleId: roleID}))
		},
		Denied: code(codes.PermissionDenied), NotFound: code(codes.NotFound), Invalid: code(codes.InvalidArgument),
	}, grpcPolicyTenant, grpcOtherTenant, role.SystemRoleID(grpcPolicyTenant, role.RoleNameUser))
}
