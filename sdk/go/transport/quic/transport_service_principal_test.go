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
	"errors"
	"fmt"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/principalwire"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal/principaltest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func newPrincipalStore(t *testing.T) serviceprincipal.Store {
	t.Helper()
	store, err := serviceprincipal.NewStore(kvstore.NewMemoryKVStore(), serviceprincipal.WithSecretStore(principaltest.NewSecrets()))
	if err != nil {
		t.Fatal(err)
	}
	return store
}

// answerPrincipal answers a method from op: a request that does not decode and
// an error of op are refusals.
func answerPrincipal[Req proto.Message](in func() Req, op func(Req) (proto.Message, error)) wireResponder {
	return func(payload []byte) (uint16, []byte) {
		req := in()
		if err := proto.Unmarshal(payload, req); err != nil {
			return wire.StatusInvalidArgument, []byte(err.Error())
		}
		resp, err := op(req)
		if err != nil {
			return wire.StatusFailedPrecondition, []byte(err.Error())
		}
		out, err := proto.Marshal(resp)
		if err != nil {
			return wire.StatusError, []byte(err.Error())
		}
		return wire.StatusOK, out
	}
}

// connectPrincipalTransport answers the serviceprincipal.* methods from a
// store, converting as pkg/api/quic/handlers_service_principals.go does.
func connectPrincipalTransport(t *testing.T) *Transport {
	t.Helper()
	store := newPrincipalStore(t)
	srv, tr := startE2EServer(t)
	ctx := context.Background()
	byID := func() *pb.ServicePrincipalRequest { return &pb.ServicePrincipalRequest{} }
	record := func(p *serviceprincipal.ServicePrincipal, err error) (proto.Message, error) {
		return principalwire.ToProto(p), err
	}
	srv.SetResponder("serviceprincipal.Create", answerPrincipal(
		func() *pb.CreateServicePrincipalRequest { return &pb.CreateServicePrincipalRequest{} },
		func(in *pb.CreateServicePrincipalRequest) (proto.Message, error) {
			return record(store.Create(ctx, principalwire.CreateFromProto(in)))
		}))
	srv.SetResponder("serviceprincipal.List", answerPrincipal(
		func() *pb.ListServicePrincipalsRequest { return &pb.ListServicePrincipalsRequest{} },
		func(in *pb.ListServicePrincipalsRequest) (proto.Message, error) {
			page, err := store.List(ctx, principalwire.ListFromProto(in))
			if err != nil {
				return nil, err
			}
			return principalwire.PageToProto(page), nil
		}))
	srv.SetResponder("serviceprincipal.Get", answerPrincipal(byID, func(in *pb.ServicePrincipalRequest) (proto.Message, error) {
		return record(store.Get(ctx, in.GetId()))
	}))
	srv.SetResponder("serviceprincipal.Disable", answerPrincipal(byID, func(in *pb.ServicePrincipalRequest) (proto.Message, error) {
		return record(store.Disable(ctx, in.GetId()))
	}))
	srv.SetResponder("serviceprincipal.Delete", answerPrincipal(byID, func(in *pb.ServicePrincipalRequest) (proto.Message, error) {
		_, err := store.Delete(ctx, in.GetId())
		return &pb.ServicePrincipal{}, err
	}))
	srv.SetResponder("serviceprincipal.BindCertificate", answerPrincipal(
		func() *pb.BindServicePrincipalCertificateRequest { return &pb.BindServicePrincipalCertificateRequest{} },
		func(in *pb.BindServicePrincipalCertificateRequest) (proto.Message, error) {
			return record(store.BindCertificate(ctx, principalwire.BindFromProto(in)))
		}))
	srv.SetResponder("serviceprincipal.CreateClientCredential", answerPrincipal(byID, func(in *pb.ServicePrincipalRequest) (proto.Message, error) {
		made, err := store.CreateClientCredential(ctx, in.GetId())
		if err != nil {
			return nil, err
		}
		return principalwire.ClientCredentialToProto(made), nil
	}))
	var mw *authmw.AuthMiddleware
	roles := authtest.BuiltInRoles(t, tenantid.System)
	roleOf := func() *pb.ServicePrincipalRoleRequest { return &pb.ServicePrincipalRoleRequest{} }
	srv.SetResponder("serviceprincipal.BindRole", answerPrincipal(roleOf, func(in *pb.ServicePrincipalRoleRequest) (proto.Message, error) {
		return record(store.BindRole(ctx, in.GetId(), in.GetRoleId(), mw.ServiceRoleBinding(roles, in.GetId())))
	}))
	srv.SetResponder("serviceprincipal.UnbindRole", answerPrincipal(roleOf, func(in *pb.ServicePrincipalRoleRequest) (proto.Message, error) {
		return record(store.UnbindRole(ctx, in.GetId(), in.GetRoleId(), mw.ServiceRoleUnbinding()))
	}))
	srv.SetResponder("serviceprincipal.UnbindCredential", answerPrincipal(
		func() *pb.UnbindServicePrincipalCredentialRequest {
			return &pb.UnbindServicePrincipalCredentialRequest{}
		},
		func(in *pb.UnbindServicePrincipalCredentialRequest) (proto.Message, error) {
			_, err := store.Unbind(ctx, in.GetId(), in.GetCredentialId())
			return &pb.ServicePrincipal{}, err
		}))
	return tr
}

// TestServicePrincipals_FiveVerbs drives each verb through the client, and
// holds a request that names another tenant to a refusal.
func TestServicePrincipals_FiveVerbs(t *testing.T) {
	tr := connectPrincipalTransport(t)
	ctx := context.Background()

	created, err := tr.CreateServicePrincipal(ctx, &transport.CreateServicePrincipalRequest{Name: "billing"})
	if err != nil || created.ID == "" || created.Name != "billing" || !created.Active() || created.CreatedAt.IsZero() {
		t.Fatalf("create = %+v, %v", created, err)
	}
	if _, err := tr.CreateServicePrincipal(ctx, &transport.CreateServicePrincipalRequest{Name: "mailer"}); err != nil {
		t.Fatalf("create mailer: %v", err)
	}
	if got, err := tr.GetServicePrincipal(ctx, created.ID); err != nil || got.ID != created.ID || got.Name != "billing" || !got.CreatedAt.Equal(created.CreatedAt) {
		t.Fatalf("get = %+v, %v, want %+v", got, err, created)
	}
	page, err := tr.ListServicePrincipals(ctx, &transport.ListServicePrincipalsRequest{Page: 1, PageSize: 1})
	if err != nil || len(page.ServicePrincipals) != 1 || page.Total != 2 || !page.HasMore {
		t.Fatalf("first page = %+v, %v", page, err)
	}
	if got, err := tr.DisableServicePrincipal(ctx, created.ID); err != nil || got.ID != created.ID || got.Active() {
		t.Fatalf("disable = %+v, %v", got, err)
	}

	if _, err := tr.CreateServicePrincipal(ctx, &transport.CreateServicePrincipalRequest{TenantID: "globex", Name: "x"}); err == nil {
		t.Error("create in another tenant succeeded")
	}
	if _, err := tr.ListServicePrincipals(ctx, &transport.ListServicePrincipalsRequest{TenantID: "globex"}); err == nil {
		t.Error("list of another tenant succeeded")
	}

	if err := tr.DeleteServicePrincipal(ctx, created.ID); err != nil {
		t.Fatalf("delete: %v", err)
	}
	_, getErr := tr.GetServicePrincipal(ctx, created.ID)
	_, disableErr := tr.DisableServicePrincipal(ctx, created.ID)
	for op, err := range map[string]error{"get": getErr, "disable": disableErr, "delete": tr.DeleteServicePrincipal(ctx, created.ID)} {
		if err == nil {
			t.Errorf("%s of a deleted record succeeded", op)
		}
	}
}

// TestServicePrincipals_Credentials binds a certificate, creates a client
// credential and removes both through the client. The record never carries the
// secret, and each refusal reaches the caller.
func TestServicePrincipals_Credentials(t *testing.T) {
	tr := connectPrincipalTransport(t)
	ctx := context.Background()
	created, err := tr.CreateServicePrincipal(ctx, &transport.CreateServicePrincipalRequest{Name: "billing"})
	if err != nil {
		t.Fatal(err)
	}
	bind := &transport.BindServicePrincipalCertificateRequest{ID: created.ID, Name: "billing-1", Issuer: principaltest.Issuer}
	bound, err := tr.BindServicePrincipalCertificate(ctx, bind)
	if err != nil || bound.ID != created.ID || len(bound.Credentials) != 1 ||
		bound.Credentials[0].Name != bind.Name || bound.Credentials[0].Issuer != bind.Issuer || bound.Credentials[0].CreatedAt.IsZero() {
		t.Fatalf("bind = %+v, %v", bound, err)
	}
	made, err := tr.CreateServicePrincipalClientCredential(ctx, created.ID)
	if err != nil || made.Secret == "" || made.ClientID == "" || made.ServicePrincipal.ID != created.ID {
		t.Fatalf("create client credential: %v, want a client id and a secret", err)
	}
	got, err := tr.GetServicePrincipal(ctx, created.ID)
	if err != nil || len(got.Credentials) != 2 || strings.Contains(fmt.Sprintf("%+v", got), made.Secret) {
		t.Fatalf("get: %v, want two credentials and no secret", err)
	}

	_, takenErr := tr.BindServicePrincipalCertificate(ctx, bind)
	_, missingErr := tr.CreateServicePrincipalClientCredential(ctx, "missing")
	for op, err := range map[string]error{
		"bind again": takenErr, "client credential of no record": missingErr,
		"unbind of no credential": tr.UnbindServicePrincipalCredential(ctx, created.ID, "missing"),
	} {
		if err == nil {
			t.Errorf("%s succeeded", op)
		}
	}

	for _, id := range []string{bound.Credentials[0].ID, made.CredentialID} {
		if err := tr.UnbindServicePrincipalCredential(ctx, created.ID, id); err != nil {
			t.Fatalf("unbind: %v", err)
		}
	}
	if got, err := tr.GetServicePrincipal(ctx, created.ID); err != nil || len(got.Credentials) != 0 {
		t.Fatalf("after the unbinds = %+v, %v", got, err)
	}
}

func TestServicePrincipals_NilRequestAndClosed(t *testing.T) {
	tr := connectPrincipalTransport(t)
	ctx := context.Background()
	_, createErr := tr.CreateServicePrincipal(ctx, nil)
	_, listErr := tr.ListServicePrincipals(ctx, nil)
	_, bindErr := tr.BindServicePrincipalCertificate(ctx, nil)
	for op, err := range map[string]error{"create": createErr, "list": listErr, "bind": bindErr} {
		var nre *transport.NilRequestError
		if !errors.As(err, &nre) {
			t.Errorf("%s(nil) = %v, want *NilRequestError", op, err)
		}
	}

	_ = tr.Close()
	closed := map[string]error{"delete": tr.DeleteServicePrincipal(ctx, "x")}
	_, closed["create"] = tr.CreateServicePrincipal(ctx, &transport.CreateServicePrincipalRequest{Name: "x"})
	_, closed["get"] = tr.GetServicePrincipal(ctx, "x")
	_, closed["list"] = tr.ListServicePrincipals(ctx, &transport.ListServicePrincipalsRequest{})
	_, closed["disable"] = tr.DisableServicePrincipal(ctx, "x")
	_, closed["bind"] = tr.BindServicePrincipalCertificate(ctx, &transport.BindServicePrincipalCertificateRequest{ID: "x"})
	_, closed["client credential"] = tr.CreateServicePrincipalClientCredential(ctx, "x")
	closed["unbind"] = tr.UnbindServicePrincipalCredential(ctx, "x", "y")
	_, closed["bind role"] = tr.BindServicePrincipalRole(ctx, "x", "y")
	_, closed["unbind role"] = tr.UnbindServicePrincipalRole(ctx, "x", "y")
	for op, err := range closed {
		var ce *transport.ClosedError
		if !errors.As(err, &ce) {
			t.Errorf("%s after close = %v, want *ClosedError", op, err)
		}
	}
}

// TestServicePrincipals_Roles binds a role and removes it through the client,
// and holds a managed create without an authenticated caller, and transports
// named for a principal that is not managed, to a refusal: both prove that the
// client sends what was asked.
func TestServicePrincipals_Roles(t *testing.T) {
	tr := connectPrincipalTransport(t)
	ctx := context.Background()
	if p, err := tr.CreateServicePrincipal(ctx, &transport.CreateServicePrincipalRequest{Name: "managed", Managed: true}); err == nil {
		t.Errorf("managed create with no authenticated caller = %+v, want a refusal", p)
	}
	if p, err := tr.CreateServicePrincipal(ctx, &transport.CreateServicePrincipalRequest{Name: "plain", Transports: []string{"grpc"}}); err == nil {
		t.Errorf("transports without managed = %+v, want a refusal", p)
	}
	created, err := tr.CreateServicePrincipal(ctx, &transport.CreateServicePrincipalRequest{Name: "billing"})
	if err != nil {
		t.Fatal(err)
	}
	roleID := role.SystemRoleID(tenantid.System, role.RoleNameUser)
	bound, err := tr.BindServicePrincipalRole(ctx, created.ID, roleID)
	if err != nil || bound.ID != created.ID || len(bound.RoleIDs) != 1 || bound.RoleIDs[0] != roleID {
		t.Fatalf("bind role = %+v, %v", bound, err)
	}
	unbound, err := tr.UnbindServicePrincipalRole(ctx, created.ID, roleID)
	if err != nil || unbound.ID != created.ID || len(unbound.RoleIDs) != 0 {
		t.Fatalf("unbind role = %+v, %v", unbound, err)
	}
	if _, err := tr.UnbindServicePrincipalRole(ctx, created.ID, roleID); err == nil {
		t.Error("unbind of a role that is not bound succeeded")
	}
	if _, err := tr.BindServicePrincipalRole(ctx, created.ID, "no-role"); err == nil {
		t.Error("bind of no role succeeded")
	}
}
