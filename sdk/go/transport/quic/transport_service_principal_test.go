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
	"math"
	"reflect"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/principalwire"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal/principaltest"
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

// TestServicePrincipals_Replies pins the conversion of replies the store does
// not produce: every field of a record, an empty page as an empty, non-nil
// slice, and a timestamp that is missing or malformed as a RequestError.
func TestServicePrincipals_Replies(t *testing.T) {
	srv, tr := startE2EServer(t)
	ctx := context.Background()
	reply := func(method string, m proto.Message) {
		srv.SetResponder(method, answerPrincipal(
			func() *pb.ServicePrincipalRequest { return &pb.ServicePrincipalRequest{} },
			func(*pb.ServicePrincipalRequest) (proto.Message, error) { return m, nil }))
	}

	created := time.Date(2026, 1, 2, 3, 4, 5, 6, time.UTC)
	want := &serviceprincipal.ServicePrincipal{
		ID: "id", TenantID: "acme", Kind: "service", Name: "billing", State: serviceprincipal.StateDisabled,
		CreatedAt: created, UpdatedAt: created.Add(time.Hour),
		Credentials: []serviceprincipal.Credential{{
			ID: "c", Kind: serviceprincipal.CredentialKind("k"), Name: "n", Issuer: "i", SecretRef: "s", CreatedAt: created.Add(time.Minute),
		}},
	}
	reply("serviceprincipal.Get", principalwire.ToProto(want))
	got, err := tr.GetServicePrincipal(ctx, "id")
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("get = %+v, %v, want %+v", got, err, want)
	}

	reply("serviceprincipal.List", &pb.ListServicePrincipalsResponse{})
	page, err := tr.ListServicePrincipals(ctx, &transport.ListServicePrincipalsRequest{})
	if err != nil || page.ServicePrincipals == nil || len(page.ServicePrincipals) != 0 {
		t.Fatalf("empty page = %+v, %v, want an empty, non-nil slice", page, err)
	}

	for _, at := range []string{"", "yesterday"} {
		bad := principalwire.ToProto(want)
		bad.UpdatedAt = at
		reply("serviceprincipal.Disable", bad)
		_, err := tr.DisableServicePrincipal(ctx, "id")
		var re *transport.RequestError
		if !errors.As(err, &re) || re.Method != "DisableServicePrincipal" {
			t.Errorf("updated_at %q = %v, want a RequestError of the method", at, err)
		}
	}
}

// TestPageInt32 holds a page number outside int32 to the nearest one inside.
func TestPageInt32(t *testing.T) {
	for in, want := range map[int]int32{
		7: 7, math.MaxInt32 + 1: math.MaxInt32, math.MinInt32 - 1: math.MinInt32,
	} {
		if got := pageInt32(in); got != want {
			t.Errorf("pageInt32(%d) = %d, want %d", in, got, want)
		}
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
	for op, err := range closed {
		var ce *transport.ClosedError
		if !errors.As(err, &ce) {
			t.Errorf("%s after close = %v, want *ClosedError", op, err)
		}
	}
}
