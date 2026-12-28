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
	"testing"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/principalwire"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func newPrincipalStore(t *testing.T) serviceprincipal.Store {
	t.Helper()
	store, err := serviceprincipal.NewStore(kvstoretest.NewGuardedMemoryStore())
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
	gone, err := tr.GetServicePrincipal(ctx, created.ID)
	if err != nil || !gone.Deleted || gone.Active() || gone.ID != created.ID || gone.Name != created.Name {
		t.Errorf("get of a deleted record = %+v, %v, want its name in state deleted", gone, err)
	}
	if got, err := tr.GetServicePrincipal(ctx, "list"); err == nil {
		t.Errorf("get of the identifier list = %+v, want an error", got)
	}
	_, disableErr := tr.DisableServicePrincipal(ctx, created.ID)
	for op, err := range map[string]error{"disable": disableErr, "delete": tr.DeleteServicePrincipal(ctx, created.ID)} {
		if err == nil {
			t.Errorf("%s of a deleted record succeeded", op)
		}
	}
}

func TestServicePrincipals_NilRequestAndClosed(t *testing.T) {
	tr := connectPrincipalTransport(t)
	ctx := context.Background()
	_, createErr := tr.CreateServicePrincipal(ctx, nil)
	_, listErr := tr.ListServicePrincipals(ctx, nil)
	for op, err := range map[string]error{"create": createErr, "list": listErr} {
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
	for op, err := range closed {
		var ce *transport.ClosedError
		if !errors.As(err, &ce) {
			t.Errorf("%s after close = %v, want *ClosedError", op, err)
		}
	}
}
