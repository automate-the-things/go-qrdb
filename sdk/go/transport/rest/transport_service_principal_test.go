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

package rest

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	restserver "github.com/jeremyhahn/go-qrdb/pkg/api/rest"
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

// connectPrincipalTransport serves the REST server's own routes over the store
// and returns a client on it.
func connectPrincipalTransport(t *testing.T) *Transport {
	t.Helper()
	srv := httptest.NewServer(restserver.NewServer(nil, roundTripAdminStub{}, "127.0.0.1:0",
		restserver.WithServicePrincipals(newPrincipalStore(t))).Handler())
	t.Cleanup(srv.Close)
	return newWiredTransport(srv)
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

// TestServicePrincipals_IdentifierOfAnotherRoute: an identifier that the path
// would give to another route is not found, as an unknown one, for every verb.
func TestServicePrincipals_IdentifierOfAnotherRoute(t *testing.T) {
	tr := connectPrincipalTransport(t)
	ctx := context.Background()
	_, unknown := tr.GetServicePrincipal(ctx, "nobody")
	var want *transport.RequestError
	if !errors.As(unknown, &want) || want.StatusCode != http.StatusNotFound {
		t.Fatalf("get of an unknown identifier = %v, want 404", unknown)
	}
	for _, id := range []string{"", ".", "..", "list"} {
		errs := map[string]error{"delete": tr.DeleteServicePrincipal(ctx, id)}
		_, errs["get"] = tr.GetServicePrincipal(ctx, id)
		_, errs["disable"] = tr.DisableServicePrincipal(ctx, id)
		for op, err := range errs {
			var got *transport.RequestError
			if !errors.As(err, &got) || got.StatusCode != want.StatusCode || reflect.TypeOf(got.Err) != reflect.TypeOf(want.Err) {
				t.Errorf("%s of %q = %v, want an error as for an unknown identifier", op, id, err)
			}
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
