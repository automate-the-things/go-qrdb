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

package unix

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// unixPrincipalStores resolves each tenant to its own memory store; an
// unknown tenant is sealed.
type unixPrincipalStores map[string]kvstore.KVStore

func (p unixPrincipalStores) Resolve(_ context.Context, tenantID string) (kvstore.KVStore, error) {
	if s, ok := p[tenantID]; ok {
		return s, nil
	}
	return nil, tenant.ErrTenantSealed
}

// principalClient starts a socket whose every caller is an identity of
// tenantID, over store, and returns a client on it.
func principalClient(t *testing.T, tenantID string, store serviceprincipal.Store) pb.QRDBServiceClient {
	t.Helper()
	mw := authmw.New(forwardAllowAuthorizer{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)),
		authmw.WithAuthenticator(authtest.NewFixedAuthenticator(&auth.Identity{Subject: "alice", TenantID: tenantID})))
	socket := tempSocketPath(t)
	serverCfg := selfSignedTLSConfig(t)
	srv := NewServer(newMockKVService(), &mockAdminService{}, socket, WithTLS(serverCfg), WithAuthMiddleware(mw),
		WithServicePrincipals(store))
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(srv.Stop)
	conn := dialUnixTLS(t, socket, serverCfg)
	t.Cleanup(func() { _ = conn.Close() })
	return pb.NewQRDBServiceClient(conn)
}

// TestServicePrincipals_OverTheSocket drives the five verbs over the socket
// and holds another tenant's caller to a refusal of each.
func TestServicePrincipals_OverTheSocket(t *testing.T) {
	store, err := serviceprincipal.NewRoutingStore(unixPrincipalStores{
		"acme":   kvstoretest.NewGuardedMemoryStore(),
		"globex": kvstoretest.NewGuardedMemoryStore(),
	})
	if err != nil {
		t.Fatal(err)
	}
	mine, other := principalClient(t, "acme", store), principalClient(t, "globex", store)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	created, err := mine.CreateServicePrincipal(ctx, &pb.CreateServicePrincipalRequest{Name: "billing"})
	if err != nil || created.GetTenantId() != "acme" || created.GetState() != "active" {
		t.Fatalf("create = %v, %v", created, err)
	}
	req := &pb.ServicePrincipalRequest{Id: created.GetId()}

	_, createErr := other.CreateServicePrincipal(ctx, &pb.CreateServicePrincipalRequest{TenantId: "acme", Name: "x"})
	_, listErr := other.ListServicePrincipals(ctx, &pb.ListServicePrincipalsRequest{TenantId: "acme"})
	_, getErr := other.GetServicePrincipal(ctx, req)
	_, disableErr := other.DisableServicePrincipal(ctx, req)
	_, deleteErr := other.DeleteServicePrincipal(ctx, req)
	for _, tc := range []struct {
		name string
		err  error
		want codes.Code
	}{
		{"create", createErr, codes.PermissionDenied},
		{"list", listErr, codes.PermissionDenied},
		{"get", getErr, codes.NotFound},
		{"disable", disableErr, codes.NotFound},
		{"delete", deleteErr, codes.NotFound},
	} {
		if status.Code(tc.err) != tc.want {
			t.Errorf("%s from another tenant: %v, want %v", tc.name, tc.err, tc.want)
		}
	}

	if got, err := mine.GetServicePrincipal(ctx, req); err != nil || got.GetState() != "active" {
		t.Fatalf("get = %v, %v", got, err)
	}
	if page, err := mine.ListServicePrincipals(ctx, &pb.ListServicePrincipalsRequest{}); err != nil || page.GetTotal() != 1 {
		t.Fatalf("list = %v, %v", page, err)
	}
	if got, err := mine.DisableServicePrincipal(ctx, req); err != nil || got.GetState() != "disabled" {
		t.Fatalf("disable = %v, %v", got, err)
	}
	if _, err := mine.DeleteServicePrincipal(ctx, req); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if got, err := mine.GetServicePrincipal(ctx, req); err != nil || got.GetState() != "deleted" || got.GetName() != "billing" {
		t.Fatalf("get after delete = %v, %v, want the deleted one's name", got, err)
	}
	if _, err := other.GetServicePrincipal(ctx, req); status.Code(err) != codes.NotFound {
		t.Fatalf("get of another tenant's deleted one: %v, want NotFound", err)
	}
}
