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

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
)

// bindingClient starts the unix listener over the binding fixture,
// authenticating every call as caller, and returns a client dialled to it.
func bindingClient(t *testing.T, caller *auth.Identity) (pb.QRDBServiceClient, *authtest.BindingUsers) {
	t.Helper()
	users := authtest.NewBindingUsers()
	roles := authtest.BindingRoles(t)
	mw := authmw.New(rbac.New(roles), authmw.WithRoleResolver(roles),
		authmw.WithAuthenticator(authtest.NewFixedAuthenticator(caller)),
		authmw.WithUserService(users))
	tlsCfg := selfSignedTLSConfig(t)
	socket := tempSocketPath(t)
	srv := NewServer(newMockKVService(), &mockAdminService{}, socket,
		WithAuthMiddleware(mw),
		WithUserService(users),
		WithRoleService(roles),
		WithTLS(tlsCfg),
	)
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(srv.Stop)
	conn := dialUnixTLS(t, socket, tlsCfg)
	t.Cleanup(func() { _ = conn.Close() })
	return pb.NewQRDBServiceClient(conn), users
}

// TestTenantAdmin_ActsInOwnTenantOnly: acme's administrator updates acme's
// user, and an update of globex's user is answered not-found and reaches no
// store.
func TestTenantAdmin_ActsInOwnTenantOnly(t *testing.T) {
	tests := []struct {
		name   string
		caller *auth.Identity
		id     uint64
		want   codes.Code
	}{
		{name: "tenant admin, own tenant's user", caller: authtest.BindingTenantAdmin(), id: authtest.UserInBindingTenant, want: codes.OK},
		{name: "tenant admin, another tenant's user", caller: authtest.BindingTenantAdmin(), id: authtest.UserInOtherTenant, want: codes.NotFound},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, users := bindingClient(t, tt.caller)
			_, err := client.UpdateUser(context.Background(), &pb.UpdateUserProtoRequest{Id: tt.id, Name: "renamed"})
			if got := status.Code(err); got != tt.want {
				t.Fatalf("code = %v, want %v (err %v)", got, tt.want, err)
			}
			if reached := len(users.Updated()) > 0; reached != (tt.want == codes.OK) {
				t.Fatalf("store reached = %v, want %v", reached, tt.want == codes.OK)
			}
		})
	}
}

// TestCrossTenantBinding_WriteRefused: writing a RoleBinding that names any
// tenant other than the user's own is refused over the unix socket with
// InvalidArgument (*user.RoleBindingTenantError) and stored nowhere, while an
// own-tenant binding is written.
func TestCrossTenantBinding_WriteRefused(t *testing.T) {
	tests := []struct {
		name    string
		binding *pb.RoleBinding
		want    codes.Code
	}{
		{name: "another tenant", binding: &pb.RoleBinding{RoleId: role.SystemRoleID(authtest.OtherTenant, role.RoleNameAdmin), TenantId: authtest.OtherTenant}, want: codes.InvalidArgument},
		{name: "the system tenant", binding: &pb.RoleBinding{RoleId: "admin", TenantId: "system"}, want: codes.InvalidArgument},
		{name: "own tenant", binding: &pb.RoleBinding{RoleId: role.SystemRoleID(authtest.BindingTenant, role.RoleNameUser), TenantId: authtest.BindingTenant}, want: codes.OK},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, users := bindingClient(t, authtest.BindingTenantAdmin())
			_, err := client.UpdateUser(context.Background(), &pb.UpdateUserProtoRequest{
				Id: authtest.UserInBindingTenant, HasRoleBindings: true, RoleBindings: []*pb.RoleBinding{tt.binding},
			})
			if got := status.Code(err); got != tt.want {
				t.Fatalf("code = %v, want %v (err %v)", got, tt.want, err)
			}
			stored := len(users.User(authtest.UserInBindingTenant).RoleBindings) > 0
			if stored != (tt.want == codes.OK) {
				t.Fatalf("binding stored = %v, want %v", stored, tt.want == codes.OK)
			}
		})
	}
}
