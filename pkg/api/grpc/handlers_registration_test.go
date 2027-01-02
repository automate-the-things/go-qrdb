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
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// startRegistrationServer is a real gRPC server whose middleware admits no
// caller, with reg as its registration service (none when reg is nil).
func startRegistrationServer(t *testing.T, reg service.RegistrationServicer) pb.QRDBServiceClient {
	t.Helper()
	mw := authmw.New(rbac.New(&mockRoleService{}), authmw.WithRoleResolver(authtest.BuiltInRoles(t)))
	opts := []ServerOption{WithAuthMiddleware(mw)}
	if reg != nil {
		opts = append(opts, WithRegistration(reg))
	}
	client, cleanup := startTestServerFull(t, opts...)
	t.Cleanup(cleanup)
	return client
}

func registerOverGRPC(t *testing.T, client pb.QRDBServiceClient, tenantID, username string) (*pb.RegisterResponse, error) {
	t.Helper()
	return client.Register(context.Background(), &pb.RegisterRequest{
		TenantId: tenantID, Username: username, CsrPem: servicetest.RegistrationCSR(t),
	})
}

// refusal is the status a refused Register carries, for comparing one
// refusal with another.
func refusal(t *testing.T, err error) *status.Status {
	t.Helper()
	if err == nil {
		t.Fatal("Register succeeded, want a refusal")
	}
	st, _ := status.FromError(err)
	return st
}

func TestGRPC_Register_WithoutARegistrationServiceIsClosed(t *testing.T) {
	_, err := registerOverGRPC(t, startRegistrationServer(t, nil), servicetest.RegistrationOpenTenant, "alice")
	closed := refusal(t, err)
	if closed.Code() != codes.PermissionDenied {
		t.Fatalf("no service: code = %s, want PermissionDenied", closed.Code())
	}

	// The answer is the one an invite_only tenant gets from a node that has
	// the service: a caller cannot tell the two apart.
	_, err = registerOverGRPC(t, startRegistrationServer(t, servicetest.NewRealRegistration(t, tenant.RegistrationModeInviteOnly).Service),
		servicetest.RegistrationInviteOnlyTenant, "alice")
	inviteOnly := refusal(t, err)
	if closed.Code() != inviteOnly.Code() || closed.Message() != inviteOnly.Message() {
		t.Fatalf("no service = %v, invite_only = %v; want the same answer", closed, inviteOnly)
	}
}

func TestGRPC_Register_AnInviteOnlyTenantIsRefusedAsAnUnknownOne(t *testing.T) {
	client := startRegistrationServer(t, servicetest.NewRealRegistration(t, tenant.RegistrationModeOpen).Service)
	_, err := registerOverGRPC(t, client, servicetest.RegistrationInviteOnlyTenant, "alice")
	inviteOnly := refusal(t, err)
	_, err = registerOverGRPC(t, client, servicetest.RegistrationUnknownTenant, "alice")
	unknown := refusal(t, err)
	if inviteOnly.Code() != codes.PermissionDenied {
		t.Fatalf("invite_only: code = %s, want PermissionDenied", inviteOnly.Code())
	}
	if inviteOnly.Code() != unknown.Code() || inviteOnly.Message() != unknown.Message() {
		t.Fatalf("invite_only = %v, unknown = %v; want the same answer", inviteOnly, unknown)
	}
}

// TestGRPC_Register_TheSystemTenantIsRefusedAsAnUnknownOne: the system tenant
// is always invite-only, so strangers never get accounts beside the platform
// operators, even with a record that says open and a node default of open.
func TestGRPC_Register_TheSystemTenantIsRefusedAsAnUnknownOne(t *testing.T) {
	reg := servicetest.NewRealRegistration(t, tenant.RegistrationModeOpen)
	client := startRegistrationServer(t, reg.Service)
	_, err := registerOverGRPC(t, client, servicetest.RegistrationSystemTenant, "alice")
	system := refusal(t, err)
	_, err = registerOverGRPC(t, client, servicetest.RegistrationUnknownTenant, "alice")
	unknown := refusal(t, err)
	if system.Code() != codes.PermissionDenied {
		t.Fatalf("system: code = %s, want PermissionDenied", system.Code())
	}
	if system.Code() != unknown.Code() || system.Message() != unknown.Message() {
		t.Fatalf("system = %v, unknown = %v; want the same answer", system, unknown)
	}
	ctx := tenant.WithTenantID(context.Background(), servicetest.RegistrationSystemTenant)
	if u, err := reg.Users.GetUserByUsername(ctx, servicetest.RegistrationSystemTenant, "alice"); err == nil {
		t.Fatalf("system tenant has account %+v after a refused Register", u)
	}
}

func TestGRPC_Register_AnOpenTenantCreatesTheAccount(t *testing.T) {
	reg := servicetest.NewRealRegistration(t, tenant.RegistrationModeInviteOnly)
	resp, err := registerOverGRPC(t, startRegistrationServer(t, reg.Service), servicetest.RegistrationOpenTenant, "alice")
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	if resp.GetUsername() != "alice" || resp.GetTenantId() != servicetest.RegistrationOpenTenant || resp.GetPending() ||
		resp.GetCertificate().GetCertPem() == "" {
		t.Fatalf("Register = %+v, want an active account with a certificate", resp)
	}
	ctx := tenant.WithTenantID(context.Background(), servicetest.RegistrationOpenTenant)
	u, err := reg.Users.GetUserByUsername(ctx, servicetest.RegistrationOpenTenant, "alice")
	if err != nil || u.ID != resp.GetUserId() || !u.CanAuthenticate() {
		t.Fatalf("account = %+v, %v; want the registered, active account", u, err)
	}
}
