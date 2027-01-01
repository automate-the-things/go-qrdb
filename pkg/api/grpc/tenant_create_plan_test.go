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

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// TestTenantCreate_APlanNeedsSetPlan: a system-tenant operator who may create
// tenants names a plan only with tenants:set_plan; refused, nothing reaches
// the tenant service.
func TestTenantCreate_APlanNeedsSetPlan(t *testing.T) {
	roles := authtest.BuiltInRoles(t, tenantid.System)
	creator := authtest.CustomRole(t, roles, tenantid.System, "creator", permission.TenantsCreate, permission.TenantsCreateCross)
	creatorID := &auth.Identity{Subject: "creator", TenantID: tenantid.System, Roles: []string{creator}}
	for _, tc := range []struct {
		name   string
		caller *auth.Identity
		plan   string
		want   codes.Code
	}{
		{"a plan without tenants:set_plan", creatorID, "team", codes.PermissionDenied},
		{"the same caller naming no plan", creatorID, "", codes.OK},
		{"a plan with tenants:set_plan", authtest.AdminIdentity(tenantid.System, "root"), "team", codes.OK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			caller := authtest.NewFixedAuthenticator(tc.caller)
			mw := authmw.New(rbac.New(roles), authmw.WithRoleResolver(roles),
				authmw.WithAuthenticator(caller), authmw.WithUserService(caller.Users()))
			onboarding := &fakeTenantOnboarding{result: &service.OnboardTenantResult{Tenant: &tenant.TenantInfo{ID: "acme"}}}
			srv := &qrdbServiceServer{onboarding: onboarding, authMW: mw}
			handler := func(ctx context.Context, req any) (any, error) {
				return srv.TenantCreate(ctx, req.(*pb.TenantCreateRequest))
			}
			_, err := mw.UnaryInterceptor()(t.Context(), &pb.TenantCreateRequest{Id: "acme", AdminUsername: "admin", Plan: tc.plan},
				&grpc.UnaryServerInfo{FullMethod: pb.QRDBService_TenantCreate_FullMethodName}, handler)
			if got := status.Code(err); got != tc.want {
				t.Fatalf("code = %v, want %v (err %v)", got, tc.want, err)
			}
			if reached := onboarding.gotReq != nil; reached != (tc.want == codes.OK) {
				t.Fatalf("the tenant service received %+v", onboarding.gotReq)
			}
			if onboarding.gotReq != nil && onboarding.gotReq.Plan != tc.plan {
				t.Fatalf("plan = %q, want %q", onboarding.gotReq.Plan, tc.plan)
			}
		})
	}
}
