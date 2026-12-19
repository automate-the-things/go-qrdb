package grpc

import (
	"context"
	"fmt"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// activationPolicy answers the isolation policy of tenant "acme" and lets
// the platform operator reach a tenant whose policy admits it.
type activationPolicy struct{ acme tenant.TenantIsolationPolicy }

func (p *activationPolicy) GetTenant(_ context.Context, id string) (*tenant.TenantInfo, error) {
	if id != "acme" {
		return nil, fmt.Errorf("get tenant %q: %w", id, tenant.ErrTenantNotFound)
	}
	return &tenant.TenantInfo{ID: "acme", IsolationType: tenant.IsolationRaft, IsolationPolicy: p.acme}, nil
}

func (p *activationPolicy) ClusterIsolationPolicy(context.Context) (tenant.ClusterIsolationPolicy, error) {
	return tenant.ClusterIsolationPolicyOperatorAccess, nil
}

// allowCertTarget admits every certificate binding target.
type allowCertTarget struct{}

func (allowCertTarget) AuthorizeCertTarget(context.Context, string, *user.User) error { return nil }

// activationServer is a gRPC service whose user service records the tenant
// each activation ran in, with the platform operator as the caller.
func activationServer(t *testing.T, policy tenant.TenantIsolationPolicy, ranIn *string) (*qrdbServiceServer, context.Context) {
	t.Helper()
	sink := &unavailablePolicySink{}
	roles := authtest.BuiltInRoles(t, tenantid.System, "acme")
	mw := authmw.New(rbac.New(roles),
		authmw.WithRoleResolver(roles),
		authmw.WithAuditLogger(sink), authmw.WithOperatorAccessTenantTrail(sink),
		authmw.WithIsolationPolicyReader(&activationPolicy{acme: policy}),
		authmw.WithCertTargetGuard(allowCertTarget{}))
	svc := &activatingUserService{
		mockUserService: &mockUserService{getResult: &user.User{ID: 7, TenantID: "acme"}},
		activatePendingFn: func(ctx context.Context, userID uint64) (*user.User, error) {
			*ranIn = tenant.FromContext(ctx)
			return &user.User{ID: userID, TenantID: *ranIn}, nil
		},
		activateWithCertFn: func(ctx context.Context, userID uint64, _ string, _ int64) (*user.User, error) {
			*ranIn = tenant.FromContext(ctx)
			return &user.User{ID: userID, TenantID: *ranIn}, nil
		},
	}
	srv := &qrdbServiceServer{userSvc: svc, roleSvc: roles, authMW: mw}
	ctx := auth.WithIdentity(tenant.WithTenantID(context.Background(), tenantid.System),
		authtest.AdminIdentity(tenantid.System, "operator"))
	return srv, ctx
}

// TestActivation_TenantQualifierActsInTheNamedTenant pins that a
// tenant-qualified ActivatePending and ActivateWithCertBinding act in the
// named tenant, not in the caller's (#1576 round 20).
func TestActivation_TenantQualifierActsInTheNamedTenant(t *testing.T) {
	cases := []struct {
		name string
		call func(*qrdbServiceServer, context.Context) error
	}{
		{"ActivatePending", func(s *qrdbServiceServer, ctx context.Context) error {
			_, err := s.ActivatePending(ctx, &pb.ActivatePendingRequest{UserId: 7, TenantId: "acme"})
			return err
		}},
		{"ActivateWithCertBinding", func(s *qrdbServiceServer, ctx context.Context) error {
			_, err := s.ActivateWithCertBinding(ctx, &pb.ActivateWithCertBindingRequest{UserId: 7, Thumbprint: "ab", TenantId: "acme"})
			return err
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var ranIn string
			srv, ctx := activationServer(t, tenant.TenantIsolationPolicyInherit, &ranIn)
			if err := tc.call(srv, ctx); err != nil {
				t.Fatalf("%s for tenant acme: %v", tc.name, err)
			}
			if ranIn != "acme" {
				t.Fatalf("%s for tenant acme ran in tenant %q, want acme", tc.name, ranIn)
			}
		})
	}
}

// TestActivation_TenantQualifierOnStrictTenantIsRefused pins that the
// platform operator cannot activate an account of a strict tenant: its
// records are never reached from outside (rulings 362/363).
func TestActivation_TenantQualifierOnStrictTenantIsRefused(t *testing.T) {
	cases := []struct {
		name string
		call func(*qrdbServiceServer, context.Context) error
	}{
		{"ActivatePending", func(s *qrdbServiceServer, ctx context.Context) error {
			_, err := s.ActivatePending(ctx, &pb.ActivatePendingRequest{UserId: 7, TenantId: "acme"})
			return err
		}},
		{"ActivateWithCertBinding", func(s *qrdbServiceServer, ctx context.Context) error {
			_, err := s.ActivateWithCertBinding(ctx, &pb.ActivateWithCertBindingRequest{UserId: 7, Thumbprint: "ab", TenantId: "acme"})
			return err
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var ranIn string
			srv, ctx := activationServer(t, tenant.TenantIsolationPolicyStrict, &ranIn)
			if got := status.Code(tc.call(srv, ctx)); got != codes.PermissionDenied {
				t.Fatalf("%s on a strict tenant: code = %v, want PermissionDenied", tc.name, got)
			}
			if ranIn != "" {
				t.Fatalf("%s on a strict tenant reached the user service in tenant %q", tc.name, ranIn)
			}
		})
	}
}
