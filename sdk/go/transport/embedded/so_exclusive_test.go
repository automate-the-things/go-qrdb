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

// The compliance-mode gate on the SO-exclusive role operations, roles:create
// and the built-in role reconcile, on the embedded transport.
package embedded

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

const (
	soExclusiveSO    = "acme-so"
	soExclusiveAdmin = "acme-admin"
)

// soExclusiveTransport builds an embedded transport whose role service
// grants roles:create to every caller and resolves the acme tenant's so and
// admin roles, so the only refusal left is the separation-of-duties gate.
// calls counts the role-service writes the gate let through.
func soExclusiveTransport(t *testing.T, strict bool, calls *int) *Transport {
	t.Helper()
	roleSvc := &mockRoleServicer{
		resolvePermsFn: func(context.Context, []string) ([]permission.Permission, error) {
			return []permission.Permission{permission.RolesCreate}, nil
		},
		getRoleByNameFn: func(_ context.Context, tenantID, name string) (*role.Role, error) {
			ids := map[string]string{role.RoleNameSO: soExclusiveSO, role.RoleNameAdmin: soExclusiveAdmin}
			id, ok := ids[name]
			if tenantID != "acme" || !ok {
				return nil, &role.RoleNotFoundError{ID: name}
			}
			return &role.Role{ID: id, TenantID: "acme", Name: name}, nil
		},
		createRoleFn: func(_ context.Context, req *role.CreateRoleRequest) (*role.Role, error) {
			*calls++
			return &role.Role{ID: "acme-auditor", TenantID: "acme", Name: req.Name}, nil
		},
		reconcileFn: func(_ context.Context, tenantID string) (*role.ReconcileReport, error) {
			*calls++
			return &role.ReconcileReport{TenantID: tenantID}, nil
		},
	}
	opts := []authmw.Option{authmw.WithRoleResolver(roleSvc)}
	if strict {
		opts = append(opts, authmw.WithStrictSeparation(true))
	}
	tr, err := New(newMockKVService(), &mockAdminService{},
		WithRoleService(roleSvc),
		WithAuthMiddleware(authmw.New(rbac.New(roleSvc), opts...)),
	)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return tr
}

func TestEmbeddedSOExclusive_RoleCreateAndReconcile(t *testing.T) {
	ops := map[string]func(*Transport, context.Context) error{
		"create role": func(tr *Transport, ctx context.Context) error {
			_, err := tr.CreateRole(ctx, &transport.CreateRoleRequest{Name: "auditor", TenantID: "acme"})
			return err
		},
		"reconcile built-in roles": func(tr *Transport, ctx context.Context) error {
			_, err := tr.ReconcileBuiltInRoles(ctx, &transport.ReconcileRolesRequest{TenantID: "acme"})
			return err
		},
	}
	tests := []struct {
		name    string
		strict  bool
		roles   []string
		wantErr func(error) bool
	}{
		{name: "strict: separate SO", strict: true, roles: []string{soExclusiveSO}},
		{name: "strict: tenant admin", strict: true, roles: []string{soExclusiveAdmin}, wantErr: errorIs[*auth.SORoleRequiredError]},
		{name: "strict: SO holding admin", strict: true, roles: []string{soExclusiveAdmin, soExclusiveSO}, wantErr: errorIs[*auth.SORoleConflictError]},
		{name: "standard: tenant admin", roles: []string{soExclusiveAdmin}},
		{name: "standard: SO holding admin", roles: []string{soExclusiveAdmin, soExclusiveSO}},
	}
	for opName, op := range ops {
		for _, tt := range tests {
			t.Run(opName+"/"+tt.name, func(t *testing.T) {
				calls := 0
				tr := soExclusiveTransport(t, tt.strict, &calls)
				err := op(tr, roleAssignmentIdentityCtx("acme", tt.roles...))
				if tt.wantErr == nil {
					if err != nil {
						t.Fatalf("want success, got %v", err)
					}
					if calls != 1 {
						t.Fatalf("want one role-service call, got %d", calls)
					}
					return
				}
				if !tt.wantErr(err) {
					t.Fatalf("unexpected refusal %T: %v", err, err)
				}
				if calls != 0 {
					t.Fatalf("a refused operation reached the role service %d times", calls)
				}
			})
		}
	}
}

// TestEmbeddedSOExclusive_ReconcileAllTenants: the bulk built-in role
// reconcile carries the same strict-posture gate as on the network
// transports, so a system Admin holding roles:reconcile_all is refused, a
// system SO also holding Admin is refused as a conflict, and the system SO is
// let through; the standard posture admits both admin callers.
func TestEmbeddedSOExclusive_ReconcileAllTenants(t *testing.T) {
	const sysSO, sysAdmin = "system-so", "system-admin"
	tests := []struct {
		name    string
		strict  bool
		roles   []string
		wantErr func(error) bool
	}{
		{name: "strict: system SO", strict: true, roles: []string{sysSO}},
		{name: "strict: system admin", strict: true, roles: []string{sysAdmin}, wantErr: errorIs[*auth.SORoleRequiredError]},
		{name: "strict: system SO holding admin", strict: true, roles: []string{sysAdmin, sysSO}, wantErr: errorIs[*auth.SORoleConflictError]},
		{name: "standard: system admin", roles: []string{sysAdmin}},
		{name: "standard: system SO holding admin", roles: []string{sysAdmin, sysSO}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			calls := 0
			roleSvc := &mockRoleServicer{
				resolvePermsFn: func(context.Context, []string) ([]permission.Permission, error) {
					return []permission.Permission{permission.RolesReconcileAll}, nil
				},
				getRoleByNameFn: func(_ context.Context, tenantID, name string) (*role.Role, error) {
					ids := map[string]string{role.RoleNameSO: sysSO, role.RoleNameAdmin: sysAdmin}
					id, ok := ids[name]
					if tenantID != tenantid.System || !ok {
						return nil, &role.RoleNotFoundError{ID: name}
					}
					return &role.Role{ID: id, TenantID: tenantid.System, Name: name}, nil
				},
				reconcileFn: func(_ context.Context, tenantID string) (*role.ReconcileReport, error) {
					calls++
					return &role.ReconcileReport{TenantID: tenantID}, nil
				},
			}
			opts := []authmw.Option{authmw.WithRoleResolver(roleSvc)}
			if tt.strict {
				opts = append(opts, authmw.WithStrictSeparation(true))
			}
			tr, err := New(newMockKVService(), &mockAdminService{},
				WithRoleService(roleSvc),
				WithTenantService(liveEmbeddedTenants(t, "acme")),
				WithAuthMiddleware(authmw.New(rbac.New(roleSvc), opts...)),
			)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			_, err = tr.ReconcileBuiltInRolesAllTenants(roleAssignmentIdentityCtx(tenantid.System, tt.roles...))
			if tt.wantErr == nil {
				if err != nil {
					t.Fatalf("want success, got %v", err)
				}
				if calls == 0 {
					t.Fatal("an allowed reconcile never reached the role service")
				}
				return
			}
			if !tt.wantErr(err) {
				t.Fatalf("unexpected refusal %T: %v", err, err)
			}
			if calls != 0 {
				t.Fatalf("a refused reconcile reached the role service %d times", calls)
			}
		})
	}
}

func errorIs[E error](err error) bool {
	var target E
	return errors.As(err, &target)
}
