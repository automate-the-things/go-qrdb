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

package middleware

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// serviceCall is the context of a service principal of home calling into
// target.
func serviceCall(home, target string) context.Context {
	return tenant.WithTenantID(
		auth.WithIdentity(context.Background(), auth.NewServicePrincipal("billing", home, nil)), target)
}

// Every record of a foreign service principal's call names the principal, its
// own tenant and the tenant it acted in, on both ways into the decision.
func TestCrossTenantService_AuditNamesBothTenants(t *testing.T) {
	refused := errors.New("refused")
	both := []func(*AuthMiddleware, context.Context) error{
		func(m *AuthMiddleware, ctx context.Context) error {
			return m.AuthorizeTenant(ctx, tenant.FromContext(ctx), permission.KVGet)
		},
		func(m *AuthMiddleware, ctx context.Context) error {
			return m.AuthorizeTenantTarget(ctx, tenant.FromContext(ctx), permission.KVGet)
		},
	}
	for i, call := range both {
		for _, want := range []error{nil, refused} {
			log := &mockAuditLogger{}
			m := newTestMiddleware(&mockAuthorizer{err: want}, WithAuditLogger(log))
			if err := call(m, serviceCall("globex", "acme")); !errors.Is(err, want) {
				t.Fatalf("path %d = %v, want %v", i, err, want)
			}
			result := audit.ResultSuccess
			if want != nil {
				result = audit.ResultDenied
			}
			if len(log.entries) != 1 {
				t.Fatalf("path %d wrote %d records, want 1", i, len(log.entries))
			}
			e := log.entries[0]
			if e.Subject != "qrdb-service:billing" || e.TenantID != "globex" ||
				e.Metadata[targetTenantAuditKey] != "acme" || e.Result != result {
				t.Fatalf("path %d record = %+v, want the principal, globex, acme and %s", i, e, result)
			}
		}
	}

	// At home there is no other tenant to name, and a tenant-naming request
	// was recorded by its entry check.
	log := &mockAuditLogger{}
	m := newTestMiddleware(&mockAuthorizer{}, WithAuditLogger(log))
	for i, call := range both {
		if err := call(m, serviceCall("acme", "acme")); err != nil {
			t.Fatalf("path %d at home = %v", i, err)
		}
	}
	if len(log.entries) != 1 {
		t.Fatalf("calls at home wrote %d records, want 1", len(log.entries))
	}
	if _, named := log.entries[0].Metadata[targetTenantAuditKey]; named {
		t.Fatalf("record at home names a target tenant: %+v", log.entries[0])
	}
}

// A grant that cannot be recorded is refused under the fail-closed policy on
// the tenant-naming path as well.
func TestCrossTenantService_UnrecordedGrantFailsClosed(t *testing.T) {
	down := errors.New("sink down")
	m := newTestMiddleware(&mockAuthorizer{}, WithAuditLogger(&mockAuditLogger{err: down}),
		WithAuditFailurePolicy(audit.FailClosed))
	err := m.AuthorizeTenantTarget(serviceCall("globex", "acme"), "acme", permission.KVGet)
	var gate *audit.GateError
	if !errors.As(err, &gate) || !errors.Is(err, down) {
		t.Fatalf("AuthorizeTenantTarget = %v, want *audit.GateError", err)
	}
}

// A service principal is held to the status of both tenants; one the
// authorizer refuses learns nothing of the target's.
func TestCrossTenantService_TenantStatus(t *testing.T) {
	refused := errors.New("refused")
	tests := []struct {
		name      string
		home      string
		suspended string
		authz     error
		want      string
	}{
		{"both active", "globex", "", nil, ""},
		{"target suspended", "globex", "acme", nil, "acme"},
		{"own tenant suspended", "globex", "globex", nil, "globex"},
		{"target suspended, not admitted", "globex", "acme", refused, ""},
		{"a system principal is not gated", tenantid.System, "acme", nil, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tenants := statusTenants(t)
			if tt.suspended != "" {
				setStatus(t, tenants, tt.suspended, tenant.StatusSuspended)
			}
			m := newTestMiddleware(&mockAuthorizer{err: tt.authz}, WithTenantStatusReader(tenants))
			err := m.AuthorizeTenant(serviceCall(tt.home, "acme"), "acme", permission.KVGet)
			var inactive *TenantNotActiveError
			switch {
			case tt.want != "":
				if !errors.As(err, &inactive) || inactive.TenantID != tt.want {
					t.Fatalf("AuthorizeTenant = %v, want %s not active", err, tt.want)
				}
			case !errors.Is(err, tt.authz):
				t.Fatalf("AuthorizeTenant = %v, want %v", err, tt.authz)
			}
		})
	}
}

// The verbs that need only an identity are no foreign service principal's: no
// policy names them, so none can admit it.
func TestCrossTenantService_IdentityGatedIsRefused(t *testing.T) {
	m := newTestMiddleware(&mockAuthorizer{})
	if err := m.AuthorizeTenant(serviceCall("globex", "acme"), "acme", permission.IdentityGated); !errors.Is(err, auth.ErrUnauthorized) {
		t.Fatalf("foreign = %v, want ErrUnauthorized", err)
	}
	if err := m.AuthorizeTenant(serviceCall("acme", "acme"), "acme", permission.IdentityGated); err != nil {
		t.Fatalf("at home = %v, want admitted", err)
	}
}
