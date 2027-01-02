//go:build qrdb_sql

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

package sessionguard

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
)

// allowAll authorizes every request; TenantAdmission asks only the chain's
// tenant status gate.
type allowAll struct{}

func (allowAll) Authorize(context.Context, *auth.Identity, string, string) error { return nil }

// newTenantAdmission returns the admission of an auth chain reading tenant
// status from a tenant service holding the active tenant acme.
func newTenantAdmission(t *testing.T) (Admission, tenant.TenantServicer) {
	t.Helper()
	tenants, err := tenant.NewKVTenantService(kvstore.NewMemoryKVStore(), slog.Default())
	require.NoError(t, err)
	_, err = tenants.CreateTenant(context.Background(), "acme", "acme", tenant.IsolationPrefix, tenanttest.FirstAdmin())
	require.NoError(t, err)
	return TenantAdmission(authmw.New(allowAll{}, authmw.WithTenantStatusReader(tenants))), tenants
}

func setStatus(t *testing.T, tenants tenant.TenantServicer, s tenant.Status) {
	t.Helper()
	_, err := tenants.UpdateTenant(context.Background(), "acme", tenant.TenantPatch{Status: &s})
	require.NoError(t, err)
}

// Only a definitive not-active answer revokes a tenant; an active tenant, the
// system tenant and a tenant the reader cannot find keep their connections.
func TestTenantAdmission_Revoked(t *testing.T) {
	adm, tenants := newTenantAdmission(t)

	require.False(t, adm.Revoked(context.Background(), "acme"), "an active tenant")
	require.False(t, adm.Revoked(context.Background(), ""), "the system tenant")
	require.False(t, adm.Revoked(context.Background(), "nonexistent"), "a tenant with no record")

	setStatus(t, tenants, tenant.StatusSuspended)
	require.True(t, adm.Revoked(context.Background(), "acme"), "a suspended tenant")
}

// A disabled tenant is revoked, and a reactivated one is admitted again.
func TestTenantAdmission_RevokedFollowsStatus(t *testing.T) {
	adm, tenants := newTenantAdmission(t)

	setStatus(t, tenants, tenant.StatusDisabled)
	require.True(t, adm.Revoked(context.Background(), "acme"), "a disabled tenant")

	setStatus(t, tenants, tenant.StatusActive)
	require.False(t, adm.Revoked(context.Background(), "acme"), "a reactivated tenant")
}

// TestTenantAdmission_CallerRevoked: a service principal is revoked once its
// record no longer admits it or cannot be read, and not by the guard's stop.
func TestTenantAdmission_CallerRevoked(t *testing.T) {
	login := auth.ServiceLogin{TenantID: "acme", PrincipalID: "sp-1", CredentialID: "cred-1", Name: "billing"}
	caller := authtest.ServiceIdentity(t, login)
	for name, change := range map[string]func(*authtest.Services){
		"disabled":   func(s *authtest.Services) { s.Disable(login.CredentialID) },
		"unreadable": func(s *authtest.Services) { s.Fail(errors.New("store down")) },
	} {
		t.Run(name, func(t *testing.T) {
			services := &authtest.Services{Logins: map[string]auth.ServiceLogin{login.CredentialID: login}}
			adm := TenantAdmission(authmw.New(allowAll{}, authmw.WithServiceCredentials(services)))
			require.False(t, adm.CallerRevoked(t.Context(), caller), "an admitted service")
			change(services)
			require.True(t, adm.CallerRevoked(t.Context(), caller), "after the change")
			stopped, stop := context.WithCancel(t.Context())
			stop()
			require.False(t, adm.CallerRevoked(stopped, caller), "a stopped guard")
		})
	}
}
