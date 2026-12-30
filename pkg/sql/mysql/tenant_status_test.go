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

//go:build qrdb_mysql

package mysql

import (
	"context"
	"log/slog"
	"testing"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/variables"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
)

// A MySQL connection opened while its tenant was active is refused on its
// next statement once the tenant is suspended, with the auth chain's own
// *TenantNotActiveError, and admitted again once it is reactivated: the
// session re-admits its identity before each command.
func TestSessionBuilder_OpenSessionRefusedAfterTenantSuspended(t *testing.T) {
	tenants, err := tenant.NewKVTenantService(kvstore.NewMemoryKVStore(), slog.Default())
	require.NoError(t, err)
	_, err = tenants.CreateTenant(context.Background(), "acme", "acme", tenant.IsolationPrefix, tenanttest.FirstAdmin())
	require.NoError(t, err)

	authn := &mockAuthenticator{identity: &auth.Identity{Subject: "alice", TenantID: "acme", Roles: []string{"admin"}}}
	mw := authmw.New(&mockAuthorizer{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)),
		authmw.WithAuthenticator(authn), authmw.WithTenantStatusReader(tenants))
	conn := newTLSConn(t)
	defer func() { _ = conn.Conn.Close() }()

	sess, err := newSessionBuilder(variables.NewEngineVariables(), mw, nil).Build(context.Background(), conn, "127.0.0.1:3306")
	require.NoError(t, err)
	require.NoError(t, sql.SessionCommandBegin(sess))
	sql.SessionCommandEnd(sess)

	setTenantStatus(t, tenants, tenant.StatusSuspended)
	var notActive *authmw.TenantNotActiveError
	require.ErrorAs(t, sql.SessionCommandBegin(sess), &notActive)
	require.Equal(t, "acme", notActive.TenantID)
	require.Equal(t, string(tenant.StatusSuspended), notActive.Status)

	setTenantStatus(t, tenants, tenant.StatusActive)
	require.NoError(t, sql.SessionCommandBegin(sess))
	sql.SessionCommandEnd(sess)
}

func setTenantStatus(t *testing.T, tenants tenant.TenantServicer, s tenant.Status) {
	t.Helper()
	_, err := tenants.UpdateTenant(context.Background(), "acme", tenant.TenantPatch{Status: &s})
	require.NoError(t, err)
}
