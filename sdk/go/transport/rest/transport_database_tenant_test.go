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
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	restserver "github.com/jeremyhahn/go-qrdb/pkg/api/rest"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/compaction"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// databaseAdmin returns an Admin of tenantID that also holds every database
// permission, so a create passes RBAC and reaches the service.
func databaseAdmin(tenantID string) *auth.Identity {
	id := authtest.AdminIdentity(tenantID, "root")
	id.ScopePermissions = authtest.SystemDatabaseCallers()["admin"].ScopePermissions
	return id
}

// newDatabaseClientAs returns the SDK REST client of a real REST server over
// svc, with the real RBAC and built-in roles, that authenticates every
// request as id.
func newDatabaseClientAs(t *testing.T, svc service.DatabaseServicer, id *auth.Identity) *Transport {
	t.Helper()
	serverTLS, roots := generateRoundTripTLSConfig(t)
	roles := authtest.BuiltInRoles(t, tenantid.System, "acme", "globex")
	srv := restserver.NewServer(nil, roundTripAdminStub{}, "127.0.0.1:0",
		restserver.WithTenantService(authtest.NewTenants(t, tenantid.System, "acme", "globex")),
		restserver.WithDatabaseService(svc),
		restserver.WithAuthMiddleware(authmw.New(rbac.New(roles),
			authmw.WithRoleResolver(roles),
			authmw.WithAuthenticator(authtest.NewFixedAuthenticator(id)))),
		restserver.WithTLS(serverTLS),
	)
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(srv.Stop)
	return newRoundTripClient(t, "https://"+srv.Addr(), roots)
}

// TestTenantDatabaseClient_CreateOverREST: a tenant's TenantDatabaseClient,
// which names its tenant in the create request, creates a database over REST,
// and the database is the tenant's own.
func TestTenantDatabaseClient_CreateOverREST(t *testing.T) {
	fx := servicetest.NewShamirDatabaseOwnedBy(t, "acme", "vault", 2, 2)
	rt := newDatabaseClientAs(t, fx.Service, databaseAdmin("acme"))
	client, err := transport.WithTenantDatabase(rt, "acme")
	if err != nil {
		t.Fatal(err)
	}
	info, err := client.CreateDatabase(t.Context(), transport.CreateDatabaseRequest{Name: "orders", Backend: "memory"})
	if err != nil {
		t.Fatalf("CreateDatabase: %v", err)
	}
	if info.Name != "orders" || info.TenantID != "acme" {
		t.Errorf("created %q of tenant %q, want orders of acme", info.Name, info.TenantID)
	}
	if _, err := client.GetDatabase(t.Context(), "orders"); err != nil {
		t.Errorf("GetDatabase: %v", err)
	}
}

// TestTenantDatabaseClient_SystemTenantOverREST: the server reports the owner
// of a system tenant's database as an empty tenant ID, and the system tenant's
// TenantDatabaseClient takes that database as its own: it reads, lists and
// drops what it created, and never sees another tenant's database.
func TestTenantDatabaseClient_SystemTenantOverREST(t *testing.T) {
	fx := servicetest.NewShamirDatabaseOwnedBy(t, "acme", "vault", 2, 2)
	rt := newDatabaseClientAs(t, fx.Service, databaseAdmin(tenantid.System))
	client, err := transport.WithTenantDatabase(rt, tenantid.System)
	if err != nil {
		t.Fatal(err)
	}
	info, err := client.CreateDatabase(t.Context(), transport.CreateDatabaseRequest{Name: "orders", Backend: "memory"})
	if err != nil {
		t.Fatalf("CreateDatabase: %v", err)
	}
	if info.Name != "orders" || info.TenantID != "" {
		t.Errorf("created %q of tenant %q, want orders with the empty owner of the system tenant", info.Name, info.TenantID)
	}
	if got, err := client.GetDatabase(t.Context(), "orders"); err != nil {
		t.Errorf("GetDatabase: %v", err)
	} else if got.Name != "orders" {
		t.Errorf("GetDatabase returned %q, want orders", got.Name)
	}
	dbs, err := client.ListDatabases(t.Context())
	if err != nil {
		t.Fatalf("ListDatabases: %v", err)
	}
	if len(dbs) != 1 || dbs[0].Name != "orders" {
		t.Errorf("ListDatabases = %+v, want orders alone", dbs)
	}
	if _, err := client.GetDatabase(t.Context(), "vault"); err == nil {
		t.Error("GetDatabase returned acme's database to the system tenant")
	}
	if err := client.DropDatabase(t.Context(), "vault"); err == nil {
		t.Error("DropDatabase dropped acme's database for the system tenant")
	}
	if err := client.DropDatabase(t.Context(), "orders"); err != nil {
		t.Fatalf("DropDatabase: %v", err)
	}
	var notFound *transport.DatabaseNotFoundError
	if _, err := client.GetDatabase(t.Context(), "orders"); !errors.As(err, &notFound) {
		t.Errorf("GetDatabase after the drop = %v, want *transport.DatabaseNotFoundError", err)
	}
}

// TestDatabaseNamedList_OverREST: GET /v1/databases/list is the listing, and
// the client still finds a database named list, says so when there is none, and
// reaches another tenant's as little as any other name.
func TestDatabaseNamedList_OverREST(t *testing.T) {
	for _, tenantID := range []string{tenantid.System, "acme"} {
		t.Run(tenantID, func(t *testing.T) {
			fx := servicetest.NewShamirDatabaseOwnedBy(t, "acme", "vault", 2, 2)
			if _, err := fx.Service.CreateForTenant(tenant.WithTenantID(t.Context(), "globex"),
				database.DatabaseConfig{Name: "list", Backend: database.BackendMemory}); err != nil {
				t.Fatal(err)
			}
			rt := newDatabaseClientAs(t, fx.Service, databaseAdmin(tenantID))
			client, err := transport.WithTenantDatabase(rt, tenantID)
			if err != nil {
				t.Fatal(err)
			}
			assertNoneNamedList := func(when string) {
				t.Helper()
				_, plainErr := rt.GetDatabase(t.Context(), "list")
				_, getErr := client.GetDatabase(t.Context(), "list")
				dropErr := client.DropDatabase(t.Context(), "list")
				for op, err := range map[string]error{"Transport.GetDatabase": plainErr, "GetDatabase": getErr, "DropDatabase": dropErr} {
					var notFound *transport.DatabaseNotFoundError
					if !errors.As(err, &notFound) || notFound.Name != "list" {
						t.Errorf("%s %s = %v, want *transport.DatabaseNotFoundError naming list", op, when, err)
					}
				}
			}
			assertNoneNamedList("before the create")

			if _, err := client.CreateDatabase(t.Context(), transport.CreateDatabaseRequest{Name: "list", Backend: "memory"}); err != nil {
				t.Fatalf("CreateDatabase: %v", err)
			}
			info, err := client.GetDatabase(t.Context(), "list")
			if err != nil {
				t.Fatalf("GetDatabase: %v", err)
			}
			if info.Name != "list" || info.Backend != "memory" || info.CompactionUnavailable {
				t.Errorf("GetDatabase = %+v, want the memory database list with its compaction policy known", info)
			}
			if err := client.DropDatabase(t.Context(), "list"); err != nil {
				t.Fatalf("DropDatabase: %v", err)
			}
			assertNoneNamedList("after the drop")
			if _, err := fx.Service.GetForTenant(tenant.WithTenantID(t.Context(), "globex"), "list"); err != nil {
				t.Errorf("globex's database: %v", err)
			}
		})
	}
}

// createDatabaseAs creates a database of tenantID named name over backend.
func createDatabaseAs(t *testing.T, svc service.DatabaseServicer, tenantID, name string, backend database.BackendType) {
	t.Helper()
	if _, err := svc.CreateForTenant(tenant.WithTenantID(t.Context(), tenantID),
		database.DatabaseConfig{Name: name, Backend: backend}); err != nil {
		t.Fatalf("create %s: %v", name, err)
	}
}

// TestDatabaseNamedList_ReadPermission: a database named list takes the
// permission of every single-database read, databases:read, and that one alone.
func TestDatabaseNamedList_ReadPermission(t *testing.T) {
	for _, tc := range []struct {
		held    permission.Permission
		allowed bool
	}{
		{permission.DatabasesRead, true},
		{permission.DatabasesList, false},
	} {
		t.Run(string(tc.held), func(t *testing.T) {
			fx := servicetest.NewShamirDatabaseOwnedBy(t, "acme", "vault", 2, 2)
			for _, name := range []string{"list", "orders"} {
				createDatabaseAs(t, fx.Service, "acme", name, database.BackendMemory)
			}
			rt := newDatabaseClientAs(t, fx.Service, &auth.Identity{
				Subject: "caller", TenantID: "acme", ScopePermissions: []string{string(tc.held)},
			})
			for _, name := range []string{"list", "orders"} {
				info, err := rt.GetDatabase(t.Context(), name)
				if tc.allowed {
					if err != nil || info.Name != name || info.TenantID != "acme" {
						t.Errorf("GetDatabase(%s) = %+v, %v; want acme's database", name, info, err)
					}
					continue
				}
				var reqErr *transport.RequestError
				if !errors.As(err, &reqErr) || reqErr.StatusCode != http.StatusForbidden {
					t.Errorf("GetDatabase(%s) = %+v, %v; want a refusal with status 403", name, info, err)
				}
			}
		})
	}
}

// TestDatabaseNamedList_CompactionPolicy: the read of a database named list
// reports the compaction policy the database has.
func TestDatabaseNamedList_CompactionPolicy(t *testing.T) {
	mgr := databasetest.NewManager(slog.New(slog.DiscardHandler), t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })
	svc := servicetest.NewDatabaseService(t, mgr)
	createDatabaseAs(t, svc, "acme", "list", database.BackendMemory)
	if _, err := svc.UpdateCompactionForTenant(tenant.WithTenantID(t.Context(), "acme"), "list",
		&compaction.Policy{Mode: compaction.Revision, RetainRevisions: 7}); err != nil {
		t.Fatalf("UpdateCompactionForTenant: %v", err)
	}
	info, err := newDatabaseClientAs(t, svc, databaseAdmin("acme")).GetDatabase(t.Context(), "list")
	if err != nil {
		t.Fatalf("GetDatabase: %v", err)
	}
	want := transport.DatabaseCompactionConfig{Mode: "revision", RetainRevisions: 7}
	if info.CompactionUnavailable || info.Compaction == nil || *info.Compaction != want {
		t.Errorf("Compaction = %+v (unavailable %v), want %+v", info.Compaction, info.CompactionUnavailable, want)
	}
}

// TestDatabaseNamedList_DoesNotOpen: a database named list whose store does
// not open is answered with the server's error, as one of any other name is,
// and not as a missing database.
func TestDatabaseNamedList_DoesNotOpen(t *testing.T) {
	logger, dir := slog.New(slog.DiscardHandler), t.TempDir()
	holder := databasetest.NewManager(logger, dir)
	t.Cleanup(func() { _ = holder.Close() })
	for _, name := range []string{"list", "orders"} {
		createDatabaseAs(t, service.NewDatabaseService(holder), "acme", name, database.BackendPebble)
	}
	// holder keeps both stores locked, so a second manager over the same
	// records and the same directory opens neither.
	second := databasetest.NewManager(logger, dir)
	t.Cleanup(func() { _ = second.Close() })
	rt := newDatabaseClientAs(t, service.NewDatabaseService(second), databaseAdmin("acme"))
	for _, name := range []string{"list", "orders"} {
		info, err := rt.GetDatabase(t.Context(), name)
		var reqErr *transport.RequestError
		if !errors.As(err, &reqErr) || reqErr.StatusCode != http.StatusInternalServerError {
			t.Errorf("GetDatabase(%s) = %+v, %v; want the server's error with status 500", name, info, err)
		}
	}
}

// TestCreateDatabase_ForeignTenantIDAsEmbedded: a create request that names a
// tenant other than the caller's gets the same answer over REST as over the
// embedded transport: the named tenant is discarded and the database is the
// caller's own.
func TestCreateDatabase_ForeignTenantIDAsEmbedded(t *testing.T) {
	for _, tc := range []struct{ caller, named string }{
		{"acme", "globex"},
		{"acme", tenantid.System},
		{tenantid.System, "acme"},
	} {
		t.Run(tc.caller+" names "+tc.named, func(t *testing.T) {
			fx := servicetest.NewShamirDatabaseOwnedBy(t, "acme", "vault", 2, 2)
			id := databaseAdmin(tc.caller)
			emb, err := embedded.New(service.NewBackendKVService(database.NewStandaloneBackend(memory.NewStorage())), roundTripAdminStub{}, embedded.WithDatabaseService(fx.Service))
			if err != nil {
				t.Fatal(err)
			}
			owners := map[string]string{}
			for name, c := range map[string]struct {
				ctx    context.Context
				client transport.DatabaseClient
			}{
				"embedded": {tenant.WithTenantID(auth.WithIdentity(t.Context(), id), tc.caller), emb},
				"rest":     {t.Context(), newDatabaseClientAs(t, fx.Service, id)},
			} {
				info, err := c.client.CreateDatabase(c.ctx, transport.CreateDatabaseRequest{
					TenantID: tc.named, Name: "db-" + name, Backend: "memory",
				})
				if err != nil {
					t.Fatalf("%s: CreateDatabase naming tenant %s: %v", name, tc.named, err)
				}
				stored, err := fx.Service.Get("db-" + name)
				if err != nil {
					t.Fatalf("%s: Get: %v", name, err)
				}
				if !database.OwnedBy(stored.TenantID, tc.caller) {
					t.Errorf("%s: the database is owned by %q, want the caller's tenant %s", name, stored.TenantID, tc.caller)
				}
				owners[name] = info.TenantID
			}
			if owners["rest"] != owners["embedded"] {
				t.Errorf("REST reports owner %q, embedded %q; want the same answer", owners["rest"], owners["embedded"])
			}
		})
	}
}

// TestCreateDatabase_RefusesFieldsRESTCannotCarry: the REST create request has
// no mode and no connection, so the client refuses a request that sets one,
// naming the field, and sends nothing.
func TestCreateDatabase_RefusesFieldsRESTCannotCarry(t *testing.T) {
	sent := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/databases" {
			sent++
		}
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	}))
	defer srv.Close()
	rt := newTestTransport(t, srv.URL)
	defer rt.Close()

	for field, req := range map[string]transport.CreateDatabaseRequest{
		"mode":       {Name: "orders", Mode: "remote"},
		"connection": {Name: "orders", Connection: &transport.DatabaseConnectionConfig{Transport: "tcp", Address: "db.example.com:63003"}},
	} {
		_, err := rt.CreateDatabase(t.Context(), req)
		var refused *transport.ConfigError
		if !errors.As(err, &refused) || refused.Field != field {
			t.Errorf("CreateDatabase with %s = %v, want *transport.ConfigError naming %s", field, err, field)
		}
	}
	if sent != 0 {
		t.Errorf("the client sent %d refused create requests, want none", sent)
	}
}

// TestCreateDatabase_PassphraseOverHTTPNamesTLSFirst: a create over plain HTTP
// that carries a barrier passphrase is refused with the typed TLS error, also
// when it sets a field the REST request does not carry, and sends nothing.
func TestCreateDatabase_PassphraseOverHTTPNamesTLSFirst(t *testing.T) {
	sent := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/databases" {
			sent++
		}
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	}))
	defer srv.Close()
	rt := newTestTransport(t, srv.URL)
	defer rt.Close()

	for name, req := range map[string]transport.CreateDatabaseRequest{
		"mode":       {Name: "orders", Mode: "remote"},
		"connection": {Name: "orders", Connection: &transport.DatabaseConnectionConfig{Transport: "tcp", Address: "db.example.com:63003"}},
	} {
		req.Barrier = &transport.DatabaseBarrierConfig{Enabled: true, Mode: "passphrase", Secret: "correct horse battery"}
		_, err := rt.CreateDatabase(t.Context(), req)
		var tlsErr *transport.BarrierSecretRequiresTLSError
		if !errors.As(err, &tlsErr) || tlsErr.Kind != transport.BarrierSecretPassphrase {
			t.Errorf("CreateDatabase with a passphrase and %s = %v, want *transport.BarrierSecretRequiresTLSError for the passphrase", name, err)
		}
	}
	if sent != 0 {
		t.Errorf("the client sent %d refused create requests, want none", sent)
	}
}
