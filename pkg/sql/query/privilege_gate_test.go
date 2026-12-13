//go:build qrdb_sql

// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package query

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/sql/internal/sqltest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// rbacAuthorizer grants the permissions in held and refuses every other,
// recording each permission it was asked for.
type rbacAuthorizer struct {
	held  map[permission.Permission]bool
	asked []permission.Permission
}

var errRBACDenied = errors.New("rbac: permission denied")

func (a *rbacAuthorizer) AuthorizeTenant(_ context.Context, _ string, perm permission.Permission) error {
	a.asked = append(a.asked, perm)
	if a.held[perm] {
		return nil
	}
	return errRBACDenied
}

// latched reports whether testdb has a privilege catalog.
func latched(t *testing.T, h *sqltest.Harness) bool {
	t.Helper()
	res, err := h.PrivSvc.Resolve(context.Background(), &service.ResolvePrivilegesRequest{Database: "testdb", Grantee: "alice@%"})
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	return res.Latched
}

const firstGrant = "GRANT GRANT OPTION ON testdb.* TO 'alice'@'%'"

// TestExecute_ReadOnly_PrivilegeMutationNeedsDatabasesUpdate: the read-only
// query path is authorized for kv:range. A caller holding only that may not
// make the first grant on a database with no catalog -- which would arm
// default-deny and hand itself GRANT OPTION.
func TestExecute_ReadOnly_PrivilegeMutationNeedsDatabasesUpdate(t *testing.T) {
	h := sqltest.NewHarness()
	reader := &rbacAuthorizer{held: map[permission.Permission]bool{permission.KVRange: true}}
	svc := NewService(newMockKV(), &mockDB{getFn: ownedKV("acme")},
		WithRegistry(h.Registry), WithReadOnly(), WithPrivilegeAuthorizer(reader))

	_, err := svc.Execute(authedContext("acme"), "testdb", firstGrant)
	if !errors.Is(err, errRBACDenied) {
		t.Fatalf("a kv:range-only caller's first GRANT: got %v, want the RBAC refusal", err)
	}
	if len(reader.asked) != 1 || reader.asked[0] != permission.DatabasesUpdate {
		t.Fatalf("asked for %v, want [%s]", reader.asked, permission.DatabasesUpdate)
	}
	if latched(t, h) {
		t.Fatal("a refused first GRANT must not arm the catalog")
	}

	// SELECT and SHOW GRANTS stay open to the reader.
	if _, err := svc.Execute(authedContext("acme"), "testdb", "SHOW GRANTS FOR 'alice'@'%'"); err != nil {
		t.Fatalf("SHOW GRANTS for a reader: %v", err)
	}

	admin := &rbacAuthorizer{held: map[permission.Permission]bool{permission.DatabasesUpdate: true}}
	svc = NewService(newMockKV(), &mockDB{getFn: ownedKV("acme")},
		WithRegistry(h.Registry), WithReadOnly(), WithPrivilegeAuthorizer(admin))
	if _, err := svc.Execute(authedContext("acme"), "testdb", firstGrant); err != nil {
		t.Fatalf("a databases:update caller's first GRANT: %v", err)
	}
	if !latched(t, h) {
		t.Fatal("the authorized first GRANT arms the catalog")
	}
}

// TestExecute_ReadOnly_ArmedDatabaseKeepsTheGrantOptionContract: once a
// database has a privilege catalog, a caller administers it with its SQL
// GRANT OPTION alone, as before the gate existed: a kv:range caller holding
// database-wide GRANT OPTION grants without being asked for databases:update,
// and one without it is refused by the catalog.
func TestExecute_ReadOnly_ArmedDatabaseKeepsTheGrantOptionContract(t *testing.T) {
	h := sqltest.NewHarness()
	bg := context.Background()
	if err := h.PrivSvc.Grant(bg, &service.GrantPrivilegesRequest{
		Database: "testdb", Grantee: "alice@%",
		Grants: []service.PrivilegeGrant{{Privileges: service.PrivilegeGrantOption}},
	}); err != nil {
		t.Fatalf("arm: %v", err)
	}

	reader := &rbacAuthorizer{held: map[permission.Permission]bool{permission.KVRange: true}}
	svc := NewService(newMockKV(), &mockDB{getFn: ownedKV("acme")},
		WithRegistry(h.Registry), WithReadOnly(), WithPrivilegeAuthorizer(reader))
	if _, err := svc.Execute(authedContext("acme"), "testdb", "GRANT SELECT ON testdb.* TO 'bob'@'%'"); err != nil {
		t.Fatalf("GRANT by a kv:range caller holding GRANT OPTION: %v", err)
	}
	if len(reader.asked) != 0 {
		t.Fatalf("asked RBAC for %v on an armed database, want nothing", reader.asked)
	}
	set, err := h.PrivSvc.Privileges(bg, "testdb", "bob@%")
	if err != nil {
		t.Fatalf("privileges: %v", err)
	}
	if !set.OnDatabase.Has(service.PrivilegeSelect) {
		t.Fatal("the grant must land for bob")
	}

	if _, err := svc.Execute(authedContext("acme"), "testdb", "REVOKE SELECT ON testdb.* FROM 'bob'@'%'"); err != nil {
		t.Fatalf("REVOKE by a kv:range caller holding GRANT OPTION: %v", err)
	}

	// Without GRANT OPTION the catalog refuses, and RBAC is still not asked.
	if err := h.PrivSvc.Revoke(bg, &service.RevokePrivilegesRequest{
		Database: "testdb", Grantee: "alice@%",
		Revokes: []service.PrivilegeGrant{{Privileges: service.PrivilegeGrantOption}},
	}); err != nil {
		t.Fatalf("revoke alice: %v", err)
	}
	_, err = svc.Execute(authedContext("acme"), "testdb", "GRANT SELECT ON testdb.* TO 'bob'@'%'")
	if err == nil || !strings.Contains(err.Error(), "Access denied") {
		t.Fatalf("GRANT without GRANT OPTION: got %v, want the catalog's access denial", err)
	}
	if len(reader.asked) != 0 {
		t.Fatalf("asked RBAC for %v on an armed database, want nothing", reader.asked)
	}
}

// TestExecute_ReadOnly_PrivilegeMutationWithoutAuthorizer: a read-only
// service that cannot check RBAC refuses a tenant's GRANT outright.
func TestExecute_ReadOnly_PrivilegeMutationWithoutAuthorizer(t *testing.T) {
	h := sqltest.NewHarness()
	svc := NewService(newMockKV(), &mockDB{getFn: ownedKV("acme")}, WithRegistry(h.Registry), WithReadOnly())

	_, err := svc.Execute(authedContext("acme"), "testdb", firstGrant)
	var unavailable *PrivilegeAdministrationUnavailableError
	if !errors.As(err, &unavailable) {
		t.Fatalf("got %T %v, want *PrivilegeAdministrationUnavailableError", err, err)
	}
	if unavailable.TenantID != "acme" {
		t.Fatalf("refusal names tenant %q, want acme", unavailable.TenantID)
	}
	if msg := err.Error(); !strings.Contains(msg, "acme") || !strings.Contains(msg, string(PrivilegeAdministrationPermission)) {
		t.Fatalf("refusal %q must name the tenant and %s", msg, PrivilegeAdministrationPermission)
	}
	if latched(t, h) {
		t.Fatal("a refused first GRANT must not arm the catalog")
	}
}

// Without an authorizer only the system tenant may administer privileges:
// it holds every permission structurally, and every other tenant is refused.
func TestPrivilegeGate_WithoutAuthorizerAdmitsOnlyTheSystemTenant(t *testing.T) {
	svc := &sqlService{}
	for _, id := range []string{tenantid.System, ""} {
		if err := svc.privilegeGate(id)(context.Background()); err != nil {
			t.Fatalf("system tenant %q refused: %v", id, err)
		}
	}
	var unavailable *PrivilegeAdministrationUnavailableError
	if err := svc.privilegeGate("acme")(context.Background()); !errors.As(err, &unavailable) {
		t.Fatalf("got %T %v, want *PrivilegeAdministrationUnavailableError", err, err)
	}
}

// listedIndexes is an index service that lists fixed index names.
type listedIndexes struct {
	service.IndexServicer
	names []string
}

func (l *listedIndexes) ListIndexes(context.Context) ([]string, error) { return l.names, nil }

// TestExecute_ReadOnly_ShowIndexListsTheKVTablesIndexes: the read-only query
// service resolves the index service of the request's tenant and database,
// so SHOW INDEX on the KV table names the secondary indexes that exist.
func TestExecute_ReadOnly_ShowIndexListsTheKVTablesIndexes(t *testing.T) {
	h := sqltest.NewHarness()
	var scopes []string
	h.Registry.(*sqltest.FakeRegistry).IndexServiceFn = func(tenantID, db string) (service.IndexServicer, error) {
		scopes = append(scopes, tenantID+"/"+db)
		return &listedIndexes{names: []string{"Email"}}, nil
	}
	reader := &rbacAuthorizer{held: map[permission.Permission]bool{permission.KVRange: true}}
	svc := NewService(newMockKV(), &mockDB{getFn: ownedKV("acme")},
		WithRegistry(h.Registry), WithReadOnly(), WithPrivilegeAuthorizer(reader))

	res, err := svc.Execute(authedContext("acme"), "testdb", "SHOW INDEX FROM kv")
	if err != nil {
		t.Fatalf("SHOW INDEX FROM kv: %v", err)
	}
	if len(res.Rows) != 1 || res.Rows[0]["Expression"] != "kv.Email" {
		t.Fatalf("SHOW INDEX FROM kv rows = %v, want the Email index", res.Rows)
	}
	if len(scopes) == 0 || scopes[0] != "acme/testdb" {
		t.Fatalf("index service resolved for %v, want acme/testdb", scopes)
	}
}
