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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/sql/internal/sqltest"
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
// default-deny and hand itself GRANT OPTION -- nor any later one.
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
	if latched(t, h) {
		t.Fatal("a refused first GRANT must not arm the catalog")
	}
}
