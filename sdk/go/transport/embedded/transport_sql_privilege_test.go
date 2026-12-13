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

package embedded

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	sqlquery "github.com/jeremyhahn/go-qrdb/pkg/sql/query"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// recordingPrivileges is a privilege catalog for a database that has none
// yet: it resolves every grantee as unarmed and records each mutation.
type recordingPrivileges struct {
	service.PrivilegeServicer
	mu     sync.Mutex
	grants []*service.GrantPrivilegesRequest
}

func (r *recordingPrivileges) Resolve(_ context.Context, req *service.ResolvePrivilegesRequest) (*service.PrivilegeResolution, error) {
	return &service.PrivilegeResolution{Database: req.Database, Grantee: req.Grantee}, nil
}

func (r *recordingPrivileges) Grant(_ context.Context, req *service.GrantPrivilegesRequest) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.grants = append(r.grants, req)
	return nil
}

func (r *recordingPrivileges) granted() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.grants)
}

// privilegeScopeRegistry serves one recordingPrivileges catalog beside the
// sqlScopeRegistry's stores.
type privilegeScopeRegistry struct {
	sqlScopeRegistry
	priv *recordingPrivileges
}

func (r privilegeScopeRegistry) PrivilegeService(string, string) (service.PrivilegeServicer, error) {
	return r.priv, nil
}

// adminOnlyAuthorizer admits every permission to every caller except the
// privilege-administration permission, which only "admin" holds.
type adminOnlyAuthorizer struct{}

func (adminOnlyAuthorizer) Authorize(_ context.Context, identity *auth.Identity, resource, action string) error {
	if resource+":"+action == string(sqlquery.PrivilegeAdministrationPermission) && identity.Subject != "admin" {
		return auth.ErrUnauthorized
	}
	return nil
}

// Embedded SQL's Query is authorized as a read, so with RBAC installed a
// caller who may only read cannot make a database's first privilege
// mutation through it: the transport's AuthMiddleware is asked for
// databases:update before the catalog is touched. A caller holding it can.
func TestEmbeddedSQL_FirstGrantNeedsPrivilegeAdministration(t *testing.T) {
	ledger := tenantid.System + "/ledger"
	priv := &recordingPrivileges{}
	tr := newSQLScopeTransport(t, newMockKVService(), sqlScopeRegistry{newScopeRegistry(ledger)})
	tr.registry = privilegeScopeRegistry{sqlScopeRegistry: sqlScopeRegistry{newScopeRegistry(ledger)}, priv: priv}
	tr.authMW = authmw.New(adminOnlyAuthorizer{})

	as := func(subject string) context.Context {
		return auth.WithIdentity(context.Background(), &auth.Identity{Subject: subject, TenantID: tenantid.System})
	}
	const grant = "GRANT SELECT ON ledger.* TO 'bob'@'%'"

	if _, err := tr.Query(as("reader"), "ledger", grant); !errors.Is(err, auth.ErrUnauthorized) {
		t.Fatalf("reader's first GRANT = %v, want auth.ErrUnauthorized", err)
	}
	if n := priv.granted(); n != 0 {
		t.Fatalf("a refused first GRANT reached the catalog %d time(s)", n)
	}

	if _, err := tr.Query(as("admin"), "ledger", grant); err != nil {
		t.Fatalf("admin's first GRANT: %v", err)
	}
	if n := priv.granted(); n != 1 {
		t.Fatalf("admin's GRANT reached the catalog %d time(s), want 1", n)
	}
}

// Without an AuthMiddleware (RBAC disabled) the embedded SQL service leaves
// GRANT to the privilege catalog, as every other embedded operation is
// unchecked then.
func TestEmbeddedSQL_GrantWithoutRBAC(t *testing.T) {
	ledger := tenantid.System + "/ledger"
	priv := &recordingPrivileges{}
	tr := newSQLScopeTransport(t, newMockKVService(), sqlScopeRegistry{newScopeRegistry(ledger)})
	tr.registry = privilegeScopeRegistry{sqlScopeRegistry: sqlScopeRegistry{newScopeRegistry(ledger)}, priv: priv}

	if _, err := tr.Query(context.Background(), "ledger", "GRANT SELECT ON ledger.* TO 'bob'@'%'"); err != nil {
		t.Fatalf("GRANT without RBAC: %v", err)
	}
	if n := priv.granted(); n != 1 {
		t.Fatalf("GRANT reached the catalog %d time(s), want 1", n)
	}
}
