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


package server

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TestRESTRegistry_SharedDatabaseNames: the registry names the default SQL
// database it serves every tenant, so a tenant export reads it; without a
// SQL surface it names none.
func TestRESTRegistry_SharedDatabaseNames(t *testing.T) {
	r := &restServiceRegistry{}
	if got := sharedNames(t, r); len(got) != 0 {
		t.Fatalf("SharedDatabaseNames without SQL = %v, want none", got)
	}
	WithSharedSQLDefaultDatabase("qrdb")(r)
	if got := sharedNames(t, r); len(got) != 1 || got[0] != "qrdb" {
		t.Fatalf("SharedDatabaseNames = %v, want [qrdb]", got)
	}
}

// TestRESTRegistry_SharedDatabaseNamesIncludesRegistered: a database the node
// pre-registers is one implicitDatabase lets every tenant write without a
// catalogue entry, so the export must name it too. The registered default
// ("default") writes under its own namespace, apart from the one an empty
// name writes (tenant.DefaultDatabase, which the export names itself), so it
// is named; the SQL default is named once.
func TestRESTRegistry_SharedDatabaseNamesIncludesRegistered(t *testing.T) {
	reg := NewDatabaseServiceRegistry("default")
	reg.Register("default", &DatabaseServices{Name: "default"})
	reg.Register("metrics", &DatabaseServices{Name: "metrics"})
	reg.Register("audit", &DatabaseServices{Name: "audit"})
	reg.Register("qrdb", &DatabaseServices{Name: "qrdb"})
	r := &restServiceRegistry{dbReg: reg}
	WithSharedSQLDefaultDatabase("qrdb")(r)
	got := sharedNames(t, r)
	want := []string{"qrdb", "audit", "default", "metrics"}
	if len(got) != len(want) {
		t.Fatalf("SharedDatabaseNames = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("SharedDatabaseNames = %v, want %v", got, want)
		}
	}
	for _, name := range got {
		if !r.implicitDatabase(name) {
			t.Fatalf("SharedDatabaseNames named %q, which implicitDatabase refuses", name)
		}
	}
}

// sharedNames is r.SharedDatabaseNames for tenant acme, failing t on error.
func sharedNames(t *testing.T, r *restServiceRegistry) []string {
	t.Helper()
	got, err := r.SharedDatabaseNames(context.Background(), "acme")
	if err != nil {
		t.Fatalf("SharedDatabaseNames: %v", err)
	}
	return got
}

// ownerCatalog holds the catalog records of one tenant's databases; err is
// the answer of a catalog that cannot be read.
type ownerCatalog struct {
	tenantID string
	owned    []string
	err      error
}

func (c ownerCatalog) DatabaseExists(tenantID, name string) (bool, error) {
	if c.err != nil {
		return false, c.err
	}
	return tenantID == c.tenantID && slices.Contains(c.owned, name), nil
}

// TestRESTRegistry_SharedDatabaseNamesCatalogUnreadable: a catalog that
// cannot say whether a volume tenant holds a database fails the listing, so
// an export never leaves the database out of a bundle it calls complete.
func TestRESTRegistry_SharedDatabaseNamesCatalogUnreadable(t *testing.T) {
	unreadable := errors.New("catalog unreadable")
	reg := NewDatabaseServiceRegistry("default")
	reg.Register("metrics", &DatabaseServices{Name: "metrics"})
	r := &restServiceRegistry{dbReg: reg}
	WithDatabaseCatalog(ownerCatalog{tenantID: "acme", err: unreadable})(r)
	WithTenantServicer(&isolationTenantServicer{isolation: tenant.IsolationVolume})(r)
	if got, err := r.SharedDatabaseNames(context.Background(), "acme"); !errors.Is(err, unreadable) {
		t.Fatalf("SharedDatabaseNames = %v, %v, want the catalog's error", got, err)
	}
}

// TestRESTRegistry_SharedDatabaseNamesVolumeTenant: a volume-isolated
// tenant resolves a named database through the catalog (resolve:
// databaseExists), so a database the node pre-registers is not one of its
// implicit databases unless the tenant holds its record. Naming it anyway
// made the export probe a database the tenant's own resolution refuses, and
// that database-not-found aborted the whole export.
func TestRESTRegistry_SharedDatabaseNamesVolumeTenant(t *testing.T) {
	reg := NewDatabaseServiceRegistry("default")
	reg.Register("default", &DatabaseServices{Name: "default"})
	reg.Register("metrics", &DatabaseServices{Name: "metrics"})
	reg.Register("audit", &DatabaseServices{Name: "audit"})
	r := &restServiceRegistry{dbReg: reg}
	WithSharedSQLDefaultDatabase("qrdb")(r)
	WithDatabaseCatalog(ownerCatalog{tenantID: "acme", owned: []string{"audit"}})(r)
	WithTenantServicer(&isolationTenantServicer{isolation: tenant.IsolationVolume})(r)
	got := sharedNames(t, r)
	want := []string{"qrdb", "audit", "default"}
	if !slices.Equal(got, want) {
		t.Fatalf("SharedDatabaseNames for a volume tenant = %v, want %v", got, want)
	}
	for _, name := range got {
		if exists, err := r.databaseExists("acme", name); err != nil || !exists {
			t.Fatalf("SharedDatabaseNames named %q, which the volume tenant's resolution refuses: exists=%v err=%v", name, exists, err)
		}
	}

	// The same registry serves a barrier tenant every registered name.
	WithTenantServicer(&isolationTenantServicer{isolation: tenant.IsolationBarrier})(r)
	if got, want := sharedNames(t, r), []string{"qrdb", "audit", "default", "metrics"}; !slices.Equal(got, want) {
		t.Fatalf("SharedDatabaseNames for a barrier tenant = %v, want %v", got, want)
	}
}
