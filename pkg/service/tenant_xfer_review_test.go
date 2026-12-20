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

package service

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// sharedSQLViews are fake data-plane views that, as the server's registry
// does with a SQL surface, serve the default SQL database "qrdb" to every
// tenant without a catalog record.
type sharedSQLViews struct {
	*fakeDatabaseViews
}

func (sharedSQLViews) SharedDatabaseNames() []string { return []string{"qrdb"} }

// Delete writes a tombstone version of key, as the store's delete does.
func (f *fakeDatabaseView) Delete(_ context.Context, key string) error {
	f.views.mu.Lock()
	defer f.views.mu.Unlock()
	f.views.rev++
	k := f.prefix + key
	f.views.stores[f.store][k] = append(f.views.stores[f.store][k], fakeVersion{rev: f.views.rev, deleted: true})
	return nil
}

// TestTenantTransferStore_SharedSQLDefaultDatabaseRoundTrip: a table a
// MySQL or PostgreSQL client creates through its default connection lands
// in the shared default SQL database, which the tenant owns no catalog
// record of. The export carries it, and the import writes it back without
// creating a record.
func TestTenantTransferStore_SharedSQLDefaultDatabaseRoundTrip(t *testing.T) {
	ctx := context.Background()
	srcViews := sharedSQLViews{newFakeDatabaseViews()}
	sqlRows := map[string]string{"t/users/1": "ada", "t/users/2": "grace"}
	orders := map[string]string{"o/1": "widget"}
	putThroughView(t, srcViews.fakeDatabaseViews, "acme", "qrdb", sqlRows)
	putThroughView(t, srcViews.fakeDatabaseViews, "acme", "orders", orders)
	exported, err := exportAcmeViews(t, srcViews, "orders")
	if err != nil {
		t.Fatalf("ExportTenantBundle: %v", err)
	}
	if got := exported.Databases; len(got) != 2 || got[0] != "orders" || got[1] != "qrdb" {
		t.Fatalf("exported databases = %v, want [orders qrdb]", got)
	}

	dstViews := sharedSQLViews{newFakeDatabaseViews()}
	dstMgr := newTransferManager(t)
	dstTenants := undoingTransferTenants{newFakeTransferTenants()}
	importer := newTenantExportService(t)
	provisioned := &recordingProvisioner{mgr: dstMgr}
	dstStore := NewTenantTransferStore(dstMgr, dstTenants, fakeTransferOnboarding(dstTenants),
		WithTenantDatabaseProvisioner(func() TenantDatabaseProvisioner { return provisioned }))
	dstStore.SetDatabaseViews(dstViews)
	SetTenantTransferStore(importer, dstStore, dstStore)
	if _, err := importer.ImportTenantBundle(ctx, ImportTenantOptions{Bundle: exported.Bundle, Isolation: tenant.IsolationPrefix, FirstAdmin: &OnboardTenantRequest{AdminUsername: "admin"}}); err != nil {
		t.Fatalf("ImportTenantBundle: %v", err)
	}
	if got := readThroughView(t, dstViews.fakeDatabaseViews, "acme", "qrdb"); !equalStringMaps(got, sqlRows) {
		t.Fatalf("qrdb = %v, want %v", got, sqlRows)
	}
	if got := provisioned.created; len(got) != 1 || got[0] != "orders" {
		t.Fatalf("databases created = %v, want [orders]", got)
	}

	// A destination that serves no shared SQL database refuses the
	// snapshot rather than inventing a record for it.
	plain := NewTenantTransferStore(newTransferManager(t), dstTenants)
	plain.SetDatabaseViews(newFakeDatabaseViews())
	snap, err := encodeTenantDatabaseSnapshot(tenantDatabaseSnapshotConfig{ImplicitDefault: true}, []tenantDatabasePair{{Key: []byte("k"), Value: []byte("v")}})
	if err != nil {
		t.Fatal(err)
	}
	if err := plain.RestoreTenantDatabase(ctx, "acme", "qrdb", snap); err == nil {
		t.Fatal("RestoreTenantDatabase of an implicit qrdb on a node that serves none succeeded")
	}
}

// TestTenantTransferStore_DropImportedClearsImplicitDatabases: a failed
// import deletes what it restored into an implicit database, which has no
// record to drop, so nothing of the tenant is left behind.
func TestTenantTransferStore_DropImportedClearsImplicitDatabases(t *testing.T) {
	views := sharedSQLViews{newFakeDatabaseViews()}
	putThroughView(t, views.fakeDatabaseViews, "acme", "qrdb", map[string]string{"a": "1"})
	putThroughView(t, views.fakeDatabaseViews, "acme", "", map[string]string{"b": "2"})
	store := NewTenantTransferStore(newTransferManager(t), newFakeTransferTenants())
	store.SetDatabaseViews(views)
	if err := store.DropImportedDatabases(context.Background(), "acme", []string{"qrdb", tenant.DefaultDatabase}); err != nil {
		t.Fatalf("DropImportedDatabases: %v", err)
	}
	for _, db := range []string{"qrdb", ""} {
		if got := readThroughView(t, views.fakeDatabaseViews, "acme", db); len(got) != 0 {
			t.Fatalf("database %q holds %v after the drop", db, got)
		}
	}
}
