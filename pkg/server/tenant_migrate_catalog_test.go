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

package server

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// homeCatalogHomes keeps one isolated tenant's catalog in its admitted home
// store (tenant.LocalHomes), as a standalone node does.
type homeCatalogHomes struct {
	homes    *tenant.LocalHomes
	tenantID string
}

func (h homeCatalogHomes) Resolve(ctx context.Context, tenantID string) (kvstore.KVStore, error) {
	return h.homes.HomeStore(ctx, tenantID)
}

func (h homeCatalogHomes) InHome(_ context.Context, tenantID string) (bool, error) {
	return tenantID == h.tenantID, nil
}

func (h homeCatalogHomes) TenantIDs(context.Context) ([]string, error) {
	return []string{h.tenantID}, nil
}

// listedBindings is a backend factory whose record bindings note every
// database record the migration lists; it materializes none.
type listedBindings struct {
	mu     sync.Mutex
	listed []string
}

func (f *listedBindings) Create(database.DatabaseConfig, string) (database.Backend, error) {
	return nil, errors.New("listedBindings creates no backend")
}

func (f *listedBindings) Close() error { return nil }

func (f *listedBindings) RecordBinding(cfg database.DatabaseConfig) (*database.Binding, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listed = append(f.listed, cfg.TenantID+"/"+cfg.Name)
	return nil, nil
}

// TestTenantHostRegistry_MigrateEncryption_ListsCatalogUnderItsFence pins
// that the migration lists the tenant's databases from the catalog in its
// home store after its fence is set: the read passes the migration's own
// fence, while any other home-store operation is still refused.
func TestTenantHostRegistry_MigrateEncryption_ListsCatalogUnderItsFence(t *testing.T) {
	ctx := context.Background()
	_, hostReg, homes, _ := admittedHomesFixture(t)

	catalog, err := database.NewKVCatalog(kvstore.NewMemoryKVStore(), homeCatalogHomes{homes: homes, tenantID: "vt"})
	if err != nil {
		t.Fatalf("NewKVCatalog: %v", err)
	}
	factory := &listedBindings{}
	mgr := database.NewManager(slog.New(slog.DiscardHandler), t.TempDir(), database.WithBackendFactory(factory))
	mgr.SetCatalog(catalog)
	hostReg.databases.Store(mgr)

	home, err := homes.HomeStore(ctx, "vt")
	if err != nil {
		t.Fatalf("HomeStore: %v", err)
	}
	record, err := json.Marshal(database.DatabaseMeta{Name: "orders", TenantID: "vt", Backend: database.BackendFile})
	if err != nil {
		t.Fatalf("marshal record: %v", err)
	}
	if err := home.Put(ctx, database.CatalogKey("vt", "orders"), record); err != nil {
		t.Fatalf("seed catalog record: %v", err)
	}

	// Another fence than the migration's admits nothing to the home store.
	hostReg.migrating.Store("vt", &migrationFence{tenantID: "vt"})
	if _, err := home.Get(withMigrationFence(ctx, &migrationFence{tenantID: "vt"}), database.CatalogKey("vt", "orders")); !errors.Is(err, ErrTenantMigrationInProgress) {
		t.Fatalf("home read under a foreign fence: err = %v, want ErrTenantMigrationInProgress", err)
	}
	hostReg.migrating.Delete("vt")

	if err := hostReg.MigrateEncryption(ctx, "vt", passphraseMigration(ctx)); err != nil {
		t.Fatalf("MigrateEncryption: %v", err)
	}
	factory.mu.Lock()
	listed := append([]string(nil), factory.listed...)
	factory.mu.Unlock()
	found := false
	for _, name := range listed {
		if name == "vt/orders" {
			found = true
		}
	}
	if !found {
		t.Fatalf("migration listed %v, want vt/orders", listed)
	}
}
