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

package lifecycle_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"testing"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TestLocalBindingFactory_RefusesRowsUnderTheOldSharedPrefix pins that a
// named database whose rows still sit under its old shared prefix in the
// node's shared store is refused, at open after a restart and at create,
// with *lifecycle.SharedRouteRowsError -- never opened over its own binding,
// which would serve an empty view of them -- on a standalone and a
// raft-mode node. A database with no such rows opens as before.
func TestLocalBindingFactory_RefusesRowsUnderTheOldSharedPrefix(t *testing.T) {
	ctx := context.Background()
	for _, raftMode := range []bool{false, true} {
		t.Run(fmt.Sprintf("raft=%v", raftMode), func(t *testing.T) {
			dir := t.TempDir()
			node := database.BindingNode{DataDir: dir, RaftMode: raftMode}
			catalogStore := kvstore.NewMemoryKVStore()
			open := func() *database.Manager {
				f := lifecycle.NewLocalBindingFactory(node, nil, qrdbconfig.StorageConfig{}, prefixTenants)
				mgr := database.NewManager(slog.Default(), dir, database.WithBackendFactory(f))
				cat, err := database.NewKVCatalog(catalogStore, nil)
				if err != nil {
					t.Fatalf("NewKVCatalog: %v", err)
				}
				mgr.SetCatalog(cat)
				return mgr
			}

			// The node's shared store: the route the databases were keyed
			// on before they had bindings of their own.
			sharedBackend, err := database.NewEmbeddedBackendFactory().Create(
				database.DatabaseConfig{Name: "shared", Backend: database.BackendPebble}, filepath.Join(dir, "shared"))
			if err != nil {
				t.Fatalf("shared store: %v", err)
			}
			t.Cleanup(func() { _ = sharedBackend.Close() })
			shared := service.NewBackendKVService(sharedBackend)

			mgr := open()
			mgr.SetSharedRouteProbe(lifecycle.KVSharedRouteProbe(shared))
			for _, name := range []string{"orders", "ledger"} {
				if _, err := mgr.Create(database.DatabaseConfig{TenantID: bindingTenant, Name: name, Backend: database.BackendPebble}); err != nil {
					t.Fatalf("Create %s with no shared rows: %v", name, err)
				}
			}
			if err := mgr.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			// Rows land under orders' old shared prefix.
			oldKey := tenant.ComposeNamespace(bindingTenant, "orders") + "row-1"
			if err := shared.Put(ctx, oldKey, []byte("v")); err != nil {
				t.Fatalf("shared Put: %v", err)
			}

			mgr = open()
			t.Cleanup(func() { _ = mgr.Close() })
			mgr.SetSharedRouteProbe(lifecycle.KVSharedRouteProbe(shared))
			// OpenAll opens what it can and leaves orders closed: it serves
			// no empty view of orders, and ledger, with no shared rows, opens.
			if err := mgr.OpenAll(ctx); err != nil {
				t.Fatalf("OpenAll: %v", err)
			}
			if _, err := mgr.GetOwned("ledger", bindingTenant); err != nil {
				t.Fatalf("ledger after OpenAll: %v", err)
			}
			var rows *lifecycle.SharedRouteRowsError
			if db, err := mgr.GetOwned("orders", bindingTenant); db != nil || !errors.As(err, &rows) {
				t.Fatalf("GetOwned orders after OpenAll = %v, %v; want *lifecycle.SharedRouteRowsError", db, err)
			}
			_, err = mgr.Open(ctx, bindingTenant, "orders")
			if !errors.As(err, &rows) {
				t.Fatalf("Open orders with rows under its old prefix = %v, want *lifecycle.SharedRouteRowsError", err)
			}
			if rows.TenantID != bindingTenant || rows.Database != "orders" || rows.Prefix != tenant.ComposeNamespace(bindingTenant, "orders") {
				t.Fatalf("SharedRouteRowsError = %+v, want %s/orders under %q", rows, bindingTenant, tenant.ComposeNamespace(bindingTenant, "orders"))
			}

			// A create of a name whose old prefix holds rows is refused too.
			if err := shared.Put(ctx, tenant.ComposeNamespace(bindingTenant, "fresh")+"row-1", []byte("v")); err != nil {
				t.Fatalf("shared Put: %v", err)
			}
			_, err = mgr.Create(database.DatabaseConfig{TenantID: bindingTenant, Name: "fresh", Backend: database.BackendPebble})
			if !errors.As(err, &rows) || rows.Database != "fresh" {
				t.Fatalf("Create fresh with rows under its old prefix = %v, want *lifecycle.SharedRouteRowsError for fresh", err)
			}
		})
	}
}
