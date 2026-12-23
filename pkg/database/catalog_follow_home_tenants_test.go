// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package database

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
)

// sealedHomes is fakeCatalogHomes with one more isolated tenant whose home
// cannot be read (sealed on this node).
type sealedHomes struct {
	fakeCatalogHomes
	sealed string
}

func (h *sealedHomes) InHome(ctx context.Context, tenantID string) (bool, error) {
	if tenantID == h.sealed {
		return true, nil
	}
	return h.fakeCatalogHomes.InHome(ctx, tenantID)
}

func (h *sealedHomes) Resolve(ctx context.Context, tenantID string) (kvstore.KVStore, error) {
	if tenantID == h.sealed {
		return nil, errors.New("tenant home sealed")
	}
	return h.fakeCatalogHomes.Resolve(ctx, tenantID)
}

// TestFollowCatalog_OpensAnIsolatedTenantsFirstDatabase: an isolated
// tenant's records live in its home, which the system catalog's List does not
// read, so a pass on a node holding none of its databases finds them only
// through SetCatalogTenants. A tenant from that source whose home cannot be
// read holds nothing here and fails no pass.
func TestFollowCatalog_OpensAnIsolatedTenantsFirstDatabase(t *testing.T) {
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	homes := &sealedHomes{
		fakeCatalogHomes: fakeCatalogHomes{homes: map[string]kvstore.KVStore{"acme": kvstoretest.NewGuardedMemoryStore()}},
		sealed:           "vault",
	}
	cat, err := NewKVCatalog(kvstoretest.NewGuardedMemoryStore(), homes)
	if err != nil {
		t.Fatalf("NewKVCatalog: %v", err)
	}

	first := NewManager(logger, t.TempDir(), WithKeyspaceReclaimer(&spyReclaimer{}))
	first.SetCatalog(cat)
	t.Cleanup(func() { _ = first.Close() })
	cfg := validMemoryConfig("orders")
	cfg.TenantID = "acme"
	if _, err := first.Create(cfg); err != nil {
		t.Fatalf("first node create: %v", err)
	}

	joining := NewManager(logger, t.TempDir())
	joining.SetCatalog(cat)
	t.Cleanup(func() { _ = joining.Close() })
	key := keyFor(cfg.TenantID, cfg.Name)

	if err := joining.FollowCatalog(ctx); err != nil {
		t.Fatalf("FollowCatalog with no tenant source = %v", err)
	}
	if _, ok := joining.databases.Load(key); ok {
		t.Fatal("a pass with no tenant source opened a database the system catalog does not list")
	}

	joining.SetCatalogTenants(func() []string { return []string{"acme", "vault", "../x"} })
	if err := joining.FollowCatalog(ctx); err != nil {
		t.Fatalf("FollowCatalog = %v, want nil (a sealed home fails no pass)", err)
	}
	if _, ok := joining.databases.Load(key); !ok {
		t.Fatal("the pass did not open the isolated tenant's first database")
	}

	joining.SetCatalogTenants(nil)
	if err := joining.FollowCatalog(ctx); err != nil {
		t.Fatalf("FollowCatalog after clearing the source = %v", err)
	}
}
