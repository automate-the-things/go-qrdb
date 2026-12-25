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
	"path/filepath"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/database/objstoredb"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// collectionQuotaNode is a composed node served by a server, with the tenant
// "acme" held to limits.
type collectionQuotaNode struct {
	*lifecycle.Node
	ctx context.Context
	reg service.Registry
	dbs *database.Manager
}

func newCollectionQuotaNode(t *testing.T, limits *quota.Quotas) *collectionQuotaNode {
	t.Helper()
	dbs := databasetest.NewManager(nil, t.TempDir(), database.WithBackendFactory(objstoredb.NewBackendFactory()),
		database.WithDefaults(database.Defaults{Backend: database.BackendMemory}))
	t.Cleanup(func() { _ = dbs.Close() })
	// A database drop reclaims its verifiable logs in a build that has them.
	eng, err := engine.NewMVCCEngine(memory.NewStorage(), engine.WithMVCCLessor(lease.NewLessor()), engine.WithMVCCLogs(vlog.NewChain()))
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	host := backend.NewLocalBackend(eng)
	t.Cleanup(func() { _ = host.Close() })
	hub := watch.NewHub()
	t.Cleanup(hub.Close)
	built, err := lifecycle.BuildServices(context.Background(), lifecycle.Infra{
		Host: host, WatchHub: hub, DataDir: t.TempDir(), DatabaseManager: dbs,
	})
	if err != nil {
		t.Fatalf("BuildServices: %v", err)
	}
	t.Cleanup(func() { _ = built.Stop(context.Background()) })
	node, ctx := newQuotaTenantOn(t, built, limits)
	dbReg := server.NewDatabaseServiceRegistry(lifecycle.SystemDatabase)
	dbReg.Register(lifecycle.SystemDatabase, node.DatabaseServices(lifecycle.SystemDatabase, 0))
	srv := server.New(&config.Config{}, node.KV, node.Admin,
		server.WithDatabaseServiceRegistry(dbReg),
		server.WithDatabaseService(node.Database),
		server.WithDatabaseManager(dbs),
		server.WithTenantService(node.Tenant))
	return &collectionQuotaNode{Node: node, ctx: ctx, reg: srv.ServiceRegistry(), dbs: dbs}
}

// collections is the collection service a transport resolves for db.
func (n *collectionQuotaNode) collections(t *testing.T, db string) service.CollectionServicer {
	t.Helper()
	svc, err := n.reg.CollectionService("acme", db)
	if err != nil {
		t.Fatalf("CollectionService(%q): %v", db, err)
	}
	return svc
}

func (n *collectionQuotaNode) create(t *testing.T, db, name string) error {
	t.Helper()
	_, err := n.collections(t, db).CreateCollection(n.ctx, &service.CreateCollectionRequest{Database: db, Name: name})
	return err
}

func (n *collectionQuotaNode) mustCreate(t *testing.T, db, name string) {
	t.Helper()
	if err := n.create(t, db, name); err != nil {
		t.Fatalf("create collection %s in %q: %v", name, db, err)
	}
}

func (n *collectionQuotaNode) createDedicated(t *testing.T, name string) *database.Database {
	t.Helper()
	db, err := n.dbs.CreateForTenant(n.ctx, database.DatabaseConfig{
		TenantID: "acme",
		Name:     name,
		Backend:  database.BackendObjstore,
		Objstore: &database.DatabaseObjstoreConfig{
			Provider: "local",
			Settings: map[string]string{"path": filepath.Join(t.TempDir(), "objects")},
		},
	})
	if err != nil {
		t.Fatalf("create dedicated-store database %s: %v", name, err)
	}
	return db
}

// TestCollectionQuota_CreatePastTheLimitIsRefusedUntilADrop holds the limit in
// the default database, a named one and one with a store of its own.
func TestCollectionQuota_CreatePastTheLimitIsRefusedUntilADrop(t *testing.T) {
	for name, db := range map[string]string{"default": lifecycle.SystemDatabase, "named": "app", "dedicated store": "blobs"} {
		t.Run(name, func(t *testing.T) {
			n := newCollectionQuotaNode(t, &quota.Quotas{MaxDatabases: -1, MaxCollections: 2})
			switch db {
			case "app":
				mustCreateDB(t, n.ctx, n.Node, db)
			case "blobs":
				n.createDedicated(t, db)
			}
			n.mustCreate(t, db, "one")
			n.mustCreate(t, db, "two")
			wantExceeded(t, n.create(t, db, "three"), quota.ResourceCollections)
			if _, err := n.collections(t, db).GetCollectionInfo(n.ctx, db, "three"); err == nil {
				t.Fatal("the refused collection exists")
			}
			wantUsage(t, n.Node, quota.ResourceCollections, 2)

			if err := n.collections(t, db).DropCollection(n.ctx, &service.DropCollectionRequest{Database: db, Name: "one"}); err != nil {
				t.Fatalf("drop: %v", err)
			}
			wantUsage(t, n.Node, quota.ResourceCollections, 1)
			n.mustCreate(t, db, "three")
			wantExceeded(t, n.create(t, db, "four"), quota.ResourceCollections)
		})
	}
}

// TestCollectionQuota_OneLimitForAllDatabases: collections from before the
// counter, wherever they are, hold their slots.
func TestCollectionQuota_OneLimitForAllDatabases(t *testing.T) {
	n := newCollectionQuotaNode(t, &quota.Quotas{MaxDatabases: -1, MaxCollections: 3})
	mustCreateDB(t, n.ctx, n.Node, "app")
	n.createDedicated(t, "blobs")
	for _, db := range []string{lifecycle.SystemDatabase, "app", "blobs"} {
		n.mustCreate(t, db, "docs")
	}
	setUsage(t, n.Node, quota.ResourceCollections, 0)
	wantExceeded(t, n.create(t, "app", "more"), quota.ResourceCollections)
	wantUsage(t, n.Node, quota.ResourceCollections, 3)
}

// TestCollectionQuota_LimitSetLaterCountsWhatExists: a tenant without a limit
// is not counted, and one set later meets what was created before it.
func TestCollectionQuota_LimitSetLaterCountsWhatExists(t *testing.T) {
	n := newCollectionQuotaNode(t, &quota.Quotas{MaxCollections: -1})
	n.mustCreate(t, lifecycle.SystemDatabase, "one")
	n.mustCreate(t, lifecycle.SystemDatabase, "two")
	setUsage(t, n.Node, quota.ResourceCollections, 0)
	n.mustCreate(t, lifecycle.SystemDatabase, "three")
	wantUsage(t, n.Node, quota.ResourceCollections, 1)

	if _, err := n.Tenant.UpdateQuotas(context.Background(), "acme", &quota.Quotas{MaxCollections: 3}); err != nil {
		t.Fatalf("UpdateQuotas: %v", err)
	}
	wantExceeded(t, n.create(t, lifecycle.SystemDatabase, "four"), quota.ResourceCollections)
	wantUsage(t, n.Node, quota.ResourceCollections, 3)
}

// TestCollectionQuota_AbandonedCreateGivesItsSlotBack: a create that fails
// after its reservation leaves the usage as it was.
func TestCollectionQuota_AbandonedCreateGivesItsSlotBack(t *testing.T) {
	n := newCollectionQuotaNode(t, &quota.Quotas{MaxCollections: 2})
	n.mustCreate(t, lifecycle.SystemDatabase, "one")
	for range 2 {
		if err := n.create(t, lifecycle.SystemDatabase, "one"); err == nil {
			t.Fatal("a second create of one name passed")
		}
	}
	wantUsage(t, n.Node, quota.ResourceCollections, 1)
	n.mustCreate(t, lifecycle.SystemDatabase, "two")
}

// TestCollectionQuota_DatabaseDropGivesTheSlotsBack: dropping a database frees
// the slots of the collections in it, and only those.
func TestCollectionQuota_DatabaseDropGivesTheSlotsBack(t *testing.T) {
	n := newCollectionQuotaNode(t, &quota.Quotas{MaxDatabases: -1, MaxCollections: 3})
	mustCreateDB(t, n.ctx, n.Node, "app")
	n.mustCreate(t, lifecycle.SystemDatabase, "kept")
	n.mustCreate(t, "app", "one")
	n.mustCreate(t, "app", "two")
	wantExceeded(t, n.create(t, lifecycle.SystemDatabase, "more"), quota.ResourceCollections)

	if err := n.Database.DropForTenant(n.ctx, "app"); err != nil {
		t.Fatalf("drop: %v", err)
	}
	wantUsage(t, n.Node, quota.ResourceCollections, 1)
	n.mustCreate(t, lifecycle.SystemDatabase, "more")
	n.mustCreate(t, lifecycle.SystemDatabase, "last")
	wantExceeded(t, n.create(t, lifecycle.SystemDatabase, "past"), quota.ResourceCollections)
}

// TestCollectionQuota_UncountableDatabaseRefusesTheCreate: a limit that cannot
// be checked is not taken as met.
func TestCollectionQuota_UncountableDatabaseRefusesTheCreate(t *testing.T) {
	n := newCollectionQuotaNode(t, &quota.Quotas{MaxDatabases: -1, MaxCollections: 3})
	db := n.createDedicated(t, "blobs")
	if err := db.Backend().Close(); err != nil {
		t.Fatalf("close the store: %v", err)
	}
	err := n.create(t, lifecycle.SystemDatabase, "one")
	if _, ok := errors.AsType[*tenant.StoreError](err); !ok || !strings.Contains(err.Error(), `"blobs"`) {
		t.Fatalf("create = %v, want a *tenant.StoreError naming the database", err)
	}
	wantUsage(t, n.Node, quota.ResourceCollections, 0)
}

// TestCollectionQuota_NodeServiceIsMetered: the node's own collection service,
// which no registry builds, holds the limit too.
func TestCollectionQuota_NodeServiceIsMetered(t *testing.T) {
	node, ctx := newQuotaTenant(t, &quota.Quotas{MaxCollections: 1})
	create := func(name string) error {
		_, err := node.Collection.CreateCollection(ctx, &service.CreateCollectionRequest{Database: lifecycle.SystemDatabase, Name: name})
		return err
	}
	if err := create("one"); err != nil {
		t.Fatalf("create: %v", err)
	}
	wantExceeded(t, create("two"), quota.ResourceCollections)
}

// TestCollectionQuota_SystemTenantIsNotMetered: the system tenant has no
// tenant record, and creates collections through the metered services as it
// did before there was a limit. A tenant that does not exist is refused.
func TestCollectionQuota_SystemTenantIsNotMetered(t *testing.T) {
	n := newCollectionQuotaNode(t, &quota.Quotas{MaxCollections: 1})
	served, err := n.reg.CollectionService(tenantid.System, lifecycle.SystemDatabase)
	if err != nil {
		t.Fatalf("CollectionService: %v", err)
	}
	for name, svc := range map[string]service.CollectionServicer{"served": served, "node": n.Collection} {
		t.Run(name, func(t *testing.T) {
			for _, coll := range []string{"one", "two"} {
				req := &service.CreateCollectionRequest{Database: lifecycle.SystemDatabase, Name: name + "-" + coll}
				if _, err := svc.CreateCollection(context.Background(), req); err != nil {
					t.Fatalf("create %s by the system tenant: %v", req.Name, err)
				}
			}
			ghost := tenant.WithTenantID(context.Background(), "ghost")
			_, err := svc.CreateCollection(ghost, &service.CreateCollectionRequest{Database: lifecycle.SystemDatabase, Name: name + "-ghost"})
			if !errors.Is(err, tenant.ErrTenantNotFound) {
				t.Fatalf("create by an unknown tenant = %v, want ErrTenantNotFound", err)
			}
		})
	}
}
