//go:build integration

// Copyright (c) 2025 Jeremy Hahn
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

package integration_test

import (
	"bytes"
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
	qrdbnode "github.com/jeremyhahn/go-qrdb/sdk/go/node"
)

// homeModes are the two run modes a tenant home is served in: a standalone
// node and a one-member raft node whose system barrier encrypts.
func homeModes() []homeNodeMode {
	return []homeNodeMode{
		{
			name:   "standalone",
			config: homeNodeConfig,
			open: func(ctx context.Context, cfg *qrdbconfig.Config) (*qrdbnode.Node, error) {
				return qrdbnode.NewStandaloneNode(ctx, cfg, nil, homeNodeOptions()...)
			},
		},
		{
			name:       "raft",
			raft:       true,
			passphrase: "tenant-home-residue-secret",
			config: func(t *testing.T) *qrdbconfig.Config {
				cfg := homeNodeConfig(t)
				cfg.Seal.Strategy = string(seal.StrategyPassphrase)
				addr := fmt.Sprintf("127.0.0.1:%d", allocatePorts(t, 1)[0])
				cfg.Raft.ReplicaID = 1
				cfg.Raft.RaftAddress = addr
				cfg.Raft.ListenAddress = addr
				return cfg
			},
			open: func(ctx context.Context, cfg *qrdbconfig.Config) (*qrdbnode.Node, error) {
				return qrdbnode.NewClusteredNode(ctx, cfg, map[uint64]string{1: cfg.Raft.RaftAddress}, nil, homeNodeOptions()...)
			},
		},
	}
}

// openResidueNode opens a node in mode with its "default" volume pool.
func openResidueNode(t *testing.T, mode homeNodeMode) (*qrdbnode.Node, *qrdbconfig.Config) {
	t.Helper()
	cfg := mode.config(t)
	n := openHomeNode(t, mode, cfg)
	pools, ok := n.BarrierRegistry().VolumeService()
	if !ok {
		t.Fatal("the node attached no volume catalog")
	}
	if _, err := pools.CreatePool(context.Background(), volume.CreatePoolRequest{Name: "default"}); err != nil {
		t.Fatalf("CreatePool: %v", err)
	}
	return n, cfg
}

// tenantData is what writeTenantData put in one tenant's (tenant, db): a
// marker every name carries, and the KV key it wrote.
type tenantData struct {
	tenantID string
	db       string
	marker   string
	kvKey    string
	vecNS    string
}

// writeTenantData writes KV, a SQL table, a collection document and a
// vector into tenantID's database db, through the per-(tenant, db) service
// registry every transport resolves its data-plane services from.
func writeTenantData(t *testing.T, n *qrdbnode.Node, tenantID, db string) tenantData {
	t.Helper()
	marker := "resid" + strings.ReplaceAll(tenantID, "-", "") + db
	d := tenantData{tenantID: tenantID, db: db, marker: marker, kvKey: marker + "-kv", vecNS: marker + "vec"}
	ctx := tenant.WithDatabase(tenant.WithTenantID(context.Background(), tenantID), db)
	reg := n.Server().ServiceRegistry()

	kv, err := reg.KVService(tenantID, db)
	if err != nil {
		t.Fatalf("%s/%s KVService: %v", tenantID, db, err)
	}
	if err := kv.Put(ctx, d.kvKey, []byte(marker+"-value")); err != nil {
		t.Fatalf("%s/%s kv put: %v", tenantID, db, err)
	}

	tables, err := reg.TableService(tenantID, db)
	if err != nil {
		t.Fatalf("%s/%s TableService: %v", tenantID, db, err)
	}
	if _, err := tables.CreateTable(ctx, &service.CreateTableRequest{
		Database: db,
		Name:     marker + "tbl",
		Columns:  []service.ColumnDef{{Name: "id", Type: "BIGINT"}},
	}); err != nil {
		t.Fatalf("%s/%s create table: %v", tenantID, db, err)
	}

	cols, err := reg.CollectionService(tenantID, db)
	if err != nil {
		t.Fatalf("%s/%s CollectionService: %v", tenantID, db, err)
	}
	if _, err := cols.CreateCollection(ctx, &service.CreateCollectionRequest{Name: marker + "col", Database: db}); err != nil {
		t.Fatalf("%s/%s create collection: %v", tenantID, db, err)
	}
	if _, err := cols.InsertDocument(ctx, &service.InsertDocumentRequest{
		Collection: marker + "col", Database: db,
		Document: map[string]interface{}{"note": marker + "-doc"},
	}); err != nil {
		t.Fatalf("%s/%s insert document: %v", tenantID, db, err)
	}

	vec, err := reg.VectorService(tenantID, db)
	if err != nil {
		t.Fatalf("%s/%s VectorService: %v", tenantID, db, err)
	}
	if _, err := vec.CreateNamespace(ctx, &service.CreateNamespaceRequest{Namespace: d.vecNS, Dimension: 2, DistanceMetric: "cosine"}); err != nil {
		t.Fatalf("%s/%s create vector namespace: %v", tenantID, db, err)
	}
	if _, err := vec.UpsertVector(ctx, &service.UpsertVectorRequest{Namespace: d.vecNS, ID: 1, Vector: []float32{1, 0}}); err != nil {
		t.Fatalf("%s/%s upsert vector: %v", tenantID, db, err)
	}
	return d
}

// tenantVectorNamespaces lists the vector namespaces tenantID's database db
// holds.
func tenantVectorNamespaces(t *testing.T, n *qrdbnode.Node, tenantID, db string) []string {
	t.Helper()
	vec, err := n.Server().ServiceRegistry().VectorService(tenantID, db)
	if err != nil {
		t.Fatalf("%s/%s VectorService: %v", tenantID, db, err)
	}
	ctx := tenant.WithDatabase(tenant.WithTenantID(context.Background(), tenantID), db)
	list, err := vec.ListNamespaces(ctx, &service.ListNamespacesRequest{})
	if err != nil {
		t.Fatalf("%s/%s ListNamespaces: %v", tenantID, db, err)
	}
	var names []string
	for _, ns := range list.Namespaces {
		names = append(names, ns.Namespace)
	}
	return names
}

// homeKeys lists the keys tenantID's home store holds under its database
// db's namespace.
func homeKeys(t *testing.T, n *qrdbnode.Node, tenantID, db string) []string {
	t.Helper()
	ctx := tenant.WithTenantID(context.Background(), tenantID)
	home, err := n.Services().StoreResolver.Resolve(ctx, tenantID)
	if err != nil {
		t.Fatalf("%s: resolve home store: %v", tenantID, err)
	}
	keys, err := home.List(ctx, tenant.ComposeNamespace(tenantID, db))
	if err != nil {
		t.Fatalf("%s: list home keys of %s: %v", tenantID, db, err)
	}
	return keys
}

// requireNoResidue fails when the system shard or the node's own vector
// store holds anything of data, or when any file under dirs holds its
// marker in the clear. A tenant's home is under the tenant's own barrier,
// so its marker is in no file in plaintext but
// the files of the tenant database itself (standalone serves each tenant
// database from its own store under databases/tenants.d).
func requireNoResidue(t *testing.T, n *qrdbnode.Node, dirs []string, data ...tenantData) {
	t.Helper()
	sysCtx := context.Background()
	sysKeys, err := n.Services().MVCC.ListAll(sysCtx, "")
	if err != nil {
		t.Fatalf("list the system shard: %v", err)
	}
	for _, d := range data {
		ns := tenant.ComposeNamespace(d.tenantID, d.db)
		for _, key := range sysKeys {
			if strings.HasPrefix(key, ns) || strings.Contains(key, d.marker) {
				t.Errorf("%s: the system shard holds %q", d.tenantID, key)
			}
		}
		vctx := tenant.WithDatabase(tenant.WithTenantID(context.Background(), d.tenantID), d.db)
		list, err := n.Services().Vector.ListNamespaces(vctx, &service.ListNamespacesRequest{})
		if err != nil {
			t.Fatalf("%s: list the node's vector store: %v", d.tenantID, err)
		}
		for _, ns := range list.Namespaces {
			t.Errorf("%s: the node's vector store holds namespace %q", d.tenantID, ns.Namespace)
		}
	}
	for _, dir := range dirs {
		err := filepath.WalkDir(dir, func(path string, e fs.DirEntry, err error) error {
			if err != nil || e.IsDir() || !e.Type().IsRegular() {
				return nil
			}
			raw, err := os.ReadFile(path) // test-owned temp directory
			if err != nil {
				return nil
			}
			for _, d := range data {
				if bytes.Contains(raw, []byte(d.marker)) && !inDatabaseDir(path, d.db) {
					t.Errorf("%s: %s holds the tenant's data in the clear", d.tenantID, path)
				}
			}
			return nil
		})
		if err != nil {
			t.Fatalf("walk %s: %v", dir, err)
		}
	}
}

// residueDirs are the directories a node writes data under: its data
// directory and its volume pools.
func residueDirs(cfg *qrdbconfig.Config) []string {
	dirs := []string{cfg.Raft.DataDir}
	for _, p := range cfg.Storage.VolumePools {
		dirs = append(dirs, p.Path)
	}
	return dirs
}

// TestTenantHome_DataPlaneResidue_PerProtocol_StandaloneAndRaft: row 1729
// slice 5. Two barrier tenants write KV, a SQL table, a collection document
// and a vector through the per-(tenant, db) service registry that the REST,
// gRPC, QUIC, MCP, unix, SQL and etcd transports all resolve their
// data-plane services from. Each tenant's data is in its own home and its
// own vector store; a residue scan of the system shard, of the node's own
// vector store and of every file under the data directory and the volume
// pools finds none of it -- in standalone and in raft mode.
func TestTenantHome_DataPlaneResidue_PerProtocol_StandaloneAndRaft(t *testing.T) {
	for _, mode := range homeModes() {
		t.Run(mode.name, func(t *testing.T) {
			n, cfg := openResidueNode(t, mode)
			var written []tenantData
			for _, id := range []string{"resid-acme", "resid-beta"} {
				onboardHomeTenant(t, n, id, tenant.IsolationBarrier)
				db := strings.TrimPrefix(id, "resid-") + "db"
				createTenantDB(t, n, id, db)
				d := writeTenantData(t, n, id, db)
				// The control: the data is where it belongs, so the scan
				// below is over data that was written.
				requireReadBack(t, n, d)
				if names := tenantVectorNamespaces(t, n, id, db); len(names) != 1 {
					t.Fatalf("%s: the tenant's vector namespaces = %v, want its one", id, names)
				}
				written = append(written, d)
			}
			requireNoResidue(t, n, residueDirs(cfg), written...)
		})
	}
}

// TestTenantHome_DropDatabaseReclaims_StandaloneAndRaft: row 1729 slice 5.
// A barrier tenant drops one of its two databases; the dropped database's
// keys leave the tenant's home and its vectors leave the tenant's vector
// store, the other database is untouched, and nothing of either reaches the
// system shard -- in standalone and in raft mode.
func TestTenantHome_DropDatabaseReclaims_StandaloneAndRaft(t *testing.T) {
	for _, mode := range homeModes() {
		t.Run(mode.name, func(t *testing.T) {
			n, cfg := openResidueNode(t, mode)
			const id = "drop-acme"
			onboardHomeTenant(t, n, id, tenant.IsolationBarrier)
			ctx := tenant.WithTenantID(context.Background(), id)
			createTenantDB(t, n, id, "appdb")
			createTenantDB(t, n, id, "keepdb")
			dropped := writeTenantData(t, n, id, "appdb")
			kept := writeTenantData(t, n, id, "keepdb")
			requireReadBack(t, n, dropped)
			if len(homeKeys(t, n, id, "appdb")) == 0 && len(databaseDirs(cfg, "appdb")) == 0 {
				t.Fatal("neither the home store nor a database directory holds appdb before the drop")
			}

			if err := n.Services().Database.DropForTenant(ctx, "appdb"); err != nil {
				t.Fatalf("drop appdb: %v", err)
			}
			// The drop's reclaim runs as a job after the drop returns.
			deadline := time.Now().Add(time.Minute)
			for (len(homeKeys(t, n, id, "appdb")) != 0 || len(databaseDirs(cfg, "appdb")) != 0) && time.Now().Before(deadline) {
				time.Sleep(200 * time.Millisecond)
			}
			if left := homeKeys(t, n, id, "appdb"); len(left) != 0 {
				t.Fatalf("the dropped database's keys in the home = %v, want none", left)
			}
			if left := databaseDirs(cfg, "appdb"); len(left) != 0 {
				t.Fatalf("the dropped database is still served from %v", left)
			}
			if _, err := n.Server().ServiceRegistry().KVService(id, "appdb"); err == nil {
				t.Fatal("the dropped database still resolves")
			}
			for _, name := range tenantVectorNamespaces(t, n, id, "keepdb") {
				if strings.Contains(name, dropped.marker) {
					t.Fatalf("the tenant's vector store keeps the dropped database's namespace %q", name)
				}
			}
			requireReadBack(t, n, kept)
			if names := tenantVectorNamespaces(t, n, id, "keepdb"); len(names) != 1 {
				t.Fatalf("the other database's vector namespaces = %v, want its one", names)
			}
			requireNoResidue(t, n, residueDirs(cfg), dropped, kept)
		})
	}
}

// createTenantDB creates database name for tenantID, as the tenant.
func createTenantDB(t *testing.T, n *qrdbnode.Node, tenantID, name string) {
	t.Helper()
	ctx := tenant.WithTenantID(context.Background(), tenantID)
	if _, err := n.Services().Database.CreateForTenant(ctx, database.DatabaseConfig{
		TenantID: tenantID, Name: name, Backend: database.BackendPebble,
	}); err != nil {
		t.Fatalf("%s: create database %s: %v", tenantID, name, err)
	}
}

// requireReadBack fails unless d's KV value reads back through the registry.
func requireReadBack(t *testing.T, n *qrdbnode.Node, d tenantData) {
	t.Helper()
	kv, err := n.Server().ServiceRegistry().KVService(d.tenantID, d.db)
	if err != nil {
		t.Fatalf("%s/%s KVService: %v", d.tenantID, d.db, err)
	}
	ctx := tenant.WithDatabase(tenant.WithTenantID(context.Background(), d.tenantID), d.db)
	if v, err := kv.Get(ctx, d.kvKey); err != nil || string(v) != d.marker+"-value" {
		t.Fatalf("%s/%s kv get %s = %q, %v", d.tenantID, d.db, d.kvKey, v, err)
	}
}

// inDatabaseDir reports whether path is inside a tenant database named db's
// own store directory.
func inDatabaseDir(path, db string) bool {
	slash := filepath.ToSlash(path)
	return strings.Contains(slash, "/tenants.d/") && strings.Contains(slash, "/"+db+"/")
}

// databaseDirs lists the live tenant database directories named db under
// the node's data directory.
func databaseDirs(cfg *qrdbconfig.Config, db string) []string {
	var found []string
	root := filepath.Join(cfg.Raft.DataDir, "databases")
	_ = filepath.WalkDir(root, func(path string, e fs.DirEntry, err error) error {
		if err == nil && e.IsDir() && e.Name() == db && strings.Contains(filepath.ToSlash(path), "/tenants.d/") {
			found = append(found, path)
			return filepath.SkipDir
		}
		return nil
	})
	return found
}
