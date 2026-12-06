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
	"errors"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/database/objstoredb"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// TestRESTServiceRegistry_ObjstoreDatabaseServedFromItsStoreUnderEveryIsolation
// pins #1600: a tenant's `backend: objstore` database is served from its own
// store whatever the tenant's isolation mode -- unset, prefix, barrier, raft
// or volume -- so a write through the registry lands in the database's
// provider and never in the node's shared store, and another tenant cannot
// reach it.
func TestRESTServiceRegistry_ObjstoreDatabaseServedFromItsStoreUnderEveryIsolation(t *testing.T) {
	modes := []tenant.IsolationType{
		"",
		tenant.IsolationPrefix,
		tenant.IsolationBarrier,
		tenant.IsolationRaft,
		tenant.IsolationVolume,
	}
	// Ruling 1350: every isolation mode is served the same way for a
	// standalone database and a raft one.
	clusters := []struct {
		name string
		raft *database.DatabaseRaftConfig
	}{
		{"standalone", nil},
		{"raft", &database.DatabaseRaftConfig{ClusterMode: database.RaftLocal}},
	}
	for _, cluster := range clusters {
		for _, mode := range modes {
			name := string(mode)
			if name == "" {
				name = "unset"
			}
			t.Run(cluster.name+"/"+name, func(t *testing.T) {
				ctx := context.Background()
				mgr := databasetest.NewManager(nil, t.TempDir(), database.WithBackendFactory(objstoredb.NewBackendFactory()))
				t.Cleanup(func() { _ = mgr.Close() })
				var raft *database.DatabaseRaftConfig
				if cluster.raft != nil {
					claimer, err := shard.NewClaimer(kvstore.NewMemoryKVStore())
					if err != nil {
						t.Fatalf("shard.NewClaimer: %v", err)
					}
					mgr.SetShardIDClaimer(claimer)
					r := *cluster.raft
					raft = &r
				}
				nodeStore := newFilledRegistry()
				tenants := &isolationTenantServicer{isolation: mode}
				// The production drop fence and create unfence: a real
				// reclaim service over the node's system store, routed by
				// a real store resolver with a real raft registry (no shard
				// exists for an objstore database) and a reachable tenant
				// Host, which holds none of the database's data.
				hostKV := newMockKVService()
				tenantHost := &DatabaseServices{Name: "acme-host", KV: hostKV}
				host, _ := newSharedTestHost(t)
				raftReg := NewRaftBackendFactoryFromManager(host, sharedHostReplicaID, sharedHostRaftAddr,
					newVolumePooledRegistryWith(t, seal.NewNoneStrategy()), mgr, volTestLogger())
				t.Cleanup(func() { _ = raftReg.CloseAll() })
				// A barrier tenant's home group: the log service routes an
				// objstore database's logs there like any other database's,
				// so its log fence marker is written and tombstoned there.
				homeKV := newMockKVService()
				home := &stubBarrierFence{kv: homeKV}
				reclaim := service.NewKeyspaceReclaimService(service.ReclaimTarget{KV: nodeStore.Default().KV})
				reclaim.SetStoreResolver(&storeResolver{
					hosts:        &stubTenantServices{svcs: tenantHost},
					raft:         raftReg,
					barrier:      home,
					tenantSvc:    tenants,
					systemTenant: tenantid.System,
					objstore:     catalogObjstoreLookup(mgr),
				})
				mgr.SetKeyspaceReclaimer(reclaim)

				root := filepath.Join(t.TempDir(), "objects")
				db, err := mgr.Create(database.DatabaseConfig{
					TenantID: "acme",
					Name:     "blobs",
					Backend:  database.BackendObjstore,
					Objstore: &database.DatabaseObjstoreConfig{
						Provider: "local",
						Settings: map[string]string{"path": root},
					},
					Raft: raft,
				})
				if err != nil {
					t.Fatalf("Create: %v", err)
				}
				reg := NewRESTServiceRegistry(nodeStore, nil, tenantid.System,
					WithRegistryDatabaseManager(mgr),
					WithTenantServicer(tenants),
				)

				// OD-7: volume and raft isolation keep every database's
				// data under the tenant root; an objstore database names
				// its data elsewhere, so it is refused before provider I/O.
				// The record stays droppable (below).
				if mode == tenant.IsolationVolume || mode == tenant.IsolationRaft {
					_, err := reg.KVService("acme", "blobs")
					var conflict *database.BackendIsolationConflictError
					if !errors.As(err, &conflict) {
						t.Fatalf("KVService under %s isolation = %v, want *database.BackendIsolationConflictError", name, err)
					}
					if err := mgr.DropForTenant(tenant.WithTenantID(ctx, "acme"), "blobs"); err != nil {
						t.Fatalf("Drop of the refused record: %v", err)
					}
					if left := providerFiles(t, root); len(left) != 0 {
						t.Fatalf("Drop left provider objects: %v", left)
					}
					if _, err := mgr.GetOwned("blobs", "acme"); err == nil {
						t.Fatal("the dropped record is still in the catalog")
					}
					return
				}

				kv, err := reg.KVService("acme", "blobs")
				if err != nil {
					t.Fatalf("KVService under %s isolation: %v", name, err)
				}
				if err := kv.Put(ctx, "k", []byte("v")); err != nil {
					t.Fatalf("Put: %v", err)
				}
				if got, err := kv.Get(ctx, "k"); err != nil || string(got) != "v" {
					t.Fatalf("Get through the registry = %q, %v; want \"v\"", got, err)
				}
				if got, err := db.Backend().Get(ctx, []byte("k")); err != nil || string(got) != "v" {
					t.Fatalf("the write is not in the database's own store: %q, %v", got, err)
				}
				if got, err := nodeStore.Default().KV.Get(ctx, tenant.ComposeNamespace("acme", "blobs")+"k"); err == nil && got != nil {
					t.Fatalf("the write reached the node's shared store: %q, %v", got, err)
				}
				if _, err := reg.KVService("other", "blobs"); err == nil {
					t.Fatal("another tenant resolved acme's objstore database")
				}

				if err := mgr.DropForTenant(tenant.WithTenantID(ctx, "acme"), "blobs"); err != nil {
					t.Fatalf("Drop: %v", err)
				}
				// The drop fence and create's unfence went to the system
				// store, never to the tenant's Host.
				if len(hostKV.store) != 0 {
					t.Fatalf("the drop fence was written to the tenant's Host: %v", hostKV.store)
				}
				logMarker, inHome := homeKV.store[service.DropFenceKey("acme", "blobs")]
				if mode == tenant.IsolationBarrier {
					if !inHome || !strings.HasPrefix(string(logMarker), "\x00dropped") {
						t.Fatalf("barrier home-group log marker after the drop = %q (present=%v), want the drop tombstone", logMarker, inHome)
					}
				} else if len(homeKV.store) != 0 {
					t.Fatalf("%s isolation wrote a home-group log marker: %v", name, homeKV.store)
				}
				if left := providerFiles(t, root); len(left) != 0 {
					t.Fatalf("Drop left provider objects: %v", left)
				}
				if _, err := reg.KVService("acme", "blobs"); err == nil {
					t.Fatal("the dropped objstore database still resolves")
				}
			})
		}
	}
}

// providerFiles lists the files under a local provider root; a root that
// does not exist holds none.
func providerFiles(t *testing.T, root string) []string {
	t.Helper()
	var files []string
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		if !d.IsDir() {
			files = append(files, path)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", root, err)
	}
	return files
}
