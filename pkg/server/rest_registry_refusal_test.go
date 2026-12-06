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
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/database/objstoredb"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// TestRegistry_RefusesAnUnservedRecordBeforeTheObjstoreResolve: an objstore
// record this node does not serve -- written without an owner node, loaded
// on a node with an identity (single-writer backend) -- is refused by a REST
// read and by a stream open with the record's typed refusal, before the
// objstore resolve: the provider sees no store open (go-qrdb#1600).
// Standalone and raft (ruling 1350).
func TestRegistry_RefusesAnUnservedRecordBeforeTheObjstoreResolve(t *testing.T) {
	clusters := []struct {
		name string
		raft bool
	}{
		{"standalone", false},
		{"raft", true},
	}
	for _, cluster := range clusters {
		t.Run(cluster.name, func(t *testing.T) {
			ctx := context.Background()
			dataDir := t.TempDir()
			root := filepath.Join(t.TempDir(), "objects")
			var claimer database.ShardIDClaimer
			var raft *database.DatabaseRaftConfig
			if cluster.raft {
				c, err := shard.NewClaimer(kvstore.NewMemoryKVStore())
				if err != nil {
					t.Fatalf("shard.NewClaimer: %v", err)
				}
				claimer = c
				raft = &database.DatabaseRaftConfig{ClusterMode: database.RaftLocal}
			}

			// The record is written by a node without an identity, so it
			// carries no owner node.
			first := databasetest.NewManager(nil, dataDir, database.WithBackendFactory(objstoredb.NewBackendFactory()))
			if claimer != nil {
				first.SetShardIDClaimer(claimer)
			}
			db, err := first.Create(database.DatabaseConfig{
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
			if err := db.Backend().Put(ctx, []byte("k"), []byte("v")); err != nil {
				t.Fatalf("Put: %v", err)
			}
			if err := first.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			// The next node has an identity: it does not serve the record.
			var opens atomic.Int32
			factory := database.NewEmbeddedBackendFactory(
				database.WithObjectStorage(func(cfg database.DatabaseConfig) (storage.Storage, error) {
					opens.Add(1)
					return objstoredb.Open(cfg)
				}),
				database.WithObjectStorageValidator(objstoredb.ValidateSettings),
				database.WithObjectStorageNamespace(objstoredb.Namespace),
				database.WithObjectStorageMarkerRelease(objstoredb.ReleaseOwnerMarker),
				database.WithObjectStorageMarkerCheck(objstoredb.OwnerMarkerHeld),
			)
			next := databasetest.NewManager(nil, dataDir, database.WithBackendFactory(factory))
			t.Cleanup(func() { _ = next.Close() })
			if claimer != nil {
				next.SetShardIDClaimer(claimer)
			}
			next.SetLocalNode("node-b")
			if err := next.OpenAll(ctx); err != nil {
				t.Fatalf("OpenAll: %v", err)
			}

			reg := NewRESTServiceRegistry(newFilledRegistry(), nil, tenantid.System,
				WithRegistryDatabaseManager(next),
				WithTenantServicer(&isolationTenantServicer{}),
			)
			var refused *database.SingleWriterBackendError
			if _, err := reg.KVService("acme", "blobs"); !errors.As(err, &refused) {
				t.Fatalf("REST read of a record this node does not serve = %v, want *database.SingleWriterBackendError", err)
			}
			streams, ok := reg.(interface {
				StreamRefusal(tenantID, db string) error
			})
			if !ok {
				t.Fatalf("the REST registry %T has no stream refusal", reg)
			}
			if err := streams.StreamRefusal("acme", "blobs"); !errors.As(err, &refused) {
				t.Fatalf("stream open of a record this node does not serve = %v, want *database.SingleWriterBackendError", err)
			}
			if n := opens.Load(); n != 0 {
				t.Fatalf("the provider store was opened %d times for a refused record", n)
			}
		})
	}
}
