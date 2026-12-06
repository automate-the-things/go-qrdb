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

package database_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/database/objstoredb"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// refusedRecordNode is the node identity of the Manager that loads a record
// it does not serve: an objstore record written without an owner node, which
// a node with an identity refuses (single-writer backend).
const refusedRecordNode = "node-b"

// countingObjstoreFactory is the objstore backend factory with an opener that
// counts every store open, so a test can prove a refused record never reaches
// its provider.
func countingObjstoreFactory(opens *atomic.Int32) database.BackendFactory {
	return database.NewEmbeddedBackendFactory(
		database.WithObjectStorage(func(cfg database.DatabaseConfig) (storage.Storage, error) {
			opens.Add(1)
			return objstoredb.Open(cfg)
		}),
		database.WithObjectStorageValidator(objstoredb.ValidateSettings),
		database.WithObjectStorageNamespace(objstoredb.Namespace),
		database.WithObjectStorageMarkerRelease(objstoredb.ReleaseOwnerMarker),
		database.WithObjectStorageMarkerCheck(objstoredb.OwnerMarkerHeld),
	)
}

// TestManager_DropRefusedRecord: a record whose backend this node does not
// serve is registered with its typed refusal -- its store never opened -- and
// dropping it completes through the normal reclaim: the bucket holds no
// object, no format marker and no owner marker, and the release ledger is
// empty (go-qrdb#1600). Standalone and raft (ruling 1350).
func TestManager_DropRefusedRecord(t *testing.T) {
	for _, mode := range objstoreDropModes(false) {
		t.Run(mode.name, func(t *testing.T) {
			r := newDropRig(t, mode)
			ctx := context.Background()

			first := r.manager()
			r.create(first)
			r.stop(first)

			var opens atomic.Int32
			opts := []database.ManagerOption{database.WithBackendFactory(countingObjstoreFactory(&opens))}
			if r.reclaimer != nil {
				opts = append(opts, database.WithKeyspaceReclaimer(r.reclaimer))
			}
			next := databasetest.NewManager(nil, r.dataDir, opts...)
			t.Cleanup(func() { _ = next.Close() })
			if r.claimer != nil {
				next.SetShardIDClaimer(r.claimer)
			}
			next.SetLocalNode(refusedRecordNode)
			if err := next.OpenAll(ctx); err != nil {
				t.Fatalf("OpenAll: %v", err)
			}

			db, err := next.GetIgnoringFence("blobs")
			if err != nil {
				t.Fatalf("GetIgnoringFence: %v; the refused record must stay registered so it can be dropped", err)
			}
			var refused *database.SingleWriterBackendError
			if !errors.As(db.OpenRefusal(), &refused) {
				t.Fatalf("OpenRefusal = %v, want *database.SingleWriterBackendError", db.OpenRefusal())
			}
			if db.Status() != database.StatusError {
				t.Fatalf("status = %s, want %s", db.Status(), database.StatusError)
			}
			if _, err := db.Backend().Get(ctx, []byte("key")); !errors.As(err, &refused) {
				t.Fatalf("read of a refused record = %v, want *database.SingleWriterBackendError", err)
			}
			if again, err := next.Open(ctx, "", "blobs"); err != nil || again != db {
				t.Fatalf("Open of a refused record = %v, %v; want the registered refused database", again, err)
			}
			if n := opens.Load(); n != 0 {
				t.Fatalf("the provider store was opened %d times for a record this node does not serve", n)
			}

			if err := next.Drop(ctx, "blobs"); err != nil {
				t.Fatalf("Drop of a refused record: %v", err)
			}
			r.requireReleased()
			if _, err := next.GetIgnoringFence("blobs"); err == nil {
				t.Fatal("the dropped record is still registered")
			}
		})
	}
}
