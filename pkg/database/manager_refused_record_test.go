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
		database.WithObjectStorageMarkerCheck(objstoredb.OwnerMarkerHeld),
	)
}

// TestManager_DropRefusedRecord: a record whose backend this node does not
// serve is registered with its typed refusal -- its store never opened -- and
// dropping it completes through the normal reclaim: the bucket holds no
// object, no format marker and no owner marker, and the release ledger is
// empty. It runs standalone and in raft mode, because only raft mode wires a
// keyspace reclaimer here.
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
