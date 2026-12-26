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
	"errors"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/sqlitevfs"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// restoreNamedDB is a database of tenant A that no service set is registered
// under: the shared and volume stores serve it as a view of the set
// registered under lockTestDB, the default.
const restoreNamedDB = "orders"

// restoreNamedCatalog reports restoreNamedDB and the default as tenant A's
// databases.
type restoreNamedCatalog struct{}

func (restoreNamedCatalog) DatabaseExists(tenantID, name string) (bool, error) {
	return tenantID == lockTenantA && (name == restoreNamedDB || name == lockTestDB), nil
}

// restoreNamedScenes builds, per isolation mode, a registry serving tenant A
// the default database and restoreNamedDB.
var restoreNamedScenes = map[string]func(*testing.T) service.Registry{
	"prefix": func(t *testing.T) service.Registry {
		return prefixLockSceneWith(t, &isolationTenantServicer{isolation: tenant.IsolationPrefix},
			WithDatabaseCatalog(restoreNamedCatalog{})).registry
	},
	"volume": func(t *testing.T) service.Registry {
		return volumeLockSceneWith(t, &isolationTenantServicer{isolation: tenant.IsolationVolume},
			WithDatabaseCatalog(restoreNamedCatalog{})).registry
	},
	"raft": restoreNamedRaftRegistry,
}

// restoreNamedRaftRegistry serves each of tenant A's two databases from its
// own dedicated shard.
func restoreNamedRaftRegistry(t *testing.T) service.Registry {
	t.Helper()
	_, appdb := newLockDataPlane(t, lockTestDB)
	_, orders := newLockDataPlane(t, restoreNamedDB)
	f := &RaftBackendFactory{
		host:       &quicraft.Host{},
		barrierReg: &seal.BarrierRegistry{},
		dbInfo:     staticRaftInfo{},
		logger:     volTestLogger(),
		shards:     make(map[raftShardKey]*raftShard),
	}
	f.shards[raftShardKey{tenantID: lockTenantA, database: lockTestDB}] = &raftShard{services: appdb}
	f.shards[raftShardKey{tenantID: lockTenantA, database: restoreNamedDB}] = &raftShard{services: orders}
	dbReg := NewDatabaseServiceRegistry(lockTestDB)
	dbReg.Register(lockTestDB, appdb)
	return NewRESTServiceRegistry(dbReg, nil, tenantid.System,
		WithTenantServicer(&isolationTenantServicer{isolation: tenant.IsolationRaft}),
		withRaftBackendFactory(f),
	)
}

// restoreStoreIn opens the SQLite database wiringDB stored in database db.
func restoreStoreIn(t *testing.T, reg service.Registry, db string) *wiringStore {
	t.Helper()
	mvccSvc, err := reg.MVCCService(lockTenantA, db)
	if err != nil {
		t.Fatalf("MVCCService(%s): %v", db, err)
	}
	txnSvc, err := reg.TransactionService(lockTenantA, db)
	if err != nil {
		t.Fatalf("TransactionService(%s): %v", db, err)
	}
	kv, ok := mvccSvc.(sqlitevfs.ServiceKV)
	if !ok {
		t.Fatalf("MVCC servicer %T is not a sqlitevfs.ServiceKV", mvccSvc)
	}
	txn, ok := txnSvc.(sqlitevfs.ServiceTxn)
	if !ok {
		t.Fatalf("transaction servicer %T is not a sqlitevfs.ServiceTxn", txnSvc)
	}
	backend, err := sqlitevfs.NewServiceBackend(kv, txn)
	if err != nil {
		t.Fatalf("NewServiceBackend: %v", err)
	}
	s, err := sqlitevfs.NewStore(backend, wiringDB)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	return &wiringStore{store: s, backend: backend}
}

// holdWriter takes the writer lock of wiringDB in database db, as `qrdb
// sqlite` does, and returns its release.
func holdWriter(t *testing.T, reg service.Registry, db string) func() error {
	t.Helper()
	locks, err := reg.LockService(lockTenantA, db)
	if err != nil {
		t.Fatalf("LockService(%s): %v", db, err)
	}
	writer, err := sqlitevfs.NewLockServiceWriter(locks, "cli-writer-"+db, time.Minute)
	if err != nil {
		t.Fatalf("NewLockServiceWriter: %v", err)
	}
	key, err := sqlitevfs.WriterLockKey(wiringDB)
	if err != nil {
		t.Fatalf("WriterLockKey: %v", err)
	}
	token, err := writer.Acquire(t.Context(), key)
	if err != nil {
		t.Fatalf("Acquire in %s: %v", db, err)
	}
	return func() error { return writer.Release(t.Context(), key, token) }
}

// TestRESTRegistryRestore_NamedDatabaseLocksItsOwnWriters: a restore of a
// named database takes the writer lock of that database, in every isolation
// mode. A writer of the restored database excludes the restore; a writer of
// another database holding the same SQLite name does not, and that
// database's data is left as it was.
func TestRESTRegistryRestore_NamedDatabaseLocksItsOwnWriters(t *testing.T) {
	for name, build := range restoreNamedScenes {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			reg := build(t)
			restoreStoreIn(t, reg, lockTestDB).restoreCommit(t, 0x55, 0x66)
			rev := restoreStoreIn(t, reg, restoreNamedDB).restoreCommit(t, 0x11, 0x22)
			restoreStoreIn(t, reg, restoreNamedDB).restoreCommit(t, 0x33, 0x44)
			mvccSvc, err := reg.MVCCService(lockTenantA, restoreNamedDB)
			if err != nil {
				t.Fatalf("MVCCService: %v", err)
			}
			restore := func(force bool) (*service.RestoreRevisionResult, error) {
				return mvccSvc.RestoreToRevision(ctx, &service.RestoreRevisionRequest{Revision: rev, Prefix: "sqlite/", Force: force})
			}

			release := holdWriter(t, reg, restoreNamedDB)
			res, err := restore(false)
			if err != nil {
				t.Fatalf("RestoreToRevision: %v", err)
			}
			if res.Conflicted == 0 || res.Applied != 0 {
				t.Fatalf("restore under its database's writer lock conflicted %d applied %d, want >0 and 0", res.Conflicted, res.Applied)
			}
			if _, err := restore(true); !errors.Is(err, sqlitevfs.ErrBusy) {
				t.Fatalf("forced restore under its database's writer lock err = %v, want ErrBusy", err)
			}
			restoreStoreIn(t, reg, restoreNamedDB).assertPages(t, 0x33, 0x44)
			if err := release(); err != nil {
				t.Fatalf("Release: %v", err)
			}

			releaseOther := holdWriter(t, reg, lockTestDB)
			res, err = restore(false)
			if err != nil {
				t.Fatalf("RestoreToRevision beside another database's writer: %v", err)
			}
			if res.Conflicted != 0 || res.Applied == 0 {
				t.Fatalf("restore beside another database's writer conflicted %d applied %d, want 0 and >0", res.Conflicted, res.Applied)
			}
			restoreStoreIn(t, reg, restoreNamedDB).assertPages(t, 0x11, 0x22)
			restoreStoreIn(t, reg, lockTestDB).assertPages(t, 0x55, 0x66)
			if err := releaseOther(); err != nil {
				t.Fatalf("the other database's writer lost its lock to the restore: %v", err)
			}
			// The restore released the lock it took: the restored database's
			// writer takes it again.
			if err := holdWriter(t, reg, restoreNamedDB)(); err != nil {
				t.Fatalf("Release after restore: %v", err)
			}
		})
	}
}
