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

package server

import (
	"bytes"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/sqlitevfs"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// TestSQLiteTransactionWrappers_Unwrap: the admission gate and the key
// guard both unwrap to the service they decorate, so the lock service
// reaches the base TransactionService through them (go-qrdb#1088).
func TestSQLiteTransactionWrappers_Unwrap(t *testing.T) {
	inner := service.NewTransactionService(nil, 1)
	var tx service.TransactionServicer = &sqliteAdmitTxn{TransactionServicer: sqlitevfs.GuardTxn(inner)}
	for range 2 {
		u, ok := tx.(service.TransactionUnwrapper)
		if !ok {
			t.Fatalf("%T does not unwrap", tx)
		}
		tx = u.Unwrap()
	}
	if tx != inner {
		t.Fatalf("chain ends at %v, want the TransactionService", tx)
	}
}

// tokenGateHost answers the fencing-token feature gate as a mixed-version
// raft group does: LockCreateRevisionToken is active only when active is set.
type tokenGateHost struct {
	service.Host
	active bool
}

func (h tokenGateHost) FeatureEnabled(_ uint64, f feature.Feature) bool {
	if f == featuregate.LockCreateRevisionToken {
		return h.active
	}
	return true
}

var _ service.FeatureGatedHost = tokenGateHost{}

// tokenGateDataPlane is newLockDataPlane over a host gating the token field.
func tokenGateDataPlane(t *testing.T, active bool) (storage.Storage, *DatabaseServices) {
	t.Helper()
	stg := memory.NewStorage()
	hub := watch.NewHub()
	eng, err := engine.NewMVCCEngine(stg, engine.WithMVCCLessor(lease.NewLessor()), engine.WithMVCCWatchHub(hub))
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	local := backend.NewLocalBackend(eng)
	t.Cleanup(func() { _ = local.Close() })
	host := tokenGateHost{Host: local, active: active}
	kv := service.NewKVService(host, shard.ShardKV)
	return stg, &DatabaseServices{
		Name:        lockTestDB,
		ShardID:     shard.ShardKV,
		KV:          kv,
		MVCC:        service.NewMVCCKVService(host, shard.ShardKV),
		Batch:       service.NewBatchService(host, shard.ShardKV),
		Transaction: service.NewTransactionService(host, shard.ShardKV),
		Lease:       service.NewLeaseService(host, shard.ShardKV),
		Watch:       service.NewWatchService(hub),
	}
}

// storedTokenField reports whether any stored value carries fencing_token.
func storedTokenField(t *testing.T, stg storage.Storage) bool {
	t.Helper()
	keys, err := stg.List(nil)
	if err != nil {
		t.Fatalf("storage List: %v", err)
	}
	for _, k := range keys {
		v, err := stg.Get(k)
		if err != nil {
			continue
		}
		if bytes.Contains(v, []byte(`"fencing_token"`)) {
			return true
		}
	}
	return false
}

// TestSQLiteAdmission_LockKeepsTokenFieldWhileGateInactive: the registry's
// lock service over the SQLite-admitted transaction chain still finds the
// fencing-token gate. While LockCreateRevisionToken is inactive the lock
// record keeps fencing_token, which older replicas read (go-qrdb#1088);
// once active the field is retired.
func TestSQLiteAdmission_LockKeepsTokenFieldWhileGateInactive(t *testing.T) {
	for _, active := range []bool{false, true} {
		stg, svcs := tokenGateDataPlane(t, active)
		dbReg := NewDatabaseServiceRegistry(lockTestDB)
		dbReg.Register(lockTestDB, svcs)
		reg := NewRESTServiceRegistry(dbReg, nil, tenantid.System,
			WithTenantServicer(&isolationTenantServicer{isolation: tenant.IsolationPrefix}))
		rr, ok := reg.(*restServiceRegistry)
		if !ok {
			t.Fatalf("registry is %T, want *restServiceRegistry", reg)
		}
		rr.sqliteAdm = (&admitFakes{allowed: true}).admission()

		txn, err := rr.TransactionService(lockTenantA, lockTestDB)
		if err != nil {
			t.Fatalf("TransactionService: %v", err)
		}
		if _, gated := txn.(*sqliteAdmitTxn); !gated {
			t.Fatalf("transaction servicer %T is not SQLite-admitted", txn)
		}
		locks, err := rr.LockService(lockTenantA, lockTestDB)
		if err != nil {
			t.Fatalf("LockService: %v", err)
		}
		if _, err := locks.TryLock(t.Context(), "k", "holder", 30*time.Second, false); err != nil {
			t.Fatalf("TryLock (gate active %v): %v", active, err)
		}
		if got := storedTokenField(t, stg); got == active {
			t.Fatalf("gate active %v: lock record carries fencing_token = %v, want %v", active, got, !active)
		}
	}
}
