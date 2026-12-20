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
	"io"
	"log/slog"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// xferViews serves one database's views, as the server's registry does for
// a database on its own shard.
type xferViews struct {
	mvcc    service.MVCCKVServicer
	mvccErr error
	kv      service.KVServicer
	leases  service.LeaseServicer
}

func (v *xferViews) MVCCService(string, string) (service.MVCCKVServicer, error) {
	return v.mvcc, v.mvccErr
}

func (v *xferViews) KVService(string, string) (service.KVServicer, error) { return v.kv, nil }

func (v *xferViews) LeaseService(string, string) (service.LeaseServicer, error) {
	return v.leases, nil
}

// xferTenants answers the one tenant the views tests move.
type xferTenants struct{}

func (xferTenants) GetTenant(_ context.Context, id string) (*tenant.TenantInfo, error) {
	return &tenant.TenantInfo{ID: id, Name: id, IsolationType: tenant.IsolationRaft}, nil
}

func (xferTenants) CreateTenant(context.Context, string, string, tenant.IsolationType, ...tenant.CreateTenantOption) (*tenant.TenantInfo, error) {
	return nil, errors.New("not used")
}

// mvccShardViews returns the views of a dedicated raft shard served by a
// real MVCC engine: the namespace prefix is empty.
func mvccShardViews(t *testing.T) *xferViews {
	t.Helper()
	stg, err := lifecycle.NewLocalStorage(database.BackendMemory, t.TempDir(), nil, qrdbconfig.StorageConfig{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stg.Close() })
	eng, err := lifecycle.NewLocalEngine(database.BackendMemory, stg, nil, lease.NewLessor())
	if err != nil {
		t.Fatal(err)
	}
	host := backend.NewLocalBackend(eng)
	return &xferViews{
		mvcc:   service.NewMVCCKVService(host, 1, service.WithDedicatedKeyspace()),
		kv:     service.NewKVService(host, 1),
		leases: service.NewLeaseService(host, 1),
	}
}

// xferStore returns a transfer store over a fresh manager holding the
// tenant's database "orders", reading and writing through views.
func xferStore(t *testing.T, views service.TenantDatabaseViews, seed bool) *service.TenantTransferStore {
	t.Helper()
	mgr := databasetest.NewManager(slog.New(slog.NewTextHandler(io.Discard, nil)), t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })
	if seed {
		if _, err := mgr.Create(database.DatabaseConfig{TenantID: "acme", Name: "orders", Backend: database.BackendMemory}); err != nil {
			t.Fatalf("create orders: %v", err)
		}
	}
	store := service.NewTenantTransferStore(mgr, xferTenants{})
	store.SetDatabaseViews(views)
	return store
}

// moveOrders snapshots acme/orders from src and restores it through dst.
func moveOrders(t *testing.T, src, dst service.TenantDatabaseViews) {
	t.Helper()
	ctx := context.Background()
	snap, err := xferStore(t, src, true).SnapshotTenantDatabase(ctx, "acme", "orders")
	if err != nil {
		t.Fatalf("SnapshotTenantDatabase: %v", err)
	}
	if err := xferStore(t, dst, false).RestoreTenantDatabase(ctx, "acme", "orders", snap); err != nil {
		t.Fatalf("RestoreTenantDatabase: %v", err)
	}
}

// TestTenantTransferStore_DedicatedShardKeepsKeysBeginningWithFF: on a
// dedicated raft shard the namespace prefix is empty, so a key beginning
// with 0xff is at the top of the whole store. The snapshot carries it, and
// the restored shard holds it.
func TestTenantTransferStore_DedicatedShardKeepsKeysBeginningWithFF(t *testing.T) {
	ctx := tenant.WithTenantID(context.Background(), "acme")
	src, dst := mvccShardViews(t), mvccShardViews(t)
	want := map[string]string{"a": "1", "\xff\x01tail": "2", "\xff\xff\xff": "3"}
	for k, v := range want {
		if err := src.kv.Put(ctx, k, []byte(v)); err != nil {
			t.Fatalf("put %q: %v", k, err)
		}
	}
	moveOrders(t, src, dst)
	for k, v := range want {
		got, err := dst.kv.Get(ctx, k)
		if err != nil || string(got) != v {
			t.Fatalf("restored %q = %q, %v; want %q", k, got, err, v)
		}
	}
}

// TestTenantTransferStore_KVOnlyNodeFallsBackToKV: a node whose state
// machine is not MVCC (--sm pebble) still installs an MVCC handle, which
// refuses every read with *MVCCBackendRequiredError; a dedicated KV-only
// store refuses the handle itself with *CapabilityUnsupportedError. Both
// move the database through its KV view.
func TestTenantTransferStore_KVOnlyNodeFallsBackToKV(t *testing.T) {
	kvOnly := func(t *testing.T, refuseHandle bool) *xferViews {
		t.Helper()
		host := newLocalHost()
		t.Cleanup(func() { _ = host.Close() })
		v := &xferViews{kv: service.NewKVService(host, 1), leases: service.NewLeaseService(host, 1)}
		if refuseHandle {
			v.mvccErr = &service.CapabilityUnsupportedError{Message: "mvcc reads"}
		} else {
			v.mvcc = service.NewMVCCKVService(host, 1, service.WithDedicatedKeyspace())
		}
		return v
	}
	for _, refuseHandle := range []bool{false, true} {
		ctx := tenant.WithTenantID(context.Background(), "acme")
		src, dst := kvOnly(t, refuseHandle), kvOnly(t, refuseHandle)
		if err := src.kv.Put(ctx, "k", []byte("v")); err != nil {
			t.Fatalf("put: %v", err)
		}
		moveOrders(t, src, dst)
		if got, err := dst.kv.Get(ctx, "k"); err != nil || string(got) != "v" {
			t.Fatalf("refuseHandle=%v: restored k = %q, %v", refuseHandle, got, err)
		}
	}
}
