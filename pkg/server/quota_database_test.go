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
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

const (
	sizedTenant = "acme"
	sizedLimit  = 100
)

// sizedDatabases returns a function that resolves a database of a tenant whose
// databases are limited to sizedLimit bytes each, and the accountant.
func sizedDatabases(t *testing.T, storageLimit int64) (func(db string) *DatabaseServices, *quota.Accountant) {
	t.Helper()
	acct, _ := newTestAccountant(t, nil)
	reg, ok := NewRESTServiceRegistry(NewDatabaseServiceRegistry("default"), nil, tenantid.System,
		withQuotaAccountant(acct)).(*restServiceRegistry)
	if !ok {
		t.Fatal("NewRESTServiceRegistry did not return a *restServiceRegistry")
	}
	info := &tenant.TenantInfo{ID: sizedTenant, Quotas: &quota.Quotas{
		MaxStorageBytes:      new(storageLimit),
		MaxDatabaseSizeBytes: new(int64(sizedLimit)),
	}}
	return func(db string) *DatabaseServices {
		kv := newMockKVService()
		return reg.applyQuota(&DatabaseServices{
			Name:        db,
			KV:          kv,
			Batch:       &countingBatch{},
			Transaction: &countingTxService{},
			TimeSeries:  &countingTS{},
			Vector:      &countingVec{},
			Collection:  service.NewCollectionService(kv),
		}, sizedTenant, info)
	}, acct
}

// sizedWrites writes more than half of sizedLimit, and less than all of it,
// through each engine. n makes the written key a new one.
var sizedWrites = []struct {
	engine string
	write  func(ctx context.Context, s *DatabaseServices, n string) error
}{
	{"key-value", func(ctx context.Context, s *DatabaseServices, n string) error {
		return s.KV.Put(ctx, "k"+n, make([]byte, 60))
	}},
	{"batch", func(ctx context.Context, s *DatabaseServices, _ string) error {
		_, err := s.Batch.Execute(ctx, []service.Op{putOp(60)})
		return err
	}},
	{"transaction", func(ctx context.Context, s *DatabaseServices, _ string) error {
		_, err := s.Transaction.Execute(ctx, nil, []service.Op{putOp(60)}, nil)
		return err
	}},
	{"collection", func(ctx context.Context, s *DatabaseServices, n string) error {
		if _, err := s.Collection.CreateCollection(ctx, &service.CreateCollectionRequest{Database: "db", Name: "c" + n}); err != nil {
			return err
		}
		_, err := s.Collection.InsertDocument(ctx, &service.InsertDocumentRequest{
			Database: "db", Collection: "c" + n,
			Document: map[string]interface{}{"v": strings.Repeat("x", 55)},
		})
		return err
	}},
	{"time-series", func(ctx context.Context, s *DatabaseServices, _ string) error {
		return s.TimeSeries.Write(ctx, strings.Repeat("m", 55), 1, time.Unix(1, 0), nil)
	}},
	{"vector", func(ctx context.Context, s *DatabaseServices, _ string) error {
		_, err := s.Vector.UpsertVector(ctx, &service.UpsertVectorRequest{Vector: make([]float32, 15)})
		return err
	}},
}

// requireDatabaseFull fails the test unless err refuses a write for the size
// of its database.
func requireDatabaseFull(t *testing.T, err error) {
	t.Helper()
	var exceeded *quota.ExceededError
	if !errors.As(err, &exceeded) || exceeded.Resource != quota.ResourceDatabaseSizeBytes || exceeded.Limit != sizedLimit {
		t.Fatalf("write above the database's limit = %v, want *quota.ExceededError for database_size_bytes", err)
	}
}

func TestDatabaseSize_WriteAboveTheLimitRefused(t *testing.T) {
	for _, tc := range sizedWrites {
		t.Run(tc.engine, func(t *testing.T) {
			open, acct := sizedDatabases(t, 10*sizedLimit)
			if err := tc.write(t.Context(), open("one"), "1"); err != nil {
				t.Fatalf("write below the limit: %v", err)
			}
			used := acct.Usage(sizedTenant)
			if used <= 0 {
				t.Fatalf("the tenant's account holds %d bytes after a write", used)
			}
			requireDatabaseFull(t, tc.write(t.Context(), open("one"), "2"))
			if got := acct.Usage(sizedTenant); got != used {
				t.Fatalf("the refused write left the tenant's account at %d, want %d", got, used)
			}
		})
	}
}

func TestDatabaseSize_HeldWithoutAStorageLimit(t *testing.T) {
	open, acct := sizedDatabases(t, -1)
	if err := open("one").KV.Put(t.Context(), "a", make([]byte, 60)); err != nil {
		t.Fatalf("write below the limit: %v", err)
	}
	requireDatabaseFull(t, open("one").KV.Put(t.Context(), "b", make([]byte, 60)))
	if got := acct.Usage(sizedTenant); got != 0 {
		t.Fatalf("a tenant without a storage limit has %d bytes counted", got)
	}
}

func TestDatabaseSize_TenantRefusalReservesNothing(t *testing.T) {
	open, _ := sizedDatabases(t, 50)
	var exceeded *quota.ExceededError
	err := open("one").KV.Put(t.Context(), "a", make([]byte, 60))
	if !errors.As(err, &exceeded) || exceeded.Resource != quota.ResourceStorageBytes {
		t.Fatalf("write above the tenant's limit = %v, want a storage refusal", err)
	}
	acct := open("one").KV.(*quotaKVService).acct.(databaseAccount)
	if err := acct.acct.ReserveDatabase(t.Context(), sizedTenant, acct.database, sizedLimit, sizedLimit); err != nil {
		t.Fatalf("the refused write is counted on the database: %v", err)
	}
}

func TestDatabaseSize_AnotherDatabaseStillWrites(t *testing.T) {
	for _, tc := range sizedWrites {
		t.Run(tc.engine, func(t *testing.T) {
			open, _ := sizedDatabases(t, 10*sizedLimit)
			if err := tc.write(t.Context(), open("one"), "1"); err != nil {
				t.Fatalf("write below the limit: %v", err)
			}
			requireDatabaseFull(t, tc.write(t.Context(), open("one"), "2"))
			if err := tc.write(t.Context(), open("two"), "1"); err != nil {
				t.Fatalf("write to another database: %v", err)
			}
		})
	}
}

// sizeKeeper is the part of the tenant service that keeps the sizes of a
// tenant's databases.
type sizeKeeper interface {
	tenant.TenantServicer
	ChangeDatabaseSizes(ctx context.Context, tenantID string, changes map[string]quota.DatabaseSizeChange) (map[string]int64, error)
}

// sizedNode is one run of a node whose databases share a store: its own
// accountant over a tenant service and a manager that outlive it.
type sizedNode struct {
	*Server
	acct *quota.Accountant
	svc  service.DatabaseServicer
	reg  *restServiceRegistry
	info *tenant.TenantInfo
}

func startSizedNode(t *testing.T, tenants sizeKeeper, mgr *database.Manager) *sizedNode {
	t.Helper()
	record := func(ctx context.Context, id string) (*tenant.TenantInfo, error) { return tenants.GetTenant(ctx, id) }
	acct, err := quota.NewAccountant(quota.AccountantConfig{
		Quotas: func(ctx context.Context, id string) (*quota.Quotas, error) {
			info, err := record(ctx, id)
			if err != nil {
				return nil, err
			}
			return info.Quotas, nil
		},
		Flush: func(ctx context.Context, id string, delta int64) error { return nil },
		DatabaseSizes: func(ctx context.Context, id string) (map[string]int64, error) {
			info, err := record(ctx, id)
			if err != nil {
				return nil, err
			}
			return info.DatabaseSizes, nil
		},
		FlushDatabases: tenants.ChangeDatabaseSizes,
	})
	if err != nil {
		t.Fatalf("NewAccountant: %v", err)
	}
	n := &sizedNode{acct: acct, svc: service.NewDatabaseService(mgr)}
	n.Server = New(testConfig(t, false, false), newMockKVService(), &mockAdminService{},
		WithDatabaseServiceRegistry(NewDatabaseServiceRegistry("default")),
		WithDatabaseManager(mgr), WithDatabaseService(n.svc),
		WithTenantService(tenants), WithQuotaAccountant(acct))
	n.wireSQLiteDropRelease()
	n.reg = newRESTRegistry(n.opts.dbRegistry, nil, tenantid.System, n.restRegistryOptions()...)
	if n.info, err = tenants.GetTenant(t.Context(), lockTenantA); err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	return n
}

// put writes 60 bytes and the key to db through the view a request gets.
func (n *sizedNode) put(t *testing.T, db, key string) error {
	t.Helper()
	view := n.reg.applyQuota(&DatabaseServices{Name: db, KV: newMockKVService()}, lockTenantA, n.info)
	return view.KV.Put(t.Context(), key, make([]byte, 60))
}

// sizedTenants returns a tenant service holding a tenant whose databases are
// limited to sizedLimit bytes each, and a manager with its databases one and
// two.
func sizedTenants(t *testing.T) (sizeKeeper, *database.Manager) {
	t.Helper()
	tenants, ok := newNoSealTenantService(t, tenant.IsolationPrefix).(sizeKeeper)
	if !ok {
		t.Fatal("the tenant service keeps no database sizes")
	}
	if _, err := tenants.UpdateQuotas(tenant.WithInternalCall(t.Context()), lockTenantA, &quota.Quotas{
		MaxStorageBytes:      new(int64(10 * sizedLimit)),
		MaxDatabaseSizeBytes: new(int64(sizedLimit)),
	}); err != nil {
		t.Fatalf("UpdateQuotas: %v", err)
	}
	mgr := databasetest.NewManager(etcdPathLogger(), t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })
	for _, db := range []string{"one", "two"} {
		createSized(t, mgr, db)
	}
	return tenants, mgr
}

func createSized(t *testing.T, mgr *database.Manager, db string) {
	t.Helper()
	ctx := tenant.WithTenantID(t.Context(), lockTenantA)
	if _, err := mgr.CreateForTenant(ctx, database.DatabaseConfig{
		TenantID: lockTenantA, Name: db, Backend: database.BackendMemory,
	}); err != nil {
		t.Fatalf("CreateForTenant(%s): %v", db, err)
	}
}

func TestDatabaseSize_SharedStoreHeldAfterARestart(t *testing.T) {
	tenants, mgr := sizedTenants(t)
	before := startSizedNode(t, tenants, mgr)
	if err := before.put(t, "one", "a"); err != nil {
		t.Fatalf("write below the limit: %v", err)
	}
	before.acct.Flush(t.Context())

	after := startSizedNode(t, tenants, mgr)
	requireDatabaseFull(t, after.put(t, "one", "b"))
	if err := after.put(t, "two", "b"); err != nil {
		t.Fatalf("write to another database: %v", err)
	}
}

func TestDatabaseSize_DroppedDatabaseLeavesNoCount(t *testing.T) {
	tenants, mgr := sizedTenants(t)
	n := startSizedNode(t, tenants, mgr)
	for _, db := range []string{"one", "two"} {
		if err := n.put(t, db, "a"); err != nil {
			t.Fatalf("write to %s: %v", db, err)
		}
	}
	n.acct.Flush(t.Context())

	if err := n.svc.DropForTenant(tenant.WithTenantID(t.Context(), lockTenantA), "one"); err != nil {
		t.Fatalf("DropForTenant: %v", err)
	}
	n.acct.Flush(t.Context())
	info, err := tenants.GetTenant(t.Context(), lockTenantA)
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	if len(info.DatabaseSizes) != 1 {
		t.Fatalf("sizes on the record = %v, want the one of the database that is left", info.DatabaseSizes)
	}
	requireDatabaseFull(t, n.put(t, "two", "b"))

	createSized(t, mgr, "one")
	if err := n.put(t, "one", "b"); err != nil {
		t.Fatalf("write to the database created again: %v", err)
	}
}

func TestDatabaseAccountRelease_RunsBesideTheNextHook(t *testing.T) {
	acct, _ := newTestAccountant(t, nil)
	var released bool
	hook := databaseAccountRelease{
		acct:        acct,
		incarnation: func(string, string) string { return "" },
		next:        dropHookStub{&released},
	}
	if step := hook.PrepareDrop(t.Context(), tenantid.System, "one"); step == nil {
		t.Fatal("a system database's drop lost the next hook")
	}
	hook.PrepareDrop(t.Context(), sizedTenant, "one")(t.Context())(t.Context())
	if !released {
		t.Fatal("the next hook's release did not run")
	}
}

func TestDatabaseSize_DeleteFreesRoom(t *testing.T) {
	open, _ := sizedDatabases(t, 10*sizedLimit)
	one := open("one")
	if err := one.KV.Put(t.Context(), "a", make([]byte, 60)); err != nil {
		t.Fatalf("write below the limit: %v", err)
	}
	requireDatabaseFull(t, one.KV.Put(t.Context(), "b", make([]byte, 60)))
	if err := one.KV.Delete(t.Context(), "a"); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if err := one.KV.Put(t.Context(), "b", make([]byte, 60)); err != nil {
		t.Fatalf("write after the delete: %v", err)
	}
}
