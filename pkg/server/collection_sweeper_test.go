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
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/homecoord"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// markCollectionDropping rewrites every stored collection record in kv into
// the DROPPING state, entered long ago -- the state a drop that crashed after
// its first write leaves behind.
func markCollectionDropping(t *testing.T, kv *mockKVService) {
	t.Helper()
	marked := 0
	for key, raw := range kv.store {
		if !strings.Contains(key, "__sys:collections/") {
			continue
		}
		var info service.CollectionInfo
		if err := json.Unmarshal(raw, &info); err != nil {
			t.Fatalf("decode %s: %v", key, err)
		}
		info.State = service.CollectionStateDropping
		info.StateSince = time.Now().Add(-time.Hour)
		data, err := json.Marshal(&info)
		if err != nil {
			t.Fatal(err)
		}
		kv.store[key] = data
		marked++
	}
	if marked == 0 {
		t.Fatal("no collection record to mark")
	}
}

// TestCollectionSweeper_FinishesAnAbandonedDrop drives the sweeper through the
// same registry the transports use. A drop that crashed after marking its
// collection DROPPING is finished without anybody re-issuing it.
func TestCollectionSweeper_FinishesAnAbandonedDrop(t *testing.T) {
	ctx := context.Background()
	kv, reg := twoTenantCollectionRegistry(t)
	coll, err := reg.CollectionService(tenantid.System, "appdb")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := coll.CreateCollection(ctx, &service.CreateCollectionRequest{Database: "appdb", Name: "events"}); err != nil {
		t.Fatal(err)
	}
	if _, err := coll.InsertDocument(ctx, &service.InsertDocumentRequest{Database: "appdb", Collection: "events", Document: map[string]interface{}{"k": "v"}}); err != nil {
		t.Fatal(err)
	}
	markCollectionDropping(t, kv)

	sweeper := &collectionSweeper{
		registry: reg,
		targets: func(context.Context) ([]collectionSweepTarget, error) {
			return []collectionSweepTarget{
				{Tenant: tenantid.System, Database: "appdb"},
				// An unresolvable target is skipped, not fatal.
				{Tenant: "no-such-tenant/", Database: "appdb"},
			}, nil
		},
		staleAfter: time.Minute,
		logger:     slog.Default(),
	}
	if got := sweeper.sweepOnce(ctx); got != 1 {
		t.Fatalf("sweepOnce finished %d collections, want 1", got)
	}
	if _, err := coll.GetCollectionInfo(ctx, "appdb", "events"); err == nil {
		t.Fatal("the abandoned drop must be finished")
	}
	for key := range kv.store {
		if strings.Contains(key, "__col:") {
			t.Fatalf("a document survived the swept drop: %s", key)
		}
	}
}

func TestCollectionSweeper_PassesDoNotOverlapAndSurviveEnumerationFailure(t *testing.T) {
	sweeper := &collectionSweeper{
		targets: func(context.Context) ([]collectionSweepTarget, error) {
			return nil, errors.New("tenant store unavailable")
		},
		logger: slog.Default(),
	}
	if got := sweeper.sweepOnce(context.Background()); got != 0 {
		t.Fatalf("a failed enumeration sweeps nothing, got %d", got)
	}
	sweeper.running.Store(true)
	if got := sweeper.sweepOnce(context.Background()); got != 0 {
		t.Fatalf("an overlapping pass must be a no-op, got %d", got)
	}
}

// TestServer_CollectionSweepTargets: the shared store's databases are found
// from its collection work journal, one target per (tenant, database)
// carrying its entries, and not at all on a node that does not lead the
// store. A malformed entry, or one whose key its fields do not derive, is not
// acted on.
func TestServer_CollectionSweepTargets(t *testing.T) {
	ctx := context.Background()
	kv := newMockKVService()
	dbReg := NewDatabaseServiceRegistry("system")
	dbReg.Register("system", &DatabaseServices{KV: kv})
	journal := &collectionWorkJournal{kv: kv, tenant: tenantid.System}
	for _, w := range [][2]string{{"sqldb", "a"}, {"sqldb", "b/with/slashes"}, {"appdb", "c"}} {
		if err := journal.Record(ctx, w[0], w[1]); err != nil {
			t.Fatal(err)
		}
	}
	kv.store[collectionWorkPrefix+"junk"] = []byte("{not json")
	kv.store[collectionWorkPrefix+"system/x/elsewhere"] = []byte(`{"tenant":"system","database":"x","name":"y"}`)

	leads := true
	srv := New(testConfig(t, false, false), kv, &mockAdminService{}, WithDatabaseServiceRegistry(dbReg),
		WithCollectionSweepLeader(func() bool { return leads }))
	targets, err := srv.collectionSweepTargets(ctx)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]int{}
	for _, tgt := range targets {
		if !tgt.journaled() {
			t.Fatalf("unexpected unjournaled target %+v", tgt)
		}
		got[tgt.key()] = len(tgt.work)
	}
	want := map[string]int{tenantid.System + "/sqldb": 2, tenantid.System + "/appdb": 1}
	if len(got) != len(want) || got[tenantid.System+"/sqldb"] != 2 || got[tenantid.System+"/appdb"] != 1 {
		t.Fatalf("targets = %v, want %v", got, want)
	}

	leads = false
	if targets, err := srv.collectionSweepTargets(ctx); err != nil || len(targets) != 0 {
		t.Fatalf("a node that does not lead the store sweeps none of it: %v, %v", targets, err)
	}
}

// TestServer_CollectionSweeperLifecycle starts and stops the sweeper the way
// Start and Stop do, and checks the option overrides the defaults.
func TestServer_CollectionSweeperLifecycle(t *testing.T) {
	cfg := testConfig(t, false, false)
	dbReg := NewDatabaseServiceRegistry("system")
	srv := New(cfg, newMockKVService(), &mockAdminService{},
		WithDatabaseServiceRegistry(dbReg),
		WithCollectionSweep(time.Hour, 2*time.Hour))
	if srv.opts.collectionSweepInterval != time.Hour || srv.opts.collectionStaleAfter != 2*time.Hour {
		t.Fatalf("options not applied: %v %v", srv.opts.collectionSweepInterval, srv.opts.collectionStaleAfter)
	}

	srv.startCollectionSweeper()
	if srv.sweeperCancel == nil {
		t.Fatal("the sweeper did not start")
	}
	srv.Stop()
	if srv.sweeperCancel != nil {
		t.Fatal("Stop must stop the sweeper")
	}

	// A registry-less server has nothing to sweep.
	bare := New(testConfig(t, false, false), newMockKVService(), &mockAdminService{})
	bare.startCollectionSweeper()
	if bare.sweeperCancel != nil {
		t.Fatal("a registry-less server must not start a sweeper")
	}
}

// errWorkStore is what brokenWorkKV fails with.
var errWorkStore = errors.New("work store unavailable")

// brokenWorkKV is a store whose scan or compare-and-delete fails.
type brokenWorkKV struct {
	*mockKVService
	scanErr, settleErr error
}

// Scan implements service.KVServicer.
func (b *brokenWorkKV) Scan(ctx context.Context, prefix string) (map[string][]byte, error) {
	if b.scanErr != nil {
		return nil, b.scanErr
	}
	return b.mockKVService.Scan(ctx, prefix)
}

// CompareAndDelete implements service.KVServicer.
func (b *brokenWorkKV) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	if b.settleErr != nil {
		return false, b.settleErr
	}
	return b.mockKVService.CompareAndDelete(ctx, key, expected)
}

// openHomeSet is a localHomeSource over several homes; one with no engines
// cannot be opened.
type openHomeSet map[string]*DatabaseServices

// OpenHomeServices implements localHomeSource.
func (h openHomeSet) OpenHomeServices(_ context.Context, tenantID string) (*DatabaseServices, func(), error) {
	if h[tenantID] == nil {
		return nil, nil, errHomeSealed
	}
	return h[tenantID], func() {}, nil
}

// HomeServices implements localHomeSource.
func (h openHomeSet) HomeServices(tenantID string) (*DatabaseServices, error) {
	if h[tenantID] == nil {
		return nil, errHomeSealed
	}
	return h[tenantID], nil
}

// SweepServices implements localHomeSource.
func (h openHomeSet) SweepServices(tenantID string) *DatabaseServices { return h[tenantID] }

// PeekHomeServices implements localHomeSource.
func (h openHomeSet) PeekHomeServices(ctx context.Context, tenantID string) (*DatabaseServices, func(), error) {
	return h.OpenHomeServices(ctx, tenantID)
}

// OpenHomes implements localHomeSource.
func (h openHomeSet) OpenHomes() []string {
	ids := make([]string, 0, len(h))
	for id := range h {
		ids = append(ids, id)
	}
	return ids
}

// TestServer_HomeSweepTargets: each open home of a barrier tenant yields its
// own tenant's work. A home that cannot be read does not stop the others, and
// neither another tenant's entry in a home nor the home of a tenant that is
// not barrier isolated is acted on.
func TestServer_HomeSweepTargets(t *testing.T) {
	now := time.Now()
	reg := newVolumePooledRegistry(t)
	homecoord.SetHomeServices(reg, openHomeSet{
		"b1":     journalStore(t, now, [2]string{"b1", "orders"}, [2]string{"b2", "orders"}),
		"b2":     journalStore(t, now, [2]string{"b2", "ledger"}),
		"sealed": nil,
		"broken": {KV: &brokenWorkKV{mockKVService: newMockKVService(), scanErr: errWorkStore}},
		"vol":    journalStore(t, now, [2]string{"vol", "orders"}),
	})
	tenants := &listFnServicer{fn: func(context.Context) ([]tenant.TenantInfo, error) {
		out := []tenant.TenantInfo{{ID: "vol", IsolationType: tenant.IsolationVolume}}
		for _, id := range []string{"b1", "b2", "sealed", "broken"} {
			out = append(out, tenant.TenantInfo{ID: id, IsolationType: tenant.IsolationBarrier})
		}
		return out, nil
	}}
	srv := New(testConfig(t, false, false), newMockKVService(), &mockAdminService{},
		WithBarrierRegistry(reg), WithTenantService(tenants))
	targets, err := srv.collectionSweepTargets(context.Background())
	if err != nil {
		t.Fatalf("collectionSweepTargets: %v", err)
	}
	got := map[string]int{}
	for _, tgt := range targets {
		got[tgt.key()] += len(tgt.work)
	}
	if len(got) != 2 || got["b1/orders"] != 1 || got["b2/ledger"] != 1 {
		t.Errorf("targets = %v, want b1/orders and b2/ledger", got)
	}
}

// TestServer_CollectionSweepTargets_StoreErrors: a journal that cannot be read
// in the shared store or in a started volume Host fails the pass, a Host with
// no engines is passed over, and an unknown tenant's entry is removed only
// once it is stale.
func TestServer_CollectionSweepTargets_StoreErrors(t *testing.T) {
	broken := &DatabaseServices{KV: &brokenWorkKV{mockKVService: newMockKVService(), scanErr: errWorkStore}}
	targetsOf := func(shared, host *DatabaseServices) ([]collectionSweepTarget, error) {
		dbReg := NewDatabaseServiceRegistry("system")
		dbReg.Register("system", shared)
		hosts := &TenantHostRegistry{hosts: map[string]*tenantHost{"vol": {services: host}, "starting": {}}}
		return New(testConfig(t, false, false), newMockKVService(), &mockAdminService{},
			WithDatabaseServiceRegistry(dbReg), WithTenantHostRegistry(hosts),
			WithTenantService(&mockTenantServicer{})).collectionSweepTargets(context.Background())
	}
	if _, err := targetsOf(broken, nil); !errors.Is(err, errWorkStore) {
		t.Errorf("a shared store that cannot be read = %v, want errWorkStore", err)
	}
	if _, err := targetsOf(journalStore(t, time.Now()), broken); !errors.Is(err, errWorkStore) {
		t.Errorf("a volume Host that cannot be read = %v, want errWorkStore", err)
	}

	recent := journalStore(t, time.Now(), [2]string{"unlisted", "db"})
	if targets, err := targetsOf(recent, nil); err != nil || len(targets) != 0 {
		t.Errorf("targets of an unknown tenant = %v, %v; want none", targets, err)
	}
	if len(recent.KV.(*mockKVService).store) != 1 {
		t.Error("the recent entry of a tenant not listed yet was removed")
	}
}

// TestServer_CollectionSweepTargets_NodeLocalStore: a database served from its
// own store on this node is swept as its owner's, the system tenant's when the
// record names none, and not while it is being dropped.
func TestServer_CollectionSweepTargets_NodeLocalStore(t *testing.T) {
	mgr, _, db := newObjstoreBarrierDatabase(t, "vault")
	srv := New(testConfig(t, false, false), newMockKVService(), &mockAdminService{}, WithDatabaseManager(mgr))
	targets, err := srv.collectionSweepTargets(context.Background())
	if err != nil || len(targets) != 1 || targets[0].key() != tenantid.System+"/vault" || targets[0].journaled() {
		t.Errorf("targets = %+v, %v; want the system tenant's vault", targets, err)
	}

	// While the database is being dropped its collections are the drop's.
	kv := newMockKVService()
	kv.store[service.DropFenceKey(tenantid.System, "vault")] = []byte(db.Incarnation())
	probed := false
	mgr.SetKeyspaceReclaimer(&probingReclaim{
		KeyspaceReclaimService: service.NewKeyspaceReclaimService(service.ReclaimTarget{KV: kv}),
		probe: func() {
			probed = true
			targets, err = srv.collectionSweepTargets(context.Background())
		},
	})
	if err := mgr.Drop(context.Background(), "vault"); err != nil {
		t.Fatalf("Drop: %v", err)
	}
	if !probed || err != nil || len(targets) != 0 {
		t.Errorf("targets during the drop = %+v, %v (probed %v); want none", targets, err, probed)
	}
}

// TestCollectionSweeper_KeepsWorkItCannotSettle: an entry whose removal fails
// stays for the next pass, which removes it, and a collection service that
// cannot sweep is passed over with its entries kept.
func TestCollectionSweeper_KeepsWorkItCannotSettle(t *testing.T) {
	ctx := context.Background()
	kv := &brokenWorkKV{mockKVService: newMockKVService(), settleErr: errWorkStore}
	if err := (&collectionWorkJournal{kv: kv, tenant: tenantid.System}).Record(ctx, "appdb", "gone"); err != nil {
		t.Fatalf("Record: %v", err)
	}
	dbReg := NewDatabaseServiceRegistry("system")
	dbReg.Register("system", &DatabaseServices{KV: kv, Collection: service.NewCollectionService(kv)})
	srv := New(testConfig(t, false, false), kv, &mockAdminService{}, WithDatabaseServiceRegistry(dbReg))
	sweeper := &collectionSweeper{registry: srv.buildServiceRegistry(), targets: srv.collectionSweepTargets, staleAfter: time.Minute, logger: slog.Default()}
	key := collectionWorkKey(tenantid.System, "appdb", "gone")

	sweeper.sweepOnce(ctx)
	if _, ok := kv.store[key]; !ok {
		t.Fatal("the entry whose removal failed is gone")
	}
	kv.settleErr = nil
	sweeper.sweepOnce(ctx)
	if _, ok := kv.store[key]; ok {
		t.Fatal("the next pass did not settle the entry")
	}

	plain := &collectionSweeper{registry: plainCollectionRegistry{}, logger: slog.Default()}
	if got := plain.sweepTarget(ctx, collectionSweepTarget{Tenant: tenantid.System, Database: "appdb"}); got != 0 {
		t.Errorf("a service that cannot sweep finished %d collections", got)
	}
}

// plainCollectionRegistry resolves a collection service that cannot sweep.
type plainCollectionRegistry struct{ service.Registry }

// CollectionService implements service.Registry.
func (plainCollectionRegistry) CollectionService(string, string) (service.CollectionServicer, error) {
	return struct{ service.CollectionServicer }{}, nil
}

// TestJournaledCollectionService_Refusals: journaled work is resolved only
// against a store this node serves the tenant from, and never past a drop of
// its database.
func TestJournaledCollectionService_Refusals(t *testing.T) {
	ctx := context.Background()
	var notServed *CollectionWorkNotServedError
	var unsupported *service.CapabilityUnsupportedError
	var hostErr *TenantHostError
	started := &TenantHostRegistry{hosts: map[string]*tenantHost{homeTenant: {}}}
	for _, tc := range []struct {
		name      string
		isolation tenant.IsolationType
		hosts     *TenantHostRegistry
		want      any
	}{
		{"raft tenant", tenant.IsolationRaft, nil, &notServed},
		{"volume tenant with no hosts", tenant.IsolationVolume, nil, &notServed},
		{"volume tenant not started", tenant.IsolationVolume, &TenantHostRegistry{}, &notServed},
		{"volume Host unavailable", tenant.IsolationVolume, started, &hostErr},
		{"no collection engine", tenant.IsolationPrefix, nil, &unsupported},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dbReg := NewDatabaseServiceRegistry("system")
			dbReg.Register("system", &DatabaseServices{})
			r := newRESTRegistry(dbReg, nil, tenantid.System, withTenantHostRegistry(tc.hosts),
				WithTenantServicer(&isolationTenantServicer{isolation: tc.isolation}))
			if svc, err := r.journaledCollectionService(homeTenant, "orders"); svc != nil || !errors.As(err, tc.want) {
				t.Errorf("journaledCollectionService = %v, %v; want %T", svc, err, tc.want)
			}
		})
	}

	kv, svcs := sharedCollectionStore()
	mgr := databasetest.NewManager(nil, t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })
	dbReg := NewDatabaseServiceRegistry("system")
	dbReg.Register("system", svcs)
	r := newRESTRegistry(dbReg, nil, tenantid.System, WithRegistryDatabaseManager(mgr))
	if _, err := mgr.Create(database.DatabaseConfig{Name: "orders", Backend: database.BackendMemory}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	var during error
	mgr.SetKeyspaceReclaimer(&probingReclaim{
		KeyspaceReclaimService: service.NewKeyspaceReclaimService(service.ReclaimTarget{KV: kv}),
		probe:                  func() { _, during = r.journaledCollectionService(tenantid.System, "orders") },
	})
	if err := mgr.Drop(ctx, "orders"); err != nil {
		t.Fatalf("Drop: %v", err)
	}
	var dropping *database.DroppingError
	if !errors.As(during, &dropping) {
		t.Errorf("a database being dropped = %v, want DroppingError", during)
	}
	var notFound *database.NotFoundError
	if _, err := r.journaledCollectionService(tenantid.System, "orders"); !errors.As(err, &notFound) {
		t.Errorf("a dropped database = %v, want NotFoundError", err)
	}
}

// probingReclaim runs probe while a drop reclaims the fenced keyspace.
type probingReclaim struct {
	*service.KeyspaceReclaimService
	probe func()
}

// ReclaimDatabaseKeyspace implements database.KeyspaceReclaimer.
func (p *probingReclaim) ReclaimDatabaseKeyspace(ctx context.Context, tenantID, db, incarnation, origin string) error {
	p.probe()
	return p.KeyspaceReclaimService.ReclaimDatabaseKeyspace(ctx, tenantID, db, incarnation, origin)
}
