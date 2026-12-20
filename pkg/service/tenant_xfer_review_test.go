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

package service

import (
	"context"
	"encoding/binary"
	"errors"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/cert/certtest"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// sharedSQLViews are fake data-plane views that, as the server's registry
// does with a SQL surface, serve the default SQL database "qrdb" to every
// tenant without a catalog record.
type sharedSQLViews struct {
	*fakeDatabaseViews
}

func (sharedSQLViews) SharedDatabaseNames() []string { return []string{"qrdb"} }

// Delete writes a tombstone version of key, as the store's delete does.
func (f *fakeDatabaseView) Delete(_ context.Context, key string) error {
	f.views.mu.Lock()
	defer f.views.mu.Unlock()
	f.views.rev++
	k := f.prefix + key
	f.views.stores[f.store][k] = append(f.views.stores[f.store][k], fakeVersion{rev: f.views.rev, deleted: true})
	return nil
}

// TestTenantTransferStore_SharedSQLDefaultDatabaseRoundTrip: a table a
// MySQL or PostgreSQL client creates through its default connection lands
// in the shared default SQL database, which the tenant owns no catalog
// record of. The export carries it, and the import writes it back without
// creating a record.
func TestTenantTransferStore_SharedSQLDefaultDatabaseRoundTrip(t *testing.T) {
	ctx := context.Background()
	srcViews := sharedSQLViews{newFakeDatabaseViews()}
	sqlRows := map[string]string{"t/users/1": "ada", "t/users/2": "grace"}
	orders := map[string]string{"o/1": "widget"}
	putThroughView(t, srcViews.fakeDatabaseViews, "acme", "qrdb", sqlRows)
	putThroughView(t, srcViews.fakeDatabaseViews, "acme", "orders", orders)
	exported, err := exportAcmeViews(t, srcViews, "orders")
	if err != nil {
		t.Fatalf("ExportTenantBundle: %v", err)
	}
	if got := exported.Databases; len(got) != 2 || got[0] != "orders" || got[1] != "qrdb" {
		t.Fatalf("exported databases = %v, want [orders qrdb]", got)
	}

	dstViews := sharedSQLViews{newFakeDatabaseViews()}
	dstMgr := newTransferManager(t)
	dstTenants := undoingTransferTenants{newFakeTransferTenants()}
	importer := newTenantExportService(t)
	provisioned := &recordingProvisioner{mgr: dstMgr}
	dstStore := NewTenantTransferStore(dstMgr, dstTenants, fakeTransferOnboarding(dstTenants),
		WithTenantDatabaseProvisioner(func() TenantDatabaseProvisioner { return provisioned }))
	dstStore.SetDatabaseViews(dstViews)
	SetTenantTransferStore(importer, dstStore, dstStore)
	if _, err := importer.ImportTenantBundle(ctx, ImportTenantOptions{Bundle: exported.Bundle, Isolation: tenant.IsolationPrefix, FirstAdmin: &OnboardTenantRequest{AdminUsername: "admin"}}); err != nil {
		t.Fatalf("ImportTenantBundle: %v", err)
	}
	if got := readThroughView(t, dstViews.fakeDatabaseViews, "acme", "qrdb"); !equalStringMaps(got, sqlRows) {
		t.Fatalf("qrdb = %v, want %v", got, sqlRows)
	}
	if got := provisioned.created; len(got) != 1 || got[0] != "orders" {
		t.Fatalf("databases created = %v, want [orders]", got)
	}

	// A destination that serves no shared SQL database refuses the
	// snapshot rather than inventing a record for it.
	plain := NewTenantTransferStore(newTransferManager(t), dstTenants)
	plain.SetDatabaseViews(newFakeDatabaseViews())
	snap, err := encodeTenantDatabaseSnapshot(tenantDatabaseSnapshotConfig{ImplicitDefault: true}, []tenantDatabasePair{{Key: []byte("k"), Value: []byte("v")}})
	if err != nil {
		t.Fatal(err)
	}
	if err := plain.RestoreTenantDatabase(ctx, "acme", "qrdb", snap); err == nil {
		t.Fatal("RestoreTenantDatabase of an implicit qrdb on a node that serves none succeeded")
	}
}

// TestTenantTransferStore_DropImportedClearsImplicitDatabases: a failed
// import deletes what it restored into an implicit database, which has no
// record to drop, so nothing of the tenant is left behind.
func TestTenantTransferStore_DropImportedClearsImplicitDatabases(t *testing.T) {
	views := sharedSQLViews{newFakeDatabaseViews()}
	putThroughView(t, views.fakeDatabaseViews, "acme", "qrdb", map[string]string{"a": "1"})
	putThroughView(t, views.fakeDatabaseViews, "acme", "", map[string]string{"b": "2"})
	store := NewTenantTransferStore(newTransferManager(t), newFakeTransferTenants())
	store.SetDatabaseViews(views)
	if err := store.DropImportedDatabases(context.Background(), "acme", []string{"qrdb", tenant.DefaultDatabase}); err != nil {
		t.Fatalf("DropImportedDatabases: %v", err)
	}
	for _, db := range []string{"qrdb", ""} {
		if got := readThroughView(t, views.fakeDatabaseViews, "acme", db); len(got) != 0 {
			t.Fatalf("database %q holds %v after the drop", db, got)
		}
	}
}

// afterRestore wraps a tenant-create service: once an import's restore has
// returned, then runs before the tenant is activated.
func afterRestore(onboarding TenantOnboardingServicer, then func(cancel context.CancelFunc)) TenantOnboardingServicer {
	return onboardingFunc(func(ctx context.Context, req *OnboardTenantRequest) (*OnboardTenantResult, error) {
		cctx, cancel := context.WithCancel(ctx)
		defer cancel()
		restore := req.beforeActivate
		req.beforeActivate = func(hctx context.Context, info *tenant.TenantInfo) error {
			err := restore(hctx, info)
			then(cancel)
			return err
		}
		return onboarding.OnboardTenant(cctx, req)
	})
}

// importAfterRestore imports acme's two-database bundle through a real
// tenant-create service whose undo, as in production, is refused while the
// tenant owns databases; then runs between the restore and the activation.
func importAfterRestore(t *testing.T, deps TenantOnboardingDeps, then func(cancel context.CancelFunc)) (*TenantImportResult, *database.Manager, error) {
	t.Helper()
	bundle, importer, dstMgr := importTransferFixture(t, deps)
	deps.Tenants.(tenant.TeardownWiring).SetDatabaseLister(dstMgr)
	store := NewTenantTransferStore(dstMgr, deps.Tenants, withBackendViews(dstMgr),
		WithTenantImportOnboarding(func() TenantOnboardingServicer { return afterRestore(NewTenantOnboardingService(deps), then) }))
	SetTenantTransferStore(importer, store, store)
	_, csrPEM, err := certtest.NewCSR("imported-admin")
	if err != nil {
		t.Fatal(err)
	}
	imported, err := importer.ImportTenantBundle(context.Background(), ImportTenantOptions{
		Bundle: bundle, Isolation: tenant.IsolationPrefix,
		FirstAdmin: &OnboardTenantRequest{AdminUsername: "admin", AdminCSRPEM: csrPEM},
	})
	return imported, dstMgr, err
}

// TestTenantTransferStore_ActivationFailureDropsRestoredDatabases fails the
// tenant's activation after its restore completed: the restored databases
// are dropped and the create undone, so neither holds the tenant ID.
func TestTenantTransferStore_ActivationFailureDropsRestoredDatabases(t *testing.T) {
	ctx := context.Background()
	deps := newOnboardingDeps(t)
	_, dstMgr, err := importAfterRestore(t, deps, func(cancel context.CancelFunc) { cancel() })
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("ImportTenantBundle = %v, want the activation's context.Canceled", err)
	}
	if names, lErr := dstMgr.TenantDatabases(ctx, "acme"); lErr != nil || len(names) != 0 {
		t.Fatalf("databases left behind: %v (%v)", names, lErr)
	}
	if _, gErr := deps.Tenants.GetTenant(ctx, "acme"); !errors.Is(gErr, tenant.ErrTenantNotFound) {
		t.Fatalf("tenant left behind (err=%v)", gErr)
	}
}

// TestTenantTransferStore_ImportDeadlineCoversRestoreAndActivation runs a
// restore longer than the tenant-create service's own budget: the
// activation after it is not cut short by that budget.
func TestTenantTransferStore_ImportDeadlineCoversRestoreAndActivation(t *testing.T) {
	deps := newOnboardingDeps(t)
	deps.Timeout = 2 * time.Second
	imported, dstMgr, err := importAfterRestore(t, deps, func(context.CancelFunc) { time.Sleep(deps.Timeout + 500*time.Millisecond) })
	if err != nil {
		t.Fatalf("ImportTenantBundle: %v", err)
	}
	if imported.TenantID != "acme" {
		t.Fatalf("imported = %+v, want acme", imported)
	}
	if got := readTransferDatabase(t, dstMgr, "acme", "orders"); got["o/1"] != "widget" {
		t.Fatalf("orders = %v, want the bundle's pair", got)
	}
}

// TestDecodeTenantBundle_DoesNotAllocateFromTheDeclaredCount declares a
// database count the bundle's length allows, of entries that are rejected
// at the second: the decoder allocates for what it read, not the count.
func TestDecodeTenantBundle_DoesNotAllocateFromTheDeclaredCount(t *testing.T) {
	const count = 1 << 20
	enc, err := EncodeTenantBundle(&TenantBundle{FormatVersion: tenantBundleFormatVersion, BundleID: "b", TenantID: "acme"})
	if err != nil {
		t.Fatal(err)
	}
	// The count is the last field of a bundle with no databases; every
	// entry after it is an empty name and an empty snapshot.
	binary.BigEndian.PutUint32(enc[len(enc)-4:], count)
	enc = append(enc, make([]byte, 8*count)...)

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	_, err = DecodeTenantBundle(enc)
	runtime.ReadMemStats(&after)
	var malformed *TenantBundleMalformedError
	if !errors.As(err, &malformed) {
		t.Fatalf("DecodeTenantBundle = %v, want the duplicate entry refused", err)
	}
	if grew := after.TotalAlloc - before.TotalAlloc; grew > 1<<20 {
		t.Fatalf("decoding allocated %d bytes for a bundle refused at its second entry, want under 1 MiB", grew)
	}
}

// countingTenantSource counts the database snapshots an export reads.
type countingTenantSource struct {
	*memTenantSource
	snapshots int
}

func (c *countingTenantSource) SnapshotTenantDatabase(ctx context.Context, tenantID, name string) ([]byte, error) {
	c.snapshots++
	return c.memTenantSource.SnapshotTenantDatabase(ctx, tenantID, name)
}

// TestBeginTenantExport_RefusedAtTheLimitBeforeReading opens
// TenantTransferMaxOpen transfers: an export begun then is refused before
// it reads any database.
func TestBeginTenantExport_RefusedAtTheLimitBeforeReading(t *testing.T) {
	ctx := context.Background()
	svc := newTenantExportService(t)
	src := &countingTenantSource{memTenantSource: &memTenantSource{dbs: map[string]map[string][]byte{"acme": {"orders": []byte("o")}}}}
	SetTenantTransferStore(svc, src, newMemTenantTarget())
	for i := 0; i < TenantTransferMaxOpen; i++ {
		if _, err := svc.BeginTenantImport(ctx, ImportTenantOptions{Isolation: tenant.IsolationPrefix}); err != nil {
			t.Fatalf("Begin %d: %v", i, err)
		}
	}
	_, err := svc.BeginTenantExport(ctx, ExportTenantOptions{TenantID: "acme", KeyRef: writeTestKeyFile(t, 0xE3)})
	var limit *TenantTransferLimitError
	if !errors.As(err, &limit) {
		t.Fatalf("BeginTenantExport at the limit = %v, want TenantTransferLimitError", err)
	}
	if src.snapshots != 0 {
		t.Fatalf("export at the limit read %d database(s), want none", src.snapshots)
	}
}

// TestBeginTenantExport_InlineReleasesItsSlot: the slot an export holds
// while it is built is released when it is answered inline.
func TestBeginTenantExport_InlineReleasesItsSlot(t *testing.T) {
	ctx := context.Background()
	svc := newTenantExportService(t)
	src := &countingTenantSource{memTenantSource: &memTenantSource{dbs: map[string]map[string][]byte{"acme": {"orders": []byte("o")}}}}
	SetTenantTransferStore(svc, src, newMemTenantTarget())
	if _, err := svc.BeginTenantExport(ctx, ExportTenantOptions{TenantID: "acme", KeyRef: writeTestKeyFile(t, 0xE4)}); err != nil {
		t.Fatalf("BeginTenantExport: %v", err)
	}
	// The build's slot was released: every slot is free again.
	for i := 0; i < TenantTransferMaxOpen; i++ {
		if _, err := svc.BeginTenantImport(ctx, ImportTenantOptions{Isolation: tenant.IsolationPrefix}); err != nil {
			t.Fatalf("Begin %d after an inline export: %v", i, err)
		}
	}
}

// TestExportTenant_RefusesABundleOverTheCap builds an export whose
// databases exceed the transfer cap: it stops with TenantTransferTooLargeError
// at the database that crossed it, and no transfer is registered.
func TestExportTenant_RefusesABundleOverTheCap(t *testing.T) {
	ctx := context.Background()
	svc := newTenantExportService(t)
	src := &countingTenantSource{memTenantSource: &memTenantSource{dbs: map[string]map[string][]byte{"acme": {
		"a": make([]byte, 4096), "b": make([]byte, 4096), "c": make([]byte, 4096),
	}}}}
	SetTenantTransferStore(svc, src, newMemTenantTarget())
	svc.transferMaxBytes = 6000
	_, err := svc.BeginTenantExport(ctx, ExportTenantOptions{TenantID: "acme", KeyRef: writeTestKeyFile(t, 0xE5)})
	var tooLarge *TenantTransferTooLargeError
	if !errors.As(err, &tooLarge) || tooLarge.Max != 6000 {
		t.Fatalf("BeginTenantExport over the cap = %v, want TenantTransferTooLargeError{6000}", err)
	}
	if src.snapshots != 2 {
		t.Fatalf("export read %d database(s), want it stopped at the second", src.snapshots)
	}
	if n := svc.openTenantTransfers(); n != 0 {
		t.Fatalf("%d transfer(s) registered, want none", n)
	}
}

// TestTenantTransferStore_SnapshotCarriesReplicasAndSQLSettings: a restored
// database keeps the source's replication factor and SQL settings; an
// import that dropped them would serve the tenant's database with
// different durability and transaction semantics than it was exported with.
func TestTenantTransferStore_SnapshotCarriesReplicasAndSQLSettings(t *testing.T) {
	ctx := context.Background()
	srcMgr := newTransferManager(t)
	if _, err := srcMgr.Create(database.DatabaseConfig{
		TenantID: "acme", Name: "orders", Backend: database.BackendMemory, Replicas: 3,
		SQL: &database.SQLConfig{Concurrency: database.ConcurrencyPessimistic},
	}); err != nil {
		t.Fatalf("create: %v", err)
	}
	tenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix})
	src := NewTenantTransferStore(srcMgr, tenants, withBackendViews(srcMgr))
	snap, err := src.SnapshotTenantDatabase(ctx, "acme", "orders")
	if err != nil {
		t.Fatalf("SnapshotTenantDatabase: %v", err)
	}
	dstMgr := newTransferManager(t)
	dst := NewTenantTransferStore(dstMgr, tenants, withBackendViews(dstMgr))
	if err := dst.RestoreTenantDatabase(ctx, "acme", "orders", snap); err != nil {
		t.Fatalf("RestoreTenantDatabase: %v", err)
	}
	db, err := dstMgr.GetOwned("orders", "acme")
	if err != nil {
		t.Fatalf("restored database: %v", err)
	}
	got := db.Config()
	if got.Replicas != 3 || got.SQL == nil || got.SQL.Concurrency != database.ConcurrencyPessimistic {
		t.Fatalf("restored config Replicas=%d SQL=%+v, want 3 and pessimistic", got.Replicas, got.SQL)
	}
}

// followerLeaseViews serves the fake views with a lease service that
// answers TimeToLive as a follower does: the lease exists, its remaining TTL
// is the leader's to give.
type followerLeaseViews struct{ *fakeDatabaseViews }

func (v followerLeaseViews) LeaseService(string, string) (LeaseServicer, error) {
	return followerLeases{fakeLeases{views: v.fakeDatabaseViews}}, nil
}

type followerLeases struct{ fakeLeases }

func (l followerLeases) TimeToLive(ctx context.Context, id int64) (*lease.Lease, error) {
	held, err := l.fakeLeases.TimeToLive(ctx, id)
	if err != nil {
		return nil, err
	}
	return nil, &LeaseTTLNotLeaderError{NotLeaderError: NotLeaderError{ShardID: 1, LeaderAddress: "leader:7000"}, Lease: held}
}

// TestTenantTransferStore_FollowerLeaseLookupIsNotAChangedDatabase: an
// export on a follower whose lease lookup must be answered by the leader
// returns that not-leader refusal, which the transports forward, rather than
// reporting a live lease as expired and the database as changed.
func TestTenantTransferStore_FollowerLeaseLookupIsNotAChangedDatabase(t *testing.T) {
	ctx := context.Background()
	src := newFakeDatabaseViews()
	mgr := newTransferManager(t)
	seedTransferDatabase(t, mgr, "acme", "orders", nil)
	store := NewTenantTransferStore(mgr, newFakeTransferTenants())
	store.SetDatabaseViews(followerLeaseViews{src})
	l, err := fakeLeases{views: src}.Grant(ctx, 45)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := src.view("acme", "orders").PutWithLease(ctx, "session", []byte("s"), l.ID); err != nil {
		t.Fatal(err)
	}
	_, err = store.SnapshotTenantDatabase(ctx, "acme", "orders")
	var changed *TenantDatabaseChangedError
	if errors.As(err, &changed) {
		t.Fatalf("SnapshotTenantDatabase on a follower = %v, want the not-leader refusal", err)
	}
	var notLeader *NotLeaderError
	if !errors.As(err, &notLeader) || notLeader.LeaderAddress != "leader:7000" {
		t.Fatalf("SnapshotTenantDatabase on a follower = %v, want *NotLeaderError naming the leader", err)
	}
}

// TestTenantTransferSession_IdleExpiresWithoutTraffic: an abandoned
// transfer is dropped once idle past TenantTransferIdleTimeout though no
// other transfer arrives to sweep it, so its buffer is not held until
// shutdown.
func TestTenantTransferSession_IdleExpiresWithoutTraffic(t *testing.T) {
	svc := newTenantExportService(t)
	mgr := newTransferManager(t)
	store := NewTenantTransferStore(mgr, newFakeTransferTenants(), withBackendViews(mgr))
	SetTenantTransferStore(svc, store, store)
	var now atomic.Int64
	now.Store(1_000_000)
	svc.transferNow = func() time.Time { return time.Unix(now.Load(), 0) }
	svc.transferSweepEvery = 5 * time.Millisecond

	ctx := context.Background()
	id, err := svc.BeginTenantImport(ctx, ImportTenantOptions{Isolation: tenant.IsolationPrefix})
	if err != nil {
		t.Fatalf("BeginTenantImport: %v", err)
	}
	if err := svc.AppendTenantImport(ctx, id, 0, make([]byte, 1<<20)); err != nil {
		t.Fatalf("AppendTenantImport: %v", err)
	}
	now.Add(int64((TenantTransferIdleTimeout + time.Second) / time.Second))
	open := func() int {
		svc.sessions.mu.Lock()
		defer svc.sessions.mu.Unlock()
		return len(svc.sessions.open)
	}
	deadline := time.Now().Add(2 * time.Second)
	for open() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("%d idle transfers still held with no traffic, want 0", open())
		}
		time.Sleep(5 * time.Millisecond)
	}
}
