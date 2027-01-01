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
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/sqlitevfs"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// admissionEnts is a quota.EntitlementChecker granting FeatureSQLiteVFS to
// the tenants in granted, answering as tenant.Service.CheckFeature does.
type admissionEnts struct {
	granted map[string]bool
}

func (e *admissionEnts) CheckIsolation(context.Context, string, string) error { return nil }

func (e *admissionEnts) CheckFeature(_ context.Context, tenantID, feature string) error {
	ents := quota.Entitlements{AllowSQLiteVFS: e.granted[tenantID]}
	if ents.AllowsFeature(feature) {
		return nil
	}
	return &quota.EntitlementError{TenantID: tenantID, Feature: feature}
}

func (e *admissionEnts) CheckBarrierMode(context.Context, string, string) error { return nil }

func (e *admissionEnts) CheckVolumePool(context.Context, string, string) error { return nil }

// admissionQuotas is a quota.QuotaProvider giving every tenant the same
// MaxSQLiteDatabases.
type admissionQuotas struct{ max int64 }

func (p admissionQuotas) Quotas(context.Context, string) (*quota.Quotas, error) {
	return &quota.Quotas{MaxSQLiteDatabases: new(int64(p.max))}, nil
}

// admissionScene is one isolation scene's two tenant page stores, the
// entitlements, and a real quota.Service whose ResourceSQLiteDatabases
// counter is sqlitevfs.CountDatabases over the asking tenant's own Backend.
type admissionScene struct {
	a, b *wiringStore
	ents *admissionEnts
	lim  *quota.Service
}

func newAdmissionScene(t *testing.T, scene *lockScene, maxDBs int64) *admissionScene {
	t.Helper()
	s := &admissionScene{
		a:    newWiringStore(t, scene.registry, lockTenantA, lockHolderA),
		b:    newWiringStore(t, scene.registry, lockTenantB, lockHolderB),
		ents: &admissionEnts{granted: map[string]bool{}},
	}
	lim, err := quota.NewService(admissionQuotas{max: maxDBs}, nil)
	if err != nil {
		t.Fatalf("quota.NewService: %v", err)
	}
	backends := map[string]sqlitevfs.Backend{lockTenantA: s.a.backend, lockTenantB: s.b.backend}
	lim.RegisterCounter(quota.ResourceSQLiteDatabases, func(ctx context.Context, tenantID string) (int64, error) {
		b, ok := backends[tenantID]
		if !ok {
			return 0, errors.New("no page store for tenant " + tenantID)
		}
		return sqlitevfs.CountDatabases(ctx, b)
	})
	s.lim = lim
	return s
}

func (s *admissionScene) admit(t *testing.T, w *wiringStore, tenantID, db string) error {
	t.Helper()
	return sqlitevfs.Admit(t.Context(), w.backend, tenantID, db, s.ents, s.lim)
}

func admissionCount(t *testing.T, w *wiringStore) int64 {
	t.Helper()
	n, err := sqlitevfs.CountDatabases(t.Context(), w.backend)
	if err != nil {
		t.Fatalf("CountDatabases: %v", err)
	}
	return n
}

// createSecondDatabase commits one page to a second database of w's tenant
// through a Store over the same Backend.
func createSecondDatabase(t *testing.T, w *wiringStore, db string) {
	t.Helper()
	s, err := sqlitevfs.NewStore(w.backend, db)
	if err != nil {
		t.Fatalf("NewStore(%q): %v", db, err)
	}
	txn, err := s.Begin(t.Context())
	if err != nil {
		t.Fatalf("Begin(%q): %v", db, err)
	}
	if _, err := txn.WriteAt(make([]byte, wiringPageSize), 0); err != nil {
		t.Fatalf("WriteAt(%q): %v", db, err)
	}
	if _, err := txn.Commit(t.Context()); err != nil {
		t.Fatalf("Commit(%q): %v", db, err)
	}
}

// TestSQLiteVFSAdmission_EntitlementOffRefusesAndWritesNothing: a tenant
// without the sqlite-vfs entitlement is refused at Admit with the
// *quota.EntitlementError unchanged, and its page store stays empty.
func TestSQLiteVFSAdmission_EntitlementOffRefusesAndWritesNothing(t *testing.T) {
	for name, build := range lockScenes {
		t.Run(name, func(t *testing.T) {
			s := newAdmissionScene(t, build(t), 5)
			before, err := s.a.backend.Revision(t.Context())
			if err != nil {
				t.Fatalf("Revision: %v", err)
			}
			err = s.admit(t, s.a, lockTenantA, wiringDB)
			var denied *quota.EntitlementError
			if !errors.As(err, &denied) || denied.Feature != quota.FeatureSQLiteVFS || denied.TenantID != lockTenantA {
				t.Fatalf("Admit without entitlement = %v, want *quota.EntitlementError for %s", err, quota.FeatureSQLiteVFS)
			}
			if n := admissionCount(t, s.a); n != 0 {
				t.Errorf("CountDatabases after refusal = %d, want 0", n)
			}
			after, err := s.a.backend.Revision(t.Context())
			if err != nil {
				t.Fatalf("Revision: %v", err)
			}
			if after != before {
				t.Errorf("revision moved from %d to %d on a refused Admit", before, after)
			}
		})
	}
}

// TestSQLiteVFSAdmission_CapCountsOnlyTheTenantsOwnDatabases: granted and
// under the cap a tenant is admitted, its first commit creates the
// database, and at the cap a second database is refused while the first
// still admits for reopening; the other tenant's databases never count.
func TestSQLiteVFSAdmission_CapCountsOnlyTheTenantsOwnDatabases(t *testing.T) {
	for name, build := range lockScenes {
		t.Run(name, func(t *testing.T) {
			scene := build(t)
			s := newAdmissionScene(t, scene, 1)
			s.ents.granted[lockTenantA] = true
			s.ents.granted[lockTenantB] = true

			// Tenant B fills its own cap first.
			if err := s.admit(t, s.b, lockTenantB, wiringDB); err != nil {
				t.Fatalf("Admit B: %v", err)
			}
			s.b.commitPages(t, 0x61)
			if n := admissionCount(t, s.b); n != 1 {
				t.Fatalf("tenant B CountDatabases = %d, want 1", n)
			}

			// A's count is its own: B's full cap does not refuse A.
			if n := admissionCount(t, s.a); n != 0 {
				t.Fatalf("tenant A CountDatabases = %d before any commit, want 0 (B's database counted)", n)
			}
			if err := s.admit(t, s.a, lockTenantA, wiringDB); err != nil {
				t.Fatalf("Admit A under cap: %v", err)
			}
			if n := admissionCount(t, s.a); n != 0 {
				t.Fatalf("Admit created a database: count %d, want 0", n)
			}
			s.a.commitPages(t, 0x51)
			if n := admissionCount(t, s.a); n != 1 {
				t.Fatalf("tenant A CountDatabases after first commit = %d, want 1", n)
			}

			// At the cap a second database is refused, the first reopens.
			err := s.admit(t, s.a, lockTenantA, "second")
			var exceeded *quota.ExceededError
			if !errors.As(err, &exceeded) || exceeded.Resource != quota.ResourceSQLiteDatabases {
				t.Fatalf("Admit A at cap = %v, want *quota.ExceededError for %s", err, quota.ResourceSQLiteDatabases)
			}
			if err := s.admit(t, s.a, lockTenantA, wiringDB); err != nil {
				t.Fatalf("Admit A reopening its database at cap: %v", err)
			}

			// Revoking the entitlement does not stop reopening.
			s.ents.granted[lockTenantA] = false
			if err := s.admit(t, s.a, lockTenantA, wiringDB); err != nil {
				t.Fatalf("Admit A reopening without the entitlement: %v", err)
			}

			assertWiringKeysSeparated(t, name, scene.rawKeys(t))
		})
	}
}

// TestSQLiteVFSAdmission_CountsEachDatabaseOnce: a tenant's second database
// raises its count to two, read off the tenant's own keyspace.
func TestSQLiteVFSAdmission_CountsEachDatabaseOnce(t *testing.T) {
	for name, build := range lockScenes {
		t.Run(name, func(t *testing.T) {
			s := newAdmissionScene(t, build(t), 2)
			s.ents.granted[lockTenantA] = true
			s.a.commitPages(t, 0x51, 0x52)
			if err := s.admit(t, s.a, lockTenantA, "second"); err != nil {
				t.Fatalf("Admit second under cap: %v", err)
			}
			createSecondDatabase(t, s.a, "second")
			if n := admissionCount(t, s.a); n != 2 {
				t.Fatalf("CountDatabases = %d, want 2", n)
			}
			if n := admissionCount(t, s.b); n != 0 {
				t.Fatalf("tenant B CountDatabases = %d, want 0", n)
			}
			var exceeded *quota.ExceededError
			if err := s.admit(t, s.a, lockTenantA, "third"); !errors.As(err, &exceeded) {
				t.Fatalf("Admit third at cap = %v, want *quota.ExceededError", err)
			}
		})
	}
}

// gatingTenantServicer is a tenant service the registry builds its SQLite
// creation gate over: it checks the sqlite_vfs entitlement, provides the
// max_sqlite_databases quota and records the sqlite_databases usage.
type gatingTenantServicer struct {
	isolationTenantServicer
	mu      sync.Mutex
	allowed bool
	max     int64
	usage   int64
	// readers and readGate hold sqlite_databases reads; see holdReads.
	readers  int
	readGate chan struct{}
}

func (s *gatingTenantServicer) CheckIsolation(context.Context, string, string) error { return nil }

func (s *gatingTenantServicer) CheckFeature(_ context.Context, tenantID, feature string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if feature == quota.FeatureSQLiteVFS && s.allowed {
		return nil
	}
	return &quota.EntitlementError{TenantID: tenantID, Feature: feature}
}

func (s *gatingTenantServicer) Quotas(context.Context, string) (*quota.Quotas, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return &quota.Quotas{MaxSQLiteDatabases: new(int64(s.max))}, nil
}

func (s *gatingTenantServicer) GetQuotaUsage(_ context.Context, _ string, resource quota.Resource) (int64, error) {
	s.mu.Lock()
	if resource != quota.ResourceSQLiteDatabases {
		s.mu.Unlock()
		return 0, nil
	}
	usage := s.usage
	var wait chan struct{}
	if s.readers > 0 {
		// The first readers reads all see the same usage and go on only
		// together: concurrent creates all pass the admission check.
		s.readers--
		wait = s.readGate
		if s.readers == 0 {
			close(s.readGate)
		}
	}
	s.mu.Unlock()
	if wait != nil {
		<-wait
	}
	return usage, nil
}

// holdReads makes the next n sqlite_databases reads wait for each other.
func (s *gatingTenantServicer) holdReads(n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.readers, s.readGate = n, make(chan struct{})
}

// IncrementQuotaUsage refuses past the cap, as the tenant services do.
func (s *gatingTenantServicer) IncrementQuotaUsage(_ context.Context, tenantID string, resource quota.Resource, delta int64) (*tenant.TenantInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if resource == quota.ResourceSQLiteDatabases {
		if s.max > 0 && s.usage+delta > s.max {
			return nil, &tenant.QuotaExceededError{TenantID: tenantID, Resource: resource.String(), Current: s.usage, Delta: delta, Limit: s.max}
		}
		s.usage += delta
	}
	return nil, nil
}

func (s *gatingTenantServicer) DecrementQuotaUsage(_ context.Context, _ string, resource quota.Resource, delta int64) (*tenant.TenantInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if resource == quota.ResourceSQLiteDatabases {
		s.usage -= delta
	}
	return nil, nil
}

// registryStore returns a Store of db over the registry's services of
// tenantID's lockTestDB, the ones every transport serves.
func registryStore(t *testing.T, reg service.Registry, tenantID, db string) *wiringStore {
	t.Helper()
	mvccSvc, err := reg.MVCCService(tenantID, lockTestDB)
	if err != nil {
		t.Fatalf("MVCCService: %v", err)
	}
	txnSvc, err := reg.TransactionService(tenantID, lockTestDB)
	if err != nil {
		t.Fatalf("TransactionService: %v", err)
	}
	if _, ok := txnSvc.(*sqliteAdmitTxn); !ok {
		t.Fatalf("registry transaction servicer %T carries no SQLite creation gate", txnSvc)
	}
	backend, err := sqlitevfs.NewServiceBackend(mvccSvc.(sqlitevfs.ServiceKV), txnSvc.(sqlitevfs.ServiceTxn))
	if err != nil {
		t.Fatalf("NewServiceBackend: %v", err)
	}
	s, err := sqlitevfs.NewStore(backend, db)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	return &wiringStore{store: s, backend: backend}
}

// TestSQLiteVFSAdmission_RegistryGatesCreateOnEveryIsolation: the registry
// builds the creation gate over the tenant service and puts it on the
// services of every isolation, so the first write of a database is refused
// without the entitlement and past max_sqlite_databases, and an existing
// database still opens at the cap.
func TestSQLiteVFSAdmission_RegistryGatesCreateOnEveryIsolation(t *testing.T) {
	for name, scene := range lockScenesWith {
		t.Run(name, func(t *testing.T) {
			ts := &gatingTenantServicer{isolationTenantServicer: isolationTenantServicer{isolation: scene.isolation}}
			reg := scene.build(t, ts).registry

			var denied *quota.EntitlementError
			if err := createDatabase(t, registryStore(t, reg, lockTenantA, wiringDB), 0x11); !errors.As(err, &denied) {
				t.Fatalf("create with allow_sqlite_vfs off = %v, want *quota.EntitlementError", err)
			}

			ts.mu.Lock()
			ts.allowed, ts.max = true, 1
			ts.mu.Unlock()
			first := registryStore(t, reg, lockTenantA, wiringDB)
			if err := createDatabase(t, first, 0x21); err != nil {
				t.Fatalf("first database: %v", err)
			}
			var exceeded *quota.ExceededError
			if err := createDatabase(t, registryStore(t, reg, lockTenantA, "second.db"), 0x31); !errors.As(err, &exceeded) {
				t.Fatalf("second database at max_sqlite_databases 1 = %v, want *quota.ExceededError", err)
			}
			again := registryStore(t, reg, lockTenantA, wiringDB)
			txn, err := again.store.Begin(t.Context())
			if err != nil {
				t.Fatalf("Begin the first database: %v", err)
			}
			wiringWrite(t, txn, 0x22)
			if _, err := txn.Commit(t.Context()); err != nil {
				t.Fatalf("Commit to the first database at the cap: %v", err)
			}
			again.assertPages(t, 0x22)
		})
	}
}

// TestSQLiteVFSAdmission_ConcurrentCreatesHoldTheCap proves two creates of
// different databases that both pass the admission check at
// max_sqlite_databases 1 cannot both commit: the count is reserved before
// the commit, so one commits and is counted, the other is refused and
// writes nothing.
func TestSQLiteVFSAdmission_ConcurrentCreatesHoldTheCap(t *testing.T) {
	for name, scene := range lockScenesWith {
		t.Run(name, func(t *testing.T) {
			ts := &gatingTenantServicer{isolationTenantServicer: isolationTenantServicer{isolation: scene.isolation}, allowed: true, max: 1}
			reg := scene.build(t, ts).registry
			stores := []*wiringStore{
				registryStore(t, reg, lockTenantA, "one.db"),
				registryStore(t, reg, lockTenantA, "two.db"),
			}
			ts.holdReads(len(stores))
			errs := make([]error, len(stores))
			var wg sync.WaitGroup
			for i, w := range stores {
				wg.Add(1)
				go func() {
					defer wg.Done()
					errs[i] = createDatabase(t, w, byte(0x41+i))
				}()
			}
			wg.Wait()

			var committed, refused int
			for i, err := range errs {
				var exceeded *tenant.QuotaExceededError
				switch {
				case err == nil:
					committed++
				case errors.As(err, &exceeded):
					refused++
				default:
					t.Fatalf("create %d = %v, want nil or *tenant.QuotaExceededError", i, err)
				}
			}
			if committed != 1 || refused != 1 {
				t.Fatalf("committed %d, refused %d; want 1 and 1", committed, refused)
			}
			if n := admissionCount(t, stores[0]); n != 1 {
				t.Fatalf("CountDatabases = %d, want 1", n)
			}
			if n, _ := ts.GetQuotaUsage(t.Context(), lockTenantA, quota.ResourceSQLiteDatabases); n != 1 {
				t.Fatalf("sqlite_databases usage = %d, want 1", n)
			}
		})
	}
}
