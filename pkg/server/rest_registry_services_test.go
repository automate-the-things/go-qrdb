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
	"net/http"
	"strings"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"google.golang.org/grpc/codes"

	grpcapi "github.com/jeremyhahn/go-qrdb/pkg/api/grpc"
	quicapi "github.com/jeremyhahn/go-qrdb/pkg/api/quic"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/api/rest"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/sqlitevfs"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// Tests for the relational service accessors on the REST registry.
//
// Each is built fresh per call from the (tenant, db)-scoped servicers that
// resolve returns, because resolve is what applies the per-tenant barrier,
// quota and namespace isolation. An accessor that skipped resolve -- or that
// returned a service assembled from unscoped servicers -- would read and write
// another tenant's keyspace, which is the failure this layer exists to prevent.

// newAccessorRegistry builds a REST registry whose default database resolves
// to the given service set.
func newAccessorRegistry(t *testing.T, svcs *DatabaseServices) *restServiceRegistry {
	t.Helper()
	dbReg := NewDatabaseServiceRegistry("default")
	dbReg.Register("default", svcs)
	return NewRESTServiceRegistry(dbReg, nil, tenantid.System).(*restServiceRegistry)
}

// TestRelationalAccessorsRefuseAnIncompleteServiceSet covers the guard on each
// accessor.
//
// The relational surface needs KV, MVCC and Transaction together: the table
// catalog lives in KV, rows in MVCC, and every DDL/DML mutation is committed
// as one transaction. A partial set must be refused rather than half-built --
// a table service without a transaction would apply DDL non-atomically.
func TestRelationalAccessorsRefuseAnIncompleteServiceSet(t *testing.T) {
	tests := []struct {
		name string
		svcs *DatabaseServices
	}{
		{"nothing wired", &DatabaseServices{}},
		{"kv only", &DatabaseServices{KV: newMockKVService()}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := newAccessorRegistry(t, tc.svcs)

			if _, err := r.TableService(tenantid.System, "default"); err == nil {
				t.Error("TableService must refuse an incomplete service set")
			} else {
				var want *service.CapabilityUnsupportedError
				if !errors.As(err, &want) {
					t.Errorf("TableService error = %v (%T), want *service.CapabilityUnsupportedError", err, err)
				} else if !strings.HasPrefix(want.Message, "table: ") {
					t.Errorf("message %q must name the refused service table", want.Message)
				}
			}

			if _, err := r.SequenceService(tenantid.System, "default"); err == nil {
				t.Error("SequenceService must refuse an incomplete service set")
			} else {
				var want *service.CapabilityUnsupportedError
				if !errors.As(err, &want) {
					t.Errorf("SequenceService error = %v (%T), want *service.CapabilityUnsupportedError", err, err)
				} else if !strings.HasPrefix(want.Message, "sequence: ") {
					t.Errorf("message %q must name the refused service sequence", want.Message)
				}
			}

			if _, err := r.PrivilegeService(tenantid.System, "default"); err == nil {
				t.Error("PrivilegeService must refuse an incomplete service set")
			} else {
				var want *service.CapabilityUnsupportedError
				if !errors.As(err, &want) {
					t.Errorf("PrivilegeService error = %v (%T), want *service.CapabilityUnsupportedError", err, err)
				} else if !strings.HasPrefix(want.Message, "privilege: ") {
					t.Errorf("message %q must name the refused service privilege", want.Message)
				}
			}
		})
	}
}

// TestRelationalAccessorsPropagateAResolveFailure covers the branch where the
// (tenant, db) pair itself does not resolve. The accessor must surface that
// rather than fall back to any default set -- falling back is how a request
// for a database that does not exist ends up served from another one.
func TestRelationalAccessorsPropagateAResolveFailure(t *testing.T) {
	r := newAccessorRegistry(t, &DatabaseServices{
		KV:          newMockKVService(),
		MVCC:        &stubMVCCService{},
		Transaction: &stubTransactionService{},
	})

	const missingDB = "no-such-database"

	if _, err := r.TableService(tenantid.System, missingDB); err == nil {
		t.Error("TableService must fail for an unresolvable database")
	}
	if _, err := r.SequenceService(tenantid.System, missingDB); err == nil {
		t.Error("SequenceService must fail for an unresolvable database")
	}
	if _, err := r.PrivilegeService(tenantid.System, missingDB); err == nil {
		t.Error("PrivilegeService must fail for an unresolvable database")
	}
}

// TestRelationalAccessorsBuildFromACompleteSet covers the success path of all
// three, including that each call returns a usable service rather than a nil
// interface with a nil error.
func TestRelationalAccessorsBuildFromACompleteSet(t *testing.T) {
	r := newAccessorRegistry(t, &DatabaseServices{
		KV:          newMockKVService(),
		MVCC:        &stubMVCCService{},
		Transaction: &stubTransactionService{},
	})

	table, err := r.TableService(tenantid.System, "default")
	if err != nil {
		t.Fatalf("TableService: %v", err)
	}
	if table == nil {
		t.Error("TableService returned a nil service with a nil error")
	}

	seq, err := r.SequenceService(tenantid.System, "default")
	if err != nil {
		t.Fatalf("SequenceService: %v", err)
	}
	if seq == nil {
		t.Error("SequenceService returned a nil service with a nil error")
	}

	priv, err := r.PrivilegeService(tenantid.System, "default")
	if err != nil {
		t.Fatalf("PrivilegeService: %v", err)
	}
	if priv == nil {
		t.Error("PrivilegeService returned a nil service with a nil error")
	}
}

// TestRelationalAccessorsAreBuiltPerCall pins the documented decision not to
// cache. Caching would hold servicers resolved under one tenant's barrier and
// quota wrapping and hand them to the next caller, so a fresh build per call
// is the isolation guarantee rather than an inefficiency.
func TestRelationalAccessorsAreBuiltPerCall(t *testing.T) {
	r := newAccessorRegistry(t, &DatabaseServices{
		KV:          newMockKVService(),
		MVCC:        &stubMVCCService{},
		Transaction: &stubTransactionService{},
	})

	first, err := r.TableService(tenantid.System, "default")
	if err != nil {
		t.Fatalf("first TableService: %v", err)
	}
	second, err := r.TableService(tenantid.System, "default")
	if err != nil {
		t.Fatalf("second TableService: %v", err)
	}
	if first == second {
		t.Error("TableService returned a cached instance; it must be built per call")
	}
}

// TestWithDatabaseManagerStoresTheManager covers the unexported option. It is
// what routes a database with its own dedicated barrier store away from the
// owning tenant's shared services, so a dropped manager silently sends
// dedicated-store databases back to the shared keyspace.
func TestWithRegistryDatabaseManagerStoresTheManager(t *testing.T) {
	r := &restServiceRegistry{}

	WithRegistryDatabaseManager(nil)(r)
	if r.dbManager != nil || r.catalog != nil {
		t.Error("WithRegistryDatabaseManager(nil) must leave the manager and catalog unset")
	}

	mgr := &database.Manager{}
	WithRegistryDatabaseManager(mgr)(r)
	if r.dbManager != mgr {
		t.Error("WithRegistryDatabaseManager did not store the supplied manager")
	}
	cat, ok := r.catalog.(*managerCatalog)
	if !ok || cat.manager != mgr {
		t.Error("WithRegistryDatabaseManager did not make the manager the registry's catalog")
	}
}

// refusingCatalog refuses its refuseFrom-th Get and every later one with
// cause, as the replicated catalog does while its leader changes. Zero
// refuses none.
type refusingCatalog struct {
	database.Catalog
	refuseFrom int
	cause      error
	gets       int
}

func (c *refusingCatalog) Get(ctx context.Context, tenantID, name string) (database.DatabaseMeta, error) {
	c.gets++
	if c.refuseFrom > 0 && c.gets >= c.refuseFrom {
		return database.DatabaseMeta{}, &database.CatalogReadError{Key: name, Err: c.cause}
	}
	return c.Catalog.Get(ctx, tenantID, name)
}

// newCatalogReadRegistry returns a registry over a manager that holds acme's
// database "orders", with every tenant isolated as isolation says and the
// manager reading its catalog through catalog.
func newCatalogReadRegistry(t *testing.T, isolation tenant.IsolationType, catalog *refusingCatalog) *restServiceRegistry {
	t.Helper()
	dataDir := t.TempDir()
	mgr := databasetest.NewManager(nil, dataDir)
	t.Cleanup(func() { _ = mgr.Close() })
	if _, err := mgr.Create(database.DatabaseConfig{TenantID: "acme", Name: "orders", Backend: database.BackendMemory}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	reg := NewRESTServiceRegistry(newFilledRegistry(), nil, tenantid.System,
		WithRegistryDatabaseManager(mgr),
		WithTenantServicer(&isolationTenantServicer{isolation: isolation}),
	).(*restServiceRegistry)
	// No case below reaches a tenant's host: each is refused before it.
	reg.tenantHosts = &TenantHostRegistry{}
	catalog.Catalog = databasetest.Catalog(dataDir)
	mgr.SetCatalog(catalog)
	return reg
}

var catalogReadIsolations = []tenant.IsolationType{tenant.IsolationPrefix, tenant.IsolationVolume}

// A catalog read refused while the leader changes is that refusal, whichever
// of a resolution's reads it meets: never a missing database, never a view of
// one, and the same answer on every transport.
func TestRESTServiceRegistry_RefusedCatalogReadIsNotAMissingDatabase(t *testing.T) {
	causes := map[string]struct {
		err  error
		grpc codes.Code
		rest int
		quic uint16
	}{
		"leadership transfer": {&service.ReadError{Err: quicraft.ErrTransferInProgress}, codes.Unavailable, http.StatusServiceUnavailable, wire.StatusUnavailable},
		"not leader":          {&service.NotLeaderError{ShardID: 1}, codes.Unavailable, http.StatusServiceUnavailable, wire.StatusUnavailable},
		"timeout":             {&service.ReadError{Err: context.DeadlineExceeded}, codes.DeadlineExceeded, http.StatusGatewayTimeout, wire.StatusDeadlineExceeded},
	}
	for _, isolation := range catalogReadIsolations {
		for name, want := range causes {
			t.Run(string(isolation)+"/"+name, func(t *testing.T) {
				resolve := func(refuseFrom int) error {
					t.Helper()
					catalog := &refusingCatalog{refuseFrom: refuseFrom, cause: want.err}
					kv, err := newCatalogReadRegistry(t, isolation, catalog).KVService("acme", "orders")
					if kv != nil {
						t.Fatalf("read %d refused: got a view of the database", refuseFrom)
					}
					if catalog.gets != refuseFrom {
						t.Fatalf("the catalog was read %d times, want read %d to be the refused one", catalog.gets, refuseFrom)
					}
					return err
				}
				first, second := resolve(1), resolve(2)
				var readErr *database.CatalogReadError
				if !errors.As(second, &readErr) || !errors.Is(second, want.err) {
					t.Fatalf("err = %v, want *database.CatalogReadError wrapping %v", second, want.err)
				}
				if first == nil || first.Error() != second.Error() {
					t.Errorf("the second read's refusal says %q, the first's %q", second, first)
				}
				if got := grpcapi.ServiceErrorCode(second); got != want.grpc {
					t.Errorf("gRPC code = %v, want %v", got, want.grpc)
				}
				if got := rest.ServiceErrorStatus(second); got != want.rest {
					t.Errorf("REST status = %d, want %d", got, want.rest)
				}
				if got := quicapi.ServiceErrorStatus(second); got != want.quic {
					t.Errorf("QUIC status = %d, want %d", got, want.quic)
				}
			})
		}
	}
}

// A database nobody holds and one another tenant holds are both not found, in
// the same words.
func TestRESTServiceRegistry_CatalogWithoutTheTenantsDatabaseIsNotFound(t *testing.T) {
	for _, isolation := range catalogReadIsolations {
		for name, at := range map[string]struct{ tenantID, db string }{
			"missing":          {"acme", "absent"},
			"another tenant's": {"globex", "orders"},
		} {
			t.Run(string(isolation)+"/"+name, func(t *testing.T) {
				kv, err := newCatalogReadRegistry(t, isolation, &refusingCatalog{}).KVService(at.tenantID, at.db)
				if kv != nil {
					t.Fatal("got a view of a database the tenant does not have")
				}
				var notFound *rest.DatabaseNotFoundError
				if !errors.As(err, &notFound) {
					t.Fatalf("err = %v, want *rest.DatabaseNotFoundError", err)
				}
				if *notFound != (rest.DatabaseNotFoundError{TenantID: at.tenantID, Database: at.db}) {
					t.Errorf("err = %+v, want only the names the caller gave", *notFound)
				}
			})
		}
	}
}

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

// sealedResolution is one data-plane accessor of the registry, reduced to the
// error it returns, so a test can assert the same outcome across every engine.
type sealedResolution struct {
	engine  string
	resolve func(r *restServiceRegistry, tenantID, db string) error
}

// everyDataPlaneAccessor lists every per-(tenant, database) accessor the
// registry serves. A sealed database must be refused by all of them, because
// each is a separate way into the same data.
var everyDataPlaneAccessor = []sealedResolution{
	{"kv", func(r *restServiceRegistry, tn, db string) error { _, err := r.KVService(tn, db); return err }},
	{"mvcc", func(r *restServiceRegistry, tn, db string) error { _, err := r.MVCCService(tn, db); return err }},
	{"watch", func(r *restServiceRegistry, tn, db string) error { _, err := r.WatchService(tn, db); return err }},
	{"lease", func(r *restServiceRegistry, tn, db string) error { _, err := r.LeaseService(tn, db); return err }},
	{"index", func(r *restServiceRegistry, tn, db string) error { _, err := r.IndexService(tn, db); return err }},
	{"timeseries", func(r *restServiceRegistry, tn, db string) error { _, err := r.TimeSeriesService(tn, db); return err }},
	{"vector", func(r *restServiceRegistry, tn, db string) error { _, err := r.VectorService(tn, db); return err }},
	{"transaction", func(r *restServiceRegistry, tn, db string) error { _, err := r.TransactionService(tn, db); return err }},
	{"batch", func(r *restServiceRegistry, tn, db string) error { _, err := r.BatchService(tn, db); return err }},
	{"table", func(r *restServiceRegistry, tn, db string) error { _, err := r.TableService(tn, db); return err }},
	{"sequence", func(r *restServiceRegistry, tn, db string) error { _, err := r.SequenceService(tn, db); return err }},
	{"privilege", func(r *restServiceRegistry, tn, db string) error { _, err := r.PrivilegeService(tn, db); return err }},
	{"lock", func(r *restServiceRegistry, tn, db string) error { _, err := r.LockService(tn, db); return err }},
	{"collection", func(r *restServiceRegistry, tn, db string) error { _, err := r.CollectionService(tn, db); return err }},
}

// newSealedDatabaseRegistry builds a registry over a real database.Manager
// holding one database, owned by owner, and returns both.
func newSealedDatabaseRegistry(t *testing.T, owner, name string) (*restServiceRegistry, *database.Database) {
	t.Helper()
	mgr := databasetest.NewManager(nil, t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })
	db, err := mgr.Create(database.DatabaseConfig{
		TenantID: owner,
		Name:     name,
		Backend:  database.BackendMemory,
	})
	if err != nil {
		t.Fatalf("Create(%q): %v", name, err)
	}
	reg, ok := NewRESTServiceRegistry(newFilledRegistry(), nil, tenantid.System,
		WithRegistryDatabaseManager(mgr),
	).(*restServiceRegistry)
	if !ok {
		t.Fatal("NewRESTServiceRegistry did not return *restServiceRegistry")
	}
	return reg, db
}

// TestRESTServiceRegistry_SealedDatabase_RefusedOnEveryEngine pins SEC-1: a
// database whose status is sealed is served from the shared store, so nothing
// on the store itself refuses the request. The registry is the one place every
// transport resolves a (tenant, database) pair, so it must refuse every engine
// with the typed sealed error -- before the fix every accessor below returned
// the shared store's servicer and the sealed data stayed readable and writable.
func TestRESTServiceRegistry_SealedDatabase_RefusedOnEveryEngine(t *testing.T) {
	reg, db := newSealedDatabaseRegistry(t, "", "vault")

	// Open: every accessor resolves.
	if err := everyDataPlaneAccessor[0].resolve(reg, tenantid.System, "vault"); err != nil {
		t.Fatalf("KVService on an open database: %v", err)
	}

	db.SetStatus(database.StatusSealed)
	for _, a := range everyDataPlaneAccessor {
		t.Run(a.engine, func(t *testing.T) {
			err := a.resolve(reg, tenantid.System, "vault")
			var sealed *service.BarrierSealedError
			if !errors.As(err, &sealed) {
				t.Fatalf("%s on a sealed database: err = %v (%T), want *service.BarrierSealedError", a.engine, err, err)
			}
			if sealed.Database != "vault" {
				t.Errorf("Database = %q, want %q", sealed.Database, "vault")
			}
		})
	}

	// Unsealing restores access.
	db.SetStatus(database.StatusOpen)
	if err := everyDataPlaneAccessor[0].resolve(reg, tenantid.System, "vault"); err != nil {
		t.Fatalf("KVService after unseal: %v", err)
	}
}

// A sealed database is only reported to a tenant that may address it. Another
// tenant naming it gets the ordinary not-found answer, so the sealed state is
// not an oracle for a database the caller does not own.
func TestRESTServiceRegistry_SealedDatabase_OtherTenantSeesNotFound(t *testing.T) {
	reg, db := newSealedDatabaseRegistry(t, "owner", "vault")
	db.SetStatus(database.StatusSealed)

	err := everyDataPlaneAccessor[0].resolve(reg, "intruder", "vault")
	var sealed *service.BarrierSealedError
	if errors.As(err, &sealed) {
		t.Fatalf("a non-owner was told the database is sealed: %v", err)
	}
	var notFound *service.DatabaseNotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("err = %v (%T), want *service.DatabaseNotFoundError", err, err)
	}

	if err := everyDataPlaneAccessor[0].resolve(reg, "owner", "vault"); !errors.As(err, &sealed) {
		t.Fatalf("owner on its sealed database: err = %v (%T), want *service.BarrierSealedError", err, err)
	}
}

func TestBarrierSealedError_DatabaseMessage(t *testing.T) {
	tenantOnly := (&service.BarrierSealedError{TenantID: "acme"}).Error()
	if tenantOnly != "service: barrier sealed for tenant: acme" {
		t.Errorf("tenant message = %q", tenantOnly)
	}
	withDB := (&service.BarrierSealedError{TenantID: "acme", Database: "vault"}).Error()
	if withDB != "service: barrier sealed for database: vault (tenant: acme)" {
		t.Errorf("database message = %q", withDB)
	}
}
