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
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/database/objstoredb"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	memorystorage "github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync"
)

// objstoreDropBarrierManager returns a database barrier manager over an
// in-memory system barrier, so the manager wraps each database's backend in
// barrier encryption.
func objstoreDropBarrierManager(t *testing.T) *database.DatabaseBarrierManager {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	strategy, err := seal.NewSoftwareStrategy(context.Background(), []byte("test-master-password"))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	system, err := seal.NewStorageBarrier(logger, seal.NewMemoryBackend(), seal.BarrierConfig{
		RootKeyPath: "system/root-key",
	}, strategy)
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	bm, err := database.NewDatabaseBarrierManager(logger, system)
	if err != nil {
		t.Fatalf("NewDatabaseBarrierManager: %v", err)
	}
	return bm
}

// TestManager_DropReclaimsProviderObjectsInEveryBackendState pins #1599: a
// drop deletes an object-storage database's provider and journal objects
// whatever its backend state -- open, sealed, closed, or failed (the backend
// released under a database still listed as open) -- and whether or not a
// barrier wrapper sits over the store.
func TestManager_DropReclaimsProviderObjectsInEveryBackendState(t *testing.T) {
	states := []struct {
		name  string
		apply func(t *testing.T, db *database.Database)
	}{
		{"open", func(*testing.T, *database.Database) {}},
		{"sealed", func(_ *testing.T, db *database.Database) { db.SetStatus(database.StatusSealed) }},
		{"closed", func(t *testing.T, db *database.Database) {
			if err := db.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
		}},
		{"failed", func(t *testing.T, db *database.Database) {
			if err := db.Backend().Close(); err != nil {
				t.Fatalf("backend Close: %v", err)
			}
		}},
	}
	wrappers := []struct {
		name    string
		barrier bool
	}{
		{"raw store", false},
		{"barrier wrapped", true},
	}
	// Ruling 1350: the drop works the same on a standalone node and on a
	// raft database.
	modes := []struct {
		name string
		raft *database.DatabaseRaftConfig
	}{
		{"standalone", nil},
		{"raft", &database.DatabaseRaftConfig{ClusterMode: database.RaftLocal}},
	}
	for _, mode := range modes {
		for _, w := range wrappers {
			for _, st := range states {
				t.Run(mode.name+"/"+w.name+"/"+st.name, func(t *testing.T) {
					ctx := context.Background()
					root := filepath.Join(t.TempDir(), "objects")
					opts := []database.ManagerOption{database.WithBackendFactory(objstoredb.NewBackendFactory())}
					if w.barrier {
						opts = append(opts, database.WithBarrierManager(objstoreDropBarrierManager(t)))
					}
					mgr := databasetest.NewManager(nil, t.TempDir(), opts...)
					t.Cleanup(func() { _ = mgr.Close() })
					if mode.raft != nil {
						claimer, err := shard.NewClaimer(kvstoretest.NewGuardedMemoryStore())
						if err != nil {
							t.Fatalf("shard.NewClaimer: %v", err)
						}
						mgr.SetShardIDClaimer(claimer)
					}

					cfg := localObjstore("blobs", root)
					if mode.raft != nil {
						raft := *mode.raft
						cfg.Raft = &raft
					}
					var db *database.Database
					var err error
					if w.barrier {
						cfg.DataDir = t.TempDir() // a barrier needs a dedicated store
						cfg.Barrier = &database.DatabaseBarrierConfig{Enabled: true, Mode: "passphrase"}
						db, err = mgr.CreateWithCredentials(ctx, cfg, seal.MustCredentials(ctx, []byte("test-password")))
					} else {
						db, err = mgr.Create(cfg)
					}
					if err != nil {
						t.Fatalf("Create: %v", err)
					}
					if _, wrapped := db.Backend().(*database.BarrierBackend); wrapped != w.barrier {
						t.Fatalf("Backend() barrier wrapped = %v; the %s case needs %v", wrapped, w.name, w.barrier)
					}
					if err := db.Backend().Put(ctx, []byte("key"), []byte("v")); err != nil {
						t.Fatalf("Put: %v", err)
					}
					if len(objects(t, root)) == 0 {
						t.Fatal("no objects written to the provider")
					}
					st.apply(t, db)

					if err := mgr.Drop(ctx, "blobs"); err != nil {
						t.Fatalf("Drop: %v", err)
					}
					if left := objects(t, root); len(left) != 0 {
						t.Fatalf("Drop left provider objects: %v", left)
					}
					if left := objects(t, dbRoot(root, "blobs")+".journal"); len(left) != 0 {
						t.Fatalf("Drop left journal objects: %v", left)
					}
				})
			}
		}
	}
}

// TestManager_DropReclaimsProviderObjectsNeverUsedInThisProcess: a database
// written by an earlier Manager and loaded by OpenAll in the next one is
// dropped before this process touches its backend -- a barrier database
// stays sealed, never unsealed here -- and the drop still reclaims every
// provider and journal object, raw store and barrier wrapped.
func TestManager_DropReclaimsProviderObjectsNeverUsedInThisProcess(t *testing.T) {
	for _, barrier := range []bool{false, true} {
		name := "raw store"
		if barrier {
			name = "barrier wrapped"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			root := filepath.Join(t.TempDir(), "objects")
			dataDir := t.TempDir()
			// Each Manager gets its own barrier manager, as a restarted
			// process does.
			opts := func() []database.ManagerOption {
				o := []database.ManagerOption{database.WithBackendFactory(objstoredb.NewBackendFactory())}
				if barrier {
					o = append(o, database.WithBarrierManager(objstoreDropBarrierManager(t)))
				}
				return o
			}
			first := databasetest.NewManager(nil, dataDir, opts()...)
			cfg := localObjstore("blobs", root)
			var db *database.Database
			var err error
			if barrier {
				cfg.DataDir = t.TempDir()
				cfg.Barrier = &database.DatabaseBarrierConfig{Enabled: true, Mode: "passphrase"}
				db, err = first.CreateWithCredentials(ctx, cfg, seal.MustCredentials(ctx, []byte("test-password")))
			} else {
				db, err = first.Create(cfg)
			}
			if err != nil {
				t.Fatalf("Create: %v", err)
			}
			if err := db.Backend().Put(ctx, []byte("key"), []byte("v")); err != nil {
				t.Fatalf("Put: %v", err)
			}
			if err := first.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			if len(objects(t, root)) == 0 {
				t.Fatal("no objects written to the provider")
			}

			next := databasetest.NewManager(nil, dataDir, opts()...)
			t.Cleanup(func() { _ = next.Close() })
			if err := next.OpenAll(ctx); err != nil {
				t.Fatalf("OpenAll: %v", err)
			}
			loaded, err := next.Get("blobs")
			if err != nil {
				t.Fatalf("Get: %v", err)
			}
			if barrier && loaded.Status() != database.StatusSealed {
				t.Fatalf("status after OpenAll = %s; the barrier database must come up sealed", loaded.Status())
			}
			if err := next.Drop(ctx, "blobs"); err != nil {
				t.Fatalf("Drop: %v", err)
			}
			if left := objects(t, root); len(left) != 0 {
				t.Fatalf("Drop left provider objects: %v", left)
			}
			if left := objects(t, dbRoot(root, "blobs")+".journal"); len(left) != 0 {
				t.Fatalf("Drop left journal objects: %v", left)
			}
		})
	}
}

// errKeyspaceReclaimerDown is the failure faultReclaimer injects.
var errKeyspaceReclaimerDown = errors.New("keyspace reclaimer unavailable")

// faultReclaimer is the keyspace reclaimer a node wires into its Manager
// (service.KeyspaceReclaimService over a real store), with its fence and its
// reclamation able to fail and its unfences counted.
type faultReclaimer struct {
	database.KeyspaceReclaimer
	failFence   atomic.Bool
	failReclaim atomic.Bool
	unfences    atomic.Int32
}

func newFaultReclaimer() *faultReclaimer {
	store := database.NewStandaloneBackend(memorystorage.NewStorage())
	return &faultReclaimer{KeyspaceReclaimer: service.NewKeyspaceReclaimService(service.ReclaimTarget{KV: service.NewBackendKVService(store)})}
}

func (r *faultReclaimer) FenceDatabaseKeyspace(ctx context.Context, tenantID, db, incarnation, claim string) error {
	if r.failFence.Load() {
		return errKeyspaceReclaimerDown
	}
	return r.KeyspaceReclaimer.FenceDatabaseKeyspace(ctx, tenantID, db, incarnation, claim)
}

func (r *faultReclaimer) ReclaimDatabaseKeyspace(ctx context.Context, tenantID, db, incarnation, claim string) error {
	if r.failReclaim.Load() {
		return errKeyspaceReclaimerDown
	}
	return r.KeyspaceReclaimer.ReclaimDatabaseKeyspace(ctx, tenantID, db, incarnation, claim)
}

func (r *faultReclaimer) UnfenceDatabaseKeyspace(ctx context.Context, tenantID, db, incarnation, claim string) error {
	r.unfences.Add(1)
	return r.KeyspaceReclaimer.UnfenceDatabaseKeyspace(ctx, tenantID, db, incarnation, claim)
}

// objstoreDropMode is one way a node runs an object-storage database
// (ruling 1350): standalone, or a raft database on a node whose Manager has
// the keyspace reclaimer it gets in raft.
type objstoreDropMode struct {
	name      string
	raft      bool
	reclaimer bool
}

// objstoreDropModes lists the modes a drop test runs in. A test of the
// keyspace fence runs only where a reclaimer is wired: standalone with one,
// and raft.
func objstoreDropModes(needsReclaimer bool) []objstoreDropMode {
	modes := []objstoreDropMode{{name: "standalone"}}
	if needsReclaimer {
		modes[0] = objstoreDropMode{name: "standalone with keyspace reclaimer", reclaimer: true}
	}
	return append(modes, objstoreDropMode{name: "raft", raft: true, reclaimer: true})
}

// dropRig is one node's data directory and one local provider root, opened
// by as many Managers as the test restarts the node.
type dropRig struct {
	t         *testing.T
	mode      objstoreDropMode
	root      string
	dataDir   string
	reclaimer *faultReclaimer
	claimer   database.ShardIDClaimer
	stopped   map[*database.Manager]bool
	// logger, when set, is the logger of every manager the rig makes.
	logger *slog.Logger
}

func newDropRig(t *testing.T, mode objstoreDropMode) *dropRig {
	t.Helper()
	r := &dropRig{t: t, mode: mode, root: filepath.Join(t.TempDir(), "objects"), dataDir: t.TempDir(),
		stopped: map[*database.Manager]bool{}}
	if mode.reclaimer {
		r.reclaimer = newFaultReclaimer()
	}
	if mode.raft {
		claimer, err := shard.NewClaimer(kvstoretest.NewGuardedMemoryStore())
		if err != nil {
			t.Fatalf("shard.NewClaimer: %v", err)
		}
		r.claimer = claimer
	}
	return r
}

// manager starts the node: a new Manager on the rig's data directory.
func (r *dropRig) manager() *database.Manager {
	r.t.Helper()
	opts := []database.ManagerOption{database.WithBackendFactory(objstoredb.NewBackendFactory())}
	if r.reclaimer != nil {
		opts = append(opts, database.WithKeyspaceReclaimer(r.reclaimer))
	}
	mgr := databasetest.NewManager(r.logger, r.dataDir, opts...)
	if r.claimer != nil {
		mgr.SetShardIDClaimer(r.claimer)
	}
	r.t.Cleanup(func() { r.stop(mgr) })
	return mgr
}

// stop stops the node that runs mgr. A Close error is the provider being
// down under an open database, which is what some tests arrange.
func (r *dropRig) stop(mgr *database.Manager) {
	if r.stopped[mgr] {
		return
	}
	r.stopped[mgr] = true
	_ = mgr.Close()
}

// create creates the database "blobs" on the rig's provider and writes to it.
func (r *dropRig) create(mgr *database.Manager) *database.Database {
	r.t.Helper()
	cfg := localObjstore("blobs", r.root)
	if r.mode.raft {
		cfg.Raft = &database.DatabaseRaftConfig{ClusterMode: database.RaftLocal}
	}
	db, err := mgr.Create(cfg)
	if err != nil {
		r.t.Fatalf("Create: %v", err)
	}
	if err := db.Backend().Put(context.Background(), []byte("key"), []byte("v")); err != nil {
		r.t.Fatalf("Put: %v", err)
	}
	if len(objects(r.t, r.root)) == 0 {
		r.t.Fatal("no objects written to the provider")
	}
	return db
}

// providerDown takes the provider offline: its root becomes a regular file,
// so every open of a namespace under it and every object call fails until
// providerUp puts the objects back.
func (r *dropRig) providerDown() {
	r.t.Helper()
	if err := os.Rename(r.root, r.root+".down"); err != nil {
		r.t.Fatalf("provider down: %v", err)
	}
	if err := os.WriteFile(r.root, nil, 0o600); err != nil {
		r.t.Fatalf("provider down: %v", err)
	}
}

func (r *dropRig) providerUp() {
	r.t.Helper()
	if err := os.Remove(r.root); err != nil {
		r.t.Fatalf("provider up: %v", err)
	}
	if err := os.Rename(r.root+".down", r.root); err != nil {
		r.t.Fatalf("provider up: %v", err)
	}
}

// failMidReclaim drops "blobs" with its backend closed and the provider
// down, so the drop's reclaim cannot reopen the namespace: the drop fails in
// the reclaim of its objects and leaves the record fenced. (A store opened
// before the provider went down keeps its open root and still answers.) The
// provider stays down.
func (r *dropRig) failMidReclaim(mgr *database.Manager) {
	r.t.Helper()
	db, err := mgr.GetIgnoringFence("blobs")
	if err != nil {
		r.t.Fatalf("GetIgnoringFence: %v", err)
	}
	if err := db.Close(); err != nil {
		r.t.Fatalf("Close: %v", err)
	}
	r.providerDown()
	err = mgr.Drop(context.Background(), "blobs")
	var dropErr *database.DropError
	if !errors.As(err, &dropErr) {
		r.t.Fatalf("Drop with the provider down = %v, want *database.DropError", err)
	}
}

// record is the catalog record of "blobs", or the catalog's error.
func (r *dropRig) record() (database.DatabaseMeta, error) {
	return databasetest.Catalog(r.dataDir).Get(context.Background(), "", "blobs")
}

// requireFenced checks that mgr lists "blobs" fenced, refuses a read and a
// write to it, and that its catalog record keeps the fence.
func (r *dropRig) requireFenced(mgr *database.Manager) {
	r.t.Helper()
	listed := false
	for _, info := range mgr.List() {
		if info.Name == "blobs" {
			listed = true
			if info.Status != database.StatusDropping {
				r.t.Fatalf("listed status = %s, want %s", info.Status, database.StatusDropping)
			}
		}
	}
	if !listed {
		r.t.Fatal("the fenced database is not listed")
	}
	if _, err := mgr.Get("blobs"); err == nil {
		r.t.Fatal("Get served a fenced database")
	}
	db, err := mgr.GetIgnoringFence("blobs")
	if err != nil {
		r.t.Fatalf("GetIgnoringFence: %v", err)
	}
	if !db.Dropping() {
		r.t.Fatal("the database is not fenced")
	}
	ctx := context.Background()
	if _, err := db.Backend().Get(ctx, []byte("key")); err == nil {
		r.t.Fatal("a read of a fenced database was served")
	}
	if err := db.Backend().Put(ctx, []byte("key"), []byte("w")); err == nil {
		r.t.Fatal("a write to a fenced database was accepted")
	}
	meta, err := r.record()
	if err != nil {
		r.t.Fatalf("catalog record: %v", err)
	}
	if !meta.Dropping {
		r.t.Fatal("the catalog record lost its fence")
	}
}

// ledgerEntries lists the files of the namespace release ledger.
func (r *dropRig) ledgerEntries() []string {
	r.t.Helper()
	var found []string
	err := filepath.WalkDir(filepath.Join(r.dataDir, "releasing"), func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() {
			found = append(found, path)
		}
		return nil
	})
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		r.t.Fatalf("walk the release ledger: %v", err)
	}
	return found
}

// requireReleased checks that the drop of "blobs" is complete: no catalog
// record, no release entry, and the provider holds no object of the
// database -- no data, no format marker, no owner marker, no journal.
func (r *dropRig) requireReleased() {
	r.t.Helper()
	var notFound *database.NotFoundError
	if _, err := r.record(); !errors.As(err, &notFound) {
		r.t.Fatalf("catalog record after the drop: %v, want *database.NotFoundError", err)
	}
	if left := r.ledgerEntries(); len(left) != 0 {
		r.t.Fatalf("release entries left: %v", left)
	}
	if left := objects(r.t, r.root); len(left) != 0 {
		r.t.Fatalf("the provider holds objects of the dropped database: %v", left)
	}
}

// A drop that failed mid-reclaim leaves its record fenced. A node that
// restarts while the provider is still down cannot open the database, yet
// registers it: listed, fenced, refusing every read and write, so the drop
// can be retried to completion here (go-qrdb#1599 G1).
func TestManager_OpenAll_RegistersAFencedUnopenableObjstoreDatabase(t *testing.T) {
	for _, mode := range objstoreDropModes(false) {
		t.Run(mode.name, func(t *testing.T) {
			r := newDropRig(t, mode)
			first := r.manager()
			r.create(first)
			r.failMidReclaim(first)
			r.stop(first)

			next := r.manager()
			if err := next.OpenAll(context.Background()); err != nil {
				t.Fatalf("OpenAll: %v", err)
			}
			r.requireFenced(next)
		})
	}
}

// The fenced record a restarted node registered while the provider was down
// is dropped by a retry: refused while the provider is down, with the record
// still fenced, and complete once it answers -- through Drop and through
// DropForTenant (go-qrdb#1599 G1).
func TestManager_Drop_RetryAfterRestartWithTheProviderDownCompletes(t *testing.T) {
	drops := []struct {
		name string
		drop func(*database.Manager) error
	}{
		{"Drop", func(m *database.Manager) error { return m.Drop(context.Background(), "blobs") }},
		{"DropForTenant", func(m *database.Manager) error { return m.DropForTenant(context.Background(), "blobs") }},
	}
	for _, mode := range objstoreDropModes(false) {
		for _, d := range drops {
			t.Run(mode.name+"/"+d.name, func(t *testing.T) {
				r := newDropRig(t, mode)
				first := r.manager()
				r.create(first)
				r.failMidReclaim(first)
				r.stop(first)

				next := r.manager()
				if err := next.OpenAll(context.Background()); err != nil {
					t.Fatalf("OpenAll: %v", err)
				}
				var dropErr *database.DropError
				if err := d.drop(next); !errors.As(err, &dropErr) {
					t.Fatalf("%s with the provider down = %v, want *database.DropError", d.name, err)
				}
				r.requireFenced(next)

				r.providerUp()
				if err := d.drop(next); err != nil {
					t.Fatalf("%s once the provider answers: %v", d.name, err)
				}
				r.requireReleased()
			})
		}
	}
}

// keyspaceFaults are the two step-1 failures of a drop that the keyspace
// reclaimer reports: the store fence, and the keyspace reclamation.
var keyspaceFaults = []struct {
	name  string
	fault func(*faultReclaimer) *atomic.Bool
	check func(error) (bool, bool)
}{
	{"store fence", func(r *faultReclaimer) *atomic.Bool { return &r.failFence }, func(err error) (bool, bool) {
		var e *database.KeyspaceFenceError
		return errors.As(err, &e), e != nil && e.RolledBack
	}},
	{"keyspace reclaim", func(r *faultReclaimer) *atomic.Bool { return &r.failReclaim }, func(err error) (bool, bool) {
		var e *database.KeyspaceReclaimError
		return errors.As(err, &e), e != nil && e.RolledBack
	}},
}

// A resumed drop -- its record already fenced by an attempt whose reclaim
// may have begun -- that fails at the store fence or the keyspace reclaim
// keeps the fence: nothing is unfenced, the record stays Dropping, and a
// later attempt completes (go-qrdb#1599 G2).
func TestManager_Drop_ResumedDropThatFailsAtTheStoreFenceStaysFenced(t *testing.T) {
	for _, mode := range objstoreDropModes(true) {
		for _, f := range keyspaceFaults {
			t.Run(mode.name+"/"+f.name, func(t *testing.T) {
				ctx := context.Background()
				r := newDropRig(t, mode)
				mgr := r.manager()
				r.create(mgr)
				r.failMidReclaim(mgr)
				r.providerUp()

				f.fault(r.reclaimer).Store(true)
				before := r.reclaimer.unfences.Load()
				err := mgr.Drop(ctx, "blobs")
				typed, rolledBack := f.check(err)
				if !typed {
					t.Fatalf("resumed Drop = %v, want the %s error", err, f.name)
				}
				if rolledBack {
					t.Fatal("a resumed drop rolled its fence back")
				}
				if n := r.reclaimer.unfences.Load() - before; n != 0 {
					t.Fatalf("UnfenceDatabaseKeyspace called %d times on a resumed drop", n)
				}
				r.requireFenced(mgr)

				f.fault(r.reclaimer).Store(false)
				if err := mgr.Drop(ctx, "blobs"); err != nil {
					t.Fatalf("Drop after the reclaimer recovered: %v", err)
				}
				r.requireReleased()
			})
		}
	}
}

// failUpdateCatalog fails every Update while armed: the durable drop claim
// cannot be written.
type failUpdateCatalog struct {
	database.Catalog
	armed atomic.Bool
}

var errCatalogUpdateFault = errors.New("injected catalog update fault")

func (c *failUpdateCatalog) Update(ctx context.Context, tenantID, name, incarnation string, mutate func(*database.DatabaseMeta) error) error {
	if c.armed.Load() {
		return errCatalogUpdateFault
	}
	return c.Catalog.Update(ctx, tenantID, name, incarnation, mutate)
}

// TestManager_Drop_ResumedDropThatFailsAtTheCatalogClaimStaysFenced: a retry
// of a partly reclaimed drop whose catalog claim fails keeps the database
// fenced in memory, so a resolved handle never reads the incomplete data.
func TestManager_Drop_ResumedDropThatFailsAtTheCatalogClaimStaysFenced(t *testing.T) {
	for _, mode := range objstoreDropModes(true) {
		t.Run(mode.name, func(t *testing.T) {
			ctx := context.Background()
			r := newDropRig(t, mode)
			mgr := r.manager()
			r.create(mgr)
			r.failMidReclaim(mgr)
			r.providerUp()

			cat := &failUpdateCatalog{Catalog: databasetest.Catalog(r.dataDir)}
			cat.armed.Store(true)
			mgr.SetCatalog(cat)
			var fenceErr *database.LocalFenceError
			if err := mgr.Drop(ctx, "blobs"); !errors.As(err, &fenceErr) || !errors.Is(err, errCatalogUpdateFault) {
				t.Fatalf("resumed Drop with the catalog claim failing = %v, want *LocalFenceError", err)
			}
			r.requireFenced(mgr)

			cat.armed.Store(false)
			if err := mgr.Drop(ctx, "blobs"); err != nil {
				t.Fatalf("Drop after the catalog recovered: %v", err)
			}
			r.requireReleased()
		})
	}
}

// fenceAfterFirstGetCatalog answers its first Get with the record as read,
// then fences the record in the catalog (Dropping, same incarnation), as a
// drop on another member does between an open's catalog read and its claim.
type fenceAfterFirstGetCatalog struct {
	database.Catalog
	fenced atomic.Bool
}

func (c *fenceAfterFirstGetCatalog) Get(ctx context.Context, tenantID, name string) (database.DatabaseMeta, error) {
	meta, err := c.Catalog.Get(ctx, tenantID, name)
	if err == nil && c.fenced.CompareAndSwap(false, true) {
		if uerr := c.Catalog.Update(ctx, tenantID, name, meta.Incarnation, func(m *database.DatabaseMeta) error {
			m.Dropping = true
			return nil
		}); uerr != nil {
			return database.DatabaseMeta{}, uerr
		}
	}
	return meta, err
}

// TestManager_OpenAppliesTheRecordReadUnderTheClaim: a record fenced between
// Open's first catalog read and its claim opens fenced, never served.
func TestManager_OpenAppliesTheRecordReadUnderTheClaim(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	mgr := databasetest.NewManager(nil, dataDir)
	if _, err := mgr.Create(database.DatabaseConfig{Name: "blobs", Backend: database.BackendFile}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := mgr.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	next := databasetest.NewManager(nil, dataDir)
	t.Cleanup(func() { _ = next.Close() })
	next.SetCatalog(&fenceAfterFirstGetCatalog{Catalog: databasetest.Catalog(dataDir)})
	db, err := next.Open(ctx, "", "blobs")
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if !db.Dropping() {
		t.Fatal("the database opened without the fence its current record carries")
	}
	if _, err := next.Get("blobs"); err == nil {
		t.Fatal("Get served a database whose record is fenced")
	}
}

// A first drop of a live database that fails at the store fence or the
// keyspace reclaim still rolls its fence back: the database serves reads and
// writes again (G2 does not widen).
func TestManager_Drop_FirstAttemptThatFailsAtTheStoreFenceStillRollsBack(t *testing.T) {
	for _, mode := range objstoreDropModes(true) {
		for _, f := range keyspaceFaults {
			t.Run(mode.name+"/"+f.name, func(t *testing.T) {
				ctx := context.Background()
				r := newDropRig(t, mode)
				mgr := r.manager()
				r.create(mgr)

				f.fault(r.reclaimer).Store(true)
				err := mgr.Drop(ctx, "blobs")
				typed, rolledBack := f.check(err)
				if !typed || !rolledBack {
					t.Fatalf("first Drop = %v, want the %s error rolled back", err, f.name)
				}
				db, err := mgr.Get("blobs")
				if err != nil {
					t.Fatalf("Get after the rollback: %v", err)
				}
				if err := db.Backend().Put(ctx, []byte("key"), []byte("w")); err != nil {
					t.Fatalf("Put after the rollback: %v", err)
				}
				if got, err := db.Backend().Get(ctx, []byte("key")); err != nil || string(got) != "w" {
					t.Fatalf("Get after the rollback = %q, %v", got, err)
				}
				if meta, err := r.record(); err != nil || meta.Dropping {
					t.Fatalf("catalog record after the rollback: dropping=%v, %v", meta.Dropping, err)
				}
			})
		}
	}
}

// releaseFailsAfterDelete is the catalog of a node whose namespace release
// never succeeds after the record's delete: the provider goes down as the
// delete commits, as when the node stops between the two.
type releaseFailsAfterDelete struct {
	database.Catalog
	after func()
}

func (c *releaseFailsAfterDelete) Delete(ctx context.Context, tenantID, name, incarnation, dropClaim string) error {
	err := c.Catalog.Delete(ctx, tenantID, name, incarnation, dropClaim)
	if err == nil {
		c.after()
	}
	return err
}

// The ledger invariant: a catalog delete is preceded by a durable release
// entry, and the entry goes only once ReleaseOwner succeeded. A release that
// fails after the delete is retried at every boot, kept while the provider
// is down, and forgotten once the namespace is released.
func TestManager_Drop_CrashBetweenCatalogDeleteAndReleaseIsReleasedAtBoot(t *testing.T) {
	for _, mode := range objstoreDropModes(false) {
		t.Run(mode.name, func(t *testing.T) {
			ctx := context.Background()
			r := newDropRig(t, mode)
			first := r.manager()
			first.SetCatalog(&releaseFailsAfterDelete{Catalog: databasetest.Catalog(r.dataDir), after: r.providerDown})
			r.create(first)
			if err := first.Drop(ctx, "blobs"); err != nil {
				t.Fatalf("Drop: %v", err)
			}
			var notFound *database.NotFoundError
			if _, err := r.record(); !errors.As(err, &notFound) {
				t.Fatalf("catalog record after the delete: %v, want *database.NotFoundError", err)
			}
			if len(r.ledgerEntries()) == 0 {
				t.Fatal("no release entry on disk after a delete whose release failed")
			}
			r.stop(first)

			// The provider is still down: the boot retry fails and keeps
			// the entry.
			down := r.manager()
			if err := down.OpenAll(ctx); err != nil {
				t.Fatalf("OpenAll: %v", err)
			}
			if len(r.ledgerEntries()) == 0 {
				t.Fatal("the release entry was forgotten while ReleaseOwner could not run")
			}
			r.stop(down)

			r.providerUp()
			if len(objects(t, r.root)) == 0 {
				t.Fatal("the owner marker is gone before any release succeeded")
			}
			up := r.manager()
			if err := up.OpenAll(ctx); err != nil {
				t.Fatalf("OpenAll: %v", err)
			}
			r.requireReleased()
		})
	}
}

// A power loss before the ledger directory is synced loses the release
// entry. The drop refuses to delete the catalog record without a durable
// entry, so the record stays, fenced, and a retried drop completes with the
// namespace released.
func TestManager_Drop_PowerLossBeforeLedgerSyncKeepsTheRecord(t *testing.T) {
	for _, mode := range objstoreDropModes(false) {
		t.Run(mode.name, func(t *testing.T) {
			ctx := context.Background()
			r := newDropRig(t, mode)
			mgr := r.manager()
			r.create(mgr)

			ledger := filepath.Join(r.dataDir, "releasing")
			powerLoss := errors.New("power lost before the ledger directory sync")
			restore := fsync.SetForTest(func(dir string) error {
				if dir == ledger || strings.HasPrefix(dir, ledger+string(filepath.Separator)) {
					return powerLoss
				}
				return nil
			})
			err := mgr.Drop(ctx, "blobs")
			restore()
			if !errors.Is(err, powerLoss) {
				t.Fatalf("Drop = %v, want the ledger sync failure", err)
			}
			// The unsynced entry did not survive the power loss.
			if err := os.RemoveAll(ledger); err != nil {
				t.Fatalf("remove the unsynced ledger: %v", err)
			}
			meta, err := r.record()
			if err != nil {
				t.Fatalf("catalog record after the failed drop: %v", err)
			}
			if !meta.Dropping {
				t.Fatal("the catalog record lost its fence")
			}

			if err := mgr.Drop(ctx, "blobs"); err != nil {
				t.Fatalf("retried Drop: %v", err)
			}
			r.requireReleased()
		})
	}
}

// logBuffer is a log sink safe for the concurrent writes of a manager's
// goroutines.
type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// providerSnapshot reads every object under root: path to contents.
func providerSnapshot(t *testing.T, root string) map[string][]byte {
	t.Helper()
	snap := map[string][]byte{}
	for _, path := range objects(t, root) {
		data, err := os.ReadFile(filepath.Clean(path))
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		snap[path] = data
	}
	return snap
}

// requireProviderUnchanged checks that the provider holds exactly the
// objects of before, each byte-identical.
func requireProviderUnchanged(t *testing.T, root string, before map[string][]byte) {
	t.Helper()
	after := providerSnapshot(t, root)
	for path, data := range before {
		got, ok := after[path]
		if !ok {
			t.Fatalf("release deleted the provider object %s", path)
		}
		if !bytes.Equal(got, data) {
			t.Fatalf("release changed the provider object %s", path)
		}
	}
	for path := range after {
		if _, ok := before[path]; !ok {
			t.Fatalf("release wrote the provider object %s", path)
		}
	}
}

// releaseRig creates "blobs" on a rig whose managers log to the returned
// buffer, and snapshots the objects the provider holds for it.
func releaseRig(t *testing.T, mode objstoreDropMode) (*dropRig, *database.Manager, *database.Database, *logBuffer, map[string][]byte) {
	t.Helper()
	r := newDropRig(t, mode)
	logs := &logBuffer{}
	r.logger = slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	mgr := r.manager()
	db := r.create(mgr)
	return r, mgr, db, logs, providerSnapshot(t, r.root)
}

// requireObjectsKeptLine checks the release logged the namespace whose
// objects it kept, and no setting of the provider.
func requireObjectsKeptLine(t *testing.T, logs *logBuffer, incarnation, root string) {
	t.Helper()
	out := logs.String()
	var line string
	for _, l := range strings.Split(out, "\n") {
		if strings.Contains(l, "provider objects kept") {
			line = l
		}
	}
	if line == "" {
		t.Fatalf("no log line names the kept provider objects; log:\n%s", out)
	}
	for _, want := range []string{"provider=local", "name=blobs", "incarnation=" + incarnation} {
		if !strings.Contains(line, want) {
			t.Fatalf("log line %q lacks %q", line, want)
		}
	}
	if strings.Contains(line, root) {
		t.Fatalf("log line %q carries a provider setting", line)
	}
}

// A node that finds the catalog record of an object-storage database it
// owns gone releases its entry and deletes no object: every object stays
// byte-identical, and the release logs the namespace it kept (ruling 1888,
// QR-9c (a); go-qrdb#1599 slice 6).
func TestManager_ReleaseOfAnOwnedObjstoreDatabaseWhoseRecordIsGone(t *testing.T) {
	for _, mode := range objstoreDropModes(false) {
		t.Run(mode.name, func(t *testing.T) {
			ctx := context.Background()
			r, mgr, db, logs, before := releaseRig(t, mode)
			incarnation := db.Incarnation()
			// The record goes behind the node's back: a drop finished
			// elsewhere, or the catalog was restored to an earlier state.
			if err := databasetest.Catalog(r.dataDir).Delete(ctx, "", "blobs", incarnation, ""); err != nil {
				t.Fatalf("catalog Delete: %v", err)
			}

			var notFound *database.NotFoundError
			if _, err := mgr.GetOwnedIgnoringFence("blobs", ""); !errors.As(err, &notFound) {
				t.Fatalf("lookup after the record went = %v, want *database.NotFoundError", err)
			}
			if _, ok := mgr.Local("blobs", ""); ok {
				t.Fatal("the entry was kept although its record is gone")
			}
			requireProviderUnchanged(t, r.root, before)
			requireObjectsKeptLine(t, logs, incarnation, r.root)
			if len(r.ledgerEntries()) != 0 {
				t.Fatal("release wrote a namespace release entry")
			}

			// A restart does not reclaim them either.
			r.stop(mgr)
			next := r.manager()
			if err := next.OpenAll(ctx); err != nil {
				t.Fatalf("OpenAll: %v", err)
			}
			requireProviderUnchanged(t, r.root, before)
		})
	}
}

// A node that finds the record of an object-storage database it owns
// replaced by another incarnation releases the old entry and deletes no
// object of it: every object stays byte-identical, and the release logs the
// old incarnation's namespace (ruling 1888, QR-9c (a); go-qrdb#1599 slice 6).
func TestManager_ReleaseOfAnOwnedObjstoreDatabaseOfAnotherIncarnation(t *testing.T) {
	for _, mode := range objstoreDropModes(false) {
		t.Run(mode.name, func(t *testing.T) {
			ctx := context.Background()
			r, mgr, db, logs, before := releaseRig(t, mode)
			incarnation := db.Incarnation()
			cat := databasetest.Catalog(r.dataDir)
			if err := cat.Delete(ctx, "", "blobs", incarnation, ""); err != nil {
				t.Fatalf("catalog Delete: %v", err)
			}
			if err := cat.Create(ctx, database.DatabaseMeta{Name: "blobs", Backend: database.BackendMemory, Incarnation: "successor"}); err != nil {
				t.Fatalf("catalog Create of the successor: %v", err)
			}

			got, err := mgr.GetOwnedIgnoringFence("blobs", "")
			if err != nil {
				t.Fatalf("lookup after the record was replaced: %v", err)
			}
			if got.Incarnation() != "successor" {
				t.Fatalf("lookup resolved incarnation %q, want the successor", got.Incarnation())
			}
			requireProviderUnchanged(t, r.root, before)
			requireObjectsKeptLine(t, logs, incarnation, r.root)
			if len(r.ledgerEntries()) != 0 {
				t.Fatal("release wrote a namespace release entry")
			}
		})
	}
}

// releaseUnrecorded deletes the catalog record of "blobs" behind mgr's back
// and has mgr release the entry it still holds.
func releaseUnrecorded(t *testing.T, mgr *database.Manager, dataDir, incarnation string) {
	t.Helper()
	if err := databasetest.Catalog(dataDir).Delete(context.Background(), "", "blobs", incarnation, ""); err != nil {
		t.Fatalf("catalog Delete: %v", err)
	}
	var notFound *database.NotFoundError
	if _, err := mgr.GetOwnedIgnoringFence("blobs", ""); !errors.As(err, &notFound) {
		t.Fatalf("lookup after the record went = %v, want *database.NotFoundError", err)
	}
	if _, ok := mgr.Local("blobs", ""); ok {
		t.Fatal("the entry was kept although its record is gone")
	}
}

// nodeBucketManager returns a manager over dataDir as a node with a bucket
// composes it: the real opener over the local provider, whose objects sit
// under the returned directory.
func nodeBucketManager(t *testing.T, dataDir string, logs *logBuffer) (*database.Manager, string) {
	t.Helper()
	return bucketManager(t, dataDir, qrdbconfig.StorageConfig{}, logs), filepath.Join(dataDir, "objstore")
}

// bucketManager is nodeBucketManager for a node with the storage section
// storageCfg.
func bucketManager(t *testing.T, dataDir string, storageCfg qrdbconfig.StorageConfig, logs *logBuffer) *database.Manager {
	t.Helper()
	mgr := databasetest.NewManager(slog.New(slog.NewTextHandler(logs, nil)), dataDir,
		database.WithObjstoreOpener(lifecycle.NewDatabaseObjstoreOpener(dataDir, storageCfg, nil)))
	t.Cleanup(func() { _ = mgr.Close() })
	return mgr
}

// localBucket is the storage section of a node whose bucket is the local
// directory path.
func localBucket(path string) qrdbconfig.StorageConfig {
	return qrdbconfig.StorageConfig{Objstore: qrdbconfig.ObjstoreConfig{Provider: "local", Settings: map[string]string{"path": path}}}
}

// logLine returns the one line of logs that contains text, "" for none.
func logLine(t *testing.T, logs *logBuffer, text string) string {
	t.Helper()
	line := ""
	for _, l := range strings.Split(logs.String(), "\n") {
		if !strings.Contains(l, text) {
			continue
		}
		if line != "" {
			t.Fatalf("more than one log line contains %q", text)
		}
		line = l
	}
	return line
}

// A node that releases a database kept in its own bucket, with no Objstore
// block, deletes no object and names the prefix the objects stay under. The
// opener and the manager agree on the prefix: it is compared with the
// objects the real opener wrote (go-qrdb#3232).
func TestManager_ReleaseOfANodeBucketDatabaseWhoseRecordIsGone(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	first, bucket := nodeBucketManager(t, dataDir, &logBuffer{})
	db, err := first.Create(database.DatabaseConfig{Name: "blobs", Backend: database.BackendObjstore})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := db.Backend().Put(ctx, []byte("key"), []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// The next start replays the WAL into a segment in the bucket.
	logs := &logBuffer{}
	mgr, _ := nodeBucketManager(t, dataDir, logs)
	if err := mgr.OpenAll(ctx); err != nil {
		t.Fatalf("OpenAll: %v", err)
	}
	db, err = mgr.Get("blobs")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	dirs, err := filepath.Glob(filepath.Join(bucket, "db-*"))
	if err != nil || len(dirs) != 1 {
		t.Fatalf("database prefixes in the bucket = %v, %v; want one", dirs, err)
	}
	before := providerSnapshot(t, bucket)
	if len(providerSnapshot(t, dirs[0])) == 0 {
		t.Fatal("no objects written under the database's prefix")
	}

	releaseUnrecorded(t, mgr, dataDir, db.Incarnation())
	requireProviderUnchanged(t, bucket, before)
	line := logLine(t, logs, "provider objects kept")
	for _, want := range []string{"level=WARN", "provider=node", "tenant=", "name=blobs", "incarnation=" + db.Incarnation(), "prefix=" + filepath.Base(dirs[0])} {
		if !strings.Contains(line, want) {
			t.Fatalf("log line %q lacks %q; log:\n%s", line, want, logs)
		}
	}
	if strings.Contains(line, dataDir) {
		t.Fatalf("log line %q carries a provider setting", line)
	}
}

// A bucket prefix that cannot be read is logged as such and does not stop
// the release (go-qrdb#3232).
func TestManager_ReleaseOfANodeBucketDatabaseWithNoReadablePrefix(t *testing.T) {
	for name, spoil := range map[string]func(marker string) error{
		"missing":      os.Remove,
		"wrong length": func(marker string) error { return os.WriteFile(marker, []byte("SENTINEL"), 0o600) },
		"not hex": func(marker string) error {
			return os.WriteFile(marker, []byte(strings.Repeat("SENTINEL", 4)), 0o600)
		},
	} {
		t.Run(name, func(t *testing.T) {
			dataDir := t.TempDir()
			logs := &logBuffer{}
			mgr, bucket := nodeBucketManager(t, dataDir, logs)
			db, err := mgr.Create(database.DatabaseConfig{Name: "blobs", Backend: database.BackendObjstore})
			if err != nil {
				t.Fatalf("Create: %v", err)
			}
			if err := spoil(filepath.Join(db.DataDir(), "QRDB-OBJSTORE-INSTANCE")); err != nil {
				t.Fatalf("spoil the instance file: %v", err)
			}
			before := providerSnapshot(t, bucket)

			releaseUnrecorded(t, mgr, dataDir, db.Incarnation())
			requireProviderUnchanged(t, bucket, before)
			line := logLine(t, logs, "bucket prefix could not be read")
			for _, want := range []string{"level=WARN", "provider=node", "name=blobs", "incarnation=" + db.Incarnation(), "error="} {
				if !strings.Contains(line, want) {
					t.Fatalf("log line %q lacks %q; log:\n%s", line, want, logs)
				}
			}
			if strings.Contains(line, "SENTINEL") {
				t.Fatalf("log line %q repeats the file's content", line)
			}
			if kept := logLine(t, logs, "provider objects kept"); kept != "" {
				t.Fatalf("a release with no readable prefix also logged %q", kept)
			}
		})
	}
}

// A released database that keeps nothing in object storage gets no line
// about objects (go-qrdb#3232).
func TestManager_ReleaseOfADatabaseWithoutObjectStorageNamesNoObjects(t *testing.T) {
	dataDir := t.TempDir()
	logs := &logBuffer{}
	mgr, _ := nodeBucketManager(t, dataDir, logs)
	db, err := mgr.Create(database.DatabaseConfig{Name: "blobs", Backend: database.BackendMemory})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	releaseUnrecorded(t, mgr, dataDir, db.Incarnation())
	if logLine(t, logs, "database released") == "" {
		t.Fatalf("the release was not logged; log:\n%s", logs)
	}
	if strings.Contains(logs.String(), "release deletes no object") {
		t.Fatalf("a database without object storage logged kept objects; log:\n%s", logs)
	}
}

// A bucket root inside the directory of the released database is not removed
// with it: every object stays, those of another database in the bucket
// included, and the line that says so is true. The database's own local state
// goes, so a successor of the name never opens the old prefix (go-qrdb#3232).
func TestManager_ReleaseKeepsABucketInsideTheDatabaseDirectory(t *testing.T) {
	for name, tc := range map[string]struct {
		bucket  string // below the directory of "blobs"
		backend database.BackendType
	}{
		"directly below":           {bucket: "bucket", backend: database.BackendObjstore},
		"deeper":                   {bucket: "a/b", backend: database.BackendObjstore},
		"database without objects": {bucket: "bucket", backend: database.BackendFile},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			dataDir := t.TempDir()
			dbDir := filepath.Join(dataDir, "databases", "blobs")
			bucket := filepath.Join(dbDir, filepath.FromSlash(tc.bucket))
			node := localBucket(bucket)
			first := bucketManager(t, dataDir, node, &logBuffer{})
			for _, c := range []database.DatabaseConfig{{Name: "blobs", Backend: tc.backend}, {Name: "other", Backend: database.BackendObjstore}} {
				db, err := first.Create(c)
				if err != nil {
					t.Fatalf("Create %s: %v", c.Name, err)
				}
				if err := db.Backend().Put(ctx, []byte("key"), []byte("v")); err != nil {
					t.Fatalf("Put %s: %v", c.Name, err)
				}
			}
			if err := first.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			logs := &logBuffer{}
			mgr := bucketManager(t, dataDir, node, logs)
			if err := mgr.OpenAll(ctx); err != nil {
				t.Fatalf("OpenAll: %v", err)
			}
			db, err := mgr.Get("blobs")
			if err != nil {
				t.Fatalf("Get: %v", err)
			}
			before := providerSnapshot(t, bucket)
			if len(before) < 2 {
				t.Fatalf("the bucket holds %d objects, want the format marker and a segment", len(before))
			}

			releaseUnrecorded(t, mgr, dataDir, db.Incarnation())
			requireProviderUnchanged(t, bucket, before)
			if kept := logLine(t, logs, "provider objects kept"); (kept != "") != (tc.backend == database.BackendObjstore) {
				t.Fatalf("kept line = %q for backend %s; log:\n%s", kept, tc.backend, logs)
			}
			if logLine(t, logs, "directory kept in part") == "" {
				t.Fatalf("the directory that stays is not logged; log:\n%s", logs)
			}
			// Only the way to the bucket, and its journal sibling, are left.
			top, _, _ := strings.Cut(tc.bucket, "/")
			entries, err := os.ReadDir(dbDir)
			if err != nil {
				t.Fatalf("ReadDir: %v", err)
			}
			for _, e := range entries {
				if e.Name() != top && e.Name() != top+".journal" {
					t.Fatalf("release left %s of the database", e.Name())
				}
			}
		})
	}
}

// A node whose bucket is the directory of the released database itself, or its
// store directory, keeps every object. The instance file goes, so no later
// store of the name opens the old prefix (go-qrdb#3232).
func TestManager_ReleaseKeepsABucketThatIsTheDatabaseDirectory(t *testing.T) {
	t.Run("database directory", func(t *testing.T) { requireReleaseKeepsBucketAt(t, "") })
	t.Run("store directory", func(t *testing.T) { requireReleaseKeepsBucketAt(t, "data") })
}

// requireReleaseKeepsBucketAt releases the database "blobs" of a node bucket
// at sub of the database's own directory.
func requireReleaseKeepsBucketAt(t *testing.T, sub string) {
	t.Helper()
	ctx := context.Background()
	dataDir := t.TempDir()
	bucket := filepath.Join(dataDir, "databases", "blobs", sub)
	logs := &logBuffer{}
	mgr := bucketManager(t, dataDir, localBucket(bucket), logs)
	// The first database of the bucket writes its format marker.
	if _, err := mgr.Create(database.DatabaseConfig{Name: "other", Backend: database.BackendObjstore}); err != nil {
		t.Fatalf("Create other: %v", err)
	}
	db, err := mgr.Create(database.DatabaseConfig{Name: "blobs", Backend: database.BackendObjstore})
	if err != nil {
		t.Fatalf("Create blobs: %v", err)
	}
	marker := filepath.Join(db.DataDir(), "QRDB-OBJSTORE-INSTANCE")
	instance, err := os.ReadFile(marker)
	if err != nil {
		t.Fatalf("read the instance file: %v", err)
	}
	object := filepath.Join(bucket, "db-"+string(instance), "segment")
	if err := os.MkdirAll(filepath.Dir(object), 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(object, []byte("v"), 0o600); err != nil {
		t.Fatalf("write the object: %v", err)
	}

	if err := databasetest.Catalog(dataDir).Delete(ctx, "", "blobs", db.Incarnation(), ""); err != nil {
		t.Fatalf("catalog Delete: %v", err)
	}
	var notFound *database.NotFoundError
	if _, err := mgr.GetOwnedIgnoringFence("blobs", ""); !errors.As(err, &notFound) {
		t.Fatalf("lookup after the record went = %v, want *database.NotFoundError", err)
	}
	for _, path := range []string{object, filepath.Join(bucket, "qrdb-objstore-format")} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("release did not keep the object: %v", err)
		}
	}
	if _, err := os.Stat(marker); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("the instance file after the release: %v, want it gone", err)
	}
	if line := logLine(t, logs, "provider objects kept"); !strings.Contains(line, "prefix=db-"+string(instance)) {
		t.Fatalf("log line %q does not name the prefix; log:\n%s", line, logs)
	}

	// No successor of the name finds anything of the old database. One whose
	// store directory is the bucket is refused: the old store's local files
	// stay in it, without the instance file that names their prefix.
	next, err := mgr.Create(database.DatabaseConfig{Name: "blobs", Backend: database.BackendObjstore})
	if bucket == filepath.Dir(marker) {
		var refused *lifecycle.ObjstoreInstanceError
		if !errors.As(err, &refused) {
			t.Fatalf("Create a successor in the bucket = %v, want *lifecycle.ObjstoreInstanceError", err)
		}
		if _, err := os.Stat(object); err != nil {
			t.Fatalf("the refused successor did not keep the object: %v", err)
		}
		return
	}
	if err != nil {
		t.Fatalf("Create a successor: %v", err)
	}
	successor, err := os.ReadFile(filepath.Join(next.DataDir(), "QRDB-OBJSTORE-INSTANCE"))
	if err != nil {
		t.Fatalf("read the successor's instance file: %v", err)
	}
	if bytes.Equal(successor, instance) {
		t.Fatalf("the successor opened the old prefix db-%s", instance)
	}
	if _, err := os.Stat(object); err != nil {
		t.Fatalf("the successor did not keep the object: %v", err)
	}
}

// A database in the node's bucket whose record names another incarnation is
// released as one whose record is gone: the line names the old prefix, the
// old objects stay, and the lookup returns the successor (go-qrdb#3232).
func TestManager_ReleaseOfANodeBucketDatabaseOfAnotherIncarnation(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	logs := &logBuffer{}
	mgr, bucket := nodeBucketManager(t, dataDir, logs)
	db, err := mgr.Create(database.DatabaseConfig{Name: "blobs", Backend: database.BackendObjstore})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	instance, err := os.ReadFile(filepath.Join(db.DataDir(), "QRDB-OBJSTORE-INSTANCE"))
	if err != nil {
		t.Fatalf("read the instance file: %v", err)
	}
	prefix := "db-" + string(instance)
	// An object under the old prefix, whatever the engine has flushed.
	if err := os.MkdirAll(filepath.Join(bucket, prefix), 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(bucket, prefix, "segment"), []byte("v"), 0o600); err != nil {
		t.Fatalf("write the object: %v", err)
	}
	before := providerSnapshot(t, bucket)
	cat := databasetest.Catalog(dataDir)
	if err := cat.Delete(ctx, "", "blobs", db.Incarnation(), ""); err != nil {
		t.Fatalf("catalog Delete: %v", err)
	}
	if err := cat.Create(ctx, database.DatabaseMeta{Name: "blobs", Backend: database.BackendObjstore, Incarnation: "successor"}); err != nil {
		t.Fatalf("catalog Create of the successor: %v", err)
	}

	got, err := mgr.GetOwnedIgnoringFence("blobs", "")
	if err != nil {
		t.Fatalf("lookup after the record was replaced: %v", err)
	}
	if got.Incarnation() != "successor" {
		t.Fatalf("lookup resolved incarnation %q, want the successor", got.Incarnation())
	}
	line := logLine(t, logs, "provider objects kept")
	for _, want := range []string{"level=WARN", "provider=node", "name=blobs", "incarnation=" + db.Incarnation(), "prefix=" + prefix} {
		if !strings.Contains(line, want) {
			t.Fatalf("log line %q lacks %q; log:\n%s", line, want, logs)
		}
	}
	after := providerSnapshot(t, bucket)
	for path, data := range before {
		if !bytes.Equal(after[path], data) {
			t.Fatalf("release deleted or changed the object %s", path)
		}
	}
	// The successor's store is a new one, not the old prefix.
	next, err := os.ReadFile(filepath.Join(got.DataDir(), "QRDB-OBJSTORE-INSTANCE"))
	if err != nil {
		t.Fatalf("read the successor's instance file: %v", err)
	}
	if bytes.Equal(next, instance) {
		t.Fatal("the successor opened the prefix of the released database")
	}
}

// An instance file that is a named pipe does not hold the release, and one
// that is large is not read whole (go-qrdb#3232).
func TestManager_ReleaseReadsNoSpecialOrLargeInstanceFile(t *testing.T) {
	const large = 256 << 20
	for name, spoil := range map[string]func(marker string) error{
		"named pipe": func(marker string) error { return syscall.Mkfifo(marker, 0o600) },
		"large": func(marker string) error {
			if err := os.WriteFile(marker, nil, 0o600); err != nil {
				return err
			}
			return os.Truncate(marker, large)
		},
	} {
		t.Run(name, func(t *testing.T) {
			dataDir := t.TempDir()
			logs := &logBuffer{}
			mgr, _ := nodeBucketManager(t, dataDir, logs)
			db, err := mgr.Create(database.DatabaseConfig{Name: "blobs", Backend: database.BackendObjstore})
			if err != nil {
				t.Fatalf("Create: %v", err)
			}
			marker := filepath.Join(db.DataDir(), "QRDB-OBJSTORE-INSTANCE")
			if err := os.Remove(marker); err != nil {
				t.Fatalf("remove the instance file: %v", err)
			}
			if err := spoil(marker); err != nil {
				t.Fatalf("spoil the instance file: %v", err)
			}
			if err := databasetest.Catalog(dataDir).Delete(context.Background(), "", "blobs", db.Incarnation(), ""); err != nil {
				t.Fatalf("catalog Delete: %v", err)
			}
			var start, end runtime.MemStats
			runtime.ReadMemStats(&start)
			released := make(chan error, 1)
			go func() {
				_, err := mgr.GetOwnedIgnoringFence("blobs", "")
				released <- err
			}()
			select {
			case err = <-released:
			case <-time.After(10 * time.Second):
				// A writer that comes and goes ends the blocked read.
				if w, werr := os.OpenFile(marker, os.O_WRONLY|syscall.O_NONBLOCK, 0); werr == nil {
					_ = w.Close()
				}
				<-released
				t.Fatal("the release waited for a writer of the instance file")
			}
			runtime.ReadMemStats(&end)
			var notFound *database.NotFoundError
			if !errors.As(err, &notFound) {
				t.Fatalf("lookup after the record went = %v, want *database.NotFoundError", err)
			}
			if got := end.TotalAlloc - start.TotalAlloc; got >= large/2 {
				t.Fatalf("the release allocated %d bytes for an instance file of %d", got, large)
			}
			if line := logLine(t, logs, "bucket prefix could not be read"); !strings.Contains(line, "does not hold an instance id") {
				t.Fatalf("log line %q does not say the file is malformed; log:\n%s", line, logs)
			}
			if _, err := os.Lstat(marker); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("the instance file after the release: %v, want it gone", err)
			}
		})
	}
}
