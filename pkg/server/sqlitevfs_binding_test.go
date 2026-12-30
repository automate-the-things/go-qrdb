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
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/sqlitevfs"
	"github.com/jeremyhahn/go-qrdb/pkg/sqlitevfs/moderncvfs"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// A stock SQLite application (database/sql over modernc.org/sqlite) on the
// tier 1 binding, VFS qrdb, over the page stores the server's services back
// (row #926): CRUD, a second holder's writer refused with SQLITE_BUSY until
// the first commits, a VACUUM published through the stage prefix move, a
// commit past the tenant's quota refused with SQLITE_FULL, and two tenants'
// databases of the same name kept apart, on the prefix, volume and raft
// isolation types.

// bindingStoreParam is the URI parameter naming the prepared page store a
// connection opens.
const bindingStoreParam = "qrdb_test_store"

// bindingStores holds the page stores the test's Opener hands out, by the
// bindingStoreParam value.
type bindingStores struct{ m sync.Map }

func (s *bindingStores) open(_ context.Context, _ string, params url.Values) (*sqlitevfs.Store, error) {
	key := params.Get(bindingStoreParam)
	v, ok := s.m.Load(key)
	if !ok {
		return nil, fmt.Errorf("no page store %q", key)
	}
	return v.(*sqlitevfs.Store), nil
}

// bindingOpen opens a database/sql handle with one connection on VFS qrdb
// over store, registered under key.
func bindingOpen(t *testing.T, stores *bindingStores, key string, store *sqlitevfs.Store) *sql.DB {
	t.Helper()
	stores.m.Store(key, store)
	db, err := sql.Open("sqlite", "file:"+wiringDB+"?vfs="+moderncvfs.VFSName+"&"+bindingStoreParam+"="+url.QueryEscape(key))
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func bindingExec(t *testing.T, db interface {
	Exec(string, ...any) (sql.Result, error)
}, q string,
) {
	t.Helper()
	if _, err := db.Exec(q); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

// bindingState returns the row count and sum of t's ids, and checks the
// database's integrity.
func bindingState(t *testing.T, db *sql.DB) (n, sum int64) {
	t.Helper()
	if err := db.QueryRow("select count(*), coalesce(sum(id), 0) from t").Scan(&n, &sum); err != nil {
		t.Fatalf("select from t: %v", err)
	}
	var check string
	if err := db.QueryRow("pragma integrity_check").Scan(&check); err != nil || check != "ok" {
		t.Fatalf("integrity_check = %q, %v", check, err)
	}
	return n, sum
}

// bindingCode is the SQLite result code of err (the primary code in its
// low byte), -1 if err is not a *sqlite.Error.
func bindingCode(err error) int {
	var se *sqlite.Error
	if errors.As(err, &se) {
		return se.Code() & 0xff
	}
	return -1
}

func TestSQLiteVFSBinding_StockSQLiteOverServices(t *testing.T) {
	stores := &bindingStores{}
	if err := moderncvfs.Register(stores.open); err != nil {
		t.Fatalf("Register: %v", err)
	}
	t.Cleanup(func() {
		if err := moderncvfs.Unregister(); err != nil {
			t.Errorf("Unregister: %v", err)
		}
	})
	for name, scene := range lockScenesWith {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			q := newQuotaScene(t, scene)
			a := q.store(t, lockTenantA, lockHolderA)
			dbA := bindingOpen(t, stores, name+"-a-1", a.store)
			dbA2 := bindingOpen(t, stores, name+"-a-2", q.store(t, lockTenantA, lockHolderB).store)
			dbB := bindingOpen(t, stores, name+"-b-1", q.store(t, lockTenantB, lockHolderB).store)

			// CRUD.
			bindingExec(t, dbA, "create table t(id integer primary key, v blob)")
			bindingExec(t, dbA, "insert into t(id, v) values(1, randomblob(300)), (2, randomblob(300)), (3, randomblob(300))")
			bindingExec(t, dbA, "update t set v = randomblob(200) where id = 2")
			bindingExec(t, dbA, "delete from t where id = 3")
			if n, sum := bindingState(t, dbA); n != 2 || sum != 3 {
				t.Fatalf("tenant A rows = %d (ids sum %d), want 2 (3)", n, sum)
			}

			// A second holder's writer is SQLITE_BUSY until the first commits.
			conn, err := dbA.Conn(ctx)
			if err != nil {
				t.Fatalf("Conn: %v", err)
			}
			bindingExec(t, conn2db{ctx, conn}, "begin immediate")
			bindingExec(t, conn2db{ctx, conn}, "insert into t(id, v) values(10, randomblob(300))")
			if _, err := dbA2.Exec("insert into t(id, v) values(20, randomblob(300))"); bindingCode(err) != sqlite3.SQLITE_BUSY {
				t.Fatalf("second holder's writer err = %v (code %d), want SQLITE_BUSY", err, bindingCode(err))
			}
			bindingExec(t, conn2db{ctx, conn}, "commit")
			if err := conn.Close(); err != nil {
				t.Fatalf("Conn.Close: %v", err)
			}
			bindingExec(t, dbA2, "insert into t(id, v) values(20, randomblob(300))")
			if n, sum := bindingState(t, dbA); n != 4 || sum != 33 {
				t.Fatalf("tenant A rows after both writers = %d (ids sum %d), want 4 (33)", n, sum)
			}

			// VACUUM rewrites every page, above the stage threshold: one
			// staged publish through the prefix move, no stage key left.
			bindingExec(t, dbA, "vacuum")
			if n, sum := bindingState(t, dbA); n != 4 || sum != 33 {
				t.Fatalf("tenant A rows after vacuum = %d (ids sum %d), want 4 (33)", n, sum)
			}
			now, err := a.backend.Revision(ctx)
			if err != nil {
				t.Fatalf("Revision: %v", err)
			}
			stageRoot, err := sqlitevfs.StageRoot(wiringDB)
			if err != nil {
				t.Fatalf("StageRoot: %v", err)
			}
			if live, err := a.backend.Keys(ctx, stageRoot, now); err != nil || len(live) != 0 {
				t.Fatalf("live stage keys after vacuum = %q, %v, want none", live, err)
			}

			// Tenant B's database of the same name is its own.
			if n, err := dbB.Exec("select count(*) from t"); err == nil {
				t.Fatalf("tenant B sees tenant A's table t (%v)", n)
			}
			bindingExec(t, dbB, "create table t(id integer primary key, v blob)")
			bindingExec(t, dbB, "insert into t(id, v) values(100, randomblob(50))")
			if n, sum := bindingState(t, dbB); n != 1 || sum != 100 {
				t.Fatalf("tenant B rows = %d (ids sum %d), want 1 (100)", n, sum)
			}
			if n, sum := bindingState(t, dbA); n != 4 || sum != 33 {
				t.Fatalf("tenant A rows beside tenant B = %d (ids sum %d), want 4 (33)", n, sum)
			}

			// A commit past tenant A's quota is SQLITE_FULL; the database
			// stays readable and unchanged. The services read the limit
			// when they are resolved, so the connection opens after it.
			q.ts.limit.Store(q.acct.Usage(lockTenantA) + wiringPageSize)
			dbFull := bindingOpen(t, stores, name+"-a-3", q.store(t, lockTenantA, lockHolderA).store)
			if _, err := dbFull.Exec("insert into t(id, v) values(30, randomblob(20000))"); bindingCode(err) != sqlite3.SQLITE_FULL {
				t.Fatalf("commit past the quota err = %v (code %d), want SQLITE_FULL", err, bindingCode(err))
			}
			for _, db := range []*sql.DB{dbFull, dbA} {
				if n, sum := bindingState(t, db); n != 4 || sum != 33 {
					t.Fatalf("tenant A rows after SQLITE_FULL = %d (ids sum %d), want 4 (33)", n, sum)
				}
			}
			// The writer lock is free again: the first holder commits a
			// row small enough for its own (unlimited) services.
			bindingExec(t, dbA, "insert into t(id, v) values(30, randomblob(100))")
			if n, sum := bindingState(t, dbFull); n != 5 || sum != 63 {
				t.Fatalf("tenant A rows after the refused commit = %d (ids sum %d), want 5 (63)", n, sum)
			}
		})
	}
}

// conn2db runs Exec on one pinned connection.
type conn2db struct {
	ctx  context.Context
	conn *sql.Conn
}

func (c conn2db) Exec(q string, args ...any) (sql.Result, error) {
	return c.conn.ExecContext(c.ctx, q, args...)
}

// namedGatedStore is gatedStore for a SQLite database called name.
func namedGatedStore(t *testing.T, svcs *DatabaseServices, name string) *wiringStore {
	t.Helper()
	backend, err := sqlitevfs.NewServiceBackend(svcs.MVCC.(sqlitevfs.ServiceKV), svcs.Transaction.(sqlitevfs.ServiceTxn))
	if err != nil {
		t.Fatalf("NewServiceBackend: %v", err)
	}
	s, err := sqlitevfs.NewStore(backend, name)
	if err != nil {
		t.Fatalf("NewStore(%s): %v", name, err)
	}
	return &wiringStore{store: s, backend: backend}
}

// fillSQLiteQuota creates n SQLite databases named prefix-<i> in svcs, each
// of which must be admitted.
func fillSQLiteQuota(t *testing.T, svcs *DatabaseServices, prefix string, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		if err := createDatabase(t, namedGatedStore(t, svcs, fmt.Sprintf("%s-%d", prefix, i)), byte(0x20+i)); err != nil {
			t.Fatalf("create %s-%d under the cap: %v", prefix, i, err)
		}
	}
}

// prepareFencedDrop runs the hook as DatabaseService.DropForTenant does:
// PrepareDrop before the fence, beforeFence in the window up to it, then
// the fenced step. It returns the release (nil for none).
func prepareFencedDrop(t *testing.T, hook sqliteDropRelease, tenantID, db string, beforeFence func()) func(context.Context) {
	t.Helper()
	step := hook.PrepareDrop(t.Context(), tenantID, db)
	if beforeFence != nil {
		beforeFence()
	}
	if step == nil {
		return nil
	}
	return step(t.Context())
}

// TestSQLiteDropRelease_DeleteBeforeFenceCountsOnce: a SQLite database
// deleted after PrepareDrop and before the drop's fence gives its slot back
// once, through the gate; the drop counts at the fence and so releases only
// the databases still there. The other qrdb database's slot survives.
func TestSQLiteDropRelease_DeleteBeforeFenceCountsOnce(t *testing.T) {
	const capN = 3
	for name, build := range lockScenes {
		t.Run(name, func(t *testing.T) {
			fakes := &admitFakes{allowed: true, max: capN}
			svcs := gatedServices(t, build(t).registry, lockTenantA, fakes)
			fillSQLiteQuota(t, svcs, "dropped", 2)
			// The tenant's surviving qrdb database holds the third slot.
			fillSQLiteQuota(t, gatedServices(t, build(t).registry, lockTenantA, fakes), "kept", 1)

			hook := sqliteDropRelease{adm: fakes.admission(), mvcc: func(string, string) (service.MVCCKVServicer, error) {
				return svcs.MVCC, nil
			}}
			release := prepareFencedDrop(t, hook, lockTenantA, lockTestDB, func() {
				metaKey, err := sqlitevfs.MetaKey("dropped-0")
				if err != nil {
					t.Fatalf("MetaKey: %v", err)
				}
				del := []service.Op{{Type: service.OpDelete, Key: metaKey}}
				if resp, err := svcs.Transaction.Execute(t.Context(), nil, del, nil); err != nil || resp == nil || !resp.Succeeded {
					t.Fatalf("delete before the fence: %+v, %v", resp, err)
				}
			})
			if release == nil {
				t.Fatal("fenced step of a database still holding a SQLite database returned no release")
			}
			release(t.Context())
			if usage, _ := fakes.counts(); usage != 1 {
				t.Fatalf("usage after the drop = %d, want 1 (the surviving database's slot)", usage)
			}
		})
	}
}

// TestSQLiteDropRelease_DroppedDatabaseGivesBackItsSlots fills the tenant's
// sqlite_databases cap, drops the qrdb database that holds them, and fills
// the cap again: the drop gives back one slot per SQLite database it held.
func TestSQLiteDropRelease_DroppedDatabaseGivesBackItsSlots(t *testing.T) {
	const capN = 3
	for name, build := range lockScenes {
		t.Run(name, func(t *testing.T) {
			fakes := &admitFakes{allowed: true, max: capN}
			svcs := gatedServices(t, build(t).registry, lockTenantA, fakes)
			fillSQLiteQuota(t, svcs, "first", capN)
			err := createDatabase(t, namedGatedStore(t, svcs, "over"), 0x11)
			var exceeded *quota.ExceededError
			if !errors.As(err, &exceeded) || exceeded.Resource != quota.ResourceSQLiteDatabases {
				t.Fatalf("create past the cap = %v, want quota.ExceededError", err)
			}

			hook := sqliteDropRelease{adm: fakes.admission(), mvcc: func(tenantID, db string) (service.MVCCKVServicer, error) {
				if tenantID != lockTenantA || db != lockTestDB {
					t.Fatalf("resolved %s/%s, want %s/%s", tenantID, db, lockTenantA, lockTestDB)
				}
				return svcs.MVCC, nil
			}}
			release := prepareFencedDrop(t, hook, lockTenantA, lockTestDB, nil)
			if release == nil {
				t.Fatal("PrepareDrop of a database holding SQLite databases returned no release")
			}
			if usage, _ := fakes.counts(); usage != capN {
				t.Fatalf("usage before the drop succeeded = %d, want %d (unchanged)", usage, capN)
			}
			// The drop succeeded: DatabaseService.DropForTenant runs the release.
			release(t.Context())
			if usage, _ := fakes.counts(); usage != 0 {
				t.Fatalf("usage after the drop = %d, want 0", usage)
			}

			// A new qrdb database, here a fresh one standing in for it, fills
			// the cap again without a refusal.
			fresh := gatedServices(t, build(t).registry, lockTenantA, fakes)
			fillSQLiteQuota(t, fresh, "second", capN)
			if usage, _ := fakes.counts(); usage != capN {
				t.Fatalf("usage after refilling = %d, want %d", usage, capN)
			}
		})
	}
}

// TestSQLiteDropRelease_FailedFencedCountUsesPreFenceCount proves a fenced
// count that fails (here a cancelled context) does not strand the slots: the
// count taken before the fence stands in, and the release gives them back.
func TestSQLiteDropRelease_FailedFencedCountReleasesNothing(t *testing.T) {
	const capN = 3
	for name, build := range lockScenes {
		t.Run(name, func(t *testing.T) {
			fakes := &admitFakes{allowed: true, max: capN}
			svcs := gatedServices(t, build(t).registry, lockTenantA, fakes)
			fillSQLiteQuota(t, svcs, "first", capN)

			hook := sqliteDropRelease{adm: fakes.admission(), mvcc: func(string, string) (service.MVCCKVServicer, error) {
				return svcs.MVCC, nil
			}}
			step := hook.PrepareDrop(t.Context(), lockTenantA, lockTestDB)
			if step == nil {
				t.Fatal("PrepareDrop of a database holding SQLite databases returned no step")
			}
			// Only the fenced count fails: the backend reads fine up to the
			// fence, so a count taken before it would succeed.
			gate := sqliteGateOf(svcs.MVCC)
			if gate == nil {
				t.Fatal("gated MVCC has no SQLite gate")
			}
			real := gate.backend
			gate.backend = failingCountBackend{Backend: real}
			t.Cleanup(func() { gate.backend = real })

			if release := step(t.Context()); release != nil {
				release(t.Context())
				t.Fatal("a failed fenced count returned a release: a slot a racing delete already gave back is released twice")
			}
			if usage, _ := fakes.counts(); usage != capN {
				t.Fatalf("usage after the drop = %d, want %d (a failed count releases nothing)", usage, capN)
			}
		})
	}
}

// failingCountBackend fails every revision read, so CountDatabases fails.
type failingCountBackend struct {
	sqlitevfs.Backend
}

var errFencedCount = errors.New("fenced count read failed")

func (failingCountBackend) Revision(context.Context) (int64, error) {
	return 0, errFencedCount
}

// TestSQLiteDropRelease_NoReleaseWithoutSQLite: a database that holds no
// SQLite database, cannot be resolved, or belongs to the system tenant
// releases nothing.
func TestSQLiteDropRelease_NoReleaseWithoutSQLite(t *testing.T) {
	for name, build := range lockScenes {
		t.Run(name, func(t *testing.T) {
			fakes := &admitFakes{allowed: true, max: 1, usage: 1}
			svcs := gatedServices(t, build(t).registry, lockTenantA, fakes)
			hook := sqliteDropRelease{adm: fakes.admission(), mvcc: func(string, string) (service.MVCCKVServicer, error) {
				return svcs.MVCC, nil
			}}
			if release := prepareFencedDrop(t, hook, lockTenantA, lockTestDB, nil); release != nil {
				t.Fatal("PrepareDrop of a database without SQLite databases returned a release")
			}
			if release := prepareFencedDrop(t, hook, tenantid.System, lockTestDB, nil); release != nil {
				t.Fatal("PrepareDrop for the system tenant returned a release")
			}
			unresolved := sqliteDropRelease{adm: fakes.admission(), mvcc: func(string, string) (service.MVCCKVServicer, error) {
				return nil, errors.New("not served")
			}}
			if release := prepareFencedDrop(t, unresolved, lockTenantA, lockTestDB, nil); release != nil {
				t.Fatal("PrepareDrop of an unresolved database returned a release")
			}
			if usage, _ := fakes.counts(); usage != 1 {
				t.Fatalf("usage = %d, want 1 (unchanged)", usage)
			}
		})
	}
}

// importGuardServices builds real data-plane services behind the SQLite
// key guard, so an import runs the production BatchService end to end.
func importGuardServices(t *testing.T) (*DatabaseServices, context.Context) {
	t.Helper()
	eng, err := engine.NewMVCCEngine(memory.NewStorage(), engine.WithMVCCLessor(lease.NewLessor()))
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	host := backend.NewLocalBackend(eng)
	t.Cleanup(func() { _ = host.Close() })
	hub := watch.NewHub()
	t.Cleanup(hub.Close)
	ctx := auth.WithIdentity(context.Background(), &auth.Identity{TenantID: "acme", Subject: "alice"})
	svcs := buildDataPlaneServices(host, 1, hub, qrdbconfig.ImportSessionConfig{}, qrdbconfig.IndexConfig{}, qrdbconfig.TimeSeriesConfig{})
	return withSQLiteKeyGuard(svcs), ctx
}

func runGuardedImport(t *testing.T, svcs *DatabaseServices, ctx context.Context, transactional bool, data string) (*service.ImportResult, error) {
	t.Helper()
	sid, err := svcs.Batch.ImportBegin(ctx, service.ImportOptions{Format: "csv", KeyField: "id", ValueMode: "row", SkipHeader: true, Transactional: transactional})
	if err != nil {
		t.Fatalf("ImportBegin: %v", err)
	}
	if err := svcs.Batch.ImportAppend(ctx, sid, 0, []byte(data)); err != nil {
		t.Fatalf("ImportAppend: %v", err)
	}
	return svcs.Batch.ImportCommit(ctx, sid)
}

func assertKeyAbsent(t *testing.T, svcs *DatabaseServices, ctx context.Context, key string) {
	t.Helper()
	if _, err := svcs.KV.Get(ctx, key); err == nil {
		t.Fatalf("Get(%q) found a value; the guarded import wrote it", key)
	}
}

// An import naming a SQLite database's key is refused with the typed
// SQLiteKeyError, row by row, and writes nothing to the database.
func TestSQLiteKeyGuard_ImportOfASQLiteKeyIsRefused(t *testing.T) {
	const data = "id,v\nsqlite/app/meta,x\nplain,y\n"

	t.Run("transactional", func(t *testing.T) {
		svcs, ctx := importGuardServices(t)
		_, err := runGuardedImport(t, svcs, ctx, true, data)
		var aborted *service.ImportTransactionAbortedError
		if !errors.As(err, &aborted) || aborted.Key != "sqlite/app/meta" {
			t.Fatalf("ImportCommit = %v, want an ImportTransactionAbortedError on sqlite/app/meta", err)
		}
		if !strings.Contains(aborted.Message, (&service.SQLiteKeyError{Key: "sqlite/app/meta"}).Error()) {
			t.Fatalf("abort message %q does not carry the SQLiteKeyError", aborted.Message)
		}
		assertKeyAbsent(t, svcs, ctx, "sqlite/app/meta")
		assertKeyAbsent(t, svcs, ctx, "plain")
	})

	t.Run("per-row", func(t *testing.T) {
		svcs, ctx := importGuardServices(t)
		res, err := runGuardedImport(t, svcs, ctx, false, data)
		if err != nil {
			t.Fatalf("ImportCommit: %v", err)
		}
		if res.Failed != 1 || len(res.Errors) != 1 || res.Errors[0].Key != "sqlite/app/meta" {
			t.Fatalf("result = %+v, want exactly the sqlite/app/meta row failed", res)
		}
		assertKeyAbsent(t, svcs, ctx, "sqlite/app/meta")
		if _, err := svcs.KV.Get(ctx, "plain"); err != nil {
			t.Fatalf("Get(plain) = %v; the guard refused an ordinary row", err)
		}
	})
}

// Guards on a context compose: an earlier guard still refuses what it
// refused, and the later one adds its own refusals.
func TestWithImportRowGuard_Composes(t *testing.T) {
	errA := errors.New("a refused")
	svcs, ctx := importGuardServices(t)
	ctx = service.WithImportRowGuard(ctx, func(k string) error {
		if k == "a" {
			return errA
		}
		return nil
	})
	res, err := runGuardedImport(t, svcs, ctx, false, "id,v\na,1\nsqlite/app/p/1,2\nc,3\n")
	if err != nil {
		t.Fatalf("ImportCommit: %v", err)
	}
	if res.Failed != 2 || res.Errors[0].Key != "a" || res.Errors[1].Key != "sqlite/app/p/1" {
		t.Fatalf("result = %+v, want rows a (caller's guard) and sqlite/app/p/1 (SQLite guard) refused", res)
	}
	assertKeyAbsent(t, svcs, ctx, "a")
	if _, err := svcs.KV.Get(ctx, "c"); err != nil {
		t.Fatalf("Get(c) = %v; an ordinary row was refused", err)
	}
}

// keyguardKV records the keys of the writes that reach it.
type keyguardKV struct {
	service.KVServicer
	writes []string
}

func (k *keyguardKV) Put(_ context.Context, key string, _ []byte) error {
	k.writes = append(k.writes, key)
	return nil
}

func (k *keyguardKV) PutWithMode(_ context.Context, key string, _ []byte, _ writemode.Mode) error {
	k.writes = append(k.writes, key)
	return nil
}

func (k *keyguardKV) PutIfAbsent(_ context.Context, key string, _ []byte) (bool, error) {
	k.writes = append(k.writes, key)
	return true, nil
}

func (k *keyguardKV) CompareAndSwap(_ context.Context, key string, _, _ []byte) (bool, error) {
	k.writes = append(k.writes, key)
	return true, nil
}

func (k *keyguardKV) Delete(_ context.Context, key string) error {
	k.writes = append(k.writes, key)
	return nil
}

func (k *keyguardKV) DeleteWithMode(_ context.Context, key string, _ writemode.Mode) error {
	k.writes = append(k.writes, key)
	return nil
}

func (k *keyguardKV) CompareAndDelete(_ context.Context, key string, _ []byte) (bool, error) {
	k.writes = append(k.writes, key)
	return true, nil
}

// keyguardBatch counts the batches that reach it.
type keyguardBatch struct {
	service.BatchServicer
	batches int
}

func (b *keyguardBatch) Execute(context.Context, []service.Op) (*service.BatchResponse, error) {
	b.batches++
	return &service.BatchResponse{}, nil
}

func (b *keyguardBatch) ExecuteWithMode(context.Context, []service.Op, writemode.Mode) (*service.BatchResponse, error) {
	b.batches++
	return &service.BatchResponse{}, nil
}

func TestSQLiteKeyGuard_KVWritesIntoADatabaseAreRefused(t *testing.T) {
	kv := &keyguardKV{}
	svcs := withSQLiteKeyGuard(&DatabaseServices{KV: kv, Batch: &keyguardBatch{}})
	ctx := context.Background()
	for _, key := range []string{"sqlite/app/meta", "sqlite/app/page/0001"} {
		writes := map[string]error{
			"Put":            svcs.KV.Put(ctx, key, []byte("x")),
			"PutWithMode":    svcs.KV.PutWithMode(ctx, key, []byte("x"), writemode.Sync),
			"Delete":         svcs.KV.Delete(ctx, key),
			"DeleteWithMode": svcs.KV.DeleteWithMode(ctx, key, writemode.Sync),
		}
		_, writes["PutIfAbsent"] = svcs.KV.PutIfAbsent(ctx, key, []byte("x"))
		_, writes["CompareAndSwap"] = svcs.KV.CompareAndSwap(ctx, key, []byte("x"), []byte("y"))
		_, writes["CompareAndDelete"] = svcs.KV.CompareAndDelete(ctx, key, []byte("x"))
		for op, err := range writes {
			var owned *service.SQLiteKeyError
			if !errors.As(err, &owned) || owned.Key != key {
				t.Errorf("%s(%q) = %v, want a SQLiteKeyError", op, key, err)
			}
		}
	}
	if len(kv.writes) != 0 {
		t.Fatalf("refused writes reached the store: %q", kv.writes)
	}
	for _, key := range []string{"app/meta", "sqlite", "sqlite/"} {
		if err := svcs.KV.Put(ctx, key, []byte("x")); err != nil {
			t.Errorf("Put(%q) outside a SQLite database = %v, want nil", key, err)
		}
	}
	if len(kv.writes) != 3 {
		t.Fatalf("writes outside a SQLite database reached the store %d times, want 3", len(kv.writes))
	}
}

func TestSQLiteKeyGuard_BatchWritesIntoADatabaseAreRefused(t *testing.T) {
	batch := &keyguardBatch{}
	svcs := withSQLiteKeyGuard(&DatabaseServices{KV: &keyguardKV{}, Batch: batch})
	ctx := context.Background()
	into := []service.Op{
		{Type: service.OpPut, Key: []byte("other"), Value: []byte("x")},
		{Type: service.OpPut, Key: []byte("sqlite/app/meta"), Value: []byte("x")},
	}
	var owned *service.SQLiteKeyError
	if _, err := svcs.Batch.Execute(ctx, into); !errors.As(err, &owned) {
		t.Errorf("Execute into a SQLite database = %v, want a SQLiteKeyError", err)
	}
	del := []service.Op{{Type: service.OpDelete, Key: []byte("sqlite/app/page/0001")}}
	if _, err := svcs.Batch.ExecuteWithMode(ctx, del, writemode.Sync); !errors.As(err, &owned) {
		t.Errorf("ExecuteWithMode delete in a SQLite database = %v, want a SQLiteKeyError", err)
	}
	if batch.batches != 0 {
		t.Fatalf("refused batches reached the store %d times", batch.batches)
	}
	outside := []service.Op{
		{Type: service.OpPut, Key: []byte("app/meta"), Value: []byte("x")},
		{Type: service.OpGet, Key: []byte("sqlite/app/meta")},
	}
	if _, err := svcs.Batch.Execute(ctx, outside); err != nil {
		t.Errorf("Execute outside a SQLite database = %v, want nil", err)
	}
	if batch.batches != 1 {
		t.Fatalf("batches outside a SQLite database reached the store %d times, want 1", batch.batches)
	}
}

func TestSQLiteKeyGuard_AdmissionGuardsKVAndBatch(t *testing.T) {
	svcs := withSQLiteAdmission(&DatabaseServices{KV: &keyguardKV{}, Batch: &keyguardBatch{}}, lockTenantA, (&admitFakes{allowed: true}).admission())
	var owned *service.SQLiteKeyError
	if err := svcs.KV.Put(context.Background(), "sqlite/app/meta", []byte("x")); !errors.As(err, &owned) {
		t.Fatalf("Put through the admitted services = %v, want a SQLiteKeyError", err)
	}
}

// TestSQLiteKeyGuard_MVCCWritesIntoADatabaseAreRefused covers the MVCC
// service's own writes on every scene: a write into a SQLite database is
// refused, one outside it lands, and the VFS still creates and commits.
func TestSQLiteKeyGuard_MVCCWritesIntoADatabaseAreRefused(t *testing.T) {
	for name, build := range lockScenes {
		t.Run(name, func(t *testing.T) {
			svcs := gatedServices(t, build(t).registry, lockTenantA, &admitFakes{allowed: true, max: 4})
			w := gatedStore(t, svcs)
			if err := createDatabase(t, w, 0x11); err != nil {
				t.Fatalf("VFS create through the gated services: %v", err)
			}
			metaKey, err := sqlitevfs.MetaKey(wiringDB)
			if err != nil {
				t.Fatalf("MetaKey: %v", err)
			}
			ctx := t.Context()
			key := string(metaKey)
			_, putLease := svcs.MVCC.PutWithLease(ctx, key, []byte("x"), 0)
			_, putLeaseMode := svcs.MVCC.PutWithLeaseAndMode(ctx, key, []byte("x"), 0, writemode.Sync)
			writes := map[string]error{
				"Put":                 svcs.MVCC.Put(ctx, key, []byte("x")),
				"PutWithMode":         svcs.MVCC.PutWithMode(ctx, key, []byte("x"), writemode.Sync),
				"Delete":              svcs.MVCC.Delete(ctx, key),
				"DeleteWithMode":      svcs.MVCC.DeleteWithMode(ctx, key, writemode.Sync),
				"PutWithLease":        putLease,
				"PutWithLeaseAndMode": putLeaseMode,
			}
			_, writes["PutIfAbsent"] = svcs.MVCC.PutIfAbsent(ctx, key, []byte("x"))
			_, writes["CompareAndSwap"] = svcs.MVCC.CompareAndSwap(ctx, key, []byte("x"), []byte("y"))
			_, writes["CompareAndDelete"] = svcs.MVCC.CompareAndDelete(ctx, key, []byte("x"))
			for op, err := range writes {
				var owned *service.SQLiteKeyError
				if !errors.As(err, &owned) || owned.Key != key {
					t.Errorf("MVCC %s(%q) = %v, want a SQLiteKeyError", op, key, err)
				}
			}
			if _, err := svcs.MVCC.GetRevision(ctx, key); err != nil {
				t.Fatalf("meta record after the refused writes: %v", err)
			}
			if err := svcs.MVCC.Put(ctx, "app/meta", []byte("x")); err != nil {
				t.Fatalf("MVCC Put outside a SQLite database = %v, want nil", err)
			}
			if err := svcs.MVCC.Delete(ctx, "app/meta"); err != nil {
				t.Fatalf("MVCC Delete outside a SQLite database = %v, want nil", err)
			}
			txn, err := gatedStore(t, svcs).store.Begin(ctx)
			if err != nil {
				t.Fatalf("Begin: %v", err)
			}
			wiringWrite(t, txn, 0x21, 0x22)
			if _, err := txn.Commit(ctx); err != nil {
				t.Fatalf("VFS commit after the refused writes: %v", err)
			}
		})
	}
}

// An entity write composes its storage key as "{type}/{id}", so the entity
// (sqlite, app.db/meta) names sqlite/app.db/meta: every entity write path
// of the scoped services refuses it, and no database is counted.
func TestSQLiteKeyGuard_EntityWritesIntoADatabaseAreRefused(t *testing.T) {
	for name, build := range lockScenes {
		t.Run(name, func(t *testing.T) {
			fakes := &admitFakes{allowed: true, max: 4}
			reg := build(t).registry
			svcs := gatedServices(t, reg, lockTenantA, fakes)
			kv, err := reg.KVService(lockTenantA, lockTestDB)
			if err != nil {
				t.Fatalf("KVService: %v", err)
			}
			batch, err := reg.BatchService(lockTenantA, lockTestDB)
			if err != nil {
				t.Fatalf("BatchService: %v", err)
			}
			// The scene registry has no SQLite admission of its own: admit
			// its KV and batch services with the same fakes.
			plain := withSQLiteAdmission(&DatabaseServices{KV: kv, Batch: batch}, lockTenantA, fakes.admission())
			svcs.KV, svcs.Batch = plain.KV, plain.Batch
			if svcs.KV == nil || svcs.Batch == nil || svcs.MVCC == nil || svcs.Transaction == nil {
				t.Fatal("scoped services lack KV, batch, MVCC or transaction")
			}
			ctx := t.Context()
			const et, id = service.EntityType("sqlite"), "app.db/meta"
			writes := map[string]error{}
			_, writes["KV PutEntity"] = svcs.KV.PutEntity(ctx, &service.PutEntityRequest{EntityType: et, ID: id, Data: []byte("x")})
			_, writes["KV DeleteEntity"] = svcs.KV.DeleteEntity(ctx, &service.DeleteEntityRequest{EntityType: et, ID: id})
			_, writes["Batch ExecuteEntity"] = svcs.Batch.ExecuteEntity(ctx, &service.BatchEntityRequest{Ops: []service.BatchEntityOp{{Type: "put", EntityType: et, ID: id, Data: []byte("x")}}})
			_, writes["MVCC PutEntity"] = svcs.MVCC.PutEntity(ctx, &service.PutEntityRequest{EntityType: et, ID: id, Data: []byte("x")})
			_, writes["MVCC DeleteEntity"] = svcs.MVCC.DeleteEntity(ctx, &service.DeleteEntityRequest{EntityType: et, ID: id})
			_, writes["Transaction ExecuteEntity"] = svcs.Transaction.ExecuteEntity(ctx, &service.TransactionEntityRequest{Success: []service.TransactionEntityOp{{Type: "put", EntityType: et, ID: id, Data: []byte("x")}}})
			for op, err := range writes {
				var owned *service.SQLiteKeyError
				if !errors.As(err, &owned) || owned.Key != "sqlite/app.db/meta" {
					t.Errorf("%s(sqlite/app.db/meta) = %v, want a SQLiteKeyError", op, err)
				}
			}
			fakes.mu.Lock()
			usage := fakes.usage
			fakes.mu.Unlock()
			if usage != 0 {
				t.Fatalf("sqlite_databases usage after the refused entity writes = %d, want 0", usage)
			}
			if _, err := svcs.KV.PutEntity(ctx, &service.PutEntityRequest{EntityType: "user", ID: id, Data: []byte("x")}); err != nil {
				t.Fatalf("KV PutEntity outside a SQLite database = %v, want nil", err)
			}
		})
	}
}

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
