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

package moderncvfs

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"

	"github.com/jeremyhahn/go-qrdb/pkg/lock"
	"github.com/jeremyhahn/go-qrdb/pkg/mvcc"
	"github.com/jeremyhahn/go-qrdb/pkg/sqlitevfs"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// openFn builds the Store one database open gets, from its URI parameters.
type openFn func(params url.Values) (*sqlitevfs.Store, error)

var (
	registerOnce sync.Once
	errRegister  error
	// openers maps a database name to the openFn of the test that owns it:
	// VFS qrdb is registered once per process, so its one Opener dispatches.
	openers sync.Map
)

// setup registers VFS qrdb once and routes opens of the database name to
// open for the test's lifetime.
func setup(t *testing.T, name string, open openFn) {
	t.Helper()
	registerOnce.Do(func() {
		errRegister = Register(func(_ context.Context, name string, params url.Values) (*sqlitevfs.Store, error) {
			v, ok := openers.Load(name)
			if !ok {
				return nil, fmt.Errorf("no store for %q", name)
			}
			return v.(openFn)(params)
		})
	})
	if errRegister != nil {
		t.Fatalf("Register: %v", errRegister)
	}
	openers.Store(name, open)
	t.Cleanup(func() { openers.Delete(name) })
}

func newBackend(t *testing.T) *sqlitevfs.MVCCBackend {
	t.Helper()
	ms, err := mvcc.New(memory.NewStorage())
	if err != nil {
		t.Fatalf("mvcc.New: %v", err)
	}
	b, err := sqlitevfs.NewMVCCBackend(ms)
	if err != nil {
		t.Fatalf("NewMVCCBackend: %v", err)
	}
	return b
}

// plainOpener opens a Store with opts over b for every open, each with its
// own holder of the default writer lock over one in-memory locker.
func plainOpener(b sqlitevfs.Backend, name string, opts ...sqlitevfs.Option) openFn {
	l := newMemLocker()
	var n atomic.Int64
	return func(url.Values) (*sqlitevfs.Store, error) {
		w, err := sqlitevfs.NewLockerWriter(l, fmt.Sprintf("conn-%d", n.Add(1)), time.Minute)
		if err != nil {
			return nil, err
		}
		return sqlitevfs.NewStore(b, name, append([]sqlitevfs.Option{sqlitevfs.WithWriterLock(w)}, opts...)...)
	}
}

// lockedOpener gives every open its own holder of the writer lock over l.
func lockedOpener(b sqlitevfs.Backend, name string, l lock.Locker) openFn {
	var n atomic.Int64
	return func(url.Values) (*sqlitevfs.Store, error) {
		w, err := sqlitevfs.NewLockerWriter(l, fmt.Sprintf("conn-%d", n.Add(1)), time.Minute)
		if err != nil {
			return nil, err
		}
		return sqlitevfs.NewStore(b, name, sqlitevfs.WithWriterLock(w))
	}
}

// openDB opens name through VFS qrdb as a pool of one connection.
func openDB(t *testing.T, name, extra string) *sql.DB {
	t.Helper()
	db, err := sql.Open(DriverName, "file:"+name+"?vfs="+VFSName+extra)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func mustExec(t *testing.T, db interface {
	Exec(string, ...any) (sql.Result, error)
}, q string, args ...any) {
	t.Helper()
	if _, err := db.Exec(q, args...); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

// connExec runs q on the one connection c or fails the test.
func connExec(t *testing.T, c *sql.Conn, q string) {
	t.Helper()
	if _, err := c.ExecContext(t.Context(), q); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

func count(t *testing.T, db *sql.DB, table string) int {
	t.Helper()
	var n int
	if err := db.QueryRow("select count(*) from " + table).Scan(&n); err != nil {
		t.Fatalf("count %s: %v", table, err)
	}
	return n
}

func revision(t *testing.T, b sqlitevfs.Backend) int64 {
	t.Helper()
	rev, err := b.Revision(context.Background())
	if err != nil {
		t.Fatalf("Revision: %v", err)
	}
	return rev
}

// code is the SQLite result code (extended where SQLite gives one) of err.
func code(err error) int {
	var se *sqlite.Error
	if errors.As(err, &se) {
		return se.Code()
	}
	return -1
}

func TestVFS_CreateInsertSelect(t *testing.T) {
	b := newBackend(t)
	setup(t, "create.db", plainOpener(b, "create.db"))
	db := openDB(t, "create.db", "")
	mustExec(t, db, "create table t(a integer primary key, b text)")
	for i := 1; i <= 3; i++ {
		mustExec(t, db, "insert into t(a, b) values(?, ?)", i, fmt.Sprintf("row-%d", i))
	}
	var sum int
	var last string
	if err := db.QueryRow("select sum(a), max(b) from t").Scan(&sum, &last); err != nil {
		t.Fatalf("select: %v", err)
	}
	if sum != 6 || last != "row-3" {
		t.Fatalf("sum, max = %d, %q, want 6, row-3", sum, last)
	}
}

// TestVFS_MissingDatabaseOpensOnlyWithCreate covers SQLite's open modes on
// a database that does not exist: mode=rw and mode=ro fail with
// SQLITE_CANTOPEN and create nothing; mode=rwc creates it, after which
// mode=ro opens it.
func TestVFS_MissingDatabaseOpensOnlyWithCreate(t *testing.T) {
	b := newBackend(t)
	const name = "missing.db"
	setup(t, name, plainOpener(b, name))
	exists := func() bool {
		t.Helper()
		s, err := sqlitevfs.NewStore(b, name)
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		ok, err := s.Exists(t.Context())
		if err != nil {
			t.Fatalf("Exists: %v", err)
		}
		return ok
	}
	for _, mode := range []string{"rw", "ro"} {
		db := openDB(t, name, "&mode="+mode)
		_, err := db.Exec("create table t(a)")
		if code(err) != sqlite3.SQLITE_CANTOPEN {
			t.Fatalf("mode=%s on a missing database err = %v (code %d), want SQLITE_CANTOPEN", mode, err, code(err))
		}
		_ = db.Close()
		if exists() {
			t.Fatalf("mode=%s created the database", mode)
		}
	}
	rwc := openDB(t, name, "&mode=rwc")
	mustExec(t, rwc, "create table t(a)")
	mustExec(t, rwc, "insert into t(a) values(1)")
	_ = rwc.Close()
	if !exists() {
		t.Fatal("mode=rwc did not create the database")
	}
	ro := openDB(t, name, "&mode=ro")
	if n := count(t, ro, "t"); n != 1 {
		t.Fatalf("mode=ro rows = %d, want 1", n)
	}
}

func TestVFS_RollbackLeavesDatabaseUnchanged(t *testing.T) {
	b := newBackend(t)
	setup(t, "rollback.db", plainOpener(b, "rollback.db"))
	db := openDB(t, "rollback.db", "")
	mustExec(t, db, "create table t(a integer primary key, b blob)")
	mustExec(t, db, "insert into t(b) values(randomblob(100))")
	before := revision(t, b)
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	for i := 0; i < 50; i++ {
		mustExec(t, tx, "insert into t(b) values(randomblob(1000))")
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	if n := count(t, db, "t"); n != 1 {
		t.Fatalf("rows after rollback = %d, want 1", n)
	}
	if after := revision(t, b); after != before {
		t.Fatalf("revision moved from %d to %d across a rollback", before, after)
	}
}

// TestVFS_SharedAfterCommitReadsOwnCommit: a connection that keeps SHARED
// after its write transaction (an open read statement) keeps reading the
// snapshot of its own commit, so a commit by another connection in the
// meantime never mixes into its page cache (o7).
func TestVFS_SharedAfterCommitReadsOwnCommit(t *testing.T) {
	ctx := context.Background()
	metaKey, err := sqlitevfs.MetaKey("shared.db")
	if err != nil {
		t.Fatalf("MetaKey: %v", err)
	}
	b := &pinFailBackend{MVCCBackend: newBackend(t), meta: string(metaKey)}
	setup(t, "shared.db", plainOpener(b, "shared.db"))
	db1 := openDB(t, "shared.db", "")
	mustExec(t, db1, "create table a(id integer primary key, n integer, v blob)")
	mustExec(t, db1, "create table b(id integer primary key)")
	mustExec(t, db1, "with recursive s(i) as (select 1 union all select i + 1 from s where i < 2000) "+
		"insert into a(n, v) select i, randomblob(400) from s")

	conn, err := db1.Conn(ctx)
	if err != nil {
		t.Fatalf("Conn: %v", err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := conn.ExecContext(ctx, "pragma cache_size=10"); err != nil {
		t.Fatalf("cache_size: %v", err)
	}
	rows, err := conn.QueryContext(ctx, "select id from a")
	if err != nil {
		t.Fatalf("query a: %v", err)
	}
	defer func() { _ = rows.Close() }()
	if !rows.Next() {
		t.Fatalf("no first row: %v", rows.Err())
	}
	// The pin at the own commit's revision fails once (a transient meta
	// read error); the reads below must retry that pin, never begin at
	// the newest revision the other writer then publishes.
	b.armed.Store(true)
	if _, err := conn.ExecContext(ctx, "insert into b(id) values(1)"); err != nil {
		t.Fatalf("insert into b: %v", err)
	}
	if b.failed.Load() != 1 {
		t.Fatalf("the pin after the own commit failed %d times, want once", b.failed.Load())
	}

	db2 := openDB(t, "shared.db", "")
	mustExec(t, db2, "delete from a where id % 2 = 0")
	mustExec(t, db2, "update a set n = n + 1000000, v = randomblob(300)")

	var n, sum int64
	if err := conn.QueryRowContext(ctx, "select count(*), sum(n) from a").Scan(&n, &sum); err != nil {
		t.Fatalf("count a under SHARED: %v", err)
	}
	if n != 2000 || sum != 2000*2001/2 {
		t.Fatalf("table a under SHARED after own commit = %d rows, sum %d; want 2000, %d", n, sum, 2000*2001/2)
	}
	var check string
	if err := conn.QueryRowContext(ctx, "pragma integrity_check").Scan(&check); err != nil || check != "ok" {
		t.Fatalf("integrity_check under SHARED = %q, %v", check, err)
	}
	var nb int
	if err := conn.QueryRowContext(ctx, "select count(*) from b").Scan(&nb); err != nil || nb != 1 {
		t.Fatalf("table b under SHARED = %d, %v; want its own commit's row", nb, err)
	}
	seen := 1
	for rows.Next() {
		seen++
	}
	if err := rows.Err(); err != nil || seen != 2000 {
		t.Fatalf("open read statement saw %d rows, %v; want 2000", seen, err)
	}
	_ = rows.Close()

	if got := count(t, db2, "a"); got != 1000 {
		t.Fatalf("table a after the other commit = %d rows, want 1000", got)
	}
}

// pinFailBackend, once armed, fails the first meta read at the revision
// the next successful commit returns: the pin right after that commit.
type pinFailBackend struct {
	*sqlitevfs.MVCCBackend
	meta   string
	armed  atomic.Bool
	failAt atomic.Int64
	failed atomic.Int64
}

func (b *pinFailBackend) Commit(ctx context.Context, reads []sqlitevfs.ReadCheck, puts map[string][]byte, deletes [][]byte) (int64, error) {
	rev, err := b.MVCCBackend.Commit(ctx, reads, puts, deletes)
	if err == nil && b.armed.CompareAndSwap(true, false) {
		b.failAt.Store(rev)
	}
	return rev, err
}

func (b *pinFailBackend) GetAt(ctx context.Context, key []byte, rev int64) ([]byte, bool, error) {
	if string(key) == b.meta && rev != 0 && b.failAt.CompareAndSwap(rev, 0) {
		b.failed.Add(1)
		return nil, false, errors.New("transient meta read failure")
	}
	return b.MVCCBackend.GetAt(ctx, key, rev)
}

// TestVFS_RollbackAfterCacheSpillWritesNoRevision: a ROLLBACK after the
// page cache spilled into the database file plays the journal back and
// syncs; the restored pages equal the snapshot, so no revision is
// written (o8).
func TestVFS_RollbackAfterCacheSpillWritesNoRevision(t *testing.T) {
	ctx := context.Background()
	b := newBackend(t)
	setup(t, "spill.db", plainOpener(b, "spill.db"))
	db := openDB(t, "spill.db", "")
	mustExec(t, db, "create table t(a integer primary key, b blob)")
	mustExec(t, db, "insert into t(b) values(randomblob(100))")
	before := revision(t, b)

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("Conn: %v", err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := conn.ExecContext(ctx, "pragma cache_size=10"); err != nil {
		t.Fatalf("cache_size: %v", err)
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	for i := 0; i < 200; i++ {
		mustExec(t, tx, "insert into t(b) values(randomblob(1000))")
	}
	if spilled := revision(t, b); spilled != before {
		t.Fatalf("revision moved from %d to %d before the rollback", before, spilled)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	var n int
	if err := conn.QueryRowContext(ctx, "select count(*) from t").Scan(&n); err != nil || n != 1 {
		t.Fatalf("rows after rollback = %d, %v; want 1", n, err)
	}
	if after := revision(t, b); after != before {
		t.Fatalf("revision moved from %d to %d across a rollback after a cache spill", before, after)
	}
}

func TestVFS_ReopenReadsCommittedRows(t *testing.T) {
	b := newBackend(t)
	setup(t, "reopen.db", plainOpener(b, "reopen.db"))
	db := openDB(t, "reopen.db", "")
	mustExec(t, db, "create table t(a integer primary key, b text)")
	mustExec(t, db, "insert into t(b) values('kept'), ('also kept')")
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	again := openDB(t, "reopen.db", "")
	if n := count(t, again, "t"); n != 2 {
		t.Fatalf("rows after reopen = %d, want 2", n)
	}
}

func TestVFS_CommitIsOneRevision(t *testing.T) {
	b := newBackend(t)
	const name = "onerev.db"
	setup(t, name, plainOpener(b, name))
	db := openDB(t, name, "")
	mustExec(t, db, "create table t(a integer primary key, b blob)")
	before := revision(t, b)
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	for i := 0; i < 100; i++ {
		mustExec(t, tx, "insert into t(b) values(randomblob(500))")
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
	after := revision(t, b)
	if after != before+1 {
		t.Fatalf("one write transaction moved the revision from %d to %d, want +1", before, after)
	}
	metaKey, err := sqlitevfs.MetaKey(name)
	if err != nil {
		t.Fatalf("MetaKey: %v", err)
	}
	pages, err := sqlitevfs.PagePrefix(name)
	if err != nil {
		t.Fatalf("PagePrefix: %v", err)
	}
	root := commonPrefix(metaKey, pages)
	keys, err := b.Keys(context.Background(), root, after)
	if err != nil {
		t.Fatalf("Keys: %v", err)
	}
	for _, k := range keys {
		if bytes.Equal(k, metaKey) {
			continue
		}
		if _, err := sqlitevfs.ParsePageKey(name, k); err != nil {
			t.Fatalf("key %q is neither the meta record nor a page (a journal?)", k)
		}
	}
}

func commonPrefix(a, b []byte) []byte {
	n := 0
	for n < len(a) && n < len(b) && a[n] == b[n] {
		n++
	}
	return a[:n]
}

func TestVFS_JournalModeWALNotEntered(t *testing.T) {
	b := newBackend(t)
	setup(t, "wal.db", plainOpener(b, "wal.db"))
	db := openDB(t, "wal.db", "")
	mustExec(t, db, "create table t(a)")
	var mode string
	if err := db.QueryRow("pragma journal_mode=WAL").Scan(&mode); err != nil {
		t.Fatalf("pragma journal_mode=WAL: %v", err)
	}
	if strings.EqualFold(mode, "wal") {
		t.Fatalf("journal_mode=WAL answered %q: WAL was entered", mode)
	}
	var now string
	if err := db.QueryRow("pragma journal_mode").Scan(&now); err != nil {
		t.Fatalf("pragma journal_mode: %v", err)
	}
	if now != mode {
		t.Fatalf("journal_mode = %q after the WAL pragma answered %q", now, mode)
	}
	mustExec(t, db, "insert into t values(1)")
}

func TestVFS_SynchronousOffRefused(t *testing.T) {
	b := newBackend(t)
	setup(t, "syncoff.db", plainOpener(b, "syncoff.db"))
	db := openDB(t, "syncoff.db", "")
	mustExec(t, db, "create table t(a)")
	// OFF by every spelling SQLite reads as OFF: names, and numbers as
	// sqlite3Atoi parses them (leading zeros, trailing junk, 8 wrapping
	// to OFF), plus values SQLite accepts that the file does not vet.
	for _, v := range []string{"OFF", "off", "0", "00", "'0x'", "8", "false", "no", "4", "'bogus'"} {
		if _, err := db.Exec("pragma synchronous=" + v); err == nil {
			t.Fatalf("pragma synchronous=%s succeeded, want it refused", v)
		}
	}
	for _, v := range []string{"NORMAL", "extra", "on", "1", "02", "FULL"} {
		mustExec(t, db, "pragma synchronous="+v)
	}
	var level int
	if err := db.QueryRow("pragma synchronous").Scan(&level); err != nil {
		t.Fatalf("pragma synchronous: %v", err)
	}
	if level == 0 {
		t.Fatal("synchronous reads OFF after the refusal")
	}
	mustExec(t, db, "insert into t values(1)")
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if n := count(t, openDB(t, "syncoff.db", ""), "t"); n != 1 {
		t.Fatalf("rows after reopen = %d, want 1", n)
	}
}

// An ATTACHed qrdb-VFS database inherits locking_mode=EXCLUSIVE from an
// unqualified pragma, issued before or after the ATTACH, without its file
// seeing SQLITE_FCNTL_PRAGMA: the file refuses the transaction after its
// first commit, and holds no backend lock once refused.
func TestVFS_ExclusiveLockingRefusedOnAttach(t *testing.T) {
	for _, tc := range []struct {
		name   string
		before bool
	}{
		{"pragma-before-attach", true},
		{"pragma-after-attach", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			label := "attach-exclusive-" + tc.name + ".db"
			setup(t, label, plainOpener(newBackend(t), label))
			db, err := sql.Open(DriverName, "file:"+filepath.Join(t.TempDir(), "main.db"))
			if err != nil {
				t.Fatalf("sql.Open: %v", err)
			}
			db.SetMaxOpenConns(1)
			t.Cleanup(func() { _ = db.Close() })

			if tc.before {
				mustExec(t, db, "pragma locking_mode=EXCLUSIVE")
			}
			mustExec(t, db, "attach database 'file:"+label+"?vfs="+VFSName+"' as a")
			if !tc.before {
				mustExec(t, db, "pragma locking_mode=EXCLUSIVE")
			}
			var mode string
			if err := db.QueryRow("pragma a.locking_mode").Scan(&mode); err != nil {
				t.Fatalf("pragma a.locking_mode: %v", err)
			}
			if !strings.EqualFold(mode, "exclusive") {
				t.Fatalf("a.locking_mode = %q, want exclusive", mode)
			}

			// The first transaction commits; the next one, which SQLite
			// starts without unlocking the file, is refused.
			mustExec(t, db, "create table a.t(x)")
			_, err = db.Exec("insert into a.t values(1)")
			if err == nil {
				t.Fatal("insert after an EXCLUSIVE-mode commit succeeded, want it refused")
			}
			if c := code(err); c != sqlite3.SQLITE_IOERR_LOCK {
				t.Fatalf("insert: code %d (%v), want SQLITE_IOERR_LOCK", c, err)
			}

			// The refusal released the backend: a normal-mode connection
			// writes, and sees only the first transaction's table.
			other := openDB(t, label, "")
			if n := count(t, other, "t"); n != 0 {
				t.Fatalf("rows = %d, want 0", n)
			}
			mustExec(t, other, "insert into t values(2)")
			if n := count(t, other, "t"); n != 1 {
				t.Fatalf("rows after the normal-mode insert = %d, want 1", n)
			}
		})
	}
}

// A transaction that writes a local main database and an attached qrdb
// database goes through a super-journal the local VFS opens. The qrdb
// half must not publish at its xSync: a crash before SQLite deletes the
// super-journal would roll the local half back and keep the qrdb half.
// The commit is refused before publishing, and neither half lands.
func TestVFS_MultiDatabaseCommitWithLocalMainRefused(t *testing.T) {
	label := "attach-super-journal.db"
	setup(t, label, plainOpener(newBackend(t), label))
	db, err := sql.Open(DriverName, "file:"+filepath.Join(t.TempDir(), "main.db"))
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })

	mustExec(t, db, "attach database 'file:"+label+"?vfs="+VFSName+"' as a")
	mustExec(t, db, "create table main.l(x)")
	mustExec(t, db, "create table a.t(x)")

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := tx.Exec("insert into main.l values(1)"); err != nil {
		t.Fatalf("insert main: %v", err)
	}
	if _, err := tx.Exec("insert into a.t values(1)"); err != nil {
		t.Fatalf("insert attached: %v", err)
	}
	if err := tx.Commit(); err == nil {
		t.Fatal("commit across a local and a qrdb database succeeded, want it refused")
	}

	// Neither half landed, and the qrdb database still takes a commit
	// of its own.
	if n := count(t, db, "main.l"); n != 0 {
		t.Fatalf("local rows = %d, want 0", n)
	}
	other := openDB(t, label, "")
	if n := count(t, other, "t"); n != 0 {
		t.Fatalf("qrdb rows = %d, want 0", n)
	}
	mustExec(t, db, "insert into a.t values(2)")
	if n := count(t, other, "t"); n != 1 {
		t.Fatalf("qrdb rows after a single-database commit = %d, want 1", n)
	}
}

func TestVFS_ExclusiveLockingRefusedInEveryMode(t *testing.T) {
	modes := []struct {
		name  string
		open  func(t *testing.T, name string) string
		label string
	}{
		{"local", func(t *testing.T, name string) string {
			setup(t, name, plainOpener(newBackend(t), name))
			return ""
		}, "exclusive-local.db"},
		{"writer-lock", func(t *testing.T, name string) string {
			setup(t, name, lockedOpener(newBackend(t), name, newMemLocker()))
			return ""
		}, "exclusive-locked.db"},
		{"optimistic", openOptimistic, "exclusive-optimistic.db"},
	}
	for _, m := range modes {
		t.Run(m.name, func(t *testing.T) {
			extra := m.open(t, m.label)
			db := openDB(t, m.label, extra)
			for _, v := range []string{"EXCLUSIVE", "exclusive"} {
				_, err := db.Exec("pragma locking_mode=" + v)
				if err == nil {
					t.Fatalf("pragma locking_mode=%s succeeded, want it refused", v)
				}
				if c := code(err); c != sqlite3.SQLITE_ERROR {
					t.Fatalf("pragma locking_mode=%s: code %d, want SQLITE_ERROR", v, c)
				}
			}
			var mode string
			if err := db.QueryRow("pragma locking_mode").Scan(&mode); err != nil {
				t.Fatalf("pragma locking_mode: %v", err)
			}
			if !strings.EqualFold(mode, "normal") {
				t.Fatalf("locking_mode = %q after the refusal, want normal", mode)
			}
			mustExec(t, db, "pragma locking_mode=NORMAL")

			// Committed writes survive a close and reopen.
			mustExec(t, db, "create table t(a integer primary key, b text)")
			mustExec(t, db, "insert into t(b) values('one'), ('two')")
			mustExec(t, db, "insert into t(b) values('three')")
			if err := db.Close(); err != nil {
				t.Fatalf("close: %v", err)
			}
			if n := count(t, openDB(t, m.label, extra), "t"); n != 3 {
				t.Fatalf("rows after reopen = %d, want 3", n)
			}
		})
	}
}

func TestVFS_BusyOnWriterContention(t *testing.T) {
	b := newBackend(t)
	const name = "busy.db"
	setup(t, name, lockedOpener(b, name, newMemLocker()))
	first := openDB(t, name, "")
	second := openDB(t, name, "")
	mustExec(t, first, "create table t(a)")
	if n := count(t, second, "t"); n != 0 {
		t.Fatalf("rows = %d, want 0", n)
	}
	tx, err := first.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	mustExec(t, tx, "insert into t values(1)")
	_, err = second.Exec("insert into t values(2)")
	if c := code(err); c != sqlite3.SQLITE_BUSY {
		t.Fatalf("second writer err = %v (code %d), want SQLITE_BUSY", err, c)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("first commit: %v", err)
	}
	mustExec(t, second, "insert into t values(2)")
	if n := count(t, first, "t"); n != 2 {
		t.Fatalf("rows = %d, want 2", n)
	}
}

// TestVFS_UnconfiguredStoreIsRefused proves the VFS refuses a Store with
// neither a writer lock nor the optimistic opt-in, and that the Store says
// why with ErrNoWriterMode.
func TestVFS_UnconfiguredStoreIsRefused(t *testing.T) {
	b := newBackend(t)
	const name = "unconfigured.db"
	bare, err := sqlitevfs.NewStore(b, name)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	if err := bare.CheckWriterMode(); !errors.Is(err, sqlitevfs.ErrNoWriterMode) {
		t.Fatalf("CheckWriterMode = %v, want ErrNoWriterMode", err)
	}
	setup(t, name, func(url.Values) (*sqlitevfs.Store, error) {
		return sqlitevfs.NewStore(b, name)
	})
	db := openDB(t, name, "")
	_, err = db.Exec("create table t(a)")
	if c := code(err); c != sqlite3.SQLITE_CANTOPEN {
		t.Fatalf("exec on an unconfigured store = %v (code %d), want SQLITE_CANTOPEN", err, c)
	}
	if n, err := sqlitevfs.CountDatabases(t.Context(), b); err != nil || n != 0 {
		t.Fatalf("CountDatabases = %d, %v; want 0, nil", n, err)
	}
}

// TestVFS_DefaultWritersSerialize proves two connections of the default
// opener contend at BEGIN IMMEDIATE: the second is SQLITE_BUSY at once,
// not SQLITE_BUSY_SNAPSHOT at commit.
func TestVFS_DefaultWritersSerialize(t *testing.T) {
	b := newBackend(t)
	const name = "default-busy.db"
	setup(t, name, plainOpener(b, name))
	first := openDB(t, name, "")
	second := openDB(t, name, "")
	mustExec(t, first, "create table t(a)")
	ctx := t.Context()
	c1, err := first.Conn(ctx)
	if err != nil {
		t.Fatalf("conn: %v", err)
	}
	defer func() { _ = c1.Close() }()
	c2, err := second.Conn(ctx)
	if err != nil {
		t.Fatalf("conn: %v", err)
	}
	defer func() { _ = c2.Close() }()
	connExec(t, c1, "begin immediate")
	_, err = c2.ExecContext(ctx, "begin immediate")
	if c := code(err); c != sqlite3.SQLITE_BUSY {
		t.Fatalf("second begin immediate = %v (code %d), want SQLITE_BUSY", err, c)
	}
	connExec(t, c1, "insert into t values(1)")
	connExec(t, c1, "commit")
	connExec(t, c2, "begin immediate")
	connExec(t, c2, "insert into t values(2)")
	connExec(t, c2, "commit")
	// Each DB holds one connection: give them back before counting.
	_ = c1.Close()
	_ = c2.Close()
	if n := count(t, first, "t"); n != 2 {
		t.Fatalf("rows = %d, want 2", n)
	}
}

func TestVFS_SnapshotChangedIsBusySnapshot(t *testing.T) {
	b := newBackend(t)
	const name = "snapshot.db"
	setup(t, name, lockedOpener(b, name, newMemLocker()))
	db := openDB(t, name, "")
	mustExec(t, db, "create table t(a)")
	mustExec(t, db, "insert into t values(1)")
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback() }()
	var n int
	if err := tx.QueryRow("select count(*) from t").Scan(&n); err != nil {
		t.Fatalf("read: %v", err)
	}
	restore, err := sqlitevfs.NewStore(b, name)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	if _, err := restore.BumpGeneration(context.Background()); err != nil {
		t.Fatalf("BumpGeneration: %v", err)
	}
	_, err = tx.Exec("insert into t values(2)")
	if c := code(err); c != sqlite3.SQLITE_BUSY_SNAPSHOT {
		t.Fatalf("write after a restore err = %v (code %d), want SQLITE_BUSY_SNAPSHOT", err, c)
	}
}

// TestVFS_RestoredImageDropsTheCachedPages keeps a connection open, with
// its page cache warm, across the removal of its database and the restore
// of a different image from history. Both images are one write
// transaction on a fresh database, so they have the same change counter,
// page count and freelist fields: only the generation tells them apart,
// and the connection must read the restored rows, not its cached ones.
func TestVFS_RestoredImageDropsTheCachedPages(t *testing.T) {
	b := newBackend(t)
	const name = "restored-cache.db"
	setup(t, name, plainOpener(b, name))
	ctx := t.Context()
	restore, err := sqlitevfs.NewStore(b, name)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	absent, err := b.Revision(ctx)
	if err != nil {
		t.Fatalf("Revision: %v", err)
	}
	const image = "begin; create table t(a text); insert into t values(?); commit"

	// The image to restore later: 'new', made by a connection now closed.
	writer := openDB(t, name, "")
	mustExec(t, writer, image, "new")
	_ = writer.Close()
	withNew, err := b.Revision(ctx)
	if err != nil {
		t.Fatalf("Revision: %v", err)
	}
	if _, err := restore.RestoreToRevision(ctx, absent); err != nil {
		t.Fatalf("remove: %v", err)
	}

	// The reader's own image, 'old', read so its page cache holds it.
	reader := openDB(t, name, "")
	mustExec(t, reader, image, "old")
	if got := readA(t, reader); got != "old" {
		t.Fatalf("reader reads %q, want old", got)
	}

	// Remove and restore 'new' while the reader's connection stays open.
	if _, err := restore.RestoreToRevision(ctx, absent); err != nil {
		t.Fatalf("remove: %v", err)
	}
	if _, err := restore.RestoreToRevision(ctx, withNew); err != nil {
		t.Fatalf("restore: %v", err)
	}

	var got string
	for attempt := 0; ; attempt++ {
		err := reader.QueryRow("select a from t").Scan(&got)
		if err == nil {
			break
		}
		// The first read after the restore may see the new generation as
		// SQLITE_BUSY_SNAPSHOT; the retry reads it.
		if c := code(err); c != sqlite3.SQLITE_BUSY_SNAPSHOT || attempt > 0 {
			t.Fatalf("read after the restore = %v (code %d)", err, c)
		}
	}
	if got != "new" {
		t.Fatalf("reader reads %q after the restore, want the restored new: its page cache survived the generation change", got)
	}
}

func readA(t *testing.T, db *sql.DB) string {
	t.Helper()
	var a string
	if err := db.QueryRow("select a from t").Scan(&a); err != nil {
		t.Fatalf("read: %v", err)
	}
	return a
}

// fullBackend answers ErrFull from Commit and Publish while full is set.
type fullBackend struct {
	*sqlitevfs.MVCCBackend
	full atomic.Bool
}

func (f *fullBackend) Commit(ctx context.Context, reads []sqlitevfs.ReadCheck, puts map[string][]byte, deletes [][]byte) (int64, error) {
	if f.full.Load() {
		return 0, sqlitevfs.ErrFull
	}
	return f.MVCCBackend.Commit(ctx, reads, puts, deletes)
}

func (f *fullBackend) Publish(ctx context.Context, src, dst []byte, expectedKeys int64, reads []sqlitevfs.ReadCheck, puts map[string][]byte, deletes [][]byte) (int64, error) {
	if f.full.Load() {
		return 0, sqlitevfs.ErrFull
	}
	return f.MVCCBackend.Publish(ctx, src, dst, expectedKeys, reads, puts, deletes)
}

func TestVFS_FullIsSQLiteFull(t *testing.T) {
	b := &fullBackend{MVCCBackend: newBackend(t)}
	const name = "full.db"
	setup(t, name, plainOpener(b, name))
	db := openDB(t, name, "")
	mustExec(t, db, "create table t(a)")
	mustExec(t, db, "insert into t values(1)")
	before := revision(t, b)
	b.full.Store(true)
	_, err := db.Exec("insert into t values(2)")
	if c := code(err); c != sqlite3.SQLITE_FULL {
		t.Fatalf("write past the quota err = %v (code %d), want SQLITE_FULL", err, c)
	}
	b.full.Store(false)
	if n := count(t, db, "t"); n != 1 {
		t.Fatalf("rows after SQLITE_FULL = %d, want 1", n)
	}
	if after := revision(t, b); after != before {
		t.Fatalf("revision moved from %d to %d across a failed commit", before, after)
	}
	mustExec(t, db, "insert into t values(3)")
}

// busyOnceBackend refuses the next commit with ErrBusy once armed.
type busyOnceBackend struct {
	*sqlitevfs.MVCCBackend
	busy atomic.Bool
}

func (b *busyOnceBackend) Commit(ctx context.Context, reads []sqlitevfs.ReadCheck, puts map[string][]byte, deletes [][]byte) (int64, error) {
	if b.busy.CompareAndSwap(true, false) {
		return 0, sqlitevfs.ErrBusy
	}
	return b.MVCCBackend.Commit(ctx, reads, puts, deletes)
}

func TestVFS_RetriedBusyCommitKeepsWrites(t *testing.T) {
	b := &busyOnceBackend{MVCCBackend: newBackend(t)}
	const name = "busyretry.db"
	setup(t, name, plainOpener(b, name))
	db := openDB(t, name, "")
	mustExec(t, db, "create table t(a)")
	mustExec(t, db, "insert into t values(1)")
	ctx := context.Background()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("conn: %v", err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := conn.ExecContext(ctx, "begin"); err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := conn.ExecContext(ctx, "insert into t values(2)"); err != nil {
		t.Fatalf("insert: %v", err)
	}
	b.busy.Store(true)
	_, err = conn.ExecContext(ctx, "commit")
	if c := code(err); c != sqlite3.SQLITE_BUSY {
		t.Fatalf("first commit err = %v (code %d), want SQLITE_BUSY", err, c)
	}
	_, err = conn.ExecContext(ctx, "commit")
	rows := func() int {
		var n int
		if err := conn.QueryRowContext(ctx, "select count(*) from t").Scan(&n); err != nil {
			t.Fatalf("count: %v", err)
		}
		return n
	}
	switch c := code(err); {
	case err == nil:
		if n := rows(); n != 2 {
			t.Fatalf("retried commit succeeded with %d rows, want 2", n)
		}
	case c == sqlite3.SQLITE_BUSY:
		_, _ = conn.ExecContext(ctx, "rollback")
		if n := rows(); n != 1 {
			t.Fatalf("rows after a busy retry and rollback = %d, want 1", n)
		}
	default:
		t.Fatalf("retried commit err = %v (code %d), want nil or SQLITE_BUSY", err, c)
	}
}

func TestVFS_VacuumAboveStageThreshold(t *testing.T) {
	b := newBackend(t)
	const name = "vacuum.db"
	setup(t, name, plainOpener(b, name, sqlitevfs.WithStageThreshold(4096)))
	db := openDB(t, name, "")
	mustExec(t, db, "create table t(a integer primary key, b blob)")
	for i := 0; i < 40; i++ {
		mustExec(t, db, "insert into t(b) values(randomblob(2000))")
	}
	mustExec(t, db, "delete from t where a % 2 = 0")
	before := revision(t, b)
	mustExec(t, db, "vacuum")
	if after := revision(t, b); after <= before {
		t.Fatalf("VACUUM committed nothing: revision %d, was %d", after, before)
	}
	if n := count(t, db, "t"); n != 20 {
		t.Fatalf("rows after VACUUM = %d, want 20", n)
	}
	var ok string
	if err := db.QueryRow("pragma integrity_check").Scan(&ok); err != nil || ok != "ok" {
		t.Fatalf("integrity_check = %q, %v", ok, err)
	}
	stages, err := sqlitevfs.StageRoot(name)
	if err != nil {
		t.Fatalf("StageRoot: %v", err)
	}
	keys, err := b.Keys(context.Background(), stages, revision(t, b))
	if err != nil {
		t.Fatalf("Keys: %v", err)
	}
	if len(keys) != 0 {
		t.Fatalf("%d stage keys live after the staged VACUUM commit", len(keys))
	}
}

// metaCountingBackend counts the commits that publish a database's meta
// record.
type metaCountingBackend struct {
	*sqlitevfs.MVCCBackend
	meta  string
	count atomic.Int64
}

func (b *metaCountingBackend) Commit(ctx context.Context, reads []sqlitevfs.ReadCheck, puts map[string][]byte, deletes [][]byte) (int64, error) {
	rev, err := b.MVCCBackend.Commit(ctx, reads, puts, deletes)
	if _, ok := puts[b.meta]; ok && err == nil {
		b.count.Add(1)
	}
	return rev, err
}

func (b *metaCountingBackend) Publish(ctx context.Context, src, dst []byte, expectedKeys int64, reads []sqlitevfs.ReadCheck, puts map[string][]byte, deletes [][]byte) (int64, error) {
	rev, err := b.MVCCBackend.Publish(ctx, src, dst, expectedKeys, reads, puts, deletes)
	if _, ok := puts[b.meta]; ok && err == nil {
		b.count.Add(1)
	}
	return rev, err
}

// releaseHookLocker runs a hook once, right after the next writer-lock
// release once armed: the window between one commit's publication and
// the connection's next call.
type releaseHookLocker struct {
	*memLocker
	hook atomic.Pointer[func()]
}

func (l *releaseHookLocker) Unlock(ctx context.Context, key string, token int64) error {
	err := l.memLocker.Unlock(ctx, key, token)
	if hook := l.hook.Swap(nil); hook != nil {
		(*hook)()
	}
	return err
}

// TestVFS_ShrinkingVacuumIsOnePublication: a VACUUM that shrinks the file
// publishes its pages and its smaller size in one meta publication under
// one writer reservation, so a writer that commits right after that
// publication neither fails the VACUUM nor sees an oversized image.
func TestVFS_ShrinkingVacuumIsOnePublication(t *testing.T) {
	for mode, opts := range map[string][]sqlitevfs.Option{
		"direct": nil,
		"staged": {sqlitevfs.WithStageThreshold(4096)},
	} {
		t.Run(mode, func(t *testing.T) {
			name := "shrink-" + mode + ".db"
			metaKey, err := sqlitevfs.MetaKey(name)
			if err != nil {
				t.Fatalf("MetaKey: %v", err)
			}
			b := &metaCountingBackend{MVCCBackend: newBackend(t), meta: string(metaKey)}
			l := &releaseHookLocker{memLocker: newMemLocker()}
			var conns atomic.Int64
			setup(t, name, func(url.Values) (*sqlitevfs.Store, error) {
				w, err := sqlitevfs.NewLockerWriter(l, fmt.Sprintf("conn-%d", conns.Add(1)), time.Minute)
				if err != nil {
					return nil, err
				}
				return sqlitevfs.NewStore(b, name, append([]sqlitevfs.Option{sqlitevfs.WithWriterLock(w)}, opts...)...)
			})
			db := openDB(t, name, "")
			other := openDB(t, name, "")
			mustExec(t, db, "create table t(a integer primary key, b blob)")
			mustExec(t, db, "create table u(a)")
			for i := 0; i < 40; i++ {
				mustExec(t, db, "insert into t(b) values(randomblob(2000))")
			}
			mustExec(t, db, "delete from t where a % 2 = 0")
			if n := count(t, other, "u"); n != 0 {
				t.Fatalf("rows in u = %d, want 0", n)
			}
			var pagesBefore int
			if err := db.QueryRow("pragma page_count").Scan(&pagesBefore); err != nil {
				t.Fatalf("page_count: %v", err)
			}

			interleaved := false
			hook := func() {
				interleaved = true
				if _, err := other.Exec("insert into u values(1)"); err != nil {
					t.Errorf("writer interleaved after the VACUUM's publication: %v", err)
				}
			}
			l.hook.Store(&hook)
			before := b.count.Load()
			mustExec(t, db, "vacuum")
			if !interleaved {
				t.Fatal("no writer-lock release during the VACUUM")
			}
			// The interleaved insert is one publication of its own.
			if got := b.count.Load() - before - 1; got != 1 {
				t.Fatalf("the VACUUM published the meta record %d times, want once", got)
			}

			var pages, pageSize int
			if err := db.QueryRow("pragma page_count").Scan(&pages); err != nil {
				t.Fatalf("page_count: %v", err)
			}
			if err := db.QueryRow("pragma page_size").Scan(&pageSize); err != nil {
				t.Fatalf("page_size: %v", err)
			}
			if pages >= pagesBefore {
				t.Fatalf("VACUUM left %d pages, was %d: nothing shrank", pages, pagesBefore)
			}
			s, err := sqlitevfs.NewStore(b, name)
			if err != nil {
				t.Fatalf("NewStore: %v", err)
			}
			txn, err := s.Begin(context.Background())
			if err != nil {
				t.Fatalf("Begin: %v", err)
			}
			size := txn.Size()
			_ = txn.Rollback(context.Background())
			if want := int64(pages * pageSize); size != want {
				t.Fatalf("stored size = %d, want the %d pages SQLite reports (%d)", size, pages, want)
			}
			if n := count(t, db, "t"); n != 20 {
				t.Fatalf("rows in t = %d, want 20", n)
			}
			if n := count(t, db, "u"); n != 1 {
				t.Fatalf("rows in u = %d, want the interleaved 1", n)
			}
			var ok string
			if err := db.QueryRow("pragma integrity_check").Scan(&ok); err != nil || ok != "ok" {
				t.Fatalf("integrity_check = %q, %v", ok, err)
			}
		})
	}
}

func TestVFS_OptimisticDisjointWriters(t *testing.T) {
	b := newBackend(t)
	const name = "optimistic.db"
	setup(t, name, func(params url.Values) (*sqlitevfs.Store, error) {
		if params.Get(ConcurrencyParam) != "optimistic" {
			return nil, fmt.Errorf("%s = %q, want optimistic", ConcurrencyParam, params.Get(ConcurrencyParam))
		}
		return sqlitevfs.NewStore(b, name, sqlitevfs.WithOptimistic())
	})
	const dsn = "&" + ConcurrencyParam + "=optimistic"
	setupDB := openDB(t, name, dsn)
	mustExec(t, setupDB, "create table t1(a)")
	mustExec(t, setupDB, "create table t2(a)")
	mustExec(t, setupDB, "insert into t1 values(0)")
	mustExec(t, setupDB, "insert into t2 values(0)")
	first := openDB(t, name, dsn)
	second := openDB(t, name, dsn)
	tx1, err := first.Begin()
	if err != nil {
		t.Fatalf("begin first: %v", err)
	}
	tx2, err := second.Begin()
	if err != nil {
		t.Fatalf("begin second: %v", err)
	}
	mustExec(t, tx1, "insert into t1 values(1)")
	mustExec(t, tx2, "insert into t2 values(2)")
	if err := tx1.Commit(); err != nil {
		t.Fatalf("first commit: %v", err)
	}
	if err := tx2.Commit(); err != nil {
		t.Fatalf("second commit of a disjoint table: %v (code %d)", err, code(err))
	}
	if n1, n2 := count(t, setupDB, "t1"), count(t, setupDB, "t2"); n1 != 2 || n2 != 2 {
		t.Fatalf("rows t1, t2 = %d, %d, want 2, 2", n1, n2)
	}
}

// openOptimistic registers an optimistic Store for name and returns its DSN suffix.
func openOptimistic(t *testing.T, name string) string {
	t.Helper()
	b := newBackend(t)
	setup(t, name, func(url.Values) (*sqlitevfs.Store, error) {
		return sqlitevfs.NewStore(b, name, sqlitevfs.WithOptimistic())
	})
	return "&" + ConcurrencyParam + "=optimistic"
}

func TestVFS_OptimisticCachedReadsSeeOtherCommits(t *testing.T) {
	const name = "optimistic-cache.db"
	dsn := openOptimistic(t, name)
	a := openDB(t, name, dsn)
	b := openDB(t, name, dsn)
	mustExec(t, a, "create table t1(a)")
	mustExec(t, a, "create table t2(a)")
	mustExec(t, a, "insert into t1 values(0)")
	mustExec(t, a, "insert into t2 values(0)")
	if n1, n2 := count(t, a, "t1"), count(t, b, "t2"); n1 != 1 || n2 != 1 {
		t.Fatalf("rows t1, t2 = %d, %d, want 1, 1", n1, n2)
	}
	mustExec(t, b, "insert into t1 values(1)")
	if n := count(t, a, "t1"); n != 2 {
		t.Fatalf("a reads t1 = %d rows after b's commit, want 2", n)
	}
	txA, err := a.Begin()
	if err != nil {
		t.Fatalf("begin a: %v", err)
	}
	txB, err := b.Begin()
	if err != nil {
		t.Fatalf("begin b: %v", err)
	}
	mustExec(t, txA, "insert into t1 values(2)")
	mustExec(t, txB, "insert into t2 values(2)")
	if err := txA.Commit(); err != nil {
		t.Fatalf("commit a: %v", err)
	}
	if err := txB.Commit(); err != nil {
		t.Fatalf("commit b: %v (code %d)", err, code(err))
	}
	if n := count(t, a, "t2"); n != 2 {
		t.Fatalf("a reads t2 = %d rows after b's commit, want 2", n)
	}
	if n := count(t, b, "t1"); n != 3 {
		t.Fatalf("b reads t1 = %d rows after a's commit, want 3", n)
	}
}

func TestVFS_OptimisticCounterDiffersPerTransaction(t *testing.T) {
	const name = "optimistic-counter.db"
	b := newBackend(t)
	setup(t, name, func(url.Values) (*sqlitevfs.Store, error) {
		return sqlitevfs.NewStore(b, name, sqlitevfs.WithOptimistic())
	})
	mustExec(t, openDB(t, name, "&"+ConcurrencyParam+"=optimistic"), "create table t(a)")
	s, err := sqlitevfs.NewStore(b, name, sqlitevfs.WithOptimistic())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	f := &dbFile{store: s}
	header := func() []byte {
		t.Helper()
		if rc := f.lock(sqlite3.SQLITE_LOCK_SHARED); rc != sqlite3.SQLITE_OK {
			t.Fatalf("lock: %d", rc)
		}
		defer f.unlock(sqlite3.SQLITE_LOCK_NONE)
		p := make([]byte, headerEnd)
		if rc := f.read(p, 0); rc != sqlite3.SQLITE_OK {
			t.Fatalf("read: %d", rc)
		}
		q := make([]byte, headerEnd)
		if rc := f.read(q, 0); rc != sqlite3.SQLITE_OK {
			t.Fatalf("second read: %d", rc)
		}
		if !bytes.Equal(p, q) {
			t.Fatal("header changed within one transaction")
		}
		if !bytes.Equal(p[24:28], p[92:96]) {
			t.Fatalf("change counter %x and version-valid-for %x differ", p[24:28], p[92:96])
		}
		return p
	}
	first, second := header(), header()
	if bytes.Equal(first[24:28], second[24:28]) {
		t.Fatalf("change counter %x served to two transactions, want a new one each", first[24:28])
	}
}

func TestVFS_RegisterTwiceRefused(t *testing.T) {
	setup(t, "twice.db", plainOpener(newBackend(t), "twice.db"))
	err := Register(func(context.Context, string, url.Values) (*sqlitevfs.Store, error) {
		return nil, errors.New("unused")
	})
	if !errors.Is(err, ErrRegistered) {
		t.Fatalf("second Register err = %v, want ErrRegistered", err)
	}
}

// memLocker is an in-memory lock.Locker over a mutex-guarded map, as
// pkg/sqlitevfs's writer tests use: TryLock on a held key fails at once.
type memLocker struct {
	mu    sync.Mutex
	locks map[string]lock.Lock
	next  int64
}

var _ lock.Locker = (*memLocker)(nil)

func newMemLocker() *memLocker {
	return &memLocker{locks: make(map[string]lock.Lock)}
}

func (m *memLocker) Lock(ctx context.Context, opts lock.LockOptions) (*lock.Lock, error) {
	return m.TryLock(ctx, opts)
}

func (m *memLocker) TryLock(_ context.Context, opts lock.LockOptions) (*lock.Lock, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if held, ok := m.locks[opts.Key]; ok {
		if !opts.Reentrant || held.HolderID != opts.HolderID {
			return nil, &lock.LockHeldError{Key: opts.Key, HolderID: held.HolderID}
		}
		held.AcquireCount++
		m.locks[opts.Key] = held
		out := held
		return &out, nil
	}
	m.next++
	l := lock.Lock{
		Key:          opts.Key,
		FencingToken: m.next,
		HolderID:     opts.HolderID,
		Reentrant:    opts.Reentrant,
		AcquireCount: 1,
	}
	m.locks[opts.Key] = l
	return &l, nil
}

func (m *memLocker) holding(key string, token int64) (lock.Lock, error) {
	l, ok := m.locks[key]
	if !ok {
		return lock.Lock{}, &lock.LockNotFoundError{Key: key}
	}
	if l.FencingToken != token {
		return lock.Lock{}, &lock.NotLockHolderError{Key: key, ExpectedToken: token, ActualToken: l.FencingToken}
	}
	return l, nil
}

func (m *memLocker) Unlock(_ context.Context, key string, token int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, err := m.holding(key, token); err != nil {
		return err
	}
	delete(m.locks, key)
	return nil
}

func (m *memLocker) Extend(_ context.Context, key string, token int64) (*lock.Lock, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	l, err := m.holding(key, token)
	if err != nil {
		return nil, err
	}
	return &l, nil
}

func (m *memLocker) Status(_ context.Context, key string) (*lock.Lock, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	l, ok := m.locks[key]
	if !ok {
		return nil, nil
	}
	return &l, nil
}

func (m *memLocker) List(_ context.Context, prefix string) ([]*lock.Lock, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []*lock.Lock
	for key, l := range m.locks {
		if strings.HasPrefix(key, prefix) {
			l := l
			out = append(out, &l)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out, nil
}
