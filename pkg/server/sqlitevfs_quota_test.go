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
	"errors"
	"io"
	"log/slog"
	"math"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/sqlitevfs"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
)

// The sqlite-vfs page store against the tenant's storage quota (row #926,
// slice 9, Q5): over the services the server resolves with a real
// quota.Accountant, a commit or a staged publish that would take tenant A
// past its MaxStorageBytes fails with sqlitevfs.ErrFull (wrapping the
// *quota.ExceededError), leaves the last good commit whole, cleans up its
// stage and releases the writer lock, on the prefix, volume and raft
// isolation types. Tenant B, with no quota, keeps committing.

// quotaTenantServicer answers GetTenant as isolationTenantServicer does and
// gives lockTenantA a storage quota of limit bytes, read on every resolve;
// lockTenantB has no quota.
type quotaTenantServicer struct {
	isolationTenantServicer
	limit atomic.Int64
}

func (s *quotaTenantServicer) GetTenant(ctx context.Context, tenantID string) (*tenant.TenantInfo, error) {
	info, err := s.isolationTenantServicer.GetTenant(ctx, tenantID)
	if err != nil || tenantID != lockTenantA {
		return info, err
	}
	info.Quotas = &quota.Quotas{MaxStorageBytes: s.limit.Load()}
	return info, nil
}

// quotaScene is one isolation type's registry with a real accountant.
type quotaScene struct {
	registry service.Registry
	ts       *quotaTenantServicer
	acct     *quota.Accountant
}

func newQuotaScene(t *testing.T, scene lockSceneWith) *quotaScene {
	t.Helper()
	ts := &quotaTenantServicer{isolationTenantServicer: isolationTenantServicer{isolation: scene.isolation}}
	ts.limit.Store(math.MaxInt64)
	acct, err := quota.NewAccountant(quota.AccountantConfig{
		Quotas: func(ctx context.Context, id string) (*quota.Quotas, error) {
			info, err := ts.GetTenant(ctx, id)
			if err != nil {
				return nil, err
			}
			return info.Quotas, nil
		},
		Flush: func(context.Context, string, int64) error { return nil },
	})
	if err != nil {
		t.Fatalf("NewAccountant: %v", err)
	}
	return &quotaScene{registry: scene.build(t, ts, withQuotaAccountant(acct)).registry, ts: ts, acct: acct}
}

// store builds a fresh Store for tenantID as holder, so the registry
// resolves the services again and reads the quota's current limit. A staged
// commit writes one page per stage chunk.
func (q *quotaScene) store(t *testing.T, tenantID, holder string) *wiringStore {
	t.Helper()
	return q.storeDB(t, tenantID, holder, wiringDB)
}

// storeDB is store for the named database.
func (q *quotaScene) storeDB(t *testing.T, tenantID, holder, db string) *wiringStore {
	t.Helper()
	mvccSvc, err := q.registry.MVCCService(tenantID, lockTestDB)
	if err != nil {
		t.Fatalf("MVCCService(%s): %v", tenantID, err)
	}
	txnSvc, err := q.registry.TransactionService(tenantID, lockTestDB)
	if err != nil {
		t.Fatalf("TransactionService(%s): %v", tenantID, err)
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
	w, err := sqlitevfs.NewLockServiceWriter(lockSvcFor(t, q.registry, tenantID), holder, lockTTL)
	if err != nil {
		t.Fatalf("NewLockServiceWriter: %v", err)
	}
	s, err := sqlitevfs.NewStore(backend, db,
		sqlitevfs.WithWriterLock(w),
		sqlitevfs.WithStageThreshold(wiringStageThreshold),
		sqlitevfs.WithStageChunkBytes(wiringPageSize))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	return &wiringStore{store: s, backend: backend}
}

// quotaGoodPages is tenant A's last good commit: a staged 3-page commit.
var quotaGoodPages = []byte{0x71, 0x72, 0x73}

// fillWithinLimit commits a plain 1-page and then a staged 3-page commit for
// tenant A under a limit they fit in, and reads them back.
func (q *quotaScene) fillWithinLimit(t *testing.T) {
	t.Helper()
	a := q.store(t, lockTenantA, lockHolderA)
	a.commitPages(t, 0x70)
	a.assertPages(t, 0x70)
	a.commitPages(t, quotaGoodPages...)
	a.assertPages(t, quotaGoodPages...)
	if q.acct.Usage(lockTenantA) <= 0 {
		t.Fatalf("usage of %s after two commits = %d, want it charged", lockTenantA, q.acct.Usage(lockTenantA))
	}
}

// commitFull commits fills for tenant A and wants ErrFull wrapping A's
// *quota.ExceededError.
func commitFull(t *testing.T, a *wiringStore, fills ...byte) {
	t.Helper()
	txn := a.reserved(t)
	wiringWrite(t, txn, fills...)
	_, err := txn.Commit(t.Context())
	if err == nil {
		t.Fatalf("commit of %d pages past the quota succeeded, want ErrFull", len(fills))
	}
	if !errors.Is(err, sqlitevfs.ErrFull) {
		t.Fatalf("commit past the quota err = %v, want ErrFull", err)
	}
	var exceeded *quota.ExceededError
	if !errors.As(err, &exceeded) {
		t.Fatalf("commit past the quota err = %v, want it to wrap *quota.ExceededError", err)
	}
	if exceeded.TenantID != lockTenantA {
		t.Fatalf("ExceededError names tenant %q, want %q", exceeded.TenantID, lockTenantA)
	}
}

// assertWriterFree wants another holder of tenant A to take the writer lock.
func (q *quotaScene) assertWriterFree(t *testing.T) {
	t.Helper()
	other := q.store(t, lockTenantA, lockHolderB)
	txn := other.reserved(t)
	if err := txn.Rollback(t.Context()); err != nil {
		t.Fatalf("Rollback: %v", err)
	}
}

func TestSQLiteVFSQuota_CommitsWithinLimit(t *testing.T) {
	for name, scene := range lockScenesWith {
		t.Run(name, func(t *testing.T) {
			q := newQuotaScene(t, scene)
			q.fillWithinLimit(t)
		})
	}
}

func TestSQLiteVFSQuota_PlainCommitPastLimitIsErrFull(t *testing.T) {
	for name, scene := range lockScenesWith {
		t.Run(name, func(t *testing.T) {
			q := newQuotaScene(t, scene)
			q.fillWithinLimit(t)
			// One page fits, its commit's meta record does not.
			q.ts.limit.Store(q.acct.Usage(lockTenantA) + wiringPageSize)
			a := q.store(t, lockTenantA, lockHolderA)
			commitFull(t, a, 0x7f)
			a.assertPages(t, quotaGoodPages...)
			q.assertWriterFree(t)
		})
	}
}

// A restore naming only sqlite/<db>/meta rewrites every page of the image
// it points at, so it is priced at the whole image, not the one small
// diff key: one that does not fit the limit is refused and writes nothing.
func TestSQLiteVFSQuota_RestorePricesTheWholeImage(t *testing.T) {
	for name, scene := range lockScenesWith {
		t.Run(name, func(t *testing.T) {
			q := newQuotaScene(t, scene)
			a := q.store(t, lockTenantA, lockHolderA)
			a.commitPages(t, 0x41, 0x42, 0x43, 0x44)
			r := a.revision(t)
			a.commitPages(t, 0x51, 0x52, 0x53, 0x54)
			a.assertPages(t, 0x51, 0x52, 0x53, 0x54)
			metaKey, err := sqlitevfs.MetaKey(wiringDB)
			if err != nil {
				t.Fatalf("MetaKey: %v", err)
			}
			// The meta record fits; the four pages it restores do not.
			q.ts.limit.Store(q.acct.Usage(lockTenantA) + 2*wiringPageSize)
			mvccSvc, err := q.registry.MVCCService(lockTenantA, lockTestDB)
			if err != nil {
				t.Fatalf("MVCCService: %v", err)
			}
			req := &service.RestoreRevisionRequest{Revision: r, Keys: []string{string(metaKey)}, Force: true}
			plan, err := mvccSvc.RestoreToRevision(t.Context(), &service.RestoreRevisionRequest{Revision: r, Keys: req.Keys, DryRun: true})
			if err != nil {
				t.Fatalf("dry run: %v", err)
			}
			var priced int64
			for _, c := range plan.Changes {
				priced += c.ValueBytes
			}
			if priced < 4*wiringPageSize {
				t.Fatalf("dry run prices %d bytes, want at least the 4-page image (%d)", priced, 4*wiringPageSize)
			}
			before := a.revision(t)
			_, err = mvccSvc.RestoreToRevision(t.Context(), req)
			var exceeded *quota.ExceededError
			if !errors.As(err, &exceeded) {
				t.Fatalf("restore of a 4-page image past the limit = %v, want *quota.ExceededError", err)
			}
			if got := a.revision(t); got != before {
				t.Fatalf("a refused restore moved the revision from %d to %d", before, got)
			}
			q.store(t, lockTenantA, lockHolderA).assertPages(t, 0x51, 0x52, 0x53, 0x54)
		})
	}
}

func TestSQLiteVFSQuota_StagedCommitPastLimitIsErrFull(t *testing.T) {
	for name, scene := range lockScenesWith {
		t.Run(name, func(t *testing.T) {
			q := newQuotaScene(t, scene)
			q.fillWithinLimit(t)
			// The first one-page stage chunk fits, the second crosses.
			q.ts.limit.Store(q.acct.Usage(lockTenantA) + wiringPageSize + wiringPageSize/2)
			a := q.store(t, lockTenantA, lockHolderA)
			commitFull(t, a, 0x81, 0x82, 0x83)

			now, err := a.backend.Revision(t.Context())
			if err != nil {
				t.Fatalf("Revision: %v", err)
			}
			stageRoot, err := sqlitevfs.StageRoot(wiringDB)
			if err != nil {
				t.Fatalf("StageRoot: %v", err)
			}
			if live, err := a.backend.Keys(t.Context(), stageRoot, now); err != nil || len(live) != 0 {
				t.Fatalf("live stage keys after a refused staged commit = %q, %v, want none", live, err)
			}
			a.assertPages(t, quotaGoodPages...)
			q.assertWriterFree(t)
		})
	}
}

func TestSQLiteVFSQuota_OtherTenantCommitsWhileFull(t *testing.T) {
	for name, scene := range lockScenesWith {
		t.Run(name, func(t *testing.T) {
			q := newQuotaScene(t, scene)
			q.fillWithinLimit(t)
			q.ts.limit.Store(q.acct.Usage(lockTenantA) + wiringPageSize)
			a := q.store(t, lockTenantA, lockHolderA)
			commitFull(t, a, 0x7f)

			b := q.store(t, lockTenantB, lockHolderB)
			b.commitPages(t, quotaGoodPages...)
			b.assertPages(t, quotaGoodPages...)
			a.assertPages(t, quotaGoodPages...)
		})
	}
}

// extMetaKey is the meta record key of db.
func extMetaKey(t *testing.T, db string) []byte {
	t.Helper()
	key, err := sqlitevfs.MetaKey(db)
	if err != nil {
		t.Fatalf("MetaKey(%s): %v", db, err)
	}
	return key
}

// liveMetas counts which of dbs have a live meta record.
func liveMetas(t *testing.T, w *wiringStore, dbs ...string) int64 {
	t.Helper()
	rev, err := w.backend.Revision(t.Context())
	if err != nil {
		t.Fatalf("Revision: %v", err)
	}
	var n int64
	for _, db := range dbs {
		_, found, err := w.backend.GetAt(t.Context(), extMetaKey(t, db), rev)
		if err != nil {
			t.Fatalf("GetAt meta %s: %v", db, err)
		}
		if found {
			n++
		}
	}
	return n
}

func wantUncountedRefusal(t *testing.T, what string, resp *service.TransactionResponse, err error) {
	t.Helper()
	var rejected *service.CommandRejectedError
	if !errors.As(err, &rejected) || !errors.Is(err, service.ErrNotStored) {
		t.Fatalf("%s = %+v, %v; want a not-stored service.CommandRejectedError", what, resp, err)
	}
}

// TestSQLiteAdmitTxn_NestedMetaWriteIsRefused: a nested transaction writing a
// database's meta record, in either nested branch and at any depth, is refused
// at the gate, so a tenant whose quota is spent cannot create a database
// through a nested branch the gate never admitted, reserved or counted.
func TestSQLiteAdmitTxn_NestedMetaWriteIsRefused(t *testing.T) {
	for name, build := range lockScenes {
		t.Run(name, func(t *testing.T) {
			fakes := &admitFakes{allowed: true, max: 1}
			svcs := gatedServices(t, build(t).registry, lockTenantA, fakes)
			w := gatedStore(t, svcs)
			if err := createDatabase(t, w, 0x11); err != nil {
				t.Fatalf("create: %v", err)
			}
			put := []service.Op{{Type: service.OpPut, Key: extMetaKey(t, "other.db"), Value: []byte("raw")}}
			del := []service.Op{{Type: service.OpDelete, Key: extMetaKey(t, wiringDB)}}
			stale := []service.Compare{{Key: []byte("other"), Target: service.CompareVersion, Result: service.CompareEqual, Version: 1 << 40}}
			nested := func(compares []service.Compare, success, failure []service.Op) []service.Op {
				return []service.Op{{Type: service.OpTxn, Txn: &service.TxnOp{Compares: compares, Success: success, Failure: failure}}}
			}
			cases := map[string][]service.Op{
				"success put": nested(nil, put, nil),
				"failure put": nested(stale, nil, put),
				"deep put":    nested(nil, nested(nil, put, nil), nil),
				"delete":      nested(nil, del, nil),
			}
			for what, ops := range cases {
				resp, err := svcs.Transaction.Execute(t.Context(), nil, ops, nil)
				wantUncountedRefusal(t, "nested "+what, resp, err)
				if live := liveMetas(t, w, wiringDB, "other.db"); live != 1 {
					t.Fatalf("after the refused nested %s: %d live databases, want 1", what, live)
				}
				if usage, _ := fakes.counts(); usage != 1 {
					t.Fatalf("after the refused nested %s: usage %d, want 1", what, usage)
				}
			}
			// A nested transaction outside the SQLite keyspace is not refused.
			plain := nested(nil, []service.Op{{Type: service.OpPut, Key: []byte("plain"), Value: []byte("v")}}, nil)
			if _, err := svcs.Transaction.Execute(t.Context(), nil, plain, nil); err != nil {
				t.Fatalf("nested put outside the SQLite keyspace: %v", err)
			}
		})
	}
}

// TestSQLiteAdmitTxn_RangedDeleteOverMetaIsRefused: a delete with a range end
// overlapping the SQLite keyspace would drop every database whose meta record
// is in the range while record counts at most the one op.Key names. It is
// refused, so sqlite_databases usage stays equal to the live databases.
func TestSQLiteAdmitTxn_RangedDeleteOverMetaIsRefused(t *testing.T) {
	for name, build := range lockScenes {
		t.Run(name, func(t *testing.T) {
			fakes := &admitFakes{allowed: true, max: 4}
			svcs := gatedServices(t, build(t).registry, lockTenantA, fakes)
			w := gatedStore(t, svcs)
			dbs := []string{"a.db", "b.db"}
			creates := make([]service.Op, 0, len(dbs))
			for _, db := range dbs {
				creates = append(creates, service.Op{Type: service.OpPut, Key: extMetaKey(t, db), Value: []byte("raw")})
			}
			if _, err := svcs.Transaction.Execute(t.Context(), nil, creates, nil); err != nil {
				t.Fatalf("create %v: %v", dbs, err)
			}
			if usage, _ := fakes.counts(); usage != 2 {
				t.Fatalf("usage after creating %v = %d, want 2", dbs, usage)
			}
			ranges := map[string]service.Op{
				"over both metas": {Type: service.OpDelete, Key: extMetaKey(t, "a.db"), RangeEnd: append(extMetaKey(t, "b.db"), 0)},
				"from below":      {Type: service.OpDelete, Key: []byte("a"), RangeEnd: []byte("z")},
				"to the end":      {Type: service.OpDelete, Key: []byte("a"), RangeEnd: []byte{0}},
			}
			for what, op := range ranges {
				resp, err := svcs.Transaction.Execute(t.Context(), nil, []service.Op{op}, nil)
				wantUncountedRefusal(t, "ranged delete "+what, resp, err)
				live := liveMetas(t, w, dbs...)
				if usage, _ := fakes.counts(); usage != live || live != 2 {
					t.Fatalf("after the ranged delete %s: usage %d, live databases %d, want 2 and 2", what, usage, live)
				}
			}
			// A ranged delete clear of the SQLite keyspace is not refused.
			outside := service.Op{Type: service.OpDelete, Key: []byte("a"), RangeEnd: []byte("b")}
			if _, err := svcs.Transaction.Execute(t.Context(), nil, []service.Op{outside}, nil); err != nil {
				t.Fatalf("ranged delete outside the SQLite keyspace: %v", err)
			}
			// A ranged delete that excludes SQLite (an etcd all-keys
			// delete) is not refused: it removes the ordinary keys and
			// leaves every database's keys, so nothing changes the count.
			if _, err := svcs.Transaction.Execute(t.Context(), nil, []service.Op{{Type: service.OpPut, Key: []byte("k"), Value: []byte("v")}}, nil); err != nil {
				t.Fatalf("put k: %v", err)
			}
			for what, op := range map[string]service.Op{
				"from below": {Type: service.OpDelete, Key: []byte("a"), RangeEnd: []byte("z"), ExcludeSQLite: true},
				"to the end": {Type: service.OpDelete, Key: []byte{1}, RangeEnd: []byte{0}, OpenEnd: true, ExcludeSQLite: true},
			} {
				if _, err := svcs.Transaction.Execute(t.Context(), nil, []service.Op{op}, nil); err != nil {
					t.Fatalf("ranged delete %s excluding SQLite: %v", what, err)
				}
				live := liveMetas(t, w, dbs...)
				if usage, _ := fakes.counts(); usage != 2 || live != 2 {
					t.Fatalf("after the ranged delete %s excluding SQLite: usage %d, live databases %d, want 2 and 2", what, usage, live)
				}
			}
			got, err := svcs.Transaction.Execute(t.Context(), nil, []service.Op{{Type: service.OpGet, Key: []byte("k")}}, nil)
			if err != nil || len(got.Responses[0].Kvs) != 0 {
				t.Fatalf("k after the deletes excluding SQLite: %+v, %v; want it removed", got, err)
			}
		})
	}
}

// An SQLite-excluding ranged delete whose lower bound is a live meta key
// removes an ordinary key (Deleted > 0) and leaves the database in place, so
// the tenant's sqlite_databases usage stays as it was.
func TestSQLiteAdmitTxn_ExcludingDeleteFromLiveMetaKeepsUsage(t *testing.T) {
	for name, build := range lockScenes {
		t.Run(name, func(t *testing.T) {
			fakes := &admitFakes{allowed: true, max: 4}
			svcs := gatedServices(t, build(t).registry, lockTenantA, fakes)
			w := gatedStore(t, svcs)
			meta := extMetaKey(t, "a.db")
			if _, err := svcs.Transaction.Execute(t.Context(), nil, []service.Op{
				{Type: service.OpPut, Key: meta, Value: []byte("raw")},
				{Type: service.OpPut, Key: []byte("t"), Value: []byte("v")},
			}, nil); err != nil {
				t.Fatalf("create a.db and t: %v", err)
			}
			if usage, _ := fakes.counts(); usage != 1 {
				t.Fatalf("usage after creating a.db = %d, want 1", usage)
			}
			del := service.Op{Type: service.OpDelete, Key: meta, RangeEnd: []byte("z"), ExcludeSQLite: true}
			resp, err := svcs.Transaction.Execute(t.Context(), nil, []service.Op{del}, nil)
			if err != nil {
				t.Fatalf("ranged delete from the live meta key excluding SQLite: %v", err)
			}
			if resp.Responses[0].Deleted == 0 {
				t.Fatalf("ranged delete removed nothing: %+v", resp.Responses[0])
			}
			if usage, _ := fakes.counts(); usage != 1 || liveMetas(t, w, "a.db") != 1 {
				t.Fatalf("after the delete: usage %d, live %d; want 1 and 1", usage, liveMetas(t, w, "a.db"))
			}
		})
	}
}

// TestWritesSQLite pins the overlap test against the VFS's key layout.
func TestWritesSQLite(t *testing.T) {
	meta := extMetaKey(t, "app.db")
	cases := []struct {
		name string
		op   service.Op
		want bool
	}{
		{"meta put", service.Op{Type: service.OpPut, Key: meta}, true},
		{"plain put", service.Op{Type: service.OpPut, Key: []byte("plain")}, false},
		{"put past the root", service.Op{Type: service.OpPut, Key: []byte("sqlite0")}, false},
		{"meta delete", service.Op{Type: service.OpDelete, Key: meta}, true},
		{"range into the root", service.Op{Type: service.OpDelete, Key: []byte("a"), RangeEnd: []byte("sqlite/a")}, true},
		{"range ending at the root", service.Op{Type: service.OpDelete, Key: []byte("a"), RangeEnd: []byte("sqlite/")}, false},
		{"range past the root", service.Op{Type: service.OpDelete, Key: []byte("sqlite0"), RangeEnd: []byte("z")}, false},
		{"range to the end", service.Op{Type: service.OpDelete, Key: []byte("a"), RangeEnd: []byte{0}}, true},
		{"range to the end from past the root", service.Op{Type: service.OpDelete, Key: []byte("t"), RangeEnd: []byte{0}}, false},
		{"inverted range below the root", service.Op{Type: service.OpDelete, Key: []byte("b"), RangeEnd: []byte("a")}, false},
	}
	for _, c := range cases {
		if got := writesSQLite(c.op); got != c.want {
			t.Errorf("%s: writesSQLite = %v, want %v", c.name, got, c.want)
		}
	}
}

// metaAt reads the wiring database's meta record at the backend's current
// revision.
func metaAt(t *testing.T, w *wiringStore) ([]byte, bool) {
	t.Helper()
	metaKey, err := sqlitevfs.MetaKey(wiringDB)
	if err != nil {
		t.Fatalf("MetaKey: %v", err)
	}
	rev, err := w.backend.Revision(t.Context())
	if err != nil {
		t.Fatalf("Revision: %v", err)
	}
	value, found, err := w.backend.GetAt(t.Context(), metaKey, rev)
	if err != nil {
		t.Fatalf("GetAt meta: %v", err)
	}
	return value, found
}

// grantLease grants a lease in the test database and returns its ID.
func grantLease(t *testing.T, reg service.Registry) int64 {
	t.Helper()
	leases, err := reg.LeaseService(lockTenantA, lockTestDB)
	if err != nil {
		t.Fatalf("LeaseService: %v", err)
	}
	l, err := leases.Grant(t.Context(), 60)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	return l.ID
}

// TestSQLiteAdmitTxn_LeasedMetaPutIsRefused: a put of a database's meta
// record that carries a lease is refused before anything is written, on
// either branch, for a new database and for a live one alike. Its expiry
// would delete the record outside the drop accounting and strand the slot.
func TestSQLiteAdmitTxn_LeasedMetaPutIsRefused(t *testing.T) {
	stale := []service.Compare{{Key: []byte("other"), Target: service.CompareVersion, Result: service.CompareEqual, Version: 1 << 40}}
	branches := map[string]func(op service.Op) ([]service.Compare, []service.Op, []service.Op){
		"success": func(op service.Op) ([]service.Compare, []service.Op, []service.Op) {
			return nil, []service.Op{op}, nil
		},
		"failure": func(op service.Op) ([]service.Compare, []service.Op, []service.Op) {
			return stale, nil, []service.Op{op}
		},
	}
	for name, build := range lockScenes {
		for branch, txn := range branches {
			for _, existing := range []bool{false, true} {
				sub := name + "/" + branch + "/new"
				if existing {
					sub = name + "/" + branch + "/live"
				}
				t.Run(sub, func(t *testing.T) {
					fakes := &admitFakes{allowed: true, max: 4}
					reg := build(t).registry
					svcs := gatedServices(t, reg, lockTenantA, fakes)
					w := gatedStore(t, svcs)
					lease := grantLease(t, reg)
					var want int64
					if existing {
						if err := createDatabase(t, w, 0x11); err != nil {
							t.Fatalf("create: %v", err)
						}
						want = 1
					}
					before, beforeFound := metaAt(t, w)
					metaKey, err := sqlitevfs.MetaKey(wiringDB)
					if err != nil {
						t.Fatalf("MetaKey: %v", err)
					}
					compares, success, failure := txn(service.Op{Type: service.OpPut, Key: metaKey, Value: []byte("raw"), LeaseID: lease})
					resp, err := svcs.Transaction.Execute(t.Context(), compares, success, failure)
					var rejected *service.CommandRejectedError
					if !errors.As(err, &rejected) || !errors.Is(err, service.ErrNotStored) {
						t.Fatalf("leased meta put = %+v, %v; want a not-stored service.CommandRejectedError", resp, err)
					}
					after, afterFound := metaAt(t, w)
					if afterFound != beforeFound || !bytes.Equal(after, before) {
						t.Fatalf("meta record after a refused leased put: found %v, want %v (value changed %v)",
							afterFound, beforeFound, !bytes.Equal(after, before))
					}
					if usage, _ := fakes.counts(); usage != want {
						t.Fatalf("usage after a refused leased put = %d, want %d", usage, want)
					}
				})
			}
		}
	}
}

// TestSQLiteAdmitTxn_LeasedOrdinaryKeyIsNotRefused: a lease on an ordinary
// key is not refused by the meta-lease rule; only the meta record decides
// whether a database exists.
func TestSQLiteAdmitTxn_LeasedOrdinaryKeyIsNotRefused(t *testing.T) {
	for name, build := range lockScenes {
		t.Run(name, func(t *testing.T) {
			fakes := &admitFakes{allowed: true, max: 4}
			reg := build(t).registry
			svcs := gatedServices(t, reg, lockTenantA, fakes)
			ops := []service.Op{{Type: service.OpPut, Key: []byte("plain"), Value: []byte("v"), LeaseID: grantLease(t, reg)}}
			resp, err := svcs.Transaction.Execute(t.Context(), nil, ops, nil)
			if err != nil || resp == nil || !resp.Succeeded {
				t.Fatalf("leased put of an ordinary key = %+v, %v; want it applied", resp, err)
			}
		})
	}
}

// TestSQLiteAdmitTxn_FailureBranchWithoutMetaNeedsNoEntitlement: a compare
// whose failure branch writes only ordinary keys runs that branch without
// the creation entitlement, even when the success branch carries a fenced
// meta put of a live database. A failure branch that puts a meta record
// still needs it.
func TestSQLiteAdmitTxn_FailureBranchWithoutMetaNeedsNoEntitlement(t *testing.T) {
	stale := []service.Compare{{Key: []byte("other"), Target: service.CompareVersion, Result: service.CompareEqual, Version: 1 << 40}}
	plain := []byte("plain")
	for name, build := range lockScenes {
		t.Run(name, func(t *testing.T) {
			fakes := &admitFakes{allowed: true, max: 4}
			svcs := gatedServices(t, build(t).registry, lockTenantA, fakes)
			w := gatedStore(t, svcs)
			if err := createDatabase(t, w, 0x11); err != nil {
				t.Fatalf("create: %v", err)
			}
			fakes.mu.Lock()
			fakes.allowed = false
			fakes.mu.Unlock()
			metaKey, err := sqlitevfs.MetaKey(wiringDB)
			if err != nil {
				t.Fatalf("MetaKey: %v", err)
			}
			success := []service.Op{{Type: service.OpPut, Key: metaKey, Value: []byte("raw")}}
			failure := []service.Op{{Type: service.OpPut, Key: plain, Value: []byte("v")}}
			resp, err := svcs.Transaction.Execute(t.Context(), stale, success, failure)
			if err != nil || resp == nil || resp.Succeeded {
				t.Fatalf("failure branch writing an ordinary key, unentitled = %+v, %v; want the failure branch applied", resp, err)
			}
			rev, err := w.backend.Revision(t.Context())
			if err != nil {
				t.Fatalf("Revision: %v", err)
			}
			if value, found, err := w.backend.GetAt(t.Context(), plain, rev); err != nil || !found || string(value) != "v" {
				t.Fatalf("ordinary key after the failure branch = %q, %v, %v; want \"v\"", value, found, err)
			}
			if usage, _ := fakes.counts(); usage != 1 {
				t.Fatalf("usage after the failure branch = %d, want 1", usage)
			}

			// A failure branch that puts the meta record still needs the
			// entitlement: it would re-create a database dropped meanwhile.
			metaFailure := []service.Op{{Type: service.OpPut, Key: metaKey, Value: []byte("raw")}}
			_, err = svcs.Transaction.Execute(t.Context(), stale, success, metaFailure)
			var ent *quota.EntitlementError
			if !errors.As(err, &ent) || !errors.Is(err, service.ErrNotStored) {
				t.Fatalf("unentitled failure branch putting a meta record = %v; want a not-stored quota.EntitlementError", err)
			}
		})
	}
}

// refusedAttempts is how often each refusal is repeated: a refusal that kept
// its storage-byte reservation would grow the usage with every attempt.
const refusedAttempts = 3

// admittedQuotaScene is a quota scene whose registry also runs the SQLite
// admission gate over fakes, so the storage-byte quota sits outside it as
// in production.
func admittedQuotaScene(t *testing.T, scene lockSceneWith, fakes *admitFakes) *quotaScene {
	t.Helper()
	q := newQuotaScene(t, scene)
	rr, ok := q.registry.(*restServiceRegistry)
	if !ok {
		t.Fatalf("registry is %T, want *restServiceRegistry", q.registry)
	}
	rr.sqliteAdm = fakes.admission()
	txn, err := rr.TransactionService(lockTenantA, lockTestDB)
	if err != nil {
		t.Fatalf("TransactionService: %v", err)
	}
	if _, quoted := txn.(*quotaTransactionService); !quoted {
		t.Fatalf("transaction servicer %T has no storage quota outside the gate", txn)
	}
	return q
}

// registryServices returns the scene's MVCC and transaction services as the
// registry resolves them: quota outside, SQLite gate inside.
func registryServices(t *testing.T, q *quotaScene) *DatabaseServices {
	t.Helper()
	mvcc, err := q.registry.MVCCService(lockTenantA, lockTestDB)
	if err != nil {
		t.Fatalf("MVCCService: %v", err)
	}
	txn, err := q.registry.TransactionService(lockTenantA, lockTestDB)
	if err != nil {
		t.Fatalf("TransactionService: %v", err)
	}
	return &DatabaseServices{MVCC: mvcc, Transaction: txn}
}

// TestSQLiteAdmission_RefusalsKeepNoStorageBytes: a SQLite create the gate
// refuses before proposing anything (unentitled, or at the sqlite_databases
// cap) gives its storage-byte reservation back, however often it repeats,
// and still answers the quota error the transports map.
func TestSQLiteAdmission_RefusalsKeepNoStorageBytes(t *testing.T) {
	cases := map[string]struct {
		fakes func() *admitFakes
		check func(error) bool
	}{
		"unentitled": {
			fakes: func() *admitFakes { return &admitFakes{allowed: false} },
			check: func(err error) bool {
				var ent *quota.EntitlementError
				return errors.As(err, &ent) && ent.Feature == quota.FeatureSQLiteVFS
			},
		},
		"cap": {
			fakes: func() *admitFakes { return &admitFakes{allowed: true, max: 1, usage: 1} },
			check: func(err error) bool {
				var exceeded *quota.ExceededError
				return errors.As(err, &exceeded) && exceeded.Resource == quota.ResourceSQLiteDatabases
			},
		},
	}
	for name, scene := range lockScenesWith {
		for refusal, tc := range cases {
			t.Run(name+"/"+refusal, func(t *testing.T) {
				q := admittedQuotaScene(t, scene, tc.fakes())
				w := gatedStore(t, registryServices(t, q))
				before := q.acct.Usage(lockTenantA)
				for i := range refusedAttempts {
					err := createDatabase(t, w, byte(0x11+i))
					if !tc.check(err) {
						t.Fatalf("attempt %d: create = %v, want the %s quota error", i, err, refusal)
					}
					if !errors.Is(err, service.ErrNotStored) {
						t.Fatalf("attempt %d: refusal %v is not service.ErrNotStored", i, err)
					}
				}
				if after := q.acct.Usage(lockTenantA); after != before {
					t.Fatalf("storage usage after %d refused creates = %d, want %d", refusedAttempts, after, before)
				}
				assertNoMeta(t, w)
			})
		}
	}
}

// TestSQLiteAdmission_MovePrefixRefusalKeepsNoStorageBytes: a MovePrefix
// whose moved meta record the gate refuses gives its storage-byte
// reservation back.
func TestSQLiteAdmission_MovePrefixRefusalKeepsNoStorageBytes(t *testing.T) {
	for name, scene := range lockScenesWith {
		t.Run(name, func(t *testing.T) {
			q := admittedQuotaScene(t, scene, &admitFakes{allowed: false, max: 1})
			txn, err := q.registry.TransactionService(lockTenantA, lockTestDB)
			if err != nil {
				t.Fatalf("TransactionService: %v", err)
			}
			seed := []service.Op{{Type: service.OpPut, Key: []byte("seed/" + wiringDB + "/meta"), Value: []byte("staged")}}
			if resp, err := txn.Execute(t.Context(), nil, seed, nil); err != nil || resp == nil || !resp.Succeeded {
				t.Fatalf("seed: %+v, %v", resp, err)
			}
			mvcc, err := q.registry.MVCCService(lockTenantA, lockTestDB)
			if err != nil {
				t.Fatalf("MVCCService: %v", err)
			}
			mover, ok := mvcc.(service.PrefixMover)
			if !ok {
				t.Fatalf("MVCC servicer %T is no PrefixMover", mvcc)
			}
			before := q.acct.Usage(lockTenantA)
			moveIn := &service.MovePrefixRequest{
				Src: "seed/", Dst: "sqlite/", ExpectedKeys: 1,
				Ops: []service.Op{{Type: service.OpPut, Key: []byte("extra"), Value: []byte("bytes the move reserves")}},
			}
			for i := range refusedAttempts {
				_, err := mover.MovePrefix(t.Context(), moveIn)
				var ent *quota.EntitlementError
				if !errors.As(err, &ent) || !errors.Is(err, service.ErrNotStored) {
					t.Fatalf("attempt %d: move = %v, want a not-stored quota.EntitlementError", i, err)
				}
			}
			if after := q.acct.Usage(lockTenantA); after != before {
				t.Fatalf("storage usage after %d refused moves = %d, want %d", refusedAttempts, after, before)
			}
		})
	}
}

// TestSQLiteKeyGuard_RefusedKVWritesKeepNoStorageBytes: a KV write into a
// SQLite database's keys is refused by the key guard before anything is
// proposed, so the storage-byte quota outside it gives the reservation
// back, however often the write repeats.
func TestSQLiteKeyGuard_RefusedKVWritesKeepNoStorageBytes(t *testing.T) {
	const key = "sqlite/app/meta"
	value := []byte("a nonempty value the quota reserves bytes for")
	for name, scene := range lockScenesWith {
		t.Run(name, func(t *testing.T) {
			q := admittedQuotaScene(t, scene, &admitFakes{allowed: true})
			kv, err := q.registry.KVService(lockTenantA, lockTestDB)
			if err != nil {
				t.Fatalf("KVService: %v", err)
			}
			before := q.acct.Usage(lockTenantA)
			for i := range refusedAttempts {
				writes := map[string]error{"Put": kv.Put(t.Context(), key, value)}
				_, writes["PutIfAbsent"] = kv.PutIfAbsent(t.Context(), key, value)
				_, writes["CompareAndSwap"] = kv.CompareAndSwap(t.Context(), key, []byte("x"), value)
				for op, err := range writes {
					var owned *service.SQLiteKeyError
					if !errors.As(err, &owned) || !errors.Is(err, service.ErrNotStored) {
						t.Fatalf("attempt %d: %s = %v, want a not-stored SQLiteKeyError", i, op, err)
					}
				}
			}
			if after := q.acct.Usage(lockTenantA); after != before {
				t.Fatalf("storage usage after %d refused writes = %d, want %d", refusedAttempts, after, before)
			}
		})
	}
}

// newNoSealTenantService is the tenant service a seal.enabled=false node
// wires (lifecycle: tenant.NewKVTenantService), holding lockTenantA and
// lockTenantB at the given isolation.
func newNoSealTenantService(t *testing.T, isolation tenant.IsolationType) tenant.TenantServicer {
	t.Helper()
	svc, err := tenant.NewKVTenantService(kvstore.NewMemoryKVStore(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("NewKVTenantService: %v", err)
	}
	ctx := tenant.WithInternalCall(t.Context())
	for _, id := range []string{lockTenantA, lockTenantB} {
		if _, err := svc.CreateTenant(ctx, id, id, isolation, tenanttest.FirstAdmin()); err != nil {
			t.Fatalf("CreateTenant(%s): %v", id, err)
		}
	}
	return svc
}

// TestSQLiteVFSAdmission_NoSealTenantServiceGatesCreate proves the creation
// gate is built over the seal-disabled tenant service, which has no Quotas
// method: a tenant without the sqlite-vfs entitlement is refused, and the
// max_sqlite_databases on its record holds a second database.
func TestSQLiteVFSAdmission_NoSealTenantServiceGatesCreate(t *testing.T) {
	for name, scene := range lockScenesWith {
		if scene.isolation == tenant.IsolationRaft {
			// A seal-disabled node refuses a raft-isolated tenant at
			// CreateTenant (barrier isolation needs the seal subsystem).
			continue
		}
		t.Run(name, func(t *testing.T) {
			ts := newNoSealTenantService(t, scene.isolation)
			reg := scene.build(t, ts).registry

			var denied *quota.EntitlementError
			if err := createDatabase(t, registryStore(t, reg, lockTenantA, wiringDB), 0x11); !errors.As(err, &denied) {
				t.Fatalf("create with allow_sqlite_vfs off = %v, want *quota.EntitlementError", err)
			}

			ctx := tenant.WithInternalCall(t.Context())
			if _, err := ts.UpdateEntitlements(ctx, lockTenantA, &quota.Entitlements{AllowSQLiteVFS: true}); err != nil {
				t.Fatalf("UpdateEntitlements: %v", err)
			}
			if _, err := ts.UpdateQuotas(ctx, lockTenantA, &quota.Quotas{MaxSQLiteDatabases: 1}); err != nil {
				t.Fatalf("UpdateQuotas: %v", err)
			}
			if err := createDatabase(t, registryStore(t, reg, lockTenantA, wiringDB), 0x21); err != nil {
				t.Fatalf("first database: %v", err)
			}
			var exceeded *quota.ExceededError
			if err := createDatabase(t, registryStore(t, reg, lockTenantA, "second.db"), 0x31); !errors.As(err, &exceeded) {
				t.Fatalf("second database at max_sqlite_databases 1 = %v, want *quota.ExceededError", err)
			}
		})
	}
}
