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
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/sqlitevfs"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// fakeTenantStore is an in-memory, stateful tenant.TenantServicer used by the
// Phase-3 quota integration test. It embeds mockTenantServicer for the methods
// the test does not exercise and overrides the lifecycle/quota methods the
// resolver, accountant, and reconciler actually call so the persisted
// CurrentStorageBytes counter behaves like the real tenant store.
type fakeTenantStore struct {
	mockTenantServicer
	mu      sync.Mutex
	tenants map[string]*tenant.TenantInfo
	// dataRoots carries the on-disk root a dedicated-volume tenant's
	// reconciler walk measures. TenantInfo no longer carries a resolved
	// path itself (only VolumePool, the pool's name), so this fake --
	// which stands in for what seal.BarrierRegistry.LocalTenantDataRoot
	// would otherwise resolve -- tracks it separately.
	dataRoots map[string]string
}

func newFakeTenantStore() *fakeTenantStore {
	return &fakeTenantStore{
		tenants:   map[string]*tenant.TenantInfo{},
		dataRoots: map[string]string{},
	}
}

func (f *fakeTenantStore) add(info *tenant.TenantInfo) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.tenants[info.ID] = info
}

// addWithDataRoot is add plus a resolved on-disk root for a dedicated-volume
// tenant, for tests exercising the reconciler's on-disk usage walk.
func (f *fakeTenantStore) addWithDataRoot(info *tenant.TenantInfo, dataRoot string) {
	f.mu.Lock()
	f.dataRoots[info.ID] = dataRoot
	f.mu.Unlock()
	f.add(info)
}

// dataRootOf returns the resolved on-disk root registered via
// addWithDataRoot, or "" when none was.
func (f *fakeTenantStore) dataRootOf(id string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.dataRoots[id]
}

func (f *fakeTenantStore) current(id string) int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.tenants[id].Quotas.CurrentStorageBytes
}

func (f *fakeTenantStore) GetTenant(_ context.Context, id string) (*tenant.TenantInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ti, ok := f.tenants[id]
	if !ok {
		return nil, tenant.ErrTenantNotFound
	}
	cp := *ti
	if ti.Quotas != nil {
		q := *ti.Quotas
		cp.Quotas = &q
	}
	return &cp, nil
}

func (f *fakeTenantStore) ListTenants(_ context.Context) ([]tenant.TenantInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]tenant.TenantInfo, 0, len(f.tenants))
	for _, ti := range f.tenants {
		out = append(out, *ti)
	}
	return out, nil
}

func (f *fakeTenantStore) Quotas(_ context.Context, id string) (*quota.Quotas, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ti, ok := f.tenants[id]
	if !ok || ti.Quotas == nil {
		return &quota.Quotas{}, nil
	}
	q := *ti.Quotas
	return &q, nil
}

func (f *fakeTenantStore) IncrementQuotaUsage(_ context.Context, id string, r quota.Resource, d int64) (*tenant.TenantInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ti := f.tenants[id]
	cur, _ := ti.Quotas.CurrentUsage(r)
	_ = ti.Quotas.SetCurrentUsage(r, cur+d)
	return ti, nil
}

func (f *fakeTenantStore) DecrementQuotaUsage(_ context.Context, id string, r quota.Resource, d int64) (*tenant.TenantInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ti := f.tenants[id]
	cur, _ := ti.Quotas.CurrentUsage(r)
	_ = ti.Quotas.SetCurrentUsage(r, cur-d) // SetCurrentUsage clamps to zero
	return ti, nil
}

func (f *fakeTenantStore) SetQuotaUsage(_ context.Context, id string, r quota.Resource, v int64) (*tenant.TenantInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ti := f.tenants[id]
	_ = ti.Quotas.SetCurrentUsage(r, v)
	return ti, nil
}

// buildQuotaStack composes the production resolver + accountant + reconciler the
// same way the daemon does, returning the shared registry, accountant, and a
// reconciler whose cycle the test drives directly.
func buildQuotaStack(t *testing.T, store *fakeTenantStore) (*restServiceRegistry, *quota.Accountant, *quota.Reconciler) {
	t.Helper()

	acct, err := quota.NewAccountant(quota.AccountantConfig{
		Quotas: store.Quotas,
		Flush: func(ctx context.Context, id string, delta int64) error {
			switch {
			case delta > 0:
				_, e := store.IncrementQuotaUsage(ctx, id, quota.ResourceStorageBytes, delta)
				return e
			case delta < 0:
				_, e := store.DecrementQuotaUsage(ctx, id, quota.ResourceStorageBytes, -delta)
				return e
			default:
				return nil
			}
		},
	})
	if err != nil {
		t.Fatalf("NewAccountant: %v", err)
	}

	dbReg := NewDatabaseServiceRegistry("default")
	dbReg.Register("default", &DatabaseServices{KV: newMockKVService()})

	reg := NewRESTServiceRegistry(dbReg, nil, tenantid.System,
		WithTenantServicer(store),
		withQuotaAccountant(acct),
	).(*restServiceRegistry)

	rec, err := quota.NewReconciler(quota.ReconcilerConfig{
		Accountant: acct,
		Interval:   time.Hour,
		Tenants: func(ctx context.Context) ([]quota.StorageTenant, error) {
			infos, e := store.ListTenants(ctx)
			if e != nil {
				return nil, e
			}
			out := make([]quota.StorageTenant, 0, len(infos))
			for i := range infos {
				ti := &infos[i]
				out = append(out, quota.StorageTenant{
					ID:       ti.ID,
					DataRoot: store.dataRootOf(ti.ID),
					Volume:   ti.EffectiveIsolationType() == tenant.IsolationVolume,
				})
			}
			return out, nil
		},
		SetUsage: func(ctx context.Context, id string, b int64) error {
			_, e := store.SetQuotaUsage(ctx, id, quota.ResourceStorageBytes, b)
			return e
		},
	})
	if err != nil {
		t.Fatalf("NewReconciler: %v", err)
	}
	return reg, acct, rec
}

// TestQuotaPhase3_EndToEnd drives the full Phase-3 storage-quota stack through
// the real transport-neutral resolver: writes are admitted/rejected against
// MaxStorageBytes, the in-memory accumulator is flushed to the persisted
// CurrentStorageBytes counter, deletes free space, and the reconciler corrects
// a deliberately-skewed counter for a dedicated-volume tenant.
func TestQuotaPhase3_EndToEnd(t *testing.T) {
	ctx := context.Background()
	store := newFakeTenantStore()
	// Prefix tenant with a tight 100-byte storage limit for write enforcement.
	store.add(&tenant.TenantInfo{
		ID:            "acme",
		IsolationType: tenant.IsolationPrefix,
		Quotas:        &quota.Quotas{MaxStorageBytes: 100},
	})
	reg, acct, rec := buildQuotaStack(t, store)

	kv, err := reg.KVService("acme", "default")
	if err != nil {
		t.Fatalf("KVService: %v", err)
	}

	// (a) A write under the limit succeeds and, after a reconcile cycle (which
	// flushes the accumulator), the persisted counter rises.
	if err := kv.Put(ctx, "k1", make([]byte, 60)); err != nil {
		t.Fatalf("put 60: %v", err)
	}
	rec.RunOnce(ctx)
	if got := store.current("acme"); got != 60 {
		t.Fatalf("(a) CurrentStorageBytes = %d, want 60", got)
	}

	// (b) A write that would exceed the limit is rejected with ExceededError
	// (the error REST maps to HTTP 429) and is never committed.
	err = kv.Put(ctx, "k2", make([]byte, 50))
	var ee *quota.ExceededError
	if !errors.As(err, &ee) {
		t.Fatalf("(b) expected *quota.ExceededError, got %v", err)
	}
	if _, gerr := kv.Get(ctx, "k2"); gerr == nil {
		t.Fatal("(b) rejected write must not be readable")
	}

	// (c) Deleting frees space; the counter drops and writes succeed again.
	if err := kv.Delete(ctx, "k1"); err != nil {
		t.Fatalf("delete: %v", err)
	}
	rec.RunOnce(ctx)
	if got := store.current("acme"); got != 0 {
		t.Fatalf("(c) CurrentStorageBytes after delete = %d, want 0", got)
	}
	if err := kv.Put(ctx, "k3", make([]byte, 90)); err != nil {
		t.Fatalf("(c) put 90 after freeing space: %v", err)
	}

	// (d) A dedicated-volume tenant whose persisted counter has drifted is
	// corrected by the reconciler walking its on-disk DataRoot.
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "data.bin"), make([]byte, 300), 0o600); err != nil {
		t.Fatal(err)
	}
	store.addWithDataRoot(&tenant.TenantInfo{
		ID:            "vol",
		IsolationType: tenant.IsolationVolume,
		VolumePool:    "default",
		Quotas:        &quota.Quotas{MaxStorageBytes: 1 << 20, CurrentStorageBytes: 99999}, // skewed
	}, root)
	rec.RunOnce(ctx)
	if got := store.current("vol"); got != 300 {
		t.Fatalf("(d) volume CurrentStorageBytes = %d, want 300 (reconciled to on-disk size)", got)
	}
	if got := acct.Usage("vol"); got != 300 {
		t.Fatalf("(d) accountant base = %d, want 300", got)
	}
}

// sqliteStoredBytes returns the bytes stored under database db's keys, read
// through the tenant's MVCC service.
func sqliteStoredBytes(t *testing.T, mvcc service.MVCCKVServicer, db string) int64 {
	t.Helper()
	meta, err := sqlitevfs.MetaKey(db)
	if err != nil {
		t.Fatalf("MetaKey: %v", err)
	}
	prefix := []byte("sqlite/" + db + "/")
	if string(meta[:len(prefix)]) != string(prefix) {
		t.Fatalf("meta key %q is not under %q", meta, prefix)
	}
	end := append([]byte(nil), prefix...)
	end[len(end)-1]++
	kvs, _, _, err := mvcc.Range(t.Context(), prefix, end)
	if err != nil {
		t.Fatalf("Range %q: %v", prefix, err)
	}
	var n int64
	for _, kv := range kvs {
		n += int64(len(kv.Value))
	}
	return n
}

// TestQuotaMVCCService_SQLiteRestoreChargesNetDelta restores a database to a
// revision that differs from it in one rewritten page and two appended
// pages, through the tenant's quota-wrapped MVCC service on every isolation
// type. The restore is admitted under a limit the whole 4-page image would
// exceed (only the rewritten page and the meta record are written), the
// tenant's usage moves by exactly the change in the database's stored bytes,
// and a later write within the limit succeeds.
func TestQuotaMVCCService_SQLiteRestoreChargesNetDelta(t *testing.T) {
	for name, scene := range lockScenesWith {
		t.Run(name, func(t *testing.T) {
			q := newQuotaScene(t, scene)
			a := q.store(t, lockTenantA, lockHolderA)
			a.commitPages(t, 0x41, 0x42, 0x43, 0x44)
			r := a.revision(t)

			txn := a.reserved(t)
			for _, p := range []struct {
				pgno int64
				fill byte
			}{{2, 0x52}, {5, 0x55}, {6, 0x56}} {
				if n, err := txn.WriteAt(wiringPage(p.fill), (p.pgno-1)*wiringPageSize); err != nil || n != wiringPageSize {
					t.Fatalf("WriteAt page %d = %d, %v", p.pgno, n, err)
				}
			}
			if _, err := txn.Commit(t.Context()); err != nil {
				t.Fatalf("Commit: %v", err)
			}
			a.assertPages(t, 0x41, 0x52, 0x43, 0x44, 0x55, 0x56)

			mvccSvc, err := q.registry.MVCCService(lockTenantA, lockTestDB)
			if err != nil {
				t.Fatalf("MVCCService: %v", err)
			}
			metaKey, err := sqlitevfs.MetaKey(wiringDB)
			if err != nil {
				t.Fatalf("MetaKey: %v", err)
			}
			storedBefore := sqliteStoredBytes(t, mvccSvc, wiringDB)
			usageBefore := q.acct.Usage(lockTenantA)

			// The rewritten page and the meta record fit; the 4-page image
			// the plan lists does not.
			q.ts.limit.Store(usageBefore + 2*wiringPageSize)
			req := &service.RestoreRevisionRequest{Revision: r, Keys: []string{string(metaKey)}, Force: true}
			if _, err := mvccSvc.RestoreToRevision(t.Context(), req); err != nil {
				t.Fatalf("restore of a database differing in 3 pages = %v, want admitted", err)
			}
			q.store(t, lockTenantA, lockHolderA).assertPages(t, 0x41, 0x42, 0x43, 0x44)

			storedAfter := sqliteStoredBytes(t, mvccSvc, wiringDB)
			if want := int64(-2 * wiringPageSize); storedAfter-storedBefore != want {
				t.Fatalf("restore changed the stored bytes by %d, want %d (two truncated pages)", storedAfter-storedBefore, want)
			}
			if got, want := q.acct.Usage(lockTenantA)-usageBefore, storedAfter-storedBefore; got != want {
				t.Fatalf("restore moved usage by %d, want the net stored delta %d", got, want)
			}

			// A later write within the limit is admitted.
			q.ts.limit.Store(q.acct.Usage(lockTenantA) + 2*wiringPageSize)
			b := q.store(t, lockTenantA, lockHolderA)
			b.commitPages(t, 0x61)
			b.assertPages(t, 0x61, 0x42, 0x43, 0x44)
		})
	}
}

// A database restored to a revision before it was created is removed, and
// the tenant's usage gives back every byte it stored.
func TestQuotaMVCCService_SQLiteRestoreBeforeCreationCreditsTheDatabase(t *testing.T) {
	for name, scene := range lockScenesWith {
		t.Run(name, func(t *testing.T) {
			q := newQuotaScene(t, scene)
			a := q.store(t, lockTenantA, lockHolderA)
			mvccSvc, err := q.registry.MVCCService(lockTenantA, lockTestDB)
			if err != nil {
				t.Fatalf("MVCCService: %v", err)
			}
			// A key outside the database gives the store a revision the
			// database postdates.
			if err := mvccSvc.Put(t.Context(), "other/k", []byte("v")); err != nil {
				t.Fatalf("Put: %v", err)
			}
			r := a.revision(t)
			a.commitPages(t, 0x41, 0x42, 0x43, 0x44)

			metaKey, err := sqlitevfs.MetaKey(wiringDB)
			if err != nil {
				t.Fatalf("MetaKey: %v", err)
			}
			storedBefore := sqliteStoredBytes(t, mvccSvc, wiringDB)
			if storedBefore == 0 {
				t.Fatal("the database stores no bytes before the restore")
			}
			usageBefore := q.acct.Usage(lockTenantA)

			req := &service.RestoreRevisionRequest{Revision: r, Keys: []string{string(metaKey)}, Force: true}
			if _, err := mvccSvc.RestoreToRevision(t.Context(), req); err != nil {
				t.Fatalf("restore to before the database existed = %v", err)
			}
			storedAfter := sqliteStoredBytes(t, mvccSvc, wiringDB)
			if storedAfter != 0 {
				t.Fatalf("the removed database still stores %d bytes", storedAfter)
			}
			if got, want := q.acct.Usage(lockTenantA)-usageBefore, storedAfter-storedBefore; got != want {
				t.Fatalf("removing the database moved usage by %d, want the net stored delta %d", got, want)
			}
		})
	}
}

// A database whose current metadata declares more pages than one restore may
// span is refused before pricing reads its pages: a forged page count does
// not make the quota wrapper walk billions of keys.
func TestQuotaMVCCService_SQLiteRestoreRefusesForgedCurrentPageCount(t *testing.T) {
	for name, scene := range lockScenesWith {
		t.Run(name, func(t *testing.T) {
			q := newQuotaScene(t, scene)
			a := q.store(t, lockTenantA, lockHolderA)
			a.commitPages(t, 0x41, 0x42, 0x43, 0x44)
			r := a.revision(t)
			metaKey, err := sqlitevfs.MetaKey(wiringDB)
			if err != nil {
				t.Fatalf("MetaKey: %v", err)
			}
			forged, err := (&sqlitevfs.Meta{FormatVersion: sqlitevfs.FormatVersion, PageSize: wiringPageSize, PageCount: 0xffffffff}).MarshalBinary()
			if err != nil {
				t.Fatalf("MarshalBinary: %v", err)
			}
			w := newRestoreStore(t, q.registry, lockTenantA)
			if _, err := w.backend.Commit(t.Context(), nil, map[string][]byte{string(metaKey): forged}, nil); err != nil {
				t.Fatalf("Commit forged meta: %v", err)
			}
			mvccSvc, err := q.registry.MVCCService(lockTenantA, lockTestDB)
			if err != nil {
				t.Fatalf("MVCCService: %v", err)
			}
			usageBefore := q.acct.Usage(lockTenantA)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			req := &service.RestoreRevisionRequest{Revision: r, Keys: []string{string(metaKey)}, Force: true}
			_, err = mvccSvc.RestoreToRevision(ctx, req)
			var tooLarge *service.RestoreScopeTooLargeError
			if !errors.As(err, &tooLarge) {
				t.Fatalf("restore of a database with a forged current page count = %v, want *service.RestoreScopeTooLargeError", err)
			}
			if got := q.acct.Usage(lockTenantA); got != usageBefore {
				t.Fatalf("a refused restore moved usage from %d to %d", usageBefore, got)
			}
		})
	}
}

// TestQuotaTransactionService_RangedDeleteCredits pins that a transactional
// ranged delete, the form every etcd delete-range takes, gives back the bytes
// of the keys it removed and no others, and that the caller sees prev_kv only
// when it asked for it.
func TestQuotaTransactionService_RangedDeleteCredits(t *testing.T) {
	for name, build := range lockScenes {
		t.Run(name, func(t *testing.T) {
			reg := build(t).registry
			txn, err := reg.TransactionService(lockTenantA, lockTestDB)
			if err != nil {
				t.Fatalf("TransactionService: %v", err)
			}
			acct, _ := newTestAccountant(t, nil)
			q := newQuotaTransactionService(txn, acct, lockTenantA, 1<<20)
			q.credit = true
			ctx := t.Context()
			for _, kv := range []struct {
				key  string
				size int
			}{{"rd/a", 10}, {"rd/b", 20}, {"rd/c", 40}, {"re/z", 7}} {
				put := []service.Op{{Type: service.OpPut, Key: []byte(kv.key), Value: make([]byte, kv.size)}}
				if _, err := q.Execute(ctx, nil, put, nil); err != nil {
					t.Fatalf("put %s: %v", kv.key, err)
				}
			}
			if got := acct.Usage(lockTenantA); got != 77 {
				t.Fatalf("usage after the puts = %d, want 77", got)
			}

			// [rd/a, rd/c) removes a and b: 30 bytes back, c and z kept.
			del := []service.Op{{Type: service.OpDelete, Key: []byte("rd/a"), RangeEnd: []byte("rd/c")}}
			resp, err := q.Execute(ctx, nil, del, nil)
			if err != nil {
				t.Fatalf("ranged delete: %v", err)
			}
			if len(resp.Responses) != 1 || resp.Responses[0].Deleted != 2 || resp.Responses[0].PrevKvs != nil {
				t.Fatalf("ranged delete answered %+v, want one answer, 2 deleted, no prev_kv the caller did not ask for", resp.Responses)
			}
			if del[0].PrevKV {
				t.Fatal("the wrapper set PrevKV on the caller's op")
			}
			if got := acct.Usage(lockTenantA); got != 47 {
				t.Fatalf("usage after the ranged delete = %d, want 47 (its 30 bytes credited)", got)
			}

			// Deleting the same range again removes nothing and credits
			// nothing.
			if _, err := q.Execute(ctx, nil, del, nil); err != nil {
				t.Fatalf("ranged delete again: %v", err)
			}
			if got := acct.Usage(lockTenantA); got != 47 {
				t.Fatalf("usage after deleting an empty range = %d, want 47", got)
			}

			// A caller asking for prev_kv gets it, and the delete is
			// credited once.
			asked := []service.Op{{Type: service.OpDelete, Key: []byte("rd/"), RangeEnd: []byte("rd0"), PrevKV: true}}
			resp, err = q.Execute(ctx, nil, asked, nil)
			if err != nil {
				t.Fatalf("ranged delete with prev_kv: %v", err)
			}
			if len(resp.Responses) != 1 || len(resp.Responses[0].PrevKvs) != 1 || string(resp.Responses[0].PrevKvs[0].Key) != "rd/c" {
				t.Fatalf("ranged delete with prev_kv answered %+v, want rd/c", resp.Responses)
			}
			if got := acct.Usage(lockTenantA); got != 7 {
				t.Fatalf("usage after the prev_kv delete = %d, want 7 (its 40 bytes credited once)", got)
			}
		})
	}
}

// An open-ended delete with no RangeEnd removes every key from Key on, as
// the namespace wrapper reads it: the quota wrapper credits every value it
// removed, not a get of its first key.
func TestQuotaTransactionService_OpenEndDeleteWithoutRangeEndCredits(t *testing.T) {
	for name, build := range lockScenes {
		t.Run(name, func(t *testing.T) {
			reg := build(t).registry
			txn, err := reg.TransactionService(lockTenantA, lockTestDB)
			if err != nil {
				t.Fatalf("TransactionService: %v", err)
			}
			acct, _ := newTestAccountant(t, nil)
			q := newQuotaTransactionService(txn, acct, lockTenantA, 1<<20)
			q.credit = true
			ctx := t.Context()
			for _, kv := range []struct {
				key  string
				size int
			}{{"oa", 5}, {"ob/a", 10}, {"ob/b", 20}, {"oc", 40}} {
				put := []service.Op{{Type: service.OpPut, Key: []byte(kv.key), Value: make([]byte, kv.size)}}
				if _, err := q.Execute(ctx, nil, put, nil); err != nil {
					t.Fatalf("put %s: %v", kv.key, err)
				}
			}
			del := []service.Op{{Type: service.OpDelete, Key: []byte("ob/a"), OpenEnd: true}}
			resp, err := q.Execute(ctx, nil, del, nil)
			if err != nil {
				t.Fatalf("open-ended delete: %v", err)
			}
			if len(resp.Responses) != 1 || resp.Responses[0].Deleted != 3 {
				t.Fatalf("open-ended delete answered %+v, want one answer, 3 deleted", resp.Responses)
			}
			if got := acct.Usage(lockTenantA); got != 5 {
				t.Fatalf("usage after the open-ended delete = %d, want 5 (its 70 bytes credited)", got)
			}
		})
	}
}

// TestRangedDeleteBytes pins which answers credit: the DeletedBytes of the
// ranged deletes of the branch that ran, never a single-key delete's (an
// empty, non-nil RangeEnd included), a put's or a read's, and nothing from a
// response of another shape. The credit needs no prev_kv, so a ranged delete
// whose removed values would pass the reply limit is credited all the same.
func TestRangedDeleteBytes(t *testing.T) {
	ops := []service.Op{
		{Type: service.OpDelete, Key: []byte("a"), RangeEnd: []byte("b")},
		{Type: service.OpDelete, Key: []byte("k"), RangeEnd: []byte("")},
		{Type: service.OpPut, Key: []byte("p"), Value: []byte("v")},
		{Type: service.OpRange, Key: []byte("a"), RangeEnd: []byte("z")},
		{Type: service.OpDelete, Key: []byte("c"), RangeEnd: []byte("d")},
	}
	resp := &service.TransactionResponse{Succeeded: true, Responses: []service.OpResponse{
		{Deleted: 3, DeletedBytes: 1 << 30},
		{Deleted: 1, DeletedBytes: 5},
		{DeletedBytes: 7},
		{DeletedBytes: 11},
		{Deleted: 1, DeletedBytes: 13},
	}}
	if got := rangedDeleteBytes(resp, ops); got != 1<<30+13 {
		t.Fatalf("rangedDeleteBytes = %d, want %d", got, 1<<30+13)
	}
	if got := rangedDeleteBytes(resp, ops[:2]); got != 0 {
		t.Fatalf("rangedDeleteBytes of a mismatched response = %d, want 0", got)
	}
	if got := rangedDeleteBytes(nil, ops); got != 0 {
		t.Fatalf("rangedDeleteBytes(nil) = %d, want 0", got)
	}
}
