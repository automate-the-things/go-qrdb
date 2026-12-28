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
	"sort"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// engineHome is a home engine's store: a memory store that answers a missing
// key as the engine does, lists every record with ScanAll, and can refuse
// its batches (batchErr, refuse).
type engineHome struct {
	*kvstoretest.GuardedMemoryStore
	batchErr error
	refuse   bool
}

func (h *engineHome) Get(ctx context.Context, key string) ([]byte, error) {
	if ok, err := h.Exists(ctx, key); err != nil || !ok {
		return nil, errors.Join(&service.KeyNotFoundError{Key: key}, err)
	}
	return h.GuardedMemoryStore.Get(ctx, key)
}

func (h *engineHome) ScanAll(ctx context.Context, prefix string, fn func(key string, value []byte) error) error {
	keys, err := h.List(ctx, prefix)
	if err != nil {
		return err
	}
	sort.Strings(keys)
	for _, k := range keys {
		v, err := h.Get(ctx, k)
		if err != nil {
			return err
		}
		if err := fn(k, v); err != nil {
			return err
		}
	}
	return nil
}

func (h *engineHome) PutAllIfAllUnchanged(ctx context.Context, g []kvstore.Guard, w []kvstore.KV) (bool, error) {
	if h.batchErr != nil || h.refuse {
		return false, h.batchErr
	}
	return h.GuardedMemoryStore.PutAllIfAllUnchanged(ctx, g, w)
}

// oneHome opens one store (or fails with err) and counts the opens and
// releases of it.
type oneHome struct {
	store           tenant.HomeKVStore
	err             error
	opens, releases int
}

func (o *oneHome) OpenHome(context.Context, *seal.TenantBarrier) (tenant.HomeKVStore, func(), error) {
	if o.err != nil {
		return nil, nil, o.err
	}
	o.opens++
	return o.store, func() { o.releases++ }, nil
}

// newTestHomeKV returns a tenantHomeKV over a barrier holding "log/1" and a
// home holding "__sys:databases/sales", with both doubles.
func newTestHomeKV(t *testing.T) (*tenantHomeKV, *mapHomeKV, *engineHome, *oneHome) {
	t.Helper()
	barrier := &mapHomeKV{m: map[string][]byte{"log/1": []byte("b")}}
	home := &engineHome{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore()}
	if err := home.Put(context.Background(), "__sys:databases/sales", []byte("h")); err != nil {
		t.Fatal(err)
	}
	open := &oneHome{store: home}
	t.Cleanup(func() {
		if open.opens != open.releases {
			t.Errorf("home opened %d times, released %d", open.opens, open.releases)
		}
	})
	return &tenantHomeKV{homeKV: barrier, open: open}, barrier, home, open
}

// Each record is read and written in the store that owns it: the home engine
// beneath the home keyspace, the barrier everywhere else.
func TestTenantHomeKV_RoutesEachRecordToItsStore(t *testing.T) {
	ctx := context.Background()
	kv, barrier, home, _ := newTestHomeKV(t)

	for key, want := range map[string]string{"log/1": "b", homeKeyspace + "__sys:databases/sales": "h"} {
		if v, err := kv.Get(ctx, key); err != nil || string(v) != want {
			t.Errorf("Get(%s) = %q, %v; want %q", key, v, err, want)
		}
		if ok, err := kv.Exists(ctx, key); err != nil || !ok {
			t.Errorf("Exists(%s) = %v, %v; want true", key, ok, err)
		}
	}
	for _, key := range []string{"none", homeKeyspace + "none"} {
		if _, err := kv.Get(ctx, key); !errors.Is(err, seal.ErrSecretNotFound) {
			t.Errorf("Get(%s) = %v; want ErrSecretNotFound", key, err)
		}
		if ok, err := kv.Exists(ctx, key); err != nil || ok {
			t.Errorf("Exists(%s) = %v, %v; want false", key, ok, err)
		}
	}

	if err := errors.Join(kv.Put(ctx, "log/2", []byte("b2")), kv.Put(ctx, homeKeyspace+"user/1", []byte("h2"))); err != nil {
		t.Fatal(err)
	}
	if string(barrier.m["log/2"]) != "b2" || len(barrier.m) != 2 {
		t.Errorf("barrier holds %v; want log/1 and log/2 only", barrier.m)
	}
	if v, err := home.Get(ctx, "user/1"); err != nil || string(v) != "h2" {
		t.Errorf("home user/1 = %q, %v; want h2", v, err)
	}

	if err := errors.Join(kv.Delete(ctx, "log/2"), kv.Delete(ctx, homeKeyspace+"user/1")); err != nil {
		t.Fatal(err)
	}
	if _, ok := barrier.m["log/2"]; ok {
		t.Error("Delete left the barrier's record")
	}
	if ok, err := home.Exists(ctx, "user/1"); err != nil || ok {
		t.Errorf("home still holds user/1 (%v, %v)", ok, err)
	}
}

// A listing covers both stores for a prefix that reaches both, and opens the
// home only for a prefix that reaches it.
func TestTenantHomeKV_ListCoversBothStores(t *testing.T) {
	ctx := context.Background()
	kv, _, _, open := newTestHomeKV(t)
	const homeKey = homeKeyspace + "__sys:databases/sales"
	for prefix, want := range map[string]string{
		"":                      "log/1 " + homeKey,
		"__h":                   homeKey,
		homeKeyspace:            homeKey,
		homeKeyspace + "__sys:": homeKey,
		homeKeyspace + "user/":  "",
		"log/":                  "log/1",
	} {
		before := open.opens
		keys, err := kv.List(ctx, prefix)
		if got := strings.Join(keys, " "); err != nil || got != want {
			t.Errorf("List(%q) = %q, %v; want %q", prefix, got, err, want)
		}
		if opened := open.opens > before; opened != (prefix != "log/") {
			t.Errorf("List(%q) opened the home: %v", prefix, opened)
		}
		var scanned []string
		if err := kv.ScanStored(ctx, prefix, func(key string, _ []byte) error {
			scanned = append(scanned, key)
			return nil
		}); err != nil || strings.Join(scanned, " ") != want {
			t.Errorf("ScanStored(%q) = %q, %v; want %q", prefix, scanned, err, want)
		}
	}
}

// The storage a backup reads carries the home's internal records, and its
// pinned snapshot keeps their values after the stores change.
func TestTenantHomeKV_SnapshotPinsBothStores(t *testing.T) {
	kv, _, _, _ := newTestHomeKV(t)
	h := newHomeStorage("acme", kv)
	snap, err := h.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = snap.Close() }()
	want := map[string]string{"log/1": "b", homeKeyspace + "__sys:databases/sales": "h"}
	for key := range want {
		if err := h.Set([]byte(key), []byte("later")); err != nil {
			t.Fatal(err)
		}
	}
	it := snap.NewIterator(&storage.IteratorOptions{})
	defer func() { _ = it.Close() }()
	got := map[string]string{}
	for ok := it.SeekToFirst(); ok && it.Valid(); ok = it.Next() {
		got[string(it.Key())] = string(it.Value())
	}
	if err := it.Error(); err != nil {
		t.Fatal(err)
	}
	if len(got) != len(want) {
		t.Fatalf("snapshot = %v; want %v", got, want)
	}
	for key, v := range want {
		if got[key] != v {
			t.Errorf("snapshot %s = %q; want %q", key, got[key], v)
		}
	}
}

func TestTenantHomeKV_DecryptRefusesARecordOfUnknownOrigin(t *testing.T) {
	kv, _, _, _ := newTestHomeKV(t)
	for _, stored := range [][]byte{nil, {}, {storedByHome + 1, 'x'}} {
		if v, err := kv.Decrypt(stored); !errors.Is(err, errHomeRecordUntagged) || v != nil {
			t.Errorf("Decrypt(%v) = %v, %v; want errHomeRecordUntagged", stored, v, err)
		}
	}
}

// A home that cannot be opened, or cannot list all it holds, fails every
// operation that reaches it: a unit without its records is never returned.
func TestTenantHomeKV_UnreadableHomeFailsTheOperation(t *testing.T) {
	ctx := context.Background()
	const key = homeKeyspace + "user/1"
	listing := map[string]func(*tenantHomeKV) error{
		"List": func(kv *tenantHomeKV) error { _, err := kv.List(ctx, ""); return err },
		"ScanStored": func(kv *tenantHomeKV) error {
			return kv.ScanStored(ctx, "", func(string, []byte) error { return nil })
		},
		"Snapshot": func(kv *tenantHomeKV) error { _, err := newHomeStorage("acme", kv).Snapshot(); return err },
	}
	keyed := map[string]func(*tenantHomeKV) error{
		"Get":    func(kv *tenantHomeKV) error { _, err := kv.Get(ctx, key); return err },
		"Exists": func(kv *tenantHomeKV) error { _, err := kv.Exists(ctx, key); return err },
		"Put":    func(kv *tenantHomeKV) error { return kv.Put(ctx, key, []byte("v")) },
		"Delete": func(kv *tenantHomeKV) error { return kv.Delete(ctx, key) },
		"batch": func(kv *tenantHomeKV) error {
			_, err := kv.PutAllIfAllUnchanged(ctx, nil, []kvstore.KV{{Key: key, Value: []byte("v")}})
			return err
		},
	}
	check := func(name string, ops map[string]func(*tenantHomeKV) error, set func(*oneHome), want error) {
		for op, run := range ops {
			kv, _, _, open := newTestHomeKV(t)
			set(open)
			if err := run(kv); !errors.Is(err, want) {
				t.Errorf("%s: %s = %v; want %v", name, op, err, want)
			}
		}
	}
	sealed := func(o *oneHome) { o.err = seal.ErrSealed }
	check("sealed", listing, sealed, seal.ErrSealed)
	check("sealed", keyed, sealed, seal.ErrSealed)
	none := func(o *oneHome) { o.store = nil }
	check("no store", listing, none, tenant.ErrHomeStoreUnguarded)
	check("no store", keyed, none, tenant.ErrHomeStoreUnguarded)
	check("no ScanAll", listing, func(o *oneHome) { o.store = kvstoretest.NewGuardedMemoryStore() }, errHomeNotListable)
}

func TestTenantHomeKV_FailingBarrierSurfacesItsError(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("barrier down")
	kv, barrier, home, _ := newTestHomeKV(t)
	kv.homeKV = &failingHomeKV{mapHomeKV: *barrier, listErr: boom, getErr: boom}
	if _, err := kv.List(ctx, ""); !errors.Is(err, boom) {
		t.Errorf("List = %v; want %v", err, boom)
	}
	if err := kv.ScanStored(ctx, "", func(string, []byte) error { return nil }); !errors.Is(err, boom) {
		t.Errorf("ScanStored = %v; want %v", err, boom)
	}
	// Without the barrier's present value the batch could not be undone.
	ok, err := kv.PutAllIfAllUnchanged(ctx, nil, []kvstore.KV{{Key: "log/1", Value: []byte("n")}, {Key: homeKeyspace + "user/1", Value: []byte("n")}})
	if ok || !errors.Is(err, boom) {
		t.Errorf("batch = %v, %v; want %v", ok, err, boom)
	}
	if found, err := home.Exists(ctx, "user/1"); err != nil || found {
		t.Errorf("the refused batch wrote the home (%v, %v)", found, err)
	}
}

func TestTenantHomeKV_BatchWritesBothStores(t *testing.T) {
	ctx := context.Background()
	kv, barrier, home, _ := newTestHomeKV(t)
	ok, err := kv.PutAllIfAllUnchanged(ctx, nil, []kvstore.KV{
		{Key: "log/1", Delete: true},
		{Key: "log/2", Value: []byte("b2")},
		{Key: homeKeyspace + "__sys:databases/sales", Delete: true},
		{Key: homeKeyspace + "user/1", Value: []byte("h2")},
	})
	if err != nil || !ok {
		t.Fatalf("batch = %v, %v", ok, err)
	}
	if len(barrier.m) != 1 || string(barrier.m["log/2"]) != "b2" {
		t.Errorf("barrier = %v; want log/2 only", barrier.m)
	}
	if keys, err := home.List(ctx, ""); err != nil || strings.Join(keys, " ") != "user/1" {
		t.Errorf("home = %v, %v; want user/1 only", keys, err)
	}
}

// When the home does not take its part, the batch reports it and the
// barrier's records are as they were: changed, deleted and new ones alike.
func TestTenantHomeKV_RefusedHomeBatchUndoesTheBarriers(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("home down")
	for name, tc := range map[string]struct {
		set  func(*engineHome, *oneHome)
		want error
	}{
		"error":   {func(h *engineHome, _ *oneHome) { h.batchErr = boom }, boom},
		"refusal": {func(h *engineHome, _ *oneHome) { h.refuse = true }, nil},
		"sealed":  {func(_ *engineHome, o *oneHome) { o.err = seal.ErrSealed }, seal.ErrSealed},
	} {
		t.Run(name, func(t *testing.T) {
			kv, barrier, home, open := newTestHomeKV(t)
			barrier.m["log/0"] = []byte("a")
			tc.set(home, open)
			ok, err := kv.PutAllIfAllUnchanged(ctx, nil, []kvstore.KV{
				{Key: "log/0", Delete: true},
				{Key: "log/1", Value: []byte("changed")},
				{Key: "log/2", Value: []byte("new")},
				{Key: homeKeyspace + "user/1", Value: []byte("h")},
			})
			if ok || !errors.Is(err, tc.want) {
				t.Fatalf("batch = %v, %v; want refused with %v", ok, err, tc.want)
			}
			if barrier.commits != 2 {
				t.Errorf("barrier committed %d batches; want the write and its undo", barrier.commits)
			}
			if len(barrier.m) != 2 || string(barrier.m["log/0"]) != "a" || string(barrier.m["log/1"]) != "b" {
				t.Errorf("barrier = %q; want log/0=a and log/1=b", barrier.m)
			}
		})
	}
}

// undoRefusingKV refuses every barrier batch after its first.
type undoRefusingKV struct{ *mapHomeKV }

func (k undoRefusingKV) PutAllIfAllUnchanged(ctx context.Context, g []kvstore.Guard, w []kvstore.KV) (bool, error) {
	k.refuse = k.commits > 0
	return k.mapHomeKV.PutAllIfAllUnchanged(ctx, g, w)
}

func TestTenantHomeKV_FailedUndoIsReported(t *testing.T) {
	boom := errors.New("home down")
	kv, barrier, home, _ := newTestHomeKV(t)
	kv.homeKV = undoRefusingKV{barrier}
	home.batchErr = boom
	ok, err := kv.PutAllIfAllUnchanged(context.Background(), nil, []kvstore.KV{
		{Key: "log/1", Value: []byte("changed")},
		{Key: homeKeyspace + "user/1", Value: []byte("h")},
	})
	if ok || !errors.Is(err, boom) || !errors.Is(err, ErrHomeBatchConflict) {
		t.Fatalf("batch = %v, %v; want both the home's error and the failed undo", ok, err)
	}
}

// A guard names a record of one store only, so a guarded batch is refused
// before either store is written.
func TestTenantHomeKV_RefusesAGuardedBatch(t *testing.T) {
	kv, barrier, _, open := newTestHomeKV(t)
	ok, err := kv.PutAllIfAllUnchanged(context.Background(), []kvstore.Guard{{Key: "log/1"}},
		[]kvstore.KV{{Key: "log/2", Value: []byte("n")}, {Key: homeKeyspace + "user/1", Value: []byte("n")}})
	if ok || !errors.Is(err, ErrHomeBatchConflict) {
		t.Fatalf("guarded batch = %v, %v; want ErrHomeBatchConflict", ok, err)
	}
	if barrier.commits != 0 || open.opens != 0 {
		t.Errorf("the refused batch reached a store: %d commits, %d opens", barrier.commits, open.opens)
	}
}

// A barrier that refuses its part stops the batch before the home's.
func TestTenantHomeKV_RefusedBarrierBatchLeavesTheHome(t *testing.T) {
	kv, barrier, _, open := newTestHomeKV(t)
	barrier.refuse = true
	ok, err := kv.PutAllIfAllUnchanged(context.Background(), nil,
		[]kvstore.KV{{Key: "log/2", Value: []byte("n")}, {Key: homeKeyspace + "user/1", Value: []byte("n")}})
	if ok || err != nil {
		t.Fatalf("batch = %v, %v; want refused without an error", ok, err)
	}
	if open.opens != 0 {
		t.Error("the home was written after the barrier refused")
	}
}

// retiringHomes is a test opener that also retires homes, recording whether
// the tenant's barrier was still registered then.
type retiringHomes struct {
	*testLocalHomes
	reg     *seal.BarrierRegistry
	err     error
	retired []string
	live    bool
}

func (r *retiringHomes) RetireTenantHome(_ context.Context, tenantID string) error {
	_, err := r.reg.GetTenant(tenantID)
	r.live = err == nil
	r.retired = append(r.retired, tenantID)
	return r.err
}

// Discarding a tenant a restore created retires its home while the barrier
// is still registered; a retirement that fails is reported, and the rest of
// the tenant goes all the same.
func TestStandaloneTenantHooks_DiscardRetiresTheHome(t *testing.T) {
	ctx := context.Background()
	for name, want := range map[string]error{"retired": nil, "failed": errors.New("disk down")} {
		t.Run(name, func(t *testing.T) {
			reg := newVolumePooledRegistry(t)
			hosts := NewTenantHostRegistry(reg, &lookupDataRootSource{registry: reg}, volTestLogger())
			t.Cleanup(func() { _ = hosts.CloseAll() })
			homes := &retiringHomes{testLocalHomes: newTestLocalHomes(), reg: reg, err: want}
			hosts.SetLocalHomeHolder(homes)
			hooks := StandaloneTenantHooks(reg, hosts)
			if err := hooks.Create(ctx, acmeUnit(true)); err != nil {
				t.Fatalf("Create: %v", err)
			}
			tb, err := reg.GetTenant("acme")
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := hosts.tenantHome(tb).(*tenantHomeKV); !ok {
				t.Error("the unit's home does not carry the home engine's records")
			}
			if err := hooks.Discard(ctx, "acme"); !errors.Is(err, want) {
				t.Fatalf("Discard = %v; want %v", err, want)
			}
			if len(homes.retired) != 1 || homes.retired[0] != "acme" || !homes.live {
				t.Errorf("retired %v with the barrier registered = %v; want acme, true", homes.retired, homes.live)
			}
			if _, err := reg.GetTenant("acme"); err == nil {
				t.Error("the discarded tenant's barrier is still registered")
			}
		})
	}
}
