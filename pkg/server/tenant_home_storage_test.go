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
	"io"
	"log/slog"
	"sort"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// mapHomeKV is a barrier double: a map with the barrier's not-found error
// and its atomic multi-write.
type mapHomeKV struct {
	m       map[string][]byte
	refuse  bool
	commits int
}

func (k *mapHomeKV) Get(_ context.Context, key string) ([]byte, error) {
	v, ok := k.m[key]
	if !ok {
		return nil, seal.ErrSecretNotFound
	}
	return v, nil
}
func (k *mapHomeKV) Put(_ context.Context, key string, v []byte) error { k.m[key] = v; return nil }
func (k *mapHomeKV) Delete(_ context.Context, key string) error {
	if _, ok := k.m[key]; !ok {
		return seal.ErrSecretNotFound
	}
	delete(k.m, key)
	return nil
}
func (k *mapHomeKV) Exists(_ context.Context, key string) (bool, error) {
	_, ok := k.m[key]
	return ok, nil
}
func (k *mapHomeKV) List(_ context.Context, prefix string) ([]string, error) {
	keys := make([]string, 0, len(k.m))
	for key := range k.m {
		if strings.HasPrefix(key, prefix) {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	return keys, nil
}
func (k *mapHomeKV) PutAllIfAllUnchanged(_ context.Context, _ []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if k.refuse {
		return false, nil
	}
	k.commits++
	for _, w := range writes {
		if w.Delete {
			delete(k.m, w.Key)
			continue
		}
		k.m[w.Key] = w.Value
	}
	return true, nil
}

// ScanStored reads the map in key order; the map stores plaintext, so
// Decrypt returns what it is given.
func (k *mapHomeKV) ScanStored(_ context.Context, prefix string, fn func(key string, stored []byte) error) error {
	keys := make([]string, 0, len(k.m))
	for key := range k.m {
		if strings.HasPrefix(key, prefix) {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	for _, key := range keys {
		if err := fn(key, k.m[key]); err != nil {
			return err
		}
	}
	return nil
}

func (k *mapHomeKV) Decrypt(stored []byte) ([]byte, error) { return stored, nil }

func TestHomeStorage_ViewSkipsBarrierKeysAndBatchCommitsOnce(t *testing.T) {
	kv := &mapHomeKV{m: map[string][]byte{"tenant/acme/root-key": []byte("wrapped"), "users/a": []byte("1")}}
	h := newHomeStorage("acme", kv)

	if v, err := h.Get([]byte("missing")); err != nil || v != nil {
		t.Fatalf("Get(missing) = %q, %v; want nil, nil", v, err)
	}
	b := h.Batch()
	if err := b.Set([]byte("users/b"), []byte("2")); err != nil {
		t.Fatal(err)
	}
	if err := b.Set([]byte("users/c"), []byte("3")); err != nil {
		t.Fatal(err)
	}
	if _, ok := kv.m["users/b"]; ok {
		t.Fatal("a staged write reached the barrier before Commit")
	}
	if err := b.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if kv.commits != 1 {
		t.Fatalf("commits = %d; want one atomic write", kv.commits)
	}

	snap, err := h.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = snap.Close() }()
	it := snap.NewIterator(&storage.IteratorOptions{})
	var keys []string
	for ok := it.SeekToFirst(); ok && it.Valid(); ok = it.Next() {
		keys = append(keys, string(it.Key()))
	}
	_ = it.Close()
	if strings.Join(keys, ",") != "users/a,users/b,users/c" {
		t.Fatalf("view keys = %v; want the data keys only, never the barrier's root key", keys)
	}
	if got, _ := h.List([]byte("users/")); len(got) != 3 {
		t.Fatalf("List(users/) = %d keys; want 3", len(got))
	}
	if err := h.DeleteRange([]byte("users/b"), nil); err != nil {
		t.Fatal(err)
	}
	if _, ok := kv.m["tenant/acme/root-key"]; !ok {
		t.Fatal("DeleteRange removed the barrier's root key")
	}
	if len(kv.m) != 2 {
		t.Fatalf("after DeleteRange %d keys; want users/a and the root key", len(kv.m))
	}
}

func TestHomeStorage_RefusedBatchReportsConflictAndRollbackDrops(t *testing.T) {
	kv := &mapHomeKV{m: map[string][]byte{}, refuse: true}
	h := newHomeStorage("acme", kv)
	b := h.Batch()
	_ = b.Set([]byte("k"), []byte("v"))
	if err := b.Commit(); !errors.Is(err, errHomeBatchConflict) {
		t.Fatalf("Commit = %v; want errHomeBatchConflict", err)
	}
	kv.refuse = false
	_ = b.Rollback()
	if err := b.Commit(); err != nil || len(kv.m) != 0 {
		t.Fatalf("Commit after Rollback = %v, %d keys; want nothing written", err, len(kv.m))
	}
}

// failingHomeKV is a mapHomeKV whose listing, reads or deletes fail.
type failingHomeKV struct {
	mapHomeKV
	listErr, getErr, delErr, putAllErr, decErr error
}

func (k *failingHomeKV) ScanStored(ctx context.Context, prefix string, fn func(key string, stored []byte) error) error {
	if k.listErr != nil {
		return k.listErr
	}
	return k.mapHomeKV.ScanStored(ctx, prefix, fn)
}

func (k *failingHomeKV) Decrypt(stored []byte) ([]byte, error) {
	if k.decErr != nil {
		return nil, k.decErr
	}
	return k.mapHomeKV.Decrypt(stored)
}

func (k *failingHomeKV) List(ctx context.Context, prefix string) ([]string, error) {
	if k.listErr != nil {
		return nil, k.listErr
	}
	return k.mapHomeKV.List(ctx, prefix)
}

func (k *failingHomeKV) Get(ctx context.Context, key string) ([]byte, error) {
	if k.getErr != nil {
		return nil, k.getErr
	}
	return k.mapHomeKV.Get(ctx, key)
}

func (k *failingHomeKV) Delete(ctx context.Context, key string) error {
	if k.delErr != nil {
		return k.delErr
	}
	return k.mapHomeKV.Delete(ctx, key)
}

func (k *failingHomeKV) PutAllIfAllUnchanged(ctx context.Context, g []kvstore.Guard, w []kvstore.KV) (bool, error) {
	if k.putAllErr != nil {
		return false, k.putAllErr
	}
	return k.mapHomeKV.PutAllIfAllUnchanged(ctx, g, w)
}

func TestHomeStorage_ReadsIteratesAndDeletesTheLogicalView(t *testing.T) {
	kv := &mapHomeKV{m: map[string][]byte{
		"tenant/acme/root-key": []byte("wrapped"),
		"users/a":              []byte("1"),
		"users/b":              []byte("2"),
		"users/c":              []byte("3"),
		"zz":                   []byte("4"),
	}}
	h := newHomeStorage("acme", kv)
	defer func() { _ = h.Close() }()

	if ok, err := h.Exists([]byte("users/a")); !ok || err != nil {
		t.Fatalf("Exists(users/a) = %v, %v", ok, err)
	}
	it := h.NewIterator(&storage.IteratorOptions{LowerBound: []byte("users/"), UpperBound: storage.PrefixEnd([]byte("users/"))})
	var keys []string
	for ok := it.SeekToFirst(); ok && it.Valid(); ok = it.Next() {
		keys = append(keys, string(it.Key()))
	}
	_ = it.Close()
	if len(keys) != 3 || keys[0] != "users/a" {
		t.Fatalf("iterated keys = %v", keys)
	}

	if err := h.Delete([]byte("missing")); err != nil {
		t.Fatalf("Delete(missing) = %v; want nil", err)
	}
	if err := h.DeleteRange([]byte("b"), []byte("a")); err == nil {
		t.Fatal("DeleteRange accepted an inverted range")
	}
	if err := h.DeleteRange([]byte("users/a"), []byte("users/b")); err != nil {
		t.Fatalf("DeleteRange: %v", err)
	}
	if _, ok := kv.m["users/a"]; ok {
		t.Fatal("DeleteRange left users/a")
	}

	b := h.Batch()
	if v, err := b.Get([]byte("users/b")); err != nil || string(v) != "2" {
		t.Fatalf("batch Get = %q, %v", v, err)
	}
	bit := b.NewIterator(nil)
	if !bit.SeekToFirst() {
		t.Fatal("batch iterator saw nothing")
	}
	_ = bit.Close()
	if err := b.Delete([]byte("zz")); err != nil {
		t.Fatal(err)
	}
	if err := b.DeleteRange([]byte("users/"), storage.PrefixEnd([]byte("users/"))); err != nil {
		t.Fatal(err)
	}
	if err := b.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if len(kv.m) != 1 {
		t.Fatalf("after the batch the store holds %v; want only the barrier key", kv.m)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
}

// TestHomeStorage_KeepsTheBarriersOwnRecordsOutOfReach shows a caller of the
// view, such as a restore of a crafted backup, can neither read nor replace
// the tenant's wrapped root key.
func TestHomeStorage_KeepsTheBarriersOwnRecordsOutOfReach(t *testing.T) {
	root := []byte("tenant/acme/root-key")
	kv := &mapHomeKV{m: map[string][]byte{string(root): []byte("wrapped"), "users/a": []byte("1")}}
	h := newHomeStorage("acme", kv)
	b := h.Batch()

	for name, r := range map[string]storage.Reader{"store": h, "batch": b} {
		if v, err := r.Get(root); v != nil || err != nil {
			t.Errorf("%s Get(root key) = %q, %v; want absent", name, v, err)
		}
	}
	if ok, err := h.Exists(root); ok || err != nil {
		t.Errorf("Exists(root key) = %v, %v; want absent", ok, err)
	}
	for name, err := range map[string]error{
		"Set":          h.Set(root, []byte("x")),
		"Delete":       h.Delete(root),
		"batch Set":    b.Set(root, []byte("x")),
		"batch Delete": b.Delete(root),
	} {
		if !errors.Is(err, errHomeReservedKey) {
			t.Errorf("%s(root key) = %v; want errHomeReservedKey", name, err)
		}
	}
	if err := b.DeleteRange([]byte("a"), nil); err != nil {
		t.Fatal(err)
	}
	if err := b.Commit(); err != nil {
		t.Fatal(err)
	}
	if len(kv.m) != 1 || string(kv.m[string(root)]) != "wrapped" {
		t.Fatalf("store = %q; want the untouched root key only", kv.m)
	}
}

func TestHomeStorage_RefusesAnEmptyKey(t *testing.T) {
	h := newHomeStorage("acme", &mapHomeKV{m: map[string][]byte{}})
	b := h.Batch()
	_, getErr := h.Get(nil)
	_, existsErr := h.Exists(nil)
	for name, err := range map[string]error{
		"Get": getErr, "Exists": existsErr, "Set": h.Set(nil, nil), "Delete": h.Delete(nil),
		"batch Set": b.Set(nil, nil), "batch Delete": b.Delete(nil),
		"batch DeleteRange": b.DeleteRange(nil, nil),
	} {
		if !errors.Is(err, storage.ErrEmptyKey) {
			t.Errorf("%s = %v; want ErrEmptyKey", name, err)
		}
	}
}

// TestHomeStorage_BatchReadsItsOwnWritesAndTheLastOneWins holds homeBatch to
// the storage.Batch contract: reads see the staged operations, and operations
// on one key take effect in the order they were staged.
func TestHomeStorage_BatchReadsItsOwnWritesAndTheLastOneWins(t *testing.T) {
	kv := &mapHomeKV{m: map[string][]byte{"a": []byte("1"), "b": []byte("2"), "r/1": []byte("3")}}
	b := newHomeStorage("acme", kv).Batch()
	for _, err := range []error{
		b.Delete([]byte("a")),
		b.Set([]byte("b"), []byte("old")), b.Set([]byte("b"), []byte("new")),
		b.Set([]byte("c"), []byte("x")), b.Delete([]byte("c")),
		b.Set([]byte("r/2"), []byte("x")), b.DeleteRange([]byte("r/"), []byte("r0")),
		b.Set([]byte("r/3"), nil),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	for key, want := range map[string][]byte{"a": nil, "b": []byte("new"), "c": nil, "r/1": nil, "r/2": nil, "r/3": {}} {
		got, err := b.Get([]byte(key))
		if err != nil || (got == nil) != (want == nil) || string(got) != string(want) {
			t.Errorf("batch Get(%s) = %#v, %v; want %#v", key, got, err, want)
		}
	}
	it := b.NewIterator(nil)
	var seen []string
	for ok := it.SeekToFirst(); ok && it.Valid(); ok = it.Next() {
		seen = append(seen, string(it.Key())+"="+string(it.Value()))
	}
	if err := errors.Join(it.Error(), it.Close()); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(seen, ","); got != "b=new,r/3=" {
		t.Errorf("batch iterates %s; want b=new,r/3=", got)
	}
	if len(kv.m) != 3 {
		t.Fatalf("the store changed before Commit: %q", kv.m)
	}
	if err := b.Commit(); err != nil {
		t.Fatal(err)
	}
	if len(kv.m) != 2 || string(kv.m["b"]) != "new" || kv.m["r/3"] == nil {
		t.Fatalf("store after Commit = %q; want b=new and an empty r/3", kv.m)
	}
}

func TestHomeStorage_ReadErrorsReachTheCaller(t *testing.T) {
	boom := errors.New("barrier down")
	base := func() mapHomeKV { return mapHomeKV{m: map[string][]byte{"users/a": []byte("1")}} }
	lo, hi := []byte("a"), []byte("z")

	list := newHomeStorage("acme", &failingHomeKV{mapHomeKV: base(), listErr: boom})
	get := newHomeStorage("acme", &failingHomeKV{mapHomeKV: base(), getErr: boom})
	_, listErr := list.List(nil)
	_, snapErr := list.Snapshot()
	_, getErr := get.Get([]byte("users/a"))
	for name, err := range map[string]error{
		"List": listErr, "Snapshot": snapErr, "Get": getErr,
		"DeleteRange":       list.DeleteRange(lo, hi),
		"batch DeleteRange": list.Batch().DeleteRange(lo, hi),
	} {
		if !errors.Is(err, boom) {
			t.Errorf("%s = %v; want the barrier's error", name, err)
		}
	}
	for name, it := range map[string]storage.Iterator{
		"listing": list.NewIterator(nil), "value": get.NewIterator(nil), "batch": get.Batch().NewIterator(nil),
	} {
		if it.SeekToFirst() || it.SeekToLast() || it.Seek(lo) || it.Next() || it.Prev() || it.Valid() ||
			it.Key() != nil || it.Value() != nil || !errors.Is(it.Error(), boom) || it.Close() != nil {
			t.Errorf("%s: the iterator is not an empty one that holds the error", name)
		}
	}
}

func TestHomeStorage_WriteErrorsReachTheCallerAndKeepTheBatch(t *testing.T) {
	boom := errors.New("barrier down")
	kv := &failingHomeKV{mapHomeKV: mapHomeKV{m: map[string][]byte{"users/a": []byte("1")}}, delErr: boom, putAllErr: boom}
	h := newHomeStorage("acme", kv)
	if err := h.DeleteRange([]byte("a"), []byte("z")); !errors.Is(err, boom) {
		t.Errorf("DeleteRange = %v; want the barrier's error", err)
	}
	b := h.Batch()
	if err := b.Set([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := b.Commit(); !errors.Is(err, boom) {
		t.Fatalf("Commit = %v; want the barrier's error", err)
	}
	kv.putAllErr = nil
	if err := b.Commit(); err != nil || string(kv.m["k"]) != "v" {
		t.Fatalf("second Commit = %v, k = %q; want the staged write", err, kv.m["k"])
	}
}

func TestHomeStorage_SnapshotIsPinnedAndDecryptsOnFirstRead(t *testing.T) {
	boom := errors.New("bad record")
	kv := &failingHomeKV{mapHomeKV: mapHomeKV{m: map[string][]byte{"a": []byte("1"), "gone": nil}}, decErr: boom}
	h := newHomeStorage("acme", kv)

	bad, err := h.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot decrypted under the fence: %v", err)
	}
	if _, err := bad.Get([]byte("a")); !errors.Is(err, boom) {
		t.Errorf("Get = %v; want the decryption error", err)
	}
	if it := bad.NewIterator(nil); !errors.Is(it.Error(), boom) {
		t.Errorf("iterator error = %v; want the decryption error", it.Error())
	}
	if err := bad.Close(); err != nil {
		t.Fatal(err)
	}

	kv.decErr = nil
	snap, err := h.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if err := h.Set([]byte("a"), []byte("later")); err != nil {
		t.Fatal(err)
	}
	if v, err := snap.Get([]byte("a")); err != nil || string(v) != "1" {
		t.Errorf("pinned a = %q, %v; want the value at the pin", v, err)
	}
	// A record deleted while the scan ran reads as nil and is no key.
	if v, err := snap.Get([]byte("gone")); err != nil || v != nil {
		t.Errorf("gone = %#v, %v; want absent", v, err)
	}
	if err := snap.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := snap.Get([]byte("a")); !errors.Is(err, storage.ErrStorageClosed) {
		t.Errorf("Get after Close = %v; want ErrStorageClosed", err)
	}
	unread, err := h.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if err := unread.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := unread.Get([]byte("a")); !errors.Is(err, storage.ErrStorageClosed) {
		t.Errorf("first Get after Close = %v; want ErrStorageClosed", err)
	}
}

// TestHomeStorage_RoundTripsThroughARealBarrier runs the batch and both reads
// over a TenantBarrier: a committed value, an empty one included, reads back
// decrypted, and the pinned copy holds ciphertext.
func TestHomeStorage_RoundTripsThroughARealBarrier(t *testing.T) {
	ctx := context.Background()
	strategy, err := seal.NewSoftwareStrategy(ctx, []byte("home-storage-pass"))
	if err != nil {
		t.Fatal(err)
	}
	tb, err := seal.NewTenantBarrier("acme", slog.New(slog.NewTextHandler(io.Discard, nil)), seal.NewMemoryBackend(), seal.BarrierConfig{}, strategy)
	if err != nil {
		t.Fatal(err)
	}
	if err := tb.Initialize(ctx, seal.Credentials{}); err != nil {
		t.Fatal(err)
	}
	h := newHomeStorage("acme", tb)
	b := h.Batch()
	if err := errors.Join(b.Set([]byte("a"), []byte("plain")), b.Set([]byte("empty"), nil), b.Commit()); err != nil {
		t.Fatal(err)
	}
	snap, err := h.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = snap.Close() }()
	pinned, ok := snap.(*pinnedSnapshot)
	if !ok {
		t.Fatalf("Snapshot returned %T", snap)
	}
	if v, err := pinned.sealed.Get([]byte("a")); err != nil || len(v) == 0 || strings.Contains(string(v), "plain") {
		t.Errorf("pinned record = %q, %v; want ciphertext", v, err)
	}
	for name, r := range map[string]storage.Reader{"store": h, "snapshot": snap} {
		if v, err := r.Get([]byte("a")); err != nil || string(v) != "plain" {
			t.Errorf("%s a = %q, %v; want plain", name, v, err)
		}
		if v, err := r.Get([]byte("empty")); err != nil || v == nil || len(v) != 0 {
			t.Errorf("%s empty = %#v, %v; want an empty value that is present", name, v, err)
		}
		it := r.NewIterator(nil)
		var keys []string
		for ok := it.SeekToFirst(); ok && it.Valid(); ok = it.Next() {
			keys = append(keys, string(it.Key()))
		}
		if err := errors.Join(it.Error(), it.Close()); err != nil || strings.Join(keys, ",") != "a,empty" {
			t.Errorf("%s iterates %v, %v; want the data keys only", name, keys, err)
		}
	}
}

// TestHomeStorage_ViewOverInitializedTenantBarrier drives the view through a
// real, initialized TenantBarrier: its raw root-key and metadata records
// under tenant/<id>/ must be skipped before any value is decrypted.
func TestHomeStorage_ViewOverInitializedTenantBarrier(t *testing.T) {
	ctx := context.Background()
	base := seal.NewMemoryBackend()
	strategy, err := seal.NewSoftwareStrategy(ctx, []byte("home-view-pass"))
	if err != nil {
		t.Fatal(err)
	}
	tb, err := seal.NewTenantBarrier("acme", slog.New(slog.NewTextHandler(io.Discard, nil)), base, seal.BarrierConfig{}, strategy)
	if err != nil {
		t.Fatal(err)
	}
	if err := tb.Initialize(ctx, seal.Credentials{}); err != nil {
		t.Fatal(err)
	}
	raw, err := tb.List(ctx, "tenant/acme/")
	if err != nil || len(raw) == 0 {
		t.Fatalf("base records under tenant/acme/ = %v, %v; want the barrier's own records", raw, err)
	}
	if err := tb.Put(ctx, "users/a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	h := newHomeStorage("acme", tb)
	if err := h.Set([]byte("users/b"), []byte("2")); err != nil {
		t.Fatal(err)
	}
	got, err := h.List([]byte(""))
	if err != nil {
		t.Fatalf("List over an initialized barrier: %v", err)
	}
	if len(got) != 2 || string(got[0]) != "users/a" || string(got[1]) != "users/b" {
		t.Fatalf("List = %q; want users/a and users/b only", got)
	}
	snap, err := h.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot over an initialized barrier: %v", err)
	}
	defer func() { _ = snap.Close() }()
	if v, err := snap.Get([]byte("users/b")); err != nil || string(v) != "2" {
		t.Fatalf("snapshot users/b = %q, %v; want the decrypted value", v, err)
	}
}

func TestHomeStorage_FailingBarrierSurfacesItsError(t *testing.T) {
	boom := errors.New("barrier down")
	base := func() mapHomeKV { return mapHomeKV{m: map[string][]byte{"users/a": []byte("1")}} }

	listFails := newHomeStorage("acme", &failingHomeKV{mapHomeKV: base(), listErr: boom})
	it := listFails.NewIterator(nil)
	if it.SeekToFirst() || it.SeekToLast() || it.Seek([]byte("a")) || it.Next() || it.Prev() || it.Valid() ||
		it.Key() != nil || it.Value() != nil || !errors.Is(it.Error(), boom) || it.Close() != nil {
		t.Fatal("the failed view's iterator was not an empty iterator holding the error")
	}
	if _, err := listFails.Snapshot(); !errors.Is(err, boom) {
		t.Fatalf("Snapshot = %v; want %v", err, boom)
	}
	if err := listFails.DeleteRange([]byte("a"), []byte("z")); !errors.Is(err, boom) {
		t.Fatalf("DeleteRange = %v; want %v", err, boom)
	}
	if err := listFails.Batch().DeleteRange([]byte("a"), []byte("z")); !errors.Is(err, boom) {
		t.Fatalf("batch DeleteRange = %v; want %v", err, boom)
	}

	getFails := newHomeStorage("acme", &failingHomeKV{mapHomeKV: base(), getErr: boom})
	if _, err := getFails.view(); !errors.Is(err, boom) {
		t.Fatalf("view = %v; want %v", err, boom)
	}

	delFails := newHomeStorage("acme", &failingHomeKV{mapHomeKV: base(), delErr: boom})
	if err := delFails.DeleteRange([]byte("a"), []byte("z")); !errors.Is(err, boom) {
		t.Fatalf("DeleteRange = %v; want %v", err, boom)
	}

	// A batch's deletes go in its one barrier write, so a delete-only
	// batch fails with that write.
	putFails := newHomeStorage("acme", &failingHomeKV{mapHomeKV: base(), putAllErr: boom})
	b := putFails.Batch()
	_ = b.Delete([]byte("users/a"))
	if err := b.Commit(); !errors.Is(err, boom) {
		t.Fatalf("delete-only Commit = %v; want %v", err, boom)
	}
	pb := putFails.Batch()
	_ = pb.Set([]byte("k"), []byte("v"))
	if err := pb.Commit(); !errors.Is(err, boom) {
		t.Fatalf("Commit = %v; want %v", err, boom)
	}

	// The pinned snapshot decrypts on its first read, and a failed
	// decryption surfaces there.
	decFails := newHomeStorage("acme", &failingHomeKV{mapHomeKV: base(), decErr: boom})
	snap, err := decFails.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot pins without decrypting: %v", err)
	}
	if _, err := snap.Get([]byte("users/a")); !errors.Is(err, boom) {
		t.Fatalf("snapshot Get = %v; want %v", err, boom)
	}
	if it := snap.NewIterator(nil); !errors.Is(it.Error(), boom) {
		t.Fatalf("snapshot iterator error = %v; want %v", it.Error(), boom)
	}
	if err := snap.Close(); err != nil {
		t.Fatalf("snapshot Close: %v", err)
	}
}
