package server

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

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
