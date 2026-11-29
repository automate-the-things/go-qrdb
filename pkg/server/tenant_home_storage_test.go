package server

import (
	"context"
	"errors"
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
func (k *mapHomeKV) Scan(_ context.Context, prefix string, fn func(string, []byte) error) error {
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
func (k *mapHomeKV) PutAllIfAllUnchanged(_ context.Context, _ []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if k.refuse {
		return false, nil
	}
	k.commits++
	for _, w := range writes {
		k.m[w.Key] = w.Value
	}
	return true, nil
}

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
	if err := b.Commit(); !errors.Is(err, ErrHomeBatchConflict) {
		t.Fatalf("Commit = %v; want ErrHomeBatchConflict", err)
	}
	kv.refuse = false
	_ = b.Rollback()
	if err := b.Commit(); err != nil || len(kv.m) != 0 {
		t.Fatalf("Commit after Rollback = %v, %d keys; want nothing written", err, len(kv.m))
	}
}
