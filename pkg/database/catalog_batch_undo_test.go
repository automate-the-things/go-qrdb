package database

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// writeThenFailStore is a store whose PutIfAbsent stores the value and then
// reports an error, as a store that updates memory before it persists can.
type writeThenFailStore struct {
	*kvstore.MemoryKVStore
	batch testBatch
}

var errPersistAfterWrite = errors.New("persist failed after the write")

func (s *writeThenFailStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	if _, err := s.MemoryKVStore.PutIfAbsent(ctx, key, value); err != nil {
		return false, err
	}
	return false, errPersistAfterWrite
}

func (s *writeThenFailStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	return s.batch.apply(ctx, s, s.MemoryKVStore, guards, writes)
}

// TestTestBatch_UndoesAWriteThatLandedBeforeItsError pins round 7 finding 6
// of go-qrdb#923: a batch write that stores its value and then errs is
// undone with the writes before it, so the batch's kvstore.ErrNotApplied
// holds: nothing it wrote stays visible.
func TestTestBatch_UndoesAWriteThatLandedBeforeItsError(t *testing.T) {
	ctx := context.Background()
	s := &writeThenFailStore{MemoryKVStore: kvstore.NewMemoryKVStore()}
	if err := s.MemoryKVStore.Put(ctx, "before", []byte("old")); err != nil {
		t.Fatal(err)
	}
	applied, err := s.PutAllIfAllUnchanged(ctx,
		[]kvstore.Guard{{Key: "before", Value: []byte("old")}, {Key: "failing"}},
		[]kvstore.KV{{Key: "before", Value: []byte("new")}, {Key: "failing", Value: []byte("v")}})
	if applied || !errors.Is(err, kvstore.ErrNotApplied) || !errors.Is(err, errPersistAfterWrite) {
		t.Fatalf("batch = %v, %v; want not applied with kvstore.ErrNotApplied and the write's error", applied, err)
	}
	if present, err := s.MemoryKVStore.Exists(ctx, "failing"); err != nil || present {
		t.Fatalf("the failing write is still visible (present %v, err %v) after a batch reported not applied", present, err)
	}
	if v, err := s.MemoryKVStore.Get(ctx, "before"); err != nil || string(v) != "old" {
		t.Fatalf("earlier write = %q, %v; want it undone to old", v, err)
	}
}

// persistThenFailKV is a dropCrashKV whose Put of "failing" persists the
// write, snapshot renamed into place, and then reports an error, as a
// directory sync that fails after the rename does.
type persistThenFailKV struct {
	*dropCrashKV
}

func (s persistThenFailKV) Put(ctx context.Context, key string, value []byte) error {
	if err := s.dropCrashKV.Put(ctx, key, value); err != nil {
		return err
	}
	if key == "failing" {
		return errPersistAfterWrite
	}
	return nil
}

// TestTestBatch_UndoHoldsAcrossAReopen pins round 8 finding 11 of
// go-qrdb#923: a batch that reports kvstore.ErrNotApplied on a store with a
// durable image leaves none of its writes in that image, read back by
// reopening the store.
func TestTestBatch_UndoHoldsAcrossAReopen(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	path := filepath.Join(dir, "catalog.json")
	base, err := openDropCrashKV(dir, path)
	if err != nil {
		t.Fatal(err)
	}
	if err := base.Put(ctx, "before", []byte("old")); err != nil {
		t.Fatal(err)
	}
	s := persistThenFailKV{base}
	applied, err := base.batch.apply(ctx, s, base.MemoryKVStore, nil,
		[]kvstore.KV{{Key: "before", Value: []byte("new")}, {Key: "failing", Value: []byte("v")}})
	if applied || !errors.Is(err, kvstore.ErrNotApplied) || !errors.Is(err, errPersistAfterWrite) {
		t.Fatalf("batch = %v, %v; want not applied with kvstore.ErrNotApplied and the write's error", applied, err)
	}
	reopened, err := openDropCrashKV(dir, path)
	if err != nil {
		t.Fatal(err)
	}
	if present, err := reopened.Exists(ctx, "failing"); err != nil || present {
		t.Fatalf("the failing write is in the reopened image (present %v, err %v) after a batch reported not applied", present, err)
	}
	if v, err := reopened.Get(ctx, "before"); err != nil || string(v) != "old" {
		t.Fatalf("earlier write in the reopened image = %q, %v; want old", v, err)
	}
}
