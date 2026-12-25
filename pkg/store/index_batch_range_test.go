// SPDX-License-Identifier: AGPL-3.0-only

package store

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
)

// memPebble opens an in-memory pebble database for batch tests.
func memPebble(t *testing.T) *pebble.DB {
	t.Helper()
	db, err := pebble.Open("", &pebble.Options{FS: vfs.NewMem()})
	if err != nil {
		t.Fatalf("open in-memory pebble: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// batchRecords lists batch's records as "<kind> <key>" in order, and, for
// a sized deletion, its encoded size payload as " size=<hex>".
func batchRecords(t *testing.T, batch *pebble.Batch) []string {
	t.Helper()
	var out []string
	r := batch.Reader()
	for {
		kind, ukey, value, ok, err := r.Next()
		if err != nil {
			t.Fatalf("read batch: %v", err)
		}
		if !ok {
			return out
		}
		rec := fmt.Sprintf("%s %s", kind, ukey)
		if kind == pebble.InternalKeyKindDeleteSized {
			rec += fmt.Sprintf(" size=%x", value)
		}
		out = append(out, rec)
	}
}

// sizedRecord is how batchRecords lists a sized deletion of key, staged
// with deleted value length size, as a fresh batch encodes it.
func sizedRecord(t *testing.T, db *pebble.DB, key string, size uint32) string {
	t.Helper()
	b := db.NewBatch()
	defer func() { _ = b.Close() }()
	if err := b.DeleteSized([]byte(key), size, nil); err != nil {
		t.Fatalf("stage: %v", err)
	}
	return batchRecords(t, b)[0]
}

var rangeStart, rangeEnd = []byte("k/b"), []byte("k/c")

func TestBatchTouchesRange(t *testing.T) {
	cases := []struct {
		name  string
		stage func(b *pebble.Batch) error
		want  bool
	}{
		{"empty", func(*pebble.Batch) error { return nil }, false},
		{"log data only", func(b *pebble.Batch) error { return b.LogData([]byte("x"), nil) }, false},
		{"set outside", func(b *pebble.Batch) error { return b.Set([]byte("k/a"), []byte("v"), nil) }, false},
		{"set at the end bound", func(b *pebble.Batch) error { return b.Set(rangeEnd, []byte("v"), nil) }, false},
		{"set inside", func(b *pebble.Batch) error {
			if err := b.LogData([]byte("x"), nil); err != nil {
				return err
			}
			return b.Set([]byte("k/b1"), []byte("v"), nil)
		}, true},
		{"point delete inside", func(b *pebble.Batch) error { return b.Delete([]byte("k/b"), nil) }, true},
		{"range delete disjoint", func(b *pebble.Batch) error { return b.DeleteRange([]byte("k/c"), []byte("k/d"), nil) }, false},
		{"range delete overlapping", func(b *pebble.Batch) error { return b.DeleteRange([]byte("k/a"), []byte("k/b1"), nil) }, true},
		{"range key", func(b *pebble.Batch) error { return b.RangeKeySet([]byte("x/a"), []byte("x/b"), nil, []byte("v"), nil) }, true},
	}
	db := memPebble(t)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := db.NewBatch()
			defer func() { _ = b.Close() }()
			if err := tc.stage(b); err != nil {
				t.Fatalf("stage: %v", err)
			}
			got, err := batchTouchesRange(b, rangeStart, rangeEnd)
			if err != nil {
				t.Fatalf("batchTouchesRange: %v", err)
			}
			if got != tc.want {
				t.Fatalf("batchTouchesRange = %v; want %v", got, tc.want)
			}
		})
	}
}

// TestDropBatchRange_DropsPointWritesInRange stages every point-write kind
// inside and outside the range, and wants the rewritten batch to keep the
// outside writes, the log data with its payload, the sized deletion with
// the size it was staged with, and a disjoint range deletion, in order.
func TestDropBatchRange_DropsPointWritesInRange(t *testing.T) {
	db := memPebble(t)
	b := db.NewBatch()
	defer func() { _ = b.Close() }()
	in, out := []byte("k/b1"), []byte("k/a1")
	for _, step := range []func() error{
		func() error { return b.LogData([]byte("log"), nil) },
		func() error { return b.Set(in, []byte("v"), nil) },
		func() error { return b.Set(out, []byte("v"), nil) },
		func() error { return b.Delete(in, nil) },
		func() error { return b.Delete([]byte("k/a2"), nil) },
		func() error { return b.SingleDelete(in, nil) },
		func() error { return b.SingleDelete([]byte("k/a3"), nil) },
		func() error { return b.Merge(in, []byte("m"), nil) },
		func() error { return b.Merge([]byte("k/a4"), []byte("m"), nil) },
		func() error { return b.DeleteSized(in, 7, nil) },
		func() error { return b.DeleteSized([]byte("k/a5"), 7, nil) },
		func() error { return b.DeleteRange([]byte("k/d"), []byte("k/e"), nil) },
	} {
		if err := step(); err != nil {
			t.Fatalf("stage: %v", err)
		}
	}
	dropped, err := dropBatchRange(db, b, rangeStart, rangeEnd)
	if err != nil || !dropped {
		t.Fatalf("dropBatchRange = %v, %v; want true, nil", dropped, err)
	}
	want := []string{
		fmt.Sprintf("%s log", pebble.InternalKeyKindLogData),
		fmt.Sprintf("%s k/a1", pebble.InternalKeyKindSet),
		fmt.Sprintf("%s k/a2", pebble.InternalKeyKindDelete),
		fmt.Sprintf("%s k/a3", pebble.InternalKeyKindSingleDelete),
		fmt.Sprintf("%s k/a4", pebble.InternalKeyKindMerge),
		sizedRecord(t, db, "k/a5", 7),
		fmt.Sprintf("%s k/d", pebble.InternalKeyKindRangeDelete),
	}
	if got := batchRecords(t, b); !reflect.DeepEqual(got, want) {
		t.Fatalf("rewritten batch = %q; want %q", got, want)
	}
	if touched, err := batchTouchesRange(b, rangeStart, rangeEnd); err != nil || touched {
		t.Fatalf("batchTouchesRange after the drop = %v, %v; want false, nil", touched, err)
	}
}

// TestDropBatchRange_RefusesUnsplittableRecords wants dropBatchRange to
// leave the batch as it was and report false for a range deletion
// overlapping the range and for a range key.
func TestDropBatchRange_RefusesUnsplittableRecords(t *testing.T) {
	cases := []struct {
		name  string
		stage func(b *pebble.Batch) error
	}{
		{"overlapping range delete", func(b *pebble.Batch) error { return b.DeleteRange([]byte("k/a"), []byte("k/b5"), nil) }},
		{"range key", func(b *pebble.Batch) error { return b.RangeKeySet([]byte("x/a"), []byte("x/b"), nil, []byte("v"), nil) }},
	}
	db := memPebble(t)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := db.NewBatch()
			defer func() { _ = b.Close() }()
			if err := b.Set([]byte("k/b1"), []byte("v"), nil); err != nil {
				t.Fatalf("stage: %v", err)
			}
			if err := tc.stage(b); err != nil {
				t.Fatalf("stage: %v", err)
			}
			before := batchRecords(t, b)
			dropped, err := dropBatchRange(db, b, rangeStart, rangeEnd)
			if err != nil || dropped {
				t.Fatalf("dropBatchRange = %v, %v; want false, nil", dropped, err)
			}
			if got := batchRecords(t, b); !reflect.DeepEqual(got, before) {
				t.Fatalf("batch after a refused drop = %q; want it unchanged %q", got, before)
			}
		})
	}
}
