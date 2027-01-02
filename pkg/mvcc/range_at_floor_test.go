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

package mvcc

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// iteratorHookStorage runs onIterator once, immediately before the next
// iterator opens: the point between a read capturing the revision it answers
// at and the read opening the iterator that enumerates its keys.
type iteratorHookStorage struct {
	storage.Storage
	onIterator func()
}

func (h *iteratorHookStorage) NewIterator(opts *storage.IteratorOptions) storage.Iterator {
	if hook := h.onIterator; hook != nil {
		h.onIterator = nil
		hook()
	}
	return h.Storage.NewIterator(opts)
}

// rangeForms is every form of a prefix read: each answers the keys it names,
// or, count-only, no key and the count.
var rangeForms = map[string]struct {
	opts    []service.RangeOption
	noKeys  bool
	noValue bool
}{
	"plain":             {},
	"limited":           {opts: []service.RangeOption{service.WithLimit(10)}},
	"descending":        {opts: []service.RangeOption{service.WithSort(service.SortDescend, service.SortByKey)}},
	"count only":        {opts: []service.RangeOption{service.WithCountOnly()}, noKeys: true},
	"keys only":         {opts: []service.RangeOption{service.WithKeysOnly()}, noValue: true},
	"paged":             {opts: []service.RangeOption{service.WithPage(service.RangePage{Limit: 10})}},
	"paged, count only": {opts: []service.RangeOption{service.WithPage(service.RangePage{Limit: 10}), service.WithCountOnly()}, noKeys: true},
	"paged, keys only":  {opts: []service.RangeOption{service.WithPage(service.RangePage{Limit: 10}), service.WithKeysOnly()}, noValue: true},
	"paged, past limit": {opts: []service.RangeOption{service.WithPage(service.RangePage{Limit: 1})}},
}

// TestRange_PinnedAtFloorAnswersAKeyDeletedAsTheReadOpens: a range read pinned
// to revision N answers the keys live at N, also when N is both the compaction
// floor and the current revision and one of the keys is deleted at N+1 after
// the read captured the current revision and before its iterator opens. Every
// form of the read.
func TestRange_PinnedAtFloorAnswersAKeyDeletedAsTheReadOpens(t *testing.T) {
	const floor = 3
	prefix, end := []byte("a/b/"), []byte("a/b0")
	for name, form := range rangeForms {
		t.Run(name, func(t *testing.T) {
			hooked := &iteratorHookStorage{Storage: memory.NewStorage()}
			t.Cleanup(func() { _ = hooked.Close() })
			s, err := New(hooked)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			for _, kv := range [][2]string{{"a/b/gone", "old"}, {"a/b/gone", "g"}, {"a/b/stays", "s"}} {
				if _, err := s.Put([]byte(kv[0]), []byte(kv[1]), 0); err != nil {
					t.Fatalf("Put(%s): %v", kv[0], err)
				}
			}
			if err := s.CompactPrefix(prefix, floor); err != nil {
				t.Fatalf("CompactPrefix: %v", err)
			}
			if got := s.CommittedRevision(); got != floor {
				t.Fatalf("committed revision = %d, want the floor %d", got, floor)
			}

			deleted := false
			hooked.onIterator = func() {
				deleted = true
				if _, err := s.Delete([]byte("a/b/gone")); err != nil {
					t.Errorf("Delete: %v", err)
				}
			}
			opts := append([]service.RangeOption{service.WithRevision(floor)}, form.opts...)
			kvs, count, _, err := s.Range(prefix, end, opts...)
			if err != nil {
				t.Fatalf("Range at %d: %v", floor, err)
			}
			if !deleted || s.CommittedRevision() != floor+1 {
				t.Fatalf("the delete did not run inside the read: current revision %d", s.CommittedRevision())
			}
			if count != 2 {
				t.Fatalf("count at %d = %d, want 2", floor, count)
			}
			if form.noKeys {
				return
			}
			got := map[string]string{}
			for _, kv := range kvs {
				got[string(kv.Key)] = string(kv.Value)
			}
			want := map[string]string{"a/b/gone": "g", "a/b/stays": "s"}
			if form.noValue {
				want = map[string]string{"a/b/gone": "", "a/b/stays": ""}
			}
			if name == "paged, past limit" {
				want["a/b/stays"] = "" // the key past the page carries no value
			}
			if !sameReads(got, want) {
				t.Fatalf("Range at %d = %v, want %v", floor, got, want)
			}
		})
	}
}

// TestRange_PinnedAtAnErasedKeysFloor: a key whose history was erased is
// answered from the revision that was kept, also when it is deleted as the
// read opens, and a read below that revision is refused in every form.
func TestRange_PinnedAtAnErasedKeysFloor(t *testing.T) {
	const kept = 2
	key, prefix, end := []byte("a/b/secret"), []byte("a/b/"), []byte("a/b0")
	for name, form := range rangeForms {
		t.Run(name, func(t *testing.T) {
			hooked := &iteratorHookStorage{Storage: memory.NewStorage()}
			t.Cleanup(func() { _ = hooked.Close() })
			s, err := New(hooked)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			if _, err := s.Put(key, []byte("erased"), 0); err != nil {
				t.Fatalf("Put: %v", err)
			}
			if err := inBatch(s, func(b storage.Batch) error {
				if _, err := s.PutInBatch(b, key, []byte("kept"), 0, kept); err != nil {
					return err
				}
				return s.EraseKeyHistoryInBatch(b, key, kept)
			}); err != nil {
				t.Fatalf("erase: %v", err)
			}
			s.SetRevision(kept)
			s.MarkCommitted(kept)

			hooked.onIterator = func() {
				if _, err := s.Delete(key); err != nil {
					t.Errorf("Delete: %v", err)
				}
			}
			at := func(rev int64) []service.RangeOption {
				return append([]service.RangeOption{service.WithRevision(rev)}, form.opts...)
			}
			kvs, count, _, err := s.Range(prefix, end, at(kept)...)
			if err != nil || count != 1 {
				t.Fatalf("Range at the kept revision: count %d, err %v; want 1", count, err)
			}
			if !form.noKeys && (len(kvs) != 1 || (!form.noValue && string(kvs[0].Value) != "kept")) {
				t.Fatalf("Range at the kept revision = %v, want the kept value", kvs)
			}
			kvs, _, _, err = s.Range(prefix, end, at(kept-1)...)
			requireCompactedAt(t, err, kept)
			if kvs != nil {
				t.Fatalf("a refused read answered %v", kvs)
			}
		})
	}
}
