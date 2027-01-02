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

package mvcc

import (
	"bytes"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

func TestCompactionFloors_ForASingleKey(t *testing.T) {
	f := emptyFloors.withKey([]byte("t/k"), 7).withKey([]byte("t/m"), 3)
	for key, want := range map[string]int64{"t/k": 7, "t/k2": 0, "t/k/x": 0, "t/": 0, "t/m": 3, "": 0} {
		if got := f.forKey([]byte(key)); got != want {
			t.Errorf("forKey(%q) = %d, want %d", key, got, want)
		}
	}
	ranges := []struct {
		name       string
		start, end []byte
		want       int64
	}{
		{"starts at the key", []byte("t/k"), []byte("t/k0"), 7},
		{"ends at the key", []byte("t/"), []byte("t/k"), 0},
		{"starts after the key", []byte("t/k0"), []byte("t/z"), 3},
		{"covers both", []byte("t/"), []byte("t0"), 7},
		{"unbounded", []byte("a"), nil, 7},
		{"unbounded after both", []byte("u"), nil, 0},
	}
	for _, tt := range ranges {
		if got := f.forRange(tt.start, tt.end); got != tt.want {
			t.Errorf("%s: forRange(%q, %q) = %d, want %d", tt.name, tt.start, tt.end, got, tt.want)
		}
	}
	if emptyFloors.byKey != nil {
		t.Fatal("emptyFloors was mutated")
	}
	// A later compaction of a prefix or of the node keyspace keeps the floor.
	if got := f.with([]byte("t/"), 5).withNode(4).forKey([]byte("t/k")); got != 7 {
		t.Fatalf("the key's floor after later compactions = %d, want 7", got)
	}
	if got := f.with([]byte("t/"), 9).forKey([]byte("t/k")); got != 9 {
		t.Fatalf("a higher prefix floor = %d, want 9", got)
	}
}

// putAll writes key once per value and returns the revisions.
func putAll(t *testing.T, s *Store, key string, values ...string) []int64 {
	t.Helper()
	var revs []int64
	for _, v := range values {
		kv, err := s.Put([]byte(key), []byte(v), 0)
		if err != nil {
			t.Fatalf("Put(%s): %v", key, err)
		}
		revs = append(revs, kv.ModRevision)
	}
	return revs
}

// rawEntriesHold reports whether any stored key or value contains needle.
func rawEntriesHold(t *testing.T, stg storage.Storage, needle string) bool {
	t.Helper()
	iter := stg.NewIterator(&storage.IteratorOptions{})
	defer func() { _ = iter.Close() }()
	for iter.SeekToFirst(); iter.Valid(); iter.Next() {
		if bytes.Contains(iter.Value(), []byte(needle)) {
			return true
		}
	}
	if err := iter.Error(); err != nil {
		t.Fatalf("scan: %v", err)
	}
	return false
}

// TestEraseKeyHistoryInBatch: the key keeps its current entry alone; a longer
// key that begins with it, its neighbours and their change log keep all theirs;
// and a read below the kept revision is refused as compacted, also after the
// store is opened again.
func TestEraseKeyHistoryInBatch(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	s, err := New(stg)
	if err != nil {
		t.Fatal(err)
	}
	others := map[string][]int64{}
	for _, k := range []string{"t/k2", "t/k/x", "t/j", "t/"} {
		others[k] = putAll(t, s, k, "o1", "o2")
	}
	revs := putAll(t, s, "t/k", "secret-1", "secret-2")
	if _, err := s.Delete([]byte("t/k")); err != nil {
		t.Fatal(err)
	}
	revs = append(revs, putAll(t, s, "t/k", "secret-3")...)

	keep := s.CurrentRevision() + 1
	batch := stg.Batch()
	if _, err := s.PutInBatch(batch, []byte("t/k"), []byte("cleared"), 0, keep); err != nil {
		t.Fatal(err)
	}
	s.SetRevision(keep)
	if err := s.EraseKeyHistoryInBatch(batch, []byte("t/k"), keep); err != nil {
		t.Fatalf("EraseKeyHistoryInBatch: %v", err)
	}
	if !rawEntriesHold(t, stg, "secret-1") {
		t.Fatal("the removal reached storage before its batch committed")
	}
	if err := batch.Commit(); err != nil {
		t.Fatal(err)
	}
	if rawEntriesHold(t, stg, "secret-") {
		t.Fatal("an earlier value of the key is still stored")
	}

	reopened, err := New(stg)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	for name, st := range map[string]*Store{"live": s, "reopened": reopened} {
		var compacted *RevisionCompactedError
		for _, rev := range revs {
			if _, err := st.GetAtRevision([]byte("t/k"), rev); !errors.As(err, &compacted) {
				t.Fatalf("%s: read at %d = %v, want compacted", name, rev, err)
			}
		}
		if _, _, _, err := st.Range([]byte("t/"), []byte("t0"), service.WithRevision(revs[0])); !errors.As(err, &compacted) {
			t.Fatalf("%s: a range over the key at %d = %v, want compacted", name, revs[0], err)
		}
		// Nothing of the key is kept at its own floor, so no read answers
		// there as if the key had not existed; the kept revision answers.
		for form, end := range map[string][]byte{"the key": nil, "a range over the key": []byte("t/k\x00")} {
			if _, _, _, err := st.Range([]byte("t/k"), end, service.WithRevision(keep-1)); !errors.As(err, &compacted) || compacted.Compacted != keep {
				t.Fatalf("%s: %s at its floor %d = %v, want compacted at %d", name, form, keep-1, err, keep)
			}
			if kvs, _, _, err := st.Range([]byte("t/k"), end, service.WithRevision(keep)); err != nil || len(kvs) != 1 || string(kvs[0].Value) != "cleared" {
				t.Fatalf("%s: %s at the kept revision = %v, %v", name, form, kvs, err)
			}
		}
		if kv, err := st.Get([]byte("t/k")); err != nil || string(kv.Value) != "cleared" {
			t.Fatalf("%s: current = %v, %v", name, kv, err)
		}
		if kv, err := st.GetAtRevision([]byte("t/k"), keep); err != nil || string(kv.Value) != "cleared" {
			t.Fatalf("%s: read at the kept revision = %v, %v", name, kv, err)
		}
		for k, r := range others {
			if kv, err := st.GetAtRevision([]byte(k), r[0]); err != nil || string(kv.Value) != "o1" {
				t.Fatalf("%s: %q lost its history: %v, %v", name, k, kv, err)
			}
		}
		seen := map[string]int{}
		if err := st.ScanChanges(1, keep, nil, func(c Change) bool {
			seen[string(c.Key)]++
			return true
		}); err != nil {
			t.Fatal(err)
		}
		if seen["t/k"] != 1 {
			t.Fatalf("%s: change log of the key = %d entries, want its current one", name, seen["t/k"])
		}
		for k := range others {
			if seen[k] != 2 {
				t.Fatalf("%s: change log of %q = %d entries, want 2", name, k, seen[k])
			}
		}
	}
}

func TestEraseKeyHistoryInBatch_RefusesWhatIsNotTheCurrentEntry(t *testing.T) {
	s := newTestStore(t)
	revs := putAll(t, s, "k", "v1", "v2")
	for name, tt := range map[string]struct {
		key  []byte
		keep int64
	}{
		"empty key":           {nil, revs[1]},
		"absent key":          {[]byte("absent"), revs[1]},
		"an earlier revision": {[]byte("k"), revs[0]},
		"a later revision":    {[]byte("k"), revs[1] + 1},
	} {
		batch := s.Storage().Batch()
		if err := s.EraseKeyHistoryInBatch(batch, tt.key, tt.keep); err == nil {
			t.Errorf("%s: accepted", name)
		}
		if err := batch.Commit(); err != nil {
			t.Fatal(err)
		}
		if kv, err := s.GetAtRevision([]byte("k"), revs[0]); err != nil || string(kv.Value) != "v1" {
			t.Fatalf("%s: the refusal changed the history: %v, %v", name, kv, err)
		}
	}
}

func TestEraseKeyHistoryInBatch_FaultsAreReported(t *testing.T) {
	arms := map[string]func(*batchFaultStorage){
		"data entry": func(fs *batchFaultStorage) { fs.deletePrefix = prefixData },
		"change log": func(fs *batchFaultStorage) { fs.deletePrefix = prefixRevIndex },
		"floor":      func(fs *batchFaultStorage) { fs.setPrefix = prefixKeyComp },
	}
	for name, arm := range arms {
		s, fs := newBatchFaultStore(t)
		keep := putAll(t, s, "k", "v2")[0]
		arm(fs)
		if err := s.EraseKeyHistoryInBatch(fs.Batch(), []byte("k"), keep); !errors.Is(err, errBatchFault) {
			t.Errorf("%s: err = %v, want the injected fault", name, err)
		}
		if got := s.CompactedRevisionForKey([]byte("k")); got != 0 {
			t.Errorf("%s: a failed removal published floor %d", name, got)
		}
	}

	s := newTestStore(t)
	keep := putAll(t, s, "k", "v1", "v2")[1]
	batch := &eachFaultBatch{Batch: s.Storage().Batch(), failData: DataKeyPrefix([]byte("k"))}
	if err := s.EraseKeyHistoryInBatch(batch, []byte("k"), keep); err == nil {
		t.Error("a failed scan of the entries was not reported")
	}
}

func TestNew_RefusesACorruptKeyFloor(t *testing.T) {
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	if err := stg.Set(keyFloorKey([]byte("k")), []byte{1, 2}); err != nil {
		t.Fatal(err)
	}
	if _, err := New(stg); err == nil {
		t.Fatal("New loaded a key floor that does not decode")
	}
}
