// SPDX-License-Identifier: AGPL-3.0-only

package pebbleindex

import (
	"encoding/binary"
	"reflect"
	"sort"
	"testing"

	"github.com/cockroachdb/pebble/v2"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
)

// allKeys returns every key db holds.
func allKeys(t *testing.T, db *pebble.DB) []string {
	t.Helper()
	iter, err := db.NewIter(nil)
	if err != nil {
		t.Fatalf("NewIter: %v", err)
	}
	defer func() { _ = iter.Close() }()
	var keys []string
	for iter.First(); iter.Valid(); iter.Next() {
		keys = append(keys, string(iter.Key()))
	}
	return keys
}

// sortedStrings returns keys as sorted strings.
func sortedStrings(keys [][]byte) []string {
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, string(k))
	}
	sort.Strings(out)
	return out
}

// TestGenerationZeroReadsKeysOfTheOldLayout checks an index opened without
// a generation reads back, unchanged, entries written in the layout the
// code before generations wrote: "idx:<name>:<value>:<key><uint32 len>".
func TestGenerationZeroReadsKeysOfTheOldLayout(t *testing.T) {
	db := openPebble(t)
	entries := map[string]string{"user/1": "red", "user/2": "red", "user/3": "blue"}
	for key, value := range entries {
		raw := []byte("idx:by_color:" + value + ":" + key)
		raw = binary.BigEndian.AppendUint32(raw, uint32(len(key)))
		if err := db.Set(raw, nil, pebble.Sync); err != nil {
			t.Fatal(err)
		}
	}
	idx, err := New(db, "by_color", false, index.IndexValueTypeString)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if idx.Generation() != 0 {
		t.Fatalf("Generation() = %d; want 0", idx.Generation())
	}
	red, err := idx.Get([]byte("red"))
	if err != nil || !reflect.DeepEqual(sortedStrings(red), []string{"user/1", "user/2"}) {
		t.Errorf("Get(red) = %q, %v; want [user/1 user/2]", red, err)
	}
	all, err := idx.GetAll()
	if err != nil || !reflect.DeepEqual(sortedStrings(all), []string{"user/1", "user/2", "user/3"}) {
		t.Errorf("GetAll = %q, %v; want the three users", all, err)
	}
	scan, err := idx.Scan([]byte("a"), []byte("z"))
	if err != nil || len(scan["red"]) != 2 || len(scan["blue"]) != 1 {
		t.Errorf("Scan = %q, %v; want red x2 and blue x1", scan, err)
	}
	before := allKeys(t, db)
	if err := idx.Put([]byte("user/4"), []byte("blue")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	raw := []byte("idx:by_color:blue:user/4")
	raw = binary.BigEndian.AppendUint32(raw, uint32(len("user/4")))
	want := append(append([]string{}, before...), string(raw))
	sort.Strings(want)
	if after := allKeys(t, db); !reflect.DeepEqual(after, want) {
		t.Errorf("keys after a generation-0 Put = %q; want %q", after, want)
	}
}

// TestGenerationsNeverReachEachOther checks the reads and the Clear of one
// generation of index n never see or remove keys of n's other generations
// or of an index whose name n prefixes.
func TestGenerationsNeverReachEachOther(t *testing.T) {
	db := openPebble(t)
	open := func(name string, gen uint64) *Index {
		t.Helper()
		idx, err := New(db, name, false, index.IndexValueTypeString, WithGeneration(gen))
		if err != nil {
			t.Fatalf("New(%s, %d): %v", name, gen, err)
		}
		if err := idx.Put([]byte(name+"/"+string(rune('0'+gen))), []byte("v")); err != nil {
			t.Fatalf("Put(%s, %d): %v", name, gen, err)
		}
		return idx
	}
	type ref struct {
		name string
		gen  uint64
	}
	refs := []ref{{"n", 0}, {"n", 1}, {"n", 2}, {"n2", 0}, {"n2", 1}, {"n:x", 1}}
	idxs := map[ref]*Index{}
	for _, r := range refs {
		idxs[r] = open(r.name, r.gen)
	}
	for _, r := range refs {
		want := []string{r.name + "/" + string(rune('0'+r.gen))}
		all, err := idxs[r].GetAll()
		if err != nil || !reflect.DeepEqual(sortedStrings(all), want) {
			t.Errorf("GetAll of %s gen %d = %q, %v; want %q", r.name, r.gen, all, err, want)
		}
		scan, err := idxs[r].Scan(nil, nil)
		if err != nil || len(scan) != 1 || !reflect.DeepEqual(sortedStrings(scan["v"]), want) {
			t.Errorf("Scan of %s gen %d = %q, %v; want v -> %q", r.name, r.gen, scan, err, want)
		}
	}
	if gen, err := LatestGeneration(db, "n"); err != nil || gen != 2 {
		t.Errorf("LatestGeneration(n) = %d, %v; want 2", gen, err)
	}
	if gen, err := LatestGeneration(db, "n3"); err != nil || gen != 0 {
		t.Errorf("LatestGeneration(n3) = %d, %v; want 0", gen, err)
	}

	for _, r := range refs {
		before := allKeys(t, db)
		start, end := GenerationRange(r.name, r.gen)
		var own, others []string
		for _, k := range before {
			if k >= string(start) && k < string(end) {
				own = append(own, k)
			} else {
				others = append(others, k)
			}
		}
		if len(own) != 1 {
			t.Fatalf("range of %s gen %d holds %q; want its one key", r.name, r.gen, own)
		}
		if err := idxs[r].Clear(); err != nil {
			t.Fatalf("Clear(%s, %d): %v", r.name, r.gen, err)
		}
		if after := allKeys(t, db); !reflect.DeepEqual(after, others) {
			t.Fatalf("Clear of %s gen %d left %q; want %q", r.name, r.gen, after, others)
		}
	}
}
