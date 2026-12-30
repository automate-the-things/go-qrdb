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

package index

import (
	"slices"
	"testing"

	qrdbErrors "github.com/jeremyhahn/go-qrdb/pkg/errors"
)

// exactEntry is one entry of an index under test.
type exactEntry struct{ key, value string }

// separatorEntries hold values and entity keys that contain the separator,
// so that the stored entry of one value starts with the prefix of another.
var separatorEntries = []exactEntry{
	{"k1", "x:a"},
	{"k2", "x:a:b"},
	{"k3", "y"},
	{"a:k4", "y"},
	{"k5", "y:"},
	{"k6", ":"},
}

// separatorLookups is the answer of each value over separatorEntries.
var separatorLookups = map[string][]string{
	"x":     nil,
	"x:a":   {"k1"},
	"x:a:b": {"k2"},
	"y":     {"a:k4", "k3"},
	"y:a":   nil,
	"y:":    {"k5"},
	"":      nil,
	":":     {"k6"},
}

func putExactEntries(t *testing.T, idx *StoragePebbleIndex, entries []exactEntry) {
	t.Helper()
	for _, e := range entries {
		if err := idx.Put([]byte(e.key), []byte(e.value)); err != nil {
			t.Fatalf("Put(%q, %q): %v", e.key, e.value, err)
		}
	}
}

// assertExactLookups checks each lookup's answer as a sorted set of keys.
func assertExactLookups(t *testing.T, get func([]byte) ([][]byte, error), want map[string][]string) {
	t.Helper()
	for value, keys := range want {
		found, err := get([]byte(value))
		if err != nil {
			t.Fatalf("lookup of %q: %v", value, err)
		}
		var got []string
		for _, k := range found {
			got = append(got, string(k))
		}
		slices.Sort(got)
		if !slices.Equal(got, keys) {
			t.Errorf("lookup of %q = %q, want %q", value, got, keys)
		}
	}
}

func TestStoragePebbleIndex_Get_ExactValueWithSeparator(t *testing.T) {
	idx := newTestStoragePebbleIndex(t, normalConfig("exact"))
	putExactEntries(t, idx, separatorEntries)
	assertExactLookups(t, idx.Get, separatorLookups)
}

func TestStoragePebbleIndex_Get_ExactValueCaseInsensitive(t *testing.T) {
	idx := newTestStoragePebbleIndex(t, caseInsensitiveConfig("exact"))
	putExactEntries(t, idx, []exactEntry{{"k1", "X:A"}, {"k2", "Y"}})
	assertExactLookups(t, idx.Get, map[string][]string{"x": nil, "x:A": {"k1"}, "y": {"k2"}})
}

func TestStoragePebbleIndex_GetFrom_ExactValueWithSeparator(t *testing.T) {
	idx := newTestStoragePebbleIndex(t, normalConfig("exact"))
	putExactEntries(t, idx, separatorEntries)
	snap, err := idx.storage.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer func() { _ = snap.Close() }()
	assertExactLookups(t, func(v []byte) ([][]byte, error) { return idx.GetFrom(snap, v) }, separatorLookups)
}

func TestStoragePebbleIndex_GetInBatch_ExactValueWithSeparator(t *testing.T) {
	idx := newTestStoragePebbleIndex(t, normalConfig("exact"))
	batch := idx.storage.Batch()
	defer func() { _ = batch.Close() }()
	for _, e := range separatorEntries {
		if err := idx.PutBatch(batch, []byte(e.key), []byte(e.value)); err != nil {
			t.Fatalf("PutBatch(%q, %q): %v", e.key, e.value, err)
		}
	}
	assertExactLookups(t, func(v []byte) ([][]byte, error) { return idx.GetInBatch(batch, v) }, separatorLookups)
}

// uniqueSeparatorPairs are two different values, each held by its own key,
// where the entry of the first starts with the prefix of the second.
var uniqueSeparatorPairs = map[string][2]exactEntry{
	"separator in the held value": {{"k1", "x:a"}, {"k2", "x"}},
	"separator in the held key":   {{"a:k1", "x"}, {"k2", "x:a"}},
}

func TestStoragePebbleIndex_Put_UniqueExactValue(t *testing.T) {
	for name, pair := range uniqueSeparatorPairs {
		t.Run(name, func(t *testing.T) {
			idx := newTestStoragePebbleIndex(t, uniqueConfig("exact"))
			putExactEntries(t, idx, pair[:])
			for _, e := range pair {
				err := idx.Put([]byte("other"), []byte(e.value))
				assertQRDBErrorCode(t, err, qrdbErrors.ErrConflict, "second key for "+e.value)
			}
		})
	}
}

func TestStoragePebbleIndex_PutBatch_UniqueExactValue(t *testing.T) {
	for name, pair := range uniqueSeparatorPairs {
		t.Run(name, func(t *testing.T) {
			idx := newTestStoragePebbleIndex(t, uniqueConfig("exact"))
			batch := idx.storage.Batch()
			defer func() { _ = batch.Close() }()
			for _, e := range pair {
				if err := idx.PutBatch(batch, []byte(e.key), []byte(e.value)); err != nil {
					t.Fatalf("PutBatch(%q, %q): %v", e.key, e.value, err)
				}
			}
			for _, e := range pair {
				err := idx.PutBatch(batch, []byte("other"), []byte(e.value))
				assertQRDBErrorCode(t, err, qrdbErrors.ErrConflict, "second key for "+e.value)
			}
		})
	}
}

// TestStoragePebbleIndex_Get_ExactValueKeyOrder shows that an index whose
// text entries are in key order answers each value alone, unique or not.
func TestStoragePebbleIndex_Get_ExactValueKeyOrder(t *testing.T) {
	idx := newTestStoragePebbleIndex(t, pagedTextConfig("exact"))
	putExactEntries(t, idx, separatorEntries)
	assertExactLookups(t, idx.Get, separatorLookups)

	config := uniqueConfig("exact")
	config.TextEncoding = TextEncodingVersion
	unique := newTestStoragePebbleIndex(t, config)
	putExactEntries(t, unique, []exactEntry{{"k1", "x:a"}, {"k2", "x"}})
	assertQRDBErrorCode(t, unique.Put([]byte("other"), []byte("x")), qrdbErrors.ErrConflict, "second key for x")
}

// TestStoragePebbleIndex_Get_ExactValueNumeric shows that a numeric index
// answers a number in each of its spellings, whatever its entity keys hold.
func TestStoragePebbleIndex_Get_ExactValueNumeric(t *testing.T) {
	config := normalConfig("exact")
	config.ValueType = IndexValueTypeNumeric
	config.EncodingVersion = NumericEncodingVersion
	idx := newTestStoragePebbleIndex(t, config)
	putExactEntries(t, idx, []exactEntry{
		{"k1", "5"}, {"a:k2", "5.0"}, {"k3", "50"}, {"k4", "-5"}, {"k5", "0"}, {"k6", "5.8"},
	})
	assertExactLookups(t, idx.Get, map[string][]string{
		"5":   {"a:k2", "k1"},
		"5.0": {"a:k2", "k1"},
		"50":  {"k3"},
		"-5":  {"k4"},
		"0":   {"k5"},
		"5.8": {"k6"},
		"58":  nil,
	})
}
