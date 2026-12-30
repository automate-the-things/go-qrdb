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
	"bytes"
	"testing"

	qrdbErrors "github.com/jeremyhahn/go-qrdb/pkg/errors"
)

// uniqueNumericConfig is a unique numeric index definition.
func uniqueNumericConfig(name string) IndexConfig {
	cfg := uniqueConfig(name)
	cfg.ValueType = IndexValueTypeNumeric
	cfg.EncodingVersion = NumericEncodingVersion
	return cfg
}

// uniqueWriters are the two ways an entry is written: straight to storage,
// and through a batch of its own that is then committed.
func uniqueWriters() map[string]func(idx *StoragePebbleIndex, key, value string) error {
	return map[string]func(idx *StoragePebbleIndex, key, value string) error{
		"Put": func(idx *StoragePebbleIndex, key, value string) error {
			return idx.Put([]byte(key), []byte(value))
		},
		"PutBatch": func(idx *StoragePebbleIndex, key, value string) error {
			batch := idx.storage.Batch()
			defer func() { _ = batch.Close() }()
			if err := idx.PutBatch(batch, []byte(key), []byte(value)); err != nil {
				return err
			}
			return batch.Commit()
		},
	}
}

// requireHolder checks that key alone holds value in idx.
func requireHolder(t *testing.T, idx *StoragePebbleIndex, value, key string) {
	t.Helper()
	keys, err := idx.Get([]byte(value))
	if err != nil {
		t.Fatalf("Get(%q): %v", value, err)
	}
	if len(keys) != 1 || string(keys[0]) != key {
		t.Fatalf("Get(%q) = %q, want only %q", value, keys, key)
	}
}

// TestStoragePebbleIndex_UniqueNumericRefusesHeldValue: a value one key holds
// is refused for another key, in any spelling of the number, and accepted
// again for the key that holds it.
func TestStoragePebbleIndex_UniqueNumericRefusesHeldValue(t *testing.T) {
	values := map[string]struct{ held, same string }{
		"integer":  {"5", "5"},
		"spelling": {"5", "5.0"},
		"negative": {"-12", "-1.2e1"},
		"fraction": {"0.25", ".25"},
		"zero":     {"0", "-0"},
	}
	for writer, write := range uniqueWriters() {
		for name, v := range values {
			t.Run(writer+"/"+name, func(t *testing.T) {
				idx := newTestStoragePebbleIndex(t, uniqueNumericConfig("n"))
				if err := write(idx, "a", v.held); err != nil {
					t.Fatalf("first write: %v", err)
				}
				assertQRDBErrorCode(t, write(idx, "b", v.same), qrdbErrors.ErrConflict, "second key")
				if err := write(idx, "a", v.same); err != nil {
					t.Fatalf("same key again: %v", err)
				}
				requireHolder(t, idx, v.held, "a")
				if err := write(idx, "b", "6"); err != nil {
					t.Fatalf("a free value: %v", err)
				}
			})
		}
	}
}

// TestStoragePebbleIndex_UniqueNumericWithinOneBatch: the second of two keys
// that take one value in the same batch is refused, and a value a delete of
// the batch releases may be taken.
func TestStoragePebbleIndex_UniqueNumericWithinOneBatch(t *testing.T) {
	idx := newTestStoragePebbleIndex(t, uniqueNumericConfig("n"))
	batch := idx.storage.Batch()
	defer func() { _ = batch.Close() }()

	if err := idx.PutBatch(batch, []byte("a"), []byte("5")); err != nil {
		t.Fatalf("first key: %v", err)
	}
	assertQRDBErrorCode(t, idx.PutBatch(batch, []byte("b"), []byte("5")), qrdbErrors.ErrConflict, "second key")
	if err := idx.PutBatch(batch, []byte("a"), []byte("5")); err != nil {
		t.Fatalf("same key again: %v", err)
	}
	if err := idx.DeleteBatch(batch, []byte("a"), []byte("5")); err != nil {
		t.Fatalf("DeleteBatch: %v", err)
	}
	if err := idx.PutBatch(batch, []byte("b"), []byte("5")); err != nil {
		t.Fatalf("a released value: %v", err)
	}
	if err := batch.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	requireHolder(t, idx, "5", "b")
}

// TestStoragePebbleIndex_UniqueNumericEntryForm: an entry of a unique numeric
// index is stored as prefix, name, encoded number, key and key length.
func TestStoragePebbleIndex_UniqueNumericEntryForm(t *testing.T) {
	term, err := EncodeNumericValue("5")
	if err != nil {
		t.Fatalf("EncodeNumericValue: %v", err)
	}
	want := append([]byte("idx:n:"), term...)
	want = append(want, ":a\x00\x00\x00\x01"...)
	for writer, write := range uniqueWriters() {
		t.Run(writer, func(t *testing.T) {
			idx := newTestStoragePebbleIndex(t, uniqueNumericConfig("n"))
			if err := write(idx, "a", "5"); err != nil {
				t.Fatalf("write: %v", err)
			}
			iter := idx.storage.NewIterator(nil)
			defer func() { _ = iter.Close() }()
			var got [][]byte
			for iter.SeekToFirst(); iter.Valid(); iter.Next() {
				got = append(got, bytes.Clone(iter.Key()))
			}
			if len(got) != 1 || !bytes.Equal(got[0], want) {
				t.Fatalf("stored keys = %q, want only %q", got, want)
			}
		})
	}
}

// TestStoragePebbleIndex_UniqueTextAnswers: a unique text index refuses an
// equal value and accepts every other one, with and without case and with
// and without key order.
func TestStoragePebbleIndex_UniqueTextAnswers(t *testing.T) {
	for writer, write := range uniqueWriters() {
		for _, caseSensitive := range []bool{true, false} {
			for _, encoding := range []int{0, TextEncodingVersion} {
				name := writer + "/folded"
				if caseSensitive {
					name = writer + "/exact"
				}
				if encoding == TextEncodingVersion {
					name += "/key order"
				}
				t.Run(name, func(t *testing.T) {
					cfg := uniqueConfig("t")
					cfg.CaseSensitive = caseSensitive
					cfg.TextEncoding = encoding
					idx := newTestStoragePebbleIndex(t, cfg)
					if err := write(idx, "a", "Ab"); err != nil {
						t.Fatalf("first write: %v", err)
					}
					assertQRDBErrorCode(t, write(idx, "b", "Ab"), qrdbErrors.ErrConflict, "equal value")
					if err := write(idx, "a", "Ab"); err != nil {
						t.Fatalf("same key again: %v", err)
					}
					if err := write(idx, "c", "Abc"); err != nil {
						t.Fatalf("a longer value: %v", err)
					}
					err := write(idx, "d", "aB")
					if caseSensitive {
						if err != nil {
							t.Fatalf("a value of another case: %v", err)
						}
						return
					}
					assertQRDBErrorCode(t, err, qrdbErrors.ErrConflict, "a value of another case")
				})
			}
		}
	}
}
