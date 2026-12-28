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

package engine

import (
	"context"
	"slices"
	"testing"

	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/file"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

// uniqueNumericEngine is one engine under test: how it applies an entry, how
// it encodes a put, and the index it built.
type uniqueNumericEngine struct {
	apply func(entry sm.Entry) (sm.Result, error)
	put   func(entry uint64, key, value string) sm.Entry
	index func() index.Index
}

// uniqueNumericEngines opens the key-value and the MVCC engine, each over its
// own storage.
func uniqueNumericEngines(t *testing.T) map[string]uniqueNumericEngine {
	t.Helper()
	kvStg, mvccStg := memory.NewStorage(), memory.NewStorage()
	t.Cleanup(func() { _ = kvStg.Close(); _ = mvccStg.Close() })
	kv := NewKVEngine(kvStg)
	mv := openCatalogEngine(t, mvccStg)
	one := func(update func(context.Context, []sm.Entry, []sm.Result) error) func(sm.Entry) (sm.Result, error) {
		return func(entry sm.Entry) (sm.Result, error) {
			results := make([]sm.Result, 1)
			err := update(context.Background(), []sm.Entry{entry}, results)
			return results[0], err
		}
	}
	return map[string]uniqueNumericEngine{
		"kv": {
			apply: one(kv.Update),
			put:   func(i uint64, k, v string) sm.Entry { return kvPutEntry(i, k, v) },
			index: func() index.Index { return kv.indexes["by_n"] },
		},
		"mvcc": {
			apply: one(mv.Update),
			put:   func(i uint64, k, v string) sm.Entry { return mvccPutEntry(i, []byte(k), []byte(v), 0) },
			index: func() index.Index { return mv.indexes["by_n"] },
		},
	}
}

// TestEngines_UniqueNumericIndexRefusesHeldValue: a put, and a transaction,
// that gives a held number to a second key is answered as a conflict by both
// engines; the key that holds the number may write it again; and the index
// the engine built refuses the number itself.
func TestEngines_UniqueNumericIndexRefusesHeldValue(t *testing.T) {
	for name, eng := range uniqueNumericEngines(t) {
		t.Run(name, func(t *testing.T) {
			apply := func(entry sm.Entry) sm.Result {
				t.Helper()
				res, err := eng.apply(entry)
				if err != nil {
					t.Fatalf("Update of entry %d: %v", entry.Index, err)
				}
				return res
			}
			accepted := func(res sm.Result) {
				t.Helper()
				if msg, kind, ok := protocol.DecodeAppErrorKind(res.Data); ok {
					t.Fatalf("refused with %v: %s", kind, msg)
				}
			}
			refused := func(res sm.Result) {
				t.Helper()
				if _, kind, ok := protocol.DecodeAppErrorKind(res.Data); !ok || kind != protocol.AppErrorConflict {
					t.Fatalf("result = %+v, want a conflict", res)
				}
			}
			txn := func(entry uint64, puts ...[2]string) sm.Entry {
				ops := make([][]byte, len(puts))
				for i, p := range puts {
					ops[i] = mustEncode(protocol.EncodeOp(protocol.OpMVCCPut, []byte(p[0]), []byte(p[1]), nil, 0))
				}
				return sm.Entry{Index: entry, Cmd: mustEncode(protocol.EncodeTransactionFlags(nil, ops, nil, protocol.CmdFlagOrderedUnique))}
			}

			accepted(apply(indexCreateEntry(t, 1, "by_n", "n", protocol.IndexCreateOptions{Unique: true, Numeric: true})))
			accepted(apply(eng.put(2, "a", `{"n":5}`)))
			refused(apply(eng.put(3, "b", `{"n":5}`)))
			refused(apply(eng.put(4, "b", `{"n":5.0}`)))
			accepted(apply(eng.put(5, "a", `{"n":5}`)))
			refused(apply(txn(6, [2]string{"b", `{"n":5}`})))
			refused(apply(txn(7, [2]string{"b", `{"n":7}`}, [2]string{"c", `{"n":7.0}`})))
			accepted(apply(txn(8, [2]string{"a", `{"n":6}`}, [2]string{"b", `{"n":5}`})))

			idx := eng.index()
			for value, key := range map[string]string{"5": "b", "6": "a"} {
				keys, err := idx.Get([]byte(value))
				if err != nil {
					t.Fatalf("Get(%s): %v", value, err)
				}
				if len(keys) != 1 || string(keys[0]) != key {
					t.Fatalf("Get(%s) = %q, want only %q", value, keys, key)
				}
			}
			if keys, err := idx.Get([]byte("7")); err != nil || len(keys) != 0 {
				t.Fatalf("Get(7) = %q, %v; a refused transaction must write nothing", keys, err)
			}
			if err := idx.Put([]byte("c"), []byte("5")); err == nil {
				t.Fatal("the engine's index accepted a number another key holds")
			}
		})
	}
}

// TestEngines_UniqueNumericIndexUnorderedCommandKeepsOutcome pins two op sets
// on a unique numeric index that the unordered check accepts: two spellings of
// one number for two keys, and a put of a held number ahead of the delete that
// frees it. A transaction or batch without protocol.CmdFlagOrderedUnique stores
// each set with its index entries, as servers whose index did not refuse a held
// number store it. With the flag each set is a conflict that changes nothing,
// except in a batch of the key-value engine, which has no unique check and
// reads no flag. Update never returns an error.
func TestEngines_UniqueNumericIndexUnorderedCommandKeepsOutcome(t *testing.T) {
	type write struct{ key, value string } // an empty value deletes the key
	sets := map[string]struct {
		seed   string // the document a holds before the command, if any
		writes []write
		before []string // the keys holding 5 when the set is refused
		after  []string // the keys holding 5 when the set is stored
	}{
		"two spellings of one number": {
			writes: []write{{"a", `{"n":5}`}, {"b", `{"n":5.0}`}},
			after:  []string{"a", "b"},
		},
		"put ahead of the delete that frees the number": {
			seed:   `{"n":5}`,
			writes: []write{{"b", `{"n":5}`}, {"a", ""}},
			before: []string{"a"},
			after:  []string{"b"},
		},
	}
	encode := func(putOp, deleteOp byte, writes []write) [][]byte {
		ops := make([][]byte, len(writes))
		for i, w := range writes {
			if w.value == "" {
				ops[i] = mustEncode(protocol.EncodeOp(deleteOp, []byte(w.key), nil, nil, 0))
				continue
			}
			ops[i] = mustEncode(protocol.EncodeOp(putOp, []byte(w.key), []byte(w.value), nil, 0))
		}
		return ops
	}
	transaction := func(writes []write, flags byte) []byte {
		return mustEncode(protocol.EncodeTransactionFlags(nil, encode(protocol.OpMVCCPut, protocol.OpMVCCDelete, writes), nil, flags))
	}
	commands := []struct {
		engine, name string
		encode       func(writes []write, flags byte) []byte
		readsFlag    bool
	}{
		{"kv", "transaction", transaction, true},
		{"kv", "batch", func(writes []write, flags byte) []byte {
			return mustEncode(protocol.EncodeBatchFlags(encode(protocol.OpFSMPut, protocol.OpFSMDelete, writes), flags))
		}, false},
		{"mvcc", "transaction", transaction, true},
		{"mvcc", "batch", func(writes []write, flags byte) []byte {
			return mustEncode(protocol.EncodeBatchFlags(encode(protocol.OpMVCCPut, protocol.OpMVCCDelete, writes), flags))
		}, true},
	}
	for setName, set := range sets {
		for _, command := range commands {
			for flagName, flags := range map[string]byte{"without the flag": 0, "with the flag": protocol.CmdFlagOrderedUnique} {
				t.Run(setName+"/"+command.engine+" "+command.name+"/"+flagName, func(t *testing.T) {
					eng := uniqueNumericEngines(t)[command.engine]
					apply := func(entry sm.Entry) sm.Result {
						t.Helper()
						res, err := eng.apply(entry)
						if err != nil {
							t.Fatalf("Update of entry %d: %v", entry.Index, err)
						}
						return res
					}
					apply(indexCreateEntry(t, 1, "by_n", "n", protocol.IndexCreateOptions{Unique: true, Numeric: true}))
					if set.seed != "" {
						apply(eng.put(2, "a", set.seed))
					}

					res := apply(sm.Entry{Index: 3, Cmd: command.encode(set.writes, flags)})
					_, kind, refused := protocol.DecodeAppErrorKind(res.Data)
					want := set.after
					if command.readsFlag && flags != 0 {
						want = set.before
						if !refused || kind != protocol.AppErrorConflict {
							t.Errorf("result = %+v, want a conflict", res)
						}
					} else if refused {
						t.Errorf("refused with %v, want the set stored", kind)
					}
					keys, err := eng.index().Get([]byte("5"))
					if err != nil {
						t.Fatalf("Get(5): %v", err)
					}
					got := make([]string, len(keys))
					for i, k := range keys {
						got[i] = string(k)
					}
					if !slices.Equal(got, want) {
						t.Errorf("Get(5) = %q, want %q", got, want)
					}
				})
			}
		}
	}
}

// TestHeldNumbersHidden_IteratesNothingAndWritesThrough: on a memory, a file
// and a Pebble batch the wrapper's iterators find no key, committed or pending,
// and report no error, while its writes reach the batch.
func TestHeldNumbersHidden_IteratesNothingAndWritesThrough(t *testing.T) {
	fileStg, err := file.New(t.TempDir())
	if err != nil {
		t.Fatalf("file.New: %v", err)
	}
	pebbleStg, err := pebble.New(&pebble.Config{DataDir: t.TempDir()})
	if err != nil {
		t.Fatalf("pebble.New: %v", err)
	}
	for name, stg := range map[string]storage.Storage{"memory": memory.NewStorage(), "file": fileStg, "pebble": pebbleStg} {
		t.Run(name, func(t *testing.T) {
			defer func() { _ = stg.Close() }()
			// A key at the bound itself is the one an empty range could let in.
			if err := stg.Set([]byte{0}, []byte("committed")); err != nil {
				t.Fatalf("Set: %v", err)
			}
			batch := stg.Batch()
			defer func() { _ = batch.Close() }()
			hidden := heldNumbersHidden{batch}
			if err := hidden.Set([]byte("k"), []byte("pending")); err != nil {
				t.Fatalf("Set through the wrapper: %v", err)
			}
			iter := hidden.NewIterator(&storage.IteratorOptions{LowerBound: []byte("a"), UpperBound: []byte("z")})
			defer func() { _ = iter.Close() }()
			if iter.SeekToFirst() || iter.Valid() {
				t.Errorf("iterator is at %q, want no key", iter.Key())
			}
			if err := iter.Error(); err != nil {
				t.Errorf("iterator error: %v", err)
			}
			if got, err := batch.Get([]byte("k")); err != nil || string(got) != "pending" {
				t.Errorf("batch.Get(k) = %q, %v, want the write", got, err)
			}
		})
	}
}
