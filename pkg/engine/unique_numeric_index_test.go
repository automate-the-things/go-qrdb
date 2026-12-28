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
	"testing"

	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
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
