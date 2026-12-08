// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Lookup tests for the vector index stats and rebuild queries, the raw
// prefix-exists query, and the vector reads over damaged storage, on both
// engines.

package engine

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/vector"
)

type lookupEngineCase struct {
	name string
	new  func(t *testing.T, stg *memory.MemoryStorage, withIndex bool) Engine
}

func lookupEngineCases() []lookupEngineCase {
	return []lookupEngineCase{
		{"mvcc", func(t *testing.T, stg *memory.MemoryStorage, withIndex bool) Engine {
			var opts []MVCCOption
			if withIndex {
				opts = append(opts, WithMVCCVectorIndex("", nil))
			}
			eng, err := NewMVCCEngine(stg, opts...)
			if err != nil {
				t.Fatalf("NewMVCCEngine: %v", err)
			}
			return eng
		}},
		{"kv", func(t *testing.T, stg *memory.MemoryStorage, withIndex bool) Engine {
			if withIndex {
				return NewKVEngine(stg, WithKVVectorIndex("", nil))
			}
			return NewKVEngine(stg)
		}},
	}
}

func newLookupStorage(t *testing.T) *memory.MemoryStorage {
	t.Helper()
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	return stg
}

func requireInvalidQuery(t *testing.T, what string, err error) {
	t.Helper()
	var iq *InvalidQueryError
	if !errors.As(err, &iq) {
		t.Fatalf("%s: err = %v (%T), want *InvalidQueryError", what, err, err)
	}
}

func TestLookup_VectorQueriesRefusedWithoutAVectorIndex(t *testing.T) {
	for _, tc := range lookupEngineCases() {
		t.Run(tc.name, func(t *testing.T) {
			eng := tc.new(t, newLookupStorage(t), false)
			ctx := context.Background()
			_, err := eng.Lookup(ctx, service.VectorIndexStatsQuery{Namespace: "ns"})
			requireInvalidQuery(t, "VectorIndexStatsQuery", err)
			_, err = eng.Lookup(ctx, service.VectorRebuildQuery{Namespace: "ns"})
			requireInvalidQuery(t, "VectorRebuildQuery", err)
			_, err = eng.Lookup(ctx, service.VectorSearchQuery{Namespace: "ns", Query: []float32{1, 0}, K: 1})
			requireInvalidQuery(t, "VectorSearchQuery", err)
		})
	}
}

func TestLookup_VectorIndexStatsCountsTheLiveIndex(t *testing.T) {
	for _, tc := range lookupEngineCases() {
		t.Run(tc.name, func(t *testing.T) {
			eng := tc.new(t, newLookupStorage(t), true)
			ctx := context.Background()

			_, err := eng.Lookup(ctx, service.VectorIndexStatsQuery{Namespace: "absent"})
			var nf *vector.NamespaceNotFoundError
			if !errors.As(err, &nf) {
				t.Fatalf("stats of an absent namespace: err = %v, want *vector.NamespaceNotFoundError", err)
			}

			createNamespace(t, eng, "ns", 2)
			for id, emb := range map[uint64][]float32{1: {1, 0}, 2: {0, 1}, 3: {1, 1}} {
				applyVectorCmd(t, eng, mustEncodeVector(protocol.EncodeVectorUpsert("ns", 1, protocol.VectorUpsertParams{
					HasID: true, ID: id, Embedding: emb,
				})))
			}
			requireStatsCount(t, eng, "ns", 3)

			applyVectorCmd(t, eng, mustEncodeVector(protocol.EncodeVectorDelete("ns", 2)))
			requireStatsCount(t, eng, "ns", 2)

			// A rebuild from storage keeps the count the live index had.
			if _, err := eng.Lookup(ctx, service.VectorRebuildQuery{Namespace: "ns"}); err != nil {
				t.Fatalf("Lookup(VectorRebuildQuery): %v", err)
			}
			requireStatsCount(t, eng, "ns", 2)
		})
	}
}

func requireStatsCount(t *testing.T, eng Engine, ns string, want int64) {
	t.Helper()
	res, err := eng.Lookup(context.Background(), service.VectorIndexStatsQuery{Namespace: ns})
	if err != nil {
		t.Fatalf("Lookup(VectorIndexStatsQuery): %v", err)
	}
	stats, ok := res.(service.VectorIndexStats)
	if !ok {
		t.Fatalf("stats = %T, want service.VectorIndexStats", res)
	}
	if stats.Count != want {
		t.Fatalf("stats.Count = %d, want %d", stats.Count, want)
	}
}

func TestMVCCLookup_RawPrefixExists(t *testing.T) {
	stg := newLookupStorage(t)
	eng, err := NewMVCCEngine(stg)
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	if err := stg.Set([]byte("raw/alpha/1"), []byte("v")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	ctx := context.Background()
	exists := func(prefixes ...string) bool {
		t.Helper()
		q := &statemachine.RawPrefixExistsQuery{}
		for _, p := range prefixes {
			q.Prefixes = append(q.Prefixes, []byte(p))
		}
		res, err := eng.Lookup(ctx, q)
		if err != nil {
			t.Fatalf("Lookup(RawPrefixExistsQuery %q): %v", prefixes, err)
		}
		found, ok := res.(bool)
		if !ok {
			t.Fatalf("Lookup(RawPrefixExistsQuery) = %T, want bool", res)
		}
		return found
	}

	if !exists("raw/alpha/") {
		t.Fatal("a stored key's prefix reads as absent")
	}
	if exists("raw/beta/") {
		t.Fatal("a prefix with no key reads as present")
	}
	if !exists("raw/beta/", "raw/zeta/", "raw/al") {
		t.Fatal("a match in a later prefix reads as absent")
	}
	if exists() {
		t.Fatal("a query with no prefixes reads as present")
	}
	// The prefix end bound excludes a sibling past the prefix.
	if exists("raw/alpha/1/") {
		t.Fatal("a prefix longer than the stored key reads as present")
	}

	_, err = eng.Lookup(ctx, &statemachine.RawPrefixExistsQuery{Prefixes: [][]byte{[]byte("raw/beta/"), nil}})
	requireInvalidQuery(t, "empty prefix", err)
}

func TestLookup_VectorReadsRefuseDamagedRecords(t *testing.T) {
	for _, tc := range lookupEngineCases() {
		t.Run(tc.name, func(t *testing.T) {
			stg := newLookupStorage(t)
			eng := tc.new(t, stg, true)
			ctx := context.Background()
			createNamespace(t, eng, "ns", 2)
			for id, emb := range map[uint64][]float32{1: {1, 0}, 2: {0, 1}, 3: {1, 1}} {
				applyVectorCmd(t, eng, mustEncodeVector(protocol.EncodeVectorUpsert("ns", 1, protocol.VectorUpsertParams{
					HasID: true, ID: id, Embedding: emb,
				})))
			}

			// A limited scan stops at the limit, in id order.
			res, err := eng.Lookup(ctx, service.VectorScanQuery{Namespace: "ns", Limit: 2})
			if err != nil {
				t.Fatalf("limited scan: %v", err)
			}
			items, ok := res.([]service.VectorScanItem)
			if !ok || len(items) != 2 || items[0].ID != 1 || items[1].ID != 2 {
				t.Fatalf("limited scan = %#v, want ids 1 and 2", res)
			}

			// A record that does not decode is refused by a get and a scan.
			if err := stg.Set(vector.VectorKey("ns", 3), []byte{0xff}); err != nil {
				t.Fatalf("Set: %v", err)
			}
			if _, err := eng.Lookup(ctx, service.VectorGetQuery{Namespace: "ns", ID: 3}); err == nil {
				t.Fatal("get of an undecodable record: err = nil")
			}
			if _, err := eng.Lookup(ctx, service.VectorScanQuery{Namespace: "ns"}); err == nil {
				t.Fatal("scan over an undecodable record: err = nil")
			}
			// The records before it still read.
			if res, err := eng.Lookup(ctx, service.VectorScanQuery{Namespace: "ns", Limit: 2}); err != nil {
				t.Fatalf("scan before the damaged record: %v", err)
			} else if items, _ := res.([]service.VectorScanItem); len(items) != 2 {
				t.Fatalf("scan before the damaged record = %#v", res)
			}

			// A key under the vector prefix whose id is not hex is refused.
			bad := append(vector.VectorPrefix("ns"), []byte("not-hex")...)
			if err := stg.Set(bad, []byte{0}); err != nil {
				t.Fatalf("Set: %v", err)
			}
			if _, err := eng.Lookup(ctx, service.VectorScanQuery{Namespace: "ns", FromID: 4}); err == nil {
				t.Fatal("scan over a non-hex vector id: err = nil")
			}

			// A namespace record that does not decode fails the listing.
			if err := stg.Set(vector.NamespaceKey("broken"), []byte{0xff}); err != nil {
				t.Fatalf("Set: %v", err)
			}
			if _, err := eng.Lookup(ctx, service.VectorNamespaceListQuery{}); err == nil {
				t.Fatal("namespace list over an undecodable record: err = nil")
			}
		})
	}
}
