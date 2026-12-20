// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"testing"

	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// keyOrderValues are text values the version-0 encoding confuses: "a" against
// values that extend it with a byte below ':' and with ':' itself, and a value
// holding a zero byte.
var keyOrderValues = []string{"a", "a1", "a/x", "a:b", "a\x00b"}

// keyOrderRecords returns, for each of keyOrderValues, a record key and its
// JSON body {"n": value}.
func keyOrderRecords(t *testing.T) map[string]string {
	t.Helper()
	records := make(map[string]string, len(keyOrderValues))
	for i, v := range keyOrderValues {
		body, err := json.Marshal(map[string]string{"n": v})
		if err != nil {
			t.Fatalf("marshal %q: %v", v, err)
		}
		records[fmt.Sprintf("doc-%d", i)] = string(body)
	}
	return records
}

// fullScanAnswer is what a scan of the records themselves answers for the
// value range [start, end): each value in range, with the keys holding it.
// A nil bound is open.
func fullScanAnswer(start, end []byte) map[string][]string {
	want := make(map[string][]string)
	for i, v := range keyOrderValues {
		if start != nil && v < string(start) {
			continue
		}
		if end != nil && v >= string(end) {
			continue
		}
		want[v] = append(want[v], fmt.Sprintf("doc-%d", i))
	}
	return want
}

// indexAnswer is what the index by_n answers for the value range [start, end).
func indexAnswer(t *testing.T, eng valueTypeEngine, start, end []byte) map[string][]string {
	t.Helper()
	got, err := eng.Lookup(context.Background(), index.IndexScanRequest{
		IndexName: "by_n",
		Start:     start,
		End:       end,
	})
	if err != nil {
		t.Fatalf("index scan [%q, %q): %v", start, end, err)
	}
	answer := make(map[string][]string)
	for term, keys := range got.(map[string][][]byte) {
		for _, k := range keys {
			answer[term] = append(answer[term], string(k))
		}
		slices.Sort(answer[term])
	}
	return answer
}

// wantAnswersEqualFullScan fails unless the index answers, for the whole
// range and for each value alone, what a scan of the records answers.
func wantAnswersEqualFullScan(t *testing.T, eng valueTypeEngine, when string) {
	t.Helper()
	ranges := [][2][]byte{{nil, nil}}
	for _, v := range keyOrderValues {
		ranges = append(ranges, [2][]byte{[]byte(v), []byte(v + "\x00")})
	}
	for _, r := range ranges {
		want := fullScanAnswer(r[0], r[1])
		if got := indexAnswer(t, eng, r[0], r[1]); !maps.EqualFunc(got, want, slices.Equal[[]string]) {
			t.Errorf("%s: index answers %q for [%q, %q), a scan of the records answers %q",
				when, got, r[0], r[1], want)
		}
	}
}

// TestHandleIndexCreate_KeyOrderRebuilds: an index stored at text encoding 0
// is rebuilt from its records by a create at index.TextEncodingVersion, and
// then answers what a scan of the records answers; repeating that create
// keeps the answers.
func TestHandleIndexCreate_KeyOrderRebuilds(t *testing.T) {
	for name, c := range valueTypeEngines(t) {
		t.Run(name, func(t *testing.T) {
			applyIndexCreate(t, c.eng, 1, protocol.IndexCreateOptions{Catalog: true})
			var puts []sm.Entry
			next := uint64(2)
			for key, body := range keyOrderRecords(t) {
				puts = append(puts, c.put(next, key, body))
				next++
			}
			if err := c.eng.Update(context.Background(), puts, make([]sm.Result, len(puts))); err != nil {
				t.Fatalf("put: %v", err)
			}

			applyIndexCreate(t, c.eng, next, protocol.IndexCreateOptions{KeyOrder: true, Catalog: true})
			wantAnswersEqualFullScan(t, c.eng, "after a key-order re-create")

			applyIndexCreate(t, c.eng, next+1, protocol.IndexCreateOptions{KeyOrder: true, Catalog: true})
			wantAnswersEqualFullScan(t, c.eng, "after a repeated key-order create")
		})
	}
}

// wantTextEncoding fails unless eng serves catalogIdx at text encoding want.
func wantTextEncoding(t *testing.T, eng *MVCCEngine, want int) {
	t.Helper()
	eng.indexMu.RLock()
	idx, ok := eng.indexes[catalogIdx]
	eng.indexMu.RUnlock()
	if !ok {
		t.Fatal("the index is not served")
	}
	if got := index.TextEncodingOf(idx); got != want {
		t.Fatalf("text encoding = %d, want %d", got, want)
	}
}

// TestMVCCEngine_IndexTextEncodingSurvivesReopen: the catalog record keeps
// the text encoding of the create that wrote it, so an index recorded at
// encoding 0 is restored at 0 -- never read in the new encoding before a
// create rebuilds it -- and one recorded at index.TextEncodingVersion is
// restored at that version.
func TestMVCCEngine_IndexTextEncodingSurvivesReopen(t *testing.T) {
	for _, keyOrder := range []bool{false, true} {
		t.Run(fmt.Sprintf("KeyOrder=%t", keyOrder), func(t *testing.T) {
			want := 0
			if keyOrder {
				want = index.TextEncodingVersion
			}
			stg := memory.NewStorage()
			t.Cleanup(func() { _ = stg.Close() })
			eng := openCatalogEngine(t, stg)
			if err := eng.Update(context.Background(), []sm.Entry{
				catalogCreate(t, 1, protocol.IndexCreateOptions{KeyOrder: keyOrder}),
			}, make([]sm.Result, 1)); err != nil {
				t.Fatalf("create: %v", err)
			}
			wantTextEncoding(t, eng, want)
			wantTextEncoding(t, reopenCatalogEngine(t, eng, stg), want)
		})
	}
}
