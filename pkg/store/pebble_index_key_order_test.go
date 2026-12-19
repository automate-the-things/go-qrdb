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

package store

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// TestPebbleStateMachine_IndexCreate_KeyOrderRebuilds holds the third
// index-applying state machine to the rule the engines keep: an index stored
// at text encoding 0 is rebuilt from its records by a create at
// index.TextEncodingVersion, after which it answers, for the whole range and
// for each value alone, what a scan of the records answers -- "a" no longer
// shares its entries with "a:b". Repeating the create keeps the answers.
func TestPebbleStateMachine_IndexCreate_KeyOrderRebuilds(t *testing.T) {
	s := openExtendedStore(t)
	values := []string{"a", "a1", "a/x", "a:b", "a\x00b"}

	create := func(entry uint64, keyOrder bool) {
		t.Helper()
		cmd := mustEncode(protocol.EncodeIndexCreateOpts("by_n", "n", protocol.IndexCreateOptions{KeyOrder: keyOrder}))
		results := applyExtEntries(t, s, []sm.Entry{{Index: entry, Cmd: cmd}})
		if _, _, refused := protocol.DecodeIndexOwnershipError(results[0].Data); refused {
			t.Fatalf("create at entry %d was refused", entry)
		}
	}
	answer := func(start, end []byte) map[string][]string {
		t.Helper()
		got, err := s.Lookup(context.Background(), index.IndexScanRequest{IndexName: "by_n", Start: start, End: end})
		if err != nil {
			t.Fatalf("index scan [%q, %q): %v", start, end, err)
		}
		out := make(map[string][]string)
		for term, keys := range got.(map[string][][]byte) {
			for _, k := range keys {
				out[term] = append(out[term], string(k))
			}
			slices.Sort(out[term])
		}
		return out
	}
	fullScan := func(start, end []byte) map[string][]string {
		out := make(map[string][]string)
		for i, v := range values {
			if (start == nil || v >= string(start)) && (end == nil || v < string(end)) {
				out[v] = append(out[v], fmt.Sprintf("doc/%d", i))
			}
		}
		return out
	}

	create(1, false)
	var puts []sm.Entry
	for i, v := range values {
		body, err := json.Marshal(map[string]string{"n": v})
		if err != nil {
			t.Fatalf("marshal %q: %v", v, err)
		}
		puts = append(puts, sm.Entry{
			Index: uint64(2 + i),
			Cmd:   mustEncode(kv.EncodePut([]byte(fmt.Sprintf("doc/%d", i)), body)),
		})
	}
	applyExtEntries(t, s, puts)

	ranges := [][2][]byte{{nil, nil}}
	for _, v := range values {
		ranges = append(ranges, [2][]byte{[]byte(v), []byte(v + "\x00")})
	}
	for _, entry := range []uint64{10, 11} {
		create(entry, true)
		for _, r := range ranges {
			want := fullScan(r[0], r[1])
			if got := answer(r[0], r[1]); !maps.EqualFunc(got, want, slices.Equal[[]string]) {
				t.Errorf("key-order create at entry %d: index answers %q for [%q, %q), "+
					"a scan of the records answers %q", entry, got, r[0], r[1], want)
			}
		}
	}
}
