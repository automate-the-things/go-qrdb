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
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// orderedModel is the page a sorted or bounded read answers and the keys
// within its bounds, taken from every key of the range by a whole sort.
func orderedModel(all []*kv.KeyValue, ro protocol.ReadOptions) ([]*kv.KeyValue, int64) {
	var page []*kv.KeyValue
	for _, k := range all {
		if ro.Holds(k.ModRevision, k.CreateRevision) {
			page = append(page, k)
		}
	}
	slices.SortFunc(page, func(a, b *kv.KeyValue) int {
		var c int
		switch ro.SortTarget {
		case protocol.ReadSortKey:
			c = bytes.Compare(a.Key, b.Key)
		case protocol.ReadSortVersion:
			c = cmp.Compare(a.Version, b.Version)
		case protocol.ReadSortCreateRevision:
			c = cmp.Compare(a.CreateRevision, b.CreateRevision)
		case protocol.ReadSortModRevision:
			c = cmp.Compare(a.ModRevision, b.ModRevision)
		case protocol.ReadSortValue:
			c = bytes.Compare(a.Value, b.Value)
		}
		if ro.Descend {
			c = -c
		}
		return cmp.Or(c, cmp.Compare(len(a.Key), len(b.Key)), bytes.Compare(a.Key, b.Key))
	})
	matched := int64(len(page))
	if ro.Limit > 0 && matched > ro.Limit {
		page = page[:ro.Limit]
	}
	return page, matched
}

// TestMVCC_TxnOrderedReadMatchesAWholeSort pins that a read carrying a sort
// or revision bounds answers what sorting every key of its range whole would:
// for each target, direction, bound and limit, over keys tied on the target,
// values alike past the prefix a sort holds, and the puts and deletes the
// branch staged ahead of it. Its count is every key of the range, and it
// reports the keys within its bounds.
func TestMVCC_TxnOrderedReadMatchesAWholeSort(t *testing.T) {
	eng := newReadOptionsEngine(t)
	long := strings.Repeat("p", txnSortValuePrefix)
	applyMVCCEntries(t, eng, []sm.Entry{
		mvccPutEntry(5, []byte("b"), []byte(long+"2"), 0),
		mvccPutEntry(6, []byte("d"), []byte(long+"1"), 0),
		mvccPutEntry(7, []byte("e"), []byte(long), 0),
		mvccPutEntry(8, []byte("ad"), []byte(long+"1"), 0),
		mvccPutEntry(9, []byte("gone"), []byte("x"), 0),
	})
	mid := mvccRevision(t, eng) - 3

	ops := [][]byte{
		extOp(t, protocol.OpMVCCPut, "aa", "staged", "", 0),
		extOp(t, protocol.OpMVCCPut, "new", long+"3", "", 0),
		extOp(t, protocol.OpMVCCDelete, "gone", "", "", 0),
		extOp(t, protocol.OpMVCCRange, "a", "", "z", 0),
	}
	const writes = 4
	var reads []protocol.ReadOptions
	for target := protocol.ReadSortKey; target <= protocol.ReadSortValue; target++ {
		for _, descend := range []bool{false, true} {
			for _, bounds := range []protocol.ReadOptions{
				{}, {MinModRevision: mid}, {MaxModRevision: mid}, {MinCreateRevision: mid}, {MaxCreateRevision: mid},
			} {
				for _, limit := range []int64{0, 1, 3, 50} {
					ro := bounds
					ro.SortTarget, ro.Descend, ro.Limit = target, descend, limit
					ro.KeysOnly = limit == 3
					if ro.Ordered() {
						reads = append(reads, ro)
						ops = append(ops, shapedOp(protocol.OpMVCCRange, "a", "z", ro))
					}
				}
			}
		}
	}
	_, r := applyExtTxn(t, eng, 10, nil, ops, nil)
	if !r.Succeeded || len(r.Ops) != len(ops) {
		t.Fatalf("succeeded %v with %d answers, want %d", r.Succeeded, len(r.Ops), len(ops))
	}
	all := r.Ops[writes-1].Kvs
	if len(all) != 8 {
		t.Fatalf("the range holds %d keys, want 8", len(all))
	}
	for i, ro := range reads {
		got := r.Ops[writes+i]
		want, matched := orderedModel(all, ro)
		if got.Count != int64(len(all)) || got.Deleted != matched || len(got.Kvs) != len(want) {
			t.Fatalf("%+v: %d keys, count %d, %d within the bounds; want %d, %d, %d",
				ro, len(got.Kvs), got.Count, got.Deleted, len(want), len(all), matched)
		}
		for j, have := range got.Kvs {
			value := want[j].Value
			if ro.KeysOnly {
				value = nil
			}
			if !bytes.Equal(have.Key, want[j].Key) || !bytes.Equal(have.Value, value) ||
				have.ModRevision != want[j].ModRevision || have.CreateRevision != want[j].CreateRevision || have.Version != want[j].Version {
				t.Fatalf("%+v: key %d is %q at mod %d, want %q at mod %d", ro, j, have.Key, have.ModRevision, want[j].Key, want[j].ModRevision)
			}
		}
	}
}

// TestMVCC_TxnOrderedReadIsChargedItsPage pins that a sorted or bounded read
// is charged the page it answers and not its range: over values that
// together pass service.MaxReplyBytes it answers a page that fits, chosen
// over the state the branch's own writes leave, and is refused, with nothing
// written, when the page itself does not fit.
func TestMVCC_TxnOrderedReadIsChargedItsPage(t *testing.T) {
	big := strings.Repeat("v", 1<<20)
	// Five large values k0 to k4, then five small ones z0 to z4.
	newEngine := func(t *testing.T) *MVCCEngine {
		t.Helper()
		eng := newTxnFaultEngine(t, newMemoryBacked(t))
		var entries []sm.Entry
		for i := range 5 {
			entries = append(entries, mvccPutEntry(uint64(3+i), fmt.Appendf(nil, "k%d", i), []byte(big), 0))
		}
		for i := range 5 {
			entries = append(entries, mvccPutEntry(uint64(8+i), fmt.Appendf(nil, "z%d", i), []byte("s"), 0))
		}
		applyMVCCEntries(t, eng, entries)
		return eng
	}
	read := func(ro protocol.ReadOptions) []byte { return shapedOp(protocol.OpMVCCRange, "k", "{", ro) }
	putSmall := func(t *testing.T) [][]byte {
		var ops [][]byte
		for i := range 5 {
			ops = append(ops, extOp(t, protocol.OpMVCCPut, fmt.Sprintf("z%d", i), "s2", "", 0))
		}
		return ops
	}
	created := newTxnFaultEngine(t, newMemoryBacked(t))
	firstSmall := mvccRevision(t, created) + 6

	cases := []struct {
		name    string
		writes  func(t *testing.T) [][]byte
		read    protocol.ReadOptions
		refused bool
		first   string
	}{
		{"one large value", nil, protocol.ReadOptions{SortTarget: protocol.ReadSortModRevision, Limit: 1}, false, "k0"},
		{"newest page", nil, protocol.ReadOptions{SortTarget: protocol.ReadSortCreateRevision, Descend: true, Limit: 5}, false, "z4"},
		{"bounded to the small", nil, protocol.ReadOptions{MinModRevision: firstSmall}, false, "z0"},
		{"keys only by value", nil, protocol.ReadOptions{SortTarget: protocol.ReadSortValue, Descend: true, KeysOnly: true}, false, "k0"},
		{"every value", nil, protocol.ReadOptions{Descend: true}, true, ""},
		{"oldest page", nil, protocol.ReadOptions{SortTarget: protocol.ReadSortCreateRevision, Limit: 5}, true, ""},
		{"most written first", putSmall, protocol.ReadOptions{SortTarget: protocol.ReadSortVersion, Descend: true, Limit: 5}, false, "z0"},
		{"least written first", putSmall, protocol.ReadOptions{SortTarget: protocol.ReadSortVersion, Limit: 5}, true, ""},
		{"staged by value", func(t *testing.T) [][]byte {
			return [][]byte{extOp(t, protocol.OpMVCCPut, "k4", "zz", "", 0), extOp(t, protocol.OpMVCCPut, "k5", "zy", "", 0)}
		}, protocol.ReadOptions{SortTarget: protocol.ReadSortValue, Descend: true, Limit: 5}, false, "k4"},
		{"large keys deleted", func(t *testing.T) [][]byte {
			return [][]byte{extOp(t, protocol.OpMVCCDelete, "k", "", "l", 0)}
		}, protocol.ReadOptions{SortTarget: protocol.ReadSortCreateRevision}, false, "z0"},
		{"large values staged", func(t *testing.T) [][]byte {
			var ops [][]byte
			for i := range 5 {
				ops = append(ops, extOp(t, protocol.OpMVCCPut, fmt.Sprintf("n%d", i), big, "", 0))
			}
			return ops
		}, protocol.ReadOptions{SortTarget: protocol.ReadSortModRevision, Descend: true, Limit: 5}, true, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			eng := newEngine(t)
			before := mvccRevision(t, eng)
			ops := [][]byte{extOp(t, protocol.OpMVCCPut, "a-write", "v", "", 0)}
			if tc.writes != nil {
				ops = append(ops, tc.writes(t)...)
			}
			res, err := runExtTxnRaw(t, eng, 13, nil, append(ops, read(tc.read)), nil)
			if err != nil {
				t.Fatalf("Update: %v", err)
			}
			if tc.refused {
				assertTxnReadRefused(t, res)
				if got := mvccRevision(t, eng); got != before {
					t.Fatalf("revision = %d, want %d: a refused transaction wrote", got, before)
				}
				return
			}
			r, err := protocol.DecodeTxnResult(res.Data)
			if err != nil {
				t.Fatalf("result %q: %v", res.Data[:min(len(res.Data), 16)], err)
			}
			if got := kvKeys(r.Ops[len(ops)]); len(got) == 0 || got[0] != tc.first {
				t.Fatalf("page = %q, want it to begin with %s", got, tc.first)
			}
		})
	}
}

// TestMVCC_TxnOrderedReadOfKeysPastTheReplyIsRefused pins that a sorted read
// whose keys alone pass the reply bound is refused, stored or staged.
func TestMVCC_TxnOrderedReadOfKeysPastTheReplyIsRefused(t *testing.T) {
	keys := make([]string, service.MaxReplyBytes/60000+1)
	for i := range keys {
		keys[i] = fmt.Sprintf("k%03d", i) + strings.Repeat("k", 60000)
	}
	read := shapedOp(protocol.OpMVCCRange, "k", "l", protocol.ReadOptions{Descend: true, KeysOnly: true})
	t.Run("staged", func(t *testing.T) {
		eng := newTxnFaultEngine(t, newMemoryBacked(t))
		var ops [][]byte
		for _, key := range keys {
			ops = append(ops, extOp(t, protocol.OpMVCCPut, key, "v", "", 0))
		}
		res, err := runExtTxnRaw(t, eng, 3, nil, append(ops, read), nil)
		if err != nil {
			t.Fatalf("Update: %v", err)
		}
		assertTxnReadRefused(t, res)
	})
	t.Run("stored", func(t *testing.T) {
		eng := newTxnFaultEngine(t, newMemoryBacked(t))
		for i, key := range keys {
			applyMVCCEntries(t, eng, []sm.Entry{mvccPutEntry(uint64(3+i), []byte(key), []byte("v"), 0)})
		}
		res, err := runExtTxnRaw(t, eng, uint64(3+len(keys)), nil, [][]byte{read}, nil)
		if err != nil {
			t.Fatalf("Update: %v", err)
		}
		assertTxnReadRefused(t, res)
	})
}

// TestMVCC_TxnOrderedReadEveryReadFaultIsFatal fails, in turn, each read a
// sorted read makes, the whole values it reads again to tell equal prefixes
// apart included: each fault fails Update with it.
func TestMVCC_TxnOrderedReadEveryReadFaultIsFatal(t *testing.T) {
	long := strings.Repeat("p", txnSortValuePrefix)
	ops := [][]byte{
		extOp(t, protocol.OpMVCCPut, "a0", long+"2", "", 0),
		shapedOp(protocol.OpMVCCRange, "a", "e", protocol.ReadOptions{SortTarget: protocol.ReadSortValue, Descend: true, Limit: 2}),
	}
	faults := 0
	for pass := 0; ; pass++ {
		if pass > 1000 {
			t.Fatal("the transaction still faults after 1000 reads")
		}
		stg := &mvccReadFaultAfter{Storage: newMemoryBacked(t)}
		eng := newTxnFaultEngine(t, stg)
		applyMVCCEntries(t, eng, []sm.Entry{
			mvccPutEntry(3, []byte("c"), []byte(long+"1"), 0),
			mvccPutEntry(4, []byte("d"), []byte(long+"3"), 0),
		})

		stg.armed, stg.pass = true, pass
		res, err := runExtTxnRaw(t, eng, 10, nil, ops, nil)
		stg.armed = false

		if err != nil {
			if !errors.Is(err, errMVCCReadFault) {
				t.Fatalf("read %d faulted: Update = %v, want the read fault propagated", pass, err)
			}
			faults++
			continue
		}
		r, derr := protocol.DecodeTxnResult(res.Data)
		if derr != nil {
			t.Fatalf("decode transaction result: %v", derr)
		}
		// vb and va sort above every long value.
		wantKeys(t, "the read with no fault", r.Ops[1], 5, "b", "a")
		break
	}
	if faults == 0 {
		t.Fatal("no read was faulted")
	}
}
