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
	"cmp"
	"container/heap"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/mvcc"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/vector"
)

// txnSortValuePrefix is how much of each value a sort by value holds: two
// values alike that far are read again to be told apart, so the values of a
// range are never held together, whatever its size.
const txnSortValuePrefix = 256

// txnPage is the keys a sorted or bounded read (protocol.ReadOptions.Ordered)
// answers, in its order. count is every visible key the read matches and
// matched those of them within its revision bounds.
type txnPage struct {
	keys           []string
	count, matched int64
}

// txnPageEntry is one key held for a page and what it sorts by: a version or
// revision, or its value's first txnSortValuePrefix bytes.
type txnPageEntry struct {
	key    string
	number int64
	prefix []byte
}

// txnPageHeap holds the first keys of a read's order, the last of them on
// top to be replaced by one that comes before it. Keys equal on the target
// follow in ascending order of length and then bytes, the order the store
// visits them in, in which a standalone Range leaves them.
type txnPageHeap struct {
	entries []txnPageEntry
	target  byte
	descend bool
	// value reads a key's whole value; err is its first failure.
	value func(key string) ([]byte, error)
	err   error
}

// before reports whether a comes before b in the read's order.
func (h *txnPageHeap) before(a, b txnPageEntry) bool {
	var c int
	switch h.target {
	case protocol.ReadSortKey:
		c = strings.Compare(a.key, b.key)
	case protocol.ReadSortValue:
		c = h.compareValues(a, b)
	default:
		c = cmp.Compare(a.number, b.number)
	}
	if h.descend {
		c = -c
	}
	if c == 0 {
		c = cmp.Or(cmp.Compare(len(a.key), len(b.key)), strings.Compare(a.key, b.key))
	}
	return c < 0
}

// compareValues compares two keys' values, reading them whole only when both
// fill their prefix with the same bytes.
func (h *txnPageHeap) compareValues(a, b txnPageEntry) int {
	if c := strings.Compare(string(a.prefix), string(b.prefix)); c != 0 || len(a.prefix) < txnSortValuePrefix {
		return c
	}
	whole := func(key string) string {
		if h.err != nil {
			return ""
		}
		var v []byte
		v, h.err = h.value(key)
		return string(v)
	}
	return strings.Compare(whole(a.key), whole(b.key))
}

func (h *txnPageHeap) Len() int           { return len(h.entries) }
func (h *txnPageHeap) Less(i, j int) bool { return h.before(h.entries[j], h.entries[i]) }
func (h *txnPageHeap) Swap(i, j int)      { h.entries[i], h.entries[j] = h.entries[j], h.entries[i] }

// Push implements heap.Interface.
func (h *txnPageHeap) Push(x any) {
	if e, ok := x.(txnPageEntry); ok {
		h.entries = append(h.entries, e)
	}
}

// Pop implements heap.Interface.
func (h *txnPageHeap) Pop() any {
	last := len(h.entries) - 1
	e := h.entries[last]
	h.entries = h.entries[:last]
	return e
}

// entry returns kv as the heap holds it.
func (h *txnPageHeap) entry(key string, kv *service.KeyValue) txnPageEntry {
	e := txnPageEntry{key: key}
	switch h.target {
	case protocol.ReadSortVersion:
		e.number = kv.Version
	case protocol.ReadSortCreateRevision:
		e.number = kv.CreateRevision
	case protocol.ReadSortModRevision:
		e.number = kv.ModRevision
	case protocol.ReadSortValue:
		e.prefix = append([]byte(nil), kv.Value[:min(len(kv.Value), txnSortValuePrefix)]...)
	}
	return e
}

// txnOrderedPage selects the keys a sorted or bounded read answers: of those
// it matches, the ones within its revision bounds, the first Limit in its
// order. It works from the keys' metadata, reading values only to sort by
// them, and holds the page's keys alone.
//
// With staged, it selects them before the branch is applied, over the state
// the branch's writes staged ahead of the read will leave: a stored key a
// delete removed is gone, a put of a key still there adds a version at rev,
// and any other put creates its key at rev. It then stops once the keys held
// alone cost more than budget, which only a page past the budget does.
func txnOrderedPage(s *mvcc.Store, batch storage.Batch, rev int64, op protocol.DecodedOp, staged *txnStagedPuts, budget int64) (txnPage, error) {
	ro := op.Read
	page := txnPage{}
	h := &txnPageHeap{target: ro.SortTarget, descend: ro.Descend}
	h.value = func(key string) ([]byte, error) {
		if staged != nil {
			if put, ok := staged.puts.Get(key); ok {
				return put.value, nil
			}
		}
		kvs, _, _, err := s.RangeInBatchAt(batch, rev, []byte(key), nil)
		if err != nil || len(kvs) == 0 {
			return nil, err
		}
		return kvs[0].Value, nil
	}
	var cost int64
	offer := func(key string, kv *service.KeyValue) bool {
		page.count++
		if !ro.Holds(kv.ModRevision, kv.CreateRevision) {
			return true
		}
		page.matched++
		e := h.entry(key, kv)
		switch {
		case ro.Limit == 0 || int64(h.Len()) < ro.Limit:
			heap.Push(h, e)
			cost += service.TxnReplyKVBytes + int64(len(key))
		case h.before(e, h.entries[0]):
			h.entries[0] = e
			heap.Fix(h, 0)
		}
		return h.err == nil && (staged == nil || cost <= budget)
	}

	overwritten := make(map[string]struct{})
	more := true
	err := s.EachLiveInBatch(batch, op.Key, txnReadEnd(op), ro.SortTarget == protocol.ReadSortValue, func(kv *service.KeyValue) bool {
		if statemachine.IsReservedKey(kv.Key) || vector.IsForgedKey(kv.Key) {
			return true
		}
		key := string(kv.Key)
		if staged != nil {
			if staged.deleted(key) {
				return true
			}
			if put, ok := staged.puts.Get(key); ok {
				overwritten[key] = struct{}{}
				kv.ModRevision, kv.Version, kv.Value = rev, kv.Version+put.writes, put.value
			}
		}
		more = offer(key, kv)
		return more
	})
	if err != nil {
		return txnPage{}, err
	}
	if staged != nil && more {
		staged.ascendRead(op, func(key string, put txnStagedPut) bool {
			if _, ok := overwritten[key]; ok {
				return true
			}
			return offer(key, &service.KeyValue{CreateRevision: rev, ModRevision: rev, Version: put.writes, Value: put.value})
		})
	}
	page.keys = make([]string, h.Len())
	for i := len(page.keys) - 1; i >= 0; i-- {
		if e, ok := heap.Pop(h).(txnPageEntry); ok {
			page.keys[i] = e.key
		}
	}
	if h.err != nil {
		return txnPage{}, h.err
	}
	return page, nil
}

// chargeOrdered is chargeShaped for a read that sorts or bounds its keys:
// the page it will answer is selected as the read selects it, over the puts
// and deletes staged ahead of it, and only that page is charged.
func (p *txnStagedPuts) chargeOrdered(s *mvcc.Store, batch storage.Batch, rev int64, read protocol.DecodedOp, total int64) (int64, error) {
	page, err := txnOrderedPage(s, batch, rev, read, p, service.MaxReplyBytes-total)
	if err != nil {
		return total, err
	}
	for _, key := range page.keys {
		put, isStaged := p.puts.Get(key)
		switch {
		case read.Read.KeysOnly:
			total += service.TxnReplyKVBytes + int64(len(key))
		case isStaged:
			total += put.bytes
		default:
			n, err := txnStoredEntryBytes(s, batch, rev, key)
			if err != nil {
				return total, err
			}
			total += n
		}
		if total > service.MaxReplyBytes {
			return total, nil
		}
	}
	return total, nil
}

// txnReadOrdered answers a read that sorts or bounds its keys: the page of
// keys txnOrderedPage selects, in its order, without values for keys-only.
// Its Deleted is the keys within the bounds, before the limit.
func txnReadOrdered(s *mvcc.Store, batch storage.Batch, rev int64, op protocol.DecodedOp) (protocol.TxnReadResult, int64, error) {
	page, err := txnOrderedPage(s, batch, rev, op, nil, 0)
	if err != nil {
		return protocol.TxnReadResult{}, 0, err
	}
	kvs, err := txnReadKeys(s, batch, rev, page.keys, op.Read.KeysOnly)
	if err != nil {
		return protocol.TxnReadResult{}, 0, err
	}
	return protocol.TxnReadResult{Kvs: kvs, Count: page.count}, page.matched, nil
}
