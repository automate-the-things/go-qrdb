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
	"bytes"
	"cmp"
	"container/heap"
	"errors"
	"fmt"
	"strings"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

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

// txnWork is what one entry's sorted and bounded reads and keeping puts have
// cost so far: the keys they visited and the value bytes they read. Both are
// counts of the state and the entry alone, never of the order a sort compares
// keys in, so every replica crosses a bound at the same key.
type txnWork struct {
	keys, bytes int64
}

// charge adds keys visited and value bytes read, and answers a txnLimitError
// once either passes its bound for the entry.
func (w *txnWork) charge(keys, read int64) error {
	w.keys += keys
	w.bytes += read
	switch {
	case w.keys > service.MaxTxnVisitedKeys:
		return &txnLimitError{which: protocol.TxnLimitVisitedKeys, limit: service.MaxTxnVisitedKeys, need: w.keys}
	case w.bytes > service.MaxTxnReadBytes:
		return &txnLimitError{which: protocol.TxnLimitReadBytes, limit: service.MaxTxnReadBytes, need: w.bytes}
	}
	return nil
}

// txnLimitError is a transaction crossing a fixed bound of the apply path,
// decided before any of its writes is staged. It refuses the transaction
// (txnLimitRefusal) and never fails the apply.
type txnLimitError struct {
	which       protocol.TxnLimit
	limit, need int64
}

// Error describes the bound crossed.
func (e *txnLimitError) Error() string {
	return fmt.Sprintf("mvcc: transaction %s: at least %d, past the limit of %d", e.which, e.need, e.limit)
}

// txnLimitRefusal is the refusal result of a txnLimitError, and false for
// any other error.
func txnLimitRefusal(err error) (sm.Result, bool) {
	var limit *txnLimitError
	if !errors.As(err, &limit) {
		return sm.Result{}, false
	}
	return sm.Result{Data: protocol.EncodeTxnLimitRefusal(limit.which, limit.limit, limit.need)}, true
}

// txnPageEntry is one key held for a page and what it sorts by: a version or
// revision, or its value's first txnSortValuePrefix bytes. whole is the value
// once a comparison of equal prefixes read it.
type txnPageEntry struct {
	key       string
	number    int64
	prefix    []byte
	whole     []byte
	haveWhole bool
}

// txnPageHeap holds the first keys of a read's order, the last of them on
// top to be replaced by one that comes before it. Keys equal on the target
// follow in ascending order of length and then bytes, the order the store
// visits them in, in which a standalone Range leaves them.
type txnPageHeap struct {
	entries []*txnPageEntry
	target  byte
	descend bool
	// value reads a key's whole value; err is its first failure.
	value func(key string) ([]byte, error)
	err   error
}

// before reports whether a comes before b in the read's order.
func (h *txnPageHeap) before(a, b *txnPageEntry) bool {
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
// fill their prefix with the same bytes, and each at most once: a value read
// stays with its key for as long as the heap holds it.
func (h *txnPageHeap) compareValues(a, b *txnPageEntry) int {
	if c := bytes.Compare(a.prefix, b.prefix); c != 0 || len(a.prefix) < txnSortValuePrefix {
		return c
	}
	whole := func(e *txnPageEntry) []byte {
		if !e.haveWhole && h.err == nil {
			e.whole, h.err = h.value(e.key)
			e.haveWhole = h.err == nil
		}
		return e.whole
	}
	return bytes.Compare(whole(a), whole(b))
}

func (h *txnPageHeap) Len() int           { return len(h.entries) }
func (h *txnPageHeap) Less(i, j int) bool { return h.before(h.entries[j], h.entries[i]) }
func (h *txnPageHeap) Swap(i, j int)      { h.entries[i], h.entries[j] = h.entries[j], h.entries[i] }

// Push implements heap.Interface.
func (h *txnPageHeap) Push(x any) {
	if e, ok := x.(*txnPageEntry); ok {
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
func (h *txnPageHeap) entry(key string, kv *service.KeyValue) *txnPageEntry {
	e := &txnPageEntry{key: key}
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
// It selects them before the branch is applied, over the state the branch's
// writes staged ahead of the read will leave: a stored key a delete removed
// is gone, a put of a key still there adds a version at rev, and any other
// put creates its key at rev. It stops once the keys held alone cost more
// than budget, which only a page past the budget does, and with a
// txnLimitError once the entry's work passes its bounds: every key visited is
// charged to staged.work, and so is every stored value a sort by value reads,
// twice when it fills its prefix and a tie may read it again.
func txnOrderedPage(s *mvcc.Store, batch storage.Batch, rev int64, op protocol.DecodedOp, staged *txnStagedPuts, budget int64) (txnPage, error) {
	ro := op.Read
	page := txnPage{}
	h := &txnPageHeap{target: ro.SortTarget, descend: ro.Descend}
	h.value = func(key string) ([]byte, error) {
		if put, ok := staged.puts.Get(key); ok {
			return put.value, nil
		}
		kvs, _, _, err := s.RangeInBatchAt(batch, rev, []byte(key), nil)
		if err != nil || len(kvs) == 0 {
			return nil, err
		}
		return kvs[0].Value, nil
	}
	var cost int64
	offer := func(key string, kv *service.KeyValue, stored bool) bool {
		page.count++
		if !ro.Holds(kv.ModRevision, kv.CreateRevision) {
			return true
		}
		page.matched++
		if stored && ro.SortTarget == protocol.ReadSortValue {
			if kv.Value, h.err = h.value(key); h.err != nil {
				return false
			}
			read := int64(len(kv.Value))
			if read >= txnSortValuePrefix {
				read *= 2
			}
			if h.err = staged.work.charge(0, read); h.err != nil {
				return false
			}
		}
		e := h.entry(key, kv)
		switch {
		case ro.Limit == 0 || int64(h.Len()) < ro.Limit:
			heap.Push(h, e)
			cost += service.TxnReplyKVBytes + int64(len(key))
		case h.before(e, h.entries[0]):
			h.entries[0] = e
			heap.Fix(h, 0)
		}
		return h.err == nil && cost <= budget
	}

	overwritten := make(map[string]struct{})
	more := true
	err := s.EachLiveInBatch(batch, op.Key, txnReadEnd(op), false, func(kv *service.KeyValue) bool {
		if h.err = staged.work.charge(1, 0); h.err != nil {
			return false
		}
		if statemachine.IsReservedKey(kv.Key) || vector.IsForgedKey(kv.Key) {
			return true
		}
		key := string(kv.Key)
		if staged.deleted(key) {
			return true
		}
		put, isStaged := staged.puts.Get(key)
		if isStaged {
			overwritten[key] = struct{}{}
			kv.ModRevision, kv.Version, kv.Value = rev, kv.Version+put.writes, put.value
		}
		more = offer(key, kv, !isStaged)
		return more
	})
	if err != nil {
		return txnPage{}, err
	}
	if h.err == nil && more {
		staged.ascendRead(op, func(key string, put txnStagedPut) bool {
			if h.err = staged.work.charge(1, 0); h.err != nil {
				return false
			}
			if _, ok := overwritten[key]; ok {
				return true
			}
			return offer(key, &service.KeyValue{CreateRevision: rev, ModRevision: rev, Version: put.writes, Value: put.value}, false)
		})
	}
	if h.err != nil {
		return txnPage{}, h.err
	}
	page.keys = make([]string, h.Len())
	for i := len(page.keys) - 1; i >= 0; i-- {
		if e, ok := heap.Pop(h).(*txnPageEntry); ok {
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
// The page is kept in p.pages
// for the read to answer from.
func (p *txnStagedPuts) chargeOrdered(s *mvcc.Store, batch storage.Batch, rev int64, read protocol.DecodedOp, total int64) (int64, error) {
	page, err := txnOrderedPage(s, batch, rev, read, p, service.MaxReplyBytes-total)
	if err != nil {
		return total, err
	}
	p.pages = append(p.pages, page)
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
