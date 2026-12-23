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

//go:build qrdb_etcd && !integration

package etcd

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"

	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/mvcc"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// valueCountingMVCC is the production MVCC service with a count of the
// values its range reads returned.
type valueCountingMVCC struct {
	service.MVCCKVServicer
	values int64
}

func (c *valueCountingMVCC) count(kvs []*service.KeyValue) {
	for _, kv := range kvs {
		if kv.Value != nil {
			c.values++
		}
	}
}

func (c *valueCountingMVCC) Range(ctx context.Context, start, end []byte, opts ...service.RangeOption) ([]*service.KeyValue, int64, int64, error) {
	kvs, count, rev, err := c.MVCCKVServicer.Range(ctx, start, end, opts...)
	c.count(kvs)
	return kvs, count, rev, err
}

func (c *valueCountingMVCC) RangeWithConsistency(ctx context.Context, start, end []byte, opts consistency.ReadOptions, rangeOpts ...service.RangeOption) ([]*service.KeyValue, int64, int64, error) {
	kvs, count, rev, err := c.MVCCKVServicer.RangeWithConsistency(ctx, start, end, opts, rangeOpts...)
	c.count(kvs)
	return kvs, count, rev, err
}

// newPageStack is a txnStack over the real MVCC engine with N keys
// page/k000.. written, whose range reads count the values the store
// returned.
func newPageStack(t *testing.T, n int) (*txnStack, *valueCountingMVCC) {
	t.Helper()
	st := newTxnStack(t)
	for i := 0; i < n; i++ {
		st.put(t, fmt.Sprintf("page/k%03d", i), fmt.Sprintf("value-%03d", i))
	}
	counter := &valueCountingMVCC{MVCCKVServicer: st.kv.mvccSvc}
	st.kv.mvccSvc = counter
	return st, counter
}

// TestRange_PageHoldsThePageValues pages a range of N keys through the
// listener's Range in pages of L keys and proves each page's read returned
// the values of the L keys it answers, not of the N in the range, while the
// answer -- keys, values, count, more and one revision -- is the whole
// range's (etcd-range-page-memory).
func TestRange_PageHoldsThePageValues(t *testing.T) {
	const n, limit = 50, 7
	for _, serializable := range []bool{false, true} {
		t.Run(fmt.Sprintf("serializable=%t", serializable), func(t *testing.T) {
			st, counter := newPageStack(t, n)
			ctx := context.Background()
			end := []byte("page0")

			var got []string
			var rev int64
			key := []byte("page/")
			for pages := 0; ; pages++ {
				if pages > n {
					t.Fatal("paging did not end")
				}
				before := counter.values
				resp, err := st.kv.Range(ctx, &pb.RangeRequest{
					Key: key, RangeEnd: end, Limit: limit, Revision: rev, Serializable: serializable,
				})
				if err != nil {
					t.Fatalf("Range page %d: %v", pages, err)
				}
				if read := counter.values - before; read != int64(len(resp.Kvs)) || read > limit {
					t.Fatalf("page %d: store returned %d values for %d keys; want the page's, at most %d", pages, read, len(resp.Kvs), limit)
				}
				if rev == 0 {
					rev = resp.Header.Revision
				} else if resp.Header.Revision != rev {
					t.Fatalf("page %d at revision %d; want %d", pages, resp.Header.Revision, rev)
				}
				if want := int64(n - len(got)); resp.Count != want {
					t.Fatalf("page %d count = %d; want %d", pages, resp.Count, want)
				}
				for _, kv := range resp.Kvs {
					if want := "value-" + string(kv.Key[len("page/k"):]); string(kv.Value) != want {
						t.Fatalf("%s = %q; want %q", kv.Key, kv.Value, want)
					}
					got = append(got, string(kv.Key))
				}
				if wantMore := len(got) < n; resp.More != wantMore {
					t.Fatalf("page %d more = %t; want %t", pages, resp.More, wantMore)
				}
				if !resp.More {
					break
				}
				key = append([]byte(resp.Kvs[len(resp.Kvs)-1].Key), 0)
			}
			if len(got) != n {
				t.Fatalf("paged %d keys; want %d", len(got), n)
			}
			for i, k := range got {
				if want := fmt.Sprintf("page/k%03d", i); k != want {
					t.Fatalf("key %d = %s; want %s", i, k, want)
				}
			}

			// The whole range, unlimited, returns every value: the count
			// above counts what the store returned.
			before := counter.values
			if _, err := st.kv.Range(ctx, &pb.RangeRequest{Key: []byte("page/"), RangeEnd: end, Serializable: serializable}); err != nil {
				t.Fatalf("Range: %v", err)
			}
			if read := counter.values - before; read != n {
				t.Fatalf("unlimited range returned %d values; want %d", read, n)
			}
		})
	}
}

// TestRange_PageSortsAndBoundsFromMetadata proves a limited range sorted by
// mod revision and bounded by revision returns the values of its page
// alone, with the answer an unlimited range cut to the page gives; and that
// a sort by value reads the range to order it but answers with the page.
func TestRange_PageSortsAndBoundsFromMetadata(t *testing.T) {
	const n, limit = 30, 4
	st, counter := newPageStack(t, n)
	ctx := context.Background()
	// Rewrite some keys so mod revision order is not key order.
	for _, i := range []int{20, 3, 11} {
		st.put(t, fmt.Sprintf("page/k%03d", i), fmt.Sprintf("value-%03d", i))
	}
	rev := st.get(t, "page/k000").Header.Revision

	reqs := []*pb.RangeRequest{
		{SortOrder: pb.RangeRequest_DESCEND, SortTarget: pb.RangeRequest_MOD},
		{SortOrder: pb.RangeRequest_ASCEND, SortTarget: pb.RangeRequest_CREATE, MinModRevision: rev - 10},
		{SortOrder: pb.RangeRequest_DESCEND, SortTarget: pb.RangeRequest_VERSION, MaxCreateRevision: rev - 5},
		{SortOrder: pb.RangeRequest_DESCEND, SortTarget: pb.RangeRequest_VALUE},
		{SortOrder: pb.RangeRequest_ASCEND, SortTarget: pb.RangeRequest_KEY, KeysOnly: true},
	}
	for i, req := range reqs {
		req.Key, req.RangeEnd = []byte("page/"), []byte("page0")
		whole, err := st.kv.Range(ctx, req)
		if err != nil {
			t.Fatalf("req %d whole: %v", i, err)
		}
		req.Limit = limit
		before := counter.values
		page, err := st.kv.Range(ctx, req)
		if err != nil {
			t.Fatalf("req %d page: %v", i, err)
		}
		read := counter.values - before
		switch {
		case req.SortTarget == pb.RangeRequest_VALUE:
			if read != int64(len(page.Kvs)) {
				t.Fatalf("req %d: sort by value returned %d values for a page of %d", i, read, len(page.Kvs))
			}
		case req.KeysOnly:
			if read != 0 {
				t.Fatalf("req %d: keys-only page returned %d values", i, read)
			}
		case read != int64(len(page.Kvs)):
			t.Fatalf("req %d: store returned %d values for a page of %d", i, read, len(page.Kvs))
		}
		wantKvs := whole.Kvs
		wantMore := len(wantKvs) > limit
		if wantMore {
			wantKvs = wantKvs[:limit]
		}
		if page.Count != whole.Count || page.More != wantMore || len(page.Kvs) != len(wantKvs) {
			t.Fatalf("req %d: page count %d more %t keys %d; want %d %t %d",
				i, page.Count, page.More, len(page.Kvs), whole.Count, wantMore, len(wantKvs))
		}
		for j, kv := range page.Kvs {
			if w := wantKvs[j]; string(kv.Key) != string(w.Key) || string(kv.Value) != string(w.Value) ||
				kv.ModRevision != w.ModRevision || kv.CreateRevision != w.CreateRevision || kv.Version != w.Version {
				t.Fatalf("req %d key %d = %v; want %v", i, j, kv, w)
			}
		}
	}
}

// valueCountingStorage is a storage whose reads count the MVCC data-entry
// values they read -- an iterator's Value at a data key, or a Get of one --
// through the storage or a snapshot of it: the values the store loaded,
// whether or not it returned them.
type valueCountingStorage struct {
	storage.Storage
	values *atomic.Int64
	// revIndexFault, when set and true, fails every Get of a revision-index
	// record with errRevIndexFault.
	revIndexFault *atomic.Bool
}

var errRevIndexFault = errors.New("injected revision-index read fault")

func isDataKey(key []byte) bool {
	_, _, err := mvcc.DecodeDataKey(key)
	return err == nil
}

func countGet(r storage.Reader, values *atomic.Int64, revIndexFault *atomic.Bool, key []byte) ([]byte, error) {
	if isDataKey(key) {
		values.Add(1)
	}
	if revIndexFault != nil && revIndexFault.Load() {
		if _, _, err := mvcc.DecodeRevIndexKey(key); err == nil {
			return nil, errRevIndexFault
		}
	}
	return r.Get(key)
}

func (s *valueCountingStorage) Get(key []byte) ([]byte, error) {
	return countGet(s.Storage, s.values, s.revIndexFault, key)
}

func (s *valueCountingStorage) NewIterator(opts *storage.IteratorOptions) storage.Iterator {
	return &valueCountingIterator{Iterator: s.Storage.NewIterator(opts), values: s.values}
}

func (s *valueCountingStorage) Snapshot() (storage.Snapshot, error) {
	snap, err := s.Storage.Snapshot()
	if err != nil {
		return nil, err
	}
	return &valueCountingSnapshot{Snapshot: snap, values: s.values, revIndexFault: s.revIndexFault}, nil
}

type valueCountingSnapshot struct {
	storage.Snapshot
	values        *atomic.Int64
	revIndexFault *atomic.Bool
}

func (s *valueCountingSnapshot) Get(key []byte) ([]byte, error) {
	return countGet(s.Snapshot, s.values, s.revIndexFault, key)
}

func (s *valueCountingSnapshot) NewIterator(opts *storage.IteratorOptions) storage.Iterator {
	return &valueCountingIterator{Iterator: s.Snapshot.NewIterator(opts), values: s.values}
}

type valueCountingIterator struct {
	storage.Iterator
	values *atomic.Int64
}

func (it *valueCountingIterator) Value() []byte {
	if isDataKey(it.Key()) {
		it.values.Add(1)
	}
	return it.Iterator.Value()
}

// TestRange_PageReadsThePageValuesFromStorage counts, at the storage
// reader under the production engine, the values a limited Range through
// the listener loads: a page of L keys out of N, in etcd's default
// ascending key order, at the current and at a past revision, loads the
// values of its L keys alone; and a limited count-only Range at a past
// revision, of a range or of one key, loads no value and fails on a
// revision-index read fault (#2620, #2786 review).
func TestRange_PageReadsThePageValuesFromStorage(t *testing.T) {
	const n, limit = 40, 6
	stg := &valueCountingStorage{Storage: memory.NewStorage(), values: new(atomic.Int64), revIndexFault: new(atomic.Bool)}
	st := newTxnStackOver(t, stg)
	for i := 0; i < n; i++ {
		st.put(t, fmt.Sprintf("page/k%03d", i), fmt.Sprintf("value-%03d", i))
	}
	past := st.get(t, "page/k000").Header.Revision
	for i := 0; i < n; i += 4 {
		st.put(t, fmt.Sprintf("page/k%03d", i), "rewritten")
	}
	ctx := context.Background()
	key, end := []byte("page/"), []byte("page0")

	for _, rev := range []int64{0, past} {
		for _, serializable := range []bool{false, true} {
			before := stg.values.Load()
			resp, err := st.kv.Range(ctx, &pb.RangeRequest{
				Key: key, RangeEnd: end, Limit: limit, Revision: rev, Serializable: serializable,
			})
			if err != nil {
				t.Fatalf("rev %d serializable %t: %v", rev, serializable, err)
			}
			if len(resp.Kvs) != limit || !resp.More || resp.Count != n {
				t.Fatalf("rev %d serializable %t: %d keys more %t count %d; want %d, true, %d",
					rev, serializable, len(resp.Kvs), resp.More, resp.Count, limit, n)
			}
			if read := stg.values.Load() - before; read != limit {
				t.Fatalf("rev %d serializable %t: storage read %d values for a page of %d", rev, serializable, read, limit)
			}
		}
	}

	// A limited count-only Range counts from the keys' metadata: it loads
	// no value, of a range or of one key, and a fault reading the revision
	// index, where a past revision's metadata is, fails it.
	for _, req := range []*pb.RangeRequest{
		{Key: key, RangeEnd: end, Limit: limit, CountOnly: true, Revision: past},
		{Key: []byte("page/k001"), Limit: limit, CountOnly: true, Revision: past},
	} {
		want := int64(n)
		if req.RangeEnd == nil {
			want = 1
		}
		before := stg.values.Load()
		resp, err := st.kv.Range(ctx, req)
		if err != nil || resp.Count != want {
			t.Fatalf("limited count-only of %q at %d: %v, count %d; want %d", req.Key, past, err, resp.GetCount(), want)
		}
		if read := stg.values.Load() - before; read != 0 {
			t.Fatalf("limited count-only Range of %q at a past revision read %d values; want none", req.Key, read)
		}

		stg.revIndexFault.Store(true)
		resp, err = st.kv.Range(ctx, req)
		stg.revIndexFault.Store(false)
		if err == nil {
			t.Fatalf("limited count-only of %q at %d with the revision index failing = count %d; want the fault",
				req.Key, past, resp.GetCount())
		}
	}
}
