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
	"fmt"
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"

	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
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
