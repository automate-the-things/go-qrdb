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

//go:build integration

package integration_test

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestEtcdRangeDelete_Range drives Range through the upstream etcd client:
// count and more from one read, limit, sort order and target, the
// mod-revision and create-revision bounds, count-only, a past revision on the
// single-key path, a serializable read, reads at the compacted revision, and
// etcd's future-revision and compacted errors. RangeStream answers Unimplemented.
func TestEtcdRangeDelete_Range(t *testing.T) {
	_, etcdPort, ca := startSingleNodeWithEtcd(t)
	cli := newEtcdClient(t, ca, etcdPort)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	put := func(key, value string) int64 {
		t.Helper()
		resp, err := cli.Put(ctx, key, value)
		if err != nil {
			t.Fatalf("Put %s: %v", key, err)
		}
		return resp.Header.Revision
	}
	keysOf := func(resp *clientv3.GetResponse) []string {
		out := make([]string, 0, len(resp.Kvs))
		for _, kv := range resp.Kvs {
			out = append(out, string(kv.Key))
		}
		return out
	}
	wantKeys := func(name string, resp *clientv3.GetResponse, want ...string) {
		t.Helper()
		got := keysOf(resp)
		if len(got) != len(want) {
			t.Fatalf("%s: keys = %q, want %q", name, got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("%s: keys = %q, want %q", name, got, want)
			}
		}
	}

	revA1 := put("/r/a", "va")
	revB := put("/r/b", "vb")
	put("/r/c", "vc")
	put("/r/d", "vd")
	put("/r/e", "ve")
	revA2 := put("/r/a", "va2")

	// Count is every key in the range; more says the limit cut it short.
	resp, err := cli.Get(ctx, "/r/", clientv3.WithPrefix(), clientv3.WithLimit(2))
	if err != nil {
		t.Fatalf("Get limit 2: %v", err)
	}
	if resp.Count != 5 || !resp.More {
		t.Fatalf("Get limit 2: count=%d more=%v, want 5 true", resp.Count, resp.More)
	}
	wantKeys("limit 2", resp, "/r/a", "/r/b")
	if resp.Header.Revision < revA2 {
		t.Fatalf("Get limit 2: header revision %d, want >= %d", resp.Header.Revision, revA2)
	}

	resp, err = cli.Get(ctx, "/r/", clientv3.WithPrefix(), clientv3.WithLimit(5))
	if err != nil {
		t.Fatalf("Get limit 5: %v", err)
	}
	if resp.Count != 5 || resp.More {
		t.Fatalf("Get limit 5: count=%d more=%v, want 5 false", resp.Count, resp.More)
	}

	// Sorting happens before the limit.
	resp, err = cli.Get(ctx, "/r/", clientv3.WithPrefix(), clientv3.WithLimit(2),
		clientv3.WithSort(clientv3.SortByKey, clientv3.SortDescend))
	if err != nil {
		t.Fatalf("Get sort key desc: %v", err)
	}
	wantKeys("sort key desc", resp, "/r/e", "/r/d")

	resp, err = cli.Get(ctx, "/r/", clientv3.WithPrefix(), clientv3.WithLimit(1),
		clientv3.WithSort(clientv3.SortByModRevision, clientv3.SortDescend))
	if err != nil {
		t.Fatalf("Get sort mod desc: %v", err)
	}
	wantKeys("sort mod desc", resp, "/r/a")
	if string(resp.Kvs[0].Value) != "va2" {
		t.Fatalf("sort mod desc: value %q, want va2", resp.Kvs[0].Value)
	}

	// Revision bounds prune the keys returned.
	resp, err = cli.Get(ctx, "/r/", clientv3.WithPrefix(), clientv3.WithMinModRev(revA2))
	if err != nil {
		t.Fatalf("Get min mod rev: %v", err)
	}
	wantKeys("min mod rev", resp, "/r/a")

	resp, err = cli.Get(ctx, "/r/", clientv3.WithPrefix(), clientv3.WithMaxCreateRev(revB))
	if err != nil {
		t.Fatalf("Get max create rev: %v", err)
	}
	wantKeys("max create rev", resp, "/r/a", "/r/b")

	resp, err = cli.Get(ctx, "/r/", clientv3.WithPrefix(), clientv3.WithCountOnly())
	if err != nil {
		t.Fatalf("Get count only: %v", err)
	}
	if resp.Count != 5 || len(resp.Kvs) != 0 {
		t.Fatalf("Get count only: count=%d kvs=%d, want 5 0", resp.Count, len(resp.Kvs))
	}

	// A past revision on the single-key path.
	resp, err = cli.Get(ctx, "/r/a", clientv3.WithRev(revA1))
	if err != nil {
		t.Fatalf("Get /r/a at %d: %v", revA1, err)
	}
	if len(resp.Kvs) != 1 || string(resp.Kvs[0].Value) != "va" {
		t.Fatalf("Get /r/a at %d = %v, want va", revA1, resp.Kvs)
	}

	// A revision ahead of the store.
	if _, err = cli.Get(ctx, "/r/a", clientv3.WithRev(revA2+1000)); !errors.Is(err, rpctypes.ErrFutureRev) {
		t.Fatalf("Get at a future revision: err = %v, want rpctypes.ErrFutureRev", err)
	}

	// A serializable read is served from the local replica.
	resp, err = cli.Get(ctx, "/r/", clientv3.WithPrefix(), clientv3.WithSerializable())
	if err != nil {
		t.Fatalf("Get serializable: %v", err)
	}
	if resp.Count != 5 {
		t.Fatalf("Get serializable: count=%d, want 5", resp.Count)
	}

	// RangeStream is not served: the client falls back to paging.
	stream, err := pb.NewKVClient(cli.ActiveConnection()).RangeStream(ctx, &pb.RangeRequest{Key: []byte("/r/a")})
	if err == nil {
		_, err = stream.Recv()
	}
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("RangeStream: err = %v, want Unimplemented", err)
	}

	// A compaction to floor keeps the state at floor readable: /r/a's value
	// then, not its newer one, and no /r/d, deleted before floor and written
	// again after it. Below floor, and a second compaction to it, are refused.
	if _, err = cli.Delete(ctx, "/r/d"); err != nil {
		t.Fatalf("Delete /r/d: %v", err)
	}
	floor := put("/r/a", "va3")
	put("/r/d", "vd2")
	put("/r/a", "va4")
	if _, err = cli.Compact(ctx, floor); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	resp, err = cli.Get(ctx, "/r/a", clientv3.WithRev(floor))
	if err != nil {
		t.Fatalf("Get /r/a at the compacted revision: %v", err)
	}
	if len(resp.Kvs) != 1 || string(resp.Kvs[0].Value) != "va3" {
		t.Fatalf("Get /r/a at the compacted revision = %v, want va3", resp.Kvs)
	}
	resp, err = cli.Get(ctx, "/r/d", clientv3.WithRev(floor))
	if err != nil || len(resp.Kvs) != 0 {
		t.Fatalf("Get deleted /r/d at the compacted revision = %v, %v; want no key", resp, err)
	}
	resp, err = cli.Get(ctx, "/r/", clientv3.WithPrefix(), clientv3.WithRev(floor))
	if err != nil {
		t.Fatalf("Get prefix at the compacted revision: %v", err)
	}
	wantKeys("compacted revision", resp, "/r/a", "/r/b", "/r/c", "/r/e")
	if string(resp.Kvs[0].Value) != "va3" {
		t.Fatalf("Get prefix at the compacted revision: /r/a = %q, want va3", resp.Kvs[0].Value)
	}
	for _, rev := range []int64{revA1, floor - 1} {
		if _, err = cli.Get(ctx, "/r/a", clientv3.WithRev(rev)); !errors.Is(err, rpctypes.ErrCompacted) {
			t.Fatalf("Get /r/a below the compacted revision: err = %v, want rpctypes.ErrCompacted", err)
		}
		if _, err = cli.Get(ctx, "/r/", clientv3.WithPrefix(), clientv3.WithRev(rev)); !errors.Is(err, rpctypes.ErrCompacted) {
			t.Fatalf("Get prefix below the compacted revision: err = %v, want rpctypes.ErrCompacted", err)
		}
	}
	if _, err = cli.Compact(ctx, floor); !errors.Is(err, rpctypes.ErrCompacted) {
		t.Fatalf("second Compact to the same revision: err = %v, want rpctypes.ErrCompacted", err)
	}
}

// TestEtcdRangeDelete_DeleteRangeAndPut drives DeleteRange and Put through
// the listener with the upstream etcd client: a ranged delete is one
// revision and reports the keys it deleted, an absent key reports 0 and
// moves nothing, put prev_kv comes from the write's own entry, and
// ignore_value and ignore_lease keep the key's value or lease.
func TestEtcdRangeDelete_DeleteRangeAndPut(t *testing.T) {
	_, etcdPort, ca := startSingleNodeWithEtcd(t)
	cli := newEtcdClient(t, ca, etcdPort)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	for _, k := range []string{"/del/a", "/del/b", "/del/c", "/keep"} {
		if _, err := cli.Put(ctx, k, "v"+k); err != nil {
			t.Fatalf("Put %s: %v", k, err)
		}
	}
	before, err := cli.Get(ctx, "/keep")
	if err != nil {
		t.Fatalf("Get /keep: %v", err)
	}
	rev := before.Header.Revision

	del, err := cli.Delete(ctx, "/del/", clientv3.WithPrefix(), clientv3.WithPrevKV())
	if err != nil {
		t.Fatalf("Delete prefix: %v", err)
	}
	if del.Deleted != 3 || len(del.PrevKvs) != 3 {
		t.Fatalf("Delete prefix: deleted=%d prev_kvs=%d, want 3 3", del.Deleted, len(del.PrevKvs))
	}
	if del.Header.Revision != rev+1 {
		t.Fatalf("Delete prefix: header revision %d, want %d (one revision)", del.Header.Revision, rev+1)
	}
	left, err := cli.Get(ctx, "/del/", clientv3.WithPrefix(), clientv3.WithCountOnly())
	if err != nil || left.Count != 0 {
		t.Fatalf("after delete: count=%v err=%v, want 0", left, err)
	}

	absent, err := cli.Delete(ctx, "/absent")
	if err != nil {
		t.Fatalf("Delete absent: %v", err)
	}
	if absent.Deleted != 0 || absent.Header.Revision != del.Header.Revision {
		t.Fatalf("Delete absent: deleted=%d at %d, want 0 at %d", absent.Deleted, absent.Header.Revision, del.Header.Revision)
	}

	// prev_kv comes from the put's own entry.
	first, err := cli.Put(ctx, "/p", "v1")
	if err != nil {
		t.Fatalf("Put /p: %v", err)
	}
	second, err := cli.Put(ctx, "/p", "v2", clientv3.WithPrevKV())
	if err != nil {
		t.Fatalf("Put /p prev_kv: %v", err)
	}
	if second.PrevKv == nil || string(second.PrevKv.Value) != "v1" || second.PrevKv.ModRevision != first.Header.Revision {
		t.Fatalf("prev_kv = %+v, want v1 at %d", second.PrevKv, first.Header.Revision)
	}

	// ignore_lease keeps the lease; ignore_value keeps the value.
	grant, err := cli.Grant(ctx, 60)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	if _, err = cli.Put(ctx, "/l", "v1", clientv3.WithLease(grant.ID)); err != nil {
		t.Fatalf("Put /l leased: %v", err)
	}
	if _, err = cli.Put(ctx, "/l", "v2", clientv3.WithIgnoreLease()); err != nil {
		t.Fatalf("Put /l ignore_lease: %v", err)
	}
	got, err := cli.Get(ctx, "/l")
	if err != nil || len(got.Kvs) != 1 || string(got.Kvs[0].Value) != "v2" || got.Kvs[0].Lease != int64(grant.ID) {
		t.Fatalf("after ignore_lease: %+v err=%v, want v2 with lease %d", got, err, grant.ID)
	}
	if _, err = cli.Put(ctx, "/p", "", clientv3.WithIgnoreValue(), clientv3.WithLease(grant.ID)); err != nil {
		t.Fatalf("Put /p ignore_value: %v", err)
	}
	got, err = cli.Get(ctx, "/p")
	if err != nil || len(got.Kvs) != 1 || string(got.Kvs[0].Value) != "v2" || got.Kvs[0].Lease != int64(grant.ID) {
		t.Fatalf("after ignore_value: %+v err=%v, want v2 with lease %d", got, err, grant.ID)
	}

	if _, err = cli.Put(ctx, "/absent", "", clientv3.WithIgnoreValue()); !errors.Is(err, rpctypes.ErrKeyNotFound) {
		t.Fatalf("ignore_value on an absent key: err = %v, want rpctypes.ErrKeyNotFound", err)
	}
	if _, err = cli.Put(ctx, "/p", "x", clientv3.WithIgnoreValue()); !errors.Is(err, rpctypes.ErrValueProvided) {
		t.Fatalf("ignore_value with a value: err = %v, want rpctypes.ErrValueProvided", err)
	}
	if _, err = cli.Put(ctx, "/l", "x", clientv3.WithIgnoreLease(), clientv3.WithLease(grant.ID)); !errors.Is(err, rpctypes.ErrLeaseProvided) {
		t.Fatalf("ignore_lease with a lease: err = %v, want rpctypes.ErrLeaseProvided", err)
	}
}

// TestEtcdRangeDelete_ConcurrentPutPrevKv: puts of distinct values race on
// one key. Ordered by header revision, each put's prev_kv is exactly the value
// and mod revision of the put before it, so no answer came from a read that
// another put landed after.
func TestEtcdRangeDelete_ConcurrentPutPrevKv(t *testing.T) {
	_, etcdPort, ca := startSingleNodeWithEtcd(t)
	cli := newEtcdClient(t, ca, etcdPort)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	const writers, putsEach = 16, 8
	type answer struct {
		value string
		resp  *clientv3.PutResponse
	}
	answers := make([][]answer, writers)
	errs := make([]error, writers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for n := range putsEach {
				value := fmt.Sprintf("w%d-%d", w, n)
				resp, err := cli.Put(ctx, "/race/put", value, clientv3.WithPrevKV())
				if err != nil {
					errs[w] = fmt.Errorf("put %s: %w", value, err)
					return
				}
				answers[w] = append(answers[w], answer{value: value, resp: resp})
			}
		}()
	}
	close(start)
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		t.Fatal(err)
	}

	ordered := slices.Concat(answers...)
	slices.SortFunc(ordered, func(a, b answer) int {
		return cmp.Compare(a.resp.Header.Revision, b.resp.Header.Revision)
	})
	if first := ordered[0]; first.resp.PrevKv != nil {
		t.Fatalf("first put %s at %d: prev_kv = %+v, want none", first.value, first.resp.Header.Revision, first.resp.PrevKv)
	}
	for n := 1; n < len(ordered); n++ {
		before, got := ordered[n-1], ordered[n]
		if got.resp.Header.Revision == before.resp.Header.Revision {
			t.Fatalf("puts %s and %s both answered revision %d", before.value, got.value, got.resp.Header.Revision)
		}
		prev := got.resp.PrevKv
		if prev == nil || string(prev.Value) != before.value || prev.ModRevision != before.resp.Header.Revision {
			t.Fatalf("put %s at %d: prev_kv = %+v, want %s at %d",
				got.value, got.resp.Header.Revision, prev, before.value, before.resp.Header.Revision)
		}
	}

	last := ordered[len(ordered)-1]
	cur, err := cli.Get(ctx, "/race/put")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if len(cur.Kvs) != 1 || string(cur.Kvs[0].Value) != last.value || cur.Kvs[0].ModRevision != last.resp.Header.Revision {
		t.Fatalf("after the race the key is %+v, want %s at %d", cur.Kvs, last.value, last.resp.Header.Revision)
	}
}

// TestEtcdRangeDelete_ConcurrentDeleteCountsOnce: two deletes race on one
// live key, round after round. Exactly one of them answers 1, with the key's
// last value as its prev_kv; the other answers 0 with none.
func TestEtcdRangeDelete_ConcurrentDeleteCountsOnce(t *testing.T) {
	_, etcdPort, ca := startSingleNodeWithEtcd(t)
	cli := newEtcdClient(t, ca, etcdPort)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	for round := range 32 {
		value := fmt.Sprintf("v%d", round)
		put, err := cli.Put(ctx, "/race/delete", value)
		if err != nil {
			t.Fatalf("round %d: Put: %v", round, err)
		}
		var (
			resps [2]*clientv3.DeleteResponse
			errs  [2]error
			wg    sync.WaitGroup
		)
		start := make(chan struct{})
		for d := range resps {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				resps[d], errs[d] = cli.Delete(ctx, "/race/delete", clientv3.WithPrevKV())
			}()
		}
		close(start)
		wg.Wait()
		if err := errors.Join(errs[:]...); err != nil {
			t.Fatalf("round %d: Delete: %v", round, err)
		}

		won, lost := resps[0], resps[1]
		if won.Deleted == 0 {
			won, lost = lost, won
		}
		if won.Deleted != 1 || lost.Deleted != 0 {
			t.Fatalf("round %d: the deletes answered %d and %d, want exactly one 1", round, resps[0].Deleted, resps[1].Deleted)
		}
		if len(won.PrevKvs) != 1 || string(won.PrevKvs[0].Value) != value || won.PrevKvs[0].ModRevision != put.Header.Revision {
			t.Fatalf("round %d: prev_kvs = %+v, want %s at %d", round, won.PrevKvs, value, put.Header.Revision)
		}
		if len(lost.PrevKvs) != 0 || lost.Header.Revision < won.Header.Revision {
			t.Fatalf("round %d: the delete that removed nothing answered prev_kvs %+v at %d, want none at %d or later",
				round, lost.PrevKvs, lost.Header.Revision, won.Header.Revision)
		}
	}
}
