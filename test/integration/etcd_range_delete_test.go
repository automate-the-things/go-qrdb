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

//go:build integration

package integration_test

import (
	"context"
	"errors"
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
// single-key path, a serializable read, and etcd's future-revision and
// compacted errors. RangeStream answers Unimplemented.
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

	// A compacted revision.
	if _, err = cli.Compact(ctx, revA2); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	if _, err = cli.Get(ctx, "/r/a", clientv3.WithRev(revA1)); !errors.Is(err, rpctypes.ErrCompacted) {
		t.Fatalf("Get at a compacted revision: err = %v, want rpctypes.ErrCompacted", err)
	}
}
