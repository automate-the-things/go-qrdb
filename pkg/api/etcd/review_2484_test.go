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
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
)

// Review findings #2484 of PR #2449.

func TestTxn_RefusesTwoWritesOfOneKey(t *testing.T) {
	s := newTxnStack(t)
	s.put(t, "k", "v0")
	before := s.get(t, "k").Header.Revision
	ctx := context.Background()

	for name, ops := range map[string][]*pb.RequestOp{
		"two puts":          {putOp("k", "a"), putOp("k", "b")},
		"put then delete":   {putOp("k", "a"), deleteOp(&pb.DeleteRangeRequest{Key: []byte("k")})},
		"delete then put":   {deleteOp(&pb.DeleteRangeRequest{Key: []byte("a"), RangeEnd: []byte("z")}), putOp("k", "a")},
		"all-keys then put": {deleteOp(&pb.DeleteRangeRequest{Key: []byte{0}, RangeEnd: []byte{0}}), putOp("k", "a")},
	} {
		_, err := s.kv.Txn(ctx, &pb.TxnRequest{Success: ops})
		wantEtcdError(t, name, err, rpctypes.ErrGRPCDuplicateKey)
		_, err = s.kv.Txn(ctx, &pb.TxnRequest{Compare: []*pb.Compare{versionCmp("k", pb.Compare_EQUAL, 99)}, Failure: ops})
		wantEtcdError(t, name+" (failure branch)", err, rpctypes.ErrGRPCDuplicateKey)
	}
	if got := s.get(t, "k"); got.Header.Revision != before || string(got.Kvs[0].Value) != "v0" {
		t.Fatalf("a refused txn wrote: %+v", got)
	}

	// Distinct keys, and a delete beside a put of a key outside its range,
	// are no duplicate.
	resp := s.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{
		putOp("k", "a"), putOp("j", "b"),
		deleteOp(&pb.DeleteRangeRequest{Key: []byte("x"), RangeEnd: []byte("y")}),
	}})
	if !resp.Succeeded || resp.Header.Revision != before+1 {
		t.Fatalf("distinct writes = %+v", resp)
	}
}

func TestTxn_RangeSortsAndBoundsBeforeTheLimit(t *testing.T) {
	s := newTxnStack(t)
	s.put(t, "r/a", "1")
	s.put(t, "r/b", "2")
	mid := s.put(t, "r/c", "3").Header.Revision
	s.put(t, "r/a", "4")

	read := func(r *pb.RangeRequest) *pb.RangeResponse {
		t.Helper()
		r.Key, r.RangeEnd = []byte("r/"), []byte("r0")
		resp := s.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{rangeOp(r)}})
		return resp.Responses[0].GetResponseRange()
	}
	keys := func(r *pb.RangeResponse) string {
		var out string
		for _, kv := range r.Kvs {
			out += string(kv.Key) + ","
		}
		return out
	}

	if got := read(&pb.RangeRequest{Limit: 1, SortOrder: pb.RangeRequest_DESCEND}); keys(got) != "r/c," || !got.More || got.Count != 3 {
		t.Fatalf("descend limit 1 = %s more %v count %d, want r/c, more true count 3", keys(got), got.More, got.Count)
	}
	if got := read(&pb.RangeRequest{Limit: 1, SortOrder: pb.RangeRequest_DESCEND, SortTarget: pb.RangeRequest_MOD}); keys(got) != "r/a," {
		t.Fatalf("descend by mod limit 1 = %s, want r/a,", keys(got))
	}
	if got := read(&pb.RangeRequest{Limit: 1, MinModRevision: mid}); keys(got) != "r/a," || !got.More {
		t.Fatalf("min mod %d limit 1 = %s more %v, want r/a, more true", mid, keys(got), got.More)
	}
	if got := read(&pb.RangeRequest{MaxCreateRevision: mid - 1}); keys(got) != "r/a,r/b," {
		t.Fatalf("max create %d = %s, want r/a,r/b,", mid-1, keys(got))
	}
	// The same requests through the standalone Range give the same keys.
	for _, r := range []*pb.RangeRequest{
		{Limit: 1, SortOrder: pb.RangeRequest_DESCEND},
		{Limit: 1, MinModRevision: mid},
	} {
		r.Key, r.RangeEnd = []byte("r/"), []byte("r0")
		std, err := s.kv.Range(context.Background(), r)
		if err != nil {
			t.Fatalf("Range: %v", err)
		}
		if keys(std) != keys(read(r)) || std.More != read(r).More {
			t.Fatalf("Range %+v = %s, Txn range = %s", r, keys(std), keys(read(r)))
		}
	}
}
