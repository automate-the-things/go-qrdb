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

//go:build qrdb_etcd && !integration

package etcd

import (
	"context"
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
)

// TestTxn_RefusesTwoWritesOfOneKey checks that a transaction whose branch
// writes one key twice is refused as a duplicate key and writes nothing, and
// that writes of distinct keys are not.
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

// TestTxn_RangeSortsAndBoundsBeforeTheLimit checks that a range inside a
// transaction sorts and applies its revision bounds before its limit, as the
// standalone Range does.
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
