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

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// belowFloorVersionIs is a compare over a range wholly below the floor of a
// store that keeps the 0x00 namespace: it compares as an absent key.
func belowFloorVersionIs(v int64) *pb.Compare {
	return &pb.Compare{
		Key: []byte{0}, RangeEnd: []byte{1}, Target: pb.Compare_VERSION,
		Result: pb.Compare_EQUAL, TargetUnion: &pb.Compare_Version{Version: v},
	}
}

// TestTxn_FailedEmptyCompareValidatesBothBranches: a compare over the empty
// interval that fails still sends the whole request to the store, so a
// success branch the store refuses (a put of a key in its reserved 0x00
// namespace) refuses the request and the failure branch commits nothing; a
// valid request runs its failure branch and answers that the compares did
// not hold.
func TestTxn_FailedEmptyCompareValidatesBothBranches(t *testing.T) {
	s := newTxnStack(t)
	ctx := context.Background()

	_, err := s.kv.Txn(ctx, &pb.TxnRequest{
		Compare: []*pb.Compare{belowFloorVersionIs(1)},
		Success: []*pb.RequestOp{putOp(string([]byte{0, 'x'}), "v")},
		Failure: []*pb.RequestOp{putOp("f", "v")},
	})
	if err == nil {
		t.Fatal("Txn with a reserved-key put in its success branch succeeded, want the store's refusal")
	}
	if got := s.get(t, "f").Kvs; len(got) != 0 {
		t.Fatalf("refused Txn committed its failure branch: %q", got)
	}

	resp, err := s.kv.Txn(ctx, &pb.TxnRequest{
		Compare: []*pb.Compare{belowFloorVersionIs(1)},
		Success: []*pb.RequestOp{putOp("s", "v")},
		Failure: []*pb.RequestOp{putOp("f", "v")},
	})
	if err != nil {
		t.Fatalf("Txn: %v", err)
	}
	if resp.Succeeded || len(s.get(t, "f").Kvs) != 1 || len(s.get(t, "s").Kvs) != 0 {
		t.Fatalf("Txn with a failing empty compare: succeeded %v, f %d keys, s %d keys; want false, 1, 0",
			resp.Succeeded, len(s.get(t, "f").Kvs), len(s.get(t, "s").Kvs))
	}

	resp, err = s.kv.Txn(ctx, &pb.TxnRequest{
		Compare: []*pb.Compare{belowFloorVersionIs(0)},
		Success: []*pb.RequestOp{putOp("s", "v")},
	})
	if err != nil || !resp.Succeeded || len(s.get(t, "s").Kvs) != 1 {
		t.Fatalf("Txn with a holding empty compare = %v, %v; want success and s written", resp, err)
	}
}

// TestTxn_EqualEndpointsAreEmpty: [b, b) and [c, b) hold no key in a Txn as
// in Range: a compare over either compares as an absent key, a read over
// either answers no key, and neither is refused.
func TestTxn_EqualEndpointsAreEmpty(t *testing.T) {
	s := newTxnStack(t)
	ctx := context.Background()
	s.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{putOp("b", "v")}})

	for _, iv := range [][2]string{{"b", "b"}, {"c", "b"}} {
		resp, err := s.kv.Txn(ctx, &pb.TxnRequest{
			Compare: []*pb.Compare{{
				Key: []byte(iv[0]), RangeEnd: []byte(iv[1]), Target: pb.Compare_VERSION,
				Result: pb.Compare_EQUAL, TargetUnion: &pb.Compare_Version{Version: 0},
			}},
			Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{
				Key: []byte(iv[0]), RangeEnd: []byte(iv[1]),
			}}}},
		})
		if err != nil {
			t.Fatalf("Txn over [%s, %s): %v", iv[0], iv[1], err)
		}
		if !resp.Succeeded {
			t.Fatalf("version = 0 over [%s, %s) did not hold", iv[0], iv[1])
		}
		if got := resp.Responses[0].GetResponseRange(); len(got.Kvs) != 0 || got.Count != 0 {
			t.Fatalf("Txn range over [%s, %s) = %d keys, count %d; want none", iv[0], iv[1], len(got.Kvs), got.Count)
		}
		r, err := s.kv.Range(ctx, &pb.RangeRequest{Key: []byte(iv[0]), RangeEnd: []byte(iv[1])})
		if err != nil || len(r.Kvs) != 0 || r.Count != 0 {
			t.Fatalf("Range over [%s, %s) = %v, %v; want no key", iv[0], iv[1], r, err)
		}
	}
}

// TestTxn_OpenEndedReadsThatFitAreAdmitted: reads to the end of the keyspace
// whose encoded command fits in one Raft entry are not refused, even though
// each carries the long open end.
func TestTxn_OpenEndedReadsThatFitAreAdmitted(t *testing.T) {
	s := newTxnStack(t)
	n := maxTxnCommandSize/(len(allKeysEnd)+1) - 1
	ops := make([]*pb.RequestOp, n)
	for i := range ops {
		ops[i] = &pb.RequestOp{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{
			Key: []byte("k"), RangeEnd: []byte{0},
		}}}
	}
	if _, err := s.kv.Txn(context.Background(), &pb.TxnRequest{Success: ops}); err != nil {
		t.Fatalf("Txn of %d open-ended reads that fit one entry: %v", n, err)
	}
}

// TestTxnExceedsEntry: the admission bound counts the bytes the command
// carries and refuses exactly past one entry; many ops sharing one long end
// are refused without the count overflowing.
func TestTxnExceedsEntry(t *testing.T) {
	fits := make([]byte, maxTxnCommandSize-1)
	if txnExceedsEntry(nil, []service.Op{{Key: []byte("k"), Value: fits}}) {
		t.Fatal("a command of exactly one entry's bytes was refused")
	}
	if !txnExceedsEntry(nil, []service.Op{{Key: []byte("kk"), Value: fits}}) {
		t.Fatal("a command one byte over the entry was admitted")
	}
	if !txnExceedsEntry([]service.Compare{{Key: []byte("k"), RangeEnd: fits}, {Key: []byte("k"), RangeEnd: fits}}) {
		t.Fatal("two compares over the entry were admitted")
	}
	many := make([]service.Op, 1<<20)
	for i := range many {
		many[i] = service.Op{Type: service.OpRange, Key: []byte("k"), RangeEnd: allKeysEnd}
	}
	if !txnExceedsEntry(nil, many) {
		t.Fatalf("%d ops sharing the open end were admitted", len(many))
	}
}
