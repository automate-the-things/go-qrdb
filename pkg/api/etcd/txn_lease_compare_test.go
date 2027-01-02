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
)

func leaseCmp(key, end string, result pb.Compare_CompareResult, id int64) *pb.Compare {
	return &pb.Compare{Key: []byte(key), RangeEnd: []byte(end), Result: result, Target: pb.Compare_LEASE,
		TargetUnion: &pb.Compare_Lease{Lease: id}}
}

// leaseCompareCase is a compare on a lease and whether it holds.
type leaseCompareCase struct {
	name string
	cmp  *pb.Compare
	want bool
}

// newLeaseCompareStack stores "leased" and "leased2" under a granted lease and
// "plain" under none, and returns the compares over them: each result over one
// key, a range and an absent key.
func newLeaseCompareStack(t *testing.T) (*txnStack, []leaseCompareCase) {
	t.Helper()
	s := newTxnStack(t)
	l, err := s.leaseSvc.Grant(context.Background(), 60)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	for _, key := range []string{"leased", "leased2"} {
		s.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestPut{
			RequestPut: &pb.PutRequest{Key: []byte(key), Value: []byte("v"), Lease: l.ID}}}}})
	}
	s.put(t, "plain", "v")
	const eq, ne, gt, lt = pb.Compare_EQUAL, pb.Compare_NOT_EQUAL, pb.Compare_GREATER, pb.Compare_LESS
	return s, []leaseCompareCase{
		{"key = its lease", leaseCmp("leased", "", eq, l.ID), true},
		{"key = another lease", leaseCmp("leased", "", eq, l.ID+1), false},
		{"key != another lease", leaseCmp("leased", "", ne, l.ID+1), true},
		{"key != its lease", leaseCmp("leased", "", ne, l.ID), false},
		{"key > a lower lease", leaseCmp("leased", "", gt, l.ID-1), true},
		{"key > its lease", leaseCmp("leased", "", gt, l.ID), false},
		{"key < a higher lease", leaseCmp("leased", "", lt, l.ID+1), true},
		{"key < its lease", leaseCmp("leased", "", lt, l.ID), false},
		{"key without a lease = 0", leaseCmp("plain", "", eq, 0), true},

		{"range = the lease of all", leaseCmp("leased", "m", eq, l.ID), true},
		{"range = with one unleased key", leaseCmp("leased", "q", eq, l.ID), false},
		{"range != with every key leased", leaseCmp("leased", "m", ne, 0), true},
		{"range != with one unleased key", leaseCmp("leased", "q", ne, 0), false},
		{"range > with every key leased", leaseCmp("leased", "m", gt, 0), true},
		{"range > with one unleased key", leaseCmp("leased", "q", gt, 0), false},
		{"range < a higher lease", leaseCmp("leased", "q", lt, l.ID+1), true},
		{"range < with leased keys", leaseCmp("leased", "q", lt, l.ID), false},

		{"absent = 0", leaseCmp("absent", "", eq, 0), true},
		{"absent = a lease", leaseCmp("absent", "", eq, l.ID), false},
		{"absent != a lease", leaseCmp("absent", "", ne, l.ID), true},
		{"absent != 0", leaseCmp("absent", "", ne, 0), false},
		{"absent > 0", leaseCmp("absent", "", gt, 0), false},
		{"absent < a lease", leaseCmp("absent", "", lt, l.ID), true},
		{"absent < 0", leaseCmp("absent", "", lt, 0), false},

		{"range below the floor reads 0", leaseCmp("\x00", "\x01", eq, 0), true},
		{"range below the floor = a lease", leaseCmp("\x00", "\x01", eq, l.ID), false},
	}
}

// TestTxn_LeaseCompare: a compare on a key's lease holds against the lease the
// key is attached to, and an absent key, or a range below the key floor,
// reads lease 0.
func TestTxn_LeaseCompare(t *testing.T) {
	s, cases := newLeaseCompareStack(t)
	for _, tc := range cases {
		if got := s.txn(t, &pb.TxnRequest{Compare: []*pb.Compare{tc.cmp}}).Succeeded; got != tc.want {
			t.Errorf("%s: Succeeded = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// TestTxn_LeaseCompareNested: the same compares decide the branch of a nested
// transaction, in the entry of the transaction around it.
func TestTxn_LeaseCompareNested(t *testing.T) {
	s, cases := newLeaseCompareStack(t)
	for _, tc := range cases {
		before := s.host.proposals.Load()
		resp := s.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestTxn{
			RequestTxn: &pb.TxnRequest{
				Compare: []*pb.Compare{tc.cmp},
				Success: []*pb.RequestOp{putOp("then", tc.name)},
				Failure: []*pb.RequestOp{putOp("else", tc.name)},
			}}}}})
		if got := resp.Responses[0].GetResponseTxn().GetSucceeded(); got != tc.want {
			t.Errorf("%s: nested Succeeded = %v, want %v", tc.name, got, tc.want)
		}
		if got := s.host.proposals.Load() - before; got != 1 {
			t.Errorf("%s: %d proposals, want 1", tc.name, got)
		}
		ran := "else"
		if tc.want {
			ran = "then"
		}
		if got := s.get(t, ran); len(got.Kvs) != 1 || string(got.Kvs[0].Value) != tc.name {
			t.Errorf("%s: %s = %v, want it written by the branch that ran", tc.name, ran, got)
		}
	}
}
