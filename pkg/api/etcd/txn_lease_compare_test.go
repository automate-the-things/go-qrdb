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

// TestTxn_LeaseCompare: a compare on a key's lease holds against the lease the
// key is attached to, and an absent key, or a range below the key floor,
// reads lease 0.
func TestTxn_LeaseCompare(t *testing.T) {
	s := newTxnStack(t)
	l, err := s.leaseSvc.Grant(context.Background(), 60)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	s.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestPut{
		RequestPut: &pb.PutRequest{Key: []byte("leased"), Value: []byte("v"), Lease: l.ID}}}}})
	s.put(t, "plain", "v")
	cases := []struct {
		name string
		cmp  *pb.Compare
		want bool
	}{
		{"attached lease", leaseCmp("leased", "", pb.Compare_EQUAL, l.ID), true},
		{"another lease", leaseCmp("leased", "", pb.Compare_EQUAL, l.ID+1), false},
		{"no lease", leaseCmp("plain", "", pb.Compare_EQUAL, 0), true},
		{"absent key", leaseCmp("absent", "", pb.Compare_EQUAL, 0), true},
		{"absent key against a lease", leaseCmp("absent", "", pb.Compare_EQUAL, l.ID), false},
		{"range with one unleased key", leaseCmp("leased", "q", pb.Compare_EQUAL, l.ID), false},
		{"range below the floor reads 0", leaseCmp("\x00", "\x01", pb.Compare_EQUAL, 0), true},
		{"range below the floor against a lease", leaseCmp("\x00", "\x01", pb.Compare_EQUAL, l.ID), false},
	}
	for _, tc := range cases {
		if got := s.txn(t, &pb.TxnRequest{Compare: []*pb.Compare{tc.cmp}}).Succeeded; got != tc.want {
			t.Errorf("%s: Succeeded = %v, want %v", tc.name, got, tc.want)
		}
		nested := s.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestTxn{
			RequestTxn: &pb.TxnRequest{Compare: []*pb.Compare{tc.cmp}}}}}})
		if got := nested.Responses[0].GetResponseTxn().GetSucceeded(); got != tc.want {
			t.Errorf("%s, nested: Succeeded = %v, want %v", tc.name, got, tc.want)
		}
	}
}
