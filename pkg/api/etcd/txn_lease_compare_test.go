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
	"sync/atomic"
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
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

// etcdTxnGatedHost is a host of a cluster in which every feature is active
// but etcd-txn, until active is set.
type etcdTxnGatedHost struct {
	*countingHost
	active atomic.Bool
}

func (h *etcdTxnGatedHost) FeatureEnabled(_ uint64, f feature.Feature) bool {
	return f != featuregate.EtcdTxn || h.active.Load()
}

var _ service.FeatureGatedHost = (*etcdTxnGatedHost)(nil)

// TestTxn_LeaseCompareWhileInactive: until every member can apply the format
// that carries it (etcd-txn), a compare on a lease, top-level or nested, is
// answered Unavailable with nothing proposed, neither branch run; a compare
// the older format carries is still decided, and the lease compare is once
// the feature is active.
func TestTxn_LeaseCompareWhileInactive(t *testing.T) {
	s, _ := newLeaseCompareStack(t)
	gated := &etcdTxnGatedHost{countingHost: s.host}
	s.kv.txSvc = service.NewTransactionService(gated, 1)

	branches := func(cmp *pb.Compare) *pb.TxnRequest {
		return &pb.TxnRequest{Compare: []*pb.Compare{cmp},
			Success: []*pb.RequestOp{putOp("then", "v")}, Failure: []*pb.RequestOp{putOp("else", "v")}}
	}
	unleased := leaseCmp("plain", "", pb.Compare_EQUAL, 0)
	nested := &pb.TxnRequest{Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestTxn{RequestTxn: branches(unleased)}}}}
	for name, req := range map[string]*pb.TxnRequest{
		"key":    branches(unleased),
		"range":  branches(leaseCmp("leased", "m", pb.Compare_NOT_EQUAL, 0)),
		"nested": nested,
	} {
		before := s.host.proposals.Load()
		resp, err := s.kv.Txn(t.Context(), req)
		if status.Code(err) != codes.Unavailable {
			t.Errorf("%s: resp=%v err=%v, want codes.Unavailable", name, resp, err)
		}
		if got := s.host.proposals.Load() - before; got != 0 {
			t.Errorf("%s: %d proposals, want none", name, got)
		}
	}
	for _, key := range []string{"then", "else"} {
		if got := s.get(t, key); len(got.Kvs) != 0 {
			t.Errorf("%s = %v, want no branch of a refused transaction run", key, got.Kvs)
		}
	}

	if !s.txn(t, branches(versionCmp("plain", pb.Compare_EQUAL, 1))).Succeeded {
		t.Error("version compare while etcd-txn is inactive: Succeeded = false, want true")
	}
	gated.active.Store(true)
	if !s.txn(t, branches(unleased)).Succeeded {
		t.Error("lease compare once etcd-txn is active: Succeeded = false, want true")
	}
	if !s.txn(t, nested).Responses[0].GetResponseTxn().GetSucceeded() {
		t.Error("nested lease compare once etcd-txn is active: Succeeded = false, want true")
	}
}
