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
	"errors"
	"fmt"
	"strings"
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// Row etcd-txn-requests: the operations inside a Txn answer as etcd's do.

func keepPutOp(key, value string, lease int64, ignoreValue, ignoreLease bool) *pb.RequestOp {
	return &pb.RequestOp{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{
		Key: []byte(key), Value: []byte(value), Lease: lease,
		IgnoreValue: ignoreValue, IgnoreLease: ignoreLease, PrevKv: true,
	}}}
}

func ops(o ...*pb.RequestOp) []*pb.RequestOp { return o }

func nestedOp(success, failure []*pb.RequestOp) *pb.RequestOp {
	return &pb.RequestOp{Request: &pb.RequestOp_RequestTxn{RequestTxn: &pb.TxnRequest{
		Success: success, Failure: failure,
	}}}
}

// A value compare on an absent key fails whatever its result: the failure
// branch runs.
func TestTxnRequests_AbsentValueCompareRunsFailureBranch(t *testing.T) {
	s := newTxnStack(t)
	for _, result := range []pb.Compare_CompareResult{
		pb.Compare_EQUAL, pb.Compare_NOT_EQUAL, pb.Compare_LESS, pb.Compare_GREATER,
	} {
		resp := s.txn(t, &pb.TxnRequest{
			Compare: []*pb.Compare{valueCmp("absent", result, "")},
			Success: []*pb.RequestOp{putOp("ran", "success")},
			Failure: []*pb.RequestOp{putOp("ran", "failure")},
		})
		if resp.Succeeded {
			t.Fatalf("value %v on an absent key succeeded", result)
		}
		if kvs := s.get(t, "ran").Kvs; len(kvs) != 1 || string(kvs[0].Value) != "failure" {
			t.Fatalf("value %v on an absent key: ran = %+v, want the failure branch's put", result, kvs)
		}
	}
}

// A put inside a Txn keeps the key's value under ignore_value and its lease
// under ignore_lease.
func TestTxnRequests_PutIgnoreValueAndLease(t *testing.T) {
	s := newTxnStack(t)
	ctx := context.Background()
	l1, err := s.leaseSvc.Grant(ctx, 60)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	l2, err := s.leaseSvc.Grant(ctx, 60)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	s.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{keepPutOp("k", "v1", l1.ID, false, false)}})

	// ignore_value: the value stays v1, the lease becomes l2.
	resp := s.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{keepPutOp("k", "", l2.ID, true, false)}})
	if !resp.Succeeded {
		t.Fatalf("ignore_value txn = %+v", resp)
	}
	prev := resp.Responses[0].GetResponsePut().GetPrevKv()
	if prev == nil || string(prev.Value) != "v1" || prev.Lease != l1.ID {
		t.Fatalf("ignore_value prev_kv = %+v, want v1 under lease %d", prev, l1.ID)
	}
	kvs := s.get(t, "k").Kvs
	if len(kvs) != 1 || string(kvs[0].Value) != "v1" || kvs[0].Lease != l2.ID || kvs[0].Version != 2 {
		t.Fatalf("after ignore_value: %+v, want v1 under lease %d at version 2", kvs, l2.ID)
	}

	// ignore_lease: the lease stays l2, the value becomes v2.
	s.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{keepPutOp("k", "v2", 0, false, true)}})
	kvs = s.get(t, "k").Kvs
	if len(kvs) != 1 || string(kvs[0].Value) != "v2" || kvs[0].Lease != l2.ID {
		t.Fatalf("after ignore_lease: %+v, want v2 under lease %d", kvs, l2.ID)
	}

	// Both, in the failure branch, beside a plain put.
	resp = s.txn(t, &pb.TxnRequest{
		Compare: []*pb.Compare{valueCmp("k", pb.Compare_EQUAL, "nope")},
		Failure: []*pb.RequestOp{keepPutOp("k", "", 0, true, true), putOp("other", "o")},
	})
	if resp.Succeeded || len(resp.Responses) != 2 {
		t.Fatalf("failure-branch keep txn = %+v", resp)
	}
	kvs = s.get(t, "k").Kvs
	if len(kvs) != 1 || string(kvs[0].Value) != "v2" || kvs[0].Lease != l2.ID || kvs[0].Version != 4 {
		t.Fatalf("after both: %+v, want v2 under lease %d at version 4", kvs, l2.ID)
	}
	if kvs[0].ModRevision != resp.Header.Revision {
		t.Fatalf("mod revision %d, want the header's %d", kvs[0].ModRevision, resp.Header.Revision)
	}
	if got := s.get(t, "other").Kvs; len(got) != 1 {
		t.Fatalf("other = %+v, want written", got)
	}
}

// TestTxnRequests_PutIgnoreSettledFailure: a compare over [0x00, 0x01), below
// the floor of a store that keeps the 0x00 namespace, is settled before
// anything is proposed; when it fails, the failure branch's put keeping the
// stored value runs alone, and the response says the compares did not hold.
func TestTxnRequests_PutIgnoreSettledFailure(t *testing.T) {
	s := newTxnStack(t)
	s.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{putOp("k", "v1")}})
	resp := s.txn(t, &pb.TxnRequest{
		Compare: []*pb.Compare{{
			Key: []byte{0}, RangeEnd: []byte{1}, Target: pb.Compare_VERSION,
			Result: pb.Compare_GREATER, TargetUnion: &pb.Compare_Version{Version: 0},
		}},
		Success: []*pb.RequestOp{putOp("chosen", "s")},
		Failure: []*pb.RequestOp{keepPutOp("k", "", 0, true, false)},
	})
	if resp.Succeeded || len(resp.Responses) != 1 {
		t.Fatalf("settled-failure keep txn = %+v", resp)
	}
	kvs := s.get(t, "k").Kvs
	if len(kvs) != 1 || string(kvs[0].Value) != "v1" || kvs[0].Version != 2 || kvs[0].ModRevision != resp.Header.Revision {
		t.Fatalf("k = %+v, want v1 at version 2 written at revision %d", kvs, resp.Header.Revision)
	}
	if got := s.get(t, "chosen").Kvs; len(got) != 0 {
		t.Fatalf("success branch ran: %+v", got)
	}
}

// A put with ignore_value or ignore_lease of an absent key answers etcd's
// key-not-found error and writes nothing, when its branch is the one run.
func TestTxnRequests_PutIgnoreOnAbsentKeyIsKeyNotFound(t *testing.T) {
	s := newTxnStack(t)
	for name, op := range map[string]*pb.RequestOp{
		"ignore_value": keepPutOp("absent", "", 0, true, false),
		"ignore_lease": keepPutOp("absent", "v", 0, false, true),
	} {
		_, err := s.kv.Txn(context.Background(), &pb.TxnRequest{
			Success: []*pb.RequestOp{putOp("side", "x"), op},
		})
		if !errors.Is(err, rpctypes.ErrGRPCKeyNotFound) {
			t.Fatalf("%s on an absent key: err = %v, want %v", name, err, rpctypes.ErrGRPCKeyNotFound)
		}
		if kvs := s.get(t, "side").Kvs; len(kvs) != 0 {
			t.Fatalf("%s on an absent key wrote side = %+v", name, kvs)
		}
		if kvs := s.get(t, "absent").Kvs; len(kvs) != 0 {
			t.Fatalf("%s on an absent key wrote absent = %+v", name, kvs)
		}
	}

	// The branch not run may keep an absent key's value: the Txn answers.
	resp := s.txn(t, &pb.TxnRequest{
		Compare: []*pb.Compare{valueCmp("absent", pb.Compare_EQUAL, "")},
		Success: []*pb.RequestOp{keepPutOp("absent", "", 0, true, false)},
		Failure: []*pb.RequestOp{putOp("side", "y")},
	})
	if resp.Succeeded {
		t.Fatalf("value compare on an absent key succeeded")
	}
	if kvs := s.get(t, "side").Kvs; len(kvs) != 1 || string(kvs[0].Value) != "y" {
		t.Fatalf("side = %+v, want the failure branch's put", kvs)
	}
}

// A put of a nested transaction keeps its key's value or lease as one of the
// request's own branches does, an absent key refuses the whole Txn when its
// arm runs, and the arm that does not run keeps nothing.
func TestTxnRequests_NestedPutIgnoreValueAndLease(t *testing.T) {
	s := newTxnStack(t)
	ctx := context.Background()
	l, err := s.leaseSvc.Grant(ctx, 60)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	s.txn(t, &pb.TxnRequest{Success: ops(keepPutOp("k", "v1", l.ID, false, false), putOp("m", "m1"))})

	resp := s.txn(t, &pb.TxnRequest{Success: ops(nestedOp(ops(
		keepPutOp("k", "v2", 0, false, true),
		nestedOp(ops(keepPutOp("m", "", l.ID, true, false)), nil),
	), ops(keepPutOp("absent", "", 0, true, false))))})
	for key, want := range map[string]string{"k": "v2", "m": "m1"} {
		kvs := s.get(t, key).Kvs
		if len(kvs) != 1 || string(kvs[0].Value) != want || kvs[0].Lease != l.ID || kvs[0].ModRevision != resp.Header.Revision {
			t.Fatalf("%s = %+v, want %s under lease %d at revision %d", key, kvs, want, l.ID, resp.Header.Revision)
		}
	}

	_, err = s.kv.Txn(ctx, &pb.TxnRequest{Success: ops(putOp("side", "x"),
		nestedOp(ops(keepPutOp("absent", "", 0, true, false)), nil))})
	if !errors.Is(err, rpctypes.ErrGRPCKeyNotFound) {
		t.Fatalf("nested ignore_value on an absent key: err = %v, want %v", err, rpctypes.ErrGRPCKeyNotFound)
	}
	if kvs := s.get(t, "side").Kvs; len(kvs) != 0 {
		t.Fatalf("the refused Txn wrote side = %+v", kvs)
	}
}

// The values puts keep are bounded where the Txn applies, by the bytes the
// branch that runs stores: a Txn keeping too many in the other branch runs,
// one keeping too many in the branch that runs is refused whole, and one
// within the bound keeps every value.
func TestTxnRequests_KeptValuesAreBoundedInTheBranchThatRuns(t *testing.T) {
	s := newTxnStack(t)
	value := strings.Repeat("v", 1<<20)
	keys := maxTxnCommandSize>>20 + 1
	keep := make([]*pb.RequestOp, keys)
	for i := range keep {
		key := fmt.Sprintf("big/%03d", i)
		s.put(t, key, value)
		keep[i] = &pb.RequestOp{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte(key), IgnoreValue: true}}}
	}
	if resp := s.txn(t, &pb.TxnRequest{Success: ops(putOp("small", "s")), Failure: keep}); !resp.Succeeded {
		t.Fatal("the success branch did not run")
	}
	_, err := s.kv.Txn(context.Background(), &pb.TxnRequest{Success: append(ops(putOp("beside", "b")), keep...)})
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("keeping %d MiB: err = %v, want ResourceExhausted", keys, err)
	}
	if kvs := s.get(t, "beside").Kvs; len(kvs) != 0 {
		t.Fatalf("the refused Txn wrote beside = %+v", kvs)
	}
	if kvs := s.get(t, "big/000").Kvs; len(kvs) != 1 || kvs[0].Version != 1 {
		t.Fatal("the refused Txn wrote big/000 again")
	}
	resp := s.txn(t, &pb.TxnRequest{Success: keep[:keys-2]})
	kvs := s.get(t, "big/000").Kvs
	if len(kvs) != 1 || string(kvs[0].Value) != value || kvs[0].Version != 2 || kvs[0].ModRevision != resp.Header.Revision {
		t.Fatalf("big/000: want its value kept at version 2 and revision %d", resp.Header.Revision)
	}
}

// A put in a Txn with ignore_value and a value, or ignore_lease and a lease,
// is refused as etcd refuses it.
func TestTxnRequests_PutIgnoreWithValueOrLeaseIsRefused(t *testing.T) {
	s := newTxnStack(t)
	s.put(t, "k", "v")
	cases := map[*pb.RequestOp]error{
		keepPutOp("k", "v", 0, true, false): rpctypes.ErrGRPCValueProvided,
		keepPutOp("k", "", 7, false, true):  rpctypes.ErrGRPCLeaseProvided,
	}
	for op, want := range cases {
		if _, err := s.kv.Txn(context.Background(), &pb.TxnRequest{Success: []*pb.RequestOp{op}}); !errors.Is(err, want) {
			t.Fatalf("err = %v, want %v", err, want)
		}
	}
}

// A branch, its nested transactions included, that puts one key twice or
// puts a key a delete of the branch covers is refused with etcd's
// duplicate-key error and writes nothing.
func TestTxnRequests_DuplicateKeyIsRefused(t *testing.T) {
	s := newTxnStack(t)
	cases := map[string][]*pb.RequestOp{
		"put twice": {putOp("d/a", "1"), putOp("d/a", "2")},
		"put under a single delete": {
			deleteOp(&pb.DeleteRangeRequest{Key: []byte("d/a")}), putOp("d/a", "1"),
		},
		"put under a ranged delete": {
			putOp("d/b", "1"), deleteOp(&pb.DeleteRangeRequest{Key: []byte("d/"), RangeEnd: []byte("d0")}),
		},
		"put under a delete to the end": {
			deleteOp(&pb.DeleteRangeRequest{Key: []byte("d/"), RangeEnd: []byte{0}}), putOp("z", "1"),
		},
		"nested put of an outer put": {putOp("d/a", "1"), nestedOp(ops(putOp("d/a", "2")), nil)},
		"nested failure of a delete": {
			deleteOp(&pb.DeleteRangeRequest{Key: []byte("d/a")}), nestedOp(nil, ops(putOp("d/a", "2"))),
		},
		"outer put of a nested delete": {
			putOp("d/a", "1"), nestedOp(ops(deleteOp(&pb.DeleteRangeRequest{Key: []byte("d/a")})), nil),
		},
		"two nested txns put one key":    {nestedOp(ops(putOp("d/a", "1")), nil), nestedOp(nil, ops(putOp("d/a", "2")))},
		"nested twice in one nested arm": {nestedOp(ops(putOp("d/a", "1"), putOp("d/a", "2")), nil)},
	}
	for name, branch := range cases {
		for _, req := range []*pb.TxnRequest{{Success: branch}, {Failure: branch}} {
			_, err := s.kv.Txn(context.Background(), req)
			if !errors.Is(err, rpctypes.ErrGRPCDuplicateKey) {
				t.Fatalf("%s: err = %v, want %v", name, err, rpctypes.ErrGRPCDuplicateKey)
			}
		}
		for _, k := range []string{"d/a", "d/b", "z"} {
			if kvs := s.get(t, k).Kvs; len(kvs) != 0 {
				t.Fatalf("%s wrote %s = %+v", name, k, kvs)
			}
		}
	}

	// The two branches of one nested transaction may put the same key, the
	// success and failure branches of the Txn may too, and a delete beside
	// a put of another key is no duplicate.
	ok := map[string]*pb.TxnRequest{
		"both nested arms": {Success: ops(nestedOp(ops(putOp("d/a", "1")), ops(putOp("d/a", "2"))))},
		"both branches":    {Success: []*pb.RequestOp{putOp("d/a", "1")}, Failure: []*pb.RequestOp{putOp("d/a", "2")}},
		"delete beside":    {Success: []*pb.RequestOp{deleteOp(&pb.DeleteRangeRequest{Key: []byte("d/a")}), putOp("d/b", "1")}},
	}
	for name, req := range ok {
		if _, err := s.kv.Txn(context.Background(), req); errors.Is(err, rpctypes.ErrGRPCDuplicateKey) {
			t.Fatalf("%s: refused as a duplicate key", name)
		}
	}
}

func TestTxnRequests_WriteSetsMatchEtcd(t *testing.T) {
	// The client's intervals: on a store that accepts a client key in the
	// 0x00 namespace an all-keys delete covers a key that begins with a
	// 0x00 byte.
	refused := map[string][]*pb.RequestOp{
		"all keys, 0x00 key": {
			deleteOp(&pb.DeleteRangeRequest{Key: []byte{0}, RangeEnd: []byte{0}}),
			putOp("\x00k", "1"),
		},
		"from key on": {
			deleteOp(&pb.DeleteRangeRequest{Key: []byte("m"), RangeEnd: []byte{0}}),
			putOp("zzz", "1"),
		},
		// A nested arm's put meets the level's delete.
		"nested put under a delete": {
			deleteOp(&pb.DeleteRangeRequest{Key: []byte("c"), RangeEnd: []byte("e")}),
			nestedOp(ops(putOp("d", "1")), nil),
		},
		// A later nested delete meets an earlier sibling's put.
		"nested delete after nested put": {
			nestedOp(ops(putOp("k", "1")), nil),
			nestedOp(ops(deleteOp(&pb.DeleteRangeRequest{Key: []byte("a"), RangeEnd: []byte("z")})), nil),
		},
		"nested else delete after nested put": {
			nestedOp(nil, ops(putOp("k", "1"))),
			nestedOp(nil, ops(deleteOp(&pb.DeleteRangeRequest{Key: []byte("k")}))),
		},
	}
	for name, reqs := range refused {
		if _, err := txnBranch(reqs, allKeysStart, txnReadsOrdered); !errors.Is(err, rpctypes.ErrGRPCDuplicateKey) {
			t.Errorf("%s: err = %v, want the duplicate-key error", name, err)
		}
	}
	allowed := map[string][]*pb.RequestOp{
		"0x00 key outside the range": {
			deleteOp(&pb.DeleteRangeRequest{Key: []byte("a"), RangeEnd: []byte{0}}),
			putOp("\x00k", "1"),
		},
		// The two arms of one nested transaction never both run.
		"one nested txn's arms": {
			nestedOp(ops(putOp("k", "1")), ops(deleteOp(&pb.DeleteRangeRequest{Key: []byte("k")}))),
		},
		"disjoint siblings": {
			nestedOp(ops(putOp("k", "1")), nil),
			nestedOp(ops(deleteOp(&pb.DeleteRangeRequest{Key: []byte("l"), RangeEnd: []byte("m")})), nil),
		},
	}
	for name, reqs := range allowed {
		if _, err := txnBranch(reqs, allKeysStart, txnReadsOrdered); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// A range inside a Txn honours the sort, the revision bounds, limit,
// count_only and keys_only as Range does, the sort and bounds before the
// limit.
func TestTxnRequests_RangeSortBoundsLimit(t *testing.T) {
	s := newTxnStack(t)
	// Created in the order c, a, b, then a is written again.
	s.put(t, "s/c", "3")
	ra := s.put(t, "s/a", "2").Header.Revision
	rb := s.put(t, "s/b", "1").Header.Revision
	s.put(t, "s/a", "4")
	rng := func(r *pb.RangeRequest) *pb.RangeRequest {
		r.Key, r.RangeEnd = []byte("s/"), []byte("s0")
		return r
	}
	keys := func(rr *pb.RangeResponse) string {
		var out string
		for _, kv := range rr.Kvs {
			out += string(kv.Key[2:])
		}
		return out
	}
	cases := []struct {
		name     string
		req      *pb.RangeRequest
		want     string
		more     bool
		noValues bool
	}{
		{"key descend", rng(&pb.RangeRequest{SortOrder: pb.RangeRequest_DESCEND}), "cba", false, false},
		{"create ascend limit 2", rng(&pb.RangeRequest{SortTarget: pb.RangeRequest_CREATE, Limit: 2}), "ca", true, false},
		{"mod descend limit 1", rng(&pb.RangeRequest{SortOrder: pb.RangeRequest_DESCEND, SortTarget: pb.RangeRequest_MOD, Limit: 1}), "a", true, false},
		{"version descend", rng(&pb.RangeRequest{SortOrder: pb.RangeRequest_DESCEND, SortTarget: pb.RangeRequest_VERSION}), "abc", false, false},
		{"value ascend keys only", rng(&pb.RangeRequest{SortTarget: pb.RangeRequest_VALUE, KeysOnly: true}), "bca", false, true},
		{"min mod before limit", rng(&pb.RangeRequest{MinModRevision: rb, Limit: 1}), "a", true, false},
		{"max mod", rng(&pb.RangeRequest{MaxModRevision: rb}), "bc", false, false},
		{"min create before limit", rng(&pb.RangeRequest{MinCreateRevision: ra, Limit: 2}), "ab", false, false},
		{"max create sorted", rng(&pb.RangeRequest{MaxCreateRevision: ra, SortOrder: pb.RangeRequest_DESCEND, SortTarget: pb.RangeRequest_MOD}), "ac", false, false},
	}
	for _, c := range cases {
		resp := s.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{rangeOp(c.req)}})
		rr := resp.Responses[0].GetResponseRange()
		if got := keys(rr); got != c.want || rr.More != c.more || rr.Count != 3 {
			t.Fatalf("%s: keys %q more %v count %d, want %q more %v count 3", c.name, got, rr.More, rr.Count, c.want, c.more)
		}
		for _, kv := range rr.Kvs {
			if (len(kv.Value) == 0) != c.noValues {
				t.Fatalf("%s: value %q, keys only %v", c.name, kv.Value, c.noValues)
			}
		}
	}
	resp := s.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{
		rangeOp(rng(&pb.RangeRequest{CountOnly: true, SortOrder: pb.RangeRequest_DESCEND, Limit: 1})),
	}})
	if rr := resp.Responses[0].GetResponseRange(); len(rr.Kvs) != 0 || rr.Count != 3 {
		t.Fatalf("count_only = %d kvs count %d, want 0 and 3", len(rr.Kvs), rr.Count)
	}
}

// An ascending key range inside a Txn answers in bytewise key order, as
// Range does, whatever order the store visits keys of unequal length in:
// with p/b and p/aa, the first key of a limit-1 range is p/aa.
func TestTxnRequests_RangeAscendUnequalKeyLengths(t *testing.T) {
	s := newTxnStack(t)
	s.put(t, "p/b", "1")
	s.put(t, "p/aa", "2")
	s.put(t, "p/c", "3")
	for _, limit := range []int64{1, 2} {
		resp := s.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{
			rangeOp(&pb.RangeRequest{Key: []byte("p/"), RangeEnd: []byte("p0"), Limit: limit}),
		}})
		rr := resp.Responses[0].GetResponseRange()
		want := []string{"p/aa", "p/b"}[:limit]
		if len(rr.Kvs) != len(want) || !rr.More {
			t.Fatalf("limit %d: %d keys more %v, want %v more", limit, len(rr.Kvs), rr.More, want)
		}
		for i, kv := range rr.Kvs {
			if string(kv.Key) != want[i] {
				t.Fatalf("limit %d: key %d is %q, want %q", limit, i, kv.Key, want[i])
			}
		}
	}
}

// A count-only range inside a Txn answers the count of keys whose values
// together pass the 4 MiB reply bound, as a standalone count-only Range
// does, and the Txn's put is written.
func TestTxnRequests_RangeCountOnlyOverReplyBound(t *testing.T) {
	s := newTxnStack(t)
	big := strings.Repeat("x", 1<<20)
	for i := 0; i < 5; i++ {
		s.put(t, fmt.Sprintf("c/%d", i), big)
	}
	resp := s.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{
		rangeOp(&pb.RangeRequest{Key: []byte("c/"), RangeEnd: []byte("c0"), CountOnly: true}),
		{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte("written"), Value: []byte("v")}}},
	}})
	rr := resp.Responses[0].GetResponseRange()
	if rr.Count != 5 || len(rr.Kvs) != 0 {
		t.Fatalf("count-only range = count %d, %d kvs; want count 5, no kvs", rr.Count, len(rr.Kvs))
	}
	got := s.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{
		rangeOp(&pb.RangeRequest{Key: []byte("written")}),
	}})
	if kvs := got.Responses[0].GetResponseRange().Kvs; len(kvs) != 1 || string(kvs[0].Value) != "v" {
		t.Fatalf("written = %v, want v", kvs)
	}
}

// hookedTxn runs before ahead of the next Execute: a deterministic write
// between the listener's plan and the entry.
type hookedTxn struct {
	service.TransactionServicer
	before func()
	calls  int
}

func (h *hookedTxn) Execute(ctx context.Context, compares []service.Compare, success, failure []service.Op) (*service.TransactionResponse, error) {
	if before := h.before; before != nil {
		h.before = nil
		before()
	}
	h.calls++
	return h.TransactionServicer.Execute(ctx, compares, success, failure)
}

// A kept key written just before the entry: the put keeps the newer value and
// lease, at the first entry, with the companion put written exactly once.
func TestTxnRequests_KeptKeyChangedBeforeTheEntry(t *testing.T) {
	s := newTxnStack(t)
	ctx := context.Background()
	l1, err := s.leaseSvc.Grant(ctx, 60)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	s.put(t, "k", "old")
	stored := s.kv.txSvc
	hook := &hookedTxn{TransactionServicer: stored}
	hook.before = func() {
		s.kv.txSvc = stored
		if _, err := s.kv.Put(ctx, &pb.PutRequest{Key: []byte("k"), Value: []byte("newer"), Lease: l1.ID}); err != nil {
			t.Errorf("interleaved put: %v", err)
		}
	}
	s.kv.txSvc = hook
	resp := s.txn(t, &pb.TxnRequest{Success: ops(keepPutOp("k", "", 0, true, true), putOp("companion", "c"))})
	if !resp.Succeeded || hook.calls != 1 {
		t.Fatalf("txn = %+v after %d entries, want success at the first", resp, hook.calls)
	}
	kvs := s.get(t, "k").Kvs
	if len(kvs) != 1 || string(kvs[0].Value) != "newer" || kvs[0].Lease != l1.ID || kvs[0].Version != 3 {
		t.Fatalf("k = %+v, want the newer value under lease %d at version 3", kvs, l1.ID)
	}
	if c := s.get(t, "companion").Kvs; len(c) != 1 || c[0].Version != 1 {
		t.Fatalf("companion = %+v, want written once", c)
	}
}

// The lease of a key only the branch the compares did not choose keeps is
// revoked, and the key with it, just before the entry: the chosen branch does
// not depend on either and commits at the first entry, at any depth.
func TestTxnRequests_UnchosenBranchKeptLeaseDoesNotAbort(t *testing.T) {
	keep := keepPutOp("hot", "", 0, true, true)
	for name, unchosen := range map[string][]*pb.RequestOp{
		"outer":  ops(keep),
		"nested": ops(nestedOp(ops(keep), nil)),
	} {
		s := newTxnStack(t)
		ctx := context.Background()
		l1, err := s.leaseSvc.Grant(ctx, 60)
		if err != nil {
			t.Fatalf("Grant: %v", err)
		}
		s.txn(t, &pb.TxnRequest{Success: ops(keepPutOp("hot", "0", l1.ID, false, false))})
		hook := &hookedTxn{TransactionServicer: s.kv.txSvc}
		hook.before = func() {
			if err := s.leaseSvc.Revoke(ctx, l1.ID); err != nil {
				t.Errorf("Revoke: %v", err)
			}
		}
		s.kv.txSvc = hook
		resp := s.txn(t, &pb.TxnRequest{
			Compare: []*pb.Compare{valueCmp("absent", pb.Compare_EQUAL, "x")},
			Success: unchosen,
			Failure: ops(putOp("chosen", "1")),
		})
		if resp.Succeeded || hook.calls != 1 {
			t.Fatalf("%s: txn = %+v after %d entries, want the failure branch at the first", name, resp, hook.calls)
		}
		if got := s.get(t, "chosen").Kvs; len(got) != 1 {
			t.Fatalf("%s: chosen = %+v, want written", name, got)
		}
	}
}

// The lease a put keeps is revoked, and the key with it, just before the
// entry: the Txn answers etcd's key-not-found error for the now absent key,
// writing nothing, not the lease's not-found error.
func TestTxnRequests_KeptLeaseRevokedBeforeTheEntry(t *testing.T) {
	s := newTxnStack(t)
	ctx := context.Background()
	l1, err := s.leaseSvc.Grant(ctx, 60)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	s.txn(t, &pb.TxnRequest{Success: ops(keepPutOp("k", "v", l1.ID, false, false))})
	hook := &hookedTxn{TransactionServicer: s.kv.txSvc}
	hook.before = func() {
		if err := s.leaseSvc.Revoke(ctx, l1.ID); err != nil {
			t.Errorf("Revoke: %v", err)
		}
	}
	s.kv.txSvc = hook
	_, err = s.kv.Txn(ctx, &pb.TxnRequest{Success: ops(keepPutOp("k", "v2", 0, false, true), putOp("companion", "c"))})
	if !errors.Is(err, rpctypes.ErrGRPCKeyNotFound) {
		t.Fatalf("err = %v, want etcd's key-not-found error", err)
	}
	if got := s.get(t, "companion").Kvs; len(got) != 0 {
		t.Fatalf("companion = %+v, want nothing written", got)
	}
}
