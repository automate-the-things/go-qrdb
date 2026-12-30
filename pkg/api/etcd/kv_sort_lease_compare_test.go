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
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
)

// A keys-only Range sorted by value sorts on the stored values, then clears
// them: with a limit of one it answers the key of the smallest value, with
// no value, and more set.
func TestRange_KeysOnlySortByValue(t *testing.T) {
	s := newTxnStack(t)
	s.put(t, "a", "3")
	s.put(t, "bb", "1")
	s.put(t, "c", "2")
	for _, tc := range []struct {
		order pb.RangeRequest_SortOrder
		want  string
	}{
		{pb.RangeRequest_ASCEND, "bb"},
		{pb.RangeRequest_DESCEND, "a"},
	} {
		resp, err := s.kv.Range(context.Background(), &pb.RangeRequest{
			Key: []byte("a"), RangeEnd: []byte("d"), KeysOnly: true, Limit: 1,
			SortTarget: pb.RangeRequest_VALUE, SortOrder: tc.order,
		})
		if err != nil {
			t.Fatalf("Range %v: %v", tc.order, err)
		}
		if len(resp.Kvs) != 1 || string(resp.Kvs[0].Key) != tc.want {
			t.Fatalf("Range %v = %v, want only %q", tc.order, resp.Kvs, tc.want)
		}
		if resp.Kvs[0].Value != nil {
			t.Fatalf("keys-only Range %v answered value %q", tc.order, resp.Kvs[0].Value)
		}
		if !resp.More || resp.Count != 3 {
			t.Fatalf("Range %v more=%v count=%d, want more and count 3", tc.order, resp.More, resp.Count)
		}
	}
}

// A Put and a Txn put naming a revoked lease answer etcd's lease-not-found,
// which the client recognises, not Internal.
func TestPut_RevokedLeaseIsLeaseNotFound(t *testing.T) {
	s := newTxnStack(t)
	ctx := context.Background()
	l, err := s.leaseSvc.Grant(ctx, 60)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	if err := s.leaseSvc.Revoke(ctx, l.ID); err != nil {
		t.Fatalf("Revoke: %v", err)
	}
	_, err = s.kv.Put(ctx, &pb.PutRequest{Key: []byte("k"), Value: []byte("v"), Lease: l.ID})
	if !errors.Is(err, rpctypes.ErrGRPCLeaseNotFound) {
		t.Fatalf("Put with a revoked lease = %v, want %v", err, rpctypes.ErrGRPCLeaseNotFound)
	}
	op := &pb.RequestOp{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{
		Key: []byte("k"), Value: []byte("v"), Lease: l.ID,
	}}}
	_, err = s.kv.Txn(ctx, &pb.TxnRequest{Success: []*pb.RequestOp{op}})
	if !errors.Is(err, rpctypes.ErrGRPCLeaseNotFound) {
		t.Fatalf("Txn put with a revoked lease = %v, want %v", err, rpctypes.ErrGRPCLeaseNotFound)
	}
	if got := s.get(t, "k"); len(got.Kvs) != 0 {
		t.Fatalf("a refused put stored %v", got.Kvs)
	}
}

// A value compare on an absent key fails, as etcd's does, whether it asks for
// the empty value or for any other: the failure branch runs and the success
// branch's put creates nothing. On a present empty value the compare holds.
func TestTxn_ValueCompareOnAbsentKeyFailsAnyOperand(t *testing.T) {
	s := newTxnStack(t)
	ctx := context.Background()
	for _, result := range []pb.Compare_CompareResult{pb.Compare_EQUAL, pb.Compare_NOT_EQUAL} {
		resp, err := s.kv.Txn(ctx, &pb.TxnRequest{
			Compare: []*pb.Compare{{
				Key: []byte("absent"), Target: pb.Compare_VALUE, Result: result,
				TargetUnion: &pb.Compare_Value{Value: []byte{}},
			}},
			Success: []*pb.RequestOp{putOp("absent", "created")},
		})
		if err != nil {
			t.Fatalf("Txn %v: %v", result, err)
		}
		if resp.Succeeded {
			t.Fatalf("value compare %v on an absent key succeeded", result)
		}
		if got := s.get(t, "absent"); len(got.Kvs) != 0 {
			t.Fatalf("value compare %v on an absent key created it: %v", result, got.Kvs)
		}
	}
	s.put(t, "empty", "")
	resp, err := s.kv.Txn(ctx, &pb.TxnRequest{
		Compare: []*pb.Compare{{
			Key: []byte("empty"), Target: pb.Compare_VALUE, Result: pb.Compare_EQUAL,
			TargetUnion: &pb.Compare_Value{Value: []byte{}},
		}},
		Success: []*pb.RequestOp{putOp("empty", "updated")},
	})
	if err != nil || !resp.Succeeded {
		t.Fatalf("value compare on a present empty value = %v, %v; want it to hold", resp, err)
	}
}
