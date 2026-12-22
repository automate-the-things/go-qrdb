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
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// wantEtcdError fails unless err is the etcd error want (same code and
// message, which is how an etcd client recognises it).
func wantEtcdError(t *testing.T, name string, err, want error) {
	t.Helper()
	got, exp := status.Convert(err), status.Convert(want)
	if err == nil || got.Code() != exp.Code() || got.Message() != exp.Message() {
		t.Fatalf("%s: err = %v, want %v", name, err, want)
	}
}

func TestDeleteRange_RangeIsOneEntryAtOneRevision(t *testing.T) {
	s := newTxnStack(t)
	s.put(t, "d/1", "a")
	s.put(t, "d/2", "b")
	s.put(t, "d/3", "c")
	s.put(t, "e", "keep")
	before := s.get(t, "e").Header.Revision

	resp, err := s.kv.DeleteRange(context.Background(), &pb.DeleteRangeRequest{
		Key: []byte("d/"), RangeEnd: []byte("d0"), PrevKv: true})
	if err != nil {
		t.Fatalf("DeleteRange: %v", err)
	}
	if resp.Deleted != 3 || len(resp.PrevKvs) != 3 {
		t.Fatalf("DeleteRange = %+v, want Deleted 3 with 3 prev_kvs", resp)
	}
	if string(resp.PrevKvs[0].Value) != "a" || string(resp.PrevKvs[2].Value) != "c" {
		t.Fatalf("prev_kvs = %+v", resp.PrevKvs)
	}
	// Three keys deleted in one entry move the revision by one.
	if resp.Header.Revision != before+1 {
		t.Fatalf("header revision = %d, want %d (one revision for the whole range)", resp.Header.Revision, before+1)
	}
	if got := s.get(t, "e").Header.Revision; got != before+1 {
		t.Fatalf("store revision = %d, want %d", got, before+1)
	}
	for _, k := range []string{"d/1", "d/2", "d/3"} {
		if len(s.get(t, k).Kvs) != 0 {
			t.Fatalf("%s still live", k)
		}
	}
	if len(s.get(t, "e").Kvs) != 1 {
		t.Fatal("key outside the range was deleted")
	}
}

func TestDeleteRange_ReportsTheKeysActuallyDeleted(t *testing.T) {
	s := newTxnStack(t)
	s.put(t, "k", "v")
	before := s.get(t, "k").Header.Revision
	ctx := context.Background()

	absent, err := s.kv.DeleteRange(ctx, &pb.DeleteRangeRequest{Key: []byte("absent")})
	if err != nil {
		t.Fatalf("DeleteRange absent: %v", err)
	}
	if absent.Deleted != 0 || absent.Header.Revision != before {
		t.Fatalf("absent key: Deleted %d at %d, want 0 at %d", absent.Deleted, absent.Header.Revision, before)
	}

	one, err := s.kv.DeleteRange(ctx, &pb.DeleteRangeRequest{Key: []byte("k"), PrevKv: true})
	if err != nil {
		t.Fatalf("DeleteRange k: %v", err)
	}
	if one.Deleted != 1 || len(one.PrevKvs) != 1 || string(one.PrevKvs[0].Value) != "v" {
		t.Fatalf("delete k = %+v, want Deleted 1 with prev v", one)
	}

	again, err := s.kv.DeleteRange(ctx, &pb.DeleteRangeRequest{Key: []byte("k")})
	if err != nil {
		t.Fatalf("DeleteRange k again: %v", err)
	}
	if again.Deleted != 0 || again.Header.Revision != one.Header.Revision {
		t.Fatalf("second delete: Deleted %d at %d, want 0 at %d", again.Deleted, again.Header.Revision, one.Header.Revision)
	}

	if _, err := s.kv.DeleteRange(ctx, &pb.DeleteRangeRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("empty key: err = %v, want InvalidArgument", err)
	}
}

func TestPut_PrevKvFromItsOwnEntry(t *testing.T) {
	s := newTxnStack(t)
	first := s.put(t, "k", "v1")

	resp, err := s.kv.Put(context.Background(), &pb.PutRequest{Key: []byte("k"), Value: []byte("v2"), PrevKv: true})
	if err != nil {
		t.Fatalf("Put prev_kv: %v", err)
	}
	if resp.PrevKv == nil || string(resp.PrevKv.Value) != "v1" || resp.PrevKv.ModRevision != first.Header.Revision {
		t.Fatalf("prev_kv = %+v, want v1 at %d", resp.PrevKv, first.Header.Revision)
	}
	cur := s.get(t, "k").Kvs[0]
	if string(cur.Value) != "v2" || cur.ModRevision != resp.Header.Revision {
		t.Fatalf("k = %+v, want v2 written at the header revision %d", cur, resp.Header.Revision)
	}

	fresh, err := s.kv.Put(context.Background(), &pb.PutRequest{Key: []byte("new"), Value: []byte("v"), PrevKv: true})
	if err != nil {
		t.Fatalf("Put new: %v", err)
	}
	if fresh.PrevKv != nil {
		t.Fatalf("prev_kv of a new key = %+v, want none", fresh.PrevKv)
	}
}

func TestPut_IgnoreValueKeepsTheValue(t *testing.T) {
	s := newTxnStack(t)
	ctx := context.Background()
	l, err := s.leaseSvc.Grant(ctx, 60)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	s.put(t, "k", "keep")

	resp, err := s.kv.Put(ctx, &pb.PutRequest{Key: []byte("k"), IgnoreValue: true, Lease: l.ID, PrevKv: true})
	if err != nil {
		t.Fatalf("Put ignore_value: %v", err)
	}
	if resp.PrevKv == nil || string(resp.PrevKv.Value) != "keep" {
		t.Fatalf("prev_kv = %+v, want keep", resp.PrevKv)
	}
	cur := s.get(t, "k").Kvs[0]
	if string(cur.Value) != "keep" || cur.Lease != l.ID || cur.ModRevision != resp.Header.Revision {
		t.Fatalf("k = %+v, want value keep, lease %d, written at %d", cur, l.ID, resp.Header.Revision)
	}

	_, err = s.kv.Put(ctx, &pb.PutRequest{Key: []byte("k"), IgnoreValue: true, Value: []byte("x")})
	wantEtcdError(t, "ignore_value with a value", err, rpctypes.ErrGRPCValueProvided)
	_, err = s.kv.Put(ctx, &pb.PutRequest{Key: []byte("absent"), IgnoreValue: true})
	wantEtcdError(t, "ignore_value on an absent key", err, rpctypes.ErrGRPCKeyNotFound)
}

func TestPut_IgnoreLeaseKeepsTheLease(t *testing.T) {
	s := newTxnStack(t)
	ctx := context.Background()
	l, err := s.leaseSvc.Grant(ctx, 60)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	if _, err := s.kv.Put(ctx, &pb.PutRequest{Key: []byte("k"), Value: []byte("v1"), Lease: l.ID}); err != nil {
		t.Fatalf("Put leased: %v", err)
	}

	resp, err := s.kv.Put(ctx, &pb.PutRequest{Key: []byte("k"), Value: []byte("v2"), IgnoreLease: true})
	if err != nil {
		t.Fatalf("Put ignore_lease: %v", err)
	}
	cur := s.get(t, "k").Kvs[0]
	if string(cur.Value) != "v2" || cur.Lease != l.ID || cur.ModRevision != resp.Header.Revision {
		t.Fatalf("k = %+v, want value v2, lease %d, written at %d", cur, l.ID, resp.Header.Revision)
	}

	// Without ignore_lease a put replaces the lease (here with none).
	s.put(t, "k", "v3")
	if got := s.get(t, "k").Kvs[0].Lease; got != 0 {
		t.Fatalf("plain put kept lease %d, want 0", got)
	}

	_, err = s.kv.Put(ctx, &pb.PutRequest{Key: []byte("k"), IgnoreLease: true, Lease: l.ID})
	wantEtcdError(t, "ignore_lease with a lease", err, rpctypes.ErrGRPCLeaseProvided)
	_, err = s.kv.Put(ctx, &pb.PutRequest{Key: []byte("absent"), Value: []byte("v"), IgnoreLease: true})
	wantEtcdError(t, "ignore_lease on an absent key", err, rpctypes.ErrGRPCKeyNotFound)
}

// A server built without a transaction service still answers a plain put,
// as one MVCC write at one revision; a put that keeps the current value or
// lease needs a transaction's compare and is refused.
func TestPut_WithoutTransactionService(t *testing.T) {
	s := newTxnStack(t)
	s.kv.txSvc = nil
	ctx := context.Background()
	first := s.put(t, "k", "v1")

	resp, err := s.kv.Put(ctx, &pb.PutRequest{Key: []byte("k"), Value: []byte("v2"), PrevKv: true})
	if err != nil {
		t.Fatalf("Put without txSvc: %v", err)
	}
	if resp.PrevKv == nil || string(resp.PrevKv.Value) != "v1" {
		t.Fatalf("prev_kv = %+v, want v1", resp.PrevKv)
	}
	if resp.Header.Revision != first.Header.Revision+1 {
		t.Fatalf("revision = %d, want %d", resp.Header.Revision, first.Header.Revision+1)
	}
	cur := s.get(t, "k").Kvs[0]
	if string(cur.Value) != "v2" || cur.ModRevision != resp.Header.Revision {
		t.Fatalf("k = %+v, want v2 written at %d", cur, resp.Header.Revision)
	}

	for name, req := range map[string]*pb.PutRequest{
		"ignore_value": {Key: []byte("k"), IgnoreValue: true},
		"ignore_lease": {Key: []byte("k"), Value: []byte("x"), IgnoreLease: true},
	} {
		_, err := s.kv.Put(ctx, req)
		if status.Code(err) != codes.Unimplemented {
			t.Fatalf("%s without txSvc: err = %v, want Unimplemented", name, err)
		}
	}
	if got := string(s.get(t, "k").Kvs[0].Value); got != "v2" {
		t.Fatalf("k = %q after refused puts, want v2", got)
	}
}

// A server built without a transaction service still deletes a single key
// through the MVCC service; a key range needs a transaction and is refused.
func TestDeleteRange_WithoutTransactionService(t *testing.T) {
	s := newTxnStack(t)
	s.kv.txSvc = nil
	ctx := context.Background()
	s.put(t, "a", "1")
	put := s.put(t, "b", "2")

	resp, err := s.kv.DeleteRange(ctx, &pb.DeleteRangeRequest{Key: []byte("a"), PrevKv: true})
	if err != nil {
		t.Fatalf("DeleteRange without txSvc: %v", err)
	}
	if resp.Deleted != 1 || len(resp.PrevKvs) != 1 || string(resp.PrevKvs[0].Value) != "1" {
		t.Fatalf("delete a = %+v, want 1 deleted with prev value 1", resp)
	}
	if resp.Header.Revision != put.Header.Revision+1 {
		t.Fatalf("revision = %d, want %d", resp.Header.Revision, put.Header.Revision+1)
	}
	if n := len(s.get(t, "a").Kvs); n != 0 {
		t.Fatalf("a still present after delete (%d kvs)", n)
	}

	absent, err := s.kv.DeleteRange(ctx, &pb.DeleteRangeRequest{Key: []byte("a")})
	if err != nil || absent.Deleted != 0 || absent.Header.Revision != resp.Header.Revision {
		t.Fatalf("delete absent = %+v, %v; want 0 deleted at %d", absent, err, resp.Header.Revision)
	}

	_, err = s.kv.DeleteRange(ctx, &pb.DeleteRangeRequest{Key: []byte("a"), RangeEnd: []byte("c")})
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("range delete without txSvc: err = %v, want Unimplemented", err)
	}
	if n := len(s.get(t, "b").Kvs); n != 1 {
		t.Fatalf("b removed by a refused range delete")
	}
}
