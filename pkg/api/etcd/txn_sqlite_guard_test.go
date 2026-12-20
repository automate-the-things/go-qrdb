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
	"strings"
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/sqlitevfs"
)

// A Put, a Txn put and a Txn single-key delete of a SQLite page key are
// refused with the error sqlitevfs.GuardedMVCC returns, and the stored page
// is unchanged: the listener writes through the transaction service, which
// does not pass the MVCC key guard. A put of an ordinary key still runs.
func TestTxn_SQLitePageKeyRefused(t *testing.T) {
	s := newTxnStack(t)
	ctx := context.Background()
	page, err := sqlitevfs.PageKey("app", 1)
	if err != nil {
		t.Fatalf("PageKey: %v", err)
	}
	if err := s.kv.mvccSvc.Put(ctx, string(page), []byte("page-1")); err != nil {
		t.Fatalf("seed page: %v", err)
	}
	want := (&service.SQLiteKeyError{Key: string(page)}).Error()
	refused := func(name string, err error) {
		t.Helper()
		if err == nil {
			t.Fatalf("%s of a SQLite page key: nil error, want the key guard's refusal", name)
		}
		if got := err.Error(); !strings.Contains(got, want) {
			t.Fatalf("%s of a SQLite page key = %q, want it to carry %q", name, got, want)
		}
	}

	_, err = s.kv.Put(ctx, &pb.PutRequest{Key: page, Value: []byte("overwritten")})
	refused("Put", err)
	_, err = s.kv.Txn(ctx, &pb.TxnRequest{Success: []*pb.RequestOp{putOp("plain", "v"), putOp(string(page), "overwritten")}})
	refused("Txn success put", err)
	_, err = s.kv.Txn(ctx, &pb.TxnRequest{Failure: []*pb.RequestOp{putOp(string(page), "overwritten")}})
	refused("Txn failure put", err)
	_, err = s.kv.Txn(ctx, &pb.TxnRequest{Success: []*pb.RequestOp{deleteOp(&pb.DeleteRangeRequest{Key: page})}})
	refused("Txn delete", err)
	_, err = s.kv.DeleteRange(ctx, &pb.DeleteRangeRequest{Key: page})
	refused("DeleteRange", err)

	got := s.get(t, string(page))
	if len(got.Kvs) != 1 || string(got.Kvs[0].Value) != "page-1" {
		t.Fatalf("stored page after the refused writes = %v, want page-1 unchanged", got.Kvs)
	}
	if plain := s.get(t, "plain"); len(plain.Kvs) != 0 {
		t.Fatalf("a refused Txn wrote its other put: %v", plain.Kvs)
	}
	s.put(t, "plain", "v")
}

// A ranged DeleteRange over ordinary keys and SQLite keys removes the
// ordinary keys and leaves every SQLite key, in one entry: the deleted count
// and prev_kvs name only the ordinary keys. A range wholly inside the SQLite
// key space is refused with the key guard's error.
func TestDeleteRange_RangeSparesSQLiteKeys(t *testing.T) {
	s := newTxnStack(t)
	ctx := context.Background()
	page, err := sqlitevfs.PageKey("app", 1)
	if err != nil {
		t.Fatalf("PageKey: %v", err)
	}
	meta, err := sqlitevfs.MetaKey("app")
	if err != nil {
		t.Fatalf("MetaKey: %v", err)
	}
	for _, k := range [][]byte{page, meta} {
		if err := s.kv.mvccSvc.Put(ctx, string(k), []byte("protected")); err != nil {
			t.Fatalf("seed %q: %v", k, err)
		}
	}
	s.put(t, "a", "1")
	s.put(t, "t", "2")

	resp, err := s.kv.DeleteRange(ctx, &pb.DeleteRangeRequest{Key: []byte("a"), RangeEnd: []byte("z"), PrevKv: true})
	if err != nil {
		t.Fatalf("DeleteRange over ordinary and SQLite keys: %v", err)
	}
	if resp.Deleted != 2 || len(resp.PrevKvs) != 2 ||
		string(resp.PrevKvs[0].Key) != "a" || string(resp.PrevKvs[1].Key) != "t" {
		t.Fatalf("DeleteRange = deleted %d prev %v, want the 2 ordinary keys a and t", resp.Deleted, resp.PrevKvs)
	}
	for _, k := range [][]byte{page, meta} {
		if got := s.get(t, string(k)); len(got.Kvs) != 1 || string(got.Kvs[0].Value) != "protected" {
			t.Fatalf("SQLite key %q after the ranged delete = %v, want it unchanged", k, got.Kvs)
		}
	}
	for _, k := range []string{"a", "t"} {
		if got := s.get(t, k); len(got.Kvs) != 0 {
			t.Fatalf("ordinary key %q survived the ranged delete", k)
		}
	}

	// A range over the SQLite key space alone leaves every key a database
	// owns in place: it deletes none of them.
	resp, err = s.kv.DeleteRange(ctx, &pb.DeleteRangeRequest{Key: []byte("sqlite/"), RangeEnd: []byte("sqlite0")})
	if err != nil {
		t.Fatalf("DeleteRange of the SQLite key space: %v", err)
	}
	if resp.Deleted != 0 {
		t.Fatalf("DeleteRange of the SQLite key space deleted %d keys, want 0", resp.Deleted)
	}
	if got := s.get(t, string(page)); len(got.Kvs) != 1 {
		t.Fatalf("SQLite page deleted by a refused range: %v", got.Kvs)
	}
}
