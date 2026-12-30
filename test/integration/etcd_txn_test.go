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

//go:build integration

package integration_test

import (
	"context"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// TestEtcd_TxnBranchIsOneRevision proves that a chosen branch of puts (one
// with prev_kv), a ranged delete, a ranged get and a nested transaction takes
// one revision, each operation answering with its own response.
func TestEtcd_TxnBranchIsOneRevision(t *testing.T) {
	_, etcdPort, ca := startSingleNodeWithEtcd(t)
	cli := newEtcdClient(t, ca, etcdPort)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	for _, k := range []string{"/br/a", "/br/del/1", "/br/del/2", "/br/get/1", "/br/get/2"} {
		if _, err := cli.Put(ctx, k, "v0"); err != nil {
			t.Fatalf("Put %s: %v", k, err)
		}
	}

	resp, err := cli.Txn(ctx).
		If(clientv3.Compare(clientv3.Version("/br/get/").WithPrefix(), ">", 0)).
		Then(
			clientv3.OpPut("/br/a", "v1", clientv3.WithPrevKV()),
			clientv3.OpPut("/br/b", "v1"),
			clientv3.OpDelete("/br/del/", clientv3.WithPrefix()),
			clientv3.OpGet("/br/get/", clientv3.WithPrefix()),
			clientv3.OpTxn(
				[]clientv3.Cmp{clientv3.Compare(clientv3.ModRevision("/br/absent"), "=", 0)},
				[]clientv3.Op{clientv3.OpPut("/br/nested", "v1")},
				nil,
			),
		).
		Commit()
	if err != nil {
		t.Fatalf("Txn: %v", err)
	}
	if !resp.Succeeded || len(resp.Responses) != 5 {
		t.Fatalf("Txn: succeeded=%v responses=%d, want true and 5", resp.Succeeded, len(resp.Responses))
	}

	putA := resp.Responses[0].GetResponsePut()
	if putA == nil || putA.PrevKv == nil || string(putA.PrevKv.Value) != "v0" {
		t.Errorf("put with prev_kv: got %v, want prev value v0", resp.Responses[0])
	}
	if del := resp.Responses[2].GetResponseDeleteRange(); del == nil || del.Deleted != 2 {
		t.Errorf("ranged delete: got %v, want 2 deleted", resp.Responses[2])
	}
	if rng := resp.Responses[3].GetResponseRange(); rng == nil || len(rng.Kvs) != 2 {
		t.Errorf("ranged get: got %v, want 2 kvs", resp.Responses[3])
	}
	nested := resp.Responses[4].GetResponseTxn()
	if nested == nil || !nested.Succeeded || len(nested.Responses) != 1 {
		t.Errorf("nested txn: got %v, want succeeded with one response", resp.Responses[4])
	}

	rev := resp.Header.Revision
	for _, k := range []string{"/br/a", "/br/b", "/br/nested"} {
		get, err := cli.Get(ctx, k)
		if err != nil {
			t.Fatalf("Get %s: %v", k, err)
		}
		if len(get.Kvs) != 1 || get.Kvs[0].ModRevision != rev {
			t.Errorf("%s: got %v, want mod revision %d (the Txn's one revision)", k, get.Kvs, rev)
		}
	}
	gone, err := cli.Get(ctx, "/br/del/", clientv3.WithPrefix())
	if err != nil {
		t.Fatalf("Get deleted range: %v", err)
	}
	if len(gone.Kvs) != 0 {
		t.Errorf("deleted range: %d kvs remain, want 0", len(gone.Kvs))
	}
}

// TestEtcd_TxnLeaseCompare proves that the upstream client's compare on a
// lease decides a transaction, at the top level and nested, over one key, a
// prefix and an absent key, and that a put in the chosen branch attaches the
// lease it names.
func TestEtcd_TxnLeaseCompare(t *testing.T) {
	_, etcdPort, ca := startSingleNodeWithEtcd(t)
	cli := newEtcdClient(t, ca, etcdPort)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	granted, err := cli.Grant(ctx, 60)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	id := granted.ID
	put, err := cli.Txn(ctx).
		If(clientv3.Compare(clientv3.LeaseValue("/lc/k/1"), "=", clientv3.NoLease)).
		Then(clientv3.OpPut("/lc/k/1", "v", clientv3.WithLease(id)), clientv3.OpPut("/lc/k/2", "v", clientv3.WithLease(id))).
		Commit()
	if err != nil {
		t.Fatalf("leased puts: %v", err)
	}
	if !put.Succeeded || len(put.Responses) != 2 {
		t.Fatalf("leased puts: succeeded=%v responses=%d, want true and 2", put.Succeeded, len(put.Responses))
	}
	ttl, err := cli.TimeToLive(ctx, id, clientv3.WithAttachedKeys())
	if err != nil {
		t.Fatalf("TimeToLive: %v", err)
	}
	if len(ttl.Keys) != 2 {
		t.Errorf("keys attached to the lease: %q, want the two put", ttl.Keys)
	}

	for _, tc := range []struct {
		name string
		cmp  clientv3.Cmp
		want bool
	}{
		{"its lease", clientv3.Compare(clientv3.LeaseValue("/lc/k/1"), "=", id), true},
		{"not its lease", clientv3.Compare(clientv3.LeaseValue("/lc/k/1"), "!=", id), false},
		{"above none", clientv3.Compare(clientv3.LeaseValue("/lc/k/1"), ">", clientv3.NoLease), true},
		{"below its lease", clientv3.Compare(clientv3.LeaseValue("/lc/k/1"), "<", id), false},
		{"prefix", clientv3.Compare(clientv3.LeaseValue("/lc/k/").WithPrefix(), "=", id), true},
		{"prefix, no lease", clientv3.Compare(clientv3.LeaseValue("/lc/k/").WithPrefix(), "=", clientv3.NoLease), false},
		{"absent", clientv3.Compare(clientv3.LeaseValue("/lc/absent"), "=", clientv3.NoLease), true},
		{"absent, a lease", clientv3.Compare(clientv3.LeaseValue("/lc/absent"), "=", id), false},
	} {
		resp, err := cli.Txn(ctx).If(tc.cmp).Then(clientv3.OpTxn([]clientv3.Cmp{tc.cmp}, nil, nil)).
			Else(clientv3.OpTxn([]clientv3.Cmp{tc.cmp}, nil, nil)).Commit()
		if err != nil {
			t.Fatalf("%s: Txn: %v", tc.name, err)
		}
		if resp.Succeeded != tc.want {
			t.Errorf("%s: succeeded=%v, want %v", tc.name, resp.Succeeded, tc.want)
		}
		if nested := resp.Responses[0].GetResponseTxn(); nested == nil || nested.Succeeded != tc.want {
			t.Errorf("%s: nested response %v, want succeeded=%v", tc.name, nested, tc.want)
		}
	}
}
