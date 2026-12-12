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

//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// TestEtcd_TxnCreateIfAbsent proves, with the upstream etcd client, that an
// absent key compares as mod revision 0: If(ModRevision(k) = 0).Then(Put)
// creates the key, the header revision is the put's, and the same Txn run
// again takes the Else branch and reads the stored value.
func TestEtcd_TxnCreateIfAbsent(t *testing.T) {
	_, etcdPort, ca := startSingleNodeWithEtcd(t)
	cli := newEtcdClient(t, ca, etcdPort)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	const key = "/txn/create-if-absent"
	createIfAbsent := func(value string) *clientv3.TxnResponse {
		t.Helper()
		resp, err := cli.Txn(ctx).
			If(clientv3.Compare(clientv3.ModRevision(key), "=", 0)).
			Then(clientv3.OpPut(key, value)).
			Else(clientv3.OpGet(key)).
			Commit()
		if err != nil {
			t.Fatalf("Txn: %v", err)
		}
		return resp
	}

	first := createIfAbsent("first")
	if !first.Succeeded {
		t.Fatal("Txn on an absent key: expected the Then branch, got Else")
	}
	if len(first.Responses) != 1 || first.Responses[0].GetResponsePut() == nil {
		t.Fatalf("Txn on an absent key: expected one put response, got %v", first.Responses)
	}

	get, err := cli.Get(ctx, key)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if len(get.Kvs) != 1 || string(get.Kvs[0].Value) != "first" {
		t.Fatalf("Get after create: got %v, want one kv with value first", get.Kvs)
	}
	if get.Kvs[0].ModRevision != first.Header.Revision {
		t.Errorf("mod revision %d, want the Txn header revision %d",
			get.Kvs[0].ModRevision, first.Header.Revision)
	}
	if get.Kvs[0].CreateRevision != first.Header.Revision || get.Kvs[0].Version != 1 {
		t.Errorf("create revision %d version %d, want %d and 1",
			get.Kvs[0].CreateRevision, get.Kvs[0].Version, first.Header.Revision)
	}

	second := createIfAbsent("second")
	if second.Succeeded {
		t.Fatal("Txn on a present key: expected the Else branch, got Then")
	}
	if len(second.Responses) != 1 {
		t.Fatalf("Txn on a present key: expected one response, got %d", len(second.Responses))
	}
	rng := second.Responses[0].GetResponseRange()
	if rng == nil || len(rng.Kvs) != 1 || string(rng.Kvs[0].Value) != "first" {
		t.Fatalf("Else get: got %v, want the value first", second.Responses[0])
	}
}

// TestEtcd_TxnRacingCompareAndSwap proves, with the upstream etcd client, that
// of two clients racing If(ModRevision(k) = r).Then(Put) exactly one succeeds,
// round after round.
func TestEtcd_TxnRacingCompareAndSwap(t *testing.T) {
	_, etcdPort, ca := startSingleNodeWithEtcd(t)
	clients := []*clientv3.Client{newEtcdClient(t, ca, etcdPort), newEtcdClient(t, ca, etcdPort)}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	const key = "/txn/race"
	put, err := clients[0].Put(ctx, key, "seed")
	if err != nil {
		t.Fatalf("Put seed: %v", err)
	}
	rev := put.Header.Revision

	for round := 0; round < 10; round++ {
		var (
			wg      sync.WaitGroup
			start   = make(chan struct{})
			results = make([]*clientv3.TxnResponse, len(clients))
			errs    = make([]error, len(clients))
		)
		for i, cli := range clients {
			wg.Add(1)
			go func(i int, cli *clientv3.Client) {
				defer wg.Done()
				<-start
				results[i], errs[i] = cli.Txn(ctx).
					If(clientv3.Compare(clientv3.ModRevision(key), "=", rev)).
					Then(clientv3.OpPut(key, fmt.Sprintf("round-%d-client-%d", round, i))).
					Commit()
			}(i, cli)
		}
		close(start)
		wg.Wait()

		winners := 0
		var winner *clientv3.TxnResponse
		for i := range clients {
			if errs[i] != nil {
				t.Fatalf("round %d client %d: Txn: %v", round, i, errs[i])
			}
			if results[i].Succeeded {
				winners++
				winner = results[i]
			}
		}
		if winners != 1 {
			t.Fatalf("round %d: %d clients succeeded, want exactly 1", round, winners)
		}

		get, err := clients[0].Get(ctx, key)
		if err != nil {
			t.Fatalf("round %d: Get: %v", round, err)
		}
		if len(get.Kvs) != 1 || get.Kvs[0].ModRevision != winner.Header.Revision {
			t.Fatalf("round %d: Get %v, want mod revision %d", round, get.Kvs, winner.Header.Revision)
		}
		rev = winner.Header.Revision
	}
}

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
