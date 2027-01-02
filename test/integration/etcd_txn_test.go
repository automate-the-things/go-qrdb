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
	"errors"
	"strings"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// TestEtcd_TxnBranchIsOneRevision proves, on one node and on three, that a
// chosen branch of puts (one with prev_kv, one with a lease), a ranged delete
// with prev_kv, a get, a ranged get and a nested transaction takes one
// revision, the header's, each operation answering with its own response.
func TestEtcd_TxnBranchIsOneRevision(t *testing.T) {
	t.Run("one node", func(t *testing.T) {
		_, etcdPort, ca := startSingleNodeWithEtcd(t)
		checkTxnBranchIsOneRevision(t, newEtcdClient(t, ca, etcdPort))
	})
	t.Run("three nodes", func(t *testing.T) {
		_, etcdPort, ca := startThreeNodesWithEtcd(t)
		checkTxnBranchIsOneRevision(t, newEtcdClient(t, ca, etcdPort))
	})
}

func checkTxnBranchIsOneRevision(t *testing.T, cli *clientv3.Client) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	// A cluster activates transactions a few seconds after it boots; until
	// then they are refused before any effect.
	var gateErr error
	if !pollUntil(90*time.Second, 250*time.Millisecond, func() bool {
		_, gateErr = cli.Delete(ctx, "/br/absent")
		return gateErr == nil || !strings.Contains(gateErr.Error(), "is not active yet")
	}) || gateErr != nil {
		t.Fatalf("Delete of an absent key once the cluster is up: %v", gateErr)
	}

	for _, k := range []string{"/br/a", "/br/del/1", "/br/del/2", "/br/get/1", "/br/get/2"} {
		if _, err := cli.Put(ctx, k, "v0"); err != nil {
			t.Fatalf("Put %s: %v", k, err)
		}
	}
	granted, err := cli.Grant(ctx, 600)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}

	resp, err := cli.Txn(ctx).
		If(clientv3.Compare(clientv3.Version("/br/get/").WithPrefix(), ">", 0)).
		Then(
			clientv3.OpPut("/br/a", "v1", clientv3.WithPrevKV()),
			clientv3.OpPut("/br/leased", "v1", clientv3.WithLease(granted.ID)),
			clientv3.OpDelete("/br/del/", clientv3.WithPrefix(), clientv3.WithPrevKV()),
			clientv3.OpGet("/br/get/1"),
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
	if !resp.Succeeded || len(resp.Responses) != 6 {
		t.Fatalf("Txn: succeeded=%v responses=%d, want true and 6", resp.Succeeded, len(resp.Responses))
	}

	putA := resp.Responses[0].GetResponsePut()
	if putA == nil || putA.PrevKv == nil || string(putA.PrevKv.Value) != "v0" {
		t.Errorf("put with prev_kv: got %v, want prev value v0", resp.Responses[0])
	}
	if put := resp.Responses[1].GetResponsePut(); put == nil || put.PrevKv != nil {
		t.Errorf("leased put: got %v, want a put response without prev_kv", resp.Responses[1])
	}
	del := resp.Responses[2].GetResponseDeleteRange()
	if del == nil || del.Deleted != 2 || len(del.PrevKvs) != 2 {
		t.Errorf("ranged delete: got %v, want 2 deleted with their prev_kvs", resp.Responses[2])
	} else {
		for i, want := range []string{"/br/del/1", "/br/del/2"} {
			if kv := del.PrevKvs[i]; string(kv.Key) != want || string(kv.Value) != "v0" {
				t.Errorf("ranged delete: prev_kvs[%d] = %v, want %s with value v0", i, kv, want)
			}
		}
	}
	if get := resp.Responses[3].GetResponseRange(); get == nil || len(get.Kvs) != 1 || string(get.Kvs[0].Key) != "/br/get/1" {
		t.Errorf("get: got %v, want /br/get/1", resp.Responses[3])
	}
	if rng := resp.Responses[4].GetResponseRange(); rng == nil || len(rng.Kvs) != 2 {
		t.Errorf("ranged get: got %v, want 2 kvs", resp.Responses[4])
	}
	nested := resp.Responses[5].GetResponseTxn()
	if nested == nil || !nested.Succeeded || len(nested.Responses) != 1 || nested.Responses[0].GetResponsePut() == nil {
		t.Errorf("nested txn: got %v, want succeeded with one put response", resp.Responses[5])
	}

	// The store's own record of the change: every write of the branch, the
	// nested one and the deletes included, is an event at the header's revision.
	rev := resp.Header.Revision
	pending := map[string]*clientv3.Event{
		"/br/a":      {Type: clientv3.EventTypePut},
		"/br/leased": {Type: clientv3.EventTypePut},
		"/br/nested": {Type: clientv3.EventTypePut},
		"/br/del/1":  {Type: clientv3.EventTypeDelete},
		"/br/del/2":  {Type: clientv3.EventTypeDelete},
	}
	for wr := range cli.Watch(ctx, "/br/", clientv3.WithPrefix(), clientv3.WithRev(rev)) {
		if err := wr.Err(); err != nil {
			t.Fatalf("Watch from revision %d: %v", rev, err)
		}
		for _, ev := range wr.Events {
			want, ok := pending[string(ev.Kv.Key)]
			if !ok || ev.Type != want.Type || ev.Kv.ModRevision != rev {
				t.Fatalf("event %v, want one write of the Txn for each of its keys at revision %d", ev, rev)
			}
			delete(pending, string(ev.Kv.Key))
		}
		if len(pending) == 0 {
			break
		}
	}
	if len(pending) != 0 {
		t.Fatalf("no event at revision %d for %v", rev, pending)
	}

	leased, err := cli.Get(ctx, "/br/leased")
	if err != nil {
		t.Fatalf("Get /br/leased: %v", err)
	}
	if len(leased.Kvs) != 1 || leased.Kvs[0].Lease != int64(granted.ID) {
		t.Errorf("/br/leased: got %v, want lease %x", leased.Kvs, granted.ID)
	}
	gone, err := cli.Get(ctx, "/br/del/", clientv3.WithPrefix())
	if err != nil {
		t.Fatalf("Get deleted range: %v", err)
	}
	if len(gone.Kvs) != 0 {
		t.Errorf("deleted range: %d kvs remain, want 0", len(gone.Kvs))
	}
}

// TestEtcd_TxnLeaseOfAnotherDatabase proves that a put in a Txn cannot use a
// lease of another database: when its branch runs the whole Txn is refused as
// etcd refuses an absent lease and writes nothing, and when it does not run
// the lease refuses nothing.
func TestEtcd_TxnLeaseOfAnotherDatabase(t *testing.T) {
	adminPort, etcdPort, ca := startSingleNodeWithEtcd(t)
	otherPort := allocateTCPPorts(t, 1)[0]
	createDatabaseWithEtcd(t, ca, adminPort, "etcd-other", otherPort)
	waitForEtcdReady(t, ca, otherPort, 30*time.Second)
	owner := newEtcdClient(t, ca, etcdPort)
	other := newEtcdClient(t, ca, otherPort)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	granted, err := owner.Grant(ctx, 600)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	id := granted.ID
	// leasedPut runs its leased put when want is the version of /fl/k.
	leasedPut := func(c *clientv3.Client, want int64) (*clientv3.TxnResponse, error) {
		return c.Txn(ctx).
			If(clientv3.Compare(clientv3.Version("/fl/k"), "=", want)).
			Then(clientv3.OpPut("/fl/plain", "v"), clientv3.OpPut("/fl/k", "v", clientv3.WithLease(id))).
			Else(clientv3.OpPut("/fl/else", "v")).
			Commit()
	}

	if _, err := leasedPut(other, 0); !errors.Is(err, rpctypes.ErrLeaseNotFound) {
		t.Fatalf("Txn with another database's lease: err = %v, want %v", err, rpctypes.ErrLeaseNotFound)
	}
	got, err := other.Get(ctx, "/fl/", clientv3.WithPrefix())
	if err != nil {
		t.Fatalf("Get after the refusal: %v", err)
	}
	if len(got.Kvs) != 0 {
		t.Fatalf("the refused Txn wrote %v, want nothing", got.Kvs)
	}

	resp, err := leasedPut(other, 1)
	if err != nil {
		t.Fatalf("Txn whose leased branch does not run: %v", err)
	}
	if resp.Succeeded || len(resp.Responses) != 1 || resp.Responses[0].GetResponsePut() == nil {
		t.Fatalf("Txn whose leased branch does not run: succeeded=%v responses=%v, want the else branch's put", resp.Succeeded, resp.Responses)
	}

	// The refusals left the lease to its owner, with no key attached.
	ttl, err := owner.TimeToLive(ctx, id, clientv3.WithAttachedKeys())
	if err != nil {
		t.Fatalf("TimeToLive: %v", err)
	}
	if ttl.TTL <= 0 || len(ttl.Keys) != 0 {
		t.Fatalf("the owner's lease: TTL %d keys %q, want it alive with no key", ttl.TTL, ttl.Keys)
	}
	if resp, err = leasedPut(owner, 0); err != nil || !resp.Succeeded {
		t.Fatalf("the owner's Txn with its lease: %v, %v, want it to succeed", resp, err)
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
