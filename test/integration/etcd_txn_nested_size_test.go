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
	"google.golang.org/grpc/codes"
)

// TestEtcd_NestedTxnSize drives nested transactions against a three-node
// cluster: one under the size limit runs in its outer transaction's revision
// and answers its own branch, and one whose compares take the transaction
// past the limit is refused with etcd's request-too-large error, writing
// nothing.
func TestEtcd_NestedTxnSize(t *testing.T) {
	_, etcdPort, ca := startThreeNodesWithEtcd(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	cli := newEtcdClient(t, ca, etcdPort)

	// openEnded are n compares that hold: each is a few bytes in the request
	// and one longest client key in the transaction.
	openEnded := func(n int) []clientv3.Cmp {
		cmps := make([]clientv3.Cmp, n)
		for i := range cmps {
			cmps[i] = clientv3.Compare(clientv3.Version("z/"), "=", 0).WithRange("\x00")
		}
		return cmps
	}
	nested := func(compares int, key string) clientv3.Op {
		inner := clientv3.OpTxn(openEnded(compares), []clientv3.Op{clientv3.OpPut(key, "in"), clientv3.OpGet("n/seed")}, nil)
		return clientv3.OpTxn(nil, []clientv3.Op{inner}, nil)
	}

	// The cluster activates transactions a few seconds after it boots; until
	// then they are refused before any effect. A node whose disk stalls answers
	// Unavailable. Each call here writes the same values however often it runs,
	// so both answers are retried; any other answer is final.
	settled := func(call func() error) error {
		var err error
		pollUntil(90*time.Second, 250*time.Millisecond, func() bool {
			err = call()
			return err == nil || etcdErrorCode(err) != codes.Unavailable &&
				!strings.Contains(err.Error(), "activated") && !strings.Contains(err.Error(), "is not active yet")
		})
		return err
	}

	if err := settled(func() error {
		_, err := cli.Put(ctx, "n/seed", "s")
		return err
	}); err != nil {
		t.Fatalf("Put: %v", err)
	}
	var resp *clientv3.TxnResponse
	if err := settled(func() (err error) {
		resp, err = cli.Txn(ctx).Then(clientv3.OpPut("n/out", "o"), nested(8, "n/in")).Commit()
		return err
	}); err != nil {
		t.Fatalf("nested Txn under the limit: %v", err)
	}
	if !resp.Succeeded || len(resp.Responses) != 2 {
		t.Fatalf("outer Txn = %+v, want success with two responses", resp)
	}
	middle := resp.Responses[1].GetResponseTxn()
	if middle == nil || !middle.Succeeded || len(middle.Responses) != 1 {
		t.Fatalf("nested Txn = %+v, want success with one response", middle)
	}
	inner := middle.Responses[0].GetResponseTxn()
	if inner == nil || !inner.Succeeded || len(inner.Responses) != 2 {
		t.Fatalf("innermost Txn = %+v, want success with two responses", inner)
	}
	if kvs := inner.Responses[1].GetResponseRange().GetKvs(); len(kvs) != 1 || string(kvs[0].Value) != "s" {
		t.Fatalf("innermost read = %v, want n/seed = s", kvs)
	}
	for key, want := range map[string]string{"n/out": "o", "n/in": "in"} {
		got, err := cli.Get(ctx, key)
		if err != nil {
			t.Fatalf("Get %s: %v", key, err)
		}
		if len(got.Kvs) != 1 || string(got.Kvs[0].Value) != want || got.Kvs[0].ModRevision != resp.Header.Revision {
			t.Fatalf("%s = %v, want %q written at revision %d", key, got.Kvs, want, resp.Header.Revision)
		}
	}

	err := settled(func() error {
		_, err := cli.Txn(ctx).Then(clientv3.OpPut("n/refused-out", "o"), nested(128, "n/refused-in")).Commit()
		return err
	})
	if !errors.Is(err, rpctypes.ErrRequestTooLarge) {
		t.Fatalf("nested Txn over the limit: err = %v, want %v", err, rpctypes.ErrRequestTooLarge)
	}
	got, err := cli.Get(ctx, "n/refused", clientv3.WithPrefix())
	if err != nil {
		t.Fatalf("Get n/refused: %v", err)
	}
	if len(got.Kvs) != 0 {
		t.Fatalf("the refused Txn wrote %v", got.Kvs)
	}
}
