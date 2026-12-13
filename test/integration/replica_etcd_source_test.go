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

//go:build integration && qrdb_etcd

package integration_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/replica"
)

// TestReplicaShipsFromAnotherClusterOverEtcd ships a database served by a
// running qrdbd node -- the source cluster, reached only through its etcd
// listener with a client certificate -- into a local store, and checks that
// the source's writes, overwrites and deletes arrive and the replica settles
// within its lag bound, and that one live write is readable at the replica
// within MaxLag of the source acknowledging it. One source node: the shipper reads one listener, so a
// second node adds nothing this test can see.
func TestReplicaShipsFromAnotherClusterOverEtcd(t *testing.T) {
	_, etcdPort, ca := startSingleNodeWithEtcd(t)
	cli := newEtcdClient(t, ca, etcdPort)
	ctx := context.Background()
	const prefix = "/replicated/"
	const maxLag = 5 * time.Second

	put := func(key, val string) int64 {
		t.Helper()
		resp, err := cli.Put(ctx, key, val)
		if err != nil {
			t.Fatalf("Put %s: %v", key, err)
		}
		return resp.Header.Revision
	}
	for i := 0; i < 5; i++ {
		put(fmt.Sprintf("%sbefore%d", prefix, i), "1") // written before the replica starts
	}
	put("/elsewhere/k", "not shipped")

	local := kvstore.NewMemoryKVStore()
	sh, err := replica.NewShipper(ctx, replica.Config{
		Source:       &replica.EtcdSource{Client: cli, Prefix: prefix},
		Store:        local,
		SourcePrefix: prefix,
		TargetPrefix: prefix,
		MaxLag:       maxLag,
		PollInterval: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewShipper: %v", err)
	}
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- sh.Run(runCtx) }()
	defer func() {
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Errorf("Run after cancel = %v", err)
		}
	}()

	for i := 0; i < 20; i++ {
		put(fmt.Sprintf("%slive%02d", prefix, i), fmt.Sprintf("v%d", i))
	}
	put(prefix+"before0", "overwritten")
	resp, err := cli.Delete(ctx, prefix+"before1")
	if err != nil {
		t.Fatalf("Delete: %v", err)
	}
	last := resp.Header.Revision

	want, err := cli.Get(ctx, prefix, clientv3.WithPrefix())
	if err != nil {
		t.Fatalf("Get source: %v", err)
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		st := sh.Status()
		got := map[string]string{}
		err := local.Scan(ctx, prefix, func(k string, v []byte) error {
			got[k] = string(v)
			return nil
		})
		if err != nil {
			t.Fatalf("Scan local: %v", err)
		}
		same := len(got) == len(want.Kvs)
		for _, kv := range want.Kvs {
			same = same && got[string(kv.Key)] == string(kv.Value)
		}
		if same && st.AppliedRevision >= last && st.WithinBound {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("replica not caught up: %d of %d keys, status %+v", len(got), len(want.Kvs), st)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if v, err := local.Get(ctx, "/elsewhere/k"); err != nil || v != nil {
		t.Fatalf("a key outside the shipped prefix: Get = %q, %v; want absent", v, err)
	}

	// The lag bound itself: one live write, timed from the source's
	// acknowledgement to the value being readable at the replica.
	put(prefix+"timed", "now")
	acked := time.Now()
	for {
		v, err := local.Get(ctx, prefix+"timed")
		if err != nil {
			t.Fatalf("Get local: %v", err)
		}
		if string(v) == "now" {
			break
		}
		if elapsed := time.Since(acked); elapsed >= maxLag {
			t.Fatalf("a live write not at the replica %v after the source acknowledged it; MaxLag is %v", elapsed, maxLag)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if elapsed := time.Since(acked); elapsed >= maxLag {
		t.Fatalf("a live write reached the replica %v after the source acknowledged it; MaxLag is %v", elapsed, maxLag)
	}
}
