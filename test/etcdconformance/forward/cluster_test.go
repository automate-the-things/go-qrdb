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

//go:build etcdconformance && etcdconformance_cluster

package forward

import (
	"context"
	"crypto/rand"
	"os"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/jeremyhahn/go-qrdb/test/etcdconformance/cluster"
)

// TestForward_UpstreamClientThroughForwarder runs in leg `cluster`: against
// the cluster make etcd-conformance-up started, upstream clients that speak
// plaintext put, watch and get through the forwarder. There is one client per
// node, each on its own connection, so the forwarder takes each to another
// node.
func TestForward_UpstreamClientThroughForwarder(t *testing.T) {
	c, err := cluster.FromEnv(os.Getenv)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	f, err := Start(ctx, "127.0.0.1:0", c, t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	clients := make([]*clientv3.Client, len(c.Endpoints))
	for i := range clients {
		clients[i], err = clientv3.New(clientv3.Config{
			Endpoints:   []string{"http://" + f.Addr()},
			DialTimeout: 5 * time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer clients[i].Close()
	}
	prefix := "/etcdconformance/forward/" + rand.Text() + "/"
	for i, cli := range clients {
		key, value := prefix+rand.Text(), rand.Text()
		put, err := cli.Put(ctx, key, value)
		if err != nil {
			t.Fatalf("client %d: Put: %v", i+1, err)
		}
		for j, other := range clients {
			got, err := other.Get(ctx, key)
			if err != nil {
				t.Fatalf("client %d: Get of client %d's put: %v", j+1, i+1, err)
			}
			if len(got.Kvs) != 1 || string(got.Kvs[0].Value) != value {
				t.Errorf("client %d: Get of client %d's put = %v, want %q", j+1, i+1, got.Kvs, value)
			}
		}
		wctx, stop := context.WithCancel(ctx)
		ev := <-cli.Watch(wctx, key, clientv3.WithRev(put.Header.Revision))
		stop()
		if err := ev.Err(); err != nil {
			t.Fatalf("client %d: Watch: %v", i+1, err)
		}
		if len(ev.Events) != 1 || string(ev.Events[0].Kv.Value) != value {
			t.Errorf("client %d: Watch = %v, want the put of %q", i+1, ev.Events, value)
		}
	}
}
